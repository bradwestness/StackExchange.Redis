using System.Buffers;
using System.Text;
using Google.Protobuf;
using Google.Protobuf.WellKnownTypes;
using Grpc.Core;
using Grpc.Net.Client;
using Xunit;

namespace StackExchange.Redis.Grpc.Tests;

/// <summary>
/// The contract is <c>resp.proto</c>, not our marshaller: <see cref="BytesValue"/> is also a message whose only field
/// is <c>bytes = 1</c>, so it stands in for what protoc would generate for any other client or server.
/// </summary>
public class WireContractTests
{
    private static readonly Marshaller<BytesValue> Generated = Marshallers.Create(x => x.ToByteArray(), BytesValue.Parser.ParseFrom);

    [Fact]
    public async Task AStockProtobufClientCanTalkToTheServer()
    {
        await using var host = await GrpcTestHost.StartAsync();
        using var channel = GrpcChannel.ForAddress(host.Address);
        var method = new Method<BytesValue, BytesValue>(MethodType.DuplexStreaming, "resp.v1alpha.Resp", "Connect", Generated, Generated);
        using var call = channel.CreateCallInvoker().AsyncDuplexStreamingCall(
            method, null, new CallOptions(cancellationToken: TestContext.Current.CancellationToken));

        await call.ResponseHeadersAsync; // before we have said anything

        // one command in three chunks, then two commands in one
        foreach (var part in new[] { "*2\r\n$4\r\nEC", "", "HO\r\n$2\r\nhi\r\n", "*1\r\n$4\r\nPING\r\n*1\r\n$4\r\nPING\r\n" })
        {
            await call.RequestStream.WriteAsync(new BytesValue { Value = ByteString.CopyFromUtf8(part) }, TestContext.Current.CancellationToken);
        }
        await call.RequestStream.CompleteAsync(); // a half-close: the replies still arrive

        var received = new StringBuilder();
        await foreach (var chunk in call.ResponseStream.ReadAllAsync(TestContext.Current.CancellationToken)) received.Append(chunk.Value.ToStringUtf8());
        Assert.Equal("$2\r\nhi\r\n+PONG\r\n+PONG\r\n", received.ToString());
        Assert.Equal(StatusCode.OK, call.GetStatus().StatusCode);
    }

    [Theory]
    [InlineData(0)]
    [InlineData(1)]
    [InlineData(127)]
    [InlineData(128)]
    [InlineData(16383)]
    [InlineData(16384)]
    [InlineData(RespGrpc.MaxChunkBytes)]
    public void MarshallerMatchesProtobuf(int length)
    {
        var payload = new byte[length];
        new Random(length).NextBytes(payload);
        var expected = new BytesValue { Value = ByteString.CopyFrom(payload) }.ToByteArray();

        var context = new BufferContext();
        RespGrpc.Connect.RequestMarshaller.ContextualSerializer(new RespChunk(new ReadOnlySequence<byte>(payload)), context);
        Assert.Equal(expected, context.Written);
        Assert.Equal(expected.Length, context.DeclaredLength);

        var chunk = RespGrpc.Parse(new ReadOnlySequence<byte>(expected));
        Assert.Equal(payload, chunk.Payload.ToArray());
        chunk.Release();
    }

    [Fact]
    public void UnknownFieldsAreSkipped()
    {
        // 2: varint 300; 3: fixed64; payload "hi"; 4: bytes "x"; 5: fixed32
        byte[] message = [0x10, 0xAC, 0x02, 0x19, 1, 2, 3, 4, 5, 6, 7, 8, 0x0A, 2, (byte)'h', (byte)'i', 0x22, 1, (byte)'x', 0x2D, 1, 2, 3, 4];
        Assert.Equal("hi"u8.ToArray(), RespGrpc.Parse(new ReadOnlySequence<byte>(message)).Payload.ToArray());
    }

    [Theory]
    [InlineData(new byte[] { 0x0A })] // no length
    [InlineData(new byte[] { 0x0A, 5, 1 })] // truncated payload
    [InlineData(new byte[] { 0x0A, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0x01 })] // absurd length
    [InlineData(new byte[] { 0x0A, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0x01 })] // endless varint
    [InlineData(new byte[] { 0x0B })] // a group
    public void MalformedMessagesThrow(byte[] message)
        => Assert.Throws<InvalidDataException>(() => RespGrpc.Parse(new ReadOnlySequence<byte>(message)));

    private sealed class BufferContext : SerializationContext
    {
        private readonly ArrayBufferWriter<byte> _writer = new();
        public int DeclaredLength { get; private set; }
        public byte[] Written => _writer.WrittenSpan.ToArray();
        public override void SetPayloadLength(int payloadLength) => DeclaredLength = payloadLength;
        public override IBufferWriter<byte> GetBufferWriter() => _writer;
        public override void Complete() { }
    }
}
