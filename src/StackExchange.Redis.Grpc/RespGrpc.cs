using System.Buffers;
using System.Diagnostics.CodeAnalysis;
using System.IO;
using Grpc.Core;

namespace StackExchange.Redis.Grpc;

/// <summary>
/// The wire contract of <c>resp.proto</c>, marshalled by hand.
/// </summary>
/// <remarks>
/// Compiled into both ends (the toy server links this file), so it depends on nothing but <c>Grpc.Core.Api</c>.
/// </remarks>
internal static class RespGrpc
{
    /// <summary>Request metadata naming the node wanted, when the address dialled fronts several.</summary>
    public const string EndPointHeader = "resp-endpoint";

    public const string ServiceName = "resp.v1alpha.Resp";

    public const string ConnectName = "Connect";

    /// <summary>The most payload put in one message.</summary>
    /// <remarks>
    /// Far below the 4MiB that gRPC stacks accept by default, so a large value never depends on a peer's
    /// configuration; a gRPC message is buffered whole by its receiver, so this also bounds that.
    /// </remarks>
    public const int MaxChunkBytes = 64 * 1024;

    private const byte PayloadTag = (1 << 3) | 2; // field 1, length-delimited

    private static readonly Marshaller<RespChunk> ChunkMarshaller = Marshallers.Create<RespChunk>(Serialize, Deserialize);

    /// <summary>One instance, always: gRPC caches per-method state keyed by this object.</summary>
    public static readonly Method<RespChunk, RespChunk> Connect = new(
        MethodType.DuplexStreaming, ServiceName, ConnectName, ChunkMarshaller, ChunkMarshaller);

    private static void Serialize(RespChunk chunk, SerializationContext context)
    {
        var length = checked((int)chunk.Payload.Length);
        if (length == 0)
        {
            context.SetPayloadLength(0); // proto3: a default value is not written
            context.Complete();
            return;
        }

        Span<byte> header = stackalloc byte[6];
        header[0] = PayloadTag;
        var headerLength = 1;
        var remaining = (uint)length;
        while (remaining >= 0x80)
        {
            header[headerLength++] = (byte)(remaining | 0x80);
            remaining >>= 7;
        }
        header[headerLength++] = (byte)remaining;

        context.SetPayloadLength(headerLength + length);
        var writer = context.GetBufferWriter();
        writer.Write(header.Slice(0, headerLength));
        foreach (var segment in chunk.Payload)
        {
            writer.Write(segment.Span);
        }
        context.Complete();
    }

    private static RespChunk Deserialize(DeserializationContext context) => Parse(context.PayloadAsReadOnlySequence());

    /// <summary>Read a <c>Chunk</c>; the payload is copied, as gRPC recycles the memory when this returns.</summary>
    internal static RespChunk Parse(in ReadOnlySequence<byte> message)
    {
        var reader = new SequenceReader<byte>(message);
        ReadOnlySequence<byte> payload = default;
        while (!reader.End)
        {
            // unknown fields are skipped rather than rejected: that is what lets the contract grow
            var tag = ReadVarint(ref reader);
            switch (tag & 7)
            {
                case 0:
                    ReadVarint(ref reader);
                    break;
                case 1:
                    Take(ref reader, 8);
                    break;
                case 2:
                    var value = Take(ref reader, ReadVarint(ref reader));
                    if (tag == PayloadTag) payload = value; // last wins, as protobuf has it
                    break;
                case 5:
                    Take(ref reader, 4);
                    break;
                default:
                    ThrowMalformed();
                    break;
            }
        }
        return RespChunk.Copy(payload);
    }

    private static ReadOnlySequence<byte> Take(ref SequenceReader<byte> reader, ulong count)
    {
        if (count > (ulong)reader.Remaining) ThrowMalformed();
        var result = reader.UnreadSequence.Slice(0, (long)count);
        reader.Advance((long)count);
        return result;
    }

    private static ulong ReadVarint(ref SequenceReader<byte> reader)
    {
        ulong result = 0;
        for (var shift = 0; shift < 70; shift += 7)
        {
            if (!reader.TryRead(out var b)) break;
            result |= (ulong)(b & 0x7F) << shift;
            if ((b & 0x80) == 0) return result;
        }
        ThrowMalformed();
        return 0;
    }

    [DoesNotReturn]
    private static void ThrowMalformed() => throw new InvalidDataException("Malformed resp.v1alpha.Chunk message.");
}

/// <summary>Some bytes of a RESP stream, with no relationship to RESP frames.</summary>
internal sealed class RespChunk
{
    private byte[]? _lease;

    /// <summary>Wrap bytes to send; they must stay valid until the write completes.</summary>
    public RespChunk(in ReadOnlySequence<byte> payload) => Payload = payload;

    public ReadOnlySequence<byte> Payload { get; private set; }

    public static RespChunk Copy(in ReadOnlySequence<byte> payload)
    {
        if (payload.IsEmpty) return new RespChunk(default);

        var length = checked((int)payload.Length);
        var lease = ArrayPool<byte>.Shared.Rent(length);
        payload.CopyTo(lease);
        return new RespChunk(new ReadOnlySequence<byte>(lease, 0, length)) { _lease = lease };
    }

    /// <summary>Recycle a received chunk; the payload must not be touched afterwards.</summary>
    public void Release()
    {
        var lease = _lease;
        _lease = null;
        Payload = default;
        if (lease is not null) ArrayPool<byte>.Shared.Return(lease);
    }
}
