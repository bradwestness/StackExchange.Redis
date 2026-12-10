using System.Buffers;
using System.IO.Pipelines;
using System.Net;
using Grpc.AspNetCore.Server.Model;
using Grpc.Core;
using Microsoft.Extensions.DependencyInjection.Extensions;
using StackExchange.Redis;
using StackExchange.Redis.Grpc;
using StackExchange.Redis.Server;

namespace KestrelRedisServer
{
    /// <summary>RESP over gRPC: each call is one client connection; see resp.proto for the contract.</summary>
    public class RespGrpcService(RedisServer server, IHostApplicationLifetime lifetime)
    {
        private async Task Connect(IAsyncStreamReader<RespChunk> requests, IServerStreamWriter<RespChunk> responses, ServerCallContext context)
        {
            var node = GetNode(context);

            // a RESP client speaks first, and waits for this to know that it is connected
            await context.WriteResponseHeadersAsync(Metadata.Empty);

            // Kestrel's graceful shutdown waits for calls to end, and these never do by themselves
            using var stop = CancellationTokenSource.CreateLinkedTokenSource(context.CancellationToken, lifetime.ApplicationStopping);

            Pipe input = new(), output = new();
            var receive = ReceiveAsync(requests, input.Writer, stop.Token);
            var send = SendAsync(output.Reader, responses, stop.Token);

            await server.RunClientAsync(new Duplex(input.Reader, output.Writer), node);

            await send; // everything the server said, including the reply to whatever ended the connection
            stop.Cancel();
            await receive;
        }

        private RedisServer.Node? GetNode(ServerCallContext context)
        {
            if (context.RequestHeaders.GetValue(RespGrpc.EndPointHeader) is { Length: > 0 } requested)
            {
                // strictly a lookup: a gateway that dials whatever it is asked to is an open proxy
                if (EndPointCollection.TryParse(requested) is { } endpoint && TryGetNode(endpoint, out var node)) return node;
                throw new RpcException(new Status(StatusCode.NotFound, $"Unknown endpoint: '{requested}'"));
            }
            return null; // the default node
        }

        private bool TryGetNode(EndPoint endpoint, out RedisServer.Node? node)
            => server.TryGetNode(endpoint, out node)
            || (endpoint is DnsEndPoint { Host: "localhost" } dns && server.TryGetNode(new IPEndPoint(IPAddress.Loopback, dns.Port), out node));

        private static async Task ReceiveAsync(IAsyncStreamReader<RespChunk> requests, PipeWriter writer, CancellationToken cancellationToken)
        {
            try
            {
                while (await requests.MoveNext(cancellationToken))
                {
                    var chunk = requests.Current;
                    foreach (var segment in chunk.Payload)
                    {
                        writer.Write(segment.Span);
                    }
                    chunk.Release();

                    // back-pressure from here becomes HTTP flow control, and so reaches the client
                    if ((await writer.FlushAsync(cancellationToken)).IsCompleted) break;
                }
            }
            catch
            {
                // the client went away, or we are stopping: either way, this is EOF as far as the server cares
            }
            await writer.CompleteAsync();
        }

        private static async Task SendAsync(PipeReader reader, IServerStreamWriter<RespChunk> responses, CancellationToken cancellationToken)
        {
            try
            {
                while (true)
                {
                    var result = await reader.ReadAsync(cancellationToken);
                    var buffer = result.Buffer;
                    while (!buffer.IsEmpty)
                    {
                        var chunk = buffer.Slice(0, Math.Min(buffer.Length, RespGrpc.MaxChunkBytes));
                        await responses.WriteAsync(new RespChunk(chunk), cancellationToken);
                        buffer = buffer.Slice(chunk.End);
                    }
                    reader.AdvanceTo(buffer.End);
                    if (result.IsCompleted) break;
                }
            }
            catch
            {
                // as above; completing the reader is what tells the server to stop talking
            }
            await reader.CompleteAsync();
        }

        /// <summary>
        /// Binds the method by hand, rather than from generated code: the marshaller is ours, which is how payloads go
        /// straight between gRPC's buffers and RESP without an intermediate protobuf object.
        /// </summary>
        internal sealed class MethodProvider : IServiceMethodProvider<RespGrpcService>
        {
            public void OnServiceMethodDiscovery(ServiceMethodProviderContext<RespGrpcService> context)
                => context.AddDuplexStreamingMethod(
                    RespGrpc.Connect, [], static (service, requests, responses, call) => service.Connect(requests, responses, call));
        }

        private sealed class Duplex(PipeReader input, PipeWriter output) : IDuplexPipe
        {
            public PipeReader Input => input;
            public PipeWriter Output => output;
        }
    }

    public static class RespGrpcServiceExtensions
    {
        /// <summary>Register RESP over gRPC; map it with <c>MapGrpcService&lt;RespGrpcService&gt;()</c>.</summary>
        public static IServiceCollection AddRespGrpc(this IServiceCollection services)
        {
            services.AddGrpc();
            services.TryAddEnumerable(ServiceDescriptor.Singleton<IServiceMethodProvider<RespGrpcService>, RespGrpcService.MethodProvider>());
            return services;
        }
    }
}
