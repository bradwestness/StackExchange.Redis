# RESP over gRPC (experimental)

Redis over an HTTP stack, without giving up what makes a Redis connection a Redis connection: one duplex gRPC call
*is* one connection, carrying the unmodified RESP stream in both directions. Pipelining, pub/sub, RESP3 push,
transactions and `AUTH` all work because nothing above the transport knows.

**This is an experiment. It is not packaged or supported**, and it builds on `SER009`, which says the same.

```csharp
var config = ConfigurationOptions.Parse("127.0.0.1:6379");
config.Tunnel = new GrpcTunnel(new Uri("http://localhost:5001")); // a gateway in front of every endpoint
// config.Tunnel = new GrpcTunnel();                              // or: the endpoints themselves speak gRPC
// ... { HttpVersion = HttpVersion.Version30 }                    // and: over QUIC
await using var muxer = await ConnectionMultiplexer.ConnectAsync(config);
```

For a server, run `toys/KestrelRedisServer`: gRPC on 5001, and with `--grpc-tls` HTTP/2 and HTTP/3 on 5002.

## Why gRPC rather than HTTP

Request-per-command HTTP loses ordering, connection state and server push. A raw duplex HTTP/2 or HTTP/3 stream would
keep them, but client stacks do not expose one uniformly; gRPC is the form of it that they all do.

## The contract

[`resp.proto`](resp.proto) is all of it: `bytes payload = 1`, streamed both ways. Any language's generated client can
speak it. Points worth knowing:

- Chunk boundaries mean nothing; a chunk is a piece of a byte stream, not a command.
- The server sends its response headers on accepting the call. RESP clients speak first, so this is "connected".
- `resp-endpoint` metadata names the node wanted, so one address can front a whole cluster and `MOVED` still works.
  The server treats it as a lookup, never as something to dial.

The .NET ends do not use generated code. They bind the method with their own marshaller (`RespGrpc.cs`), so the payload
goes between gRPC's buffer and the RESP stream with no protobuf object in between. The tests hold that marshaller to
`Google.Protobuf`'s output, and drive the server with a stock protobuf client.

## What it costs

`toys/GrpcBench`: the same client and toy server, with only the transport changed. Windows 11, loopback, server in its own
process, throughput in ops/s (second of two runs, which mostly agreed within 3%, and within 20% at worst).

| workload | tcp | grpc h2c | tcp+tls | grpc h2+tls | grpc h3 |
| --- | ---: | ---: | ---: | ---: | ---: |
| GET 16B, 1 caller | 18,524 | 13,482 | 15,526 | 11,225 | 8,611 |
| GET 16B, 64 callers | 612,321 | 458,373 | 550,642 | 421,248 | 300,825 |
| GET 16B, 1024 callers | 1,025,743 | 863,137 | 1,036,529 | 828,921 | 890,835 |
| GET 8KiB, 64 callers | 60,281 (*) | 126,960 | 153,286 | 103,135 | 22,096 |
| GET 1MiB, 4 callers | 801 (*) | 901 | 842 | 512 | 160 |

- For small values the cost is per *chunk*, not per command: about 20us a round trip when there is one caller, and
  shrinking as pipelining puts more commands in each chunk.
- HTTP/3 keeps up only when small commands are heavily pipelined (1024 callers), and is poor for bulk.
- Loopback flatters nobody's network: there is no loss or latency here, which is where HTTP/3 would have its say.
- (*) Not a win for gRPC. The plain TCP rows have a tail (p99 of 15ms and 30ms, with the *best* median of the five) that
  looks like a stall in this setup and has not been explained. Compare these sizes with `tcp+tls`.

## Known gaps

- net8.0 and later only.
- No `tunnel=grpc:...` in configuration strings; set `ConfigurationOptions.Tunnel`.
- Connections that share an HTTP/2 connection share its TCP head-of-line blocking (HTTP/3 does not have this).
- HTTP/3 cannot dial one host while verifying another's certificate, so `SslHost` must match the endpoint there.
- The only server is the toy. A real deployment would need a sidecar or proxy, or a server that speaks this.
