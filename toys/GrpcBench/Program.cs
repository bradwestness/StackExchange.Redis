// What does carrying RESP over gRPC cost? The same client, the same toy server, and only the transport differs:
//   dotnet run -c Release --project toys/GrpcBench [seconds per measurement]
// The server runs in a process of its own (this one, started with "serve").
using System.Diagnostics;
using System.Net;
using System.Net.Quic;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using KestrelRedisServer;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Connections;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using StackExchange.Redis;
using StackExchange.Redis.Grpc;
using StackExchange.Redis.Server;

#pragma warning disable CA1416 // IsSupported is the platform check

const int TcpPort = 7379, TlsPort = 7380, H2cPort = 7381, HttpsPort = 7382;

if (args is ["serve"])
{
    await ServeAsync();
    return;
}

var duration = TimeSpan.FromSeconds(args.Length > 0 ? double.Parse(args[0]) : 4);
using var server = Process.Start(new ProcessStartInfo(Environment.ProcessPath!, "serve") { RedirectStandardOutput = true })!;
try
{
    await server.StandardOutput.ReadLineAsync(); // "ready"

    var transports = new List<(string Name, int Port, GrpcTunnel? Tunnel)>
    {
        ("tcp", TcpPort, null),
        ("grpc h2c", H2cPort, new GrpcTunnel()),
        ("tcp+tls", TlsPort, null),
        ("grpc h2+tls", HttpsPort, new GrpcTunnel()),
    };
    if (QuicConnection.IsSupported) transports.Add(("grpc h3", HttpsPort, new GrpcTunnel { HttpVersion = HttpVersion.Version30 }));

    var workloads = new (string Name, int Callers, int Size)[]
    {
        ("GET 16B, 1 caller", 1, 16),
        ("GET 16B, 64 callers", 64, 16),
        ("GET 16B, 1024 callers", 1024, 16),
        ("GET 8KiB, 64 callers", 64, 8 * 1024),
        ("GET 1MiB, 4 callers", 4, 1024 * 1024),
    };

    Console.WriteLine($"| {"workload",-22} | {"transport",-12} | {"ops/s",10} | {"p50 us",8} | {"p99 us",8} | {"client CPU us/op",16} | {"client B/op",11} |");
    Console.WriteLine("| --- | --- | ---: | ---: | ---: | ---: | ---: |");
    foreach (var (workload, callers, size) in workloads)
    {
        foreach (var (name, port, tunnel) in transports)
        {
            var config = new ConfigurationOptions
            {
                EndPoints = { { IPAddress.Loopback, port } },
                Tunnel = tunnel,
                Protocol = RedisProtocol.Resp3,
                Ssl = port is TlsPort or HttpsPort,
            };
            config.CertificateValidation += static (_, _, _, _) => true; // a throwaway certificate, on loopback
            await using var muxer = await ConnectionMultiplexer.ConnectAsync(config);
            var db = muxer.GetDatabase();
            await db.StringSetAsync("key", new byte[size]);

            await RunAsync(db, callers, size, duration / 2); // warm up
            var r = await RunAsync(db, callers, size, duration);
            Console.WriteLine($"| {workload,-22} | {name,-12} | {r.Throughput,10:N0} | {r.P50,8:N0} | {r.P99,8:N0} | {r.Cpu,16:N1} | {r.Bytes,11:N0} |");
        }
    }
}
finally
{
    server.Kill();
}

static async Task<(double Throughput, double P50, double P99, double Cpu, double Bytes)> RunAsync(IDatabase db, int callers, int size, TimeSpan duration)
{
    GC.Collect();
    var process = Process.GetCurrentProcess();
    var cpu = process.TotalProcessorTime;
    var bytes = GC.GetTotalAllocatedBytes(true);
    var clock = Stopwatch.StartNew();
    var all = await Task.WhenAll(Enumerable.Range(0, callers).Select(_ => Task.Run(async () =>
    {
        var latencies = new List<long>(1 << 12);
        while (clock.Elapsed < duration)
        {
            var start = Stopwatch.GetTimestamp();
            using var value = await db.StringGetLeaseAsync("key");
            if (value?.Length != size) throw new InvalidOperationException("Wrong reply!");
            latencies.Add(Stopwatch.GetTimestamp() - start);
        }
        return latencies;
    })));
    var elapsed = clock.Elapsed;
    process.Refresh();
    var cpuUsed = process.TotalProcessorTime - cpu;
    var bytesUsed = GC.GetTotalAllocatedBytes(true) - bytes;
    var sorted = all.SelectMany(x => x).Order().ToArray();
    double Micros(double quantile) => sorted[(int)((sorted.Length - 1) * quantile)] * 1e6 / Stopwatch.Frequency;
    return (sorted.Length / elapsed.TotalSeconds, Micros(0.5), Micros(0.99), cpuUsed.TotalMicroseconds / sorted.Length, (double)bytesUsed / sorted.Length);
}

static async Task ServeAsync()
{
    using var key = RSA.Create(2048);
    var request = new CertificateRequest("CN=localhost", key, HashAlgorithmName.SHA256, RSASignaturePadding.Pkcs1);
    using var ephemeral = request.CreateSelfSigned(DateTimeOffset.UtcNow.AddDays(-1), DateTimeOffset.UtcNow.AddDays(1));
    using var certificate = X509CertificateLoader.LoadPkcs12(ephemeral.Export(X509ContentType.Pkcs12), null);

    var builder = WebApplication.CreateBuilder();
    builder.Logging.ClearProviders();
    builder.Services.AddSingleton<RedisServer>(new MemoryCacheRedisServer { RedisVersion = new(7, 0) });
    builder.Services.AddRespGrpc();
    builder.WebHost.ConfigureKestrel(options =>
    {
        options.Listen(IPAddress.Loopback, TcpPort, listen => listen.UseConnectionHandler<RedisConnectionHandler>());
        options.Listen(IPAddress.Loopback, TlsPort, listen => listen.UseHttps(certificate).UseConnectionHandler<RedisConnectionHandler>());
        options.Listen(IPAddress.Loopback, H2cPort, listen => listen.Protocols = HttpProtocols.Http2);
        options.Listen(IPAddress.Loopback, HttpsPort, listen =>
        {
            listen.Protocols = HttpProtocols.Http2 | HttpProtocols.Http3;
            listen.UseHttps(certificate);
        });
    });
    var app = builder.Build();
    app.MapGrpcService<RespGrpcService>();
    await app.StartAsync();
    Console.WriteLine("ready");
    await app.WaitForShutdownAsync();
}
