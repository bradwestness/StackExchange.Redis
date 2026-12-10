using System.Net;
using System.Net.Quic;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using Xunit;

#pragma warning disable CA1416 // QuicConnection.IsSupported is the platform check

namespace StackExchange.Redis.Grpc.Tests;

public class GrpcTunnelTests
{
    private static CancellationToken Cancel => TestContext.Current.CancellationToken;

    [Theory]
    [InlineData(RedisProtocol.Resp2)]
    [InlineData(RedisProtocol.Resp3)]
    public async Task CommandsRoundTrip(RedisProtocol protocol)
    {
        await using var host = await GrpcTestHost.StartAsync();
        await using var muxer = await ConnectionMultiplexer.ConnectAsync(host.GetConfig(protocol));
        var db = muxer.GetDatabase();

        await db.StringSetAsync("greeting", "hello");
        Assert.Equal("hello", await db.StringGetAsync("greeting"));
        Assert.Equal("hello", db.StringGet("greeting")); // and synchronously

        var pending = Enumerable.Range(0, 5000).Select(i => db.StringIncrementAsync("counter")).ToArray();
        Assert.Equal(Enumerable.Range(1, 5000).Select(i => (long)i), await Task.WhenAll(pending)); // pipelined, in order
    }

    [Fact]
    public async Task ConcurrentCallersGetTheirOwnReplies()
    {
        await using var host = await GrpcTestHost.StartAsync();
        await using var muxer = await ConnectionMultiplexer.ConnectAsync(host.GetConfig());
        var db = muxer.GetDatabase();

        await Task.WhenAll(Enumerable.Range(0, 32).Select(worker => Task.Run(
            async () =>
            {
                for (var i = 0; i < 250; i++)
                {
                    // sizes straddle the chunk limit, so frames split and share chunks every which way
                    var value = new string((char)('a' + (worker % 26)), (i * 397) % 70_000) + worker + ":" + i;
                    await db.StringSetAsync("key" + worker, value);
                    Assert.Equal(value, (string?)await db.StringGetAsync("key" + worker));
                }
            },
            Cancel)));
    }

    [Fact]
    public async Task ValuesLargerThanAGrpcMessage()
    {
        await using var host = await GrpcTestHost.StartAsync();
        await using var muxer = await ConnectionMultiplexer.ConnectAsync(host.GetConfig());
        var db = muxer.GetDatabase();

        var blob = new byte[10 * 1024 * 1024]; // the default message limit is 4MiB
        new Random(42).NextBytes(blob);
        await db.StringSetAsync("blob", blob);
        byte[]? fetched = await db.StringGetAsync("blob");
        Assert.True(blob.AsSpan().SequenceEqual(fetched));
    }

    [Theory]
    [InlineData(RedisProtocol.Resp2)] // a second connection, so a second call
    [InlineData(RedisProtocol.Resp3)]
    public async Task ServerCanSpeakUnprompted(RedisProtocol protocol)
    {
        await using var host = await GrpcTestHost.StartAsync();
        await using var muxer = await ConnectionMultiplexer.ConnectAsync(host.GetConfig(protocol));
        var sub = muxer.GetSubscriber();

        var queue = await sub.SubscribeAsync(RedisChannel.Literal("news"));
        for (var i = 0; i < 100; i++) await sub.PublishAsync(RedisChannel.Literal("news"), i);
        for (var i = 0; i < 100; i++) Assert.Equal(i, (int)(await queue.ReadAsync(Cancel)).Message);
    }

    [Fact]
    public async Task ConnectionsShareAChannel_AndReleaseIt()
    {
        await using var host = await GrpcTestHost.StartAsync();
        var config = host.GetConfig(RedisProtocol.Resp2);
        var tunnel = (GrpcTunnel)config.Tunnel!;
        await using (var muxer = await ConnectionMultiplexer.ConnectAsync(config))
        {
            await muxer.GetSubscriber().SubscribeAsync(RedisChannel.Literal("news"));
            Assert.True(host.Server.ClientCount >= 2, "expected interactive and subscription connections");
            Assert.Equal(1, tunnel.ChannelCount);
        }
        await UntilAsync(() => tunnel.ChannelCount == 0 && host.Server.ClientCount == 0);
    }

    [Fact]
    public async Task OneGatewayFrontsAWholeCluster()
    {
        await using var host = await GrpcTestHost.StartAsync();
        host.Server.ServerType = ServerType.Cluster;
        var second = host.Server.AddEmptyNode();
        host.Server.Migrate("moved", second);

        await using var muxer = await ConnectionMultiplexer.ConnectAsync(host.GetConfig());
        var db = muxer.GetDatabase();
        await db.StringSetAsync("moved", "there");
        await db.StringSetAsync("stayed", "here");
        Assert.Equal("there", await db.StringGetAsync("moved"));
        Assert.Equal("here", await db.StringGetAsync("stayed"));
        Assert.Equal(second, await db.IdentifyEndpointAsync("moved"));
        Assert.NotEqual(second, await db.IdentifyEndpointAsync("stayed"));
    }

    [Fact]
    public async Task EndpointsCanBeDialledDirectly()
    {
        await using var host = await GrpcTestHost.StartAsync();
        var config = host.GetConfig();
        config.Tunnel = new GrpcTunnel();
        config.EndPoints.Clear();
        config.EndPoints.Add(IPAddress.Loopback, host.Address.Port);
        await using var muxer = await ConnectionMultiplexer.ConnectAsync(config);
        await muxer.GetDatabase().PingAsync();
    }

    [Fact]
    public async Task ReconnectsAfterTheServerDropsIt()
    {
        await using var host = await GrpcTestHost.StartAsync();
        var config = host.GetConfig();
        config.HeartbeatInterval = TimeSpan.FromMilliseconds(100);
        config.ReconnectRetryPolicy = new LinearRetry(100);
        await using var muxer = await ConnectionMultiplexer.ConnectAsync(config);
        var db = muxer.GetDatabase();
        await db.PingAsync();

        var failed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        muxer.ConnectionFailed += (_, _) => failed.TrySetResult();
        var before = host.Server.TotalClientCount;
        host.Server.ForAllClients(static client => client.Kill());
        await failed.Task.WaitAsync(TimeSpan.FromSeconds(10), Cancel);

        await UntilAsync(() => muxer.IsConnected);
        await db.PingAsync();
        Assert.True(host.Server.TotalClientCount > before);
    }

    [Fact]
    public async Task OpenConnectionsDoNotHoldUpServerShutdown()
    {
        var host = await GrpcTestHost.StartAsync();
        await using var muxer = await ConnectionMultiplexer.ConnectAsync(host.GetConfig());
        await muxer.GetDatabase().PingAsync();
        await host.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(10), Cancel); // the host's own patience is 30s
    }

    [Fact]
    public async Task UnknownEndpointIsRefused_AndSaysWhy()
    {
        await using var host = await GrpcTestHost.StartAsync();
        var config = host.GetConfig();
        config.EndPoints.Clear();
        config.EndPoints.Add("elsewhere.example", 6379);
        config.ConnectTimeout = 2000;
        var ex = await Assert.ThrowsAsync<RedisConnectionException>(() => ConnectionMultiplexer.ConnectAsync(config));
        Assert.Contains("elsewhere.example", ex.ToString());
        Assert.Contains("NotFound", ex.ToString());
    }

    [Fact]
    public async Task NobodyListening()
    {
        var host = await GrpcTestHost.StartAsync();
        var config = host.GetConfig();
        await host.DisposeAsync();
        config.ConnectTimeout = 2000;
        await Assert.ThrowsAsync<RedisConnectionException>(() => ConnectionMultiplexer.ConnectAsync(config));
        await UntilAsync(() => ((GrpcTunnel)config.Tunnel!).ChannelCount == 0);
    }

    [Theory]
    [InlineData(2)]
    [InlineData(3)]
    public async Task Tls(int httpVersion)
    {
        Assert.SkipUnless(httpVersion < 3 || QuicConnection.IsSupported, "QUIC is not available here");
        await using var host = await GrpcTestHost.StartAsync(httpVersion == 3 ? HttpProtocols.Http3 : HttpProtocols.Http2, tls: true);
        await using var muxer = await ConnectionMultiplexer.ConnectAsync(host.GetConfig(httpVersion: new Version(httpVersion, 0)));
        var db = muxer.GetDatabase();
        var blob = new byte[1024 * 1024];
        new Random(42).NextBytes(blob);
        await db.StringSetAsync("blob", blob);
        byte[]? fetched = await db.StringGetAsync("blob");
        Assert.True(blob.AsSpan().SequenceEqual(fetched));
    }

    [Fact]
    public async Task UntrustedCertificateIsRejected()
    {
        await using var host = await GrpcTestHost.StartAsync(tls: true);
        var config = host.GetConfig();
        config.CertificateValidation -= host.IsOurs; // leaving the platform's opinion of a self-signed certificate
        config.ConnectTimeout = 2000;
        await Assert.ThrowsAsync<RedisConnectionException>(() => ConnectionMultiplexer.ConnectAsync(config));
        Assert.Equal(0, host.Server.TotalClientCount);
    }

    [Fact]
    public async Task AStrictConfigurationDoesNotRideALenientConnection()
    {
        await using var host = await GrpcTestHost.StartAsync(tls: true);
        var lenient = host.GetConfig();
        await using var muxer = await ConnectionMultiplexer.ConnectAsync(lenient);

        var strict = host.GetConfig();
        strict.CertificateValidation -= host.IsOurs;
        strict.Tunnel = lenient.Tunnel; // which has an open, already-authenticated channel to this very address
        strict.ConnectTimeout = 2000;
        await Assert.ThrowsAsync<RedisConnectionException>(() => ConnectionMultiplexer.ConnectAsync(strict));
        await muxer.GetDatabase().PingAsync();
    }

    [Fact]
    public async Task TlsIsNeverSilentlyDropped()
    {
        await using var host = await GrpcTestHost.StartAsync();
        var config = host.GetConfig();
        config.Ssl = true; // but the gateway is http
        config.ConnectTimeout = 2000;
        await Assert.ThrowsAsync<RedisConnectionException>(() => ConnectionMultiplexer.ConnectAsync(config));
        Assert.Equal(0, host.Server.TotalClientCount);
    }

    private static async Task UntilAsync(Func<bool> condition)
    {
        for (var i = 0; i < 200 && !condition(); i++) await Task.Delay(50, Cancel);
        Assert.True(condition());
    }
}
