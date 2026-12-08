using System;
using System.Diagnostics;
using System.Linq;
using System.Net;
using System.Threading.Tasks;
using Xunit;

namespace StackExchange.Redis.Tests;

// PR #3301 review: behaviours that differ from main beyond the starvation fix.
public class Pr3301SideEffects(ITestOutputHelper log)
{
    private const string ServiceName = "mymaster";
    private static readonly EndPoint PrimaryA = new IPEndPoint(IPAddress.Parse("192.0.2.1"), 6379);
    private static readonly EndPoint ReplicaB = new IPEndPoint(IPAddress.Parse("192.0.2.2"), 6379);
    private static readonly EndPoint SentinelEndPoint = new IPEndPoint(IPAddress.Parse("192.0.2.10"), 26379);

    private static ConfigurationOptions CreateConfig(InProcessTestServer data, InProcessSentinelServer sentinel)
    {
        var config = data.GetClientConfig();
        config.EndPoints.Clear();
        config.EndPoints.Add(SentinelEndPoint);
        config.ServiceName = ServiceName;
        config.Tunnel = InProcessSentinelServer.CreateTunnel(data, sentinel);
        config.ConfigCheckSeconds = 1;
        return config;
    }

    // two callers of the public GetSentinelMasterConnection with different configs for the same service
    [Fact]
    public async Task SecondGetSentinelMasterConnectionWithDifferentConfig()
    {
        using var data = new InProcessTestServer(null, PrimaryA);
        using var sentinel = new InProcessSentinelServer(data, ServiceName, PrimaryA, SentinelEndPoint, null);
        var config = CreateConfig(data, sentinel);
        await using var owner = await ConnectionMultiplexer.SentinelConnectAsync(config);
        var c1 = config.Clone(); c1.DefaultDatabase = 1; c1.ClientName = "one";
        var c2 = config.Clone(); c2.DefaultDatabase = 2; c2.ClientName = "two";
        var first = owner.GetSentinelMasterConnection(c1);
        var second = owner.GetSentinelMasterConnection(c2);
        log.WriteLine($"same instance={ReferenceEquals(first, second)} second.DefaultDatabase={second.RawConfig.DefaultDatabase} second.ClientName={second.ClientName}");
        first.Dispose(); // caller one is done with its connection
        log.WriteLine($"after first.Dispose: second.IsConnected={second.IsConnected} disposed={second.IsDisposed}");
        Assert.NotSame(first, second);
        second.Dispose();
    }
}
