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

    // a sentinel ACL user allowed get-master-addr-by-name/replicas/sentinels (all main needs) but not SENTINEL MASTER
    [Fact]
    public async Task NoPermOnSentinelMaster()
    {
        using var data = new InProcessTestServer(null, PrimaryA);
        using var sentinel = new InProcessSentinelServer(data, ServiceName, PrimaryA, SentinelEndPoint, null)
        {
            PrimaryError = "NOPERM User client has no permissions to run the 'sentinel|master' command",
        };
        var config = CreateConfig(data, sentinel);
        config.AbortOnConnectFail = true;
        await using var conn = await ConnectionMultiplexer.ConnectAsync(config);
        log.WriteLine($"connected={conn.IsConnected} legacyQueries={sentinel.LegacyQueries}");
    }

    // a replica that sentinel holds down at startup (rolling restart), whose flags then clear with no other event
    [Fact]
    public async Task ReplicaDownAtStartupJoinsWithoutAnotherEvent()
    {
        using var data = new InProcessTestServer(null, PrimaryA);
        data.AddReplicaNode(ReplicaB, PrimaryA);
        using var sentinel = new InProcessSentinelServer(data, ServiceName, PrimaryA, SentinelEndPoint, null);
        sentinel.ReplicaFlags[ReplicaB] = "s_down";
        await using var conn = await ConnectionMultiplexer.ConnectAsync(CreateConfig(data, sentinel));
        log.WriteLine($"at connect: endpoints={string.Join(",", conn.GetEndPoints().Select(e => Format.ToString(e)))} timer={conn.sentinelPrimaryReconnectTimer is not null}");
        sentinel.ReplicaFlags.TryRemove(ReplicaB, out _);
        var sw = Stopwatch.StartNew();
        while (!conn.GetEndPoints().Contains(ReplicaB) && sw.Elapsed < TimeSpan.FromSeconds(15)) await Task.Delay(200);
        log.WriteLine($"after 15s: endpoints={string.Join(",", conn.GetEndPoints().Select(e => Format.ToString(e)))}");
        Assert.Contains(ReplicaB, conn.GetEndPoints());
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
