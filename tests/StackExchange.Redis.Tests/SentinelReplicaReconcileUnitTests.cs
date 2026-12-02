using System;
using System.Diagnostics;
using System.Linq;
using System.Net;
using System.Threading.Tasks;
using Xunit;

namespace StackExchange.Redis.Tests;

/// <summary>
/// A sentinel-managed connection follows the replicas sentinel lists, with no change of primary (#3378): a replica that
/// leaves is retired, one that joins is added. Only a primary switch to an address never seen used to rebuild the set.
/// </summary>
public class SentinelReplicaReconcileUnitTests(ITestOutputHelper log)
{
    private const string ServiceName = "mymaster";

    // documentation-range addresses (RFC 5737): a node that is not in-process can never be reached by accident
    private static readonly EndPoint PrimaryA = new IPEndPoint(IPAddress.Parse("192.0.2.1"), 6379);
    private static readonly EndPoint ReplicaB = new IPEndPoint(IPAddress.Parse("192.0.2.2"), 6379);
    private static readonly EndPoint ReplicaD = new IPEndPoint(IPAddress.Parse("192.0.2.4"), 6379);
    private static readonly EndPoint SentinelEndPoint = new IPEndPoint(IPAddress.Parse("192.0.2.10"), 26379);

    // B fails and a replacement D joins at a new address; the primary stays put. A real sentinel keeps listing B, held
    // down, until SENTINEL RESET; after a reset it lists only D.
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ReplacedReplicaIsFollowed(bool sentinelStillListsTheFailedReplica)
    {
        using var data = new InProcessTestServer(log, PrimaryA);
        data.AddReplicaNode(ReplicaB, PrimaryA);
        using var sentinel = new InProcessSentinelServer(data, ServiceName, PrimaryA, SentinelEndPoint, log);
        await using var conn = await ConnectionMultiplexer.ConnectAsync(CreateConfig(data, sentinel));
        Assert.Equal(Sorted(PrimaryA, ReplicaB), Sorted(conn.GetEndPoints()));

        if (sentinelStillListsTheFailedReplica) sentinel.ReplicaFlags[ReplicaB] = "s_down,disconnected";
        Disconnect(data, ReplicaB);
        data.AddReplicaNode(ReplicaD, PrimaryA);

        var timer = Stopwatch.StartNew();
        await UntilAsync(() => conn.GetEndPoints().Contains(ReplicaD) && !conn.GetEndPoints().Contains(ReplicaB), "replicas did not follow sentinel", conn);
        log.WriteLine($"followed after {timer.ElapsedMilliseconds}ms: {View(conn)}");

        await UntilAsync(() => conn.GetServer(ReplicaD) is { IsConnected: true, IsReplica: true }, "new replica not connected", conn);
        Assert.Null(conn.TryResolveServerEndPoint(ReplicaB));
        Assert.Equal(PrimaryA, conn.GetDatabase().IdentifyEndpoint("k", CommandFlags.DemandMaster));
    }

    // a rolling restart: the replica is listed while sentinel holds it down, and is added once sentinel sees it healthy
    [Fact]
    public async Task ReplicaHeldDownIsAddedOnceHealthy()
    {
        using var data = new InProcessTestServer(log, PrimaryA);
        using var sentinel = new InProcessSentinelServer(data, ServiceName, PrimaryA, SentinelEndPoint, log);
        await using var conn = await ConnectionMultiplexer.ConnectAsync(CreateConfig(data, sentinel));

        sentinel.ReplicaFlags[ReplicaD] = "s_down";
        data.AddReplicaNode(ReplicaD, PrimaryA);
        await SentinelPollsAsync(sentinel, 3);
        Assert.DoesNotContain(ReplicaD, conn.GetEndPoints());

        sentinel.ReplicaFlags.TryRemove(ReplicaD, out _);
        await UntilAsync(() => conn.TryResolveServerEndPoint(ReplicaD) is { IsConnected: true }, "healthy replica not added", conn);
    }

    // sentinel's view of a node is not ours: one we are connected to stays, even while sentinel holds it down
    [Fact]
    public async Task ConnectedReplicaIsKeptWhateverSentinelSays()
    {
        using var data = new InProcessTestServer(log, PrimaryA);
        data.AddReplicaNode(ReplicaB, PrimaryA);
        using var sentinel = new InProcessSentinelServer(data, ServiceName, PrimaryA, SentinelEndPoint, log);
        await using var conn = await ConnectionMultiplexer.ConnectAsync(CreateConfig(data, sentinel));
        var held = conn.TryResolveServerEndPoint(ReplicaB);
        Assert.NotNull(held);

        sentinel.ReplicaFlags[ReplicaB] = "s_down";
        await SentinelPollsAsync(sentinel, ConnectionMultiplexer.ReplicaMissesBeforeRetire + 2);

        Assert.Same(held, conn.TryResolveServerEndPoint(ReplicaB));
        Assert.True(held!.IsConnected);
    }

    // an empty list is not evidence that the replicas are gone (a sentinel that has just restarted lists none)
    [Fact]
    public async Task EmptyReplyRetiresNothing()
    {
        using var data = new InProcessTestServer(log, PrimaryA);
        data.AddReplicaNode(ReplicaB, PrimaryA);
        using var sentinel = new InProcessSentinelServer(data, ServiceName, PrimaryA, SentinelEndPoint, log);
        await using var conn = await ConnectionMultiplexer.ConnectAsync(CreateConfig(data, sentinel));

        sentinel.ReplicaAddressesOverride = [];
        Disconnect(data, ReplicaB);
        await UntilAsync(() => conn.TryResolveServerEndPoint(ReplicaB) is { IsConnected: false }, "replica did not disconnect", conn);
        await SentinelPollsAsync(sentinel, ConnectionMultiplexer.ReplicaMissesBeforeRetire + 2);
        Assert.Contains(ReplicaB, conn.GetEndPoints());

        // once sentinel lists replicas again, and not this one, it goes
        data.AddReplicaNode(ReplicaD, PrimaryA);
        sentinel.ReplicaAddressesOverride = null;
        await UntilAsync(() => !conn.GetEndPoints().Contains(ReplicaB), "replica not retired once sentinel listed others", conn);
    }

    // +slave is acted on at the next heartbeat, not at the next periodic reconcile
    [Fact]
    public async Task SentinelEventAddsReplicaPromptly()
    {
        using var data = new InProcessTestServer(log, PrimaryA);
        using var sentinel = new InProcessSentinelServer(data, ServiceName, PrimaryA, SentinelEndPoint, log);
        var config = CreateConfig(data, sentinel);
        config.ConfigCheckSeconds = 60;
        await using var conn = await ConnectionMultiplexer.ConnectAsync(config);
        await SentinelPollsAsync(sentinel, 1); // the first reconcile, at the first heartbeat; the next is a minute away

        data.AddReplicaNode(ReplicaD, PrimaryA);
        Assert.True(sentinel.ForAllClients(client => client.Publish(
            RedisChannel.Literal("+slave"), "slave 192.0.2.4:6379 192.0.2.4 6379 @ mymaster 192.0.2.1 6379")) > 0, "no subscriber for +slave");

        var timer = Stopwatch.StartNew();
        await UntilAsync(() => conn.TryResolveServerEndPoint(ReplicaD) is { IsConnected: true }, "replica not added after +slave", conn, TimeSpan.FromSeconds(10));
        log.WriteLine($"added {timer.ElapsedMilliseconds}ms after +slave");
    }

    [Theory]
    [InlineData("slave 192.0.2.4:6379 192.0.2.4 6379 @ mymaster 192.0.2.1 6379", "mymaster")]
    [InlineData("master mymaster 192.0.2.1 6379", "mymaster")]
    [InlineData("sentinel 0123abcd 192.0.2.10 26379 @ other 192.0.2.1 6379", "other")]
    [InlineData("slave 192.0.2.4:6379 192.0.2.4 6379 @", null)]
    [InlineData("slave 192.0.2.4:6379 192.0.2.4 6379", null)]
    [InlineData("", null)]
    [InlineData(null, null)]
    public void SentinelEventServiceIsParsed(string? message, string? expected)
        => Assert.Equal(expected, ConnectionMultiplexer.TryParseSentinelEventService(message));

    [Theory]
    [InlineData("slave", false)]
    [InlineData("slave,s_down", true)]
    [InlineData("slave,o_down", true)]
    [InlineData("slave,disconnected", true)]
    [InlineData("slave,s_down,disconnected", true)]
    [InlineData(null, false)]
    public void ReplicaDownFlagsAreRecognised(string? flags, bool down)
        => Assert.Equal(down, ConnectionMultiplexer.IsSentinelReplicaDown(flags));

    private static ConfigurationOptions CreateConfig(InProcessTestServer data, InProcessSentinelServer sentinel)
    {
        var config = data.GetClientConfig();
        config.EndPoints.Clear();
        config.EndPoints.Add(SentinelEndPoint);
        config.ServiceName = ServiceName;
        config.Tunnel = InProcessSentinelServer.CreateTunnel(data, sentinel);
        config.ConfigCheckSeconds = 1; // how often the replica list is reconciled
        config.ConnectTimeout = 500;
        return config;
    }

    // the node leaves and its connections drop, as when a pod is deleted
    private static void Disconnect(InProcessTestServer data, EndPoint node)
    {
        var host = ((IPEndPoint)node).Address.ToString();
        data.RemoveNode(node);
        data.ForAllClients(c =>
        {
            if (c.Node?.Host == host) c.Kill();
        });
    }

    // anchor on the reconciles themselves rather than on wall-clock time
    private static async Task SentinelPollsAsync(InProcessSentinelServer sentinel, int polls)
    {
        int target = sentinel.ReplicaQueries + polls;
        var timer = Stopwatch.StartNew();
        while (sentinel.ReplicaQueries < target)
        {
            if (timer.Elapsed > TimeSpan.FromSeconds(20)) Assert.Fail($"sentinel was asked for replicas {sentinel.ReplicaQueries} times, wanted {target}");
            await Task.Delay(100);
        }
    }

    private static async Task UntilAsync(Func<bool> condition, string failure, ConnectionMultiplexer conn, TimeSpan? limit = null)
    {
        var timer = Stopwatch.StartNew();
        while (!condition())
        {
            if (timer.Elapsed > (limit ?? TimeSpan.FromSeconds(20))) Assert.Fail($"{failure} within {timer.Elapsed.TotalSeconds:0}s: {View(conn)}");
            await Task.Delay(100);
        }
    }

    private static string View(ConnectionMultiplexer conn) => string.Join(", ", conn.GetServers().Select(
        static s => $"{Format.ToString(s.EndPoint)}={(s.IsConnected ? "up" : "down")}/{(s.IsReplica ? "replica" : "primary")}"));

    private static string[] Sorted(params EndPoint[] endpoints) => endpoints.Select(Format.ToString).OrderBy(static e => e).ToArray();
}
