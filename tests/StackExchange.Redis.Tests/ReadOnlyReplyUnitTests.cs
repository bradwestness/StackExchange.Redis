using System;
using System.Diagnostics;
using System.Linq;
using System.Net;
using System.Threading;
using System.Threading.Tasks;
using StackExchange.Redis.Server;
using Xunit;

namespace StackExchange.Redis.Tests;

/// <summary>
/// A <c>READONLY</c> reply from a node we treat as a primary means our view of the roles is stale; it should be
/// put right promptly, not at the next periodic role check (<see cref="ConfigurationOptions.ConfigCheckSeconds"/>).
/// </summary>
public class ReadOnlyReplyUnitTests(ITestOutputHelper log)
{
    private const string ServiceName = "mymaster";

    // documentation-range addresses (RFC 5737): a node that is not in-process can never be reached by accident
    private static readonly EndPoint NodeA = new IPEndPoint(IPAddress.Parse("192.0.2.1"), 6379);
    private static readonly EndPoint NodeB = new IPEndPoint(IPAddress.Parse("192.0.2.2"), 6379);
    private static readonly EndPoint SentinelEndPoint = new IPEndPoint(IPAddress.Parse("192.0.2.10"), 26379);

    /// <summary>Refuses writes on a replica, as a real server with <c>replica-read-only yes</c> does; counts role reads.</summary>
    private sealed class ReadOnlyReplicaServer(ITestOutputHelper log, EndPoint endpoint) : InProcessTestServer(log, endpoint)
    {
        private int _roleReads;

        public int RoleReads => Volatile.Read(ref _roleReads);

        /// <summary>Refuse every write, whatever the role: a node that says READONLY but reports itself a primary.</summary>
        public bool RefuseAllWrites { get; set; }

        protected override TypedRedisValue Set(RedisClient client, in RedisRequest request)
        {
            if (RefuseAllWrites || !string.IsNullOrEmpty(client.Node?.PrimaryId))
            {
                return TypedRedisValue.Error("READONLY You can't write against a read only replica.");
            }
            return base.Set(client, in request);
        }

        // a write the client cannot classify (as a module command would be), so nothing stops it reaching a replica
        [RedisCommand(-1, "x.write")]
        private TypedRedisValue ModuleWrite(RedisClient client, in RedisRequest request)
            => string.IsNullOrEmpty(client.Node?.PrimaryId)
                ? TypedRedisValue.OK
                : TypedRedisValue.Error("READONLY You can't write against a read only replica.");

        protected override TypedRedisValue Info(RedisClient client, in RedisRequest request)
        {
            if (request.Count > 1 && string.Equals(request.GetString(1), "replication", StringComparison.OrdinalIgnoreCase))
            {
                Interlocked.Increment(ref _roleReads);
            }
            return base.Info(client, in request);
        }

        // v4 reads a role with ROLE rather than INFO replication; either counts
        protected override TypedRedisValue Role(RedisClient client, in RedisRequest request)
        {
            Interlocked.Increment(ref _roleReads);
            return base.Role(client, in request);
        }
    }

    // #3383: a planned switch between known nodes - REPLICAOF NO ONE on the replica, REPLICAOF on the old primary -
    // drops no connection, and the sentinel announcement (if any) is missed: the in-process sentinel announces nothing
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ReadOnlyFromThePrimaryIsNoticedPromptly(bool viaSentinel)
    {
        using var data = new ReadOnlyReplicaServer(log, NodeA);
        data.AddReplicaNode(NodeB, NodeA);
        using var sentinel = new InProcessSentinelServer(data, ServiceName, NodeA, SentinelEndPoint, log);

        var config = data.GetClientConfig();
        if (viaSentinel)
        {
            config.EndPoints.Clear();
            config.EndPoints.Add(SentinelEndPoint);
            config.ServiceName = ServiceName;
            config.Tunnel = InProcessSentinelServer.CreateTunnel(data, sentinel);
        }
        config.ConfigCheckSeconds = 60; // the default: the periodic role check must not be what rescues us

        await using var conn = await ConnectionMultiplexer.ConnectAsync(config);
        var db = conn.GetDatabase();
        await db.StringSetAsync("k", "v");

        data.SetReplicaOf(NodeB, null!);
        data.SetReplicaOf(NodeA, NodeB);
        sentinel.Primary = NodeB;
        var sinceSwitch = Stopwatch.StartNew();

        int refused = 0, unavailable = 0;
        TimeSpan? lastFailure = null;
        while (sinceSwitch.Elapsed < TimeSpan.FromSeconds(10))
        {
            try
            {
                await db.StringSetAsync("k", "v");
                if (sinceSwitch.Elapsed - (lastFailure ?? TimeSpan.Zero) > TimeSpan.FromSeconds(1)) break;
            }
            catch (RedisServerException ex) when (ex.Message.StartsWith("READONLY"))
            {
                refused++;
                lastFailure = sinceSwitch.Elapsed;
            }
            catch (Exception ex) when (ex is RedisConnectionException || (ex is RedisCommandException && ex.Message.Contains("replica")))
            {
                // the window between noticing the demotion and electing the new primary: no writable server yet
                // (v4 refuses the write client-side, on the node now known to be a replica, where v3 had no connection)
                unavailable++;
                lastFailure = sinceSwitch.Elapsed;
            }
            await Task.Delay(10);
        }
        log.WriteLine($"{refused} writes refused, {unavailable} with no primary; last at {lastFailure?.TotalSeconds:0.00}s; "
            + string.Join(", ", conn.GetServers().Select(s => $"{Format.ToString(s.EndPoint)}={(s.IsReplica ? "replica" : "primary")}")));

        Assert.True(lastFailure is null || lastFailure < TimeSpan.FromSeconds(3), $"writes still failing {lastFailure?.TotalSeconds:0.0}s after the switch ({refused} READONLY, {unavailable} no primary)");
        Assert.Equal(NodeB, db.IdentifyEndpoint("k", CommandFlags.DemandMaster));
    }

    [Fact]
    public async Task RepeatedReadOnlyIsRateLimited()
    {
        using var data = new ReadOnlyReplicaServer(log, NodeA);
        var config = data.GetClientConfig();
        config.ConfigCheckSeconds = 60;
        await using var conn = await ConnectionMultiplexer.ConnectAsync(config);
        var db = conn.GetDatabase();

        // every write is refused, yet the node keeps reporting itself a primary - so nothing ever changes
        data.RefuseAllWrites = true;
        int baseline = await SettledRoleReadsAsync(data);
        var timer = Stopwatch.StartNew();
        int refused = 0;
        while (timer.Elapsed < TimeSpan.FromSeconds(2.5))
        {
            await Assert.ThrowsAsync<RedisServerException>(() => db.StringSetAsync("k", "v"));
            refused++;
        }
        await Task.Delay(200); // let the last queued re-read land
        int reads = data.RoleReads - baseline;
        log.WriteLine($"{refused} refusals in {timer.Elapsed.TotalSeconds:0.0}s caused {reads} role reads");

        Assert.InRange(reads, 1, 4); // once a second: at 0s, 1s and 2s (plus slack for timer edges)
    }

    [Fact]
    public async Task ReadOnlyFromAKnownReplicaChangesNothing()
    {
        using var data = new ReadOnlyReplicaServer(log, NodeA);
        data.AddReplicaNode(NodeB, NodeA);
        var config = data.GetClientConfig();
        config.ConfigCheckSeconds = 60;
        await using var conn = await ConnectionMultiplexer.ConnectAsync(config);
        var replica = conn.GetServer(NodeB);
        Assert.True(replica.IsReplica);

        int baseline = await SettledRoleReadsAsync(data);
        var ex = await Assert.ThrowsAsync<RedisServerException>(() => replica.ExecuteAsync("x.write", "k", "v"));
        Assert.StartsWith("READONLY", ex.Message);
        await Task.Delay(200);

        Assert.Equal(baseline, data.RoleReads);
    }

    // connecting reads each node's role more than once, and the last of those can land after ConnectAsync returns;
    // wait for that to stop before taking a baseline, or it is counted against whatever the test does next
    private static async Task<int> SettledRoleReadsAsync(ReadOnlyReplicaServer data)
    {
        var timer = Stopwatch.StartNew();
        int last = data.RoleReads;
        while (timer.Elapsed < TimeSpan.FromSeconds(5))
        {
            await Task.Delay(250);
            int now = data.RoleReads;
            if (now == last) return now;
            last = now;
        }
        return last;
    }
}
