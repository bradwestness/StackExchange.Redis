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
/// Repros for #3383 (a READONLY reply does not prompt a role check) and #3378 (the sentinel replica list is
/// never refreshed). Nothing is announced by the in-process sentinel, which is exactly the missed-event case.
/// </summary>
public class SentinelReproUnitTests(ITestOutputHelper log)
{
    private const string ServiceName = "mymaster";

    private static readonly EndPoint NodeA = new IPEndPoint(IPAddress.Parse("192.0.2.1"), 6379);
    private static readonly EndPoint NodeB = new IPEndPoint(IPAddress.Parse("192.0.2.2"), 6379);
    private static readonly EndPoint NodeD = new IPEndPoint(IPAddress.Parse("192.0.2.4"), 6379);
    private static readonly EndPoint SentinelEndPoint = new IPEndPoint(IPAddress.Parse("192.0.2.10"), 26379);

    /// <summary>Refuses writes on a replica, as a real server with replica-read-only does.</summary>
    private sealed class ReadOnlyReplicaServer(ITestOutputHelper log, EndPoint endpoint) : InProcessTestServer(log, endpoint)
    {
        private int _readOnly;
        public int ReadOnlyReplies => Volatile.Read(ref _readOnly);

        protected override TypedRedisValue Set(RedisClient client, in RedisRequest request)
        {
            if (!string.IsNullOrEmpty(client.Node?.PrimaryId))
            {
                Interlocked.Increment(ref _readOnly);
                return TypedRedisValue.Error("READONLY You can't write against a read only replica.");
            }
            return base.Set(client, in request);
        }
    }

    // #3383: planned switch between known nodes, +switch-master missed, no connection dropped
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
        else if (!config.EndPoints.Contains(NodeB))
        {
            config.EndPoints.Add(NodeB);
        }
        config.ConfigCheckSeconds = 60; // the default; the periodic role check must not be what rescues us

        await using var conn = await ConnectionMultiplexer.ConnectAsync(config);
        var db = conn.GetDatabase();
        await db.StringSetAsync("k", "v");

        // REPLICAOF NO ONE on B, REPLICAOF B on A; sentinel names B
        data.SetReplicaOf(NodeB, null!);
        data.SetReplicaOf(NodeA, NodeB);
        sentinel.Primary = NodeB;
        var switchedAt = Stopwatch.StartNew();

        int refused = 0, unavailable = 0;
        TimeSpan? lastRefusal = null;
        while (switchedAt.Elapsed < TimeSpan.FromSeconds(10))
        {
            try
            {
                await db.StringSetAsync("k", "v");
                if (lastRefusal is not null && switchedAt.Elapsed - lastRefusal > TimeSpan.FromSeconds(1)) break;
                if (refused == 0 && switchedAt.Elapsed > TimeSpan.FromSeconds(1)) break; // never refused at all
            }
            catch (RedisServerException ex) when (ex.Message.StartsWith("READONLY"))
            {
                refused++;
                lastRefusal = switchedAt.Elapsed;
            }
            catch (RedisConnectionException)
            {
                // the gap between noticing the demotion and finding the new primary: no writable server yet
                unavailable++;
                lastRefusal = switchedAt.Elapsed;
            }
            await Task.Delay(10);
        }
        log.WriteLine($"viaSentinel={viaSentinel}: {refused} writes refused, {unavailable} with no primary; last at {lastRefusal?.TotalSeconds:0.00}s; endpoints: "
            + string.Join(", ", conn.GetServers().Select(s => $"{Format.ToString(s.EndPoint)}={(s.IsReplica ? "replica" : "primary")}")));

        Assert.True(lastRefusal is null || lastRefusal < TimeSpan.FromSeconds(5), $"writes still refused {lastRefusal?.TotalSeconds:0.0}s after the switch ({refused} refusals)");
    }

    // #3378: a replica leaves and a new one joins while the primary stays put; sentinel's list changes, ours does not
    [Fact]
    public async Task ReplicaListFollowsSentinel()
    {
        using var data = new InProcessTestServer(log, NodeA);
        data.AddReplicaNode(NodeB, NodeA);
        using var sentinel = new InProcessSentinelServer(data, ServiceName, NodeA, SentinelEndPoint, log);

        var config = data.GetClientConfig();
        config.EndPoints.Clear();
        config.EndPoints.Add(SentinelEndPoint);
        config.ServiceName = ServiceName;
        config.Tunnel = InProcessSentinelServer.CreateTunnel(data, sentinel);
        config.ConfigCheckSeconds = 1;
        config.ConnectTimeout = 500;

        await using var conn = await ConnectionMultiplexer.ConnectAsync(config);
        Assert.Equal(new[] { NodeA, NodeB }.OrderBy(Format.ToString), conn.GetEndPoints().OrderBy(Format.ToString));

        // B dies (its node leaves, its connections drop); D joins as a replica of A
        data.RemoveNode(NodeB);
        data.ForAllClients(c => { if (c.Node?.Host == "192.0.2.2") c.Kill(); });
        data.AddReplicaNode(NodeD, NodeA);

        var timer = Stopwatch.StartNew();
        string View() => string.Join(", ", conn.GetServers().Select(s => $"{Format.ToString(s.EndPoint)}={(s.IsConnected ? "up" : "down")}/{(s.IsReplica ? "replica" : "primary")}"));
        while (timer.Elapsed < TimeSpan.FromSeconds(15))
        {
            var endpoints = conn.GetEndPoints();
            if (endpoints.Contains(NodeD) && !endpoints.Contains(NodeB)) break;
            await Task.Delay(250);
        }
        log.WriteLine($"after {timer.Elapsed.TotalSeconds:0.0}s: {View()}");

        Assert.Contains(NodeD, conn.GetEndPoints());
        Assert.DoesNotContain(NodeB, conn.GetEndPoints());
    }
}
