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
/// A conditional transaction holds the write lock while it waits for its condition replies, and only the read
/// loop can deliver those. So nothing on the read loop may wait for the write lock; the handshake's follow-up
/// <c>INFO replication</c> used to, which stalled a transaction sent as soon as the connect returned until the
/// timeout (#3348).
/// </summary>
public class TransactionAfterConnectTests(ITestOutputHelper log) : TestBase(log)
{
    // The mechanism, deterministically: with the write lock held by a transaction that is waiting for a reply,
    // the form of the check used on the read loop returns at once, and the INFO is written when the lock is freed.
    [Fact]
    public async Task InfoReplicationCheckDoesNotWaitForTheWriteLock()
    {
        using var server = new GatedServer(Output);
        await using var conn = await server.ConnectAsync(log: Writer);
        var db = conn.GetDatabase();
        RedisKey key = "gated:key";
        Assert.True(await db.StringSetAsync(key, "seed"));
        await db.PingAsync(); // everything from the handshake has been answered
        var endpoint = conn.GetServerSnapshot()[0];

        server.HoldExists = true;
        var infoBefore = server.InfoCount;

        // ExecuteAsync writes on the calling thread, and waits there for the condition reply
        var tran = db.CreateTransaction();
        tran.AddCondition(Condition.KeyExists(key));
        _ = tran.StringSetAsync("gated:out", "committed");
        var exec = Task.Run(() => tran.ExecuteAsync());

        Assert.True(server.ExistsReached.Wait(TimeSpan.FromSeconds(5)), "the condition never reached the server");

        var watch = Stopwatch.StartNew();
        endpoint.CheckInfoReplicationWithoutBlocking();
        watch.Stop();
        Assert.True(watch.ElapsedMilliseconds < 1000, $"blocked for {watch.ElapsedMilliseconds}ms with the write lock held");
        Assert.False(exec.IsCompleted);
        Assert.Equal(infoBefore, server.InfoCount);

        server.Release.Set();
        Assert.True(await exec.WaitAsync(TimeSpan.FromSeconds(5)));
        Assert.Equal("committed", await db.StringGetAsync("gated:out"));

        // the deferred INFO follows once the transaction lets go of the lock
        await UntilConditionAsync(TimeSpan.FromSeconds(5), () => server.InfoCount > infoBefore);
        Assert.True(server.InfoCount > infoBefore);
    }

    // The scenario itself: racy by nature, so this is many rounds of "connect, then a conditional transaction at
    // once". A round that deadlocks runs to the 5s timeout, where a healthy one takes milliseconds.
    [Fact]
    public async Task ConditionalTransactionStraightAfterConnect()
    {
        const int Rounds = 150, Parallel = 16;
        using var server = new InProcessTestServer(Output);
        var config = server.GetClientConfig(withPubSub: false);

        using (var seed = await ConnectionMultiplexer.ConnectAsync(config))
        {
            Assert.True(await seed.GetDatabase().StringSetAsync("fresh:key", "seed"));
        }

        var worst = TimeSpan.Zero;
        for (int round = 0; round < Rounds; round++)
        {
            var conns = new ConnectionMultiplexer?[Parallel];
            var watch = Stopwatch.StartNew();
            try
            {
                await Task.WhenAll(Enumerable.Range(0, Parallel).Select(i => Task.Run(async () =>
                {
                    conns[i] = await ConnectionMultiplexer.ConnectAsync(config);
                    var tran = conns[i]!.GetDatabase().CreateTransaction();
                    tran.AddCondition(Condition.KeyExists("fresh:key"));
                    _ = tran.StringSetAsync("fresh:out", i);
                    Assert.True(await tran.ExecuteAsync());
                })));
                watch.Stop();
            }
            finally
            {
                foreach (var conn in conns) conn?.Dispose();
            }

            if (watch.Elapsed > worst) worst = watch.Elapsed;
            Assert.True(watch.Elapsed < TimeSpan.FromSeconds(2.5), $"round {round} took {watch.ElapsedMilliseconds}ms");
        }
        Log($"worst round: {worst.TotalMilliseconds:F0}ms");
    }

    private sealed class GatedServer(ITestOutputHelper? log, EndPoint? endpoint = null) : InProcessTestServer(log, endpoint)
    {
        private int _infoCount;

        public volatile bool HoldExists;

        public ManualResetEventSlim ExistsReached { get; } = new();

        public ManualResetEventSlim Release { get; } = new();

        public int InfoCount => Volatile.Read(ref _infoCount);

        protected override TypedRedisValue Exists(RedisClient client, in RedisRequest request)
        {
            if (HoldExists)
            {
                ExistsReached.Set();
                Release.Wait(TimeSpan.FromSeconds(30));
            }
            return base.Exists(client, in request);
        }

        protected override TypedRedisValue Info(RedisClient client, in RedisRequest request)
        {
            Interlocked.Increment(ref _infoCount);
            return base.Info(client, in request);
        }
    }
}
