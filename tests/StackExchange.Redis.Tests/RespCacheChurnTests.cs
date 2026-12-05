using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using StackExchange.Redis.Caching;
using Xunit;

namespace StackExchange.Redis.Tests;

/// <summary>
/// What the cache does when the keyspace it is caching is also being written.
/// </summary>
/// <remarks>
/// <para>
/// Found by the RespFest cache league: on its `cache-churn-conc64` scenario - 1 KiB GETs over a
/// 1000-key space with one operation in ten a SET, 64 concurrent callers - this cache served
/// <b>0.0%</b> of reads from memory, measured at the server, while every other client in the league
/// served 58-82%. It was not slower; it was absent. The cached build was measurably slower than the
/// same build with caching switched off, which is what a cache that never hits costs.
/// </para>
/// <para>
/// The arithmetic says a correct cache should hit here. At that rate a given key is read roughly
/// every 1.6ms and written roughly every 14.6ms, so about nine reads separate consecutive writes and
/// only the first of them has to miss - an expected hit rate near 89%, which is about what the other
/// clients measured. So 0% is this cache's bug rather than the others' staleness.
/// </para>
/// </remarks>
[Collection(NonParallelCollection.Name)]
public class RespCacheChurnTests(ITestOutputHelper output) : TestBase(output)
{
    private async Task<(ConnectionMultiplexer Muxer, RespClientCache Cache)> TrackedAsync(CacheOptions options)
    {
        var config = new ConfigurationOptions
        {
            EndPoints = { { TestConfig.Current.PrimaryServer, TestConfig.Current.PrimaryPort } },
            Protocol = RedisProtocol.Resp3,
            ClientCache = options,
            AllowAdmin = true,
            ClientName = "churn-" + Guid.NewGuid().ToString("N"), // so the stall watchdog can find this connection in CLIENT LIST
        };

        ConnectionMultiplexer muxer;
        try
        {
            muxer = await ConnectionMultiplexer.ConnectAsync(config, Writer);
        }
        catch (Exception ex)
        {
            Assert.Skip("Unable to connect to server: " + ex.Message);
            throw;
        }

        var cache = muxer.ClientCache;
        Assert.NotNull(cache);
        return (muxer, cache);
    }

    /// <param name="shape">
    /// Which <see cref="CacheOptions"/> to use. "scoped" declares a prefix, as the suite's other cache
    /// tests do, so it negotiates BCAST with a PREFIX; "unscoped" declares none, so it negotiates plain tracking;
    /// "benchmark" is exactly what the RespFest entry configures. Whichever of these behaves differently
    /// is the finding.
    /// </param>
    [Theory]
    [InlineData("scoped", false, 16, 200)]
    [InlineData("unscoped", false, 16, 200)]
    [InlineData("benchmark", false, 16, 200)]
    // the benchmark's own surface and scale, bisected one dimension at a time
    [InlineData("benchmark", true, 16, 200)]
    [InlineData("benchmark", true, 64, 200)]
    [InlineData("benchmark", true, 64, 1000)]
    [InlineData("benchmark", false, 64, 1000)]
    public async Task ChurnDoesNotDisableTheCache(string shape, bool viaContext, int callers, int keyCount)
    {
        var me = Me() + shape + Guid.NewGuid().ToString("N");
        var (muxer, cache) = await TrackedAsync(shape switch
        {
            "scoped" => new CacheOptions { Admission = CacheAdmission.OnFirstMiss, Prefixes = [me] },
            // exactly what the RespFest entry configures, so a difference here is the difference
            "benchmark" => new CacheOptions
            {
                Admission = CacheAdmission.OnFirstMiss,
                Enabled = true,
                MaxBytes = 32L * 1024 * 1024,
                DefaultPolicy = new CachePolicy { TimeToLive = TimeSpan.FromHours(1) },
            },
            _ => new CacheOptions { Admission = CacheAdmission.OnFirstMiss },
        });
        using var _ = muxer;

        // The benchmark reads through GetDatabaseContext().Strings, not IDatabase.Strings. Both end up
        // at the same group methods, but only one of them is what actually posted 0%.
        var db = viaContext ? muxer.GetDatabaseContext().Strings : muxer.GetDatabase().Strings;
        int Keys = keyCount, Callers = callers;
        const int PerCaller = 1500;
        var payload = new string('x', 1024);
        var keys = Enumerable.Range(0, Keys).Select(i => (RedisKey)$"{me}:{i}").ToArray();

        foreach (var key in keys) await db.SetAsync(key, payload);
        foreach (var key in keys) await db.GetAsync(key); // warm

        // The league measures hit rate at the SERVER - an operation answered from cache is one the
        // server never sees - precisely so a client cannot overstate itself. Do the same here, rather
        // than deriving it from counters whose meaning has to be assumed.
        using var admin = await ConnectionMultiplexer.ConnectAsync(
            TestConfig.Current.PrimaryServerAndPort + ",allowAdmin=true", Writer);
        var server = admin.GetServer(admin.GetEndPoints()[0]);
        async Task<long> CommandsAsync()
        {
            var info = await server.InfoAsync("stats");
            var stat = info.SelectMany(g => g).First(p => p.Key == "total_commands_processed");
            return long.Parse(stat.Value);
        }

        var storedBefore = cache.Stored;
        var commandsBefore = await CommandsAsync();
        var reads = 0L;
        var progress = 0L;
        using var stop = new CancellationTokenSource();
        var watchdog = StallWatchdogAsync(muxer, server, () => Interlocked.Read(ref progress), stop.Token);

        await Task.WhenAll(Enumerable.Range(0, Callers).Select(caller => Task.Run(async () =>
        {
            var position = caller;
            for (var n = 0; n < PerCaller; n++)
            {
                var key = keys[position % Keys];
                position += Callers;

                // one op in ten rewrites the key it touches, as the scenario does
                if (n % 10 == 9)
                {
                    await db.SetAsync(key, payload);
                }
                else
                {
                    await db.GetAsync(key);
                    Interlocked.Increment(ref reads);
                }

                Interlocked.Increment(ref progress);
            }
        })));

        stop.Cancel();
        await watchdog;
        var fills = cache.Stored - storedBefore;
        var writes = (long)Callers * PerCaller / 10;
        // Every write must reach the server; only reads can be served locally. Anything above the
        // write count is a read that went to the server, so the rest were served from cache.
        var commands = await CommandsAsync() - commandsBefore - 1; // -1 for the INFO itself
        var readsToServer = Math.Max(0, commands - writes);
        var hits = reads - readsToServer;

        Log($"shape={shape} ctx={viaContext} callers={callers} keys={keyCount} reads={reads} writes={writes}");
        Log($"  serverCommands={commands} readsToServer={readsToServer} hits={hits} ({100.0 * hits / reads:F1}%) fills={fills}");
        Log($"  stored={cache.Stored} refreshes={cache.Refreshes} raced={cache.RefusedRaced} notTracked={cache.RefusedNotTracked} flags={cache.RefusedByFlags}");
        Log($"  noKeys={cache.RefusedNoKeys} error={cache.RefusedError} tooLarge={cache.RefusedTooLarge}");
        Log($"  count={cache.Count} bytes={cache.Bytes} evicted={cache.Evicted} expired={cache.Expired}");
        Log($"  servedStale={cache.ServedStale} coalesced={cache.Coalesced} redundant={cache.RedundantFills}");
        Log($"  trackedKeys={cache.TrackedKeyCount} inFlight={cache.InFlightCount}");

        // Deliberately far below the ~89% the arithmetic predicts: this is asserting that the cache
        // does something at all under write traffic, not that it is optimal.
        Assert.True(hits > reads / 4, $"cache served {100.0 * hits / reads:F1}% of {reads} reads under churn");
    }

    /// <summary>
    /// If the callers stop making progress, say where the connection stopped - before the 5s timeout ends the test
    /// and takes the evidence with it.
    /// </summary>
    /// <remarks>
    /// The "nothing inbound" stall this class has shown on CI (one case in roughly ten runs, never locally, not in
    /// thousands of looped runs on Linux) times out with every caller waiting and the timed-out SET at the head of
    /// the queue. Byte counts alone cannot say which half stopped: the client counts bytes as sent when it stages
    /// them and as received when the parser hands them on. So this reports both sides' counters - the client's, and
    /// the server's own for this connection (<c>tot-net-in</c>/<c>tot-net-out</c>, <c>qbuf</c>, <c>cmd</c>) - twice,
    /// a second apart. Server received less than the client staged: the write half. Server sent more than the
    /// client parsed: the read half. Both agree and the server is busy: not this library.
    /// </remarks>
    private async Task StallWatchdogAsync(ConnectionMultiplexer muxer, IServer admin, Func<long> progress, CancellationToken stop)
    {
        try
        {
            long last = -1;
            var since = System.Diagnostics.Stopwatch.StartNew();
            while (true)
            {
                await Task.Delay(100, stop);
                var now = progress();
                if (now != last)
                {
                    last = now;
                    since.Restart();
                    continue;
                }

                if (since.ElapsedMilliseconds < 2500) continue;

                Log($"STALL: no progress for {since.ElapsedMilliseconds}ms at {now} operations");
                for (var sample = 0; sample < 2; sample++)
                {
                    var endpoint = muxer.GetEndPoints()[0];
                    var connection = muxer.Connections.InteractiveEndpoint(endpoint).ConnectionForDiagnostics;
                    if (connection is null)
                    {
                        Log("  client: no connection");
                    }
                    else
                    {
                        var transport = connection.Transport is RESPite.Transports.StreamDuplexTransport stream
                            ? stream.DescribeForDiagnostics() : connection.Transport.GetType().Name;
                        Log($"  client: sent={connection.BytesSent} received={connection.BytesReceived} pending={connection.PendingCount} closed={connection.IsClosed}; {transport}");
                    }

                    var clientName = muxer.ClientName;
                    foreach (var client in await admin.ClientListAsync())
                    {
                        if (client.Name == clientName) Log($"  server: {client.Raw}");
                    }

                    if (sample == 0) await Task.Delay(1000, stop);
                }

                return; // once is enough; the test's own timeout reports the rest
            }
        }
        catch (OperationCanceledException)
        {
            // finished without stalling
        }
        catch (Exception ex)
        {
            Log($"stall watchdog failed: {ex.Message}"); // diagnostics must never fail the test themselves
        }
    }
}
