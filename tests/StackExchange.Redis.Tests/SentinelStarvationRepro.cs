using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Linq;
using System.Net;
using System.Threading;
using System.Threading.Tasks;
using Xunit;

namespace StackExchange.Redis.Tests;

// PR #3301 review repro: N sentinel-managed multiplexers, 6 sentinel routes, a replica that vanishes for good.
// Measures thread-pool scheduling delay with a probe queued every 50ms, plus whether the reconnect timer ever stops.
public class SentinelStarvationRepro(ITestOutputHelper log)
{
    private const string ServiceName = "mymaster";
    private static readonly EndPoint PrimaryA = new IPEndPoint(IPAddress.Parse("192.0.2.1"), 6379);
    private static readonly EndPoint ReplicaB = new IPEndPoint(IPAddress.Parse("192.0.2.2"), 6379);

    [Theory]
    //    [InlineData(1, 0, false)]
    //    [InlineData(11, 0, false)]
    //    [InlineData(11, 300, false)]
    [InlineData(11, 300, true)]
    public async Task Repro(int muxerCount, int sentinelDelayMs, bool staleSentinel)
    {
        ThreadPool.GetMinThreads(out var oldW, out var oldIo);
        ThreadPool.SetMinThreads(Environment.ProcessorCount, Environment.ProcessorCount); // production default, not the test suite's 64
        ThreadPool.GetMinThreads(out var minW, out var minIo);
        log.WriteLine($"ProcessorCount={Environment.ProcessorCount} minWorkers={minW} minIo={minIo}");

        using var data = new InProcessTestServer(null, PrimaryA);
        data.AddReplicaNode(ReplicaB, PrimaryA);
        var sentinels = new List<InProcessSentinelServer>();
        for (int i = 0; i < 6; i++)
        {
            var s = new InProcessSentinelServer(data, ServiceName, PrimaryA, new IPEndPoint(IPAddress.Parse("192.0.2." + (10 + i)), 26379), null);
            if (sentinelDelayMs > 0) s.BeforePrimaryReplyAsync = () => Task.Delay(sentinelDelayMs);
            sentinels.Add(s);
        }

        var muxers = new List<ConnectionMultiplexer>();
        int failedEvents = 0;
        try
        {
            for (int i = 0; i < muxerCount; i++)
            {
                var config = data.GetClientConfig();
                config.EndPoints.Clear();
                foreach (var s in sentinels) config.EndPoints.Add(s.GetEndPoints().First());
                config.ServiceName = ServiceName;
                config.Tunnel = InProcessSentinelServer.CreateTunnel([data, .. sentinels]);
                var m = await ConnectionMultiplexer.ConnectAsync(config);
                m.ConnectionFailed += (_, e) => { if (e.ConnectionType == ConnectionType.Interactive) Interlocked.Increment(ref failedEvents); };
                muxers.Add(m);
            }
            Assert.All(muxers, m => Assert.Contains(ReplicaB, m.GetEndPoints()));

            // sentinel names a node that is still a replica: recovery legitimately keeps polling
            if (staleSentinel) foreach (var s in sentinels) s.Primary = ReplicaB;

            if (staleSentinel)
            {
                // replica stays; only the recovery trigger
            }
            else
            {
            // the replica pod is replaced: old address gone for good, nothing announced
            Assert.True(data.TryGetNode(ReplicaB, out var node));
            node.UpdateSlots([]);
            Assert.True(data.RemoveNode(ReplicaB));
            data.ForAllClients(c => { if (ReferenceEquals(c.Node, node)) c.Dispose(); });

            var wait = Stopwatch.StartNew();
            while (muxers.Any(m => m.GetServer(ReplicaB).IsConnected) && wait.Elapsed < TimeSpan.FromSeconds(20)) await Task.Delay(100);
            log.WriteLine($"B disconnected on all after {wait.ElapsedMilliseconds}ms? {!muxers.Any(m => m.GetServer(ReplicaB).IsConnected)}");
            }
            await Task.Delay(2000);
            if (failedEvents == 0)
            {
                log.WriteLine("no natural ConnectionFailed; delivering it as the bridge would");
                foreach (var m in muxers) m.sentinelConnection!.OnManagedConnectionFailed(m, new ConnectionFailedEventArgs(null, m, ReplicaB, ConnectionType.Interactive, ConnectionFailureType.SocketClosed, null, null));
                await Task.Delay(2000);
            }
            log.WriteLine($"after removal: failedEvents={failedEvents} B connected on [0]={muxers[0].GetServer(ReplicaB).IsConnected} timers={muxers.Count(m => m.sentinelPrimaryReconnectTimer is not null)}");
            int queriesBefore = sentinels.Sum(s => s.PrimaryQueries);
            var delays = new List<double>();
            var load = 0L;
            var sw = Stopwatch.StartNew();
            var cts = new CancellationTokenSource(TimeSpan.FromSeconds(15));
            var loadTask = Task.Run(async () =>
            {
                while (!cts.IsCancellationRequested)
                {
                    try { await Task.WhenAll(muxers.Select(m => m.GetDatabase().StringGetAsync("k"))); Interlocked.Increment(ref load); }
                    catch { }
                    await Task.Delay(10);
                }
            });
            while (!cts.IsCancellationRequested)
            {
                long queued = Stopwatch.GetTimestamp();
                var tcs = new TaskCompletionSource<double>(TaskCreationOptions.RunContinuationsAsynchronously);
                ThreadPool.UnsafeQueueUserWorkItem(_ => tcs.TrySetResult((Stopwatch.GetTimestamp() - queued) * 1000.0 / Stopwatch.Frequency), null);
                delays.Add(await tcs.Task);
                await Task.Delay(50);
            }
            await loadTask;
            int queries = sentinels.Sum(s => s.PrimaryQueries) - queriesBefore;
            int timers = muxers.Count(m => m.sentinelPrimaryReconnectTimer is not null);
            delays.Sort();
            log.WriteLine($"stale={staleSentinel} N={muxerCount} delay={sentinelDelayMs}ms probes={delays.Count} max={delays[^1]:0.00}ms p99={delays[(int)(delays.Count * 0.99)]:0.00}ms over100ms={delays.Count(d => d > 100)} over500ms={delays.Count(d => d > 500)}");
            log.WriteLine($"primary queries in 15s={queries}; timers still active={timers}/{muxerCount}; load rounds={load}; threads={ThreadPool.ThreadCount}");
            log.WriteLine($"endpoints[0]: {string.Join(",", muxers[0].GetEndPoints().Select(e => Format.ToString(e)))}");
        }
        finally
        {
            foreach (var m in muxers) await m.DisposeAsync();
            foreach (var s in sentinels) s.Dispose();
            ThreadPool.SetMinThreads(oldW, oldIo);
        }
    }
}
