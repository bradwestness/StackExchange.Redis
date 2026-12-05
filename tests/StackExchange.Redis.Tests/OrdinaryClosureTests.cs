using System;
using System.Collections.Concurrent;
using System.Linq;
using System.Net;
using System.Net.Sockets;
using System.Threading;
using System.Threading.Tasks;
using Xunit;

namespace StackExchange.Redis.Tests;

/// <summary>
/// A connection closing - killed by the server, failed by the client, or disposed - is an ordinary event, reported
/// as a connection failure. It is never an internal library fault: not <see cref="ConnectionFailureType.InternalFailure"/>,
/// not a reply paired with the wrong caller, and not announced through <see cref="IConnectionMultiplexer.InternalError"/>,
/// which reads as a client bug. #3167 was the v3 instance (a write losing its connection reported as
/// "Output pipe not initialized"); that write path is gone, but the contract on the still-public event is not, and
/// the connection manager raises it from a dozen places.
/// </summary>
public class OrdinaryClosureTests(ITestOutputHelper log)
{
    /// <summary>
    /// The deterministic half: every connection is killed while the server refuses new ones, so the background
    /// re-dials - the subscription connection's, which is dialled fire-and-forget, among them - fail. Those dials
    /// have nobody to throw to, and used to report the failure through <c>InternalError</c>.
    /// </summary>
    [Fact]
    public async Task RefusedRedialsAreNotInternalErrors()
    {
        using var server = new RefusingServer();
        var config = server.GetClientConfig();
        config.AbortOnConnectFail = false;
        config.ReconnectRetryPolicy = new LinearRetry(100); // so recovery is not waiting out an exponential back-off

        var internalErrors = new ConcurrentQueue<Exception>();
        var conn = await ConnectionMultiplexer.ConnectAsync(config);
        conn.InternalError += (_, args) => internalErrors.Enqueue(args.Exception);
        try
        {
            var db = conn.GetDatabase();
            await db.PingAsync();
            await conn.GetSubscriber().SubscribeAsync(RedisChannel.Literal(nameof(RefusedRedialsAreNotInternalErrors)), (_, _) => { });

            server.Refusing = true;
            server.ForAllClients(c => c.Kill());

            // wait until the client has tried, and been refused, more than once - then a little longer, for the
            // failed dials' handlers to have run
            var deadline = DateTime.UtcNow.AddSeconds(10);
            while (Volatile.Read(ref server.Refused) < 3 && DateTime.UtcNow < deadline)
            {
                await Task.Delay(50);
            }
            await Task.Delay(250);
            log.WriteLine($"refused {Volatile.Read(ref server.Refused)} connection attempts");
            Assert.True(Volatile.Read(ref server.Refused) >= 3, "expected the client to re-dial, and be refused");

            // and once the server accepts again, the connection comes back
            server.Refusing = false;
            for (int attempt = 0; ; attempt++)
            {
                try
                {
                    await db.PingAsync();
                    break;
                }
                catch (RedisConnectionException) when (attempt < 10)
                {
                    // a command queued during the outage can still time out in the backlog; the next one gets through
                }
            }
        }
        finally
        {
            await conn.DisposeAsync();
        }

        foreach (var ex in internalErrors.Take(5))
        {
            log.WriteLine("----");
            log.WriteLine(ex.ToString());
        }
        Assert.Empty(internalErrors);
    }

    private sealed class RefusingServer : InProcessTestServer
    {
        public volatile bool Refusing;
        public int Refused;

        protected override ValueTask OnAcceptClientAsync(EndPoint endpoint)
        {
            if (Refusing)
            {
                Interlocked.Increment(ref Refused);
                throw new SocketException((int)SocketError.ConnectionRefused);
            }
            return base.OnAcceptClientAsync(endpoint);
        }
    }

    /// <summary>
    /// The racing half: closures landing at arbitrary points in live traffic, which covers paths the deterministic
    /// test above cannot aim at.
    /// </summary>
    [Fact]
    public async Task ClosuresRacingTrafficAreNeverInternalErrors()
    {
        using var server = new InProcessTestServer(); // no log: it would record every one of thousands of commands
        var config = server.GetClientConfig(); // with pub/sub, so the subscription connection is torn down too
        config.AbortOnConnectFail = false;
        config.AllowSimulateConnectionFailure = true;

        var internalErrors = new ConcurrentQueue<Exception>();
        var internalFailures = new ConcurrentQueue<Exception>();
        var integrityFailures = new ConcurrentQueue<Exception>();
        long ops = 0, faults = 0;
        int kills = 0;

        void Record(Exception ex)
        {
            Interlocked.Increment(ref faults);
            for (Exception? walk = ex; walk is not null; walk = walk.InnerException)
            {
                if (walk is RedisConnectionException { FailureType: ConnectionFailureType.InternalFailure })
                {
                    internalFailures.Enqueue(ex);
                }
                else if (walk is RedisConnectionException { FailureType: ConnectionFailureType.ResponseIntegrityFailure })
                {
                    integrityFailures.Enqueue(ex);
                }
            }
        }

        var conn = await ConnectionMultiplexer.ConnectAsync(config);
        conn.InternalError += (_, args) => internalErrors.Enqueue(args.Exception);
        try
        {
            var db = conn.GetDatabase();
            var key = (RedisKey)nameof(ClosuresRacingTrafficAreNeverInternalErrors);
            await db.StringSetAsync(key, "value");
            await conn.GetSubscriber().SubscribeAsync(RedisChannel.Literal(nameof(OrdinaryClosureTests)), (_, _) => { });
            var endpoint = Assert.Single(conn.GetEndPoints());

            using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(2));
            var token = cts.Token;

            // concurrent callers, so there is always something in flight (and queued) when a connection goes
            var writers = Enumerable.Range(0, 8).Select(i => Task.Run(async () =>
            {
                while (!token.IsCancellationRequested)
                {
                    try
                    {
                        if ((i & 1) == 0)
                        {
                            await db.StringGetAsync(key);
                        }
                        else
                        {
                            await db.StringSetAsync(key, "value");
                        }
                        Interlocked.Increment(ref ops);
                    }
                    catch (Exception ex)
                    {
                        Record(ex);
                    }
                }
            })).ToArray();

            // ...while connections close under them: alternately from the server's end, and from the client's
            while (!token.IsCancellationRequested)
            {
                if ((kills++ & 1) == 0)
                {
                    server.ForAllClients(c => c.Kill());
                }
                else
                {
                    conn.GetServer(endpoint).SimulateConnectionFailure(SimulatedFailureType.All);
                }
                try
                {
                    await Task.Delay(25, token);
                }
                catch (OperationCanceledException)
                {
                    break;
                }
            }

            await Task.WhenAll(writers);

            // and the connection still works afterwards: closures are recovered from, not just survived
            await db.PingAsync();
        }
        finally
        {
            await conn.DisposeAsync(); // disposal is an ordinary closure too, so the handler stays attached through it
        }

        log.WriteLine($"ops: {Volatile.Read(ref ops)}, faults: {Volatile.Read(ref faults)}, kills: {kills}");
        log.WriteLine($"internal errors: {internalErrors.Count}, internal failures: {internalFailures.Count}, integrity failures: {integrityFailures.Count}");
        foreach (var ex in internalErrors.Concat(internalFailures).Concat(integrityFailures).Take(5))
        {
            log.WriteLine("----");
            log.WriteLine(ex.ToString());
        }

        // only meaningful if the race actually ran; if these trip, the test stopped doing its job
        Assert.True(kills > 10, $"expected the kill loop to run, got {kills}");
        Assert.True(Volatile.Read(ref ops) > 100, $"expected the callers to run, got {Volatile.Read(ref ops)} ops");
        Assert.True(Volatile.Read(ref faults) > 0, "expected the closures to have visible fallout");

        Assert.Empty(internalErrors);
        Assert.Empty(internalFailures);
        Assert.Empty(integrityFailures);
    }
}
