using System;
using System.Net;
using System.Threading;
using System.Threading.Tasks;
using StackExchange.Redis.Availability;
using StackExchange.Redis.Server;
using Xunit;

namespace StackExchange.Redis.Tests;

/// <summary>
/// <see cref="ConnectionMultiplexer.ReauthenticateAsync"/> exists for token-based credential rotation (#3372):
/// the dedicated subscription connection cannot be reached via <see cref="IServer"/> commands, so before this
/// API its authentication could only lapse and reconnect - losing any publications in the window. The counts
/// here are asserted from the server's side - how many <c>AUTH</c> commands actually arrived - because the
/// routing (which connections get one) is the thing the API is for.
/// </summary>
public class ReauthenticateTests(ITestOutputHelper log)
{
    private const string Password = "p@55word";

    private sealed class AuthCountingServer(ITestOutputHelper log, EndPoint? endpoint = null) : InProcessTestServer(log, endpoint)
    {
        private int _authCommands, _subscriberAuthCommands;
        public int AuthCommands => Volatile.Read(ref _authCommands);

        /// <summary>
        /// <c>AUTH</c> commands that arrived on a connection with live subscriptions - the connection that
        /// #3372 reports as unreachable. This is the count that proves the routing.
        /// </summary>
        public int SubscriberAuthCommands => Volatile.Read(ref _subscriberAuthCommands);

        /// <summary>
        /// Refuse <c>AUTH</c> on connections with live subscriptions, to simulate the subscription connection's
        /// refresh failing while the interactive one succeeds.
        /// </summary>
        public bool RejectSubscriberAuth { get; set; }

        public override TypedRedisValue Execute(RedisClient client, in RedisRequest request)
        {
            if (request.Count > 0 && string.Equals(request.GetString(0), "auth", StringComparison.OrdinalIgnoreCase))
            {
                Interlocked.Increment(ref _authCommands);
                if (client.IsSubscriber)
                {
                    Interlocked.Increment(ref _subscriberAuthCommands);
                    if (RejectSubscriberAuth) return TypedRedisValue.Error("ERR simulated AUTH failure");
                }
            }
            return base.Execute(client, in request);
        }
    }

    private async Task<(AuthCountingServer Server, ConnectionMultiplexer Connection)> ConnectAsync(
        RedisProtocol protocol,
        bool sharedSubscriptionConnection = false,
        bool withPassword = true,
        CapturingLogger? logs = null,
        Action<ConfigurationOptions>? configure = null)
    {
        var server = new AuthCountingServer(log);
        if (withPassword) server.Password = Password;
        var config = server.GetClientConfig();
        config.Protocol = protocol;
        config.SharedSubscriptionConnection = sharedSubscriptionConnection;
        if (withPassword) config.Password = Password;
        if (logs is not null) config.LoggerFactory = logs;
        configure?.Invoke(config);
        var conn = await ConnectionMultiplexer.ConnectAsync(config);
        return (server, conn);
    }

    /// <summary>
    /// Subscribes and proves delivery, so that the dedicated subscription connection (when there is one) is
    /// fully established before the reauthentication under test.
    /// </summary>
    private static async Task<(RedisChannel Channel, Func<int> Received)> SubscribeAndVerifyAsync(ConnectionMultiplexer conn)
    {
        var channel = RedisChannel.Literal("reauth-channel");
        int received = 0;
        await conn.GetSubscriber().SubscribeAsync(channel, (_, _) => Interlocked.Increment(ref received));
        await AssertDeliversAsync(conn, channel, () => Volatile.Read(ref received));
        return (channel, () => Volatile.Read(ref received));
    }

    /// <summary>
    /// Published repeatedly, because pub/sub is fire-and-forget: a publication sent while the subscription is
    /// still settling is simply dropped, and one publish cannot distinguish that from a broken route.
    /// </summary>
    private static async Task AssertDeliversAsync(ConnectionMultiplexer conn, RedisChannel channel, Func<int> received)
    {
        var before = received();
        var delivered = await Poll.UntilAsync(
            () =>
            {
                if (received() > before) return true;
                conn.GetSubscriber().Publish(channel, "ping", CommandFlags.FireAndForget);
                return received() > before;
            },
            timeoutMilliseconds: 10_000,
            pollMilliseconds: 100);
        Assert.True(delivered, "expected pub/sub delivery");
    }

    [Fact]
    public async Task Resp3DualReauthenticatesBothConnections()
    {
        var (server, conn) = await ConnectAsync(RedisProtocol.Resp3);
        using (server)
        await using (conn)
        {
            var (channel, received) = await SubscribeAndVerifyAsync(conn);

            var before = server.AuthCommands;
            var count = await conn.ReauthenticateAsync();

            Assert.Equal(2, count); // interactive + dedicated subscription
            Assert.Equal(2, server.AuthCommands - before);
            Assert.Equal(1, server.SubscriberAuthCommands); // one landed on the actively-subscribed connection
            await AssertDeliversAsync(conn, channel, received); // the subscription survived
        }
    }

    [Fact]
    public async Task Resp3SharedReauthenticatesTheOneConnection()
    {
        var (server, conn) = await ConnectAsync(RedisProtocol.Resp3, sharedSubscriptionConnection: true);
        using (server)
        await using (conn)
        {
            var (channel, received) = await SubscribeAndVerifyAsync(conn);

            var before = server.AuthCommands;
            var count = await conn.ReauthenticateAsync();

            Assert.Equal(1, count);
            Assert.Equal(1, server.AuthCommands - before);
            await AssertDeliversAsync(conn, channel, received);
        }
    }

    [Fact]
    public async Task Resp2SubscribedSkipsTheSubscriptionConnection()
    {
        // subscriber mode rejects AUTH under RESP2, so that connection must be left alone -
        // it relies on the disconnect/reconnect cycle when its authentication lapses
        var (server, conn) = await ConnectAsync(RedisProtocol.Resp2);
        using (server)
        await using (conn)
        {
            var (channel, received) = await SubscribeAndVerifyAsync(conn);

            var before = server.AuthCommands;
            var count = await conn.ReauthenticateAsync();

            Assert.Equal(1, count); // interactive only
            Assert.Equal(1, server.AuthCommands - before);
            Assert.Equal(0, server.SubscriberAuthCommands); // nothing was sent at the subscriber-mode connection
            await AssertDeliversAsync(conn, channel, received);
        }
    }

    [Fact]
    public async Task Resp2SubscribedWithAllowReconnectRecyclesTheSubscriptionConnection()
    {
        // on a server that *enforces* credential expiry, waiting for the lapse loses publications at a
        // moment of the server's choosing; AllowReconnect trades that for a controlled recycle now
        var (server, conn) = await ConnectAsync(RedisProtocol.Resp2);
        using (server)
        await using (conn)
        {
            var (channel, received) = await SubscribeAndVerifyAsync(conn);
            var failures = new System.Collections.Concurrent.ConcurrentQueue<ConnectionFailedEventArgs>();
            conn.ConnectionFailed += (_, e) => failures.Enqueue(e);

            var before = server.AuthCommands;
            var count = await conn.ReauthenticateAsync(ReauthenticateOptions.AllowReconnect);

            Assert.Equal(2, count); // interactive AUTH + subscription recycle

            // the recycle is reported as what it is, so that monitoring does not blame it on server maintenance
            Assert.True(await Poll.UntilAsync(() => !failures.IsEmpty), "the recycle should raise ConnectionFailed");
            var failure = Assert.Single(failures);
            Assert.Equal(ConnectionFailureType.Reauthentication, failure.FailureType);
            Assert.Equal(ConnectionType.Subscription, failure.ConnectionType);
            // the recycle completes asynchronously: the replacement connection's handshake carries its own
            // AUTH, so the server eventually sees two - one in-place, one from the fresh handshake
            Assert.True(
                await Poll.UntilAsync(() => server.AuthCommands - before >= 2),
                "the recycled subscription connection should re-authenticate via its handshake");
            await AssertDeliversAsync(conn, channel, received); // and the subscription was restored
        }
    }

    // The ad-hoc mirror: existing rotation callers (the Microsoft.Azure.StackExchangeRedis extension does
    // `server.ExecuteAsync("AUTH", user, password)` per server on token refresh) predate ReauthenticateAsync,
    // so an ad-hoc AUTH against an IServer is shadowed onto that server's dedicated subscription connection
    // wherever ReauthenticateAsync itself would AUTH it in place - giving those callers the fix for free.

    [Fact]
    public async Task Resp3AdHocServerAuthMirrorsToSubscriptionConnection()
    {
        var (server, conn) = await ConnectAsync(RedisProtocol.Resp3);
        using (server)
        await using (conn)
        {
            var (channel, received) = await SubscribeAndVerifyAsync(conn);

            var before = server.AuthCommands;
            var result = await conn.GetServer(conn.GetEndPoints()[0]).ExecuteAsync("AUTH", Password);
            Assert.Equal("OK", result.ToString());

            // the shadow is fire-and-forget relative to the caller's command, so poll for it
            Assert.True(
                await Poll.UntilAsync(() => server.AuthCommands - before >= 2),
                "the ad-hoc AUTH should be mirrored to the subscription connection");
            Assert.Equal(2, server.AuthCommands - before);
            Assert.Equal(1, server.SubscriberAuthCommands);
            await AssertDeliversAsync(conn, channel, received); // the subscription survived
        }
    }

    [Fact]
    public async Task FailedMirroredAuthIsLogged()
    {
        // the caller only sees the interactive connection's reply, so a failure on the subscription
        // connection must surface via the logger rather than vanish
        var logs = new CapturingLogger();
        var (server, conn) = await ConnectAsync(RedisProtocol.Resp3, logs: logs);
        using (server)
        await using (conn)
        {
            var (channel, received) = await SubscribeAndVerifyAsync(conn);
            server.RejectSubscriberAuth = true;

            var result = await conn.GetServer(conn.GetEndPoints()[0]).ExecuteAsync("AUTH", Password);
            Assert.Equal("OK", result.ToString());

            const string Fragment = "could not be applied to the subscription connection";
            Assert.True(
                await Poll.UntilAsync(() => logs.Matching(Fragment).Count > 0),
                "expected the failed mirrored AUTH to be logged; got:\n" + logs.All);
            Assert.Single(logs.Matching(Fragment));
            await AssertDeliversAsync(conn, channel, received); // a rejected AUTH leaves the subscription intact
        }
    }

    [Fact]
    public async Task Resp2UnsubscribedAdHocServerAuthMirrorsToSubscriptionConnection()
    {
        // a RESP2 subscription connection with no live subscriptions is not in subscriber mode, so it
        // can (and should) be refreshed in place, exactly as ReauthenticateAsync does; established by
        // subscribing then unsubscribing, because the connection only exists once something subscribes
        var (server, conn) = await ConnectAsync(RedisProtocol.Resp2);
        using (server)
        await using (conn)
        {
            var (channel, _) = await SubscribeAndVerifyAsync(conn);
            await conn.GetSubscriber().UnsubscribeAsync(channel);

            var before = server.AuthCommands;
            var result = await conn.GetServer(conn.GetEndPoints()[0]).ExecuteAsync("AUTH", Password);
            Assert.Equal("OK", result.ToString());

            Assert.True(
                await Poll.UntilAsync(() => server.AuthCommands - before >= 2),
                "the ad-hoc AUTH should be mirrored to the idle subscription connection");
            Assert.Equal(2, server.AuthCommands - before);
        }
    }

    [Fact]
    public async Task Resp2SubscribedAdHocServerAuthLeavesTheSubscriberConnectionAlone()
    {
        // subscriber mode rejects AUTH under RESP2: mirroring there would only generate a protocol
        // error on the connection, so the shadow is suppressed - the lapse/reconnect cycle (or an
        // explicit ReauthenticateAsync with AllowReconnect) remains the route for this case
        var (server, conn) = await ConnectAsync(RedisProtocol.Resp2);
        using (server)
        await using (conn)
        {
            var (channel, received) = await SubscribeAndVerifyAsync(conn);

            var before = server.AuthCommands;
            var result = await conn.GetServer(conn.GetEndPoints()[0]).ExecuteAsync("AUTH", Password);
            Assert.Equal("OK", result.ToString());

            // a full pub/sub round-trip gives any (wrongly) issued shadow time to arrive
            await AssertDeliversAsync(conn, channel, received);
            Assert.Equal(1, server.AuthCommands - before);
            Assert.Equal(0, server.SubscriberAuthCommands);
        }
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task EveryAdHocServerAuthOverloadMirrors(bool async, bool withDatabase)
    {
        // the mirror is wired into each IServer.Execute[Async] overload separately, so cover each of them
        var (server, conn) = await ConnectAsync(RedisProtocol.Resp3);
        using (server)
        await using (conn)
        {
            await SubscribeAndVerifyAsync(conn);
            var target = conn.GetServer(conn.GetEndPoints()[0]);
            object[] args = [Password];

            var before = server.AuthCommands;
            var result = (async, withDatabase) switch
            {
                (false, false) => target.Execute("AUTH", args),
                (false, true) => target.Execute(null, "AUTH", args),
                (true, false) => await target.ExecuteAsync("AUTH", args),
                (true, true) => await target.ExecuteAsync(null, "AUTH", args),
            };
            Assert.Equal("OK", result.ToString());

            Assert.True(
                await Poll.UntilAsync(() => server.AuthCommands - before >= 2),
                "the ad-hoc AUTH should be mirrored to the subscription connection");
            Assert.Equal(2, server.AuthCommands - before);
            Assert.Equal(1, server.SubscriberAuthCommands);
        }
    }

    /// <summary>
    /// Allows a single enumeration. <see cref="ICollection{T}.CopyTo"/> - how the mirror takes its copy - does
    /// not count, so this only throws if the arguments are enumerated twice: once for the caller's own
    /// command, and again for a shadow that shares the caller's collection instead of copying it.
    /// </summary>
    private sealed class EnumerateOnce(params object[] items) : System.Collections.Generic.ICollection<object>
    {
        private int _enumerations;
        public int Count => items.Length;
        public bool IsReadOnly => true;
        public void CopyTo(object[] array, int arrayIndex) => items.CopyTo(array, arrayIndex);
        public System.Collections.Generic.IEnumerator<object> GetEnumerator()
        {
            if (Interlocked.Increment(ref _enumerations) > 1)
            {
                throw new InvalidOperationException("the caller's arguments were enumerated more than once");
            }
            return ((System.Collections.Generic.IEnumerable<object>)items).GetEnumerator();
        }
        System.Collections.IEnumerator System.Collections.IEnumerable.GetEnumerator() => GetEnumerator();
        public void Add(object item) => throw new NotSupportedException();
        public void Clear() => throw new NotSupportedException();
        public bool Contains(object item) => throw new NotSupportedException();
        public bool Remove(object item) => throw new NotSupportedException();
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task MirroredAuthDoesNotShareTheCallersArguments(bool async)
    {
        // the shadow can be written after Execute returns, when the caller may clear or reuse their collection
        // (and a change between the RESP header's count and the enumeration would desync the connection), so it
        // must take its own copy up front rather than enumerate the caller's collection at write time
        var logs = new CapturingLogger();
        var (server, conn) = await ConnectAsync(RedisProtocol.Resp3, logs: logs);
        using (server)
        await using (conn)
        {
            await SubscribeAndVerifyAsync(conn);
            var target = conn.GetServer(conn.GetEndPoints()[0]);
            var args = new EnumerateOnce(Password);

            var before = server.AuthCommands;
            var result = async ? await target.ExecuteAsync("AUTH", args) : target.Execute("AUTH", args);
            Assert.Equal("OK", result.ToString());

            Assert.True(
                await Poll.UntilAsync(() => server.AuthCommands - before >= 2),
                "the ad-hoc AUTH should be mirrored to the subscription connection; got:\n" + logs.All);
            Assert.Equal(2, server.AuthCommands - before);
            Assert.Equal(1, server.SubscriberAuthCommands);
            Assert.Empty(logs.Matching("could not be applied to the subscription connection"));
        }
    }

    [Fact]
    public async Task FireAndForgetStillReachesEveryConnection()
    {
        var (server, conn) = await ConnectAsync(RedisProtocol.Resp3);
        using (server)
        await using (conn)
        {
            await SubscribeAndVerifyAsync(conn);

            var before = server.AuthCommands;
            var count = await conn.ReauthenticateAsync(flags: CommandFlags.FireAndForget);

            Assert.Equal(2, count); // counted when issued, not when acknowledged
            Assert.True(
                await Poll.UntilAsync(() => server.AuthCommands - before >= 2),
                "both fire-and-forget AUTHs should still arrive");
            Assert.Equal(2, server.AuthCommands - before);
            Assert.Equal(1, server.SubscriberAuthCommands);
        }
    }

    [Fact]
    public async Task MultiGroupReauthenticatesEveryMemberNotJustTheActiveOne()
    {
        using var alpha = new AuthCountingServer(log, new DnsEndPoint("reauth-alpha.example.com", 6379)) { Password = Password };
        using var beta = new AuthCountingServer(log, new DnsEndPoint("reauth-beta.example.com", 6379)) { Password = Password };
        ConnectionGroupMember[] members =
        [
            new(Configure(alpha), "alpha") { Weight = 9 },
            new(Configure(beta), "beta") { Weight = 1 },
        ];
        await using var group = await ConnectionMultiplexer.ConnectGroupAsync(members);
        Assert.True(
            await Poll.UntilAsync(() => Array.TrueForAll(members, m => m.Multiplexer.IsConnected), timeoutMilliseconds: 10_000),
            "both members should connect");

        int alphaBefore = alpha.AuthCommands, betaBefore = beta.AuthCommands;
        var count = await group.ReauthenticateAsync();

        // one interactive connection each; no subscription connection exists, since nothing subscribed
        Assert.Equal(2, count);
        Assert.Equal(1, alpha.AuthCommands - alphaBefore);
        Assert.Equal(1, beta.AuthCommands - betaBefore); // the standby too, or it would fail over unauthenticated

        static ConfigurationOptions Configure(AuthCountingServer server)
        {
            var config = server.GetClientConfig();
            config.Protocol = RedisProtocol.Resp3;
            config.Password = Password;
            return config;
        }
    }

    [Fact]
    public async Task ThroughTheInterfaceItReachesTheLibraryMultiplexer()
    {
        // an extension method rather than an interface member, so it must dispatch to the real implementation
        var (server, conn) = await ConnectAsync(RedisProtocol.Resp3);
        using (server)
        await using (conn)
        {
            IConnectionMultiplexer viaInterface = conn;
            var before = server.AuthCommands;
            var count = await viaInterface.ReauthenticateAsync();

            Assert.Equal(1, count); // interactive only: nothing has subscribed, so no subscription connection
            Assert.Equal(1, server.AuthCommands - before);
        }
    }

    [Fact]
    public async Task ACustomImplementationIsNotSupported()
    {
        // third-party IConnectionMultiplexer implementations keep compiling and loading; they just can't do this
        var custom = NSubstitute.Substitute.For<IConnectionMultiplexer>();
        var ex = await Assert.ThrowsAsync<NotSupportedException>(() => custom.ReauthenticateAsync());
        Assert.Contains("not supported", ex.Message);
    }

    [Fact]
    public async Task AFailingConnectionDoesNotStopOrHideTheOthers()
    {
        // best effort: the interactive connection is refreshed even though the subscription connection
        // refuses, and the refusal is logged rather than thrown
        var logs = new CapturingLogger();
        var (server, conn) = await ConnectAsync(RedisProtocol.Resp3, logs: logs);
        using (server)
        await using (conn)
        {
            var (channel, received) = await SubscribeAndVerifyAsync(conn);
            server.RejectSubscriberAuth = true;

            var count = await conn.ReauthenticateAsync();

            Assert.Equal(1, count); // the interactive connection only
            var logged = Assert.Single(logs.Matching("could not re-authenticate"));
            Assert.Contains("/Subscription", logged);
            await AssertDeliversAsync(conn, channel, received);
        }
    }

    [Fact]
    public async Task AFailingMemberDoesNotStopTheRestOfTheGroup()
    {
        // the first member has no credentials configured, so it throws; the second must still be refreshed
        using var alpha = new AuthCountingServer(log, new DnsEndPoint("reauth-alpha.example.com", 6379));
        using var beta = new AuthCountingServer(log, new DnsEndPoint("reauth-beta.example.com", 6379)) { Password = Password };
        var alphaConfig = alpha.GetClientConfig();
        alphaConfig.Protocol = RedisProtocol.Resp3;
        var betaConfig = beta.GetClientConfig();
        betaConfig.Protocol = RedisProtocol.Resp3;
        betaConfig.Password = Password;
        ConnectionGroupMember[] members =
        [
            new(alphaConfig, "alpha") { Weight = 9 },
            new(betaConfig, "beta") { Weight = 1 },
        ];
        await using var group = await ConnectionMultiplexer.ConnectGroupAsync(members);
        Assert.True(
            await Poll.UntilAsync(() => Array.TrueForAll(members, m => m.Multiplexer.IsConnected), timeoutMilliseconds: 10_000),
            "both members should connect");

        int betaBefore = beta.AuthCommands;
        var count = await group.ReauthenticateAsync();

        Assert.Equal(1, count);
        Assert.Equal(1, beta.AuthCommands - betaBefore);
    }

    [Fact]
    public async Task FailFastStillRefreshesTheSubscriptionConnectionWhileTheInteractiveOneIsDown()
    {
        // with FailFast, a message for an explicitly chosen server used to be refused whenever the *interactive*
        // connection was down - even one bound for a subscription connection that was up
        var (server, conn) = await ConnectAsync(RedisProtocol.Resp3, configure: c => c.BacklogPolicy = BacklogPolicy.FailFast);
        using (server)
        await using (conn)
        {
            // FailFast also refuses the first SUBSCRIBE while the on-demand subscription connection is still
            // connecting (a separate, pre-existing behaviour), so retry until it is up
            var watch = System.Diagnostics.Stopwatch.StartNew();
            while (true)
            {
                try
                {
                    await SubscribeAndVerifyAsync(conn);
                    break;
                }
                catch (RedisConnectionException) when (watch.Elapsed < TimeSpan.FromSeconds(10))
                {
                    await Task.Delay(50);
                }
            }
            var endpoint = conn.GetServerSnapshot()[0];

            conn.AllowConnect = false; // keep the interactive connection down once it drops
            endpoint.SimulateConnectionFailure(SimulatedFailureType.AllInteractive);
            // the core's socket state rather than IsSubscriberConnected, which in v4 means "available for
            // pub/sub" and so is false whenever the interactive connection is down
            Assert.True(
                await Poll.UntilAsync(() => !endpoint.IsConnected && conn.Connections.IsSubscriptionConnected(endpoint.EndPoint)),
                "expected the interactive connection down and the subscription connection up");

            var before = server.SubscriberAuthCommands;
            var count = await conn.ReauthenticateAsync();

            Assert.Equal(1, count); // the subscription connection; the interactive one is not established
            Assert.Equal(1, server.SubscriberAuthCommands - before);
        }
    }

    [Theory]
    [InlineData("")]
    [InlineData("   ")]
    public async Task WhitespacePasswordCountsAsNoCredentials(string password)
    {
        var (server, conn) = await ConnectAsync(RedisProtocol.Resp3, withPassword: false);
        using (server)
        await using (conn)
        {
            conn.RawConfig.Password = password;
            await Assert.ThrowsAsync<InvalidOperationException>(() => conn.ReauthenticateAsync());
        }
    }

    [Fact]
    public async Task NoCredentialsThrows()
    {
        var (server, conn) = await ConnectAsync(RedisProtocol.Resp3, withPassword: false);
        using (server)
        await using (conn)
        {
            await Assert.ThrowsAsync<InvalidOperationException>(() => conn.ReauthenticateAsync());
        }
    }

    [Fact]
    public async Task RejectedCredentialsFault()
    {
        var (server, conn) = await ConnectAsync(RedisProtocol.Resp3);
        using (server)
        await using (conn)
        {
            await SubscribeAndVerifyAsync(conn);

            server.Password = "rotated-elsewhere"; // the server no longer accepts what we hold
            await Assert.ThrowsAsync<RedisServerException>(() => conn.ReauthenticateAsync());
        }
    }
}
