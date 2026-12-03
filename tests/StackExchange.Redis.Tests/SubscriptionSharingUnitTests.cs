using System;
using System.Collections.Generic;
using System.Linq;
using System.Net;
using System.Threading;
using System.Threading.Tasks;
using StackExchange.Redis.Server;
using StackExchange.Redis.Tests.Helpers;
using Xunit;

namespace StackExchange.Redis.Tests;

/// <summary>
/// When <see cref="ConfigurationOptions.SharedSubscriptionConnection"/> is not configured, whether RESP3 pub/sub shares
/// the interactive connection is decided per server, from its <c>HELLO</c>: only servers that apply the pub/sub
/// output-buffer limits to push data alone qualify (redis/redis#16390, expected in Redis 9; Garnet; Dragonfly), because
/// elsewhere a large reply on a subscribed connection gets it closed by the server (#3263).
/// </summary>
public class SubscriptionSharingUnitTests(ITestOutputHelper log)
{
    // HELLO shapes as measured against real servers; see SubscriptionSharingPolicy
    public enum Shape
    {
        Redis8, // server => redis, version => 8.12.0
        Redis9, // server => redis, version => 9.0.0 (assumed: redis/redis#16390 is expected to ship in 9)
        RedisUnstable, // server => redis, version => 255.255.255 (a dev build: may or may not have #16390)
        Valkey9, // server => valkey, version => 9.2.1
        Valkey72, // server => redis, version => 7.2.16 (no valkey_version in HELLO)
        Garnet, // server => redis, version => 7.4.3, garnet_version => 2.2.14
        DragonflyOld, // server => redis, version => 6.2.11, dragonfly_version => df-v1.14.0
        Dragonfly, // server => redis, version => 7.4.0, dragonfly_version => df-v1.30.0
    }

    private static bool Qualifies(Shape shape) => shape is Shape.Redis9 or Shape.Garnet or Shape.Dragonfly;

    [Theory]
    [InlineData(true, null, null, "8.12.0", false)]
    [InlineData(true, null, null, "8.99.99", false)]
    [InlineData(true, null, null, "9.0.0", true)]
    [InlineData(true, null, null, "9.2", true)]
    [InlineData(true, null, null, "255.255.255", false)] // unstable: can't tell whether it has #16390
    [InlineData(true, null, null, "6.3.4", false)] // KeyDB presents as redis 6.3.4
    [InlineData(true, null, null, "7.2.16", false)] // Valkey 7.2 presents as redis 7.2.16
    [InlineData(true, null, null, null, false)] // no usable version: no grounds to share
    [InlineData(false, ProductVariant.Valkey, "9.2.1", null, false)]
    [InlineData(false, null, null, null, false)] // redict, or anything else that isn't "redis"
    [InlineData(true, ProductVariant.Garnet, "1.0.50", "7.2.5", true)]
    [InlineData(true, ProductVariant.Garnet, "2.2.14", "7.4.3", true)]
    [InlineData(true, ProductVariant.Dragonfly, "df-v1.14.0", "6.2.11", false)]
    [InlineData(true, ProductVariant.Dragonfly, "df-v1.15.0", "6.2.11", true)]
    [InlineData(true, ProductVariant.Dragonfly, "df-v2.1", "7.4.0", true)]
    [InlineData(true, ProductVariant.Dragonfly, "nonsense", "7.4.0", false)]
    [InlineData(true, ProductVariant.Memurai, "4.1.2", "9.0.0", false)] // vendor fork of a version we haven't measured
    public void Policy(bool serverIsRedis, ProductVariant? vendor, string? vendorVersion, string? redisVersion, bool expected)
        => Assert.Equal(expected, SubscriptionSharingPolicy.AllowsSharedConnection(
            serverIsRedis, vendor, vendorVersion, redisVersion is null ? null : Version.Parse(redisVersion)));

    [Theory]
    [InlineData(null, false, "Auto")]
    [InlineData(true, false, "Always")]
    [InlineData(false, false, "Never")]
    [InlineData(null, true, "Always")] // a provider that defaults to sharing keeps meaning "always"
    [InlineData(false, true, "Never")] // explicit beats the provider
    public void Mode(bool? configured, bool providerShares, string expectedName)
    {
        var expected = (SubscriptionSharing)Enum.Parse(typeof(SubscriptionSharing), expectedName); // (the enum is internal, so not a test parameter)
        var options = ConfigurationOptions.Parse("localhost");
        if (providerShares) options.Defaults = new SharingProvider();
        if (configured is { } value) options.SharedSubscriptionConnection = value;
        Assert.Equal(expected, options.SubscriptionSharing);

        // and it survives a round-trip through the configuration string, and a clone
        Assert.Equal(expected, Copy(options.ToString(), providerShares).SubscriptionSharing);
        Assert.Equal(expected, options.Clone().SubscriptionSharing);

        static ConfigurationOptions Copy(string s, bool providerShares)
        {
            var copy = ConfigurationOptions.Parse(s);
            if (providerShares) copy.Defaults = new SharingProvider();
            return copy;
        }
    }

    /// <summary>
    /// Proxied deployments answer <c>HELLO</c> with the version of the database behind the proxy, which says nothing
    /// about the proxy's own output-buffer limits: their providers keep the dedicated connection unless told otherwise.
    /// </summary>
    [Theory]
    [InlineData("amr")]
    [InlineData("rediscloud")]
    [InlineData("enterprise")]
    public void ProxiedProvidersDoNotShareAutomatically(string provider)
    {
        var options = ConfigurationOptions.Parse("localhost,defaults=" + provider);
        Assert.Equal(provider, options.Defaults.Name);
        Assert.Equal(SubscriptionSharing.Never, options.SubscriptionSharing);

        options.SharedSubscriptionConnection = true; // explicit still wins
        Assert.Equal(SubscriptionSharing.Always, options.SubscriptionSharing);
    }

    private sealed class SharingProvider : Configuration.DefaultOptionsProvider
    {
        public override bool SharedSubscriptionConnection => true;
    }

    /// <summary>
    /// Connecting with the configuration channel set (so there is something to subscribe to straight away): one
    /// connection for a server that qualifies, two for one that doesn't, and pub/sub works either way.
    /// </summary>
    [Theory]
    [InlineData(Shape.Redis8)]
    [InlineData(Shape.Redis9)]
    [InlineData(Shape.RedisUnstable)]
    [InlineData(Shape.Valkey9)]
    [InlineData(Shape.Valkey72)]
    [InlineData(Shape.Garnet)]
    [InlineData(Shape.DragonflyOld)]
    [InlineData(Shape.Dragonfly)]
    public async Task ConnectionShapeByServer(Shape shape)
    {
        using var serverObj = new ShapedServer(log, shape);
        var (conn, config) = await ConnectAsync(serverObj, RedisProtocol.Resp3, configured: null);
        await using var _ = conn;

        bool shared = Qualifies(shape);
        await AssertShapeAsync(conn, serverObj, config, shared, configChannelSubscribed: true);
        await AssertCanPubSubAsync(conn, $"{nameof(ConnectionShapeByServer)}:{shape}");
        Assert.Equal(shared ? 1 : 2, serverObj.ClientCount); // pub/sub didn't open anything new
    }

    /// <summary>
    /// An explicit setting wins over what the server says, in both directions; and RESP2 never shares.
    /// </summary>
    [Theory]
    [InlineData(Shape.Redis9, RedisProtocol.Resp3, false, false)]
    [InlineData(Shape.Redis8, RedisProtocol.Resp3, true, true)]
    [InlineData(Shape.Valkey9, RedisProtocol.Resp3, true, true)]
    [InlineData(Shape.Redis9, RedisProtocol.Resp2, null, false)]
    [InlineData(Shape.Garnet, RedisProtocol.Resp2, null, false)]
    public async Task ExplicitSettingAndProtocol(Shape shape, RedisProtocol protocol, bool? configured, bool expectShared)
    {
        using var serverObj = new ShapedServer(log, shape);
        var (conn, config) = await ConnectAsync(serverObj, protocol, configured);
        await using var _ = conn;

        await AssertShapeAsync(conn, serverObj, config, expectShared, configChannelSubscribed: true);
        await AssertCanPubSubAsync(conn, $"{nameof(ExplicitSettingAndProtocol)}:{shape}:{protocol}:{configured}");
    }

    /// <summary>
    /// A RESP3 handshake answered as RESP2 by a server that would otherwise qualify: no sharing, and no stray
    /// subscriber-mode interactive connection.
    /// </summary>
    [Fact]
    public async Task DowngradedHandshakeDoesNotShare()
    {
        using var serverObj = new ShapedServer(log, Shape.Redis9) { MaxProtocolVersion = RedisProtocol.Resp2 };
        var (conn, config) = await ConnectAsync(serverObj, RedisProtocol.Resp3, configured: null);
        await using var _ = conn;

        await AssertShapeAsync(conn, serverObj, config, shared: false, configChannelSubscribed: true);
        await AssertCanPubSubAsync(conn, nameof(DowngradedHandshakeDoesNotShare));
        Assert.Equal("bar", (string?)await conn.GetDatabase().StringGetAsync("foo") ?? "bar"); // interactive still takes ordinary commands
    }

    /// <summary>
    /// A subscription made before the handshake has said anything is queued on the interactive connection (the default
    /// expectation, as for the opt-in mode); for a server that does not qualify it is moved to a dedicated connection
    /// rather than written there, and messages still arrive.
    /// </summary>
    [Theory]
    [InlineData(Shape.Redis8)]
    [InlineData(Shape.Redis9)]
    public async Task SubscriptionBeforeHandshakeLandsOnTheRightConnection(Shape shape)
    {
        using var serverObj = new ShapedServer(log, shape);
        var config = serverObj.GetClientConfig(defaultOnly: true);
        config.Protocol = RedisProtocol.Resp3;
        config.ClientName = Guid.NewGuid().ToString("N");
        config.ConfigurationChannel = ""; // nothing eager: the only subscription is ours
        config.AbortOnConnectFail = false;
        config.ConnectTimeout = 500;

        // hold the door shut, so that connecting gives up before any handshake and we can queue a subscription
        serverObj.BlockAccepts();
        await using var conn = await ConnectionMultiplexer.ConnectAsync(config, new TextWriterOutputHelper(log));
        Assert.False(conn.IsConnected);

        var sub = conn.GetSubscriber();
        var channel = RedisChannel.Literal(nameof(SubscriptionBeforeHandshakeLandsOnTheRightConnection) + shape);
        TaskCompletionSource<RedisValue> received = new(TaskCreationOptions.RunContinuationsAsynchronously);
        var subscribed = sub.SubscribeAsync(channel, (_, value) => received.TrySetResult(value));

        serverObj.ReleaseAccepts();
        await subscribed.WithTimeout(10_000);
        await sub.PublishAsync(channel, "hello");
        Assert.Equal("hello", (string?)await received.Task.WithTimeout(10_000));

        bool shared = Qualifies(shape);
        Assert.Equal(shared ? 1 : 2, serverObj.ClientCount);
        var server = conn.GetServer(conn.GetEndPoints().Single());
        var interactiveId = ((IInternalConnectionMultiplexer)conn).GetConnectionId(server.EndPoint, ConnectionType.Interactive);
        var self = Assert.Single(await server.ClientListAsync(), x => x.Id == interactiveId);
        Assert.Equal(shared ? 1 : 0, self.SubscriptionCount); // and never put the interactive connection into subscriber mode
    }

    /// <summary>
    /// Shared with a server that qualifies; it then reconnects as one that doesn't (a failover to an older node, or a
    /// downgrade). Pub/sub falls back to a dedicated connection for good, and existing subscriptions keep working.
    /// </summary>
    [Fact]
    public async Task FallsBackToDedicatedWhenAReconnectNoLongerQualifies()
    {
        using var serverObj = new ShapedServer(log, Shape.Redis9);
        var (conn, config) = await ConnectAsync(serverObj, RedisProtocol.Resp3, configured: null, allowSimulatedFailure: true);
        await using var _ = conn;
        await AssertShapeAsync(conn, serverObj, config, shared: true, configChannelSubscribed: true);

        var sub = conn.GetSubscriber();
        var channel = RedisChannel.Literal(nameof(FallsBackToDedicatedWhenAReconnectNoLongerQualifies));
        int count = 0;
        await sub.SubscribeAsync(channel, (_, _) => Interlocked.Increment(ref count));

        serverObj.Shape = Shape.Redis8;
        var endpoint = conn.GetServerSnapshot().ToArray().Single();
        endpoint.SimulateConnectionFailure(SimulatedFailureType.All);

        await UntilAsync(() => serverObj.ClientCount == 2 && endpoint.IsSubscriberConnected && endpoint.IsConnected);
        Assert.False(endpoint.SharesSubscriptionConnection());

        // the existing subscription moved over: a publish reaches it
        await UntilAsync(async () =>
        {
            await sub.PublishAsync(channel, "x");
            await Task.Delay(50);
            return Volatile.Read(ref count) > 0;
        });

        // and it stays dedicated, even if the server qualifies again
        serverObj.Shape = Shape.Redis9;
        endpoint.SimulateConnectionFailure(SimulatedFailureType.All);
        await UntilAsync(() => serverObj.ClientCount == 2 && endpoint.IsSubscriberConnected && endpoint.IsConnected);
        Assert.False(endpoint.SharesSubscriptionConnection());
    }

    private async Task<(ConnectionMultiplexer Conn, ConfigurationOptions Config)> ConnectAsync(
        ShapedServer serverObj, RedisProtocol protocol, bool? configured, bool allowSimulatedFailure = false)
    {
        var config = serverObj.GetClientConfig(defaultOnly: true);
        config.Protocol = protocol;
        config.ClientName = Guid.NewGuid().ToString("N");
        config.ConfigurationChannel = "__Booksleeve_MasterChanged"; // the stock default: subscribed as part of connecting
        config.AllowSimulateConnectionFailure = allowSimulatedFailure;
        if (configured is { } value) config.SharedSubscriptionConnection = value;
        return (await ConnectionMultiplexer.ConnectAsync(config, new TextWriterOutputHelper(log)), config);
    }

    private static async Task AssertShapeAsync(ConnectionMultiplexer conn, InProcessTestServer serverObj, ConfigurationOptions config, bool shared, bool configChannelSubscribed)
    {
        var server = conn.GetServer(conn.GetEndPoints().Single());
        var mux = (IInternalConnectionMultiplexer)conn;
        var interactiveId = mux.GetConnectionId(server.EndPoint, ConnectionType.Interactive);
        var subscriptionId = mux.GetConnectionId(server.EndPoint, ConnectionType.Subscription);
        Assert.NotNull(interactiveId);

        // the configuration channel subscription is fire-and-forget: wait for it to land
        await UntilAsync(async () => (await server.ClientListAsync()).Sum(x => x.Name == config.ClientName ? x.SubscriptionCount : 0) >= (configChannelSubscribed ? 1 : 0));
        var clients = (await server.ClientListAsync()).Where(x => x.Name == config.ClientName).ToArray();
        var interactive = Assert.Single(clients, x => x.Id == interactiveId);

        if (shared)
        {
            Assert.Equal(interactiveId, subscriptionId);
            Assert.Single(clients);
            Assert.Equal(1, serverObj.ClientCount);
            Assert.Equal(1, interactive.SubscriptionCount); // the configuration channel, on the one connection
        }
        else
        {
            Assert.NotNull(subscriptionId);
            Assert.NotEqual(interactiveId, subscriptionId);
            Assert.Equal(2, clients.Length);
            Assert.Equal(2, serverObj.ClientCount);
            Assert.Equal(0, interactive.SubscriptionCount); // never in subscriber mode
            Assert.Equal(1, Assert.Single(clients, x => x.Id == subscriptionId).SubscriptionCount);
        }
    }

    private static async Task AssertCanPubSubAsync(ConnectionMultiplexer conn, string channelName)
    {
        var sub = conn.GetSubscriber();
        var channel = RedisChannel.Literal(channelName);
        TaskCompletionSource<RedisValue> tcs = new(TaskCreationOptions.RunContinuationsAsynchronously);
        await sub.SubscribeAsync(channel, (_, message) => tcs.TrySetResult(message));
        try
        {
            await sub.PublishAsync(channel, "payload");
            Assert.Equal("payload", (string?)await tcs.Task.WithTimeout(5000));
        }
        finally
        {
            await sub.UnsubscribeAsync(channel);
        }
    }

    private static Task UntilAsync(Func<bool> condition) => UntilAsync(() => Task.FromResult(condition()));

    private static async Task UntilAsync(Func<Task<bool>> condition, int timeoutMs = 10_000)
    {
        var deadline = DateTime.UtcNow.AddMilliseconds(timeoutMs);
        while (!await condition())
        {
            Assert.True(DateTime.UtcNow < deadline, "condition not met in time");
            await Task.Delay(20);
        }
    }

    private sealed class ShapedServer : InProcessTestServer
    {
        private TaskCompletionSource<bool>? _gate;

        public ShapedServer(ITestOutputHelper log, Shape shape) : base(log) => Shape = shape;

        public Shape Shape { get; set; }

        public void BlockAccepts() => _gate = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public void ReleaseAccepts() => _gate?.TrySetResult(true);

        protected override async ValueTask OnAcceptClientAsync(EndPoint endpoint)
        {
            if (_gate is { } gate) await gate.Task;
        }

        protected override string HelloServerName => Shape is Shape.Valkey9 ? "valkey" : "redis";

        protected override string HelloVersionString => Shape switch
        {
            Shape.Redis8 => "8.12.0",
            Shape.Redis9 => "9.0.0",
            Shape.RedisUnstable => "255.255.255",
            Shape.Valkey9 => "9.2.1",
            Shape.Valkey72 => "7.2.16",
            Shape.Garnet => "7.4.3",
            Shape.DragonflyOld => "6.2.11",
            Shape.Dragonfly => "7.4.0",
            _ => throw new ArgumentOutOfRangeException(nameof(Shape)),
        };

        protected override IReadOnlyList<KeyValuePair<string, string>> HelloExtraFields => Shape switch
        {
            Shape.Garnet => [new("garnet_version", "2.2.14")],
            Shape.DragonflyOld => [new("dragonfly_version", "df-v1.14.0")],
            Shape.Dragonfly => [new("dragonfly_version", "df-v1.30.0")],
            _ => [],
        };
    }
}
