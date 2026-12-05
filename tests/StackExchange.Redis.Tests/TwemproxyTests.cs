using System;
using System.Collections.Generic;
using System.Net.Sockets;
using System.Threading;
using System.Threading.Tasks;
using Xunit;

namespace StackExchange.Redis.Tests;

/// <summary>
/// Against a real twemproxy (the <c>twemproxy</c> service in <c>tests/RedisConfigs</c>, in front of 6379):
/// the basics of <see cref="Proxy.Twemproxy"/>. Twemproxy closes the connection on a command it does not
/// support, so a handshake that sends one never gets as far as a usable connection - the first test
/// is the one that matters most.
/// </summary>
public class TwemproxyTests(ITestOutputHelper output) : TestBase(output)
{
    protected override string GetConfiguration() => TestConfig.Current.TwemproxyServerAndPort;

    private static void RequireTwemproxy()
    {
        var config = TestConfig.Current;
        try
        {
            using var socket = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
            var connect = socket.BeginConnect(config.TwemproxyServer, config.TwemproxyPort, null, null);
            if (connect.AsyncWaitHandle.WaitOne(1000) && socket.Connected) return;
        }
        catch (SocketException)
        {
        }

        Assert.Skip($"twemproxy not found at {config.TwemproxyServerAndPort}.");
    }

    private IConnectionMultiplexer Connect()
    {
        RequireTwemproxy();
        return Create(configuration: GetConfiguration(), proxy: Proxy.Twemproxy, shared: false, log: Writer);
    }

    [Fact]
    public async Task ConnectsAndServesStrings()
    {
        await using var conn = Connect();
        Assert.True(conn.IsConnected);
        var db = conn.GetDatabase();
        string key = "{" + Me() + "}"; // one hash tag: the multi-key DELs below stay single-slot

        db.StringSet(key, "sync");
        Assert.Equal("sync", db.StringGet(key));

        await db.StringSetAsync(key, "async");
        Assert.Equal("async", await db.StringGetAsync(key));

        Assert.Equal(1, await db.StringIncrementAsync(key + ":n"));
        Assert.True(await db.KeyExpireAsync(key + ":n", TimeSpan.FromMinutes(1)));
        Assert.NotNull(await db.KeyTimeToLiveAsync(key + ":n"));
        Assert.Equal(2, await db.KeyDeleteAsync([key, key + ":n"]));
    }

    [Fact]
    public async Task ServesHashesListsAndSets()
    {
        await using var conn = Connect();
        var db = conn.GetDatabase();
        string key = "{" + Me() + "}"; // one hash tag: the multi-key DELs below stay single-slot
        await db.KeyDeleteAsync([key + ":h", key + ":l", key + ":s"]);

        await db.HashSetAsync(key + ":h", "f", "v");
        Assert.Equal("v", await db.HashGetAsync(key + ":h", "f"));

        await db.ListRightPushAsync(key + ":l", ["a", "b"]);
        Assert.Equal("a", await db.ListLeftPopAsync(key + ":l"));

        await db.SetAddAsync(key + ":s", "m");
        Assert.True(await db.SetContainsAsync(key + ":s", "m"));

        await db.KeyDeleteAsync([key + ":h", key + ":l", key + ":s"]);
    }

    [Fact]
    public async Task MultiKeyCommandsWithinOneHashTag()
    {
        await using var conn = Connect();
        var db = conn.GetDatabase();
        RedisKey a = "{" + Me() + "}:a", b = "{" + Me() + "}:b";

        await db.StringSetAsync([new(a, "1"), new(b, "2")]);
        var values = await db.StringGetAsync([a, b]);
        Assert.Equal(["1", "2"], Array.ConvertAll(values, v => (string?)v));
        Assert.Equal(2, await db.KeyDeleteAsync([a, b]));
    }

    [Fact]
    public async Task ProxyRefusalsAreClientSideAndLeaveTheConnectionUp()
    {
        await using var conn = Connect();
        Assert.Throws<NotSupportedException>(() => conn.GetSubscriber());
        Assert.Throws<NotSupportedException>(() => conn.GetDatabase(1));
        Assert.Throws<NotSupportedException>(() => conn.GetServer(conn.GetEndPoints()[0]));

        var db = conn.GetDatabase();
        Assert.Throws<RedisCommandException>(() => db.CreateTransaction());
        await Assert.ThrowsAsync<RedisCommandException>(() => db.ExecuteAsync("INFO"));
        await Assert.ThrowsAsync<RedisCommandException>(() => db.KeyRandomAsync());
        await Assert.ThrowsAsync<RedisCommandException>(() => db.StreamAddAsync(Me(), "f", "v")); // newer than twemproxy

        // nothing above reached twemproxy, which would have closed the connection
        string key = Me();
        await db.StringSetAsync(key, "still here");
        Assert.Equal("still here", await db.StringGetAsync(key));
        await db.KeyDeleteAsync(key);
    }

    [Fact]
    public async Task CrossSlotIsRefusedClientSide()
    {
        await using var conn = Connect();
        var db = conn.GetDatabase();
        var key = Me();

        // v3 refused these for twemproxy, which shards by key; a hash tag puts them back together
        await Assert.ThrowsAsync<RedisCommandException>(() => db.StringGetAsync([key + ":a", key + ":b", key + ":c"]));
        Assert.Equal(3, (await db.StringGetAsync(["{" + key + "}:a", "{" + key + "}:b", "{" + key + "}:c"])).Length);
    }

    [Fact]
    public async Task TransactionsAreRefusedAndBatchesWork()
    {
        await using var conn = Connect();
        var db = conn.GetDatabase();
        var key = Me();

        // twemproxy disables MULTI/EXEC/DISCARD, and closes the connection on any of them
        Assert.Throws<RedisCommandException>(() => db.CreateTransaction());

        var batch = db.CreateBatch();
        var set = batch.StringSetAsync(key, "batched");
        var get = batch.StringGetAsync(key);
        batch.Execute();
        Assert.True(await set);
        Assert.Equal("batched", await get);
        await db.KeyDeleteAsync(key);
    }

    [Fact]
    public async Task SurvivesHeartbeatsWithoutReconnecting()
    {
        RequireTwemproxy();
        await using var conn = Create(configuration: GetConfiguration(), proxy: Proxy.Twemproxy, shared: false, keepAlive: 1, log: Writer);
        int failures = 0;
        conn.ConnectionFailed += (_, _) => Interlocked.Increment(ref failures);

        // several keep-alive intervals: anything the heartbeat sends that twemproxy does not support
        // would close the connection
        await Task.Delay(TimeSpan.FromSeconds(4));

        Assert.Equal(0, Volatile.Read(ref failures));
        Assert.True(conn.IsConnected);
        await conn.GetDatabase().PingAsync();
    }

    [Fact]
    public void ExplicitCommandMapReplacesTheProxyDefault() // for twemproxy builds that support more commands
    {
        var options = ConfigurationOptions.Parse("localhost,proxy=twemproxy");
        Assert.Same(CommandMap.Twemproxy, options.CommandMap);

        options.CommandMap = CommandMap.Create(new HashSet<string> { "GET", "SET", "XADD" }, available: true);
        Assert.True(options.CommandMap.IsAvailable(RedisCommand.XADD));
        Assert.True(options.CommandMap.IsAvailable(RedisCommand.GET));
        Assert.False(options.CommandMap.IsAvailable(RedisCommand.HELLO));
    }

    [Theory]
    [InlineData("GET", true)]
    [InlineData("MGET", true)]
    [InlineData("HSET", true)]
    [InlineData("ZUNIONSTORE", true)]
    [InlineData("EVALSHA", true)]
    [InlineData("PING", true)]
    [InlineData("MULTI", false)]
    [InlineData("SELECT", false)]
    [InlineData("MOVE", false)]
    [InlineData("INFO", false)]
    [InlineData("ROLE", false)]
    [InlineData("HELLO", false)]
    [InlineData("SCAN", false)]
    [InlineData("XADD", false)] // newer than twemproxy: refused by default, not by being listed
    [InlineData("VADD", false)]
    [InlineData("HEXPIRE", false)]
    public void CommandMapIsAnIncludeList(string command, bool available) // RedisCommand is internal
        => Assert.Equal(available, CommandMap.Twemproxy.IsAvailable((RedisCommand)Enum.Parse(typeof(RedisCommand), command)));
}
