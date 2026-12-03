using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Tasks;
using Xunit;

namespace StackExchange.Redis.Tests;

[RunPerProtocol]
public class ProductVariantUnitTests(ITestOutputHelper log)
{
    [Theory]
    [InlineData(ProductVariant.Redis, false)]
    [InlineData(ProductVariant.Valkey, false)]
    [InlineData(ProductVariant.Valkey, true)]
    [InlineData(ProductVariant.Garnet, false)]
    [InlineData(ProductVariant.Dragonfly, false)]
    [InlineData(ProductVariant.Dragonfly, true)]
    [InlineData(ProductVariant.Redict, false)]
    [InlineData(ProductVariant.KeyDB, false)]
    public async Task DetectProductVariant(ProductVariant variant, bool legacy)
    {
        using var serverObj = new ProductServer(variant, log, legacy: legacy);
        // with pub/sub, both connections issue HELLO, in either order relative to the interactive INFO
        using var conn = await serverObj.ConnectAsync(withPubSub: true);
        var serverApi = conn.GetServer(conn.GetEndPoints().First());
        serverApi.Ping();
        var reportedProduct = serverApi.GetProductVariant(out var reportedVersion);
        Assert.Equal(variant, reportedProduct);
        log.WriteLine($"Detected {reportedProduct} version: {reportedVersion}; redis API version: {serverApi.Version}");
        if (variant is ProductVariant.Redis or ProductVariant.KeyDB)
        {
            Assert.Equal(serverObj.VersionString, reportedVersion); // KeyDB has no version of its own
        }
        else
        {
            Assert.Equal(serverObj.VendorVersion, reportedVersion);
        }
        // the Redis API version must not be confused with the vendor's own version (#3278)
        Assert.Equal(serverObj.RedisVersion, serverApi.Version);
    }

    [Theory]
    [InlineData(ProductVariant.Redis)]
    [InlineData(ProductVariant.Valkey)]
    [InlineData(ProductVariant.Garnet)]
    [InlineData(ProductVariant.Dragonfly)]
    [InlineData(ProductVariant.Redict)]
    public async Task DetectProductVariantFromHelloAlone(ProductVariant variant)
    {
        // with INFO disabled, HELLO is the only source of version data, so this pins down what we take from it:
        // "version" is the Redis API version only when "server" is redis (Redis, Garnet, Dragonfly); Valkey and Redict
        // repurpose it (#3278). (KeyDB isn't here: its HELLO is indistinguishable from Redis, so only INFO finds it.)
        using var serverObj = new ProductServer(variant, log);
        var config = serverObj.GetClientConfig(withPubSub: false);
        var commands = serverObj.GetCommands();
        commands.Remove(nameof(RedisCommand.INFO));
        config.CommandMap = CommandMap.Create(commands);
        var fallbackVersion = new Version(6, 0, 0); // HELLO exists from 6.0, and the fake server reports 7.0.0
        config.DefaultVersion = fallbackVersion;

        await using var conn = await ConnectionMultiplexer.ConnectAsync(config);
        var serverApi = conn.GetServer(conn.GetEndPoints().First());
        await serverApi.PingAsync();
        Assert.Equal(variant, serverApi.GetProductVariant(out var reportedVersion));
        log.WriteLine($"Detected {variant} version: {reportedVersion}; redis API version: {serverApi.Version}");
        switch (variant)
        {
            case ProductVariant.Redis:
                Assert.Equal(serverObj.RedisVersion, serverApi.Version);
                break;
            case ProductVariant.Garnet or ProductVariant.Dragonfly:
                Assert.Equal(serverObj.RedisVersion, serverApi.Version);
                Assert.Equal(serverObj.VendorVersion, reportedVersion);
                break;
            case ProductVariant.Valkey or ProductVariant.Redict:
                Assert.Equal(fallbackVersion, serverApi.Version); // HELLO told us nothing about the Redis API version
                Assert.Equal(serverObj.VendorVersion, reportedVersion);
                break;
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ValkeyVersionIsStableAcrossConnections(bool legacy)
    {
        // #3278: Valkey reports its own version as HELLO "version", so the detected Redis API version used to
        // depend on whether the (subscription) HELLO or the (interactive) INFO reply was processed last; Valkey 7.2
        // (legacy) does so while still saying "server: redis", so only INFO can tell
        using var serverObj = new ProductServer(ProductVariant.Valkey, log, legacy: legacy);
        for (int i = 0; i < 10; i++)
        {
            await using var conn = await serverObj.ConnectAsync(withPubSub: true);
            var serverApi = conn.GetServer(conn.GetEndPoints().First());
            await serverApi.PingAsync();
            Assert.Equal(serverObj.RedisVersion, serverApi.Version);
            Assert.Equal(ProductVariant.Valkey, serverApi.GetProductVariant(out var reportedVersion));
            Assert.Equal(serverObj.VendorVersion, reportedVersion);
        }

        // and deterministically: a subscription connection that reconnects on its own says HELLO after INFO is long done
        await using (var conn = await serverObj.ConnectAsync(withPubSub: true))
        {
            var serverApi = conn.GetServer(conn.GetEndPoints().First());
            await serverApi.PingAsync();
            await conn.GetSubscriber().PingAsync(); // the dedicated subscription connection is up
            var restored = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            conn.ConnectionRestored += (_, e) =>
            {
                if (e.ConnectionType == ConnectionType.Subscription) restored.TrySetResult(true);
            };
            serverApi.SimulateConnectionFailure(SimulatedFailureType.AllSubscription);
            Assert.Same(restored.Task, await Task.WhenAny(restored.Task, Task.Delay(TimeSpan.FromSeconds(10))));
            await conn.GetSubscriber().PingAsync(); // past its handshake
            Assert.Equal(serverObj.RedisVersion, serverApi.Version);
        }
    }

    [Fact]
    public async Task DetectsDragonflyWithoutHello()
    {
        // Dragonfly v1.0 has no HELLO, and spells its INFO field dfly_version
        using var serverObj = new ProductServer(ProductVariant.Dragonfly, log, legacy: true);
        var config = serverObj.GetClientConfig(withPubSub: false);
        var commands = serverObj.GetCommands();
        commands.Remove(nameof(RedisCommand.HELLO));
        config.CommandMap = CommandMap.Create(commands);

        await using var conn = await ConnectionMultiplexer.ConnectAsync(config);
        var serverApi = conn.GetServer(conn.GetEndPoints().First());
        await serverApi.PingAsync();
        Assert.Equal(ProductVariant.Dragonfly, serverApi.GetProductVariant(out var reportedVersion));
        Assert.Equal(serverObj.VendorVersion, reportedVersion);
        Assert.Equal(serverObj.RedisVersion, serverApi.Version);
    }

    [Theory]
    [InlineData(ProductVariant.Redis, ServerType.Standalone, true)]
    [InlineData(ProductVariant.Redis, ServerType.Cluster, false)]
    [InlineData(ProductVariant.Garnet, ServerType.Standalone, true)]
    [InlineData(ProductVariant.Garnet, ServerType.Cluster, false)]
    [InlineData(ProductVariant.Valkey, ServerType.Standalone, true)]
    [InlineData(ProductVariant.Valkey, ServerType.Cluster, true)]
    public async Task MultiDbSupportMatchesProductVariantAndServerType(ProductVariant variant, ServerType serverType, bool supportsMultiDb)
    {
        using var serverObj = new ProductServer(variant, log, serverType);
        await using var conn = await serverObj.ConnectAsync(withPubSub: false);

        var serverApi = conn.GetServer(conn.GetEndPoints().First());
        await serverApi.PingAsync();
        Assert.Equal(serverType, serverApi.ServerType);
        Assert.Equal(variant, serverApi.GetProductVariant(out _));

        RedisKey key = $"multidb:{variant}:{serverType}";
        const string db0Value = "db0";
        const string db1Value = "db1";
        var db0 = conn.GetDatabase(0);

        var db1 = conn.GetDatabase(1);

        await db0.StringSetAsync(key, db0Value);

        if (supportsMultiDb)
        {
            await db1.StringSetAsync(key, db1Value);
            Assert.Equal(db0Value, (string?)await db0.StringGetAsync(key));
            Assert.Equal(db1Value, (string?)await db1.StringGetAsync(key));
        }
        else
        {
            var ex = await Assert.ThrowsAsync<RedisConnectionException>(() => db1.StringSetAsync(key, db1Value));
            var inner = Assert.IsType<RedisCommandException>(ex.InnerException);
            Assert.Contains("cannot switch to database: 1", inner.Message);
            Assert.Equal(db0Value, (string?)await db0.StringGetAsync(key));
        }
    }

    private sealed class ProductServer : InProcessTestServer
    {
        private readonly ProductVariant _variant;
        private readonly bool _legacy;

        public ProductServer(ProductVariant variant, ITestOutputHelper log, ServerType serverType = ServerType.Standalone, bool legacy = false)
            : base(log)
        {
            _variant = variant;
            _legacy = legacy;
            ServerType = serverType;
        }

        // must parse as a Version, or the HELLO-version confusion goes unnoticed; and Valkey 7.2 (which says "server: redis")
        // is kept below 9, as it is for real - a Redis 9 HELLO means something to the pub/sub sharing policy
        public string VendorVersion => _variant is ProductVariant.Valkey && _legacy ? "7.2.16" : "9.1.2";

        protected override void Info(StringBuilder sb, string section, Server.RedisClient? client = null)
        {
            base.Info(sb, section, client);
            if (section is "Server")
            {
                switch (_variant)
                {
                    case ProductVariant.Garnet:
                        sb.AppendLine("garnet_version:" + VendorVersion)
                            .AppendLine("server_name:garnet");
                        break;
                    case ProductVariant.Valkey:
                        sb.AppendLine("valkey_version:" + VendorVersion)
                            .AppendLine("server_name:valkey");
                        break;
                    case ProductVariant.Dragonfly:
                        sb.AppendLine((_legacy ? "dfly_version:" : "dragonfly_version:") + VendorVersion);
                        break;
                    case ProductVariant.Redict:
                        sb.AppendLine("redict_version:" + VendorVersion);
                        break;
                    case ProductVariant.KeyDB:
                        sb.AppendLine("executable:/data/keydb-server");
                        break;
                }
            }
        }

        // HELLO shapes as measured against real servers (#3278):
        // Garnet 2.2.2: server => redis, version => 7.4.3 (the Redis API version), garnet_version => 2.2.2
        // Valkey 8.0+: server => valkey, version => 9.1.2 (Valkey's own version; INFO has redis_version:7.2.4)
        // Valkey 7.2 (legacy): server => redis, version => 7.2.16 (Valkey's own; INFO has redis_version:7.2.4, valkey_version:7.2.16)
        // Dragonfly 1.15+: server => redis, version => 7.4.0 (the Redis API version), dragonfly_version => df-v2.1
        // Dragonfly 1.0 (legacy): no HELLO; INFO has dfly_version:df-v1.0.0
        // Redict 7.3.6: server => redict, version => 7.3.6 (Redict's own; INFO has redis_version:7.2.4, redict_version:7.3.6)
        // KeyDB 6.3.4: server => redis, version => 6.3.4, nothing else; INFO has executable:/data/keydb-server
        protected override string HelloServerName => _variant switch
        {
            ProductVariant.Valkey when !_legacy => "valkey",
            ProductVariant.Redict => "redict",
            _ => "redis",
        };

        protected override string HelloVersionString => _variant switch
        {
            ProductVariant.Valkey or ProductVariant.Redict => VendorVersion,
            _ => VersionString,
        };

        protected override IReadOnlyList<KeyValuePair<string, string>> HelloExtraFields => _variant switch
        {
            ProductVariant.Garnet => [new("garnet_version", VendorVersion)],
            ProductVariant.Dragonfly => [new("dragonfly_version", VendorVersion)],
            _ => [],
        };

        protected override bool SupportMultiDb(out string err)
        {
            switch (_variant)
            {
                case ProductVariant.Valkey:
                    // support multiple databases even on cluster
                    err = "";
                    return true;
                default:
                    return base.SupportMultiDb(out err);
            }
        }
    }
}
