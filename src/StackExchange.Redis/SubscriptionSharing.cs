using System;

namespace StackExchange.Redis;

/// <summary>
/// How pub/sub relates to the interactive connection under RESP3; derived from
/// <see cref="ConfigurationOptions.SharedSubscriptionConnection"/>.
/// </summary>
internal enum SubscriptionSharing : byte
{
    /// <summary>Always use a dedicated subscription connection (explicitly <c>sharedSubscriptionConnection=false</c>).</summary>
    Never,

    /// <summary>Share the interactive connection whenever it is RESP3 (explicitly <c>sharedSubscriptionConnection=true</c>, or a provider default of <c>true</c>).</summary>
    Always,

    /// <summary>
    /// Not configured: share the interactive connection when it is RESP3 and the server is known to apply its pub/sub
    /// output-buffer limits to push data only (see <see cref="SubscriptionSharingPolicy"/>); otherwise use a dedicated connection.
    /// </summary>
    Auto,
}

/// <summary>
/// Which servers can safely carry ordinary replies and pub/sub on one RESP3 connection.
/// </summary>
/// <remarks>
/// <para>
/// A server that classifies a subscribed connection as a pub/sub client applies the <c>pubsub</c> class of
/// <c>client-output-buffer-limit</c> (<c>32mb 8mb 60</c> by default) to its <em>whole</em> output buffer, replies
/// included; a large reply then gets the connection closed, and every in-flight command with it (#3263). Measured with a
/// subscribed RESP3 connection reading a value past that limit:
/// </para>
/// <list type="bullet">
/// <item><description>closed by the server: Redis 7.4 through 8.12, Valkey 7.2 through 9.2, KeyDB, Redict;</description></item>
/// <item><description>full reply: Garnet 1.0.50 through 2.2 (no output-buffer limits at all), Dragonfly v1.15 through v2.1.</description></item>
/// </list>
/// <para>
/// Redis changes this in redis/redis#16390, expected in Redis 9: for RESP3 clients only unsent push data counts against
/// the <c>pubsub</c> limit, and replies count against <c>normal</c>. Unstable builds report <c>255.255.255</c> whether or
/// not they include that change, so they do not qualify: an unstable server without it closes a shared connection on the
/// first large reply (seen locally, against the test topology).
/// </para>
/// </remarks>
internal static class SubscriptionSharingPolicy
{
    private static readonly Version RedisMin = new(9, 0), DragonflyMin = new(1, 15);
    private const int UnstableMajor = 255; // "255.255.255": a dev build, which may or may not have #16390

    /// <summary>
    /// Whether the server identified by a RESP3 <c>HELLO</c> reply can share the interactive connection with pub/sub.
    /// </summary>
    /// <param name="serverIsRedis">Whether <c>HELLO</c> reported <c>"server" =&gt; "redis"</c> (or no server at all).</param>
    /// <param name="vendor">The product identified by a <c>{vendor}_version</c> field, if any.</param>
    /// <param name="vendorVersion">The value of that field.</param>
    /// <param name="redisVersion">The Redis API version (<c>"version"</c>), when <paramref name="serverIsRedis"/>.</param>
    internal static bool AllowsSharedConnection(bool serverIsRedis, ProductVariant? vendor, string? vendorVersion, Version? redisVersion)
    {
        if (!serverIsRedis) return false; // valkey, redict, etc: all still apply pubsub limits to replies
        switch (vendor)
        {
            case null: // genuine Redis
                return redisVersion is not null && redisVersion >= RedisMin && redisVersion.Major != UnstableMajor;
            case ProductVariant.Garnet:
                return true;
            case ProductVariant.Dragonfly:
                // "df-v1.15.0"
                var s = vendorVersion?.Trim();
                if (s is not null && s.StartsWith("df-", StringComparison.OrdinalIgnoreCase)) s = s.Substring(3);
                if (s is not null && s.StartsWith("v", StringComparison.OrdinalIgnoreCase)) s = s.Substring(1);
                return Format.TryParseVersion(s, out var df) && df >= DragonflyMin;
            default:
                return false;
        }
    }
}
