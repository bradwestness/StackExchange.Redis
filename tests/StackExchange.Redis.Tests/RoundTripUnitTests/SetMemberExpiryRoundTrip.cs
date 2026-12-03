using System;
using System.Threading.Tasks;
using Xunit;

namespace StackExchange.Redis.Tests.RoundTripUnitTests;

/// <summary>
/// Exact-bytes tests for the Redis 8.12 set-member expiration family:
/// <c>SADDEX</c>, <c>SEXPIRE</c>/<c>SPEXPIRE</c>/<c>SEXPIREAT</c>/<c>SPEXPIREAT</c>,
/// <c>SPTTL</c>, <c>SPEXPIRETIME</c> and <c>SPERSIST</c>.
/// </summary>
public class SetMemberExpiryRoundTrip(ITestOutputHelper log)
{
    // 2101-01-01T00:00:00Z
    private static readonly DateTime NextCentury = new(2101, 1, 1, 0, 0, 0, DateTimeKind.Utc);
    private const long NextCenturyUnixSeconds = 4133980800;

    [Fact(Timeout = 10000)]
    public async Task SetAddWithExpiry_Ex()
    {
        Func<IDatabaseAsync, Task<bool>> call = d => d.SetAddAsync("k", "m", Expiration.CreateOrKeepTtl(TimeSpan.FromSeconds(15), keepTtl: false), When.Always);
        const string RequestResp = "*7\r\n$6\r\nSADDEX\r\n$1\r\nk\r\n$2\r\nEX\r\n$2\r\n15\r\n$7\r\nMEMBERS\r\n$1\r\n1\r\n$1\r\nm\r\n";

        var result = await RoundTrip.ExecuteAsync(call, RequestResp, ":1\r\n", log: log);
        Assert.True(result);
    }

    [Fact(Timeout = 10000)]
    public async Task SetAddWithExpiry_Px()
    {
        Func<IDatabaseAsync, Task<bool>> call = d => d.SetAddAsync("k", "m", Expiration.CreateOrKeepTtl(TimeSpan.FromMilliseconds(1500), keepTtl: false), When.Always);
        const string RequestResp = "*7\r\n$6\r\nSADDEX\r\n$1\r\nk\r\n$2\r\nPX\r\n$4\r\n1500\r\n$7\r\nMEMBERS\r\n$1\r\n1\r\n$1\r\nm\r\n";

        var result = await RoundTrip.ExecuteAsync(call, RequestResp, ":1\r\n", log: log);
        Assert.True(result);
    }

    [Fact(Timeout = 10000)]
    public async Task SetAddWithExpiry_KeepTtl()
    {
        Func<IDatabaseAsync, Task<bool>> call = d => d.SetAddAsync("k", "m", Expiration.CreateOrKeepTtl((TimeSpan?)null, keepTtl: true), When.Always);
        const string RequestResp = "*6\r\n$6\r\nSADDEX\r\n$1\r\nk\r\n$7\r\nKEEPTTL\r\n$7\r\nMEMBERS\r\n$1\r\n1\r\n$1\r\nm\r\n";

        var result = await RoundTrip.ExecuteAsync(call, RequestResp, ":1\r\n", log: log);
        Assert.True(result);
    }

    [Fact(Timeout = 10000)]
    public async Task SetAddWithExpiry_Bare_DiscardsTtl()
    {
        Func<IDatabaseAsync, Task<bool>> call = d => d.SetAddAsync("k", "m", Expiration.CreateOrKeepTtl((TimeSpan?)null, keepTtl: false), When.Always);
        const string RequestResp = "*5\r\n$6\r\nSADDEX\r\n$1\r\nk\r\n$7\r\nMEMBERS\r\n$1\r\n1\r\n$1\r\nm\r\n";

        var result = await RoundTrip.ExecuteAsync(call, RequestResp, ":0\r\n", log: log);
        Assert.False(result);
    }

    [Fact(Timeout = 10000)]
    public async Task SetAddWithExpiry_ExAt()
    {
        Func<IDatabaseAsync, Task<bool>> call = d => d.SetAddAsync("k", "m", new Expiration(NextCentury), When.Always);
        const string RequestResp = "*7\r\n$6\r\nSADDEX\r\n$1\r\nk\r\n$4\r\nEXAT\r\n$10\r\n4133980800\r\n$7\r\nMEMBERS\r\n$1\r\n1\r\n$1\r\nm\r\n";

        var result = await RoundTrip.ExecuteAsync(call, RequestResp, ":1\r\n", log: log);
        Assert.True(result);
    }

    [Fact(Timeout = 10000)]
    public async Task SetAddWithExpiry_Mnx()
    {
        Func<IDatabaseAsync, Task<bool>> call = d => d.SetAddAsync("k", new RedisValue[] { "a", "b" }, Expiration.CreateOrKeepTtl(TimeSpan.FromSeconds(15), keepTtl: false), When.NotExists);
        const string RequestResp = "*9\r\n$6\r\nSADDEX\r\n$1\r\nk\r\n$3\r\nMNX\r\n$2\r\nEX\r\n$2\r\n15\r\n$7\r\nMEMBERS\r\n$1\r\n2\r\n$1\r\na\r\n$1\r\nb\r\n";

        // one existing member vetoes the whole batch: reply 0, nothing added
        var result = await RoundTrip.ExecuteAsync(call, RequestResp, ":0\r\n", log: log);
        Assert.False(result);
    }

    [Fact(Timeout = 10000)]
    public async Task SetAddWithExpiry_Mxx()
    {
        Func<IDatabaseAsync, Task<bool>> call = d => d.SetAddAsync("k", new RedisValue[] { "a", "b" }, new Expiration(NextCentury), When.Exists);
        const string RequestResp = "*9\r\n$6\r\nSADDEX\r\n$1\r\nk\r\n$3\r\nMXX\r\n$4\r\nEXAT\r\n$10\r\n4133980800\r\n$7\r\nMEMBERS\r\n$1\r\n2\r\n$1\r\na\r\n$1\r\nb\r\n";

        var result = await RoundTrip.ExecuteAsync(call, RequestResp, ":1\r\n", log: log);
        Assert.True(result);
    }

    [Fact(Timeout = 10000)]
    public async Task SetAddWithExpiry_SingleElementArray_SameAsSingle()
    {
        Func<IDatabaseAsync, Task<bool>> call = d => d.SetAddAsync("k", new RedisValue[] { "m" }, Expiration.CreateOrKeepTtl(TimeSpan.FromSeconds(15), keepTtl: false), When.Always);
        const string RequestResp = "*7\r\n$6\r\nSADDEX\r\n$1\r\nk\r\n$2\r\nEX\r\n$2\r\n15\r\n$7\r\nMEMBERS\r\n$1\r\n1\r\n$1\r\nm\r\n";

        var result = await RoundTrip.ExecuteAsync(call, RequestResp, ":1\r\n", log: log);
        Assert.True(result);
    }

    [Fact(Timeout = 10000)]
    public async Task SetMemberExpire_SecondsPrecision()
    {
        Func<IDatabaseAsync, Task<ExpireResult[]>> call = d => d.SetMemberExpireAsync("k", new RedisValue[] { "a", "b" }, TimeSpan.FromMilliseconds(90_000), ExpireWhen.Always);
        const string RequestResp = "*7\r\n$7\r\nSEXPIRE\r\n$1\r\nk\r\n$2\r\n90\r\n$7\r\nMEMBERS\r\n$1\r\n2\r\n$1\r\na\r\n$1\r\nb\r\n";

        var result = await RoundTrip.ExecuteAsync(call, RequestResp, "*2\r\n:1\r\n:-2\r\n", log: log);
        Assert.Equal(new[] { ExpireResult.Success, ExpireResult.NoSuchField }, result);
    }

    [Fact(Timeout = 10000)]
    public async Task SetMemberExpire_MillisecondsPrecision()
    {
        Func<IDatabaseAsync, Task<ExpireResult[]>> call = d => d.SetMemberExpireAsync("k", new RedisValue[] { "a" }, TimeSpan.FromMilliseconds(1500), ExpireWhen.Always);
        const string RequestResp = "*6\r\n$8\r\nSPEXPIRE\r\n$1\r\nk\r\n$4\r\n1500\r\n$7\r\nMEMBERS\r\n$1\r\n1\r\n$1\r\na\r\n";

        var result = await RoundTrip.ExecuteAsync(call, RequestResp, "*1\r\n:1\r\n", log: log);
        Assert.Equal(new[] { ExpireResult.Success }, result);
    }

    [Fact(Timeout = 10000)]
    public async Task SetMemberExpire_Gt()
    {
        Func<IDatabaseAsync, Task<ExpireResult[]>> call = d => d.SetMemberExpireAsync("k", new RedisValue[] { "a" }, TimeSpan.FromMilliseconds(90_000), ExpireWhen.GreaterThanCurrentExpiry);
        const string RequestResp = "*7\r\n$7\r\nSEXPIRE\r\n$1\r\nk\r\n$2\r\n90\r\n$2\r\nGT\r\n$7\r\nMEMBERS\r\n$1\r\n1\r\n$1\r\na\r\n";

        // GT loses to a member with no expiry (no expiry counts as infinite)
        var result = await RoundTrip.ExecuteAsync(call, RequestResp, "*1\r\n:0\r\n", log: log);
        Assert.Equal(new[] { ExpireResult.ConditionNotMet }, result);
    }

    [Fact(Timeout = 10000)]
    public async Task SetMemberExpireAt_SecondsPrecision()
    {
        Func<IDatabaseAsync, Task<ExpireResult[]>> call = d => d.SetMemberExpireAsync("k", new RedisValue[] { "a" }, DateTimeOffset.FromUnixTimeMilliseconds(NextCenturyUnixSeconds * 1000).UtcDateTime, ExpireWhen.Always);
        const string RequestResp = "*6\r\n$9\r\nSEXPIREAT\r\n$1\r\nk\r\n$10\r\n4133980800\r\n$7\r\nMEMBERS\r\n$1\r\n1\r\n$1\r\na\r\n";

        var result = await RoundTrip.ExecuteAsync(call, RequestResp, "*1\r\n:1\r\n", log: log);
        Assert.Equal(new[] { ExpireResult.Success }, result);
    }

    [Fact(Timeout = 10000)]
    public async Task SetMemberExpireAt_MillisecondsPrecision()
    {
        Func<IDatabaseAsync, Task<ExpireResult[]>> call = d => d.SetMemberExpireAsync("k", new RedisValue[] { "a" }, DateTimeOffset.FromUnixTimeMilliseconds((NextCenturyUnixSeconds * 1000) + 500).UtcDateTime, ExpireWhen.Always);
        const string RequestResp = "*6\r\n$10\r\nSPEXPIREAT\r\n$1\r\nk\r\n$13\r\n4133980800500\r\n$7\r\nMEMBERS\r\n$1\r\n1\r\n$1\r\na\r\n";

        // an expiration already in the past deletes the member: reply 2
        var result = await RoundTrip.ExecuteAsync(call, RequestResp, "*1\r\n:2\r\n", log: log);
        Assert.Equal(new[] { ExpireResult.Due }, result);
    }

    [Fact(Timeout = 10000)]
    public async Task SetMemberGetTimeToLive_SendsMembersBlock()
    {
        Func<IDatabaseAsync, Task<long[]>> call = d => d.SetMemberGetTimeToLiveAsync("k", new RedisValue[] { "a", "b" });
        const string RequestResp = "*6\r\n$5\r\nSPTTL\r\n$1\r\nk\r\n$7\r\nMEMBERS\r\n$1\r\n2\r\n$1\r\na\r\n$1\r\nb\r\n";

        var result = await RoundTrip.ExecuteAsync(call, RequestResp, "*2\r\n:9500\r\n:-1\r\n", log: log);
        Assert.Equal(new long[] { 9500, -1 }, result);
    }

    [Fact(Timeout = 10000)]
    public async Task SetMemberGetExpireDateTime_SendsMembersBlock()
    {
        Func<IDatabaseAsync, Task<long[]>> call = d => d.SetMemberGetExpireDateTimeAsync("k", new RedisValue[] { "a" });
        const string RequestResp = "*5\r\n$12\r\nSPEXPIRETIME\r\n$1\r\nk\r\n$7\r\nMEMBERS\r\n$1\r\n1\r\n$1\r\na\r\n";

        var result = await RoundTrip.ExecuteAsync(call, RequestResp, "*1\r\n:4133980800000\r\n", log: log);
        Assert.Equal(new[] { NextCenturyUnixSeconds * 1000 }, result);
    }

    [Fact(Timeout = 10000)]
    public async Task SetMemberPersist_SendsMembersBlock()
    {
        Func<IDatabaseAsync, Task<PersistResult[]>> call = d => d.SetMemberPersistAsync("k", new RedisValue[] { "a", "b" });
        const string RequestResp = "*6\r\n$8\r\nSPERSIST\r\n$1\r\nk\r\n$7\r\nMEMBERS\r\n$1\r\n2\r\n$1\r\na\r\n$1\r\nb\r\n";

        var result = await RoundTrip.ExecuteAsync(call, RequestResp, "*2\r\n:1\r\n:-2\r\n", log: log);
        Assert.Equal(new[] { PersistResult.Success, PersistResult.NoSuchField }, result);
    }
}
