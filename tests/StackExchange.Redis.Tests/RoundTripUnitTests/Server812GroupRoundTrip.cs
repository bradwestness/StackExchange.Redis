using System;
using System.Linq;
using System.Threading.Tasks;
using Xunit;

namespace StackExchange.Redis.Tests.RoundTripUnitTests;

/// <summary>
/// The Redis 8.12 commands through the v4 group methods themselves, rather than through <see cref="IDatabase"/>:
/// the lease-returning forms, and the spellings that only exist here (<c>AddWithExpiry</c>, the
/// <see cref="Expiration"/>-typed member expiry).
/// </summary>
public class Server812GroupRoundTrip(ITestOutputHelper log)
{
    private static (RespDatabaseContext Context, RoundTripExecutor Executor) Target(params string[] replies)
    {
        var executor = new RoundTripExecutor(replies);
        return (RoundTrip.Context(executor), executor);
    }

    [Fact]
    public async Task Bitmaps_Positions_IsALease()
    {
        var (ctx, executor) = Target("*3\r\n:1\r\n:7\r\n:9\r\n");

        using var positions = await ctx.Bitmaps.PositionsAsync("k", bit: false, limit: 3);

        Assert.Equal([1L, 7, 9], positions.ToArray());
        RoundTrip.AssertSent(executor, log, "*7\r\n$16\r\nBITRANGEINTARRAY\r\n$1\r\nk\r\n$1\r\n0\r\n$2\r\n-1\r\n$5\r\nLIMIT\r\n$1\r\n3\r\n$5\r\nZEROS\r\n");
    }

    [Fact]
    public async Task Sets_AddWithExpiry_Single()
    {
        var (ctx, executor) = Target(":1\r\n");

        Assert.True(await ctx.Sets.AddWithExpiryAsync("k", "m", TimeSpan.FromSeconds(15), When.NotExists));
        RoundTrip.AssertSent(executor, log, "*8\r\n$6\r\nSADDEX\r\n$1\r\nk\r\n$3\r\nMNX\r\n$2\r\nEX\r\n$2\r\n15\r\n$7\r\nMEMBERS\r\n$1\r\n1\r\n$1\r\nm\r\n");
    }

    [Fact]
    public void Sets_AddWithExpiry_RejectsPersist()
    {
        var (ctx, executor) = Target(":1\r\n");

        var ex = Assert.Throws<ArgumentException>(() => ctx.Sets.AddWithExpiryAsync("k", "m", Expiration.Persist));
        Assert.Equal("expiry", ex.ParamName);
        Assert.Empty(executor.Frames);
    }

    [Fact]
    public async Task Sets_Expire_IsALease_AndRefusesKeepTtl()
    {
        var (ctx, executor) = Target("*2\r\n:1\r\n:-2\r\n");

        Assert.Throws<ArgumentException>(() => ctx.Sets.ExpireAsync("k", new RedisValue[] { "a" }, Expiration.KeepTtl));
        Assert.Empty(executor.Frames);

        using var results = await ctx.Sets.ExpireAsync("k", new RedisValue[] { "a", "b" }, TimeSpan.FromMilliseconds(1500), ExpireWhen.HasNoExpiry);

        Assert.Equal([ExpireResult.Success, ExpireResult.NoSuchField], results.ToArray());
        RoundTrip.AssertSent(executor, log, "*8\r\n$8\r\nSPEXPIRE\r\n$1\r\nk\r\n$4\r\n1500\r\n$2\r\nNX\r\n$7\r\nMEMBERS\r\n$1\r\n2\r\n$1\r\na\r\n$1\r\nb\r\n");
    }

    [Fact]
    public async Task Sets_TimeToLive_IsNeverCached()
    {
        var (ctx, executor) = Target("*1\r\n:9500\r\n");

        using var ttl = await ctx.Sets.GetTimeToLiveAsync("k", new RedisValue[] { "a" });

        Assert.Equal([9500L], ttl.ToArray());
        Assert.True((executor.Flags.Single() & CommandFlagsInternal.NeverCachedFlag) != 0);
    }

    [Fact]
    public async Task SortedSets_Move_NilIsNull_PairsAreALease()
    {
        var (ctx, executor) = Target("*-1\r\n", "*1\r\n*2\r\n$1\r\na\r\n$1\r\n1\r\n");

        Assert.Null(await ctx.SortedSets.MoveAsync("s", "d"));

        using var moved = await ctx.SortedSets.MoveByScoreAsync("s", "d", 0, 1, Exclude.Start, count: 5);
        Assert.NotNull(moved);
        var entry = Assert.Single(moved.ToArray());
        Assert.Equal("a", entry.Element);
        Assert.Equal(1, entry.Score);

        RoundTrip.AssertSent(
            executor,
            log,
            "*4\r\n$5\r\nZMOVE\r\n$1\r\ns\r\n$1\r\nd\r\n$3\r\nMIN\r\n",
            "*8\r\n$5\r\nZMOVE\r\n$1\r\ns\r\n$1\r\nd\r\n$7\r\nBYSCORE\r\n$2\r\n(0\r\n$1\r\n1\r\n$5\r\nCOUNT\r\n$1\r\n5\r\n");
    }

    [Fact]
    public async Task Keys_BlessFlags()
    {
        var (ctx, executor) = Target("*1\r\n$8\r\nNO-EVICT\r\n");

        Assert.Equal(BlessFlags.NoEvict, await ctx.Keys.BlessFlagsAsync("key"));
        RoundTrip.AssertSent(executor, log, "*3\r\n$5\r\nBLESS\r\n$3\r\nGET\r\n$3\r\nkey\r\n");
    }
}
