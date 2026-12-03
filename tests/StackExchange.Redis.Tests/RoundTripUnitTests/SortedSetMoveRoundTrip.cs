using System;
using System.Threading.Tasks;
using Xunit;

namespace StackExchange.Redis.Tests.RoundTripUnitTests;

/// <summary>
/// Exact-bytes tests for the Redis 8.12 sorted-set moves, <c>ZMOVE</c> and <c>ZMOVEMEMBER</c>.
/// </summary>
public class SortedSetMoveRoundTrip(ITestOutputHelper log)
{
    private const string Prefix = "$1\r\ns\r\n$1\r\nd\r\n"; // the two keys
    private const string TwoPairsResp2 = "*2\r\n*2\r\n$1\r\na\r\n$1\r\n1\r\n*2\r\n$1\r\nb\r\n$1\r\n2\r\n";
    private const string TwoPairsResp3 = "*2\r\n*2\r\n$1\r\na\r\n,1\r\n*2\r\n$1\r\nb\r\n,2\r\n";

    [Theory(Timeout = 10000)]
    [InlineData(Order.Ascending, null, "*4\r\n$5\r\nZMOVE\r\n" + Prefix + "$3\r\nMIN\r\n")]
    [InlineData(Order.Descending, null, "*4\r\n$5\r\nZMOVE\r\n" + Prefix + "$3\r\nMAX\r\n")]
    [InlineData(Order.Ascending, 10L, "*6\r\n$5\r\nZMOVE\r\n" + Prefix + "$3\r\nMIN\r\n$5\r\nCOUNT\r\n$2\r\n10\r\n")]
    [InlineData(Order.Descending, 10L, "*6\r\n$5\r\nZMOVE\r\n" + Prefix + "$3\r\nMAX\r\n$5\r\nCOUNT\r\n$2\r\n10\r\n")]
    // the count passes through: an explicit 1 is not elided (as SortedSetPop does), and values the server rejects are still sent
    [InlineData(Order.Ascending, 1L, "*6\r\n$5\r\nZMOVE\r\n" + Prefix + "$3\r\nMIN\r\n$5\r\nCOUNT\r\n$1\r\n1\r\n")]
    [InlineData(Order.Ascending, 0L, "*6\r\n$5\r\nZMOVE\r\n" + Prefix + "$3\r\nMIN\r\n$5\r\nCOUNT\r\n$1\r\n0\r\n")]
    [InlineData(Order.Ascending, -1L, "*6\r\n$5\r\nZMOVE\r\n" + Prefix + "$3\r\nMIN\r\n$5\r\nCOUNT\r\n$2\r\n-1\r\n")]
    public async Task Move_ByEnd(Order order, long? count, string requestResp)
    {
        Func<IDatabaseAsync, Task<SortedSetEntry[]?>> call = db => db.SortedSetMoveAsync("s", "d", order, count);

        var result = await RoundTrip.ExecuteAsync(call, requestResp, TwoPairsResp2, log: log);

        AssertTwoPairs(result);
    }

    [Theory(Timeout = 10000)]
    [InlineData(1d, 2d, Exclude.None, null, "*6\r\n$5\r\nZMOVE\r\n" + Prefix + "$7\r\nBYSCORE\r\n$1\r\n1\r\n$1\r\n2\r\n")]
    [InlineData(1d, 2d, Exclude.None, 500L, "*8\r\n$5\r\nZMOVE\r\n" + Prefix + "$7\r\nBYSCORE\r\n$1\r\n1\r\n$1\r\n2\r\n$5\r\nCOUNT\r\n$3\r\n500\r\n")]
    [InlineData(1d, 2d, Exclude.Start, null, "*6\r\n$5\r\nZMOVE\r\n" + Prefix + "$7\r\nBYSCORE\r\n$2\r\n(1\r\n$1\r\n2\r\n")]
    [InlineData(1d, 2d, Exclude.Stop, null, "*6\r\n$5\r\nZMOVE\r\n" + Prefix + "$7\r\nBYSCORE\r\n$1\r\n1\r\n$2\r\n(2\r\n")]
    [InlineData(1.5d, 2.5d, Exclude.Both, 3L, "*8\r\n$5\r\nZMOVE\r\n" + Prefix + "$7\r\nBYSCORE\r\n$4\r\n(1.5\r\n$4\r\n(2.5\r\n$5\r\nCOUNT\r\n$1\r\n3\r\n")]
    [InlineData(double.NegativeInfinity, double.PositiveInfinity, Exclude.None, null, "*6\r\n$5\r\nZMOVE\r\n" + Prefix + "$7\r\nBYSCORE\r\n$4\r\n-inf\r\n$4\r\n+inf\r\n")]
    [InlineData(double.NegativeInfinity, 1700000000d, Exclude.Stop, 500L, "*8\r\n$5\r\nZMOVE\r\n" + Prefix + "$7\r\nBYSCORE\r\n$4\r\n-inf\r\n$11\r\n(1700000000\r\n$5\r\nCOUNT\r\n$3\r\n500\r\n")]
    public async Task Move_ByScore(double start, double stop, Exclude exclude, long? count, string requestResp)
    {
        Func<IDatabaseAsync, Task<SortedSetEntry[]?>> call = db => db.SortedSetMoveByScoreAsync("s", "d", start, stop, exclude, count);

        var result = await RoundTrip.ExecuteAsync(call, requestResp, TwoPairsResp2, log: log);

        AssertTwoPairs(result);
    }

    [Theory(Timeout = 10000)]
    [InlineData(When.Always, "*7\r\n$11\r\nZMOVEMEMBER\r\n" + Prefix + "$7\r\nMEMBERS\r\n$1\r\n2\r\n$1\r\na\r\n$1\r\nb\r\n")]
    [InlineData(When.NotExists, "*8\r\n$11\r\nZMOVEMEMBER\r\n" + Prefix + "$2\r\nNX\r\n$7\r\nMEMBERS\r\n$1\r\n2\r\n$1\r\na\r\n$1\r\nb\r\n")]
    [InlineData(When.Exists, "*8\r\n$11\r\nZMOVEMEMBER\r\n" + Prefix + "$2\r\nXX\r\n$7\r\nMEMBERS\r\n$1\r\n2\r\n$1\r\na\r\n$1\r\nb\r\n")]
    public async Task MoveMembers_Condition(When when, string requestResp)
    {
        Func<IDatabaseAsync, Task<SortedSetEntry[]?>> call = db => db.SortedSetMoveMembersAsync("s", "d", new RedisValue[] { "a", "b" }, when);

        var result = await RoundTrip.ExecuteAsync(call, requestResp, TwoPairsResp2, log: log);

        AssertTwoPairs(result);
    }

    [Fact(Timeout = 10000)]
    public async Task MoveMembers_PassThrough_KeywordsDuplicatesAndOrder()
    {
        // members that look like keywords are data, and duplicates / order are not "tidied"
        Func<IDatabaseAsync, Task<SortedSetEntry[]?>> call = db => db.SortedSetMoveMembersAsync("s", "d", new RedisValue[] { "NX", "MEMBERS", "b", "b", "a" }, When.Always);
        const string RequestResp = "*10\r\n$11\r\nZMOVEMEMBER\r\n" + Prefix + "$7\r\nMEMBERS\r\n$1\r\n5\r\n$2\r\nNX\r\n$7\r\nMEMBERS\r\n$1\r\nb\r\n$1\r\nb\r\n$1\r\na\r\n";

        var result = await RoundTrip.ExecuteAsync(call, RequestResp, "*-1\r\n", log: log);

        Assert.Null(result);
    }

    [Fact(Timeout = 10000)]
    public async Task MoveMembers_Empty_IsSentForTheServerToReject()
    {
        const string RequestResp = "*5\r\n$11\r\nZMOVEMEMBER\r\n" + Prefix + "$7\r\nMEMBERS\r\n$1\r\n0\r\n";
        var executor = new RoundTripExecutor("-ERR wrong number of arguments for 'zmovemember' command\r\n");

        // the fake hands back raw payloads, so the error surfaces as a RespException rather than the
        // RedisServerException a real connection raises; what matters here is that it came from the server
        var ex = await Assert.ThrowsAnyAsync<Exception>(() => RoundTrip.Database(executor).SortedSetMoveMembersAsync("s", "d", []));

        Assert.Contains("wrong number of arguments for 'zmovemember' command", ex.Message);
        RoundTrip.AssertSent(executor, log, RequestResp);
    }

    [Fact]
    public void InvalidArguments_Throw()
    {
        var executor = new RoundTripExecutor("*-1\r\n");
        var db = RoundTrip.Database(executor);
        Assert.Throws<ArgumentNullException>("members", () => db.SortedSetMoveMembers("s", "d", null!, When.Always));
        Assert.Throws<ArgumentOutOfRangeException>("when", () => db.SortedSetMoveMembers("s", "d", ["a"], (When)42));
        Assert.Throws<ArgumentOutOfRangeException>("order", () => db.SortedSetMove("s", "d", (Order)42, null));
        Assert.Empty(executor.Frames);
    }

    [Theory(Timeout = 10000)]
    [InlineData(RedisProtocol.Resp2, TwoPairsResp2)]
    [InlineData(RedisProtocol.Resp3, TwoPairsResp3)]
    public async Task Reply_SameResultInBothProtocols(RedisProtocol protocol, string responseResp)
    {
        _ = protocol; // labels the reply shape: the handler reads the shape it is given, not a negotiated protocol
        Func<IDatabaseAsync, Task<SortedSetEntry[]?>> call = db => db.SortedSetMoveAsync("s", "d", Order.Ascending, 2);
        const string RequestResp = "*6\r\n$5\r\nZMOVE\r\n" + Prefix + "$3\r\nMIN\r\n$5\r\nCOUNT\r\n$1\r\n2\r\n";

        var result = await RoundTrip.ExecuteAsync(call, RequestResp, responseResp, log: log);

        AssertTwoPairs(result);
    }

    [Theory(Timeout = 10000)]
    [InlineData(RedisProtocol.Resp2, "*-1\r\n")]
    [InlineData(RedisProtocol.Resp3, "_\r\n")]
    public async Task Reply_NothingMoved_IsNull(RedisProtocol protocol, string responseResp)
    {
        _ = protocol; // as above
        Func<IDatabaseAsync, Task<SortedSetEntry[]?>> call = db => db.SortedSetMoveAsync("s", "d", Order.Ascending, null);
        const string RequestResp = "*4\r\n$5\r\nZMOVE\r\n" + Prefix + "$3\r\nMIN\r\n";

        var result = await RoundTrip.ExecuteAsync(call, RequestResp, responseResp, log: log);

        Assert.Null(result);
    }

    [Fact]
    public void BothAreWritesToThePrimary()
    {
        Assert.True(RedisCommand.ZMOVE.IsPrimaryOnly());
        Assert.True(RedisCommand.ZMOVEMEMBER.IsPrimaryOnly());
    }

    private static void AssertTwoPairs(SortedSetEntry[]? result)
    {
        Assert.NotNull(result);
        Assert.Equal(2, result.Length);
        Assert.Equal("a", result[0].Element);
        Assert.Equal(1, result[0].Score);
        Assert.Equal("b", result[1].Element);
        Assert.Equal(2, result[1].Score);
    }
}
