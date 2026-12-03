using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using StackExchange.Redis.Protocol;
using Xunit;

namespace StackExchange.Redis.Tests.RoundTripUnitTests;

/// <summary>
/// Wire bytes, routing and retry category for the <c>BLESS</c> subcommands. <c>BLESS</c> itself is replica-eligible,
/// so the write subcommands have to be raised to primary-only by the group methods.
/// </summary>
public class BlessRoundTrip(ITestOutputHelper log)
{
    [Theory(Timeout = 10000)]
    [InlineData("SET", "*4\r\n$5\r\nBLESS\r\n$3\r\nSET\r\n$3\r\nkey\r\n$8\r\nNO-EVICT\r\n", ":1\r\n", true)]
    [InlineData("SET", "*4\r\n$5\r\nBLESS\r\n$3\r\nSET\r\n$3\r\nkey\r\n$8\r\nNO-EVICT\r\n", ":0\r\n", false)]
    [InlineData("CLEAR", "*4\r\n$5\r\nBLESS\r\n$5\r\nCLEAR\r\n$3\r\nkey\r\n$8\r\nNO-EVICT\r\n", ":1\r\n", true)]
    public async Task SetClear_RoundTrips(string subcommand, string requestResp, string responseResp, bool expected)
    {
        var result = await RoundTrip.ExecuteAsync(
            db => subcommand == "SET" ? db.KeyBlessAsync("key", BlessFlags.NoEvict) : db.KeyUnblessAsync("key", BlessFlags.NoEvict),
            requestResp,
            responseResp,
            log: log);
        Assert.Equal(expected, result);
    }

    [Theory(Timeout = 10000)]
    [InlineData("*1\r\n$8\r\nNO-EVICT\r\n", BlessFlags.NoEvict)]
    [InlineData("*0\r\n", BlessFlags.None)]
    [InlineData("*2\r\n$8\r\nNO-EVICT\r\n$9\r\nNOT-KNOWN\r\n", BlessFlags.NoEvict)] // names from a newer server are ignored
    public async Task Get_RoundTrips(string responseResp, BlessFlags expected)
    {
        const string RequestResp = "*3\r\n$5\r\nBLESS\r\n$3\r\nGET\r\n$3\r\nkey\r\n";
        var result = await RoundTrip.ExecuteAsync(db => db.KeyBlessFlagsAsync("key"), RequestResp, responseResp, log: log);
        Assert.Equal(expected, result);
    }

    [Fact(Timeout = 10000)]
    public async Task Scan_RoundTrips()
    {
        // COUNT is always sent: the server's default (1024) is not the library's page size
        const string RequestResp = "*6\r\n$5\r\nBLESS\r\n$4\r\nSCAN\r\n$1\r\n0\r\n$8\r\nNO-EVICT\r\n$5\r\nCOUNT\r\n$3\r\n250\r\n";
        var executor = new RoundTripExecutor("*2\r\n$1\r\n0\r\n*2\r\n$1\r\na\r\n$1\r\nb\r\n");
        var keys = new List<string?>();
        await foreach (var key in Scan(executor, BlessFlags.NoEvict, 250)) keys.Add(key);

        Assert.Equal(["a", "b"], keys);
        RoundTrip.AssertSent(executor, log, RequestResp);
    }

    [Fact]
    public void Scan_PageSizeIsSentAsCount()
    {
        const string RequestResp = "*6\r\n$5\r\nBLESS\r\n$4\r\nSCAN\r\n$1\r\n0\r\n$8\r\nNO-EVICT\r\n$5\r\nCOUNT\r\n$2\r\n10\r\n";
        var executor = new RoundTripExecutor("*2\r\n$1\r\n0\r\n*0\r\n");

        Assert.Empty(Scan(executor, BlessFlags.NoEvict, 10).ToArray());
        RoundTrip.AssertSent(executor, log, RequestResp);
    }

    [Fact]
    public void WritesArePrimaryOnly_ReadsAreNot()
    {
        Assert.False(RedisCommand.BLESS.IsPrimaryOnly());

        var executor = new RoundTripExecutor(":1\r\n", ":1\r\n", "*0\r\n");
        var db = RoundTrip.Database(executor);
        db.KeyBless("key", BlessFlags.NoEvict, CommandFlags.PreferReplica);
        db.KeyUnbless("key", BlessFlags.NoEvict, CommandFlags.PreferReplica);
        db.KeyBlessFlags("key", CommandFlags.PreferReplica);

        Assert.Equal(CommandFlags.DemandMaster, Routing(executor.Flags[0]));
        Assert.Equal(CommandFlags.DemandMaster, Routing(executor.Flags[1]));
        Assert.Equal(CommandFlags.PreferReplica, Routing(executor.Flags[2]));
    }

    [Fact]
    public void WriteDemandingReplicaFails()
    {
        var executor = new RoundTripExecutor(":1\r\n");
        Assert.Throws<RedisCommandException>(() => RoundTrip.Database(executor).KeyBless("key", BlessFlags.NoEvict, CommandFlags.DemandReplica));
        Assert.Empty(executor.Frames);
    }

    [Fact]
    public void RetryCategories()
    {
        var executor = new RoundTripExecutor(":1\r\n", "*0\r\n");
        var db = RoundTrip.Database(executor);
        db.KeyBless("key", BlessFlags.NoEvict);
        db.KeyBlessFlags("key");

        // flag state converges, so a replayed SET/CLEAR leaves the same end-state; GET is lowered to a read
        Assert.Equal(CommandFlags.CommandRetryWriteChecked, executor.Flags[0] & CommandFlagsInternal.MaskRetryCategory);
        Assert.Equal(CommandFlags.CommandRetryReadOnly, executor.Flags[1] & CommandFlagsInternal.MaskRetryCategory);
    }

    [Theory]
    [InlineData(BlessFlags.None)]
    [InlineData((BlessFlags)2)]
    [InlineData(BlessFlags.NoEvict | (BlessFlags)4)]
    public void NoOrUnknownFlagsAreRejected(BlessFlags bless)
    {
        var executor = new RoundTripExecutor(":1\r\n");
        var db = RoundTrip.Database(executor);
        Assert.Throws<ArgumentOutOfRangeException>(() => db.KeyBless("key", bless));
        Assert.Throws<ArgumentOutOfRangeException>(() => db.KeyUnbless("key", bless));

        // eagerly: before the first page is asked for, not on the first MoveNext
        Assert.Throws<ArgumentOutOfRangeException>(() => Scan(executor, bless, 250));
        Assert.Empty(executor.Frames);
    }

    private static CommandFlags Routing(CommandFlags flags) => CommandFlagsInternal.GetPrimaryReplicaFlags(flags);

    // what IServer.BlessedKeys/BlessedKeysAsync return, once the database is resolved onto the context
    private static RespScanEnumerable<RedisKey> Scan(RoundTripExecutor executor, BlessFlags bless, int pageSize)
        => RedisServer.BlessedKeysScan(new RespContext().WithExecutor(executor), bless, pageSize, 0, 0, CommandFlags.None);
}
