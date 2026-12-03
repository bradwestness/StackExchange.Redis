using System;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using StackExchange.Redis.Caching;
using StackExchange.Redis.Protocol;
using Xunit;

namespace StackExchange.Redis.Tests;

/// <summary>
/// A request's content hash is computed when the client-side cache first needs it, and once: never for a request
/// the cache does not look up (an uncached read, any write), and once - not once per copy of the key - across a
/// lookup, the in-flight probe, the doorkeeper, registering the fill, storing it and clearing the in-flight marker.
/// </summary>
/// <remarks>
/// Counted with <see cref="RespRequest.HashComputations"/>, which is per thread; the fake executor answers inline,
/// so the whole round trip - fill and store included - runs on the test's thread. The counter exists in DEBUG builds
/// of the library only, so the counting tests skip in Release - which is what CI builds; run them locally in Debug.
/// </remarks>
public class RequestHashTests
{
    private const CommandFlags Readable = CommandFlags.CommandRetryReadOnly;

    private sealed class InlineExecutor(string reply) : RespExecutorBase
    {
        public int Sends;

        public override int Database => 0;

        public override RespPayload Send(in RespRequest request)
        {
            Sends++;
            return (request.Flags & CommandFlags.FireAndForget) != 0 ? null! : RespPayload.Create(Encoding.UTF8.GetBytes(reply));
        }

        public override ValueTask<RespPayload> SendAsync(RespRequest request, CancellationToken cancellationToken = default)
            => new(Send(request));
    }

    private static (RespDatabaseContext Context, RespClientCache Cache, InlineExecutor Executor) Create(CacheAdmission admission, string reply = "$1\r\na\r\n")
    {
        var cache = new RespClientCache(new CacheOptions { Admission = admission });
        var executor = new InlineExecutor(reply);
        return (new RespDatabaseContext(new RespContext().WithExecutor(executor).WithCache(cache)), cache, executor);
    }

    private static async Task<long> HashesDuring(Func<Task> action)
    {
        Assert.SkipUnless(RespRequest.CountsHashes, "hash counting exists in DEBUG builds of the library only");
        var before = RespRequest.HashComputations;
        await action();
        return RespRequest.HashComputations - before;
    }

    [Fact]
    public async Task MissAndStoreHashOnce_HitHashesOnce()
    {
        var (context, cache, executor) = Create(CacheAdmission.OnFirstMiss);
        using (cache)
        {
            // miss: lookup, in-flight probe, fill registration, store, in-flight removal - one hash between them
            Assert.Equal(1, await HashesDuring(async () => Assert.Equal("a", await context.SendAsync<string>($"{RedisCommand.GET}{(RedisKey)"k"}", Readable))));
            Assert.Equal(1, cache.Count);

            // hit
            Assert.Equal(1, await HashesDuring(async () => Assert.Equal("a", await context.SendAsync<string>($"{RedisCommand.GET}{(RedisKey)"k"}", Readable))));
            Assert.Equal(1, executor.Sends);

            // invalidated, then re-filled over the dead entry: still one
            Assert.True(cache.OnInvalidate("k"u8));
            Assert.Equal(1, await HashesDuring(async () => Assert.Equal("a", await context.SendAsync<string>($"{RedisCommand.GET}{(RedisKey)"k"}", Readable))));
            Assert.Equal(2, executor.Sends);
        }
    }

    [Fact]
    public async Task TheDoorkeeperReusesTheLookupHash()
    {
        var (context, cache, _) = Create(CacheAdmission.OnRepeatedMiss);
        using (cache)
        {
            // first miss: remembered by the doorkeeper, not stored
            Assert.Equal(1, await HashesDuring(async () => await context.SendAsync<string>($"{RedisCommand.GET}{(RedisKey)"k"}", Readable)));
            Assert.Equal(0, cache.Count);

            // second miss: admitted and stored
            Assert.Equal(1, await HashesDuring(async () => await context.SendAsync<string>($"{RedisCommand.GET}{(RedisKey)"k"}", Readable)));
            Assert.Equal(1, cache.Count);
        }
    }

    [Fact]
    public async Task RequestsTheCacheNeverLooksUpAreNeverHashed()
    {
        var (context, cache, _) = Create(CacheAdmission.OnFirstMiss, "+OK\r\n");
        using (cache)
        {
            var value = new byte[100_000];

            // a large write, with caching on: invalidation reads the key, never the value
            Assert.Equal(0, await HashesDuring(async () => await context.SendAsync<string>($"{RedisCommand.SET}{(RedisKey)"k"}{(RedisValue)value}", CommandFlags.None)));

            // a read that opted out
            Assert.Equal(0, await HashesDuring(async () => await context.SendAsync<string>($"{RedisCommand.GET}{(RedisKey)"k"}", Readable | CommandFlags.CacheOptOut)));
        }
    }

    [Fact]
    public void RequestsCompareAndHashByContent()
    {
        var bytes = "*2\r\n$3\r\nGET\r\n$3\r\nfoo\r\n"u8.ToArray();
        var copy = (byte[])bytes.Clone();
        var other = "*2\r\n$3\r\nGET\r\n$3\r\nbar\r\n"u8.ToArray();

        // different arrays, offsets and flags: identity is the rendered bytes only
        var padded = new byte[bytes.Length + 7];
        bytes.CopyTo(padded, 7);
        var a = new RespRequest(bytes, null, 0, bytes.Length);
        var b = new RespRequest(padded, null, 7, bytes.Length, flags: CommandFlags.PreferReplica);
        var c = new RespRequest(copy, null, 0, copy.Length).WithFlags(CommandFlags.DemandMaster);
        var d = new RespRequest(other, null, 0, other.Length);

        Assert.True(a.Equals(b));
        Assert.True(a.Equals(c));
        Assert.False(a.Equals(d));
        Assert.Equal(a.GetHashCode(), b.GetHashCode());
        Assert.Equal(a.GetHashCode(), c.GetHashCode());
        Assert.Equal(a.GetHashCode(), a.GetHashCode()); // computed on demand, so it must be stable across calls
        Assert.NotEqual(0, default(RespRequest).GetHashCode()); // 0 means "not computed", so it is never a result
    }

}
