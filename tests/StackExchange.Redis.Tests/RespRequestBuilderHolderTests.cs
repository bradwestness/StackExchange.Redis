using System;
using System.Text;
using System.Threading.Tasks;
using StackExchange.Redis.Protocol;
using Xunit;

namespace StackExchange.Redis.Tests;

/// <summary>
/// <see cref="RespRequestBuilder.Holder"/>: a part-built request held across an <c>await</c>, with the holder owning the
/// buffer throughout - stored, taken out, grown while out, and when the code between take and send throws.
/// </summary>
public class RespRequestBuilderHolderTests
{
    private static readonly RespCommand Set = "SET".Command(), Del = "DEL".Command();

    private static RespContext Context(FakeExecutor executor)
        => (RespContext)new RespDatabaseContext(new RespContext().WithExecutor(executor));

    private delegate void BuilderAction(ref RespRequestBuilder builder);

    /// <summary>What <paramref name="action"/> throws; a lambda cannot capture the ref struct to hand to Assert.Throws.</summary>
    private static Exception? Catch(ref RespRequestBuilder builder, BuilderAction action)
    {
        try
        {
            action(ref builder);
            return null;
        }
        catch (Exception ex)
        {
            return ex;
        }
    }

    private static string Text(in RespRequestFrame frame) =>
        Encoding.UTF8.GetString(frame.Span.ToArray()).Replace("\r\n", "|");

    [Fact]
    public async Task ABuilderCrossesAnAwaitInTheHolder()
    {
        var executor = new FakeExecutor("+OK\r\n") { CaptureKeys = true };
        var ctx = Context(executor);
        using var holder = new RespRequestBuilder.Holder();

        // the documented shape, inline: a ref struct local in an async method is fine from C# 13, provided no
        // live value of it crosses the await - which is exactly what Store guarantees
        var cmd = ctx.Compose($"{Set} {(RedisKey)"user:1"} {(RedisValue)"marc"}");
        holder.Store(ref cmd);
        Assert.True(cmd.BufferReturned); // a move: the local no longer reaches the buffer
        await Task.Yield();

        holder.Take(out cmd);
        cmd.AppendFormatted((RedisValue)"EX");
        cmd.AppendFormatted(30);
        Assert.True(await ctx.SendAsync<bool>(ref cmd));

        Assert.Equal("*5|$3|SET|$6|user:1|$4|marc|$2|EX|$2|30|", Assert.Single(executor.Sent));
        Assert.False(holder.OwnsAny); // the send took the buffer; nothing is left for the holder to return
    }

    [Fact]
    public void StoringEmptiesTheLocal()
    {
        var ctx = new RespContext();
        using var holder = new RespRequestBuilder.Holder();
        var cmd = ctx.Compose($"{Set} {(RedisKey)"k"} {(RedisValue)"v"}");
        holder.Store(ref cmd);

        // every path off the emptied local is a clean refusal, not a second owner of the buffer
        Assert.True(cmd.BufferReturned);
        Assert.IsType<InvalidOperationException>(Catch(ref cmd, Complete));
        cmd.Dispose(); // a no-op, not a second return
        Assert.True(holder.IsStored);
    }

    private static void Complete(ref RespRequestBuilder cmd) => cmd.Complete().Dispose();

    [Fact]
    public void AGrowthWhileTakenIsTrackedByTheHolder()
    {
        var ctx = new RespContext();
        using var holder = new RespRequestBuilder.Holder();
        var cmd = ctx.Compose($"{Set} {(RedisKey)"k"}");
        holder.Store(ref cmd);

        holder.Take(out cmd);
        var before = cmd.BufferForTests!;
        var payload = new string('x', 5000);
        cmd.AppendFormatted((RedisValue)payload); // forces the pooled array to be swapped
        var after = cmd.BufferForTests!;
        Assert.NotSame(before, after);
        Assert.True(holder.Owns(after)); // so Dispose would return the new array, not the old one a second time

        holder.Store(ref cmd);
        holder.Take(out cmd);
        using var frame = cmd.Complete();
        Assert.Equal($"*3|$3|SET|$1|k|$5000|{payload}|", Text(frame));
        Assert.False(holder.OwnsAny);
    }

    [Fact]
    public void AThrowWhileTakenLeavesTheBufferWithTheHolder()
    {
        var ctx = new RespContext();
        var holder = new RespRequestBuilder.Holder();
        var cmd = ctx.Compose($"{Set} {(RedisKey)"k"}");
        holder.Store(ref cmd);
        holder.Take(out cmd);
        var buffer = cmd.BufferForTests!;

        // the case the holder exists for: the taken builder is a local that cannot be a using variable
        Assert.IsType<ArgumentException>(Catch(ref cmd, AppendNullKey));
        Assert.True(holder.Owns(buffer));

        holder.Dispose(); // returns it, though the builder was out
        Assert.False(holder.OwnsAny);
        cmd.Dispose(); // the holder already returned it: this must not return it again
        Assert.True(cmd.BufferReturned);
    }

    private static void AppendNullKey(ref RespRequestBuilder cmd) => cmd.AppendFormatted(default(RedisKey));

    [Fact]
    public void DisposingATakenBuilderEmptiesTheHolder()
    {
        var ctx = new RespContext();
        using var holder = new RespRequestBuilder.Holder();
        var cmd = ctx.Compose($"{Set} {(RedisKey)"k"}");
        holder.Store(ref cmd);
        holder.Take(out cmd);
        cmd.Dispose();
        Assert.False(holder.OwnsAny);

        // and the holder takes a fresh one
        var next = ctx.Compose($"{Del} {(RedisKey)"k"}");
        holder.Store(ref next);
        Assert.True(holder.IsStored);
    }

    [Fact]
    public async Task OneHolderServesEveryPassOfALoop()
    {
        var executor = new FakeExecutor(":1\r\n", ":1\r\n", ":1\r\n") { CaptureKeys = true };
        var ctx = Context(executor);
        using var holder = new RespRequestBuilder.Holder();

        for (int i = 0; i < 3; i++)
        {
            StoreDel(ctx, holder, $"key:{i}");
            await Task.Yield();
            holder.Take(out var cmd);
            Assert.Equal(1, await ctx.SendAsync<long>(ref cmd));
            Assert.False(holder.OwnsAny);
        }

        Assert.Equal(["*2|$3|DEL|$5|key:0|", "*2|$3|DEL|$5|key:1|", "*2|$3|DEL|$5|key:2|"], executor.Sent);
    }

    private static void StoreDel(RespContext ctx, RespRequestBuilder.Holder holder, RedisKey key)
    {
        var cmd = ctx.Compose($"{Del} {key}");
        holder.Store(ref cmd);
    }

    [Fact]
    public void AnAppendWhileTakenKeepsTheHolder()
    {
        var ctx = new RespContext();
        using var holder = new RespRequestBuilder.Holder();
        var cmd = ctx.Compose($"{Set} {(RedisKey)"k"}");
        holder.Store(ref cmd);
        holder.Take(out cmd);
        cmd.Append($"{(RedisValue)new string('y', 5000)}"); // moves through a second handler, and grows there
        Assert.True(holder.Owns(cmd.BufferForTests!));
        holder.Store(ref cmd); // still recognised as this holder's builder
        Assert.True(holder.IsStored);
    }

    [Fact]
    public void TakingFromAnEmptyHolderThrows()
    {
        using var holder = new RespRequestBuilder.Holder();
        Assert.Throws<InvalidOperationException>(() => holder.Take(out _));
    }

    [Fact]
    public void TakingTwiceThrows()
    {
        var ctx = new RespContext();
        using var holder = new RespRequestBuilder.Holder();
        var cmd = ctx.Compose($"{Set} {(RedisKey)"k"}");
        holder.Store(ref cmd);
        holder.Take(out cmd);
        Assert.Throws<InvalidOperationException>(() => holder.Take(out _));
        cmd.Dispose();
    }

    [Fact]
    public void StoringAnEmptyBuilderThrows()
    {
        using var holder = new RespRequestBuilder.Holder();
        var empty = default(RespRequestBuilder);
        Assert.IsType<InvalidOperationException>(Catch(ref empty, holder.Store));
        Assert.False(holder.OwnsAny);
    }

    [Fact]
    public void StoringAFreshBuilderWhileOneIsOutThrows()
    {
        var ctx = new RespContext();
        using var holder = new RespRequestBuilder.Holder();
        var first = ctx.Compose($"{Set} {(RedisKey)"a"}");
        holder.Store(ref first);
        holder.Take(out first);

        // storing this would orphan the buffer of the one still out
        var second = ctx.Compose($"{Set} {(RedisKey)"b"}");
        Assert.IsType<InvalidOperationException>(Catch(ref second, holder.Store));
        Assert.False(second.BufferReturned); // refused, not consumed: still the caller's to dispose
        second.Dispose();

        holder.Store(ref first); // the one that is out still goes back
        Assert.True(holder.IsStored);
    }

    [Fact]
    public void StoringIntoADifferentHolderThrows()
    {
        var ctx = new RespContext();
        using var mine = new RespRequestBuilder.Holder();
        using var other = new RespRequestBuilder.Holder();
        var cmd = ctx.Compose($"{Set} {(RedisKey)"k"}");
        mine.Store(ref cmd);
        mine.Take(out cmd);

        Assert.IsType<InvalidOperationException>(Catch(ref cmd, other.Store));
        Assert.False(other.OwnsAny);
        Assert.True(mine.Owns(cmd.BufferForTests!));
        cmd.Dispose();
    }

    [Fact]
    public void ADisposedHolderRefusesStoreAndTake()
    {
        var ctx = new RespContext();
        var holder = new RespRequestBuilder.Holder();
        holder.Dispose();
        var cmd = ctx.Compose($"{Set} {(RedisKey)"k"}");
        Assert.IsType<ObjectDisposedException>(Catch(ref cmd, holder.Store));
        Assert.Throws<ObjectDisposedException>(() => holder.Take(out _));
        cmd.Dispose();
    }

    [Fact]
    public void ABuilderWhoseHolderWasDisposedRefusesToSend()
    {
        var ctx = new RespContext();
        var holder = new RespRequestBuilder.Holder();
        var cmd = ctx.Compose($"{Set} {(RedisKey)"k"}");
        holder.Store(ref cmd);
        holder.Take(out cmd);
        holder.Dispose(); // returned the buffer the builder still points at

        Assert.IsType<ObjectDisposedException>(Catch(ref cmd, Complete));
        Assert.True(cmd.BufferReturned); // emptied, so nothing reaches the returned array again
    }

    [Fact]
    public void ABuilderWhoseHolderWasDisposedRefusesToGrow()
    {
        var ctx = new RespContext();
        var holder = new RespRequestBuilder.Holder();
        var cmd = ctx.Compose($"{Set} {(RedisKey)"k"}");
        holder.Store(ref cmd);
        holder.Take(out cmd);
        holder.Dispose();

        // growing would return the already-returned array to the pool a second time
        Assert.IsType<ObjectDisposedException>(Catch(ref cmd, AppendLarge));
        Assert.True(cmd.BufferReturned);
    }

    private static void AppendLarge(ref RespRequestBuilder cmd) => cmd.AppendFormatted((RedisValue)new string('z', 5000));
}
