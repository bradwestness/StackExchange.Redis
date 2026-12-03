using System;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using StackExchange.Redis.Protocol;
using Xunit;

namespace StackExchange.Redis.Tests;

/// <summary>
/// The <c>NOSCRIPT</c> repair re-sends a script's arguments behind <c>EVAL</c>; these pin where it gets them.
/// </summary>
/// <remarks>
/// The arguments are borrowed: a caller may hand a pooled buffer back the moment the call returns, before
/// the reply has arrived. The repair used to capture the caller's spans for later, which copied the
/// <see cref="RedisValue"/>s but not the memory under them - so a <c>NOSCRIPT</c> re-sent whatever the pool
/// had put there in the meantime. It now re-reads the rendered <c>EVALSHA</c>, which owns its own copy.
/// </remarks>
public class RespScriptRetryArgumentsTests
{
    private const string Script = "return redis.call('GET', KEYS[1])";

    // sha1("return redis.call('GET', KEYS[1])")
    private const string Sha = "d3c21d0c2b9ca22f82737626a27bcaf5d288f99f";

    private const string NoScript = "-NOSCRIPT No matching script. Please use EVAL.\r\n";

    /// <summary>
    /// A fake that can hold back the reply to <c>EVALSHA</c> until told, so the caller can move on first; and
    /// that raises an error reply as <see cref="RedisServerException"/>, as the real executor does.
    /// </summary>
    private sealed class HoldingExecutor(bool hold, params string[] replies) : FakeExecutor(replies)
    {
        private readonly TaskCompletionSource<bool> _release = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public void Release() => _release.TrySetResult(true);

        public override async ValueTask<RespPayload> SendAsync(RespRequest request, CancellationToken cancellationToken = default)
        {
            if (hold && Text(request.Span).Contains("|EVALSHA")) await _release.Task.ConfigureAwait(false);
            var payload = Send(request);
            if (payload.Span[0] == (byte)'-')
            {
                var message = Text(payload.Span.Slice(1)).TrimEnd('|');
                payload.Release();
                throw new RedisServerException(RedisErrorKind.NoScript, CommandFlags.None, message);
            }
            return payload;
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ArgumentsReturnedToThePoolBeforeTheReplyAreNotWhatTheRetrySends(bool readOnly)
    {
        var executor = new HoldingExecutor(true, "+OK\r\n", NoScript, "$3\r\nabc\r\n");
        var ctx = new RespDatabaseContext(new RespContext().WithExecutor(executor));

        var buffer = Encoding.ASCII.GetBytes("payload");
        var pending = readOnly
            ? ctx.Scripts.EvaluateReadOnlyAsync(Script, [(RedisKey)"k"], [(RedisValue)buffer.AsMemory()])
            : ctx.Scripts.EvaluateAsync(Script, [(RedisKey)"k"], [(RedisValue)buffer.AsMemory()]);
        Assert.False(pending.IsCompleted, "the EVALSHA reply should still be held");

        // the call has returned, so the buffer is the caller's again: a pool would hand it to someone else
        "XXXXXXX"u8.CopyTo(buffer);
        executor.Release();

        using var result = await pending;
        Assert.Equal("abc", result.ReadScalar().ReadString());

        var eval = readOnly ? "$7|EVAL_RO" : "$4|EVAL";
        Assert.Equal($"*5|{eval}|$33|{Script}|$1|1|$1|k|$7|payload|", executor.Sent[executor.Sent.Count - 1]);
    }

    [Fact]
    public async Task ASynchronousNoScriptIsRepairedToo()
    {
        // the reply is already there when the send returns, so the repair runs before the call does
        var executor = new HoldingExecutor(false, "+OK\r\n", NoScript, "$3\r\nabc\r\n");
        var ctx = new RespDatabaseContext(new RespContext().WithExecutor(executor));

        using var result = await ctx.Scripts.EvaluateAsync(Script, [(RedisKey)"k"], [(RedisValue)"a", (RedisValue)"b"]);

        Assert.Equal("abc", result.ReadScalar().ReadString());
        Assert.Equal($"*6|$7|EVALSHA|$40|{Sha}|$1|1|$1|k|$1|a|$1|b|", executor.Sent[1]);
        Assert.Equal($"*6|$4|EVAL|$33|{Script}|$1|1|$1|k|$1|a|$1|b|", executor.Sent[executor.Sent.Count - 1]);
    }

    [Fact]
    public async Task TheRetryDoesNotApplyTheKeyPrefixTwice()
    {
        // the keys in the rendered EVALSHA already carry the prefix; the retry is built from those bytes
        var executor = new HoldingExecutor(true, "+OK\r\n", NoScript, "$3\r\nabc\r\n");
        var ctx = new RespDatabaseContext(new RespContext().WithExecutor(executor).AppendKeyPrefix("p:"));

        var pending = ctx.Scripts.EvaluateAsync(Script, [(RedisKey)"k", (RedisKey)"j"], [(RedisValue)"v"]);
        executor.Release();
        using var result = await pending;

        Assert.Equal($"*6|$7|EVALSHA|$40|{Sha}|$1|2|$3|p:k|$3|p:j|$1|v|", executor.Sent[1]);
        Assert.Equal($"*6|$4|EVAL|$33|{Script}|$1|2|$3|p:k|$3|p:j|$1|v|", executor.Sent[executor.Sent.Count - 1]);

        // and it routes the same way, because the slot is folded from the same key bytes
        Assert.Equal(executor.Slots[1], executor.Slots[executor.Slots.Count - 1]);
    }

    [Fact]
    public async Task ArgumentsThatLookLikeFramingSurviveTheRetry()
    {
        // the retry walks the rendered frame by its length prefixes, so payloads containing CRLF, '$' and
        // digits must come through untouched; as must an empty value and the absence of keys
        var executor = new HoldingExecutor(true, "+OK\r\n", NoScript, "$3\r\nabc\r\n");
        var ctx = new RespDatabaseContext(new RespContext().WithExecutor(executor));

        var pending = ctx.Scripts.EvaluateAsync(Script, default, [(RedisValue)"$3\r\nx\r\n", RedisValue.EmptyString, (RedisValue)"12"]);
        executor.Release();
        using var result = await pending;

        Assert.Equal($"*6|$4|EVAL|$33|{Script}|$1|0|$7|$3|x||$0||$2|12|", executor.Sent[executor.Sent.Count - 1]);
    }
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task TheRetryHonoursTheCommandMap(bool renameEvalSha)
    {
        // a renamed command is known to the server ONLY by its new name, so the EVAL behind the repair has
        // to go through the map like everything else; and renaming EVALSHA changes the frame's layout too
        var renames = new System.Collections.Generic.Dictionary<string, string?> { ["EVAL"] = "XEVAL" };
        if (renameEvalSha) renames["EVALSHA"] = "XSHA";
        var executor = new HoldingExecutor(true, "+OK\r\n", NoScript, "$3\r\nabc\r\n");
        var ctx = new RespDatabaseContext(new RespContext(CommandMap.Create(renames)).WithExecutor(executor));

        var pending = ctx.Scripts.EvaluateAsync(Script, [(RedisKey)"k"], [(RedisValue)"v"]);
        executor.Release();
        using var result = await pending;

        var evalSha = renameEvalSha ? "$4|XSHA" : "$7|EVALSHA";
        Assert.Equal($"*5|{evalSha}|$40|{Sha}|$1|1|$1|k|$1|v|", executor.Sent[1]);
        Assert.Equal($"*5|$5|XEVAL|$33|{Script}|$1|1|$1|k|$1|v|", executor.Sent[executor.Sent.Count - 1]);
    }
}
