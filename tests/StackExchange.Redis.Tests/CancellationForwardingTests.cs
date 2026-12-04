using System;
using System.Threading;
using System.Threading.Tasks;
using StackExchange.Redis.Protocol;
using Xunit;

namespace StackExchange.Redis.Tests;

/// <summary>
/// Group methods whose work goes through a private <c>...Core</c> helper: the caller's token has to reach
/// the executor, rather than the core sending with <c>default</c> - which is invisible until a cancel is
/// ignored. Each test records the token the executor actually received.
/// </summary>
public class CancellationForwardingTests
{
    private sealed class TokenRecordingExecutor(string reply) : FakeExecutor(reply)
    {
        public CancellationToken LastToken { get; private set; }

        // a token that can cancel is refused up front by an executor that cannot, so claim we can
        public override bool CanCancel => true;

        public override ValueTask<RespPayload> SendAsync(RespRequest request, CancellationToken cancellationToken = default)
        {
            LastToken = cancellationToken;
            return base.SendAsync(request, cancellationToken);
        }
    }

    private static async Task AssertForwarded(string reply, Func<RespDatabaseContext, CancellationToken, Task> call)
    {
        var executor = new TokenRecordingExecutor(reply) { Features = new RedisFeatures(new Version(8, 0)) };
        var ctx = new RespDatabaseContext(new RespContext().WithExecutor(executor));
        using var cts = new CancellationTokenSource();

        await call(ctx, cts.Token);

        Assert.True(executor.HasSent);
        Assert.Equal(cts.Token, executor.LastToken);
    }

    [Fact]
    public Task GeoSearch() => AssertForwarded("*0\r\n", async (ctx, token) =>
    {
        using var results = await ctx.Geospatial.SearchAsync(
            "geo", GeoCenter.Position(0, 0), new GeoSearchCircle(10, GeoUnit.Kilometers), cancellationToken: token);
    });

    [Fact]
    public Task GeoSearchAndStore() => AssertForwarded(":0\r\n", async (ctx, token) =>
        await ctx.Geospatial.SearchAndStoreAsync(
            "dest", "geo", GeoCenter.Member("m"), new GeoSearchCircle(10, GeoUnit.Kilometers), cancellationToken: token));

    [Fact]
    public Task BitField() => AssertForwarded("*1\r\n:0\r\n", async (ctx, token) =>
    {
        using var results = await ctx.Bitmaps.FieldAsync(
            "bits", [BitFieldOperation.Get(BitFieldEncoding.Unsigned(8), 0)], cancellationToken: token);
    });

    [Fact]
    public Task Sort() => AssertForwarded("*0\r\n", async (ctx, token) =>
    {
        using var results = await ctx.Keys.SortAsync("list", cancellationToken: token);
    });

    [Fact]
    public Task SortAndStore() => AssertForwarded(":0\r\n", async (ctx, token) =>
        await ctx.Keys.SortAndStoreAsync("dest", "list", cancellationToken: token));

    [Fact]
    public Task ListPush() => AssertForwarded(":1\r\n", async (ctx, token) =>
        await ctx.Lists.RightPushAsync("list", "v", cancellationToken: token));

    [Fact]
    public Task ListPushMany() => AssertForwarded(":2\r\n", async (ctx, token) =>
        await ctx.Lists.LeftPushAsync("list", ["a", "b"], cancellationToken: token));

    [Fact]
    public Task ListPushNothing() => AssertForwarded(":0\r\n", async (ctx, token) =>
        await ctx.Lists.LeftPushAsync("list", ReadOnlySpan<RedisValue>.Empty, cancellationToken: token));

    [Fact]
    public Task ListMultiPop() => AssertForwarded("*-1\r\n", async (ctx, token) =>
        await ctx.Lists.RightPopAsync(["a", "b"], 1, cancellationToken: token));

    [Fact]
    public Task VectorSimilaritySearch() => AssertForwarded("*0\r\n", async (ctx, token) =>
    {
        using var results = await ctx.VectorSets.SimilaritySearchAsync(
            "vset", VectorSetSimilaritySearchRequest.ByMember("m"), cancellationToken: token);
    });
}
