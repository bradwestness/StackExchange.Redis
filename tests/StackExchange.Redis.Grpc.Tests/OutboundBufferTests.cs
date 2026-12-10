using Xunit;

namespace StackExchange.Redis.Grpc.Tests;

public class OutboundBufferTests
{
    [Fact]
    public async Task BytesSurviveAPumpThatDrainsBetweenGetAndAdvance()
    {
        // small blocks, so that the recycling is exercised constantly
        var buffer = new OutboundBuffer(blockSize: 64);
        const int Total = 2_000_000;
        var writer = Task.Run(() =>
        {
            var random = new Random(1);
            var written = 0;
            while (written < Total)
            {
                var count = Math.Min(random.Next(1, 200), Total - written);
                var span = buffer.GetMemory(count).Span;
                for (var i = 0; i < count; i++) span[i] = (byte)((written + i) % 251);
                buffer.Advance(count);
                written += count;
            }
        }, TestContext.Current.CancellationToken);

        var read = 0;
        while (read < Total)
        {
            if (!buffer.TryPeek(50, out var payload))
            {
                if (writer.IsFaulted) await writer;
                continue;
            }
            foreach (var b in payload.Span)
            {
                if (b != (byte)(read % 251)) Assert.Fail($"Corrupt at {read}");
                read++;
            }
            buffer.Consume(payload.Length);
        }
        await writer;
        Assert.False(buffer.TryPeek(50, out _));
    }

    [Fact]
    public void NothingIsVisibleUntilItIsCommitted()
    {
        var buffer = new OutboundBuffer();
        buffer.GetMemory(10).Span.Fill(1);
        Assert.False(buffer.TryPeek(100, out _));
        buffer.Advance(3);
        Assert.True(buffer.TryPeek(100, out var payload));
        Assert.Equal(3, payload.Length);
        Assert.Throws<ArgumentOutOfRangeException>(() => buffer.Advance(int.MaxValue));
    }

    [Fact]
    public void ClosingDropsEverything()
    {
        var buffer = new OutboundBuffer();
        buffer.GetMemory(10);
        buffer.Close();
        buffer.Advance(10); // a writer that raced the close
        Assert.False(buffer.TryPeek(100, out _));
        Assert.Throws<ObjectDisposedException>(() => buffer.GetMemory(1));
    }
}
