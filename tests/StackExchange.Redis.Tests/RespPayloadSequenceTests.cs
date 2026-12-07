using System;
using System.Buffers;
using System.Text;
using StackExchange.Redis.Protocol;
using Xunit;

namespace StackExchange.Redis.Tests;

/// <summary>A reply that straddles buffer segments is copied once, and is the same payload as a contiguous one.</summary>
public class RespPayloadSequenceTests
{
    [Theory]
    [InlineData("$5\r\nhello\r\n", 1)]
    [InlineData("$5\r\nhello\r\n", 4)]
    [InlineData("*2\r\n$3\r\nfoo\r\n:42\r\n", 3)]
    [InlineData("", 1)]
    public void AMultiSegmentReplyIsTheSamePayloadAsAContiguousOne(string reply, int chunk)
    {
        var bytes = Encoding.ASCII.GetBytes(reply);
        var chunks = new ReadOnlyMemory<byte>[Math.Max(1, (bytes.Length + chunk - 1) / chunk)];
        for (int i = 0; i < chunks.Length; i++)
        {
            var start = Math.Min(i * chunk, bytes.Length);
            chunks[i] = new ReadOnlyMemory<byte>(bytes, start, Math.Min(chunk, bytes.Length - start));
        }
        var sequence = FragmentedSegment<byte>.Create(chunks);

        var fromSequence = RespPayload.Create(in sequence);
        var fromSpan = RespPayload.Create(bytes);
        try
        {
            Assert.Equal(bytes.Length, fromSequence.Span.Length);
            Assert.True(fromSequence.Span.SequenceEqual(fromSpan.Span));
        }
        finally
        {
            fromSequence.Release();
            fromSpan.Release();
        }
    }
}
