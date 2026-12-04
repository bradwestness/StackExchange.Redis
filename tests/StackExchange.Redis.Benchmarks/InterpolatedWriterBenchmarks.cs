using System;
using System.Buffers;
using System.Collections.Generic;
using BenchmarkDotNet.Attributes;
using BenchmarkDotNet.Configs;

namespace StackExchange.Redis.Benchmarks;

// Formatting only - no server, no dispatch. The interpolated writer replaces the WRITE half, so this
// compares rendering the same command three ways:
//
//   Message      - the mainstream typed path: Message.Create + WriteTo(MessageWriter). What db.StringSet does.
//   Adhoc        - the ad-hoc string path: ExecuteMessage over object[], via TestHarness. What
//                  IDatabase.Execute(string, ...) does, and what the new string overload competes with.
//   Interpolated - the new path.
//
// All three write into the same pre-allocated IBufferWriter, so the buffer itself is not being measured;
// what differs is the boxing, the intermediate argument arrays, and whether anything is re-materialised.
[Config(typeof(CustomConfig))]
[MemoryDiagnoser]
[GroupBenchmarksBy(BenchmarkLogicalGroupRule.ByCategory)]
[CategoriesColumn]
public class InterpolatedWriterBenchmarks
{
    private readonly RedisKey _key = "user:1";
    private readonly RedisValue _value = "marc";
    private readonly Reusable _target = new();
    private RespContext _ctx = null!;
    private object[] _adhocArgs = null!;
    private RedisValue[] _multiValues = null!;

    [GlobalSetup]
    public void Setup()
    {
        _ctx = new RespContext();
        _adhocArgs = new object[] { "user:1", "marc" };
        _multiValues = new RedisValue[] { "marc", "EX", 300 };
    }

    // ---- SET key value -----------------------------------------------------------------------------

    [BenchmarkCategory("KeyValue"), Benchmark(Baseline = true)]
    public int KeyValue_Interpolated()
    {
        using var frame = _ctx.Render(RedisCommand.SET, $"{_key} {_value}");
        _target.Reset();
        _target.Write(frame.Span);
        return _target.Written;
    }

    // ---- SET key value EX 300 (four arguments) -----------------------------------------------------

    [BenchmarkCategory("Expiry"), Benchmark(Baseline = true)]
    public int Expiry_Interpolated()
    {
        using var frame = _ctx.Render(RedisCommand.SET, $"{_key} {_value} {(RedisValue)"EX"} {(RedisValue)300}");
        _target.Reset();
        _target.Write(frame.Span);
        return _target.Written;
    }

    // ---- does the no-op AppendLiteral actually vanish? ---------------------------------------------
    // Separators are literal segments, discarded by an empty AppendLiteral. If the JIT eliminates the
    // call, these two are the same work; any gap is what the readable form costs.

    [BenchmarkCategory("Separators"), Benchmark(Baseline = true)]
    public int Separators_None()
    {
        using var frame = _ctx.Render(RedisCommand.SET, $"{_key}{_value}{(RedisValue)"EX"}{(RedisValue)300}");
        return frame.ArgCount;
    }

    [BenchmarkCategory("Separators"), Benchmark]
    public int Separators_Spaced()
    {
        using var frame = _ctx.Render(RedisCommand.SET, $"{_key} {_value} {(RedisValue)"EX"} {(RedisValue)300}");
        return frame.ArgCount;
    }

    // ---- integer holes: the exact int/long overloads, versus the RedisValue route they replaced ---------
    // EXPIRE key {seconds}: one key and one integer. Small values take WriteRaw's fast path (to 999); the
    // large one is the general path, which formats twice (once to measure, once in place).

    private readonly int _small = 300;
    private readonly long _large = 1_700_000_000_123;

    [BenchmarkCategory("IntSmall"), Benchmark(Baseline = true)]
    public int IntSmall_ViaRedisValue()
    {
        using var frame = _ctx.Render(RedisCommand.EXPIRE, $"{_key}{(RedisValue)_small}");
        return frame.ArgCount;
    }

    [BenchmarkCategory("IntSmall"), Benchmark]
    public int IntSmall_Direct()
    {
        using var frame = _ctx.Render(RedisCommand.EXPIRE, $"{_key}{_small}");
        return frame.ArgCount;
    }

    [BenchmarkCategory("LongLarge"), Benchmark(Baseline = true)]
    public int LongLarge_ViaRedisValue()
    {
        using var frame = _ctx.Render(RedisCommand.EXPIRE, $"{_key}{(RedisValue)_large}");
        return frame.ArgCount;
    }

    [BenchmarkCategory("LongLarge"), Benchmark]
    public int LongLarge_Direct()
    {
        using var frame = _ctx.Render(RedisCommand.EXPIRE, $"{_key}{_large}");
        return frame.ArgCount;
    }

    /// <summary>A trivial reusable buffer writer, so buffer management is not part of the measurement.</summary>
    private sealed class Reusable : IBufferWriter<byte>
    {
        private readonly byte[] _buffer = new byte[4096];

        public int Written { get; private set; }

        public void Reset() => Written = 0;

        public void Advance(int count) => Written += count;

        public Memory<byte> GetMemory(int sizeHint = 0) => new(_buffer, Written, _buffer.Length - Written);

        public Span<byte> GetSpan(int sizeHint = 0) => new(_buffer, Written, _buffer.Length - Written);

        public void Write(ReadOnlySpan<byte> value)
        {
            value.CopyTo(new Span<byte>(_buffer, Written, _buffer.Length - Written));
            Written += value.Length;
        }
    }
}
