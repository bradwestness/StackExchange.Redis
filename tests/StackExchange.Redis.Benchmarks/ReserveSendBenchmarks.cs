using System;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using BenchmarkDotNet.Attributes;
using StackExchange.Redis;
using StackExchange.Redis.Protocol;

namespace StackExchange.Redis.Benchmarks;

/// <summary>
/// EXPERIMENT: what a "reserve" (render once, send the same frame many times) saves over rendering per send.
/// </summary>
/// <remarks>
/// Requires a real server on localhost:6379 for the R* rows. F* rows use a fake executor that answers
/// synchronously, so they show the CPU difference with no I/O at all - the upper bound on any saving.
/// </remarks>
[MemoryDiagnoser]
public class ReserveSendBenchmarks
{
    private sealed class FakeExecutor : RespExecutorBase
    {
        private readonly byte[] _reply = Encoding.UTF8.GetBytes("$5\r\nhello\r\n");

        public override int Database => 0;

        internal override bool CopiesRequestOnSend => true;

        public override RespPayload Send(in RespRequest request) => RespPayload.Create(_reply);

        public override ValueTask<RespPayload> SendAsync(RespRequest request, CancellationToken cancellationToken = default)
        {
            request.Dispose();
            return new(RespPayload.Create(_reply));
        }
    }

    private const int Depth = 256;

    /// <summary>Size of the script argument, either side of the operation's 512-byte inline request buffer.</summary>
    [Params(16, 1024)]
    public int ArgSize { get; set; }

    private ConnectionMultiplexer _conn = null!;
    private RespContext _real = null!;
    private RespContext _fake = null!;
    private RespRequestFrame _realFrame, _fakeFrame;
    private string _sha = "";
    private RedisKey _key;
    private RedisValue _arg;
    private readonly ValueTask<RedisValue>[] _pending = new ValueTask<RedisValue>[Depth];

    [GlobalSetup]
    public void Setup()
    {
        _conn = ConnectionMultiplexer.Connect("127.0.0.1:6379");
        _real = _conn.GetDatabase().Context.Raw;
        _fake = new RespContext().WithExecutor(new FakeExecutor());
        _key = "ReserveSendBenchmarks:" + Guid.NewGuid();
        _arg = new string('a', ArgSize);
        var hash = (byte[])_conn.GetServer("127.0.0.1:6379").ScriptLoad("return ARGV[1]");
        _sha = BitConverter.ToString(hash).Replace("-", "").ToLowerInvariant();

        _realFrame = Render(_real);
        _fakeFrame = Render(_fake);

        // both paths must agree before anything is timed
        var a = _real.SendAsync<RedisValue>($"{RedisCommand.EVALSHA}{_sha}{1}{_key}{_arg}").AsTask().GetAwaiter().GetResult();
        var b = _real.SendReservedAsync<RedisValue>(in _realFrame).AsTask().GetAwaiter().GetResult();
        if (a != _arg || b != _arg) throw new InvalidOperationException("paths disagree");
    }

    private RespRequestFrame Render(RespContext context) => context.Render($"{RedisCommand.EVALSHA}{_sha}{1}{_key}{_arg}");

    [GlobalCleanup]
    public void Cleanup()
    {
        _realFrame.Dispose();
        _fakeFrame.Dispose();
        _conn.Dispose();
    }

    [Benchmark(Description = "F1 fake: render + send")]
    public RedisValue FakeRender() => _fake.SendAsync<RedisValue>($"{RedisCommand.EVALSHA}{_sha}{1}{_key}{_arg}").GetAwaiter().GetResult();

    [Benchmark(Description = "F2 fake: reserved send")]
    public RedisValue FakeReserved() => _fake.SendReservedAsync<RedisValue>(in _fakeFrame).GetAwaiter().GetResult();

    [Benchmark(Description = "R1 real, sequential: render + send")]
    public async Task<RedisValue> RealRender() => await _real.SendAsync<RedisValue>($"{RedisCommand.EVALSHA}{_sha}{1}{_key}{_arg}");

    [Benchmark(Description = "R2 real, sequential: reserved send")]
    public async Task<RedisValue> RealReserved() => await _real.SendReservedAsync<RedisValue>(in _realFrame);

    [Benchmark(Description = "R3 real, 256 in flight: render + send", OperationsPerInvoke = Depth)]
    public async Task<int> RealPipelinedRender()
    {
        for (int i = 0; i < Depth; i++) _pending[i] = _real.SendAsync<RedisValue>($"{RedisCommand.EVALSHA}{_sha}{1}{_key}{_arg}");
        int n = 0;
        for (int i = 0; i < Depth; i++) if (!(await _pending[i]).IsNull) n++;
        return n;
    }

    [Benchmark(Description = "R4 real, 256 in flight: reserved send", OperationsPerInvoke = Depth)]
    public async Task<int> RealPipelinedReserved()
    {
        for (int i = 0; i < Depth; i++) _pending[i] = _real.SendReservedAsync<RedisValue>(in _realFrame);
        int n = 0;
        for (int i = 0; i < Depth; i++) if (!(await _pending[i]).IsNull) n++;
        return n;
    }
}
