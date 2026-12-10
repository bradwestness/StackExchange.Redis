using System.Buffers;
using System.Threading.Channels;
using Grpc.Core;
using RESPite.Transports;

namespace StackExchange.Redis.Grpc;

/// <summary>A <see cref="DuplexTransport"/> over one duplex gRPC call.</summary>
/// <remarks>
/// Batching falls out of the shape: whatever is staged while a message is being written becomes the next message,
/// so a busy connection sends few large chunks and an idle one sends each request at once.
/// </remarks>
internal sealed class GrpcDuplexTransport : DuplexTransport
{
    private readonly AsyncDuplexStreamingCall<RespChunk, RespChunk> _call;
    private readonly CancellationTokenSource _callLifetime;
    private readonly IDisposable _channelLease;
    private readonly OutboundBuffer _outbound = new();

    // an auto-reset wake-up for the pump: capacity one, so any number of flushes while it is busy are one wake.
    // Continuations are asynchronous, so a caller's flush never runs the pump on the caller's thread
    private readonly Channel<bool> _flushed = Channel.CreateBounded<bool>(
        new BoundedChannelOptions(1) { FullMode = BoundedChannelFullMode.DropWrite, SingleReader = true });

    private int _disposed, _started;

    public GrpcDuplexTransport(
        AsyncDuplexStreamingCall<RespChunk, RespChunk> call,
        CancellationTokenSource callLifetime,
        IDisposable channelLease,
        bool isEncrypted)
    {
        _call = call;
        _callLifetime = callLifetime;
        _channelLease = channelLease;
        IsEncrypted = isEncrypted;
        _ = Task.Run(WriteLoopAsync);
    }

    /// <inheritdoc/>
    public override bool IsEncrypted { get; }

    /// <inheritdoc/>
    public override Memory<byte> GetMemory(int sizeHint = 0) => _outbound.GetMemory(sizeHint);

    /// <inheritdoc/>
    public override void Advance(int count) => _outbound.Advance(count);

    /// <inheritdoc/>
    public override bool Flush()
    {
        if (Volatile.Read(ref _disposed) != 0) return false;
        _flushed.Writer.TryWrite(true);
        return true;
    }

    /// <inheritdoc/>
    public override void Start(TransportReceiver receiver)
    {
        ArgumentNullException.ThrowIfNull(receiver);
        if (Interlocked.Exchange(ref _started, 1) != 0) throw new InvalidOperationException("The transport has already been started.");
        _ = Task.Run(() => ReadLoopAsync(receiver));
    }

    private async Task WriteLoopAsync()
    {
        try
        {
            var reader = _flushed.Reader;
            while (await reader.WaitToReadAsync().ConfigureAwait(false))
            {
                // reset BEFORE looking: a flush that lands after this is another lap, never a lost wake-up
                reader.TryRead(out _);
                while (_outbound.TryPeek(RespGrpc.MaxChunkBytes, out var payload))
                {
                    await _call.RequestStream.WriteAsync(new RespChunk(new ReadOnlySequence<byte>(payload))).ConfigureAwait(false);
                    _outbound.Consume(payload.Length);
                }
            }
        }
        catch
        {
            // The read half reports the close, and knows why: a failed call fails both halves, and the status is
            // delivered there. Cancelling is for the case where only this half failed, so that it finds out.
            _outbound.Close();
            CancelCall();
        }
    }

    private async Task ReadLoopAsync(TransportReceiver receiver)
    {
        Exception? fault = null;
        try
        {
            var stream = _call.ResponseStream;
            var next = stream.MoveNext(CancellationToken.None);
            while (await next.ConfigureAwait(false))
            {
                var chunk = stream.Current;
                var keepGoing = true;
                foreach (var segment in chunk.Payload)
                {
                    keepGoing &= receiver.OnReceived(segment.Span);
                }
                chunk.Release();
                if (!keepGoing) break;

                // the burst ends when there is nothing already here to deliver
                next = stream.MoveNext(CancellationToken.None);
                if (!next.IsCompleted) receiver.OnBatchEnd();
            }
        }
        catch (Exception ex)
        {
            // our own disposal cancels the call, and that is not a fault
            if (Volatile.Read(ref _disposed) == 0) fault = ex;
        }
        finally
        {
            try
            {
                receiver.OnClosed(fault);
            }
            finally
            {
                await DisposeAsync().ConfigureAwait(false); // both halves go together
            }
        }
    }

    private void CancelCall()
    {
        try
        {
            _callLifetime.Cancel();
        }
        catch (ObjectDisposedException)
        {
            // already torn down
        }
    }

    /// <inheritdoc/>
    /// <remarks>Does not wait for the loops: this can be called from inside a receiver callback, i.e. by one of them.</remarks>
    public override ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) == 0)
        {
            _outbound.Close();
            _flushed.Writer.TryComplete();
            CancelCall();
            _call.Dispose();
            _callLifetime.Dispose();
            _channelLease.Dispose();
        }
        return default;
    }
}
