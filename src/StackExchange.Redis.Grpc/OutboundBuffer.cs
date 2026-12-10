using System.Buffers;

namespace StackExchange.Redis.Grpc;

/// <summary>
/// Staged outbound bytes: one logical writer appends while one pump sends, without either waiting for the other.
/// </summary>
/// <remarks>
/// <para>
/// <b>Not a <see cref="System.IO.Pipelines.Pipe"/>, because of who flushes.</b> The connection flushes outside its
/// write lock, so one sender's flush can land between another's <c>GetSpan</c> and <c>Advance</c>. A pipe treats a
/// flush as the writer's own act and may recycle the segment being written to. Here a flush touches no buffer at
/// all (it only wakes the pump), and blocks are append-only: the pump reads what was committed, the writer writes
/// strictly after it.
/// </para>
/// <para>
/// A block is recycled only once the pump has passed it <i>and</i> the writer has moved on to another, so nobody
/// can still be holding its memory.
/// </para>
/// </remarks>
internal sealed class OutboundBuffer(int blockSize = RespGrpc.MaxChunkBytes)
{
    private readonly object _sync = new();
    private Block? _head, _tail;
    private bool _closed;

    private sealed class Block(byte[] buffer)
    {
        public readonly byte[] Buffer = buffer;
        public int Committed, Sent;
        public Block? Next;
    }

    public Memory<byte> GetMemory(int sizeHint)
    {
        sizeHint = Math.Max(sizeHint, 1);
        lock (_sync)
        {
            ObjectDisposedException.ThrowIf(_closed, this);
            var tail = _tail;
            if (tail is null || tail.Buffer.Length - tail.Committed < sizeHint)
            {
                var block = new Block(ArrayPool<byte>.Shared.Rent(Math.Max(sizeHint, blockSize)));
                if (tail is null) _head = block;
                else tail.Next = block;
                _tail = tail = block;
            }
            return tail.Buffer.AsMemory(tail.Committed);
        }
    }

    public void Advance(int count)
    {
        lock (_sync)
        {
            if (_closed) return; // raced a close: the bytes are going nowhere
            var tail = _tail;
            if (tail is null || (uint)count > (uint)(tail.Buffer.Length - tail.Committed))
            {
                throw new ArgumentOutOfRangeException(nameof(count));
            }
            tail.Committed += count;
        }
    }

    /// <summary>The next committed bytes, if any; valid until <see cref="Consume"/>.</summary>
    public bool TryPeek(int maxBytes, out ReadOnlyMemory<byte> payload)
    {
        lock (_sync)
        {
            while (!_closed && _head is { } head)
            {
                var available = head.Committed - head.Sent;
                if (available != 0)
                {
                    payload = head.Buffer.AsMemory(head.Sent, Math.Min(available, maxBytes));
                    return true;
                }

                if (head.Next is null) break; // drained, but the writer may be part way through this block
                _head = head.Next;
                ArrayPool<byte>.Shared.Return(head.Buffer);
            }
        }
        payload = default;
        return false;
    }

    public void Consume(int count)
    {
        lock (_sync)
        {
            if (_head is { } head) head.Sent += count;
        }
    }

    /// <summary>Drop everything; blocks go to the GC, not the pool, as either side may still hold one.</summary>
    public void Close()
    {
        lock (_sync)
        {
            _closed = true;
            _head = _tail = null;
        }
    }
}
