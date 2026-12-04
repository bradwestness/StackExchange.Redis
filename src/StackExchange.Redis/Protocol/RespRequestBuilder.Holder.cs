using System;
using System.Buffers;
using System.Diagnostics.CodeAnalysis;
using System.Runtime.CompilerServices;

namespace StackExchange.Redis.Protocol
{
    /// <content>The <see cref="Holder"/>, and the builder's side of storing into and taking from it.</content>
    public ref partial struct RespRequestBuilder
    {
        /// <summary>A builder taken from <paramref name="holder"/>; the holder fills in the rest of the state.</summary>
        private RespRequestBuilder(RespContext context, byte[] buffer, Holder holder)
        {
            _context = context;
            _buffer = buffer;
            _holder = holder;
        }

        /// <summary>
        /// Refuse to use a builder whose holder was disposed while it was taken: the holder returned the buffer to
        /// the pool, so this builder's view of it is stale, and must neither be written nor returned again.
        /// </summary>
        [MethodImpl(MethodImplOptions.NoInlining), DoesNotReturn]
        private static void ThrowHolderDisposed(scoped ref RespRequestBuilder @this)
        {
            @this = default; // the holder already returned the buffer; returning it here would be a second return
            throw new ObjectDisposedException(HolderName, "The holder this builder was taken from has been disposed.");
        }

        private const string HolderName = nameof(RespRequestBuilder) + "." + nameof(Holder);

        /// <summary>
        /// Holds a part-built <see cref="RespRequestBuilder"/> across an <c>await</c>, which the builder itself - a
        /// <c>ref struct</c> - cannot cross:
        /// <code>
        /// using var holder = new RespRequestBuilder.Holder();
        /// var cmd = ctx.Compose($"{Set} {key} {value}");
        /// holder.Store(ref cmd);            // cmd is now empty
        /// TimeSpan ttl = await GetTtlAsync();
        /// holder.Take(out cmd);
        /// cmd.AppendFormatted((RedisValue)"EX");
        /// cmd.AppendFormatted((long)ttl.TotalSeconds);
        /// await ctx.SendAsync&lt;bool&gt;(ref cmd);
        /// </code>
        /// </summary>
        /// <remarks>
        /// <para>
        /// <b>The holder owns the builder's buffer from the first <see cref="Store"/> until it is sent or disposed</b>,
        /// including while the builder is taken out. That is what makes <c>using</c> on the holder enough: the window
        /// between <see cref="Take"/> and the send is ordinary code that can throw - an append, a cancelled send - and
        /// the taken builder is a local that cannot itself be a <c>using</c> variable, because it is passed by
        /// <c>ref</c>. Disposing the holder returns the buffer to the pool whichever side of a <c>Take</c> it is on.
        /// A builder that grows while taken out tells its holder, so the holder always returns the current buffer
        /// and never one the growth already returned.
        /// </para>
        /// <para>
        /// <b>Store and take are moves.</b> <see cref="Store"/> resets the local to <c>default</c>, so a stored builder
        /// cannot also be appended to or sent from the stack; <see cref="Take"/> leaves the holder empty until the
        /// builder is stored back. Sending or disposing the taken builder also empties the holder, so one holder can
        /// carry a fresh builder on each pass of a loop.
        /// </para>
        /// <para>
        /// Misuse throws instead of sharing a buffer: taking from an empty holder, storing a builder that is already
        /// empty, storing a second builder while one taken from this holder is still out, or storing a builder taken
        /// from a different holder. A builder whose holder was disposed while it was out throws
        /// <see cref="ObjectDisposedException"/> when it is sent, or when it next needs to grow; dispose the holder
        /// last. Not thread-safe, like the builder it holds.
        /// </para>
        /// </remarks>
        public sealed class Holder : IDisposable
        {
            private byte[]? _buffer; // owned while held AND while lent out
            private bool _held, _disposed;

            // the stored builder's state, valid while _held
            private RespContext? _context;
            private int _offset, _args, _argIndex, _slot, _keyCount, _keyOffsetA, _keyOffsetB;
            private ulong _keyBitmap;
            private bool _hasCommand;
            private RedisCommand _command;

            /// <summary>Whether a builder is stored here, as opposed to being taken out, or there being none.</summary>
            internal bool IsStored => _held;

            /// <summary>Whether this holder owns a buffer: a builder is stored here, or one taken from here is still out.</summary>
            internal bool OwnsAny => _buffer is not null;

            /// <summary>Move a builder into the holder, leaving <paramref name="builder"/> empty.</summary>
            /// <param name="builder">The builder; <c>default</c> once stored.</param>
            /// <exception cref="InvalidOperationException">
            /// If <paramref name="builder"/> is empty; if a builder taken from this holder is still out and this is a
            /// different one; or if <paramref name="builder"/> was taken from a different holder.
            /// </exception>
            /// <exception cref="ObjectDisposedException">If the holder has been disposed.</exception>
            public void Store(ref RespRequestBuilder builder)
            {
                if (_disposed) ThrowDisposed();
                if (builder._buffer is null) throw new InvalidOperationException("There is nothing to store: this builder has already been stored, sent or disposed.");
                if (builder._holder is null)
                {
                    // a fresh builder; this holder must not still be lending one out, or that one would be orphaned
                    if (OwnsAny) throw new InvalidOperationException("This holder already owns a builder: store the one taken from it, or send or dispose that one first.");
                }
                else if (!ReferenceEquals(builder._holder, this))
                {
                    throw new InvalidOperationException("This builder was taken from a different holder.");
                }

                _buffer = builder._buffer;
                _context = builder._context;
                _offset = builder._offset;
                _args = builder._args;
                _argIndex = builder._argIndex;
                _slot = builder._slot;
                _keyBitmap = builder._keyBitmap;
                _keyCount = builder._keyCount;
                _keyOffsetA = builder._keyOffsetA;
                _keyOffsetB = builder._keyOffsetB;
                _hasCommand = builder._hasCommand;
                _command = builder._command;
                _held = true;
                builder = default; // a move: the holder owns the buffer now, and the local must not reach it
            }

            /// <summary>Move the stored builder out of the holder; the holder still owns its buffer until it is stored back, sent or disposed.</summary>
            /// <param name="builder">The builder.</param>
            /// <exception cref="InvalidOperationException">If no builder is stored.</exception>
            /// <exception cref="ObjectDisposedException">If the holder has been disposed.</exception>
            public void Take(out RespRequestBuilder builder)
            {
                if (_disposed) ThrowDisposed();
                if (!_held) throw new InvalidOperationException("There is no builder stored in this holder.");
                builder = new RespRequestBuilder(_context!, _buffer!, this)
                {
                    _offset = _offset,
                    _args = _args,
                    _argIndex = _argIndex,
                    _slot = _slot,
                    _keyBitmap = _keyBitmap,
                    _keyCount = _keyCount,
                    _keyOffsetA = _keyOffsetA,
                    _keyOffsetB = _keyOffsetB,
                    _hasCommand = _hasCommand,
                    _command = _command,
                };
                _held = false;
                _context = null; // don't keep the context alive through a holder that only lends now
            }

            /// <summary>Return the buffer to the pool, whether the builder is stored here or taken out.</summary>
            public void Dispose()
            {
                _disposed = true;
                _held = false;
                _context = null;
                var buffer = _buffer;
                _buffer = null;
                if (buffer is not null) ArrayPool<byte>.Shared.Return(buffer);
            }

            /// <summary>Whether <paramref name="buffer"/> is the one this holder owns; false once disposed.</summary>
            internal bool Owns(byte[] buffer) => ReferenceEquals(_buffer, buffer);

            /// <summary>A taken builder grew: the old buffer is back in the pool, and this is the one to own now.</summary>
            internal void Regrown(byte[] bigger) => _buffer = bigger;

            /// <summary>
            /// A taken builder is done with its buffer - sent, or disposed. Answers whether this holder still owned it,
            /// and so whether the caller may use or return it; false means the holder was disposed and already returned it.
            /// </summary>
            internal bool Release(byte[] buffer)
            {
                if (!ReferenceEquals(_buffer, buffer)) return false;
                _buffer = null;
                return true;
            }

            private static void ThrowDisposed() => throw new ObjectDisposedException(HolderName);
        }
    }
}
