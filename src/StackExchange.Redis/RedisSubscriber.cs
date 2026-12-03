using System;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Diagnostics.CodeAnalysis;
using System.Net;
using System.Threading;
using System.Threading.Tasks;
using static StackExchange.Redis.ConnectionMultiplexer;

namespace StackExchange.Redis
{
    public partial class ConnectionMultiplexer
    {
        private RedisSubscriber? _defaultSubscriber;
        internal RedisSubscriber DefaultSubscriber => _defaultSubscriber ??= new RedisSubscriber(this, null);

        private readonly ConcurrentDictionary<RedisChannel, Subscription> subscriptions = new();

        // retired subscriptions the server may still hold (an unsubscribe was declined, timed out, never written, or
        // deferred), until an unsubscribe is confirmed or the connection drops; see ProcessRetiringSubscriptions
        private readonly ConcurrentDictionary<Subscription, RedisChannel> _retiringSubscriptions = new();
        private int _subscribeRetryOwed; // a subscribe attempt failed since the last RetryFailedSubscriptions
        private int _subscribeRetryErrorReported; // an exception in the retry sweep has been reported since it last ran clean

        /// <summary>
        /// Record that a subscribe attempt failed, so that the next heartbeat retries it, when the failure is one that can
        /// pass; see <see cref="RetryFailedSubscriptions"/>.
        /// </summary>
        internal void OnSubscribeAttemptFailed(Exception? fault)
        {
            if (IsTransientSubscribeFault(fault)) MarkSubscribeRetryOwed();
        }

        // a subscription still wants a server: look again at the next heartbeat
        internal void MarkSubscribeRetryOwed() => Volatile.Write(ref _subscribeRetryOwed, 1);

        /// <summary>
        /// Whether a failed subscribe is worth retrying: it timed out or was never written, its connection failed, or the
        /// server refused it because of its own state at the time (<c>BUSY</c>, <c>LOADING</c>, <c>TRYAGAIN</c> and so on).
        /// Anything else (<c>NOPERM</c>, say) would fail the same way every time.
        /// </summary>
        internal static bool IsTransientSubscribeFault(Exception? fault)
        {
            while (fault is AggregateException { InnerExceptions.Count: 1 } aggregate) fault = aggregate.InnerExceptions[0];
            return fault switch
            {
                null or OperationCanceledException => true, // cancelled: never ran
                RedisTimeoutException or TimeoutException or RedisConnectionException => true,
                RedisServerException => new Availability.FaultContext(fault).NotApplied,
                _ => false,
            };
        }

        /// <summary>
        /// Retry, from the heartbeat, the subscriptions a failed subscribe left without a server (#3371).
        /// </summary>
        /// <remarks>
        /// A failed subscribe keeps its handler registered: the server may have applied it with only the reply lost, and
        /// the registration is what restores the subscription when the subscription connection is replaced. Until then,
        /// though, nothing retried it while that connection stayed up, so a subscribe declined with <c>BUSY</c> (say) left
        /// the caller deaf indefinitely. This runs only after a failure, retries at most once per heartbeat, and only where
        /// the subscription connection is up; one that is down restores its subscriptions when it reconnects. Only failures
        /// that can pass are retried (see <see cref="IsTransientSubscribeFault"/>); a retry that fails that way records
        /// another, so retries continue for as long as the server declines.
        /// </remarks>
        internal void RetryFailedSubscriptions()
        {
            if (_isDisposed || Interlocked.Exchange(ref _subscribeRetryOwed, 0) == 0) return;

            var subscriber = DefaultSubscriber;
            bool clean = true;
            foreach (var pair in subscriptions)
            {
                try
                {
                    pair.Value.RetryFailedSubscribe(subscriber, pair.Key);
                }
                catch (Exception ex)
                {
                    clean = false;
                    OnSubscribeAttemptFailed(ex);

                    // report a fault that keeps recurring once, not on every heartbeat
                    if (!_isDisposed && Interlocked.Exchange(ref _subscribeRetryErrorReported, 1) == 0) OnInternalError(ex);
                }
            }

            if (clean) Volatile.Write(ref _subscribeRetryErrorReported, 0);
        }

        internal ConcurrentDictionary<RedisChannel, Subscription> GetSubscriptions() => subscriptions;
        ConcurrentDictionary<RedisChannel, Subscription> IInternalConnectionMultiplexer.GetSubscriptions() => GetSubscriptions();

        internal int GetSubscriptionsCount() => subscriptions.Count;
        int IInternalConnectionMultiplexer.GetSubscriptionsCount() => GetSubscriptionsCount();

        internal Subscription GetOrAddSubscription(in RedisChannel channel, CommandFlags flags)
        {
            lock (subscriptions)
            {
                if (!subscriptions.TryGetValue(channel, out var sub))
                {
                    sub = channel.IsMultiNode ? new MultiNodeSubscription(flags) : new SingleNodeSubscription(flags);
                    subscriptions.TryAdd(channel, sub);
                }
                return sub;
            }
        }

        /// <summary>
        /// Adds a handler and/or queue to the channel's subscription, creating one if there is none; never to one that
        /// is being retired by a concurrent unsubscribe, see <see cref="Subscription.RegistrationLock"/>.
        /// </summary>
        internal Subscription AddToSubscription(in RedisChannel channel, CommandFlags flags, Action<RedisChannel, RedisValue>? handler, ChannelMessageQueue? queue)
        {
            while (true)
            {
                var sub = GetOrAddSubscription(channel, flags);
                if (sub.TryAdd(handler, queue)) return sub;

                // it was retired (and so removed) concurrently; looking it up again yields a fresh one
            }
        }

        internal bool TryGetSubscription(in RedisChannel channel, [NotNullWhen(true)] out Subscription? sub) => subscriptions.TryGetValue(channel, out sub);
        internal bool TryRemoveSubscription(in RedisChannel channel, [NotNullWhen(true)] out Subscription? sub)
        {
            lock (subscriptions)
            {
                return subscriptions.TryRemove(channel, out sub);
            }
        }

        /// <summary>
        /// Gets the subscriber counts for a channel.
        /// </summary>
        /// <returns><see langword="true"/> if there's a subscription registered at all.</returns>
        internal bool GetSubscriberCounts(in RedisChannel channel, out int handlers, out int queues)
        {
            if (subscriptions.TryGetValue(channel, out var sub))
            {
                sub.GetSubscriberCounts(out handlers, out queues);
                return true;
            }
            handlers = queues = 0;
            return false;
        }

        /// <summary>Whether the core holds any of this client's subscriptions on an endpoint.</summary>
        /// <param name="endpoint">The endpoint.</param>
        /// <remarks>
        /// <b>What the subscriber's <c>Ping</c> needs to know, and the reason it is a different question
        /// from "does the core have a subscription socket".</b> A server that will not answer <c>PING</c>
        /// in subscriber mode is pinged by unsubscribing from something nobody subscribed to - which is a
        /// round trip only where a subscription already exists, because an unsubscribe against a
        /// connection holding none has nothing to confirm. So the ping has to go on the connection that
        /// holds THIS CLIENT's subscriptions, and <c>Subscription</c> is the only thing that knows where
        /// those are. See design notes D2.5.
        /// </remarks>
        internal bool HoldsSubscriptionsOn(EndPoint endpoint)
        {
            foreach (var pair in subscriptions)
            {
                if (pair.Value.IsHeldOn(endpoint)) return true;
            }

            return false;
        }

        /// <summary>Whether the core owns any subscription at all, placed or not.</summary>
        /// <remarks><inheritdoc cref="Subscription.IsSubscribed" path="/remarks"/></remarks>
        internal bool AnySubscribed()
        {
            foreach (var pair in subscriptions)
            {
                if (pair.Value.IsSubscribed) return true;
            }

            return false;
        }

        /// <summary>Forget every subscription recorded against an endpoint, because its socket is new.</summary>
        /// <param name="endpoint">The endpoint whose subscription connection has just been established.</param>
        /// <remarks>
        /// <b>A fresh socket carries no subscriptions, so a record naming it is stale by definition</b> -
        /// and nothing else notices, which is the gap this closes. Liveness for this core is
        /// "is there a connected subscription socket for that endpoint", which a REPLACEMENT socket
        /// satisfies while carrying nothing; the re-ensure that should follow a reconnect then reads
        /// "already subscribed" and does nothing. The v3 core got this for free, because its liveness was
        /// the bridge connection's own state and a disconnect cleared the records on the way through.
        /// </remarks>
        internal void ForgetSubscriptionsOn(EndPoint endpoint)
        {
            foreach (var pair in subscriptions)
            {
                // NOT one that is landing right now. A subscribe in flight is very often the reason this
                // socket is being established at all, and its record is not stale - it is about to be
                // confirmed. Forgetting it anyway lets the re-ensure below treat the channel as unplaced
                // and place it somewhere else, which for a key-routed channel means the slot's owner
                // rather than the server the caller explicitly asked for.
                // `ClusterShardedTests.SubscribeToWrongServerAsync(sharded: false)` catches exactly that,
                // intermittently, as the subscription arriving at the right node instead of the chosen one.
                if (pair.Value.HasSendInFlight) continue;

                if (pair.Value.NamesEndpoint(endpoint)
                    && TryResolveServerEndPoint(endpoint) is { } server)
                {
                    pair.Value.TryRemoveEndpoint(server);
                }
            }
        }

        /// <summary>
        /// Gets which server, if any, there's a registered subscription to for this channel.
        /// </summary>
        /// <remarks>
        /// This may be null if there is a subscription, but we don't have a connected server at the moment.
        /// This behavior is fine but IsConnected checks, but is a subtle difference in <see cref="ISubscriber.SubscribedEndpoint(RedisChannel)"/>.
        /// </remarks>
        internal ServerEndPoint? GetSubscribedServer(in RedisChannel channel)
        {
            if (!channel.IsNullOrEmpty && subscriptions.TryGetValue(channel, out Subscription? sub))
            {
                return sub.GetAnyCurrentServer();
            }
            return null;
        }

        /// <summary>
        /// Gets which server to send a publish for this channel to: the server the channel is subscribed on, unless that
        /// server does not satisfy the caller's primary/replica demand, in which case <see langword="null"/>, so that
        /// normal server selection applies.
        /// </summary>
        /// <remarks>
        /// A subscription stays where it was made, even after a role change (a subscription works on a replica too), so the
        /// server it is on can be a replica by the time of a publish that demands a primary, or vice versa; sending the
        /// publish there regardless would fail it, even though a suitable server is known (main #3357, #3380).
        /// </remarks>
        internal ServerEndPoint? GetPublishServer(in RedisChannel channel, CommandFlags flags)
        {
            var server = GetSubscribedServer(channel);
            if (server is not null)
            {
                switch (CommandFlagsInternal.GetPrimaryReplicaFlags(flags))
                {
                    case CommandFlags.DemandMaster when server.IsReplica:
                    case CommandFlags.DemandReplica when !server.IsReplica:
                        return null;
                }
            }
            return server;
        }

        /// <summary>
        /// Whether any subscription names this endpoint, whether or not it is connected there.
        /// </summary>
        /// <remarks>
        /// <b>The registry is asked, not a connection.</b> v3 asked the bridge, whose subscription counter
        /// only knew about subscriptions that bridge itself carried - so while a second core carried them
        /// it stayed at zero, and a server whose only work was a subscription looked idle and was retired
        /// out from under the deliveries it was still receiving. The registry entry is true whoever
        /// carries the subscription.
        /// </remarks>
        internal bool AnySubscriptionNames(EndPoint endpoint)
        {
            foreach (var pair in subscriptions)
            {
                if (pair.Value.NamesEndpoint(endpoint)) return true;
            }
            return false;
        }

        /// <summary>
        /// Handler that executes whenever a message comes in, this doles out messages to any registered handlers.
        /// </summary>
        internal void OnMessage(in RedisChannel subscription, in RedisChannel channel, in RedisValue payload)
        {
            ICompletable? completable = null;
            ChannelMessageQueue? queues = null;
            if (subscriptions.TryGetValue(subscription, out Subscription? sub))
            {
                completable = sub.ForInvoke(channel, payload, out queues);
            }
            else
            {
                Logger?.LogDebugDeliveryUnmatched(channel.ToString(), subscription.ToString());
            }

            if (queues != null)
            {
                ChannelMessageQueue.WriteAll(ref queues, channel, payload);
            }
            if (completable != null && !completable.TryComplete(false))
            {
                CompleteAsWorker(completable);
            }
        }

        internal void TrackRetiringSubscription(Subscription sub, in RedisChannel channel)
            => _retiringSubscriptions.TryAdd(sub, channel);

        internal void UntrackRetiringSubscription(Subscription sub)
            => _retiringSubscriptions.TryRemove(sub, out _);

        internal int GetRetiringSubscriptionsCount() => _retiringSubscriptions.Count;

        /// <summary>
        /// Re-issue the unsubscribes of retired subscriptions the server may still hold - because it declined one
        /// (<c>BUSY</c>, <c>LOADING</c>, <c>MASTERDOWN</c>), one timed out or was never written, or a subscribe was
        /// still in flight - from the heartbeat and the restore paths, so that retries live as long as the multiplexer.
        /// Without this, the server stays subscribed, pushing messages nothing receives, until the connection is
        /// replaced.
        /// </summary>
        internal void ProcessRetiringSubscriptions()
        {
            if (_isDisposed || _retiringSubscriptions.IsEmpty) return;

            foreach (var pair in _retiringSubscriptions)
            {
                var sub = pair.Key;
                try
                {
                    sub.RemoveDisconnectedEndpoints();
                    if (!sub.IsConnectedAny())
                    {
                        // nothing left to unsubscribe: a dropped connection took the registration with it
                        _retiringSubscriptions.TryRemove(sub, out _);
                        continue;
                    }

                    // only once a failure, timeout or deferral has been observed; not while a slow server's reply is
                    // merely still on its way
                    if (!sub.TryTakeUnsubscribeRetryNeeded()) continue;

                    if (!sub.UnsubscribeRetiring(this, pair.Value))
                    {
                        _retiringSubscriptions.TryRemove(sub, out _);
                    }
                }
                catch (Exception ex)
                {
                    if (!_isDisposed) OnInternalError(ex);
                }
            }
        }

        /// <summary>
        /// Unsubscribe <paramref name="retired"/> from <paramref name="server"/>, unless a newer subscription to the same
        /// channel owns that server, or may yet claim it.
        /// </summary>
        /// <remarks>
        /// Issued while holding <c>lock (subscriptions)</c>, so that a fresh <see cref="GetOrAddSubscription"/> for the
        /// channel writes its <c>SUBSCRIBE</c> after this <c>UNSUBSCRIBE</c>, not before it. A restore that moves an existing
        /// subscription onto the server without that lock is corrected when the reply arrives (see
        /// <c>Subscription.SendAsync</c>).
        /// </remarks>
        internal void TryUnsubscribeRetiringServer(Subscription retired, in RedisChannel channel, ServerEndPoint server)
        {
            if (_isDisposed || !retired.IsLiveOn(server)) return;

            lock (subscriptions)
            {
                if (subscriptions.TryGetValue(channel, out var active) && !active.IsRetired)
                {
                    if (active.IsConnectedTo(server.EndPoint))
                    {
                        // a newer subscription holds the channel on this server; client and server agree
                        retired.TryRemoveEndpoint(server);
                        return;
                    }

                    if (!active.DoesNotWantServer(server))
                    {
                        // the newer one is still connecting, and may land here: look again at the next heartbeat
                        retired.MarkUnsubscribeRetryNeeded();
                        TrackRetiringSubscription(retired, channel);
                        return;
                    }
                }

                try
                {
                    // fire-and-forget for the caller (we may be on a reader, which must not block), observed all the
                    // same, so that a declined one comes back here through OnUnsubscribeIncomplete
                    _ = retired.SendAsync(DefaultSubscriber, channel, SubscriptionAction.Unsubscribe, CommandFlags.FireAndForget, server);
                }
                catch (Exception ex)
                {
                    if (_isDisposed) return;

                    retired.MarkUnsubscribeRetryNeeded();
                    TrackRetiringSubscription(retired, channel);
                    OnInternalError(ex);
                }
            }
        }

        /// <summary>
        /// Updates all subscriptions re-evaluating their state.
        /// This clears the current server if it's not connected, prepping them to reconnect.
        /// </summary>
        internal void UpdateSubscriptions()
        {
            foreach (var pair in subscriptions)
            {
                pair.Value.RemoveDisconnectedEndpoints();
            }

            foreach (var pair in _retiringSubscriptions)
            {
                var sub = pair.Key;
                sub.RemoveDisconnectedEndpoints();
                if (!sub.IsConnectedAny()) _retiringSubscriptions.TryRemove(sub, out _);
            }
        }

        /// <summary>
        /// Ensures all subscriptions are connected to a server, if possible.
        /// </summary>
        /// <returns>The count of subscriptions attempting to reconnect (same as the count currently not connected).</returns>
        internal long EnsureSubscriptions(CommandFlags flags = CommandFlags.None)
        {
            // TODO: Subscribe with variadic commands to reduce round trips
            long count = 0;
            var subscriber = DefaultSubscriber;
            foreach (var pair in subscriptions)
            {
                if (pair.Value.IsRetired) continue;
                try
                {
                    count += pair.Value.EnsureSubscribedToServer(subscriber, pair.Key, flags, true);
                }
                catch (Exception ex)
                {
                    OnInternalError(ex);
                }
            }

            ProcessRetiringSubscriptions();
            return count;
        }

        internal enum SubscriptionAction
        {
            Subscribe,
            Unsubscribe,
        }
    }

    /// <summary>
    /// A <see cref="RedisBase"/> wrapper for subscription actions.
    /// </summary>
    /// <remarks>
    /// By having most functionality here and state on <see cref="Subscription"/>, we can
    /// use the baseline execution methods to take the normal message paths.
    /// </remarks>
    internal sealed class RedisSubscriber : RedisBase, ISubscriber
    {
        /// <inheritdoc/>
        /// <remarks>
        /// Straight through to <see cref="RedisBase.GetContext"/>, which for a subscriber is still the
        /// throw: nothing about pub/sub composes through the context surface yet.
        /// </remarks>
        RespContext IRespTarget.Context => GetContext();

        internal RedisSubscriber(ConnectionMultiplexer multiplexer, object? asyncState) : base(multiplexer, asyncState)
        {
        }

        public EndPoint? IdentifyEndpoint(RedisChannel channel, CommandFlags flags = CommandFlags.None)
            => SyncWait.Wait(new ValueTask<EndPoint?>(IdentifyConnectionAsync(channel, flags)), multiplexer, null);

        public Task<EndPoint?> IdentifyEndpointAsync(RedisChannel channel, CommandFlags flags = CommandFlags.None)
            => IdentifyConnectionAsync(channel, flags);

        /// <summary>
        /// Ask a server about a channel and answer which server that was.
        /// </summary>
        /// <param name="channel">The channel to ask about.</param>
        /// <param name="flags">The caller's flags.</param>
        /// <remarks>
        /// <para>
        /// <b>The answer is the server that was ASKED, which is the same thing the v3 path reported by a
        /// longer route.</b> Its <c>ResultProcessor.ConnectionIdentity</c> ignored the payload entirely
        /// and read the endpoint off the connection the reply arrived on - and that connection was
        /// whichever one routing chose. Here the choice is made before the send, so it is already known;
        /// the round trip is what makes it an observation rather than a guess, and it still happens.
        /// </para>
        /// <para>
        /// <b>Safe to answer from the pre-chosen server because <c>PUBSUB NUMSUB</c> cannot be
        /// redirected</b>, being keyless and node-local - which is exactly what made the SUBSCRIBE case
        /// hard and this one easy. A sharded channel does not change that: the v3 path asked
        /// <c>NUMSUB</c> regardless of the channel's kind, so this does too.
        /// </para>
        /// </remarks>
        private Task<EndPoint?> IdentifyConnectionAsync(in RedisChannel channel, CommandFlags flags)
        {
            // routed as the v3 PUBSUB NUMSUB was: a slot only for a KEY-ROUTED channel - a plain channel is
            // not slot-bound, so it goes to any node, which is what ClusterTests.ClusterPubSub expects to see vary
            var strategy = multiplexer.ServerSelectionStrategy;
            var slot = channel.IsKeyRouted && strategy.ServerType is ServerType.Cluster or ServerType.Twemproxy
                ? strategy.HashSlot(channel)
                : ServerSelectionStrategy.NoSlot;
            if (strategy.Select(slot, RedisCommand.PUBSUB, flags, allowDisconnected: false) is not { } server)
            {
                return Task.FromException<EndPoint?>(ExceptionFactory.NoConnectionAvailable(
                    multiplexer, null, null, multiplexer.GetServerSnapshot(), command: RedisCommand.PUBSUB));
            }

            var endpoint = server.EndPoint;
            var context = new RespPubSub((RespContext)multiplexer.Connections.ServerContext(endpoint));
            return Answer(context.SubscriberCountAsync(channel, flags), endpoint);

            static async Task<EndPoint?> Answer(ValueTask<long> pending, EndPoint endpoint)
            {
                _ = await pending.ConfigureAwait(false);
                return endpoint;
            }
        }

        /// <summary>
        /// This is *could* we be connected, as in "what's the theoretical endpoint for this channel?",
        /// rather than if we're actually connected and actually listening on that channel.
        /// </summary>
        public bool IsConnected(RedisChannel channel = default)
        {
            var server = multiplexer.GetSubscribedServer(channel) ?? multiplexer.SelectServer(RedisCommand.SUBSCRIBE, CommandFlags.DemandMaster, channel);
            return server?.IsConnected == true && server.IsSubscriberConnected;
        }

        public override TimeSpan Ping(CommandFlags flags = CommandFlags.None)
            => SyncWait.Wait(new ValueTask<TimeSpan>(PingConnectionAsync(flags)), multiplexer, null);

        public override Task<TimeSpan> PingAsync(CommandFlags flags = CommandFlags.None)
            => PingConnectionAsync(flags);

        /// <summary>
        /// Time a round trip on the connection deliveries arrive on.
        /// </summary>
        /// <param name="flags">The caller's flags.</param>
        /// <remarks>
        /// <para>
        /// <b>This has to travel on the SUBSCRIBER connection, and that is the whole point of it.</b>
        /// Callers ping the subscriber to flush it - "has my <c>SUBSCRIBE</c> been processed yet?" - so a
        /// ping on any other socket answers a question nobody asked, and a publish issued afterwards can
        /// still overtake the subscribe at the server. <c>PubSubTests.TestBasicPubSubFireAndForget</c> is
        /// that sequence exactly, and a five-second wait cannot recover a message that was never going to
        /// arrive.
        /// </para>
        /// <para>
        /// <b>And only when the core holds subscriptions there</b>, not merely when it has a subscription
        /// socket: the fallback probe for a server that will not answer <c>PING</c> in subscriber mode is
        /// an unsubscribe from something nobody subscribed to, which has nothing to confirm on a
        /// connection holding none. See <c>ConnectionMultiplexer.HoldsSubscriptionsOn</c>.
        /// </para>
        /// </remarks>
        private Task<TimeSpan> PingConnectionAsync(CommandFlags flags)
        {
            // PING where the server answers it on a subscriber connection, else the unsubscribe-from-nothing
            // probe - the choice v3's CreatePingMessage made, and routed as that message was: no key, so no slot
            var command = PingOnSubscriber(flags) ? RedisCommand.PING : RedisCommand.UNSUBSCRIBE;
            if (multiplexer.ServerSelectionStrategy.Select(ServerSelectionStrategy.NoSlot, command, flags, allowDisconnected: false) is not { } server)
            {
                return Task.FromException<TimeSpan>(ExceptionFactory.NoConnectionAvailable(
                    multiplexer, null, null, multiplexer.GetServerSnapshot(), command: command));
            }
            if (!multiplexer.HoldsSubscriptionsOn(server.EndPoint))
            {
                // No subscriptions here, so no subscriber connection to flush - and while there were two
                // cores, handing back null sent the ping down the v3 path, which built a bridge (and dialled
                // it) just to answer. The round trip that remains meaningful is the one on the ordinary
                // connection to that server.
                var direct = new RespContext(multiplexer.CommandMap, database: -1)
                    .WithExecutor(multiplexer.Connections.ServerExecutor(server.EndPoint));
                return Measured(new RespDatabaseContext(direct).PingMeasureAsync(flags));
            }

            var context = multiplexer.Connections.SubscriptionContext(server.EndPoint);
            if (command == RedisCommand.PING)
            {
                return Measured(new RespDatabaseContext(context).PingMeasureAsync(flags));
            }

            // the timestamp is taken BEFORE the send, not before the await: a ValueTask handed to a timing
            // helper has already done its writing by the time the helper runs
            var started = Stopwatch.GetTimestamp();
            return Timed(
                new RespPubSub(context).UnsubscribeAsync(RedisChannel.Literal(multiplexer.UniqueId), flags), started);

            static async Task<TimeSpan> Measured(ValueTask<TimeSpan> pending) => await pending.ConfigureAwait(false);

            static async Task<TimeSpan> Timed(ValueTask<long> pending, long started)
            {
                _ = await pending.ConfigureAwait(false);
                return TimeSpan.FromTicks(
                    (long)((TimeSpan.TicksPerSecond / (double)Stopwatch.Frequency)
                        * (Stopwatch.GetTimestamp() - started)));
            }
        }

        /// <summary>Whether a <c>PING</c> is answered on a subscriber connection here; when not, the probe unsubscribes from nothing.</summary>
        private bool PingOnSubscriber(CommandFlags flags)
        {
            if (!multiplexer.CommandMap.IsAvailable(RedisCommand.PING)) return false;
            try
            {
                return GetFeatures(default, flags, RedisCommand.PING, out _).PingOnSubscriber;
            }
            catch
            {
                return false;
            }
        }

        private static void ThrowIfNull(in RedisChannel channel)
        {
            if (channel.IsNullOrEmpty)
            {
                throw new ArgumentNullException(nameof(channel));
            }
        }

        /// <summary>This subscriber's context for publishing.</summary>
        /// <remarks>
        /// <b>Publishing is the one pub/sub member that is simply a command</b>, so it was the one that could
        /// move before the rest of the surface did. It routes itself: <c>PubSub.PublishAsync</c> asks the
        /// executor to resolve the channel, which prefers the server this client already holds a
        /// subscription on - the same rule the v3 path expressed by passing <c>GetSubscribedServer</c> as
        /// the server, and the stronger one for <c>SPUBLISH</c>, where the slot decides and a subscription
        /// elsewhere cannot override it.
        /// <para>
        /// Worth moving first on volume alone: an inventory of everything still travelling as a
        /// <c>Message</c> under the engine flag came to 22,542 across the suite, and <b>15,820 of them were
        /// this member</b> - sixty-nine per cent, and the easiest sixty-nine per cent, because subscribing
        /// is the part that registers a handler and outlives the call.
        /// </para>
        /// </remarks>
        private RespDatabaseContext PubSubContext
            => _pubSubContext ??= multiplexer.Connections.GetDatabase(
                multiplexer.RawConfig.DefaultDatabase.GetValueOrDefault());

        private RespDatabaseContext? _pubSubContext;

        public long Publish(RedisChannel channel, RedisValue message, CommandFlags flags = CommandFlags.None)
        {
            ThrowIfNull(channel);

            var settling = multiplexer.Connections.SubscriptionsSettling();
            if (!settling.IsCompleted)
            {
                // bounded, and deliberately: this holds back a publish so a re-placed subscription can
                // get in front of it, which is worth a wait and is not worth a hang
                settling.Wait(multiplexer.TimeoutMilliseconds);
            }

            var context = PubSubContext;
            return SyncWait.Wait(
                context.PubSub.PublishAsync(channel, message, flags), multiplexer, context.Raw.Executor);
        }

        public Task<long> PublishAsync(RedisChannel channel, RedisValue message, CommandFlags flags = CommandFlags.None)
        {
            ThrowIfNull(channel);

            var settling = multiplexer.Connections.SubscriptionsSettling();
            return settling.IsCompleted
                ? PubSubContext.PubSub.PublishAsync(channel, message, flags).AsTask(asyncState, flags)
                : PublishWhenSettledAsync(settling, channel, message, flags);
        }

        /// <summary>Publish once the subscriptions being re-placed are back on the wire.</summary>
        /// <param name="settling"><see cref="RespConnectionManager.SubscriptionsSettling"/>.</param>
        /// <param name="channel">The channel to publish to.</param>
        /// <param name="message">The message to publish.</param>
        /// <param name="flags">The flags to use for this operation.</param>
        private async Task<long> PublishWhenSettledAsync(
            Task settling,
            RedisChannel channel,
            RedisValue message,
            CommandFlags flags)
        {
            // bounded for the reason the synchronous path states; and the publish happens either way,
            // because a publish that reaches nobody is still better than one that never happens
            //
            // ...and the timer is cancelled once settling wins, which is the usual outcome: left to run, every
            // publish in a settling window kept a timer alive for the whole timeout (CA2027's pattern)
            using (var delay = new CancellationTokenSource())
            {
                await Task.WhenAny(settling, Task.Delay(multiplexer.TimeoutMilliseconds, delay.Token)).ConfigureAwait(false);
                delay.Cancel();
            }
            return await PubSubContext.PubSub.PublishAsync(channel, message, flags)
                .AsTask(asyncState, flags).ConfigureAwait(false);
        }

        void ISubscriber.Subscribe(RedisChannel channel, Action<RedisChannel, RedisValue> handler, CommandFlags flags)
            => Subscribe(channel, handler, null, flags);

        public ChannelMessageQueue Subscribe(RedisChannel channel, CommandFlags flags = CommandFlags.None)
        {
            var queue = new ChannelMessageQueue(channel, this);
            Subscribe(channel, null, queue, flags);
            return queue;
        }

        private int Subscribe(RedisChannel channel, Action<RedisChannel, RedisValue>? handler, ChannelMessageQueue? queue, CommandFlags flags)
        {
            ThrowIfNull(channel);
            if (handler == null && queue == null) { return 0; }

            var sub = multiplexer.AddToSubscription(channel, flags, handler, queue);
            return sub.EnsureSubscribedToServer(this, channel, flags, false);
        }

        internal void ResubscribeToServer(Subscription sub, in RedisChannel channel, ServerEndPoint serverEndPoint, string cause)
        {
            if (sub.IsRetired) return;

            // conditional: only if that's the server we were connected to, or "none"; we don't want to end up duplicated
            if (sub.TryRemoveEndpoint(serverEndPoint) || !sub.IsConnectedAny())
            {
                if (serverEndPoint.IsSubscriberConnected)
                {
                    // Through SendAsync, which chooses the subscription socket, and that is not a
                    // refinement - it is the difference between working and poisoning a connection. The v3
                    // send resolved to the INTERACTIVE bridge once there was no subscription bridge, so
                    // under RESP2 it put the connection carrying ordinary commands into subscriber mode.
                    // Same shape as v3 otherwise: try the simple resubscribe, which follows any -MOVED, and
                    // fall back to a full reconfigure if it faults.
                    _ = sub.SendAsync(this, channel, SubscriptionAction.Subscribe, CommandFlags.None, serverEndPoint)
                        .ContinueWith(
                            t => multiplexer.ReconfigureIfNeeded(serverEndPoint.EndPoint, false, cause: cause),
                            TaskContinuationOptions.OnlyOnFaulted);
                }
                else
                {
                    multiplexer.ReconfigureIfNeeded(serverEndPoint.EndPoint, false, cause: cause);
                }
            }
        }

        Task ISubscriber.SubscribeAsync(RedisChannel channel, Action<RedisChannel, RedisValue> handler, CommandFlags flags)
            => SubscribeAsync(channel, handler, null, flags);

        Task<ChannelMessageQueue> ISubscriber.SubscribeAsync(RedisChannel channel, CommandFlags flags) => SubscribeAsync(channel, flags);

        public async Task<ChannelMessageQueue> SubscribeAsync(RedisChannel channel, CommandFlags flags = CommandFlags.None, ServerEndPoint? server = null)
        {
            var queue = new ChannelMessageQueue(channel, this);
            await SubscribeAsync(channel, null, queue, flags, server).ForAwait();
            return queue;
        }

        private Task<int> SubscribeAsync(RedisChannel channel, Action<RedisChannel, RedisValue>? handler, ChannelMessageQueue? queue, CommandFlags flags, ServerEndPoint? server = null)
        {
            ThrowIfNull(channel);
            if (handler == null && queue == null) { return CompletedTask<int>.Default(null); }

            var sub = multiplexer.AddToSubscription(channel, flags, handler, queue);
            return sub.EnsureSubscribedToServerAsync(this, channel, flags, false, server);
        }

        public EndPoint? SubscribedEndpoint(RedisChannel channel) => multiplexer.GetSubscribedServer(channel)?.EndPoint;

        void ISubscriber.Unsubscribe(RedisChannel channel, Action<RedisChannel, RedisValue>? handler, CommandFlags flags)
            => Unsubscribe(channel, handler, null, flags);

        public bool Unsubscribe(in RedisChannel channel, Action<RedisChannel, RedisValue>? handler, ChannelMessageQueue? queue, CommandFlags flags)
        {
            ThrowIfNull(channel);
            if (!multiplexer.TryGetSubscription(channel, out var sub)) return true;

            // Unregister the subscription handler/queue, and if that returns true (last handler removed), also disconnect from the server;
            // the latter while still holding the lock, see RetireIfEmpty
            lock (sub.RegistrationLock)
            {
                // ReSharper disable once SimplifyConditionalTernaryExpression
                return RetireIfEmpty(sub, handler, queue)
                    ? UnsubscribeFromServerThenRemove(channel, sub, flags)
                    : true;
            }
        }

        Task ISubscriber.UnsubscribeAsync(RedisChannel channel, Action<RedisChannel, RedisValue>? handler, CommandFlags flags)
            => UnsubscribeAsync(channel, handler, null, flags);

        public Task<bool> UnsubscribeAsync(in RedisChannel channel, Action<RedisChannel, RedisValue>? handler, ChannelMessageQueue? queue, CommandFlags flags)
        {
            ThrowIfNull(channel);
            if (!multiplexer.TryGetSubscription(channel, out var sub)) return CompletedTask<bool>.Default(asyncState);

            // Unregister the subscription handler/queue, and if that returns true (last handler removed), also disconnect from the server;
            // the latter is issued (though not awaited) while still holding the lock, see RetireIfEmpty
            lock (sub.RegistrationLock)
            {
                return RetireIfEmpty(sub, handler, queue)
                    ? UnsubscribeFromServerThenRemoveAsync(channel, sub, flags)
                    : CompletedTask<bool>.Default(asyncState);
            }
        }

        /// <summary>
        /// Unregisters a handler or queue, and retires the subscription if that was its last one; must be called while
        /// holding the subscription's <see cref="Subscription.RegistrationLock"/>. If it returns <see langword="true"/>, the
        /// caller must then - still holding the lock - issue the unsubscribe command to the server, and only *then* remove
        /// the subscription from the multiplexer (see <see cref="UnsubscribeFromServerThenRemove"/>). That way, a concurrent
        /// subscribe to the same channel still finds this subscription until the unsubscribe command has been issued, and
        /// so has to wait for the lock (only to find it retired, and to look up a fresh one); so its subscribe command is
        /// issued after the unsubscribe command, rather than being able to overtake it and leave the server unsubscribed.
        /// </summary>
        /// <returns><see langword="true"/> if we should remove the subscription from the server, <see langword="false"/> otherwise.</returns>
        private static bool RetireIfEmpty(Subscription sub, Action<RedisChannel, RedisValue>? handler, ChannelMessageQueue? queue)
        {
            if (sub.IsRetired) return false; // already retired (and removed) concurrently

            if ((handler == null) & (queue == null))
            {
                // This was a blanket wipe, so clear it completely
                sub.MarkCompleted();
            }
            else if (!sub.Remove(handler, queue))
            {
                // Not the last handler and/or queue, so the subscription stays
                return false;
            }

            sub.MarkRetired();
            return true;
        }

        private bool UnsubscribeFromServerThenRemove(in RedisChannel channel, Subscription sub, CommandFlags flags)
        {
            try
            {
                return sub.UnsubscribeFromServer(this, channel, flags, false);
            }
            finally
            {
                multiplexer.TryRemoveSubscription(channel, out _);
            }
        }

        private Task<bool> UnsubscribeFromServerThenRemoveAsync(in RedisChannel channel, Subscription sub, CommandFlags flags)
        {
            try
            {
                return sub.UnsubscribeFromServerAsync(this, channel, flags, asyncState, false);
            }
            finally
            {
                multiplexer.TryRemoveSubscription(channel, out _);
            }
        }

        // TODO: We need a new api to support SUNSUBSCRIBE all. Calling this now would unsubscribe both sharded and unsharded channels.
        public void UnsubscribeAll(CommandFlags flags = CommandFlags.None)
        {
            // TODO: Unsubscribe variadic commands to reduce round trips
            var subs = multiplexer.GetSubscriptions();
            foreach (var pair in subs)
            {
                var sub = pair.Value;
                lock (sub.RegistrationLock)
                {
                    if (RetireIfEmpty(sub, null, null))
                    {
                        UnsubscribeFromServerThenRemove(pair.Key, sub, flags);
                    }
                }
            }
        }

        public Task UnsubscribeAllAsync(CommandFlags flags = CommandFlags.None)
        {
            // TODO: Unsubscribe variadic commands to reduce round trips
            Task? last = null;
            var subs = multiplexer.GetSubscriptions();
            foreach (var pair in subs)
            {
                var sub = pair.Value;
                lock (sub.RegistrationLock)
                {
                    if (RetireIfEmpty(sub, null, null))
                    {
                        last = UnsubscribeFromServerThenRemoveAsync(pair.Key, sub, flags);
                    }
                }
            }
            return last ?? CompletedTask<bool>.Default(asyncState);
        }
    }
}
