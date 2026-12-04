using System;
using System.Buffers;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics.CodeAnalysis;
using System.Net;
using System.Runtime.ExceptionServices;
using System.Threading;
using System.Threading.Tasks;

namespace StackExchange.Redis;

public partial class ConnectionMultiplexer
{
    /// <summary>
    /// This is the record of a single subscription to a redis server.
    /// It's the singular channel (which may or may not be a pattern), to one or more handlers.
    /// We subscriber to a redis server once (for all messages) and execute 1-many handlers when a message arrives.
    /// </summary>
    internal abstract class Subscription
    {
        private Action<RedisChannel, RedisValue>? _handlers;
        private readonly object _handlersLock = new();
        private ChannelMessageQueue? _queues;

        // Guards this subscription's registration: handlers/queues being added to it, versus it being retired once its
        // last one is removed (at which point it is also removed from the multiplexer, and unsubscribed from the server).
        // Without it, a handler could be added to a subscription that is concurrently being retired; that handler would
        // then never be invoked, since nothing routes messages to a retired subscription (and the server has been told
        // to stop sending them).
        private readonly object _registrationLock = new();
        private int _isRetired;
        private int _unsubscribeRetryNeeded;
        private int _restoreOwed;

        /// <summary>
        /// An internal restore deferred to the subscribe in flight; if that attempt fails, the restore is owed a retry,
        /// since the restore paths are event-driven and nothing else would bring the subscription back.
        /// </summary>
        private protected void NoteRestoreDeferred() => Volatile.Write(ref _restoreOwed, 1);

        /// <summary>
        /// Held while retiring this subscription, see <see cref="TryAdd"/>.
        /// </summary>
        internal object RegistrationLock => _registrationLock;

        /// <summary>
        /// Whether this subscription has been retired: its last handler/queue was removed, or it was unsubscribed
        /// outright. Readable without <see cref="RegistrationLock"/>, which only orders retiring against adding.
        /// </summary>
        internal bool IsRetired => Volatile.Read(ref _isRetired) != 0;

        internal void MarkRetired() => Interlocked.Exchange(ref _isRetired, 1);

        /// <summary>
        /// Record that an unsubscribe for this retired subscription was declined, timed out, was never written, or
        /// had to be deferred, so that the next heartbeat (or restore) re-issues it.
        /// </summary>
        internal void MarkUnsubscribeRetryNeeded() => Interlocked.Exchange(ref _unsubscribeRetryNeeded, 1);

        /// <summary>
        /// Consume the retry-needed flag; consumed before re-issuing, so that an unsubscribe merely waiting on a slow
        /// server's reply is not sent again on every heartbeat.
        /// </summary>
        internal bool TryTakeUnsubscribeRetryNeeded() => Interlocked.Exchange(ref _unsubscribeRetryNeeded, 0) != 0;

        /// <summary>
        /// A retired, single-node record of a registration this client made but does not want - a stray acknowledgement
        /// (see <see cref="TryAdoptEndpoint"/>) - so that unsubscribing it is retried like any other retirement.
        /// </summary>
        /// <param name="server">The server holding the stray registration.</param>
        internal static Subscription ForStray(ServerEndPoint server)
        {
            var stray = new SingleNodeSubscription(CommandFlags.None);
            stray._subscribed = true; // placed through the core, so asked of the core, see IsLiveOn
            stray.AddEndpoint(server);
            stray.MarkRetired();
            return stray;
        }

        /// <summary>A subscribe of this subscription to <paramref name="server"/> failed.</summary>
        /// <param name="subscriber">Owns the multiplexer.</param>
        /// <param name="channel">The channel or pattern.</param>
        /// <param name="server">The server the subscribe was written to.</param>
        /// <param name="fault">How it failed.</param>
        private void OnSubscribeFailed(RedisSubscriber subscriber, in RedisChannel channel, ServerEndPoint server, Exception fault)
        {
            var multiplexer = subscriber.multiplexer;
            if (!IsRetired) multiplexer.OnSubscribeAttemptFailed(fault); // the heartbeat retries it, if it can pass

            if (IsRetired)
            {
                // retired while it was in flight, and it may yet have registered (a timeout says nothing either way):
                // nothing will retire that - unless an unsubscribe already went out behind it, whose reply settles it
                if (!TryConsumePendingUnsubscribe(server)) OnUnsubscribeIncomplete(multiplexer, channel, server);
                return;
            }

            if (fault is RedisTimeoutException && IsLiveOn(server))
            {
                // A timeout is the one failure that leaves the server's state unknown: the subscribe may still land, and
                // its acknowledgement will reach nobody. Track the server as a possible stray; the retiring logic drops
                // the record if the subscription comes back to that server, and unsubscribes it if the subscription lands
                // elsewhere or is retired - rather than it delivering everything twice.
                var stray = ForStray(server);
                stray.MarkUnsubscribeRetryNeeded();
                multiplexer.TrackRetiringSubscription(stray, channel);
            }

            // a restore that deferred to this attempt is owed another try now that it has failed
            if (Interlocked.Exchange(ref _restoreOwed, 0) != 0)
            {
                var target = channel;
                _ = Task.Run(() => EnsureSubscribedToServerAsync(subscriber, target, CommandFlags.None, internalCall: true)).ObserveErrors();
            }
        }

        /// <summary>
        /// An unsubscribe of this retired subscription from <paramref name="server"/> did not complete - declined
        /// (<c>BUSY</c>, <c>LOADING</c>, ...), timed out, or never written - so the server may still hold the
        /// registration, pushing messages nothing receives. While that connection is up, record the server and have
        /// the multiplexer retry; a dropped connection takes the registration with it.
        /// </summary>
        /// <param name="multiplexer">Tracks the retirement.</param>
        /// <param name="channel">The channel or pattern.</param>
        /// <param name="server">The server that may still hold it.</param>
        internal void OnUnsubscribeIncomplete(ConnectionMultiplexer multiplexer, in RedisChannel channel, ServerEndPoint server)
        {
            if (!IsRetired || !IsLiveOn(server)) return;

            RecordRetiringEndpoint(server);
            MarkUnsubscribeRetryNeeded();
            multiplexer.TrackRetiringSubscription(this, channel);
        }

        /// <summary>
        /// Adds a handler and/or queue, unless this subscription has been retired (in which case the caller should
        /// look it up again, which yields a fresh one).
        /// </summary>
        internal bool TryAdd(Action<RedisChannel, RedisValue>? handler, ChannelMessageQueue? queue)
        {
            lock (_registrationLock)
            {
                if (IsRetired) return false;
                Add(handler, queue);
                return true;
            }
        }

        public CommandFlags Flags { get; }

        internal abstract bool IsConnectedAny();
        internal abstract bool IsConnectedTo(EndPoint endpoint);

        /// <summary>
        /// Whether this subscription names an endpoint, connected there or not.
        /// </summary>
        /// <remarks>
        /// Deliberately distinct from <see cref="IsConnectedTo"/>, which asks whether the subscription is
        /// <i>live</i> there and answers out of the connection. Retiring a server this names would abandon
        /// the subscription either way: one whose server is momentarily disconnected still intends to live
        /// on it, and a socket that has not been dialled yet has no connected state to report at all.
        /// </remarks>
        internal abstract bool NamesEndpoint(EndPoint endpoint);

        internal abstract void AddEndpoint(ServerEndPoint server);

        /// <summary>
        /// Record a server that has just acknowledged a subscribe, unless that would leave a registration stranded.
        /// </summary>
        /// <param name="server">The server that acknowledged.</param>
        /// <returns><see langword="false"/> when the acknowledgement is a stray: the subscription is already live on a
        /// different server, so the caller must unsubscribe it from <paramref name="server"/>.</returns>
        /// <remarks>
        /// Overlapping restores (a reconnect and a reconfigure, both during a failover) are mostly kept apart by
        /// <see cref="HasSendInFlight"/>, but that is bounded by time, so an attempt that outlives it - or a user
        /// subscribe, which does not defer to it - can be acknowledged by a second server after the first. Recording
        /// that one would forget the first registration while it stays live on its server, and every message would
        /// then be delivered twice until that connection happened to drop (issue #3336).
        /// </remarks>
        internal abstract bool TryAdoptEndpoint(ServerEndPoint server);

        // conditional clear
        internal abstract bool TryRemoveEndpoint(ServerEndPoint expected);

        /// <summary>Record a server a retired subscription may still be registered on, see <see cref="OnUnsubscribeIncomplete"/>.</summary>
        /// <param name="server">The server.</param>
        internal abstract void RecordRetiringEndpoint(ServerEndPoint server);

        /// <summary>
        /// Once, true if an unsubscribe was already queued behind an in-flight subscribe on <paramref name="server"/>,
        /// so that the subscribe's acknowledgement need not send another.
        /// </summary>
        /// <param name="server">The server the subscribe was sent to.</param>
        internal virtual bool TryConsumePendingUnsubscribe(ServerEndPoint server) => false;

        /// <summary>
        /// Whether this (active) subscription is known not to want <paramref name="server"/>: a single-node one live on
        /// a different server, or a multi-node one whose filter excludes it. A retiring subscription for the same channel
        /// can then unsubscribe <paramref name="server"/> without disturbing this one.
        /// </summary>
        /// <param name="server">The server.</param>
        internal abstract bool DoesNotWantServer(ServerEndPoint server);

        /// <summary>
        /// Retry the subscribe, if this subscription is still wanted but has no server, on a server whose subscription
        /// connection is up; see <see cref="ConnectionMultiplexer.RetryFailedSubscriptions"/>.
        /// </summary>
        /// <param name="subscriber">Sends it.</param>
        /// <param name="channel">The channel or pattern.</param>
        internal abstract void RetryFailedSubscribe(RedisSubscriber subscriber, in RedisChannel channel);

        /// <summary>Whether <paramref name="server"/>'s subscription connection is up, as the core sees it.</summary>
        /// <param name="server">The server.</param>
        private protected static bool IsSubscriptionUp(ServerEndPoint server)
            => server.Multiplexer.Connections.IsSubscriptionConnected(server.EndPoint);

        /// <summary>Re-issue the unsubscribe for every server this retired subscription may still be registered on.</summary>
        /// <param name="multiplexer">Sends them.</param>
        /// <param name="channel">The channel or pattern.</param>
        /// <returns><see langword="true"/> while any such server remains connected; <see langword="false"/> once retirement is complete.</returns>
        internal abstract bool UnsubscribeRetiring(ConnectionMultiplexer multiplexer, in RedisChannel channel);

        internal abstract void RemoveDisconnectedEndpoints();

        // returns the number of changes required
        internal abstract int EnsureSubscribedToServer(
            RedisSubscriber subscriber,
            in RedisChannel channel,
            CommandFlags flags,
            bool internalCall);

        // returns the number of changes required
        internal abstract Task<int> EnsureSubscribedToServerAsync(
            RedisSubscriber subscriber,
            RedisChannel channel,
            CommandFlags flags,
            bool internalCall,
            ServerEndPoint? server = null);

        internal abstract bool UnsubscribeFromServer(
            RedisSubscriber subscriber,
            in RedisChannel channel,
            CommandFlags flags,
            bool internalCall);

        internal abstract Task<bool> UnsubscribeFromServerAsync(
            RedisSubscriber subscriber,
            RedisChannel channel,
            CommandFlags flags,
            object? asyncState,
            bool internalCall);

        internal abstract int GetConnectionCount();

        internal abstract ServerEndPoint? GetAnyCurrentServer();

        public Subscription(CommandFlags flags)
        {
            Flags = flags;
        }

        /// <summary>The server a subscription command for this channel goes to - the route the v3 message took.</summary>
        /// <remarks>
        /// <b>The same three inputs v3's <c>Select(Message)</c> read</b>, without building a message to read them
        /// from: the subscribe/unsubscribe command for the channel's kind, a slot only for a KEY-ROUTED channel (a
        /// plain channel is not slot-bound, and hashing it anyway would pin it to an arbitrary node), and this
        /// subscription's primary/replica preference.
        /// </remarks>
        internal ServerEndPoint? SelectServer(ConnectionMultiplexer multiplexer, in RedisChannel channel, SubscriptionAction action, CommandFlags flags)
        {
            var strategy = multiplexer.ServerSelectionStrategy;
            var slot = channel.IsKeyRouted && strategy.ServerType is ServerType.Cluster or ServerType.Twemproxy
                ? strategy.HashSlot(channel)
                : ServerSelectionStrategy.NoSlot;
            return strategy.Select(slot, PubSub.SubscribeCommand(channel, action == SubscriptionAction.Subscribe), Flags | flags, allowDisconnected: false);
        }

        private RedisCommand Unknown(SubscriptionAction action, RedisChannel.RedisChannelOptions options)
            => throw new ArgumentException(
                $"Unable to determine pub/sub operation for '{action}' against '{options}'");

        /// <summary>Whether the core's connection is the one holding this subscription.</summary>
        /// <remarks>
        /// <para>
        /// <b>Whether a subscription is live is a question about ONE connection</b>, and while v3's core
        /// coexisted with this one the two gave different answers: <see cref="ServerEndPoint.IsSubscriberConnected"/>
        /// described the bridge's socket, <c>RespConnectionManager.IsSubscriptionConnected</c> the core's. Ask the
        /// wrong one and a subscription reads as live because a connection it is not on happens to be up -
        /// after which nothing ever re-subscribes it, which is a silently dead subscription rather than an
        /// error.
        /// </para>
        /// <para>
        /// Recorded by whoever actually sent the (un)subscribe. It was cleared again when a v3 bridge
        /// established one, because a subscription could MOVE between cores; nothing clears it now, so it
        /// reads as "something has subscribed this". See design notes D2.5.
        /// </para>
        /// </remarks>
        private volatile bool _subscribed;

        /// <summary>Where this core has a subscribe in flight; null when none is.</summary>
        /// <remarks>
        /// <para>
        /// <b>Separate from the placed endpoint, because "we are carrying this" and "the server has
        /// confirmed it" are different questions and conflating them loses subscriptions.</b> The ping
        /// gate wants the first - a fire-and-forget subscribe is flushed by a ping that has to go on the
        /// socket the subscribe went out on, and that is true from the moment it is written. But
        /// <c>IsConnectedAny</c> wants the second: answer it optimistically and a later
        /// <c>EnsureSubscribedToServer</c> skips as "already subscribed", so a subscribe that never landed
        /// is never retried. `Resp3HandshakeTests` reads that as a publish finding no subscribers at all.
        /// </para>
        /// <para>
        /// So the endpoint is still recorded on CONFIRMATION, and this is what the ping asks about in the
        /// window before it.
        /// </para>
        /// </remarks>
        private volatile ServerEndPoint? _sendingVia;

        /// <summary>The server an unanswered subscribe was written to, or null when none is in flight.</summary>
        private protected ServerEndPoint? SendingVia => _sendingVia;

        /// <summary>Record that this core holds this subscription, on a server it has already placed it on.</summary>
        /// <param name="server">The server carrying it.</param>
        /// <remarks>
        /// <b>For a caller that places a subscription itself.</b> Ownership is otherwise only
        /// ever set by <see cref="SendAsync"/>, which is right for every production path - but a
        /// caller that places a subscription on the core's connection ITSELF then has no way to say so,
        /// and the registry's answer to "is this live?" asks the wrong question. The heartbeat reads that
        /// as a subscription nobody is connected for and helpfully subscribes it again, which the server
        /// reports as two subscribers to one channel.
        /// </remarks>
        internal void OnSubscribed(ServerEndPoint server)
        {
            _subscribed = true;
            AddEndpoint(server);
        }

        /// <summary>Whether this subscription is live on a server, asked of whoever holds it.</summary>
        /// <param name="server">The server, or null when none is recorded.</param>
        /// <remarks><inheritdoc cref="_subscribed" path="/remarks/para[1]"/></remarks>
        internal bool IsLiveOn(ServerEndPoint? server)
        {
            if (server is null) return false;

            return _subscribed
                ? server.Multiplexer.Connections.IsSubscriptionConnected(server.EndPoint)
                : server.IsSubscriberConnected;
        }

        /// <summary>Whether this subscription is held by the core on one endpoint.</summary>
        /// <param name="endpoint">The endpoint.</param>
        /// <remarks>
        /// Asked by the subscriber's <c>Ping</c>, which needs the connection that holds THIS CLIENT's
        /// subscriptions rather than merely a subscription-shaped one: its fallback probe is to
        /// unsubscribe from something nobody subscribed to, which is only a round trip where a
        /// subscription exists.
        /// </remarks>
        internal bool IsHeldOn(EndPoint endpoint)
            => _subscribed && (NamesEndpoint(endpoint) || Equals(_sendingVia?.EndPoint, endpoint));

        /// <summary>Whether the core owns this subscription, wherever it is or is not currently placed.</summary>
        /// <remarks>
        /// <b>Ownership, not placement, and the difference is the whole use.</b>
        /// <see cref="IsHeldOn"/> asks where a subscription IS, which is what the subscriber's
        /// ping needs; it necessarily answers no once the socket it named has died, because the record is
        /// dropped with the socket. Deciding whether to dial a replacement is exactly the case where the
        /// record has just been dropped, so asking the placement question there always answers no and
        /// nothing is ever dialled.
        /// </remarks>
        internal bool IsSubscribed => _subscribed;

        /// <summary>Whether a (un)subscribe for this subscription is on the wire right now.</summary>
        /// <remarks>
        /// <b>"Not live yet" and "nobody is doing anything about it" are different, and conflating them
        /// multiplies subscriptions.</b> The endpoint is recorded only on confirmation - deliberately, so
        /// that an unlanded subscribe stays retryable - which leaves a window where `IsConnectedAny` says
        /// no while a subscribe is already in flight. Every `EnsureSubscribedToServer` arriving in that
        /// window starts ANOTHER one, and for an unrouted channel `SelectServer` spreads them across
        /// nodes, so the client ends up subscribed on several at once. In a cluster a non-sharded
        /// `PUBLISH` is broadcast to every node, so each of those delivers: ten publishes, twenty
        /// deliveries, and the publishing node still reporting one subscriber -
        /// `ClusterTests.ClusterPubSub(withKeyPrefix: true)`. This core's establish-time re-subscribe
        /// feeds the same loop, which is how it reached three nodes rather than two.
        /// <para>
        /// <b>And BOUNDED, because "in flight" has to end.</b> A send to a node that has stopped accepting
        /// writes never completes, so the endpoint it recorded is never cleared, so this answered yes for
        /// ever and the ensure that would have re-aimed the subscription at a reachable sibling returned
        /// "nothing to do" every time - leaving the channel pinned to a node that had gone away.
        /// <c>RetirementUnderMaintenanceTests.ARefusingNodeAccumulatesOnlyOurOwnTrafficAndIsRetired</c>
        /// measures exactly that.
        /// </para>
        /// <para>
        /// Bounded by TIME rather than by asking whether the connection is live, which was tried and is
        /// wrong: a subscription socket that is still dialling is not live either, so liveness cannot tell
        /// "not up yet" from "never coming" - and treating the first as abandoned reopens the duplication
        /// window above. <c>ClusterShardedTests.SubscribeToWrongServerAsync</c> catches that immediately,
        /// as a subscription re-aimed away from the server the caller explicitly chose.
        /// </para>
        /// </remarks>
        internal bool HasSendInFlight
        {
            get
            {
                if (_sendingVia is not { } via) return false;

                var timeout = via.Multiplexer.TimeoutMilliseconds;
                return unchecked(Environment.TickCount - Volatile.Read(ref _sendingSince)) < timeout;
            }
        }

        /// <summary>When the in-flight send was written, as a tick count.</summary>
        /// <remarks><inheritdoc cref="HasSendInFlight" path="/remarks/para[2]"/></remarks>
        private int _sendingSince;

        /// <summary>
        /// Send one (un)subscribe through the core and record what it did; a completed task when there is
        /// no server to send it to.
        /// </summary>
        /// <param name="subscriber">Owns the multiplexer, and so the core.</param>
        /// <param name="channel">The channel or pattern.</param>
        /// <param name="action">Whether this subscribes or unsubscribes.</param>
        /// <param name="flags">The caller's flags.</param>
        /// <param name="server">The server to send to.</param>
        /// <remarks>
        /// <para>
        /// <b>There used to be declines, each one a lesson from a failing test rather than caution</b>,
        /// handing the command back to the v3 path. A channel that can be REDIRECTED was one: a sharded or
        /// key-routed subscribe sent to the wrong node answers <c>-MOVED</c> and then lives on the node it
        /// was redirected TO, so the server chosen before the send is the wrong answer - which is why the
        /// settle below re-resolves a sharded subscribe rather than recording the server it aimed at
        /// (<c>ClusterShardedTests.SubscribeToWrongServerAsync</c>). No server selected is "nothing to do
        /// yet" rather than "not ours": falling through there let the BRIDGE subscribe and then this core
        /// subscribe as well, which the server reports as two subscribers and which delivers everything
        /// twice (<c>Resp3HandshakeTests</c>, as <c>PUBLISH => :2</c>).
        /// </para>
        /// <para>
        /// A third - a subscription that would SHARE the ordinary connection - and what it cost to retire
        /// it is written out at the point it used to sit.
        /// </para>
        /// <para>
        /// <b>The bookkeeping is the caller's rather than inferred from the reply.</b> The v3 path read the
        /// server off the connection its confirmation arrived on; here the server was chosen before the
        /// send, so it is simply known - except where a redirect can move it, which is re-resolved on
        /// settling rather than guessed at.
        /// </para>
        /// </remarks>
        internal Task SendAsync(
            RedisSubscriber subscriber,
            in RedisChannel channel,
            SubscriptionAction action,
            CommandFlags flags,
            ServerEndPoint? server)
        {
            // refused before the no-server shortcut: "you have turned SUBSCRIBE off" is an answer the
            // caller gets now, not one that waits for a server, and a subscribe that quietly succeeded
            // against a disabled command would register a handler nothing can ever feed
            var command = PubSub.SubscribeCommand(channel, action == SubscriptionAction.Subscribe);
            subscriber.multiplexer.CommandMap.AssertAvailable(command);

            if (server is null) return Task.CompletedTask;

            // copied out of the `in` parameter, because the local function below cannot capture one
            var target = channel;

            // No decline for a subscription that would SHARE the ordinary connection: this core takes every
            // shape. Four pieces make that safe, and each was needed - see design notes D2.5.
            //
            //  - the socket is chosen at COMPOSE time from the negotiated protocol, so a known-RESP2
            //    endpoint gets one of its own and a known-RESP3 one shares, both correctly;
            //  - a send composed before the protocol was known and written after it settled otherwise is
            //    moved at the WRITE, by RespEndpointExecutor.RerouteSubscription - issue #3154's window;
            //  - a connection that establishes BELOW the expected protocol dials its subscription socket
            //    immediately, so the re-place that follows does not have to dial first and lose the race
            //    against whatever the caller does next;
            //  - and the records naming the replaced socket are dropped before that re-place, because a
            //    fresh socket carries nothing and a record naming it otherwise reads as "already
            //    subscribed" and suppresses the re-ensure entirely.
            return Send();

            Task Send()
            {
                var context = new RespPubSub(subscriber.multiplexer.Connections.SubscriptionContext(server.EndPoint));

                // Recorded at SEND time for a subscribe, not on completion, and that is the
                // fire-and-forget case taken seriously rather than an optimisation: a caller who declines
                // the outcome then immediately pings the subscriber to flush it, and the ping has to find
                // the subscription held or it goes out on a socket that does not carry it and flushes
                // nothing - PubSubTests.TestBasicPubSubFireAndForget. Where it turns out wrong, the next
                // EnsureSubscriptions corrects it, because IsLiveOn then answers false.
                if (action == SubscriptionAction.Subscribe)
                {
                    // ownership now, so a fire-and-forget caller's flush finds the right socket; the
                    // ENDPOINT only on confirmation, so nothing reads this as "already subscribed"
                    _subscribed = true;
                    Volatile.Write(ref _sendingSince, Environment.TickCount);
                    _sendingVia = server;

                    // Never sent as fire-and-forget either, for the same reason as the unsubscribe below: fire-and-forget
                    // completes when written, so a declined subscribe (the restore after a reconnect is one) would go
                    // unseen, and nothing would retry it. A caller who declined the outcome still does not wait.
                    var subscribeFlags = Flags | flags;
                    var placing = Settle(
                        context.SubscribeAsync(target, subscribeFlags & ~CommandFlags.FireAndForget),
                        this,
                        server,
                        place: true,
                        subscriber: subscriber,
                        placed: target,
                        command: command,
                        flags: subscribeFlags);
                    if ((subscribeFlags & CommandFlags.FireAndForget) == 0) return placing;

                    _ = placing.ObserveErrors();
                    return Task.CompletedTask;
                }

                // Never sent as fire-and-forget, even when the caller asked for that: a declined unsubscribe leaves
                // the server registered, and only an observed reply can say so (see OnUnsubscribeIncomplete). A caller
                // who declined the outcome still does not wait for it.
                var unsubscribeFlags = Flags | flags;
                var settled = SettleUnsubscribe(
                    context.UnsubscribeAsync(target, unsubscribeFlags & ~CommandFlags.FireAndForget),
                    this,
                    server,
                    subscriber,
                    target);
                if ((unsubscribeFlags & CommandFlags.FireAndForget) == 0) return settled;

                _ = settled.ObserveErrors();
                return Task.CompletedTask;
            }

            static async Task SettleUnsubscribe(
                ValueTask<long> pending,
                Subscription self,
                ServerEndPoint server,
                RedisSubscriber subscriber,
                RedisChannel channel)
            {
                var multiplexer = subscriber.multiplexer;
                try
                {
                    await pending.ConfigureAwait(false);
                }
                catch
                {
                    self.OnUnsubscribeIncomplete(multiplexer, channel, server);
                    throw;
                }

                self.TryRemoveEndpoint(server);
                if (self.IsRetired && !self.IsConnectedAny()) multiplexer.UntrackRetiringSubscription(self);

                // Self-correcting: an older, retired subscription's UNSUBSCRIBE that lands on a server after a newer
                // subscription for the same channel was restored onto that server has just dropped the channel there,
                // while the newer one still believes it is subscribed. Forget the server and subscribe it again, rather
                // than lose its messages silently.
                if (multiplexer.TryGetSubscription(channel, out var active)
                    && !ReferenceEquals(active, self)
                    && !active.IsRetired
                    && active.TryRemoveEndpoint(server))
                {
                    _ = active.EnsureSubscribedToServerAsync(subscriber, channel, CommandFlags.None, internalCall: true).ObserveErrors();
                }
            }

            static async Task Settle(
                ValueTask<long> pending,
                Subscription? self = null,
                ServerEndPoint? server = null,
                bool place = false,
                RedisSubscriber? subscriber = null,
                RedisChannel placed = default,
                RedisCommand command = default,
                CommandFlags flags = default)
            {
                Exception? fault = null;
                try
                {
                    await pending.ConfigureAwait(false);
                }
                catch (Exception ex)
                {
                    fault = ex;
                }
                finally
                {
                    if (place && self is not null) self._sendingVia = null;
                }

                if (fault is not null)
                {
                    if (place && self is not null && server is not null && subscriber is not null)
                    {
                        self.OnSubscribeFailed(subscriber, placed, server, fault);
                    }

                    ExceptionDispatchInfo.Capture(fault).Throw();
                }

                if (place && self is not null) Volatile.Write(ref self._restoreOwed, 0);

                if (self is null || server is null) return;

                if (!place)
                {
                    self.TryRemoveEndpoint(server);
                    return;
                }

                // WHERE IT ENDED UP, which is not always where it was aimed: a SHARDED subscribe sent to
                // the wrong node answers -MOVED, and following that both moves the subscription and
                // teaches this core where the slot went. So the slot's owner afterwards is the answer,
                // and the endpoint is re-resolved rather than assumed.
                //
                // SSUBSCRIBE and nothing else, which is the distinction that matters rather than
                // "key-routed": a key-routed channel has a slot, so the slot's owner can always be
                // computed - but a plain SUBSCRIBE is not routed by it and never answers -MOVED, so the
                // subscription really is on whichever node it was sent to, however wrong that node looks.
                // `ClusterShardedTests.SubscribeToWrongServerAsync(sharded: false)` is built to say so:
                // it subscribes a key-routed channel VIA A DELIBERATELY WRONG server and requires it to
                // still be there afterwards. Re-resolving on the slot reports the node it should have
                // gone to and loses track of the one holding it.
                if (command is RedisCommand.SSUBSCRIBE
                    && subscriber is not null
                    && subscriber.multiplexer.Connections.EndpointForChannel(placed, command, flags) is { } landed
                    && !Equals(landed, server.EndPoint))
                {
                    // ...unless the slot's new owner is a node we know we cannot reach, in which case
                    // NOTHING is recorded. The re-resolution reads the slot map, and a -MOVED updates that
                    // map whether or not the resend it caused ever landed - so a redirect pointing at a
                    // node that has gone away would otherwise record the subscription as living there,
                    // which is the one answer that is certainly wrong: it is not on the server we aimed at
                    // (that node redirected us away) and it is not on the one we were sent to (that node
                    // cannot be written to). Unplaced is the truth, and it is also what lets the next
                    // `EnsureSubscribedToServer` try again.
                    // `RetirementUnderMaintenanceTests.ARefusingNodeAccumulatesOnlyOurOwnTrafficAndIsRetired`
                    // measures exactly this, as a channel still subscribed on the black-holed node.
                    if (subscriber.multiplexer.Connections.IsKnownDown(landed)) return;

                    if (subscriber.multiplexer.GetServerEndPoint(landed, ServerProvenance.Configured, activate: false)
                        is { } moved)
                    {
                        Adopt(self, moved, subscriber, placed);
                        return;
                    }
                }

                Adopt(self, server, subscriber, placed);
            }

            // An acknowledgement nothing wants (see TryAdoptEndpoint) is unsubscribed from the server that sent it, and
            // only that server, as a retirement the multiplexer tracks, so that a declined unsubscribe is retried.
            static void Adopt(Subscription self, ServerEndPoint server, RedisSubscriber? subscriber, in RedisChannel placed)
            {
                if (self.TryAdoptEndpoint(server) || subscriber is null) return;

                var multiplexer = subscriber.multiplexer;
                Subscription retiring;
                if (self.IsRetired)
                {
                    // unsubscribed while this subscribe was in flight; nothing more to do if that unsubscribe went out
                    // behind it, on the same connection (its own reply drives any retry)
                    if (self.TryConsumePendingUnsubscribe(server)) return;
                    retiring = self;
                }
                else
                {
                    // a stray for a subscription live elsewhere: the subscription's own record is left alone, since
                    // it names the server that is live
                    retiring = ForStray(server);
                }

                multiplexer.TrackRetiringSubscription(retiring, placed);
                multiplexer.TryUnsubscribeRetiringServer(retiring, placed, server);
            }
        }

        /// <summary>Block for a send, unless the caller declined the outcome.</summary>
        /// <param name="subscriber">Supplies the timeout.</param>
        /// <param name="sent">The send.</param>
        /// <param name="flags">The caller's flags.</param>
        /// <remarks>
        /// <b>Fire-and-forget must not block here, and that is a deadlock rather than a slowdown.</b>
        /// <c>EnsureSubscriptions</c> is called fire-and-forget from paths that are themselves reading
        /// replies - in v3 a <c>SetResultCore</c>, which said so where it called it; now a connection's
        /// establish path - so a synchronous wait on that path waits for a reply
        /// that cannot be read until the reader it is blocking returns. The send has already been issued
        /// by the time this is reached.
        /// </remarks>
        private protected static void WaitUnlessDeclined(RedisSubscriber subscriber, Task sent, CommandFlags flags)
        {
            if ((flags & CommandFlags.FireAndForget) != 0) return;

            try
            {
                sent.Wait(subscriber.multiplexer.TimeoutMilliseconds);
            }
            catch (AggregateException ex) when (ex.InnerExceptions.Count == 1)
            {
                // the server's own answer (a declined unsubscribe is a RedisServerException), as an awaited send would
                // surface it, rather than wrapped by the synchronous wait
                ExceptionDispatchInfo.Capture(ex.InnerExceptions[0]).Throw();
            }
        }

        /// <summary>Await a send and answer true, for the callers that promise a bool.</summary>
        /// <param name="sent">The send.</param>
        private protected static async Task<bool> AsTrue(Task sent)
        {
            await sent.ForAwait();
            return true;
        }

        /// <summary>As <see cref="AsTrue(Task)"/>, for a task that must carry the caller's async state.</summary>
        /// <param name="sent">The send.</param>
        /// <param name="asyncState">The subscriber's async state, surfaced as <see cref="Task.AsyncState"/>.</param>
        private protected static Task<bool> AsTrue(Task sent, object? asyncState)
        {
            if (asyncState is null) return AsTrue(sent);
            if (sent.Status == TaskStatus.RanToCompletion) return CompletedTask<bool>.FromResult(true, asyncState);

            var result = new TaskCompletionSource<bool>(asyncState, TaskCreationOptions.RunContinuationsAsynchronously);
            sent.ContinueWith(
                static (t, state) =>
                {
                    var result = (TaskCompletionSource<bool>)state!;
                    if (t.IsFaulted) result.TrySetException(t.Exception!.InnerExceptions);
                    else if (t.IsCanceled) result.TrySetCanceled();
                    else result.TrySetResult(true);
                },
                result,
                CancellationToken.None,
                TaskContinuationOptions.ExecuteSynchronously,
                TaskScheduler.Default);
            return result.Task;
        }

        public void Add(Action<RedisChannel, RedisValue>? handler, ChannelMessageQueue? queue)
        {
            if (handler != null)
            {
                lock (_handlersLock)
                {
                    _handlers += handler;
                }
            }

            if (queue != null)
            {
                ChannelMessageQueue.Combine(ref _queues, queue);
            }
        }

        public bool Remove(Action<RedisChannel, RedisValue>? handler, ChannelMessageQueue? queue)
        {
            if (handler != null)
            {
                lock (_handlersLock)
                {
                    _handlers -= handler;
                }
            }

            if (queue != null)
            {
                ChannelMessageQueue.Remove(ref _queues, queue);
            }

            return (_handlers == null) & (_queues == null);
        }

        public ICompletable? ForInvoke(in RedisChannel channel, in RedisValue message, out ChannelMessageQueue? queues)
        {
            var handlers = _handlers;
            queues = Volatile.Read(ref _queues);
            return handlers == null ? null : new MessageCompletable(channel, message, handlers);
        }

        internal void MarkCompleted()
        {
            lock (_handlersLock)
            {
                _handlers = null;
            }

            ChannelMessageQueue.MarkAllCompleted(ref _queues);
        }

        internal void GetSubscriberCounts(out int handlers, out int queues)
        {
            queues = ChannelMessageQueue.Count(ref _queues);
            var tmp = _handlers;
            if (tmp == null)
            {
                handlers = 0;
            }
            else if (tmp.IsSingle())
            {
                handlers = 1;
            }
            else
            {
                handlers = 0;
                foreach (var sub in tmp.AsEnumerable()) { handlers++; }
            }
        }
    }

    // used for most subscriptions; routed to a single node
    internal sealed class SingleNodeSubscription(CommandFlags flags) : Subscription(flags)
    {
        internal override bool IsConnectedAny() => IsLiveOn(_currentServer);

        internal override int GetConnectionCount() => IsConnectedAny() ? 1 : 0;

        internal override bool IsConnectedTo(EndPoint endpoint)
        {
            var server = _currentServer;
            return server is not null && server.EndPoint == endpoint && IsLiveOn(server);
        }

        internal override void AddEndpoint(ServerEndPoint server) => _currentServer = server;

        internal override bool TryAdoptEndpoint(ServerEndPoint server)
        {
            // retired while the subscribe was in flight: nothing wants this registration, but record it, so that
            // retiring it knows where it is
            if (IsRetired)
            {
                // ...unless an unsubscribe already went out to it, behind this subscribe: that one's own reply settles
                // it, and recording the server here, after that reply may already have cleared it, would leave it named
                if (Volatile.Read(ref _pendingUnsubscribeVia) != server) RecordRetiringEndpoint(server);
                return false;
            }

            while (true)
            {
                var current = Volatile.Read(ref _currentServer);
                if (current is not null && current != server && IsLiveOn(current)) return false;
                if (Interlocked.CompareExchange(ref _currentServer, server, current) == current) break;
            }

            // Re-checked after publishing the server: if retirement won the race and found no server to unsubscribe,
            // this has to report the registration as unwanted, so that the caller cleans it up.
            return !IsRetired;
        }

        internal override void RecordRetiringEndpoint(ServerEndPoint server)
        {
            var current = Volatile.Read(ref _currentServer);
            if (!IsLiveOn(current)) Interlocked.CompareExchange(ref _currentServer, server, current);
        }

        internal override bool DoesNotWantServer(ServerEndPoint server)
        {
            var current = Volatile.Read(ref _currentServer);
            return current is not null && current != server && IsLiveOn(current);
        }

        internal override bool UnsubscribeRetiring(ConnectionMultiplexer multiplexer, in RedisChannel channel)
        {
            RemoveDisconnectedEndpoints();
            var server = Volatile.Read(ref _currentServer);
            if (!IsLiveOn(server)) return false;

            multiplexer.TryUnsubscribeRetiringServer(this, channel, server!);
            return IsConnectedAny();
        }

        internal override void RetryFailedSubscribe(RedisSubscriber subscriber, in RedisChannel channel)
        {
            if (IsRetired || IsConnectedAny()) return;

            var multiplexer = subscriber.multiplexer;
            var server = SelectServer(multiplexer, channel, SubscriptionAction.Subscribe, CommandFlags.None);
            if (server is null || !IsSubscriptionUp(server))
            {
                // restored when that subscription connection reconnects; but if that server is never coming back, a
                // later heartbeat may select one that is up
                multiplexer.MarkSubscribeRetryOwed();
                return;
            }

            // an internal restore: it defers to any attempt already in flight, and a failure is observed (and so retried
            // at the next heartbeat) by the settle path
            _ = EnsureSubscribedToServerAsync(subscriber, channel, CommandFlags.None, internalCall: true, server).ObserveErrors();
        }

        internal override bool TryConsumePendingUnsubscribe(ServerEndPoint server)
            => Interlocked.CompareExchange(ref _pendingUnsubscribeVia, null, server) == server;

        /// <summary>
        /// Unsubscribe, for a retired subscription: from its server, or - when its subscribe has not been acknowledged
        /// yet - from the server that subscribe was written to, behind it on the same connection. Waiting for the
        /// acknowledgement instead would return to the caller with the server still subscribed, and a subscribe that
        /// times out never acknowledges at all.
        /// </summary>
        /// <param name="subscriber">The subscriber.</param>
        /// <param name="channel">The channel.</param>
        /// <param name="flags">The caller's flags.</param>
        /// <param name="blocking">
        /// Whether the caller is synchronous. One that is does not wait for an unsubscribe queued behind an in-flight
        /// subscribe: that reply cannot arrive before the subscribe's, so the caller (<c>UnsubscribeAll</c> among them)
        /// would block for the subscribe's whole wait, and then - depending on which of its own wait and the command's
        /// timeout ran out first - either return or throw. Not waiting does not mean not observing: the unsubscribe is
        /// still sent as an ordinary command, so a declined or timed-out one is retried. An async caller awaits it.
        /// </param>
        private Task SendRetiringUnsubscribe(RedisSubscriber subscriber, in RedisChannel channel, CommandFlags flags, bool blocking)
        {
            MarkRetired();
            if (Volatile.Read(ref _currentServer) is { } server)
            {
                return SendAsync(subscriber, channel, SubscriptionAction.Unsubscribe, flags, server);
            }

            if (SendingVia is { } via)
            {
                Volatile.Write(ref _pendingUnsubscribeVia, via);
                return SendAsync(subscriber, channel, SubscriptionAction.Unsubscribe, blocking ? flags | CommandFlags.FireAndForget : flags, via);
            }

            return Task.CompletedTask;
        }

        /// <summary>
        /// Clear the recorded server if it is not live, and say whether one that is live remains; a compare-and-swap,
        /// so that a live server recorded by a concurrent acknowledgement is never wiped.
        /// </summary>
        private bool ClearUnlessLive()
        {
            var server = Volatile.Read(ref _currentServer);
            if (server is null) return false;
            if (IsLiveOn(server)) return true;
            Interlocked.CompareExchange(ref _currentServer, null, server);
            return false;
        }

        internal override bool NamesEndpoint(EndPoint endpoint)
            => Volatile.Read(ref _currentServer) is { } server && server.EndPoint == endpoint;

        internal override bool TryRemoveEndpoint(ServerEndPoint expected)
            => Interlocked.CompareExchange(ref _currentServer, null, expected) == expected;

        internal override bool UnsubscribeFromServer(
            RedisSubscriber subscriber,
            in RedisChannel channel,
            CommandFlags flags,
            bool internalCall)
        {
            WaitUnlessDeclined(subscriber, SendRetiringUnsubscribe(subscriber, channel, flags, blocking: true), flags);
            return true;
        }

        internal override Task<bool> UnsubscribeFromServerAsync(
            RedisSubscriber subscriber,
            RedisChannel channel,
            CommandFlags flags,
            object? asyncState,
            bool internalCall)
        {
            return AsTrue(SendRetiringUnsubscribe(subscriber, channel, flags, blocking: false), asyncState);
        }

        private ServerEndPoint? _currentServer;
        private ServerEndPoint? _pendingUnsubscribeVia;
        internal ServerEndPoint? GetCurrentServer() => Volatile.Read(ref _currentServer);

        internal override ServerEndPoint? GetAnyCurrentServer() => Volatile.Read(ref _currentServer);

        /// <summary>
        /// Evaluates state and if we're not currently connected, clears the server reference.
        /// </summary>
        internal override void RemoveDisconnectedEndpoints()
        {
            ClearUnlessLive();
        }

        internal override int EnsureSubscribedToServer(
            RedisSubscriber subscriber,
            in RedisChannel channel,
            CommandFlags flags,
            bool internalCall)
        {
            if (IsRetired) return 0;
            RemoveIncorrectRouting(subscriber, in channel, flags, internalCall);
            // not live, so blank it out for eligible reconnection
            if (ClearUnlessLive()) return 0;

            // An internal restore defers to an attempt already in flight, but still counts as a pending change. A
            // user subscribe does not defer: it could not see that attempt fail, and must return only once its own
            // subscribe is acknowledged (or throw); should both be acknowledged, TryAdoptEndpoint keeps one.
            if (HasSendInFlight && internalCall)
            {
                NoteRestoreDeferred();
                return 1;
            }
            var selected = SelectServer(subscriber.multiplexer, channel, SubscriptionAction.Subscribe, flags);
            WaitUnlessDeclined(subscriber, SendAsync(subscriber, channel, SubscriptionAction.Subscribe, flags, selected), flags);
            return 1;
        }

        private void RemoveIncorrectRouting(RedisSubscriber subscriber, in RedisChannel channel, CommandFlags flags, bool internalCall)
        {
            // only applies to cluster, when using key-routed channels (sharded, explicit key-routed, or
            // a single-key keyspace notification); is the subscribed server still handling that channel?
            if (channel.IsKeyRouted && _currentServer is { ServerType: ServerType.Cluster } current)
            {
                // if we consider replicas, there can be multiple valid target servers; we can't ask
                // "is this the correct server?", but we can ask "is it suitable?", based on the slot
                // the core's own map where it has one, since the MOVED that announced a migration corrects
                // it directly and the selector's waits for a reconfiguration; see RespConnectionManager.CanServe
                var canServe = subscriber.multiplexer.ConnectionsIfCreated?.CanServe(current.EndPoint, channel) is { } byCore
                    ? byCore
                    : subscriber.multiplexer.ServerSelectionStrategy.CanServeSlot(_currentServer, channel);
                if (!canServe)
                {
                    _ = SendAsync(subscriber, channel, SubscriptionAction.Unsubscribe, flags | CommandFlags.FireAndForget, current);

                    // pre-emptively disconnect (F+F) - but only the server just unsubscribed; a concurrent
                    // acknowledgement may have recorded a different one, which must survive
                    Interlocked.CompareExchange(ref _currentServer, null, current);
                }
            }
        }

        internal override async Task<int> EnsureSubscribedToServerAsync(
            RedisSubscriber subscriber,
            RedisChannel channel,
            CommandFlags flags,
            bool internalCall,
            ServerEndPoint? server = null)
        {
            if (IsRetired) return 0;
            RemoveIncorrectRouting(subscriber, in channel, flags, internalCall);
            // not live, so blank it out for eligible reconnection
            if (ClearUnlessLive()) return 0;

            // An internal restore defers to an attempt already in flight, but still counts as a pending change. A
            // user subscribe does not defer: it could not see that attempt fail, and must return only once its own
            // subscribe is acknowledged (or throw); should both be acknowledged, TryAdoptEndpoint keeps one.
            if (HasSendInFlight && internalCall)
            {
                NoteRestoreDeferred();
                return 1;
            }
            server ??= SelectServer(subscriber.multiplexer, channel, SubscriptionAction.Subscribe, flags);
            await SendAsync(subscriber, channel, SubscriptionAction.Subscribe, flags, server).ForAwait();
            return 1;
        }
    }

    // used for keyspace subscriptions, which are routed to multiple nodes
    internal sealed class MultiNodeSubscription(CommandFlags flags) : Subscription(flags)
    {
        private readonly ConcurrentDictionary<EndPoint, ServerEndPoint> _servers = new();

        internal override bool IsConnectedAny()
        {
            foreach (var server in _servers)
            {
                if (IsLiveOn(server.Value)) return true;
            }

            return false;
        }

        internal override int GetConnectionCount()
        {
            int count = 0;
            foreach (var server in _servers)
            {
                if (IsLiveOn(server.Value)) count++;
            }

            return count;
        }

        internal override bool IsConnectedTo(EndPoint endpoint)
            => _servers.TryGetValue(endpoint, out var server) && IsLiveOn(server);

        internal override bool NamesEndpoint(EndPoint endpoint) => _servers.ContainsKey(endpoint);

        internal override bool TryAdoptEndpoint(ServerEndPoint server)
        {
            AddEndpoint(server); // every node carries one, so an acknowledgement is only unwanted once retired
            return !IsRetired;
        }

        internal override void RecordRetiringEndpoint(ServerEndPoint server) => AddEndpoint(server);

        internal override void RetryFailedSubscribe(RedisSubscriber subscriber, in RedisChannel channel)
        {
            if (IsRetired) return;

            foreach (var server in subscriber.multiplexer.GetServerSnapshot())
            {
                // nodes whose subscription connection is down are restored when it reconnects; a duplicate subscribe (one
                // merely slow to be acknowledged) is harmless, since the server treats it as a no-op
                if (IsSubscriptionUp(server) && GetSubscriptionChange(server, CommandFlags.None) == SubscriptionAction.Subscribe)
                {
                    _ = SendAsync(subscriber, channel, SubscriptionAction.Subscribe, CommandFlags.None, server).ObserveErrors();
                }
            }
        }

        internal override bool DoesNotWantServer(ServerEndPoint server) => !ShouldBeConnected(server);

        internal override bool UnsubscribeRetiring(ConnectionMultiplexer multiplexer, in RedisChannel channel)
        {
            RemoveDisconnectedEndpoints();
            foreach (var pair in _servers)
            {
                if (IsLiveOn(pair.Value)) multiplexer.TryUnsubscribeRetiringServer(this, channel, pair.Value);
            }

            return IsConnectedAny();
        }

        internal override void AddEndpoint(ServerEndPoint server)
        {
            var ep = server.EndPoint;
            if (!_servers.TryAdd(ep, server))
            {
                _servers[ep] = server;
            }
        }

        internal override bool TryRemoveEndpoint(ServerEndPoint expected)
        {
            return _servers.TryRemove(expected.EndPoint, out _);
        }

        internal override ServerEndPoint? GetAnyCurrentServer()
        {
            ServerEndPoint? last = null;
            // prefer actively connected servers, but settle for anything
            foreach (var server in _servers)
            {
                last = server.Value;
                if (IsLiveOn(last))
                {
                    break;
                }
            }

            return last;
        }

        internal override void RemoveDisconnectedEndpoints()
        {
            // This looks more complicated than it is, because of avoiding mutating the collection
            // while iterating; instead, buffer any removals in a scratch buffer, and remove them in a second pass.
            EndPoint[] scratch = [];
            int count = 0;
            foreach (var server in _servers)
            {
                // NOT connected is what gets removed - this read `IsSubscriberConnected` with no negation,
                // which is inverted against both this method's name and the single-node sibling. The
                // effect was benign because GetSubscriptionChange re-checks liveness rather than trusting
                // the record, so the cost was redundant SUBSCRIBEs on reconfigure rather than a lost
                // subscription; it is still the opposite of what it says.
                if (!IsLiveOn(server.Value))
                {
                    // flag for removal
                    if (scratch.Length == count) // need to resize the scratch buffer, using the pool
                    {
                        // let the array pool worry about min-sizing etc
                        var newLease = ArrayPool<EndPoint>.Shared.Rent(count + 1);
                        scratch.CopyTo(newLease, 0);
                        ArrayPool<EndPoint>.Shared.Return(scratch);
                        scratch = newLease;
                    }

                    scratch[count++] = server.Key;
                }
            }

            // did we find anything to remove?
            if (count != 0)
            {
                foreach (var ep in scratch.AsSpan(0, count))
                {
                    _servers.TryRemove(ep, out _);
                }
            }

            ArrayPool<EndPoint>.Shared.Return(scratch);
        }

        internal override int EnsureSubscribedToServer(
            RedisSubscriber subscriber,
            in RedisChannel channel,
            CommandFlags flags,
            bool internalCall)
        {
            if (IsRetired) return 0;
            int delta = 0;
            var muxer = subscriber.multiplexer;
            foreach (var server in muxer.GetServerSnapshot())
            {
                var change = GetSubscriptionChange(server, flags);
                if (change is not null)
                {
                    WaitUnlessDeclined(subscriber, SendAsync(subscriber, channel, change.GetValueOrDefault(), flags, server), flags);

                    delta++;
                }
            }

            return delta;
        }

        // exclude sentinel, and only use replicas if we're explicitly asking for them
        private bool ShouldBeConnected(ServerEndPoint server)
            => (server.ServerType != ServerType.Sentinel) & (server.IsReplica == ((Flags & CommandFlags.DemandReplica) != 0));

        private SubscriptionAction? GetSubscriptionChange(ServerEndPoint server, CommandFlags flags)
        {
            bool shouldBeConnected = ShouldBeConnected(server);
            if (shouldBeConnected == IsConnectedTo(server.EndPoint))
            {
                return null;
            }
            return shouldBeConnected ? SubscriptionAction.Subscribe : SubscriptionAction.Unsubscribe;
        }

        internal override async Task<int> EnsureSubscribedToServerAsync(
            RedisSubscriber subscriber,
            RedisChannel channel,
            CommandFlags flags,
            bool internalCall,
            ServerEndPoint? server = null)
        {
            if (IsRetired) return 0;
            int delta = 0;
            var muxer = subscriber.multiplexer;
            var snapshot = muxer.GetServerSnaphotMemory();
            var len = snapshot.Length;
            for (int i = 0; i < len; i++)
            {
                var loopServer = snapshot.Span[i]; // spans and async do not mix well
                if (server is null || server == loopServer) // either "all" or "just the one we passed in"
                {
                    var change = GetSubscriptionChange(loopServer, flags);
                    if (change is not null)
                    {
                        await SendAsync(subscriber, channel, change.GetValueOrDefault(), flags, loopServer).ForAwait();

                        delta++;
                    }
                }
            }

            return delta;
        }

        internal override bool UnsubscribeFromServer(
            RedisSubscriber subscriber,
            in RedisChannel channel,
            CommandFlags flags,
            bool internalCall)
        {
            MarkRetired();
            bool any = false;
            foreach (var server in _servers)
            {
                WaitUnlessDeclined(subscriber, SendAsync(subscriber, channel, SubscriptionAction.Unsubscribe, flags, server.Value), flags);
                any = true;
            }

            return any;
        }

        internal override Task<bool> UnsubscribeFromServerAsync(
            RedisSubscriber subscriber,
            RedisChannel channel,
            CommandFlags flags,
            object? asyncState,
            bool internalCall)
        {
            MarkRetired();

            // issue all of them before awaiting any, so that they are all issued synchronously (see RegistrationLock)
            var pending = new List<Task>();
            foreach (var server in _servers)
            {
                pending.Add(SendAsync(subscriber, channel, SubscriptionAction.Unsubscribe, flags, server.Value));
            }

            if (pending.Count == 0) return CompletedTask<bool>.FromResult(false, asyncState);
            return AsTrue(pending.Count == 1 ? pending[0] : Task.WhenAll(pending), asyncState);
        }
    }
}
