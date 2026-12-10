# v4 ledger

The current list of what is pending on `v4` and what is waiting on a decision. **Keep it short:** when an
item closes, delete it here and let the commit message hold the story. History and reasoning live in
`v4-alpha-plan.md` (how the old core was retired) and `message-core-replacement.md` (why); closed ledger
entries live in this file's git history. Behaviour differences v3 → v4 that belong in release notes are
catalogued in `notes/v3-v4-behaviour-audit.md`.

Last updated: 2026-12-05 (later).

## Decisions waiting on Marc

None open.

Closed since the last update:
- **D4** (post the v4-port findings to #3251): posted 2026-12-05
  (https://github.com/seredis/StackExchange.Redis/pull/3251#issuecomment-7435973477).
- **D3** (alpha cadence): cut whenever CI is green; what matters is that the GitHub Release is marked
  pre-release (and not latest), since `version.json`'s `-alpha` already covers NuGet. 4.0.196-alpha was cut
  2026-12-04 on cd75f7e0.
- **D8** (`Proxy.Twemproxy`): not optional. Proxy support has to work in 4.0; done, see Status.
- Earlier: **D5** — SER014 batch/transaction shipped as-is (2ca83a9d) and has not needed revisiting:
  conditions stay on the shipped `Condition` type, `RespBatch`/`RespTransaction` stay structs.

## Pending work (no decision needed)

- **Absorb `main` by merging**, little and often; resolve each conflict by re-expressing the change in v4
  terms and say how in the merge message. **The drift-check command is now misleading:** #3298 and #3355 were
  intent-ports squash-merged onto v4, so ancestry is not joined and `git rev-list --count v4..origin/main`
  overstates. Measure drift from the newest `main` commit the last port covered: the 3.5.0 absorption
  (#3403-#3415) covered through e56835e2 (#3396), and since then #3429 (50c59fc7, SslHost) was cherry-picked
  and #3433 (826b8431, twemproxy) was itself a backport of #3428/#3430, so **true drift right now is zero**. The final landing on
  `main` must be a real merge, never a squash.
- **Cache performance — ideas still to explore** (the design as built, with reasons and rejections:
  `design/client-side-cache.md`; tools: `CacheHitSendBenchmarks` with `--inProcess`, `cache-scaling`,
  `design/admitsim.py` — a model of doorkeeper + slabs + budget that imports RespFest's `harness.keyseq`).
  Roughly in order:
  - [ ] The gap to Lettuce's 79% hit rate (check which cache its runner uses; Caffeine's W-TinyLFU compares
    the candidate's frequency with the victim's). Model before code: second-chance eviction and
    frequency-vs-victim admission in `admitsim.py`, on standard traces (ARC/LIRS, Caffeine's simulator) as
    well as Zipf — not fitted to one benchmark. Current default measures 75.9–76.1%; under ~1 point: close.
  - [ ] Second chance at slab eviction: a write-once "touched" flag per entry; touched entries copied forward
    rather than evicted with their slab. Only if the Zipf workload shows hot keys churning out.
  - [ ] The cached miss sends untyped and parses afterwards, where an uncached send parses typed on the reader.
  - [ ] `RespMultiplexerExecutor.CanWritePreamble` still resolves a route (server selection + the endpoint
    lock) on every paired send; the executor is bound to one database, so it is probably fixed per instance.
    Check, then compute it once.
  - [ ] `RespKeyTable` nodes: check whether a key's node outlives every entry that depended on it (growth
    with the keyspace, not the cache).
  - [ ] Slab recycling via per-thread reader counters — only if large-object churn (gen2) shows up as a cost.
  - [ ] The interpolated builder: ~26ns over a 4ns floor, plus 10–15ns on every group method from
    inline-budget exhaustion (6548bffe). Draft parked as `design/parked/builder-inlining.patch`
    (`git apply` it); unmeasured.

  Rejected, with reasons in the commits: per-entry striped refcounts (~150 MB of padded counters),
  pinned-object heap for entries (no better), finalizer-driven slab recycling (interior pointers outlive
  the wrapper; finalizable objects are mid-life by construction).
- **Test-coverage debts:** six regression pins (born from production incidents) that died with the old core
  and were not re-pinned end-to-end — #2919 teardown misroute, #3282 mid-batch fault injection, cluster
  tie-breaker probe suppression, and three more. (`RequestBufferPool` accounting over live traffic was one;
  #3416 pinned it with `RequestBufferPoolTests`. Per-subcommand retry categories were another, re-pinned
  2026-12-05, as was "ordinary closure never raises `InternalError`".) Behaviour
  is believed fine; each is a candidate ticket. The list with detail: `notes/v3-v4-behaviour-audit.md`.
- **Two-core leftovers:**
  - `Subscription._subscribed` / `IsSubscribed` / `AnySubscribed` now mean only "something subscribed
    this"; collapsing them changes the never-sent case — look, don't delete.
  - ~24 `ConnectionsIfCreated?.` null-tolerances; `ServerEndPoint.IsConnecting => false`.
  - Topology flows both ways between `RespTopology` and `ServerSelectionStrategy` ("phase D").
- **Subscription re-aim waits for its in-flight send to fail** (instant on Linux, ~2s on Windows, a connect
  timeout for a dropped SYN). Fixing it means de-duplicating a subscription that lands on two nodes — the
  problem main's #3353 addressed, now ported in #3407 (overlapping subscription restores cannot register on
  two servers). Re-measure the wait on top of #3407 before building on it. Not urgent.
- **Prose still says "the new core".** The rename pass (a1673a96) renamed types and members only; 29 files
  across `src/` and `docs/` (44 more in `design/`, `notes/` and `tests/`) still say "the new core" / "old
  core" where there is now one. A wording pass to
  "the connection manager" (or just "the core") — noisy, so its own commit.

### Watch (flakes, not yet reproducible)

- **`ClusterFailoverRolesUnitTests.LosingAnEstablishedConnectionPromptsATopologyRefresh`** — once, Windows,
  PR #3441 (2026-12-05), which is test-only and elsewhere: `RedisCommandException: Command cannot be issued
  to a replica: SET` at line 159, i.e. the SET was routed while the node was still believed a replica.
- **`FailedSubscribeUnitTests.DeclinedSubscribeIsRetried`** (RESP3) — once, Windows, on the re-run of the
  same PR (2026-12-05): `Assert.NotNull` at line 91; green on the next re-run.
- **`ClusterTopologyUnitTests.ShardHeldByAddressMovesToItsAnnouncedHostname`** — once, Ubuntu, PR #3425
  (2026-12-04), which does not touch topology: the old address `127.0.0.1:6380` was still listed beside the
  announced hostname. 5 of 5 clean locally. Looks like the test reading the node list before the move has
  settled; the test came with #3359.
- **`ExceptionFactoryTests.NoConnectionException`** (abortOnConnect: False, connCount: 12, RESP2) — once,
  Ubuntu push run of 079192e0 (2026-12-04), a commit that does not touch that path; green on every run
  either side. Same class as the `ServerTakesPrecendenceOverSnapshot` overwrite fixed in #3360, so check
  for a sibling race first if it recurs.
- **`RespHashImportProbeTests.AConnectionLocalPreambleIsTheScriptSeamWithADifferentScope`** — once,
  Windows, PR #3427 (2026-12-04), a ledger-only change; green on re-run.
- **"Nothing inbound" timeouts in `RespCacheChurnTests`** — 2026-10-09, 2026-10-10 (Ubuntu), 2026-10-12
  (Windows net10.0), and again 2026-12-04 (Ubuntu, PR #3424, a docs-only change: `ChurnDoesNotDisableTheCache`
  benchmark/16 callers, a SET timing out with 16 sent and 1 KiB inbound), and 2026-12-05 (Ubuntu, PR #3431, also
  docs-only: the same case, 16 sent, 10 KiB inbound). Not reproducible: 400 looped runs of the case on Windows
  and 2000 on Linux (4 CPUs, as CI) were clean. **The test now diagnoses itself**: a watchdog logs, after 2.5s
  without progress, the client's byte counters and transport state beside the server's `CLIENT LIST` line for
  the connection. Client staged more than the server's `tot-net-in` = the write half; server's `tot-net-out`
  more than the client received = the read half; both agree with the server on `cmd=set` = server-side (an
  induced `CLIENT PAUSE WRITE` reproduces the exact CI shape and reads that way). Read the next CI failure's
  log before anything else.
- **`BacklogTests.TotalOutstandingIncludesBacklogQueue`** — intermittent and pre-existing (bisect put an
  unrelated commit at the same failure rate as the head). First suspect: the pings completing or faulting
  before the counters are read.
- **`QueuedResultTests.RetryTransactionFireAndForgetSharesOneCompletedTask`** — 2026-10-08 (net8.0, full
  suite) and again 2026-11-13 (Windows push run of 0d18c571, RESP2, `Assert.True` failure). It asserts the
  per-command tasks are settled when `ExecuteAsync` returns, which the retrying transaction executor
  guarantees by awaiting them; two sightings now, so worth a look at what the assertion saw.
- **net8.0 cluster tests timing out at 10s under the full suite** (`DisabledCommandsStillConnectCluster`
  and friends). Seen 2 of 7 full runs after the per-thread operation cache (03bbb05a), 0 of 3 before;
  0 of 16 alone. If it recurs, compare with and without that commit first.
- **Known flakes:** `SentinelTests.AbortOnConnectFailFalseRecoversOnceSentinelsAppear` (Ubuntu),
  `TouchIdleTime` (6381), `RespAggregateTiming`, `ADeferredWalkNeedsNoStorageAtAll` (net8, full suite only),
  `ADeferredWalkAgainstMaterialiseThenRead` (again 2026-11-13, Windows), `SlotLessNodesAreKnownButNotConnected`
  (net8 full suite). Pub/sub under full-suite load: `PubSubRouted` and
  `KeyNotification_CanObserveSimple_ViaQueue` have each failed in two full runs (RESP2 and RESP3), always
  clean in isolation — the leading suspect if a pattern holds.
- Dropped from Watch: `GetServerByKeyMemoization` — not seen since the speculative fix d45eadf7
  (2026-10-09), across every CI run since.

## Backlog (after the alpha)

- **Run `ActiveActiveCacheScenarioTests`** against a real Active-Active deployment: written and compiled,
  never executed (needs the fault-injector environment). It also asserts what the in-process servers cannot —
  that an inactive member's cache hears a write replicated from elsewhere.
- **Alternative client-side-cache invalidation sources.** The opt-in/out story is now largely settled:
  per-multiplexer via `ConfigurationOptions.ClientCache` (null by default), per-command via the serve/store
  `CommandFlags` and `CachePolicy` (#3354, which also added `CachePolicy.Storage = External` for layered
  caches such as HybridCache). What remains: invalidation sources for deployments without usable
  `CLIENT TRACKING` (proxies, older servers, some managed offerings) — **keyspace notifications**
  (`__keyspace@<db>__:*`; needs `notify-keyspace-events` server-side, no RESP3 requirement) and **explicit
  pub/sub** (an application-defined channel the writer publishes to) — and the policy when the chosen
  source is unavailable: refuse loudly, as RESP2 + cache does today, versus degrade to no caching.
- **Client-side cache: public counters / metrics** — hits, misses, stored, refused (admission),
  invalidations, stale-served. They exist internally (`RespClientCache.Stored`, `Count`, …; tests read
  them) but nothing public: pick a shape (`System.Diagnostics.Metrics` instruments, a snapshot struct, or
  both).
- **Operation pool size at batch depth, then buffer packing.** The 2026-10-07 batch profile (SADD, 50
  callers × 100 per batch): v4 is round-trip bound, command assembly is 0.9–1.5% of samples — so packing at
  construction cannot pay — and the real lever is the operation pool's 128 slots against thousands in
  flight, which makes most operations (266 B + request bytes) allocate fresh. A larger or depth-adaptive
  pool first (watch the 8-probe `TryTake`); then batch/transaction **buffer packing** — one shared buffer,
  contiguous run to the transport. The abandoned RESPite spike implemented packing fully (PR #2959,
  `marc/respite`: `RespBatch`, `{Buffering,Merging}BatchConnection`, `SynchronizedBlockBufferSerializer`).
  Check first whether the interpolated writer's reserved `*N` prologue still lets frames sit adjacently,
  or leaves gaps that cost a copy.
- **Unobserved faults on the new surface:** a non-pooled `async ValueTask` that completes asynchronously is
  `Task`-backed (every one down-level, 10 of 13 on net6+), so a faulted one the caller drops can still
  raise `UnobservedTaskException`. Dropping an un-awaited `ValueTask` is already misuse; low priority.
- **Performance, remaining ideas** (each promises single-digit percent, so parked): `RespPayload` as a
  struct (public API, ~32 B/op); small request bytes inline in the operation; `IDatabase`'s remaining
  ~100 B/op over the context API is the `Task` plus the pool work item that runs its completion — the work
  item could go if the operation queued itself (`IThreadPoolWorkItem`, net6+); slim the operation further
  (266 B: token + registration are 24, request memory/owner/refcount 28); a growable SPSC ring for the
  pending queue (risky, three threads touch it). Not worth it: stackalloc request rendering, delaying the
  writer to coalesce, a dedicated small-buffer pool. **Warm-up** is JIT tiering, as for v3: left to
  applications, and benchmarks should warm up before measuring.
- **Trusted-callback completion:** inline completion measured and ruled out as a default (head-of-line
  blocking pins throughput to the serial 1/N ceiling — RespFest work league, `results/work-league-20261007`,
  against Respire's `CompletionScheduler`). The one variant left: batching pool wakes per parse pass with
  continuations kept asynchronous.
- **Non-nullable `AppendFormatted(double)` overload** on `RespRequestBuilder`, beside today's `double?`
  (asked for by the NRedisStack port; `long` landed with #3419's integer holes). Needs an overload-resolution
  sweep across the interpolated call sites before adding.
- **Builder "reserve"** (render once, send many without consuming): under consideration only. It needs a
  concrete render-once/send-many caller with a measured cost, since the saving is the render of a cache hit
  (~30-60ns), and a static pre-built frame is wrong across multiplexers.
- **The C# 15 memory-safety rules** (`updated-memory-safety-rules`): sized on SDK 11.0.100 and shelved until
  .NET 12 / C# 16. No shims are needed (the attributes are synthesized on every TFM), but it is ~150-250
  edits, about half of them `stackalloc` under the module-wide `[SkipLocalsInit]`, and it needs
  `LangVersion=preview` in the shipped package while the design is still moving.
- **`IServer` overload audit:** the overload-minimalism audit (`notes/api-surface/overload-audit.md`, acted
  on in #3356) deliberately did not examine `IServer` — large, node-scoped, mostly one method per command,
  but unexamined.
- **.NET 11 TFM:** try runtime async; prototype caller-driven TLS (`TlsBufferSession`); run the suite and
  RespFest on 11 early. **The RC2 thread-pool regression (dotnet/runtime#135855) lands mostly on our own
  hops** (2026-10-15, 64 callers, GET 1 KiB): v4 default 762k → 532k ops/s (−30%) at 5µs caller work, but
  `SEREDIS_DEDICATEDTHREADS=1` on RC2 gives 758k (.NET 10 dedicated: 798k). The Redis-free repro splits its
  −36% about 1/3 IO hop, 2/3 caller continuations. Next: dedicated reader (+writer) by default on net11+,
  with a cap for wide clusters; 1 caller costs −7% ops but less CPU per op.
- **RESP over gRPC (experiment, not shipped):** `src/StackExchange.Redis.Grpc`, on the `DuplexTransport` seam,
  with a toy server in `KestrelRedisServer`. One duplex call per connection, `bytes payload = 1`. Numbers and
  gaps are in its readme. Found on the way: plain TCP at 8KiB x 64 callers against the toy server has a 15ms p99
  (60k ops/s, where TLS gets 153k), on Windows loopback; repeatable, unexplained.

## Status

Newest first; closed entries are deleted (this file's git history holds them).

- **2026-12-07: a multi-segment raw reply is copied once.** `RespPayloadOperation.ParseFrame` linearized a
  frame that straddles buffer segments into a scratch array and then copied it again into the payload;
  `RespPayload.Create(in ReadOnlySequence<byte>)` copies it straight in. From #3364.
- **2026-12-06: CI runs `RESPite.Tests` on .NET Framework.** Ubuntu ran them on net10.0 only, and the Windows
  job ran only `StackExchange.Redis.Tests`, so net481 never saw them - and one was failing there unnoticed:
  `RespReader.CopyTo(Span<char>)` could leave the high half of a surrogate pair in the caller's buffer one
  past the count it returned, because the framework's decoder writes it before finding the low half will not
  fit. Direct decoding now holds back the target's last char, so a cut-off pair always lands in the tail,
  which takes whole characters only. Pinned by `RespReaderTests.CopyToChars_NeverWritesPastWhatItReports`
  (every target length, contiguous and chunk-per-byte).
- **2026-12-05: background connection work no longer reports ordinary closures as `InternalError`.** Five
  fire-and-forget catch-alls in `RespConnectionManager` (the subscription and interactive re-dials, the
  connect loop, the configuration-channel subscribes) announced a refused or killed connection as an
  internal library fault, on top of the ordinary reporting (last fault, log, retry). Connection, timeout,
  cancellation and dispose-time faults are now skipped there; anything else (`NOPERM`, a real bug) is still
  raised. Pinned by `OrdinaryClosureTests`, which re-pins audit debt 6.
- **2026-12-05: a close racing a send no longer orphans the request.** `RespConnection` senders check closed
  before taking the write lock, and `Close` (which does not take it) drains `_pending`: a request staged after
  the drain sat in a dead connection's queue, never answered or failed, and invisible to the heartbeat (which
  times out the replacement) - found by `OrdinaryClosureTests` as a writer waiting out the 2-minute test
  backstop. `Stage` now re-checks closed after enqueueing and fails what is left, as `Park` already did.
  Pinned in `RespConnectionTests.ACloseThatRacesASendStillFailsTheRequest`.
- **2026-12-05: `CancellationTests.WithCancellation_CancelledToken_...` no longer races.** It cancels through
  `Strings.SetAsync`'s own token instead of `Task.WaitAsync`, and also pins that a pre-cancelled call is never
  sent (the key stays absent); the net481 skip that only existed for `WaitAsync` is gone.
- **2026-12-05: `MaintenanceOptInServerTests.SequenceIdsAdvanceAndCanBeRepeated` fixed; it was not ordering.**
  The class connected under the suite's default protocol (RESP2) and then sent push frames, which a RESP2
  connection reads as an unsolicited reply ("A reply arrived with no operation pending") and drops; the replay
  then reached nobody. net481 lost that race every time, net10 usually won it. The three sending tests now
  connect RESP3 with the client's own opt-in off, and the replay waits a round trip so the race cannot hide it.
- **2026-12-05: a renamed `MULTI`/`EXEC`/`UNWATCH` is honoured.** They were pre-built frames that ignored the command
  map (left open by the Twemproxy entry below); `CommandMap.GetTransactionFrame` now builds them once per map, and a
  map that disables `UNWATCH` skips it. Pinned in `RespTransactionTests`.
- **2026-12-05: abandoned connects let go.** A timed-out attempt in the default (async) mode kept its socket in
  SYN-SENT until the OS gave up; the connect token now disposes the socket, as the dedicated-thread path did, which
  also releases a stalled TLS handshake. The handshake and the configuration-channel subscribe honour their token by
  closing the not-yet-published connection, so a silent server is hung up on at the connect timeout rather than
  after every request's own. `PrepareRunAsync` lost a token nothing passed. Pinned by `ConnectAbandonTests`.
- **2026-12-05: `Proxy.Twemproxy` works (D8).** Verified against a real twemproxy: a new `twemproxy` compose
  service (0.5.0, port 7016, in front of 6379), which Ubuntu CI starts with the rest; Windows/WSL skips.
  #3428 restored the two missing v3 behaviours: transactions refused at creation (MULTI/EXEC/DISCARD were
  fixed frames that never consulted the command map) and cross-slot multi-key commands refused
  (`RespTopology.RefusesCrossSlot`). #3430 made `CommandMap.Twemproxy` an include list taken from
  twemproxy 0.5.0's parser, so anything newer is refused client-side instead of costing a reconnect;
  `ROLE` had been allowed, which would have dropped a multi-endpoint twemproxy connection. Pinned by
  `TwemproxyTests`. Still open, and not twemproxy-specific: a command map that *renames* MULTI/EXEC is
  ignored by the same fixed frames.
- **2026-12-04: #3425** — group methods forward their `CancellationToken` through every private core:
  geo search/search-and-store, `Bitmaps.FieldAsync`, `Keys.SortAsync`/`SortAndStoreAsync`,
  `VectorSets.SimilaritySearchAsync`, and the list push and multi-key pop methods all dropped it. Pinned by
  `CancellationForwardingTests`. The connection-path leftovers are under Pending.
- **2026-12-04: ledger refresh.** Closed since 2026-11-17 and removed above: the Windows-red
  `ServerTakesPrecendenceOverSnapshot` (#3360: a declined dial no longer overwrites the endpoint's last
  fault), the #3333 drift (#3359), the #3353 port (#3407), and the `RequestBufferPool` coverage debt
  (#3416). Twemproxy moved from Pending to Decisions (D8).
- **Late November / December, shipped in order:** the **main 3.5.0 absorption** (#3399, #3403-#3415:
  pub/sub channel slots, overlapping-restore de-dup, ack-driven retirement and heartbeat subscribe retry,
  non-blocking sentinel recovery and replica reconcile, LOADING-replica reroute, `ReauthenticateAsync`,
  Redis 8.12 commands, the 3.5.0 API surface); #3401 the generated scripts/functions design; #3398 the
  NOSCRIPT retry built from the rendered EVALSHA; #3404 transactions honour replica preference and profile
  as EXEC; #3405 retry-transaction proxy tasks; #3416 `RequestBufferPool` honoured for request staging,
  request hashes computed once; #3417 the two Debug-only test failures; #3419 integer holes on C# 10-12;
  #3421 a sync unsubscribe no longer waits behind an in-flight subscribe; #3422/#3423
  `RespRequestBuilder.Holder`, to carry a part-built request across an `await`.
- **2026-11-17: ledger refresh.** Closed since 2026-10-13 and removed above, the headline being the
  **method-replaying decorators are gone** (#3338 + the tx-retry work): `KeyPrefixed*` (~4,100 lines of
  member-by-member tests with them), `RetryDatabase`, `RetryTransaction`, the `[AutoDatabase]` generator and
  `CapturedArgs` are deleted; `WithKeyPrefix`/`WithRetry` re-context onto the executor chain, retrying
  transactions replay frames per attempt (`RespRetryTransactionExecutor`) and now carry `asyncState`, and
  `MultiGroupDatabase` is a slim `RedisDatabase` over `RespGroupExecutor`. The stale `RetryDatabase`/
  `RespRetryExecutor` comments went with the files.
- **November, shipped in order:** #3349 cache hits reuse the deserialized result for provably-shareable
  types (with #3350's per-key removal notifications folded into its branch) — the HybridCache enablers;
  #3338 decorators onto the context/executor core; #3354 per-command cache serve/store flags and
  `CachePolicy.Storage = External`; #3355 intent-merge of `main` to 3.4.31 (MOVING drain hold, CLUSTER
  SLOT-STATS, keyed routing tests, SER1xx experiment block); #3356 overload minimalism (`SortedSetRange`,
  `Expiration` on RESTORE, `GeoCenter`; audit and outcome in `notes/api-surface/overload-audit.md`).
- **2026-11-03: independent v3 → v4 behaviour audit** for release notes: `notes/v3-v4-behaviour-audit.md`.
  Empirical headline: both branches' full suites, same server, fail on exactly the same tests; v4 runs
  ~1,270 more, all new coverage. Its "known gaps" and "test-coverage debts" are folded into Pending above.
- **2026-10-30: ASK re-sends drop the `CLIENT CACHING` prefix and `ASKING` is exempt from the sequence
  check** (4744cfc7) — the two one-shot server flags cannot be ordered so both survive; the redirect wins,
  the cache refuses the prefix-dropped reply (`RefusedUntracked`). `design/command-flow.md` has the detail.
- **2026-10-29: high-integrity mode restored** (`ConfigurationOptions.HighIntegrity`, lost with the old
  core): `ECHO <counter>` behind every checked command at the `Stage` choke point, reply held until the
  check validates, `ResponseIntegrityFailure` on mismatch. After the look-ahead + staged-write mitigation
  (9106f4ce, 91810686): allocation per op equal to mode-off, RSS at baseline; cost of the mode is −5%
  sequential, −18…−26% at high concurrency — the rest is the mode itself (twice the frames each way).
  Mechanism and tests: `design/command-flow.md`, `RespSequenceCheckTests`, `HighIntegrityWireTests`.
- `v4` branched 2026-10-06 from `marc/v4-core-operation`; packages compute as `4.0.N-alpha` (latest
  4.0.196-alpha, 2026-12-04), assembly version `4.0.0.0`. `main` drift: none (the 3.5.0 absorption covered
  through #3396, then #3429 and #3433; the rev-list count overstates since the squashed intent-ports). CI at the branch head
  75992dad (#3425): green on Ubuntu and Windows, after one re-run of a flake (see Watch).
