---
name: engine-concurrency
description: Use when adding, reviewing, or debugging parallelism in ArcadeDB engine or server code - covers the dedicated thread pool inventory and sizing, saturation policy, lock-free read patterns, locking rules, Micrometer pool metrics, and the checklist a new pool must satisfy. Also use when deciding where to submit forked work, or when investigating pool saturation (caller_run_fallbacks).
---

# Engine Concurrency and Parallelism

**Core principle:** ArcadeDB avoids the JDK common ForkJoinPool (`ForkJoinPool.commonPool()`) for engine-internal parallelism. The common pool is shared with user-supplied code (Gremlin, Polyglot, custom SQL functions, application JVM) and JDK internals (parallel GC, reference handler), so long-running engine work submitted there starves user code and JDK housekeeping. Engine code that needs parallelism submits to one of the dedicated pools below; the rule is documented at the head of `com.arcadedb.query.QueryEngineManager`'s class Javadoc.

**Existing JDK-common-pool callers** (tagged in source with `NOTE (concurrency)` comments referencing the rule, will migrate as workloads justify it):
- `GraphBatch.parallelSort` (`engine/...graph/GraphBatch.java`)

The list is enforced by `NoCommonForkJoinPoolCensusTest` (census module): a new caller fails that test, and a migrated one
fails its `stale` check until its entry is removed.

`ArcadeStateMachine.notifyInstallSnapshotFromLeader` was on this list until issue #6202 gave it a dedicated
single-worker executor (`arcadedb-raft-snapshot-install`); a follower snapshot install is a full database
download, i.e. the longest-running thing the HA layer does, and it no longer parks a common-pool worker for it.

## Dedicated thread pools

| Pool | Module | Purpose | Sizing | Saturation policy |
|---|---|---|---|---|
| `QueryEngineManager` JVM-wide pool | `engine` | Query-time parallelism: graph algorithms (`parallelForRange`), parallel index scans, anything that forks query work | `arcadedb.queryParallelismPoolThreads` (default `max(2, CPU)`) | Bounded queue (`arcadedb.queryParallelismQueueSize`, default 1024), caller-runs rejection, throttled WARNING (60s window) |
| `SparseVectorScoringPool` | `engine` | Reserved for per-segment parallel scoring of `LSM_SPARSE_VECTOR` top-K (dispatch wiring deferred to issue #4085) | `arcadedb.sparseVectorScoringPoolThreads` (default `max(2, CPU)`), 1024 queue; lazy-init via Holder idiom | Bounded queue, caller-runs, throttled WARNING |
| `ParallelScanProducerPool` | `engine` | The BLOCKING producer tasks of a parallel bucket scan (`FetchFromTypeExecutionStep.syncPullParallel`) | `arcadedb.parallelScanProducerPoolThreads` (default `max(2, CPU)`) | **Deviation:** unbounded queue and NO caller-runs - caller-runs on a blocking producer is the #4948 self-deadlock. Back-pressure comes from each query's bounded RESULT queue; `queue_depth` is the saturation signal |
| `AsyncCommandPool` | `engine` | Commands dispatched with `awaitResponse=false` that parse to DDL, which cannot run on an async worker (#6303 item 3) | `arcadedb.asyncCommandPoolThreads` (default `max(2, CPU)`), `arcadedb.asyncCommandQueueSize` (default 1024) | Bounded queue, caller-runs **even on a shut-down pool** (there is no future to cancel and the submitter has already counted the command as in flight), throttled WARNING |
| `ColumnarApplyPool` | `engine` | Apply passes of the COLUMNAR (columnar faceting) indexes: re-reading committed pages into the projection, at most one pass per database at a time. Also owns the JVM-wide daemon ticker `ArcadeDB-ColumnarTicker` that calls every tick registered via `register(Runnable, LongSupplier intervalMs)` when its own interval (per database `arcadedb.columnar.applyInterval`, read at each check; 10 ms base period) has elapsed | `arcadedb.columnar.applyThreads` (default 2), read once at lazy init (Holder idiom) | **Deviation:** unbounded queue and NO caller-runs - the submitters are the ticker or a finishing pass, never a user thread, and caller-runs would run a page re-read on a commit or Raft apply thread. Back-pressure is at most one queued pass per database; `queue_depth` is the saturation signal (`pool=columnar_apply`) |
| `PeriodicJobPool` | `engine` | The statements of the background jobs of `apoc.periodic.submit/repeat/countdown` (issue #14009), run as the user that submitted them. One JVM-wide daemon timer thread (`ArcadeDB-PeriodicJobTimer`, exists only while a job waits) only HANDS a due job to this pool; the next run of a repeating job is scheduled by the run that ended, so a job is never queued twice | `arcadedb.opencypher.periodic.jobThreads` (default 2), read once at lazy init; jobs capped per database by `arcadedb.opencypher.periodic.maxJobs` (default 100), rate/delay floor `arcadedb.opencypher.periodic.minRateSeconds` (default 1) | **Deviation:** unbounded queue and NO caller-runs - the submitter is the timer thread, and caller-runs would run a user statement on it and stop every other job. Back-pressure is structural (one queued run per job, capped jobs); `queue_depth` is the saturation signal (`pool=periodic_job`). Jobs are cancelled on database close (`DB_CLOSING` callback) |
| `ScriptDeadlineWatch` | `engine` | Notices that the statement a JavaScript library function or trigger runs for is past its deadline. It only decides: the interruption, which waits for the script to unwind, runs on a short-lived `ArcadeDB-ScriptTermination` thread | 1 daemon thread `ArcadeDB-ScriptDeadline`, JVM-wide, a look at the watched scripts every 50 ms and only while there is one; ends after 60 s idle | n/a: a set of the running scripts, at most one look scheduled |
| `ColumnarMaintenancePool` | `engine` | Flush, merge, dictionary compaction, rank-view rebuild and background rebuild of the COLUMNAR indexes, and the background rebuild of a COLUMNAR hierarchy view (`HierarchyManager`: its file watcher, run on the apply pool, only queues it), apart from the apply pool so a long merge or an O(tags) rebuild never delays apply | `arcadedb.columnar.maintenanceThreads` (default 2), read once at lazy init | **Deviation:** unbounded queue and NO caller-runs, same argument (a merge on a commit thread is the failure). Back-pressure is at most one of flush, merge or dictionary compaction per projection, and at most one queued rebuild per hierarchy; `queue_depth` is the saturation signal (`pool=columnar_maintenance`) |
| `DatabaseAsyncExecutor` | `engine` | Per-database async ops (background scheduled tasks, async commit) | `arcadedb.asyncWorkerThreads` (default `CPU - 1`, min 1) | Bounded queue (`arcadedb.asyncOperationsQueueSize`, default 1024) |
| `PageManagerFlushThread` | `engine` | Dedicated single thread for paginated-component page writes | 1 thread | Backpressure via `arcadedb.maxRAMForPageRamUsageInMB` |
| `TransactionManager.HousekeepingScheduler` | `engine` | Periodic WAL housekeeping (rotation, idle WAL release, drop of retired WAL files) of EVERY database of the JVM, one fixed-delay task per database (issue #10234; it used to be a `java.util.Timer` thread per database) | 2 daemon threads `ArcadeDB WAL Housekeeping-N`, JVM-wide, lazy (Holder idiom) | n/a: a fixed-delay task per open database, removed on cancel; a slow pass delays only the next pass of the same database while the other thread serves the rest. Never shut down (daemon threads) and not wired to Micrometer: a pass over 10 s logs a WARNING, over one period a FINE line; measured at about 1 us per database per tick |
| `VectorInactivityScheduler` | `engine` | The inactivity windows of EVERY `LSM_VECTOR` index of the JVM, one delayed task per index with pending writes (issue #15591; it used to be a `java.util.Timer` thread per index). It only decides: a large graph goes to the index's async rebuild thread, a small one is built on a short-lived `VectorIndex-InactivityRebuild-<index>` thread, started only once the JVM-wide rebuild permit is held, so there are never more of those than permits | 2 daemon threads `ArcadeDB Vector Inactivity-N`, JVM-wide, lazy (Holder idiom) | n/a: at most one queued task per index, removed on cancel. A busy permit arms the index for another window, nothing waits. Never shut down (daemon threads) and not wired to Micrometer: a task only reads a few counters and builds nothing |
| Budget cleaners (`QueryHeapTracker`, `ScanReadAheadBudget`, `FacetCollectStep`) | `engine` | Give back what an abandoned, never-closed object still holds once it is unreachable: the query heap budget, the scan read-ahead budget, and a FACETS result set's memory reservations and projection snapshots (logged at WARNING) | One `java.lang.ref.Cleaner` daemon thread each (`ArcadeDB-FacetQuery-Cleaner` for the facets), JVM-wide; a FACETS step registers only once it opens and deregisters on close | n/a: not a pool. An action runs only for an object the GC found unreachable; it must not refer to the object, and it checks-and-releases under one lock so it never races a close |
| `TimeSeriesEngine` pool | `engine` | The per-shard work of one time-series type: batch appends outside a transaction, sealed-store aggregates, integrity checks. One pool per type, never shared: callers hold compaction locks while they wait for shard tasks, and closing a type waits for its own pool to terminate | the type's shard count; threads `ArcadeDB-TS-Shard-<type>-N` start on demand and end after 60 s idle (issue #15590), releasing their `DatabaseContext` as they end | Unbounded queue, no rejection: a caller queues at most one task per shard and waits for them |
| `BackupScheduler` | `server` | Cron-style backup jobs | scheduled executor | n/a |
| `MaterializedViewScheduler` | `engine` | Cron-style MV refresh, the further passes a committer hands off (#11464), and the work a transaction owes at its end (the refresh of a continuous aggregate) when it is rolled back by a thread that must not run it: an HTTP session ended by the idle sweep, `terminate transaction` or a user change, or a rollback inside a terminated statement (#13430, `LocalSchema.runOwedInBackground`) | 1 daemon thread per database, created on demand | n/a: unbounded queue, shut down with the database. Work accepted and then dropped by the shutdown does not run |
| Raft HA pools | `ha-raft` | Leader election, log replication | configurable in Raft conf | n/a |
| `ArcadeStateMachine.snapshotInstallExecutor` | `ha-raft` | Leader-initiated follower snapshot install, off the Ratis state-machine thread | 1 worker, 16-deep queue (Ratis serialises installs per division) | Abort, turned into a failed future so Ratis retries - never caller-runs, which would put the download back on the Ratis thread |
| `PendingIndexRebuildRecovery` | `ha-raft` | The leader creates again the indexes a `TRUNCATE TYPE` dropped and did not create again (issue #14339): once it is READY after an election, for the open databases, and at the open of a database on the leader. Through the replicated schema, checking before each index that it still leads in the term the run started in and that the database is open and not being replaced, and that the node is not shutting down (#15797) | 1 daemon thread `arcadedb-pending-index-rebuild` per state machine, created on demand, ended after 30 s idle | **Deviation:** not a `DedicatedThreadPool` (caller-runs would run a build on a Ratis callback or an opening thread) and not the `lifecycleExecutor` (a long build would hold up the snapshot downloads queued there). Unbounded queue, coalesced: at most one queued run per open database (`tasks.coalesced`) and one per election; `pool=pending_index_rebuild`. Shut down and waited for by `ArcadeStateMachine.close()` |
| `IndexWarmUpScheduler` | `engine` | Warms, in the background, the vector indexes a schema reload re-created cold (issue #10021): a debounced daemon thread that exists only while there is work, one index at a time | 1 thread per `LocalSchema`, `arcadedb.vectorIndex.warmUpAfterSchemaReloadDelayMs` debounce (default 1 s, -1 off) | **Deviation:** not a `DedicatedThreadPool`, whose caller-runs saturation would run the load on the Ratis apply thread this work is moved off. A newer request replaces a waiting one and abandons the rest of a running batch, so nothing queues; `close()` interrupts and joins for at most 5 s |
| `ServerSecurity.permissionsRefreshExecutor` | `server` | Re-deriving the cached per-database permissions after a group document arrives over HA replication, off the Raft state-machine apply thread (issue #7510) | core 0 (an idle server carries no thread) / max 1, 30 s keep-alive, 1-deep queue | **Drop**, logged at `FINE` - and that is coalescing, not loss: the task reads the group document when it RUNS, and the new document is published before the submit, so the one already queued covers every change dropped behind it |
| `ServerSecurity.userRemovalExecutor` | `server` | Stopping the statements and background jobs of the users a replicated or reloaded document removed, off the Raft state-machine apply thread | core 0 (an idle server carries no thread) / max 1, 30 s keep-alive | **Deviation:** unbounded queue and NO caller-runs - caller-runs would put the work back on the apply thread, and there is one small task per change that removes a user. Dropped after `stopService()` |
| `QueryWarmUp` | `server` | Warms the query stack once the server is `ONLINE` - a SQL parse, `SELECT 1` and `RETURN 1` on an open database - so the first client request does not pay for loading it (issue #10218) | 1 daemon thread `ArcadeDB Query Warm-Up` at `MIN_PRIORITY`, started once and ended when done; `arcadedb.server.queryWarmUp` (default on) | n/a: runs once |
| Undertow IO + worker | `server` | HTTP request handling | hardcoded 500 worker threads | Undertow built-in |
| `ServerMonitor` | `server` | Periodic metric collection | scheduled executor | n/a |

## Lock-free read patterns

Used on the read hot paths:

- `AtomicReference<T[]>` swaps for the current snapshot of immutable artifacts. Example: `PaginatedSparseVectorEngine.segments` is an `AtomicReference<PaginatedSegmentReader[]>`; readers grab the snapshot at query start and stay on it for the whole query, while flush/compaction publishes a new array atomically.
- Per-dim `ConcurrentSkipListMap` / per-key `ConcurrentHashMap` for live mutable state. Example: `Memtable.postings` is `ConcurrentHashMap<Integer, ConcurrentSkipListMap<RID, Float>>` - lock-free `put`, weakly-consistent ordered iteration during flush.
- `AtomicLong` version probes for O(1) "has this changed since I last looked?" gates. Example: `FileManager.modificationCount` bumps on every `registerFile` / `dropFile`; `PaginatedSparseVectorEngine.refreshSegmentsFromFileManager` reads it on every `topK` and short-circuits without walking the file list when unchanged.
- Sealed segments are immutable after `b.finish()`; multiple readers share file handles via `PaginatedComponent`'s page cache without per-segment locks.

## Locks

Used sparingly, only for publish-side serialization:

- `ReentrantLock` per engine instance for the publish-side mutex. Example: `PaginatedSparseVectorEngine.mutatorLock` orders flush + compaction segment-array publications so a query never sees an inconsistent intermediate state. Readers do not take this lock - they read the `AtomicReference` snapshot.
- `PageManager`'s per-page latches for read/write coordination on mutable pages.
- HA replication uses `database.getWrappedDatabaseInstance().runWithCompactionReplication(...)` recording sessions; the recording itself is single-threaded per session and the resulting `SCHEMA_ENTRY` ships atomically.

## Metrics (Micrometer)

- `PoolMetrics` MeterBinder registers seven gauges per pool with a `pool=<name>` tag: `size`, `active`, `queue_depth`, `queue_capacity_remaining`, `completed_tasks`, `caller_run_fallbacks`, `reclaimed`.
- Studio surfaces these via the "Executor Pools" card on the Server tab (live numbers).
- A sustained non-zero `caller_run_fallbacks` indicates pool saturation; the engine logs a throttled WARNING the first time and at most once per 60 s afterward.
- `reclaimed` is NOT a fault signal and is not warned about: it counts queued tasks a caller about to wait for them ran itself (`runQueuedTaskOnCaller`, issue #6568). It says the pool was busy, where `caller_run_fallbacks` says it was full.

## The shared base: `com.arcadedb.utility.DedicatedThreadPool`

The four JVM-wide pools above all extend it (issue #6324, item 4). It owns the `ThreadPoolExecutor` construction, the
`PoolStats` record the metrics binder reads, and the caller-runs rejection policy with its throttled saturation
WARNING - all three of which used to exist as four near-identical copies whose wording had already drifted apart.

What a subclass supplies to `super(...)`: the thread-name prefix, the thread count (`autoSizeThreads(configured)` is
the shared "explicit setting, else cores, floor 2"), the queue capacity (`queueSizeOrDefault`, or `UNBOUNDED_QUEUE`), a
`SaturationPolicy`, a `WorkerFactory` (`DedicatedThreadPool::plainWorker`, or a lambda that sets a per-worker
thread-local or subclasses `Thread` so the pool's threads are recognizable by type), the sentence the pool names itself
by in its warning, what the caller-runs fallback costs ITS callers, and the settings the warning tells the operator to
raise.

The constructor refuses the two combinations that cannot mean anything: an unbounded queue with a rejection policy
(it never rejects) and a bounded queue with `SaturationPolicy.NONE` (it must say what happens to a task it refuses).
That is the checklist below being enforced rather than remembered.

Each pool's REASONS stay in its own class javadoc - why blocking producers may not share a pool with non-blocking
compute, why dispatched DDL cannot run on an async worker, why a sparse-vector fan-out must not nest.

## Waiting for a task on a pool your thread may itself be running on (#6568)

**Never park on it. Reclaim it.**

The caller-runs saturation policy is routinely mistaken for the deadlock guarantee here, and it is not one: it fires
only when the queue is **full**. A queue with a thousand free slots accepts the task, parks the submitter, and the
deadlock is that both workers and submitters are now parked on tasks nobody is left to run. Every blocking fan-out has
that shape by construction as soon as two of them nest, and the failure presents as a lane timeout with no failing
assertion - which is how #6568 arrived, as a wedged `ParallelScanSafetyTest`.

- `DedicatedThreadPool.runQueuedTaskOnCaller(task)` takes a task the queue accepted but no worker has started back out
  and runs it on the calling thread. `ThreadPoolExecutor.remove` succeeding is the proof no worker has it, so it runs
  exactly once. It counts into `PoolStats.reclaimedTasks()` (and, like a caller-runs fallback, NOT into
  `completedTasks` - no pool thread ran it).
- It runs the task through `runRejectedTask`, the same hook a caller-runs rejection uses, so a reclaim and a fallback
  are the same execution for every pool. That is what a subclass override has to be able to rely on: `AsyncCommandPool`
  marks the borrowed thread as one of its own there, and the async barrier reads that mark to avoid waiting for the
  command it is itself running. A new override on that hook must therefore be correct for BOTH paths.
- `GraphAlgorithms.awaitFutures(futures, count[, pool])` is the ready-made reclaiming wait, and is what
  `parallelForRange`, `GAVFusedChainOperator` and `PartitionedTriangleOp` use. Prefer it over a bare `Future.get()`
  loop for anything submitted to a `DedicatedThreadPool`.
- "The caller runs chunk 0 itself" (`parallelForRange`, `PartitionedTriangleOp`) is a latency optimisation, not the
  liveness argument. It does not stop chunks 1..N-1 from queueing behind parked workers.
- The other shape that is safe is refusing to nest at all, as `SparseVectorScoringPool.isPoolThread()` does. Use it
  when the nested fan-out has no value; use the reclaiming wait when it does.
- A reclaimed task runs with the CALLER's thread-locals (`DatabaseContext`, transaction, principal). That is the same
  exposure caller-runs already has, so nothing on a caller-runs pool may depend on running on a worker thread.

## When adding new parallelism to engine code

1. Pick the right home pool (`QueryEngineManager` for query-time, `SparseVectorScoringPool` if scoping to sparse vectors, etc.). If none fits, justify a new pool and add a `PoolMetrics` binding for it.
2. Extend `DedicatedThreadPool` rather than building a `ThreadPoolExecutor` by hand. It gives points 2-3 below by construction.
3. Bounded queue + caller-runs rejection so the system degrades to single-threaded under load instead of throwing `RejectedExecutionException` to callers. A deviation (as `ParallelScanProducerPool` has) must be argued in the class javadoc.
4. Throttled WARNING on saturation (60-second window, `WARN_THROTTLE_INTERVAL_MS`) so operators notice without getting spammed.
5. Wire the pool into `PoolMetrics` so the Studio "Executor Pools" card shows it.
6. If using the JDK common ForkJoinPool is unavoidable in the short term, tag the call site with a `NOTE (concurrency)` comment pointing at this skill so the migration stays tracked.
7. If the submitting thread then WAITS for what it submitted, wait with `GraphAlgorithms.awaitFutures` (or reclaim by hand) rather than `Future.get()`. See the #6568 section above - the caller-runs policy is not the guarantee.
8. Parallelising openCypher PLAN steps specifically: read `com.arcadedb.database.DeferredExistenceChecks` first. Its
   scope is keyed on `DatabaseContext`, so it holds because a nested plan (a `CALL` subquery, a `FOREACH` body, a
   UNION branch) runs on the thread of the statement that drove it. Move one onto another thread and it finds no
   scope and validates eagerly - the pre-#7945 behaviour, so a `MERGE ... SET` upsert against a `NOT NULL`
   constraint starts failing again rather than corrupting anything. It fails silently in the sense that nothing
   logs it; `CypherWriteConstraintRegressionTest.ExistenceConstraintWithSet` is what trips.
