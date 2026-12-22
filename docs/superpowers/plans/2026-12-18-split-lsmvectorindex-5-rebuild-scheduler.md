# Split LSMVectorIndex, step 5: rebuild scheduling, async, search-started and inactivity builds, permits - Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Move the code that starts and stops the background graph builds of a vector index (the async rebuild and its thread, the build a search hands to a thread of its own, the inactivity timer and its small-graph build, the permit waits of those threads, and the dispatch of a rebuild before a search) out of `LSMVectorIndex` into one class, `VectorRebuildScheduler`, with no change in behavior (step 5 of #15592).

**Architecture:** `VectorRebuildScheduler` is a package-private final class owned by the index (`private final` field, assigned right after `rebuildPolicy` in both constructors). It owns the nine fields of this group, holds `private final LSMVectorIndex index`, and reaches the index only through methods. It never takes `graphBuildLock` or the index lock: every method that does (the search ownership protocol, the persisted-graph decision of the async rebuild, the build itself) stays in the index and is called. The instance monitor stays the index's: each moved `synchronized` method becomes `synchronized (index) { ... }`. The JVM-wide permit and the small-build budget stay static on the index (spec note 5). Pin tests first (Task 1), then encapsulation (Task 2), then the move (Task 3), so `git diff --color-moved` shows the move; Task 4 is the whole-branch check.

**Tech Stack:** Java 21, JUnit 5, AssertJ, Awaitility, jvector.

**Spec:** `docs/superpowers/specs/2026-12-17-split-lsmvectorindex-design.md` (step 5, note 5, "How the classes fit together", "Lock order to preserve", "Easy to break without noticing", "Each PR", the Risks row on lock order). Model: `docs/superpowers/plans/2026-12-18-split-lsmvectorindex-4-rebuild-policy.md` (PR #15690, `VectorRebuildPolicy`).

## Global Constraints

- No change to behavior, file formats, the replication protocol, settings, metrics, the keys and values of `getStats()` (a `HashMap`, so no order to keep), log texts and levels, thread names, daemon flags, or public API.
- No change to locking. Lock order stays: rebuild permit, then `graphBuildLock`, then the index lock; never ask for a permit while holding `graphBuildLock`. The new class contains no `graphBuildLock`, `searchRebuildPublished`, `lock.readLock()` or `lock.writeLock()` acquisition, and no `synchronized` method modifier: only `synchronized (index)` blocks, one per method that is `synchronized` today.
- Every `LogManager.instance().log(this, ...)` in the moved code becomes `log(index, ...)` (15 calls), so the logger stays `com.arcadedb.index.vector.LSMVectorIndex`. `this` inside `InactivityTask` and `this::runInactivityBuild` stay as they are: they name the task and the scheduler's own method, not a logger.
- Thread names stay byte-identical: `"VectorIndex-AsyncRebuild-" + name`, `"VectorIndex-SearchBuild-" + name`, `"VectorIndex-InactivityRebuild-" + name`, all daemon. `getStats()` keys stay: `asyncRebuildInProgress`, `backgroundMaintenanceSuspensions` (written by the scheduler), `searchRebuildsQueuedForPermit`, `searchRebuildsWithoutPermit`, `smallRebuildsOverBudget` (counters bumped through `index.metrics()`, reported by `LSMVectorIndexMetrics` unchanged).
- `releaseBackgroundResources()` stays in the index and keeps its order exactly: `valid = false`, timer (`rebuildScheduler.cancelInactivityRebuildTimer()`), ledger (`deltaBuffer.closeDeltaPayloadAccount()`), pool (inline, unchanged), async thread (`rebuildScheduler.stopAsyncRebuildThread()`), search thread (`rebuildScheduler.stopSearchBuildThread()`), then the rest unchanged.
- The moved code reaches the index through methods, never its instance fields. The statics it reads (`REBUILD_SEMAPHORE`, `MAX_CONCURRENT_REBUILDS`, `ASYNC_REBUILD_MIN_GRAPH_SIZE`, `chargeSmallRebuildBudget`, `releaseSmallRebuildBudget`, `guardedWaitSliceNanos`) are prefixed `LSMVectorIndex.`, as step 4 did for `ASYNC_REBUILD_MIN_GRAPH_SIZE`.
- No new allocation on the search, insert or commit path; no new interface; `VectorRebuildScheduler` is `final`. Method references keep their allocation site (`this::graphNotYetMaterialised`, `rebuildPolicy::smallGraphRebuildIsDue`, `this::runInactivityBuild`).
- A read of the graph keeps its count: `rebuildGraphBeforeSearch` reads `graphIndex` twice today (`graphIndex == null || graphIndex.size() < ...`) and keeps two `index.getGraphIndex()` calls (see open question 5); `boundDeltaScanBeforeApproximateSearch` reads it once into a local and keeps that.
- Method names, comments and Javadoc are kept. A Javadoc `{@link #x}` to a member that ends up in the other class becomes `{@link LSMVectorIndex#x}` or `{@link VectorRebuildScheduler#x}`; the five links of `VectorRebuildPolicy` to `LSMVectorIndex#rebuildGraphBeforeSearch()` / `#startAsyncGraphRebuild()` follow the move.
- Tests: extend the existing frameworks (`TestHelper`, the `SearchRebuildAdmission` fixture of `VectorBuildMemoryTest`), `@Tag("vector")` on every test class or nested class that waits on a background rebuild, AssertJ `assertThat(...)`, `final` on parameters and locals, no braces around single statements, imports instead of fully qualified names, no Claude author. Never assert on wall-clock elapsed time; Awaitility `atMost` is a convergence bound and `@Timeout` a hang detector only. No hand-picked ports (none needed). No reflection in new tests past Task 2.
- TDD: Task 1's tests pass on the unchanged code and are each proven by a named mutation before any production line changes.
- Only this group changes. Nothing else in `LSMVectorIndex` is moved, renamed or reformatted. No em dash characters in code, comments, commits or the PR body.
- Line numbers below are for `main` at `77e9ced108`; find members by name.
- Maven runs offline, `-am` for module subsets, never `mvn install`, never `-Dtest='!Foo'` (use `-DexcludedGroups`). Restore a mutated file with `cp` from a backup, never `git checkout`. `$WS` is this plan's workspace directory (`.superpowers/sdd/<plan>/`).

## Inventory

Moves = goes to `VectorRebuildScheduler` in Task 3. Stays = stays in the index, with the reason.

**Fields that move (9), all private:**

| Field (line) | Readers and writers outside the group today |
|---|---|
| `asyncRebuildThread` (441) | `releaseBackgroundResources` 13267, 13285; `LSMVectorIndexRebuildTest` 755 (reflection) |
| `asyncRebuildInProgress` (442) | `releaseBackgroundResources` 13286, `getStats` 13465; `LSMVectorIndexRebuildTest` 758 (reflection) |
| `searchBuildThread` (445) | `releaseBackgroundResources` 13292 |
| `inactivityRebuildTask` (613) | none outside the inactivity methods |
| `inactivityBuildRunning` (616), `inactivityWindowEndedDuringBuild` (622), `beforeInactivityBuildForTest` (625) | none |
| `lastMutationNanos` (638) | none |
| `backgroundMaintenanceSuspensions` (647) | `getStats` 13502, `suspendBackgroundMaintenance` 14991, `resumeBackgroundMaintenance` 15002 |

The comment block of 438-440 moves with the first three fields; `lastGraphBuildCacheSize` (446-448) sits between them and stays.

**Methods that move:**

| Method (line) | Today | After | Callers outside the group today |
|---|---|---|---|
| `rebuildGraphBeforeSearch(WorkGuard)` (5619) | private | package | search paths 9011, 9642, 10811 |
| `boundDeltaScanBeforeApproximateSearch()` (5676) | private | package | approximate search 10515 |
| `startAsyncGraphRebuild()` (5767) | private synchronized | package, `synchronized (index)` block | `reuseStalePrefixGraph` 3178; `VectorBuildMemoryTest` 323, 433, 1642 (reflection) |
| `buildGraphForSearch(BooleanSupplier, boolean, WorkGuard)` (5976) | private | package | `ensureGraphAvailable` 2269, `buildGraphFromScratchAsSoleOwner` 5895 |
| `awaitSearchBuild(CountDownLatch, WorkGuard)` (6074) | private | private | none |
| `buildGraphFromScratchUnderRebuildPermit(int, BooleanSupplier)` (6166) | private | private | none |
| `suspendBackgroundMaintenance()` (14990), `resumeBackgroundMaintenance()` (15001) | public `@Override` | body moves to package methods of the same name; the index keeps the public override, its Javadoc, and a one-line delegate | `IndexInternal`, `IndexMaintenanceSuspension`, tests |
| `scheduleInactivityRebuild()` (15031) | private | package | 3179, 11224, 11362, 11880, 12121, 14750, `resumeBackgroundMaintenance` |
| `armInactivityRebuild(long)` (15044) | private synchronized | private, `synchronized (index)` block | none |
| `InactivityTask` (15066) | private final inner class | private final inner class of the scheduler | none |
| `logInactivityRebuildError(Throwable)` (15080) | private | private | none |
| `disarmInactivityRebuild(InactivityTask)` (15092) | private synchronized | private, `synchronized (index)` block | none |
| `runInactivityRebuild(InactivityTask)` (15102) | private | private | none |
| `leaveToRunningInactivityBuild(int)` (15173) | private synchronized | private, `synchronized (index)` block | none |
| `endInactivityBuild()` (15182) | private synchronized | private, `synchronized (index)` block | none |
| `startInactivityBuild()` (15199), `runInactivityBuild()` (15228) | private | private | none |
| `inactivityWindowEndedDuringBuildForTest()` (15253), `armedInactivityTaskForTest()` (15258), `setBeforeInactivityBuildForTest(Runnable)` (15262) | package | package | `VectorInactivitySchedulerTest` |
| `isInactivityRebuildArmed()` (15267) | public | body moves to a package method; the index keeps the public method and a one-line delegate | `DatabaseLifecycleBackgroundThreadsTest`, `VectorInactivitySchedulerTest`, `VectorRebuildLifecycleTest` |
| `cancelInactivityRebuildTimer()` (15274) | private synchronized | package, `synchronized (index)` block | build publish 4953 (under the index write lock), `onSuperseded` 13199, `releaseBackgroundResources` 13215 |
| Task 2's `stopAsyncRebuildThread()`, `stopSearchBuildThread()`, `populateSchedulerStats(Map<String, Long>)`, `installAsyncRebuildThreadForTest(Thread)` | new | package | see Task 2 |

The moved blocks: 438-445 (`lastGraphBuildCacheSize` starts at 446 and stays); 611-647; 5602-5688; 5758-5871; 5945-6088; 6116-6221; the bodies of 14975-15015; 15017-15281 minus the public `isInactivityRebuildArmed` shell; Task 2's extractions of 13266-13304. About 830 lines leave the index; the new class is about 900 with its header. Expect the index at roughly 14,500 lines.

**`synchronized` methods today and how each is rewritten.** Six move and become `synchronized (index) { <unchanged body> }` with the same signature minus the modifier: `startAsyncGraphRebuild`, `armInactivityRebuild`, `disarmInactivityRebuild`, `leaveToRunningInactivityBuild`, `endInactivityBuild`, `cancelInactivityRebuildTimer`. Two stay in the index with their modifier untouched: `getOrCreateGraphBuildPool` (3481) and `onSuperseded` (13197). All eight keep locking the one monitor, the index instance. `endInactivityBuild` calls `cancelInactivityRebuildTimer` and `armInactivityRebuild` while holding the monitor, and `onSuperseded` calls `cancelInactivityRebuildTimer`: reentrant on the same object, as today.

**Members deliberately left in the index:**

| Member | Why it stays |
|---|---|
| `REBUILD_SEMAPHORE`, `MAX_CONCURRENT_REBUILDS` (180-182), `rebuildSemaphoreForTesting`, `acquireAllRebuildPermitsForTest`, `releaseAllRebuildPermitsForTest` | spec note 5: static, JVM-wide. Opened from private to package-private so the scheduler reads `LSMVectorIndex.REBUILD_SEMAPHORE`. Moving them would change the test hooks and the `LSMVectorIndexRebuildTest` reflection on `"REBUILD_SEMAPHORE"` for nothing |
| `SMALL_REBUILD_BUDGET_VECTORS`, `SMALL_REBUILD_VECTORS_IN_FLIGHT`, `chargeSmallRebuildBudget`, `releaseSmallRebuildBudget`, `smallRebuildVectorsInFlight`, `smallRebuildBudgetVectors` (5597-5599, 6223-6261) | spec note 5: the budget for small builds, static, JVM-wide; already package-private |
| `graphBuildLock` (409), `searchRebuildPending`, `searchRebuildPublished` (419-420) | spec note 5: the lock and its condition stay |
| `lockGraphBuild` (6094), `awaitPendingSearchRebuild` (5913), `endSearchRebuildOwnership` (5933), `buildGraphFromScratchAsSoleOwner` (5884) | each takes `graphBuildLock` or awaits its condition. `endSearchRebuildOwnership` and `buildGraphFromScratchAsSoleOwner` are opened to package-private for the scheduler to call |
| `GUARDED_WAIT_SLICE_MS` (197), `guardedWaitSliceNanos` (6111) | used by the two waits that stay (`lockGraphBuild`, `awaitPendingSearchRebuild`) and by `awaitSearchBuild`; static, opened to package-private |
| `buildOrReuseGraphForAsyncRebuild` (5720) | takes `graphBuildLock` and makes the persisted-graph decision (load, step 8). Opened to package-private; the async thread calls it |
| `ensureGraphAvailable`, `reuseStalePrefixGraph`, `buildGraphFromScratch`, `buildGraphFromScratchWithRetry` | load and build (steps 6 to 8). `buildGraphFromScratch()` and the 4-argument `buildGraphFromScratchWithRetry` are opened to package-private |
| `graphBuildPool`, `graphBuildActiveTask`, `MAX_GRAPH_BUILD_PARALLELISM`, `getOrCreateGraphBuildPool`, `computeGraphBuildParallelism`, `getGraphBuildPoolForTest`, `afterBuildPoolTakenForTest` | the pool the build runs on; the build writes `graphBuildActiveTask` around each submit (4748-4783). Step 7 decides. Open question 1 |
| `superseded` (663), `onSuperseded()` | lifecycle state next to `valid`; `onSuperseded` is public API. The scheduler reads it through a new `isSuperseded()` |
| `releaseBackgroundResources()`, `close()`, `flush()`, `flushDeferredRebuild`, `markCloseTimeRebuildDeferred` | close path; `releaseBackgroundResources` keeps the order and calls the scheduler for the two thread steps |
| `graphBuildLockHeldForTest`, `graphNotYetMaterialisedForTest`, `setAfterBuildPoolTakenForTest` | test hooks on state that stays |
| `VectorInactivityScheduler` | the JVM-wide scheduler the task runs on, already its own class |

**Index methods the scheduler calls** (Task 3 Interfaces): `getName()`, `isValid()`, `isDatabaseReadOnly()` (opened), `isSuperseded()` (new), `graphState()`, `mutationsSinceSerializeValue()`, `getGraphIndex()`, `metrics()`, `rebuildPolicy()`, `buildGraphFromScratchAsSoleOwner(WorkGuard)`, `buildOrReuseGraphForAsyncRebuild()`, `buildGraphFromScratch()`, `buildGraphFromScratchWithRetry(GraphBuildCallback, boolean, boolean, int)`, `endSearchRebuildOwnership(boolean)`, and the statics above. Of these, the ones that take `graphBuildLock` are `buildGraphFromScratchAsSoleOwner`, `buildOrReuseGraphForAsyncRebuild`, `buildGraphFromScratch`, `buildGraphFromScratchWithRetry` and `endSearchRebuildOwnership`; the build takes the index write lock inside it. The scheduler calls each of them exactly where the index calls it today, so whatever it holds at that point (a permit, or nothing) is unchanged.

## Locks, and where the scheduler meets the rest

- **Async rebuild thread.** Holds a permit (`tryAcquire` with the configured timeout), then calls `rebuildPolicy().admitOnlineRebuild()` (the demotion takes the index write lock inside `demoteResidentGraph`), then `index.buildOrReuseGraphForAsyncRebuild()` (takes `graphBuildLock`, then the build takes the index lock). Order: permit, `graphBuildLock`, index lock. Unchanged.
- **Search-started build.** The search decides under `graphBuildLock` in the index (`ensureGraphAvailable`, `buildGraphFromScratchAsSoleOwner`), sets `searchRebuildPending`, releases the lock, and only then calls `rebuildScheduler.buildGraphForSearch(...)`. The builder thread waits for the permit holding nothing, then builds. `endSearchRebuildOwnership` takes `graphBuildLock` after the build and after the permit is released (the permit's `finally` in `buildGraphFromScratchUnderRebuildPermit` runs before the thread's `finally`). Unchanged.
- **Inactivity build.** The task thread takes a permit with `tryAcquire()` before starting the builder thread; the builder calls `index.buildGraphFromScratch()` holding it, releases it, then `endInactivityBuild()` takes the monitor. Unchanged.
- **The monitor.** Taken by `startAsyncGraphRebuild` on a search thread (no other lock held), by `cancelInactivityRebuildTimer` inside the build publish under the index write lock (4953: index write lock, then monitor, as today), by the arm on the write path after the index lock is released, and by `onSuperseded`. No path takes a permit or `graphBuildLock` inside the monitor.
- **What a search pays.** `rebuildGraphBeforeSearch` per exact/grouped/`get()` search and `boundDeltaScanBeforeApproximateSearch` per approximate search: the same volatile reads as today plus one read of the final field `rebuildScheduler`. `scheduleInactivityRebuild` per write: one volatile store and one volatile read, as today, plus that field read. No allocation before or after.

## Review Focus

- **A deadlock between the permit and `graphBuildLock`.** A moved method that took `graphBuildLock` itself, or a search that waited for a permit while holding it, stalls until the permit timeout (ten minutes). Task 1's `aSearchQueuedBehindAnotherIndexsAsyncRebuildIsAnsweredOnceItEnds` (the spec's risk row: a search waits for a permit while an async rebuild runs) and `aSearchOfAnIndexWhoseAsyncRebuildHoldsThePermitWaitsAndIsAnswered`; Task 3 Step 5 greps the new class for any lock call.
- **The monitor changed.** A `synchronized` method on the scheduler instead of `synchronized (index)` splits one monitor into two: `onSuperseded` could then race the arm, and two async starts could pass the guard together. Task 1's three `...InsideTheIndexMonitor` / `...WaitsForTheIndexMonitor` tests hold the index monitor from the test thread and assert the trigger blocks in the named method; `aSecondStartWhileARebuildRunsStartsNothing` pins the guard.
- **A thread leaked after close.** `stopAsyncRebuildThread` and `stopSearchBuildThread` must still interrupt and join, in that order, after the pool. Task 1's `closingEndsAPausedAsyncRebuildAndGivesItsPermitBack` and `releasingEndsASearchBuildQueuedForThePermit`; existing `LSMVectorIndexCloseCancelsInFlightBuildTest`, `VectorRebuildLifecycleTest.CloseDoesNotLeakBuildPool`, `DatabaseLifecycleBackgroundThreadsTest`.
- **A lost wake-up or a stuck flag.** `endSearchRebuildOwnership` (stays) must still run however the handed-off build ends, and `asyncRebuildInProgress` must still be cleared on every exit of the async thread (interrupt, permit timeout, `finally`), or no async rebuild ever starts again on that index. Task 1's pause-and-release tests await `asyncRebuildInProgress` back at 0; existing `VectorSearchInterruptionTest.VectorSearchCancellation`.
- **An inactivity task firing after close or after a retirement.** The task re-reads `isValid()` / `isSuperseded()` when it fires and before it builds. Existing `VectorInactivitySchedulerTest.anIndexClosedBeforeTheBuildIsNotBuilt`, `anIndexRetiredBeforeTheBuildIsNotBuilt`, `DatabaseLifecycleBackgroundThreadsTest.vectorIndexInactivityTimerIsCancelledOnDatabaseClose/Drop`; Task 1's `aTaskThatFiresEarlyReArmsForTheRestOfTheWindow` pins the re-arm.

---

### Task 1: Pin the permit and lock order, the monitor, the thread names, the close path and the re-arm

**Files:**
- Create: `engine/src/test/java/com/arcadedb/index/vector/VectorRebuildSchedulerTest.java`
- Modify: `engine/src/test/java/com/arcadedb/index/vector/VectorBuildMemoryTest.java` (three tests in `SearchRebuildAdmission`, which has the crashed no-graph fixture `populateAndCrashWithoutPersistingAGraph`, the 60 s permit timeout and `REACHES_THE_PERMIT` / `COMPLETES_THE_BUILD`)

**Interfaces:**
- Consumes: today's package-private `setAfterBuildPoolTakenForTest(Runnable)`, `graphBuildLockHeldForTest()`, `buildVectorGraphNow()`, `acquireAllRebuildPermitsForTest()`, `releaseAllRebuildPermitsForTest()`, `isInactivityRebuildArmed()`, `armedInactivityTaskForTest()`, `LSMVectorIndexTestAccess.rebuildSemaphore()`, `VectorRebuildPolicyTest.IndexLogCapture` (already thread-safe); public `getStats()`, `findNeighborsFromVector(float[], int)`, `releaseBackgroundResources()`. Reflection only for `startAsyncGraphRebuild`, in one helper `static void startAsyncRebuild(LSMVectorIndex)` in `VectorRebuildSchedulerTest`, the same lookup `VectorBuildMemoryTest` already does three times; Task 2 replaces all four.
- Produces: `VectorRebuildSchedulerTest` (`extends TestHelper`, `@Tag("vector")` on the class) and its package-private static nested `PausedBuild implements Runnable, AutoCloseable`: constructor `PausedBuild(final boolean pause)`; `run()` records `Thread.currentThread().getName()` and `isDaemon()`, counts down `reached`, and when `pause` waits on `release` (on `InterruptedException`: re-interrupt, `throw new CancellationException("interrupted while paused")`); `boolean awaitReached(Duration)`; `String threadName()`; `boolean daemon()`; `close()` counts down `release`. Also `static Set<Thread> liveThreads(String name)` (live threads whose name equals `name`). `VectorBuildMemoryTest` uses both.

Existing coverage, not repeated: a search queued for a permit held by a test does not hold `graphBuildLock` (`SearchRebuildAdmission.aSearchThatMustBuildTheGraphWaitsForTheJvmWideRebuildPermit`), the small-build exemption and budget (same class), statement cancellation of a queued search (`VectorSearchInterruptionTest.VectorSearchCancellation`), the inactivity build thread name, busy-permit retry, a write during the build, a window ending during the build, close and retirement before the build, permit return on failure (`VectorInactivitySchedulerTest`), suspension and resume (`VectorRebuildLifecycleTest.BulkLoadSuspendsRebuild`), the timer cancelled on close and drop (`DatabaseLifecycleBackgroundThreadsTest`), the stuck-thread warning on close (`LSMVectorIndexRebuildTest`), the pool on close (`LSMVectorIndexCloseCancelsInFlightBuildTest`, `CloseDoesNotLeakBuildPool`), the chained rebuild and the stats key `asyncRebuildInProgress` (`VectorRebuildLifecycleTest`, `VectorGraphStalenessTest`).

- [ ] **Step 1: Record the benchmark baseline on the unchanged code**

Run, on an otherwise idle machine, twice:
`mvn -o -pl engine -am test -Dgroups=benchmark -DexcludedGroups= -Dtest='com.arcadedb.index.vector.LSMVectorIndexStorageBenchmark,com.arcadedb.index.vector.VectorSearchLatencyBenchmark' -Dsurefire.failIfNoSpecifiedTests=false > "$WS/bench-before-N.log" 2>&1`
Expected: BUILD SUCCESS. Keep in the ledger, for both runs: the `insert:` microseconds of `LSMVectorIndexStorageBenchmark` (every write calls `scheduleInactivityRebuild`), the `Inserted ... v/s` and the search latencies of `VectorSearchLatencyBenchmark` (every search calls `rebuildGraphBeforeSearch` or `boundDeltaScanBeforeApproximateSearch`).

- [ ] **Step 2: Write `VectorRebuildSchedulerTest`**

Before each test, on `database.getConfiguration()`: `VECTOR_INDEX_INACTIVITY_REBUILD_TIMEOUT_MS` 0, `VECTOR_INDEX_MAX_DELTA_SCAN_RATIO` 0f, `VECTOR_INDEX_MUTATIONS_BEFORE_REBUILD` 10; after each, `setAfterBuildPoolTakenForTest(null)` on every index touched and await `asyncRebuildInProgress` 0 (as `VectorInactivitySchedulerTest.awaitEarlierBuilds` does). Helper `LSMVectorIndex index(final int records)`: `V`, `V.emb ARRAY_OF_FLOATS`, `LSM_VECTOR` index of 16 dimensions, COSINE, `records` seeded vectors in one transaction, `buildVectorGraphNow()`, returns the bucket index. Helper `void insert(final int count)`: one transaction per vector. `LARGE` = 1_200 (above `ASYNC_REBUILD_MIN_GRAPH_SIZE`). `CONVERGES` = 30 s, `BUILDS` = 2 min (convergence bounds). Each test method carries `@Timeout(value = 5, unit = MINUTES)` as a hang detector. Assert precondition `GlobalConfiguration.VECTOR_INDEX_MAX_CONCURRENT_REBUILDS.getValueAsInteger()` is 1 once in `@BeforeEach`; the permit assertions read `rebuildSemaphore().availablePermits()` against that.

| Test | Arrange and act | Assertions |
|---|---|---|
| `anAsyncRebuildStartsInsideTheIndexMonitor` | `index(LARGE)`, `insert(10)`; inside `synchronized (index)`: start a thread running `index.findNeighborsFromVector(query(), 5)`, await (`CONVERGES`) its state `BLOCKED`; leave the block; join it | while blocked: a frame of `searcher.getStackTrace()` has method name `startAsyncGraphRebuild`; `liveThreads("VectorIndex-AsyncRebuild-" + index.getName())` is empty; stat `asyncRebuildInProgress` 0. After: the search returned non-empty; `graphRebuildCount` reaches +1 and `asyncRebuildInProgress` 0 within `BUILDS`; `IndexLogCapture.levelsOf("Starting async graph rebuild")` is `[INFO]` |
| `aSecondStartWhileARebuildRunsStartsNothing` | `index(LARGE)`, `PausedBuild(true)` as hook, `startAsyncRebuild(index)`, `awaitReached`, then `startAsyncRebuild(index)` three more times; close the hook | while paused: exactly one live `"VectorIndex-AsyncRebuild-" + name` thread; `levelsOf("Starting async graph rebuild")` has size 1; stat `asyncRebuildInProgress` 1; `availablePermits()` 0. After: `asyncRebuildInProgress` 0, permits back to 1, `graphRebuildCount` +1 |
| `anInactivityArmWaitsForTheIndexMonitor` | `index(LARGE)`; inactivity timeout 60_000; precondition `isInactivityRebuildArmed()` false; inside `synchronized (index)`: start a writer thread doing `insert(1)`, await it `BLOCKED`; leave the block; join | while blocked: a frame named `armInactivityRebuild`; `isInactivityRebuildArmed()` false. After: `isInactivityRebuildArmed()` true |
| `cancellingTheInactivityTimerWaitsForTheIndexMonitor` | own database (`DatabaseFactory` on `target/databases/` + test name, dropped in `finally`), same schema, 200 vectors, timeout 60_000, `insert(1)`, precondition armed; inside `synchronized (index)`: start a thread calling `index.releaseBackgroundResources()`, await it `BLOCKED`; leave; join | while blocked: a frame named `cancelInactivityRebuildTimer`; `isInactivityRebuildArmed()` still true. After: false |
| `closingEndsAPausedAsyncRebuildAndGivesItsPermitBack` | own database as above, `LARGE` vectors built, `PausedBuild(true)` hook, `insert(10)`, one search (starts the rebuild), `awaitReached`; `IndexLogCapture` open; `db.close()` from the test thread; `finally` closes the hook and drops the database | after `close()` returns: `liveThreads("VectorIndex-AsyncRebuild-" + name)` empty; `availablePermits()` 1; `levelsOf("Async graph rebuild cancelled for index")` is `[INFO]`; `levelsOf("did not terminate")` empty; the hook's `threadName()` is `"VectorIndex-AsyncRebuild-" + name` and `daemon()` true |
| `aTaskThatFiresEarlyReArmsForTheRestOfTheWindow` | `index(200)` (small, so the timer's own build runs); inactivity timeout 3_000; `insert(1)`; `t1 = armedInactivityTaskForTest()`; `Thread.sleep(1_500)` (arranges the order, asserts nothing); `insert(1)`; `IndexLogCapture` open | eventually (`CONVERGES`) `graphRebuildCount` +1 and `deltaVectorsCount` 0; `levelsOf("Inactivity timeout expired")` is `[INFO]`. Before writing it, grep the vector tests for an existing test that writes twice inside one window and waits for the rebuild; if one exists and mutation M9 fails it, drop this test and name the existing one in the ledger |

`query()` is a fixed seeded vector. `startAsyncRebuild(index)` is the reflective call (`getDeclaredMethod("startAsyncGraphRebuild")`, `setAccessible(true)`, `invoke`).

- [ ] **Step 3: Add three tests to `VectorBuildMemoryTest.SearchRebuildAdmission`**

The no-graph index ("B") is `populateAndCrashWithoutPersistingAGraph(NUM_VECTORS)` reopened, as `aSearchThatMustBuildTheGraphWaitsForTheJvmWideRebuildPermit` does. The rebuilding index ("A") of the first test is a second database at `dbPath + "-holder"` (`DatabaseFactory`, dropped in `finally`) with `NUM_VECTORS` built and its `VECTOR_INDEX_MUTATIONS_BEFORE_REBUILD` set to 10.

| Test | Arrange and act | Assertions |
|---|---|---|
| `aSearchQueuedBehindAnotherIndexsAsyncRebuildIsAnsweredOnceItEnds` | A: `PausedBuild(true)` hook, insert 10, one search on A (answers from the resident graph and starts the rebuild), `awaitReached`. B: `PausedBuild(false)` hook; `IndexLogCapture` open; a searcher thread on B | while A is paused: B's `searchRebuildsQueuedForPermit` reaches 1 (`REACHES_THE_PERMIT`); the searcher is alive; `B.graphBuildLockHeldForTest()` false; `A.graphBuildLockHeldForTest()` true; `availablePermits()` 0; `levelsOf("needs a graph built over")` is `[INFO]`. Close A's hook. Then: the searcher returns within `COMPLETES_THE_BUILD`, no failure, results contain `ridOf(db, 7)`; B's `searchRebuildsWithoutPermit` 0 and `graphRebuildCount` 1; A's `asyncRebuildInProgress` reaches 0 and `graphRebuildCount` +1; `availablePermits()` back to 1; A's hook `threadName()` is `"VectorIndex-AsyncRebuild-" + A.getName()`, B's is `"VectorIndex-SearchBuild-" + B.getName()`, both `daemon()` true |
| `aSearchOfAnIndexWhoseAsyncRebuildHoldsThePermitWaitsAndIsAnswered` | B only: `PausedBuild(true)` hook, `VectorRebuildSchedulerTest.startAsyncRebuild(B)` (the async thread takes the permit, finds no graph, builds), `awaitReached`; a searcher thread on B; await (`REACHES_THE_PERMIT`) its state `TIMED_WAITING` | while paused: `B.graphBuildLockHeldForTest()` true (held by the async build); `availablePermits()` 0; `searchRebuildsQueuedForPermit` 0 (the search waits behind the lock, not for a permit). Close the hook. Then: the searcher returns, no failure, results contain `ridOf(db, 7)`; `graphRebuildCount` 1 (one build, not two); `searchRebuildsQueuedForPermit` still 0; `asyncRebuildInProgress` reaches 0; `availablePermits()` back to 1 |
| `releasingEndsASearchBuildQueuedForThePermit` | B; `acquireAllRebuildPermitsForTest()`; searcher thread on B; await `searchRebuildsQueuedForPermit` 1; `B.releaseBackgroundResources()` from the test thread; `finally` releases the permits | after it returns: `liveThreads("VectorIndex-SearchBuild-" + B.getName())` empty; the searcher returns within `COMPLETES_THE_BUILD` with a failure (any exception, not a hang); `graphRebuildCount` 0 |

These pin today's behavior. If one fails on the unchanged code, the test is wrong: read the code it pins and fix the test, never the code.

- [ ] **Step 4: Run them on the unchanged code**

Run: `mvn -o -pl engine -am test -Dtest='com.arcadedb.index.vector.VectorRebuildSchedulerTest,com.arcadedb.index.vector.VectorBuildMemoryTest' -Dsurefire.failIfNoSpecifiedTests=false > "$WS/task-1.log" 2>&1; grep -E "Tests run:|BUILD" "$WS/task-1.log" | tail -5`
Expected: BUILD SUCCESS, 0 failures; record the count from Maven's `Results:` line. Run it three times: a test that fails once in three is flaky and is fixed before it pins anything.

- [ ] **Step 5: Prove each can fail**

Back up `LSMVectorIndex.java` to `$WS/LSMVectorIndex.java.orig`, then one mutation at a time, running only the named test (`-Dtest='com.arcadedb.index.vector.<Class>#<method>'`, or `'...VectorBuildMemoryTest$SearchRebuildAdmission#<method>'`) and restoring with `cp "$WS/LSMVectorIndex.java.orig" engine/src/main/java/com/arcadedb/index/vector/LSMVectorIndex.java`. M2 and M6 leak a permit for the rest of the JVM: run them alone.

| # | Mutation | Must fail |
|---|---|---|
| M1 | `startAsyncGraphRebuild`: drop `synchronized` | `anAsyncRebuildStartsInsideTheIndexMonitor` |
| M2 | async thread's `finally`: delete `REBUILD_SEMAPHORE.release();` (5848) | `aSearchQueuedBehindAnotherIndexsAsyncRebuild...`, `aSecondStartWhileARebuildRunsStartsNothing` |
| M3 | `startAsyncGraphRebuild` guard: `asyncRebuildInProgress \|\| isDatabaseReadOnly()` -> `isDatabaseReadOnly()` | `aSecondStartWhileARebuildRunsStartsNothing` |
| M4 | async thread's `finally`: delete `asyncRebuildInProgress = false;` (5849) | `aSearchOfAnIndexWhoseAsyncRebuildHoldsThePermit...` |
| M5 | `buildGraphFromScratchUnderRebuildPermit`: `graphBuildLock.lock();` as its first statement, `graphBuildLock.unlock();` first in its `finally` | `aSearchQueuedBehindAnotherIndexsAsyncRebuild...` (B's lock held while queued) |
| M6 | `"VectorIndex-AsyncRebuild-"` -> `"VectorIndex-Rebuild-"` | `aSearchQueuedBehindAnotherIndexsAsyncRebuild...`, `closingEndsAPausedAsyncRebuild...` |
| M7 | `"VectorIndex-SearchBuild-"` -> `"VectorIndex-Build-"`; separately, delete `builder.setDaemon(true);` (6031) | `aSearchQueuedBehindAnotherIndexsAsyncRebuild...` |
| M8 | `armInactivityRebuild`: drop `synchronized` | `anInactivityArmWaitsForTheIndexMonitor` |
| M9 | `runInactivityRebuild`: delete `armInactivityRebuild(timeoutMs - quietMs);` (15119), keep the `return` | `aTaskThatFiresEarlyReArms...` |
| M10 | `cancelInactivityRebuildTimer`: drop `synchronized` | `cancellingTheInactivityTimerWaitsForTheIndexMonitor` |
| M11 | `releaseBackgroundResources`: delete `rebuildThread.interrupt();` (13269) | `closingEndsAPausedAsyncRebuild...` |
| M12 | `releaseBackgroundResources`: delete `searchBuilder.interrupt();` (13294) | `releasingEndsASearchBuildQueuedForThePermit` |
| M13 | `log(this, Level.INFO, "Starting async graph rebuild` -> `log(metrics, ...` | `anAsyncRebuildStartsInsideTheIndexMonitor` (wrong logger) |
| M14 | the same on `"Async graph rebuild cancelled"`, on `"Query on vector index %s needs a graph"`, and on `"Inactivity timeout expired"` (three runs) | `closingEnds...`, `aSearchQueuedBehind...`, `aTaskThatFiresEarly...` |

Expected: each named test fails. After the last restore, `git diff engine/src/main` is empty.

- [ ] **Step 6: Commit**

```bash
git add engine/src/test/java/com/arcadedb/index/vector/VectorRebuildSchedulerTest.java engine/src/test/java/com/arcadedb/index/vector/VectorBuildMemoryTest.java
git commit -m "test(#15592): pin the vector rebuild scheduling: permit and lock order, the index monitor, thread names, close and re-arm"
```

---

### Task 2: The index reaches the scheduling state only through the scheduling methods, and tests stop reflecting on it

**Files:**
- Modify: `engine/src/main/java/com/arcadedb/index/vector/LSMVectorIndex.java`
- Modify (tests): `LSMVectorIndexRebuildTest` (755-760), `VectorBuildMemoryTest` (323, 433, 1642, and Task 1's calls of `startAsyncRebuild`), `VectorRebuildSchedulerTest` (delete the reflective helper)

The "scheduler blocks" are the moved blocks of the Inventory. After this task no line outside them names one of the nine fields.

**Interfaces:**
- Produces, inside the scheduler blocks (they move in Task 3), package-private:
  - `void stopAsyncRebuildThread()`: today's 13266-13287 verbatim, comments included
  - `void stopSearchBuildThread()`: today's 13289-13304 verbatim
  - `void populateSchedulerStats(Map<String, Long> stats)`: `stats.put("asyncRebuildInProgress", ...)` and `stats.put("backgroundMaintenanceSuspensions", ...)`, the two lines of `getStats`
  - `void installAsyncRebuildThreadForTest(Thread thread)`: sets `asyncRebuildThread = thread; asyncRebuildInProgress = true;` (what `LSMVectorIndexRebuildTest` does by reflection)
- Produces, outside the blocks (they stay), package-private: `boolean isSuperseded()` (returns `superseded`), next to `rebuildPolicy()`.
- Opened to package-private: `startAsyncGraphRebuild` (still in the index until Task 3), `isDatabaseReadOnly`, `buildGraphFromScratch()`, `buildGraphFromScratchWithRetry(GraphBuildCallback, boolean, boolean, int)`, `buildOrReuseGraphForAsyncRebuild`, `buildGraphFromScratchAsSoleOwner`, `endSearchRebuildOwnership`, `guardedWaitSliceNanos`, `REBUILD_SEMAPHORE`, `MAX_CONCURRENT_REBUILDS`. Private stays private everywhere else.

- [ ] **Step 1: Run the scheduling tests on the unchanged code**

Run: `mvn -o -pl engine -am test -Dtest='com.arcadedb.index.vector.VectorRebuildSchedulerTest,com.arcadedb.index.vector.VectorBuildMemoryTest,com.arcadedb.index.vector.VectorInactivitySchedulerTest,com.arcadedb.index.vector.VectorRebuildLifecycleTest,com.arcadedb.index.vector.LSMVectorIndexRebuildTest,com.arcadedb.index.vector.VectorSearchInterruptionTest,com.arcadedb.index.vector.LSMVectorIndexCloseCancelsInFlightBuildTest,com.arcadedb.index.vector.VectorGraphStalenessTest,com.arcadedb.index.vector.VectorDeltaScanTest,com.arcadedb.database.DatabaseLifecycleBackgroundThreadsTest' -Dsurefire.failIfNoSpecifiedTests=false > "$WS/task-2-before.log" 2>&1; grep -E "Tests run:|BUILD" "$WS/task-2-before.log" | tail -5`
Expected: BUILD SUCCESS. Record the count. A failure here is not caused by this plan and stops the task until understood.

- [ ] **Step 2: Convert every use outside the blocks, and the reads of state that stays inside them**

| Where | Today | After |
|---|---|---|
| `releaseBackgroundResources` 13266-13304 | two inline blocks | `stopAsyncRebuildThread();` then `stopSearchBuildThread();`, same place, the comment of 13289-13291 moves with its block |
| `getStats` 13465, 13502 | two `stats.put` | `populateSchedulerStats(stats);` at 13465, the 13502 line deleted |
| inside the blocks: `superseded` (5771, 15051, 15112, 15238) | field read | `isSuperseded()` |

Leave the rest (`graphIndex`, `graphState`, `mutationsSinceSerialize`, `metrics`, `indexName`, `this` in `log`) for Task 3: those substitutions are mechanical and belong to the move.

- [ ] **Step 3: Replace the reflection in the tests**

`LSMVectorIndexRebuildTest` 755-760 -> `lsmIndex.installAsyncRebuildThreadForTest(stuckThread);`. `VectorBuildMemoryTest` 323-329, 433-439, 1642-1648 and `VectorRebuildSchedulerTest.startAsyncRebuild` -> `index.startAsyncGraphRebuild();` (delete the helper; Task 1's callers call the method). Remove imports that become unused (`Method`, `Field`). The reflection on `REBUILD_SEMAPHORE`, `indexName`, `graphBuildLock`, `graphBuildPool`, `graphBuildActiveTask` stays: those members stay in the index.

- [ ] **Step 4: Check nothing outside the blocks names the state, and no test reflects on it**

Run: `rtk proxy grep -n -E "\b(asyncRebuildThread|asyncRebuildInProgress|searchBuildThread|inactivityRebuildTask|inactivityBuildRunning|inactivityWindowEndedDuringBuild|beforeInactivityBuildForTest|lastMutationNanos|backgroundMaintenanceSuspensions)\b" engine/src/main/java/com/arcadedb/index/vector/LSMVectorIndex.java`
Expected: every hit is a declaration, a comment, or inside a scheduler block (stats keys in string literals inside `populateSchedulerStats` included). Hits in comments outside the blocks go in the ledger.

Run: `rtk proxy grep -rn -E "getDeclared(Field|Method)\(\"(asyncRebuildThread|asyncRebuildInProgress|searchBuildThread|inactivityRebuildTask|inactivityBuildRunning|inactivityWindowEndedDuringBuild|beforeInactivityBuildForTest|lastMutationNanos|backgroundMaintenanceSuspensions|rebuildGraphBeforeSearch|boundDeltaScanBeforeApproximateSearch|startAsyncGraphRebuild|buildGraphForSearch|awaitSearchBuild|buildGraphFromScratchUnderRebuildPermit|scheduleInactivityRebuild|armInactivityRebuild|disarmInactivityRebuild|runInactivityRebuild|leaveToRunningInactivityBuild|endInactivityBuild|startInactivityBuild|runInactivityBuild|cancelInactivityRebuildTimer|logInactivityRebuildError)\"" engine/src/test ha-raft/src/test server/src/test census/src`
Expected: no output. Then read the reflective helpers that take the name as a variable (`VectorLocationIndexTest` ~1034, `LSMVectorIndexBruteForceScanTest` ~392, `ProductQuantizationTest` ~597 and ~3028, `VectorIdAllocatorAfterPartialLoadTest` ~393, `LSMVectorIndexConcurrentRebuildVisibilityTest` ~233) and list the names their callers pass: at `77e9ced108` they are `mutable`, `locationsMaterialized`, `nextId`, `ordinalToVectorId`, `residentLocations`, `graphIndex`, `graphFile`, `graphBuildLock`. None may be a moved member.

- [ ] **Step 5: Compile and run the tests**

Run: the command of Step 1, logging to `$WS/task-2-after.log`.
Expected: BUILD SUCCESS, the Step 1 count.

- [ ] **Step 6: Commit**

```bash
git add engine/src/main/java/com/arcadedb/index/vector/LSMVectorIndex.java engine/src/test/java/com/arcadedb/index/vector/
git commit -m "refactor(#15592): the vector index reaches its rebuild scheduling state only through its methods, and the tests stop reflecting on it"
```

---

### Task 3: Move the scheduler blocks to `VectorRebuildScheduler`

**Files:**
- Create: `engine/src/main/java/com/arcadedb/index/vector/VectorRebuildScheduler.java`
- Modify: `engine/src/main/java/com/arcadedb/index/vector/LSMVectorIndex.java`, `engine/src/main/java/com/arcadedb/index/vector/VectorRebuildPolicy.java` (five Javadoc links)
- Modify (call sites, `engine/src/test/java/com/arcadedb/index/vector/`): `VectorInactivitySchedulerTest` (`inactivityWindowEndedDuringBuildForTest`, `armedInactivityTaskForTest`, `setBeforeInactivityBuildForTest` -> `index.rebuildScheduler().`; `isInactivityRebuildArmed()` stays on the index), `VectorBuildMemoryTest` and `VectorRebuildSchedulerTest` (`startAsyncGraphRebuild()` -> `rebuildScheduler().startAsyncGraphRebuild()`), `LSMVectorIndexRebuildTest` (`installAsyncRebuildThreadForTest`). Mentions in comments name methods whose names do not change and stay.

**Interfaces:**
- Consumes: Task 2's methods; the index methods listed under "Index methods the scheduler calls".
- Produces: `final class VectorRebuildScheduler`, package-private, constructor `VectorRebuildScheduler(LSMVectorIndex index)` (stores the reference, nothing else). Package-private: `rebuildGraphBeforeSearch(WorkGuard)`, `boundDeltaScanBeforeApproximateSearch()`, `startAsyncGraphRebuild()`, `buildGraphForSearch(BooleanSupplier, boolean, WorkGuard)`, `scheduleInactivityRebuild()`, `cancelInactivityRebuildTimer()`, `boolean isInactivityRebuildArmed()`, `suspendBackgroundMaintenance()`, `resumeBackgroundMaintenance()`, the three inactivity test hooks, and Task 2's four methods. Everything else private. The index gets `private final VectorRebuildScheduler rebuildScheduler;`, assigned right after `this.rebuildPolicy = new VectorRebuildPolicy(this);` in both constructors (1511 and 1566), and `VectorRebuildScheduler rebuildScheduler()` next to `rebuildPolicy()`. The only methods left on the index that forward to it are the three public ones: `suspendBackgroundMaintenance()`, `resumeBackgroundMaintenance()`, `isInactivityRebuildArmed()` (public API; open question 4).

- [ ] **Step 1: Write the failing compile check**

Retarget the tests listed above. Run: `mvn -o -q -pl engine -am test-compile`
Expected: compilation failure, `cannot find symbol ... rebuildScheduler()`.

- [ ] **Step 2: Move the blocks**

Cut into the new class, in source order: the fields of 438-445 and 611-647 with their comments; `rebuildGraphBeforeSearch` and `boundDeltaScanBeforeApproximateSearch`; `startAsyncGraphRebuild`; `buildGraphForSearch` and `awaitSearchBuild`; `buildGraphFromScratchUnderRebuildPermit`; `stopAsyncRebuildThread`, `stopSearchBuildThread`; the bodies of `suspendBackgroundMaintenance` and `resumeBackgroundMaintenance` (with the inline comments of `resume`); `scheduleInactivityRebuild` through `cancelInactivityRebuildTimer` (the body of `isInactivityRebuildArmed` included); `populateSchedulerStats`, `installAsyncRebuildThreadForTest`. The only lines that change inside the moved code:
- `LogManager.instance().log(this,` -> `LogManager.instance().log(index,` (15 calls: 6 in `startAsyncGraphRebuild`, 1 in `buildGraphForSearch`, 1 in `awaitSearchBuild`, 2 in `buildGraphFromScratchUnderRebuildPermit`, 2 in the two stop methods, 1 in `logInactivityRebuildError`, 2 in `runInactivityRebuild`)
- `private synchronized void m(...) { body }` -> `void m(...) { synchronized (index) { body } }` (visibility per the Inventory) for the six methods listed there; the body is re-indented, nothing else
- `graphIndex` / `this.graphIndex` -> `index.getGraphIndex()`, once per read as today (two in `rebuildGraphBeforeSearch`, one in `boundDeltaScanBeforeApproximateSearch`)
- `graphState` -> `index.graphState()` (import `LSMVectorIndex.GraphState`); `mutationsSinceSerialize.get()` -> `index.mutationsSinceSerializeValue()`; `indexName` -> `index.getName()`; `metrics.` -> `index.metrics().`; `rebuildPolicy.` -> `index.rebuildPolicy().` and `rebuildPolicy::smallGraphRebuildIsDue` stays in the index (the caller `buildGraphFromScratchAsSoleOwner` stays)
- `isDatabaseReadOnly()`, `isValid()`, `isSuperseded()`, `buildGraphFromScratchAsSoleOwner(`, `buildOrReuseGraphForAsyncRebuild()`, `buildGraphFromScratch()`, `buildGraphFromScratchWithRetry(`, `endSearchRebuildOwnership(` -> `index.` prefixed
- `REBUILD_SEMAPHORE`, `MAX_CONCURRENT_REBUILDS`, `ASYNC_REBUILD_MIN_GRAPH_SIZE`, `chargeSmallRebuildBudget(`, `releaseSmallRebuildBudget(`, `guardedWaitSliceNanos(` -> `LSMVectorIndex.` prefixed
- Javadoc `{@link #...}` to a member that stayed (`graphBuildLock`, `ensureGraphAvailable`, `buildGraphFromScratch`, `searchRebuildPending`, `endSearchRebuildOwnership(boolean)`, `persistedGraphUnresolved`, `ASYNC_REBUILD_MIN_GRAPH_SIZE`, `SMALL_REBUILD_BUDGET_VECTORS`, `GUARDED_WAIT_SLICE_MS`, `graphIndex`, `releaseBackgroundResources`, `buildOrReuseGraphForAsyncRebuild`, ...) -> `{@link LSMVectorIndex#...}`

`this::runInactivityBuild` and `runInactivityRebuild(this)` inside `InactivityTask` stay as written. No moved method has a local or parameter named `index` (checked at `77e9ced108`); if one appears, report it, rename nothing.

In the index, every former call goes through `rebuildScheduler.`: 2269 and 5895 (`buildGraphForSearch`), 3178-3179, 4953, 9011, 9642, 10515, 10811, 11224, 11362, 11880, 12121, 14750, 13199, 13215, the two stop calls, `populateSchedulerStats(stats)`, and the three public delegates. Javadoc in the index that links a moved member links `VectorRebuildScheduler#...`; the same in `VectorRebuildPolicy` (lines 94, 338, 566, 922, 996). Remove imports the index no longer uses (check `ScheduledFuture`, `CountDownLatch`, `AtomicReference`, `AtomicBoolean`, `BooleanSupplier`, `CommandSQLParsingException`, `QueryTerminatedException`, `TimeoutException`, `CommandExecutionException` with the compiler and `grep`). Class Javadoc of the new class: what it schedules (async rebuild, search-handed build, inactivity timer and its build, the permit waits of those threads, the dispatch before a search); that it reaches the index only through methods and never takes `graphBuildLock` or the index lock (the methods that do stay in the index); that the monitor it locks is the index's, shared with `onSuperseded` and `getOrCreateGraphBuildPool`; that the permit and the small-build budget are the index's statics; that its logs go to the index's logger; moved unchanged (#15592).

- [ ] **Step 3: Compile**

Run: `mvn -o -q -pl engine -am test-compile`
Expected: BUILD SUCCESS.

- [ ] **Step 4: Check the move is a move**

Run: `git add -N engine/src/main/java/com/arcadedb/index/vector/VectorRebuildScheduler.java && git diff --color-moved=dimmed-zebra --color-moved-ws=allow-indentation-change HEAD -- engine/src/main/java/com/arcadedb/index/vector/ | less -R`
Expected: apart from the substitutions of Step 2, every line of the new class shows as moved (the re-indented bodies of the six `synchronized (index)` methods too, thanks to `allow-indentation-change`). List the non-moved lines of the new class in the ledger; each must be one of those substitutions, the constructor, the class header and Javadoc, the imports, the `index` field, or a `synchronized (index) {` line and its closing brace.

- [ ] **Step 5: Check the locks, the monitor, the logger and the field reads**

Run: `rtk proxy grep -n -E "synchronized|graphBuildLock\.|searchRebuildPublished|\.readLock\(\)|\.writeLock\(\)|\.lock\(\)|\.unlock\(\)|tryLock|log\(this" engine/src/main/java/com/arcadedb/index/vector/VectorRebuildScheduler.java`
Expected: exactly six `synchronized (index)` lines, no `synchronized` modifier, and everything else in comments only.

Run: `rtk proxy grep -c "log(index" engine/src/main/java/com/arcadedb/index/vector/VectorRebuildScheduler.java`
Expected: 15.

Run: `rtk proxy grep -n -E "\"VectorIndex-[A-Za-z]+-\"|setDaemon" engine/src/main/java/com/arcadedb/index/vector/VectorRebuildScheduler.java`
Expected: the three names `VectorIndex-AsyncRebuild-`, `VectorIndex-SearchBuild-`, `VectorIndex-InactivityRebuild-`, and three `setDaemon(true)`.

Run: `rtk proxy grep -n -E "\bindex\.[a-z][A-Za-z]*\b[^(A-Za-z]" engine/src/main/java/com/arcadedb/index/vector/VectorRebuildScheduler.java`
Expected: no field read of the index; hits in comments are read and ignored.

Run: `rtk proxy grep -n -E "getGraphIndex\(\)" engine/src/main/java/com/arcadedb/index/vector/VectorRebuildScheduler.java`
Expected: three: two in `rebuildGraphBeforeSearch`, one in `boundDeltaScanBeforeApproximateSearch`.

Run: `rtk proxy grep -n -E "\b(asyncRebuildThread|asyncRebuildInProgress|searchBuildThread|inactivityRebuildTask|inactivityBuildRunning|inactivityWindowEndedDuringBuild|beforeInactivityBuildForTest|lastMutationNanos|backgroundMaintenanceSuspensions)\b" engine/src/main/java/com/arcadedb/index/vector/LSMVectorIndex.java`
Expected: comments only.

Read `releaseBackgroundResources` in the index: `valid = false;`, `rebuildScheduler.cancelInactivityRebuildTimer();`, `deltaBuffer.closeDeltaPayloadAccount();`, the pool block, `rebuildScheduler.stopAsyncRebuildThread();`, `rebuildScheduler.stopSearchBuildThread();`, `searchCaches.releasePooledSearchers();`, in that order. Note it in the ledger.

Run: `rtk proxy grep -n "new " engine/src/main/java/com/arcadedb/index/vector/VectorRebuildScheduler.java`
Expected: the field initializers, the three `new Thread`, `new CountDownLatch`/`new AtomicReference` in `buildGraphForSearch` (as today), `new InactivityTask()` in the arm, and exceptions; nothing in `rebuildGraphBeforeSearch`, `boundDeltaScanBeforeApproximateSearch` or `scheduleInactivityRebuild`.

- [ ] **Step 6: Run all vector tests**

Run: `mvn -o -pl engine -am test -Dtest='com.arcadedb.index.vector.**.*Test,com.arcadedb.function.sql.vector.**.*Test,com.arcadedb.query.opencypher.CypherVectorIndexTest' -Dsurefire.failIfNoSpecifiedTests=false > "$WS/task-3-vector.log" 2>&1; grep -E "Tests run:|BUILD" "$WS/task-3-vector.log" | tail -5`
Expected: BUILD SUCCESS; count from Maven's `Results:` line: step 4's 2048 plus Task 1's 9 tests, so 2057, unless `aTaskThatFiresEarlyReArms...` was dropped for an existing test (then 2056). The `vector` and `slow` lanes are included (only `benchmark` is excluded by default). Then run `com.arcadedb.database.DatabaseLifecycleBackgroundThreadsTest` the same way. A failure: check it also fails at `77e9ced108` before calling it unrelated.

- [ ] **Step 7: Run the HA vector tests and the census**

Run: `mvn -o -pl ha-raft -am test -Dtest='com.arcadedb.server.ha.raft.*Vector*Test' -Dsurefire.failIfNoSpecifiedTests=false > "$WS/task-3-ha.log" 2>&1; grep -E "Tests run:|BUILD" "$WS/task-3-ha.log" | tail -5`
Expected: BUILD SUCCESS, 24/24.
Run: `mvn -o -pl census -am test -Dtest='com.arcadedb.census.**' -Dsurefire.failIfNoSpecifiedTests=false > "$WS/task-3-census.log" 2>&1; grep -E "Tests run:|BUILD" "$WS/task-3-census.log" | tail -5`
Expected: BUILD SUCCESS, 63/63 (`LogMessageArityCensusTest` reads the moved log calls).

- [ ] **Step 8: Compare the benchmarks**

Run Task 1 Step 1's command twice on the same machine, logging to `$WS/bench-after-N.log`.
Expected: insert time, insert rate and search latency within the spread of the two baseline runs. A difference beyond it goes in the PR body and blocks the PR until explained.

- [ ] **Step 9: Commit**

```bash
git add engine/src/main/java/com/arcadedb/index/vector/VectorRebuildScheduler.java engine/src/main/java/com/arcadedb/index/vector/LSMVectorIndex.java engine/src/main/java/com/arcadedb/index/vector/VectorRebuildPolicy.java engine/src/test/java/com/arcadedb/index/vector/
git commit -m "refactor(#15592): the vector rebuild scheduling (async, search-started and inactivity builds, permit waits) moves to VectorRebuildScheduler"
```

---

### Task 4: Final checks and whole-branch review

**Files:** none changed unless a check fails.

- [ ] **Step 1: Re-run Task 1's mutations against the new class**

Back up `VectorRebuildScheduler.java` and `LSMVectorIndex.java`; apply M1, M3, M5, M8, M10, M11 and M13 at their new locations (M1, M8, M10: replace `synchronized (index)` with `synchronized (this)` in the scheduler, the mistake a move is most likely to make; M5: in `buildGraphFromScratchUnderRebuildPermit` call a new temporary index method that takes `graphBuildLock`); run the named test; restore with `cp`.
Expected: each named test fails, as in Task 1. After the last restore, `git diff HEAD` is empty.

- [ ] **Step 2: Line count and greps**

`wc -l engine/src/main/java/com/arcadedb/index/vector/LSMVectorIndex.java engine/src/main/java/com/arcadedb/index/vector/VectorRebuildScheduler.java`: expect roughly 14,500 and 900. Repeat Task 3 Step 5's greps on the branch head. `rtk proxy grep -rn -P "\x{2014}" docs/superpowers/plans/2026-12-18-split-lsmvectorindex-5-rebuild-scheduler.md engine/src/main/java/com/arcadedb/index/vector/VectorRebuildScheduler.java engine/src/test/java/com/arcadedb/index/vector/VectorRebuildSchedulerTest.java`: no output.

- [ ] **Step 3: Whole-branch review**

One Opus subagent over `git diff origin/main...HEAD`, given the spec and this plan, not the executor's conclusions. It checks: the move with `--color-moved --color-moved-ws=allow-indentation-change`; the six `synchronized (index)` blocks and that no other monitor appears; that no moved method takes `graphBuildLock` or the index lock and that each index method it calls is called at the same point as before; the order of `releaseBackgroundResources`; the 15 `log(index`; the three thread names; that `asyncRebuildInProgress` is still cleared on every exit of the async thread; the step-6 boundary (nothing of the build moved). Findings are fixed in a new commit on top, never by rewriting the move commit.

## After the tasks

- PR body: the commits and what each is; the index methods the new class calls and the ones opened (`isDatabaseReadOnly`, `buildGraphFromScratch`, `buildGraphFromScratchWithRetry(4 args)`, `buildOrReuseGraphForAsyncRebuild`, `buildGraphFromScratchAsSoleOwner`, `endSearchRebuildOwnership`, `guardedWaitSliceNanos`, `REBUILD_SEMAPHORE`, `MAX_CONCURRENT_REBUILDS`, plus `isSuperseded()` and `rebuildScheduler()` new); the monitor rewrite; the "Members deliberately left" table; the three public delegates; the benchmark figures before and after; the line count; "no behavior change; review the move commit with `git diff --color-moved --color-moved-ws=allow-indentation-change`".
- Sub-issue: open one sub-issue of #15592 for this step when the PR opens (decision 3 of the spec); the PR closes the sub-issue, not #15592.
- Merge only after one nightly performance run has passed since step 4 (#15690) merged. Step 5 is the last step of 27.1.1 (decision 1).

## Open questions for the maintainer

1. The build pool (`graphBuildPool`, `graphBuildActiveTask`, `getOrCreateGraphBuildPool`, `computeGraphBuildParallelism`) stays in the index: the build writes `graphBuildActiveTask` around each submit, so it belongs with step 7. The alternative is to move it here because the spec lists "the creation of the build pool" among the monitor's users.
2. The search ownership protocol (`searchRebuildPending`, `lockGraphBuild`, `awaitPendingSearchRebuild`, `endSearchRebuildOwnership`, `buildGraphFromScratchAsSoleOwner`) and `buildOrReuseGraphForAsyncRebuild` stay in the index, because each takes `graphBuildLock` or awaits its condition. Only the thread hand-off (`buildGraphForSearch`) and the permit wait move.
3. `superseded` stays on the index, next to `valid`, read through `isSuperseded()`. `onSuperseded` is public and stays `synchronized`.
4. Three public methods stay on the index as one-line delegates (`suspendBackgroundMaintenance`, `resumeBackgroundMaintenance`, `isInactivityRebuildArmed`), unlike step 4, which left none: they are public API.
5. `rebuildGraphBeforeSearch` reads `graphIndex` twice (`graphIndex == null || graphIndex.size()`), and a build with `releaseResidentGraphFirst` sets it to null (3896, 4523). The move keeps the two reads. If a concurrent null between them is possible, that is an existing NPE race and gets its own issue.
