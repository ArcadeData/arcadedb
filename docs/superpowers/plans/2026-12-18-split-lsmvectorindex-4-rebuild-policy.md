# Split LSMVectorIndex, step 4: rebuild policy, thresholds, scan budget, heap admission - Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Move the decisions of when and whether a vector graph is rebuilt (the mutation thresholds, the delta-scan budget and its amortization, and the heap admission of a search-decided build and of an online rebuild) out of `LSMVectorIndex` into one class, `VectorRebuildPolicy`, with no change in behavior (step 4 of #15592).

**Architecture:** `VectorRebuildPolicy` is a package-private final class owned by the index (`private final` field, assigned next to `searchCaches` and `deltaBuffer` before anything else in both constructors). It owns the eight fields of this group, holds `private final LSMVectorIndex index`, and reaches the index only through methods. It takes no lock, starts no thread and touches no permit: every lock, thread, timer and permit stays in the index for step 5. Spec note 4 is the one split inside a method: `admitByDemotingResidentGraph` decides and also drops the graph; the decision moves, the drop stays in the index as `demoteResidentGraph`. Pin tests first (Task 1), then the index stops touching the group's fields outside the group's methods and the drop becomes its own index method (Task 2), then the methods move (Task 3), so `git diff --color-moved` shows the move.

**Tech Stack:** Java 21, JUnit 5, AssertJ, jvector.

**Spec:** `docs/superpowers/specs/2026-12-17-split-lsmvectorindex-design.md` (step 4, note 4, note 5 for the boundary, "How the classes fit together", "Lock order to preserve", "Easy to break without noticing", "Each PR"). Models: `docs/superpowers/plans/2026-12-18-split-lsmvectorindex-3-delta-buffer.md` (PR #15658, `VectorDeltaBuffer`) and the step 2 plan (PR #15656, `VectorSearchCaches`).

## Global Constraints

- No change to behavior, file formats, the replication protocol, settings, metrics, the keys and values of `getStats()` (a `HashMap`, so no order to keep), log texts and levels, thread names, or public API.
- No change to locking. The moved code takes no lock: not the index lock, not `graphBuildLock`, not a rebuild permit, not the index monitor (no `synchronized` in the new class). The write-locked section of the demotion stays in the index, with today's order of writes inside it.
- Every `LogManager.instance().log(this, ...)` in the moved code becomes `log(index, ...)`, so the logger stays `com.arcadedb.index.vector.LSMVectorIndex` and log filters keep matching (spec, "Easy to break without noticing"). There are 10 such calls in the moved code.
- The moved code reaches the index through methods, never its instance fields. Each index method it calls is listed in the PR body. The one static it reads is the compile-time constant `LSMVectorIndex.ASYNC_REBUILD_MIN_GRAPH_SIZE`.
- A method that reads the graph today reads it once; after the move it calls `index.getGraphIndex()` once and keeps the local, never twice.
- No new allocation on the search, insert or commit path; no new interface; `VectorRebuildPolicy` is `final`. `this::smallGraphRebuildIsDue` becomes `rebuildPolicy::smallGraphRebuildIsDue`: the same one capturing method reference, allocated where it is today.
- The JVM-wide state stays static and stays in the index (spec note 5): `REBUILD_SEMAPHORE`, `MAX_CONCURRENT_REBUILDS`, `SMALL_REBUILD_BUDGET_VECTORS`, `SMALL_REBUILD_VECTORS_IN_FLIGHT` and their accessors. The two pure static functions that move (`computeRebuildThreshold`, `deltaScanPaysForARebuild`) stay static, on the new class.
- Method names, comments and Javadoc are kept. A Javadoc `{@link #x}` to a member that ends up in the other class becomes `{@link LSMVectorIndex#x}` or `{@link VectorRebuildPolicy#x}`.
- `final` where possible, no braces around single statements, imports instead of fully qualified names, AssertJ `assertThat(...)`, no Claude author, never assert on wall-clock elapsed time.
- Only this group changes. Nothing else in `LSMVectorIndex` is moved, renamed or reformatted.
- Line numbers below are for `main` at `97b323d014`; find methods by name.
- Maven runs offline, never `mvn install`, never `-Dtest='!Foo'`. `$WS` is this plan's workspace directory (`.superpowers/sdd/<plan>/`).

## Inventory

Moves = goes to `VectorRebuildPolicy` in Task 3. Stays = stays in the index; the reason says which later step owns it.

**Fields that move (8), all private:**

| Field (line) | Readers and writers outside the group today |
|---|---|
| `searchBuildRefusalLogged` (460) | none |
| `pinnedAvailableHeapForTest`, `pinnedReclaimableCacheForTest` (468-469) | none |
| `lastRebuildDeferralMs` (474) | build publish 4940 (reset) |
| `rebuildDeferralStreak` (483) | build publish 4941 (reset), demotion's locked section 6728 |
| `demotionFailureLogged` (484) | demotion's locked section 6727 |
| `graphWalkVisited` (634) | `getStats` 14074 |
| `deltaScanWorkSinceRebuild` (642) | build's `finally` 3708 (reset), `getStats` 14080 |

**Methods that move (28):**

| Method (line) | Visibility after | Callers outside the group today |
|---|---|---|
| `getMutationsBeforeRebuild()` (15430) | private | none |
| `getEffectiveMutationsBeforeRebuild()` (15450) | package | 2960 (log), 3208, 5656, 5818, 5898, `getStats` 14050 |
| `computeRebuildThreshold(int, long, float, int)` static (15477) | package static | `VectorDeltaScanTest` |
| `getInactivityRebuildTimeoutMs()` (15753) | package | `scheduleInactivityRebuild` 15941, `runInactivityRebuild` 16008 |
| `smallGraphRebuildIsDue()` (5910) | package | `rebuildGraphBeforeSearch` 5675, `buildGraphFromScratchAsSoleOwner` 5940, 5941, 5948 |
| `rebuildScopeSize()` (6293) | package | `buildGraphForSearch` 6033 |
| `inactivityRebuildIsWorthIt()` (15788) | package | `runInactivityRebuild` 16044; `VectorDeltaScanTest` |
| `inactivityRebuildScopeSize()` (15854) | package | `runInactivityRebuild` 16055 |
| `recordGraphWalkCost(int)` (15510) | package | search 9678, 10420, 11213 |
| `deltaScanBudget()` (15559), `deltaScanBudget(float)` (15563), `maxDeltaScanRatio()` (15576) | private | `getStats` 14075, 14084 |
| `deltaScanOverBudget()` (15587) | package | stale-prefix reuse 3208, 5677, 5718 |
| `deltaScanPaysForARebuild(long, long)` static (15628) | package static | `VectorDeltaScanTest` |
| `estimateRebuildWork(int)` (15644), `deltaScanWorkTarget(int, float)` (15659) | private | `getStats` 14082-14084 |
| `deltaScanWorkForTest()` (15667) | package | `VectorDeltaScanTest` |
| `recordDeltaScanWork(int)` (15743) | package | delta scans 8546, 10887 |
| `fitSearchBuildToHeap(int)` (6384) | package | `buildGraphFromScratchUnderRebuildPermit` 6269 |
| `fitSearchBuildToHeap(int, long, long)` (6401) | package | `VectorBuildMemoryTest`, `LSMVectorIndexBuildCacheSizingTest` |
| `admitSearchBuild(int)` (6475), `refuseSearchBuild(...)` (6488), `residentGraphHeapBytes(ImmutableGraphIndex)` (6770), `admitByDemotingResidentGraph(...)` (6672, the decision part) | private | none |
| `pinSearchBuildHeapReadingForTest(long, long)` (15737) | package | `VectorBuildMemoryTest`, `SearchBuildScopeCountTest` |
| `admitOnlineRebuild()` (6550) | package | async rebuild thread 5857; `VectorBuildMemoryTest` |
| `admitOnlineRebuild(long, long, boolean)` (6567) | package | `VectorBuildMemoryTest` |
| `isCoolingDownFromRebuildDeferral()` (6795) | package | `startAsyncGraphRebuild` 5810 |

The moved blocks: fields above with their Javadoc; 5905-5924; 6276-6302; 6344-6815; 15425-15484; 15486-15669; 15729-15746; 15748-15878. About 960 lines leave the index; the new class is about 1,050 with its header and Task 2's methods.

**Members deliberately left in the index:**

| Member | Why it stays |
|---|---|
| The drop of the demotion: `graphIndex = twin; persistedGraphSource = null; ...; searchCaches.releasePooledSearchers()` under the write lock (6713-6732) | spec note 4: writes to the graph core stay in the index. Becomes `demoteResidentGraph` in Task 2 |
| `persistedGraphSource`, `graphPublishedAtMs` | graph-core publication state, written by the build, the loads and the demotion (13 sites); read by the policy through two new methods |
| `ASYNC_REBUILD_MIN_GRAPH_SIZE` | read by the load's prefix checks (2554, 2875), `flush` (13455, 13471), the scheduling (5657, 5713, 6034, 6048, 16055) and the static initializer of `SMALL_REBUILD_BUDGET_VECTORS`. Opened to package-private; moving it would change 13 lines outside this group |
| `REBUILD_SEMAPHORE`, `MAX_CONCURRENT_REBUILDS`, `rebuildSemaphoreForTesting`, `acquireAllRebuildPermitsForTest`, `releaseAllRebuildPermitsForTest` | permits, JVM-wide, step 5 (note 5) |
| `SMALL_REBUILD_BUDGET_VECTORS`, `SMALL_REBUILD_VECTORS_IN_FLIGHT`, `chargeSmallRebuildBudget`, `releaseSmallRebuildBudget`, `smallRebuildVectorsInFlight`, `smallRebuildBudgetVectors` | the budget for small builds is a concurrency bound that replaces a permit, JVM-wide, step 5 (note 5) |
| `rebuildGraphBeforeSearch`, `boundDeltaScanBeforeApproximateSearch` | they decide AND dispatch (a synchronous build under `graphBuildLock`, or `startAsyncGraphRebuild`): step 5. They call the policy for every number they compare |
| `startAsyncGraphRebuild`, `buildOrReuseGraphForAsyncRebuild`, `buildGraphFromScratchAsSoleOwner`, `awaitPendingSearchRebuild`, `endSearchRebuildOwnership`, `buildGraphForSearch`, `awaitSearchBuild`, `lockGraphBuild`, `guardedWaitSliceNanos`, `buildGraphFromScratchUnderRebuildPermit`, `searchRebuildPending`, `searchRebuildPublished`, `asyncRebuildThread`, `asyncRebuildInProgress`, `searchBuildThread` | threads, permits, `graphBuildLock` and its condition, the instance monitor: step 5 |
| Inactivity timer: `inactivityRebuildTask`, `inactivityBuildRunning`, `inactivityWindowEndedDuringBuild`, `beforeInactivityBuildForTest`, `lastMutationNanos`, `backgroundMaintenanceSuspensions`, `suspend/resumeBackgroundMaintenance`, `scheduleInactivityRebuild`, `armInactivityRebuild`, `InactivityTask`, `logInactivityRebuildError`, `disarmInactivityRebuild`, `runInactivityRebuild`, `leaveToRunningInactivityBuild`, `endInactivityBuild`, `startInactivityBuild`, `runInactivityBuild`, `cancelInactivityRebuildTimer`, `isInactivityRebuildArmed` and its test hooks | the timer and the monitor it shares with the async start: step 5. They call `inactivityRebuildIsWorthIt`, `inactivityRebuildScopeSize`, `getInactivityRebuildTimeoutMs` on the policy |
| `computeGraphBuildCacheCapacity(int)`, `computeGraphBuildCacheCapacity(int, long, long)`, `graphBuildCachesPlannedBytes`, `graphBuildCachePlannedBytes`, `lastGraphBuildCacheSize` | the sizing of the build cache, used by every build path (3237, 4289, 5588): step 7. The policy calls `computeGraphBuildCacheCapacity(int)` |
| `flushDeferredRebuild`, `markCloseTimeRebuildDeferred` | close path |
| `getStats`'s inline `mutationsThreshold` (14044-14047) | reads metadata and configuration directly, not the policy; unchanged |
| `graphBuildLockHeldForTest`, `graphNotYetMaterialisedForTest`, `forgetPersistedGraphSourceForTest`, `persistedGraphSourceForTest` | test hooks on state that stays |

## Locks, and where the policy meets the rest

**Locks.** None of the 28 methods takes a lock today except `admitByDemotingResidentGraph`, whose write-locked section stays in the index (Task 2). The callers keep whatever they hold:
- `startAsyncGraphRebuild` calls `isCoolingDownFromRebuildDeferral` and `getEffectiveMutationsBeforeRebuild` inside the instance monitor; the policy adds no monitor (spec: one monitor, the index's).
- The async thread calls `admitOnlineRebuild()` holding a `REBUILD_SEMAPHORE` permit and nothing else; the demotion then takes the index write lock inside `demoteResidentGraph`. Order unchanged: permit, then the index lock (spec order 1).
- `buildGraphFromScratchUnderRebuildPermit` calls `fitSearchBuildToHeap(scope)` holding a permit (or past the timeout), not `graphBuildLock`.
- `smallGraphRebuildIsDue` runs under `graphBuildLock` in `buildGraphFromScratchAsSoleOwner` and `awaitPendingSearchRebuild` (5940-5941), and without it as `stillNeeded` past the permit. It reads volatiles only.
- The build calls `resetDeltaScanWork()` in its `finally` under `graphBuildLock`, and `clearRebuildDeferral()` under the index write lock, exactly where the two lines sit today.
- `PageManager.reclaimReadCacheRAM` stays where it is called (admission), with the page manager's own synchronization.

**What the policy reads, per call, on the search path.** `recordGraphWalkCost` (one volatile read and write), `recordDeltaScanWork` (one `addAndGet`), `deltaScanOverBudget` (buffer size first, then the setting, then the graph once), `getEffectiveMutationsBeforeRebuild` (graph once, configuration). After the move: the same, plus one read of the final field `rebuildPolicy`. No allocation, before or after.

## Review Focus

- **The logger category.** A moved `log(this, ...)` logs under `VectorRebuildPolicy` and every filter on `LSMVectorIndex` stops seeing the deferral and refusal WARNINGs. Task 1's two `...WarnsOncePerStreakUnderTheIndexLogger` tests capture the `LSMVectorIndex` logger; Task 3 Step 5 greps that the new class has no `log(this`.
- **The demotion split.** The drop must keep the identity recheck under the write lock, its five writes in today's order (`graphIndex`, `persistedGraphSource`, `demotionFailureLogged`, `rebuildDeferralStreak`, `releasePooledSearchers`), and must not run when the decision said no. Covered by `VectorBuildMemoryTest.ResidentGraphDemotion` (admitted, declined, never-persisted, no credit) plus Task 1's `aDemotionDropsTheCertifiedTwinAndThePooledSearchers` and `aDemotionStartsANewDeferralStreak`.
- **A second read of the graph.** `getEffectiveMutationsBeforeRebuild`, `smallGraphRebuildIsDue`, `deltaScanOverBudget`, `admitOnlineRebuild` and `inactivityRebuildScopeSize` read `graphIndex` once into a local. A substitution that turns each use into `index.getGraphIndex()` can pair a size with another build's graph. Task 3 Step 5 greps the count of `getGraphIndex()` per moved method.
- **Construction order.** The field must be assigned before any code can reach it (`getStats` on a half-built index, the replay of a commit during open). Assigned right after `deltaBuffer` in both constructors; a missing one fails every vector test with a `NullPointerException`. `getMutationsBeforeRebuild` keeps its `metadata != null` test as `index.getMetadata() != null`.
- **The hot path.** Three calls per query move behind a field read. Task 3 Step 8 compares the benchmarks; Task 3 Step 5 greps that no moved method allocates (`new `) outside the log, refusal and demotion branches.

---

### Task 1: Pin the thresholds, the scan budget, the deferral and refusal streaks, and the demotion's drop

**Files:**
- Create: `engine/src/test/java/com/arcadedb/index/vector/VectorRebuildPolicyTest.java`
- Modify: `engine/src/test/java/com/arcadedb/index/vector/VectorBuildMemoryTest.java` (two tests in `ResidentGraphDemotion`, which already has the 24 GB-shape `Sizes` fixture)

**Interfaces:**
- Consumes: today's package-private `admitOnlineRebuild(long, long, boolean)`, `fitSearchBuildToHeap(int, long, long)`, `buildVectorGraphNow()`, `persistedGraphSourceForTest()`, `getGraphIndex()`, `getMetadata()`; public `getStats()`, `findNeighborsFromVector(float[], int)`. No reflection.
- Produces: `VectorRebuildPolicyTest`, and its package-private static nested `IndexLogCapture implements AutoCloseable` (adds a `Handler` at `Level.ALL` to `Logger.getLogger(LSMVectorIndex.class.getName())`, sets that logger to `Level.ALL`, restores both on `close()`; `List<Level> levelsOf(String fragment)` returns the levels of the captured records whose `getMessage()` contains `fragment`, in order). `VectorBuildMemoryTest` uses it.

Existing coverage, not repeated: the threshold arithmetic (`VectorDeltaScanTest.DeltaScanScaling.rebuildThresholdStopsScalingOnceTheFixedCeilingBinds`), the amortization rule and the scan trigger on all three search paths and the timer (same class), the inactivity floor and the unloaded-graph scope (`VectorRebuildLifecycleTest`), the search-build heap gate (`VectorBuildMemoryTest.SearchBuildHeapGate`, `LSMVectorIndexBuildCacheSizingTest`), the scope counted once (`SearchBuildScopeCountTest`), the online gate, the cooldown and its clearing (`VectorBuildMemoryTest.RebuildAdmissionControl`), the heap readings (`RebuildAdmissionHeapReading`), the demotion decision (`ResidentGraphDemotion`).

- [ ] **Step 1: Record the benchmark baseline on the unchanged code**

Run, on an otherwise idle machine, twice:
`mvn -o -pl engine -am test -Dgroups=benchmark -DexcludedGroups= -Dtest='com.arcadedb.index.vector.LSMVectorIndexStorageBenchmark,com.arcadedb.index.vector.VectorSearchLatencyBenchmark' -Dsurefire.failIfNoSpecifiedTests=false > "$WS/bench-before-N.log" 2>&1`
Expected: BUILD SUCCESS. Keep in the ledger, for both runs: the `insert:` microseconds of `LSMVectorIndexStorageBenchmark`, the `Inserted ... v/s` and the search latencies of `VectorSearchLatencyBenchmark` (every search records its walk cost and its delta-scan work through the policy). Same pair as steps 2 and 3.

- [ ] **Step 2: Write `VectorRebuildPolicyTest`**

`VectorRebuildPolicyTest extends TestHelper`. Before each test, on `database.getConfiguration()`: `VECTOR_INDEX_INACTIVITY_REBUILD_TIMEOUT_MS` 0, `VECTOR_INDEX_MAX_DELTA_SCAN_RATIO` 0f, `VECTOR_INDEX_REBUILD_GRAPH_RATIO` 0f, `VECTOR_INDEX_MUTATIONS_BEFORE_REBUILD` 1000, so no background or scan-triggered build moves anything under a test; each test changes what it needs. Helper `LSMVectorIndex index(final String metadataExtra, final int records)`: `CREATE VERTEX TYPE V BUCKETS 1`, `V.emb ARRAY_OF_FLOATS`, `CREATE INDEX ON V (emb) LSM_VECTOR METADATA { "dimensions": 16, "similarity": "COSINE", "maxConnections": 12, "beamWidth": 40 <metadataExtra> }`, `records` seeded random vectors in one transaction, `buildVectorGraphNow()`, returns the bucket index. Helper `void insert(final int count)`: one transaction per vector. Helper `long stat(final LSMVectorIndex index, final String key)`.

```java
@Test void thresholdsComeFromTheIndexThenTheDatabaseAndScaleWithTheGraph() {
  final LSMVectorIndex index = index(", \"mutationsBeforeRebuild\": 37", 300);
  assertThat(stat(index, "effectiveMutationsThreshold")).as("the index's own setting wins over the database's 1000").isEqualTo(37L);
  final int graphSize = index.getGraphIndex().size();
  database.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_REBUILD_GRAPH_RATIO, 0.5f);
  database.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_MAX_PENDING_MUTATIONS, 0);
  assertThat(stat(index, "effectiveMutationsThreshold")).isEqualTo(Math.max(37L, graphSize / 2));
  database.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_MAX_PENDING_MUTATIONS, 100);
  assertThat(stat(index, "effectiveMutationsThreshold")).as("the ceiling caps the ratio term").isEqualTo(100L);
}
@Test void aResidentSmallGraphIsRebuiltBySearchOnlyOnceTheThresholdIsReached() {
  // #12342: a resident graph under ASYNC_REBUILD_MIN_GRAPH_SIZE is rebuilt on the search thread only at the threshold
  final LSMVectorIndex index = index(", \"mutationsBeforeRebuild\": 50", 300);
  final long builds = stat(index, "graphRebuildCount");
  insert(10);
  index.findNeighborsFromVector(query(), 5);
  assertThat(stat(index, "graphRebuildCount")).as("10 writes are searched through the delta buffer").isEqualTo(builds);
  assertThat(stat(index, "deltaVectorsCount")).isEqualTo(10L);
  insert(40);
  index.findNeighborsFromVector(query(), 5);
  assertThat(stat(index, "graphRebuildCount")).as("the 50th write makes the next search rebuild").isEqualTo(builds + 1);
  assertThat(stat(index, "deltaVectorsCount")).isZero();
}
@Test void aBuildStartsTheScanAmortizationWindowAgain() {
  final LSMVectorIndex index = index("", 300);
  insert(20);
  index.findNeighborsFromVector(query(), 5);
  assertThat(stat(index, "deltaScanWorkSinceRebuild")).as("precondition: the search scanned the buffer").isPositive();
  index.buildVectorGraphNow();
  assertThat(stat(index, "deltaScanWorkSinceRebuild")).isZero();
}
@Test void theScanBudgetStatsAreDerivedFromTheirInputs() {
  final LSMVectorIndex index = index(", \"mutationsBeforeRebuild\": 10", 300);
  database.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_REBUILD_GRAPH_RATIO, 0.5f);
  database.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_MAX_DELTA_SCAN_RATIO, 0.05f);
  for (int i = 0; i < 5; i++)
    index.findNeighborsFromVector(query(), 5);
  final Map<String, Long> stats = index.getStats(); // one snapshot, no search in between
  final long walk = stats.get("graphWalkVisitedAvg");
  assertThat(walk).as("precondition: the searches walked the graph").isPositive();
  assertThat(stats.get("deltaScanBudget")).isEqualTo(Math.max(10L, (long) Math.max(1.0d, walk * (double) 0.05f)));
  final long work = (long) index.getGraphIndex().size() * 40; // beamWidth, not maxConnections
  assertThat(stats.get("estimatedRebuildWork")).isEqualTo(work);
  assertThat(stats.get("deltaScanWorkTarget")).isEqualTo((long) ((double) work * 0.05f));
}
@Test void anOnlineRebuildDeferralWarnsOncePerStreakUnderTheIndexLogger() {
  final LSMVectorIndex index = index("", 300);
  try (final IndexLogCapture log = new IndexLogCapture()) {
    assertThat(index.admitOnlineRebuild(0L, 0L, true)).isFalse();
    assertThat(index.admitOnlineRebuild(0L, 0L, true)).isFalse();
    index.buildVectorGraphNow(); // a build that got through ends the streak
    assertThat(index.admitOnlineRebuild(0L, 0L, true)).isFalse();
    assertThat(log.levelsOf("Deferring the graph rebuild")).containsExactly(Level.WARNING, Level.FINE, Level.WARNING);
  }
}
@Test void aSearchBuildRefusalWarnsOncePerStreakUnderTheIndexLogger() {
  final LSMVectorIndex index = index("", 300);
  try (final IndexLogCapture log = new IndexLogCapture()) {
    assertThatThrownBy(() -> index.fitSearchBuildToHeap(154_528, 1L << 20, 0L)).isInstanceOf(VectorGraphBuildRefusedException.class);
    assertThatThrownBy(() -> index.fitSearchBuildToHeap(154_528, 1L << 20, 0L)).isInstanceOf(VectorGraphBuildRefusedException.class);
    assertThat(index.fitSearchBuildToHeap(1_000, 1L << 40, 0L)).as("a build that fits ends the streak").isZero();
    assertThatThrownBy(() -> index.fitSearchBuildToHeap(154_528, 1L << 20, 0L)).isInstanceOf(VectorGraphBuildRefusedException.class);
    assertThat(log.levelsOf("searchRebuildsRefusedForMemory")).containsExactly(Level.WARNING, Level.FINE, Level.WARNING);
    assertThat(stat(index, "searchRebuildsRefusedForMemory")).isEqualTo(3L);
  }
}
```

`query()` is a fixed seeded vector. If `IndexLogCapture` captures no FINE record on the unchanged code (a logger configuration that drops FINE before the handler), assert the WARNING count instead (`filteredOn(Level.WARNING::equals)` has size 2 out of three calls) and say so in the ledger; do not change the code.

- [ ] **Step 3: Add the two demotion tests to `VectorBuildMemoryTest.ResidentGraphDemotion`**

```java
@Test void aDemotionDropsTheCertifiedTwinAndThePooledSearchers() {
  withIndex(index -> {
    final Sizes sizes = sizesOf(index);
    assertThat(index.persistedGraphSourceForTest()).as("precondition").isSameAs(index.getGraphIndex());
    assertThat(index.getStats().get("pooledGraphSearchers")).as("precondition: the fixture's search left a searcher").isPositive();
    assertThat(index.admitOnlineRebuild(sizes.availableHeapJustBelow(sizes.estimateKeepingOnHeap()), 0L, true)).isTrue();
    assertThat(index.persistedGraphSourceForTest()).as("nothing keeps the on-heap graph reachable (#12380)").isNull();
    assertThat(index.getStats().get("pooledGraphSearchers")).as("no searcher holds the old graph").isZero();
  });
}
@Test void aDemotionStartsANewDeferralStreak() {
  withIndex(index -> {
    final Sizes sizes = sizesOf(index);
    try (final VectorRebuildPolicyTest.IndexLogCapture log = new VectorRebuildPolicyTest.IndexLogCapture()) {
      assertThat(index.admitOnlineRebuild(0L, 0L, true)).isFalse();
      assertThat(index.admitOnlineRebuild(sizes.availableHeapJustBelow(sizes.estimateKeepingOnHeap()), 0L, true)).isTrue();
      assertThat(index.admitOnlineRebuild(0L, 0L, true)).isFalse();
      assertThat(log.levelsOf("Deferring the graph rebuild")).containsExactly(Level.WARNING, Level.WARNING);
    }
  });
}
```

These pin today's behavior. If one fails on the unchanged code, the test is wrong: read the code it pins and fix the test, never the code.

- [ ] **Step 4: Run them on the unchanged code**

Run: `mvn -o -q -pl engine -am test -Dtest='com.arcadedb.index.vector.VectorRebuildPolicyTest,com.arcadedb.index.vector.VectorBuildMemoryTest' -Dsurefire.failIfNoSpecifiedTests=false`
Expected: BUILD SUCCESS, 0 failures; record the count from Maven's `Results:` line.

- [ ] **Step 5: Prove each can fail**

Back up `LSMVectorIndex.java` to `$WS/LSMVectorIndex.java.orig`, then one mutation at a time, running Step 4 after each and restoring with `cp "$WS/LSMVectorIndex.java.orig" engine/src/main/java/com/arcadedb/index/vector/LSMVectorIndex.java` (never `git checkout -- file`):

| # | Mutation | Must fail |
|---|---|---|
| M1 | `getMutationsBeforeRebuild`: delete the `metadata.mutationsBeforeRebuild > 0` branch | `thresholdsComeFromTheIndex...` |
| M2 | `getEffectiveMutationsBeforeRebuild`: pass `0` for `maxPending` | `thresholdsComeFromTheIndex...` |
| M3 | `smallGraphRebuildIsDue`: drop `&& mutations >= getEffectiveMutationsBeforeRebuild()` | `aResidentSmallGraphIsRebuilt...` |
| M4 | build's `finally`: delete `deltaScanWorkSinceRebuild.set(0L);` | `aBuildStartsTheScanAmortizationWindowAgain` |
| M5 | `estimateRebuildWork`: `metadata.beamWidth` -> `metadata.maxConnections` | `theScanBudgetStatsAreDerived...` |
| M6 | `deltaScanBudget(float)`: `getMutationsBeforeRebuild()` -> `getEffectiveMutationsBeforeRebuild()` | `theScanBudgetStatsAreDerived...` |
| M7 | `admitOnlineRebuild`: `getAndIncrement() == 0` -> `getAndIncrement() >= 0` | `anOnlineRebuildDeferralWarns...` |
| M8 | build publish: delete `rebuildDeferralStreak.set(0);` (4941) | `anOnlineRebuildDeferralWarns...` |
| M9 | `admitOnlineRebuild`: `log(this, deferralLevel` -> `log(metrics, deferralLevel` | `anOnlineRebuildDeferralWarns...` (wrong logger) |
| M10 | `admitSearchBuild`: delete `searchBuildRefusalLogged = false;` | `aSearchBuildRefusalWarns...` |
| M11 | `refuseSearchBuild`: `log(this, level` -> `log(metrics, level` | `aSearchBuildRefusalWarns...` |
| M12 | demotion: delete `persistedGraphSource = null;` (6726) | `aDemotionDropsTheCertifiedTwin...` |
| M13 | demotion: delete `searchCaches.releasePooledSearchers();` (6729) | `aDemotionDropsTheCertifiedTwin...` |
| M14 | demotion: delete `rebuildDeferralStreak.set(0);` (6728) | `aDemotionStartsANewDeferralStreak` |

Expected: each named test fails. After the last restore, `git diff engine/src/main` is empty.

- [ ] **Step 6: Commit**

```bash
git add engine/src/test/java/com/arcadedb/index/vector/VectorRebuildPolicyTest.java engine/src/test/java/com/arcadedb/index/vector/VectorBuildMemoryTest.java
git commit -m "test(#15592): pin the vector rebuild thresholds, scan budget, deferral and refusal streaks and the demotion's drop"
```

---

### Task 2: The index reaches the policy's state only through the policy's methods, and the drop becomes an index method

**Files:**
- Modify: `engine/src/main/java/com/arcadedb/index/vector/LSMVectorIndex.java`

The "policy blocks" are the moved blocks of the Inventory. After this task no line outside them names one of the eight fields.

**Interfaces:**
- Produces, inside the policy blocks (they move in Task 3), package-private:
  - `void resetDeltaScanWork()`: `deltaScanWorkSinceRebuild.set(0L);`
  - `void clearRebuildDeferral()`: `lastRebuildDeferralMs = 0L; rebuildDeferralStreak.set(0);` (the comment of 4938-4939 stays at the caller)
  - `void onResidentGraphDemoted()`: `demotionFailureLogged = false; rebuildDeferralStreak.set(0);` with the comment of 6728
  - `void populateRebuildPolicyStats(Map<String, Long> stats)`: the lines 14071-14084 (`graphWalkVisitedAvg`, `deltaScanBudget`, `deltaScanWorkSinceRebuild`, `estimatedRebuildWork`, `deltaScanWorkTarget`) with their comments, `statsGraph` read once from `graphIndex`
- Produces, outside the blocks (they stay), package-private:
  - `boolean demoteResidentGraph(ImmutableGraphIndex resident, OnDiskGraphIndex twin)`: today's 6713-6732, write lock, `if (graphIndex != resident) return false;`, then `graphIndex = twin; persistedGraphSource = null; onResidentGraphDemoted(); searchCaches.releasePooledSearchers();`, unlock, `return true`. The comments of 6716-6724 move with it. Javadoc: the drop half of the demotion (spec note 4), the caller has decided and holds no lock.
  - `LSMVectorIndexMetrics metrics()`, `int mutationsSinceSerializeValue()`, `GraphState graphState()`, `boolean isPersistedGraphSource(ImmutableGraphIndex graph)` (`graph == persistedGraphSource`), `long graphPublishedAtMs()`, next to `deltaBuffer()`.
- Opened: `graphNotYetMaterialised()` private -> package-private; `ASYNC_REBUILD_MIN_GRAPH_SIZE` private -> package-private.

- [ ] **Step 1: Run the policy tests on the unchanged code**

Run: `mvn -o -q -pl engine -am test -Dtest='com.arcadedb.index.vector.VectorRebuildPolicyTest,com.arcadedb.index.vector.VectorBuildMemoryTest,com.arcadedb.index.vector.VectorDeltaScanTest,com.arcadedb.index.vector.VectorRebuildLifecycleTest,com.arcadedb.index.vector.LSMVectorIndexBuildCacheSizingTest,com.arcadedb.index.vector.SearchBuildScopeCountTest,com.arcadedb.index.vector.VectorGraphHeapReleaseTest,com.arcadedb.index.vector.LSMVectorIndexRebuildTest,com.arcadedb.index.vector.VectorGraphStalenessTest' -Dsurefire.failIfNoSpecifiedTests=false > "$WS/task-2-before.log" 2>&1; tail -30 "$WS/task-2-before.log"`
Expected: BUILD SUCCESS. Record the count from Maven's `Results:` line. A failure here is not caused by this plan and stops the task until understood.

- [ ] **Step 2: Convert every use outside the blocks**

| Where | Today | After |
|---|---|---|
| build's `finally` 3708 | `deltaScanWorkSinceRebuild.set(0L);` | `resetDeltaScanWork();` (the comment above stays) |
| build publish 4940-4941 | two resets | `clearRebuildDeferral();` (same place, under the write lock) |
| `admitByDemotingResidentGraph` 6713-6732 | the locked section | `if (!demoteResidentGraph(resident, twin)) return false;` then `twin = null;` as today |
| `getStats` 14071-14084 | five `stats.put` | `populateRebuildPolicyStats(stats);` |

Inside the blocks, replace reads of state that stays with the new methods now, so Task 3 is a cut and paste plus the substitutions of its Step 2: `persistedGraphSource` -> `isPersistedGraphSource(resident)` (6675), `graphPublishedAtMs` -> `graphPublishedAtMs()` (6554). Leave the rest (`metadata`, `graphIndex`, `indexName`, ...) for Task 3: those substitutions are mechanical and belong to the move.

- [ ] **Step 3: Check nothing outside the blocks names the state**

Run: `rtk proxy grep -n -E "\b(searchBuildRefusalLogged|pinnedAvailableHeapForTest|pinnedReclaimableCacheForTest|lastRebuildDeferralMs|rebuildDeferralStreak|demotionFailureLogged|graphWalkVisited|deltaScanWorkSinceRebuild)\b" engine/src/main/java/com/arcadedb/index/vector/LSMVectorIndex.java`
Expected: every hit is a declaration, a comment, or inside a policy block. Hits in comments outside the blocks go in the ledger.

Run: `rtk proxy grep -rn -E "getDeclared(Field|Method)\(\"(searchBuildRefusalLogged|pinnedAvailableHeapForTest|pinnedReclaimableCacheForTest|lastRebuildDeferralMs|rebuildDeferralStreak|demotionFailureLogged|graphWalkVisited|deltaScanWorkSinceRebuild|getMutationsBeforeRebuild|getEffectiveMutationsBeforeRebuild|getInactivityRebuildTimeoutMs|smallGraphRebuildIsDue|rebuildScopeSize|inactivityRebuildScopeSize|deltaScanBudget|maxDeltaScanRatio|deltaScanOverBudget|estimateRebuildWork|deltaScanWorkTarget|recordDeltaScanWork|recordGraphWalkCost|admitSearchBuild|refuseSearchBuild|admitByDemotingResidentGraph|residentGraphHeapBytes|isCoolingDownFromRebuildDeferral)\"" --include='*.java' engine/src/test server/src/test ha-raft/src/test census/src`
Expected: no output (at `97b323d014` no test reaches a moved member by reflection). Then read the reflective helpers that take the name as a variable and list the names their callers pass: `VectorLocationIndexTest` ~1034 (`mutable`, `locationsMaterialized`, `nextId`), `LSMVectorIndexBruteForceScanTest` ~392 (`ordinalToVectorId`, `residentLocations`), `ProductQuantizationTest` ~597 and ~3028, `VectorIdAllocatorAfterPartialLoadTest` ~392 (`residentLocations`), `LSMVectorIndexRebuildTest` (`REBUILD_SEMAPHORE`, `asyncRebuildThread`, `asyncRebuildInProgress`, `indexName`), `VectorRebuildLifecycleTest` (`graphBuildPool`, `graphBuildLock`). None may be a moved member.

- [ ] **Step 4: Compile and run the tests**

Run: the command of Step 1, logging to `$WS/task-2-after.log`.
Expected: BUILD SUCCESS, the Step 1 count.

- [ ] **Step 5: Commit**

```bash
git add engine/src/main/java/com/arcadedb/index/vector/LSMVectorIndex.java
git commit -m "refactor(#15592): the vector index reaches its rebuild policy state only through its methods, and the demotion's drop is its own method"
```

---

### Task 3: Move the policy blocks to `VectorRebuildPolicy`

**Files:**
- Create: `engine/src/main/java/com/arcadedb/index/vector/VectorRebuildPolicy.java`
- Modify: `engine/src/main/java/com/arcadedb/index/vector/LSMVectorIndex.java`
- Modify (call sites, all in `engine/src/test/java/com/arcadedb/index/vector/`): `VectorDeltaScanTest` (`LSMVectorIndex.computeRebuildThreshold` x8 and `LSMVectorIndex.deltaScanPaysForARebuild` x5 -> `VectorRebuildPolicy.`; `index.deltaScanWorkForTest()` x2 and `index.inactivityRebuildIsWorthIt()` x2 -> `index.rebuildPolicy().`), `VectorBuildMemoryTest` (`admitOnlineRebuild` x11, `fitSearchBuildToHeap` x4, `pinSearchBuildHeapReadingForTest` x7, and Task 1's tests), `LSMVectorIndexBuildCacheSizingTest` (`fitSearchBuildToHeap` x2), `SearchBuildScopeCountTest` (`pinSearchBuildHeapReadingForTest` x1), `VectorRebuildPolicyTest`. Mentions in comments (`VectorRebuildLifecycleTest`, `DatabaseOpenCloseLockTest`, ...) name methods whose names do not change and stay as they are.

**Interfaces:**
- Consumes: Task 2's methods; index methods `getDatabase()`, `getMetadata()`, `getName()`, `getGraphIndex()`, `getGraphFile()`, `vectorIndex()`, `deltaBuffer()`, `searchCaches()`, `computeGraphBuildCacheCapacity(int)`, and Task 2's `metrics()`, `mutationsSinceSerializeValue()`, `graphState()`, `graphNotYetMaterialised()`, `isPersistedGraphSource(ImmutableGraphIndex)`, `graphPublishedAtMs()`, `demoteResidentGraph(ImmutableGraphIndex, OnDiskGraphIndex)`.
- Produces: `final class VectorRebuildPolicy`, package-private, constructor `VectorRebuildPolicy(LSMVectorIndex index)` (stores the reference, nothing else). Package-private: the methods marked "package" in the Inventory, the two statics, and Task 2's `resetDeltaScanWork()`, `clearRebuildDeferral()`, `onResidentGraphDemoted()`, `populateRebuildPolicyStats(Map<String, Long>)`. Everything else private. The index gets `private final VectorRebuildPolicy rebuildPolicy;`, assigned right after `this.deltaBuffer = new VectorDeltaBuffer(this);` in both constructors (1543 and 1597), and `VectorRebuildPolicy rebuildPolicy()` next to `deltaBuffer()`. No delegate is left on the index.

- [ ] **Step 1: Write the failing compile check**

Retarget the tests listed above. Run: `mvn -o -q -pl engine -am test-compile`
Expected: compilation failure, `cannot find symbol ... rebuildPolicy()` / `VectorRebuildPolicy`.

- [ ] **Step 2: Move the blocks**

Cut into the new class, in source order: the eight fields with their Javadoc; `smallGraphRebuildIsDue`; `rebuildScopeSize`; the block from the Javadoc of `fitSearchBuildToHeap(int)` to the end of `isCoolingDownFromRebuildDeferral`; the thresholds; the scan budget through `deltaScanWorkForTest`; `pinSearchBuildHeapReadingForTest` and `recordDeltaScanWork`; `getInactivityRebuildTimeoutMs`, `inactivityRebuildIsWorthIt`, `inactivityRebuildScopeSize`; Task 2's methods. The only lines that change inside the moved code:
- `LogManager.instance().log(this,` -> `LogManager.instance().log(index,` (10 calls)
- `graphIndex` / `this.graphIndex` read into a local -> `index.getGraphIndex()`, once per method as today
- `graphState` -> `index.graphState()` (import `LSMVectorIndex.GraphState`); `mutationsSinceSerialize.get()` -> `index.mutationsSinceSerializeValue()`
- `metadata.x` -> `index.getMetadata().x`, `metadata != null` -> `index.getMetadata() != null`; `mutable.getDatabase()` and `getDatabase()` -> `index.getDatabase()`; `indexName` -> `index.getName()`
- `metrics.` -> `index.metrics().`; `searchCaches.` -> `index.searchCaches().`; `deltaBuffer.deltaSize()` -> `index.deltaBuffer().deltaSize()`; `vectorIndex()` -> `index.vectorIndex()`; `graphFile` -> `index.getGraphFile()`; `graphNotYetMaterialised()` -> `index.graphNotYetMaterialised()`; `computeGraphBuildCacheCapacity(` -> `index.computeGraphBuildCacheCapacity(`; `isPersistedGraphSource(`, `graphPublishedAtMs()`, `demoteResidentGraph(` -> `index.` prefixed
- `ASYNC_REBUILD_MIN_GRAPH_SIZE` -> `LSMVectorIndex.ASYNC_REBUILD_MIN_GRAPH_SIZE`
- Javadoc `{@link #...}` to a member that stayed (`rebuildGraphBeforeSearch`, `graphBuildLock`, `startAsyncGraphRebuild`, `ensureGraphAvailable`, `buildGraphFromScratch`, `buildGraphFromScratchWithRetry`, `computeGraphBuildCacheCapacity`, `ordinalToVectorId`, `persistedGraphSource`, `graphIndex`, `graphNotYetMaterialised`, `ASYNC_REBUILD_MIN_GRAPH_SIZE`, ...) -> `{@link LSMVectorIndex#...}`

Check before cutting that no moved method has a local or parameter named `index`; rename none, report one if found.

In the index, every former call goes through `rebuildPolicy.`: the "Callers outside the group" of the Inventory, `this::smallGraphRebuildIsDue` -> `rebuildPolicy::smallGraphRebuildIsDue`, and Task 2's `resetDeltaScanWork()`, `clearRebuildDeferral()`, `populateRebuildPolicyStats(stats)`, and `onResidentGraphDemoted()` inside `demoteResidentGraph`. Javadoc in the index that links a moved member links `VectorRebuildPolicy#...`. Remove imports the index no longer uses (at least `Locale`; check `VectorGraphBuildRefusedException`, `OnHeapGraphIndex`, `AtomicLong`, `ContextConfiguration`, `PageManager` with the compiler and `grep`). Class Javadoc of the new class: what it decides, that it reaches the index only through its methods, takes no lock and starts no thread (the callers hold what they hold today, the demotion's write-locked drop is the index's `demoteResidentGraph`), that its logs go to the index's logger, moved unchanged (#15592).

- [ ] **Step 3: Compile**

Run: `mvn -o -q -pl engine -am test-compile`
Expected: BUILD SUCCESS.

- [ ] **Step 4: Check the move is a move**

Run: `git diff --color-moved=dimmed-zebra HEAD -- engine/src/main/java/com/arcadedb/index/vector/ | less -R`
Expected: apart from the substitutions of Step 2, every line of the new class shows as moved. List the non-moved lines of the new class in the ledger; each must be one of those substitutions, the constructor, the class header and Javadoc, the imports, or the `index` field.

- [ ] **Step 5: Check the locks, the logger, the graph reads and the state**

Run: `rtk proxy grep -n -E "synchronized|\.lock\(|\.unlock\(|graphBuildLock|REBUILD_SEMAPHORE|new Thread|log\(this" engine/src/main/java/com/arcadedb/index/vector/VectorRebuildPolicy.java`
Expected: hits in comments only.

Run: `rtk proxy grep -c "getGraphIndex()" engine/src/main/java/com/arcadedb/index/vector/VectorRebuildPolicy.java` and read each hit.
Expected: at most one per method, in `getEffectiveMutationsBeforeRebuild`, `smallGraphRebuildIsDue`, `deltaScanOverBudget`, `admitOnlineRebuild(long, long, boolean)`, `admitByDemotingResidentGraph` (the early identity exit), `inactivityRebuildScopeSize`, `populateRebuildPolicyStats`.

Run: `rtk proxy grep -n -E "\b(searchBuildRefusalLogged|pinnedAvailableHeapForTest|pinnedReclaimableCacheForTest|lastRebuildDeferralMs|rebuildDeferralStreak|demotionFailureLogged|graphWalkVisited|deltaScanWorkSinceRebuild)\b" engine/src/main/java/com/arcadedb/index/vector/LSMVectorIndex.java`
Expected: comments only.

Run: `rtk proxy grep -n -E "\bindex\.[a-z][A-Za-z]*\b[^(A-Za-z]" engine/src/main/java/com/arcadedb/index/vector/VectorRebuildPolicy.java`
Expected: no field read of the index (`index.getMetadata().dimensions` reads the metadata's field, not the index's); hits in comments are read and ignored.

Run: `rtk proxy grep -n "new " engine/src/main/java/com/arcadedb/index/vector/VectorRebuildPolicy.java`
Expected: the field initializers, `new VectorGraphBuildRefusedException`, and nothing on the record or budget paths.

- [ ] **Step 6: Run all vector tests**

Run: `mvn -o -pl engine -am test -Dtest='com.arcadedb.index.vector.**.*Test,com.arcadedb.function.sql.vector.**.*Test,com.arcadedb.query.opencypher.CypherVectorIndexTest' -Dsurefire.failIfNoSpecifiedTests=false > "$WS/task-3-vector.log" 2>&1; tail -40 "$WS/task-3-vector.log"`
Expected: BUILD SUCCESS; count from Maven's `Results:` line. The `vector` and `slow` lanes are included (only `benchmark` is excluded by default). A failure: check it also fails on `main` at `97b323d014` before calling it unrelated.

- [ ] **Step 7: Run the HA vector tests and the census**

Run: `mvn -o -pl ha-raft -am test -Dtest='com.arcadedb.server.ha.raft.*Vector*Test' -Dsurefire.failIfNoSpecifiedTests=false > "$WS/task-3-ha.log" 2>&1; tail -30 "$WS/task-3-ha.log"`
Run: `mvn -o -pl census -am test -Dtest='com.arcadedb.census.**' -Dsurefire.failIfNoSpecifiedTests=false > "$WS/task-3-census.log" 2>&1; tail -30 "$WS/task-3-census.log"`
Expected: BUILD SUCCESS for both.

- [ ] **Step 8: Compare the benchmarks**

Run Task 1 Step 1's command twice on the same machine, logging to `$WS/bench-after-N.log`.
Expected: insert time, insert rate and search latency within the spread of the two baseline runs. A difference beyond it goes in the PR body and blocks the PR until explained.

- [ ] **Step 9: Commit**

```bash
git add engine/src/main/java/com/arcadedb/index/vector/VectorRebuildPolicy.java engine/src/main/java/com/arcadedb/index/vector/LSMVectorIndex.java engine/src/test/java/com/arcadedb/index/vector/
git commit -m "refactor(#15592): the vector rebuild thresholds, scan budget and heap admission move to VectorRebuildPolicy"
```

---

## After the tasks

- `wc -l engine/src/main/java/com/arcadedb/index/vector/LSMVectorIndex.java`: expect roughly 15,250 (about 950 fewer than 16,201). Report the number in the PR body.
- Final review: one Opus subagent over the whole branch (`git diff origin/main...HEAD`), given the spec and this plan, not the executor's conclusions. It checks the move with `--color-moved`, the lock and logger greps, the demotion's order of writes, and the step-5 boundary (no thread, timer, permit or monitor code moved).
- PR body: the commits and what each is, the index methods the new class calls (Task 3 Interfaces), the methods opened on the index (`metrics()`, `mutationsSinceSerializeValue()`, `graphState()`, `isPersistedGraphSource(...)`, `graphPublishedAtMs()`, `demoteResidentGraph(...)`, `rebuildPolicy()`, and `graphNotYetMaterialised()` and `ASYNC_REBUILD_MIN_GRAPH_SIZE` made package-private), the split of note 4, the boundary with step 5 (the "Members deliberately left" table), the benchmark figures before and after, the line count, and "no behavior change; review the move commit with `git diff --color-moved`".
- Sub-issue: open one sub-issue of #15592 for this step when the PR opens (decision 3 of the spec); the PR closes the sub-issue, not #15592.
- Merge only after one nightly performance run has passed since step 3 (#15658) merged, and wait for one after this merge before step 5 merges.

## Open questions for the maintainer

1. `getInactivityRebuildTimeoutMs` moves here as a threshold (metadata, then database setting), although only the timer reads it. The alternative is to leave it for step 5 with the timer.
2. `smallGraphRebuildIsDue` and `isCoolingDownFromRebuildDeferral` move here as decisions, although step 5's code calls them under `graphBuildLock` and the monitor. Neither takes a lock.
3. `ASYNC_REBUILD_MIN_GRAPH_SIZE` stays in the index, package-private, because the load, `flush` and the static budget read it too. Moving it to the policy would touch 13 lines outside this group.
