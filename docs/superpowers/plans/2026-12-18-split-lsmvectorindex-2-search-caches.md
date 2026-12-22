# Split LSMVectorIndex, step 2: search caches, searcher pool, heap shares - Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Move the search vector cache, the BINARY code cache, their sizing against the database's shared heap budget, and the pool of graph searchers out of `LSMVectorIndex` into one class, `VectorSearchCaches`, with no change in behavior (step 2 of #15592).

**Architecture:** `VectorSearchCaches` is a package-private final class owned by the index (`private final` field, assigned in both constructors). It owns the six fields of this group, holds `private final LSMVectorIndex index`, and reaches the index only through methods. First pin tests cover what lacks coverage (commit 1), then the index stops touching the group's fields outside the group's methods (commit 2), then those methods move as a block (commit 3), so `git diff --color-moved` shows the move.

**Tech Stack:** Java 21, JUnit 5, AssertJ, jvector.

**Spec:** `docs/superpowers/specs/2026-12-17-split-lsmvectorindex-design.md` (step 2, note 2, "How the classes fit together", "Lock order to preserve", "Easy to break without noticing", "Each PR"). Model: `docs/superpowers/plans/2026-12-18-split-lsmvectorindex-1-quantization.md`, landed as PR #15651 (`VectorProductQuantization`).

## Global Constraints

- No change to behavior, file formats, the replication protocol, settings, metrics, the keys and values of `getStats()`, log texts and levels, or public API.
- No change to locking. `SEARCH_CACHE_SIZING_LOCK` is JVM-wide and stays one `static final Object` (spec note 2). The moved code takes only the two locks it takes today: `SEARCH_CACHE_SIZING_LOCK` and the searcher pool's creation lock. It never takes the index lock, `graphBuildLock`, a rebuild permit, or the index monitor.
- The moved code reaches the index through methods, never its fields. Each index method it calls is listed in the PR body.
- The moved block contains no `log(...)` call today. If one is found, it becomes `log(index, ...)` so the logger category stays `LSMVectorIndex`.
- No new allocation on the search path; no new interface; `VectorSearchCaches` is `final`, so a call through it is monomorphic. No call through it is added inside a per-node loop: the search calls `getSearchVectorCache()`, `getSearchBinaryCodes()` and `getSearcherPool()` once per search, as today.
- Method names, comments and Javadoc are kept. A Javadoc `{@link #x}` to a member that ends up in the other class becomes `{@link LSMVectorIndex#x}` or `{@link VectorSearchCaches#x}`.
- `final` where possible, no braces around single statements, imports instead of fully qualified names, AssertJ `assertThat(...)`, no Claude author, never assert on wall-clock elapsed time.
- Only this group changes. Nothing else in `LSMVectorIndex` is moved, renamed or reformatted.
- Line numbers below are for `main` at `6dbc38d71c`; find methods by name.
- Maven runs offline, never `mvn install`, never `-Dtest='!Foo'`. `$WS` is this plan's workspace directory (`.superpowers/sdd/<plan>/`).

## Inventory

Moves = goes to `VectorSearchCaches` in Task 3. Stays = stays in the index; the reason says which later step owns it.

| Member (line) | Moves? | Why | Readers and writers outside the group today |
|---|---|---|---|
| `MIN_SEARCH_CACHE_SIZE` (230), `MIN_SEARCH_CACHE_SLOTS` (239), `SEARCH_CACHE_DECLINE_NANOS` (247) | moves, private | sizing constants, read only by the sizing | none (tests name them only in comments: `VectorSearchCacheTest` 464, 468, 784, 788; `SearchCacheFairShareTest` 47, 49) |
| `SEARCH_CACHE_SIZING_LOCK` (243) | moves, package-private `static final` | the sizing lock; JVM-wide, stays static | `buildGraphFromScratchExclusively` 4408 (sizes and charges the build cache under it) |
| `searchVectorCache` (466) | moves | own state | `publishLocationIndex` 1456 (clear); `buildGraphFromScratchReleasingResidentGraph` path 4053 (null); `drop` 14278 (null); `getStats` 14467; test reflection `VectorBuildMemoryTest.searchVectorCacheField` 800 |
| `searchBinaryCodes` (469) | moves | own state | 1459 (clear), 4054 (null), `drop` 14279 (null), `getStats` 14470 |
| `searchVectorCacheDeclinedAt`, `searchBinaryCodesDeclinedAt` (472-473) | move | own state | none |
| `searcherPool` (478), `searcherPoolLock` (479) | move | own state | `releaseBackgroundResources` 14224 (clear), `drop` 14280 (clear), `getStats` 14472 |
| `getSearchVectorCache()`, `getSearchVectorCache(LongSupplier)` (15768-15801) | move | | `searchVectorValues` 8346 (per search), `buildGraphWithChunking` 15152; tests |
| `evictFromSearchCaches(int)` (15807) | moves, package-private | | `undoReplay` 12633, `remove` 12993, `applyReplicatedPageUpdate` 15589 |
| `getSearchBinaryCodes()`, `getSearchBinaryCodes(LongSupplier)` (15823-15856) | move | | `BinaryQueryScorer` constructor 8266 (per search); tests |
| `searchCacheCapacity(long, int, int, boolean, LongSupplier)` (15891), `searchCacheWantEntries(boolean)` (16092) | move, private | | none |
| `affordableSearchCacheEntries(int, long, long, boolean)` (15986) | moves | the database's heap share | tests |
| `entriesPastTheOwedPlans`, `roundUpToPowerOfTwo`, `wantBytes` (16074-16113) | move, private static | | none |
| `fairShareBytes(long[], int, long)` (16121), `searchCacheCapacity(long, long, int)` (16211) | move, static | | tests (`SearchCacheFairShareTest`, `VectorSearchCacheTest`) |
| `searchCachesPlannedBytes()` (16146) | moves | heap share of the search caches | `availableHeapNetOfVectorCaches` 7426; tests |
| `availableHeapNetOfSearchCaches(long)` (16185) | moves | heap share left to a build | `fitSearchBuildToHeap` 6524, `admitOnlineRebuild` 6691, `computeGraphBuildCacheCapacity` 15753; tests |
| `getSearcherPool()` (16225) | moves | | `walkApproximateGraph` 9464, `walkGraph` 9489, `groupedSearch` 10676; tests |
| `releasePooledSearchers()` (16259) | moves, package-private | | build 4687, 5055, 5260; `admitByDemotingResidentGraph` 6850 |
| `searcherPoolEpoch()` (16274) | stays | reads `rebuildSnapshotGeneration` and `mutationsSinceSerialize`, graph-core counters; `LSMVectorIndexSearcherEpochTest` 65 finds it by name and keeps working | the three search sites above |
| `graphBuildCachesPlannedBytes(boolean)` (16170) | stays, in place | reads the build's charge (`graphBuildCachePlannedBytes`) and the ledger: build state (steps 4 and 7) | called by the moved `affordableSearchCacheEntries` and `availableHeapNetOfSearchCaches` |
| `graphBuildCachePlannedBytes` field, `chargeGraphBuildCache`, `releaseGraphBuildCacheCharge`, `graphBuildCacheLedger`, `graphBuildCachePlannedBytes(int, int, int)` (498, 7919-7951) | stay | the build's charge, not the search caches' | |
| `computeGraphBuildCacheCapacity` (15724, 15737) | stays | build cache sizing (steps 4 and 7) | calls `searchCaches.availableHeapNetOfSearchCaches` after Task 3 |
| `availableHeapNetOfVectorCaches(long)` (7424) | stays | the delta payload budget (step 3) | calls `searchCaches.searchCachesPlannedBytes()` after Task 3 |

The block that moves is two contiguous runs: 15761-16158 and 16175-16263 (around `graphBuildCachesPlannedBytes`, which stays where it is), plus the constants and fields above. About 520 lines leave the index; the new class is about 600 lines with its header and the methods added in Task 2.

## Locks, and where the caches meet the rest

**Locks.**
- `SEARCH_CACHE_SIZING_LOCK` (static monitor, JVM-wide): every growth of a search cache in every index of every database, and the build cache's size-and-charge in `buildGraphFromScratchExclusively` (4408), so a build cache and a search cache are never planned on the same reading. Inside it the code reads the schema's index list, other indexes' volatile cache fields and the build ledger. It takes no index lock, no `graphBuildLock`, no permit.
- The order that must hold: `locationsLoadLock` before `SEARCH_CACHE_SIZING_LOCK`. `getSearchVectorCache` and `getSearchBinaryCodes` call `searchCacheCapacity` once **outside** the lock (which may load this index's locations through `vectorIndex()`), and again inside it, when the locations are loaded. The sizing of another index's want (`searchCacheWantEntries(false)`) never loads its locations. The move keeps both calls where they are.
- The searcher pool's creation lock (`searcherPoolLock`, an instance `Object`): only the lazy creation of the pool. A leaf; nothing else synchronizes on it, so it moves with the pool.
- The index write lock: held by the callers of `clearSearchCaches` (`publishLocationIndex`), `releaseSearchCaches` (resident-graph release, `drop`) and most `releasePooledSearchers` calls. The callers keep calling at the same point inside the same locked section; the moved methods take no lock.
- Spec order 1-4 (permit, `graphBuildLock`, index lock; database read lock then index read lock; dimensions lock before the index write lock; locations before the index write lock or `graphBuildLock`) is untouched: none of those locks is taken by this group.

**What invalidates a cache, and from where.**

| Event | Effect | Caller (under) |
|---|---|---|
| Locations published (every rebuild and the renumbering compaction, #8957) | both caches cleared | `publishLocationIndex` (write lock) |
| Resident graph released before a close-time rebuild | both caches nulled, pool cleared | `buildGraphFromScratchReleasingResidentGraph` path, 4040-4058 (write lock) |
| `drop()` | both caches nulled, pool cleared | `drop` (write lock) |
| New graph published, on-disk swap, empty-index build, demotion | pool cleared | build 4687, 5055, 5260; `admitByDemotingResidentGraph` 6850 |
| Close | pool cleared, after the async and search-started build threads were joined | `releaseBackgroundResources` 14224 |
| A vector stops existing | its id evicted from both caches | `remove`, `undoReplay`, `applyReplicatedPageUpdate` |
| Corpus outgrows the cache | cache replaced by a larger one | `getSearchVectorCache` / `getSearchBinaryCodes` (sizing lock) |

**Where the caches meet the build and the rebuild policy.** The build reads vectors through the search cache (`buildGraphWithChunking`, 15152) and sizes its own cache against `availableHeapNetOfSearchCaches` under the sizing lock. The heap gates (`fitSearchBuildToHeap`, `admitOnlineRebuild`) take the same charge. The delta payload budget takes `searchCachesPlannedBytes()` off its reading (`availableHeapNetOfVectorCaches`). All of these stay in the index and call the new class.

## Review Focus

- **The loop variable `index` shadows the new field.** `affordableSearchCacheEntries` loops `for (final Index index : indexes)` and `searchCachesPlannedBytes` `for (final Index index : getDatabase().getSchema().getIndexes())`. After the move, `owner == this` must become a comparison with the owning index, and a bare `index` inside those loops would name the loop variable: `owner == index` is then always true and no sibling cache is ever charged. Task 3 renames both loop variables to `candidate`. `VectorSearchCacheTest.SearchCacheSharedBudget.theSearchCachesOfTheDatabaseShareOnePercentOfTheHeap` fails if it is missed; the task runs it.
- **One sizing lock, shared by builds and searches, across indexes.** A second lock object (an instance field, or a copy left in the index) would let a build and a search cache, or two indexes, each plan on the same heap. Task 3 Step 5 checks that the declaration exists once and that the build's `synchronized` names `VectorSearchCaches.SEARCH_CACHE_SIZING_LOCK`; `bucketIndexesGrowingAtOnceDoNotTakeTheSameRoom` and `aSearchCacheSizedDuringABuildIsChargedTheBuildCache` cover the behavior.
- **Close and drop release the pool and the caches.** The pool must still be cleared after the build threads are joined on close, and `drop()` must still null both caches before it clears the pool, under the write lock. Pinned by Task 1's `closingTheDatabaseEmptiesTheSearcherPool` and `droppingTheIndexReleasesTheSearchCachesAndThePool`.
- **A search racing a rebuild.** The three search sites read `getSearcherPool()` then `searcherPoolEpoch()`, in that order, once per search; a pooled searcher from an older graph is never handed out. The epoch stays in the index. Covered by `LSMVectorIndexSearcherPoolTest`, `GraphSearcherPoolStaleGraphTest`, `LSMVectorIndexSearcherEpochTest`, `VectorGraphHeapReleaseTest`.
- **Every index has its caches object before a sibling can size.** A sibling's sizing walks the schema and calls `owner.searchCaches()` on every `LSMVectorIndex` it finds, including one just loaded. Both constructors assign `searchCaches` as their first statement; a constructor that skips it fails a sibling's search with a `NullPointerException`. Covered by the `SearchCacheSharedBudget` and `SearchCacheFairShareTest` multi-index tests.

---

### Task 1: Pin the lifecycle of the caches and the pool

**Files:**
- Create: `engine/src/test/java/com/arcadedb/index/vector/VectorSearchCachesLifecycleTest.java`

**Interfaces:**
- Consumes: today's package-private `LSMVectorIndex.getSearcherPool()`, `getSearchVectorCache()`, `getSearchBinaryCodes()`, public `getStats()`, `buildVectorGraphNow()`, `findNeighborsFromVector(float[], int)`.
- Produces: nothing for later tasks besides the test class, extended in Task 2 and retargeted in Task 3.

Existing coverage, not repeated: sizing and the shared budget (`VectorSearchCacheTest`, `SearchCacheFairShareTest`, `LSMVectorIndexBuildCacheSizingTest`), the cache cleared by a compaction (`VectorSearchCacheTest.CompactionSearchCache`), the float cache eviction on delete (`VectorSearchCacheTest.FlatSearchCache.aDeletedVectorLeavesTheCacheAndTheAnswers`), the pool emptied at a graph swap (`VectorGraphHeapReleaseTest`) and at the resident-graph release (`VectorBuildMemoryTest`), the pool's correctness (`LSMVectorIndexSearcherPoolTest`).

- [ ] **Step 1: Record the benchmark baseline on the unchanged code**

Run, on an otherwise idle machine, twice:
`mvn -o -pl engine -am test -Dgroups=benchmark -DexcludedGroups= -Dtest='com.arcadedb.index.vector.VectorSearchLatencyBenchmark,com.arcadedb.index.vector.LSMVectorIndexStorageBenchmark' -Dsurefire.failIfNoSpecifiedTests=false > "$WS/bench-before-N.log" 2>&1`
Expected: BUILD SUCCESS; keep the latency and insert figures of both runs in the ledger. The spec asks for this comparison for step 2.

- [ ] **Step 2: Write the tests**

`VectorSearchCachesLifecycleTest extends TestHelper`. A helper `LSMVectorIndex searchedIndex(final String quantization, final int dimensions)` creates `CREATE VERTEX TYPE V BUCKETS 1`, `V.emb ARRAY_OF_FLOATS`, an `LSM_VECTOR` index with those `dimensions` and `"quantization"`, inserts 500 seeded random vectors, calls `buildVectorGraphNow()`, and runs 5 searches of `findNeighborsFromVector(v, 5)`. The index is `(LSMVectorIndex) ((TypeIndex) database.getSchema().getIndexByName("V[emb]")).getIndexesOnBuckets()[0]`.

```java
@Test void closingTheDatabaseEmptiesTheSearcherPool() {
  final LSMVectorIndex index = searchedIndex("NONE", 16);
  assertThat(index.getSearcherPool().size()).as("precondition: searches pooled a searcher").isPositive();
  reopenDatabase();
  assertThat(index.getSearcherPool().size()).as("the closed index keeps no searcher").isZero();
}
@Test void droppingTheIndexReleasesTheSearchCachesAndThePool() {
  final LSMVectorIndex index = searchedIndex("NONE", 16);
  assertThat(index.getSearcherPool().size()).isPositive();
  database.getSchema().dropIndex("V[emb]");
  assertThat(index.getSearcherPool().size()).isZero();
}
@Test void theStatsReportTheSearchCachesAndThePool() {
  final Map<String, Long> stats = searchedIndex("NONE", 16).getStats();
  assertThat(stats.get("searchVectorCacheCapacity")).isPositive();
  assertThat(stats.get("searchBinaryCodeCacheCapacity")).isZero();
  assertThat(stats.get("pooledGraphSearchers")).isPositive();
  assertThat(stats.get("vectorCacheHits") + stats.get("vectorCacheMisses")).isPositive();
}
@Test void aBinaryIndexReportsItsCodeCache() // searchedIndex("BINARY", 64): getStats().get("searchBinaryCodeCacheCapacity") positive
@Test void aDeletedVectorLeavesTheBinaryCodes() // BINARY, 64 dimensions: search with the vector of record 42 (so its code is cached),
// final BinaryCodeCache codes = index.getSearchBinaryCodes(); final int before = codes.size(); delete record 42 in a transaction;
// assertThat(codes.size()).isEqualTo(before - 1)
```

These pin today's behavior. If one fails on the unchanged code, the test is wrong: read the code it pins and fix the test, never the code.

- [ ] **Step 3: Run them on the unchanged code**

Run: `mvn -o -q -pl engine -am test -Dtest='com.arcadedb.index.vector.VectorSearchCachesLifecycleTest' -Dsurefire.failIfNoSpecifiedTests=false`
Expected: BUILD SUCCESS, 5 tests, 0 failures.

- [ ] **Step 4: Prove each can fail**

Comment out, one at a time, the pool clear in `releaseBackgroundResources`, the pool clear in `drop`, and the `codes.remove(vectorId)` line of `evictFromSearchCaches`; run Step 3 each time. Expected: the matching test fails. Restore the code (`git diff engine/src/main` empty).

- [ ] **Step 5: Commit**

```bash
git add engine/src/test/java/com/arcadedb/index/vector/VectorSearchCachesLifecycleTest.java
git commit -m "test(#15592): pin the release and the stats of the vector search caches and searcher pool"
```

---

### Task 2: The index touches the caches and the pool only through the group's methods

**Files:**
- Modify: `engine/src/main/java/com/arcadedb/index/vector/LSMVectorIndex.java`
- Modify: `engine/src/test/java/com/arcadedb/index/vector/VectorBuildMemoryTest.java` (~799, the reflective helper)
- Modify: `engine/src/test/java/com/arcadedb/index/vector/VectorSearchCachesLifecycleTest.java`

The "cache block" is 15761-16263 (from the Javadoc of `getSearchVectorCache` to the end of `releasePooledSearchers`), minus `graphBuildCachesPlannedBytes`. After this task no method outside it names `searchVectorCache`, `searchBinaryCodes`, `searchVectorCacheDeclinedAt`, `searchBinaryCodesDeclinedAt`, `searcherPool` or `searcherPoolLock`.

**Interfaces:**
- Produces, new package-private methods of the index, placed in the cache block (they move with it in Task 3):
  - `FlatVectorCache vectorCacheHeld()`: one volatile read of `searchVectorCache`, never sizes.
  - `BinaryCodeCache binaryCodesHeld()`: same for `searchBinaryCodes`.
  - `void clearSearchCaches()`: the six lines at 1456-1461 (clear both, null-checked).
  - `void releaseSearchCaches()`: `searchVectorCache = null; searchBinaryCodes = null; releasePooledSearchers();` in that order.
  - `void populateSearchCacheStats(Map<String, Long> stats)`: the five `stats.put` of 14467-14475 in the same order, with their comments.
- Made package-private: `releasePooledSearchers()`, `evictFromSearchCaches(int)`.
- Opened for Task 3 (outside the cache block, they stay): `vectorIndex()` and `hasAnyVectors()` become package-private; new `int nextIdValue()` (returns `nextId.get()`) and `boolean areLocationsMaterialized()` (returns `locationsMaterialized`), placed next to `areLocationsMaterializedForTest()`.

- [ ] **Step 1: Run the cache tests on the unchanged code**

Run: `mvn -o -q -pl engine -am test -Dtest='com.arcadedb.index.vector.VectorSearchCachesLifecycleTest,com.arcadedb.index.vector.VectorSearchCacheTest,com.arcadedb.index.vector.SearchCacheFairShareTest,com.arcadedb.index.vector.LSMVectorIndexSearchCacheTest,com.arcadedb.index.vector.LSMVectorIndexBuildCacheSizingTest,com.arcadedb.index.vector.LSMVectorIndexSearcherPoolTest,com.arcadedb.index.vector.LSMVectorIndexSearcherEpochTest,com.arcadedb.index.vector.GraphSearcherPoolStaleGraphTest,com.arcadedb.index.vector.VectorGraphHeapReleaseTest,com.arcadedb.index.vector.BinaryQuantizedSearchTest,com.arcadedb.index.vector.VectorBuildMemoryTest' -Dsurefire.failIfNoSpecifiedTests=false > "$WS/task-2-before.log" 2>&1; tail -30 "$WS/task-2-before.log"`
Expected: BUILD SUCCESS. Record the count from Maven's `Results:` line. A failure here is not caused by this plan and stops the task until understood.

- [ ] **Step 2: Replace the reflective read in `VectorBuildMemoryTest`**

`searchVectorCacheField(index)` becomes `index.vectorCacheHeld()` at both call sites (687, 700); delete the helper and the `Field` import if unused. The `throws Exception`/`try` around the call at 700 goes if nothing else in it throws.

- [ ] **Step 3: Extend the drop pin test**

In `droppingTheIndexReleasesTheSearchCachesAndThePool` add, before the drop, `assertThat(index.vectorCacheHeld()).isNotNull();` and after it `assertThat(index.vectorCacheHeld()).isNull();` and `assertThat(index.binaryCodesHeld()).isNull();`.

- [ ] **Step 4: Convert every use outside the cache block**

| Where | Today | After |
|---|---|---|
| `publishLocationIndex` 1456-1461 | clears both caches | `clearSearchCaches();` (the comment above it stays at the caller) |
| resident-graph release 4053-4055 | two nulls and `releasePooledSearchers()` | `releaseSearchCaches();` |
| `releaseBackgroundResources` 14224-14226 | inline pool clear | `releasePooledSearchers();` (same place, after the threads are joined; its comment stays) |
| `drop` 14278-14281 | two nulls and inline pool clear | `releaseSearchCaches();` (same place, before `ordinalToVectorId = new int[0]`) |
| `getStats` 14467-14475 | five `stats.put` | `populateSearchCacheStats(stats);` |

- [ ] **Step 5: Check that nothing outside the block names the state**

Run: `rtk proxy grep -n -E "\b(searchVectorCache|searchBinaryCodes|searchVectorCacheDeclinedAt|searchBinaryCodesDeclinedAt|searcherPool|searcherPoolLock)\b" engine/src/main/java/com/arcadedb/index/vector/LSMVectorIndex.java`
Expected: every hit is a field declaration, a comment, or inside the cache block. Write the hits outside the block into the ledger; it must hold only comments.

Run: `rtk proxy grep -rn -E "\"(searchVectorCache|searchBinaryCodes|searcherPool|searcherPoolLock|searchVectorCacheDeclinedAt|searchBinaryCodesDeclinedAt|SEARCH_CACHE_SIZING_LOCK|SEARCH_CACHE_DECLINE_NANOS|MIN_SEARCH_CACHE_SIZE|MIN_SEARCH_CACHE_SLOTS|releasePooledSearchers|evictFromSearchCaches|searchCacheCapacity|searchCacheWantEntries|affordableSearchCacheEntries|fairShareBytes|getSearchVectorCache|getSearchBinaryCodes|getSearcherPool)\"" engine/src/test server/src/test ha-raft/src/test census/src`
Expected: no output. Then read every reflective helper that takes the member name as a variable (`VectorLocationIndexTest` ~1035, `LSMVectorIndexBruteForceScanTest` ~393, `ProductQuantizationTest` ~597 and ~3028, `VectorIdAllocatorAfterPartialLoadTest` ~393, `LSMVectorIndexConcurrentRebuildVisibilityTest` ~238) and list the names each caller passes in the ledger: none may be a moved member. At `6dbc38d71c` the only reflective reach into this group is the one replaced in Step 2.

- [ ] **Step 6: Compile and run the tests**

Run: the command of Step 1, logging to `$WS/task-2-after.log`.
Expected: BUILD SUCCESS, the Step 1 count (the lifecycle test counts the same five tests).

- [ ] **Step 7: Commit**

```bash
git add engine/src/main/java/com/arcadedb/index/vector/LSMVectorIndex.java engine/src/test/java/com/arcadedb/index/vector/VectorBuildMemoryTest.java engine/src/test/java/com/arcadedb/index/vector/VectorSearchCachesLifecycleTest.java
git commit -m "refactor(#15592): the vector index reaches its search caches and searcher pool only through their methods"
```

---

### Task 3: Move the cache block to `VectorSearchCaches`

**Files:**
- Create: `engine/src/main/java/com/arcadedb/index/vector/VectorSearchCaches.java`
- Modify: `engine/src/main/java/com/arcadedb/index/vector/LSMVectorIndex.java`
- Modify (call sites move from `index.x(...)` to `index.searchCaches().x(...)`, statics to `VectorSearchCaches.x(...)`): `VectorSearchCacheTest`, `SearchCacheFairShareTest`, `LSMVectorIndexSearchCacheTest`, `LSMVectorIndexBuildCacheSizingTest`, `BinaryQuantizedSearchTest`, `VectorConcurrentCommitTest`, `VectorGraphHeapReleaseTest`, `VectorReplicatedCompactionTest`, `VectorBuildMemoryTest`, `VectorSearchCachesLifecycleTest` (all in `engine/src/test/java/com/arcadedb/index/vector/`)

**Interfaces:**
- Consumes: Task 2's methods, now members of the new class; the index methods `getDatabase()`, `getMetadata()`, `getTypeIndex()`, `vectorIndex()`, `hasAnyVectors()`, `nextIdValue()`, `areLocationsMaterialized()`, `graphBuildCachesPlannedBytes(boolean)`, `searchCaches()`.
- Produces: `final class VectorSearchCaches`, package-private, constructor `VectorSearchCaches(LSMVectorIndex index)` (stores the reference, nothing else). Package-private: `static final Object SEARCH_CACHE_SIZING_LOCK`; `getSearchVectorCache()`, `getSearchVectorCache(LongSupplier)`, `getSearchBinaryCodes()`, `getSearchBinaryCodes(LongSupplier)`, `vectorCacheHeld()`, `binaryCodesHeld()`, `evictFromSearchCaches(int)`, `clearSearchCaches()`, `releaseSearchCaches()`, `populateSearchCacheStats(Map<String, Long>)`, `getSearcherPool()`, `releasePooledSearchers()`, `affordableSearchCacheEntries(int, long, long, boolean)`, `searchCachesPlannedBytes()`, `availableHeapNetOfSearchCaches(long)`, `static fairShareBytes(long[], int, long)`, `static searchCacheCapacity(long, long, int)`. Everything else private. The index gets `private final VectorSearchCaches searchCaches;`, assigned as the first statement of both constructors (near 1665 and 1709), and `VectorSearchCaches searchCaches()`. No delegates are left on the index.

- [ ] **Step 1: Write the failing compile check**

Retarget the tests listed above: `index.getSearchVectorCache(...)` -> `index.searchCaches().getSearchVectorCache(...)`, likewise `getSearchBinaryCodes`, `getSearcherPool`, `affordableSearchCacheEntries`, `searchCachesPlannedBytes`, `availableHeapNetOfSearchCaches`, `vectorCacheHeld`, `binaryCodesHeld`; `LSMVectorIndex.searchCacheCapacity(` and `LSMVectorIndex.fairShareBytes(` -> `VectorSearchCaches.`. Comments naming `LSMVectorIndex.MIN_SEARCH_CACHE_SIZE`/`_SLOTS` name `VectorSearchCaches.` instead. `graphBuildCachesPlannedBytes`, `availableHeapNetOfVectorCaches` and `getStats` stay on the index.

Run: `mvn -o -q -pl engine -am test-compile`
Expected: compilation failure, `cannot find symbol ... searchCaches()` / `VectorSearchCaches`.

- [ ] **Step 2: Move the block**

Cut into the new class, in source order: the four constants with their comments, the six fields with their comments, then the cache block's two runs (leave `graphBuildCachesPlannedBytes` in the index where it is). The only lines that change inside the moved code:
- `metadata.` -> `index.getMetadata().` (where one method reads it several times, read it once into `final LSMVectorIndexMetadata metadata = index.getMetadata();` so the body lines stay as they are)
- `mutable.getDatabase()` and `getDatabase()` -> `index.getDatabase()`; `getTypeIndex()` -> `index.getTypeIndex()`
- `nextId.get()` -> `index.nextIdValue()`; `vectorIndex()` -> `index.vectorIndex()`; `locationsMaterialized` -> `index.areLocationsMaterialized()`; `hasAnyVectors()` -> `index.hasAnyVectors()`
- `graphBuildCachesPlannedBytes(` -> `index.graphBuildCachesPlannedBytes(`
- the loop variable `index` in `affordableSearchCacheEntries` and `searchCachesPlannedBytes` -> `candidate`; then `owner == this` / `owner != this` -> `owner == index` / `owner != index`
- `owner.searchVectorCache` -> `owner.searchCaches().searchVectorCache`, `owner.searchBinaryCodes` -> `owner.searchCaches().searchBinaryCodes`, `owner.searchCacheWantEntries(` -> `owner.searchCaches().searchCacheWantEntries(`, `owner.metadata` -> `owner.getMetadata()`, `owner.typeIndex` -> `owner.getTypeIndex()`, `owner.hasAnyVectors()` unchanged
- Javadoc `{@link #...}` to a member that stayed (`graphIndex`, `rebuildSnapshotGeneration`, `mutationsSinceSerialize`, `fitSearchBuildToHeap`, `admitOnlineRebuild`, `graphBuildCachePlannedBytes`, `graphBuildCachesPlannedBytes`) -> `{@link LSMVectorIndex#...}`

In the index, every former call goes through `searchCaches.`: the per-search sites (8266, 8346, 9464, 9489, 10676), the build (15152), the heap gates (6524, 6691), `computeGraphBuildCacheCapacity` (15753), `availableHeapNetOfVectorCaches` (7426), the evictions (12633, 12993, 15589), the pool releases (4687, 5055, 5260, 6850, close), Task 2's five call sites, and `synchronized (VectorSearchCaches.SEARCH_CACHE_SIZING_LOCK)` at 4408. Javadoc in the index that links a moved member (3702, 6519, 6683, 7449, 15715 and the neighbours `grep` finds) links `VectorSearchCaches#...`. Remove imports the index no longer uses. Class Javadoc of the new class: what it owns, that it reaches the index only through its methods, that its sizing lock is JVM-wide (#12391), moved unchanged (#15592).

- [ ] **Step 3: Compile**

Run: `mvn -o -q -pl engine -am test-compile`
Expected: BUILD SUCCESS.

- [ ] **Step 4: Check the move is a move**

Run: `git diff --color-moved=dimmed-zebra HEAD -- engine/src/main/java/com/arcadedb/index/vector/ | less -R`
Expected: apart from the substitutions of Step 2, every line of the new class shows as moved. List the non-moved lines of the new class in the ledger; each must be one of those substitutions, the constructor, the class header, or the `index` field.

- [ ] **Step 5: Check the lock and the state**

Run: `rtk proxy grep -rn "SEARCH_CACHE_SIZING_LOCK" engine/src/main/java`
Expected: one declaration (`static final Object SEARCH_CACHE_SIZING_LOCK = new Object();` in `VectorSearchCaches`), the two `synchronized` in it, and `synchronized (VectorSearchCaches.SEARCH_CACHE_SIZING_LOCK)` in the index. Nothing else.

Run: `rtk proxy grep -n -E "\b(searchVectorCache|searchBinaryCodes|searcherPool|searcherPoolLock|DeclinedAt)\b" engine/src/main/java/com/arcadedb/index/vector/LSMVectorIndex.java`
Expected: comments only.

Run: `rtk proxy grep -n -E "\bindex\.[a-z][A-Za-z]*\b[^(]" engine/src/main/java/com/arcadedb/index/vector/VectorSearchCaches.java`
Expected: no field read of the index (every `index.` in code is a method call); hits inside comments are read and ignored.

- [ ] **Step 6: Run all vector tests**

Run: `mvn -o -pl engine -am test -Dtest='com.arcadedb.index.vector.**.*Test,com.arcadedb.function.sql.vector.**.*Test,com.arcadedb.query.opencypher.CypherVectorIndexTest' -Dsurefire.failIfNoSpecifiedTests=false > "$WS/task-3-vector.log" 2>&1; tail -40 "$WS/task-3-vector.log"`
Expected: BUILD SUCCESS; count from Maven's `Results:` line. The `vector` and `slow` lanes are included (only `benchmark` is excluded by default). A failure: check it also fails on `main` at `6dbc38d71c` before calling it unrelated (known flaky on `main`: `VectorGraphStalenessTest.aSessionThatInsertsBeforeItSearchesStillReusesThePersistedGraphAsAPrefix`, `LSMVectorIndexEuclideanOrderingTest.euclideanRecallAtSmallCoordinateScalesOnABuiltGraph`).

- [ ] **Step 7: Run the HA vector tests and the census**

Run: `mvn -o -pl ha-raft -am test -Dtest='com.arcadedb.server.ha.raft.*Vector*Test' -Dsurefire.failIfNoSpecifiedTests=false > "$WS/task-3-ha.log" 2>&1; tail -30 "$WS/task-3-ha.log"`
Run: `mvn -o -pl census -am test -Dtest='com.arcadedb.census.**' -Dsurefire.failIfNoSpecifiedTests=false > "$WS/task-3-census.log" 2>&1; tail -30 "$WS/task-3-census.log"`
Expected: BUILD SUCCESS for both. The HA run covers `evictFromSearchCaches` from `applyReplicatedPageUpdate`.

- [ ] **Step 8: Compare the benchmarks**

Run Task 1 Step 1's command twice on the same machine, logging to `$WS/bench-after-N.log`.
Expected: search latency and insert throughput within the spread of the two baseline runs. A difference beyond it goes in the PR body and blocks the PR until explained.

- [ ] **Step 9: Commit**

```bash
git add engine/src/main/java/com/arcadedb/index/vector/VectorSearchCaches.java engine/src/main/java/com/arcadedb/index/vector/LSMVectorIndex.java engine/src/test/java/com/arcadedb/index/vector/
git commit -m "refactor(#15592): search caches, searcher pool and heap shares move to VectorSearchCaches"
```

---

## After the tasks

- `wc -l engine/src/main/java/com/arcadedb/index/vector/LSMVectorIndex.java`: expect roughly 16,550 (about 500 fewer). Report the number in the PR body.
- PR body: the three commits and what each is, the index methods the new class calls (Task 3 Interfaces), the methods opened on the index (`vectorIndex`, `hasAnyVectors`, `nextIdValue`, `areLocationsMaterialized`, `searchCaches`), the benchmark figures before and after, the line count, and "no behavior change; review commit 3 with `git diff --color-moved`".
- Sub-issue: open one sub-issue of #15592 for this step when the PR opens (decision 3 of the spec); the PR closes the sub-issue, not #15592.
- Merge only after one nightly performance run has passed since step 1 merged, and wait for one after this merge before step 3 merges.
