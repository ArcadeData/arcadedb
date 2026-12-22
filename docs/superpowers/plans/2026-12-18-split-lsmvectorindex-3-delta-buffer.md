# Split LSMVectorIndex, step 3: delta buffer, payload count, budget - Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Move the delta buffer (the list of vectors written since the last graph build), the count of the payloads it keeps on the heap, its charge to the database's ledger and its heap budget out of `LSMVectorIndex` into one class, `VectorDeltaBuffer`, with no change in behavior (step 3 of #15592).

**Architecture:** `VectorDeltaBuffer` is a package-private final class owned by the index (`private final` field, assigned next to `searchCaches` before anything else in both constructors). It owns the six members of this group, holds `private final LSMVectorIndex index`, and reaches the index only through methods. It takes no lock: its writers keep calling it under the index write lock, and the two assertions that check that stay. First pin tests cover what lacks coverage (commit 1), then the index stops touching the group's fields outside the group's methods (commit 2), then those methods move (commit 3), so `git diff --color-moved` shows the move.

**Tech Stack:** Java 21, JUnit 5, AssertJ, jvector.

**Spec:** `docs/superpowers/specs/2026-12-17-split-lsmvectorindex-design.md` (step 3, note 3, "How the classes fit together", "Lock order to preserve", "Easy to break without noticing", "Each PR"). Models: `docs/superpowers/plans/2026-12-18-split-lsmvectorindex-2-search-caches.md` (landed as PR #15656, `VectorSearchCaches`) and the step 1 plan (PR #15651).

## Global Constraints

- No change to behavior, file formats, the replication protocol, settings, metrics, the keys, values and order of `getStats()`, log texts and levels, or public API.
- No change to locking. The moved code takes no lock: not the index lock, not `graphBuildLock`, not a rebuild permit, not the index monitor. The two `assert lock.isWriteLockedByCurrentThread()` of `queueDeltaEntry` and `recountDeltaResidentPayloads` stay, with their messages, as `assert index.isWriteLockedByCurrentThread() : "..."` (spec, "How the classes fit together"). They stay `assert`, never an `if`.
- Note 3 of the spec, verbatim: "The list is an `ArrayList` in a volatile field, changed in place under the write lock and replaced by the build and the renumbering. Both behaviors stay. Queuing a vector must not allocate more than today."
- The buffer hands out the list itself, never a copy or a wrapper: the delta scans, `TransactionVectorOverlay.augment` (which returns the committed list itself when it has nothing to add) and the grouped search's cursors (which index into it by position) rely on that identity.
- The moved code reaches the index through methods, never its fields. Each index method it calls is listed in the PR body.
- The moved block contains no `log(...)` call today. If one is found, it becomes `log(index, ...)`.
- No new allocation on the insert, commit, replication or search path; no new interface; `VectorDeltaBuffer` is `final`. No lambda is wrapped or added: the three `removeIf` sites pass the lambda they pass today.
- `DeltaVectorEntry` stays nested in `LSMVectorIndex` (see Open questions). `deltaVectorOf`, `readDeltaEntriesFor`, `readUnreachableEntries`, `requeueIntoDeltaBufferForTest`, `mergedDelta` and every delta scan stay in the index.
- Method names, comments and Javadoc are kept. A Javadoc `{@link #x}` to a member that ends up in the other class becomes `{@link LSMVectorIndex#x}` or `{@link VectorDeltaBuffer#x}`.
- `final` where possible, no braces around single statements, imports instead of fully qualified names, AssertJ `assertThat(...)`, no Claude author, never assert on wall-clock elapsed time.
- Only this group changes. Nothing else in `LSMVectorIndex` is moved, renamed or reformatted.
- Line numbers below are for `main` at `8dd78a29e0`; find methods by name.
- Maven runs offline, never `mvn install`, never `-Dtest='!Foo'`. `$WS` is this plan's workspace directory (`.superpowers/sdd/<plan>/`).

## Inventory

Moves = goes to `VectorDeltaBuffer` in Task 3. Stays = stays in the index; the reason says which later step owns it.

| Member (line) | Moves? | Why | Readers and writers outside the group today |
|---|---|---|---|
| `deltaVectors` (550), `volatile List<DeltaVectorEntry>` | moves, private | the buffer | renumbering 1254-1260; `readUnreachableEntries` 3363-3365; stale-prefix reuse 3124-3126; build snapshot 4433, 4439; build trim 5029, 5050; build publish 4643, 5215; `rebuildScopeSize` 6374; search 9623, 9838, 9929, 10441, 10535, 10548, 11417, 11690, `mergedDelta` 11928; `undoReplay` 12590-12593, 12642, 12659; `remove` 12956-12964; `getStats` 14370; `takeDeltaEntryForTest` 15264-15266; `applyReplicatedPageUpdate` 15546-15552; `deltaScanOverBudget` 15910; test reflection `LSMVectorIndexConcurrentRebuildVisibilityTest.diagnose` 165 |
| `deltaResidentPayloads` (595), `AtomicInteger` | moves, private | the payload count | `getStats` 14373 |
| `deltaPayloadAccount` (632), `VectorDeltaPayloadLedger.Account` | moves, private | the charge to the database's ledger | `onSuperseded` 14073, `releaseBackgroundResources` 14090 (close) |
| `DeltaPayloadBudget` record (642), `deltaPayloadBudget` (646), `DELTA_PAYLOAD_CAPACITY_TTL_MS` (649) | move, private | the cached budget | none |
| `queueDeltaEntry(DeltaVectorEntry)` (7265) | moves, package-private | the one door in | build 5053; `requeueIntoDeltaBufferForTest` 8691; `putBatchUnderLock` 12216; `put` 12813; `applyReplicatedPageUpdate` 15531; `appendToDeltaBuffer` 3322 |
| `appendToDeltaBuffer(List)` (3309) | moves, package-private | dedup append | loads 2681, 2953; stale-prefix reuse 3187, 3188 |
| `admitDeltaPayload()` (7302), `chargeDeltaResidentPayloads(int)` (7333), `deltaPayloadLedger()` (7338), `deltaPayloadBudget()` (7355), `computeDeltaPayloadBudget(long, long, long)` (7417), `deltaPayloadCapacity(DeltaPayloadBudget)` (7474) | move, private | | none |
| `deltaResidentPayloadsChanged(int)` (7315) | moves, package-private | | `undoReplay` 12601, 12649; `remove` 12974; `takeDeltaEntryForTest` 15268; `applyReplicatedPageUpdate` 15560 |
| `recountDeltaResidentPayloads()` (7323) | moves, package-private | | renumbering 1261; build 5051 |
| `availableHeapNetOfVectorCaches(long)` (7378) | moves, package-private | the heap reading the budget is sized on (left here by step 2) | `deltaPayloadBudget()`; `VectorSearchCacheTest` 832 |
| `deltaPayloadCapacity()` (7442) | moves, package-private | | `openTransactionOverlay` 11774; `getStats` 14374 |
| `computeDeltaPayloadCapacity(long, long)` (7461), `pinDeltaPayloadHeapForTest(long, long)` (7469) | move, package-private | test seams | `VectorDeltaScanTest` 899, 906, 965, 992, 1017 |
| `DeltaVectorEntry` (521) | stays | shared type: `TransactionVectorOverlay`, `VectorIndexReplayUndo`, the delta scans and three tests name it as `LSMVectorIndex.DeltaVectorEntry` | |
| `deltaVectorOf(DeltaVectorEntry)` (7493) | stays | reads the pages and the records; delta scans (step 9) | 8150, 8244, 8986 |
| `readDeltaEntriesFor`, `readUnreachableEntries`, `unreachableVectorIdsOf` (3272, 3355) | stay | I/O of the load and the stale-prefix reuse (step 8); call the buffer | |
| `requeueIntoDeltaBufferForTest(RID)` (8679), `takeDeltaEntryForTest(int)` (15261) | stay | take the index write lock (not thin delegates); call the buffer | `GroupedVectorSearchTest`, `VectorDeltaScanTest`, `LSMVectorIndexRebuildRacingWritesTest` |
| `mergedDelta(TransactionVectorOverlay)` (11927) | stays | search (step 9) | |
| `deltaScanWorkSinceRebuild`, `deltaScanBudget`, `deltaScanOverBudget`, `rebuildScopeSize` | stay | rebuild policy (step 4); read `deltaSize()` | |
| `lock` (279) | stays | new `boolean isWriteLockedByCurrentThread()` for the two assertions | |

About 330 lines leave the index (the 242-line block 7242-7483, `appendToDeltaBuffer`, the fields with their Javadoc); the new class is about 450 lines with its header and the methods added in Task 2.

## Locks, and where the buffer meets the rest

**Locks.**
- The index write lock guards every change to the list, the payload count and the ledger charge. Every writer above holds it: `put`, `putBatchUnderLock`, `remove`, `undoReplay`, `applyReplicatedPageUpdate`, the build's publish, the loads' publish, the renumbering (inside the compaction's swap, comment at 1050-1056), and the two test helpers. `queueDeltaEntry` and `recountDeltaResidentPayloads` assert it; the move keeps both assertions.
- The index read lock: `readUnreachableEntries` and the stale-prefix reuse read the queued ids under it (3120, 3361); the build's payload snapshot iterates under it (4434); a search reads the list inside `underSearchLocks` (database read lock, then index read lock), so no writer changes it in place while a scan walks it.
- Without any lock: the size reads that bound a search before it takes its locks (9623, 9838, 10441, 10535, comment at 10526 says a stale read is fine there), `rebuildScopeSize`, `deltaScanOverBudget`, `getStats`. These are one volatile read and `size()` today, and stay so.
- The `Account` and the ledger synchronize on themselves (`tryCharge`, `set`, `close`): leaves, taken only under the write lock or at close.
- `onSuperseded` runs on the index monitor and closes the account there; the moved `closeDeltaPayloadAccount()` is not `synchronized`, so it adds no monitor and keeps the one the caller holds.
- Spec order 1-4 (permit, `graphBuildLock`, index lock; database read lock then index read lock; dimensions lock before the index write lock; locations before the index write lock or `graphBuildLock`) is untouched: the buffer takes none of those locks. `appendToDeltaBuffer` is still called under `graphBuildLock` plus the write lock by the loads, exactly where it is today.

**Volatile publication.** The list is replaced, never cleared, by the build (`this.deltaVectors = remaining`, 5050) and the renumbering (1260). A search that read the old list keeps a list nobody changes any more; one that reads after sees the new one. Everything else changes the list in place under the write lock (`add`, `removeIf`, `remove`). Both behaviors stay; Task 1 pins both.

| Event | Effect on the buffer | Caller (under) |
|---|---|---|
| `put` / `putBatchUnderLock` (commit replay) | one entry queued, payload admitted against the budget | write lock |
| `remove` (delete replay) | entries of the RID removed, payloads given back, dropped entries recorded for undo | write lock |
| `undoReplay` (aborted commit) | allocated ids removed; dropped entries re-added as they were (no budget); lifted ids re-added without payload | write lock |
| `applyReplicatedPageUpdate` (follower) | new ids queued without payload; tombstoned ids removed, payloads given back | write lock |
| Load of a persisted graph, stale-prefix reuse | gap and unreachable entries appended, dedup by id | `graphBuildLock` + write lock |
| Build publish | list replaced by the survivors, count recounted, orphans queued | write lock |
| Renumbering compaction | list replaced by the renumbered copy, count recounted | write lock |
| `onSuperseded`, `releaseBackgroundResources` (close, drop) | account closed: the ledger stops counting this index | index monitor / none |
| `getStats` | three keys read | none |

**What allocates when a vector is queued today** (`put`, 12809-12813): the caller's `float[]` to `VectorFloat` conversion (`vts.createFloatVector`) and the `DeltaVectorEntry`; inside `queueDeltaEntry`, nothing on the common path (`isUnscorable` and `admitDeltaPayload` allocate nothing, `tryCharge` is a synchronized compare), the `ArrayList` growth when its array is full (amortized), a second `DeltaVectorEntry` only when the payload is declined, and once per second per index a `DeltaPayloadBudget` record plus whatever `availableHeapNetOfVectorCaches` allocates walking the schema. After the move: the same, plus nothing. The buffer object is allocated once per index, in the constructor, and its `ArrayList` replaces the one the index's field initializer allocates today.

## Review Focus

- **A copy, a wrapper or a second reference of the list.** A `deltaEntries()` that returns `List.copyOf`, `Collections.unmodifiableList`, or a list cached in another field would allocate per search, break `augment`'s identity and the grouped cursors' positions, or let a writer mutate a list a search is not reading. Task 1's `aWriteChangesTheBufferInPlace` and `aBuildReplacesTheBufferAndLeavesTheOldOneAlone` pin identity in both directions; Task 3 Step 5 greps that `deltaVectors` is assigned only in its declaration, `replaceDeltaEntries` and `renumberDeltaEntries`.
- **Payload count drift on a removal or a restore.** Three sites remove with a counting lambda and then call `deltaResidentPayloadsChanged(-n)`; `undoReplay` restores entries as they were and calls it with `+n`. A sign slip, a restore routed through `queueDeltaEntry` (which would re-admit and could strip a payload), or a dropped call leaves the ledger off by bytes forever. Covered by `VectorDeltaScanTest.DeltaBufferHeapBound.deletingBufferedRecordsGivesTheirBudgetBack`, `VectorAbortedCommitOracleTest` (compares `deltaResidentVectors`), `VectorReplicaApplyOracleTest` and the HA vector tests; Task 3 Step 5 greps each `removeDeltaEntriesIf` call is followed by `deltaResidentPayloadsChanged(-`.
- **The budget's heap reading.** `availableHeapNetOfVectorCaches` must still take off `searchCaches().searchCachesPlannedBytes()` and `graphBuildCachesPlannedBytes(true)` (this index's own build included) and still answer the raw reading on `DatabaseIsClosedException | DatabaseOperationException`. Covered by `VectorSearchCacheTest.BuildCacheChargedToSearchCaches.aSearchCacheSizedDuringABuildIsChargedTheBuildCache` (it reads `buildingHeapForDeltas`) and `VectorDeltaScanTest.DeltaBufferHeapBound` (auto-sized and shared budgets).
- **The write-lock assertion lost or turned into a check.** Dropped, a future caller without the lock corrupts the count silently; turned into an `if`, every insert pays a lock-state read. Task 1's `queuingWithoutTheWriteLockTripsTheAssertion` and `recountingWithoutTheWriteLockTripsTheAssertion` pin both messages; Task 3 Step 5 greps that both lines start with `assert`.
- **Close, supersede and drop.** Both `onSuperseded` (under the index monitor) and `releaseBackgroundResources` must still close the account, or a retired or dropped index keeps its payloads charged to the database. Covered by `VectorDeltaScanTest.DeltaBufferHeapBound.anIndexThatIsRetiredOrDroppedGivesItsShareBack`. The buffer must exist before any of these can run: a constructor that does not assign it fails every test with a `NullPointerException`.

---

### Task 1: Pin the identity of the list, the renumbering and the lock assertions

**Files:**
- Create: `engine/src/test/java/com/arcadedb/index/vector/VectorDeltaBufferLifecycleTest.java`

**Interfaces:**
- Consumes: today's package-private `LSMVectorIndex.buildVectorGraphNow()`, `setAfterBuildPoolTakenForTest(Runnable)`, `residentLocationsForTest()`, public `getStats()`, `findNeighborsFromVector(float[], int)`; by reflection (replaced in Task 2): field `deltaVectors`, methods `queueDeltaEntry(DeltaVectorEntry)` and `recountDeltaResidentPayloads()`.
- Produces: the test class, retargeted in Tasks 2 and 3.

Existing coverage, not repeated: the budget, its sharing and the ledger (`VectorDeltaScanTest.DeltaBufferHeapBound`, `VectorDeltaPayloadLedgerTest`), payloads given back on delete, retire and drop (same class), the re-queued gap and orphans through the door (same class), the counters after an aborted commit (`VectorAbortedCommitOracleTest`), the counters on a follower (`VectorReplicaApplyOracleTest`), search visibility during a renumbering compaction (`VectorGraphStalenessTest.SearchDuringCompaction`), the heap reading net of the caches (`VectorSearchCacheTest.BuildCacheChargedToSearchCaches`).

- [ ] **Step 1: Record the benchmark baseline on the unchanged code**

Run, on an otherwise idle machine, twice:
`mvn -o -pl engine -am test -Dgroups=benchmark -DexcludedGroups= -Dtest='com.arcadedb.index.vector.LSMVectorIndexStorageBenchmark,com.arcadedb.index.vector.VectorSearchLatencyBenchmark' -Dsurefire.failIfNoSpecifiedTests=false > "$WS/bench-before-N.log" 2>&1`
Expected: BUILD SUCCESS. Keep in the ledger, for both runs: the `insert:` microseconds of `LSMVectorIndexStorageBenchmark` (10,000 vectors through `put` and commit, every one queued into the buffer), the `Inserted ... v/s` of `VectorSearchLatencyBenchmark`, and its search latencies (the delta scans read the buffer). These are the two benchmarks that time inserts into a vector index; step 2 used the same pair, so the nightly comparison stays like for like.

- [ ] **Step 2: Write the tests**

`VectorDeltaBufferLifecycleTest extends TestHelper`. In `beginTest()`-style setup per test: `database.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_INACTIVITY_REBUILD_TIMEOUT_MS, 0)` and `VECTOR_INDEX_MAX_DELTA_SCAN_RATIO` to `0f`, so no background or search-started build changes the buffer under the test. Helper `LSMVectorIndex bufferedIndex(final int records)`: `CREATE VERTEX TYPE V BUCKETS 1`, `V.id LONG`, `V.emb ARRAY_OF_FLOATS`, `CREATE INDEX ON V (emb) LSM_VECTOR METADATA { "dimensions": 16, "similarity": "COSINE", "mutationsBeforeRebuild": 1000000 }`, inserts `records` seeded random vectors one transaction each, returns `(LSMVectorIndex) ((TypeIndex) database.getSchema().getIndexByName("V[emb]")).getIndexesOnBuckets()[0]`. Helper `void insert(final int count)` adds `count` more seeded random vectors, one transaction each. Helper `List<?> deltaList(LSMVectorIndex)` reads field `deltaVectors` reflectively. Helper `long ledgerBytes()` as `VectorDeltaScanTest.ledgerBytes`.

```java
@Test void aWriteChangesTheBufferInPlace() {
  final LSMVectorIndex index = bufferedIndex(20);
  final List<?> before = deltaList(index);
  assertThat(before).hasSize(20);
  insert(1); // one more record, one transaction
  assertThat(deltaList(index)).as("a write appends to the same list").isSameAs(before).hasSize(21);
}
@Test void aBuildReplacesTheBufferAndLeavesTheOldOneAlone() {
  final LSMVectorIndex index = bufferedIndex(300);
  final List<?> before = deltaList(index);
  index.buildVectorGraphNow();
  assertThat(deltaList(index)).as("the build publishes a new list").isNotSameAs(before);
  assertThat(before).as("a search still holding the old list sees it unchanged").hasSize(300);
}
@Test void aRenumberingCompactionKeepsTheBufferedPayloads() {
  // 2,000 records, COMPACT INDEX `V[emb]`, delete the first 200 in one transaction, insert 50 more one per transaction:
  // the 50 wait in the buffer with their payloads. Then, in the hook the compaction's build runs after the renumbering:
  final long bytesPerVector = VectorHeapBudget.bytesPerCachedVector(16);
  // index.setAfterBuildPoolTakenForTest(() -> { record nextId, deltaVectorsCount, deltaResidentVectors, ledgerBytes() once });
  // COMPACT INDEX `V[emb]` again, then:
  assertThat(nextIdInHook).as("precondition: the compaction renumbered the ids").isEqualTo(2_000 - 200 + 50);
  assertThat(countInHook).isEqualTo(50L);
  assertThat(residentInHook).as("the renumbered entries keep their payloads").isEqualTo(50L);
  assertThat(ledgerInHook).isEqualTo(50L * bytesPerVector);
  // and every one of the 50 is still found by findNeighborsFromVector(itsVector, 1)
}
@Test void queuingWithoutTheWriteLockTripsTheAssertion() {
  // queueDeltaEntry(new DeltaVectorEntry(0, someRid, null)) invoked reflectively without the lock:
  // assertThat(thrown.getCause()).isInstanceOf(AssertionError.class).hasMessage("queueDeltaEntry() without the write lock");
}
@Test void recountingWithoutTheWriteLockTripsTheAssertion() {
  // recountDeltaResidentPayloads() likewise: hasMessage("recountDeltaResidentPayloads() without the write lock")
}
```

The renumbering hook reads `index.residentLocationsForTest().getNextId()` and `getStats()`; neither takes the index lock. These pin today's behavior. If one fails on the unchanged code, the test is wrong: read the code it pins and fix the test, never the code. If the 2,000-record fixture does not renumber (the precondition fails), raise the deletes, as `VectorGraphStalenessTest.SearchDuringCompaction.recordsAreFoundWhileACompactionThatRenumbersTheIdsBuilds` does with 600 of 12,000.

- [ ] **Step 3: Run them on the unchanged code**

Run: `mvn -o -q -pl engine -am test -Dtest='com.arcadedb.index.vector.VectorDeltaBufferLifecycleTest' -Dsurefire.failIfNoSpecifiedTests=false`
Expected: BUILD SUCCESS, 5 tests, 0 failures.

- [ ] **Step 4: Prove each can fail**

Back up `LSMVectorIndex.java` to `$WS/LSMVectorIndex.java.orig`, then one mutation at a time, running Step 3 after each and restoring by copying the backup over the file:
- in `queueDeltaEntry`, `deltaVectors.add(queued)` -> `final List<DeltaVectorEntry> grown = new ArrayList<>(deltaVectors); grown.add(queued); deltaVectors = grown;` -> `aWriteChangesTheBufferInPlace` fails;
- in the build, `this.deltaVectors = remaining;` -> `deltaVectors.clear(); deltaVectors.addAll(remaining);` -> `aBuildReplacesTheBufferAndLeavesTheOldOneAlone` fails;
- in `renumberResidentIds`, `entry.vector` -> `null` in the new entry -> `aRenumberingCompactionKeepsTheBufferedPayloads` fails on the resident count;
- delete each of the two `assert` lines -> the matching assertion test fails.
Expected: each named test fails. After the last restore, `git diff engine/src/main` is empty.

- [ ] **Step 5: Commit**

```bash
git add engine/src/test/java/com/arcadedb/index/vector/VectorDeltaBufferLifecycleTest.java
git commit -m "test(#15592): pin the identity of the vector delta buffer, its renumbering and its write-lock assertions"
```

---

### Task 2: The index touches the buffer only through the group's methods

**Files:**
- Modify: `engine/src/main/java/com/arcadedb/index/vector/LSMVectorIndex.java`
- Modify: `engine/src/test/java/com/arcadedb/index/vector/LSMVectorIndexConcurrentRebuildVisibilityTest.java` (~165, `diagnose`)
- Modify: `engine/src/test/java/com/arcadedb/index/vector/VectorDeltaBufferLifecycleTest.java`

The "buffer block" is 7242-7483 (from the Javadoc of `queueDeltaEntry` to the end of `deltaPayloadCapacity(DeltaPayloadBudget)`) plus `appendToDeltaBuffer` (3300-3325). After this task no method outside them names `deltaVectors`, `deltaResidentPayloads`, `deltaPayloadAccount` or `deltaPayloadBudget` (the field).

**Interfaces:**
- Produces, new package-private methods of the index, placed at the end of the buffer block (they move with it in Task 3):
  - `List<DeltaVectorEntry> deltaEntries()`: `return deltaVectors;` (one volatile read, the list itself).
  - `int deltaSize()`: `return deltaVectors.size();`
  - `boolean isDeltaEmpty()`: `return deltaVectors.isEmpty();`
  - `IntHashSet queuedDeltaVectorIds()`: the three lines at 3124-3126, sizing included (`size * 4 / 3 + 1`). Javadoc: the caller holds the index read or write lock.
  - `boolean removeDeltaEntriesIf(Predicate<DeltaVectorEntry> filter)`: `return deltaVectors.removeIf(filter);` The caller still counts the payloads inside its lambda and calls `deltaResidentPayloadsChanged(-n)`.
  - `void addDeltaEntryAsIs(DeltaVectorEntry entry)`: `deltaVectors.add(entry);` with the comment of 12636-12637 (no budget: an entry put back was admitted before).
  - `void replaceDeltaEntries(List<DeltaVectorEntry> survivors)`: `this.deltaVectors = survivors; recountDeltaResidentPayloads();`
  - `void renumberDeltaEntries(int[] oldVectorIds)`: lines 1254-1261 of `renumberResidentIds`, unchanged.
  - `DeltaVectorEntry takeDeltaEntry(int vectorId)`: the loop of 15264-15270 (the caller holds the write lock).
  - `void populateDeltaStats(Map<String, Long> stats)`: the three `stats.put` of 14369-14374 in the same order, with their comments.
  - `void closeDeltaPayloadAccount()`: `deltaPayloadAccount.close();`
- Made package-private: `queueDeltaEntry`, `appendToDeltaBuffer`, `deltaResidentPayloadsChanged`, `recountDeltaResidentPayloads`, `deltaPayloadCapacity()`.
- Opened for Task 3 (outside the block, it stays): `boolean isWriteLockedByCurrentThread()` returning `lock.isWriteLockedByCurrentThread()`, placed next to `searchCaches()`.

- [ ] **Step 1: Run the buffer tests on the unchanged code**

Run: `mvn -o -q -pl engine -am test -Dtest='com.arcadedb.index.vector.VectorDeltaBufferLifecycleTest,com.arcadedb.index.vector.VectorDeltaScanTest,com.arcadedb.index.vector.VectorDeltaPayloadLedgerTest,com.arcadedb.index.vector.VectorAbortedCommitOracleTest,com.arcadedb.index.vector.VectorReplicaApplyOracleTest,com.arcadedb.index.vector.VectorTransactionSearchTest,com.arcadedb.index.vector.LSMVectorIndexRebuildRacingWritesTest,com.arcadedb.index.vector.LSMVectorIndexConcurrentRebuildVisibilityTest,com.arcadedb.index.vector.GroupedVectorSearchTest,com.arcadedb.index.vector.VectorSearchCacheTest,com.arcadedb.index.vector.DeltaScanVectorSearchTest' -Dsurefire.failIfNoSpecifiedTests=false > "$WS/task-2-before.log" 2>&1; tail -30 "$WS/task-2-before.log"`
Expected: BUILD SUCCESS. Record the count from Maven's `Results:` line. A failure here is not caused by this plan and stops the task until understood.

- [ ] **Step 2: Replace the reflection in the tests**

`LSMVectorIndexConcurrentRebuildVisibilityTest.diagnose`: `readField(index, "deltaVectors")` -> `index.deltaEntries()`, and the reflective read of `rid` -> `entry.rid` (the type is `LSMVectorIndex.DeltaVectorEntry`, package-private). `diagnose` swallows every exception into "diagnostics unavailable", so a missed lookup would not fail; this is why it changes here. `VectorDeltaBufferLifecycleTest`: `deltaList(index)` -> `index.deltaEntries()`, and the two assertion tests call `index.queueDeltaEntry(...)` / `index.recountDeltaResidentPayloads()` directly with `assertThatThrownBy(...).isInstanceOf(AssertionError.class).hasMessage(...)`. Delete the reflection helpers and the `Field`/`Method` imports left unused.

- [ ] **Step 3: Convert every use outside the block**

| Where | Today | After |
|---|---|---|
| `renumberResidentIds` 1254-1261 | renumbers and replaces the list | `renumberDeltaEntries(oldVectorIds);` |
| stale-prefix reuse 3124-3126, `readUnreachableEntries` 3363-3365 | build `alreadyQueued` under the read lock | `alreadyQueued = queuedDeltaVectorIds();` (the lock and its comment stay at the caller) |
| build snapshot 4433, 4439 | `deltaVectors.size()`, loop | `deltaSize()`, `deltaEntries()` |
| build publish 4643, 5215 | `deltaVectors.isEmpty()` | `isDeltaEmpty()` |
| build trim 5029, 5050-5051 | loop, assign, recount | loop over `deltaEntries()`; `replaceDeltaEntries(remaining);` (the comment above stays) |
| `rebuildScopeSize` 6374, `deltaScanOverBudget` 15910, search 9623, 9838, 10441, 10535 | `deltaVectors.size()` | `deltaSize()` |
| search 9929, 11417, 11690 | `deltaVectors.isEmpty()` | `isDeltaEmpty()` |
| grouped search 10548 | `overlay == null ? deltaVectors : overlay.augment(deltaVectors)` | the same with `deltaEntries()` twice (two reads today, two after; not changed here) |
| `mergedDelta` 11928 | `deltaVectors; // volatile snapshot` | `deltaEntries(); // volatile snapshot` |
| `undoReplay` 12590-12593, `remove` 12956-12964, `applyReplicatedPageUpdate` 15546-15552 | `isEmpty()`, `deltaVectors.removeIf(lambda)` | `isDeltaEmpty()`, `removeDeltaEntriesIf(lambda)`; the lambda, its `int[1]` and the `deltaResidentPayloadsChanged(-...)` after it unchanged |
| `undoReplay` 12642, 12659 | `deltaVectors.add(...)` | `addDeltaEntryAsIs(...)` |
| `onSuperseded` 14073, `releaseBackgroundResources` 14090 | `deltaPayloadAccount.close()` | `closeDeltaPayloadAccount()` (comments stay at the callers) |
| `getStats` 14369-14374 | three `stats.put` | `populateDeltaStats(stats);` |
| `takeDeltaEntryForTest` 15264-15270 | loop under the write lock | `return takeDeltaEntry(vectorId);` inside the same `lock`/`try`/`finally` |

- [ ] **Step 4: Check that nothing outside the block names the state**

Run: `rtk proxy grep -n -E "\b(deltaVectors|deltaResidentPayloads|deltaPayloadAccount|deltaPayloadBudget)\b" engine/src/main/java/com/arcadedb/index/vector/LSMVectorIndex.java`
Expected: every hit is a field declaration, a comment, or inside the buffer block. Write the hits outside the block into the ledger; they must be comments only.

Run: `rtk proxy grep -rn -E "\"(deltaVectors|deltaResidentPayloads|deltaPayloadAccount|deltaPayloadBudget|DeltaPayloadBudget|DELTA_PAYLOAD_CAPACITY_TTL_MS|queueDeltaEntry|appendToDeltaBuffer|admitDeltaPayload|deltaResidentPayloadsChanged|recountDeltaResidentPayloads|chargeDeltaResidentPayloads|deltaPayloadLedger|computeDeltaPayloadBudget|deltaPayloadCapacity|computeDeltaPayloadCapacity|pinDeltaPayloadHeapForTest|availableHeapNetOfVectorCaches)\"" engine/src/test server/src/test ha-raft/src/test census/src`
Expected: no output. Then read every reflective helper that takes the member name as a variable and list in the ledger the names its callers pass. At `8dd78a29e0`: `VectorLocationIndexTest` ~1035 (`mutable`, `locationsMaterialized`, `nextId`), `LSMVectorIndexBruteForceScanTest` ~393 (`ordinalToVectorId`, `residentLocations`), `ProductQuantizationTest` ~597 and ~3028 (`graphIndex`, `graphFile`, `graphBuildLock`), `VectorIdAllocatorAfterPartialLoadTest` ~393 (`residentLocations`), `LSMVectorIndexConcurrentRebuildVisibilityTest` ~238 (`residentLocations`, `ordinalToVectorId`, `graphIndex`, and `deltaVectors`, replaced in Step 2). None may be a moved member.

- [ ] **Step 5: Compile and run the tests**

Run: the command of Step 1, logging to `$WS/task-2-after.log`.
Expected: BUILD SUCCESS, the Step 1 count.

- [ ] **Step 6: Commit**

```bash
git add engine/src/main/java/com/arcadedb/index/vector/LSMVectorIndex.java engine/src/test/java/com/arcadedb/index/vector/LSMVectorIndexConcurrentRebuildVisibilityTest.java engine/src/test/java/com/arcadedb/index/vector/VectorDeltaBufferLifecycleTest.java
git commit -m "refactor(#15592): the vector index reaches its delta buffer, payload count and budget only through their methods"
```

---

### Task 3: Move the buffer block to `VectorDeltaBuffer`

**Files:**
- Create: `engine/src/main/java/com/arcadedb/index/vector/VectorDeltaBuffer.java`
- Modify: `engine/src/main/java/com/arcadedb/index/vector/LSMVectorIndex.java`
- Modify (call sites move from `index.x(...)` to `index.deltaBuffer().x(...)`): `VectorDeltaScanTest` (`computeDeltaPayloadCapacity`, `pinDeltaPayloadHeapForTest`), `VectorSearchCacheTest` 832 (`availableHeapNetOfVectorCaches`), `LSMVectorIndexConcurrentRebuildVisibilityTest` (`deltaEntries`), `VectorDeltaBufferLifecycleTest` (all in `engine/src/test/java/com/arcadedb/index/vector/`)

**Interfaces:**
- Consumes: Task 2's methods, now members of the new class; the index methods `isWriteLockedByCurrentThread()`, `isUnscorable(VectorFloat<?>)`, `getMetadata()`, `getDatabase()`, `searchCaches()`, `graphBuildCachesPlannedBytes(boolean)`.
- Produces: `final class VectorDeltaBuffer`, package-private, constructor `VectorDeltaBuffer(LSMVectorIndex index)` (stores the reference, nothing else; it runs before the index has its metadata or files). Package-private: `queueDeltaEntry(DeltaVectorEntry)`, `appendToDeltaBuffer(List<DeltaVectorEntry>)`, `deltaResidentPayloadsChanged(int)`, `recountDeltaResidentPayloads()`, `deltaPayloadCapacity()`, `computeDeltaPayloadCapacity(long, long)`, `pinDeltaPayloadHeapForTest(long, long)`, `availableHeapNetOfVectorCaches(long)`, and Task 2's `deltaEntries()`, `deltaSize()`, `isDeltaEmpty()`, `queuedDeltaVectorIds()`, `removeDeltaEntriesIf(Predicate<DeltaVectorEntry>)`, `addDeltaEntryAsIs(DeltaVectorEntry)`, `replaceDeltaEntries(List<DeltaVectorEntry>)`, `renumberDeltaEntries(int[])`, `takeDeltaEntry(int)`, `populateDeltaStats(Map<String, Long>)`, `closeDeltaPayloadAccount()`. Everything else private. The index gets `private final VectorDeltaBuffer deltaBuffer;`, assigned right after `this.searchCaches = new VectorSearchCaches(this);` in both constructors (1584 and 1637, before the `try` of the first), and `VectorDeltaBuffer deltaBuffer()` next to `searchCaches()`. No delegates are left on the index; `takeDeltaEntryForTest` and `requeueIntoDeltaBufferForTest` stay because they take the write lock.

- [ ] **Step 1: Write the failing compile check**

Retarget the tests listed above: `index.computeDeltaPayloadCapacity(` -> `index.deltaBuffer().computeDeltaPayloadCapacity(`, likewise `pinDeltaPayloadHeapForTest`, `availableHeapNetOfVectorCaches`, `deltaEntries`, `queueDeltaEntry`, `recountDeltaResidentPayloads`. `getStats`, `takeDeltaEntryForTest`, `requeueIntoDeltaBufferForTest` stay on the index.

Run: `mvn -o -q -pl engine -am test-compile`
Expected: compilation failure, `cannot find symbol ... deltaBuffer()`.

- [ ] **Step 2: Move the block**

Cut into the new class, in source order: the field `deltaVectors` (550, with its two-line comment from 515-516), `deltaResidentPayloads` (591-595), `deltaPayloadAccount` (627-632), `DeltaPayloadBudget`, `deltaPayloadBudget`, `DELTA_PAYLOAD_CAPACITY_TTL_MS` (634-649), each with its Javadoc; then `appendToDeltaBuffer` with its Javadoc; then the buffer block 7242-7483 with Task 2's methods. `DeltaVectorEntry` stays in the index (import it as `TransactionVectorOverlay` does). The only lines that change inside the moved code:
- `lock.isWriteLockedByCurrentThread()` -> `index.isWriteLockedByCurrentThread()` (both `assert` lines, messages unchanged)
- `isUnscorable(` -> `index.isUnscorable(`
- `metadata.dimensions` -> `index.getMetadata().dimensions`
- `mutable.getDatabase()` -> `index.getDatabase()` (both in `deltaPayloadLedger` and `computeDeltaPayloadBudget`; `getDatabase()` is `mutable.getDatabase()`, so the "not through `getSchema()`" comment stays true)
- `searchCaches.searchCachesPlannedBytes()` -> `index.searchCaches().searchCachesPlannedBytes()`; `graphBuildCachesPlannedBytes(true)` -> `index.graphBuildCachesPlannedBytes(true)`
- Javadoc `{@link #...}` to a member that stayed (`lock`, `deltaVectorOf`, `readDeltaEntriesFor`, `reuseStalePrefixGraph`, `computeGraphBuildCacheCapacity`, `releaseBackgroundResources`, `onSuperseded`, `buildGraphFromScratchExclusively`) -> `{@link LSMVectorIndex#...}`

No moved method has a local or loop variable named `index` at `8dd78a29e0`; Step 5 checks it stays so.

In the index, every former call goes through `deltaBuffer.`: Task 2's call sites, `queueDeltaEntry` at 5053, 8691, 12216, 12813, 15531, `appendToDeltaBuffer` at 2681, 2953, 3187, 3188, `deltaResidentPayloadsChanged` at 12601, 12649, 12974, 15560, `deltaPayloadCapacity()` at 11774. The section comment `// ========== QUANTIZATION HELPER METHODS ==========` stays where it is. Javadoc in the index that links a moved member (3077, 3083, 3265, 3336, 12528 and the neighbours `grep` finds) links `VectorDeltaBuffer#...`. Remove imports the index no longer uses (at least `DatabaseIsClosedException`, `DatabaseOperationException`; `LocalDatabase`, `ContextConfiguration`, `AtomicInteger`, `IntHashSet` are still used and stay). Class Javadoc of the new class: what it owns, that it reaches the index only through its methods and takes no lock (its writers hold the index write lock, which two methods assert), that the list is changed in place under that lock and replaced by the build and the renumbering, that the heap share is the database's (#12379), moved unchanged (#15592).

- [ ] **Step 3: Compile**

Run: `mvn -o -q -pl engine -am test-compile`
Expected: BUILD SUCCESS.

- [ ] **Step 4: Check the move is a move**

Run: `git diff --color-moved=dimmed-zebra HEAD -- engine/src/main/java/com/arcadedb/index/vector/ | less -R`
Expected: apart from the substitutions of Step 2, every line of the new class shows as moved. List the non-moved lines of the new class in the ledger; each must be one of those substitutions, the constructor, the class header, the import of `DeltaVectorEntry`, or the `index` field.

- [ ] **Step 5: Check the state, the assertions and the lambdas**

Run: `rtk proxy grep -n -E "\b(deltaVectors|deltaResidentPayloads|deltaPayloadAccount|deltaPayloadBudget|DELTA_PAYLOAD_CAPACITY_TTL_MS)\b" engine/src/main/java/com/arcadedb/index/vector/LSMVectorIndex.java`
Expected: comments only.

Run: `rtk proxy grep -n -E "deltaVectors =|isWriteLockedByCurrentThread|\bindex\b *[=:]|Index index\b" engine/src/main/java/com/arcadedb/index/vector/VectorDeltaBuffer.java`
Expected: `deltaVectors =` three times (declaration, `replaceDeltaEntries`, `renumberDeltaEntries`); `isWriteLockedByCurrentThread` twice, each on a line that starts with `assert`; no local or loop variable named `index`.

Run: `rtk proxy grep -n -A12 "removeDeltaEntriesIf(" engine/src/main/java/com/arcadedb/index/vector/LSMVectorIndex.java | rtk proxy grep -E "removeDeltaEntriesIf|deltaResidentPayloadsChanged"`
Expected: three `removeDeltaEntriesIf`, each followed by `deltaBuffer.deltaResidentPayloadsChanged(-releasedPayloads[0])`.

Run: `rtk proxy grep -n -E "\bindex\.[a-z][A-Za-z]*\b[^(]" engine/src/main/java/com/arcadedb/index/vector/VectorDeltaBuffer.java`
Expected: no field read of the index (every `index.` in code is a method call, `index.getMetadata().dimensions` reads the metadata's field, not the index's); hits inside comments are read and ignored.

- [ ] **Step 6: Run all vector tests**

Run: `mvn -o -pl engine -am test -Dtest='com.arcadedb.index.vector.**.*Test,com.arcadedb.function.sql.vector.**.*Test,com.arcadedb.query.opencypher.CypherVectorIndexTest' -Dsurefire.failIfNoSpecifiedTests=false > "$WS/task-3-vector.log" 2>&1; tail -40 "$WS/task-3-vector.log"`
Expected: BUILD SUCCESS; count from Maven's `Results:` line. The `vector` and `slow` lanes are included (only `benchmark` is excluded by default). A failure: check it also fails on `main` at `8dd78a29e0` before calling it unrelated (known flaky on `main`: `VectorGraphStalenessTest.aSessionThatInsertsBeforeItSearchesStillReusesThePersistedGraphAsAPrefix`, `LSMVectorIndexEuclideanOrderingTest.euclideanRecallAtSmallCoordinateScalesOnABuiltGraph`).

- [ ] **Step 7: Run the HA vector tests and the census**

Run: `mvn -o -pl ha-raft -am test -Dtest='com.arcadedb.server.ha.raft.*Vector*Test' -Dsurefire.failIfNoSpecifiedTests=false > "$WS/task-3-ha.log" 2>&1; tail -30 "$WS/task-3-ha.log"`
Run: `mvn -o -pl census -am test -Dtest='com.arcadedb.census.**' -Dsurefire.failIfNoSpecifiedTests=false > "$WS/task-3-census.log" 2>&1; tail -30 "$WS/task-3-census.log"`
Expected: BUILD SUCCESS for both. The HA run covers `applyReplicatedPageUpdate`'s queue and removal on followers.

- [ ] **Step 8: Compare the benchmarks**

Run Task 1 Step 1's command twice on the same machine, logging to `$WS/bench-after-N.log`.
Expected: insert time, insert rate and search latency within the spread of the two baseline runs. A difference beyond it goes in the PR body and blocks the PR until explained.

- [ ] **Step 9: Commit**

```bash
git add engine/src/main/java/com/arcadedb/index/vector/VectorDeltaBuffer.java engine/src/main/java/com/arcadedb/index/vector/LSMVectorIndex.java engine/src/test/java/com/arcadedb/index/vector/
git commit -m "refactor(#15592): the vector delta buffer, its payload count and its budget move to VectorDeltaBuffer"
```

---

## After the tasks

- `wc -l engine/src/main/java/com/arcadedb/index/vector/LSMVectorIndex.java`: expect roughly 16,200 (about 300 fewer than 16,520). Report the number in the PR body.
- PR body: the three commits and what each is, the index methods the new class calls (Task 3 Interfaces), the method opened on the index (`isWriteLockedByCurrentThread`, `deltaBuffer`), the allocation statement of "Locks, and where the buffer meets the rest", the benchmark figures before and after, the line count, and "no behavior change; review commit 3 with `git diff --color-moved`".
- Sub-issue: open one sub-issue of #15592 for this step when the PR opens (decision 3 of the spec); the PR closes the sub-issue, not #15592.
- Merge only after one nightly performance run has passed since step 2 merged, and wait for one after this merge before step 4 merges.
