# Split LSMVectorIndex, step 6: the build method in phases - Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Split `LSMVectorIndex.buildGraphFromScratchExclusively` (1,352 lines) into named phase methods, inside the index, with no change in behavior (step 6 of #15592).

**Architecture:** The method becomes an orchestrator that calls one private method per phase and keeps the outer `try` with its four exits. Values that cross phases today as locals go in one per-build object, `GraphBuildRun`; values used by one phase stay local to it. Nothing leaves `LSMVectorIndex`: step 7 moves the phases to `VectorGraphBuilder`.

**Tech Stack:** Java 21, JUnit 5, AssertJ, jvector 4.0.0-rc.9.

**Spec:** `docs/superpowers/specs/2026-12-17-split-lsmvectorindex-design.md` (step 6, note 6, "Lock order to preserve", "Easy to break without noticing", "Each PR").

## Global Constraints

- No change to behavior, file formats, the replication protocol, settings, metrics, `getStats()`, log texts, log levels, log order, thread names, or public API.
- No change to locking: the same critical sections, in the same order, with the same statements in each. `releaseCompactionFileLock()` stays right after the rewrite. `discardRemovalTracking()` stays inside the write-locked section that publishes the live set.
- The sizing block stays under `VectorSearchCaches.SEARCH_CACHE_SIZING_LOCK`, computed and charged in one step, and after the release of the resident graph.
- The order of the writes in each publish is unchanged (graph core fields, pooled searchers, metrics, deferral, delta, mutation counter, timer, `graphState`).
- `graphBuildActiveTask` is set right after each `submit` and cleared in the `finally` around its `join`. A `CancellationException` still skips `builder.close()`.
- **Memory:** no reference lives longer than today. The live set (`LiveSetReplay`), the validation scratch and the delta map are never fields of `GraphBuildRun`. No lambda or score provider handed to jvector captures `GraphBuildRun`: the published graph keeps its score provider reachable (#11747, #12380).
- **Hot loop:** the per-vector validation allocates nothing it does not allocate today.
- Comments move with the code they explain. A comment that says "above", "below" or "this method" is corrected only where the split makes it false.
- One deliberate removal: the five local counters `validationAttempts`, `validationSuccesses`, `validationNullVectors`, `validationWrongDimensions`, `validationAllZeros` are written and never read. They go in their own commit.
- Nothing else in the class is moved, renamed or reformatted. No bug fix: a bug found on the way gets its own issue.
- No em dash in new text. `final` on parameters and locals, no braces around single statements, imports instead of qualified names, no Claude author.
- Maven runs offline, with `-am` for a module subset, never `mvn install`. Restore a mutated file with `cp` from a backup.
- Line numbers are for `main` at `b7169f322a`.

## The phases

`run` is the `GraphBuildRun` of this build. All methods are private to `LSMVectorIndex`.

| # | Method | Lines today | Notes |
|---|---|---|---|
| 0 | `void releaseResidentGraphBeforeBuild()` | 3865-3883 | called only when `releaseResidentGraphFirst` |
| 1 | `GraphBuildRun startGraphBuildRun(GraphBuildCallback, boolean compactDataFile, int buildCacheCapacityCap)` | 3884-3944 | snapshot under the read lock, `rebuildSnapshotGeneration++` after it |
| 1a | `GraphBuildCallback throttledBuildProgressLog()` | 3915-3943 | the default callback |
| 2 | `LiveSetReplay readLiveSetFromPages(GraphBuildRun run)` | 3945-3992 | sets `run.entriesRead`; ends with `afterPagesParsedForTest` |
| 3 | `IntHashSet recoverFromDocuments(Map<RID, VectorEntryForGraphBuild> liveSet)` | 3994-4076 | returns the minted ids, never null |
| 4 | `void recoverFromLocationIndex(Map<RID, VectorEntryForGraphBuild> liveSet)` | 4078-4107 | |
| 5 | `void compactFromLiveSet(GraphBuildRun run, LiveSetReplay replay)` | 4109-4146 | collapse, rewrite, second id snapshot, file lock release; sets `run.locationIndexPublished` |
| 6 | `int[] publishLiveSet(GraphBuildRun run, Map<RID, VectorEntryForGraphBuild> liveSet, IntHashSet mintedIds)` | 4148-4197 | starts with the ids from the pages and `afterLiveSetReadForTest` |
| 7 | `boolean validateAndPreload(GraphBuildRun run, int[] vectorIds)` | 4199-4563 | false when no vector is left, after `publishEmptyGraph` |
| 7a | `BuildValidation planBuildValidation(GraphBuildRun run, int expectedSize)` | 4212-4317 | sizing and charge, stores, scratch, delta map |
| 7b | `void validateQuantizedRow(..)`, `validateInlineVector(..)`, `validateDocumentVector(..)` | 4341-4458 | one per branch of the loop |
| 7c | `void publishEmptyGraph(GraphBuildRun run, int[] vectorIds)` | 4497-4525 | |
| 8 | `BuildScoreProvider createBuildScoreProvider(GraphBuildRun run)` | 4571-4612 | sets the three PQ values of `run` |
| 9 | `ImmutableGraphIndex buildGraph(GraphBuildRun run, BuildScoreProvider scoreProvider)` | 4614-4810 | pool, builder, its catches, close, release of the quantized rows |
| 9a | `ImmutableGraphIndex insertAndOptimize(GraphBuildRun run, GraphIndexBuilder builder, ForkJoinPool buildPool)` | 4642-4777 | monitor, insertion, cleanup |
| 10 | `List<DeltaVectorEntry> collectUnreachable(GraphBuildRun run, int[] unreachableOrdinals)` | 4812-4865 | outside the lock, as today |
| 11 | `void publishBuiltGraph(GraphBuildRun run, ImmutableGraphIndex builtGraph, int[] unreachableOrdinals, List<DeltaVectorEntry> unreachable)` | 4867-4944 | |
| 12 | `void persistBuiltGraph(GraphBuildRun run, ImmutableGraphIndex builtGraph)` | 4946-5165 | keeps the inner `try`/`catch (Throwable)` and its locals |
| 12a | `void reloadGraphFromDisk(LSMVectorIndexGraphFile gf)` | 5068-5103 | |
| 12b | `void persistBuildQuantization(GraphBuildRun run, Long certifiedFingerprint)` | 5105-5118 | |

`persistBuiltGraph` keeps `persistTransaction`, `graphCertified` and the stale graph file as its own locals: the failure handling reads all three, and splitting it would only turn them into fields.

**`GraphBuildRun`**, a private static final nested class, no methods:

- final: `GraphBuildCallback progress`, `boolean compactDataFile`, `int buildCacheCapacityCap`, `int mutationsAtBuildStart`
- set once by a phase: `int deltaSnapshotId` (set again by phase 5 after a rewrite), `int entriesRead`, `boolean locationIndexPublished`, `int[] activeVectorIds`, `RandomAccessVectorValues vectors`, `RandomAccessVectorValues buildVectors`, `QuantizedBuildVectors quantizedRows`, `ProductQuantization pq`, `PQVectors pqVectors`, `LSMVectorIndexPQFile.CodebookStats pqStats`

**`BuildValidation`**, a private static final nested class, one per build, local to `validateAndPreload` so it dies with it:

- final: `VectorLocationIndex snapshot`, `boolean inlineQuantization`, `int cacheSize`, `int preloadBudget`, `QuantizedBuildVectors quantizedRows`, `byte[] row`, `float[] floats`, `float[] scales`, `VectorCache cache`, `Map<Integer, VectorFloat<?>> deltaById`, `int[] validIds`, `String vectorProperty`
- counters: `int validCount`, `int preloaded`, `int skipped`

`ArcadePageVectorValues` already receives the snapshot, the ids and the cache today, so they live as long as they do now.

## Review Focus

- **A build that dies in one phase and leaves another phase's state behind.** An OutOfMemoryError or a failed commit during the persist, a close during insertion or before the first submit. Existing: `VectorBuildMemoryTest`, `CompactIndexGraphPersistFailureTest`, `VectorCommitSurvivesGraphFileReplacementTest`, `LSMVectorIndexCloseCancelsInFlightBuildTest`, `LSMVectorIndexCloseBeforeBuildSubmitTest`.
- **A write that commits while the build runs.** Existing: `LSMVectorIndexRebuildRacingWritesTest`, `VectorConcurrentCommitTest`, `VectorDeltaBufferLifecycleTest`, `VectorReplicaApplyOracleTest`.
- **The old or the build's memory staying reachable.** Existing: `VectorGraphHeapReleaseTest`, whose `thePublishedGraphKeepsNoVectorOfItsBuildReachable` walks references. Task 1 adds the check that no `GraphBuildRun` is reachable from the index after a build.
- **A phase skipped or run in another order for one quantization or for a compaction.** Not covered as a whole today: Task 1.
- **An index emptied of its vectors.** The one build that ends early, without the outer `try`. Existing: `anIndexEmptiedOfItsVectorsKeepsNoOnHeapGraph`; Task 1 adds its place in the phase order.

---

### Task 1: Pin the order of the phases

**Files:**
- Create: `engine/src/test/java/com/arcadedb/index/vector/VectorGraphBuildPhasesTest.java`
- Create: `engine/src/test/java/com/arcadedb/index/vector/VectorHeapWalk.java`, the reference walk of `VectorGraphHeapReleaseTest`
- Modify: `engine/src/test/java/com/arcadedb/index/vector/VectorGraphHeapReleaseTest.java`

**Interfaces:**
- Consumes: `buildVectorGraphNow(GraphBuildCallback)`, `compact()`, `setAfterPagesParsedForTest`, `setAfterLiveSetReadForTest`, `setAfterBuildPoolTakenForTest`, `setBeforeOnDiskGraphSwapForTest`, `getStats()`.
- Produces: `List<String> phasesOf(LSMVectorIndex index, Consumer<GraphBuildCallback> build)`: one ordered list of what the building thread does, fed by the four hooks (`pages`, `live-set`, `pool`, `disk-swap`), by the callback phases with repeats collapsed (`validating`, `building`, `optimizing`, `persisting`) and by a log handler of the test itself (`IndexLogCapture` keeps a list of its own, which would not give one order over the three sources), limited to the messages that contain `Building graph with`, `Building JVector graph index`, `PQ-accelerated graph build`, `Graph insertion completed`, `Graph optimization completed`, `Built graph for index`, `No vectors to index`.

- [ ] **Step 1: Record the baselines.** Twice, on an idle machine, the insert and build figures of `LSMVectorIndexStorageBenchmark` and `VectorSearchLatencyBenchmark` (`-Dgroups=benchmark -DexcludedGroups=`). The nightly run is the gate; these catch a gross error early.

- [ ] **Step 2: Write the tests.** `extends TestHelper`, `@Tag("vector")`, 300 vectors of 16 dimensions, inactivity timer off, triggers off as in `VectorRebuildSchedulerTest`. Each asserts the full list with `containsExactly`, and then that a search returns the nearest record:
  - `aBuildRunsItsPhasesInOrder` for NONE, INT8, BINARY (`@ParameterizedTest`)
  - `aProductQuantizedBuildTrainsBeforeItTakesThePool`: the PQ line comes before `pool`
  - `aBuildThatStoresVectorsInTheGraphSwapsItInLast`: `disk-swap` comes after `persisting`
  - `aCompactionRewritesTheFileBetweenThePagesAndTheLiveSet`: from the `live-set` hook, `getFileId()` differs from the one the `pages` hook saw
  - `anEmptiedIndexStopsAfterTheValidation`: the list ends at `No vectors to index`, with no `pool`
  - `aReleasingBuildDropsTheResidentGraphBeforeItReadsThePages`: in the `pages` hook of `buildGraphFromScratchReleasingResidentGraph(null)`, `getGraphIndex()` is null; in a plain build it is not
  - `aSmallBuildCacheKeepsTheRowsOfAnInt8Corpus`: with a cache cap below the corpus, `buildGraphFromScratchWithRetry(null, false, false, 50)` finds the same nearest records as a build without a cap
  - `nothingOfTheBuildStaysReachable`: after a build no object whose class name contains `GraphBuildRun` or `BuildValidation` is reachable from the index. Move the reference walk of `VectorGraphHeapReleaseTest` into a package-private helper and use it from both. It passes trivially until Task 2: say so in its Javadoc.

- [ ] **Step 3: Run them on the unchanged code.** `mvn -o -pl engine -am test -Dtest='VectorGraphBuildPhasesTest,VectorGraphHeapReleaseTest,VectorRebuildPolicyTest' -Dsurefire.failIfNoSpecifiedTests=false`. Expected: PASS. The expected lists come from this run, checked by reading against the method.

- [ ] **Step 4: Prove they can fail.** One mutation each, restored with `cp`: call `afterLiveSetRead` before the rewrite; train the PQ after the pool is taken; move the resident-graph release after the page read; drop the early return of the empty index. Each turns its named test red.

- [ ] **Step 5: Commit** `test(#<sub-issue>): pin the order of the phases of a vector graph build`

### Task 2: Phases 0 to 6, from the start to the published live set

**Files:** Modify `LSMVectorIndex.java` (3856-4197)

**Interfaces:**
- Produces: `GraphBuildRun` with every field listed above, and methods 0 to 6 with the signatures of the table.

- [ ] **Step 1:** Add `GraphBuildRun`. Extract phases 0, 1 and 1a. In the rest of the method, replace the locals by the fields of `run`.
- [ ] **Step 2:** Extract phases 2 to 6. The live set stays a local of `readAndPublishLiveSet(run)`, which calls phases 2 to 6 and returns before `validateAndPreload` is called.
- [ ] **Step 3:** Run `VectorGraphBuildPhasesTest`, `LSMVectorIndexRebuildRacingWritesTest`, `LSMVectorIndexEmptyRebuildLogTest`, `LSMVectorIndexRecoveryTest`, `DuplicateVectorIdGraphBuildTest`, `VectorReplicatedCompactionTest`, `CompactIndex*Test`, `VectorBuildMemoryTest`. Expected: PASS.
- [ ] **Step 4: Commit** `refactor(#<sub-issue>): the live set of a vector graph build is read in phases of its own`

### Task 3: Phase 7, validation and preload

**Files:** Modify `LSMVectorIndex.java` (4199-4563)

- [ ] **Step 1:** Remove the five unread counters. Commit alone: `refactor(#<sub-issue>): drop five counters of the graph build that nothing reads`
- [ ] **Step 2:** Add `BuildValidation` and extract 7a, 7b, 7c and 7. The loop stays in `validateAndPreload` and picks the branch per vector as today, so the skip rules (absent location, null RID) stay in one place. The progress report stays in the loop.
- [ ] **Step 3:** Run the Task 2 list plus `ProductQuantizationTest`, `VectorGraphHeapReleaseTest`, `VectorSearchCacheTest`, `LSMVectorIndexStorageBenchmark`. Expected: PASS, and build times within the spread of Task 1.
- [ ] **Step 4: Commit** `refactor(#<sub-issue>): the validation of a vector graph build is a phase of its own`

### Task 4: Phases 8 to 12, build, publish, persist

**Files:** Modify `LSMVectorIndex.java` (4565-5207)

- [ ] **Step 1:** Extract phases 8, 9 and 9a. The insertion lambda captures the builder, the vector supplier and the counter, never `run`: read what it needs into locals first.
- [ ] **Step 2:** Extract phases 10 and 11, then 12, 12a and 12b.
- [ ] **Step 3:** Check the orchestrator by eye: under 80 lines, the four `catch`/`finally` exits unchanged, `findUnreachableOrdinals` still called outside the write lock, and the `finally` releasing the vectors of `run.vectors`.
- [ ] **Step 4:** Run the Task 3 list plus `LSMVectorIndexClose*Test`, `VectorGraphPersistTest`, `VectorCommitSurvivesGraphFileReplacementTest`, `VectorRebuildLifecycleTest`, `VectorRebuildSchedulerTest`, `LSMVectorIndexGraphBuildProgressTest`, `VectorIndexProgressCallbackTest`, `VectorDeltaBufferLifecycleTest`, `VectorConcurrentCommitTest`. Expected: PASS.
- [ ] **Step 5: Commit** `refactor(#<sub-issue>): the vector graph is built, published and persisted in phases of its own`

### Task 5: Full checks

- [ ] **Step 1:** Compare old and new: `git diff --color-moved=dimmed-zebra --color-moved-ws=allow-indentation-change origin/main`. Every line not shown as moved is a signature, a call, a `run.`/`validation.` prefix, or listed in the PR body.
- [ ] **Step 2:** All vector tests of `engine` in every lane (`-Dtest='com.arcadedb.index.vector.**' -DexcludedGroups=benchmark`), the vector classes of `ha-raft` (`-pl ha-raft -am`), and the whole `census` module. Read the counts from the `Results:` lines.
- [ ] **Step 3:** The two benchmarks of Task 1, twice. A difference outside the spread is investigated before the PR.
- [ ] **Step 4:** One fresh review of the branch on the most capable model, given the diff and this plan.
- [ ] **Step 5:** Ask the maintainer before the sub-issue, the push and the PR. The PR merges after one nightly performance run on a `main` that holds everything merged so far.
