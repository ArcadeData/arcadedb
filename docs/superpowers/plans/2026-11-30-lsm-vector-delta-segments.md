# LSM_VECTOR delta segments Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Bound both the heap and the per-query scan cost of an `LSM_VECTOR` index's delta buffer by draining it into small
immutable on-disk graph segments, independent of how long the full rebuild takes (#13954).

**Architecture:** When the buffer reaches `segmentSize`, a dedicated JVM-wide pool builds a JVector graph over those entries, writes
it to a node-local `.vecseg` file with vectors inline, and drains them from the buffer. Queries search main graph + segments +
remaining buffer and merge by score. The full rebuild absorbs segments by coverage against its new ordinal map; segments merge when
too many; compaction remaps their ids; open reloads them.

**Tech Stack:** Java 21, JVector 4.0.2 (`GraphIndexBuilder`, `OnDiskGraphIndexWriter`, `OnDiskGraphIndex`,
`ReaderSupplierFactory`), JUnit 5 + AssertJ.

**Spec:** `docs/superpowers/specs/2026-11-30-lsm-vector-delta-segments-design.md`

## Global Constraints

- Worktree `.worktrees/feat/13954-vector-delta-segments`, branch `feat/13954-vector-delta-segments`. Commit as
  `git -c user.name=robfrank commit`, no Co-Authored-By. Never `git stash`, never force-push, never `rm -rf`.
- Never use the em dash character in code, comments, docs or commit messages.
- Config: `arcadedb.vectorIndex.segmentSize` (DATABASE, Integer, default 20,000, 0 disables segments);
  `arcadedb.vectorIndex.maxSegments` (DATABASE, Integer, default 8); `arcadedb.vectorIndex.segmentBuildThreads` (JVM, Integer,
  default 1).
- Files, all plain files written to `.tmp` then atomically renamed, never registered page components:
  `<index base>.<segment number>.vecseg` (graph, vectors inline), `<index base>.<segment number>.vecsegord` (sorted vector ids +
  checksum), `<index base>.vecsegs` (JSON segment list + counter). `<index base>` is the same base `.vecordmap` / `.vecpq` derive
  from, so the compaction rename carries them the same way.
- All three extensions are node-local (`NodeLocalFiles.isVectorGraphFileName`), never shipped by HA snapshots or backups.
- `.vecgraphfp` manifest and its `FORMAT_VERSION` are untouched.
- Segment builds never take `REBUILD_SEMAPHORE`, `graphBuildLock`, or `ForkJoinPool.commonPool()`; read the `engine-concurrency`
  skill before adding the pool.
- "Covered by the main graph" = present in the main graph's `ordinalToVectorId` at a reachable ordinal. An unreachable ordinal is
  not covered: the segment holding its vector keeps serving it (one below the rebuild's snapshot is also re-queued into the buffer,
  and the duplicate row is removed by RID). Never "below `deltaSnapshotId`".
- Results deduplicate by RID; superseded ids are excluded by the live-set filter on vector id.
- Segments are searched at full precision: no PQ, no binary quantization.
- Tests: `assertThat(...)` style; tests that wait on a rebuild or cut carry `@Tag("vector")`; never assert raw wall-clock elapsed
  time; HA tests use `BaseRaftHATest` and never a fixed port.
- Run single engine tests from the worktree root: `mvn -q -o -pl engine test -Dtest=<Class> -DexcludedGroups= -Dsurefire.failIfNoSpecifiedTests=false`.
  Never `mvn install`.

## Review Focus

1. A query on a filtered path (allow-list, grouped top-up, hybrid) must see segment vectors: a filtered search after a cut returns
   the same rows as before the cut. Pinned in Task 4.
2. A vector deleted, or a record re-embedded, after its segment was cut is never returned. Pinned in Task 4.
3. Closing or dropping an index while a cut is in flight leaves no `.vecseg` behind and no exception in the log. Pinned in Task 3.
4. `segmentSize` lowered at runtime below the current buffer size triggers at most one cut at a time, never a cut storm. Pinned in
   Task 3.
5. A dimension or similarity mismatch between a `.vecseg` header and the index (index recreated with the same name) drops the
   segment at open instead of serving wrong scores. Pinned in Task 6.

---

### Task 1: Segment on-disk formats

**Files:**
- Create: `engine/src/main/java/com/arcadedb/index/vector/LSMVectorIndexSegmentFile.java`
- Create: `engine/src/main/java/com/arcadedb/index/vector/LSMVectorIndexSegmentList.java`
- Modify: `engine/src/main/java/com/arcadedb/engine/NodeLocalFiles.java` (`isVectorGraphFileName`)
- Modify: `engine/src/main/java/com/arcadedb/GlobalConfiguration.java` (three keys above, next to `VECTOR_INDEX_DELTA_CACHE_SIZE`)
- Test: `engine/src/test/java/com/arcadedb/index/vector/LSMVectorIndexSegmentFileTest.java`
- Test: `engine/src/test/java/com/arcadedb/engine/NodeLocalFilesTest.java` (extend if present, else create)

**Interfaces:**
- Produces:
  - `LSMVectorIndexSegmentFile(String indexBasePath, int number)`; `static final String GRAPH_EXT = "vecseg"`,
    `IDS_EXT = "vecsegord"`; `Path graphPath()`, `Path idsPath()`.
  - `long write(ImmutableGraphIndex graph, RandomAccessVectorValues vectors, int[] ordinalToVectorId, int dimensions, VectorSimilarityFunction similarity)`
    writes both files (tmp + rename, ids last), returns the ids checksum.
  - `long writeIds(int[] ordinalToVectorId)` rewrites only `.vecsegord`, returns the new checksum (used by Task 7).
  - `Loaded load(int expectedDimensions, VectorSimilarityFunction expectedSimilarity, long expectedChecksum)` returns null when a
    file is missing, the header mismatches or the checksum differs. `record Loaded(OnDiskGraphIndex graph, ReaderSupplier reader, int[] ordinalToVectorId) implements AutoCloseable`.
  - `void delete()` deletes both files, quietly.
  - `LSMVectorIndexSegmentList(String indexBasePath)`; `static final String FILE_EXT = "vecsegs"`;
    `record Entry(int number, int count, int minId, int maxId, long checksum)`;
    `record Content(int nextNumber, List<Entry> entries)`; `Content read()` (null when absent or unreadable);
    `void write(Content content)` (JSON via `JSONObject`/`JSONArray`, tmp + rename); `void delete()`.

- [ ] **Step 1: Write the failing tests** in `LSMVectorIndexSegmentFileTest`:
  - `writeThenLoadSearchesLikeTheInMemoryGraph`: build a 2,000-vector, 32-dim graph with `GraphIndexBuilder`, write it with ids
    `0,2,4,...`, load it, and assert the top-10 ordinals of 20 random queries equal the in-memory graph's and
    `loaded.ordinalToVectorId()` equals the written array.
  - `loadRejectsAChecksumMismatch`, `loadRejectsAnotherDimension`, `loadRejectsAnotherSimilarity`, `loadReturnsNullWhenIdsFileMissing`:
    each `assertThat(file.load(...)).isNull()`.
  - `writeIdsRewritesOnlyTheIds`: after `writeIds`, the graph file's bytes are unchanged and `load` with the new checksum succeeds.
  - `segmentListRoundTrips` and `segmentListAbsentReadsNull`.
  - In `NodeLocalFilesTest`: `isVectorGraphFileName` is true for `idx.3.vecseg`, `idx.3.vecsegord`, `idx.vecsegs` and false for
    `idx.vecseg.tmp`; `isVectorGraphComponentFileName("idx.3.vecseg")` is false.
- [ ] **Step 2: Run them, expect compilation failure.** `mvn -q -o -pl engine test -Dtest='LSMVectorIndexSegmentFileTest,NodeLocalFilesTest' -DexcludedGroups= -Dsurefire.failIfNoSpecifiedTests=false`
- [ ] **Step 3: Implement.** `.vecseg` via `OnDiskGraphIndexWriter` with the `InlineVectors` feature to a plain `Path`; load with
  `ReaderSupplierFactory.open(path)` + `OnDiskGraphIndex.load(supplier)`. Header in `.vecsegord`: magic, format version 1,
  dimensions, similarity ordinal, count, ids, then the checksum (reuse `LSMVectorIndexOrdinalMapFile.hashOf`). Add the three
  config keys with descriptions written from the spec's Intent and Configuration sections.
- [ ] **Step 4: Run the tests, expect PASS.** Same command.
- [ ] **Step 5: Commit** `feat(#13954): on-disk segment graph, id and list files`.

### Task 2: Published segments and their search

**Files:**
- Create: `engine/src/main/java/com/arcadedb/index/vector/LSMVectorIndexSegments.java`
- Test: `engine/src/test/java/com/arcadedb/index/vector/LSMVectorIndexSegmentsTest.java`

**Interfaces:**
- Consumes: Task 1 `LSMVectorIndexSegmentFile.Loaded`, `LSMVectorIndexSegmentList.Entry`.
- Produces:
  - `final class Segment implements AutoCloseable` holding `Entry entry`, `Loaded loaded`, and a `GraphSearcherPool`; package-private.
  - `LSMVectorIndexSegments` holds `volatile Segment[] published` (immutable array, replaced wholesale under the index write lock).
    Methods: `Segment[] snapshot()`; `void publish(Segment[] next)`; `int count()`; `long vectors()`.
  - `void search(Segment[] segments, VectorFloat<?> query, VectorSimilarityFunction similarity, int k, IntPredicate liveVectorId, IntPredicate coveredByMain, Set<RID> allowedRIDs, IntFunction<RID> ridOfVectorId, SegmentHitConsumer out)`
    with `@FunctionalInterface interface SegmentHitConsumer { void accept(int vectorId, RID rid, float score); }`. Per segment: a
    JVector search with `k`, accepting an ordinal only when its id is live, not covered by main, and its RID is allowed (null
    `allowedRIDs` = all).

- [ ] **Step 1: Write the failing tests:** `searchReturnsTheExactTopKAcrossTwoSegments` (two 1,000-vector segments, k=10, compare
  with brute force over both, recall@10 >= 0.95), `coveredAndDeadIdsAreSkipped`, `allowListFiltersByRid`,
  `publishReplacesTheArrayAndClosesNothingStillSearched` (a snapshot taken before `publish` still searches after it).
- [ ] **Step 2: Run, expect compilation failure.**
- [ ] **Step 3: Implement.** Closing a replaced segment is deferred to the caller (Tasks 3, 5, 6 close after the publish), so
  `publish` never closes anything.
- [ ] **Step 4: Run, expect PASS.**
- [ ] **Step 5: Commit** `feat(#13954): published segment set and per-segment search`.

### Task 3: Cutting a segment from the buffer

**Files:**
- Modify: `engine/src/main/java/com/arcadedb/index/vector/LSMVectorIndex.java` (where `deltaVectors` grows: put, `putBatchUnderLock`,
  `queueDeltaEntry`, the HA apply path; close/drop)
- Modify: `LSMVectorIndexSegments.java` (cut orchestration and the pool)
- Modify: `LSMVectorIndexMetrics.java` (segment count, vectors in segments, cuts, skipped cuts, cut duration)
- Test: `engine/src/test/java/com/arcadedb/index/vector/VectorDeltaSegmentCutTest.java` (`@Tag("vector")`)

**Interfaces:**
- Consumes: Tasks 1-2.
- Produces:
  - `LSMVectorIndex.maybeCutSegment()`: called after a write that grew the buffer, outside `lock`; submits at most one cut per index
    (an `AtomicBoolean cutInFlight`) when `segmentSize > 0` and `deltaVectors.size() >= segmentSize`.
  - JVM-wide pool `LSMVectorIndexSegments.BUILD_POOL`: a bounded `ThreadPoolExecutor` sized by `segmentBuildThreads`, daemon threads
    named `ArcadeDB-VectorSegmentBuild-N`, queue capacity 0 with a reject policy that marks the cut as skipped (it retries on the next
    write), Micrometer metrics per the `engine-concurrency` checklist.
  - Test hooks on `LSMVectorIndex`: `setBeforeSegmentPublishForTest(Runnable)` (between file write and publish).
  - `LSMVectorIndex.getSegmentCountForTest()`, `getDeltaSizeForTest()` if not already present.
- Cut steps exactly as the spec's "Cutting a segment" (snapshot under read lock, build + write off-lock, publish + drain exact ids +
  write `.vecsegs` under write lock). Segment numbers come from `nextNumber` in `.vecsegs`.

- [ ] **Step 1: Write the failing tests:**
  - `steadyIngestKeepsTheBufferBounded`: `segmentSize=500`, full rebuilds disabled (`mutationsBeforeRebuild` and
    `maxDeltaScanRatio` set so none fires), insert 5,000 vectors in batches of 50, wait for cuts to settle; assert buffer size
    `<= 500 + 50`, segment count `>= 8`, and a brute-force-checked top-10 for 20 queries matches with recall >= 0.95.
  - `entriesAddedDuringACutStayInTheBuffer`: hook inserts 10 vectors before publish; after it, those 10 are in the buffer and all
    5,000 + 10 are found by exact-id queries.
  - `segmentSizeZeroDisablesCuts`.
  - `closeDuringACutLeavesNoSegmentFile` (Review Focus 3): hook closes the database; assert no `*.vecseg` / `*.vecsegord` in the
    database directory after close and no exception logged at SEVERE.
  - `loweringSegmentSizeCutsOneAtATime` (Review Focus 4): buffer at 2,000, set `segmentSize=100` at runtime, assert the max observed
    concurrent cuts for the index is 1.
- [ ] **Step 2: Run, expect FAIL.** `mvn -q -o -pl engine test -Dtest=VectorDeltaSegmentCutTest -DexcludedGroups= -Dsurefire.failIfNoSpecifiedTests=false`
- [ ] **Step 3: Implement.** Payloads not cached in the entry are read with `deltaVectorOf`. The publish drains by vector id with a
  sorted `int[]` of the snapshot (binary search), never by list position.
- [ ] **Step 4: Run, expect PASS,** then run `VectorDeltaScanTest` and `LSMVectorIndexConcurrentRebuildVisibilityTest`, expect PASS.
- [ ] **Step 5: Commit** `feat(#13954): drain the delta buffer into segments`.

### Task 4: Every search path reads segments

**Files:**
- Modify: `LSMVectorIndex.java`: every call site of `mergeWithDeltaScan` (today near lines 9532, 9557, 9965, 10512, 10611, 11871,
  12004; re-grep, the line numbers move). The segment search runs once per query next to the delta scan, with the same `k`,
  allow-list and RID dedup set (`seenRIDs`).
- Test: `engine/src/test/java/com/arcadedb/index/vector/VectorDeltaSegmentSearchTest.java` (`@Tag("vector")`)

**Interfaces:**
- Consumes: `LSMVectorIndexSegments.search(...)` (Task 2), `segments.snapshot()` read once per query under the read lock the query
  already holds.
- `coveredByMain` = the id is in the main graph map the query is using (`Arrays.binarySearch(ordinalToVectorId, id) >= 0`, or the
  `OrdinalLookup` from `lookupOf` when the map is a renumbered one with tombstones) at a reachable ordinal: not one of the unreachable
  ordinals published with that map.

- [ ] **Step 1: Write the failing tests** (one index, `segmentSize=300`, 3,000 vectors, rebuilds disabled), each comparing against
  brute force:
  - `plainSearchFindsSegmentVectors`.
  - `filteredSearchFindsSegmentVectors` (Review Focus 1): an allow-list of 200 RIDs, half of them in segments; the result set equals
    the brute-force top-10 within the allow-list, before and after the cut.
  - `groupedSearchFindsSegmentVectors` and `hybridSearchFindsSegmentVectors`, through SQL `vectorNeighbors` with grouping and with a
    full-text term, if those paths reach `mergeWithDeltaScan` (assert the path is reached with a counter, per the "a test must reach
    the branch it names" rule).
  - `deletedAfterCutIsNeverReturned` and `reEmbeddedAfterCutReturnsOnlyTheNewVector` (Review Focus 2): delete 50 records and
    re-embed 50 whose vectors sit in segments; none of the deleted come back, each re-embedded record appears at most once and with
    the score of its new vector.
  - `noRowAppearsTwice`: across 50 queries, RIDs in each result are distinct.
- [ ] **Step 2: Run, expect FAIL.**
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run, expect PASS,** then run the recall group: `VectorSearchCorrectnessTest,ProductQuantizationTest,BinaryQuantizedSearchTest,GroupedVectorSearchTest,DeltaScanVectorSearchTest`, expect PASS.
- [ ] **Step 5: Commit** `feat(#13954): search segments on every vector search path`.

### Task 5: Full rebuild absorbs segments; segments merge

**Files:**
- Modify: `LSMVectorIndex.java`: the publish section of the full rebuild (today ~4850-4926), after the new `ordinalToVectorId` is
  known.
- Modify: `LSMVectorIndexSegments.java` (merge)
- Test: `engine/src/test/java/com/arcadedb/index/vector/VectorDeltaSegmentRebuildTest.java` (`@Tag("vector")`)

**Interfaces:**
- Consumes: Tasks 1-4.
- Produces: `LSMVectorIndexSegments.classify(Segment[] current, IntPredicate coveredByNewMain)` returning
  `record Classified(Segment[] keep, Segment[] drop)`: a segment is dropped when every id is covered or dead, kept otherwise.
  Dropped segments are closed and their files deleted after the publish, and `.vecsegs` rewritten without them, inside the same
  write-locked publish.
- Merge: after a cut publishes, when `count() > maxSegments`, submit (same pool, same in-flight flag) a merge of the smallest
  segments until the count is `maxSegments / 2`: build one graph from their live, uncovered vectors, write it as a new segment,
  publish it replacing them, delete their files.

- [ ] **Step 1: Write the failing tests:**
  - `rebuildDropsFullyCoveredSegments`: cut 4 segments, run a full rebuild, assert segment count 0, no `*.vecseg` left, recall
    unchanged.
  - `rebuildRacingCutsLosesAndDuplicatesNothing`: start a rebuild, use `afterLiveSetReadForTest` to insert 1,000 more vectors so
    segments are cut during it, let both finish; assert every live record is returned by its own exact-vector query exactly once.
  - `aLiveIdTheBuildMissedStaysSearchable`: reproduce the commit-window case with `afterLiveSetReadForTest` committing a vector
    already in a segment's id range; it is returned after publish.
  - `mergeKeepsTheCountBounded`: `segmentSize=200`, `maxSegments=4`, ingest 4,000; assert count `<= 4` after settling and recall
    >= 0.95.
  - `recallWithEightSegmentsMatchesASingleGraph` (spec Acceptance, method-level `@Tag("slow")` is not needed, the class is
    `vector`): 100,000 vectors of 64 dimensions from `ClusteredVectorDataset`, `segmentSize=11,000`, `maxSegments=8` so 8
    segments plus a main graph of the first 12,000; recall@10 over 100 queries against brute force, then a full rebuild into one
    graph and the same measurement; assert `segmentedRecall >= singleGraphRecall - 0.02`, parameterized over COSINE, EUCLIDEAN and
    DOT_PRODUCT.
- [ ] **Step 2: Run, expect FAIL.**
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run, expect PASS,** then `VectorDeltaScanTest,LSMVectorIndexConcurrentRebuildVisibilityTest,Issue13262ExhaustiveSearchWithConcurrentCommitTest,Issue12828RebuildSnapshotInFlightCommitTest,PqCodesStaleForRebuiltGraphTest`, expect PASS.
- [ ] **Step 5: Commit** `feat(#13954): rebuild absorbs segments, segments merge past maxSegments`.

### Task 6: Reopen loads segments

**Files:**
- Modify: `LSMVectorIndex.java`: the open path and the gap rebuild (`reuseStalePrefixGraph` and the delta-from-gap code); delete
  unlisted `.vecseg`/`.vecsegord`/`.tmp` at open.
- Test: `engine/src/test/java/com/arcadedb/index/vector/VectorDeltaSegmentReopenTest.java` (`@Tag("vector")`)

**Interfaces:**
- Consumes: Tasks 1-5. The gap excludes ids covered by a valid segment and ids covered by the main graph.

- [ ] **Step 1: Write the failing tests:**
  - `reopenLoadsSegmentsInsteadOfRefillingTheBuffer`: cut 5 segments, close, reopen; assert segment count 5 and buffer size equals
    what it was before close (not +5 x `segmentSize`), and recall unchanged.
  - `orphanSegmentFilesAreDeletedAtOpen`: drop a stray `idx.99.vecseg` and `idx.99.vecsegord` in the directory; gone after reopen.
  - `aCorruptListedSegmentReturnsItsVectorsToTheBuffer`: flip a byte in a `.vecsegord`; after reopen that segment is gone, the
    buffer holds its vectors, every vector is still found.
  - `aSegmentFromAnotherDimensionIsDropped` (Review Focus 5): drop and recreate the index with the same name and another dimension,
    copy an old `.vecseg`/`.vecsegord`/`.vecsegs` set in before reopen; assert no segment is loaded and searches return only the new
    index's vectors.
  - `segmentsBeforeTheFirstMainGraphSurviveReopen`: cut segments before any full rebuild ran, reopen, all vectors found.
- [ ] **Step 2: Run, expect FAIL.**
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run, expect PASS,** then `VectorGraphStalenessTest,PersistedGraphSurvivesReopenAfterChurnTest,LSMVectorIndexBuildSurvivesCrashTest`, expect PASS.
- [ ] **Step 5: Commit** `feat(#13954): reload segments at open`.

### Task 7: Compaction remaps segment ids

**Files:**
- Modify: `LSMVectorIndex.java`: `renumberResidentIds` (~1177) and the compaction section that calls it.
- Test: `engine/src/test/java/com/arcadedb/index/vector/VectorDeltaSegmentCompactionTest.java` (`@Tag("vector")`)

**Interfaces:**
- Consumes: `LSMVectorIndexSegmentFile.writeIds(int[])` (Task 1), `lookupOf(int[])`.
- In the same write-locked section: each segment's `ordinalToVectorId` is mapped with the same one-pass merge
  `renumberResidentIds` uses for the main map (dead ids become -1, and a map with any -1 gets an `OrdinalLookup` via `lookupOf`);
  assert the live ids stay ascending. Then `writeIds` per segment, then `.vecsegs` with the new checksums and min/max, last.
- Test hook: `setBetweenSegmentIdRewritesForTest(Runnable)`.

- [ ] **Step 1: Write the failing tests:**
  - `compactionKeepsTopKUnchanged`: cut segments, delete 40% of records to make compaction run, record the top-10 of 20 queries,
    compact, assert identical RID lists.
  - `crashBetweenIdRewritesLosesNothing`: the hook throws after the first segment's ids are rewritten; reopen; the stale segment is
    dropped, every live record is still returned by its exact-vector query.
- [ ] **Step 2: Run, expect FAIL.**
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run, expect PASS,** then `LSMVectorIndexCompactionTest,LSMVectorIndexAutoCompactionTest,CompactIndexKeepsGraphReusableTest,Issue13484CertifyShippedCompactionGraphTest`, expect PASS.
- [ ] **Step 5: Commit** `feat(#13954): compaction remaps segment ids`.

### Task 8: HA

**Files:**
- Test: `ha-raft/src/test/java/com/arcadedb/server/ha/raft/VectorDeltaSegmentHATest.java` (extends `BaseRaftHATest`, 3 nodes)
- Modify only if the test fails: the snapshot/backup file filters.

- [ ] **Step 1: Write the test** `followerInstalledFromSnapshotServesSegmentVectors`: on the leader, `segmentSize=200`, ingest 2,000
  vectors so segments exist; add a fresh follower that installs from a snapshot; assert its database directory has no `*.vecseg*`
  file before its own cuts, and that 20 exact-vector queries on it return every record. Also assert the existing replica
  consistency check reports no divergence.
- [ ] **Step 2: Run** `mvn -q -o -pl ha-raft -am test -Dtest=VectorDeltaSegmentHATest -DexcludedGroups= -Dsurefire.failIfNoSpecifiedTests=false`.
  Expected: PASS if Task 1's node-local classification is enough; otherwise fix the filter that ships or compares the file and rerun.
- [ ] **Step 3: Run** `VectorIndexFollowerReplicationHATest`, expect PASS.
- [ ] **Step 4: Commit** `test(#13954): segments stay node-local under HA`.

### Task 9: Stats and docs in code

**Files:**
- Modify: `LSMVectorIndex.java` (index JSON stats: `segments`, `segmentVectors`, `segmentCuts`, `segmentMerges`, `skippedCuts`)
- Test: extend `VectorDeltaSegmentCutTest` with `statsReportSegments`.

- [ ] **Step 1: Write the failing test** asserting the five stats keys after two cuts (`segments == 2`, `segmentCuts == 2`).
- [ ] **Step 2: Run, expect FAIL. Step 3: implement. Step 4: run, expect PASS.**
- [ ] **Step 5: Run the whole vector lane once:** `mvn -q -o -pl engine test -Dgroups=vector`, expect PASS; then compile all modules
  `mvn -q -o -DskipTests compile`.
- [ ] **Step 6: Commit** `feat(#13954): segment stats`.

After merge (not a task): run the bench soak at M on both variants and check the heap floor slope against #13737's 0.05/h.
