# Split LSMVectorIndex, step 1: quantization - Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Move the INT8/BINARY conversion and the product quantization (PQ) of `LSMVectorIndex` into two classes, `VectorQuantizer` and `VectorProductQuantization`, with no change in behavior (step 1 of #15592).

**Architecture:** `VectorQuantizer` is a stateless final class of static methods. `VectorProductQuantization` owns the PQ state (`pqFile`, `pqCodes`, `persistedPQKnownStale`, `lastPqTrainingSampleSize`, `lastPqReusedCodes`), holds a reference to its index, and reaches the index only through methods. First the index stops touching the PQ state outside the PQ methods (one commit), then those methods move as a block (a second commit), so `git diff --color-moved` shows the move.

**Tech Stack:** Java 21, JUnit 5, AssertJ, jvector.

**Spec:** `docs/superpowers/specs/2026-12-17-split-lsmvectorindex-design.md` (step 1, "How the classes fit together", "Each PR")

## Global Constraints

- No change to behavior, file formats, the replication protocol, settings, metrics, statistics, log texts and levels, or public API.
- No change to locking. The moved code takes no lock. `persistProductQuantization` and `rebuildProductQuantizationFor` keep their comment that the caller holds `graphBuildLock`.
- The moved code reaches the index through methods, never its fields. Each method of the index it needs is listed in the PR body.
- Every moved `LogManager.instance().log(this, ...)` becomes `log(index, ...)`, so the logger category stays `LSMVectorIndex`.
- `pqCodes` stays one volatile reference to one `PQCodes` record: codes, codebook, ordinal map and statistics are always published together.
- Method names and comments are kept as they are.
- `final` where possible, no braces around single statements, no fully qualified names, no Claude author, AssertJ `assertThat(...)`.
- Only quantization code changes. Nothing else in `LSMVectorIndex` is moved, renamed or reformatted.
- Line numbers below are for `main` at `d99731d7f4`; find methods by name.
- `$WS` in commands is this plan's workspace directory (`.superpowers/sdd/<plan>/`).

## Review Focus

- **Renumbering after a compaction.** `renumberResidentIds` rebinds the codes to the new ordinal map, then unbinds codes bound to any other map. The two must stay in that order, under the write lock the caller holds. Covered by `CompactIndexKeepsProductQuantizationReusableTest`; the task runs it.
- **The reopen routes snapshot the codes once.** `loadPersistedGraphOrDecidePrefix`, `reusePersistedGraphDespiteDeletions` and `reuseStalePrefixGraph` read `pqCodes` once and check everything against that snapshot. A conversion that reads the held codes a second time would compare against newer codes. Each must still read them exactly once.
- **A PQ load failure on open** still leaves the index answering approximate searches exactly, without refusing writes (#9892). The `try/catch` around the load stays in `materializeLocations`.
- **`drop()` and `compactAfterRebuild()`** still delete the PQ file and clear the codes.
- **Backup archiving** (`LSMVectorIndexGraphSideFiles`) still reads `getProductQuantizationFilePath()` and `isPersistedPQKnownStale()` on the index.

---

### Task 1: `VectorQuantizer` for INT8 and BINARY

**Files:**
- Create: `engine/src/main/java/com/arcadedb/index/vector/VectorQuantizer.java`
- Modify: `engine/src/main/java/com/arcadedb/index/vector/LSMVectorIndex.java` (the block under `// ========== QUANTIZATION HELPER METHODS ==========`, ~8017-8186; callers in `persistVectorWithLocation`, `candidateScorer`, `holdsExactly`)
- Test: `engine/src/test/java/com/arcadedb/index/vector/VectorQuantizerTest.java`

**Interfaces:**
- Produces, all `static`, package-private, in `final class VectorQuantizer` with a private constructor:
  - `VectorQuantizationMetadata quantize(VectorQuantizationType type, float[] vector)`: `null` for `NONE` and `PRODUCT`, `IndexException("Unsupported quantization type: " + type)` otherwise. Was `quantizeVector`, which returned `Object`; callers already cast to `VectorQuantizationMetadata`, so the cast goes.
  - `VectorQuantizationMetadata.Int8QuantizationMetadata quantizeToInt8(float[] vector)`
  - `VectorQuantizationMetadata.BinaryQuantizationMetadata quantizeToBinary(float[] vector)`
  - `float[] dequantize(byte[] quantized, VectorQuantizationMetadata qmeta)` (was `dequantizeVector`), plus private `dequantizeFromInt8`, `dequantizeFromBinary`.

- [ ] **Step 1: Write the failing test**

`VectorQuantizerTest`, plain JUnit 5, no database. Tests and assertions:

```java
@Test void int8MapsTheMinimumTo128BelowZeroAndTheMaximumTo127() {
  final var q = VectorQuantizer.quantizeToInt8(new float[] { 0f, 0.5f, 1f });
  assertThat(q.min).isEqualTo(0f);
  assertThat(q.max).isEqualTo(1f);
  assertThat(q.quantized).containsExactly((byte) -128, (byte) 0, (byte) 127);
}
@Test void int8OfAConstantVectorIsAllZero() // {3,3,3} -> quantized all 0, min == max == 3
@Test void int8OfTheWidestFiniteRangeDoesNotOverflow() // {-3e38f, 3e38f} -> {-128, 127} (#13597)
@Test void int8RoundTripsWithinOneStep() // {-1, 0.25, 1}: dequantize(quantizeToInt8(v)) within 2/255 of v per component
@Test void binarySetsTheBitsAtOrAboveTheMedian() // {1,4,2,3} -> packed[0] == 0b1010, originalLength 4
@Test void binaryOfAVectorOnItsMinimumForHalfItsComponentsDoesNotReadAsConstant() // {0,0,0,5}: packed[0] == 0b1000
@Test void binaryOfAConstantVectorHasEveryBitSet() // {2,2,2}: packed[0] == 0b111
@Test void quantizeReturnsNullForNoneAndProduct()
@Test void dequantizeRefusesMissingMetadata() // dequantize(new byte[1], null) throws IndexException
```

Before writing each expected value, check it against the current private method in `LSMVectorIndex` by reading it: the test pins today's behavior, it does not define a new one. If a value differs, the test is wrong.

- [ ] **Step 2: Run it to verify it fails**

Run: `mvn -o -q -pl engine -am test -Dtest='VectorQuantizerTest' -Dsurefire.failIfNoSpecifiedTests=false`
Expected: compilation failure, `cannot find symbol ... VectorQuantizer`.

- [ ] **Step 3: Move the six methods into `VectorQuantizer`**

Cut them from the index, paste them unchanged except: `static`, `quantizeVector` renamed `quantize` with a `type` parameter replacing `metadata.quantizationType`, `dequantizeVector` renamed `dequantize`. Callers in the index call `VectorQuantizer.quantize(metadata.quantizationType, vector)`, `VectorQuantizer.quantizeToBinary(vector)` and `VectorQuantizer.dequantize(written, qmeta)`. Remove imports the index no longer uses.

- [ ] **Step 4: Run the test and the existing quantization tests**

Run: `mvn -o -q -pl engine -am test -Dtest='VectorQuantizerTest,LSMVectorIndexInt8IngestTest,LSMVectorIndexQuantizationTest,LSMVectorIndexQuantizationComprehensiveTest,BinaryQuantizedSearchTest,Issue13597Int8RangeOverflowTest,QuantizedBuildVectorsTest' -Dsurefire.failIfNoSpecifiedTests=false`
Expected: BUILD SUCCESS, 0 failures.

- [ ] **Step 5: Commit**

```bash
git add engine/src/main/java/com/arcadedb/index/vector/VectorQuantizer.java engine/src/main/java/com/arcadedb/index/vector/LSMVectorIndex.java engine/src/test/java/com/arcadedb/index/vector/VectorQuantizerTest.java
git commit -m "refactor(#15592): INT8 and BINARY conversion move to VectorQuantizer"
```

---

### Task 2: The index touches the PQ state only through PQ methods

**Files:**
- Modify: `engine/src/main/java/com/arcadedb/index/vector/LSMVectorIndex.java`
- Modify: `engine/src/test/java/com/arcadedb/index/vector/ProductQuantizationTest.java` (~2876, the reflective call)

The "PQ block" is the run of methods from `getProductQuantizationFilePath` (~5698) to the end of `buildAndPersistPQ` (~6446), plus `createPQFileWithFallback` (~1760). After this task no other method of the index names `pqFile`, `pqCodes`, `persistedPQKnownStale`, `lastPqTrainingSampleSize` or `lastPqReusedCodes`.

**Interfaces:**
- Produces, new package-private methods placed in the PQ block (moved with it in Task 3):
  - `LSMVectorIndexPQFile pqFile()`: the PQ file, never `null` after construction.
  - `PQCodes heldCodes()`: the codes in hand, one volatile read. The snapshot the reopen routes take.
  - `void carryCodesOverRenumbering(int[] oldOrdinalMap, int[] renumbered)`: the first write in `renumberResidentIds` (rebind codes bound to `oldOrdinalMap` to `renumbered`).
  - `void unbindCodesNotLaidOutBy(int[] ordinalMap)`: the second write in `renumberResidentIds` (codes bound to another non-null map are rebound to `null`).
  - `void loadPersistedCodes()`: the body of the `if (pqFile.loadPQ())` block in `materializeLocations`, with its INFO log. Throws what `loadPQ` throws; the `try/catch` and its WARNING stay in `materializeLocations`.
  - `void initProductQuantization(String filePath)`: assigns `pqFile = createPQFileWithFallback(filePath)`; both constructors call it.
- Made package-private: `persistProductQuantization`, `getOrCreateGraphBuildPool` (still `synchronized` on the index), and every PQ-block method a non-PQ method calls (listed below).

- [ ] **Step 1: Run the PQ tests on the unchanged code**

Run: `mvn -o -q -pl engine -am test -Dtest='ProductQuantizationTest,PqCodesStaleForRebuiltGraphTest,CompactIndexKeepsProductQuantizationReusableTest,LSMVectorIndexSmallPQTest,VectorGraphPersistTest' -Dsurefire.failIfNoSpecifiedTests=false`
Expected: BUILD SUCCESS. This is the baseline; a failure here is not caused by this plan and stops the task until understood.

- [ ] **Step 2: Replace the reflective call in `ProductQuantizationTest`**

Make `persistProductQuantization` package-private and call it directly: `index.persistProductQuantization(pq, failing, index.getOrdinalToVectorIdForTest(), null, index.pqCodesForTest().stats())`. The `InvocationTargetException` unwrap becomes a plain `catch (final Throwable e) { escaped = e; }`. Remove the `Method` import if unused.

- [ ] **Step 3: Convert every use outside the PQ block**

| Where (method) | Today | After |
|---|---|---|
| fields ~437-457 | `pqFile` assigned in constructors | `initProductQuantization(mutable.getFilePath())` in both constructors |
| `captureGraphBuildDiagnostics` | `pqFile != null ? pqFile.getFilePath()` | `pqFile()` |
| `rewriteDataFileWithLiveEntries` | `pqFile.relocate(...)` | `pqFile().relocate(...)` |
| `renumberResidentIds` | two writes of `pqCodes` | `carryCodesOverRenumbering(oldOrdinalMap, renumbered)` inside the `if`, `unbindCodesNotLaidOutBy(ordinalToVectorId)` after it |
| `materializeLocations` | `pqFile.loadPQ()` block | `loadPersistedCodes()` inside the same `try` |
| `loadPersistedGraphOrDecidePrefix`, `reusePersistedGraphDespiteDeletions`, `reuseStalePrefixGraph` | `pqFile` reads, `final PQCodes checkedCodes = pqCodes` | `pqFile()`, `final PQCodes checkedCodes = heldCodes()`: still one read each |
| `buildGraphFromScratchExclusively` | `pqFile != null` | `pqFile() != null` |
| `isPQSearchAvailable` | `pqCodes` | `heldCodes()` |
| `setPqCodesForTest`, `pqCodesForTest`, `pqCodesGraphFingerprintForTest` | the fields | move into the PQ block unchanged; they move with it |

The `pqFile != null` checks stay as `pqFile() != null`: removing them is a behavior question for another issue.

- [ ] **Step 4: Check that nothing outside the PQ block names the state**

Run: `rtk proxy grep -n -E "\b(pqFile|pqCodes|persistedPQKnownStale|lastPqTrainingSampleSize|lastPqReusedCodes)\b" engine/src/main/java/com/arcadedb/index/vector/LSMVectorIndex.java`
Expected: every hit is a field declaration, a comment, or inside the PQ block (including the test hooks moved into it). Write the list of hits outside the block into the ledger; it must be empty apart from comments.

- [ ] **Step 5: Compile and run the PQ tests**

Run: the command of Step 1.
Expected: BUILD SUCCESS, same test count as Step 1.

- [ ] **Step 6: Commit**

```bash
git add engine/src/main/java/com/arcadedb/index/vector/LSMVectorIndex.java engine/src/test/java/com/arcadedb/index/vector/ProductQuantizationTest.java
git commit -m "refactor(#15592): the vector index reaches its PQ state only through the PQ methods"
```

---

### Task 3: Move the PQ block to `VectorProductQuantization`

**Files:**
- Create: `engine/src/main/java/com/arcadedb/index/vector/VectorProductQuantization.java`
- Modify: `engine/src/main/java/com/arcadedb/index/vector/LSMVectorIndex.java`
- Modify: `ProductQuantizationTest.java`, `PqCodesStaleForRebuiltGraphTest.java` (references to `LSMVectorIndex.PQCodes`, `LSMVectorIndex.sampleOrdinals`, `LSMVectorIndex.previousOrdinalsOf`)

**Interfaces:**
- Consumes: Task 2's methods, now members of the new class.
- Produces: `final class VectorProductQuantization`, package-private, constructor `VectorProductQuantization(LSMVectorIndex index, String filePath)` (does what `initProductQuantization` did). Nested records `PQCodes` and `PQEncoding` and static `sampleOrdinals`, `previousOrdinalsOf`, `meanRelativeError` move with it. The index has `private VectorProductQuantization productQuantization;` assigned in both constructors, and a package-private accessor `VectorProductQuantization productQuantization()`.

What stays in the index: `rebuildProductQuantizationFor` (it reads the pages: `snapshotOf`, `vectorIndex()`, `computeGraphBuildCacheCapacity`, `isDatabaseReadOnly`; it calls `productQuantization.buildAndPersistPQ(...)`), `pqBuildScoreProvider` and `pqScoreFunction` (scoring, steps 7 and 10), the public `isPQSearchAvailable` and `getPQVectorCount`, and thin delegates for every package-private method other classes or tests call on the index: `getProductQuantizationFilePath`, `isPersistedPQKnownStale`, `getLastPqTrainingSampleSize`, `getLastPqReusedCodes`, `pqCodesForTest`, `setPqCodesForTest`, `pqCodesGraphFingerprintForTest`, `persistProductQuantization`. `pqCodesForPublishedGraphForTest` stays a real method of the index, `productQuantization.pqCodesFor(ordinalToVectorId)`, since the ordinal map is graph core. Delegates keep the tests and `LSMVectorIndexGraphSideFiles` unchanged apart from the type references above.

- [ ] **Step 1: Write the failing compile check**

Change the test references (`LSMVectorIndex.PQCodes` -> `VectorProductQuantization.PQCodes`, same for `sampleOrdinals` and `previousOrdinalsOf`).

Run: `mvn -o -q -pl engine -am test-compile`
Expected: compilation failure, `cannot find symbol ... VectorProductQuantization`.

- [ ] **Step 2: Move the block**

Cut the PQ block and `createPQFileWithFallback` into the new class, in the same order. The only lines that change inside the moved code:
- `LogManager.instance().log(this, ...)` -> `log(index, ...)`
- `metadata.` -> `index.getMetadata().` (read it once into a local where one method reads it several times, as `final LSMVectorIndexMetadata metadata = index.getMetadata();`, so the body lines stay as they are)
- `indexName` -> `index.getName()`
- `getDatabase()` -> `index.getDatabase()`; `getOrCreateGraphBuildPool()` -> `index.getOrCreateGraphBuildPool()`
- Javadoc `{@link #...}` to a member that stayed in the index -> `{@link LSMVectorIndex#...}`

Every call site in the index goes through `productQuantization.` . List each index method the new class calls in the ledger; the PR body repeats it.

- [ ] **Step 3: Compile**

Run: `mvn -o -q -pl engine -am test-compile`
Expected: BUILD SUCCESS.

- [ ] **Step 4: Check the move is a move**

Run: `git diff --color-moved=dimmed-zebra --stat HEAD && git diff --color-moved=dimmed-zebra HEAD -- engine/src/main/java/com/arcadedb/index/vector/ | rtk proxy grep -c -E "^\+.*log\(index"`
Expected: the count of `log(index` lines equals the count of `log(this` lines removed from the PQ block. Skim the colored diff: everything other than the substitutions above shows as moved.

- [ ] **Step 5: Run all vector tests**

Run: `mvn -o -pl engine -am test -Dtest='com.arcadedb.index.vector.**.*Test,com.arcadedb.function.sql.vector.**.*Test,CypherVectorIndexTest' -Dsurefire.failIfNoSpecifiedTests=false > "$WS/task-3-vector.log" 2>&1; tail -40 "$WS/task-3-vector.log"`
Expected: BUILD SUCCESS; count from Maven's `Results:` line. The `vector` and `slow` lanes are included (only `benchmark` is excluded by default). Any failure: check it also fails on `main` at `d99731d7f4` before calling it unrelated (known flaky on `main`: `VectorGraphStalenessTest.aSessionThatInsertsBeforeItSearchesStillReusesThePersistedGraphAsAPrefix`, `LSMVectorIndexEuclideanOrderingTest.euclideanRecallAtSmallCoordinateScalesOnABuiltGraph`).

- [ ] **Step 6: Run the HA vector tests and the census**

Run: `mvn -o -pl ha-raft -am test -Dtest='*Vector*Test' -Dsurefire.failIfNoSpecifiedTests=false > "$WS/task-3-ha.log" 2>&1; tail -30 "$WS/task-3-ha.log"`
Run: `mvn -o -pl census -am test -Dtest='com.arcadedb.census.**' -Dsurefire.failIfNoSpecifiedTests=false > "$WS/task-3-census.log" 2>&1; tail -30 "$WS/task-3-census.log"`
Expected: BUILD SUCCESS for both. `LogMessageArityCensusTest` and `NoRawJulLoggersCensusTest` cover the moved log calls.

- [ ] **Step 7: Commit**

```bash
git add engine/src/main/java/com/arcadedb/index/vector/VectorProductQuantization.java engine/src/main/java/com/arcadedb/index/vector/LSMVectorIndex.java engine/src/test/java/com/arcadedb/index/vector/ProductQuantizationTest.java engine/src/test/java/com/arcadedb/index/vector/PqCodesStaleForRebuiltGraphTest.java
git commit -m "refactor(#15592): product quantization moves to VectorProductQuantization"
```

---

## After the tasks

- `wc -l engine/src/main/java/com/arcadedb/index/vector/LSMVectorIndex.java`: expect roughly 17,100 (about 800 fewer). Report the number in the PR body.
- PR body: the three commits and what each is, the index methods the new class calls (Task 3 ledger), the line count, and "no behavior change; review commit 3 with `git diff --color-moved`".
- Sub-issue: open one sub-issue of #15592 for this step when the PR opens (decision 3 of the spec); the PR closes the sub-issue, not #15592.
- No benchmark run: the spec asks for one only for steps 2, 3, 9 and 10.
- After merge, wait for one nightly performance run before step 2 merges.
