/*
 * Copyright © 2021-present Arcade Data Ltd (info@arcadedata.com)
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 *
 * SPDX-FileCopyrightText: 2021-present Arcade Data Ltd (info@arcadedata.com)
 * SPDX-License-Identifier: Apache-2.0
 */
package com.arcadedb.index.vector;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.TestHelper;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.database.RID;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.log.LogManager;
import com.arcadedb.log.Logger;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.Type;
import com.arcadedb.utility.Pair;
import io.github.jbellis.jvector.vector.VectorizationProvider;
import io.github.jbellis.jvector.vector.types.VectorTypeSupport;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.logging.Level;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Regression tests for the completeness of a vector search next to the delta buffer: an exhaustive search (k at or above the
 * live count) answers every record after writes no graph build absorbed, also when a commit lands between the clamp of its
 * {@code k} and its locks, and the shortfall completion scan runs only when a member the walk could answer was not reached.
 * Every test keeps the graph as built: no rebuild may absorb the writes behind its back.
 */
class VectorExhaustiveSearchTest extends TestHelper {
  /*
   * Issue #13128: an exhaustive {@code vector.neighbors} (k at or above the number of live vectors) answers every record on a freshly
   * built graph, because the walk comes up short and the issue #3722 brute-force completion fills the answer. After a write that no
   * graph build has absorbed, the vector lives only in the delta buffer and has no graph ordinal: the rows found counted it, the
   * budget the completion compares them with did not (it was capped by the number of graph ordinals), so a single delta-only row
   * hid one graph node the walk had not reached, and the completion never ran. The answer silently came back one record short.
   * <p>
   * The budget now counts the delta-only rows the search can return. It is judged only once the answer is short of the live count,
   * so a healthy search pays nothing for it, and it stays bounded by the live count, so a graph carrying tombstones next to a delta
   * buffer does not pay a completion scan (and a WARNING) on every search.
   */
  private static final int               DIMENSIONS = 8;

  private static final VectorTypeSupport VTS        = VectorizationProvider.getInstance().getVectorTypeSupport();

  @BeforeEach
  void keepTheGraphAsBuilt() {
    // The writes of the tests stay in the delta buffer: no rebuild may absorb them behind the test's back
    GlobalConfiguration.VECTOR_INDEX_MUTATIONS_BEFORE_REBUILD.setValue(1_000_000);
    GlobalConfiguration.VECTOR_INDEX_REBUILD_GRAPH_RATIO.setValue(0f);
    GlobalConfiguration.VECTOR_INDEX_INACTIVITY_REBUILD_TIMEOUT_MS.setValue(0);
  }

  @AfterEach
  void restoreTheRebuildPolicy() {
    GlobalConfiguration.VECTOR_INDEX_MUTATIONS_BEFORE_REBUILD.reset();
    GlobalConfiguration.VECTOR_INDEX_REBUILD_GRAPH_RATIO.reset();
    GlobalConfiguration.VECTOR_INDEX_INACTIVITY_REBUILD_TIMEOUT_MS.reset();
  }

  // Regression: #13128
  /**
   * The reporter's repro: 1,300 clustered 8-d COSINE vectors on a hierarchical graph. The walk of such a graph can leave a node
   * out (which seeds do depends on the float arithmetic of the platform), and the exhaustive answer of the built graph is then
   * completed by the scan. One insert later the answer was one record short.
   */
  @ParameterizedTest
  @MethodSource("seeds")
  void anExhaustiveSearchAnswersEveryRecordAfterOneInsert(final int seed) {
    final int n = 1300;
    final Random random = new Random(seed);
    createType("COSINE", "NONE", 32, 8, true);
    final float[][] centers = new float[6][DIMENSIONS];
    for (final float[] center : centers)
      for (int j = 0; j < DIMENSIONS; j++)
        center[j] = (float) (random.nextGaussian() * 3);

    database.transaction(() -> {
      for (int i = 0; i < n; i++) {
        final float[] vector = new float[DIMENSIONS];
        final float[] center = centers[random.nextInt(centers.length)];
        for (int j = 0; j < DIMENSIONS; j++)
          vector[j] = center[j] + (float) (random.nextGaussian() * 0.3);
        database.newDocument("Doc").set("v", vector).save();
      }
    });
    final LSMVectorIndex index = vectorIndex();
    index.buildVectorGraphNow();

    final float[] query = gaussian(random);
    assertThat(index.findNeighborsFromVector(query, n + 50)).as("the built graph answers every record").hasSize(n);

    insertOne(random);

    assertThat(index.findNeighborsFromVector(query, n + 50)).as("and still does after one insert").hasSize(n + 1);
  }

  // Regression: #13128
  /**
   * A BINARY index with a hierarchical graph leaves about 5% of its nodes out of every walk, so the completion is its normal
   * path, and the answer was short by up to the number of delta-only rows after W inserts.
   */
  @ParameterizedTest
  @ValueSource(ints = { 1, 2, 3 })
  void anExhaustiveSearchOfABinaryHierarchicalIndexAnswersEveryRecordAfterManyInserts(final int seed) {
    final int n = 1100;
    final int writes = 20;
    final Random random = new Random(seed);
    createType("COSINE", "BINARY", 100, 16, true);
    database.transaction(() -> {
      for (int i = 0; i < n; i++)
        database.newDocument("Doc").set("v", gaussian(random)).save();
    });
    final LSMVectorIndex index = vectorIndex();
    index.buildVectorGraphNow();

    final float[] query = gaussian(random);
    assertThat(index.findNeighborsFromVector(query, n + 50, 2000, null)).as("the built graph answers every record").hasSize(n);

    database.transaction(() -> {
      for (int i = 0; i < writes; i++)
        database.newDocument("Doc").set("v", gaussian(random)).save();
    });

    assertThat(index.findNeighborsFromVector(query, n + writes + 50, 2000, null)).as("and still does after %d inserts", writes)
        .hasSize(n + writes);
  }

  // Regression: #13128
  /** The shape of the report: the SQL function, asked for more neighbours than there are records, after writes no build absorbed. */
  @ParameterizedTest
  @ValueSource(ints = { 1, 2, 3 })
  void theSqlFunctionAnswersEveryRecordAfterInserts(final int seed) {
    final int n = 1100;
    final int writes = 20;
    final Random random = new Random(seed);
    createType("COSINE", "BINARY", 100, 16, true);
    database.transaction(() -> {
      for (int i = 0; i < n; i++)
        database.newDocument("Doc").set("v", gaussian(random)).save();
    });
    vectorIndex().buildVectorGraphNow();
    final float[] query = gaussian(random);
    database.transaction(() -> {
      for (int i = 0; i < writes; i++)
        database.newDocument("Doc").set("v", gaussian(random)).save();
    });

    try (final ResultSet resultSet = database.query("sql",
        "SELECT count(*) AS rows FROM (SELECT expand(vector.neighbors('Doc[v]', :q, :k, {efSearch: 2000})))",
        Map.of("q", query, "k", n + writes + 50))) {
      assertThat(resultSet.next().<Long>getProperty("rows")).isEqualTo(n + writes);
    }
  }

  // Regression: #13128
  /**
   * The filtered form: an allow-list that is the whole index (every live vector, the new ones included) asked with
   * {@code k = allowList.size()}. The allow-list size capped the budget only when it was the smaller of the two, and with the
   * whole index it was not, so the delta-only rows hid the nodes the walk had not reached. A BINARY index with a hierarchical
   * graph leaves some out of every walk.
   */
  @ParameterizedTest
  @ValueSource(ints = { 1, 2, 3 })
  void anAllowListOfTheWholeIndexAnswersEveryRecordAfterInserts(final int seed) {
    final int n = 1100;
    final Random random = new Random(seed);
    createType("COSINE", "BINARY", 100, 16, true);
    final List<RID> rids = new ArrayList<>();
    database.transaction(() -> {
      for (int i = 0; i < n; i++)
        rids.add(database.newDocument("Doc").set("v", gaussian(random)).save().getIdentity());
    });
    final LSMVectorIndex index = vectorIndex();
    index.buildVectorGraphNow();
    final float[] query = gaussian(random);

    database.transaction(() -> {
      for (int i = 0; i < 20; i++)
        rids.add(database.newDocument("Doc").set("v", gaussian(random)).save().getIdentity());
    });
    final Set<RID> allowList = new HashSet<>(rids);

    assertThat(index.findNeighborsFromVector(query, allowList.size(), 2000, allowList))
        .as("every member of the allow-list is answered").hasSize(allowList.size());
  }

  // Regression: #13128
  /**
   * A graph that carries tombstones next to a delta buffer is NOT a shortfall: the live count is what the answer is judged by,
   * and the tombstoned ordinals no query can return must not be counted next to the delta-only rows. Counting both would have
   * every exhaustive search pay a completion scan and log a WARNING about a healthy graph.
   */
  @Test
  void aTombstonedGraphNextToADeltaBufferDoesNotScanOnEverySearch() {
    final int n = 1200;
    final int deleted = 40;
    final int inserted = 10;
    final Random random = new Random(13128);
    createType("COSINE", "NONE", 100, 16, false);
    final List<RID> rids = new ArrayList<>();
    database.transaction(() -> {
      for (int i = 0; i < n; i++)
        rids.add(database.newDocument("Doc").set("v", gaussian(random)).save().getIdentity());
    });
    final LSMVectorIndex index = vectorIndex();
    index.buildVectorGraphNow();

    database.transaction(() -> {
      for (int i = 0; i < deleted; i++)
        database.lookupByRID(rids.get(i), false).asDocument().delete();
    });
    insertMany(random, inserted);

    final int live = n - deleted + inserted;
    final float[] query = gaussian(random);
    final long scansBefore = bruteForceScans(index);
    for (int i = 0; i < 3; i++)
      assertThat(index.findNeighborsFromVector(query, live + 50)).as("every live record is answered").hasSize(live);
    assertThat(bruteForceScans(index) - scansBefore).as("and the answer is complete without a completion scan").isZero();
  }

  // Regression: #13128
  /**
   * The delta-only rows the budget counts are the ones a search can return: a row with a graph ordinal is a node of the graph, a
   * tombstoned one is gone, and an unscorable one (the all-zero vector under COSINE) is live in the index and queued in the buffer
   * but no search returns it, so the answer is not short of it and counting it would scan on every exhaustive search. Asked of the
   * helper directly: the search itself cannot be driven with such a row, because JVector asserts on scoring it under {@code -ea}.
   */
  @Test
  void theDeltaOnlyRowsAreTheOnesASearchCanReturn() {
    final Random random = new Random(13128);
    createType("COSINE", "NONE", 100, 16, false);
    final List<RID> rids = new ArrayList<>();
    database.transaction(() -> {
      for (int i = 0; i < 20; i++)
        rids.add(database.newDocument("Doc").set("v", gaussian(random)).save().getIdentity());
    });
    final LSMVectorIndex index = vectorIndex();
    final int[] ordinalMap = { 1000, 1001, 1002, 1003 };
    final RID rid = rids.get(0);
    final int deletedId = index.residentLocationsForTest().getVectorIdsForRid(rids.get(5))[0];
    database.transaction(() -> database.lookupByRID(rids.get(5), false).asDocument().delete());
    final List<LSMVectorIndex.DeltaVectorEntry> delta = new ArrayList<>();
    // a node of the graph queued again: not delta-only
    delta.add(new LSMVectorIndex.DeltaVectorEntry(1002, rid, VTS.createFloatVector(gaussian(random))));
    // delta-only, with its payload, without it, and the pending row of a transaction
    delta.add(new LSMVectorIndex.DeltaVectorEntry(100, rid, VTS.createFloatVector(gaussian(random))));
    delta.add(new LSMVectorIndex.DeltaVectorEntry(101, rid, null));
    delta.add(new LSMVectorIndex.DeltaVectorEntry(TransactionVectorOverlay.PENDING_VECTOR_ID, rid, VTS.createFloatVector(gaussian(random))));
    // tombstoned since it was queued: gone
    delta.add(new LSMVectorIndex.DeltaVectorEntry(deletedId, rids.get(5), VTS.createFloatVector(gaussian(random))));
    // unscorable under COSINE: never returned
    delta.add(new LSMVectorIndex.DeltaVectorEntry(102, rid, VTS.createFloatVector(new float[DIMENSIONS])));
    delta.add(new LSMVectorIndex.DeltaVectorEntry(TransactionVectorOverlay.PENDING_VECTOR_ID, rid, VTS.createFloatVector(new float[DIMENSIONS])));

    assertThat(index.search().countDeltaOnlyRows(delta, ordinalMap, null)).isEqualTo(3);
    assertThat(index.search().countDeltaOnlyRows(List.of(), ordinalMap, null)).isZero();
  }

  // Regression: #13128
  /**
   * The rows a transaction wrote and has not committed are rows of its own search, so they are part of the budget the same way
   * the committed delta-only rows are: a search inside the transaction is as exhaustive as one after the commit.
   */
  @ParameterizedTest
  @ValueSource(ints = { 1, 2, 3 })
  void anExhaustiveSearchInsideATransactionAnswersItsPendingRowsToo(final int seed) {
    final int n = 1100;
    final int writes = 20;
    final Random random = new Random(seed);
    createType("COSINE", "BINARY", 100, 16, true);
    database.transaction(() -> {
      for (int i = 0; i < n; i++)
        database.newDocument("Doc").set("v", gaussian(random)).save();
    });
    final LSMVectorIndex index = vectorIndex();
    index.buildVectorGraphNow();

    final float[] query = gaussian(random);
    database.begin();
    try {
      for (int i = 0; i < writes; i++)
        database.newDocument("Doc").set("v", gaussian(random)).save();

      assertThat(index.findNeighborsFromVector(query, n + writes + 50, 2000, null))
          .as("the committed rows and the %d pending ones", writes).hasSize(n + writes);
    } finally {
      database.rollback();
    }
  }

  static IntStream seeds() {
    return IntStream.rangeClosed(1, 12);
  }

  private void createType(final String similarity, final String quantization, final int beamWidth, final int maxConnections,
      final boolean hierarchy) {
    database.getSchema().buildDocumentType().withName("Doc").withTotalBuckets(1).create().createProperty("v", Type.ARRAY_OF_FLOATS);
    database.command("sql",
        "CREATE INDEX ON Doc (v) LSM_VECTOR METADATA {dimensions: " + DIMENSIONS + ", similarity: '" + similarity + "', quantization: '"
            + quantization + "', addHierarchy: " + hierarchy + ", maxConnections: " + maxConnections + ", beamWidth: " + beamWidth
            + ", inactivityRebuildTimeoutMs: 3600000}").close();
  }

  private LSMVectorIndex vectorIndex() {
    return (LSMVectorIndex) ((TypeIndex) database.getSchema().getType("Doc").getPolymorphicIndexByProperties("v")).getIndexesOnBuckets()[0];
  }

  private RID insertOne(final Random random) {
    final List<RID> inserted = new ArrayList<>(1);
    database.transaction(() -> inserted.add(database.newDocument("Doc").set("v", gaussian(random)).save().getIdentity()));
    return inserted.get(0);
  }

  private void insertMany(final Random random, final int count) {
    database.transaction(() -> {
      for (int i = 0; i < count; i++)
        database.newDocument("Doc").set("v", gaussian(random)).save();
    });
  }

  private static float[] gaussian(final Random random) {
    final float[] vector = new float[DIMENSIONS];
    for (int j = 0; j < DIMENSIONS; j++)
      vector[j] = (float) random.nextGaussian();
    return vector;
  }

  private static long bruteForceScans(final LSMVectorIndex index) {
    return index.getStats().get("bruteForceScans");
  }

  /*
   * Issue #13262: a search clamped its {@code k} to the vectors the index addresses before it took its read locks. A commit that
   * landed between the clamp and the locks raised the live count above that {@code k}, so the search answered the nearest {@code k}
   * rows and an exhaustive one (k at or above the live count) came back short, with the farthest live records missing. The search now
   * takes its {@code k} again under the read lock, where no writer can move the counts.
   * <p>
   * The tests make the race deterministic: a hook runs after the early clamp and before the locks, and commits the rows there.
   */
  private static final int RECORDS    = 1100;

  private static final int WRITES     = 30;

  private final Random random = new Random(13262);

  // Regression: #13262
  @ParameterizedTest
  @ValueSource(strings = { "NONE", "INT8" })
  void anExhaustiveSearchAnswersTheRowsCommittedBeforeItsLocks(final String quantization) {
    final LSMVectorIndex index = indexedVectors(quantization);
    final float[] query = gaussianConcurrentCommit();
    assertThat(index.findNeighborsFromVector(query, RECORDS + WRITES + 100)).as("the built graph answers every record").hasSize(RECORDS);

    commitOnNextSearch(index);

    final List<Pair<RID, Float>> rows = index.findNeighborsFromVector(query, RECORDS + WRITES + 100);
    assertThat(rows).as("the %d records and the %d committed while the search waited for its locks", RECORDS, WRITES)
        .hasSize(RECORDS + WRITES);
    assertThat(distinctRids(rows)).hasSize(RECORDS + WRITES);
  }

  // Regression: #13262
  /** The statement modelhub runs: the SQL function over the index, asked for far more neighbours than the index holds. */
  @Test
  void theSqlFunctionAnswersTheRowsCommittedBeforeItsLocks() {
    final LSMVectorIndex index = indexedVectors("INT8");
    final float[] query = gaussianConcurrentCommit();
    commitOnNextSearch(index);

    try (final ResultSet resultSet = database.query("sql",
        "SELECT count(*) AS rows FROM (SELECT expand(vector.neighbors('Doc[v]', :q, :k)))", Map.of("q", query, "k", 100_000))) {
      assertThat(resultSet.next().<Long>getProperty("rows")).isEqualTo(RECORDS + WRITES);
    }
  }

  // Regression: #13262
  /**
   * The approximate search is not guaranteed to answer every record of the index (with the count taken under the lock this very
   * search answered 1,128 and 1,129 of 1,130 in some runs), so the assertion is the part of the answer the stale count decided: it
   * is not cut at the {@link #RECORDS} the index held when the search read its counts.
   */
  @Test
  void anApproximateSearchIsNotCutAtTheCountReadBeforeItsLocks() {
    final LSMVectorIndex index = indexedVectors("PRODUCT");
    assertThat(index.isPQSearchAvailable()).isTrue();
    final float[] query = gaussianConcurrentCommit();
    commitOnNextSearch(index);

    final List<Pair<RID, Float>> rows = index.findNeighborsFromVectorApproximate(query, RECORDS + WRITES + 100);
    assertThat(distinctRids(rows)).as("more than the %d records the index held when the search read its counts", RECORDS)
        .hasSizeGreaterThan(RECORDS);
  }

  // Regression: #13262
  /** Control: commits that are all in before the search starts were never a problem, and the hook is one-shot. */
  @Test
  void aSearchAfterTheCommitAnswersEveryRecord() {
    final LSMVectorIndex index = indexedVectors("INT8");
    final float[] query = gaussianConcurrentCommit();
    insert(WRITES);

    assertThat(index.findNeighborsFromVector(query, RECORDS + WRITES + 100)).hasSize(RECORDS + WRITES);
  }

  /** Commits {@link #WRITES} rows from another thread when the next search of the index is about to take its locks. */
  private void commitOnNextSearch(final LSMVectorIndex index) {
    index.setBeforeSearchLocksForTest(() -> {
      index.setBeforeSearchLocksForTest(null);
      try {
        CompletableFuture.runAsync(() -> insert(WRITES)).get(60, TimeUnit.SECONDS);
      } catch (final Exception e) {
        throw new IllegalStateException(e);
      }
    });
  }

  private void insert(final int count) {
    database.transaction(() -> {
      for (int i = 0; i < count; i++)
        database.newVertex("Doc").set("v", gaussianConcurrentCommit()).save();
    });
  }

  /** {@link #RECORDS} vectors of a single-bucket type and their index, its graph built, the delta buffer empty. */
  private LSMVectorIndex indexedVectors(final String quantization) {
    database.getSchema().buildVertexType().withName("Doc").withTotalBuckets(1).create().createProperty("v", Type.ARRAY_OF_FLOATS);
    database.transaction(() -> {
      for (int i = 0; i < RECORDS; i++)
        database.newVertex("Doc").set("v", gaussianConcurrentCommit()).save();
    });
    database.command("sql", "CREATE INDEX ON Doc (v) LSM_VECTOR METADATA {dimensions: " + DIMENSIONS + ", similarity: 'COSINE', quantization: '"
        + quantization + "', maxConnections: 16, beamWidth: 100, inactivityRebuildTimeoutMs: 3600000"
        + ("PRODUCT".equals(quantization) ? ", pqClusters: 16" : "") + "}").close();
    final LSMVectorIndex index = (LSMVectorIndex) ((TypeIndex) database.getSchema().getType("Doc").getPolymorphicIndexByProperties("v"))
        .getIndexesOnBuckets()[0];
    index.buildVectorGraphNow();
    return index;
  }

  private static Set<RID> distinctRids(final List<Pair<RID, Float>> rows) {
    final Set<RID> rids = new HashSet<>();
    for (final Pair<RID, Float> row : rows)
      rids.add(row.getFirst());
    return rids;
  }

  private float[] gaussianConcurrentCommit() {
    final float[] vector = new float[DIMENSIONS];
    for (int j = 0; j < DIMENSIONS; j++)
      vector[j] = (float) random.nextGaussian();
    return vector;
  }

  /*
   * Issue #13149: a RID allow-list over a SPARSE vector property (only some records carry the vector) names records that are not in
   * the index at all. The shortfall budget of the walk was capped by the list's size, which no complete answer can meet, so every
   * search ran the issue #3722 completion scan, found nothing new, and logged "graph may need rebuilding" at WARNING about a healthy
   * graph. The budget is now capped by the members the index can answer, and the controls pin that a member the walk genuinely did
   * not reach still gets the scan.
   */
  private static final String WARNING    = "graph may need rebuilding";

  private final AtomicInteger warnings = new AtomicInteger();

  private       Logger        originalLogger;

  private void countTheWarnings() {
    originalLogger = LogManager.instance().getLogger();
    LogManager.instance().setLogger(new WarningCounter(warnings, originalLogger));
  }

  /** Only the tests that count the warnings replace the logger, so only they have one to put back. */
  @AfterEach
  void restoreTheLogger() {
    if (originalLogger != null)
      LogManager.instance().setLogger(originalLogger);
  }

  // Regression: #13149
  /** The reported shape: about 10% of the records carry the vector, and a batch of 300 random records is scored with k = 300. */
  @Test
  void aBatchMostlyWithoutTheVectorIsAnsweredWithoutAScanOrAWarning() {
    countTheWarnings();
    final Random random = new Random(13149);
    createTypeSparseAllowList("NONE", false);
    final Map<RID, float[]> vectors = new HashMap<>();
    final List<RID> all = insertSparse(random, 2000, 10, vectors);
    final LSMVectorIndex index = vectorIndex();
    index.buildVectorGraphNow();

    final long scansBefore = bruteForceScans(index);
    for (int probe = 0; probe < 10; probe++) {
      final List<RID> batch = randomBatch(random, all, 300);
      final float[] query = gaussian(random);
      final List<Pair<RID, Float>> answer = index.findNeighborsFromVector(query, batch.size(), new HashSet<>(batch));

      assertThat(ridsOf(answer)).as("every member of the batch that carries the vector, and only those")
          .containsExactlyInAnyOrderElementsOf(membersWithAVector(batch, vectors));
      assertThat(distancesOf(answer)).as("nearest first").isSorted();
    }
    assertThat(bruteForceScans(index) - scansBefore).as("the answers were complete, so nothing was left for a scan to find").isZero();
    assertThat(warnings.get()).as("and no healthy graph is blamed").isZero();
  }

  // Regression: #13149
  /** The same through {@code vector.neighbors(..., {filter: rids})}, the function the reporter calls. */
  @Test
  void theSqlFunctionAnswersTheBatchWithoutAScanOrAWarning() {
    countTheWarnings();
    final Random random = new Random(7);
    createTypeSparseAllowList("NONE", false);
    final Map<RID, float[]> vectors = new HashMap<>();
    final List<RID> all = insertSparse(random, 2000, 10, vectors);
    final LSMVectorIndex index = vectorIndex();
    index.buildVectorGraphNow();

    final List<RID> batch = randomBatch(random, all, 500);
    final long scansBefore = bruteForceScans(index);
    final List<RID> answered = new ArrayList<>();
    try (final ResultSet rows = database.query("sql", "SELECT expand(vector.neighbors('Doc[v]', ?, ?, {filter: ?}))", gaussian(random),
        batch.size(), batch)) {
      rows.stream().map(Result::getIdentity).forEach(rid -> answered.add(rid.orElseThrow()));
    }

    assertThat(answered).containsExactlyInAnyOrderElementsOf(membersWithAVector(batch, vectors));
    assertThat(bruteForceScans(index) - scansBefore).isZero();
    assertThat(warnings.get()).isZero();
  }

  // Regression: #13149
  /**
   * Inside a transaction that removed members, rewrote others, gave a member without a vector one and inserted new members: the
   * answerable members are the transaction's view of them, so the answer is still complete without a scan.
   */
  @Test
  void aTransactionsOwnWritesToTheBatchAreCountedAsItSeesThem() {
    countTheWarnings();
    final Random random = new Random(42);
    createTypeSparseAllowList("NONE", false);
    final Map<RID, float[]> vectors = new HashMap<>();
    final List<RID> all = insertSparse(random, 2000, 10, vectors);
    final LSMVectorIndex index = vectorIndex();
    index.buildVectorGraphNow();

    final List<RID> batch = randomBatch(random, all, 300);
    final List<RID> withVector = membersWithAVector(batch, vectors);
    final List<RID> withoutVector = new ArrayList<>(batch);
    withoutVector.removeAll(withVector);
    assertThat(withVector).hasSizeGreaterThan(6);

    database.begin();
    try {
      // superseded: two removed, two rewritten
      for (int i = 0; i < 2; i++) {
        database.lookupByRID(withVector.get(i), false).asDocument().delete();
        vectors.remove(withVector.get(i));
      }
      for (int i = 2; i < 4; i++) {
        final float[] rewritten = gaussian(random);
        final MutableDocument doc = database.lookupByRID(withVector.get(i), false).asDocument().modify();
        doc.set("v", rewritten).save();
        vectors.put(withVector.get(i), rewritten);
      }
      // pending: a member that had no vector gets one, and new records join the batch
      final float[] added = gaussian(random);
      database.lookupByRID(withoutVector.getFirst(), false).asDocument().modify().set("v", added).save();
      vectors.put(withoutVector.getFirst(), added);
      for (int i = 0; i < 5; i++) {
        final float[] vector = gaussian(random);
        final RID rid = database.newDocument("Doc").set("v", vector).save().getIdentity();
        vectors.put(rid, vector);
        batch.add(rid);
      }
      batch.removeAll(withVector.subList(0, 2));
      batch.add(withVector.get(0)); // a deleted member stays in the list and must not be answered

      final long scansBefore = bruteForceScans(index);
      final List<Pair<RID, Float>> answer = index.findNeighborsFromVector(gaussian(random), batch.size(), new HashSet<>(batch));

      assertThat(ridsOf(answer)).containsExactlyInAnyOrderElementsOf(membersWithAVector(batch, vectors));
      assertThat(bruteForceScans(index) - scansBefore).isZero();
      assertThat(warnings.get()).isZero();
    } finally {
      database.rollback();
    }
  }

  // Regression: #13149, #15652
  /**
   * Control: a BINARY index with a hierarchical graph leaves some of its nodes out of the walk (issue #13128). A batch that
   * names every record, half of them without a vector, still has those unreached members to answer, so the scan must run and
   * complete the answer: the cap counts members with a vector, it does not hide them.
   */
  @Test
  void aMemberWithAVectorTheWalkDidNotReachStillGetsTheScan() {
    countTheWarnings();
    final Random random = new Random(1);
    createTypeWithMembersTheWalkDoesNotReach();
    final Map<RID, float[]> vectors = new HashMap<>();
    final List<RID> all = insertSparse(random, 2200, 50, vectors);
    final LSMVectorIndex index = vectorIndex();
    index.buildVectorGraphNow();

    final long scansBefore = bruteForceScans(index);
    final List<Pair<RID, Float>> answer = index.findNeighborsFromVector(gaussian(random), all.size(), 2000, new HashSet<>(all));

    assertThat(ridsOf(answer)).as("every record that carries the vector").containsExactlyInAnyOrderElementsOf(vectors.keySet());
    assertThat(bruteForceScans(index) - scansBefore).as("completed by the scan, the walk alone leaves some out").isPositive();
  }

  // Regression: #13149
  /** The same control inside a transaction whose pending rows are in the batch: they must not hide the unreached members either. */
  @Test
  void pendingRowsOfTheBatchDoNotHideAMemberTheWalkDidNotReach() {
    countTheWarnings();
    final Random random = new Random(2);
    createTypeWithMembersTheWalkDoesNotReach();
    final Map<RID, float[]> vectors = new HashMap<>();
    final List<RID> all = insertSparse(random, 2200, 50, vectors);
    final LSMVectorIndex index = vectorIndex();
    index.buildVectorGraphNow();

    database.begin();
    try {
      for (int i = 0; i < 20; i++) {
        final float[] vector = gaussian(random);
        final RID rid = database.newDocument("Doc").set("v", vector).save().getIdentity();
        vectors.put(rid, vector);
        all.add(rid);
      }
      final long scansBefore = bruteForceScans(index);
      final List<Pair<RID, Float>> answer = index.findNeighborsFromVector(gaussian(random), all.size(), 2000, new HashSet<>(all));
      assertThat(ridsOf(answer)).containsExactlyInAnyOrderElementsOf(vectors.keySet());
      assertThat(bruteForceScans(index) - scansBefore).as("completed by the scan, the walk alone leaves some out").isPositive();
    } finally {
      database.rollback();
    }
  }

  private void createTypeSparseAllowList(final String quantization, final boolean hierarchy) {
    createTypeSparseAllowList(quantization, hierarchy, 16);
  }

  private void createTypeSparseAllowList(final String quantization, final boolean hierarchy, final int maxConnections) {
    database.getSchema().buildDocumentType().withName("Doc").withTotalBuckets(1).create().createProperty("v", Type.ARRAY_OF_FLOATS);
    database.command("sql",
        "CREATE INDEX ON Doc (v) LSM_VECTOR METADATA {dimensions: " + DIMENSIONS + ", similarity: 'COSINE', quantization: '"
            + quantization + "', addHierarchy: " + hierarchy + ", maxConnections: " + maxConnections
            + ", beamWidth: 100, inactivityRebuildTimeoutMs: 3600000}").close();
  }

  /**
   * The index of the two controls: one whose graph walk leaves members out on every run (issue #15652). A BINARY hierarchical
   * graph usually does, but not always: the graph is built by several threads at once, so which nodes the walk reaches changed
   * from run to run, and a rare build (one run in 26 in the report) let the walk reach every member. The scan then never ran,
   * and the control failed on a complete answer. Built by one thread, the graph is the same on every run, and with 8
   * connections per node instead of 16 its walk leaves hundreds of the 1,100 members out rather than a handful, so the premise
   * holds by a wide margin on every platform, whatever the float arithmetic does to the graph.
   */
  private void createTypeWithMembersTheWalkDoesNotReach() {
    database.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_GRAPH_BUILD_PARALLELISM, 1);
    createTypeSparseAllowList("BINARY", true, 8);
  }

  /** {@code n} records, {@code percentWithVector}% of which carry the vector: the sparse property of the report. */
  private List<RID> insertSparse(final Random random, final int n, final int percentWithVector, final Map<RID, float[]> vectors) {
    final List<RID> rids = new ArrayList<>(n);
    database.transaction(() -> {
      for (int i = 0; i < n; i++) {
        final MutableDocument doc = database.newDocument("Doc");
        float[] vector = null;
        if (random.nextInt(100) < percentWithVector) {
          vector = gaussian(random);
          doc.set("v", vector);
        }
        final RID rid = doc.save().getIdentity();
        rids.add(rid);
        if (vector != null)
          vectors.put(rid, vector);
      }
    });
    return rids;
  }

  private static List<RID> randomBatch(final Random random, final List<RID> all, final int size) {
    final List<RID> shuffled = new ArrayList<>(all);
    Collections.shuffle(shuffled, random);
    return new ArrayList<>(shuffled.subList(0, size));
  }

  private static List<RID> membersWithAVector(final List<RID> batch, final Map<RID, float[]> vectors) {
    final Set<RID> distinct = new HashSet<>();
    for (final RID rid : batch)
      if (vectors.containsKey(rid))
        distinct.add(rid);
    return new ArrayList<>(distinct);
  }

  private static List<RID> ridsOf(final List<Pair<RID, Float>> answer) {
    final List<RID> rids = new ArrayList<>(answer.size());
    for (final Pair<RID, Float> row : answer)
      rids.add(row.getFirst().getIdentity());
    return rids;
  }

  private static List<Float> distancesOf(final List<Pair<RID, Float>> answer) {
    final List<Float> distances = new ArrayList<>(answer.size());
    for (final Pair<RID, Float> row : answer)
      distances.add(row.getSecond());
    return distances;
  }

  /** Counts the shortfall WARNING, and passes every message on. */
  private static final class WarningCounter implements Logger {
    private final AtomicInteger count;
    private final Logger        delegate;

    WarningCounter(final AtomicInteger count, final Logger delegate) {
      this.count = count;
      this.delegate = delegate;
    }

    private void count(final Level level, final String message) {
      if (message != null && level.intValue() >= Level.WARNING.intValue() && message.contains(WARNING))
        count.incrementAndGet();
    }

    @Override
    public void log(final Object requester, final Level level, final String message, final Throwable exception, final String context,
        final Object arg1, final Object arg2, final Object arg3, final Object arg4, final Object arg5, final Object arg6, final Object arg7,
        final Object arg8, final Object arg9, final Object arg10, final Object arg11, final Object arg12, final Object arg13,
        final Object arg14, final Object arg15, final Object arg16, final Object arg17) {
      count(level, message);
      delegate.log(requester, level, message, exception, context, arg1, arg2, arg3, arg4, arg5, arg6, arg7, arg8, arg9, arg10, arg11,
          arg12, arg13, arg14, arg15, arg16, arg17);
    }

    @Override
    public void log(final Object requester, final Level level, final String message, final Throwable exception, final String context,
        final Object... args) {
      count(level, message);
      delegate.log(requester, level, message, exception, context, args);
    }

    @Override
    public boolean isLoggable(final Object requester, final Level level) {
      return true;
    }

    @Override
    public void flush() {
      delegate.flush();
    }
  }
}
