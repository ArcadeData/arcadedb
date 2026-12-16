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
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.Document;
import com.arcadedb.database.RID;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.log.LogManager;
import com.arcadedb.log.Logger;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.Type;
import com.arcadedb.schema.VertexType;
import com.arcadedb.utility.Pair;

import io.github.jbellis.jvector.graph.RandomAccessVectorValues;
import io.github.jbellis.jvector.vector.types.VectorFloat;

import java.util.Collections;
import java.util.Map;
import java.util.Random;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.logging.Level;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Regression test for issue #4581: the brute-force fallback in {@link LSMVectorIndex} must pair each
 * candidate RID with the score computed from that RID's own vector. Previously the scan re-read the
 * volatile {@code ordinalToVectorId} field while the {@code vectors} snapshot was captured from a
 * (potentially different) earlier reference, so an ordinal could be mapped through one array but
 * scored through another, returning RIDs paired with the wrong vector's score.
 *
 * The fix threads a single ordinal->vectorId snapshot through {@code findNeighborsFromVector} so the
 * vectors snapshot and the brute-force scan always use the same mapping. These tests force the
 * brute-force fallback path (a stale graph after a large delete) and assert the RID/score pairing is
 * correct.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class LSMVectorIndexBruteForceScanTest extends TestHelper {

  private static final int DIMENSIONS = 16;

  @Test
  void bruteForceFallbackPairsRidWithItsOwnScore() throws Exception {
    // Keep the graph stale after deletes: disable mutation-triggered and inactivity rebuilds so the
    // HNSW graph still references the deleted ordinals and graph search yields too few live results,
    // forcing the brute-force fallback over the surviving vectors.
    database.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_MUTATIONS_BEFORE_REBUILD, 100_000);
    database.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_INACTIVITY_REBUILD_TIMEOUT_MS, -1);

    // The graph must be "large" (>= 1000 nodes) so that the stale-graph delete does NOT trigger a
    // synchronous rebuild at search time (small graphs always rebuild synchronously, which would
    // compact the deleted ordinals away and hide the fallback). With a large graph and a delete
    // count below the (very high) rebuild threshold, no rebuild runs and the search keeps the stale
    // full graph - exactly the degraded-graph scenario the brute-force fallback exists for.
    final int total = 1200;
    final int kept = 50; // indices [total-kept, total) survive the delete

    database.transaction(() -> {
      final VertexType type = database.getSchema().createVertexType("BFVec");
      type.createProperty("name", Type.STRING);
      type.createProperty("vector", Type.ARRAY_OF_FLOATS);

      // EUCLIDEAN: the stale graph still references deleted ordinals whose vectors are scored during
      // graph traversal; COSINE would reject those near-zero "deleted sentinel" vectors as undefined,
      // which is an unrelated guard. EUCLIDEAN keeps the focus on the brute-force RID/score pairing.
      database.getSchema().buildTypeIndex("BFVec", new String[] { "vector" })
          .withLSMVectorType()
          .withDimensions(DIMENSIONS)
          .withSimilarity("EUCLIDEAN")
          .withMaxConnections(16)
          .withBeamWidth(100)
          .create();
    });

    final RID[] ridByIndex = new RID[total];
    final float[][] vectorByIndex = new float[total][];
    database.transaction(() -> {
      for (int i = 0; i < total; i++) {
        final float[] vec = createDeterministicVector(i, DIMENSIONS);
        final MutableVertex v = database.newVertex("BFVec").set("name", "v" + i).set("vector", vec);
        v.save();
        ridByIndex[i] = v.getIdentity();
        vectorByIndex[i] = vec;
      }
    });

    // Build the graph over all vectors.
    final TypeIndex typeIndex = (TypeIndex) database.getSchema().getIndexByName("BFVec[vector]");
    final LSMVectorIndex index = (LSMVectorIndex) typeIndex.getIndexesOnBuckets()[0];
    index.buildVectorGraphNow();

    // Delete the first (total - kept) vertices WITHOUT rebuilding the graph.
    database.transaction(() -> {
      for (int i = 0; i < total - kept; i++)
        database.command("sql", "DELETE FROM BFVec WHERE name = ?", "v" + i);
    });

    final Set<RID> keptRids = new HashSet<>();
    for (int i = total - kept; i < total; i++)
      keptRids.add(ridByIndex[i]);

    // Capture WARNING logs to see whether the brute-force fallback fires. Since #5873 it must NOT: the graph
    // search answers this fixture in full on its own, and the assertion at the bottom pins that.
    final List<String> captured = new CopyOnWriteArrayList<>();
    // #5773: getLogger(), not reflection on the private field - the accessor exists for exactly this
    // save-and-restore, and a field rename would break the reflective form with no compile error. NOTE that
    // LogManager is a SINGLETON, so this swap is PROCESS-WIDE until the finally below restores it: safe only
    // because surefire runs test classes sequentially within a fork. Under class-level parallelism a concurrent
    // test's WARNING output would land in the list below. There is no per-invocation seam to capture through.
    final Logger originalLogger = LogManager.instance().getLogger();
    LogManager.instance().setLogger(new CapturingLogger(captured, originalLogger));
    try {
      // Query each surviving vertex with its own exact vector: the correct nearest neighbor is that
      // vertex itself with distance ~0. If a RID were paired with another vector's score, the exact
      // match would neither rank first nor have a near-zero distance.
      for (int probe = total - kept; probe < total; probe++) {
        final RID expected = ridByIndex[probe];
        // Request k = total. The stale graph still exposes all `total` ordinals, but only the `kept` survivors
        // are admissible, so the search walks a graph mostly made of tombstones to find them - which is the
        // degraded shape this test is about, whether or not anything falls back afterwards.
        final List<Result> results = executeVectorSearch(vectorByIndex[probe], total);

        assertThat(results)
            .as("Brute-force fallback must return the surviving vectors for probe v%d", probe)
            .isNotEmpty();

        // No deleted vertex may appear, and every returned RID must be one of the survivors.
        for (final Result r : results) {
          final RID rid = r.<Document>getProperty("record").getIdentity();
          assertThat(keptRids)
              .as("Returned RID %s must be a surviving (non-deleted) vertex", rid)
              .contains(rid);
        }

        final Result top = results.getFirst();
        final RID topRid = top.<Document>getProperty("record").getIdentity();
        final float topDistance = ((Number) top.getProperty("distance")).floatValue();

        assertThat(topRid)
            .as("Self-query for v%d must rank that exact vertex first (RID<->score pairing)", probe)
            .isEqualTo(expected);
        assertThat(topDistance)
            .as("Self-query distance for v%d must be ~0 (score computed from the same vector)", probe)
            .isLessThan(1e-3f);
      }

      // Issue #5873. This assertion used to read the other way round, and it passed for the wrong reason: the
      // adaptive branch replaced its short first pass with `searcher.resume(...)`, which on a dry candidate queue
      // returns nothing, so the answer above arrived empty at the fallback and the scan rebuilt it from all 1200
      // ordinals - 50 times over, once per probe. The graph search had already found all 50 survivors. Now that
      // the first pass is kept, `expectedResults` is the live count, the answer already meets it, and no scan
      // runs. Everything asserted above still holds, which is the point: the scan was never adding anything.
      assertThat(captured)
          .as("the graph search found every survivor, so nothing may walk 1200 ordinals to find them again")
          .noneMatch(m -> m != null && m.contains("falling back to brute-force scan"));
    } finally {
      LogManager.instance().setLogger(originalLogger);
    }
  }

  /**
   * The end-to-end route into {@code bruteForceScan} that survives #5873, so the "a real query reaches the scan
   * and the scan pairs each RID with its own score" claim keeps a test.
   * <p>
   * An allow-list narrower than {@code k} is the case: the graph can only ever answer with the allowed rows, which
   * is fewer than the {@code k} the caller asked for. Before issue #6502 that shortfall was only discovered after
   * a full graph walk, which is what drove this fixture's size (a large, stale-free graph the walk had to pay for
   * on every query). Since #6502 an allow-list this narrow is resolved by the pre-filter plan up front - same
   * {@code bruteForceScan} call, reached without ever asking the graph - so the graph walk and its shortfall
   * WARNING are now the thing this fixture proves does NOT run, while the RID/score pairing claim is proven the
   * same way it always was.
   */
  @Test
  void aNarrowAllowListStillReachesTheFallbackEndToEnd() {
    database.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_MUTATIONS_BEFORE_REBUILD, 100_000);
    database.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_INACTIVITY_REBUILD_TIMEOUT_MS, -1);

    final int total = 1200;
    final int allowed = 3;

    final RID[] ridByIndex = new RID[total];
    final float[][] vectorByIndex = new float[total][];
    database.transaction(() -> {
      final VertexType type = database.getSchema().createVertexType("BFVec");
      type.createProperty("name", Type.STRING);
      type.createProperty("vector", Type.ARRAY_OF_FLOATS);
      database.getSchema().buildTypeIndex("BFVec", new String[] { "vector" }).withLSMVectorType()
          .withDimensions(DIMENSIONS).withSimilarity("EUCLIDEAN").withMaxConnections(16).withBeamWidth(100).create();
    });
    database.transaction(() -> {
      for (int i = 0; i < total; i++) {
        final float[] vec = createDeterministicVector(i, DIMENSIONS);
        final MutableVertex v = database.newVertex("BFVec").set("name", "v" + i).set("vector", vec);
        v.save();
        ridByIndex[i] = v.getIdentity();
        vectorByIndex[i] = vec;
      }
    });

    final TypeIndex typeIndex = (TypeIndex) database.getSchema().getIndexByName("BFVec[vector]");
    final LSMVectorIndex index = (LSMVectorIndex) typeIndex.getIndexesOnBuckets()[0];
    index.buildVectorGraphNow();

    // Three RIDs scattered across the index, none of them adjacent to the others in the graph.
    final Set<RID> whitelist = new HashSet<>();
    for (int i = 0; i < allowed; i++)
      whitelist.add(ridByIndex[i * (total / allowed)]);

    final List<String> captured = new CopyOnWriteArrayList<>();
    final Logger originalLogger = LogManager.instance().getLogger();
    LogManager.instance().setLogger(new CapturingLogger(captured, originalLogger));
    try {
      final long preFilterBefore = index.getStats().getOrDefault("preFilterSearches", 0L);

      // Probe with one whitelisted vertex's own vector: it has to rank first at ~0 distance, which is exactly the
      // RID-to-score pairing issue #4581 was about, now observed through a real query rather than by reflection.
      final int probe = total / allowed;
      final List<Pair<RID, Float>> results = index.findNeighborsFromVector(vectorByIndex[probe], 10, whitelist);

      assertThat(index.getStats().get("preFilterSearches"))
          .as("3 of 1200 is well under the default pre-filter threshold, so the plan must answer this directly")
          .isEqualTo(preFilterBefore + 1);
      assertThat(captured)
          .as("the pre-filter plan answers before the graph is ever walked, so its shortfall WARNING must not fire")
          .noneMatch(m -> m != null && m.contains("falling back to brute-force scan"));
      assertThat(results).as("and it answers with the whitelisted rows, and only those").hasSize(allowed);
      for (final Pair<RID, Float> r : results)
        assertThat(whitelist).as("a row outside the allow-list must not survive the scan").contains(
            r.getFirst().getIdentity());
      assertThat(results.getFirst().getFirst().getIdentity())
          .as("a self-query must rank its own vertex first, or a RID was paired with another vector's score")
          .isEqualTo(ridByIndex[probe]);
      assertThat(results.getFirst().getSecond())
          .as("at ~0 distance, for the same reason").isLessThan(1e-3f);
    } finally {
      LogManager.instance().setLogger(originalLogger);
    }
  }

  /**
   * Deterministic reproduction of issue #4581. The {@code vectors} snapshot used for scoring is built
   * from one ordinal->vectorId array; we then reassign the volatile {@code ordinalToVectorId} field to
   * a different permutation (simulating a concurrent graph rebuild) before running the brute-force scan.
   * <p>
   * The scan must pair each ordinal's RID and score through the SAME array that {@code vectors} was built
   * from. If it instead re-read the live field, each ordinal would map to the wrong vectorId/RID while the
   * score still came from {@code vectors}, so the perfect self-match score would be attached to the wrong
   * RID. This test fails with the pre-fix code (live-field read) and passes once a single snapshot is
   * threaded through {@code bruteForceScan}.
   */
  @Test
  void bruteForceScanUsesTheSnapshotMatchingTheVectorsValues() throws Exception {
    database.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_MUTATIONS_BEFORE_REBUILD, 100_000);
    database.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_INACTIVITY_REBUILD_TIMEOUT_MS, -1);

    final int total = 30;

    database.transaction(() -> {
      final VertexType type = database.getSchema().createVertexType("BFInj");
      type.createProperty("name", Type.STRING);
      type.createProperty("vector", Type.ARRAY_OF_FLOATS);

      database.getSchema().buildTypeIndex("BFInj", new String[] { "vector" })
          .withLSMVectorType()
          .withDimensions(DIMENSIONS)
          .withSimilarity("EUCLIDEAN")
          .withMaxConnections(16)
          .withBeamWidth(100)
          .create();
    });

    database.transaction(() -> {
      for (int i = 0; i < total; i++)
        database.newVertex("BFInj").set("name", "v" + i).set("vector", createDeterministicVector(i, DIMENSIONS)).save();
    });

    final TypeIndex typeIndex = (TypeIndex) database.getSchema().getIndexByName("BFInj[vector]");
    final LSMVectorIndex index = (LSMVectorIndex) typeIndex.getIndexesOnBuckets()[0];
    index.buildVectorGraphNow();

    // Capture the ordinal->vectorId snapshot the engine is currently using.
    final int[] ordinalA = ((int[]) readField(index, "ordinalToVectorId")).clone();
    assertThat(ordinalA.length).isGreaterThanOrEqualTo(2);
    final VectorLocationIndex vectorIndex = readField(index, "residentLocations");

    // Build the vectors view from snapshot A (exactly as findNeighborsFromVector does).
    final RandomAccessVectorValues vectorsFromA = ArcadePageVectorValues.forSearch((DatabaseInternal) database,
        DIMENSIONS, "vector", vectorIndex, ordinalA, index);

    // Probe ordinal whose mapping differs between A and its reverse, so the bug (if present) is visible.
    final int probeOrdinal = 0;
    final VectorFloat<?> query = vectorsFromA.getVector(probeOrdinal);
    final VectorLocationIndex.VectorLocation expectedLoc = vectorIndex.getLocation(ordinalA[probeOrdinal]);
    final RID expectedRid = expectedLoc.rid;

    // Simulate a concurrent rebuild reassigning the field to a different permutation AFTER vectorsFromA
    // was built. The reverse permutation guarantees ordinalA[0] != ordinalB[0].
    final int[] ordinalB = new int[ordinalA.length];
    for (int i = 0; i < ordinalA.length; i++)
      ordinalB[i] = ordinalA[ordinalA.length - 1 - i];
    assertThat(ordinalB[probeOrdinal]).isNotEqualTo(ordinalA[probeOrdinal]);
    writeField(index, "ordinalToVectorId", ordinalB);

    try {
      final List<Pair<RID, Float>> results = new ArrayList<>();
      final Method bruteForceScan = LSMVectorIndex.class.getDeclaredMethod("bruteForceScan",
          VectorFloat.class, int.class, Set.class, List.class, RandomAccessVectorValues.class, int[].class);
      bruteForceScan.setAccessible(true);
      // Pass snapshot A together with vectorsFromA - they must stay consistent regardless of the live field.
      bruteForceScan.invoke(index, query, 5, null, results, vectorsFromA, ordinalA);

      assertThat(results).isNotEmpty();
      final Pair<RID, Float> top = results.getFirst();
      assertThat(top.getSecond())
          .as("Self-match must score ~0 distance")
          .isLessThan(1e-3f);
      assertThat(top.getFirst().getBucketId())
          .as("The ~0 self-match score must be paired with the RID from the SAME snapshot (issue #4581)")
          .isEqualTo(expectedRid.getBucketId());
      assertThat(top.getFirst().getPosition())
          .as("The ~0 self-match score must be paired with the RID from the SAME snapshot (issue #4581)")
          .isEqualTo(expectedRid.getPosition());
    } finally {
      // Restore the real mapping so index teardown is consistent.
      writeField(index, "ordinalToVectorId", ordinalA);
    }
  }

  private List<Result> executeVectorSearch(final float[] queryVector, final int k) {
    final StringBuilder vectorStr = new StringBuilder("[");
    for (int i = 0; i < queryVector.length; i++) {
      if (i > 0)
        vectorStr.append(",");
      vectorStr.append(queryVector[i]);
    }
    vectorStr.append("]");

    final String sql = String.format(
        "SELECT distance, record FROM (SELECT expand(vectorNeighbors('BFVec[vector]', %s, %d)))",
        vectorStr, k);

    final List<Result> results = new ArrayList<>();
    try (final ResultSet rs = database.query("sql", sql)) {
      while (rs.hasNext())
        results.add(rs.next());
    }
    return results;
  }

  /**
   * Creates a deterministic, unique, non-zero vector (required for COSINE similarity).
   */
  private static float[] createDeterministicVector(final int index, final int dimensions) {
    final float[] vector = new float[dimensions];
    for (int j = 0; j < dimensions; j++)
      vector[j] = (float) Math.sin(index * 0.1 + j * 0.3) * 0.5f + 0.5f;
    return vector;
  }

  @SuppressWarnings("unchecked")
  private static <T> T readField(final Object target, final String name) throws Exception {
    final Field f = target.getClass().getDeclaredField(name);
    f.setAccessible(true);
    return (T) f.get(target);
  }

  private static void writeField(final Object target, final String name, final Object value) throws Exception {
    final Field f = target.getClass().getDeclaredField(name);
    f.setAccessible(true);
    f.set(target, value);
  }

  /**
   * Captures messages at WARNING and above while still forwarding them to the production logger.
   */
  private static final class CapturingLogger implements Logger {
    private final List<String> captured;
    private final Logger       delegate;

    CapturingLogger(final List<String> captured, final Logger delegate) {
      this.captured = captured;
      this.delegate = delegate;
    }

    private void capture(final Level level, final String message, final Object... args) {
      if (message == null || level.intValue() < Level.WARNING.intValue())
        return;
      String formatted = message;
      if (args != null && args.length > 0) {
        try {
          formatted = message.formatted(args);
        } catch (final Exception ignored) {
          // Fall back to the raw template; good enough for substring matching.
        }
      }
      captured.add(formatted);
    }

    @Override
    public void log(final Object requester, final Level level, final String message, final Throwable exception,
        final String context, final Object arg1, final Object arg2, final Object arg3, final Object arg4, final Object arg5,
        final Object arg6, final Object arg7, final Object arg8, final Object arg9, final Object arg10, final Object arg11,
        final Object arg12, final Object arg13, final Object arg14, final Object arg15, final Object arg16, final Object arg17) {
      capture(level, message, arg1, arg2, arg3, arg4, arg5, arg6, arg7, arg8, arg9, arg10, arg11, arg12, arg13, arg14, arg15,
          arg16, arg17);
      delegate.log(requester, level, message, exception, context, arg1, arg2, arg3, arg4, arg5, arg6, arg7, arg8, arg9, arg10,
          arg11, arg12, arg13, arg14, arg15, arg16, arg17);
    }

    @Override
    public void log(final Object requester, final Level level, final String message, final Throwable exception,
        final String context, final Object... args) {
      capture(level, message, args);
      delegate.log(requester, level, message, exception, context, args);
    }

    @Override
    public void flush() {
      delegate.flush();
    }
  }

  /*
   * On a small index the default-beam graph walk left exact copies of the query vector (distance 0)
   * out of the top-k while farther vectors filled the rows. A small index is answered by an exact scan.
   */

  private static final int EXACT_COPIES_DIMENSIONS = 32;

  // Regression: #14272
  @Test
  void euclideanReturnsEveryExactCopy() {
    assertEveryCopyReturned("EUCLIDEAN", 3000, 80, 1);
  }

  // Regression: #14272
  @Test
  void cosineReturnsEveryExactCopy() {
    assertEveryCopyReturned("COSINE", 3000, 80, 2);
  }

  // Regression: #14272
  @Test
  void dotProductReturnsEveryExactCopy() {
    assertEveryCopyReturned("DOT_PRODUCT", 2000, 80, 3);
  }

  private void assertEveryCopyReturned(final String similarity, final int n, final int copies, final long seed) {
    database.command("sql", "create vertex type D" + similarity);
    database.command("sql", "create property D" + similarity + ".v ARRAY_OF_FLOATS");
    database.command("sql", "create property D" + similarity + ".k INTEGER");
    database.command("sql",
        "create index on D" + similarity + " (v) LSM_VECTOR METADATA {dimensions:" + EXACT_COPIES_DIMENSIONS + ", similarity:'" + similarity + "'}");

    final Random random = new Random(seed);
    final float[] copy = new float[EXACT_COPIES_DIMENSIONS];
    for (int j = 0; j < EXACT_COPIES_DIMENSIONS; j++)
      copy[j] = (float) random.nextGaussian();
    final List<Integer> positions = new ArrayList<>();
    for (int i = 0; i < n; i++)
      positions.add(i);
    Collections.shuffle(positions, random);
    final Set<Integer> duplicated = new HashSet<>(positions.subList(0, copies));

    database.begin();
    for (int i = 0; i < n; i++) {
      final float[] v = new float[EXACT_COPIES_DIMENSIONS];
      if (duplicated.contains(i))
        System.arraycopy(copy, 0, v, 0, EXACT_COPIES_DIMENSIONS);
      else
        for (int j = 0; j < EXACT_COPIES_DIMENSIONS; j++)
          v[j] = (float) random.nextGaussian();
      database.newVertex("D" + similarity).set("k", i).set("v", v).save();
    }
    database.commit();

    for (final int k : new int[] { copies, copies + 5, 100 }) {
      final Set<Integer> got = new HashSet<>();
      try (final ResultSet rs = database.query("sql",
          "select k from (select expand(vector.neighbors('D" + similarity + "[v]', :q, " + k + ")))", Map.of("q", copy))) {
        while (rs.hasNext())
          got.add(rs.next().<Number>getProperty("k").intValue());
      }
      final Set<Integer> missing = new HashSet<>(duplicated);
      missing.removeAll(got);
      assertThat(missing).as(similarity + " k=" + k + ": exact copies missing").isEmpty();
      assertThat(got).hasSize(Math.min(k, n));
    }
  }
}
