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

import com.arcadedb.TestHelper;
import com.arcadedb.database.RID;
import com.arcadedb.index.IndexInternal;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.utility.Pair;
import com.arcadedb.utility.VectorApiSupport;
import io.github.jbellis.jvector.graph.ListRandomAccessVectorValues;
import io.github.jbellis.jvector.graph.RandomAccessVectorValues;
import io.github.jbellis.jvector.graph.similarity.BuildScoreProvider;
import io.github.jbellis.jvector.graph.similarity.ScoreFunction;
import io.github.jbellis.jvector.quantization.PQVectors;
import io.github.jbellis.jvector.quantization.ProductQuantization;
import io.github.jbellis.jvector.vector.VectorSimilarityFunction;
import io.github.jbellis.jvector.vector.VectorUtilSupport;
import io.github.jbellis.jvector.vector.types.ByteSequence;
import io.github.jbellis.jvector.vector.types.VectorFloat;
import io.github.jbellis.jvector.vector.types.VectorTypeSupport;
import org.junit.jupiter.api.Test;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.ForkJoinPool;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.within;

/**
 * Regression tests for issue #4334.
 *
 * JVector's EUCLIDEAN compare() returns similarity = 1/(1+L2²), not a distance.
 * K-NN must return closest matches first (ascending L2²).
 * Before the fix the sort used raw similarity, placing farthest candidates first.
 */
class LSMVectorIndexEuclideanOrderingTest extends TestHelper {
  private static final VectorTypeSupport VTS = VectorApiSupport.jvectorProvider().getVectorTypeSupport();

  @Test
  void euclideanKnnReturnClosestFirst() {
    database.transaction(() -> {
      database.command("sql", "CREATE VERTEX TYPE EuclidVec IF NOT EXISTS");
      database.command("sql", "CREATE PROPERTY EuclidVec.name IF NOT EXISTS STRING");
      database.command("sql", "CREATE PROPERTY EuclidVec.embedding IF NOT EXISTS ARRAY_OF_FLOATS");
      database.command("sql", """
          CREATE INDEX IF NOT EXISTS ON EuclidVec (embedding) LSM_VECTOR
          METADATA {
            "dimensions": 2,
            "similarity": "EUCLIDEAN",
            "maxConnections": 16,
            "beamWidth": 100
          }""");
    });

    // near: L2²=0.02, far: L2²=200 from query [0,0]
    final RID[] nearRid = new RID[1];
    database.transaction(() -> {
      nearRid[0] = database.newVertex("EuclidVec")
          .set("name", "near")
          .set("embedding", new float[] { 0.1f, 0.1f })
          .save()
          .getIdentity();
      database.newVertex("EuclidVec")
          .set("name", "far")
          .set("embedding", new float[] { 10.0f, 10.0f })
          .save();
    });

    final TypeIndex typeIndex = (TypeIndex) database.getSchema().getIndexByName("EuclidVec[embedding]");
    final LSMVectorIndex index = (LSMVectorIndex) typeIndex.getIndexesOnBuckets()[0];

    final List<Pair<RID, Float>> results = index.findNeighborsFromVector(new float[] { 0.0f, 0.0f }, 1);

    assertThat(results).hasSize(1);
    assertThat(results.get(0).getFirst()).as("k=1 must return the closest vector").isEqualTo(nearRid[0]);
  }

  @Test
  void euclideanKnnOrdering() {
    database.transaction(() -> {
      database.command("sql", "CREATE VERTEX TYPE EuclidOrder IF NOT EXISTS");
      database.command("sql", "CREATE PROPERTY EuclidOrder.name IF NOT EXISTS STRING");
      database.command("sql", "CREATE PROPERTY EuclidOrder.embedding IF NOT EXISTS ARRAY_OF_FLOATS");
      database.command("sql", """
          CREATE INDEX IF NOT EXISTS ON EuclidOrder (embedding) LSM_VECTOR
          METADATA {
            "dimensions": 2,
            "similarity": "EUCLIDEAN",
            "maxConnections": 16,
            "beamWidth": 100
          }""");
    });

    // Three vectors at known L2² from query [0,0]:
    //   near: [0.1, 0.1] → L2²=0.02
    //   mid:  [3.0, 4.0] → L2²=25.0
    //   far:  [10.0,10.0] → L2²=200.0
    final RID[] rids = new RID[3];
    database.transaction(() -> {
      rids[0] = database.newVertex("EuclidOrder")
          .set("name", "near")
          .set("embedding", new float[] { 0.1f, 0.1f })
          .save().getIdentity();
      rids[1] = database.newVertex("EuclidOrder")
          .set("name", "mid")
          .set("embedding", new float[] { 3.0f, 4.0f })
          .save().getIdentity();
      rids[2] = database.newVertex("EuclidOrder")
          .set("name", "far")
          .set("embedding", new float[] { 10.0f, 10.0f })
          .save().getIdentity();
    });

    final TypeIndex typeIndex = (TypeIndex) database.getSchema().getIndexByName("EuclidOrder[embedding]");
    final LSMVectorIndex index = (LSMVectorIndex) typeIndex.getIndexesOnBuckets()[0];

    final List<Pair<RID, Float>> results = index.findNeighborsFromVector(new float[] { 0.0f, 0.0f }, 3);

    assertThat(results).hasSize(3);
    assertThat(results.get(0).getFirst()).as("first result must be the nearest vector").isEqualTo(rids[0]);
    assertThat(results.get(2).getFirst()).as("last result must be the farthest vector").isEqualTo(rids[2]);
    assertThat(results.get(0).getSecond())
        .as("distances must be non-decreasing")
        .isLessThanOrEqualTo(results.get(1).getSecond());
    assertThat(results.get(1).getSecond())
        .as("distances must be non-decreasing")
        .isLessThanOrEqualTo(results.get(2).getSecond());
  }

  @Test
  void scoreToDistanceHelperRoundsTripEuclidean() {
    // Verify the helper formula directly: the engine scores EUCLIDEAN as the reciprocal squared distance
    // (issue #14155), so distance = 1/similarity = L2²
    final float l2Squared = 4.0f;
    final float similarity = 1.0f / l2Squared;
    final float distance = LSMVectorIndex.scoreToDistance(VectorSimilarityFunction.EUCLIDEAN, similarity);
    assertThat(distance).isEqualTo(l2Squared);

    // Identical vectors score +Infinity and come back at distance 0
    assertThat(LSMVectorIndex.scoreToDistance(VectorSimilarityFunction.EUCLIDEAN, Float.POSITIVE_INFINITY))
        .isEqualTo(0.0f);

    // Defensive branch: zero similarity (a squared distance that overflowed the float) must produce a max-distance sentinel
    assertThat(LSMVectorIndex.scoreToDistance(VectorSimilarityFunction.EUCLIDEAN, 0.0f))
        .isEqualTo(Float.MAX_VALUE);

    // A subnormal score, whose reciprocal overflows the float, reads back as the same sentinel and never as +Infinity
    assertThat(LSMVectorIndex.scoreToDistance(VectorSimilarityFunction.EUCLIDEAN, Float.MIN_VALUE))
        .isEqualTo(Float.MAX_VALUE);

    // The score of the largest squared distance a float holds reads back as a finite distance
    final float largest = 1.0f / Float.MAX_VALUE;
    assertThat(LSMVectorIndex.scoreToDistance(VectorSimilarityFunction.EUCLIDEAN, largest)).isFinite().isPositive();

    // A score above 1 (squared distance below 1) is no special case: 1 / 1e6 back
    assertThat(LSMVectorIndex.scoreToDistance(VectorSimilarityFunction.EUCLIDEAN, 1e6f)).isCloseTo(1e-6f, within(1e-12f));
  }

  /**
   * Regression tests for issue #14155: the reporter's Repro.java, adapted to the test database.
   * <p>
   * The engine used to score EUCLIDEAN as jvector's {@code 1 / (1 + d^2)} in float, so every pair with a squared distance
   * below about 6e-8 scored exactly {@code 1.0f}: distance 0.0, ties, and the nearest neighbour no longer found.
   */
  @Test
  void euclideanNeighborsDistinguishVectorsCloserThan3eMinus4() {
    database.transaction(() -> {
      database.command("sql", "CREATE VERTEX TYPE D");
      database.command("sql", "CREATE PROPERTY D.v ARRAY_OF_FLOATS");
      database.command("sql", "CREATE PROPERTY D.n INTEGER");
      database.command("sql", "CREATE INDEX ON D (v) LSM_VECTOR METADATA {dimensions: 1, similarity: 'EUCLIDEAN'}");
    });

    // Six points 1e-4 apart, the query is exactly the vector of n=3
    database.transaction(() -> {
      for (int i = 0; i < 6; i++)
        database.command("sql", "INSERT INTO D SET n = ?, v = ?", i, new float[] { i * 1e-4f });
    });

    final List<String> order = new ArrayList<>();
    final List<Double> dists = new ArrayList<>();
    try (final ResultSet rs = database.query("sql", "SELECT expand(vector.neighbors('D[v]', ?, 6))",
        (Object) new float[] { 3e-4f })) {
      while (rs.hasNext()) {
        final Result r = rs.next();
        order.add(String.valueOf((Object) r.getProperty("n")));
        dists.add(((Number) r.getProperty("distance")).doubleValue());
      }
    }

    // The full order: 3, then {2, 4} at about 1e-8, {1, 5} at about 4e-8, and 0 at about 9e-8. Before the fix every one of
    // them read back at distance 0 and the order was the insertion order
    assertThat(order).hasSize(6);
    assertThat(order.get(0)).as("the record whose vector is the query is the first neighbour").isEqualTo("3");
    assertThat(Set.copyOf(order.subList(1, 3))).as("the two records 1e-4 away").containsExactlyInAnyOrder("2", "4");
    assertThat(Set.copyOf(order.subList(3, 5))).as("the two records 2e-4 away").containsExactlyInAnyOrder("1", "5");
    assertThat(order.get(5)).as("the record 3e-4 away").isEqualTo("0");

    // Each distance is the squared distance of its pair, computed in double from the stored floats, so the three rings
    // come back as three distinct values apart from the query's own
    final float query = 3e-4f;
    for (int i = 0; i < 6; i++) {
      final double delta = (double) (Integer.parseInt(order.get(i)) * 1e-4f) - query;
      final double expected = delta * delta;
      assertThat(dists.get(i)).as("the squared distance of neighbour %s", order.get(i))
          .isCloseTo(expected, within(1e-12 + expected * 1e-3));
    }
    assertThat(dists.get(0)).isLessThan(dists.get(1));
    assertThat(dists.get(2)).isLessThan(dists.get(3));
    assertThat(dists.get(4)).isLessThan(dists.get(5));
  }

  @Test
  void euclideanRecallAtSmallCoordinateScales() {
    // Recall@5 against brute force on 2000 2-D gaussian points, at coordinate scales 1, 1e-3 and 1e-4:
    // before the fix it was 1.000, 0.212 and 0.000
    assertRecallAtSmallCoordinateScales("S", false);
  }

  /**
   * The same recall, measured on a graph built from every row: the rows of the test above may still sit in the delta
   * buffer, which is scanned exactly, so only a built graph proves that the build scores (and diversifies its edges) on the
   * engine's EUCLIDEAN score rather than on jvector's saturating one (issue #14155).
   */
  @Test
  void euclideanRecallAtSmallCoordinateScalesOnABuiltGraph() {
    assertRecallAtSmallCoordinateScales("G", true);
  }

  /**
   * The same recall on a PRODUCT-quantized graph (issue #15216): once the index holds more rows than {@code pqClusters}, the
   * build scores on the PQ codes, and jvector's PQ score {@code 1 / (1 + d^2)} saturates at these scales exactly as its exact
   * one did, so the build walk and the diversity pruning tie and the edges degrade. The search re-ranks on the stored vectors
   * (the default), so only the graph's edges decide the recall here.
   */
  @Test
  void productQuantizedEuclideanRecallAtSmallCoordinateScalesOnABuiltGraph() {
    assertRecallAtSmallCoordinateScales("Q", true, true);
  }

  private void assertRecallAtSmallCoordinateScales(final String prefix, final boolean buildGraph) {
    assertRecallAtSmallCoordinateScales(prefix, buildGraph, false);
  }

  private void assertRecallAtSmallCoordinateScales(final String prefix, final boolean buildGraph, final boolean productQuantized) {
    for (final double scale : new double[] { 1.0, 1e-3, 1e-4 }) {
      final String type = prefix + (int) (-Math.log10(scale) + 1);
      database.transaction(() -> {
        // One bucket, so the one bucket index holds every row and the PQ codebook (256 clusters) can be trained
        database.command("sql", "CREATE VERTEX TYPE " + type + (productQuantized ? " BUCKETS 1" : ""));
        database.command("sql", "CREATE PROPERTY " + type + ".v ARRAY_OF_FLOATS");
        database.command("sql", "CREATE PROPERTY " + type + ".n INTEGER");
        database.command("sql", "CREATE INDEX ON " + type + " (v) LSM_VECTOR METADATA {dimensions: 2, similarity: 'EUCLIDEAN'"
            + (productQuantized ? ", quantization: 'PRODUCT'" : "") + "}");
      });
      final Random rnd = new Random(3);
      final int n = 2000;
      final List<float[]> vs = new ArrayList<>();
      database.begin();
      for (int i = 0; i < n; i++) {
        final float[] v = { (float) (rnd.nextGaussian() * scale), (float) (rnd.nextGaussian() * scale) };
        vs.add(v);
        database.command("sql", "INSERT INTO " + type + " SET n = ?, v = ?", i, v);
        if (i % 500 == 499) {
          database.commit();
          database.begin();
        }
      }
      database.commit();
      if (buildGraph) {
        // One index per bucket of the type: build each, and the graphs together hold every row
        int graphNodes = 0;
        final TypeIndex typeIndex = (TypeIndex) database.getSchema().getIndexByName(type + "[v]");
        for (final IndexInternal bucketIndex : typeIndex.getIndexesOnBuckets()) {
          final LSMVectorIndex index = (LSMVectorIndex) bucketIndex;
          index.buildVectorGraphNow();
          graphNodes += ((Number) index.getStats().get("graphNodeCount")).intValue();
          if (productQuantized)
            assertThat(index.isPQSearchAvailable()).as("PQ codes at coordinate scale %s", scale).isTrue();
          else
            // A build can leave a few rows unreachable in the graph and serves them from the delta (#7190): those, and
            // nothing else, are left to the exact delta scan (#15718)
            assertThat(((Number) index.getStats().get("deltaVectorsCount")).intValue())
                .as("only the rows the graph left unreachable are left to the exact delta scan at coordinate scale %s", scale)
                .isEqualTo(((Number) index.getStats().get("unreachableGraphNodes")).intValue());
        }
        assertThat(graphNodes).as("the graphs hold every row at coordinate scale %s", scale).isEqualTo(n);
      }
      double recall = 0;
      final int queries = 50;
      for (int qi = 0; qi < queries; qi++) {
        final float[] q = vs.get(rnd.nextInt(n));
        final Integer[] idx = new Integer[n];
        for (int i = 0; i < n; i++)
          idx[i] = i;
        Arrays.sort(idx, Comparator.comparingDouble(i -> sq(q, vs.get(i))));
        final Set<Integer> truth = new HashSet<>(Arrays.asList(idx).subList(0, 5));
        int hit = 0;
        try (final ResultSet rs = database.query("sql",
            "SELECT expand(vector.neighbors('" + type + "[v]', ?, 5))", (Object) q)) {
          while (rs.hasNext())
            if (truth.contains(((Number) rs.next().getProperty("n")).intValue()))
              hit++;
        }
        recall += hit / 5.0;
      }
      recall /= queries;
      // A 2-D vector quantized to one byte loses more than the exact graph does at any scale (0.95 to 1.0 measured at all three
      // scales): the PQ bar is lower, but far above what a saturated PQ build reached at 1e-4 (0.07)
      assertThat(recall).as("recall@5 vs brute force at coordinate scale %s", scale)
          .isGreaterThanOrEqualTo(productQuantized ? 0.8 : 0.9);
    }
  }

  /**
   * Bit-identical vectors score {@code +Infinity} on the engine's EUCLIDEAN scale (issue #14155). A graph built over many
   * copies of one vector must still be walkable: the copies come back at distance 0, and a distinct vector next to them
   * is still found as its own nearest neighbour.
   */
  @Test
  void euclideanGraphOverDuplicateVectorsStaysSearchable() {
    database.transaction(() -> {
      database.command("sql", "CREATE VERTEX TYPE Dup");
      database.command("sql", "CREATE PROPERTY Dup.v ARRAY_OF_FLOATS");
      database.command("sql", "CREATE PROPERTY Dup.n INTEGER");
      database.command("sql", "CREATE INDEX ON Dup (v) LSM_VECTOR METADATA {dimensions: 4, similarity: 'EUCLIDEAN'}");
    });
    final float[] copy = { 1e-4f, 2e-4f, -1e-4f, 0.5f };
    final Random rnd = new Random(14155);
    final List<float[]> distinct = new ArrayList<>();
    database.transaction(() -> {
      for (int i = 0; i < 300; i++)
        database.command("sql", "INSERT INTO Dup SET n = ?, v = ?", -1, copy);
      for (int i = 0; i < 300; i++) {
        final float[] v = new float[4];
        for (int j = 0; j < 4; j++)
          v[j] = (float) (rnd.nextGaussian() * 1e-3);
        distinct.add(v);
        database.command("sql", "INSERT INTO Dup SET n = ?, v = ?", i, v);
      }
    });
    final TypeIndex typeIndex = (TypeIndex) database.getSchema().getIndexByName("Dup[v]");
    for (final IndexInternal bucketIndex : typeIndex.getIndexesOnBuckets())
      ((LSMVectorIndex) bucketIndex).buildVectorGraphNow();

    try (final ResultSet rs = database.query("sql", "SELECT expand(vector.neighbors('Dup[v]', ?, 10))", (Object) copy)) {
      int rows = 0;
      while (rs.hasNext()) {
        final Result r = rs.next();
        assertThat(((Number) r.getProperty("n")).intValue()).as("a copy of the query vector").isEqualTo(-1);
        assertThat(((Number) r.getProperty("distance")).doubleValue()).as("the distance of a copy").isZero();
        rows++;
      }
      assertThat(rows).isEqualTo(10);
    }

    for (int i = 0; i < distinct.size(); i += 30) {
      try (final ResultSet rs = database.query("sql", "SELECT expand(vector.neighbors('Dup[v]', ?, 1))",
          (Object) distinct.get(i))) {
        assertThat(rs.hasNext()).isTrue();
        final Result r = rs.next();
        assertThat(((Number) r.getProperty("n")).intValue()).as("the nearest neighbour of distinct vector %d", i).isEqualTo(i);
        assertThat(((Number) r.getProperty("distance")).doubleValue()).isZero();
      }
    }
  }

  /**
   * Every path of a PRODUCT-quantized EUCLIDEAN index reports the squared distance: the exact walk, the PQ walk re-ranked on
   * the stored vectors, and the PQ scores alone, which are on the engine's {@code 1 / d^2} scale too since issue #15216. A
   * score read back on the wrong scale is off by 1 at squared distances below 1, far beyond the PQ error.
   */
  @Test
  void productQuantizedEuclideanDistancesAreSquaredDistancesOnEveryPath() {
    final int dimensions = 32;
    database.transaction(() -> {
      database.command("sql", "CREATE DOCUMENT TYPE Pq");
      database.command("sql", "CREATE PROPERTY Pq.n INTEGER");
      database.command("sql", "CREATE PROPERTY Pq.v ARRAY_OF_FLOATS");
      database.command("sql", "CREATE INDEX ON Pq (v) LSM_VECTOR METADATA { \"dimensions\": " + dimensions
          + ", \"similarity\": \"EUCLIDEAN\", \"quantization\": \"PRODUCT\" }");
    });
    // Squared distances well below 1, where a "+1" of the wrong scale is several times the distance itself
    final Random rnd = new Random(141550);
    final int n = 4000;
    final float[][] base = new float[n][dimensions];
    database.transaction(() -> {
      for (int i = 0; i < n; i++) {
        for (int j = 0; j < dimensions; j++)
          base[i][j] = (float) (rnd.nextGaussian() * 0.07);
        database.newDocument("Pq").set("n", i).set("v", base[i]).save();
      }
    });
    final TypeIndex typeIndex = (TypeIndex) database.getSchema().getIndexByName("Pq[v]");
    for (final IndexInternal bucketIndex : typeIndex.getIndexesOnBuckets()) {
      final LSMVectorIndex index = (LSMVectorIndex) bucketIndex;
      index.buildVectorGraphNow();
      assertThat(index.isPQSearchAvailable()).as("PQ search on bucket index %s", index.getName()).isTrue();
    }

    double pqAbsoluteError = 0;
    int pqRows = 0;
    for (int q = 0; q < 20; q++) {
      final float[] query = base[rnd.nextInt(n)];
      for (final IndexInternal bucketIndex : typeIndex.getIndexesOnBuckets()) {
        final LSMVectorIndex index = (LSMVectorIndex) bucketIndex;
        // Exact walk and the PQ walk reranked on the stored vectors: the distance is the squared distance itself
        for (final List<Pair<RID, Float>> answer : List.of(index.findNeighborsFromVector(query, 10),
            index.findNeighborsFromVectorApproximate(query, 10, 100, 4))) {
          // Ordered nearest first on the exact squared distance, the reranked PQ answer included
          for (int i = 1; i < answer.size(); i++)
            assertThat(answer.get(i).getSecond()).as("ascending distances").isGreaterThanOrEqualTo(answer.get(i - 1).getSecond());
          for (final Pair<RID, Float> row : answer) {
            final double expected = sq(query, base[database.lookupByRID(row.getFirst(), true).asDocument().getInteger("n")]);
            assertThat((double) row.getSecond()).as("exact distance").isCloseTo(expected, within(1e-5 + expected * 1e-4));
          }
        }
        // The PQ scores as they are: approximate, but on the squared-distance scale
        for (final Pair<RID, Float> row : index.findNeighborsFromVectorApproximate(query, 10, 100, 0)) {
          final double expected = sq(query, base[database.lookupByRID(row.getFirst(), true).asDocument().getInteger("n")]);
          pqAbsoluteError += Math.abs(row.getSecond() - expected);
          pqRows++;
        }
      }
    }
    assertThat(pqRows).isPositive();
    // The rows lie around a squared distance of 0.13 from their query: the PQ error is a fraction of that, the wrong scale 1
    assertThat(pqAbsoluteError / pqRows).as("mean absolute error of the PQ distances").isLessThan(0.1);
  }

  /**
   * The PQ distances of a search without a re-rank keep their meaning at small coordinate scales (issue #15216). jvector's PQ
   * score {@code 1 / (1 + d^2)} rounds to {@code 1.0f} below a squared distance of about 6e-8, so every row of such an answer
   * read back at distance 0, in no particular order. The same data at coordinate scale 1 and 1e-4 must come back with the
   * same relative error: k-means is scale-equivariant, so the PQ error scales with the data, and only a saturated score
   * makes the small scale worse. Covers the walk and the pre-filter plan of a narrow allow-list, which score on the same PQ
   * function.
   */
  @Test
  void productQuantizedEuclideanDistancesWithoutRerankKeepTheirScaleBelowTheSaturation() {
    final double largeScaleError = pqRelativeErrorWithoutRerank("PqL", 0.07);
    final double smallScaleError = pqRelativeErrorWithoutRerank("PqS", 0.07e-4);
    assertThat(largeScaleError).as("relative error of the PQ distances at coordinate scale 1").isLessThan(0.5);
    assertThat(smallScaleError).as("relative error of the PQ distances at coordinate scale 1e-4").isLessThan(0.5)
        .isLessThan(largeScaleError * 2 + 0.05);
  }

  private double pqRelativeErrorWithoutRerank(final String type, final double scale) {
    final int dimensions = 32;
    database.transaction(() -> {
      database.command("sql", "CREATE DOCUMENT TYPE " + type + " BUCKETS 1");
      database.command("sql", "CREATE PROPERTY " + type + ".n INTEGER");
      database.command("sql", "CREATE PROPERTY " + type + ".v ARRAY_OF_FLOATS");
      database.command("sql", "CREATE INDEX ON " + type + " (v) LSM_VECTOR METADATA { \"dimensions\": " + dimensions
          + ", \"similarity\": \"EUCLIDEAN\", \"quantization\": \"PRODUCT\" }");
    });
    final Random rnd = new Random(15216);
    final int n = 3000;
    final float[][] base = new float[n][dimensions];
    final Set<RID> allowList = new HashSet<>();
    database.transaction(() -> {
      for (int i = 0; i < n; i++) {
        for (int j = 0; j < dimensions; j++)
          base[i][j] = (float) (rnd.nextGaussian() * scale);
        final RID rid = database.newDocument(type).set("n", i).set("v", base[i]).save().getIdentity();
        if (i % 100 == 0)
          allowList.add(rid);
      }
    });
    final LSMVectorIndex index = (LSMVectorIndex) ((TypeIndex) database.getSchema().getIndexByName(type + "[v]"))
        .getIndexesOnBuckets()[0];
    index.buildVectorGraphNow();
    assertThat(index.isPQSearchAvailable()).isTrue();

    double absoluteError = 0;
    double expectedSum = 0;
    for (int q = 0; q < 20; q++) {
      final float[] query = base[rnd.nextInt(n)];
      // The walk, and the pre-filter plan of an allow-list of 1 row in 100 (PQ-scored too: no re-rank)
      final List<Pair<RID, Float>> walked = index.findNeighborsFromVectorApproximate(query, 10, 100, 0);
      final List<Pair<RID, Float>> preFiltered = index.findNeighborsFromVectorApproximate(query, 10, allowList);
      assertThat(allowList).containsAll(preFiltered.stream().map(Pair::getFirst).toList());
      for (final List<Pair<RID, Float>> answer : List.of(walked, preFiltered)) {
        assertThat(answer).hasSize(10);
        for (int i = 1; i < answer.size(); i++)
          assertThat(answer.get(i).getSecond()).as("ascending distances").isGreaterThanOrEqualTo(answer.get(i - 1).getSecond());
        for (final Pair<RID, Float> row : answer) {
          final double expected = sq(query, base[database.lookupByRID(row.getFirst(), true).asDocument().getInteger("n")]);
          absoluteError += Math.abs(row.getSecond() - expected);
          expectedSum += expected;
        }
      }
    }
    return absoluteError / expectedSum;
  }

  /**
   * The build provider of a EUCLIDEAN index is jvector's exact provider with the engine's score functions (issue #14155).
   * Checked against jvector's own provider by behaviour rather than by version: on vectors far enough apart that jvector's
   * {@code 1 / (1 + d^2)} does not saturate, both rank every node the same way from every anchor, through every score
   * function the build asks for, on a value-shared source as on a plain one; they share the centroid and the exactness;
   * and the engine's score is {@code 1 / d^2}. A jvector release that changes what its provider answers turns this red.
   */
  @Test
  void theEuclideanBuildScoreProviderRanksAsJVectorsOwnOnUnsaturatedScores() {
    final int dimensions = 8;
    final int n = 60;
    final Random rnd = new Random(14155);
    final List<VectorFloat<?>> list = new ArrayList<>(n);
    for (int i = 0; i < n; i++) {
      final float[] v = new float[dimensions];
      for (int j = 0; j < dimensions; j++)
        v[j] = (float) rnd.nextGaussian();
      list.add(VTS.createFloatVector(v));
    }
    for (final RandomAccessVectorValues ravv : List.of(new ListRandomAccessVectorValues(list, dimensions),
        sharedValues(list, dimensions))) {
      final BuildScoreProvider jvector = BuildScoreProvider.randomAccessScoreProvider(ravv, VectorSimilarityFunction.EUCLIDEAN);
      final BuildScoreProvider engine = LSMVectorIndex.euclideanBuildScoreProvider(ravv);

      assertThat(engine.isExact()).isEqualTo(jvector.isExact());
      final VectorFloat<?> jvectorCentroid = jvector.approximateCentroid();
      final VectorFloat<?> engineCentroid = engine.approximateCentroid();
      for (int j = 0; j < dimensions; j++)
        assertThat(engineCentroid.get(j)).isEqualTo(jvectorCentroid.get(j));

      for (int anchor = 0; anchor < n; anchor++) {
        final VectorFloat<?> anchorVector = list.get(anchor);
        final ScoreFunction[] jvectorFunctions = { jvector.searchProviderFor(anchor).scoreFunction(),
            jvector.diversityProviderFor(anchor).scoreFunction(), jvector.diversityScoreFunctionFor(anchor),
            jvector.searchProviderFor(anchorVector).scoreFunction() };
        final ScoreFunction[] engineFunctions = { engine.searchProviderFor(anchor).scoreFunction(),
            engine.diversityProviderFor(anchor).scoreFunction(), engine.diversityScoreFunctionFor(anchor),
            engine.searchProviderFor(anchorVector).scoreFunction() };
        for (int f = 0; f < engineFunctions.length; f++) {
          assertThat(engineFunctions[f].isExact()).isEqualTo(jvectorFunctions[f].isExact());
          final Integer[] jvectorOrder = new Integer[n];
          final Integer[] engineOrder = new Integer[n];
          for (int i = 0; i < n; i++) {
            jvectorOrder[i] = i;
            engineOrder[i] = i;
            final float score = engineFunctions[f].similarityTo(i);
            if (i == anchor)
              assertThat(score).isEqualTo(Float.POSITIVE_INFINITY);
            else
              assertThat((double) score).as("1 / d^2 from %d to %d", anchor, i)
                  .isCloseTo(1.0 / sq(list.get(anchor), list.get(i)), within(1e-5 / sq(list.get(anchor), list.get(i))));
          }
          final ScoreFunction jf = jvectorFunctions[f];
          final ScoreFunction ef = engineFunctions[f];
          Arrays.sort(jvectorOrder, Comparator.comparingDouble(i -> -jf.similarityTo(i)));
          Arrays.sort(engineOrder, Comparator.comparingDouble(i -> -ef.similarityTo(i)));
          assertThat(engineOrder).as("ranking from anchor %d, score function %d", anchor, f).containsExactly(jvectorOrder);
        }
      }
    }

    // Where jvector's score saturates, the engine's still ranks: two points 1e-5 and 2e-5 from the anchor
    final List<VectorFloat<?>> close = List.of(VTS.createFloatVector(new float[] { 0f }), VTS.createFloatVector(new float[] { 1e-5f }),
        VTS.createFloatVector(new float[] { 2e-5f }));
    final RandomAccessVectorValues closeValues = new ListRandomAccessVectorValues(close, 1);
    final ScoreFunction saturated = BuildScoreProvider.randomAccessScoreProvider(closeValues, VectorSimilarityFunction.EUCLIDEAN)
        .searchProviderFor(0).scoreFunction();
    assertThat(saturated.similarityTo(1)).as("jvector's score saturates").isEqualTo(saturated.similarityTo(2));
    final ScoreFunction engineScore = LSMVectorIndex.euclideanBuildScoreProvider(closeValues).searchProviderFor(0).scoreFunction();
    assertThat(engineScore.similarityTo(1)).isGreaterThan(engineScore.similarityTo(2));
  }

  /**
   * The PQ scores of a EUCLIDEAN index are jvector's PQ scores on the engine's scale (issue #15216). Checked against jvector's
   * own PQ provider and decoder by value: wherever jvector's {@code 1 / (1 + d^2)} has not saturated, the engine's score is
   * {@code 1 / d^2} of the same PQ squared distance, through the query decoder, the build search from a node, and the
   * diversity function; the provider is as approximate as jvector's and has its centroid. A jvector release that changes how
   * it lays out or sums the codebooks turns this red.
   */
  @Test
  void theEuclideanPQScoresAreJVectorsPQScoresOnTheEngineScale() {
    final int dimensions = 8;
    final int n = 600;
    final Random rnd = new Random(15216);
    final List<VectorFloat<?>> list = new ArrayList<>(n);
    for (int i = 0; i < n; i++) {
      final float[] v = new float[dimensions];
      for (int j = 0; j < dimensions; j++)
        v[j] = (float) (rnd.nextGaussian() + 0.5);
      list.add(VTS.createFloatVector(v));
    }
    final RandomAccessVectorValues ravv = new ListRandomAccessVectorValues(list, dimensions);
    final ProductQuantization pq = ProductQuantization.compute(ravv, 3, 32, true);
    final PQVectors codes = PQVectors.encodeAndBuild(pq, n, ravv, ForkJoinPool.commonPool());

    final BuildScoreProvider jvector = BuildScoreProvider.pqBuildScoreProvider(VectorSimilarityFunction.EUCLIDEAN, codes);
    final BuildScoreProvider engine = EuclideanPQScores.buildScoreProvider(codes);
    assertThat(engine.isExact()).isEqualTo(jvector.isExact()).isFalse();
    final VectorFloat<?> jvectorCentroid = jvector.approximateCentroid();
    final VectorFloat<?> engineCentroid = engine.approximateCentroid();
    for (int j = 0; j < dimensions; j++)
      assertThat(engineCentroid.get(j)).isEqualTo(jvectorCentroid.get(j));

    for (int anchor = 0; anchor < n; anchor += 37) {
      final VectorFloat<?> query = list.get((anchor * 7 + 1) % n);
      final ScoreFunction[] jvectorFunctions = { codes.precomputedScoreFunctionFor(query, VectorSimilarityFunction.EUCLIDEAN),
          jvector.searchProviderFor(query).scoreFunction(), jvector.diversityScoreFunctionFor(anchor),
          jvector.diversityProviderFor(anchor).scoreFunction() };
      final ScoreFunction[] engineFunctions = { EuclideanPQScores.scoreFunctionFor(codes, query),
          engine.searchProviderFor(query).scoreFunction(), engine.diversityScoreFunctionFor(anchor),
          engine.diversityProviderFor(anchor).scoreFunction() };
      for (int f = 0; f < engineFunctions.length; f++) {
        assertThat(engineFunctions[f].isExact()).isFalse();
        for (int i = 0; i < n; i++) {
          final double squared = 1.0 / jvectorFunctions[f].similarityTo(i) - 1.0;
          final float score = engineFunctions[f].similarityTo(i);
          if (f >= 2 && i == anchor)
            continue;
          assertThat((double) score).as("1 / d^2 of the PQ squared distance, function %d, from %d to %d", f, anchor, i)
              .isCloseTo(1.0 / squared, within(1e-3 / squared));
        }
      }
      // The build search from a node scores the node's reconstruction, as jvector's does
      final ScoreFunction jvectorFromNode = jvector.searchProviderFor(anchor).scoreFunction();
      final ScoreFunction engineFromNode = engine.searchProviderFor(anchor).scoreFunction();
      for (int i = 0; i < n; i++) {
        final double jvectorScore = jvectorFromNode.similarityTo(i);
        if (jvectorScore < 1.0f) {
          final double squared = 1.0 / jvectorScore - 1.0;
          assertThat((double) engineFromNode.similarityTo(i)).isCloseTo(1.0 / squared, within(1e-3 / squared));
        }
      }
    }

    // Where jvector's PQ score saturates the engine's still ranks: the same data scaled by 1e-5, codes and all
    final List<VectorFloat<?>> tiny = new ArrayList<>(n);
    for (final VectorFloat<?> v : list) {
      final VectorFloat<?> t = v.copy();
      for (int j = 0; j < dimensions; j++)
        t.set(j, v.get(j) * 1e-5f);
      tiny.add(t);
    }
    final RandomAccessVectorValues tinyValues = new ListRandomAccessVectorValues(tiny, dimensions);
    final PQVectors tinyCodes = PQVectors.encodeAndBuild(ProductQuantization.compute(tinyValues, 3, 32, true), n, tinyValues,
        ForkJoinPool.commonPool());
    final ScoreFunction saturated = tinyCodes.precomputedScoreFunctionFor(tiny.get(0), VectorSimilarityFunction.EUCLIDEAN);
    final ScoreFunction engineScore = EuclideanPQScores.scoreFunctionFor(tinyCodes, tiny.get(0));
    final Set<Float> jvectorScores = new HashSet<>();
    final Set<Float> engineScores = new HashSet<>();
    for (int i = 0; i < n; i++) {
      jvectorScores.add(saturated.similarityTo(i));
      engineScores.add(engineScore.similarityTo(i));
    }
    assertThat(jvectorScores).as("jvector's PQ score saturates").containsExactly(1.0f);
    assertThat(engineScores.size()).as("distinct engine PQ scores").isGreaterThan(n / 10);
  }

  /**
   * jvector's AVX-512 kernels read every sequence they are given through a cast to {@code ArrayByteSequence}, and
   * {@code PQVectors.get} answers a slice of a chunk: handed to a kernel as it is, a code fails with a
   * {@code ClassCastException} on a CPU that has AVX-512 (every PQ graph build of the CI runners, #15262) and scores quietly
   * everywhere else. A test cannot pick the CPU, so it wraps the kernels and reads what every one of them is given.
   */
  @Test
  void theKernelsAreGivenPlainCodesNeverTheSliceOfAChunk() {
    final int dimensions = 8;
    final int n = 200;
    final Random rnd = new Random(15262);
    final List<VectorFloat<?>> list = new ArrayList<>(n);
    for (int i = 0; i < n; i++) {
      final float[] v = new float[dimensions];
      for (int j = 0; j < dimensions; j++)
        v[j] = (float) (rnd.nextGaussian() + 0.5);
      list.add(VTS.createFloatVector(v));
    }
    final RandomAccessVectorValues ravv = new ListRandomAccessVectorValues(list, dimensions);
    final PQVectors codes = PQVectors.encodeAndBuild(ProductQuantization.compute(ravv, 3, 32, true), n, ravv, ForkJoinPool.commonPool());

    final Class<?> plain = VTS.createByteSequence(1).getClass();
    assertThat(codes.get(0).getClass()).as("the premise: PQVectors.get answers a slice, not a plain sequence").isNotEqualTo(plain);

    final VectorUtilSupport real = VectorApiSupport.jvectorProvider().getVectorUtilSupport();
    final List<String> notPlain = new ArrayList<>();
    final VectorUtilSupport watching = (VectorUtilSupport) Proxy.newProxyInstance(VectorUtilSupport.class.getClassLoader(),
        new Class<?>[] { VectorUtilSupport.class }, (proxy, method, args) -> {
          if (args != null)
            for (final Object arg : args)
              if (arg instanceof ByteSequence<?> && arg.getClass() != plain)
                notPlain.add(method.getName() + " was given a " + arg.getClass().getSimpleName());
          try {
            return method.invoke(real, args);
          } catch (final InvocationTargetException e) {
            throw e.getCause();
          }
        });

    final VectorFloat<?> query = list.get(1);
    final BuildScoreProvider provider = EuclideanPQScores.buildScoreProvider(codes, watching);
    final ScoreFunction[] functions = { EuclideanPQScores.scoreFunctionFor(codes, query, watching),
        provider.searchProviderFor(query).scoreFunction(), provider.searchProviderFor(3).scoreFunction(),
        provider.diversityScoreFunctionFor(3), provider.diversityProviderFor(3).scoreFunction() };
    final ScoreFunction[] unwatched = { EuclideanPQScores.scoreFunctionFor(codes, query), EuclideanPQScores.buildScoreProvider(codes)
        .searchProviderFor(query).scoreFunction() };
    for (final ScoreFunction function : functions)
      for (int i = 0; i < n; i++)
        function.similarityTo(i);

    assertThat(notPlain).as("sequences given to a kernel that are not plain").isEmpty();
    for (int i = 0; i < n; i++)
      assertThat(unwatched[0].similarityTo(i)).as("the watched and the plain function score alike, node %d", i)
          .isEqualTo(functions[0].similarityTo(i)).isEqualTo(unwatched[1].similarityTo(i));
  }

  /** A source that answers every read in the same reused vector, as a page-backed source does. */
  private static RandomAccessVectorValues sharedValues(final List<VectorFloat<?>> list, final int dimensions) {
    return new RandomAccessVectorValues() {
      private final VectorFloat<?> scratch = VTS.createFloatVector(dimensions);

      @Override
      public int size() {
        return list.size();
      }

      @Override
      public int dimension() {
        return dimensions;
      }

      @Override
      public VectorFloat<?> getVector(final int nodeId) {
        scratch.copyFrom(list.get(nodeId), 0, 0, dimensions);
        return scratch;
      }

      @Override
      public boolean isValueShared() {
        return true;
      }

      @Override
      public RandomAccessVectorValues copy() {
        return sharedValues(list, dimensions);
      }
    };
  }

  private static double sq(final VectorFloat<?> a, final VectorFloat<?> b) {
    double s = 0;
    for (int i = 0; i < a.length(); i++)
      s += ((double) a.get(i) - b.get(i)) * ((double) a.get(i) - b.get(i));
    return s;
  }

  private static double sq(final float[] a, final float[] b) {
    double s = 0;
    for (int i = 0; i < a.length; i++)
      s += ((double) a[i] - b[i]) * ((double) a[i] - b[i]);
    return s;
  }

  @Test
  void queryNodesEuclideanScoreIsPositiveSimilarity() {
    // Neo4j-compatible db.index.vector.queryNodes must yield a (0, 1] similarity score for EUCLIDEAN,
    // not 1 - L2² (which would be hugely negative once the LSMVectorIndex distance is squared L2).
    database.transaction(() -> {
      database.command("sql", "CREATE VERTEX TYPE EuclidQN IF NOT EXISTS");
      database.command("sql", "CREATE PROPERTY EuclidQN.name IF NOT EXISTS STRING");
      database.command("sql", "CREATE PROPERTY EuclidQN.embedding IF NOT EXISTS ARRAY_OF_FLOATS");
      database.command("sql", """
          CREATE INDEX IF NOT EXISTS ON EuclidQN (embedding) LSM_VECTOR
          METADATA {
            "dimensions": 2,
            "similarity": "EUCLIDEAN",
            "idPropertyName": "name"
          }""");
    });

    database.transaction(() -> {
      database.newVertex("EuclidQN").set("name", "near")
          .set("embedding", new float[] { 0.1f, 0.1f }).save();
      database.newVertex("EuclidQN").set("name", "far")
          .set("embedding", new float[] { 10.0f, 10.0f }).save();
    });

    final Map<String, Object> params = new HashMap<>();
    params.put("vec", new float[] { 0.0f, 0.0f });
    params.put("k", 2);

    try (final ResultSet results = database.query("opencypher",
        "CALL db.index.vector.queryNodes('EuclidQN[embedding]', $k, $vec) YIELD node, score RETURN node.name AS name, score",
        params)) {

      assertThat(results.hasNext()).isTrue();
      final Result first = results.next();
      assertThat((String) first.getProperty("name")).isEqualTo("near");
      final double nearScore = ((Number) first.getProperty("score")).doubleValue();
      assertThat(nearScore).as("near vector score must be a positive similarity in (0, 1]").isBetween(0.0, 1.0);

      assertThat(results.hasNext()).isTrue();
      final Result second = results.next();
      assertThat((String) second.getProperty("name")).isEqualTo("far");
      final double farScore = ((Number) second.getProperty("score")).doubleValue();
      assertThat(farScore).as("far vector score must be a positive similarity in (0, 1]").isBetween(0.0, 1.0);
      assertThat(nearScore).as("nearer vector must have a higher similarity score").isGreaterThan(farScore);
    }

    // The engine scores identical vectors +Infinity on its EUCLIDEAN scale (issue #14155): the index still reports them
    // at distance 0, so queryNodes still answers its 1/(1+d) as exactly 1, and the far vector as 1/(1+d^2) of the pair
    params.put("vec", new float[] { 0.1f, 0.1f });
    try (final ResultSet results = database.query("opencypher",
        "CALL db.index.vector.queryNodes('EuclidQN[embedding]', $k, $vec) YIELD node, score RETURN node.name AS name, score",
        params)) {
      final Result first = results.next();
      assertThat((String) first.getProperty("name")).isEqualTo("near");
      assertThat(((Number) first.getProperty("score")).doubleValue()).isEqualTo(1.0);
      final Result second = results.next();
      assertThat((String) second.getProperty("name")).isEqualTo("far");
      final double squared = 2 * (10.0 - 0.1f) * (10.0 - 0.1f);
      assertThat(((Number) second.getProperty("score")).doubleValue()).isCloseTo(1.0 / (1.0 + squared), within(1e-6));
    }

    // vector.neighbors reports the same pair at distance 0
    try (final ResultSet rs = database.query("sql", "SELECT expand(vector.neighbors('EuclidQN[embedding]', ?, 1))",
        (Object) new float[] { 0.1f, 0.1f })) {
      assertThat(((Number) rs.next().getProperty("distance")).doubleValue()).isZero();
    }
  }
}
