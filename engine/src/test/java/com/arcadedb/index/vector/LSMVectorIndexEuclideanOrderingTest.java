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
import io.github.jbellis.jvector.graph.similarity.BuildScoreProvider;
import io.github.jbellis.jvector.vector.VectorSimilarityFunction;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Random;
import java.util.Set;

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

    assertThat(order.get(0)).as("the record whose vector is the query is the first neighbour").isEqualTo("3");
    assertThat(new HashSet<>(dists)).as("6 different squared distances come back distinct")
        .hasSizeGreaterThanOrEqualTo(3);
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

  private void assertRecallAtSmallCoordinateScales(final String prefix, final boolean buildGraph) {
    for (final double scale : new double[] { 1.0, 1e-3, 1e-4 }) {
      final String type = prefix + (int) (-Math.log10(scale) + 1);
      database.transaction(() -> {
        database.command("sql", "CREATE VERTEX TYPE " + type);
        database.command("sql", "CREATE PROPERTY " + type + ".v ARRAY_OF_FLOATS");
        database.command("sql", "CREATE PROPERTY " + type + ".n INTEGER");
        database.command("sql",
            "CREATE INDEX ON " + type + " (v) LSM_VECTOR METADATA {dimensions: 2, similarity: 'EUCLIDEAN'}");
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
          assertThat(((Number) index.getStats().get("deltaVectorsCount")).intValue())
              .as("no row is left to the exact delta scan at coordinate scale %s", scale).isZero();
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
      assertThat(recall).as("recall@5 vs brute force at coordinate scale %s", scale).isGreaterThanOrEqualTo(0.9);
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
   * A PRODUCT-quantized EUCLIDEAN index still builds and walks on jvector's PQ scores, {@code 1 / (1 + d^2)}, while every exact
   * score is the engine's {@code 1 / d^2} (issue #14155). Each path must convert its score on its own scale: at squared
   * distances below 1 a conversion on the wrong one is off by 1, far beyond the PQ error.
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
            index.findNeighborsFromVectorApproximate(query, 10, 100, 4)))
          for (final Pair<RID, Float> row : answer) {
            final double expected = sq(query, base[database.lookupByRID(row.getFirst(), true).asDocument().getInteger("n")]);
            assertThat((double) row.getSecond()).as("exact distance").isCloseTo(expected, within(1e-5 + expected * 1e-4));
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
   * {@code LSMVectorIndex.buildScoreProvider} is a copy of jvector's {@code BuildScoreProvider.randomAccessScoreProvider}
   * as of 4.0.2 with the EUCLIDEAN score replaced (issue #14155). A jvector bump turns this red on purpose: re-check the
   * copy against the new release's provider, then move the pin.
   */
  @Test
  void theCopiedBuildScoreProviderIsPinnedToTheJVectorReleaseItMirrors() throws IOException {
    final Properties properties = new Properties();
    try (final InputStream in = BuildScoreProvider.class.getClassLoader()
        .getResourceAsStream("META-INF/maven/io.github.jbellis/jvector-base/pom.properties")) {
      assertThat(in).as("jvector's pom.properties").isNotNull();
      properties.load(in);
    }
    assertThat(properties.getProperty("version"))
        .as("jvector release LSMVectorIndex.buildScoreProvider was checked against: re-check it, then update this pin")
        .isEqualTo("4.0.2");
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
  }
}
