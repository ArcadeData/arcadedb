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
package com.arcadedb.function.sql.vector;

import com.arcadedb.TestHelper;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.database.RID;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.Type;

import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests for {@code vector.fuse} - server-side hybrid retrieval fusion (issue #4066).
 * <p>
 * Verifies fusion across dense + sparse + plain SQL sources using each strategy
 * (RRF, DBSF, LINEAR), weighted variants, and post-fusion {@code groupBy} / {@code groupSize}.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class SQLFunctionVectorFuseTest extends TestHelper {

  private static final String TYPE_NAME      = "FuseDoc";
  private static final String DENSE_IDX      = "FuseDoc[dense]";
  private static final String SPARSE_IDX     = "FuseDoc[tokens,weights]";

  private void buildSchema() {
    database.transaction(() -> {
      final DocumentType t = database.getSchema().createDocumentType(TYPE_NAME);
      t.createProperty("dense", Type.ARRAY_OF_FLOATS);
      t.createProperty("tokens", Type.ARRAY_OF_INTEGERS);
      t.createProperty("weights", Type.ARRAY_OF_FLOATS);
      t.createProperty("source", Type.STRING);

      database.getSchema()
          .buildTypeIndex(TYPE_NAME, new String[] { "dense" })
          .withLSMVectorType()
          .withDimensions(3)
          .withSimilarity("COSINE")
          .create();

      database.getSchema()
          .buildTypeIndex(TYPE_NAME, new String[] { "tokens", "weights" })
          .withSparseVectorType()
          .withDimensions(50)
          .create();
    });
  }

  /**
   * Inserts a 5-document fixture where:
   * <ul>
   *   <li>doc A wins on dense ranking and wins on sparse ranking (first across both)</li>
   *   <li>doc B wins on dense, mid on sparse</li>
   *   <li>doc C is mid on both</li>
   *   <li>doc D mid on dense, wins on sparse</li>
   *   <li>doc E loses both</li>
   * </ul>
   * The exact RID returned by each insert is captured for assertions.
   */
  private RID[] seedFixture() {
    final RID[] rids = new RID[5];
    database.transaction(() -> {
      // Dense vectors: query [1,0,0] picks A first, B second, then C, D, E.
      // Sparse vectors: query at dim 1 picks A first, D second, then B, C, E.
      rids[0] = newDoc("A", new float[] { 1.0f, 0.0f, 0.0f }, new int[] { 1, 5 }, new float[] { 0.9f, 0.5f }, "g1");
      rids[1] = newDoc("B", new float[] { 0.95f, 0.1f, 0.05f }, new int[] { 1, 6 }, new float[] { 0.4f, 0.5f }, "g1");
      rids[2] = newDoc("C", new float[] { 0.5f, 0.5f, 0.0f }, new int[] { 1, 7 }, new float[] { 0.3f, 0.5f }, "g2");
      rids[3] = newDoc("D", new float[] { 0.4f, 0.6f, 0.1f }, new int[] { 1, 8 }, new float[] { 0.7f, 0.5f }, "g2");
      rids[4] = newDoc("E", new float[] { 0.1f, 0.2f, 0.97f }, new int[] { 9 }, new float[] { 0.5f }, "g3");
    });
    return rids;
  }

  private RID newDoc(final String src, final float[] dense, final int[] tokens, final float[] weights, final String group) {
    final MutableDocument d = database.newDocument(TYPE_NAME);
    d.set("source", src);
    d.set("dense", dense);
    d.set("tokens", tokens);
    d.set("weights", weights);
    d.set("group", group);
    d.save();
    return d.getIdentity();
  }

  @Test
  void requireAtLeastTwoSources() {
    buildSchema();
    seedFixture();

    assertThatThrownBy(() -> {
      try (ResultSet rs = database.query("sql",
          "SELECT expand(`vector.fuse`(`vector.neighbors`(?, ?, ?), { fusion: 'RRF' }))",
          DENSE_IDX, new float[] { 1.0f, 0.0f, 0.0f }, 3)) {
        while (rs.hasNext()) rs.next();
      }
    }).hasMessageContaining("at least 2");
  }

  @Test
  void rrfTwoWayDenseAndSparse() {
    buildSchema();
    final RID[] rids = seedFixture();

    final ResultSet rs = database.query("sql", """
        SELECT expand(`vector.fuse`(
            `vector.neighbors`(?, ?, ?),
            `vector.sparseNeighbors`(?, ?, ?, ?),
            { fusion: 'RRF' }
        ))""",
        DENSE_IDX, new float[] { 1.0f, 0.0f, 0.0f }, 5,
        SPARSE_IDX, new int[] { 1 }, new float[] { 1.0f }, 5);

    final List<RID> ranked = new ArrayList<>();
    while (rs.hasNext())
      ranked.add((RID) rs.next().getProperty("@rid"));

    // Doc A is first in both rankings (dense rank 1, sparse rank 1) so RRF must surface it first.
    assertThat(ranked).as("fused results").contains(rids[0]);
    assertThat(ranked.get(0)).as("rank 0").isEqualTo(rids[0]);
    // Doc E is absent from sparse (no shared dim with query) and last on dense, so it must rank below
    // anything that appears in both lists.
    if (ranked.contains(rids[4]))
      assertThat(ranked.indexOf(rids[4])).isGreaterThan(0);
  }

  @Test
  void rrfWeightsTiltTheRanking() {
    buildSchema();
    final RID[] rids = seedFixture();

    // With dense weighted 10x sparse, B (dense rank 2, sparse rank 3) must beat D (dense rank 4,
    // sparse rank 2): under unweighted RRF, B = 1/62 + 1/63, D = 1/64 + 1/62; weighting dense up
    // breaks the tie strongly in B's favour.
    final ResultSet rs = database.query("sql", """
        SELECT expand(`vector.fuse`(
            `vector.neighbors`(?, ?, ?),
            `vector.sparseNeighbors`(?, ?, ?, ?),
            { fusion: 'RRF', weights: [10.0, 1.0] }
        ))""",
        DENSE_IDX, new float[] { 1.0f, 0.0f, 0.0f }, 5,
        SPARSE_IDX, new int[] { 1 }, new float[] { 1.0f }, 5);

    final List<RID> ranked = new ArrayList<>();
    while (rs.hasNext())
      ranked.add((RID) rs.next().getProperty("@rid"));

    assertThat(ranked.indexOf(rids[1])).as("B (dense-favoured) rank")
        .isLessThan(ranked.indexOf(rids[3]));
  }

  @Test
  void linearStrategyUsesScores() {
    buildSchema();
    final RID[] rids = seedFixture();

    final ResultSet rs = database.query("sql", """
        SELECT expand(`vector.fuse`(
            `vector.neighbors`(?, ?, ?),
            `vector.sparseNeighbors`(?, ?, ?, ?),
            { fusion: 'LINEAR', weights: [1.0, 1.0] }
        ))""",
        DENSE_IDX, new float[] { 1.0f, 0.0f, 0.0f }, 5,
        SPARSE_IDX, new int[] { 1 }, new float[] { 1.0f }, 5);

    final List<RID>   ranked = new ArrayList<>();
    final List<Float> scores = new ArrayList<>();
    while (rs.hasNext()) {
      final Result row = rs.next();
      ranked.add((RID) row.getProperty("@rid"));
      scores.add(((Number) row.getProperty("score")).floatValue());
    }

    assertThat(ranked.get(0)).as("LINEAR top-1").isEqualTo(rids[0]);
    // Scores must be in non-increasing order.
    for (int i = 1; i < scores.size(); i++)
      assertThat(scores.get(i)).isLessThanOrEqualTo(scores.get(i - 1));
  }

  /**
   * Issue #12766: LINEAR min-max normalizes each source like {@code vector.normalizeScores}, and formed {@code max - min} in
   * float too. Finite scores spanning more than Float.MAX_VALUE gave an infinite range, so the top row of that source scored
   * NaN and every other row 0, whatever the other sources said.
   */
  @Test
  void linearStrategyNormalizesARangeBeyondFloatMax() {
    database.transaction(() -> {
      final DocumentType t = database.getSchema().createDocumentType("WideScore");
      t.createProperty("name", Type.STRING);
      t.createProperty("s1", Type.FLOAT);
      t.createProperty("s2", Type.FLOAT);
      database.newDocument("WideScore").set("name", "A", "s1", 3.0e38f, "s2", 1.0f).save();
      database.newDocument("WideScore").set("name", "B", "s1", 0.0f, "s2", 0.5f).save();
      database.newDocument("WideScore").set("name", "C", "s1", -3.0e38f, "s2", 0.0f).save();
    });

    final List<String> names = new ArrayList<>();
    final List<Float> scores = new ArrayList<>();
    try (final ResultSet rs = database.query("sql", """
        SELECT expand(`vector.fuse`(
            (SELECT @rid, s1 AS score FROM WideScore ORDER BY s1 DESC),
            (SELECT @rid, s2 AS score FROM WideScore ORDER BY s2 DESC),
            { fusion: 'LINEAR' }
        ))""")) {
      while (rs.hasNext()) {
        final Result row = rs.next();
        names.add(row.getProperty("name"));
        scores.add(((Number) row.getProperty("score")).floatValue());
      }
    }

    // Each source normalizes to A = 1, B = 0.5, C = 0 (0.5 is exact: 3e38 is half of 6e38), so the sums are exact too
    assertThat(names).containsExactly("A", "B", "C");
    assertThat(scores).containsExactly(2.0f, 1.0f, 0.0f);
  }

  @Test
  void dbsfStrategyNormalizesAcrossSources() {
    buildSchema();
    final RID[] rids = seedFixture();

    final ResultSet rs = database.query("sql", """
        SELECT expand(`vector.fuse`(
            `vector.neighbors`(?, ?, ?),
            `vector.sparseNeighbors`(?, ?, ?, ?),
            { fusion: 'DBSF' }
        ))""",
        DENSE_IDX, new float[] { 1.0f, 0.0f, 0.0f }, 5,
        SPARSE_IDX, new int[] { 1 }, new float[] { 1.0f }, 5);

    final List<RID> ranked = new ArrayList<>();
    while (rs.hasNext())
      ranked.add((RID) rs.next().getProperty("@rid"));

    // DBSF must surface doc A (top of both distributions after normalization).
    assertThat(ranked.get(0)).isEqualTo(rids[0]);
  }

  @Test
  void groupByCollapsesAfterFusion() {
    buildSchema();
    final RID[] rids = seedFixture();

    // Without groupBy we'd expect A, B, ... With groupBy=group and groupSize=1, only one
    // representative per group survives. A is in g1, D is in g2, E is in g3 → 3 distinct groups.
    final ResultSet rs = database.query("sql", """
        SELECT expand(`vector.fuse`(
            `vector.neighbors`(?, ?, ?),
            `vector.sparseNeighbors`(?, ?, ?, ?),
            { fusion: 'RRF', groupBy: 'group', groupSize: 1 }
        ))""",
        DENSE_IDX, new float[] { 1.0f, 0.0f, 0.0f }, 5,
        SPARSE_IDX, new int[] { 1 }, new float[] { 1.0f }, 5);

    final List<RID>     ranked = new ArrayList<>();
    final HashSet<String> groups = new HashSet<>();
    while (rs.hasNext()) {
      final Result row = rs.next();
      ranked.add((RID) row.getProperty("@rid"));
      groups.add((String) row.getProperty("group"));
    }

    assertThat(groups.size()).as("each group appears at most once").isEqualTo(ranked.size());
    assertThat(ranked.get(0)).as("best member of best group is first").isEqualTo(rids[0]);
  }

  @Test
  void rrfFallbackOnScorelessSources() {
    // RRF only needs ordered RIDs; it must work even when sources do not expose a score column.
    buildSchema();
    final RID[] rids = seedFixture();

    final ResultSet rs = database.query("sql", """
        SELECT expand(`vector.fuse`(
            (SELECT @rid FROM FuseDoc ORDER BY source ASC),
            (SELECT @rid FROM FuseDoc ORDER BY source DESC),
            { fusion: 'RRF' }
        ))""");

    final List<RID> ranked = new ArrayList<>();
    while (rs.hasNext())
      ranked.add((RID) rs.next().getProperty("@rid"));

    // Each doc appears in both sources (one ascending, one descending). RRF on perfectly
    // mirrored rankings yields identical fused scores for every RID; we just need 5 results.
    assertThat(ranked).hasSize(5);
    assertThat(new HashSet<>(ranked)).containsExactlyInAnyOrder(rids[0], rids[1], rids[2], rids[3], rids[4]);
  }

  @Test
  void threeWayFusionAcceptsMixedSources() {
    buildSchema();
    final RID[] rids = seedFixture();

    // Three sources of different shapes:
    //   1. dense `vector.neighbors`
    //   2. sparse `vector.sparseNeighbors`
    //   3. plain SQL ordered by a payload field (no score column)
    final ResultSet rs = database.query("sql", """
        SELECT expand(`vector.fuse`(
            `vector.neighbors`(?, ?, ?),
            `vector.sparseNeighbors`(?, ?, ?, ?),
            (SELECT @rid FROM FuseDoc ORDER BY source ASC),
            { fusion: 'RRF' }
        ))""",
        DENSE_IDX, new float[] { 1.0f, 0.0f, 0.0f }, 5,
        SPARSE_IDX, new int[] { 1 }, new float[] { 1.0f }, 5);

    final List<RID> ranked = new ArrayList<>();
    while (rs.hasNext())
      ranked.add((RID) rs.next().getProperty("@rid"));

    // A wins under RRF: rank 1 in dense, rank 1 in sparse, rank 1 in plain SQL (alphabetical).
    assertThat(ranked.get(0)).as("three-way RRF top-1").isEqualTo(rids[0]);
    assertThat(ranked).hasSize(5);
  }

  /**
   * Equal fused scores are ranked by RID ascending: not in the iteration order of the map the scores are fused in, which is
   * whatever {@code RID.hashCode()} makes it. Each source below holds one document at rank 1, so every document gets exactly the
   * same RRF score.
   */
  @Test
  void equalFusedScoresAreRankedByRidAscending() {
    database.getSchema().createDocumentType("Tied");
    final int docs = 12;
    final List<RID> rids = new ArrayList<>();
    database.transaction(() -> {
      for (int i = 0; i < docs; i++) {
        final MutableDocument doc = database.newDocument("Tied");
        doc.set("name", "d" + i);
        doc.save();
        rids.add(doc.getIdentity());
      }
    });

    // The sources go in the reverse of the insertion order, so neither the order of the sources nor the order the documents were
    // written in is the RID order
    final StringBuilder sql = new StringBuilder("SELECT expand(`vector.fuse`(");
    for (int i = docs - 1; i >= 0; i--)
      sql.append("(SELECT @rid FROM Tied WHERE name = 'd").append(i).append("'), ");
    sql.append("{ fusion: 'RRF' }))");

    final List<RID> ranked = new ArrayList<>();
    final List<Float> scores = new ArrayList<>();
    try (final ResultSet rs = database.query("sql", sql.toString())) {
      while (rs.hasNext()) {
        final Result row = rs.next();
        ranked.add((RID) row.getProperty("@rid"));
        scores.add(((Number) row.getProperty("score")).floatValue());
      }
    }

    assertThat(scores).as("the premise: every document has the same fused score").hasSize(docs).containsOnly(scores.getFirst());
    final List<RID> expected = new ArrayList<>(rids);
    expected.sort(null);
    assertThat(ranked).containsExactlyElementsOf(expected);
  }

  /**
   * Issue #13453: documents whose ranks across three sources are permutations of each other (A: 1,2,3; B: 2,3,1; C: 3,1,2)
   * have exactly the same RRF score, 1/61 + 1/62 + 1/63. Summed term by term in float in source order, the three sums differed
   * in the last bit, so the order of the tie was decided by rounding and not by the RID tie-break.
   */
  @Test
  void rrfAnalyticTieOfPermutedRanksIsRankedByRid() {
    final List<RID> rids = createTiedDocs(3);
    final RID a = rids.get(0), b = rids.get(1), c = rids.get(2);

    final List<RID> ranked = new ArrayList<>();
    final List<Float> scores = new ArrayList<>();
    fuse("{ fusion: 'RRF' }", ranked, scores, rows(a, b, c), rows(c, a, b), rows(b, c, a));

    assertThat(scores).as("an analytic tie must fuse to the same float").containsOnly((float) (1.0 / 61 + 1.0 / 62 + 1.0 / 63));
    assertThat(ranked).containsExactly(a, b, c);
  }

  /**
   * Issue #13453, LINEAR: each source normalizes its rows to 1, 0.7 and 0.2 (a fourth row scoring 0 holds the bottom of the
   * range) and the three documents take those values in permuted order. Summed in float in source order, 1 + 0.7 + 0.2 and
   * 0.7 + 0.2 + 1 are not the same float.
   */
  @Test
  void linearAnalyticTieOfPermutedScoresIsRankedByRid() {
    final List<RID> rids = createTiedDocs(4);
    final RID a = rids.get(0), b = rids.get(1), c = rids.get(2), z = rids.get(3);

    final List<RID> ranked = new ArrayList<>();
    final List<Float> scores = new ArrayList<>();
    fuse("{ fusion: 'LINEAR' }", ranked, scores, //
        scored(a, 1.0f, b, 0.7f, c, 0.2f, z, 0f), //
        scored(b, 1.0f, c, 0.7f, a, 0.2f, z, 0f), //
        scored(c, 1.0f, a, 0.7f, b, 0.2f, z, 0f));

    assertThat(scores.subList(0, 3)).as("an analytic tie must fuse to the same float").containsOnly(scores.getFirst());
    assertThat(ranked).containsExactly(a, b, c, z);
  }

  /**
   * Issue #13453, review of PR #14022: accumulating in double is not enough on its own. A takes 1, 2^-24, 2^-53, 2^-53 from the
   * four sources and B takes the same values in reverse order, so both total exactly 1 + 2^-24 + 2^-52. Summed left to right in
   * double, A loses both 2^-53 terms to round-half-even and narrows to 1.0f, while B keeps them and narrows to the next float up,
   * so B outranked A. The sum must be exact, so that only the multiset of contributions decides the fused score.
   */
  @Test
  void linearAnalyticTieIsRankedByRidWhateverTheSummationOrder() {
    final List<RID> rids = createTiedDocs(4);
    final RID a = rids.get(0), b = rids.get(1), c = rids.get(2), z = rids.get(3);
    final float tiny = Math.scalb(1.0f, -53);
    final float small = Math.scalb(1.0f, -24);

    // Every source spans [0, 1] (z holds 0, the 1.0 row holds the top), so the normalized value equals the raw score
    final List<RID> ranked = new ArrayList<>();
    final List<Float> scores = new ArrayList<>();
    fuse("{ fusion: 'LINEAR' }", ranked, scores, //
        scored(a, 1.0f, b, tiny, z, 0f), //
        scored(c, 1.0f, a, small, b, tiny, z, 0f), //
        scored(c, 1.0f, b, small, a, tiny, z, 0f), //
        scored(b, 1.0f, a, tiny, z, 0f));

    assertThat(scores.get(1)).as("an analytic tie must fuse to the same float").isEqualTo(scores.get(2));
    assertThat(ranked).containsExactly(c, a, b, z);
  }

  /**
   * The accumulator behind every strategy: its sum is the exact sum of the terms rounded once to a double (checked against
   * BigDecimal), so a shuffle of the same terms always gives the same double.
   */
  @Test
  void exactSumIsCorrectlyRoundedAndIndependentOfTheOrder() {
    final Random random = new Random(13453);
    for (int round = 0; round < 2_000; round++) {
      final List<Double> terms = new ArrayList<>();
      final int count = 1 + random.nextInt(8);
      for (int i = 0; i < count; i++)
        terms.add(Math.scalb(random.nextDouble() - 0.25, -random.nextInt(60)));

      BigDecimal exact = BigDecimal.ZERO;
      for (final double t : terms)
        exact = exact.add(new BigDecimal(t));

      final double first = exactSum(terms);
      assertThat(first).isEqualTo(exact.doubleValue());
      Collections.shuffle(terms, random);
      assertThat(exactSum(terms)).isEqualTo(first);
    }

    // The case of the review: summed left to right in double, the two orders give different doubles
    final double tiny = Math.scalb(1.0, -53);
    final double small = Math.scalb(1.0, -24);
    assertThat(exactSum(List.of(1.0, small, tiny, tiny))).isEqualTo(exactSum(List.of(tiny, tiny, small, 1.0)));
    assertThat(exactSum(List.of(1.0, small, tiny, tiny))).isEqualTo(1.0 + small + 2 * tiny);
  }

  @Test
  void exactSumOfNonFiniteTermsIsTheirPlainSum() {
    assertThat(exactSum(List.of())).isEqualTo(0.0);
    assertThat(exactSum(List.of(1.0, Double.POSITIVE_INFINITY, 2.0))).isEqualTo(Double.POSITIVE_INFINITY);
    assertThat(exactSum(List.of(Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY))).isNaN();
    assertThat(exactSum(List.of(1.0, Double.NaN))).isNaN();
  }

  private static double exactSum(final List<Double> terms) {
    final SQLFunctionVectorFuse.ExactSum sum = new SQLFunctionVectorFuse.ExactSum();
    for (final double t : terms)
      sum.add(t);
    return sum.sum();
  }

  private List<RID> createTiedDocs(final int count) {
    database.getSchema().createDocumentType("PermTied");
    final List<RID> rids = new ArrayList<>();
    database.transaction(() -> {
      for (int i = 0; i < count; i++) {
        final MutableDocument doc = database.newDocument("PermTied");
        doc.set("n", i);
        doc.save();
        rids.add(doc.getIdentity());
      }
    });
    return rids;
  }

  @SafeVarargs
  private void fuse(final String options, final List<RID> ranked, final List<Float> scores,
      final List<Map<String, Object>>... sources) {
    final StringBuilder sql = new StringBuilder("SELECT @rid AS rid, score FROM (SELECT expand(`vector.fuse`(");
    final Map<String, Object> params = new HashMap<>();
    for (int i = 0; i < sources.length; i++) {
      sql.append(":s").append(i).append(", ");
      params.put("s" + i, sources[i]);
    }
    sql.append(options).append(")))");
    try (final ResultSet rs = database.query("sql", sql.toString(), params)) {
      while (rs.hasNext()) {
        final Result row = rs.next();
        ranked.add((RID) row.getProperty("rid"));
        scores.add(((Number) row.getProperty("score")).floatValue());
      }
    }
  }

  private static List<Map<String, Object>> rows(final RID... rids) {
    final List<Map<String, Object>> out = new ArrayList<>();
    for (final RID rid : rids) {
      final Map<String, Object> m = new HashMap<>();
      m.put("@rid", rid);
      out.add(m);
    }
    return out;
  }

  private static List<Map<String, Object>> scored(final Object... ridScorePairs) {
    final List<Map<String, Object>> out = new ArrayList<>();
    for (int i = 0; i < ridScorePairs.length; i += 2) {
      final Map<String, Object> m = new HashMap<>();
      m.put("@rid", ridScorePairs[i]);
      m.put("score", ridScorePairs[i + 1]);
      out.add(m);
    }
    return out;
  }

  @Test
  void limitOptionCapsResults() {
    buildSchema();
    final RID[] rids = seedFixture();

    final ResultSet rs = database.query("sql", """
        SELECT expand(`vector.fuse`(
            `vector.neighbors`(?, ?, ?),
            `vector.sparseNeighbors`(?, ?, ?, ?),
            { fusion: 'RRF', limit: 2 }
        ))""",
        DENSE_IDX, new float[] { 1.0f, 0.0f, 0.0f }, 5,
        SPARSE_IDX, new int[] { 1 }, new float[] { 1.0f }, 5);

    final List<RID> ranked = new ArrayList<>();
    while (rs.hasNext())
      ranked.add((RID) rs.next().getProperty("@rid"));

    assertThat(ranked).hasSizeLessThanOrEqualTo(2);
    assertThat(ranked.get(0)).isEqualTo(rids[0]);
  }
}
