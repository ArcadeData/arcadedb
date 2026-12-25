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
import com.arcadedb.exception.CommandSQLParsingException;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.Type;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.within;

/**
 * The documented scoring contracts of the functions that compose a ranked source: the {@code vector.fuse} DBSF and LINEAR
 * formulas, the {@code vector.recommend} query {@code mean(positives) - mean(negatives)}, the {@code vector.discover} per-pair
 * margin sum, the {@code vector.rerank} stable top-k, and the option bounds each function documents as accepted.
 */
class VectorComposeFunctionContractTest extends TestHelper {
  private static final String TYPE = "ComposeDoc";
  private static final String IDX  = "ComposeDoc[embedding]";

  private void buildSchema() {
    database.transaction(() -> {
      final DocumentType t = database.getSchema().createDocumentType(TYPE);
      t.createProperty("embedding", Type.ARRAY_OF_FLOATS);
      database.getSchema().buildTypeIndex(TYPE, new String[] { "embedding" }).withLSMVectorType().withDimensions(2).withSimilarity("COSINE")
          .create();
    });
  }

  private RID doc(final String name, final float... embedding) {
    final MutableDocument d = database.newDocument(TYPE);
    d.set("name", name);
    d.set("embedding", embedding);
    d.save();
    return d.getIdentity();
  }

  private List<Result> query(final String sql, final Map<String, Object> params) {
    final List<Result> out = new ArrayList<>();
    try (final ResultSet rs = database.query("sql", sql, params)) {
      while (rs.hasNext())
        out.add(rs.next());
    }
    return out;
  }

  private static List<String> names(final List<Result> rows) {
    final List<String> out = new ArrayList<>(rows.size());
    for (final Result r : rows)
      out.add(r.getProperty("name"));
    return out;
  }

  private static Map<String, Object> row(final RID rid, final double score) {
    final Map<String, Object> m = new HashMap<>();
    m.put("@rid", rid);
    m.put("score", score);
    return m;
  }

  /** Qdrant DBSF: each score clipped to [mean - 3 sigma, mean + 3 sigma] (population sigma), mapped to [0, 1], weighted, summed. */
  private static double dbsf(final double score, final double... sourceScores) {
    double sum = 0.0;
    for (final double s : sourceScores)
      sum += s;
    final double mean = sum / sourceScores.length;
    double sq = 0.0;
    for (final double s : sourceScores)
      sq += (s - mean) * (s - mean);
    final double sigma = Math.sqrt(sq / sourceScores.length);
    final double lo = mean - 3.0 * sigma;
    final double hi = mean + 3.0 * sigma;
    return (Math.max(lo, Math.min(hi, score)) - lo) / (hi - lo);
  }

  @Test
  void fuseDbsfScoresEveryRowByTheClippedBandOfItsSource() {
    buildSchema();
    final RID[] r = new RID[13];
    database.transaction(() -> {
      for (int i = 0; i < r.length; i++)
        r[i] = doc("d" + i, 1.0f, i);
    });
    // Source 0: three spread scores. Source 1: eleven scores, ten at 0 and one outlier at 10, far enough out (9.09 against
    // 3 sigma = 8.62) that it is clipped to the top of the band
    final List<Map<String, Object>> s0 = List.of(row(r[0], 1.0), row(r[1], 0.5), row(r[2], 0.0));
    final List<Map<String, Object>> s1 = new ArrayList<>();
    final double[] s1Scores = new double[11];
    s1.add(row(r[2], 10.0));
    s1Scores[0] = 10.0;
    for (int i = 3; i < 13; i++)
      s1.add(row(r[i], 0.0));

    final List<Result> rows = query("SELECT @rid AS rid, score FROM (SELECT expand(`vector.fuse`(:s0, :s1, {fusion: 'DBSF', weights: [1.0, 2.0]})))",
        Map.of("s0", s0, "s1", s1));
    final Map<RID, Float> got = new HashMap<>();
    for (final Result row : rows)
      got.put(row.getProperty("rid"), ((Number) row.getProperty("score")).floatValue());

    assertThat(got).hasSize(13);
    // the clipped outlier maps to exactly the top of its band: 1.0
    assertThat(dbsf(10.0, s1Scores)).isEqualTo(1.0);
    assertThat(got.get(r[0])).isCloseTo((float) dbsf(1.0, 1.0, 0.5, 0.0), within(1e-6f));
    assertThat(got.get(r[1])).isCloseTo((float) dbsf(0.5, 1.0, 0.5, 0.0), within(1e-6f));
    assertThat(got.get(r[2])).isCloseTo((float) (dbsf(0.0, 1.0, 0.5, 0.0) + 2.0 * 1.0), within(1e-6f));
    assertThat(got.get(r[12])).isCloseTo((float) (2.0 * dbsf(0.0, s1Scores)), within(1e-6f));
    // and the rows come best first
    assertThat((RID) rows.getFirst().getProperty("rid")).isEqualTo(r[2]);
  }

  @Test
  void fuseLinearScoresASingleValueSourceAsOne() {
    buildSchema();
    final RID[] r = new RID[3];
    database.transaction(() -> {
      for (int i = 0; i < r.length; i++)
        r[i] = doc("d" + i, 1.0f, i);
    });
    // Source 1 has one distinct score: min = max, every row of it normalizes to 1, not to 0 or NaN
    final List<Result> rows = query("SELECT @rid AS rid, score FROM (SELECT expand(`vector.fuse`(:s0, :s1, {fusion: 'LINEAR', weights: [1.0, 0.5]})))",
        Map.of("s0", List.of(row(r[0], 4.0), row(r[1], 2.0), row(r[2], 0.0)), "s1", List.of(row(r[2], 7.0), row(r[1], 7.0))));
    final Map<RID, Float> got = new HashMap<>();
    for (final Result row : rows)
      got.put(row.getProperty("rid"), ((Number) row.getProperty("score")).floatValue());
    assertThat(got.get(r[0])).isCloseTo(1.0f, within(1e-6f));
    assertThat(got.get(r[1])).isCloseTo(0.5f + 0.5f, within(1e-6f));
    assertThat(got.get(r[2])).isCloseTo(0.0f + 0.5f, within(1e-6f));
  }

  @Test
  void fuseScoreStrategiesRefuseASourceWithoutScores() {
    buildSchema();
    final RID[] r = new RID[2];
    database.transaction(() -> {
      r[0] = doc("a", 1.0f, 0.0f);
      r[1] = doc("b", 0.0f, 1.0f);
    });
    final Map<String, Object> bare = new HashMap<>();
    bare.put("@rid", r[1]);
    for (final String strategy : new String[] { "LINEAR", "DBSF" })
      assertThatThrownBy(() -> query("SELECT expand(`vector.fuse`(:s0, :s1, {fusion: '" + strategy + "'}))",
          Map.of("s0", List.of(row(r[0], 1.0)), "s1", List.of(bare))))
          .as(strategy).isInstanceOf(CommandSQLParsingException.class).hasMessageContaining("requires a numeric score");
  }

  @Test
  void recommendSearchesAwayFromTheNegatives() {
    buildSchema();
    final RID[] ex = new RID[2];
    database.transaction(() -> {
      ex[0] = doc("positive", 1.0f, 0.0f);
      ex[1] = doc("negative", 0.6f, 0.8f);
      doc("away", 0.0f, -1.0f);   // cosine 0.894 with positive - negative = (0.4, -0.8)
      doc("toward", 0.0f, 1.0f);  // cosine 0.447 with positive + negative = (1.6, 0.8), -0.894 with the documented query
      doc("side", 1.0f, 0.1f);
    });
    final List<Result> rows = query(
        "SELECT name FROM (SELECT expand(`vector.recommend`('" + IDX + "', :pos, :neg, 3)))", Map.of("pos", List.of(ex[0]), "neg", List.of(ex[1])));
    assertThat(names(rows)).containsExactly("away", "side", "toward");
  }

  @Test
  void recommendSubtractsTheMeansOfTheExampleSets() {
    buildSchema();
    final RID[] ex = new RID[3];
    database.transaction(() -> {
      ex[0] = doc("positive1", 1.0f, 0.0f);
      ex[1] = doc("positive2", 0.0f, 1.0f);
      ex[2] = doc("negative", 0.6f, 0.0f);
      doc("mean", -0.2f, 1.0f); // the direction of mean(positives) - mean(negatives) = (-0.1, 0.5)
      doc("sum", 1.0f, 1.4f);   // the direction of a query built on sums instead of means, (1.4, 2.0)
    });
    final List<Result> rows = query("SELECT name FROM (SELECT expand(`vector.recommend`('" + IDX + "', :pos, :neg, 1)))",
        Map.of("pos", List.of(ex[0], ex[1]), "neg", List.of(ex[2])));
    assertThat(names(rows)).containsExactly("mean");
  }

  @Test
  void discoverRanksByThePairMarginSum() {
    buildSchema();
    final RID[] ex = new RID[2];
    database.transaction(() -> {
      // the positive is not unit length, so the candidate search (seed pos - neg = (2, -1)) ranks "a" ahead of "e": only the
      // discovery score puts "e" first
      ex[0] = doc("pos", 2.0f, 0.0f);
      ex[1] = doc("neg", 0.0f, 1.0f);
      doc("c", 0.1f, 1.0f);
      doc("a", 1.0f, 0.2f);
      doc("d", -1.0f, 0.0f);
      doc("e", 0.2f, -1.0f);
      doc("b", 0.5f, 0.5f);
    });
    final List<Result> rows = query("SELECT name, score FROM (SELECT expand(`vector.discover`('" + IDX + "', [[:p, :n]], 5)))",
        Map.of("p", ex[0], "n", ex[1]));
    assertThat(names(rows)).containsExactly("e", "a", "b", "c", "d");
    // score(c) = cos(c, pos) - cos(c, neg)
    final double na = Math.sqrt(1.04);
    final double nc = Math.sqrt(1.01);
    final double[] expected = { 0.2 / na + 1.0 / na, 1.0 / na - 0.2 / na, 0.0, 0.1 / nc - 1.0 / nc, -1.0 };
    for (int i = 0; i < expected.length; i++)
      assertThat(((Number) rows.get(i).getProperty("score")).doubleValue()).as(rows.get(i).<String>getProperty("name"))
          .isCloseTo(expected[i], within(1e-4));
  }

  @Test
  void discoverAcceptsTheBoundaryOfItsOverfetchOptions() {
    buildSchema();
    final RID[] ex = new RID[2];
    database.transaction(() -> {
      ex[0] = doc("pos", 1.0f, 0.0f);
      ex[1] = doc("neg", 0.0f, 1.0f);
      doc("a", 1.0f, 0.2f);
    });
    final Map<String, Object> params = Map.of("p", ex[0], "n", ex[1]);
    // overfetch 1 is the smallest factor, and k * overfetch equal to the 100,000 cap is within it
    assertThat(names(query("SELECT name FROM (SELECT expand(`vector.discover`('" + IDX + "', [[:p, :n]], 1, {overfetch: 1})))", params)))
        .containsExactly("a");
    assertThat(names(query("SELECT name FROM (SELECT expand(`vector.discover`('" + IDX + "', [[:p, :n]], 100, {overfetch: 1000})))", params)))
        .containsExactly("a");
    assertThatThrownBy(() -> query("SELECT expand(`vector.discover`('" + IDX + "', [[:p, :n]], 100, {overfetch: 1001}))", params))
        .isInstanceOf(CommandSQLParsingException.class).hasMessageContaining("overfetch budget exceeded");
  }

  @Test
  void rerankKeepsTheFirstOfEqualScoresAndAnswersNothingForKZero() {
    buildSchema();
    final RID[] r = new RID[3];
    database.transaction(() -> {
      r[0] = doc("first", 1.0f, 0.0f);
      r[1] = doc("second", 2.0f, 0.0f); // the same direction: the same cosine to the query
      r[2] = doc("other", 0.0f, 1.0f);
    });
    final Map<String, Object> params = Map.of("src", List.of(row(r[0], 0.1), row(r[1], 0.2), row(r[2], 0.3)), "q", new float[] { 1.0f, 0.0f });
    // the survivors and their order are those of a stable sort by descending score
    assertThat(names(query("SELECT name FROM (SELECT expand(`vector.rerank`(:src, :q, 'embedding', 1)))", params))).containsExactly("first");
    assertThat(names(query("SELECT name FROM (SELECT expand(`vector.rerank`(:src, :q, 'embedding', 2)))", params)))
        .containsExactly("first", "second");
    assertThat(query("SELECT expand(`vector.rerank`(:src, :q, 'embedding', 0))", params)).isEmpty();
  }

  @Test
  void mmrAcceptsBothEndsOfTheLambdaRange() {
    buildSchema();
    final RID[] r = new RID[3];
    database.transaction(() -> {
      r[0] = doc("best", 1.0f, 0.0f);
      r[1] = doc("twin", 1.0f, 0.01f);
      r[2] = doc("far", 0.0f, 1.0f);
    });
    final Map<String, Object> params = Map.of("src", List.of(row(r[0], 0.9), row(r[1], 0.8), row(r[2], 0.1)));
    // lambda 1 is relevance only: the top-k by score
    assertThat(names(query("SELECT name FROM (SELECT expand(`vector.mmr`(:src, 'embedding', {lambda: 1.0, k: 2})))", params)))
        .containsExactly("best", "twin");
    // lambda 0 is diversity only after the seed pick: the near-duplicate of the seed comes last
    assertThat(names(query("SELECT name FROM (SELECT expand(`vector.mmr`(:src, 'embedding', {lambda: 0.0, k: 2})))", params)))
        .containsExactly("best", "far");
  }

  @Test
  void boostRefusesABoostEntryThatIsNotAFieldAndANumericWeight() {
    buildSchema();
    final RID[] r = new RID[1];
    database.transaction(() -> r[0] = doc("a", 1.0f, 0.0f));
    final Map<String, Object> params = Map.of("src", List.of(row(r[0], 0.5)));
    assertThatThrownBy(() -> query("SELECT expand(`vector.boost`(:src, {boosts: [{field: 'pop', weight: 'high'}]}))", params))
        .isInstanceOf(CommandSQLParsingException.class).hasMessageContaining("weight must be a number");
    assertThatThrownBy(() -> query("SELECT expand(`vector.boost`(:src, {boosts: ['pop']}))", params))
        .isInstanceOf(CommandSQLParsingException.class).hasMessageContaining("must be a map");
  }
}
