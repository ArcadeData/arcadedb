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
package com.arcadedb.index.fulltext;

import com.arcadedb.TestHelper;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.within;

/**
 * Issue #14746: a BM25 search inside a transaction counted df over the transaction's postings but took N and the average document
 * length from the committed corpus counters, which move only at commit. df could exceed N, the idf went negative and the ranking
 * inverted until the commit. Inside a transaction the scores and EXPLAIN must be those of the same data after the commit.
 */
class Issue14746FullTextBm25TransactionStatsTest extends TestHelper {
  private static final double TOLERANCE = 1e-5;

  @Test
  void insertsInATransactionScoreAsAfterTheCommit() {
    for (final int buckets : new int[] { 1, 3 }) {
      final String type = createType(buckets, "gamma");
      final List<Object> order = assertInTransactionEqualsCommitted(type, "alpha",
          "INSERT INTO " + type + " SET id = 1, text = 'alpha alpha'",
          "INSERT INTO " + type + " SET id = 2, text = 'alpha gamma'");
      assertThat(order).as("%d buckets", buckets).containsExactly(1, 2);
    }
  }

  @Test
  void insertsIntoAnEmptyTypeScoreAsAfterTheCommit() {
    for (final int buckets : new int[] { 1, 3 }) {
      final String type = createType(buckets);
      assertInTransactionEqualsCommitted(type, "alpha",
          "INSERT INTO " + type + " SET id = 1, text = 'alpha alpha'",
          "INSERT INTO " + type + " SET id = 2, text = 'alpha gamma delta epsilon'");
    }
  }

  @Test
  void deletesInATransactionScoreAsAfterTheCommit() {
    for (final int buckets : new int[] { 1, 3 }) {
      final String type = createType(buckets, "gamma", "alpha alpha", "alpha gamma", "alpha beta beta beta", "delta delta");
      assertInTransactionEqualsCommitted(type, "alpha",
          "DELETE FROM " + type + " WHERE id = 0",
          "DELETE FROM " + type + " WHERE id = 3",
          "DELETE FROM " + type + " WHERE id = 4");
    }
  }

  @Test
  void updatesInATransactionScoreAsAfterTheCommit() {
    for (final int buckets : new int[] { 1, 3 }) {
      final String type = createType(buckets, "gamma", "alpha alpha", "alpha gamma", "delta delta");
      assertInTransactionEqualsCommitted(type, "alpha",
          "UPDATE " + type + " SET text = 'alpha delta epsilon zeta eta' WHERE id = 0",
          "UPDATE " + type + " SET text = 'beta' WHERE id = 1",
          "UPDATE " + type + " SET text = 'alpha' WHERE id = 3");
    }
  }

  private String createType(final int buckets, final String... committedTexts) {
    final String type = "Doc" + buckets;
    database.command("sql", "CREATE DOCUMENT TYPE " + type + " BUCKETS " + buckets);
    database.command("sql", "CREATE PROPERTY " + type + ".text STRING");
    database.command("sql", "CREATE INDEX ON " + type + " (text) FULL_TEXT METADATA {\"similarity\": \"BM25\"}");
    database.transaction(() -> {
      for (int i = 0; i < committedTexts.length; i++)
        database.command("sql", "INSERT INTO " + type + " SET id = ?, text = ?", i, committedTexts[i]);
    });
    return type;
  }

  /**
   * Runs {@code mutations} in a transaction, scores {@code query} and explains it before the commit, then again after: both must
   * agree, and no idf may be negative.
   *
   * @return the ids in descending score order, as scored inside the transaction
   */
  private List<Object> assertInTransactionEqualsCommitted(final String type, final String query, final String... mutations) {
    database.begin();
    for (final String mutation : mutations)
      database.command("sql", mutation);
    final Map<Object, Float> inTx = new HashMap<>();
    final List<Object> order = scores(type, query, inTx);
    final JSONObject explainInTx = explain(type, query);
    database.commit();

    final Map<Object, Float> committed = new HashMap<>();
    final List<Object> committedOrder = scores(type, query, committed);
    final JSONObject explainCommitted = explain(type, query);

    assertThat(inTx.keySet()).as(type).isEqualTo(committed.keySet());
    for (final Map.Entry<Object, Float> score : committed.entrySet()) {
      assertThat(score.getValue()).as("%s committed score of id %s", type, score.getKey()).isPositive();
      assertThat(inTx.get(score.getKey())).as("%s in-transaction score of id %s", type, score.getKey())
          .isCloseTo(score.getValue(), within((float) TOLERANCE));
    }
    assertThat(order).as(type).isEqualTo(committedOrder);

    assertThat(explainInTx.getLong("totalDocs")).as(type).isEqualTo(explainCommitted.getLong("totalDocs"));
    assertThat(explainInTx.getDouble("avgDocLength")).as(type).isCloseTo(explainCommitted.getDouble("avgDocLength"), within(TOLERANCE));
    final JSONArray termsInTx = explainInTx.getJSONArray("terms");
    final JSONArray termsCommitted = explainCommitted.getJSONArray("terms");
    assertThat(termsInTx.length()).as(type).isEqualTo(termsCommitted.length());
    for (int i = 0; i < termsInTx.length(); i++) {
      final JSONObject term = termsInTx.getJSONObject(i);
      assertThat(term.getLong("df")).as(type).isEqualTo(termsCommitted.getJSONObject(i).getLong("df"));
      assertThat(term.getDouble("idf")).as(type).isGreaterThanOrEqualTo(0.0);
      assertThat(term.getDouble("idf")).as(type).isCloseTo(termsCommitted.getJSONObject(i).getDouble("idf"), within(TOLERANCE));
    }
    return order;
  }

  private List<Object> scores(final String type, final String query, final Map<Object, Float> scores) {
    final List<Object> order = new ArrayList<>();
    try (final ResultSet rs = database.query("sql",
        "SELECT id, $score AS s FROM " + type + " WHERE SEARCH_INDEX('" + type + "[text]', ?) = true ORDER BY $score DESC, id", query)) {
      while (rs.hasNext()) {
        final Result row = rs.next();
        final Object id = row.getProperty("id");
        scores.put(id, ((Number) row.getProperty("s")).floatValue());
        order.add(id);
      }
    }
    return order;
  }

  private JSONObject explain(final String type, final String query) {
    return FullTextSearch.explainScoring((TypeIndex) database.getSchema().getIndexByName(type + "[text]"), query);
  }
}
