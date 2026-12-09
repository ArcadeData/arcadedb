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
package com.arcadedb.query.search;

import com.arcadedb.TestHelper;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Regression for #14926: the full-text leg of a hybrid search is cut to its window of {@code 4*k} rows, as the vector leg is.
 * Off the top-k path (here a prohibited term) the full-text search answers the union of each bucket's best rows, and the leg
 * passed all of them into fusion, so the fused answer changed with the bucket count and with an equivalent rewrite of the query.
 */
class HybridSearchFullTextLegWindowTest extends TestHelper {
  private static final int K       = 2;
  private static final int MATCHES = 40;

  @Override
  protected void beginTest() {
    database.command("sql", "CREATE VERTEX TYPE Doc BUCKETS 8");
    database.command("sql", "CREATE PROPERTY Doc.i INTEGER");
    database.command("sql", "CREATE PROPERTY Doc.t STRING");
    database.command("sql", "CREATE PROPERTY Doc.v ARRAY_OF_FLOATS");
    database.command("sql", "CREATE INDEX ON Doc (v) LSM_VECTOR METADATA {dimensions: 2, similarity: 'COSINE'}");
    database.command("sql", "CREATE INDEX ON Doc (t) FULL_TEXT");

    database.transaction(() -> {
      for (int i = 0; i < MATCHES; i++)
        database.newVertex("Doc").set("i", i).set("t", "apple" + " filler".repeat(i))
            .set("v", new float[] { 0.1f + (i % 7) * 0.13f, 0.1f + (i % 5) * 0.17f }).save();
    });
  }

  @Test
  void theLegIsCutToItsWindowWhateverTheQueryShape() {
    final JSONObject plain = HybridSearch.search(database, args("apple"));
    final JSONObject general = HybridSearch.search(database, args("+apple -zzz"));

    assertThat(plain.getJSONObject("legs").getJSONObject("fulltext").getInt("count")).isEqualTo(HybridSearch.legLimit(K));
    assertThat(general.getJSONObject("legs").getJSONObject("fulltext").getInt("count")).isEqualTo(HybridSearch.legLimit(K));
    assertThat(resultsOf(general)).isEqualTo(resultsOf(plain));
  }

  /**
   * The other shape the issue reports: a logical full-text index over several types answers each type's best {@code 4*k}, so the
   * plain query, which is on the top-k path, reached fusion with twice the window.
   */
  @Test
  void theLegOverALogicalIndexOfSeveralTypesIsCutToItsWindow() {
    database.command("sql", "CREATE VERTEX TYPE Article");
    database.command("sql", "CREATE VERTEX TYPE Post");
    database.command("opencypher", "CREATE FULLTEXT INDEX docs FOR (n:Article|Post) ON EACH [n.t]");

    database.transaction(() -> {
      for (int i = 0; i < MATCHES / 2; i++) {
        database.newVertex("Article").set("t", "apple" + " filler".repeat(i)).save();
        database.newVertex("Post").set("t", "apple" + " filler".repeat(i)).save();
      }
    });

    for (final String query : new String[] { "apple", "+apple -zzz" }) {
      final JSONObject response = HybridSearch.search(database, args(query, "docs"));
      assertThat(response.getJSONObject("legs").getJSONObject("fulltext").getInt("count")).as(query)
          .isEqualTo(HybridSearch.legLimit(K));
    }
  }

  private static JSONObject args(final String fulltextQuery) {
    return args(fulltextQuery, "Doc[t]");
  }

  private static JSONObject args(final String fulltextQuery, final String fulltextIndexName) {
    return new JSONObject()
        .put("vectorIndexName", "Doc[v]")
        .put("queryVector", new JSONArray().put(1f).put(0.2f))
        .put("k", K)
        .put("fulltextIndexName", fulltextIndexName)
        .put("fulltextQuery", fulltextQuery)
        .put("fusionStrategy", "RRF");
  }

  private static List<String> resultsOf(final JSONObject response) {
    final JSONArray results = response.getJSONArray("results");
    final List<String> out = new ArrayList<>(results.length());
    for (int i = 0; i < results.length(); i++) {
      final JSONObject row = results.getJSONObject(i);
      out.add(row.getString("rid") + "=" + row.getDouble("fusedScore"));
    }
    return out;
  }
}
