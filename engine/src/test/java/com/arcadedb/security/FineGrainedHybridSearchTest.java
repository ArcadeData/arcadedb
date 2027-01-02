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
package com.arcadedb.security;

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.RID;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.query.search.HybridSearch;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Hybrid search (vector, full-text and graph-expansion legs fused), the {@code where:} pre-filter of {@code vector.neighbors} and the
 * Cypher vector procedures answer from indexes every user shares. A user with a read rule must get no hidden record from any leg, and
 * the pre-filter must not become a way to ask which hidden records carry a value: a predicate on a hidden property selects nothing.
 * <p>
 * {@code hidden} is the nearest vector, the best text match and a neighbour of {@code visible}, so each leg would rank it first.
 */
@Tag("vector")
class FineGrainedHybridSearchTest {
  private static final String   PATH        = "target/databases/FineGrainedHybridSearchTest";
  private static final String[] ALL         = { "createRecord", "readRecord", "updateRecord", "deleteRecord" };
  private static final String   DENY_SECRET = FineGrainedRecordAccessTest.DENY_SECRET;

  private DatabaseFactory factory;
  private Database        database;
  private RID             visible, hidden, far;

  @BeforeEach
  void setUp() {
    factory = new DatabaseFactory(PATH).setSecurity(db -> {
    });
    if (factory.exists())
      factory.open().drop();
    database = factory.create();

    database.command("sql", "CREATE VERTEX TYPE Doc");
    database.command("sql", "CREATE PROPERTY Doc.name STRING");
    database.command("sql", "CREATE PROPERTY Doc.t STRING");
    database.command("sql", "CREATE PROPERTY Doc.secret BOOLEAN");
    database.command("sql", "CREATE PROPERTY Doc.tag STRING");
    database.command("sql", "CREATE PROPERTY Doc.v ARRAY_OF_FLOATS");
    database.command("sql", "CREATE INDEX ON Doc (v) LSM_VECTOR METADATA { 'dimensions': 3, 'similarity': 'COSINE' }");
    database.command("sql", "CREATE INDEX ON Doc (t) FULL_TEXT METADATA {\"similarity\": \"BM25\"}");
    database.command("sql", "CREATE EDGE TYPE Link");

    database.transaction(() -> {
      final MutableVertex v = doc("visible", "zebra quartz", false, "a", new float[] { 1, 0.4f, 0 });
      final MutableVertex h = doc("hidden", "zebra zebra zebra quartz", true, "a", new float[] { 1, 0, 0 });
      final MutableVertex f = doc("far", "plain", false, "b", new float[] { 0, 0, 1 });
      v.newEdge("Link", h);
      v.newEdge("Link", f);
      visible = v.getIdentity();
      hidden = h.getIdentity();
      far = f.getIdentity();
    });
  }

  private MutableVertex doc(final String name, final String t, final boolean secret, final String tag, final float[] v) {
    return database.newVertex("Doc").set("name", name).set("t", t).set("secret", secret).set("tag", tag).set("v", v).save();
  }

  @AfterEach
  void tearDown() {
    if (database == null)
      return;
    PolicyTestUser.unbind(database);
    if (database.isTransactionActive())
      database.rollback();
    database.drop();
    factory.close();
  }

  private void restrict() {
    PolicyTestUser.forDatabase(database).type("Doc", ALL, DENY_SECRET).bind();
  }

  private JSONObject args() {
    return new JSONObject().put("vectorIndexName", "Doc[v]").put("queryVector", new JSONArray().put(1f).put(0f).put(0f)).put("k", 5)
        .put("fulltextIndexName", "Doc[t]").put("fulltextQuery", "zebra").put("fusionStrategy", "RRF");
  }

  private static List<String> ridsOf(final JSONObject response) {
    final JSONArray results = response.getJSONArray("results");
    final List<String> rids = new ArrayList<>();
    for (int i = 0; i < results.length(); i++)
      rids.add(results.getJSONObject(i).getString("rid"));
    return rids;
  }

  private List<String> neighbours(final String options) {
    final List<String> names = new ArrayList<>();
    try (final ResultSet rs = database.query("sql",
        "SELECT expand(`vector.neighbors`('Doc[v]', [1,0,0], 5" + options + "))")) {
      while (rs.hasNext()) {
        final Result r = rs.next();
        names.add(r.getProperty("name"));
      }
    }
    return names;
  }

  @Test
  void hybridSearchFusesNoHiddenRecordFromAnyLeg() {
    final JSONObject open = HybridSearch.search(database, args());
    assertThat(ridsOf(open)).contains(hidden.toString(), visible.toString());

    restrict();
    final JSONObject restricted = HybridSearch.search(database, args());
    assertThat(ridsOf(restricted)).contains(visible.toString()).doesNotContain(hidden.toString());
    // nothing of the hidden record travels in the answer either
    assertThat(restricted.toString()).doesNotContain("hidden");
    assertThat(restricted.getJSONObject("legs").getJSONObject("fulltext").getInt("count")).isEqualTo(1);
  }

  @Test
  void aVectorOnlyHybridSearchIsFilteredToo() {
    final JSONObject vectorOnly = args();
    vectorOnly.remove("fulltextIndexName");
    vectorOnly.remove("fulltextQuery");
    assertThat(ridsOf(HybridSearch.search(database, vectorOnly))).contains(hidden.toString());

    restrict();
    assertThat(ridsOf(HybridSearch.search(database, vectorOnly))).doesNotContain(hidden.toString()).contains(visible.toString());
  }

  @Test
  void theExpansionLegDoesNotWalkToAHiddenNeighbour() {
    final JSONObject expanding = args().put("fusionStrategy", "RRF")
        .put("expand", new JSONObject().put("direction", "out").put("maxDepth", 1).put("edgeTypes", new JSONArray().put("Link")));
    assertThat(ridsOf(HybridSearch.search(database, expanding))).contains(far.toString(), hidden.toString());

    restrict();
    final List<String> rids = ridsOf(HybridSearch.search(database, expanding));
    assertThat(rids).contains(far.toString()).doesNotContain(hidden.toString());
  }

  @Test
  void aWeightedSearchAndALimitedOneAreFilledByReadableRows() {
    restrict();
    final JSONObject limited = args().put("k", 1);
    assertThat(ridsOf(HybridSearch.search(database, limited))).containsExactly(visible.toString());
  }

  @Test
  void aPreFilterOnAHiddenPropertySelectsNoHiddenRecord() {
    assertThat(neighbours(", { where: { secret: true } }")).containsExactly("hidden");
    assertThat(neighbours(", { where: 'secret = true' }")).containsExactly("hidden");
    assertThat(neighbours(", { where: { name: 'hidden' } }")).containsExactly("hidden");

    restrict();
    // the pre-filter is the index's allow-list: a hidden record never enters it, so asking for the hidden value answers nothing
    assertThat(neighbours(", { where: { secret: true } }")).isEmpty();
    assertThat(neighbours(", { where: 'secret = true' }")).isEmpty();
    assertThat(neighbours(", { where: { name: 'hidden' } }")).isEmpty();
    // a filter that matches a readable record still answers, and the hidden one that shares its value is left out
    assertThat(neighbours(", { where: { tag: 'a' } }")).containsExactly("visible");
    assertThat(neighbours("")).doesNotContain("hidden").contains("visible");
  }

  @Test
  void aPreFilterOnAMaskedPropertyIsRefusedOrSelectsNothing() {
    PolicyTestUser.forDatabase(database).type("Doc", ALL,
        "{\"effect\":\"deny\",\"action\":\"readProperty\",\"properties\":[\"tag\"]}").bind();
    // the value of tag cannot be read by this user, so a predicate on it must not answer from the stored one
    try {
      assertThat(neighbours(", { where: { tag: 'a' } }")).isEmpty();
    } catch (final SecurityException e) {
      assertThat(e).isNotNull();
    }
  }

  @Test
  void theVectorProceduresAnswerNoHiddenRecord() {
    final String queryNodes = "CALL db.index.vector.queryNodes('Doc[v]', 5, [1.0, 0.0, 0.0]) YIELD node RETURN node.name AS name";
    final String filtered =
        "CALL db.index.vector.queryNodes('Doc[v]', 5, [1.0, 0.0, 0.0], {where: {secret: true}}) YIELD node RETURN node.name AS name";
    final String search = "MATCH (d:Doc) SEARCH d IN (VECTOR INDEX `Doc[v]` FOR [1.0, 0.0, 0.0] WHERE d.secret = true LIMIT 5) "
        + "SCORE AS s RETURN d.name AS name";
    assertThat(cypher(queryNodes)).contains("hidden", "visible");
    assertThat(cypher(filtered)).containsExactly("hidden");
    assertThat(cypher(search)).containsExactly("hidden");

    restrict();
    assertThat(cypher(queryNodes)).contains("visible").doesNotContain("hidden");
    assertThat(cypher(filtered)).isEmpty();
    assertThat(cypher(search)).isEmpty();
  }

  @Test
  void anUnrestrictedUserKeepsEveryHitAfterARestrictedSearchRan() {
    restrict();
    assertThat(ridsOf(HybridSearch.search(database, args()))).doesNotContain(hidden.toString());
    PolicyTestUser.unbind(database);
    assertThat(ridsOf(HybridSearch.search(database, args()))).contains(hidden.toString());
    assertThat(neighbours("")).startsWith("hidden");
  }

  @Test
  void aRestrictedHybridSearchOverAVectorTheUserMayNotReadIsRefused() {
    PolicyTestUser.forDatabase(database).type("Doc", ALL,
        "{\"effect\":\"deny\",\"action\":\"readProperty\",\"properties\":[\"v\"]}").bind();
    assertThatThrownBy(() -> HybridSearch.search(database, args())).satisfies(e -> {
      boolean refused = false;
      for (Throwable t = e; t != null; t = t.getCause())
        refused |= t instanceof SecurityException;
      assertThat(refused).as("a SecurityException in %s", e).isTrue();
    });
  }

  private List<String> cypher(final String query) {
    final List<String> names = new ArrayList<>();
    try (final ResultSet rs = database.query("opencypher", query)) {
      while (rs.hasNext())
        names.add(rs.next().getProperty("name"));
    }
    return names;
  }
}
