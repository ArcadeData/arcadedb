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
package com.arcadedb.e2e;

import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

import static com.arcadedb.e2e.FineGrainedAcl.denyRecordsWhere;
import static com.arcadedb.e2e.FineGrainedAcl.typeEntry;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * The retrieval and analytics features read shared structures built over the stored records: a vector index, a full-text index, a
 * COLUMNAR dictionary and a graph analytical view. A member whose group hides {@code Doc} and {@code Node} records with
 * {@code secret = true} must get, through every HTTP surface that reaches them, the answer the visible records alone would give.
 * <p>
 * The hidden {@code Doc} is the best hit of every leg (nearest vector, best text match, a neighbour of the visible one), so a
 * search that cuts to its limit before the rules apply would answer nothing. Root's answer to the same request is the control: it
 * must carry the hidden record, or the test proves nothing.
 */
class FineGrainedAccessControlSearchIT extends ArcadeContainerTemplate {
  private static final String DATABASE = "fgacsearch";
  private static final String GROUP    = "fgacSearchAnalyst";
  private static final String USER     = "fgac-search-analyst";
  private static final String PASSWORD = "fgacSearchPassword1";
  private static final String AUTH     = FineGrainedAcl.basic(USER, PASSWORD);

  private static FineGrainedAcl acl;

  @BeforeAll
  static void createRestrictedMember() {
    acl = new FineGrainedAcl(ARCADE.getHost(), ARCADE.getMappedPort(2480));
    acl.createDatabase(DATABASE);
    acl.rootCommand(DATABASE, "sqlscript", """
        CREATE VERTEX TYPE Doc;
        CREATE PROPERTY Doc.name STRING;
        CREATE PROPERTY Doc.t STRING;
        CREATE PROPERTY Doc.secret BOOLEAN;
        CREATE PROPERTY Doc.tag STRING;
        CREATE PROPERTY Doc.brand STRING;
        CREATE PROPERTY Doc.v ARRAY_OF_FLOATS;
        CREATE INDEX ON Doc (v) LSM_VECTOR METADATA { 'dimensions': 3, 'similarity': 'COSINE' };
        CREATE INDEX ON Doc (t) FULL_TEXT METADATA {"similarity": "BM25"};
        CREATE INDEX ON Doc (brand) COLUMNAR;
        CREATE EDGE TYPE Link;
        CREATE VERTEX Doc SET name = 'visible', t = 'zebra quartz', secret = false, tag = 'a', brand = 'a', v = [1, 0.4, 0];
        CREATE VERTEX Doc SET name = 'hidden', t = 'zebra zebra zebra quartz', secret = true, tag = 'a', brand = 'a', v = [1, 0, 0];
        CREATE VERTEX Doc SET name = 'far', t = 'plain', secret = false, tag = 'b', brand = 'b', v = [0, 0, 1];
        CREATE VERTEX Doc SET name = 'ghost', t = 'ghost', secret = true, tag = 'c', brand = 'zzz', v = [0, 1, 0];
        CREATE EDGE Link FROM (SELECT FROM Doc WHERE name = 'visible') TO (SELECT FROM Doc WHERE name = 'hidden');
        CREATE EDGE Link FROM (SELECT FROM Doc WHERE name = 'visible') TO (SELECT FROM Doc WHERE name = 'far');
        CREATE VERTEX TYPE Node;
        CREATE PROPERTY Node.name STRING;
        CREATE PROPERTY Node.secret BOOLEAN;
        CREATE EDGE TYPE Road;
        CREATE VERTEX Node SET name = 'a', secret = false;
        CREATE VERTEX Node SET name = 'b', secret = false;
        CREATE VERTEX Node SET name = 'h', secret = true;
        CREATE VERTEX Node SET name = 'c', secret = false;
        CREATE EDGE Road FROM (SELECT FROM Node WHERE name = 'a') TO (SELECT FROM Node WHERE name = 'b');
        CREATE EDGE Road FROM (SELECT FROM Node WHERE name = 'b') TO (SELECT FROM Node WHERE name = 'h');
        CREATE EDGE Road FROM (SELECT FROM Node WHERE name = 'h') TO (SELECT FROM Node WHERE name = 'c');
        """);
    acl.rootCommand(DATABASE, "sql", "CREATE GRAPH ANALYTICAL VIEW roads VERTEX TYPES (Node) EDGE TYPES (Road)");
    acl.saveGroup(DATABASE, GROUP, new JSONObject().put("Doc", typeEntry(denyRecordsWhere("secret", "=", true)))
        .put("Link", typeEntry()).put("Node", typeEntry(denyRecordsWhere("secret", "=", true))).put("Road", typeEntry()));
    acl.createUser(USER, PASSWORD, DATABASE, GROUP);
  }

  @AfterAll
  static void dropRestrictedMember() {
    if (acl == null)
      return;
    acl.dropUser(USER);
    acl.deleteGroup(DATABASE, GROUP);
    acl.dropDatabase(DATABASE);
  }

  private static JSONObject post(final String path, final String auth, final JSONObject body) {
    final FineGrainedAcl.Response response = acl.send("POST", path, auth, body.toString());
    assertThat(response.status()).as(response.body()).isEqualTo(200);
    return new JSONObject(response.body());
  }

  private static List<String> sqlNames(final String auth, final String sql) {
    final FineGrainedAcl.Response response = acl.query(DATABASE, "sql", sql, auth);
    return FineGrainedAcl.names(response.result());
  }

  private static List<String> cypherNames(final String auth, final String cypher) {
    final FineGrainedAcl.Response response = acl.query(DATABASE, "opencypher", cypher, auth);
    return FineGrainedAcl.names(response.result());
  }

  /** The {@code name} of each record a search endpoint answered, read from its serialized properties. */
  private static List<String> namesOf(final JSONObject answer) {
    final JSONArray results = answer.getJSONArray("results");
    final List<String> names = new ArrayList<>();
    for (int i = 0; i < results.length(); i++)
      names.add(results.getJSONObject(i).getJSONObject("properties").getString("name"));
    return names;
  }

  // vector -------------------------------------------------------------------------------------------------------------------------

  @Test
  void theVectorSearchEndpointAnswersNoHiddenRecord() {
    final JSONObject request = new JSONObject().put("indexName", "Doc[v]").put("queryVector", new JSONArray().put(1).put(0).put(0)).put("k", 4);
    assertThat(namesOf(post("/api/v1/vector/" + DATABASE + "/search", FineGrainedAcl.ROOT_AUTH, request)))
        .contains("hidden", "ghost");

    final JSONObject restricted = post("/api/v1/vector/" + DATABASE + "/search", AUTH, request);
    assertThat(namesOf(restricted)).contains("visible").doesNotContain("hidden", "ghost");
    assertThat(restricted.toString()).doesNotContain("hidden").doesNotContain("ghost");
  }

  @Test
  void theHybridSearchEndpointFusesNoHiddenRecordFromAnyLeg() {
    final JSONObject request = new JSONObject().put("vectorIndexName", "Doc[v]").put("queryVector", new JSONArray().put(1).put(0).put(0))
        .put("k", 4).put("fulltextIndexName", "Doc[t]").put("fulltextQuery", "zebra").put("fusionStrategy", "RRF");
    assertThat(namesOf(post("/api/v1/vector/" + DATABASE + "/hybrid", FineGrainedAcl.ROOT_AUTH, request))).contains("hidden");

    final JSONObject restricted = post("/api/v1/vector/" + DATABASE + "/hybrid", AUTH, request);
    assertThat(namesOf(restricted)).contains("visible").doesNotContain("hidden", "ghost");
    assertThat(restricted.toString()).doesNotContain("\"hidden\"");

    // the graph-expansion leg walks from the visible record to its two neighbours, one of them hidden
    final JSONObject expanding = new JSONObject(request.toString()).put("expand",
        new JSONObject().put("direction", "out").put("maxDepth", 1).put("edgeTypes", new JSONArray().put("Link")));
    assertThat(namesOf(post("/api/v1/vector/" + DATABASE + "/hybrid", FineGrainedAcl.ROOT_AUTH, expanding))).contains("far", "hidden");
    assertThat(namesOf(post("/api/v1/vector/" + DATABASE + "/hybrid", AUTH, expanding))).contains("far").doesNotContain("hidden");
  }

  @Test
  void theFullTextEndpointIsFilledByReadableRowsWhateverOutranksThem() {
    final JSONObject request = new JSONObject().put("indexName", "Doc[t]").put("queryText", "zebra").put("limit", 1);
    assertThat(namesOf(post("/api/v1/vector/" + DATABASE + "/fulltext", FineGrainedAcl.ROOT_AUTH, request))).containsExactly("hidden");
    assertThat(namesOf(post("/api/v1/vector/" + DATABASE + "/fulltext", AUTH, request))).containsExactly("visible");
  }

  @Test
  void aVectorPreFilterOnAHiddenPropertySelectsNothing() {
    final String hiddenOnly = "SELECT expand(`vector.neighbors`('Doc[v]', [1,0,0], 5, { where: { secret: true } }))";
    assertThat(sqlNames(FineGrainedAcl.ROOT_AUTH, hiddenOnly)).containsExactlyInAnyOrder("hidden", "ghost");
    assertThat(sqlNames(AUTH, hiddenOnly)).isEmpty();

    final String sharedValue = "SELECT expand(`vector.neighbors`('Doc[v]', [1,0,0], 5, { where: { tag: 'a' } }))";
    assertThat(sqlNames(FineGrainedAcl.ROOT_AUTH, sharedValue)).containsExactlyInAnyOrder("visible", "hidden");
    assertThat(sqlNames(AUTH, sharedValue)).containsExactly("visible");

    final String cypher = "CALL db.index.vector.queryNodes('Doc[v]', 5, [1.0, 0.0, 0.0], {where: {secret: true}}) YIELD node "
        + "RETURN node.name AS name";
    assertThat(cypherNames(FineGrainedAcl.ROOT_AUTH, cypher)).containsExactlyInAnyOrder("hidden", "ghost");
    assertThat(cypherNames(AUTH, cypher)).isEmpty();
  }

  // full-text procedures -----------------------------------------------------------------------------------------------------------

  @Test
  void theCypherFullTextProcedureAnswersNoHiddenRecord() {
    final String all = "CALL db.index.fulltext.queryNodes('Doc[t]', 'zebra') YIELD node RETURN node.name AS name";
    final String limited = "CALL db.index.fulltext.queryNodes('Doc[t]', 'zebra', {limit: 1}) YIELD node RETURN node.name AS name";
    assertThat(cypherNames(FineGrainedAcl.ROOT_AUTH, all)).containsExactlyInAnyOrder("visible", "hidden");
    assertThat(cypherNames(AUTH, all)).containsExactly("visible");
    assertThat(cypherNames(FineGrainedAcl.ROOT_AUTH, limited)).containsExactly("hidden");
    assertThat(cypherNames(AUTH, limited)).containsExactly("visible");
  }

  // facets -------------------------------------------------------------------------------------------------------------------------

  @Test
  void facetCountsAndValuesAreThoseOfTheRecordsTheMemberMayRead() {
    assertThat(facetCounts(FineGrainedAcl.ROOT_AUTH)).containsEntry("a", 2L).containsEntry("b", 1L).containsEntry("zzz", 1L);
    assertThat(facetCounts(AUTH)).containsOnly(Map.entry("a", 1L), Map.entry("b", 1L));

    final String values = "SELECT expand(facet.searchValues('Doc', 'brand', '', 20)) ";
    final FineGrainedAcl.Response rootValues = acl.query(DATABASE, "sql", values.replace("name", "value"), FineGrainedAcl.ROOT_AUTH);
    assertThat(valuesOf(rootValues.result())).contains("a", "b", "zzz");
    final FineGrainedAcl.Response memberValues = acl.query(DATABASE, "sql", values, AUTH);
    assertThat(valuesOf(memberValues.result())).containsExactlyInAnyOrder("a", "b");
    assertThat(valuesOf(acl.query(DATABASE, "sql", "SELECT expand(facet.searchValues('Doc', 'brand', 'z', 20))", AUTH).result()))
        .isEmpty();
  }

  private static Map<String, Long> facetCounts(final String auth) {
    final FineGrainedAcl.Response response = acl.query(DATABASE, "sql", "SELECT FROM Doc FACETS b: brand TERMS TOP 100 LIMIT 0", auth);
    assertThat(response.status()).as(response.body()).isEqualTo(200);
    final JSONObject facets = new JSONObject(response.body()).getJSONObject("facets").getJSONObject("b");
    final Map<String, Long> counts = new TreeMap<>();
    final JSONArray buckets = facets.getJSONArray("buckets");
    for (int i = 0; i < buckets.length(); i++)
      counts.put(String.valueOf(buckets.getJSONObject(i).get("value")), buckets.getJSONObject(i).getLong("count"));
    return counts;
  }

  private static List<String> valuesOf(final JSONArray rows) {
    final List<String> values = new ArrayList<>(rows.length());
    for (int i = 0; i < rows.length(); i++)
      values.add(rows.getJSONObject(i).getString("value"));
    return values;
  }

  // graph analytical view ----------------------------------------------------------------------------------------------------------

  @Test
  void aGraphAnalyticalViewDoesNotJoinWhatAHiddenVertexConnects() {
    final String wcc = "CALL algo.wcc() YIELD node, componentId RETURN node.name AS name, componentId AS g";
    final Map<String, Integer> everyone = componentSizes(FineGrainedAcl.ROOT_AUTH, wcc);
    assertThat(everyone).containsEntry("a", 4).containsEntry("c", 4);

    // h is hidden: it connects nothing, however the view was built
    final Map<String, Integer> member = componentSizes(AUTH, wcc);
    assertThat(member).containsEntry("a", 2).containsEntry("b", 2).containsEntry("c", 1).doesNotContainKey("h");
    assertThat(cypherNames(AUTH, "MATCH (n:Node {name: 'b'})-[:Road]->(m) RETURN m.name AS name")).isEmpty();
    assertThat(cypherNames(FineGrainedAcl.ROOT_AUTH, "MATCH (n:Node {name: 'b'})-[:Road]->(m) RETURN m.name AS name"))
        .containsExactly("h");
  }

  private static Map<String, Integer> componentSizes(final String auth, final String cypher) {
    final JSONArray rows = acl.query(DATABASE, "opencypher", cypher, auth).result();
    final Map<Object, Integer> sizes = new HashMap<>();
    final Map<String, Object> ids = new TreeMap<>();
    for (int i = 0; i < rows.length(); i++) {
      final JSONObject row = rows.getJSONObject(i);
      ids.put(row.getString("name"), row.get("g"));
      sizes.merge(row.get("g"), 1, Integer::sum);
    }
    final Map<String, Integer> out = new TreeMap<>();
    ids.forEach((name, id) -> out.put(name, sizes.get(id)));
    return out;
  }
}
