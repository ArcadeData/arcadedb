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
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.index.columnar.FacetOracle;
import com.arcadedb.graph.olap.GraphAnalyticalViewRegistry;
import com.arcadedb.query.facet.FacetBucket;
import com.arcadedb.query.facet.FacetResult;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Facets and graph analytical views answer from structures built over the stored records: a COLUMNAR dictionary and projection, and a
 * snapshot of the adjacency. A user with a read rule must get the answer of the records the rules leave, not the stored ones: no
 * count, value or connection of a hidden record.
 * <p>
 * {@code Doc}: {@code brand} a (2 visible, 3 hidden), b (1 visible), c and zzz (hidden only). {@code Node}: {@code a -E-> b},
 * {@code b -E-> h} and {@code h -E-> c}, with {@code h} hidden, so a view holding every record joins {@code a-b} and {@code c}
 * through {@code h}.
 */
class FineGrainedAnalyticsTest {
  private static final String   PATH        = "target/databases/FineGrainedAnalyticsTest";
  private static final String[] ALL         = { "createRecord", "readRecord", "updateRecord", "deleteRecord" };
  private static final String   DENY_SECRET = FineGrainedRecordAccessTest.DENY_SECRET;

  private DatabaseFactory factory;
  private Database        database;

  @BeforeEach
  void setUp() {
    factory = new DatabaseFactory(PATH).setSecurity(db -> {
    });
    if (factory.exists())
      factory.open().drop();
    database = factory.create();

    database.command("sql", "CREATE DOCUMENT TYPE Doc");
    database.command("sql", "CREATE PROPERTY Doc.brand STRING");
    database.command("sql", "CREATE PROPERTY Doc.secret BOOLEAN");
    database.command("sql", "CREATE INDEX ON Doc (brand) COLUMNAR");
    database.command("sql", "CREATE VERTEX TYPE Node");
    database.command("sql", "CREATE PROPERTY Node.name STRING");
    database.command("sql", "CREATE PROPERTY Node.secret BOOLEAN");
    database.command("sql", "CREATE EDGE TYPE E");

    database.transaction(() -> {
      for (final String[] row : new String[][] { { "a", "false" }, { "a", "false" }, { "b", "false" }, { "a", "true" }, { "a", "true" },
          { "a", "true" }, { "c", "true" }, { "zzz", "true" } })
        database.newDocument("Doc").set("brand", row[0]).set("secret", Boolean.parseBoolean(row[1])).save();

      final MutableVertex a = node("a", false);
      final MutableVertex b = node("b", false);
      final MutableVertex h = node("h", true);
      final MutableVertex c = node("c", false);
      a.newEdge("E", b);
      b.newEdge("E", h);
      h.newEdge("E", c);
    });
    FacetOracle.awaitCaughtUp(database);
  }

  private MutableVertex node(final String name, final boolean secret) {
    return database.newVertex("Node").set("name", name).set("secret", secret).save();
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
    PolicyTestUser.forDatabase(database).type("Doc", ALL, DENY_SECRET).type("Node", ALL, DENY_SECRET).bind();
  }

  private Map<Object, Long> brandCounts(final String facetClause) {
    final Map<Object, Long> counts = new TreeMap<>();
    try (final ResultSet rs = database.query("sql", "SELECT FROM Doc FACETS " + facetClause + " LIMIT 0")) {
      final FacetResult result = rs.getFacets().get("b");
      for (final FacetBucket bucket : result.buckets())
        counts.put(String.valueOf(bucket.value()), bucket.count());
    }
    return counts;
  }

  private List<Result> searchValues(final String prefix) {
    final List<Result> rows = new ArrayList<>();
    try (final ResultSet rs = database.query("sql", "SELECT expand(facet.searchValues('Doc', 'brand', ?, 20))", prefix)) {
      while (rs.hasNext())
        rows.add(rs.next());
    }
    return rows;
  }

  @Test
  void facetCountsAreThoseOfTheRecordsTheUserMayRead() {
    assertThat(brandCounts("b: brand TERMS TOP 100")).containsEntry("a", 5L).containsEntry("b", 1L).containsEntry("c", 1L)
        .containsEntry("zzz", 1L);

    restrict();
    assertThat(brandCounts("b: brand TERMS TOP 100")).containsOnly(Map.entry("a", 2L), Map.entry("b", 1L));
    assertThat(brandCounts("b: brand TERMS INCLUDE ['a', 'c', 'zzz']")).containsEntry("a", 2L).containsEntry("c", 0L)
        .containsEntry("zzz", 0L);
  }

  @Test
  void searchValuesListsNoValueAndNoCountOfAHiddenRecord() {
    assertThat(searchValues("")).extracting(r -> r.<String>getProperty("value")).contains("a", "b", "c", "zzz");

    restrict();
    final List<Result> all = searchValues("");
    assertThat(all).extracting(r -> r.<String>getProperty("value")).containsExactlyInAnyOrder("a", "b");
    assertThat(all).filteredOn(r -> "a".equals(r.getProperty("value"))).singleElement()
        .satisfies(r -> assertThat(r.<Number>getProperty("count").longValue()).isEqualTo(2L));
    // a value only hidden records carry is not even a candidate that answers
    assertThat(searchValues("z")).isEmpty();
    assertThat(searchValues("c")).isEmpty();
  }

  @Test
  void aFacetOverAMaskedPropertyAnswersNothingAboutItsValues() {
    PolicyTestUser.forDatabase(database).type("Doc", ALL,
        "{\"effect\":\"deny\",\"action\":\"readProperty\",\"properties\":[\"brand\"]}").bind();
    boolean refused = false;
    Map<Object, Long> counts = Map.of();
    try {
      counts = brandCounts("b: brand TERMS TOP 100");
    } catch (final SecurityException e) {
      refused = true;
    }
    // refused outright, or an answer with none of the values the user may not read
    assertThat(refused || counts.isEmpty()).as("facet over a masked property answered %s", counts).isTrue();
  }

  @Test
  void aGraphAnalyticalViewIsNotUsedForAUserWithReadRulesAndAnswersTheSameAsAWalk() {
    database.command("sql", "CREATE GRAPH ANALYTICAL VIEW nodes VERTEX TYPES (Node) EDGE TYPES (E)").close();
    assertThat(GraphAnalyticalViewRegistry.get(database, "nodes").awaitReady(60, TimeUnit.SECONDS)).isTrue();

    final String wcc = "CALL algo.wcc() YIELD node, componentId RETURN node.name AS name, componentId AS g";
    final Map<String, Integer> everyone = componentSizes(wcc);
    // the view holds every record: a and b, joined to c through h
    assertThat(everyone).containsEntry("a", 4).containsEntry("c", 4);

    restrict();
    final Map<String, Integer> restricted = componentSizes(wcc);
    // h is hidden, so it connects nothing: a-b is one component and c is alone, however the view was built
    assertThat(restricted).containsEntry("a", 2).containsEntry("b", 2).containsEntry("c", 1).doesNotContainKey("h");
    assertThat(neighbours("a")).containsExactly("b");
    assertThat(neighbours("b")).isEmpty();

    PolicyTestUser.unbind(database);
    assertThat(componentSizes(wcc)).isEqualTo(everyone);
    assertThat(neighbours("b")).containsExactly("h");
    database.command("sql", "DROP GRAPH ANALYTICAL VIEW nodes").close();
  }

  private List<String> neighbours(final String name) {
    final List<String> names = new ArrayList<>();
    try (final ResultSet rs = database.query("opencypher",
        "MATCH (n:Node {name: '" + name + "'})-[:E]->(m) RETURN m.name AS name")) {
      while (rs.hasNext())
        names.add(rs.next().getProperty("name"));
    }
    return names;
  }

  private Map<String, Integer> componentSizes(final String cypher) {
    final Map<String, Object> ids = new TreeMap<>();
    try (final ResultSet rs = database.query("opencypher", cypher)) {
      while (rs.hasNext()) {
        final Result row = rs.next();
        ids.put(row.getProperty("name"), row.getProperty("g"));
      }
    }
    final Map<Object, Integer> sizes = new HashMap<>();
    ids.values().forEach(id -> sizes.merge(id, 1, Integer::sum));
    final Map<String, Integer> out = new TreeMap<>();
    ids.forEach((name, id) -> out.put(name, sizes.get(id)));
    return out;
  }
}
