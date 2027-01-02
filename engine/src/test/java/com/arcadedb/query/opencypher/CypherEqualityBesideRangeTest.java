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
package com.arcadedb.query.opencypher;

import com.arcadedb.TestHelper;
import com.arcadedb.database.Database;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.query.opencypher.paths.LegacySteps;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.EdgeType;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import com.arcadedb.schema.VertexType;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.IntPredicate;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * An equality or an {@code IN} beside a range, and several ranges (issue #16308) or equalities (issue #16410) of a relationship: the
 * index with the fewest entries for the values of the execution is read, whatever the cached plan was made for.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class CypherEqualityBesideRangeTest extends TestHelper {
  private static final int SIZE = 5_000;

  /** Nine records of ten are 'common', the others 'rare0' to 'rare4'. */
  private static String statusOf(final int i) {
    return i % 10 == 0 ? "rare" + i / 10 % 5 : "common";
  }

  private static int tsOf(final int i) {
    return i * 3_947 % SIZE;
  }

  @Override
  protected void beginTest() {
    final VertexType vertices = database.getSchema().createVertexType("N");
    final EdgeType edges = database.getSchema().createEdgeType("E");
    for (final String property : List.of("i", "ts", "code"))
      vertices.createProperty(property, Type.INTEGER);
    vertices.createProperty("status", Type.STRING);
    for (final String property : List.of("i", "ts"))
      edges.createProperty(property, Type.INTEGER);
    edges.createProperty("status", Type.STRING);
    database.transaction(() -> {
      final MutableVertex hub = database.newVertex("N").set("i", -1).set("ts", -1).set("status", "hub").set("code", -1).save();
      for (int i = 0; i < SIZE; i++) {
        final MutableVertex v = database.newVertex("N").set("i", i).set("ts", tsOf(i)).set("status", statusOf(i)).set("code", i).save();
        v.newEdge("E", hub).set("i", i).set("ts", tsOf(i)).set("status", statusOf(i)).save();
      }
    });
    edges.createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, "i");
    edges.createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, "ts");
    edges.createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, "status");
    vertices.createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, "ts");
    vertices.createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, true, "code");
  }

  private void indexStatus(final Schema.INDEX_TYPE kind) {
    database.getSchema().getType("N").createTypeIndex(kind, false, "status");
  }

  @ParameterizedTest
  @EnumSource(value = Schema.INDEX_TYPE.class, names = { "LSM_TREE", "HASH" })
  void theFewestEntriesAreReadWhateverThePlanWasMadeFor(final Schema.INDEX_TYPE kind) {
    indexStatus(kind);
    for (final String query : List.of("MATCH (n:N) WHERE n.status = $s AND n.ts >= $t RETURN n.i AS v",
        "MATCH (n:N) WHERE n.ts >= $t AND n.status IN [$s] RETURN n.i AS v ORDER BY n.i",
        "MATCH (n:N {status: $s}) WHERE n.ts >= $t RETURN n.i AS v", "MATCH (n:N {status: $s}) WHERE n.ts >= $t RETURN n.i AS v ORDER BY v"))
      for (int round = 0; round < 2; round++) {
        assertReads("N[ts]", query, "common", SIZE - 20);
        assertReads("N[status]", query, "rare3", 10);
        assertReads("N[ts]", query, "rare3", SIZE - 20);
      }
  }

  @Test
  void aScanOfARangeIsServedByANarrowerEquality() {
    // many values: the planner costs the list above the fixed share of a range closed on both sides
    indexStatus(Schema.INDEX_TYPE.LSM_TREE);
    final String list = "['none1', 'none2', 'none3', 'none4', 'none5', 'none6', 'none7', $s]";
    for (final String tail : List.of(" RETURN n.i AS v", " RETURN n.i AS v ORDER BY v", " WITH n RETURN n.i AS v")) {
      final String query = "MATCH (n:N) WHERE n.status IN " + list + " AND n.ts >= $from AND n.ts < $to" + tail;
      final Map<String, Object> narrowList = Map.of("s", "rare3", "from", 0, "to", SIZE);
      assertThat(profile(query, narrowList)).as(query).contains("NodeIndexRangeScan").contains("narrowest range: N[status]");
      assertThat(values(query, narrowList)).containsExactlyInAnyOrderElementsOf(expected(i -> statusOf(i).equals("rare3")));
      final Map<String, Object> narrowRange = Map.of("s", "common", "from", 100, "to", 200);
      assertThat(profile(query, narrowRange)).as(query).contains("narrowest range: N[ts]");
      assertThat(values(query, narrowRange)).containsExactlyInAnyOrderElementsOf(
          expected(i -> statusOf(i).equals("common") && tsOf(i) >= 100 && tsOf(i) < 200));
      // both hold most of the label
      final Map<String, Object> wide = Map.of("s", "common", "from", 0, "to", SIZE);
      assertThat(values(query, wide)).containsExactlyInAnyOrderElementsOf(expected(i -> statusOf(i).equals("common")));
    }
    final String count = "MATCH (n:N) WHERE n.status IN " + list + " AND n.ts >= $from AND n.ts < $to RETURN count(n) AS v";
    assertThat(values(count, Map.of("s", "rare3", "from", 0, "to", SIZE))).containsExactly(100L);
    assertThat(values(count, Map.of("s", "common", "from", 0, "to", SIZE))).containsExactly(4_500L);
  }

  @Test
  void aListOfKeysCompetesToo() {
    final String query = "MATCH (n:N) WHERE n.code IN $codes AND n.ts >= $t RETURN n.i AS v";
    final List<Integer> many = IntStream.range(0, 2_000).boxed().toList();
    assertThat(profile(query, Map.of("codes", many, "t", SIZE - 20))).contains("N[ts]");
    assertThat(values(query, Map.of("codes", many, "t", SIZE - 20))).containsExactlyInAnyOrderElementsOf(
        expected(i -> i < 2_000 && tsOf(i) >= SIZE - 20));
    final String literals = "MATCH (n:N) WHERE n.code IN " + many.subList(0, 100) + " AND n.ts >= 4980 RETURN n.i AS v";
    assertThat(profile(literals, Map.of())).contains("range: N[ts]");
    assertThat(values(literals, Map.of())).containsExactlyInAnyOrderElementsOf(expected(i -> i < 100 && tsOf(i) >= SIZE - 20));
    final List<Integer> few = List.of(1, 2, 2, 3);
    assertThat(profile(query, Map.of("codes", few, "t", 0))).doesNotContain("served by the narrower range");
    assertThat(values(query, Map.of("codes", few, "t", 0))).containsExactlyInAnyOrder(1L, 2L, 3L);
    // one row of a unique key is not weighed against anything
    assertThat(profile("MATCH (n:N) WHERE n.code = 7 AND n.ts >= 0 RETURN n.i AS v", Map.of())).doesNotContain("narrower");
  }

  @Test
  void aRangeNoKeySatisfiesAnswersNothing() {
    indexStatus(Schema.INDEX_TYPE.LSM_TREE);
    final String query = "MATCH (n:N) WHERE n.status = 'common' AND n.ts > $from AND n.ts < $to RETURN n.i AS v";
    assertThat(values(query, Map.of("from", 11.5, "to", 11.9))).isEmpty();
    assertThat(values(query, Map.of("from", SIZE * 2, "to", SIZE * 3))).isEmpty();
    // a bound of another kind narrows nothing
    assertThat(values("MATCH (n:N) WHERE n.status = 'common' AND n.ts < 'zzz' RETURN n.i AS v", Map.of())).isEmpty();
  }

  @Test
  void aPlanWhoseRangeIndexIsGoneStillAnswers() {
    indexStatus(Schema.INDEX_TYPE.LSM_TREE);
    final String query = "MATCH (n:N) WHERE n.status = $s AND n.ts >= $t RETURN n.i AS v";
    assertReads("N[ts]", query, "common", SIZE - 20);
    database.getSchema().dropIndex("N[ts]");
    assertThat(values(query, Map.of("s", "common", "t", SIZE - 20))).containsExactlyInAnyOrderElementsOf(
        expected(i -> statusOf(i).equals("common") && tsOf(i) >= SIZE - 20));
  }

  @Test
  void aStatementThatWritesTheRangeItIsServedFromMeetsEachVertexOnce() {
    indexStatus(Schema.INDEX_TYPE.LSM_TREE);
    final int expected = expected(i -> statusOf(i).equals("common") && tsOf(i) >= SIZE - 1_000).size();
    database.transaction(() -> {
      try (final ResultSet rs = database.command("opencypher",
          "MATCH (n:N) WHERE n.status = 'common' AND n.ts >= 4000 SET n.ts = n.ts + 1000 RETURN n.i AS v")) {
        assertThat(rs.stream().count()).isEqualTo(expected);
      }
    });
    assertThat(values("MATCH (n:N) WHERE n.status = 'common' AND n.ts >= 5000 AND n.ts < 6000 RETURN n.i AS v", Map.of())).hasSize(expected);
    assertThat(values("MATCH (n:N) WHERE n.ts >= 6000 RETURN n.i AS v", Map.of())).isEmpty();
  }

  @Test
  void anExpansionStartsFromTheNarrowerRange() {
    indexStatus(Schema.INDEX_TYPE.LSM_TREE);
    final String query = "MATCH (n:N)-[:E]->(h:N) WHERE n.status = $s AND n.ts >= $t RETURN n.i AS v";
    assertReads("N[ts]", query, "common", SIZE - 20);
    assertReads("N[status]", query, "rare3", 10);
  }

  @Test
  void aRepeatableReadTransactionAnswersTheSameTwice() {
    indexStatus(Schema.INDEX_TYPE.LSM_TREE);
    final String query = "MATCH (n:N) WHERE n.status = $s AND n.ts >= $t RETURN n.i AS v";
    database.begin(Database.TRANSACTION_ISOLATION_LEVEL.REPEATABLE_READ);
    try {
      for (int i = 0; i < 2; i++) {
        assertReads("N[ts]", query, "common", SIZE - 20);
        assertReads("N[status]", query, "rare3", 10);
      }
    } finally {
      database.rollback();
    }
  }

  @ParameterizedTest
  @EnumSource(value = Schema.INDEX_TYPE.class, names = { "LSM_TREE", "HASH" })
  void theStepPlanWeighsThemForEachRow(final Schema.INDEX_TYPE kind) {
    indexStatus(kind);
    final Map<String, Object> narrowRange = Map.of("s", "common", "t", SIZE - 20);
    final Map<String, Object> narrowKey = Map.of("s", "rare3", "t", 10);
    final List<Long> both = new ArrayList<>(expected(i -> statusOf(i).equals("common") && tsOf(i) >= SIZE - 20));
    both.addAll(expected(i -> statusOf(i).equals("rare3") && tsOf(i) >= 10));
    for (final String match : List.of("MATCH (n:N) WHERE n.status = r.s AND n.ts >= r.t", "MATCH (n:N {status: r.s}) WHERE n.ts >= r.t",
        "MATCH (n:N) WHERE n.status IN [r.s, 'none'] AND n.ts >= r.t")) {
      final String query = "UNWIND $rows AS r " + match + " RETURN n.i AS v";
      assertThat(profile(query, Map.of("rows", List.of(narrowRange)))).as(query).contains("N[ts], range");
      assertThat(profile(query, Map.of("rows", List.of(narrowKey)))).as(query).contains("N[status]").doesNotContain("N[ts], range");
      // every index a row read is reported, whichever comes last
      for (final List<Map<String, Object>> rows : List.of(List.of(narrowRange, narrowKey), List.of(narrowKey, narrowRange)))
        assertThat(profile(query, Map.of("rows", rows))).as(query).contains("N[status]").contains("N[ts], range");
      assertThat(values(query, Map.of("rows", List.of(narrowRange, narrowKey)))).as(query).containsExactlyInAnyOrderElementsOf(both);
      assertThat(values(query, Map.of("rows", List.of(narrowKey, narrowRange)))).as(query).containsExactlyInAnyOrderElementsOf(both);
    }
    // keys that are the same for every row, beside bounds that are not
    assertThat(values("UNWIND [4980, 4990] AS t MATCH (n:N) WHERE n.status IN ['common', 'none'] AND n.ts >= t RETURN n.i AS v", Map.of()))
        .hasSize(expected(i -> statusOf(i).equals("common") && tsOf(i) >= 4_980).size()
            + expected(i -> statusOf(i).equals("common") && tsOf(i) >= 4_990).size());
  }

  /** Which one is read is known when the statement runs: EXPLAIN names them both. */
  @Test
  void explainOfTheStepPlanNamesTheRangeThatMayBeRead() {
    indexStatus(Schema.INDEX_TYPE.LSM_TREE);
    for (final String match : List.of("n.status = r.s AND n.ts >= r.t", "n.status IN ['rare3', 'none'] AND n.ts >= r.t"))
      assertThat(explain("UNWIND [{s: 'rare3', t: 1}] AS r MATCH (n:N) WHERE " + match + " RETURN n.i AS v")).as(match)
          .contains("[index: N[status], or a narrower range of: N[ts], range]");
    // one row of a unique key is not weighed against anything
    assertThat(explain("UNWIND [7] AS c MATCH (n:N) WHERE n.code = c AND n.ts >= c RETURN n.i AS v")).contains("[index: N[code]]");
  }

  private String explain(final String query) {
    try (final ResultSet rs = database.query("opencypher", "EXPLAIN " + query)) {
      return rs.getExecutionPlan().get().prettyPrint(0, 2);
    }
  }

  @Test
  void aRelationshipReadsTheNarrowestOfItsRanges() {
    for (final String tail : List.of(" RETURN r.i AS v", " RETURN r.i AS v ORDER BY v", " WITH r RETURN r.i AS v"))
      for (final String query : List.of("MATCH ()-[r:E]->() WHERE r.i >= $i AND r.ts >= $t" + tail,
          "MATCH ()-[r:E]->() WHERE r.ts >= $t AND r.i >= $i" + tail, "MATCH (a:N)-[r:E]->(b:N) WHERE r.ts >= $t AND r.i >= $i" + tail))
        for (int round = 0; round < 2; round++) {
          assertReadsEdges("E[ts]", query, 10, SIZE - 20);
          assertReadsEdges("E[i]", query, SIZE - 20, 10);
        }
    // one closed on both sides is preferred only while nothing tells their sizes
    final String closed = "MATCH ()-[r:E]->() WHERE r.i >= 0 AND r.i < 5000 AND r.ts >= 4990 RETURN r.i AS v";
    assertThat(profile(closed, Map.of())).contains("[index: E[ts] on ts]");
    assertThat(values(closed, Map.of())).containsExactlyInAnyOrderElementsOf(expected(i -> tsOf(i) >= 4_990));
    assertThat(values("MATCH ()-[r:E]->() WHERE r.i >= 0 AND r.ts >= 4990 RETURN count(r) AS v", Map.of())).containsExactly(10L);
    assertThat(values("MATCH ()-[r:E]->() WHERE r.i >= 0 AND r.ts > null RETURN r.i AS v", Map.of())).isEmpty();
  }

  @Test
  void aRelationshipOrderedByAnIndexKeepsIt() {
    final String query = "MATCH ()-[r:E]->() WHERE r.i >= 10 AND r.ts >= 1000 RETURN r.i AS v ORDER BY r.i LIMIT 5";
    assertThat(profile(query, Map.of())).contains("in key order").contains("E[i]");
    assertThat(values(query, Map.of())).containsExactlyElementsOf(expected(i -> i >= 10 && tsOf(i) >= 1_000).subList(0, 5));
  }

  @Test
  void aRelationshipWeighsAnEqualityAgainstARange() {
    for (final String query : List.of("MATCH ()-[r:E]->() WHERE r.status = $s AND r.ts >= $t RETURN r.i AS v",
        "MATCH ()-[r:E]->() WHERE r.status IN [$s, 'none'] AND r.ts >= $t RETURN r.i AS v",
        "MATCH ()-[r:E {status: $s}]->() WHERE r.ts >= $t RETURN r.i AS v")) {
      final Map<String, Object> narrowRange = Map.of("s", "common", "t", SIZE - 20);
      assertThat(profile(query, narrowRange)).as(query).contains("[index: E[ts] on ts]");
      assertThat(values(query, narrowRange)).containsExactlyInAnyOrderElementsOf(
          expected(i -> statusOf(i).equals("common") && tsOf(i) >= SIZE - 20));
      final Map<String, Object> narrowKey = Map.of("s", "rare3", "t", 10);
      assertThat(profile(query, narrowKey)).as(query).contains("[index: E[status] on status]");
      assertThat(values(query, narrowKey)).containsExactlyInAnyOrderElementsOf(
          expected(i -> statusOf(i).equals("rare3") && tsOf(i) >= 10));
    }
  }

  /** Issue #16410: the index created first answered, which holds every relationship under the one key. */
  @ParameterizedTest
  @ValueSource(strings = { "MATCH (a:N)-[r:F]->(b:N) WHERE r.p0 = 1 AND r.p2 = true RETURN r.p0 AS v",
      "MATCH ()-[r:F]->() WHERE r.p2 = true AND r.p0 = 1 RETURN r.p0 AS v",
      "MATCH ()-[r:F {p2: true, p0: 1}]->() RETURN r.p0 AS v",
      "MATCH ()-[r:F]->() WHERE r.p2 = true AND r.p0 IN [1, 1] RETURN r.p0 AS v" })
  void aRelationshipStartsFromTheMoreSelectiveOfItsEqualities(final String query) {
    createTypeOfTwoKeys(0);
    assertThat(explain(query)).contains("[index: F[p0] on p0]").containsPattern("rows=[12]\\D");
    assertThat(profile(query, Map.of())).contains("[index: F[p0] on p0]");
    assertThat(values(query, Map.of())).containsExactly(1L);
    try (final ResultSet rs = LegacySteps.query(database, "EXPLAIN " + query)) {
      assertThat(rs.getExecutionPlan().orElseThrow().prettyPrint(0, 2)).contains("[index: F[p0] on p0]");
    }
    try (final ResultSet rs = LegacySteps.query(database, query)) {
      assertThat(rs.stream().map(row -> row.<Number>getProperty("v").longValue())).containsExactly(1L);
    }
  }

  /** The plan is made once: a key that holds far more than the average one gives way to the other index, and back. */
  @Test
  void aRelationshipReadsTheEqualityWithTheFewestEntriesForTheValues() {
    // p0 is 2,500 for the relationships in the middle of the index, which no sample of its ends shows
    createTypeOfTwoKeys(2_000);
    final String query = "MATCH ()-[r:F]->() WHERE r.p0 = $p0 AND r.p2 = $p2 RETURN r.i AS v";
    for (int round = 0; round < 2; round++) {
      assertThat(profile(query, Map.of("p0", 2_500, "p2", false))).contains("[index: F[p2] on p2]");
      assertThat(values(query, Map.of("p0", 2_500, "p2", false))).containsExactlyInAnyOrder(2_000L, 2_001L, 2_002L);
      assertThat(profile(query, Map.of("p0", 1, "p2", true))).contains("[index: F[p0] on p0]");
      assertThat(values(query, Map.of("p0", 1, "p2", true))).containsExactly(1L);
    }
    final Map<String, Object> noValue = new HashMap<>();
    noValue.put("p0", 2_500);
    noValue.put("p2", null);
    assertThat(values(query, noValue)).isEmpty();
  }

  @Test
  void aStatementThatWritesTheEqualityItIsServedFromMeetsEachRelationshipOnce() {
    createTypeOfTwoKeys(2_000);
    database.transaction(() -> {
      try (final ResultSet rs = database.command("opencypher",
          "MATCH ()-[r:F]->() WHERE r.p0 = 2500 AND r.p2 = false SET r.p2 = true RETURN r.i AS v")) {
        assertThat(rs.stream().count()).isEqualTo(3);
      }
    });
    assertThat(values("MATCH ()-[r:F]->() WHERE r.p2 = false RETURN r.i AS v", Map.of())).isEmpty();
  }

  /** The keys of an index over two lists are their product: 10 billion here, never built only to weigh it against the other index. */
  @Test
  void theKeysOfTwoLongListsAreNotBuiltToWeighAnIndex() {
    final EdgeType type = database.getSchema().createEdgeType("G");
    for (final String property : List.of("i", "a", "d", "e"))
      type.createProperty(property, Type.INTEGER);
    type.createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, "a");
    type.createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, "d", "e");
    database.transaction(() -> {
      final MutableVertex v = database.newVertex("N").set("i", -2).save();
      for (int i = 0; i < 1_000; i++)
        v.newEdge("G", v).set("i", i).set("a", i / 100).set("d", i).set("e", i).save();
    });
    final List<Integer> many = IntStream.range(0, 100_000).boxed().toList();
    final Map<String, Object> parameters = Map.of("a", 3, "ds", many, "es", many);
    final String query = "MATCH ()-[r:G]->() WHERE r.a = $a AND r.d IN $ds AND r.e IN $es RETURN r.i AS v";
    assertThat(profile(query, parameters)).contains("[index: G[a] on a]");
    assertThat(values(query, parameters)).hasSize(100);
    // short lists are weighed
    final Map<String, Object> few = Map.of("a", 3, "ds", List.of(300, 301), "es", List.of(300, 301));
    assertThat(profile(query, few)).contains("[index: G[d,e] on d,e]");
    assertThat(values(query, few)).containsExactlyInAnyOrder(300L, 301L);
  }

  /** The plan does not know the length of a list parameter: it is not taken for the one value an equality has. */
  @Test
  void aListParameterIsNotPlannedAsOneValue() {
    final EdgeType type = database.getSchema().createEdgeType("L");
    for (final String property : List.of("i", "one", "five"))
      type.createProperty(property, Type.INTEGER);
    type.createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, "one");
    type.createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, "five");
    database.transaction(() -> {
      final MutableVertex v = database.newVertex("N").set("i", -2).save();
      for (int i = 0; i < 1_000; i++)
        v.newEdge("L", v).set("i", i).set("one", i).set("five", i / 5).save();
    });
    final String query = "MATCH ()-[r:L]->() WHERE r.one IN %s AND r.five = 1 RETURN r.i AS v";
    assertThat(explain(query.formatted("$ones"))).contains("[index: L[five] on five]");
    assertThat(explain(query.formatted("[$ones]"))).contains("[index: L[one] on one]");
    assertThat(values(query.formatted("$ones"), Map.of("ones", List.of(5, 6, 700)))).containsExactlyInAnyOrder(5L, 6L);
    assertThat(values(query.formatted("[$ones]"), Map.of("ones", 7))).containsExactly(7L);
  }

  @Test
  void aRelationshipKeyOfMoreColumnsIsPreferredWhenItFindsNoMore() {
    createTypeOfTwoKeys(0);
    final EdgeType type = (EdgeType) database.getSchema().getType("F");
    type.createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, "p2", "p0");
    final String query = "MATCH ()-[r:F]->() WHERE r.p0 = 1 AND r.p2 = true RETURN r.i AS v";
    // it finds what the others do or less, whatever the values are: nothing is left to weigh
    assertThat(explain(query)).contains("[index: F[p2,p0] on p2,p0]").doesNotContain("narrower");
    assertThat(values(query, Map.of())).containsExactly(1L);

    // one relationship at most is not improved on by a longer key
    type.createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, true, "i");
    final String unique = "MATCH ()-[r:F]->() WHERE r.p0 = 1 AND r.p2 = true AND r.i = 1 RETURN r.i AS v";
    assertThat(explain(unique)).contains("[index: F[i] on i]").doesNotContain("narrower");
    assertThat(values(unique, Map.of())).containsExactly(1L);
  }

  /** A relationship with no item has no entry in such an index: a seek of its other column does not reach it. */
  @Test
  void aKeyWithAColumnByItemAnswersNoPrefix() {
    final EdgeType type = database.getSchema().createEdgeType("T");
    type.createProperty("k", Type.INTEGER);
    type.createProperty("tags", Type.LIST, "STRING");
    database.command("sql", "CREATE INDEX ON T (k, tags BY ITEM) NOTUNIQUE");
    database.transaction(() -> {
      final MutableVertex v = database.newVertex("N").set("i", -2).save();
      v.newEdge("T", v).set("i", 1).set("k", 1).set("tags", List.of("a", "b")).save();
      v.newEdge("T", v).set("i", 2).set("k", 1).set("tags", List.of()).save();
    });
    assertThat(values("MATCH ()-[r:T]->() WHERE r.k = 1 RETURN r.i AS v", Map.of())).containsExactlyInAnyOrder(1L, 2L);
  }

  /**
   * 5,000 relationships F with i from 0: p2 is true for all but three of them when {@code repeated} is not 0, p0 is i, but for the
   * {@code repeated} ones from 2,000 that all hold 2,500. The index of p2 is created first.
   */
  private void createTypeOfTwoKeys(final int repeated) {
    final EdgeType type = database.getSchema().createEdgeType("F");
    type.createProperty("i", Type.INTEGER);
    type.createProperty("p0", Type.INTEGER);
    type.createProperty("p2", Type.BOOLEAN);
    type.createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, "p2");
    type.createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, "p0");
    database.transaction(() -> {
      final MutableVertex from = database.newVertex("N").set("i", -2).save();
      final MutableVertex to = database.newVertex("N").set("i", -3).save();
      for (int i = 0; i < SIZE; i++) {
        final boolean inRun = i >= 2_000 && i < 2_000 + repeated;
        from.newEdge("F", to).set("i", i).set("p0", inRun ? 2_500 : i).set("p2", !inRun || i > 2_002).save();
      }
    });
  }

  @Test
  void aStatementThatWritesTheRangeOfARelationshipMeetsEachOnce() {
    final int expected = expected(i -> tsOf(i) >= 4_000).size();
    database.transaction(() -> {
      try (final ResultSet rs = database.command("opencypher",
          "MATCH ()-[r:E]->() WHERE r.i >= 0 AND r.ts >= 4000 SET r.ts = r.ts + 1000 RETURN r.i AS v")) {
        assertThat(rs.stream().count()).isEqualTo(expected);
      }
    });
    assertThat(values("MATCH ()-[r:E]->() WHERE r.ts >= 5000 AND r.ts < 6000 RETURN r.i AS v", Map.of())).hasSize(expected);
  }

  private void assertReads(final String index, final String query, final String status, final int ts) {
    final Map<String, Object> parameters = Map.of("s", status, "t", ts);
    final String plan = profile(query, parameters);
    if (index.equals("N[ts]"))
      assertThat(plan).as(query).containsPattern("(narrower|narrowest) range: N\\[ts]");
    else
      assertThat(plan).as(query).doesNotContainPattern("(narrower|narrowest) range: N\\[ts]");
    assertThat(values(query, parameters)).as("%s with %s", query, parameters).containsExactlyInAnyOrderElementsOf(
        expected(i -> statusOf(i).equals(status) && tsOf(i) >= ts));
  }

  private void assertReadsEdges(final String index, final String query, final int from, final int ts) {
    final Map<String, Object> parameters = Map.of("i", from, "t", ts);
    assertThat(profile(query, parameters)).as("%s with %s", query, parameters).contains("[index: " + index);
    assertThat(values(query, parameters)).as("%s with %s", query, parameters).containsExactlyInAnyOrderElementsOf(
        expected(i -> i >= from && tsOf(i) >= ts));
  }

  private static List<Long> expected(final IntPredicate matches) {
    return IntStream.range(0, SIZE).filter(matches).mapToObj(i -> (long) i).toList();
  }

  private List<Long> values(final String query, final Map<String, Object> parameters) {
    final List<Long> values = new ArrayList<>();
    try (final ResultSet rs = database.query("opencypher", query, parameters)) {
      while (rs.hasNext())
        values.add(rs.next().<Number>getProperty("v").longValue());
    }
    return values;
  }

  private String profile(final String query, final Map<String, Object> parameters) {
    try (final ResultSet rs = database.query("opencypher", "PROFILE " + query, parameters)) {
      while (rs.hasNext())
        rs.next();
      return rs.getExecutionPlan().orElseThrow().prettyPrint(0, 2);
    }
  }
}
