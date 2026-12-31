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

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.RID;
import com.arcadedb.function.graph.IdFunction;
import com.arcadedb.query.opencypher.paths.LegacySteps;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

/**
 * Issue #12134: a node or relationship the {@code WHERE} clause pins by {@code elementId()} / {@code id()} is fetched by RID, in
 * the cost-based plan and in the step-by-step one, instead of a scan of the label ({@code NodeByLabelScan [filter: elementId(a) IN
 * ...]}) or a scan of every vertex with a walk of every edge list. Each test asserts the plan chosen and the answer; the answers
 * are also compared with the same predicate written so that no seek can take it.
 */
class CypherIdSeekTest {
  private static final int NODES = 40;

  private Database     database;
  private List<String> nodeIds;
  private List<String> edgeIds;
  private String       otherId;

  @BeforeEach
  void setUp() {
    database = new DatabaseFactory("./target/databases/CypherIdSeekTest").create();
    database.command("sql", "CREATE VERTEX TYPE N");
    database.command("sql", "CREATE VERTEX TYPE Other");
    database.command("sql", "CREATE EDGE TYPE R");
    database.command("sql", "CREATE EDGE TYPE L LIGHTWEIGHT");
    database.transaction(() -> {
      database.command("opencypher", "UNWIND range(0, $n - 1) AS i CREATE (:N {i: i})", Map.of("n", NODES));
      database.command("opencypher", "MATCH (a:N), (b:N) WHERE b.i = a.i + 1 CREATE (a)-[:R {j: a.i}]->(b)");
      database.command("opencypher", "MATCH (a:N), (b:N) WHERE b.i = a.i + 2 CREATE (a)-[:L]->(b)");
      database.command("opencypher", "CREATE (:Other {i: -1})");
    });
    nodeIds = column("SELECT @rid AS id FROM N ORDER BY i");
    edgeIds = column("SELECT @rid AS id FROM R ORDER BY j");
    otherId = column("SELECT @rid AS id FROM Other").getFirst();
  }

  @AfterEach
  void tearDown() {
    if (database != null) {
      database.drop();
      database = null;
    }
  }

  @Test
  void aLabelledNodePinnedByElementIdIsFetchedByRid() {
    final String query = "MATCH (a:N) WHERE elementId(a) = $id RETURN a.i AS i";
    final Map<String, Object> params = Map.of("id", nodeIds.get(7));

    assertThat(plan(query, params)).contains("NodeByIdSeek(a:N)").doesNotContain("NodeByLabelScan");
    assertThat(ints(query, params)).containsExactly(7);
  }

  @Test
  void aLabelledNodePinnedByAnElementIdListIsFetchedByRid() {
    final String query = "MATCH (a:N) WHERE elementId(a) IN $ids RETURN a.i AS i";
    // a duplicate, a vertex of another label, an id no record has, a text that is no id, and a null
    final List<Object> ids = Arrays.asList(nodeIds.get(3), nodeIds.get(5), nodeIds.get(3), otherId, "#9999:0", "not-an-id", null);
    final Map<String, Object> params = Map.of("ids", ids);

    assertThat(plan(query, params)).contains("NodeByIdSeek(a:N)").doesNotContain("NodeByLabelScan");
    assertThat(ints(query, params)).containsExactlyInAnyOrder(3, 5);
    assertThat(ints(query, params)).containsExactlyInAnyOrderElementsOf(
        ints("MATCH (a:N) WHERE (elementId(a) IN $ids) = true RETURN a.i AS i", params));
  }

  @Test
  void aLabelledNodePinnedByNumericIdsIsFetchedByRid() {
    final List<Long> ids = List.of(numericId(nodeIds.get(1)), numericId(nodeIds.get(2)), numericId(otherId));
    final String query = "MATCH (a:N) WHERE id(a) IN $ids RETURN a.i AS i";

    assertThat(plan(query, Map.of("ids", ids))).contains("NodeByIdSeek(a:N)");
    assertThat(ints(query, Map.of("ids", ids))).containsExactlyInAnyOrder(1, 2);
    assertThat(ints("MATCH (a:N) WHERE $lid = id(a) RETURN a.i AS i", Map.of("lid", numericId(nodeIds.get(9)))))
        .containsExactly(9);
  }

  @Test
  void aNodeSeekKeepsTheRestOfThePatternAndTheOtherPredicates() {
    final String query = "MATCH (a:N)-[r:R]->(b:N) WHERE elementId(a) IN $ids AND b.i > 5 RETURN b.i AS i";
    final Map<String, Object> params = Map.of("ids", List.of(nodeIds.get(2), nodeIds.get(8)));

    assertThat(plan(query, params)).contains("NodeByIdSeek(a:N)");
    assertThat(ints(query, params)).containsExactly(9);
  }

  @Test
  void anUnlabelledNodePinnedByAnElementIdListIsFetchedByRid() {
    final String query = "MATCH (a) WHERE elementId(a) IN $ids RETURN a.i AS i";
    final Map<String, Object> params = Map.of("ids", List.of(nodeIds.get(4), otherId, "#9999:0"));

    assertThat(plan(query, params)).contains("NodeByIdSeek(a) [ids=IN [$ids]");
    assertThat(ints(query, params)).containsExactlyInAnyOrder(4, -1);
    assertThat(profile(query, params)).contains("NodeByIdSeek(a) [ids=IN [$ids]").contains("2 rows");
  }

  @Test
  void aHopWhoseTargetIsPinnedByIdStartsFromTheTarget() {
    final String query = "MATCH (a)-[:R]->(b) WHERE elementId(b) = $id RETURN a.i AS i";
    final Map<String, Object> params = Map.of("id", nodeIds.get(12));

    final String plan = plan(query, params);
    assertThat(plan).contains("NodeByIdSeek(b) [ids=IN [$id]").contains("ExpandAll(b)").doesNotContain("AllNodesScan");
    assertThat(ints(query, params)).containsExactly(11);
    assertSameAnswer(query, "MATCH (a)-[:R]->(b) WHERE (elementId(b) = $id) = true RETURN a.i AS i", params);
  }

  @Test
  void aRelationshipPinnedByElementIdIsFetchedWithItsEndpoints() {
    final String query = "MATCH (a)-[r:R]->(b) WHERE elementId(r) IN $ids RETURN a.i AS a, r.j AS j, b.i AS b";
    final Map<String, Object> params = Map.of("ids", List.of(edgeIds.get(4), edgeIds.get(11), nodeIds.get(1)));

    assertThat(plan(query, params)).contains("MATCH EDGE BY ID (a)-[r:R]->(b)").doesNotContain("MATCH RELATIONSHIP");
    assertThat(rows(query, params)).containsExactlyInAnyOrder("4-4-5", "11-11-12");
    assertThat(profile(query, params)).contains("EdgeIdSeek MATCH EDGE BY ID").contains("2 rows");
  }

  @Test
  void anAnonymousEndpointAndAnIncomingArrowBindTheWrittenDirection() {
    final Map<String, Object> params = Map.of("id", edgeIds.get(6));

    final String incoming = "MATCH (b)<-[r:R]-(a) WHERE elementId(r) = $id RETURN a.i AS a, r.j AS j, b.i AS b";
    assertThat(plan(incoming, params)).contains("MATCH EDGE BY ID (b)<-[r:R]-(a)");
    assertThat(rows(incoming, params)).containsExactly("6-6-7");

    final String counted = "MATCH ()-[r:R]->() WHERE elementId(r) = $id RETURN count(r) AS c";
    assertThat(plan(counted, params)).contains("MATCH EDGE BY ID");
    try (final ResultSet rs = database.query("opencypher", counted, params)) {
      assertThat(((Number) rs.next().getProperty("c")).longValue()).isEqualTo(1L);
    }

    // the edge exists but the pattern's type and endpoints reject it
    assertThat(rows("MATCH (a)-[r:L]->(b) WHERE elementId(r) = $id RETURN a.i AS a, r.j AS j, b.i AS b", params)).isEmpty();
    assertThat(rows("MATCH (a:Other)-[r:R]->(b) WHERE elementId(r) = $id RETURN a.i AS a, r.j AS j, b.i AS b", params)).isEmpty();
  }

  @Test
  void aRelationshipBetweenLabelledNodesIsSeededByIdInTheCostBasedPlan() {
    final String query = "MATCH (a:N)-[r:R]->(b:N) WHERE elementId(r) IN $ids RETURN a.i AS a, r.j AS j, b.i AS b";
    final Map<String, Object> params = Map.of("ids", List.of(edgeIds.get(0), edgeIds.get(20)));

    assertThat(plan(query, params)).contains("EdgeIdSeek").doesNotContain("NodeByLabelScan");
    assertThat(rows(query, params)).containsExactlyInAnyOrder("0-0-1", "20-20-21");
    assertThat(rows("MATCH (a:N)-[r:R]->(b:Other) WHERE elementId(r) IN $ids RETURN a.i AS a, r.j AS j, b.i AS b", params))
        .isEmpty();
  }

  @Test
  void aLightweightRelationshipTypeKeepsTheWalk() {
    // a lightweight edge has no record for a RID to fetch: only the walk of the edge lists finds it
    final String query = "MATCH (a)-[r:L]->(b) WHERE elementId(r) IN $ids RETURN count(r) AS c";
    final Map<String, Object> params = Map.of("ids", List.of(edgeIds.get(0)));

    assertThat(plan(query, params)).doesNotContain("BY ID");
    assertThat(plan("MATCH (a)-[r]->(b) WHERE elementId(r) IN $ids RETURN count(r) AS c", params)).doesNotContain("BY ID");
  }

  @Test
  void everySpellingAnswersAsThePredicateDoes() {
    final List<Object> mixed = Arrays.asList(nodeIds.get(0), edgeIds.get(0), numericId(nodeIds.get(3)), otherId, "#9999:0", 3.0, null);
    for (final Object value : mixed) {
      final Map<String, Object> one = new HashMap<>();
      one.put("v", value);
      assertSameAnswer("MATCH (a:N) WHERE elementId(a) = $v RETURN a.i AS i", "MATCH (a:N) WHERE (elementId(a) = $v) = true RETURN a.i AS i",
          one);
      assertSameAnswer("MATCH (a:N) WHERE id(a) = $v RETURN a.i AS i", "MATCH (a:N) WHERE (id(a) = $v) = true RETURN a.i AS i", one);
      assertSameAnswer("MATCH (a) WHERE id(a) = $v RETURN a.i AS i", "MATCH (a) WHERE (id(a) = $v) = true RETURN a.i AS i", one);
      assertSameAnswer("MATCH (a)-[r:R]->(b) WHERE elementId(r) = $v RETURN a.i AS i",
          "MATCH (a)-[r:R]->(b) WHERE (elementId(r) = $v) = true RETURN a.i AS i", one);
    }
    final Map<String, Object> list = Map.of("v", mixed.stream().filter(v -> v != null).toList());
    assertSameAnswer("MATCH (a:N) WHERE elementId(a) IN $v RETURN a.i AS i", "MATCH (a:N) WHERE (elementId(a) IN $v) = true RETURN a.i AS i",
        list);
    assertSameAnswer("MATCH (a)-[r:R]->(b) WHERE id(r) IN $v RETURN a.i AS i",
        "MATCH (a)-[r:R]->(b) WHERE (id(r) IN $v) = true RETURN a.i AS i", list);
    assertSameAnswer("MATCH (a:N) WHERE elementId(a) IN [$a, $b] RETURN a.i AS i",
        "MATCH (a:N) WHERE (elementId(a) IN [$a, $b]) = true RETURN a.i AS i", Map.of("a", nodeIds.get(1), "b", nodeIds.get(2)));
    // the address a lightweight edge carries names no record
    assertThat(ints("MATCH (a:N) WHERE elementId(a) = $v RETURN a.i AS i", Map.of("v", "#-1:-1"))).isEmpty();
    assertThat(ints("MATCH (a)-[r:R]->(b) WHERE elementId(r) = $v RETURN a.i AS i", Map.of("v", "#-1:-1"))).isEmpty();
  }

  @Test
  void aNodeStepLookedUpByIdStillChecksItsSingleLabel() {
    // the step-by-step plan fetches the ids: a vertex of another label is not an N, static or dynamic
    final Map<String, Object> params = Map.of("ids", List.of(nodeIds.get(3), otherId, nodeIds.get(5)), "label", "N");

    final String query = LegacySteps.FIRST_CLAUSE + "MATCH (a:N) WHERE elementId(a) IN $ids RETURN a.i AS i";
    assertThat(plan(query, params)).contains("MATCH NODE (a:N) [id: ");
    assertThat(ints(query, params)).containsExactlyInAnyOrder(3, 5);
    assertThat(ints("MATCH (a:N) WHERE elementId(a) IN $ids WITH a MATCH (b:N) WHERE elementId(b) = $other RETURN b.i AS i",
        Map.of("ids", List.of(nodeIds.get(3)), "other", otherId))).isEmpty();
    assertSameAnswer(LegacySteps.FIRST_CLAUSE + "MATCH (a:$($label)) WHERE elementId(a) IN $ids RETURN a.i AS i",
        LegacySteps.FIRST_CLAUSE + "MATCH (a:$($label)) WHERE (elementId(a) IN $ids) = true RETURN a.i AS i", params);
  }

  @Test
  void aTargetWhosePatternReadsTheSourceIsNotMatchedFirst() {
    // b's inline map reads a: matched before a is bound it would reject every match
    final Map<String, Object> params = Map.of("ids", List.of(nodeIds.get(12), nodeIds.get(30)));
    final String query = "WITH 1 AS seed MATCH (a:N)-[:R]->(b:N {i: a.i + 1}) WHERE elementId(b) IN $ids RETURN a.i AS i";

    assertThat(ints(query, params)).containsExactlyInAnyOrder(11, 29);
    assertSameAnswer(query,
        "WITH 1 AS seed MATCH (a:N)-[:R]->(b:N {i: a.i + 1}) WHERE (elementId(b) IN $ids) = true RETURN a.i AS i", params);
  }

  @Test
  void theIdsAreLookedUpAsTheRowsArePulled() {
    final Map<String, Object> params = Map.of("ids", nodeIds);
    final String query = "MATCH (a) WHERE elementId(a) IN $ids RETURN a.i AS i LIMIT 2";
    assertThat(plan(query, params)).contains("NodeByIdSeek(a) [ids=IN [$ids]");

    final long before = (long) database.getStats().get("readRecord");
    assertThat(ints(query, params)).hasSize(2);
    // a LIMIT stops the lookups: the step does not load every listed record before it returns the first row
    assertThat((long) database.getStats().get("readRecord") - before).isLessThan(NODES);
  }

  @Test
  void anInOverAFieldReadHoldingOneIdReadsItAsASingletonList() {
    final Map<String, Object> params = Map.of("input", Map.of("rid", nodeIds.get(3)));
    for (final String query : new String[] { "MATCH (a:N) WHERE elementId(a) IN $input.rid RETURN a.i AS i",
        "WITH 1 AS seed MATCH (a:N) WHERE elementId(a) IN $input.rid RETURN a.i AS i" }) {
      assertThat(ints(query, params)).as(query).containsExactly(3);
      assertSameAnswer(query, query.replace("elementId(a) IN $input.rid", "(elementId(a) IN $input.rid) = true"), params);
    }
  }

  @Test
  void aFloatIdNamesTheRecordTheComparisonReadsItAs() {
    // a packed id is far past 2^24: as a Float it is compared by the decimal it reads as, which the seek must look up too
    final List<Float> floats = new ArrayList<>();
    for (final String id : nodeIds)
      floats.add((float) numericId(id));
    assertSameAnswer("MATCH (a:N) WHERE id(a) IN $v RETURN a.i AS i", "MATCH (a:N) WHERE (id(a) IN $v) = true RETURN a.i AS i",
        Map.of("v", floats));
    for (final Float value : floats.subList(0, 5))
      assertSameAnswer("MATCH (a:N) WHERE id(a) = $v RETURN a.i AS i", "MATCH (a:N) WHERE (id(a) = $v) = true RETURN a.i AS i",
          Map.of("v", value));
  }

  @Test
  void aRelationshipMapThatReadsTheSourceKeepsTheHopForward() {
    // r's inline map reads a: a hop started from the pinned target would read it before a is bound and reject every match
    final Map<String, Object> params = Map.of("id", nodeIds.get(12));
    final String query = "WITH 1 AS seed MATCH (a:N)-[r:R {j: a.i}]->(b) WHERE elementId(b) = $id RETURN a.i AS i";

    assertThat(ints(query, params)).containsExactly(11);
    assertSameAnswer(query, "WITH 1 AS seed MATCH (a:N)-[r:R {j: a.i}]->(b) WHERE (elementId(b) = $id) = true RETURN a.i AS i",
        params);
  }

  @Test
  void aListOfIdsGivesWayToAUniqueKeyTheWhereClauseAlsoPins() {
    database.command("sql", "CREATE PROPERTY N.i INTEGER");
    database.command("sql", "CREATE INDEX ON N (i) UNIQUE");
    database.command("sql", "CREATE PROPERTY R.j INTEGER");
    database.command("sql", "CREATE INDEX ON R (j) UNIQUE");

    // a list may name every vertex: the unique key finds one, and the ids are checked on it
    final String nodes = "MATCH (a:N) WHERE a.i = $k AND elementId(a) IN $ids RETURN a.i AS i";
    final Map<String, Object> nodeParams = Map.of("k", 7, "ids", nodeIds);
    assertThat(plan(nodes, nodeParams)).doesNotContain("NodeByIdSeek").contains("NodeIndexSeek");
    assertThat(ints(nodes, nodeParams)).containsExactly(7);
    // one id reads one record at most: it stays the anchor
    final String oneNode = "MATCH (a:N) WHERE a.i = $k AND elementId(a) = $id RETURN a.i AS i";
    assertThat(plan(oneNode, Map.of("k", 7, "id", nodeIds.get(7)))).contains("NodeByIdSeek(a:N)");
    assertThat(ints(oneNode, Map.of("k", 7, "id", nodeIds.get(7)))).containsExactly(7);

    final String edges = "MATCH (a:N)-[r:R]->(b:N) WHERE r.j = $k AND elementId(r) IN $ids RETURN a.i AS a, r.j AS j, b.i AS b";
    final Map<String, Object> edgeParams = Map.of("k", 4, "ids", edgeIds);
    assertThat(plan(edges, edgeParams)).doesNotContain("EdgeIdSeek").contains("EdgeIndexSeek");
    assertThat(rows(edges, edgeParams)).containsExactly("4-4-5");
    final String oneEdge = "MATCH (a:N)-[r:R]->(b:N) WHERE r.j = $k AND elementId(r) = $id RETURN a.i AS a, r.j AS j, b.i AS b";
    assertThat(plan(oneEdge, Map.of("k", 4, "id", edgeIds.get(4)))).contains("EdgeIdSeek");
    assertThat(rows(oneEdge, Map.of("k", 4, "id", edgeIds.get(4)))).containsExactly("4-4-5");
  }

  @Test
  void anInOverAValueThatIsNotAListIsRefusedAsThePredicateRefusesIt() {
    final Map<String, Object> params = Map.of("v", nodeIds.get(3));
    for (final String query : new String[] { "MATCH (a:N) WHERE elementId(a) IN $v RETURN a.i AS i",
        "WITH 1 AS seed MATCH (a:N) WHERE elementId(a) IN $v RETURN a.i AS i", "MATCH (a)-[r:R]->(b) WHERE elementId(r) IN $v RETURN a.i AS i" }) {
      // the plan only names the ids, it does not evaluate the IN
      assertThat(plan(query, params)).as(query).containsAnyOf("NodeByIdSeek", "[id: ", "BY ID");
      final Throwable seek = catchThrowable(() -> ints(query, params));
      final Throwable scan = catchThrowable(() -> ints(query.replace("elementId(a) IN $v", "(elementId(a) IN $v) = true")
          .replace("elementId(r) IN $v", "(elementId(r) IN $v) = true"), params));
      assertThat(seek).as(query).isNotNull();
      assertThat(seek).as(query).hasSameClassAs(scan);
    }
  }

  @Test
  void aLightweightEdgeTypeCreatedAfterThePlanWasCachedTurnsTheIdSeekBackIntoTheWalk() {
    final Database local = new DatabaseFactory("./target/databases/CypherIdSeekTest-lightweight").create();
    try {
      local.command("sql", "CREATE VERTEX TYPE V");
      local.command("sql", "CREATE EDGE TYPE E");
      local.transaction(() -> local.command("opencypher", "CREATE (:V {i: 0})-[:E]->(:V {i: 1})"));
      final String edgeId;
      try (final ResultSet rs = local.query("sql", "SELECT @rid AS id FROM E")) {
        edgeId = rs.next().getProperty("id").toString();
      }
      final String query = "MATCH (a)-[r]->(b) WHERE elementId(r) IN $ids RETURN a.i AS i";
      final Map<String, Object> params = Map.of("ids", List.of(edgeId));

      // no edge type is lightweight: an untyped relationship is fetched by RID
      assertThat(explain(local, query, params)).contains("BY ID");
      assertThat(count(local, query, params)).isEqualTo(1);

      // a lightweight edge has no record a RID fetches: the DDL drops the cached plan, and the next one walks the edge lists
      local.command("sql", "CREATE EDGE TYPE L LIGHTWEIGHT");
      assertThat(explain(local, query, params)).doesNotContain("BY ID");
      assertThat(count(local, query, params)).isEqualTo(1);
    } finally {
      local.drop();
    }
  }

  @Test
  void anUndirectedRelationshipPinnedByIdIsFetchedInBothOrdersOfItsEndpoints() {
    // issue #15225: the undirected form was the unseeded plan, a scan of every vertex and a walk of every edge list
    final Map<String, Object> params = Map.of("ids", List.of(edgeIds.get(4), edgeIds.get(11), nodeIds.get(1), "#9999:0"));
    final String query = "MATCH (a)-[r:R]-(b) WHERE elementId(r) IN $ids RETURN a.i AS a, r.j AS j, b.i AS b";

    assertThat(plan(query, params)).contains("MATCH EDGE BY ID (a)-[r:R]-(b)").doesNotContain("MATCH RELATIONSHIP");
    assertThat(rows(query, params)).containsExactlyInAnyOrder("4-4-5", "5-4-4", "11-11-12", "12-11-11");
    assertSameRows(query, params);
    assertThat(profile(query, params)).contains("MATCH EDGE BY ID").contains("4 rows");

    // anonymous endpoints, an id(r) list, an equality, a literal
    final List<Long> numeric = List.of(numericId(edgeIds.get(2)), numericId(edgeIds.get(30)));
    for (final String spelling : new String[] { "MATCH ()-[r:R]-() WHERE id(r) IN $ids RETURN r.j AS j",
        "MATCH (n)-[r:R]-(m) WHERE id(r) IN $ids RETURN r.j AS j" }) {
      assertThat(plan(spelling, Map.of("ids", numeric))).as(spelling).contains("MATCH EDGE BY ID").doesNotContain("MATCH RELATIONSHIP");
      assertThat(js(spelling, Map.of("ids", numeric))).as(spelling).containsExactlyInAnyOrder(2, 2, 30, 30);
    }
    final String equality = "MATCH (a)-[r:R]-(b) WHERE id(r) = $id RETURN a.i AS a, r.j AS j, b.i AS b";
    assertThat(plan(equality, Map.of("id", numeric.getFirst()))).contains("MATCH EDGE BY ID (a)-[r:R]-(b)");
    assertThat(rows(equality, Map.of("id", numeric.getFirst()))).containsExactlyInAnyOrder("2-2-3", "3-2-2");
    final String literal = "MATCH (a)-[r:R]-(b) WHERE elementId(r) = '" + edgeIds.get(7) + "' RETURN a.i AS a, r.j AS j, b.i AS b";
    assertThat(plan(literal, Map.of())).contains("MATCH EDGE BY ID (a)-[r:R]-(b)");
    assertThat(rows(literal, Map.of())).containsExactlyInAnyOrder("7-7-8", "8-7-7");
    final String literalList = "MATCH ()-[r:R]-() WHERE id(r) IN [" + numeric.get(0) + ", " + numeric.get(1) + "] RETURN r.j AS j";
    assertThat(plan(literalList, Map.of())).contains("MATCH EDGE BY ID");
    assertThat(js(literalList, Map.of())).containsExactlyInAnyOrder(2, 2, 30, 30);
  }

  @Test
  void anUndirectedRelationshipPinnedByIdStillFiltersOnTypesAndEndpointLabels() {
    final Map<String, Object> params = Map.of("ids", List.of(edgeIds.get(6), edgeIds.get(9)));

    // labelled endpoints: the cost-based plan seeks the ids too
    final String labelled = "MATCH (a:N)-[r:R]-(b:N) WHERE elementId(r) IN $ids RETURN a.i AS a, r.j AS j, b.i AS b";
    assertThat(plan(labelled, params)).contains("EdgeIdSeek").contains("-[r:R]-").doesNotContain("NodeByLabelScan");
    assertThat(rows(labelled, params)).containsExactlyInAnyOrder("6-6-7", "7-6-6", "9-9-10", "10-9-9");
    assertSameRows(labelled, params);

    // one labelled endpoint
    final String oneLabel = "MATCH (a:N)-[r:R]-(b) WHERE elementId(r) IN $ids RETURN a.i AS a, r.j AS j, b.i AS b";
    assertThat(plan(oneLabel, params)).containsAnyOf("MATCH EDGE BY ID", "EdgeIdSeek");
    assertSameRows(oneLabel, params);

    // the pattern's types and an endpoint label the edge's vertices do not carry still filter
    for (final String rejected : new String[] {
        "MATCH (a)-[r:L]-(b) WHERE elementId(r) IN $ids RETURN a.i AS a, r.j AS j, b.i AS b",
        "MATCH (a:Other)-[r:R]-(b) WHERE elementId(r) IN $ids RETURN a.i AS a, r.j AS j, b.i AS b",
        "MATCH (a)-[r:R]-(b:Other) WHERE elementId(r) IN $ids RETURN a.i AS a, r.j AS j, b.i AS b",
        "MATCH (a:N)-[r:R]-(b:Other) WHERE elementId(r) IN $ids RETURN a.i AS a, r.j AS j, b.i AS b" }) {
      assertThat(rows(rejected, params)).as(rejected).isEmpty();
      assertSameRows(rejected, params);
    }

    // a lightweight type keeps the walk
    assertThat(plan("MATCH (a)-[r:L]-(b) WHERE elementId(r) IN $ids RETURN count(r) AS c", params)).doesNotContain("BY ID")
        .doesNotContain("EdgeIdSeek");
  }

  @Test
  void anUndirectedSelfLoopPinnedByIdAnswersAsTheExpansionDoes() {
    database.transaction(() -> database.command("opencypher", "MATCH (a:N {i: 3}) CREATE (a)-[:R {j: 100}]->(a)"));
    final String loopId = column("SELECT @rid AS id FROM R WHERE j = 100").getFirst();
    final Map<String, Object> params = Map.of("ids", List.of(loopId, edgeIds.get(3)));

    for (final String query : new String[] { "MATCH (a)-[r:R]-(b) WHERE elementId(r) IN $ids RETURN a.i AS a, r.j AS j, b.i AS b",
        "MATCH (a:N)-[r:R]-(b:N) WHERE elementId(r) IN $ids RETURN a.i AS a, r.j AS j, b.i AS b",
        "MATCH (a)-[r:R]-(a) WHERE elementId(r) IN $ids RETURN a.i AS a, r.j AS j, a.i AS b" }) {
      assertThat(plan(query, params)).as(query).containsAnyOf("MATCH EDGE BY ID", "EdgeIdSeek");
      assertSameRows(query, params);
    }
    // the self-loop binds once, the other edge once per order of its endpoints
    assertThat(rows("MATCH (a)-[r:R]-(b) WHERE elementId(r) IN $ids RETURN a.i AS a, r.j AS j, b.i AS b", params))
        .containsExactlyInAnyOrder("3-100-3", "3-3-4", "4-3-3");
  }

  @Test
  void anUntypedUndirectedRelationshipPinnedByIdIsFetchedByRid() {
    final Database local = new DatabaseFactory("./target/databases/CypherIdSeekTest-undirected").create();
    try {
      local.command("sql", "CREATE VERTEX TYPE V");
      local.command("sql", "CREATE EDGE TYPE E");
      local.command("sql", "CREATE EDGE TYPE F");
      local.transaction(() -> {
        local.command("opencypher", "CREATE (:V {i: 0})-[:E {j: 0}]->(:V {i: 1})");
        local.command("opencypher", "CREATE (:V {i: 2})-[:F {j: 1}]->(:V {i: 3})");
      });
      final List<Object> ids = new ArrayList<>();
      try (final ResultSet rs = local.query("sql", "SELECT @rid AS id FROM E")) {
        ids.add(rs.next().getProperty("id").toString());
      }
      try (final ResultSet rs = local.query("sql", "SELECT @rid AS id FROM F")) {
        ids.add(rs.next().getProperty("id").toString());
      }
      final Map<String, Object> params = Map.of("ids", ids);

      for (final String query : new String[] { "MATCH (n)-[r]-(m) WHERE elementId(r) IN $ids RETURN r",
          "MATCH ()-[r]-() WHERE elementId(r) IN $ids RETURN DISTINCT r AS edge" }) {
        assertThat(explain(local, query, params)).as(query).contains("MATCH EDGE BY ID").doesNotContain("MATCH RELATIONSHIP");
        assertThat(count(local, query, params)).as(query)
            .isEqualTo(count(local, query.replace("elementId(r) IN $ids", "(elementId(r) IN $ids) = true"), params));
      }
      assertThat(count(local, "MATCH (n)-[r]-(m) WHERE elementId(r) IN $ids RETURN r", params)).isEqualTo(4);
      assertThat(explain(local, "MATCH (n)-[r]-(m) WHERE elementId(r) IN $ids RETURN r", params)).contains("-[r]-");
    } finally {
      local.drop();
    }
  }

  private void assertSameRows(final String seek, final Map<String, Object> params) {
    final String scan = seek.replace("elementId(r) IN $ids", "(elementId(r) IN $ids) = true");
    assertThat(scan).isNotEqualTo(seek);
    assertThat(plan(scan, params)).doesNotContain("BY ID").doesNotContain("EdgeIdSeek");
    assertThat(rows(seek, params)).as("%s with %s", seek, params).containsExactlyInAnyOrderElementsOf(rows(scan, params));
  }

  private List<Integer> js(final String query, final Map<String, Object> params) {
    final List<Integer> values = new ArrayList<>();
    try (final ResultSet rs = database.query("opencypher", query, params)) {
      while (rs.hasNext())
        values.add(((Number) rs.next().getProperty("j")).intValue());
    }
    return values;
  }

  private static String explain(final Database db, final String query, final Map<String, Object> params) {
    try (final ResultSet rs = db.query("opencypher", "EXPLAIN " + query, params)) {
      return rs.getExecutionPlan().orElseThrow().prettyPrint(0, 2);
    }
  }

  private static long count(final Database db, final String query, final Map<String, Object> params) {
    long rows = 0;
    try (final ResultSet rs = db.query("opencypher", query, params)) {
      while (rs.hasNext()) {
        rs.next();
        rows++;
      }
    }
    return rows;
  }

  private void assertSameAnswer(final String seek, final String scan, final Map<String, Object> params) {
    assertThat(ints(seek, params)).as("%s with %s", seek, params).containsExactlyInAnyOrderElementsOf(ints(scan, params));
  }

  private long numericId(final String rid) {
    return IdFunction.encodeRidAsLong(new RID(rid));
  }

  private List<String> column(final String sql) {
    final List<String> values = new ArrayList<>();
    try (final ResultSet rs = database.query("sql", sql)) {
      while (rs.hasNext())
        values.add(rs.next().getProperty("id").toString());
    }
    return values;
  }

  private List<Integer> ints(final String query, final Map<String, Object> params) {
    final List<Integer> values = new ArrayList<>();
    try (final ResultSet rs = database.query("opencypher", query, params)) {
      while (rs.hasNext())
        values.add(((Number) rs.next().getProperty("i")).intValue());
    }
    return values;
  }

  private List<String> rows(final String query, final Map<String, Object> params) {
    final List<String> values = new ArrayList<>();
    try (final ResultSet rs = database.query("opencypher", query, params)) {
      while (rs.hasNext()) {
        final Result row = rs.next();
        values.add(row.getProperty("a") + "-" + row.getProperty("j") + "-" + row.getProperty("b"));
      }
    }
    return values;
  }

  private String plan(final String query, final Map<String, Object> params) {
    try (final ResultSet rs = database.query("opencypher", "EXPLAIN " + query, params)) {
      return rs.getExecutionPlan().orElseThrow().prettyPrint(0, 2);
    }
  }

  private String profile(final String query, final Map<String, Object> params) {
    try (final ResultSet rs = database.query("opencypher", "PROFILE " + query, params)) {
      while (rs.hasNext())
        rs.next();
      return rs.getExecutionPlan().orElseThrow().prettyPrint(0, 2);
    }
  }
}
