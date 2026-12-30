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
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.query.opencypher.executor.operators.NodeIndexRangeScan;
import com.arcadedb.query.opencypher.executor.operators.PhysicalOperator;
import com.arcadedb.query.opencypher.optimizer.plan.PhysicalPlan;
import com.arcadedb.query.opencypher.query.CypherPlanCache;
import com.arcadedb.query.sql.executor.BasicCommandContext;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import com.arcadedb.schema.VertexType;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Several indexed properties of one node bounded by a range (issue #16307): the range with the fewest entries is read, whatever the
 * order the query writes them in and whatever bounds the cached plan was made for.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class CypherCompetingRangesTest extends TestHelper {
  private static final int SIZE = 10_000;

  @Override
  protected void beginTest() {
    final VertexType type = database.getSchema().createVertexType("N");
    for (final String property : List.of("x", "y", "skewed"))
      type.createProperty(property, Type.INTEGER);
    type.createProperty("name", Type.STRING);
    database.getSchema().createEdgeType("E");
    database.transaction(() -> {
      final MutableVertex hub = database.newVertex("N").set("x", -1).set("y", -1).set("skewed", -1).set("name", "hub").save();
      for (int i = 0; i < SIZE; i++) {
        final MutableVertex v = database.newVertex("N").set("x", i).set("y", (i * 7919) % SIZE)
            // all but 10 vertices hold one of the highest keys: the middle of the key space is empty
            .set("skewed", i < 10 ? i : 1_000_000 + i).set("name", "n" + (i % 100)).save();
        if (i % 100 == 0)
          v.newEdge("E", hub).save();
      }
    });
    for (final String property : List.of("x", "y", "skewed", "name"))
      type.createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, property);
  }

  @Test
  void theNarrowestRangeIsReadWhateverTheOrder() {
    for (final String where : List.of("n.x >= 1000 AND n.y >= 9980", "n.y >= 9980 AND n.x >= 1000")) {
      final String query = "MATCH (n:N) WHERE " + where + " RETURN count(n) AS v";
      assertThat(profile(query, Map.of())).as(query).contains("narrowest range: N[y]");
      assertThat(values(query, Map.of())).containsExactly((long) expected(1000, SIZE, 9980, SIZE).size());
    }
  }

  @Test
  void theChoiceFollowsTheBoundsOfEachExecutionOfACachedPlan() {
    final String query = "MATCH (n:N) WHERE n.x >= $x AND n.y >= $y RETURN n.x AS v";
    final Map<String, Object> narrowX = Map.of("x", 9990, "y", 100);
    final Map<String, Object> narrowY = Map.of("x", 100, "y", 9990);
    // PROFILE plans the statement again, so the cached plan is asked which index its last execution on this thread read
    assertThat(values(query, narrowX)).containsExactlyInAnyOrderElementsOf(expected(9990, SIZE, 100, SIZE));
    final PhysicalPlan cached = cachedPlan(query);
    for (int i = 0; i < 2; i++) {
      assertThat(values(query, narrowY)).containsExactlyInAnyOrderElementsOf(expected(100, SIZE, 9990, SIZE));
      assertThat(cachedPlan(query)).isSameAs(cached);
      assertThat(cached.explain()).contains("narrowest range: N[y]");
      assertThat(values(query, narrowX)).containsExactlyInAnyOrderElementsOf(expected(9990, SIZE, 100, SIZE));
      assertThat(cachedPlan(query)).isSameAs(cached);
      assertThat(cached.explain()).contains("narrowest range: N[x]");
    }
  }

  @Test
  void statementsThatDifferInTheirLiteralsShareAPlanButNotTheChoice() {
    final CypherPlanCache cache = ((DatabaseInternal) database).getCypherPlanCache();
    cache.clear();
    assertThat(values("MATCH (n:N) WHERE n.x >= 9990 AND n.y >= 100 RETURN n.x AS v", Map.of()))
        .containsExactlyInAnyOrderElementsOf(expected(9990, SIZE, 100, SIZE));
    assertThat(values("MATCH (n:N) WHERE n.x >= 100 AND n.y >= 9990 RETURN n.x AS v", Map.of()))
        .containsExactlyInAnyOrderElementsOf(expected(100, SIZE, 9990, SIZE));
    // the first text of a shape runs as written, the second builds the plan the ones after it share
    final int plans = cache.size();
    assertThat(values("MATCH (n:N) WHERE n.x >= 9980 AND n.y >= 200 RETURN n.x AS v", Map.of()))
        .containsExactlyInAnyOrderElementsOf(expected(9980, SIZE, 200, SIZE));
    assertThat(cache.size()).isEqualTo(plans);
    assertThat(profile("MATCH (n:N) WHERE n.x >= 9990 AND n.y >= 100 RETURN n.x AS v", Map.of())).contains("narrowest range: N[x]");
    assertThat(profile("MATCH (n:N) WHERE n.x >= 100 AND n.y >= 9990 RETURN n.x AS v", Map.of())).contains("narrowest range: N[y]");
  }

  @Test
  void anExecutionThatReadsNoRangeDoesNotReportTheIndexOfTheOneBefore() {
    final String query = "MATCH (n:N) WHERE n.x >= $lo AND n.x < $hi AND n.y >= $from AND n.y < $to RETURN n.x AS v";
    assertThat(values(query, Map.of("lo", 0, "hi", SIZE, "from", 9990, "to", 2 * SIZE))).isNotEmpty();
    final PhysicalPlan cached = cachedPlan(query);
    assertThat(cached.explain()).contains("narrowest range: N[y]");
    assertThat(values(query, Map.of("lo", 11.5, "hi", 11.9, "from", 9990, "to", 2 * SIZE))).isEmpty();
    assertThat(cachedPlan(query)).isSameAs(cached);
    assertThat(cached.explain()).doesNotContain("narrowest range: N[");
  }

  @Test
  void aPlanWhoseAlternativeIndexIsGoneReadsItsOwn() {
    final String query = "MATCH (n:N) WHERE n.x >= $x AND n.y >= $y RETURN n.x AS v";
    final Map<String, Object> narrowY = Map.of("x", 9900, "y", 9990);
    assertThat(values(query, narrowY)).containsExactlyInAnyOrderElementsOf(expected(9900, SIZE, 9990, SIZE));
    PhysicalOperator operator = cachedPlan(query).getRootOperator();
    while (!(operator instanceof NodeIndexRangeScan))
      operator = operator.getChild();
    final NodeIndexRangeScan scan = (NodeIndexRangeScan) operator;

    // the plan in hand outlives the index, as that of a statement running while a DDL drops it
    database.getSchema().dropIndex("N[y]");

    final BasicCommandContext context = new BasicCommandContext();
    context.setDatabase(database);
    context.setInputParameters(narrowY);
    database.transaction(() -> {
      try (final ResultSet rs = scan.execute(context, 100)) {
        // the scan reads the 100 entries of its own range, the filter above it checks y
        assertThat(rs.stream().count()).isEqualTo(100L);
      }
      assertThat(scan.explain(0)).contains("narrowest range: N[x]");
      assertThat(scan.countEntries(context, SIZE)).isEqualTo(100L);
    });
  }

  @Test
  void aSkewedDistributionIsCountedNotGuessed() {
    // half of the key space of skewed, and all but 11 vertices; the last tenth of x
    final String wide = "MATCH (n:N) WHERE n.skewed >= 500000 AND n.x >= 9000 RETURN count(n) AS v";
    assertThat(profile(wide, Map.of())).contains("narrowest range: N[x]");
    assertThat(values(wide, Map.of())).containsExactly(1000L);

    // the other half holds 10 vertices, and is bounded on one side only where x is on both
    final String narrow = "MATCH (n:N) WHERE n.x >= 0 AND n.x < 9000 AND n.skewed < 500000 RETURN count(n) AS v";
    assertThat(profile(narrow, Map.of())).contains("narrowest range: N[skewed]");
    assertThat(values(narrow, Map.of())).containsExactly(10L);
  }

  @Test
  void anEmptyRangeAnswersNoRow() {
    final String query = "MATCH (n:N) WHERE n.x >= 0 AND n.y > 5000000 RETURN n.x AS v";
    assertThat(profile(query, Map.of())).contains("narrowest range: N[y]");
    assertThat(values(query, Map.of())).isEmpty();
    // bounds no integer lies between
    assertThat(values("MATCH (n:N) WHERE n.x >= 0 AND n.y > 11.5 AND n.y < 11.9 RETURN n.x AS v", Map.of())).isEmpty();
  }

  @Test
  void aBoundOfAnotherKindDoesNotNarrowItsIndex() {
    final String query = "MATCH (n:N) WHERE n.y < 'zzz' AND n.x >= 9990 RETURN n.x AS v";
    assertThat(profile(query, Map.of())).contains("narrowest range: N[x]");
    assertThat(values(query, Map.of())).isEmpty();
  }

  @Test
  void aPrefixCompetesWithARange() {
    final String query = "MATCH (n:N) WHERE n.x >= 100 AND n.name STARTS WITH 'n77' RETURN n.x AS v";
    assertThat(profile(query, Map.of())).contains("narrowest range: N[name]");
    assertThat(values(query, Map.of())).hasSize(99);
  }

  @Test
  void aLimitStillGetsTheNarrowRange() {
    final String query = "MATCH (n:N) WHERE n.x >= 100 AND n.y >= 9990 RETURN n.x AS v LIMIT 3";
    assertThat(profile(query, Map.of())).contains("narrowest range: N[y]");
    assertThat(values(query, Map.of())).hasSize(3).isSubsetOf(expected(100, SIZE, 9990, SIZE));
  }

  @Test
  void anOrderByServedByTheIndexKeepsItsIndex() {
    final String query = "MATCH (n:N) WHERE n.x >= 100 AND n.y >= 9000 RETURN n.x AS v ORDER BY n.x LIMIT 5";
    assertThat(profile(query, Map.of())).contains("index order").doesNotContain("narrowest range");
    assertThat(values(query, Map.of())).containsExactlyElementsOf(expected(100, SIZE, 9000, SIZE).subList(0, 5));
  }

  @Test
  void anExpansionStartsFromTheNarrowRange() {
    final String query = "MATCH (n:N)-[:E]->(h:N) WHERE n.x >= 100 AND n.x < 9000 AND n.y < 2000 AND n.y >= 1900 RETURN n.x AS v";
    assertThat(profile(query, Map.of())).contains("narrowest range: N[y]");
    assertThat(values(query, Map.of())).containsExactlyInAnyOrderElementsOf(
        expected(100, 9000, 1900, 2000).stream().filter(x -> x % 100 == 0).toList());
  }

  @Test
  void aStatementThatWritesTheKeyOfTheIndexItIsServedFromMeetsEachVertexOnce() {
    // y is the narrow range, of more vertices than the scan fetches at a time, and each write moves its vertex ahead of the cursor
    database.transaction(() -> {
      try (final ResultSet rs = database.command("opencypher",
          "MATCH (n:N) WHERE n.x >= 0 AND n.y >= 9000 SET n.y = n.y + 1000 RETURN n.x AS v")) {
        assertThat(rs.stream().count()).isEqualTo(1000L);
      }
    });
    assertThat(values("MATCH (n:N) WHERE n.y >= 9000 RETURN n.y AS v", Map.of())).hasSize(1000)
        .allMatch(y -> y >= 10_000 && y < 11_000);
  }

  @Test
  void theStepPlanReadsTheNarrowestRangeToo() {
    final String query = "UNWIND $rows AS r MATCH (n:N) WHERE n.x >= r.x AND n.y >= r.y RETURN n.x AS v";
    final List<Map<String, Object>> rows = List.of(Map.of("x", 100, "y", 9990), Map.of("x", 9990, "y", 100));
    final List<Long> expected = new ArrayList<>(expected(100, SIZE, 9990, SIZE));
    expected.addAll(expected(9990, SIZE, 100, SIZE));
    assertThat(values(query, Map.of("rows", rows))).containsExactlyInAnyOrderElementsOf(expected);
    assertThat(profile(query, Map.of("rows", rows.subList(0, 1)))).contains("N[y], range");
    assertThat(profile(query, Map.of("rows", rows.subList(1, 2)))).contains("N[x], range");
  }

  @Test
  void aRepeatableReadTransactionKeepsNoPageOfTheRangesItOnlyCompared() {
    final String query = "MATCH (n:N) WHERE n.x >= 100 AND n.y >= 9990 RETURN n.x AS v";
    database.begin(Database.TRANSACTION_ISOLATION_LEVEL.REPEATABLE_READ);
    try {
      assertThat(values(query, Map.of())).containsExactlyInAnyOrderElementsOf(expected(100, SIZE, 9990, SIZE));
      assertThat(values(query, Map.of())).containsExactlyInAnyOrderElementsOf(expected(100, SIZE, 9990, SIZE));
    } finally {
      database.rollback();
    }
  }

  private PhysicalPlan cachedPlan(final String query) {
    // a text with no literal in it is its own key
    final PhysicalPlan plan = ((DatabaseInternal) database).getCypherPlanCache().get(query);
    assertThat(plan).as("the plan of %s is cached", query).isNotNull();
    return plan;
  }

  /** The x of the vertices in both ranges, in order. */
  private static List<Long> expected(final int fromX, final int toX, final int fromY, final int toY) {
    final TreeSet<Long> result = new TreeSet<>();
    for (int i = fromX; i < toX; i++) {
      final int y = (i * 7919) % SIZE;
      if (y >= fromY && y < toY)
        result.add((long) i);
    }
    return new ArrayList<>(result);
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
