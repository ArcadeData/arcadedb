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
import com.arcadedb.database.DatabaseContext;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.graph.Vertex;
import com.arcadedb.query.opencypher.paths.LegacySteps;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.security.SecurityDatabaseUser;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Regression tests for the plan of a pattern with an unlabelled node: planned by the optimizer from an index on a labelled
 * node, and, on the step-based plan, started from the node a UNIQUE index pins rather than from a scan of every vertex.
 *
 * Each nested class holds the regression tests of one GitHub issue, named in its Javadoc.
 */
class CypherUnlabelledNodePlanningTest {
  /**
   * Regression tests for issue #11904: a pattern with a node that has no label was always planned by the traditional step chain,
   * whose {@code MATCH NODE} seeks an index for an equality only, so a range or an IN list on an indexed property of the labelled
   * node scanned its whole label, and a pattern written from the unlabelled end scanned every vertex type. Such a pattern is now
   * planned by the optimizer when a labelled node offers it an index seek or range scan to start from, and the unlabelled node is
   * reached by an expansion that accepts any vertex. A pattern the optimizer would start from a scan of a whole label, or one with
   * no labelled node at all, keeps the traditional plan.
   * <p>
   * Differential: every statement is checked against the same statement after a leading {@code CALL { RETURN 1 AS one }}, which
   * keeps it on the traditional plan (a MATCH after a CALL), over a randomized graph with missing properties, values of several types and
   * bounds of several types.
   */
  @Nested
  class UnlabelledNodeOptimizer extends TestHelper {
    private static final int    VERTICES = 240;
    /** A leading clause that keeps the statement on the traditional plan without changing its rows. */
    private static final String STEPS    = "CALL { RETURN 1 AS one } ";

    @Override
    protected void beginTest() {
      database.command("sql", "CREATE VERTEX TYPE P");
      database.command("sql", "CREATE VERTEX TYPE Q");
      database.command("sql", "CREATE VERTEX TYPE Z");
      database.command("sql", "CREATE EDGE TYPE K");
      database.command("sql", "CREATE EDGE TYPE L");
      // a type whose edges only their source stores: the hop back to its source is read through the lookup of the incoming ones (#8625)
      database.command("sql", "CREATE EDGE TYPE U UNIDIRECTIONAL");
      database.command("sql", "CREATE PROPERTY K.w INTEGER");
      database.command("sql", "CREATE INDEX ON K (w) NOTUNIQUE");
      database.command("sql", "CREATE PROPERTY P.id INTEGER");
      database.command("sql", "CREATE PROPERTY P.g INTEGER");
      database.command("sql", "CREATE PROPERTY P.name STRING");
      database.command("sql", "CREATE PROPERTY P.d DOUBLE");
      database.command("sql", "CREATE PROPERTY P.c1 INTEGER");
      database.command("sql", "CREATE PROPERTY P.c2 STRING");
      database.command("sql", "CREATE INDEX ON P (id) UNIQUE");
      database.command("sql", "CREATE INDEX ON P (g) NOTUNIQUE");
      database.command("sql", "CREATE INDEX ON P (name) NOTUNIQUE");
      database.command("sql", "CREATE INDEX ON P (d) NOTUNIQUE");
      database.command("sql", "CREATE INDEX ON P (c1, c2) NOTUNIQUE");

      final Random random = new Random(11904);
      final Object[] mixed = { 3, -7, 12L, 4.5, "4", "abc", "", true, null };
      final String[] names = { "a", "ab", "abc", "b", "ba", "10", "9", "Zed", "" };
      database.transaction(() -> {
        final List<Vertex> vertices = new ArrayList<>();
        for (int i = 0; i < VERTICES; i++) {
          final MutableVertex vertex = database.newVertex(i % 4 == 3 ? "Q" : "P");
          // a missing key on some vertices of each property
          if (i % 13 != 0)
            vertex.set("id", i);
          if (random.nextInt(6) != 0)
            vertex.set("g", random.nextInt(10));
          if (random.nextInt(5) != 0)
            vertex.set("name", names[random.nextInt(names.length)]);
          if (random.nextInt(5) != 0)
            vertex.set("d", random.nextInt(40) / 2.0);
          if (random.nextInt(4) != 0)
            vertex.set("c1", random.nextInt(8));
          vertex.set("c2", "k" + random.nextInt(3));
          // no declared type and no index: values of every kind, compared by the filter alone
          final Object x = mixed[random.nextInt(mixed.length)];
          if (x != null)
            vertex.set("x", x);
          vertex.save();
          vertices.add(vertex);
        }
        int weight = 0;
        for (final Vertex from : vertices) {
          final int degree = random.nextInt(4);
          for (int k = 0; k < degree; k++) {
            final Vertex to = vertices.get(random.nextInt(vertices.size()));
            // the K edges carry a distinct weight each, except every seventh: the key an edge index seeks
            if (random.nextBoolean()) {
              if (++weight % 7 == 0)
                from.asVertex().newEdge("K", to);
              else
                from.asVertex().newEdge("K", to, "w", weight);
            } else
              from.asVertex().newEdge("L", to);
          }
          if (random.nextInt(3) == 0)
            from.asVertex().newEdge("U", vertices.get(random.nextInt(vertices.size())));
        }
      });
    }

    // Regression: #11904
    /** The shapes of the issue: each is now planned by the optimizer, from the labelled node, through its index. */
    @Test
    void anUnlabelledNodeNoLongerKeepsThePatternFromItsIndex() {
      assertOptimized("MATCH (p:P)-[:K]->(q) WHERE p.id < 50 RETURN id(p) AS a, id(q) AS b", Map.of(), "NodeIndexRangeScan");
      assertOptimized("MATCH (p:P)-[:K]->(q)-[:K]->(r) WHERE p.id < 50 RETURN id(p) AS a, id(r) AS b", Map.of(), "NodeIndexRangeScan");
      assertOptimized("MATCH (q)-[:K]->(p:P) WHERE p.id < 50 RETURN id(p) AS a, id(q) AS b", Map.of(), "NodeIndexRangeScan");
      assertOptimized("MATCH (p:P) WHERE p.id < 50 MATCH (p)-[:K]->(q) RETURN id(p) AS a, id(q) AS b", Map.of(), "NodeIndexRangeScan");
      assertOptimized("MATCH (p:P)-[:K]->(q) WHERE p.id >= 10 AND p.id < 60 RETURN id(p) AS a, id(q) AS b", Map.of(),
          "NodeIndexRangeScan");
      assertOptimized("MATCH (p:P)-[:K]->(q) WHERE p.g IN [1, 2, 3] RETURN id(p) AS a, id(q) AS b", Map.of(), "NodeIndexSeek");
      assertOptimized("MATCH (p:P)-[:K]->(q) WHERE p.id = 5 RETURN id(p) AS a, id(q) AS b", Map.of(), "NodeIndexSeek");
      // an anonymous unlabelled node
      assertOptimized("MATCH (p:P)-[:K]->()-[:L]->(r) WHERE p.id < 80 RETURN id(p) AS a, id(r) AS b", Map.of(), "NodeIndexRangeScan");
    }

    // Regression: #11904
    /** A pattern with no labelled node starts from a scan of every vertex, on the optimizer's plan too (issue #15730). */
    @Test
    void aPatternWithAnUnlabelledNodeStartsFromEveryVertexOrAnIndex() {
      assertOptimized("MATCH (a)-[:K]->(b) WHERE a.id < 50 RETURN id(a) AS a, id(b) AS b", Map.of(), "AllNodesScan(a)");
      assertOptimized("MATCH (a)-[:K]->(b) RETURN count(*) AS a", Map.of(), "AllNodesScan(a)");
      assertOptimized("MATCH (p:P)-[:K*1..2]->(q) WHERE p.id < 20 RETURN id(p) AS a, id(q) AS b", Map.of(), "NodeIndexRangeScan(p:P)");
    }

    // Regression: #11904
    /**
     * A pattern with an unlabelled node and no index to start from is planned by the optimizer too, from the scan of its label
     * (issue #15730).
     */
    @Test
    void aPatternWithNoIndexStartsFromAScanOfItsLabel() {
      for (final String query : List.of("MATCH (p:P)-[:K]->(q), (z) RETURN count(*) AS a",
          "MATCH (p:P)-[:K]->(q)-[:K]->(r) RETURN id(p) AS a, id(r) AS b",
          "MATCH (p:P)-[:K]->(q) WHERE p.x < 3 RETURN id(p) AS a, id(q) AS b")) {
        assertThat(explainOf(query, Map.of())).as(query).contains("Cost-Based").contains("NodeByLabelScan(p:P)");
        assertSameRows(query, Map.of());
      }
    }

    // Regression: #11904
    @Test
    void theSameAnswersAsTheTraditionalPlan() {
      final List<String> shapes = List.of(
          "MATCH (p:P)-[:K]->(q) WHERE %s RETURN id(p) AS a, id(q) AS b",
          "MATCH (q)-[:K|L]->(p:P) WHERE %s RETURN id(p) AS a, id(q) AS b",
          "MATCH (p:P)-[:K]->(q)-[:L]->(r) WHERE %s RETURN id(p) AS a, id(q) AS b, id(r) AS c",
          "MATCH (p:P) WHERE %s MATCH (p)-[]-(q) RETURN id(p) AS a, id(q) AS b",
          "MATCH (p:P)<-[:K]-(q {g: 3}) WHERE %s RETURN id(p) AS a, id(q) AS b",
          "MATCH (p:P)-[e]->(q) WHERE %s AND q.id < 120 RETURN id(p) AS a, id(e) AS b, labels(q) AS c",
          "MATCH (p:P)-[:K]->(q) WHERE %s RETURN count(*) AS a",
          "MATCH (p:P)-[:K]->(q) WHERE %s RETURN p.id AS a, q.x AS b ORDER BY a, b LIMIT 7");
      final List<String> predicates = List.of(
          "p.id < $v", "p.id <= $v", "p.id > $v", "p.id >= 3 AND p.id < $v", "$v > p.id", "p.id = $v",
          "p.g IN [1, 2, $v]", "p.g < $v", "p.d < $v", "p.d >= $v", "p.name < $v", "p.name STARTS WITH $s",
          "p.c1 < $v", "p.c1 = $v AND p.c2 >= 'k1'", "p.x < $v", "p.x >= $s", "p.id < $v AND p.x > 1");
      final List<Object> values = Arrays.asList(-1, 0, 5, 37, 150, 1000, 10.5, 7L, "zzz", "b", "10", true, null);
      final List<String> strings = List.of("a", "ab", "", "1", "Z");
      for (final String shape : shapes)
        for (final String predicate : predicates) {
          // the statement under test is the optimizer's, so the comparison is between the two plans
          assertThat(explainOf(String.format(shape, predicate), Map.of("v", 5, "s", "a"))).as(shape + " " + predicate)
              .contains("Cost-Based");
          for (int i = 0; i < values.size(); i++) {
            final Map<String, Object> params = new HashMap<>();
            params.put("v", values.get(i));
            params.put("s", strings.get(i % strings.size()));
            assertSameRows(String.format(shape, predicate), params);
          }
        }
    }

    // Regression: #11904
    /** What else a statement around the unlabelled node does: a path, a predicate on it, a cycle, a second part, a WITH, an aggregate. */
    @Test
    void otherShapesAroundTheUnlabelledNodeAnswerAsTheTraditionalPlan() {
      final List<String> statements = List.of(
          "MATCH path = (p:P)-[:K]->(q) WHERE p.id < $v RETURN id(p) AS a, length(path) AS b, id(q) AS c",
          "MATCH (p:P)-[:K]->(q) WHERE p.id < $v AND q:Q RETURN id(p) AS a, id(q) AS b",
          "MATCH (p:P)-[:K]->(q) WHERE p.id < $v AND q.g = 3 RETURN id(p) AS a, id(q) AS b",
          "MATCH (p:P)-[:K]->(q) WHERE p.id < $v AND NOT (q)-[:L]->() RETURN id(p) AS a, id(q) AS b",
          "MATCH (p:P)-[:K]->(q)-[:K]->(p) WHERE p.id < $v RETURN id(p) AS a, id(q) AS b",
          "MATCH (p:P)-[:K]->(q) WHERE p.id < $v RETURN DISTINCT id(q) AS b",
          "MATCH (p:P)-[:K]->(q) WHERE p.id < $v OPTIONAL MATCH (q)-[:L]->(r) RETURN id(p) AS a, id(q) AS b, id(r) AS c",
          "MATCH (p:P)-[:K]->(q) WHERE p.id < $v WITH q, count(*) AS n RETURN id(q) AS a, n AS b",
          "MATCH (p:P)-[:K]->(q) WHERE p.id < $v RETURN id(q) AS a, count(*) AS b",
          "MATCH (p:P)-[:K]->(q), (p)-[:L]->(r) WHERE p.id < $v RETURN id(p) AS a, id(q) AS b, id(r) AS c",
          "MATCH (p:P)-[:K]->(q) WHERE p.id < $v AND q <> p RETURN id(p) AS a, id(q) AS b",
          "MATCH (p:P)-[:K]->(q)<-[:L]-(r) WHERE p.id < $v RETURN id(p) AS a, id(q) AS b, id(r) AS c",
          "MATCH (p:P)-[:K]->(q)-[:K]->(r) WHERE p.id < $v AND r:P RETURN id(p) AS a, id(q) AS b, id(r) AS c",
          "MATCH (p:P)-[:K]-(q) WHERE p.id < $v RETURN id(p) AS a, id(q) AS b",
          "MATCH (p:P)-[:K]->(q) WHERE p.id < $v RETURN p.id AS a, id(q) AS b ORDER BY a DESC, b SKIP 1 LIMIT 9",
          "MATCH (p:P)-[:K]->(q) WHERE p.id < $v AND q.x = 3 RETURN id(p) AS a, id(q) AS b",
          "UNWIND [1, 2] AS u MATCH (p:P)-[:K]->(q) WHERE p.id < $v RETURN id(p) AS a, id(q) AS b, u AS c");
      int optimized = 0;
      long answered = 0;
      for (final String statement : statements) {
        if (explainOf(statement, Map.of("v", 50)).contains("Cost-Based"))
          optimized++;
        for (final Object value : Arrays.asList(-1, 0, 5, 37, 150, 1000)) {
          final Map<String, Object> params = Map.of("v", value);
          assertSameRows(statement, params);
          answered += rowsOf(statement, params).size();
        }
      }
      assertThat(optimized).as("statements the optimizer plans").isGreaterThan(statements.size() / 2);
      assertThat(answered).as("rows answered: the comparison is not between empty answers").isPositive();
    }

    // Regression: #11904
    /**
     * A type whose edges only their source stores cannot be walked back from the target, so a hop from the labelled anchor to an
     * unlabelled source reads the incoming edges through a lookup of the whole type (#8625), and an anchor that cannot reach every node
     * along the directions is never moved to an unlabelled one. An untyped relationship may be one of them as well.
     */
    @Test
    void aUnidirectionalEdgeTypeAnswersAsTheTraditionalPlan() {
      final List<String> shapes = List.of("MATCH (p:P)-[:U]->(q) WHERE %s RETURN id(p) AS a, id(q) AS b",
          "MATCH (q)-[:U]->(p:P) WHERE %s RETURN id(p) AS a, id(q) AS b",
          "MATCH (p:P)<-[:U]-(q) WHERE %s RETURN id(p) AS a, id(q) AS b",
          "MATCH (p:P)-[:U]-(q) WHERE %s RETURN id(p) AS a, id(q) AS b",
          "MATCH (p:P)-[]->(q) WHERE %s RETURN id(p) AS a, id(q) AS b",
          "MATCH (q)-[]->(p:P) WHERE %s RETURN id(p) AS a, id(q) AS b",
          "MATCH (p:P)-[:K]->(q)-[:U]->(r) WHERE %s RETURN id(p) AS a, id(q) AS b, id(r) AS c",
          "MATCH (r)-[:U]->(q)-[:K]->(p:P) WHERE %s RETURN id(p) AS a, id(q) AS b, id(r) AS c");
      final List<String> predicates = List.of("p.id < $v", "p.id = $v", "p.g IN [1, 2, $v]", "p.d >= $v");
      final List<Object> values = Arrays.asList(-1, 5, 37, 150, 10.5, "zzz", null);
      int optimized = 0;
      long answered = 0;
      for (final String shape : shapes)
        for (final String predicate : predicates) {
          final String query = String.format(shape, predicate);
          if (explainOf(query, Map.of("v", 5)).contains("Cost-Based"))
            optimized++;
          for (final Object value : values) {
            final Map<String, Object> params = new HashMap<>();
            params.put("v", value);
            assertSameRows(query, params);
            answered += rowsOf(query, params).size();
          }
        }
      assertThat(optimized).as("statements the optimizer plans").isGreaterThan(shapes.size());
      assertThat(answered).as("rows answered: the comparison is not between empty answers").isPositive();
    }

    // Regression: #11904
    /**
     * A relationship the index of its type pins is a start of its own (#11481), and either endpoint of it may now have no label: the
     * seek binds both and the labelled one is checked. The answer is the one of the traditional plan, and of a scan that reads every
     * edge of the type for the same key.
     */
    @Test
    void anEdgeIndexSeedWithAnUnlabelledEndpointAnswersAsTheTraditionalPlan() {
      final List<String> shapes = List.of("MATCH (p:P)-[r:K]->(q) WHERE r.w = $v RETURN id(p) AS a, id(q) AS b, id(r) AS c",
          "MATCH (q)-[r:K]->(p:P) WHERE r.w = $v RETURN id(p) AS a, id(q) AS b, id(r) AS c",
          "MATCH (p:P)-[r:K]->(q) WHERE r.w IN [$v, 12] RETURN id(p) AS a, id(q) AS b, id(r) AS c",
          "MATCH (p:P)-[r:K]->(q)-[:L]->(s) WHERE r.w = $v RETURN id(p) AS a, id(q) AS b, id(r) AS c, id(s) AS d",
          "MATCH (p:P)<-[r:K]-(q) WHERE r.w = $v AND p.id < 150 RETURN id(p) AS a, id(q) AS b, id(r) AS c");
      long answered = 0;
      for (final String shape : shapes) {
        assertThat(explainOf(shape, Map.of("v", 5))).as(shape).contains("Cost-Based").contains("EdgeIndexSeek");
        for (final Object value : Arrays.asList(-1, 5, 14, 37, 150, 1000, 10.5, "zzz", true, null)) {
          final Map<String, Object> params = new HashMap<>();
          params.put("v", value);
          assertSameRows(shape, params);
          answered += rowsOf(shape, params).size();
          // what the seek must find: every K edge of that weight, read without the index
          if (value instanceof Integer && !shape.contains("IN [") && !shape.contains("-[:L]->") && !shape.contains("p.id < 150"))
            assertThat(rowsOf(shape, params)).as(shape + " " + value)
                .containsExactlyInAnyOrderElementsOf(rowsOf(shape.replace("r.w = $v", "r.w + 0 = $v"), params));
        }
      }
      assertThat(answered).as("rows answered: the comparison is not between empty answers").isPositive();
    }

    // Regression: #11904
    /**
     * A statement that writes after such a MATCH reaches the optimizer too, with its eagerness analysis and its deferred loading of
     * vertices: it leaves the graph as the traditional plan leaves it. Each statement runs in a transaction that is rolled back, so the
     * next starts from the same graph.
     */
    @Test
    void aStatementThatWritesAfterTheMatchLeavesTheGraphAsTheTraditionalPlanDoes() {
      // a value that depends on the row would be written by whichever of the rows reaching a vertex comes last, and no plan owes an order
      final List<String> statements = List.of("MATCH (p:P)-[:K]->(q) WHERE p.id < $v SET q.touched = 1 RETURN count(*) AS a",
          "MATCH (q)-[:K]->(p:P) WHERE p.id < $v SET q.touched = $v RETURN count(*) AS a",
          "MATCH (p:P)-[:K]->(q) WHERE p.id < $v DETACH DELETE q RETURN count(*) AS a",
          "MATCH (p:P)-[:K]->(q) WHERE p.id < $v CREATE (q)-[:L]->(:Z {n: p.id}) RETURN count(*) AS a",
          "MATCH (p:P)-[:K]->(q) WHERE p.id < $v MERGE (q)-[:L]->(p) RETURN count(*) AS a",
          "MATCH (p:P)-[:K]->(q) WHERE p.id < $v SET p.g = 100 + p.id RETURN count(*) AS a",
          // writes the key of the index it walks
          "MATCH (p:P)-[:K]->(q) WHERE p.g < $v SET p.g = p.g + 100 RETURN count(*) AS a");
      // the state of the graph a statement that writes nothing leaves, to tell the comparison is not between two untouched graphs
      final List<String> untouched = outcomeOfWriting("RETURN 1 AS a", Map.of()).subList(1, STATE.size() + 1);
      for (final String statement : statements) {
        assertThat(explainOf(statement, Map.of("v", 5))).as(statement).contains("Cost-Based");
        for (final int bound : new int[] { 0, 12, 100, 1000 })
          assertSameWrites(statement, Map.of("v", bound));
        assertThat(outcomeOfWriting(statement, Map.of("v", 1000)).subList(1, STATE.size() + 1)).as(statement + " writes")
            .isNotEqualTo(untouched);
      }
    }

    private void assertOptimized(final String query, final Map<String, Object> params, final String anchorOperator) {
      assertThat(explainOf(query, params)).as(query).contains("Cost-Based").contains(anchorOperator);
      assertSameRows(query, params);
    }

    /** A MATCH after a CALL keeps the traditional plan, and a leading CALL { RETURN 1 AS one } changes no row. */
    private void assertSameRows(final String query, final Map<String, Object> params) {
      final List<String> expected = rowsOf(STEPS + query, params);
      assertThat(explainOf(STEPS + query, params)).as(query).doesNotContain("Cost-Based");
      final List<String> actual = rowsOf(query, params);
      if (query.contains("ORDER BY"))
        assertThat(actual).as(query + " " + params).isEqualTo(expected);
      else
        assertThat(actual).as(query + " " + params).containsExactlyInAnyOrderElementsOf(expected);
    }

    /** What the graph holds after the statement ran, and what it returned: the same on the optimizer's plan as on the traditional one. */
    private void assertSameWrites(final String query, final Map<String, Object> params) {
      final List<String> expected = outcomeOfWriting(STEPS + query, params);
      assertThat(explainOf(STEPS + query, params)).as(query).doesNotContain("Cost-Based");
      assertThat(outcomeOfWriting(query, params)).as(query + " " + params).isEqualTo(expected);
    }

    private static final List<String> STATE = List.of("SELECT @rid AS a FROM P ORDER BY @rid", "SELECT @rid AS a FROM Q ORDER BY @rid",
        "SELECT @rid AS a, touched AS b, g AS c FROM P WHERE touched IS NOT NULL OR g >= 100 ORDER BY @rid",
        "SELECT @rid AS a, touched AS b, g AS c FROM Q WHERE touched IS NOT NULL OR g >= 100 ORDER BY @rid",
        "SELECT count(@rid) AS a FROM Z", "SELECT count(@rid) AS a FROM K", "SELECT count(@rid) AS a FROM L",
        "SELECT count(@rid) AS a FROM U");

    /**
     * Runs the statement in a transaction, reads the state of the graph and the rows it returned, and rolls the transaction back. The
     * rows of each read come in the order of the index that serves it, which is not what is compared.
     */
    private List<String> outcomeOfWriting(final String query, final Map<String, Object> params) {
      database.begin();
      try {
        final List<String> outcome = new ArrayList<>();
        outcome.add(String.join("\n", sortedRows(database.command("opencypher", query, params))));
        for (final String state : STATE)
          outcome.add(String.join("\n", sortedRows(database.query("sql", state))));
        return outcome;
      } finally {
        database.rollback();
      }
    }

    private static List<String> sortedRows(final ResultSet rs) {
      final List<String> rows = new ArrayList<>();
      try (rs) {
        while (rs.hasNext())
          rows.add(rs.next().toJSON().toString());
      }
      Collections.sort(rows);
      return rows;
    }

    private List<String> rowsOf(final String query, final Map<String, Object> params) {
      final List<String> rows = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher", query, params)) {
        while (rs.hasNext()) {
          final Result row = rs.next();
          final Object a = row.getProperty("a");
          final Object b = row.getProperty("b");
          final Object c = row.getProperty("c");
          rows.add(a + "|" + b + "|" + c);
        }
      }
      return rows;
    }

    private String explainOf(final String query, final Map<String, Object> params) {
      try (final ResultSet rs = database.query("opencypher", "EXPLAIN " + query, params)) {
        return rs.next().getProperty("executionPlanAsString");
      }
    }
  }

  /**
   * Issue #12149: a single hop from an unlabelled, unconstrained first node to a node a UNIQUE index pins used to scan every vertex
   * of every type (once per row after an UNWIND), expand all of them, and filter on the pinned node last. The step-based plan now
   * starts from the pinned node. Each test asserts which node the plan starts from (the first MATCH NODE step, and the rows it read
   * under PROFILE) and the answer, compared with the same pattern written from the pinned end.
   * <p>
   * The cost-based optimizer plans a plain MATCH of such a pattern from the labelled node by itself (issue #11904), so every query
   * here follows a {@code CALL { RETURN 1 AS one }}: a MATCH after a CALL stays on the step-based plan, which is the one under test.
   */
  @Nested
  class UnlabelledSourceReverse {
    private static final String PATH  = "./target/databases/cypher-unlabelled-source-reverse-12149";
    private static final String STEPS = "CALL { RETURN 1 AS one } ";
    private static final int    ITEMS = 60;

    private Database database;

    @BeforeEach
    void setUp() {
      final DatabaseFactory factory = new DatabaseFactory(PATH);
      if (factory.exists())
        factory.open().drop();
      database = factory.create();
      database.command("sql", "CREATE VERTEX TYPE Doc");
      database.command("sql", "CREATE PROPERTY Doc.key INTEGER");
      database.command("sql", "CREATE INDEX ON Doc (key) UNIQUE");
      database.command("sql", "CREATE PROPERTY Doc.grp INTEGER");
      database.command("sql", "CREATE INDEX ON Doc (grp) NOTUNIQUE");
      database.command("sql", "CREATE VERTEX TYPE Item");
      database.command("sql", "CREATE VERTEX TYPE Other");
      database.command("sql", "CREATE VERTEX TYPE Pair");
      database.command("sql", "CREATE PROPERTY Pair.a INTEGER");
      database.command("sql", "CREATE PROPERTY Pair.b INTEGER");
      database.command("sql", "CREATE INDEX ON Pair (a, b) UNIQUE");
      database.command("sql", "CREATE EDGE TYPE OF");
      database.command("sql", "CREATE EDGE TYPE U UNIDIRECTIONAL");
      database.command("sql", "CREATE EDGE TYPE P");
      database.command("sql", "CREATE EDGE TYPE C EXTENDS P UNIDIRECTIONAL");
      database.transaction(() -> {
        database.command("opencypher", "UNWIND range(0, 9) AS i CREATE (:Doc {key: i, grp: i % 2})");
        database.command("opencypher",
            "UNWIND range(1, $n) AS i MATCH (d:Doc {key: i % 10}) CREATE (:Item {i: i})-[:OF]->(d), (:Other {i: -i})-[:U]->(d)",
            Map.of("n", ITEMS));
        database.command("opencypher", "UNWIND range(0, 3) AS p CREATE (pr:Pair {a: p % 2, b: p}) CREATE (:Item {i: 1000 + p})-[:OF]->(pr)");
        // one hop type with a stored incoming side, one of its subtypes without
        database.command("opencypher", "MATCH (d:Doc {key: 8}) CREATE (:Item {i: 2008})-[:P]->(d), (:Other {i: 3008})-[:C]->(d)");
      });
    }

    @AfterEach
    void tearDown() {
      if (database != null) {
        database.drop();
        database = null;
      }
    }

    // Regression: #12149
    @Test
    void anInListOnTheUniqueKeyStartsFromTheTarget() {
      final String query = "MATCH (x)-[:OF]->(d:Doc) WHERE d.key IN $keys RETURN x.i AS i";
      final Map<String, Object> params = Map.of("keys", List.of(3, 4));

      assertStartsFrom(query, params, "MATCH NODE (d:Doc)", 2);
      assertThat(ints(STEPS + query, params)).hasSize(12)
          .containsExactlyInAnyOrderElementsOf(ints(STEPS + "MATCH (d:Doc)<-[:OF]-(x) WHERE d.key IN $keys RETURN x.i AS i", params));
    }

    // Regression: #12149
    @Test
    void anEqualityInTheWhereClauseStartsFromTheTarget() {
      final String query = "MATCH (x)-[:OF]->(d:Doc) WHERE d.key = $key RETURN x.i AS i";
      final Map<String, Object> params = Map.of("key", 5);

      assertStartsFrom(query, params, "MATCH NODE (d:Doc)", 1);
      assertThat(ints(STEPS + query, params)).containsExactlyInAnyOrder(5, 15, 25, 35, 45, 55);
    }

    // Regression: #12149
    @Test
    void anInlineKeyStartsFromTheTarget() {
      final String query = "MATCH (x)-[:OF]->(d:Doc {key: 7}) RETURN x.i AS i";

      assertStartsFrom(query, Map.of(), "MATCH NODE (d:Doc)", 1);
      assertThat(ints(STEPS + query, Map.of())).containsExactlyInAnyOrder(7, 17, 27, 37, 47, 57);
    }

    // Regression: #12149
    @Test
    void aKeyFromAnUnwindRowStartsFromTheTargetOncePerRow() {
      final String query = "UNWIND $keys AS k MATCH (x)-[:OF]->(:Doc {key: k}) RETURN x.i AS i";
      final Map<String, Object> params = Map.of("keys", List.of(1, 2, 99));

      // the optimizer looks the Doc up by the key of each row, then expands from it (#15778)
      final String plan = profile(query, params);
      assertThat(lineOf(plan, "IndexNestedLoopJoin")).as(plan).contains(":Doc) [index=Doc[key], key=k]");
      assertThat(plan).as(plan).doesNotContain("NodeByLabelScan").doesNotContain("AllNodesScan");
      assertThat(ints(query, params)).hasSize(12)
          .containsExactlyInAnyOrderElementsOf(ints("UNWIND $keys AS k MATCH (:Doc {key: k})<-[:OF]-(x) RETURN x.i AS i", params));

      final String withRow = "WITH 5 AS k MATCH (x)-[r:OF]->(:Doc {key: k}) RETURN x.i AS i";
      assertThat(lineOf(profile(withRow, Map.of()), "IndexNestedLoopJoin")).contains(":Doc) [index=Doc[key], key=k]");
      assertThat(ints(withRow, Map.of())).containsExactlyInAnyOrder(5, 15, 25, 35, 45, 55);

      // the steps start from the Doc once per row
      final String onTheSteps = "UNWIND $keys AS k MATCH (x)-[:OF]->(:Doc {key: k}) OPTIONAL MATCH /*steps*/ (x)-[:NONE]->(z) RETURN x.i AS i";
      final String stepPlan = profile(onTheSteps, params);
      assertThat(stepPlan).doesNotContain("Cost-Based");
      assertThat(stepPlan.indexOf(":Doc)")).as(stepPlan).isLessThan(stepPlan.indexOf("MATCH RELATIONSHIP"));
      assertThat(lineOf(stepPlan, ":Doc)")).as(stepPlan).contains("[index:").matches(".*, 2 rows\\)$");
      assertThat(ints(onTheSteps, params)).containsExactlyInAnyOrderElementsOf(ints(query, params));
    }

    // Regression: #12149
    @Test
    void aKeyFromAnEarlierClauseInTheWhereClauseStartsFromTheTarget() {
      // the issue lists the WHERE form with a value an earlier clause bound as well as the inline map
      final Map<String, Object> params = Map.of("keys", List.of(1, 2, 99));
      for (final String where : List.of("d.key = k", "k = d.key", "d.key IN [k]", "d.key IN [k, k + 100]")) {
        final String query = "UNWIND $keys AS k MATCH (x)-[:OF]->(d:Doc) WHERE " + where + " RETURN x.i AS i";

        final String plan = profile(query, params);
        if (where.contains(" IN "))
          // the optimizer seeks the list of each row in the index of the Doc, then expands from it (#15778)
          assertThat(lineOf(plan, "MultiTypeIndexNestedLoopJoin")).as(plan).contains("(d:Doc) [index: Doc[key]");
        else
          // the optimizer looks the Doc up by the key of each row, then expands from it (#15778)
          assertThat(lineOf(plan, "IndexNestedLoopJoin")).as(plan).contains("(d:Doc) [index=Doc[key], key=k]");
        assertThat(ints(query, params)).as(where).hasSize(12)
            .containsExactlyInAnyOrderElementsOf(ints("UNWIND $keys AS k MATCH (:Doc {key: k})<-[:OF]-(x) RETURN x.i AS i", params));
      }
    }

    // Regression: #12149
    @Test
    void aKeyThatIsNullOrOfAnotherKindAnswersAsTheWrittenOrderDoes() {
      // the seek of the pinned node must not turn a key that equals nothing into a key that equals something, nor the reverse
      final String reversed = STEPS + "MATCH (x)-[:OF]->(:Doc {key: $k}) RETURN x.i AS i";
      // the same statement kept in the order written by an equality on the first node
      final String written = STEPS + "MATCH (x)-[:OF]->(:Doc {key: $k}) WHERE x.i = x.i RETURN x.i AS i";

      final List<Object> keys = new ArrayList<>();
      keys.add(null);
      keys.add("2");
      keys.add("two");
      keys.add(2.5);
      keys.add(2.0);
      keys.add(List.of(2));
      keys.add(2);
      for (final Object key : keys) {
        final Map<String, Object> params = new HashMap<>();
        params.put("k", key);
        assertThat(lineOf(profile(reversed, params), "MATCH NODE")).as("key " + key).contains(":Doc)").doesNotContain("MATCH NODE (x");
        assertThat(lineOf(profile(written, params), "MATCH NODE")).as("key " + key).contains("MATCH NODE (x");
        assertThat(ints(reversed, params)).as("key " + key).containsExactlyInAnyOrderElementsOf(ints(written, params));
      }

      assertThat(ints(reversed, Map.of("k", 2))).containsExactlyInAnyOrder(2, 12, 22, 32, 42, 52);
      for (final Object key : new Object[] { "two", 2.5, List.of(2) })
        assertThat(ints(reversed, Map.of("k", key))).as("key " + key).isEmpty();
    }

    // Regression: #12149
    @Test
    void aCompositeUniqueKeyIsPinnedOnEveryColumnOrNotAtAll() {
      final String whole = "MATCH (x)-[:OF]->(p:Pair {a: 1, b: 3}) RETURN x.i AS i";
      assertStartsFrom(whole, Map.of(), "MATCH NODE (p:Pair)", 1);
      assertThat(ints(STEPS + whole, Map.of())).containsExactly(1003);

      final String wholeInWhere = "MATCH (x)-[:OF]->(p:Pair) WHERE p.a = 1 AND p.b = 3 RETURN x.i AS i";
      assertStartsFrom(wholeInWhere, Map.of(), "MATCH NODE (p:Pair)", 1);
      assertThat(ints(STEPS + wholeInWhere, Map.of())).containsExactly(1003);

      // one column of two does not pin a vertex: the written order stays
      final String partly = "MATCH (x)-[:OF]->(p:Pair {a: 1}) RETURN x.i AS i";
      assertKeepsTheWrittenOrder(partly, Map.of());
      assertThat(ints(STEPS + partly, Map.of())).containsExactlyInAnyOrder(1001, 1003);
    }

    // Regression: #12149
    @Test
    void anIncomingArrowIsWalkedTheOtherWay() {
      // the hop is written against the stored direction: no edge goes from a Doc to an Item
      final String query = "MATCH (x)<-[:OF]-(d:Doc {key: 2}) RETURN x.i AS i";
      assertStartsFrom(query, Map.of(), "MATCH NODE (d:Doc)", 1);
      assertThat(ints(STEPS + query, Map.of())).isEmpty();
    }

    // Regression: #12149
    @Test
    void aSubtypeWithoutAnIncomingSideIsStillRead() {
      // P stores both sides, its subtype C only the outgoing one: the hop over P reads the edges of both
      final String query = "MATCH (x)-[:P]->(d:Doc {key: 8}) RETURN x.i AS i";
      assertStartsFrom(query, Map.of(), "MATCH NODE (d:Doc)", 1);
      assertThat(ints(STEPS + query, Map.of())).containsExactlyInAnyOrder(2008, 3008);
      assertThat(ints(STEPS + "MATCH (d:Doc {key: 8})<-[:P]-(x) RETURN x.i AS i", Map.of())).containsExactlyInAnyOrder(2008, 3008);
    }

    // Regression: #12149
    @Test
    void aPredicateOnTheFirstNodeIsStillApplied() {
      final String query = "MATCH (x)-[:OF]->(d:Doc {key: 7}) WHERE x.i > 20 RETURN x.i AS i";
      assertStartsFrom(query, Map.of(), "MATCH NODE (d:Doc)", 1);
      assertThat(ints(STEPS + query, Map.of())).containsExactlyInAnyOrder(27, 37, 47, 57);

      final String named = "MATCH (x)-[r:OF]->(d:Doc {key: 7}) RETURN x.i AS i, type(r) AS t, startNode(r) = x AS fromX, endNode(r) = d AS toD";
      assertStartsFrom(named, Map.of(), "MATCH NODE (d:Doc)", 1);
      try (final ResultSet rs = database.query("opencypher", STEPS + named)) {
        int rows = 0;
        while (rs.hasNext()) {
          final var row = rs.next();
          assertThat(row.<String>getProperty("t")).isEqualTo("OF");
          assertThat(row.<Boolean>getProperty("fromX")).isTrue();
          assertThat(row.<Boolean>getProperty("toD")).isTrue();
          ++rows;
        }
        assertThat(rows).isEqualTo(6);
      }
    }

    // Regression: #12149
    @Test
    void theInternalNameOfAnAnonymousTargetIsNotProjected() {
      // the reversed plan names the anonymous target to start from it: RETURN * must not show that name, as it does not in the written order
      final String reversed = STEPS + "MATCH (x)-[:OF]->(:Doc {key: 7}) RETURN *";
      final String written = STEPS + "MATCH (x)-[:OF]->(:Doc {key: 7}) WHERE x.i = x.i RETURN *";
      assertThat(lineOf(profile(reversed, Map.of()), "MATCH NODE")).doesNotContain("MATCH NODE (x");

      final Set<String> columns = new HashSet<>();
      try (final ResultSet rs = database.query("opencypher", reversed)) {
        int rows = 0;
        while (rs.hasNext()) {
          columns.addAll(rs.next().getPropertyNames());
          ++rows;
        }
        assertThat(rows).isEqualTo(6);
      }
      final Set<String> writtenColumns = new HashSet<>();
      try (final ResultSet rs = database.query("opencypher", written)) {
        while (rs.hasNext())
          writtenColumns.addAll(rs.next().getPropertyNames());
      }
      assertThat(columns).isEqualTo(writtenColumns).contains("x");
      assertThat(columns).noneMatch(name -> name.startsWith(" "));
    }

    // Regression: #12149
    @Test
    void severalPatternsOfOneMatchAreEachStartedFromTheirTarget() {
      final String query = "MATCH (x)-[:OF]->(d:Doc {key: 7}), (y)-[:OF]->(e:Doc {key: 8}) RETURN x.i AS i, y.i AS j";
      final String plan = profile(STEPS + query, Map.of());
      assertThat(plan).doesNotContain("Cost-Based").doesNotContain("MATCH NODE (x").doesNotContain("MATCH NODE (y");
      assertThat(ints(STEPS + query, Map.of())).hasSize(36);

      // the second pattern ends on a node the first bound: the hop is walked from it, as before this change
      final String shared = "MATCH (x)-[:OF]->(d:Doc {key: 7}), (y)-[:OF]->(d) RETURN x.i AS i, y.i AS j";
      assertThat(ints(STEPS + shared, Map.of())).as("two distinct edges into one vertex: 6 * 5 ordered pairs").hasSize(30);
    }

    // Regression: #12149
    @Test
    void anythingElseKeepsTheWrittenOrder() {
      // a NOTUNIQUE key, a unidirectional type, an untyped hop, an extra label, a path variable, a variable-length hop, the first
      // node written again as the last, a first node a WHERE equality pins
      final List<String> queries = List.of(
          "MATCH (x)-[:OF]->(d:Doc {grp: 1}) RETURN x.i AS i",
          "MATCH (x)-[:U]->(d:Doc {key: 1}) RETURN x.i AS i",
          "MATCH (x)-->(d:Doc {key: 1}) RETURN x.i AS i",
          "MATCH (x)-[:OF]->(d:Doc:Item {key: 1}) RETURN x.i AS i",
          "MATCH p = (x)-[:OF]->(d:Doc {key: 1}) RETURN x.i AS i",
          "MATCH (x)-[:OF*1..2]->(d:Doc {key: 1}) RETURN x.i AS i",
          "MATCH (x)-[:OF]->(x:Doc {key: 1}) RETURN x.i AS i",
          "MATCH (x)-[:OF]->(d:Doc {key: 7}) WHERE x.i = 7 RETURN x.i AS i",
          "MATCH (x)-[:OF]->(d:Doc) WHERE d.key = 7 OR x.i = 7 RETURN x.i AS i");
      for (final String query : queries)
        assertKeepsTheWrittenOrder(query, Map.of());

      // on the steps an OPTIONAL MATCH binds its pattern in the order written, on the optimizer it starts from the Doc of the index
      assertThat(profile("OPTIONAL MATCH (x)-[:OF]->(d:Doc {key: 1}) RETURN x.i AS i", Map.of())).contains("NodeIndexSeek(d:Doc)");
      final String optional = "OPTIONAL MATCH /*steps*/ (x)-[:OF]->(d:Doc {key: 1}) RETURN x.i AS i";
      assertThat(lineOf(profile(optional, Map.of()), "MATCH NODE")).contains("MATCH NODE (x");

      assertThat(ints(STEPS + "MATCH (x)-[:U]->(d:Doc {key: 1}) RETURN x.i AS i", Map.of())).hasSize(6);
      assertThat(ints(STEPS + "MATCH (x)-[:OF]->(d:Doc {grp: 1}) RETURN x.i AS i", Map.of())).hasSize(30);
      assertThat(ints(STEPS + "MATCH (x)-[:OF]->(x:Doc {key: 1}) RETURN x.i AS i", Map.of())).isEmpty();
      assertThat(ints(STEPS + "MATCH (x)-[:OF]->(d:Doc {key: 7}) WHERE x.i = 7 RETURN x.i AS i", Map.of())).containsExactly(7);
    }

    // Regression: #12149
    @Test
    void aWriteAfterTheReversedMatchSeesEveryRowOnce() {
      // the walk reads the incoming edges of the node the statement then writes to: the rows are the ones the MATCH found
      database.transaction(() -> database.command("opencypher",
          STEPS + "MATCH (x)-[:OF]->(d:Doc {key: 7}) CREATE (:Item {i: -7})-[:OF]->(d)"));
      assertThat(ints(STEPS + "MATCH (x)-[:OF]->(d:Doc {key: 7}) WHERE x.i = -7 RETURN x.i AS i", Map.of())).hasSize(6);
      assertThat(ints("MATCH (d:Doc {key: 7})<-[:OF]-(x) RETURN x.i AS i", Map.of())).hasSize(12);

      database.transaction(() -> database.command("opencypher", STEPS + "MATCH (x)-[:OF]->(d:Doc {key: 7}) DETACH DELETE x"));
      assertThat(ints("MATCH (d:Doc {key: 7})<-[:OF]-(x) RETURN x.i AS i", Map.of())).isEmpty();
      assertThat(ints("MATCH (d:Doc {key: 6})<-[:OF]-(x) RETURN x.i AS i", Map.of())).hasSize(6);
    }

    private void assertStartsFrom(final String query, final Map<String, Object> params, final String firstNodeStep,
        final int rowsRead) {
      final String plan = profile(STEPS + query, params);
      assertThat(plan).as("the test is about the step-based plan").doesNotContain("Cost-Based");
      assertThat(lineOf(plan, "MATCH NODE")).as(plan).contains(firstNodeStep).contains("[index:").matches(".*, " + rowsRead + " rows\\)$");
      assertThat(plan.indexOf(firstNodeStep)).as(plan).isLessThan(plan.indexOf("MATCH RELATIONSHIP"));
    }

    private void assertKeepsTheWrittenOrder(final String query, final Map<String, Object> params) {
      final String plan = profile(STEPS + query, params);
      assertThat(plan).as("the test is about the step-based plan").doesNotContain("Cost-Based");
      assertThat(lineOf(plan, "MATCH NODE")).as(query + "\n" + plan).contains("MATCH NODE (x");
    }

    private static String lineOf(final String plan, final String text) {
      for (final String line : plan.split("\n"))
        if (line.contains(text))
          return line;
      return "";
    }

    private List<Integer> ints(final String query, final Map<String, Object> params) {
      final List<Integer> values = new ArrayList<>();
      try (final ResultSet rs = LegacySteps.queryAsMarked(database, query, params)) {
        while (rs.hasNext())
          values.add(((Number) rs.next().getProperty("i")).intValue());
      }
      return values;
    }

    private String profile(final String query, final Map<String, Object> params) {
      try (final ResultSet rs = LegacySteps.queryAsMarked(database, "PROFILE " + query, params)) {
        while (rs.hasNext())
          rs.next();
        return rs.getExecutionPlan().orElseThrow().prettyPrint(0, 2);
      }
    }

    /**
     * A user denied a vertex type reads the same rows through the walk from the pinned node as through the written order, which
     * scans the vertex types it may read: the vertices of the denied type are left out, the statement is not failed.
     */
    @Nested
    class RestrictedUser {
      private static final String ACL_PATH = "./target/databases/cypher-unlabelled-source-reverse-12149-acl";

      private DatabaseFactory factory;
      private Database        aclDatabase;

      @BeforeEach
      void setUp() {
        factory = new DatabaseFactory(ACL_PATH).setSecurity(db -> {
        });
        if (factory.exists())
          factory.open().drop();
        aclDatabase = factory.create();
        aclDatabase.command("sql", "CREATE VERTEX TYPE Doc");
        aclDatabase.command("sql", "CREATE PROPERTY Doc.key INTEGER");
        aclDatabase.command("sql", "CREATE INDEX ON Doc (key) UNIQUE");
        aclDatabase.command("sql", "CREATE VERTEX TYPE Item");
        aclDatabase.command("sql", "CREATE VERTEX TYPE Secret");
        aclDatabase.command("sql", "CREATE EDGE TYPE OF");
        aclDatabase.transaction(() -> aclDatabase.command("opencypher",
            "CREATE (d:Doc {key: 1}) CREATE (:Item {i: 1})-[:OF]->(d), (:Item {i: 2})-[:OF]->(d), (:Secret {i: 99})-[:OF]->(d)"));
      }

      @AfterEach
      void tearDown() {
        DatabaseContext.INSTANCE.getContext(aclDatabase.getDatabasePath()).setCurrentUser(null);
        aclDatabase.drop();
        factory.close();
      }

      // Regression: #12149
      @Test
      void aDeniedTypeOfTheFirstNodeIsNeverReadWhicheverPlanWalksToIt() {
        final String query = STEPS + "MATCH (x)-[:OF]->(d:Doc {key: 1}) RETURN x.i AS i";
        assertThat(aclInts(query)).containsExactlyInAnyOrder(1, 2, 99);

        bindUserDenying("Secret");
        final String outcome = outcomeOf(query);
        assertThat(outcome).as("a vertex of the denied type is never read").doesNotContain("99");
        // the cost-based optimizer starts from the pinned node as well, and so does a user who writes the pattern from that end
        assertThat(outcomeOf("MATCH (x)-[:OF]->(d:Doc {key: 1}) RETURN x.i AS i")).isEqualTo(outcome);
        assertThat(outcomeOf(STEPS + "MATCH (d:Doc {key: 1})<-[:OF]-(x) RETURN x.i AS i")).isEqualTo(outcome);

        // a statement that reads no property of the first node ends the same way in the three plans as well
        final String count = outcomeOf(STEPS + "MATCH (x)-[:OF]->(d:Doc {key: 1}) RETURN count(x) AS i");
        assertThat(outcomeOf("MATCH (x)-[:OF]->(d:Doc {key: 1}) RETURN count(x) AS i")).isEqualTo(count);
        assertThat(outcomeOf(STEPS + "MATCH (d:Doc {key: 1})<-[:OF]-(x) RETURN count(x) AS i")).isEqualTo(count);
      }

      // Regression: #12149
      @Test
      void aDeniedTypeOfTheTargetIsNeverRead() {
        bindUserDenying("Doc");
        final String outcome = outcomeOf(STEPS + "MATCH (x)-[:OF]->(d:Doc {key: 1}) RETURN x.i AS i");
        assertThat(outcome).as("no row of a denied target").isIn("[]", "SecurityException");
        assertThat(outcomeOf("MATCH (x)-[:OF]->(d:Doc {key: 1}) RETURN x.i AS i")).isEqualTo(outcome);
        assertThat(outcomeOf(STEPS + "MATCH (d:Doc {key: 1})<-[:OF]-(x) RETURN x.i AS i")).isEqualTo(outcome);
      }

      private void bindUserDenying(final String typeName) {
        final Set<Integer> deniedBuckets = new HashSet<>(aclDatabase.getSchema().getType(typeName).getBucketIds(false));
        DatabaseContext.INSTANCE.getContext(aclDatabase.getDatabasePath()).setCurrentUser(new SecurityDatabaseUser() {
          @Override
          public String getName() {
            return "restricted";
          }

          @Override
          public boolean requestAccessOnDatabase(final DATABASE_ACCESS access) {
            return true;
          }

          @Override
          public boolean requestAccessOnFile(final int fileId, final ACCESS access) {
            return !deniedBuckets.contains(fileId);
          }

          @Override
          public boolean requestAccessOnType(final String name, final ACCESS access) {
            return !typeName.equals(name);
          }

          @Override
          public long getResultSetLimit() {
            return -1L;
          }

          @Override
          public long getReadTimeout() {
            return -1L;
          }
        });
      }

      private List<Integer> aclInts(final String query) {
        final List<Integer> values = new ArrayList<>();
        try (final ResultSet rs = aclDatabase.query("opencypher", query)) {
          while (rs.hasNext())
            values.add(((Number) rs.next().getProperty("i")).intValue());
        }
        return values;
      }

      /** The rows of the statement, or the kind of the exception that ended it. */
      private String outcomeOf(final String query) {
        try {
          return String.valueOf(aclInts(query));
        } catch (final RuntimeException e) {
          return e.getClass().getSimpleName();
        }
      }
    }
  }
}
