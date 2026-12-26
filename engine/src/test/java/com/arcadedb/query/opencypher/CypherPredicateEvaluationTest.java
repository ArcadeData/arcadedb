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
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.Identifiable;
import com.arcadedb.database.RID;
import com.arcadedb.exception.CommandParsingException;
import com.arcadedb.exception.TypeMismatchException;
import com.arcadedb.function.CypherFunctionRegistry;
import com.arcadedb.function.StatelessFunction;
import com.arcadedb.function.sql.SQLFunctionAbstract;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.graph.olap.GraphAnalyticalView;
import com.arcadedb.graph.olap.GraphAnalyticalViewRegistry;
import com.arcadedb.query.opencypher.ast.CorrelatedSubqueryRewriter;
import com.arcadedb.query.sql.SQLQueryEngine;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultInternal;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import com.arcadedb.schema.VertexType;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * WHERE predicate evaluation: evaluated-once guarantees (WHERE and inline property maps), NOT pattern predicates, query rewriting,
 * relationship-type checks, chains of NOT and the truth value of a non-boolean value in a predicate position.
 * <p>
 * Each nested class holds the regression tests of the GitHub issue its name or its Javadoc carries.
 */
class CypherPredicateEvaluationTest {
  /**
   * Regression test for <a href="https://github.com/ArcadeData/arcadedb/issues/4405">issue #4405</a>:
   * Missed optimization - redundant AND-true OR-false branch raises ArcadeDB PROFILE rows.
   *
   * The predicate {@code base AND true OR false AND expr} should be simplified to {@code base}
   * at parse time before reaching the optimizer, so both the base and transformed queries
   * produce identical execution plans.
   */
  @Nested
  class Issue4405 {
    private Database database;

    @BeforeEach
    void setUp() {
      final DatabaseFactory factory = new DatabaseFactory("./target/databases/issue4405");
      if (factory.exists())
        factory.open().drop();
      database = factory.create();

      database.getSchema().createVertexType("L1");

      database.transaction(() -> {
        // Create vertices with k5 values: one matching -1 (used as a proxy for -1862396709),
        // several non-matching; plus k6 and k10 properties for the UNWIND.
        database.command("opencypher", "CREATE (:L1 {k5: -1, k6: 10, k10: 20})");
        database.command("opencypher", "CREATE (:L1 {k5: -1, k6: 11, k10: 21})");
        database.command("opencypher", "CREATE (:L1 {k5: 0,  k6: 12, k10: 22})");
        database.command("opencypher", "CREATE (:L1 {k5: 1,  k6: 13, k10: 23})");
        database.command("opencypher", "CREATE (:L1 {k5: 2,  k6: 14, k10: 24})");
      });
    }

    @AfterEach
    void tearDown() {
      if (database != null && database.isOpen())
        database.drop();
    }

    /**
     * Both the base query and the semantically-equivalent transformed query
     * ({@code base AND true OR false AND expr}) must return identical result sets.
     */
    @Test
    void baseAndTransformedQueryReturnSameResults() {
      final String baseQuery = """
          MATCH (n0 :L1)
          WHERE (n0.k5) = -1
          UNWIND [(n0.k6), (n0.k10)] AS a0
          RETURN a0
          """;

      final String transformedQuery = """
          MATCH (n0 :L1)
          WHERE ((n0.k5) = -1) AND true OR false AND (n0.k5 IS NULL OR n0.k5 IS NOT NULL)
          UNWIND [(n0.k6), (n0.k10)] AS a0
          RETURN a0
          """;

      final List<Object> baseResults = collectResults(baseQuery, "a0");
      final List<Object> transformedResults = collectResults(transformedQuery, "a0");

      assertThat(transformedResults)
          .as("transformed query (base AND true OR false AND expr) should return same rows as base query")
          .containsExactlyInAnyOrderElementsOf(baseResults);
    }

    /**
     * WHERE clause with only redundant boolean constants that simplify to false
     * (false OR false) should return no results.
     */
    @Test
    void whereAlwaysFalseReturnsEmpty() {
      final String query = "MATCH (n0 :L1) WHERE false OR false RETURN n0";

      try (final ResultSet rs = database.query("opencypher", query)) {
        assertThat(rs.hasNext()).as("WHERE false OR false should return no rows").isFalse();
      }
    }

    /**
     * WHERE clause with only redundant boolean constants that simplify to true
     * (true AND true) should return all vertices.
     */
    @Test
    void whereAlwaysTrueReturnsAll() {
      final String query = "MATCH (n0 :L1) WHERE true AND true RETURN n0";
      final List<Object> results = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher", query)) {
        while (rs.hasNext()) {
          results.add(rs.next().getProperty("n0"));
        }
      }
      assertThat(results).as("WHERE true AND true should return all 5 vertices").hasSize(5);
    }

    /**
     * WHERE predicate AND true should behave identically to the predicate alone.
     */
    @Test
    void predicateAndTrueEquivalentToPredicateAlone() {
      final String baseQuery = "MATCH (n0 :L1) WHERE n0.k5 = -1 RETURN n0";
      final String withTrueQuery = "MATCH (n0 :L1) WHERE n0.k5 = -1 AND true RETURN n0";

      final List<Object> base = collectResults(baseQuery, "n0");
      final List<Object> withTrue = collectResults(withTrueQuery, "n0");

      assertThat(withTrue)
          .as("predicate AND true must return same results as predicate alone")
          .containsExactlyInAnyOrderElementsOf(base);
      assertThat(withTrue).hasSize(2);
    }

    /**
     * WHERE predicate OR false should behave identically to the predicate alone.
     */
    @Test
    void predicateOrFalseEquivalentToPredicateAlone() {
      final String baseQuery = "MATCH (n0 :L1) WHERE n0.k5 = -1 RETURN n0";
      final String withFalseQuery = "MATCH (n0 :L1) WHERE n0.k5 = -1 OR false RETURN n0";

      final List<Object> base = collectResults(baseQuery, "n0");
      final List<Object> withFalse = collectResults(withFalseQuery, "n0");

      assertThat(withFalse)
          .as("predicate OR false must return same results as predicate alone")
          .containsExactlyInAnyOrderElementsOf(base);
      assertThat(withFalse).hasSize(2);
    }

    private List<Object> collectResults(final String query, final String propertyName) {
      final List<Object> results = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher", query)) {
        while (rs.hasNext()) {
          final Result row = rs.next();
          results.add(row.getProperty(propertyName));
        }
      }
      return results;
    }
  }

  /**
   * Regression test for issue #9202: the WHERE of a MATCH planned by the cost-based optimizer was evaluated twice, once by the
   * Filter of the physical plan and once by the FilterPropertiesStep added after the optimized match. A predicate that draws
   * rand() keeps a row with probability 0.5 when it is evaluated once and 0.25 when it is evaluated twice.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class Issue9202WhereEvaluatedOnce {
    private static final String DB_PATH = "./target/databases/issue9202";

    private Database database;

    @BeforeEach
    void setUp() {
      final DatabaseFactory factory = new DatabaseFactory(DB_PATH);
      if (factory.exists())
        factory.open().drop();
      database = factory.create();
      database.command("sql", "CREATE VERTEX TYPE P");
      database.command("sql", "CREATE EDGE TYPE K");
      database.begin();
      final RID[] v = new RID[1000];
      for (int i = 0; i < v.length; i++) {
        final MutableVertex mv = database.newVertex("P").set("id", (long) i);
        mv.save();
        v[i] = mv.getIdentity();
      }
      final Random r = new Random(3);
      for (int i = 0; i < 10_000; i++)
        v[r.nextInt(1000)].asVertex().newEdge("K", v[r.nextInt(1000)]);
      database.commit();
    }

    @AfterEach
    void tearDown() {
      if (database != null && database.isOpen())
        database.drop();
    }

    private long count(final String query) {
      try (final ResultSet rs = database.query("opencypher", query)) {
        return ((Number) rs.next().getProperty("n")).longValue();
      }
    }

    private String plan(final String query) {
      try (final ResultSet rs = database.query("opencypher", "EXPLAIN " + query)) {
        return rs.getExecutionPlan().map(p -> p.prettyPrint(0, 2)).orElse("");
      }
    }

    @Test
    void randPredicateKeepsHalfTheRows() {
      for (final String where : new String[] { "rand() < 0.5", "b.id >= 0 AND rand() < 0.5" }) {
        final String query = "MATCH (a:P)-[:K]->(b:P) WHERE " + where + " RETURN count(*) AS n";
        double sum = 0;
        for (int i = 0; i < 5; i++)
          sum += count(query) / 10_000.0;
        assertThat(sum / 5).as(where).isBetween(0.45, 0.55);
      }
    }

    @Test
    void planCarriesTheFilterOnce() {
      final String text = plan("MATCH (a:P)-[:K]->(b:P) WHERE b.id >= 0 AND rand() < 0.5 RETURN count(*) AS n");
      assertThat(text).contains("Filter [predicate=");
      assertThat(text).doesNotContain("FILTER WHERE");
    }

    @Test
    void secondMatchWhereIsAppliedOnce() {
      final String query = "MATCH (a:P) WHERE a.id < 100 MATCH (a)-[:K]->(b:P) WHERE rand() < 0.5 RETURN count(*) AS n";
      final long all = count("MATCH (a:P) WHERE a.id < 100 MATCH (a)-[:K]->(b:P) RETURN count(*) AS n");
      double sum = 0;
      for (int i = 0; i < 10; i++)
        sum += count(query) / (double) all;
      assertThat(sum / 10).isBetween(0.4, 0.6);
    }
  }

  /**
   * Issue #9390: a NOT pattern predicate over an edge type the Graph Analytical View lists answered as if the pair were connected when the
   * same MATCH also had a hop over an edge type the view does not list. The oracle is the same query without a view.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class Issue9390NotPatternPredicateUnlistedHop extends TestHelper {
    private static final String HOPS = "MATCH (t1:Tag)-[:LIKES]->(m:Message)<-[:REPLY_OF]-(c:Comment)<-[:HAS_TAG]-(t2:Tag) ";

    @Override
    protected void beginTest() {
      database.command("sql", "CREATE VERTEX TYPE Tag");
      database.command("sql", "CREATE VERTEX TYPE Message");
      database.command("sql", "CREATE VERTEX TYPE Comment EXTENDS Message");
      for (final String e : new String[] { "LIKES", "REPLY_OF", "HAS_TAG" })
        database.command("sql", "CREATE EDGE TYPE " + e);
      database.transaction(() -> {
        final RID t1 = database.newVertex("Tag").save().getIdentity();
        final RID t2 = database.newVertex("Tag").save().getIdentity();
        final RID m = database.newVertex("Message").save().getIdentity();
        final RID c = database.newVertex("Comment").save().getIdentity();
        t1.asVertex().newEdge("LIKES", m);
        c.asVertex().newEdge("REPLY_OF", m);
        t2.asVertex().newEdge("HAS_TAG", c);
      });
    }

    @Test
    void notPredicateOnListedTypeWithUnlistedHop() throws InterruptedException {
      assertAllAgree(HOPS + "WHERE NOT (c)<-[:HAS_TAG]-(t1) AND t1 <> t2 RETURN count(*) AS n", 1L);
      assertAllAgree(HOPS + "WHERE NOT (c)<-[:HAS_TAG]-(t1) RETURN count(*) AS n", 1L);
      assertAllAgree(HOPS + "WHERE NOT (t1)-[:HAS_TAG]->(c) AND t1 <> t2 RETURN count(*) AS n", 1L);
      assertAllAgree(HOPS + "WHERE NOT (c)<-[:HAS_TAG]-(t2) RETURN count(*) AS n", 0L);
      assertAllAgree(HOPS + "WHERE (c)<-[:HAS_TAG]-(t2) RETURN count(*) AS n", 1L);
      assertAllAgree(HOPS + "WHERE (c)<-[:HAS_TAG]-(t1) RETURN count(*) AS n", 0L);
    }

    private void assertAllAgree(final String query, final long expected) throws InterruptedException {
      assertThat(count(query)).as("no view").isEqualTo(expected);

      database.command("sql",
          "CREATE GRAPH ANALYTICAL VIEW gav VERTEX TYPES (Tag, Message, Comment) EDGE TYPES (HAS_TAG, REPLY_OF) UPDATE MODE OFF");
      final GraphAnalyticalView view = GraphAnalyticalViewRegistry.get(database, "gav");
      final long deadline = System.currentTimeMillis() + 60_000;
      while (!view.isReady() && System.currentTimeMillis() < deadline)
        Thread.sleep(20);
      assertThat(view.isReady()).isTrue();
      try {
        assertThat(count(query)).as("view without LIKES").isEqualTo(expected);
      } finally {
        database.command("sql", "DROP GRAPH ANALYTICAL VIEW gav");
      }
    }

    private long count(final String query) {
      try (final ResultSet rs = database.query("opencypher", query)) {
        return ((Number) rs.next().getProperty("n")).longValue();
      }
    }
  }

  /**
   * Issue #11102: on the traditional execution path a WHERE conjunct pushed into the {@code MatchNodeStep} that binds its
   * variable was evaluated a second time by the clause's {@code FilterPropertiesStep}, once per row that passed it. The
   * filter step now applies only the residual the node steps did not take, and is left out when nothing is left.
   * <p>
   * The work is counted, never timed: {@link #PROBE} counts its calls and answers true, so every call is a row the
   * predicate was asked about. A seeded {@code CALL () { }} body is planned on the traditional path, which is where the
   * double evaluation lived.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class Issue11102PushedWhereEvaluatedOnce {
    private static final String DB_PATH = "./target/databases/issue-11102";
    private static final String PROBE   = "issue11102.probe";
    private static final int    NODES   = 50;

    private static final AtomicLong PROBES = new AtomicLong();

    private Database database;

    @BeforeEach
    void setUp() {
      CypherFunctionRegistry.registerOrReplace(new StatelessFunction() {
        @Override
        public String getName() {
          return PROBE;
        }

        @Override
        public Object execute(final Object[] args, final CommandContext context) {
          PROBES.incrementAndGet();
          return true;
        }
      });

      final DatabaseFactory factory = new DatabaseFactory(DB_PATH);
      if (factory.exists())
        factory.open().drop();
      database = factory.create();

      database.command("sql", "CREATE VERTEX TYPE PwNode");
      database.command("sql", "CREATE VERTEX TYPE PwOther");
      database.command("sql", "CREATE EDGE TYPE PW_LINK");
      database.transaction(() -> {
        database.command("opencypher", "UNWIND range(1, $n) AS i CREATE (:PwNode {uid: i, grp: i % 5})", Map.of("n", NODES));
        database.command("opencypher", "UNWIND range(0, 4) AS i CREATE (:PwOther {grp: i})");
        database.command("opencypher", "MATCH (a:PwNode), (b:PwNode) WHERE b.uid = a.uid + 1 CREATE (a)-[:PW_LINK]->(b)");
      });
      PROBES.set(0);
    }

    @AfterEach
    void tearDown() {
      CypherFunctionRegistry.unregister(PROBE);
      if (database != null)
        database.drop();
    }

    @Test
    void theShapeOfTheReportCallsThePredicateOncePerRow() {
      // The report: 4 calls for 2 rows, 2 from the pushed filter and 2 from the clause filter
      assertThat(column("CALL () { MATCH (n:PwNode) WHERE " + PROBE + "(n) RETURN n.uid AS uid } RETURN uid LIMIT 2", "uid")).hasSize(2);
      assertThat(PROBES.get()).isEqualTo(2);

      PROBES.set(0);
      assertThat(column("CALL () { MATCH (n:PwNode) WHERE " + PROBE + "(n) RETURN n.uid AS uid } RETURN uid", "uid")).hasSize(NODES);
      assertThat(PROBES.get()).isEqualTo(NODES);
    }

    @Test
    void aPushedConjunctNextToAResidualOneIsEvaluatedOnce() {
      // probe(a) is pushed into the node step of a; a.grp = b.grp needs b, bound by the second pattern part, and stays
      final List<Object> rows = column("CALL () { MATCH (a:PwNode), (b:PwOther) WHERE " + PROBE
          + "(a) AND a.grp = b.grp RETURN a.uid AS uid } RETURN uid", "uid");
      assertThat(rows).hasSize(NODES);
      // a is scanned once and each a is asked once, whatever b it is later joined with
      assertThat(PROBES.get()).isEqualTo(NODES);
    }

    @Test
    void aConjunctOnTheFarEndOfAHopIsStillApplied() {
      // probe(a) is pushed into the source step; b.uid > 40 reads the hop's target, which no node step binds, and stays
      final List<Object> rows = column("CALL () { MATCH (a:PwNode)-[:PW_LINK]->(b:PwNode) WHERE " + PROBE
          + "(a) AND b.uid > 40 RETURN b.uid AS uid } RETURN uid ORDER BY uid", "uid");
      assertThat(rows).containsExactly(41L, 42L, 43L, 44L, 45L, 46L, 47L, 48L, 49L, 50L);
      // every source with an outgoing link is asked once (the last node has none, and is still asked once)
      assertThat(PROBES.get()).isEqualTo(NODES);
    }

    @Test
    void anOptionalMatchStillFiltersInsideItsChain() {
      final List<String> rows = rows("CALL () { MATCH (o:PwOther) OPTIONAL MATCH (n:PwNode) WHERE " + PROBE
          + "(n) AND n.grp = o.grp AND n.uid < 10 RETURN o.grp AS g, count(n) AS c } RETURN g, c ORDER BY g");
      assertThat(rows).containsExactly("0,1", "1,2", "2,2", "3,2", "4,2");
    }

    @Test
    void aShortestPathPredicateIsDecidedOnceThePathExists() {
      // length(p) reads the path, which the endpoints' node steps run before: it must stay with the clause's filter
      final String body = "MATCH p = shortestPath((a:PwNode {uid: 1})-[:PW_LINK*]->(b:PwNode {uid: 5})) WHERE length(p) > 2 "
          + "RETURN length(p) AS len";
      assertThat(column("CALL () { " + body + " } RETURN len", "len")).containsExactly(4L);
      assertThat(column(body, "len")).containsExactly(4L);
    }

    @Test
    void theAnswersMatchTheOptimizerPath() {
      // The same statements outside a CALL body take the optimizer path: both answers must agree
      final String[] bodies = {
          "MATCH (n:PwNode) WHERE n.uid > 45 RETURN n.uid AS uid",
          "MATCH (a:PwNode), (b:PwOther) WHERE a.uid < 8 AND a.grp = b.grp RETURN a.uid AS uid",
          "MATCH (a:PwNode)-[:PW_LINK]->(b:PwNode) WHERE a.uid > 44 AND b.uid < 49 RETURN b.uid AS uid",
          "MATCH (a:PwNode) WHERE a.uid = 3 OR a.uid = 7 RETURN a.uid AS uid",
          "MATCH (a:PwNode) WHERE NOT (a.grp = 1) AND a.uid <= 6 RETURN a.uid AS uid" };
      for (final String body : bodies) {
        final List<String> optimizer = sorted(rows(body));
        final List<String> traditional = sorted(rows("CALL () { " + body + " } RETURN uid"));
        assertThat(traditional).as(body).isNotEmpty().isEqualTo(optimizer);
      }
    }

    private static List<String> sorted(final List<String> rows) {
      final List<String> copy = new ArrayList<>(rows);
      copy.sort(null);
      return copy;
    }

    private List<Object> column(final String query, final String name) {
      final List<Object> values = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher", query)) {
        while (rs.hasNext())
          values.add(rs.next().getProperty(name));
      }
      return values;
    }

    private List<String> rows(final String query) {
      final List<String> rows = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher", query)) {
        while (rs.hasNext()) {
          final Result row = rs.next();
          final StringBuilder sb = new StringBuilder();
          for (final String name : row.getPropertyNames()) {
            if (!sb.isEmpty())
              sb.append(',');
            sb.append((Object) row.getProperty(name));
          }
          rows.add(sb.toString());
        }
      }
      return rows;
    }
  }

  /**
   * Regression test for issue #5360: a bare chain of NOT operators in a WHERE clause was collapsed to a
   * single NOT, so {@code WHERE NOT NOT n.flag} behaved like {@code WHERE NOT n.flag}. The grammar rule is
   * {@code expression9: NOT* expression8}, and the boolean branch of the AST builder applied the operator
   * once regardless of how many NOT tokens were matched. The projection branch already looped over the
   * tokens, which is why {@code RETURN NOT NOT n.flag} returned the right value while the filter did not.
   * Neo4j evaluates each NOT, so an even number of them is the identity on true/false and keeps null null.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class DoubleNot {
    private Database database;

    @BeforeEach
    void setUp() {
      database = new DatabaseFactory("./target/databases/testopencypher-doublenot5360").create();
      database.command("sql", "CREATE VERTEX TYPE BoolCase");
      database.command("sql", "CREATE PROPERTY BoolCase.id LONG");
      database.command("sql", "CREATE PROPERTY BoolCase.flag BOOLEAN");
      database.transaction(() -> {
        database.command("opencypher", "CREATE (:BoolCase {id: 1, flag: true})");
        database.command("opencypher", "CREATE (:BoolCase {id: 2, flag: false})");
        database.command("opencypher", "CREATE (:BoolCase {id: 3})");
      });
    }

    @AfterEach
    void tearDown() {
      if (database != null) {
        database.drop();
        database = null;
      }
    }

    private List<Long> ids(final String cypher) {
      final List<Long> result = new ArrayList<>();
      final ResultSet rs = database.query("opencypher", cypher);
      while (rs.hasNext())
        result.add(((Number) rs.next().getProperty("id")).longValue());
      return result;
    }

    // Regression: #5360
    @Test
    void bareDoubleNotInWhereMustNotCollapseToSingleNot() {
      // Query A: the baseline, only the true flag passes.
      assertThat(ids("MATCH (n:BoolCase) WHERE n.flag RETURN n.id AS id ORDER BY id")).containsExactly(1L);

      // Query B: double negation is the identity, so the same row must come back. It used to return id=2.
      assertThat(ids("MATCH (n:BoolCase) WHERE NOT NOT n.flag RETURN n.id AS id ORDER BY id")).containsExactly(1L);

      // Control: the parenthesized form always worked.
      assertThat(ids("MATCH (n:BoolCase) WHERE NOT (NOT n.flag) RETURN n.id AS id ORDER BY id")).containsExactly(1L);
    }

    // Regression: #5360
    @Test
    void oddAndEvenNotChainsInWhere() {
      assertThat(ids("MATCH (n:BoolCase) WHERE NOT n.flag RETURN n.id AS id ORDER BY id")).containsExactly(2L);
      assertThat(ids("MATCH (n:BoolCase) WHERE NOT NOT NOT n.flag RETURN n.id AS id ORDER BY id")).containsExactly(2L);
      assertThat(ids("MATCH (n:BoolCase) WHERE NOT NOT NOT NOT n.flag RETURN n.id AS id ORDER BY id")).containsExactly(1L);
    }

    // Regression: #5360
    @Test
    void doubleNotOnComparisonInWhere() {
      assertThat(ids("MATCH (n:BoolCase) WHERE NOT NOT n.id = 2 RETURN n.id AS id ORDER BY id")).containsExactly(2L);
      assertThat(ids("MATCH (n:BoolCase) WHERE NOT NOT n.id > 1 RETURN n.id AS id ORDER BY id")).containsExactly(2L, 3L);
    }

    // Regression: #5360
    @Test
    void doubleNotCombinedWithAndOr() {
      assertThat(ids("MATCH (n:BoolCase) WHERE NOT NOT n.flag AND n.id = 1 RETURN n.id AS id ORDER BY id")).containsExactly(1L);
      assertThat(ids("MATCH (n:BoolCase) WHERE n.id = 3 OR NOT NOT n.flag RETURN n.id AS id ORDER BY id")).containsExactly(1L, 3L);
    }

    // Regression: #5360
    @Test
    void doubleNotOnConstantWithoutGraphData() {
      // The reproducer without graph data: NOT NOT false is false, so no row must be returned.
      final ResultSet rs = database.query("opencypher", "WITH false AS p WHERE NOT NOT p RETURN p");
      assertThat(rs.hasNext()).isFalse();

      final ResultSet rs2 = database.query("opencypher", "WITH true AS p WHERE NOT NOT p RETURN p");
      assertThat(rs2.hasNext()).isTrue();
      assertThat((Boolean) rs2.next().getProperty("p")).isTrue();
    }

    // Regression: #5360
    @Test
    void doubleNotOnNullStaysNullAndFiltersOut() {
      // n.flag is null on id=3: NOT NOT null is null, which is not true, so the row is filtered out.
      assertThat(ids("MATCH (n:BoolCase) WHERE NOT NOT n.flag RETURN n.id AS id ORDER BY id")).doesNotContain(3L);

      final ResultSet rs = database.query("opencypher",
          "MATCH (n:BoolCase) WHERE n.id = 3 RETURN NOT NOT n.flag AS doubleNot");
      assertThat(rs.hasNext()).isTrue();
      final Result row = rs.next();
      assertThat((Object) row.getProperty("doubleNot")).isNull();
    }

    // Regression: #5360
    @Test
    void doubleNotOnIndexedPropertyGoesThroughThePlanner() {
      database.command("sql", "CREATE INDEX ON BoolCase (id) UNIQUE");
      assertThat(ids("MATCH (n:BoolCase) WHERE NOT NOT n.id = 2 RETURN n.id AS id ORDER BY id")).containsExactly(2L);
      assertThat(ids("MATCH (n:BoolCase) WHERE NOT n.id = 2 RETURN n.id AS id ORDER BY id")).containsExactly(1L, 3L);
    }

    // Regression: #5360
    @Test
    void doubleNotOnPatternPredicate() {
      database.command("sql", "CREATE EDGE TYPE Knows");
      database.transaction(() -> database.command("opencypher",
          "MATCH (a:BoolCase {id: 1}), (b:BoolCase {id: 2}) CREATE (a)-[:Knows]->(b)"));

      assertThat(ids("MATCH (n:BoolCase) WHERE (n)-[:Knows]->() RETURN n.id AS id ORDER BY id")).containsExactly(1L);
      assertThat(ids("MATCH (n:BoolCase) WHERE NOT (n)-[:Knows]->() RETURN n.id AS id ORDER BY id")).containsExactly(2L, 3L);
      assertThat(ids("MATCH (n:BoolCase) WHERE NOT NOT (n)-[:Knows]->() RETURN n.id AS id ORDER BY id")).containsExactly(1L);
    }

    // Regression: #5360
    @Test
    void doubleNotInProjectionKeepsWorking() {
      final ResultSet rs = database.query("opencypher",
          "MATCH (n:BoolCase) RETURN n.id AS id, n.flag AS flag, NOT NOT n.flag AS doubleNot ORDER BY id");
      final List<Object> doubleNots = new ArrayList<>();
      while (rs.hasNext())
        doubleNots.add(rs.next().getProperty("doubleNot"));
      assertThat(doubleNots).containsExactly(true, false, null);
    }
  }

  /**
   * Issue #11760: a non-Boolean value in a predicate position was true under OR (any non-null value was truthy) and false
   * under WHERE (only {@code true} passed), so the same integer answered both ways. A predicate now takes the value the way
   * Neo4j's runtime does, checked against Neo4j 2026.09: a BOOLEAN is itself, null is unknown, a LIST is true when it is not
   * empty, and anything else (INTEGER, FLOAT, STRING, MAP, NODE, ...) is a type error, wherever the predicate sits.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class NonBooleanPredicate extends TestHelper {

    @Override
    protected void beginTest() {
      database.transaction(() -> database.command("opencypher",
          "CREATE (:Node {id: 1, v: 1, b: true, l: [1, 2], s: 'a'}), (:Node {id: 2, v: 2, b: false, l: [], s: ''}), "
              + "(:Node {id: 3, v: 3, b: true, l: [3], s: 'c'})"));
    }

    // Regression: #11760
    @Test
    void anIntegerUnderOrIsATypeError() {
      assertTypeError("UNWIND [3] AS x RETURN (x OR false) AS r", "INTEGER");
      // a literal operand is refused before anything runs, as Neo4j's semantic analysis does
      assertRefusedAtParse("RETURN 1 OR false AS r");
      assertRefusedAtParse("RETURN 0 OR false AS r");
      assertTypeError("UNWIND ['a'] AS x RETURN x OR false AS r", "STRING");
    }

    // Regression: #11760
    @Test
    void anIntegerInWhereIsATypeError() {
      assertTypeError("MATCH (n:Node) WHERE n.v RETURN n.id ORDER BY n.id", "INTEGER");
      assertTypeError("MATCH (n:Node) WHERE n.l[0] RETURN n.id ORDER BY n.id", "INTEGER");
      assertTypeError("MATCH (n:Node) WHERE n.v + 1 RETURN n.id ORDER BY n.id", "INTEGER");
      assertTypeError("MATCH (n:Node) WHERE 1 RETURN n.id", "INTEGER");
      assertTypeError("MATCH (n:Node) WHERE 0 RETURN n.id", "INTEGER");
      assertTypeError("MATCH (n:Node) WHERE n.s RETURN n.id", "STRING");
      assertTypeError("MATCH (n:Node) WHERE n RETURN n.id", "NODE");
      assertTypeError("UNWIND [1.5] AS x WITH x WHERE x RETURN x", "FLOAT");
      assertTypeError("UNWIND [{a: 1}] AS x WITH x WHERE x RETURN x", "MAP");
    }

    // Regression: #11760
    /** Every operand that is evaluated is checked, whichever operator joins it. */
    @Test
    void everyLogicalOperatorChecksItsOperands() {
      assertTypeError("UNWIND [1] AS x RETURN x AND false AS r", "INTEGER");
      assertTypeError("UNWIND [1] AS x RETURN NOT x AS r", "INTEGER");
      assertTypeError("UNWIND [1] AS x RETURN x XOR true AS r", "INTEGER");
      assertTypeError("MATCH (n:Node) WHERE n.v OR false RETURN n.id", "INTEGER");
      assertTypeError("MATCH (n:Node) WHERE NOT n.v RETURN n.id", "INTEGER");
      // ids 1 and 3 have b = true, so the AND reads n.v there (id 2, b = false, decides it without n.v)
      assertTypeError("MATCH (n:Node) WHERE n.b AND n.v RETURN n.id", "INTEGER");
    }

    // Regression: #11760
    /**
     * A literal operand is refused before anything runs, in either order and in WHERE as in RETURN, so the short-circuit cannot
     * decide whether {@code false AND 1} fails (checked against Neo4j 2026.09, which refuses all of these at parse time).
     */
    @Test
    void aLiteralOperandIsRefusedInEitherOrder() {
      final List<String> notRefused = new ArrayList<>();
      for (final String query : new String[] { "RETURN true OR 1 AS r", "RETURN false AND 1 AS r", "RETURN 1 AND false AS r",
          "MATCH (n:Node) WHERE false AND 1 RETURN n.id", "MATCH (n:Node) WHERE true OR 1 RETURN n.id",
          "MATCH (n:Node) WHERE 1 AND false RETURN n.id", "MATCH (n:Node) WHERE NOT 'a' RETURN n.id",
          "MATCH (n:Node) WHERE n.b OR [1] RETURN n.id", "MATCH (n:Node) WHERE true OR {a: 1} RETURN n.id",
          // nested: the simplifier folds the outer OR to true, so the operands are checked before it runs
          "MATCH (n:Node) WHERE true OR (1 AND false) RETURN n.id", "MATCH (n:Node) WHERE false AND (n.b OR 'a') RETURN n.id",
          "MATCH (n:Node) WHERE true OR NOT (false AND 2.5) RETURN n.id",
          // a + with a list literal is a list, any other arithmetic a number
          "MATCH (n:Node) WHERE n.b AND [1] + [2] RETURN n.id", "MATCH (n:Node) WHERE n.b AND n.l + [1] RETURN n.id",
          "MATCH (n:Node) WHERE n.b AND n.v * 2 RETURN n.id", "RETURN [1] + [2] OR false AS r" }) {
        try {
          rows(query);
          notRefused.add(query + " -> ran");
        } catch (final CommandParsingException e) {
          assertThat(e.getMessage()).as(query).contains("Expected Boolean");
        } catch (final RuntimeException e) {
          notRefused.add(query + " -> " + e);
        }
      }
      assertThat(notRefused).as("literal operands not refused before running").isEmpty();
      // a Boolean or null literal stays an operand
      assertThat(ids("MATCH (n:Node) WHERE n.b AND true OR null RETURN n.id AS id ORDER BY id")).containsExactly(1L, 3L);
    }

    // Regression: #11760
    /**
     * A {@code +} whose operand types are known only at run time may be a list concatenation, which a predicate takes by whether it
     * is empty, as in Neo4j 2026.09 ({@code n.l + n.l} on the ids whose list is not empty); anything else it adds up to is refused
     * when it runs.
     */
    @Test
    void aConcatenationOfUnknownTypesIsLeftToTheRun() {
      assertThat(ids("MATCH (n:Node) WHERE n.b AND n.l + n.l RETURN n.id AS id ORDER BY id")).containsExactly(1L, 3L);
      assertTypeError("MATCH (n:Node) WHERE n.b AND n.s + n.s RETURN n.id", "STRING");
    }

    // Regression: #11760
    /**
     * A variable operand the other operand already decided is not evaluated, so it is not checked: Neo4j answers
     * {@code true OR n.v} with true and {@code false AND n.v} with false on every row as well. AND and OR keep their
     * short-circuit, which saves the subquery of a costly operand (issue #9579).
     */
    @Test
    void anOperandTheOtherAlreadyDecidedIsNotEvaluated() {
      assertThat(ids("MATCH (n:Node) WHERE true OR n.v RETURN n.id AS id ORDER BY id")).containsExactly(1L, 2L, 3L);
      assertThat(ids("MATCH (n:Node) WHERE false AND n.v RETURN n.id AS id")).isEmpty();
      for (final Result row : rows("MATCH (n:Node) RETURN true OR n.v AS r"))
        assertThat(row.<Boolean>getProperty("r")).isTrue();
    }

    // Regression: #11760
    @Test
    void caseWhenAndListPredicatesCheckTheirCondition() {
      assertTypeError("UNWIND [1] AS x RETURN CASE WHEN x THEN 'y' ELSE 'n' END AS r", "INTEGER");
      assertTypeError("UNWIND [1] AS x RETURN [y IN [1, 2] WHERE x] AS r", "INTEGER");
      assertTypeError("RETURN any(y IN [1, 2] WHERE y) AS r", "INTEGER");
    }

    // Regression: #11760
    @Test
    void aBooleanPredicateStillWorks() {
      assertThat(ids("MATCH (n:Node) WHERE n.b RETURN n.id AS id ORDER BY id")).containsExactly(1L, 3L);
      assertThat(ids("MATCH (n:Node) WHERE NOT n.b RETURN n.id AS id ORDER BY id")).containsExactly(2L);
      assertThat(ids("MATCH (n:Node) WHERE n.b OR false RETURN n.id AS id ORDER BY id")).containsExactly(1L, 3L);
      assertThat(single("UNWIND [true] AS x RETURN CASE WHEN x THEN 'y' ELSE 'n' END AS r").<String>getProperty("r")).isEqualTo("y");
    }

    // Regression: #11760
    /** A null predicate is unknown: no row in WHERE, null under OR with false, the ELSE branch of a CASE. */
    @Test
    void aNullPredicateIsUnknown() {
      assertThat(ids("MATCH (n:Node) WHERE n.missing RETURN n.id AS id")).isEmpty();
      assertThat(single("UNWIND [null] AS x RETURN (x OR false) AS r").<Object>getProperty("r")).isNull();
      assertThat(single("UNWIND [null] AS x RETURN (x OR true) AS r").<Boolean>getProperty("r")).isTrue();
      assertThat(single("UNWIND [null] AS x RETURN CASE WHEN x THEN 'y' ELSE 'n' END AS r").<String>getProperty("r")).isEqualTo("n");
    }

    // Regression: #11760
    /** Neo4j's runtime takes a stored list as a predicate by whether it is empty, in WHERE and under NOT and OR alike. */
    @Test
    void aListPredicateIsTrueWhenNotEmpty() {
      assertThat(ids("MATCH (n:Node) WHERE n.l RETURN n.id AS id ORDER BY id")).containsExactly(1L, 3L);
      assertThat(ids("MATCH (n:Node) WHERE NOT n.l RETURN n.id AS id ORDER BY id")).containsExactly(2L);
      assertThat(ids("MATCH (n:Node) WHERE n.l OR false RETURN n.id AS id ORDER BY id")).containsExactly(1L, 3L);
    }

    // Regression: #11760
    /**
     * The parser took {@code COUNT { ... } > 0} written as an operand of AND/OR for the bare COUNT, dropping the comparison:
     * the count was then a non-Boolean, true under the old truthiness whatever it was, so a count of zero passed.
     */
    @Test
    void aCountComparisonUnderAndOrKeepsItsComparison() {
      assertThat(single("RETURN COUNT { MATCH (m:Missing) } > 0 AND true AS r").<Boolean>getProperty("r")).isFalse();
      assertThat(single("RETURN true AND COUNT { MATCH (m:Missing) } > 0 AS r").<Boolean>getProperty("r")).isFalse();
      assertThat(single("RETURN COUNT { MATCH (m:Missing) } = 0 OR false AS r").<Boolean>getProperty("r")).isTrue();
      assertThat(single("RETURN null OR COUNT { MATCH (n:Node) } > 0 AS r").<Boolean>getProperty("r")).isTrue();
      assertThat(ids("MATCH (n:Node) WHERE n.b AND COUNT { MATCH (m:Missing) } > 0 RETURN n.id AS id")).isEmpty();

      // the guard compares token text, which carries no whitespace: every spacing of the comparison reads the same
      for (final String comparison : new String[] { "COUNT{MATCH (m:Missing)}>0", "COUNT { MATCH (m:Missing) } >  0",
          "COUNT {\n  MATCH (m:Missing)\n}\n>\n0", "COUNT\t{ MATCH (m:Missing) }\t> 0" }) {
        assertThat(single("RETURN " + comparison + " AND true AS r").<Boolean>getProperty("r")).as(comparison).isFalse();
        assertThat(single("RETURN true AND " + comparison + " AS r").<Boolean>getProperty("r")).as(comparison).isFalse();
      }
    }

    // Regression: #11760
    /** A BINARY value is one opaque value in openCypher, not a list: a predicate refuses it. */
    @Test
    void aBinaryPredicateIsATypeError() {
      assertThatThrownBy(() -> {
        try (final ResultSet rs = database.query("opencypher", "RETURN $b OR false AS r", Map.of("b", new byte[] { 1 }))) {
          rs.next();
        }
      }).isInstanceOf(TypeMismatchException.class).hasMessageContaining("expected Boolean");
    }

    // Regression: #11760
    /** The inline WHERE of a node pattern is a predicate position too. */
    @Test
    void anInlinePatternWhereChecksItsCondition() {
      assertTypeError("MATCH (n:Node WHERE n.v) RETURN n.id", "INTEGER");
      assertThat(ids("MATCH (n:Node WHERE n.b) RETURN n.id AS id ORDER BY id")).containsExactly(1L, 3L);
    }

    // Regression: #11760
    /**
     * The exact guard on block constructs: every other shape (parenthesised, inside a function argument, under a postfix) is
     * reached by the descent of the grammar and keeps what surrounds the construct.
     */
    @Test
    void blockConstructsKeepWhatSurroundsThem() {
      assertThat(single("RETURN (COUNT { MATCH (m:Missing) }) > 0 AND true AS r").<Boolean>getProperty("r")).isFalse();
      assertThat(single("RETURN (CASE WHEN true THEN 1 ELSE 0 END) = 1 AND true AS r").<Boolean>getProperty("r")).isTrue();
      assertThat(single("RETURN CASE WHEN true THEN 1 ELSE 0 END = 0 OR false AS r").<Boolean>getProperty("r")).isFalse();
      assertThat(single("RETURN coalesce(EXISTS { MATCH (n:Node) }, false) AND true AS r").<Boolean>getProperty("r")).isTrue();
      assertThat(single("RETURN size(COLLECT { MATCH (n:Node) RETURN n.id }) = 3 AND true AS r").<Boolean>getProperty("r")).isTrue();
      assertThat(single("RETURN COLLECT { MATCH (n:Node) RETURN n.id ORDER BY n.id }[0] AS r").<Number>getProperty("r").longValue())
          .isEqualTo(1L);
      assertThat(single("RETURN EXISTS { MATCH (m:Missing) } OR false AS r").<Boolean>getProperty("r")).isFalse();
    }

    private void assertTypeError(final String query, final String type) {
      assertThatThrownBy(() -> rows(query)).as(query)
          .isInstanceOf(TypeMismatchException.class)
          .hasMessageContaining("expected Boolean")
          .hasMessageContaining(type);
    }

    private void assertRefusedAtParse(final String query) {
      assertThatThrownBy(() -> rows(query)).as(query)
          .isInstanceOf(CommandParsingException.class)
          .hasMessageContaining("Expected Boolean");
    }

    private List<Long> ids(final String query) {
      final List<Long> out = new ArrayList<>();
      for (final Result row : rows(query))
        out.add(row.<Number>getProperty("id").longValue());
      return out;
    }

    private Result single(final String query) {
      final List<Result> rows = rows(query);
      assertThat(rows).hasSize(1);
      return rows.getFirst();
    }

    private List<Result> rows(final String query) {
      final List<Result> out = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher", query)) {
        while (rs.hasNext())
          out.add(rs.next());
      }
      return out;
    }
  }

  /**
   * Regression test for issue #12179: the inline property map of {@code MATCH (a:N {k: expr})} was evaluated once to look the
   * vertex up (index seek or scan hash) and again to check every candidate, so a non-deterministic expression drew two values
   * and the vertex found with the first was rejected by the second: {@code UNWIND range(1, 2000) AS j MATCH (a:N {k:
   * toInteger(rand() * 10)})} over keys 0..9 counted about 200 instead of 2000.
   */
  @Nested
  class InlinePropertyEvaluatedOnce extends TestHelper {
    private static final String FUNCTION = "issue12179Counted";
    // an undotted name must be a Cypher function: a SQL function is called through the sql. prefix
    private static final String CALL     = "sql." + FUNCTION;

    private final AtomicInteger calls = new AtomicInteger();

    @BeforeEach
    void registerCountingFunction() {
      database.command("sql", "CREATE VERTEX TYPE Indexed");
      database.command("sql", "CREATE PROPERTY Indexed.k INTEGER");
      database.command("sql", "CREATE INDEX ON Indexed (k) UNIQUE");
      database.command("sql", "CREATE VERTEX TYPE Plain");
      database.transaction(() -> {
        database.command("opencypher", "UNWIND range(0, 9) AS i CREATE (:Indexed {k: i})");
        database.command("opencypher", "UNWIND range(0, 9) AS i CREATE (:Plain {k: i})");
      });

      // returns its argument and counts the calls: the number of times the inline expression is evaluated
      ((SQLQueryEngine) database.getQueryEngine("sql")).getFunctionFactory().register(new SQLFunctionAbstract(FUNCTION) {
        @Override
        public Object execute(final Object self, final Identifiable currentRecord, final Object currentResult, final Object[] params,
            final CommandContext context) {
          calls.incrementAndGet();
          return params[0];
        }

        @Override
        public String getSyntax() {
          return FUNCTION + "(<value>)";
        }
      });
    }

    @AfterEach
    void unregisterCountingFunction() {
      ((SQLQueryEngine) database.getQueryEngine("sql")).getFunctionFactory().unregister(FUNCTION);
    }

    private long count(final String query) {
      try (final ResultSet rs = database.query("opencypher", query)) {
        return ((Number) rs.next().getProperty("n")).longValue();
      }
    }

    // Regression: #12179
    @Test
    void randomKeyFindsAVertexOnEveryRow() {
      for (final String type : new String[] { "Indexed", "Plain" })
        assertThat(count("UNWIND range(1, 2000) AS j MATCH (a:" + type + " {k: toInteger(rand() * 10)}) RETURN count(a) AS n"))
            .as(type).isEqualTo(2000L);
    }

    // Regression: #12179
    @Test
    void inlineExpressionIsEvaluatedOncePerRow() {
      for (final String type : new String[] { "Indexed", "Plain" }) {
        calls.set(0);
        assertThat(count("UNWIND range(1, 100) AS j MATCH (a:" + type + " {k: " + CALL + "(j % 10)}) RETURN count(a) AS n"))
            .as(type).isEqualTo(100L);
        assertThat(calls.get()).as(type).isEqualTo(100);
      }
    }

    // Regression: #12179
    /**
     * The WHERE form evaluates the value once per candidate, as written (Neo4j filters the same way): ten candidates per row, each
     * kept with probability 1/10, so about one match per row. Seeking the index with one draw and filtering with another kept
     * about one in ten (198 of 2000). The bounds are seven standard deviations of the binomial count either side of 2000.
     */
    @Test
    void randomKeyInWhereKeepsOneMatchPerRow() {
      for (final String type : new String[] { "Indexed", "Plain" })
        assertThat(count("UNWIND range(1, 2000) AS j MATCH (a:" + type + ") WHERE a.k = toInteger(rand() * 10) RETURN count(a) AS n"))
            .as(type).isBetween(1700L, 2300L);
    }

    // Regression: #12179
    /**
     * A deterministic WHERE equality is still sought in the index: only a value whose second evaluation can differ is left to the
     * filter, so the fix costs no seek of the statements that never had the defect.
     */
    @Test
    void deterministicWhereEqualityIsStillSoughtInTheIndex() {
      final String query = "UNWIND range(0, 9) AS j MATCH (a:Indexed) WHERE a.k = j % 10 RETURN count(a) AS n";
      assertThat(count(query)).isEqualTo(10L);
      try (final ResultSet rs = database.query("opencypher", "PROFILE " + query)) {
        while (rs.hasNext())
          rs.next();
        assertThat(rs.getExecutionPlan().orElseThrow().prettyPrint(0, 2)).contains("Indexed[k]");
      }
    }

    // Regression: #12179
    /**
     * The leading prefix of a composite index (issue #11576) is tried after every whole-key seek found nothing, and is a lookup of its
     * own: it has to take the value resolved once for the row too. Each prefix holds two entries, so every row keeps two matches
     * (a seek of one draw checked with another kept about one row in ten).
     */
    @Test
    void compositeIndexPrefixIsSoughtWithTheValueOfTheRow() {
      database.command("sql", "CREATE VERTEX TYPE Pair");
      database.command("sql", "CREATE PROPERTY Pair.a INTEGER");
      database.command("sql", "CREATE PROPERTY Pair.b INTEGER");
      database.command("sql", "CREATE INDEX ON Pair (a, b) NOTUNIQUE");
      database.transaction(
          () -> database.command("opencypher", "UNWIND range(0, 9) AS i UNWIND range(0, 1) AS m CREATE (:Pair {a: i, b: m})"));

      assertThat(count("UNWIND range(1, 2000) AS j MATCH (p:Pair {a: toInteger(rand() * 10)}) RETURN count(p) AS n")).isEqualTo(4000L);

      // the whole key, with one part drawn and one fixed
      assertThat(count("UNWIND range(1, 2000) AS j MATCH (p:Pair {a: toInteger(rand() * 10), b: 1}) RETURN count(p) AS n"))
          .isEqualTo(2000L);

      calls.set(0);
      assertThat(count("UNWIND range(1, 100) AS j MATCH (p:Pair {a: " + CALL + "(j % 10), b: " + CALL + "(j % 2)}) RETURN count(p) AS n"))
          .isEqualTo(100L);
      assertThat(calls.get()).isEqualTo(200);
    }

    // Regression: #12179
    /**
     * A node that names no type is sought in the index of each bucket it reads (issue #12522), with the value resolved once for the
     * row: the one every candidate is then checked with. Plain is emptied so no bucket is walked and the index answers every row.
     */
    @Test
    void unlabelledNodeIsSoughtWithTheValueOfTheRow() {
      database.transaction(() -> database.command("sql", "DELETE FROM Plain"));
      assertThat(count("UNWIND range(1, 2000) AS j MATCH (a {k: toInteger(rand() * 10)}) RETURN count(a) AS n")).isEqualTo(2000L);

      calls.set(0);
      assertThat(count("UNWIND range(1, 100) AS j MATCH (a {k: " + CALL + "(j % 10)}) RETURN count(a) AS n")).isEqualTo(100L);
      assertThat(calls.get()).isEqualTo(100);
    }
  }

  /** A parenthesized true/false/null literal in WHERE is not a node pattern. */
  @Nested
  class ParenthesizedBooleanLiteral extends TestHelper {
    // Regression: #8994
    @Test
    void parenthesizedBooleanLiteralInWhere() {
      database.transaction(() -> database.command("opencypher", "CREATE (:N {id: 1}), (:N {id: 2}), (:N {id: 3})"));
      assertThat(column("WITH 1 AS x WHERE (true) RETURN x", "x")).containsExactly(1L);
      assertThat(column("WITH 1 AS x WHERE NOT (true) RETURN x", "x")).isEmpty();
      assertThat(column("WITH 1 AS x WHERE NOT (false) RETURN x", "x")).containsExactly(1L);
      assertThat(column("MATCH (n:N) WITH n WHERE n.id > 1 AND (true) RETURN n.id AS id ORDER BY id", "id")).containsExactly(2, 3);
      assertThat(column("MATCH (n:N) WHERE n.id > 1 AND (true) RETURN n.id AS id ORDER BY id", "id")).containsExactly(2, 3);
      assertThat(column("MATCH (n:N) WHERE (n.id = 1) OR (false) RETURN n.id AS id ORDER BY id", "id")).containsExactly(1);
      assertThat(column("MATCH (n:N) WHERE (null) RETURN n.id AS id", "id")).isEmpty();
      assertThat(column("MATCH (n:N) WHERE (TRUE) RETURN n.id AS id ORDER BY id", "id")).containsExactly(1, 2, 3);
      assertThat(column("MATCH (n:N) WHERE (Null) RETURN n.id AS id", "id")).isEmpty();
    }

    // Regression: #8994
    @Test
    void backtickQuotedKeywordIsAVariableNotALiteral() {
      // (`true`) is the node pattern of a variable named true, so it is refused as a predicate just like (n)
      assertThatThrownBy(() -> column("MATCH (`true`) WHERE (`true`) RETURN 1 AS v", "v")).isInstanceOf(CommandParsingException.class);
    }

    // Regression: #8994
    @Test
    void parenthesizedVariableStartingWithKeywordIsStillAPattern() {
      assertThatThrownBy(() -> column("MATCH (trueish) WHERE (trueish) RETURN trueish", "trueish"))
          .isInstanceOf(CommandParsingException.class);
    }

    private List<Object> column(final String query, final String column, final Object... params) {
      final List<Object> out = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher", query, params)) {
        while (rs.hasNext()) {
          final Result r = rs.next();
          out.add(r.getProperty(column));
        }
      }
      return out;
    }
  }

  // Regression: #14169
  /**
   * Issue #14169: a pattern predicate that names a bound relationship variable and is not answered by the one-hop edge walk (it has
   * more than one hop, or does not start at a bound node) failed with VariableTypeConflict when it was evaluated: it was run as a
   * text query that pins every outer variable with a node pattern. It now runs from the pattern itself, with the row as a seed, as
   * the EXISTS { } it stands for does. Expected answers are Neo4j 5.26's.
   *
   * @author lvca (l.garulli@arcadedata.com)
   */
  @Nested
  class PatternPredicateBoundRelationship extends TestHelper {
    @Override
    protected void beginTest() {
      database.transaction(() -> database.command("opencypher",
          "CREATE (:P {id: 1})-[:R {w: 1}]->(:P {id: 2})-[:R {w: 2}]->(:P {id: 3}), (:P {id: 4})"));
    }

    @Test
    void aPredicateStartingAtAnAnonymousNodeMatchesTheBoundRelationship() {
      assertThat(ids("MATCH (a:P)-[r:R]->(b:P) WHERE ()-[r]->() RETURN a.id AS v ORDER BY v")).containsExactly(1L, 2L);
      assertThat(ids("MATCH (a:P)-[r:R]->(b:P) WHERE NOT ()-[r]->() RETURN a.id AS v ORDER BY v")).isEmpty();
      assertThat(ids("MATCH (a:P)-[r:R]->(b:P) WHERE ()<-[r]-() RETURN a.id AS v ORDER BY v")).containsExactly(1L, 2L);
      assertThat(ids("MATCH (a:P)-[r:R]->(b:P) WHERE ()-[r]-() RETURN a.id AS v ORDER BY v")).containsExactly(1L, 2L);
      assertThat(ids("MATCH (a:P)-[r:R]->(b:P) WHERE ()-[r:R]->() RETURN a.id AS v ORDER BY v")).containsExactly(1L, 2L);
      assertThat(ids("MATCH (a:P)-[r:R]->(b:P) WHERE ()-[r:R {w: 1}]->() RETURN a.id AS v ORDER BY v")).containsExactly(1L);
      assertThat(ids("MATCH (a:P)-[r:R]->(b:P) WHERE (:P)-[r]->() RETURN a.id AS v ORDER BY v")).containsExactly(1L, 2L);
      assertThat(ids("MATCH (a:P)-[r:R]->(b:P) WHERE ()-[r]->(b) RETURN a.id AS v ORDER BY v")).containsExactly(1L, 2L);
      assertThat(ids("MATCH (a:P)-[r:R]->(b:P) WHERE ()-[r]->() AND a.id = 1 RETURN a.id AS v ORDER BY v")).containsExactly(1L);
      // the relationship is the bound one: its other endpoint is not just any node
      assertThat(ids("MATCH (a:P)-[r:R]->(b:P) WHERE ()-[r]->(a) RETURN a.id AS v ORDER BY v")).isEmpty();
    }

    @Test
    void aMultiHopPredicateMatchesTheBoundRelationship() {
      assertThat(ids("MATCH (a:P)-[r:R]->(b:P) WHERE (a)-[r]->(b)-[]->(:P) RETURN a.id AS v ORDER BY v")).containsExactly(1L);
      assertThat(ids("MATCH (a:P)-[r:R]->(b:P) WHERE NOT (a)-[r]->(b)-->() RETURN a.id AS v ORDER BY v")).containsExactly(2L);
    }

    @Test
    void theOtherPositionsOfAPatternPredicateMatchTheBoundRelationship() {
      try (final ResultSet rs = database.query("opencypher",
          "MATCH (a:P)-[r:R]->(b:P) RETURN a.id AS id, CASE WHEN ()-[r]->() THEN 1 ELSE 0 END AS f ORDER BY id")) {
        assertThat(rs.stream().map(row -> List.of(row.<Number>getProperty("id").longValue(), row.<Number>getProperty("f").longValue())).toList())
            .containsExactly(List.of(1L, 1L), List.of(2L, 1L));
      }
      assertThat(ids("MATCH (a:P)-[r:R]->(b:P) WITH r, a WHERE ()-[r]->() RETURN a.id AS v ORDER BY v")).containsExactly(1L, 2L);
    }

    @Test
    void aPredicateOverNodesOnlyStillAnswersAsBefore() {
      assertThat(ids("MATCH (n:P) WHERE ()-[:R]->(n) RETURN n.id AS v ORDER BY v")).containsExactly(2L, 3L);
      assertThat(ids("MATCH (n:P) WHERE (n)-[:R]->()-[:R]->() RETURN n.id AS v ORDER BY v")).containsExactly(1L);
      assertThat(ids("MATCH (n:P) WHERE NOT ()-[:R]->(n) RETURN n.id AS v ORDER BY v")).containsExactly(1L, 4L);
      assertThat(ids("MATCH (n:P) WHERE ()-[:R {w: 2}]->(n) RETURN n.id AS v ORDER BY v")).containsExactly(3L);
    }

    private List<Long> ids(final String query) {
      try (final ResultSet rs = database.query("opencypher", query, Map.of())) {
        return rs.stream().map(row -> row.<Number>getProperty("v").longValue()).toList();
      }
    }
  }

  // Regression: #13967 (#13930, #13931, #13932)
  /**
   * Issue #13967: a name that is in scope inside a pattern predicate or a pattern comprehension refers to the outer binding, and
   * the answer does not depend on what an unrelated outer variable is called.
   * <ul>
   * <li>#13930: a relationship variable bound to one edge was not compared with the edge walked, so the pattern matched every
   * edge of the right shape, and the comprehension rebound the variable to the walked edge (also when it was bound to null)</li>
   * <li>#13931: an outer relationship whose name occurred in the text of the pattern (a property key, a type, a word of a string)
   * was pinned as a node, so the predicate was false for every row</li>
   * <li>#13932: an outer name that needs backticks was spliced bare into the text the predicate was run as, a syntax error</li>
   * </ul>
   * Expected answers are Neo4j's.
   *
   * @author lvca (l.garulli@arcadedata.com)
   */
  @Nested
  class PatternOuterBindings extends TestHelper {
    @Override
    protected void beginTest() {
      database.transaction(() -> {
        database.command("opencypher", "CREATE (:P {n: 'A'})-[:K {w: 1}]->(:P {n: 'B'})");
        database.command("opencypher", "CREATE (:P {n: 'C'})-[:K {w: 2}]->(:P {n: 'D'})");
        database.command("opencypher",
            "CREATE (:Q {n: 'A'})-[:J {w: 1}]->(:Q {n: 'B'})-[:J {w: 3}]->(:Q {n: 'E'})-[:J {w: 5}]->(:Q {n: 'F'})");
      });
    }

    private static final String BOUND = "MATCH ()-[r:K {w: 1}]->() WITH r MATCH (x:P) ";
    private static final String NULL  = "OPTIONAL MATCH (:P {n: 'A'})-[r:Nope]->() WITH r MATCH (x:P) ";

    @Test
    void aBoundRelationshipIsTheOnlyEdgeEveryFormOfThePatternAccepts() {
      assertThat(names(BOUND + "WHERE (x)-[r]->() RETURN x.n AS v ORDER BY v")).containsExactly("A");
      assertThat(names(BOUND + "WHERE exists((x)-[r]->()) RETURN x.n AS v ORDER BY v")).containsExactly("A");
      assertThat(names(BOUND + "WHERE EXISTS { (x)-[r]->() } RETURN x.n AS v ORDER BY v")).containsExactly("A");
      assertThat(names(BOUND + "WHERE NOT (x)-[r]->() RETURN x.n AS v ORDER BY v")).containsExactly("B", "C", "D");
      assertThat(names(BOUND + "WHERE size([(x)-[r]->(y) | y]) > 0 RETURN x.n AS v ORDER BY v")).containsExactly("A");
      assertThat(names(BOUND + "WHERE size([(x)-[r]->() | 1]) > 0 RETURN x.n AS v ORDER BY v")).containsExactly("A");
      assertThat(names(BOUND + "WHERE count { (x)-[r]->() } > 0 RETURN x.n AS v ORDER BY v")).containsExactly("A");
    }

    @Test
    void aBoundRelationshipIsHonouredInEveryDirectionAndWithItsOwnConstraints() {
      assertThat(names(BOUND + "WHERE (x)<-[r]-() RETURN x.n AS v ORDER BY v")).containsExactly("B");
      assertThat(names(BOUND + "WHERE (x)-[r]-() RETURN x.n AS v ORDER BY v")).containsExactly("A", "B");
      assertThat(names(BOUND + "WHERE (x)-[r:K]->() RETURN x.n AS v ORDER BY v")).containsExactly("A");
      assertThat(names(BOUND + "WHERE (x)-[r {w: 1}]->() RETURN x.n AS v ORDER BY v")).containsExactly("A");
      assertThat(names(BOUND + "WHERE (x)-[r {w: 2}]->() RETURN x.n AS v ORDER BY v")).isEmpty();
      assertThat(names(BOUND + "WHERE (x)-[r:J]->() RETURN x.n AS v ORDER BY v")).isEmpty();
      assertThat(names(BOUND + "WHERE (x)-[r]->(:P {n: 'B'}) RETURN x.n AS v ORDER BY v")).containsExactly("A");
      assertThat(names(BOUND + "WHERE (x)-[r]->(:P {n: 'D'}) RETURN x.n AS v ORDER BY v")).isEmpty();
      assertThat(names(BOUND + ", (y:P) WHERE (x)-[r]->(y) RETURN x.n + y.n AS v ORDER BY v")).containsExactly("AB");
      assertThat(names(BOUND + ", (y:P) WHERE (y)<-[r]-(x) RETURN x.n + y.n AS v ORDER BY v")).containsExactly("AB");
      // the same clause chain, with no WITH between the two
      assertThat(names("MATCH (:P {n: 'A'})-[r]->() MATCH (x:P) WHERE (x)-[r]->() RETURN x.n AS v ORDER BY v")).containsExactly("A");
    }

    @Test
    void aComprehensionKeepsTheBoundRelationship() {
      assertThat(lists(BOUND + "RETURN x.n AS k, [(x)-[r]->(y) | r.w] AS v ORDER BY k"))
          .containsExactly(List.of(1), List.of(), List.of(), List.of());
      assertThat(lists(BOUND + "RETURN x.n AS k, [(x)<-[r]-(y) | y.n] AS v ORDER BY k"))
          .containsExactly(List.of(), List.of("A"), List.of(), List.of());
      assertThat(lists(BOUND + "RETURN x.n AS k, [(x)-[r]-(y) | y.n] AS v ORDER BY k"))
          .containsExactly(List.of("B"), List.of("A"), List.of(), List.of());
      assertThat(lists(BOUND + "RETURN x.n AS k, [(x)-[r {w: 2}]->(y) | y.n] AS v ORDER BY k"))
          .containsExactly(List.of(), List.of(), List.of(), List.of());
      assertThat(lists(BOUND + "RETURN x.n AS k, [p = (x)-[r]->(y) | length(p)] AS v ORDER BY k"))
          .containsExactly(List.of(1L), List.of(), List.of(), List.of());
      // an uncorrelated start walks every candidate, and still takes the bound edge only
      assertThat(lists("MATCH ()-[r:K {w: 1}]->() RETURN 1 AS k, [(s:P)-[r]->(y) | s.n + y.n] AS v")).containsExactly(List.of("AB"));
    }

    @Test
    void aRelationshipBoundToNullMatchesNothing() {
      assertThat(names(NULL + "WHERE (x)-[r]->() RETURN x.n AS v ORDER BY v")).isEmpty();
      assertThat(names(NULL + "WHERE exists((x)-[r]->()) RETURN x.n AS v ORDER BY v")).isEmpty();
      assertThat(names(NULL + "WHERE EXISTS { (x)-[r]->() } RETURN x.n AS v ORDER BY v")).isEmpty();
      assertThat(names(NULL + "WHERE NOT (x)-[r]->() RETURN x.n AS v ORDER BY v")).containsExactly("A", "B", "C", "D");
      assertThat(lists(NULL + "RETURN x.n AS k, [(x)-[r]->(y) | y.n] AS v ORDER BY k"))
          .containsExactly(List.of(), List.of(), List.of(), List.of());
      assertThat(lists(NULL + "RETURN x.n AS k, [(x)-[r]-(y) | y.n] AS v ORDER BY k"))
          .containsExactly(List.of(), List.of(), List.of(), List.of());
    }

    @Test
    void aFreshRelationshipNameStillMatchesEveryEdge() {
      assertThat(lists(BOUND + "RETURN x.n AS k, [(x)-[s]->(y) | s.w] AS v ORDER BY k"))
          .containsExactly(List.of(1), List.of(), List.of(2), List.of());
      assertThat(names(BOUND + "WHERE (x)-->() RETURN x.n AS v ORDER BY v")).containsExactly("A", "C");
      assertThat(names(BOUND + "WHERE EXISTS { (x)-[s]->() } RETURN x.n AS v ORDER BY v")).containsExactly("A", "C");
    }

    @Test
    void theNameOfAnUnrelatedOuterRelationshipDoesNotChangeThePredicate() {
      // an unused name, a property key of the pattern, its relationship types, a label, a word of a string literal, quoted names
      for (final String name : List.of("e", "w", "K", "J", "P", "A", "n", "`a b`", "`a-b`", "`a.b`", "`a``b`", "`w v`")) {
        final String outer = "MATCH ()-[" + name + ":K {w: 2}]->() WITH " + name + " ";
        assertThat(names(outer + "MATCH (y:P) WHERE ()-[:K {w: 1}]->(y) RETURN y.n AS v ORDER BY v")).as(name).containsExactly("B");
        assertThat(names(outer + "MATCH (y:P) WHERE NOT ()-[:K {w: 1}]->(y) RETURN y.n AS v ORDER BY v")).as(name)
            .containsExactly("A", "C", "D");
        assertThat(names(outer + "MATCH (y:P) WHERE ()-[:K]->(y) RETURN y.n AS v ORDER BY v")).as(name).containsExactly("B", "D");
        assertThat(names(outer + "MATCH (y:P) WHERE (:P {n: 'A'})-[:K]->(y) RETURN y.n AS v ORDER BY v")).as(name).containsExactly("B");
        assertThat(names(outer + "MATCH (x:Q) WHERE (x)-[:J {w: 1}]->()-[:J]->() RETURN x.n AS v ORDER BY v")).as(name)
            .containsExactly("A");
        assertThat(names(outer + "MATCH (x:Q) WHERE NOT (x)-[:J {w: 1}]->()-[:J]->() RETURN x.n AS v ORDER BY v")).as(name)
            .containsExactly("B", "E", "F");
        // with no WITH: the relationship variable of the MATCH itself
        assertThat(names("MATCH (a:Q)-[" + name + ":J]->(b) WHERE NOT (b)-[:J {w: 3}]->()-[:J]->() RETURN a.n AS v, " + name
            + ".w AS ww ORDER BY v")).as(name).containsExactly("B", "E");
      }
    }

    @Test
    void anOuterNameThatNeedsBackticksIsReadByThePredicate() {
      for (final String name : List.of("y", "`y z`", "`y-z`", "`y.z`", "`y``z`")) {
        assertThat(names("MATCH (" + name + ":P) WHERE ()-[:K]->(" + name + ") RETURN " + name + ".n AS v ORDER BY v")).as(name)
            .containsExactly("B", "D");
        assertThat(names("MATCH (" + name + ":P) WHERE (:P)-[:K]->(" + name + ") RETURN " + name + ".n AS v ORDER BY v")).as(name)
            .containsExactly("B", "D");
        assertThat(names("MATCH (" + name + ":Q) WHERE (" + name + ")-[:J]->()-[:J]->() RETURN " + name + ".n AS v ORDER BY v"))
            .as(name).containsExactly("A", "B");
        assertThat(names("WITH 1 AS " + name + " MATCH (a:Q) WHERE (a)-[:J {w: " + name + "}]->()-[:J]->() RETURN a.n AS v"))
            .as(name).containsExactly("A");
        assertThat(names("WITH 1 AS " + name + " MATCH (a:P) WHERE ()-[:K {w: " + name + "}]->(a) RETURN a.n AS v")).as(name)
            .containsExactly("B");
      }
    }

    /**
     * The text correlation a subquery body with no parsed form still takes: a spliced name is quoted when it needs to be, a
     * parameter is never named after a variable, and a relationship comes into scope as a value, never as a node pattern.
     */
    @Test
    void theTextCorrelationQuotesNamesAndKeepsARelationshipARelationship() {
      final Identifiable a = single("MATCH (x:P {n: 'A'}) RETURN x AS v");
      final Identifiable b = single("MATCH (x:P {n: 'B'}) RETURN x AS v");
      final Identifiable heavy = single("MATCH ()-[r:K {w: 2}]->() RETURN r AS v");
      final Identifiable light = single("MATCH ()-[r:K {w: 1}]->() RETURN r AS v");

      // a node under a name that needs backticks, one of them a backtick
      for (final String name : List.of("x", "x y", "x`y")) {
        final String quoted = "`" + name.replace("`", "``") + "`";
        final String body = "MATCH (" + quoted + ")-[:K]->(t) RETURN t.n AS v";
        assertThat(correlated(body, name, a)).as(name).containsExactly("B");
        assertThat(correlated(body, name, b)).as(name).isEmpty();
      }
      // a scalar under such a name
      assertThat(correlated("MATCH (s:P)-[:K {w: `w v`}]->() RETURN s.n AS v", "w v", 2)).containsExactly("C");
      // a relationship whose name is only a property key, a type or a word of a string in the body
      assertThat(correlated("MATCH (:P)-[:K {w: 1}]->(t) RETURN t.n AS v", "w", heavy)).containsExactly("B");
      assertThat(correlated("MATCH (:P {n: 'A'})-[:K]->(t) RETURN t.n AS v", "K", heavy)).containsExactly("B");
      assertThat(correlated("MATCH (:P {n: 'A'})-[:K]->(t) RETURN t.n AS v", "A", heavy)).containsExactly("B");
      // a relationship the body reuses as a relationship
      assertThat(correlated("MATCH (s:P)-[r]->() RETURN s.n AS v", "r", light)).containsExactly("A");
      assertThat(correlated("MATCH (s:P)-[`r s`]->() RETURN s.n AS v", "r s", heavy)).containsExactly("C");
    }

    /** A generated parameter never takes the name of one the caller passes: the body reads the caller's value. */
    @Test
    void theTextCorrelationLeavesTheParametersOfTheCallerAlone() {
      final ResultInternal row = new ResultInternal();
      row.setProperty("x", 1);
      final Map<String, Object> params = CorrelatedSubqueryRewriter.newParams(null);
      params.put("__exists_0", 2);
      final String rewritten = CorrelatedSubqueryRewriter.correlate("WITH x WHERE x = $__exists_0 RETURN 1 AS v", row, "__exists_", params,
          (patterns, text) -> text);
      assertThat(params).containsEntry("__exists_0", 2).containsEntry("__exists_1", 1);
      try (final ResultSet rs = database.query("opencypher", rewritten, params)) {
        assertThat(rs.hasNext()).isFalse();
      }
    }

    /** The inline WHERE of a node filters it wherever the predicate starts from, and so does a label only the statement's run knows. */
    @Test
    void anInlineWhereOrADynamicLabelOfANodeFiltersThePredicate() {
      for (final String pattern : List.of("(WHERE x.n = 'B')-[:K]->(x)", "(:P WHERE x.n = 'B')-[:K]->(x)", "(x)<-[:K]-(WHERE x.n = 'B')",
          "(:$('P') WHERE x.n = 'B')-[:K]->(x)", "()-[:K]->(x WHERE x.n = 'B')"))
        assertThat(names("MATCH (x:P) WHERE " + pattern + " RETURN x.n AS v ORDER BY v")).as(pattern).containsExactly("B");
      for (final String pattern : List.of("(WHERE false)-[:K]->(x)", "(:$('Q'))-[:K]->(x)", "(:$('Q'))-[:K]->(x:P)", "(x)<-[:K]-(:$('Q'))",
          "()-[:K]->(x WHERE x.n = 'Z')"))
        assertThat(names("MATCH (x:P) WHERE " + pattern + " RETURN x.n AS v ORDER BY v")).as(pattern).isEmpty();
      assertThat(names("MATCH (x:P) WHERE (:$('P'))-[:K]->(x) RETURN x.n AS v ORDER BY v")).containsExactly("B", "D");
      assertThat(names("MATCH (x:Q) WHERE (:Q WHERE x.n = 'E')-[:J]->()-[:J]->(x) RETURN x.n AS v ORDER BY v")).containsExactly("E");
      assertThat(names("MATCH (x:Q) WHERE (x)-[:J]->(WHERE x.n = 'A')-[:J]->() RETURN x.n AS v ORDER BY v")).containsExactly("A");
      // a relationship the row binds takes the same path
      assertThat(names(BOUND + "WHERE (x WHERE x.n = 'C')-[r]->() RETURN x.n AS v ORDER BY v")).isEmpty();
      assertThat(names(BOUND + "WHERE (x)-[r]->(:$('Q')) RETURN x.n AS v ORDER BY v")).isEmpty();
    }

    /** Two lightweight edges between the same vertices have one RID and are two relationships: the hop takes the bound one only. */
    @Test
    void aComprehensionTellsTheBoundLightweightEdgeFromItsTwin() {
      database.command("sql", "CREATE EDGE TYPE LT LIGHTWEIGHT");
      for (int i = 0; i < 2; i++)
        database.transaction(() -> database.command("opencypher", "MATCH (a:P {n: 'A'}), (b:P {n: 'B'}) CREATE (a)-[:LT]->(b)"));
      assertThat(lists("MATCH (:P {n: 'A'})-[r:LT]->() WITH r MATCH (x:P {n: 'A'}) RETURN 1 AS k, [(x)-[r]->(y) | y.n] AS v"))
          .containsExactly(List.of("B"), List.of("B"));
    }

    private List<String> correlated(final String body, final String name, final Object value) {
      final ResultInternal row = new ResultInternal();
      row.setProperty(name, value);
      final Map<String, Object> params = CorrelatedSubqueryRewriter.newParams(null);
      final String rewritten = CorrelatedSubqueryRewriter.correlate(body, row, "__exists_", params, (patterns, text) -> text);
      try (final ResultSet rs = database.query("opencypher", rewritten, params)) {
        return rs.stream().map(r -> r.<String>getProperty("v")).sorted().toList();
      }
    }

    private Identifiable single(final String query) {
      try (final ResultSet rs = database.query("opencypher", query, Map.of())) {
        return rs.next().<Identifiable>getProperty("v");
      }
    }

    private List<String> names(final String query) {
      try (final ResultSet rs = database.query("opencypher", query, Map.of())) {
        return rs.stream().map(row -> row.<String>getProperty("v")).toList();
      }
    }

    private List<List<Object>> lists(final String query) {
      try (final ResultSet rs = database.query("opencypher", query, Map.of())) {
        return rs.stream().map(row -> row.<List<Object>>getProperty("v")).toList();
      }
    }
  }

  // Regression: #15432
  /**
   * Issue #15432: a conjunct of the WHERE that is never true - the literal {@code false}, a {@code null}, a comparison of
   * literals that fails - was kept as a filter above the whole join of two independent MATCH clauses, and the filter pulled
   * the Cartesian product to its end before it could answer the empty result: every row of every scan was read, and the
   * subquery expressions of the other MATCH were evaluated once per candidate row.
   * <p>
   * The work is asserted, not only the empty answer: {@code readRecord} of the database statistics counts the records the
   * query read, and a statement that cannot match must read none. The statements that look like it but can match are
   * checked to still answer their rows.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class ConstantFalsePredicate extends TestHelper {
    private static final int SESSIONS  = 120;
    private static final int RESOURCES = 40;

    @Override
    protected void beginTest() {
      database.transaction(() -> {
        final VertexType session = database.getSchema().createVertexType("Session");
        session.createProperty("state", Type.INTEGER);
        session.createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, "state");
        database.getSchema().createVertexType("Resource");
        database.getSchema().createEdgeType("CONNECTS");
        database.getSchema().createEdgeType("BELONGS");

        final List<MutableVertex> resources = new ArrayList<>();
        for (int i = 0; i < RESOURCES; i++)
          resources.add(database.newVertex("Resource").set("id", i).save());

        for (int i = 0; i < SESSIONS; i++) {
          final MutableVertex s = database.newVertex("Session").set("id", i).set("state", i % 10).save();
          s.newEdge("CONNECTS", resources.get(i % RESOURCES)).save();
          resources.get(i % RESOURCES).newEdge("BELONGS", s).save();
        }
      });
    }

    /** The two independent MATCH clauses of the report, the second one carrying nested EXISTS and COUNT subqueries. */
    private static final String EXPENSIVE_SECOND_MATCH = """
        MATCH (w:Session)
        WHERE EXISTS {
          MATCH (w:Session)-[:CONNECTS]->(e1:Resource)
          WHERE EXISTS {
            MATCH (w:Session)-[:CONNECTS]->(e2:Resource)-[:BELONGS]->(e3:Session)
            WHERE (COUNT { MATCH (e3:Session) WHERE (e3.id = -1) } = 0)
          }
        }
        RETURN 0 AS c""";

    @Test
    void twoMatchesWithFalseReadNothing() {
      assertReadsNothing("MATCH (a:Session) WHERE false MATCH (w:Session) WHERE (w.state < 5) RETURN 0 AS c");
    }

    @Test
    void twoMatchesWithFalseDoNotEvaluateTheSubqueriesOfTheOtherMatch() {
      assertReadsNothing("MATCH (a:Session) WHERE false\n" + EXPENSIVE_SECOND_MATCH);
    }

    @Test
    void falseWrittenInTheSecondMatchReadsNothing() {
      assertReadsNothing("MATCH (a:Session) MATCH (w:Session) WHERE false RETURN 0 AS c");
    }

    @Test
    void singleMatchWithFalseReadsNothing() {
      assertReadsNothing("MATCH (a:Session) WHERE false RETURN a");
    }

    @Test
    void falseAmongOtherConjunctsReadsNothing() {
      assertReadsNothing("MATCH (a:Session) WHERE a.state > 1 AND false MATCH (w:Session) RETURN 0 AS c");
      assertReadsNothing("MATCH (a:Session) WHERE false AND a.state > 1 MATCH (w:Session) RETURN 0 AS c");
    }

    @Test
    void relationshipPatternWithFalseReadsNothing() {
      assertReadsNothing("MATCH (a:Session)-[:CONNECTS]->(r:Resource) WHERE false RETURN a");
      assertReadsNothing("MATCH (a:Session)-[:CONNECTS]->(r:Resource) MATCH (w:Session) WHERE false RETURN 0 AS c");
    }

    @Test
    void literalsThatAreNeverTrueReadNothing() {
      assertReadsNothing("MATCH (a:Session) WHERE null MATCH (w:Session) RETURN 0 AS c");
      assertReadsNothing("MATCH (a:Session) WHERE 1 = 2 MATCH (w:Session) RETURN 0 AS c");
      assertReadsNothing("MATCH (a:Session) WHERE NOT true MATCH (w:Session) RETURN 0 AS c");
      assertReadsNothing("MATCH (a:Session) WHERE 1 < 0 OR 2 < 1 MATCH (w:Session) RETURN 0 AS c");
      assertReadsNothing("MATCH (a:Session) WHERE toLower('A') = 'b' MATCH (w:Session) RETURN 0 AS c");
    }

    @Test
    void parameterThatIsFalseReadsNothingAndTheSamePlanAnswersTheTrueOne() {
      final String query = "MATCH (a:Session) WHERE $on MATCH (w:Session) WHERE w.id < 3 RETURN count(*) AS c";

      final long before = readRecords();
      assertThat(count(query, Map.of("on", false))).isZero();
      assertThat(readRecords() - before).as("records read for a parameter that is false").isZero();

      // The plan is cached by the text of the statement: the next value of the parameter must be answered on its own
      assertThat(count(query, Map.of("on", true))).isEqualTo((long) SESSIONS * 3);
      assertThat(count(query, Map.of("on", false))).isZero();
      assertThat(count(query, Map.of("on", true))).isEqualTo((long) SESSIONS * 3);
    }

    @Test
    void aParameterThatIsNotABooleanIsDecidedAsItIsForEveryRow() {
      // The predicate that reads no row takes the truth rule of the one that does: a text or a number is a type error, a list is true
      // when it holds an item, so deciding it once changes neither the error nor the answer
      for (final Object value : new Object[] { "a", 1 }) {
        assertThatThrownBy(() -> count("MATCH (a:Session) WHERE $p MATCH (w:Session) RETURN count(*) AS c", Map.of("p", value)))
            .as("row independent, " + value).isInstanceOf(TypeMismatchException.class).hasMessageContaining("expected Boolean");
        assertThatThrownBy(() -> count("MATCH (a:Session) WHERE $p AND a.id >= 0 MATCH (w:Session) RETURN count(*) AS c", Map.of("p", value)))
            .as("row dependent, " + value).isInstanceOf(TypeMismatchException.class).hasMessageContaining("expected Boolean");
      }
      assertThat(count("MATCH (a:Session) WHERE $p MATCH (w:Session) RETURN count(*) AS c", Map.of("p", List.of(1))))
          .isEqualTo((long) SESSIONS * SESSIONS);
      assertThat(count("MATCH (a:Session) WHERE $p MATCH (w:Session) RETURN count(*) AS c", Map.of("p", List.of()))).isZero();

      // An input with no row never evaluates it, so it does not raise
      database.getSchema().createVertexType("Nobody");
      assertThat(count("MATCH (a:Nobody) WHERE $p MATCH (w:Session) RETURN count(*) AS c", Map.of("p", "a"))).isZero();
    }

    @Test
    void aggregationOverAnEmptyMatchStillAnswersItsRow() {
      final String query = "MATCH (a:Session) WHERE false MATCH (w:Session) RETURN count(*) AS c, collect(w.id) AS ids";
      final long before = readRecords();
      try (final ResultSet rs = database.query("opencypher", query)) {
        assertThat(rs.hasNext()).isTrue();
        final Result row = rs.next();
        assertThat(((Number) row.getProperty("c")).longValue()).isZero();
        assertThat((List<?>) row.getProperty("ids")).isEmpty();
        assertThat(rs.hasNext()).isFalse();
      }
      assertThat(readRecords() - before).isZero();
    }

    @Test
    void countOverASingleEmptyMatchAnswersZero() {
      final long before = readRecords();
      assertThat(count("MATCH (a:Session) WHERE false RETURN count(*) AS c")).isZero();
      assertThat(count("MATCH (a:Session) WHERE false RETURN count(a) AS c")).isZero();
      assertThat(count("MATCH (a:Session)-[:CONNECTS]->(r:Resource) WHERE false RETURN count(*) AS c")).isZero();
      assertThat(readRecords() - before).isZero();
    }

    @Test
    void writeAfterAnEmptyMatchWritesNothing() {
      final long vertices = count("MATCH (n) RETURN count(n) AS c");
      database.command("opencypher", "MATCH (a:Session) WHERE false MATCH (w:Session) CREATE (:Marker {id: w.id})");
      assertThat(count("MATCH (n) RETURN count(n) AS c")).isEqualTo(vertices);
    }

    @Test
    void optionalMatchWithFalseStillAnswersOneRowOfNulls() {
      final long before = readRecords();
      try (final ResultSet rs = database.query("opencypher", "OPTIONAL MATCH (a:Session) WHERE false RETURN a")) {
        assertThat(rs.hasNext()).isTrue();
        assertThat((Object) rs.next().getProperty("a")).isNull();
        assertThat(rs.hasNext()).isFalse();
      }
      assertThat(readRecords() - before).isZero();

      try (final ResultSet rs = database.query("opencypher", "UNWIND [1, 2] AS i OPTIONAL MATCH (a:Session) WHERE 1 = 2 RETURN i, a")) {
        for (int i = 1; i <= 2; i++) {
          final Result row = rs.next();
          assertThat(row.<Number>getProperty("i").intValue()).isEqualTo(i);
          assertThat((Object) row.getProperty("a")).isNull();
        }
        assertThat(rs.hasNext()).isFalse();
      }
    }

    /** The statements the cost-based planner declines are planned by the steps of the ordinary pipeline, which read nothing either. */
    @Test
    void statementsOfTheOrdinaryPipelineReadNothing() {
      // an unlabelled node is scanned across every vertex type
      assertReadsNothing("MATCH (a) WHERE false RETURN a");
      assertReadsNothing("MATCH (a) WHERE a.id = 1 AND false RETURN a");
      // a clause after another one that is not a MATCH
      assertReadsNothing("UNWIND range(1, 50) AS i MATCH (a:Session) WHERE false RETURN i");
      assertReadsNothing("WITH 1 AS one MATCH (a:Session)-[:CONNECTS]->(r:Resource) WHERE 1 > 2 RETURN one");
    }

    @Test
    void aClauseBeforeTheEmptyMatchStillRunsOnEveryRow() {
      // The CREATE runs once per row it hands on, whether or not the MATCH after it answers: the input is read to its end
      database.command("opencypher", "UNWIND [1, 2, 3] AS i CREATE (:Marker {i: i}) WITH i MATCH (a:Session) WHERE false RETURN a");
      assertThat(count("MATCH (m:Marker) RETURN count(m) AS c")).isEqualTo(3);
    }

    @Test
    void aFalseWhereOfALaterClauseDoesNotHideTheRowsOfTheEarlierOnes() {
      // The WHERE of a WITH belongs to the WITH: the MATCH before it still matches, and its rows are filtered there
      assertThat(count("MATCH (a:Session) WITH a WHERE false RETURN count(*) AS c")).isZero();
      assertThat(count("MATCH (a:Session) WITH a WHERE a.id < 4 RETURN count(*) AS c")).isEqualTo(4);
    }

    @Test
    void predicatesThatCanHoldStillAnswerTheirRows() {
      assertThat(count("MATCH (a:Session) WHERE true RETURN count(*) AS c")).isEqualTo(SESSIONS);
      assertThat(count("MATCH (a:Session) WHERE true MATCH (w:Session) WHERE w.id < 2 RETURN count(*) AS c"))
          .isEqualTo((long) SESSIONS * 2);
      assertThat(count("MATCH (a:Session) WHERE false OR a.state = 3 RETURN count(*) AS c")).isEqualTo(SESSIONS / 10);
      assertThat(count("MATCH (a:Session) WHERE a.state < 5 AND true MATCH (w:Session) WHERE w.id < 2 RETURN count(*) AS c"))
          .isEqualTo((long) SESSIONS / 2 * 2);
      // Not constant: evaluated for every row, and true for all of them
      assertThat(count("MATCH (a:Session) WHERE rand() < 2 RETURN count(*) AS c")).isEqualTo(SESSIONS);
      assertThat(count("MATCH (a:Session) WHERE a.id = 5 AND 1 = 1 RETURN count(*) AS c")).isEqualTo(1);
    }

    @Test
    void anExpressionThatRaisesIsNotFoldedAway() {
      // 1 / 0 raises when it is evaluated: a type with no row never evaluates it, so the statement must keep answering
      database.getSchema().createVertexType("Nobody");
      assertThat(count("MATCH (a:Nobody) WHERE 1 / 0 = 1 RETURN count(*) AS c")).isZero();
    }

    @Test
    void anUnknownLabelWithFalseAnswersEmptyAsItDoesWithoutTheConstant() {
      // A label the schema does not have matches nothing, with or without the constant: the plan neither raises nor invents a type
      assertThat(count("MATCH (a:NoSuchLabel) RETURN count(*) AS c")).isZero();
      assertThat(count("MATCH (a:NoSuchLabel) WHERE false RETURN count(*) AS c")).isZero();
      assertThat(count("MATCH (a:NoSuchLabel) WHERE false MATCH (w:Session) RETURN count(*) AS c")).isZero();
      assertThat(count("UNWIND [1, 2] AS i MATCH (a:NoSuchLabel) WHERE 1 = 2 RETURN count(*) AS c")).isZero();
    }

    @Test
    void explainShowsThatNothingIsScanned() {
      try (final ResultSet rs = database.query("opencypher",
          "EXPLAIN MATCH (a:Session) WHERE false MATCH (w:Session) WHERE (w.state < 5) RETURN 0 AS c")) {
        final String plan = rs.getExecutionPlan().map(p -> p.prettyPrint(0, 2)).orElse("");
        assertThat(plan).contains("NoRows");
        assertThat(plan).doesNotContain("CartesianProduct").doesNotContain("NodeByLabelScan");
      }
    }

    private void assertReadsNothing(final String query) {
      final long before = readRecords();
      try (final ResultSet rs = database.query("opencypher", query)) {
        assertThat(rs.hasNext()).as(query).isFalse();
      }
      assertThat(readRecords() - before).as("records read by: " + query).isZero();
    }

    private long count(final String query) {
      return count(query, Map.of());
    }

    private long count(final String query, final Map<String, Object> parameters) {
      try (final ResultSet rs = database.query("opencypher", query, parameters)) {
        return ((Number) rs.next().getProperty("c")).longValue();
      }
    }

    private long readRecords() {
      return ((Number) database.getStats().get("readRecord")).longValue();
    }
  }
}
