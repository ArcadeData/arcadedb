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

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.TestHelper;
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.exception.CommandParsingException;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.graph.Vertex;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.VertexType;
import com.arcadedb.utility.StallAwareStopwatch;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Random;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Pattern comprehensions: scope, COUNT in WHERE, all(), undirected self loops, start labels, a null or uncorrelated leading node
 * and inline relationship property filters.
 * <p>
 * Each nested class holds the regression tests of the GitHub issue its name carries.
 */
class CypherPatternComprehensionTest {
  /**
   * Regression tests for issue #5140: {@code COUNT { ... }} block subqueries inside a
   * pattern-comprehension {@code WHERE} clause must filter the comprehension results.
   * ArcadeDB previously ignored the predicate, returning all rows.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class Issue5140CountInPatternComprehensionWhere extends TestHelper {
    @Override
    protected void beginTest() {
      database.getSchema().createVertexType("CB");
      database.getSchema().createEdgeType("E");

      // a -> b (weight 1), a -> c (weight 2), b -> d (weight 3)
      // b has 1 outgoing edge; c has 0 outgoing edges.
      database.command("opencypher",
          """
          CREATE (a:CB {name: 'a'}), \
          (b:CB {name: 'b'}), \
          (c:CB {name: 'c'}), \
          (d:CB {name: 'd'}), \
          (a)-[:E {weight: 1}]->(b), \
          (a)-[:E {weight: 2}]->(c), \
          (b)-[:E {weight: 3}]->(d)""");
    }

    @Test
    void countZeroInPatternComprehensionWhere() {
      // Only c has zero outgoing edges.
      final ResultSet rs = database.query("opencypher",
          """
          MATCH (a:CB {name: 'a'})
          RETURN [
            (a)-[:E]->(b:CB)
            WHERE COUNT { MATCH (b)-[:E]->(:CB) } = 0
            | b.name
          ] AS names""");

      assertThat(rs.hasNext()).isTrue();
      final Result result = rs.next();
      final List<Object> names = result.getProperty("names");
      assertThat(names).containsExactly("c");
    }

    @Test
    void countGreaterThanZeroInPatternComprehensionWhere() {
      // Only b has outgoing edges.
      final ResultSet rs = database.query("opencypher",
          """
          MATCH (a:CB {name: 'a'})
          RETURN [
            (a)-[:E]->(b:CB)
            WHERE COUNT { MATCH (b)-[:E]->(:CB) } > 0
            | b.name
          ] AS names""");

      assertThat(rs.hasNext()).isTrue();
      final Result result = rs.next();
      final List<Object> names = result.getProperty("names");
      assertThat(names).containsExactly("b");
    }

    @Test
    void ordinaryPredicateInPatternComprehensionWhereStillWorks() {
      // Control: an ordinary predicate must keep filtering correctly.
      final ResultSet rs = database.query("opencypher",
          """
          MATCH (a:CB {name: 'a'})
          RETURN [
            (a)-[:E]->(b:CB)
            WHERE b.name = 'c'
            | b.name
          ] AS names""");

      assertThat(rs.hasNext()).isTrue();
      final Result result = rs.next();
      final List<Object> names = result.getProperty("names");
      assertThat(names).containsExactly("c");
    }
  }

  /**
   * Regression tests for issue #5145: {@code all()} evaluated over a list produced by a pattern
   * comprehension ({@code [(u)-[:FRIEND]->(f:User) | f.active]}) must return the same result as the
   * equivalent {@code MATCH ... collect()} formulation, on graphs of any size.
   * <p>
   * The reporter observed a wrong result ({@code cnt = 0} instead of {@code cnt = 2}) on a
   * deterministic 35-node graph. These tests exercise the reporter's exact query on the documented
   * 6-node baseline, on 35-node graphs shaped like the reporter's (20 active / 15 inactive, exactly
   * two active users whose friends are all inactive), and cross-check the pattern-comprehension list
   * against {@code collect()} and against the raw graph.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class Issue5145AllPatternComprehension extends TestHelper {
    private static final String FLAG_QUERY =
        "MATCH (u:User {active: true}) " +
        "WITH u, [(u)-[:FRIEND]->(f:User) | f.active] AS actives " +
        "WHERE size(actives) > 0 AND all(a IN actives WHERE a = false) " +
        "SET u.flagged = true";

    @Override
    protected void beginTest() {
      database.getSchema().createVertexType("User");
      database.getSchema().createEdgeType("FRIEND");
    }

    private long flaggedCount() {
      return ((Number) database.query("opencypher",
          "MATCH (u:User) WHERE u.flagged = true RETURN count(u) AS cnt").next().getProperty("cnt")).longValue();
    }

    /** Ground truth from the stored graph: active users with a non-empty, all-inactive friend list. */
    private int expectedFlagged() {
      int count = 0;
      final ResultSet users = database.query("sql", "SELECT FROM User WHERE active = true");
      while (users.hasNext()) {
        final Vertex u = users.next().getVertex().get();
        int friends = 0;
        boolean allInactive = true;
        for (final Vertex f : u.getVertices(Vertex.DIRECTION.OUT, "FRIEND")) {
          friends++;
          if (Boolean.TRUE.equals(f.get("active")))
            allInactive = false;
        }
        if (friends > 0 && allInactive)
          count++;
      }
      return count;
    }

    @Test
    void sixNodeBaseline() {
      database.command("opencypher",
          "CREATE (u1:User {id:1, active:true}), (u2:User {id:2, active:true}), (u3:User {id:3, active:true}), "
          + "(u4:User {id:4, active:false}), (u5:User {id:5, active:false}), (u6:User {id:6, active:false}), "
          + "(u1)-[:FRIEND]->(u4), (u1)-[:FRIEND]->(u5), (u2)-[:FRIEND]->(u4), (u2)-[:FRIEND]->(u1), "
          + "(u3)-[:FRIEND]->(u5), (u3)-[:FRIEND]->(u6)");

      database.command("opencypher", FLAG_QUERY);

      final ResultSet rs = database.query("opencypher",
          "MATCH (u:User) WHERE u.flagged = true RETURN u.id AS id ORDER BY id");
      final List<Object> ids = new ArrayList<>();
      while (rs.hasNext())
        ids.add(rs.next().getProperty("id"));
      assertThat(ids).containsExactly(1, 3);
    }

    /**
     * Builds a 35-node graph shaped like the reporter's (ids 0-19 active, 20-34 inactive, each user
     * befriending up to five random others) and asserts the pattern-comprehension query flags exactly
     * the active users whose friends are all inactive - matching the raw graph and {@code collect()}.
     */
    @Test
    void thirtyFiveNodeMatchesGroundTruthAndCollect() {
      final Random rnd = new Random(42);
      final StringBuilder create = new StringBuilder("CREATE ");
      final List<String> parts = new ArrayList<>();
      for (int i = 0; i < 35; i++)
        parts.add("(u" + i + ":User {id:" + i + ", active:" + (i < 20) + "})");
      for (int i = 0; i < 35; i++) {
        final int k = rnd.nextInt(6);
        final List<Integer> others = new ArrayList<>();
        for (int x = 0; x < 35; x++) if (x != i) others.add(x);
        java.util.Collections.shuffle(others, rnd);
        for (int t = 0; t < k; t++)
          parts.add("(u" + i + ")-[:FRIEND]->(u" + others.get(t) + ")");
      }
      database.command("opencypher", create.append(String.join(",", parts)).toString());

      final int groundTruth = expectedFlagged();

      final long collectCnt = ((Number) database.query("opencypher",
          "MATCH (u:User {active: true})-[:FRIEND]->(f:User) " +
          "WITH u, collect(f.active) AS actives " +
          "WHERE size(actives) > 0 AND all(a IN actives WHERE a = false) " +
          "RETURN count(DISTINCT u) AS cnt").next().getProperty("cnt")).longValue();

      database.command("opencypher", FLAG_QUERY);
      final long patternComprehension = flaggedCount();

      assertThat(collectCnt).as("collect() control").isEqualTo(groundTruth);
      assertThat(patternComprehension).as("pattern-comprehension all()").isEqualTo(groundTruth);
    }

    /**
     * The pattern-comprehension list must equal the {@code collect()} list per user, both in content
     * and element type (Boolean, not e.g. String), so {@code all(a IN actives WHERE a = false)} agrees.
     */
    @Test
    void patternComprehensionListEqualsCollectPerUser() {
      buildRandomGraph(35, 42);

      final ResultSet pc = database.query("opencypher",
          "MATCH (u:User {active: true}) RETURN u.id AS id, [(u)-[:FRIEND]->(f:User) | f.active] AS actives ORDER BY id");
      final ResultSet cl = database.query("opencypher",
          "MATCH (u:User {active: true}) OPTIONAL MATCH (u)-[:FRIEND]->(f:User) " +
          "WITH u.id AS id, collect(f.active) AS actives RETURN id, actives ORDER BY id");

      final java.util.Map<Object, List<Object>> pcMap = new java.util.TreeMap<>();
      while (pc.hasNext()) {
        final Result r = pc.next();
        pcMap.put(r.getProperty("id"), sorted(r.getProperty("actives")));
      }
      while (cl.hasNext()) {
        final Result r = cl.next();
        final Object id = r.getProperty("id");
        assertThat(pcMap.get(id)).as("actives for id=%s", id).isEqualTo(sorted(r.getProperty("actives")));
      }
    }

    /**
     * Follow-up to issue #5145: a <em>parenthesized</em> inner predicate inside {@code all()} used in a
     * {@code WITH ... WHERE} filter must behave identically to the unparenthesized form. The recursive
     * parenthesized-expression finder in the WHERE-clause boolean parser used to dive into the inner
     * {@code (a = false)} and discard the enclosing {@code all()}, evaluating the bare predicate against
     * an unbound iteration variable and filtering out every row (flagging nothing instead of 1 and 4).
     */
    @Test
    void parenthesizedInnerPredicateInWhereMatchesUnparenthesized() {
      database.command("opencypher",
          "CREATE (u1:User {id:1, active:true}), (u2:User {id:2, active:true}), (u3:User {id:3, active:false}), "
          + "(u4:User {id:4, active:true}), "
          + "(u1)-[:FRIEND]->(u3), (u2)-[:FRIEND]->(u3), (u2)-[:FRIEND]->(u4), (u4)-[:FRIEND]->(u3)");
      // u1 friends: [false] -> all inactive; u2 friends: [false, true] -> not all; u4 friends: [false] -> all inactive.

      database.command("opencypher",
          "MATCH (u:User {active: true}) WITH u, [(u)-[:FRIEND]->(f:User) | f.active] AS actives "
          + "WHERE size(actives) > 0 AND all(a IN actives WHERE (a = false)) SET u.flagged = true");

      final ResultSet rs = database.query("opencypher",
          "MATCH (u:User) WHERE u.flagged = true RETURN u.id AS id ORDER BY id");
      final List<Object> ids = new ArrayList<>();
      while (rs.hasNext())
        ids.add(rs.next().getProperty("id"));
      assertThat(ids).containsExactly(1, 4);
    }

    /**
     * Equivalence check for the parenthesized predicate directly in a read {@code WHERE}: the
     * parenthesized and unparenthesized forms must select the same users.
     */
    @Test
    void parenthesizedAndUnparenthesizedWhereAgree() {
      database.command("opencypher",
          "CREATE (u1:User {id:1, active:true}), (u2:User {id:2, active:true}), (u3:User {id:3, active:false}), "
          + "(u4:User {id:4, active:true}), "
          + "(u1)-[:FRIEND]->(u3), (u2)-[:FRIEND]->(u3), (u2)-[:FRIEND]->(u4), (u4)-[:FRIEND]->(u3)");

      assertThat(selectFlagged("all(a IN actives WHERE a = false)")).containsExactly(1, 4);
      assertThat(selectFlagged("all(a IN actives WHERE (a = false))")).containsExactly(1, 4);
      assertThat(selectFlagged("all(a IN actives WHERE ((a = false)))")).containsExactly(1, 4);
    }

    private List<Object> selectFlagged(final String predicate) {
      final ResultSet rs = database.query("opencypher",
          "MATCH (u:User {active: true}) WITH u, [(u)-[:FRIEND]->(f:User) | f.active] AS actives "
          + "WHERE size(actives) > 0 AND " + predicate + " RETURN u.id AS id ORDER BY id");
      final List<Object> ids = new ArrayList<>();
      while (rs.hasNext())
        ids.add(rs.next().getProperty("id"));
      return ids;
    }

    /** A relationship-type filter in a comprehension must not leak edges of other types into the list. */
    @Test
    void relationshipTypeFilterDoesNotLeak() {
      database.getSchema().createEdgeType("FOLLOWS");
      // u0 (active) -FRIEND-> u1 (inactive); u0 -FOLLOWS-> u2 (active). The comprehension over FRIEND
      // must yield [false] only, so the active FOLLOWS target does not turn all() false.
      database.command("opencypher",
          "CREATE (u0:User {id:0, active:true}), (u1:User {id:1, active:false}), (u2:User {id:2, active:true}), "
          + "(u0)-[:FRIEND]->(u1), (u0)-[:FOLLOWS]->(u2)");
      final Result r = database.query("opencypher",
          "MATCH (u:User {id:0}) WITH u, [(u)-[:FRIEND]->(f:User) | f.active] AS actives "
          + "RETURN actives, all(a IN actives WHERE a = false) AS allInactive").next();
      assertThat(sorted(r.getProperty("actives"))).containsExactly(false);
      assertThat(r.<Boolean>getProperty("allInactive")).isTrue();
    }

    private void buildRandomGraph(final int nodeCount, final long seed) {
      final Random rnd = new Random(seed);
      database.transaction(() -> {
        final List<MutableVertex> users = new ArrayList<>();
        for (int i = 0; i < nodeCount; i++)
          users.add((MutableVertex) database.newVertex("User").set("id", i).set("active", i < nodeCount * 20 / 35).save());
        for (int i = 0; i < nodeCount; i++) {
          final int k = rnd.nextInt(6);
          final List<Integer> others = new ArrayList<>();
          for (int x = 0; x < nodeCount; x++) if (x != i) others.add(x);
          java.util.Collections.shuffle(others, rnd);
          for (int t = 0; t < k; t++)
            users.get(i).newEdge("FRIEND", users.get(others.get(t))).save();
        }
      });
    }

    @SuppressWarnings("unchecked")
    private static List<Object> sorted(final Object o) {
      final List<Object> l = new ArrayList<>();
      if (o instanceof Iterable)
        for (final Object x : (Iterable<Object>) o)
          l.add(x);
      l.sort((x, y) -> String.valueOf(x).compareTo(String.valueOf(y)));
      return l;
    }
  }

  /**
   * Regression tests for issue #5179: a variable introduced only inside a pattern comprehension
   * (or list comprehension) must not leak into the outer {@code any()/all()/none()/single()}
   * predicate. Referencing such a variable must raise an undefined-variable scope error, matching
   * Neo4j ({@code SyntaxError: Variable `n` not defined}) and Memgraph ({@code Unbound variable: n}),
   * instead of silently returning an empty result set.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class Issue5179PatternComprehensionScope extends TestHelper {
    @Override
    protected void beginTest() {
      database.command("opencypher", "CREATE (a:A {v:1}), (b:B {v:10}), (a)-[:R]->(b)");
    }

    /** The reporter's failing query: pattern-comprehension-local {@code n} referenced in any() WHERE. */
    @Test
    void patternComprehensionVariableLeakInAnyPredicateThrows() {
      assertThatThrownBy(() -> database.query("opencypher",
          "MATCH (a:A) WHERE any(p IN [(a)-[:R]->(n) | n.v] WHERE n.v > 5) RETURN a.v").close())
          .isInstanceOf(CommandParsingException.class)
          .hasMessageContaining("n");
    }

    /** Optional control from the issue: same leak with an ordinary list comprehension in RETURN. */
    @Test
    void listComprehensionVariableLeakInAnyPredicateThrows() {
      assertThatThrownBy(() -> database.query("opencypher",
          "RETURN any(p IN [x IN [10] | x] WHERE x > 5) AS r").close())
          .isInstanceOf(CommandParsingException.class)
          .hasMessageContaining("x");
    }

    /** Control 1: referencing the any() iteration variable {@code p} is valid and returns a.v = 1. */
    @Test
    void iterationVariableIsInScope() {
      final ResultSet rs = database.query("opencypher",
          "MATCH (a:A) WHERE any(p IN [(a)-[:R]->(n) | n.v] WHERE p > 5) RETURN a.v AS v");
      assertThat(rs.hasNext()).isTrue();
      assertThat(((Number) rs.next().getProperty("v")).intValue()).isEqualTo(1);
      assertThat(rs.hasNext()).isFalse();
    }

    /** Control 2: {@code n} used inside the pattern comprehension itself is valid and yields [10]. */
    @Test
    void patternComprehensionInternalUsageIsValid() {
      final ResultSet rs = database.query("opencypher",
          "MATCH (a:A) RETURN [(a)-[:R]->(n) | n.v] AS vals");
      assertThat(rs.hasNext()).isTrue();
      final Object vals = rs.next().getProperty("vals");
      assertThat(vals).isInstanceOf(Iterable.class);
      @SuppressWarnings("unchecked")
      final Iterable<Object> list = (Iterable<Object>) vals;
      assertThat(list).containsExactly(10);
    }
  }

  /**
   * Regression tests for issue #5456: an undirected relationship pattern inside a pattern
   * comprehension emitted every self-loop twice, once through the outgoing adjacency list of the
   * vertex and once through the incoming one. Neo4j returns each relationship exactly once, and the
   * equivalent undirected {@code MATCH} already did after issue #5446 / PR #5447, so the pattern
   * comprehension evaluator was the last path missing the deduplication.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class Issue5456UndirectedPatternComprehensionSelfLoop extends TestHelper {
    @Override
    protected void beginTest() {
      database.command("opencypher", "CREATE (single:Person {id: 'single'}), (multi:Person {id: 'multi'}), "
          + "(head:Person {id: 'head'}), (tail:Person {id: 'tail'}), (far:Person {id: 'far'})");
      database.command("opencypher", "MATCH (a:Person {id: 'single'}) CREATE (a)-[:LOOP {rid: 1}]->(a)");
      database.command("opencypher", "MATCH (a:Person {id: 'multi'}) CREATE (a)-[:LOOP {rid: 1}]->(a), (a)-[:LOOP {rid: 2}]->(a)");
      // An ordinary relationship on a pair of loop-free nodes, so the plain undirected case stays covered.
      database.command("opencypher",
          "MATCH (h:Person {id: 'head'}), (t:Person {id: 'tail'}) CREATE (h)-[:LOOP {rid: 3}]->(t)");
      // A second relationship pointing at 'tail', so head..far is only reachable by changing direction.
      database.command("opencypher",
          "MATCH (f:Person {id: 'far'}), (t:Person {id: 'tail'}) CREATE (f)-[:LOOP {rid: 4}]->(t)");
    }

    /** The reporter's first witness: one self-loop must contribute exactly one list element. */
    @Test
    void undirectedPatternComprehensionEmitsSingleSelfLoopOnce() {
      assertThat(ids("MATCH (a:Person {id: 'single'}) RETURN [(a)-[r:LOOP]-(b) | r.rid] AS ids")).containsExactly(1);
    }

    /** The reporter's second witness: two distinct self-loops must stay distinct and not be doubled. */
    @Test
    void undirectedPatternComprehensionEmitsEveryDistinctSelfLoopOnce() {
      assertThat(ids("MATCH (a:Person {id: 'multi'}) RETURN [(a)-[r:LOOP]-(b) | r.rid] AS ids"))
          .containsExactlyInAnyOrder(1, 2);
    }

    /** size() over the comprehension is the cardinality the reporter cares about downstream. */
    @Test
    void sizeOfUndirectedPatternComprehensionCountsEachSelfLoopOnce() {
      final ResultSet rs = database.query("opencypher",
          "MATCH (a:Person {id: 'multi'}) RETURN size([(a)-[:LOOP]-(b) | b.id]) AS n");
      assertThat(rs.hasNext()).isTrue();
      assertThat(((Number) rs.next().getProperty("n")).intValue()).isEqualTo(2);
      rs.close();
    }

    /** Control from the issue: the directed comprehension was always correct and must stay so. */
    @Test
    void directedPatternComprehensionIsUnaffected() {
      assertThat(ids("MATCH (a:Person {id: 'single'}) RETURN [(a)-[r:LOOP]->(b) | r.rid] AS ids")).containsExactly(1);
      assertThat(ids("MATCH (a:Person {id: 'multi'}) RETURN [(a)-[r:LOOP]->(b) | r.rid] AS ids"))
          .containsExactlyInAnyOrder(1, 2);
    }

    /** An undirected hop over a non-loop relationship must still be reached from either endpoint. */
    @Test
    void undirectedPatternComprehensionStillWalksBothDirectionsForNonLoopEdges() {
      assertThat(ids("MATCH (a:Person {id: 'head'}) RETURN [(a)-[r:LOOP]-(b) | b.id] AS ids")).containsExactly("tail");
      assertThat(ids("MATCH (a:Person {id: 'tail'}) RETURN [(a)-[r:LOOP]-(b) | b.id] AS ids"))
          .containsExactlyInAnyOrder("head", "far");
    }

    /** The variable-length form walks the same adjacency lists and must deduplicate identically. */
    @Test
    void undirectedVariableLengthPatternComprehensionEmitsEachSelfLoopOnce() {
      assertThat(ids("MATCH (a:Person {id: 'single'}) RETURN [(a)-[:LOOP*1..1]-(b) | b.id] AS ids"))
          .containsExactly("single");
      assertThat(ids("MATCH (a:Person {id: 'multi'}) RETURN [(a)-[:LOOP*1..1]-(b) | b.id] AS ids"))
          .containsExactly("multi", "multi");
    }

    /**
     * A single undirected walk also lets a variable-length hop change direction between steps:
     * {@code head -> tail <- far} is a valid undirected 2-hop path, which the previous
     * one-direction-per-pass traversal could never produce.
     */
    @Test
    void undirectedVariableLengthPatternComprehensionChangesDirectionBetweenHops() {
      assertThat(ids("MATCH (a:Person {id: 'head'}) RETURN [(a)-[:LOOP*1..2]-(b) | b.id] AS ids"))
          .containsExactlyInAnyOrder("tail", "far");
    }

    /** The undirected {@code MATCH} control the issue used to prove the comprehension disagreed. */
    @Test
    void undirectedMatchControlKeepsReturningOneRowPerRelationship() {
      final List<Object> rids = new ArrayList<>();
      final ResultSet rs = database.query("opencypher", "MATCH (a:Person {id: 'multi'})-[r:LOOP]-(b) RETURN r.rid AS rid");
      while (rs.hasNext())
        rids.add(rs.next().getProperty("rid"));
      rs.close();
      assertThat(rids).containsExactlyInAnyOrder(1, 2);
    }

    @SuppressWarnings("unchecked")
    private List<Object> ids(final String query) {
      final ResultSet rs = database.query("opencypher", query);
      assertThat(rs.hasNext()).isTrue();
      final Result row = rs.next();
      final Object value = row.getProperty(row.getPropertyNames().iterator().next());
      rs.close();
      assertThat(value).isInstanceOf(List.class);
      return (List<Object>) value;
    }
  }

  /**
   * Regression test for issue #6374: a pattern comprehension whose leading node reuses an
   * outer-bound variable ignored any label or inline-property constraint declared on that leading
   * node, expanding the bound vertex's edges regardless. The sibling {@code exists(...)} pattern
   * predicate already enforces the same constraint on a bound start vertex (issue #5095), so the two
   * constructs disagreed.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class ComprehensionBoundStartLabel {
    private Database database;

    @BeforeEach
    void setUp() {
      final DatabaseFactory factory = new DatabaseFactory("./target/databases/cypher-comprehension-bound-start-6374");
      if (factory.exists())
        factory.open().drop();
      database = factory.create();
      database.transaction(() -> database.command("opencypher", "CREATE (p:Person {name:'P'})-[:KNOWS]->(:Person {name:'F'})"));
    }

    @AfterEach
    void tearDown() {
      if (database != null) {
        database.drop();
        database = null;
      }
    }

    // Regression: #6374
    @Test
    void aLabelConstraintOnACorrelatedBoundStartIsEnforced() {
      // p is a Person, not a Company: the :Company constraint on the bound p must fail the whole
      // comprehension, matching what exists(...) already answers for the same pattern.
      assertThat(listOf("MATCH (p:Person {name:'P'}) RETURN [(p:Company)-[:KNOWS]->(x) | x.name] AS r")).isEmpty();
      assertThat(booleanOf("MATCH (p:Person {name:'P'}) RETURN exists((p:Company)-[:KNOWS]->()) AS r")).isFalse();
    }

    // Regression: #6374
    @Test
    void anInlinePropertyConstraintOnACorrelatedBoundStartIsEnforced() {
      assertThat(listOf("MATCH (p:Person {name:'P'}) RETURN [(p {name:'WRONG'})-[:KNOWS]->(x) | x.name] AS r")).isEmpty();
      assertThat(booleanOf("MATCH (p:Person {name:'P'}) RETURN exists((p {name:'WRONG'})-[:KNOWS]->()) AS r")).isFalse();
    }

    // Regression: #6374
    @Test
    void aMatchingLabelOnACorrelatedBoundStartStillWorks() {
      assertThat(listOf("MATCH (p:Person {name:'P'}) RETURN [(p:Person)-[:KNOWS]->(x) | x.name] AS r"))
          .containsExactly("F");
    }

    // Regression: #6374
    @Test
    void anInlineWhereOnACorrelatedBoundStartIsStillEnforced() {
      // The inline-WHERE check was already correct before the fix; pinned here so the restructuring
      // that folds it together with the label/property checks does not regress it.
      assertThat(listOf("MATCH (p:Person {name:'P'}) RETURN [(p WHERE p.name = 'WRONG')-[:KNOWS]->(x) | x.name] AS r")).isEmpty();
      assertThat(listOf("MATCH (p:Person {name:'P'}) RETURN [(p WHERE p.name = 'P')-[:KNOWS]->(x) | x.name] AS r"))
          .containsExactly("F");
    }

    @SuppressWarnings("unchecked")
    private List<Object> listOf(final String query) {
      try (final ResultSet rs = database.query("opencypher", query)) {
        assertThat(rs.hasNext()).isTrue();
        return (List<Object>) rs.next().getProperty("r");
      }
    }

    private boolean booleanOf(final String query) {
      try (final ResultSet rs = database.query("opencypher", query)) {
        assertThat(rs.hasNext()).isTrue();
        return (Boolean) rs.next().getProperty("r");
      }
    }
  }

  /**
   * Regression test for issue #6352: the start node of a pattern comprehension that binds no outer variable picked its
   * scan root by taking the first label and nothing else, so {@code [(y:Author|Topic)-->() | y.k]} only ever saw the
   * {@code :Author} vertices, and an alternative naming a type nobody created emptied the whole comprehension.
   * <p>
   * Same failure mode as issue #6338, one code path over: the per-candidate filter honours the disjunction, but a vertex
   * carrying only the second alternative was never handed to it because it was never scanned. The MATCH spelling of each
   * query is asserted alongside the comprehension, since the two are the same question and must give the same answer -
   * which is also what Neo4j does.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class ComprehensionStartLabelScan {
    private Database database;

    @BeforeEach
    void setUp() {
      final DatabaseFactory factory = new DatabaseFactory("./target/databases/cypher-comprehension-start-label-6352");
      if (factory.exists())
        factory.open().drop();
      database = factory.create();
      database.transaction(() -> {
        database.command("opencypher", "CREATE (:Author {k:'a1'})");
        database.command("opencypher", "CREATE (:Topic {k:'t1'})");
        database.command("opencypher", "CREATE (:Sink {k:'s1'})");
        database.command("opencypher", "CREATE (:Author:Topic {k:'b1'})");
        database.command("opencypher", "MATCH (a:Author {k:'a1'}), (s:Sink) CREATE (a)-[:E]->(s)");
        database.command("opencypher", "MATCH (t:Topic {k:'t1'}), (s:Sink) CREATE (t)-[:E]->(s)");
        database.command("opencypher", "MATCH (b {k:'b1'}), (s:Sink) CREATE (b)-[:E]->(s)");
      });
    }

    @AfterEach
    void tearDown() {
      if (database != null) {
        database.drop();
        database = null;
      }
    }

    // Regression: #6352
    @Test
    void anUncorrelatedStartScansEveryAlternativeOfADisjunction() {
      // Only the :Author vertices used to be scanned, so 't1' was missing without any error or warning.
      assertThat(listKeys("RETURN [(y:Author|Topic)-->() | y.k] AS l")).containsExactlyInAnyOrder("a1", "t1", "b1");
      assertThat(keys("MATCH (y:Author|Topic)-->() RETURN y.k AS k")).containsExactlyInAnyOrder("a1", "t1", "b1");
    }

    // Regression: #6352
    @Test
    void anAlternativeTheSchemaDoesNotHaveDoesNotEmptyTheComprehension() {
      // The first alternative naming a type nobody created took an early return out of the whole comprehension.
      assertThat(listKeys("RETURN [(y:NoSuchLabel|Topic)-->() | y.k] AS l")).containsExactlyInAnyOrder("t1", "b1");
      assertThat(listKeys("RETURN [(y:Topic|NoSuchLabel)-->() | y.k] AS l")).containsExactlyInAnyOrder("t1", "b1");
      assertThat(keys("MATCH (y:NoSuchLabel|Topic)-->() RETURN y.k AS k")).containsExactlyInAnyOrder("t1", "b1");
    }

    // Regression: #6352
    @Test
    void aDisjunctionOfLabelsNoneOfWhichExistsMatchesNothing() {
      assertThat(listKeys("RETURN [(y:NoSuchLabel|NorThisOne)-->() | y.k] AS l")).isEmpty();
    }

    // Regression: #6352
    @Test
    void aConjunctionOnTheUncorrelatedStartStillRequiresEveryLabel() {
      assertThat(listKeys("RETURN [(y:Author:Topic)-->() | y.k] AS l")).containsExactly("b1");
      assertThat(keys("MATCH (y:Author:Topic)-->() RETURN y.k AS k")).containsExactly("b1");

      // A conjunction with an alternative the schema does not have can match nothing, unlike a disjunction.
      assertThat(listKeys("RETURN [(y:Author:NoSuchLabel)-->() | y.k] AS l")).isEmpty();
    }

    // Regression: #6352
    @Test
    void aSingleLabelStartStillScansItsSubtypesOnly() {
      // Polymorphic: the Author~Topic composite type is a subtype of both, so it answers to either single label.
      assertThat(listKeys("RETURN [(y:Author)-->() | y.k] AS l")).containsExactlyInAnyOrder("a1", "b1");
      assertThat(listKeys("RETURN [(y:Topic)-->() | y.k] AS l")).containsExactlyInAnyOrder("t1", "b1");
      assertThat(listKeys("RETURN [(y:NoSuchLabel)-->() | y.k] AS l")).isEmpty();
    }

    // Regression: #6352
    @Test
    void anUnlabelledStartStillScansEveryVertex() {
      assertThat(listKeys("RETURN [(y)-->() | y.k] AS l")).containsExactlyInAnyOrder("a1", "t1", "b1");
    }

    // Regression: #6352
    @Test
    void inlinePropertiesAndWhereStillNarrowADisjunctionStart() {
      assertThat(listKeys("RETURN [(y:Author|Topic {k:'t1'})-->() | y.k] AS l")).containsExactly("t1");
      assertThat(listKeys("RETURN [(y:Author|Topic WHERE y.k = 'a1')-->() | y.k] AS l")).containsExactly("a1");
    }

    // Regression: #6352
    @Test
    void aDisjunctionStartWorksInsideACorrelatedComprehensionToo() {
      // The comprehension is evaluated once per outer row: the start node is still uncorrelated, the target is not.
      assertThat(listKeys("MATCH (s:Sink) RETURN [(y:Author|Topic)-->(s) | y.k] AS l"))
          .containsExactlyInAnyOrder("a1", "t1", "b1");
    }

    // Regression: #6352
    @Test
    void aTypeExtendingACompositeCarriesItsLabelsEverywhere() {
      // The label constraint is answered by type inheritance, so a type extending the Author~Topic composite is an
      // Author and a Topic even though neither is listed as its own supertype. MERGE used to compare label lists
      // instead of asking the type, so it missed such a node and created a duplicate where MATCH found one.
      database.command("sql", "CREATE VERTEX TYPE Special EXTENDS `Author~Topic`");
      database.transaction(() -> {
        database.command("sql", "INSERT INTO Special SET k = 'sp1'");
        database.command("opencypher", "MATCH (n {k:'sp1'}), (s:Sink) CREATE (n)-[:E]->(s)");
      });

      assertThat(keys("MATCH (y:Author:Topic) RETURN y.k AS k")).containsExactlyInAnyOrder("b1", "sp1");
      assertThat(listKeys("RETURN [(y:Author:Topic)-->() | y.k] AS l")).containsExactlyInAnyOrder("b1", "sp1");
      assertThat(listKeys("RETURN [(y:Author|Topic)-->() | y.k] AS l"))
          .containsExactlyInAnyOrder("a1", "t1", "b1", "sp1");

      database.transaction(() -> database.command("opencypher", "MERGE (n:Author:Topic {k:'sp1'})"));
      assertThat(keys("MATCH (y {k:'sp1'}) RETURN y.k AS k")).containsExactly("sp1");
    }

    // Regression: #6352
    @Test
    void theOptimizerDisjunctionScanReturnsEveryAlternativeToo() {
      // The MATCH spellings above are answered by whichever path the planner picks; this pins the cost-based one,
      // whose NodeByLabelDisjunctionScan operator now shares the scan with everything else and lost its own copy
      // of the walk in the process.
      final String plan = explain("MATCH (y:Author|Topic) RETURN y.k AS k");
      assertThat(plan).contains("NodeByLabelDisjunctionScan(y:Author|Topic)");

      assertThat(keys("MATCH (y:Author|Topic) RETURN y.k AS k")).containsExactlyInAnyOrder("a1", "t1", "b1");
      assertThat(keys("MATCH (y:NoSuchLabel|Topic) RETURN y.k AS k")).containsExactlyInAnyOrder("t1", "b1");
      assertThat(keys("MATCH (y:NoSuchLabel|NorThisOne) RETURN y.k AS k")).isEmpty();
    }

    private String explain(final String query) {
      try (final ResultSet rs = database.query("opencypher", "EXPLAIN " + query)) {
        return rs.getExecutionPlan().get().prettyPrint(0, 2);
      }
    }

    @SuppressWarnings("unchecked")
    private List<String> listKeys(final String query) {
      try (final ResultSet rs = database.query("opencypher", query)) {
        assertThat(rs.hasNext()).isTrue();
        return (List<String>) rs.next().getProperty("l");
      }
    }

    private List<String> keys(final String query) {
      final List<String> keys = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher", query)) {
        while (rs.hasNext()) {
          final Result row = rs.next();
          keys.add(row.getProperty("k"));
        }
      }
      return keys;
    }
  }

  /**
   * Regression test for issue #11685: a pattern comprehension whose leading node variable is bound to null (an OPTIONAL
   * MATCH miss, or {@code WITH null AS a}) was treated as an unbound variable and scanned the whole graph, instead of
   * producing an empty list.
   */
  @Nested
  class ComprehensionNullLeadingNode {
    private Database database;

    @BeforeEach
    void setUp() {
      final DatabaseFactory factory = new DatabaseFactory("./target/databases/cypher-comprehension-null-leading-11685");
      if (factory.exists())
        factory.open().drop();
      database = factory.create();
      database.transaction(() -> database.command("opencypher", """
          CREATE (a:Node {id:1}), (b:Node {id:2}), (c:Node {id:3}),
                 (a)-[:R {k:1}]->(b), (b)-[:R {k:2}]->(c)"""));
    }

    @AfterEach
    void tearDown() {
      if (database != null) {
        database.drop();
        database = null;
      }
    }

    // Regression: #11685
    @Test
    void optionalMatchMissYieldsEmptyList() {
      try (final ResultSet rs = database.query("opencypher",
          "OPTIONAL MATCH (a:Node {id: 999}) RETURN a, [(a)-[:R]->(b) | b.id] AS targets")) {
        final Result row = rs.next();
        assertThat((Object) row.getProperty("a")).isNull();
        assertThat((List<?>) row.getProperty("targets")).isEmpty();
        assertThat(rs.hasNext()).isFalse();
      }
    }

    // Regression: #11685
    @Test
    void withNullLeadingNodeYieldsEmptyList() {
      assertThat(single("WITH null AS a RETURN [(a)-[:R]->(b) | b.id] AS r")).isEqualTo(List.of());
    }

    // Regression: #11685
    @Test
    void sizeOfNullLeadingComprehensionIsZero() {
      assertThat(((Number) single("OPTIONAL MATCH (a:Node {id: 999}) RETURN size([(a)-[:R]->(b) | b.id]) AS r")).longValue())
          .isEqualTo(0L);
    }

    // Regression: #11685
    @Test
    void nullBoundEndNodeYieldsEmptyList() {
      assertThat(single("MATCH (a:Node {id: 1}) WITH a, null AS b RETURN [(a)-[:R]->(b) | 1] AS r")).isEqualTo(List.of());
    }

    // Regression: #11685
    @Test
    void boundControlsAreUnchanged() {
      assertThat(single("MATCH (a:Node {id: 1}) RETURN [(a)-[:R]->(b) | b.id] AS r")).isEqualTo(List.of(2));
      assertThat(single("MATCH (a:Node {id: 3}) RETURN [(a)-[:R]->(b) | b.id] AS r")).isEqualTo(List.of());
      assertThat(((List<?>) single("RETURN [(a)-[:R]->(b) | b.id] AS r"))).hasSize(2);
    }

    private Object single(final String query) {
      try (final ResultSet rs = database.query("opencypher", query)) {
        return rs.next().getProperty("r");
      }
    }
  }

  /**
   * A pattern comprehension whose start node no outer variable binds walked the pattern from every vertex of its label, also when
   * its {@code WHERE} pinned that node to an indexed property ({@code a.id = startNode(r).id}, LDBC Interactive IC14), and the walk
   * never noticed {@code arcadedb.command.timeout}: it runs inside one row, where no step checks the deadline (issue #13622).
   * <p>
   * The start is now sought through the index, as the MATCH spelling is. Whether a candidate was visited is observed with a
   * "poison" person whose inline {@code WHERE} raises a division by zero: a scan reaches it and fails, a seek of other ids never
   * does. Each seek test is paired with the shape that cannot be sought, which still fails on it, so the probe can fail.
   *
   * @author robfrank (ro.franchini@gmail.com)
   */
  @Nested
  class PatternComprehensionUncorrelatedStart extends TestHelper {
    /** The IC14 weight of a relationship r, as the LDBC Interactive implementation writes it. */
    private static final String IC14_WEIGHT = """
        [(a:Person)<-[:HAS_CREATOR]-(:Comment)-[:REPLY_OF]->(:Post)-[:HAS_CREATOR]->(b:Person)
         WHERE (a.id = startNode(r).id AND b.id = endNode(r).id) OR (a.id = endNode(r).id AND b.id = startNode(r).id)
         | 1.0]""";

    private static final String WEIGHTS = "MATCH (p:Person)-[r:KNOWS]->(q:Person) RETURN p.id AS p, q.id AS q, size(" + IC14_WEIGHT
        + ") AS w ORDER BY p, q";

    /** The same weights with MATCH: the reference the comprehension must agree with. */
    private static final String WEIGHTS_BY_MATCH = """
        MATCH (p:Person)-[r:KNOWS]->(q:Person)
        OPTIONAL MATCH (a:Person)<-[:HAS_CREATOR]-(c:Comment)-[:REPLY_OF]->(:Post)-[:HAS_CREATOR]->(b:Person)
        WHERE (a.id = p.id AND b.id = q.id) OR (a.id = q.id AND b.id = p.id)
        RETURN p.id AS p, q.id AS q, count(c) AS w ORDER BY p, q""";

    /** Raises "/ by zero" for the poison person, and is true for every other one. */
    private static final String POISON_CHECK = "(a:Person WHERE 10 / a.d > 0)";

    @Override
    protected void beginTest() {
      final VertexType person = database.getSchema().createVertexType("Person");
      person.createProperty("id", Long.class);
      person.createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, true, "id");
      database.getSchema().createVertexType("Comment");
      database.getSchema().createVertexType("Post");
      database.getSchema().createEdgeType("KNOWS");
      database.getSchema().createEdgeType("HAS_CREATOR");
      database.getSchema().createEdgeType("REPLY_OF");

      database.transaction(() -> {
        final List<MutableVertex> persons = new ArrayList<>();
        for (long i = 1; i <= 6; i++)
          persons.add(database.newVertex("Person").set("id", i).set("d", 1).save());
        // Reached by nothing the tests seek: only a scan of :Person meets it
        database.newVertex("Person").set("id", 99L).set("d", 0).save();

        for (int i = 0; i < persons.size(); i++)
          for (int j = 1; j <= 2; j++)
            persons.get(i).newEdge("KNOWS", persons.get((i + j) % persons.size())).save();

        // Posts by persons i % 6, comments by person (i * 5) % 6 replying to post i % 4: several directions and counts per pair
        final List<MutableVertex> posts = new ArrayList<>();
        for (int i = 0; i < 4; i++) {
          final MutableVertex post = database.newVertex("Post").set("id", (long) i).save();
          post.newEdge("HAS_CREATOR", persons.get(i % persons.size())).save();
          posts.add(post);
        }
        for (int i = 0; i < 24; i++) {
          final MutableVertex comment = database.newVertex("Comment").set("id", (long) i).save();
          comment.newEdge("HAS_CREATOR", persons.get((i * 5) % persons.size())).save();
          comment.newEdge("REPLY_OF", posts.get(i % posts.size())).save();
        }
      });
    }

    // Regression: #13622
    @Test
    void ic14WeightsAgreeWithTheMatchSpellingWithAndWithoutTheIndex() {
      final List<Map<String, Object>> expected = rows(WEIGHTS_BY_MATCH);
      assertThat(expected).hasSize(12);
      assertThat(expected).anySatisfy(row -> assertThat(((Number) row.get("w")).longValue()).isGreaterThan(0L));

      assertThat(weights(rows(WEIGHTS))).isEqualTo(weights(expected));

      // The scan the comprehension falls back to without an index answers the same
      dropPersonIdIndex();
      assertThat(weights(rows(WEIGHTS))).isEqualTo(weights(expected));
    }

    // Regression: #13622
    @Test
    void anEqualityOnTheIndexedPropertySeeksTheStart() {
      // The poison person is never visited: a scan would raise the division by zero
      assertThat(list("RETURN [" + POISON_CHECK + "-[:KNOWS]->(b) WHERE a.id = 2 | b.id] AS l")).containsExactlyInAnyOrder(3L, 4L);
      // Either side of =, and a value read from the outer row
      assertThat(list("WITH 3 AS x RETURN [" + POISON_CHECK + "-[:KNOWS]->(b) WHERE x = a.id | b.id] AS l"))
          .containsExactlyInAnyOrder(4L, 5L);
      // The probe can fail: without the index the same comprehension scans and meets the poison person
      dropPersonIdIndex();
      assertThatThrownBy(() -> list("RETURN [" + POISON_CHECK + "-[:KNOWS]->(b) WHERE a.id = 2 | b.id] AS l"))
          .hasStackTraceContaining("/ by zero");
    }

    // Regression: #13622
    @Test
    void eachBranchOfAnOrPinningTheSamePropertyIsSought() {
      assertThat(list("RETURN [" + POISON_CHECK + "-[:KNOWS]->(b) WHERE (a.id = 1 AND b.id = 2) OR (a.id = 5 AND b.id = 1) | b.id] AS l"))
          .containsExactlyInAnyOrder(2L, 1L);
      // A branch that does not pin a.id leaves every person a candidate: the scan answers, and meets the poison person
      assertThatThrownBy(() -> list("RETURN [" + POISON_CHECK + "-[:KNOWS]->(b) WHERE a.id = 1 OR b.id = 2 | b.id] AS l"))
          .hasStackTraceContaining("/ by zero");
    }

    // Regression: #13622
    @Test
    void aValueReadingAVariableOfThePatternIsNotSought() {
      // b is bound by the pattern, so b.id is not known before the walk: the start is scanned
      assertThatThrownBy(() -> list("RETURN [" + POISON_CHECK + "-[:KNOWS]->(b) WHERE a.id = b.id - 1 | b.id] AS l"))
          .hasStackTraceContaining("/ by zero");
    }

    // Regression: #13622
    @Test
    void anInListAndAnInlinePropertyAreSought() {
      assertThat(list("RETURN [" + POISON_CHECK + "-[:KNOWS]->(b) WHERE a.id IN [1, 6] | b.id] AS l"))
          .containsExactlyInAnyOrder(2L, 3L, 1L, 2L);
      assertThat(list("WITH [2, null, 2] AS ids RETURN [" + POISON_CHECK + "-[:KNOWS]->(b) WHERE a.id IN ids | b.id] AS l"))
          .containsExactlyInAnyOrder(3L, 4L);
      assertThat(list("RETURN [(a:Person {id: 4} WHERE 10 / a.d > 0)-[:KNOWS]->(b) | b.id] AS l")).containsExactlyInAnyOrder(5L, 6L);
      // A null value equals nothing: nothing is walked and nothing matches
      assertThat(list("RETURN [" + POISON_CHECK + "-[:KNOWS]->(b) WHERE a.id = null | b.id] AS l")).isEmpty();
    }

    // Regression: #13622
    @Test
    void anAndPinningTheSamePropertyTwiceSeeksAndKeepsBothPredicates() {
      // Both sides pin a.id: the seek takes the fewer values, every predicate is still evaluated on each candidate
      assertThat(list("RETURN [" + POISON_CHECK + "-[:KNOWS]->(b) WHERE a.id IN [1, 2, 3] AND a.id = 2 | b.id] AS l"))
          .containsExactlyInAnyOrder(3L, 4L);
      assertThat(list("RETURN [" + POISON_CHECK + "-[:KNOWS]->(b) WHERE a.id = 2 AND a.id IN [1, 2, 3] | b.id] AS l"))
          .containsExactlyInAnyOrder(3L, 4L);
      // Disjoint pins: the seek yields candidates, the predicates reject them all
      assertThat(list("RETURN [" + POISON_CHECK + "-[:KNOWS]->(b) WHERE a.id = 2 AND a.id = 3 | b.id] AS l")).isEmpty();
      // An inline pin and a WHERE pin on the same property
      assertThat(list("RETURN [(a:Person {id: 2} WHERE 10 / a.d > 0)-[:KNOWS]->(b) WHERE a.id IN [2, 3] | b.id] AS l"))
          .containsExactlyInAnyOrder(3L, 4L);
    }

    // Regression: #13622
    @Test
    void aNegatedInequalityIsSoughtAsTheEquality() {
      assertThat(list("RETURN [" + POISON_CHECK + "-[:KNOWS]->(b) WHERE NOT (a.id <> 2) | b.id] AS l")).containsExactlyInAnyOrder(3L, 4L);
    }

    // Regression: #13622
    @Test
    void aPinOnAPropertyWithNoIndexIsSkippedForTheIndexedOne() {
      // a.d has no index: the seek uses a.id
      assertThat(list("RETURN [" + POISON_CHECK + "-[:KNOWS]->(b) WHERE a.d = 1 AND a.id = 2 | b.id] AS l"))
          .containsExactlyInAnyOrder(3L, 4L);
      // Only a.d is pinned: nothing to seek with, the scan meets the poison person
      assertThatThrownBy(() -> list("RETURN [" + POISON_CHECK + "-[:KNOWS]->(b) WHERE a.d = 1 | b.id] AS l"))
          .hasStackTraceContaining("/ by zero");
    }

    // Regression: #13622
    @Test
    void shapesThatPinNothingExactlyAreScanned() {
      // XOR pins nothing
      assertThatThrownBy(() -> list("RETURN [" + POISON_CHECK + "-[:KNOWS]->(b) WHERE a.id = 2 XOR b.id = 3 | b.id] AS l"))
          .hasStackTraceContaining("/ by zero");
      // An IN element that reads a variable of the pattern
      assertThatThrownBy(() -> list("RETURN [" + POISON_CHECK + "-[:KNOWS]->(b) WHERE a.id IN [2, b.id] | b.id] AS l"))
          .hasStackTraceContaining("/ by zero");
      // A value that can change between two evaluations
      assertThatThrownBy(() -> list("RETURN [" + POISON_CHECK + "-[:KNOWS]->(b) WHERE a.id = toInteger(rand() * 0) + 2 | b.id] AS l"))
          .hasStackTraceContaining("/ by zero");
      // The same inline: the inline map rejects the poison person before its WHERE runs, so only the answer can be checked
      assertThat(list("RETURN [(a:Person {id: toInteger(rand() * 0) + 2})-[:KNOWS]->(b) | b.id] AS l")).containsExactlyInAnyOrder(3L, 4L);
    }

    // Regression: #13622
    @Test
    void anUnknownLabelAnswersNoMatch() {
      assertThat(list("RETURN [(a:Nobody)-[:KNOWS]->(b) WHERE a.id = 2 | b.id] AS l")).isEmpty();
    }

    // Regression: #13622
    @Test
    void aSubtypeIsSoughtThroughTheIndexOfItsSupertype() {
      database.getSchema().createVertexType("Student").addSuperType("Person");
      database.transaction(() -> {
        final MutableVertex student = database.newVertex("Student").set("id", 7L).set("d", 1).save();
        student.newEdge("KNOWS", database.query("opencypher", "MATCH (p:Person {id: 1}) RETURN p").next().getVertex().get()).save();
      });
      // The index of Person holds the persons 2 and 7: only the Student is a candidate
      assertThat(list("RETURN [(a:Student)-[:KNOWS]->(b) WHERE a.id IN [2, 7] | b.id] AS l")).containsExactly(1L);
    }

    // Regression: #13622
    @Test
    void theWalkOfAComprehensionStopsAtTheCommandTimeout() {
      // Persons with no index on x, 30 KNOWS each: the 4-hop walk from every one of them is ~800M expansions
      database.getSchema().createVertexType("Walker");
      database.transaction(() -> {
        final List<MutableVertex> walkers = new ArrayList<>();
        for (int i = 0; i < 1000; i++)
          walkers.add(database.newVertex("Walker").set("x", i).save());
        for (int i = 0; i < walkers.size(); i++)
          for (int j = 1; j <= 30; j++)
            walkers.get(i).newEdge("KNOWS", walkers.get((i * 31 + j * 17) % walkers.size())).save();
      });

      database.getConfiguration().setValue(GlobalConfiguration.COMMAND_TIMEOUT, 500L);
      try {
        final StallAwareStopwatch stopwatch = StallAwareStopwatch.start();
        assertThatThrownBy(() -> list(
            "RETURN [(a:Walker)-[:KNOWS]->()-[:KNOWS]->()-[:KNOWS]->()-[:KNOWS]->(b:Walker) WHERE a.x = b.x + 1000 | 1] AS l"))
            .hasStackTraceContaining(GlobalConfiguration.COMMAND_TIMEOUT.getKey());
        stopwatch.assertGaveUpWithin(30_000L, "a comprehension walk aborted from inside, not run to the end");
      } finally {
        database.getConfiguration().setValue(GlobalConfiguration.COMMAND_TIMEOUT, GlobalConfiguration.COMMAND_TIMEOUT.getDefValue());
      }
    }

    private void dropPersonIdIndex() {
      for (final TypeIndex index : database.getSchema().getType("Person").getAllIndexes(false))
        database.getSchema().dropIndex(index.getName());
    }

    private List<Object> list(final String query) {
      try (final ResultSet rs = database.query("opencypher", query)) {
        final List<Object> values = rs.next().getProperty("l");
        final List<Object> normalized = new ArrayList<>(values.size());
        for (final Object value : values)
          normalized.add(value instanceof Number n ? (Object) n.longValue() : value);
        return normalized;
      }
    }

    private List<Map<String, Object>> rows(final String query) {
      final List<Map<String, Object>> rows = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher", query)) {
        while (rs.hasNext()) {
          final Result row = rs.next();
          rows.add(row.toMap());
        }
      }
      return rows;
    }

    private static List<String> weights(final List<Map<String, Object>> rows) {
      final List<String> weights = new ArrayList<>(rows.size());
      for (final Map<String, Object> row : rows)
        weights.add(row.get("p") + "-" + row.get("q") + ":" + ((Number) row.get("w")).longValue());
      return weights;
    }
  }

  /**
   * Regression test for issue #5111: a single-hop pattern comprehension must honor the inline
   * relationship property filter {@code {prop: value}}. The reported query
   * {@code [(a)-[:R {w: 1}]->(b) | b.name]} returned every neighbor instead of applying the filter.
   * This is the same defect as issue #5139 (fixed in PatternComprehensionExpression.matchesEdgeProperties);
   * this test pins the exact scenario from the bug report. Neo4j 5.26 returns an empty list here.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class PatternComprehensionInlineRelProperty extends TestHelper {
    @Override
    protected void beginTest() {
      database.getSchema().createVertexType("Person");
      database.getSchema().createEdgeType("R");

      // Alice -[R {w: 3}]-> Bob
      // Alice -[R {w: 5}]-> Dave
      // No relationship from Alice has w = 1.
      database.command("opencypher",
          """
          CREATE (alice:Person {name: 'Alice'}), \
          (bob:Person {name: 'Bob'}), \
          (dave:Person {name: 'Dave'}), \
          (alice)-[:R {w: 3}]->(bob), \
          (alice)-[:R {w: 5}]->(dave)""");
    }

    // Regression: #5111
    @Test
    void inlineRelPropertyFilterWithNoMatchReturnsEmpty() {
      // w = 1 matches no relationship, so the comprehension must be empty (Neo4j returns []).
      final ResultSet rs = database.query("opencypher",
          """
          MATCH (a:Person {name: 'Alice'})
          RETURN [(a)-[:R {w: 1}]->(b) | b.name] AS names""");

      assertThat(rs.hasNext()).isTrue();
      final List<Object> names = rs.next().getProperty("names");
      assertThat(names).isEmpty();
    }

    // Regression: #5111
    @Test
    void inlineRelPropertyFilterWithOneMatchReturnsSubset() {
      // Only Alice -[R {w: 3}]-> Bob qualifies.
      final ResultSet rs = database.query("opencypher",
          """
          MATCH (a:Person {name: 'Alice'})
          RETURN [(a)-[:R {w: 3}]->(b) | b.name] AS names""");

      assertThat(rs.hasNext()).isTrue();
      final List<Object> names = rs.next().getProperty("names");
      assertThat(names).containsExactly("Bob");
    }

    // Regression: #5111
    @Test
    void explicitWhereFilterStillWorks() {
      // Control: the documented workaround must keep returning empty.
      final ResultSet rs = database.query("opencypher",
          """
          MATCH (a:Person {name: 'Alice'})
          RETURN [(a)-[r:R]->(b) WHERE r.w = 1 | b.name] AS names""");

      assertThat(rs.hasNext()).isTrue();
      final List<Object> names = rs.next().getProperty("names");
      assertThat(names).isEmpty();
    }

    // Regression: #5111
    @Test
    void noInlineFilterReturnsAllNeighbors() {
      // Sanity: without the inline filter both neighbors are returned.
      final ResultSet rs = database.query("opencypher",
          """
          MATCH (a:Person {name: 'Alice'})
          RETURN [(a)-[:R]->(b) | b.name] AS names""");

      assertThat(rs.hasNext()).isTrue();
      final List<Object> names = rs.next().getProperty("names");
      assertThat(names).containsExactlyInAnyOrder("Bob", "Dave");
    }
  }

  // Regression: #5146
  /**
   * Regression tests for issue #5146: pattern comprehension with combined relationship inline
   * property filter and target-node inline label/property filter must return the correct match.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class RelationshipAndNodeInlineFilters extends TestHelper {
    @Override
    protected void beginTest() {
      database.command("opencypher",
          """
          CREATE
            (src:Q {name: 'src'}),
            (t2:A {name: 't2', v: 10}),
            (t3:A:B {name: 't3', v: 20}),
            (t4:B {name: 't4', v: 30}),
            (src)-[:QE {w: 1}]->(t2),
            (src)-[:QE {w: 2}]->(t3),
            (src)-[:QE {w: 3}]->(t4)""");
    }

    @Test
    void combinedRelAndNodeInlineFilters() {
      final ResultSet rs = database.query("opencypher",
          """
          MATCH (a:Q {name: 'src'})
          RETURN [(a)-[:QE {w: 1}]->(b:A {v: 10}) | b.name] AS names""");

      assertThat(rs.hasNext()).isTrue();
      final List<Object> names = rs.next().getProperty("names");
      assertThat(names).containsExactly("t2");
    }

    @Test
    void relFilterAlone() {
      final ResultSet rs = database.query("opencypher",
          """
          MATCH (a:Q {name: 'src'})
          RETURN [(a)-[:QE {w: 1}]->(b) | b.name] AS names""");

      assertThat(rs.hasNext()).isTrue();
      final List<Object> names = rs.next().getProperty("names");
      assertThat(names).containsExactly("t2");
    }

    @Test
    void nodeFilterAlone() {
      final ResultSet rs = database.query("opencypher",
          """
          MATCH (a:Q {name: 'src'})
          RETURN [(a)-[:QE]->(b:A {v: 10}) | b.name] AS names""");

      assertThat(rs.hasNext()).isTrue();
      final List<Object> names = rs.next().getProperty("names");
      assertThat(names).containsExactly("t2");
    }

    @Test
    void explicitWhereForm() {
      final ResultSet rs = database.query("opencypher",
          """
          MATCH (a:Q {name: 'src'})
          RETURN [(a)-[r:QE]->(b:A) WHERE r.w = 1 AND b.v = 10 | b.name] AS names""");

      assertThat(rs.hasNext()).isTrue();
      final List<Object> names = rs.next().getProperty("names");
      assertThat(names).containsExactly("t2");
    }
  }

  /**
   * Regression tests for issue #16169: a node variable the pattern names twice is one node, also when it is the pattern itself
   * that binds it and not the outer row.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class Issue16169RepeatedNodeVariable extends TestHelper {
    @Override
    protected void beginTest() {
      // A chain with no loop and no cycle
      database.command("opencypher", "CREATE (:O4A {id: 1})-[:R]->(:O4A {id: 2})-[:R]->(:O4A {id: 3})");
    }

    @Test
    void anUnboundRepeatedEndpointMatchesNoEdgeBetweenDistinctNodes() {
      assertThat(list("RETURN [p = (a)-[]->(a) | p] AS l")).isEmpty();
      assertThat(list("RETURN [p = (a)-[]->(a) WHERE EXISTS { RETURN 1 } | p] AS l")).isEmpty();
      assertThat(list("RETURN [(a:O4A)<-[:R]-(a) | a.id] AS l")).isEmpty();
      assertThat(list("RETURN [(a)-[]-(a) | a.id] AS l")).isEmpty();
      assertThat(list("RETURN [(a)-[]->(b) | a.id] AS l")).containsExactlyInAnyOrder(1, 2);
      assertThat(number("RETURN size([(a)-[]->(a) | a]) AS l")).isZero();
    }

    @Test
    void anUnboundRepeatedEndpointMatchesTheSelfLoop() {
      selfLoopOn(2);
      assertThat(list("RETURN [(a)-[]->(a) | a.id] AS l")).containsExactly(2);
      assertThat(list("RETURN [(a)<-[]-(a) | a.id] AS l")).containsExactly(2);
      assertThat(list("RETURN [(a)-[]-(a) | a.id] AS l")).containsExactly(2);
      assertThat(list("RETURN [p = (a)-[]->(a) | length(p)] AS l")).containsExactly(1L);
      assertThat(number("RETURN size([(a)-[]->(a) | a]) AS l")).isEqualTo(1L);
    }

    @Test
    void aVariableLengthHopEndsOnTheNodeItStartedFrom() {
      assertThat(list("RETURN [(a)-[*1..3]->(a) | a.id] AS l")).isEmpty();
      assertThat(list("RETURN [(a)-[*0..3]->(a) | a.id] AS l")).containsExactlyInAnyOrder(1, 2, 3);
      closeTheCycle();
      assertThat(list("RETURN [(a)-[*1..3]->(a) | a.id] AS l")).containsExactlyInAnyOrder(1, 2, 3);
    }

    @Test
    void aVariableRepeatedAcrossHopsIsOneNode() {
      assertThat(list("RETURN [(a)-[]->(b)-[]->(a) | a.id] AS l")).isEmpty();
      assertThat(list("RETURN [(a)-[]->(b)-[]->(c)-[]->(a) | a.id] AS l")).isEmpty();
      closeTheCycle();
      assertThat(list("RETURN [(a)-[]->(b)-[]->(a) | a.id] AS l")).isEmpty();
      assertThat(list("RETURN [(a)-[]->(b)-[]->(c)-[]->(a) | a.id] AS l")).containsExactlyInAnyOrder(1, 2, 3);
    }

    @Test
    void aVariableRepeatedInsideAPatternWithABoundStartIsOneNode() {
      // The start is bound by the outer row, b is bound by the pattern alone
      assertThat(list("MATCH (a:O4A {id: 1}) RETURN [(a)-[]->(b)-[]->(b) | b.id] AS l")).isEmpty();
      selfLoopOn(2);
      assertThat(list("MATCH (a:O4A {id: 1}) RETURN [(a)-[]->(b)-[]->(b) | b.id] AS l")).containsExactly(2);
    }

    @Test
    void theComprehensionAnswersWhatTheMatchSpellingDoes() {
      closeTheCycle();
      selfLoopOn(3);
      for (final String pattern : List.of("(a)-[]->(a)", "(a)-[]-(a)", "(a)-[]->(b)-[]->(b)", "(a)-[]->(b)-[]->(a)",
          "(a)-[*1..3]->(a)", "(a)-[]->(b)-[*1..2]->(a)", "(a)-[]->(b)-[]->(c)-[]->(a)"))
        assertThat(list("RETURN [" + pattern + " | a.id] AS l")).as(pattern)
            .containsExactlyInAnyOrderElementsOf(list("MATCH " + pattern + " RETURN collect(a.id) AS l"));
    }

    private void closeTheCycle() {
      database.command("opencypher", "MATCH (x:O4A {id: 3}), (y:O4A {id: 1}) CREATE (x)-[:R]->(y)");
    }

    private void selfLoopOn(final int id) {
      database.command("opencypher", "MATCH (x:O4A {id: " + id + "}) CREATE (x)-[:R]->(x)");
    }

    private List<Object> list(final String query) {
      try (final ResultSet rs = database.query("opencypher", query)) {
        return new ArrayList<>(rs.next().<List<Object>>getProperty("l"));
      }
    }

    private long number(final String query) {
      try (final ResultSet rs = database.query("opencypher", query)) {
        return rs.next().<Number>getProperty("l").longValue();
      }
    }
  }
}
