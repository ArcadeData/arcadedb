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
import com.arcadedb.exception.CommandSemanticException;
import com.arcadedb.graph.Edge;
import com.arcadedb.graph.Vertex;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInfo;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * FOREACH: CASE and EXISTS in the body, body scope, created counts and visibility in RETURN.
 * <p>
 * Each nested class holds the regression tests of the GitHub issue its name carries.
 */
class CypherForeachTest {
  /**
   * Regression test for https://github.com/ArcadeData/arcadedb/issues/4993
   * <p>
   * FOREACH with CASE WHEN exists(pattern) must honor the CASE condition: the FOREACH body
   * must only execute for rows where the pattern predicate is true.
   */
  @Nested
  class Issue4993ForeachCaseExists {
    private Database database;

    @BeforeEach
    void setUp(final TestInfo testInfo) {
      final String databasePath = "./target/databases/testopencypher-4993-" + testInfo.getTestMethod().get().getName();
      final DatabaseFactory factory = new DatabaseFactory(databasePath);
      if (factory.exists())
        factory.open().drop();
      database = factory.create();
    }

    @AfterEach
    void tearDown() {
      if (database != null) {
        database.drop();
        database = null;
      }
    }

    private void seed() {
      database.transaction(() -> {
        database.command("opencypher",
            "CREATE (a:User {active: true}), (b:User {active: false}), (a)-[:FRIEND]->(b)");
        database.command("opencypher", "CREATE (c:User {active: true})");
      });
    }

    private long countFlagged() {
      final ResultSet rs = database.query("opencypher",
          "MATCH (u:User) WHERE u.flagged = true RETURN count(u) AS cnt");
      assertThat(rs.hasNext()).isTrue();
      final Result r = rs.next();
      return ((Number) r.getProperty("cnt")).longValue();
    }

    @Test
    void foreachCaseWhenExistsFunctionStyle() {
      seed();
      database.transaction(() ->
          database.command("opencypher",
              """
              MATCH (u:User {active: true})
              FOREACH (ignore IN CASE WHEN EXISTS((u)-[:FRIEND]->(:User {active: false})) THEN [1] ELSE [] END |
                SET u.flagged = true
              )"""));

      assertThat(countFlagged()).isEqualTo(1L);
    }

    @Test
    void foreachCaseWhenSizeControlCase() {
      seed();
      database.transaction(() ->
          database.command("opencypher",
              """
              MATCH (u:User {active: true})
              FOREACH (ignore IN CASE WHEN size([(u)-[:FRIEND]->(f:User) WHERE f.active = false | f]) > 0 THEN [1] ELSE [] END |
                SET u.flagged = true
              )"""));

      assertThat(countFlagged()).isEqualTo(1L);
    }

    @Test
    void existsFunctionStyleInReturn() {
      // The same function-style exists(pattern) must evaluate as a pattern predicate in any expression
      // context, not just FOREACH. Here it is projected directly in RETURN.
      seed();
      final ResultSet rs = database.query("opencypher",
          """
          MATCH (u:User {active: true})
          RETURN u.active AS active, EXISTS((u)-[:FRIEND]->(:User {active: false})) AS hasInactiveFriend
          ORDER BY hasInactiveFriend DESC""");

      assertThat(rs.hasNext()).isTrue();
      assertThat((Boolean) rs.next().getProperty("hasInactiveFriend")).isTrue();
      assertThat(rs.hasNext()).isTrue();
      assertThat((Boolean) rs.next().getProperty("hasInactiveFriend")).isFalse();
      assertThat(rs.hasNext()).isFalse();
    }

    @Test
    void foreachCaseWhenExistsSubqueryControlCase() {
      seed();
      database.transaction(() ->
          database.command("opencypher",
              """
              MATCH (u:User {active: true})
              FOREACH (ignore IN CASE WHEN EXISTS { (u)-[:FRIEND]->(:User {active: false}) } THEN [1] ELSE [] END |
                SET u.flagged = true
              )"""));

      assertThat(countFlagged()).isEqualTo(1L);
    }
  }

  /**
   * Regression test for https://github.com/ArcadeData/arcadedb/issues/5114
   * <p>
   * FOREACH mutations to a matched node must be visible to a RETURN in the same query,
   * matching Neo4j / Memgraph / FalkorDB behaviour (and ArcadeDB's own direct SET behaviour).
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class Issue5114ForeachReturnVisibility {
    private Database database;

    @BeforeEach
    void setUp(final TestInfo testInfo) {
      final String databasePath = "./target/databases/testopencypher-5114-" + testInfo.getTestMethod().get().getName();
      final DatabaseFactory factory = new DatabaseFactory(databasePath);
      if (factory.exists())
        factory.open().drop();
      database = factory.create();
    }

    @AfterEach
    void tearDown() {
      if (database != null) {
        database.drop();
        database = null;
      }
    }

    private long commandVal(final String query) {
      final ResultSet rs = database.command("opencypher", query);
      assertThat(rs.hasNext()).isTrue();
      final Result r = rs.next();
      return ((Number) r.getProperty("val")).longValue();
    }

    private long queryVal(final String query) {
      final ResultSet rs = database.query("opencypher", query);
      assertThat(rs.hasNext()).isTrue();
      final Result r = rs.next();
      return ((Number) r.getProperty("val")).longValue();
    }

    @Test
    void foreachSetVisibleToReturn() {
      database.transaction(() -> database.command("opencypher", "CREATE (n:Node {id: 0, val: 0})"));

      database.transaction(() -> {
        final long sameQuery = commandVal("""
            MATCH (n:Node {id: 0})
            FOREACH (x IN [1] | SET n.val = 42)
            RETURN n.val AS val""");
        assertThat(sameQuery).isEqualTo(42L);
      });

      // Subsequent read must still be 42 (mutation persisted).
      assertThat(queryVal("MATCH (n:Node {id: 0}) RETURN n.val AS val")).isEqualTo(42L);
    }

    @Test
    void multipleForeachBlocksVisibleToReturn() {
      database.transaction(() -> database.command("opencypher", "CREATE (n:Node {id: 2, val: 0})"));

      database.transaction(() -> {
        final long sameQuery = commandVal("""
            MATCH (n:Node {id: 2})
            FOREACH (x IN [1] | SET n.val = 10)
            FOREACH (y IN [1] | SET n.val = 20)
            FOREACH (z IN [1] | SET n.val = 30)
            RETURN n.val AS val""");
        assertThat(sameQuery).isEqualTo(30L);
      });

      assertThat(queryVal("MATCH (n:Node {id: 2}) RETURN n.val AS val")).isEqualTo(30L);
    }

    @Test
    void foreachIncrementVisibleToReturn() {
      database.transaction(() -> database.command("opencypher", "CREATE (n:Node {id: 3, val: 0})"));

      database.transaction(() -> {
        final long sameQuery = commandVal("""
            MATCH (n:Node {id: 3})
            FOREACH (x IN [1, 2, 3] | SET n.val = n.val + 1)
            RETURN n.val AS val""");
        assertThat(sameQuery).isEqualTo(3L);
      });

      assertThat(queryVal("MATCH (n:Node {id: 3}) RETURN n.val AS val")).isEqualTo(3L);
    }

    @Test
    void directSetStillVisibleToReturn() {
      // Control: direct SET already works; guard against regressions.
      database.transaction(() -> database.command("opencypher", "CREATE (n:Node {id: 1, val: 0})"));

      database.transaction(() -> {
        final long sameQuery = commandVal("""
            MATCH (n:Node {id: 1})
            SET n.val = 42
            RETURN n.val AS val""");
        assertThat(sameQuery).isEqualTo(42L);
      });
    }
  }

  /**
   * Regression test for https://github.com/ArcadeData/arcadedb/issues/5166
   * <p>
   * When {@code FOREACH ... CREATE} is directly followed by {@code RETURN count(var)} (an
   * aggregation over the outer MATCH variable), the {@code TypeCountStep} O(1) optimization
   * short-circuited the whole plan, silently discarding the FOREACH write side effects.
   * Neo4j persists the created node; ArcadeDB must too.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class Issue5166ForeachCreateCount {
    private Database database;

    @BeforeEach
    void setUp(final TestInfo testInfo) {
      final String databasePath = "./target/databases/testopencypher-5166-" + testInfo.getTestMethod().get().getName();
      final DatabaseFactory factory = new DatabaseFactory(databasePath);
      if (factory.exists())
        factory.open().drop();
      database = factory.create();
    }

    @AfterEach
    void tearDown() {
      if (database != null) {
        database.drop();
        database = null;
      }
    }

    private long count(final String label) {
      final ResultSet rs = database.query("opencypher", "MATCH (n:" + label + ") RETURN count(n) AS c");
      assertThat(rs.hasNext()).isTrue();
      return ((Number) rs.next().getProperty("c")).longValue();
    }

    @Test
    void foreachCreateFollowedByCountVarPersists() {
      database.transaction(() -> database.command("opencypher", "CREATE (a:A {id: 1})"));

      database.transaction(() -> {
        final ResultSet rs = database.command("opencypher", """
            MATCH (a:A)
            FOREACH (x IN [1] | CREATE (:FB {id: x}))
            RETURN count(a) AS c""");
        assertThat(rs.hasNext()).isTrue();
        final Result r = rs.next();
        assertThat(((Number) r.getProperty("c")).longValue()).isEqualTo(1L);
      });

      // The FB node created inside FOREACH must be persisted (was silently lost before the fix).
      assertThat(count("FB")).isEqualTo(1L);
    }

    @Test
    void foreachCreateMultipleFollowedByCountVarPersists() {
      database.transaction(() -> database.command("opencypher", "CREATE (a:A {id: 1})"));

      database.transaction(() -> {
        final ResultSet rs = database.command("opencypher", """
            MATCH (a:A)
            FOREACH (x IN [1, 2, 3] | CREATE (:FB {id: x}))
            RETURN count(a) AS c""");
        assertThat(rs.hasNext()).isTrue();
        assertThat(((Number) rs.next().getProperty("c")).longValue()).isEqualTo(1L);
      });

      assertThat(count("FB")).isEqualTo(3L);
    }

    @Test
    void foreachCreateWithIntermediateWithStillWorks() {
      // The documented workaround must keep working.
      database.transaction(() -> database.command("opencypher", "CREATE (a:A {id: 1})"));

      database.transaction(() -> {
        final ResultSet rs = database.command("opencypher", """
            MATCH (a:A)
            FOREACH (x IN [1] | CREATE (:FB {id: x}))
            WITH a
            RETURN count(a) AS c""");
        assertThat(rs.hasNext()).isTrue();
        assertThat(((Number) rs.next().getProperty("c")).longValue()).isEqualTo(1L);
      });

      assertThat(count("FB")).isEqualTo(1L);
    }

    @Test
    void plainMatchCountVarStillOptimized() {
      // Control: the O(1) TypeCountStep optimization must still apply when there is no FOREACH.
      database.transaction(() -> {
        database.command("opencypher", "CREATE (:A {id: 1})");
        database.command("opencypher", "CREATE (:A {id: 2})");
        database.command("opencypher", "CREATE (:A {id: 3})");
      });

      assertThat(count("A")).isEqualTo(3L);
    }
  }

  /**
   * Regression tests for issue #8105: {@code VariableScopeValidator.validateVariableScope} skipped the
   * body of a {@code FOREACH} clause entirely, so a body writing through a variable a preceding
   * {@code WITH} had dropped - or one that was never bound at all - was accepted, did nothing, and
   * reported success instead of raising {@code UndefinedVariable} the way Neo4j does.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class Issue8105ForeachBodyScope extends TestHelper {
    @Override
    protected void beginTest() {
      database.command("opencypher", "CREATE (:Function {Name:'Zeta'})");
    }

    /** The reporter's query: `f` is dropped by the projecting WITH, then written to inside FOREACH's SET. */
    @Test
    void foreachSetReferencingDroppedVariableThrows() {
      assertThatThrownBy(() -> database.command("opencypher",
          """
          MATCH (f:Function) \
          WITH f.Name AS BF \
          FOREACH (x IN [1] | SET f.Name = 'q') \
          RETURN BF""").close())
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("UndefinedVariable")
          .hasMessageContaining("'f'");
    }

    /** Same shape, but the never-bound name is referenced inside FOREACH's REMOVE. */
    @Test
    void foreachRemoveReferencingUnboundVariableThrows() {
      assertThatThrownBy(() -> database.command("opencypher",
          """
          MATCH (f:Function) \
          FOREACH (x IN [1] | REMOVE ghost.Name) \
          RETURN f.Name AS BusinessFunction""").close())
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("UndefinedVariable")
          .hasMessageContaining("'ghost'");
    }

    /** Same shape, but the out-of-scope reference is inside a FOREACH nested two levels deep. */
    @Test
    void nestedForeachReferencingDroppedVariableThrows() {
      assertThatThrownBy(() -> database.command("opencypher",
          """
          MATCH (f:Function) \
          WITH f.Name AS BF \
          FOREACH (x IN [1] | FOREACH (y IN [1] | SET f.Name = 'q')) \
          RETURN BF""").close())
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("UndefinedVariable")
          .hasMessageContaining("'f'");
    }

    /** Control: a variable the FOREACH body can legitimately see still works, and the write takes effect. */
    @Test
    void foreachSetReferencingInScopeVariableSucceeds() {
      database.command("opencypher",
          """
          MATCH (f:Function) \
          FOREACH (x IN [1] | SET f.Name = 'Updated')""").close();

      try (final ResultSet rs = database.query("opencypher", "MATCH (f:Function) RETURN f.Name AS name")) {
        assertThat(rs.hasNext()).isTrue();
        assertThat(rs.next().<String>getProperty("name")).isEqualTo("Updated");
        assertThat(rs.hasNext()).isFalse();
      }
    }

    /** Control: the FOREACH's own loop variable is in scope inside its body. */
    @Test
    void foreachLoopVariableIsInScopeInsideBody() {
      database.command("opencypher",
          "CREATE (:Counter {Value:0})").close();
      database.command("opencypher",
          """
          MATCH (c:Counter) \
          FOREACH (x IN [1,2,3] | SET c.Value = x)""").close();

      try (final ResultSet rs = database.query("opencypher", "MATCH (c:Counter) RETURN c.Value AS v")) {
        assertThat(rs.hasNext()).isTrue();
        assertThat(rs.next().<Number>getProperty("v").intValue()).isEqualTo(3);
      }
    }
  }

  /**
   * Regression test for https://github.com/ArcadeData/arcadedb/issues/11684
   * <p>
   * A write inside FOREACH must be observable, later in the same statement, through every alias of the node it wrote:
   * #5114 covered the node variable and #10890 the path, this covers a node held in a {@code collect()} list and read
   * back through {@code UNWIND}, and an outer variable whose node the body wrote through a MERGE-bound alias.
   */
  @Nested
  class Issue11684ForeachAliasRefresh extends TestHelper {
    @Override
    protected void beginTest() {
      database.transaction(() -> database.command("opencypher", """
          CREATE (a:Node {id:1,v:1,s:'a',b:true,l:[1,2]})
          CREATE (b:Node {id:2,v:2,s:'b',b:false,l:[]})
          CREATE (c:Node {id:3,v:3,s:'c',b:true,l:[3]})
          CREATE (a)-[:R {k:1}]->(b)
          CREATE (b)-[:R {k:2}]->(c)""").close());
    }

    /** The reporter's first query: the nodes written through the FOREACH loop variable are read back through UNWIND. */
    @Test
    void listBoundNodesObserveForeachWrite() {
      database.transaction(() -> assertThat(idToV("""
          MATCH (a:Node) WHERE a.id <= 2
          WITH collect(a) AS ns
          FOREACH (n IN ns | SET n.v = n.v + 10)
          WITH ns UNWIND ns AS m
          RETURN m.id AS id, m.v AS v ORDER BY id""")).containsExactly(1L, 11L, 2L, 12L));

      assertThat(committedV()).containsExactly(1L, 11L, 2L, 12L, 3L, 3L);
    }

    /** The reporter's second query: the body writes the node through the MERGE-bound m, the outer n is read after it. */
    @Test
    void outerVariableObservesWriteThroughMergeAlias() {
      database.transaction(() -> assertThat(single("""
          MATCH (n:Node {id:3})
          FOREACH (x IN [1] | MERGE (m:Node {id:3}) SET m.v = 99)
          RETURN n.v AS nv""", "nv")).isEqualTo(99L));

      assertThat(committedV()).containsExactly(1L, 1L, 2L, 2L, 3L, 99L);
    }

    /** Each iteration reads the outer n, so the write the previous iteration made through m must already show through it. */
    @Test
    void mergeAliasWriteAccumulatesAcrossIterations() {
      database.transaction(() -> assertThat(single("""
          MATCH (n:Node {id:3})
          FOREACH (x IN [1, 2, 3] | MERGE (m:Node {id:3}) SET m.v = n.v + 1)
          RETURN n.v AS nv""", "nv")).isEqualTo(6L));

      assertThat(committedV()).containsExactly(1L, 1L, 2L, 2L, 3L, 6L);
    }

    /** A list carrying the same node twice: both writes land on it, and every element of the list reads the result. */
    @Test
    void listWithDuplicateNodeObservesEveryWrite() {
      database.transaction(() -> assertThat(idToV("""
          MATCH (a:Node {id:1})
          WITH [a, a] AS ns
          FOREACH (n IN ns | SET n.v = n.v + 10)
          UNWIND ns AS m
          RETURN m.id AS id, m.v AS v""")).containsExactly(1L, 21L, 1L, 21L));

      assertThat(committedV()).containsExactly(1L, 21L, 2L, 2L, 3L, 3L);
    }

    /** A node nested in a list of lists and in a map is the same node, so it reads the write too. */
    @Test
    void nestedListAndMapObserveForeachWrite() {
      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher", """
            MATCH (a:Node {id:1})
            WITH collect(a) AS ns, [[a]] AS nested, {node: a} AS holder
            FOREACH (n IN ns | SET n.v = 42)
            RETURN nested[0][0].v AS nestedV, holder.node.v AS mapV""")) {
          final Result row = rs.next();
          assertThat(row.<Number>getProperty("nestedV").longValue()).isEqualTo(42L);
          assertThat(row.<Number>getProperty("mapV").longValue()).isEqualTo(42L);
          assertThat(rs.hasNext()).isFalse();
        }
      });
    }

    /** The write is made by a nested FOREACH: the outer one must still hand the refreshed list on. */
    @Test
    void nestedForeachWriteReachesList() {
      database.transaction(() -> assertThat(idToV("""
          MATCH (a:Node) WHERE a.id <= 2
          WITH collect(a) AS ns
          FOREACH (x IN [1] | FOREACH (n IN ns | SET n.v = n.v + 10))
          UNWIND ns AS m
          RETURN m.id AS id, m.v AS v ORDER BY id""")).containsExactly(1L, 11L, 2L, 12L));
    }

    /** Control: FOREACH over one node with SET, read back through the node variable itself (#5114). */
    @Test
    void singleNodeForeachSetVisibleToReturn() {
      database.transaction(() -> assertThat(single("""
          MATCH (n:Node {id:2})
          FOREACH (x IN [1] | SET n.v = 7)
          RETURN n.v AS nv""", "nv")).isEqualTo(7L));

      assertThat(committedV()).containsExactly(1L, 1L, 2L, 7L, 3L, 3L);
    }

    /** Control: a FOREACH that writes nothing leaves the list as it was. */
    @Test
    void readOnlyForeachBodyLeavesListUnchanged() {
      database.transaction(() -> assertThat(idToV("""
          MATCH (a:Node) WHERE a.id <= 2
          WITH collect(a) AS ns
          FOREACH (n IN ns | CREATE (:Log {id: n.id}))
          UNWIND ns AS m
          RETURN m.id AS id, m.v AS v ORDER BY id""")).containsExactly(1L, 1L, 2L, 2L));
    }

    /** The body's MERGE matches several nodes, so it yields several rows: every one of them must reach the outer variable. */
    @Test
    void mergeMatchingSeveralNodesWritesAllOfThem() {
      database.transaction(() -> assertThat(single("""
          MATCH (n:Node {id:3})
          FOREACH (x IN [1] | MERGE (m:Node {b:true}) SET m.v = 50)
          RETURN n.v AS nv""", "nv")).isEqualTo(50L));

      assertThat(committedV()).containsExactly(1L, 50L, 2L, 2L, 3L, 50L);
    }

    /** A relationship held in a collected list reads the write the body made on it. */
    @Test
    void listBoundRelationshipsObserveForeachWrite() {
      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher", """
            MATCH ()-[r:R]->()
            WITH collect(r) AS rs
            FOREACH (e IN rs | SET e.k = e.k + 10)
            WITH rs UNWIND rs AS q
            RETURN q.k AS k ORDER BY k""")) {
          final List<Long> ks = new ArrayList<>();
          while (rs.hasNext())
            ks.add(rs.next().<Number>getProperty("k").longValue());
          assertThat(ks).containsExactly(11L, 12L);
        }
      });
    }

    /** A path held in a collected list reads the write the body made on one of its nodes. */
    @Test
    void listBoundPathsObserveForeachWrite() {
      database.transaction(() -> assertThat(single("""
          MATCH p = (a:Node {id:1})-[:R]->(b:Node)
          WITH collect(p) AS ps, collect(b) AS bs
          FOREACH (n IN bs | SET n.v = 77)
          WITH ps UNWIND ps AS q
          RETURN last(nodes(q)).v AS v""", "v")).isEqualTo(77L));
    }

    /** The row holds nothing but a map carrying the node: the map alone must turn the refresh on. */
    @Test
    void rowHoldingOnlyAMapObservesForeachWrite() {
      database.transaction(() -> assertThat(single("""
          MATCH (a:Node {id:1})
          WITH {node: a} AS holder
          FOREACH (x IN [1] | MERGE (m:Node {id:1}) SET m.v = 60)
          RETURN holder.node.v AS v""", "v")).isEqualTo(60L));

      assertThat(committedV()).containsExactly(1L, 60L, 2L, 2L, 3L, 3L);
    }

    /** A write made through an outer variable, not the loop variable, is read back through a collected list. */
    @Test
    void listObservesWriteThroughOuterVariable() {
      database.transaction(() -> assertThat(idToV("""
          MATCH (a:Node {id:1})
          WITH a, collect(a) AS ns
          FOREACH (x IN [1] | SET a.v = 70)
          UNWIND ns AS m
          RETURN m.id AS id, m.v AS v""")).containsExactly(1L, 70L));

      assertThat(committedV()).containsExactly(1L, 70L, 2L, 2L, 3L, 3L);
    }

    private long single(final String query, final String column) {
      try (final ResultSet rs = database.command("opencypher", query)) {
        final long value = rs.next().<Number>getProperty(column).longValue();
        assertThat(rs.hasNext()).isFalse();
        return value;
      }
    }

    /** The rows of a statement returning id and v, flattened as id, v, id, v... */
    private List<Long> idToV(final String query) {
      try (final ResultSet rs = database.command("opencypher", query)) {
        return flatten(rs);
      }
    }

    /** What an independent query reads after the commit. */
    private List<Long> committedV() {
      try (final ResultSet rs = database.query("opencypher", "MATCH (n:Node) RETURN n.id AS id, n.v AS v ORDER BY id")) {
        return flatten(rs);
      }
    }

    private List<Long> flatten(final ResultSet rs) {
      final List<Long> values = new ArrayList<>();
      while (rs.hasNext()) {
        final Result row = rs.next();
        values.add(row.<Number>getProperty("id").longValue());
        values.add(row.<Number>getProperty("v").longValue());
      }
      return values;
    }
  }

  /**
   * Issue #8734: an empty {@code FOREACH} between clauses of a query changed the cardinality of an {@code OPTIONAL MATCH}
   * over a Cartesian product. The barrier must not change the rows of the query without it.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class EmptyForeachBarrier extends TestHelper {
    private static final String LEFT = """
        OPTIONAL MATCH (), (n0 {k6:false})
        WHERE n0.k1 = true
        WITH *
        WHERE n0 IS NOT NULL
        UNWIND n0.k10 AS alias0
        REMOVE n0.klist, n0:l9:l8
        RETURN {n0:n0,alias0:alias0} AS __layer_row""";

    private static final String RIGHT = """
        FOREACH (elem0 IN [] | CREATE (:BarrierSentinel))
        OPTIONAL MATCH (), (n0 {k6:false})
        WHERE n0.k1 = true
        FOREACH (elem1 IN [] | CREATE (:BarrierSentinel))
        WITH *
        WHERE n0 IS NOT NULL
        FOREACH (elem2 IN [] | CREATE (:BarrierSentinel))
        UNWIND n0.k10 AS alias0
        FOREACH (elem3 IN [] | CREATE (:BarrierSentinel))
        REMOVE n0.klist, n0:l9:l8
        RETURN {n0:n0,alias0:alias0} AS __layer_row""";

    @Override
    protected void beginTest() {
      database.command("opencypher",
          "CREATE (:l11:l6 {k1:true, k6:false, k10:[0]}), (:l11:l5 {k1:true, k6:false, k10:[0]}), (:l8:l11 {k1:true, k6:false, k10:[0]}),"
              + " (:l3:l9 {k1:true, k6:false, k10:[0]}) WITH count(*) AS _ UNWIND range(0,97) AS i CREATE ()");
    }

    // Regression: #8734
    @Test
    void withoutBarrierReturnsEveryCombination() {
      assertThat(rows(LEFT)).hasSize(408);
    }

    // Regression: #8734
    @Test
    void emptyForeachDoesNotChangeTheRows() {
      final List<String> left = rows(LEFT);
      final List<String> right = rows(RIGHT);
      assertThat(right).hasSize(408);
      assertThat(right).containsExactlyInAnyOrderElementsOf(left);
      assertThat(database.getSchema().existsType("BarrierSentinel")).isFalse();
    }

    private List<String> rows(final String query) {
      final List<String> rows = new ArrayList<>();
      try (final ResultSet rs = database.command("opencypher", query)) {
        while (rs.hasNext()) {
          final Result r = rs.next();
          rows.add(String.valueOf((Object) r.getProperty("__layer_row")));
        }
      }
      return rows;
    }
  }

  /**
   * Issue #8733: an empty {@code FOREACH} between the clauses of a query changed what an {@code OPTIONAL MATCH} bound (the
   * {@code n4}, {@code n3} and {@code r0} of the first ordered row came back {@code null}). The query is written in full
   * so the barrier is the only difference between the two shapes, and each shape runs on its own database because the
   * {@code MERGE} writes.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class EmptyForeachBindings extends TestHelper {
    private static final String[] SETUP = {
        "CREATE (n0:l5:l7:l6:l9:l3 {id : 32});",
        "CREATE (n1:l1:l6:l8:l10:l2:l11 {id : 33, k9 : false, k3 : 1386386315});",
        "CREATE (n2:l6:l9:l4 {id : 35, k9 : false, k3 : -498588954});",
        "CREATE (n3:l1:l0:l3:l11:l2:l5:l6:l10:l7:l8 {id : 37});",
        "CREATE (n4:l9:l2:l3:l6:l11:l4 {id : 43});",
        "CREATE (n5:l3:l4:l6:l10:l5:l7:l9:l2:l1:l0:l8:l11 {id : 45});",
        "CREATE (n6:l11:l8:l7:l1:l2:l3:l4:l10:l5:l9:l0:l6 {id : 46});",
        "CREATE (n7:l7:l8:l1:l2:l10:l9:l4:l3 {id : 48, k9 : false});",
        "CREATE (n8:l7:l1:l2:l6:l10:l0:l5:l8:l4:l11:l3 {id : 50, k9 : false, k3 : -1769307175});",
        "CREATE (n9:l1:l6:l10:l7:l3 {id : 51});",
        "CREATE (n10:l11:l2:l1:l3:l4:l7:l10:l9:l8:l5:l6 {id : 53});",
        "CREATE (n11:l11 {id : 55});",
        "CREATE (n12:l5 {id : 58, k9 : false, k3 : -1279228999, k7 : ['h']});",
        "CREATE (n13:l4:l5:l8:l9:l11:l0:l7 {id : 59});",
        "CREATE (n14:l4:l10:l7:l1:l0:l5 {id : 61});",
        "CREATE (n15 {id : 62, k9 : false, k3 : -230629454});",
        "CREATE (n16:l7:l10:l1:l0:l4:l8:l5:l6:l11:l9:l3 {id : 63});",
        "CREATE (n17:l3:l4:l5:l6 {id : 64});",
        "CREATE (n18:l0:l5:l2:l7:l8:l11:l9:l1:l10 {id : 68, k9 : false});",
        "CREATE (n19:l1:l3:l7:l4 {id : 69});",
        "CREATE (n20:l10:l1:l11:l3:l9:l8:l6:l5:l7 {id : 72, k9 : false, k3 : 1131434370});",
        "CREATE (n21:l4:l5:l6:l8:l1:l10:l7:l9:l2:l3:l11:l0 {id : 74});",
        "CREATE (n22:l3:l7:l5 {id : 77});",
        "CREATE (n23:l2:l8:l5 {id : 80});",
        "CREATE (n24:l8:l1:l6:l2:l3:l10:l0:l9:l4:l7:l5 {id : 81, k9 : false});",
        "CREATE (n25:l6:l3:l2:l5:l8:l11:l7:l9:l0:l1:l10:l4 {id : 85});",
        "CREATE (n26:l3:l6:l5 {id : 88, k9 : false, k3 : 494758125});",
        "CREATE (n27:l3:l7:l0 {id : 90});",
        "CREATE (n28:l2:l10:l9:l8:l3:l4:l1 {id : 91, k9 : false});",
        "CREATE (n29:l0:l2:l1:l5:l7:l4:l6:l9:l10 {id : 94});",
        "CREATE (n30:l3:l7:l8:l4:l10:l5:l6:l1:l0:l9:l2:l11 {id : 95, k9 : false, k3 : 359169101});",
        "CREATE (n31:l7:l10:l5:l11:l0:l1:l3:l4:l2 {id : 98});",
        "CREATE (n32:l3:l5:l11:l8:l2 {id : 99, k9 : false, k3 : 1016939459});",
        "CREATE (n33:l2:l9:l3:l4:l8 {id : 100});",
        "CREATE (n34:l11:l5:l0:l6:l7:l1 {id : 102, k9 : false, k3 : -1795763093});",
        "CREATE (n35:l5 {id : 104, k9 : false, k3 : -1132658883});",
        "CREATE (n36:l3 {id : 105});",
        "CREATE (n37:l9 {id : 108});",
        "CREATE (n38:l8:l1:l4:l3:l2:l7:l5:l11:l10:l0:l9 {id : 109, k9 : false});",
        "CREATE (n39:l8:l4:l1:l9:l0:l5:l11:l10 {id : 110, k9 : false, k3 : 1});",
        "CREATE (n40 {id : 113});",
        "CREATE (n41:l3:l11:l5:l7:l10:l2:l1:l8:l6 {id : 114, k9 : false});",
        "CREATE (n42:l8:l10:l11:l4:l2:l9:l6:l5:l0:l7 {id : 115, k2 : true, k7 : ['d', 'lSR', 'PBQdTI4', '9']});",
        "CREATE (n43:l11:l7:l6:l0 {id : 116});",
        "CREATE (n44:l9:l11:l6:l5:l1:l7:l8:l10 {id : 119});",
        "CREATE (n45:l2:l1:l0:l5:l9:l11 {id : 120});",
        "CREATE (n46:l5:l8:l3:l0:l2:l1:l6:l11:l9:l4 {id : 121, k9 : false, k3 : -1374122590, k2 : true, k7 : ['UKri', 'b', 'c', 'b']});",
        "CREATE (n47:l7:l0:l1:l11:l8:l2:l10 {id : 122, k9 : false, k3 : 0});",
        "CREATE (n48:l5:l0:l11:l2:l1:l6:l8:l9:l3:l4 {id : 123});",
        "CREATE (n49:l2:l1:l9 {id : 124, k9 : false, k3 : -2146844406});",
        "CREATE (n50:l11:l7:l4:l1:l2:l10:l3:l5:l8:l6:l0 {id : 125, k9 : false, k3 : -1688435024});",
        "CREATE (n51 {id : 127});",
        "MATCH (a {id:123}), (b {id:35}) CREATE (a)-[:rt5]->(b);",
        "MATCH (a {id:68}), (b {id:104}) CREATE (a)-[:rt5]->(b);",
        "MATCH (a {id:62}), (b {id:98}) CREATE (a)-[:rt5]->(b);",
        "MATCH (a {id:109}), (b {id:109}) CREATE (a)-[:rt5]->(b);",
        "MATCH (a {id:104}), (b {id:95}) CREATE (a)-[:rt5]->(b);",
        "MATCH (a {id:90}), (b {id:90}) CREATE (a)-[:rt5]->(b);",
        "MATCH (a {id:119}), (b {id:88}) CREATE (a)-[:rt5]->(b);",
        "MATCH (a {id:35}), (b {id:98}) CREATE (a)-[:rt5]->(b);",
        "MATCH (a {id:37}), (b {id:88}) CREATE (a)-[:rt5]->(b);",
        "MATCH (a {id:88}), (b {id:58}) CREATE (a)-[:rt5]->(b);",
        "MATCH (a {id:35}), (b {id:35}) CREATE (a)-[:rt5]->(b);",
        "MATCH (a {id:113}), (b {id:53}) CREATE (a)-[:rt5]->(b);",
        "MATCH (a {id:55}), (b {id:55}) CREATE (a)-[:rt5]->(b);",
        "MATCH (a {id:113}), (b {id:50}) CREATE (a)-[:rt5]->(b);",
        "MATCH (a {id:33}), (b {id:98}) CREATE (a)-[:rt5]->(b);",
        "MATCH (a {id:116}), (b {id:116}) CREATE (a)-[:rt5]->(b);",
        "MATCH (a {id:68}), (b {id:95}) CREATE (a)-[:rt5]->(b);",
        "MATCH (a {id:68}), (b {id:80}) CREATE (a)-[:rt5]->(b);",
        "MATCH (a {id:32}), (b {id:32}) CREATE (a)-[:rt5]->(b);",
        "MATCH (a {id:37}), (b {id:58}) CREATE (a)-[:rt5]->(b);",
        "MATCH (a {id:109}), (b {id:77}) CREATE (a)-[:rt5]->(b);",
        "MATCH (a {id:77}), (b {id:77}) CREATE (a)-[:rt5]->(b);",
        "MATCH (a {id:33}), (b {id:69}) CREATE (a)-[:rt5]->(b);",
        "MATCH (a {id:74}), (b {id:119}) CREATE (a)-[:rt5]->(b);",
        "MATCH (a {id:109}), (b {id:72}) CREATE (a)-[:rt5]->(b);",
        "MATCH (a {id:46}), (b {id:74}) CREATE (a)-[:rt5]->(b);",
        "MATCH (a {id:46}), (b {id:98}) CREATE (a)-[:rt5]->(b);",
        "MATCH (a {id:50}), (b {id:50}) CREATE (a)-[:rt5]->(b);",
        "MATCH (a {id:110}), (b {id:124}) CREATE (a)-[:rt5]->(b);",
        "MATCH (a {id:46}), (b {id:120}) CREATE (a)-[:rt5]->(b);",
        "MATCH (a {id:94}), (b {id:55}) CREATE (a)-[:rt5]->(b);",
        "MATCH (a {id:114}), (b {id:85}) CREATE (a)-[:rt5]->(b);",
        "MATCH (a {id:90}), (b {id:48}) CREATE (a)-[:rt5]->(b);",
        "MATCH (a {id:113}), (b {id:74}) CREATE (a)-[:rt8]->(b);",
        "MATCH (a {id:102}), (b {id:102}) CREATE (a)-[:rt8]->(b);",
        "MATCH (a {id:100}), (b {id:53}) CREATE (a)-[:rt8]->(b);",
        "MATCH (a {id:74}), (b {id:108}) CREATE (a)-[:rt8]->(b);",
        "MATCH (a {id:90}), (b {id:53}) CREATE (a)-[:rt8]->(b);",
        "MATCH (a {id:58}), (b {id:58}) CREATE (a)-[:rt8]->(b);",
        "MATCH (a {id:124}), (b {id:55}) CREATE (a)-[:rt8]->(b);",
        "MATCH (a {id:74}), (b {id:113}) CREATE (a)-[:rt8]->(b);",
        "MATCH (a {id:125}), (b {id:32}) CREATE (a)-[:rt8]->(b);",
        "MATCH (a {id:113}), (b {id:98}) CREATE (a)-[:rt8]->(b);",
        "MATCH (a {id:35}), (b {id:51}) CREATE (a)-[:rt8]->(b);",
        "MATCH (a {id:115}), (b {id:35}) CREATE (a)-[:rt8]->(b);",
        "MATCH (a {id:59}), (b {id:58}) CREATE (a)-[:rt8]->(b);",
        "MATCH (a {id:72}), (b {id:98}) CREATE (a)-[:rt8]->(b);",
        "MATCH (a {id:63}), (b {id:61}) CREATE (a)-[:rt8]->(b);",
        "MATCH (a {id:91}), (b {id:53}) CREATE (a)-[:rt8]->(b);",
        "MATCH (a {id:89}), (b {id:89}) CREATE (a)-[:rt8]->(b);",
        "MATCH (a {id:61}), (b {id:55}) CREATE (a)-[:rt8]->(b);",
        "MATCH (a {id:102}), (b {id:61}) CREATE (a)-[:rt8]->(b);",
        "MATCH (a {id:85}), (b {id:50}) CREATE (a)-[:rt8]->(b);",
        "MATCH (a {id:80}), (b {id:122}) CREATE (a)-[:rt8]->(b);",
        "MATCH (a {id:72}), (b {id:113}) CREATE (a)-[:rt8]->(b);",
        "MATCH (a {id:64}), (b {id:80}) CREATE (a)-[:rt8]->(b);",
        "MATCH (a {id:62}), (b {id:98}) CREATE (a)-[:rt8]->(b);",
        "MATCH (a {id:113}), (b {id:43}) CREATE (a)-[:rt8]->(b);",
        "MATCH (a {id:58}), (b {id:72}) CREATE (a)-[:rt8]->(b);",
        "MATCH (a {id:110}), (b {id:119}) CREATE (a)-[:rt8]->(b);",
        "MATCH (a {id:72}), (b {id:99}) CREATE (a)-[:rt8]->(b);",
        "MATCH (a {id:68}), (b {id:74}) CREATE (a)-[:rt8]->(b);",
        "MATCH (a {id:33}), (b {id:45}) CREATE (a)-[:rt8]->(b);",
        "MATCH (a {id:50}), (b {id:61}) CREATE (a)-[:rt8]->(b);",
        "MATCH (a {id:127}), (b {id:51}) CREATE (a)-[:rt8]->(b);",
        "MATCH (a {id:116}), (b {id:113}) CREATE (a)-[:rt8]->(b);",
        "MATCH (a {id:81}), (b {id:127}) CREATE (a)-[:rt8]->(b);",
        "MATCH (a {id:55}), (b {id:113}) CREATE (a)-[:rt8]->(b);",
        "MATCH (a {id:105}), (b {id:59}) CREATE (a)-[:rt8]->(b);",
        "MATCH (a {id:102}), (b {id:125}) CREATE (a)-[:rt8]->(b);",
        "MATCH (a {id:121}), (b {id:115}) CREATE (a)-[:rt1]->(b);",
        "MATCH (a {id:121}), (b {id:58}) CREATE (a)-[:rt11]->(b);"
    };

    private static final String MERGE_CLAUSE = """
        MERGE (n2:l1:l6:l7 {
          k0: false, k1: ['AJ1','\\''], k2: false, k4: 'I2', k5: [-2147483648],
          k11: false, k6: 'KvvnrFe', k10: false, k7: ['vuxUEI','yF2','L'],
          k8: true, k9: false, id: 128, klist: ['r']
        })
        ON MATCH SET n1.k2 = NULL
        """;

    private static final String OPTIONAL_CLAUSE = """
        OPTIONAL MATCH (n2), ({k7: ['d','lSR','PBQdTI4','9']})<-[]-(n4 {k2: true})-[r0:rt11|rt9]->(n3:l5 {k7: ['h']})
        WHERE toFloatOrNull(n0.k3) <> -432186678
        ORDER BY n0.id,n1.id,n2.id,n3.id,n4.id,r0.id,alias0
        RETURN {alias0: alias0, n0: n0, n1: n1, p0: p0, n2: n2, n4: n4, n3: n3, r0: r0} AS __layer_row""";

    private static String barrier(final int i) {
      return "FOREACH (elem" + i + " IN [] | CREATE (:BarrierSentinel))\n";
    }

    private static final String LEFT =
        "UNWIND [1,2] AS alias0\nMATCH p0 = (n0 {k9: false})-[:rt8|rt5*0..3]->(n1)\n" + MERGE_CLAUSE + OPTIONAL_CLAUSE;

    private static final String RIGHT =
        "UNWIND [1,2] AS alias0\n" + barrier(0) + "MATCH p0 = (n0 {k9: false})-[:rt8|rt5*0..3]->(n1)\n" + barrier(1) + MERGE_CLAUSE
            + barrier(2) + OPTIONAL_CLAUSE;

    @Override
    protected void beginTest() {
      load();
    }

    private void load() {
      for (final String statement : SETUP)
        database.command("opencypher", statement);
    }

    // Regression: #8733
    @Test
    void emptyForeachDoesNotChangeTheBindings() {
      final List<String> left = rows(LEFT);

      // MERGE writes, so the second shape runs on a rebuilt graph
      database.command("opencypher", "MATCH (n) DETACH DELETE n");
      load();
      final List<String> right = rows(RIGHT);

      assertThat(left).hasSize(288);
      assertThat(right).containsExactlyElementsOf(left);
      assertThat(database.getSchema().existsType("BarrierSentinel")).isFalse();
    }

    // Regression: #8733
    /**
     * The OPTIONAL MATCH reads {@code k2}, which the MERGE before it writes: clause by clause it sees every row's write.
     * The only {@code n4} able to reach an {@code n3} is node 121, and the path match makes it an {@code n1} (zero hops from
     * itself), so by the time the OPTIONAL MATCH runs its {@code k2} is gone and no row binds an {@code n4}.
     */
    @Test
    void optionalMatchSeesEveryWriteOfTheMergeBeforeIt() {
      final List<String> rows = rows(LEFT);
      assertThat(rows).hasSize(288);
      assertThat(rows).allMatch(row -> row.split("\\|", -1)[4].equals("null"));
    }

    private List<String> rows(final String query) {
      final List<String> rows = new ArrayList<>();
      try (final ResultSet rs = database.command("opencypher", query)) {
        while (rs.hasNext()) {
          final Result r = rs.next();
          final Map<String, Object> row = r.getProperty("__layer_row");
          rows.add(describe(row));
        }
      }
      return rows;
    }

    private static String describe(final Map<String, Object> row) {
      return row.get("alias0") + "|" + id(row.get("n0")) + "|" + id(row.get("n1")) + "|" + id(row.get("n2")) + "|" + id(row.get("n4"))
          + "|" + id(row.get("n3")) + "|" + (row.get("r0") == null ? null : ((Edge) row.get("r0")).getTypeName());
    }

    private static Object id(final Object vertex) {
      return vertex == null ? null : ((Vertex) vertex).get("id");
    }
  }

  /**
   * Regression tests for GitHub issue #6922: a clause that reads the graph after a FOREACH saw the
   * writes of a whole 100-row pull batch rather than either the pre- or the post-FOREACH graph, so the
   * value it reported depended on where the batch boundaries happened to fall.
   * <p>
   * {@code CALL meta.stats() YIELD value} after {@code UNWIND range(0, 100) AS i FOREACH (j IN
   * range(0, 9) | CREATE (:L1 ...))} reported {@code nodeCount = 1000} for the first 100 rows and
   * {@code 1010} for the 101st, and adding a row-preserving {@code collect()}/{@code UNWIND} behind it
   * changed the already-yielded numbers. FOREACH is now eager with respect to a following read, so
   * every row sees the same, complete post-FOREACH graph.
   */
  @Nested
  class ForeachEagerRead {
    /** 250 rows spans three of the pipeline's 100-row pull batches, and creates 500 nodes in total. */
    private static final String BATCH_VISIBILITY_QUERY = """
        UNWIND range(1, 250) AS i
        FOREACH (j IN range(0, 1) | CREATE (:L1 {i: i, j: j}))
        CALL meta.stats() YIELD value AS stats
        RETURN stats.nodeCount AS nodeCount""";

    private Database database;

    @BeforeEach
    void setUp() {
      database = new DatabaseFactory("./target/databases/testopencypher-foreach-eager-read-6922").create();
    }

    @AfterEach
    void tearDown() {
      if (database != null) {
        database.drop();
        database = null;
      }
    }

    // Regression: #6922
    @Test
    void metaStatsAfterForeachIsUnaffectedByDownstreamCollectUnwind() {
      final List<Object> control = queryColumn("""
          UNWIND range(0, 100) AS i
          FOREACH (j IN range(0, 9) | CREATE (:L1 {k5: j}))
          CALL meta.stats() YIELD value AS stats
          RETURN stats.nodeCount AS nodeCount""", "nodeCount");

      assertThat(control).as("one row per UNWIND value").hasSize(101);
      assertThat(totalNodes()).isEqualTo(1010L);
      assertThat(control)
          .as("every row must observe the whole FOREACH, not a 100-row pull batch of it")
          .containsOnly(1010L);

      // Fresh database: the materialized variant must produce exactly the same values.
      database.drop();
      database = new DatabaseFactory("./target/databases/testopencypher-foreach-eager-read-6922").create();

      final List<Object> materialized = queryColumn("""
          UNWIND range(0, 100) AS i
          FOREACH (j IN range(0, 9) | CREATE (:L1 {k5: j}))
          CALL meta.stats() YIELD value AS stats
          WITH stats.nodeCount AS nodeCount
          WITH collect(nodeCount) AS values
          UNWIND values AS nodeCount
          RETURN nodeCount""", "nodeCount");

      assertThat(totalNodes()).isEqualTo(1010L);
      assertThat(materialized)
          .as("a row-preserving collect()/UNWIND must not change an already-yielded value")
          .isEqualTo(control);
    }

    // Regression: #6922
    @Test
    void metaStatsAfterForeachDoesNotDependOnThePullBatchSize() {
      // Before the fix this returned 200 for the first 100 rows, 400 for the next 100 and 500 for the
      // last 50 - three values chosen by the pull batch size rather than by the graph.
      final List<Object> counts = queryColumn(BATCH_VISIBILITY_QUERY, "nodeCount");

      assertThat(counts).hasSize(250);
      assertThat(totalNodes()).isEqualTo(500L);
      assertThat(counts).containsOnly(500L);
    }

    // Regression: #6922
    @Test
    void matchAfterForeachSeesEveryCreatedNode() {
      // Same read/write conflict reached through MATCH instead of CALL: the MATCH used to re-scan the
      // graph once per pull batch and count only the nodes created so far.
      final List<Object> counts = queryColumn("""
          UNWIND range(1, 250) AS i
          FOREACH (j IN range(0, 1) | CREATE (:L1 {i: i, j: j}))
          WITH i
          MATCH (n:L1)
          WITH i, count(n) AS visible
          RETURN visible""", "visible");

      assertThat(counts).hasSize(250);
      assertThat(counts).containsOnly(500L);
    }

    // Regression: #6922
    @Test
    void countSubqueryExpressionInReturnSeesEveryCreatedNode() {
      // The read is an expression inside a RETURN item, not a clause of its own: a scan that classifies
      // a later clause by its type alone waves the RETURN through and leaves the FOREACH streaming.
      final List<Object> counts = queryColumn("""
          UNWIND range(1, 250) AS i
          FOREACH (j IN range(0, 1) | CREATE (:L1 {i: i, j: j}))
          RETURN count { MATCH (n:L1) } AS visible""", "visible");

      assertThat(counts).hasSize(250);
      assertThat(counts).containsOnly(500L);
    }

    // Regression: #6922
    @Test
    void collectSubqueryExpressionNestedInAFunctionCallSeesEveryCreatedNode() {
      // Same read, one level deeper: the COLLECT subquery is an argument of size(), so finding it needs
      // the walk to descend through the function call.
      final List<Object> counts = queryColumn("""
          UNWIND range(1, 250) AS i
          FOREACH (j IN range(0, 1) | CREATE (:L1 {i: i, j: j}))
          RETURN size(collect { MATCH (n:L1) RETURN n.i }) AS visible""", "visible");

      assertThat(counts).hasSize(250);
      assertThat(counts).containsOnly(500L);
    }

    // Regression: #6922
    @Test
    void existsSubqueryExpressionInWithWhereSeesEveryCreatedNode() {
      // The read is in a WITH's WHERE, reached through the boolean coercion the predicate is wrapped in.
      // It asks for the node the FOREACH only creates on the last row, so a streaming pipeline filtered
      // out every row produced before that write landed and returned 50 of the 250.
      final List<Object> rows = queryColumn("""
          UNWIND range(1, 250) AS i
          FOREACH (j IN [0] | CREATE (:L1 {i: i}))
          WITH i WHERE exists { MATCH (n:L1 {i: 250}) }
          RETURN i AS value""", "value");

      assertThat(rows).hasSize(250);
      assertThat(rows.getFirst()).isEqualTo(1L);
      assertThat(rows.getLast()).isEqualTo(250L);
    }

    // Regression: #6922
    @Test
    void graphReadNestedInsideAContainerExpressionArmsEagerness() {
      // The subquery is buried in a CASE branch and in a list literal. Both are containers whose walk
      // has to descend into them; stopping at the top of the RETURN item finds nothing.
      final List<Object> fromCase = queryColumn("""
          UNWIND range(1, 250) AS i
          FOREACH (j IN range(0, 1) | CREATE (:L1 {i: i, j: j}))
          RETURN CASE WHEN true THEN count { MATCH (n:L1) } ELSE 0 END AS visible""", "visible");

      assertThat(fromCase).hasSize(250);
      assertThat(fromCase).containsOnly(500L);

      database.drop();
      database = new DatabaseFactory("./target/databases/testopencypher-foreach-eager-read-6922").create();

      final List<Object> fromList = queryColumn("""
          UNWIND range(1, 250) AS i
          FOREACH (j IN range(0, 1) | CREATE (:L1 {i: i, j: j}))
          RETURN [count { MATCH (n:L1) }] AS visible""", "visible");

      assertThat(fromList).hasSize(250);
      assertThat(fromList).containsOnly(List.of(500L));
    }

    // Regression: #6922
    @Test
    void graphReadInALaterForeachListExpressionArmsEagerness() {
      // A FOREACH's driving list is an expression like any other and is evaluated per row against the
      // live graph. Here it filters on a node the first FOREACH only creates on its last row, so a
      // streaming pipeline produced an empty list - and no :Marker - for every row before that write.
      final List<Object> rows = queryColumn("""
          UNWIND range(1, 250) AS i
          FOREACH (j IN [1] | CREATE (:L1 {i: i}))
          FOREACH (n IN [x IN range(1, 1) WHERE exists { MATCH (m:L1 {i: 250}) } | x] | CREATE (:Marker {i: i}))
          RETURN i AS value""", "value");

      assertThat(rows).hasSize(250);
      assertThat(countOf("Marker")).as("every row's FOREACH body ran").isEqualTo(250L);
    }

    // Regression: #6922
    @Test
    void foreachWithoutAFollowingReadStillPassesEveryRowThrough() {
      // The eager mode must not be armed when nothing downstream reads the graph: the rows still flow
      // through unchanged and every write lands.
      final List<Object> rows = queryColumn("""
          UNWIND range(1, 250) AS i
          FOREACH (j IN range(0, 1) | CREATE (:L1 {i: i, j: j}))
          RETURN i AS value""", "value");

      assertThat(rows).hasSize(250);
      assertThat(rows).containsOnlyOnceElementsOf(rows);
      assertThat(rows.getFirst()).isEqualTo(1L);
      assertThat(rows.getLast()).isEqualTo(250L);
      assertThat(totalNodes()).isEqualTo(500L);
    }

    // Regression: #6922
    @Test
    void mergeAfterForeachMatchesANodeTheForeachCreatedForALaterRow() {
      // MERGE is a read as well as a write, and it is the only triggering clause here - adding a MATCH
      // or CALL to observe the graph would arm the eager mode by itself and prove nothing about MERGE.
      // The FOREACH gives every row its own (:L1 {i}); MERGE then asks for the very last one, which
      // only a fully applied FOREACH can already hold. Streaming batches emit the first row while
      // i = 250 is still 150 rows away, so MERGE creates a 251st node instead of matching.
      final List<Object> rows = queryColumn("""
          UNWIND range(1, 250) AS i
          FOREACH (j IN [0] | CREATE (:L1 {i: i}))
          MERGE (last:L1 {i: 250})
          RETURN i AS value""", "value");

      assertThat(rows).hasSize(250);
      assertThat(countOf("L1")).as("MERGE matched the existing node instead of creating a 251st").isEqualTo(250L);
    }

    // Regression: #6922
    @Test
    void mergeInsideALaterForeachAlsoArmsEagerness() {
      // Same failure as mergeAfterForeachMatchesANodeTheForeachCreatedForALaterRow, only the MERGE is
      // tucked inside a second FOREACH. A scan that looks at the later clause's own type alone sees a
      // FOREACH, calls it a write, and leaves the first FOREACH streaming - so the nested MERGE created
      // a 251st node.
      final List<Object> rows = queryColumn("""
          UNWIND range(1, 250) AS i
          FOREACH (j IN [1] | CREATE (:L1 {i: i}))
          FOREACH (j IN [1] | MERGE (last:L1 {i: 250}))
          RETURN i AS value""", "value");

      assertThat(rows).hasSize(250);
      assertThat(countOf("L1")).as("the nested MERGE matched instead of creating a 251st node").isEqualTo(250L);
    }

    // Regression: #6922
    @Test
    void callSubqueryAfterForeachSeesEveryCreatedNode() {
      // A CALL {} subquery is opaque to the clause scan but can hold a MATCH, so it counts as a read.
      final List<Object> counts = queryColumn("""
          UNWIND range(1, 250) AS i
          FOREACH (j IN range(0, 1) | CREATE (:L1 {i: i, j: j}))
          CALL { MATCH (n:L1) RETURN count(n) AS visible }
          RETURN visible""", "visible");

      assertThat(counts).hasSize(250);
      assertThat(counts).containsOnly(500L);
    }

    // Regression: #6922
    @Test
    void subqueryUnderATopLevelNotIsStillARead() {
      // The general expression parser lowers a top-level NOT/AND/OR/XOR to TernaryLogicalExpression,
      // which ExpressionRewriter's dispatch does not know: the walk used to stop at the operator and
      // never reach the subquery under it, leaving the FOREACH streaming.
      final List<Object> values = queryColumn("""
          UNWIND range(1, 250) AS i
          FOREACH (j IN range(0, 1) | CREATE (:L1 {i: i, j: j}))
          RETURN NOT exists { MATCH (n:L1 {i: 250}) } AS missing""", "missing");

      assertThat(values).hasSize(250);
      assertThat(values).as("the last row's node exists for every row, or none of them").containsOnly(false);
    }

    // Regression: #6922
    @Test
    void subqueryUnderATopLevelAndIsStillARead() {
      final List<Object> values = queryColumn("""
          UNWIND range(1, 250) AS i
          FOREACH (j IN range(0, 1) | CREATE (:L1 {i: i, j: j}))
          RETURN true AND exists { MATCH (n:L1 {i: 250}) } AS present""", "present");

      assertThat(values).hasSize(250);
      assertThat(values).containsOnly(true);
    }

    // Regression: #6922
    @Test
    void subqueryUnderAChainedPropertyAccessIsStillARead() {
      // (CASE ... END).v parses to ChainedPropertyAccessExpression, which has no arm
      // in the rewriter's dispatch. It is the fail-closed
      // default, not a type-specific arm, that has to catch this one.
      final List<Object> counts = queryColumn("""
          UNWIND range(1, 250) AS i
          FOREACH (j IN range(0, 1) | CREATE (:L1 {i: i, j: j}))
          RETURN (CASE WHEN true THEN {v: count { MATCH (n:L1) }} ELSE {v: 0} END).v AS visible""", "visible");

      assertThat(counts).hasSize(250);
      assertThat(counts).containsOnly(500L);
    }

    // Regression: #6922
    @Test
    void aLaterForeachCreatingFromASubqueryValueIsARead() {
      // CREATE inside a FOREACH acts on variables the row carries, but its property VALUES are general
      // expressions and may read: the second FOREACH's count{} must see the first FOREACH completed.
      final List<Object> rows = queryColumn("""
          UNWIND range(1, 250) AS i
          FOREACH (j IN [1] | CREATE (:L1 {i: i}))
          FOREACH (j IN [1] | CREATE (:Snapshot {n: count { MATCH (m:L1) }}))
          RETURN i AS value""", "value");

      assertThat(rows).hasSize(250);
      assertThat(countOf("L1")).isEqualTo(250L);
      assertThat(distinctSnapshotCounts())
          .as("every snapshot must see all 250 nodes, not a 100-row batch boundary")
          .containsExactly(250L);
    }

    // Regression: #6922
    @Test
    void aLaterForeachSettingFromASubqueryValueIsARead() {
      final List<Object> rows = queryColumn("""
          UNWIND range(1, 250) AS i
          FOREACH (j IN [1] | CREATE (:L1 {i: i}))
          FOREACH (n IN [1] | CREATE (:Snapshot {n: 0}))
          RETURN i AS value""", "value");
      assertThat(rows).hasSize(250);

      // The first FOREACH adds to the very label the second one counts, so a SET evaluated mid-drain
      // reports a batch boundary (350, 450, ...) instead of the completed 500.
      final List<Object> updated = queryColumn("""
          MATCH (s:Snapshot)
          FOREACH (x IN [1] | CREATE (:L1 {i: 0}))
          FOREACH (x IN [1] | SET s.n = count { MATCH (m:L1) })
          RETURN s.n AS value""", "value");
      assertThat(updated).as("one row per Snapshot").hasSize(250);
      assertThat(countOf("L1")).isEqualTo(500L);
      assertThat(distinctSnapshotCounts())
          .as("a SET right-hand side that reads must see the preceding FOREACH completed")
          .containsExactly(500L);
    }

    private List<Object> distinctSnapshotCounts() {
      final ResultSet resultSet = database.query("opencypher", "MATCH (s:Snapshot) RETURN collect(DISTINCT s.n) AS counts");
      return new ArrayList<>((List<Object>) resultSet.next().getProperty("counts"));
    }

    // Regression: #6922
    @Test
    void eagerReadIsTradedBackForStreamingPerDatabase() {
      // arcadedb.opencypher.foreachEagerRead is the escape hatch for a bulk query whose input does not
      // fit in memory. It is SCOPE.DATABASE, so it is read off this database's ContextConfiguration:
      // turning it off here must not reach a second database that never set it.
      database.getConfiguration().setValue(GlobalConfiguration.OPENCYPHER_FOREACH_EAGER_READ, false);

      final List<Object> streamed = queryColumn(BATCH_VISIBILITY_QUERY, "nodeCount");
      assertThat(streamed).hasSize(250);
      assertThat(totalNodes()).as("every write still lands").isEqualTo(500L);
      assertThat(new LinkedHashSet<>(streamed))
          .as("streaming visibility restored: the rows disagree again")
          .hasSizeGreaterThan(1);

      final Database other = new DatabaseFactory("./target/databases/testopencypher-foreach-eager-read-6922-other").create();
      try {
        final List<Object> eager = new ArrayList<>();
        other.transaction(() -> {
          final ResultSet resultSet = other.command("opencypher", BATCH_VISIBILITY_QUERY);
          while (resultSet.hasNext())
            eager.add(resultSet.next().getProperty("nodeCount"));
        });
        assertThat(eager).as("a database that never set the flag keeps the eager default").containsOnly(500L);
      } finally {
        other.drop();
      }
    }

    // Regression: #6922
    @Test
    void aDynamicLabelExpressionInALaterSetArmsEagerness() {
      // A Cypher 25 dynamic label (issue #7059) is a right-hand side evaluated per row against the live
      // graph, exactly like the RETURN and WITH expressions above. graphReadFollows() classified a later
      // clause by its type alone and let SET fall through its default branch, so the FOREACH kept
      // streaming and each row's label was chosen by the pull batch it was produced in.
      database.transaction(() -> database.command("opencypher", "UNWIND range(1, 250) AS i CREATE (:Marker {i: i})").close());

      // MATCH precedes the FOREACH, so it is not what arms eagerness here.
      final List<Object> rows = queryColumn("""
          MATCH (m:Marker)
          FOREACH (j IN range(0, 1) | CREATE (:L1 {j: j}))
          SET m:$('N' + toString(count { MATCH (n:L1) }))
          RETURN m.i AS value""", "value");

      assertThat(rows).hasSize(250);
      assertThat(countOf("L1")).isEqualTo(500L);
      assertThat(dynamicLabelsApplied())
          .as("every row must name the label from the complete post-FOREACH graph")
          .containsExactly("N500");
    }

    /** The {@code N<count>} labels the dynamic-label SET above actually attached, deduplicated. */
    private List<String> dynamicLabelsApplied() {
      final List<String> applied = new ArrayList<>();
      final ResultSet resultSet = database.query("opencypher", "MATCH (m:Marker) RETURN labels(m) AS l");
      while (resultSet.hasNext())
        for (final String label : resultSet.next().<List<String>>getProperty("l"))
          if (label.startsWith("N") && !applied.contains(label))
            applied.add(label);
      return applied;
    }

    private List<Object> queryColumn(final String cypher, final String column) {
      final List<Object> values = new ArrayList<>();
      database.transaction(() -> {
        final ResultSet resultSet = database.command("opencypher", cypher);
        while (resultSet.hasNext())
          values.add(resultSet.next().getProperty(column));
      });
      return values;
    }

    private long totalNodes() {
      final ResultSet resultSet = database.query("opencypher", "MATCH (n) RETURN count(n) AS nodes");
      return ((Number) resultSet.next().getProperty("nodes")).longValue();
    }

    private long countOf(final String label) {
      final ResultSet resultSet = database.query("opencypher", "MATCH (n:" + label + ") RETURN count(n) AS nodes");
      return ((Number) resultSet.next().getProperty("nodes")).longValue();
    }
  }
  /**
   * Regression test for https://github.com/ArcadeData/arcadedb/issues/16032
   * <p>
   * The loop variable is a variable of the loop: an outer one of the same name keeps its value after it, as in Neo4j.
   */
  @Nested
  class Issue16032LoopVariableShadowsAnOuterOne {
    private Database database;

    @BeforeEach
    void setUp() {
      final DatabaseFactory factory = new DatabaseFactory("./target/databases/testopencypher-16032");
      if (factory.exists())
        factory.open().drop();
      database = factory.create();
      database.transaction(() -> database.command("opencypher", "CREATE (:A {id: 1})-[:LINK]->(:B {id: 2})").close());
    }

    @AfterEach
    void tearDown() {
      if (database != null) {
        database.drop();
        database = null;
      }
    }

    @Test
    void theOuterNodeIsBoundAgainAfterTheLoop() {
      assertThat(run("""
          MATCH (n:A)-[:LINK]->(b:B)
          FOREACH (n IN [b] | SET n:TmpReview)
          FOREACH (n IN [b] | REMOVE n:TmpReview)
          RETURN n.id AS src, b.id AS dst""")).containsExactly(Map.of("src", 1L, "dst", 2L));
    }

    @Test
    void aLaterWriteReachesTheOuterNode() {
      run("""
          MATCH (n:A)-[:LINK]->(b:B)
          FOREACH (n IN [b] | SET n.seen = true)
          SET n.mark = 'outer'""");
      assertThat(run("MATCH (n) RETURN n.id AS id, coalesce(n.mark, '-') AS mark, coalesce(n.seen, false) AS seen ORDER BY id"))
          .containsExactly(Map.of("id", 1L, "mark", "outer", "seen", false), Map.of("id", 2L, "mark", "-", "seen", true));
    }

    @Test
    void whatTheBodyWroteToTheOuterNodeIsRead() {
      for (final boolean eager : new boolean[] { true, false }) {
        database.getConfiguration().setValue(GlobalConfiguration.OPENCYPHER_FOREACH_EAGER_READ, eager);
        // through the loop variable, through another alias, through a nested loop that hides it again, and with a label
        assertThat(run("MATCH (n:A) SET n.v = 0 WITH n FOREACH (n IN [n] | SET n.v = 1) RETURN n.v AS v")).containsExactly(Map.of("v", 1L));
        assertThat(run("MATCH (n:A), (b:B) WITH n, n AS m, b FOREACH (n IN [b] | SET m.v = 2) RETURN n.id AS id, n.v AS v, m.v AS w"))
            .containsExactly(Map.of("id", 1L, "v", 2L, "w", 2L));
        assertThat(run("MATCH (n:A), (b:B) FOREACH (n IN [b, n] | FOREACH (n IN [n] | SET n.v = n.id + 2)) RETURN n.id AS id, n.v AS v, b.v AS w"))
            .containsExactly(Map.of("id", 1L, "v", 3L, "w", 4L));
        assertThat(run("MATCH (n:A)-[r:LINK]->(b:B) FOREACH (n IN [b] | FOREACH (k IN [startNode(r)] | SET k.v = 5)) RETURN n.id AS id, n.v AS v"))
            .containsExactly(Map.of("id", 1L, "v", 5L));
        assertThat(run("MATCH (n:A), (b:B) FOREACH (n IN [n, b] | SET n:Seen) RETURN n.id AS id, n:Seen AS seen, b:Seen AS other"))
            .containsExactly(Map.of("id", 1L, "seen", true, "other", true));
        run("MATCH (n:Seen) REMOVE n:Seen");
      }
    }

    /** A quoted name can start with a space, so the name the outer variable travels under cannot be built with one. */
    @Test
    void aQuotedNameOfTheBodyIsNotTakenForTheOuterVariable() {
      assertThat(run("MATCH (n:A) FOREACH (n IN [1] | CREATE (` n`:C {id: 3})) RETURN n.id AS id")).containsExactly(Map.of("id", 1L));
    }

    @Test
    void anOuterListIsKeptAsWell() {
      assertThat(run("WITH [[1, 2], [3]] AS n FOREACH (n IN n | CREATE (:C {size: size(n)})) RETURN n AS n")).containsExactly(
          Map.of("n", List.of(List.of(1L, 2L), List.of(3L))));
    }

    @Test
    void aDeleteThroughTheLoopVariableLeavesTheOuterNode() {
      assertThat(run("MATCH (n:A)-[:LINK]->(b:B) FOREACH (n IN [b] | DETACH DELETE n) RETURN n.id AS id")).containsExactly(Map.of("id", 1L));
      assertThat(run("MATCH (n) RETURN n.id AS id")).containsExactly(Map.of("id", 1L));
    }

    private List<Map<String, Object>> run(final String cypher) {
      final List<Map<String, Object>> rows = new ArrayList<>();
      database.transaction(() -> {
        try (final ResultSet resultSet = database.command("opencypher", cypher)) {
          while (resultSet.hasNext())
            rows.add(normalized(resultSet.next().toMap()));
        }
      });
      return rows;
    }

    /** The numbers as long: a stored integer and a computed one differ in class only. */
    private Map<String, Object> normalized(final Map<String, Object> row) {
      row.replaceAll((name, value) -> value instanceof Integer number ? (Object) number.longValue() : value);
      return row;
    }
  }
}
