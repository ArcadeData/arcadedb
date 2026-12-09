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
import com.arcadedb.database.Document;
import com.arcadedb.exception.CommandExecutionException;
import com.arcadedb.exception.CommandParsingException;
import com.arcadedb.exception.CommandSemanticException;
import com.arcadedb.function.java.JavaClassFunctionLibraryDefinition;
import com.arcadedb.query.sql.executor.QueryHeapBudget;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.Type;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;
import java.util.stream.LongStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * ORDER BY over projected expressions, grouping keys, DISTINCT and binary values; the order of maps, sort keys evaluated once per
 * row, sort keys read from the projected column, and the sort step in EXPLAIN / PROFILE.
 * <p>
 * Each nested class holds the regression tests of the GitHub issue its name or its Javadoc carries.
 */
class CypherOrderByTest {
  /**
   * Regression test for issue #5283: {@code ORDER BY} must be able to resolve an expression that is
   * itself one of the projected expressions of a {@code RETURN DISTINCT} / {@code WITH DISTINCT},
   * even when that projection carries an alias.
   * <p>
   * The reported query
   * <pre>
   *   MATCH (n:BugA) RETURN DISTINCT n.active AS active ORDER BY n.active
   * </pre>
   * failed with {@code UndefinedVariable: Variable 'n' not defined}, while the equivalent
   * {@code ORDER BY active} worked.
   * <p>
   * A DISTINCT projection narrows the scope available to ORDER BY down to the projected columns, which
   * is why {@code ORDER BY <non-projected expression>} must keep failing (a dedup group has no single
   * well-defined value for it). But an ORDER BY expression that is <em>structurally identical</em> to a
   * projected expression is constant within every dedup group by construction, so it is well defined.
   * Neo4j, Memgraph and FalkorDB all accept it. Neo4j implements this by rewriting such an ORDER BY
   * expression to the projection's alias before the scope check; this test pins that same behaviour.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class Issue5283DistinctOrderByProjectedExpression {
    private Database database;

    @BeforeEach
    void setUp() {
      final DatabaseFactory factory = new DatabaseFactory("./target/databases/issue5283");
      if (factory.exists())
        factory.open().drop();
      database = factory.create();

      database.transaction(() -> {
        database.command("cypher", "CREATE (:BugA {active: true, age: 30, name: 'c'})");
        database.command("cypher", "CREATE (:BugA {active: false, age: 20, name: 'b'})");
        database.command("cypher", "CREATE (:BugA {active: true, age: 10, name: 'a'})");
      });
    }

    @AfterEach
    void tearDown() {
      if (database != null && database.isOpen())
        database.drop();
    }

    private List<Object> column(final String cypher, final String columnName) {
      final List<Object> values = new ArrayList<>();
      try (final ResultSet rs = database.query("cypher", cypher)) {
        while (rs.hasNext()) {
          final Result row = rs.next();
          values.add(row.getProperty(columnName));
        }
      }
      return values;
    }

    /**
     * The exact query from the issue report. Must return the two distinct values ascending.
     */
    @Test
    void orderByAliasedProjectedExpression() {
      assertThat(column("MATCH (n:BugA) RETURN DISTINCT n.active AS active ORDER BY n.active", "active")) //
          .containsExactly(false, true);
    }

    /**
     * Control from the issue report: ordering by the alias already worked and must keep working.
     */
    @Test
    void orderByAliasStillWorks() {
      assertThat(column("MATCH (n:BugA) RETURN DISTINCT n.active AS active ORDER BY active", "active")) //
          .containsExactly(false, true);
    }

    /**
     * The rewrite must honour the sort direction of the ORDER BY item, not the projection order.
     */
    @Test
    void orderByAliasedProjectedExpressionDescending() {
      assertThat(column("MATCH (n:BugA) RETURN DISTINCT n.active AS active ORDER BY n.active DESC", "active")) //
          .containsExactly(true, false);
    }

    /**
     * Un-aliased projections resolve through the same path: the output column is the expression text.
     */
    @Test
    void orderByProjectedExpressionWithoutAlias() {
      assertThat(column("MATCH (n:BugA) RETURN DISTINCT n.age ORDER BY n.age", "n.age")) //
          .containsExactly(10, 20, 30);
    }

    /**
     * Composite expressions must match structurally, so that whitespace differences between the
     * projection text and the ORDER BY text cannot cause a spurious UndefinedVariable.
     */
    @Test
    void orderByProjectedCompositeExpression() {
      // Cypher integer arithmetic widens to 64-bit, hence Long rather than Integer
      assertThat(column("MATCH (n:BugA) RETURN DISTINCT n.age + 1 AS bumped ORDER BY n.age+1", "bumped")) //
          .containsExactly(11L, 21L, 31L);
    }

    /**
     * Same rule applies to WITH DISTINCT, whose ORDER BY is subject to the same narrowed scope.
     */
    @Test
    void withDistinctOrderByProjectedExpression() {
      assertThat(column("MATCH (n:BugA) WITH DISTINCT n.age AS age ORDER BY n.age RETURN age", "age")) //
          .containsExactly(10, 20, 30);
    }

    /**
     * Neo4j-compatible negative case: {@code n.name} is not projected, so after DISTINCT collapses
     * {active:true} down to one row there is no well-defined {@code n.name} to sort on. This must stay
     * an error - relaxing the scope check must not become "let any pre-DISTINCT variable through".
     */
    @Test
    void orderByNonProjectedExpressionStillRejected() {
      assertThatThrownBy(() -> database.query("cypher", "MATCH (n:BugA) RETURN DISTINCT n.active AS active ORDER BY n.name").close())
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("not defined");
    }

    /**
     * A projected expression only licenses that exact expression: sorting by a different property of
     * the same variable stays rejected.
     */
    @Test
    void orderByDifferentPropertyOfProjectedVariableStillRejected() {
      assertThatThrownBy(() -> database.query("cypher", "MATCH (n:BugA) RETURN DISTINCT n.age AS age ORDER BY n.active").close())
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("not defined");
    }
  }

  /**
   * Regression test for issue #5286: ordering by a grouping-key expression that is projected under an
   * alias must sort, instead of being silently ignored.
   * <p>
   * <pre>
   *   MATCH (n:P) RETURN n.age AS a, count(*) AS c ORDER BY n.age
   * </pre>
   * returned rows in storage order and raised no error. The semantic validator admits {@code n} into
   * the ORDER BY scope for an aggregating projection, but the aggregation step does not carry {@code n}
   * onto the output rows, so the sort key evaluated to null on every row, all rows compared equal and
   * the sort became a no-op. The aliased + aggregating combination was the only affected one: the
   * un-aliased form matched the output column by name and sorted correctly.
   * <p>
   * The grouping key has exactly one value per group, so this is well defined and Neo4j sorts it. The
   * ORDER BY expression is now resolved to the projected output column, as for DISTINCT (#5283).
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class Issue5286AggregationOrderByGroupingKey {
    private Database database;

    @BeforeEach
    void setUp() {
      final DatabaseFactory factory = new DatabaseFactory("./target/databases/issue5286");
      if (factory.exists())
        factory.open().drop();
      database = factory.create();

      // inserted out of age order, so an unsorted result is distinguishable from a sorted one
      database.transaction(() -> {
        database.command("cypher", "CREATE (:P {active: true, age: 30, name: 'c'})");
        database.command("cypher", "CREATE (:P {active: false, age: 20, name: 'b'})");
        database.command("cypher", "CREATE (:P {active: true, age: 10, name: 'a'})");
      });
    }

    @AfterEach
    void tearDown() {
      if (database != null && database.isOpen())
        database.drop();
    }

    private List<Object> column(final String cypher, final String columnName) {
      final List<Object> values = new ArrayList<>();
      try (final ResultSet rs = database.query("cypher", cypher)) {
        while (rs.hasNext()) {
          final Result row = rs.next();
          values.add(row.getProperty(columnName));
        }
      }
      return values;
    }

    /**
     * The reported query: the grouping key is aliased, and ORDER BY names the original expression.
     */
    @Test
    void orderByAliasedGroupingKey() {
      assertThat(column("MATCH (n:P) RETURN n.age AS a, count(*) AS c ORDER BY n.age", "a")) //
          .containsExactly(10, 20, 30);
    }

    @Test
    void orderByAliasedGroupingKeyDescending() {
      assertThat(column("MATCH (n:P) RETURN n.age AS a, count(*) AS c ORDER BY n.age DESC", "a")) //
          .containsExactly(30, 20, 10);
    }

    /**
     * Ordering by the alias always worked and must keep working.
     */
    @Test
    void orderByAliasStillWorks() {
      assertThat(column("MATCH (n:P) RETURN n.age AS a, count(*) AS c ORDER BY a", "a")) //
          .containsExactly(10, 20, 30);
    }

    /**
     * The un-aliased form resolves by column name and must keep working.
     */
    @Test
    void orderByUnaliasedGroupingKeyStillWorks() {
      assertThat(column("MATCH (n:P) RETURN n.age, count(*) AS c ORDER BY n.age", "n.age")) //
          .containsExactly(10, 20, 30);
    }

    /**
     * A composite grouping key must match regardless of whitespace.
     */
    @Test
    void orderByAliasedCompositeGroupingKey() {
      assertThat(column("MATCH (n:P) RETURN n.age + 1 AS x, count(*) AS c ORDER BY n.age+1", "x")) //
          .containsExactly(11L, 21L, 31L);
    }

    /**
     * Ordering by a projected aggregate expression is well defined per group and must sort too.
     */
    @Test
    void orderByProjectedAggregate() {
      // count() is 64-bit, hence Long
      assertThat(column("MATCH (n:P) RETURN n.active AS a, count(*) AS c ORDER BY count(*)", "c")) //
          .containsExactly(1L, 2L);
      assertThat(column("MATCH (n:P) RETURN n.active AS a, count(*) AS c ORDER BY count(*) DESC", "c")) //
          .containsExactly(2L, 1L);
    }

    /**
     * The same rule applies to an aggregating WITH.
     */
    @Test
    void withAggregationOrderByAliasedGroupingKey() {
      assertThat(column("MATCH (n:P) WITH n.age AS a, count(*) AS c ORDER BY n.age RETURN a, c", "a")) //
          .containsExactly(10, 20, 30);
    }

    /**
     * Grouping by one key and ordering by another projected key must sort on the requested one.
     */
    @Test
    void orderByAliasedGroupingKeyAmongSeveral() {
      assertThat(column("MATCH (n:P) RETURN n.name AS nm, n.age AS a, count(*) AS c ORDER BY n.age", "nm")) //
          .containsExactly("a", "b", "c");
    }

    /**
     * An ORDER BY built out of a grouping key is well defined too: the grouping key is constant per
     * group, so the enclosing expression is. Neo4j sorts this; it is resolved by substituting the
     * projected part, i.e. sorting on {@code a + 1}.
     */
    @Test
    void orderByExpressionContainingGroupingKey() {
      assertThat(column("MATCH (n:P) RETURN n.age AS a, count(*) AS c ORDER BY n.age + 1", "a")) //
          .containsExactly(10, 20, 30);
      assertThat(column("MATCH (n:P) RETURN n.age AS a, count(*) AS c ORDER BY n.age + 1 DESC", "a")) //
          .containsExactly(30, 20, 10);
    }

    /**
     * The substitution reaches inside function-call arguments.
     */
    @Test
    void orderByFunctionOfGroupingKey() {
      assertThat(column("MATCH (n:P) RETURN n.name AS nm, count(*) AS c ORDER BY toUpper(n.name) DESC", "nm")) //
          .containsExactly("c", "b", "a");
    }

    /**
     * When the node itself is the grouping key, a property of it is well defined per group and must
     * sort: the read follows the variable to the column it was projected as.
     */
    @Test
    void orderByPropertyOfProjectedNode() {
      assertThat(column("MATCH (n:P) RETURN n AS node, count(*) AS c ORDER BY n.age", "c")) //
          .containsExactly(1L, 1L, 1L);
      final List<Object> ages = new ArrayList<>();
      try (final ResultSet rs = database.query("cypher", "MATCH (n:P) RETURN n AS node, count(*) AS c ORDER BY n.age")) {
        while (rs.hasNext())
          ages.add(((Document) rs.next().getProperty("node")).get("age"));
      }
      assertThat(ages).containsExactly(10, 20, 30);
    }

    /**
     * A reference the projection dropped has no value to sort on. Reporting it is what Neo4j does, and
     * it is the point of the fix: the query used to return unsorted rows and say nothing.
     */
    @Test
    void orderByNonGroupingKeyRejected() {
      assertThatThrownBy(() -> database.query("cypher", "MATCH (n:P) RETURN n.age AS a, count(*) AS c ORDER BY n.name").close())
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("not defined");
    }

    /**
     * An ORDER BY item that mixes an aggregation with a complex non-aggregated part is ambiguous by
     * specification, even when that part is projected (openCypher ReturnOrderBy6 [5]). Resolving the
     * part to its output column would make the query compile, so the substitution must leave items
     * containing an aggregation alone. Covered by the TCK; pinned here because it is the one shape the
     * rewrite must deliberately not touch.
     */
    @Test
    void orderByComplexExpressionWithAggregationStaysAmbiguous() {
      assertThatThrownBy(() -> database
          .query("cypher", "MATCH (n:P) RETURN n.age + 1, count(*) AS c ORDER BY n.age + 1 + count(*)").close())
          .isInstanceOf(CommandParsingException.class)
          .hasMessageContaining("AmbiguousAggregationExpression");
    }

    /**
     * By contrast a simple projected property read inside an aggregation-containing ORDER BY item is
     * legal and must keep compiling (openCypher ReturnOrderBy6 [3]).
     */
    @Test
    void orderBySimplePropertyWithAggregationStillCompiles() {
      assertThat(column("MATCH (n:P) RETURN n.age AS a, count(*) AS c ORDER BY n.age + count(*)", "a")) //
          .containsExactlyInAnyOrder(10, 20, 30);
    }
  }

  /**
   * Regression test for issue #5287: {@code WITH DISTINCT} must narrow the scope available to its
   * {@code ORDER BY} to the projected columns, exactly as {@code RETURN DISTINCT} already does.
   * <p>
   * {@code WITH DISTINCT n.active AS active ORDER BY n.name} used to be accepted. DISTINCT collapses
   * the two {@code active: true} rows into one, and that survivor keeps the {@code n} of whichever
   * duplicate arrived first, so the sort key came from an arbitrary group member and the result
   * depended on storage order. The equivalent RETURN DISTINCT form correctly raised an error; the two
   * clauses now agree, and both match Neo4j.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class Issue5287WithDistinctOrderByScope {
    private Database database;

    @BeforeEach
    void setUp() {
      final DatabaseFactory factory = new DatabaseFactory("./target/databases/issue5287");
      if (factory.exists())
        factory.open().drop();
      database = factory.create();

      database.transaction(() -> {
        database.command("cypher", "CREATE (:P {active: true, age: 30, name: 'c'})");
        database.command("cypher", "CREATE (:P {active: false, age: 20, name: 'b'})");
        database.command("cypher", "CREATE (:P {active: true, age: 10, name: 'a'})");
      });
    }

    @AfterEach
    void tearDown() {
      if (database != null && database.isOpen())
        database.drop();
    }

    private List<Object> column(final String cypher, final String columnName) {
      final List<Object> values = new ArrayList<>();
      try (final ResultSet rs = database.query("cypher", cypher)) {
        while (rs.hasNext()) {
          final Result row = rs.next();
          values.add(row.getProperty(columnName));
        }
      }
      return values;
    }

    /**
     * The reported case: {@code n.name} survives DISTINCT only as an arbitrary group representative,
     * so ordering by it has no deterministic result and must be rejected.
     */
    @Test
    void withDistinctOrderByNonProjectedRejected() {
      assertThatThrownBy(
          () -> database.query("cypher", "MATCH (n:P) WITH DISTINCT n.active AS active ORDER BY n.name RETURN active").close())
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("not defined");
    }

    /**
     * WITH DISTINCT must now agree with the RETURN DISTINCT form, which already rejected this.
     */
    @Test
    void withDistinctAndReturnDistinctAgree() {
      assertThatThrownBy(() -> database.query("cypher", "MATCH (n:P) WITH DISTINCT n.name AS name ORDER BY n.age RETURN name").close())
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("not defined");
      assertThatThrownBy(() -> database.query("cypher", "MATCH (n:P) RETURN DISTINCT n.name AS name ORDER BY n.age").close())
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("not defined");
    }

    /**
     * Ordering by a projected expression stays well defined and must keep working (issue #5283).
     */
    @Test
    void withDistinctOrderByProjectedExpressionStillWorks() {
      assertThat(column("MATCH (n:P) WITH DISTINCT n.age AS age ORDER BY n.age RETURN age", "age")) //
          .containsExactly(10, 20, 30);
    }

    /**
     * Ordering by the alias stays well defined and must keep working.
     */
    @Test
    void withDistinctOrderByAliasStillWorks() {
      assertThat(column("MATCH (n:P) WITH DISTINCT n.age AS age ORDER BY age DESC RETURN age", "age")) //
          .containsExactly(30, 20, 10);
    }

    /**
     * An un-aliased projection is named after its own expression text, so ordering by that text
     * resolves against the projected column and the narrowing must not mistake it for a pre-DISTINCT
     * reference. (The downstream clause cannot name {@code n} here, since an un-aliased WITH does not
     * carry it forward - hence the constant projection.)
     */
    @Test
    void withDistinctOrderByUnaliasedProjectionNotRejected() {
      // one row per distinct age; Cypher integer literals are 64-bit, hence Long
      assertThat(column("MATCH (n:P) WITH DISTINCT n.age AS age ORDER BY n.age RETURN 1 AS one", "one")) //
          .containsExactly(1L, 1L, 1L);
    }

    /**
     * A non-DISTINCT WITH keeps the full incoming scope, so ordering by a non-projected expression
     * remains legal there: the narrowing must not leak onto plain projections.
     */
    @Test
    void nonDistinctWithKeepsFullScope() {
      assertThat(column("MATCH (n:P) WITH n.active AS active ORDER BY n.name RETURN active", "active")) //
          .containsExactly(true, false, true);
    }
  }

  /**
   * Regression test for issue #7426: the {@code ORDER BY} of a plain (neither {@code DISTINCT} nor
   * aggregating) {@code RETURN} must resolve its variables against the scope that reaches the
   * {@code RETURN}, plus the columns that {@code RETURN} projects.
   * <p>
   * {@code MATCH (f:Function) WITH f.Name AS BusinessFunction RETURN BusinessFunction ORDER BY f.Name}
   * used to be accepted and to return the rows <i>unsorted</i>: the projecting {@code WITH} drops
   * {@code f}, the sort key resolved to nothing, and the client got wrong results with no error. The
   * collapsing forms of the same clause ({@code RETURN DISTINCT}, an aggregating {@code RETURN}) and
   * every form of {@code WITH} already reported it; the plain {@code RETURN} was the one shape left
   * without the check.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class Issue7426PlainReturnOrderByScope {
    private Database database;

    @BeforeEach
    void setUp() {
      final DatabaseFactory factory = new DatabaseFactory("./target/databases/issue7426");
      if (factory.exists())
        factory.open().drop();
      database = factory.create();

      database.transaction(() -> {
        database.command("cypher", "CREATE (:Function {Name: 'Zeta'})");
        database.command("cypher", "CREATE (:Function {Name: 'Alpha'})");
        database.command("cypher", "CREATE (:Function {Name: 'Mid'})");
      });
    }

    @AfterEach
    void tearDown() {
      if (database != null && database.isOpen())
        database.drop();
    }

    private List<Object> column(final String cypher, final String columnName) {
      final List<Object> values = new ArrayList<>();
      try (final ResultSet rs = database.query("cypher", cypher)) {
        while (rs.hasNext()) {
          final Result row = rs.next();
          values.add(row.getProperty(columnName));
        }
      }
      return values;
    }

    /**
     * The reported query: the projecting WITH drops {@code f}, so the trailing ORDER BY has no {@code f}
     * to sort on and must be reported rather than silently ignored.
     */
    @Test
    void plainReturnOrderByOnVariableDroppedByWithIsRejected() {
      assertThatThrownBy(() -> column("""
          MATCH (f:Function)
          WITH f.Name AS BusinessFunction
          RETURN BusinessFunction
          ORDER BY f.Name""", "BusinessFunction"))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("UndefinedVariable")
          .hasMessageContaining("'f'");
    }

    /**
     * Same shape with the whole variable rather than a property of it.
     */
    @Test
    void plainReturnOrderByOnBareDroppedVariableIsRejected() {
      assertThatThrownBy(() -> column("""
          MATCH (f:Function)
          WITH f.Name AS BusinessFunction
          RETURN BusinessFunction
          ORDER BY f""", "BusinessFunction"))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("UndefinedVariable")
          .hasMessageContaining("'f'");
    }

    /**
     * A variable that no clause ever bound reaches the same check: before the fix this too sorted on
     * nothing instead of failing.
     */
    @Test
    void plainReturnOrderByOnNeverBoundVariableIsRejected() {
      assertThatThrownBy(() -> column("""
          MATCH (f:Function)
          RETURN f.Name AS BusinessFunction
          ORDER BY ghost.Name""", "BusinessFunction"))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("UndefinedVariable")
          .hasMessageContaining("'ghost'");
    }

    /**
     * The dropped variable buried inside a function call is the same violation and must be found by the
     * recursive walk, not only at the top of the ORDER BY expression.
     */
    @Test
    void plainReturnOrderByOnDroppedVariableInsideExpressionIsRejected() {
      assertThatThrownBy(() -> column("""
          MATCH (f:Function)
          WITH f.Name AS BusinessFunction
          RETURN BusinessFunction
          ORDER BY toLower(f.Name)""", "BusinessFunction"))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("UndefinedVariable")
          .hasMessageContaining("'f'");
    }

    /**
     * A UNION branch is validated as its own statement, so the same plain-RETURN shape inside one must
     * report too.
     */
    @Test
    void plainReturnOrderByInsideUnionBranchIsRejected() {
      assertThatThrownBy(() -> column("""
          MATCH (f:Function)
          WITH f.Name AS BusinessFunction
          RETURN BusinessFunction
          ORDER BY f.Name
          UNION
          MATCH (g:Function)
          RETURN g.Name AS BusinessFunction""", "BusinessFunction"))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("UndefinedVariable")
          .hasMessageContaining("'f'");
    }

    /**
     * A CALL subquery body is validated by the same scope walk, so its own plain RETURN + ORDER BY is
     * held to the same rule.
     */
    @Test
    void plainReturnOrderByInsideCallSubqueryIsRejected() {
      assertThatThrownBy(() -> column("""
          CALL {
            MATCH (f:Function)
            WITH f.Name AS BusinessFunction
            RETURN BusinessFunction
            ORDER BY f.Name
          }
          RETURN BusinessFunction""", "BusinessFunction"))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("UndefinedVariable")
          .hasMessageContaining("'f'");
    }

    /**
     * A {@code COLLECT { }} body is handed the outer row as a seed and validated against the outer scope,
     * so its own plain RETURN + ORDER BY is held to the same rule as the top-level one.
     */
    @Test
    void plainReturnOrderByInsideCollectSubqueryExpressionIsRejected() {
      assertThatThrownBy(() -> column("""
          MATCH (f:Function)
          WITH f.Name AS BusinessFunction
          RETURN BusinessFunction, COLLECT { MATCH (g:Function) RETURN g.Name ORDER BY f.Name } AS Names""",
          "BusinessFunction"))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("UndefinedVariable")
          .hasMessageContaining("'f'");
    }

    /**
     * {@code RETURN *} projects the whole scope, so an ORDER BY naming something outside it is the same
     * violation as the aliased form.
     */
    @Test
    void returnStarOrderByOnDroppedVariableIsRejected() {
      assertThatThrownBy(() -> column("""
          MATCH (f:Function)
          WITH f.Name AS BusinessFunction
          RETURN *
          ORDER BY f.Name""", "BusinessFunction"))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("UndefinedVariable")
          .hasMessageContaining("'f'");
    }

    /**
     * {@code WITH *} narrows nothing, so the only way its ORDER BY can fail is by naming a variable no
     * clause ever bound. That branch returned before reaching any ORDER BY check, so it sorted on nothing
     * instead of reporting - the same defect as the reported one, found by the completeness sweep.
     */
    @Test
    void withStarOrderByOnNeverBoundVariableIsRejected() {
      assertThatThrownBy(() -> column("""
          MATCH (f:Function)
          WITH *
          ORDER BY ghost.Name
          RETURN f.Name AS BusinessFunction""", "BusinessFunction"))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("UndefinedVariable")
          .hasMessageContaining("'ghost'");
    }

    // ---------------------------------------------------------------------------------------------
    // In-scope forms: all of these were already correct and must stay accepted and correctly sorted.
    // ---------------------------------------------------------------------------------------------

    @Test
    void orderByOnAVariableStillInScopeIsAccepted() {
      assertThat(column("MATCH (f:Function) RETURN f.Name AS BusinessFunction ORDER BY f.Name", "BusinessFunction"))
          .containsExactly("Alpha", "Mid", "Zeta");
    }

    @Test
    void orderByOnTheProjectedAliasIsAccepted() {
      assertThat(column("""
          MATCH (f:Function)
          WITH f.Name AS BusinessFunction
          RETURN BusinessFunction
          ORDER BY BusinessFunction""", "BusinessFunction"))
          .containsExactly("Alpha", "Mid", "Zeta");
    }

    @Test
    void orderByOnAnAliasIntroducedByTheReturnItselfIsAccepted() {
      assertThat(column("""
          MATCH (f:Function)
          WITH f.Name AS Name
          RETURN Name AS BusinessFunction
          ORDER BY BusinessFunction DESC""", "BusinessFunction"))
          .containsExactly("Zeta", "Mid", "Alpha");
    }

    @Test
    void orderByOnAVariableTheWithCarriedForwardIsAccepted() {
      assertThat(column("""
          MATCH (f:Function)
          WITH f.Name AS BusinessFunction, f
          RETURN BusinessFunction
          ORDER BY f.Name""", "BusinessFunction"))
          .containsExactly("Alpha", "Mid", "Zeta");
    }

    @Test
    void orderByOnAnExpressionOverInScopeVariablesIsAccepted() {
      assertThat(column("MATCH (f:Function) RETURN f.Name AS BusinessFunction ORDER BY toLower(f.Name) DESC", "BusinessFunction"))
          .containsExactly("Zeta", "Mid", "Alpha");
    }

    @Test
    void withStarOrderByOnAnInScopeVariableIsAccepted() {
      assertThat(column("""
          MATCH (f:Function)
          WITH *
          ORDER BY f.Name
          RETURN f.Name AS BusinessFunction""", "BusinessFunction"))
          .containsExactly("Alpha", "Mid", "Zeta");
    }

    @Test
    void withStarOrderByOnAnExtraAliasIsAccepted() {
      assertThat(column("""
          MATCH (f:Function)
          WITH *, f.Name AS BusinessFunction
          ORDER BY BusinessFunction DESC
          RETURN BusinessFunction""", "BusinessFunction"))
          .containsExactly("Zeta", "Mid", "Alpha");
    }

    @Test
    void returnStarOrderByOnAnInScopeVariableIsAccepted() {
      assertThat(column("""
          MATCH (f:Function)
          WITH f.Name AS BusinessFunction
          RETURN *
          ORDER BY BusinessFunction""", "BusinessFunction"))
          .containsExactly("Alpha", "Mid", "Zeta");
    }

    @Test
    void orderByAfterWithStarIsAccepted() {
      assertThat(column("""
          MATCH (f:Function)
          WITH *
          RETURN f.Name AS BusinessFunction
          ORDER BY f.Name""", "BusinessFunction"))
          .containsExactly("Alpha", "Mid", "Zeta");
    }

    @Test
    void orderByOnAnUnwoundVariableIsAccepted() {
      assertThat(column("UNWIND ['Zeta', 'Alpha', 'Mid'] AS x RETURN x AS BusinessFunction ORDER BY x", "BusinessFunction"))
          .containsExactly("Alpha", "Mid", "Zeta");
    }
  }

  /**
   * Issue #10195: Cypher {@code ORDER BY} over a BINARY property compared two {@code byte[]} by their identity
   * {@code toString()}, which changes with every load of the record, so the order changed from run to run. Two byte
   * arrays are now compared by their bytes, unsigned and lexicographically, which is the order SQL gives them.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class Issue10195OrderByBinary extends TestHelper {

    @Override
    protected void beginTest() {
      database.transaction(() -> {
        database.getSchema().createVertexType("PV").createProperty("c_bin", Type.BINARY);
        database.getSchema().getType("PV").createProperty("id", Type.INTEGER);
      });
      database.transaction(() -> {
        database.newVertex("PV").set("id", 1).set("c_bin", new byte[] { 0, 1, (byte) 0xfe, (byte) 0xff }).save();
        database.newVertex("PV").set("id", 2).set("c_bin", new byte[] {}).save();
        database.newVertex("PV").set("id", 3).set("c_bin", new byte[] { 0x7f }).save();
        database.newVertex("PV").set("id", 4).set("c_bin", new byte[] { (byte) 0x80 }).save();
        database.newVertex("PV").set("id", 5).set("c_bin", new byte[] { 0, 1 }).save();
      });
    }

    @Test
    void orderByBinaryIsStableAndUnsigned() {
      // EMPTY FIRST, A PREFIX BEFORE ITS EXTENSIONS, 0x80 AFTER 0x7f (UNSIGNED)
      for (int i = 0; i < 20; i++) {
        assertThat(ids("opencypher", "MATCH (n:PV) RETURN n.id AS id ORDER BY n.c_bin")).containsExactly(2, 5, 1, 3, 4);
        assertThat(ids("opencypher", "MATCH (n:PV) RETURN n.id AS id ORDER BY n.c_bin DESC")).containsExactly(4, 3, 1, 5, 2);
      }
    }

    @Test
    void orderByBinaryMatchesSql() {
      assertThat(ids("opencypher", "MATCH (n:PV) RETURN n.id AS id ORDER BY n.c_bin"))
          .containsExactlyElementsOf(ids("sql", "SELECT id FROM PV ORDER BY c_bin"));
      assertThat(ids("opencypher", "MATCH (n:PV) RETURN n.id AS id ORDER BY n.c_bin DESC"))
          .containsExactlyElementsOf(ids("sql", "SELECT id FROM PV ORDER BY c_bin DESC"));
    }

    @Test
    void orderByBinaryWithLimitIsStable() {
      // A LIMIT AFTER ORDER BY TAKES THE TOP-K PATH
      for (int i = 0; i < 20; i++)
        assertThat(ids("opencypher", "MATCH (n:PV) RETURN n.id AS id ORDER BY n.c_bin LIMIT 2")).containsExactly(2, 5);
    }

    @Test
    void orderByBinaryInWithFeedsCollectInOrder() {
      try (final ResultSet rs = database.query("opencypher", "MATCH (n:PV) WITH n.c_bin AS b ORDER BY b RETURN collect(b)[1] AS second")) {
        assertThat(rs.next().<byte[]>getProperty("second")).containsExactly(0, 1);
      }
    }

    private List<Integer> ids(final String language, final String query) {
      final List<Integer> out = new ArrayList<>();
      try (final ResultSet rs = database.query(language, query)) {
        while (rs.hasNext())
          out.add(rs.next().<Number>getProperty("id").intValue());
      }
      return out;
    }
  }

  /**
   * Regression test for #11657: maps order by size, then by their keys in order, then by the values of those keys, as Neo4j's AnyValueComparatorTest lists
   * them. ORDER BY compared their toString() instead, so {a: 10} sorted before {a: 9} and {} after every other map, and min() and
   * max() found no order between two maps at all and kept the first row.
   */
  @Nested
  class MapOrderability extends TestHelper {

    // The maps of Neo4j's AnyValueComparatorTest.objs, in the order it expects
    private static final List<String> NEO4J_ORDER = List.of("{}", "{`1`: 'a'}", "{`1`: 'b'}", "{`2`: 'a'}",
        "{`1`: {`1`: {`1`: 'a'}}, `2`: 'x'}", "{`1`: {`1`: {`1`: 'b'}}, `2`: 'x'}", "{`1`: 'a', `2`: 'b'}", "{`1`: 'b', `2`: {}}",
        "{`1`: 'b', `2`: {`10`: 'a'}}", "{`1`: 'b', `2`: {`10`: 'b'}}", "{`1`: 'b', `2`: {`20`: 'a'}}", "{`1`: 'b', `2`: 'a'}");

    // Regression: #11657
    @Test
    void mapsOrderBySizeThenKeysThenValues() {
      final String list = "[" + String.join(", ", reversed(NEO4J_ORDER)) + "]";
      final int last = NEO4J_ORDER.size() - 1;
      // the reversed list sorted back into Neo4j's order: position i holds the map Neo4j puts at i
      assertThat(ints("WITH " + list + " AS l UNWIND range(0, size(l) - 1) AS i RETURN " + last + " - i AS v ORDER BY l[i]"))
          .containsExactlyElementsOf(IntStream.rangeClosed(0, last).boxed().toList());
      assertThat(ints("UNWIND [{a: 10}, {a: 9}, {a: 2}, {a: -1}, {a: -2}] AS m RETURN m.a AS v ORDER BY m")).containsExactly(-2, -1, 2, 9,
          10);
      assertThat(ints("UNWIND [{a: 10}, {a: 9}, {a: 2}] AS m RETURN m.a AS v ORDER BY m DESC")).containsExactly(10, 9, 2);
      assertThat(ints("UNWIND [[{a: 10}], [{a: 9}]] AS l RETURN l[0].a AS v ORDER BY l")).containsExactly(9, 10);
    }

    // Regression: #11657
    @Test
    void minAndMaxOfMapsFollowTheSameOrder() {
      assertThat(ints("UNWIND [{a: 10}, {a: 2}, {a: 9}] AS m WITH min(m) AS x RETURN x.a AS v")).containsExactly(2);
      assertThat(ints("UNWIND [{a: 9}, {a: 10}, {a: 2}] AS m WITH max(m) AS x RETURN x.a AS v")).containsExactly(10);
      assertThat(ints("UNWIND [{a: 1, b: 1}, {a: 5}] AS m WITH max(m) AS x RETURN size(keys(x)) AS v")).containsExactly(2);
    }

    // Regression: #11657
    @Test
    void mapsWithNonStringKeysFromParametersCompareByTheirValues() {
      // A Java parameter map may carry Integer keys: the values must be looked up with the original key, not its string form
      final List<Integer> order = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher", "UNWIND range(0, size($m) - 1) AS i RETURN i AS v ORDER BY $m[i]",
          Map.of("m", List.of(Map.of(1, 10), Map.of(1, 9))))) {
        rs.forEachRemaining(r -> order.add(r.<Number>getProperty("v").intValue()));
      }
      assertThat(order).containsExactly(1, 0);
    }

    private List<Integer> ints(final String query) {
      final List<Integer> values = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher", query)) {
        rs.forEachRemaining(r -> values.add(r.<Number>getProperty("v").intValue()));
      }
      return values;
    }
  }

  /**
   * Issues #12341, #11661 and #12340: openCypher ORDER BY evaluated every sort key inside the comparator, about 2 * log2(n) times
   * per row, and each evaluation of a column key built the row's whole name set. A non-deterministic key took a new value at
   * every comparison, so {@code ORDER BY rand()} failed with "Comparison method violates its general contract!" and the top-k
   * heap of {@code ORDER BY rand() LIMIT k} kept the late rows far more often than the early ones. Each row's keys are now
   * evaluated once, when the row enters the sort.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class OrderByKeysOnce extends TestHelper {

    private List<Long> values(final String query) {
      final List<Long> values = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher", query)) {
        rs.forEachRemaining(r -> values.add(r.<Number>getProperty("v").longValue()));
      }
      return values;
    }

    /** As {@link #values}, through command(): a user library function is not known to be read-only, so query() refuses it. */
    private List<Long> commandValues(final String query) {
      final List<Long> values = new ArrayList<>();
      try (final ResultSet rs = database.command("opencypher", query)) {
        rs.forEachRemaining(r -> values.add(r.<Number>getProperty("v").longValue()));
      }
      return values;
    }

    private double single(final String query) {
      try (final ResultSet rs = database.query("opencypher", query)) {
        return rs.next().<Number>getProperty("v").doubleValue();
      }
    }

    /** A sort key that counts how many times it is evaluated. */
    public static class CountingKey {
      static final AtomicInteger CALLS = new AtomicInteger();

      public static long key(final long value) {
        CALLS.incrementAndGet();
        return value % 13;
      }
    }

    // Regression: #12341
    /**
     * The direct statement of the fix: each key is evaluated exactly once per input row, by the full sort and by the top-k heap,
     * including the rows the heap rejects. Before, the comparator evaluated it about 2 * log2(n) times per row.
     */
    @Test
    void eachKeyIsEvaluatedOncePerRow() throws Exception {
      database.getSchema().registerFunctionLibrary(new JavaClassFunctionLibraryDefinition("counting", CountingKey.class));

      CountingKey.CALLS.set(0);
      final List<Long> all = commandValues("UNWIND range(1, 500) AS i RETURN i AS v ORDER BY counting.key(i), i");
      assertThat(all).hasSize(500).startsWith(13L, 26L, 39L);
      assertThat(CountingKey.CALLS.get()).isEqualTo(500);

      CountingKey.CALLS.set(0);
      assertThat(commandValues("UNWIND range(1, 500) AS i RETURN i AS v ORDER BY counting.key(i), i LIMIT 3")).containsExactly(13L, 26L,
          39L);
      assertThat(CountingKey.CALLS.get()).isEqualTo(500);

      CountingKey.CALLS.set(0);
      assertThat(commandValues("UNWIND range(1, 500) AS i RETURN i AS v ORDER BY counting.key(i) DESC, counting.key(i + 1), i LIMIT 1"))
          .containsExactly(12L);
      assertThat(CountingKey.CALLS.get()).isEqualTo(1000);
    }

    // Regression: #12341
    /** About one run in ten failed at 1,000 rows before: 40 passing runs on the old code is below 1.5% likely. */
    @Test
    void orderByRandSortsEveryRowAndNeverBreaksTheComparatorContract() {
      final List<Long> all = LongStream.rangeClosed(1, 1000).boxed().toList();
      for (int run = 0; run < 40; run++) {
        assertThat(values("UNWIND range(1, 1000) AS i RETURN i AS v ORDER BY rand()")).containsExactlyInAnyOrderElementsOf(all);
        assertThat(values("UNWIND range(1, 1000) AS i WITH i ORDER BY i % 7, rand() RETURN i AS v"))
            .containsExactlyInAnyOrderElementsOf(all);
      }
    }

    // Regression: #12341
    /**
     * A uniform sample of 1,000 of 1..20,000 has a mean of about 10,000 with a standard deviation of about 183, so the bounds are
     * more than 5 deviations wide. The biased top-k heap answered about 15,800.
     */
    @Test
    void orderByRandWithLimitIsAUniformSample() {
      for (int run = 0; run < 3; run++) {
        final double mean = single("UNWIND range(1, 20000) AS x WITH x ORDER BY rand() LIMIT 1000 RETURN avg(x) AS v");
        assertThat(mean).isBetween(9000.0, 11000.0);
      }
    }

    // Regression: #12341
    @Test
    void orderByRandWithLimitKeepsDistinctRows() {
      for (int run = 0; run < 20; run++) {
        final List<Long> top = values("UNWIND range(1, 100) AS i RETURN i AS v ORDER BY rand() LIMIT 10");
        assertThat(top).hasSize(10).doesNotHaveDuplicates().allMatch(v -> v >= 1 && v <= 100);
        assertThat(values("UNWIND range(1, 100) AS i RETURN i AS v ORDER BY i % 7, rand() LIMIT 14"))
            .containsExactlyInAnyOrder(7L, 14L, 21L, 28L, 35L, 42L, 49L, 56L, 63L, 70L, 77L, 84L, 91L, 98L);
      }
    }

    // Regression: #12341
    /** The top-k heap compares stored keys: ascending, descending, mixed directions, SKIP, and a heap larger than the input. */
    @Test
    void orderByWithLimitKeepsTheTopRowsByTheirKeys() {
      assertThat(values("UNWIND range(1, 100) AS i RETURN i AS v ORDER BY i % 7, i LIMIT 5")).containsExactly(7L, 14L, 21L, 28L,
          35L);
      assertThat(values("UNWIND range(1, 100) AS i RETURN i AS v ORDER BY i % 7 DESC, i DESC LIMIT 4")).containsExactly(97L, 90L,
          83L, 76L);
      assertThat(values("UNWIND range(1, 100) AS i RETURN i AS v ORDER BY i % 7 DESC, i LIMIT 4")).containsExactly(6L, 13L, 20L,
          27L);
      assertThat(values("UNWIND range(1, 100) AS i RETURN i AS v ORDER BY i % 7, i SKIP 12 LIMIT 4")).containsExactly(91L, 98L, 1L,
          8L);
      assertThat(values("UNWIND range(1, 20) AS i RETURN i AS v ORDER BY -i LIMIT 50")).containsExactlyElementsOf(
          LongStream.rangeClosed(1, 20).map(i -> 21 - i).boxed().toList());
    }

    // Regression: #12341
    /** Column keys and expression keys over vertex properties, the shapes the issue timed, sort as before. */
    @Test
    void columnAndPropertyKeysSortAsBefore() {
      database.transaction(() -> database.command("opencypher",
          "UNWIND range(0, 199) AS i CREATE (:O {a: 'g' + toString(i % 5), b: toFloat((i * 7919) % 100), c: i})").close());

      final List<Long> byProperty = values("MATCH (o:O) RETURN o.c AS v ORDER BY o.a ASC, o.b DESC, o.c ASC");
      final List<Long> byAlias = values("MATCH (o:O) WITH o, o.a AS a, o.b AS b, o.c AS c ORDER BY a ASC, b DESC, c ASC RETURN c AS v");
      final List<Long> bySql = new ArrayList<>();
      try (final ResultSet rs = database.query("sql", "SELECT c AS v FROM O ORDER BY a ASC, b DESC, c ASC")) {
        rs.forEachRemaining(r -> bySql.add(r.<Number>getProperty("v").longValue()));
      }
      assertThat(byProperty).hasSize(200).containsExactlyElementsOf(bySql);
      assertThat(byAlias).containsExactlyElementsOf(bySql);
      assertThat(values("MATCH (o:O) RETURN o.c AS v ORDER BY o.a ASC, o.b DESC, o.c ASC LIMIT 7"))
          .containsExactlyElementsOf(bySql.subList(0, 7));
    }

    // Regression: #12341
    /**
     * The keys the sort holds are charged to the heap budget with their rows: here each of 10 tiny rows is sorted by a list of
     * 100,000 numbers it does not hold, kept until the sort ends (the whole input) or for the rows the heap keeps (with LIMIT).
     */
    @Test
    void theKeysTheSortHoldsAreChargedToTheHeapBudget() {
      final String sortAll = "UNWIND range(1, 10) AS i RETURN i AS v ORDER BY [x IN range(1, 100000) | x * i] DESC";
      final String topK = sortAll + " LIMIT 5";
      final List<Long> descending = LongStream.rangeClosed(1, 10).map(i -> 11 - i).boxed().toList();
      assertThat(values(sortAll)).containsExactlyElementsOf(descending);
      assertThat(values(topK)).containsExactlyElementsOf(descending.subList(0, 5));

      GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(QueryHeapBudget.getReservedBytes() / (1024 * 1024) + 4);
      for (final String query : List.of(sortAll, topK))
        assertThatThrownBy(() -> values(query)).as(query)
            .isInstanceOf(CommandExecutionException.class)
            .hasMessageContaining(GlobalConfiguration.QUERY_MAX_HEAP_RAM.getKey());
    }
  }

  /**
   * Issue #12368: an openCypher ORDER BY key that repeats an expression the RETURN (or WITH) just projected under an alias, as
   * {@code RETURN n.external_id AS external_id ... ORDER BY n.external_id}, evaluated it again for every row - for a property, a
   * record read - although the row already held the value. The sort now reads such a key, and any projected expression inside a
   * key, from the projected column. A key that repeats a whole projected expression is read from its column also when a projected
   * name shadows a variable the expression reads (#13806); only a projected expression found inside a larger key is left alone
   * there, where the rest of the key reads the shadowing column.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class OrderByReadsProjectedColumn extends TestHelper {

    /** A function that counts how many times it is evaluated. */
    public static class CountingKey {
      static final AtomicInteger CALLS = new AtomicInteger();

      public static long key(final long value) {
        CALLS.incrementAndGet();
        return value % 13;
      }
    }

    @Override
    protected void beginTest() {
      try {
        database.getSchema().registerFunctionLibrary(new JavaClassFunctionLibraryDefinition("counting", CountingKey.class));
      } catch (final ReflectiveOperationException e) {
        throw new IllegalStateException(e);
      }
    }

    // Regression: #12368
    /** The direct statement of the fix: the key the RETURN projected is evaluated by the projection only, not again by the sort. */
    @Test
    void aKeyThatRepeatsAProjectedExpressionIsNotEvaluatedAgain() {
      CountingKey.CALLS.set(0);
      final List<Long> all = longs("UNWIND range(1, 500) AS i RETURN counting.key(i) AS k, i AS v ORDER BY counting.key(i), i", "v");
      assertThat(all).hasSize(500).startsWith(13L, 26L, 39L);
      assertThat(CountingKey.CALLS.get()).isEqualTo(500);

      // the top-k heap of a LIMIT reads the same column
      CountingKey.CALLS.set(0);
      assertThat(longs("UNWIND range(1, 500) AS i RETURN counting.key(i) AS k, i AS v ORDER BY counting.key(i) DESC, i LIMIT 2", "v"))
          .containsExactly(12L, 25L);
      assertThat(CountingKey.CALLS.get()).isEqualTo(500);
    }

    // Regression: #12368
    /** A key that only contains a projected expression reads that part from its column: coalesce(rel.confidence, -1.0). */
    @Test
    void aProjectedExpressionInsideAKeyIsReadFromItsColumn() {
      CountingKey.CALLS.set(0);
      assertThat(longs("UNWIND range(1, 500) AS i RETURN counting.key(i) AS k, i AS v ORDER BY coalesce(counting.key(i), -1) DESC, i LIMIT 2",
          "v")).containsExactly(12L, 25L);
      assertThat(CountingKey.CALLS.get()).isEqualTo(500);
    }

    // Regression: #12368
    @Test
    void theOrderByOfAWithReadsTheColumnsOfThatWith() {
      CountingKey.CALLS.set(0);
      assertThat(longs("UNWIND range(1, 500) AS i WITH i, counting.key(i) AS k ORDER BY counting.key(i), i LIMIT 3 RETURN i AS v", "v"))
          .containsExactly(13L, 26L, 39L);
      assertThat(CountingKey.CALLS.get()).isEqualTo(500);
    }

    // Regression: #12368
    /**
     * The key read from the column IS the projected value: with a non-deterministic expression, a key evaluated again would order
     * the rows by values that are not the ones returned.
     */
    @Test
    void theKeyIsTheValueTheProjectionReturned() {
      for (int run = 0; run < 5; run++) {
        final List<Double> projected = doubles("UNWIND range(1, 200) AS i RETURN rand() AS r ORDER BY rand()", "r");
        assertThat(projected).hasSize(200).isSorted();
        final List<Double> inside = doubles("UNWIND range(1, 200) AS i RETURN rand() AS r ORDER BY coalesce(rand(), 0) DESC", "r");
        assertThat(inside).hasSize(200).isSortedAccordingTo((a, b) -> Double.compare(b, a));
      }
    }

    // Regression: #12368
    /** The reporter's neighbourhood read: the property spelling and the alias spelling answer the same rows in the same order. */
    @Test
    void thePropertySpellingAndTheAliasSpellingAgree() {
      database.command("sql", "CREATE VERTEX TYPE Entity");
      database.command("sql", "CREATE EDGE TYPE RELATES_TO");
      database.transaction(() -> {
        database.command("opencypher", "UNWIND range(0, 9) AS a CREATE (:Entity {external_id: 'A' + a})");
        database.command("opencypher", "UNWIND range(0, 199) AS b CREATE (:Entity {external_id: 'N' + (1000 + b)})");
        database.command("opencypher", """
            MATCH (e:Entity), (n:Entity) WHERE e.external_id STARTS WITH 'A' AND n.external_id STARTS WITH 'N'
              AND toInteger(substring(n.external_id, 1)) % 10 = toInteger(substring(e.external_id, 1))
            CREATE (e)-[:RELATES_TO {confidence: CASE WHEN toInteger(substring(n.external_id, 1)) % 3 = 0 THEN null
                                                     ELSE (toInteger(substring(n.external_id, 1)) % 7) / 10.0 END}]->(n)""");
      });

      final String match = "MATCH (e:Entity)-[rel:RELATES_TO]->(n:Entity) WHERE e.external_id IN $ids "
          + "RETURN e.external_id AS anchor_id, n.external_id AS external_id, rel.confidence AS confidence ";
      final Map<String, Object> params = Map.of("ids", List.of("A1", "A2", "A3"), "edge_limit", 25);
      final List<String> byProperty = rows(
          match + "ORDER BY coalesce(rel.confidence, -1.0) DESC, n.external_id ASC LIMIT $edge_limit", params);
      final List<String> byAlias = rows(match + "ORDER BY coalesce(confidence, -1.0) DESC, external_id ASC LIMIT $edge_limit", params);
      assertThat(byProperty).hasSize(25).isEqualTo(byAlias);
      assertThat(byProperty.get(0)).startsWith("0.6");
    }

    // Regression: #12368
    /**
     * A projected name that shadows a variable changes what a key that is not a whole projected expression means, so there the
     * projected expressions inside it are not substituted. After
     * {@code RETURN y AS x, x AS y} the {@code x} of the ORDER BY is the column x, which holds the old y: the projected expression
     * {@code x} (the old x, now the column y) must not be substituted into {@code ORDER BY x + 0}.
     */
    @Test
    void aShadowedNameIsNotReadFromTheColumnOfTheVariableItShadows() {
      final String with = "UNWIND [1, 2, 3] AS v WITH v AS x, -v AS y ";
      assertThat(longs(with + "RETURN y AS x, x AS y ORDER BY x", "y")).containsExactly(3L, 2L, 1L);
      assertThat(longs(with + "RETURN y AS x, x AS y ORDER BY x + 0", "y")).containsExactly(3L, 2L, 1L);
      assertThat(longs(with + "RETURN y AS x, x AS y ORDER BY y + 0", "y")).containsExactly(1L, 2L, 3L);
    }

    // Regression: #12368
    /**
     * An ORDER BY name that is a projected output name is that column, also when an earlier item projects a variable of the same
     * name: in {@code RETURN DISTINCT b AS x, a AS b ORDER BY b} the key is the column b (the old a), not the column x.
     */
    @Test
    void anOutputNameWinsOverAnEarlierItemProjectingTheVariableOfThatName() {
      final String with = "UNWIND [[1, 30], [2, 20], [3, 10]] AS p WITH p[0] AS a, p[1] AS b ";
      assertThat(longs(with + "RETURN DISTINCT b AS x, a AS b ORDER BY b", "x")).containsExactly(30L, 20L, 10L);
      assertThat(longs(with + "RETURN b AS x, a AS b ORDER BY b", "x")).containsExactly(30L, 20L, 10L);
    }

    // Regression: #13806
    /**
     * A key that repeats a whole projected expression is that projected value, also when the projected name shadows the variable
     * the expression reads: after {@code RETURN n.age AS n} the column {@code n} holds the age, so {@code ORDER BY n.age} sorts by
     * it, as the reference implementation does, and as the DISTINCT form of the same statement already did.
     */
    @Test
    void aKeyThatRepeatsAProjectedExpressionUnderAShadowingNameIsReadFromItsColumn() {
      database.command("opencypher", """
          CREATE (:Node {id: 1, name: 'alice', age: 30, rank: 2}),
                 (:Node {id: 2, name: 'bob', age: 25, rank: 3}),
                 (:Node {id: 3, name: 'carol', age: 35, rank: 1})""");

      assertThat(longs("MATCH (n:Node) RETURN n.age AS n ORDER BY n.age", "n")).containsExactly(25L, 30L, 35L);
      assertThat(longs("MATCH (n:Node) RETURN n.age AS n ORDER BY n.age DESC", "n")).containsExactly(35L, 30L, 25L);
      assertThat(longs("MATCH (n:Node) RETURN DISTINCT n.age AS n ORDER BY n.age", "n")).containsExactly(25L, 30L, 35L);
      assertThat(strings("MATCH (n:Node) RETURN n.name AS n ORDER BY n.name", "n")).containsExactly("alice", "bob", "carol");
      assertThat(longs("MATCH (n:Node) RETURN n.name AS n, n.age AS a ORDER BY n.age", "a")).containsExactly(25L, 30L, 35L);
      // the shape the shadowing exclusion used to be justified with: the key n.x is the column x, not a property of the column n
      assertThat(longs("MATCH (n:Node) RETURN n.rank AS n, n.age AS x ORDER BY n.age", "n")).containsExactly(3L, 2L, 1L);
      assertThat(longs("MATCH (n:Node) WITH n.age AS n ORDER BY n.age RETURN n", "n")).containsExactly(25L, 30L, 35L);
      assertThat(longs("MATCH (n:Node) WITH n.name AS n, n.age AS a ORDER BY n.age RETURN a", "a")).containsExactly(25L, 30L, 35L);
    }

    // Regression: #13806
    /** A key that does not repeat a whole projected expression still reads the shadowing column, and is refused for a non-map. */
    @Test
    void aKeyThatDoesNotRepeatAProjectedExpressionStillReadsTheShadowingColumn() {
      database.command("opencypher", "CREATE (:Node {name: 'alice', age: 30}), (:Node {name: 'bob', age: 25})");

      assertThatThrownBy(() -> longs("MATCH (n:Node) RETURN n.age AS n ORDER BY n.name", "n"))
          .isInstanceOf(CommandExecutionException.class).hasMessageContaining("Cannot access property 'name'");
      assertThatThrownBy(() -> longs("MATCH (n:Node) RETURN n.age AS n ORDER BY n.age + 0", "n"))
          .isInstanceOf(CommandExecutionException.class).hasMessageContaining("Cannot access property 'age'");
    }

    private List<String> strings(final String query, final String column) {
      final List<String> values = new ArrayList<>();
      try (final ResultSet rs = database.command("opencypher", query)) {
        rs.forEachRemaining(r -> values.add(r.getProperty(column)));
      }
      return values;
    }

    private List<Long> longs(final String query, final String column) {
      final List<Long> values = new ArrayList<>();
      try (final ResultSet rs = database.command("opencypher", query)) {
        rs.forEachRemaining(r -> values.add(r.<Number>getProperty(column).longValue()));
      }
      return values;
    }

    private List<Double> doubles(final String query, final String column) {
      final List<Double> values = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher", query)) {
        rs.forEachRemaining(r -> values.add(r.<Number>getProperty(column).doubleValue()));
      }
      return values;
    }

    private List<String> rows(final String query, final Map<String, Object> params) {
      final List<String> rows = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher", query, params)) {
        while (rs.hasNext()) {
          final Result row = rs.next();
          rows.add(row.getProperty("confidence") + "|" + row.getProperty("external_id") + "|" + row.getProperty("anchor_id"));
        }
      }
      return rows;
    }
  }

  /**
   * Regression test for #11702: the sort step printed itself in EXPLAIN and PROFILE as the bare class name "OrderByStep", with no
   * "+ " prefix, no keys, no top-k limit and no time or rows, so a plan did not show what was sorted or what the sort cost.
   */
  @Nested
  class OrderByStepDisplay extends TestHelper {

    @Override
    protected void beginTest() {
      database.transaction(() -> {
        database.command("sql", "CREATE VERTEX TYPE Item");
        database.command("opencypher", "UNWIND range(1, 50) AS i CREATE (:Item {n: i, g: i % 5})");
      });
    }

    // Regression: #11702
    @Test
    void explainShowsTheSortKeysAndDirections() {
      final List<String> lines = planLines("EXPLAIN MATCH (x:Item) RETURN x.n AS n ORDER BY x.g DESC, n");
      assertThat(lines).contains("+ ORDER BY x.g DESC, n ASC");
      assertThat(lines).noneMatch(line -> line.trim().equals("OrderByStep"));
    }

    // Regression: #11702
    @Test
    void aSortFeedingALimitShowsTheTopK() {
      assertThat(planLines("EXPLAIN MATCH (x:Item) RETURN x.n AS n ORDER BY n DESC LIMIT 3")).contains("+ ORDER BY n DESC (top 3)");
    }

    // Regression: #11702
    /** LIMIT 0 does not take the top-k path (every row is sorted), so the plan must not claim a bound. */
    @Test
    void aZeroLimitShowsNoTopK() {
      final List<String> lines = planLines("EXPLAIN MATCH (x:Item) RETURN x.n AS n ORDER BY n DESC LIMIT 0");
      assertThat(lines).anyMatch(line -> line.startsWith("+ ORDER BY n DESC"));
      assertThat(lines).noneMatch(line -> line.contains("(top "));
    }

    // Regression: #11702
    /** The rows a sort read, on the full sort and on the top-k path: the counter used to count the one call that read them. */
    @Test
    void profileShowsTheSortsTimeAndRows() {
      assertThat(planLines("PROFILE MATCH (x:Item) WITH x ORDER BY x.n RETURN x.n AS n"))
          .anyMatch(line -> line.matches("\\+ ORDER BY x\\.n ASC \\([\\d,.]+μs, 50 rows\\)"));
      assertThat(planLines("PROFILE MATCH (x:Item) RETURN x.n AS n ORDER BY n DESC LIMIT 3"))
          .anyMatch(line -> line.matches("\\+ ORDER BY n DESC \\(top 3\\) \\([\\d,.]+μs, 50 rows\\)"));
    }

    private List<String> planLines(final String query) {
      try (final ResultSet rs = database.query("opencypher", query)) {
        final String plan = rs.getExecutionPlan().orElseThrow().prettyPrint(0, 2);
        return Arrays.stream(plan.split("\n")).map(String::trim).toList();
      }
    }
  }

  private static <T> List<T> reversed(final List<T> list) {
    final List<T> copy = new ArrayList<>(list);
    Collections.reverse(copy);
    return copy;
  }
}
