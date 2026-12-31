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
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.Document;
import com.arcadedb.exception.CommandParsingException;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.graph.Vertex;
import com.arcadedb.graph.olap.GraphAnalyticalViewRegistry;
import com.arcadedb.query.opencypher.query.OpenCypherQueryEngine;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.Type;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * RETURN * / WITH * / YIELD *: hidden internal variables, subquery scope and declared columns.
 * <p>
 * Each nested class holds the regression tests of the GitHub issue its name carries.
 */
class CypherReturnStarTest {
  /**
   * Issue #5444: {@code RETURN *} projects the variables the query wrote. The executor also binds
   * anonymous pattern elements to generated variables ({@code   __anon0}, {@code   src0}, ...), and
   * those were passed straight through to the caller, who never named them and cannot reference them.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class Issue5444ReturnStarInternalVariables {
    private static final String DATABASE_PATH = "./target/databases/issue-5444-return-star";

    private Database database;

    @BeforeEach
    void setUp() {
      database = new DatabaseFactory(DATABASE_PATH).create();
      database.getSchema().createVertexType("Node").createProperty("id", Type.STRING);
      database.getSchema().createEdgeType("LINK");

      database.transaction(() -> {
        final MutableVertex hub = database.newVertex("Node").set("id", "hub").save();
        for (final String id : List.of("a", "b")) {
          final MutableVertex leaf = database.newVertex("Node").set("id", id).save();
          leaf.newEdge("LINK", hub, true, (Object[]) null).save();
        }
      });
    }

    @AfterEach
    void tearDown() {
      if (database != null)
        database.drop();
    }

    @Test
    void returnStarHidesTheAnonymousNodeOfAFixedLengthPattern() {
      assertThat(projectedVariables("MATCH (:Node)-[:LINK]->(hub:Node) WHERE hub.id = 'hub' RETURN *"))
          .hasSize(2)
          .allSatisfy(names -> assertThat(names).noneMatch(InternalVariables::isInternal).contains("hub"));
    }

    @Test
    void returnStarHidesTheAnonymousNodeOfAVariableLengthPattern() {
      assertThat(projectedVariables("MATCH (:Node)-[:LINK*1..2]->(hub:Node) WHERE hub.id = 'hub' RETURN *"))
          .hasSize(2)
          .allSatisfy(names -> assertThat(names).noneMatch(InternalVariables::isInternal).contains("hub"));
    }

    @Test
    void returnStarHidesTheAnonymousRelationshipOfAPattern() {
      assertThat(projectedVariables("MATCH (n:Node)-[:LINK]->(hub:Node) WHERE hub.id = 'hub' RETURN *"))
          .containsExactly(List.of("hub", "n"), List.of("hub", "n"));
    }

    @Test
    void returnDistinctStarIgnoresTheHiddenVariables() {
      // the two anonymous sources differ, so counting them would keep both rows
      try (final ResultSet resultSet = database.query("opencypher",
          "MATCH (:Node)-[:LINK]->(hub:Node) WHERE hub.id = 'hub' RETURN DISTINCT *")) {
        final List<String> ids = new ArrayList<>();
        while (resultSet.hasNext())
          ids.add(resultSet.next().<Vertex>getProperty("hub").getString("id"));
        assertThat(ids).containsExactly("hub");
      }
    }

    @Test
    void returnStarStillProjectsANamedSingleVariable() {
      try (final ResultSet resultSet = database.query("opencypher",
          "MATCH (hub:Node) WHERE hub.id = 'hub' RETURN *")) {
        assertThat(resultSet.hasNext()).isTrue();
        assertThat(resultSet.next().<Vertex>getProperty("hub").getString("id")).isEqualTo("hub");
      }
    }

    private List<List<String>> projectedVariables(final String query) {
      final List<List<String>> rows = new ArrayList<>();
      try (final ResultSet resultSet = database.query("opencypher", query)) {
        while (resultSet.hasNext())
          rows.add(resultSet.next().getPropertyNames().stream().sorted().toList());
      }
      return rows;
    }
  }

  /**
   * Issue #6135: {@code RETURN *} rejected a variable that was in scope only because it was exported by a preceding
   * {@code CALL { }} subquery, a {@code WITH} projection, or a {@code CALL ... YIELD}. The check backing
   * {@code RETURN *} scanned only the statement's own {@code MATCH} patterns and {@code UNWIND} variables, so any
   * other way of putting a name into scope was invisible to it - not because those names are not in scope (the
   * executor projects them correctly once {@code RETURN *} is allowed to run at all), but because the parse-time
   * guard that decides whether {@code RETURN *} is legal never looked at them.
   * <p>
   * Neo4j (the openCypher reference implementation) accepts every query below: a {@code CALL { }} subquery's
   * {@code RETURN} items become ordinary variables of the enclosing scope, exactly like a {@code WITH}.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class Issue6135ReturnStarSubqueryScope extends TestHelper {

    @Override
    protected void beginTest() {
      database.command("opencypher", "CREATE (:P {name: 'a'})-[:KNOWS]->(:P {name: 'b'})");
    }

    @Test
    void returnStarSeesAVariableExportedByACallSubquery() {
      try (final ResultSet rs = database.query("opencypher", "CALL { MATCH (n:P) RETURN n } RETURN *")) {
        assertThat(rs.hasNext()).isTrue();
        final Result row = rs.next();
        assertThat(row.getPropertyNames()).containsExactly("n");
        assertThat(row.<Object>getProperty("n")).isNotNull();
      }
    }

    @Test
    void returnStarSeesAVariableExportedByACallSubqueryAlongsideOuterVariables() {
      try (final ResultSet rs = database.query("opencypher",
          "MATCH (a:P {name: 'a'}) CALL { MATCH (m:P {name: 'b'}) RETURN m } RETURN *")) {
        assertThat(rs.hasNext()).isTrue();
        final Result row = rs.next();
        assertThat(row.getPropertyNames()).containsExactlyInAnyOrder("a", "m");
      }
    }

    @Test
    void returnStarSeesAWithProjectedAlias() {
      try (final ResultSet rs = database.query("opencypher", "WITH 1 AS x RETURN *")) {
        assertThat(rs.hasNext()).isTrue();
        assertThat(rs.next().<Number>getProperty("x").intValue()).isEqualTo(1);
      }
    }

    @Test
    void returnStarSeesACallYieldVariable() {
      try (final ResultSet rs = database.query("opencypher", "CALL db.labels() YIELD label RETURN *")) {
        assertThat(rs.hasNext()).isTrue();
        assertThat(rs.next().getPropertyNames()).containsExactly("label");
      }
    }

    @Test
    void returnStarWithNothingInScopeIsStillRejected() {
      assertThatThrownBy(() -> database.query("opencypher", "RETURN *").close())
          .isInstanceOf(CommandParsingException.class)
          .hasMessageContaining("NoVariablesInScope");
    }

    @Test
    void returnStarInsideACallSubqueryBodyStillFollowsTheSameRule() {
      assertThatCode(() -> database.query("opencypher", "CALL { MATCH (n:P) WITH n CALL { MATCH (m:P) RETURN m } "
          + "RETURN * } RETURN *").close()).doesNotThrowAnyException();
    }
  }

  /**
   * Issue #6541: same class of bug as #5444 ({@link CypherReturnStarTest.Issue5444ReturnStarInternalVariables}), but for
   * {@code WITH *} instead of {@code RETURN *}. The executor binds anonymous pattern elements to
   * generated variables ({@code   __anon0}, ...) that a query never named; {@code WithStep}'s
   * {@code WITH *} branch forwards them unfiltered, and its {@code DISTINCT} key-building loop counted
   * them too, so two rows that only differ by such a hidden binding wrongly stayed distinct.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class Issue6541WithDistinctStarInternalVariables {
    private static final String DATABASE_PATH = "./target/databases/issue-6541-with-distinct-star";

    private Database database;

    @BeforeEach
    void setUp() {
      database = new DatabaseFactory(DATABASE_PATH).create();
      database.getSchema().createVertexType("Node").createProperty("id", Type.STRING);
      database.getSchema().createEdgeType("LINK");

      database.transaction(() -> {
        final MutableVertex hub = database.newVertex("Node").set("id", "hub").save();
        for (final String id : List.of("a", "b")) {
          final MutableVertex leaf = database.newVertex("Node").set("id", id).save();
          leaf.newEdge("LINK", hub, true, (Object[]) null).save();
        }
      });
    }

    @AfterEach
    void tearDown() {
      if (database != null)
        database.drop();
    }

    /**
     * The anonymous source node differs between the two matched paths, but only {@code hub} is ever
     * returned: {@code WITH DISTINCT *} must collapse the two rows to one, the same way
     * {@code RETURN DISTINCT *} already does for #5444.
     */
    @Test
    void withDistinctStarIgnoresTheHiddenVariables() {
      final List<String> ids = new ArrayList<>();
      try (ResultSet resultSet = database.query("opencypher",
          "MATCH (:Node)-[:LINK]->(hub:Node) WHERE hub.id = 'hub' WITH DISTINCT * RETURN hub.id AS id")) {
        while (resultSet.hasNext())
          ids.add(resultSet.next().getProperty("id"));
      }
      assertThat(ids).containsExactly("hub");
    }

    /**
     * {@code WITH *} still forwards every in-scope variable downstream (only the DISTINCT key ignores
     * the internal ones), so a plain, non-distinct {@code WITH *} keeps behaving exactly as before.
     */
    @Test
    void withStarStillForwardsNamedVariables() {
      try (ResultSet resultSet = database.query("opencypher",
          "MATCH (hub:Node) WHERE hub.id = 'hub' WITH * RETURN hub.id AS id")) {
        assertThat(resultSet.hasNext()).isTrue();
        assertThat(resultSet.next().<String>getProperty("id")).isEqualTo("hub");
      }
    }
  }

  /**
   * Issue #11543: a wire protocol announces the columns of a zero-row result from the statement, since there is no row to read
   * them from (issue #11386). Two shapes declare their columns somewhere other than in RETURN items: {@code RETURN *}, whose
   * columns are the variables in scope at the RETURN, and a standalone {@code CALL ... YIELD} (or a {@code CALL} with no YIELD,
   * or {@code YIELD *}), whose columns are the yielded fields. Both used to declare nothing, so a zero-row result of them
   * announced no column at all.
   * <p>
   * Every shape is checked against the keys of a row the same statement answers when it does match, so the columns a zero-row
   * result announces are the ones a non-empty result of it carries, in the same order.
   */
  @Nested
  class Issue11543DeclaredColumnsOfStarAndCall extends TestHelper {

    @Override
    protected void beginTest() {
      database.transaction(() -> {
        database.getSchema().createVertexType("A");
        database.getSchema().createVertexType("B");
        database.getSchema().createEdgeType("R");
        database.command("opencypher", "CREATE (:A {i: 1})-[:R]->(:B {j: 2})");
      });
    }

    @ParameterizedTest
    @ValueSource(strings = {
        "MATCH (n:A) RETURN *",
        "MATCH (z:A)-[r:R]->(b:B) RETURN *",
        "MATCH (z)-[r]->(b:B {j: 2}) RETURN *",
        "MATCH (z:A), (b:B) RETURN *",
        "MATCH (z:A) WITH z, 1 AS a RETURN *",
        "MATCH (z:A) WITH z.i AS i RETURN *",
        "MATCH p = (z:A)-->() RETURN *",
        "MATCH (z:A)-->() RETURN *",
        "UNWIND [1] AS y MATCH (z:A) RETURN *",
        "UNWIND [1, 2] AS x RETURN *",
        "MATCH (z:A) WITH * MATCH (b:B) RETURN *",
        "MATCH (z:A) CALL { WITH z RETURN 5 AS k } RETURN *",
        "MATCH (z:A) OPTIONAL MATCH (z)-[q:X]->(m) RETURN *",
        "MATCH (z:A) RETURN * ORDER BY z.i LIMIT 1",
        "MATCH (z:A) FOREACH (x IN [1] | CREATE (:B {j: x})) RETURN *",
        "MATCH (z:A) WITH DISTINCT * RETURN *",
        "MATCH (z:A) WITH * OPTIONAL MATCH (z)-[r:R]->(b:B) RETURN *",
        "MATCH (z:A) MATCH (z)-[r:R]->(b:B) RETURN *",
        "CREATE (c:A {i: 3}) RETURN *",
        "MERGE (c:A {i: 1}) RETURN *",
        "MATCH (n:A) RETURN * UNION MATCH (n:B) RETURN *",
        "CALL db.labels() YIELD label AS l",
        "CALL db.labels() YIELD label",
        "CALL db.labels() YIELD label WHERE label = 'A'",
        "CALL db.labels() YIELD *",
        "CALL db.labels()",
        "CALL db.labels() YIELD label MATCH (n:A) RETURN *"
    })
    void theDeclaredColumnsAreTheKeysOfARowOfTheStatement(final String query) {
      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher", query)) {
          assertThat(rs.hasNext()).as("the control statement answers a row: %s", query).isTrue();
          assertThat(declaredColumns(query)).as(query).isEqualTo(new ArrayList<>(rs.next().getPropertyNames()));
        }
      });
    }

    /**
     * A pattern walked from an end bound by an earlier clause binds its elements in the plan's direction ({@code b} then
     * {@code r} then {@code z}), not in the written one. The columns of {@code RETURN *} are sorted by name (#11557), so the
     * rows and the declared columns agree on the order too.
     */
    @Test
    void aPatternWalkedFromABoundEndDeclaresTheSameNames() {
      final String query = "MATCH (b:B) MATCH (z:A)-[r:R]->(b) RETURN *";
      try (final ResultSet rs = database.query("opencypher", query)) {
        assertThat(declaredColumns(query)).isEqualTo(new ArrayList<>(rs.next().getPropertyNames()));
      }
    }

    @Test
    void aZeroRowReturnStarDeclaresTheVariablesInScope() {
      assertThat(declaredColumns("MATCH (n:Missing) RETURN *")).containsExactly("n");
      assertThat(declaredColumns("MATCH (a:A)-[r:R]->(b:B) WHERE a.i > 100 RETURN *")).containsExactly("a", "b", "r");
      assertThat(declaredColumns("MATCH (a:A) WHERE a.i > 100 WITH a, a.i AS i RETURN *")).containsExactly("a", "i");
      assertThat(declaredColumns("MATCH (a:A) WHERE a.i > 100 WITH a.i AS i RETURN *")).containsExactly("i");
      assertThat(declaredColumns("EXPLAIN MATCH (n:Missing) RETURN *")).containsExactly("n");
      assertThat(declaredColumns("PROFILE MATCH (n:Missing) RETURN *")).containsExactly("n");
    }

    @Test
    void aZeroRowCallDeclaresItsYieldedFields() {
      assertThat(declaredColumns("CALL db.labels() YIELD label WHERE label = 'Missing'")).containsExactly("label");
      assertThat(declaredColumns("CALL db.labels() YIELD label AS l WHERE l = 'Missing'")).containsExactly("l");
      assertThat(declaredColumns("CALL algo.wcc() YIELD componentId")).containsExactly("componentId");
      assertThat(declaredColumns("CALL algo.wcc()")).containsExactly("node", "componentId");
      assertThat(declaredColumns("CALL algo.wcc() YIELD *")).containsExactly("node", "componentId");
    }

    /** A CALL whose procedure is not one the engine knows still declares what it explicitly yields, and nothing otherwise. */
    @Test
    void anUnknownProcedureDeclaresOnlyItsExplicitYield() {
      assertThat(declaredColumns("CALL my.unknown() YIELD a, b AS c")).containsExactly("a", "c");
      assertThat(declaredColumns("CALL my.unknown()")).isNull();
    }

    /** A statement with neither a RETURN nor a trailing CALL still declares nothing: it answers no rows. */
    @Test
    void aWriteWithoutReturnDeclaresNoColumns() {
      assertThat(declaredColumns("CREATE (:A {i: 99})")).isNull();
      assertThat(declaredColumns("MATCH (n:A) SET n.x = 1")).isNull();
    }

    private List<String> declaredColumns(final String query) {
      return OpenCypherQueryEngine.declaredColumns((DatabaseInternal) database, query);
    }
  }

  /**
   * Issue #11556: a RETURN that mixes the star with explicit items ({@code RETURN *, z.i AS i}) answered only the variables
   * in scope, and silently dropped every item written after the star. {@code WITH *, expr AS alias} already kept both.
   */
  @Nested
  class Issue11556ReturnStarWithExplicitItems extends TestHelper {

    @Override
    protected void beginTest() {
      database.transaction(() -> {
        database.getSchema().createVertexType("A");
        database.getSchema().createVertexType("B");
        database.getSchema().createEdgeType("R");
        database.command("opencypher", "CREATE (:A {i: 1})-[:R]->(:B {j: 2})");
        database.command("opencypher", "CREATE (:A {i: 2})");
        database.command("opencypher", "CREATE (:A {i: 2})");
      });
    }

    @Test
    void theItemAfterTheStarIsAColumnOfEveryRow() {
      final List<Result> rows = rows("MATCH (z:A) RETURN *, z.i AS i ORDER BY i");
      assertThat(rows).hasSize(3);
      for (final Result row : rows) {
        assertThat(row.getPropertyNames()).containsExactly("z", "i");
        assertThat(row.<Integer>getProperty("i")).isEqualTo(row.<Document>getProperty("z").getInteger("i"));
      }
      assertThat(rows.stream().map(r -> r.<Integer>getProperty("i")).toList()).containsExactly(1, 2, 2);
    }

    @Test
    void severalItemsAfterTheStarKeepTheirWrittenOrder() {
      final Result row = single("MATCH (z:A {i: 1})-[r:R]->(b:B) RETURN *, b.j AS j, z.i + b.j AS s");
      assertThat(row.getPropertyNames()).containsExactly("b", "r", "z", "j", "s");
      assertThat(row.<Integer>getProperty("j")).isEqualTo(2);
      assertThat(row.<Number>getProperty("s").longValue()).isEqualTo(3L);
    }

    @Test
    void anUnaliasedItemAfterTheStarIsNamedByItsText() {
      final Result row = single("MATCH (z:A {i: 1}) RETURN *, z.i");
      assertThat(row.getPropertyNames()).containsExactly("z", "z.i");
      assertThat(row.<Integer>getProperty("z.i")).isEqualTo(1);
    }

    @Test
    void anAggregateAfterTheStarGroupsByTheVariablesInScope() {
      final List<Result> rows = rows("MATCH (z:A) WITH z.i AS k RETURN *, count(*) AS c ORDER BY k");
      assertThat(rows).hasSize(2);
      assertThat(rows.get(0).getPropertyNames()).containsExactly("k", "c");
      assertThat(rows.get(0).<Integer>getProperty("k")).isEqualTo(1);
      assertThat(rows.get(0).<Long>getProperty("c")).isEqualTo(1L);
      assertThat(rows.get(1).<Integer>getProperty("k")).isEqualTo(2);
      assertThat(rows.get(1).<Long>getProperty("c")).isEqualTo(2L);
    }

    @Test
    void distinctIsOverTheStarAndTheItems() {
      final List<Result> rows = rows("MATCH (z:A) WITH z.i AS k RETURN DISTINCT *, k * 10 AS t ORDER BY k");
      assertThat(rows).hasSize(2);
      assertThat(rows.get(0).getPropertyNames()).containsExactly("k", "t");
      assertThat(rows.get(0).<Number>getProperty("t").longValue()).isEqualTo(10L);
      assertThat(rows.get(1).<Number>getProperty("t").longValue()).isEqualTo(20L);
    }

    @Test
    void orderByAndLimitCanUseTheItemAfterTheStar() {
      final List<Result> rows = rows("UNWIND [3, 1, 2] AS x RETURN *, x * 10 AS y ORDER BY y DESC LIMIT 2");
      assertThat(rows).hasSize(2);
      assertThat(rows.get(0).getPropertyNames()).containsExactly("x", "y");
      assertThat(rows.get(0).<Number>getProperty("y").longValue()).isEqualTo(30L);
      assertThat(rows.get(1).<Number>getProperty("y").longValue()).isEqualTo(20L);
    }

    @Test
    void aLiteralAfterTheStarOfAWriteIsReturned() {
      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher", "CREATE (c:B {j: 9}) RETURN *, c.j AS j, 'x' AS tag")) {
          final Result row = rs.next();
          assertThat(row.getPropertyNames()).containsExactly("c", "j", "tag");
          assertThat(row.<Integer>getProperty("j")).isEqualTo(9);
          assertThat(row.<String>getProperty("tag")).isEqualTo("x");
        }
      });
    }

    /**
     * A scope the parser cannot read without running (a {@code YIELD *} of a {@code DEFINE FUNCTION}, whose output no signature
     * declares) keeps the star, which the projection resolves against the row instead: the items after it are still columns.
     */
    @Test
    void aStarOverAScopeKnownOnlyAtRunTimeKeepsTheItems() {
      defineTwice();
      final List<Result> rows = commandRows("MATCH (z:A {i: 1}) CALL math.twice(z.i) YIELD * RETURN *, z.i AS i, z.i + 1 AS n");
      assertThat(rows).hasSize(1);
      final Result row = rows.getFirst();
      assertThat(row.getPropertyNames()).containsExactlyInAnyOrder("z", "value", "i", "n");
      assertThat(row.<Number>getProperty("value").longValue()).isEqualTo(2L);
      assertThat(row.<Integer>getProperty("i")).isEqualTo(1);
      assertThat(row.<Number>getProperty("n").longValue()).isEqualTo(2L);
    }

    /** The same unknown scope under DISTINCT: the rows are told apart by the variables and the items. */
    @Test
    void aDistinctStarOverAScopeKnownOnlyAtRunTimeKeepsTheItems() {
      defineTwice();
      final List<Result> rows = commandRows("MATCH (z:A) CALL math.twice(z.i) YIELD * RETURN DISTINCT *, z.i AS i ORDER BY i");
      assertThat(rows).hasSize(3);
      assertThat(rows.getFirst().getPropertyNames()).containsExactlyInAnyOrder("z", "value", "i");
    }

    /** Grouping by keys only known at run time is refused, rather than answered without its grouping keys. */
    @Test
    void anAggregateOverAScopeKnownOnlyAtRunTimeIsRefused() {
      defineTwice();
      assertThatThrownBy(() -> rows("MATCH (z:A) CALL math.twice(z.i) YIELD * RETURN *, count(*) AS c"))
          .isInstanceOf(CommandParsingException.class).hasMessageContaining("RETURN *");
    }

    /**
     * A CALL subquery that itself returns {@code *} has a scope known without running since #11571, so the star expands at
     * parse time and an aggregation groups by its variables.
     */
    @Test
    void anAggregateOverASubqueryReturningStarGroupsByItsScope() {
      final List<Result> rows = rows("MATCH (z:A) CALL { UNWIND [5, 5] AS k RETURN * } RETURN *, count(*) AS c");
      assertThat(rows).hasSize(3);
      for (final Result row : rows) {
        assertThat(row.getPropertyNames()).containsExactly("k", "z", "c");
        assertThat(row.<Number>getProperty("c").longValue()).isEqualTo(2L);
      }
    }

    private void defineTwice() {
      database.command("sql", "DEFINE FUNCTION math.twice \"SELECT :x * 2\" PARAMETERS [x] LANGUAGE sql");
    }

    /** A RETURN *, expr inside a CALL subquery answers its items to the enclosing query too. */
    @Test
    void theItemsAfterTheStarOfASubqueryReachTheEnclosingQuery() {
      final Result row = single("MATCH (z:A {i: 1}) CALL { UNWIND [5] AS k RETURN *, k * 2 AS d } RETURN z.i AS i, k, d");
      assertThat(row.<Number>getProperty("k").longValue()).isEqualTo(5L);
      assertThat(row.<Number>getProperty("d").longValue()).isEqualTo(10L);
    }

    /** Each branch of a UNION expands its own star. */
    @Test
    void eachBranchOfAUnionKeepsItsItems() {
      final List<Result> rows = rows("MATCH (z:A {i: 1}) RETURN *, z.i AS i UNION MATCH (z:B) RETURN *, z.j AS i");
      assertThat(rows).hasSize(2);
      for (final Result row : rows)
        assertThat(row.getPropertyNames()).containsExactly("z", "i");
      assertThat(rows.stream().map(r -> r.<Integer>getProperty("i")).toList()).containsExactlyInAnyOrder(1, 2);
    }

    /** An item named like a variable the star already returns defines that column twice, which Neo4j refuses too. */
    @Test
    void anItemNamedLikeAVariableOfTheStarIsAColumnConflict() {
      assertThatThrownBy(() -> rows("MATCH (z:A) RETURN *, z.i AS z")).isInstanceOf(CommandParsingException.class)
          .hasMessageContaining("ColumnNameConflict").hasMessageContaining("'z'");
      assertThatThrownBy(() -> rows("MATCH (z:A) RETURN *, z")).isInstanceOf(CommandParsingException.class)
          .hasMessageContaining("ColumnNameConflict");
    }

    /** What a zero-row result announces (#11543) is what a row of the same statement carries, item after the star included. */
    @ParameterizedTest
    @ValueSource(strings = {
        "MATCH (z:A {i: 1}) RETURN *, z.i AS i",
        "MATCH (z:A {i: 1})-[r:R]->(b:B) RETURN *, b.j AS j, z.i + b.j AS s",
        "MATCH (z:A {i: 1}) RETURN *, z.i",
        "UNWIND [1] AS x RETURN *, x * 10 AS y",
        "MATCH (z:A) WITH z.i AS k RETURN *, count(*) AS c",
        "MATCH (z:A) WITH z.i AS k RETURN DISTINCT *, k * 10 AS t"
    })
    void theDeclaredColumnsAreTheKeysOfARow(final String query) {
      final List<Result> rows = rows(query);
      assertThat(rows).as("the control statement answers a row: %s", query).isNotEmpty();
      assertThat(OpenCypherQueryEngine.declaredColumns((DatabaseInternal) database, query)).as(query)
          .isEqualTo(new ArrayList<>(rows.getFirst().getPropertyNames()));
    }

    private Result single(final String query) {
      final List<Result> rows = rows(query);
      assertThat(rows).as(query).hasSize(1);
      return rows.getFirst();
    }

    /** A call that may reach a DEFINE FUNCTION body is not idempotent, so it runs as a command. */
    private List<Result> commandRows(final String query) {
      try (final ResultSet rs = database.command("opencypher", query)) {
        final List<Result> rows = new ArrayList<>();
        while (rs.hasNext())
          rows.add(rs.next());
        return rows;
      }
    }

    private List<Result> rows(final String query) {
      try (final ResultSet rs = database.query("opencypher", query)) {
        final List<Result> rows = new ArrayList<>();
        while (rs.hasNext())
          rows.add(rs.next());
        return rows;
      }
    }
  }

  /**
   * Issue #11571, follow-up of #11543: a {@code RETURN *} whose scope runs through a {@code CALL { ... }} subquery that itself
   * returns {@code *} declared no columns, so a zero-row result of it announced {@code fields=[]} over Bolt. The scope walk now
   * follows the subquery's own {@code RETURN *} scope.
   * <p>
   * Every shape is checked against the keys of a row the same statement answers when it does match, so the columns a zero-row
   * result announces are the ones a non-empty result of it carries, in the same order.
   */
  @Nested
  class Issue11571DeclaredColumnsOfSubqueryStar extends TestHelper {

    @Override
    protected void beginTest() {
      database.transaction(() -> {
        database.getSchema().createVertexType("A");
        database.getSchema().createVertexType("B");
        database.getSchema().createEdgeType("R");
        database.command("opencypher", "CREATE (:A {i: 1})-[:R]->(:B {j: 2})");
      });
    }

    @ParameterizedTest
    @ValueSource(strings = {
        "CALL { MATCH (n:A) RETURN * } RETURN *",
        "CALL { MATCH (n:A)-[r:R]->(m:B) RETURN * } RETURN *",
        "MATCH (z:A) CALL { MATCH (b:B) RETURN * } RETURN *",
        "MATCH (z:A) CALL (z) { MATCH (z)-[r:R]->(b) RETURN * } RETURN *",
        "MATCH (z:A) CALL { WITH z MATCH (z)-[r:R]->(b) RETURN * } RETURN *",
        "MATCH (z:A) CALL (*) { MATCH (z)-[r:R]->(b) RETURN * } RETURN *",
        "MATCH (z:A) CALL { WITH * MATCH (z)-[r:R]->(b) RETURN * } RETURN *",
        "MATCH (z:A) CALL (z) { WITH z MATCH (b:B) WITH b RETURN * } RETURN *",
        "CALL { MATCH (n:A) RETURN *, 1 AS one } RETURN *",
        "CALL { CALL { MATCH (n:A) RETURN * } RETURN * } RETURN *",
        "CALL { MATCH (n:A) RETURN * UNION MATCH (n:B) RETURN * } RETURN *",
        "CALL { CALL db.labels() YIELD * RETURN * } RETURN *",
        "CALL { MATCH (n:A) RETURN * } WITH * MATCH (b:B) RETURN *",
        "CALL { MATCH (n:A) RETURN * } RETURN *, 2 AS two"
    })
    void theDeclaredColumnsAreTheKeysOfARowOfTheStatement(final String query) {
      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher", query)) {
          assertThat(rs.hasNext()).as("the control statement answers a row: %s", query).isTrue();
          assertThat(declaredColumns(query)).as(query).isEqualTo(new ArrayList<>(rs.next().getPropertyNames()));
        }
      });
    }

    /** The reported shape: a zero-row {@code RETURN *} through a subquery returning {@code *}. */
    @Test
    void aZeroRowReturnStarThroughASubqueryStarDeclaresTheSubqueryVariables() {
      assertThat(declaredColumns("CALL { MATCH (n:Missing) RETURN * } RETURN *")).containsExactly("n");
      assertThat(declaredColumns("MATCH (z:A) WHERE z.i > 100 CALL { MATCH (b:B) RETURN * } RETURN *")).containsExactly("b", "z");
      assertThat(declaredColumns("MATCH (z:A) CALL (z) { MATCH (z)-[r:R]->(b:Missing) RETURN * } RETURN *"))
          .containsExactly("b", "r", "z");
      assertThat(declaredColumns("PROFILE CALL { MATCH (n:Missing) RETURN * } RETURN *")).containsExactly("n");
    }

    /**
     * An OPTIONAL CALL declares the columns its body returns, as Neo4j binds them to null when the body matches nothing. The null
     * row the executor produces carries them too since #11632 ({@link Issue11632OptionalCallNullColumns}).
     */
    @Test
    void anOptionalSubqueryStarDeclaresTheBodyColumns() {
      assertThat(declaredColumns("MATCH (z:A) OPTIONAL CALL (z) { MATCH (z)-[r:X]->(b) RETURN * } RETURN *"))
          .containsExactly("b", "r", "z");
    }

    /**
     * A subquery returning {@code *} through a CALL of a procedure with no static signature still declares nothing: its columns
     * are not known before it runs.
     */
    @Test
    void aSubqueryStarOverAnUnknownProcedureStillDeclaresNothing() {
      assertThat(declaredColumns("CALL { MATCH (n:A) CALL my.unknown() YIELD * RETURN * } RETURN *")).isNull();
      assertThat(declaredColumns("CALL my.unknown() YIELD *")).isNull();
    }

    private List<String> declaredColumns(final String query) {
      return OpenCypherQueryEngine.declaredColumns((DatabaseInternal) database, query);
    }
  }

  /**
   * Issue #11775: the UNION (and conditional query) column check compared the texts of the RETURN items, so {@code RETURN *}
   * was the single column {@code "*"}. Two branches that both {@code RETURN *} over different variables were accepted with
   * rows that do not match the announced columns, and a {@code RETURN *} next to a branch naming the same columns explicitly
   * was refused. The check now reads the columns each branch answers, with {@code *} expanded to the variables in scope.
   */
  @Nested
  class Issue11775UnionColumnsOfStar extends TestHelper {

    @Override
    protected void beginTest() {
      database.transaction(() -> {
        database.getSchema().createVertexType("P");
        database.command("opencypher", "CREATE (:P {v: 1, name: 'a'}), (:P {v: 2, name: 'b'})");
      });
    }

    @ParameterizedTest
    @ValueSource(strings = {
        "MATCH (n:P) WITH n.v AS x RETURN * UNION MATCH (n:P) WITH n.name AS y RETURN *",
        "MATCH (n:P) WITH n.v AS x RETURN * UNION ALL MATCH (n:P) WITH n.name AS y RETURN *",
        "MATCH (n:P) WITH n.v AS x RETURN *, 1 AS k UNION ALL MATCH (n:P) WITH n.name AS y RETURN *, 1 AS k",
        "MATCH (n:P) WITH n.v AS x RETURN * UNION RETURN 1 AS y",
        "RETURN 1 AS y UNION MATCH (n:P) WITH n.v AS x RETURN *",
        "MATCH (n:P) WITH n.v AS v, n.name AS w RETURN * UNION RETURN 1 AS v",
        "MATCH (n:P) WITH n.v AS v RETURN * UNION RETURN 1 AS v, 2 AS w",
    })
    void branchesAnsweringDifferentColumnsAreRefused(final String query) {
      assertThatThrownBy(() -> rows(query))
          .isInstanceOf(CommandParsingException.class)
          .hasMessageContaining("DifferentColumnsInUnion");
    }

    @Test
    void branchesAnsweringDifferentColumnsInASubqueryBodyAreRefused() {
      assertThatThrownBy(() -> rows("CALL { MATCH (n:P) WITH n.v AS x RETURN * UNION MATCH (n:P) WITH n.name AS y RETURN * } RETURN 1 AS one"))
          .isInstanceOf(CommandParsingException.class)
          .hasMessageContaining("DifferentColumnsInUnion");
    }

    @Test
    void aStarAndTheSameColumnsNamedExplicitlyAreOneColumnSet() {
      final List<Result> result = rows("MATCH (n:P) WITH n.v AS v RETURN * UNION RETURN 1 AS v");
      // UNION (not ALL) deduplicates across the branches: they answer the same column
      assertThat(result).hasSize(2);
      for (final Result row : result)
        assertThat(row.getPropertyNames()).containsExactly("v");
      assertThat(result.stream().map(r -> r.<Number>getProperty("v").intValue()).sorted().toList()).containsExactly(1, 2);
      assertThat(declaredColumns("MATCH (n:P) WITH n.v AS v RETURN * UNION RETURN 1 AS v")).containsExactly("v");
    }

    @Test
    void aStarWithItemsAndTheSameColumnsNamedExplicitlyAreOneColumnSet() {
      final List<Result> result = rows("MATCH (n:P) WITH n.v AS v RETURN *, v + 1 AS u UNION RETURN 1 AS v, 2 AS u");
      assertThat(result).hasSize(2);
      for (final Result row : result) {
        assertThat(row.getPropertyNames()).containsExactly("v", "u");
        assertThat(row.<Number>getProperty("u").intValue()).isEqualTo(row.<Number>getProperty("v").intValue() + 1);
      }
    }

    @Test
    void unionAllOfAStarWithItemsAndTheSameColumnsNamedExplicitly() {
      final List<Result> result = rows("MATCH (n:P) WITH n.v AS v RETURN *, 1 AS k UNION ALL MATCH (n:P) WITH n.v AS v RETURN v, 1 AS k");
      assertThat(result).hasSize(4);
      for (final Result row : result)
        assertThat(row.getPropertyNames()).containsExactly("v", "k");
    }

    @Test
    void aStarAndTheSameColumnsNamedExplicitlyInASubqueryBody() {
      final List<Result> result = rows("CALL { MATCH (n:P) WITH n.v AS v RETURN * UNION RETURN 3 AS v } RETURN v ORDER BY v");
      assertThat(result.stream().map(r -> r.<Number>getProperty("v").intValue()).toList()).containsExactly(1, 2, 3);
    }

    @Test
    void controlBothBranchesStarOverTheSameVariables() {
      final List<Result> result = rows("MATCH (n:P) WITH n.v AS v RETURN *, v + 1 AS u UNION MATCH (n:P) WITH n.v AS v RETURN *, v + 1 AS u");
      assertThat(result).hasSize(2);
      for (final Result row : result)
        assertThat(row.getPropertyNames()).containsExactly("v", "u");
    }

    @Test
    void conditionalBranchesAnsweringDifferentColumnsAreRefused() {
      assertThatThrownBy(() -> rows("WHEN true THEN MATCH (n:P) WITH n.v AS x RETURN * ELSE MATCH (n:P) WITH n.name AS y RETURN *"))
          .isInstanceOf(CommandParsingException.class)
          .hasMessageContaining("DifferentColumnsInConditionalQuery");
    }

    @Test
    void conditionalBranchesWithAStarAndTheSameColumnsNamedExplicitly() {
      final List<Result> result = rows("WHEN true THEN MATCH (n:P) WITH n.v AS v RETURN * ELSE RETURN 1 AS v");
      assertThat(result).hasSize(2);
      for (final Result row : result)
        assertThat(row.getPropertyNames()).containsExactly("v");
      assertThat(rows("WHEN false THEN MATCH (n:P) WITH n.v AS v RETURN * ELSE RETURN 1 AS v")).hasSize(1);
    }

    @Test
    void conditionalBranchesWithAStarWithItemsAndTheSameColumnsNamedExplicitly() {
      final List<Result> result = rows("WHEN true THEN MATCH (n:P) WITH n.v AS v RETURN *, v + 1 AS u ELSE RETURN 1 AS v, 2 AS u");
      assertThat(result).hasSize(2);
      for (final Result row : result) {
        assertThat(row.getPropertyNames()).containsExactly("v", "u");
        assertThat(row.<Number>getProperty("u").intValue()).isEqualTo(row.<Number>getProperty("v").intValue() + 1);
      }
    }

    private List<Result> rows(final String query) {
      final List<Result> result = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher", query)) {
        while (rs.hasNext())
          result.add(rs.next());
      }
      return result;
    }

    private List<String> declaredColumns(final String query) {
      return OpenCypherQueryEngine.declaredColumns((DatabaseInternal) database, query);
    }
  }

  /**
   * Issue #11632: an {@code OPTIONAL CALL { ... }} whose body answered no row for an outer row passed the outer row on unchanged,
   * so the columns the body returns were missing from it instead of bound to null, and a {@code RETURN *} after it answered fewer
   * keys than the columns the same statement declares for a zero-row result ({@code declaredColumns}, which Bolt announces).
   * <p>
   * Every path that produces such a row is driven: the streamed body of a read-only statement, the collected body of a statement
   * that writes, the batch of {@code IN TRANSACTIONS} that committed with no inner row, and the batch that did not commit under
   * {@code ON ERROR CONTINUE}.
   */
  @Nested
  class Issue11632OptionalCallNullColumns extends TestHelper {

    @Override
    protected void beginTest() {
      database.transaction(() -> {
        database.getSchema().createVertexType("A");
        database.getSchema().createVertexType("B");
        database.getSchema().createEdgeType("X");
        database.command("opencypher", "CREATE (:A {i: 1})");
      });
    }

    /** The reported shape: an explicit RETURN in the body. */
    @Test
    void theReturnedItemIsBoundToNull() {
      final Result row = single("MATCH (z:A) OPTIONAL CALL (z) { MATCH (z)-[r:X]->(b) RETURN r } RETURN *");
      assertThat(new ArrayList<>(row.getPropertyNames())).containsExactly("r", "z");
      assertThat(row.hasProperty("r")).isTrue();
      assertThat(row.<Object>getProperty("r")).isNull();
      assertThat(row.<Object>getProperty("z")).isInstanceOf(Vertex.class);
    }

    /** A RETURN * in the body: the body's scope at its RETURN, the imported outer variable keeping its outer value. */
    @Test
    void theBodyStarScopeIsBoundToNull() {
      final Result row = single("MATCH (z:A) OPTIONAL CALL (z) { MATCH (z)-[r:X]->(b) RETURN * } RETURN *");
      assertThat(new ArrayList<>(row.getPropertyNames())).containsExactly("b", "r", "z");
      assertThat(row.<Object>getProperty("z")).isInstanceOf(Vertex.class);
      assertThat(row.<Object>getProperty("r")).isNull();
      assertThat(row.<Object>getProperty("b")).isNull();
    }

    /** Each shape against the columns the statement declares, which are what a zero-row result of it announces over Bolt. */
    @ParameterizedTest
    @ValueSource(strings = {
        // read-only: the body is streamed
        "MATCH (z:A) OPTIONAL CALL (z) { MATCH (z)-[r:X]->(b) RETURN r } RETURN *",
        "MATCH (z:A) OPTIONAL CALL (z) { MATCH (z)-[r:X]->(b) RETURN * } RETURN *",
        "MATCH (z:A) OPTIONAL CALL (z) { MATCH (z)-[r:X]->(b) RETURN b.k AS k, r } RETURN *",
        "MATCH (z:A) OPTIONAL CALL (z) { MATCH (z)-[r:X]->(b) RETURN *, 1 AS one } RETURN *",
        "MATCH (z:A) OPTIONAL CALL { WITH z MATCH (z)-[r:X]->(b) RETURN b } RETURN *",
        "MATCH (z:A) OPTIONAL CALL (z) { MATCH (z)-[:X]->(b) RETURN b AS n UNION MATCH (n:B) RETURN n } RETURN *",
        // the statement writes: the body is collected
        "MATCH (z:A) OPTIONAL CALL (z) { MATCH (z)-[r:X]->(b) RETURN r } SET z.seen = true RETURN *",
        "MATCH (z:A) OPTIONAL CALL (z) { MATCH (z)-[r:X]->(b) RETURN * } SET z.seen = true RETURN *",
        // IN TRANSACTIONS, the batch committed with no inner row
        "MATCH (z:A) OPTIONAL CALL (z) { MATCH (z)-[r:X]->(b) RETURN * } IN TRANSACTIONS RETURN *",
        "MATCH (z:A) OPTIONAL CALL (z) { MATCH (z)-[r:X]->(b) RETURN r } IN TRANSACTIONS RETURN *"
    })
    void theRowCarriesTheDeclaredColumns(final String query) {
      final List<String> declared = OpenCypherQueryEngine.declaredColumns((DatabaseInternal) database, query);
      assertThat(declared).as(query).isNotNull();
      final Result row = single(query);
      assertThat(new ArrayList<>(row.getPropertyNames())).as(query).isEqualTo(declared);
      for (final String column : declared)
        if (!column.equals("z"))
          assertThat(row.<Object>getProperty(column)).as(query + " / " + column).isNull();
    }

    /** IN TRANSACTIONS with REPORT STATUS: the body's columns are null next to the status, the outer RETURN * sorting them by name (#11557). */
    @Test
    void aCommittedBatchWithNoInnerRowBindsTheBodyColumnsNextToTheStatus() {
      final Result row = single(
          "MATCH (z:A) OPTIONAL CALL (z) { MATCH (z)-[r:X]->(b) RETURN * } IN TRANSACTIONS ON ERROR CONTINUE "
          + "REPORT STATUS AS s RETURN *");
      assertThat(new ArrayList<>(row.getPropertyNames())).containsExactly("b", "r", "s", "z");
      assertThat(row.<Object>getProperty("r")).isNull();
      assertThat(row.<Object>getProperty("b")).isNull();
      assertThat(row.<Object>getProperty("s")).isNotNull();
    }

    /**
     * A batch that did not commit under ON ERROR CONTINUE binds what the body returns to null (#11595) - the explicit items only,
     * before this fix, so a body returning {@code *} left its columns out exactly as the OPTIONAL CALL did.
     */
    @Test
    void anUncommittedBatchBindsTheBodyStarScopeToNull() {
      database.transaction(() -> {
        database.command("sql", "CREATE PROPERTY B.k INTEGER");
        database.command("sql", "CREATE INDEX ON B (k) UNIQUE");
        database.command("opencypher", "CREATE (:B {k: 1})");
      });
      final Result row = single("UNWIND [1] AS i CALL (i) { CREATE (b:B {k: i}) RETURN * } IN TRANSACTIONS ON ERROR CONTINUE "
          + "RETURN *");
      assertThat(new ArrayList<>(row.getPropertyNames())).containsExactly("b", "i");
      assertThat(row.<Number>getProperty("i").intValue()).isEqualTo(1);
      assertThat(row.<Object>getProperty("b")).isNull();
    }

    private Result single(final String query) {
      try (final ResultSet rs = database.command("opencypher", query)) {
        assertThat(rs.hasNext()).as("one row: %s", query).isTrue();
        final Result row = rs.next();
        assertThat(rs.hasNext()).as("only one row: %s", query).isFalse();
        return row;
      }
    }
  }

  /**
   * Issue #11557: Neo4j answers the columns of {@code RETURN *} sorted by variable name; ArcadeDB answered them in the order the
   * plan bound them, which for a pattern walked from a bound end differs from the written order. The variables a star stands
   * for are now sorted, in the rows and in the columns a zero-row result declares (#11543), and the explicit items written
   * after the star follow them in their written order, as Neo4j's star expansion does.
   */
  @Nested
  class Issue11557ReturnStarColumnsSortedByName extends TestHelper {

    @Override
    protected void beginTest() {
      database.transaction(() -> {
        database.getSchema().createVertexType("A");
        database.getSchema().createVertexType("B");
        database.getSchema().createEdgeType("R");
        database.command("opencypher", "CREATE (:A {i: 1})-[:R]->(:B {j: 2})");
      });
    }

    @Test
    void aPatternReturnsItsVariablesSortedByName() {
      assertThat(single("MATCH (z:A)-[r:R]->(b:B) RETURN *").getPropertyNames()).containsExactly("b", "r", "z");
      assertThat(single("UNWIND [1] AS y MATCH (z:A) RETURN *").getPropertyNames()).containsExactly("y", "z");
      assertThat(single("MATCH (z:A) WITH z, z.i AS a RETURN *").getPropertyNames()).containsExactly("a", "z");
    }

    @Test
    void theNamesAreSortedByTheirCharacters() {
      assertThat(single("UNWIND [1] AS b UNWIND [2] AS A UNWIND [3] AS a UNWIND [4] AS a2 RETURN *").getPropertyNames())
          .containsExactly("A", "a", "a2", "b");
    }

    /** The order the plan walks a pattern in no longer shows: the rows and the declared columns are both sorted. */
    @Test
    void aPatternWalkedFromABoundEndAnswersTheSameOrderItDeclares() {
      final String query = "MATCH (b:B) MATCH (z:A)-[r:R]->(b) RETURN *";
      assertThat(single(query).getPropertyNames()).containsExactly("b", "r", "z");
      assertThat(declaredColumns(query)).containsExactly("b", "r", "z");
    }

    @Test
    void aZeroRowReturnStarDeclaresItsVariablesSortedByName() {
      assertThat(declaredColumns("MATCH (z:A)-[r:R]->(b:B) WHERE z.i > 100 RETURN *")).containsExactly("b", "r", "z");
      assertThat(declaredColumns("UNWIND [] AS y MATCH (z:A) RETURN *")).containsExactly("y", "z");
      assertThat(declaredColumns("MATCH (z:A) WHERE z.i > 100 CALL { MATCH (b:B) RETURN * } RETURN *")).containsExactly("b", "z");
    }

    /** The star's variables come first, sorted; the items after the star follow in their written order. */
    @Test
    void theItemsAfterTheStarFollowItsSortedVariables() {
      final String query = "MATCH (z:A {i: 1})-[r:R]->(b:B) RETURN *, z.i + b.j AS s, b.j AS j";
      assertThat(single(query).getPropertyNames()).containsExactly("b", "r", "z", "s", "j");
      assertThat(declaredColumns(query)).containsExactly("b", "r", "z", "s", "j");
    }

    @Test
    void anAggregateAfterTheStarGroupsBySortedKeys() {
      final Result row = single("MATCH (z:A) WITH z.i AS k, 1 AS a RETURN *, count(*) AS c");
      assertThat(row.getPropertyNames()).containsExactly("a", "k", "c");
      assertThat(row.<Number>getProperty("c").longValue()).isEqualTo(1L);
    }

    @Test
    void aSubqueryReturningStarJoinsTheSortedColumns() {
      final String query = "MATCH (z:A) CALL { UNWIND [5] AS k RETURN * } RETURN *";
      assertThat(single(query).getPropertyNames()).containsExactly("k", "z");
      assertThat(declaredColumns(query)).containsExactly("k", "z");
    }

    /**
     * A scope only known at run time (the {@code YIELD *} of a {@code DEFINE FUNCTION}) is sorted by the projection itself, the
     * star's variables before the items written after it.
     */
    @Test
    void aStarOverAScopeKnownOnlyAtRunTimeIsSortedToo() {
      database.command("sql", "DEFINE FUNCTION math.twice \"SELECT :x * 2\" PARAMETERS [x] LANGUAGE sql");
      assertThat(commandSingle("MATCH (z:A) CALL math.twice(z.i) YIELD * RETURN *").getPropertyNames())
          .containsExactly("value", "z");
      assertThat(commandSingle("MATCH (z:A) CALL math.twice(z.i) YIELD * RETURN *, z.i + 1 AS n, z.i AS i").getPropertyNames())
          .containsExactly("value", "z", "n", "i");
      assertThat(commandSingle("MATCH (z:A) CALL math.twice(z.i) YIELD * RETURN DISTINCT *, z.i AS i").getPropertyNames())
          .containsExactly("value", "z", "i");
    }

    /**
     * Two branches binding the same names in different orders answer the same sorted columns, so the UNION is one column set,
     * as it is in Neo4j (before, {@code [a, r, b]} and {@code [b, r, a]} were refused as different columns).
     */
    @Test
    void branchesBindingTheSameNamesInDifferentOrdersAreOneColumnSet() {
      final String query = "MATCH (a:A)-[r:R]->(b:B) RETURN * UNION ALL MATCH (b:B)<-[r:R]-(a:A) RETURN *";
      final List<Result> rows = rows(query);
      assertThat(rows).hasSize(2);
      for (final Result row : rows)
        assertThat(row.getPropertyNames()).containsExactly("a", "b", "r");
      assertThat(declaredColumns(query)).containsExactly("a", "b", "r");
    }

    private Result single(final String query) {
      final List<Result> rows = rows(query);
      assertThat(rows).as(query).hasSize(1);
      return rows.getFirst();
    }

    private Result commandSingle(final String query) {
      try (final ResultSet rs = database.command("opencypher", query)) {
        assertThat(rs.hasNext()).as(query).isTrue();
        final Result row = rs.next();
        assertThat(rs.hasNext()).as(query).isFalse();
        return row;
      }
    }

    private List<Result> rows(final String query) {
      final List<Result> result = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher", query)) {
        while (rs.hasNext())
          result.add(rs.next());
      }
      return result;
    }

    private List<String> declaredColumns(final String query) {
      return OpenCypherQueryEngine.declaredColumns((DatabaseInternal) database, query);
    }
  }

  /**
   * Issue #13879: the star of an aggregating WITH ({@code WITH *, count(*) AS c}) was kept as an item named {@code *}, which the
   * aggregation grouped by as a variable that is always null, so the WITH answered one row for its whole input. It stands for
   * the variables in scope, which are the grouping keys, as the star of {@code RETURN *, count(*)} already did (#11556).
   */
  @Nested
  class Issue13879WithStarAggregation extends TestHelper {

    @Override
    protected void beginTest() {
      database.transaction(() -> {
        database.getSchema().createVertexType("WithStar");
        database.command("opencypher", "CREATE (:WithStar {k: 1}), (:WithStar {k: 2}), (:WithStar {k: 3})");
      });
    }

    @Test
    void countGroupsByTheVariablesInScope() {
      assertThat(pairs("MATCH (b:WithStar) WITH *, count(*) AS c RETURN b.k AS k, c ORDER BY k", "k", "c"))
          .containsExactly(List.of(1L, 1L), List.of(2L, 1L), List.of(3L, 1L));
    }

    @Test
    void sumAndCollectGroupByTheVariablesInScope() {
      assertThat(pairs("MATCH (b:WithStar) WITH *, sum(b.k) AS s RETURN b.k AS k, s ORDER BY k", "k", "s"))
          .containsExactly(List.of(1L, 1L), List.of(2L, 2L), List.of(3L, 3L));
      assertThat(pairs("MATCH (b:WithStar) WITH *, collect(b.k) AS l RETURN b.k AS k, size(l) AS n ORDER BY k", "k", "n"))
          .containsExactly(List.of(1L, 1L), List.of(2L, 1L), List.of(3L, 1L));
    }

    @Test
    void aWhereAfterTheAggregatingWithSeesTheGroups() {
      assertThat(pairs("MATCH (b:WithStar) WITH *, count(*) AS c WHERE c > 0 RETURN b.k AS k, c ORDER BY k", "k", "c"))
          .containsExactly(List.of(1L, 1L), List.of(2L, 1L), List.of(3L, 1L));
    }

    @Test
    void theStarAfterAProjectionStandsForWhatTheProjectionKept() {
      assertThat(pairs("MATCH (b:WithStar) WITH b.k AS x WITH *, count(*) AS c RETURN x, c ORDER BY x", "x", "c"))
          .containsExactly(List.of(1L, 1L), List.of(2L, 1L), List.of(3L, 1L));
    }

    @Test
    void twoBoundVariablesAreTwoGroupingKeys() {
      final List<Result> rows = rows("MATCH (a:WithStar), (b:WithStar) WITH *, count(*) AS c RETURN a.k AS a, b.k AS b, c ORDER BY a, b");
      assertThat(rows).hasSize(9);
      assertThat(rows.getFirst().<Number>getProperty("a").longValue()).isEqualTo(1L);
      assertThat(rows.getFirst().<Number>getProperty("b").longValue()).isEqualTo(1L);
      assertThat(rows).allSatisfy(row -> assertThat(row.<Number>getProperty("c").longValue()).isEqualTo(1L));
    }

    @Test
    void aScopeWithOnlyAnonymousElementsIsOneGlobalGroup() {
      assertThat(rows("MATCH (:WithStar) WITH *, count(*) AS c RETURN c")).singleElement()
          .satisfies(row -> assertThat(row.<Number>getProperty("c").longValue()).isEqualTo(3L));
    }

    @Test
    void anAliasThatRedefinesAVariableInScopeIsRefused() {
      assertThatThrownBy(() -> rows("MATCH (b:WithStar) WITH *, count(*) AS b RETURN b"))
          .isInstanceOf(CommandParsingException.class).hasMessageContaining("defined more than once");
    }

    @Test
    void aWithStarWithoutAggregateIsUnchanged() {
      assertThat(pairs("MATCH (b:WithStar) WITH *, b.k AS kk RETURN b.k AS k, kk ORDER BY k", "k", "kk"))
          .containsExactly(List.of(1L, 1L), List.of(2L, 2L), List.of(3L, 3L));
    }

    private List<List<Long>> pairs(final String query, final String first, final String second) {
      final List<List<Long>> pairs = new ArrayList<>();
      for (final Result row : rows(query))
        pairs.add(List.of(row.<Number>getProperty(first).longValue(), row.<Number>getProperty(second).longValue()));
      return pairs;
    }

    private List<Result> rows(final String query) {
      final List<Result> result = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher", query)) {
        while (rs.hasNext())
          result.add(rs.next());
      }
      return result;
    }
  }

  // Regression: #13886
  /**
   * Issue #13886: {@code RETURN *} after a quantified path pattern that starts the MATCH was refused as "no variables in scope":
   * the variables of such a pattern are its group variables, which the check did not read. A pattern that binds nothing is still refused.
   */
  @Nested
  class ReturnStarAfterQuantifiedPath extends TestHelper {
    @BeforeEach
    void load() {
      database.transaction(() -> database.command("opencypher", "CREATE (:QA)-[:QX]->(:QB)").close());
    }

    @Test
    void returnStarAnswersTheGroupVariables() {
      assertThat(columns("MATCH ((a:QA)-[:QX]->(b:QB)){1,3} RETURN *")).containsExactlyInAnyOrder("a", "b");
    }

    @Test
    void aRelationshipGroupVariableIsInScopeToo() {
      assertThat(columns("MATCH ((:QA)-[r:QX]->(:QB)){1,3} RETURN *")).containsExactly("r");
    }

    @Test
    void theGroupVariablesAreLists() {
      try (final ResultSet rs = database.query("opencypher", "MATCH ((a:QA)-[:QX]->(b:QB)){1,3} RETURN *")) {
        assertThat(rs.hasNext()).isTrue();
        final Result row = rs.next();
        assertThat((List<?>) row.getProperty("a")).hasSize(1);
        assertThat((List<?>) row.getProperty("b")).hasSize(1);
      }
    }

    @Test
    void aPatternThatBindsNothingIsStillRefused() {
      assertThatThrownBy(() -> columns("MATCH (:QA) RETURN *")).isInstanceOf(CommandParsingException.class)
          .hasMessageContaining("no variables in scope");
      assertThatThrownBy(() -> columns("MATCH ((:QA)-[:QX]->(:QB)){1,3} RETURN *")).isInstanceOf(CommandParsingException.class)
          .hasMessageContaining("no variables in scope");
    }

    private Set<String> columns(final String query) {
      try (final ResultSet rs = database.query("opencypher", query)) {
        assertThat(rs.hasNext()).isTrue();
        return new HashSet<>(rs.next().getPropertyNames());
      }
    }
  }

  // Regression: #15829
  /**
   * Issue #15829: {@code WITH DISTINCT *} compares whole rows, so it reads every relationship variable in scope. It was not counted as
   * a read, a relationship nothing else named was left out of the row, and the rows of parallel relationships collapsed into one.
   * The same check missed a relationship that only a {@code MATCH} or the {@code ORDER BY} of a {@code CALL (*)} body reads.
   * <p>
   * The graph: {@code (3)-[:R]->(4)}, {@code (4)-[:S {w: 1}]->(5)}, {@code (4)-[:S {w: 2}]->(5)}, {@code (4)-[:S {w: 3}]->(6)} and
   * {@code (5)-[:T]->(6)}. Every statement answers the same with and without a Graph Analytical View.
   *
   * @author robfrank (ro.franchini@gmail.com)
   */
  @Nested
  class WithDistinctStarOverParallelRelationships extends TestHelper {
    @BeforeEach
    void load() {
      database.command("sqlscript", """
          CREATE VERTEX TYPE A;
          CREATE PROPERTY A.id INTEGER;
          CREATE INDEX ON A (id) UNIQUE;
          CREATE EDGE TYPE R;
          CREATE EDGE TYPE S;
          CREATE EDGE TYPE T;
          """).close();
      database.transaction(() -> database.command("opencypher", """
          CREATE (n3:A {id: 3})-[:R]->(n4:A {id: 4}), (n5:A {id: 5})-[:T]->(n6:A {id: 6}),
                 (n4)-[:S {w: 1}]->(n5), (n4)-[:S {w: 2}]->(n5), (n4)-[:S {w: 3}]->(n6)
          """).close());
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
        // planned as a whole statement
        "MATCH (n:A {id: 4})-[s:S]->(a) WITH DISTINCT * RETURN count(*) AS c | [3]",
        "MATCH (n:A {id: 4})-[s:S]->(a) WITH DISTINCT * RETURN a.id AS c | [5, 5, 6]",
        "MATCH (n:A {id: 4})-[s:S]->(a) WITH DISTINCT *, 1 AS one RETURN count(*) AS c | [3]",
        "MATCH (n:A {id: 4})-[s:S]->(a) WITH DISTINCT * WHERE a.id = 5 RETURN count(*) AS c | [2]",
        "MATCH (n:A {id: 4})-[s:S]->(a) WITH DISTINCT * ORDER BY a.id LIMIT 2 RETURN a.id AS c | [5, 5]",
        "MATCH (n:A {id: 4})-[s:S]->(a) WITH DISTINCT * SKIP 1 RETURN count(*) AS c | [2]",
        "MATCH (n:A {id: 4})-[s:S]->(a) WITH * WITH DISTINCT * RETURN count(*) AS c | [3]",
        "MATCH (n:A {id: 4})-[s:S]->(a) WHERE a.id = 5 WITH DISTINCT * RETURN count(*) AS c | [2]",
        "MATCH (n:A)-[s:S]->(a:A) WITH DISTINCT * RETURN count(*) AS c | [3]",
        "MATCH (n)-[s]->(a) WITH DISTINCT * RETURN count(*) AS c | [5]",
        "MATCH (a:A {id: 5})<-[s:S]-(n) WITH DISTINCT * RETURN count(*) AS c | [2]",
        "MATCH (a:A {id: 5})-[s:S]-(n) WITH DISTINCT * RETURN count(*) AS c | [2]",
        "MATCH (n:A {id: 4})-[s:S]->(a:A {id: 5}) WITH DISTINCT * RETURN count(*) AS c | [2]",
        "MATCH (z:A {id: 3})-[r:R]->(n)-[s:S]->(a) WITH DISTINCT * RETURN count(*) AS c | [3]",
        "MATCH (z:A {id: 3})-[r:R]->(n)-[s:S]->(a)-[t:T]->(e) WITH DISTINCT * RETURN count(*) AS c | [2]",
        "MATCH (n:A {id: 4})-[s:S]->(a), (n)-[t:S]->(b) WITH DISTINCT * RETURN count(*) AS c | [6]",
        "MATCH (n:A {id: 4})-[s:S]->(a) WITH DISTINCT * MATCH (n)-[t:S]->(b) RETURN count(*) AS c | [9]",
        "MATCH (n:A {id: 4})-[s:S*1..1]->(a) WITH DISTINCT * RETURN count(*) AS c | [3]",
        "MATCH p = (n:A {id: 4})-[:S]->(a) WITH DISTINCT * RETURN count(*) AS c | [3]",
        // planned by segments or by steps
        "UNWIND [1] AS u MATCH (n:A {id: 4})-[s:S]->(a) WITH DISTINCT * RETURN count(*) AS c | [3]",
        "OPTIONAL MATCH (n:A {id: 4})-[s:S]->(a) WITH DISTINCT * RETURN count(*) AS c | [3]",
        "MATCH (n:A {id: 4}) OPTIONAL MATCH (n)-[s:S]->(a) WITH DISTINCT * RETURN count(*) AS c | [3]",
        "MATCH (n:A {id: 4}) WITH n MATCH (n)-[s:S]->(a) WITH DISTINCT * RETURN count(*) AS c | [3]",
        // a nested scope
        "CALL { MATCH (n:A {id: 4})-[s:S]->(a) WITH DISTINCT * RETURN a.id AS i } RETURN count(*) AS c | [3]",
        "MATCH (n:A {id: 4}) CALL (n) { MATCH (n)-[s:S]->(a) WITH DISTINCT * RETURN a.id AS i } RETURN count(*) AS c | [3]",
        "MATCH (n:A {id: 4}) RETURN COUNT { MATCH (n)-[s:S]->(a) WITH DISTINCT * RETURN a } AS c | [3]",
        "MATCH (n:A {id: 4})-[s:S]->(a) WITH DISTINCT * RETURN count(*) AS c UNION ALL MATCH (n:A {id: 5})<-[s:S]-(a) WITH DISTINCT * RETURN count(*) AS c | [2, 3]",
        // an anonymous relationship is no variable, so the rows of the parallel ones are equal
        "MATCH (n:A {id: 4})-[:S]->(a) WITH DISTINCT * RETURN count(*) AS c | [2]",
        "MATCH (n:A {id: 4})-[s:S]->(a) WITH DISTINCT n, a RETURN count(*) AS c | [2]",
        "MATCH (n:A {id: 4})-[s:S]->(a) WITH * RETURN count(*) AS c | [3]",
        "MATCH (n:A {id: 4})-[s:S]->(a) WITH *, count(*) AS k RETURN count(*) AS c | [3]",
        // a CALL that imports every variable without naming one
        "MATCH (n:A {id: 4})-[s:S]->(a) CALL (*) { RETURN s.w AS w } RETURN w AS c | [1, 2, 3]",
        "MATCH (n:A {id: 4})-[s:S]->(a) CALL (*) { MATCH (x)-[s]->(y) RETURN y.id AS i } RETURN i AS c | [5, 5, 6]",
        "MATCH (n:A {id: 4})-[s:S]->(a) CALL (*) { MATCH (x:A) WHERE x.id = s.w + 2 RETURN x.id AS i } RETURN i AS c | [3, 4, 5]",
        "MATCH (n:A {id: 4})-[s:S]->(a) CALL (*) { MATCH (x:A {id: s.w + 2}) RETURN x.id AS i } RETURN i AS c | [3, 4, 5]",
        "MATCH (n:A {id: 4})-[s:S]->(a) CALL { WITH * MATCH (x:A) WHERE x.id = s.w + 2 RETURN x.id AS i } RETURN i AS c | [3, 4, 5]",
        "MATCH (n:A {id: 4})-[s:S]->(a) CALL (*) { MATCH (x:A) RETURN x.id AS i ORDER BY abs(x.id - s.w - 2) LIMIT 1 } RETURN i AS c | [3, 4, 5]",
        "MATCH (n:A {id: 4})-[s:S]->(a) CALL (*) { UNWIND [1, 1] AS u WITH DISTINCT * RETURN u } RETURN count(*) AS c | [3]",
        "MATCH (n:A {id: 4})-[s:S]->(a) CALL (*) { WITH * RETURN COUNT { MATCH ()-[s]->() } AS i } RETURN i AS c | [1, 1, 1]",
    })
    void answersTheSameRowsWithAndWithoutAView(final String statement, final String expected) {
      assertThat(values(statement)).as("without a view").isEqualTo(expected);
      createView();
      assertThat(values(statement)).as("with a view").isEqualTo(expected);
    }

    /** A plain {@code WITH *} hands the row on without comparing it: the unread relationship is still walked by adjacency. */
    @Test
    void aPlainWithStarStillWalksTheView() {
      createView();
      assertThat(plan("MATCH (n:A {id: 4})-[s:S]->(a) WITH * RETURN a.id AS c")).contains("GAVExpandAll");
      assertThat(plan("MATCH (n:A {id: 4})-[s:S]->(a) WITH DISTINCT * RETURN a.id AS c")).doesNotContain("GAV");
    }

    private void createView() {
      database.command("sql", "CREATE GRAPH ANALYTICAL VIEW gv VERTEX TYPES (A) EDGE TYPES (R, S, T) PROPERTIES (id) "
          + "UPDATE MODE SYNCHRONOUS").close();
      assertThat(GraphAnalyticalViewRegistry.get(database, "gv").awaitReady(60, TimeUnit.SECONDS)).isTrue();
    }

    private String plan(final String statement) {
      try (final ResultSet rs = database.query("opencypher", "EXPLAIN " + statement)) {
        return rs.getExecutionPlan().get().prettyPrint(0, 2);
      }
    }

    private String values(final String statement) {
      final List<Long> values = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher", statement)) {
        while (rs.hasNext()) {
          final Number value = rs.next().getProperty("c");
          values.add(value == null ? null : value.longValue());
        }
      }
      values.sort(Comparator.nullsFirst(Comparator.naturalOrder()));
      return values.toString();
    }
  }
}
