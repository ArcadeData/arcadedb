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
import com.arcadedb.exception.CommandParsingException;
import com.arcadedb.query.OperationType;
import com.arcadedb.query.opencypher.ast.CypherStatement;
import com.arcadedb.query.opencypher.ast.UnionStatement;
import com.arcadedb.query.opencypher.executor.CypherVariableUsage;
import com.arcadedb.query.opencypher.parser.Cypher25AntlrParser;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * UNION: column names and statement clause accessors.
 * <p>
 * Each nested class holds the regression tests of the GitHub issue its name or the comment above it carries.
 */
class CypherUnionTest {
  /**
   * Issue #5224: UNION with mismatched implicit column names must fail with a clean
   * query-validation error, not an HTTP 500 "Error on transaction commit".
   */
  @Nested
  class Issue5224UnionColumnNames {
    private Database database;

    @BeforeEach
    void setUp() {
      database = new DatabaseFactory("./target/databases/testissue5224").create();
    }

    @AfterEach
    void tearDown() {
      if (database != null) {
        database.drop();
        database = null;
      }
    }

    @Test
    void mismatchedImplicitColumnNamesRejected() {
      database.transaction(() -> {
        database.command("cypher", "CREATE (a:A {id: 1}), (b:B {id: 2})");
      });

      database.transaction(() -> {
        assertThatThrownBy(() -> {
          try (final ResultSet rs = database.query("cypher",
              "MATCH (a:A) RETURN a.id UNION MATCH (b:B) RETURN b.id")) {
            rs.stream().count();
          }
        }).isInstanceOf(CommandParsingException.class)
            .hasMessageContaining("same return column names");
      });
    }

    @Test
    void mismatchedImplicitColumnNamesExactReporterQuery() {
      database.transaction(() -> {
        database.command("cypher", "CREATE (a:A {id: 1}), (b:B {id: 2})");
      });

      // Exact reporter text: multi-line branches with a trailing semicolon.
      final String q = "MATCH (a:A)\nRETURN a.id\nUNION\nMATCH (b:B)\nRETURN b.id;";
      database.transaction(() -> {
        assertThatThrownBy(() -> {
          try (final ResultSet rs = database.query("cypher", q)) {
            rs.stream().count();
          }
        }).isInstanceOf(CommandParsingException.class)
            .hasMessageContaining("same return column names");
      });
    }

    @Test
    void matchingExplicitAliasesWork() {
      database.transaction(() -> {
        database.command("cypher", "CREATE (a:A {id: 1}), (b:B {id: 2})");
      });

      database.transaction(() -> {
        try (final ResultSet rs = database.query("cypher",
            "MATCH (a:A) RETURN a.id AS x UNION MATCH (b:B) RETURN b.id AS x")) {
          assertThat(rs.stream().count()).isEqualTo(2);
        }
      });
    }
  }

  /**
   * Issue #5671: {@code UnionStatement} used to answer ten {@code CypherStatement} clause accessors by
   * silently delegating to its <b>first</b> branch, with nothing to indicate that branches 2..n were
   * dropped. Nine of them - every one except {@code getReturnClause()}, which is safe because
   * {@code validateUnion} enforces that every branch projects the same column names - now fail loudly
   * with {@link UnsupportedOperationException} instead of answering a question a UNION cannot answer.
   * <p>
   * Auditing every call site of those nine accessors surfaced two that were reached with an actual
   * {@code UnionStatement} at runtime, unguarded:
   * <ul>
   *   <li>{@code CypherVariableUsage.subqueryReferencesVariable}, which silently checked only branch 1
   *   of a {@code CALL { ... }} body, so a relationship variable read only in branch 2 was reported as
   *   unreferenced - the exact "silently drop a still-referenced edge" failure mode this class exists
   *   to prevent.</li>
   *   <li>{@code OpenCypherQueryEngine.analyze(...).getOperationTypes()}, which read
   *   {@code getSetClause()}/{@code getRemoveClauses()} directly instead of through an aggregated
   *   predicate the way {@code hasCreate()}/{@code hasMerge()}/{@code hasDelete()} already do.</li>
   * </ul>
   * Both are fixed alongside the accessors themselves and covered below.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class Issue5671UnionStatementClauseAccessors {
    private static final Cypher25AntlrParser PARSER = new Cypher25AntlrParser();

    private Database database;

    @BeforeEach
    void setUp() {
      database = new DatabaseFactory("./target/databases/testissue5671").create();
    }

    @AfterEach
    void tearDown() {
      if (database != null) {
        database.drop();
        database = null;
      }
    }

    // ============================================================
    // AST-level: the nine accessors throw, getReturnClause() does not
    // ============================================================

    @Test
    void divergentClauseAccessorsThrowInsteadOfAnsweringForBranchOneOnly() {
      // Branch 1 has a MATCH and no WITH/CREATE/SET/DELETE/MERGE/UNWIND; branch 2 has all of them, plus a
      // different MATCH. Before the fix every accessor below silently answered with branch 1 - here, mostly
      // empty/null - hiding that branch 2 has real clauses of its own.
      final UnionStatement union = (UnionStatement) PARSER.parse(
          """
          MATCH (a:P) RETURN a.x AS c
          UNION
          MATCH (m:P) UNWIND [1,2] AS u WITH m, u CREATE (n:P {x: u}) SET n.y = 1 MERGE (o:P {x: 0}) \
          DELETE n RETURN m.x AS c""");

      assertThatThrownBy(union::getMatchClauses).isInstanceOf(UnsupportedOperationException.class);
      assertThatThrownBy(union::getWhereClause).isInstanceOf(UnsupportedOperationException.class);
      assertThatThrownBy(union::getCreateClause).isInstanceOf(UnsupportedOperationException.class);
      assertThatThrownBy(union::getSetClause).isInstanceOf(UnsupportedOperationException.class);
      assertThatThrownBy(union::getDeleteClause).isInstanceOf(UnsupportedOperationException.class);
      assertThatThrownBy(union::getMergeClause).isInstanceOf(UnsupportedOperationException.class);
      assertThatThrownBy(union::getUnwindClauses).isInstanceOf(UnsupportedOperationException.class);
      assertThatThrownBy(union::getWithClauses).isInstanceOf(UnsupportedOperationException.class);
      assertThatThrownBy(union::getClausesInOrder).isInstanceOf(UnsupportedOperationException.class);

      // getReturnClause() is the one safe delegate: DifferentColumnsInUnion already guarantees branch 1's
      // column names are the union's column names.
      assertThat(union.getReturnClause()).isNotNull();
      assertThat(union.getReturnClause().getReturnItems()).hasSize(1);
      assertThat(union.getReturnClause().getReturnItems().getFirst().getAlias()).isEqualTo("c");
    }

    @Test
    void hasCreateMergeDeleteSetRemoveAggregateAcrossBranchesRatherThanAnsweringForBranchOneOnly() {
      final UnionStatement onlySecondBranchWrites = (UnionStatement) PARSER.parse(
          """
          MATCH (a:P) RETURN a.x AS c
          UNION
          MATCH (m:P) SET m.y = 1 REMOVE m.z CREATE (n:P {x: 1}) MERGE (o:P {x: 0}) DELETE m RETURN m.x AS c""");

      assertThat(onlySecondBranchWrites.hasCreate()).isTrue();
      assertThat(onlySecondBranchWrites.hasMerge()).isTrue();
      assertThat(onlySecondBranchWrites.hasDelete()).isTrue();
      assertThat(onlySecondBranchWrites.hasSet()).isTrue();
      assertThat(onlySecondBranchWrites.hasRemove()).isTrue();

      final UnionStatement neitherBranchWrites = (UnionStatement) PARSER.parse(
          "MATCH (a:P) RETURN a.x AS c UNION MATCH (m:P) RETURN m.x AS c");

      assertThat(neitherBranchWrites.hasCreate()).isFalse();
      assertThat(neitherBranchWrites.hasMerge()).isFalse();
      assertThat(neitherBranchWrites.hasDelete()).isFalse();
      assertThat(neitherBranchWrites.hasSet()).isFalse();
      assertThat(neitherBranchWrites.hasRemove()).isFalse();
    }

    // ============================================================
    // Regression: CypherVariableUsage no longer drops a reference that only branch 2 of a
    // CALL subquery body makes (found while auditing call sites for this fix)
    // ============================================================

    @Test
    void edgeVariableReferencedOnlyInSecondUnionBranchOfACallSubqueryIsNotReportedAsUnreferenced() {
      // CALL (*) imports every outer variable without requiring an importing WITH, so r is visible in both
      // branches without either branch needing to mention "r" merely to import it - isolating the actual bug:
      // branch 1 never reads r, branch 2 does, in its RETURN.
      final CypherStatement statement = PARSER.parse(
          """
          MATCH (a)-[r:KNOWS]->(b)
          CALL (*) { MATCH (x:P) RETURN x.x AS n UNION MATCH (y:P) RETURN r.since AS n }
          RETURN b""");

      assertThat(CypherVariableUsage.isEdgeVariableReferenced(statement, "r"))
          .as("r is read in branch 2's RETURN (r.since); the check must not stop at branch 1")
          .isTrue();
    }

    @Test
    void edgeVariableReferencedInNeitherUnionBranchOfACallSubqueryIsStillUnreferenced() {
      // Sanity check the other direction: the fix must not become unconditionally conservative.
      final CypherStatement statement = PARSER.parse(
          """
          MATCH (a)-[r:KNOWS]->(b)
          CALL (*) { MATCH (x:P) RETURN x AS n UNION MATCH (y:P) RETURN y AS n }
          RETURN b""");

      assertThat(CypherVariableUsage.isEdgeVariableReferenced(statement, "r")).isFalse();
    }

    /**
     * Defense-in-depth found in code review: no current call path reaches {@code isEdgeVariableReferenced} with a
     * top-level {@link UnionStatement} (every caller plans a UNION branch-by-branch first), but the method has no
     * internal guard of its own, unlike its {@code innerStatementReferencesVariable} sibling in the same file. Pins
     * the hardening directly, independent of whether that call-graph guarantee holds.
     */
    @Test
    void isEdgeVariableReferencedHandlesATopLevelUnionDirectly() {
      final UnionStatement referencedInSecondBranch = (UnionStatement) PARSER.parse(
          "MATCH (a)-[r:KNOWS]->(b) RETURN a AS n UNION MATCH (a)-[r:KNOWS]->(b) RETURN r.since AS n");
      assertThat(CypherVariableUsage.isEdgeVariableReferenced(referencedInSecondBranch, "r")).isTrue();

      final UnionStatement referencedInNeitherBranch = (UnionStatement) PARSER.parse(
          "MATCH (a)-[r:KNOWS]->(b) RETURN a AS n UNION MATCH (a)-[r:KNOWS]->(b) RETURN a AS n");
      assertThat(CypherVariableUsage.isEdgeVariableReferenced(referencedInNeitherBranch, "r")).isFalse();
    }

    // ============================================================
    // Regression: OpenCypherQueryEngine.analyze(...).getOperationTypes() no longer throws for a
    // UNION whose write clause is only in one branch, and classifies it correctly
    // ============================================================

    @Test
    void operationTypesOfAUnionWithSetOnlyInOneBranchIncludesUpdateAndDoesNotThrow() {
      final Set<OperationType> ops = database.getQueryEngine("opencypher")
          .analyze("MATCH (a:P) RETURN a AS n UNION MATCH (m:P) SET m.y = 1 RETURN m AS n")
          .getOperationTypes();

      assertThat(ops).contains(OperationType.UPDATE);
    }

    @Test
    void operationTypesOfAUnionWithRemoveOnlyInOneBranchIncludesUpdateAndDoesNotThrow() {
      final Set<OperationType> ops = database.getQueryEngine("opencypher")
          .analyze("MATCH (a:P) RETURN a AS n UNION MATCH (m:P) REMOVE m.y RETURN m AS n")
          .getOperationTypes();

      assertThat(ops).contains(OperationType.UPDATE);
    }

    // ============================================================
    // Functional: a UNION with genuinely different MATCH shapes per branch, nested inside a CALL
    // subquery, still parses, plans and executes correctly end to end
    // ============================================================

    @Test
    void divergentUnionBranchesInsideACallSubqueryStillExecuteCorrectly() {
      database.getSchema().createVertexType("P");
      database.getSchema().createEdgeType("REL");

      database.transaction(() -> {
        database.command("opencypher", "CREATE (a:P {x: 1})");
        database.command("opencypher", "CREATE (b:P {x: 2})");
        database.command("opencypher", "CREATE (c:P {x: 3})");
        database.command("opencypher", "MATCH (a:P {x: 1}), (b:P {x: 2}) CREATE (a)-[:REL]->(b)");
      });

      // Branch 1 matches every P directly; branch 2 matches a P reached by a REL hop. The two branches have
      // different MATCH shapes (different pattern, different variable), which is exactly the case
      // UnionStatement.getMatchClauses() used to silently collapse into "branch 1's shape".
      final ResultSet result = database.query("opencypher",
          """
          CALL {
            MATCH (a:P) RETURN a.x AS c
            UNION
            MATCH (:P)-[:REL]->(m:P) RETURN m.x AS c
          }
          RETURN c ORDER BY c""");

      final Set<Integer> values = new HashSet<>();
      while (result.hasNext()) {
        final Result row = result.next();
        values.add(((Number) row.getProperty("c")).intValue());
      }

      // UNION dedups: branch 1 contributes {1,2,3}, branch 2 contributes {2}, combined distinct is {1,2,3}.
      assertThat(values).containsExactlyInAnyOrder(1, 2, 3);
    }
  }

  // Regression: #13841
  /**
   * Issue #13841: a {@code UNION} whose branches name the same columns in another order was refused with {@code DifferentColumnsInUnion}.
   * Neo4j matches the branches by column name: the first branch gives the order of the result columns and the rows of the later branches are
   * lined up by name. The names still have to be the same, and {@code UNION} (not {@code UNION ALL}) still removes the duplicates, whichever
   * order a branch writes its columns in.
   */
  @Nested
  class UnionColumnOrder extends TestHelper {
    @Test
    void unionAllLinesTheRowsUpByColumnName() {
      final List<Result> rows = rows("RETURN 1 AS x, 2 AS y UNION ALL RETURN 20 AS y, 10 AS x");

      assertThat(rows).hasSize(2);
      assertThat(pair(rows.get(0))).containsExactly(1L, 2L);
      assertThat(pair(rows.get(1))).containsExactly(10L, 20L);
    }

    @Test
    void unionRemovesTheDuplicatesAcrossBranchesWritingTheColumnsInAnotherOrder() {
      final List<Result> rows = rows("RETURN 1 AS x, 2 AS y UNION RETURN 2 AS y, 1 AS x");

      assertThat(rows).hasSize(1);
      assertThat(pair(rows.getFirst())).containsExactly(1L, 2L);
    }

    @Test
    void unionKeepsTheRowsThatDifferOnceTheColumnsAreLinedUp() {
      // (x: 1, y: 2) against (x: 2, y: 1): the same values, but not the same row once matched by name
      final List<Result> rows = rows("RETURN 1 AS x, 2 AS y UNION RETURN 1 AS y, 2 AS x");

      assertThat(rows).hasSize(2);
      assertThat(rows.stream().map(UnionColumnOrder::pair).toList()).containsExactlyInAnyOrder(List.of(1L, 2L),
          List.of(2L, 1L));
    }

    @Test
    void threeBranchesInThreeOrders() {
      final List<Result> rows = rows("RETURN 1 AS a, 2 AS b, 3 AS c UNION RETURN 3 AS c, 1 AS a, 2 AS b UNION RETURN 2 AS b, 3 AS c, 1 AS a");

      assertThat(rows).hasSize(1);
      assertThat(rows.getFirst().<Long>getProperty("a")).isEqualTo(1L);
      assertThat(rows.getFirst().<Long>getProperty("b")).isEqualTo(2L);
      assertThat(rows.getFirst().<Long>getProperty("c")).isEqualTo(3L);
    }

    @Test
    void matchedBranchesOverStoredData() {
      database.transaction(() -> database.command("opencypher", "CREATE (:P {id: 1, s: 'a'}), (:Q {id: 1, s: 'a'}), (:Q {id: 2, s: 'b'})"));

      final List<Result> rows = rows("MATCH (n:P) RETURN n.id AS id, n.s AS s UNION MATCH (m:Q) RETURN m.s AS s, m.id AS id");

      assertThat(rows).hasSize(2);
      assertThat(rows.stream().map(r -> r.<Long>getProperty("id") + r.<String>getProperty("s")).toList()).containsExactlyInAnyOrder("1a", "2b");
    }

    @Test
    void insideACallSubquery() {
      final List<Result> rows = rows("CALL { RETURN 1 AS x, 2 AS y UNION ALL RETURN 20 AS y, 10 AS x } RETURN x, y");

      assertThat(rows).hasSize(2);
      assertThat(pair(rows.get(0))).containsExactly(1L, 2L);
      assertThat(pair(rows.get(1))).containsExactly(10L, 20L);
    }

    /** Whatever reads a row in property order or by position sees the columns in the order the first branch names them. */
    @Test
    void everyRowAnswersTheColumnsInTheOrderOfTheFirstBranch() {
      for (final String query : new String[] {
          "RETURN 1 AS x, 2 AS y UNION ALL RETURN 20 AS y, 10 AS x",
          "RETURN 1 AS x, 2 AS y UNION RETURN 20 AS y, 10 AS x",
          "RETURN 20 AS y, 10 AS x UNION ALL RETURN 1 AS x, 2 AS y UNION ALL RETURN 3 AS y, 4 AS x" }) {
        final List<Result> rows = rows(query);
        assertThat(rows).as(query).hasSizeGreaterThan(1);
        final List<String> first = names(rows.getFirst());
        for (final Result row : rows)
          assertThat(names(row)).as(query).isEqualTo(first);
      }
      final List<Result> rows = rows("RETURN 1 AS x, 2 AS y UNION ALL RETURN 20 AS y, 10 AS x");
      assertThat(names(rows.get(1))).containsExactly("x", "y");
      assertThat(pair(rows.get(1))).containsExactly(10L, 20L);
    }

    @Test
    void threeBranchesAnswerOneColumnOrder() {
      final List<Result> rows = rows("RETURN 1 AS a, 2 AS b, 3 AS c UNION ALL RETURN 6 AS c, 4 AS a, 5 AS b UNION ALL RETURN 8 AS b, 9 AS c, 7 AS a");

      assertThat(rows).hasSize(3);
      for (final Result row : rows)
        assertThat(names(row)).containsExactly("a", "b", "c");
      assertThat(rows.get(1).<Long>getProperty("a")).isEqualTo(4L);
      assertThat(rows.get(2).<Long>getProperty("c")).isEqualTo(9L);
    }

    /** The columns are the first branch's even when it answers no row, and the first row seen comes from a later branch. */
    @Test
    void anEmptyFirstBranchStillNamesTheColumnOrder() {
      final List<Result> rows = rows("MATCH (n:Nothing) RETURN n.x AS x, n.y AS y UNION ALL RETURN 20 AS y, 10 AS x UNION ALL RETURN 30 AS y, 40 AS x");

      assertThat(rows).hasSize(2);
      for (final Result row : rows)
        assertThat(names(row)).containsExactly("x", "y");
      assertThat(pair(rows.get(0))).containsExactly(10L, 20L);
      assertThat(pair(rows.get(1))).containsExactly(40L, 30L);
    }

    @Test
    void aBranchThatAnswersNoRowInTheMiddle() {
      final List<Result> rows = rows(
          "RETURN 1 AS x, 2 AS y UNION ALL MATCH (n:Nothing) RETURN n.y AS y, n.x AS x UNION ALL RETURN 20 AS y, 10 AS x");

      assertThat(rows).hasSize(2);
      for (final Result row : rows)
        assertThat(names(row)).containsExactly("x", "y");
    }

    @Test
    void aCallSubqueryAnswersTheColumnOrderOfItsFirstBranch() {
      final List<Result> rows = rows("CALL { RETURN 1 AS x, 2 AS y UNION ALL RETURN 20 AS y, 10 AS x } RETURN *");

      assertThat(rows).hasSize(2);
      for (final Result row : rows)
        assertThat(names(row)).containsExactly("x", "y");
      assertThat(pair(rows.get(1))).containsExactly(10L, 20L);
    }

    /** A RETURN * answers its columns sorted by name, so a branch of it lines up with an explicit one in either position. */
    @Test
    void returnStarBranchesLineUpToo() {
      List<Result> rows = rows("WITH 1 AS y, 2 AS x RETURN * UNION ALL RETURN 20 AS y, 10 AS x");
      assertThat(rows).hasSize(2);
      for (final Result row : rows)
        assertThat(names(row)).containsExactly("x", "y");
      assertThat(pair(rows.get(1))).containsExactly(10L, 20L);

      rows = rows("RETURN 1 AS y, 2 AS x UNION ALL WITH 20 AS x, 10 AS y RETURN *");
      assertThat(rows).hasSize(2);
      for (final Result row : rows)
        assertThat(names(row)).containsExactly("y", "x");
      assertThat(rows.get(1).<Long>getProperty("y")).isEqualTo(10L);
      assertThat(rows.get(1).<Long>getProperty("x")).isEqualTo(20L);
    }

    /** A first branch that is a standalone CALL names the order of the columns, and the later branches line up to it. */
    @Test
    void aStandaloneCallFirstBranchNamesTheColumnOrder() {
      final List<Result> rows = rows("CALL apoc.meta.stats() YIELD relCount, nodeCount UNION ALL RETURN 20 AS nodeCount, 10 AS relCount");
      assertThat(rows).hasSize(2);
      final List<String> first = names(rows.getFirst());
      assertThat(first).containsExactlyInAnyOrder("nodeCount", "relCount");
      for (final Result row : rows)
        assertThat(names(row)).isEqualTo(first);
      assertThat(rows.get(1).<Long>getProperty("nodeCount")).isEqualTo(20L);
      assertThat(rows.get(1).<Long>getProperty("relCount")).isEqualTo(10L);
    }

    /**
     * A first branch that is a standalone CALL declares the fields it yields, in YIELD order, which is the order Bolt and HTTP announce:
     * when it answers no row (no relationship type exists here) the later branches line up to that order, not to their own.
     */
    @Test
    void anEmptyStandaloneCallFirstBranchNamesTheColumnOrderByItsYield() {
      final List<Result> rows = rows(
          "CALL apoc.meta.relTypeProperties() YIELD relType, propertyName UNION ALL RETURN 'b' AS propertyName, 'a' AS relType");
      assertThat(rows).hasSize(1);
      assertThat(names(rows.getFirst())).containsExactly("relType", "propertyName");
      assertThat(rows.getFirst().<String>getProperty("relType")).isEqualTo("a");
      assertThat(rows.getFirst().<String>getProperty("propertyName")).isEqualTo("b");
    }

    /** A UNION of whole nodes has one column per row, so there is no order to keep. */
    @Test
    void aUnionOfWholeNodesKeepsTheElementRows() {
      database.transaction(() -> database.command("opencypher", "CREATE (:P {id: 1}), (:Q {id: 2})"));
      final List<Result> rows = rows("MATCH (n:P) RETURN n UNION ALL MATCH (m:Q) RETURN m AS n");
      assertThat(rows).hasSize(2);
      for (final Result row : rows)
        assertThat(names(row)).containsExactly("n");
    }

    @Test
    void differentNamesAreStillRefused() {
      assertThatThrownBy(() -> rows("RETURN 1 AS x, 2 AS y UNION RETURN 1 AS x, 3 AS z")).isInstanceOf(CommandParsingException.class)
          .hasMessageContaining("same return column names");
      assertThatThrownBy(() -> rows("RETURN 1 AS x, 2 AS y UNION RETURN 2 AS y")).isInstanceOf(CommandParsingException.class)
          .hasMessageContaining("same return column names");
      assertThatThrownBy(() -> rows("RETURN 1 AS x, 2 AS y UNION RETURN 1 AS x, 2 AS y, 3 AS z")).isInstanceOf(CommandParsingException.class)
          .hasMessageContaining("same return column names");
    }

    private static List<String> names(final Result row) {
      return new ArrayList<>(row.getPropertyNames());
    }

    private static List<Object> pair(final Result row) {
      final List<Object> values = new ArrayList<>();
      values.add(row.getProperty("x"));
      values.add(row.getProperty("y"));
      return values;
    }

    private List<Result> rows(final String query) {
      try (final ResultSet resultSet = database.query("opencypher", query)) {
        return resultSet.stream().toList();
      }
    }
  }

  /**
   * Issue #16026: a braced UNION is a query like any other, so it can be a branch of the UNION that is the body of a subquery. Every
   * rule about a branch holds for the queries the braced UNION combines, at any depth.
   */
  @Nested
  class BracedUnionBranch extends TestHelper {
    @Override
    protected void beginTest() {
      database.transaction(() -> database.command("opencypher", "CREATE (:P {id: 1}), (:P {id: 2})"));
    }

    @Test
    void theBracedUnionIsTheFirstTheMiddleOrTheLastBranch() {
      assertThat(values("CALL { { RETURN 1 AS i UNION ALL RETURN 2 AS i } UNION RETURN 3 AS i } RETURN i")).containsExactly(1L, 2L, 3L);
      assertThat(values("CALL { RETURN 1 AS i UNION { RETURN 2 AS i UNION ALL RETURN 3 AS i } UNION RETURN 4 AS i } RETURN i"))
          .containsExactly(1L, 2L, 3L, 4L);
      assertThat(values("CALL { RETURN 1 AS i UNION { RETURN 2 AS i UNION ALL RETURN 3 AS i } } RETURN i")).containsExactly(1L, 2L, 3L);
    }

    @Test
    void bracedUnionsNestAtAnyDepth() {
      assertThat(values("""
          CALL {
            { { RETURN 1 AS i UNION ALL RETURN 2 AS i } UNION ALL { RETURN 3 AS i UNION ALL RETURN 4 AS i } } UNION ALL RETURN 5 AS i
          } RETURN i""")).containsExactly(1L, 2L, 3L, 4L, 5L);
    }

    @Test
    void eachUnionRemovesTheDuplicatesOfItsOwnBranchesOnly() {
      assertThat(values("CALL { { RETURN 1 AS i UNION ALL RETURN 1 AS i } UNION RETURN 1 AS i } RETURN i")).containsExactly(1L);
      assertThat(values("CALL { { RETURN 1 AS i UNION RETURN 1 AS i } UNION ALL RETURN 1 AS i } RETURN i")).containsExactly(1L, 1L);
    }

    @Test
    void aScopeClauseImportsIntoEveryQuery() {
      assertThat(values("UNWIND [10, 20] AS x CALL (x) { { RETURN x AS i UNION ALL RETURN x + 1 AS i } UNION RETURN x + 2 AS i } RETURN i"))
          .containsExactly(10L, 11L, 12L, 20L, 21L, 22L);
      assertThat(values("UNWIND [10] AS x CALL (*) { { RETURN x AS i UNION ALL RETURN x + 1 AS i } UNION RETURN x + 2 AS i } RETURN i"))
          .containsExactly(10L, 11L, 12L);
    }

    @Test
    void everyQueryImportsWithItsOwnWith() {
      assertThat(values("""
          UNWIND [1, 2] AS x WITH x, x * 10 AS y
          CALL {
            RETURN 0 AS i UNION ALL { WITH x RETURN x AS i UNION ALL { WITH y RETURN y AS i UNION ALL WITH * RETURN x + y AS i } }
            UNION ALL WITH y RETURN y + 5 AS i
          } RETURN i""")).containsExactly(0L, 1L, 10L, 11L, 15L, 0L, 2L, 20L, 22L, 25L);
    }

    /** The x of the second query is its own: seeded with what its sibling imports, the MATCH was held to the outer node. */
    @Test
    void aQueryDoesNotSeeWhatOnlyItsSiblingImports() {
      assertThat(values("""
          MATCH (x:P {id: 1})
          CALL {
            { WITH x RETURN x.id + 100 AS i UNION ALL MATCH (x:P) RETURN x.id AS i ORDER BY i } UNION ALL RETURN 7 AS i
          } RETURN i""")).containsExactly(101L, 1L, 2L, 7L);
    }

    @Test
    void anOuterVariableNotImportedIsUndefined() {
      for (final String query : List.of(
          "UNWIND [1] AS x CALL { { RETURN 1 AS i UNION ALL RETURN x AS i } UNION RETURN 3 AS i } RETURN i",
          "UNWIND [1] AS x CALL { { WITH x RETURN x AS i UNION ALL RETURN x AS i } UNION RETURN 3 AS i } RETURN i",
          "UNWIND [1] AS x WITH x, 2 AS y CALL (y) { { RETURN y AS i UNION ALL RETURN x AS i } UNION RETURN 3 AS i } RETURN i",
          "RETURN COUNT { { RETURN 1 AS i UNION ALL RETURN x AS i } UNION RETURN 3 AS i } AS i"))
        assertThatThrownBy(() -> values(query)).as(query).isInstanceOf(CommandParsingException.class)
            .hasMessageContaining("UndefinedVariable").hasMessageContaining("'x'");
    }

    @Test
    void aStarReturnsTheScopeOfTheFirstQuery() {
      assertThat(values("CALL { { UNWIND [1, 2] AS i RETURN * UNION ALL RETURN 3 AS i } UNION RETURN 4 AS i } RETURN i"))
          .containsExactly(1L, 2L, 3L, 4L);
      assertThat(values("CALL { { UNWIND [1, 2] AS i RETURN * UNION ALL RETURN 3 AS i } UNION RETURN 4 AS i } RETURN *"))
          .containsExactly(1L, 2L, 3L, 4L);
      assertThat(values("{ UNWIND [1, 2] AS i RETURN * UNION ALL RETURN 3 AS i } UNION RETURN 4 AS i")).containsExactly(1L, 2L, 3L, 4L);
    }

    @Test
    void aStarThatHandsBackAnOuterNameNeedsEveryQueryToImportIt() {
      assertThat(values("UNWIND [1] AS i CALL { { WITH i RETURN * UNION ALL WITH i RETURN * } UNION ALL WITH i RETURN * } RETURN i"))
          .containsExactly(1L, 1L, 1L);
      assertThatThrownBy(() -> values(
          "UNWIND [1] AS i CALL { { WITH i RETURN * UNION ALL UNWIND [5] AS i RETURN * } UNION ALL WITH i RETURN * } RETURN i"))
          .isInstanceOf(CommandParsingException.class).hasMessageContaining("VariableAlreadyBound");
    }

    @Test
    void anOptionalCallThatAnswersNothingBindsTheColumnsToNull() {
      final List<Result> rows = rows(
          "OPTIONAL CALL { { UNWIND [] AS i RETURN * UNION ALL UNWIND [] AS i RETURN i } UNION UNWIND [] AS i RETURN i } RETURN *");
      assertThat(rows).hasSize(1);
      assertThat(rows.getFirst().getPropertyNames()).containsExactly("i");
      assertThat(rows.getFirst().<Object>getProperty("i")).isNull();
    }

    @Test
    void theQueriesWriteTheNodesTheyImport() {
      database.transaction(() -> assertThat(commandValues("""
          MATCH (a:P {id: 1}), (b:P {id: 2})
          CALL {
            { WITH a SET a.v = 10 RETURN a.v AS i UNION ALL WITH b SET b.v = 20 RETURN b.v AS i } UNION ALL CREATE (:Q {v: 30}) RETURN 30 AS i
          } RETURN i""")).containsExactly(10L, 20L, 30L));
      assertThat(values("MATCH (n:P) RETURN n.v AS i ORDER BY i")).containsExactly(10L, 20L);
      assertThat(values("MATCH (n:Q) RETURN n.v AS i")).containsExactly(30L);
    }

    @Test
    void aUnitBodyKeepsTheOuterRows() {
      database.transaction(() -> assertThat(commandValues(
          "UNWIND [1, 2] AS i CALL (i) { { CREATE (:Q {v: i}) UNION ALL CREATE (:Q {v: i * 10}) } UNION ALL CREATE (:Q {v: i * 100}) } RETURN i"))
          .containsExactly(1L, 2L));
      assertThat(values("MATCH (n:Q) RETURN n.v AS i ORDER BY i")).containsExactly(1L, 2L, 10L, 20L, 100L, 200L);
    }

    @Test
    void aStatementOfUnitQueriesRuns() {
      database.transaction(
          () -> database.command("opencypher", "{ CREATE (:Q {v: 1}) UNION ALL CREATE (:Q {v: 2}) } UNION ALL CREATE (:Q {v: 3})").close());
      assertThat(values("MATCH (n:Q) RETURN n.v AS i ORDER BY i")).containsExactly(1L, 2L, 3L);
    }

    @Test
    void theSubqueryExpressionsTakeABracedUnion() {
      assertThat(values("MATCH (n:P) RETURN COUNT { { RETURN n.id AS v UNION ALL RETURN 7 AS v } UNION RETURN 2 AS v } AS i ORDER BY i"))
          .containsExactly(2L, 3L);
      assertThat(rows("MATCH (n:P) RETURN COLLECT { { RETURN n.id AS v UNION ALL RETURN 7 AS v } UNION ALL RETURN 8 AS v } AS i ORDER BY n.id")
          .getFirst().<List<Object>>getProperty("i")).extracting(v -> ((Number) v).longValue()).containsExactly(1L, 7L, 8L);
      assertThat(values("""
          MATCH (n:P)
          WHERE EXISTS { { MATCH (m:P) WHERE m.id = n.id AND m.id = 2 RETURN m.id AS v UNION ALL MATCH (m:None) RETURN m.id AS v }
                         UNION MATCH (m:None) RETURN m.id AS v }
          RETURN n.id AS i""")).containsExactly(2L);
    }

    /** What the queries return is typed at run time, so IN compares it as a one-element list, as it does without the braces. */
    @Test
    void inOverAReturnedStoredValue() {
      final String tail = " RETURN 1 IN x AS i";
      final List<Object> braced = rows(
          "MATCH (n:P) CALL (n) { { RETURN n.id AS x UNION ALL RETURN n.id AS x } UNION ALL RETURN n.id AS x }" + tail).stream()
          .map(row -> row.getProperty("i")).toList();
      final List<Object> flat = rows(
          "MATCH (n:P) CALL (n) { RETURN n.id AS x UNION ALL RETURN n.id AS x UNION ALL RETURN n.id AS x }" + tail).stream()
          .map(row -> row.getProperty("i")).toList();
      assertThat(braced).containsExactlyInAnyOrder(true, true, true, false, false, false).isEqualTo(flat);
    }

    @Test
    void theFirstQueryNamesTheColumnOrderEvenWhenItAnswersNoRow() {
      final String union = "{ UNWIND [] AS i RETURN 1 AS x, 2 AS y UNION ALL UNWIND [] AS i RETURN 1 AS x, 2 AS y } "
          + "UNION ALL RETURN 20 AS y, 10 AS x";
      assertThat(rows(union).getFirst().getPropertyNames()).containsExactly("x", "y");
    }

    @Test
    void everyQueryAnswersTheSameColumns() {
      for (final String union : List.of("{ RETURN 1 AS x UNION ALL RETURN 2 AS x } UNION RETURN 3 AS y",
          "{ RETURN 1 AS x UNION ALL RETURN 2 AS y } UNION RETURN 3 AS x"))
        for (final String query : List.of(union, "CALL { " + union + " } RETURN 1 AS i"))
          assertThatThrownBy(() -> rows(query)).as(query).isInstanceOf(CommandParsingException.class)
              .hasMessageContaining("same return column names");
    }

    private List<Long> values(final String query) {
      return longs(rows(query));
    }

    private List<Long> commandValues(final String command) {
      try (final ResultSet resultSet = database.command("opencypher", command)) {
        return longs(resultSet.stream().toList());
      }
    }

    private static List<Long> longs(final List<Result> rows) {
      return rows.stream().map(row -> row.<Number>getProperty("i").longValue()).toList();
    }

    private List<Result> rows(final String query) {
      try (final ResultSet resultSet = database.query("opencypher", query)) {
        return resultSet.stream().toList();
      }
    }
  }
}
