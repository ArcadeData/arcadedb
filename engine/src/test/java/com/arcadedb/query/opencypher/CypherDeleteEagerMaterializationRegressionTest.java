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
import com.arcadedb.exception.CommandExecutionException;
import com.arcadedb.query.opencypher.ast.CypherStatement;
import com.arcadedb.query.opencypher.executor.steps.DeleteStep;
import com.arcadedb.query.opencypher.executor.steps.EagerStep;
import com.arcadedb.query.opencypher.executor.steps.ForeachStep;
import com.arcadedb.query.opencypher.parser.Cypher25AntlrParser;
import com.arcadedb.query.opencypher.paths.LegacySteps;
import com.arcadedb.query.sql.executor.ExecutionPlan;
import com.arcadedb.query.sql.executor.ExecutionStep;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.lang.reflect.Field;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Regression tests for when an openCypher DELETE reads its input rows to completion before it deletes (eager
 * materialization) and when it stays on the streaming path: a DELETE fed by a subquery that reads the graph, a
 * relationship deleted while a later expansion of the same edge list is still to run, and the scope of the eager gate
 * in a multi-segment statement.
 *
 * Each nested class holds the regression tests of one GitHub issue, named in its Javadoc.
 */
class CypherDeleteEagerMaterializationRegressionTest {
  /**
   * Regression test for issue #13653: a DELETE fed by a {@code CALL { }} subquery whose body reads the graph ran on the streaming
   * path. The delete pulls a batch of rows, which ran the body for the first input rows only, and deleted what they returned
   * before the body ran for the next input row: that run then read a graph the earlier rows had already emptied, and the statement
   * answered (and ran every following clause for) fewer rows than Neo4j, silently. On the report's graph (34 {@code :l10} nodes)
   * {@code UNWIND [1,2,3,4] AS x CALL (x) { MATCH (n:l10) RETURN n } DETACH DELETE n RETURN x} answered 102 rows instead of 136.
   * Neo4j reads the rows the body returns to completion before the first delete (its Eager operator).
   *
   * @author robfrank (ro.franchini@gmail.com)
   */
  @Nested
  class DeleteAfterReadingSubquery extends TestHelper {
    private static final int L10_NODES = 34;

    @BeforeEach
    void createGraph() {
      database.transaction(() -> {
        database.command("opencypher", "UNWIND range(1, 33) AS i CREATE (:l10 {i: i})");
        database.command("opencypher",
            "CREATE (:l10 {k2: true, k3: true, klist: ['r']})-[:rt4 {k0: -1981328940, k6: 1764292665}]->(:Target)");
      });
    }

    // Regression: #13653
    @Test
    void reportedLeftQueryAnswersEveryRow() {
      final List<String> rows = run("""
          UNWIND [1,2] AS alias0
          UNWIND [3,4] AS alias1
          CALL (alias1, alias0) {
            MATCH (n0:l10), (n1)-[:rt4]->()
            RETURN n1 AS n2, n0 AS n3
          }
          DETACH DELETE n2, n3
          RETURN alias1, alias0
          ORDER BY alias1 DESC, alias0 DESC""", "alias1", "alias0");

      assertThat(rows).hasSize(4 * L10_NODES);
      assertThat(rows).isEqualTo(expectedReportRows());
      assertOnlyTargetLeft();
    }

    // Regression: #13653
    @Test
    void reportedRightQueryAnswersTheSameRows() {
      final List<String> rows = run("""
          UNWIND [1,2] AS alias0
          UNWIND [3,4] AS alias1
          CALL (alias1, alias0) {
            MATCH (n0:l10), (n1)-[:rt4]->()
            RETURN n1 AS n2, n0 AS n3
          }
          CALL (alias1, alias0, n2, n3) {
            CALL (alias1, alias0, n2, n3) {
              OPTIONAL MATCH (leftNode)-[rel]-(rightNode)
              WHERE leftNode = alias1 AND rightNode = alias0
              RETURN count(rel) AS edgeCount
            }
            WITH edgeCount
            WHERE edgeCount >= 0
            RETURN 1 AS marker
          }
          WITH alias1, alias0, n2, n3
          DETACH DELETE n2, n3
          RETURN alias1, alias0
          ORDER BY alias1 DESC, alias0 DESC""", "alias1", "alias0");

      assertThat(rows).isEqualTo(expectedReportRows());
      assertOnlyTargetLeft();
    }

    // Regression: #13653
    @Test
    void minimalUnwindCallDetachDelete() {
      final List<String> rows = run("UNWIND [1,2,3,4] AS x CALL (x) { MATCH (n:l10) RETURN n } DETACH DELETE n RETURN x", "x");

      assertThat(rows).hasSize(4 * L10_NODES);
      assertOnlyTargetLeft();
    }

    // Regression: #13653
    @Test
    void importlessSubqueryRunsPerRowToo() {
      final List<String> rows = run("UNWIND [1,2,3,4] AS x CALL { MATCH (n:l10) RETURN n } DETACH DELETE n RETURN x", "x");

      assertThat(rows).hasSize(4 * L10_NODES);
      assertOnlyTargetLeft();
    }

    // Regression: #13653
    @Test
    void forwardingWithBetweenSubqueryAndDelete() {
      final List<String> rows = run("UNWIND range(1, 12) AS x CALL (x) { MATCH (n:l10) RETURN n } WITH x, n DETACH DELETE n RETURN x",
          "x");

      assertThat(rows).hasSize(12 * L10_NODES);
      assertOnlyTargetLeft();
    }

    // Regression: #13653
    @Test
    void nestedSubqueryReadsTheGraph() {
      final List<String> rows = run(
          "UNWIND [1,2,3,4] AS x CALL (x) { CALL (x) { MATCH (n:l10) RETURN n } RETURN n } DETACH DELETE n RETURN x", "x");

      assertThat(rows).hasSize(4 * L10_NODES);
      assertOnlyTargetLeft();
    }

    // Regression: #13653
    @Test
    void unionBranchReadsTheGraph() {
      final List<String> rows = run(
          "UNWIND [1,2,3,4] AS x CALL (x) { RETURN null AS n UNION MATCH (n:l10) RETURN n } DETACH DELETE n RETURN x", "x");

      assertThat(rows).hasSize(4 * (L10_NODES + 1));
      assertOnlyTargetLeft();
    }

    // Regression: #13653
    @Test
    void foreachDeleteAfterReadingSubquery() {
      final List<String> rows = run(
          "UNWIND [1,2,3,4] AS x CALL (x) { MATCH (n:l10) RETURN n } FOREACH (m IN [n] | DETACH DELETE m) RETURN x", "x");

      assertThat(rows).hasSize(4 * L10_NODES);
      assertOnlyTargetLeft();
    }

    // Regression: #13653
    @Test
    void deletingSubqueryAfterReadingSubquery() {
      final List<String> rows = run(
          "UNWIND [1,2,3,4] AS x CALL (x) { MATCH (n:l10) RETURN n } CALL (n) { DETACH DELETE n } RETURN x", "x");

      assertThat(rows).hasSize(4 * L10_NODES);
      assertOnlyTargetLeft();
    }

    // Regression: #13653
    @Test
    void plainDeleteOfIsolatedNodes() {
      final List<String> rows = run(
          "UNWIND range(1, 10) AS x CALL (x) { MATCH (n:l10) WHERE n.i IS NOT NULL RETURN n } DELETE n RETURN x", "x");

      assertThat(rows).hasSize(10 * (L10_NODES - 1));
      assertThat(countNodes("l10")).isEqualTo(1L);
    }

    // Regression: #13653
    @Test
    void bulkDeleteWithoutSubqueryStillDeletesEverything() {
      final List<String> rows = run("MATCH (n:l10) DETACH DELETE n RETURN n", "n");

      assertThat(rows).hasSize(L10_NODES);
      assertOnlyTargetLeft();
    }

    // Regression: #13653
    @Test
    void streamingIsKeptWhereNoSubqueryReadsAgain() {
      // the body runs once, on the one row the statement starts from
      assertThat(eagerMaterializeOf("CALL { MATCH (n:l10) RETURN n } DETACH DELETE n")).isFalse();
      // the body runs per row, but reads nothing of the graph
      assertThat(eagerMaterializeOf("UNWIND [1,2] AS x CALL (x) { RETURN x AS y } MATCH (n:l10 {i: y}) DELETE n")).isFalse();
      // an aggregating WITH reads every run of the body before the delete
      assertThat(eagerMaterializeOf(
          "UNWIND [1,2] AS x CALL (x) { MATCH (n:l10) RETURN n } WITH count(n) AS c MATCH (m:l10) DETACH DELETE m")).isFalse();
      // a bulk delete with no subquery
      assertThat(eagerMaterializeOf("MATCH (n:l10) DETACH DELETE n")).isFalse();

      assertThat(eagerMaterializeOf("UNWIND [1,2] AS x CALL (x) { MATCH (n:l10) RETURN n } DETACH DELETE n")).isTrue();
      assertThat(eagerMaterializeOf("MATCH (t:Target) CALL (t) { MATCH (n:l10) RETURN n } DETACH DELETE n")).isTrue();
      assertThat(eagerMaterializeOf("UNWIND [1,2] AS x CALL (x) { MATCH (n:l10) RETURN n } WITH x, n DETACH DELETE n")).isTrue();
      assertThat(eagerMaterializeOf(
          "UNWIND [1,2] AS x CALL (x) { RETURN COUNT { MATCH (m:l10) } AS c } MATCH (n:l10) DETACH DELETE n")).isTrue();
    }

    private List<String> expectedReportRows() {
      final List<String> expected = new ArrayList<>();
      for (final int alias1 : new int[] { 4, 3 })
        for (final int alias0 : new int[] { 2, 1 })
          for (int i = 0; i < L10_NODES; i++)
            expected.add(alias1 + "," + alias0);
      return expected;
    }

    /** The {@code eagerMaterialize} flag of the DELETE the statement is planned with, which no result shows by itself. */
    private boolean eagerMaterializeOf(final String cypher) {
      boolean eager = false;
      database.begin();
      try (final ResultSet rs = database.command("opencypher", "PROFILE " + cypher)) {
        while (rs.hasNext())
          rs.next();
        final ExecutionPlan plan = rs.getExecutionPlan().orElseThrow();
        boolean found = false;
        for (final ExecutionStep step : plan.getSteps())
          if (step instanceof DeleteStep deleteStep) {
            eager = eagerMaterializeFlag(deleteStep);
            found = true;
          }
        assertThat(found).as("a DELETE step in the plan of %s", cypher).isTrue();
      } finally {
        database.rollback();
      }
      return eager;
    }

    private static boolean eagerMaterializeFlag(final DeleteStep step) {
      try {
        final Field field = DeleteStep.class.getDeclaredField("eagerMaterialize");
        field.setAccessible(true);
        return field.getBoolean(step);
      } catch (final ReflectiveOperationException e) {
        throw new IllegalStateException(e);
      }
    }

    private List<String> run(final String query, final String... columns) {
      final List<String> rows = new ArrayList<>();
      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher", query)) {
          while (rs.hasNext()) {
            final Result row = rs.next();
            final StringBuilder line = new StringBuilder();
            for (final String column : columns) {
              if (!line.isEmpty())
                line.append(',');
              line.append((Object) row.getProperty(column));
            }
            rows.add(line.toString());
          }
        }
      });
      return rows;
    }

    private void assertOnlyTargetLeft() {
      assertThat(countNodes("l10")).isZero();
      assertThat(countNodes("Target")).isEqualTo(1L);
      try (final ResultSet rs = database.query("sql", "SELECT count(@rid) AS c FROM rt4")) {
        assertThat(rs.next().<Number>getProperty("c").longValue()).isZero();
      }
    }

    private long countNodes(final String label) {
      try (final ResultSet rs = database.query("sql", "SELECT count(@rid) AS c FROM " + label)) {
        return rs.next().<Number>getProperty("c").longValue();
      }
    }
  }

  /**
   * Regression test for issue #12521: a {@code DELETE r} (or {@code DETACH DELETE r}) of a relationship ran on the streaming
   * path, so the first pull batch deleted the relationship while a later MATCH expansion of the same edge list was still to
   * start for the next rows. The expansions of those rows no longer found it, and the statement answered (and ran every
   * following write clause for) fewer rows than Neo4j, silently: {@code MATCH (a:V {k:0}) UNWIND range(1, 500) AS i MATCH
   * (a)-[r:F]->(b) DELETE r RETURN i} answered 100 rows. Neo4j reads the rows of the MATCH to completion first.
   * <p>
   * What reaches an edge list again is whatever starts another expansion after the delete of an earlier row: a row source
   * ahead of the pattern (UNWIND, a CALL subquery, an earlier segment forwarded by a WITH) and a second relationship pattern
   * of the same segment. A bulk delete of a segment that is one relationship pattern fed by one scan reaches every
   * relationship once, so it stays on the streaming path, which holds no row in memory.
   *
   * @author lvca (l.garulli@arcadedata.com)
   */
  @Nested
  class DeleteRelationshipReExpansion extends TestHelper {
    private static final int FAN_OUT = 500;
    private static final int RING    = 300;

    private void createTypes() {
      database.getSchema().createVertexType("V");
      database.getSchema().createEdgeType("F");
    }

    /** The graph of the report: one relationship, k = 0 to k = 1. */
    private void createSingleRelationship() {
      createTypes();
      database.transaction(() -> database.command("opencypher", "CREATE (:V {k: 0})-[:F]->(:V {k: 1})"));
    }

    /** One vertex k = 0 with a relationship to each of the {@code fanOut} vertices k = 1..fanOut. */
    private void createFan(final int fanOut) {
      createTypes();
      database.transaction(() -> {
        database.command("opencypher", "UNWIND range(0, " + fanOut + ") AS i CREATE (:V {k: i})");
        database.command("opencypher", "MATCH (a:V {k: 0}), (b:V) WHERE b.k > 0 CREATE (a)-[:F]->(b)");
      });
    }

    /** {@link #RING} vertices k = 0..RING-1, each with one relationship to the vertex k + 1 (the last one to k = 0). */
    private void createRing() {
      createTypes();
      database.transaction(() -> {
        database.command("opencypher", "UNWIND range(0, " + (RING - 1) + ") AS i CREATE (:V {k: i})");
        database.command("opencypher", "MATCH (a:V), (b:V) WHERE b.k = (a.k + 1) % " + RING + " CREATE (a)-[:F]->(b)");
      });
    }

    private long countEdges() {
      try (final ResultSet rs = database.query("sql", "SELECT count(@rid) AS c FROM F")) {
        return rs.next().<Number>getProperty("c").longValue();
      }
    }

    private long rowsOf(final String cypher) {
      final long[] rows = { 0 };
      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher", cypher)) {
          while (rs.hasNext()) {
            rs.next();
            rows[0]++;
          }
        }
      });
      return rows[0];
    }

    /** The single count {@code c} the statement answers. */
    private long countedBy(final String cypher) {
      final long[] count = { 0 };
      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher", cypher)) {
          count[0] = rs.next().<Number>getProperty("c").longValue();
        }
      });
      return count[0];
    }

    /** The {@code eagerMaterialize} flag of the DELETE the statement is planned with, which no result shows by itself. */
    private boolean eagerMaterializeOf(final String cypher) {
      final boolean[] eager = { false };
      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher", "PROFILE " + cypher)) {
          while (rs.hasNext())
            rs.next();
          final ExecutionPlan plan = rs.getExecutionPlan().orElseThrow();
          for (final ExecutionStep step : plan.getSteps())
            if (step instanceof DeleteStep deleteStep) {
              eager[0] = eagerMaterializeFlag(deleteStep);
              return;
            }
          throw new IllegalStateException("No DeleteStep found in the execution plan of " + cypher);
        }
      });
      return eager[0];
    }

    private static boolean eagerMaterializeFlag(final DeleteStep step) {
      try {
        final Field field = DeleteStep.class.getDeclaredField("eagerMaterialize");
        field.setAccessible(true);
        return field.getBoolean(step);
      } catch (final ReflectiveOperationException e) {
        throw new IllegalStateException(e);
      }
    }

    // THE REPORT

    // Regression: #12521
    @Test
    void unwindBeforeTheExpansionKeepsEveryRow() {
      createSingleRelationship();
      assertThat(rowsOf("MATCH (a:V {k: 0}) UNWIND range(1, 500) AS i MATCH (a)-[r:F]->(b) DELETE r RETURN i")).isEqualTo(500);
      assertThat(countEdges()).isZero();
    }

    // Regression: #12521
    /** The clause in front keeps the statement on the steps; the optimizer plans the second MATCH of the forms without it. */
    @Test
    void unwindBeforeTheExpansionKeepsEveryRowOnTheSteps() {
      createSingleRelationship();
      assertThat(rowsOf(LegacySteps.FIRST_CLAUSE + "MATCH (a:V {k: 0}) UNWIND range(1, 500) AS i MATCH (a)-[r:F]->(b) DELETE r RETURN i"))
          .isEqualTo(500);
      assertThat(countEdges()).isZero();
    }

    // Regression: #12521
    @Test
    void detachDeleteAfterUnwindKeepsEveryRow() {
      createSingleRelationship();
      assertThat(rowsOf("MATCH (a:V {k: 0}) UNWIND range(1, 500) AS i MATCH (a)-[r:F]->(b) DETACH DELETE r RETURN i")).isEqualTo(500);
      assertThat(countEdges()).isZero();
    }

    // Regression: #12521
    @Test
    void unlabelledEndsKeepEveryRow() {
      createSingleRelationship();
      assertThat(rowsOf("MATCH (a {k: 0}) UNWIND range(1, 500) AS i MATCH (a)-[r]->(b) DELETE r RETURN i")).isEqualTo(500);
      assertThat(countEdges()).isZero();
    }

    // Regression: #12521
    /** The walk of an earlier relationship pattern forwarded by a WITH starts the expansion of the next one for every row. */
    @ParameterizedTest
    @ValueSource(strings = { "", LegacySteps.FIRST_CLAUSE })
    void expansionAfterAWithForwardingAWalkKeepsEveryRow(final String clauseBefore) {
      // the clause in front keeps the statement on the steps; without it the optimizer plans the MATCH
      createFan(50);
      assertThat(rowsOf(clauseBefore + "MATCH (a:V {k: 0})-[:F]->(b) WITH a MATCH (a)-[s:F]->(c) DELETE s RETURN 1 AS one")).isEqualTo(2500);
      assertThat(countEdges()).isZero();
    }

    // Regression: #12521
    /** Rows that an UNWIND produced before a WITH reach the expansion after it. */
    @Test
    void expansionAfterAWithForwardingAnUnwindKeepsEveryRow() {
      createSingleRelationship();
      assertThat(rowsOf("UNWIND range(1, 500) AS i WITH i MATCH (a:V {k: 0})-[r:F]->(b) DELETE r RETURN i")).isEqualTo(500);
      assertThat(countEdges()).isZero();
    }

    // Regression: #12521
    /** One line of the file per row, 500 of them: each row starts the expansion again. */
    @Test
    void expansionAfterALoadCsvKeepsEveryRow() throws IOException {
      createSingleRelationship();
      final Path dir = Files.createDirectories(Path.of("./target/test-data/cypher-delete-reexpansion-12521"));
      final Path file = dir.resolve("rows.csv");
      final StringBuilder csv = new StringBuilder("id\n");
      for (int i = 1; i <= 500; i++)
        csv.append(i).append('\n');
      Files.writeString(file, csv.toString());
      assertThat(rowsOf("LOAD CSV WITH HEADERS FROM '" + file.toAbsolutePath().toUri()
          + "' AS row MATCH (a:V {k: 0})-[r:F]->(b) DELETE r RETURN row.id AS id")).isEqualTo(500);
      assertThat(countEdges()).isZero();
    }

    // Regression: #12521
    @Test
    void expansionAfterAProcedureCallIsPlannedEager() {
      createFan(5);
      assertThat(eagerMaterializeOf("CALL meta.stats() YIELD value MATCH (a:V {k: 0})-[r:F]->(b) DELETE r")).isTrue();
    }

    // Regression: #12521
    @Test
    void expansionAfterACallSubqueryKeepsEveryRow() {
      createSingleRelationship();
      assertThat(rowsOf(
          "MATCH (a:V {k: 0}) CALL (a) { UNWIND range(1, 500) AS i RETURN i } MATCH (a)-[r:F]->(b) DELETE r RETURN i")).isEqualTo(500);
      assertThat(countEdges()).isZero();
    }

    // Regression: #12521
    /** The body of a FOREACH deletes per row, behind the expansions of the rows before it: a row after the first finds none. */
    @Test
    void foreachBodyDeletingTheRelationshipAfterAnUnwindKeepsEveryRow() {
      createSingleRelationship();
      assertThat(rowsOf(
          "MATCH (a:V {k: 0}) UNWIND range(1, 500) AS i MATCH (a)-[r:F]->(b) FOREACH (x IN [r] | DELETE x) RETURN i")).isEqualTo(500);
      assertThat(countEdges()).isZero();
    }

    // Regression: #12521
    /** The body of a CALL subquery runs per row of the walk behind it, and the rows must all be there when it does. */
    @Test
    void subqueryBodyDeletingTheRelationshipAfterAnUnwindKeepsEveryRow() {
      createSingleRelationship();
      assertThat(rowsOf(
          "MATCH (a:V {k: 0}) UNWIND range(1, 500) AS i MATCH (a)-[r:F]->(b) CALL (r) { DELETE r } RETURN i")).isEqualTo(500);
      assertThat(countEdges()).isZero();
    }

    // Regression: #12521
    @Test
    void foreachBodyOverASinglePatternStaysStreaming() {
      createFan(5);
      // the FOREACH is no DeleteStep: reading its rows first is what the heap limit would refuse. The rows a FOREACH followed by
      // a RETURN holds until every row has written (issue #13141) are turned off here, so only the read ahead of the MATCH is
      // what the limit can refuse
      database.getConfiguration().setValue(GlobalConfiguration.QUERY_MAX_HEAP_ELEMENTS_ALLOWED_PER_OP, 3L);
      database.getConfiguration().setValue(GlobalConfiguration.OPENCYPHER_FOREACH_EAGER_READ, false);
      assertThat(countedBy("MATCH (a:V {k: 0})-[r:F]->(b) FOREACH (x IN [r] | DELETE x) RETURN count(*) AS c")).isEqualTo(5);
      assertThat(countEdges()).isZero();
    }

    // A SECOND RELATIONSHIP PATTERN OF THE SEGMENT

    // Regression: #12521
    /** Two MATCH clauses, planned by the optimizer: the second reads the edge list of {@code a} for every row of the first. */
    @Test
    void secondMatchClauseReadingTheSameEdgeListKeepsEveryRow() {
      createFan(50);
      assertThat(rowsOf("MATCH (a:V {k: 0})-[r:F]->(b) MATCH (a)-[s:F]->(c) DELETE r RETURN 1 AS one")).isEqualTo(2500);
      assertThat(countEdges()).isZero();
    }

    // Regression: #12521
    @Test
    void secondMatchClauseOfUnlabelledNodesKeepsEveryRow() {
      createFan(50);
      assertThat(rowsOf("MATCH (a {k: 0})-[r]->(b) MATCH (a)-[s]->(c) DELETE r RETURN 1 AS one")).isEqualTo(2500);
      assertThat(countEdges()).isZero();
    }

    // Regression: #12521
    @Test
    void secondPatternOfTheSameMatchKeepsEveryRow() {
      createFan(50);
      // a relationship is matched once per MATCH clause: 50 x 49 pairs
      assertThat(rowsOf("MATCH (a:V {k: 0})-[r:F]->(b), (a)-[s:F]->(c) DELETE r RETURN 1 AS one")).isEqualTo(2450);
      assertThat(countEdges()).isZero();
    }

    // Regression: #12521
    @Test
    void detachDeleteOfTheFirstRelationshipOfTwoKeepsEveryRow() {
      createFan(50);
      assertThat(rowsOf("MATCH (a:V {k: 0})-[r:F]->(b) MATCH (a)-[s:F]->(c) DETACH DELETE r RETURN 1 AS one")).isEqualTo(2500);
      assertThat(countEdges()).isZero();
    }

    // Regression: #12521
    /** The delete names the second relationship: the rows of the first one still reach the walk of the second. */
    @Test
    void deleteOfTheSecondRelationshipOfTwoKeepsEveryRow() {
      createFan(50);
      assertThat(rowsOf("MATCH (a:V {k: 0})-[r:F]->(b) MATCH (a)-[s:F]->(c) DELETE s RETURN 1 AS one")).isEqualTo(2500);
      assertThat(countEdges()).isZero();
    }

    // Regression: #12521
    /**
     * One path of two hops over a ring: the row of the relationship r(i) also reads r(i + 1), which an earlier row deleted for
     * the one that closes the ring. Neo4j answers a row per relationship.
     */
    @Test
    void twoHopsOfOnePathOverARingKeepEveryRow() {
      createRing();
      assertThat(rowsOf("MATCH (a:V)-[r:F]->(b:V)-[s:F]->(c:V) DELETE r RETURN 1 AS one")).isEqualTo(RING);
      assertThat(countEdges()).isZero();
    }

    // Regression: #12521
    /** A relationship matched without a direction is reached from both of its ends: one row per end, as Neo4j answers. */
    @Test
    void undirectedPatternReachesEveryRelationshipFromBothEnds() {
      createRing();
      assertThat(rowsOf("MATCH (a:V)-[r:F]-(b:V) DELETE r RETURN 1 AS one")).isEqualTo(2 * RING);
      assertThat(countEdges()).isZero();
    }

    // Regression: #12521
    @Test
    void undirectedPatternOfUnlabelledNodesReachesEveryRelationshipFromBothEnds() {
      createRing();
      assertThat(rowsOf("MATCH ()-[r:F]-() DELETE r RETURN 1 AS one")).isEqualTo(2 * RING);
      assertThat(countEdges()).isZero();
    }

    // THE SHAPES THAT REACH EVERY RELATIONSHIP ONCE STAY ON THE STREAMING PATH

    // Regression: #12521
    @Test
    void bulkDeleteOfEveryRelationshipStaysStreaming() {
      createFan(FAN_OUT);
      database.getConfiguration().setValue(GlobalConfiguration.QUERY_MAX_HEAP_ELEMENTS_ALLOWED_PER_OP, 10L);
      // counted in the statement: a row per relationship in the answer would be held under the same limit
      assertThat(countedBy("MATCH ()-[r:F]->() DELETE r RETURN count(*) AS c")).isEqualTo(FAN_OUT);
      assertThat(countEdges()).isZero();
    }

    // Regression: #12521
    @Test
    void bulkDetachDeleteOfEveryRelationshipStaysStreaming() {
      createFan(FAN_OUT);
      database.getConfiguration().setValue(GlobalConfiguration.QUERY_MAX_HEAP_ELEMENTS_ALLOWED_PER_OP, 10L);
      assertThat(countedBy("MATCH (a:V {k: 0})-[r:F]->(b) DETACH DELETE r RETURN count(*) AS c")).isEqualTo(FAN_OUT);
      assertThat(countEdges()).isZero();
    }

    // Regression: #12521
    @Test
    void deleteOfARelationshipOfOnePatternIsPlannedStreaming() {
      createFan(5);
      assertThat(eagerMaterializeOf("MATCH ()-[r:F]->() DELETE r")).isFalse();
    }

    // Regression: #12521
    @Test
    void deleteOfARelationshipAfterANodeOnlyMatchIsPlannedStreaming() {
      createFan(5);
      assertThat(eagerMaterializeOf("MATCH (a:V {k: 0}) MATCH (a)-[r:F]->(b) DELETE r")).isFalse();
    }

    // Regression: #12521
    /** A WITH over no row but the one the statement starts from hands the expansion that one row. */
    @Test
    void deleteAfterALeadingWithIsPlannedStreaming() {
      createFan(5);
      assertThat(eagerMaterializeOf("WITH 0 AS x MATCH (a:V {k: x})-[r:F]->(b) DELETE r")).isFalse();
    }

    // Regression: #12521
    /** An aggregation without a grouping key answers one row, whatever it read. */
    @Test
    void deleteAfterAnAggregatingWithOfOneRowIsPlannedStreaming() {
      createFan(5);
      assertThat(eagerMaterializeOf("MATCH (n:V) WITH count(n) AS c MATCH (a:V {k: 0})-[r:F]->(b) DELETE r")).isFalse();
    }

    // Regression: #12521
    /** A WITH over rows hands the expansion that many rows, and a property of them is no proof that none repeats. */
    @Test
    void deleteAfterAWithOverRowsIsPlannedEager() {
      createFan(5);
      assertThat(eagerMaterializeOf("MATCH (n:V) WITH n.k AS k MATCH (a:V {k: k})-[r:F]->(b) DELETE r")).isTrue();
    }

    // Regression: #12521
    /** The row of the delete carries the relationship already: nothing starts another expansion behind the walk. */
    @Test
    void deleteOfARelationshipForwardedByAWithIsPlannedStreaming() {
      createFan(5);
      assertThat(eagerMaterializeOf("MATCH (a:V {k: 0})-[r:F]->(b) WITH r DELETE r")).isFalse();
    }

    // THE SHAPES THAT START ANOTHER EXPANSION ARE READ FIRST, UNDER THE HEAP LIMIT

    // Regression: #12521
    @Test
    void deleteBehindAnUnwindReadsItsRowsUnderTheHeapLimit() {
      createSingleRelationship();
      database.getConfiguration().setValue(GlobalConfiguration.QUERY_MAX_HEAP_ELEMENTS_ALLOWED_PER_OP, 10L);
      assertThatThrownBy(() -> rowsOf("MATCH (a:V {k: 0}) UNWIND range(1, 500) AS i MATCH (a)-[r:F]->(b) DELETE r RETURN i"))
          .isInstanceOf(CommandExecutionException.class)
          .hasMessageContaining(GlobalConfiguration.QUERY_MAX_HEAP_ELEMENTS_ALLOWED_PER_OP.getKey());
      assertThat(countEdges()).as("the failed delete was rolled back").isEqualTo(1);
    }

    // Regression: #12521
    @Test
    void deleteBehindASecondMatchIsPlannedEager() {
      createFan(5);
      assertThat(eagerMaterializeOf("MATCH (a:V {k: 0})-[r:F]->(b) MATCH (a)-[s:F]->(c) DELETE r")).isTrue();
    }
  }

  /**
   * Regression test for issue #6631: the eager-materialization gate that {@code DeleteStep}/{@code
   * ForeachStep} use to guard against issue #6491 (a disconnected-pattern MATCH re-observing an
   * already-deleted entity across output rows) was scoped to the whole statement rather than to the MATCH
   * clause(s) actually feeding a given DELETE/FOREACH segment. A multi-segment statement (WITH-separated
   * MATCH/write pairs) where any segment happens to contain an unrelated, incidental disconnected-pattern
   * MATCH forced every DELETE/FOREACH in the statement onto the eager, whole-row-set-buffered path, even a
   * bulk delete elsewhere that has nothing to do with the disconnected pattern.
   * <p>
   * The straightforward fix - clear the tracked MATCH clauses at every WITH boundary - has its own gap:
   * a WITH that plainly forwards a variable bound by a disconnected-pattern MATCH (e.g. {@code WITH n, o})
   * does not resolve the #6491 hazard for that variable, since rows out of a disconnected-pattern MATCH
   * still flow one at a time through a non-aggregating WITH. {@code CypherExecutionPlan} guards against
   * this with a persistent "tainted variable" set: once a segment is found disconnected, its variables stay
   * tainted for the rest of the statement, and a later DELETE/FOREACH is still eagerly materialized if it
   * targets one of them - regardless of how many WITH clauses forwarded it in between.
   * <p>
   * These tests read the private {@code eagerMaterialize} field off the built {@code DeleteStep}/{@code
   * ForeachStep} via reflection - the flag has no other externally observable effect short of a memory
   * measurement, since both the eager and the streaming path delete the same rows and return the same
   * results.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class DeleteSegmentScopedEagerMaterialization {
    private Database database;

    @AfterEach
    void tearDown() {
      if (database != null) {
        if (database.isOpen())
          database.drop();
        database = null;
      }
    }

    private static boolean eagerMaterializeOf(final Object step) {
      try {
        final Field field = step.getClass().getDeclaredField("eagerMaterialize");
        field.setAccessible(true);
        return field.getBoolean(step);
      } catch (final ReflectiveOperationException e) {
        throw new IllegalStateException(e);
      }
    }

    private static <T> T findStep(final ResultSet result, final Class<T> type) {
      final Optional<ExecutionPlan> plan = result.getExecutionPlan();
      assertThat(plan).isPresent();
      for (final ExecutionStep step : plan.get().getSteps())
        if (type.isInstance(step))
          return type.cast(step);
      throw new IllegalStateException("No " + type.getSimpleName() + " found in execution plan");
    }

    // Regression: #6631
    @Test
    void deleteUnrelatedToAnEarlierSegmentsDisconnectedMatchIsNotEagerlyMaterialized() {
      database = new DatabaseFactory("./target/databases/testopencypher-issue6631-delete-unrelated").create();

      database.transaction(() -> {
        database.command("opencypher", "CREATE (:Tag {name: 'x'})");
        database.command("opencypher", "CREATE (:Tag {name: 'y'})");
        database.command("opencypher", "CREATE (:Big {id: 1})");
        database.command("opencypher", "CREATE (:Big {id: 2})");
      });

      database.transaction(() -> {
        try (ResultSet result = database.command("opencypher",
            "PROFILE MATCH (a:Tag {name: 'x'}), (b:Tag {name: 'y'}) WITH a, b "
                + "MATCH (n:Big) DETACH DELETE n")) {
          while (result.hasNext())
            result.next();

          final DeleteStep deleteStep = findStep(result, DeleteStep.class);
          assertThat(eagerMaterializeOf(deleteStep))
              .withFailMessage("DELETE fed only by a connected MATCH must not pay the eager-materialization "
                  + "cost just because an earlier, unrelated WITH-separated segment has a "
                  + "disconnected-pattern MATCH")
              .isFalse();
        }
      });

      try (ResultSet remaining = database.query("opencypher", "MATCH (n:Big) RETURN n")) {
        assertThat(remaining.hasNext()).isFalse();
      }
    }

    // Regression: #6631
    @Test
    void deleteDirectlyFedByADisconnectedMatchStillEagerlyMaterializes() {
      database = new DatabaseFactory("./target/databases/testopencypher-issue6631-delete-direct").create();

      database.transaction(() -> {
        database.command("opencypher", "CREATE (:Loop {tag: null})");
        database.command("opencypher", "CREATE (:Other {id: 1})");
        database.command("opencypher", "CREATE (:Other {id: 2})");
        database.command("opencypher", "CREATE (:Other {id: 3})");
        database.command("opencypher", "MATCH (n:Loop) CREATE (n)-[:SELF]->(n)");
      });

      database.transaction(() -> {
        try (ResultSet result = database.command("opencypher",
            "PROFILE MATCH (o:Other), (n:Loop)<-[:SELF]-(n) WHERE n.tag IS NULL "
                + "DETACH DELETE n RETURN o.id AS id")) {
          while (result.hasNext())
            result.next();

          final DeleteStep deleteStep = findStep(result, DeleteStep.class);
          assertThat(eagerMaterializeOf(deleteStep))
              .withFailMessage("DELETE fed by a disconnected-pattern MATCH in its own segment must keep "
                  + "eagerly materializing - regression guard for issue #6491")
              .isTrue();
        }
      });
    }

    // Regression: #6631
    @ParameterizedTest
    @ValueSource(strings = { "", LegacySteps.FIRST_CLAUSE })
    void deleteOfADisconnectedMatchsOwnVariableForwardedThroughAPassthroughWithStillEagerlyMaterializes(final String clauseBefore) {
      // the clause in front keeps the statement on the steps; without it the optimizer plans the MATCH
      database = new DatabaseFactory("./target/databases/testopencypher-issue6631-delete-passthrough").create();

      database.transaction(() -> {
        database.command("opencypher", "CREATE (:Loop {tag: null})");
        database.command("opencypher", "CREATE (:Other {id: 1})");
        database.command("opencypher", "CREATE (:Other {id: 2})");
        database.command("opencypher", "CREATE (:Other {id: 3})");
        database.command("opencypher", "MATCH (n:Loop) CREATE (n)-[:SELF]->(n)");
      });

      database.transaction(() -> {
        try (ResultSet result = database.command("opencypher",
            "PROFILE " + clauseBefore + "MATCH (o:Other), (n:Loop)<-[:SELF]-(n) WHERE n.tag IS NULL "
                + "WITH n, o "
                + "DETACH DELETE n RETURN o.id AS id")) {
          while (result.hasNext())
            result.next();

          final DeleteStep deleteStep = findStep(result, DeleteStep.class);
          assertThat(eagerMaterializeOf(deleteStep))
              .withFailMessage("A WITH that plainly forwards a disconnected-pattern MATCH's own variable "
                  + "(WITH n, o) does not neutralize the issue #6491 hazard for that variable - a DELETE of "
                  + "it downstream of the WITH must still eagerly materialize")
              .isTrue();
        }
      });
    }

    // Regression: #6631
    /**
     * Same hazard as {@link #deleteOfADisconnectedMatchsOwnVariableForwardedThroughAPassthroughWithStillEagerlyMaterializes()},
     * but the forwarded, tainted variable is a relationship bound by the disconnected MATCH rather than a
     * node - {@code closeMatchSegment()} must taint relationship variables too, not just node variables,
     * since a disconnected MATCH can rebind the same underlying edge across rows exactly as it can a
     * vertex (see {@code DeleteStep}'s own {@code eagerMaterialize} field doc).
     */
    @Test
    void deleteOfADisconnectedMatchsOwnRelationshipVariableForwardedThroughAPassthroughWithStillEagerlyMaterializes() {
      database = new DatabaseFactory("./target/databases/testopencypher-issue6631-delete-rel-passthrough").create();

      database.transaction(() -> {
        database.command("opencypher", "CREATE (:A)-[:REL]->(:B)");
        database.command("opencypher", "CREATE (:Other {id: 1})");
        database.command("opencypher", "CREATE (:Other {id: 2})");
        database.command("opencypher", "CREATE (:Other {id: 3})");
      });

      database.transaction(() -> {
        try (ResultSet result = database.command("opencypher",
            "PROFILE MATCH (a:A)-[r:REL]->(b:B), (o:Other) "
                + "WITH r, o "
                + "DELETE r RETURN o.id AS id")) {
          while (result.hasNext())
            result.next();

          final DeleteStep deleteStep = findStep(result, DeleteStep.class);
          assertThat(eagerMaterializeOf(deleteStep))
              .withFailMessage("A WITH that plainly forwards a disconnected-pattern MATCH's own relationship "
                  + "variable (WITH r, o) does not neutralize the issue #6491 hazard for that variable - a "
                  + "DELETE of it downstream of the WITH must still eagerly materialize")
              .isTrue();
        }
      });

      try (ResultSet remaining = database.query("opencypher", "MATCH ()-[r:REL]->() RETURN r")) {
        assertThat(remaining.hasNext()).isFalse();
      }
    }

    // Regression: #6631
    /**
     * Same hazard as {@link #deleteOfADisconnectedMatchsOwnVariableForwardedThroughAPassthroughWithStillEagerlyMaterializes()},
     * but the passthrough is spelled {@code WITH *} instead of naming the forwarded variables. {@code
     * propagateTaintThroughRenames()} explicitly skips star items (there is no single expression/alias pair
     * to inspect), so this pins down that the direct, same-name taint {@code closeMatchSegment()} already
     * applies is what covers this shape - not the rename-propagation logic.
     */
    @Test
    void deleteOfADisconnectedMatchsOwnVariableForwardedThroughAStarWithStillEagerlyMaterializes() {
      database = new DatabaseFactory("./target/databases/testopencypher-issue6631-delete-star").create();

      database.transaction(() -> {
        database.command("opencypher", "CREATE (:Loop {tag: null})");
        database.command("opencypher", "CREATE (:Other {id: 1})");
        database.command("opencypher", "CREATE (:Other {id: 2})");
        database.command("opencypher", "CREATE (:Other {id: 3})");
        database.command("opencypher", "MATCH (n:Loop) CREATE (n)-[:SELF]->(n)");
      });

      database.transaction(() -> {
        try (ResultSet result = database.command("opencypher",
            "PROFILE MATCH (o:Other), (n:Loop)<-[:SELF]-(n) WHERE n.tag IS NULL "
                + "WITH * "
                + "DETACH DELETE n RETURN o.id AS id")) {
          while (result.hasNext())
            result.next();

          final DeleteStep deleteStep = findStep(result, DeleteStep.class);
          assertThat(eagerMaterializeOf(deleteStep))
              .withFailMessage("A WITH * that forwards everything unchanged does not neutralize the issue "
                  + "#6491 hazard for a disconnected-pattern MATCH's own variable - a DELETE of it "
                  + "downstream of the WITH must still eagerly materialize")
              .isTrue();
        }
      });
    }

    // Regression: #6631
    @Test
    void foreachDeleteUnrelatedToAnEarlierSegmentsDisconnectedMatchIsNotEagerlyMaterialized() {
      database = new DatabaseFactory("./target/databases/testopencypher-issue6631-foreach-unrelated").create();

      database.transaction(() -> {
        database.command("opencypher", "CREATE (:Tag {name: 'x'})");
        database.command("opencypher", "CREATE (:Tag {name: 'y'})");
        database.command("opencypher", "CREATE (:Big {id: 1})");
        database.command("opencypher", "CREATE (:Big {id: 2})");
      });

      database.transaction(() -> {
        try (ResultSet result = database.command("opencypher",
            // one row reaches the second MATCH: with more than one it binds the nodes again for each, and is read first (#15817)
            "PROFILE MATCH (a:Tag {name: 'x'}), (b:Tag {name: 'y'}) WITH count(*) AS c "
                + "MATCH (n:Big) FOREACH (x IN [1] | DETACH DELETE n)")) {
          while (result.hasNext())
            result.next();

          final ForeachStep foreachStep = findStep(result, ForeachStep.class);
          assertThat(eagerMaterializeOf(foreachStep))
              .withFailMessage("FOREACH DELETE fed only by a connected MATCH must not pay the "
                  + "eager-materialization cost just because an earlier, unrelated WITH-separated segment "
                  + "has a disconnected-pattern MATCH")
              .isFalse();
        }
      });

      try (ResultSet remaining = database.query("opencypher", "MATCH (n:Big) RETURN n")) {
        assertThat(remaining.hasNext()).isFalse();
      }
    }

    // Regression: #6631
    @Test
    void foreachDeleteDirectlyFedByADisconnectedMatchStillEagerlyMaterializes() {
      database = new DatabaseFactory("./target/databases/testopencypher-issue6631-foreach-direct").create();

      database.transaction(() -> {
        database.command("opencypher", "CREATE (:Loop {tag: null})");
        database.command("opencypher", "CREATE (:Other {id: 1})");
        database.command("opencypher", "CREATE (:Other {id: 2})");
        database.command("opencypher", "CREATE (:Other {id: 3})");
        database.command("opencypher", "MATCH (n:Loop) CREATE (n)-[:SELF]->(n)");
      });

      database.transaction(() -> {
        try (ResultSet result = database.command("opencypher",
            "PROFILE MATCH (o:Other), (n:Loop)<-[:SELF]-(n) WHERE n.tag IS NULL "
                + "FOREACH (x IN [1] | DETACH DELETE n) RETURN o.id AS id")) {
          while (result.hasNext())
            result.next();

          final ForeachStep foreachStep = findStep(result, ForeachStep.class);
          assertThat(eagerMaterializeOf(foreachStep))
              .withFailMessage("FOREACH DELETE fed by a disconnected-pattern MATCH in its own segment must "
                  + "keep eagerly materializing - regression guard for issue #6491")
              .isTrue();
        }
      });
    }

    // Regression: #6631
    @Test
    void foreachDeleteOfADisconnectedMatchsOwnVariableForwardedThroughAPassthroughWithStillEagerlyMaterializes() {
      database = new DatabaseFactory("./target/databases/testopencypher-issue6631-foreach-passthrough").create();

      database.transaction(() -> {
        database.command("opencypher", "CREATE (:Loop {tag: null})");
        database.command("opencypher", "CREATE (:Other {id: 1})");
        database.command("opencypher", "CREATE (:Other {id: 2})");
        database.command("opencypher", "CREATE (:Other {id: 3})");
        database.command("opencypher", "MATCH (n:Loop) CREATE (n)-[:SELF]->(n)");
      });

      database.transaction(() -> {
        try (ResultSet result = database.command("opencypher",
            "PROFILE MATCH (o:Other), (n:Loop)<-[:SELF]-(n) WHERE n.tag IS NULL "
                + "WITH n, o "
                + "FOREACH (x IN [1] | DETACH DELETE n) RETURN o.id AS id")) {
          while (result.hasNext())
            result.next();

          final ForeachStep foreachStep = findStep(result, ForeachStep.class);
          assertThat(eagerMaterializeOf(foreachStep))
              .withFailMessage("A WITH that plainly forwards a disconnected-pattern MATCH's own variable "
                  + "(WITH n, o) does not neutralize the issue #6491 hazard for that variable - a FOREACH "
                  + "DELETE of it downstream of the WITH must still eagerly materialize")
              .isTrue();
        }
      });
    }

    // Regression: #6631
    /**
     * Same hazard as {@link #deleteOfADisconnectedMatchsOwnVariableForwardedThroughAPassthroughWithStillEagerlyMaterializes()},
     * but the WITH renames the tainted variable ({@code WITH n AS m}) instead of forwarding it under the
     * same name - a rename doesn't change how rows flow either, so it must not lose the taint. Without
     * {@code propagateTaintThroughRenames()}, {@code closeMatchSegment()} taints {@code n} but a later
     * {@code DELETE m} checks {@code m} against the taint set and finds nothing.
     */
    @Test
    void deleteOfADisconnectedMatchsOwnVariableRenamedThroughWithStillEagerlyMaterializes() {
      database = new DatabaseFactory("./target/databases/testopencypher-issue6631-delete-rename").create();

      database.transaction(() -> {
        database.command("opencypher", "CREATE (:Loop {tag: null})");
        database.command("opencypher", "CREATE (:Other {id: 1})");
        database.command("opencypher", "CREATE (:Other {id: 2})");
        database.command("opencypher", "CREATE (:Other {id: 3})");
        database.command("opencypher", "MATCH (n:Loop) CREATE (n)-[:SELF]->(n)");
      });

      database.transaction(() -> {
        try (ResultSet result = database.command("opencypher",
            "PROFILE MATCH (o:Other), (n:Loop)<-[:SELF]-(n) WHERE n.tag IS NULL "
                + "WITH n AS m, o "
                + "DETACH DELETE m RETURN o.id AS id")) {
          while (result.hasNext())
            result.next();

          final DeleteStep deleteStep = findStep(result, DeleteStep.class);
          assertThat(eagerMaterializeOf(deleteStep))
              .withFailMessage("A WITH that renames a disconnected-pattern MATCH's own variable "
                  + "(WITH n AS m) does not neutralize the issue #6491 hazard for it - a DELETE of the new "
                  + "name downstream of the WITH must still eagerly materialize")
              .isTrue();
        }
      });
    }

    // Regression: #6631
    /** Same as above, but renaming the disconnected MATCH's relationship variable rather than a node. */
    @Test
    void deleteOfADisconnectedMatchsOwnRelationshipVariableRenamedThroughWithStillEagerlyMaterializes() {
      database = new DatabaseFactory("./target/databases/testopencypher-issue6631-delete-rel-rename").create();

      database.transaction(() -> {
        database.command("opencypher", "CREATE (:A)-[:REL]->(:B)");
        database.command("opencypher", "CREATE (:Other {id: 1})");
        database.command("opencypher", "CREATE (:Other {id: 2})");
        database.command("opencypher", "CREATE (:Other {id: 3})");
      });

      database.transaction(() -> {
        try (ResultSet result = database.command("opencypher",
            "PROFILE MATCH (a:A)-[r:REL]->(b:B), (o:Other) "
                + "WITH r AS r2, o "
                + "DELETE r2 RETURN o.id AS id")) {
          while (result.hasNext())
            result.next();

          final DeleteStep deleteStep = findStep(result, DeleteStep.class);
          assertThat(eagerMaterializeOf(deleteStep))
              .withFailMessage("A WITH that renames a disconnected-pattern MATCH's own relationship "
                  + "variable (WITH r AS r2) does not neutralize the issue #6491 hazard for it - a DELETE "
                  + "of the new name downstream of the WITH must still eagerly materialize")
              .isTrue();
        }
      });

      try (ResultSet remaining = database.query("opencypher", "MATCH ()-[r:REL]->() RETURN r")) {
        assertThat(remaining.hasNext()).isFalse();
      }
    }

    // Regression: #6631
    /**
     * Backs the comment on {@code CypherExecutionPlan.buildExecutionStepsLegacy()}'s DELETE construction
     * site, which leaves it using the unscoped, statement-wide {@code matchClausesHaveDisconnectedPatterns
     * (statement.getMatchClauses())} rather than this issue's segment-scoped fix: that is only safe if a
     * multi-segment, WITH-separated MATCH/DELETE statement - the shape #6631 is about - can never actually
     * reach that method, because {@code CypherExecutionPlan.buildExecutionSteps()} only falls back to it
     * when {@code statement.getClausesInOrder()} is null or empty. Parses the same query shape used by
     * {@link #deleteUnrelatedToAnEarlierSegmentsDisconnectedMatchIsNotEagerlyMaterialized()} through the
     * real production parser and asserts {@code getClausesInOrder()} is populated, confirming the premise
     * with an executable check rather than an unverified comment.
     */
    @Test
    void aMultiSegmentWithSeparatedStatementAlwaysPopulatesClausesInOrder() {
      final CypherStatement statement = new Cypher25AntlrParser().parse(
          "MATCH (a:Tag {name: 'x'}), (b:Tag {name: 'y'}) WITH a, b MATCH (n:Big) DETACH DELETE n");

      assertThat(statement.getClausesInOrder())
          .withFailMessage("A multi-segment, WITH-separated MATCH/DELETE statement must populate "
              + "getClausesInOrder() when parsed through the real parser - otherwise "
              + "buildExecutionStepsLegacy()'s unscoped DELETE construction site would be reachable for "
              + "exactly the shape issue #6631 is about")
          .isNotNull()
          .isNotEmpty();
    }
  }

  /**
   * Regression test for issue #13673: a DELETE of a node bound by a MATCH that runs again for each row of a row source before it
   * (an UNWIND, rows repeated across a WITH, a second MATCH clause) deleted each row's node as soon as it pulled the row. The
   * delete pulls the rows in batches of 100, so the MATCH of the rows of the second batch no longer found the nodes the first
   * batch had deleted, and the statement answered (and ran every following clause for) fewer rows than Neo4j, silently: {@code
   * UNWIND range(1, 200) AS x MATCH (n:l10 {i: x % 33 + 1}) DETACH DELETE n RETURN x} answered 100 rows instead of 200. Neo4j
   * reads the rows of the MATCH to completion first (its Eager operator).
   * <p>
   * The rows are not held in memory for it: the DELETE keeps streaming them, notes the nodes they delete, and deletes them once
   * its input is used up. Only when a clause after the DELETE reads the graph again are the rows read first.
   *
   * @author robfrank (ro.franchini@gmail.com)
   */
  @Nested
  class DelayedNodeDelete extends TestHelper {
    private static final int L10_NODES = 33;
    private static final int ROWS      = 200;

    @BeforeEach
    void createGraph() {
      database.transaction(() -> {
        database.command("opencypher", "UNWIND range(1, 33) AS i CREATE (:l10 {i: i})");
        database.command("opencypher", "CREATE (:l10 {k2: true})-[:rt4]->(:Target)");
      });
    }

    // Regression: #13673
    @Test
    void detachDeleteAnswersEveryRow() {
      final List<String> rows = run("UNWIND range(1, 200) AS x MATCH (n:l10 {i: x % 33 + 1}) DETACH DELETE n RETURN x");

      assertThat(rows).hasSize(ROWS);
      assertThat(rows).isEqualTo(expectedRows());
      assertOnlyUnmatchedLeft();
    }

    // Regression: #13673
    /** The clause in front keeps the statement on the steps; the optimizer plans the MATCH of the forms without it. */
    @Test
    void detachDeleteAnswersEveryRowOnTheSteps() {
      final List<String> rows = run(
          LegacySteps.FIRST_CLAUSE + "UNWIND range(1, 200) AS x MATCH (n:l10 {i: x % 33 + 1}) DETACH DELETE n RETURN x");

      assertThat(rows).isEqualTo(expectedRows());
      assertOnlyUnmatchedLeft();
    }

    // Regression: #13673
    @Test
    void plainDeleteAnswersEveryRow() {
      final List<String> rows = run("UNWIND range(1, 200) AS x MATCH (n:l10 {i: x % 33 + 1}) DELETE n RETURN x");

      assertThat(rows).isEqualTo(expectedRows());
      assertOnlyUnmatchedLeft();
    }

    // Regression: #13673
    @Test
    void whereFormAnswersEveryRow() {
      final List<String> rows = run("UNWIND range(1, 200) AS x MATCH (n:l10) WHERE n.i = x % 33 + 1 DETACH DELETE n RETURN x");

      assertThat(rows).isEqualTo(expectedRows());
      assertOnlyUnmatchedLeft();
    }

    // Regression: #13673
    @Test
    void eachNodeIsDeletedAndCountedOnce() {
      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher",
            "UNWIND range(1, 200) AS x MATCH (n:l10 {i: x % 33 + 1}) DETACH DELETE n RETURN x")) {
          int count = 0;
          while (rs.hasNext()) {
            rs.next();
            count++;
          }
          assertThat(count).isEqualTo(ROWS);
          assertThat(rs.getStatistics().orElseThrow().getNodesDeleted()).isEqualTo(L10_NODES);
        }
      });
      assertOnlyUnmatchedLeft();
    }

    // Regression: #13673
    @Test
    void rowsRepeatedAcrossAWith() {
      final List<String> rows = run(
          "UNWIND range(1, 200) AS x WITH x % 33 + 1 AS k, x MATCH (n:l10 {i: k}) DETACH DELETE n RETURN x");

      assertThat(rows).isEqualTo(expectedRows());
      assertOnlyUnmatchedLeft();
    }

    // Regression: #13673
    @ParameterizedTest
    @ValueSource(strings = { "", LegacySteps.FIRST_CLAUSE })
    void matchForwardedByAWithBeforeTheDelete(final String clauseBefore) {
      // the clause in front keeps the statement on the steps; without it the optimizer plans the MATCH
      final List<String> rows = run(
          clauseBefore + "UNWIND range(1, 200) AS x MATCH (n:l10 {i: x % 33 + 1}) WITH x, n DETACH DELETE n RETURN x");

      assertThat(rows).isEqualTo(expectedRows());
      assertOnlyUnmatchedLeft();
    }

    // Regression: #13673
    @ParameterizedTest
    @ValueSource(strings = { "", LegacySteps.FIRST_CLAUSE })
    void whereFormForwardedByAWithBeforeTheDelete(final String clauseBefore) {
      // the clause in front keeps the statement on the steps; without it the optimizer plans the MATCH
      final List<String> rows = run(
          clauseBefore + "UNWIND range(1, 200) AS x MATCH (n:l10) WHERE n.i = x % 33 + 1 WITH x, n DETACH DELETE n RETURN x");

      assertThat(rows).isEqualTo(expectedRows());
      assertOnlyUnmatchedLeft();
    }

    // Regression: #13673
    @ParameterizedTest
    @ValueSource(strings = { "", LegacySteps.FIRST_CLAUSE })
    void forwardedByTwoWithsBeforeTheDelete(final String clauseBefore) {
      // the clause in front keeps the statement on the steps; without it the optimizer plans the MATCH
      final List<String> rows = run(
          clauseBefore + "UNWIND range(1, 200) AS x MATCH (n:l10) WHERE n.i = x % 33 + 1 WITH x, n WITH x, n DELETE n RETURN x");

      assertThat(rows).isEqualTo(expectedRows());
      assertOnlyUnmatchedLeft();
    }

    // Regression: #13673
    @Test
    void outerMatchAheadOfACorrelatedMatch() {
      final List<String> rows = run(
          "MATCH (t:Target) UNWIND range(1, 200) AS x MATCH (n:l10) WHERE n.i = x % 33 + 1 DETACH DELETE n RETURN x");

      assertThat(rows).isEqualTo(expectedRows());
      assertOnlyUnmatchedLeft();
    }

    // Regression: #13673
    @Test
    void secondMatchClauseRunsForEachRowOfTheFirst() {
      database.transaction(() -> database.command("opencypher", "UNWIND range(1, 200) AS x CREATE (:Src {k: x % 33 + 1, x: x})"));

      final List<String> rows = run("MATCH (s:Src) MATCH (n:l10 {i: s.k}) DETACH DELETE n RETURN s.x AS x ORDER BY x");

      assertThat(rows).isEqualTo(expectedRows());
      assertOnlyUnmatchedLeft();
    }

    // Regression: #13673
    @Test
    void limitStillDeletesEveryNode() {
      final List<String> rows = run("UNWIND range(1, 200) AS x MATCH (n:l10 {i: x % 33 + 1}) DETACH DELETE n RETURN x LIMIT 5");

      assertThat(rows).hasSize(5);
      assertOnlyUnmatchedLeft();
    }

    // Regression: #13673
    @Test
    void deletedNodeReadsAsDeletedInEveryRow() {
      assertThatThrownBy(() -> run("UNWIND range(1, 200) AS x MATCH (n:l10 {i: x % 33 + 1}) DETACH DELETE n RETURN n.i AS x"))
          .hasMessageContaining("deleted");
      // the statement failed: nothing was deleted
      assertThat(countNodes("l10")).isEqualTo(L10_NODES + 1L);
    }

    // Regression: #13673
    @Test
    void plainDeleteOfAConnectedNodeStillFails() {
      assertThatThrownBy(() -> run("UNWIND range(1, 200) AS x MATCH (n:l10) WHERE n.k2 OR n.i = x % 33 + 1 DELETE n RETURN x"))
          .hasMessageContaining("DeleteConnectedNode");
      assertThat(countNodes("l10")).isEqualTo(L10_NODES + 1L);
    }

    // Regression: #13673
    @Test
    void graphReadAfterTheDeleteSeesNoDeletedNode() {
      // Neo4j: every l10 node the UNWIND names is gone before the later MATCH runs, the unmatched one is left
      final List<String> rows = run(
          "UNWIND range(1, 200) AS x MATCH (n:l10 {i: x % 33 + 1}) DETACH DELETE n WITH x MATCH (m:l10) RETURN m.k2 AS x");

      assertThat(rows).hasSize(ROWS).containsOnly("true");
      assertOnlyUnmatchedLeft();
    }

    // Regression: #13673
    @Test
    void subqueryAfterTheDeleteSeesNoDeletedNode() {
      final List<String> rows = run(
          "UNWIND range(1, 200) AS x MATCH (n:l10 {i: x % 33 + 1}) DETACH DELETE n RETURN COUNT { MATCH (m:l10) } AS x");

      assertThat(rows).hasSize(ROWS).containsOnly("1");
      assertOnlyUnmatchedLeft();
    }

    // Regression: #13673
    @Test
    void deleteIsDelayedInsteadOfReadFirst() {
      // the shape of the issue keeps streaming its rows: the nodes are deleted once the input is used up
      assertThat(planOf("UNWIND range(1, 200) AS x MATCH (n:l10 {i: x % 33 + 1}) DETACH DELETE n RETURN x"))
          .containsExactly(false, true);
      assertThat(planOf("UNWIND range(1, 200) AS x MATCH (n:l10 {i: x % 33 + 1}) DELETE n")).containsExactly(false, true);
      // a read of the graph after the DELETE: the rows are read first instead
      assertThat(planOf("UNWIND range(1, 200) AS x MATCH (n:l10 {i: x % 33 + 1}) DETACH DELETE n RETURN COUNT { MATCH (m) } AS c"))
          .containsExactly(true, false);
      // a bulk delete with no row source ahead of its MATCH streams and deletes each row's node right away, as before
      assertThat(planOf("MATCH (n:l10) DETACH DELETE n")).containsExactly(false, false);
    }

    // Regression: #13673
    @Test
    void failureAfterTheDeleteIsNotReplacedByTheDelayedDeletes() {
      // the RETURN reads a node the row deleted and fails the statement. The nodes the rows noted must not be deleted after that
      // failure: the rest of the input was read again for nothing, and the connected node then replaced the failure with
      // DeleteConnectedNode
      assertThatThrownBy(() -> run("UNWIND range(1, 200) AS x MATCH (n:l10) WHERE n.k2 OR n.i = x % 33 + 1 DELETE n RETURN n.i AS x"))
          .hasMessageContaining("deleted")
          .hasMessageNotContaining("DeleteConnectedNode");
      assertThat(countNodes("l10")).isEqualTo(L10_NODES + 1L);
    }

    // Regression: #13673
    @Test
    void profiledLimitStillDeletesEveryNode() {
      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher",
            "PROFILE UNWIND range(1, 200) AS x MATCH (n:l10 {i: x % 33 + 1}) DETACH DELETE n RETURN x LIMIT 5")) {
          int count = 0;
          while (rs.hasNext()) {
            rs.next();
            count++;
          }
          assertThat(count).isEqualTo(5);
          assertThat(rs.getStatistics().orElseThrow().getNodesDeleted()).isEqualTo(L10_NODES);
        }
      });
      assertOnlyUnmatchedLeft();
    }

    // Regression: #13673
    @Test
    void limitOfAPlainDeleteOfAConnectedNodeStillFails() {
      // the rows the LIMIT leaves unread are still read for what they delete, and the connected node one of them names fails it
      assertThatThrownBy(
          () -> run("UNWIND range(1, 200) AS x MATCH (n:l10) WHERE n.i = x % 33 + 1 OR (x = 150 AND n.k2) DELETE n RETURN x LIMIT 5"))
          .hasMessageContaining("DeleteConnectedNode");
      assertThat(countNodes("l10")).isEqualTo(L10_NODES + 1L);
    }

    // Regression: #13673
    @Test
    void secondMatchClauseOverACrossProduct() {
      // 7 x 33 = 231 rows, more than one pull batch: the MATCH of the second clause runs again for every node of the first
      database.transaction(() -> database.command("opencypher", "UNWIND range(1, 7) AS i CREATE (:A {i: i})"));

      final List<String> rows = run("MATCH (a:A) MATCH (n:l10) WHERE n.i IS NOT NULL DETACH DELETE n RETURN a.i AS x");

      assertThat(rows).hasSize(7 * L10_NODES);
      assertOnlyUnmatchedLeft();
    }

    // Regression: #13673
    @Test
    void secondMatchClauseConnectedToTheFirst() {
      // every A reaches every l10 node: 7 x 33 = 231 rows, each node bound again by the MATCH of the rows of every other A
      database.transaction(() -> {
        database.command("opencypher", "UNWIND range(1, 7) AS i CREATE (:A {i: i})");
        database.command("opencypher", "MATCH (a:A), (n:l10) WHERE n.i IS NOT NULL CREATE (a)-[:R]->(n)");
      });

      final List<String> rows = run("MATCH (a:A) MATCH (a)-[:R]->(n:l10) DETACH DELETE n RETURN a.i AS x");

      assertThat(rows).hasSize(7 * L10_NODES);
      assertOnlyUnmatchedLeft();
    }

    // Regression: #13673
    @Test
    void createValueReadingTheGraphAfterTheDeleteSeesNoDeletedNode() {
      // Neo4j: the CREATE runs after every row deleted its node, so each count sees only the node left
      final List<String> rows = run("UNWIND range(1, 200) AS x MATCH (n:l10 {i: x % 33 + 1}) DETACH DELETE n "
          + "CREATE (:Audit {c: COUNT { MATCH (m:l10) }}) RETURN x");

      assertThat(rows).isEqualTo(expectedRows());
      assertOnlyUnmatchedLeft();
      try (final ResultSet rs = database.query("sql", "SELECT count(@rid) AS total, sum(c) AS counted FROM Audit")) {
        final Result row = rs.next();
        assertThat(row.<Number>getProperty("total").longValue()).isEqualTo(ROWS);
        assertThat(row.<Number>getProperty("counted").longValue()).isEqualTo(ROWS);
      }
    }

    // Regression: #13673
    @Test
    void limitStillDeletesEveryParallelLightweightRelationship() {
      // two lightweight twins from every A to every l10 node: 7 x 33 x 2 = 462 rows. The first twin read pins the rows the
      // upstream still holds, and the rows a LIMIT leaves unread are still read for what they delete
      database.command("sql", "CREATE EDGE TYPE LINK LIGHTWEIGHT");
      database.transaction(() -> {
        database.command("opencypher", "UNWIND range(1, 7) AS i CREATE (:A {i: i})");
        database.command("opencypher", "MATCH (a:A), (n:l10) WHERE n.i IS NOT NULL CREATE (a)-[:LINK]->(n), (a)-[:LINK]->(n)");
      });

      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher",
            "UNWIND [1] AS u MATCH (a:A) MATCH (a)-[r:LINK]->(n:l10) DELETE r RETURN a.i AS x LIMIT 5")) {
          int count = 0;
          while (rs.hasNext()) {
            rs.next();
            count++;
          }
          assertThat(count).isEqualTo(5);
          assertThat(rs.getStatistics().orElseThrow().getRelationshipsDeleted()).isEqualTo(7 * L10_NODES * 2);
        }
      });
      try (final ResultSet rs = database.query("opencypher", "MATCH ()-[r:LINK]->() RETURN count(r) AS c")) {
        assertThat(rs.next().<Number>getProperty("c").longValue()).isZero();
      }
    }

    // Regression: #13673
    @Test
    void secondMatchClauseOverACrossProductWithoutReturn() {
      database.transaction(() -> database.command("opencypher", "UNWIND range(1, 7) AS i CREATE (:A {i: i})"));

      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher", "MATCH (a:A) MATCH (n:l10) WHERE n.i IS NOT NULL DETACH DELETE n")) {
          assertThat(rs.getStatistics().orElseThrow().getNodesDeleted()).isEqualTo(L10_NODES);
        }
      });
      assertOnlyUnmatchedLeft();
    }

    private List<String> expectedRows() {
      final List<String> expected = new ArrayList<>(ROWS);
      for (int x = 1; x <= ROWS; x++)
        expected.add(Integer.toString(x));
      return expected;
    }

    /** The {@code eagerMaterialize} and {@code delayDelete} flags of the DELETE the statement is planned with. */
    private List<Boolean> planOf(final String cypher) {
      final List<Boolean> flags = new ArrayList<>();
      database.begin();
      try (final ResultSet rs = database.command("opencypher", "PROFILE " + cypher)) {
        while (rs.hasNext())
          rs.next();
        for (final ExecutionStep step : rs.getExecutionPlan().orElseThrow().getSteps())
          if (step instanceof DeleteStep deleteStep) {
            flags.add(flag(deleteStep, "eagerMaterialize"));
            flags.add(flag(deleteStep, "delayDelete"));
          }
      } finally {
        database.rollback();
      }
      return flags;
    }

    private static boolean flag(final DeleteStep step, final String name) {
      try {
        final Field field = DeleteStep.class.getDeclaredField(name);
        field.setAccessible(true);
        return field.getBoolean(step);
      } catch (final ReflectiveOperationException e) {
        throw new IllegalStateException(e);
      }
    }

    private List<String> run(final String query) {
      final List<String> rows = new ArrayList<>();
      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher", query)) {
          while (rs.hasNext())
            rows.add(String.valueOf((Object) rs.next().getProperty("x")));
        }
      });
      return rows;
    }

    private void assertOnlyUnmatchedLeft() {
      assertThat(countNodes("l10")).isEqualTo(1L);
      assertThat(countNodes("Target")).isEqualTo(1L);
      try (final ResultSet rs = database.query("sql", "SELECT count(@rid) AS c FROM rt4")) {
        assertThat(rs.next().<Number>getProperty("c").longValue()).isEqualTo(1L);
      }
    }

    private long countNodes(final String label) {
      try (final ResultSet rs = database.query("sql", "SELECT count(@rid) AS c FROM " + label)) {
        return rs.next().<Number>getProperty("c").longValue();
      }
    }
  }

  /**
   * Regression test for issue #15817: the hazards of #13673 (a node a later row binds again) and #12521 (a relationship a later
   * row expands again) were weighed on the MATCH clauses of the open segment only, and a WITH closes the segment. A DELETE behind
   * a WITH that hands its rows on one at a time therefore deleted per pull batch while the MATCH behind the WITH was still to run
   * for the rows after them: {@code UNWIND range(1, 250) AS k MATCH (n:T {id: k % 7}) WITH n, k DELETE n RETURN k} answered 200
   * rows, and every clause after the DELETE ran for those only. A FOREACH and a CALL subquery that delete a node lost the rows
   * the same way, with a WITH or without. Neo4j reads the rows of the MATCH to completion first (its Eager operator).
   *
   * @author robfrank (ro.franchini@gmail.com)
   */
  @Nested
  class DeleteBehindAWith extends TestHelper {
    private static final int ROWS          = 250;
    private static final int NODES         = 20;
    private static final int MATCHED_NODES = 7;

    @BeforeEach
    void createGraph() {
      database.transaction(() -> {
        database.command("opencypher", "UNWIND range(0, 19) AS i CREATE (:T {id: i})");
        database.command("opencypher", "UNWIND range(0, 19) AS i CREATE (:S {id: i})-[:R {id: i}]->(:E {id: i})");
      });
    }

    // Regression: #15817
    @Test
    void deleteOfANodeAnswersEveryRow() {
      assertEveryRow("MATCH (n:T {id: k % 7}) WITH n, k DELETE n RETURN k AS x");
      assertEveryRow("MATCH (n:T {id: k % 7}) WITH n, k DETACH DELETE n RETURN k AS x");
      assertEveryRow("MATCH (n:T) WHERE n.id = k % 7 WITH * DELETE n RETURN k AS x");
    }

    // Regression: #15817
    @Test
    void deleteOfANodeFoundThroughAnIndexAnswersEveryRow() {
      database.command("sql", "CREATE PROPERTY T.id LONG");
      database.command("sql", "CREATE INDEX ON T (id) UNIQUE");

      assertEveryRow("MATCH (n:T {id: k % 7}) WITH n, k DELETE n RETURN k AS x");
      assertEveryRow("MATCH (n:T {id: k % 7}) WITH n, k DETACH DELETE n RETURN k AS x");
    }

    // Regression: #15817
    @Test
    void everyFormOfAForwardingWithAnswersEveryRow() {
      assertEveryRow("MATCH (n:T {id: k % 7}) WITH n, k WHERE k > 0 DELETE n RETURN k AS x");
      assertEveryRow("MATCH (n:T {id: k % 7}) WITH n AS m, k DELETE m RETURN k AS x");
      assertEveryRow("MATCH (n:T {id: k % 7}) WITH [n] AS l, k DELETE l[0] RETURN k AS x");
      assertEveryRow("MATCH (n:T {id: k % 7}) WITH DISTINCT n, k DELETE n RETURN k AS x");
      assertEveryRow("MATCH (n:T {id: k % 7}) WITH n, k WITH n AS m, k WITH m, k DELETE m RETURN k AS x");
      assertEveryRow("MATCH (n:T {id: k % 7}) WITH n, k LIMIT 1000 DELETE n RETURN k AS x");
      assertEveryRow("MATCH (n:T {id: k % 7}) WITH n, k UNWIND [n] AS m DELETE m RETURN k AS x");
      assertEveryRow("WITH k, k % 7 AS g MATCH (n:T {id: g}) WITH n, k DELETE n RETURN k AS x");
    }

    // Regression: #15817
    @Test
    void aSortBeforeTheMatchDoesNotDrainIt() {
      assertEveryRow("WITH k ORDER BY k MATCH (n:T {id: k % 7}) WITH n, k DELETE n RETURN k AS x");
      assertEveryRow("WITH k, count(*) AS c MATCH (n:T {id: k % 7}) WITH n, k DELETE n RETURN k AS x");
    }

    // Regression: #15817
    @Test
    void clausesAfterTheDeleteRunForEveryRow() {
      assertEveryRow("MATCH (n:T {id: k % 7}) WITH n, k DELETE n CREATE (:N {k: k}) RETURN k AS x");
      // a read of the graph after the DELETE sees none of the nodes any row deleted
      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher",
            "UNWIND range(1, 250) AS k MATCH (n:T {id: k % 7}) WITH n, k DELETE n RETURN k, COUNT { MATCH (m:T) } AS left")) {
          int rows = 0;
          while (rs.hasNext()) {
            assertThat(rs.next().<Number>getProperty("left").intValue()).isEqualTo(NODES - MATCHED_NODES);
            rows++;
          }
          assertThat(rows).isEqualTo(ROWS);
        }
        database.command("opencypher", "UNWIND range(1, 250) AS k MATCH (n:T {id: 7 + k % 7}) WITH n, k DELETE n CREATE (:N {k: k})");
      });
      assertThat(count("N")).isEqualTo(ROWS);
      assertThat(ids("T")).containsExactlyInAnyOrder(14, 15, 16, 17, 18, 19);
    }

    // Regression: #15817
    @Test
    void deleteOfARelationshipAnswersEveryRow() {
      assertEveryRow("MATCH (:S {id: k % 7})-[r:R]->() WITH r, k DELETE r RETURN k AS x");
      assertEveryRow("MATCH (:S {id: k % 7})-[r:R]->() WITH r, k DETACH DELETE r RETURN k AS x");
      assertEveryRow("MATCH (:S)-[r:R {id: k % 7}]->() WITH r AS q, k WITH q, k DELETE q RETURN k AS x");
      assertEveryRow("MATCH (s:S {id: k % 7})-[r:R]->(e) WITH s, r, e, k DETACH DELETE s, e RETURN k AS x");
    }

    // Regression: #15817
    @Test
    void foreachThatDeletesAnswersEveryRow() {
      assertEveryRow("MATCH (n:T {id: k % 7}) WITH n, k FOREACH (m IN [n] | DELETE m) RETURN k AS x");
      assertEveryRow("MATCH (n:T {id: k % 7}) WITH n, k FOREACH (m IN [n] | DETACH DELETE m) RETURN k AS x");
      assertEveryRow("MATCH (:S {id: k % 7})-[r:R]->() WITH r, k FOREACH (q IN [r] | DELETE q) RETURN k AS x");
    }

    // Regression: #15817
    @Test
    void foreachThatDeletesInTheSegmentOfTheMatchAnswersEveryRow() {
      assertEveryRow("MATCH (n:T {id: k % 7}) FOREACH (m IN [n] | DELETE m) RETURN k AS x");
    }

    // Regression: #15817
    @Test
    void foreachBehindAMatchThatRunsForEveryRowOfAnEarlierSegment() {
      // the second MATCH reads no value of the row, but an index answers it, and the entry of a deleted node finds nothing
      database.command("sql", "CREATE PROPERTY T.id LONG");
      database.command("sql", "CREATE INDEX ON T (id) UNIQUE");
      database.transaction(() -> database.command("opencypher", "UNWIND range(1, 250) AS k CREATE (:K {k: k})"));

      database.begin();
      try (final ResultSet rs = database.command("opencypher",
          "MATCH (s:K) WITH s MATCH (n:T {id: 3}) FOREACH (x IN [1] | DETACH DELETE n) RETURN s.k AS x")) {
        int rows = 0;
        while (rs.hasNext()) {
          rs.next();
          rows++;
        }
        assertThat(rows).isEqualTo(ROWS);
        assertThat(ids("T")).hasSize(NODES - 1).doesNotContain(3);
      } finally {
        database.rollback();
      }
    }

    // Regression: #15817
    @Test
    void subqueryThatDeletesAnswersEveryRow() {
      assertEveryRow("MATCH (n:T {id: k % 7}) WITH n, k CALL (n) { DELETE n } RETURN k AS x");
      assertEveryRow("MATCH (:S {id: k % 7})-[r:R]->() WITH r, k CALL (r) { DELETE r } RETURN k AS x");
    }

    // Regression: #15817
    @Test
    void subqueryThatDeletesInTheSegmentOfTheMatchAnswersEveryRow() {
      assertEveryRow("MATCH (n:T {id: k % 7}) CALL (n) { DELETE n } RETURN k AS x");
    }

    // Regression: #15817
    @Test
    void deleteBehindAWithInASubqueryBodyAnswersEveryRow() {
      assertRows("CALL () { UNWIND range(1, 250) AS k MATCH (n:T {id: k % 7}) WITH n, k DELETE n RETURN k } RETURN k AS x");
    }

    // Regression: #15817
    @Test
    void aNodeIsDeletedBehindAWithOnTheTermsOfTheSegmentOfTheMatch() {
      // the rows keep streaming and the nodes are deleted once the input is used up, as without the WITH (issue #13673)
      assertThat(planOf("UNWIND range(1, 250) AS k MATCH (n:T {id: k % 7}) WITH n, k DELETE n RETURN k")).containsExactly(false, true);
      // a clause after the DELETE reads the graph: the rows are read first
      assertThat(planOf("UNWIND range(1, 250) AS k MATCH (n:T {id: k % 7}) WITH n, k DELETE n WITH k MATCH (m:E) RETURN k"))
          .containsExactly(true, false);
      // a relationship is not delayed: the rows are read first
      assertThat(planOf("UNWIND range(1, 250) AS k MATCH (:S {id: k % 7})-[r:R]->() WITH r, k DELETE r RETURN k"))
          .containsExactly(true, false);
    }

    // Regression: #15817
    @Test
    void aWithThatReadsItsInputToTheEndNeedsNothingMore() {
      assertThat(planOf("UNWIND range(1, 250) AS k MATCH (n:T {id: k % 7}) WITH n, k ORDER BY k DELETE n RETURN k"))
          .containsExactly(false, false);
      assertThat(planOf("UNWIND range(1, 250) AS k MATCH (n:T {id: k % 7}) WITH n, count(*) AS c DELETE n RETURN c"))
          .containsExactly(false, false);
      assertThat(planOf("UNWIND range(1, 250) AS k MATCH (:S {id: k % 7})-[r:R]->() WITH r, k ORDER BY k DELETE r RETURN k"))
          .containsExactly(false, false);
      assertEveryRow("MATCH (n:T {id: k % 7}) WITH n, k ORDER BY k DELETE n RETURN k AS x");
    }

    // Regression: #15817
    @Test
    void aBulkDeleteBehindAWithKeepsStreaming() {
      // one scan binds each entity once: no row is held and no node is noted
      assertThat(planOf("MATCH (n:T) WITH n DELETE n")).containsExactly(false, false);
      assertThat(planOf("MATCH (n:T) WITH n AS m WHERE m.id > 3 DETACH DELETE m")).containsExactly(false, false);
      assertThat(planOf("MATCH ()-[r:R]->() WITH r DELETE r")).containsExactly(false, false);
      assertThat(barriersOf("MATCH (n:T) CALL (n) { DELETE n }")).isZero();
      assertThat(barriersOf("MATCH (n:T) WITH n CALL (n) { DELETE n }")).isZero();
      assertThat(barriersOf("UNWIND range(1, 250) AS k MATCH (n:T {id: k % 7}) WITH n, k CALL (n) { DELETE n }")).isEqualTo(1);
    }

    /** The {@code eagerMaterialize} and {@code delayDelete} flags of the DELETE the statement is planned with. */
    private List<Boolean> planOf(final String cypher) {
      final List<Boolean> flags = new ArrayList<>();
      for (final ExecutionStep step : stepsOf(cypher))
        if (step instanceof DeleteStep deleteStep) {
          flags.add(DelayedNodeDelete.flag(deleteStep, "eagerMaterialize"));
          flags.add(DelayedNodeDelete.flag(deleteStep, "delayDelete"));
        }
      return flags;
    }

    private int barriersOf(final String cypher) {
      int barriers = 0;
      for (final ExecutionStep step : stepsOf(cypher))
        if (step instanceof EagerStep)
          barriers++;
      return barriers;
    }

    private List<ExecutionStep> stepsOf(final String cypher) {
      database.begin();
      try (final ResultSet rs = database.command("opencypher", "PROFILE " + cypher)) {
        while (rs.hasNext())
          rs.next();
        return rs.getExecutionPlan().orElseThrow().getSteps();
      } finally {
        database.rollback();
      }
    }

    /**
     * Runs {@code query} for the rows k = 1..250 and checks it answers all of them, then puts the graph back. The CALL in front keeps
     * the statement on the steps; the optimizer plans the MATCH of the form without it (#15960).
     */
    private void assertEveryRow(final String query) {
      assertRows("UNWIND range(1, 250) AS k " + query);
      assertRows(LegacySteps.FIRST_CLAUSE + "UNWIND range(1, 250) AS k " + query);
    }

    /** Every query here matches the entities 0..6 of the type it deletes from: the others stay, and so does every other type. */
    private void assertSurvivors(final String query, final String type, final boolean matchedDeleted) {
      final List<Integer> expected = new ArrayList<>(NODES);
      for (int id = matchedDeleted ? MATCHED_NODES : 0; id < NODES; id++)
        expected.add(id);
      assertThat(ids(type)).as("%s left by %s", type, query).containsExactlyInAnyOrderElementsOf(expected);
    }

    private List<Integer> ids(final String type) {
      final List<Integer> ids = new ArrayList<>(NODES);
      try (final ResultSet rs = database.query("sql", "SELECT id FROM " + type)) {
        while (rs.hasNext())
          ids.add(rs.next().<Number>getProperty("id").intValue());
      }
      return ids;
    }

    private void assertRows(final String query) {
      final List<Integer> rows = new ArrayList<>(ROWS);
      database.begin();
      try (final ResultSet rs = database.command("opencypher", query)) {
        while (rs.hasNext())
          rows.add(rs.next().<Number>getProperty("x").intValue());
        final List<Integer> expected = new ArrayList<>(ROWS);
        for (int k = 1; k <= ROWS; k++)
          expected.add(k);
        assertThat(rows).as(query).containsExactlyInAnyOrderElementsOf(expected);
        // every entity a row names is gone once the statement ends, and nothing else is
        final boolean deletesNodes = query.contains("(n:T");
        final boolean deletesEnds = query.contains("DELETE s, e");
        assertSurvivors(query, "T", deletesNodes);
        assertSurvivors(query, "R", !deletesNodes);
        assertSurvivors(query, "S", deletesEnds);
        assertSurvivors(query, "E", deletesEnds);
      } finally {
        database.rollback();
      }
    }

    private long count(final String type) {
      try (final ResultSet rs = database.query("sql", "SELECT count(@rid) AS c FROM " + type)) {
        return rs.next().<Number>getProperty("c").longValue();
      }
    }
  }
}
