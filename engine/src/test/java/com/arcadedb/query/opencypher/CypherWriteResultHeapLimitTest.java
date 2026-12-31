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
import com.arcadedb.exception.HeapLimitExceededException;
import com.arcadedb.exception.ValidationException;
import com.arcadedb.query.sql.executor.QueryHeapBudget;
import com.arcadedb.query.sql.executor.QueryHeapBudgetTestSupport;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The rows an openCypher write statement answers are held in heap from the moment the statement runs until the caller closes the
 * result set, so they are bounded like the rows of any other buffer: counted against the element cap of one operation
 * ({@code arcadedb.queryMaxHeapElementsAllowedPerOp}) and their estimated bytes against the heap budget every query of the JVM
 * shares ({@code arcadedb.queryMaxHeapRAM}). A statement that answers no rows holds none.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class CypherWriteResultHeapLimitTest extends TestHelper {
  private static final int    ROWS          = 30;
  private static final long   LIMIT         = 10;
  private static final int    BIG_ROWS      = 3_000;
  private static final String FILLER        = "x".repeat(400);
  private static final long   BUDGET_MB     = 1L;
  private static final long   WRITES_MB     = 6L;
  private static final String LIMIT_SETTING = GlobalConfiguration.QUERY_MAX_HEAP_ELEMENTS_ALLOWED_PER_OP.getKey();
  private static final String CREATE_ROWS   = "UNWIND range(1, %d) AS i CREATE (:W {k: i}) RETURN i";
  private static final String CREATE_BIG    = "MATCH (p:P) CREATE (:W {k: p.id}) RETURN p.name AS name";
  private static final String UNION_BIG     =
      "MATCH (p:P) CREATE (:W {k: p.id}) RETURN p.name AS name UNION ALL MATCH (p:P) CREATE (:W {k: p.id}) RETURN p.name AS name";

  @Override
  protected void beginTest() {
    database.getSchema().createVertexType("N");
    database.getSchema().createVertexType("P");
    database.getSchema().createVertexType("W");
    database.transaction(() -> {
      for (int i = 0; i < ROWS; i++)
        database.newVertex("N").set("id", i).save();
      for (int i = 0; i < BIG_ROWS; i++)
        database.newVertex("P").set("id", i, "name", "name-%06d-%s".formatted(i, FILLER)).save();
    });
    database.getConfiguration().setValue(GlobalConfiguration.QUERY_MAX_HEAP_ELEMENTS_ALLOWED_PER_OP, LIMIT);
  }

  @Test
  void theRowsOfAWriteStatementCountAgainstTheElementLimit() {
    assertThatThrownBy(() -> drain(CREATE_ROWS.formatted(ROWS))).isInstanceOf(HeapLimitExceededException.class)
        .hasMessageContaining(LIMIT_SETTING).hasMessageContaining("(" + LIMIT + ")");
    assertThat(countOf("W")).isZero();
  }

  @Test
  void theRowsOfAWriteStatementInACallersTransactionCountAgainstTheElementLimit() {
    assertThatThrownBy(() -> database.transaction(() -> drain(CREATE_ROWS.formatted(ROWS))))
        .isInstanceOf(HeapLimitExceededException.class).hasMessageContaining(LIMIT_SETTING);
    assertThat(countOf("W")).isZero();
  }

  @Test
  void theRowsOfAForeachStatementCountAgainstTheElementLimit() {
    assertThatThrownBy(() -> drain("MATCH (n:N) FOREACH (tag IN n.tags | CREATE (:W {k: tag})) RETURN n.id AS id"))
        .isInstanceOf(HeapLimitExceededException.class).hasMessageContaining(LIMIT_SETTING);
  }

  @Test
  void aWriteStatementWithinTheElementLimitAnswersEveryRowAndItsCounters() {
    try (final ResultSet rs = database.command("opencypher", CREATE_ROWS.formatted(LIMIT))) {
      long rows = 0;
      while (rs.hasNext()) {
        rs.next();
        ++rows;
      }
      assertThat(rows).isEqualTo(LIMIT);
      assertThat(rs.getStatistics()).isPresent();
      assertThat(rs.getStatistics().get().getNodesCreated()).isEqualTo((int) LIMIT);
    }
    assertThat(countOf("W")).isEqualTo(LIMIT);
  }

  @Test
  void aWriteStatementThatAnswersNoRowRunsPastTheElementLimit() {
    assertThat(drain("UNWIND range(1, %d) AS i CREATE (:W {k: i})".formatted(ROWS))).isZero();
    assertThat(countOf("W")).isEqualTo(ROWS);

    assertThat(drain("UNWIND range(1, %d) AS i CREATE (:W {k: i}) FINISH".formatted(ROWS))).isZero();
    assertThat(countOf("W")).isEqualTo(2L * ROWS);
  }

  @Test
  void theRowsOfAWriteUnionCountAgainstTheElementLimit() {
    // Each branch is within the limit, the two together are not
    final String branch = CREATE_ROWS.formatted(8);
    assertThatThrownBy(() -> drain(branch + " UNION ALL " + branch)).isInstanceOf(HeapLimitExceededException.class)
        .hasMessageContaining(LIMIT_SETTING);
    assertThat(countOf("W")).isZero();

    final String smallBranch = CREATE_ROWS.formatted(5);
    assertThat(drain(smallBranch + " UNION ALL " + smallBranch)).isEqualTo(10);
    assertThat(countOf("W")).isEqualTo(10);
  }

  @Test
  void theRowsOfAWriteStatementAreHeldAgainstTheHeapBudgetUntilItsResultIsClosed() {
    assertHeldUntilClosed(CREATE_BIG, BIG_ROWS);
  }

  @Test
  void theRowsOfAWriteUnionAreHeldAgainstTheHeapBudgetUntilItsResultIsClosed() {
    assertHeldUntilClosed(UNION_BIG, 2 * BIG_ROWS);
  }

  @Test
  void aWriteStatementThatOutgrowsTheHeapBudgetIsRefusedAndGivesItsHeapBack() {
    assertRefusedByTheBudget(CREATE_BIG);
  }

  @Test
  void aWriteUnionThatOutgrowsTheHeapBudgetIsRefusedAndGivesItsHeapBack() {
    assertRefusedByTheBudget(UNION_BIG);
  }

  /** The nodes a relationship reaches are loaded as the rows of an earlier branch leave it: their content is charged (issue #16027). */
  @ParameterizedTest
  @ValueSource(strings = { "MATCH (h:N {id: 0})-[:K]->(p) RETURN p AS r", "MATCH q = (h:N {id: 0})-[:K]->(p) RETURN q AS r",
      "MATCH (h:N {id: 0})-[:K]->(p) RETURN {node: p} AS r" })
  void theRecordsLoadedForARowOfAnEarlierBranchAreChargedToTheHeapBudget(final String branch) {
    database.command("sql", "CREATE EDGE TYPE K").close();
    database.transaction(() -> database.command("opencypher", "MATCH (h:N {id: 0}), (p:P) CREATE (h)-[:K]->(p)").close());
    QueryHeapBudgetTestSupport.awaitNoReservationLeft();
    database.getConfiguration().setValue(GlobalConfiguration.QUERY_MAX_HEAP_ELEMENTS_ALLOWED_PER_OP, -1L);

    final String union = branch + " UNION ALL CREATE (:W) RETURN 1 AS r";
    for (final String statement : new String[] { union, "PROFILE " + union, "UNWIND [1] AS k CALL (k) { " + union + " } RETURN r" }) {
      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher", statement)) {
          assertThat(QueryHeapBudget.getReservedBytes()).as(statement).isGreaterThan((long) BIG_ROWS * FILLER.length());
        }
      });
      assertThat(QueryHeapBudget.getReservedBytes()).as(statement).isZero();
    }
  }

  @Test
  void aWriteStatementThatAnswersNoRowHoldsNoneOfTheHeapBudget() {
    QueryHeapBudgetTestSupport.awaitNoReservationLeft();
    database.getConfiguration().setValue(GlobalConfiguration.QUERY_MAX_HEAP_ELEMENTS_ALLOWED_PER_OP, -1L);
    // Room for what the transaction writes, not for the rows next to it
    GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(WRITES_MB);

    assertThat(drain("MATCH (p:P) CREATE (:W {name: p.name})")).isZero();
    assertThat(countOf("W")).isEqualTo(BIG_ROWS);
    assertThat(QueryHeapBudget.getReservedBytes()).isZero();
  }

  @Test
  void aStatementThatFailsAfterItsRowsWereCollectedGivesItsHeapBack() {
    database.command("sql", "CREATE PROPERTY W.required STRING (MANDATORY true)");
    QueryHeapBudgetTestSupport.awaitNoReservationLeft();
    database.getConfiguration().setValue(GlobalConfiguration.QUERY_MAX_HEAP_ELEMENTS_ALLOWED_PER_OP, -1L);

    // The missing property is reported at the end of the statement, after every row was collected
    assertThatThrownBy(() -> drain(CREATE_BIG)).hasRootCauseInstanceOf(ValidationException.class);
    assertThat(QueryHeapBudget.getReservedBytes()).isZero();
    assertThatThrownBy(() -> database.transaction(() -> drain(CREATE_BIG))).hasRootCauseInstanceOf(ValidationException.class);
    assertThat(QueryHeapBudget.getReservedBytes()).isZero();
    assertThat(countOf("W")).isZero();
  }

  private void assertHeldUntilClosed(final String statement, final long expectedRows) {
    QueryHeapBudgetTestSupport.awaitNoReservationLeft();
    database.getConfiguration().setValue(GlobalConfiguration.QUERY_MAX_HEAP_ELEMENTS_ALLOWED_PER_OP, -1L);

    final ResultSet rs = database.command("opencypher", statement);
    assertThat(QueryHeapBudget.getReservedBytes()).isGreaterThan(0L);
    long rows = 0;
    while (rs.hasNext()) {
      rs.next();
      ++rows;
    }
    assertThat(rows).isEqualTo(expectedRows);
    rs.close();
    assertThat(QueryHeapBudget.getReservedBytes()).isZero();
  }

  private void assertRefusedByTheBudget(final String statement) {
    QueryHeapBudgetTestSupport.awaitNoReservationLeft();
    database.getConfiguration().setValue(GlobalConfiguration.QUERY_MAX_HEAP_ELEMENTS_ALLOWED_PER_OP, -1L);
    GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(BUDGET_MB);

    assertThatThrownBy(() -> drain(statement)).isInstanceOf(HeapLimitExceededException.class)
        .hasMessageContaining(GlobalConfiguration.QUERY_MAX_HEAP_RAM.getKey());
    assertThat(QueryHeapBudget.getReservedBytes()).isZero();
    assertThat(countOf("W")).isZero();
  }

  private long countOf(final String type) {
    try (final ResultSet rs = database.query("opencypher", "MATCH (v:" + type + ") RETURN count(v) AS c")) {
      return rs.next().<Number>getProperty("c").longValue();
    }
  }

  private long drain(final String statement) {
    long rows = 0;
    try (final ResultSet rs = database.command("opencypher", statement)) {
      while (rs.hasNext()) {
        rs.next();
        ++rows;
      }
    }
    return rows;
  }
}
