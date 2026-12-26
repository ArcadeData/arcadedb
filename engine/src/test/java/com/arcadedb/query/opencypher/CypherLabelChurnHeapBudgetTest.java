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
import com.arcadedb.query.sql.executor.QueryHeapBudget;
import com.arcadedb.query.sql.executor.QueryHeapBudgetTestSupport;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A label is a type, so every {@code SET n:L} / {@code REMOVE n:L} that changes the labels of a node rewrites the node and its
 * relationships, and the statement remembers each record it replaced until it ends. A statement that adds and removes a label on
 * the same node once per row therefore holds heap in proportion to its rows, which no limit saw: it ended the JVM with an
 * {@code OutOfMemoryError} instead of failing alone (issue #15421). What the replacements leave in heap is charged to the heap
 * budget of the queries ({@code arcadedb.queryMaxHeapRAM}), and given back when the statement ends.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
class CypherLabelChurnHeapBudgetTest extends TestHelper {
  private static final int    EDGE_PROPERTIES = 36;
  private static final long   BUDGET_MB       = 1L;
  private static final String TEMPORARY_LABEL = "__oracle_tmp_node_case947labelbarrier";
  /** The statement of the issue: the label is added and removed once per row of the procedure, 36 for each outer row. */
  private static final String CHURN_PER_PROCEDURE_ROW = """
      UNWIND range(1, %d) AS alias0
      MATCH ()-[]->(n0:l5 {k4:true})
      CALL meta.reltypeproperties() YIELD relType AS alias2, propertyName AS alias3, propertyTypes AS alias4, mandatory AS alias5
      SET n0:%s
      REMOVE n0:%s
      RETURN count(*) AS rows""";
  /** The same churn with small rows: the rows the barrier ahead of the SET holds fit the budget, what the label writes leave does not. */
  private static final String CHURN                   = """
      UNWIND range(1, %d) AS alias0
      MATCH ()-[]->(n0:l5 {k4:true})
      SET n0:%s
      REMOVE n0:%s
      RETURN count(*) AS rows""";

  @Override
  protected void beginTest() {
    final StringBuilder properties = new StringBuilder();
    for (int i = 0; i < EDGE_PROPERTIES; i++)
      properties.append(i == 0 ? "" : ", ").append('p').append(i).append(':').append(i);
    database.command("opencypher",
        "CREATE (a:l5 {k4:true}), (b:X:" + TEMPORARY_LABEL + "), (b)-[:r0 {" + properties + "}]->(a)").close();
  }

  @Test
  void aStatementThatRelabelsOneNodeOnceARowIsRefusedByTheHeapBudget() {
    QueryHeapBudgetTestSupport.awaitNoReservationLeft();
    GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(BUDGET_MB);

    // 1,000 rows, each one replacing the node and its relationship twice
    assertThatThrownBy(() -> run(CHURN, 1_000)).isInstanceOf(HeapLimitExceededException.class)
        .hasMessageContaining(GlobalConfiguration.QUERY_MAX_HEAP_RAM.getKey()).hasMessageContaining("label write");

    // The refused statement gave back what it held, wrote nothing, and the database answers the next statement
    assertThat(QueryHeapBudget.getReservedBytes()).isZero();
    assertGraphIsAsCreated();
    assertThat(run(CHURN, 10)).isEqualTo(10L);
    assertGraphIsAsCreated();
  }

  @Test
  void theStatementOfTheIssueIsRefusedByTheHeapBudgetAndTheDatabaseStaysUsable() {
    QueryHeapBudgetTestSupport.awaitNoReservationLeft();
    GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(BUDGET_MB);

    assertThatThrownBy(() -> run(CHURN_PER_PROCEDURE_ROW, 1_000)).isInstanceOf(HeapLimitExceededException.class)
        .hasMessageContaining(GlobalConfiguration.QUERY_MAX_HEAP_RAM.getKey());

    assertThat(QueryHeapBudget.getReservedBytes()).isZero();
    assertGraphIsAsCreated();
    assertThat(run(CHURN_PER_PROCEDURE_ROW, 1)).isEqualTo(EDGE_PROPERTIES);
    assertGraphIsAsCreated();
  }

  @Test
  void aStatementWithinTheHeapBudgetRestoresTheLabelsAndGivesItsHeapBack() {
    QueryHeapBudgetTestSupport.awaitNoReservationLeft();

    assertThat(run(CHURN_PER_PROCEDURE_ROW, 20)).isEqualTo(20L * EDGE_PROPERTIES);
    assertThat(QueryHeapBudget.getReservedBytes()).isZero();
    assertGraphIsAsCreated();

    assertThat(run(CHURN, 2_000)).isEqualTo(2_000L);
    assertThat(QueryHeapBudget.getReservedBytes()).isZero();
    assertGraphIsAsCreated();
  }

  @Test
  void aRefusedStatementInACallersTransactionLeavesTheTransactionToRollBack() {
    QueryHeapBudgetTestSupport.awaitNoReservationLeft();
    GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(BUDGET_MB);

    assertThatThrownBy(() -> database.transaction(() -> run(CHURN, 1_000))).isInstanceOf(HeapLimitExceededException.class)
        .hasMessageContaining(GlobalConfiguration.QUERY_MAX_HEAP_RAM.getKey()).hasMessageContaining("label write");

    assertThat(QueryHeapBudget.getReservedBytes()).isZero();
    assertGraphIsAsCreated();
  }

  private long run(final String statement, final int outerRows) {
    try (final ResultSet rs = database.command("opencypher", statement.formatted(outerRows, TEMPORARY_LABEL, TEMPORARY_LABEL))) {
      return rs.next().<Number>getProperty("rows").longValue();
    }
  }

  private void assertGraphIsAsCreated() {
    try (final ResultSet rs = database.query("opencypher",
        "MATCH (b)-[r]->(a) RETURN labels(a) AS target, labels(b) AS source, size(keys(r)) AS properties, r.p35 AS last")) {
      final Result row = rs.next();
      assertThat(row.<List<String>>getProperty("target")).containsExactly("l5");
      assertThat(row.<List<String>>getProperty("source")).containsExactlyInAnyOrder("X", TEMPORARY_LABEL);
      assertThat(row.<Number>getProperty("properties").intValue()).isEqualTo(EDGE_PROPERTIES);
      assertThat(row.<Number>getProperty("last").intValue()).isEqualTo(EDGE_PROPERTIES - 1);
      assertThat(rs.hasNext()).isFalse();
    }
    try (final ResultSet rs = database.query("opencypher", "MATCH (n) RETURN count(n) AS nodes")) {
      assertThat(rs.next().<Number>getProperty("nodes").longValue()).isEqualTo(2L);
    }
  }
}
