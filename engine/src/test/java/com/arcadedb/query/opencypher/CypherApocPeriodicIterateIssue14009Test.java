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
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #14009: {@code apoc.periodic.iterate} and {@code apoc.periodic.commit}. The counts below were read from a live Neo4j 5.26.33 with APOC 5.26.33.
 */
class CypherApocPeriodicIterateIssue14009Test extends TestHelper {
  private static final String YIELDS = " YIELD batches, total, committedOperations, failedOperations, failedBatches, retries RETURN batches, total, committedOperations, failedOperations, failedBatches, retries";

  @Test
  void itRunsTheActionForEveryRowInBatches() {
    assertThat(counts("CALL apoc.periodic.iterate('UNWIND range(1,10) AS x RETURN x', 'CREATE (:PIT {x: x})', {batchSize: 3})" + YIELDS)).containsExactly(4L, 10L, 10L, 0L, 0L, 0L);
    assertThat(count("MATCH (n:PIT) RETURN count(n) AS c")).isEqualTo(10L);
    assertThat(first("CALL apoc.periodic.iterate('UNWIND range(1,2) AS x RETURN x', 'CREATE (:PIT {x: x})', {}) YIELD errorMessages RETURN errorMessages").<Object>getProperty("errorMessages")).isEqualTo(Map.of());
  }

  @Test
  void theRowHasTheStatisticsColumnsAndNothingElse() {
    // The parameters of the action are handed to the action statement, but they are not output columns: asking for one is
    // refused, as in Neo4j ("Unknown procedure output: `v`")
    assertThatThrownBy(() -> first("CALL apoc.periodic.iterate('UNWIND range(1,2) AS x RETURN x', 'CREATE (:PIT {x: x})', {}) YIELD v RETURN v"))
        .hasMessageContaining("Unknown procedure output");
  }

  @Test
  void aFailedBatchIsRolledBackAndTheOthersStayCommitted() {
    assertThat(counts("CALL apoc.periodic.iterate('UNWIND range(1,6) AS x RETURN x', 'CREATE (:PIT {x: 1 / (x - 3)})', {batchSize: 2})" + YIELDS)).containsExactly(3L, 6L, 4L, 2L, 1L, 0L);
    assertThat(count("MATCH (n:PIT) RETURN count(n) AS c")).isEqualTo(4L);
    final Result row = first("CALL apoc.periodic.iterate('UNWIND range(1,6) AS x RETURN x', 'CREATE (:PIT {x: 1 / (x - 3)})', {batchSize: 2}) YIELD errorMessages, batch, operations RETURN errorMessages, batch, operations");
    assertThat(((Map<?, ?>) row.getProperty("batch")).get("failed")).isEqualTo(1L);
    assertThat(((Map<?, ?>) row.getProperty("operations")).get("failed")).isEqualTo(2L);
    assertThat(((Map<?, ?>) row.getProperty("errorMessages"))).hasSize(1);
  }

  @Test
  void theIterateRowsAreTheParametersOfTheActionNextToTheConfigParams() {
    assertThat(counts("CALL apoc.periodic.iterate('UNWIND range(1,4) AS x RETURN x, x * 2 AS y', 'CREATE (:PIT {x: x, y: y, k: $k})', {batchSize: 2, params: {k: 'v'}})" + YIELDS))
        .containsExactly(2L, 4L, 4L, 0L, 0L, 0L);
    assertThat(count("MATCH (n:PIT {k: 'v'}) WHERE n.y = n.x * 2 RETURN count(n) AS c")).isEqualTo(4L);
  }

  @Test
  void itCanUpdateWhatItReads() {
    database.command("opencypher", "UNWIND range(1,14) AS i CREATE (:PIT {i: i})").close();
    assertThat(counts("CALL apoc.periodic.iterate('MATCH (n:PIT) RETURN n', 'SET n.seen = true', {batchSize: 100})" + YIELDS)).containsExactly(1L, 14L, 14L, 0L, 0L, 0L);
    assertThat(count("MATCH (n:PIT {seen: true}) RETURN count(n) AS c")).isEqualTo(14L);
  }

  @Test
  void anEmptyIterateIsOneBatchOfNothingAndParallelIsAccepted() {
    assertThat(counts("CALL apoc.periodic.iterate('RETURN 1 AS x LIMIT 0', 'CREATE (:PIT)', {})" + YIELDS)).containsExactly(1L, 0L, 0L, 0L, 0L, 0L);
    assertThat(counts("CALL apoc.periodic.iterate('UNWIND range(1,4) AS x RETURN x', 'CREATE (:PIT {x: x})', {batchSize: 2, parallel: true})" + YIELDS)).containsExactly(2L, 4L, 4L, 0L, 0L, 0L);
  }

  @Test
  void aFailedBatchIsRetriedAsManyTimesAsAsked() {
    assertThat(counts("CALL apoc.periodic.iterate('RETURN 1 AS x', 'CREATE (:PIT {x: 1 / (x - 1)})', {retries: 2})" + YIELDS)).containsExactly(1L, 1L, 0L, 3L, 1L, 2L);
  }

  @Test
  void aNegativeRetriesCountStillRunsTheBatchOnce() {
    assertThat(counts("CALL apoc.periodic.iterate('RETURN 1 AS x', 'CREATE (:PIT {x: x})', {retries: -1})" + YIELDS)).containsExactly(1L, 1L, 1L, 0L, 0L, 0L);
    assertThat(count("MATCH (n:PIT) RETURN count(n) AS c")).isEqualTo(1L);
  }

  @Test
  void theColumnsAreVariablesOfTheActionNotParameters() {
    // as in APOC: the action sees x as a variable, $x is not bound (Neo4j: "Expected parameter(s): x"), so the batch fails
    assertThat(counts("CALL apoc.periodic.iterate('RETURN 7 AS x', 'CREATE (:PIT {x: $x})', {})" + YIELDS)).containsExactly(1L, 1L, 0L, 1L, 1L, 0L);
    assertThat(count("MATCH (n:PIT) RETURN count(n) AS c")).isEqualTo(0L);
  }

  @Test
  void itReportsTheUpdateStatistics() {
    final Result row = first("CALL apoc.periodic.iterate('UNWIND range(1,5) AS x RETURN x', 'CREATE (:PIT {x: x})', {batchSize: 2}) YIELD updateStatistics RETURN updateStatistics");
    final Map<?, ?> stats = (Map<?, ?>) row.getProperty("updateStatistics");
    assertThat(stats.get("nodesCreated")).isEqualTo(5L);
    assertThat(stats.get("labelsAdded")).isEqualTo(5L);
    assertThat(stats.get("propertiesSet")).isEqualTo(5L);
  }

  @Test
  void aTransactionTheCallerOpenedIsRefused() {
    database.begin();
    try {
      assertThatThrownBy(() -> first("CALL apoc.periodic.iterate('RETURN 1 AS x', 'CREATE (:PIT)', {}) YIELD batches RETURN batches")).hasMessageContaining("cannot run inside a transaction");
    } finally {
      database.rollback();
    }
    assertThat(count("MATCH (n:PIT) RETURN count(n) AS c")).isEqualTo(0L);
  }

  @Test
  void badArgumentsAreRefused() {
    assertThatThrownBy(() -> first("CALL apoc.periodic.iterate(5, 'RETURN 1', {}) YIELD batches RETURN batches")).isInstanceOf(RuntimeException.class);
    assertThatThrownBy(() -> first("CALL apoc.periodic.iterate('RETURN 1 AS x', 'RETURN 1', {batchSize: 0}) YIELD batches RETURN batches")).hasMessageContaining("batchSize");
    assertThatThrownBy(() -> first("CALL apoc.periodic.iterate('bad cypher', 'RETURN 1', {}) YIELD batches RETURN batches")).isInstanceOf(RuntimeException.class);
  }

  @Test
  void aConfigParamIsNeverOverwrittenByTheColumnBindings() {
    assertThat(counts("CALL apoc.periodic.iterate('RETURN 7 AS x', 'CREATE (:PIT {x: x, k: $__periodic_column_0})', {params: {__periodic_column_0: 99}})" + YIELDS)).containsExactly(1L, 1L, 1L, 0L, 0L, 0L);
    assertThat(count("MATCH (n:PIT {x: 7, k: 99}) RETURN count(n) AS c")).isEqualTo(1L);
  }

  @Test
  void commitRunsTheStatementUntilItAnswersZero() {
    database.command("opencypher", "UNWIND range(1,14) AS i CREATE (:PIT {i: i})").close();
    final Result row = first("CALL apoc.periodic.commit('MATCH (n:PIT) WITH n LIMIT $limit DETACH DELETE n RETURN count(*)', {limit: 5}) YIELD updates, executions, batches, failedBatches, batchErrors, failedCommits, wasTerminated RETURN updates, executions, batches, failedBatches, batchErrors, failedCommits, wasTerminated");
    assertThat(row.<Object>getProperty("updates")).isEqualTo(14L);
    assertThat(row.<Object>getProperty("executions")).isEqualTo(3L);
    assertThat(row.<Object>getProperty("batches")).isEqualTo(4L);
    assertThat(row.<Object>getProperty("failedBatches")).isEqualTo(0L);
    assertThat(row.<Object>getProperty("batchErrors")).isEqualTo(Map.of());
    assertThat(row.<Object>getProperty("wasTerminated")).isEqualTo(false);
    assertThat(count("MATCH (n:PIT) RETURN count(n) AS c")).isEqualTo(0L);
  }

  @Test
  void commitCountsAFailedRunAndStops() {
    final Result row = first("CALL apoc.periodic.commit('RETURN 1/0 AS c LIMIT 1', {}) YIELD updates, executions, batches, failedBatches RETURN updates, executions, batches, failedBatches");
    assertThat(row.<Object>getProperty("updates")).isEqualTo(0L);
    assertThat(row.<Object>getProperty("batches")).isEqualTo(1L);
    assertThat(row.<Object>getProperty("failedBatches")).isEqualTo(1L);
    assertThat(first("CALL apoc.periodic.commit('RETURN 0 AS c LIMIT 1', {}) YIELD executions, batches RETURN executions, batches").<Object>getProperty("batches")).isEqualTo(1L);
  }

  @Test
  void commitNeedsALimitAndAnImplicitTransaction() {
    assertThatThrownBy(() -> first("CALL apoc.periodic.commit('RETURN 1 AS c', {}) YIELD updates RETURN updates")).hasMessageContaining("limit");
    database.begin();
    try {
      assertThatThrownBy(() -> first("CALL apoc.periodic.commit('RETURN 0 AS c LIMIT 1', {}) YIELD updates RETURN updates")).hasMessageContaining("cannot run inside a transaction");
    } finally {
      database.rollback();
    }
  }

  private List<Object> counts(final String query) {
    final Result row = first(query);
    return row.getPropertyNames().stream().map(row::getProperty).map(value -> value instanceof Integer i ? (Object) i.longValue() : value).toList();
  }

  private long count(final String query) {
    return ((Number) first(query).getProperty("c")).longValue();
  }

  private Result first(final String query) {
    try (final ResultSet rs = database.command("opencypher", query, Map.of())) {
      return rs.next();
    }
  }
}
