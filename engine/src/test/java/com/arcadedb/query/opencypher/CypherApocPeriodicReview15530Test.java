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
 * SPDX-FileCopyrightText: © 2021-present Arcade Data Ltd (info@arcadedata.com)
 * SPDX-License-Identifier: Apache-2.0
 */
package com.arcadedb.query.opencypher;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.TestHelper;
import com.arcadedb.exception.TimeoutException;
import com.arcadedb.query.OperationType;
import com.arcadedb.query.opencypher.parser.Cypher25AntlrParser;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The review of the apoc.cypher.run family and apoc.periodic.iterate / commit (#14008, #14009): what APOC 5.26.33 does (Periodic.java, PeriodicUtils.java) and
 * what the engine's gates need from a procedure that runs a statement given as text.
 */
class CypherApocPeriodicReview15530Test extends TestHelper {
  private static final String ADMIN_STATEMENT = "'CREATE USER probe SET PASSWORD \\'x\\''";

  @Test
  void aNonMapParameterArgumentIsRefusedEvenInAnOptionalCall() {
    assertThatThrownBy(() -> rows("OPTIONAL CALL apoc.cypher.run('RETURN 1 AS x', 42) YIELD value RETURN value")).hasMessageContaining("must be a map");
    assertThatThrownBy(() -> rows("OPTIONAL CALL apoc.cypher.doIt('RETURN 1 AS x', 42) YIELD value RETURN value")).hasMessageContaining("must be a map");
    assertThatThrownBy(() -> rows("OPTIONAL CALL apoc.periodic.commit('RETURN 0 AS c LIMIT 1', 42) YIELD updates RETURN updates")).hasMessageContaining("must be a map");
    assertThatThrownBy(() -> rows("OPTIONAL CALL apoc.periodic.iterate('RETURN 1 AS x', 'RETURN 1', 42) YIELD batches RETURN batches")).hasMessageContaining("must be a map");
  }

  @Test
  void theProceduresThatRunAStatementDeclareWhatItRuns() {
    for (final String call : List.of("apoc.cypher.doIt(" + ADMIN_STATEMENT + ", {})", "apoc.cypher.runWrite(" + ADMIN_STATEMENT + ", {})"))
      assertThat(operationTypes("CALL " + call + " YIELD value RETURN value")).as(call).contains(OperationType.ADMIN);
    assertThat(operationTypes("CALL apoc.periodic.commit(" + ADMIN_STATEMENT + ", {}) YIELD updates RETURN updates")).contains(OperationType.ADMIN);
    assertThat(operationTypes("CALL apoc.periodic.iterate('RETURN 1 AS x', " + ADMIN_STATEMENT + ", {}) YIELD batches RETURN batches")).contains(OperationType.ADMIN);
    assertThat(operationTypes("CALL apoc.periodic.iterate(" + ADMIN_STATEMENT + ", 'RETURN 1', {}) YIELD batches RETURN batches")).contains(OperationType.ADMIN);
  }

  @Test
  void aLiteralDataStatementDeclaresOnlyItsWritesAndATextComputedAtRunTimeEveryKind() {
    assertThat(operationTypes("CALL apoc.cypher.doIt('CREATE (:X)', {}) YIELD value RETURN value")).containsExactly(OperationType.CREATE);
    assertThat(operationTypes("CALL apoc.cypher.doIt($s, {}) YIELD value RETURN value")).contains(OperationType.ADMIN, OperationType.SCHEMA, OperationType.CREATE);
  }

  @Test
  void runFirstColumnManyIsBoundedByTheHeapElementsCap() {
    database.command("opencypher", "UNWIND range(1, 11) AS i CREATE (:HX {v: i})").close();
    database.getConfiguration().setValue(GlobalConfiguration.QUERY_MAX_HEAP_ELEMENTS_ALLOWED_PER_OP, 10L);
    try {
      assertThatThrownBy(() -> rows("RETURN apoc.cypher.runFirstColumnMany('MATCH (n:HX) RETURN n.v', {}) AS v")).hasMessageContaining(
          GlobalConfiguration.QUERY_MAX_HEAP_ELEMENTS_ALLOWED_PER_OP.getKey());
      // the single form stops at the first row and holds nothing
      assertThat(rows("RETURN apoc.cypher.runFirstColumnSingle('MATCH (n:HX) RETURN n.v', {}) AS v")).hasSize(1);
    } finally {
      database.getConfiguration().setValue(GlobalConfiguration.QUERY_MAX_HEAP_ELEMENTS_ALLOWED_PER_OP, -1L);
    }
  }

  @Test
  void theDefaultBatchModeRunsTheActionOncePerBatch() {
    // APOC: UNWIND $_batch AS _batch WITH _batch.x AS x <action>, so a collect() sees the rows of the batch
    first("CALL apoc.periodic.iterate('UNWIND range(1,4) AS x RETURN x', 'WITH collect(x) AS xs CREATE (:PIB {xs: xs})', {batchSize: 2}) YIELD batches RETURN batches");
    assertThat(rows("MATCH (n:PIB) RETURN n.xs AS xs ORDER BY xs")).containsExactly(List.of(List.of(1L, 2L)), List.of(List.of(3L, 4L)));
  }

  @Test
  void singleModeRunsTheActionOncePerRow() {
    first("CALL apoc.periodic.iterate('UNWIND range(1,4) AS x RETURN x', 'WITH collect(x) AS xs CREATE (:PIS {xs: xs})', {batchSize: 2, batchMode: 'SINGLE'}) YIELD batches RETURN batches");
    assertThat(rows("MATCH (n:PIS) RETURN count(n) AS c")).containsExactly(List.of(4L));
  }

  @Test
  void batchSingleHandsTheActionTheBatchAsAParameter() {
    first("CALL apoc.periodic.iterate('UNWIND range(1,4) AS x RETURN x', 'UNWIND $_batch AS r CREATE (:PIT2 {x: r.x})', {batchSize: 2, batchMode: 'BATCH_SINGLE'}) YIELD batches RETURN batches");
    assertThat(rows("MATCH (n:PIT2) RETURN count(n) AS c")).containsExactly(List.of(4L));
  }

  @Test
  void anActionThatUnwindsTheBatchItselfIsRunAsWritten() {
    first("CALL apoc.periodic.iterate('UNWIND range(1,4) AS x RETURN x', 'UNWIND $_batch AS r CREATE (:PIU {x: r.x})', {batchSize: 2}) YIELD batches RETURN batches");
    assertThat(rows("MATCH (n:PIU) RETURN count(n) AS c")).containsExactly(List.of(4L));
  }

  @Test
  void aBatchModeThatIsNotOneOfTheThreeIsRefused() {
    assertThatThrownBy(() -> rows("CALL apoc.periodic.iterate('RETURN 1 AS x', 'RETURN 1', {batchMode: 'nope'}) YIELD batches RETURN batches")).hasMessageContaining("batchMode");
  }

  @Test
  void aCommitThatFailsIsAFailedCommitAndLeavesTheEnclosingTransactionAlone() {
    database.command("opencypher", "CREATE CONSTRAINT FOR (p:PU) REQUIRE p.id IS UNIQUE").close();
    database.command("opencypher", "CREATE (:PU {id: 1})").close();
    final Result row = first("CALL apoc.periodic.commit('CREATE (:PU {id: 1}) RETURN 1 AS c LIMIT 1', {}) YIELD failedBatches, failedCommits, commitErrors "
        + "CALL apoc.periodic.commit('RETURN 0 AS c LIMIT 1', {}) YIELD batches RETURN failedBatches, failedCommits, commitErrors, batches");
    assertThat(row.<Object>getProperty("failedCommits")).isEqualTo(1L);
    assertThat(row.<Object>getProperty("failedBatches")).isEqualTo(0L);
    assertThat((Map<?, ?>) row.getProperty("commitErrors")).hasSize(1);
    assertThat(row.<Object>getProperty("batches")).isEqualTo(1L);
    assertThat(rows("MATCH (n:PU) RETURN count(n) AS c")).containsExactly(List.of(1L));
  }

  @Test
  void aBatchThatFailsToCommitIsRolledBackAndALaterCallOfTheStatementStillRuns() {
    database.command("opencypher", "CREATE CONSTRAINT FOR (p:PV) REQUIRE p.id IS UNIQUE").close();
    database.command("opencypher", "CREATE (:PV {id: 1})").close();
    final Result row = first("CALL apoc.periodic.iterate('UNWIND [1, 2] AS x RETURN x', 'CREATE (:PV {id: 1})', {batchSize: 1}) YIELD failedBatches "
        + "CALL apoc.periodic.iterate('RETURN 1 AS x', 'CREATE (:PW {x: x})', {}) YIELD batches, committedOperations RETURN failedBatches, batches, committedOperations");
    assertThat(row.<Object>getProperty("failedBatches")).isEqualTo(2L);
    assertThat(row.<Object>getProperty("committedOperations")).isEqualTo(1L);
    assertThat(rows("MATCH (n:PV) RETURN count(n) AS c")).containsExactly(List.of(1L));
    assertThat(rows("MATCH (n:PW) RETURN count(n) AS c")).containsExactly(List.of(1L));
  }

  @Test
  @Timeout(60)
  void aCommitLoopStopsAtTheDeadlineOfTheCommand() {
    database.getConfiguration().setValue(GlobalConfiguration.COMMAND_TIMEOUT, 500L);
    try {
      assertThatThrownBy(() -> rows("CALL apoc.periodic.commit('RETURN 1 AS c LIMIT 1', {}) YIELD updates RETURN updates")).hasRootCauseInstanceOf(TimeoutException.class);
    } finally {
      database.getConfiguration().setValue(GlobalConfiguration.COMMAND_TIMEOUT, 0L);
    }
  }

  @Test
  @Timeout(60)
  void aRetryLoopStopsAtTheDeadlineOfTheCommand() {
    database.getConfiguration().setValue(GlobalConfiguration.COMMAND_TIMEOUT, 500L);
    try {
      assertThatThrownBy(() -> rows("CALL apoc.periodic.iterate('UNWIND range(1, 1000000) AS x RETURN x', 'CREATE (:PX {x: 1 / 0})', {batchSize: 1, retries: 1000000}) YIELD batches RETURN batches"))
          .hasRootCauseInstanceOf(TimeoutException.class);
    } finally {
      database.getConfiguration().setValue(GlobalConfiguration.COMMAND_TIMEOUT, 0L);
    }
  }

  @Test
  void aStatementKnowsItCallsAProcedureThatCommitsInBatchesWhereverTheCallIs() {
    final String call = "CALL apoc.periodic.commit('RETURN 0 AS c LIMIT 1', {}) YIELD updates RETURN updates";
    assertThat(hasBatchCommittingProcedure(call)).isTrue();
    assertThat(hasBatchCommittingProcedure(call + " UNION RETURN 1 AS updates")).isTrue();
    assertThat(hasBatchCommittingProcedure("RETURN 1 AS updates UNION " + call)).isTrue();
    assertThat(hasBatchCommittingProcedure("CALL { " + call + " } RETURN updates")).isTrue();
    assertThat(hasBatchCommittingProcedure("CALL apoc.cypher.run('RETURN 1 AS x', {}) YIELD value RETURN value")).isFalse();
    assertThat(hasBatchCommittingProcedure("RETURN 1 AS x UNION RETURN 2 AS x")).isFalse();
  }

  private static boolean hasBatchCommittingProcedure(final String query) {
    return new Cypher25AntlrParser().parse(query).hasBatchCommittingProcedure();
  }

  private Set<OperationType> operationTypes(final String query) {
    return database.getQueryEngine("opencypher").analyze(query).getOperationTypes();
  }

  private List<List<Object>> rows(final String query) {
    try (final ResultSet rs = database.command("opencypher", query, Map.of())) {
      final List<List<Object>> rows = new ArrayList<>();
      while (rs.hasNext()) {
        final Result row = rs.next();
        rows.add(row.getPropertyNames().stream().map(row::getProperty).map(value -> value instanceof Integer i ? (Object) i.longValue() : value).toList());
      }
      return rows;
    }
  }

  private Result first(final String query) {
    try (final ResultSet rs = database.command("opencypher", query, Map.of())) {
      return rs.next();
    }
  }
}
