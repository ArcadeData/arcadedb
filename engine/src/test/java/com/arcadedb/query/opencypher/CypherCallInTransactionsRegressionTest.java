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
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.RID;
import com.arcadedb.database.TransactionRetryAndRollbackTest;
import com.arcadedb.event.AfterRecordCreateListener;
import com.arcadedb.exception.CommandParsingException;
import com.arcadedb.exception.ConcurrentModificationException;
import com.arcadedb.exception.DuplicatedKeyException;
import com.arcadedb.exception.ImplicitTransactionRequiredException;
import com.arcadedb.exception.ValidationException;
import com.arcadedb.function.java.JavaClassFunctionLibraryDefinition;
import com.arcadedb.graph.Vertex;
import com.arcadedb.graph.olap.GraphAnalyticalViewRegistry;
import com.arcadedb.query.opencypher.procedures.CypherProcedure;
import com.arcadedb.query.opencypher.procedures.CypherProcedureRegistry;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.QueryStatistics;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultInternal;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Regression tests for {@code CALL { ... } IN TRANSACTIONS}: refused inside a transaction the caller owns, a validated batch size,
 * existence checks and retries at every commit point the CALL introduces, ON ERROR / REPORT STATUS, and outer rows that see what
 * earlier batches committed.
 *
 * Each nested class holds the regression tests of one GitHub issue, with the description of the bug on the class and the issue number above each test.
 */
class CypherCallInTransactionsRegressionTest {
  /**
   * Issue #11588: CALL { ... } IN TRANSACTIONS inside a transaction its caller owns (HTTP /begin, Bolt BEGIN, an embedded
   * begin() or transaction()) committed its batches on their own, so the caller's ROLLBACK did not undo them. The statement
   * is now refused there, as Neo4j does, and keeps running in batches in an implicit transaction: none at all, or the one a
   * server opens around one request.
   */
  @Nested
  class CallInTransactionsExplicitTx extends TestHelper {

    private static final String STATEMENT = "UNWIND range(1, 25) AS i CALL { WITH i CREATE (:X {i: i}) } IN TRANSACTIONS OF 10 ROWS";

    @Override
    protected void beginTest() {
      database.transaction(() -> database.getSchema().createVertexType("X"));
    }

    // Regression: #11588
    @Test
    void refusedInClientManagedTransactionAndRollbackLeavesNothing() {
      database.begin();
      // What PostBeginHandler and the Bolt BEGIN do for the transaction the client owns
      ((DatabaseInternal) database).getTransaction().setClientManaged(true);
      try {
        database.command("opencypher", "CREATE (:X {i: 0})");
        assertThatThrownBy(() -> database.command("opencypher", STATEMENT))
            .isInstanceOf(ImplicitTransactionRequiredException.class)
            .hasMessageContaining("implicit transaction");
      } finally {
        database.rollback();
      }

      assertThat(countX()).isZero();
    }

    // Regression: #11588
    @Test
    void runsInBatchesWithoutTransaction() {
      database.command("opencypher", STATEMENT);
      assertThat(countX()).isEqualTo(25);
    }

    // Regression: #11588
    @Test
    void refusedInEmbeddedTransactionAndNothingCommitted() {
      assertThatThrownBy(() -> database.transaction(() -> {
        database.command("opencypher", "CREATE (:X {i: 0})");
        database.command("opencypher", STATEMENT);
      })).hasStackTraceContaining("can only be executed in an implicit transaction");

      assertThat(countX()).isZero();
    }

    // Regression: #11588
    @Test
    void refusedInEmbeddedBeginAndRollbackLeavesNothing() {
      database.begin();
      try {
        assertThatThrownBy(() -> database.command("opencypher", STATEMENT))
            .isInstanceOf(ImplicitTransactionRequiredException.class)
            .hasMessageContaining("implicit transaction");
      } finally {
        database.rollback();
      }

      assertThat(countX()).isZero();
    }

    // Regression: #11588
    @Test
    void runsInServerOpenedTransaction() {
      // What the HTTP auto-commit wrapper does around every command it runs
      database.transaction(() -> {
        ((DatabaseInternal) database).getTransaction().setImplicit(true);
        database.command("opencypher", STATEMENT);
      });
      assertThat(countX()).isEqualTo(25);
    }

    // Regression: #11588
    @Test
    void refusedOnceTheClientDeclaresTheImplicitTransactionItsOwn() {
      // A Postgres BEGIN sent inside the implicit block of a pipeline joins that block and declares it the client's
      database.begin();
      ((DatabaseInternal) database).getTransaction().setImplicit(true);
      ((DatabaseInternal) database).getTransaction().setClientManaged(true);
      try {
        assertThatThrownBy(() -> database.command("opencypher", STATEMENT))
            .isInstanceOf(ImplicitTransactionRequiredException.class)
            .hasMessageContaining("implicit transaction");
      } finally {
        database.rollback();
      }

      assertThat(countX()).isZero();
    }

    private long countX() {
      return database.query("opencypher", "MATCH (x:X) RETURN count(x) AS c").next().<Number>getProperty("c").longValue();
    }
  }

  /**
   * Regression tests for #12983: the batch size of {@code CALL { ... } IN TRANSACTIONS OF n ROWS} was narrowed with
   * {@code intValue()} and never validated, so {@code OF 0 ROWS}, {@code OF -1 ROWS} and {@code OF 4294967296 ROWS} (2^32
   * wraps to 0) collected an empty first batch, which the step read as the end of its input: every outer row was dropped,
   * the body never ran and the statement answered success. Neo4j refuses a batch size that is not a positive integer.
   */
  @Nested
  class CallInTransactionsBatchSize extends TestHelper {

    private static final String PREFIX = "UNWIND range(1, 5) AS i CALL { WITH i CREATE (:X {i: i}) } IN TRANSACTIONS OF ";

    private long countX() {
      try (final ResultSet rs = database.query("opencypher", "MATCH (x:X) RETURN count(x) AS c")) {
        return rs.next().<Number>getProperty("c").longValue();
      }
    }

    // Regression: #12983
    @ParameterizedTest
    @ValueSource(strings = { "0", "-1", "-9223372036854775808", "1.5", "0.0", "'3'" })
    void aBatchSizeThatIsNotAPositiveIntegerIsRefused(final String size) {
      assertThatThrownBy(() -> database.command("opencypher", PREFIX + size + " ROWS").close())
          .isInstanceOf(CommandParsingException.class).hasMessageContaining("batch size");
      assertThat(countX()).as("a refused statement wrote nothing").isZero();
    }

    // Regression: #12983
    @Test
    void aParameterThatIsNotAPositiveIntegerIsRefused() {
      for (final Object size : new Object[] { 0, -3, 2.5d, "4" })
        assertThatThrownBy(() -> database.command("opencypher", PREFIX + "$size ROWS", Map.of("size", size)).close())
            .isInstanceOf(CommandParsingException.class).hasMessageContaining("batch size");
      assertThat(countX()).isZero();
    }

    // Regression: #12983
    @ParameterizedTest
    @ValueSource(strings = { "1", "2", "5", "6", "2147483647", "2147483648", "4294967296", "4294967297", "9223372036854775807" })
    void aPositiveBatchSizeRunsEveryRowWhateverItsMagnitude(final String size) {
      database.command("opencypher", PREFIX + size + " ROWS").close();
      assertThat(countX()).isEqualTo(5L);
    }

    // Regression: #12983
    @Test
    void aBatchSizeBeyondTheIntRangeIsOneBatchOfEverything() {
      try (final ResultSet rs = database.command("opencypher",
          "UNWIND range(1, 5) AS i CALL { WITH i CREATE (:X {i: i}) } IN TRANSACTIONS OF 4294967296 ROWS "
              + "ON ERROR CONTINUE REPORT STATUS AS s RETURN count(DISTINCT s.transactionId) AS batches")) {
        assertThat(rs.next().<Number>getProperty("batches").longValue()).isEqualTo(1L);
      }
      assertThat(countX()).isEqualTo(5L);
    }

    // Regression: #12983
    /** A BigDecimal parameter keeps its fraction and a BigInteger its size: {@code longValue()} dropped the one and wrapped the other. */
    @Test
    void aBigNumberParameterIsReadByItsValueNotItsLow64Bits() {
      assertThatThrownBy(() -> database.command("opencypher", PREFIX + "$size ROWS", Map.of("size", new BigDecimal("1.5"))).close())
          .isInstanceOf(CommandParsingException.class).hasMessageContaining("batch size");
      for (final Object size : new Object[] { new BigInteger("-9223372036854775809"), new BigInteger("-18446744073709551615"),
          new BigDecimal("0"), new BigDecimal("-2") })
        assertThatThrownBy(() -> database.command("opencypher", PREFIX + "$size ROWS", Map.of("size", size)).close())
            .isInstanceOf(CommandParsingException.class).hasMessageContaining("batch size");
      assertThat(countX()).as("a refused statement wrote nothing").isZero();

      // an integral BigDecimal and a BigInteger past the long range are sizes: 2^64 + 1 is one batch of everything, not a batch of 1
      for (final Object size : new Object[] { new BigDecimal("2"), new BigDecimal("2.0"), new BigInteger("9223372036854775808"),
          new BigInteger("18446744073709551617"), new BigDecimal("1E+30") }) {
        try (final ResultSet rs = database.command("opencypher", PREFIX + "$size ROWS ON ERROR CONTINUE REPORT STATUS AS s "
            + "RETURN count(DISTINCT s.transactionId) AS batches", Map.of("size", size))) {
          final long batches = rs.next().<Number>getProperty("batches").longValue();
          assertThat(batches).as("batches of " + size).isEqualTo(size instanceof BigDecimal d && d.intValue() == 2 ? 3L : 1L);
        }
      }
      assertThat(countX()).isEqualTo(25L);
    }
  }

  /**
   * Issue #13221: {@code CALL { ... } IN TRANSACTIONS} commits work partway through the statement - what the statement wrote before
   * the CALL (#13172) and each batch - while the deferred existence checks of #7945 ran only once, at the end of the statement. A
   * record left without its MANDATORY property was committed at one of those points; the check at the end then deleted it in a
   * transaction the statement's failure rolled back, so the record stayed, and the error still said "The record has been removed".
   * <p>
   * The checks now also run at every commit point the CALL introduces, as Neo4j validates existence constraints when an inner
   * transaction commits: before the commit of the statement's writes ahead of a batch (a violation fails the statement before
   * anything is committed), and before each batch's own commit (a violation is a failure of that batch, governed by ON ERROR).
   *
   * @author robfrank (ro.franchini@gmail.com)
   */
  @Nested
  class CallInTransactionsExistenceChecks extends TestHelper {

    private static final String BATCHED = "UNWIND range(10, 19) AS i "//
        + "CALL (i) { CREATE (x:T {id: i}) SET x.m = CASE WHEN i = 15 THEN null ELSE 'y' END } IN TRANSACTIONS OF 3 ROWS";

    /** A batch body holding 1200 provisional records at once (past the sweep threshold of 1000), then completing every one of them. */
    private static final String CREATE_1200_THEN_COMPLETE = //
        "UNWIND range(1, 1200) AS j CREATE (x:T {id: j}) WITH collect(x) AS xs UNWIND xs AS x SET x.m = 'y'";

    @Override
    protected void beginTest() {
      database.command("sql", "CREATE VERTEX TYPE T");
      database.command("sql", "CREATE PROPERTY T.id INTEGER");
      database.command("sql", "CREATE PROPERTY T.m STRING (mandatory true)");
      database.command("sql", "CREATE VERTEX TYPE Person");
      database.command("sql", "CREATE PROPERTY Person.name STRING (mandatory true)");
    }

    // Regression: #13221
    /** The repro of the issue: a batch-body record left incomplete is not committed, and ON ERROR FAIL ends the statement there. */
    @Test
    void anIncompleteRecordOfABatchIsNotCommittedUnderOnErrorFail() {
      assertThatThrownBy(() -> drain(BATCHED))
          .satisfies(e -> assertValidationFailure(e, "'T.m' is mandatory"));

      assertThat(incompleteTs()).isEmpty();
      // the batch (10, 11, 12) committed; the batch holding 15 failed and no later batch ran
      assertThat(ids()).containsExactly(10, 11, 12);
      assertThat(database.isTransactionActive()).isFalse();
    }

    // Regression: #13221
    @Test
    void anIncompleteRecordOfABatchFailsOnlyThatBatchUnderOnErrorContinue() {
      final List<Result> rows = rows("UNWIND range(10, 19) AS i "//
          + "CALL (i) { CREATE (x:T {id: i}) SET x.m = CASE WHEN i = 15 THEN null ELSE 'y' END } "//
          + "IN TRANSACTIONS OF 3 ROWS ON ERROR CONTINUE REPORT STATUS AS s RETURN i, s");

      assertThat(incompleteTs()).isEmpty();
      assertThat(ids()).containsExactly(10, 11, 12, 16, 17, 18, 19);
      assertThat(rows).hasSize(10);
      for (final Result row : rows) {
        final int i = row.<Number>getProperty("i").intValue();
        final Map<String, Object> status = row.getProperty("s");
        final boolean failedBatch = i >= 13 && i <= 15;
        assertThat(status.get("committed")).isEqualTo(!failedBatch);
        if (failedBatch)
          assertThat((String) status.get("errorMessage")).contains("'T.m' is mandatory");
      }
    }

    // Regression: #13221
    @Test
    void anIncompleteRecordOfABatchStopsTheLaterBatchesUnderOnErrorBreak() {
      drain("UNWIND range(10, 19) AS i "//
          + "CALL (i) { CREATE (x:T {id: i}) SET x.m = CASE WHEN i = 15 THEN null ELSE 'y' END } IN TRANSACTIONS OF 3 ROWS ON ERROR BREAK");

      assertThat(incompleteTs()).isEmpty();
      assertThat(ids()).containsExactly(10, 11, 12);
    }

    // Regression: #13221
    /** A record the statement created before the CALL and never completed is refused before the commit ahead of the first batch. */
    @Test
    void anIncompleteRecordBeforeTheCallIsNotCommitted() {
      assertThatThrownBy(() -> drain("CREATE (p:Person {id: 1}) WITH p CALL (p) { CREATE (:T {id: 1, m: 'y'}) } IN TRANSACTIONS RETURN p"))
          .satisfies(e -> assertValidationFailure(e, "'Person.name' is mandatory"));

      assertThat(nodes("Person")).isEmpty();
      // no batch ran
      assertThat(nodes("T")).isEmpty();
      assertThat(database.isTransactionActive()).isFalse();
    }

    // Regression: #13221
    /** The same inside the implicit transaction a server opens around a request (HTTP, gRPC, MCP). */
    @Test
    void anIncompleteRecordBeforeTheCallIsNotCommittedInsideAServerOpenedTransaction() {
      assertThatThrownBy(() -> database.transaction(() -> {
        ((DatabaseInternal) database).getTransaction().setImplicit(true);
        drain("CREATE (p:Person {id: 1}) WITH p CALL (p) { CREATE (:T {id: 1, m: 'y'}) } IN TRANSACTIONS RETURN p");
      })).satisfies(e -> assertValidationFailure(e, "'Person.name' is mandatory"));

      assertThat(nodes("Person")).isEmpty();
      assertThat(nodes("T")).isEmpty();
    }

    // Regression: #13221
    /** ON ERROR governs the batches, not the statement's own writes before the CALL. */
    @Test
    void anIncompleteRecordBeforeTheCallFailsTheStatementWhateverOnErrorSays() {
      assertThatThrownBy(() -> drain("CREATE (p:Person {id: 1}) WITH p UNWIND range(1, 3) AS i "//
          + "CALL (i) { CREATE (:T {id: i, m: 'y'}) } IN TRANSACTIONS OF 1 ROW ON ERROR CONTINUE"))
          .satisfies(e -> assertValidationFailure(e, "'Person.name' is mandatory"));

      assertThat(nodes("Person")).isEmpty();
      assertThat(nodes("T")).isEmpty();
    }

    // Regression: #13221
    /** What the deferral exists for still works on both sides of the CALL: the record completed before its commit point. */
    @Test
    void recordsCompletedBeforeTheirCommitPointAreKept() {
      drain("CREATE (p:Person {id: 1}) SET p.name = 'a' WITH p UNWIND range(1, 4) AS i "//
          + "CALL (i) { MERGE (x:T {id: i}) SET x.m = 'y' } IN TRANSACTIONS OF 2 ROWS");

      assertThat(count("MATCH (n:Person {name: 'a'}) RETURN count(n) AS c")).isEqualTo(1L);
      assertThat(ids()).containsExactly(1, 2, 3, 4);
    }

    // Regression: #13221
    /** A record created after the CALL is still checked at the end of the statement, and taken back for real. */
    @Test
    void anIncompleteRecordAfterTheCallIsStillTakenBack() {
      assertThatThrownBy(() -> drain("UNWIND range(1, 2) AS i CALL (i) { CREATE (:T {id: i, m: 'y'}) } IN TRANSACTIONS OF 1 ROW "//
          + "WITH count(*) AS c CREATE (:Person {id: c})"))
          .satisfies(e -> assertValidationFailure(e, "'Person.name' is mandatory"));

      assertThat(nodes("Person")).isEmpty();
      assertThat(ids()).containsExactly(1, 2);
    }

    // Regression: #13221
    /**
     * A record a batch created is validated when the batch commits, as in Neo4j: a clause after the CALL cannot complete it any
     * more, the batch has committed by then.
     */
    @Test
    void aBatchRecordIsCheckedWhenTheBatchCommitsNotAfterTheCall() {
      assertThatThrownBy(() -> drain("UNWIND [1] AS i CALL (i) { CREATE (x:T {id: i}) RETURN x } IN TRANSACTIONS SET x.m = 'y'"))
          .satisfies(e -> assertValidationFailure(e, "'T.m' is mandatory"));

      assertThat(nodes("T")).isEmpty();
    }

    // Regression: #13221
    /**
     * A nested {@code CALL { ... } IN TRANSACTIONS} commits its batches in a transaction nested in the enclosing batch's, which does
     * not see what the enclosing batch wrote: the inner commit point checks only the records of the inner batch, and the record the
     * enclosing batch left incomplete is still refused when that batch commits. It used to be forgotten at the inner commit point (the
     * inner transaction could not read it back), and the enclosing batch committed it incomplete.
     */
    @Test
    void anIncompleteRecordOfAnEnclosingBatchSurvivesTheCommitOfANestedBatch() {
      assertThatThrownBy(() -> drain("UNWIND [1] AS i CALL (i) { CREATE (p:Person {id: i}) WITH p, i "//
          + "CALL (i) { CREATE (:T {id: i, m: 'y'}) } IN TRANSACTIONS } IN TRANSACTIONS"))
          .satisfies(e -> assertValidationFailure(e, "'Person.name' is mandatory"));

      assertThat(nodes("Person")).isEmpty();
      assertThat(database.isTransactionActive()).isFalse();
    }

    // Regression: #13221
    /** The same when the nested batch fails and ON ERROR CONTINUE undoes it: only the nested batch's records go with it. */
    @Test
    void anIncompleteRecordOfAnEnclosingBatchSurvivesTheRollbackOfANestedBatch() {
      assertThatThrownBy(() -> drain("UNWIND [1] AS i CALL (i) { CREATE (p:Person {id: i}) WITH p, i "//
          + "CALL (i) { CREATE (:T {id: i}) } IN TRANSACTIONS ON ERROR CONTINUE } IN TRANSACTIONS"))
          .satisfies(e -> assertValidationFailure(e, "'Person.name' is mandatory"));

      assertThat(nodes("Person")).isEmpty();
      assertThat(incompleteTs()).isEmpty();
      assertThat(database.isTransactionActive()).isFalse();
    }

    // Regression: #13221
    /** A record of the enclosing batch completed after the nested CALL is kept: the nested commit point does not judge it. */
    @Test
    void aRecordOfAnEnclosingBatchCompletedAfterANestedBatchIsKept() {
      drain("UNWIND [1, 2] AS i CALL (i) { CREATE (p:Person {id: i}) WITH p, i "//
          + "CALL (i) { CREATE (:T {id: i, m: 'y'}) } IN TRANSACTIONS SET p.name = 'a' } IN TRANSACTIONS");

      assertThat(count("MATCH (n:Person {name: 'a'}) RETURN count(n) AS c")).isEqualTo(2L);
      assertThat(ids()).containsExactly(1, 2);
    }

    // Regression: #13221
    /**
     * A batch that fails for another reason while one of its records is still provisional (created, not yet completed) is undone
     * under ON ERROR CONTINUE: the record goes with the batch, nothing of it is checked or reported, and the later batches commit.
     */
    @Test
    void aBatchFailingForAnotherReasonWhileARecordIsProvisionalIsUndoneUnderOnErrorContinue() {
      final List<Result> rows = rows("UNWIND range(10, 19) AS i "//
          + "CALL (i) { CREATE (x:T {id: i}) WITH x, 10 / (i - 15) AS q SET x.m = toString(q) } "//
          + "IN TRANSACTIONS OF 3 ROWS ON ERROR CONTINUE REPORT STATUS AS s RETURN i, s");

      assertThat(incompleteTs()).isEmpty();
      assertThat(ids()).containsExactly(10, 11, 12, 16, 17, 18, 19);
      for (final Result row : rows) {
        final int i = row.<Number>getProperty("i").intValue();
        final Map<String, Object> status = row.getProperty("s");
        assertThat(status.get("committed")).isEqualTo(i < 13 || i > 15);
        if (i >= 13 && i <= 15)
          assertThat((String) status.get("errorMessage")).contains("by zero").doesNotContain("mandatory");
      }
    }

    // Regression: #13221
    /** The same under ON ERROR FAIL: the statement fails with the batch's own error, not with an existence violation. */
    @Test
    void aBatchFailingForAnotherReasonWhileARecordIsProvisionalFailsTheStatementWithItsOwnError() {
      assertThatThrownBy(() -> drain("UNWIND range(10, 19) AS i "//
          + "CALL (i) { CREATE (x:T {id: i}) WITH x, 10 / (i - 15) AS q SET x.m = toString(q) } IN TRANSACTIONS OF 3 ROWS"))
          .satisfies(e -> {
            Throwable cause = e;
            while (cause != null) {
              assertThat(cause).isNotInstanceOf(ValidationException.class);
              cause = cause.getCause();
            }
          });

      assertThat(incompleteTs()).isEmpty();
      assertThat(ids()).containsExactly(10, 11, 12);
      assertThat(database.isTransactionActive()).isFalse();
    }

    // Regression: #13221
    /**
     * A batch that holds more than a thousand provisional records at once sweeps its pending set, and the deferral still works: every
     * record is completed after all of them were created, and all of them are committed.
     */
    @Test
    void aBatchThatSweepsItsPendingRecordsCommitsTheCompletedOnes() {
      drain("UNWIND [1] AS i CALL (i) { " + CREATE_1200_THEN_COMPLETE + " } IN TRANSACTIONS");

      assertThat(incompleteTs()).isEmpty();
      assertThat(ids()).hasSize(1200);
    }

    // Regression: #13221
    /**
     * A sweep inside a nested batch leaves the records of the enclosing batch alone: it cannot read them from the nested transaction,
     * and dropping them from the pending set there, as a record no longer found, would let the enclosing batch commit an incomplete
     * record.
     */
    @Test
    void aSweepInsideANestedBatchKeepsTheIncompleteRecordOfTheEnclosingBatch() {
      assertThatThrownBy(() -> drain("UNWIND [1] AS i CALL (i) { CREATE (p:Person {id: i}) WITH p, i "//
          + "CALL (i) { " + CREATE_1200_THEN_COMPLETE + " } IN TRANSACTIONS } IN TRANSACTIONS"))
          .satisfies(e -> assertValidationFailure(e, "'Person.name' is mandatory"));

      assertThat(nodes("Person")).isEmpty();
      // the nested batch committed on its own
      assertThat(ids()).hasSize(1200);
      assertThat(database.isTransactionActive()).isFalse();
    }

    /**
     * The statement failed on the existence constraint, and the message says the record is gone, which the caller then checks: the
     * message used to claim it although the record had been committed.
     */
    private static void assertValidationFailure(final Throwable thrown, final String violation) {
      Throwable cause = thrown;
      while (cause != null && !(cause instanceof ValidationException))
        cause = cause.getCause();
      assertThat(cause).as("a ValidationException in the chain of %s", thrown).isNotNull();
      assertThat(cause.getMessage()).contains(violation).contains("has been removed");
    }

    private void drain(final String cypher) {
      try (final ResultSet resultSet = database.command("opencypher", cypher)) {
        while (resultSet.hasNext())
          resultSet.next();
      }
    }

    private List<Result> rows(final String cypher) {
      final List<Result> rows = new ArrayList<>();
      try (final ResultSet resultSet = database.command("opencypher", cypher)) {
        while (resultSet.hasNext())
          rows.add(resultSet.next());
      }
      return rows;
    }

    private List<Integer> ids() {
      final List<Integer> ids = new ArrayList<>();
      try (final ResultSet resultSet = database.query("opencypher", "MATCH (n:T) RETURN n.id AS id ORDER BY id")) {
        while (resultSet.hasNext())
          ids.add(resultSet.next().<Number>getProperty("id").intValue());
      }
      return ids;
    }

    private List<Integer> incompleteTs() {
      final List<Integer> ids = new ArrayList<>();
      try (final ResultSet resultSet = database.query("opencypher", "MATCH (n:T) WHERE n.m IS NULL RETURN n.id AS id")) {
        while (resultSet.hasNext())
          ids.add(resultSet.next().<Number>getProperty("id").intValue());
      }
      return ids;
    }

    /**
     * Every node of the label, read by a scan: an unfiltered {@code count(n)} can be answered from the buckets' cached record counters
     * rather than from the records, which is not the ground truth a removal assertion needs.
     */
    private List<Object> nodes(final String label) {
      final List<Object> nodes = new ArrayList<>();
      try (final ResultSet resultSet = database.query("opencypher", "MATCH (n:" + label + ") RETURN n")) {
        while (resultSet.hasNext())
          nodes.add(resultSet.next().getProperty("n"));
      }
      return nodes;
    }

    private long count(final String cypher) {
      try (final ResultSet resultSet = database.query("opencypher", cypher)) {
        return resultSet.next().<Number>getProperty("c").longValue();
      }
    }
  }

  /**
   * Regression tests for #11595: {@code CALL { ... } IN TRANSACTIONS ... ON ERROR CONTINUE}, {@code ON ERROR BREAK} and
   * {@code REPORT STATUS AS s} were parsed and ignored, so a failing batch failed the statement as {@code ON ERROR FAIL} does.
   * A UNIQUE key already holds {@code i = 25}, so of the five batches of 10 rows the third fails.
   */
  @Nested
  class CallInTransactionsOnError extends TestHelper {

    private static final String BODY = "UNWIND range(1, 50) AS i CALL { WITH i CREATE (:X {i: i}) } IN TRANSACTIONS OF 10 ROWS ";

    @Override
    protected void beginTest() {
      database.command("sql", "CREATE VERTEX TYPE X");
      database.command("sql", "CREATE PROPERTY X.i INTEGER");
      database.command("sql", "CREATE INDEX ON X (i) UNIQUE");
      database.transaction(() -> database.command("opencypher", "CREATE (:X {i: 25})"));
    }

    // Regression: #11595
    @Test
    void onErrorFailStillFailsTheStatement() {
      assertThatThrownBy(() -> database.command("opencypher", BODY + "ON ERROR FAIL"));
      assertThat(countX()).isEqualTo(21L);
    }

    // Regression: #11595
    @Test
    void onErrorContinueSkipsTheFailedBatch() {
      assertThat(single(BODY + "ON ERROR CONTINUE RETURN count(*) AS c").<Number>getProperty("c").longValue()).isEqualTo(50L);
      assertThat(countX()).isEqualTo(41L);
    }

    // Regression: #11595
    @Test
    void onErrorBreakStopsAtTheFailedBatch() {
      assertThat(single(BODY + "ON ERROR BREAK RETURN count(*) AS c").<Number>getProperty("c").longValue()).isEqualTo(50L);
      assertThat(countX()).isEqualTo(21L);
    }

    // Regression: #11595
    @Test
    void reportStatusWithContinue() {
      final Map<String, Long> byCommitted = grouped(
          BODY + "ON ERROR CONTINUE REPORT STATUS AS s RETURN s.committed AS k, count(*) AS c");
      assertThat(byCommitted).isEqualTo(Map.of("false", 10L, "true", 40L));

      final List<Result> failed = rows(
          "UNWIND range(21, 30) AS i CALL { WITH i CREATE (:X {i: i}) } IN TRANSACTIONS OF 10 ROWS ON ERROR CONTINUE "
              + "REPORT STATUS AS s RETURN i, s");
      assertThat(failed).hasSize(10);
      for (final Result row : failed) {
        final Map<?, ?> status = row.getProperty("s");
        assertThat(status.get("started")).isEqualTo(true);
        assertThat(status.get("committed")).isEqualTo(false);
        assertThat(status.get("transactionId")).isNotNull();
        assertThat((String) status.get("errorMessage")).contains("Duplicated key");
      }
    }

    // Regression: #11595
    @Test
    void reportStatusWithBreak() {
      final Map<String, Long> byStarted = grouped(
          BODY + "ON ERROR BREAK REPORT STATUS AS s RETURN s.started AS k, count(*) AS c");
      assertThat(byStarted).isEqualTo(Map.of("false", 20L, "true", 30L));

      database.transaction(() -> database.command("opencypher", "MATCH (x:X) WHERE x.i <> 25 DELETE x"));
      final List<Result> notStarted = rows(BODY + "ON ERROR BREAK REPORT STATUS AS s WITH i, s WHERE i > 30 RETURN i, s");
      assertThat(notStarted).hasSize(20);
      for (final Result row : notStarted) {
        final Map<?, ?> status = row.getProperty("s");
        assertThat(status.get("started")).isEqualTo(false);
        assertThat(status.get("committed")).isEqualTo(false);
        assertThat(status.get("transactionId")).isNull();
        assertThat(status.get("errorMessage")).isNull();
      }
    }

    // Regression: #11595
    @Test
    void aFailedBatchBindsTheReturnedVariablesToNull() {
      final Result row = single("UNWIND range(1, 50) AS i CALL { WITH i CREATE (x:X {i: i}) RETURN x.i AS v } "
          + "IN TRANSACTIONS OF 10 ROWS ON ERROR CONTINUE RETURN count(v) AS c, count(*) AS rows");
      assertThat(row.<Number>getProperty("c").longValue()).isEqualTo(40L);
      assertThat(row.<Number>getProperty("rows").longValue()).isEqualTo(50L);
    }

    // Regression: #11595
    @Test
    void aFailedBatchDoesNotRollBackTheCallersTransaction() {
      inServerOpenedTransaction(() -> {
        database.command("opencypher", "CREATE (:Pre {v: 1})");
        database.command("opencypher", BODY + "ON ERROR CONTINUE");
        assertThat(countLabel("Pre")).isEqualTo(1L);
      });
      assertThat(countLabel("Pre")).isEqualTo(1L);
      assertThat(countX()).isEqualTo(41L);
    }

    // Regression: #11595
    @Test
    void reportStatusNeedsContinueOrBreak() {
      assertThatThrownBy(() -> database.command("opencypher", BODY + "REPORT STATUS AS s RETURN s"))
          .hasMessageContaining("REPORT STATUS");
      assertThatThrownBy(() -> database.command("opencypher", BODY + "ON ERROR FAIL REPORT STATUS AS s RETURN s"))
          .hasMessageContaining("REPORT STATUS");
    }

    // Regression: #11595
    @Test
    void onErrorRetryIsRefusedRatherThanRunWithoutItsRetries() {
      for (final String clause : new String[] { "ON ERROR RETRY THEN CONTINUE", "ON ERROR RETRY FOR 5 SECONDS THEN BREAK",
          "ON ERROR RETRY" })
        assertThatThrownBy(() -> database.command("opencypher", BODY + clause)).as(clause).hasMessageContaining("ON ERROR RETRY");
      assertThat(countX()).isEqualTo(1L);
    }

    // Regression: #11595
    /**
     * A nested IN TRANSACTIONS with the default ON ERROR FAIL rolls back every level on failure, the caller's transaction
     * included, which an outer CONTINUE or BREAK cannot take back: the combination is refused before anything runs.
     */
    @Test
    void aNestedInTransactionsUnderContinueOrBreakIsRefused() {
      for (final String mode : new String[] { "CONTINUE", "BREAK" })
        assertThatThrownBy(() -> database.command("opencypher",
            "UNWIND range(1, 3) AS i CALL { WITH i CALL { WITH i CREATE (:X {i: i + 100}) } IN TRANSACTIONS } "
                + "IN TRANSACTIONS OF 1 ROWS ON ERROR " + mode)).as(mode).hasMessageContaining("cannot contain");
      assertThat(countX()).isEqualTo(1L);
    }

    // Regression: #11595
    /**
     * A label written in a failed batch is undone with it: the outer row is not redirected to the replacement record the
     * rolled-back batch created.
     */
    @Test
    void aLabelWrittenInAFailedBatchIsNotFollowed() {
      database.transaction(() -> database.command("opencypher", "CREATE (:A {id: 24}), (:A {id: 25}), (:A {id: 26})"));
      final List<Result> result = rows("MATCH (n:A) WITH n ORDER BY n.id CALL { WITH n SET n:B CREATE (:X {i: n.id}) } "
          + "IN TRANSACTIONS OF 1 ROWS ON ERROR CONTINUE RETURN n.id AS id, labels(n) AS l ORDER BY id");
      assertThat(result).hasSize(3);
      assertThat(result.get(1).<Number>getProperty("id").intValue()).isEqualTo(25);
      assertThat(result.get(1).<List<Object>>getProperty("l")).containsExactly("A");
      assertThat(result.get(0).<List<Object>>getProperty("l")).containsExactlyInAnyOrder("A", "B");
      assertThat(single("MATCH (n:A {id: 25}) RETURN labels(n) AS l").<List<Object>>getProperty("l")).containsExactly("A");
    }

    /** The failure comes from the body while it runs (division by zero at i = 25), after earlier rows of the batch wrote. */
    private static final String FAILING_BODY =
        "UNWIND range(1, 50) AS i CALL { WITH i CREATE (:Y {i: i, v: 100 / (i - 25)}) } IN TRANSACTIONS OF 10 ROWS ";

    // Regression: #11595
    @Test
    void aBatchFailingWhileItsBodyRunsIsUndoneUnderContinue() {
      assertThat(single(FAILING_BODY + "ON ERROR CONTINUE RETURN count(*) AS c").<Number>getProperty("c").longValue()).isEqualTo(50L);
      assertThat(countLabel("Y")).isEqualTo(40L);
    }

    // Regression: #11595
    @Test
    void aBatchFailingWhileItsBodyRunsIsUndoneUnderBreak() {
      assertThat(single(FAILING_BODY + "ON ERROR BREAK RETURN count(*) AS c").<Number>getProperty("c").longValue()).isEqualTo(50L);
      assertThat(countLabel("Y")).isEqualTo(20L);
    }

    // Regression: #11595
    @Test
    void aBodyFailureInsideACallerTransactionKeepsTheCallersWritesUnderContinue() {
      inServerOpenedTransaction(() -> {
        database.command("opencypher", "CREATE (:Pre {v: 1})");
        database.command("opencypher", FAILING_BODY + "ON ERROR CONTINUE");
        assertThat(countLabel("Pre")).isEqualTo(1L);
      });
      assertThat(countLabel("Pre")).isEqualTo(1L);
      assertThat(countLabel("Y")).isEqualTo(40L);
    }

    // Regression: #11595
    @Test
    void aBodyFailureInsideACallerTransactionKeepsTheCallersWritesUnderBreak() {
      inServerOpenedTransaction(() -> {
        database.command("opencypher", "CREATE (:Pre {v: 1})");
        database.command("opencypher", FAILING_BODY + "ON ERROR BREAK");
        assertThat(countLabel("Pre")).isEqualTo(1L);
      });
      assertThat(countLabel("Pre")).isEqualTo(1L);
      assertThat(countLabel("Y")).isEqualTo(20L);
    }

    // Regression: #11595
    @Test
    void aCommittedRowReportsItsStatus() {
      final List<Result> committed = rows(
          "UNWIND range(1, 5) AS i CALL { WITH i CREATE (:Z {i: i}) } IN TRANSACTIONS OF 5 ROWS ON ERROR CONTINUE "
              + "REPORT STATUS AS s RETURN i, s");
      assertThat(committed).hasSize(5);
      for (final Result row : committed) {
        final Map<?, ?> status = row.getProperty("s");
        assertThat(status.get("started")).isEqualTo(true);
        assertThat(status.get("committed")).isEqualTo(true);
        assertThat(status.get("transactionId")).isNotNull();
        assertThat(status.get("errorMessage")).isNull();
      }
    }

    // Regression: #11595
    @Test
    void anOptionalCallWithNoInnerRowReportsItsStatus() {
      final List<Result> result = rows(
          "UNWIND range(1, 3) AS i OPTIONAL CALL { WITH i MATCH (x:X {i: i + 1000}) RETURN x.i AS v } IN TRANSACTIONS OF 2 ROWS "
              + "ON ERROR CONTINUE REPORT STATUS AS s RETURN i, v, s");
      assertThat(result).hasSize(3);
      for (final Result row : result) {
        final Map<?, ?> status = row.getProperty("s");
        assertThat(row.<Object>getProperty("v")).isNull();
        assertThat(status.get("committed")).isEqualTo(true);
        assertThat(status.get("transactionId")).isNotNull();
        assertThat(status.get("errorMessage")).isNull();
      }
    }

    /**
     * Since #11588 a transaction its caller owns refuses CALL { ... } IN TRANSACTIONS (#12386), so the one surrounding
     * transaction the statement still runs in is the implicit one a server opens around a request: what the HTTP auto-commit
     * wrapper does around every command it runs.
     */
    private void inServerOpenedTransaction(final Runnable body) {
      database.transaction(() -> {
        ((DatabaseInternal) database).getTransaction().setImplicit(true);
        body.run();
      });
    }

    // Regression: #11595
    @Test
    void aFailedBatchInsideATransactionTheCallerOwnsIsRefusedAndLeavesNothing() {
      assertThatThrownBy(() -> database.transaction(() -> {
        database.command("opencypher", "CREATE (:Pre {v: 1})");
        database.command("opencypher", BODY + "ON ERROR CONTINUE");
      })).hasStackTraceContaining("can only be executed in an implicit transaction");
      assertThat(countLabel("Pre")).isZero();
      assertThat(countX()).isEqualTo(1L);
    }

    private long countX() {
      return countLabel("X");
    }

    private long countLabel(final String label) {
      return single("MATCH (n:" + label + ") RETURN count(n) AS c").<Number>getProperty("c").longValue();
    }

    private Result single(final String query) {
      final List<Result> rows = rows(query);
      assertThat(rows).hasSize(1);
      return rows.getFirst();
    }

    private List<Result> rows(final String query) {
      final List<Result> out = new ArrayList<>();
      try (final ResultSet rs = database.command("opencypher", query)) {
        while (rs.hasNext())
          out.add(rs.next());
      }
      return out;
    }

    private Map<String, Long> grouped(final String query) {
      final Map<String, Long> out = new TreeMap<>();
      for (final Result row : rows(query))
        out.put(String.valueOf(row.<Object>getProperty("k")), row.<Number>getProperty("c").longValue());
      return out;
    }
  }

  /**
   * Issue #13223: the HTTP, gRPC and MCP auto-commit wrappers run a request in {@code Database.transaction(block, false, retries)}
   * and replay the whole block on a conflict. A {@code CALL { ... } IN TRANSACTIONS} commits its batches (and, since #13172, the
   * statement's writes before the CALL) while the block runs, so a conflict after that point replayed work already durable: the
   * batches were applied twice. A block that committed part of its work is not retried any more: the conflict reaches the caller,
   * as a failure no layer retries (issue #13251).
   * <p>
   * Every test here runs the statement the way those wrappers do: inside {@code transaction(..., false, 3)}, in the implicit
   * transaction they open around one request.
   */
  @Nested
  class CallInTransactionsRetry extends TestHelper {

    private static final int ATTEMPTS = 3;

    @Override
    protected void beginTest() {
      database.command("sql", "CREATE VERTEX TYPE Pre13223");
      database.command("sql", "CREATE VERTEX TYPE Batch13223");
      database.command("sql", "CREATE VERTEX TYPE Counter13223");
    }

    // Regression: #13223
    /** Batches only, nothing written before the CALL: a conflict after them must not run the batches again. */
    @Test
    void committedBatchesAreNotReplayedAfterALateConflict() {
      final AtomicInteger attempts = new AtomicInteger();
      assertThatThrownBy(() -> runAsTheServerWrapperDoes(attempts,
          "UNWIND range(1, 3) AS i CALL (i) { CREATE (:Batch13223 {i: i}) } IN TRANSACTIONS OF 1 ROW", true))
          .satisfies(TransactionRetryAndRollbackTest::assertNotReplayable);

      assertThat(attempts.get()).isEqualTo(1);
      assertThat(count("Batch13223")).isEqualTo(3L);
      assertThat(database.isTransactionActive()).isFalse();
    }

    // Regression: #13223
    /** The writes before the CALL, committed before the first batch since #13172, are not replayed either. */
    @Test
    void writesBeforeTheCallAndBatchesAreNotReplayedAfterALateConflict() {
      final AtomicInteger attempts = new AtomicInteger();
      assertThatThrownBy(() -> runAsTheServerWrapperDoes(attempts,
          "CREATE (:Pre13223) WITH 1 AS one UNWIND range(1, 3) AS i CALL (i) { CREATE (:Batch13223 {i: i}) } IN TRANSACTIONS OF 1 ROW",
          true))
          .satisfies(TransactionRetryAndRollbackTest::assertNotReplayable);

      assertThat(attempts.get()).isEqualTo(1);
      assertThat(count("Pre13223")).isEqualTo(1L);
      assertThat(count("Batch13223")).isEqualTo(3L);
    }

    // Regression: #13223
    /** A batch that failed under ON ERROR CONTINUE committed nothing, but the batches around it did: no replay. */
    @Test
    void onErrorContinueKeepsTheBatchesThatCommittedAndIsNotReplayed() {
      final AtomicInteger attempts = new AtomicInteger();
      assertThatThrownBy(() -> runAsTheServerWrapperDoes(attempts,
          "UNWIND [1, 0, 2] AS i CALL (i) { CREATE (:Batch13223 {i: 1 / i}) } IN TRANSACTIONS OF 1 ROW ON ERROR CONTINUE", true))
          .satisfies(TransactionRetryAndRollbackTest::assertNotReplayable);

      assertThat(attempts.get()).isEqualTo(1);
      assertThat(count("Batch13223")).isEqualTo(2L);
    }

    // Regression: #13223
    /**
     * Nothing committed when the conflict hit - the CALL had no row to run a batch for, so the writes before it were not committed
     * either: the block is still retried, and the retry is what makes the request succeed.
     */
    @Test
    void aBlockThatCommittedNothingIsStillRetried() {
      final AtomicInteger attempts = new AtomicInteger();
      runAsTheServerWrapperDoes(attempts,
          "CREATE (:Pre13223) WITH 1 AS one UNWIND [] AS i CALL (i) { CREATE (:Batch13223 {i: i}) } IN TRANSACTIONS OF 1 ROW", true);

      assertThat(attempts.get()).isEqualTo(2);
      assertThat(count("Pre13223")).isEqualTo(1L);
      assertThat(count("Batch13223")).isZero();
    }

    // Regression: #13223
    /**
     * Batches ran and committed, but none of them wrote anything (a MATCH ... SET that matched no node): nothing of the block is
     * durable, so a replay is safe and the block is still retried.
     */
    @Test
    void batchesThatWroteNothingDoNotStopTheRetry() {
      final AtomicInteger attempts = new AtomicInteger();
      runAsTheServerWrapperDoes(attempts,
          "UNWIND range(1, 3) AS i CALL (i) { MATCH (n:Batch13223 {i: -1}) SET n.touched = i } IN TRANSACTIONS OF 1 ROW", true);

      assertThat(attempts.get()).isEqualTo(2);
      assertThat(count("Batch13223")).isZero();
    }

    // Regression: #13223
    /**
     * A real failure of the final commit instead of a thrown one: while the batches run, another transaction commits the key the
     * statement creates after the CALL under a UNIQUE index, so the commit of the request's transaction fails with a retryable
     * duplicated key, as a concurrent writer makes it fail over HTTP.
     */
    @Test
    void aRealConflictOnTheFinalCommitDoesNotReplayTheBatches() {
      database.command("sql", "CREATE PROPERTY Counter13223.k INTEGER");
      database.command("sql", "CREATE INDEX ON Counter13223 (k) UNIQUE");

      final AtomicReference<Throwable> concurrentFailure = new AtomicReference<>();
      final AtomicInteger created = new AtomicInteger();
      final AfterRecordCreateListener concurrentInsert = record -> {
        if (record instanceof Vertex vertex && vertex.getTypeName().equals("Batch13223") && created.incrementAndGet() == 1) {
          // Another client commits the key while the first batch runs, on a thread of its own
          final Thread other = new Thread(() -> {
            try {
              database.transaction(() -> database.newVertex("Counter13223").set("k", 1).save());
            } catch (final Throwable e) {
              concurrentFailure.set(e);
            }
          });
          other.start();
          try {
            other.join(30_000);
          } catch (final InterruptedException e) {
            Thread.currentThread().interrupt();
          }
        }
      };

      database.getEvents().registerListener(concurrentInsert);
      final AtomicInteger attempts = new AtomicInteger();
      try {
        assertThatThrownBy(() -> runAsTheServerWrapperDoes(attempts, "UNWIND range(1, 3) AS i "//
            + "CALL (i) { CREATE (:Batch13223 {i: i}) } IN TRANSACTIONS OF 1 ROW "//
            + "WITH count(*) AS n CREATE (:Counter13223 {k: 1})", false))
            .isInstanceOf(DuplicatedKeyException.class);
      } finally {
        database.getEvents().unregisterListener(concurrentInsert);
      }

      assertThat(concurrentFailure.get()).isNull();
      assertThat(created.get()).isEqualTo(3);
      assertThat(attempts.get()).isEqualTo(1);
      assertThat(count("Batch13223")).isEqualTo(3L);
      assertThat(count("Counter13223")).isEqualTo(1L);
    }

    // Regression: #13223
    /**
     * The asynchronous executor's {@code transaction(block, retries)} replays its block on a conflict too, through its own loop: it
     * applies the same rule.
     */
    @Test
    void asyncTransactionDoesNotReplayCommittedBatches() {
      final AtomicInteger attempts = new AtomicInteger();
      final AtomicReference<Throwable> failure = new AtomicReference<>();
      database.async().transaction(() -> {
        ((DatabaseInternal) database).getTransaction().setImplicit(true);
        drain("UNWIND range(1, 3) AS i CALL (i) { CREATE (:Batch13223 {i: i}) } IN TRANSACTIONS OF 1 ROW");
        if (attempts.incrementAndGet() == 1)
          throw new ConcurrentModificationException("late conflict after the batches committed (issue #13223)");
      }, ATTEMPTS, null, failure::set);
      database.async().waitCompletion();

      assertThat(attempts.get()).isEqualTo(1);
      TransactionRetryAndRollbackTest.assertNotReplayable(failure.get());
      assertThat(count("Batch13223")).isEqualTo(3L);
    }

    /**
     * What the HTTP handler's {@code executeInTransaction}, gRPC's {@code executeCommandWithRetries} and MCP's
     * {@code collectInTransaction} do around one request: an implicit transaction, replayed on a conflict.
     */
    private void runAsTheServerWrapperDoes(final AtomicInteger attempts, final String cypher, final boolean conflictOnFirstAttempt) {
      database.transaction(() -> {
        ((DatabaseInternal) database).getTransaction().setImplicit(true);
        drain(cypher);
        if (attempts.incrementAndGet() == 1 && conflictOnFirstAttempt)
          throw new ConcurrentModificationException("late conflict after the statement ran (issue #13223)");
      }, false, ATTEMPTS);
    }

    private void drain(final String cypher) {
      try (final ResultSet resultSet = database.command("opencypher", cypher)) {
        while (resultSet.hasNext())
          resultSet.next();
      }
    }

    private long count(final String type) {
      try (final ResultSet resultSet = database.query("opencypher", "MATCH (n:" + type + ") RETURN count(n) AS c")) {
        return resultSet.next().<Number>getProperty("c").longValue();
      }
    }
  }

  /**
   * Issue #12324: {@code CALL ... IN TRANSACTIONS} with a writing body failed with a ConcurrentModificationException when an outer
   * row produced before a batch committed held a record that batch wrote: the next batch's transaction updated the version from
   * before the commit. The outer rows of a later batch must see what the earlier batches committed.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class CallInTransactionsStaleRow extends TestHelper {

    @Override
    protected void beginTest() {
      database.transaction(() -> database.command("opencypher",
          "CREATE (a:N {id: 1})-[:R {id: 1}]->(b:N {id: 2})-[:R {id: 2}]->(c:N {id: 3})-[:R {id: 3}]->(d:N {id: 4})"));
    }

    // Regression: #12324
    @Test
    void pathRelationshipsWrittenAcrossBatches() {
      database.command("opencypher",
          "MATCH p0 = ()-[*1..2]-() CALL (p0) { UNWIND relationships(p0) AS rel SET rel.k3 = 'K' } IN TRANSACTIONS OF 3 ROWS");
      assertThat(values("MATCH ()-[r:R]->() RETURN r.k3 AS v")).containsOnly("K").hasSize(3);
    }

    // Regression: #12324
    @Test
    void pathRelationshipsWrittenAcrossBatchesAfterWith() {
      database.command("opencypher",
          "MATCH p0 = ()-[*1..2]-() WITH p0 CALL (p0) { UNWIND relationships(p0) AS rel SET rel.k3 = 'K' } IN TRANSACTIONS OF 3 ROWS");
      assertThat(values("MATCH ()-[r:R]->() RETURN r.k3 AS v")).containsOnly("K").hasSize(3);
    }

    // Regression: #12324
    @Test
    void aCounterIncrementedFromEveryBatchLosesNoUpdate() {
      // every node is in 4 rows, spread over batches of 3: each batch reads the count the batches before committed
      database.command("opencypher",
          "MATCH (a:N), (b:N) WITH a ORDER BY b.id, a.id CALL (a) { SET a.c = coalesce(a.c, 0) + 1 } IN TRANSACTIONS OF 3 ROWS");
      assertThat(values("MATCH (a:N) RETURN a.c AS v")).containsOnly(4L).hasSize(4);
    }

    // Regression: #12324
    @Test
    void aRecordInsideAListIsReadAgain() {
      database.command("opencypher",
          "MATCH (a:N), (b:N) WITH [a] AS l ORDER BY b.id CALL (l) { UNWIND l AS x SET x.c = coalesce(x.c, 0) + 1 } IN TRANSACTIONS OF 2 ROWS");
      assertThat(values("MATCH (a:N) RETURN a.c AS v")).containsOnly(4L).hasSize(4);
    }

    // Regression: #12324
    @Test
    void theRowsReturnedAfterABatchSeeItsWrites() {
      final List<Object> after = values(
          "MATCH (a:N), (b:N) WITH a ORDER BY b.id, a.id CALL (a) { SET a.c = coalesce(a.c, 0) + 1 } IN TRANSACTIONS OF 3 ROWS "
              + "RETURN a.c AS v");
      assertThat(after).hasSize(16);
      // the last row of each node is read after its fourth increment committed
      assertThat(after.subList(12, 16)).containsOnly(4L);
    }

    private List<Object> values(final String cypher) {
      final List<Object> values = new ArrayList<>();
      try (final ResultSet resultSet = database.command("opencypher", cypher)) {
        while (resultSet.hasNext()) {
          final Result row = resultSet.next();
          final Object v = row.getProperty("v");
          values.add(v instanceof Number n && !(v instanceof Double) ? (Object) n.longValue() : v);
        }
      }
      return values;
    }
  }

  // Regression: #13872
  /**
   * Issue #13872: CALL { ... } IN TRANSACTIONS inside a transaction its caller owns is refused when a row reaches the CALL (Neo4j),
   * not when the statement is planned: a statement whose MATCH or UNWIND yields no row starts no batch and is accepted, such as
   * {@code MATCH (n) CALL { WITH n DETACH DELETE n } IN TRANSACTIONS} in an explicit transaction on an empty graph. What a refused
   * statement wrote before the CALL is taken back with it, and only the outermost IN TRANSACTIONS of the statement asks.
   */
  @Nested
  class CallInTransactionsLazyRefusal extends TestHelper {
    @Override
    protected void beginTest() {
      database.transaction(() -> database.getSchema().createVertexType("X"));
      CypherProcedureRegistry.registerOrReplace(new RunInTransactionsProcedure());
    }

    @AfterEach
    void unregisterProcedure() {
      CypherProcedureRegistry.unregister(RunInTransactionsProcedure.NAME);
    }

    @Test
    void aMatchWithoutRowsIsAcceptedInAnExplicitTransaction() {
      inClientTransaction(() -> {
        assertThat(count("MATCH (x:X) CALL { WITH x DETACH DELETE x } IN TRANSACTIONS OF 100 ROWS RETURN 1 AS r")).isZero();
        database.command("opencypher", "MATCH (x:X) CALL { WITH x SET x.t = 1 } IN TRANSACTIONS OF 100 ROWS").close();
      });
    }

    @Test
    void anEmptyUnwindIsAcceptedInAnExplicitTransaction() {
      inClientTransaction(
          () -> database.command("opencypher", "UNWIND [] AS i CALL { WITH i CREATE (:X {i: i}) } IN TRANSACTIONS OF 100 ROWS").close());
      assertThat(countX()).isZero();
    }

    @Test
    void aRowThatReachesTheCallIsRefusedAndNothingIsWritten() {
      inClientTransaction(() -> assertThatThrownBy(
          () -> database.command("opencypher", "UNWIND [1, 2] AS i CALL { WITH i CREATE (:X {i: i}) } IN TRANSACTIONS OF 100 ROWS").close())
          .isInstanceOf(ImplicitTransactionRequiredException.class)
          .hasMessageContaining("implicit transaction"));

      assertThat(countX()).isZero();
    }

    @Test
    void aMatchThatFindsANodeIsRefusedAndTheNodeSurvives() {
      database.transaction(() -> database.command("opencypher", "CREATE (:X {i: 7})").close());

      inClientTransaction(() -> assertThatThrownBy(
          () -> database.command("opencypher", "MATCH (x:X) CALL { WITH x DETACH DELETE x } IN TRANSACTIONS OF 100 ROWS").close())
          .isInstanceOf(ImplicitTransactionRequiredException.class));

      assertThat(countX()).isEqualTo(1L);
    }

    @Test
    void onErrorContinueDoesNotSwallowTheRefusal() {
      // The refusal is not a failed batch: ON ERROR CONTINUE must not carry on past it
      inClientTransaction(() -> assertThatThrownBy(() -> database.command("opencypher",
          "UNWIND [1] AS i CALL { WITH i CREATE (:X {i: i}) } IN TRANSACTIONS OF 100 ROWS ON ERROR CONTINUE").close())
          .isInstanceOf(ImplicitTransactionRequiredException.class));

      assertThat(countX()).isZero();
    }

    @Test
    void aNestedInTransactionsThatReceivesNoRowIsAcceptedInAnExplicitTransaction() {
      inClientTransaction(() -> database.command("opencypher",
          "UNWIND [] AS i CALL { WITH i CALL { WITH i CREATE (:X) } IN TRANSACTIONS OF 1 ROWS } IN TRANSACTIONS OF 2 ROWS").close());
    }

    @Test
    void aWriteOfTheSameExplicitTransactionIsRolledBackAfterAnAcceptedStatement() {
      database.begin();
      ((DatabaseInternal) database).getTransaction().setClientManaged(true);
      try {
        database.command("opencypher", "UNWIND [] AS i CALL { WITH i CREATE (:X) } IN TRANSACTIONS OF 100 ROWS").close();
        database.command("opencypher", "CREATE (:X {i: 1})").close();
      } finally {
        database.rollback();
      }

      assertThat(countX()).isZero();
    }

    @Test
    void aWriteBeforeTheCallIsTakenBackWithTheRefusedStatementAndTheCallersOwnWritesStay() {
      // The refusal now comes after the clauses in front of the CALL ran: what they wrote goes with the failed statement, what the
      // caller wrote before it stays, so a client that carries on and commits keeps exactly its own writes
      database.begin();
      ((DatabaseInternal) database).getTransaction().setClientManaged(true);
      try {
        database.command("opencypher", "CREATE (:X {i: 100})").close();
        assertThatThrownBy(() -> database.command("opencypher",
            "CREATE (:X {i: 0}) WITH 1 AS one UNWIND [1, 2] AS i CALL { WITH i CREATE (:X {i: i}) } IN TRANSACTIONS OF 1 ROWS").close())
            .isInstanceOf(ImplicitTransactionRequiredException.class);
        assertThat(database.isTransactionActive()).as("the refusal leaves the caller's transaction open").isTrue();
        assertThat(countX()).isEqualTo(1L);
        database.commit();
      } finally {
        if (database.isTransactionActive())
          database.rollback();
      }

      assertThat(countX()).isEqualTo(1L);
      try (final ResultSet rs = database.query("opencypher", "MATCH (x:X) RETURN x.i AS i")) {
        assertThat(rs.next().<Number>getProperty("i").intValue()).isEqualTo(100);
      }
    }

    @Test
    void aWriteBeforeAnInTransactionsNestedInAPlainCallIsTakenBackWithTheRefusedStatement() {
      inClientTransaction(() -> {
        assertThatThrownBy(() -> database.command("opencypher",
            "UNWIND [1] AS i CALL { WITH i CREATE (:X {i: i}) } WITH i CALL { WITH i CREATE (:X {i: i + 10}) } IN TRANSACTIONS OF 1 ROWS").close())
            .isInstanceOf(ImplicitTransactionRequiredException.class);
        assertThat(countX()).isZero();
      });
    }

    @Test
    void aReadOnlyBodyIsRefusedWhenARowReachesTheCallAndAcceptedWithoutOne() {
      // Accepted before #13872 because the statement writes nothing; refused when a row reaches the CALL, as Neo4j does
      inClientTransaction(() -> {
        assertThatThrownBy(() -> count("UNWIND [1, 2] AS i CALL { WITH i RETURN i * 2 AS j } IN TRANSACTIONS OF 1 ROWS RETURN j"))
            .isInstanceOf(ImplicitTransactionRequiredException.class);
        assertThat(count("UNWIND [] AS i CALL { WITH i RETURN i * 2 AS j } IN TRANSACTIONS OF 1 ROWS RETURN j")).isZero();
      });
    }

    @Test
    void aNestedInTransactionsReachedByARowRunsInsideTheOuterBatch() {
      // No caller's transaction: the outer batches ask once, the nested IN TRANSACTIONS runs inside the batch's own transaction. The
      // property names are known up front, or registering them would take one more nested transaction than the default limit allows
      database.transaction(() -> database.newVertex("X").set("i", 0).set("k", 0).save().delete());
      database.command("opencypher",
          "UNWIND [1, 2] AS i CALL { WITH i UNWIND [1, 2] AS k CALL { WITH i, k CREATE (:X {i: i, k: k}) } IN TRANSACTIONS OF 1 ROWS }"
              + " IN TRANSACTIONS OF 1 ROWS").close();

      assertThat(countX()).isEqualTo(4L);
    }

    @Test
    void aSeparateStatementRunFromInsideABatchBodyIsStillAsked() {
      // The mark of a running batch belongs to its statement, not to the thread: a statement a procedure runs from inside a batch
      // body runs in the batch's transaction, which is not implicit, and is refused as it is anywhere else
      final List<String> outcomes = new ArrayList<>();
      try (final ResultSet rs = database.command("opencypher",
          "UNWIND [1] AS i CALL { WITH i CALL test.issue13872.runInTransactions() YIELD outcome RETURN outcome } IN TRANSACTIONS OF 1 ROWS"
              + " RETURN outcome")) {
        while (rs.hasNext())
          outcomes.add(rs.next().getProperty("outcome"));
      }

      assertThat(outcomes).containsExactly("refused");
      assertThat(countX()).isZero();
    }

    @Test
    void withoutATransactionTheStatementStillRunsInBatches() {
      database.command("opencypher", "UNWIND range(1, 25) AS i CALL { WITH i CREATE (:X {i: i}) } IN TRANSACTIONS OF 10 ROWS").close();

      assertThat(countX()).isEqualTo(25L);
    }

    private void inClientTransaction(final Runnable body) {
      database.begin();
      // What the Bolt BEGIN and the HTTP /begin do for the transaction the client owns
      ((DatabaseInternal) database).getTransaction().setClientManaged(true);
      try {
        body.run();
      } finally {
        database.rollback();
      }
    }

    private long count(final String query) {
      try (final ResultSet rs = database.command("opencypher", query)) {
        long n = 0;
        while (rs.hasNext()) {
          rs.next();
          n++;
        }
        return n;
      }
    }

    private long countX() {
      try (final ResultSet rs = database.query("opencypher", "MATCH (x:X) RETURN count(x) AS c")) {
        return rs.next().<Number>getProperty("c").longValue();
      }
    }

    /** Runs a separate CALL { ... } IN TRANSACTIONS statement on the database of its caller and answers whether it was refused. */
    private static final class RunInTransactionsProcedure implements CypherProcedure {
      private static final String NAME = "test.issue13872.runInTransactions";

      @Override
      public String getName() {
        return NAME;
      }

      @Override
      public int getMinArgs() {
        return 0;
      }

      @Override
      public int getMaxArgs() {
        return 0;
      }

      @Override
      public String getDescription() {
        return "Runs a statement with CALL { ... } IN TRANSACTIONS";
      }

      @Override
      public List<String> getYieldFields() {
        return List.of("outcome");
      }

      @Override
      public Stream<Result> execute(final Object[] args, final Result inputRow, final CommandContext context) {
        String outcome;
        try {
          context.getDatabase()
              .command("opencypher", "UNWIND [1, 2] AS j CALL { WITH j CREATE (:X {j: j}) } IN TRANSACTIONS OF 1 ROWS").close();
          outcome = "accepted";
        } catch (final ImplicitTransactionRequiredException e) {
          outcome = "refused";
        }
        final ResultInternal row = new ResultInternal();
        row.setProperty("outcome", outcome);
        return Stream.of(row);
      }
    }
  }

  // Regression: #14090
  /**
   * Issue #14090: {@code CALL { } IN TRANSACTIONS ... ON ERROR CONTINUE/BREAK} rolls a failed batch back, and the write counters
   * of the statement no longer count what that batch wrote before it failed, as Neo4j does: they count only the batches that
   * committed.
   *
   * @author lvca (l.garulli@arcadedata.com)
   */
  @Nested
  class CallInTransactionsFailedBatchCounters extends TestHelper {
    /**
     * Rows 1..6 create a node each, row 3 divides by zero. The expected node count is both the counter and what the graph holds:
     * the batch holding row 3 is rolled back with the nodes its earlier rows created.
     */
    @ParameterizedTest
    @CsvSource({
        "1, CONTINUE, 5",
        "1, BREAK, 2",
        "2, CONTINUE, 4",
        "2, BREAK, 2",
        "3, CONTINUE, 3",
        "3, BREAK, 0",
        "100, CONTINUE, 0",
        "100, BREAK, 0" })
    void countersCountOnlyTheCommittedBatches(final int batchSize, final String mode, final int expectedNodes) {
      final QueryStatistics stats;
      try (final ResultSet rs = database.command("opencypher", "UNWIND range(1, 6) AS i CALL { WITH i CREATE (:D {id: 100 / (i - 3)}) } "
          + "IN TRANSACTIONS OF " + batchSize + " ROWS ON ERROR " + mode + " RETURN count(*) AS c")) {
        assertThat(rs.next().<Number>getProperty("c").longValue()).isEqualTo(6L);
        stats = rs.getStatistics().orElseThrow();
      }

      assertThat(countNodes()).isEqualTo(expectedNodes);
      assertThat(stats.getNodesCreated()).isEqualTo(expectedNodes);
      assertThat(stats.getPropertiesSet()).isEqualTo(expectedNodes);
      assertThat(stats.getLabelsAdded()).isEqualTo(expectedNodes);
    }

    private long countNodes() {
      try (final ResultSet rs = database.query("opencypher", "MATCH (n:D) RETURN count(n) AS c")) {
        return rs.next().<Number>getProperty("c").longValue();
      }
    }
  }

  /** CALL ... IN TRANSACTIONS keeps processing after a batch that answers no row. */
  @Nested
  class EmptyBatches extends TestHelper {
    // Regression: #10886
    @Test
    void callInTransactionsKeepsProcessingAfterAnEmptyBatch() {
      final List<Result> rows = commandNoTx(
          "UNWIND range(1, 20) AS i CALL (i) { WITH i WHERE i > 10 CREATE (:TxProbe {i: i}) RETURN i AS output } "
              + "IN TRANSACTIONS OF 10 ROWS RETURN count(output) AS outputRows");
      assertThat(rows).hasSize(1);
      assertThat(((Number) rows.getFirst().getProperty("outputRows")).longValue()).isEqualTo(10L);
      assertThat(countNodes("TxProbe")).isEqualTo(10L);
    }

    // Regression: #10886
    @Test
    void callInTransactionsKeepsProcessingAfterSeveralEmptyBatches() {
      final List<Result> rows = commandNoTx(
          "UNWIND range(1, 50) AS i CALL (i) { WITH i WHERE i % 20 = 0 CREATE (:TxProbe {i: i}) RETURN i AS output } "
              + "IN TRANSACTIONS OF 3 ROWS RETURN i, output");
      assertThat(rows).hasSize(2);
      assertThat(countNodes("TxProbe")).isEqualTo(2L);
    }

    private List<Result> command(final String query) {
      final List<Result> rows = new ArrayList<>();
      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher", query)) {
          while (rs.hasNext())
            rows.add(rs.next());
        }
      });
      return rows;
    }

    private List<Result> commandNoTx(final String query) {
      final List<Result> rows = new ArrayList<>();
      try (final ResultSet rs = database.command("opencypher", query)) {
        while (rs.hasNext())
          rows.add(rs.next());
      }
      return rows;
    }

    private long countNodes(final String label) {
      final List<Result> rows = command("MATCH (n:" + label + ") RETURN count(n) AS nodes");
      return ((Number) rows.getFirst().getProperty("nodes")).longValue();
    }
  }

  /**
   * Issue #16084: a batch that changed what the outer WHERE tested made a later batch fail as if another transaction had. A write
   * whose target was not read yet, a node reached over a relationship, counted as changed since the row read it and had the outer
   * predicates evaluated again on it, although it was what the statement itself had committed.
   */
  @Nested
  class CallInTransactionsOwnCommit extends TestHelper {
    private static final String BATCHES = " IN TRANSACTIONS OF 1 ROW";

    @Override
    protected void beginTest() {
      database.command("sqlscript", "CREATE VERTEX TYPE A; CREATE EDGE TYPE R");
      reset();
    }

    // Regression: #16084
    @ParameterizedTest
    @ValueSource(strings = {
        // The reported statement
        "MATCH (a:A) WHERE a.v < 4 WITH a ORDER BY a.id CALL (a) { MATCH (a)-[:R]->(b) SET b.v = b.v + 100 RETURN count(*) AS c }# RETURN a.id AS id, a.v AS v, c",
        "MATCH (a:A) WHERE a.v < 4 WITH a ORDER BY a.id CALL (a) { MATCH (a)-[:R]->(b) SET b += {v: b.v + 100} RETURN count(*) AS c }# RETURN a.id AS id, a.v AS v, c",
        "MATCH (a:A) WHERE a.v IS NOT NULL WITH a ORDER BY a.id CALL (a) { MATCH (a)-[:R]->(b) REMOVE b.v RETURN count(*) AS c }# RETURN a.id AS id, a.v AS v, c",
        "MATCH (a:A) WHERE a.v < 4 WITH a ORDER BY a.id CALL (a) { MATCH (a)-[:R]->(b) SET b.v = 100 SET b:Seen RETURN count(*) AS c }# RETURN a.id AS id, a.v AS v, c",
        "MATCH (a:A) WHERE NOT a:Seen WITH a ORDER BY a.id CALL (a) { MATCH (a)-[:R]->(b) SET b:Seen RETURN count(*) AS c }# RETURN a.id AS id, a.v AS v, c",
        "MATCH (a:A) WHERE a.v < 4 WITH a ORDER BY a.id CALL (a) { MATCH (a)-[:R]->(b) FOREACH (x IN [b] | SET x.v = 100) RETURN count(*) AS c }# RETURN a.id AS id, a.v AS v, c",
        "MATCH (a:A) WHERE a.v < 4 WITH a ORDER BY a.id CALL (a) { MATCH (a)-[:R]->(b) CALL (a, b) { SET b.v = 100 } RETURN count(*) AS c }# RETURN a.id AS id, a.v AS v, c",
        "MATCH (a:A) WHERE a.v < 4 WITH a ORDER BY a.id CALL (a) { MERGE (a)-[:R]->(b) ON MATCH SET b.v = 100 RETURN count(*) AS c }# RETURN a.id AS id, a.v AS v, c",
        // The inline map of the outer pattern, and an outer variable a WITH renamed
        "MATCH (a:A {open: true}) WITH a AS x ORDER BY x.id CALL (x) { MATCH (x)-[:R]->(b) SET b.open = false RETURN count(*) AS c }# RETURN x.id AS id, x.v AS v, c",
        // What the statement wrote before the CALL is committed before the first batch
        "MATCH (a:A) WHERE a.v < 4 SET a.v = 50 WITH a ORDER BY a.id CALL (a) { MATCH (a)-[:R]->(b) SET b.z = 1 RETURN count(*) AS c }# RETURN a.id AS id, a.v AS v, c",
        "MATCH (a:A) WHERE a.v < 4 SET a.v = 50 WITH a WHERE a.id = 3 CALL (a) { MATCH (a)-[:R]->(b) SET b.z = 1 RETURN count(*) AS c }# RETURN a.id AS id, a.v AS v, c",
        "MATCH (a:A) WHERE a.v < 4 SET a.v = 50 WITH a WHERE a.id = 3 CALL (a) { MATCH (a)-[:R]->(b) REMOVE b.open RETURN count(*) AS c }# RETURN a.id AS id, a.v AS v, c",
        // Writes behind the CALL
        "MATCH (a:A) WHERE a.v < 4 WITH a ORDER BY a.id CALL (a) { MATCH (a)-[:R]->(b) SET b.v = 100 RETURN count(*) AS c }# WITH a, c ORDER BY a.id SET a.z = 1 RETURN a.id AS id, a.v AS v, c",
        "MATCH (a:A) WHERE a.v < 4 WITH a ORDER BY a.id CALL (a) { MATCH (a)-[:R]->(b) SET b.v = 100 RETURN count(*) AS c }# WITH a, c ORDER BY a.id DESC REMOVE a.open RETURN a.id AS id, a.v AS v, c",
        "MATCH (a:A) WHERE a.v < 4 WITH a ORDER BY a.id CALL (a) { MATCH (a)-[:R]->(b) SET b.v = 100 RETURN count(*) AS c }# MATCH (a)-[:R]->(d) SET d.z = 1 RETURN a.id AS id, a.v AS v, c" })
    void aBatchIsNotRefusedForWhatAnEarlierBatchCommitted(final String statement) {
      final String expected = run(statement.replace("#", ""));
      reset();
      assertThat(run(statement.replace("#", BATCHES))).isEqualTo(expected);
    }

    // Regression: #16084
    /** With a view, the body reads the properties from it, and the nodes are loaded only when they are written. */
    @Test
    void aBatchThatReadsAGraphViewIsNotRefusedForWhatAnEarlierBatchCommitted() {
      final String statement = "MATCH (a:A) WHERE a.v < 4 WITH a ORDER BY a.id "
          + "CALL (a) { MATCH (a)-[:R]->(b) WHERE b.v > 2 SET b.v = b.v + 100 RETURN count(*) AS c }# RETURN a.id AS id, a.v AS v, c";
      final String expected = run(statement.replace("#", ""));
      reset();
      database.command("sql", "CREATE GRAPH ANALYTICAL VIEW gv PROPERTIES (v) UPDATE MODE SYNCHRONOUS").close();
      assertThat(GraphAnalyticalViewRegistry.get(database, "gv").awaitReady(60, TimeUnit.SECONDS)).isTrue();
      assertThat(run(statement.replace("#", BATCHES))).isEqualTo(expected);
    }

    // Regression: #16084
    @Test
    void aFailedBatchIsNotReportedForWhatAnEarlierBatchCommitted() {
      final String statement = "MATCH (a:A) WHERE a.v < 4 WITH a ORDER BY a.id CALL (a) { MATCH (a)-[:R]->(b) SET b.v = b.v + 100 RETURN count(*) AS c }"
          + BATCHES + " ON ERROR CONTINUE REPORT STATUS AS s RETURN a.id AS id, a.v AS v, s.errorMessage AS c";

      assertThat(run(statement)).startsWith("1/1/null 2/2/null 3/203/null ");
    }

    /**
     * The guard stays for what another transaction commits: the node an earlier batch wrote is claimed by another transaction between
     * the start of the later batch and its write.
     */
    @ParameterizedTest
    @ValueSource(strings = { "SET b.z = 1, b.claimed = CASE a.id WHEN 3 THEN 'me' END", "REMOVE b.open SET b.claimed = CASE a.id WHEN 3 THEN 'me' END" })
    void aBatchIsRefusedForWhatAnotherTransactionCommitted(final String write) throws Exception {
      Claim.database = database;
      database.getSchema().registerFunctionLibrary(new JavaClassFunctionLibraryDefinition("claim", Claim.class));
      try {
        assertThatThrownBy(() -> run("MATCH (a:A) WHERE a.claimed IS NULL WITH a ORDER BY a.id "
            + "CALL (a) { MATCH (a)-[:R]->(b) WHERE `claim.byanother`(a.id) " + write + " RETURN count(*) AS c }" + BATCHES
            + " RETURN a.id AS id, a.v AS v, c")).hasStackTraceContaining("no longer satisfies the predicates");
        assertThat(database.lookupByRID(Claim.claimed.get(), true).asVertex().getString("claimed")).isEqualTo("another");
      } finally {
        database.getSchema().unregisterFunctionLibrary("claim");
        Claim.database = null;
      }
    }

    /** The same with the claim committed between two batches: the batch that is refused starts after it, and reads it in every variable. */
    @ParameterizedTest
    @ValueSource(strings = { "SET b.z = a.id, b.claimed = CASE a.id WHEN 3 THEN 'me' END",
        "REMOVE b.open SET b.claimed = CASE a.id WHEN 3 THEN 'me' END",
        "SET b.z = 1 WITH a WHERE a.id = 3 SET a.claimed = 'me'" })
    void aBatchIsRefusedForWhatAnotherTransactionCommittedBeforeIt(final String write) throws Exception {
      Claim.database = database;
      Claim.claimingRow = 2;
      database.getSchema().registerFunctionLibrary(new JavaClassFunctionLibraryDefinition("claim", Claim.class));
      try {
        assertThatThrownBy(() -> run("MATCH (a:A) WHERE a.claimed IS NULL WITH a ORDER BY a.id "
            + "CALL (a) { WITH a WHERE `claim.byanother`(a.id) MATCH (a)-[:R]->(b) " + write + " RETURN count(*) AS c }" + BATCHES
            + " RETURN a.id AS id, a.v AS v, c")).hasStackTraceContaining("no longer satisfies the predicates");
        assertThat(database.lookupByRID(Claim.claimed.get(), true).asVertex().getString("claimed")).isEqualTo("another");
      } finally {
        database.getSchema().unregisterFunctionLibrary("claim");
        Claim.claimingRow = 3;
        Claim.database = null;
      }
    }

    private void reset() {
      database.command("opencypher", "MATCH (n) DETACH DELETE n").close();
      database.command("opencypher",
          "CREATE (:A {id: 1, v: 1, open: true})-[:R]->(c:A {id: 3, v: 3, open: true}), (:A {id: 2, v: 2, open: true}), (c)-[:R]->(c)").close();
    }

    /** The rows of the statement, then the nodes it left. */
    private String run(final String statement) {
      final StringBuilder answer = new StringBuilder();
      try (final ResultSet rs = database.command("opencypher", statement)) {
        while (rs.hasNext()) {
          final Result row = rs.next();
          answer.append(row.<Object>getProperty("id")).append('/').append(row.<Object>getProperty("v")).append('/')
              .append(row.<Object>getProperty("c")).append(' ');
        }
      }
      try (final ResultSet rs = database.query("opencypher",
          "MATCH (n) RETURN n.id AS id, labels(n) AS labels, n.v AS v, n.z AS z, n.open AS open ORDER BY id")) {
        while (rs.hasNext())
          answer.append('\n').append(new TreeMap<>(rs.next().toMap()));
      }
      return answer.toString();
    }

    /** The function a body calls to have another transaction claim the node 3, when the body runs for the node {@code claimingRow}. */
    public static final class Claim {
      private static final AtomicReference<RID> claimed = new AtomicReference<>();
      private static       Database             database;
      private static       int                  claimingRow = 3;

      public static boolean byanother(final Object id) throws InterruptedException {
        if (((Number) id).intValue() == claimingRow) {
          final Thread another = new Thread(() -> database.transaction(() -> {
            try (final ResultSet rs = database.command("opencypher", "MATCH (a:A {id: 3}) SET a.claimed = 'another' RETURN a")) {
              claimed.set(rs.next().<Vertex>getProperty("a").getIdentity());
            }
          }));
          another.start();
          another.join();
        }
        return true;
      }
    }
  }
}
