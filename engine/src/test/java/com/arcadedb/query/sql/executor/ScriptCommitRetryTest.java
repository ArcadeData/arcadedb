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
package com.arcadedb.query.sql.executor;

import com.arcadedb.database.Document;
import com.arcadedb.database.TransactionRetryAndRollbackTest;
import com.arcadedb.event.BeforeRecordUpdateListener;
import com.arcadedb.GlobalConfiguration;
import com.arcadedb.schema.Type;
import com.arcadedb.TestHelper;
import com.arcadedb.database.Identifiable;
import com.arcadedb.exception.ConcurrentModificationException;
import com.arcadedb.exception.DuplicatedKeyException;
import com.arcadedb.exception.ErrorCategory;
import com.arcadedb.exception.NeedRetryException;
import com.arcadedb.exception.TimeoutException;
import com.arcadedb.exception.TransactionException;
import com.arcadedb.function.sql.SQLFunctionAbstract;
import com.arcadedb.query.sql.SQLQueryEngine;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Regression tests for {@code COMMIT RETRY n ELSE ...} in SQL scripts: the command deadline stops the retry loop, and a
 * duplicated key runs the ELSE block once instead of being retried.
 *
 * Each nested class holds the regression tests of one GitHub issue, with the description of the bug on the class and the issue number above each test.
 */
class ScriptCommitRetryTest {
  /**
   * Regression tests for item 3 of issue #6322: {@code COMMIT RETRY n} retried a deadline that had already passed.
   * <p>
   * Retrying a {@code TimeoutException} is right for the one it was written for - {@code TransactionManager}'s
   * file-lock timeout during commit, which is transient contention that clears after a backoff. It is not right
   * for the command's own deadline: {@code arcadedb.command.timeout} and an enclosing {@code TIMEOUT} clause pin
   * one instant for the whole statement (issue #6266), and every attempt this step starts inherits it, so once it
   * has passed the remaining attempts abort on their first check. A {@code COMMIT RETRY 10} block spent all ten
   * attempts plus nine backoff sleeps re-reaching a bound that expired before the first retry, and then reported
   * the last attempt's failure rather than the deadline that actually stopped it.
   * <p>
   * The assertions are attempt counts rather than elapsed time: the counter says how many times the loop went
   * round, which is the thing that changed, and no JVM stall can push it up.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class CommandDeadline extends TestHelper {
    /** Attempts of the retry body that actually reached the failing function. */
    private static final AtomicInteger ATTEMPTS = new AtomicInteger();

    /** Wall-clock milliseconds each attempt spends before failing, so a deadline can be made to pass. */
    private static volatile long burnMillis = 0;

    /** Whether the failure is a lock-style timeout rather than a concurrent-modification conflict. */
    private static volatile boolean failWithTimeout = false;

    /** Consumes what the burn loop produces, so the JIT cannot delete a computation nobody reads. */
    private static volatile long sink;

    @Override
    protected void beginTest() {
      ATTEMPTS.set(0);
      burnMillis = 0;
      failWithTimeout = false;
      database.getSchema().createDocumentType("Attempt");
      ((SQLQueryEngine) database.getQueryEngine("sql")).getFunctionFactory().register(new SQLFunctionAbstract("boom6322") {
        @Override
        public Object execute(final Object self, final Identifiable currentRecord, final Object currentResult,
            final Object[] params, final CommandContext context) {
          ATTEMPTS.incrementAndGet();
          // Wall clock rather than a fixed number of iterations: the point is to outlast a deadline expressed in
          // milliseconds, and a busy runner must make that more certain, not less.
          final long until = System.currentTimeMillis() + burnMillis;
          long burnt = 0;
          while (System.currentTimeMillis() < until)
            burnt = burnt * 31 + 7;
          sink += burnt;
          if (failWithTimeout)
            throw new TimeoutException("simulated file-lock timeout during commit");
          throw new ConcurrentModificationException("simulated write conflict");
        }

        @Override
        public String getSyntax() {
          return "boom6322()";
        }
      });
    }

    @AfterEach
    void restoreConfiguration() {
      database.getConfiguration().setValue(GlobalConfiguration.COMMAND_TIMEOUT,
          GlobalConfiguration.COMMAND_TIMEOUT.getDefValue());
      database.getConfiguration().setValue(GlobalConfiguration.TX_RETRY_DELAY,
          GlobalConfiguration.TX_RETRY_DELAY.getDefValue());
    }

    // Regression: #6322
    /**
     * The command deadline has passed by the end of the first attempt, so the nine that were left are not started.
     * The reported failure names the bound, rather than being the conflict the last attempt happened to hit.
     */
    @Test
    void anExpiredCommandDeadlineStopsTheRetryLoop() {
      database.getConfiguration().setValue(GlobalConfiguration.COMMAND_TIMEOUT, 300L);
      burnMillis = 900;

      assertThatThrownBy(() -> database.command("sqlscript", script(10)))
          .isInstanceOf(TimeoutException.class)
          .hasMessageContaining(GlobalConfiguration.COMMAND_TIMEOUT.getKey());

      assertThat(ATTEMPTS.get()).isEqualTo(1);
    }

    // Regression: #6322
    /**
     * With no deadline in force the block still spends every attempt it was given - the retry the user asked for
     * is a retry, and the change above only removes the ones that cannot possibly differ.
     */
    @Test
    void withoutADeadlineEveryRetryIsStillSpent() {
      database.getConfiguration().setValue(GlobalConfiguration.COMMAND_TIMEOUT, 0L);
      database.getConfiguration().setValue(GlobalConfiguration.TX_RETRY_DELAY, 0);

      assertThatThrownBy(() -> database.command("sqlscript", script(4)))
          .isInstanceOf(ConcurrentModificationException.class);

      assertThat(ATTEMPTS.get()).isEqualTo(4);
    }

    // Regression: #6322
    /**
     * A {@code TimeoutException} that is not the command's own - the file-lock timeout the catch was written for -
     * keeps consuming the retry budget, because waiting is exactly what clears it.
     */
    @Test
    void aLockTimeoutIsStillRetried() {
      database.getConfiguration().setValue(GlobalConfiguration.COMMAND_TIMEOUT, 0L);
      database.getConfiguration().setValue(GlobalConfiguration.TX_RETRY_DELAY, 0);
      failWithTimeout = true;

      assertThatThrownBy(() -> database.command("sqlscript", script(4)))
          .isInstanceOf(TimeoutException.class)
          .hasMessageContaining("file-lock");

      assertThat(ATTEMPTS.get()).isEqualTo(4);
    }

    // Regression: #6322
    /**
     * A deadline generous enough to outlast the whole loop changes nothing: the guard is "has it passed", not
     * "is one configured".
     */
    @Test
    void aDeadlineThatHasNotPassedDoesNotStopTheLoop() {
      database.getConfiguration().setValue(GlobalConfiguration.COMMAND_TIMEOUT, 3_600_000L);
      database.getConfiguration().setValue(GlobalConfiguration.TX_RETRY_DELAY, 0);

      assertThatThrownBy(() -> database.command("sqlscript", script(4)))
          .isInstanceOf(ConcurrentModificationException.class);

      assertThat(ATTEMPTS.get()).isEqualTo(4);
    }

    // Regression: #6322
    /**
     * {@code ELSE CONTINUE} asks for the empty result set instead of the failure when the attempts run out. An
     * expired command deadline is not "the attempts ran out": it leaves the block by a different door, without
     * running the {@code ELSE} body and without consulting {@code ELSE FAIL}, and raises.
     * <p>
     * That is the behaviour the issue asked for - it names "with no {@code ELSE FAIL}, returns an empty result
     * set instead of the error" as part of the defect - and the reason is that the alternative is unreadable at
     * the caller: an empty result set cannot be told apart from a block that legitimately produced no rows, so a
     * command cut off by its deadline would look like one that simply had nothing to say.
     */
    @Test
    void anExpiredDeadlineRaisesEvenWhenElseAsksToContinue() {
      database.getConfiguration().setValue(GlobalConfiguration.COMMAND_TIMEOUT, 300L);
      burnMillis = 900;

      assertThatThrownBy(() -> database.command("sqlscript", scriptElseContinue(10)))
          .isInstanceOf(TimeoutException.class)
          .hasMessageContaining(GlobalConfiguration.COMMAND_TIMEOUT.getKey());

      assertThat(ATTEMPTS.get()).isEqualTo(1);
    }

    // Regression: #6322
    /** The same block with no deadline in force: every attempt is spent and {@code ELSE CONTINUE} is honoured. */
    @Test
    void elseContinueStillAnswersAnEmptyResultSetWithoutADeadline() {
      database.getConfiguration().setValue(GlobalConfiguration.COMMAND_TIMEOUT, 0L);
      database.getConfiguration().setValue(GlobalConfiguration.TX_RETRY_DELAY, 0);

      int rows = 0;
      try (final ResultSet rs = database.command("sqlscript", scriptElseContinue(3))) {
        while (rs.hasNext()) {
          rs.next();
          rows++;
        }
      }

      assertThat(rows).isEqualTo(0);
      assertThat(ATTEMPTS.get()).isEqualTo(3);
    }

    // Regression: #6322
    /**
     * Issue #13251: an attempt that committed part of its work (a {@code BATCH} boundary) before the deadline passed reports the
     * deadline without the conflict as its cause, because the error classification finds a {@code NeedRetryException} anywhere
     * along the chain and tells the client to retry, which would apply the committed batches again.
     */
    @Test
    void anExpiredDeadlineAfterAPartialCommitIsNotReportedAsRetryable() {
      database.transaction(() -> {
        for (int i = 0; i < 25; i++)
          database.newDocument("Attempt").set("n", 0).save();
      });
      database.getConfiguration().setValue(GlobalConfiguration.COMMAND_TIMEOUT, 300L);
      burnMillis = 900;

      assertThatThrownBy(() -> database.command("sqlscript", """
          BEGIN;
          UPDATE Attempt SET n = n + 1 BATCH 10;
          SELECT boom6322();
          COMMIT RETRY 10;
          """))
          .isInstanceOf(TimeoutException.class)
          .hasMessageContaining(GlobalConfiguration.COMMAND_TIMEOUT.getKey())
          .satisfies(e -> {
            assertThat(ErrorCategory.of(e)).isEqualTo(ErrorCategory.TIMEOUT);
            assertThat(e.getCause()).isInstanceOf(TransactionException.class).isNotInstanceOf(NeedRetryException.class);
            assertThat(e.getCause().getSuppressed()).hasAtLeastOneElementOfType(ConcurrentModificationException.class);
          });

      assertThat(ATTEMPTS.get()).isEqualTo(1);
    }

    private static String script(final int retries) {
      return """
          BEGIN;
          INSERT INTO Attempt SET n = 1;
          SELECT boom6322();
          COMMIT RETRY %d;
          """.formatted(retries);
    }

    private static String scriptElseContinue(final int retries) {
      return """
          BEGIN;
          INSERT INTO Attempt SET n = 1;
          SELECT boom6322();
          COMMIT RETRY %d ELSE CONTINUE;
          """.formatted(retries);
    }
  }

  /**
   * Regression test for https://github.com/ArcadeData/arcadedb/issues/14549
   * <p>
   * {@code COMMIT RETRY n ELSE { ... } AND CONTINUE} runs the ELSE body on a duplicated key for every n. A duplicated key gets one
   * retry only, and with n >= 2 the block threw the duplicated key on the second attempt instead of running the ELSE body.
   * <p>
   * The block fails in its COMMIT, which ends the block's own transaction. The caller's transaction (a script runs inside one on
   * every server path) is what the ELSE body and the rest of the script run in, so it must survive the failed attempt with the work
   * done before the block.
   */
  @Nested
  class ElseOnDuplicatedKey extends TestHelper {
    private static final AtomicInteger ATTEMPTS = new AtomicInteger();

    /** Counts how many times the block body ran: a duplicated key is retried once, never more. */
    public static class SQLFunctionCountAttempt extends SQLFunctionAbstract {
      public static final String NAME = "issue14549CountAttempt";

      public SQLFunctionCountAttempt() {
        super(NAME);
      }

      @Override
      public Object execute(final Object self, final Identifiable currentRecord, final Object currentResult, final Object[] params,
          final CommandContext context) {
        return ATTEMPTS.incrementAndGet();
      }

      @Override
      public String getSyntax() {
        return NAME + "()";
      }

      @Override
      public Object getResult() {
        return null;
      }
    }

    @Override
    protected void beginTest() {
      ATTEMPTS.set(0);
      ((SQLQueryEngine) database.getQueryEngine("sql")).getFunctionFactory().register(new SQLFunctionCountAttempt());

      database.command("sql", "CREATE DOCUMENT TYPE T");
      database.command("sql", "CREATE PROPERTY T.k INTEGER");
      database.command("sql", "CREATE INDEX ON T (k) UNIQUE");
      database.command("sql", "CREATE DOCUMENT TYPE DLQ");
      database.transaction(() -> database.command("sql", "INSERT INTO T SET k = 1"));
    }

    // Regression: #14549
    @ParameterizedTest
    @ValueSource(ints = { 1, 2, 3 })
    void elseAndContinueRunsOnADuplicatedKey(final int retries) {
      script("BEGIN; INSERT INTO T SET k = 1; COMMIT RETRY " + retries + " ELSE { INSERT INTO DLQ SET n = " + retries
          + "; } AND CONTINUE; INSERT INTO T SET k = 100;");

      assertThat(database.countType("DLQ", false)).isEqualTo(1);
      assertThat(database.query("sql", "SELECT FROM T WHERE k = 100").stream().count()).isEqualTo(1);
    }

    // Regression: #14549
    @ParameterizedTest
    @ValueSource(ints = { 1, 2, 3 })
    void elseFailRunsTheElseBodyAndFails(final int retries) {
      // The caller handles the failure and goes on, so its transaction commits what the ELSE body wrote: the row is the proof that
      // the body ran, which the exception alone is not (it is the same one with or without the body)
      database.transaction(() -> assertThatThrownBy(() -> database.command("sqlscript",
          "BEGIN; INSERT INTO T SET k = 1; COMMIT RETRY " + retries + " ELSE { INSERT INTO DLQ SET n = " + retries + "; } AND FAIL;")
          .close()).isInstanceOf(DuplicatedKeyException.class));

      assertThat(database.countType("DLQ", false)).isEqualTo(1);
      assertThat(database.countType("T", false)).isEqualTo(1);
    }

    // Regression: #14549
    /** A duplicated key is retried once and no more, whatever n says: the block runs twice at most, and the ELSE body follows. */
    @ParameterizedTest
    @ValueSource(ints = { 1, 2, 3, 5 })
    void aDuplicatedKeyIsRetriedOnceOnly(final int retries) {
      script("BEGIN; SELECT issue14549CountAttempt(); INSERT INTO T SET k = 1; COMMIT RETRY " + retries
          + " ELSE { INSERT INTO DLQ SET n = " + retries + "; } AND CONTINUE;");

      assertThat(ATTEMPTS.get()).isEqualTo(Math.min(retries, 2));
      assertThat(database.countType("DLQ", false)).isEqualTo(1);
    }

    // Regression: #14549
    /**
     * The block's transaction ended in the failed COMMIT, so nothing of it is left to take back: the rollback after the attempt used to
     * reach the caller's transaction instead, and the work the caller did before the block was discarded with it.
     */
    @ParameterizedTest
    @ValueSource(ints = { 1, 2, 3 })
    void theWorkOfTheCallerSurvivesAFailedCommit(final int retries) {
      database.transaction(() -> {
        database.command("sql", "INSERT INTO T SET k = 50").close();

        database.command("sqlscript",
            "BEGIN; INSERT INTO T SET k = 1; COMMIT RETRY " + retries + " ELSE { INSERT INTO DLQ SET n = " + retries
                + "; } AND CONTINUE;").close();

        assertThat(database.isTransactionActive()).isTrue();
        assertThat(database.getNestedTransactions()).isEqualTo(1);
      });

      assertThat(database.query("sql", "SELECT FROM T WHERE k = 50").stream().count()).isEqualTo(1);
      assertThat(database.countType("DLQ", false)).isEqualTo(1);
    }

    // Regression: #14549
    @Test
    void withoutElseTheDuplicatedKeyIsStillThrown() {
      assertThatThrownBy(() -> script("BEGIN; INSERT INTO T SET k = 1; COMMIT RETRY 3;")).isInstanceOf(DuplicatedKeyException.class);
      assertThat(database.countType("T", false)).isEqualTo(1);
    }

    // Regression: #14549
    @Test
    void aBlockWithoutDuplicatedKeyStillCommits() {
      script("BEGIN; INSERT INTO T SET k = 2; COMMIT RETRY 3 ELSE { INSERT INTO DLQ SET n = 0; } AND CONTINUE;");

      assertThat(database.countType("DLQ", false)).isZero();
      assertThat(database.countType("T", false)).isEqualTo(2);
    }

    /** As the server runs a script: inside the request's transaction. */
    private void script(final String script) {
      database.transaction(() -> database.command("sqlscript", script).close());
    }
  }

  /**
   * A {@code BEGIN ... COMMIT} block nested in a script committed its writes, but the retry loops around the script did not count
   * that commit as published work, because the commit popped the context whose count moved. A conflict after the block ran the whole
   * script again and committed the block a second time: the retry of {@code Database.transaction()} (the HTTP and gRPC auto-commit),
   * and a {@code COMMIT RETRY} block holding the inner block, which also ran its {@code ELSE} over the durable half.
   */
  @Nested
  class InnerCommitNotReplayed extends TestHelper {
    private final AtomicInteger              attempts = new AtomicInteger();
    // Fails every update of a Conflicted document: the conflict that comes after the block committed
    private final BeforeRecordUpdateListener conflict = record -> {
      if (record instanceof Document document && "Conflicted".equals(document.getTypeName())) {
        attempts.incrementAndGet();
        throw new ConcurrentModificationException("simulated conflict after the block committed");
      }
      return true;
    };

    @BeforeEach
    void createSchema() {
      database.getSchema().createDocumentType("L").createProperty("a", Type.INTEGER);
      database.getSchema().createDocumentType("Conflicted").createProperty("seq", Type.INTEGER);
      database.transaction(() -> database.newDocument("Conflicted").set("seq", 0).save());
      database.getEvents().registerListener(conflict);
    }

    @AfterEach
    void unregisterListener() {
      database.getEvents().unregisterListener(conflict);
    }

    // Regression: #14780
    @Test
    void theTransactionRetryDoesNotReplayAScriptWhoseBlockCommitted() {
      assertThatThrownBy(() -> database.transaction(() -> database.command("sqlscript",
          "BEGIN; INSERT INTO L SET a = 1; COMMIT; UPDATE Conflicted SET seq = seq + 1;"), true, 3))
          .satisfies(TransactionRetryAndRollbackTest::assertNotReplayable);

      assertThat(attempts.get()).as("the script must run once: its block is durable").isEqualTo(1);
      assertThat(values()).containsExactly(1);
    }

    // Regression: #14780
    @Test
    void aCommitRetryBlockWhoseInnerBlockCommittedIsNotRetried() {
      assertThatThrownBy(() -> database.command("sqlscript", """
          BEGIN;
          BEGIN; INSERT INTO L SET a = 1; COMMIT;
          UPDATE Conflicted SET seq = seq + 1;
          COMMIT RETRY 3 ELSE { INSERT INTO L SET a = 99; } AND CONTINUE;
          """)).satisfies(TransactionRetryAndRollbackTest::assertNotReplayable);

      assertThat(attempts.get()).as("the block must run once and its ELSE never").isEqualTo(1);
      assertThat(values()).containsExactly(1);
    }

    // Regression: #14780
    @Test
    void aCommitRetryBlockUnderACallerTransactionIsNotRetriedEither() {
      // The inner block's COMMIT sits two levels above the caller's transaction, which the COMMIT RETRY samples
      assertThatThrownBy(() -> database.transaction(() -> database.command("sqlscript", """
          BEGIN;
          BEGIN; INSERT INTO L SET a = 1; COMMIT;
          UPDATE Conflicted SET seq = seq + 1;
          COMMIT RETRY 3 ELSE { INSERT INTO L SET a = 99; } AND CONTINUE;
          """), true, 3)).satisfies(TransactionRetryAndRollbackTest::assertNotReplayable);

      assertThat(attempts.get()).isEqualTo(1);
      assertThat(values()).containsExactly(1);
    }

    // Regression: #14780
    @Test
    void aBlockThatWroteNothingKeepsTheScriptReplayable() {
      database.getEvents().unregisterListener(conflict);
      final AtomicInteger runs = new AtomicInteger();
      final BeforeRecordUpdateListener transientConflict = record -> {
        if (record instanceof Document document && "Conflicted".equals(document.getTypeName()) && runs.incrementAndGet() < 2)
          throw new ConcurrentModificationException("simulated transient conflict");
        return true;
      };
      database.getEvents().registerListener(transientConflict);
      try {
        database.transaction(() -> database.command("sqlscript", "BEGIN; COMMIT; UPDATE Conflicted SET seq = seq + 1;"), true, 3);
      } finally {
        database.getEvents().unregisterListener(transientConflict);
      }

      assertThat(runs.get()).as("nothing was durable, so the script was run again").isEqualTo(2);
    }

    private List<Integer> values() {
      final List<Integer> values = new ArrayList<>();
      try (final ResultSet rs = database.query("sql", "SELECT a FROM L ORDER BY a")) {
        while (rs.hasNext())
          values.add(rs.next().<Integer>getProperty("a"));
      }
      return values;
    }
  }
}
