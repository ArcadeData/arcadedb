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
package com.arcadedb.function.polyglot;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.TestHelper;
import com.arcadedb.database.RID;
import com.arcadedb.database.async.AsyncResultsetCallback;
import com.arcadedb.exception.QueryTerminatedException;
import com.arcadedb.exception.TimeoutException;
import com.arcadedb.query.RunningQuery;
import com.arcadedb.query.RunningQueryRegistry;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.utility.StallAwareStopwatch;
import org.assertj.core.api.AbstractThrowableAssert;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The functions of a library and the triggers written in JavaScript end with the deadline of the statement that runs them:
 * {@code arcadedb.command.timeout} or its {@code TIMEOUT} clause. The scripts run far longer than the deadline, and end on their own
 * well before the {@link Timeout} of the class: a script nothing stops fails the test instead of hanging it.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
@Tag("slow")
@Timeout(value = 300, unit = TimeUnit.SECONDS)
class ScriptStatementDeadlineTest extends TestHelper {
  private static final long   DEADLINE_MS   = 400;
  private static final String LONG_MS       = "20000";
  private static final long   GAVE_UP_MS    = 12_000;
  private static final String WHAT_IT_SEPARATES = "a script ended by the deadline from one that ran to its end";
  private static final String BY_SETTING    = GlobalConfiguration.COMMAND_TIMEOUT.getKey() + " of " + DEADLINE_MS + "ms";
  private static final String BY_CLAUSE     = "TIMEOUT clause of " + DEADLINE_MS + "ms";
  private static final String BUSY          = "var end = Date.now() + ms; while (Date.now() < end) ; ";
  private static final String BUSY_ON_LARGE = "if (record.get('ms') > 0) { var end = Date.now() + record.get('ms'); while (Date.now() < end) ; }";

  @Override
  protected void beginTest() {
    database.command("sql", "DEFINE FUNCTION lib.work \"" + BUSY + "return ms;\" PARAMETERS [ms] LANGUAGE js");
    database.command("sql", "DEFINE FUNCTION lib.quick \"return amount + 1;\" PARAMETERS [amount] LANGUAGE js");
    database.command("sql", "DEFINE FUNCTION wrap.insql \"SELECT `lib.work`(:ms) AS r\" PARAMETERS [ms] LANGUAGE sql");
    database.command("sql",
        "DEFINE FUNCTION wrap3.injs \"return database.query('sql', 'SELECT `lib.work`(' + ms + ') AS r').next().getProperty('r');\" PARAMETERS [ms] LANGUAGE js");
    database.command("sql", "CREATE DOCUMENT TYPE Item");
  }

  private void setCommandTimeout() {
    database.getConfiguration().setValue(GlobalConfiguration.COMMAND_TIMEOUT, DEADLINE_MS);
  }

  /** The interrupt ended one call only: the engine of the library and the thread serve what comes next. */
  private void assertStillUsable() {
    database.getConfiguration().setValue(GlobalConfiguration.COMMAND_TIMEOUT, 0L);
    assertThat(Thread.currentThread().isInterrupted()).isFalse();
    assertThat(number(database.query("sql", "SELECT `lib.quick`(1) AS r"))).isEqualTo(2);
    assertThat(number(database.query("sql", "SELECT `lib.work`(1) AS r"))).isEqualTo(1);
  }

  private static int number(final ResultSet rows) {
    return rows.next().<Number>getProperty("r").intValue();
  }

  private void write(final String sql) {
    database.transaction(() -> database.command("sql", sql).stream().toList());
  }

  private void writeCypher(final String cypher) {
    database.transaction(() -> database.command("opencypher", cypher).stream().toList());
  }

  /** The failure of {@code statement}, which has to come long before its script would have ended on its own. */
  private static AbstractThrowableAssert<?, ? extends Throwable> assertThatEnds(final ThrowingCallable statement) {
    final StallAwareStopwatch watch = StallAwareStopwatch.start();
    final AbstractThrowableAssert<?, ? extends Throwable> failure = assertThatThrownBy(statement);
    watch.assertGaveUpWithin(GAVE_UP_MS, WHAT_IT_SEPARATES);
    return failure;
  }

  /** The openCypher engine reports what a statement raises as the cause of its own exception. */
  private static void assertEndedCypher(final ThrowingCallable statement, final String bound) {
    assertThatEnds(statement).hasRootCauseInstanceOf(TimeoutException.class).hasStackTraceContaining(bound);
  }

  private static void assertEnded(final ThrowingCallable statement, final String bound) {
    assertThatEnds(statement).isInstanceOf(TimeoutException.class).hasMessageContaining(bound);
  }

  @ParameterizedTest
  @ValueSource(strings = { "lib.work", "wrap.insql", "wrap3.injs" })
  void aFunctionEndsWithTheCommandTimeoutOnEveryPath(final String function) {
    setCommandTimeout();
    final String sql = "SELECT `" + function + "`(" + LONG_MS + ") AS r";
    assertThatEnds(() -> database.query("sql", sql).next()).hasStackTraceContaining(BY_SETTING);
    assertThatEnds(() -> database.command("sql", sql).next()).hasStackTraceContaining(BY_SETTING);
    assertThatEnds(() -> database.command("sqlscript", "LET a = " + sql + "; RETURN $a;").next()).hasStackTraceContaining(
        BY_SETTING);
    assertThatEnds(
        () -> database.command("opencypher", "RETURN " + function + "(" + LONG_MS + ") AS r").next()).hasStackTraceContaining(
        BY_SETTING);
    assertThatEnds(() -> database.command("opencypher",
        "CALL " + function + "(" + LONG_MS + ") YIELD r RETURN r").next()).hasStackTraceContaining(BY_SETTING);
    assertThatEnds(() -> database.command("opencypher",
        "OPTIONAL CALL " + function + "(" + LONG_MS + ") YIELD r RETURN r").next()).hasStackTraceContaining(BY_SETTING);
    assertStillUsable();
  }

  @Test
  void theTimeoutIsReportedAsTheOneOfTheStatement() {
    database.command("sql", "CREATE TRIGGER onCreate BEFORE CREATE ON TYPE Item EXECUTE JAVASCRIPT \"" + BUSY_ON_LARGE + "\"");
    database.command("sql",
        "DEFINE FUNCTION wrap3.write \"database.command('sql', 'INSERT INTO Item SET ms = ' + ms); return ms;\" PARAMETERS [ms] LANGUAGE js");
    setCommandTimeout();
    // Also when the script of a function runs the statement that is stopped, or the one whose trigger is
    assertEnded(() -> database.query("sql", "SELECT `wrap3.injs`(" + LONG_MS + ") AS r").next(), BY_SETTING);
    assertEnded(() -> write("SELECT `wrap3.write`(" + LONG_MS + ") AS r"), BY_SETTING);
    assertEnded(() -> database.query("sql", "SELECT `lib.work`(" + LONG_MS + ") AS r").next(), BY_SETTING);
    assertEndedCypher(() -> database.command("opencypher", "RETURN lib.work(" + LONG_MS + ") AS r").next(), BY_SETTING);
    assertEndedCypher(() -> database.command("opencypher", "CALL lib.work(" + LONG_MS + ") YIELD r RETURN r").next(), BY_SETTING);
    assertStillUsable();
  }

  @ParameterizedTest
  @ValueSource(strings = { "lib.work", "wrap.insql", "wrap3.injs" })
  void aFunctionEndsWithTheTimeoutClause(final String function) {
    for (int i = 0; i < 3; i++)
      write("INSERT INTO Item SET id = " + i + ", ms = " + (i == 0 ? "1" : LONG_MS));

    final String select = "SELECT `" + function + "`(ms) AS r FROM Item TIMEOUT " + DEADLINE_MS;
    assertThatEnds(() -> database.query("sql", select).stream().toList()).hasStackTraceContaining(BY_CLAUSE);

    // RETURN asks for the rows produced so far
    final StallAwareStopwatch watch = StallAwareStopwatch.start();
    final List<Result> rows = database.query("sql", select + " RETURN").stream().toList();
    watch.assertGaveUpWithin(GAVE_UP_MS, WHAT_IT_SEPARATES);
    assertThat(rows).hasSizeLessThan(3);
    assertStillUsable();
  }

  @Test
  void theDefaultValueOfAPropertyEndsWithTheStatement() {
    database.command("sql", "CREATE DOCUMENT TYPE Defaulted");
    database.command("sql", "CREATE PROPERTY Defaulted.id INTEGER");
    database.command("sql", "CREATE INDEX ON Defaulted (id) UNIQUE");
    database.command("sql", "CREATE PROPERTY Defaulted.d INTEGER (DEFAULT `lib.work`(" + LONG_MS + "))");
    assertThatEnds(
        () -> write("UPDATE Defaulted SET id = 1 UPSERT WHERE id = 1 TIMEOUT " + DEADLINE_MS)).hasStackTraceContaining(
        "TIMEOUT clause");
    assertStillUsable();
  }

  /** Only the deadline of the statement counts: a function has no limit of its own, nor the one of a script command. */
  @Test
  void aFunctionOfAStatementWithNoDeadlineRunsToItsEnd() {
    database.getConfiguration().setValue(GlobalConfiguration.POLYGLOT_COMMAND_TIMEOUT, 100L);
    assertThat(number(database.query("sql", "SELECT `lib.work`(700) AS r"))).isEqualTo(700);
    assertThat(((Number) database.getSchema().getFunction("lib", "work").execute(700)).intValue()).isEqualTo(700);
  }

  @Test
  void aFunctionThatEndsInTimeIsNotTouched() {
    database.getConfiguration().setValue(GlobalConfiguration.COMMAND_TIMEOUT, 60_000L);
    for (int i = 0; i < 200; i++)
      assertThat(number(database.query("sql", "SELECT `lib.quick`(" + i + ") AS r"))).isEqualTo(i + 1);
    assertThat(Thread.currentThread().isInterrupted()).isFalse();
  }

  @Test
  void anAsynchronousCommandEndsWithTheCommandTimeout() throws Exception {
    setCommandTimeout();
    final AtomicReference<Throwable> error = new AtomicReference<>();
    final CountDownLatch done = new CountDownLatch(1);
    database.async().command("sqlscript", "LET a = SELECT `lib.work`(" + LONG_MS + ") AS r; RETURN $a;", new AsyncResultsetCallback() {
      @Override
      public void onComplete(final ResultSet rs) {
        done.countDown();
      }

      @Override
      public void onError(final Exception exception) {
        error.set(exception);
        done.countDown();
      }
    });
    assertThat(done.await(60, TimeUnit.SECONDS)).isTrue();
    assertThat(error.get()).hasStackTraceContaining(BY_SETTING);
    assertStillUsable();
  }

  @Test
  void aCallWaitingForTheLibraryEndsWithItsStatement() throws Exception {
    try (final Holder ignored = holdLibrary()) {
      assertEnded(() -> database.query("sql", "SELECT `lib.quick`(1) AS r TIMEOUT " + DEADLINE_MS).next(), BY_CLAUSE);

      final RunningQueryRegistry registry = new RunningQueryRegistry();
      try (final RunningQuery query = registry.register(database.getName(), "root", "test", null, null, RunningQuery.Client.NONE)) {
        final Thread terminator = new Thread(() -> {
          try {
            Thread.sleep(300);
          } catch (final InterruptedException e) {
            Thread.currentThread().interrupt();
          }
          query.terminate("root");
        });
        terminator.start();
        assertThatEnds(() -> database.query("sql", "SELECT `lib.quick`(1) AS r").next()).isInstanceOf(QueryTerminatedException.class);
        terminator.join();
      }
    }
    assertStillUsable();
  }

  /** The deadline may pass while the call is in host code, where the interrupt stops nothing: the script it enters afterwards ends. */
  @Test
  void aCallInHostCodeWhenTheDeadlinePassesEndsInTheScript() {
    database.command("sql",
        "DEFINE FUNCTION lib.hostthenwork \"try { database.command('sqlscript', 'SLEEP 1200;'); } catch (e) { } " + BUSY
            + " return ms;\" PARAMETERS [ms] LANGUAGE js");
    assertThatEnds(() -> database.command("sql", "SELECT `lib.hostthenwork`(" + LONG_MS + ") AS r TIMEOUT " + DEADLINE_MS)
        .next()).hasStackTraceContaining(BY_CLAUSE);
    assertStillUsable();
  }

  /** Nothing of the script is left to stop when the host call returns, and its statement is late all the same. */
  @Test
  void aCallThatReturnsAfterTheDeadlineIsLate() {
    database.command("sql",
        "DEFINE FUNCTION lib.host \"try { database.command('sqlscript', 'SLEEP 1200;'); } catch (e) { } return 1;\" LANGUAGE js");
    assertEnded(() -> database.command("sql", "SELECT `lib.host`() AS r TIMEOUT " + DEADLINE_MS).next(), BY_CLAUSE);
    assertStillUsable();
  }

  @Test
  void aTriggerEndsWithTheStatementThatWritesTheRecord() {
    write("INSERT INTO Item SET id = 0, ms = 0");
    database.command("sql", "CREATE TRIGGER onCreate BEFORE CREATE ON TYPE Item EXECUTE JAVASCRIPT \"" + BUSY_ON_LARGE + "\"");
    database.command("sql", "CREATE TRIGGER onUpdate AFTER UPDATE ON TYPE Item EXECUTE JAVASCRIPT \"" + BUSY_ON_LARGE + "\"");

    setCommandTimeout();
    assertEnded(() -> write("INSERT INTO Item SET id = 1, ms = " + LONG_MS), BY_SETTING);
    assertEnded(() -> write("UPDATE Item SET ms = " + LONG_MS + " WHERE id = 0"), BY_SETTING);
    database.getConfiguration().setValue(GlobalConfiguration.COMMAND_TIMEOUT, 0L);
    assertEnded(() -> write("UPDATE Item SET ms = " + LONG_MS + " WHERE id = 0 TIMEOUT " + DEADLINE_MS), BY_CLAUSE);
    // A trigger half run is not a row produced so far: the statement fails
    assertEnded(() -> write("UPDATE Item SET ms = " + LONG_MS + " WHERE id = 0 TIMEOUT " + DEADLINE_MS + " RETURN"),
        BY_CLAUSE);

    // Nothing of the statements that failed was written
    assertThat(database.query("sql", "SELECT count(id) AS r FROM Item WHERE ms > 0").next().<Number>getProperty("r").intValue()).isZero();
    // ... and the trigger still serves the next write
    write("INSERT INTO Item SET id = 2, ms = 1");
    assertStillUsable();
  }

  @Test
  void aTriggerEndsWithTheOpenCypherStatementThatFiresIt() {
    database.command("sql", "CREATE VERTEX TYPE Node");
    database.command("sql", "CREATE TRIGGER onNode BEFORE CREATE ON TYPE Node EXECUTE JAVASCRIPT \"" + BUSY_ON_LARGE + "\"");
    setCommandTimeout();
    assertEndedCypher(() -> writeCypher("CREATE (n:Node {ms: " + LONG_MS + "})"), BY_SETTING);
    assertEndedCypher(() -> writeCypher("CREATE (n:Node {ms: " + LONG_MS + "}) RETURN n"), BY_SETTING);
    assertEndedCypher(() -> writeCypher("PROFILE CREATE (n:Node {ms: " + LONG_MS + "}) RETURN n"), BY_SETTING);
    assertStillUsable();
  }

  /** The trigger is fired by a statement a function runs, and the clause belongs to the statement that calls the function. */
  @Test
  void aTriggerFiredFromAFunctionEndsWithTheCallingStatement() {
    database.command("sql", "DEFINE FUNCTION wrap.write \"INSERT INTO Item SET ms = :ms\" PARAMETERS [ms] LANGUAGE sql");
    database.command("sql", "CREATE TRIGGER onCreate BEFORE CREATE ON TYPE Item EXECUTE JAVASCRIPT \"" + BUSY_ON_LARGE + "\"");
    assertThatEnds(() -> write("SELECT `wrap.write`(" + LONG_MS + ") AS r TIMEOUT " + DEADLINE_MS)).hasStackTraceContaining(BY_CLAUSE);
    assertStillUsable();
  }

  @Test
  void aReadTriggerEndsWithTheStatementThatReads() {
    write("INSERT INTO Item SET id = 1, ms = " + LONG_MS);
    database.command("sql", "CREATE VERTEX TYPE Node");
    write("CREATE VERTEX Node SET ms = " + LONG_MS);
    database.command("sql", "CREATE TRIGGER onRead AFTER READ ON TYPE Item EXECUTE JAVASCRIPT \"" + BUSY_ON_LARGE + "\"");
    database.command("sql", "CREATE TRIGGER onReadNode AFTER READ ON TYPE Node EXECUTE JAVASCRIPT \"" + BUSY_ON_LARGE + "\"");
    setCommandTimeout();
    assertThatEnds(() -> database.query("sql", "SELECT id FROM Item WHERE id = 1").stream().toList()).hasStackTraceContaining(
        BY_SETTING);
    assertThatEnds(() -> database.query("opencypher", "MATCH (n:Node) RETURN n.ms AS r").stream().toList()).hasStackTraceContaining(
        BY_SETTING);
    assertStillUsable();
  }

  /** Such a trigger is handed the identity of the record only, and a clause that asks for the rows so far does not leave it half run. */
  @Test
  void aTriggerBeforeTheReadEndsWithTheStatementThatReads() {
    write("INSERT INTO Item SET id = 1, ms = 1");
    database.command("sql",
        "CREATE TRIGGER beforeRead BEFORE READ ON TYPE Item EXECUTE JAVASCRIPT \"var ms = " + LONG_MS + "; " + BUSY + "\"");
    final String select = "SELECT id FROM Item WHERE id = 1 TIMEOUT " + DEADLINE_MS;
    assertEnded(() -> database.query("sql", select).stream().toList(), BY_CLAUSE);
    assertEnded(() -> database.query("sql", select + " RETURN").stream().toList(), BY_CLAUSE);
    assertStillUsable();
  }

  /** The record is read, and the trigger is fired, by a worker of the scan. */
  @Test
  void aReadTriggerOfAParallelScanEndsWithTheStatement() {
    database.command("sql", "CREATE DOCUMENT TYPE Scanned BUCKETS 4");
    write("INSERT INTO Scanned SET id = 1, ms = " + LONG_MS);
    final String select = "SELECT id FROM Scanned";
    assertThat(database.query("sql", "EXPLAIN " + select).getExecutionPlan().orElseThrow().prettyPrint(0, 2)).contains("(parallel");
    database.command("sql", "CREATE TRIGGER onRead AFTER READ ON TYPE Scanned EXECUTE JAVASCRIPT \"" + BUSY_ON_LARGE + "\"");
    setCommandTimeout();
    assertThatEnds(() -> database.query("sql", select).stream().toList()).hasStackTraceContaining(BY_SETTING);
    assertStillUsable();
  }

  /** The facets of a statement that forwards no row read the records when they are asked for, after the last pull. */
  @Test
  void aReadTriggerEndsWithTheStatementWhoseFacetsAreRead() {
    write("INSERT INTO Item SET id = 1, ms = " + LONG_MS);
    database.command("sql", "CREATE TRIGGER onRead AFTER READ ON TYPE Item EXECUTE JAVASCRIPT \"" + BUSY_ON_LARGE + "\"");
    setCommandTimeout();
    assertThatEnds(() -> database.query("sql", "SELECT FROM Item FACETS i: id TERMS LIMIT 0").getFacets()).hasStackTraceContaining(
        BY_SETTING);
    assertStillUsable();
  }

  @Test
  void aTriggerEndsWithTheStatementThatRestoresTheRecord() {
    final RID[] rid = new RID[1];
    database.transaction(() -> rid[0] = database.newDocument("Item").set("ms", 0).save().getIdentity());
    database.transaction(() -> deleteRecordAtLowLevel(database, rid[0]));
    database.command("sql", "CREATE TRIGGER onCreate BEFORE CREATE ON TYPE Item EXECUTE JAVASCRIPT \"" + BUSY_ON_LARGE + "\"");
    setCommandTimeout();
    assertEnded(() -> write("RESTORE DOCUMENT Item RID " + rid[0] + " SET ms = " + LONG_MS), BY_SETTING);
    write("RESTORE DOCUMENT Item RID " + rid[0] + " SET ms = 1");
    assertStillUsable();
  }

  /** Keeps a call of the library running on another thread until it is closed. */
  private Holder holdLibrary() throws InterruptedException {
    final Holder holder = new Holder((PolyglotFunctionLibraryDefinition<?>) database.getSchema().getFunctionLibrary("lib"));
    holder.thread.start();
    assertThat(holder.holding.await(30, TimeUnit.SECONDS)).isTrue();
    return holder;
  }

  private static final class Holder implements AutoCloseable {
    private final CountDownLatch holding = new CountDownLatch(1);
    private final CountDownLatch release = new CountDownLatch(1);
    private final Thread         thread;

    private Holder(final PolyglotFunctionLibraryDefinition<?> library) {
      thread = new Thread(() -> library.execute(engine -> {
        holding.countDown();
        try {
          // Longer than any wait of the test, shorter than its timeout: a call that is not ended fails, it does not hang
          return release.await(60, TimeUnit.SECONDS);
        } catch (final InterruptedException e) {
          Thread.currentThread().interrupt();
          return false;
        }
      }));
    }

    @Override
    public void close() throws InterruptedException {
      release.countDown();
      thread.join(30_000);
    }
  }
}
