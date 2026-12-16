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
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.exception.DuplicatedKeyException;
import com.arcadedb.function.CypherFunctionRegistry;
import com.arcadedb.function.StatelessFunction;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The openCypher clock functions: the zone they answer in, the instant pinned per statement and the instant pinned per
 * transaction. The tests never assert on elapsed time: they wait until the JVM clock has moved past the previous statement, then
 * assert on which values are equal and in which order they are.
 */
class CypherTemporalClockTest extends TestHelper {
  private static final String CLOCKS = "RETURN datetime.transaction() AS dt, localdatetime.transaction() AS ldt, time.transaction() AS t, "
      + "localtime.transaction() AS lt, date.transaction() AS d, datetime.transaction('Europe/Rome') AS rome, "
      + "datetime.transaction({timezone: 'Asia/Tokyo'}) AS tokyo, localtime.transaction('Asia/Tokyo') AS ltTokyo, datetime() AS s";

  private static final String[] PINNED = { "dt", "ldt", "t", "lt", "d", "rome", "tokyo", "ltTokyo" };

  /*
   * Issue #13822: the clock functions answer the host's time zone, where the reference implementation answers UTC whatever the
   * host's time zone is. A {@code datetime()} was therefore rendered {@code 2026-11-29T22:28:47.715038417Z[Etc/UTC]} and its
   * {@code timezone} was {@code Etc/UTC}, where the reference answers {@code 2026-11-29T22:28:47.627Z} and {@code Z}.
   */

  // Regression: #13822
  /** The zoned clock functions answer UTC, so their text ends with the UTC offset and names no zone. */
  @Test
  void theZonedClockFunctionsAnswerUtc() {
    for (final String function : new String[] { "datetime()", "datetime.statement()", "datetime.transaction()",
        "datetime.realtime()", "time()", "time.statement()", "time.transaction()", "time.realtime()" }) {
      assertThat(text("RETURN " + function + " AS v")).as(function).endsWith("Z").doesNotContain("[");
    }
  }

  // Regression: #13822
  /** The zone of the clock functions is the UTC offset, not the host's zone. */
  @Test
  void theClockFunctionsNameTheUtcZone() {
    assertThat(text("RETURN datetime().timezone AS v")).isEqualTo("Z");
    assertThat(text("RETURN datetime().offset AS v")).isEqualTo("Z");
    assertThat(text("RETURN datetime.realtime().timezone AS v")).isEqualTo("Z");
    assertThat(text("RETURN time().timezone AS v")).isEqualTo("Z");
  }

  // Regression: #13822
  /**
   * The local clock functions answer the UTC wall time and calendar day, as the reference implementation does. Each answer is
   * bracketed by two UTC readings taken around the statement, so the check cannot wrap at midnight; on a host whose zone is not
   * UTC the system-zone answer falls outside the bracket.
   */
  @Test
  void theLocalClockFunctionsAnswerTheUtcLocalTime() {
    final LocalDateTime before = LocalDateTime.now(ZoneOffset.UTC);
    final List<String> values = columns(
        "RETURN localdatetime() AS ldt, localtime() AS lt, date() AS d, localdatetime.realtime() AS rldt, date.realtime() AS rd",
        "ldt", "lt", "d", "rldt", "rd");
    final LocalDateTime after = LocalDateTime.now(ZoneOffset.UTC);

    final LocalDateTime answered = LocalDateTime.parse(values.get(0));
    assertThat(answered).isBetween(before, after);
    // One statement clock: localtime() and date() are the time and the day of the same reading.
    assertThat(LocalTime.parse(values.get(1))).isEqualTo(answered.toLocalTime());
    assertThat(LocalDate.parse(values.get(2))).isEqualTo(answered.toLocalDate());

    final LocalDateTime realtime = LocalDateTime.parse(values.get(3));
    assertThat(realtime).isBetween(before, after);
    assertThat(LocalDate.parse(values.get(4))).isBetween(before.toLocalDate(), after.toLocalDate());
  }

  // Regression: #13822
  /** Every clock function of a statement answers the same instant. */
  @Test
  void everyClockFunctionOfAStatementAnswersTheSameInstant() {
    final List<String> values = columns("RETURN datetime() AS a, datetime.statement() AS b, datetime.transaction() AS c",
        "a", "b", "c");
    assertThat(values).hasSize(3);
    assertThat(values.get(1)).isEqualTo(values.get(0));
    assertThat(values.get(2)).isEqualTo(values.get(0));
  }

  /*
   * Issue #13852: {@code datetime.transaction()}, {@code localdatetime.transaction()}, {@code time.transaction()},
   * {@code localtime.transaction()} and {@code date.transaction()} answer the instant pinned for the whole TRANSACTION, the same in
   * every statement of it until it commits or rolls back, as Neo4j answers them. They used to be aliases of the statement clock, so
   * two statements of one transaction got two values. {@code X()} and {@code X.statement()} keep moving from statement to statement.
   * <p>
   * The tests never assert on elapsed time: they wait until the JVM clock has moved past the first statement, then assert on which
   * values are equal and which differ.
   */

  // Regression: #13852
  @Test
  void theTransactionClockIsTheSameInEveryStatementOfATransaction() throws InterruptedException {
    database.begin();
    final Result first = row(CLOCKS);
    waitForTheClockToMove();
    final Result second = row(CLOCKS);
    waitForTheClockToMove();
    final Result third = row(CLOCKS);
    database.rollback();

    for (final String column : PINNED) {
      assertThat(second.<Object>getProperty(column)).as(column).isEqualTo(first.getProperty(column));
      assertThat(third.<Object>getProperty(column)).as(column).isEqualTo(first.getProperty(column));
    }
    // the statement clock still moves from one statement to the next: the contrast the transaction clock is measured against
    assertThat(second.<Object>getProperty("s")).isNotEqualTo(first.getProperty("s"));
    assertThat(third.<Object>getProperty("s")).isNotEqualTo(second.getProperty("s"));
  }

  // Regression: #13852
  @Test
  void theFirstStatementOfATransactionReadsItsOwnStatementClock() {
    database.begin();
    final Result row = row("RETURN datetime.transaction() = datetime() AS dt, localdatetime.transaction() = localdatetime() AS ldt, "
        + "time.transaction() = time() AS t, localtime.transaction() = localtime() AS lt, date.transaction() = date() AS d, "
        + "datetime.transaction() = datetime.statement() AS statement");
    database.rollback();

    for (final String column : new String[] { "dt", "ldt", "t", "lt", "d", "statement" })
      assertThat(row.<Boolean>getProperty(column)).as(column).isTrue();
  }

  // Regression: #13852
  @Test
  void aWriteStampedWithTheTransactionClockHoldsOneInstantAcrossStatements() throws InterruptedException {
    database.begin();
    database.command("opencypher", "CREATE (:Stamped {n: 1, createdAt: datetime.transaction()})").close();
    waitForTheClockToMove();
    database.command("opencypher", "CREATE (:Stamped {n: 2, createdAt: datetime.transaction()})").close();
    database.commit();

    try (final ResultSet result = database.query("opencypher", "MATCH (s:Stamped) RETURN count(DISTINCT s.createdAt) AS instants, count(*) AS c")) {
      final Result row = result.next();
      assertThat(row.<Number>getProperty("instants").longValue()).isEqualTo(1L);
      assertThat(row.<Number>getProperty("c").longValue()).isEqualTo(2L);
    }
  }

  // Regression: #13852
  @Test
  void aNewTransactionPinsAnInstantOfItsOwnAfterCommitAndAfterRollback() throws InterruptedException {
    database.begin();
    final Object first = row("RETURN datetime.transaction() AS v").getProperty("v");
    database.commit();

    waitForTheClockToMove();
    database.begin();
    final Object second = row("RETURN datetime.transaction() AS v").getProperty("v");
    waitForTheClockToMove();
    assertThat(row("RETURN datetime.transaction() AS v").<Object>getProperty("v")).isEqualTo(second);
    database.rollback();

    waitForTheClockToMove();
    database.begin();
    final Object third = row("RETURN datetime.transaction() AS v").getProperty("v");
    database.rollback();

    assertThat(second).isNotEqualTo(first);
    assertThat(third).isNotEqualTo(second);
  }

  // Regression: #13852
  @Test
  void withoutATransactionEveryStatementIsItsOwn() throws InterruptedException {
    final Result first = row(CLOCKS);
    waitForTheClockToMove();
    final Result second = row(CLOCKS);

    assertThat(second.<Object>getProperty("dt")).isNotEqualTo(first.getProperty("dt"));
    assertThat(second.<Object>getProperty("ldt")).isNotEqualTo(first.getProperty("ldt"));
    // inside one statement the two clocks are the same instant
    assertThat(row("RETURN datetime.transaction() = datetime() AS same").<Boolean>getProperty("same")).isTrue();
  }

  // Regression: #13852
  @Test
  void aStatementThatFailsAfterReadingTheClockIsTakenBackAndTheClockStays() throws InterruptedException {
    database.command("sql", "CREATE VERTEX TYPE UniqueKey").close();
    database.command("sql", "CREATE PROPERTY UniqueKey.k INTEGER").close();
    database.command("sql", "CREATE INDEX ON UniqueKey (k) UNIQUE").close();

    database.begin();
    database.command("opencypher", "CREATE (:UniqueKey {k: 1})").close();

    // The first statement of the transaction to read the clock fails after it wrote (the last row repeats a key). It is taken back on
    // its own: pinning the clock must not make it a statement that cannot be, which would refuse the commit of the transaction.
    assertThatThrownBy(() -> database.command("opencypher",
        "UNWIND [2, 3, 1] AS k CREATE (:UniqueKey {k: k, at: datetime.transaction()})").close()).hasRootCauseInstanceOf(DuplicatedKeyException.class);

    // the clock the failed statement pinned stays pinned for the rest of the transaction
    final Object pinned = row("RETURN datetime.transaction() AS v").getProperty("v");
    waitForTheClockToMove();
    assertThat(row("RETURN datetime.transaction() AS v").<Object>getProperty("v")).isEqualTo(pinned);
    database.commit();

    try (final ResultSet result = database.query("opencypher", "MATCH (u:UniqueKey) RETURN count(*) AS c")) {
      assertThat(result.next().<Number>getProperty("c").longValue()).isEqualTo(1L);
    }
  }

  /*
   * Issue #15230: the transaction clock ({@code datetime.transaction()}) is the instant of the FIRST statement of the transaction that
   * read a clock, not the instant of the first statement that asked for the transaction clock itself. A statement that read only the
   * statement clock ({@code datetime()}, {@code datetime.statement()}) used to leave the transaction unpinned, so a later
   * {@code datetime.transaction()} answered a later instant than that statement, and a window such as
   * {@code WHERE e.at >= datetime.transaction()} missed the rows the transaction had already written. In Neo4j the transaction clock
   * is never later than the statement clock of any statement of the transaction.
   * <p>
   * The tests never assert on elapsed time: they wait until the JVM clock has moved past the previous statement, then assert on which
   * values are equal and in which order they are.
   */

  // Regression: #15230
  @Test
  void theTransactionClockIsTheInstantOfTheFirstStatementThatReadAClock() throws InterruptedException {
    database.begin();
    final Object first = row("RETURN datetime.statement() AS v").getProperty("v");
    waitForTheClockToMove();
    final Object transaction = row("RETURN datetime.transaction() AS v").getProperty("v");
    waitForTheClockToMove();
    final Object third = row("RETURN datetime.statement() AS v").getProperty("v");
    final Result ordering = row("RETURN datetime.transaction() <= datetime.statement() AS ok, datetime.transaction() < datetime.statement() AS later");
    database.rollback();

    assertThat(transaction).isEqualTo(first);
    assertThat(third).isNotEqualTo(first);
    assertThat(ordering.<Boolean>getProperty("ok")).isTrue();
    assertThat(ordering.<Boolean>getProperty("later")).isTrue();
  }

  // Regression: #15230
  @Test
  void aRowStampedWithTheStatementClockIsInsideTheWindowOfTheTransactionClock() throws InterruptedException {
    database.begin();
    database.command("opencypher", "CREATE (e:Event {at: datetime()})").close();
    waitForTheClockToMove();
    final Result row = row("MATCH (e:Event) WHERE e.at >= datetime.transaction() RETURN count(e) AS c, "
        + "collect(e.at <= datetime.transaction())[0] AS notLater");
    database.rollback();

    assertThat(row.<Number>getProperty("c").longValue()).isEqualTo(1L);
    assertThat(row.<Boolean>getProperty("notLater")).isTrue();
  }

  // Regression: #15230
  @Test
  void everyClockFunctionPinsTheTransactionClock() throws InterruptedException {
    for (final String clock : new String[] { "datetime()", "datetime.statement()", "localdatetime()", "date()", "localtime()", "time()", "timestamp()",
        "datetime('Europe/Rome')" }) {
      database.begin();
      row("RETURN " + clock + " AS v");
      waitForTheClockToMove();
      final Result row = row("RETURN datetime.transaction() <= datetime.statement() AS ok, datetime.transaction() = datetime.transaction() AS same, "
          + "datetime.transaction() < datetime.statement() AS earlier");
      database.rollback();

      assertThat(row.<Boolean>getProperty("ok")).as(clock).isTrue();
      assertThat(row.<Boolean>getProperty("same")).as(clock).isTrue();
      assertThat(row.<Boolean>getProperty("earlier")).as(clock).isTrue();
    }
  }

  // Regression: #15230
  @Test
  void aRowStampedWithTheRealtimeClockIsInsideTheWindowOfTheTransactionClock() throws InterruptedException {
    // realtime moves inside a statement, but it is a reading of the wall clock like the others: the transaction instant is never later
    for (final String realtime : new String[] { "datetime.realtime()", "localdatetime.realtime()", "datetime.realtime('Europe/Rome')",
        "datetime.realtime({timezone: 'Asia/Tokyo'})" }) {
      database.begin();
      database.command("opencypher", "CREATE (e:Realtime {at: " + realtime + "})").close();
      waitForTheClockToMove();
      final Result inside = row("MATCH (e:Realtime) WHERE e.at >= " + (realtime.startsWith("local") ? "localdatetime" : "datetime")
          + ".transaction() RETURN count(e) AS c");
      final Result ordering = row("RETURN datetime.transaction() <= datetime.statement() AS ok");
      database.rollback();

      assertThat(inside.<Number>getProperty("c").longValue()).as(realtime).isEqualTo(1L);
      assertThat(ordering.<Boolean>getProperty("ok")).as(realtime).isTrue();
    }
  }

  // Regression: #15230, #15389
  /**
   * The transaction clock is the instant the transaction began at, as in Neo4j, not the one of the first statement that read a clock:
   * a later statement's own clock is later than it. Only the FIRST statement of the transaction answers it as its statement clock.
   */
  @Test
  void aLaterStatementReadsItsOwnClockAfterTheTransactionClock() throws InterruptedException {
    database.begin();
    database.command("opencypher", "CREATE (:Plain {n: 1})").close();
    waitForTheClockToMove();
    final Result second = row("RETURN datetime() AS v, datetime.transaction() < datetime() AS later");
    waitForTheClockToMove();
    final Object transaction = row("RETURN datetime.transaction() AS v").getProperty("v");
    database.rollback();

    assertThat(second.<Boolean>getProperty("later")).isTrue();
    assertThat(transaction).isNotEqualTo(second.getProperty("v"));
  }

  // Regression: #15389
  /**
   * Every wall-clock reading of the transaction is inside the window of the transaction clock, whatever reads it: an openCypher
   * function that does not go through the statement clock ({@code apoc.date.currentTimestamp()}), SQL {@code sysdate()} run in the same
   * transaction, and the application writing {@code System.currentTimeMillis()} through the Java API.
   */
  @Test
  void aRowStampedByAnyWallClockOfTheTransactionIsInsideTheWindowOfTheTransactionClock() throws InterruptedException {
    database.command("sql", "CREATE VERTEX TYPE Stamp").close();
    final String inside = "MATCH (e:Stamp) RETURN count(e) AS total, sum(CASE WHEN e.ms >= datetime.transaction().epochMillis THEN 1 ELSE 0 END) AS c";

    database.begin();
    database.command("opencypher", "CREATE (e:Stamp {ms: apoc.date.currentTimestamp()})").close();
    waitForTheClockToMove();
    final Result apoc = row(inside);
    database.rollback();

    database.begin();
    database.command("sql", "INSERT INTO Stamp SET ms = sysdate().asLong()").close();
    waitForTheClockToMove();
    final Result sql = row(inside);
    database.rollback();

    database.begin();
    database.newVertex("Stamp").set("ms", System.currentTimeMillis()).save();
    waitForTheClockToMove();
    final Result api = row(inside);
    database.rollback();

    for (final Result result : new Result[] { apoc, sql, api }) {
      assertThat(result.<Number>getProperty("total").longValue()).isEqualTo(1L);
      assertThat(result.<Number>getProperty("c").longValue()).isEqualTo(1L);
    }
  }

  // Regression: #15389
  /**
   * The first statement of a transaction is decided when it starts: a statement begun in the same transaction before its rows are
   * read does not turn it into a later one, so its {@code datetime()} still answers the transaction clock.
   */
  @Test
  void theFirstStatementStaysFirstWhenItsRowsAreReadAfterAnotherStatementBegan() throws InterruptedException {
    database.begin();
    try (final ResultSet first = database.query("opencypher", "RETURN datetime() = datetime.transaction() AS same")) {
      waitForTheClockToMove();
      database.query("opencypher", "RETURN 1 AS one").close();
      assertThat(first.next().<Boolean>getProperty("same")).isTrue();
    } finally {
      database.rollback();
    }
  }

  // Regression: #15389
  /**
   * A statement run by another one (a query a function runs) is not one more statement of the transaction, whether or not statement
   * savepoints are enabled: disabling them must not change what a clock answers.
   */
  @Test
  void aNestedStatementDoesNotEndTheFirstStatementWithoutSavepoints() {
    CypherFunctionRegistry.registerOrReplace(new StatelessFunction() {
      @Override
      public String getName() {
        return "issue15389.nestedClock";
      }

      @Override
      public Object execute(final Object[] args, final CommandContext context) {
        try (final ResultSet nested = context.getDatabase().query("opencypher", "RETURN datetime() = datetime.transaction() AS same")) {
          return nested.next().getProperty("same");
        }
      }
    });
    final Object limit = database.getConfiguration().getValue(GlobalConfiguration.TX_STATEMENT_SAVEPOINT_MAX_ENTRIES);
    for (final int savepointEntries : new int[] { 0, 1000 }) {
      database.getConfiguration().setValue(GlobalConfiguration.TX_STATEMENT_SAVEPOINT_MAX_ENTRIES, savepointEntries);
      database.begin();
      try {
        // a write runs while its command does, so the function's query runs inside the statement
        final Result row = row("CREATE (n:ClockProbe {inner: issue15389.nestedClock(), outer: datetime() = datetime.transaction()}) "
            + "RETURN n.inner AS inner, n.outer AS outer");
        assertThat(row.<Boolean>getProperty("inner")).as("savepoint entries " + savepointEntries).isTrue();
        assertThat(row.<Boolean>getProperty("outer")).as("savepoint entries " + savepointEntries).isTrue();
      } finally {
        database.rollback();
        database.getConfiguration().setValue(GlobalConfiguration.TX_STATEMENT_SAVEPOINT_MAX_ENTRIES, limit);
      }
    }
  }

  // Regression: #15389
  /**
   * A statement run in a transaction nested in another is a statement of the outermost one, whose clock is the transaction clock:
   * the second statement reads its own clock even though the nested transaction counted it.
   */
  @Test
  void aSecondStatementInANestedTransactionReadsItsOwnClock() throws InterruptedException {
    database.begin();
    database.begin();
    try {
      final Object first = row("RETURN datetime() AS v").getProperty("v");
      waitForTheClockToMove();
      final Result second = row("RETURN datetime() AS v, datetime.transaction() < datetime() AS later, datetime.transaction() AS tx");
      assertThat(second.<Object>getProperty("v")).isNotEqualTo(first);
      assertThat(second.<Boolean>getProperty("later")).isTrue();
      assertThat(second.<Object>getProperty("tx")).isEqualTo(first);
    } finally {
      database.rollback();
      database.rollback();
    }
  }

  // Regression: #15389
  /**
   * A user-defined function's query belongs to the statement that called the function: the function runs while the command does,
   * so the first statement's function body still answers the transaction clock when the rows are read later.
   */
  @Test
  void aFunctionBodyReadLazilyBelongsToTheStatementThatCalledIt() throws InterruptedException {
    database.command("sql", "DEFINE FUNCTION issue15389.lazyClock 'RETURN datetime() = datetime.transaction() AS same' LANGUAGE cypher");
    database.begin();
    try (final ResultSet result = database.command("opencypher", "RETURN issue15389.lazyClock() AS same")) {
      waitForTheClockToMove();
      assertThat(result.next().<Boolean>getProperty("same")).isTrue();
    } finally {
      database.rollback();
    }
  }

  // Regression: #15389
  /** The statements a nested transaction ran stay statements of the outer one once it ends: the next one reads its own clock. */
  @Test
  void theStatementsOfAnEndedNestedTransactionStillCount() throws InterruptedException {
    database.begin();
    try {
      database.begin();
      final Object first = row("RETURN datetime() AS v").getProperty("v");
      database.rollback();
      waitForTheClockToMove();
      final Result second = row("RETURN datetime() AS v, datetime.transaction() AS tx");
      assertThat(second.<Object>getProperty("tx")).isEqualTo(first);
      assertThat(second.<Object>getProperty("v")).isNotEqualTo(first);
    } finally {
      database.rollback();
    }
  }

  // Regression: #15389
  /**
   * A transaction an after-commit callback of the nested transaction opens and ends does not take the nested transaction's statements
   * away from the outer one.
   */
  @Test
  void anAfterCommitCallbackTransactionDoesNotResetTheStatementsOfTheNestedOne() throws InterruptedException {
    database.begin();
    try {
      database.begin();
      final Object first = row("RETURN datetime() AS v").getProperty("v");
      ((DatabaseInternal) database).getTransaction().addAfterCommitCallback(() -> {
        database.begin();
        database.commit();
      });
      database.commit();
      waitForTheClockToMove();
      final Result second = row("RETURN datetime() AS v, datetime.transaction() AS tx");
      assertThat(second.<Object>getProperty("tx")).isEqualTo(first);
      assertThat(second.<Object>getProperty("v")).isNotEqualTo(first);
    } finally {
      database.rollback();
    }
  }

  // Regression: #15389
  /** A statement of the outer transaction counts for a transaction nested in it: the nested one's first statement is not the first. */
  @Test
  void aNestedTransactionAfterAStatementOfTheOuterOneReadsItsOwnClock() throws InterruptedException {
    database.begin();
    try {
      final Object outer = row("RETURN datetime() AS v").getProperty("v");
      waitForTheClockToMove();
      database.begin();
      try {
        final Result nested = row("RETURN datetime() AS v, datetime.transaction() AS tx");
        assertThat(nested.<Object>getProperty("tx")).isEqualTo(outer);
        assertThat(nested.<Object>getProperty("v")).isNotEqualTo(outer);
      } finally {
        database.rollback();
      }
    } finally {
      database.rollback();
    }
  }

  // Regression: #15389
  /** The transaction clock is fixed when the transaction begins, so a statement run later in it never moves it. */
  @Test
  void theTransactionClockIsTheBeginOfTheTransaction() throws InterruptedException {
    final long before = System.currentTimeMillis();
    database.begin();
    waitForTheClockToMove();
    final long first = row("RETURN datetime.transaction().epochMillis AS v").<Number>getProperty("v").longValue();
    final long statement = row("RETURN datetime().epochMillis AS v").<Number>getProperty("v").longValue();
    database.rollback();

    assertThat(first).isGreaterThanOrEqualTo(before);
    assertThat(statement).isGreaterThan(first);
  }

  // Regression: #15230
  @Test
  void theClockOfTheFirstStatementOfANewTransactionIsItsOwn() throws InterruptedException {
    database.begin();
    final Object first = row("RETURN datetime() AS v").getProperty("v");
    database.commit();

    waitForTheClockToMove();
    database.begin();
    final Object second = row("RETURN datetime() AS v").getProperty("v");
    waitForTheClockToMove();
    final Object transaction = row("RETURN datetime.transaction() AS v").getProperty("v");
    database.rollback();

    assertThat(second).isNotEqualTo(first);
    assertThat(transaction).isEqualTo(second);
  }

  // Regression: #15230
  @Test
  void aStatementWithoutATransactionStaysItsOwnClock() throws InterruptedException {
    final Object first = row("RETURN datetime() AS v").getProperty("v");
    waitForTheClockToMove();
    final Result second = row("RETURN datetime.transaction() AS tx, datetime() AS s");

    assertThat(second.<Object>getProperty("tx")).isNotEqualTo(first);
    assertThat(second.<Object>getProperty("tx")).isEqualTo(second.getProperty("s"));
  }

  private String text(final String query) {
    final List<String> values = columns(query, "v");
    assertThat(values).hasSize(1);
    return values.getFirst();
  }

  /**
   * The values of the given columns of the only row of the statement.
   */
  private List<String> columns(final String query, final String... names) {
    final List<String> values = new ArrayList<>();
    try (final ResultSet rs = database.command("opencypher", query)) {
      rs.forEachRemaining(r -> {
        for (final String name : names) {
          final Object value = r.getProperty(name);
          values.add(value == null ? null : value.toString());
        }
      });
    }
    return values;
  }

  private Result row(final String query) {
    try (final ResultSet result = database.command("opencypher", query)) {
      return result.next();
    }
  }

  /**
   * Waits until the JVM clock is well past the instant the last statement read, so a statement clock read now is a different one.
   * The bound only stops a broken clock from hanging the run.
   */
  private static void waitForTheClockToMove() throws InterruptedException {
    final long moved = System.currentTimeMillis() + 3;
    final long giveUpAt = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
    while (System.currentTimeMillis() < moved && System.nanoTime() < giveUpAt)
      Thread.sleep(1);
  }
}
