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

import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #15230: the transaction clock ({@code datetime.transaction()}) is the instant of the FIRST statement of the transaction that
 * read a clock, not the instant of the first statement that asked for the transaction clock itself. A statement that read only the
 * statement clock ({@code datetime()}, {@code datetime.statement()}) used to leave the transaction unpinned, so a later
 * {@code datetime.transaction()} answered a later instant than that statement, and a window such as
 * {@code WHERE e.at >= datetime.transaction()} missed the rows the transaction had already written. In Neo4j the transaction clock
 * is never later than the statement clock of any statement of the transaction.
 * <p>
 * The tests never assert on elapsed time: they wait until the JVM clock has moved past the previous statement, then assert on which
 * values are equal and in which order they are.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class CypherTransactionClockStartIssue15230Test extends TestHelper {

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

  @Test
  void aStatementThatReadNoClockDoesNotPinTheTransactionClock() throws InterruptedException {
    database.begin();
    database.command("opencypher", "CREATE (:Plain {n: 1})").close();
    waitForTheClockToMove();
    final Object second = row("RETURN datetime() AS v").getProperty("v");
    waitForTheClockToMove();
    final Object transaction = row("RETURN datetime.transaction() AS v").getProperty("v");
    database.rollback();

    assertThat(transaction).isEqualTo(second);
  }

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

  @Test
  void aStatementWithoutATransactionStaysItsOwnClock() throws InterruptedException {
    final Object first = row("RETURN datetime() AS v").getProperty("v");
    waitForTheClockToMove();
    final Result second = row("RETURN datetime.transaction() AS tx, datetime() AS s");

    assertThat(second.<Object>getProperty("tx")).isNotEqualTo(first);
    assertThat(second.<Object>getProperty("tx")).isEqualTo(second.getProperty("s"));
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
