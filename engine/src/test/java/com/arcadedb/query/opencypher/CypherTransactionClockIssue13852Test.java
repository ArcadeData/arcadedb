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
import com.arcadedb.exception.DuplicatedKeyException;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #13852: {@code datetime.transaction()}, {@code localdatetime.transaction()}, {@code time.transaction()},
 * {@code localtime.transaction()} and {@code date.transaction()} answer the instant pinned for the whole TRANSACTION, the same in
 * every statement of it until it commits or rolls back, as Neo4j answers them. They used to be aliases of the statement clock, so
 * two statements of one transaction got two values. {@code X()} and {@code X.statement()} keep moving from statement to statement.
 * <p>
 * The tests never assert on elapsed time: they wait until the JVM clock has moved past the first statement, then assert on which
 * values are equal and which differ.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class CypherTransactionClockIssue13852Test extends TestHelper {

  private static final String CLOCKS = "RETURN datetime.transaction() AS dt, localdatetime.transaction() AS ldt, time.transaction() AS t, "
      + "localtime.transaction() AS lt, date.transaction() AS d, datetime.transaction('Europe/Rome') AS rome, "
      + "datetime.transaction({timezone: 'Asia/Tokyo'}) AS tokyo, localtime.transaction('Asia/Tokyo') AS ltTokyo, datetime() AS s";

  private static final String[] PINNED = { "dt", "ldt", "t", "lt", "d", "rome", "tokyo", "ltTokyo" };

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
