/*
 * Copyright 2021-present Arcade Data Ltd (info@arcadedata.com)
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
package com.arcadedb.query.opencypher.functions;

import com.arcadedb.TestHelper;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.TimeZone;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #13853: {@code datetime.realtime()}, {@code localdatetime.realtime()}, {@code time.realtime()} and
 * {@code localtime.realtime()} answered the instant frozen for the statement, the value {@code X.statement()} and
 * {@code X()} answer, where Neo4j reads the wall clock at the moment each call is evaluated ("the current wall-clock time
 * even if we are within a transaction/statement"). {@code X.statement()} and {@code X()} stay pinned.
 * <p>
 * Nothing here asserts on elapsed time: one statement evaluates the function over a scan of 20,000 rows, which spans many clock
 * ticks, so the number of distinct values is 1 for a pinned clock and many for a clock read per call.
 */
class OpenCypherRealtimeClockIssue13853Test extends TestHelper {

  private static final String[] TYPES = { "datetime", "localdatetime", "time", "localtime" };

  /** A realtime clock moves inside one statement. */
  @Test
  void aRealtimeClockMovesWithinOneStatement() {
    for (final String type : TYPES)
      assertThat(distinctValues(type + ".realtime()")).as(type + ".realtime()").isGreaterThan(1L);
  }

  /** The timezone forms of the realtime functions read the wall clock too, not the statement clock converted. */
  @Test
  void theTimezoneFormsOfARealtimeClockMoveWithinOneStatement() {
    for (final String type : TYPES) {
      assertThat(distinctValues(type + ".realtime('Europe/Berlin')")).as(type + ".realtime(zone name)").isGreaterThan(1L);
      assertThat(distinctValues(type + ".realtime({timezone: '+05:30'})")).as(type + ".realtime(map)").isGreaterThan(1L);
    }
  }

  /** The statement and transaction clocks, and the bare constructors, stay pinned for the whole statement. */
  @Test
  void theStatementClockStaysPinned() {
    for (final String type : TYPES) {
      assertThat(distinctValues(type + ".statement()")).as(type + ".statement()").isEqualTo(1L);
      assertThat(distinctValues(type + ".transaction()")).as(type + ".transaction()").isEqualTo(1L);
      assertThat(distinctValues(type + "()")).as(type + "()").isEqualTo(1L);
      assertThat(distinctValues(type + ".statement('Europe/Berlin')")).as(type + ".statement(zone name)").isEqualTo(1L);
    }
    // A day lasts longer than any scan, so date.realtime() reads as one value: two only if the scan straddles midnight
    assertThat(distinctValues("date.realtime()")).as("date.realtime()").isBetween(1L, 2L);
  }

  /**
   * The realtime clock reads the same zone as the statement clock. It used to read UTC while {@code X()} reads the JVM's
   * default zone, so on a host away from UTC {@code localdatetime.realtime()} was off from {@code localdatetime()} by the
   * zone offset and {@code datetime.realtime()} carried another zone than {@code datetime()}. The bound below separates
   * "the same clock read twice" from a zone offset of 10 hours or more, it is no latency bound.
   */
  @Test
  void theRealtimeClockReadsTheZoneOfTheStatementClock() {
    final TimeZone defaultZone = TimeZone.getDefault();
    try {
      for (final String zone : new String[] { "Pacific/Kiritimati", "Pacific/Pago_Pago" }) {
        TimeZone.setDefault(TimeZone.getTimeZone(zone));
        final ResultSet result = database.command("opencypher", """
            RETURN datetime.realtime().timezone AS realtimeZone, datetime().timezone AS statementZone,
                   abs(duration.inSeconds(localdatetime(), localdatetime.realtime()).seconds) AS localGap""");
        assertThat(result.hasNext()).isTrue();
        final Result row = result.next();
        assertThat(row.<String>getProperty("realtimeZone")).as(zone).isEqualTo(row.<String>getProperty("statementZone"));
        assertThat(row.<Number>getProperty("localGap").longValue()).as(zone).isLessThan(3600L);
      }
    } finally {
      TimeZone.setDefault(defaultZone);
    }
  }

  /** The realtime value has the type, zone and shape of the constructor it belongs to. */
  @Test
  void aRealtimeValueIsOfItsConstructorsType() {
    final ResultSet result = database.command("opencypher", """
        RETURN valueType(datetime.realtime()) AS dt, valueType(localdatetime.realtime()) AS ldt,
               valueType(time.realtime()) AS t, valueType(localtime.realtime()) AS lt, valueType(date.realtime()) AS d,
               datetime.realtime('Europe/Berlin').timezone AS berlin, datetime.realtime({timezone: '+05:30'}).offset AS offset,
               time.realtime('+01:00').offset AS timeOffset""");
    assertThat(result.hasNext()).isTrue();
    final Result row = result.next();
    assertThat(row.<String>getProperty("dt")).startsWith("ZONED DATETIME");
    assertThat(row.<String>getProperty("ldt")).startsWith("LOCAL DATETIME");
    assertThat(row.<String>getProperty("t")).startsWith("ZONED TIME");
    assertThat(row.<String>getProperty("lt")).startsWith("LOCAL TIME");
    assertThat(row.<String>getProperty("d")).startsWith("DATE");
    assertThat(row.<String>getProperty("berlin")).isEqualTo("Europe/Berlin");
    assertThat(row.<String>getProperty("offset")).isEqualTo("+05:30");
    assertThat(row.<String>getProperty("timeOffset")).isEqualTo("+01:00");
  }

  /** The two clocks are independent: a realtime read does not disturb the statement value of the same statement. */
  @Test
  void aRealtimeReadDoesNotUnpinTheStatementClock() {
    final ResultSet result = database.command("opencypher", """
        WITH datetime() AS before
        UNWIND range(1, 20000) AS i
        WITH before, datetime.realtime() AS r, datetime() AS during
        RETURN count(DISTINCT during) AS distinctDuring, count(DISTINCT r) AS distinctRealtime,
               all(x IN collect(during) WHERE x = before) AS allEqualBefore""");
    assertThat(result.hasNext()).isTrue();
    final Result row = result.next();
    assertThat(row.<Number>getProperty("distinctDuring").longValue()).isEqualTo(1L);
    assertThat(row.<Number>getProperty("distinctRealtime").longValue()).isGreaterThan(1L);
    assertThat(row.<Boolean>getProperty("allEqualBefore")).isTrue();
  }

  private long distinctValues(final String function) {
    final ResultSet result = database.command("opencypher",
        "UNWIND range(1, 20000) AS i WITH " + function + " AS d RETURN count(DISTINCT d) AS n");
    assertThat(result.hasNext()).isTrue();
    return result.next().<Number>getProperty("n").longValue();
  }
}
