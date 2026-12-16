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
package com.arcadedb.engine.timeseries;

import com.arcadedb.TestHelper;
import com.arcadedb.exception.CauseChain;
import com.arcadedb.exception.ErrorCategory;
import com.arcadedb.exception.InvalidArgumentException;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.serializer.JsonSerializer;
import com.arcadedb.serializer.json.JSONObject;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

/**
 * End-to-end SQL tests for TimeSeries INSERT and SELECT.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class TimeSeriesSQLTest extends TestHelper {

  @Test
  void insertAndSelectAll() {
    database.command("sql",
        "CREATE TIMESERIES TYPE SensorReading TIMESTAMP ts TAGS (sensor_id STRING) FIELDS (temperature DOUBLE)");

    database.transaction(() -> {
      database.command("sql",
          "INSERT INTO SensorReading SET ts = 1000, sensor_id = 'A', temperature = 22.5");
      database.command("sql",
          "INSERT INTO SensorReading SET ts = 2000, sensor_id = 'B', temperature = 23.1");
      database.command("sql",
          "INSERT INTO SensorReading SET ts = 3000, sensor_id = 'A', temperature = 21.8");
    });

    final ResultSet rs = database.query("sql", "SELECT FROM SensorReading");
    final List<Result> results = new ArrayList<>();
    while (rs.hasNext())
      results.add(rs.next());

    assertThat(results).hasSize(3);
  }

  @Test
  void selectWithBetween() {
    database.command("sql",
        "CREATE TIMESERIES TYPE TempData TIMESTAMP ts FIELDS (value DOUBLE)");

    database.transaction(() -> {
      database.command("sql", "INSERT INTO TempData SET ts = 1000, value = 10.0");
      database.command("sql", "INSERT INTO TempData SET ts = 2000, value = 20.0");
      database.command("sql", "INSERT INTO TempData SET ts = 3000, value = 30.0");
      database.command("sql", "INSERT INTO TempData SET ts = 4000, value = 40.0");
      database.command("sql", "INSERT INTO TempData SET ts = 5000, value = 50.0");
    });

    final ResultSet rs = database.query("sql", "SELECT FROM TempData WHERE ts BETWEEN 2000 AND 4000");
    final List<Result> results = new ArrayList<>();
    while (rs.hasNext())
      results.add(rs.next());

    assertThat(results).hasSize(3); // 2000, 3000, 4000
  }

  @Test
  void insertWithSET() {
    database.command("sql",
        "CREATE TIMESERIES TYPE DeviceMetrics TIMESTAMP ts TAGS (device STRING) FIELDS (cpu DOUBLE, mem LONG)");

    database.transaction(() ->
      database.command("sql",
          "INSERT INTO DeviceMetrics SET ts = 1000, device = 'server1', cpu = 75.5, mem = 8192"));

    final ResultSet rs = database.query("sql", "SELECT FROM DeviceMetrics");
    assertThat(rs.hasNext()).isTrue();
    final Result row = rs.next();
    assertThat((String) row.getProperty("device")).isEqualTo("server1");
    assertThat(((Number) row.getProperty("cpu")).doubleValue()).isEqualTo(75.5);
  }

  /**
   * Regression test for issue #4128: combining "=" and LIKE on a TAG column with OR
   * was returning 0 results because the time-series planner pushed down the equality
   * branch as if it were a global AND condition, dropping rows that should have matched
   * any of the LIKE branches.
   */
  @Test
  void selectTagsEqualityOrLikeCsv() {
    database.command("sql",
        "CREATE TIMESERIES TYPE TaggedMetric TIMESTAMP ts TAGS (tags STRING) FIELDS (value DOUBLE)");

    database.transaction(() -> {
      database.command("sql", "INSERT INTO TaggedMetric SET ts = 1000, tags = 'CI', value = 1.0");
      database.command("sql", "INSERT INTO TaggedMetric SET ts = 2000, tags = 'CI,slow', value = 2.0");
      database.command("sql", "INSERT INTO TaggedMetric SET ts = 3000, tags = '1m,CI,fast', value = 3.0");
      database.command("sql", "INSERT INTO TaggedMetric SET ts = 4000, tags = 'fast,CI', value = 4.0");
      database.command("sql", "INSERT INTO TaggedMetric SET ts = 5000, tags = 'other', value = 5.0");
    });

    // Mixing = and LIKE in OR must return all 4 rows tagged with CI in any position.
    final ResultSet rs = database.query("sql",
        """
        SELECT FROM TaggedMetric WHERE ts BETWEEN 0 AND 10000 AND (\
        tags = 'CI' OR tags LIKE 'CI,%' OR tags LIKE '%,CI' OR tags LIKE '%,CI,%')""");
    final List<Result> results = new ArrayList<>();
    while (rs.hasNext())
      results.add(rs.next());

    assertThat(results).hasSize(4);

    // Only-LIKE form (the workaround in the bug report) should also return 4 rows.
    final ResultSet rs2 = database.query("sql",
        """
        SELECT FROM TaggedMetric WHERE ts BETWEEN 0 AND 10000 AND (\
        tags LIKE 'CI' OR tags LIKE 'CI,%' OR tags LIKE '%,CI' OR tags LIKE '%,CI,%')""");
    final List<Result> results2 = new ArrayList<>();
    while (rs2.hasNext())
      results2.add(rs2.next());

    assertThat(results2).hasSize(4);
  }

  /**
   * Push-down sanity: when the WHERE has a single equality on a tag, the engine
   * still uses the optimized tag filter and returns the correct row.
   */
  @Test
  void selectSingleTagEqualityPushDown() {
    database.command("sql",
        "CREATE TIMESERIES TYPE PushDownMetric TIMESTAMP ts TAGS (host STRING) FIELDS (value DOUBLE)");

    database.transaction(() -> {
      database.command("sql", "INSERT INTO PushDownMetric SET ts = 1000, host = 'h1', value = 1.0");
      database.command("sql", "INSERT INTO PushDownMetric SET ts = 2000, host = 'h2', value = 2.0");
      database.command("sql", "INSERT INTO PushDownMetric SET ts = 3000, host = 'h1', value = 3.0");
    });

    final ResultSet rs = database.query("sql",
        "SELECT FROM PushDownMetric WHERE ts BETWEEN 0 AND 10000 AND host = 'h1'");
    final List<Result> results = new ArrayList<>();
    while (rs.hasNext())
      results.add(rs.next());

    assertThat(results).hasSize(2);
  }

  /**
   * Push-down for OR of equalities on the same tag column: must return the union.
   */
  @Test
  void selectTagOrEqualitiesPushDown() {
    database.command("sql",
        "CREATE TIMESERIES TYPE OrEqMetric TIMESTAMP ts TAGS (host STRING) FIELDS (value DOUBLE)");

    database.transaction(() -> {
      database.command("sql", "INSERT INTO OrEqMetric SET ts = 1000, host = 'h1', value = 1.0");
      database.command("sql", "INSERT INTO OrEqMetric SET ts = 2000, host = 'h2', value = 2.0");
      database.command("sql", "INSERT INTO OrEqMetric SET ts = 3000, host = 'h3', value = 3.0");
      database.command("sql", "INSERT INTO OrEqMetric SET ts = 4000, host = 'h1', value = 4.0");
    });

    final ResultSet rs = database.query("sql",
        "SELECT FROM OrEqMetric WHERE ts BETWEEN 0 AND 10000 AND (host = 'h1' OR host = 'h2')");
    final List<Result> results = new ArrayList<>();
    while (rs.hasNext())
      results.add(rs.next());

    assertThat(results).hasSize(3);
  }

  @Test
  void timeBucketFunction() {
    database.command("sql",
        "CREATE TIMESERIES TYPE HourlyMetrics TIMESTAMP ts FIELDS (value DOUBLE)");

    database.transaction(() -> {
      // Insert samples at different times within the same hour bucket (3600000ms = 1 hour)
      database.command("sql", "INSERT INTO HourlyMetrics SET ts = 3600000, value = 10.0");
      database.command("sql", "INSERT INTO HourlyMetrics SET ts = 3601000, value = 20.0");
      database.command("sql", "INSERT INTO HourlyMetrics SET ts = 3602000, value = 30.0");
    });

    // Query using time_bucket function - this is a standard SQL function call
    final ResultSet rs = database.query("sql",
        "SELECT ts.timeBucket('1h', ts) AS hour, avg(value) AS avg_val FROM HourlyMetrics GROUP BY hour");
    final List<Result> results = new ArrayList<>();
    while (rs.hasNext())
      results.add(rs.next());

    assertThat(results).hasSize(1); // All in same hour bucket
    assertThat(((Number) results.get(0).getProperty("avg_val")).doubleValue()).isEqualTo(20.0);
  }

  /**
   * Regression test for issue #4385: querying a TIMESERIES type returned the TIMESTAMP column
   * truncated to a date (e.g. "2026-05-28") instead of the full date-time. The TIMESTAMP was
   * exposed to SQL as a {@code java.util.Date}, which the result JSON serializer formats with the
   * date-only pattern. It must be exposed as a {@code LocalDateTime} so the date-time pattern (and
   * its sub-second precision) is preserved.
   */
  @Test
  void selectTimestampKeepsTimeComponent() {
    database.command("sql",
        "CREATE TIMESERIES TYPE SensorReading TIMESTAMP ts TAGS (deviceId STRING) FIELDS (measureValue DOUBLE)");

    // 1779950766233 ms = 2026-05-28T06:46:06.233Z, the same instant as the issue's nanosecond sample.
    final long tsMillis = 1779950766233L;

    database.transaction(() -> database.command("sql",
        "INSERT INTO SensorReading SET ts = " + tsMillis + ", deviceId = 'd123', measureValue = 4.985"));

    final ResultSet rs = database.query("sql", "SELECT FROM SensorReading");
    assertThat(rs.hasNext()).isTrue();
    final Result row = rs.next();

    // The in-memory value must be a temporal, not a java.util.Date.
    final Object tsValue = row.getProperty("ts");
    assertThat(tsValue).isInstanceOf(LocalDateTime.class);
    assertThat((LocalDateTime) tsValue)
        .isEqualTo(LocalDateTime.ofInstant(Instant.ofEpochMilli(tsMillis), ZoneOffset.UTC));

    // The serialized JSON (what the HTTP endpoint returns) must keep the time component.
    final JSONObject json = new JsonSerializer(database).serializeResult(database, row);
    final String tsAsString = json.get("ts").toString();
    assertThat(tsAsString).contains("2026-05-28").contains("06:46:06");
  }

  /**
   * Regression test for issue #7610: {@code SELECT host, ts.timeBucket('1h', ts) AS h, avg(value) FROM
   * ... GROUP BY host, h} - two grouping keys - does not qualify for the single-key TS aggregate
   * pushdown (#4385), which already exposes the bucket as a {@code LocalDateTime}. It falls back to
   * the generic {@code ts.timeBucket()} SQL function, which returned a raw {@code java.util.Date}.
   * {@code serializeResult()} formats a {@code java.util.Date} with the schema's DATE-only pattern
   * (it cannot tell a genuine DATE column from a computed instant), so every bucket inside one
   * calendar day collapsed onto the same string over HTTP/JSON even though the engine grouped the
   * rows correctly. Fixed by making {@code ts.timeBucket()} return a {@code LocalDateTime}, like the
   * pushdown path already does.
   */
  @Test
  void timeBucketTwoGroupingKeysKeepsTimeComponent() {
    database.command("sql",
        "CREATE TIMESERIES TYPE MultiHostMetrics TIMESTAMP ts TAGS (host STRING) FIELDS (value DOUBLE)");

    final long baseMs = 1767225600000L; // 2026-01-01T00:00:00Z
    database.transaction(() -> {
      for (int hour = 0; hour < 5; hour++)
        for (final String host : new String[] { "h1", "h2" })
          database.command("sql", "INSERT INTO MultiHostMetrics SET ts = " + (baseMs + hour * 3_600_000L)
              + ", host = '" + host + "', value = " + hour + ".0");
    });

    try (final ResultSet rs = database.query("sql",
        "SELECT host, ts.timeBucket('1h', ts) AS h, avg(value) AS v FROM MultiHostMetrics "
            + "GROUP BY host, h ORDER BY host, h")) {
      final List<Result> results = new ArrayList<>();
      while (rs.hasNext())
        results.add(rs.next());

      assertThat(results).hasSize(10); // 2 hosts x 5 hourly buckets

      // The bucket value must be a temporal, not a raw java.util.Date: matches the single-key
      // pushdown path's type (#4385) and keeps it out of JSONObject's ambiguous Date branch.
      final Object h = results.get(0).getProperty("h");
      assertThat(h).isInstanceOf(LocalDateTime.class);

      final JsonSerializer serializer = new JsonSerializer(database);
      final Set<String> distinctBuckets = new HashSet<>();
      for (final Result row : results)
        distinctBuckets.add(serializer.serializeResult(database, row).getString("h"));

      assertThat(distinctBuckets).hasSize(5); // one string per hourly bucket, not one per day
    }
  }

  /*
   * A statement over a TIMESERIES type that the caller's input refuses is a client error. Each of these answered HTTP 500
   * as a plain command failure, an unknown column type as a raw {@link NullPointerException}.
   */

  // Regression: #14123
  @Test
  void statementsTheCallersInputRefusesAreClientErrorsWithTheirMessage() {
    database.command("sql", "CREATE TIMESERIES TYPE T1 TIMESTAMP ts FIELDS (a DOUBLE) TAGS (h STRING)").close();
    database.transaction(() -> database.command("sql", "INSERT INTO T1 SET ts = 1000, a = 1.5, h = 'x'").close());
    database.command("sql", "CREATE DOCUMENT TYPE D1").close();
    database.command("sql", "CREATE PROPERTY D1.k STRING").close();
    database.command("sql", "CREATE INDEX ON D1 (k) NOTUNIQUE").close();
    final String indexName = database.getSchema().getType("D1").getAllIndexes(false).iterator().next().getName();

    final String[][] refusals = {
        { "CREATE TIMESERIES TYPE T2 TIMESTAMP ts FIELDS (a BOGUS)", "Unknown type 'BOGUS' for the column 'a'" },
        { "CREATE TIMESERIES TYPE T3 TIMESTAMP ts FIELDS (a DOUBLE) TAGS (h BOGUS)", "Unknown type 'BOGUS' for the column 'h'" },
        { "CREATE TIMESERIES TYPE T4 TIMESTAMP ts FIELDS (a BOGUS)", "Supported types: BOOLEAN, BYTE, SHORT, INTEGER, LONG" },
        { "CREATE TIMESERIES TYPE T5 TIMESTAMP ts FIELDS (a DOUBLE CODEC BOGUS)", "unknown codec 'BOGUS'" },
        { "INSERT INTO T1 SET ts = 2000, a = 'not a number'", "Cannot convert a value of type String to the DOUBLE column 'a'" },
        { "INSERT INTO T1 SET a = 1", "Cannot convert to timestamp" },
        { "INSERT INTO T1 SET ts = null, a = 1", "Cannot convert to timestamp" },
        { "INSERT INTO T1 SET ts = 11, zz = 1", "not a declared column" },
        { "UPDATE T1 SET a = 5", "cannot be updated once written" },
        { "DELETE FROM T1 WHERE a > 5", "Cannot DELETE from the TIMESERIES type 'T1'" },
        { "DELETE FROM T1 LIMIT 5", "Cannot apply a LIMIT to a DELETE" },
        { "DELETE FROM T1 RETURN BEFORE", "Cannot apply a RETURN BEFORE" },
        { "DELETE FROM (SELECT FROM T1)", "not a record" },
        { "SELECT FROM T1 WHERE ts > 'x'", "Cannot parse timestamp: 'x'" },
        { "SELECT FROM T1 WHERE ts BETWEEN 1 AND 'x'", "Cannot parse timestamp: 'x'" },
        { "DELETE FROM INDEX:`" + indexName + "` WHERE key = 'x' LIMIT 1", "Cannot apply a LIMIT on a delete from index" },
        { "DELETE FROM INDEX:`" + indexName + "` RETURN BEFORE WHERE key = 'x'", "Cannot apply a RETURN BEFORE" } };

    for (final String[] refusal : refusals) {
      final Throwable error = catchThrowable(() -> database.transaction(() -> database.command("sql", refusal[0]).close()));

      assertThat(error).as(refusal[0]).isNotNull();
      assertThat(error).as(refusal[0]).hasMessageContaining(refusal[1]);
      assertThat(error).as(refusal[0]).isNotInstanceOf(NullPointerException.class);
      assertThat(ErrorCategory.of(error)).as(refusal[0]).isEqualTo(ErrorCategory.VALIDATION);
      // classified by the refusal itself, not by whatever its cause happens to be
      assertThat(CauseChain.find(error, InvalidArgumentException.class)).as(refusal[0]).isNotNull();
    }

    // none of them touched the samples or left a type behind
    assertThat(database.getSchema().existsType("T2")).isFalse();
    assertThat(database.getSchema().existsType("T3")).isFalse();
    assertThat(database.getSchema().existsType("T4")).isFalse();
    assertThat(database.getSchema().existsType("T5")).isFalse();
    assertThat(database.query("sql", "SELECT count() AS c FROM T1").next().<Long>getProperty("c")).isEqualTo(1L);
  }
}
