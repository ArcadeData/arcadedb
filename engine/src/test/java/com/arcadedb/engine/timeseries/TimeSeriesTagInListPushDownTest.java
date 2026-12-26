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
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.Year;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Date;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Random;
import java.util.TreeMap;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

/**
 * {@code tag IN [...]} is given to the time series engine as {@code tag = 'a' OR tag = 'b'} is, and answers as the same WHERE does when
 * nothing of it is given to the engine.
 */
class TimeSeriesTagInListPushDownTest extends TestHelper {
  /** The tags, and the texts of values of each. No row has the last one. */
  private static final Map<String, List<String>> TAGS   = new TreeMap<>(Map.of(//
      "host", List.of("'a'", "'b'", "'c'", "'1'", "''", "'true'", "'nosuch'"),//
      "rack", List.of("1", "2", "3", "-9007199254740993", "77"),//
      "slot", List.of("1", "2", "3", "2147483647"),//
      "live", List.of("true", "false"),//
      "load", List.of("0.5", "1.5", "2.0", "1.0E300"),//
      "day", List.of("'2026-01-01'", "'2026-01-02'", "'2026-01-03'"),//
      "born", List.of("'2026-01-01 00:00:00'", "'2026-01-02 10:20:30'", "'2026-01-03 00:00:00'"),//
      "fine", List.of("'2026-01-02 10:20:30.123456'", "'2026-01-02 10:20:30.123000'", "'2026-01-02 10:20:30'", "'2026-01-02 00:00:00'"),//
      "coarse", List.of("'2026-01-02 10:20:30'", "'2026-01-02 00:00:00'", "'2026-01-02 10:20:31'")));
  /** Values for a tag of another type. */
  private static final List<String>              OTHERS = List.of("1", "'1'", "'2.0'", "2.0", "0", "0.0", "true", "'true'", "'x'", "3000000000", "NULL",
      "'2026-01-02'", "'2026-01-02 00:00:00'", "'2026-01-02 10:20:30.123'", "'2026-01-02 10:20:30.500'", "1767225600000");
  /** Where the engine gets nothing: the second branch, which no row meets, names no tag. */
  private static final String                    OFF    = "(%s OR w < 0)";

  private final Random random = new Random(4304);
  /** The statements that found something, so that a test cannot pass on empty answers. */
  private int          answered;

  private void load(final int from, final int to) {
    database.transaction(() -> {
      for (int i = from; i < to; i++) {
        final StringBuilder sql = new StringBuilder("INSERT INTO T SET ts = " + i * 1000L + ", v = " + i % 13 + ".25, w = " + i % 7);
        for (final Map.Entry<String, List<String>> tag : TAGS.entrySet())
          if (random.nextInt(5) > 0)
            sql.append(", ").append(tag.getKey()).append(" = ").append(pick(tag.getValue().subList(0, tag.getValue().size() - 1)));
        database.command("sql", sql.toString());
      }
    });
  }

  private void forEachState(final Runnable check) {
    database.command("sql", "CREATE TIMESERIES TYPE T TIMESTAMP ts TAGS (host STRING, rack LONG, slot INTEGER, live BOOLEAN, load DOUBLE, day DATE,"
        + " born DATETIME, fine DATETIME_MICROS, coarse DATETIME_SECOND) FIELDS (v DOUBLE, w LONG) SHARDS 2");
    load(0, 300);
    check.run();
    database.command("sql", "COMPACT TIMESERIES TYPE T");
    check.run();
    load(300, 400);
    check.run();
  }

  private <T> T pick(final List<T> values) {
    return values.get(random.nextInt(values.size()));
  }

  private String pickTag() {
    return pick(TAGS.keySet().stream().sorted().toList());
  }

  private static List<String> queries(final String where) {
    return List.of("SELECT ts, host, rack, slot, live, load, day, born, fine, coarse, v, w FROM T WHERE " + where,//
        "SELECT ts, v FROM T WHERE " + where + " ORDER BY ts DESC LIMIT 5",//
        "SELECT ts, v FROM T WHERE " + where + " ORDER BY ts LIMIT 5",//
        "SELECT ts.last(v, ts) AS l FROM T WHERE " + where,//
        "SELECT count(*) AS c, sum(v) AS s, max(w) AS m FROM T WHERE " + where,//
        "SELECT ts.timeBucket('60s', ts) AS b, count(*) AS c, sum(v) AS s FROM T WHERE " + where + " GROUP BY b",//
        "SELECT host, count(*) AS c, min(v) AS s FROM T WHERE " + where + " GROUP BY host");
  }

  private List<String> rows(final String sql, final Map<String, Object> parameters) {
    final List<String> out = new ArrayList<>();
    try (final ResultSet rs = database.query("sql", sql, parameters)) {
      while (rs.hasNext()) {
        final Result row = rs.next();
        final TreeMap<String, String> sorted = new TreeMap<>();
        for (final String name : row.getPropertyNames()) {
          final Object value = row.getProperty(name);
          // a sum is a Double from the engine, and has the type of the column elsewhere
          sorted.put(name, value instanceof Number number ? String.format(Locale.ROOT, "%.4f", number.doubleValue()) : String.valueOf(value));
        }
        out.add(sorted.toString());
      }
    }
    out.sort(null);
    return out;
  }

  private void assertSameAsOff(final String where, final String rest, final Map<String, Object> parameters) {
    final List<String> on = queries(where + rest);
    final List<String> off = queries(OFF.formatted(where) + rest);
    for (int i = 0; i < on.size(); i++) {
      final List<String> expected = rows(off.get(i), parameters);
      assertThat(rows(on.get(i), parameters)).as(on.get(i) + " " + parameters).isEqualTo(expected);
      answered += expected.isEmpty() ? 0 : 1;
    }
  }

  private String plan(final String sql, final Object... parameters) {
    try (final ResultSet rs = database.query("sql", sql, parameters)) {
      return rs.getExecutionPlan().orElseThrow().prettyPrint(0, 2);
    }
  }

  private List<String> list(final String tag, final boolean onlyOfItsType) {
    final List<String> values = new ArrayList<>();
    for (int i = random.nextInt(4); i >= 0; i--)
      values.add(!onlyOfItsType && random.nextInt(6) == 0 ? pick(OTHERS) : pick(TAGS.get(tag)));
    return values;
  }

  @Test
  @Tag("slow")
  void aListAnswersAsTheEqualitiesAndAsWithoutPushDown() {
    forEachState(() -> {
      for (int i = 0; i < 40; i++) {
        final String tag = pickTag();
        final List<String> values = list(tag, true);
        final String in = tag + " IN [" + String.join(", ", values) + "]";
        final String or = "(" + values.stream().map(value -> tag + " = " + value).collect(Collectors.joining(" OR ")) + ")";
        final String rest = random.nextBoolean() ? "" : " AND ts >= 20000 AND ts < 350000";
        assertSameAsOff(in, rest, Map.of());
        final List<String> one = queries(in + rest);
        final List<String> two = queries(or + rest);
        for (int q = 0; q < one.size(); q++)
          assertThat(rows(one.get(q), Map.of())).as(one.get(q)).isEqualTo(rows(two.get(q), Map.of()));
      }
    });
    assertThat(answered).isGreaterThan(400);
  }

  @Test
  @Tag("slow")
  void combinedConditionsAndListsOfOtherTypesKeepTheirAnswers() {
    forEachState(() -> {
      for (int i = 0; i < 80; i++) {
        final StringBuilder where = new StringBuilder();
        for (int block = random.nextInt(3); block >= 0; block--) {
          for (int term = random.nextInt(3); term >= 0; term--) {
            final String tag = random.nextBoolean() ? "host" : pickTag();
            where.append(tag);
            if (random.nextInt(4) == 0)
              where.append(" = ").append(pick(TAGS.get(tag)));
            else
              where.append(random.nextInt(6) == 0 ? " NOT IN [" : " IN [")
                  .append(random.nextInt(12) == 0 ? "" : String.join(", ", list(tag, false))).append("]");
            where.append(term > 0 ? " AND " : "");
          }
          where.append(block > 0 ? " OR " : "");
        }
        assertSameAsOff("(" + where + ")", random.nextBoolean() ? "" : " AND ts >= 20000 AND v > 1", Map.of());
      }
    });
    assertThat(answered).isGreaterThan(800);
  }

  @Test
  @Tag("slow")
  void parametersAndSubQueriesKeepTheirAnswers() {
    database.command("sql", "CREATE DOCUMENT TYPE H");
    database.transaction(() -> database.command("sql", "INSERT INTO H SET host = 'b'"));
    final List<Object> lists = new ArrayList<>(List.of(List.of("a", "b"), List.of(), List.of(1, "a"), new LinkedHashSet<>(List.of("a", 1)), "a", 1,
        List.of(1L, 2), new LinkedHashSet<>(List.of(1, 2)), new LinkedHashSet<>(List.of(1L, 2L)), List.of(0.5, 2.0), List.of(0.5F, 2), List.of(true),
        new Object[] { "a", 1L }, List.of(LocalDate.of(2026, 1, 2)), List.of(LocalDateTime.of(2026, 1, 2, 10, 20, 30)),
        List.of(LocalDateTime.of(2026, 1, 2, 10, 20, 30, 123_456_000)),
        List.of(new Date(1_767_349_230_000L)), List.of(new Date(1_767_349_230_123L)),
        List.of("2026-01-02 10:20:30.123"), List.of("2026-01-02 10:20:30.123456789"), List.of(LocalDateTime.of(2026, 1, 2, 10, 20, 30, 123_000_000)),
        List.of(new Date(1_767_225_600_000L)), List.of(LocalTime.of(10, 0)), List.of(Year.of(2026)), List.of(Instant.ofEpochMilli(1_767_349_230_000L)),
        List.of(LocalDateTime.of(2026, 1, 2, 10, 20, 30).atZone(ZoneOffset.UTC)),
        Map.of("a", 1), List.of(List.of("a"))));
    lists.add(Arrays.asList("a", null));
    forEachState(() -> {
      for (final String tag : TAGS.keySet()) {
        for (final Object list : lists)
          assertSameAsOff(tag + " IN :list", "", Map.of("list", list));
        assertSameAsOff(tag + " IN (SELECT host FROM H)", "", Map.of());
        assertSameAsOff(tag + " IN [:one, 'b']", "", Map.of("one", "a"));
        assertSameAsOff(tag + " IN [host, 'b']", "", Map.of());
      }
    });
  }

  @Test
  void thePlanOfAListIsThePlanOfTheEqualities() {
    database.command("sql", "CREATE TIMESERIES TYPE T TIMESTAMP ts TAGS (host STRING, rack LONG, day DATE) FIELDS (v DOUBLE)");
    final String grouped = "SELECT ts.timeBucket('60s', ts) AS b, max(v) AS m FROM T WHERE %s AND ts >= 0 AND ts < 3600000 GROUP BY b";
    final String rows = "SELECT ts, v FROM T WHERE %s AND ts >= 0 AND ts < 3600000";
    final String in = "host IN ['a', 'b']";
    final String or = "(host = 'a' OR host = 'b')";
    assertThat(plan(grouped.formatted(in))).contains("AGGREGATE FROM TIMESERIES").contains("host IN ['a', 'b']").isEqualTo(plan(grouped.formatted(or)));
    assertThat(plan(grouped.formatted("(host IN ['a'] OR host IN ['b'])"))).isEqualTo(plan(grouped.formatted(or)));
    // the list is exact, so no filter runs above the scan, as for one equality
    assertThat(plan(rows.formatted(in))).contains("host IN ['a', 'b']").doesNotContain("FILTER");
    assertThat(plan(rows.formatted(or))).contains("host IN ['a', 'b']").contains("FILTER");
    assertThat(plan(grouped.formatted("host IN ['a', 'b'] AND host IN ['b', 'c'] AND v > 1"))).contains("host = 'b'").contains("FILTER");
    assertThat(plan(grouped.formatted("host IN ?"), (Object) List.of("a", "b"))).contains("host IN ['a', 'b']");
    assertThat(plan(grouped.formatted("rack IN [1, 2]"))).contains("AGGREGATE FROM TIMESERIES").contains("rack IN [1, 2]");
    assertThat(plan(grouped.formatted("day IN ['2026-01-01']"))).contains("AGGREGATE FROM TIMESERIES").contains("day = ");

    for (final String condition : List.of("host NOT IN ['a', 'b']", "host IN ['a', NULL]", "host IN []", "host IN ['a', 1]", "rack IN [1, '2']",
        "rack IN [1, 2.0]", "day IN ['2026-01-01', 'x']", "host IN [host, 'a']", "host IN (SELECT 'a')"))
      assertThat(plan(grouped.formatted(condition))).as(condition).doesNotContain("AGGREGATE FROM TIMESERIES").doesNotContain("TAGS").contains("FILTER");
  }

  /** A date that counts how often it is read, which every comparison with it does. */
  private static final class CountedDate extends Date {
    private static long reads;

    private CountedDate(final long time) {
      super(time);
    }

    @Override
    public long getTime() {
      ++reads;
      return super.getTime();
    }
  }

  private long readsToPlan(final String tag, final int size) {
    final List<Date> dates = new ArrayList<>();
    for (int i = 0; i < size; i++)
      dates.add(new CountedDate(i * 86_400_000L));
    CountedDate.reads = 0;
    assertThat(plan("SELECT ts, v FROM T WHERE " + tag + " IN ?", dates)).contains("TAGS").doesNotContain("FILTER");
    return CountedDate.reads;
  }

  @Test
  void aLongListOfDatesIsReadOnceNotOnceForEachDate() {
    database.command("sql", "CREATE TIMESERIES TYPE T TIMESTAMP ts TAGS (day DATE, born DATETIME) FIELDS (v DOUBLE)");
    for (final String tag : List.of("day", "born")) {
      final long reads = readsToPlan(tag, 200);
      assertThat(reads).as(tag).isPositive();
      assertThat(readsToPlan(tag, 400)).as(tag).isLessThan(3 * reads);
    }
  }

  @Test
  void aListOfDatesIsExactWhenAnElementIsEqualToEveryValue() {
    database.command("sql", "CREATE TIMESERIES TYPE T TIMESTAMP ts TAGS (day DATE) FIELDS (v DOUBLE)");
    final String sql = "SELECT ts, v FROM T WHERE day IN ?";
    // both give the same day, and only the second is equal to it
    final LocalDateTime morning = LocalDateTime.of(2026, 1, 2, 10, 0);
    final LocalDate day = LocalDate.of(2026, 1, 2);
    final LocalDate next = LocalDate.of(2026, 1, 3);
    assertThat(plan(sql, List.of(morning, day, next))).contains("TAGS").doesNotContain("FILTER");
    assertThat(plan(sql, List.of(day, morning))).contains("TAGS").doesNotContain("FILTER");
    assertThat(plan(sql, List.of(morning, next))).contains("FILTER");
    // a set is asked by hash, where a text is no date
    assertThat(plan(sql, new LinkedHashSet<>(List.of("2026-01-02", "2026-01-03")))).contains("FILTER");
  }

  @Test
  void aDeleteTakesNoList() {
    forEachState(() -> {
      final Collection<String> before = rows("SELECT ts FROM T", Map.of());
      assertThat(catchThrowable(() -> database.command("sql", "DELETE FROM T WHERE host IN ['a', 'b']").close()))
          .hasMessageContaining("Cannot DELETE");
      assertThat(rows("SELECT ts FROM T", Map.of())).isEqualTo(before);
    });
  }
}
