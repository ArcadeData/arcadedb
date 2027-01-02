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
package com.arcadedb.index;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.TestHelper;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.exception.DuplicatedKeyException;
import com.arcadedb.index.lsm.LSMTreeIndexAbstract;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.serializer.BinaryTypes;
import com.arcadedb.utility.DateUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;

import java.sql.Timestamp;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Calendar;
import java.util.Date;
import java.util.GregorianCalendar;
import java.util.List;
import java.util.Map;
import java.util.TimeZone;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #16356.
 * <p>
 * A DATE is stored as a count of days. With {@code arcadedb.dateImplementation} set to {@link Date} or {@link Calendar} the key of an
 * INSERT kept the time of day, and the zone, of the value it was given: it did not equal the key read back from the record, so an UPDATE or
 * a DELETE of the same transaction left the entry in the index, and a UNIQUE index took the same day twice.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
class DateImplementationIndexKeyTest extends TestHelper {
  private static final List<String> IMPLEMENTATIONS = List.of("java.util.Date", "java.util.Calendar", "java.time.LocalDate",
      "java.time.LocalDateTime");
  private static final List<String> INDEXES         = List.of("NOTUNIQUE", "UNIQUE", "NOTUNIQUE_HASH", "UNIQUE_HASH");

  @AfterEach
  void resetImplementation() {
    GlobalConfiguration.DATE_IMPLEMENTATION.reset();
  }

  static List<Object[]> writes() {
    final List<Object[]> cases = new ArrayList<>();
    for (final String implementation : IMPLEMENTATIONS)
      for (final String index : INDEXES)
        for (final String inserted : List.of("2026-02-01T00:00:00Z", "2026-02-01T10:00:00Z", "1969-11-30T10:00:00Z"))
          cases.add(new Object[] { implementation, index, inserted });
    return cases;
  }

  @ParameterizedTest(name = "{0} {1} {2}")
  @MethodSource("writes")
  void anUpdateRemovesTheKeyItsOwnTransactionInserted(final String implementation, final String index, final String inserted)
      throws Exception {
    declare(implementation, index, "v");
    database.transaction(() -> {
      insert(1, valueOf(implementation, inserted));
      forEachType("UPDATE %s SET v = ? WHERE id = 1", valueOf(implementation, "2026-03-01T09:00:00Z"));
      // the pending entry of the new day is found, the one of the first day is not
      assertThat(entriesOf(valueOf(implementation, "2026-03-01T00:00:00Z"))).isEqualTo(1);
      assertThat(entriesOf(valueOf(implementation, inserted.substring(0, 10) + "T00:00:00Z"))).isZero();
      assertCounts("v < '2026-02-15'", 0);
    });

    assertThat(entries()).isEqualTo(1);
    assertCounts("v < '2026-02-15'", 0);
    assertCounts("v > '2026-01-15'", 1);
    assertCounts("v = ?", 1, valueOf(implementation, "2026-03-01T00:00:00Z"));
    assertIndexMatchesRecords();
  }

  @ParameterizedTest(name = "{0} {1} {2}")
  @MethodSource("writes")
  void aDeleteRemovesTheKeyItsOwnTransactionInserted(final String implementation, final String index, final String inserted)
      throws Exception {
    declare(implementation, index, "v");
    database.transaction(() -> {
      insert(1, valueOf(implementation, inserted));
      forEachType("DELETE FROM %s WHERE id = 1");
    });
    assertThat(entries()).isZero();
    assertIndexMatchesRecords();
  }

  /** The key of a composite index, and one an UPDATE writes instead of an INSERT. */
  @ParameterizedTest(name = "{0} {1}")
  @CsvSource({ "java.util.Date, NOTUNIQUE", "java.util.Calendar, UNIQUE", "java.util.Date, UNIQUE_HASH",
      "java.util.Calendar, NOTUNIQUE_HASH" })
  void aCompositeKeyIsRemovedToo(final String implementation, final String index) throws Exception {
    declare(implementation, index, "id, v");
    database.transaction(() -> insert(1, valueOf(implementation, "2026-02-01T10:00:00Z")));
    database.transaction(() -> {
      for (final String instant : List.of("2026-02-02T10:00:00Z", "2026-02-03T11:00:00Z"))
        forEachType("UPDATE %s SET v = ? WHERE id = 1", valueOf(implementation, instant));
    });
    assertThat(entries()).isEqualTo(1);
    assertCounts("id = 1 AND v = ?", 1, valueOf(implementation, "2026-02-03T00:00:00Z"));
    assertIndexMatchesRecords();
  }

  /** Two instants of one day are one key, in one transaction and across two. */
  @ParameterizedTest(name = "{0} {1}")
  @CsvSource({ "java.util.Date, UNIQUE", "java.util.Calendar, UNIQUE", "java.util.Date, UNIQUE_HASH", "java.util.Calendar, UNIQUE_HASH",
      "java.time.LocalDate, UNIQUE", "java.time.LocalDateTime, UNIQUE", "java.time.LocalDateTime, UNIQUE_HASH" })
  void aUniqueIndexTakesADayOnce(final String implementation, final String index) throws Exception {
    declare(implementation, index, "v");
    assertThatThrownBy(() -> database.transaction(() -> {
      insert(1, valueOf(implementation, "2026-02-01T10:00:00Z"));
      insert(2, valueOf(implementation, "2026-02-01T14:00:00Z"));
    })).isInstanceOf(DuplicatedKeyException.class);

    database.transaction(() -> insert(1, valueOf(implementation, "2026-02-01T10:00:00Z")));
    assertThatThrownBy(() -> database.transaction(() -> insert(2, valueOf(implementation, "2026-02-01T14:00:00Z"))))
        .isInstanceOf(DuplicatedKeyException.class);
    assertThat(entries()).isEqualTo(1);
  }

  /**
   * A partitioned type places a record by the value it was written with, time of day included, while the index holds the day: a lookup
   * pruned to the bucket of the day missed the record, and the uniqueness check with it.
   */
  @ParameterizedTest(name = "{0} {1}")
  @CsvSource({ "java.util.Date, UNIQUE", "java.util.Date, UNIQUE_HASH", "java.util.Calendar, UNIQUE", "java.util.Calendar, UNIQUE_HASH",
      "java.time.LocalDateTime, UNIQUE", "java.time.LocalDateTime, UNIQUE_HASH" })
  void aPartitionedUniqueIndexTakesADayOnce(final String implementation, final String index) throws Exception {
    declare("java.time.LocalDate", index, "v");
    // with 7 buckets the hash of 14:00 picks another one than that of midnight; with 8, or at 10:00, it picks the same
    for (int i = database.getSchema().getType("Indexed").getBuckets(false).size(); i < 7; i++)
      database.command("sql", "ALTER TYPE Indexed BUCKET +partition_" + i).close();
    assertThat(database.getSchema().getType("Indexed").getBuckets(false)).hasSize(7);
    // a type partitioned under the default keeps the strategy when the setting changes
    database.getSchema().getType("Indexed").setBucketSelectionStrategy("partitioned", "v");
    use(implementation);

    for (int day = 1; day <= 9; day++) {
      final String date = "2026-02-0" + day;
      final int id = day;
      database.transaction(() -> insert(id, valueOf(implementation, date + "T14:00:00Z")));
      assertCounts("v = ?", 1, valueOf(implementation, date + "T00:00:00Z"));
      for (final String hour : List.of("T10:00:00Z", "T14:00:00Z", "T00:00:00Z"))
        assertThatThrownBy(() -> database.transaction(() -> insert(id + 100, valueOf(implementation, date + hour))))
            .as(date + hour).isInstanceOf(DuplicatedKeyException.class);
    }
    assertThat(entries()).isEqualTo(9);
  }

  /** Such a type is not partitioned on the DATE in the first place. */
  @ParameterizedTest(name = "{0}")
  @CsvSource({ "java.util.Date", "java.util.Calendar", "java.time.LocalDateTime" })
  void aDateThatKeepsATimeOfDayIsNoPartitionKey(final String implementation) throws Exception {
    declare(implementation, "UNIQUE", "v");
    assertThatThrownBy(() -> database.getSchema().getType("Indexed").setBucketSelectionStrategy("partitioned", "v"))
        .hasMessageContaining("DATE");
  }

  /** The key of a lookup keeps its time of day: a value that is no midnight equals no DATE, with an index as without one. */
  @ParameterizedTest(name = "{0} {1}")
  @MethodSource("implementationsAndIndexes")
  void aLookupWithATimeOfDayAnswersAsTheScan(final String implementation, final String index) throws Exception {
    declare(implementation, index, "v");
    database.transaction(() -> insert(1, valueOf(implementation, "2026-02-01T10:00:00Z")));
    reopenDatabase();
    for (final String operator : List.of("=", "<", "<=", ">", ">=", "IN"))
      for (final String instant : List.of("2026-01-31T10:00:00Z", "2026-02-01T00:00:00Z", "2026-02-01T10:00:00Z",
          "2026-02-02T00:00:00Z")) {
        final String condition = "IN".equals(operator) ? "v IN [?]" : "v " + operator + " ?";
        final Object value = valueOf(implementation, instant);
        assertThat(count("Indexed", condition, value)).as(condition + " " + instant).isEqualTo(count("Plain", condition, value));
      }
    assertCounts("v = ?", 1, valueOf(implementation, "2026-02-01T00:00:00Z"));
    if (!"java.time.LocalDate".equals(implementation)) {
      final Object value = valueOf(implementation, "2026-02-01T10:00:00Z");
      assertCounts("v = ?", 0, value);
      for (final String name : List.of("Plain", "Indexed"))
        try (final ResultSet rows = database.query("opencypher", "MATCH (n:" + name + ") WHERE n.v = $v RETURN count(n) AS n",
            Map.of("v", value))) {
          assertThat(rows.next().<Long>getProperty("n")).as("openCypher " + name).isZero();
        }
      assertThat(entriesOf(value)).isZero();
    }
  }

  static List<Object[]> implementationsAndIndexes() {
    final List<Object[]> cases = new ArrayList<>();
    for (final String implementation : IMPLEMENTATIONS)
      for (final String index : INDEXES)
        cases.add(new Object[] { implementation, index });
    return cases;
  }

  /** The value given is not changed: the caller owns the object. */
  @ParameterizedTest(name = "{0}")
  @CsvSource({ "java.util.Date", "java.util.Calendar" })
  void theValueGivenIsLeftAlone(final String implementation) throws Exception {
    declare(implementation, "NOTUNIQUE", "v");
    final Object value = valueOf(implementation, "2026-02-01T10:00:00Z");
    database.transaction(() -> insert(1, value));
    assertThat(value).isEqualTo(valueOf(implementation, "2026-02-01T10:00:00Z"));
  }

  @Test
  void theWrittenKeyIsAPlainMidnight() {
    final Date midnight = Date.from(Instant.parse("2026-02-01T00:00:00Z"));
    assertThat(LSMTreeIndexAbstract.toWrittenKey(midnight, BinaryTypes.TYPE_DATE)).isSameAs(midnight);
    assertThat(LSMTreeIndexAbstract.toWrittenKey(midnight, BinaryTypes.TYPE_DATETIME)).isSameAs(midnight);
    assertThat(LSMTreeIndexAbstract.toWrittenKey(null, BinaryTypes.TYPE_DATE)).isNull();
    // a Timestamp never equals a Date, whatever its instant
    final Object fromTimestamp = LSMTreeIndexAbstract.toWrittenKey(new Timestamp(midnight.getTime()), BinaryTypes.TYPE_DATE);
    assertThat(fromTimestamp).isExactlyInstanceOf(Date.class).isEqualTo(midnight);
    // the midnight of this day is before the first instant a Date holds: the product would overflow
    final Date first = new Date(Long.MIN_VALUE);
    assertThat(LSMTreeIndexAbstract.toWrittenKey(first, BinaryTypes.TYPE_DATE)).isSameAs(first);
    assertThat(LSMTreeIndexAbstract.toWrittenKey(new Date(Long.MAX_VALUE), BinaryTypes.TYPE_DATE))
        .isEqualTo(new Date(DateUtils.MAX_DATE_DAY_COUNT * DateUtils.MS_IN_A_DAY));

    assertThat(LSMTreeIndexAbstract.hasTimeOfDay(midnight)).isFalse();
    assertThat(LSMTreeIndexAbstract.hasTimeOfDay(new Date(-1))).isTrue();
    assertThat(LSMTreeIndexAbstract.hasTimeOfDay(LocalDate.EPOCH)).isFalse();
    assertThat(LSMTreeIndexAbstract.hasTimeOfDay(null)).isFalse();
  }

  /** A value of the class the setting names, at {@code instant}; a Calendar in a zone where that is another day at midnight UTC. */
  private static Object valueOf(final String implementation, final String instant) {
    final Instant at = Instant.parse(instant);
    return switch (implementation) {
      case "java.util.Date" -> Date.from(at);
      case "java.util.Calendar" -> {
        final Calendar calendar = new GregorianCalendar(TimeZone.getTimeZone("America/Los_Angeles"));
        calendar.setTimeInMillis(at.toEpochMilli());
        yield calendar;
      }
      case "java.time.LocalDate" -> LocalDate.ofInstant(at, ZoneOffset.UTC);
      default -> LocalDateTime.ofInstant(at, ZoneOffset.UTC);
    };
  }

  private void declare(final String implementation, final String index, final String properties) throws ClassNotFoundException {
    use(implementation);
    database.getSchema().setTimeZone(TimeZone.getTimeZone("America/New_York"));
    for (final String name : List.of("Indexed", "Plain")) {
      database.command("sql", "CREATE VERTEX TYPE " + name).close();
      database.command("sql", "CREATE PROPERTY " + name + ".id INTEGER").close();
      database.command("sql", "CREATE PROPERTY " + name + ".v DATE").close();
    }
    database.command("sql", "CREATE INDEX ON Indexed (" + properties + ") " + index).close();
  }

  private void use(final String implementation) throws ClassNotFoundException {
    final Class<?> javaClass = Class.forName(implementation);
    GlobalConfiguration.DATE_IMPLEMENTATION.setValue(javaClass);
    ((DatabaseInternal) database).getSerializer().setDateImplementation(javaClass);
  }

  private void insert(final int id, final Object value) {
    for (final String name : List.of("Indexed", "Plain"))
      database.command("sql", "INSERT INTO " + name + " SET id = ?, v = ?", id, value).close();
  }

  private void forEachType(final String statement, final Object... values) {
    for (final String name : List.of("Indexed", "Plain"))
      database.command("sql", statement.formatted(name), values).close();
  }

  /** The records the index itself answers for a key, with the pending entries of the transaction. */
  private int entriesOf(final Object key) {
    try (final IndexCursor cursor = database.getSchema().getType("Indexed").getIndexesByProperties("v").getFirst()
        .get(new Object[] { key })) {
      int found = 0;
      while (cursor.hasNext()) {
        cursor.next();
        ++found;
      }
      return found;
    }
  }

  private long entries() {
    return database.getSchema().getType("Indexed").getAllIndexes(false).iterator().next().countEntries();
  }

  private void assertCounts(final String condition, final long expected, final Object... values) {
    assertThat(count("Plain", condition, values)).as("no index: " + condition).isEqualTo(expected);
    assertThat(count("Indexed", condition, values)).as("index: " + condition).isEqualTo(expected);
  }

  private long count(final String name, final String condition, final Object... values) {
    try (final ResultSet rows = database.query("sql", "SELECT count(*) AS n FROM " + name + " WHERE " + condition, values)) {
      return rows.next().<Long>getProperty("n");
    }
  }

  private void assertIndexMatchesRecords() {
    try (final ResultSet check = database.command("sql", "CHECK DATABASE")) {
      assertThat(check.next().<Object>getProperty("warnings")).asString().isEqualTo("[]");
    }
  }
}
