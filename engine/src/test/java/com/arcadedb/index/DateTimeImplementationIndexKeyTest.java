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
import com.arcadedb.index.lsm.LSMTreeIndex;
import com.arcadedb.index.lsm.LegacyKeyIndexes;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.io.IOException;
import java.time.LocalDateTime;
import java.time.ZonedDateTime;
import java.util.Arrays;
import java.util.GregorianCalendar;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * An index on a DATETIME property answers as the same query on a type with no index does, whatever class
 * {@code arcadedb.dateTimeImplementation} names. The key was cut to the milliseconds of a {@link java.util.Date}, which the record is not,
 * and a {@link ZonedDateTime} or a {@link java.util.Calendar} sent in another zone than UTC left the entry of its INSERT behind when
 * the same transaction changed the value.
 */
class DateTimeImplementationIndexKeyTest extends TestHelper {

  @AfterEach
  void resetImplementation() {
    GlobalConfiguration.DATE_TIME_IMPLEMENTATION.reset();
  }

  @ParameterizedTest(name = "{0} {1} {2}")
  @CsvSource({
      "java.util.Date, DATETIME_MICROS, NOTUNIQUE", "java.util.Date, DATETIME_NANOS, NOTUNIQUE",
      "java.util.Date, DATETIME_MICROS, NOTUNIQUE_HASH", "java.util.Calendar, DATETIME_MICROS, NOTUNIQUE",
      "java.util.Calendar, DATETIME_NANOS, UNIQUE_HASH", "java.util.Date, DATETIME_MICROS, UNIQUE",
      "java.time.LocalDateTime, DATETIME_MICROS, NOTUNIQUE", "java.time.ZonedDateTime, DATETIME_MICROS, NOTUNIQUE",
      "java.time.Instant, DATETIME_MICROS, NOTUNIQUE" })
  void theKeyKeepsTheDigitsOfTheRecord(final String implementation, final String type, final String index) throws Exception {
    declare(implementation, type, index);
    database.transaction(() -> {
      insert(1, LocalDateTime.parse("2026-01-01T10:00:00.123456"));
      insert(2, LocalDateTime.parse("2026-01-01T10:00:00.123999"));
    });

    assertCounts("v = ?", 1, LocalDateTime.parse("2026-01-01T10:00:00.123456"));
    assertCounts("v = ?", 0, LocalDateTime.parse("2026-01-01T10:00:00.123"));
    assertCounts("v > ?", 2, LocalDateTime.parse("2026-01-01T10:00:00.123400"));
    assertCounts("v > ?", 1, LocalDateTime.parse("2026-01-01T10:00:00.123456"));
    assertCounts("v <= ?", 1, LocalDateTime.parse("2026-01-01T10:00:00.123456"));
    assertIndexMatchesRecords();
  }

  @ParameterizedTest(name = "{0} {1} {2}")
  @CsvSource({
      "java.time.ZonedDateTime, DATETIME, NOTUNIQUE", "java.time.ZonedDateTime, DATETIME_MICROS, NOTUNIQUE",
      "java.time.ZonedDateTime, DATETIME, NOTUNIQUE_HASH", "java.time.ZonedDateTime, DATETIME_MICROS, UNIQUE",
      "java.time.ZonedDateTime, DATETIME_MICROS, UNIQUE_HASH", "java.time.ZonedDateTime, DATETIME_SECOND, NOTUNIQUE",
      "java.time.ZonedDateTime, DATETIME_NANOS, NOTUNIQUE", "java.time.ZonedDateTime, DATETIME_NANOS, NOTUNIQUE_HASH",
      "java.util.Calendar, DATETIME, NOTUNIQUE",
      "java.util.Calendar, DATETIME, NOTUNIQUE_HASH", "java.time.LocalDateTime, DATETIME, NOTUNIQUE" })
  void anUpdateRemovesTheKeyItsOwnTransactionInserted(final String implementation, final String type, final String index)
      throws Exception {
    declare(implementation, type, index);
    assertUpdateRemovesTheKeyOfItsTransaction(implementation);
  }

  /** A hash index of a build before #14794 converts its keys on a path of its own. */
  @ParameterizedTest(name = "{0}")
  @CsvSource({ "java.time.ZonedDateTime", "java.util.Calendar" })
  void anUpdateRemovesTheKeyItsOwnTransactionInsertedIntoAnOldHashIndex(final String implementation) throws Exception {
    declare(implementation, "DATETIME", "NOTUNIQUE_HASH");
    reopenWithout(LSMTreeIndex.CANONICAL_KEYS);
    assertUpdateRemovesTheKeyOfItsTransaction(implementation);
  }

  /**
   * An index an older build wrote holds keys cut to milliseconds. Until a REBUILD INDEX it answers as it did in that build, so an equality
   * and a removal still find what it holds; the rebuild writes every key with all its digits.
   */
  @ParameterizedTest(name = "{0} {1} {2}")
  @CsvSource({
      "java.util.Date, DATETIME_MICROS, NOTUNIQUE", "java.util.Date, DATETIME_NANOS, NOTUNIQUE",
      "java.util.Calendar, DATETIME_MICROS, NOTUNIQUE", "java.util.Date, DATETIME_MICROS, NOTUNIQUE_HASH",
      "java.util.Calendar, DATETIME_NANOS, NOTUNIQUE_HASH" })
  void anIndexOfAnOlderBuildFindsItsKeysUntilRebuilt(final String implementation, final String type, final String index)
      throws Exception {
    declare(implementation, type, index);
    reopenWithout(SubMillisKeys.MARKER);
    // stored as the older build stored them
    database.transaction(() -> {
      insert(1, LocalDateTime.parse("2026-01-01T10:00:00.123456"));
      insert(2, LocalDateTime.parse("2026-01-01T10:00:01.123456"));
      insert(3, LocalDateTime.parse("1969-12-31T23:59:59.123456"));
    });
    assertThat(storedAt("2026-01-01T10:00:00.123")).isEqualTo(1);

    reopenDatabase();
    assertCounts("v = ?", 1, LocalDateTime.parse("2026-01-01T10:00:00.123456"));
    assertCounts("v = ?", 1, LocalDateTime.parse("1969-12-31T23:59:59.123456"));
    assertIndexMatchesRecords();
    database.transaction(() -> {
      for (final String name : List.of("Indexed", "Plain")) {
        database.command("sql", "UPDATE " + name + " SET v = ? WHERE id = 1", LocalDateTime.parse("2026-01-01T10:00:02.123456")).close();
        database.command("sql", "DELETE FROM " + name + " WHERE v = ?", LocalDateTime.parse("2026-01-01T10:00:01.123456")).close();
      }
    });
    // no entry of the old keys is left behind
    assertThat(typeIndex().countEntries()).isEqualTo(2);
    assertCounts("v = ?", 1, LocalDateTime.parse("2026-01-01T10:00:02.123456"));

    database.command("sql", "REBUILD INDEX `" + typeIndex().getName() + "`").close();
    for (int i = 0; i < 2; i++) {
      assertThat(storedAt("2026-01-01T10:00:02.123")).isZero();
      assertThat(storedAt("2026-01-01T10:00:02.123456")).isEqualTo(1);
      assertCounts("v = ?", 1, LocalDateTime.parse("2026-01-01T10:00:02.123456"));
      assertCounts("v > ?", 1, LocalDateTime.parse("2026-01-01T10:00:02.123400"));
      assertIndexMatchesRecords();
      // the rebuild persisted the marker
      reopenDatabase();
    }
  }

  @ParameterizedTest(name = "{0}")
  @CsvSource({ "UNIQUE", "UNIQUE_HASH" })
  void aUniqueIndexOfAnOlderBuildStillRefusesTheValueItHolds(final String index) throws Exception {
    declare("java.util.Date", "DATETIME_MICROS", index);
    reopenWithout(SubMillisKeys.MARKER);
    database.transaction(() -> insert(1, LocalDateTime.parse("2026-01-01T10:00:00.123456")));
    reopenDatabase();
    assertThatThrownBy(() -> database.transaction(() -> insert(2, LocalDateTime.parse("2026-01-01T10:00:00.123456"))))
        .isInstanceOf(DuplicatedKeyException.class);

    database.command("sql", "REBUILD INDEX `" + typeIndex().getName() + "`").close();
    database.transaction(() -> insert(2, LocalDateTime.parse("2026-01-01T10:00:00.123999")));
    assertCounts("v > ?", 2, LocalDateTime.parse("2026-01-01T10:00:00.123400"));
    assertThatThrownBy(() -> database.transaction(() -> insert(3, LocalDateTime.parse("2026-01-01T10:00:00.123456"))))
        .isInstanceOf(DuplicatedKeyException.class);
  }

  /** The default class never cut a key: the same index keeps every digit, and a rebuild in place says so in the schema. */
  @ParameterizedTest(name = "{0}")
  @CsvSource({ "NOTUNIQUE", "NOTUNIQUE_HASH" })
  void anIndexOfAnOlderBuildKeepsEveryDigitUnderTheDefault(final String index) throws Exception {
    declare("java.time.LocalDateTime", "DATETIME_MICROS", index);
    reopenWithout(SubMillisKeys.MARKER);
    database.transaction(() -> insert(1, LocalDateTime.parse("2026-01-01T10:00:00.123456")));
    assertThat(storedAt("2026-01-01T10:00:00.123")).isZero();
    assertThat(storedAt("2026-01-01T10:00:00.123456")).isEqualTo(1);
    assertThat(markers()).containsOnly(false);

    database.command("sql", "REBUILD INDEX `" + typeIndex().getName() + "`").close();
    assertThat(markers()).containsOnly(true);
    reopenDatabase();
    assertThat(markers()).containsOnly(true);
    assertCounts("v > ?", 1, LocalDateTime.parse("2026-01-01T10:00:00.123400"));
  }

  /**
   * Issue #16367.
   * <p>
   * A bucket added to the type of an index that still cuts its keys gets a bucket index that cuts them too: with one of each, the check of a
   * UNIQUE index looked the cut key of one bucket up among the full keys of the other and let the duplicate in.
   */
  @ParameterizedTest(name = "{0}")
  @CsvSource({ "UNIQUE", "UNIQUE_HASH", "NOTUNIQUE" })
  void aBucketAddedToAnIndexOfAnOlderBuildCutsItsKeysToo(final String index) throws Exception {
    declare("java.util.Date", "DATETIME_MICROS", index);
    reopenWithout(SubMillisKeys.MARKER);
    database.command("sql", "ALTER TYPE Indexed BUCKET +indexed_added").close();
    assertThat(markers()).hasSizeGreaterThan(1).containsOnly(false);

    final LocalDateTime value = LocalDateTime.parse("2026-01-01T10:00:00.123456");
    database.transaction(() -> database.newDocument("Indexed").set("id", 1).set("v", value).save("indexed_added"));
    if (!"NOTUNIQUE".equals(index))
      assertThatThrownBy(() -> database.transaction(() -> database.command("sql", "INSERT INTO Indexed SET id = 2, v = ?", value).close()))
          .isInstanceOf(DuplicatedKeyException.class);

    database.command("sql", "REBUILD INDEX `" + typeIndex().getName() + "`").close();
    assertThat(markers()).containsOnly(true);
  }

  /**
   * Issue #16367.
   * <p>
   * A type with an index of its own does not join the one of its super type, so a rebuild of it writes the full keys although the index
   * of the super type still cuts them.
   */
  @ParameterizedTest(name = "{0}")
  @CsvSource({ "NOTUNIQUE", "UNIQUE", "UNIQUE_HASH" })
  void theRebuildOfASubTypeIndexDoesNotFollowTheIndexOfTheSuperType(final String index) throws Exception {
    declare("java.util.Date", "DATETIME_MICROS", index);
    database.command("sql", "CREATE DOCUMENT TYPE Sub").close();
    database.command("sql", "CREATE PROPERTY Sub.v DATETIME_MICROS").close();
    database.command("sql", "CREATE INDEX ON Sub (v) " + index).close();
    database.command("sql", "ALTER TYPE Sub SUPERTYPE +Indexed").close();
    reopenWithout(SubMillisKeys.MARKER);
    assertThat(markers("Sub")).isNotEmpty().containsOnly(false);

    database.command("sql", "REBUILD INDEX `Sub[v]`").close();
    assertThat(markers("Sub")).isNotEmpty().containsOnly(true);
    assertThat(Arrays.stream(typeIndex().getIndexesOnBuckets()).filter(i -> "Indexed".equals(i.getTypeName()))
        .map(i -> i.toJSON().getBoolean(SubMillisKeys.MARKER, false))).isNotEmpty().containsOnly(false);
  }

  private void assertUpdateRemovesTheKeyOfItsTransaction(final String implementation) {
    final ZonedDateTime newYork = ZonedDateTime.parse("2026-02-01T05:00-05:00[America/New_York]");
    database.transaction(() -> {
      insert(1, "java.util.Calendar".equals(implementation) ? GregorianCalendar.from(newYork) : newYork);
      for (final String name : List.of("Indexed", "Plain"))
        database.command("sql", "UPDATE " + name + " SET v = '2026-03-01 10:00:00' WHERE id = 1").close();
    });

    // far from both values: a text is read in a time zone
    assertCounts("v < '2026-02-15 00:00:00'", 0);
    assertCounts("v > '2026-01-15 00:00:00'", 1);
    // CHECK DATABASE does not compare the entries of a hash index with the records
    assertThat(typeIndex().countEntries()).isEqualTo(1);
    assertIndexMatchesRecords();
  }

  /** Reopens the database with no index entry of the schema carrying {@code marker}, as a build that did not know it left it. */
  private void reopenWithout(final String marker) throws IOException {
    database.close();
    LegacyKeyIndexes.forgetMarker(getDatabasePath(), marker);
    database = factory.open();
  }

  private TypeIndex typeIndex() {
    return database.getSchema().getType("Indexed").getIndexesByProperties("v").getFirst();
  }

  private List<Boolean> markers() {
    return markers("Indexed");
  }

  private List<Boolean> markers(final String typeName) {
    final TypeIndex typeIndex = database.getSchema().getType(typeName).getIndexesByProperties("v").getFirst();
    return Arrays.stream(typeIndex.getIndexesOnBuckets()).map(index -> index.toJSON().getBoolean(SubMillisKeys.MARKER, false)).toList();
  }

  /** The entries whose key on the pages is {@code dateTime}, read with a class that no index cuts. */
  private int storedAt(final String dateTime) {
    final Object implementation = GlobalConfiguration.DATE_TIME_IMPLEMENTATION.getValue();
    GlobalConfiguration.DATE_TIME_IMPLEMENTATION.setValue(LocalDateTime.class);
    try (final IndexCursor cursor = typeIndex().get(new Object[] { LocalDateTime.parse(dateTime) })) {
      int entries = 0;
      while (cursor.hasNext()) {
        cursor.next();
        ++entries;
      }
      return entries;
    } finally {
      GlobalConfiguration.DATE_TIME_IMPLEMENTATION.setValue(implementation);
    }
  }

  private void declare(final String implementation, final String type, final String index) throws ClassNotFoundException {
    final Class<?> javaClass = Class.forName(implementation);
    GlobalConfiguration.DATE_TIME_IMPLEMENTATION.setValue(javaClass);
    ((DatabaseInternal) database).getSerializer().setDateTimeImplementation(javaClass);
    for (final String name : List.of("Indexed", "Plain")) {
      database.command("sql", "CREATE DOCUMENT TYPE " + name).close();
      database.command("sql", "CREATE PROPERTY " + name + ".id INTEGER").close();
      database.command("sql", "CREATE PROPERTY " + name + ".v " + type).close();
    }
    database.command("sql", "CREATE INDEX ON Indexed (v) " + index).close();
  }

  private void insert(final int id, final Object value) {
    for (final String name : List.of("Indexed", "Plain"))
      database.command("sql", "INSERT INTO " + name + " SET id = ?, v = ?", id, value).close();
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
