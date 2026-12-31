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

import com.arcadedb.TestHelper;
import com.arcadedb.database.RID;
import com.arcadedb.exception.DuplicatedKeyException;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;

/**
 * A date-time with more digits than a DATETIME property keeps equals no record, and a hash index found the record of the value that
 * was cut. The LSM index and the scan find none.
 */
class HashIndexFinerDateTimeTest extends TestHelper {
  private static final List<String> TYPES = List.of("Hash", "Tree", "Plain");

  @ParameterizedTest(name = "{0} {1} {2}")
  @CsvSource({ "DATETIME_SECOND, 2026-01-01T10:00:00, 2026-01-01T10:00:00.5", "DATETIME, 2026-01-01T10:00:00.123, 2026-01-01T10:00:00.123456",
      "DATETIME, 1969-12-31T23:59:59.999, 1969-12-31T23:59:59.999000001",
      "DATETIME_MICROS, 2026-01-01T10:00:00.123456, 2026-01-01T10:00:00.123456789" })
  void aFinerValueFindsNoRecord(final String type, final LocalDateTime stored, final LocalDateTime finer) {
    create(type, "");
    for (final boolean inTransaction : new boolean[] { false, true }) {
      if (inTransaction)
        database.begin();
      else
        database.transaction(() -> insert(1, stored));
      for (final String name : TYPES) {
        for (final Object same : new Object[] { stored, stored.toInstant(ZoneOffset.UTC), inNewYork(stored), atOffset(stored) }) {
          assertThat(count(name, "v = ?", same)).as("%s = %s", name, same).isEqualTo(1);
          assertThat(count(name, "v IN [?, ?]", same, finer)).as("%s IN %s", name, same).isEqualTo(1);
        }
        for (final Object other : new Object[] { finer, finer.toInstant(ZoneOffset.UTC), inNewYork(finer), atOffset(finer) }) {
          assertThat(count(name, "v = ?", other)).as("%s = %s", name, other).isZero();
          assertThat(count(name, "v IN [?]", other)).as("%s IN %s", name, other).isZero();
          assertThat(count(name, "id = 1 AND v = ?", other)).as("%s AND %s", name, other).isZero();
        }
      }
      if (inTransaction)
        database.rollback();
    }
  }

  /** The rows that the transaction itself wrote are found by the value they were given, cut to the property. */
  @Test
  void aRowOfTheTransactionIsFoundByWhatItHolds() {
    create("DATETIME", "");
    final LocalDateTime finer = LocalDateTime.parse("2026-01-01T10:00:00.123456");
    database.transaction(() -> {
      insert(1, finer);
      for (final String name : TYPES) {
        assertThat(count(name, "v = ?", finer)).as(name).isZero();
        assertThat(count(name, "v = ?", LocalDateTime.parse("2026-01-01T10:00:00.123"))).as(name).isEqualTo(1);
      }
    });
  }

  @Test
  void aDeleteAndAnUpdateLeaveTheOtherRecord() {
    create("DATETIME", "");
    final LocalDateTime finer = LocalDateTime.parse("2026-01-01T10:00:00.123456");
    database.transaction(() -> insert(1, LocalDateTime.parse("2026-01-01T10:00:00.123")));
    database.transaction(() -> {
      for (final String name : TYPES) {
        database.command("sql", "UPDATE " + name + " SET id = 2 WHERE v = ?", finer).close();
        database.command("sql", "DELETE FROM " + name + " WHERE v = ?", finer).close();
        assertThat(count(name, "id = 1")).as(name).isEqualTo(1);
      }
    });
  }

  /** The value is cut when it is stored, so two of the same millisecond are one key. */
  @Test
  void aUniqueIndexStillRefusesTheSecondValueOfAMillisecond() {
    create("DATETIME", "UNIQUE");
    database.transaction(() -> insert(1, LocalDateTime.parse("2026-01-01T10:00:00.123456")));
    for (final String name : List.of("Hash", "Tree"))
      assertThat(catchThrowable(() -> database.transaction(
          () -> database.command("sql", "INSERT INTO " + name + " SET id = 2, v = ?", LocalDateTime.parse("2026-01-01T10:00:00.123999")).close())))
          .as(name).isNotNull();
    final TypeIndex index = database.getSchema().getType("Hash").getIndexesByProperties("v").getFirst();
    assertThat(index.getType()).isEqualTo(Schema.INDEX_TYPE.HASH);
    assertThat(index.get(new Object[] { LocalDateTime.parse("2026-01-01T10:00:00.123") }).hasNext()).isTrue();
    assertThat(index.get(new Object[] { Instant.parse("2026-01-01T10:00:00.123456Z") }).hasNext()).isFalse();
  }

  /** A manual index is given the values as they are, and checks its uniqueness with them. */
  @ParameterizedTest(name = "{0} {2}")
  @CsvSource({ "DATETIME_SECOND, 2026-01-01T10:00:00, 2026-01-01T10:00:00.5", "DATETIME, 2026-01-01T10:00:00.123, 2026-01-01T10:00:00.123456",
      "DATETIME, 1969-12-31T23:59:59.999, 1969-12-31T23:59:59.999000001",
      "DATETIME_MICROS, 2026-01-01T10:00:00.123456, 2026-01-01T10:00:00.123456789" })
  void aUniqueManualIndexRefusesAFinerValueOfAStoredKey(final Type keyType, final LocalDateTime stored, final LocalDateTime finer) {
    final Index index = database.getSchema().buildManualIndex("manual", new Type[] { keyType }).withType(Schema.INDEX_TYPE.HASH)
        .withUnique(true).create();
    final RID first = newRecord();
    final RID second = newRecord();
    database.transaction(() -> index.put(new Object[] { stored }, new RID[] { first }));
    assertThat(catchThrowable(() -> database.transaction(() -> index.put(new Object[] { finer }, new RID[] { second }))))
        .isInstanceOf(DuplicatedKeyException.class);
  }

  /** What a transaction puts into a manual index under a finer value is the stored key, for itself too. */
  @Test
  void aManualIndexCutsTheValuesItIsGiven() {
    final Index index = database.getSchema().buildManualIndex("manual", new Type[] { Type.DATETIME }).withType(Schema.INDEX_TYPE.HASH)
        .withUnique(true).create();
    final Object[] stored = { LocalDateTime.parse("2026-01-01T10:00:00.123") };
    final Object[] finer = { LocalDateTime.parse("2026-01-01T10:00:00.123456") };
    final RID rid = newRecord();
    database.transaction(() -> {
      index.put(finer, new RID[] { rid });
      assertThat(index.get(stored).hasNext()).isTrue();
      assertThat(index.get(finer).hasNext()).isFalse();
      index.remove(finer, rid);
      assertThat(index.get(stored).hasNext()).isFalse();
      index.put(finer, new RID[] { rid });
    });
    assertThat(index.get(stored).hasNext()).isTrue();
    database.transaction(() -> index.remove(finer));
    assertThat(index.get(stored).hasNext()).isFalse();
  }

  /** Records written before the property was declared keep all their digits, and the build of the index cuts them to one key. */
  @ParameterizedTest(name = "one batch per record: {0}")
  @ValueSource(booleans = { true, false })
  void aBuildRefusesTwoRecordsOfOneKeyWrittenBeforeTheDeclaration(final boolean oneBatchPerRecord) {
    createWithRecordsOfUndeclaredProperty();
    assertThatThrownBy(() -> database.getSchema().buildTypeIndex("Late", new String[] { "v" }).withType(Schema.INDEX_TYPE.HASH)
        .withUnique(true).withBatchSize(oneBatchPerRecord ? 1 : 1_000).create()).hasRootCauseInstanceOf(DuplicatedKeyException.class);
    assertThat(database.getSchema().existsIndex("Late[v]")).isFalse();
  }

  /** A rebuild in place looks the keys of the records of a bucket up in the indexes of the others, where they are cut. */
  @Test
  void aRebuildRefusesARecordOfAnotherBucketWithTheSameKey() {
    final RID[] records = createWithRecordsOfUndeclaredProperty();
    database.transaction(() -> records[1].asDocument().delete());
    database.command("sql", "CREATE INDEX ON Late (v) UNIQUE_HASH").close();

    // the index loses the entry of the first record, so it takes a second one with the same key in the other bucket
    final TypeIndex index = database.getSchema().getType("Late").getIndexesByProperties("v").getFirst();
    final Object[] key = { LocalDateTime.parse("2026-01-01T10:00:00.123") };
    assertThat(index.getIndexesOnBuckets()[0].getAssociatedBucketId()).isEqualTo(records[0].getBucketId());
    database.transaction(() -> index.getIndexesOnBuckets()[0].remove(key, records[0]));
    database.transaction(() -> database.newDocument("Late").set("v", key[0]).save("Late_1"));

    assertThatThrownBy(() -> database.command("sql", "REBUILD INDEX `Late[v]`").close()).isInstanceOfSatisfying(Exception.class,
        e -> assertThat(e).satisfiesAnyOf(error -> assertThat(error).isInstanceOf(DuplicatedKeyException.class),
            error -> assertThat(error).hasRootCauseInstanceOf(DuplicatedKeyException.class)));
  }

  /** Two records of one millisecond in two buckets, whose property is declared a DATETIME after they are written. */
  private RID[] createWithRecordsOfUndeclaredProperty() {
    database.command("sql", "CREATE DOCUMENT TYPE Late BUCKETS 2").close();
    final RID[] records = new RID[2];
    database.transaction(() -> {
      records[0] = database.newDocument("Late").set("v", LocalDateTime.parse("2026-01-01T10:00:00.123456")).save("Late_0").getIdentity();
      records[1] = database.newDocument("Late").set("v", LocalDateTime.parse("2026-01-01T10:00:00.123999")).save("Late_1").getIdentity();
    });
    database.command("sql", "CREATE PROPERTY Late.v DATETIME").close();
    assertThat(records[0].asDocument().get("v")).isEqualTo(LocalDateTime.parse("2026-01-01T10:00:00.123456"));
    return records;
  }

  /** A row with a finer value is a duplicate for the probe of ON DUPLICATE KEY SKIP too. */
  @Test
  void anInsertThatSkipsDuplicatesSkipsTheSecondValueOfAMillisecond() {
    create("DATETIME", "UNIQUE");
    database.transaction(() -> insert(1, LocalDateTime.parse("2026-01-01T10:00:00.123456")));
    for (final String name : List.of("Hash", "Tree")) {
      database.transaction(() -> database.command("sql", "INSERT INTO " + name + " SET id = 2, v = ? ON DUPLICATE KEY SKIP",
          LocalDateTime.parse("2026-01-01T10:00:00.123999")).close());
      assertThat(count(name, "id > 0")).as(name).isEqualTo(1);
    }
  }

  /** A record that lives, so the uniqueness check takes its entry for a real one. */
  private RID newRecord() {
    database.getSchema().getOrCreateDocumentType("Held");
    final RID[] rid = new RID[1];
    database.transaction(() -> rid[0] = database.newDocument("Held").save().getIdentity());
    return rid[0];
  }

  private static Object inNewYork(final LocalDateTime time) {
    return time.atZone(ZoneOffset.UTC).withZoneSameInstant(ZoneId.of("America/New_York"));
  }

  private static Object atOffset(final LocalDateTime time) {
    return time.atOffset(ZoneOffset.UTC).withOffsetSameInstant(ZoneOffset.ofHoursMinutes(5, 30));
  }

  private void create(final String type, final String unique) {
    for (final String name : TYPES) {
      database.command("sql", "CREATE DOCUMENT TYPE " + name).close();
      database.command("sql", "CREATE PROPERTY " + name + ".id INTEGER").close();
      database.command("sql", "CREATE PROPERTY " + name + ".v " + type).close();
    }
    final String kind = unique.isEmpty() ? "NOTUNIQUE" : unique;
    database.command("sql", "CREATE INDEX ON Hash (v) " + kind + "_HASH").close();
    database.command("sql", "CREATE INDEX ON Tree (v) " + kind).close();
  }

  private void insert(final int id, final Object value) {
    for (final String name : TYPES)
      database.command("sql", "INSERT INTO " + name + " SET id = ?, v = ?", id, value).close();
  }

  private long count(final String name, final String condition, final Object... values) {
    try (final ResultSet rows = database.query("sql", "SELECT count(*) AS n FROM " + name + " WHERE " + condition, values)) {
      return rows.next().<Long>getProperty("n");
    }
  }
}
