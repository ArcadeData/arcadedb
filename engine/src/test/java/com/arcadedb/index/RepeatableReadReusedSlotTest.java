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
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.Document;
import com.arcadedb.database.Identifiable;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.database.RID;
import com.arcadedb.event.AfterRecordReadListener;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.Type;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #15998: a REPEATABLE_READ transaction that pinned a page of an index reads the record of one of its entries after another
 * transaction deleted that record and a new one took its slot. No commit overlaps the lookup, so the entry and the record were taken for
 * one committed state and the lookup answered a record of another key.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
class RepeatableReadReusedSlotTest extends TestHelper {
  // more than one bucket page of records of queue 1, so the records of the other queues are on pages the transaction did not pin
  private static final int FIRST_QUEUE = 3_000;
  private static final int NEW_N       = 77_777;

  private void createJobs(final String index, final int queue2) {
    database.command("sql", "CREATE DOCUMENT TYPE Job BUCKETS 1");
    database.command("sql", "CREATE PROPERTY Job.q INTEGER");
    database.command("sql", "CREATE PROPERTY Job.n INTEGER");
    database.command("sql", "CREATE INDEX ON Job (q, n) " + index);
    database.transaction(() -> {
      for (int n = 1; n <= FIRST_QUEUE; n++)
        database.newDocument("Job").set("q", 1).set("n", n).save();
      for (int n = 1; n <= queue2; n++)
        database.newDocument("Job").set("q", 2).set("n", n).save();
    });
  }

  /** Pins the page of the index, then has another thread delete the job (2, n) and add (newQueue, newN), which takes its slot. */
  private void pinIndexAndReplace(final int n, final int newQueue, final int newN) throws Exception {
    assertThat(query("SELECT q, n FROM Job WHERE q = 1 AND n = 1")).containsExactly("1:1");
    final AtomicReference<RID> deleted = new AtomicReference<>();
    inAnotherThread(() -> {
      try (final ResultSet rs = database.query("sql", "SELECT FROM Job WHERE q = 2 AND n = " + n)) {
        deleted.set(rs.next().getIdentity().orElseThrow());
      }
      database.deleteRecord(database.lookupByRID(deleted.get(), true));
    });
    final AtomicReference<RID> created = new AtomicReference<>();
    inAnotherThread(() -> created.set(database.newDocument("Job").set("q", newQueue).set("n", newN).save().getIdentity()));
    assertThat(created.get()).as("the new record takes the slot of the deleted one").isEqualTo(deleted.get());
  }

  @ParameterizedTest
  @ValueSource(strings = { "UNIQUE", "NOTUNIQUE" })
  void aLookupDoesNotAnswerTheRecordOfAnotherKeyThatTookTheSlot(final String index) throws Exception {
    createJobs(index, 100);
    database.begin(Database.TRANSACTION_ISOLATION_LEVEL.REPEATABLE_READ);
    try {
      pinIndexAndReplace(1, 1, NEW_N);

      assertThat(query("SELECT q, n FROM Job WHERE q = 2 AND n = 1")).isEmpty();
      assertThat(query("SELECT q, n FROM Job WHERE q = 2 ORDER BY n LIMIT 1")).containsExactly("2:2");
      assertThat(query("SELECT q, n FROM Job WHERE q = 2")).hasSize(99).allMatch(row -> row.startsWith("2:"));
    } finally {
      database.rollback();
    }
  }

  @Test
  void theOldestJobIsNotTheNewestOneOfTheSameQueue() throws Exception {
    createJobs("UNIQUE", 100);
    database.begin(Database.TRANSACTION_ISOLATION_LEVEL.REPEATABLE_READ);
    try {
      pinIndexAndReplace(1, 2, NEW_N);
      assertThat(query("SELECT q, n FROM Job WHERE q = 2 ORDER BY n LIMIT 1")).containsExactly("2:2");
      assertThat(query("SELECT q, n FROM Job WHERE q = 2 ORDER BY n DESC LIMIT 1")).containsExactly("2:" + NEW_N);
    } finally {
      database.rollback();
    }
  }

  /** More entries than a lookup holds: the rows are streamed. */
  @Test
  void aStreamedLookupDoesNotAnswerTheRecordOfAnotherKey() throws Exception {
    createJobs("UNIQUE", 600);
    database.begin(Database.TRANSACTION_ISOLATION_LEVEL.REPEATABLE_READ);
    try {
      pinIndexAndReplace(300, 1, NEW_N);
      final List<String> rows = query("SELECT q, n FROM Job WHERE q = 2 ORDER BY n");
      assertThat(rows).hasSize(599).allMatch(row -> row.startsWith("2:")).doesNotHaveDuplicates().doesNotContain("2:300");
    } finally {
      database.rollback();
    }
  }

  /** Several keys streamed one after the other: each row once, and the record that took the slot under its own key only. */
  @Test
  void aStreamedLookupOfSeveralKeysAnswersEachRowOnce() throws Exception {
    createJobs("UNIQUE", 600);
    database.begin(Database.TRANSACTION_ISOLATION_LEVEL.REPEATABLE_READ);
    try {
      pinIndexAndReplace(1, 1, NEW_N);
      final List<String> rows = query("SELECT q, n FROM Job WHERE q IN [2, 1]");
      assertThat(rows).doesNotHaveDuplicates().doesNotContain("2:1").contains("1:1", "2:2", "2:600");
      assertThat(rows.stream().filter(row -> row.startsWith("2:"))).hasSize(599);
    } finally {
      database.rollback();
    }
  }

  @Test
  void theOldestJobOfALargeQueueIsNotTheNewest() throws Exception {
    createJobs("UNIQUE", 600);
    database.begin(Database.TRANSACTION_ISOLATION_LEVEL.REPEATABLE_READ);
    try {
      pinIndexAndReplace(1, 2, NEW_N);
      assertThat(query("SELECT q, n FROM Job WHERE q = 2 ORDER BY n LIMIT 1")).containsExactly("2:2");
    } finally {
      database.rollback();
    }
  }

  @Test
  void aRangeDoesNotAnswerARecordOutsideIt() throws Exception {
    createJobs("UNIQUE", 100);
    database.begin(Database.TRANSACTION_ISOLATION_LEVEL.REPEATABLE_READ);
    try {
      pinIndexAndReplace(50, 1, NEW_N);
      for (final String order : new String[] { " ORDER BY n", " ORDER BY n DESC", "" })
        assertThat(query("SELECT q, n FROM Job WHERE q = 2 AND n > 0" + order)).as(order).hasSize(99)
            .allMatch(row -> row.startsWith("2:")).doesNotContain("2:50");
    } finally {
      database.rollback();
    }
  }

  @Test
  void theFirstRowOfARangeIsNotTheNewestJob() throws Exception {
    createJobs("UNIQUE", 100);
    database.begin(Database.TRANSACTION_ISOLATION_LEVEL.REPEATABLE_READ);
    try {
      pinIndexAndReplace(1, 2, NEW_N);
      assertThat(query("SELECT q, n FROM Job WHERE q = 2 AND n > 0 ORDER BY n LIMIT 1")).containsExactly("2:2");
    } finally {
      database.rollback();
    }
  }

  /** The rows of a SKIP are passed over on their entries alone: an entry of a reused slot is no row of the range. */
  @Test
  void aSkipDoesNotCountTheEntryOfAReusedSlot() throws Exception {
    createJobs("UNIQUE", 100);
    database.begin(Database.TRANSACTION_ISOLATION_LEVEL.REPEATABLE_READ);
    try {
      pinIndexAndReplace(5, 1, NEW_N);
      assertThat(query("SELECT q, n FROM Job WHERE q = 2 AND n > 0 ORDER BY n SKIP 10 LIMIT 1")).containsExactly("2:12");
    } finally {
      database.rollback();
    }
  }

  @ParameterizedTest
  @ValueSource(strings = { "UNIQUE", "NOTUNIQUE", "UNIQUE_HASH" })
  void lookupByKeyDoesNotAnswerTheRecordOfAnotherKey(final String index) throws Exception {
    createJobs(index, 100);
    database.begin(Database.TRANSACTION_ISOLATION_LEVEL.REPEATABLE_READ);
    try {
      // a hash index spreads its keys over pages: every page of it is read before the replacement
      for (int n = 1; n <= 100; n++)
        assertThat(jobs(2, n)).hasSize(1);
      // the pages of the bucket are released, as if only the entries had been read
      ((DatabaseInternal) database).getTransaction().unpinPageOf(bucketOfJob(), positionOf(1));

      pinIndexAndReplace(1, 1, NEW_N);

      assertThat(jobs(2, 1)).isEmpty();
      assertThat(jobs(2, 2)).containsExactly("2:2");
      assertThat(jobs(1, NEW_N)).containsExactly("1:" + NEW_N);
    } finally {
      database.rollback();
    }
  }

  /** The key moved to a new record while its old slot went to another key: the index is read again and the key is found. */
  @Test
  void aKeyCreatedAgainElsewhereIsFound() throws Exception {
    createJobs("UNIQUE", 100);
    database.begin(Database.TRANSACTION_ISOLATION_LEVEL.REPEATABLE_READ);
    try {
      pinIndexAndReplace(1, 1, NEW_N);
      inAnotherThread(() -> database.newDocument("Job").set("q", 2).set("n", 1).save());

      assertThat(query("SELECT q, n FROM Job WHERE q = 2 AND n = 1")).containsExactly("2:1");
      assertThat(jobs(2, 1)).containsExactly("2:1");
    } finally {
      database.rollback();
    }
  }

  /** #14558: a record an earlier statement read keeps its value, although the lookup finds another entry stale. */
  @Test
  void aRecordReadEarlierKeepsItsValue() throws Exception {
    createJobs("UNIQUE", 100);
    database.command("sql", "CREATE PROPERTY Job.v INTEGER");
    database.begin(Database.TRANSACTION_ISOLATION_LEVEL.REPEATABLE_READ);
    try {
      pinIndexAndReplace(1, 1, NEW_N);
      final RID read = ridOf(2, 2);
      assertThat(database.lookupByRID(read, true).asDocument().getInteger("v")).isNull();
      inAnotherThread(() -> database.lookupByRID(read, true).asDocument().modify().set("v", 1).save());

      assertThat(query("SELECT q, n FROM Job WHERE q = 2")).hasSize(99);
      assertThat(jobs(2, 1)).isEmpty();
      assertThat(database.lookupByRID(read, true).asDocument().getInteger("v")).isNull();
    } finally {
      database.rollback();
    }
  }

  /** The record is checked against its key as the index holds it: no key type, modifier or collation may lose a row to the check. */
  @Test
  void everyKeyTypeIsStillFound() {
    final Map<Type, Object[]> values = new LinkedHashMap<>();
    values.put(Type.STRING, new Object[] { "Abc", "\u00e8\ud83d\ude00", "" });
    values.put(Type.BOOLEAN, new Object[] { true, false });
    values.put(Type.BYTE, new Object[] { (byte) 1, 2 });
    values.put(Type.SHORT, new Object[] { (short) 1, 300 });
    values.put(Type.INTEGER, new Object[] { 1, "2", 3L });
    values.put(Type.LONG, new Object[] { 1L, Long.MAX_VALUE, 5 });
    values.put(Type.FLOAT, new Object[] { 0.1f, 0.1d, -0.0f });
    values.put(Type.DOUBLE, new Object[] { 0.1d, 0.3f, 7 });
    values.put(Type.DECIMAL, new Object[] { new BigDecimal("19.90"), 0.1d, 3 });
    values.put(Type.DATE, new Object[] { LocalDate.of(2026, 1, 2), "2026-01-03" });
    values.put(Type.DATETIME, new Object[] { LocalDateTime.of(2026, 1, 2, 3, 4, 5, 678_000_000), LocalDateTime.of(1960, 1, 1, 0, 0) });
    values.put(Type.DATETIME_SECOND, new Object[] { LocalDateTime.of(2026, 1, 2, 3, 4, 5) });
    values.put(Type.DATETIME_MICROS, new Object[] { LocalDateTime.of(2026, 1, 2, 3, 4, 5, 678_912_000) });
    values.put(Type.DATETIME_NANOS, new Object[] { LocalDateTime.of(2026, 1, 2, 3, 4, 5, 678_912_345) });
    values.put(Type.LIST, new Object[] { List.of(1, 2), List.of("a", "b") });

    for (final Map.Entry<Type, Object[]> entry : values.entrySet())
      for (final String index : new String[] { "NOTUNIQUE", "NOTUNIQUE_HASH" }) {
        if (entry.getKey() == Type.LIST && index.endsWith("HASH"))
          // no key type of a hash index
          continue;
        final String type = "T_" + entry.getKey() + "_" + index;
        database.command("sql", "CREATE DOCUMENT TYPE " + type + " BUCKETS 1");
        database.command("sql", "CREATE PROPERTY " + type + ".k " + entry.getKey());
        database.command("sql", "CREATE INDEX ON " + type + " (k) " + index + " NULL_STRATEGY INDEX");
        database.transaction(() -> {
          for (final Object value : entry.getValue())
            database.newDocument(type).set("k", value).save();
        });
        assertSameRowsAtBothLevels(type, entry.getValue());
      }
  }

  @Test
  void undeclaredFoldedAndExpandedKeysAreStillFound() {
    database.command("sql", "CREATE DOCUMENT TYPE Folded BUCKETS 1");
    database.command("sql", "CREATE PROPERTY Folded.k STRING");
    database.command("sql", "CREATE PROPERTY Folded.tags LIST OF STRING");
    database.command("sql", "CREATE PROPERTY Folded.m MAP");
    database.command("sql", "CREATE INDEX ON Folded (k COLLATE ci) NOTUNIQUE");
    database.command("sql", "CREATE INDEX ON Folded (tags BY ITEM) NOTUNIQUE");
    database.command("sql", "CREATE INDEX ON Folded (m BY KEY) NOTUNIQUE");
    database.transaction(() -> database.newDocument("Folded").set("k", "AbC").set("tags", List.of("x", "y"))
        .set("m", Map.of("a", 1, "b", 2)).save());

    database.begin(Database.TRANSACTION_ISOLATION_LEVEL.REPEATABLE_READ);
    try {
      for (int run = 0; run < 2; run++)
        for (final String where : new String[] { "k = 'AbC'", "k.toLowerCase() = 'abc'", "tags CONTAINS 'y'", "tags CONTAINS 'x'",
            "m CONTAINSKEY 'b'" })
          assertThat(count("SELECT FROM Folded WHERE " + where)).as(where).isEqualTo(1);
      for (final String key : new String[] { "abc", "ABC" }) {
        final IndexCursor cursor = database.lookupByKey("Folded", "k", key);
        assertThat(cursor.hasNext()).as(key).isTrue();
      }
    } finally {
      database.rollback();
    }
  }

  /** What the transaction wrote itself is found under the key its indexes hold, also with a value assigned after the save. */
  @Test
  void theRecordsTheTransactionWroteAreStillFound() {
    createJobs("UNIQUE", 10);
    database.begin(Database.TRANSACTION_ISOLATION_LEVEL.REPEATABLE_READ);
    try {
      final MutableDocument updated = database.lookupByRID(ridOf(2, 1), true).asDocument().modify();
      updated.set("n", 1_001).save();
      assertThat(jobs(2, 1)).isEmpty();
      assertThat(jobs(2, 1_001)).hasSize(1);
      updated.set("n", 1_002);
      assertThat(jobs(2, 1_001)).hasSize(1);
      assertThat(count("SELECT FROM Job WHERE q = 2 AND n = 1001")).isEqualTo(1);
      updated.set("n", 1_001);

      final MutableDocument created = database.newDocument("Job").set("q", 2).set("n", 2_000).save();
      created.set("n", 2_001);
      assertThat(jobs(2, 2_000)).hasSize(1);
      assertThat(count("SELECT FROM Job WHERE q = 2 AND n = 2000")).isEqualTo(1);
    } finally {
      database.rollback();
    }
  }

  /** A listener that answers other values than the stored ones (a decryption): the index holds the stored ones (#12579). */
  @Test
  void aRecordAListenerRewritesOnReadIsStillFound() {
    createJobs("UNIQUE", 10);
    final AfterRecordReadListener listener = record -> {
      final Document document = record.asDocument();
      return document.getInteger("q") == 2 ? document.modify().set("n", document.getInteger("n") + 500) : record;
    };
    database.getSchema().getType("Job").getEvents().registerListener(listener);
    try {
      database.begin(Database.TRANSACTION_ISOLATION_LEVEL.REPEATABLE_READ);
      try {
        assertThat(jobs(1, 1)).hasSize(1);
        assertThat(jobs(2, 3)).containsExactly("2:503");
        assertThat(query("SELECT q, n FROM Job WHERE q = 2 AND n = 3")).containsExactly("2:503");
      } finally {
        database.rollback();
      }
    } finally {
      database.getSchema().getType("Job").getEvents().unregisterListener(listener);
    }
  }

  private void assertSameRowsAtBothLevels(final String type, final Object[] values) {
    final List<Long> expected = new ArrayList<>();
    database.begin();
    try {
      for (final Object value : values)
        addCounts(type, value, expected);
    } finally {
      database.rollback();
    }
    assertThat(expected).as(type).anyMatch(found -> found > 0);

    final List<Long> found = new ArrayList<>();
    database.begin(Database.TRANSACTION_ISOLATION_LEVEL.REPEATABLE_READ);
    try {
      database.scanType(type, false, record -> true);
      for (final Object value : values)
        addCounts(type, value, found);
    } finally {
      database.rollback();
    }
    assertThat(found).as(type).isEqualTo(expected);
  }

  private void addCounts(final String type, final Object value, final List<Long> counts) {
    try (final ResultSet rs = database.query("sql", "SELECT FROM " + type + " WHERE k = ?", value)) {
      counts.add(rs.stream().count());
    }
    long byKey = 0;
    for (final IndexCursor cursor = database.lookupByKey(type, "k", value); cursor.hasNext(); cursor.next())
      ++byKey;
    counts.add(byKey);
  }

  private int bucketOfJob() {
    return database.getSchema().getType("Job").getBuckets(false).getFirst().getFileId();
  }

  private long positionOf(final int n) {
    return ridOf(2, n).getPosition();
  }

  private RID ridOf(final int q, final int n) {
    return database.lookupByKey("Job", new String[] { "q", "n" }, new Object[] { q, n }).next().getIdentity();
  }

  private List<String> jobs(final int q, final int n) {
    final List<String> found = new ArrayList<>();
    for (final Identifiable job : database.lookupByKey("Job", new String[] { "q", "n" }, new Object[] { q, n })) {
      final Document document = job.asDocument();
      found.add(document.getInteger("q") + ":" + document.getInteger("n"));
    }
    return found;
  }

  private List<String> query(final String sql) {
    final List<String> rows = new ArrayList<>();
    try (final ResultSet rs = database.query("sql", sql)) {
      while (rs.hasNext()) {
        final Result row = rs.next();
        rows.add(row.<Object>getProperty("q") + ":" + row.<Object>getProperty("n"));
      }
    }
    return rows;
  }

  private long count(final String sql) {
    try (final ResultSet rs = database.query("sql", sql)) {
      return rs.stream().count();
    }
  }

  @ParameterizedTest
  @EnumSource(Database.TRANSACTION_ISOLATION_LEVEL.class)
  void aFullTextSearchOverlappedByACommitChecksItsRows(final Database.TRANSACTION_ISOLATION_LEVEL level) throws Exception {
    database.command("sql", "CREATE DOCUMENT TYPE Note BUCKETS 1");
    database.command("sql", "CREATE PROPERTY Note.body STRING");
    database.command("sql", "CREATE INDEX ON Note (body) FULL_TEXT");
    database.transaction(() -> {
      for (int i = 0; i < 6_000; i++)
        database.newDocument("Note").set("body", "java n" + i).save();
    });

    final List<String> wrong = new ArrayList<>();
    database.begin(level);
    try (final ResultSet rows = database.query("sql", "SELECT body FROM Note WHERE body CONTAINSTEXT 'java'")) {
      rows.next();
      // while the search is read, three notes with the word are deleted, and notes without it take their slots
      for (final int n : new int[] { 100, 3_000, 5_900 }) {
        inAnotherThread(() -> database.command("sql", "DELETE FROM Note WHERE body = ?", "java n" + n));
        inAnotherThread(() -> database.newDocument("Note").set("body", "cobol n" + n).save());
      }
      while (rows.hasNext()) {
        final String body = rows.next().getProperty("body");
        if (!body.startsWith("java"))
          wrong.add(body);
      }
    } finally {
      database.rollback();
    }
    assertThat(wrong).isEmpty();
  }

  private void inAnotherThread(final Runnable work) throws InterruptedException {
    final AtomicReference<Throwable> error = new AtomicReference<>();
    final Thread thread = new Thread(() -> {
      try {
        database.transaction(work::run);
      } catch (final Throwable t) {
        error.set(t);
      }
    });
    thread.start();
    thread.join(30_000);
    assertThat(thread.isAlive()).isFalse();
    assertThat(error.get()).isNull();
  }
}
