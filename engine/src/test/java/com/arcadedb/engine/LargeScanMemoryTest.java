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
package com.arcadedb.engine;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.Document;
import com.arcadedb.database.RID;
import com.arcadedb.database.Record;
import com.arcadedb.event.AfterRecordReadListener;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.sun.management.ThreadMXBean;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.lang.management.ManagementFactory;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Iterator;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #16310: a scan of a type larger than the page cache keeps the cache within its cap, and reads through memory it uses again, so
 * that a filter that rejects almost everything does not fill the heap with page images and record buffers.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class LargeScanMemoryTest {
  private static final long MB              = 1024 * 1024;
  private static final int  CACHE_MB        = 8;
  private static final int  SMALL_RECORDS   = 40_000;
  private static final int  SMALL_SIZE      = 1_000;
  private static final int  LARGE_RECORDS   = 200;
  private static final int  LARGE_SIZE      = 200_000;
  private static final int  HUGE_SIZE       = 3_000_000;
  private static final int  HUGE_RECORDS    = 6;

  private final DatabaseFactory factory = new DatabaseFactory("./target/databases/LargeScanMemoryTest");
  private       Database        database;

  @BeforeEach
  void create() {
    GlobalConfiguration.MAX_PAGE_RAM.setValue(CACHE_MB);
    if (factory.exists())
      factory.open().drop();
    database = factory.create();
    assertThat(PageManager.INSTANCE.getStats().maxRAM).as("no other database keeps the page manager open").isEqualTo(CACHE_MB * MB);

    fill("Small", SMALL_RECORDS, SMALL_SIZE, 5_000);
    fill("Large", LARGE_RECORDS, LARGE_SIZE, 50);
    fill("Huge", HUGE_RECORDS, HUGE_SIZE, 2);
    reopen();
  }

  @AfterEach
  void drop() {
    PageManager.TEST_LOADED_IMAGE_HOOK = null;
    if (database != null) {
      if (database.isTransactionActive())
        database.rollback();
      database.drop();
    }
    factory.close();
    GlobalConfiguration.MAX_PAGE_RAM.reset();
    GlobalConfiguration.QUERY_PARALLEL_SCAN.reset();
  }

  @Test
  void theCacheStaysAtItsCap() throws Exception {
    // A TWENTIETH OVER THE CAP BEFORE THE EVICTION, PLUS THE PAGE EACH THREAD WAS BRINGING IN
    final long limit = CACHE_MB * MB * 125 / 100;
    for (final boolean parallel : new boolean[] { false, true }) {
      GlobalConfiguration.QUERY_PARALLEL_SCAN.setValue(parallel);
      reopen();
      final AtomicLong highest = new AtomicLong();
      final AtomicBoolean stop = new AtomicBoolean();
      final Thread watcher = new Thread(() -> {
        while (!stop.get()) {
          highest.accumulateAndGet(PageManager.INSTANCE.getStats().readCacheRAM, Math::max);
          LockSupport.parkNanos(100_000);
        }
      });
      watcher.start();
      try {
        for (final String type : List.of("Small", "Large", "Huge"))
          for (int i = 0; i < 2; i++)
            assertThat(count("select from " + type + " where id < 0")).isZero();
      } finally {
        stop.set(true);
        watcher.join();
      }
      assertThat(highest.get()).as("parallel=" + parallel).isLessThan(limit);
      assertThat(PageManager.INSTANCE.getStats().readCacheRAM).as("the cache is in use, parallel=" + parallel).isGreaterThan(CACHE_MB * MB / 2);
    }
  }

  /** The other readers, which do not go through the ring of a scan, are held to the cap too. */
  @Test
  void manyReadersOfScatteredPagesStayWithinTheHardCap() throws Exception {
    final List<RID> rids = new ArrayList<>();
    try (final ResultSet rs = database.query("sql", "select @rid as r from Small")) {
      while (rs.hasNext())
        rids.add(rs.next().getProperty("r"));
    }
    final AtomicLong highest = new AtomicLong();
    final AtomicReference<Throwable> failure = new AtomicReference<>();
    final List<Thread> readers = new ArrayList<>();
    for (int t = 0; t < 8; t++) {
      final int first = t;
      final Thread reader = new Thread(() -> {
        try {
          for (int i = first; i < rids.size(); i += 7) {
            database.lookupByRID(rids.get(i), true);
            highest.accumulateAndGet(PageManager.INSTANCE.getStats().readCacheRAM, Math::max);
          }
        } catch (final Throwable e) {
          failure.set(e);
        }
      });
      readers.add(reader);
      reader.start();
    }
    for (final Thread reader : readers)
      reader.join();
    assertThat(failure.get()).isNull();
    // A TWENTIETH OVER THE CAP BEFORE THE EVICTION, PLUS THE PAGE EACH READER WAS BRINGING IN
    assertThat(highest.get()).isLessThan(CACHE_MB * MB * 125 / 100);
  }

  /** The bytes the thread allocates are measured, not the heap, which depends on the collector. */
  @Test
  void aFilteredScanAllocatesAFractionOfWhatItReads() {
    GlobalConfiguration.QUERY_PARALLEL_SCAN.setValue(false);
    reopen();
    // FILLS THE CACHE, AND LOADS THE CLASSES
    count("select from Small where id < 0");

    final long largeBytes = allocatedBy(() -> assertThat(count("select from Large where id < 0")).isZero());
    assertThat(largeBytes).as("read " + LARGE_RECORDS * LARGE_SIZE).isLessThan((long) LARGE_RECORDS * LARGE_SIZE / 3);
  }

  @Test
  void matchedRecordsAreNotOverwrittenByTheRestOfTheScan() {
    for (final boolean parallel : new boolean[] { false, true }) {
      GlobalConfiguration.QUERY_PARALLEL_SCAN.setValue(parallel);
      for (final String type : List.of("Small", "Large", "Huge")) {
        reopen();
        final int records = recordsOf(type);
        for (final String where : List.of("slot = 3", "id >= 0", "slot = 3 or id between 1 and 4", "not (slot <> 3)")) {
          final List<Result> kept = new ArrayList<>();
          try (final ResultSet rs = database.query("sql", "select from " + type + " where " + where)) {
            while (rs.hasNext())
              kept.add(rs.next());
          }
          int expected = 0;
          for (int id = 0; id < records; id++)
            if (switch (where) {
              case "id >= 0" -> true;
              case "slot = 3 or id between 1 and 4" -> id % 10 == 3 || id >= 1 && id <= 4;
              default -> id % 10 == 3;
            })
              ++expected;
          assertThat(kept).as(type + " " + where).hasSize(expected);
          for (final Result row : kept)
            checkRecord(type, row.getProperty("id"), row.getProperty("text"));
        }
      }
    }
  }

  /** A consumer that gives nothing back, in both directions. */
  @Test
  void aPlainIteratorReturnsEveryRecordIntact() {
    for (final String type : List.of("Small", "Large", "Huge")) {
      final Bucket bucket = database.getSchema().getType(type).getBuckets(false).getFirst();
      for (final boolean forward : new boolean[] { true, false }) {
        final List<Record> kept = new ArrayList<>();
        final Iterator<Record> iterator = forward ? bucket.iterator() : bucket.inverseIterator();
        while (iterator.hasNext())
          kept.add(iterator.next());
        assertThat(kept).hasSize(recordsOf(type));
        for (final Record record : kept)
          checkRecord(type, record.asDocument().getInteger("id"), record.asDocument().getString("text"));
      }
    }
  }

  @Test
  void aListenerThatKeepsTheRecordsFindsThemIntact() {
    final List<Document> seen = new ArrayList<>();
    final AfterRecordReadListener listener = record -> {
      if (record instanceof Document document)
        seen.add(document);
      return record;
    };
    GlobalConfiguration.QUERY_PARALLEL_SCAN.setValue(false);
    reopen();
    database.getEvents().registerListener(listener);
    try {
      assertThat(count("select from Large where id < 0")).isZero();
      assertThat(count("select from Small where id < 0")).isZero();
    } finally {
      database.getEvents().unregisterListener(listener);
    }
    assertThat(seen).hasSize(LARGE_RECORDS + SMALL_RECORDS);
    for (final Document document : seen)
      checkRecord(document.getTypeName(), document.getInteger("id"), document.getString("text"));
  }

  /** The listener looks other records of the same type up while the scan reads its batch: those are kept too. */
  @Test
  void theRecordsLookedUpByAListenerDuringTheScanStayIntact() {
    GlobalConfiguration.QUERY_PARALLEL_SCAN.setValue(false);
    reopen();
    final List<Document> kept = new ArrayList<>();
    final AtomicBoolean nested = new AtomicBoolean();
    for (final String type : List.of("Large", "Small")) {
      final AfterRecordReadListener listener = record -> {
        if (nested.compareAndSet(false, true))
          try {
            final long position = record.getIdentity().getPosition();
            if (position % 7 == 0 && position > 0)
              kept.add(database.iterateType(type, false).next().asDocument(true));
            kept.add(database.lookupByRID(record.getIdentity(), true).asDocument(true));
          } finally {
            nested.set(false);
          }
        return record;
      };
      database.getEvents().registerListener(listener);
      try {
        assertThat(count("select from " + type + " where id < 0")).isZero();
      } finally {
        database.getEvents().unregisterListener(listener);
      }
    }
    assertThat(kept).hasSizeGreaterThan(LARGE_RECORDS + SMALL_RECORDS);
    for (final Document document : kept)
      checkRecord(document.getTypeName(), document.getInteger("id"), document.getString("text"));
  }

  @Test
  void aListenerThatUnregistersItselfKeepsItsRecord() {
    GlobalConfiguration.QUERY_PARALLEL_SCAN.setValue(false);
    for (final String type : List.of("Large", "Small", "Huge")) {
      reopen();
      final List<Document> kept = new ArrayList<>();
      final AfterRecordReadListener[] listener = new AfterRecordReadListener[1];
      listener[0] = record -> {
        kept.add((Document) record);
        database.getEvents().unregisterListener(listener[0]);
        return record;
      };
      database.getEvents().registerListener(listener[0]);
      assertThat(count("select from " + type + " where id < 0")).isZero();
      assertThat(kept).hasSize(1);
      checkRecord(type, kept.getFirst().getInteger("id"), kept.getFirst().getString("text"));
    }
  }

  @Test
  void repeatableReadKeepsWhatItRead() {
    database.setTransactionIsolationLevel(Database.TRANSACTION_ISOLATION_LEVEL.REPEATABLE_READ);
    database.transaction(() -> {
      for (int i = 0; i < 2; i++) {
        final List<Result> kept = new ArrayList<>();
        try (final ResultSet rs = database.query("sql", "select from Large where slot = 3")) {
          while (rs.hasNext())
            kept.add(rs.next());
        }
        assertThat(kept).hasSize(LARGE_RECORDS / 10);
        for (final Result row : kept)
          checkRecord("Large", row.getProperty("id"), row.getProperty("text"));
      }
    });
    database.setTransactionIsolationLevel(Database.TRANSACTION_ISOLATION_LEVEL.READ_COMMITTED);
  }

  /** The pages of the ring must not be older than the last commit, nor mix two of them in a record. */
  @Test
  void scansSeeWholeCommittedRecordsWhileTheyAreRewritten() throws Exception {
    final AtomicBoolean stop = new AtomicBoolean();
    final AtomicReference<Throwable> failure = new AtomicReference<>();
    final Thread writer = new Thread(() -> {
      try {
        for (int round = 1; !stop.get(); round++) {
          final int id = round * 7 % LARGE_RECORDS;
          final char letter = (char) ('A' + round % 26);
          database.transaction(() -> {
            final char[] text = new char[LARGE_SIZE];
            Arrays.fill(text, letter);
            database.command("sql", "update Large set text = ? where id = ?", new String(text), id).close();
          }, true, 20);
        }
      } catch (final Throwable e) {
        failure.set(e);
      }
    });
    writer.start();
    try {
      for (int i = 0; i < 15; i++)
        try (final ResultSet rs = database.query("sql", "select from Large where id >= 0")) {
          int rows = 0;
          while (rs.hasNext()) {
            final Result row = rs.next();
            final String text = row.getProperty("text");
            assertThat(text).hasSize(LARGE_SIZE);
            if (Character.isUpperCase(text.charAt(0)))
              assertThat(text.chars().allMatch(c -> c == text.charAt(0))).isTrue();
            else
              checkRecord("Large", row.getProperty("id"), text);
            ++rows;
          }
          assertThat(rows).isEqualTo(LARGE_RECORDS);
        }
    } finally {
      stop.set(true);
      writer.join();
    }
    assertThat(failure.get()).isNull();
  }

  /** A page of the ring that a commit replaced is read again, by the very scan that holds it. */
  @Test
  void aPageOfTheRingIsReadAgainAfterACommit() throws Exception {
    count("select from Small where id < 0");
    final LocalBucket bucket = (LocalBucket) database.getSchema().getType("Small").getBuckets(false).getFirst();
    final DatabaseInternal internal = (DatabaseInternal) database;
    final RID rid = bucket.iterator().next().getIdentity();
    final PageManager pages = internal.getPageManager();

    // A PAGE THE CACHE DOES NOT HAVE
    pages.removeAllReadPagesOfDatabase(database);
    count("select from Large where id < 0");
    final PageId pageId = new PageId(internal, bucket.getFileId(), 0);
    final ScanBuffers buffers = new ScanBuffers(this, internal, bucket.getFileId(), bucket.getPageSize(), true, false);
    final ScanBuffers previous = PageManager.enterScan(buffers);
    try {
      final BasePage first = pages.getSharedPageForTransientReads(pageId, bucket.getPageSize());
      assertThat(buffers.get(pageId)).as("read into the ring, the cache is full").isNotNull();
      assertThat(pages.getSharedPageForTransientReads(pageId, bucket.getPageSize())).isSameAs(first);

      final Thread writer = new Thread(() -> database.transaction(() -> rid.asDocument().modify().set("slot", 77).save()));
      writer.start();
      writer.join();
      assertThat(pages.getSharedPageForTransientReads(pageId, bucket.getPageSize()).getVersion()).isGreaterThan(first.getVersion());
    } finally {
      PageManager.exitScan(previous);
      buffers.release();
    }
  }

  private void fill(final String type, final int records, final int size, final int perTransaction) {
    database.getSchema().buildDocumentType().withName(type).withTotalBuckets(1).create();
    for (int from = 0; from < records; from += perTransaction) {
      final int base = from;
      database.transaction(() -> {
        for (int id = base; id < Math.min(records, base + perTransaction); id++)
          database.newDocument(type).set("id", id).set("slot", id % 10).set("text", textOf(id, size)).save();
      });
    }
  }

  private static String textOf(final int id, final int size) {
    final char[] text = new char[size];
    for (int i = 0; i < size; i++)
      text[i] = (char) ('a' + (id * 31 + i / 100) % 26);
    return new String(text);
  }

  private static void checkRecord(final String type, final int id, final String text) {
    final int size = switch (type) {
      case "Small" -> SMALL_SIZE;
      case "Large" -> LARGE_SIZE;
      default -> HUGE_SIZE;
    };
    if (!text.equals(textOf(id, size)))
      throw new AssertionError("The content of record " + id + " was overwritten");
  }

  private static int recordsOf(final String type) {
    return switch (type) {
      case "Small" -> SMALL_RECORDS;
      case "Large" -> LARGE_RECORDS;
      default -> HUGE_RECORDS;
    };
  }

  private void reopen() {
    if (database != null)
      database.close();
    database = factory.open();
  }

  private int count(final String query) {
    int rows = 0;
    try (final ResultSet rs = database.query("sql", query)) {
      for (; rs.hasNext(); rs.next())
        ++rows;
    }
    return rows;
  }

  private static long allocatedBy(final Runnable task) {
    final ThreadMXBean threads = (ThreadMXBean) ManagementFactory.getThreadMXBean();
    final long before = threads.getCurrentThreadAllocatedBytes();
    task.run();
    return threads.getCurrentThreadAllocatedBytes() - before;
  }
}
