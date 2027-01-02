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
package com.arcadedb.index.lsm;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.TestHelper;
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.LocalDatabase;
import com.arcadedb.database.RID;
import com.arcadedb.index.IndexCursor;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.Schema;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.ByteBuffer;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.Calendar;
import java.util.Collections;
import java.util.Date;
import java.util.List;
import java.util.Random;
import java.util.TreeSet;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

/** The first row of a table that works as a queue is not found behind the deleted keys of all rows before it. */
class LSMTreeIndexDeadRunsTest extends TestHelper {
  private static final int FEW = 2 * LSMTreeIndexDeadRuns.MIN_DEAD_KEYS;

  @BeforeEach
  @Override
  public void beforeTest() {
    // no compaction but those a test asks for
    database.getConfiguration().setValue(GlobalConfiguration.INDEX_COMPACTION_MIN_PAGES_SCHEDULE, 0);
  }

  private void createQueue(final boolean unique, final int pageSize) {
    database.command("sql", "CREATE DOCUMENT TYPE Queue BUCKETS 1");
    database.command("sql", "CREATE PROPERTY Queue.lane INTEGER");
    database.command("sql", "CREATE PROPERTY Queue.id INTEGER");
    database.getSchema().buildTypeIndex("Queue", new String[] { "lane", "id" }).withType(Schema.INDEX_TYPE.LSM_TREE)
        .withUnique(unique).withPageSize(pageSize).create();
  }

  private LSMTreeIndex index() {
    return (LSMTreeIndex) ((TypeIndex) database.getSchema().getIndexByName("Queue[lane,id]")).getIndexesOnBuckets()[0];
  }

  private void add(final int lane, final int from, final int to) {
    for (int id = from; id < to; id++)
      database.newDocument("Queue").set("lane", lane).set("id", id).save();
  }

  /** The first id of the lane, -1 for none. */
  private int first(final int lane, final boolean ascending) {
    final IndexCursor cursor = index().range(ascending, new Object[] { lane }, true, new Object[] { lane }, true);
    try {
      return cursor.hasNext() ? cursor.next().asDocument().getInteger("id") : -1;
    } finally {
      cursor.close();
    }
  }

  /** How many deleted keys the scans of the action passed. */
  private long passed(final Runnable action) {
    final LSMTreeIndexDeadRuns runs = index().getMutableIndex().getDeadRuns();
    final long before = runs.getKeysPassedForTesting();
    action.run();
    return runs.getKeysPassedForTesting() - before;
  }

  private void take(final int lane, final boolean ascending, final int expected) {
    database.transaction(() -> {
      assertThat(first(lane, ascending)).isEqualTo(expected);
      database.command("sql", "DELETE FROM Queue WHERE lane = ? AND id = ?", lane, expected);
    });
  }

  private static void inAnotherThread(final Runnable action) {
    final AtomicReference<Throwable> failure = new AtomicReference<>();
    final Thread thread = new Thread(action);
    thread.setUncaughtExceptionHandler((t, e) -> failure.set(e));
    thread.start();
    try {
      thread.join();
    } catch (final InterruptedException e) {
      throw new IllegalStateException(e);
    }
    assertThat(failure.get()).isNull();
  }

  @Tag("slow")
  @ParameterizedTest
  @CsvSource({ "true,true", "true,false", "false,true", "false,false" })
  void theFirstRowCostsTheSameAfterTenDeletesAndAfterTenThousand(final boolean unique, final boolean ascending) {
    createQueue(unique, 64 * 1024);
    database.transaction(() -> {
      add(1, 0, 10_100);
      add(2, 0, 10_100);
    });
    final long[] most = new long[1];
    for (int i = 0; i < 10_000; i++) {
      final int id = ascending ? i : 10_099 - i;
      most[0] = Math.max(most[0], passed(() -> take(1, ascending, id)));
      if (i == 10)
        assertThat(most[0]).isLessThanOrEqualTo(FEW);
    }
    assertThat(index().getMutableIndex().getTotalPages()).isGreaterThan(3);
    assertThat(most[0]).isLessThanOrEqualTo(FEW);
    // the lane beside it, and the other end of this one
    assertThat(first(2, ascending)).isEqualTo(ascending ? 0 : 10_099);
    assertThat(first(1, !ascending)).isEqualTo(ascending ? 10_099 : 0);
  }

  @Test
  void aQueryTakesTheFirstRowWithoutPassingTheDeletedOnes() {
    createQueue(true, 64 * 1024);
    database.transaction(() -> add(1, 0, 1_100));
    long last = 0;
    for (int i = 0; i < 1_000; i++) {
      final int id = i;
      last = passed(() -> database.transaction(() -> {
        try (final ResultSet row = database.query("sql", "SELECT id FROM Queue WHERE lane = 1 ORDER BY id ASC LIMIT 1")) {
          assertThat(row.next().<Integer>getProperty("id")).isEqualTo(id);
        }
        database.command("sql", "DELETE FROM Queue WHERE lane = 1 AND id = " + id);
      }));
    }
    assertThat(last).isLessThanOrEqualTo(FEW);
  }

  @Test
  void aSmallerKeyThatCameSinceIsFound() {
    createQueue(true, 4 * 1024);
    database.transaction(() -> add(1, 0, 2_000));
    database.transaction(() -> database.command("sql", "DELETE FROM Queue WHERE id < 1000"));
    assertThat(passed(() -> assertThat(first(1, true)).isEqualTo(1_000))).isEqualTo(1_000);
    assertThat(passed(() -> assertThat(first(1, true)).isEqualTo(1_000))).isZero();

    // of another transaction
    inAnotherThread(() -> database.transaction(() -> add(1, 500, 501)));
    assertThat(first(1, true)).isEqualTo(500);
    database.transaction(() -> database.command("sql", "DELETE FROM Queue WHERE id = 500"));
    assertThat(first(1, true)).isEqualTo(1_000);
    assertThat(passed(() -> assertThat(first(1, true)).isEqualTo(1_000))).isZero();

    // of this one, which is then rolled back
    database.begin();
    add(1, 7, 8);
    assertThat(first(1, true)).isEqualTo(7);
    database.rollback();
    assertThat(passed(() -> assertThat(first(1, true)).isEqualTo(1_000))).isZero();

    // a page that was not there when the run was found
    final int pages = index().getMutableIndex().getTotalPages();
    database.transaction(() -> add(1, 2_000, 3_000));
    assertThat(index().getMutableIndex().getTotalPages()).isGreaterThan(pages);
    assertThat(passed(() -> assertThat(first(1, true)).isEqualTo(1_000))).isZero();
    database.transaction(() -> add(1, 3, 4));
    assertThat(first(1, true)).isEqualTo(3);
  }

  @Test
  void whatATransactionDeletedIsNotTakenForDeletedByTheOthers() {
    createQueue(true, 64 * 1024);
    database.transaction(() -> add(1, 0, 200));
    database.begin();
    database.command("sql", "DELETE FROM Queue WHERE id < 100");
    assertThat(first(1, true)).isEqualTo(100);
    inAnotherThread(() -> assertThat(first(1, true)).isZero());
    database.rollback();
    assertThat(first(1, true)).isZero();
  }

  @Test
  void aChangeOfThePagesThatIsRolledBackLeavesNoRunBehind() {
    createQueue(false, 64 * 1024);
    database.transaction(() -> add(1, 0, 200));
    database.begin();
    // on the pages, as a commit writes them, and not among the changes that wait for it
    for (int id = 0; id < 100; id++)
      index().getMutableIndex().remove(new Object[] { 1, id });
    assertThat(first(1, true)).isEqualTo(100);
    database.rollback();
    // as many entries as the ones that were taken back, and none of them deletes a key
    database.transaction(() -> add(1, 0, 100));
    assertThat(first(1, true)).isZero();
  }

  @Test
  void aTransactionThatReadsAnOlderStateKeepsIt() {
    createQueue(true, 64 * 1024);
    database.transaction(() -> add(1, 0, 200));
    database.begin(Database.TRANSACTION_ISOLATION_LEVEL.REPEATABLE_READ);
    assertThat(first(1, true)).isZero();
    inAnotherThread(() -> {
      database.transaction(() -> database.command("sql", "DELETE FROM Queue WHERE id < 100"));
      assertThat(first(1, true)).isEqualTo(100);
      assertThat(passed(() -> assertThat(first(1, true)).isEqualTo(100))).isZero();
    });
    final IndexCursor cursor = index().range(true, new Object[] { 1 }, true, new Object[] { 1 }, true);
    assertThat(cursor.hasNext()).isTrue();
    cursor.next();
    assertThat(cursor.getKeys()).containsExactly(1, 0);
    database.rollback();
    assertThat(first(1, true)).isEqualTo(100);
  }

  @Test
  void anEmptyQueueIsAskedAgainAndAgain() {
    createQueue(true, 64 * 1024);
    database.transaction(() -> add(1, 0, 1_000));
    database.transaction(() -> database.command("sql", "DELETE FROM Queue"));
    assertThat(passed(() -> assertThat(first(1, true)).isEqualTo(-1))).isEqualTo(1_000);
    assertThat(passed(() -> assertThat(first(1, true)).isEqualTo(-1))).isLessThanOrEqualTo(FEW);
    for (int id = 1_000; id < 1_100; id++) {
      final int next = id;
      database.transaction(() -> add(1, next, next + 1));
      assertThat(passed(() -> take(1, true, next))).isLessThanOrEqualTo(FEW);
      assertThat(passed(() -> assertThat(first(1, true)).isEqualTo(-1))).isLessThanOrEqualTo(FEW);
    }
  }

  @ParameterizedTest
  @ValueSource(longs = { 1, 2, 3, 4, 5, 6 })
  void theAnswersAreThoseOfASet(final long seed) throws Exception {
    final Random random = new Random(seed);
    createQueue(seed % 2 == 0, 4 * 1024);
    final List<TreeSet<Integer>> lanes = List.of(new TreeSet<>(), new TreeSet<>(), new TreeSet<>());
    for (int round = 0; round < 400; round++) {
      final List<TreeSet<Integer>> changed = lanes.stream().map(TreeSet::new).toList();
      database.begin();
      for (int i = random.nextInt(40); i > 0; i--) {
        final int lane = random.nextInt(3);
        final TreeSet<Integer> ids = changed.get(lane);
        final int id = switch (random.nextInt(6)) {
          case 0 -> random.nextInt(2_000);
          case 1 -> ids.isEmpty() ? 1_000 : ids.first() - 1;
          default -> ids.isEmpty() ? 1_000 : ids.last() + 1;
        };
        if (ids.add(id))
          add(lane, id, id + 1);
      }
      for (int i = random.nextInt(40); i > 0; i--) {
        final int lane = random.nextInt(3);
        final TreeSet<Integer> ids = changed.get(lane);
        if (ids.isEmpty())
          continue;
        final int id = random.nextInt(4) == 0 ? ids.last() : ids.first();
        ids.remove(id);
        database.command("sql", "DELETE FROM Queue WHERE lane = ? AND id = ?", lane, id);
        if (random.nextInt(4) == 0)
          assertAnswers(changed, random);
      }
      assertAnswers(changed, random);
      if (random.nextInt(4) == 0)
        database.rollback();
      else {
        database.commit();
        for (int lane = 0; lane < 3; lane++) {
          lanes.get(lane).clear();
          lanes.get(lane).addAll(changed.get(lane));
        }
      }
      assertAnswers(lanes, random);
      if (round % 60 == 59) {
        index().scheduleCompaction();
        index().compact();
        assertAnswers(lanes, random);
      }
    }
  }

  private void assertAnswers(final List<TreeSet<Integer>> lanes, final Random random) {
    for (int lane = 0; lane < 3; lane++) {
      final TreeSet<Integer> ids = lanes.get(lane);
      assertThat(first(lane, true)).isEqualTo(ids.isEmpty() ? -1 : ids.first());
      assertThat(first(lane, false)).isEqualTo(ids.isEmpty() ? -1 : ids.last());
      // from an exclusive bound, and to an end that lies before the first live key at times
      final int from = 500 * random.nextInt(4);
      final int to = from + 500 * random.nextInt(4);
      final List<Integer> range = new ArrayList<>(ids.subSet(from, false, Math.max(from + 1, to), true));
      assertThat(ids(true, new Object[] { lane, from }, new Object[] { lane, Math.max(from + 1, to) })).isEqualTo(range);
      Collections.reverse(range);
      if (!ids.contains(from) && !ids.contains(Math.max(from + 1, to)))
        assertThat(ids(false, new Object[] { lane, Math.max(from + 1, to) }, new Object[] { lane, from })).isEqualTo(range);
    }
  }

  private List<Integer> ids(final boolean ascending, final Object[] from, final Object[] to) {
    final List<Integer> ids = new ArrayList<>();
    final IndexCursor cursor = index().range(ascending, from, false, to, true);
    try {
      while (cursor.hasNext()) {
        cursor.next();
        ids.add((Integer) cursor.getKeys()[1]);
      }
    } finally {
      cursor.close();
    }
    return ids;
  }

  /**
   * The live keys are in the compacted series, which the entry counts of a run do not cover: a run that shared its key with the
   * cursor would let a scan start wherever a caller of the cursor moved it.
   */
  @ParameterizedTest
  @ValueSource(booleans = { true, false })
  void aCallerThatChangesTheKeysOfItsCursorChangesNoLaterScan(final boolean ascending) throws Exception {
    createQueue(true, 4 * 1024);
    database.transaction(() -> add(1, 0, 3_000));
    // the last page is not compacted: with another lane in it, all keys of this lane go to the compacted series
    database.transaction(() -> add(0, 0, 1_000));
    assertThat(index().scheduleCompaction()).isTrue();
    assertThat(index().compact()).isTrue();
    database.transaction(() -> database.command("sql", "DELETE FROM Queue WHERE lane = 1 AND " + (ascending ? "id < 100" : "id >= 2900")));
    final int expected = ascending ? 100 : 2_899;

    // the first scan finds the run, the second one starts at it: both hand out the key they got to
    for (int i = 0; i < 2; i++) {
      final IndexCursor cursor = index().range(ascending, new Object[] { 1 }, true, new Object[] { 1 }, true);
      cursor.next();
      assertThat(cursor.getKeys()).containsExactly(1, expected);
      cursor.getKeys()[1] = ascending ? 2_000 : 500;
      cursor.close();
      assertThat(first(1, ascending)).isEqualTo(expected);
    }
  }

  /** A key value that can be changed in place, as a BINARY one, is copied too. */
  @Test
  void aCallerThatChangesTheBytesOfAKeyChangesNoLaterScan() throws Exception {
    database.command("sql", "CREATE DOCUMENT TYPE Blob BUCKETS 1");
    database.command("sql", "CREATE PROPERTY Blob.lane INTEGER");
    database.command("sql", "CREATE PROPERTY Blob.id BINARY");
    database.getSchema().buildTypeIndex("Blob", new String[] { "lane", "id" }).withType(Schema.INDEX_TYPE.LSM_TREE).withUnique(true)
        .withPageSize(4 * 1024).create();
    final LSMTreeIndex index = (LSMTreeIndex) ((TypeIndex) database.getSchema().getIndexByName("Blob[lane,id]")).getIndexesOnBuckets()[0];
    database.transaction(() -> {
      for (int id = 0; id < 3_000; id++)
        database.newDocument("Blob").set("lane", 1).set("id", bytes(id)).save();
    });
    assertThat(index.scheduleCompaction()).isTrue();
    assertThat(index.compact()).isTrue();
    database.transaction(() -> {
      for (int id = 0; id < 100; id++)
        database.command("sql", "DELETE FROM Blob WHERE lane = 1 AND id = ?", (Object) bytes(id));
    });

    for (int i = 0; i < 2; i++) {
      final IndexCursor cursor = index.range(true, new Object[] { 1 }, true, new Object[] { 1 }, true);
      cursor.next();
      final byte[] key = (byte[]) cursor.getKeys()[1];
      assertThat(key).isEqualTo(bytes(100));
      System.arraycopy(bytes(2_000), 0, key, 0, key.length);
      cursor.close();

      final IndexCursor next = index.range(true, new Object[] { 1 }, true, new Object[] { 1 }, true);
      assertThat(next.next().asDocument().getBinary("id")).isEqualTo(bytes(100));
      next.close();
    }

    // an equal bound of new arrays finds the run of the one before
    final LSMTreeIndexDeadRuns runs = index.getMutableIndex().getDeadRuns();
    for (int i = 0; i < 2; i++) {
      final long before = runs.getKeysPassedForTesting();
      final IndexCursor cursor = index.range(true, new Object[] { 1, bytes(0) }, true, new Object[] { 1 }, true);
      assertThat(cursor.next().asDocument().getBinary("id")).isEqualTo(bytes(100));
      cursor.close();
      if (i > 0)
        assertThat(runs.getKeysPassedForTesting()).isEqualTo(before);
    }
  }

  /** A bound that the caller changes once it has the cursor: the run is of the bound the scan started at. */
  @Test
  void aCallerThatReusesTheBytesOfItsBoundChangesNoLaterScan() throws Exception {
    database.command("sql", "CREATE DOCUMENT TYPE Blob BUCKETS 1");
    database.command("sql", "CREATE PROPERTY Blob.lane INTEGER");
    database.command("sql", "CREATE PROPERTY Blob.id BINARY");
    database.getSchema().buildTypeIndex("Blob", new String[] { "lane", "id" }).withType(Schema.INDEX_TYPE.LSM_TREE).withUnique(true)
        .withPageSize(4 * 1024).create();
    final LSMTreeIndex index = (LSMTreeIndex) ((TypeIndex) database.getSchema().getIndexByName("Blob[lane,id]")).getIndexesOnBuckets()[0];
    database.transaction(() -> {
      for (int id = 0; id < 3_000; id++)
        database.newDocument("Blob").set("lane", 1).set("id", bytes(id)).save();
    });
    assertThat(index.scheduleCompaction()).isTrue();
    assertThat(index.compact()).isTrue();
    database.transaction(() -> {
      for (int id = 50; id < 100; id++)
        database.command("sql", "DELETE FROM Blob WHERE lane = 1 AND id = ?", (Object) bytes(id));
    });

    final byte[] bound = bytes(50);
    final IndexCursor cursor = index.range(true, new Object[] { 1, bound }, true, new Object[] { 1 }, true);
    System.arraycopy(bytes(0), 0, bound, 0, bound.length);
    cursor.next();
    cursor.close();

    final IndexCursor later = index.range(true, new Object[] { 1, bytes(0) }, true, new Object[] { 1 }, true);
    assertThat(later.next().asDocument().getBinary("id")).isEqualTo(bytes(0));
    later.close();
  }

  private static byte[] bytes(final int id) {
    return ByteBuffer.allocate(Integer.BYTES).putInt(id).array();
  }

  /** A closed cursor has not looked at every source up to its last dead key, so it leaves no run behind. */
  @ParameterizedTest
  @ValueSource(booleans = { true, false })
  void aCursorAskedAfterItsCloseLeavesNoRunBehind(final boolean ascending) throws Exception {
    createQueue(true, 4 * 1024);
    database.transaction(() -> add(1, 0, 3_000));
    database.transaction(() -> add(0, 0, 1_000));
    assertThat(index().scheduleCompaction()).isTrue();
    assertThat(index().compact()).isTrue();
    // the live key at the start stays in the compacted series, whole keys removed behind it are on the mutable pages
    final int from = ascending ? 100 : 2_800;
    final RID[] removed = new RID[100];
    database.transaction(() -> {
      for (int i = 0; i < removed.length; i++) {
        final Object[] keys = { 1, from + i };
        removed[i] = index().get(keys).next().getIdentity();
        index().remove(keys);
      }
    });
    final int expected = ascending ? 0 : 2_999;

    final IndexCursor cursor = index().range(ascending, new Object[] { 1 }, true, new Object[] { 1 }, true);
    cursor.close();
    assertThat(cursor.hasNext()).isFalse();

    assertThat(first(1, ascending)).isEqualTo(expected);
    // the records are still there: their keys go back for the check of the database at the end
    database.transaction(() -> {
      for (int i = 0; i < removed.length; i++)
        index().put(new Object[] { 1, from + i }, new RID[] { removed[i] });
    });
  }

  /** More bounds than there is room for: some runs make place, not all of them, and an old bound that is found anew drops none. */
  @Test
  void moreBoundsThanThereIsRoomForDoNotDropEveryRun() {
    createQueue(true, 64 * 1024);
    final int bounds = LSMTreeIndexDeadRuns.MAX_RUNS;
    database.transaction(() -> add(1, bounds, bounds + 300));
    database.transaction(() -> database.command("sql", "DELETE FROM Queue WHERE id < ?", bounds + 100));
    final LSMTreeIndexDeadRuns runs = index().getMutableIndex().getDeadRuns();

    for (int from = 0; from < bounds; from++)
      assertThat(firstFrom(from)).isEqualTo(bounds + 100);
    assertThat(runs.getRunsForTesting()).isEqualTo(bounds);

    database.transaction(() -> database.command("sql", "DELETE FROM Queue WHERE id < ?", bounds + 150));
    assertThat(firstFrom(0)).isEqualTo(bounds + 150);
    assertThat(runs.getRunsForTesting()).isEqualTo(bounds);

    assertThat(firstFrom(bounds)).isEqualTo(bounds + 150);
    assertThat(runs.getRunsForTesting()).isBetween(bounds / 2, bounds / 2 + 1);
    for (int from = 0; from <= bounds; from += 97)
      assertThat(firstFrom(from)).isEqualTo(bounds + 150);
  }

  private int firstFrom(final int from) {
    final IndexCursor cursor = index().range(true, new Object[] { 1, from }, true, new Object[] { 1 }, true);
    try {
      cursor.next();
      return (Integer) cursor.getKeys()[1];
    } finally {
      cursor.close();
    }
  }

  /** The remembered key is a date read from a page, in the class the database hands dates out in. */
  @ParameterizedTest
  @ValueSource(classes = { Date.class, Calendar.class, LocalDateTime.class, ZonedDateTime.class, Instant.class })
  void aDateKeyIsReachedAgainInEveryDateImplementation(final Class<?> implementation) {
    database.command("sql", "CREATE DOCUMENT TYPE Due BUCKETS 1");
    database.command("sql", "CREATE PROPERTY Due.day DATE");
    database.command("sql", "CREATE PROPERTY Due.at DATETIME");
    database.command("sql", "CREATE INDEX ON Due (at) UNIQUE");
    database.command("sql", "CREATE INDEX ON Due (day) NOTUNIQUE");
    final LocalDateTime start = LocalDateTime.of(1969, 12, 1, 3, 4, 5);
    database.transaction(() -> {
      for (int i = 0; i < 200; i++)
        database.newDocument("Due").set("at", start.plusDays(i)).set("day", start.toLocalDate().plusDays(i)).set("i", i).save();
    });
    final LocalDatabase local = (LocalDatabase) ((DatabaseInternal) database).getEmbedded();
    local.getSerializer().setDateTimeImplementation(implementation);
    local.getSerializer().setDateImplementation(implementation == Date.class || implementation == Calendar.class ? implementation : LocalDate.class);
    database.transaction(() -> database.command("sql", "DELETE FROM Due WHERE i < 50 OR i >= 150"));

    for (final String property : List.of("at", "day")) {
      final LSMTreeIndex index = (LSMTreeIndex) ((TypeIndex) database.getSchema().getIndexByName("Due[" + property + "]")).getIndexesOnBuckets()[0];
      final LSMTreeIndexDeadRuns runs = index.getMutableIndex().getDeadRuns();
      for (final boolean ascending : new boolean[] { true, false }) {
        long before = 0;
        for (int i = 0; i < 2; i++) {
          before = runs.getKeysPassedForTesting();
          final IndexCursor cursor = index.range(ascending, null, true, null, true);
          assertThat(cursor.next().asDocument().getInteger("i")).isEqualTo(ascending ? 50 : 149);
          cursor.close();
        }
        assertThat(runs.getKeysPassedForTesting()).as("%s, ascending %s", property, ascending).isEqualTo(before);
      }
    }
  }

  @Test
  void aCompactionStartsAnew() throws Exception {
    createQueue(true, 4 * 1024);
    database.transaction(() -> add(1, 0, 3_000));
    database.transaction(() -> database.command("sql", "DELETE FROM Queue WHERE id < 1000"));
    assertThat(first(1, true)).isEqualTo(1_000);
    assertThat(index().scheduleCompaction()).isTrue();
    assertThat(index().compact()).isTrue();
    assertThat(first(1, true)).isEqualTo(1_000);
    for (int id = 1_000; id < 1_200; id++) {
      final int next = id;
      assertThat(passed(() -> take(1, true, next))).isLessThanOrEqualTo(FEW);
    }
    database.transaction(() -> add(1, 10, 11));
    assertThat(first(1, true)).isEqualTo(10);
  }
}
