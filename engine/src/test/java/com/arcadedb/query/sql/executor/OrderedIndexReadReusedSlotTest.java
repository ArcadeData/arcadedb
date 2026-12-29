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
package com.arcadedb.query.sql.executor;

import com.arcadedb.TestHelper;
import com.arcadedb.database.Database.TRANSACTION_ISOLATION_LEVEL;
import com.arcadedb.database.RID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #16020: a statement whose ORDER BY is the order of the index serves a record at the position of the key it holds. A commit that
 * lands while the rows are pulled can move a record to another key of the search, or give the slot of a deleted record to a new one: the
 * entry read before the commit then names a record that belongs elsewhere, and the read is resumed after the last key served.
 * <p>
 * Job {@code i} (1 to {@link #JOBS}) of queue 2 has {@code n = i * 10} and is large enough for the jobs to be on several pages, so a
 * REPEATABLE_READ transaction that pulled the first rows has not pinned the page of the ones in the middle.
 */
class OrderedIndexReadReusedSlotTest extends TestHelper {
  private static final int JOBS   = 600;
  /** A job no row of the first batches is near to, in either direction. */
  private static final int MIDDLE = JOBS / 2;

  /** The searches whose order the planner takes from the index. */
  private enum Shape {
    PREFIX("q = 2", "n"),
    PREFIX_OF_A_LIST("q IN [2, 3]", "q %1$s, n"),
    RANGE("q = 2 AND n > 0", "n"),
    TWO_BOUNDS("q = 2 AND n > 0 AND n < 1000000", "n"),
    BETWEEN("q = 2 AND n BETWEEN 1 AND 1000000", "n"),
    RANGE_OF_ONE_PROPERTY("m >= 0", "m"),
    NOT_NULL("m IS NOT NULL", "m"),
    WHOLE_INDEX(null, "m"),
    WHOLE_INDEX_WITH_NULLS(null, "w");

    private final String where;
    private final String orderBy;

    Shape(final String where, final String orderBy) {
      this.where = where;
      this.orderBy = orderBy;
    }

    private String sql(final boolean asc) {
      final String direction = asc ? "ASC" : "DESC";
      return "SELECT id, n FROM Job" + (where == null ? "" : " WHERE " + where) + " ORDER BY " + orderBy.formatted(direction) + " "
          + direction;
    }
  }

  private static Stream<Arguments> reads() {
    final List<Arguments> reads = new ArrayList<>();
    for (final Shape shape : Shape.values())
      for (final boolean asc : new boolean[] { true, false })
        for (final TRANSACTION_ISOLATION_LEVEL level : TRANSACTION_ISOLATION_LEVEL.values())
          reads.add(Arguments.of(shape, asc, level));
    return reads.stream();
  }

  private static Stream<Arguments> directions() {
    return reads().filter(read -> read.get()[0] == Shape.PREFIX || read.get()[0] == Shape.RANGE);
  }

  /** The case of the issue: 299, 601, 301. */
  @ParameterizedTest
  @MethodSource("reads")
  void aRecordThatTookASlotIsServedAtItsOwnPosition(final Shape shape, final boolean asc, final TRANSACTION_ISOLATION_LEVEL level)
      throws Exception {
    createJobs("UNIQUE");
    // ahead of the read whatever its direction
    final int newN = asc ? JOBS * 10 + 5 : 5;
    final Run run = read(shape.sql(asc), level, 1, () -> replace(MIDDLE, newN));

    final boolean snapshot = readsEveryPageFirst(shape, asc, level);
    final List<Integer> expected = jobs();
    if (!snapshot) {
      expected.remove((Integer) (MIDDLE * 10));
      expected.add(newN);
    }
    assertThat(run.ns).isEqualTo(sorted(expected, asc));
    assertThat(run.step.getResumes()).isEqualTo(snapshot ? 0 : 1);
    assertThat(run.step.getUnsettledEntries()).isZero();
  }

  /** #11790: a record moved inside the range stays a row, at the place of its new key. */
  @ParameterizedTest
  @MethodSource("reads")
  void aRecordMovedAheadIsServedAtItsNewPosition(final Shape shape, final boolean asc, final TRANSACTION_ISOLATION_LEVEL level)
      throws Exception {
    createJobs("NOTUNIQUE");
    final int newN = asc ? MIDDLE * 10 + 1_005 : MIDDLE * 10 - 1_005;
    final Run run = read(shape.sql(asc), level, 1, () -> move(MIDDLE, newN));

    final List<Integer> expected = jobs();
    if (!readsEveryPageFirst(shape, asc, level))
      expected.set(MIDDLE - 1, newN);
    assertThat(run.ns).isEqualTo(sorted(expected, asc));
    assertThat(run.ids).doesNotHaveDuplicates().hasSize(JOBS);
  }

  /** The place of a record a commit moved behind the read has passed: it is not served, and every other row is. */
  @ParameterizedTest
  @MethodSource("directions")
  void aRecordMovedBehindIsNotServed(final Shape shape, final boolean asc, final TRANSACTION_ISOLATION_LEVEL level) throws Exception {
    createJobs("UNIQUE");
    final Run run = read(shape.sql(asc), level, 1, () -> move(MIDDLE, asc ? 5 : JOBS * 10 + 5));

    final List<Integer> expected = jobs();
    expected.remove((Integer) (MIDDLE * 10));
    assertThat(run.ns).isEqualTo(sorted(expected, asc));
  }

  /** A record served and then moved ahead is met again by the resumed read: it was served already. */
  @ParameterizedTest
  @MethodSource("directions")
  void aRecordServedIsNotServedAgain(final Shape shape, final boolean asc, final TRANSACTION_ISOLATION_LEVEL level) throws Exception {
    createJobs("UNIQUE");
    final int first = asc ? 1 : JOBS;
    final int end = asc ? JOBS * 10 : 0;
    final Run run = read(shape.sql(asc), level, 1, () -> {
      move(first, end + (asc ? 7 : 3));
      move(MIDDLE, end + 5);
    });

    final List<Integer> expected = jobs();
    expected.set(MIDDLE - 1, end + 5);
    assertThat(run.ns).isEqualTo(sorted(expected, asc));
    assertThat(run.ids).doesNotHaveDuplicates().contains(first, MIDDLE);
  }

  /** The read is resumed in the middle of the entries of one key: each of them once. */
  @ParameterizedTest
  @MethodSource("directions")
  void equalKeysAreServedOnce(final Shape shape, final boolean asc, final TRANSACTION_ISOLATION_LEVEL level) throws Exception {
    createJobs("NOTUNIQUE");
    // 6 keys of 100 jobs each
    database.transaction(() -> database.command("sql", "UPDATE Job SET n = 1 + ((id - 1) / 100).asInteger() WHERE q = 2"));
    final int ahead = asc ? 50 : 0;
    final String sql = shape.sql(asc).replace("n > 0", "n >= 0");
    // several of the same key, so the read is resumed more than once with rows of the key served in between
    final int[] moved = { 310, 333, 350, 377, 390 };
    final Run run = read(sql, level, 1, () -> {
      for (final int id : moved)
        move(id, ahead);
    });

    assertThat(run.ids).doesNotHaveDuplicates().hasSize(JOBS);
    assertThat(run.ns).isEqualTo(sorted(run.ns, asc));
    assertThat(run.ns.subList(JOBS - moved.length, JOBS)).containsOnly(ahead);
    assertThat(run.step.getResumes()).isPositive();
  }

  /** A deleted job whose key went to a new record elsewhere: the new record comes at the place of the key, not after the other rows. */
  @ParameterizedTest
  @MethodSource("directions")
  void aKeyCreatedAgainIsServedInItsPlace(final Shape shape, final boolean asc, final TRANSACTION_ISOLATION_LEVEL level)
      throws Exception {
    for (final String index : new String[] { "UNIQUE", "NOTUNIQUE" }) {
      createJobs(index);
      final Run run = read(shape.sql(asc), level, 1, () -> {
        // the slot goes to a job of another queue
        replace(MIDDLE, 9, 5);
        inAnotherThread(() -> insert(10_000, 2, MIDDLE * 10));
      });
      assertThat(run.ns).as(index).isEqualTo(sorted(jobs(), asc));
      assertThat(run.ids).as(index).contains(10_000).doesNotContain(MIDDLE);
      assertThat(run.step.getResumes()).as(index).isZero();
      database.getSchema().dropType("Job");
    }
  }

  /** The same when the new record is on a page a REPEATABLE_READ transaction read before it was there (#13159). */
  @ParameterizedTest
  @MethodSource("directions")
  void aKeyCreatedAgainOnAPageReadBeforeIsServedInItsPlace(final Shape shape, final boolean asc, final TRANSACTION_ISOLATION_LEVEL level)
      throws Exception {
    createJobs("UNIQUE");
    database.begin(level);
    try {
      // the last job inserted: its page is the one a new record goes to
      assertThat(database.lookupByRID(ridOf(MIDDLE), true).asDocument().getInteger("id")).isEqualTo(MIDDLE);
      final int early = MIDDLE - 100;
      final Run run = pull(shape.sql(asc), 1, null, () -> {
        inAnotherThread(() -> database.command("sql", "DELETE FROM Job WHERE id = ?", early));
        inAnotherThread(() -> insert(10_000, 2, early * 10));
      }, 0, null);
      assertThat(run.ns).isEqualTo(sorted(jobs(), asc));
    } finally {
      database.rollback();
    }
  }

  /** A record that left the search, or was deleted, is no row and gives no reason to open the index again. */
  @ParameterizedTest
  @MethodSource("directions")
  void aRecordThatLeftTheSearchDoesNotResumeTheRead(final Shape shape, final boolean asc, final TRANSACTION_ISOLATION_LEVEL level)
      throws Exception {
    createJobs("UNIQUE");
    final Run run = read(shape.sql(asc), level, 1, () -> {
      inAnotherThread(() -> database.command("sql", "UPDATE Job SET q = 9 WHERE id = ?", MIDDLE));
      inAnotherThread(() -> database.command("sql", "DELETE FROM Job WHERE id = ?", MIDDLE + 5));
    });

    final List<Integer> expected = jobs();
    expected.remove((Integer) (MIDDLE * 10));
    expected.remove((Integer) (MIDDLE * 10 + 50));
    assertThat(run.ns).isEqualTo(sorted(expected, asc));
    assertThat(run.step.getResumes()).isZero();
    assertThat(run.step.getUnsettledEntries()).isZero();
  }

  /** Past the bound the entries are dropped and counted: the rows are in order, none twice, and the records that did not move are there. */
  @ParameterizedTest
  @MethodSource("directions")
  void pastTheBoundTheMovedRecordsAreDropped(final Shape shape, final boolean asc, final TRANSACTION_ISOLATION_LEVEL level)
      throws Exception {
    createJobs("UNIQUE");
    final int end = asc ? JOBS * 10 : 0;
    final Run run = read(shape.sql(asc), level, 1, step -> step.maxResumes = 1, () -> {
      // one commit each, with rows in between: the read resumed for the first finds none of the others stale
      move(MIDDLE, end + 5);
    }, 450, () -> {
      final int later = asc ? 560 : 40;
      move(later, end + 6);
      move(later + 5, end + 7);
    });

    final List<Integer> expected = jobs();
    expected.set(MIDDLE - 1, end + 5);
    expected.remove((Integer) ((asc ? 560 : 40) * 10));
    expected.remove((Integer) ((asc ? 565 : 45) * 10));
    assertThat(run.ns).isEqualTo(sorted(expected, asc));
    assertThat(run.step.getResumes()).isEqualTo(1);
    assertThat(run.step.getUnsettledEntries()).isEqualTo(2);
  }

  /** A read that served more records than it remembers could serve one twice if it were resumed: the moved record is dropped. */
  @ParameterizedTest
  @MethodSource("directions")
  void aReadTooLargeToRememberIsNotResumed(final Shape shape, final boolean asc, final TRANSACTION_ISOLATION_LEVEL level)
      throws Exception {
    createJobs("UNIQUE");
    final Run run = read(shape.sql(asc), level, 1, step -> step.trackedRidsPerKey = 50,
        () -> move(MIDDLE, asc ? JOBS * 10 + 5 : 5), 0, null);

    final List<Integer> expected = jobs();
    expected.remove((Integer) (MIDDLE * 10));
    assertThat(run.ns).isEqualTo(sorted(expected, asc));
    assertThat(run.step.getResumes()).isZero();
    assertThat(run.step.getUnsettledEntries()).isEqualTo(1);
  }

  /** PROFILE tells how often the index was reopened, and a plan that is reset reads everything again: nothing of the first read is left. */
  @ParameterizedTest
  @EnumSource(value = Shape.class, names = { "PREFIX", "RANGE" })
  void aResumedReadIsProfiledAndCanBeReset(final Shape shape) throws Exception {
    createJobs("UNIQUE");
    final Run run = pull(shape.sql(true), 1, null, () -> move(MIDDLE, JOBS * 10 + 5), 0, null);
    assertThat(run.step.getResumes()).isEqualTo(1);

    final CommandContext context = run.step.getContext();
    context.setProfiling(true);
    assertThat(run.step.prettyPrint(0, 2)).contains("index reopened 1 times after the last key served");
    context.setProfiling(false);

    final List<Integer> moved = jobs();
    moved.set(MIDDLE - 1, JOBS * 10 + 5);
    run.plan.reset(context);
    assertThat(run.step.getResumes()).isZero();
    final List<Integer> again = new ArrayList<>();
    for (ResultSet rows = run.plan.fetchNext(100); rows.hasNext(); rows = run.plan.fetchNext(100))
      while (rows.hasNext())
        again.add(rows.next().getProperty("n"));
    assertThat(again).isEqualTo(sorted(moved, true));
  }

  /** A record a commit moves to another key of the list is served there, once, in the queue read first and in the one read last. */
  @ParameterizedTest
  @MethodSource("directionsOfAList")
  void aRecordMovedToAnotherKeyOfTheListIsServedThere(final boolean asc, final TRANSACTION_ISOLATION_LEVEL level) throws Exception {
    createJobs("UNIQUE");
    database.transaction(() -> database.command("sql", "UPDATE Job SET q = 3 WHERE id % 2 = 0"));
    final int even = MIDDLE;
    final int odd = MIDDLE + 1;

    final String sql = Shape.PREFIX_OF_A_LIST.sql(asc);
    final Run run = read(sql, level, 1, () -> {
      inAnotherThread(() -> database.command("sql", "UPDATE Job SET q = 3, n = 3015 WHERE id = ?", odd));
      inAnotherThread(() -> database.command("sql", "UPDATE Job SET q = 2, n = 3016 WHERE id = ?", even));
    });

    final List<Integer> expected = new ArrayList<>();
    try (final ResultSet rs = database.query("sql", sql)) {
      while (rs.hasNext())
        expected.add(rs.next().getProperty("id"));
    }
    assertThat(expected).hasSize(JOBS);
    assertThat(run.ids).isEqualTo(expected);
    assertThat(run.step.getResumes()).isPositive();
  }

  private static Stream<Arguments> directionsOfAList() {
    return reads().filter(read -> read.get()[0] == Shape.PREFIX_OF_A_LIST).map(read -> Arguments.of(read.get()[1], read.get()[2]));
  }

  /** A deleted job whose key a record already served took: past the records the read remembers, nothing tells it was served. */
  @ParameterizedTest
  @MethodSource("directions")
  void aRecordServedAndNotRememberedIsNotServedAgain(final Shape shape, final boolean asc, final TRANSACTION_ISOLATION_LEVEL level)
      throws Exception {
    createJobs("UNIQUE");
    final int served = asc ? 55 : JOBS - 54;
    final Run run = read(shape.sql(asc), level, 60, step -> step.trackedRidsPerKey = 50, () -> {
      inAnotherThread(() -> database.command("sql", "DELETE FROM Job WHERE id = ?", MIDDLE));
      move(served, MIDDLE * 10);
    }, 0, null);

    final List<Integer> expected = jobs();
    expected.remove((Integer) (MIDDLE * 10));
    assertThat(run.ids).doesNotHaveDuplicates();
    assertThat(run.ns).isEqualTo(sorted(expected, asc));
    assertThat(run.step.getUnsettledEntries()).isEqualTo(1);
  }

  /** The records a SKIP passed over without loading them count as served. */
  @ParameterizedTest
  @EnumSource(TRANSACTION_ISOLATION_LEVEL.class)
  void aRecordSkippedIsNotServedLater(final TRANSACTION_ISOLATION_LEVEL level) throws Exception {
    createJobs("UNIQUE");
    final Run run = read(Shape.RANGE.sql(true) + " SKIP 10", level, 1, () -> {
      move(3, JOBS * 10 + 7);
      move(MIDDLE, JOBS * 10 + 5);
    });

    final List<Integer> expected = jobs();
    expected.set(MIDDLE - 1, JOBS * 10 + 5);
    assertThat(run.ns).isEqualTo(sorted(expected, true).subList(10, JOBS));
  }

  /**
   * REPEATABLE_READ: the transaction read the job before another one moved it, and the index after that. The record it must repeat holds
   * the old key and the only entry is under the new one: no position is right for it, and no read of the index changes that. The read
   * ends, in order, and the record the transaction read keeps its value (#14558).
   */
  @ParameterizedTest
  @MethodSource("directions")
  void aRecordOnAPageReadBeforeTheIndexDoesNotKeepResumingTheRead(final Shape shape, final boolean asc,
      final TRANSACTION_ISOLATION_LEVEL level) throws Exception {
    if (level != TRANSACTION_ISOLATION_LEVEL.REPEATABLE_READ)
      return;
    createJobs("UNIQUE");
    final RID middle = ridOf(MIDDLE);
    database.begin(level);
    try {
      assertThat(database.lookupByRID(middle, true).asDocument().getInteger("n")).isEqualTo(MIDDLE * 10);
      move(MIDDLE, 3_333);

      final Run run = pull(shape.sql(asc), 1, null, null, 0, null);
      final List<Integer> expected = jobs();
      expected.remove((Integer) (MIDDLE * 10));
      assertThat(run.ns).isEqualTo(sorted(expected, asc));
      assertThat(run.step.getResumes()).isEqualTo(1);
      assertThat(run.step.getUnsettledEntries()).isEqualTo(1);
      assertThat(database.lookupByRID(middle, true).asDocument().getInteger("n")).isEqualTo(MIDDLE * 10);
    } finally {
      database.rollback();
    }
  }

  /** The null keys of an index that keeps them are the first ascending and the last descending: a read resumed from or before them. */
  @ParameterizedTest
  @MethodSource("directions")
  void nullKeysAreServedInTheirPlace(final Shape shape, final boolean asc, final TRANSACTION_ISOLATION_LEVEL level) throws Exception {
    if (shape != Shape.PREFIX)
      return;
    createJobs("NOTUNIQUE NULL_STRATEGY INDEX");
    database.transaction(() -> database.command("sql", "UPDATE Job SET n = null WHERE q = 2 AND id <= 350"));
    final Run run = read(shape.sql(asc), level, 1, () -> move(asc ? 340 : 400, asc ? 20_000 : 3_505));
    assertThat(run.ids).doesNotHaveDuplicates().hasSize(JOBS);
    final List<Integer> values = run.ns.stream().filter(n -> n != null).toList();
    assertThat(values).hasSize(asc ? 251 : 250).isEqualTo(sorted(values, asc)).contains(asc ? 20_000 : 3_505);
    final List<Integer> nulls = asc ? run.ns.subList(0, 349) : run.ns.subList(250, JOBS);
    assertThat(nulls).containsOnlyNulls();
  }

  /**
   * Random moves, deletes and reused slots between the rows of a read over several buckets, on text keys and with equal keys: the rows are
   * in the order of the keys they answer, no record comes twice, and one no commit touched is never missing.
   */
  @ParameterizedTest
  @MethodSource("directions")
  void randomCommitsKeepTheOrderAndTheUntouchedRecords(final Shape shape, final boolean asc, final TRANSACTION_ISOLATION_LEVEL level)
      throws Exception {
    database.command("sql", "CREATE DOCUMENT TYPE Task BUCKETS 4");
    database.command("sql", "CREATE PROPERTY Task.q INTEGER");
    database.command("sql", "CREATE PROPERTY Task.name STRING");
    database.command("sql", "CREATE INDEX ON Task (q, name) NOTUNIQUE");
    for (int seed = 0; seed < 5; seed++) {
      final Random random = new Random(seed);
      database.transaction(() -> {
        database.command("sql", "DELETE FROM Task");
        for (int i = 0; i < JOBS; i++)
          database.newDocument("Task").set("id", i).set("q", 2).set("name", name(random)).set("pad", "x".repeat(700)).save();
      });
      final Set<Integer> untouched = new HashSet<>();
      for (int i = 0; i < JOBS; i++)
        untouched.add(i);
      final List<Integer> ids = new ArrayList<>();
      final List<String> names = new ArrayList<>();
      int nextId = JOBS;
      database.begin(level);
      try (final ResultSet rs = database.query("sql",
          "SELECT id, name FROM Task WHERE q = 2" + (shape == Shape.RANGE ? " AND name > ''" : "") + " ORDER BY name" + (asc ? "" : " DESC"))) {
        final GetValueFromIndexEntryStep step = stepOf(rs);
        while (rs.hasNext()) {
          final Result row = rs.next();
          ids.add(row.getProperty("id"));
          names.add(row.getProperty("name"));
          if (ids.size() % 40 != 1)
            continue;
          final int moved = random.nextInt(JOBS);
          final int deleted = random.nextInt(JOBS);
          final int added = nextId++;
          untouched.remove(moved);
          untouched.remove(deleted);
          final String movedTo = name(random);
          final String addedName = name(random);
          inAnotherThread(() -> {
            database.command("sql", "UPDATE Task SET name = ? WHERE id = ?", movedTo, moved);
            database.command("sql", "DELETE FROM Task WHERE id = ?", deleted);
          });
          inAnotherThread(() -> database.newDocument("Task").set("id", added).set("q", 2).set("name", addedName)
              .set("pad", "x".repeat(700)).save());
        }
        assertThat(step.isIndexSuppliesOrder()).isTrue();
      } finally {
        database.rollback();
      }
      assertThat(names).as("seed %d", seed).isSortedAccordingTo(asc ? Comparator.naturalOrder() : Comparator.reverseOrder());
      assertThat(ids).as("seed %d", seed).doesNotHaveDuplicates().containsAll(untouched);
    }
  }

  private static String name(final Random random) {
    return "task" + (100 + random.nextInt(300));
  }

  /** Nothing is checked, and the index is opened once, when no commit overlaps the read. */
  @ParameterizedTest
  @MethodSource("reads")
  void aReadNoCommitOverlapsChecksNothing(final Shape shape, final boolean asc, final TRANSACTION_ISOLATION_LEVEL level)
      throws Exception {
    createJobs("UNIQUE");
    final Run run = read(shape.sql(asc), level, 1, () -> {
    });
    assertThat(run.ns).isEqualTo(sorted(jobs(), asc));
    if (level == TRANSACTION_ISOLATION_LEVEL.READ_COMMITTED)
      // a REPEATABLE_READ transaction that held pages before the read may have pinned them at another commit (#15998)
      assertThat(run.step.getVerifiedRows()).isZero();
    assertThat(run.step.getResumes()).isZero();
    assertThat(run.step.getKeyRereads()).isZero();
  }

  /** An unordered read, or one sorted by a step of its own, keeps the row where the entry is: the order is not its concern. */
  @Test
  void aReadThatDoesNotSupplyTheOrderIsNotResumed() throws Exception {
    createJobs("UNIQUE");
    final Run run = read("SELECT id, n FROM Job WHERE q = 2", TRANSACTION_ISOLATION_LEVEL.READ_COMMITTED, 1,
        () -> move(MIDDLE, JOBS * 10 + 5));
    assertThat(run.step.isIndexSuppliesOrder()).isFalse();
    assertThat(run.step.getResumes()).isZero();
    assertThat(run.ids).contains(MIDDLE).hasSize(JOBS);

    try (final ResultSet rs = database.query("sql", "SELECT id, n FROM Job WHERE q = 2 AND n > 0 ORDER BY id")) {
      assertThat(stepOf(rs).isIndexSuppliesOrder()).isFalse();
    }
  }

  /** The records whose key is null come first, from a scan of the type: a REPEATABLE_READ transaction then holds every record as it was. */
  private static boolean readsEveryPageFirst(final Shape shape, final boolean asc, final TRANSACTION_ISOLATION_LEVEL level) {
    return shape == Shape.WHOLE_INDEX && asc && level == TRANSACTION_ISOLATION_LEVEL.REPEATABLE_READ;
  }

  private record Run(List<Integer> ids, List<Integer> ns, GetValueFromIndexEntryStep step, InternalExecutionPlan plan) {
  }

  private interface Setup {
    void on(GetValueFromIndexEntryStep step);
  }

  private interface Commit {
    void run() throws Exception;
  }

  private Run read(final String sql, final TRANSACTION_ISOLATION_LEVEL level, final int rowsBefore, final Commit commit)
      throws Exception {
    return read(sql, level, rowsBefore, null, commit, 0, null);
  }

  private Run read(final String sql, final TRANSACTION_ISOLATION_LEVEL level, final int rowsBefore, final Setup setup,
      final Commit commit, final int rowsBeforeSecond, final Commit second) throws Exception {
    database.begin(level);
    try {
      return pull(sql, rowsBefore, setup, commit, rowsBeforeSecond, second);
    } finally {
      database.rollback();
    }
  }

  /** Pulls every row of the statement, running the commits after the given numbers of rows. */
  private Run pull(final String sql, final int rowsBefore, final Setup setup, final Commit commit, final int rowsBeforeSecond,
      final Commit second) throws Exception {
    final List<Integer> ids = new ArrayList<>();
    final List<Integer> ns = new ArrayList<>();
    try (final ResultSet rs = database.query("sql", sql)) {
      final GetValueFromIndexEntryStep step = stepOf(rs);
      if (setup != null)
        setup.on(step);
      while (rs.hasNext()) {
        final Result row = rs.next();
        ids.add(row.getProperty("id"));
        ns.add(row.getProperty("n"));
        if (ids.size() == rowsBefore && commit != null)
          commit.run();
        if (ids.size() == rowsBeforeSecond && second != null)
          second.run();
      }
      return new Run(ids, ns, step, (InternalExecutionPlan) rs.getExecutionPlan().orElseThrow());
    }
  }

  private static GetValueFromIndexEntryStep stepOf(final ResultSet rs) {
    final ExecutionPlan plan = rs.getExecutionPlan().orElseThrow();
    final List<ExecutionStep> steps = new ArrayList<>(plan.getSteps());
    for (int i = 0; i < steps.size(); i++) {
      if (steps.get(i) instanceof GetValueFromIndexEntryStep step)
        return step;
      for (final ExecutionPlan subPlan : ((ExecutionStepInternal) steps.get(i)).getSubExecutionPlans())
        steps.addAll(subPlan.getSteps());
    }
    throw new AssertionError("No index search in " + plan.prettyPrint(0, 2));
  }

  private void createJobs(final String index) {
    database.command("sql", "CREATE DOCUMENT TYPE Job BUCKETS 1");
    database.command("sql", "CREATE PROPERTY Job.q INTEGER");
    database.command("sql", "CREATE PROPERTY Job.n INTEGER");
    database.command("sql", "CREATE PROPERTY Job.m INTEGER");
    database.command("sql", "CREATE PROPERTY Job.w INTEGER");
    database.command("sql", "CREATE PROPERTY Job.id INTEGER");
    database.command("sql", "CREATE INDEX ON Job (q, n) " + index);
    database.command("sql", "CREATE INDEX ON Job (m) NOTUNIQUE");
    database.command("sql", "CREATE INDEX ON Job (w) NOTUNIQUE NULL_STRATEGY INDEX");
    database.transaction(() -> {
      // the jobs around MIDDLE are the last ones, on the page a new record goes to
      for (int i = 1; i <= JOBS; i++)
        if (Math.abs(i - MIDDLE) > 60)
          insert(i, 2, i * 10);
      for (int i = MIDDLE - 60; i <= MIDDLE + 60; i++)
        if (i != MIDDLE)
          insert(i, 2, i * 10);
      insert(MIDDLE, 2, MIDDLE * 10);
    });
  }

  private RID insert(final int id, final int queue, final int n) {
    return database.newDocument("Job").set("id", id).set("q", queue).set("n", n).set("m", n).set("w", n).set("pad", "x".repeat(700)).save()
        .getIdentity();
  }

  private static List<Integer> jobs() {
    final List<Integer> ns = new ArrayList<>();
    for (int i = 1; i <= JOBS; i++)
      ns.add(i * 10);
    return ns;
  }

  private static List<Integer> sorted(final List<Integer> ns, final boolean asc) {
    final List<Integer> sorted = new ArrayList<>(ns);
    sorted.sort(asc ? Comparator.naturalOrder() : Collections.reverseOrder());
    return sorted;
  }

  private RID ridOf(final int id) {
    try (final ResultSet rs = database.query("sql", "SELECT FROM Job WHERE id = ?", id)) {
      return rs.next().getIdentity().orElseThrow();
    }
  }

  private void move(final int id, final int newN) throws Exception {
    inAnotherThread(() -> database.command("sql", "UPDATE Job SET n = ?, m = ?, w = ? WHERE id = ?", newN, newN, newN, id));
  }

  private void replace(final int id, final int newN) throws Exception {
    replace(id, 2, newN);
  }

  /** Deletes a job and adds another one, which takes its slot. */
  private void replace(final int id, final int newQueue, final int newN) throws Exception {
    final RID[] rids = new RID[2];
    inAnotherThread(() -> {
      rids[0] = ridOf(id);
      database.deleteRecord(database.lookupByRID(rids[0], true));
    });
    inAnotherThread(() -> rids[1] = insert(JOBS + 1, newQueue, newN));
    assertThat(rids[1]).as("the new record takes the slot of the deleted one").isEqualTo(rids[0]);
  }

  private void inAnotherThread(final Runnable work) throws Exception {
    final FutureTask<Void> task = new FutureTask<>(() -> {
      database.transaction(work::run);
      return null;
    });
    new Thread(task).start();
    task.get(60, TimeUnit.SECONDS);
  }
}
