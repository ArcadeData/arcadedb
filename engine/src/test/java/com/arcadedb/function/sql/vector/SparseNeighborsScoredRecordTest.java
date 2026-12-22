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
package com.arcadedb.function.sql.vector;

import com.arcadedb.TestHelper;
import com.arcadedb.database.RID;
import com.arcadedb.event.BeforeRecordReadListener;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.index.sparsevector.LSMSparseVectorIndex;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.within;

/**
 * Issue #15430, the sparse twin of #14881 / #15392: {@code vector.sparseNeighbors} scores the postings of a RID and reads its record
 * afterwards. A commit in between could delete the record and give its RID to an inserted one, and the row then paired the record
 * read with the score of the one deleted. The index stamps every RID whose postings a commit takes away, and the search drops a
 * record read under a RID stamped since it scored it, so the record that took the RID is ranked again, by its own vector.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
class SparseNeighborsScoredRecordTest extends TestHelper {
  private static final int   COUNT              = 30;
  private static final int   REPLACEMENT        = 1_000;
  private static final float REPLACEMENT_WEIGHT = 0.51f;
  // INT8 quantization of a weight of at most 1.0, when the index answers the score it stored
  private static final float TOLERANCE          = 0.006f;

  /** The record the search ranked first is replaced between its scoring and its read: every row carries its own score. */
  @ParameterizedTest
  @ValueSource(strings = { "Raw", "Rescored" })
  @Timeout(value = 2, unit = TimeUnit.MINUTES)
  void aRecordThatTookTheRidIsNotAnsweredWithTheScoreOfTheOneDeleted(final String type) {
    createTypes();
    final RID ranked = rankedFirst(type);

    final List<Result> rows = onEmitReadOf(ranked, () -> replaceRecordAt(type, ranked),
        () -> rows("SELECT pid, score FROM (SELECT expand(`vector.sparseNeighbors`('" + type + "[tokens,weights]', [0], [1.0], "
            + COUNT + ")))"));

    assertOwnScores(rows);
  }

  /** The same window under {@code groupBy}, with a record that took the RID into the group of the one deleted. */
  @ParameterizedTest
  @ValueSource(strings = { "Raw", "Rescored" })
  @Timeout(value = 2, unit = TimeUnit.MINUTES)
  void aRecordThatTookTheRidIsNotAnsweredWithTheScoreOfTheOneDeletedUnderGroupBy(final String type) {
    createTypes();
    final RID ranked = rankedFirst(type);

    final List<Result> rows = onEmitReadOf(ranked, () -> replaceRecordAt(type, ranked),
        () -> rows("SELECT pid, score FROM (SELECT expand(`vector.sparseNeighbors`('" + type + "[tokens,weights]', [0], [1.0], 3, "
            + "{ groupBy: 'grp', groupSize: " + COUNT + " })))"));

    assertOwnScores(rows);
  }

  /** {@code vector.fuse} ranks the rows it is given: the replacement takes the place its own vector gives it. */
  @Test
  @Timeout(value = 2, unit = TimeUnit.MINUTES)
  void fuseRanksTheRecordThatTookTheRidByItsOwnVector() {
    createTypes();
    final RID ranked = rankedFirst("Raw");
    final String source = "`vector.sparseNeighbors`('Raw[tokens,weights]', [0], [1.0], " + COUNT + ")";

    final List<Result> rows = onEmitReadOf(ranked, () -> replaceRecordAt("Raw", ranked),
        () -> rows("SELECT pid FROM (SELECT expand(`vector.fuse`(" + source + ", " + source + ", { fusion: 'RRF' })))"));

    final List<Integer> expected = new ArrayList<>();
    for (int pid = 1; pid < COUNT; pid++) {
      if (pid == 25)
        expected.add(REPLACEMENT);
      expected.add(pid);
    }
    assertThat(rows).extracting(r -> r.<Integer>getProperty("pid")).containsExactlyElementsOf(expected);
  }

  /** A record whose vector an update changed between its scoring and its read is answered by its new vector. */
  @ParameterizedTest
  @ValueSource(strings = { "Raw", "Rescored" })
  @Timeout(value = 2, unit = TimeUnit.MINUTES)
  void aRecordReEmbeddedBeforeItsReadIsAnsweredByItsNewVector(final String type) {
    createTypes();
    final RID ranked = rankedFirst(type);

    final List<Result> rows = onEmitReadOf(ranked, () -> database.transaction(
            () -> ranked.asDocument().modify().set("weights", new float[] { REPLACEMENT_WEIGHT }).save()),
        () -> rows("SELECT pid, score FROM (SELECT expand(`vector.sparseNeighbors`('" + type + "[tokens,weights]', [0], [1.0], "
            + COUNT + ")))"));

    assertThat(rows).hasSize(COUNT);
    assertThat(rows).filteredOn(r -> r.<Integer>getProperty("pid") == 0).singleElement()
        .satisfies(r -> assertThat(r.<Float>getProperty("score")).isCloseTo(REPLACEMENT_WEIGHT, within(TOLERANCE)));
    for (final Result row : rows)
      if (row.<Integer>getProperty("pid") != 0)
        assertThat(row.<Float>getProperty("score")).as("pid " + row.getProperty("pid"))
            .isCloseTo(weightOf(row.getProperty("pid")), within(TOLERANCE));
  }

  /** A commit that changed no vector stamps nothing: the search makes one pass and answers what it read. */
  @Test
  void aCommitThatKeepsTheVectorsStampsNothing() {
    createTypes();
    final LSMSparseVectorIndex index = index("Raw");
    final RID ranked = rankedFirst("Raw");
    final long mark = index.removalMark();

    database.transaction(() -> ranked.asDocument().modify().set("pid", 0).set("grp", "other").save());
    assertThat(index.removalMark()).isEqualTo(mark);
    assertThat(index.removedSince(ranked, mark)).isFalse();

    database.transaction(() -> ranked.asDocument().delete());
    assertThat(index.removalMark()).isGreaterThan(mark);
    assertThat(index.removedSince(ranked, mark)).isTrue();
    assertThat(index.removedSince(ranked, index.removalMark())).isFalse();
  }

  private void assertOwnScores(final List<Result> rows) {
    // the record that took the RID costs a candidate, not a row: every record that is there is answered, by its own vector
    assertThat(rows).hasSize(COUNT).extracting(r -> r.<Integer>getProperty("pid")).doesNotContain(0).doesNotContainNull()
        .contains(REPLACEMENT);
    for (final Result row : rows)
      assertThat(row.<Float>getProperty("score")).as("the score of pid " + row.getProperty("pid"))
          .isCloseTo(weightOf(row.getProperty("pid")), within(TOLERANCE));
  }

  private static float weightOf(final int pid) {
    return pid == REPLACEMENT ? REPLACEMENT_WEIGHT : 1.0f - pid * 0.02f;
  }

  private RID rankedFirst(final String type) {
    final List<Result> rows = rows(
        "SELECT @rid AS rid, pid FROM (SELECT expand(`vector.sparseNeighbors`('" + type + "[tokens,weights]', [0], [1.0], 1)))");
    assertThat(rows).singleElement().satisfies(r -> assertThat(r.<Integer>getProperty("pid")).isZero());
    return rows.getFirst().getProperty("rid");
  }

  /**
   * Runs {@code search} with a listener that runs {@code write} when the search reads the record at {@code target} to emit its row:
   * after the index scored it, and after the rescoring read it, before the read the row is made of. The write commits on another
   * thread, as a concurrent writer does.
   */
  private <T> T onEmitReadOf(final RID target, final Runnable write, final Supplier<T> search) {
    final AtomicBoolean written = new AtomicBoolean();
    final AtomicReference<Throwable> failure = new AtomicReference<>();
    final BeforeRecordReadListener listener = rid -> {
      if (rid.equals(target) && isTheEmitRead() && written.compareAndSet(false, true)) {
        final Thread writer = new Thread(() -> {
          try {
            write.run();
          } catch (final Throwable e) {
            failure.set(e);
          }
        });
        writer.start();
        try {
          writer.join();
        } catch (final InterruptedException e) {
          Thread.currentThread().interrupt();
        }
      }
      return true;
    };
    database.getEvents().registerListener(listener);
    final T answer;
    try {
      answer = search.get();
    } finally {
      database.getEvents().unregisterListener(listener);
    }
    assertThat(failure.get()).as("the concurrent write").isNull();
    // self-check: the search did read the record to emit it, and the write landed under it
    assertThat(written.get()).as("the search read the ranked record to emit it").isTrue();
    return answer;
  }

  /** Whether the read is the one {@code vector.sparseNeighbors} makes to emit a row, not one the search makes to score or group. */
  private static boolean isTheEmitRead() {
    return StackWalker.getInstance().walk(frames -> {
      boolean emit = false;
      for (final StackWalker.StackFrame frame : (Iterable<StackWalker.StackFrame>) frames::iterator) {
        final String name = frame.getClassName();
        if (name.endsWith("GroupKeyMemo") || name.endsWith("LSMSparseVectorIndex"))
          return false;
        if (name.equals(SQLFunctionVectorSparseNeighbors.class.getName()) && frame.getMethodName().equals("searchAndEmit"))
          emit = true;
      }
      return emit;
    });
  }

  /** Deletes the record at {@code rid} and inserts another, of another vector and the same group, that takes the RID. */
  private void replaceRecordAt(final String type, final RID rid) {
    final String group = rid.asDocument().getString("grp");
    database.transaction(() -> rid.asDocument().delete());
    final RID[] taken = new RID[1];
    database.transaction(() -> taken[0] = database.newDocument(type)
        .set("pid", REPLACEMENT, "grp", group, "tokens", new int[] { 0 }, "weights", new float[] { REPLACEMENT_WEIGHT }).save()
        .getIdentity());
    // self-check: the insert took the RID of the record the search ranked
    assertThat(taken[0]).isEqualTo(rid);
  }

  private void createTypes() {
    for (final String type : new String[] { "Raw", "Rescored" }) {
      database.command("sql", "CREATE DOCUMENT TYPE " + type + " BUCKETS 1");
      database.command("sql", "CREATE PROPERTY " + type + ".pid INTEGER");
      database.command("sql", "CREATE PROPERTY " + type + ".grp STRING");
      database.command("sql", "CREATE PROPERTY " + type + ".tokens ARRAY_OF_INTEGERS");
      database.command("sql", "CREATE PROPERTY " + type + ".weights ARRAY_OF_FLOATS");
    }
    // the index answers the score it stored, and the first read of a record is the one the row is made of
    database.command("sql", "CREATE INDEX ON Raw (tokens, weights) LSM_SPARSE_VECTOR METADATA { dimensions: 16, rescoreOversample: 0 }");
    // the index reads the record to rescore it, and the row reads it again
    database.command("sql", "CREATE INDEX ON Rescored (tokens, weights) LSM_SPARSE_VECTOR METADATA { dimensions: 16 }");
    database.transaction(() -> {
      for (final String type : new String[] { "Raw", "Rescored" })
        for (int i = 0; i < COUNT; i++)
          database.newDocument(type)
              .set("pid", i, "grp", "g" + (i % 3), "tokens", new int[] { 0 }, "weights", new float[] { weightOf(i) }).save();
    });
  }

  private List<Result> rows(final String sql) {
    final List<Result> rows = new ArrayList<>();
    try (final ResultSet rs = database.query("sql", sql)) {
      rs.forEachRemaining(rows::add);
    }
    return rows;
  }

  private LSMSparseVectorIndex index(final String type) {
    return (LSMSparseVectorIndex) ((TypeIndex) database.getSchema().getIndexByName(type + "[tokens,weights]")).getIndexesOnBuckets()[0];
  }
}
