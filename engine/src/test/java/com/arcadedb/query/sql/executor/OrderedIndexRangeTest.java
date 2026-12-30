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
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.index.TypeIndex;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * What an ordered read of an index range costs and where it gives up (issue #16288). The answers of the statements that use it are in
 * {@code CypherIndexOrderConcurrentCommitTest}.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
class OrderedIndexRangeTest extends TestHelper {
  private static final int ITEMS = 100;

  @Override
  protected void beginTest() {
    database.command("sql", "CREATE DOCUMENT TYPE Item BUCKETS 1");
    database.command("sql", "CREATE PROPERTY Item.n INTEGER");
    database.command("sql", "CREATE INDEX ON Item (n) NOTUNIQUE");
    database.transaction(() -> {
      for (int i = 1; i <= ITEMS; i++)
        database.newDocument("Item").set("id", i).set("n", i * 10).save();
    });
  }

  @Test
  void nothingIsCheckedWhenNoCommitOverlapsTheRead() {
    try (final OrderedIndexRange range = range(IndexEntryStream.MAX_TRACKED_RIDS_PER_KEY, IndexEntryStream.MAX_RESUMES)) {
      assertThat(range.skipUnloaded(10)).isEqualTo(10);
      assertThat(rest(range)).hasSize(ITEMS - 10).isSorted().startsWith(110);
      assertThat(range.getVerifiedRows()).isZero();
      assertThat(range.getResumes()).isZero();
      assertThat(range.getUnsettledEntries()).isZero();
    }
  }

  @Test
  void theIndexIsReopenedOnceForTheRecordsACommitMoved() throws Exception {
    try (final OrderedIndexRange range = range(IndexEntryStream.MAX_TRACKED_RIDS_PER_KEY, IndexEntryStream.MAX_RESUMES)) {
      assertThat(range.next().getInteger("n")).isEqualTo(10);
      move("n = n + 1000 WHERE id IN [50, 60, 70]");
      // the range opened again sees the three of them at their new places
      assertThat(rest(range)).hasSize(ITEMS - 1).isSorted().endsWith(1_500, 1_600, 1_700).doesNotContain(500, 600, 700);
      assertThat(range.getResumes()).isEqualTo(1);
      assertThat(range.getUnsettledEntries()).isZero();
    }
  }

  @Test
  void pastTheBoundOfTheResumesTheEntryIsDropped() throws Exception {
    try (final OrderedIndexRange range = range(IndexEntryStream.MAX_TRACKED_RIDS_PER_KEY, 0)) {
      range.next();
      move("n = n + 1000 WHERE id IN [50, 60, 70]");
      assertThat(rest(range)).hasSize(ITEMS - 4).isSorted().endsWith(1_000);
      assertThat(range.getResumes()).isZero();
      assertThat(range.getUnsettledEntries()).isEqualTo(3);
    }
  }

  @Test
  void pastTheBoundOfTheRememberedRecordsTheEntryIsDropped() throws Exception {
    try (final OrderedIndexRange range = range(20, IndexEntryStream.MAX_RESUMES)) {
      range.next();
      move("n = n + 1000 WHERE id = 50");
      assertThat(rest(range)).hasSize(ITEMS - 2).isSorted();
      assertThat(range.getResumes()).isZero();
      assertThat(range.getUnsettledEntries()).isEqualTo(1);
    }
  }

  private OrderedIndexRange range(final int trackedRids, final int maxResumes) {
    final TypeIndex index = database.getSchema().getType("Item").getIndexByProperties("n");
    return new OrderedIndexRange((DatabaseInternal) database, index, OrderedIndexRange.Bounds.NONE, true,
        OrderedIndexRange.NullKeys.SKIPPED, null, WorkGuard.forCommandDeadline(new BasicCommandContext()), trackedRids, maxResumes);
  }

  private static List<Integer> rest(final OrderedIndexRange range) {
    final List<Integer> ns = new ArrayList<>();
    while (range.hasNext())
      ns.add(range.next().getInteger("n"));
    return ns;
  }

  private void move(final String update) throws Exception {
    final FutureTask<Void> task = new FutureTask<>(() -> {
      database.transaction(() -> database.command("sql", "UPDATE Item SET " + update));
      return null;
    });
    new Thread(task).start();
    task.get(60, TimeUnit.SECONDS);
  }
}
