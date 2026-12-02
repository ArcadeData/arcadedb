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

import com.arcadedb.TestHelper;
import com.arcadedb.index.IndexCursor;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.schema.Schema;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #13925: a range cursor found where its range starts in one read of a mutable page and walked the page from a second read.
 * A commit between the two that put a smaller key on the page (a delete's tombstone of an older key is the common one) shifted
 * every entry after it by one, so the walk started on that smaller key: the cursor judged the whole page out of range and dropped
 * every committed key of it (ascending), or started below the range and skipped the keys at its top (descending).
 */
class Issue13925RangeSeekConcurrentCommitTest extends TestHelper {
  private static final String TYPE = "Item";

  private LSMTreeIndexMutable mutable;

  @BeforeEach
  void createIndexedKeys() {
    database.command("sql", "CREATE DOCUMENT TYPE " + TYPE + " BUCKETS 1");
    database.command("sql", "CREATE PROPERTY " + TYPE + ".id LONG");
    database.command("sql", "CREATE INDEX ON " + TYPE + " (id) UNIQUE");
    database.transaction(() -> {
      for (long id = 100; id < 200; id++)
        database.newDocument(TYPE).set("id", id).save();
    });
    final TypeIndex typeIndex = (TypeIndex) database.getSchema().getIndexByName(TYPE + "[id]");
    mutable = ((LSMTreeIndex) typeIndex.getIndexesOnBuckets()[0]).getMutableIndex();
  }

  @AfterEach
  void clearHook() {
    if (mutable != null)
      mutable.setAfterRangeSeekForTest(null);
  }

  @Test
  void anAscendingRangeKeepsItsKeysWhenASmallerKeyIsCommittedDuringTheSeek() throws Exception {
    commitASmallerKeyDuringTheNextSeek();
    assertThat(count(mutableRange(true))).isEqualTo(100);
  }

  @Test
  void aDescendingRangeKeepsItsKeysWhenASmallerKeyIsCommittedDuringTheSeek() throws Exception {
    commitASmallerKeyDuringTheNextSeek();
    assertThat(count(mutableRange(false))).isEqualTo(100);
  }

  @Test
  void anSqlRangeKeepsItsRowsWhenASmallerKeyIsCommittedDuringTheSeek() throws Exception {
    commitASmallerKeyDuringTheNextSeek();
    final long rows = database.query("sql", "SELECT count() AS c FROM " + TYPE + " WHERE id >= 100 AND id <= 199").next()
        .<Number>getProperty("c").longValue();
    assertThat(rows).isEqualTo(100L);
  }

  @Test
  void theHookRanAndTheSmallerKeyLandedOnTheSeekedPage() throws Exception {
    // the scan still reaches the race: the commit ran between the lookup and the walk, onto the one mutable page
    final AtomicBoolean ran = commitASmallerKeyDuringTheNextSeek();
    assertThat(mutable.getTotalPages()).isEqualTo(1);
    count(mutableRange(true));
    assertThat(ran.get()).isTrue();
    assertThat(count(mutable.range(true, new Object[] { 50L }, true, new Object[] { 50L }, true))).isEqualTo(1);
  }

  private AtomicBoolean commitASmallerKeyDuringTheNextSeek() {
    final AtomicBoolean ran = new AtomicBoolean();
    mutable.setAfterRangeSeekForTest(() -> {
      if (!ran.compareAndSet(false, true))
        return;
      final AtomicReference<Throwable> failure = new AtomicReference<>();
      final Thread writer = new Thread(() -> {
        try {
          database.transaction(() -> database.newDocument(TYPE).set("id", 50L).save());
        } catch (final Throwable t) {
          failure.set(t);
        }
      });
      writer.start();
      try {
        writer.join();
      } catch (final InterruptedException e) {
        Thread.currentThread().interrupt();
      }
      assertThat(failure.get()).isNull();
    });
    return ran;
  }

  private IndexCursor mutableRange(final boolean ascending) throws Exception {
    return ascending ?
        mutable.range(true, new Object[] { 100L }, true, new Object[] { 199L }, true) :
        mutable.range(false, new Object[] { 199L }, true, new Object[] { 100L }, true);
  }

  private static int count(final IndexCursor cursor) {
    int n = 0;
    while (cursor.hasNext())
      if (cursor.next() != null)
        n++;
    return n;
  }
}
