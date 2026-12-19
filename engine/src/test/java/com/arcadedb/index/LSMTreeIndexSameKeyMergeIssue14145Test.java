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
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import com.arcadedb.database.RID;
import com.sun.management.ThreadMXBean;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.lang.management.ManagementFactory;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * Issue #14145: {@code LSMTreeIndexUnderlyingPageCursor.getKeys()} merged the values of the entries of a page holding the same
 * key by growing the array one entry at a time, copying everything merged so far for each entry: quadratic in the number of
 * entries of the key, so a top-5 read of a key held by 20,000 documents allocated about 12 MB. The merged array is now allocated
 * once.
 */
class LSMTreeIndexSameKeyMergeIssue14145Test extends TestHelper {
  private static final int KEYS            = 5;
  private static final int BATCH           = 500;
  // enough for the merge of one key to be the quadratic one the issue measured (about 12 MB before the fix)
  private static final int HOT_DOCUMENTS   = 100_000;
  // enough for every key to span many entries of a page, small enough for the regular lane
  private static final int MERGE_DOCUMENTS = 10_000;

  private void load(final int documents) {
    database.getSchema().createDocumentType("T").createProperty("k", Type.INTEGER);
    database.getSchema().createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, "T", "k");
    for (int from = 0; from < documents; from += BATCH) {
      final int start = from;
      // small transactions, so the entries of one key pile up in the pages instead of arriving as one sorted run
      database.transaction(() -> {
        for (int i = start; i < start + BATCH; i++)
          database.newDocument("T").set("k", i % KEYS).save();
      });
    }
  }

  /** What the merge must keep: every RID of a key, once, whichever direction and range the cursor reads. */
  @Test
  void everyRidOfAKeyIsReadOnceInBothDirections() {
    load(MERGE_DOCUMENTS);
    final TypeIndex index = database.getSchema().getType("T").getIndexByProperties("k");
    assertThat(ridsReadByTheCursor(index, true)).isEqualTo(MERGE_DOCUMENTS);
    assertThat(ridsReadByTheCursor(index, false)).isEqualTo(MERGE_DOCUMENTS);

    final List<Integer> counts = new ArrayList<>();
    for (int key = 0; key < KEYS; key++) {
      try (final ResultSet rs = database.query("sql", "SELECT count(*) AS c FROM T WHERE k = ?", key)) {
        counts.add(((Number) rs.next().getProperty("c")).intValue());
      }
    }
    assertThat(counts).containsOnly(MERGE_DOCUMENTS / KEYS);

    try (final ResultSet rs = database.query("sql", "SELECT count(*) AS c FROM T WHERE k >= 0")) {
      assertThat(((Number) rs.next().getProperty("c")).intValue()).isEqualTo(MERGE_DOCUMENTS);
    }
    final List<Integer> descending = new ArrayList<>();
    try (final ResultSet rs = database.query("sql", "SELECT k FROM T ORDER BY k DESC LIMIT 7")) {
      while (rs.hasNext())
        descending.add(rs.next().getProperty("k"));
    }
    assertThat(descending).containsOnly(KEYS - 1);
    assertThat(descending).hasSize(7);
  }

  /**
   * The bound only separates a linear merge from the quadratic one (about 12 MB before the fix, about 3.5 MB after, for the
   * statement below), measured as bytes allocated by this thread, which does not depend on the pace of the collector.
   */
  @Tag("slow")
  @Test
  void topRowsOfAHotKeyDoNotAllocateQuadratically() {
    // thread-allocated bytes are a HotSpot extension: a JVM without them skips the test instead of failing on the cast
    assumeTrue(ManagementFactory.getThreadMXBean() instanceof ThreadMXBean, "com.sun.management.ThreadMXBean not available");
    final ThreadMXBean threads = (ThreadMXBean) ManagementFactory.getThreadMXBean();
    assumeTrue(threads.isThreadAllocatedMemorySupported() && threads.isThreadAllocatedMemoryEnabled(),
        "thread allocated memory not measurable on this JVM");
    load(HOT_DOCUMENTS);
    final long thread = Thread.currentThread().threadId();
    // warm-up: class loading and the first plans are not what is measured
    for (int i = 0; i < 3; i++)
      drain("SELECT k FROM T ORDER BY k DESC LIMIT 5");

    final long before = threads.getThreadAllocatedBytes(thread);
    drain("SELECT k FROM T ORDER BY k DESC LIMIT 5");
    final long allocated = threads.getThreadAllocatedBytes(thread) - before;

    assertThat(allocated).as("bytes allocated by a LIMIT 5 read of an index whose keys hold %d documents each", HOT_DOCUMENTS / KEYS)
        .isLessThan(8L * 1024 * 1024);
  }

  /** Counts the RIDs the index cursor returns, failing on any RID read twice. */
  private static int ridsReadByTheCursor(final TypeIndex index, final boolean ascending) {
    final Set<RID> seen = new HashSet<>();
    int read = 0;
    final IndexCursor cursor = index.iterator(ascending);
    while (cursor.hasNext()) {
      final RID rid = cursor.next().getIdentity();
      assertThat(seen.add(rid)).as("RID %s read twice by the %s cursor", rid, ascending ? "ascending" : "descending").isTrue();
      ++read;
    }
    return read;
  }

  private void drain(final String sql) {
    try (final ResultSet rs = database.query("sql", sql)) {
      while (rs.hasNext())
        rs.next();
    }
  }
}
