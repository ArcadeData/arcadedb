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
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.util.Collection;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Regression tests for an LSM index whose compacted sub-index the load could not attach: it is reported, held from compaction
 * and repaired by {@code CHECK DATABASE FIX}, and a compaction failing after the swap no longer rolls back the file the new
 * mutable file names, which is how a node reached that state.
 */
class LSMTreeIndexDetachedSubIndexTest extends TestHelper {
  /*
   * Issue #12348: a node whose LSM index could not attach its compacted sub-index ("Invalid sub-index ... File with id N was not
   * found") served the index from its mutable pages alone, a partial index that a UNIQUE constraint enforces too, while
   * {@code CHECK DATABASE} reported it healthy. The detach was visible only as a log line at load.
   * <p>
   * The node's state is rebuilt here the way it is reached: the compacted file of a compacted index is gone from the disk when the
   * database opens.
   */
  private static final String TYPE_NAME      = "Event";
  private static final int    COMPACTED_KEYS = 3_000;
  private static final int    MUTABLE_KEYS   = 200;

  // Regression: #12348
  @Test
  void aSubIndexTheLoadCouldNotAttachIsReportedHeldFromCompactionAndRepairedByFix() throws Exception {
    database.transaction(() -> {
      final DocumentType type = database.getSchema().buildDocumentType().withName(TYPE_NAME).withTotalBuckets(1).create();
      type.createProperty("eid", Type.INTEGER);
      database.getSchema().buildTypeIndex(TYPE_NAME, new String[] { "eid" }).withType(Schema.INDEX_TYPE.LSM_TREE).withUnique(true)
          .withPageSize(4_096).create();
    });

    insert(0, COMPACTED_KEYS);

    final LSMTreeIndex bucketIndex = bucketIndex();
    assertThat(bucketIndex.scheduleCompaction()).isTrue();
    assertThat(bucketIndex.compact()).as("the index must be compacted to have a sub-index to lose").isTrue();

    final LSMTreeIndexCompacted compacted = bucketIndex().getMutableIndex().getSubIndex();
    assertThat(compacted).isNotNull();
    final String compactedPath = ((DatabaseInternal) database).getFileManager().getFile(compacted.getFileId()).getFilePath();
    final String compactedName = new File(compactedPath).getName();
    final String compactedBase = compactedName.substring(0, compactedName.lastIndexOf('.'));

    // keys written after the compaction stay in the mutable file, the only part a detached index still serves
    insert(COMPACTED_KEYS, MUTABLE_KEYS);

    database.close();
    final File[] files = new File(database.getDatabasePath()).listFiles((dir, name) -> name.startsWith(compactedBase + "."));
    assertThat(files).isNotEmpty();
    for (final File f : files)
      assertThat(f.delete()).isTrue();
    database = factory.open();
    final LSMTreeIndexMutable mutable = bucketIndex().getMutableIndex();
    assertThat(mutable.getSubIndex()).isNull();
    assertThat(mutable.getDetachedSubIndex()).as("the load must remember why the sub-index is not attached").contains("could not be loaded");
    assertThat(countByIndex()).as("the index serves its mutable pages only").isGreaterThanOrEqualTo(MUTABLE_KEYS)
        .isLessThan(COMPACTED_KEYS);

    // the read-only check reports it as a corrupted index, naming why
    final Result check = check("CHECK DATABASE");
    assertThat((Collection<String>) check.getProperty("corruptedIndexes")).contains(bucketIndex().getName());
    assertThat(String.valueOf(check.<Collection<String>>getProperty("warnings"))).contains("could not be loaded")
        .contains("must be rebuilt");

    // a compaction would write the partial index out as the whole one and drop the only trace of the loss
    assertThat(bucketIndex().scheduleCompaction()).isTrue();
    assertThat(bucketIndex().compact()).isFalse();
    assertThat(bucketIndex().getMutableIndex().getDetachedSubIndex()).isNotNull();

    final Result fix = check("CHECK DATABASE FIX");
    assertThat((Collection<String>) fix.getProperty("rebuiltIndexes")).contains(bucketIndex().getName());

    assertThat(bucketIndex().getMutableIndex().getDetachedSubIndex()).isNull();
    assertThat(countByIndex()).as("FIX rebuilds the index from the records").isEqualTo(COMPACTED_KEYS + MUTABLE_KEYS);

    final Result after = check("CHECK DATABASE");
    assertThat((Collection<String>) after.getProperty("corruptedIndexes")).isEmpty();
  }

  private void insert(final int from, final int count) {
    database.transaction(() -> {
      for (int i = from; i < from + count; i++)
        database.newDocument(TYPE_NAME).set("eid", i).save();
    });
  }

  private LSMTreeIndex bucketIndex() {
    final TypeIndex typeIndex = database.getSchema().getType(TYPE_NAME).getIndexesByProperties("eid").getFirst();
    return (LSMTreeIndex) typeIndex.getIndexesOnBuckets()[0];
  }

  private long countByIndex() {
    long found = 0;
    final TypeIndex typeIndex = database.getSchema().getType(TYPE_NAME).getIndexesByProperties("eid").getFirst();
    for (int i = 0; i < COMPACTED_KEYS + MUTABLE_KEYS; i++)
      if (typeIndex.get(new Object[] { i }).hasNext())
        ++found;
    return found;
  }

  private Result check(final String statement) {
    try (final ResultSet rs = database.command("sql", statement)) {
      return rs.next();
    }
  }

  /*
   * Issue #12348: a compaction that failed AFTER it swapped the new mutable file in (an {@link OutOfMemoryError} formatting its
   * log line, for one) rolled its compacted file back as if nothing had been swapped: the first compaction dropped the file the
   * new mutable file already named, a later round rolled back the pages of the series the new mutable file no longer holds. The
   * index lost those entries, and every later open logged "Invalid sub-index ... File with id N was not found".
   * <p>
   * The failure is injected right after the swap with {@link LSMTreeIndex#setAfterSwapTestHook}.
   */
  private static final int    ROUND     = 2_000;

  // Regression: #12348
  @Test
  void aFirstCompactionFailingPastTheSwapKeepsTheFileTheNewMutableNames() throws Exception {
    createType();
    insert(0, ROUND);

    compactFailingPastTheSwap();

    assertCompleteAfterReopen(ROUND);
  }

  // Regression: #12348
  @Test
  void aLaterRoundFailingPastTheSwapKeepsTheSeriesItWrote() throws Exception {
    createType();
    insert(0, ROUND);
    assertThat(bucketIndexPastSwap().scheduleCompaction()).isTrue();
    assertThat(bucketIndexPastSwap().compact()).isTrue();
    assertThat(bucketIndexPastSwap().getMutableIndex().getSubIndex()).isNotNull();

    insert(ROUND, ROUND);
    compactFailingPastTheSwap();

    assertCompleteAfterReopen(2 * ROUND);
  }

  private void compactFailingPastTheSwap() {
    final LSMTreeIndex index = bucketIndexPastSwap();
    final LSMTreeIndexMutable before = index.getMutableIndex();
    assertThat(index.scheduleCompaction()).isTrue();
    LSMTreeIndex.setAfterSwapTestHook(() -> {
      throw new OutOfMemoryError("injected past the swap");
    });
    try {
      assertThatThrownBy(index::compact).isInstanceOf(OutOfMemoryError.class);
    } finally {
      LSMTreeIndex.setAfterSwapTestHook(null);
    }
    assertThat(index.getMutableIndex()).as("the failure must come after the swap for the test to mean anything").isNotSameAs(before);
    assertThat(index.getMutableIndex().getSubIndex()).isNotNull();
  }

  private void assertCompleteAfterReopen(final int keys) {
    assertThat(countByIndexPastSwap(keys)).as("before the reopen").isEqualTo(keys);

    reopenDatabase();

    final LSMTreeIndexMutable mutable = bucketIndexPastSwap().getMutableIndex();
    assertThat(mutable.getDetachedSubIndex()).as("the sub-index the new mutable file names must still be there").isNull();
    assertThat(mutable.getSubIndex()).isNotNull();
    assertThat(countByIndexPastSwap(keys)).as("after the reopen").isEqualTo(keys);
  }

  private void createType() {
    database.transaction(() -> {
      final DocumentType type = database.getSchema().buildDocumentType().withName(TYPE_NAME).withTotalBuckets(1).create();
      type.createProperty("eid", Type.INTEGER);
      database.getSchema().buildTypeIndex(TYPE_NAME, new String[] { "eid" }).withType(Schema.INDEX_TYPE.LSM_TREE).withUnique(true)
          .withPageSize(4_096).create();
    });
  }

  private TypeIndex typeIndex() {
    return database.getSchema().getType(TYPE_NAME).getIndexesByProperties("eid").getFirst();
  }

  private LSMTreeIndex bucketIndexPastSwap() {
    return (LSMTreeIndex) typeIndex().getIndexesOnBuckets()[0];
  }

  private long countByIndexPastSwap(final int keys) {
    long found = 0;
    for (int i = 0; i < keys; i++)
      if (typeIndex().get(new Object[] { i }).hasNext())
        ++found;
    return found;
  }
}
