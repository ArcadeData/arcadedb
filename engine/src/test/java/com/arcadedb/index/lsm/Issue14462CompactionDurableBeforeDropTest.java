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
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.engine.PageId;
import com.arcadedb.engine.PageManager;
import com.arcadedb.engine.PaginatedComponent;
import com.arcadedb.engine.PaginatedComponentFile;
import com.arcadedb.exception.TimeoutException;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.Predicate;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #14462: a compaction deleted its source files (the previous mutable file, and on a full compaction the previous
 * compacted file) before the pages of the new files were durable. Those pages are written WITHOUT the WAL and were never
 * forced, so a power loss or an OS crash in that window lost the index entries for good: the WAL had nothing to replay and the
 * source pages were gone. The records stayed, with no index entry.
 * {@link #theFilesTheSwapPublishesAreForcedBeforeTheReplacedFilesAreDropped()} checks that the files are forced at that point.
 * <p>
 * The process-kill variants guard the other half of the same window: the full pages of a series are first queued to the
 * asynchronous flush, and only the synchronous rewrite of the whole series when it is finished (and the wait before the swap)
 * keeps a kill from finding them still queued. The kill is simulated with the page flush held back
 * ({@link PageManager#suspendFlushAndExecute}) while the compaction runs, and {@link DatabaseInternal#kill()} inside it, which
 * drops every page the flush did not write: exactly what a process kill leaves on disk.
 * <p>
 * The failure variants force a file to fail its fsync ({@link LSMTreeIndex#setForceFailureTestHook}): the compaction, or the
 * {@code REBUILD INDEX} that publishes its result the same way, must then leave the index on the files it had, drop the new ones
 * and succeed on the next attempt.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class Issue14462CompactionDurableBeforeDropTest extends TestHelper {
  private static final String TYPE_NAME = "Event";
  private static final int    ROUND     = 3_000;

  @Test
  void aFirstCompactionWhosePagesAreNotOnDiskLosesNoKeyToACrash() throws Exception {
    createType();
    insert(0, ROUND);

    compactWithTheFlushHeldBackThenCrash();

    assertEveryKeyFoundAfterReopen(ROUND);
  }

  @Test
  void aLaterIncrementalRoundWhosePagesAreNotOnDiskLosesNoKeyToACrash() throws Exception {
    createType();
    insert(0, ROUND);
    compact();
    assertThat(bucketIndex().getMutableIndex().getSubIndex()).isNotNull();

    insert(ROUND, ROUND);
    compactWithTheFlushHeldBackThenCrash();

    assertEveryKeyFoundAfterReopen(2 * ROUND);
  }

  @Test
  void aFullCompactionWhosePagesAreNotOnDiskLosesNoKeyToACrash() throws Exception {
    createType();
    insert(0, ROUND);
    compact();
    final LSMTreeIndexCompacted firstCompacted = bucketIndex().getMutableIndex().getSubIndex();
    assertThat(firstCompacted).isNotNull();

    // the next round merges every series into a NEW compacted file and retires the one above
    ((DatabaseInternal) database).getConfiguration().setValue(GlobalConfiguration.INDEX_COMPACTION_FULL_SERIES, 1);
    insert(ROUND, ROUND);
    compactWithTheFlushHeldBackThenCrash();

    assertEveryKeyFoundAfterReopen(2 * ROUND);
  }

  /**
   * The files a swap publishes must be on the disk, forced, by the time the source files can go: the schema the swap saved
   * names them, and the files they replace are dropped right after this point. A page only in the OS cache is lost to a power
   * loss or an OS crash, which used to lose the index entries of the series for good (the WAL never had them). Checked on the
   * first round (new compacted file), on an incremental round (series appended to it) and on a full compaction (new file
   * again), at the point between the schema save and the drop of the replaced files.
   * <p>
   * No page of those files may be left in the flush queue either: that is also what keeps the rename of a new compacted file
   * ({@code removeTempSuffix()}, inside the swap) from meeting a queued page of it.
   */
  @Test
  void theFilesTheSwapPublishesAreForcedBeforeTheReplacedFilesAreDropped() throws Exception {
    createType();
    insert(0, ROUND);
    assertPublishedFilesDurableAtTheSwap();

    insert(ROUND, ROUND);
    assertPublishedFilesDurableAtTheSwap();

    ((DatabaseInternal) database).getConfiguration().setValue(GlobalConfiguration.INDEX_COMPACTION_FULL_SERIES, 1);
    final LSMTreeIndexCompacted beforeFull = bucketIndex().getMutableIndex().getSubIndex();
    insert(2 * ROUND, ROUND);
    assertPublishedFilesDurableAtTheSwap();
    assertThat(bucketIndex().getMutableIndex().getSubIndex()).as("the last round must be a full compaction").isNotSameAs(beforeFull);

    assertEveryKeyFoundAfterReopen(3 * ROUND);
  }

  /**
   * A swap whose new mutable file cannot be forced (the disk refuses the fsync) must not be published: published, the commits
   * that follow go into a file the schema on disk does not name, and a restart replays them into a file the index never opens.
   * The round fails before the publication instead, the replaced files stay the live ones, the header of the compacted file
   * publishes what it published before (so the series of the round stay unpublished and are overwritten by the next one) and
   * the new mutable file is dropped. Checked on the first, an incremental and a full round, each retried once the disk accepts
   * the fsync again.
   */
  @Test
  void aSwapWhoseNewMutableFileCannotBeForcedIsNotPublished() throws Exception {
    createType();
    insert(0, ROUND);
    assertRoundRefused(component -> component instanceof LSMTreeIndexMutable, true, ROUND);
    compact();

    insert(ROUND, ROUND);
    assertRoundRefused(component -> component instanceof LSMTreeIndexMutable, true, 2 * ROUND);
    compact();

    ((DatabaseInternal) database).getConfiguration().setValue(GlobalConfiguration.INDEX_COMPACTION_FULL_SERIES, 1);
    final LSMTreeIndexCompacted beforeFull = bucketIndex().getMutableIndex().getSubIndex();
    insert(2 * ROUND, ROUND);
    assertRoundRefused(component -> component instanceof LSMTreeIndexMutable, true, 3 * ROUND);
    compact();
    assertThat(bucketIndex().getMutableIndex().getSubIndex()).as("the last round must be a full compaction").isNotSameAs(beforeFull);

    assertEveryKeyFoundAfterReopen(3 * ROUND);
  }

  /**
   * The series a round wrote, or their bloom filter, cannot be forced: the round is refused before its swap, rolled back, and
   * retried later ({@link LSMTreeIndex#compact()} answers false). Checked on the first, an incremental and a full round.
   */
  @Test
  void aRoundWhoseSeriesCannotBeForcedIsRolledBack() throws Exception {
    createType();
    insert(0, ROUND);
    assertRoundRefused(component -> component instanceof LSMTreeIndexCompacted, false, ROUND);
    compact();

    insert(ROUND, ROUND);
    assertRoundRefused(component -> component instanceof LSMTreeIndexBloomFilter, false, 2 * ROUND);
    compact();

    ((DatabaseInternal) database).getConfiguration().setValue(GlobalConfiguration.INDEX_COMPACTION_FULL_SERIES, 1);
    insert(2 * ROUND, ROUND);
    assertRoundRefused(component -> component instanceof LSMTreeIndexCompacted, false, 3 * ROUND);
    compact();

    assertEveryKeyFoundAfterReopen(3 * ROUND);
  }

  /**
   * {@code REBUILD INDEX} writes the new compacted file with the sorted bulk loader and publishes it as a full compaction does,
   * dropping the files it replaces. A new file that cannot be forced fails the rebuild before the publication: the index keeps
   * the files it had, and the new ones are dropped.
   */
  @Test
  void aRebuildWhoseFilesCannotBeForcedKeepsTheIndexItHad() throws Exception {
    createType();
    insert(0, ROUND);
    compact();
    insert(ROUND, ROUND);

    for (final Predicate<PaginatedComponent> failing : List.<Predicate<PaginatedComponent>>of(
        component -> component instanceof LSMTreeIndexMutable, component -> component instanceof LSMTreeIndexCompacted)) {
      final LSMTreeIndexMutable mutableBefore = bucketIndex().getMutableIndex();
      final LSMTreeIndexCompacted compactedBefore = mutableBefore.getSubIndex();
      final Set<String> filesBefore = indexFilesOnDisk();

      LSMTreeIndex.setForceFailureTestHook(failing);
      try {
        assertThatThrownBy(() -> database.command("sql", "REBUILD INDEX `" + typeIndex().getName() + "`")).as("rebuild")
            .isNotNull();
      } finally {
        LSMTreeIndex.setForceFailureTestHook(null);
      }

      assertThat(bucketIndex().getMutableIndex()).as("live mutable file").isSameAs(mutableBefore);
      assertThat(bucketIndex().getMutableIndex().getSubIndex()).as("live compacted file").isSameAs(compactedBefore);
      assertThat(indexFilesOnDisk()).as("index files").isEqualTo(filesBefore);
      assertThat(countByIndex(2 * ROUND)).as("keys found through the index").isEqualTo(2 * ROUND);
    }

    database.command("sql", "REBUILD INDEX `" + typeIndex().getName() + "`");
    assertEveryKeyFoundAfterReopen(2 * ROUND);
  }

  private void assertRoundRefused(final Predicate<PaginatedComponent> failing, final boolean throwsFromTheSwap, final int keys)
      throws Exception {
    final LSMTreeIndex index = bucketIndex();
    final LSMTreeIndexMutable mutableBefore = index.getMutableIndex();
    final LSMTreeIndexCompacted compactedBefore = mutableBefore.getSubIndex();
    final int publishedBefore = compactedBefore != null ? compactedBefore.getPublishedTotalPages() : -1;
    final int pagesBefore = compactedBefore != null ? compactedBefore.getTotalPages() : -1;
    final Set<String> filesBefore = indexFilesOnDisk();

    LSMTreeIndex.setForceFailureTestHook(failing);
    try {
      assertThat(index.scheduleCompaction()).isTrue();
      if (throwsFromTheSwap)
        assertThatThrownBy(index::compact).as("compaction").hasRootCauseInstanceOf(IOException.class)
            .rootCause().hasMessageContaining("could not be forced to the disk");
      else
        assertThat(index.compact()).as("compaction").isFalse();
    } finally {
      LSMTreeIndex.setForceFailureTestHook(null);
    }

    assertThat(index.getMutableIndex()).as("live mutable file").isSameAs(mutableBefore);
    assertThat(index.getMutableIndex().getSubIndex()).as("live compacted file").isSameAs(compactedBefore);
    if (compactedBefore != null) {
      assertThat(compactedBefore.getPublishedTotalPages()).as("pages the compacted header publishes").isEqualTo(publishedBefore);
      assertThat(compactedBefore.getTotalPages()).as("pages of the compacted file").isEqualTo(pagesBefore);
    }
    assertThat(indexFilesOnDisk()).as("index files: the ones of the refused round are dropped").isEqualTo(filesBefore);
    assertThat(countByIndex(keys)).as("keys found through the index").isEqualTo(keys);
  }

  private Set<String> indexFilesOnDisk() {
    final Set<String> names = new TreeSet<>();
    final String[] files = new File(database.getDatabasePath()).list();
    if (files != null)
      for (final String name : files)
        if (name.endsWith("idx"))
          names.add(name);
    return names;
  }

  private void assertPublishedFilesDurableAtTheSwap() throws Exception {
    final LSMTreeIndex index = bucketIndex();
    final List<String> notDurable = new ArrayList<>();
    final List<String> checked = new ArrayList<>();
    LSMTreeIndex.setAfterSwapTestHook(() -> {
      final LSMTreeIndexMutable newMutable = index.getMutableIndex();
      final LSMTreeIndexCompacted compacted = newMutable.getSubIndex();
      checkDurable(newMutable, notDurable, checked);
      checkDurable(compacted, notDurable, checked);
      if (compacted.getBloomFilter() != null)
        checkDurable(compacted.getBloomFilter(), notDurable, checked);
    });
    try {
      compact();
    } finally {
      LSMTreeIndex.setAfterSwapTestHook(null);
    }
    // the new mutable file, the compacted file and its bloom filter (on by default)
    assertThat(checked).as("the swap must have run").hasSize(3);
    assertThat(notDurable).as("published files not durable when the replaced files can be dropped").isEmpty();
  }

  private void checkDurable(final PaginatedComponent component, final List<String> notDurable, final List<String> checked) {
    final DatabaseInternal db = (DatabaseInternal) database;
    checked.add(component.getName());
    if (((PaginatedComponentFile) db.getFileManager().getFile(component.getFileId())).isModifiedSinceLastSync())
      notDurable.add(component.getName() + " written since its last fsync");
    for (int pageNumber = 0; pageNumber < component.getTotalPages(); ++pageNumber)
      if (db.getPageManager().getPendingVersionOfPage(new PageId(db, component.getFileId(), pageNumber)) > -1)
        notDurable.add(component.getName() + "#" + pageNumber + " still queued for the flush");
  }

  private void compactWithTheFlushHeldBackThenCrash() throws Exception {
    final DatabaseInternal db = (DatabaseInternal) database;
    // what the inserts committed is on disk already: only the compaction's own pages are held back below
    assertThat(db.getPageManager().waitAllPagesOfDatabaseAreFlushed(db)).isTrue();

    final LSMTreeIndex index = bucketIndex();
    db.getPageManager().suspendFlushAndExecute(db, () -> {
      try {
        // the compactor directly: LSMTreeIndex.compact() postpones a compaction while the flush is suspended, and the point is
        // a compaction whose pages the flush has not written yet when it publishes
        new LSMTreeIndexCompactor().compact(index);
      } catch (final TimeoutException e) {
        // the compaction refused to publish files that are not on the disk: it is retried later, nothing is lost
      }
      db.kill();
    });
    // releases the killed instance (as IndexHeaderPageReplayedOnRecoveryTest does): the next open recovers from what is on disk
    database.close();

    database = factory.open();
  }

  private void assertEveryKeyFoundAfterReopen(final int keys) throws Exception {
    assertThat(database.countType(TYPE_NAME, false)).as("records").isEqualTo(keys);
    assertThat(countByIndex(keys)).as("keys found through the index").isEqualTo(keys);

    reopenDatabase();
    assertThat(countByIndex(keys)).as("keys found through the index after a clean reopen").isEqualTo(keys);

    // the index compacts again on what the crash left behind
    compact();
    reopenDatabase();
    assertThat(countByIndex(keys)).as("keys found through the index after a further compaction").isEqualTo(keys);
  }

  private void compact() throws Exception {
    final LSMTreeIndex index = bucketIndex();
    assertThat(index.scheduleCompaction()).isTrue();
    index.compact();
  }

  private void createType() {
    database.transaction(() -> {
      final DocumentType type = database.getSchema().buildDocumentType().withName(TYPE_NAME).withTotalBuckets(1).create();
      type.createProperty("eid", Type.INTEGER);
      database.getSchema().buildTypeIndex(TYPE_NAME, new String[] { "eid" }).withType(Schema.INDEX_TYPE.LSM_TREE).withUnique(true)
          .withPageSize(4_096).create();
    });
  }

  private void insert(final int from, final int count) {
    database.transaction(() -> {
      for (int i = from; i < from + count; i++)
        database.newDocument(TYPE_NAME).set("eid", i).save();
    });
  }

  private TypeIndex typeIndex() {
    return database.getSchema().getType(TYPE_NAME).getIndexesByProperties("eid").getFirst();
  }

  private LSMTreeIndex bucketIndex() {
    return (LSMTreeIndex) typeIndex().getIndexesOnBuckets()[0];
  }

  private long countByIndex(final int keys) {
    long found = 0;
    for (int i = 0; i < keys; i++)
      if (typeIndex().get(new Object[] { i }).hasNext())
        ++found;
    return found;
  }
}
