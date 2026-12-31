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

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.TestHelper;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.exception.DatabaseIsReadOnlyException;
import com.arcadedb.index.IndexInternal.INDEX_STATUS;
import com.arcadedb.query.sql.executor.ResultSet;

import org.junit.jupiter.api.Test;

import java.util.Random;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@code COMPACT INDEX} of a type index reserves every bucket sub-index ({@code AVAILABLE -> COMPACTION_SCHEDULED}) before it
 * compacts any of them (issue #14504). A reservation nothing is going to use must be handed back: left in place, the sub-index
 * never schedules a compaction again, and every DROP INDEX of it is refused with a NeedRetryException until the database is
 * reopened.
 */
class TypeIndexCompactionReservationTest extends TestHelper {
  private static final int BUCKETS = 3;

  @Test
  void aBusyVectorSubIndexLeavesTheOtherSubIndexesUsable() {
    final Object minPages = GlobalConfiguration.INDEX_COMPACTION_MIN_PAGES_SCHEDULE.getValue();
    final Object bloat = GlobalConfiguration.VECTOR_INDEX_COMPACTION_BLOAT_FACTOR.getValue();
    final Object inactivity = GlobalConfiguration.VECTOR_INDEX_INACTIVITY_REBUILD_TIMEOUT_MS.getValue();
    // No automatic compaction or rebuild may move the status of a sub-index while the test holds it
    GlobalConfiguration.INDEX_COMPACTION_MIN_PAGES_SCHEDULE.setValue(0);
    GlobalConfiguration.VECTOR_INDEX_COMPACTION_BLOAT_FACTOR.setValue(0);
    GlobalConfiguration.VECTOR_INDEX_INACTIVITY_REBUILD_TIMEOUT_MS.setValue(0);
    try {
      createVectorType();
      assertBusySubIndexLeavesTheOthersUsable("Doc[embedding]", true);
    } finally {
      GlobalConfiguration.INDEX_COMPACTION_MIN_PAGES_SCHEDULE.setValue(minPages);
      GlobalConfiguration.VECTOR_INDEX_COMPACTION_BLOAT_FACTOR.setValue(bloat);
      GlobalConfiguration.VECTOR_INDEX_INACTIVITY_REBUILD_TIMEOUT_MS.setValue(inactivity);
    }
  }

  @Test
  void aBusyLsmTreeSubIndexLeavesTheOtherSubIndexesUsable() {
    createLsmTreeType();
    // A plain LSM-tree index this small has nothing to merge, so the second COMPACT INDEX runs but compacts nothing
    assertBusySubIndexLeavesTheOthersUsable("Item[id]", false);
  }

  @Test
  void aSubIndexThatRefusesTheReservationReleasesTheEarlierOnes() {
    createLsmTreeType();
    final TypeIndex typeIndex = (TypeIndex) database.getSchema().getIndexByName("Item[id]");
    final IndexInternal[] subIndexes = typeIndex.getIndexesOnBuckets();
    assertThat(subIndexes).hasSize(BUCKETS);

    final IndexInternal busy = subIndexes[BUCKETS - 1];
    assertThat(busy.setStatus(new INDEX_STATUS[] { INDEX_STATUS.AVAILABLE }, INDEX_STATUS.UNAVAILABLE)).isTrue();
    try {
      assertThat(typeIndex.scheduleCompaction()).isFalse();
    } finally {
      assertThat(busy.setStatus(new INDEX_STATUS[] { INDEX_STATUS.UNAVAILABLE }, INDEX_STATUS.AVAILABLE)).isTrue();
    }

    assertEverySubIndexIsAvailable(subIndexes);
  }

  /**
   * A sub-index whose compaction throws before it starts (here: the database is read-only) must not keep its reservation, and
   * neither may the sub-indexes after it, which the type index never reaches.
   */
  @Test
  void aFailingCompactionReleasesTheFailingAndTheLaterSubIndexes() {
    createLsmTreeType();
    reopenDatabaseInReadOnlyMode();
    try {
      final TypeIndex typeIndex = (TypeIndex) database.getSchema().getIndexByName("Item[id]");
      final IndexInternal[] subIndexes = typeIndex.getIndexesOnBuckets();
      assertThat(subIndexes).hasSize(BUCKETS);

      assertThat(typeIndex.scheduleCompaction()).isTrue();
      assertThatThrownBy(typeIndex::compact).isInstanceOf(DatabaseIsReadOnlyException.class);

      assertEverySubIndexIsAvailable(subIndexes);
    } finally {
      reopenDatabase();
    }
  }

  /**
   * A backup that suspends page flushing between the reservation and the compaction makes each sub-index give up before it
   * starts. The reservation has to be handed back, or the index never compacts again.
   */
  @Test
  void aCompactionPostponedByABackupReleasesEverySubIndex() throws Exception {
    createLsmTreeType();
    final TypeIndex typeIndex = (TypeIndex) database.getSchema().getIndexByName("Item[id]");
    final IndexInternal[] subIndexes = typeIndex.getIndexesOnBuckets();
    assertThat(subIndexes).hasSize(BUCKETS);

    assertThat(typeIndex.scheduleCompaction()).isTrue();
    final AtomicBoolean compacted = new AtomicBoolean(true);
    ((DatabaseInternal) database).getPageManager().suspendFlushAndExecute(database, () -> compacted.set(typeIndex.compact()));
    assertThat(compacted.get()).isFalse();

    assertEverySubIndexIsAvailable(subIndexes);

    database.command("sql", "drop index `Item[id]`").close();
    assertThat(database.getSchema().existsIndex("Item[id]")).isFalse();
  }

  private void assertBusySubIndexLeavesTheOthersUsable(final String indexName, final boolean expectCompaction) {
    final TypeIndex typeIndex = (TypeIndex) database.getSchema().getIndexByName(indexName);
    final IndexInternal[] subIndexes = typeIndex.getIndexesOnBuckets();
    assertThat(subIndexes).hasSize(BUCKETS);

    // The last sub-index is busy, as it is while a REBUILD INDEX or a compaction of its own runs
    final IndexInternal busy = subIndexes[BUCKETS - 1];
    assertThat(busy.setStatus(new INDEX_STATUS[] { INDEX_STATUS.AVAILABLE }, INDEX_STATUS.UNAVAILABLE)).isTrue();
    try {
      assertThat(compactIndex(indexName)).as("a type index with a busy sub-index is not compacted").isFalse();
    } finally {
      assertThat(busy.setStatus(new INDEX_STATUS[] { INDEX_STATUS.UNAVAILABLE }, INDEX_STATUS.AVAILABLE)).isTrue();
    }

    assertEverySubIndexIsAvailable(subIndexes);

    if (expectCompaction)
      assertThat(compactIndex(indexName)).as("the next COMPACT INDEX runs").isTrue();
    else
      compactIndex(indexName);
    assertEverySubIndexIsAvailable(subIndexes);

    database.command("sql", "drop index `" + indexName + "`").close();
    assertThat(database.getSchema().existsIndex(indexName)).isFalse();
  }

  /**
   * Nothing runs any more: each sub-index must take a new reservation, which only an AVAILABLE one does. The reservation is
   * handed straight back.
   */
  private static void assertEverySubIndexIsAvailable(final IndexInternal[] subIndexes) {
    for (final IndexInternal subIndex : subIndexes) {
      assertThat(subIndex.scheduleCompaction()).as("sub-index " + subIndex.getName() + " is available again").isTrue();
      assertThat(subIndex.setStatus(new INDEX_STATUS[] { INDEX_STATUS.COMPACTION_SCHEDULED }, INDEX_STATUS.AVAILABLE)).isTrue();
    }
  }

  private void createLsmTreeType() {
    database.command("sql", "create document type Item buckets " + BUCKETS);
    database.command("sql", "create property Item.id INTEGER");
    database.command("sql", "create index on Item (id) NOTUNIQUE");
    database.transaction(() -> {
      for (int i = 0; i < 90; i++)
        database.newDocument("Item").set("id", i).save();
    });
  }

  private void createVectorType() {
    database.command("sql", "create vertex type Doc buckets " + BUCKETS);
    database.command("sql", "create property Doc.embedding ARRAY_OF_FLOATS");
    database.command("sql", "create index on Doc (embedding) LSM_VECTOR METADATA {dimensions: 4, similarity: 'EUCLIDEAN'}");
    final Random random = new Random(7);
    database.transaction(() -> {
      for (int i = 0; i < 90; i++) {
        final float[] vector = new float[4];
        for (int d = 0; d < vector.length; d++)
          vector[d] = random.nextFloat();
        database.newVertex("Doc").set("embedding", vector).save();
      }
    });
  }

  private boolean compactIndex(final String indexName) {
    try (final ResultSet rs = database.command("sql", "COMPACT INDEX `" + indexName + "`")) {
      assertThat(rs.hasNext()).isTrue();
      return rs.next().<Boolean>getProperty("compacted");
    }
  }
}
