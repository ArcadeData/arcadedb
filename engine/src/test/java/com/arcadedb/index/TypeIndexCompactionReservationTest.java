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
import com.arcadedb.index.IndexInternal.INDEX_STATUS;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.DocumentType;

import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.io.IOException;
import java.util.Random;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@code COMPACT INDEX} of a type index reserves every bucket sub-index ({@code AVAILABLE -> COMPACTION_SCHEDULED}) before it
 * compacts any of them. A reservation nothing is going to use must be handed back: left in place, the sub-index never
 * schedules a compaction again, and every DROP INDEX and REBUILD INDEX of it is refused with a NeedRetryException until the
 * database is reopened.
 */
class TypeIndexCompactionReservationTest extends TestHelper {
  private static final String TYPE_NAME  = "Doc";
  private static final String INDEX_NAME = "Doc[embedding]";
  private static final int    BUCKETS    = 3;

  @Test
  void aBusySubIndexLeavesTheOtherSubIndexesUsable() {
    final Object minPages = GlobalConfiguration.INDEX_COMPACTION_MIN_PAGES_SCHEDULE.getValue();
    final Object bloat = GlobalConfiguration.VECTOR_INDEX_COMPACTION_BLOAT_FACTOR.getValue();
    final Object inactivity = GlobalConfiguration.VECTOR_INDEX_INACTIVITY_REBUILD_TIMEOUT_MS.getValue();
    // No automatic compaction or rebuild may move the status of a sub-index while the test holds it
    GlobalConfiguration.INDEX_COMPACTION_MIN_PAGES_SCHEDULE.setValue(0);
    GlobalConfiguration.VECTOR_INDEX_COMPACTION_BLOAT_FACTOR.setValue(0);
    GlobalConfiguration.VECTOR_INDEX_INACTIVITY_REBUILD_TIMEOUT_MS.setValue(0);
    try {
      createVectorType();

      final TypeIndex typeIndex = (TypeIndex) database.getSchema().getIndexByName(INDEX_NAME);
      final IndexInternal[] subIndexes = typeIndex.getIndexesOnBuckets();
      assertThat(subIndexes).hasSize(BUCKETS);

      // The last sub-index is busy, as it is while a REBUILD INDEX or a compaction of its own runs
      final IndexInternal busy = subIndexes[BUCKETS - 1];
      assertThat(busy.setStatus(new INDEX_STATUS[] { INDEX_STATUS.AVAILABLE }, INDEX_STATUS.UNAVAILABLE)).isTrue();

      assertThat(compactIndex()).as("a type index with a busy sub-index is not compacted").isFalse();

      assertThat(busy.setStatus(new INDEX_STATUS[] { INDEX_STATUS.UNAVAILABLE }, INDEX_STATUS.AVAILABLE)).isTrue();

      // Nothing runs any more: each sub-index must take a new reservation, which only an AVAILABLE one does
      for (final IndexInternal subIndex : subIndexes) {
        assertThat(subIndex.scheduleCompaction()).as("sub-index " + subIndex.getName() + " is available again").isTrue();
        assertThat(subIndex.setStatus(new INDEX_STATUS[] { INDEX_STATUS.COMPACTION_SCHEDULED }, INDEX_STATUS.AVAILABLE)).isTrue();
      }

      assertThat(compactIndex()).as("the next COMPACT INDEX runs").isTrue();

      database.command("sql", "drop index `" + INDEX_NAME + "`");
      assertThat(database.getSchema().existsIndex(INDEX_NAME)).isFalse();
    } finally {
      GlobalConfiguration.INDEX_COMPACTION_MIN_PAGES_SCHEDULE.setValue(minPages);
      GlobalConfiguration.VECTOR_INDEX_COMPACTION_BLOAT_FACTOR.setValue(bloat);
      GlobalConfiguration.VECTOR_INDEX_INACTIVITY_REBUILD_TIMEOUT_MS.setValue(inactivity);
    }
  }

  @Test
  void aFailingCompactionLeavesTheLaterSubIndexesUsable() throws Exception {
    final DocumentType type = database.getSchema().createDocumentType(TYPE_NAME);
    final IndexInternal first = Mockito.mock(IndexInternal.class);
    final IndexInternal second = Mockito.mock(IndexInternal.class);
    final IndexInternal third = Mockito.mock(IndexInternal.class);
    Mockito.when(first.scheduleCompaction()).thenReturn(true);
    Mockito.when(second.scheduleCompaction()).thenReturn(true);
    Mockito.when(third.scheduleCompaction()).thenReturn(true);
    Mockito.when(first.compact()).thenThrow(new IOException("disk full"));

    final TypeIndex probe = new TypeIndex("probe", type);
    probe.addIndexOnBucket(first);
    probe.addIndexOnBucket(second);
    probe.addIndexOnBucket(third);

    assertThat(probe.scheduleCompaction()).isTrue();
    assertThatThrownBy(probe::compact).isInstanceOf(IOException.class);

    // The failing sub-index gives its own reservation back; the two it never reached are given back by the type index
    final INDEX_STATUS[] reserved = { INDEX_STATUS.COMPACTION_SCHEDULED };
    Mockito.verify(first, Mockito.never()).setStatus(reserved, INDEX_STATUS.AVAILABLE);
    Mockito.verify(second).setStatus(reserved, INDEX_STATUS.AVAILABLE);
    Mockito.verify(third).setStatus(reserved, INDEX_STATUS.AVAILABLE);
    Mockito.verify(second, Mockito.never()).compact();
    Mockito.verify(third, Mockito.never()).compact();
  }

  @Test
  void aSubIndexThatRefusesTheReservationReleasesTheEarlierOnes() {
    final DocumentType type = database.getSchema().createDocumentType(TYPE_NAME);
    final IndexInternal first = Mockito.mock(IndexInternal.class);
    final IndexInternal second = Mockito.mock(IndexInternal.class);
    final IndexInternal third = Mockito.mock(IndexInternal.class);
    Mockito.when(first.scheduleCompaction()).thenReturn(true);
    Mockito.when(second.scheduleCompaction()).thenReturn(true);
    Mockito.when(third.scheduleCompaction()).thenReturn(false);

    final TypeIndex probe = new TypeIndex("probe", type);
    probe.addIndexOnBucket(first);
    probe.addIndexOnBucket(second);
    probe.addIndexOnBucket(third);

    assertThat(probe.scheduleCompaction()).isFalse();

    final INDEX_STATUS[] reserved = { INDEX_STATUS.COMPACTION_SCHEDULED };
    Mockito.verify(first).setStatus(reserved, INDEX_STATUS.AVAILABLE);
    Mockito.verify(second).setStatus(reserved, INDEX_STATUS.AVAILABLE);
    Mockito.verify(third, Mockito.never()).setStatus(reserved, INDEX_STATUS.AVAILABLE);
  }

  private void createVectorType() {
    database.command("sql", "create vertex type " + TYPE_NAME + " buckets " + BUCKETS);
    database.command("sql", "create property " + TYPE_NAME + ".embedding ARRAY_OF_FLOATS");
    database.command("sql",
        "create index on " + TYPE_NAME + " (embedding) LSM_VECTOR METADATA {dimensions: 4, similarity: 'EUCLIDEAN'}");
    final Random random = new Random(7);
    database.transaction(() -> {
      for (int i = 0; i < 90; i++) {
        final float[] vector = new float[4];
        for (int d = 0; d < vector.length; d++)
          vector[d] = random.nextFloat();
        database.newVertex(TYPE_NAME).set("embedding", vector).save();
      }
    });
  }

  private boolean compactIndex() {
    try (final ResultSet rs = database.command("sql", "COMPACT INDEX `" + INDEX_NAME + "`")) {
      assertThat(rs.hasNext()).isTrue();
      return rs.next().<Boolean>getProperty("compacted");
    }
  }
}
