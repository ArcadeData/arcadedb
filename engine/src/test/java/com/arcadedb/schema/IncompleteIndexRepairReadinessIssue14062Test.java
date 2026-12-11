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
package com.arcadedb.schema;

import com.arcadedb.TestHelper;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.bucketselectionstrategy.RoundRobinBucketSelectionStrategy;
import com.arcadedb.index.IndexBuildTestHooks;
import com.arcadedb.index.IndexCursor;
import com.arcadedb.index.IndexInternal;
import com.arcadedb.index.StaleIndexException;
import com.arcadedb.index.TypeIndex;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #14062: the repair of a type index that lacks a bucket index ({@code REBUILD INDEX}, {@code CHECK DATABASE FIX}) creates the
 * missing bucket index EMPTY and flags it awaiting fill, so the type index stays not ready for queries until it is filled. The bucket
 * index is attached to the type index before it is flagged, and when it was the last bucket missing the type index read as complete
 * in between: a query read the empty bucket index and answered short with no error. The whole frame is now under construction.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class IncompleteIndexRepairReadinessIssue14062Test extends TestHelper {
  private static final int RECORDS_PER_BUCKET = 20;
  private static final int BUCKETS            = 3;

  @Test
  void aRepairedIndexIsNotReadyWhileItsNewBucketIndexIsAttachedEmpty() {
    final DocumentType type = database.getSchema().createDocumentType("P", BUCKETS);
    type.setBucketSelectionStrategy(new RoundRobinBucketSelectionStrategy());
    type.createProperty("uid", Type.INTEGER);
    database.transaction(() -> {
      for (int i = 0; i < RECORDS_PER_BUCKET * BUCKETS; i++)
        database.newDocument("P").set("uid", i).save();
    });
    final TypeIndex index = (TypeIndex) type.createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, "uid");
    assertThat(index.isReadyForQueries()).isTrue();

    // the state a rebuild interrupted by an earlier version leaves behind: ONE bucket without its bucket index, so the one the
    // repair attaches is the last one missing
    database.getSchema().dropIndex(index.getIndexesOnBuckets()[1].getName());
    assertThat(index.isReadyForQueries()).as("an index missing a bucket index").isFalse();

    final List<Boolean> readyWhenAttached = new ArrayList<>();
    final List<Long> answeredWhenAttached = new ArrayList<>();
    IndexBuildTestHooks.onBucketIndexAttached = attached -> {
      if (attached.getTypeIndex() != index)
        return;
      readyWhenAttached.add(index.isReadyForQueries());
      // what a query reading the index then answers: refused, never the records of the other buckets only
      long answered = 0L;
      try {
        for (int i = 0; i < RECORDS_PER_BUCKET * BUCKETS; i++)
          try (final IndexCursor cursor = index.getForQuery(new Object[] { i })) {
            if (cursor.hasNext())
              ++answered;
          }
      } catch (final StaleIndexException e) {
        answered = -1L;
      }
      answeredWhenAttached.add(answered);
    };
    try {
      InPlaceIndexRebuild.repairMissingBucketIndexes((DatabaseInternal) database, index, 3);
    } finally {
      IndexBuildTestHooks.onBucketIndexAttached = null;
    }

    assertThat(readyWhenAttached).as("the hook still reaches the bucket index the repair attaches").hasSize(1);
    assertThat(readyWhenAttached.getFirst()).as("ready while its new bucket index is attached, empty and not awaiting fill").isFalse();
    assertThat(answeredWhenAttached.getFirst()).as("a lookup of every key while the new bucket index is empty: refused").isEqualTo(-1L);

    assertThat(index.isReadyForQueries()).as("the repaired index").isTrue();
    for (final IndexInternal onBucket : index.getIndexesOnBuckets())
      assertThat(onBucket.isAwaitingFill()).isFalse();
    assertThat(index.countEntries()).isEqualTo((long) RECORDS_PER_BUCKET * BUCKETS);
  }
}
