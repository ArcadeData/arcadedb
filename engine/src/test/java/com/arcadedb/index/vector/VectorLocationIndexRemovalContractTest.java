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
package com.arcadedb.index.vector;

import com.arcadedb.database.RID;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The removal side of {@link VectorLocationIndex} as its Javadoc states it: {@code forget} releases a location without a
 * tombstone and reports whether one was resident, the removal generation moves forward on every removal (a tombstone, a
 * forgotten allocation, a lifted tombstone, a clear) and on nothing else, {@code isLocationOf} answers only for the RID an id
 * holds, and {@code clear} hands back the id sequence and the reverse table.
 */
class VectorLocationIndexRemovalContractTest {

  @Test
  void forgetReleasesALiveIdWithoutTombstoningIt() {
    final VectorLocationIndex index = new VectorLocationIndex();
    final RID rid = new RID(3, 7);
    final int id = index.addVector(false, 100, rid);
    final long before = index.getRemovalGeneration();

    assertThat(index.forget(id)).as("a resident location was released").isTrue();
    assertThat(index.isLive(id)).isFalse();
    assertThat(index.isDeleted(id)).as("forget records no tombstone").isFalse();
    assertThat(index.getDeletedCount()).isZero();
    assertThat(index.size()).isZero();
    assertThat(index.getVectorIdsForRid(rid)).isEmpty();
    assertThat(index.getRemovalGeneration()).as("the id left the live set").isEqualTo(before + 1);

    assertThat(index.forget(id)).as("nothing resident the second time").isFalse();
    assertThat(index.getRemovalGeneration()).as("a forget that found nothing moves nothing").isEqualTo(before + 1);

    assertThat(index.addVector(false, 200, rid)).as("the forgotten id is burnt, never handed out again").isEqualTo(id + 1);
  }

  @Test
  void theRemovalGenerationMovesForwardOnEveryRemovalAndOnNothingElse() {
    final VectorLocationIndex index = new VectorLocationIndex();
    long generation = index.getRemovalGeneration();

    final int first = index.addVector(false, 100, new RID(1, 1));
    final int second = index.addVector(false, 200, new RID(1, 2));
    assertThat(index.getRemovalGeneration()).as("an add is not a removal").isEqualTo(generation);

    index.markDeleted(first);
    assertThat(index.getRemovalGeneration()).as("a tombstone").isEqualTo(++generation);

    index.markDeleted(first);
    assertThat(index.getRemovalGeneration()).as("a tombstone of an id that is not live changes nothing").isEqualTo(generation);

    index.addOrUpdate(first, false, 300, new RID(1, 1), false);
    assertThat(index.isLive(first)).isTrue();
    assertThat(index.isDeleted(first)).isFalse();
    assertThat(index.getRemovalGeneration()).as("a lifted tombstone brings an id back into the live set").isEqualTo(++generation);

    index.addOrUpdate(second, false, 400, new RID(1, 2), true);
    assertThat(index.isLive(second)).isFalse();
    assertThat(index.isDeleted(second)).isTrue();
    assertThat(index.getRemovalGeneration()).as("a tombstone read from the pages").isEqualTo(++generation);

    index.addOrUpdate(10, false, 500, new RID(1, 10), false);
    assertThat(index.getRemovalGeneration()).as("a live entry read from the pages lifts nothing").isEqualTo(generation);

    index.clear();
    assertThat(index.getRemovalGeneration()).as("a clear removes everything, and the counter never moves back").isEqualTo(++generation);
  }

  @Test
  void isLocationOfAnswersOnlyForTheRidTheIdHolds() {
    final VectorLocationIndex index = new VectorLocationIndex();
    final RID rid = new RID(3, 7);
    final int id = index.addVector(false, 100, rid);
    final int deleted = index.addVector(false, 200, new RID(3, 8));
    index.markDeleted(deleted);

    assertThat(index.isLocationOf(id, rid)).isTrue();
    assertThat(index.isLocationOf(id, new RID(3, 8))).as("another position").isFalse();
    assertThat(index.isLocationOf(id, new RID(4, 7))).as("another bucket").isFalse();
    assertThat(index.isLocationOf(id, null)).isFalse();
    assertThat(index.isLocationOf(deleted, new RID(3, 8))).as("a tombstoned id holds no location").isFalse();
    assertThat(index.isLocationOf(100_000, rid)).as("an id beyond every allocated chunk").isFalse();

    assertThat(index.getBucketId(id)).isEqualTo(3);
    assertThat(index.getPosition(id)).isEqualTo(7L);
    assertThat(index.getBucketId(deleted)).as("a free slot of an allocated chunk").isEqualTo(-1);
    assertThat(index.getPosition(deleted)).isEqualTo(-1L);
    assertThat(index.getBucketId(100_000)).as("an id beyond every allocated chunk").isEqualTo(-1);
    assertThat(index.getPosition(100_000)).isEqualTo(-1L);

    assertThat(index.getVectorIdsForRid(null)).isEmpty();
  }

  @Test
  void clearHandsBackTheIdSequenceAndTheReverseTable() {
    final VectorLocationIndex index = new VectorLocationIndex();
    final int initialCapacity = index.reverseTableCapacity();
    for (int i = 0; i < 1_000; i++) {
      final int id = index.addVector(false, 100L + i, new RID(1, i));
      if (i % 3 == 0)
        index.markDeleted(id);
    }
    assertThat(index.reverseTableCapacity()).as("precondition: the reverse table grew").isGreaterThan(initialCapacity);

    index.clear();

    assertThat(index.size()).isZero();
    assertThat(index.getActiveCount()).isZero();
    assertThat(index.getDeletedCount()).isZero();
    assertThat(index.getNextId()).isZero();
    assertThat(index.chunkCount()).isZero();
    assertThat(index.getAllVectorIds().count()).isZero();
    assertThat(index.reverseTableCapacity()).as("the reverse table is handed back, not kept at its grown size")
        .isLessThanOrEqualTo(initialCapacity);

    // id 0 again, now for another record: the old record of id 0 resolves to nothing
    final int reused = index.addVector(false, 50, new RID(2, 99));
    assertThat(reused).isZero();
    assertThat(index.getRid(reused)).isEqualTo(new RID(2, 99));
    assertThat(index.getVectorIdsForRid(new RID(1, 0))).isEmpty();
    assertThat(index.getVectorIdsForRid(new RID(2, 99))).containsExactly(0);
  }

  @Test
  void aVectorWithNoPageEntryIsLiveAndDecodesToNoFileOffset() {
    final VectorLocationIndex index = new VectorLocationIndex();
    final int fromDocument = index.addVector(false, VectorLocationIndex.NO_FILE_OFFSET, new RID(1, 1));
    final int compacted = index.addVector(true, 4096, new RID(1, 2));

    assertThat(index.isLive(fromDocument)).as("NO_FILE_OFFSET is the smallest offset accepted").isTrue();
    final long packed = index.getOffsetAndFlag(fromDocument);
    assertThat(packed).isNotEqualTo(VectorLocationIndex.ABSENT);
    assertThat(VectorLocationIndex.offsetOf(packed)).isEqualTo(VectorLocationIndex.NO_FILE_OFFSET);
    assertThat(VectorLocationIndex.isCompactedOf(packed)).isFalse();

    final long packedCompacted = index.getOffsetAndFlag(compacted);
    assertThat(VectorLocationIndex.offsetOf(packedCompacted)).isEqualTo(4096L);
    assertThat(VectorLocationIndex.isCompactedOf(packedCompacted)).isTrue();

    assertThatThrownBy(() -> index.addVector(false, VectorLocationIndex.NO_FILE_OFFSET - 1, new RID(1, 3)))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void aNegativeIdIsRefusedAndNeverLive() {
    final VectorLocationIndex index = new VectorLocationIndex();
    index.addVector(false, 100, new RID(1, 1));

    assertThatThrownBy(() -> index.addOrUpdate(-1, false, 100, new RID(1, 2), false)).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> index.addOrUpdate(-1, false, 100, new RID(1, 2), true)).isInstanceOf(IllegalArgumentException.class);
    assertThat(index.isDeleted(-1)).as("the refused tombstone recorded nothing").isFalse();
    assertThat(index.getNextId()).isEqualTo(1);
    // the id of a transaction's pending overlay row
    assertThat(index.isLive(TransactionVectorOverlay.PENDING_VECTOR_ID)).isFalse();
    assertThat(index.getOffsetAndFlag(TransactionVectorOverlay.PENDING_VECTOR_ID)).isEqualTo(VectorLocationIndex.ABSENT);
    assertThat(index.getRid(TransactionVectorOverlay.PENDING_VECTOR_ID)).isNull();
  }
}
