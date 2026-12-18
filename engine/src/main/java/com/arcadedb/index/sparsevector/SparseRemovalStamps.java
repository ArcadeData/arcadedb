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
package com.arcadedb.index.sparsevector;

import com.arcadedb.database.RID;

import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicLongArray;

/**
 * When the postings of a RID were last taken out of a sparse vector engine (issue #15430): a delete, or an update that gave the record
 * another vector. A search scores the postings of a RID and reads its record afterwards, and a commit in between can delete the
 * record and give its RID to an inserted one. The search takes a {@link #mark()} before it scores, and a RID
 * {@link #removedSince(RID, long) removed since} is a record that may not be the one it scored.
 * <p>
 * <b>Hashed, so conservative.</b> A RID is stamped in one of {@link #SLOTS} slots, which several RIDs share: "not removed since" is
 * exact, "removed since" can be a removal of another RID of the slot. The search answers it by searching again, which costs a pass,
 * never a row. A fixed table, so nothing grows with the removals, and none is allocated before the first one.
 * <p>
 * <b>Why a stamp is taken AFTER the tombstones are visible.</b> A search that scored the postings of a RID read them before its
 * tombstone was applied, so it took its mark before the stamp, which the clock then numbers past it. And the stamp is visible to the
 * read of the record that took the RID: the commit that deleted the record publishes its tombstones before it releases the lock of the
 * bucket file, and the insert that takes the freed slot cannot commit before it holds that lock.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
final class SparseRemovalStamps {
  static final         int SLOTS      = 512;
  private static final int SLOT_SHIFT = Long.SIZE - Integer.numberOfTrailingZeros(SLOTS);

  private final    AtomicLong      clock = new AtomicLong();
  // null until the first removal: most indexes never see one
  private volatile AtomicLongArray removedAt;

  /** What a search compares the stamps of the RIDs it scored with, taken before it scores. */
  long mark() {
    return clock.get();
  }

  /** Whether the postings of {@code rid} may have been taken out after {@code mark} was taken. */
  boolean removedSince(final RID rid, final long mark) {
    final AtomicLongArray stamps = removedAt;
    return stamps != null && stamps.get(slotOf(rid)) > mark;
  }

  /** A set of slots for {@link #add} and {@link #stamp(long[])}, which removals applied together collect. */
  static long[] newSlotSet() {
    return new long[SLOTS / Long.SIZE];
  }

  static void add(final long[] slotSet, final RID rid) {
    final int slot = slotOf(rid);
    slotSet[slot >>> 6] |= 1L << slot;
  }

  /** Stamps every slot of {@code slotSet}, once the tombstones of its RIDs are visible to a search. */
  void stamp(final long[] slotSet) {
    AtomicLongArray stamps = null;
    long stamp = 0L;
    for (int word = 0; word < slotSet.length; word++) {
      long bits = slotSet[word];
      while (bits != 0L) {
        if (stamps == null) {
          stamps = stamps();
          stamp = clock.incrementAndGet();
        }
        final int slot = (word << 6) + Long.numberOfTrailingZeros(bits);
        bits &= bits - 1L;
        stamps.accumulateAndGet(slot, stamp, Math::max);
      }
    }
  }

  /** Stamps the slot of {@code rid}, once its tombstones are visible to a search. */
  void stamp(final RID rid) {
    final AtomicLongArray stamps = stamps();
    stamps.accumulateAndGet(slotOf(rid), clock.incrementAndGet(), Math::max);
  }

  private AtomicLongArray stamps() {
    AtomicLongArray stamps = removedAt;
    if (stamps == null)
      synchronized (this) {
        stamps = removedAt;
        if (stamps == null)
          removedAt = stamps = new AtomicLongArray(SLOTS);
      }
    return stamps;
  }

  private static int slotOf(final RID rid) {
    final long h = (rid.getPosition() * 31L + rid.getBucketId()) * 0x9E3779B97F4A7C15L;
    return (int) (h >>> SLOT_SHIFT);
  }
}
