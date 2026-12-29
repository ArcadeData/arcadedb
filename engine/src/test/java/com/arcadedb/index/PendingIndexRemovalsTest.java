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
import com.arcadedb.database.RID;
import com.arcadedb.database.TransactionIndexContext.IndexKey.IndexKeyOperation;
import com.arcadedb.database.TransactionIndexContext.IndexKey;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * #6970: the three rules deciding which disk RIDs a pending transaction removal hides from an index read, pinned on
 * {@link PendingIndexRemovals} itself. No database needed. The callers are driven by
 * {@code PendingIndexRemovalsTest.PendingIndexRemovalsCallers} and {@code Issue6927RangeScanTxRemovesTest}.
 */
class PendingIndexRemovalsTest {

  private static final Object[] KEY = new Object[] { 1 };
  private static final RID      A   = new RID(3, 10);
  private static final RID      B   = new RID(3, 11);
  private static final RID      C   = new RID(3, 12);

  @Test
  void addOnlyKeyHasNoRemovalsAndAllocatesNothing() {
    final PendingIndexRemovals removals = PendingIndexRemovals.accumulate(null, new IndexKey(false, IndexKeyOperation.ADD, KEY, A));
    assertThat(removals).isNull();
  }

  @Test
  void replaceWithoutOldRidHasNoRemovals() {
    // the cross-bucket duplicate check produces a REPLACE whose oldRid is null: commit replays no removal for it
    final PendingIndexRemovals removals = PendingIndexRemovals.accumulate(null,
        new IndexKey(true, IndexKeyOperation.REPLACE, KEY, A));
    assertThat(removals).isNull();
  }

  @Test
  void rule1RemoveWithRidHidesOnlyThatRid() {
    final PendingIndexRemovals removals = PendingIndexRemovals.accumulate(null,
        new IndexKey(false, IndexKeyOperation.REMOVE, KEY, A));
    assertThat(removals).isNotNull();
    assertThat(removals.isKeyWide()).isFalse();
    assertThat(removals.hides(A)).isTrue();
    assertThat(removals.hides(B)).isFalse();

    final List<RID> rids = new ArrayList<>(List.of(A, B));
    removals.removeFrom(rids);
    assertThat(rids).containsExactly(B);
  }

  @Test
  void rule2RemoveWithoutRidHidesTheWholeKey() {
    final PendingIndexRemovals removals = PendingIndexRemovals.accumulate(null,
        new IndexKey(false, IndexKeyOperation.REMOVE, KEY, null));
    assertThat(removals.isKeyWide()).isTrue();
    assertThat(removals.hides(A)).isTrue();
    assertThat(removals.hides(B)).isTrue();

    final List<RID> rids = new ArrayList<>(List.of(A, B));
    removals.removeFrom(rids);
    assertThat(rids).isEmpty();
  }

  /**
   * #10265: a REMOVE with a RID on a UNIQUE index hides that RID only. B claimed the key inside the transaction and gave it
   * back, so its REMOVE must not hide A, the committed holder the commit keeps.
   */
  @Test
  void rule1RemoveWithRidOnAUniqueIndexHidesOnlyThatRid() {
    final PendingIndexRemovals removals = PendingIndexRemovals.accumulate(null,
        new IndexKey(true, IndexKeyOperation.REMOVE, KEY, B));
    assertThat(removals.isKeyWide()).isFalse();
    assertThat(removals.hides(B)).isTrue();
    assertThat(removals.hides(A)).isFalse();
  }

  /** A REMOVE that displaced a REPLACE carries the committed RID the REPLACE retired (#8961): both are hidden. */
  @Test
  void rule1RemoveCarryingAnOldRidHidesBoth() {
    final IndexKey remove = new IndexKey(true, IndexKeyOperation.REMOVE, KEY, B);
    remove.oldRid = A;
    final PendingIndexRemovals removals = PendingIndexRemovals.accumulate(null, remove);
    assertThat(removals.isKeyWide()).isFalse();
    assertThat(removals.hides(A)).isTrue();
    assertThat(removals.hides(B)).isTrue();
    assertThat(removals.hides(C)).isFalse();
  }

  @Test
  void removesWholeKeyMatchesRule2() {
    assertThat(PendingIndexRemovals.removesWholeKey(new IndexKey(false, IndexKeyOperation.REMOVE, KEY, null))).isTrue();
    assertThat(PendingIndexRemovals.removesWholeKey(new IndexKey(true, IndexKeyOperation.REMOVE, KEY, A))).isFalse();
    assertThat(PendingIndexRemovals.removesWholeKey(new IndexKey(false, IndexKeyOperation.REMOVE, KEY, A))).isFalse();
    final IndexKey replace = new IndexKey(true, IndexKeyOperation.REPLACE, KEY, B);
    replace.oldRid = A;
    assertThat(PendingIndexRemovals.removesWholeKey(replace)).isFalse();
    assertThat(PendingIndexRemovals.removesWholeKey(new IndexKey(true, IndexKeyOperation.ADD, KEY, A))).isFalse();
  }

  /**
   * #14356: the REMOVE or REPLACE of a unique key that took the key over from a removal of the whole key removes the whole key too.
   * Only the REMOVE leaves it empty: the REPLACE adds its own holder, which the caller answers from the overlay.
   */
  @Test
  void anEntryThatTookOverARemovalOfTheWholeKeyHidesTheWholeKey() {
    final IndexKey replace = new IndexKey(true, IndexKeyOperation.REPLACE, KEY, B);
    replace.wholeKeyRemoved = true;
    assertThat(PendingIndexRemovals.removesWholeKey(replace)).isTrue();
    assertThat(PendingIndexRemovals.emptiesUniqueKey(replace)).isFalse();
    final PendingIndexRemovals replaced = PendingIndexRemovals.accumulate(null, replace);
    assertThat(replaced.isKeyWide()).isTrue();
    assertThat(replaced.hides(A)).isTrue();

    final IndexKey remove = new IndexKey(true, IndexKeyOperation.REMOVE, KEY, B);
    remove.wholeKeyRemoved = true;
    assertThat(PendingIndexRemovals.removesWholeKey(remove)).isTrue();
    assertThat(PendingIndexRemovals.emptiesUniqueKey(remove)).isTrue();
    assertThat(PendingIndexRemovals.accumulate(null, remove).hides(C)).isTrue();

    assertThat(PendingIndexRemovals.emptiesUniqueKey(new IndexKey(true, IndexKeyOperation.REMOVE, KEY, null))).isTrue();
    assertThat(PendingIndexRemovals.emptiesUniqueKey(new IndexKey(true, IndexKeyOperation.REMOVE, KEY, A))).isFalse();
  }

  @Test
  void rule3ReplaceHidesItsOldRid() {
    final IndexKey replace = new IndexKey(true, IndexKeyOperation.REPLACE, KEY, B);
    replace.oldRid = A;
    final PendingIndexRemovals removals = PendingIndexRemovals.accumulate(null, replace);
    assertThat(removals.isKeyWide()).isFalse();
    assertThat(removals.hides(A)).isTrue();
    assertThat(removals.hides(B)).isFalse();
  }

  @Test
  void removalsAccumulateAcrossEntriesAndKeyWideWinsInEitherOrder() {
    PendingIndexRemovals removals = PendingIndexRemovals.accumulate(null, new IndexKey(false, IndexKeyOperation.REMOVE, KEY, A));
    removals = PendingIndexRemovals.accumulate(removals, new IndexKey(false, IndexKeyOperation.ADD, KEY, C));
    removals = PendingIndexRemovals.accumulate(removals, new IndexKey(false, IndexKeyOperation.REMOVE, KEY, B));
    assertThat(removals.hides(A)).isTrue();
    assertThat(removals.hides(B)).isTrue();
    assertThat(removals.hides(C)).isFalse();

    // a key-wide removal after per-RID ones hides everything
    final PendingIndexRemovals widened = PendingIndexRemovals.accumulate(removals,
        new IndexKey(false, IndexKeyOperation.REMOVE, KEY, null));
    assertThat(widened.isKeyWide()).isTrue();
    assertThat(widened.hides(C)).isTrue();
    final List<RID> rids = new ArrayList<>(List.of(A, B, C));
    widened.removeFrom(rids);
    assertThat(rids).isEmpty();

    // a REPLACE carrying an oldRid after a key-wide removal does not narrow it back either
    final IndexKey replace = new IndexKey(false, IndexKeyOperation.REPLACE, KEY, C);
    replace.oldRid = A;
    assertThat(PendingIndexRemovals.accumulate(widened, replace).isKeyWide()).isTrue();

    // and a per-RID removal after a key-wide one does not narrow it back
    final PendingIndexRemovals stillWide = PendingIndexRemovals.accumulate(widened,
        new IndexKey(false, IndexKeyOperation.REMOVE, KEY, A));
    assertThat(stillWide.isKeyWide()).isTrue();
    assertThat(stillWide.hides(C)).isTrue();
  }

  /**
   * #6970: the rules that decide which RIDs a pending transaction removal hides from a read used to be written out
   * three times ({@code LSMTreeIndex.get()}, {@code HashIndex.get()}, {@code LSMTreeIndexCursor.getClosestEntryInTx()})
   * and now live in {@link PendingIndexRemovals} (whose rules {@code PendingIndexRemovalsTest} pins on their own). This
   * class drives the point-lookup shapes that {@code Issue6927RangeScanTxRemovesTest} does not reach on the HASH and
   * LSM {@code get()} paths, so every caller of the helper is exercised by at least one test. Rule 3 ({@code REPLACE}
   * with an {@code oldRid}) through a point lookup is covered there, on LSM by
   * {@code rangeScanAndLookupAgreeOnAUniqueKeyReplacedInTheSameTransaction} and on HASH by
   * {@code hashIndexLookupHonoursAUniqueKeyReplacedInTheSameTransaction}. The third caller, the range cursor
   * ({@code LSMTreeIndexCursor}), is driven there too on unique and non-unique indexes, both scan directions.
   */
  @Nested
  @DisplayName("#6970 callers of the pending index removals rules")
  class PendingIndexRemovalsCallers extends TestHelper {

    // ─── CALLERS: POINT LOOKUPS NOT COVERED BY Issue6927RangeScanTxRemovesTest ─────────────

    @Test
    void hashIndexLookupHonoursAPerRidRemoveOnANonUniqueKey() {
      final List<RID> rids = createTwoRowsSharingAKey(Schema.INDEX_TYPE.HASH);

      database.begin();
      try {
        final Index index = typeIndex();
        ((IndexInternal) index).remove(new Object[] { 5 }, rids.getFirst());
        assertThat(drain(index.get(new Object[] { 5 }))).containsExactly(rids.get(1));
      } finally {
        database.rollback();
      }
    }

    @Test
    void hashIndexLookupHonoursAKeyWideRemoveOnANonUniqueKey() {
      createTwoRowsSharingAKey(Schema.INDEX_TYPE.HASH);

      database.begin();
      try {
        final Index index = typeIndex();
        assertThat(drain(index.get(new Object[] { 5 }))).hasSize(2);
        ((IndexInternal) index).remove(new Object[] { 5 });
        assertThat(index.get(new Object[] { 5 }).hasNext()).isFalse();
      } finally {
        database.rollback();
      }
    }

    @Test
    void lsmIndexLookupHonoursAPerRidRemoveOnANonUniqueKey() {
      final List<RID> rids = createTwoRowsSharingAKey(Schema.INDEX_TYPE.LSM_TREE);

      database.begin();
      try {
        final Index index = typeIndex();
        ((IndexInternal) index).remove(new Object[] { 5 }, rids.getFirst());
        assertThat(drain(index.get(new Object[] { 5 }))).containsExactly(rids.get(1));
      } finally {
        database.rollback();
      }
    }

    @Test
    void hashIndexLookupIsEmptyAfterARemoveOnAUniqueKey() {
      assertLookupIsEmptyAfterDeletingAUniqueKey(Schema.INDEX_TYPE.HASH);
    }

    @Test
    void lsmIndexLookupIsEmptyAfterARemoveOnAUniqueKey() {
      assertLookupIsEmptyAfterDeletingAUniqueKey(Schema.INDEX_TYPE.LSM_TREE);
    }

    private void assertLookupIsEmptyAfterDeletingAUniqueKey(final Schema.INDEX_TYPE indexType) {
      database.transaction(() -> {
        final var type = database.getSchema().createDocumentType("Tag", 1);
        type.createProperty("n", Type.INTEGER);
        database.getSchema().buildTypeIndex("Tag", new String[] { "n" }).withType(indexType).withUnique(true).create();
      });
      database.transaction(() -> database.newDocument("Tag").set("n", 5).save());

      database.begin();
      try {
        final RID rid = database.lookupByKey("Tag", "n", 5).next().getIdentity();
        database.lookupByRID(rid, true).asDocument().delete();
        assertThat(database.lookupByKey("Tag", "n", 5).hasNext()).isFalse();
      } finally {
        database.rollback();
      }
    }

    private List<RID> createTwoRowsSharingAKey(final Schema.INDEX_TYPE indexType) {
      database.transaction(() -> {
        final var type = database.getSchema().createDocumentType("Tag", 1);
        type.createProperty("n", Type.INTEGER);
        database.getSchema().buildTypeIndex("Tag", new String[] { "n" }).withType(indexType).withUnique(false).create();
      });
      final List<RID> rids = new ArrayList<>();
      database.transaction(() -> {
        rids.add(database.newDocument("Tag").set("n", 5).save().getIdentity());
        rids.add(database.newDocument("Tag").set("n", 5).save().getIdentity());
      });
      return rids;
    }

    private Index typeIndex() {
      return database.getSchema().getType("Tag").getPolymorphicIndexByProperties("n");
    }

    private List<RID> drain(final IndexCursor cursor) {
      final List<RID> result = new ArrayList<>();
      while (cursor.hasNext())
        result.add(cursor.next().getIdentity());
      return result;
    }
  }
}
