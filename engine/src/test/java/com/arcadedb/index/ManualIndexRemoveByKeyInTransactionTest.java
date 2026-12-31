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
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.RID;
import com.arcadedb.database.TransactionIndexContext;
import com.arcadedb.exception.DuplicatedKeyException;
import com.arcadedb.index.lsm.LSMTreeIndexAbstract;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;

import java.util.HashSet;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@code Index.remove(keys)} removes the key: what the transaction put under it as well as what was committed, and the key is free
 * for a put of the same transaction on a unique index. The pending changes used to be paired by RID, which a key-wide removal does
 * not have: the puts of the transaction were committed after it, and a unique key it removed was refused as a duplicate (issue
 * #14356). On a unique index the removal of the whole key stays key-wide whatever REMOVE, ADD or REPLACE of the key follows it, and
 * frees the key only in the index it ran on.
 */
class ManualIndexRemoveByKeyInTransactionTest extends TestHelper {
  private static final Object[] KEY = { 19 };

  private final RID[] rids = new RID[3];

  @Override
  protected void beginTest() {
    database.getSchema().createDocumentType("Doc");
    database.transaction(() -> {
      for (int i = 0; i < rids.length; i++)
        rids[i] = database.newDocument("Doc").set("i", i).save().getIdentity();
    });
  }

  private Index index(final Schema.INDEX_TYPE type, final boolean unique) {
    return index("ix", type, unique);
  }

  private Index index(final String name, final Schema.INDEX_TYPE type, final boolean unique) {
    return database.getSchema().buildManualIndex(name, new Type[] { Type.INTEGER }).withType(type).withUnique(unique).create();
  }

  private static Set<RID> entries(final Index index, final Object[] key) {
    final Set<RID> result = new HashSet<>();
    try (final IndexCursor cursor = index.get(key)) {
      while (cursor.hasNext())
        result.add(cursor.next().getIdentity());
    }
    return result;
  }

  private static Set<RID> entries(final Index index) {
    return entries(index, KEY);
  }

  @ParameterizedTest
  @CsvSource({ "LSM_TREE,false", "LSM_TREE,true", "HASH,false", "HASH,true" })
  void aKeyPutAndRemovedInOneTransactionIsGone(final Schema.INDEX_TYPE type, final boolean unique) {
    final Index index = index(type, unique);
    database.begin();
    index.put(KEY, new RID[] { rids[0] });
    index.remove(KEY);
    assertThat(entries(index)).as("in the transaction").isEmpty();
    database.commit();
    assertThat(entries(index)).as("committed").isEmpty();
  }

  @ParameterizedTest
  @CsvSource({ "LSM_TREE,false", "LSM_TREE,true", "HASH,false", "HASH,true" })
  void aCommittedKeyRemovedAndPutAgainHoldsTheNewEntry(final Schema.INDEX_TYPE type, final boolean unique) {
    final Index index = index(type, unique);
    database.transaction(() -> index.put(KEY, new RID[] { rids[0] }));

    database.begin();
    index.remove(KEY);
    index.put(KEY, new RID[] { rids[1] });
    assertThat(entries(index)).as("in the transaction").containsExactly(rids[1]);
    database.commit();
    assertThat(entries(index)).as("committed").containsExactly(rids[1]);
  }

  @ParameterizedTest
  @CsvSource({ "LSM_TREE,false", "LSM_TREE,true", "HASH,false", "HASH,true" })
  void aKeyPutRemovedAndPutAgainHoldsTheLastEntry(final Schema.INDEX_TYPE type, final boolean unique) {
    final Index index = index(type, unique);
    database.transaction(() -> index.put(KEY, new RID[] { rids[0] }));

    database.begin();
    index.put(KEY, new RID[] { rids[1] });
    index.remove(KEY);
    index.put(KEY, new RID[] { rids[2] });
    assertThat(entries(index)).as("in the transaction").containsExactly(rids[2]);
    database.commit();
    assertThat(entries(index)).as("committed").containsExactly(rids[2]);
  }

  @ParameterizedTest
  @EnumSource(value = Schema.INDEX_TYPE.class, names = { "LSM_TREE", "HASH" })
  void everyEntryOfANonUniqueKeyPutInTheTransactionIsTakenBack(final Schema.INDEX_TYPE type) {
    final Index index = index(type, false);
    database.transaction(() -> index.put(KEY, new RID[] { rids[0] }));

    database.begin();
    index.put(KEY, new RID[] { rids[1] });
    index.put(KEY, new RID[] { rids[2] });
    index.remove(KEY);
    assertThat(entries(index)).as("in the transaction").isEmpty();
    database.commit();
    assertThat(entries(index)).as("committed").isEmpty();
  }

  @ParameterizedTest
  @CsvSource({ "LSM_TREE,false", "LSM_TREE,true", "HASH,false", "HASH,true" })
  void aRollbackLeavesTheCommittedKeyAsItWas(final Schema.INDEX_TYPE type, final boolean unique) {
    final Index index = index(type, unique);
    database.transaction(() -> index.put(KEY, new RID[] { rids[0] }));

    database.begin();
    index.remove(KEY);
    index.put(KEY, new RID[] { rids[1] });
    assertThat(entries(index)).as("in the transaction").containsExactly(rids[1]);
    database.rollback();
    assertThat(entries(index)).as("after the rollback").containsExactly(rids[0]);
  }

  /**
   * A statement taken back takes back its removal of the whole key, and with it the cancellation of the entries the transaction put
   * under the key before the statement: they are restored, not lost (the journal of {@code cancelPendingEntriesOfKey}).
   */
  @ParameterizedTest
  @CsvSource({ "LSM_TREE,false", "LSM_TREE,true", "HASH,false", "HASH,true" })
  void aStatementTakenBackRestoresWhatTheRemovalCancelled(final Schema.INDEX_TYPE type, final boolean unique) {
    final Index index = index(type, unique);
    final Set<RID> put = unique ? Set.of(rids[1]) : Set.of(rids[1], rids[2]);

    database.begin();
    for (final RID rid : put)
      index.put(KEY, new RID[] { rid });

    final TransactionIndexContext indexChanges = ((DatabaseInternal) database).getTransaction().getIndexChanges();
    final int mark = indexChanges.beginStatementJournal(1_000);
    try {
      index.remove(KEY);
      assertThat(entries(index)).as("in the statement").isEmpty();
      indexChanges.undoStatementChanges(mark);
    } finally {
      indexChanges.endStatementJournal();
    }
    assertThat(entries(index)).as("after the statement is taken back").isEqualTo(put);
    database.commit();
    assertThat(entries(index)).as("committed").isEqualTo(put);
  }

  /** A REMOVE naming the new holder after a key-wide removal leaves the key empty: the committed holder was removed too. */
  @ParameterizedTest
  @EnumSource(value = Schema.INDEX_TYPE.class, names = { "LSM_TREE", "HASH" })
  void aUniqueKeyRemovedThenPutThenRemovedForTheNewHolderIsEmpty(final Schema.INDEX_TYPE type) {
    final Index index = index(type, true);
    database.transaction(() -> index.put(KEY, new RID[] { rids[0] }));

    database.begin();
    index.remove(KEY);
    index.put(KEY, new RID[] { rids[1] });
    index.remove(KEY, rids[1]);
    assertThat(entries(index)).as("in the transaction").isEmpty();
    database.commit();
    assertThat(entries(index)).as("committed").isEmpty();
  }

  /** A REMOVE naming a record that does not hold the key keeps the new holder, and the committed one stays removed. */
  @ParameterizedTest
  @EnumSource(value = Schema.INDEX_TYPE.class, names = { "LSM_TREE", "HASH" })
  void aUniqueKeyRemovedThenPutThenRemovedForAnotherRecordKeepsTheNewHolder(final Schema.INDEX_TYPE type) {
    final Index index = index(type, true);
    database.transaction(() -> index.put(KEY, new RID[] { rids[0] }));

    database.begin();
    index.remove(KEY);
    index.put(KEY, new RID[] { rids[1] });
    index.remove(KEY, rids[2]);
    assertThat(entries(index)).as("in the transaction").containsExactly(rids[1]);
    database.commit();
    assertThat(entries(index)).as("committed").containsExactly(rids[1]);
  }

  /** A REMOVE naming a record after a key-wide removal does not narrow it back to that record. */
  @ParameterizedTest
  @EnumSource(value = Schema.INDEX_TYPE.class, names = { "LSM_TREE", "HASH" })
  void aUniqueKeyRemovedThenRemovedForARecordStaysRemoved(final Schema.INDEX_TYPE type) {
    final Index index = index(type, true);
    database.transaction(() -> index.put(KEY, new RID[] { rids[0] }));

    database.begin();
    index.remove(KEY);
    index.remove(KEY, rids[2]);
    assertThat(entries(index)).as("in the transaction").isEmpty();
    database.commit();
    assertThat(entries(index)).as("committed").isEmpty();
  }

  /** REMOVE(whole key), ADD, ADD of the same record: the REPLACE the second ADD makes still removes the whole key. */
  @ParameterizedTest
  @EnumSource(value = Schema.INDEX_TYPE.class, names = { "LSM_TREE", "HASH" })
  void aUniqueKeyRemovedThenPutTwiceForTheSameRecordHoldsIt(final Schema.INDEX_TYPE type) {
    final Index index = index(type, true);
    database.transaction(() -> index.put(KEY, new RID[] { rids[0] }));

    database.begin();
    index.remove(KEY);
    index.put(KEY, new RID[] { rids[1] });
    index.put(KEY, new RID[] { rids[1] });
    assertThat(entries(index)).as("in the transaction").containsExactly(rids[1]);
    database.commit();
    assertThat(entries(index)).as("committed").containsExactly(rids[1]);
  }

  /** The key freed by the removal is taken by the first put: a second record claiming it in the same transaction is a duplicate. */
  @ParameterizedTest
  @EnumSource(value = Schema.INDEX_TYPE.class, names = { "LSM_TREE", "HASH" })
  void aSecondRecordClaimingAUniqueKeyAfterTheRemovalIsADuplicate(final Schema.INDEX_TYPE type) {
    final Index index = index(type, true);
    database.transaction(() -> index.put(KEY, new RID[] { rids[0] }));

    database.begin();
    try {
      index.remove(KEY);
      index.put(KEY, new RID[] { rids[1] });
      assertThatThrownBy(() -> index.put(KEY, new RID[] { rids[2] })).isInstanceOf(DuplicatedKeyException.class);
    } finally {
      database.rollback();
    }
    assertThat(entries(index)).containsExactly(rids[0]);
  }

  /** The removal of one key frees that key only. */
  @ParameterizedTest
  @EnumSource(value = Schema.INDEX_TYPE.class, names = { "LSM_TREE", "HASH" })
  void aUniqueKeyRemovalDoesNotFreeAnotherKey(final Schema.INDEX_TYPE type) {
    final Index index = index(type, true);
    database.transaction(() -> index.put(KEY, new RID[] { rids[0] }));

    database.begin();
    index.remove(new Object[] { 20 });
    index.put(KEY, new RID[] { rids[1] });
    assertThatThrownBy(() -> database.commit()).isInstanceOf(DuplicatedKeyException.class);
    assertThat(entries(index)).containsExactly(rids[0]);
  }

  /** The removal of a key from one manual index frees it there only: another unique manual index keeps its holder. */
  @ParameterizedTest
  @EnumSource(value = Schema.INDEX_TYPE.class, names = { "LSM_TREE", "HASH" })
  void aUniqueKeyRemovalOnOneManualIndexDoesNotFreeTheKeyOnAnother(final Schema.INDEX_TYPE type) {
    final Index first = index("ix1", type, true);
    final Index second = index("ix2", type, true);
    database.transaction(() -> second.put(KEY, new RID[] { rids[0] }));

    database.begin();
    first.remove(KEY);
    second.put(KEY, new RID[] { rids[1] });
    assertThatThrownBy(() -> database.commit()).isInstanceOf(DuplicatedKeyException.class);
    assertThat(entries(second)).containsExactly(rids[0]);
  }

  /** An all-null key of a unique index is exempt from uniqueness, so its entries are kept per record: the removal takes them all. */
  @ParameterizedTest
  @EnumSource(value = Schema.INDEX_TYPE.class, names = { "LSM_TREE", "HASH" })
  void anAllNullKeyOfAUniqueIndexPutAndRemovedInOneTransactionIsGone(final Schema.INDEX_TYPE type) {
    final Index index = database.getSchema().buildManualIndex("ix", new Type[] { Type.INTEGER }).withType(type).withUnique(true)
        .withNullStrategy(LSMTreeIndexAbstract.NULL_STRATEGY.INDEX).create();
    final Object[] nullKey = { null };
    database.transaction(() -> index.put(nullKey, new RID[] { rids[0] }));

    database.begin();
    index.put(nullKey, new RID[] { rids[1] });
    index.remove(nullKey);
    assertThat(entries(index, nullKey)).as("in the transaction").isEmpty();
    database.commit();
    assertThat(entries(index, nullKey)).as("committed").isEmpty();
  }

  private TypeIndex uniqueTypeIndexOverTwoBuckets(final Schema.INDEX_TYPE type) {
    final DocumentType documentType = database.getSchema().createDocumentType("T", 2);
    documentType.createProperty("n", Type.INTEGER);
    return database.getSchema().buildTypeIndex("T", new String[] { "n" }).withType(type).withUnique(true).create();
  }

  private RID committedHolderInFirstBucket() {
    final RID[] holder = new RID[1];
    database.transaction(() -> holder[0] = database.newDocument("T").set("n", 5).save("T_0").getIdentity());
    return holder[0];
  }

  private IndexInternal bucketIndexOf(final TypeIndex typeIndex, final String bucketName) {
    final int bucketId = database.getSchema().getBucketByName(bucketName).getFileId();
    for (final IndexInternal bucketIndex : typeIndex.getIndexesOnBuckets())
      if (bucketIndex.getAssociatedBucketId() == bucketId)
        return bucketIndex;
    throw new IllegalStateException("No index on bucket " + bucketName);
  }

  /** Through a type index: the removal runs on every bucket index, so a record of another bucket can take the key. */
  @ParameterizedTest
  @CsvSource({ "LSM_TREE,false", "LSM_TREE,true", "HASH,false", "HASH,true" })
  void aUniqueTypeIndexKeyRemovedCanBeTakenByARecordOfAnotherBucket(final Schema.INDEX_TYPE type, final boolean earlyCheck) {
    final TypeIndex typeIndex = uniqueTypeIndexOverTwoBuckets(type);
    final RID holder = committedHolderInFirstBucket();

    database.begin();
    if (earlyCheck)
      ((DatabaseInternal) database).getTransaction().getIndexChanges().armEarlyUniqueCheck();
    typeIndex.remove(new Object[] { 5 });
    final RID taker = database.newDocument("T").set("n", 5).save("T_1").getIdentity();
    assertThat(entries(typeIndex, new Object[] { 5 })).as("in the transaction").containsExactly(taker);
    database.commit();
    assertThat(entries(typeIndex, new Object[] { 5 })).as("committed").containsExactly(taker);
    dropHolderTheIndexNoLongerHas(holder);
  }

  /** The holder still holds the key the transaction took off it by hand: deleted, the index and the records agree again. */
  private void dropHolderTheIndexNoLongerHas(final RID holder) {
    database.transaction(() -> holder.asDocument().delete());
  }

  /** The removal of a key from one bucket index of a type frees it there only: the holder in another bucket keeps it. */
  @ParameterizedTest
  @CsvSource({ "LSM_TREE,false", "LSM_TREE,true", "HASH,false", "HASH,true" })
  void aKeyRemovedFromOneBucketIndexIsStillHeldInAnother(final Schema.INDEX_TYPE type, final boolean earlyCheck) {
    final TypeIndex typeIndex = uniqueTypeIndexOverTwoBuckets(type);
    final RID holder = committedHolderInFirstBucket();

    database.begin();
    try {
      if (earlyCheck)
        ((DatabaseInternal) database).getTransaction().getIndexChanges().armEarlyUniqueCheck();
      bucketIndexOf(typeIndex, "T_1").remove(new Object[] { 5 });
      assertThatThrownBy(() -> {
        database.newDocument("T").set("n", 5).save("T_1");
        database.commit();
      }).isInstanceOf(DuplicatedKeyException.class);
    } finally {
      if (database.isTransactionActive())
        database.rollback();
    }
    assertThat(entries(typeIndex, new Object[] { 5 })).containsExactly(holder);
  }

  /** The removal of the key from the bucket index of its holder frees it for a record of another bucket. */
  @Test
  void aKeyRemovedFromTheBucketIndexOfItsHolderIsFree() {
    final TypeIndex typeIndex = uniqueTypeIndexOverTwoBuckets(Schema.INDEX_TYPE.LSM_TREE);
    final RID holder = committedHolderInFirstBucket();

    database.begin();
    bucketIndexOf(typeIndex, "T_0").remove(new Object[] { 5 });
    final RID taker = database.newDocument("T").set("n", 5).save("T_1").getIdentity();
    database.commit();
    assertThat(entries(typeIndex, new Object[] { 5 })).containsExactly(taker);
    dropHolderTheIndexNoLongerHas(holder);
  }
}
