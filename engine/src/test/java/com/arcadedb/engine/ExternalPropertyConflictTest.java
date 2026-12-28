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
package com.arcadedb.engine;

import com.arcadedb.database.BaseRecord;
import com.arcadedb.database.Binary;
import com.arcadedb.database.BucketPageLayoutTestSupport;
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.DefaultDataEncryption;
import com.arcadedb.database.Document;
import com.arcadedb.database.ImmutableDocument;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.database.RID;
import com.arcadedb.database.StatementSavepoint;
import com.arcadedb.database.TransactionContext;
import com.arcadedb.event.BeforeRecordReadListener;
import com.arcadedb.exception.ConcurrentModificationException;
import com.arcadedb.exception.SerializationException;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.graph.Vertex;
import com.arcadedb.index.hash.HashIndexBucket;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import com.arcadedb.serializer.BinaryTypes;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.lang.reflect.Field;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #15897: the main record carries a fingerprint of each EXTERNAL value next to its pointer, so a concurrent change of the
 * value alone is a change of the record, whatever the shape of the record and whoever wrote it.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
@Timeout(60)
class ExternalPropertyConflictTest extends BucketPageLayoutTestSupport {
  private static final int FINGERPRINT_SIZE = Byte.BYTES + Long.BYTES;

  /** Set by a test that leaves a damaged record behind: the integrity check at its end would report it. */
  private boolean damagedOnPurpose;

  @Override
  protected boolean isCheckingDatabaseIntegrity() {
    return !damagedOnPurpose;
  }

  @Override
  protected void endTest() {
    PageManager.publishPagesHookForTesting = null;
  }

  /** The main record in its slot, and one that outgrew its page and is a chain of chunks. */
  @ParameterizedTest
  @ValueSource(ints = { 1, 200 * 1024 })
  void aStaleWriteOfAnyPropertyIsRefusedAndTheRetryKeepsBothChanges(final int inlineSize) throws Exception {
    createType("none");
    final RID rid = insert("old", "i".repeat(inlineSize));

    database.begin();
    final MutableDocument doc = read(rid).modify();
    inOtherThread(() -> update(rid, "v", "new"));
    // the EXTERNAL value is not assigned here, but it is written back with the rest of the record
    assertThatThrownBy(() -> {
      doc.set("n", 2).save();
      database.commit();
    }).isInstanceOf(ConcurrentModificationException.class);
    rollbackIfActive();

    update(rid, "n", 2);
    assertThat(read(rid).getString("v")).isEqualTo("new");
    assertThat(read(rid).getInteger("n")).isEqualTo(2);
  }

  @ParameterizedTest
  @ValueSource(strings = { "none", "fast", "max", "auto" })
  void everyCompressionPolicyDetectsTheChange(final String compression) throws Exception {
    createType(compression);
    final RID rid = insert("a".repeat(4096), "i");

    database.begin();
    final Document doc = read(rid);
    // same length, so nothing but the content of the value differs
    inOtherThread(() -> update(rid, "v", "b".repeat(4096)));
    assertRefused(doc);
    assertThat(read(rid).getString("v")).isEqualTo("b".repeat(4096));
  }

  /** Removing the value frees its slot, and the value set again can take the same one: the pointer alone is what it was. */
  @Test
  void aValueRemovedAndSetAgainIsAChange() throws Exception {
    createType("none");
    final RID rid = insert("old", "i");

    database.begin();
    final Document doc = read(rid);
    inOtherThread(() -> {
      update(rid, "v", null);
      update(rid, "v", "new");
    });
    assertRefused(doc);
    assertThat(read(rid).getString("v")).isEqualTo("new");
  }

  /** A record written before the fingerprint existed reads as it did, conflicts, and takes the fingerprint when it is written. */
  @Test
  void aRecordWithoutFingerprintIsReadAndProtectedToo() throws Exception {
    createType("none");
    final RID rid = insertOnlyExternal("old");
    dropFingerprint(rid);
    assertThat(read(rid).getString("v")).isEqualTo("old");

    database.begin();
    final Document doc = read(rid);
    inOtherThread(() -> update(rid, "v", "new"));
    assertRefused(doc);

    // what an older node leaves behind when it writes the record: no fingerprint again, and nothing is lost
    dropFingerprint(rid);
    assertThat(read(rid).getString("v")).isEqualTo("new");
    update(rid, "v", "newer");
    assertThat(read(rid).getString("v")).isEqualTo("newer");
    checkDatabase();
  }

  /** An encrypted value is stored with a random IV: the same value saved twice is stored, and so fingerprinted, differently. */
  @Test
  void anEncryptedValueIsProtectedToo() throws Exception {
    database.setDataEncryption(DefaultDataEncryption.useDefaults(DefaultDataEncryption.generateRandomSecretKeyUsingDefaults()));
    createType("none");
    final RID rid = insert("old", "i");

    database.begin();
    final Document doc = read(rid);
    inOtherThread(() -> update(rid, "v", "new"));
    assertRefused(doc);
    assertThat(read(rid).getString("v")).isEqualTo("new");
  }

  @Test
  void theSameInstanceIsSavedInOneTransactionAfterTheOther() {
    createType("none");
    final RID rid = insert("0", "i");
    final MutableDocument doc = read(rid).modify();
    for (int i = 1; i < 5; i++) {
      final String value = "value" + i;
      database.transaction(() -> doc.set("v", value).save());
      assertThat(read(rid).getString("v")).isEqualTo(value);
    }
  }

  /**
   * The fingerprint is of the bytes a read gets back, padding included, or every read during a publication would wait for its end.
   * Values below the minimum size of a record, plain, and stored as a chain of chunks; created, then updated in their slot.
   */
  @ParameterizedTest
  @ValueSource(ints = { 1, 100, 200 * 1024 })
  void theFingerprintIsTheOneOfTheStoredBytes(final int size) {
    createType("none");
    final RID rid = insertOnlyExternal("a".repeat(size));
    assertFingerprintMatches(rid);
    for (final int updatedSize : new int[] { 2, 300, 150 * 1024, 1 }) {
      update(rid, "v", "b".repeat(updatedSize));
      assertFingerprintMatches(rid);
    }
  }

  /** Creating an edge writes the vertex without assigning its properties: it is merged, and the concurrent value is kept. */
  @Test
  void anEdgeCreatedMeanwhileKeepsTheConcurrentValue() throws Exception {
    database.getSchema().createVertexType("V", 1).createProperty("v", Type.STRING).setExternal(true);
    database.getSchema().createEdgeType("E", 1);
    final RID[] rid = new RID[2];
    database.transaction(() -> {
      rid[0] = database.newVertex("V").set("v", "old").save().getIdentity();
      rid[1] = database.newVertex("V").set("v", "other").save().getIdentity();
    });

    database.transaction(() -> {
      final Vertex from = rid[0].asVertex(true);
      assertThat(from.getString("v")).isNotNull();
      if (!"new".equals(from.getString("v")))
        inOtherThread(() -> update(rid[0], "v", "new"));
      from.modify().newEdge("E", rid[1].asVertex(true));
    });

    assertThat(read(rid[0]).getString("v")).isEqualTo("new");
    assertThat(rid[0].asVertex(true).countEdges(Vertex.DIRECTION.OUT, "E")).isEqualTo(1);
    checkDatabase();
  }

  /**
   * The pages of a commit become visible one by one. A read that lands in between waits for the rest instead of pairing the new main
   * record with the value it replaced: an update computed from that pair would find the main record unchanged at commit. With no
   * value before, the commit creates the external record, and the main record names a slot that is not there yet.
   */
  @ParameterizedTest
  @CsvSource({ "true,READ_COMMITTED", "false,READ_COMMITTED", "true,REPEATABLE_READ", "false,REPEATABLE_READ" })
  void aReadDuringAPublicationNeverPairsTheNewRecordWithTheOldValue(final boolean hasValueBefore,
      final Database.TRANSACTION_ISOLATION_LEVEL isolation) throws Exception {
    assertThat(readWhileHalfPublished(hasValueBefore, isolation, false)).isEqualTo("7:new");
  }

  /**
   * A REPEATABLE_READ transaction holds the page of the values since it read another one, and reads the main record after a commit
   * changed it: the value is the one of the main record, it repeats, and an update computed from it is refused.
   */
  @ParameterizedTest
  @ValueSource(ints = { 10, 200 * 1024 })
  void aValueOnAPagePinnedEarlierIsTheOneOfTheMainRecord(final int size) throws Exception {
    createType("none");
    // the inline value keeps the two main records on different pages, their external values are on the same one
    final String inline = "i".repeat(40 * 1024);
    final RID neighbour = insert("neighbour", inline);
    final RID rid = insert("old", inline);
    final int recordsInPage = ((LocalBucket) database.getSchema().getBucketById(rid.getBucketId())).getMaxRecordsInPage();
    assertThat(rid.getPosition() / recordsInPage).isNotEqualTo(neighbour.getPosition() / recordsInPage);
    final String newValue = "n".repeat(size);

    database.begin(Database.TRANSACTION_ISOLATION_LEVEL.REPEATABLE_READ);
    assertThat(read(neighbour).getString("v")).isEqualTo("neighbour");
    inOtherThread(() -> {
      update(rid, "v", newValue);
      update(neighbour, "v", "changed");
    });
    assertThat(read(rid).getString("v")).isEqualTo(newValue);

    inOtherThread(() -> update(rid, "v", "newest"));
    assertThat(read(rid).getString("v")).isEqualTo(newValue);
    assertThat(read(neighbour).getString("v")).isEqualTo("neighbour");
    assertRefused(read(rid));
    assertThat(read(rid).getString("v")).isEqualTo("newest");
  }

  /** The value of the main record read was replaced before it was asked for: neither the one held nor the committed one is it. */
  @ParameterizedTest
  @ValueSource(strings = { "get", "getIfPresent", "toMap", "modify" })
  void aValueReplacedAfterItsRecordWasReadIsAConflictUnderRepeatableRead(final String access) throws Exception {
    createType("none");
    final String inline = "i".repeat(40 * 1024);
    final RID neighbour = insert("neighbour", inline);
    final RID rid = insert("A", inline);

    database.begin(Database.TRANSACTION_ISOLATION_LEVEL.REPEATABLE_READ);
    assertThat(read(neighbour).getString("v")).isEqualTo("neighbour");
    inOtherThread(() -> update(rid, "v", "B"));
    final Document doc = read(rid);
    assertThat(doc.getInteger("n")).isEqualTo(1);
    inOtherThread(() -> update(rid, "v", "C"));

    assertThatThrownBy(() -> {
      switch (access) {
      case "get" -> doc.get("v");
      case "getIfPresent" -> ((ImmutableDocument) doc).getIfPresent("v", "absent");
      case "toMap" -> doc.toMap();
      default -> doc.modify().get("v");
      }
    }).isInstanceOf(ConcurrentModificationException.class);
    database.rollback();

    // the retry reads one state
    database.begin(Database.TRANSACTION_ISOLATION_LEVEL.REPEATABLE_READ);
    assertThat(read(rid).getString("v")).isEqualTo("C");
    database.rollback();
  }

  /** What the transaction itself wrote is no concurrent change, whether the write waits for the commit or is done at once. */
  @ParameterizedTest
  @CsvSource({ "true, NONE, REPEATABLE_READ", "true, INLINE, REPEATABLE_READ", "true, EXTERNAL, REPEATABLE_READ",
      "false, NONE, REPEATABLE_READ", "false, INLINE, REPEATABLE_READ", "false, EXTERNAL, REPEATABLE_READ",
      "true, EXTERNAL, READ_COMMITTED", "false, EXTERNAL, READ_COMMITTED" })
  void anOwnWriteIsNoConflictAndIsIndexed(final boolean inTransaction, final String indexed,
      final Database.TRANSACTION_ISOLATION_LEVEL isolation) {
    createType("none");
    if (!"NONE".equals(indexed))
      database.getSchema().getType("Doc")
          .createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, "INLINE".equals(indexed) ? "n" : "v");
    final RID rid = insert("old", "i");
    final Database.TRANSACTION_ISOLATION_LEVEL level = database.getTransactionIsolationLevel();
    database.setTransactionIsolationLevel(isolation);
    database.setAutoTransaction(true);
    try {
      for (int i = 0; i < 3; i++) {
        if (inTransaction)
          database.begin();
        final Document older = read(rid);
        read(rid).modify().set("n", i).set("v", "new" + i).save();
        if (inTransaction) {
          older.get("v");
          read(rid).modify().set("v", "newer" + i).save();
          older.get("v");
          database.commit();
        }
        final String expected = (inTransaction ? "newer" : "new") + i;
        assertThat(read(rid).getString("v")).isEqualTo(expected);
        if ("EXTERNAL".equals(indexed)) {
          assertThat(database.lookupByKey("Doc", "v", expected).hasNext()).isTrue();
          assertThat(database.lookupByKey("Doc", "v", "old").hasNext()).isFalse();
        }
      }
    } finally {
      rollbackIfActive();
      database.setAutoTransaction(false);
      database.setTransactionIsolationLevel(level);
    }
  }

  /** The delete removes the value at once, and an image read before is not refused for it. */
  @Test
  void anOwnDeleteIsNoConflictUnderRepeatableRead() {
    createType("none");
    final RID rid = insert("old", "i");
    database.begin(Database.TRANSACTION_ISOLATION_LEVEL.REPEATABLE_READ);
    final Document older = read(rid);
    read(rid).delete();
    // the committed value is still the one that image was written with
    assertThat(older.get("v")).isEqualTo("old");
    database.commit();
    assertThat(database.countType("Doc", false)).isZero();
  }

  /** READ_COMMITTED reads a page the transaction wrote from its own copy, which misses the value a commit put there since. */
  @Test
  void aValueOnAPageTheTransactionWroteIsTheOneOfTheMainRecordUnderReadCommitted() {
    createType("none");
    final String inline = "i".repeat(40 * 1024);
    final RID neighbour = insert("neighbour", inline);
    final RID rid = insert("old", inline);
    database.begin(Database.TRANSACTION_ISOLATION_LEVEL.READ_COMMITTED);
    ((DatabaseInternal) database).updateRecordNoLock(read(neighbour).modify().set("v", "changed!!"), false);
    inOtherThread(() -> update(rid, "v", "new"));
    assertThat(read(rid).getString("v")).isEqualTo("new");
    assertThat(read(neighbour).getString("v")).isEqualTo("changed!!");
    database.rollback();
  }

  /** The value a listener hides stays hidden, also when the committed page is the only one that has it. */
  @ParameterizedTest
  @EnumSource(Database.TRANSACTION_ISOLATION_LEVEL.class)
  void aValueHiddenByAListenerStaysHidden(final Database.TRANSACTION_ISOLATION_LEVEL isolation) {
    createType("none");
    final RID rid = insert("secret", "i");
    final BeforeRecordReadListener hidesValues = record -> record.getBucketId() == rid.getBucketId();
    database.getEvents().registerListener(hidesValues);
    try {
      database.begin(isolation);
      final Document doc = read(rid);
      assertThat(doc.getInteger("n")).isEqualTo(1);
      assertThat(doc.get("v")).isNull();
      database.rollback();
    } finally {
      database.getEvents().unregisterListener(hidesValues);
    }
  }

  /** A statement taken back wrote nothing: what it had written at once is no write of the transaction any more. */
  @Test
  void aWriteOfAStatementTakenBackIsNoOwnWrite() {
    createType("none");
    final String inline = "i".repeat(40 * 1024);
    final RID neighbour = insert("neighbour", inline);
    final RID rid = insert("A", inline);
    database.begin(Database.TRANSACTION_ISOLATION_LEVEL.REPEATABLE_READ);
    assertThat(read(neighbour).getString("v")).isEqualTo("neighbour");
    inOtherThread(() -> update(rid, "v", "B"));

    final TransactionContext tx = ((DatabaseInternal) database).getTransaction();
    assertThat(read(rid).getInteger("n")).isEqualTo(1);
    final RID external = ((DatabaseInternal) database).getSerializer().findExistingExternalRids(database, read(rid)).get("v");
    final StatementSavepoint savepoint = tx.beginStatement();
    read(rid).delete();
    assertThat(tx.isSlotWrittenInTransaction(external)).isTrue();
    assertThat(tx.rollbackStatement(savepoint)).isTrue();
    tx.endStatement(savepoint);
    assertThat(tx.isSlotWrittenInTransaction(external)).isFalse();

    inOtherThread(() -> update(rid, "v", "C"));
    assertThatThrownBy(() -> read(rid).get("v")).isInstanceOf(ConcurrentModificationException.class);
    database.rollback();
  }

  /** The value served from the committed page is kept, also through a statement that deleted the record and was taken back. */
  @Test
  void aStatementTakenBackKeepsTheValueServedBefore() {
    createType("none");
    final String inline = "i".repeat(40 * 1024);
    final RID neighbour = insert("neighbour", inline);
    final RID rid = insert("A", inline);
    database.begin(Database.TRANSACTION_ISOLATION_LEVEL.REPEATABLE_READ);
    assertThat(read(neighbour).getString("v")).isEqualTo("neighbour");
    inOtherThread(() -> update(rid, "v", "B"));
    assertThat(read(rid).getString("v")).isEqualTo("B");
    inOtherThread(() -> update(rid, "v", "C"));

    final TransactionContext tx = ((DatabaseInternal) database).getTransaction();
    final StatementSavepoint savepoint = tx.beginStatement();
    read(rid).delete();
    assertThat(tx.rollbackStatement(savepoint)).isTrue();
    tx.endStatement(savepoint);

    assertThat(read(rid).getString("v")).isEqualTo("B");
    database.rollback();
  }

  /** The endpoints of an edge are keys too, and the old entry is found by them. */
  @Test
  void anImmediateUpdateOfAnEdgeKeepsItsEndpointsInTheIndex() {
    database.getSchema().createVertexType("V", 1);
    final DocumentType type = database.getSchema().createEdgeType("E", 1);
    type.createProperty("v", Type.STRING).setExternal(true);
    type.createProperty("n", Type.INTEGER);
    type.createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, "@out", "v", "n");
    final RID[] rids = new RID[2];
    database.transaction(() -> {
      final MutableVertex from = database.newVertex("V").save();
      rids[0] = from.getIdentity();
      rids[1] = from.newEdge("E", database.newVertex("V").save(), "v", "x", "n", 0).getIdentity();
    });
    database.transaction(() -> ((DatabaseInternal) database).updateRecordNoLock(read(rids[1]).modify().set("n", 1), false));

    final String[] keys = { "@out", "v", "n" };
    assertThat(database.lookupByKey("E", keys, new Object[] { rids[0], "x", 1 }).hasNext()).isTrue();
    assertThat(database.getSchema().getIndexByName("E[@out,v,n]").countEntries()).isEqualTo(1);
  }

  /** The asynchronous executor writes at once, several updates of the same record in one transaction. */
  @ParameterizedTest
  @EnumSource(Database.TRANSACTION_ISOLATION_LEVEL.class)
  void theAsyncExecutorRewritesAnIndexedValue(final Database.TRANSACTION_ISOLATION_LEVEL isolation) {
    createType("none");
    database.getSchema().getType("Doc").createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, "v");
    final RID rid = insert("old", "i");
    final AtomicReference<Throwable> failure = new AtomicReference<>();
    final Database.TRANSACTION_ISOLATION_LEVEL level = database.getTransactionIsolationLevel();
    database.setTransactionIsolationLevel(isolation);
    try {
      database.async().onError(failure::set);
      database.async().transaction(() -> {
        final Document older = read(rid);
        ((DatabaseInternal) database).updateRecordNoLock(read(rid).modify().set("v", "first"), false);
        older.get("v");
        final MutableDocument withoutValue = read(rid).modify();
        withoutValue.remove("v");
        ((DatabaseInternal) database).updateRecordNoLock(withoutValue, false);
        older.get("v");
        ((DatabaseInternal) database).updateRecordNoLock(read(rid).modify().set("v", "second"), false);
      });
      database.async().waitCompletion();
    } finally {
      database.setTransactionIsolationLevel(level);
    }
    assertThat(failure.get()).isNull();
    assertThat(read(rid).getString("v")).isEqualTo("second");
    assertThat(database.lookupByKey("Doc", "v", "second").hasNext()).isTrue();
    assertThat(database.lookupByKey("Doc", "v", "first").hasNext()).isFalse();
    assertThat(database.lookupByKey("Doc", "v", "old").hasNext()).isFalse();
  }

  /** A record without fingerprint is never refused: nothing tells whether its value is the one it was written with. */
  @Test
  void aRecordWithoutFingerprintIsReadUnderRepeatableRead() throws Exception {
    createType("none");
    final RID rid = insertOnlyExternal("old");
    dropFingerprint(rid);

    database.begin(Database.TRANSACTION_ISOLATION_LEVEL.REPEATABLE_READ);
    final Document doc = read(rid);
    assertThat(doc.getString("v")).isEqualTo("old");
    assertThat(read(rid).toMap(false)).containsEntry("v", "old");
    database.rollback();
  }

  /** A read that cannot wait for the end of the publication is refused with a conflict to retry: it never answers the old value. */
  @Test
  void aReadThatCannotWaitForThePublicationIsAConflict() throws Exception {
    assertThat(readWhileHalfPublished(true, Database.TRANSACTION_ISOLATION_LEVEL.READ_COMMITTED, true)).isEqualTo(
        ConcurrentModificationException.class.getSimpleName());
  }

  /**
   * A transaction that wrote another record of the page reads this one from its own, older image of it. The value that image points to
   * is gone once another transaction deleted the record or removed the value: a conflict to retry, not a damaged record.
   */
  @ParameterizedTest
  @CsvSource({ "1,change", "1,remove", "1,delete", "30000,change", "30000,remove", "30000,delete", "204800,change", "204800,remove",
      "204800,delete" })
  void aRecordOnAPageTheTransactionHoldsIsAConflict(final int inlineSize, final String action) throws Exception {
    createType("none");
    final RID rid = insert("old", "i");
    final RID neighbour = insert("other", "i");
    database.transaction(() -> {
      for (int i = 0; i < 40; i++)
        database.newDocument("Doc").set("v", "fill").set("inline", "z".repeat(1500)).save();
    });
    // in its slot, moved to another page, or a chain of chunks
    if (inlineSize > 1)
      update(rid, "inline", "y".repeat(inlineSize));

    database.begin();
    read(neighbour).modify().set("n", 2).save();
    final Document doc = read(rid);
    doc.getInteger("n");
    inOtherThread(() -> {
      if (action.equals("delete"))
        database.transaction(() -> read(rid).delete());
      else
        update(rid, "v", action.equals("remove") ? null : "new");
    });
    assertRefused(doc);
  }

  /** The value is gone and no transaction touched the record: that is damage, and a retry would never end. */
  @ParameterizedTest
  @ValueSource(booleans = { false, true })
  void aLostValueOfAnUnchangedRecordIsStillReportedAsDamage(final boolean pageHeld) {
    damagedOnPurpose = true;
    createType("none");
    final RID rid = insert("old", "i");
    final RID neighbour = insert("other", "i");
    database.transaction(() -> {
      final DatabaseInternal db = (DatabaseInternal) database;
      final RID external = db.getSerializer().findExistingExternalRids(db, read(rid)).get("v");
      db.getSchema().getBucketById(external.getBucketId()).deleteRecord(external);
    });

    database.begin();
    if (pageHeld)
      read(neighbour).modify().set("n", 2).save();
    assertThatThrownBy(() -> read(rid).modify().set("n", 2).save()).isInstanceOf(SerializationException.class);
    database.rollback();
  }

  /**
   * Reads a record in another thread while the commit that changes it has published the main record and not its value.
   *
   * @param interrupt whether the reader is interrupted while it waits, instead of letting the commit end
   *
   * @return what the reader got: its two properties, or the exception it failed with
   */
  private String readWhileHalfPublished(final boolean hasValueBefore, final Database.TRANSACTION_ISOLATION_LEVEL isolation,
      final boolean interrupt) throws Exception {
    // the order of the two pages follows from the ids of their files: tried with different ones until the main record comes first
    for (int i = 0; i < 64; i++) {
      final DocumentType type = database.getSchema().createDocumentType("Doc" + i, 1);
      type.createProperty("n", Type.INTEGER);
      type.createProperty("v", Type.STRING).setExternal(true);
      final RID[] created = new RID[1];
      database.transaction(() -> {
        // the page of the value exists already: a page the commit creates is published before the ones it changes
        database.newDocument(type.getName()).set("n", 0).set("v", "first").save();
        final MutableDocument doc = database.newDocument(type.getName()).set("n", 1);
        if (hasValueBefore)
          doc.set("v", "old");
        created[0] = doc.save().getIdentity();
      });
      final RID rid = created[0];

      final CountDownLatch halfPublished = new CountDownLatch(1);
      final CountDownLatch resume = new CountDownLatch(1);
      PageManager.publishPagesHookForTesting = () -> {
        halfPublished.countDown();
        await(resume);
      };
      final AtomicReference<Throwable> failure = new AtomicReference<>();
      final Thread writer = start(() -> database.transaction(() -> read(rid).modify().set("n", 7).set("v", "new").save()), failure);
      final AtomicReference<String> seen = new AtomicReference<>();
      try {
        await(halfPublished);
        if (read(rid).getInteger("n") != 7)
          continue;

        final Thread reader = start(() -> {
          database.begin(isolation);
          try {
            final Document doc = read(rid);
            final int n = doc.getInteger("n");
            seen.set(n + ":" + doc.getString("v"));
          } catch (final ConcurrentModificationException e) {
            seen.set(e.getClass().getSimpleName());
          } finally {
            database.rollback();
          }
        }, failure);

        // the commit goes on only once the reader waits for it, or has already answered without waiting
        while (reader.isAlive() && !isWaitingForThePublication(reader))
          Thread.onSpinWait();
        if (interrupt)
          reader.interrupt();
        else
          resume.countDown();
        reader.join();
      } finally {
        resume.countDown();
        writer.join();
        PageManager.publishPagesHookForTesting = null;
        // of the writer too, which goes on only now when the reader was interrupted or the value came first
        assertThat(failure.get()).isNull();
      }
      return seen.get();
    }
    throw new AssertionError("no commit published the main record before its value");
  }

  private static boolean isWaitingForThePublication(final Thread reader) {
    for (final StackTraceElement frame : reader.getStackTrace())
      if (frame.getMethodName().equals("awaitNoPublication"))
        return true;
    return false;
  }

  /**
   * A peer that does not know the fingerprint, during a rolling upgrade, reads the record by the offsets of its header, as every
   * version since 26.5.1 does: it finds every property, also the ones after the EXTERNAL one, and never looks at what follows a pointer.
   */
  @ParameterizedTest
  @ValueSource(strings = { "none", "fast", "max", "auto" })
  void aDecoderThatDoesNotKnowTheFingerprintFindsEveryProperty(final String compression) {
    createType(compression);
    final String value = "x".repeat(4096);
    final RID[] rid = new RID[1];
    database.transaction(() -> rid[0] = database.newDocument("Doc").set("n", 7).set("v", value).set("inline", "after").save()
        .getIdentity());

    database.transaction(() -> {
      final DatabaseInternal db = (DatabaseInternal) database;
      final Binary main = ((BaseRecord) read(rid[0])).getBuffer().copyOfContent();
      main.position(Byte.BYTES);
      final int contentStart = main.getInt();
      final int properties = (int) main.getUnsignedNumber();
      final Map<String, Object> found = new HashMap<>();
      for (int i = 0; i < properties; i++) {
        final String name = db.getSchema().getDictionary().getNameById((int) main.getUnsignedNumber());
        final int offset = (int) main.getUnsignedNumber();
        final int nextEntry = main.position();
        main.position(contentStart + offset);
        final byte type = main.getByte();
        if (type >= BinaryTypes.TYPE_EXTERNAL && type <= BinaryTypes.TYPE_EXTERNAL_COMPRESSED_MAX)
          found.put(name, db.getSerializer().readExternalValue(db, (int) main.getNumber(), main.getNumber(), null,
              type != BinaryTypes.TYPE_EXTERNAL));
        else
          found.put(name, db.getSerializer().deserializeValue(db, main, type, null));
        main.position(nextEntry);
      }
      assertThat(found).containsOnly(Map.entry("n", 7), Map.entry("v", value), Map.entry("inline", "after"));
    });
  }

  /** The hash is stored in the records, and in the hash indexes: other values would make every one written before a mismatch. */
  @ParameterizedTest
  @CsvSource({ "'',9ae1a2f7f8fd62c0", "a,91d13e353a59648f", "12345678,27b2d7e238092b41", "ArcadeDB external value,9e979647d6542c77" })
  void theHashNeverChanges(final String content, final String expected) {
    final byte[] bytes = content.getBytes(StandardCharsets.UTF_8);
    assertThat(Long.toHexString(HashIndexBucket.murmurHash64(bytes, 0, bytes.length))).isEqualTo(expected);
  }

  /** The marker follows a pointer where a record without fingerprint has the type of its next property. */
  @Test
  void theMarkerIsNoType() throws Exception {
    int types = 0;
    for (final Field field : BinaryTypes.class.getFields())
      if (field.getName().startsWith("TYPE_")) {
        assertThat(field.getByte(null)).as(field.getName()).isNotEqualTo(BinaryTypes.EXTERNAL_FINGERPRINT_MARKER);
        types++;
      }
    assertThat(types).as("the scan still reaches the types").isGreaterThan(30);
  }

  private void createType(final String compression) {
    final DocumentType type = database.getSchema().createDocumentType("Doc", 1);
    type.createProperty("inline", Type.STRING);
    type.createProperty("n", Type.INTEGER);
    type.createProperty("v", Type.STRING).setExternal(true).setCompression(compression);
  }

  private RID insert(final String v, final String inline) {
    final RID[] rid = new RID[1];
    database.transaction(
        () -> rid[0] = database.newDocument("Doc").set("n", 1).set("inline", inline).set("v", v).save().getIdentity());
    return rid[0];
  }

  private RID insertOnlyExternal(final String v) {
    final RID[] rid = new RID[1];
    database.transaction(() -> rid[0] = database.newDocument("Doc").set("v", v).save().getIdentity());
    return rid[0];
  }

  private Document read(final RID rid) {
    return database.lookupByRID(rid, true).asDocument();
  }

  private void update(final RID rid, final String property, final Object value) {
    database.transaction(() -> read(rid).modify().set(property, value).save());
  }

  /** Gives the record, whose only property is the EXTERNAL one, the bytes every version before 27.1.1 wrote for it. */
  private void dropFingerprint(final RID rid) {
    database.transaction(() -> onSlot(rid, page -> {
      final int offset = recordOffsetOf(page, rid);
      final long[] size = page.readNumberAndSize(offset);
      assertThat(page.writeNumber(offset, size[0] - FINGERPRINT_SIZE)).isEqualTo((int) size[1]);
      return 0L;
    }));
  }

  private void assertFingerprintMatches(final RID rid) {
    database.transaction(() -> {
      final DatabaseInternal db = (DatabaseInternal) database;
      final Document doc = read(rid);
      final Binary main = ((BaseRecord) doc).getBuffer();
      final RID external = db.getSerializer().findExistingExternalRids(db, doc).get("v");
      final Binary blob = ((LocalBucket) db.getSchema().getBucketById(external.getBucketId())).getRecord(external).copyOfContent();
      assertThat(main.getByte(main.size() - FINGERPRINT_SIZE)).isEqualTo(BinaryTypes.EXTERNAL_FINGERPRINT_MARKER);
      assertThat(main.getLong(main.size() - Long.BYTES)).isEqualTo(
          HashIndexBucket.murmurHash64(blob.getContent(), blob.getContentBeginOffset(), blob.size()));
    });
  }

  private void assertRefused(final Document doc) {
    assertThatThrownBy(() -> {
      doc.modify().set("v", "mine").save();
      database.commit();
    }).isInstanceOf(ConcurrentModificationException.class);
    rollbackIfActive();
  }

  private void rollbackIfActive() {
    if (database.isTransactionActive())
      database.rollback();
  }

  private static void inOtherThread(final Runnable work) {
    final AtomicReference<Throwable> failure = new AtomicReference<>();
    try {
      start(work, failure).join();
    } catch (final InterruptedException e) {
      throw new IllegalStateException(e);
    }
    assertThat(failure.get()).isNull();
  }

  private static Thread start(final Runnable work, final AtomicReference<Throwable> failure) {
    final Thread thread = new Thread(work);
    thread.setUncaughtExceptionHandler((t, e) -> failure.set(e));
    thread.start();
    return thread;
  }

  private static void await(final CountDownLatch latch) {
    try {
      assertThat(latch.await(30, TimeUnit.SECONDS)).isTrue();
    } catch (final InterruptedException e) {
      throw new IllegalStateException(e);
    }
  }
}
