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
import com.arcadedb.database.MutableDocument;
import com.arcadedb.database.RID;
import com.arcadedb.exception.ConcurrentModificationException;
import com.arcadedb.graph.Vertex;
import com.arcadedb.index.hash.HashIndexBucket;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.Type;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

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
  private static final int FINGERPRINT_SIZE = Long.BYTES;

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

  /** A read that cannot wait for the end of the publication is refused with a conflict to retry: it never answers the old value. */
  @Test
  void aReadThatCannotWaitForThePublicationIsAConflict() throws Exception {
    assertThat(readWhileHalfPublished(true, Database.TRANSACTION_ISOLATION_LEVEL.READ_COMMITTED, true)).isEqualTo(
        ConcurrentModificationException.class.getSimpleName());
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
      try {
        await(halfPublished);
        if (read(rid).getInteger("n") != 7)
          continue;

        final AtomicReference<String> seen = new AtomicReference<>();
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
        assertThat(failure.get()).isNull();
        return seen.get();
      } finally {
        resume.countDown();
        writer.join();
        PageManager.publishPagesHookForTesting = null;
      }
    }
    throw new AssertionError("no commit published the main record before its value");
  }

  private static boolean isWaitingForThePublication(final Thread reader) {
    for (final StackTraceElement frame : reader.getStackTrace())
      if (frame.getMethodName().equals("awaitNoPublication"))
        return true;
    return false;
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
      assertThat(main.getLong(main.size() - FINGERPRINT_SIZE)).isEqualTo(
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
