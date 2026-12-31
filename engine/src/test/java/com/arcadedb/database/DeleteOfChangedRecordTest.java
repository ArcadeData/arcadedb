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
package com.arcadedb.database;

import com.arcadedb.TestHelper;
import com.arcadedb.engine.Bucket;
import com.arcadedb.engine.LocalBucket;
import com.arcadedb.event.AfterRecordReadListener;
import com.arcadedb.event.BeforeRecordDeleteListener;
import com.arcadedb.event.BeforeRecordReadListener;
import com.arcadedb.exception.ConcurrentModificationException;
import com.arcadedb.exception.NeedRetryException;
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.graph.Edge;
import com.arcadedb.graph.MutableEdge;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.graph.Vertex;
import com.arcadedb.index.IndexCursor;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.LocalDocumentType;
import com.arcadedb.schema.LocalSchema;
import com.arcadedb.schema.Type;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Regression tests for the delete of a record read before a change reached it: a delete through a record a concurrent commit
 * changed (or deleted) after the read is refused with the retryable {@link ConcurrentModificationException} an update gets in the
 * same position, a record an after-read listener rewrote is still deleted and updated as any other, a delete removes the index
 * entries of the record as it is when the delete reaches it, and a record a scan hands out carries the read marker the refusal
 * needs.
 */
class DeleteOfChangedRecordTest extends TestHelper {
  /*
   * A delete through a record read before a concurrent commit changed it is refused with the retryable
   * {@link ConcurrentModificationException} an update gets in the same position, instead of removing whatever now sits at the RID
   * (issue #12472): a RID reused by an insert lost the unrelated new record, and a {@code DELETE ... WHERE} removed a record a
   * concurrent update had made stop matching the predicate.
   */
  // Regression: #12472
  /** The reproduction of the issue: the record read was deleted, and its RID handed to an unrelated insert. */
  @Test
  void aReusedRidIsNotDeletedThroughTheRecordReadBefore() throws Exception {
    database.transaction(() -> {
      database.getSchema().buildDocumentType().withName("D").withTotalBuckets(1).create();
      database.command("sql", "CREATE PROPERTY D.v INTEGER");
    });
    final RID[] rid = new RID[1];
    database.transaction(() -> rid[0] = database.newDocument("D").set("v", 1).save().getIdentity());

    database.begin();
    try {
      final Document readBefore = rid[0].asDocument(true);
      assertThat(readBefore.getInteger("v")).isEqualTo(1);

      final RID reusedRid = runConcurrently(() -> {
        database.transaction(() -> rid[0].asDocument().delete());
        final RID[] reused = new RID[1];
        for (int i = 0; i < 50 && !rid[0].equals(reused[0]); i++)
          database.transaction(() -> reused[0] = database.newDocument("D").set("v", 77).save().getIdentity());
        return reused[0];
      });
      assertThat(reusedRid).as("the RID must have been reused by the record with v = 77").isEqualTo(rid[0]);

      assertThatThrownBy(readBefore::delete).isInstanceOf(ConcurrentModificationException.class)
          .hasMessageContaining(rid[0].toString());
    } finally {
      database.rollback();
    }

    assertThat(database.existsRecord(rid[0])).isTrue();
    database.transaction(() -> assertThat(rid[0].asDocument().getInteger("v")).isEqualTo(77));
  }

  // Regression: #12472
  /** The record read was changed and committed by another transaction: refused, and the retry, which reads again, deletes it. */
  @Test
  void aRecordChangedAfterItsReadIsRefusedAndTheRetryDeletesIt() throws Exception {
    final RID rid = newDocument();

    database.begin();
    try {
      final Document readBefore = rid.asDocument(true);
      runConcurrently(() -> {
        database.transaction(() -> rid.asDocument().modify().set("v", 2).save());
        return null;
      });
      assertThatThrownBy(readBefore::delete).isInstanceOf(ConcurrentModificationException.class);
    } finally {
      database.rollback();
    }
    database.transaction(() -> assertThat(rid.asDocument().getInteger("v")).isEqualTo(2));

    database.transaction(() -> rid.asDocument(true).delete());
    assertThat(database.existsRecord(rid)).isFalse();
  }

  // Regression: #12472
  /**
   * A {@code DELETE ... WHERE} whose candidate stops matching because a concurrent update committed between its read and its
   * delete: the statement is refused, and the retry re-evaluates the predicate and deletes nothing.
   */
  @Test
  void aSqlDeleteRacingAnUpdateIsRetriedAndDeletesNothing() {
    final RID rid = newDocument();

    final AtomicBoolean raced = new AtomicBoolean();
    final AtomicInteger attempts = new AtomicInteger();
    final BeforeRecordDeleteListener updateFirst = record -> {
      if (raced.compareAndSet(false, true))
        // THE CONCURRENT UPDATE LANDS AFTER THE STATEMENT READ THE RECORD AND BEFORE IT DELETES IT
        try {
          runConcurrently(() -> {
            database.transaction(() -> database.command("sql", "UPDATE D SET v = 2 WHERE v = 1"));
            return null;
          });
        } catch (final Exception e) {
          throw new IllegalStateException("the concurrent update failed", e);
        }
      return true;
    };
    database.getEvents().registerListener(updateFirst);
    final long[] deleted = new long[1];
    try {
      database.transaction(() -> {
        attempts.incrementAndGet();
        try (final ResultSet rs = database.command("sql", "DELETE FROM D WHERE v = 1")) {
          deleted[0] = rs.next().<Number>getProperty("count").longValue();
        }
      }, false, 3);
    } finally {
      database.getEvents().unregisterListener(updateFirst);
    }

    assertThat(raced.get()).isTrue();
    assertThat(attempts.get()).as("the first attempt must have been refused and retried").isEqualTo(2);
    assertThat(deleted[0]).as("the retry finds no record with v = 1").isZero();
    assertThat(database.existsRecord(rid)).isTrue();
    database.transaction(() -> assertThat(rid.asDocument().getInteger("v")).isEqualTo(2));
  }

  // Regression: #12472
  /** The transaction's own update, saved through another object of the record, is not a concurrent change. */
  @Test
  void anOwnUpdateThroughAnotherObjectIsNotAConflict() {
    final RID rid = newDocument();

    database.transaction(() -> {
      final Document readBefore = rid.asDocument(true);
      rid.asDocument(true).modify().set("v", 2).save();
      readBefore.delete();
    });
    assertThat(database.existsRecord(rid)).isFalse();
  }

  // Regression: #12472
  /**
   * The asynchronous executor writes an update to the page at once, inside the worker's transaction, so the slot differs from the
   * object read before that update without any other transaction involved: the delete that follows in the same worker transaction
   * is the transaction's own business, and refusing it would fail every retry the same way.
   */
  @Test
  void anOwnWriteOfTheAsynchronousExecutorIsNotAConflict() {
    ownWriteOfTheAsynchronousExecutorThenDelete();
  }

  // Regression: #12472
  /** As above, with read-your-writes off: no record cache of the transaction remembers the write. */
  @Test
  void anOwnWriteOfTheAsynchronousExecutorIsNotAConflictWithReadYourWritesOff() {
    database.setReadYourWrites(false);
    try {
      ownWriteOfTheAsynchronousExecutorThenDelete();
    } finally {
      database.setReadYourWrites(true);
    }
  }

  // Regression: #12472
  /**
   * A vertex taken for modification, changed by a concurrent transaction, then given an edge through that object: the edge-list
   * write is queued over the concurrent change for the commit-time merge of the heads (#11498), and being deferred to the commit it
   * is not what makes the slot differ from the image read. Deleting the vertex through that object is refused, or it would discard
   * the concurrent change unseen.
   */
  @Test
  void anEdgeListWriteQueuedOverAConcurrentChangeDoesNotExemptTheDelete() throws Exception {
    database.transaction(() -> {
      database.getSchema().createVertexType("V");
      database.getSchema().createEdgeType("E");
    });
    final RID[] rids = new RID[2];
    database.transaction(() -> {
      rids[0] = database.newVertex("V").set("v", 1).save().getIdentity();
      rids[1] = database.newVertex("V").set("v", 9).save().getIdentity();
    });

    // OUTSIDE ANY TRANSACTION, SO modify() PINS NO PAGE THE CONCURRENT COMMIT COULD BE CHECKED AGAINST
    final MutableVertex readBefore = rids[0].asVertex(true).modify();
    assertThat(readBefore.getInteger("v")).isEqualTo(1);
    database.begin();
    try {
      runConcurrently(() -> {
        database.transaction(() -> rids[0].asVertex().modify().set("v", 2).save());
        return null;
      });
      readBefore.newEdge("E", rids[1].asVertex());
      assertThat(((DatabaseInternal) database).getTransaction().isUpdateQueued(rids[0])).as("the edge-list write must be queued").isTrue();

      assertThatThrownBy(readBefore::delete).isInstanceOf(ConcurrentModificationException.class);
    } finally {
      database.rollback();
    }
    assertThat(database.existsRecord(rids[0])).isTrue();
    database.transaction(() -> assertThat(rids[0].asVertex().getInteger("v")).isEqualTo(2));
  }

  private void ownWriteOfTheAsynchronousExecutorThenDelete() {
    final RID rid = newDocument();
    final Document readBefore = rid.asDocument(true);
    assertThat(readBefore.getInteger("v")).isEqualTo(1);

    final AtomicReference<Throwable> failure = new AtomicReference<>();
    final AtomicInteger deletes = new AtomicInteger();
    database.async().setCommitEvery(1_000);
    database.async().updateRecord(readBefore.modify().set("v", 2), updated -> {
    }, failure::set);
    database.async().deleteRecord(readBefore, deleted -> deletes.incrementAndGet(), failure::set);
    database.async().waitCompletion();

    assertThat(failure.get()).isNull();
    assertThat(deletes.get()).isEqualTo(1);
    assertThat(database.existsRecord(rid)).isFalse();
  }

  // Regression: #12472
  /** A record created in this transaction and deleted through the object that created it, after another update of it. */
  @Test
  void aRecordCreatedAndUpdatedInTheTransactionIsDeleted() {
    database.transaction(() -> database.getSchema().createDocumentType("D"));
    final RID[] rid = new RID[1];
    database.transaction(() -> {
      final MutableDocument created = database.newDocument("D").set("v", 1).save();
      rid[0] = created.getIdentity();
      rid[0].asDocument(true).modify().set("v", 2).save();
      created.delete();
    });
    assertThat(database.existsRecord(rid[0])).isFalse();
  }

  // Regression: #12472
  /** A property of a vertex changed concurrently: refused, as for a document. */
  @Test
  void aVertexChangedAfterItsReadIsRefused() throws Exception {
    database.transaction(() -> database.getSchema().createVertexType("V"));
    final RID[] rid = new RID[1];
    database.transaction(() -> rid[0] = database.newVertex("V").set("v", 1).save().getIdentity());

    database.begin();
    try {
      final Vertex readBefore = rid[0].asVertex(true);
      runConcurrently(() -> {
        database.transaction(() -> rid[0].asVertex().modify().set("v", 2).save());
        return null;
      });
      assertThatThrownBy(readBefore::delete).isInstanceOf(ConcurrentModificationException.class);
    } finally {
      database.rollback();
    }
    assertThat(database.existsRecord(rid[0])).isTrue();
  }

  // Regression: #12472
  /**
   * An edge appended concurrently to a chunk the vertex already has leaves the vertex record as it was: the delete goes through and
   * takes the new edge with it, as before.
   */
  @Test
  void aVertexWhoseEdgeListGrewInPlaceIsDeletedWithTheNewEdge() throws Exception {
    database.transaction(() -> {
      database.getSchema().createVertexType("V");
      database.getSchema().createEdgeType("E");
    });
    final RID[] rids = new RID[2];
    database.transaction(() -> {
      final MutableVertex a = database.newVertex("V").set("v", 1).save();
      final MutableVertex b = database.newVertex("V").set("v", 2).save();
      a.newEdge("E", b);
      rids[0] = a.getIdentity();
      rids[1] = b.getIdentity();
    });

    final RID[] newEdge = new RID[1];
    database.begin();
    try {
      final Vertex readBefore = rids[0].asVertex(true);
      readBefore.getInteger("v");
      newEdge[0] = runConcurrently(() -> {
        final RID[] created = new RID[1];
        database.transaction(() -> created[0] = rids[0].asVertex().newEdge("E", rids[1].asVertex()).getIdentity());
        return created[0];
      });
      readBefore.delete();
      database.commit();
    } finally {
      if (database.isTransactionActive())
        database.rollback();
    }

    assertThat(database.existsRecord(rids[0])).isFalse();
    assertThat(database.existsRecord(newEdge[0])).as("the edge appended concurrently goes with the vertex").isFalse();
    database.transaction(() -> assertThat(rids[1].asVertex().countEdges(Vertex.DIRECTION.IN, "E")).isZero());
  }

  // Regression: #12472
  /** A property of an edge changed concurrently: refused, as for a document. */
  @Test
  void anEdgeChangedAfterItsReadIsRefused() throws Exception {
    database.transaction(() -> {
      database.getSchema().createVertexType("V");
      database.getSchema().createEdgeType("E");
    });
    final RID[] rid = new RID[1];
    database.transaction(() -> {
      final MutableVertex a = database.newVertex("V").save();
      rid[0] = a.newEdge("E", database.newVertex("V").save(), "w", 1).getIdentity();
    });

    database.begin();
    try {
      final Edge readBefore = rid[0].asEdge(true);
      runConcurrently(() -> {
        database.transaction(() -> rid[0].asEdge().modify().set("w", 2).save());
        return null;
      });
      assertThatThrownBy(readBefore::delete).isInstanceOf(ConcurrentModificationException.class);
    } finally {
      database.rollback();
    }
    assertThat(database.existsRecord(rid[0])).isTrue();
    database.transaction(() -> assertThat(rid[0].asEdge().getInteger("w")).isEqualTo(2));
  }

  private RID newDocument() {
    database.transaction(() -> database.getSchema().createDocumentType("D"));
    final RID[] rid = new RID[1];
    database.transaction(() -> rid[0] = database.newDocument("D").set("v", 1).save().getIdentity());
    return rid[0];
  }

  /** Runs {@code task} in another thread, so in another transaction, and waits for it: get() rethrows its failure. */
  private static <T> T runConcurrently(final Callable<T> task) throws Exception {
    final FutureTask<T> future = new FutureTask<>(task);
    new Thread(future).start();
    return future.get();
  }

  /*
   * A record an after-read listener handed back other content for (a decryption, for instance) is deleted, and updated, as any other
   * (issue #12579). Since #12472 a delete compares the record's slot with the image the caller read and refuses it, with a retryable
   * {@link ConcurrentModificationException}, when they differ: {@code modify()} built its copy from the content the listener
   * returned, so the slot always differed, with no concurrent transaction involved, and every retry was refused the same way. The
   * update guard (#6950) compared the same image and refused the same way.
   * <p>
   * The image to compare is the stored one, the one the record was read as before the listener ran. The same image is what the index
   * entries and the EXTERNAL values of a delete are cleaned up from, since the listener may have rewritten an indexed property.
   */
  private static final AfterRecordReadListener REWRITE_NUMBER = record -> record.asDocument().modify().set("n", 42);

  private static final AfterRecordReadListener REWRITE_KEY    = record -> record.asDocument().modify().set("k", "plain");

  // Regression: #12579
  /** The reproduction of the issue: the mutable copy of a record the listener rewrote, deleted. */
  @Test
  void theModifiedCopyOfARewrittenRecordIsDeletedWithItsIndexEntries() {
    final RID rid = newDocumentOfTypeWithUniqueKey("i0");
    registerOnDocumentType(REWRITE_NUMBER);

    database.transaction(() -> {
      final MutableDocument modified = database.lookupByRID(rid, false).asDocument().modify();
      assertThat(modified.getInteger("n")).as("the copy is built from the content the listener returned").isEqualTo(42);
      modified.delete();
    });

    assertThat(database.existsRecord(rid)).isFalse();
    assertThat(indexedRids("DI", "i0")).as("the index entry of the deleted record").isEmpty();
    // THE UNIQUE KEY IS FREE AGAIN
    database.transaction(() -> database.newDocument("DI").set("k", "i0").save());
  }

  // Regression: #12579
  /** The immutable record that was read, touched and deleted: the content it holds is the listener's too. */
  @Test
  void theImmutableRecordAListenerRewroteIsDeleted() {
    final RID rid = newDocumentOfTypeWithUniqueKey("i0");
    registerOnDocumentType(REWRITE_NUMBER);

    database.transaction(() -> {
      final Document read = database.lookupByRID(rid, false).asDocument();
      assertThat(read.getInteger("n")).isEqualTo(42);
      read.delete();
    });

    assertThat(database.existsRecord(rid)).isFalse();
    assertThat(indexedRids("DI", "i0")).isEmpty();
  }

  // Regression: #12579
  /** The content reloaded through the listener, the other place where it replaces what the record holds. */
  @Test
  void aReloadedRecordAListenerRewroteIsDeleted() {
    final RID rid = newDocumentOfTypeWithUniqueKey("i0");
    registerOnDocumentType(REWRITE_NUMBER);

    database.transaction(() -> {
      final Document read = database.lookupByRID(rid, false).asDocument();
      read.reload();
      assertThat(read.getInteger("n")).isEqualTo(42);
      read.delete();
    });

    assertThat(database.existsRecord(rid)).isFalse();
    assertThat(indexedRids("DI", "i0")).isEmpty();
  }

  // Regression: #12579
  /**
   * The listener rewrote the INDEXED property (a decryption): the entries to remove are those the index holds, which were written
   * from the stored value, not from the value the record answers.
   */
  @Test
  void theIndexEntriesOfAnIndexedPropertyAListenerRewroteAreRemovedByTheirStoredKey() {
    final RID rid = newDocumentOfTypeWithUniqueKey("stored");
    registerOnDocumentType(REWRITE_KEY);

    database.transaction(() -> {
      final MutableDocument modified = database.lookupByRID(rid, false).asDocument().modify();
      assertThat(modified.getString("k")).isEqualTo("plain");
      modified.delete();
    });

    assertThat(database.existsRecord(rid)).isFalse();
    assertThat(indexedRids("DI", "stored")).as("the entry written from the stored value").isEmpty();
    assertThat(indexedRids("DI", "plain")).isEmpty();
    database.transaction(() -> database.newDocument("DI").set("k", "stored").save());
  }

  // Regression: #12579
  /**
   * The listener's content renders an EXTERNAL property inline, so the pointer to the paired external bucket is not in it: the
   * values to delete with the record are found in the stored image.
   */
  @Test
  void theExternalValuesOfARewrittenRecordAreDeletedWithIt() {
    final DocumentType type = database.getSchema().createDocumentType("DI");
    type.createProperty("blob", Type.STRING).setExternal(true);
    final RID[] rid = new RID[1];
    database.transaction(() -> rid[0] = database.newDocument("DI").set("blob", "to-be-deleted").set("n", 0).save().getIdentity());
    registerOnDocumentType(REWRITE_NUMBER);

    final LocalBucket externalBucket = ((LocalSchema) database.getSchema().getEmbedded()).getBucketById(
        ((LocalDocumentType) type).getExternalBucketIdFor(rid[0].getBucketId()));
    final long externalRecords = externalBucket.count();
    assertThat(externalRecords).isEqualTo(1L);

    database.transaction(() -> {
      final MutableDocument modified = database.lookupByRID(rid[0], false).asDocument().modify();
      assertThat(modified.getString("blob")).isEqualTo("to-be-deleted");
      modified.delete();
    });

    assertThat(database.existsRecord(rid[0])).isFalse();
    assertThat(externalBucket.count()).as("the external record goes with its owner").isZero();
  }

  // Regression: #12579
  /** The immutable record, not its copy, with the indexed property rewritten. */
  @Test
  void theImmutableRecordOfARewrittenIndexedPropertyIsDeletedByItsStoredKey() {
    final RID rid = newDocumentOfTypeWithUniqueKey("stored");
    registerOnDocumentType(REWRITE_KEY);

    database.transaction(() -> {
      final Document read = database.lookupByRID(rid, false).asDocument();
      assertThat(read.getString("k")).isEqualTo("plain");
      read.delete();
    });

    assertThat(indexedRids("DI", "stored")).isEmpty();
  }

  // Regression: #12579
  /**
   * A record the listener filtered away holds no content, and is deleted, with its index entries, as a record that was never loaded:
   * its caller decided on a RID, not on content.
   */
  @Test
  void aRecordAListenerFilteredAwayIsDeletedWithItsIndexEntries() {
    final RID rid = newDocumentOfTypeWithUniqueKey("i0");
    registerOnDocumentType(record -> null);

    database.transaction(() -> {
      final Document read = database.lookupByRID(rid, false).asDocument();
      assertThat(((ImmutableDocument) read).loadContent()).as("filtered away by the listener").isFalse();
      read.delete();
    });

    assertThat(database.existsRecord(rid)).isFalse();
    assertThat(indexedRids("DI", "i0")).isEmpty();
  }

  // Regression: #12579
  /** The update of the copy is refused by the same comparison (#6950), and it is the same defect. */
  @Test
  void theModifiedCopyOfARewrittenRecordIsUpdated() {
    final RID rid = newDocumentOfTypeWithUniqueKey("i0");
    registerOnDocumentType(REWRITE_NUMBER);

    database.transaction(() -> database.lookupByRID(rid, false).asDocument().modify().set("m", 1).save());

    unregisterFromDocumentType(REWRITE_NUMBER);
    database.transaction(() -> assertThat(rid.asDocument().getInteger("m")).isEqualTo(1));
  }

  // Regression: #12579
  /**
   * The index of an update is diffed against the stored image too: the record now holds the value the listener returned, and the
   * entry of the value it held before must go.
   */
  @Test
  void theIndexOfAnUpdatedRecordIsDiffedAgainstTheStoredImage() {
    final RID rid = newDocumentOfTypeWithUniqueKey("stored");
    registerOnDocumentType(REWRITE_KEY);

    database.transaction(() -> database.lookupByRID(rid, false).asDocument().modify().set("m", 1).save());

    unregisterFromDocumentType(REWRITE_KEY);
    database.transaction(() -> assertThat(rid.asDocument().getString("k")).isEqualTo("plain"));
    assertThat(indexedRids("DI", "stored")).as("the entry of the value the record held before").isEmpty();
    assertThat(indexedRids("DI", "plain")).containsExactly(rid);
  }

  // Regression: #12579
  /** The record changed by a concurrent commit after its read is still refused, with the retryable conflict. */
  @Test
  void aRewrittenRecordChangedByAConcurrentCommitIsStillRefused() throws Exception {
    final RID rid = newDocumentOfTypeWithUniqueKey("i0");
    registerOnDocumentType(REWRITE_NUMBER);

    database.begin();
    try {
      final MutableDocument modified = database.lookupByRID(rid, false).asDocument().modify();
      assertThat(modified.getInteger("n")).isEqualTo(42);

      runConcurrently(() -> {
        database.transaction(() -> database.command("sql", "UPDATE DI SET m = 5 WHERE k = 'i0'").close());
        return null;
      });

      assertThatThrownBy(modified::delete).isInstanceOf(ConcurrentModificationException.class).hasMessageContaining(rid.toString());
    } finally {
      database.rollback();
    }

    assertThat(database.existsRecord(rid)).isTrue();
    unregisterFromDocumentType(REWRITE_NUMBER);
    database.transaction(() -> assertThat(rid.asDocument().getInteger("m")).isEqualTo(5));
  }

  // Regression: #12579
  /** The same for the update of the copy: refused, not lost over the concurrent change. */
  @Test
  void anUpdateOfARewrittenRecordChangedByAConcurrentCommitIsStillRefused() throws Exception {
    final RID rid = newDocumentOfTypeWithUniqueKey("i0");
    registerOnDocumentType(REWRITE_NUMBER);

    database.begin();
    try {
      final MutableDocument modified = database.lookupByRID(rid, false).asDocument().modify();
      assertThat(modified.getInteger("n")).isEqualTo(42);

      runConcurrently(() -> {
        database.transaction(() -> database.command("sql", "UPDATE DI SET m = 5 WHERE k = 'i0'").close());
        return null;
      });

      assertThatThrownBy(() -> modified.set("m", 1).save()).isInstanceOf(ConcurrentModificationException.class);
    } finally {
      database.rollback();
    }

    unregisterFromDocumentType(REWRITE_NUMBER);
    database.transaction(() -> assertThat(rid.asDocument().getInteger("m")).isEqualTo(5));
  }

  // Regression: #12579
  /** The record deleted by a concurrent transaction, its RID reused by an unrelated insert: the record that sits there now stays. */
  @Test
  void aReusedRidIsNotDeletedThroughARewrittenRecord() throws Exception {
    database.transaction(() -> {
      database.getSchema().buildDocumentType().withName("DI").withTotalBuckets(1).create();
      database.command("sqlscript", "CREATE PROPERTY DI.k STRING; CREATE INDEX ON DI (k) UNIQUE").close();
    });
    final RID[] rid = new RID[1];
    database.transaction(() -> rid[0] = database.newDocument("DI").set("k", "i0").set("n", 0).save().getIdentity());
    registerOnDocumentType(REWRITE_NUMBER);

    database.begin();
    try {
      final MutableDocument modified = database.lookupByRID(rid[0], false).asDocument().modify();
      assertThat(modified.getInteger("n")).isEqualTo(42);

      final RID reusedRid = runConcurrently(() -> {
        database.transaction(() -> database.command("sql", "DELETE FROM DI WHERE k = 'i0'").close());
        final RID[] reused = new RID[1];
        for (int i = 0; i < 50 && !rid[0].equals(reused[0]); i++) {
          final int key = i;
          database.transaction(() -> reused[0] = database.newDocument("DI").set("k", "r" + key).set("n", 0).save().getIdentity());
        }
        return reused[0];
      });
      assertThat(reusedRid).as("the RID must have been reused by an unrelated record").isEqualTo(rid[0]);

      assertThatThrownBy(modified::delete).isInstanceOf(ConcurrentModificationException.class);
    } finally {
      database.rollback();
    }

    assertThat(database.existsRecord(rid[0])).isTrue();
    unregisterFromDocumentType(REWRITE_NUMBER);
    database.transaction(() -> assertThat(rid[0].asDocument().getString("k")).startsWith("r"));
  }

  // Regression: #12579
  /** A vertex: its content is reloaded through the listener when it is modified, and its delete takes its edges with it. */
  @Test
  void aVertexAListenerRewroteIsDeletedWithItsEdges() {
    database.transaction(() -> {
      database.getSchema().createVertexType("V");
      database.getSchema().createEdgeType("E");
      database.command("sqlscript", "CREATE PROPERTY V.k STRING; CREATE INDEX ON V (k) UNIQUE").close();
    });
    final RID[] rids = new RID[3];
    database.transaction(() -> {
      final MutableVertex a = database.newVertex("V").set("k", "a").set("n", 0).save();
      final MutableVertex b = database.newVertex("V").set("k", "b").set("n", 0).save();
      rids[0] = a.getIdentity();
      rids[1] = b.getIdentity();
      rids[2] = a.newEdge("E", b).getIdentity();
    });
    database.getSchema().getType("V").getEvents().registerListener(
        (AfterRecordReadListener) record -> record.asVertex().modify().set("n", 42));

    database.transaction(() -> {
      final MutableVertex modified = database.lookupByRID(rids[0], false).asVertex().modify();
      assertThat(modified.getInteger("n")).isEqualTo(42);
      modified.delete();
    });

    assertThat(database.existsRecord(rids[0])).isFalse();
    assertThat(database.existsRecord(rids[2])).as("the edge goes with its vertex").isFalse();
    assertThat(indexedRids("V", "a")).isEmpty();
    database.transaction(() -> {
      assertThat(rids[1].asVertex().countEdges(Vertex.DIRECTION.IN, "E")).isZero();
      // AND THE ONE THAT IS NOT MODIFIED FIRST
      database.lookupByRID(rids[1], false).asVertex().delete();
    });
    assertThat(database.existsRecord(rids[1])).isFalse();
  }

  // Regression: #12579
  /**
   * An edge created through a vertex a listener rewrote, while a concurrent transaction gave the same vertex another edge: the
   * edge-list write has no property of the transaction, so it is merged with the concurrent one at the commit (#11498) as for any
   * vertex, and both edges are there.
   */
  @Test
  void anEdgeCreatedThroughARewrittenVertexIsMergedWithAConcurrentOne() throws Exception {
    database.transaction(() -> {
      database.getSchema().createVertexType("V");
      database.getSchema().createEdgeType("E");
    });
    final RID[] rids = new RID[3];
    database.transaction(() -> {
      rids[0] = database.newVertex("V").set("n", 0).save().getIdentity();
      rids[1] = database.newVertex("V").set("n", 0).save().getIdentity();
      rids[2] = database.newVertex("V").set("n", 0).save().getIdentity();
    });
    database.getSchema().getType("V").getEvents().registerListener(
        (AfterRecordReadListener) record -> record.asVertex().modify().set("n", 42));

    database.begin();
    try {
      final MutableVertex modified = database.lookupByRID(rids[0], false).asVertex().modify();
      assertThat(modified.getInteger("n")).isEqualTo(42);

      runConcurrently(() -> {
        database.transaction(() -> database.command("sql", "CREATE EDGE E FROM " + rids[0] + " TO " + rids[1]).close());
        return null;
      });

      modified.newEdge("E", rids[2].asVertex());
      database.commit();
    } finally {
      if (database.isTransactionActive())
        database.rollback();
    }

    database.transaction(() -> assertThat(rids[0].asVertex().countEdges(Vertex.DIRECTION.OUT, "E")).isEqualTo(2));
  }

  // Regression: #12579
  /** An edge, modified and deleted the same way. */
  @Test
  void anEdgeAListenerRewroteIsDeleted() {
    database.transaction(() -> {
      database.getSchema().createVertexType("V");
      database.getSchema().createEdgeType("E");
    });
    final RID[] rids = new RID[3];
    database.transaction(() -> {
      final MutableVertex a = database.newVertex("V").save();
      final MutableVertex b = database.newVertex("V").save();
      rids[0] = a.getIdentity();
      rids[1] = b.getIdentity();
      rids[2] = a.newEdge("E", b, "n", 0).getIdentity();
    });
    database.getSchema().getType("E").getEvents().registerListener(
        (AfterRecordReadListener) record -> record.asEdge().modify().set("n", 42));

    database.transaction(() -> {
      final MutableEdge modified = database.lookupByRID(rids[2], false).asEdge().modify();
      assertThat(modified.getInteger("n")).isEqualTo(42);
      modified.delete();
    });

    assertThat(database.existsRecord(rids[2])).isFalse();
    database.transaction(() -> assertThat(rids[0].asVertex().countEdges(Vertex.DIRECTION.OUT, "E")).isZero());
  }

  // Regression: #12579
  /** The edge read and deleted without being modified. */
  @Test
  void theImmutableEdgeAListenerRewroteIsDeleted() {
    database.transaction(() -> {
      database.getSchema().createVertexType("V");
      database.getSchema().createEdgeType("E");
    });
    final RID[] rids = new RID[1];
    database.transaction(() -> {
      final MutableVertex a = database.newVertex("V").save();
      final MutableVertex b = database.newVertex("V").save();
      rids[0] = a.newEdge("E", b, "n", 0).getIdentity();
    });
    database.getSchema().getType("E").getEvents().registerListener(
        (AfterRecordReadListener) record -> record.asEdge().modify().set("n", 42));

    database.transaction(() -> {
      final Edge read = database.lookupByRID(rids[0], false).asEdge();
      assertThat(read.getInteger("n")).isEqualTo(42);
      read.delete();
    });

    assertThat(database.existsRecord(rids[0])).isFalse();
  }

  private RID newDocumentOfTypeWithUniqueKey(final String key) {
    database.transaction(() -> {
      database.getSchema().createDocumentType("DI");
      database.command("sqlscript", "CREATE PROPERTY DI.k STRING; CREATE INDEX ON DI (k) UNIQUE").close();
    });
    final RID[] rid = new RID[1];
    database.transaction(() -> rid[0] = database.command("sql", "INSERT INTO DI SET k = '" + key + "', n = 0").next().getIdentity()
        .orElseThrow());
    return rid[0];
  }

  private void registerOnDocumentType(final AfterRecordReadListener listener) {
    database.getSchema().getType("DI").getEvents().registerListener(listener);
  }

  private void unregisterFromDocumentType(final AfterRecordReadListener listener) {
    database.getSchema().getType("DI").getEvents().unregisterListener(listener);
  }

  private List<RID> indexedRids(final String type, final String key) {
    final List<RID> rids = new ArrayList<>();
    final IndexCursor cursor = database.getSchema().getType(type).getPolymorphicIndexByProperties("k").get(new Object[] { key });
    while (cursor.hasNext())
      rids.add(cursor.next().getIdentity());
    return rids;
  }

  /*
   * A delete removes the index entries of the record as it is when the delete reaches it, not as it was when the record was
   * read. A record read, then changed by a concurrent transaction that committed, then deleted, used to keep the entry the
   * concurrent change added, pointing at a record that no longer exists: once the RID was reused, an indexed lookup returned
   * a record holding another value (issue #11733).
   * <p>
   * The same holds when the object deleted differs from the indexed state because of this transaction alone: a property assigned
   * and never saved, or an update saved through another object of the same record.
   * <p>
   * Since issue #12472 the delete of a record read before a concurrent change is refused as a concurrent modification: the tests of
   * that shape check that the refusal leaves the record and its entries as committed, and that the retry cleans them up.
   */
  // Regression: #11733
  @Test
  void aDocumentChangedAfterItsReadLeavesNoIndexEntry() throws Exception {
    database.transaction(() -> {
      database.getSchema().createDocumentType("D");
      database.command("sql", "CREATE PROPERTY D.v INTEGER");
      database.command("sql", "CREATE INDEX ON D (v) NOTUNIQUE");
    });
    final RID[] rid = new RID[1];
    database.transaction(() -> rid[0] = database.newDocument("D").set("v", 1).save().getIdentity());

    deleteAfterAConcurrentUpdate(rid[0]);

    assertThat(entries("D[v]", 1)).isEmpty();
    assertThat(entries("D[v]", 2)).isEmpty();
  }

  // Regression: #11733
  @Test
  void aVertexAndAnEdgeChangedAfterTheirReadLeaveNoIndexEntry() throws Exception {
    database.transaction(() -> {
      database.getSchema().createVertexType("V");
      database.command("sql", "CREATE PROPERTY V.v INTEGER");
      database.command("sql", "CREATE INDEX ON V (v) NOTUNIQUE");
      database.getSchema().createEdgeType("E");
      database.command("sql", "CREATE PROPERTY E.v INTEGER");
      database.command("sql", "CREATE INDEX ON E (v) NOTUNIQUE");
    });
    final RID[] rids = new RID[2];
    database.transaction(() -> {
      final MutableVertex a = database.newVertex("V").set("v", 1).save();
      final MutableVertex b = database.newVertex("V").set("v", 9).save();
      rids[0] = a.newEdge("E", b, "v", 1).getIdentity();
      rids[1] = a.getIdentity();
    });

    deleteAfterAConcurrentUpdate(rids[0]);
    assertThat(entries("E[v]", 1)).isEmpty();
    assertThat(entries("E[v]", 2)).isEmpty();

    deleteAfterAConcurrentUpdate(rids[1]);
    assertThat(entries("V[v]", 1)).isEmpty();
    assertThat(entries("V[v]", 2)).isEmpty();
    assertThat(entries("V[v]", 9)).hasSize(1);
  }

  // Regression: #11733
  /**
   * The cleanup reads the record without firing the before-read events: a listener hiding the record would otherwise send the
   * cleanup back to the object the caller holds, and the entry the concurrent change added would stay. Since issue #12472 a record
   * read before the change is refused instead, so the slot is read for a record handed out without loading it.
   */
  @Test
  void aBeforeReadListenerHidingTheRecordDoesNotSendTheCleanupBackToTheImageRead() throws Exception {
    final RID rid = newIndexedDocument();

    database.begin();
    final Document unloaded = (Document) database.lookupByRID(rid, false);
    final FutureTask<Integer> concurrent = new FutureTask<>(() -> {
      database.transaction(() -> rid.asDocument().modify().set("v", 2).save());
      final int[] committed = new int[1];
      database.transaction(() -> committed[0] = rid.asDocument().getInteger("v"));
      return committed[0];
    });
    new Thread(concurrent).start();
    assertThat(concurrent.get()).as("the value the concurrent transaction committed").isEqualTo(2);

    final BeforeRecordReadListener hide = record -> !record.equals(rid);
    database.getEvents().registerListener(hide);
    try {
      unloaded.delete();
      database.commit();
    } finally {
      database.getEvents().unregisterListener(hide);
      if (database.isTransactionActive())
        database.rollback();
    }

    assertThat(database.existsRecord(rid)).isFalse();
    assertThat(entries("D[v]", 1)).isEmpty();
    assertThat(entries("D[v]", 2)).isEmpty();
  }

  // Regression: #11733
  /**
   * The EXTERNAL values go with the record as it is now too: one the concurrent change added is not named by the image read, and
   * stayed in the paired bucket, referenced by nothing.
   */
  @Test
  void anExternalValueAddedAfterTheReadIsDeletedWithTheRecord() throws Exception {
    final DocumentType type = database.getSchema().createDocumentType("X");
    type.createProperty("v", Type.INTEGER);
    type.createProperty("blob", Type.STRING).setExternal(true);
    final RID[] rid = new RID[1];
    database.transaction(() -> rid[0] = database.newDocument("X").set("v", 1).save().getIdentity());
    assertThat(externalRecords(type)).isZero();

    deleteAfterAConcurrentUpdate(rid[0], () -> {
    }, changed -> changed.set("blob", "x".repeat(200)));

    assertThat(externalRecords(type)).isZero();
    try (final ResultSet rs = database.command("sql", "CHECK DATABASE")) {
      final Object orphans = rs.next().getProperty("orphanedExternalRecords");
      assertThat(orphans == null ? 0L : ((Number) orphans).longValue()).isZero();
    }
  }

  // Regression: #11733
  /**
   * A placeholder keeps its content on another page, which an update absorbed by the content record changes without touching
   * the pointer's page. The delete pins that page too before it compares, so an update of the content committed after the
   * comparison is refused at commit instead of being deleted with entries nobody removed.
   */
  @Test
  void aPlaceholderContentChangedAfterTheDeletePinnedItIsAConflict() throws Exception {
    final DocumentType type = database.getSchema().buildDocumentType().withName("P").withTotalBuckets(1).create();
    type.createProperty("v", Type.STRING);
    type.createProperty("k", Type.INTEGER);
    database.command("sql", "CREATE INDEX ON P (k) NOTUNIQUE NULL_STRATEGY SKIP");

    final RID[] rid = new RID[1];
    database.transaction(() -> {
      // WRITTEN FIRST, SO IT IS NEVER THE LAST RECORD OF THE PAGE (A LAST RECORD GROWS INTO THE FREE TAIL), AND TINY, SO ITS SLOT
      // CANNOT HOST THE HEADER OF A CHUNK
      rid[0] = database.newDocument("P").set("v", "p").save().getIdentity();
      database.newDocument("P").set("v", "n".repeat(19)).save();
    });
    BucketPageLayoutTestSupport.sealFirstPage(database, "P");
    database.transaction(() -> rid[0].asDocument(true).modify().set("k", 1).set("v", "b".repeat(30 * 1024)).save());
    assertThat((Long) BucketPageLayoutTestSupport.bucketStats(database, "P").get("totalPlaceholderRecords"))
        .as("the record must be a placeholder pointer").isEqualTo(1L);

    final LocalBucket bucket = (LocalBucket) type.getBuckets(false).getFirst();

    database.begin();
    try {
      final Document readBefore = rid[0].asDocument(true);
      assertThat(readBefore.getInteger("k")).isEqualTo(1);
      // THE FIRST THING THE DELETE DOES WITH THE RECORD, DONE HERE TO PUT THE CONCURRENT COMMIT RIGHT AFTER IT
      bucket.pinRecordForDelete(rid[0]);

      final FutureTask<Integer> concurrent = new FutureTask<>(() -> {
        database.transaction(() -> rid[0].asDocument().modify().set("k", 2).save());
        final int[] committed = new int[1];
        database.transaction(() -> committed[0] = rid[0].asDocument().getInteger("k"));
        return committed[0];
      });
      new Thread(concurrent).start();
      assertThat(concurrent.get()).as("the value the concurrent transaction committed").isEqualTo(2);
      assertThat((Long) placeholderRecords(bucket)).as("the update was absorbed by the content record").isEqualTo(1L);

      readBefore.delete();
      assertThatThrownBy(() -> database.commit()).isInstanceOf(ConcurrentModificationException.class);
    } finally {
      if (database.isTransactionActive())
        database.rollback();
    }

    assertThat(database.existsRecord(rid[0])).isTrue();
    assertThat(entries("P[k]", 1)).isEmpty();
    assertThat(entries("P[k]", 2)).containsExactly(rid[0]);
  }

  /** Read by another thread: the calling one may be inside a transaction that holds pages of the bucket. */
  private Object placeholderRecords(final LocalBucket bucket) throws Exception {
    final FutureTask<Object> check = new FutureTask<>(() -> {
      final Object[] found = new Object[1];
      database.transaction(() -> found[0] = bucket.check(0, false).get("totalPlaceholderRecords"));
      return found[0];
    });
    new Thread(check).start();
    return check.get();
  }

  // Regression: #11733
  /**
   * A record handed out without loading it has no image yet: the delete reads it from the slot it pinned, not by letting the
   * record load itself while the cleanup asks its properties.
   */
  @Test
  void aDocumentNeverLoadedIsCleanedUpFromItsSlot() throws Exception {
    final RID rid = newIndexedDocument();

    database.begin();
    final Document unloaded = (Document) database.lookupByRID(rid, false);
    assertThat(((BaseRecord) unloaded).getBuffer()).as("the record must not be loaded yet").isNull();

    final FutureTask<Integer> concurrent = new FutureTask<>(() -> {
      database.transaction(() -> rid.asDocument().modify().set("v", 2).save());
      final int[] committed = new int[1];
      database.transaction(() -> committed[0] = rid.asDocument().getInteger("v"));
      return committed[0];
    });
    new Thread(concurrent).start();
    assertThat(concurrent.get()).as("the value the concurrent transaction committed").isEqualTo(2);

    unloaded.delete();
    assertThat(((BaseRecord) unloaded).getBuffer()).as("the cleanup must not load the caller's record").isNull();
    database.commit();

    assertThat(database.existsRecord(rid)).isFalse();
    assertThat(entries("D[v]", 1)).isEmpty();
    assertThat(entries("D[v]", 2)).isEmpty();
  }

  // Regression: #11733
  /** A property assigned and never saved is not in the index: the delete removes the entry of the stored value. */
  @Test
  void aDocumentDeletedWithAnUnsavedChangeLeavesNoIndexEntry() {
    final RID rid = newIndexedDocument();

    database.transaction(() -> {
      final MutableDocument changed = rid.asDocument(true).modify();
      changed.set("v", 5);
      changed.delete();
    });

    assertThat(database.existsRecord(rid)).isFalse();
    assertThat(entries("D[v]", 1)).isEmpty();
    assertThat(entries("D[v]", 5)).isEmpty();
  }

  // Regression: #11733
  /** The change is the transaction's own, saved through one handle, and the delete goes through the one read before it. */
  @Test
  void aDocumentUpdatedInTheSameTransactionAndDeletedThroughAnOlderHandleLeavesNoIndexEntry() {
    final RID rid = newIndexedDocument();

    database.transaction(() -> {
      final Document readBefore = rid.asDocument(true);
      readBefore.modify().set("v", 2).save();
      readBefore.delete();
    });

    assertThat(database.existsRecord(rid)).isFalse();
    assertThat(entries("D[v]", 1)).isEmpty();
    assertThat(entries("D[v]", 2)).isEmpty();
  }

  // Regression: #11733
  /** As above, with the change saved and then another one assigned and left unsaved on the handle that is deleted. */
  @Test
  void aDocumentSavedThenChangedAgainAndDeletedLeavesNoIndexEntry() {
    final RID rid = newIndexedDocument();

    database.transaction(() -> {
      final MutableDocument changed = rid.asDocument(true).modify();
      changed.set("v", 2).save();
      changed.set("v", 7);
      changed.delete();
    });

    assertThat(database.existsRecord(rid)).isFalse();
    assertThat(entries("D[v]", 1)).isEmpty();
    assertThat(entries("D[v]", 2)).isEmpty();
    assertThat(entries("D[v]", 7)).isEmpty();
  }

  private RID newIndexedDocument() {
    database.transaction(() -> {
      database.getSchema().createDocumentType("D");
      database.command("sql", "CREATE PROPERTY D.v INTEGER");
      database.command("sql", "CREATE INDEX ON D (v) NOTUNIQUE");
    });
    final RID[] rid = new RID[1];
    database.transaction(() -> rid[0] = database.newDocument("D").set("v", 1).save().getIdentity());
    return rid[0];
  }

  /**
   * Reads the record, lets another transaction set {@code v = 2} and commit, then deletes the record as it was read. Since issue
   * #12472 that delete is refused, and leaves the record and its index entries as the concurrent transaction committed them; the
   * retry reads the record again and deletes it, entries and EXTERNAL values included.
   */
  private void deleteAfterAConcurrentUpdate(final RID rid) throws Exception {
    deleteAfterAConcurrentUpdate(rid, () -> {
    });
  }

  /** As {@link #deleteAfterAConcurrentUpdate(RID)}, running {@code beforeDelete} right before the delete. */
  private void deleteAfterAConcurrentUpdate(final RID rid, final Runnable beforeDelete) throws Exception {
    deleteAfterAConcurrentUpdate(rid, beforeDelete, changed -> {
    });
  }

  /** As {@link #deleteAfterAConcurrentUpdate(RID, Runnable)}, the concurrent transaction applying {@code alsoChange} too. */
  private void deleteAfterAConcurrentUpdate(final RID rid, final Runnable beforeDelete, final Consumer<MutableDocument> alsoChange)
      throws Exception {
    database.begin();
    final Document readBefore = rid.asDocument(true);
    assertThat(readBefore.getInteger("v")).isEqualTo(1);

    // get() rethrows a failure of the concurrent transaction, which would otherwise leave the record unchanged and this test
    // deleting it as it was read, proving nothing
    final FutureTask<Integer> concurrent = new FutureTask<>(() -> {
      database.transaction(() -> {
        final MutableDocument changed = rid.asDocument().modify().set("v", 2);
        alsoChange.accept(changed);
        changed.save();
      });
      final int[] committed = new int[1];
      database.transaction(() -> committed[0] = rid.asDocument().getInteger("v"));
      return committed[0];
    });
    new Thread(concurrent).start();
    assertThat(concurrent.get()).as("the value the concurrent transaction committed").isEqualTo(2);

    beforeDelete.run();
    try {
      assertThatThrownBy(readBefore::delete).isInstanceOf(ConcurrentModificationException.class);
    } finally {
      database.rollback();
    }
    assertThat(database.existsRecord(rid)).isTrue();
    final String indexName = rid.asDocument().getTypeName() + "[v]";
    if (database.getSchema().existsIndex(indexName)) {
      assertThat(entries(indexName, 1)).isEmpty();
      assertThat(entries(indexName, 2)).containsExactly(rid);
    }

    // THE RETRY, WHICH READS THE RECORD AGAIN
    database.transaction(() -> rid.asDocument(true).delete());
    assertThat(database.existsRecord(rid)).isFalse();
  }

  /** Scanned, not the cached counter: what the paired external buckets of {@code type} really hold. */
  private long externalRecords(final DocumentType type) {
    final long[] total = new long[1];
    database.transaction(() -> {
      for (final Bucket bucket : type.getBuckets(false)) {
        final Integer externalId = ((LocalDocumentType) type).getExternalBucketIdFor(bucket.getFileId());
        assertThat(externalId).as("the type pairs an external bucket with bucket %d", bucket.getFileId()).isNotNull();
        database.getSchema().getBucketById(externalId).scan((recordRid, view) -> {
          ++total[0];
          return true;
        }, null);
      }
    });
    return total[0];
  }

  private List<RID> entries(final String indexName, final int key) {
    final List<RID> found = new ArrayList<>();
    database.transaction(() -> {
      final IndexCursor cursor = ((TypeIndex) database.getSchema().getIndexByName(indexName)).get(new Object[] { key });
      while (cursor.hasNext())
        found.add(cursor.next().getIdentity());
    });
    return found;
  }

  /*
   * A record {@code scanType} or {@code scanBucket} hands out was read from its bucket in the current transaction, as one
   * {@code iterateType} or {@code lookupByRID} hands out is, and must say so (issue #12575). Without the read marker, deleting
   * a scanned record that a concurrent transaction deleted and committed after the scan raised the raw, non-retryable
   * {@link RecordNotFoundException} instead of the retryable {@link ConcurrentModificationException} of #8984, and a vertex
   * found by a scan and modified after a concurrent update overwrote that update instead of being refused (#8610).
   */
  // Regression: #12575
  @Test
  void deletingARecordFoundByScanTypeAfterAConcurrentDeleteIsARetryableConflict() {
    final RID[] rids = createThree(false);

    database.begin();
    try {
      final List<Record> found = new ArrayList<>();
      database.scanType("T", false, found::add);
      assertThat(found).hasSize(3);

      deleteInAnotherTransaction(rids[1]);

      assertConcurrentDelete(recordOf(found, rids[1]), rids[1]);
    } finally {
      database.rollback();
    }
  }

  // Regression: #12575
  @Test
  void deletingARecordFoundByScanBucketAfterAConcurrentDeleteIsARetryableConflict() {
    final RID[] rids = createThree(false);
    final String bucketName = database.getSchema().getBucketById(rids[0].getBucketId()).getName();

    database.begin();
    try {
      final List<Record> found = new ArrayList<>();
      database.scanBucket(bucketName, found::add);
      assertThat(found).hasSize(3);

      deleteInAnotherTransaction(rids[1]);

      assertConcurrentDelete(recordOf(found, rids[1]), rids[1]);
    } finally {
      database.rollback();
    }
  }

  // Regression: #12575
  @Test
  void deletingAVertexFoundByScanTypeAfterAConcurrentDeleteIsARetryableConflict() {
    final RID[] rids = createThree(true);

    database.begin();
    try {
      final List<Record> found = new ArrayList<>();
      database.scanType("T", false, found::add);
      assertThat(found).hasSize(3);

      deleteInAnotherTransaction(rids[2]);

      assertConcurrentDelete(recordOf(found, rids[2]), rids[2]);
    } finally {
      database.rollback();
    }
  }

  // Regression: #12575
  /** The reference behaviour the scans now agree with. */
  @Test
  void deletingARecordFoundByIterateTypeAfterAConcurrentDeleteIsARetryableConflict() {
    final RID[] rids = createThree(false);

    database.begin();
    try {
      final List<Record> found = new ArrayList<>();
      final Iterator<Record> it = database.iterateType("T", false);
      while (it.hasNext())
        found.add(it.next());
      assertThat(found).hasSize(3);

      deleteInAnotherTransaction(rids[1]);

      assertConcurrentDelete(recordOf(found, rids[1]), rids[1]);
    } finally {
      database.rollback();
    }
  }

  // Regression: #12575
  @Test
  void aRecordScannedInAnEarlierTransactionKeepsTheNotFound() {
    final RID[] rids = createThree(false);

    final List<Record> found = new ArrayList<>();
    database.transaction(() -> database.scanType("T", false, found::add));
    assertThat(found).hasSize(3);

    deleteInAnotherTransaction(rids[0]);

    // READ IN ANOTHER TRANSACTION: NOTHING SAYS THIS ONE SAW THE RECORD, SO THE RID NAMES A RECORD THAT IS GONE FOR GOOD
    database.begin();
    try {
      final Record record = recordOf(found, rids[0]);
      assertThatThrownBy(record::delete).isInstanceOf(RecordNotFoundException.class);
    } finally {
      database.rollback();
    }
  }

  // Regression: #12575
  @Test
  void modifyingAVertexFoundByScanTypeAfterAConcurrentUpdateIsRefused() {
    final RID[] rids = createThree(true);

    database.begin();
    try {
      final List<Record> found = new ArrayList<>();
      database.scanType("T", false, found::add);
      final Vertex vertex = (Vertex) recordOf(found, rids[0]);
      final int readValue = vertex.getInteger("v");

      runInAnotherTransaction(() -> rids[0].asVertex().modify().set("v", 100).save());

      // A WRITE COMPUTED FROM THE OLDER READ WOULD OVERWRITE THE CONCURRENT CHANGE (#8610): IT IS REFUSED AS A RETRYABLE CONFLICT
      assertThatThrownBy(() -> vertex.modify().set("v", readValue + 1).save()).isInstanceOf(ConcurrentModificationException.class);
    } finally {
      database.rollback();
    }

    assertThat(database.query("sql", "SELECT v FROM " + rids[0]).next().<Integer>getProperty("v")).isEqualTo(100);
  }

  // Regression: #12575
  @Test
  void aScanThatFindsNothingConcurrentDeletesAndModifiesNormally() {
    final RID[] rids = createThree(true);

    database.transaction(() -> database.scanType("T", false, record -> {
      if (record.getIdentity().equals(rids[0]))
        record.delete();
      else
        ((Vertex) record).modify().set("v", 10).save();
      return true;
    }));

    assertThat(database.countType("T", false)).isEqualTo(2);
    assertThat(database.query("sql", "SELECT FROM T WHERE v = 10").stream().count()).isEqualTo(2);
  }

  private static void assertConcurrentDelete(final Record record, final RID rid) {
    assertThatThrownBy(record::delete).isInstanceOf(ConcurrentModificationException.class).isInstanceOf(NeedRetryException.class)
        .satisfies(e -> {
          assertThat(e.getCause()).isInstanceOf(RecordNotFoundException.class);
          assertThat(((RecordNotFoundException) e.getCause()).getRID()).isEqualTo(rid);
        });
  }

  private static Record recordOf(final List<Record> found, final RID rid) {
    for (final Record record : found)
      if (record.getIdentity().equals(rid))
        return record;
    throw new AssertionError("Record " + rid + " not found by the scan");
  }

  private RID[] createThree(final boolean vertices) {
    database.transaction(() -> {
      if (vertices)
        database.getSchema().createVertexType("T");
      else
        database.getSchema().createDocumentType("T");
    });
    final RID[] rids = new RID[3];
    database.transaction(() -> {
      for (int i = 0; i < rids.length; i++)
        rids[i] = (vertices ? database.newVertex("T") : database.newDocument("T")).set("v", i).save().getIdentity();
    });
    return rids;
  }

  private void deleteInAnotherTransaction(final RID rid) {
    runInAnotherTransaction(() -> rid.getRecord().delete());
  }

  private void runInAnotherTransaction(final Runnable work) {
    final FutureTask<Void> concurrent = new FutureTask<>(() -> database.transaction(work::run), null);
    new Thread(concurrent).start();
    try {
      concurrent.get();
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException(e);
    } catch (final ExecutionException e) {
      throw new IllegalStateException(e.getCause());
    }
  }
}
