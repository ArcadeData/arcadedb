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

import com.arcadedb.engine.TransactionManager.VertexChange;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.util.Map;
import java.util.TreeMap;
import java.util.TreeSet;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #10346: a statement that fails is taken back by putting the state of its transaction back, and a field a later change adds to
 * {@link TransactionContext} and nobody tells the savepoint about is state a failed statement silently leaves behind: a partial undo
 * that looks complete. Every field that holds more than a scalar has to be classified here, so adding one fails this test until
 * whoever adds it has decided how a statement is taken back from it, and says so.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class TransactionContextStatementStateTest {
  /** The journal of the savepoint puts the previous value back (see {@code StatementSavepoint}). */
  private static final String JOURNALED  = "journaled";
  /** Only grows: the savepoint takes a mark when the statement begins and cuts back to it. */
  private static final String MARKED     = "marked";
  /** Copied when the statement begins, and put back when it is taken back. */
  private static final String CAPTURED   = "captured";
  /** Rebuilt or emptied when the statement is taken back. */
  private static final String REBUILT    = "rebuilt";
  /** Tracks the writes a page can be rebuilt from at commit: the pages the statement wrote to are poisoned. */
  private static final String POISONED   = "poisoned";
  /** The statement that touches it cannot be taken back (markUnrestorable), or the journal of its owner puts it back. */
  private static final String DELEGATED  = "delegated";
  /** Read-only snapshots, commit-time bookkeeping or services of the context: a statement does not change them. */
  private static final String NOT_STATEMENT_STATE = "not statement state";

  private static final Map<String, String> CLASSIFICATION = new TreeMap<>();

  static {
    // The records and the pages
    CLASSIFICATION.put("modifiedRecordsCache", JOURNALED);
    CLASSIFICATION.put("updatedRecords", JOURNALED);
    CLASSIFICATION.put("updatedRecordsIndexSnapshot", JOURNALED);
    CLASSIFICATION.put("updatesOfTriggerBodies", JOURNALED);
    CLASSIFICATION.put("offPageFingerprints", JOURNALED);
    CLASSIFICATION.put("deletedRecordsInTx", JOURNALED);
    CLASSIFICATION.put("modifiedPages", JOURNALED);
    CLASSIFICATION.put("newPages", JOURNALED);
    CLASSIFICATION.put("immutablePages", JOURNALED);
    CLASSIFICATION.put("newPageCounters", JOURNALED);
    CLASSIFICATION.put("bucketRecordDelta", JOURNALED);
    CLASSIFICATION.put("lightEdgeEntryChanges", JOURNALED);
    CLASSIFICATION.put("unidirectionalEdgeTargets", JOURNALED);
    CLASSIFICATION.put("registeredCallbackKeys", JOURNALED);
    CLASSIFICATION.put("indexChanges", JOURNALED);
    CLASSIFICATION.put("scannedBuckets", CAPTURED);
    CLASSIFICATION.put("newRecords", MARKED);
    CLASSIFICATION.put("afterCommitCallbacks", MARKED);
    // Issue #15819: what the commit owes to the linked databases, in the order the statements asked for it
    CLASSIFICATION.put("linkedChanges", MARKED);
    // the match-or-create relationships of issue #11482: arrays grown in place, put back by their counts
    CLASSIFICATION.put("mergedEdgeChecked", MARKED);
    CLASSIFICATION.put("mergedEdgeMarked", MARKED);
    CLASSIFICATION.put("insertReservationBuckets", MARKED);
    CLASSIFICATION.put("insertReservationPages", MARKED);
    CLASSIFICATION.put("insertReservationSlots", MARKED);
    // The heap the transaction is accounted for: one count, cut back to what it was when the statement began. What a record is accounted
    // for on its own is journaled with the record
    CLASSIFICATION.put("heap", MARKED);
    CLASSIFICATION.put("immutableRecordsCache", REBUILT);
    CLASSIFICATION.put("newRecordRIDs", REBUILT);
    CLASSIFICATION.put("unidirectionalEdgeChanges", REBUILT);
    // Issue #13490: where the removal walks found the entries of long edge lists, a cache checked at every use. It is dropped when
    // a statement is taken back: a chunk it names may be one the statement created, whose RID can be handed out again
    CLASSIFICATION.put("edgeEntryLocator", REBUILT);
    CLASSIFICATION.put("edgeAppendsBySegment", POISONED);
    CLASSIFICATION.put("edgeAppendPoisonedPages", POISONED);
    CLASSIFICATION.put("slotRebaseByPage", POISONED);
    CLASSIFICATION.put("slotRebasePoisonedPages", POISONED);
    // Issue #11498: the vertices whose stale read the commit judges. A statement taken back sets edgeListHeadMergeRefused, and the
    // commit then refuses every one of them as a conflict, as addUpdatedRecord did before: the same as a poisoned page
    CLASSIFICATION.put("staleEdgeListWrites", POISONED);
    // Issue #11498: filled by the commit, under its lock, never by a statement
    CLASSIFICATION.put("mergedEdgeListBases", NOT_STATEMENT_STATE);
    // Issue #11590: the reads an edge append defers, recorded when its window closes (in a finally) inside that append, so nothing of
    // them outlives the statement that ran it. A read a statement taken back recorded stays recorded, which costs at most a retry
    CLASSIFICATION.put("deferredReadPages", NOT_STATEMENT_STATE);
    CLASSIFICATION.put("deferredReadSlots", NOT_STATEMENT_STATE);
    CLASSIFICATION.put("deferredChunkReadRIDs", NOT_STATEMENT_STATE);
    CLASSIFICATION.put("chunksAppendedInWindow", NOT_STATEMENT_STATE);
    // Issue #12320: the edge-list heads a traversal read off a vertex loaded from the transaction's own page image. A read a statement
    // taken back recorded stays recorded, as the slot reads of #11590 do, which costs at most a retry
    CLASSIFICATION.put("outHeadsReadFromOwnImage", NOT_STATEMENT_STATE);
    CLASSIFICATION.put("inHeadsReadFromOwnImage", NOT_STATEMENT_STATE);
    // Issue #15007 and #15840: the vertices a label write named by a RID it read, and the ones an edge was appended to. The commit
    // refuses, retryably, when one was deleted since the transaction began, so one only a statement taken back named must go with it
    CLASSIFICATION.put("verticesReadByRid", JOURNALED);
    CLASSIFICATION.put("edgeListOwners", JOURNALED);
    // Issue #12472: the records written to their page at once, filled only by the immediate writes of the asynchronous executor,
    // which run in the worker's transaction and in no statement. A note a taken-back statement left could only exempt from the delete
    // refusal a record whose slot the page restore put back as it was
    CLASSIFICATION.put("immediateWrites", NOT_STATEMENT_STATE);
    // Issue #15389: the instant the transaction began, its openCypher transaction clock. Set by begin() only, never by a statement, so a
    // statement taken back has nothing of it to put back
    CLASSIFICATION.put("beginInstant", NOT_STATEMENT_STATE);
    // Issue #12483: the type of the last new relationship asked whether it has an exact-key index, a cache of that answer. The commit
    // reads the relationships it marks from newRecords, which a statement taken back truncates
    CLASSIFICATION.put("lastNewEdgeType", NOT_STATEMENT_STATE);
    // Issue #13490: where the removal walks of long edge lists found the entries, a cache of candidate chunks. Nothing in it is trusted:
    // the caller reads the chunk it names and checks it holds the entry before taking it out, and walks as before otherwise, so what a
    // statement taken back did to a list cannot make an answer wrong
    CLASSIFICATION.put("edgeEntryLocator", NOT_STATEMENT_STATE);
    // Issue #12612: the values the second write of a record a restore creates gave its READONLY properties, filled only inside a
    // readonly deferral, which the restore opens around its own saves and no statement opens. A value a write taken back left could only
    // allow the value that write completed the record with, never a value nobody was allowed to write
    CLASSIFICATION.put("readonlyValuesOfDeferredWrites", NOT_STATEMENT_STATE);
    // Issue #14558: the pages an index lookup pinned during the attempt that may have to release them, journaled only while that lookup
    // runs (opened and closed in a finally around its attempt) and gone with the last recording. It holds no state of a statement: a
    // statement taken back finds it empty or null, and a page it lists that was released already is a no-op to release again
    CLASSIFICATION.put("pinJournal", NOT_STATEMENT_STATE);
    CLASSIFICATION.put("attachments", DELEGATED);
    // Issue #10687: work owed by a change made BESIDE the transaction (a TIMESERIES write commits its own), which a statement taken
    // back does not undo either: the callback has to stay, as it stays through a rollback of the whole transaction
    CLASSIFICATION.put("afterCompletionCallbacks", NOT_STATEMENT_STATE);
    CLASSIFICATION.put("afterCompletionOwner", NOT_STATEMENT_STATE);
    // Issue #11937: work that reads what the commit writes, whatever statements were taken back: a callback a statement registered
    // and then lost is run all the same, and reads the state the commit writes
    CLASSIFICATION.put("beforeCommitCallbacks", NOT_STATEMENT_STATE);
    // Issue #12251: the callbacks a concluded transaction owes while its driver defers them (deferCallbacks()), filled by
    // fireOrDefer() only when the whole transaction commits or rolls back, after every statement of it is over, and emptied by
    // takeDeferredCallbacks(). No statement writes it, so a statement taken back has nothing of it to put back
    CLASSIFICATION.put("deferredCallbacks", NOT_STATEMENT_STATE);

    // What a statement reads or the commit writes, and the services of the context
    CLASSIFICATION.put("database", NOT_STATEMENT_STATE);
    CLASSIFICATION.put("embedded", NOT_STATEMENT_STATE);
    CLASSIFICATION.put("indexReplayConclusion", NOT_STATEMENT_STATE);
    CLASSIFICATION.put("snapshotChunkChains", NOT_STATEMENT_STATE);
    CLASSIFICATION.put("snapshotRecordContents", NOT_STATEMENT_STATE);
    // Issue #10712: the committed bucket counters a REPEATABLE_READ transaction first read, kept like a pinned page
    CLASSIFICATION.put("snapshotBucketCounts", NOT_STATEMENT_STATE);
    CLASSIFICATION.put("lockedFiles", NOT_STATEMENT_STATE);
    CLASSIFICATION.put("explicitLockedFiles", NOT_STATEMENT_STATE);
    CLASSIFICATION.put("requester", NOT_STATEMENT_STATE);
    CLASSIFICATION.put("statement", NOT_STATEMENT_STATE);
    CLASSIFICATION.put("pooledStatement", NOT_STATEMENT_STATE);
    // Only where an appending transaction looks for room first: the page is read before it is used, see LocalBucket.findAvailableSpace
    CLASSIFICATION.put("lastAppendedPage", NOT_STATEMENT_STATE);
    // The array of the page image a commit-time rebase just dropped, set and cleared inside that rebase: it exists only while the commit
    // runs, when no statement is open (a rebase with one open leaves it null), so a statement taken back never meets it
    CLASSIFICATION.put("spareBuffer", NOT_STATEMENT_STATE);
    CLASSIFICATION.put("spareBufferPageId", NOT_STATEMENT_STATE);
    // Issue #10768: a final callback of the context the page manager calls when the commit starts publishing, holding no state
    CLASSIFICATION.put("markPublicationStarted", NOT_STATEMENT_STATE);
    // Issue #10588. bucketFirstWriteSequences: when the transaction first wrote to a bucket, to know which indexes bound since owe
    // the writes an entry. A statement taken back leaves the note of a write it undid, which can only be EARLY: the commit then asks
    // for a reconciliation that finds nothing to queue, or refuses retryably a transaction that wrote after the index, never queues
    // a wrong entry. indexesReconciled: the indexes a build already queued the transaction's writes for; the build is DDL, which a
    // statement taken back does not undo, and a build that fails drops its index, so a stale name matches no index
    CLASSIFICATION.put("bucketFirstWriteSequences", NOT_STATEMENT_STATE);
    CLASSIFICATION.put("indexesReconciled", NOT_STATEMENT_STATE);
    // Issue #16118: filled only by the commit, once no statement can be taken back, and emptied when the transaction ends
    CLASSIFICATION.put("misplacedIn", NOT_STATEMENT_STATE);
    // Issue #11234: where a walk goes on past an edge-list segment the transaction deleted. An entry is followed only while
    // deletedRecordsInTx (journaled) holds its segment, so the entry of a delete taken back is inert, and a later delete of the same
    // segment writes its own entry over it
    CLASSIFICATION.put("deletedEdgeSegments", NOT_STATEMENT_STATE);
    // Issue #11394: structures derived from the transaction's state (a hierarchy's private view), each kept with the change stamp of
    // what it was derived from. A statement taken back moves the stamp (structuralStamp, the page write stamps), so an entry made
    // before or during it no longer matches and is rebuilt; nothing here needs to be put back
    CLASSIFICATION.put("derived", NOT_STATEMENT_STATE);
    // Issue #11472: the per-file part of that stamp; it only grows, and a statement taken back moves it the same way
    CLASSIFICATION.put("fileStamps", NOT_STATEMENT_STATE);
    // The columnar marks of the commit (spec 6.2): scratch arrays the 2nd phase fills and reads, reused across commits; no statement
    // writes them
    CLASSIFICATION.put("columnarMarkKeys", NOT_STATEMENT_STATE);
    CLASSIFICATION.put("columnarMarkPages", NOT_STATEMENT_STATE);
    // The record marks of the commit (Task 15 of #10662): the same kind of scratch arrays, filled from the slot merge's tracking by
    // the 2nd phase; a statement taken back poisons its pages for the merge, which marks them whole
    CLASSIFICATION.put("columnarRecordKeys", NOT_STATEMENT_STATE);
    CLASSIFICATION.put("columnarRecordBuffer", NOT_STATEMENT_STATE);
    // Issue #15287: the free room the commit measured on the pages it packed, stated once they are published. Filled in the first
    // phase of the commit only, when no statement is open, and dropped on every teardown, so a statement taken back never meets it
    CLASSIFICATION.put("measuredPageBuckets", NOT_STATEMENT_STATE);
    CLASSIFICATION.put("measuredPages", NOT_STATEMENT_STATE);
    CLASSIFICATION.put("measuredPageFreeSpace", NOT_STATEMENT_STATE);
  }

  @Test
  void everyFieldOfTheTransactionContextIsClassified() {
    final TreeSet<String> unclassified = new TreeSet<>();
    final TreeSet<String> existing = new TreeSet<>();

    for (final Field field : TransactionContext.class.getDeclaredFields()) {
      if (Modifier.isStatic(field.getModifiers()) || field.isSynthetic() || isScalar(field.getType()))
        continue;
      existing.add(field.getName());
      if (!CLASSIFICATION.containsKey(field.getName()))
        unclassified.add(field.getName() + " (" + field.getType().getSimpleName() + ")");
    }

    assertThat(unclassified).as("fields of TransactionContext that hold state and that a failed statement is not told how to put back "
        + "(add them to StatementSavepoint, or classify them here with the reason)").isEmpty();
    assertThat(CLASSIFICATION.keySet()).as("fields classified here that TransactionContext does not have any more").isSubsetOf(existing);
  }

  private static boolean isScalar(final Class<?> type) {
    return type.isPrimitive() || type.isEnum() || type == String.class || type == Boolean.class || type == Integer.class
        || type == Long.class || Number.class.isAssignableFrom(type);
  }

  /*
   * Issue #12123: a follower commit refused because a replicated apply wrote the page of a vertex it links to said the vertex "was
   * deleted by a concurrent transaction" although nothing deleted it. Each cause of the refusal has its own wording; the exception and
   * its retry are unchanged (the commit paths are covered by {@code ReplicatedApplyEdgeListHeadMergeTest} and
   * {@code EdgeListConcurrentCommitTest}).
   */
  private static final RID RID = new RID(1, 0);

  // Regression: #12123
  @Test
  void aDeletedVertexIsReportedAsDeleted() {
    assertThat(TransactionContext.vertexChangedSinceBeginMessage(RID, VertexChange.DELETED))
        .isEqualTo("Record #1:0 was deleted by a concurrent transaction. Please retry the operation");
  }

  // Regression: #12123
  @Test
  void aReplicatedPageWriteIsNotReportedAsADelete() {
    assertThat(TransactionContext.vertexChangedSinceBeginMessage(RID, VertexChange.PAGE_REPLICATED))
        .isEqualTo("The page of record #1:0 was written by a replicated transaction after this transaction began. Please retry the operation")
        .doesNotContain("deleted");
  }

  // Regression: #12123
  @Test
  void aDroppedBucketIsReportedAsDropped() {
    assertThat(TransactionContext.vertexChangedSinceBeginMessage(RID, VertexChange.BUCKET_DROPPED))
        .isEqualTo("The bucket of record #1:0 was dropped after this transaction began. Please retry the operation");
  }

  // Regression: #12123
  @Test
  void anUnchangedVertexHasNoRefusal() {
    assertThatThrownBy(() -> TransactionContext.vertexChangedSinceBeginMessage(RID, VertexChange.NONE))
        .isInstanceOf(IllegalArgumentException.class);
  }
}
