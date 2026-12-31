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
package com.arcadedb.index.fulltext;

import com.arcadedb.TestHelper;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.database.RID;
import com.arcadedb.exception.ConcurrentModificationException;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.index.Index;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.FullTextIndexMetadata;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * BM25 corpus counters of a FULL_TEXT index (document count and sum of the document lengths) kept in step with the committed
 * writes: they move only when a transaction commits, and by exactly the documents it adds or removes whatever the write shape
 * (null-valued documents, subtypes, retried and refused commits, the node that created the index) (issues #10051, #10184,
 * #12367). Each section below keeps the description of the issue it covers.
 */
class Bm25CorpusCountersCommitTest extends TestHelper {
  private static final int    DOCS             = 12;
  private static final int    BUCKETS          = 3;
  private static final String INDEX            = "Doc[content]";

  private FullTextIndexMetadata metadata(final String indexName) {
    return LSMTreeFullTextIndex.metadataOf(database.getSchema().getIndexByName(indexName));
  }

  // ===== Issue #10051 (#10018, after commit) =====
  // Issue #10051 (#10018): the BM25 corpus counters of a FULL_TEXT index were bumped at index time, before the transaction
  // committed, and nothing undid them. A rolled-back insert (a {@code ConcurrentModificationException} retry under write
  // contention is the everyday case) left {@code totalDocs} / {@code sumDocLength} inflated, which the next search then
  // noticed through the stale check and repaired with a whole-type scan on the query thread. The counters now move only
  // when the transaction commits.

  private void createAndFill() {
    database.transaction(() -> {
      database.command("sql", "CREATE DOCUMENT TYPE Doc BUCKETS " + BUCKETS);
      database.command("sql", "CREATE PROPERTY Doc.content STRING");
      database.command("sql", "CREATE INDEX ON Doc (content) FULL_TEXT METADATA {\"similarity\": \"BM25\"}");
    });
    database.transaction(() -> {
      for (int i = 0; i < DOCS; i++)
        database.command("sql", "INSERT INTO Doc SET content = 'alpha beta gamma'");
    });
  }

  /** The one metadata every bucket sub-index of the logical index shares. */
  private FullTextIndexMetadata sharedMetadata() {
    final TypeIndex typeIndex = (TypeIndex) database.getSchema().getIndexByName("Doc[content]");
    final Index first = typeIndex.getIndexesOnBuckets()[0];
    return ((LSMTreeFullTextIndex) first).getFullTextMetadata();
  }

  @Test
  @DisplayName("#10051 committed inserts move the counters")
  void committedInsertsMoveTheCounters() {
    createAndFill();
    assertThat(sharedMetadata().isCommitApplying()).as("nothing is left marked as being applied").isFalse();

    assertThat(sharedMetadata().getTotalDocs()).isEqualTo(DOCS);
    assertThat(sharedMetadata().getSumDocLength()).isEqualTo(DOCS * 3L);
  }

  @Test
  @DisplayName("#10051 rolled back inserts leave the counters untouched")
  void rolledBackInsertsLeaveTheCountersUntouched() {
    createAndFill();

    database.begin();
    for (int i = 0; i < 5; i++)
      database.command("sql", "INSERT INTO Doc SET content = 'alpha beta gamma delta'");
    database.rollback();

    assertThat(sharedMetadata().getTotalDocs()).isEqualTo(DOCS);
    assertThat(sharedMetadata().getSumDocLength()).isEqualTo(DOCS * 3L);
    assertThat(database.countType("Doc", false)).isEqualTo(DOCS);
  }

  @Test
  @DisplayName("#10051 rolled back deletes leave the counters untouched")
  void rolledBackDeletesLeaveTheCountersUntouched() {
    createAndFill();

    database.begin();
    database.command("sql", "DELETE FROM Doc LIMIT 4");
    database.rollback();

    assertThat(sharedMetadata().getTotalDocs()).isEqualTo(DOCS);
    assertThat(sharedMetadata().getSumDocLength()).isEqualTo(DOCS * 3L);
  }

  @Test
  @DisplayName("#10051 the counters do not move before the commit")
  void theCountersDoNotMoveBeforeTheCommit() {
    createAndFill();

    database.begin();
    database.command("sql", "INSERT INTO Doc SET content = 'alpha beta gamma delta epsilon'");
    assertThat(sharedMetadata().getTotalDocs()).isEqualTo(DOCS);
    assertThat(sharedMetadata().getSumDocLength()).isEqualTo(DOCS * 3L);
    database.commit();

    assertThat(sharedMetadata().getTotalDocs()).isEqualTo(DOCS + 1L);
    assertThat(sharedMetadata().getSumDocLength()).isEqualTo(DOCS * 3L + 5);
  }

  @Test
  @DisplayName("#10051 a committed delete moves the counters once the transaction commits")
  void aCommittedDeleteMovesTheCountersOnceTheTransactionCommits() {
    createAndFill();

    database.begin();
    database.command("sql", "DELETE FROM Doc LIMIT 2");
    assertThat(sharedMetadata().getTotalDocs()).isEqualTo(DOCS);
    database.commit();

    assertThat(sharedMetadata().getTotalDocs()).isEqualTo(DOCS - 2L);
    assertThat(sharedMetadata().getSumDocLength()).isEqualTo((DOCS - 2L) * 3L);
  }

  /** An update is a remove and an add inside one transaction: only their net effect may reach the counters, and only on commit. */
  @Test
  @DisplayName("#10051 an update nets out at commit")
  void anUpdateNetsOutAtCommit() {
    createAndFill();

    database.begin();
    database.command("sql", "UPDATE Doc SET content = 'alpha beta gamma delta epsilon zeta' LIMIT 1");
    assertThat(sharedMetadata().getTotalDocs()).isEqualTo(DOCS);
    assertThat(sharedMetadata().getSumDocLength()).isEqualTo(DOCS * 3L);
    database.commit();

    assertThat(sharedMetadata().getTotalDocs()).isEqualTo(DOCS);
    assertThat(sharedMetadata().getSumDocLength()).isEqualTo(DOCS * 3L + 3);
  }

  /** The stale check compares the type-wide live count with the counter: after a rollback they must agree, so nothing rescans. */
  @Test
  @DisplayName("#10051 a rolled back insert leaves nothing for the stale check to repair")
  void aRolledBackInsertLeavesNothingForTheStaleCheckToRepair() {
    createAndFill();

    database.begin();
    for (int i = 0; i < 4; i++)
      database.command("sql", "INSERT INTO Doc SET content = 'alpha beta gamma delta'");
    database.rollback();

    final FullTextIndexMetadata m = sharedMetadata();
    assertThat(m.getTotalDocs()).isEqualTo(database.countType("Doc", false));
    final long mutationsBefore = m.getMutations();

    database.query("sql", "SELECT FROM Doc WHERE SEARCH_INDEX('Doc[content]', 'alpha') = true").close();

    assertThat(m.getTotalDocs()).isEqualTo(DOCS);
    assertThat(m.getSumDocLength()).isEqualTo(DOCS * 3L);
    assertThat(m.getMutations()).isEqualTo(mutationsBefore);
  }

  /**
   * A search that has to rebuild cold counters inside a transaction that already holds uncommitted inserts scans them too
   * (a transaction reads its own writes): the commit must not add them a second time.
   */
  @Test
  @DisplayName("#10051 a cold counters scan inside the writing transaction does not double count")
  void aColdCountersScanInsideTheWritingTransactionDoesNotDoubleCount() {
    createAndFill();
    sharedMetadata().setCountersValid(false);

    database.begin();
    for (int i = 0; i < 3; i++)
      database.command("sql", "INSERT INTO Doc SET content = 'alpha beta gamma delta'");
    database.query("sql", "SELECT FROM Doc WHERE SEARCH_INDEX('Doc[content]', 'alpha') = true").close();
    database.commit();

    final long live = database.countType("Doc", false);
    assertThat(live).isEqualTo(DOCS + 3L);
    assertThat(sharedMetadata().getTotalDocs()).isEqualTo(live);
    assertThat(sharedMetadata().getSumDocLength()).isEqualTo(DOCS * 3L + 3 * 4L);
  }

  /**
   * The pending effect of the writing transaction is negative when it removed committed documents (the scan no longer sees
   * them), and mixed when it also inserted: what is subtracted from the scan must leave exactly the committed data, so the
   * commit lands the counters on the final state.
   */
  @Test
  @DisplayName("#10051 a cold counters scan inside atransaction that deleted and inserted counts the committed data once")
  void aColdCountersScanInsideATransactionThatDeletedAndInsertedCountsTheCommittedDataOnce() {
    createAndFill();
    sharedMetadata().setCountersValid(false);

    database.begin();
    database.command("sql", "DELETE FROM Doc LIMIT 2");
    for (int i = 0; i < 3; i++)
      database.command("sql", "INSERT INTO Doc SET content = 'alpha beta gamma delta'");
    database.query("sql", "SELECT FROM Doc WHERE SEARCH_INDEX('Doc[content]', 'alpha') = true").close();
    assertThat(sharedMetadata().getTotalDocs()).as("the scan described the committed data: %d documents", DOCS).isEqualTo(DOCS);
    assertThat(sharedMetadata().getSumDocLength()).isEqualTo(DOCS * 3L);
    database.commit();

    assertThat(database.countType("Doc", false)).isEqualTo(DOCS + 1L);
    assertThat(sharedMetadata().getTotalDocs()).isEqualTo(DOCS + 1L);
    // 2 documents of 3 tokens left, 3 of 4 tokens came in
    assertThat(sharedMetadata().getSumDocLength()).isEqualTo(DOCS * 3L - 2 * 3L + 3 * 4L);
  }

  /** A scan inside a transaction that only deleted: the pending effect is negative and is added back. */
  @Test
  @DisplayName("#10051 a cold counters scan inside atransaction that only deleted counts the committed data once")
  void aColdCountersScanInsideATransactionThatOnlyDeletedCountsTheCommittedDataOnce() {
    createAndFill();
    sharedMetadata().setCountersValid(false);

    database.begin();
    database.command("sql", "DELETE FROM Doc LIMIT 4");
    database.query("sql", "SELECT FROM Doc WHERE SEARCH_INDEX('Doc[content]', 'alpha') = true").close();
    assertThat(sharedMetadata().getTotalDocs()).isEqualTo(DOCS);
    database.commit();

    assertThat(sharedMetadata().getTotalDocs()).isEqualTo(DOCS - 4L);
    assertThat(sharedMetadata().getSumDocLength()).isEqualTo((DOCS - 4L) * 3L);
  }

  /**
   * A transaction whose WAL ships inside a schema entry carries no corpus deltas: it marks the counters of the indexes it wrote
   * as recomputed instead, and the schema entry's counters then reach the followers.
   */
  @Test
  @DisplayName("#10051 advancing the epochs marks exactly the indexes the transaction wrote")
  void advancingTheEpochsMarksExactlyTheIndexesTheTransactionWrote() {
    createAndFill();
    assertThat(sharedMetadata().getCountersEpoch()).isZero();

    database.begin();
    database.command("sql", "INSERT INTO Doc SET content = 'alpha beta'");
    final FullTextCorpusDeltas deltas = FullTextCorpusDeltas.peek(((DatabaseInternal) database).getTransaction());
    assertThat(deltas).isNotNull();
    deltas.advanceEpochs();
    database.commit();

    assertThat(sharedMetadata().getCountersEpoch()).isEqualTo(1L);
    assertThat(sharedMetadata().getTotalDocs()).isEqualTo(DOCS + 1L);
  }

  /**
   * A scan that overlaps a commit between making its pages visible and applying its delta reads documents the counters do not
   * hold yet, and would count them twice once the delta lands: it must not call its result exact, or the drift check is spent and
   * the error stays until the next explicit recompute. The commit marks itself, and the scan arms the check.
   */
  @Test
  @DisplayName("#10051 a scan overlapping acommit that is applying its delta is not called exact")
  void aScanOverlappingACommitThatIsApplyingItsDeltaIsNotCalledExact() {
    createAndFill();
    reopenDatabase();
    final FullTextIndexMetadata m = sharedMetadata();
    m.applyCorpusDelta(5, 20); // a drift, so the first search scans

    // The marker is held for the whole search here, so every scan the search runs (one per bucket index) overlaps it; a real
    // window lasts microseconds and only the first scan can meet it
    m.commitApplyStarted();
    try {
      database.query("sql", "SELECT FROM Doc WHERE SEARCH_INDEX('Doc[content]', 'alpha') = true").close();
    } finally {
      m.commitApplyFinished();
    }
    final long scansWhileApplying = m.getScans();
    assertThat(scansWhileApplying).isGreaterThanOrEqualTo(1L);
    assertThat(m.isStaleCheckDone()).as("the result was not exact: the check stays armed").isFalse();

    database.query("sql", "SELECT FROM Doc WHERE SEARCH_INDEX('Doc[content]', 'alpha') = true").close();
    assertThat(m.getScans()).as("with no commit in flight it rescans, even though the counts agree")
        .isGreaterThan(scansWhileApplying);
    assertThat(m.isStaleCheckDone()).isTrue();

    final long settled = m.getScans();
    database.query("sql", "SELECT FROM Doc WHERE SEARCH_INDEX('Doc[content]', 'alpha') = true").close();
    assertThat(m.getScans()).as("then it settles").isEqualTo(settled);
    assertThat(m.getTotalDocs()).isEqualTo(DOCS);
  }

  /** The same scan, but the transaction is then rolled back: the scan result must describe the committed data only. */
  @Test
  @DisplayName("#10051 a cold counters scan inside atransaction that rolls back describes the committed data")
  void aColdCountersScanInsideATransactionThatRollsBackDescribesTheCommittedData() {
    createAndFill();
    sharedMetadata().setCountersValid(false);

    database.begin();
    for (int i = 0; i < 3; i++)
      database.command("sql", "INSERT INTO Doc SET content = 'alpha beta gamma delta'");
    database.query("sql", "SELECT FROM Doc WHERE SEARCH_INDEX('Doc[content]', 'alpha') = true").close();
    database.rollback();

    assertThat(sharedMetadata().getTotalDocs()).isEqualTo(DOCS);
    assertThat(sharedMetadata().getSumDocLength()).isEqualTo(DOCS * 3L);
  }

  /**
   * A commit moves the counters but does not dirty the schema (that would rewrite schema.json after every commit), so the close
   * has to persist what the commits since the last schema save did: a restart then finds them exact and scans nothing.
   */
  @Test
  @DisplayName("#10051 the counters committed since the last schema save are persisted at close")
  void theCountersCommittedSinceTheLastSchemaSaveArePersistedAtClose() {
    createAndFill();
    assertThat(sharedMetadata().isCountersDirty()).as("dirty before close").isTrue();

    reopenDatabase();

    assertThat(sharedMetadata().isCountersValid()).isTrue();
    assertThat(sharedMetadata().getTotalDocs()).isEqualTo(DOCS);
    assertThat(sharedMetadata().getSumDocLength()).isEqualTo(DOCS * 3L);
    assertThat(sharedMetadata().getScans()).isZero();
  }

  /**
   * Serializing the counters for something that is not a write of the schema file (an export, a replication payload) must not
   * make the close believe they were saved.
   */
  @Test
  @DisplayName("#10051 serializing the schema without writing it does not lose the counters at close")
  void serializingTheSchemaWithoutWritingItDoesNotLoseTheCountersAtClose() {
    createAndFill();
    assertThat(sharedMetadata().isCountersDirty()).isTrue();

    database.getSchema().getEmbedded().toJSON();
    database.getSchema().getEmbedded().toJSON();

    assertThat(sharedMetadata().isCountersDirty()).as("an export saved nothing").isTrue();
    reopenDatabase();
    assertThat(sharedMetadata().getTotalDocs()).isEqualTo(DOCS);
    assertThat(sharedMetadata().getScans()).isZero();
  }

  /** The generation a write records as saved is the one read BEFORE it serialized: a change made while the file was written stays unsaved. */
  @Test
  @DisplayName("#10051 a change made while the schema was being written stays unsaved")
  void aChangeMadeWhileTheSchemaWasBeingWrittenStaysUnsaved() {
    createAndFill();
    final FullTextIndexMetadata m = sharedMetadata();

    final long readBeforeSerializing = m.getCountersGeneration();
    m.applyCorpusDelta(1, 3); // a commit lands while the file is being written
    m.markCountersSaved(readBeforeSerializing);

    assertThat(m.isCountersDirty()).as("the commit made during the write is not in the file").isTrue();

    m.markCountersSaved(m.getCountersGeneration());
    assertThat(m.isCountersDirty()).isFalse();
  }

  @Test
  @DisplayName("#10051 a completed schema write marks the counters saved unless they moved meanwhile")
  void aCompletedSchemaWriteMarksTheCountersSavedUnlessTheyMovedMeanwhile() {
    createAndFill();
    assertThat(sharedMetadata().isCountersDirty()).isTrue();

    database.getSchema().getEmbedded().saveConfiguration();
    assertThat(sharedMetadata().isCountersDirty()).isFalse();

    sharedMetadata().applyCorpusDelta(1, 3);
    assertThat(sharedMetadata().isCountersDirty()).isTrue();
  }

  /**
   * The retry of a transaction that a ConcurrentModificationException refused runs its body again on the same context: what the
   * refused attempt accumulated must be gone, or the counters move twice.
   */
  @Test
  @DisplayName("#10051 a transaction retried after aconcurrent modification counts only the attempt that commits")
  void aTransactionRetriedAfterAConcurrentModificationCountsOnlyTheAttemptThatCommits() {
    createAndFill();
    final RID rid = database.iterateType("Doc", false).next().getIdentity();
    final AtomicInteger attempts = new AtomicInteger();

    database.transaction(() -> {
      final boolean firstAttempt = attempts.incrementAndGet() == 1;
      database.lookupByRID(rid, true).asDocument().modify().set("content", "alpha beta gamma delta").save();
      database.newDocument("Doc").set("content", "alpha beta").save();
      if (firstAttempt) {
        // another thread commits a change to the same record before this attempt does
        final Thread other = new Thread(() -> database.transaction(
            () -> database.lookupByRID(rid, true).asDocument().modify().set("content", "alpha").save()));
        other.start();
        try {
          other.join();
        } catch (final InterruptedException e) {
          Thread.currentThread().interrupt();
        }
      }
    }, false, 3);

    assertThat(attempts.get()).as("the first attempt was refused").isEqualTo(2);
    // 11 untouched documents of 3 tokens, the one that was rewritten to 4, and the one the committed attempt inserted (2)
    assertThat(sharedMetadata().getTotalDocs()).isEqualTo(DOCS + 1L);
    assertThat(sharedMetadata().getSumDocLength()).isEqualTo((DOCS - 1) * 3L + 4 + 2);
  }

  /**
   * A commit that the cluster-wide check refuses with a ConcurrentModificationException counts nothing, and the transaction that
   * won counts exactly its own effect: the commit-time index replay never goes through the counting code.
   */
  @Test
  @DisplayName("#10051 a commit refused with aconcurrent modification never counts its documents")
  void aCommitRefusedWithAConcurrentModificationNeverCountsItsDocuments() throws Exception {
    createAndFill();
    final long lengthBefore = sharedMetadata().getSumDocLength();

    database.begin();
    final MutableDocument doc = database.iterateType("Doc", false).next().asDocument().modify();
    doc.set("content", "alpha beta gamma delta epsilon zeta eta theta").save();
    final RID rid = doc.getIdentity();

    final AtomicReference<Throwable> failure = new AtomicReference<>();
    final Thread other = new Thread(() -> {
      try {
        database.transaction(() -> database.lookupByRID(rid, true).asDocument().modify().set("content", "alpha").save());
      } catch (final Throwable t) {
        failure.set(t);
      }
    });
    other.start();
    other.join(30_000L);
    assertThat(other.isAlive()).as("the concurrent transaction finished").isFalse();
    assertThat(failure.get()).isNull();

    assertThatThrownBy(database::commit).isInstanceOf(ConcurrentModificationException.class);
    if (database.isTransactionActive())
      database.rollback();

    // The winner shortened one document from 3 tokens to 1; the refused transaction (8 tokens) is nowhere in the counters
    assertThat(sharedMetadata().getTotalDocs()).isEqualTo(DOCS);
    assertThat(sharedMetadata().getSumDocLength()).isEqualTo(lengthBefore - 2);
  }

  // ===== Issue #10184 =====
  // Issue #10184 (#10130, #10131, #10133): the BM25 corpus counters drifted in ways the drift check could not see.
  // <ul>
  //   <li>#10131: a document whose only indexed property is null was counted with length 0 by the put and uncounted with length 1
  //   by the remove, so every insert+delete of such a document took one token off {@code sumDocLength} for good;</li>
  //   <li>#10130: the drift check compared the polymorphic counters with the type's own record count, so a full-text index on a
  //   type with subtypes rescanned the whole type and warned on the first search of every session;</li>
  //   <li>#10133: after a crash the persisted pair is the one of the last schema save, and the drift check only compares the
  //   document count, so a recovered workload that left the count unchanged kept the old {@code sumDocLength} forever.</li>
  // </ul>

  private void search(final String type, final String indexName) {
    database.query("sql", "SELECT FROM " + type + " WHERE SEARCH_INDEX('" + indexName + "', 'alpha') = true").close();
  }

  @Test
  @DisplayName("#10184 inserting and deleting anull valued document leaves the counters where they were")
  void insertingAndDeletingANullValuedDocumentLeavesTheCountersWhereTheyWere() {
    database.transaction(() -> {
      database.command("sql", "CREATE DOCUMENT TYPE Doc BUCKETS 2");
      database.command("sql", "CREATE PROPERTY Doc.content STRING");
      database.command("sql", "CREATE PROPERTY Doc.tag STRING");
      database.command("sql", "CREATE INDEX ON Doc (content) FULL_TEXT METADATA {\"similarity\": \"BM25\"}");
    });
    database.transaction(() -> {
      for (int i = 0; i < 5; i++)
        database.command("sql", "INSERT INTO Doc SET content = 'alpha beta gamma', tag = 't'");
    });
    assertThat(metadata("Doc[content]").getCountersPair()).containsExactly(5L, 15L);

    for (int i = 0; i < 4; i++) {
      database.transaction(() -> database.command("sql", "INSERT INTO Doc SET tag = 'nulltest'"));
      database.transaction(() -> database.command("sql", "DELETE FROM Doc WHERE tag = 'nulltest'"));
    }

    assertThat(metadata("Doc[content]").getCountersPair()).containsExactly(5L, 15L);
  }

  @Test
  @DisplayName("#10184 updating the indexed property from and to null keeps the counters exact")
  void updatingTheIndexedPropertyFromAndToNullKeepsTheCountersExact() {
    database.transaction(() -> {
      database.command("sql", "CREATE DOCUMENT TYPE Doc BUCKETS 2");
      database.command("sql", "CREATE PROPERTY Doc.content STRING");
      database.command("sql", "CREATE PROPERTY Doc.tag STRING");
      database.command("sql", "CREATE INDEX ON Doc (content) FULL_TEXT METADATA {\"similarity\": \"BM25\"}");
    });
    database.transaction(() -> database.command("sql", "INSERT INTO Doc SET content = 'alpha beta gamma', tag = 'a'"));
    database.transaction(() -> database.command("sql", "INSERT INTO Doc SET tag = 'b'"));
    assertThat(metadata("Doc[content]").getCountersPair()).containsExactly(2L, 3L);

    database.transaction(() -> database.command("sql", "UPDATE Doc SET content = 'alpha beta' WHERE tag = 'b'"));
    assertThat(metadata("Doc[content]").getCountersPair()).containsExactly(2L, 5L);

    database.transaction(() -> database.command("sql", "UPDATE Doc REMOVE content WHERE tag = 'a'"));
    assertThat(metadata("Doc[content]").getCountersPair()).containsExactly(2L, 2L);

    database.transaction(() -> database.command("sql", "DELETE FROM Doc"));
    assertThat(metadata("Doc[content]").getCountersPair()).containsExactly(0L, 0L);
  }

  @Test
  @DisplayName("#10184 a multi property index with anull property balances put and remove")
  void aMultiPropertyIndexWithANullPropertyBalancesPutAndRemove() {
    database.transaction(() -> {
      database.command("sql", "CREATE DOCUMENT TYPE Doc BUCKETS 2");
      database.command("sql", "CREATE PROPERTY Doc.title STRING");
      database.command("sql", "CREATE PROPERTY Doc.body STRING");
      database.command("sql", "CREATE INDEX ON Doc (title, body) FULL_TEXT METADATA {\"similarity\": \"BM25\"}");
    });
    database.transaction(() -> database.command("sql", "INSERT INTO Doc SET title = 'alpha beta', body = 'gamma'"));
    assertThat(metadata("Doc[title,body]").getCountersPair()).containsExactly(1L, 3L);

    for (int i = 0; i < 3; i++) {
      database.transaction(() -> database.command("sql", "INSERT INTO Doc SET title = 'delta'"));
      database.transaction(() -> database.command("sql", "INSERT INTO Doc SET body = 'epsilon zeta'"));
      database.transaction(() -> database.command("sql", "DELETE FROM Doc WHERE title = 'delta' OR body = 'epsilon zeta'"));
    }

    assertThat(metadata("Doc[title,body]").getCountersPair()).containsExactly(1L, 3L);
  }

  @Test
  @DisplayName("#10184 an index on atype with subtypes finds nothing to repair on afresh session")
  void anIndexOnATypeWithSubtypesFindsNothingToRepairOnAFreshSession() {
    database.transaction(() -> {
      database.command("sql", "CREATE DOCUMENT TYPE Parent BUCKETS 2");
      database.command("sql", "CREATE PROPERTY Parent.content STRING");
      database.command("sql", "CREATE INDEX ON Parent (content) FULL_TEXT METADATA {\"similarity\": \"BM25\"}");
      database.command("sql", "CREATE DOCUMENT TYPE Child EXTENDS Parent BUCKETS 2");
    });
    database.transaction(() -> {
      for (int i = 0; i < 4; i++)
        database.command("sql", "INSERT INTO Parent SET content = 'alpha beta gamma'");
      for (int i = 0; i < 6; i++)
        database.command("sql", "INSERT INTO Child SET content = 'alpha beta gamma'");
    });

    for (int session = 0; session < 2; session++) {
      reopenDatabase();
      search("Parent", "Parent[content]");

      assertThat(metadata("Parent[content]").isStaleCheckDone()).isTrue();
      // The counters were exact: the drift check found nothing to repair and scanned nothing
      assertThat(metadata("Parent[content]").getScans()).isZero();
      assertThat(metadata("Parent[content]").getCountersPair()).containsExactly(10L, 30L);
    }
  }

  @Test
  @DisplayName("#10184 a real drift on atype with subtypes is still repaired")
  void aRealDriftOnATypeWithSubtypesIsStillRepaired() {
    database.transaction(() -> {
      database.command("sql", "CREATE DOCUMENT TYPE Parent BUCKETS 2");
      database.command("sql", "CREATE PROPERTY Parent.content STRING");
      database.command("sql", "CREATE INDEX ON Parent (content) FULL_TEXT METADATA {\"similarity\": \"BM25\"}");
      database.command("sql", "CREATE DOCUMENT TYPE Child EXTENDS Parent BUCKETS 2");
    });
    database.transaction(() -> {
      for (int i = 0; i < 4; i++)
        database.command("sql", "INSERT INTO Parent SET content = 'alpha beta gamma'");
      for (int i = 0; i < 6; i++)
        database.command("sql", "INSERT INTO Child SET content = 'alpha beta gamma'");
    });
    metadata("Parent[content]").applyCorpusDelta(3, 20);
    ((DatabaseInternal) database).getSchema().getEmbedded().saveConfiguration();

    reopenDatabase();
    search("Parent", "Parent[content]");

    assertThat(metadata("Parent[content]").getScans()).isEqualTo(1L);
    assertThat(metadata("Parent[content]").getCountersPair()).containsExactly(10L, 30L);
  }

  /** The invariant behind all of the above: whatever the workload, the incremental counters are what a fresh rescan finds. */
  @Test
  @DisplayName("#10184 after amixed workload the counters are what arescan finds")
  void afterAMixedWorkloadTheCountersAreWhatARescanFinds() {
    database.transaction(() -> {
      database.command("sql", "CREATE DOCUMENT TYPE Parent BUCKETS 2");
      database.command("sql", "CREATE PROPERTY Parent.content STRING");
      database.command("sql", "CREATE PROPERTY Parent.tag STRING");
      database.command("sql", "CREATE INDEX ON Parent (content) FULL_TEXT METADATA {\"similarity\": \"BM25\"}");
      database.command("sql", "CREATE DOCUMENT TYPE Child EXTENDS Parent BUCKETS 2");
    });
    database.transaction(() -> {
      for (int i = 0; i < 6; i++) {
        database.command("sql", "INSERT INTO Parent SET content = 'alpha beta gamma', tag = 'p" + i + "'");
        database.command("sql", "INSERT INTO Child SET content = 'alpha delta', tag = 'c" + i + "'");
        database.command("sql", "INSERT INTO Parent SET tag = 'pn" + i + "'");
        database.command("sql", "INSERT INTO Child SET tag = 'cn" + i + "'");
      }
    });
    database.transaction(() -> {
      database.command("sql", "UPDATE Parent SET content = 'one two three four' WHERE tag = 'pn1'");
      database.command("sql", "UPDATE Child SET content = 'five' WHERE tag = 'cn2'");
      database.command("sql", "UPDATE Parent REMOVE content WHERE tag = 'p3'");
      database.command("sql", "UPDATE Child REMOVE content WHERE tag = 'c4'");
      database.command("sql", "DELETE FROM Parent WHERE tag IN ['p0', 'pn0', 'c0', 'cn0', 'pn5', 'cn5']");
    });

    final FullTextIndexMetadata metadata = metadata("Parent[content]");
    final long[] incremental = metadata.getCountersPair();
    assertThat(incremental[0]).isEqualTo(database.countType("Parent", true));

    ((LSMTreeFullTextIndex) ((TypeIndex) database.getSchema().getIndexByName("Parent[content]")).getIndexesOnBuckets()[0]).recomputeBM25Counters();

    assertThat(metadata.getCountersPair()).containsExactly(incremental[0], incremental[1]);
  }

  @Test
  @DisplayName("#10184 after acrash the first search repairs alength drift the document count cannot show")
  void afterACrashTheFirstSearchRepairsALengthDriftTheDocumentCountCannotShow() {
    database.transaction(() -> {
      database.command("sql", "CREATE DOCUMENT TYPE Doc BUCKETS 2");
      database.command("sql", "CREATE PROPERTY Doc.content STRING");
      database.command("sql", "CREATE PROPERTY Doc.tag STRING");
      database.command("sql", "CREATE INDEX ON Doc (content) FULL_TEXT METADATA {\"similarity\": \"BM25\"}");
    });
    database.transaction(() -> {
      for (int i = 0; i < 10; i++)
        database.command("sql", "INSERT INTO Doc SET content = 'aa bb cc', tag = 'old'");
    });
    // A clean close persists {10, 30}
    reopenDatabase();
    assertThat(metadata("Doc[content]").getCountersPair()).containsExactly(10L, 30L);

    // Same number of documents, longer ones: only sumDocLength moves
    database.transaction(() -> {
      for (int i = 0; i < 5; i++)
        database.command("sql", "INSERT INTO Doc SET content = 'dd ee ff gg hh ii jj kk ll mm', tag = 'new'");
      database.command("sql", "DELETE FROM Doc WHERE tag = 'old' LIMIT 5");
    });
    assertThat(metadata("Doc[content]").getCountersPair()).containsExactly(10L, 65L);

    // Crash: the schema still holds the pair of the last save, the WAL holds the transaction
    ((DatabaseInternal) database).kill();
    database.close();
    database = factory.open();

    search("Doc", "Doc[content]");

    assertThat(database.countType("Doc", true)).isEqualTo(10L);
    assertThat(metadata("Doc[content]").getCountersPair()).containsExactly(10L, 65L);
    assertThat(metadata("Doc[content]").getScans()).isEqualTo(1L);
  }

  /*
   * Issue #12367: the BM25 corpus counters of the leader of a cluster counted 40% more documents than the type held, while the
   * replicas counted exactly. The replicas load the index from the schema and check its counters against the live document count at
   * their first search, repairing a drift; the node that CREATED the index had that check consumed by the creation itself, so a drift
   * of its counters was never repaired. The creation now leaves the check armed.
   */
  private void createDocWithIndexes() {
    database.command("sql", "CREATE VERTEX TYPE Doc");
    database.command("sql", "CREATE PROPERTY Doc.content STRING");
    database.command("sql", "CREATE PROPERTY Doc.k INTEGER");
    database.command("sql", "CREATE INDEX ON Doc (k) UNIQUE_HASH NULL_STRATEGY SKIP");
    database.command("sql", "CREATE INDEX ON Doc (content) FULL_TEXT METADATA {\"similarity\": \"BM25\"}");
  }

  private FullTextIndexMetadata metadataCreator() {
    return LSMTreeFullTextIndex.metadataOf(database.getSchema().getIndexByName(INDEX));
  }

  private long live() {
    return database.countType("Doc", true);
  }

  private void searchCreator() {
    try (final ResultSet rs = database.query("sql", "SELECT FROM Doc WHERE SEARCH_INDEX('" + INDEX + "', 'alpha') = true")) {
      rs.stream().count();
    }
  }

  // Regression: #12367
  @Test
  void theNodeThatCreatedTheIndexChecksItsCountersAtItsFirstSearch() {
    createDocWithIndexes();
    assertThat(metadataCreator().isStaleCheckDone()).as("the creation leaves the check armed").isFalse();

    database.transaction(() -> {
      for (int i = 0; i < 10; i++)
        database.newVertex("Doc").set("k", i).set("content", "alpha beta " + i).save();
    });
    assertThat(metadataCreator().getTotalDocs()).isEqualTo(10L);

    // a drift of the counters, by whatever cause: before the fix the creating node kept it for the rest of its session
    metadataCreator().applyCorpusDelta(7L, 70L);
    assertThat(metadataCreator().getTotalDocs()).isEqualTo(17L);

    searchCreator();
    assertThat(metadataCreator().getTotalDocs()).as("the first search repairs the drift").isEqualTo(10L);
    assertThat(metadataCreator().isStaleCheckDone()).isTrue();
  }

  // Regression: #12367
  /** Every write shape moves the counters by exactly the documents it adds or removes. */
  @Test
  @Timeout(120) // a hang detector for the writer threads joined below, not a latency bound
  void everyWriteShapeKeepsTheCountersOnTheLiveCount() throws Exception {
    createDocWithIndexes();
    final List<String> drifts = new ArrayList<>();

    database.transaction(() -> {
      final MutableVertex d = database.newVertex("Doc").set("content", "alpha beta gamma").save();
      d.set("other", 1).save();
    });
    check("insert, then update of another property in the same transaction", drifts);

    database.transaction(() -> {
      final MutableVertex d = database.newVertex("Doc").set("content", "alpha beta gamma").save();
      d.set("content", "delta epsilon").save();
    });
    check("insert, then update of the text in the same transaction", drifts);

    database.transaction(() -> {
      database.command("sql", "INSERT INTO Doc SET k = 3, content = 'one two'");
      database.command("sql", "UPDATE Doc SET emb = [1,2,3] WHERE k = 3");
    });
    check("SQL insert and update in the same transaction", drifts);

    database.transaction(() -> database.command("sql", "INSERT INTO Doc SET k = 4, content = 'three four'"));
    database.transaction(() -> database.command("sql", "UPDATE Doc SET emb = [1,2,3] WHERE k = 4"));
    database.transaction(() -> database.command("sql", "UPDATE Doc SET content = 'five six' WHERE k = 4"));
    check("insert and updates in separate transactions", drifts);

    database.transaction(() -> database.command("sql", "UPDATE Doc SET content = 'up sert', k = 5 UPSERT WHERE k = 5"));
    database.transaction(() -> database.command("sql", "UPDATE Doc SET content = 'up sert again' UPSERT WHERE k = 5"));
    check("UPSERT twice", drifts);

    final String merge = "MERGE (n:Doc {k: 6}) ON CREATE SET n.content = 'merge one' ON MATCH SET n.content = 'merge two'";
    database.transaction(() -> database.command("opencypher", merge));
    database.transaction(() -> database.command("opencypher", merge));
    check("openCypher MERGE twice", drifts);

    database.transaction(() -> {
      final MutableVertex d = database.newVertex("Doc").set("k", 7).save();
      d.set("content", "late text").save();
    });
    check("insert without the text, then set the text in the same transaction", drifts);

    database.transaction(() -> database.command("opencypher", "CREATE (n:Doc {k: 8, content: 'cypher create'}) SET n.emb = [1,2]"));
    check("openCypher CREATE then SET", drifts);

    database.transaction(() -> database.command("sql", "DELETE FROM Doc WHERE k = 8"));
    check("delete", drifts);

    // concurrent writers whose conflicts are retried
    final AtomicInteger failures = new AtomicInteger();
    final Thread[] threads = new Thread[6];
    for (int t = 0; t < threads.length; t++) {
      final int thread = t;
      threads[t] = new Thread(() -> {
        for (int i = 0; i < 200; i++) {
          final int n = i;
          try {
            database.transaction(() -> {
              final MutableVertex d = database.newVertex("Doc").set("content", "thread " + thread + " doc " + n + " text").save();
              d.set("emb", n).save();
            }, true, 10);
          } catch (final Exception e) {
            failures.incrementAndGet();
          }
        }
      });
      threads[t].start();
    }
    for (final Thread t : threads)
      t.join();
    check("concurrent insert and update with retried conflicts (" + failures.get() + " gave up)", drifts);

    assertThat(drifts).isEmpty();
  }

  private void check(final String shape, final List<String> drifts) {
    final long totalDocs = metadataCreator().getTotalDocs();
    final long live = live();
    if (totalDocs != live)
      drifts.add(shape + ": totalDocs=" + totalDocs + " live=" + live);
  }
}
