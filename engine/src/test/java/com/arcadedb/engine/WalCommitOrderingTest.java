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

import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.RID;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.LocalDatabase;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.database.TransactionContext;
import com.arcadedb.exception.ConcurrentModificationException;
import com.arcadedb.exception.TransactionException;
import com.arcadedb.schema.Type;
import com.arcadedb.utility.CallableNoReturn;
import com.arcadedb.utility.FileUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.lang.reflect.Field;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * #4936/#4937: the WAL append must be the commit's point of no return. Phase 2 used to append the
 * transaction to the WAL FIRST and validate the page versions after; a validation failure (reachable through
 * the late-joining-files hole, #4937) aborted the transaction while its record stayed in the WAL with no
 * abort marker - crash recovery then replayed the aborted transaction's other pages: partial application,
 * torn records, index entries pointing at data never committed.
 */
class WalCommitOrderingTest {

  private static final String DB_PATH = "target/databases/WalCommitOrderingTest";

  @AfterEach
  void cleanup() {
    final DatabaseFactory factory = new DatabaseFactory(DB_PATH);
    try {
      if (factory.exists())
        factory.open().drop();
    } catch (final Exception e) {
      // ignore: removed on disk below
    }
    factory.close();
    FileUtils.deleteRecursively(new File(DB_PATH));
  }


  @Test
  void failedValidationLeavesNoWalRecord() throws Exception {
    // #4936: phase 2 used to append the transaction to the WAL FIRST and validate the page versions after.
    // A validation failure (reachable through the late-joining-files hole, #4937) then aborted the
    // transaction while its record stayed in the WAL with no abort marker - crash recovery replayed the
    // aborted transaction's other pages: partial application, torn records. The WAL append must be the
    // point of no return: a failed validation leaves ZERO bytes in the WAL.
    final DatabaseFactory factory = new DatabaseFactory(DB_PATH);
    if (factory.exists())
      factory.open().drop();

    final DatabaseInternal db = (DatabaseInternal) factory.create();
    final PageId[] victimPageId = new PageId[1];
    try {
      db.getSchema().createDocumentType("Doc");
      db.transaction(() -> db.newDocument("Doc").set("v", "committed").save());

      // Phase 1 of a new update: locks taken, WAL buffer built, versions checked.
      db.begin();
      db.query("sql", "SELECT FROM Doc").next().getRecord().get().asDocument().modify().set("v", "doomed").save();
      final TransactionContext tx = (TransactionContext) db.getTransaction();
      final TransactionContext.TransactionPhase1 phase1 = tx.commit1stPhase(true);
      assertThat(phase1).isNotNull();

      // Inject a conflicting committed version for one of the transaction's pages, as a racing transaction
      // through the (now closed) lock-coverage hole would have: phase-2 validation MUST fail.
      final MutablePage victim = phase1.modifiedPages.getFirst();
      victimPageId[0] = victim.getPageId();
      final MutablePage conflicting = new MutablePage(victim.getPageId(), (int) victim.getPhysicalSize(),
          victim.getContent().array().clone(), (int) (victim.getVersion() + 1), victim.getContentSize());
      // putPageInReadCache is package-private (this test is in the same package): a conflicting cached
      // version makes the phase-2 version check (getMostRecentVersionOfPage) fail deterministically, exactly
      // as a racing committer through the closed lock-coverage hole would have.
      PageManager.INSTANCE.putPageInReadCache(new CachedPage(conflicting, false));

      final long walBytesBefore = totalWalBytes();
      assertThatThrownBy(() -> tx.commit2ndPhase(phase1)).isInstanceOf(ConcurrentModificationException.class);

      assertThat(totalWalBytes())
          .as("a transaction that failed validation must leave NO record in the WAL (#4936)")
          .isEqualTo(walBytesBefore);
    } finally {
      // Evict the injected conflicting page even when an assertion failed: PageManager.INSTANCE is
      // JVM-global, and a foreign cache entry must not bleed into other tests sharing this JVM.
      if (victimPageId[0] != null)
        PageManager.INSTANCE.removePageFromCache(victimPageId[0]);
      db.close();
      factory.close();
    }
  }

  @Test
  void explicitLockTransactionWithLateJoiningFileIsRejectedNotSilentlyRelocked() {
    // #4937 review: an explicit-lock transaction that touches a file it did NOT lock must fail with the
    // contract violation, not have its lock set silently expanded. An update is deferred: taking the record for it
    // only pins its page, and the write itself happens during phase-1 serialization (updateRecordNoLock, AFTER the
    // initial explicit-lock check), so the bucket of a type the transaction did not lock joins the page set late and
    // only the late-joiner block added by #4937 can catch it. (This test used an EXTERNAL property's paired bucket
    // until #9637 made a type or bucket lock cover that bucket too.)
    final DatabaseFactory factory = new DatabaseFactory(DB_PATH);
    if (factory.exists())
      factory.open().drop();

    final DatabaseInternal db = (DatabaseInternal) factory.create();
    try {
      db.getSchema().createDocumentType("Doc").createProperty("name", Type.STRING);
      db.getSchema().createDocumentType("Other").createProperty("name", Type.STRING);

      final RID[] rid = new RID[1];
      db.transaction(() -> {
        db.newDocument("Doc").set("name", "a").save();
        rid[0] = db.newDocument("Other").set("name", "b").save().getIdentity();
      });

      db.begin();
      // Lock ONLY the Doc type: the bucket of Other is NOT covered.
      db.getTransaction().lock().type("Doc").lock();

      // Update a record of Other: its bucket page is written during phase 1, so it joins the page set late.
      db.lookupByRID(rid[0], true).asDocument().modify().set("name", "c").save();

      assertThatThrownBy(db::commit)
          .as("an explicit-lock tx touching an unlocked late-joining bucket must be rejected (#4937 review)")
          .isInstanceOf(TransactionException.class)
          .hasMessage("Cannot commit transaction because not all the modified resources were locked: [Other_0]");
    } finally {
      if (db.getTransaction().isActive())
        db.rollback();
      db.close();
      factory.close();
    }
  }


  @Test
  void fencedDatabaseRefusesTheWalAppendAndNewOperations() {
    // #5053 review: a commit that fails AFTER its WAL append leaves a durable-but-unpublished record; the
    // live state and the WAL diverge. The database is fenced: no further transaction may cross the WAL
    // point of no return (it could claim the same page versions the orphaned record targets), and every new
    // operation fails loudly until a close/reopen runs recovery.
    final DatabaseFactory factory = new DatabaseFactory(DB_PATH);
    if (factory.exists())
      factory.open().drop();

    final DatabaseInternal db = (DatabaseInternal) factory.create();
    try {
      db.getSchema().createDocumentType("Doc");
      db.transaction(() -> db.newDocument("Doc").set("v", 1).save());

      // An in-flight transaction that already passed phase 1 when the fence lands:
      db.begin();
      db.query("sql", "SELECT FROM Doc").next().getRecord().get().asDocument().modify().set("v", 2).save();
      final TransactionContext tx = (TransactionContext) db.getTransaction();
      final TransactionContext.TransactionPhase1 phase1 = tx.commit1stPhase(true);
      assertThat(phase1).isNotNull();

      ((LocalDatabase) db).fenceForRecovery("test-injected post-WAL-append failure");

      final long walBytesBefore = totalWalBytes();
      // Either fence surface is correct: the operation choke point (checkDatabaseIsOpen, hit by the page
      // reads inside validateAndBumpVersions and wrapped by the commit) or the explicit pre-WAL-append
      // check (which guards callers whose reads never touch the choke point). What matters is the
      // invariant asserted below: nothing reached the WAL.
      assertThatThrownBy(() -> tx.commit2ndPhase(phase1))
          .as("a fenced database must refuse to cross the WAL point of no return")
          .isInstanceOf(TransactionException.class)
          .hasStackTraceContaining("fenced");
      assertThat(totalWalBytes())
          .as("the refused commit must leave NO record in the WAL").isEqualTo(walBytesBefore);

      // New operations are fenced too.
      assertThatThrownBy(() -> db.transaction(() -> db.newDocument("Doc").set("v", 3).save()))
          .hasMessageContaining("fenced");
    } finally {
      // close() must still complete on a fenced database (it is the recovery entry point).
      db.close();
      factory.close();
    }
  }


  @Test
  void publishFailureWithWalDisabledFencesAndKeepsTheIdentities() throws Exception {
    // #5053 review round 6 made this failure abort with a full rollback, on the grounds that with useWAL=false (the
    // supported bulk-load mode) there is no WAL record to replay. #10768: the failure injected here lands AFTER every page
    // of the transaction was published, so the rollback told the caller nothing happened over a record that was there,
    // and reset its identity, so a retry inserted it twice. Past the start of the publication the transaction is fenced
    // and released without touching the records the caller holds, as past the WAL append; the fence names that there is
    // no replay, and a reopen lifts it.
    final DatabaseFactory factory = new DatabaseFactory(DB_PATH);
    if (factory.exists())
      factory.open().drop();

    DatabaseInternal db = (DatabaseInternal) factory.create();
    try {
      db.getSchema().createDocumentType("Doc");

      db.begin();
      db.getTransaction().setUseWAL(false);
      final MutableDocument held = db.newDocument("Doc").set("v", 1);
      held.save();
      final TransactionContext tx = (TransactionContext) db.getTransaction();
      final TransactionContext.TransactionPhase1 phase1 = tx.commit1stPhase(true);
      assertThat(phase1.result).as("useWAL=false must build no WAL buffer").isNull();

      injectPostPublishFailure(tx);
      assertThatThrownBy(() -> tx.commit2ndPhase(phase1)).isInstanceOf(TransactionException.class);

      assertThat(((LocalDatabase) db).isFencedForRecovery())
          .as("a failure past the start of the publication fences, WAL or not (#10768)").isTrue();
      assertThat(held.getIdentity()).as("the published record keeps its identity: a retry must not insert it again").isNotNull();

      // A reopen lifts the fence, and the database keeps working.
      db.close();
      db = (DatabaseInternal) factory.open();
      final DatabaseInternal reopened = db;
      reopened.transaction(() -> reopened.newDocument("Doc").set("v", 2).save());
      assertThat(countByScan(reopened)).as("the published record of a txWAL=false commit must reach its file").isEqualTo(2);
      assertThat(reopened.countType("Doc", false)).as("the cached count must agree with the scan").isEqualTo(2);
    } finally {
      db.close();
      factory.close();
    }
  }

  /**
   * The test above, with the order that made it flaky pinned: the fence lands before the flush thread reaches the pages of the
   * failed publication. The flush dropped every page of a fenced database, on the grounds that recovery replays it from the WAL,
   * and with txWAL=false there is nothing to replay: the record whose identity the caller kept was gone after the reopen,
   * or not, depending on which of the two threads came first.
   */
  @Test
  void publishFailureWithWalDisabledKeepsItsPagesWhenTheFenceComesBeforeTheirFlush() throws Exception {
    final DatabaseFactory factory = new DatabaseFactory(DB_PATH);
    if (factory.exists())
      factory.open().drop();

    DatabaseInternal db = (DatabaseInternal) factory.create();
    try {
      db.getSchema().createDocumentType("Doc");

      db.begin();
      db.getTransaction().setUseWAL(false);
      db.newDocument("Doc").set("v", 1).save();
      final TransactionContext tx = (TransactionContext) db.getTransaction();
      final TransactionContext.TransactionPhase1 phase1 = tx.commit1stPhase(true);
      injectPostPublishFailure(tx);

      // suspended, the flush thread defers the published pages instead of writing them, so they are still queued when the
      // failure fences the database
      runWithPageFlushSuspended(db, () -> assertThatThrownBy(() -> tx.commit2ndPhase(phase1)).isInstanceOf(TransactionException.class));
      assertThat(((LocalDatabase) db).isFencedForRecovery()).isTrue();

      db.close();
      db = (DatabaseInternal) factory.open();
      assertThat(countByScan(db)).as("the published record of a txWAL=false commit must reach its file on a fenced database")
          .isEqualTo(1);
    } finally {
      db.close();
      factory.close();
    }
  }

  /**
   * The same drop with a transaction that SUCCEEDED: a txWAL=false commit whose pages were still waiting for their flush when an
   * unrelated failure fenced the database lost them at the close, although the commit had returned.
   */
  @Test
  void committedPagesWithWalDisabledSurviveAFenceThatLandsBeforeTheirFlush() throws Exception {
    final DatabaseFactory factory = new DatabaseFactory(DB_PATH);
    if (factory.exists())
      factory.open().drop();

    DatabaseInternal db = (DatabaseInternal) factory.create();
    try {
      db.getSchema().createDocumentType("Doc");

      final DatabaseInternal database = db;
      runWithPageFlushSuspended(db, () -> {
        database.begin();
        database.getTransaction().setUseWAL(false);
        for (int i = 0; i < 10; i++)
          database.newDocument("Doc").set("v", i).save();
        database.commit();
        ((LocalDatabase) database).fenceForRecovery("test: fenced while the pages of a txWAL=false commit wait for their flush");
      });

      db.close();
      db = (DatabaseInternal) factory.open();
      assertThat(countByScan(db)).as("a committed txWAL=false transaction must survive the close of a fenced database")
          .isEqualTo(10);
    } finally {
      db.close();
      factory.close();
    }
  }

  /**
   * Issue #16328: the fence lands while the flush is between its look at the state of the database and the write of the page. The
   * flush asked for the file manager through an accessor that refuses a fenced database, took the refusal for a failed write and
   * left the page to the recovery, which has no WAL record to replay it from.
   */
  @Test
  void committedPagesWithWalDisabledSurviveAFenceThatLandsDuringTheirFlush() throws Exception {
    final DatabaseFactory factory = new DatabaseFactory(DB_PATH);
    if (factory.exists())
      factory.open().drop();

    DatabaseInternal db = (DatabaseInternal) factory.create();
    try {
      db.getSchema().createDocumentType("Doc");

      final DatabaseInternal database = db;
      final int docFileId = db.getSchema().getType("Doc").getBuckets(false).getFirst().getFileId();
      final AtomicBoolean fencedDuringAFlush = new AtomicBoolean();
      try {
        runWithPageFlushSuspended(db, () -> {
          database.begin();
          database.getTransaction().setUseWAL(false);
          database.newDocument("Doc").set("v", 1).save();
          database.commit();
          PageManager.flushStateCheckedHookForTesting = pageId -> {
            // the page of the record, not the first one to come: the dictionary page has a WAL record to be replayed from
            if (pageId.getFileId() == docFileId && database.getName().equals(pageId.getDatabase().getName())
                && fencedDuringAFlush.compareAndSet(false, true))
              ((LocalDatabase) database).fenceForRecovery("test: fenced while the page of a txWAL=false commit is being flushed");
          };
        });
        // the page is written by the resume, or after it by the flush thread when that had not polled it yet
        assertThat(PageManager.INSTANCE.waitAllPagesOfDatabaseAreFlushed(db)).isTrue();
        assertThat(PageManager.INSTANCE.hasFailedFlushOf(db)).as("the fence must not fail the write of the page").isFalse();
      } finally {
        PageManager.flushStateCheckedHookForTesting = null;
      }
      assertThat(fencedDuringAFlush.get()).as("the fence must have landed during the flush of the page").isTrue();

      db.close();
      db = (DatabaseInternal) factory.open();
      assertThat(countByScan(db)).as("a committed txWAL=false transaction must survive a fence that lands during its flush")
          .isEqualTo(1);
    } finally {
      db.close();
      factory.close();
    }
  }

  @Test
  void publishFailureAfterRealWalAppendFencesThroughTheFinallyTrigger() throws Exception {
    // The counterpart, and the wiring test for the finally trigger itself: the same post-publish failure
    // WITH the WAL enabled reaches the fence through a real exception (no manual fenceForRecovery call) -
    // the transaction is durable in the WAL, so the database must fence until a reopen replays it.
    final DatabaseFactory factory = new DatabaseFactory(DB_PATH);
    if (factory.exists())
      factory.open().drop();

    final DatabaseInternal db = (DatabaseInternal) factory.create();
    try {
      db.getSchema().createDocumentType("Doc");

      db.begin();
      db.newDocument("Doc").set("v", 1).save();
      final TransactionContext tx = (TransactionContext) db.getTransaction();
      final TransactionContext.TransactionPhase1 phase1 = tx.commit1stPhase(true);
      assertThat(phase1.result).isNotNull();

      injectPostPublishFailure(tx);
      assertThatThrownBy(() -> tx.commit2ndPhase(phase1)).isInstanceOf(TransactionException.class);

      assertThat(((LocalDatabase) db).isFencedForRecovery())
          .as("a publish failure AFTER a real WAL append must fence: the tx is durable and only replay reconciles")
          .isTrue();
    } finally {
      db.close();
      factory.close();
    }
  }

  /**
   * Plants a bogus file id in the transaction's newPageCounters: commit2ndPhase resolves it via
   * Schema.getFileById AFTER publishPages, so the commit fails post-publish with a real exception flowing
   * through the real catch/finally - exactly the failure class the fence targets, without fault-injection
   * hooks.
   */
  private static void injectPostPublishFailure(final TransactionContext tx) throws Exception {
    final Field countersField = TransactionContext.class.getDeclaredField("newPageCounters");
    countersField.setAccessible(true);
    @SuppressWarnings("unchecked")
    final Map<Integer, Integer> counters = (Map<Integer, Integer>) countersField.get(tx);
    counters.put(9_999, 1);
  }

  @Test
  void remotelyCommittedRegimePreservesIdentitiesOnPreWalFailure() throws Exception {
    // #5064 (engine branch): when the HA layer marked the transaction remotely committed (quorum accepted
    // it) and the LOCAL apply then fails BEFORE the local WAL append, the finally must take the
    // reset()-without-rollback regime: the identities the cluster committed survive on the user-held
    // records (rollback would reset them to provisional and an application retry would insert duplicates),
    // and the database is NOT fenced (nothing local is durable; the Raft layer reconciles the pages).
    final DatabaseFactory factory = new DatabaseFactory(DB_PATH);
    if (factory.exists())
      factory.open().drop();

    final DatabaseInternal db = (DatabaseInternal) factory.create();
    final PageId[] victimPageId = new PageId[1];
    final PageId[] victim2PageId = new PageId[1];
    try {
      db.getSchema().createDocumentType("Doc");
      db.transaction(() -> db.newDocument("Doc").set("v", "committed").save());

      db.begin();
      final MutableDocument held = db.newDocument("Doc").set("v", "remote");
      held.save();
      final Object identityAtSave = held.getIdentity();
      assertThat(identityAtSave).isNotNull();

      final TransactionContext tx = (TransactionContext) db.getTransaction();
      final TransactionContext.TransactionPhase1 phase1 = tx.commit1stPhase(true);
      assertThat(phase1).isNotNull();

      // Simulate the HA layer: quorum committed, local phase 2 about to run.
      tx.setRemotelyCommitted(true);

      // Inject a conflicting committed version so validateAndBumpVersions fails PRE-WAL (same toolkit as
      // failedValidationLeavesNoWalRecord).
      final MutablePage victim = phase1.modifiedPages.getFirst();
      victimPageId[0] = victim.getPageId();
      final MutablePage conflicting = new MutablePage(victim.getPageId(), (int) victim.getPhysicalSize(),
          victim.getContent().array().clone(), (int) (victim.getVersion() + 1), victim.getContentSize());
      PageManager.INSTANCE.putPageInReadCache(new CachedPage(conflicting, false));

      assertThatThrownBy(() -> tx.commit2ndPhase(phase1)).isInstanceOf(ConcurrentModificationException.class);

      assertThat(held.getIdentity())
          .as("the remotely-committed regime must preserve the cluster-committed identity (#5064)")
          .isEqualTo(identityAtSave);
      assertThat(((LocalDatabase) db).isFencedForRecovery())
          .as("no fence: nothing local is durable, the Raft layer reconciles").isFalse();

      // The flag is single-transaction-scoped: a FRESH transaction failing the same way must roll back
      // normally (#4940) - the sticky-flag hazard the review caught.
      db.begin();
      // Deliberately the SAME reused base context object - the reviewer's sticky-flag hazard: only
      // begin()/reset() clearing the flag protects this second transaction.
      final MutableDocument held2 = db.newDocument("Doc").set("v", "local-only");
      held2.save();
      final TransactionContext tx2 = (TransactionContext) db.getTransaction();
      final TransactionContext.TransactionPhase1 phase2 = tx2.commit1stPhase(true);
      final MutablePage victim2 = phase2.modifiedPages.getFirst();
      victim2PageId[0] = victim2.getPageId();
      final MutablePage conflicting2 = new MutablePage(victim2.getPageId(), (int) victim2.getPhysicalSize(),
          victim2.getContent().array().clone(), (int) (victim2.getVersion() + 1), victim2.getContentSize());
      PageManager.INSTANCE.putPageInReadCache(new CachedPage(conflicting2, false));
      assertThatThrownBy(() -> tx2.commit2ndPhase(phase2)).isInstanceOf(ConcurrentModificationException.class);
      assertThat(held2.getIdentity())
          .as("a plain local failure on the SAME thread context must still roll back identities (#4940)")
          .isNull();
    } finally {
      if (victimPageId[0] != null)
        PageManager.INSTANCE.removePageFromCache(victimPageId[0]);
      if (victim2PageId[0] != null)
        // Both poisoned pages evicted (#5075 review): PageManager.INSTANCE is process-global.
        PageManager.INSTANCE.removePageFromCache(victim2PageId[0]);
      db.close();
      factory.close();
    }
  }

  /** Counted by a scan, not by countType(): the cached record count is persisted at close and would count a lost record. */
  private static long countByScan(final DatabaseInternal db) {
    final long[] count = { 0 };
    db.iterateType("Doc", false).forEachRemaining(r -> count[0]++);
    return count[0];
  }

  /**
   * Runs {@code body} with the page flush of the database suspended: the flush thread defers what is published meanwhile instead
   * of writing it. {@code suspendFlushAndExecute} logs and swallows what its callback throws, so a failure is carried out and
   * rethrown here.
   */
  private static void runWithPageFlushSuspended(final DatabaseInternal db, final CallableNoReturn body) throws Exception {
    final AtomicReference<Throwable> failure = new AtomicReference<>();
    final AtomicBoolean ran = new AtomicBoolean();
    db.getPageManager().suspendFlushAndExecute(db, () -> {
      try {
        body.call();
        ran.set(true);
      } catch (final Throwable e) {
        failure.set(e);
      }
    });
    if (failure.get() instanceof Error error)
      throw error;
    if (failure.get() instanceof Exception exception)
      throw exception;
    assertThat(ran.get()).as("the body run with the page flush suspended must have completed").isTrue();
  }

  private static long totalWalBytes() {
    long total = 0;
    final File[] walFiles = new File(DB_PATH).listFiles((d, n) -> n.endsWith(".wal"));
    if (walFiles != null)
      for (final File f : walFiles)
        total += f.length();
    return total;
  }
}
