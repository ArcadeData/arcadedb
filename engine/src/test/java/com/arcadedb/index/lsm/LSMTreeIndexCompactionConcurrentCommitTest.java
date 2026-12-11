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
package com.arcadedb.index.lsm;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.TestHelper;
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.Document;
import com.arcadedb.database.RID;
import com.arcadedb.database.Record;
import com.arcadedb.database.TransactionContext;
import com.arcadedb.engine.ImmutablePage;
import com.arcadedb.engine.MutablePage;
import com.arcadedb.engine.PageId;
import com.arcadedb.exception.DuplicatedKeyException;
import com.arcadedb.index.IndexCursor;
import com.arcadedb.index.IndexInternal;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #12206: an LSM-tree compaction must not lose what a commit writes to the index while the compaction runs.
 * <p>
 * The compactor merges the pages of the mutable file up to the last SEALED one without any lock, and the swap that ends
 * it copies the pages after them into the new mutable file under the commit lock. A sealed page never changes again, so
 * nothing a commit writes can fall between the two. A mutable file holding no sealed page is the exception: the empty
 * first page a swap leaves behind plus the page it carried over, still open for writes. The compactor merged that page
 * too, without the lock, and the swap then copied nothing: whatever a commit wrote to it after the merge had read it
 * reached neither the compacted series nor the new mutable file, and the old file was dropped. Records inserted in that
 * window had no index entry (a UNIQUE index then accepted their key a second time) and deleted records kept theirs.
 * <p>
 * Each test holds the compactor right after it has written the merged series and before the swap, through
 * {@link LSMTreeIndexCompactor#setCompactionTestHook}, and commits an insert and a delete from another thread there.
 *
 * @author Shaun Patterson (shaunpatterson@gmail.com)
 */
class LSMTreeIndexCompactionConcurrentCommitTest extends TestHelper {
  private static final String TYPE_NAME = "Doc";
  private static final int    PAGE_SIZE = 2_048;
  private static final int    RECORDS   = 300;

  @BeforeEach
  void noBackgroundCompaction() {
    database.getConfiguration().setValue(GlobalConfiguration.INDEX_COMPACTION_MIN_PAGES_SCHEDULE, 0);
  }

  @AfterEach
  void removeHook() {
    LSMTreeIndexCompactor.setCompactionTestHook(null);
  }

  @Test
  void commitOnTheOpenPageDuringAnIncrementalCompactionIsKept() throws Exception {
    final LSMTreeIndex index = createTypeAndIndex(Schema.INDEX_TYPE.LSM_TREE);
    insertKeys(0, RECORDS);
    compact(index);
    assertOnlyTheOpenPageHoldsEntries(index);

    final ConcurrentCommit commit = new ConcurrentCommit("late", key(7));
    LSMTreeIndexCompactor.setCompactionTestHook(commit::runWhileTheCompactionWaits);
    compact(index);
    commit.awaitEnd();

    assertCommitKept(commit, RECORDS);
  }

  @Test
  void commitOnTheOpenPageDuringAFullCompactionIsKept() throws Exception {
    database.getConfiguration().setValue(GlobalConfiguration.INDEX_COMPACTION_FULL_SERIES, 1);
    final LSMTreeIndex index = createTypeAndIndex(Schema.INDEX_TYPE.LSM_TREE);
    insertKeys(0, RECORDS);
    compact(index);
    assertOnlyTheOpenPageHoldsEntries(index);

    final ConcurrentCommit commit = new ConcurrentCommit("late", key(7));
    LSMTreeIndexCompactor.setCompactionTestHook(commit::runWhileTheCompactionWaits);
    compact(index); // a compacted sub-index exists and the threshold is 1: this round is a full one
    commit.awaitEnd();

    assertThat(index.getMutableIndex().getSubIndex().getSeriesCount()).as("the full compaction ran").isEqualTo(1);
    assertCommitKept(commit, RECORDS);
  }

  /**
   * The case the merge was right about: with a sealed page in the mutable file, only the pages up to it are merged and the open page
   * is copied by the swap, so a commit is neither held up nor lost.
   */
  @Test
  void commitOnTheOpenPageBesideASealedPageIsNotHeldUp() throws Exception {
    final LSMTreeIndex index = createTypeAndIndex(Schema.INDEX_TYPE.LSM_TREE);
    insertKeys(0, RECORDS);
    compact(index);
    insertKeys(RECORDS, 2 * RECORDS);
    assertThat(sealedPages(index)).as("the mutable file holds sealed pages").isPositive();

    final ConcurrentCommit commit = new ConcurrentCommit("late", key(7));
    LSMTreeIndexCompactor.setCompactionTestHook(commit::runWhileTheCompactionWaits);
    compact(index);
    commit.awaitEnd();

    assertThat(commit.committedBeforeTheSwap.get()).as("the commit ran while the compaction was held").isTrue();
    assertCommitKept(commit, 2 * RECORDS);
  }

  /** A full-text index is an LSM-tree index underneath and goes through the same compactor. */
  @Test
  void fullTextCommitOnTheOpenPageDuringACompactionIsKept() throws Exception {
    final LSMTreeIndex index = createTypeAndIndex(Schema.INDEX_TYPE.FULL_TEXT);
    insertKeys(0, RECORDS);
    compact(index);
    assertOnlyTheOpenPageHoldsEntries(index);

    final ConcurrentCommit commit = new ConcurrentCommit("latecomer", key(7));
    LSMTreeIndexCompactor.setCompactionTestHook(commit::runWhileTheCompactionWaits);
    compact(index);
    commit.awaitEnd();

    assertThat(commit.error.get()).isNull();
    assertThat(searchFullText("latecomer")).as("the word of the record committed during the compaction").hasSize(1);
    assertThat(searchFullText(key(7))).as("the word of the record deleted during the compaction").isEmpty();
    assertThat(searchFullText(key(8))).hasSize(1);
  }

  /** A compaction that fails while it holds the commit lock of the mutable file releases it: later commits are not held up. */
  @Test
  void aFailedCompactionReleasesTheCommitLock() throws Exception {
    database.getConfiguration().setValue(GlobalConfiguration.COMMIT_LOCK_TIMEOUT, 3_000L);
    final LSMTreeIndex index = createTypeAndIndex(Schema.INDEX_TYPE.LSM_TREE);
    insertKeys(0, RECORDS);
    compact(index);
    assertOnlyTheOpenPageHoldsEntries(index);

    LSMTreeIndexCompactor.setCompactionTestHook(compacted -> {
      throw new IllegalStateException("compaction failure injected by the test");
    });
    assertThat(index.scheduleCompaction()).isTrue();
    assertThatThrownBy(index::compact).isInstanceOf(RuntimeException.class);
    LSMTreeIndexCompactor.setCompactionTestHook(null);

    insertKeys(RECORDS, RECORDS + 1);
    assertIndexMatchesRecords(RECORDS + 1);
    assertThat(index.scheduleCompaction()).as("the index is available again").isTrue();
  }

  /** A commit holding the mutable file lock past COMMIT_LOCK_TIMEOUT makes the compaction give up and leave it to a later round. */
  @Test
  void aCompactionThatCannotTakeTheCommitLockGivesUpAndRetriesLater() throws Exception {
    database.getConfiguration().setValue(GlobalConfiguration.COMMIT_LOCK_TIMEOUT, 200L);
    final LSMTreeIndex index = createTypeAndIndex(Schema.INDEX_TYPE.LSM_TREE);
    insertKeys(0, RECORDS);
    compact(index);
    assertOnlyTheOpenPageHoldsEntries(index);

    final int fileId = index.getMutableIndex().getFileId();
    final DatabaseInternal db = (DatabaseInternal) database;
    final CountDownLatch locked = new CountDownLatch(1);
    final CountDownLatch release = new CountDownLatch(1);
    final AtomicReference<Throwable> holderError = new AtomicReference<>();
    final Thread holder = new Thread(() -> {
      final Thread self = Thread.currentThread();
      try {
        db.getTransactionManager().tryLockFile(fileId, 5_000L, self);
        locked.countDown();
        release.await();
      } catch (final Throwable e) {
        holderError.set(e);
      } finally {
        db.getTransactionManager().unlockFile(fileId, self);
        locked.countDown();
      }
    }, "issue-12206-lock-holder");
    holder.start();
    try {
      assertThat(locked.await(60, TimeUnit.SECONDS)).isTrue();
      assertThat(index.scheduleCompaction()).isTrue();
      assertThat(index.compact()).as("the compaction gave up on the lock").isFalse();
    } finally {
      release.countDown();
      holder.join(60_000);
    }
    assertThat(holderError.get()).isNull();

    assertIndexMatchesRecords(RECORDS);
    assertOnlyTheOpenPageHoldsEntries(index);
    assertThat(index.scheduleCompaction()).as("the index is available again").isTrue();
    assertThat(index.compact()).as("a later round compacts").isTrue();
    assertIndexMatchesRecords(RECORDS);
  }

  /**
   * Inserts a record with key {@code newKey} and deletes the record with key {@code deletedKey} from another thread, as soon as
   * the compaction has written its merged series and before it swaps the files in.
   */
  private class ConcurrentCommit {
    private final String                     newKey;
    private final String                     deletedKey;
    private final AtomicReference<Throwable> error                  = new AtomicReference<>();
    private final AtomicBoolean              committed              = new AtomicBoolean();
    private final AtomicBoolean              committedBeforeTheSwap = new AtomicBoolean();
    private final AtomicReference<RID>       insertedRid            = new AtomicReference<>();
    private final RID                        deletedRid;
    private       Thread                     writer;

    ConcurrentCommit(final String newKey, final String deletedKey) {
      this.newKey = newKey;
      this.deletedKey = deletedKey;
      this.deletedRid = findRecord(deletedKey);
    }

    void runWhileTheCompactionWaits(final LSMTreeIndexCompacted ignored) {
      if (writer != null)
        return;

      writer = new Thread(() -> {
        try {
          database.transaction(() -> {
            insertedRid.set(database.newDocument(TYPE_NAME).set("k", newKey).save().getIdentity());
            database.deleteRecord(deletedRid.getRecord());
          });
          committed.set(true);
        } catch (final Throwable e) {
          error.set(e);
        }
      }, "issue-12206-writer");
      writer.start();

      // The commit either completes here, or waits for the lock the compaction holds on the file it writes to and
      // completes once the swap has released it
      Awaitility.await().atMost(Duration.ofSeconds(60)).pollInterval(Duration.ofMillis(5))
          .until(() -> committed.get() || error.get() != null || waitsForAFileLock(writer));
      committedBeforeTheSwap.set(committed.get());
    }

    void awaitEnd() throws InterruptedException {
      assertThat(writer).as("the compaction reached the point before its swap").isNotNull();
      writer.join(60_000);
      assertThat(writer.isAlive()).isFalse();
    }
  }

  private void assertCommitKept(final ConcurrentCommit commit, final int recordsBefore) {
    assertThat(commit.error.get()).isNull();
    assertThat(commit.committed.get()).isTrue();

    database.transaction(() -> {
      final TypeIndex typeIndex = typeIndex();
      assertThat(ridsOf(typeIndex.get(new Object[] { commit.newKey })))
          .as("the record inserted while the compaction ran").containsExactly(commit.insertedRid.get());
      assertThat(ridsOf(typeIndex.get(new Object[] { commit.deletedKey })))
          .as("the record deleted while the compaction ran").isEmpty();
    });

    assertIndexMatchesRecords(recordsBefore);

    assertThatThrownBy(() -> database.transaction(() -> database.newDocument(TYPE_NAME).set("k", commit.newKey).save()))
        .as("the UNIQUE index still refuses the key").isInstanceOf(DuplicatedKeyException.class);
  }

  /** Every record has exactly its entry in the index, and the index has no other entry. */
  private void assertIndexMatchesRecords(final int recordsBefore) {
    final Set<String> records = new HashSet<>();
    final Set<String> entries = new HashSet<>();
    database.transaction(() -> {
      for (final Iterator<Record> it = database.iterateType(TYPE_NAME, false); it.hasNext(); ) {
        final Document doc = (Document) it.next();
        records.add(doc.getString("k") + "|" + doc.getIdentity());
      }
      final IndexCursor cursor = typeIndex().iterator(true);
      while (cursor.hasNext()) {
        final RID rid = cursor.next().getIdentity();
        assertThat(entries.add(cursor.getKeys()[0] + "|" + rid)).as("the index returns %s once", rid).isTrue();
      }
    });
    assertThat(records).hasSize(recordsBefore);
    assertThat(entries).isEqualTo(records);
  }

  private void assertOnlyTheOpenPageHoldsEntries(final LSMTreeIndex index) throws IOException {
    final LSMTreeIndexMutable mutable = index.getMutableIndex();
    assertThat(mutable.getTotalPages()).as("the empty first page of the swap and the open page it carried over").isEqualTo(2);
    assertThat(sealedPages(index)).as("no page of the mutable file is sealed").isZero();
  }

  private int sealedPages(final LSMTreeIndex index) throws IOException {
    final LSMTreeIndexMutable mutable = index.getMutableIndex();
    final DatabaseInternal db = (DatabaseInternal) database;
    int sealed = 0;
    for (int p = 0; p < mutable.getTotalPages(); ++p) {
      final ImmutablePage page = db.getPageManager()
          .getImmutablePage(new PageId(db, mutable.getFileId(), p), mutable.getPageSize(), false, false);
      if (!mutable.isMutable(page))
        ++sealed;
    }
    return sealed;
  }

  private static boolean waitsForAFileLock(final Thread thread) {
    final Thread.State state = thread.getState();
    if (state != Thread.State.WAITING && state != Thread.State.TIMED_WAITING)
      return false;
    for (final StackTraceElement frame : thread.getStackTrace())
      if (frame.getClassName().endsWith(".LockManager") && frame.getMethodName().equals("tryLock"))
        return true;
    return false;
  }

  private LSMTreeIndex createTypeAndIndex(final Schema.INDEX_TYPE indexType) {
    database.transaction(() -> {
      final DocumentType type = database.getSchema().buildDocumentType().withName(TYPE_NAME).withTotalBuckets(1).create();
      type.createProperty("k", String.class);
      database.getSchema().buildTypeIndex(TYPE_NAME, new String[] { "k" }).withType(indexType)
          .withUnique(indexType == Schema.INDEX_TYPE.LSM_TREE).withPageSize(PAGE_SIZE).create();
    });
    final IndexInternal bucketIndex = typeIndex().getIndexesOnBuckets()[0];
    return (LSMTreeIndex) ((LSMTreeIndexMutable) bucketIndex.getComponent()).getMainIndex();
  }

  private TypeIndex typeIndex() {
    return database.getSchema().getType(TYPE_NAME).getIndexesByProperties("k").getFirst();
  }

  private void insertKeys(final int fromInclusive, final int toExclusive) {
    database.transaction(() -> {
      for (int i = fromInclusive; i < toExclusive; ++i)
        database.newDocument(TYPE_NAME).set("k", key(i)).save();
    });
  }

  private RID findRecord(final String key) {
    final AtomicReference<RID> rid = new AtomicReference<>();
    database.transaction(() -> {
      try (final ResultSet rs = database.query("sql", "SELECT FROM " + TYPE_NAME + " WHERE k = ?", key)) {
        rid.set(rs.next().getIdentity().orElseThrow());
      }
    });
    return rid.get();
  }

  private Set<RID> searchFullText(final String word) {
    final Set<RID> found = new HashSet<>();
    database.transaction(() -> found.addAll(ridsOf(typeIndex().get(new Object[] { word }))));
    return found;
  }

  private static Set<RID> ridsOf(final IndexCursor cursor) {
    final Set<RID> rids = new HashSet<>();
    while (cursor.hasNext()) {
      final RID rid = cursor.next().getIdentity();
      assertThat(rids.add(rid)).as("the lookup returns %s once", rid).isTrue();
    }
    return rids;
  }

  private static String key(final int i) {
    return "k%05d".formatted(i);
  }

  private static void compact(final LSMTreeIndex index) throws Exception {
    assertThat(index.scheduleCompaction()).isTrue();
    assertThat(index.compact()).isTrue();
  }

  /*
   * Issue #13050: inside a {@code REPEATABLE_READ} transaction an index lookup answered NO entry for a key committed before the
   * transaction began and never touched since, once an INCREMENTAL compaction of the index overlapped the transaction.
   * <p>
   * The compacted file keeps its series and appends a new one per incremental round, publishing it by rewriting its header page
   * (page 0), while the swap puts in a NEW, empty mutable file. The transaction had pinned the header it first read, which names
   * the series of the earlier round only, and read the new mutable file afterwards: the two never coexisted, and the entries moved
   * by the round (living in the new series alone) were visible in neither. The same stale header fed the uniqueness check, so a
   * duplicate of a key the transaction could not see was accepted.
   */
  private static final String REPEATABLE_READ_TYPE_NAME    = "T";

  private static final int    FIRST_ROUND  = 500;

  private static final int    SECOND_ROUND = 300;

  private static final int[]  PINNING_KEYS = { 3, 77, 150, 260, 410 };

  // Regression: #13050
  @Test
  void aPointLookupFindsEveryCommittedKeyAfterAnIncrementalCompaction() {
    final TypeIndex index = createTypeAndFirstCompaction();

    database.begin(Database.TRANSACTION_ISOLATION_LEVEL.REPEATABLE_READ);
    try {
      pinThePagesOfTheIndex(index);
      compactFromAnotherThread(index);

      assertThat(missingKeys(index, 0, FIRST_ROUND + SECOND_ROUND)).as("keys the transaction cannot find").isEmpty();
    } finally {
      database.rollback();
    }
  }

  // Regression: #13050
  @Test
  void aSqlEqualityFindsTheRecordAfterAnIncrementalCompaction() {
    final TypeIndex index = createTypeAndFirstCompaction();

    database.begin(Database.TRANSACTION_ISOLATION_LEVEL.REPEATABLE_READ);
    try {
      pinThePagesOfTheIndex(index);
      compactFromAnotherThread(index);

      // the keys of the last page of the first round are the ones the stale header hid
      for (int k = FIRST_ROUND - 34; k < FIRST_ROUND; ++k) {
        try (final ResultSet result = database.query("sql", "select from " + REPEATABLE_READ_TYPE_NAME + " where k = ?", k)) {
          assertThat(result.stream().count()).as("rows with k = " + k).isEqualTo(1);
        }
      }
    } finally {
      database.rollback();
    }
  }

  // Regression: #13050
  @Test
  void anOrderedScanAndARangeSeeEveryCommittedKeyAfterAnIncrementalCompaction() {
    final TypeIndex index = createTypeAndFirstCompaction();

    database.begin(Database.TRANSACTION_ISOLATION_LEVEL.REPEATABLE_READ);
    try {
      pinThePagesOfTheIndex(index);
      compactFromAnotherThread(index);

      assertThat(count(index.iterator(true))).as("entries of the ascending scan").isEqualTo(FIRST_ROUND + SECOND_ROUND);
      assertThat(count(index.iterator(false))).as("entries of the descending scan").isEqualTo(FIRST_ROUND + SECOND_ROUND);
      assertThat(count(index.range(true, new Object[] { 0 }, true, new Object[] { FIRST_ROUND - 1 }, true))).as(
          "entries of the range over the keys the first round moved").isEqualTo(FIRST_ROUND);
    } finally {
      database.rollback();
    }
  }

  // Regression: #13050
  @Test
  void aScanThatPinnedTheHeaderDoesNotHideTheSeriesOfALaterCompaction() {
    final TypeIndex index = createTypeAndFirstCompaction();

    database.begin(Database.TRANSACTION_ISOLATION_LEVEL.REPEATABLE_READ);
    try {
      // the first read of the index is a scan, which reads the header of the compacted file as well
      assertThat(count(index.iterator(true))).isEqualTo(FIRST_ROUND + SECOND_ROUND);
      compactFromAnotherThread(index);

      assertThat(missingKeys(index, 0, FIRST_ROUND + SECOND_ROUND)).as("keys the transaction cannot find").isEmpty();
      assertThat(count(index.iterator(true))).as("entries of the scan after the compaction").isEqualTo(FIRST_ROUND + SECOND_ROUND);
    } finally {
      database.rollback();
    }
  }

  // Regression: #13050
  @Test
  void everyCompactionRoundOfALongTransactionIsFollowed() {
    final TypeIndex index = createTypeAndFirstCompaction();

    database.begin(Database.TRANSACTION_ISOLATION_LEVEL.REPEATABLE_READ);
    try {
      pinThePagesOfTheIndex(index);

      int total = FIRST_ROUND + SECOND_ROUND;
      for (int round = 0; round < 3; ++round) {
        compactFromAnotherThread(index);
        assertThat(missingKeys(index, 0, total)).as("keys the transaction cannot find after round " + round).isEmpty();

        // a commit of another thread between two rounds puts entries in the mutable file, which the next round moves
        final int from = total;
        final Thread writer = new Thread(() -> insert(from, 120));
        run(writer);
        total += 120;
      }
    } finally {
      database.rollback();
    }
  }

  // Regression: #13050
  @Test
  void aDuplicateOfAKeyTheCompactionMovedIsRefusedUnderRepeatableRead() {
    final TypeIndex index = createTypeAndFirstCompaction();

    database.begin(Database.TRANSACTION_ISOLATION_LEVEL.REPEATABLE_READ);
    try {
      pinThePagesOfTheIndex(index);
      compactFromAnotherThread(index);

      assertThatThrownBy(() -> {
        database.newDocument(REPEATABLE_READ_TYPE_NAME).set("k", FIRST_ROUND - 20).save();
        database.commit();
      }).isInstanceOf(DuplicatedKeyException.class);
    } finally {
      if (database.isTransactionActive())
        database.rollback();
    }

    assertThat(database.countType(REPEATABLE_READ_TYPE_NAME, false)).as("records after the refused duplicate")
        .isEqualTo(FIRST_ROUND + SECOND_ROUND);
  }

  // Regression: #13050
  @Test
  void aReadCommittedTransactionFindsEveryCommittedKeyAfterAnIncrementalCompaction() {
    final TypeIndex index = createTypeAndFirstCompaction();

    database.begin(Database.TRANSACTION_ISOLATION_LEVEL.READ_COMMITTED);
    try {
      pinThePagesOfTheIndex(index);
      compactFromAnotherThread(index);

      assertThat(missingKeys(index, 0, FIRST_ROUND + SECOND_ROUND)).as("keys the transaction cannot find").isEmpty();
    } finally {
      database.rollback();
    }
  }

  // Regression: #13050
  @Test
  void aFullCompactionDoesNotHideTheKeysFromARepeatableReadTransaction() {
    GlobalConfiguration.INDEX_COMPACTION_FULL_SERIES.setValue(1);
    final TypeIndex index = createTypeAndFirstCompaction();

    database.begin(Database.TRANSACTION_ISOLATION_LEVEL.REPEATABLE_READ);
    try {
      pinThePagesOfTheIndex(index);
      // any compaction that finds a compacted sub-index goes full here: it writes a NEW compacted file
      compactFromAnotherThread(index);

      assertThat(missingKeys(index, 0, FIRST_ROUND + SECOND_ROUND)).as("keys the transaction cannot find").isEmpty();
    } finally {
      database.rollback();
    }
  }

  // Regression: #13050
  @Test
  void aKeyReadBeforeTheCompactionAnswersTheSameAfterIt() {
    // only the header is read as committed: the pages of a published series never change and stay pinned, so what the
    // transaction reads again is what it read
    final TypeIndex index = createTypeAndFirstCompaction();

    database.begin(Database.TRANSACTION_ISOLATION_LEVEL.REPEATABLE_READ);
    try {
      final List<Object> before = new ArrayList<>();
      for (final int key : PINNING_KEYS)
        before.add(lookup(index, key));

      compactFromAnotherThread(index);

      final List<Object> after = new ArrayList<>();
      for (final int key : PINNING_KEYS)
        after.add(lookup(index, key));

      assertThat(after).isEqualTo(before);
    } finally {
      database.rollback();
    }
  }

  // Regression: #13050
  @Test
  void theHeaderPageIsReadAsCommittedAndNeverPinnedWhilePinnedPagesAreKept() throws Exception {
    final TypeIndex index = createTypeAndFirstCompaction();
    final LSMTreeIndexCompacted compacted = bucketIndex(index).getMutableIndex().getSubIndex();
    final PageId header = new PageId(database, compacted.getFileId(), 0);
    final int pageSize = compacted.getPageSize();

    database.begin(Database.TRANSACTION_ISOLATION_LEVEL.REPEATABLE_READ);
    try {
      final TransactionContext tx = ((DatabaseInternal) database).getTransaction();
      // getPage keeps the page it reads first for the rest of the transaction
      final long pinnedVersion = tx.getPage(header, pageSize).getVersion();
      assertThat(tx.getPageForAbsoluteReadsNeverPinned(header, pageSize).getVersion()).isEqualTo(pinnedVersion);

      // an incremental round rewrites the header to name its series
      compactFromAnotherThread(index);

      assertThat(tx.getPage(header, pageSize).getVersion()).as("version of the pinned header").isEqualTo(pinnedVersion);
      assertThat(tx.getPageForAbsoluteReadsNeverPinned(header, pageSize).getVersion()).as("version of the header read as committed")
          .isGreaterThan(pinnedVersion);
    } finally {
      database.rollback();
    }
  }

  // Regression: #13050
  @Test
  void aHeaderPageTheTransactionWroteIsReadAsItsOwn() throws Exception {
    final TypeIndex index = createTypeAndFirstCompaction();
    final LSMTreeIndexCompacted compacted = bucketIndex(index).getMutableIndex().getSubIndex();
    final int pageSize = compacted.getPageSize();
    final PageId header = new PageId(database, compacted.getFileId(), 0);
    final PageId appended = new PageId(database, compacted.getFileId(), compacted.getTotalPages());

    database.begin(Database.TRANSACTION_ISOLATION_LEVEL.REPEATABLE_READ);
    try {
      final TransactionContext tx = ((DatabaseInternal) database).getTransaction();

      final MutablePage modified = tx.getPageToModify(header, pageSize, false);
      assertThat(tx.getPageForAbsoluteReadsNeverPinned(header, pageSize)).as("a page the transaction modified").isSameAs(modified);

      final MutablePage created = tx.addPage(appended, pageSize);
      assertThat(tx.getPageForAbsoluteReadsNeverPinned(appended, pageSize)).as("a page the transaction created").isSameAs(created);
    } finally {
      database.rollback();
    }
  }

  private TypeIndex createTypeAndFirstCompaction() {
    final DocumentType type = database.getSchema().buildDocumentType().withName(REPEATABLE_READ_TYPE_NAME).withTotalBuckets(1).create();
    type.createProperty("k", Type.INTEGER);
    // a small page makes the entries of a round span many pages, so the first round leaves an open page behind for the mutable file
    database.getSchema().buildTypeIndex(REPEATABLE_READ_TYPE_NAME, new String[] { "k" }).withType(Schema.INDEX_TYPE.LSM_TREE).withUnique(true)
        .withPageSize(1_024).create();

    insert(0, FIRST_ROUND);

    final TypeIndex index = (TypeIndex) database.getSchema().getIndexByName(REPEATABLE_READ_TYPE_NAME + "[k]");
    compactRepeatableRead(index);
    assertThat(bucketIndex(index).getMutableIndex().getSubIndex()).as("the compacted file exists").isNotNull();

    insert(FIRST_ROUND, SECOND_ROUND);
    return index;
  }

  private void insert(final int from, final int count) {
    database.transaction(() -> {
      for (int k = from; k < from + count; ++k)
        database.newDocument(REPEATABLE_READ_TYPE_NAME).set("k", k).save();
    });
  }

  private static void compactRepeatableRead(final TypeIndex index) {
    try {
      assertThat(index.scheduleCompaction()).as("the compaction is scheduled").isTrue();
      assertThat(index.compact()).as("the compaction ran").isTrue();
    } catch (final Exception e) {
      throw new RuntimeException(e);
    }
  }

  /** The compaction runs on a thread of its own: it refuses to swap the files under a transaction of the calling thread. */
  private void compactFromAnotherThread(final TypeIndex index) {
    final AtomicReference<Throwable> failure = new AtomicReference<>();
    run(new Thread(() -> {
      try {
        compactRepeatableRead(index);
      } catch (final Throwable t) {
        failure.set(t);
      }
    }));
    assertThat(failure.get()).as("failure of the compaction").isNull();
  }

  private static void run(final Thread thread) {
    thread.start();
    try {
      thread.join();
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new RuntimeException(e);
    }
  }

  /** Reads keys of the first series, which pins the pages of the index the transaction goes on to read. */
  private static void pinThePagesOfTheIndex(final TypeIndex index) {
    for (final int key : PINNING_KEYS)
      assertThat(index.get(new Object[] { key }).hasNext()).as("key " + key).isTrue();
  }

  private static List<Integer> missingKeys(final TypeIndex index, final int from, final int to) {
    final List<Integer> missing = new ArrayList<>();
    for (int k = from; k < to; ++k)
      if (!index.get(new Object[] { k }).hasNext())
        missing.add(k);
    return missing;
  }

  private static Object lookup(final TypeIndex index, final int key) {
    final IndexCursor cursor = index.get(new Object[] { key });
    return cursor.hasNext() ? cursor.next().getIdentity() : null;
  }

  private static long count(final IndexCursor cursor) {
    long total = 0;
    // hasNext() of a scan is optimistic: what next() answers is the entry
    while (cursor.hasNext())
      if (cursor.next() != null)
        ++total;
    return total;
  }

  private static LSMTreeIndex bucketIndex(final TypeIndex index) {
    return (LSMTreeIndex) index.getIndexesOnBuckets()[0];
  }
}
