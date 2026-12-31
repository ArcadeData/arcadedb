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
package com.arcadedb.schema;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.TestHelper;
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.LocalDatabase;
import com.arcadedb.database.async.DatabaseAsyncExecutorImpl;
import com.arcadedb.database.async.DatabaseAsyncTask;
import com.arcadedb.engine.Bucket;
import com.arcadedb.engine.LocalBucket;
import com.arcadedb.engine.PageManager;
import com.arcadedb.engine.PageManagerFlushThread;
import com.arcadedb.engine.TransactionManager;
import com.arcadedb.index.IndexInternal;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.index.lsm.LSMTreeIndex;
import com.arcadedb.index.lsm.LSMTreeIndexCompacted;
import com.arcadedb.log.DefaultLogger;
import com.arcadedb.log.LogManager;
import com.arcadedb.log.Logger;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.utility.FailPoints;
import com.arcadedb.utility.LockManager;
import org.awaitility.core.ConditionFactory;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.File;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.AccessDeniedException;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.time.Duration;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.Callable;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiPredicate;
import java.util.logging.Level;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

/**
 * The swap of an index compaction never overlaps a schema change of another thread (issue #14339): its save would be postponed by the
 * change, and a commit the change makes would land in a file the schema on disk does not name.
 */
class CompactionDuringSchemaChangeTest extends TestHelper {
  /** A hang detector, never a latency bound: every wait below ends on an event. */
  private static final Duration HANG       = Duration.ofSeconds(60);
  private static final int      RECORDS    = 800;
  /** Enough for ten pages in each bucket index: an automatic compaction is due. */
  private static final int      DUE        = 6_000;
  private static final int      PAGE_SIZE  = 2_048;
  private static final int      DIMENSIONS = 16;

  enum Change {PLAIN_FRAME, FRAME_WITH_DROP, BULK_CHANGE}

  @AfterEach
  void cleanUp() {
    FailPoints.disarmAll();
    CrashImages.deleteAll();
  }

  @ParameterizedTest
  @EnumSource(Change.class)
  void aCommitOfTheSchemaChangeIsInTheIndexTheSchemaOnDiskNames(final Change change) throws Exception {
    createIndexed("Doomed");
    createIndexed("Kept");
    database.transaction(() -> insert("Kept", 0, RECORDS));
    final TypeIndex kept = index("Kept[id]");
    final List<String> oldFiles = filesOf(kept);
    final AtomicReference<Path> image = new AtomicReference<>();

    during(change, () -> {
      final TreeSet<String> files = CrashImages.files(databasePath());

      assertThat(join(start(() -> kept.scheduleCompaction() && kept.compact()))).as("a compaction swapped").isFalse();

      assertThat(filesOf(kept)).isEqualTo(oldFiles);
      assertThat(CrashImages.files(databasePath())).as("files left by the round that gave up").isEqualTo(files);

      database.transaction(() -> insert("Kept", RECORDS, 1));
      image.set(CrashImages.now(database));
    });

    try (final DatabaseFactory imageFactory = new DatabaseFactory(image.get().toString()); final Database db = imageFactory.open()) {
      assertThat(db.countType("Kept", false)).isEqualTo(RECORDS + 1);
      assertThat(((TypeIndex) db.getSchema().getIndexByName("Kept[id]")).isValid()).isTrue();
      assertThat(db.lookupByKey("Kept", "id", RECORDS).hasNext()).as("the index finds the record").isTrue();
    }

    awaitCompacted(kept, oldFiles);
    assertThat(kept.countEntries()).isEqualTo(RECORDS + 1);
  }

  /** An Error thrown once the swap has the shared lock gives it back: a reader left holding it refuses every later schema change. */
  @Test
  void anErrorOnceTheSwapHasTheLockReleasesIt() {
    final LocalDatabase local = (LocalDatabase) ((DatabaseInternal) database).getEmbedded();
    FailPoints.arm(FailPoints.INDEX_SWAP_LOCKED, point -> {
      throw new AssertionError("injected at " + point);
    });
    assertThatThrownBy(local::tryLockForIndexSwap).isInstanceOf(AssertionError.class);
    FailPoints.disarmAll();

    assertThat(local.executeInWriteLock(() -> true)).as("the exclusive lock is free for this thread").isTrue();
    database.getSchema().createDocumentType("AfterTheError");
    assertThat(database.getSchema().existsType("AfterTheError")).isTrue();
  }

  /**
   * The round that gives up rolls the page count of the compacted file back. A data page of its series that the flush thread is still
   * writing once finishSeries wrote it again synchronously is no longer counted as pending, so the rollback did not wait for it, and its
   * write raised the count again: the next round published the pages of the one that gave up (CI failure of
   * {@link #aRoundThatGivesUpLeavesTheCompactedFileAsItWas}).
   */
  @Test
  void aPageOfTheRoundThatGivesUpWrittenLateDoesNotRaiseThePageCountAgain() throws Exception {
    createIndexed("Kept");
    database.getSchema().createDocumentType("Other");
    database.transaction(() -> insert("Kept", 0, RECORDS));
    final TypeIndex kept = index("Kept[id]");
    assertThat(kept.scheduleCompaction() && kept.compact()).isTrue();
    database.transaction(() -> insert("Kept", RECORDS, RECORDS));
    final LSMTreeIndex bucketIndex = (LSMTreeIndex) kept.getIndexesOnBuckets()[0];
    final String oldFile = bucketIndex.getMostRecentFileName();
    final LSMTreeIndexCompacted compacted = bucketIndex.getMutableIndex().getSubIndex();

    during(Change.PLAIN_FRAME, () -> {
      flushed();
      final int pages = compacted.getTotalPages();
      // The held write waits until the round is over, or waits for that very write
      giveUpARoundWithALateWrite(bucketIndex, compacted, pages,
          (compactor, flushThread) -> compactor.getState() == Thread.State.TERMINATED || flushThread.isABatchWaitedFor(database));
      assertThat(compacted.getTotalPages()).as("the page count of the compacted file").isEqualTo(pages);
    });

    // The round that gave up is repeated by itself once the change is over
    await().atMost(HANG).until(() -> !bucketIndex.getMostRecentFileName().equals(oldFile) && !bucketIndex.isCompacting());
    assertThat(kept.countEntries()).isEqualTo(2 * RECORDS);
    reopenDatabase();
    assertThat(index("Kept[id]").countEntries()).isEqualTo(2 * RECORDS);
  }

  /**
   * A round whose wait for the flush gave up (arcadedb.flushAllPagesTimeout) cannot roll the page count of the compacted file back: a
   * write still to come would raise it again, and the next round would start past the pages of the one that gave up and publish them.
   * The rollback is owed instead, the next round settles it once those writes are on disk, and starts where the round that gave up
   * started. The WARNING says so.
   */
  @Test
  void aRoundTheFlushWaitGaveUpOnIsNotFollowedByARoundPastItsPages() throws Exception {
    createIndexed("Kept");
    database.getSchema().createDocumentType("Other");
    database.transaction(() -> insert("Kept", 0, RECORDS));
    final TypeIndex kept = index("Kept[id]");
    assertThat(kept.scheduleCompaction() && kept.compact()).isTrue();
    database.transaction(() -> insert("Kept", RECORDS, RECORDS));
    final LSMTreeIndex bucketIndex = (LSMTreeIndex) kept.getIndexesOnBuckets()[0];
    final String oldFile = bucketIndex.getMostRecentFileName();
    final LSMTreeIndexCompacted compacted = bucketIndex.getMutableIndex().getSubIndex();
    database.getConfiguration().setValue(GlobalConfiguration.FLUSH_ALL_PAGES_TIMEOUT, 100L);
    final List<String> warnings = new CopyOnWriteArrayList<>();
    final AtomicInteger pages = new AtomicInteger();
    final AtomicInteger firstPageOfTheNextRound = new AtomicInteger(Integer.MAX_VALUE);
    LogManager.instance().setLogger(new WarningsOf(warnings));
    try {
      during(Change.PLAIN_FRAME, () -> {
        flushed();
        pages.set(compacted.getTotalPages());
        // The held write waits for the round to be over: the round's wait gives up, and the write lands after it
        giveUpARoundWithALateWrite(bucketIndex, compacted, pages.get(),
            (compactor, flushThread) -> compactor.getState() == Thread.State.TERMINATED);
        // Every page the next round writes, from the end of the change on
        PageManager.setPageWriteFaultInjector(pageId -> {
          if (pageId.getFileId() == compacted.getFileId() && pageId.getPageNumber() >= pages.get())
            firstPageOfTheNextRound.accumulateAndGet(pageId.getPageNumber(), Math::min);
        });
      });
      // The round that gave up is repeated by itself once the change is over
      await().atMost(HANG).until(() -> !bucketIndex.getMostRecentFileName().equals(oldFile) && !bucketIndex.isCompacting());
    } finally {
      PageManager.setPageWriteFaultInjector(null);
      LogManager.instance().setLogger(new DefaultLogger());
    }

    assertThat(firstPageOfTheNextRound.get()).as("the first page of the next round, past the pages it does not publish")
        .isEqualTo(pages.get());
    assertThat(warnings).anySatisfy(warning -> assertThat(warning).contains("owed").contains(compacted.getName()));
    assertThat(kept.countEntries()).isEqualTo(2 * RECORDS);
    reopenDatabase();
    assertThat(index("Kept[id]").countEntries()).isEqualTo(2 * RECORDS);
  }

  /**
   * With the locks off ({@code arcadedb.backup.enabled=false}) every thread reads as the holder of the exclusive lock, which kept the
   * refused compactions queued forever: a retry still runs.
   */
  @Test
  void aRetryRunsWithTheLocksOff() {
    GlobalConfiguration.BACKUP_ENABLED.setValue(false);
    reopenDatabase();
    createIndexed("Kept");
    database.transaction(() -> insert("Kept", 0, RECORDS));
    final TypeIndex kept = index("Kept[id]");
    final List<String> oldFiles = filesOf(kept);

    for (final IndexInternal bucketIndex : kept.getIndexesOnBuckets())
      local().retryCompaction(bucketIndex);

    awaitCompacted(kept, oldFiles);
    assertThat(kept.countEntries()).isEqualTo(RECORDS);
  }

  /** A retry the workers have no room for is kept, and scheduled again once a worker has nothing to do. */
  @Test
  void aRetryTheWorkersHaveNoRoomForIsKept() throws Exception {
    reopenWithOneWorker();
    createIndexed("Kept");
    database.transaction(() -> insert("Kept", 0, RECORDS));
    final TypeIndex kept = index("Kept[id]");
    final List<String> oldFiles = filesOf(kept);

    whileTheWorkerHasNoRoom(() -> {
      for (final IndexInternal bucketIndex : kept.getIndexesOnBuckets())
        local().retryCompaction(bucketIndex);
      assertThat(filesOf(kept)).as("nothing was compacted while the queue was full").isEqualTo(oldFiles);
    });

    awaitCompacted(kept, oldFiles);
    assertThat(kept.countEntries()).isEqualTo(RECORDS);
  }

  /** The commit that makes a compaction due can be the last one: it is not left to the next (issue #15871). */
  @Test
  void aCompactionACommitFoundNoRoomForRunsOnceTheWorkerIsIdle() throws Exception {
    reopenWithOneWorker();
    createIndexed("Kept");
    final TypeIndex kept = index("Kept[id]");
    final List<String> oldFiles = filesOf(kept);

    whileTheWorkerHasNoRoom(() -> {
      database.transaction(() -> insert("Kept", 0, DUE));
      assertThat(filesOf(kept)).as("nothing was compacted while the queue was full").isEqualTo(oldFiles);
    });

    awaitCompacted(kept, oldFiles);
    assertThat(kept.countEntries()).isEqualTo(DUE);
  }

  /** As above, for a commit made while a backup suspends the page flushing. */
  @Test
  void aCompactionACommitFoundTheFlushSuspendedForRunsOnceItIsResumed() throws Exception {
    createIndexed("Kept");
    final TypeIndex kept = index("Kept[id]");
    final List<String> oldFiles = filesOf(kept);
    final DatabaseInternal db = (DatabaseInternal) database;

    db.getPageManager().suspendFlushAndExecute(db, () -> {
      database.transaction(() -> insert("Kept", 0, DUE));
      assertThat(filesOf(kept)).as("nothing was compacted while the flush was suspended").isEqualTo(oldFiles);
    });

    awaitCompacted(kept, oldFiles);
    assertThat(kept.countEntries()).isEqualTo(DUE);
  }

  /** A compaction scheduled before a backup and run during it kept its reservation: the index was never compacted again. */
  @Test
  void aCompactionThatMeetsASuspendedFlushGivesItsReservationBack() throws Exception {
    createIndexed("Kept");
    database.transaction(() -> insert("Kept", 0, RECORDS));
    final LSMTreeIndex bucketIndex = (LSMTreeIndex) index("Kept[id]").getIndexesOnBuckets()[0];
    final DatabaseInternal db = (DatabaseInternal) database;
    assertThat(bucketIndex.scheduleCompaction()).isTrue();

    db.getPageManager().suspendFlushAndExecute(db, () -> assertThat(bucketIndex.compact()).isFalse());

    assertThat(bucketIndex.scheduleCompaction()).as("the index can be scheduled again").isTrue();
    assertThat(bucketIndex.compact()).isTrue();
  }

  /** The wait for a compaction lists the folder while the replaced file is dropped: the listing that meets it is repeated (issue #15916). */
  @Test
  void aListingThatMeetsAFileBeingDroppedIsRepeated() {
    final AtomicInteger polls = new AtomicInteger();
    awaitWhileFilesAreDropped().untilAsserted(() -> {
      if (polls.incrementAndGet() == 1)
        throw new UncheckedIOException(new NoSuchFileException("Kept_1_1.4.2048.v1.umtidx"));
    });
    assertThat(polls.get()).isEqualTo(2);

    // Only that failure is repeated
    polls.set(0);
    assertThatThrownBy(() -> awaitWhileFilesAreDropped().untilAsserted(() -> {
      polls.incrementAndGet();
      throw new UncheckedIOException(new AccessDeniedException("Kept_1_1.4.2048.v1.umtidx"));
    })).hasRootCauseInstanceOf(AccessDeniedException.class);
    assertThat(polls.get()).isEqualTo(1);
  }

  /** One worker with a queue of two, from the executor the reopened database creates. */
  private void reopenWithOneWorker() {
    GlobalConfiguration.ASYNC_WORKER_THREADS.setValue(1);
    GlobalConfiguration.ASYNC_OPERATIONS_QUEUE_SIZE.setValue(2);
    reopenDatabase();
  }

  private void whileTheWorkerHasNoRoom(final ThrowingRunnable body) throws Exception {
    final DatabaseAsyncExecutorImpl async = (DatabaseAsyncExecutorImpl) database.async();
    final CountDownLatch wedged = new CountDownLatch(1);
    final CountDownLatch release = new CountDownLatch(1);
    try {
      async.scheduleTask(0, new DatabaseAsyncTask() {
        @Override
        public void execute(final DatabaseAsyncExecutorImpl.AsyncThread asyncThread, final DatabaseInternal db) {
          wedged.countDown();
          awaitLatch(release);
        }

        @Override
        public boolean requiresActiveTx() {
          return false;
        }
      }, true, 0);
      awaitLatch(wedged);
      int queued = 0;
      while (async.scheduleTask(0, new NoOpTask(), false, 0))
        ++queued;
      assertThat(queued).as("the queue of the only worker is full").isPositive();

      body.run();
    } finally {
      release.countDown();
    }
  }

  @Test
  void aRoundThatGivesUpLeavesTheCompactedFileAsItWas() throws Exception {
    createIndexed("Kept");
    database.transaction(() -> insert("Kept", 0, RECORDS));
    final TypeIndex kept = index("Kept[id]");
    assertThat(kept.scheduleCompaction() && kept.compact()).isTrue();
    database.transaction(() -> insert("Kept", RECORDS, RECORDS));
    final List<String> oldFiles = filesOf(kept);

    during(Change.PLAIN_FRAME, () -> {
      flushed();
      final TreeSet<String> files = CrashImages.files(databasePath());
      final String compacted = compactedFiles(kept);

      assertThat(join(start(() -> kept.scheduleCompaction() && kept.compact()))).as("a compaction swapped").isFalse();

      flushed();
      assertThat(CrashImages.files(databasePath())).isEqualTo(files);
      assertThat(compactedFiles(kept)).as("page count and header page of the compacted files").isEqualTo(compacted);
    });

    // Nothing is written to the index from here on
    awaitCompacted(kept, oldFiles);
    assertThat(kept.countEntries()).isEqualTo(2 * RECORDS);
    reopenDatabase();
    assertThat(index("Kept[id]").countEntries()).isEqualTo(2 * RECORDS);
  }

  /**
   * The build of an index waits for the workers, in a bulk change with the database lock held, so a compaction on one of them must end
   * without waiting for that lock.
   */
  @Test
  void anIndexCreatedInABulkChangeDoesNotWaitForeverForAWorkerThatCompacts() throws Exception {
    createIndexed("Kept");
    database.getSchema().createDocumentType("Other").createProperty("id", Type.INTEGER);
    database.transaction(() -> {
      insert("Kept", 0, RECORDS);
      insert("Other", 0, RECORDS);
    });
    final TypeIndex kept = index("Kept[id]");
    final List<String> oldFiles = filesOf(kept);
    // A worker starts with a transaction open, whose commit would wait for the bulk change too: this closes it
    database.async().waitCompletion();
    final CountDownLatch beforeSwap = new CountDownLatch(1);
    final CountDownLatch changeStarted = new CountDownLatch(1);
    final CountDownLatch gaveUp = new CountDownLatch(1);
    FailPoints.arm(FailPoints.INDEX_BEFORE_SWAP, point -> {
      beforeSwap.countDown();
      awaitLatch(changeStarted);
    });
    FailPoints.arm(FailPoints.INDEX_SWAP_REFUSED, point -> gaveUp.countDown());
    for (final IndexInternal bucketIndex : kept.getIndexesOnBuckets())
      ((DatabaseAsyncExecutorImpl) database.async()).compact(bucketIndex);
    awaitLatch(beforeSwap);

    final Task<Boolean> change = start(() -> {
      database.getSchema().bulkChange(() -> {
        changeStarted.countDown();
        database.getSchema().getType("Other").createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, true, "id");
      });
      return true;
    });
    try {
      assertThat(join(change)).isTrue();
    } finally {
      // Ends the wait for the workers if it hangs, and with it the lock the end of this test needs
      change.thread().interrupt();
    }

    assertThat(gaveUp.getCount()).as("the compaction met the bulk change").isZero();
    assertThat(index("Other[id]").countEntries()).isEqualTo(RECORDS);
    awaitCompacted(kept, oldFiles);
  }

  @ParameterizedTest
  @ValueSource(booleans = { false, true })
  void aSchemaChangeThatStartsDuringASwapWaitsForItAndDoesNotPostponeItsSave(final boolean bulk) throws Exception {
    createIndexed("Kept");
    database.transaction(() -> insert("Kept", 0, RECORDS));
    final TypeIndex kept = index("Kept[id]");
    final List<String> oldFiles = filesOf(kept);
    final AtomicReference<Task<Boolean>> change = new AtomicReference<>();
    FailPoints.arm(FailPoints.INDEX_SWAP_LOCKED, point -> {
      if (change.get() != null)
        return;
      change.set(start(() -> {
        if (bulk)
          database.getSchema().bulkChange(() -> database.getSchema().createDocumentType("Other"));
        else
          database.getSchema().createDocumentType("Other");
        return true;
      }));
      await().atMost(HANG).until(() -> change.get().thread().getState() == Thread.State.WAITING);
      assertThat(database.getSchema().existsType("Other")).isFalse();
    });
    // One bucket index only: the swap of the next one could be refused, by the change that waits here
    final IndexInternal bucketIndex = kept.getIndexesOnBuckets()[0];

    assertThat(join(start(() -> bucketIndex.scheduleCompaction() && bucketIndex.compact()))).isTrue();
    assertThat(join(change.get())).isTrue();

    assertThat(bucketIndex.getMostRecentFileName()).isNotEqualTo(oldFiles.getFirst());
    assertThat(CrashImages.files(databasePath())).as("the replaced file").noneMatch(name -> name.startsWith(oldFiles.getFirst() + "."));
    assertThat(filesInTheSchemaFile("Kept")).containsExactlyInAnyOrderElementsOf(filesOf(kept));
    assertThat(database.getSchema().existsType("Other")).isTrue();
  }

  /**
   * With the locks off ({@code arcadedb.backup.enabled=false}) the shared lock of the swap excludes nothing: the swap still gives up while
   * a schema change of another thread is open, or its save would be postponed to the end of that change, with the commits in between
   * going to a file the schema on disk does not name.
   */
  @Test
  void withTheLocksOffACompactionDuringASchemaChangeDoesNotSwap() throws Exception {
    GlobalConfiguration.BACKUP_ENABLED.setValue(false);
    reopenDatabase();
    createIndexed("Kept");
    database.transaction(() -> insert("Kept", 0, RECORDS));
    final TypeIndex kept = index("Kept[id]");
    final List<String> oldFiles = filesOf(kept);

    during(Change.PLAIN_FRAME, () -> {
      assertThat(join(start(() -> kept.scheduleCompaction() && kept.compact()))).as("a compaction swapped").isFalse();
      assertThat(filesOf(kept)).isEqualTo(oldFiles);
    });

    awaitCompacted(kept, oldFiles);
    assertThat(kept.countEntries()).isEqualTo(RECORDS);
  }

  /**
   * With the locks off ({@code arcadedb.backup.enabled=false}) the shared lock a retry asks for is always free: a compaction refused
   * during a schema change of another thread was queued again at once, and merged and gave up again for as long as the change lasted.
   * It is attempted again once the change is over, and only then.
   */
  @Test
  void withTheLocksOffARefusedCompactionIsAttemptedAgainOnlyOnceTheSchemaChangeIsOver() throws Exception {
    GlobalConfiguration.BACKUP_ENABLED.setValue(false);
    reopenDatabase();
    createIndexed("Kept");
    database.transaction(() -> insert("Kept", 0, RECORDS));
    final TypeIndex kept = index("Kept[id]");
    final IndexInternal bucketIndex = kept.getIndexesOnBuckets()[0];
    final String oldFile = bucketIndex.getMostRecentFileName();
    // The automatic compactions of the inserts are over: every round counted below is the one of this test
    database.async().waitCompletion();
    final AtomicBoolean changeOpen = new AtomicBoolean();
    final AtomicInteger roundsDuringTheChange = new AtomicInteger();
    final AtomicInteger roundsAfterTheChange = new AtomicInteger();
    FailPoints.arm(FailPoints.INDEX_BEFORE_SWAP, point -> {
      if (!changeOpen.get())
        roundsAfterTheChange.incrementAndGet();
      else if (roundsDuringTheChange.incrementAndGet() > 1)
        // Ends the repeats, which would otherwise go on until the change is over
        throw new IllegalStateException("a round of compaction repeated during the schema change of another thread");
    });

    during(Change.PLAIN_FRAME, () -> {
      changeOpen.set(true);
      assertThat(join(start(() -> bucketIndex.scheduleCompaction() && bucketIndex.compact()))).as("a compaction swapped").isFalse();
      // Whatever the round that gave up queued again has run
      database.async().waitCompletion();
      assertThat(roundsDuringTheChange.get()).as("the rounds during the change").isEqualTo(1);
      changeOpen.set(false);
    });

    await().atMost(HANG).until(() -> !bucketIndex.getMostRecentFileName().equals(oldFile) && !bucketIndex.isCompacting());
    assertThat(roundsAfterTheChange.get()).as("the rounds once the change is over").isEqualTo(1);
    assertThat(filesInTheSchemaFile("Kept")).containsExactlyInAnyOrderElementsOf(filesOf(kept));
    assertThat(kept.countEntries()).isEqualTo(RECORDS);
  }

  /** With the locks off, a schema change that starts during a swap waits for it, as it waits for the shared lock with the locks on. */
  @Test
  void withTheLocksOffASchemaChangeThatStartsDuringASwapWaitsForIt() throws Exception {
    GlobalConfiguration.BACKUP_ENABLED.setValue(false);
    reopenDatabase();
    createIndexed("Kept");
    database.transaction(() -> insert("Kept", 0, RECORDS));
    final TypeIndex kept = index("Kept[id]");
    final List<String> oldFiles = filesOf(kept);
    final AtomicReference<Task<Boolean>> change = new AtomicReference<>();
    FailPoints.arm(FailPoints.INDEX_SWAP_LOCKED, point -> {
      if (change.get() != null)
        return;
      change.set(start(() -> {
        database.getSchema().createDocumentType("Other");
        return true;
      }));
      await().atMost(HANG).until(() -> change.get().thread().getState() == Thread.State.WAITING);
      assertThat(database.getSchema().existsType("Other")).isFalse();
    });
    final IndexInternal bucketIndex = kept.getIndexesOnBuckets()[0];

    assertThat(join(start(() -> bucketIndex.scheduleCompaction() && bucketIndex.compact()))).isTrue();
    assertThat(join(change.get())).isTrue();

    assertThat(bucketIndex.getMostRecentFileName()).isNotEqualTo(oldFiles.getFirst());
    assertThat(filesInTheSchemaFile("Kept")).containsExactlyInAnyOrderElementsOf(filesOf(kept));
    assertThat(database.getSchema().existsType("Other")).isTrue();
  }

  /**
   * With the locks off, a schema change interrupted while it waits for the swap of another thread leaves the schema as it found it: it
   * used to leave its frame counted as open, so every later change took itself for a nested one and never saved schema.json.
   */
  @Test
  void withTheLocksOffASchemaChangeInterruptedWhileItWaitsForASwapLeavesNoFrameOpen() throws Exception {
    GlobalConfiguration.BACKUP_ENABLED.setValue(false);
    reopenDatabase();
    createIndexed("Kept");
    database.transaction(() -> insert("Kept", 0, RECORDS));
    final TypeIndex kept = index("Kept[id]");
    final AtomicReference<Task<Boolean>> change = new AtomicReference<>();
    FailPoints.arm(FailPoints.INDEX_SWAP_LOCKED, point -> {
      if (change.get() != null)
        return;
      change.set(start(() -> {
        try {
          database.getSchema().createDocumentType("Interrupted");
          return false;
        } catch (final RuntimeException e) {
          return Thread.currentThread().isInterrupted();
        }
      }));
      await().atMost(HANG).until(() -> change.get().thread().getState() == Thread.State.WAITING);
      change.get().thread().interrupt();
      await().atMost(HANG).until(() -> change.get().thread().getState() == Thread.State.TERMINATED);
    });
    final IndexInternal bucketIndex = kept.getIndexesOnBuckets()[0];
    assertThat(join(start(() -> bucketIndex.scheduleCompaction() && bucketIndex.compact()))).isTrue();
    final boolean interruptKept = join(change.get());

    // A change whose only save is the one at the end of its frame, to a zone it does not have already: setting the same one changes nothing
    final String zone = database.getSchema().getZoneId().getId().equals("Pacific/Auckland") ? "Europe/Lisbon" : "Pacific/Auckland";
    database.getSchema().setZoneId(ZoneId.of(zone));

    assertThat(new JSONObject(Files.readString(databasePath().resolve(LocalSchema.SCHEMA_FILE_NAME))).getJSONObject("settings")
        .getString("zoneId")).as("a later change is saved").isEqualTo(zone);
    assertThat(interruptKept).as("the change failed, with the interrupt kept").isTrue();
    assertThat(database.getSchema().existsType("Interrupted")).isFalse();
  }

  /**
   * With the locks off, a schema change of another thread that starts while a frame is open waits for that frame to end: taken for a
   * frame nested in it, it did not defer the deletion of the files it drops, and deleted them while schema.json still named them.
   */
  @Test
  void withTheLocksOffAChangeOfAnotherThreadDuringAFrameDoesNotDeleteFilesSchemaJsonStillNames() throws Exception {
    GlobalConfiguration.BACKUP_ENABLED.setValue(false);
    reopenDatabase();
    database.getSchema().createDocumentType("Doomed");
    final List<File> doomedFiles = new ArrayList<>();
    for (final Bucket bucket : database.getSchema().getType("Doomed").getBuckets(false))
      doomedFiles.add(((LocalBucket) bucket).getOSFile());
    assertThat(doomedFiles).isNotEmpty().allMatch(File::exists);
    final AtomicReference<Task<Boolean>> drop = new AtomicReference<>();

    during(Change.PLAIN_FRAME, () -> {
      drop.set(start(() -> {
        database.getSchema().dropType("Doomed");
        return true;
      }));
      await().atMost(HANG).until(() -> {
        final Thread.State state = drop.get().thread().getState();
        return state == Thread.State.WAITING || state == Thread.State.TERMINATED;
      });
      assertThat(typesInTheSchemaFile()).contains("Doomed");
      assertThat(doomedFiles).as("the files of a drop schema.json does not publish yet").allMatch(File::exists);
    });

    assertThat(join(drop.get())).isTrue();
    assertThat(database.getSchema().existsType("Doomed")).isFalse();
    assertThat(typesInTheSchemaFile()).doesNotContain("Doomed");
  }

  /**
   * A failure right after a frame claimed its ownership (an OutOfMemoryError, a StackOverflowError) ends the frame as a failure inside its
   * callback does: it used to leave the frame owned by a thread no longer in it, so a schema change of another thread waited for it
   * forever, and every later change of the same thread took itself for a nested one that never saves.
   */
  @ParameterizedTest
  @ValueSource(booleans = { true, false })
  void aFailureRightAfterAFrameClaimedItsOwnershipStillEndsTheFrame(final boolean locks) throws Exception {
    if (!locks) {
      GlobalConfiguration.BACKUP_ENABLED.setValue(false);
      reopenDatabase();
    }
    final LocalSchema schema = (LocalSchema) database.getSchema().getEmbedded();
    final AtomicBoolean fired = new AtomicBoolean();
    FailPoints.arm(FailPoints.SCHEMA_FRAME_AFTER_CLAIM, point -> {
      if (fired.compareAndSet(false, true))
        throw new FailPoints.FailPointException(point);
    });
    assertThatThrownBy(() -> database.getSchema().createDocumentType("Failed")).hasStackTraceContaining(
        FailPoints.SCHEMA_FRAME_AFTER_CLAIM);
    FailPoints.disarm(FailPoints.SCHEMA_FRAME_AFTER_CLAIM);

    assertThat(schema.isChangeOpen()).as("the frame that failed is not open any more").isFalse();
    assertThat(database.getSchema().existsType("Failed")).isFalse();

    // A schema change of another thread does not wait for the frame that failed
    assertThat(join(start(() -> {
      database.getSchema().createDocumentType("OfAnotherThread");
      database.getSchema().dropType("OfAnotherThread");
      return true;
    }))).isTrue();

    // A change of this thread is an outermost frame again: it saves, and the files of its drop are deleted, none left queued
    database.getSchema().createDocumentType("Later");
    final List<File> laterFiles = new ArrayList<>();
    for (final Bucket bucket : database.getSchema().getType("Later").getBuckets(false))
      laterFiles.add(((LocalBucket) bucket).getOSFile());
    assertThat(typesInTheSchemaFile()).contains("Later");
    database.getSchema().dropType("Later");
    assertThat(typesInTheSchemaFile()).doesNotContain("Later", "OfAnotherThread", "Failed");
    assertThat(laterFiles).isNotEmpty().noneMatch(File::exists);
    assertThat(((DatabaseInternal) database).getFileManager().hasPendingDrops()).as("no deferred drop left").isFalse();
    assertThat(schema.isDirty()).isFalse();
  }

  @Test
  void aVectorCompactionDuringASchemaChangeKeepsTheDataFileTheSchemaNames() throws Exception {
    database.command("sql", "CREATE DOCUMENT TYPE Doc BUCKETS 1").close();
    database.command("sql", "CREATE PROPERTY Doc.embedding ARRAY_OF_FLOATS").close();
    database.command("sql", """
        CREATE INDEX ON Doc (embedding) LSM_VECTOR
        METADATA {"dimensions": %d, "similarity": "EUCLIDEAN", "mutationsBeforeRebuild": 100000000, "inactivityRebuildTimeoutMs": 0}
        """.formatted(DIMENSIONS)).close();
    database.transaction(() -> {
      for (int i = 0; i < 50; i++)
        database.newDocument("Doc").set("id", i, "embedding", vector(i)).save();
    });
    final TypeIndex vectors = index("Doc[embedding]");
    final List<String> oldFiles = filesOf(vectors);
    final CountDownLatch beforeSwap = new CountDownLatch(1);
    final CountDownLatch changeStarted = new CountDownLatch(1);
    final CountDownLatch gaveUp = new CountDownLatch(1);
    FailPoints.arm(FailPoints.INDEX_BEFORE_SWAP, point -> {
      beforeSwap.countDown();
      awaitLatch(changeStarted);
    });
    FailPoints.arm(FailPoints.INDEX_SWAP_REFUSED, point -> gaveUp.countDown());
    final AtomicReference<Path> image = new AtomicReference<>();
    // Started before the schema change: a vector compaction reads the records under the database lock before it writes the new file
    final Task<Boolean> compaction = start(() -> vectors.scheduleCompaction() && vectors.compact());
    awaitLatch(beforeSwap);

    during(Change.PLAIN_FRAME, () -> {
      changeStarted.countDown();
      // Not joined here: after it gave up the swap it goes on with the graph, which reads the records under the same lock
      await().atMost(HANG).until(() -> gaveUp.getCount() == 0 || !filesOf(vectors).equals(oldFiles));
      assertThat(filesOf(vectors)).isEqualTo(oldFiles);

      database.transaction(() -> database.newDocument("Doc").set("id", 50, "embedding", vector(50)).save());
      image.set(CrashImages.now(database));
    });

    assertThat(join(compaction)).as("the compaction swapped").isFalse();
    try (final DatabaseFactory imageFactory = new DatabaseFactory(image.get().toString()); final Database db = imageFactory.open()) {
      assertThat(((TypeIndex) db.getSchema().getIndexByName("Doc[embedding]")).isValid()).isTrue();
      assertThat(nearest(db, 50)).isEqualTo(50);
    }

    awaitCompacted(vectors, oldFiles);
    assertThat(vectors.countEntries()).isEqualTo(51);
    assertThat(nearest(database, 50)).isEqualTo(50);
    assertThat(nearest(database, 7)).isEqualTo(7);
  }

  private void during(final Change change, final ThrowingRunnable body) {
    final LocalSchema schema = (LocalSchema) database.getSchema().getEmbedded();
    final Callable<Object> callback = () -> {
      if (change == Change.FRAME_WITH_DROP)
        schema.dropIndex("Doomed[id]");
      body.run();
      return null;
    };
    if (change == Change.BULK_CHANGE)
      schema.bulkChange(() -> {
        try {
          callback.call();
        } catch (final Exception e) {
          throw new IllegalStateException(e);
        }
      });
    else
      schema.recordFileChanges(callback);
  }

  /** The round that gave up is repeated by itself: every bucket index gets new files, on disk and in the schema, and the old ones go. */
  private void awaitCompacted(final TypeIndex index, final List<String> oldFiles) {
    awaitWhileFilesAreDropped().untilAsserted(() -> {
      assertThat(filesOf(index)).doesNotContainAnyElementsOf(oldFiles);
      assertThat(filesInTheSchemaFile(index.getTypeName())).containsExactlyInAnyOrderElementsOf(filesOf(index));
      assertThat(CrashImages.files(databasePath())).noneMatch(name -> oldFiles.stream().anyMatch(old -> name.startsWith(old + ".")));
      assertThat(index.isCompacting()).isFalse();
    });
  }

  /**
   * A wait whose condition lists the folder of the database while a compaction may still drop the file it replaced: a file that is gone
   * between the listing of its folder and the read of its attributes makes the listing fail, and the condition is polled again. Any
   * other exception ends the wait (issue #15916).
   */
  private static ConditionFactory awaitWhileFilesAreDropped() {
    return await().atMost(HANG)
        .ignoreExceptionsMatching(e -> e instanceof UncheckedIOException && e.getCause() instanceof NoSuchFileException);
  }

  private void createIndexed(final String typeName) {
    database.getSchema().buildDocumentType().withName(typeName).withTotalBuckets(2).create().createProperty("id", Type.INTEGER);
    // Small pages: a compaction needs two of them in each bucket index, an automatic one ten
    database.getSchema().buildTypeIndex(typeName, new String[] { "id" }).withType(Schema.INDEX_TYPE.LSM_TREE).withUnique(true)
        .withPageSize(PAGE_SIZE).create();
  }

  private void insert(final String typeName, final int from, final int count) {
    for (int i = from; i < from + count; i++)
      database.newDocument(typeName).set("id", i).save();
  }

  private TypeIndex index(final String name) {
    return (TypeIndex) database.getSchema().getIndexByName(name);
  }

  /** Waits as long as it takes: a wait gives up after arcadedb.flushAllPagesTimeout, which some tests make too short for a slow disk. */
  private void flushed() {
    final DatabaseInternal db = (DatabaseInternal) database;
    await().atMost(HANG).until(() -> db.getPageManager().waitAllPagesOfDatabaseAreFlushed(db));
  }

  private static String compactedFiles(final TypeIndex index) throws IOException {
    final StringBuilder state = new StringBuilder();
    for (final IndexInternal bucketIndex : index.getIndexesOnBuckets()) {
      final LSMTreeIndexCompacted compacted = ((LSMTreeIndex) bucketIndex).getMutableIndex().getSubIndex();
      state.append(compacted.getName()).append(" pages=").append(compacted.getTotalPages()).append(" header=")
          .append(Arrays.hashCode(Arrays.copyOf(Files.readAllBytes(Path.of(compacted.getComponentFile().getFilePath())), PAGE_SIZE)))
          .append('\n');
    }
    return state.toString();
  }

  private static List<String> filesOf(final TypeIndex index) {
    return Stream.of(index.getIndexesOnBuckets()).map(IndexInternal::getMostRecentFileName).toList();
  }

  /** The entry of a bucket index is keyed by its file. The name the index answers to, which a compaction does not change, is in it. */
  private TreeSet<String> filesInTheSchemaFile(final String typeName) {
    try {
      return new TreeSet<>(new JSONObject(Files.readString(databasePath().resolve(LocalSchema.SCHEMA_FILE_NAME))).getJSONObject("types")
          .getJSONObject(typeName).getJSONObject("indexes").keySet());
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  private Set<String> typesInTheSchemaFile() throws IOException {
    return new JSONObject(Files.readString(databasePath().resolve(LocalSchema.SCHEMA_FILE_NAME))).getJSONObject("types").keySet();
  }

  private Path databasePath() {
    return Path.of(getDatabasePath()).toAbsolutePath().normalize();
  }

  private static int nearest(final Database db, final int i) {
    try (final ResultSet result = db.query("sql", "SELECT expand(vector.neighbors('Doc[embedding]', ?, 1))", (Object) vector(i))) {
      return result.next().<Integer>getProperty("id");
    }
  }

  private static float[] vector(final int i) {
    final float[] vector = new float[DIMENSIONS];
    for (int j = 0; j < DIMENSIONS; j++)
      vector[j] = i + j * 0.1f;
    return vector;
  }

  private static void awaitLatch(final CountDownLatch latch) {
    try {
      assertThat(latch.await(HANG.toMillis(), TimeUnit.MILLISECONDS)).as("the event happened").isTrue();
    } catch (final InterruptedException e) {
      throw new IllegalStateException(e);
    }
  }

  private static <T> Task<T> start(final Callable<T> callable) {
    final FutureTask<T> result = new FutureTask<>(callable);
    final Thread thread = new Thread(result);
    thread.setDaemon(true);
    thread.start();
    return new Task<>(thread, result);
  }

  private static <T> T join(final Task<T> task) throws Exception {
    return task.result().get(HANG.toMillis(), TimeUnit.MILLISECONDS);
  }

  private record Task<T>(Thread thread, FutureTask<T> result) {
  }

  /**
   * The rollback a round owes is settled before the next round takes the commit lock of the mutable file: the wait for the pages of the
   * round that gave up can last twice arcadedb.flushAllPagesTimeout, and every commit on the index would wait as long.
   */
  @Test
  void anOwedRollbackIsSettledOutsideTheCommitLockOfTheIndex() throws Exception {
    createIndexed("Kept");
    database.getSchema().createDocumentType("Other");
    database.transaction(() -> insert("Kept", 0, RECORDS));
    final TypeIndex kept = index("Kept[id]");
    assertThat(kept.scheduleCompaction() && kept.compact()).isTrue();
    // A few entries, in the open page the swap carried over: with no sealed page, a round takes the commit lock of the file
    database.transaction(() -> insert("Kept", RECORDS, 10));
    final LSMTreeIndex bucketIndex = (LSMTreeIndex) kept.getIndexesOnBuckets()[0];
    final String oldFile = bucketIndex.getMostRecentFileName();
    final int mutableFileId = bucketIndex.getMutableIndex().getFileId();
    final long flushTimeout = database.getConfiguration().getValueAsLong(GlobalConfiguration.FLUSH_ALL_PAGES_TIMEOUT);
    database.getConfiguration().setValue(GlobalConfiguration.FLUSH_ALL_PAGES_TIMEOUT, 100L);
    final AtomicReference<LockManager.LOCK_STATUS> commitLockDuringTheSettle = new AtomicReference<>();
    FailPoints.arm(FailPoints.INDEX_SETTLING_OWED_ROLLBACK, point -> {
      final TransactionManager transactionManager = ((DatabaseInternal) database).getTransactionManager();
      final Object commit = new Object();
      final LockManager.LOCK_STATUS status = transactionManager.tryLockFile(mutableFileId, 1L, commit);
      commitLockDuringTheSettle.set(status);
      if (status == LockManager.LOCK_STATUS.YES)
        transactionManager.unlockFile(mutableFileId, commit);
    });

    // A round of one page has no write the flush thread takes: a page of another file, held until the round is over, makes its wait
    // for the flush give up
    final int otherFileId = database.getSchema().getType("Other").getBuckets(false).getFirst().getFileId();
    final AtomicReference<Thread> compactor = new AtomicReference<>();
    final AtomicBoolean held = new AtomicBoolean();
    during(Change.PLAIN_FRAME, () -> {
      flushed();
      PageManager.setPageWriteFaultInjector(pageId -> {
        if (pageId.getFileId() == otherFileId && Thread.currentThread() instanceof PageManagerFlushThread && held.compareAndSet(false,
            true))
          await().atMost(HANG).until(() -> compactor.get() != null && compactor.get().getState() == Thread.State.TERMINATED);
      });
      try {
        database.transaction(() -> database.newDocument("Other").save());
        await().atMost(HANG).untilTrue(held);
        assertThat(join(start(() -> {
          compactor.set(Thread.currentThread());
          return bucketIndex.scheduleCompaction() && bucketIndex.compact();
        }))).as("a compaction swapped").isFalse();
      } finally {
        PageManager.setPageWriteFaultInjector(null);
        // Only the round in the frame has to give up: the flush thread is still in the injector's poll for a moment, and a 100 ms
        // timeout would make the waits that follow give up on a slow machine too
        database.getConfiguration().setValue(GlobalConfiguration.FLUSH_ALL_PAGES_TIMEOUT, flushTimeout);
      }
      flushed();
    });
    // The round that gave up is repeated by itself once the change is over, and settles first. A settle whose wait gives up again (a
    // loaded machine) leaves the round to the next trigger: asked for here
    await().atMost(HANG).untilAsserted(() -> {
      if (bucketIndex.getMostRecentFileName().equals(oldFile) && bucketIndex.scheduleCompaction())
        bucketIndex.compact();
      assertThat(bucketIndex.getMostRecentFileName()).isNotEqualTo(oldFile);
    });
    await().atMost(HANG).until(() -> !bucketIndex.isCompacting());

    assertThat(commitLockDuringTheSettle.get()).as("the commit lock of the mutable file, while the owed rollback is settled")
        .isEqualTo(LockManager.LOCK_STATUS.YES);
    assertThat(kept.countEntries()).isEqualTo(RECORDS + 10);
  }

  /**
   * Runs a round of compaction of the bucket index that gives up, inside a change that refuses its swap, with the first page of the
   * round the flush thread writes held until {@code release} says so. The first synchronous write of the round (finishSeries) waits for
   * the flush thread to hold that page: written first, it would take every queued copy out of the pipeline before the flush thread got
   * one. Returns once the held write is on disk.
   */
  private void giveUpARoundWithALateWrite(final LSMTreeIndex bucketIndex, final LSMTreeIndexCompacted compacted, final int pages,
      final BiPredicate<Thread, PageManagerFlushThread> release) throws Exception {
    final AtomicReference<Thread> compactor = new AtomicReference<>();
    final AtomicBoolean held = new AtomicBoolean();
    final AtomicBoolean synchronousWriteSeen = new AtomicBoolean();
    PageManager.setPageWriteFaultInjector(pageId -> {
      if (pageId.getFileId() != compacted.getFileId() || pageId.getPageNumber() < pages)
        return;
      final Thread current = Thread.currentThread();
      if (current instanceof final PageManagerFlushThread flushThread && held.compareAndSet(false, true))
        await().atMost(HANG).until(() -> release.test(compactor.get(), flushThread));
      else if (current == compactor.get() && synchronousWriteSeen.compareAndSet(false, true))
        await().atMost(HANG).untilTrue(held);
    });
    try {
      final Task<Boolean> round = start(() -> {
        compactor.set(Thread.currentThread());
        return bucketIndex.scheduleCompaction() && bucketIndex.compact();
      });
      assertThat(join(round)).as("a compaction swapped").isFalse();
      // Behind the held write in the pipeline: flushed, it is past that write and the page count that follows it
      database.transaction(() -> database.newDocument("Other").save());
      flushed();
    } finally {
      PageManager.setPageWriteFaultInjector(null);
    }
    assertThat(held).as("the flush thread wrote a page of the round").isTrue();
  }

  private LocalDatabase local() {
    return (LocalDatabase) ((DatabaseInternal) database).getEmbedded();
  }

  /** Keeps the text of each WARNING, its arguments in. */
  private record WarningsOf(List<String> warnings) implements Logger {
    @Override
    public void log(final Object requester, final Level level, final String message, final Throwable exception, final String context,
        final Object arg1, final Object arg2, final Object arg3, final Object arg4, final Object arg5, final Object arg6, final Object arg7,
        final Object arg8, final Object arg9, final Object arg10, final Object arg11, final Object arg12, final Object arg13,
        final Object arg14, final Object arg15, final Object arg16, final Object arg17) {
      log(requester, level, message, exception, context,
          new Object[] { arg1, arg2, arg3, arg4, arg5, arg6, arg7, arg8, arg9, arg10, arg11, arg12, arg13, arg14, arg15, arg16, arg17 });
    }

    @Override
    public void log(final Object requester, final Level level, final String message, final Throwable exception, final String context,
        final Object... args) {
      if (level == Level.WARNING)
        warnings.add(args == null || args.length == 0 ? message : String.format(message, args));
    }

    @Override
    public void flush() {
    }
  }

  private static class NoOpTask implements DatabaseAsyncTask {
    @Override
    public void execute(final DatabaseAsyncExecutorImpl.AsyncThread asyncThread, final DatabaseInternal db) {
      // NO ACTIONS
    }

    @Override
    public boolean requiresActiveTx() {
      return false;
    }
  }

  @FunctionalInterface
  private interface ThrowingRunnable {
    void run() throws Exception;
  }
}
