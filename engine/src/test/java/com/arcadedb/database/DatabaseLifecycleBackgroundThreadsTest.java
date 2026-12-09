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

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.async.DatabaseAsyncExecutor;
import com.arcadedb.database.async.DatabaseAsyncExecutorImpl;
import com.arcadedb.database.async.NewRecordCallback;
import com.arcadedb.engine.ComponentFile;
import com.arcadedb.exception.DatabaseIsClosedException;
import com.arcadedb.exception.DatabaseIsReopeningException;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import com.arcadedb.utility.FileUtils;
import com.arcadedb.utility.StallAwareStopwatch;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BiConsumer;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #5418: engine background threads must never outlive the JVM's ability to exit, nor the database they
 * belong to.
 * <p>
 * Two independent guarantees are asserted here:
 * <ol>
 *   <li>every thread the engine starts on behalf of an open database is a DAEMON thread, so an embedder that
 *   leaks a {@link Database} handle (a crashed test, an exception path skipping close) can still exit:
 *   {@code DestroyJavaVM} waits for non-daemon threads only;</li>
 *   <li>the JVM shutdown hook installed by {@link DatabaseFactory} closes whatever is still open, so the
 *   daemonization above never turns into data loss - the pages reach the disk during shutdown.</li>
 * </ol>
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class DatabaseLifecycleBackgroundThreadsTest {
  private static final String DB_PATH            = "./target/databases/issue-5418-lifecycle";
  private static final String TIMER_THREAD_PREFIX = "VectorIndex-InactivityTimer-";

  @AfterEach
  void cleanUp() {
    final Database db = DatabaseFactory.getActiveDatabaseInstance(DB_PATH);
    if (db != null && db.isOpen())
      db.close();
    FileUtils.deleteRecursively(new File(DB_PATH));
  }

  @Test
  void engineBackgroundThreadsAreDaemon() {
    try (final DatabaseFactory factory = new DatabaseFactory(DB_PATH)) {
      final Database database = factory.create();
      try {
        database.command("sql", "CREATE DOCUMENT TYPE Doc");

        // TOUCH THE ASYNC API TOO, SO ITS WORKER THREADS ARE STARTED AND CAN BE CHECKED
        database.async().setParallelLevel(2);
        database.async().createRecord(database.newDocument("Doc").set("id", 0), (NewRecordCallback) null, null);
        database.async().waitCompletion(30_000);

        // AND THE SCRIPTING ENGINE, WHOSE USER-CODE POOL IS ANOTHER SET OF WORKERS SPAWNED ON DEMAND
        database.command("js", "3 + 5").close();

        final List<Thread> nonDaemon = new ArrayList<>();
        for (final Thread t : liveThreads()) {
          if (t.isDaemon())
            continue;
          final String name = t.getName();
          if (name.startsWith("ArcadeDB") || name.startsWith("AsyncExecutor-") || name.startsWith("arcadedb-"))
            nonDaemon.add(t);
        }

        assertThat(nonDaemon)
            .as("An engine background thread that is not a daemon keeps the embedder's JVM alive forever when a Database handle is leaked (issue #5418)")
            .isEmpty();
      } finally {
        database.drop();
      }
    }
  }

  @Test
  void shutdownHookClosesLeakedDatabases() {
    final DatabaseFactory factory = new DatabaseFactory(DB_PATH);
    final Database database = factory.create();
    database.command("sql", "CREATE DOCUMENT TYPE Doc");
    database.begin();
    database.newDocument("Doc").set("id", 1).save();
    database.commit();

    // LEAKED ON PURPOSE: NO close() HERE. THE JVM SHUTDOWN HOOK MUST TAKE CARE OF IT
    assertThat(DatabaseFactory.getActiveDatabaseInstances()).contains(database);

    DatabaseFactory.closeActiveDatabaseInstances();

    assertThat(database.isOpen()).as("The shutdown hook must close the leaked database").isFalse();
    assertThat(DatabaseFactory.getActiveDatabaseInstances()).doesNotContain(database);

    // AND THE CLOSE MUST BE A GRACEFUL ONE: THE COMMITTED RECORD IS READABLE AGAIN AFTER REOPENING
    try (final DatabaseFactory reopenFactory = new DatabaseFactory(DB_PATH)) {
      final Database reopened = reopenFactory.open(ComponentFile.MODE.READ_WRITE);
      try {
        assertThat(reopened.countType("Doc", true)).isEqualTo(1);
      } finally {
        reopened.drop();
      }
    }
  }

  @Test
  void vectorIndexInactivityTimerIsCancelledOnDatabaseClose() {
    withArmedVectorInactivityTimer((database, timerThreadName) -> {
      database.close();

      assertThat(awaitTimerThreadDeath(timerThreadName))
          .as("Database.close() must cancel the inactivity rebuild timers of its vector indexes, otherwise they fire on a closed database (issue #5418)")
          .isEmpty();
    });
  }

  @Test
  void vectorIndexInactivityTimerIsCancelledOnDatabaseDrop() {
    withArmedVectorInactivityTimer((database, timerThreadName) -> {
      database.drop();

      assertThat(awaitTimerThreadDeath(timerThreadName))
          .as("Database.drop() must cancel the inactivity rebuild timers of its vector indexes, otherwise they fire on a database whose files no longer exist (issue #5418)")
          .isEmpty();
    });
  }

  /**
   * Creates a database with an LSM_VECTOR index holding a handful of buffered mutations - too few to reach the
   * rebuild threshold, so the inactivity timer is armed and, with a 60s window, still armed (not yet fired) when
   * the callback disposes of the database. The callback receives the name of THIS index's timer thread, so a
   * timer leaked by an unrelated test class running in the same JVM cannot influence the outcome.
   */
  private void withArmedVectorInactivityTimer(final BiConsumer<Database, String> callback) {
    final int timeoutMs = GlobalConfiguration.VECTOR_INDEX_INACTIVITY_REBUILD_TIMEOUT_MS.getValueAsInteger();
    GlobalConfiguration.VECTOR_INDEX_INACTIVITY_REBUILD_TIMEOUT_MS.setValue(60_000);
    try (final DatabaseFactory factory = new DatabaseFactory(DB_PATH)) {
      final Database database = factory.create();
      try {
        database.command("sql", "CREATE DOCUMENT TYPE Doc");
        database.command("sql", "CREATE PROPERTY Doc.vector ARRAY_OF_FLOATS");
        database.command("sql", "CREATE INDEX ON Doc (vector) LSM_VECTOR METADATA {dimensions: 4, similarity: 'COSINE'}");

        database.begin();
        for (int i = 0; i < 3; i++)
          database.newDocument("Doc").set("id", i).set("vector", new float[] { i, i + 1f, i + 2f, i + 3f }).save();
        database.commit();

        final List<Thread> armed = inactivityTimerThreads(TIMER_THREAD_PREFIX);
        assertThat(armed).as("The vector index inactivity rebuild timer must be armed after a few buffered mutations")
            .hasSize(1);

        callback.accept(database, armed.get(0).getName());
      } finally {
        if (database.isOpen())
          database.close();
        GlobalConfiguration.VECTOR_INDEX_INACTIVITY_REBUILD_TIMEOUT_MS.setValue(timeoutMs);
      }
    }
  }

  private static List<Thread> inactivityTimerThreads(final String namePrefix) {
    final List<Thread> result = new ArrayList<>();
    for (final Thread t : liveThreads())
      if (t.isAlive() && t.getName().startsWith(namePrefix))
        result.add(t);
    return result;
  }

  /** A cancelled {@link java.util.Timer} thread exits asynchronously: give it a bounded window to die. */
  private static List<Thread> awaitTimerThreadDeath(final String threadName) {
    List<Thread> alive = inactivityTimerThreads(threadName);
    for (int retry = 0; retry < 100 && !alive.isEmpty(); retry++) {
      try {
        Thread.sleep(20);
      } catch (final InterruptedException e) {
        Thread.currentThread().interrupt();
        break;
      }
      alive = inactivityTimerThreads(threadName);
    }
    return alive;
  }

  private static Set<Thread> liveThreads() {
    return Thread.getAllStackTraces().keySet();
  }

  /**
   * Issue #12025: the engine's list of the databases whose last close left their committed pages to the next open's recovery
   * without forcing them. The Raft snapshot checkpoint forces the data files of the OPEN databases only, on the premise that a
   * closed one was forced when it closed, and a crash-equivalent close (a fence, a wedged flush, a failed fsync) breaks it: its
   * pages may be in the OS cache only, since the WAL of a replicated commit is not forced (#11746) and a follower writes none.
   * The list is what lets the checkpoint see such a database.
   *
   * @author robfrank (ro.franchini@gmail.com)
   */
  @Nested
  class CloseLeftPagesToRecovery {

    @TempDir
    Path tempDir;

    private DatabaseFactory factory;
    private Path            dbPath;

    @BeforeEach
    void setUp() {
      dbPath = tempDir.resolve("closeLeftPages").toAbsolutePath().normalize();
      factory = new DatabaseFactory(dbPath.toString());
    }

    @AfterEach
    void tearDown() {
      LocalDatabase.TEST_AFTER_MARKED_CLOSED_HOOK = null;
      final Database open = DatabaseFactory.getActiveDatabaseInstance(dbPath.toString());
      if (open != null && open.isOpen())
        open.drop();
      else if (factory.exists())
        factory.open().drop();
      factory.close();
    }

    // Regression: #12025
    @Test
    void aCleanCloseIsNotListed() {
      final Database db = createWithData();
      db.close();

      assertThat(listed()).as("a clean close forced every file, so nothing of the database is at risk").isEmpty();
    }

    // Regression: #12025
    @Test
    void aFencedCloseIsListedUntilANewerInstanceForcesTheFiles() {
      final LocalDatabase db = (LocalDatabase) createWithData();
      db.fenceForRecovery("test: issue #12025");
      db.close();

      assertThat(new File(dbPath.toFile(), "database.lck")).as("the fixture: the close was crash-equivalent").exists();
      assertThat(listed()).as("a close that left its pages to the recovery is listed").containsExactly(dbPath);

      final LocalDatabase reopened = (LocalDatabase) factory.open();
      assertThat(listed()).as("opening the database is not enough: its recovered files are not forced yet").containsExactly(dbPath);

      assertThat(reopened.getPageManager().flushAndSyncDatabase(reopened, 5_000L)).isTrue();
      assertThat(listed()).as("the newer instance forced every file the recovery left unsynced").isEmpty();
      assertThat(reopened.query("sql", "SELECT count(*) AS c FROM Doc").next().<Long>getProperty("c")).isEqualTo(10L);
    }

    // Regression: #12025
    @Test
    void aFencedCloseIsUnlistedByTheCleanCloseOfTheNextInstance() {
      final LocalDatabase db = (LocalDatabase) createWithData();
      db.fenceForRecovery("test: issue #12025");
      db.close();
      assertThat(listed()).containsExactly(dbPath);

      factory.open().close();

      assertThat(listed()).as("the next instance recovered the pages and its clean close forced them").isEmpty();
    }

    // Regression: #12025
    @Test
    void aFencedCloseIsUnlistedByTheDropOfTheDatabase() {
      final LocalDatabase db = (LocalDatabase) createWithData();
      db.fenceForRecovery("test: issue #12025");
      db.close();
      assertThat(listed()).containsExactly(dbPath);

      factory.open().drop();

      assertThat(listed()).as("a dropped database has nothing left to lose").isEmpty();
    }

    // Regression: #12025
    @Test
    void aFencedCloseIsForgottenOnceItsDirectoryIsGone() {
      final LocalDatabase db = (LocalDatabase) createWithData();
      db.fenceForRecovery("test: issue #12025");
      db.close();
      assertThat(listed()).containsExactly(dbPath);

      FileUtils.deleteRecursively(dbPath.toFile());

      assertThat(listed()).as("a path with no database left is not reported").isEmpty();
    }

    // Regression: #12025
    /**
     * A checkpoint that skips the instance because it already reports itself closed must find it listed, whichever way the
     * close is going to end: the close decides only afterwards whether it forced the files.
     */
    @Test
    void aCloseInProgressIsListedFromTheMomentTheInstanceReportsItselfClosed() {
      final LocalDatabase db = (LocalDatabase) createWithData();
      final List<Boolean> seen = new ArrayList<>();
      LocalDatabase.TEST_AFTER_MARKED_CLOSED_HOOK = () -> {
        seen.add(db.isOpen());
        seen.add(listed().contains(dbPath));
      };

      db.close();

      assertThat(seen).as("closed, and listed at the same time").containsExactly(false, true);
      assertThat(listed()).as("the close was clean in the end, so it unlisted itself").isEmpty();
    }

    // Regression: #12025
    /** A sync of the instance that is itself closing, or of the one that listed the path, does not unlist it. */
    @Test
    void aSyncOfTheInstanceThatListedThePathDoesNotUnlistIt() {
      final LocalDatabase db = (LocalDatabase) createWithData();
      DatabaseFactory.markClosingWithPagesAtRisk(db);

      assertThat(db.getPageManager().flushAndSyncDatabase(db, 5_000L)).isTrue();

      assertThat(listed()).as("only a NEWER instance, whose open ran the recovery, answers for a listed close").containsExactly(dbPath);
      db.close();
      assertThat(listed()).isEmpty();
    }

    private Database createWithData() {
      final Database db = factory.create();
      db.getSchema().createDocumentType("Doc");
      db.transaction(() -> {
        for (int i = 0; i < 10; i++)
          db.newDocument("Doc").set("v", i).save();
      });
      return db;
    }

    private List<Path> listed() {
      final List<Path> result = new ArrayList<>();
      for (final Path p : DatabaseFactory.getDatabasesClosedWithPagesLeftToRecovery())
        if (p.equals(dbPath))
          result.add(p);
      return result;
    }
  }

  /**
   * Issue #14191: {@code Database.close()} stalled for 20 seconds per async worker when a commit racing the close created the
   * async executor for an index compaction. The executor is created lazily, and the first caller after a commit that crosses
   * {@code arcadedb.indexCompactionMinPagesSchedule} is the index's own after-commit hook. Created after the close decided there
   * was no executor to stop, it was stopped only by the safety net inside the write-locked teardown, which joins workers whose exit
   * path needs the read lock the closer holds.
   * <p>
   * The window is driven deterministically by the test-only hooks of {@link LocalDatabase}: a commit made on the closing thread in
   * the window stands for the commit of another thread that reaches the hook there. The deadlock itself is only a symptom of the
   * executor existing at all, so the tests assert both that no executor is created and that the close is prompt.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class AsyncExecutorCreatedDuringClose {
    private static final String TYPE = "Doc";

    @TempDir
    private Path            tempDir;
    private DatabaseFactory factory;
    private LocalDatabase   database;
    private String          databaseName;

    @AfterEach
    void tearDown() {
      LocalDatabase.TEST_CLOSE_HOOK = null;
      LocalDatabase.TEST_BEFORE_WRITE_LOCKED_TEARDOWN_HOOK = null;
      if (database != null && database.isOpen())
        database.close();
      if (factory != null)
        factory.close();
    }

    // Regression: #14191
    /** Without it the other tests could pass for the wrong reason: the commit they make must reach the compaction hook. */
    @Test
    void theCommitOfTheFixtureCreatesTheExecutorOfAnOpenDatabase() {
      createDatabaseWithALsmIndexThatCompactsAfterTwoPages();
      assertThat(database.getAsyncIfExists()).as("nothing asked for the executor yet").isNull();

      commitRowsCrossingTheCompactionThreshold(0);

      assertThat(database.getAsyncIfExists()).as("the compaction hook of the index creates it, on an open database").isNotNull();
    }

    // Regression: #14191
    @Test
    @Timeout(value = 5, unit = TimeUnit.MINUTES)
    void aCompactionScheduledBeforeTheWriteLockedTeardownCreatesNoExecutorAndTheCloseIsPrompt() {
      createDatabaseWithALsmIndexThatCompactsAfterTwoPages();
      commitPlainRows(0, 10);
      assertThat(database.getAsyncIfExists()).isNull();

      // THE WINDOW OF THE REPORT: AFTER THE CLOSE LOOKED AT THE EXECUTOR AND FOUND NONE, BEFORE IT TAKES THE WRITE LOCK
      LocalDatabase.TEST_BEFORE_WRITE_LOCKED_TEARDOWN_HOOK = () -> commitRowsCrossingTheCompactionThreshold(1000);

      final StallAwareStopwatch watch = StallAwareStopwatch.start();
      database.close();

      assertThat(database.getAsyncIfExists()).as("a close that has started must not get an executor created behind it").isNull();
      assertThat(workersOfTheDatabase()).as("no worker thread is left behind").isZero();
      watch.assertGaveUpWithin(8_000, "the close must not join workers that wait for the write lock it holds (10 s + 10 s each)");

      reopenAndVerify(10 + 400);
    }

    // Regression: #14191
    @Test
    @Timeout(value = 5, unit = TimeUnit.MINUTES)
    void aCompactionScheduledRightAfterTheCloseBeganCreatesNoExecutor() {
      createDatabaseWithALsmIndexThatCompactsAfterTwoPages();

      LocalDatabase.TEST_CLOSE_HOOK = () -> commitRowsCrossingTheCompactionThreshold(0);

      database.close();

      assertThat(database.getAsyncIfExists()).isNull();
      assertThat(workersOfTheDatabase()).isZero();

      reopenAndVerify(400);
    }

    // Regression: #14191
    /** Without it the vector test below could pass for the wrong reason: the commit it makes must reach the vector compaction hook. */
    @Test
    void theCommitOfTheVectorFixtureCreatesTheExecutorOfAnOpenDatabase() {
      createDatabaseWithAVectorIndexThatCompactsEagerly();
      assertThat(database.getAsyncIfExists()).isNull();

      commitVectors(0, 3);

      assertThat(database.getAsyncIfExists()).as("the compaction hook of the vector index creates it, on an open database").isNotNull();
    }

    // Regression: #14191
    @Test
    @Timeout(value = 5, unit = TimeUnit.MINUTES)
    void aVectorIndexCompactionScheduledBeforeTheWriteLockedTeardownCreatesNoExecutor() {
      createDatabaseWithAVectorIndexThatCompactsEagerly();
      LocalDatabase.TEST_BEFORE_WRITE_LOCKED_TEARDOWN_HOOK = () -> commitVectors(0, 3);

      final StallAwareStopwatch watch = StallAwareStopwatch.start();
      database.close();

      assertThat(database.getAsyncIfExists()).as("a close that has started must not get an executor created behind it").isNull();
      assertThat(workersOfTheDatabase()).as("no worker thread is left behind").isZero();
      watch.assertGaveUpWithin(8_000, "the close must not join workers that wait for the write lock it holds (10 s + 10 s each)");
    }

    // Regression: #14191
    @Test
    void anExecutorThatAlreadyExistedStaysReachableWhileTheCloseDrainsIt() {
      createDatabaseWithALsmIndexThatCompactsAfterTwoPages();
      final DatabaseAsyncExecutor existing = database.async();

      final AtomicReference<Object> seenByTheHook = new AtomicReference<>();
      LocalDatabase.TEST_CLOSE_HOOK = () -> seenByTheHook.set(database.async());

      database.close();

      assertThat(seenByTheHook.get()).as("tasks of the drain schedule follow-ups through async(): refused only a creation").isSameAs(existing);
      assertThat(workersOfTheDatabase()).isZero();
    }

    // Regression: #14191
    @Test
    void asyncOfADatabaseThatIsClosingAndHasNoExecutorIsRefused() {
      createDatabaseWithALsmIndexThatCompactsAfterTwoPages();

      final AtomicReference<Throwable> refused = new AtomicReference<>();
      LocalDatabase.TEST_CLOSE_HOOK = () -> {
        try {
          database.async();
        } catch (final Throwable e) {
          refused.set(e);
        }
      };

      database.close();

      assertThat(refused.get()).isInstanceOf(DatabaseIsClosedException.class);
      assertThat(database.getAsyncIfExists()).isNull();
      assertThat(workersOfTheDatabase()).isZero();
    }

    // Regression: #14191
    @Test
    void asyncOfADatabaseThatIsClosingForAReopenIsRefusedAsRetryable() {
      createDatabaseWithALsmIndexThatCompactsAfterTwoPages();

      final AtomicReference<Throwable> refused = new AtomicReference<>();
      LocalDatabase.TEST_CLOSE_HOOK = () -> {
        try {
          database.async();
        } catch (final Throwable e) {
          refused.set(e);
        }
      };

      database.closeForReopen();

      assertThat(refused.get()).isInstanceOf(DatabaseIsReopeningException.class);
      assertThat(database.getAsyncIfExists()).isNull();
      assertThat(workersOfTheDatabase()).isZero();
    }

    // Regression: #14191
    /**
     * The check of the closing flag and the creation of the executor are one step under {@code asyncLock}, and the close takes the
     * lock once after it set the flag: an {@code async()} that read the flag before it was set has finished creating by the time the
     * close reads the executor field, so the close stops it. Without that barrier the close can read "no executor" while the
     * creation is still on its way, which is the report again. The creation in flight is stood for by the test thread, which holds
     * the lock the creation runs under.
     */
    @Test
    @Timeout(value = 5, unit = TimeUnit.MINUTES)
    void theCloseWaitsForAnExecutorCreationThatWasInFlightWhenItBeganAndStopsIt() throws Exception {
      createDatabaseWithALsmIndexThatCompactsAfterTwoPages();

      final ReentrantLock asyncLock = (ReentrantLock) database.asyncLock;
      final Thread closer = new Thread(database::close, "closer-14191");
      asyncLock.lock();
      try {
        closer.start();

        final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (!asyncLock.hasQueuedThread(closer) && System.nanoTime() < deadline)
          Thread.sleep(10);
        assertThat(asyncLock.hasQueuedThread(closer)).as("the close waits for the creation that was in flight when it began").isTrue();

        // THE CREATION FINISHES: THE EXECUTOR IS PUBLISHED BEFORE THE LOCK IS RELEASED, AS async() DOES
        database.async = new DatabaseAsyncExecutorImpl(database, database.getConfiguration());
      } finally {
        asyncLock.unlock();
      }

      closer.join(TimeUnit.SECONDS.toMillis(60));
      assertThat(closer.isAlive()).as("the close finished").isFalse();
      assertThat(database.isOpen()).isFalse();
      assertThat(workersOfTheDatabase()).as("the executor created while the close began was stopped by it").isZero();
    }

    private void createDatabaseWithALsmIndexThatCompactsAfterTwoPages() {
      databaseName = "issue14191";
      factory = new DatabaseFactory(tempDir.resolve(databaseName).toString());
      database = (LocalDatabase) factory.create();
      // ONE WORKER: THE STALL WAS 20 SECONDS TIMES THE NUMBER OF WORKERS, AND THIS KEEPS THE RUN WITHOUT THE FIX SHORT
      database.getConfiguration().setValue(GlobalConfiguration.ASYNC_WORKER_THREADS, 1);
      // READ BY THE MUTABLE INDEX WHEN IT IS CREATED, NOT LATER
      database.getConfiguration().setValue(GlobalConfiguration.INDEX_COMPACTION_MIN_PAGES_SCHEDULE, 2);

      database.transaction(() -> {
        final DocumentType type = database.getSchema().buildDocumentType().withName(TYPE).withTotalBuckets(1).create();
        type.createProperty("key", Type.STRING);
        database.getSchema().buildTypeIndex(TYPE, new String[] { "key" }).withType(Schema.INDEX_TYPE.LSM_TREE).withUnique(false)
            .withPageSize(2048).create();
      });
    }

    private void createDatabaseWithAVectorIndexThatCompactsEagerly() {
      databaseName = "issue14191vectors";
      factory = new DatabaseFactory(tempDir.resolve(databaseName).toString());
      database = (LocalDatabase) factory.create();
      database.getConfiguration().setValue(GlobalConfiguration.ASYNC_WORKER_THREADS, 1);
      // A COMPACTION IS DUE AS SOON AS THE FILE HAS ONE PAGE AND IS NOT SMALLER THAN WHAT ITS LIVE VECTORS NEED
      database.getConfiguration().setValue(GlobalConfiguration.INDEX_COMPACTION_MIN_PAGES_SCHEDULE, 1);
      database.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_COMPACTION_BLOAT_FACTOR, 1);

      database.command("sql", "CREATE DOCUMENT TYPE " + TYPE);
      database.command("sql", "CREATE PROPERTY " + TYPE + ".vector ARRAY_OF_FLOATS");
      database.command("sql", "CREATE INDEX ON " + TYPE + " (vector) LSM_VECTOR METADATA {dimensions: 4, similarity: 'COSINE'}");
    }

    /** 400 rows with long keys in ONE transaction: with 2 KB pages that is far more than the 2 pages the index waits for. */
    private void commitRowsCrossingTheCompactionThreshold(final int firstId) {
      commitPlainRows(firstId, 400);
    }

    private void commitPlainRows(final int firstId, final int count) {
      database.transaction(() -> {
        for (int i = firstId; i < firstId + count; i++)
          database.newDocument(TYPE).set("key", "a-key-long-enough-to-fill-the-pages-of-the-index-" + i).save();
      });
    }

    private void commitVectors(final int firstId, final int count) {
      database.transaction(() -> {
        for (int i = firstId; i < firstId + count; i++)
          database.newDocument(TYPE).set("id", i).set("vector", new float[] { i, i + 1f, i + 2f, i + 3f }).save();
      });
    }

    private void reopenAndVerify(final long expectedRows) {
      factory.close();
      factory = new DatabaseFactory(tempDir.resolve(databaseName).toString());
      database = (LocalDatabase) factory.open();

      assertThat(database.countType(TYPE, true)).as("every committed row survives the close").isEqualTo(expectedRows);
      try (final ResultSet resultSet = database.query("sql", "SELECT count(*) AS c FROM " + TYPE + " WHERE key = ?",
          "a-key-long-enough-to-fill-the-pages-of-the-index-5")) {
        assertThat(resultSet.next().<Long>getProperty("c")).as("the index answers after the reopen").isEqualTo(1L);
      }
    }

    private long workersOfTheDatabase() {
      return Thread.getAllStackTraces().keySet().stream()
          .filter(thread -> thread.getName().startsWith("AsyncExecutor-" + databaseName + "-")).filter(Thread::isAlive).count();
    }
  }
}
