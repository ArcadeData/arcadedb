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

import com.arcadedb.exception.DatabaseIsClosedException;
import com.arcadedb.exception.DatabaseOperationException;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.utility.FileUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.condition.DisabledOnOs;
import org.junit.jupiter.api.condition.OS;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.nio.file.Path;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * Covers {@link LocalDatabase#closeForDrop()}, the close half of {@link LocalDatabase#drop()} split out so a
 * caller can remove the files itself - for example by renaming the directory aside and deleting it off the
 * calling thread.
 */
class LocalDatabaseCloseForDropTest {

  @TempDir
  private Path          tempDir;
  private LocalDatabase database;

  @AfterEach
  void tearDown() {
    if (database != null && database.isOpen())
      database.close();
  }

  private LocalDatabase createDatabase() {
    final LocalDatabase db = (LocalDatabase) new DatabaseFactory(tempDir.resolve("mydb").toString()).create();
    db.transaction(() -> {
      db.getSchema().createDocumentType("Doc");
      db.newDocument("Doc").set("name", "first").save();
    });
    return db;
  }

  @Test
  void closeForDropClosesTheDatabaseButKeepsTheFiles() {
    database = createDatabase();
    final File databaseDirectory = new File(database.getDatabasePath());

    database.closeForDrop();

    assertThat(database.isOpen()).isFalse();
    assertThat(databaseDirectory).as("closeForDrop must leave the files for the caller to remove").exists();
    assertThat(new File(databaseDirectory, "schema.json")).exists();
  }

  @Test
  void aDatabaseClosedForDropCanBeReopened() {
    database = createDatabase();
    final String databasePath = database.getDatabasePath();

    database.closeForDrop();

    database = (LocalDatabase) new DatabaseFactory(databasePath).open();
    assertThat(database.countType("Doc", true)).isEqualTo(1);
  }

  @Test
  void dropStillRemovesTheFiles() {
    database = createDatabase();
    final File databaseDirectory = new File(database.getDatabasePath());

    database.drop();

    assertThat(database.isOpen()).isFalse();
    assertThat(databaseDirectory).doesNotExist();
  }

  @Test
  void closeForDropIsRejectedInsideATransaction() {
    database = createDatabase();
    database.begin();
    try {
      assertThatThrownBy(() -> database.closeForDrop()).isInstanceOf(DatabaseOperationException.class);
    } finally {
      database.rollback();
    }
  }

  /**
   * {@code LocalDatabase.drop()} closed the instance, which released its path in the factory's registry, and only then deleted the
   * files. A {@code create()} or {@code open()} of the same path in that window built an instance over the files being deleted, and
   * the delete took them from under it: a torn directory (a schema file and a bucket, no dictionary, no WAL) that could be neither
   * opened ("Dictionary file not found") nor created ("already exists"), or a create failing with FileNotFoundException on its own
   * WAL. The path is now held until the files are gone, and a caller in the window is refused as an active instance.
   */
  @Nested
  class DropKeepsThePathUntilItsFilesAreGone {
    private static final String PATH = "target/databases/DropKeepsThePathUntilItsFilesAreGone";

    private ExecutorService executor;

    @BeforeEach
    void setUp() {
      FileUtils.deleteRecursively(new File(PATH));
      try (final Database db = new DatabaseFactory(PATH).create()) {
        db.command("sql", "CREATE DOCUMENT TYPE T");
        db.transaction(() -> {
          for (int i = 0; i < 10; i++)
            db.newDocument("T").set("i", i).save();
        });
      }
      executor = Executors.newSingleThreadExecutor();
    }

    @AfterEach
    void tearDown() {
      LocalDatabase.TEST_AFTER_DROP_CLOSE_HOOK = null;
      LocalDatabase.TEST_CLOSE_HOOK = null;
      LocalDatabase.TEST_AFTER_MARKED_CLOSED_HOOK = null;
      executor.shutdownNow();
      final Database leftOpen = DatabaseFactory.getActiveDatabaseInstance(PATH);
      if (leftOpen != null && leftOpen.isOpen())
        leftOpen.close();
      FileUtils.deleteRecursively(new File(PATH));
    }

    // Regression: #12808
    @Test
    @Timeout(60)
    void anOpenOrCreateWhileTheFilesAreBeingDeletedIsRefusedAndTheDirectoryIsLeftToTheDrop() throws Exception {
      final DatabaseInternal db = (DatabaseInternal) new DatabaseFactory(PATH).open();
      final CountDownLatch closed = new CountDownLatch(1);
      final CountDownLatch release = new CountDownLatch(1);
      LocalDatabase.TEST_AFTER_DROP_CLOSE_HOOK = dropping -> {
        if (dropping != db.getEmbedded())
          return;
        closed.countDown();
        try {
          release.await();
        } catch (final InterruptedException e) {
          Thread.currentThread().interrupt();
        }
      };

      final Future<?> drop = executor.submit(() -> {
        db.drop();
        return null;
      });
      assertThat(closed.await(30, TimeUnit.SECONDS)).isTrue();
      try {
        // THE WINDOW: THE INSTANCE IS CLOSED AND ITS FILES ARE STILL THERE
        assertThat(db.isOpen()).isFalse();
        assertThat(new File(PATH, "schema.json")).exists();

        assertThatThrownBy(() -> new DatabaseFactory(PATH).open()).isInstanceOf(DatabaseOperationException.class)
            .hasMessageContaining("Found active instance");
        assertThatThrownBy(() -> new DatabaseFactory(PATH).create()).isInstanceOf(DatabaseOperationException.class)
            .hasMessageContaining("Found active instance");
      } finally {
        release.countDown();
      }
      drop.get(30, TimeUnit.SECONDS);

      assertThat(new File(PATH)).doesNotExist();
      assertThat(DatabaseFactory.getActiveDatabaseInstance(PATH)).isNull();

      // THE PATH IS FREE AGAIN, AND WHAT IS CREATED ON IT IS A COMPLETE DATABASE
      try (final Database recreated = new DatabaseFactory(PATH).create()) {
        recreated.command("sql", "CREATE DOCUMENT TYPE U");
        recreated.transaction(() -> recreated.newDocument("U").set("i", 1).save());
        assertThat(recreated.countType("U", false)).isEqualTo(1);
      }
      try (final Database reopened = new DatabaseFactory(PATH).open()) {
        assertThat(reopened.getSchema().existsType("T")).isFalse();
        assertThat(reopened.countType("U", false)).isEqualTo(1);
      }
    }

    // Regression: #12808
    @Test
    @Timeout(60)
    void aDropRefusedInATransactionLeavesTheDatabaseOpenAndRegistered() {
      final Database db = new DatabaseFactory(PATH).open();
      db.begin();
      try {
        assertThatThrownBy(db::drop).isInstanceOf(DatabaseOperationException.class).hasMessageContaining("in transaction");
        assertThat(db.isOpen()).isTrue();
        assertThat(DatabaseFactory.getActiveDatabaseInstance(PATH)).isSameAs(db);
      } finally {
        db.rollback();
      }

      db.drop();
      assertThat(new File(PATH)).doesNotExist();
      assertThat(DatabaseFactory.getActiveDatabaseInstance(PATH)).isNull();
    }

    // Regression: #12808
    @Test
    @Timeout(60)
    void closeForDropStillReleasesThePathAtOnceBecauseItsCallerOwnsTheFiles() {
      final Database db = new DatabaseFactory(PATH).open();
      ((DatabaseInternal) db).closeForDrop();

      assertThat(DatabaseFactory.getActiveDatabaseInstance(PATH)).isNull();
      assertThat(new File(PATH, "schema.json")).exists();
    }

    // Regression: #12808
    @Test
    @Timeout(60)
    void aDropOfAnInstanceClosedEarlierLeavesTheRegistrationOfTheInstanceOpenedSinceAlone() {
      final Database stale = new DatabaseFactory(PATH).open();
      stale.close();
      final Database live = new DatabaseFactory(PATH).open();

      // THE STALE HANDLE'S REFUSED DROP MUST NOT TOUCH THE REGISTRATION OF THE INSTANCE OPENED SINCE ON THE SAME PATH
      assertThatThrownBy(stale::drop).isInstanceOf(DatabaseIsClosedException.class);

      assertThat(DatabaseFactory.getActiveDatabaseInstance(PATH)).isSameAs(live);
      assertThatThrownBy(() -> new DatabaseFactory(PATH).open()).isInstanceOf(DatabaseOperationException.class)
          .hasMessageContaining("Found active instance");
      assertThat(live.isOpen()).isTrue();
      live.close();
    }

    // Regression: #12808
    @Test
    @Timeout(60)
    void aDropRefusedWhileAConcurrentCloseTearsTheInstanceDownLeavesNothingRegistered() throws Exception {
      final DatabaseInternal db = (DatabaseInternal) new DatabaseFactory(PATH).open();
      final Database embedded = db.getEmbedded();
      final Future<?>[] refusedDrop = new Future<?>[1];
      // INSIDE THE CLOSE, WITH THE INSTANCE ALREADY MARKED CLOSED: A DROP ON ANOTHER THREAD IS REFUSED, AND ITS INTENT TO KEEP THE
      // REGISTRATION MUST NOT REACH THE CLOSE, OR THE CLOSE LEAVES ITS UNREGISTRATION TO A DROP THAT NEVER GETS TO DO IT
      LocalDatabase.TEST_AFTER_MARKED_CLOSED_HOOK = () -> {
        if (refusedDrop[0] != null)
          return;
        refusedDrop[0] = executor.submit(() -> {
          db.drop();
          return null;
        });
        try {
          refusedDrop[0].get(30, TimeUnit.SECONDS);
        } catch (final Exception ignored) {
          // ASSERTED BELOW
        }
      };

      db.close();

      assertThat(refusedDrop[0]).isNotNull();
      assertThatThrownBy(() -> refusedDrop[0].get()).hasCauseInstanceOf(DatabaseIsClosedException.class);
      assertThat(embedded.isOpen()).isFalse();
      assertThat(DatabaseFactory.getActiveDatabaseInstance(PATH)).isNull();
      assertThat(new File(PATH, "schema.json")).exists();

      try (final Database reopened = new DatabaseFactory(PATH).open()) {
        assertThat(reopened.countType("T", false)).isEqualTo(10);
      }
    }

    // Regression: #12808
    @Test
    @Timeout(60)
    void aDropThatLosesTheCloseToAConcurrentCloseLeavesNothingRegistered() throws Exception {
      final DatabaseInternal db = (DatabaseInternal) new DatabaseFactory(PATH).open();
      final CountDownLatch insideClose = new CountDownLatch(1);
      final CountDownLatch releaseClose = new CountDownLatch(1);
      LocalDatabase.TEST_CLOSE_HOOK = () -> {
        insideClose.countDown();
        try {
          releaseClose.await(30, TimeUnit.SECONDS);
        } catch (final InterruptedException e) {
          Thread.currentThread().interrupt();
        }
      };

      final Thread closer = new Thread(db::close, "issue12808-closer");
      closer.start();
      final Thread dropper;
      try {
        assertThat(insideClose.await(30, TimeUnit.SECONDS)).isTrue();
        // THE CLOSE HOLDS THE CLOSING CAS BUT HAS TORN NOTHING DOWN YET: THE DROP PASSES ITS CHECKS AND WAITS FOR THE CLOSE
        dropper = new Thread(db::drop, "issue12808-dropper");
        dropper.start();
        final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (dropper.getState() != Thread.State.WAITING && dropper.isAlive() && System.nanoTime() < deadline)
          Thread.onSpinWait();
      } finally {
        releaseClose.countDown();
      }
      closer.join(30_000);
      dropper.join(30_000);
      assertThat(closer.isAlive()).isFalse();
      assertThat(dropper.isAlive()).isFalse();

      assertThat(db.isOpen()).isFalse();
      assertThat(DatabaseFactory.getActiveDatabaseInstance(PATH)).isNull();
      assertThat(new File(PATH)).doesNotExist();
    }

    // Regression: #12808
    @Test
    @Timeout(60)
    void aDropWhoseTeardownFailsAfterMarkingTheInstanceClosedReleasesThePath() {
      final DatabaseInternal db = (DatabaseInternal) new DatabaseFactory(PATH).open();
      LocalDatabase.TEST_AFTER_MARKED_CLOSED_HOOK = () -> {
        throw new IllegalStateException("issue #12808: teardown failure after the instance is marked closed");
      };

      // THE DROP PROPAGATES THE FAILURE AND DELETES NOTHING, AND THE CLOSED INSTANCE IS NOT LEFT IN THE REGISTRY (#8316)
      assertThatThrownBy(db::drop).hasStackTraceContaining("teardown failure after the instance is marked closed");
      LocalDatabase.TEST_AFTER_MARKED_CLOSED_HOOK = null;

      assertThat(db.isOpen()).isFalse();
      assertThat(DatabaseFactory.getActiveDatabaseInstance(PATH)).isNull();
      assertThat(new File(PATH, "schema.json")).exists();
    }
  }

  /**
   * {@code LocalDatabase.drop()} closed the instance, ran the recursive delete, which only logs a WARNING for what it cannot remove,
   * and returned normally. A drop that left the files behind (an entry owned by another user, a read-only entry, a volume that refuses
   * the unlink, a file held open on Windows) was reported as done while the database was still on disk: {@code create()} of the path
   * was refused as "already exists" and {@code open()} brought the dropped data back. The drop now fails when files are left.
   * <p>
   * A read-only directory stands for every cause: POSIX only, and skipped where the permission is not enforced (running as root).
   *
   * @author lvca (l.garulli@arcadedata.com)
   */
  @DisabledOnOs(OS.WINDOWS)
  @Nested
  class DropReportsUndeletedFiles {
    private static final String PARENT = "target/databases/DropReportsUndeletedFiles";
    private static final String PATH   = PARENT + "/db";

    @BeforeEach
    void setUp() {
      FileUtils.deleteRecursively(new File(PARENT));
      try (final Database db = new DatabaseFactory(PATH).create()) {
        db.getSchema().createDocumentType("T");
        db.transaction(() -> db.newDocument("T").set("k", 1).save());
      }
    }

    @AfterEach
    void tearDown() {
      new File(PARENT).setExecutable(true);
      new File(PARENT).setWritable(true);
      new File(PATH).setReadable(true);
      new File(PATH).setWritable(true);
      final Database leftOpen = DatabaseFactory.getActiveDatabaseInstance(PATH);
      if (leftOpen != null && leftOpen.isOpen())
        leftOpen.drop();
      FileUtils.deleteRecursively(new File(PARENT));
    }

    // Regression: #12865
    @Test
    @Timeout(60)
    void aDropThatCannotDeleteTheFilesFailsAndReleasesThePath() {
      final DatabaseFactory factory = new DatabaseFactory(PATH);
      final Database db = factory.open();
      final File directory = new File(PATH);

      directory.setWritable(false);
      try {
        assumeTrue(!directory.canWrite(), "the directory cannot be made read-only here (running as root?)");

        assertThatThrownBy(db::drop).isInstanceOf(DatabaseOperationException.class)
            .hasMessageContaining("was closed but its files could not be deleted").hasMessageContaining("schema.json");
      } finally {
        directory.setWritable(true);
      }

      // THE INSTANCE IS CLOSED AND THE PATH IS RELEASED, WHATEVER BECAME OF THE DELETE
      assertThat(db.isOpen()).isFalse();
      assertThat(DatabaseFactory.getActiveDatabaseInstance(PATH)).isNull();

      // WHAT THE DROP COULD NOT DELETE IS STILL A DATABASE, AND THE CALLER WAS TOLD SO: IT OPENS AGAIN, AND A DROP THAT CAN DELETE IT
      // REMOVES IT
      assertThat(factory.exists()).isTrue();
      final Database reopened = new DatabaseFactory(PATH).open();
      // READ THE RECORD ITSELF: countType() CAN ANSWER FROM THE CACHED BUCKET COUNTER
      try (final ResultSet rows = reopened.query("sql", "SELECT k FROM T")) {
        assertThat(rows.hasNext()).isTrue();
        assertThat(rows.next().<Integer>getProperty("k")).isEqualTo(1);
        assertThat(rows.hasNext()).isFalse();
      }
      reopened.drop();

      assertThat(directory).doesNotExist();
      assertThat(DatabaseFactory.getActiveDatabaseInstance(PATH)).isNull();
    }

    // Regression: #12865
    @Test
    @Timeout(60)
    void aDirectoryLeftBehindWhoseContentCannotBeListedIsAFailedDrop() {
      final Database db = new DatabaseFactory(PATH).open();
      final File directory = new File(PATH);

      // NEITHER READABLE NOR WRITABLE: THE DELETE CANNOT LIST NOR REMOVE ANYTHING, AND list() ANSWERS NULL, WHICH IS NOT "EMPTY"
      directory.setReadable(false);
      directory.setWritable(false);
      try {
        assumeTrue(!directory.canRead() && !directory.canWrite(), "the directory cannot be made unreadable here (running as root?)");

        assertThatThrownBy(db::drop).isInstanceOf(DatabaseOperationException.class)
            .hasMessageContaining("was closed but its files could not be deleted").hasMessageContaining("cannot be inspected");
      } finally {
        directory.setReadable(true);
        directory.setWritable(true);
      }

      assertThat(DatabaseFactory.getActiveDatabaseInstance(PATH)).isNull();
      assertThat(new DatabaseFactory(PATH).exists()).isTrue();
    }

    // Regression: #12865
    @Test
    @Timeout(60)
    void aDirectoryHiddenByAnAncestorWithoutSearchPermissionIsAFailedDrop() {
      final Database db = new DatabaseFactory(PATH).open();
      final File parent = new File(PARENT);

      // THE PARENT DENIES SEARCH: File.exists() ANSWERS FALSE FOR THE DATABASE DIRECTORY, THE DELETE SKIPS IT, AND THE FILES STAY
      parent.setExecutable(false);
      try {
        assumeTrue(!new File(PATH).exists(), "search permission is not enforced here (running as root?)");

        assertThatThrownBy(db::drop).isInstanceOf(DatabaseOperationException.class)
            .hasMessageContaining("was closed but its files could not be deleted").hasMessageContaining("cannot be inspected");
      } finally {
        parent.setExecutable(true);
      }

      assertThat(DatabaseFactory.getActiveDatabaseInstance(PATH)).isNull();
      assertThat(new DatabaseFactory(PATH).exists()).isTrue();
    }

    // Regression: #12865
    @Test
    @Timeout(60)
    void anEmptyDirectoryLeftBehindIsNotAFailedDrop() {
      final Database db = new DatabaseFactory(PATH).open();
      final File parent = new File(PARENT);
      final File directory = new File(PATH);

      // THE FILES CAN BE DELETED BUT NOT THE DIRECTORY ITSELF, AS FOR A MOUNT POINT: NO DATABASE IS LEFT, SO THE DROP SUCCEEDS
      parent.setWritable(false);
      try {
        assumeTrue(!parent.canWrite(), "the directory cannot be made read-only here (running as root?)");

        db.drop();
      } finally {
        parent.setWritable(true);
      }

      assertThat(directory).isDirectory();
      assertThat(directory.list()).isEmpty();
      assertThat(DatabaseFactory.getActiveDatabaseInstance(PATH)).isNull();
      assertThat(new DatabaseFactory(PATH).exists()).isFalse();

      try (final Database recreated = new DatabaseFactory(PATH).create()) {
        assertThat(recreated.getSchema().existsType("T")).isFalse();
      }
    }
  }
}
