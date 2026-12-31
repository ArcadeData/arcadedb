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
package com.arcadedb.server.ha.raft;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.schema.ExternalBucketFiles;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.utility.FileUtils;
import com.arcadedb.server.ArcadeDBServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.FileSystems;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermission;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assumptions.assumeFalse;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * Covers {@link DeferredDatabaseDeleter}: the directory rename must complete on the calling thread while the
 * recursive delete happens on the deleter's own executor, so the Raft apply loop never pays for the deletion.
 */
class DeferredDatabaseDeleterTest {

  private static final long AWAIT_TIMEOUT_MS = 20_000;

  @TempDir
  private Path                    databasesDirectory;
  private ExecutorService         executor;
  private DeferredDatabaseDeleter deleter;

  @BeforeEach
  void setUp() {
    executor = Executors.newSingleThreadExecutor();
    deleter = new DeferredDatabaseDeleter(executor);
  }

  @AfterEach
  void tearDown() {
    deleter.close();
  }

  private Path createDatabaseDirectory(final String name) throws IOException {
    final Path directory = Files.createDirectories(databasesDirectory.resolve(name));
    Files.writeString(directory.resolve("schema.json"), "{}");
    Files.writeString(Files.createDirectories(directory.resolve("nested")).resolve("bucket_0.bucket"), "payload");
    return directory;
  }

  /** Issue #16272: the external buckets kept on another path are found from the staged directory, also after a crash. */
  @Test
  void theExternalBucketsOnAnotherPathGoWithTheDatabase() throws Exception {
    final Path root = Files.createDirectories(databasesDirectory.resolveSibling("tier-" + System.nanoTime()));
    GlobalConfiguration.EXTERNAL_PROPERTY_BUCKET_PATH.setValue(root.toString());
    try {
      final Path databaseDirectory = createDatabaseDirectory("tiered");
      Files.writeString(databaseDirectory.resolve("schema.json"), "{\"types\":{\"Doc\":{\"externalBuckets\":{\"Doc_0\":\"Doc_0_ext\"}}}}");
      final Path tier = Files.createDirectories(root.resolve("tiered"));
      Files.writeString(databaseDirectory.resolve(ExternalBucketFiles.RECORD_FILE_NAME),
          new JSONObject().put("directories", new JSONArray().put(tier.toString())).toString());
      Files.writeString(tier.resolve("Doc_0_ext.2.65536.v1.bucket"), "payload");
      final Path foreign = tier.resolve("Other_0_ext.9.65536.v1.bucket");
      Files.writeString(foreign, "payload");

      final Path staged = deleter.stageForDeletion(databaseDirectory);
      assertThat(tier.toFile().list()).as("the name is free for a new database").containsExactly(foreign.getFileName().toString());
      assertThat(root.resolve(staged.getFileName()).resolve("Doc_0_ext.2.65536.v1.bucket")).exists();

      deleter.sweepOrphanedStagingDirectories(databasesDirectory);
      awaitGone(staged);
      assertThat(root.toFile().list()).containsExactly("tiered");
    } finally {
      GlobalConfiguration.EXTERNAL_PROPERTY_BUCKET_PATH.reset();
      FileUtils.deleteRecursively(root.toFile());
    }
  }

  /** The process stopped between the rename of the database directory and the moves, or between two of them. */
  @Test
  void theSweepFinishesTheMoveOfTheExternalBucketsACrashCutShort() throws Exception {
    final Path root = Files.createDirectories(databasesDirectory.resolveSibling("tier-" + System.nanoTime()));
    GlobalConfiguration.EXTERNAL_PROPERTY_BUCKET_PATH.setValue(root.toString());
    try {
      final Path tier = Files.createDirectories(root.resolve("tiered"));
      final Path staged = createTieredDirectory(DeferredDatabaseDeleter.STAGING_PREFIX + "tiered-1-1", tier);
      Files.writeString(tier.resolve("Doc_0_ext.2.65536.v1.bucket"), "payload");
      Files.writeString(Files.createDirectories(root.resolve(staged.getFileName())).resolve("Doc_1_ext.3.65536.v1.bucket"), "payload");
      Files.writeString(staged.resolve(ExternalBucketFiles.RECORD_FILE_NAME), new JSONObject().put("directories",
          new JSONArray().put(root.resolve(staged.getFileName()).toString()).put(tier.toString())).toString());

      deleter.sweepOrphanedStagingDirectories(databasesDirectory);
      awaitGone(staged);
      assertThat(root.toFile().list()).isEmpty();
    } finally {
      GlobalConfiguration.EXTERNAL_PROPERTY_BUCKET_PATH.reset();
      FileUtils.deleteRecursively(root.toFile());
    }
  }

  /** The name was taken again since: what is under it is of the new database. */
  @Test
  void theSweepLeavesTheExternalBucketsOfADatabaseCreatedAgainUnderTheName() throws Exception {
    final Path root = Files.createDirectories(databasesDirectory.resolveSibling("tier-" + System.nanoTime()));
    GlobalConfiguration.EXTERNAL_PROPERTY_BUCKET_PATH.setValue(root.toString());
    try {
      final Path tier = Files.createDirectories(root.resolve("tiered"));
      createDatabaseDirectory("tiered");
      final Path staged = createTieredDirectory(DeferredDatabaseDeleter.STAGING_PREFIX + "tiered-1-1", tier);
      final Path file = tier.resolve("Doc_0_ext.2.65536.v1.bucket");
      Files.writeString(file, "payload");

      deleter.sweepOrphanedStagingDirectories(databasesDirectory);
      awaitGone(staged);
      assertThat(file).exists();
    } finally {
      GlobalConfiguration.EXTERNAL_PROPERTY_BUCKET_PATH.reset();
      FileUtils.deleteRecursively(root.toFile());
    }
  }

  /** The staged directory is what says which files are left to delete. */
  @Test
  void theStagedDirectoryStaysUntilItsExternalBucketsAreDeleted() throws Exception {
    final Path root = Files.createDirectories(databasesDirectory.resolveSibling("tier-" + System.nanoTime()));
    GlobalConfiguration.EXTERNAL_PROPERTY_BUCKET_PATH.setValue(root.toString());
    try {
      final Path tier = Files.createDirectories(root.resolve("tiered"));
      final Path file = Files.createDirectories(tier.resolve("Doc_0_ext.2.65536.v1.bucket"));
      // A DIRECTORY WITH AN ENTRY CANNOT BE DELETED AS A FILE, WHOEVER RUNS THE TEST
      Files.writeString(file.resolve("entry"), "payload");
      final Path staged = deleter.stageForDeletion(createTieredDirectory("tiered", tier));
      final Path moved = root.resolve(staged.getFileName()).resolve(file.getFileName());
      assertThat(moved).exists();

      deleter.deleteInBackground(staged);
      // ONE THREAD: DONE AFTER THE DELETION, WHICH close() COULD TAKE OUT OF THE QUEUE BEFORE IT RUNS
      executor.submit(() -> {
      }).get(AWAIT_TIMEOUT_MS, TimeUnit.MILLISECONDS);
      assertThat(staged.resolve("schema.json")).exists();

      Files.delete(moved.resolve("entry"));
      try (final DeferredDatabaseDeleter nextStart = new DeferredDatabaseDeleter()) {
        nextStart.sweepOrphanedStagingDirectories(databasesDirectory);
        awaitGone(staged);
      }
      assertThat(root.toFile().list()).isEmpty();
    } finally {
      GlobalConfiguration.EXTERNAL_PROPERTY_BUCKET_PATH.reset();
      FileUtils.deleteRecursively(root.toFile());
    }
  }

  private Path createTieredDirectory(final String name, final Path tier) throws IOException {
    final Path directory = createDatabaseDirectory(name);
    Files.writeString(directory.resolve("schema.json"),
        "{\"types\":{\"Doc\":{\"externalBuckets\":{\"Doc_0\":\"Doc_0_ext\",\"Doc_1\":\"Doc_1_ext\"}}}}");
    Files.writeString(directory.resolve(ExternalBucketFiles.RECORD_FILE_NAME),
        new JSONObject().put("directories", new JSONArray().put(tier.toString())).toString());
    return directory;
  }

  /** Mirrors the production call site: stage under the caller's lock, queue the deletion outside it. */
  private Path drop(final Path databaseDirectory) {
    final Path staged = deleter.stageForDeletion(databaseDirectory);
    if (staged != null)
      deleter.deleteInBackground(staged);
    return staged;
  }

  private static void awaitGone(final Path path) throws InterruptedException {
    final long deadline = System.currentTimeMillis() + AWAIT_TIMEOUT_MS;
    while (Files.exists(path) && System.currentTimeMillis() < deadline)
      Thread.sleep(20);
    assertThat(path).doesNotExist();
  }

  /**
   * The regression this class exists for: when the deleter's executor cannot run, the source directory is
   * already gone (renamed) but the files are still on disk under the staged name - proving the recursive
   * delete did not run on the calling thread.
   */
  @Test
  void theRenameIsSynchronousAndTheDeletionIsNot() throws Exception {
    final Path databaseDirectory = createDatabaseDirectory("mydb");

    final CountDownLatch gate = new CountDownLatch(1);
    executor.submit(() -> gate.await(AWAIT_TIMEOUT_MS, TimeUnit.MILLISECONDS));

    final Path staged = drop(databaseDirectory);

    assertThat(databaseDirectory).as("the database directory must be gone when the call returns").doesNotExist();
    assertThat(staged).as("the files must still be on disk: the delete is queued, not inline").exists();
    assertThat(staged.resolve("nested").resolve("bucket_0.bucket")).exists();

    gate.countDown();
    awaitGone(staged);
  }

  @Test
  void theStagedDirectoryIsAReservedSiblingOfTheDatabase() throws Exception {
    final Path databaseDirectory = createDatabaseDirectory("mydb");

    final CountDownLatch gate = new CountDownLatch(1);
    executor.submit(() -> gate.await(AWAIT_TIMEOUT_MS, TimeUnit.MILLISECONDS));

    final Path staged = drop(databaseDirectory);

    assertThat(staged.getParent()).isEqualTo(databasesDirectory);
    assertThat(ArcadeDBServer.isReservedDatabaseName(staged.getFileName().toString())).isTrue();
    assertThat(staged.getFileName().toString()).startsWith(DeferredDatabaseDeleter.STAGING_PREFIX + "mydb-");

    gate.countDown();
    awaitGone(staged);
  }

  @Test
  void concurrentDropsOfTheSameNameGetDistinctStagingDirectories() throws Exception {
    final CountDownLatch gate = new CountDownLatch(1);
    executor.submit(() -> gate.await(AWAIT_TIMEOUT_MS, TimeUnit.MILLISECONDS));

    final Path first = drop(createDatabaseDirectory("mydb"));
    final Path second = drop(createDatabaseDirectory("mydb"));

    assertThat(first).isNotEqualTo(second);
    assertThat(first).exists();
    assertThat(second).exists();

    gate.countDown();
    awaitGone(first);
    awaitGone(second);
  }

  @Test
  void aMissingDatabaseDirectoryIsANoOp() {
    assertThat(drop(databasesDirectory.resolve("absent"))).isNull();
  }

  /**
   * When the filesystem cannot rename the directory aside, the directory must still be gone when the call
   * returns - deleted inline, the behaviour that predates the deferral - so the server never reloads a database
   * the cluster dropped.
   */
  @Test
  void aDirectoryThatCannotBeRenamedIsDeletedInline() throws Exception {
    final DeferredDatabaseDeleter unrenamable = new DeferredDatabaseDeleter(executor) {
      @Override
      Path rename(final Path databaseDirectory) {
        return null;
      }
    };
    final Path databaseDirectory = createDatabaseDirectory("mydb");

    assertThat(unrenamable.stageForDeletion(databaseDirectory)).isNull();
    assertThat(databaseDirectory).as("the inline fallback must still remove the directory").doesNotExist();
  }

  /**
   * Issue #12611: the inline fallback only logs what it could not delete, and the call returned {@code null} exactly as
   * after a deletion that worked, so its caller reported as dropped a database whose directory was still there under the
   * name the server loads it from.
   */
  // Regression for #12611
  @Test
  void aDirectoryThatCanBeNeitherRenamedNorDeletedIsReportedNotReturnedAsDeleted() throws Exception {
    assumeTrue(FileSystems.getDefault().supportedFileAttributeViews().contains("posix"), "needs POSIX permissions");
    assumeFalse("root".equals(System.getProperty("user.name")), "root ignores directory permissions");

    final DeferredDatabaseDeleter unrenamable = new DeferredDatabaseDeleter(executor) {
      @Override
      Path rename(final Path databaseDirectory) {
        return null;
      }
    };
    final Path databaseDirectory = createDatabaseDirectory("mydb");
    final Set<PosixFilePermission> original = Files.getPosixFilePermissions(databaseDirectory);
    // its entries cannot be unlinked, so the directory cannot be removed either
    Files.setPosixFilePermissions(databaseDirectory, Set.of(PosixFilePermission.OWNER_READ, PosixFilePermission.OWNER_EXECUTE));
    try {
      assertThatThrownBy(() -> unrenamable.stageForDeletion(databaseDirectory)).isInstanceOf(UncheckedIOException.class)
          .hasMessageContaining(databaseDirectory.toString());
      assertThat(databaseDirectory.resolve("schema.json")).as("precondition: the deletion was refused").exists();
    } finally {
      Files.setPosixFilePermissions(databaseDirectory, original);
    }

    assertThat(unrenamable.stageForDeletion(databaseDirectory)).as("the filesystem takes the deletion again").isNull();
    assertThat(databaseDirectory).doesNotExist();
  }

  /**
   * A full queue must degrade to deleting on the calling thread rather than dropping the directory on the
   * floor: leaking staged directories would grow the disk footprint silently until the next restart sweep.
   */
  @Test
  void aSaturatedQueueDeletesOnTheCallingThread() throws Exception {
    final ThreadPoolExecutor saturated = new ThreadPoolExecutor(1, 1, 0L, TimeUnit.MILLISECONDS,
        new ArrayBlockingQueue<>(1), new ThreadPoolExecutor.AbortPolicy());
    final CountDownLatch gate = new CountDownLatch(1);
    try (final DeferredDatabaseDeleter bounded = new DeferredDatabaseDeleter(saturated)) {
      saturated.execute(() -> {
        try {
          gate.await(AWAIT_TIMEOUT_MS, TimeUnit.MILLISECONDS);
        } catch (final InterruptedException e) {
          Thread.currentThread().interrupt();
        }
      });
      saturated.execute(() -> {
      });

      final Path staged = bounded.stageForDeletion(createDatabaseDirectory("mydb"));
      bounded.deleteInBackground(staged);

      assertThat(staged).as("the rejected deletion must have run before the call returned").doesNotExist();
      // Issue #8856: the database_deleter row counts the delete the submitter ran itself as a caller-runs fallback.
      assertThat(bounded.getPoolStats().callerRunFallbacks()).isEqualTo(1);
      assertThat(bounded.getPoolStats().queueCapacityRemaining()).isZero();
      gate.countDown();
    }
  }

  @Test
  void theSweepRemovesOrphanedStagingDirectoriesAndNothingElse() throws Exception {
    final Path orphan = Files.createDirectories(
        databasesDirectory.resolve(DeferredDatabaseDeleter.STAGING_PREFIX + "gone-1234"));
    Files.writeString(orphan.resolve("schema.json"), "{}");
    final Path liveDatabase = createDatabaseDirectory("mydb");
    final Path raftDirectory = Files.createDirectories(databasesDirectory.resolve(".raft"));

    deleter.sweepOrphanedStagingDirectories(databasesDirectory);

    awaitGone(orphan);
    assertThat(liveDatabase).exists();
    assertThat(raftDirectory).exists();
  }

  @Test
  void theSweepToleratesAMissingDatabasesDirectory() {
    deleter.sweepOrphanedStagingDirectories(databasesDirectory.resolve("absent"));
  }
}
