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

import com.arcadedb.GlobalConfiguration;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.lang.reflect.Field;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The deletion queue of {@link FileManager} (issue #14339): a file dropped by a thread that defers its drops leaves the manager
 * at once and the disk only with {@link FileManager#deletePendingDrops()}.
 */
class FileManagerDeferredDropTest {
  private static final int FILE_ID = 3;

  @TempDir
  Path dir;

  private FileManager fileManager;

  @BeforeEach
  void openFileManager() {
    fileManager = new FileManager(dir.toString(), ComponentFile.MODE.READ_WRITE, Set.of(LocalBucket.BUCKET_EXT));
  }

  @AfterEach
  void closeFileManager() {
    fileManager.endDeferringDrops();
    fileManager.close();
  }

  @Test
  void aDeferredDropLeavesTheFileOnDiskAndOutOfTheManager() throws IOException {
    final ComponentFile file = register("T_0", FILE_ID);
    final Path path = pathOf("T_0", FILE_ID);
    final long modificationCount = fileManager.getModificationCount();
    assertThat(fileManager.startRecordingChanges()).isTrue();

    assertThat(dropDeferred(FILE_ID)).isTrue();

    assertThat(fileManager.existsFile(FILE_ID)).isFalse();
    assertThat(fileManager.getFiles().get(FILE_ID)).isNull();
    assertThat(fileManager.getFileByComponentName("T_0")).isNull();
    assertThat(fileManager.getModificationCount()).isGreaterThan(modificationCount);
    assertThat(file.isDropped()).isTrue();
    assertThat(path).exists();

    assertThat(fileManager.hasPendingDrops()).isTrue();
    assertThat(fileManager.getPendingDrops()).containsExactly(path);
    assertThat(fileManager.getPendingDropFileIds()).containsExactly(FILE_ID);
    assertThat(fileManager.isPendingDrop("T_0")).isTrue();
    assertThat(fileManager.isPendingDrop("T_1")).isFalse();
    assertThat(fileManager.isPendingDrop(path)).isTrue();
    assertThat(fileManager.isPendingDrop(pathOf("T_1", FILE_ID))).isFalse();

    assertThat(fileManager.getRecordedChanges()).hasSize(1);
    final FileManager.FileChange change = fileManager.getRecordedChanges().getFirst();
    assertThat(change.create).isFalse();
    assertThat(change.fileId).isEqualTo(FILE_ID);
    assertThat(change.fileName).isEqualTo(path.getFileName().toString());

    assertThat(dropDeferred(FILE_ID)).as("a second drop finds nothing").isFalse();
  }

  /** No sync of the manager reaches the file any more, and it must be whole if the drop is never published. */
  @Test
  void aDeferredDropForcesTheFileToDiskFirst() throws IOException {
    final PaginatedComponentFile file = (PaginatedComponentFile) register("T_0", FILE_ID);
    assertThat(file.isModifiedSinceLastSync()).isTrue();

    dropDeferred(FILE_ID);

    assertThat(file.isModifiedSinceLastSync()).isFalse();
  }

  @Test
  void aFileThatCannotBeForcedToDiskIsNotDropped() throws Exception {
    // THE FAILURE COMES FROM A REAL FSYNC, WHICH THE UNIT-TEST LANES TURN OFF
    GlobalConfiguration.FILE_SYNC.setValue(true);
    try {
      final ComponentFile file = register("T_0", FILE_ID);
      final Field channel = PaginatedComponentFile.class.getDeclaredField("channel");
      channel.setAccessible(true);
      ((FileChannel) channel.get(file)).close();
      Files.delete(pathOf("T_0", FILE_ID));

      assertThatThrownBy(() -> dropDeferred(FILE_ID)).isInstanceOf(IOException.class).hasMessageContaining("forced to disk");

      assertThat(fileManager.getFile(FILE_ID)).isSameAs(file);
      assertThat(file.isDropped()).isFalse();
      assertQueueIsEmpty();
    } finally {
      GlobalConfiguration.FILE_SYNC.reset();
    }
  }

  @Test
  void deletePendingDropsRemovesTheFiles() throws IOException {
    register("T_0", FILE_ID);
    register("T_1", FILE_ID + 1);
    dropDeferred(FILE_ID);
    dropDeferred(FILE_ID + 1);

    assertThat(fileManager.deletePendingDrops()).isTrue();

    assertThat(pathOf("T_0", FILE_ID)).doesNotExist();
    assertThat(pathOf("T_1", FILE_ID + 1)).doesNotExist();
    assertQueueIsEmpty();
    assertThat(fileManager.deletePendingDrops()).as("nothing queued").isTrue();
  }

  @Test
  void aDropAfterTheDeferralEndsIsNotDeferred() throws IOException {
    register("T_0", FILE_ID);
    fileManager.beginDeferringDrops();
    fileManager.endDeferringDrops();

    fileManager.dropFile(FILE_ID);

    assertThat(pathOf("T_0", FILE_ID)).doesNotExist();
    assertQueueIsEmpty();
  }

  @Test
  void aDropOfAnotherThreadIsNotDeferred() throws Exception {
    register("T_0", FILE_ID);
    final Path sideFile = Files.writeString(dir.resolve("side"), "x");
    fileManager.beginDeferringDrops();

    final ExecutorService other = Executors.newSingleThreadExecutor();
    try {
      other.submit(() -> {
        fileManager.dropFile(FILE_ID);
        fileManager.deleteSideFile(sideFile);
        return null;
      }).get(30, TimeUnit.SECONDS);
    } finally {
      other.shutdownNow();
    }

    assertThat(pathOf("T_0", FILE_ID)).doesNotExist();
    assertThat(sideFile).doesNotExist();
    assertQueueIsEmpty();
  }

  @Test
  void droppingOneOfTwoFilesWithTheSameComponentNameKeepsTheOther() throws IOException {
    register("T_0", 3);
    register("T_0", 9);

    fileManager.dropFile(3);
    assertThat(fileManager.getFileByComponentName("T_0")).isNotNull();
    assertThat(fileManager.getFileByComponentName("T_0").getFileId()).isEqualTo(9);

    // THE OTHER WAY ROUND: THE ONE THE NAME MAP HOLDS GOES, AND THE SURVIVOR TAKES THE NAME
    register("T_0", 12);
    assertThat(fileManager.getFileByComponentName("T_0").getFileId()).isEqualTo(12);
    fileManager.dropFile(12);
    assertThat(fileManager.getFileByComponentName("T_0").getFileId()).isEqualTo(9);

    fileManager.dropFile(9);
    assertThat(fileManager.getFileByComponentName("T_0")).isNull();
  }

  @Test
  void aFileThatCannotBeDeletedStaysQueued() throws IOException {
    register("T_0", FILE_ID);
    register("T_1", FILE_ID + 1);
    final Path path = pathOf("T_0", FILE_ID);
    dropDeferred(FILE_ID);
    dropDeferred(FILE_ID + 1);
    Files.delete(path);
    Files.createDirectory(path);
    final Path child = Files.writeString(path.resolve("child"), "x");

    assertThat(fileManager.deletePendingDrops()).isFalse();
    assertThat(fileManager.getPendingDrops()).as("the other file went").containsExactly(path);
    assertThat(fileManager.getPendingDropFileIds()).containsExactly(FILE_ID);

    Files.delete(child);
    assertThat(fileManager.deletePendingDrops()).as("the next call retries").isTrue();
    assertThat(path).doesNotExist();
  }

  @Test
  void aQueuedFileThatIsAlreadyGoneLeavesTheQueue() throws IOException {
    final ComponentFile file = register("T_0", FILE_ID);
    dropDeferred(FILE_ID);
    Files.delete(pathOf("T_0", FILE_ID));

    assertThat(fileManager.deletePendingDrops()).isTrue();
    assertThat(file.isOpen()).isFalse();
    assertQueueIsEmpty();
  }

  @Test
  void closeReleasesQueuedFilesWithoutDeletingThem() throws IOException {
    final ComponentFile file = register("T_0", FILE_ID);
    dropDeferred(FILE_ID);
    assertThat(file.isOpen()).isTrue();

    fileManager.close();

    assertThat(file.isOpen()).isFalse();
    assertThat(pathOf("T_0", FILE_ID)).exists();
    assertQueueIsEmpty();
  }

  /** A second handover would reset the count of the windows that own the file, and delete it under one still reading it. */
  @Test
  void aFileTakenOverByASnapshotWindowIsHandedOverOnceAndStaysQueuedUntilItIsGone() throws IOException {
    final ComponentFile file = register("T_0", FILE_ID);
    final AtomicInteger handovers = new AtomicInteger();
    fileManager.setDroppedFileHandler(dropped -> {
      handovers.incrementAndGet();
      return true;
    });

    dropDeferred(FILE_ID);
    assertThat(handovers.get()).as("queued, not handed over yet").isZero();

    assertThat(fileManager.deletePendingDrops()).isFalse();
    assertThat(fileManager.deletePendingDrops()).isFalse();
    assertThat(handovers.get()).isEqualTo(1);
    assertThat(file.isOpen()).as("the window still reads it").isTrue();
    assertThat(fileManager.getPendingDropFileIds()).containsExactly(FILE_ID);

    // THE LAST WINDOW CLOSES
    file.drop();
    assertThat(fileManager.deletePendingDrops()).isTrue();
    assertThat(handovers.get()).isEqualTo(1);
    assertQueueIsEmpty();
  }

  @Test
  void closeLeavesAFileTakenOverByASnapshotWindowToTheWindow() throws IOException {
    final ComponentFile file = register("T_0", FILE_ID);
    fileManager.setDroppedFileHandler(dropped -> true);
    dropDeferred(FILE_ID);
    assertThat(fileManager.deletePendingDrops()).isFalse();

    fileManager.close();

    assertThat(file.isOpen()).isTrue();
    file.close();
  }

  @Test
  void aSideFileIsQueuedWhenTheThreadDefers() throws IOException {
    final AtomicBoolean handedOver = new AtomicBoolean();
    fileManager.setDroppedFileHandler(dropped -> {
      handedOver.set(true);
      return true;
    });
    final Path sideFile = Files.writeString(dir.resolve("T_0.pq"), "x");
    final Path missing = dir.resolve("missing.pq");
    fileManager.beginDeferringDrops();

    fileManager.deleteSideFile(sideFile);
    fileManager.deleteSideFile(sideFile);
    fileManager.deleteSideFile(missing);

    assertThat(sideFile).exists();
    assertThat(fileManager.getPendingDrops()).containsExactly(sideFile.toAbsolutePath().normalize());
    assertThat(fileManager.isPendingDrop(sideFile)).isTrue();
    assertThat(fileManager.isPendingDrop(missing)).isFalse();
    assertThat(fileManager.getPendingDropFileIds()).as("a side file has no id").isEmpty();

    assertThat(fileManager.deletePendingDrops()).isTrue();
    assertThat(sideFile).doesNotExist();
    assertThat(handedOver.get()).as("no window reads a side file").isFalse();
  }

  @Test
  void aSideFileIsDeletedAtOnceOtherwise() throws IOException {
    final Path sideFile = Files.writeString(dir.resolve("T_0.pq"), "x");

    fileManager.deleteSideFile(sideFile);
    fileManager.deleteSideFile(sideFile);

    assertThat(sideFile).doesNotExist();
    assertQueueIsEmpty();
  }

  /** The graph file of a vector index is both: dropped through the manager, then deleted by its path. */
  @Test
  void aQueuedComponentFileDeletedAsASideFileIsQueuedOnce() throws IOException {
    register("T_0", FILE_ID);
    dropDeferred(FILE_ID);

    fileManager.beginDeferringDrops();
    fileManager.deleteSideFile(pathOf("T_0", FILE_ID));

    assertThat(fileManager.getPendingDrops()).hasSize(1);
    assertThat(fileManager.getPendingDropFileIds()).containsExactly(FILE_ID);
  }

  @Test
  void theIdOfAQueuedFileIsNotReused() throws IOException {
    register("T_0", FILE_ID);
    dropDeferred(FILE_ID);

    assertThat(fileManager.newFileId()).isGreaterThan(FILE_ID);
    assertThatThrownBy(() -> register("T_0", FILE_ID)).isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("waits for its deletion");
    assertThat(fileManager.existsFile(FILE_ID)).isFalse();

    assertThat(fileManager.deletePendingDrops()).isTrue();
    register("T_0", FILE_ID);
    assertThat(fileManager.existsFile(FILE_ID)).isTrue();
  }

  /** A file left behind would share its id with the queued one, and a database with two files of one id does not open. */
  @Test
  void aRefusedFileWithTheIdOfAQueuedOneIsNotCreated() throws IOException {
    register("T_0", FILE_ID);
    dropDeferred(FILE_ID);

    assertThatThrownBy(() -> register("T_1", FILE_ID)).isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("waits for its deletion");

    assertThat(pathOf("T_1", FILE_ID)).doesNotExist();
    assertThat(pathOf("T_0", FILE_ID)).exists();
  }

  private boolean dropDeferred(final int fileId) throws IOException {
    fileManager.beginDeferringDrops();
    try {
      return fileManager.dropFile(fileId);
    } finally {
      fileManager.endDeferringDrops();
    }
  }

  private ComponentFile register(final String componentName, final int fileId) throws IOException {
    return fileManager.getOrCreateFile(fileId, pathOf(componentName, fileId).toString());
  }

  private Path pathOf(final String componentName, final int fileId) {
    return dir.resolve(componentName + "." + fileId + ".65536.v1." + LocalBucket.BUCKET_EXT).toAbsolutePath().normalize();
  }

  private void assertQueueIsEmpty() {
    assertThat(fileManager.hasPendingDrops()).isFalse();
    assertThat(fileManager.getPendingDrops()).isEmpty();
    assertThat(fileManager.getPendingDropFileIds()).isEmpty();
  }
}
