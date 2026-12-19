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
package com.arcadedb.integration.backup;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.TestHelper;
import com.arcadedb.utility.FileUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.zip.ZipFile;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #15629: every backup archive has a file beside it, {@code <archive>.sha256}, that holds the SHA-256 of its bytes. A digest
 * that is missing is harmless, a digest that belongs to another archive is not, so most of these tests are about the second.
 */
class BackupDigestTest extends TestHelper {
  private static final Path   DIRECTORY    = Path.of("target/backups/issue15629");
  private static final String ARCHIVE_NAME = "digest.zip";
  private static final Path   ARCHIVE      = DIRECTORY.resolve(ARCHIVE_NAME);
  private static final Path   DIGEST       = DIRECTORY.resolve(ARCHIVE_NAME + ".sha256");
  private static final String OTHER_DIGEST = "0123456789abcdef".repeat(4);

  @BeforeEach
  void populate() throws IOException {
    FileUtils.deleteRecursively(DIRECTORY.toFile());
    Files.createDirectories(DIRECTORY);
    database.transaction(() -> {
      database.getSchema().createDocumentType("Doc");
      for (int i = 0; i < 1_000; i++)
        database.newDocument("Doc").set("payload", "payload-" + i).save();
    });
  }

  @AfterEach
  void cleanBackupDirectory() {
    FileUtils.TEST_FILE_SYNC_HOOK = null;
    GlobalConfiguration.FILE_SYNC.reset();
    FileUtils.deleteRecursively(DIRECTORY.toFile());
  }

  @Test
  void digestFileMatchesTheArchive() throws Exception {
    backup(ARCHIVE_NAME).backupDatabase();

    assertThat(Files.readString(DIGEST)).matches("[0-9a-f]{64}").isEqualTo(sha256(ARCHIVE));
    assertDirectoryHolds(ARCHIVE_NAME, ARCHIVE_NAME + ".sha256");
  }

  /** SQL BACKUP DATABASE accepts any name. */
  @Test
  void digestFileIsNamedAfterAnArchiveWithoutZipExtension() throws Exception {
    backup("nightly").backupDatabase();

    assertThat(Files.readString(DIRECTORY.resolve("nightly.sha256"))).isEqualTo(sha256(DIRECTORY.resolve("nightly")));
  }

  /** 0 is the single threaded archive writer, 2 the parallel one. */
  @ParameterizedTest
  @ValueSource(ints = { 0, 2 })
  void digestOfAPlainArchiveIsTheOneOfTheFileOnDisk(final int compressionThreads) throws Exception {
    backup(ARCHIVE_NAME).setCompressionThreads(compressionThreads).backupDatabase();

    assertThat(Files.readString(DIGEST)).isEqualTo(sha256(ARCHIVE));
  }

  /** The salt and the IV in front of the encrypted bytes are part of the file, so they are part of its digest. */
  @ParameterizedTest
  @ValueSource(ints = { 0, 2 })
  void digestOfAnEncryptedArchiveIsTheOneOfTheFileOnDisk(final int compressionThreads) throws Exception {
    final Backup backup = backup(ARCHIVE_NAME).setCompressionThreads(compressionThreads);
    backup.settings.encryptionKey = "secret15629";
    backup.backupDatabase();

    assertThat(Files.readString(DIGEST)).isEqualTo(sha256(ARCHIVE));
  }

  /**
   * The sweep of stale partial archives takes one that is no longer written for what a crash left, so a backup may not spend time
   * on a complete partial archive, as it did when it read it again to hash it. The check runs for every chunk the backup reads.
   */
  @Test
  void theCompleteArchiveIsNotReadAgainToHashIt() throws Exception {
    final AtomicInteger checks = new AtomicInteger();
    final AtomicInteger checksOnACompleteArchive = new AtomicInteger();
    final Backup backup = backup(ARCHIVE_NAME);
    backup.settings.abortCheck = () -> {
      checks.incrementAndGet();
      try (final ZipFile ignored = new ZipFile(ARCHIVE + ".partial")) {
        checksOnACompleteArchive.incrementAndGet();
      } catch (final IOException e) {
        // STILL BEING WRITTEN
      }
    };

    backup.backupDatabase();

    assertThat(checks.get()).as("the check must have run, or this proves nothing").isPositive();
    assertThat(checksOnACompleteArchive.get()).isZero();
  }

  /** The digest is auxiliary: the backup is worth more without one than not at all. */
  @ParameterizedTest
  @ValueSource(booleans = { false, true })
  void aDigestThatCannotBeWrittenDoesNotFailTheBackup(final boolean overwrite) throws Exception {
    if (overwrite) {
      Files.writeString(ARCHIVE, "the previous archive");
      Files.writeString(DIGEST, OTHER_DIGEST);
    }
    final AtomicBoolean failed = new AtomicBoolean();
    onDigestSync(() -> {
      failed.set(true);
      throw new IOException("no space left, injected by issue #15629");
    });

    final Backup backup = backup(ARCHIVE_NAME);
    backup.settings.overwriteFile = overwrite;
    backup.backupDatabase();

    assertThat(failed).as("the fixture must have run, or this proves nothing").isTrue();
    assertDirectoryHolds(ARCHIVE_NAME);
    try (final ZipFile archive = new ZipFile(ARCHIVE.toFile())) {
      assertThat(archive.getEntry("schema.json")).isNotNull();
    }
  }

  /** A digest left by another archive that cannot be removed would be attached to this one: a directory with content is refused. */
  @ParameterizedTest
  @ValueSource(booleans = { false, true })
  void aLeftoverDigestThatCannotBeRemovedFailsTheBackup(final boolean overwrite) throws Exception {
    Files.createDirectories(DIGEST.resolve("not-empty"));
    if (overwrite)
      Files.writeString(ARCHIVE, "the previous archive");

    final Backup backup = backup(ARCHIVE_NAME);
    backup.settings.overwriteFile = overwrite;

    assertThatThrownBy(backup::backupDatabase).isInstanceOf(BackupException.class).hasStackTraceContaining("cannot be removed");
    if (overwrite) {
      assertDirectoryHolds(ARCHIVE_NAME, ARCHIVE_NAME + ".sha256");
      assertThat(Files.readString(ARCHIVE)).as("the previous archive is left as it was").isEqualTo("the previous archive");
    } else
      assertDirectoryHolds(ARCHIVE_NAME + ".sha256");
  }

  /** Not removable after the failed write either: without -o the archive is not published yet, so the backup still fails. */
  @Test
  void aDigestThatCannotBeWrittenNorRemovedFailsTheBackup() throws Exception {
    onDigestSync(() -> {
      Files.delete(DIGEST);
      Files.createDirectories(DIGEST.resolve("not-empty"));
      throw new IOException("injected by issue #15629");
    });

    assertThatThrownBy(() -> backup(ARCHIVE_NAME).backupDatabase()).hasStackTraceContaining("cannot be removed");
    assertDirectoryHolds(ARCHIVE_NAME + ".sha256");
  }

  @Test
  void failedBackupLeavesNoDigestFile() throws Exception {
    final Backup backup = backup(ARCHIVE_NAME);
    backup.settings.abortCheck = () -> {
      throw new IllegalStateException("stopped by issue #15629");
    };

    assertThatThrownBy(backup::backupDatabase).hasStackTraceContaining("stopped by issue #15629");
    assertDirectoryHolds();
  }

  /** With -o the archive cannot take its name: a directory is in the way. Neither the previous digest nor the new one may stay. */
  @Test
  void failedPublicationWithOverwriteLeavesNoDigestFile() throws Exception {
    Files.createDirectories(ARCHIVE.resolve("not-empty"));
    Files.writeString(DIGEST, OTHER_DIGEST);

    final Backup backup = backup(ARCHIVE_NAME);
    backup.settings.overwriteFile = true;

    assertThatThrownBy(backup::backupDatabase).isInstanceOf(BackupException.class);
    assertDirectoryHolds(ARCHIVE_NAME);
  }

  /** The archive of another backup that took the name meanwhile keeps the digest that belongs to it. */
  @Test
  void aBackupThatLosesTheNameLeavesTheDigestOfTheWinner() throws Exception {
    final AtomicBoolean published = new AtomicBoolean();
    final Backup backup = backup(ARCHIVE_NAME);
    backup.settings.abortCheck = () -> {
      if (published.compareAndSet(false, true))
        try {
          Files.writeString(ARCHIVE, "published by another backup");
          Files.writeString(DIGEST, OTHER_DIGEST);
        } catch (final IOException e) {
          throw new UncheckedIOException(e);
        }
    };

    assertThatThrownBy(backup::backupDatabase).hasStackTraceContaining("already exist");

    assertThat(published).as("the fixture must have run, or this proves nothing").isTrue();
    assertThat(Files.readString(ARCHIVE)).isEqualTo("published by another backup");
    assertThat(Files.readString(DIGEST)).isEqualTo(OTHER_DIGEST);
    assertDirectoryHolds(ARCHIVE_NAME, ARCHIVE_NAME + ".sha256");
  }

  @Test
  void overwriteReplacesTheDigest() throws Exception {
    backup(ARCHIVE_NAME).backupDatabase();
    final String previous = Files.readString(DIGEST);

    database.transaction(() -> database.newDocument("Doc").set("payload", "one more").save());
    final Backup overwriting = backup(ARCHIVE_NAME);
    overwriting.settings.overwriteFile = true;
    overwriting.backupDatabase();

    assertThat(Files.readString(DIGEST)).isEqualTo(sha256(ARCHIVE)).isNotEqualTo(previous);
  }

  /** An archive deleted by hand leaves its digest behind: the next archive of that name gets its own. */
  @Test
  void theDigestLeftByADeletedArchiveIsReplaced() throws Exception {
    Files.writeString(DIGEST, OTHER_DIGEST);

    backup(ARCHIVE_NAME).backupDatabase();

    assertThat(Files.readString(DIGEST)).isEqualTo(sha256(ARCHIVE));
  }

  /** The name of a digest file is not available to an archive, or the digest of another backup would replace it. */
  @Test
  void anArchiveCannotBeNamedLikeADigestFile() {
    assertThatThrownBy(() -> backup("digest.zip.sha256").backupDatabase()).hasStackTraceContaining("cannot end in '.sha256'");
    assertDirectoryHolds();
  }

  private Backup backup(final String name) {
    return new Backup(database, name).setDirectory(DIRECTORY.toString()).setVerboseLevel(0);
  }

  private interface IoAction {
    void run() throws IOException;
  }

  /** Runs {@code action} once the digest file has been written and before it is synced. */
  private static void onDigestSync(final IoAction action) {
    GlobalConfiguration.FILE_SYNC.setValue(true);
    FileUtils.TEST_FILE_SYNC_HOOK = path -> {
      if (path.equals(DIGEST.toAbsolutePath()))
        try {
          action.run();
        } catch (final IOException e) {
          throw new UncheckedIOException(e);
        }
    };
  }

  private static void assertDirectoryHolds(final String... names) {
    assertThat(DIRECTORY.toFile().list()).containsExactlyInAnyOrder(names);
  }

  private static String sha256(final Path file) throws Exception {
    return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(Files.readAllBytes(file)));
  }
}
