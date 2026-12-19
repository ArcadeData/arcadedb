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

import com.arcadedb.TestHelper;
import com.arcadedb.utility.FileUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.concurrent.atomic.AtomicBoolean;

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

  @Test
  void digestOfAnEncryptedArchiveIsTheOneOfTheFileOnDisk() throws Exception {
    final Backup backup = backup(ARCHIVE_NAME);
    backup.settings.encryptionKey = "secret15629";
    backup.backupDatabase();

    assertThat(Files.readString(DIGEST)).isEqualTo(sha256(ARCHIVE));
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

  private static void assertDirectoryHolds(final String... names) {
    assertThat(DIRECTORY.toFile().list()).containsExactlyInAnyOrder(names);
  }

  private static String sha256(final Path file) throws Exception {
    return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(Files.readAllBytes(file)));
  }
}
