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
package com.arcadedb.integration.restore;

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.integration.TestHelper;
import com.arcadedb.integration.backup.Backup;
import com.arcadedb.utility.FileUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.Arrays;
import java.util.zip.ZipException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * An archive entry that no longer inflates to the CRC-32 and the size its central directory records is refused by every
 * restore path. The sequential walk reads with {@code ZipInputStream}, which makes both checks; the parallel extractor reads
 * with {@code ZipFile}, which makes neither, so a byte flipped inside a stored or deflated page file was restored as a different
 * page file and the restore reported success.
 * <p>
 * The archive is written without compression (level 0), so the records of the page file are in it as they are and a flipped
 * byte inside one of them is a different record that still inflates: the case no inflater error reveals.
 */
class RestoreEntryChecksumTest {
  private static final String DATABASE_PATH = "target/databases/restore-entry-checksum";
  private static final String RESTORED_PATH = "target/databases/restore-entry-checksum-restored";
  private static final String ARCHIVE       = "target/restore-entry-checksum.zip";
  private static final String CORRUPTED     = "target/restore-entry-checksum-corrupted.zip";
  private static final int    RECORDS       = 500;

  @BeforeEach
  void buildTheArchive() {
    clean();
    try (final Database database = new DatabaseFactory(DATABASE_PATH).create()) {
      database.getSchema().createDocumentType("Doc");
      database.transaction(() -> {
        for (int i = 0; i < RECORDS; i++)
          database.newDocument("Doc").set("id", i).set("payload", marker(i)).save();
      });
      new Backup(database, ARCHIVE).setCompressionLevel(0).setVerboseLevel(0).backupDatabase();
    }
    TestHelper.checkActiveDatabases();
  }

  @AfterEach
  void clean() {
    FileUtils.deleteRecursively(new File(DATABASE_PATH));
    FileUtils.deleteRecursively(new File(RESTORED_PATH));
    new File(ARCHIVE).delete();
    new File(CORRUPTED).delete();
  }

  /** The report: 0 is the sequential walk, the others the parallel extractor with that many threads. */
  @ParameterizedTest
  @ValueSource(ints = { 0, 1, 4 })
  void aFlippedByteInAnEntryIsRefusedWhateverThePath(final int threads) throws Exception {
    Files.write(new File(CORRUPTED).toPath(), flipOneByteOfARecord(Files.readAllBytes(new File(ARCHIVE).toPath())));

    assertThatThrownBy(() -> restore(CORRUPTED, threads)).as("restoreThreads=%d", threads).rootCause()
        .isInstanceOf(ZipException.class).hasMessageContaining("invalid entry CRC");

    assertThat(new File(RESTORED_PATH)).as("a refused restore leaves no database").doesNotExist();
    final String[] leftovers = new File(RESTORED_PATH).getAbsoluteFile().getParentFile()
        .list((dir, name) -> name.startsWith("." + new File(RESTORED_PATH).getName() + ".restore-"));
    assertThat(leftovers).as("a refused restore leaves no staging directory").isEmpty();
  }

  /** The positive control: the same archive, untouched, restores through the same paths with every record. */
  @ParameterizedTest
  @ValueSource(ints = { 0, 1, 4 })
  void theUntouchedArchiveRestoresWhateverThePath(final int threads) {
    restore(ARCHIVE, threads);

    try (final Database restored = new DatabaseFactory(RESTORED_PATH).open()) {
      assertThat(restored.countType("Doc", true)).isEqualTo(RECORDS);
    }
  }

  private static void restore(final String archive, final int threads) {
    new Restore(archive, RESTORED_PATH).setRestoreThreads(threads).setVerboseLevel(0).restoreDatabase();
  }

  private static String marker(final int i) {
    return "CHECKSUM-PROBE-%06d".formatted(i);
  }

  /** Flips one bit inside the payload of a record in the middle of the archive, where the stored page file holds it. */
  private static byte[] flipOneByteOfARecord(final byte[] archive) throws IOException {
    final byte[] needle = marker(RECORDS / 2).getBytes(StandardCharsets.UTF_8);
    final byte[] flipped = Arrays.copyOf(archive, archive.length);
    for (int i = 0; i + needle.length <= flipped.length; i++) {
      if (Arrays.equals(flipped, i, i + needle.length, needle, 0, needle.length)) {
        flipped[i + needle.length - 1] ^= 0x01;
        return flipped;
      }
    }
    throw new IOException("The record is not in the stored archive");
  }
}
