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
import com.arcadedb.integration.backup.Backup;
import com.arcadedb.utility.FileUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.util.Collections;
import java.util.zip.ZipEntry;
import java.util.zip.ZipFile;
import java.util.zip.ZipOutputStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * An archive that passes the content checks of the restore (a schema, the page file of every declared bucket) but cannot be opened
 * as a database - here one without its dictionary file - was moved to the destination all the same: the restore reported success
 * (or, on a server, failed at the first open, after the swap) and left a directory no open accepts, which aborted the next start of
 * a server that found it among its databases. With {@code -o} the database it replaced was already gone. The restore now opens the
 * staged copy before it moves it, and a copy that does not open leaves the destination as it found it (issue #14829).
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class Issue14829RestoreOpensTheArchiveBeforeItLandsTest {
  private static final String BASE          = "target/databases/issue14829";
  private static final String DATABASE_PATH = BASE + "/source";
  private static final String RESTORED_PATH = BASE + "/restored";
  private static final String ARCHIVE       = "target/issue14829.zip";
  private static final String CUT           = "target/issue14829-no-dictionary.zip";
  private static final int    RECORDS       = 100;

  @BeforeEach
  void buildTheArchives() throws IOException {
    clean();
    try (final Database database = new DatabaseFactory(DATABASE_PATH).create()) {
      database.getSchema().createDocumentType("Doc");
      database.transaction(() -> {
        for (int i = 0; i < RECORDS; i++)
          database.newDocument("Doc").set("id", i).save();
      });
      new Backup(database, ARCHIVE).setVerboseLevel(0).backupDatabase();
    }

    int dictionaries = 0;
    try (final ZipFile in = new ZipFile(ARCHIVE); final ZipOutputStream out = new ZipOutputStream(new FileOutputStream(CUT))) {
      for (final ZipEntry entry : Collections.list(in.entries())) {
        if (entry.getName().endsWith(".dict")) {
          ++dictionaries;
          continue;
        }
        out.putNextEntry(new ZipEntry(entry.getName()));
        in.getInputStream(entry).transferTo(out);
        out.closeEntry();
      }
    }
    assertThat(dictionaries).as("the fixture left the dictionary file out").isEqualTo(1);
  }

  @AfterEach
  void clean() {
    FileUtils.deleteRecursively(new File(BASE));
    new File(ARCHIVE).delete();
    new File(CUT).delete();
  }

  @ParameterizedTest
  @ValueSource(ints = { 0, 3 })
  void anArchiveThatDoesNotOpenIsRefusedAndLeavesNothing(final int threads) {
    assertThatThrownBy(() -> restore(CUT, threads, false)).as("restoreThreads=%d", threads).rootCause()
        .isInstanceOf(RestoreException.class).hasMessageContaining("cannot be opened as a database")
        .hasMessageContaining("Dictionary file not found");

    assertThat(new File(RESTORED_PATH)).as("nothing is restored").doesNotExist();
    assertThat(new File(BASE).list()).as("no staging directory is left behind").containsExactly("source");
    assertThat(DatabaseFactory.getActiveDatabaseInstances()).as("the open that checked the staged copy was closed").isEmpty();
  }

  @ParameterizedTest
  @ValueSource(ints = { 0, 3 })
  void anArchiveThatDoesNotOpenLeavesTheDatabaseItWouldHaveReplaced(final int threads) {
    try (final Database existing = new DatabaseFactory(RESTORED_PATH).create()) {
      existing.getSchema().createDocumentType("Kept");
      existing.transaction(() -> existing.newDocument("Kept").set("id", 1).save());
    }

    assertThatThrownBy(() -> restore(CUT, threads, true)).as("restoreThreads=%d", threads).rootCause()
        .isInstanceOf(RestoreException.class).hasMessageContaining("cannot be opened as a database")
        .hasMessageContaining("Dictionary file not found");

    try (final Database existing = new DatabaseFactory(RESTORED_PATH).open()) {
      assertThat(existing.countType("Kept", true)).as("the database -o would have replaced is intact").isEqualTo(1);
    }
    assertThat(new File(BASE).list()).as("no staging directory is left behind").containsExactlyInAnyOrder("source", "restored");
    assertThat(DatabaseFactory.getActiveDatabaseInstances()).as("the open that checked the staged copy was closed").isEmpty();
  }

  /** The open that checks the staged copy writes nothing to it and releases it: the restored database opens and is complete. */
  @ParameterizedTest
  @ValueSource(ints = { 0, 3 })
  void theCompleteArchiveStillRestores(final int threads) {
    restore(ARCHIVE, threads, false);
    restore(ARCHIVE, threads, true);

    assertThat(new File(RESTORED_PATH).list()).as("the check left no lock file in the restored database").doesNotContain("database.lck");
    try (final Database restored = new DatabaseFactory(RESTORED_PATH).open()) {
      assertThat(restored.countType("Doc", true)).isEqualTo(RECORDS);
    }
    assertThat(new File(BASE).list()).as("no staging directory is left behind").containsExactlyInAnyOrder("source", "restored");
    assertThat(DatabaseFactory.getActiveDatabaseInstances()).as("the open that checked the staged copy was closed").isEmpty();
  }

  /**
   * The staged copy is opened under the name of its staging directory, which is built from the destination's. A destination whose
   * name starts or ends with a dot (the server restores into a dot-prefixed temporary directory) must not make a staging name
   * with "..", which no database can be opened under: every restore into it would be refused.
   */
  @ParameterizedTest
  @ValueSource(strings = { ".dotted", "dotted." })
  void aDestinationNamedWithADotAtAnEndStillRestores(final String name) {
    final String destination = BASE + "/" + name;
    new Restore(new String[] { "-f", ARCHIVE, "-d", destination }).setVerboseLevel(0).restoreDatabase();
    new Restore(new String[] { "-f", ARCHIVE, "-d", destination, "-o" }).setVerboseLevel(0).restoreDatabase();

    try (final Database restored = new DatabaseFactory(destination).open()) {
      assertThat(restored.countType("Doc", true)).isEqualTo(RECORDS);
    }
    assertThat(new File(BASE).list()).as("no staging directory is left behind").containsExactlyInAnyOrder("source", name);
  }

  private static void restore(final String archive, final int threads, final boolean overwrite) {
    final String[] args = overwrite ?
        new String[] { "-f", archive, "-d", RESTORED_PATH, "-o" } :
        new String[] { "-f", archive, "-d", RESTORED_PATH };
    new Restore(args).setRestoreThreads(threads).setVerboseLevel(0).restoreDatabase();
  }
}
