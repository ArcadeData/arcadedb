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

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.TestHelper;
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.integration.backup.Backup;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.Type;
import com.arcadedb.utility.FileUtils;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * Restore over a database that keeps its external-property buckets under {@code arcadedb.externalPropertyBucketPath} (issue #16271):
 * the restored copy has them all in its own directory, and did not open with the old ones left on the other path.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class RestoreTieredExternalBucketTest {
  private static final String DATABASE_PATH = "target/databases/RestoreTieredExternalBucketTest";
  private static final String ARCHIVE       = "target/RestoreTieredExternalBucketTest.zip";

  private Path root;
  private File tier;

  @BeforeEach
  void createTieredDatabaseAndBackup() throws IOException {
    cleanUp();
    root = Files.createTempDirectory("arcadedb-tier-");
    GlobalConfiguration.EXTERNAL_PROPERTY_BUCKET_PATH.setValue(root.toString());
    tier = new File(root.toFile(), new File(DATABASE_PATH).getName());

    try (final Database database = new DatabaseFactory(DATABASE_PATH).create()) {
      final DocumentType type = database.getSchema().buildDocumentType().withName("Doc").withTotalBuckets(1).create();
      type.createProperty("blob", Type.STRING).setExternal(true);
      database.transaction(() -> database.newDocument("Doc").set("blob", "backed-up").save());
      new Backup(database, ARCHIVE).setVerboseLevel(0).backupDatabase();
      database.transaction(() -> database.newDocument("Doc").set("blob", "later").save());
    }
    assertThat(tier.list()).hasSize(1);
  }

  @AfterEach
  void removeEverything() {
    GlobalConfiguration.EXTERNAL_PROPERTY_BUCKET_PATH.reset();
    FileUtils.deleteRecursively(root.toFile());
    cleanUp();
    TestHelper.checkActiveDatabases();
  }

  @Test
  void anOverwriteReplacesTheFilesOnTheOtherPathToo() {
    restore(true);

    assertThat(root.toFile().list()).isEmpty();
    try (final Database database = new DatabaseFactory(DATABASE_PATH).open()) {
      assertThat(database.countType("Doc", false)).isEqualTo(1);
      assertThat(database.iterateType("Doc", false).next().asDocument().getString("blob")).isEqualTo("backed-up");
    }
  }

  @Test
  void anOverwriteThatWouldNotOpenBecauseOfTheFilesOfOthersIsRefusedAndChangesNothing() throws IOException {
    final File foreign = new File(tier, "Foreign_0_ext.0.65536.v1.bucket");
    Files.write(foreign.toPath(), new byte[] { 1 });

    assertThatThrownBy(() -> restore(true)).hasStackTraceContaining(foreign.getName());

    assertThat(foreign.delete()).isTrue();
    try (final Database database = new DatabaseFactory(DATABASE_PATH).open()) {
      assertThat(database.countType("Doc", false)).isEqualTo(2);
      database.iterateType("Doc", false).forEachRemaining(r -> assertThat(r.asDocument().getString("blob")).isNotNull());
    }
  }

  @Test
  void aRestoreBesideFilesLeftByAnEarlierDropIsRefused() {
    // AS THE DROP OF A VERSION BEFORE ISSUE #16272 LEFT THEM
    FileUtils.deleteRecursively(new File(DATABASE_PATH));

    assertThatThrownBy(() -> restore(false)).hasStackTraceContaining("Doc_0_ext.");
    assertThat(new File(DATABASE_PATH)).doesNotExist();
    assertThat(tier.list()).hasSize(1);
  }

  /** The path is the one the database is in: its "other" directory is its own. */
  @Test
  void anOverwriteOfADatabaseWithThePathOfItsOwnDirectoryIsNotRefused() {
    GlobalConfiguration.EXTERNAL_PROPERTY_BUCKET_PATH.setValue(new File(DATABASE_PATH).getAbsoluteFile().getParent());

    restore(true);

    try (final Database database = new DatabaseFactory(DATABASE_PATH).open()) {
      assertThat(database.iterateType("Doc", false).next().asDocument().getString("blob")).isEqualTo("backed-up");
    }
  }

  @Test
  void anOverwriteOfADatabaseWithALinkToItsOwnDirectoryIsNotRefused() throws IOException {
    final Path link = root.resolve("link");
    try {
      Files.createSymbolicLink(link, new File(DATABASE_PATH).getAbsoluteFile().getParentFile().toPath());
    } catch (final IOException | UnsupportedOperationException e) {
      assumeTrue(false, "Symbolic links cannot be created here: " + e);
    }
    GlobalConfiguration.EXTERNAL_PROPERTY_BUCKET_PATH.setValue(link.toString());

    restore(true);

    // NOT THROUGH THE ROOT, WHICH IS DELETED WITH WHAT IT HOLDS
    Files.delete(link);
    GlobalConfiguration.EXTERNAL_PROPERTY_BUCKET_PATH.setValue("");
    try (final Database database = new DatabaseFactory(DATABASE_PATH).open()) {
      assertThat(database.iterateType("Doc", false).next().asDocument().getString("blob")).isEqualTo("backed-up");
    }
  }

  private static void restore(final boolean overwrite) {
    final String url = "file://" + new File(ARCHIVE).getAbsolutePath();
    final String[] args = overwrite ?
        new String[] { "-f", url, "-d", DATABASE_PATH, "-o" } :
        new String[] { "-f", url, "-d", DATABASE_PATH };
    new Restore(args).setVerboseLevel(0).restoreDatabase();
  }

  private static void cleanUp() {
    FileUtils.deleteRecursively(new File(DATABASE_PATH));
    FileUtils.deleteFile(new File(ARCHIVE));
  }
}
