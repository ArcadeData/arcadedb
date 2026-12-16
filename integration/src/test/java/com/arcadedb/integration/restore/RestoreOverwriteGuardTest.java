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
import com.arcadedb.schema.LocalSchema;
import com.arcadedb.utility.FileUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@code -o} replaces the destination of a restore and deletes what it replaced. A directory that holds files but no database (a
 * wrong -d) was replaced like a database: renamed aside after a successful restore and deleted with everything in it.
 */
class RestoreOverwriteGuardTest {
  private static final String BASE = "target/databases/test-restore-overwrite-guard";

  @BeforeEach
  @AfterEach
  void cleanUp() {
    FileUtils.deleteRecursively(new File(BASE));
    TestHelper.checkActiveDatabases();
  }

  private String backup() {
    final Database database = new DatabaseFactory(BASE + "/src").create();
    try {
      database.getSchema().createDocumentType("D");
      new Backup(database, "b.zip").setDirectory(BASE + "/").backupDatabase();
    } finally {
      database.close();
    }
    return "file://" + new File(BASE + "/b.zip").getAbsolutePath();
  }

  /** The refusal comes before anything is extracted: no staging directory is left next to the destination. */
  private static void assertNothingWasStaged() {
    assertThat(new File(BASE).list((dir, name) -> name.contains(".restore-") || name.contains(".replaced-"))).isEmpty();
  }

  @Test
  void aDirectoryThatIsNotADatabaseIsNotReplacedEvenWithOverwrite() throws Exception {
    final String archive = backup();
    final Path precious = new File(BASE + "/precious/sub").toPath();
    Files.createDirectories(precious);
    final Path file = precious.resolve("thesis.txt");
    Files.writeString(file, "years of work");

    assertThatThrownBy(() -> new Restore(new String[] { "-f", archive, "-d", BASE + "/precious", "-o" }).restoreDatabase())
        .hasStackTraceContaining("does not hold a database");

    assertThat(file).exists();
    assertNothingWasStaged();
  }

  /** A subdirectory named like a database file does not make the directory around it a database. */
  @Test
  void aDirectoryWithASubdirectoryNamedLikeTheSchemaIsNotReplacedEvenWithOverwrite() throws Exception {
    final String archive = backup();
    final Path lookalike = new File(BASE + "/precious/" + LocalSchema.SCHEMA_FILE_NAME).toPath();
    Files.createDirectories(lookalike);
    final Path file = lookalike.resolve("notes.txt");
    Files.writeString(file, "years of work");

    assertThatThrownBy(() -> new Restore(new String[] { "-f", archive, "-d", BASE + "/precious", "-o" }).restoreDatabase())
        .hasStackTraceContaining("does not hold a database");

    assertThat(file).exists();
    assertNothingWasStaged();
  }

  @Test
  void aRegularFileIsNotReplacedEvenWithOverwrite() throws Exception {
    final String archive = backup();
    final Path file = new File(BASE + "/thesis.txt").toPath();
    Files.writeString(file, "years of work");

    assertThatThrownBy(() -> new Restore(new String[] { "-f", archive, "-d", BASE + "/thesis.txt", "-o" }).restoreDatabase())
        .hasStackTraceContaining("is not a directory");

    assertThat(file).isRegularFile().hasContent("years of work");
    assertNothingWasStaged();
  }

  /** {@code DatabaseFactory.exists()} takes a directory with only the fallback schema for a database: so does {@code -o}. */
  @Test
  void aDatabaseDirectoryWithOnlyTheFallbackSchemaIsStillReplacedWithOverwrite() throws Exception {
    final String archive = backup();
    final Path database = new File(BASE + "/fallback").toPath();
    Files.createDirectories(database);
    Files.writeString(database.resolve(LocalSchema.SCHEMA_PREV_FILE_NAME), "{}");

    new Restore(new String[] { "-f", archive, "-d", BASE + "/fallback", "-o" }).restoreDatabase();

    try (final Database restored = new DatabaseFactory(BASE + "/fallback").open()) {
      assertThat(restored.getSchema().existsType("D")).isTrue();
    }
  }

  @Test
  void aDatabaseDirectoryIsStillReplacedWithOverwrite() {
    final String archive = backup();

    new Restore(new String[] { "-f", archive, "-d", BASE + "/src", "-o" }).restoreDatabase();

    try (final Database database = new DatabaseFactory(BASE + "/src").open()) {
      assertThat(database.getSchema().existsType("D")).isTrue();
    }
  }

  @Test
  void anEmptyDirectoryIsStillReplacedWithOverwrite() throws Exception {
    final String archive = backup();
    Files.createDirectories(new File(BASE + "/empty").toPath());

    new Restore(new String[] { "-f", archive, "-d", BASE + "/empty", "-o" }).restoreDatabase();

    try (final Database database = new DatabaseFactory(BASE + "/empty").open()) {
      assertThat(database.getSchema().existsType("D")).isTrue();
    }
  }
}
