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
package com.arcadedb.schema;

import com.arcadedb.TestHelper;
import com.arcadedb.database.LocalDatabase;
import com.arcadedb.engine.ComponentFile;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A schema or configuration write is a temporary file renamed over the target. A process that dies between the two leaves the
 * temporary file, and nothing removed it: one more file at every such death, for the life of the database (issue #14337). The
 * READ_WRITE open deletes them, and nothing else does.
 */
class InterruptedSchemaWriteTempFilesTest extends TestHelper {

  private File[] tmpFiles() {
    return new File(getDatabasePath()).listFiles((dir, name) -> name.endsWith(".tmp"));
  }

  private File leftover(final String name) throws IOException {
    final File file = new File(getDatabasePath(), name);
    Files.writeString(file.toPath(), "{");
    return file;
  }

  @Test
  void theTemporaryFilesOfInterruptedSchemaWritesAreDeletedAtOpen() throws IOException {
    database.command("sql", "CREATE DOCUMENT TYPE T").close();
    final File schema = new File(getDatabasePath(), LocalSchema.SCHEMA_FILE_NAME);
    final File previous = new File(getDatabasePath(), LocalSchema.SCHEMA_PREV_FILE_NAME);
    assertThat(schema).exists();
    assertThat(previous).exists();

    leftover("schema.json.123456789.tmp");
    leftover("schema.prev.json.987654321.tmp");
    assertThat(tmpFiles()).hasSize(2);

    reopenDatabase();

    assertThat(tmpFiles()).isEmpty();
    // the files the leftovers were staged for are not leftovers of themselves
    assertThat(schema).exists();
    assertThat(previous).exists();
    assertThat(database.getSchema().existsType("T")).isTrue();
  }

  @Test
  void theTemporaryFileOfAnInterruptedConfigurationWriteIsDeletedAtOpen() throws IOException {
    final File configuration = new File(getDatabasePath(), LocalDatabase.CONFIGURATION_FILE_NAME);
    assertThat(configuration).exists();
    final File leftover = leftover("configuration.json.5551234.tmp");

    reopenDatabase();

    assertThat(leftover).doesNotExist();
    assertThat(configuration).exists();
  }

  @Test
  void aTemporaryFileOfAnotherNameIsLeftAlone() throws IOException {
    final File other = leftover("notes.123.tmp");
    final File notRandom = leftover("schema.json.backup.tmp");
    final File otherTarget = leftover("myschema.json.123.tmp");
    final File noRandomPart = leftover("schema.json..tmp");

    reopenDatabase();

    assertThat(other).exists();
    assertThat(notRandom).exists();
    assertThat(otherTarget).exists();
    assertThat(noRandomPart).exists();
  }

  @Test
  void aReadOnlyOpenDeletesNothing() throws IOException {
    final File leftover = leftover("schema.json.123456789.tmp");

    reopenDatabaseInReadOnlyMode();

    assertThat(leftover).exists();

    // and the next READ_WRITE open does (the teardown's integrity check needs a writable database too)
    reopenDatabase();

    assertThat(leftover).doesNotExist();
  }

  /**
   * A schema load also runs on a live database (the full reload of an HA follower), where a write of this process can be
   * in flight: deleting its staging file there would fail that write. Only the open sweeps.
   */
  @Test
  void aSchemaReloadOfALiveDatabaseDeletesNothing() throws IOException {
    database.command("sql", "CREATE DOCUMENT TYPE T").close();
    final File leftover = leftover("schema.json.123456789.tmp");

    ((LocalSchema) database.getSchema().getEmbedded()).load(ComponentFile.MODE.READ_WRITE, true);

    assertThat(leftover).exists();
    assertThat(database.getSchema().existsType("T")).isTrue();
  }
}
