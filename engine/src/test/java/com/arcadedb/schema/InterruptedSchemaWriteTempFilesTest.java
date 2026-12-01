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
import org.junit.jupiter.api.Test;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A schema write is a temporary file renamed over the target. A process that dies between the two leaves the temporary file, and nothing
 * removed it: one more file at every such death, for the life of the database. The open deletes them.
 */
class InterruptedSchemaWriteTempFilesTest extends TestHelper {

  private File[] tmpFiles() {
    return new File(getDatabasePath()).listFiles((dir, name) -> name.endsWith(".tmp"));
  }

  @Test
  void theTemporaryFilesOfInterruptedSchemaWritesAreDeletedAtOpen() throws IOException {
    database.command("sql", "CREATE DOCUMENT TYPE T").close();
    Files.writeString(new File(getDatabasePath(), "schema.json.123456789.tmp").toPath(), "{");
    Files.writeString(new File(getDatabasePath(), "schema.prev.json.987654321.tmp").toPath(), "{");
    assertThat(tmpFiles()).hasSize(2);

    reopenDatabase();

    assertThat(tmpFiles()).isEmpty();
    assertThat(database.getSchema().existsType("T")).isTrue();
  }

  @Test
  void aTemporaryFileOfAnotherNameIsLeftAlone() throws IOException {
    final File other = new File(getDatabasePath(), "notes.123.tmp");
    Files.writeString(other.toPath(), "x");

    reopenDatabase();

    assertThat(other).exists();
  }
}
