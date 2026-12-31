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
import com.arcadedb.schema.LocalSchema;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.utility.FileUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.List;
import java.util.zip.ZipEntry;
import java.util.zip.ZipOutputStream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The names of the creators an archive records for the functions are not kept by the restore: they are of users of the server the backup
 * was made on.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class RestoreFunctionCreatorsTest {
  private static final String DATABASE_PATH = "target/databases/restore-function-creators";
  private static final String RESTORED_PATH = "target/databases/restore-function-creators-restored";
  private static final String ARCHIVE       = "target/restore-function-creators.zip";

  @BeforeEach
  void buildTheArchive() throws IOException {
    clean();
    try (final Database database = new DatabaseFactory(DATABASE_PATH).create()) {
      database.command("sql", "CREATE DOCUMENT TYPE Doc").close();
      database.command("sql", "DEFINE FUNCTION lib.f \"SELECT 7 AS r\" LANGUAGE sql").close();
    }
    TestHelper.checkActiveDatabases();
    archiveWithCreators();
  }

  @AfterEach
  void clean() {
    FileUtils.deleteRecursively(new File(DATABASE_PATH));
    FileUtils.deleteRecursively(new File(RESTORED_PATH));
    new File(ARCHIVE).delete();
  }

  @ParameterizedTest
  @ValueSource(ints = { 0, 3 })
  void theRestoredFunctionsHaveNoCreator(final int threads) throws IOException {
    new Restore(ARCHIVE, RESTORED_PATH).setRestoreThreads(threads).setVerboseLevel(0).restoreDatabase();

    for (final String file : List.of(LocalSchema.SCHEMA_FILE_NAME, LocalSchema.SCHEMA_PREV_FILE_NAME)) {
      final JSONObject library = LocalSchema.parseSchemaJSON(FileUtils.readFileAsString(new File(RESTORED_PATH, file)))
          .getJSONObject("functions").getJSONObject("lib");
      assertThat(library.has("creator")).as(file).isFalse();
      assertThat(library.getJSONObject("functions").getJSONObject("f").has("creator")).as(file).isFalse();
      assertThat(library.getJSONObject("functions").getJSONObject("f").getString("code")).as(file).isEqualTo("SELECT 7 AS r");
    }

    try (final Database restored = new DatabaseFactory(RESTORED_PATH).open()) {
      assertThat(((Number) restored.getSchema().getFunction("lib", "f").execute()).intValue()).isEqualTo(7);
    }
  }

  /** Archives the files of the database, with a creator recorded in the schema and in the previous copy of it. */
  private static void archiveWithCreators() throws IOException {
    final JSONObject schema = LocalSchema.parseSchemaJSON(
        FileUtils.readFileAsString(new File(DATABASE_PATH, LocalSchema.SCHEMA_FILE_NAME)));
    final JSONObject library = schema.getJSONObject("functions").getJSONObject("lib");
    library.put("creator", "alice");
    library.getJSONObject("functions").getJSONObject("f").put("creator", "alice");

    try (final ZipOutputStream out = new ZipOutputStream(new FileOutputStream(ARCHIVE))) {
      for (final File file : new File(DATABASE_PATH).listFiles()) {
        final String name = file.getName();
        if (LocalSchema.SCHEMA_FILE_NAME.equals(name) || LocalSchema.SCHEMA_PREV_FILE_NAME.equals(name))
          continue;
        out.putNextEntry(new ZipEntry(name));
        Files.copy(file.toPath(), out);
        out.closeEntry();
      }
      for (final String name : List.of(LocalSchema.SCHEMA_FILE_NAME, LocalSchema.SCHEMA_PREV_FILE_NAME)) {
        out.putNextEntry(new ZipEntry(name));
        out.write(schema.toString().getBytes(StandardCharsets.UTF_8));
        out.closeEntry();
      }
    }
  }
}
