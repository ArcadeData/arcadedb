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
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.LocalSchema;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.utility.FileUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.List;
import java.util.zip.ZipEntry;
import java.util.zip.ZipFile;
import java.util.zip.ZipOutputStream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The names of the creators an archive records are not kept by the restore: they are of users of the server the backup was made on.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class RestoreDropsRecordedCreatorsTest {
  private static final String       DATABASE_PATH = "target/databases/restore-creators";
  private static final String       RESTORED_PATH = "target/databases/restore-creators-restored";
  private static final String       ARCHIVE       = "target/restore-creators.zip";
  private static final String       EDITED        = "target/restore-creators-edited.zip";
  private static final List<String> SECTIONS      = List.of("triggers", "materializedViews", "continuousAggregates");

  @BeforeEach
  void buildTheArchive() throws IOException {
    clean();
    try (final Database database = new DatabaseFactory(DATABASE_PATH).create()) {
      database.command("sql", "CREATE DOCUMENT TYPE Doc").close();
      database.command("sql", "CREATE PROPERTY Doc.code STRING (default uuid())").close();
      database.command("sql", "CREATE DOCUMENT TYPE Log").close();
      database.command("sql", "CREATE TIMESERIES TYPE Sensor TIMESTAMP ts TAGS (id STRING) FIELDS (temperature DOUBLE)").close();
      database.command("sql", "CREATE TRIGGER T AFTER CREATE ON TYPE Doc EXECUTE SQL 'INSERT INTO Log SET name = $record.name'").close();
      database.command("sql", "CREATE MATERIALIZED VIEW V AS SELECT name FROM Doc").close();
      database.command("sql", "CREATE CONTINUOUS AGGREGATE A AS SELECT id, ts.timeBucket('1h', ts) AS hour, avg(temperature) AS t "
          + "FROM Sensor GROUP BY id, hour").close();
      new Backup(database, ARCHIVE).setVerboseLevel(0).backupDatabase();
    }
    TestHelper.checkActiveDatabases();
    recordCreators();
  }

  @AfterEach
  void clean() {
    FileUtils.deleteRecursively(new File(DATABASE_PATH));
    FileUtils.deleteRecursively(new File(RESTORED_PATH));
    new File(ARCHIVE).delete();
    new File(EDITED).delete();
  }

  @ParameterizedTest
  @ValueSource(ints = { 0, 3 })
  void theRestoredDefinitionsHaveNoCreator(final int threads) throws IOException {
    restore(threads);

    for (final String file : List.of(LocalSchema.SCHEMA_FILE_NAME, LocalSchema.SCHEMA_PREV_FILE_NAME)) {
      final JSONObject schema = LocalSchema.parseSchemaJSON(FileUtils.readFileAsString(new File(RESTORED_PATH, file)));
      for (final String section : SECTIONS) {
        assertThat(schema.getJSONObject(section).keySet()).as(file + " " + section).hasSize(1);
        for (final String name : schema.getJSONObject(section).keySet())
          assertThat(schema.getJSONObject(section).getJSONObject(name).has("creator")).as(file + " " + name).isFalse();
      }
      assertThat(defaultedProperty(schema).has("defaultCreator")).as(file).isFalse();
      assertThat(defaultedProperty(schema).getString("default")).as(file).isEqualTo("uuid()");
    }
  }

  @Test
  void theRestoredTriggerViewAndDefaultWork() {
    restore(0);

    try (final Database restored = new DatabaseFactory(RESTORED_PATH).open()) {
      restored.transaction(() -> restored.command("sql", "INSERT INTO Doc SET name = 'a'").close());
      assertThat(restored.countType("Log", true)).isEqualTo(1);
      restored.command("sql", "REFRESH MATERIALIZED VIEW V").close();
      assertThat(restored.countType("V", true)).isEqualTo(1);
      try (final ResultSet rs = restored.query("sql", "SELECT code FROM Doc")) {
        assertThat(rs.next().<String>getProperty("code")).hasSize(36);
      }
    }
  }

  private static JSONObject defaultedProperty(final JSONObject schema) {
    return schema.getJSONObject("types").getJSONObject("Doc").getJSONObject("properties").getJSONObject("code");
  }

  private static void restore(final int threads) {
    new Restore(EDITED, RESTORED_PATH).setRestoreThreads(threads).setVerboseLevel(0).restoreDatabase();
  }

  /** Copies the archive with a creator recorded for every definition, in the schema and in the previous copy of it. */
  private static void recordCreators() throws IOException {
    try (final ZipFile in = new ZipFile(ARCHIVE); final ZipOutputStream out = new ZipOutputStream(new FileOutputStream(EDITED))) {
      final JSONObject schema = LocalSchema.parseSchemaJSON(
          new String(in.getInputStream(in.getEntry(LocalSchema.SCHEMA_FILE_NAME)).readAllBytes(), StandardCharsets.UTF_8));
      for (final String section : SECTIONS)
        for (final String name : schema.getJSONObject(section).keySet())
          schema.getJSONObject(section).getJSONObject(name).put("creator", "alice");
      defaultedProperty(schema).put("defaultCreator", "alice");

      for (final ZipEntry entry : Collections.list(in.entries())) {
        if (LocalSchema.SCHEMA_FILE_NAME.equals(entry.getName()) || LocalSchema.SCHEMA_PREV_FILE_NAME.equals(entry.getName()))
          continue;
        out.putNextEntry(new ZipEntry(entry.getName()));
        in.getInputStream(entry).transferTo(out);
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
