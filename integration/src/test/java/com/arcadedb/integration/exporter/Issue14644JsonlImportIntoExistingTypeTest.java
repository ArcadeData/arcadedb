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
package com.arcadedb.integration.exporter;

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.integration.TestHelper;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.utility.FileUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.nio.file.Files;
import java.time.ZoneId;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #14644: a JSONL import into a database that already has one of the exported types is refused, but it made the types before
 * that one first, and a schema change is not part of the transaction the refusal rolls back. The refused import must leave the
 * schema as it was, its date formats and time zone included, so the same import can run again once the database is fixed.
 */
class Issue14644JsonlImportIntoExistingTypeTest {
  private static final String SOURCE_PATH = "target/databases/issue14644-source";
  private static final String TARGET_PATH = "target/databases/issue14644-target";
  private static final String JSONL_PATH  = "target/databases/issue14644-schema-line.jsonl";
  private static final String FILE        = "issue14644.jsonl.tgz";

  @BeforeEach
  @AfterEach
  void clean() {
    TestHelper.checkActiveDatabases();
    FileUtils.deleteRecursively(new File(SOURCE_PATH));
    FileUtils.deleteRecursively(new File(TARGET_PATH));
    new File("exports/" + FILE).delete();
    new File(JSONL_PATH).delete();
  }

  @Test
  void aRefusedImportLeavesNoTypeBehind() {
    try (final Database source = new DatabaseFactory(SOURCE_PATH).create()) {
      // settings the target does not have, so a refused import that applied them would show
      source.getSchema().setDateFormat("dd/MM/yyyy");
      source.getSchema().setDateTimeFormat("dd/MM/yyyy HH:mm:ss");
      source.getSchema().setZoneId(ZoneId.of("Asia/Tokyo"));
      source.command("sql", "CREATE DOCUMENT TYPE A");
      source.command("sql", "CREATE DOCUMENT TYPE B");
      source.command("sql", "CREATE DOCUMENT TYPE C");
      source.transaction(() -> source.command("sql", "INSERT INTO C SET x = 1"));
      source.command("sql", "EXPORT DATABASE file://" + FILE + " WITH overwrite = true");
    }

    final String file = new File("exports/" + FILE).getAbsolutePath();
    try (final Database target = new DatabaseFactory(TARGET_PATH).create()) {
      target.getSchema().setDateFormat("yyyy-MM-dd");
      target.getSchema().setDateTimeFormat("yyyy-MM-dd HH:mm:ss");
      target.getSchema().setZoneId(ZoneId.of("America/Los_Angeles"));
      target.command("sql", "CREATE DOCUMENT TYPE C");

      assertThatThrownBy(() -> target.command("sql", "IMPORT DATABASE file://" + file)).hasStackTraceContaining("'C'");
      assertThat(target.getSchema().getTypes().stream().map(DocumentType::getName).toList()).containsExactly("C");
      // the export's settings are part of its schema line too: a refused import leaves the database's own in place
      assertThat(target.getSchema().getDateFormat()).isEqualTo("yyyy-MM-dd");
      assertThat(target.getSchema().getDateTimeFormat()).isEqualTo("yyyy-MM-dd HH:mm:ss");
      assertThat(target.getSchema().getZoneId()).isEqualTo(ZoneId.of("America/Los_Angeles"));

      // once the database is fixed, the same import runs
      target.command("sql", "DROP TYPE C");
      target.command("sql", "IMPORT DATABASE file://" + file);
      assertThat(target.getSchema().existsType("A")).isTrue();
      assertThat(target.getSchema().existsType("B")).isTrue();
      assertThat(target.countType("C", false)).isEqualTo(1L);
      assertThat(target.getSchema().getDateFormat()).isEqualTo("dd/MM/yyyy");
      assertThat(target.getSchema().getDateTimeFormat()).isEqualTo("dd/MM/yyyy HH:mm:ss");
      assertThat(target.getSchema().getZoneId()).isEqualTo(ZoneId.of("Asia/Tokyo"));
    }
  }

  /**
   * With {@code onRowError=skip} the refused schema line is skipped as a whole: no type of it is made and the database keeps its
   * settings, where the types listed before the existing one used to be made.
   */
  @Test
  void aSkippedSchemaLineLeavesNoTypeBehind() {
    try (final Database source = new DatabaseFactory(SOURCE_PATH).create()) {
      source.getSchema().setZoneId(ZoneId.of("Asia/Tokyo"));
      source.command("sql", "CREATE DOCUMENT TYPE A");
      source.command("sql", "CREATE DOCUMENT TYPE C");
      source.transaction(() -> source.command("sql", "INSERT INTO A SET x = 1"));
      source.command("sql", "EXPORT DATABASE file://" + FILE + " WITH overwrite = true");
    }

    try (final Database target = new DatabaseFactory(TARGET_PATH).create()) {
      target.getSchema().setZoneId(ZoneId.of("America/Los_Angeles"));
      target.command("sql", "CREATE DOCUMENT TYPE C");

      target.command("sql", "IMPORT DATABASE file://" + new File("exports/" + FILE).getAbsolutePath() + " WITH onRowError=skip");
      assertThat(target.getSchema().getTypes().stream().map(DocumentType::getName).toList()).containsExactly("C");
      assertThat(target.getSchema().getZoneId()).isEqualTo(ZoneId.of("America/Los_Angeles"));
    }
  }

  /** A type of a kind the importer does not know is refused the same way: before the types listed ahead of it are made. */
  @Test
  void aTypeOfAnUnknownKindLeavesNoTypeBehind() throws Exception {
    final File file = schemaLine("Asia/Tokyo", "x");
    try (final Database target = new DatabaseFactory(TARGET_PATH).create()) {
      target.getSchema().setZoneId(ZoneId.of("America/Los_Angeles"));

      assertThatThrownBy(() -> target.command("sql", "IMPORT DATABASE file://" + file.getAbsolutePath())).hasStackTraceContaining(
          "Unexpected value: x");
      assertThat(target.getSchema().getTypes()).isEmpty();
      assertThat(target.getSchema().getZoneId()).isEqualTo(ZoneId.of("America/Los_Angeles"));
    }
  }

  /** A time zone that does not parse is refused before the date formats listed ahead of it in the settings are applied. */
  @Test
  void anUnknownTimeZoneLeavesTheDateFormatsAsTheyWere() throws Exception {
    final File file = schemaLine("Not/AZone", "d");
    try (final Database target = new DatabaseFactory(TARGET_PATH).create()) {
      target.getSchema().setDateFormat("yyyy-MM-dd");
      target.getSchema().setDateTimeFormat("yyyy-MM-dd HH:mm:ss");

      assertThatThrownBy(() -> target.command("sql", "IMPORT DATABASE file://" + file.getAbsolutePath())).hasStackTraceContaining(
          "Not/AZone");
      assertThat(target.getSchema().getTypes()).isEmpty();
      assertThat(target.getSchema().getDateFormat()).isEqualTo("yyyy-MM-dd");
      assertThat(target.getSchema().getDateTimeFormat()).isEqualTo("yyyy-MM-dd HH:mm:ss");
    }
  }

  /** A file holding only a schema line, whose settings differ from the target's, with a document type A then a type Z of {@code zKind}. */
  private static File schemaLine(final String zoneId, final String zKind) throws Exception {
    final File file = new File(JSONL_PATH);
    file.getParentFile().mkdirs();
    Files.writeString(file.toPath(), "{\"t\":\"schema\",\"c\":{\"settings\":{\"zoneId\":\"" + zoneId + "\",\"dateFormat\":\"dd/MM/yyyy\","
        + "\"dateTimeFormat\":\"dd/MM/yyyy HH:mm:ss\"},\"types\":{"
        + "\"A\":{\"type\":\"d\",\"parents\":[],\"properties\":{},\"indexes\":{},\"custom\":{}},"
        + "\"Z\":{\"type\":\"" + zKind + "\",\"parents\":[],\"properties\":{},\"indexes\":{},\"custom\":{}}}}}\n");
    return file;
  }
}
