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
import com.arcadedb.database.Document;
import com.arcadedb.integration.TestHelper;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.Property;
import com.arcadedb.utility.FileUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.BufferedReader;
import java.io.File;
import java.io.FileInputStream;
import java.io.FileOutputStream;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.io.Writer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.zip.GZIPInputStream;
import java.util.zip.GZIPOutputStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #14642: a JSONL import created each property with its DEFAULT before it loaded the records, so each record the export held
 * without the property got the default, and a {@code sysdate()} default stored the time of the import. The records must come back as
 * they were exported, and the defaults must still apply to the records written after the import.
 */
class Issue14642JsonlImportDefaultsTest {
  private static final String SOURCE_PATH = "target/databases/issue14642-source";
  private static final String TARGET_PATH = "target/databases/issue14642-target";
  private static final String EXPORT      = "target/issue14642-export.jsonl.tgz";
  private static final String EDITED      = "target/issue14642-edited.jsonl.tgz";

  @BeforeEach
  @AfterEach
  void clean() {
    TestHelper.checkActiveDatabases();
    FileUtils.deleteRecursively(new File(SOURCE_PATH));
    FileUtils.deleteRecursively(new File(TARGET_PATH));
    new File(EXPORT).delete();
    new File(EDITED).delete();
  }

  @Test
  void anInvalidModifierIsRefusedBeforeCreatingAnyType() throws Exception {
    try (final Database source = new DatabaseFactory(SOURCE_PATH).create()) {
      source.command("sql", "CREATE DOCUMENT TYPE Doc");
      source.command("sql", "CREATE PROPERTY Doc.label STRING CUSTOM arcadedb_typeModifier = '12345'");
    }
    export();
    try (final BufferedReader reader = new BufferedReader(
        new InputStreamReader(new GZIPInputStream(new FileInputStream(EXPORT)), StandardCharsets.UTF_8));
        final Writer writer = new OutputStreamWriter(new GZIPOutputStream(new FileOutputStream(EDITED)), StandardCharsets.UTF_8)) {
      String line;
      while ((line = reader.readLine()) != null)
        writer.write(line.replace("\"12345\"", "\"invalid\"") + "\n");
    }
    try (final Database target = new DatabaseFactory(TARGET_PATH).create()) {
      assertThatThrownBy(() -> target.command("sql", "IMPORT DATABASE file://" + new File(EDITED).getAbsolutePath()))
          .hasStackTraceContaining("Invalid type modifier");
      assertThat(target.getSchema().existsType("Doc")).isFalse();
      target.command("sql", "IMPORT DATABASE file://" + new File(EXPORT).getAbsolutePath());
      assertThat(target.getSchema().existsType("Doc")).isTrue();
    }
  }

  @Test
  void existingRecordsKeepTheirValuesWhenTheLimitCameLater() {
    try (final Database source = new DatabaseFactory(SOURCE_PATH).create()) {
      source.command("sql", "CREATE DOCUMENT TYPE Doc");
      source.command("sql", "CREATE PROPERTY Doc.label STRING");
      source.command("sql", "CREATE PROPERTY Doc.price DECIMAL");
      source.transaction(() -> source.command("sql", "INSERT INTO Doc SET label = 'longer', price = 1.125"));
      source.command("sql", "ALTER PROPERTY Doc.label CUSTOM arcadedb_typeModifier = '3'");
      source.command("sql", "ALTER PROPERTY Doc.price CUSTOM arcadedb_typeModifier = '5,2'");
    }
    export();

    try (final Database target = new DatabaseFactory(TARGET_PATH).create()) {
      target.command("sql", "IMPORT DATABASE file://" + new File(EXPORT).getAbsolutePath());
      final Document before = first(target, "SELECT FROM Doc");
      assertThat(before.getString("label")).isEqualTo("longer");
      assertThat(before.get("price").toString()).isEqualTo("1.125");
      assertThatThrownBy(() -> target.transaction(() -> target.command("sql", "INSERT INTO Doc SET label = 'longer'")))
          .hasStackTraceContaining("too long");
      target.transaction(() -> target.command("sql", "INSERT INTO Doc SET label = 'new', price = 1.125"));
      assertThat(first(target, "SELECT FROM Doc WHERE label = 'new'").get("price").toString()).isEqualTo("1.13");
    }
  }

  @Test
  void aRecordWithoutTheDefaultedPropertyComesBackWithoutIt() {
    try (final Database source = new DatabaseFactory(SOURCE_PATH).create()) {
      source.command("sql", "CREATE DOCUMENT TYPE Doc");
      source.transaction(() -> source.command("sql", "INSERT INTO Doc SET k = 1"));
      source.command("sql", "CREATE PROPERTY Doc.status STRING (DEFAULT 'new')");
      source.command("sql", "CREATE PROPERTY Doc.created DATETIME (DEFAULT sysdate())");
      source.transaction(() -> source.command("sql", "INSERT INTO Doc SET k = 2, status = 'done'"));
    }
    export();

    try (final Database target = new DatabaseFactory(TARGET_PATH).create()) {
      target.command("sql", "IMPORT DATABASE file://" + new File(EXPORT).getAbsolutePath());

      final Document before = first(target, "SELECT FROM Doc WHERE k = 1");
      assertThat(before.has("status")).isFalse();
      assertThat(before.has("created")).isFalse();

      final Document after = first(target, "SELECT FROM Doc WHERE k = 2");
      assertThat(after.getString("status")).isEqualTo("done");
      assertThat(after.has("created")).isTrue();

      // the defaults are part of the restored schema, for the records written from now on
      target.transaction(() -> target.command("sql", "INSERT INTO Doc SET k = 3"));
      final Document inserted = first(target, "SELECT FROM Doc WHERE k = 3");
      assertThat(inserted.getString("status")).isEqualTo("new");
      assertThat(inserted.has("created")).isTrue();
    }
  }

  /**
   * A MANDATORY property keeps its default at creation, as it always did: every record of the export carries the property, and the
   * restored property is both MANDATORY and defaulted.
   */
  @Test
  void aMandatoryPropertyKeepsItsDefaultDuringTheImport() {
    try (final Database source = new DatabaseFactory(SOURCE_PATH).create()) {
      source.command("sql", "CREATE DOCUMENT TYPE Doc");
      source.command("sql", "CREATE PROPERTY Doc.status STRING (MANDATORY true, DEFAULT 'new')");
      source.transaction(() -> source.command("sql", "INSERT INTO Doc SET k = 1"));
      source.transaction(() -> source.command("sql", "INSERT INTO Doc SET k = 2, status = 'done'"));
    }
    export();

    try (final Database target = new DatabaseFactory(TARGET_PATH).create()) {
      target.command("sql", "IMPORT DATABASE file://" + new File(EXPORT).getAbsolutePath());

      assertThat(target.countType("Doc", false)).isEqualTo(2L);
      assertThat(first(target, "SELECT FROM Doc WHERE k = 1").getString("status")).isEqualTo("new");
      assertThat(first(target, "SELECT FROM Doc WHERE k = 2").getString("status")).isEqualTo("done");

      final Property status = target.getSchema().getType("Doc").getProperty("status");
      assertThat(status.isMandatory()).isTrue();
      assertThat(status.getDefaultValue()).isEqualTo("new");
    }
  }

  /**
   * An import that fails after the schema line keeps the properties it created, and the records of its earlier commits: those
   * properties keep their DEFAULT too, or the schema would silently differ from the export's.
   */
  @Test
  void aFailedImportStillRestoresTheDefaults() throws Exception {
    try (final Database source = new DatabaseFactory(SOURCE_PATH).create()) {
      source.command("sql", "CREATE DOCUMENT TYPE Doc");
      source.command("sql", "CREATE PROPERTY Doc.status STRING (DEFAULT 'new')");
      source.transaction(() -> source.command("sql", "INSERT INTO Doc SET k = 1, status = 'done'"));
      source.command("sql", "ALTER PROPERTY Doc.status CUSTOM arcadedb_typeModifier = '3'");
    }
    export();
    appendLine("{\"t\":\"d\",\"c\":{\"@type\":\"NoSuchType\",\"@rid\":\"#999:0\",\"@cat\":\"d\"}}");

    try (final Database target = new DatabaseFactory(TARGET_PATH).create()) {
      assertThatThrownBy(() -> target.command("sql", "IMPORT DATABASE file://" + new File(EDITED).getAbsolutePath()))
          .isInstanceOf(Exception.class);

      final Property status = target.getSchema().getType("Doc").getProperty("status");
      assertThat(status.getDefaultValue()).isEqualTo("new");
      assertThat(status.getCustomValue("arcadedb_typeModifier")).isEqualTo("3");
    }
  }

  private static void export() {
    new Exporter(("-f " + EXPORT + " -d " + SOURCE_PATH + " -o -format jsonl").split(" ")).exportDatabase();
    assertThat(new File(EXPORT).exists()).isTrue();
  }

  /** Writes the export to {@link #EDITED} with {@code extra} as its last line. */
  private static void appendLine(final String extra) throws Exception {
    final List<String> lines = new ArrayList<>();
    try (final BufferedReader reader = new BufferedReader(
        new InputStreamReader(new GZIPInputStream(new FileInputStream(EXPORT)), StandardCharsets.UTF_8))) {
      String line;
      while ((line = reader.readLine()) != null)
        lines.add(line);
    }
    lines.add(extra);
    try (final Writer writer = new OutputStreamWriter(new GZIPOutputStream(new FileOutputStream(EDITED)), StandardCharsets.UTF_8)) {
      for (final String line : lines)
        writer.write(line + "\n");
    }
  }

  private static Document first(final Database database, final String query) {
    try (final ResultSet rs = database.query("sql", query)) {
      return rs.next().getElement().get();
    }
  }
}
