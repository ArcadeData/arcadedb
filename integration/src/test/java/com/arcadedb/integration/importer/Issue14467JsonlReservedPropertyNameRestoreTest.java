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
package com.arcadedb.integration.importer;

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.integration.TestHelper;
import com.arcadedb.integration.exporter.Exporter;
import com.arcadedb.serializer.json.JSONObject;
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
import java.util.function.Consumer;
import java.util.zip.GZIPInputStream;
import java.util.zip.GZIPOutputStream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #14467: CREATE PROPERTY refuses a record metadata name, which a database written before could declare. A JSONL export of
 * such a database still restores: the declaration no record can hold a value under is skipped with a warning, while the
 * {@code @in} / {@code @out} of an edge type, which are still declarable, are restored.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class Issue14467JsonlReservedPropertyNameRestoreTest {
  private static final String SOURCE_PATH = "target/databases/issue14467-jsonl-source";
  private static final String TARGET_PATH = "target/databases/issue14467-jsonl-target";
  private static final String EXPORT      = "target/issue14467-export.jsonl.tgz";
  private static final String EDITED      = "target/issue14467-edited.jsonl.tgz";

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
  void aMetadataNameDeclaredByAnOlderReleaseIsSkippedAndTheRestoreCompletes() throws Exception {
    try (final Database source = new DatabaseFactory(SOURCE_PATH).create()) {
      source.command("sql", "CREATE VERTEX TYPE V");
      source.command("sql", "CREATE PROPERTY V.p STRING");
      source.command("sql", "CREATE EDGE TYPE E");
      source.command("sql", "CREATE PROPERTY E.l LINK");
      source.transaction(() -> source.command("sql", "INSERT INTO V SET p = 'a'"));
    }
    new Exporter(("-f " + EXPORT + " -d " + SOURCE_PATH + " -o -format jsonl").split(" ")).exportDatabase();
    assertThat(new File(EXPORT).exists()).isTrue();

    editSchema(types -> {
      final JSONObject vertexProperties = types.getJSONObject("V").getJSONObject("properties");
      vertexProperties.put("@rid", new JSONObject(vertexProperties.getJSONObject("p").toString()));
      vertexProperties.put("@type", new JSONObject(vertexProperties.getJSONObject("p").toString()));
      final JSONObject edgeProperties = types.getJSONObject("E").getJSONObject("properties");
      edgeProperties.put("@out", new JSONObject(edgeProperties.getJSONObject("l").toString()));
    });

    new Importer(("-url " + new File(EDITED).getAbsolutePath() + " -database " + TARGET_PATH + " -forceDatabaseCreate true").split(
        " ")).load();

    try (final Database target = new DatabaseFactory(TARGET_PATH).open()) {
      assertThat(target.getSchema().getType("V").getPropertyNames()).containsExactly("p");
      assertThat(target.getSchema().getType("E").getPropertyNames()).containsExactlyInAnyOrder("l", "@out");
      assertThat(target.countType("V", false)).isEqualTo(1L);
    }
  }

  /** Rewrites the schema line of the export with {@code edit}, which receives its {@code types}. */
  private void editSchema(final Consumer<JSONObject> edit) throws Exception {
    final List<String> lines = new ArrayList<>();
    try (final BufferedReader reader = new BufferedReader(
        new InputStreamReader(new GZIPInputStream(new FileInputStream(EXPORT)), StandardCharsets.UTF_8))) {
      String line;
      while ((line = reader.readLine()) != null) {
        final JSONObject json = new JSONObject(line);
        if ("schema".equals(json.getString("t")))
          edit.accept(json.getJSONObject("c").getJSONObject("types"));
        lines.add(json.toString());
      }
    }
    try (final Writer writer = new OutputStreamWriter(new GZIPOutputStream(new FileOutputStream(EDITED)), StandardCharsets.UTF_8)) {
      for (final String line : lines)
        writer.write(line + "\n");
    }
  }
}
