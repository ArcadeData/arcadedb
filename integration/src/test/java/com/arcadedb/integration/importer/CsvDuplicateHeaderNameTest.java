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
import com.arcadedb.database.Document;
import com.arcadedb.integration.TestHelper;
import com.arcadedb.utility.FileUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A CSV header that names a column twice used to import without a word and store the value of every column after the repeated
 * name under the NEXT name: the analysis gives a new property the index of the properties that exist, so the repeated name
 * (one property) left every later column one place short. {@code a,a,b} with the row {@code 1,2,3} stored b = 2.
 */
class CsvDuplicateHeaderNameTest {
  private static final String DATABASE = "target/databases/test-import-csv-dup-header";
  private static final File   FILE     = new File("target/importer-csv-dup-header.csv");
  private static final File   VERTICES = new File("target/importer-csv-dup-header-vertices.csv");

  @BeforeEach
  @AfterEach
  void cleanUp() {
    FILE.delete();
    VERTICES.delete();
    final DatabaseFactory factory = new DatabaseFactory(DATABASE);
    if (factory.exists())
      factory.open().drop();
    else
      FileUtils.deleteRecursively(new File(DATABASE));
    TestHelper.checkActiveDatabases();
  }

  private Map<String, Object> importCsv(final String content, final String... extraArgs) throws Exception {
    Files.writeString(FILE.toPath(), content, StandardCharsets.UTF_8);
    final String[] base = { "-database", DATABASE, "-forceDatabaseCreate", "true", "-delimiter", "," };
    final String[] args = new String[base.length + extraArgs.length];
    System.arraycopy(base, 0, args, 0, base.length);
    System.arraycopy(extraArgs, 0, args, base.length, extraArgs.length);
    return new Importer(args).load();
  }

  @Test
  void aRepeatedColumnNameIsRefusedOnTheDocumentsRoute() {
    assertThatThrownBy(() -> importCsv("a,a,b\n1,2,3\n", "-documents", "file://" + FILE.getAbsolutePath(), "-documentType", "Doc"))
        .isInstanceOf(ImportException.class).hasStackTraceContaining("names 'a' more than once")
        .hasStackTraceContaining("column 2 of 3");
  }

  @Test
  void aRepeatedColumnNameIsRefusedOnTheVerticesRoute() {
    assertThatThrownBy(() -> importCsv("id,name,name,age\n1,A,B,3\n", "-vertices", "file://" + FILE.getAbsolutePath(), "-vertexType",
        "Node")).isInstanceOf(ImportException.class).hasStackTraceContaining("names 'name' more than once")
        .hasStackTraceContaining("column 3 of 4");
  }

  @Test
  void aRepeatedNameOfASuppliedHeaderIsRefused() {
    assertThatThrownBy(() -> importCsv("1,2,3\n", "-documents", "file://" + FILE.getAbsolutePath(), "-documentType", "Doc",
        "-documentsHeader", "a,b,a")).isInstanceOf(ImportException.class).hasStackTraceContaining("supplied with the -documentsHeader setting")
        .hasStackTraceContaining("names 'a' more than once");
  }

  @Test
  void aRepeatedColumnNameIsRefusedOnTheEdgesRoute() throws Exception {
    Files.writeString(VERTICES.toPath(), "1\n2\n", StandardCharsets.UTF_8);
    assertThatThrownBy(() -> importCsv("from,to,w,w\n1,2,5,6\n", "-vertices", "file://" + VERTICES.getAbsolutePath(), "-edges",
        "file://" + FILE.getAbsolutePath(), "-vertexType", "Node", "-edgeType", "Rel", "-verticesHeader", "id",
        "-verticesSkipEntries", "0", "-typeIdProperty", "id", "-typeIdType", "string", "-edgeFromField", "from", "-edgeToField",
        "to")).isInstanceOf(ImportException.class).hasStackTraceContaining("names 'w' more than once").hasStackTraceContaining("column 4 of 4");
  }

  @Test
  void anAnalyzedPropertyKeepsTheColumnItCameFrom() {
    final AnalyzedEntity entity = new AnalyzedEntity("Doc", AnalyzedEntity.EntityType.DOCUMENT, 10);
    entity.getOrCreateProperty("a", "1", 0);
    entity.getOrCreateProperty("a", "2", 1);
    entity.getOrCreateProperty("b", "3", 2);

    assertThat(entity.getProperty("a").getIndex()).isEqualTo(0);
    assertThat(entity.getProperty("b").getIndex()).isEqualTo(2);
  }

  @Test
  void distinctNamesStillKeepEveryValueUnderItsOwnColumn() throws Exception {
    final Map<String, Object> report = importCsv("a,A,b\n1,2,3\n", "-documents", "file://" + FILE.getAbsolutePath(), "-documentType",
        "Doc");

    assertThat(report).containsEntry("createdDocuments", 1L);
    final Database database = new DatabaseFactory(DATABASE).open();
    try {
      final Document document = database.iterateType("Doc", false).next().asDocument();
      assertThat(document.getLong("a")).isEqualTo(1L);
      assertThat(document.getLong("A")).isEqualTo(2L);
      assertThat(document.getLong("b")).isEqualTo(3L);
    } finally {
      database.close();
    }
  }
}
