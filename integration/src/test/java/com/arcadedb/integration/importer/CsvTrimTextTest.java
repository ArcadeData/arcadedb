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
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.Type;
import com.arcadedb.utility.FileUtils;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #14172: {@code trimText} (default true) is a setting of every importer, and the CSV one ignored it: the parser's own default
 * (always drop the whitespace around an unquoted value) applied, so {@code trimText = false} was accepted and the whitespace could
 * not be imported.
 */
class CsvTrimTextTest {
  private static final String CSV = "c0,c1\n a , b \n\"  q  \",z\n";

  private Database database;
  private Path     directory;

  @BeforeEach
  void setup() throws IOException {
    directory = Files.createTempDirectory(Path.of("target"), "importer-trimtext");
    database = new DatabaseFactory(directory.resolve("db").toString()).create();
  }

  @AfterEach
  void cleanup() {
    if (database != null) {
      if (database.isTransactionActive())
        database.rollbackAllNested();
      if (database.isOpen())
        database.drop();
      database = null;
    }
    FileUtils.deleteRecursively(directory.toFile());
    TestHelper.checkActiveDatabases();
  }

  @Test
  void trimTextFalseKeepsTheWhitespaceOfUnquotedValues() throws IOException {
    importFile("t.csv", CSV, ", trimText = false");
    assertThat(readColumn("c0")).containsExactlyInAnyOrder(" a ", "  q  ");
    assertThat(readColumn("c1")).containsExactlyInAnyOrder(" b ", "z");
  }

  @Test
  void trimTextDefaultsToTrimmingUnquotedValues() throws IOException {
    importFile("t.csv", CSV, "");
    assertThat(readColumn("c0")).containsExactlyInAnyOrder("a", "  q  ");
  }

  @Test
  void trimTextTrueTrimsUnquotedValues() throws IOException {
    importFile("t.csv", CSV, ", trimText = true");
    assertThat(readColumn("c0")).containsExactlyInAnyOrder("a", "  q  ");
  }

  @Test
  void trimTextFalseKeepsTheWhitespaceOfATsvSource() throws IOException {
    importFile("t.tsv", "c0\tc1\n a \t b \n", ", delimiter = '\\t', trimText = false");
    assertThat(readColumn("c0")).containsExactly(" a ");
    assertThat(readColumn("c1")).containsExactly(" b ");
  }

  @Test
  void trimTextTrueTrimsATsvSource() throws IOException {
    importFile("t.tsv", "c0\tc1\n a \t b \n", ", delimiter = '\\t', trimText = true");
    assertThat(readColumn("c0")).containsExactly("a");
    assertThat(readColumn("c1")).containsExactly("b");
  }

  /**
   * {@code trimText} is about values: a header read from the file still names its columns without the surrounding blanks, or
   * {@code "c0, c1"} would create a property called {@code " c1"} that no lookup by name finds.
   */
  @Test
  void trimTextFalseStillTrimsTheColumnNamesOfTheHeaderLine() throws IOException {
    importFile("t.csv", " c0 , c1 \n a , b \n", ", trimText = false");
    assertThat(database.getSchema().getType("D").existsProperty("c0")).isTrue();
    assertThat(database.getSchema().getType("D").existsProperty("c1")).isTrue();
    assertThat(readColumn("c0")).containsExactly(" a ");
    assertThat(readColumn("c1")).containsExactly(" b ");
  }

  /**
   * A number written with blanks around it is not the canonical text of a number (issue #10755), so with {@code trimText = false}
   * the column is a STRING and the text is kept as written, in the analysis and in the load alike. A column with no blanks is still
   * a LONG.
   */
  @Test
  void trimTextFalseKeepsANumberWithBlanksAsTextAndStillInfersANumericColumn() throws IOException {
    importFile("t.csv", "padded,plain\n 1 ,1\n 2 ,2\n", ", trimText = false");
    assertThat(database.getSchema().getType("D").getProperty("padded").getType()).isEqualTo(Type.STRING);
    assertThat(database.getSchema().getType("D").getProperty("plain").getType()).isEqualTo(Type.LONG);
    assertThat(readColumn("padded")).containsExactlyInAnyOrder(" 1 ", " 2 ");
  }

  @Test
  void trimTextTrueInfersANumericColumnFromPaddedNumbers() throws IOException {
    importFile("t.csv", "padded\n 1 \n 2 \n", "");
    assertThat(database.getSchema().getType("D").getProperty("padded").getType()).isEqualTo(Type.LONG);
  }

  private void importFile(final String fileName, final String content, final String extraSettings) throws IOException {
    final Path file = directory.resolve(fileName);
    Files.writeString(file, content, StandardCharsets.UTF_8);
    try (final ResultSet rs = database.command("sql",
        "IMPORT DATABASE WITH documents = '" + file.toUri() + "', documentsFileType = 'csv', documentType = 'D'" + extraSettings)) {
      final Result result = rs.next();
      assertThat(result.<String>getProperty("result")).as("reason: %s", result.<String>getProperty("reason")).isEqualTo("OK");
    }
  }

  private List<Object> readColumn(final String column) {
    final List<Object> values = new ArrayList<>();
    try (final ResultSet rs = database.query("sql", "SELECT `" + column + "` AS v FROM D")) {
      while (rs.hasNext())
        values.add(rs.next().getProperty("v"));
    }
    return values;
  }
}
