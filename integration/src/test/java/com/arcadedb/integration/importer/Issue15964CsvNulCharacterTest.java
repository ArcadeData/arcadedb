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
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.utility.FileUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #15964: a NUL character of a quoted CSV value was dropped without a word when the value also held an escaped quote,
 * wherever the two were in it, or when the value crossed the end of the parser's read buffer.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class Issue15964CsvNulCharacterTest {
  private static final String   DB_PATH  = "target/databases/issue-15964-csv-nul";
  private static final File     FIXTURES = new File("target/issue-15964-csv-nul-fixtures");
  private static final String[] VALUES   = { "a\0b", "\0a", "a\0", "\0", "a\"\0b", "a\0\"b", "far\0away \" quote", "\" quote far\0away",
      "\0\"\0", "\"\0\"", "\0\0\"\"\0", "no nul \"quoted\"", "\"", "\"\"" };

  private Database database;

  @BeforeEach
  void setUp() {
    TestHelper.checkActiveDatabases();
    final DatabaseFactory factory = new DatabaseFactory(DB_PATH);
    if (factory.exists())
      factory.open().drop();
    FileUtils.deleteRecursively(FIXTURES);
    FIXTURES.mkdirs();
    database = factory.create();
  }

  @AfterEach
  void tearDown() {
    if (database != null && database.isOpen())
      database.drop();
    FileUtils.deleteRecursively(FIXTURES);
    TestHelper.checkActiveDatabases();
  }

  @Test
  void neo4jAdminImportKeepsNulNextToEscapedQuotes() throws Exception {
    new Neo4jAdminCsvImporter(database).nodes(text("nodes.csv", "id:ID,:LABEL,name\n" + rows("N", '"'))).run();
    assertValues("N", VALUES);
  }

  @Test
  void neo4jAdminImportKeepsNulWithAnotherQuoteCharacter() throws Exception {
    new Neo4jAdminCsvImporter(database).quote('\'')
        .nodes(text("nodes.csv", "id:ID,:LABEL,name\n'0','N','a\0b''c\0'\n")).run();
    assertValues("N", "a\0b'c\0");
  }

  /** Values of 64 characters laid over every buffer the parser can fill: some of them cross the end of one. */
  @Test
  void neo4jAdminImportKeepsNulAcrossTheReadBuffer() throws Exception {
    final String value = "x".repeat(31) + "\0" + "y".repeat(32);
    final int count = 40_000;
    final StringBuilder csv = new StringBuilder("id:ID,:LABEL,name\n");
    for (int i = 0; i < count; i++)
      csv.append('"').append(i).append("\",\"N\",\"").append(value).append("\"\n");

    new Neo4jAdminCsvImporter(database).nodes(text("nodes.csv", csv.toString())).run();

    try (final ResultSet rs = database.query("opencypher", "MATCH (n:N) WHERE n.name = $v RETURN count(n) AS c", Map.of("v", value))) {
      assertThat(rs.next().<Number>getProperty("c").intValue()).isEqualTo(count);
    }
  }

  /** The NUL is also what tells the parser that no character opens a comment. */
  @Test
  void neo4jAdminImportKeepsARowStartingWithNul() throws Exception {
    final Neo4jAdminCsvImporter.Stats stats = new Neo4jAdminCsvImporter(database)
        .nodes(text("nodes.csv", "id:ID,:LABEL,name\n\0a,N,first\nb,N,second\n")).run();
    assertThat(stats.nodes()).isEqualTo(2);
  }

  @Test
  void csvImportKeepsNulNextToEscapedQuotes() throws Exception {
    importDocuments(text("documents.csv", "id,label,name\n" + rows("N", '"')), ",");
    assertValues("N", VALUES);
  }

  /** A separator longer than one character skips the format detection: the other branch of {@code createCSVParser}. */
  @Test
  void csvImportKeepsNulWithAMultiCharacterDelimiter() throws Exception {
    importDocuments(text("documents.csv", "id;;name\n\"0\";;\"a\0b\"\"c\0\"\n"), ";;");
    assertValues("N", "a\0b\"c\0");
  }

  private void importDocuments(final File file, final String delimiter) {
    database.command("sql", "IMPORT DATABASE WITH documents = '" + file.toURI().toString().replace("file:/", "file:///")
        + "', documentsFileType = 'csv', documentType = 'N', delimiter = '" + delimiter + "'").close();
  }

  private void assertValues(final String type, final String... expected) {
    for (int i = 0; i < expected.length; i++)
      try (final ResultSet rs = database.query("sql", "SELECT name FROM " + type + " WHERE id.asString() = '" + i + "'")) {
        assertThat(rs.hasNext()).as("row %d", i).isTrue();
        assertThat(rs.next().<String>getProperty("name")).as("row %d", i).isEqualTo(expected[i]);
      }
  }

  private static String rows(final String label, final char quote) {
    final String q = String.valueOf(quote);
    final StringBuilder csv = new StringBuilder();
    for (int i = 0; i < VALUES.length; i++)
      csv.append(q).append(i).append(q).append(',').append(q).append(label).append(q).append(',').append(q)
          .append(VALUES[i].replace(q, q + q)).append(q).append('\n');
    return csv.toString();
  }

  private static File text(final String name, final String content) throws IOException {
    final File file = new File(FIXTURES, name);
    Files.writeString(file.toPath(), content, StandardCharsets.UTF_8);
    return file;
  }
}
