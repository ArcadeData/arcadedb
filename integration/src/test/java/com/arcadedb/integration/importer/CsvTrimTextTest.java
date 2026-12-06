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

import org.junit.jupiter.api.Test;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@code trimText} (default true) is a setting of every importer, and the CSV one ignored it: the parser's own default (always drop
 * the whitespace around an unquoted value) applied, so {@code trimText = false} was accepted and the whitespace could not be imported.
 */
class CsvTrimTextTest {
  private static final String CSV = "c0,c1\n a , b \n\"  q  \",z\n";

  @Test
  void trimTextFalseKeepsTheWhitespaceOfUnquotedValues() throws IOException {
    assertThat(importAndReadFirstColumn(" WITH documentType = D, trimText = false")).containsExactlyInAnyOrder(" a ", "  q  ");
  }

  @Test
  void trimTextDefaultsToTrimmingUnquotedValues() throws IOException {
    assertThat(importAndReadFirstColumn(" WITH documentType = D")).containsExactlyInAnyOrder("a", "  q  ");
    assertThat(importAndReadFirstColumn(" WITH documentType = D, trimText = true")).containsExactlyInAnyOrder("a", "  q  ");
  }

  private java.util.List<String> importAndReadFirstColumn(final String withClause) throws IOException {
    final String databasePath = "target/databases/test-import-trimtext";
    final File csvFile = new File("target/importer-trimtext.csv");
    Files.writeString(csvFile.toPath(), CSV);

    final DatabaseFactory databaseFactory = new DatabaseFactory(databasePath);
    if (databaseFactory.exists())
      databaseFactory.open().drop();

    final java.util.List<String> values = new java.util.ArrayList<>();
    final Database db = databaseFactory.create();
    try {
      db.command("sql", "IMPORT DATABASE file://" + csvFile.getAbsolutePath() + withClause);
      try (final ResultSet rs = db.query("sql", "SELECT c0 FROM D")) {
        while (rs.hasNext()) {
          final Result r = rs.next();
          values.add(r.getProperty("c0"));
        }
      }
    } finally {
      db.drop();
      csvFile.delete();
    }
    TestHelper.checkActiveDatabases();
    return values;
  }
}
