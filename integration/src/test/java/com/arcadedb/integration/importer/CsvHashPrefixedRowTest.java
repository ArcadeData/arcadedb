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
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * univocity's comment character is '#', and the importer never switched it off: a row whose first value is unquoted and starts
 * with '#' (a hex colour, a "#1" ticket id) was dropped below the header, and the report counted neither the row nor a skip. Only
 * the LEADING comment block is a feature of the importer ({@code Parser} removes it before any format reads the source).
 */
class CsvHashPrefixedRowTest {
  private static final String DATABASE = "target/databases/test-import-csv-hash-row";
  private static final File   FILE     = new File("target/importer-csv-hash-row.csv");

  @BeforeEach
  @AfterEach
  void cleanUp() {
    FILE.delete();
    final DatabaseFactory factory = new DatabaseFactory(DATABASE);
    if (factory.exists())
      factory.open().drop();
    else
      FileUtils.deleteRecursively(new File(DATABASE));
    TestHelper.checkActiveDatabases();
  }

  private Map<String, Object> importDocuments(final String fileName, final String content, final String delimiter) throws Exception {
    final File file = new File("target", fileName);
    Files.writeString(file.toPath(), content, StandardCharsets.UTF_8);
    try {
      return new Importer(new String[] { "-documents", "file://" + file.getAbsolutePath(), "-database", DATABASE,
          "-forceDatabaseCreate", "true", "-documentType", "Doc", "-delimiter", delimiter }).load();
    } finally {
      file.delete();
    }
  }

  private List<String> firstValues() {
    final Database database = new DatabaseFactory(DATABASE).open();
    try (final ResultSet result = database.query("sql", "select from Doc")) {
      final List<String> values = new ArrayList<>();
      while (result.hasNext())
        values.add(result.next().getProperty("color"));
      return values;
    } finally {
      database.close();
    }
  }

  @Test
  void csvRowsWhoseFirstValueStartsWithAHashAreImported() throws Exception {
    final Map<String, Object> report = importDocuments("hash-row.csv", "color,name\n#ff0000,red\n#00ff00,green\nblue,blue\n", ",");

    assertThat(report).containsEntry("createdDocuments", 3L);
    assertThat(firstValues()).containsExactlyInAnyOrder("#ff0000", "#00ff00", "blue");
  }

  @Test
  void tsvRowsWhoseFirstValueStartsWithAHashAreImported() throws Exception {
    final Map<String, Object> report = importDocuments("hash-row.tsv", "color\tname\n#ff0000\tred\nblue\tblue\n", "\t");

    assertThat(report).containsEntry("createdDocuments", 2L);
    assertThat(firstValues()).containsExactlyInAnyOrder("#ff0000", "blue");
  }

  @Test
  void theLeadingCommentBlockIsStillDropped() throws Exception {
    final Map<String, Object> report = importDocuments("hash-row-lead.csv", "# exported by a tool\n# on a Monday\ncolor,name\n#ff0000,red\n", ",");

    assertThat(report).containsEntry("createdDocuments", 1L);
    assertThat(firstValues()).containsExactly("#ff0000");
  }
}
