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
 * documentPropertiesInclude and documentsSkipEntries are importer settings of every format, but only the delimited-text importers
 * read them: a JSON or XML import kept every property and every record and said nothing.
 */
class JsonXmlIncludeAndSkipTest {
  private static final String DATABASE = "target/databases/test-import-json-xml-include";

  @BeforeEach
  @AfterEach
  void cleanUp() {
    final DatabaseFactory factory = new DatabaseFactory(DATABASE);
    if (factory.exists())
      factory.open().drop();
    else
      FileUtils.deleteRecursively(new File(DATABASE));
    TestHelper.checkActiveDatabases();
  }

  private Map<String, Object> importFile(final String name, final String content, final String... extraArgs) throws Exception {
    final File file = new File("target", name);
    Files.writeString(file.toPath(), content, StandardCharsets.UTF_8);
    try {
      final String[] base = { "-documents", "file://" + file.getAbsolutePath(), "-database", DATABASE, "-forceDatabaseCreate", "true",
          "-documentType", "Doc" };
      final String[] args = new String[base.length + extraArgs.length];
      System.arraycopy(base, 0, args, 0, base.length);
      System.arraycopy(extraArgs, 0, args, base.length, extraArgs.length);
      return new Importer(args).load();
    } finally {
      file.delete();
    }
  }

  private List<String> propertiesOfTheRecordsOf(final String type) {
    final Database database = new DatabaseFactory(DATABASE).open();
    try (final ResultSet result = database.query("sql", "select from `" + type + "`")) {
      final List<String> records = new ArrayList<>();
      while (result.hasNext()) {
        final Result record = result.next();
        records.add(String.join(",", new java.util.TreeSet<>(record.getPropertyNames())));
      }
      return records;
    } finally {
      database.close();
    }
  }

  @Test
  void jsonKeepsOnlyTheIncludedPropertiesAndSkipsTheFirstRecords() throws Exception {
    final Map<String, Object> report = importFile("include-skip.json", "[{\"a\":1,\"b\":2},{\"a\":3,\"b\":4},{\"a\":5,\"b\":6}]",
        "-documentPropertiesInclude", "b", "-documentsSkipEntries", "1");

    assertThat(report).containsEntry("createdDocuments", 2L).containsEntry("skippedRecords", 1L);
    assertThat(propertiesOfTheRecordsOf("Doc")).containsExactly("b", "b");
  }

  @Test
  void xmlKeepsOnlyTheIncludedPropertiesAndSkipsTheFirstObjects() throws Exception {
    final Map<String, Object> report = importFile("include-skip.xml",
        "<?xml version=\"1.0\"?><root><item><a>1</a><b>2</b></item><item><a>3</a><b>4</b></item><item><a>5</a><b>6</b></item></root>",
        "-documentPropertiesInclude", "b", "-documentsSkipEntries", "1");

    assertThat(report).containsEntry("skippedRecords", 1L);
    assertThat(propertiesOfTheRecordsOf("item")).containsExactly("b", "b");
  }

  @Test
  void withoutTheSettingsEverythingIsImported() throws Exception {
    final Map<String, Object> report = importFile("plain.json", "[{\"a\":1,\"b\":2},{\"a\":3,\"b\":4}]");

    assertThat(report).containsEntry("createdDocuments", 2L).doesNotContainKey("skippedRecords");
    assertThat(propertiesOfTheRecordsOf("Doc")).containsExactly("a,b", "a,b");
  }
}
