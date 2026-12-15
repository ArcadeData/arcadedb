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
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * documentPropertiesInclude and documentsSkipEntries are importer settings of every format, but only the delimited-text importers
 * read them: a JSON or XML import kept every property and every record and said nothing (issue #14277).
 */
class JsonXmlIncludeAndSkipTest {
  private static final String DATABASE   = "target/databases/test-import-json-xml-include";
  private static final String JSON_THREE = "[{\"a\":1,\"b\":2},{\"a\":3,\"b\":4},{\"a\":5,\"b\":6}]";
  private static final String XML_THREE  =
      "<?xml version=\"1.0\"?><root><item><a>1</a><b>2</b></item><item><a>3</a><b>4</b></item><item><a>5</a><b>6</b></item></root>";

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

  private Map<String, Object> importFile(final String route, final String name, final String content, final String... extraArgs)
      throws Exception {
    final File file = new File("target", name);
    Files.writeString(file.toPath(), content, StandardCharsets.UTF_8);
    try {
      final String[] base = { route, "file://" + file.getAbsolutePath(), "-database", DATABASE, "-forceDatabaseCreate", "true",
          "-documentType", "Doc" };
      final String[] args = new String[base.length + extraArgs.length];
      System.arraycopy(base, 0, args, 0, base.length);
      System.arraycopy(extraArgs, 0, args, base.length, extraArgs.length);
      return new Importer(args).load();
    } finally {
      file.delete();
    }
  }

  private Map<String, Object> importDocuments(final String name, final String content, final String... extraArgs) throws Exception {
    return importFile("-documents", name, content, extraArgs);
  }

  /**
   * The sorted property names of every record of {@code type}, one comma-joined entry per record; empty when the import created
   * no record and so no type.
   */
  private List<String> propertiesOfTheRecordsOf(final String type) {
    final Database database = new DatabaseFactory(DATABASE).open();
    try {
      final List<String> records = new ArrayList<>();
      if (!database.getSchema().existsType(type))
        return records;
      try (final ResultSet result = database.query("sql", "select from `" + type + "`")) {
        while (result.hasNext()) {
          final Result record = result.next();
          records.add(String.join(",", new TreeSet<>(record.getPropertyNames())));
        }
      }
      return records;
    } finally {
      database.close();
    }
  }

  @Test
  void jsonKeepsOnlyTheIncludedPropertiesAndSkipsTheFirstRecords() throws Exception {
    final Map<String, Object> report = importDocuments("include-skip.json", JSON_THREE, "-documentPropertiesInclude", "b",
        "-documentsSkipEntries", "1");

    assertThat(report).containsEntry("createdDocuments", 2L).containsEntry("skippedRecords", 1L);
    assertThat(propertiesOfTheRecordsOf("Doc")).containsExactly("b", "b");
  }

  @Test
  void jsonIncludeListIsTrimmedAndIgnoresNamesTheRecordDoesNotHave() throws Exception {
    final Map<String, Object> report = importDocuments("include-trim.json", "[{\"a\":1,\"b\":2,\"c\":3},{\"a\":4,\"b\":5,\"c\":6}]",
        "-documentPropertiesInclude", " a , c ,missing");

    assertThat(report).containsEntry("createdDocuments", 2L);
    assertThat(propertiesOfTheRecordsOf("Doc")).containsExactly("a,c", "a,c");
  }

  @Test
  void jsonSkippingAtLeastEveryRecordImportsNone() throws Exception {
    final Map<String, Object> report = importDocuments("skip-all.json", JSON_THREE, "-documentsSkipEntries", "5");

    assertThat(report).containsEntry("skippedRecords", 3L);
    assertThat(report.get("createdDocuments")).isIn(null, 0L);
    assertThat(propertiesOfTheRecordsOf("Doc")).isEmpty();
  }

  @Test
  void jsonSkippedRecordsCountTowardsTheParsingLimit() throws Exception {
    final Map<String, Object> report = importDocuments("skip-limit.json", JSON_THREE, "-documentsSkipEntries", "1",
        "-parsingLimitEntries", "2");

    assertThat(report).containsEntry("createdDocuments", 1L).containsEntry("skippedRecords", 1L);
    assertThat(propertiesOfTheRecordsOf("Doc")).containsExactly("a,b");
  }

  @Test
  void jsonSingleTopLevelObjectIsTheFirstEntry() throws Exception {
    final Map<String, Object> skipped = importDocuments("single-skip.json", "{\"a\":1,\"b\":2}", "-documentsSkipEntries", "1");
    assertThat(skipped).containsEntry("skippedRecords", 1L);
    assertThat(propertiesOfTheRecordsOf("Doc")).isEmpty();

    cleanUp();

    final Map<String, Object> included = importDocuments("single-include.json", "{\"a\":1,\"b\":2}", "-documentPropertiesInclude",
        "a");
    assertThat(included).containsEntry("createdDocuments", 1L);
    assertThat(propertiesOfTheRecordsOf("Doc")).containsExactly("a");
  }

  @Test
  void xmlKeepsOnlyTheIncludedPropertiesAndSkipsTheFirstObjects() throws Exception {
    final Map<String, Object> report = importDocuments("include-skip.xml", XML_THREE, "-documentPropertiesInclude", "b",
        "-documentsSkipEntries", "1");

    assertThat(report).containsEntry("createdDocuments", 2L).containsEntry("skippedRecords", 1L);
    assertThat(propertiesOfTheRecordsOf("item")).containsExactly("b", "b");
  }

  @Test
  void xmlVerticesRouteReadsTheVertexSettings() throws Exception {
    final Map<String, Object> report = importFile("-vertices", "vertices.xml", XML_THREE, "-vertexPropertiesInclude", "a",
        "-verticesSkipEntries", "2",
        // THE DOCUMENT SETTINGS ARE NOT THE VERTICES ROUTE'S: THEY MUST NOT APPLY HERE
        "-documentPropertiesInclude", "b", "-documentsSkipEntries", "1");

    assertThat(report).containsEntry("createdVertices", 1L).containsEntry("skippedRecords", 2L);
    assertThat(propertiesOfTheRecordsOf("v_item")).containsExactly("a");
  }

  @Test
  void xmlSkippingAtLeastEveryObjectImportsNone() throws Exception {
    final Map<String, Object> report = importDocuments("skip-all.xml", XML_THREE, "-documentsSkipEntries", "3");

    assertThat(report).containsEntry("skippedRecords", 3L);
    assertThat(report.get("createdDocuments")).isIn(null, 0L);
    assertThat(propertiesOfTheRecordsOf("item")).isEmpty();
  }

  @Test
  void xmlSkippedObjectsCountTowardsTheParsingLimit() throws Exception {
    final Map<String, Object> report = importDocuments("skip-limit.xml", XML_THREE, "-documentsSkipEntries", "1",
        "-parsingLimitEntries", "2");

    assertThat(report).containsEntry("createdDocuments", 1L).containsEntry("skippedRecords", 1L);
    assertThat(propertiesOfTheRecordsOf("item")).containsExactly("a,b");
  }

  /**
   * The reproduction of the issue: SQL {@code IMPORT DATABASE} is the DATABASE route, which reads the document settings for both
   * formats (an XML source still lands in vertices there).
   */
  private List<String> importWithSql(final String name, final String content, final String type) throws Exception {
    final File file = new File("target", name);
    Files.writeString(file.toPath(), content, StandardCharsets.UTF_8);
    try {
      final Database database = new DatabaseFactory(DATABASE).create();
      try {
        database.command("sql", "IMPORT DATABASE file://" + file.getAbsolutePath()
            + " WITH documentPropertiesInclude = 'b', documentsSkipEntries = 1").close();
      } finally {
        database.close();
      }
      return propertiesOfTheRecordsOf(type);
    } finally {
      file.delete();
    }
  }

  @Test
  void sqlImportDatabaseOfJsonHonoursTheDocumentSettings() throws Exception {
    assertThat(importWithSql("sql-route.json", JSON_THREE, "Document")).containsExactly("b", "b");
  }

  @Test
  void sqlImportDatabaseOfXmlHonoursTheDocumentSettings() throws Exception {
    assertThat(importWithSql("sql-route.xml", XML_THREE, "v_item")).containsExactly("b", "b");
  }

  @Test
  void csvIncludeListIsTrimmedLikeTheJsonAndXmlOnes() throws Exception {
    final Map<String, Object> report = importDocuments("include-trim.csv", "a,b,c\n1,2,3\n4,5,6\n", "-documentPropertiesInclude",
        " a , c");

    assertThat(report).containsEntry("createdDocuments", 2L);
    assertThat(propertiesOfTheRecordsOf("Doc")).containsExactly("a,c", "a,c");
  }

  @Test
  void withoutTheSettingsEverythingIsImported() throws Exception {
    final Map<String, Object> report = importDocuments("plain.json", "[{\"a\":1,\"b\":2},{\"a\":3,\"b\":4}]");

    assertThat(report).containsEntry("createdDocuments", 2L).doesNotContainKey("skippedRecords");
    assertThat(propertiesOfTheRecordsOf("Doc")).containsExactly("a,b", "a,b");
  }

  @Test
  void includedPropertiesKeepsEverythingForTheWildcardOrABlankValue() {
    assertThat(ImporterSettings.includedProperties(null)).isNull();
    assertThat(ImporterSettings.includedProperties("")).isNull();
    assertThat(ImporterSettings.includedProperties("   ")).isNull();
    assertThat(ImporterSettings.includedProperties("*")).isNull();
    assertThat(ImporterSettings.includedProperties(" * ")).isNull();
  }

  @Test
  void includedPropertiesTrimsTheNamesAndDropsEmptyOnes() {
    assertThat(ImporterSettings.includedProperties(" a ,b,, c")).containsExactlyInAnyOrder("a", "b", "c");
  }

  @Test
  void retainIncludedFiltersInPlace() {
    final Map<String, Object> properties = new LinkedHashMap<>(Map.of("a", 1, "b", 2, "c", 3));

    ImporterSettings.retainIncluded(properties, null);
    assertThat(properties).containsOnlyKeys("a", "b", "c");

    ImporterSettings.retainIncluded(properties, Set.of("b", "missing"));
    assertThat(properties).containsOnlyKeys("b");
  }
}
