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
import com.arcadedb.query.sql.executor.Result;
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
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The JSONL importer committed every 1,000 records and never read {@code -commitEvery}; it still does when none is given. The batch is read off what an aborted
 * import leaves behind (the batches committed before the failing record) and off the number of write transactions.
 * <p>
 * The three header lines of the file count as records, so with {@code commitEvery = 100} the commits fall after the 97th and the
 * 197th vertex.
 */
class JsonlImportCommitEveryTest {
  private static final String DATABASE_PATH = "target/databases/test-jsonl-import-commit-every";
  private static final File   SOURCE        = new File("target/jsonl-import-commit-every.jsonl");
  private static final int    VERTICES      = 250;

  @BeforeEach
  @AfterEach
  void cleanUp() {
    FileUtils.deleteRecursively(new File(DATABASE_PATH));
    SOURCE.delete();
  }

  @Test
  void sqlImportCommitsEveryCommitEveryRecords() throws IOException {
    writeSource(false, true);
    assertThat(verticesLeftBySqlImport("WITH commitEvery = 100")).isEqualTo(197);
  }

  /** Not the 5,000 of the other formats, see {@code JsonlImporterFormat.DEFAULT_COMMIT_EVERY}. */
  @Test
  void sqlImportWithoutCommitEveryCommitsEveryThousandRecords() throws IOException {
    writeSource(1_500, false, true);
    assertThat(verticesLeftBySqlImport("")).isEqualTo(997);
  }

  /** As for CSV and JSON: there is no batch to fill, so every record commits. */
  @Test
  void zeroCommitEveryCommitsEveryRecord() throws IOException {
    writeSource(false, true);
    assertThat(verticesLeftBySqlImport("WITH commitEvery = 0")).isEqualTo(VERTICES);
  }

  @Test
  void aCommitEveryThatIsNotANumberIsRefused() throws IOException {
    writeSource(false, false);
    try (final Database database = new DatabaseFactory(DATABASE_PATH).create()) {
      // As for any unusable setting, the statement answers FAIL with the reason instead of throwing
      final Map<String, Object> answer = database.command("sql", importStatement("WITH commitEvery = 'many'")).next().toMap();
      assertThat(answer).containsEntry("result", "FAIL");
      assertThat(answer.toString()).contains("Invalid value 'many' for -commitEvery");
      assertThat(database.getSchema().existsType("Person")).isFalse();
    }
  }

  @Test
  void commandLineImportCommitsEveryCommitEveryRecords() throws IOException {
    writeSource(false, true);

    final Importer importer = new Importer(
        new String[] { "-url", SOURCE.getAbsolutePath(), "-database", DATABASE_PATH, "-commitEvery", "100" });
    assertThatThrownBy(importer::load).hasStackTraceContaining("Out vertex not found");

    try (final Database database = new DatabaseFactory(DATABASE_PATH).open()) {
      assertThat(database.countType("Person", true)).isEqualTo(197);
    }
  }

  /** The second pass, which sets the links to records that come later in the file, commits in batches of the same size. */
  @Test
  void theLinkReconciliationCommitsEveryCommitEveryRecords() throws IOException {
    writeSource(true, false);

    final long oneBatch = writeTransactionsOfImport("WITH commitEvery = 1000000");
    FileUtils.deleteRecursively(new File(DATABASE_PATH));
    final long batchesOf100 = writeTransactionsOfImport("WITH commitEvery = 100");

    // Two more commits while loading the records, and two more while reconciling their links
    assertThat(batchesOf100 - oneBatch).isEqualTo(4);

    // Each link names the next vertex by its new record id
    try (final Database database = new DatabaseFactory(DATABASE_PATH).open(); //
        final ResultSet links = database.query("sql", "SELECT id, next.id AS nextId FROM Person ORDER BY id")) {
      for (int i = 0; i < VERTICES; ++i) {
        final Result person = links.next();
        assertThat(person.<Integer>getProperty("id")).isEqualTo(i);
        assertThat(person.<Integer>getProperty("nextId")).isEqualTo(i < VERTICES - 1 ? i + 1 : null);
      }
      assertThat(links.hasNext()).isFalse();
    }
  }

  private long verticesLeftBySqlImport(final String with) {
    try (final Database database = new DatabaseFactory(DATABASE_PATH).create()) {
      assertThatThrownBy(() -> database.command("sql", importStatement(with))).hasStackTraceContaining("Out vertex not found");
      return database.countType("Person", true);
    }
  }

  private long writeTransactionsOfImport(final String with) {
    try (final Database database = new DatabaseFactory(DATABASE_PATH).create()) {
      final long before = ((Number) database.getStats().get("writeTx")).longValue();
      database.command("sql", importStatement(with));
      assertThat(database.countType("Person", true)).isEqualTo(VERTICES);
      return ((Number) database.getStats().get("writeTx")).longValue() - before;
    }
  }

  private static String importStatement(final String with) {
    return "IMPORT DATABASE file://" + SOURCE.getAbsolutePath().replace('\\', '/') + " " + with;
  }

  private static void writeSource(final boolean forwardLinks, final boolean failingLastRecord) throws IOException {
    writeSource(VERTICES, forwardLinks, failingLastRecord);
  }

  /**
   * Vertices, each optionally linking to the next one, and optionally an edge from a vertex that is not in the file. Their record ids
   * start at 100,000, so that none is the id that the import gives.
   */
  private static void writeSource(final int vertices, final boolean forwardLinks, final boolean failingLastRecord)
      throws IOException {
    final StringBuilder lines = new StringBuilder("""
        {"t":"info","c":{"description":"test","exporterVersion":1,"dbVersion":"25.1.1","dbBuild":"","dbTimestamp":""}}
        {"t":"db","c":{"name":"test","executedOn":"2025-01-01","executedOnTimestamp":0}}
        {"t":"schema","c":{"schemaVersion":1,"dbmsVersion":"25.1.1","dbmsBuild":"","settings":{"zoneId":"UTC","dateFormat":"yyyy-MM-dd","dateTimeFormat":"yyyy-MM-dd HH:mm:ss"},"types":{"Person":{"type":"v","parents":[],"buckets":["Person_0"],"properties":{"id":{"type":"INTEGER","custom":{}},"next":{"type":"LINK","custom":{}}},"indexes":{},"custom":{}},"Knows":{"type":"e","parents":[],"buckets":["Knows_0"],"properties":{},"indexes":{},"custom":{}}}}}
        """);
    for (int i = 0; i < vertices; ++i) {
      lines.append("{\"t\":\"v\",\"c\":{\"p\":{\"id\":").append(i);
      if (forwardLinks && i < vertices - 1)
        lines.append(",\"next\":\"#1:").append(100_000 + i + 1).append('"');
      lines.append("},\"r\":\"#1:").append(100_000 + i).append("\",\"t\":\"Person\",\"o\":[],\"i\":[]}}\n");
    }
    if (failingLastRecord)
      lines.append("{\"t\":\"e\",\"c\":{\"p\":{},\"r\":\"#4:0\",\"t\":\"Knows\",\"o\":\"#1:9999\",\"i\":\"#1:100000\"}}\n");
    Files.writeString(SOURCE.toPath(), lines, StandardCharsets.UTF_8);
  }
}
