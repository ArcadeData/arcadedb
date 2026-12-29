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

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.integration.TestHelper;
import com.arcadedb.integration.exporter.Exporter;
import com.arcadedb.query.sql.executor.QueryHeapBudget;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.io.IOException;
import java.io.PrintWriter;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * An import commits its batch before {@code commitEvery} rows when the rows are large: with its default settings it loads a source
 * larger than {@code arcadedb.queryMaxHeapRAM}, the budget its transactions are counted against.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class ImportTransactionSizeTest {
  private static final int    RECORDS      = 1_800;
  /** Under the default {@code commitEvery}. */
  private static final int    CSV_ROWS     = 4_900;
  private static final String CONTENT      = "x".repeat(20_000);
  private static final long   BUDGET_IN_MB  = 32L;

  private final String name     = "import-size-" + UUID.randomUUID();
  private final File   source   = new File("target/" + name + ".data");
  private final String exported = "target/databases/" + name + "-exported";
  private final String imported = "target/databases/" + name + "-imported";

  @BeforeEach
  void beginTest() {
    TestHelper.checkActiveDatabases();
  }

  @AfterEach
  void endTest() {
    GlobalConfiguration.QUERY_MAX_HEAP_RAM.reset();
    source.delete();
    for (final String path : new String[] { exported, imported })
      try (final DatabaseFactory factory = new DatabaseFactory(path)) {
        if (factory.exists())
          factory.open().drop();
      }
    TestHelper.checkActiveDatabases();
  }

  @Test
  void aCSVOfLargeRowsIsImportedInSmallerTransactions() throws IOException {
    // UNDER THE LONGEST COLUMN THE PARSER ACCEPTS BY DEFAULT
    final String value = CONTENT.substring(0, 4_000);
    try (final PrintWriter writer = new PrintWriter(source, StandardCharsets.UTF_8)) {
      writer.println("id,content");
      for (int i = 0; i < CSV_ROWS; i++)
        writer.println(i + "," + value);
    }

    try (final DatabaseFactory factory = new DatabaseFactory(imported); final Database database = factory.create()) {
      GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(BUDGET_IN_MB);
      final Importer importer = new Importer(database, null);
      importer.setSettings(Map.of("documents", source.getPath(), "documentType", "Page", "documentsFileType", "csv"));
      importer.load();

      assertThat(database.countType("Page", false)).isEqualTo(CSV_ROWS);
      assertThat(QueryHeapBudget.getReservedBytes()).isZero();
    }
  }

  @Test
  void anExportOfLargeRecordsIsRestoredInSmallerTransactions() {
    try (final DatabaseFactory factory = new DatabaseFactory(exported); final Database database = factory.create()) {
      database.getSchema().createVertexType("Page");
      for (int from = 0; from < RECORDS; from += 100) {
        final int first = from;
        database.transaction(() -> {
          for (int i = first; i < first + 100; i++)
            database.newVertex("Page").set("id", i, "content", CONTENT).save();
        });
      }
      new Exporter(database, source.getPath()).setFormat("jsonl").setOverwrite(true).exportDatabase();
    }

    try (final DatabaseFactory factory = new DatabaseFactory(imported); final Database database = factory.create()) {
      GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(BUDGET_IN_MB);
      new Importer(database, source.getPath()).load();

      assertThat(database.countType("Page", false)).isEqualTo(RECORDS);
      assertThat(QueryHeapBudget.getReservedBytes()).isZero();
    }
  }

  @Test
  void anOrientDBExportOfLargeRecordsIsImportedInSmallerTransactions() throws Exception {
    final StringBuilder records = new StringBuilder(RECORDS * (CONTENT.length() + 100));
    for (int i = 0; i < RECORDS; i++)
      records.append(i > 0 ? "," : "").append("{\"@type\":\"d\",\"@rid\":\"#3:").append(i)
          .append("\",\"@class\":\"Page\",\"@version\":1,\"content\":\"").append(CONTENT).append("\"}");
    OrientDBExportFixture.write(source, "pages",
        "{\"name\":\"Page\",\"default-cluster-id\":3,\"cluster-ids\":[3],\"cluster-selection\":\"round-robin\"}", "", records.toString());

    GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(BUDGET_IN_MB);
    final OrientDBImporter importer = new OrientDBImporter(new String[] { "-i", source.getAbsolutePath(), "-d", imported, "-o" });
    importer.run().close();
    assertThat(importer.isError()).isFalse();

    try (final DatabaseFactory factory = new DatabaseFactory(imported); final Database database = factory.open()) {
      assertThat(database.countType("Page", false)).isEqualTo(RECORDS);
    }
  }
}
