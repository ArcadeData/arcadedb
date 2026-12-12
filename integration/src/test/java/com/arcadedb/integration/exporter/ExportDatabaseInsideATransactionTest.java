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
package com.arcadedb.integration.exporter;

import com.arcadedb.TestHelper;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.zip.GZIPInputStream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@code EXPORT DATABASE} run inside a transaction rolled that transaction back before it wrote: the writes made earlier in it
 * were lost and the next statement failed with "Transaction not begun". {@code BACKUP DATABASE} had the same defect until it was
 * made to run outside the caller's transaction (issue #11781), which is what the export does now. The dump holds the database as
 * committed, and the caller's transaction is left as it was.
 */
class ExportDatabaseInsideATransactionTest extends TestHelper {
  private static final String SQL_EXPORT    = "export-in-transaction.jsonl.gz";
  private static final String SCRIPT_EXPORT = "export-in-script.jsonl.gz";

  @AfterEach
  void deleteTheExports() {
    new File("exports", SQL_EXPORT).delete();
    new File("exports", SCRIPT_EXPORT).delete();
  }

  @Test
  void exportInsideATransactionKeepsIt() {
    database.command("sql", "CREATE DOCUMENT TYPE ExportTx");

    database.transaction(() -> {
      database.command("sql", "INSERT INTO ExportTx SET id = 1").close();
      try (final ResultSet resultSet = database.command("sql", "export database file://" + SQL_EXPORT + " with `overwrite` = true")) {
        assertThat(resultSet.next().<String>getProperty("result")).isEqualTo("OK");
      }
      assertThat(database.isTransactionActive()).as("the caller's transaction is still open after the export").isTrue();
      database.command("sql", "INSERT INTO ExportTx SET id = 2").close();
    });

    database.command("sqlscript", "BEGIN; INSERT INTO ExportTx SET id = 3; export database file://" + SCRIPT_EXPORT
        + " with `overwrite` = true; INSERT INTO ExportTx SET id = 4; COMMIT;").close();

    try (final ResultSet resultSet = database.query("sql", "SELECT count() AS c FROM ExportTx")) {
      assertThat(resultSet.next().<Number>getProperty("c").longValue()).as("every write around the exports is committed").isEqualTo(4L);
    }
  }

  @Test
  void theExportHoldsTheCommittedDatabaseNotThePendingWrites() throws IOException {
    database.command("sql", "CREATE DOCUMENT TYPE ExportTx");
    database.transaction(() -> database.command("sql", "INSERT INTO ExportTx SET id = 100").close());

    database.transaction(() -> {
      database.command("sql", "INSERT INTO ExportTx SET id = 101").close();
      database.command("sql", "export database file://" + SQL_EXPORT + " with `overwrite` = true").close();
    });

    final String dump = gunzip(new File("exports", SQL_EXPORT));
    assertThat(dump).as("the committed record is in the export").contains("\"id\":100");
    assertThat(dump).as("the pending write of the caller is not").doesNotContain("\"id\":101");

    try (final ResultSet resultSet = database.query("sql", "SELECT count() AS c FROM ExportTx")) {
      assertThat(resultSet.next().<Number>getProperty("c").longValue()).isEqualTo(2L);
    }
  }

  private static String gunzip(final File file) throws IOException {
    try (final InputStream in = new GZIPInputStream(Files.newInputStream(file.toPath()))) {
      return new String(in.readAllBytes(), StandardCharsets.UTF_8);
    }
  }
}
