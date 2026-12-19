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

import static org.assertj.core.api.Assertions.assertThat;

/**
 * RFC 4180 allows a line break inside a quoted value and says nothing about changing it. The CSV parser normalized every CRLF and CR
 * inside quotes to LF, so a value written with CRLF (a Windows text area exported by a spreadsheet) came back different.
 */
class CsvQuotedLineBreakTest {
  private static final String DATABASE = "target/databases/test-import-csv-quoted-line-break";
  private static final File   FILE     = new File("target/importer-csv-quoted-line-break.csv");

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

  private List<String> notes(final String content) throws Exception {
    return notes(content, ",");
  }

  private List<String> notes(final String content, final String delimiter) throws Exception {
    Files.write(FILE.toPath(), content.getBytes(StandardCharsets.UTF_8));
    new Importer(new String[] { "-documents", "file://" + FILE.getAbsolutePath(), "-database", DATABASE, "-forceDatabaseCreate", "true",
        "-documentType", "Doc", "-delimiter", delimiter }).load();
    final Database database = new DatabaseFactory(DATABASE).open();
    try (final ResultSet result = database.query("sql", "select note from Doc order by id")) {
      final List<String> values = new ArrayList<>();
      while (result.hasNext())
        values.add(result.next().getProperty("note"));
      return values;
    } finally {
      database.close();
    }
  }

  @Test
  void aQuotedValueKeepsItsCrlfAndItsLoneCr() throws Exception {
    assertThat(notes("id,note\r\n1,\"line1\r\nline2\"\r\n2,\"a\rb\"\r\n3,\"c\nd\"\r\n")).containsExactly("line1\r\nline2", "a\rb", "c\nd");
  }

  /**
   * A separator longer than one character skips the format detection, so the load pass configures its parser from the
   * delimiter instead of from the detected format: the other branch of {@code createCSVParser}. That branch kept the
   * line breaks before the fix too; this pins that both branches hand back the same value for the same file.
   */
  @Test
  void aQuotedValueKeepsItsLineBreakWithAMultiCharacterDelimiter() throws Exception {
    assertThat(notes("id;;note\r\n1;;\"line1\r\nline2\"\r\n2;;\"a\rb\"\r\n3;;\"c\nd\"\r\n", ";;"))
        .containsExactly("line1\r\nline2", "a\rb", "c\nd");
  }

  /**
   * The rows themselves still end where they did: a CRLF, a lone LF or a lone CR outside quotes separates two records
   * and never lands in a value.
   */
  @Test
  void aLineBreakOutsideQuotesStillEndsTheRow() throws Exception {
    assertThat(notes("id,note\r\n1,\"x\r\ny\"\r\n2,plain\r\n3,last\r\n")).containsExactly("x\r\ny", "plain", "last");
    cleanUp();
    assertThat(notes("id,note\n1,\"x\r\ny\"\n2,plain\n3,last\n")).containsExactly("x\r\ny", "plain", "last");
  }
}
