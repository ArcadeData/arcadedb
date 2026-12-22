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
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A CSV value longer than the parser's 4096 characters aborts the import (the importer's own {@code maxPropertySize} raises it), and
 * the failure was univocity's message: the dump of its ~40 settings and of the text read, then an ArrayIndexOutOfBoundsException of
 * its buffer as the cause, with no word about the setting that fixes it.
 */
class CsvValueLongerThanTheLimitTest {
  private static final String DATABASE = "target/databases/test-import-csv-long-value";
  private static final File   FILE     = new File("target/importer-csv-long-value.csv");
  private static final File   TSV_FILE = new File("target/importer-csv-long-value.tsv");

  @BeforeEach
  @AfterEach
  void cleanUp() {
    FILE.delete();
    TSV_FILE.delete();
    final DatabaseFactory factory = new DatabaseFactory(DATABASE);
    if (factory.exists())
      factory.open().drop();
    else
      FileUtils.deleteRecursively(new File(DATABASE));
    TestHelper.checkActiveDatabases();
  }

  private static void write(final File file, final String content) throws Exception {
    Files.writeString(file.toPath(), content, StandardCharsets.UTF_8);
  }

  private static String longValue(final char separator) {
    return "id" + separator + "note\n1" + separator + "short\n2" + separator + "x".repeat(5000) + "\n3" + separator + "short\n";
  }

  /** A row of 600 columns, on line 3, under a header of two: more than the 512 the parser reads by default. */
  private static String wideRow() {
    return "id,note\n1,short\n2" + ",x".repeat(599) + "\n3,short\n";
  }

  private static void load(final File file, final String... extraArguments) {
    final List<String> args = new ArrayList<>(
        List.of("-documents", "file://" + file.getAbsolutePath(), "-database", DATABASE, "-forceDatabaseCreate", "true", "-documentType",
            "Doc"));
    args.addAll(List.of(extraArguments));
    new Importer(args.toArray(new String[0])).load();
  }

  private static void assertOneLineWithoutInternals(final String message) {
    assertThat(message.lines()).hasSize(1);
    assertThat(message).doesNotContain("Parser Configuration").doesNotContain("ArrayIndexOutOfBounds").doesNotContain("out of bounds");
    assertThat(message.length()).isLessThan(600);
  }

  @Test
  void theRefusalNamesTheSettingThatRaisesTheLimit() throws Exception {
    write(FILE, longValue(','));

    assertThatThrownBy(() -> load(FILE)).isInstanceOf(ImportException.class).satisfies(e -> {
      assertThat(e.getMessage()).contains("exceeds the maximum number of characters").contains("(4096)").contains("maxPropertySize")
          .contains("(line 3 of the source)");
      assertOneLineWithoutInternals(e.getMessage());
    });
  }

  @Test
  void aTsvValueOverTheLimitIsReportedTheSameWay() throws Exception {
    write(TSV_FILE, longValue('\t'));

    assertThatThrownBy(() -> load(TSV_FILE)).isInstanceOf(ImportException.class).satisfies(e -> {
      assertThat(e.getMessage()).contains("exceeds the maximum number of characters").contains("maxPropertySize")
          .contains("(line 3 of the source)");
      assertOneLineWithoutInternals(e.getMessage());
    });
  }

  @Test
  void theSqlStatementReportsItToo() throws Exception {
    write(FILE, longValue(','));

    try (final Database database = new DatabaseFactory(DATABASE).create()) {
      assertThatThrownBy(
          () -> database.command("sql", "IMPORT DATABASE file://" + FILE.getAbsolutePath() + " WITH documentType = Doc").close())
          .satisfies(e -> {
            Throwable failure = e;
            while (failure != null && !(failure instanceof ImportException))
              failure = failure.getCause();
            assertThat(failure).as("the importer's own failure").isNotNull();
            assertThat(failure.getMessage()).contains("maxPropertySize").contains("(line 3 of the source)");
            assertOneLineWithoutInternals(failure.getMessage());
          });
    }
  }

  @Test
  void theLimitCanBeRaisedAndTheValueIsKeptWhole() throws Exception {
    write(FILE, longValue(','));
    load(FILE, "-maxPropertySize", "10000");

    try (final Database database = new DatabaseFactory(DATABASE).open();
        final ResultSet result = database.query("sql", "SELECT note FROM Doc WHERE id = 2")) {
      assertThat(result.next().<String>getProperty("note")).hasSize(5000);
    }
  }

  /** The limit on the columns of a row fails in the parser the same way, with the same dump and no word about its setting. */
  @Test
  void aRowOverTheColumnLimitNamesTheSettingThatRaisesIt() throws Exception {
    write(FILE, wideRow());

    assertThatThrownBy(() -> load(FILE)).isInstanceOf(ImportException.class).satisfies(e -> {
      assertThat(e.getMessage()).contains("more than 512 columns").contains("maxProperties").contains("line 3 of the source")
          .doesNotContain("maxPropertySize");
      assertOneLineWithoutInternals(e.getMessage());
    });
  }

  @Test
  void theColumnLimitCanBeRaised() throws Exception {
    write(FILE, wideRow());

    // PAST THE PARSER'S LIMIT THE ROW IS MEASURED AGAINST THE HEADER, WHICH IS ANOTHER REFUSAL AND NOT THE PARSER'S
    load(FILE, "-maxProperties", "1000", "-onRowError", "skip");

    try (final Database database = new DatabaseFactory(DATABASE).open()) {
      assertThat(database.countType("Doc", true)).isEqualTo(2);
    }
  }
}
