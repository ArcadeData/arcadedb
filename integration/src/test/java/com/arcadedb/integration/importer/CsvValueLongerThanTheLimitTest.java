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
import com.arcadedb.utility.FileUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;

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

  private void load(final String extraArgument) throws Exception {
    Files.writeString(FILE.toPath(), "id,note\n1,short\n2," + "x".repeat(5000) + "\n3,short\n", StandardCharsets.UTF_8);
    final String[] base = { "-documents", "file://" + FILE.getAbsolutePath(), "-database", DATABASE, "-forceDatabaseCreate", "true",
        "-documentType", "Doc" };
    final String[] args = extraArgument == null ? base : java.util.stream.Stream.concat(java.util.Arrays.stream(base),
        java.util.Arrays.stream(extraArgument.split(" "))).toArray(String[]::new);
    new Importer(args).load();
  }

  @Test
  void theRefusalNamesTheSettingThatRaisesTheLimit() {
    assertThatThrownBy(() -> load(null)).isInstanceOf(ImportException.class).satisfies(e -> {
      assertThat(e.getMessage()).contains("exceeds the maximum number of characters").contains("maxPropertySize")
          .contains("(line 3 of the source)");
      assertThat(e.getMessage()).doesNotContain("Parser Configuration").doesNotContain("ArrayIndexOutOfBounds")
          .doesNotContain("out of bounds");
      assertThat(e.getMessage().length()).isLessThan(600);
    });
  }

  @Test
  void theLimitCanBeRaisedAndTheValueIsKeptWhole() throws Exception {
    load("-maxPropertySize 10000");

    final Database database = new DatabaseFactory(DATABASE).open();
    try {
      assertThat(database.query("sql", "select note from Doc where id = 2").next().<String>getProperty("note")).hasSize(5000);
    } finally {
      database.close();
    }
  }
}
