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
package com.arcadedb.console;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.Database;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.server.TestServerHelper;
import com.arcadedb.utility.FileUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@code load} reads a script line by line and splits what it has read on ';' to know when a statement is complete. A statement of many
 * lines used to be split again, from its start, at every line it gained: the characters gone through grew with the square of its
 * size (a statement of 16,000 lines took about 50 seconds). The cost is counted in characters, not measured in time.
 */
class ConsoleLoadParseCostTest {
  private Console console;

  @BeforeAll
  static void eliminateTerminalThreads() {
    System.setProperty("org.jline.terminal.dumb", "true");
    System.setProperty("jline.terminal.type", "none");
  }

  @BeforeEach
  void populate() throws IOException {
    FileUtils.deleteRecursively(new File("./target/databases"));
    GlobalConfiguration.SERVER_ROOT_PATH.setValue("./target");
    console = new Console();
    assertThat(console.parse("create database console; close")).isTrue();
    assertThat(console.parse("connect console")).isTrue();
  }

  @AfterEach
  void drop() {
    console.close();
    TestServerHelper.checkActiveDatabases();
    GlobalConfiguration.resetAll();
  }

  @Test
  void aStatementOfManyLinesIsNotSplitAgainAtEveryLine() throws Exception {
    final int lines = 6_000;
    final StringBuilder script = new StringBuilder("create document type Big;\ninsert into Big set first = 'first',\n");
    for (int i = 0; i < lines; i++)
      script.append("  a").append(i).append(" = ").append(i).append(",\n");
    script.append("  last = 'last';\n");
    script.append("insert into Big set marker = 1;\ninsert into Big set marker = 2;\n");

    final File file = new File("./target/console-big-statement.sql");
    Files.writeString(file.toPath(), script);
    try {
      final long before = console.parsedCharacters();
      assertThat(console.parse("load " + file.getPath())).isTrue();
      final long examined = console.parsedCharacters() - before;

      // THE STATEMENT IS SPLIT FROM ITS START AT EVERY LINE UNTIL IT IS SHORT, THEN EVERY TIME IT HAS DOUBLED: A SMALL MULTIPLE OF THE
      // SCRIPT, WHERE SPLITTING IT AT EVERY LINE GOES THROUGH ABOUT HALF OF ITS LENGTH PER LINE (3,000 TIMES THE SCRIPT AND MORE)
      assertThat(examined).isLessThan(200L * script.length());

      // AND NOTHING WAS LOST OR REORDERED BY NOT SPLITTING IT AT EVERY LINE
      final Database database = console.getDatabase() instanceof Database db ? db : null;
      assertThat(database).isNotNull();
      final List<String> seen = new ArrayList<>();
      try (final ResultSet resultSet = database.query("sql", "select from Big order by @rid")) {
        while (resultSet.hasNext()) {
          final Result row = resultSet.next();
          seen.add(row.hasProperty("first") ? "big:" + row.getProperty("a" + (lines - 1)) + ":" + row.getProperty("last") : "marker:" + row.getProperty("marker"));
        }
      }
      assertThat(seen).containsExactly("big:" + (lines - 1) + ":last", "marker:1", "marker:2");
    } finally {
      Files.deleteIfExists(file.toPath());
    }
  }
}
