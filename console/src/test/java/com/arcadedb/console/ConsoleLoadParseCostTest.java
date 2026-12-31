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
 * Issue <a href="https://github.com/ArcadeData/arcadedb/issues/14443">#14443</a>: {@code load} reads a script line by line and
 * splits what it has read on ';' to know when a statement is complete. A statement of many lines used to be split again, from
 * its start, at every line it gained: the characters gone through grew with the square of its size (a statement of 16,000 lines
 * took about a minute). The cost is counted in characters, not measured in time: every character of the script must be split
 * once, and every statement must still run as soon as its last line is read.
 */
class ConsoleLoadParseCostTest {
  private static final String DB_NAME = "consoleLoadParseCost";
  private static final File   DB_DIR  = new File("./target/databases/" + DB_NAME);

  private Console console;

  @BeforeAll
  static void eliminateTerminalThreads() {
    System.setProperty("org.jline.terminal.dumb", "true");
    System.setProperty("jline.terminal.type", "none");
  }

  @BeforeEach
  void populate() throws IOException {
    FileUtils.deleteRecursively(DB_DIR);
    GlobalConfiguration.SERVER_ROOT_PATH.setValue("./target");
    console = new Console();
    assertThat(console.parse("create database " + DB_NAME + "; close")).isTrue();
    assertThat(console.parse("connect " + DB_NAME)).isTrue();
    // THE ECHO OF THE LONG STATEMENTS AND OF THEIR RESULTS IS NOT WHAT IS TESTED HERE
    console.setOutput(text -> {
    });
  }

  @AfterEach
  void drop() {
    console.close();
    TestServerHelper.checkActiveDatabases();
    GlobalConfiguration.resetAll();
    FileUtils.deleteRecursively(DB_DIR);
  }

  @Test
  void aStatementOfManyLinesIsSplitOnce() throws Exception {
    final int lines = 2_000;
    final StringBuilder script = new StringBuilder("create document type Big;\ninsert into Big set first = 'first',\n");
    for (int i = 0; i < lines; i++)
      script.append("  a").append(i).append(" = ").append(i).append(",\n");
    script.append("  last = 'last';\n");
    script.append("insert into Big set marker = 1;\ninsert into Big set marker = 2;\n");

    final File file = new File("./target/console-big-statement.sql");
    Files.writeString(file.toPath(), script);
    try {
      final String command = "load " + file.getPath();
      final long before = console.parsedCharacters();
      assertThat(console.parse(command)).isTrue();
      final long examined = console.parsedCharacters() - before;

      // THE COMMAND AND EVERY STATEMENT OF THE SCRIPT ARE SPLIT ONCE. SPLITTING THE STATEMENT AGAIN AT EVERY LINE WENT THROUGH ABOUT
      // HALF OF ITS LENGTH PER LINE: 1,000 TIMES THE SCRIPT
      assertThat(examined).isLessThanOrEqualTo(script.length() + command.length());

      // AND NOTHING WAS LOST OR REORDERED
      final List<String> seen = new ArrayList<>();
      try (final ResultSet resultSet = console.getDatabase().query("sql", "select from Big order by @rid")) {
        while (resultSet.hasNext()) {
          final Result row = resultSet.next();
          seen.add(row.hasProperty("first") ?
              "big:" + row.getProperty("a" + (lines - 1)) + ":" + row.getProperty("last") :
              "marker:" + row.getProperty("marker"));
        }
      }
      assertThat(seen).containsExactly("big:" + (lines - 1) + ":last", "marker:1", "marker:2");
    } finally {
      Files.deleteIfExists(file.toPath());
    }
  }

  /**
   * A dump of pretty-printed documents: many statements of many lines each, where only one line in many ends a statement. Each
   * statement is still split once, when its last line is read, never together with the following ones.
   */
  @Test
  void manyStatementsOfManyLinesAreEachSplitOnce() throws Exception {
    final int statements = 100;
    final int fields = 30;
    final StringBuilder script = new StringBuilder("create document type Doc;\n");
    for (int s = 0; s < statements; s++) {
      script.append("insert into Doc content {\n  \"id\": ").append(s).append(",\n");
      for (int f = 0; f < fields; f++)
        script.append("  \"f").append(f).append("\": \"value; ").append(f).append(" {\",\n");
      script.append("  \"nested\": {\n    \"last\": ").append(s).append("\n  }\n};\n");
    }

    final File file = new File("./target/console-many-statements.sql");
    Files.writeString(file.toPath(), script);
    try {
      final String command = "load " + file.getPath();
      final long before = console.parsedCharacters();
      assertThat(console.parse(command)).isTrue();
      final long examined = console.parsedCharacters() - before;

      assertThat(examined).isLessThanOrEqualTo(script.length() + command.length());

      assertThat(console.getDatabase().countType("Doc", true)).isEqualTo(statements);
      try (final ResultSet resultSet = console.getDatabase()
          .query("sql", "select count(*) as count from Doc where nested.last = id and f7 = 'value; 7 {'")) {
        assertThat(resultSet.next().<Long>getProperty("count")).isEqualTo(statements);
      }
    } finally {
      Files.deleteIfExists(file.toPath());
    }
  }

  /**
   * The statements after a {@code set language} are split with the rules of the new language: with Cypher {@code //} starts a
   * comment, so the semicolon after it does not end the statement. Splitting a long buffer only from time to time split them
   * with the rules of the language in force when the buffer started.
   */
  @Test
  void aLanguageSetAfterALongStatementSplitsTheFollowingOnes() throws Exception {
    final int lines = 3_000;
    final StringBuilder script = new StringBuilder("create document type Big;\ninsert into Big set first = 'first',\n");
    for (int i = 0; i < lines; i++)
      script.append("  a").append(i).append(" = ").append(i).append(",\n");
    script.append("  last = 'last';\n");
    script.append("set language = cypher;\n");
    script.append("CREATE (:Marker {v: 1}); // a comment; with a semicolon\n");

    final File file = new File("./target/console-set-language.sql");
    Files.writeString(file.toPath(), script);
    try {
      final StringBuilder output = new StringBuilder();
      console.setOutput(output::append);

      assertThat(console.parse("load " + file.getPath())).isTrue();
      assertThat(output.toString()).doesNotContain("ERROR");

      assertThat(console.getDatabase().countType("Big", true)).isEqualTo(1);
      assertThat(console.getDatabase().countType("Marker", true)).isEqualTo(1);
    } finally {
      Files.deleteIfExists(file.toPath());
    }
  }
}
