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
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.server.TestServerHelper;
import com.arcadedb.utility.FileUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The console runs its own commands (begin, load, ...) and hands everything else to the query engine: a statement of the
 * engine that merely starts with the letters of a command must not be taken for the command.
 */
class ConsoleCommandWordTest {
  private static final String DB_NAME = "console";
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
    assertThat(console.parse("create database " + DB_NAME + "; close")).isTrue();
    assertThat(console.parse("connect " + DB_NAME)).isTrue();
  }

  @AfterEach
  void drop() {
    console.close();
    TestServerHelper.checkActiveDatabases();
    GlobalConfiguration.resetAll();
  }

  /** {@code BEGIN ISOLATION <level>} used to run as a plain {@code BEGIN}: the level was dropped, and a level the engine does not have was accepted. */
  @Test
  void beginTakesTheIsolationLevel() throws Exception {
    final DatabaseInternal database = (DatabaseInternal) console.getDatabase();

    assertThat(console.parse("begin")).isTrue();
    assertThat(database.getTransaction().getIsolationLevel()).isEqualTo(Database.TRANSACTION_ISOLATION_LEVEL.READ_COMMITTED);
    assertThat(console.parse("rollback")).isTrue();

    assertThat(console.parse("begin isolation repeatable_read")).isTrue();
    assertThat(database.getTransaction().getIsolationLevel()).isEqualTo(Database.TRANSACTION_ISOLATION_LEVEL.REPEATABLE_READ);
    assertThat(console.parse("rollback")).isTrue();

    assertThatThrownBy(() -> console.parse("begin isolation serializable")).isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("SERIALIZABLE");
    assertThat(database.isTransactionActive()).isFalse();

    assertThatThrownBy(() -> console.parse("begin something else")).isInstanceOf(ConsoleException.class);
    assertThat(database.isTransactionActive()).isFalse();
  }

  /** The openCypher {@code LOAD CSV} clause is a statement of the engine, not the console's {@code load <file>} command. */
  @Test
  void cypherLoadCsvIsRunByTheEngine() throws Exception {
    final File csv = new File("./target/console-command-word.csv");
    Files.writeString(csv.toPath(), "a,b\n1,2\n3,4\n");
    try {
      assertThat(console.parse("set language = cypher")).isTrue();

      final StringBuilder buffer = new StringBuilder();
      console.setOutput(buffer::append);
      assertThat(console.parse("LOAD CSV WITH HEADERS FROM 'file://" + csv.getAbsolutePath() + "' AS row RETURN row.a AS a, row.b AS b"))
          .isTrue();

      assertThat(buffer.toString()).doesNotContain("not found").contains("Command executed").containsPattern("\\|0\\s*\\|1\\s*\\|2\\s*\\|")
          .containsPattern("\\|1\\s*\\|3\\s*\\|4\\s*\\|");
    } finally {
      Files.deleteIfExists(csv.toPath());
    }
  }

  /** A script file whose name starts with csv is still a file to load, and the clause is found whatever its spacing and case. */
  @Test
  void loadOfAFileNamedLikeCsvRunsTheScriptAndTheClauseToleratesSpacing() throws Exception {
    final File csv = new File("./target/console-command-word2.csv");
    Files.writeString(csv.toPath(), "a,b\n1,2\n");
    final File[] scripts = { new File("csv.cypher"), new File("csv-data.cypher"), new File("csvfrom.cypher") };
    try {
      assertThat(console.parse("set language = cypher")).isTrue();

      for (final File script : scripts) {
        Files.writeString(script.toPath(), "RETURN 'ran " + script.getName() + "' AS v;\n");
        final StringBuilder buffer = new StringBuilder();
        console.setOutput(buffer::append);
        assertThat(console.parse("load " + script.getName())).isTrue();
        assertThat(buffer.toString()).contains("ran " + script.getName());
      }

      final StringBuilder buffer = new StringBuilder();
      console.setOutput(buffer::append);
      assertThat(console.parse("  lOaD   \t CsV   from 'file://" + csv.getAbsolutePath() + "' AS row RETURN row[0] AS a")).isTrue();
      assertThat(buffer.toString()).doesNotContain("not found").contains("Command executed");
    } finally {
      Files.deleteIfExists(csv.toPath());
      for (final File script : scripts)
        Files.deleteIfExists(script.toPath());
    }
  }

  /** The console command is still there: {@code load <file>} runs the statements of the file. */
  @Test
  void loadStillRunsAScript() throws Exception {
    final File script = new File("./target/console-command-word.sql");
    Files.writeString(script.toPath(), "create document type Loaded;\ninsert into Loaded set name = 'from the file';\n");
    try {
      assertThat(console.parse("load " + script.getPath())).isTrue();

      final StringBuilder buffer = new StringBuilder();
      console.setOutput(buffer::append);
      assertThat(console.parse("select from Loaded")).isTrue();
      assertThat(buffer.toString()).contains("from the file");
    } finally {
      Files.deleteIfExists(script.toPath());
    }
  }
}
