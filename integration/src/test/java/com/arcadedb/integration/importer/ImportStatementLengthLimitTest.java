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
import com.arcadedb.integration.importer.graph.GraphImporter;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.utility.FileUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * An import is not refused by {@link GlobalConfiguration#QUERY_MAX_STATEMENT_LENGTH}: neither the definitions of the database it
 * reads nor its own commands.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class ImportStatementLengthLimitTest {
  private static final String SOURCE_PATH = "target/databases/statement-length-source";
  private static final String TARGET_PATH = "target/databases/statement-length-target";
  private static final String FILE        = "target/statement-length.jsonl.tgz";
  private static final String COMMENT     = " /*" + "x".repeat(3000) + "*/";

  @BeforeEach
  @AfterEach
  void clean() {
    GlobalConfiguration.QUERY_MAX_STATEMENT_LENGTH.reset();
    TestHelper.checkActiveDatabases();
    FileUtils.deleteRecursively(new File(SOURCE_PATH));
    FileUtils.deleteRecursively(new File(TARGET_PATH));
    new File(FILE).delete();
  }

  @Test
  void theDefinitionsOfAnExportAreRestored() throws Exception {
    try (final Database source = new DatabaseFactory(SOURCE_PATH).create()) {
      source.command("sql", "CREATE DOCUMENT TYPE Article").close();
      source.command("sql", "CREATE PROPERTY Article.d INTEGER (default 1" + " + 1".repeat(1000) + ")").close();
      source.command("sql", "DEFINE FUNCTION f.one \"SELECT 1 AS v" + COMMENT + "\" LANGUAGE sql").close();
      source.transaction(() -> source.newDocument("Article").set("a", 1).save());
      source.getSchema().buildMaterializedView().withName("Articles").withQuery("SELECT a FROM Article" + COMMENT).create();
    }
    new Exporter(("-f " + FILE + " -d " + SOURCE_PATH + " -o -format jsonl").split(" ")).exportDatabase();

    GlobalConfiguration.QUERY_MAX_STATEMENT_LENGTH.setValue(1000L);
    new Importer(
        ("-url " + new File(FILE).getAbsolutePath() + " -database " + TARGET_PATH + " -forceDatabaseCreate true").split(" ")).load();

    try (final Database target = new DatabaseFactory(TARGET_PATH).open()) {
      target.transaction(() -> target.newDocument("Article").set("a", 2).save());
      try (final ResultSet rs = target.query("sql", "SELECT d, `f.one`() AS one FROM Article WHERE a = 2")) {
        final var row = rs.next();
        assertThat(row.<Integer>getProperty("d")).isEqualTo(1001);
        assertThat(row.<Number>getProperty("one").intValue()).isEqualTo(1);
      }
      target.getSchema().getMaterializedView("Articles").refresh();
      assertThat(target.countType("Articles", false)).isEqualTo(2);
    }
  }

  @Test
  void theCommandsOfAnImportRun() {
    GlobalConfiguration.QUERY_MAX_STATEMENT_LENGTH.setValue(1000L);
    try (final Database database = new DatabaseFactory(TARGET_PATH).create()) {
      GraphImporter.executePostImportCommands(database,
          List.of(new GraphImporter.PostImportCommand("sql", "CREATE DOCUMENT TYPE AfterImport" + COMMENT)));
      assertThat(database.getSchema().existsType("AfterImport")).isTrue();
    }
  }
}
