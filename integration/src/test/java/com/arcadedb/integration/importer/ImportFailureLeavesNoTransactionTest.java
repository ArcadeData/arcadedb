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
import com.arcadedb.exception.CommandExecutionException;
import com.arcadedb.integration.TestHelper;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.utility.FileUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * An import into a database the caller owns begins a transaction lazily (a type is created) and leaves it open for load() to
 * commit once every source is loaded. When a LATER source failed (the edges file is refused or missing, after the vertices were
 * loaded) nothing rolled it back: the caller kept an active transaction it never began and could not even drop the database.
 */
class ImportFailureLeavesNoTransactionTest {
  private static final String DATABASE = "target/databases/test-import-failure-no-tx";
  private static final File   VERTICES = new File("target/importer-failure-no-tx-v.csv");
  private static final File   EDGES    = new File("target/importer-failure-no-tx-e.csv");

  private Database database;

  @BeforeEach
  @AfterEach
  void cleanUp() {
    if (database != null && database.isOpen()) {
      if (database.isTransactionActive())
        database.rollback();
      database.close();
    }
    VERTICES.delete();
    EDGES.delete();
    final DatabaseFactory factory = new DatabaseFactory(DATABASE);
    if (factory.exists())
      factory.open().drop();
    else
      FileUtils.deleteRecursively(new File(DATABASE));
    TestHelper.checkActiveDatabases();
  }

  private String graphImport(final String edgesFile, final String edgeFromField) {
    return "IMPORT DATABASE WITH vertices = 'file://" + VERTICES.getAbsolutePath() + "', edges = 'file://" + edgesFile
        + "', vertexType = P, edgeType = K, typeIdProperty = id, edgeFromField = " + edgeFromField + ", edgeToField = dst";
  }

  private void writeSources(final String edges) throws Exception {
    Files.writeString(VERTICES.toPath(), "id,name\n1,A\n2,B\n", StandardCharsets.UTF_8);
    Files.writeString(EDGES.toPath(), edges, StandardCharsets.UTF_8);
    database = new DatabaseFactory(DATABASE).create();
  }

  @Test
  void anEdgesSourceThatIsRefusedLeavesNoTransaction() throws Exception {
    writeSources("src,dst\n1,2\n");

    assertThatThrownBy(() -> database.command("sql", graphImport(EDGES.getAbsolutePath(), "nosuchfield")))
        .isInstanceOf(CommandExecutionException.class).rootCause().hasMessageContaining("edgeFromField");

    assertThat(database.isTransactionActive()).isFalse();
  }

  @Test
  void anEdgesSourceThatIsMissingLeavesNoTransaction() throws Exception {
    writeSources("src,dst\n1,2\n");

    assertThatThrownBy(() -> database.command("sql", graphImport(EDGES.getAbsolutePath() + ".missing", "src")))
        .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("the source was not found");

    assertThat(database.isTransactionActive()).isFalse();
  }

  /**
   * A failure BEFORE the importer opened the database must not roll back the transaction the caller had open on entry: the state of
   * the caller's transaction is taken before anything in load() can throw. A value that does not parse is refused by setSettings()
   * since #15123, so it is planted past that check to fail inside load().
   */
  @Test
  void aCallerTransactionSurvivesAnImportThatFailsBeforeOpeningTheDatabase() throws Exception {
    writeSources("src,dst\n1,2\n");
    database.getSchema().createDocumentType("Pending");

    database.begin();
    database.newDocument("Pending").set("k", 1).save();

    final Importer importer = new Importer(database, null);
    importer.setSettings(Map.of("vertices", "file://" + VERTICES.getAbsolutePath(), "vertexType", "P"));
    importer.settings.options.put("maxValueSampling", "abc");

    assertThatThrownBy(importer::load).isInstanceOf(ImportException.class).rootCause().hasMessageContaining("abc");

    assertThat(database.isTransactionActive()).isTrue();
    assertThat(database.getNestedTransactions()).isEqualTo(1);
    database.commit();
    assertThat(database.countType("Pending", false)).isEqualTo(1L);
  }

  /** A setting refused before the import starts is reported in the result, and the caller's transaction is not touched. */
  @Test
  void aCallerTransactionSurvivesAnImportRefusedForASettingValue() throws Exception {
    writeSources("src,dst\n1,2\n");
    database.getSchema().createDocumentType("Pending");

    database.begin();
    database.newDocument("Pending").set("k", 1).save();

    try (final ResultSet resultSet = database.command("sql",
        graphImport(EDGES.getAbsolutePath(), "src") + ", maxValueSampling = 'abc'")) {
      final Result result = resultSet.next();
      assertThat(result.<String>getProperty("result")).isEqualTo("FAIL");
      assertThat(result.<String>getProperty("reason")).contains("maxValueSampling", "abc");
    }

    assertThat(database.isTransactionActive()).isTrue();
    assertThat(database.getNestedTransactions()).isEqualTo(1);
    database.commit();
    assertThat(database.countType("Pending", false)).isEqualTo(1L);
  }

  /**
   * A later source failing while the caller had a transaction open leaves the caller's transaction, with its pending work, at the
   * nesting level the caller left it.
   */
  @Test
  void aCallerTransactionSurvivesAnImportWhoseEdgesSourceIsMissing() throws Exception {
    writeSources("src,dst\n1,2\n");
    database.getSchema().createDocumentType("Pending");

    database.begin();
    database.newDocument("Pending").set("k", 1).save();

    assertThatThrownBy(() -> database.command("sql", graphImport(EDGES.getAbsolutePath() + ".missing", "src")))
        .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("the source was not found");

    assertThat(database.isTransactionActive()).isTrue();
    assertThat(database.getNestedTransactions()).isEqualTo(1);
    database.commit();
    assertThat(database.countType("Pending", false)).isEqualTo(1L);
  }

  @Test
  void aSuccessfulImportLeavesNoTransaction() throws Exception {
    writeSources("src,dst\n1,2\n");

    database.command("sql", graphImport(EDGES.getAbsolutePath(), "src")).close();

    assertThat(database.isTransactionActive()).isFalse();
    assertThat(database.countType("K", false)).isEqualTo(1L);
  }
}
