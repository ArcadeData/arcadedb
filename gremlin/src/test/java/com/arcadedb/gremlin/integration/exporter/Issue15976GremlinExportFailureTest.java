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
package com.arcadedb.gremlin.integration.exporter;

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseContext;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.integration.exporter.ExportException;
import com.arcadedb.integration.exporter.Exporter;
import com.arcadedb.security.SecurityDatabaseUser;
import com.arcadedb.utility.FileUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.nio.file.Files;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #15976, GraphML and GraphSON arms: the same failed-export contract as the JSONL regression test in the
 * integration module. A user with no {@code readRecord} makes the graph walk fail half way through the write;
 * the export must leave no file at the target, must not truncate the previous good export behind it, and must
 * leave no staged temp or lock file behind.
 */
class Issue15976GremlinExportFailureTest {
  private static final String DATABASE_PATH = "target/databases/Issue15976GremlinExportFailureTest";

  private Database database;
  private File     graphmlFile;
  private File     graphsonFile;

  @BeforeEach
  void setUp() {
    FileUtils.deleteRecursively(new File(DATABASE_PATH));
    graphmlFile = new File("target", "issue15976-" + UUID.randomUUID() + ".graphml.tgz");
    graphsonFile = new File("target", "issue15976-" + UUID.randomUUID() + ".graphson.tgz");
    // WITH A SECURITY MANAGER: WITHOUT ONE NO USER IS EVER ASKED FOR readRecord, AND THE FAILURE BELOW CANNOT HAPPEN
    database = new DatabaseFactory(DATABASE_PATH).setSecurity(db -> {
    }).create();
  }

  @AfterEach
  void tearDown() {
    if (database != null && database.isOpen()) {
      unbindCurrentUser();
      database.drop();
    }
    deleteLeftovers(graphmlFile);
    deleteLeftovers(graphsonFile);
    FileUtils.deleteRecursively(new File(DATABASE_PATH));
  }

  @Test
  void failedGraphMLExportKeepsThePreviousExportUntouched() throws Exception {
    failedOverwriteKeepsPreviousExport("graphml", graphmlFile);
  }

  @Test
  void failedGraphSONExportKeepsThePreviousExportUntouched() throws Exception {
    failedOverwriteKeepsPreviousExport("graphson", graphsonFile);
  }

  private void failedOverwriteKeepsPreviousExport(final String format, final File exportFile) throws Exception {
    createPeople("Ann", "Bob");
    newExporter(format, exportFile).exportDatabase();
    final byte[] firstExport = Files.readAllBytes(exportFile.toPath());
    assertThat(firstExport).as("the first %s export", format).isNotEmpty();

    createPeople("Cid");

    bindUserWithNoRights();
    assertThatThrownBy(() -> newExporter(format, exportFile).exportDatabase()).isInstanceOf(ExportException.class);
    unbindCurrentUser();
    // The exporter walks the database through a shared graph and closes that graph: the closing must
    // not close the caller's database with it.
    assertThat(database.isOpen()).as("the caller's database after a failed %s export", format).isTrue();

    assertThat(Files.readAllBytes(exportFile.toPath())).as("the previous %s export after a failed overwrite", format)
        .isEqualTo(firstExport);
    assertThat(leftoversOf(exportFile)).as("temp and lock files of the failed %s export", format).isEmpty();

    // AND A SUCCESSFUL OVERWRITE STILL REPLACES IT
    newExporter(format, exportFile).exportDatabase();
    assertThat(database.isOpen()).as("the caller's database after a successful %s export", format).isTrue();
    assertThat(Files.readAllBytes(exportFile.toPath())).as("the %s export after a successful overwrite", format)
        .isNotEqualTo(firstExport);
  }

  private Exporter newExporter(final String format, final File exportFile) {
    final Exporter exporter = new Exporter(database, exportFile.getPath());
    exporter.setFormat(format);
    exporter.setOverwrite(true);
    return exporter;
  }

  private void createPeople(final String... names) {
    if (!database.getSchema().existsType("Person"))
      database.getSchema().createVertexType("Person");
    database.transaction(() -> {
      for (final String name : names)
        database.newVertex("Person").set("name", name).save();
    });
  }

  private List<String> leftoversOf(final File exportFile) {
    final File[] files = exportFile.getParentFile().listFiles();
    if (files == null)
      return List.of();
    final String exportName = exportFile.getName();
    return Arrays.stream(files).map(File::getName)
        .filter(name -> name.startsWith(".arcadedb-export-") || (name.startsWith(exportName) && !name.equals(exportName))).sorted()
        .toList();
  }

  private void deleteLeftovers(final File exportFile) {
    exportFile.delete();
    for (final String name : leftoversOf(exportFile))
      new File(exportFile.getParentFile(), name).delete();
  }

  private void bindUserWithNoRights() {
    final SecurityDatabaseUser user = new SecurityDatabaseUser() {
      @Override
      public String getName() {
        return "reader";
      }

      @Override
      public boolean requestAccessOnDatabase(final DATABASE_ACCESS access) {
        return false;
      }

      @Override
      public boolean requestAccessOnFile(final int fileId, final ACCESS access) {
        return false;
      }

      @Override
      public boolean requestAccessOnType(final String typeName, final ACCESS access) {
        return false;
      }

      @Override
      public long getResultSetLimit() {
        return -1;
      }

      @Override
      public long getReadTimeout() {
        return -1;
      }
    };
    DatabaseContext.INSTANCE.getContext(database.getDatabasePath()).setCurrentUser(user);
  }

  private void unbindCurrentUser() {
    DatabaseContext.INSTANCE.getContext(database.getDatabasePath()).setCurrentUser(null);
  }
}
