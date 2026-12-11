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
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The Neo4j import read its file three times and counted a line that is not JSON in every pass (one bad line reported as three
 * errors). A failed OrientDB import left the database it had created open, so the path could not be opened again in the JVM.
 */
class ImporterFailureCleanupTest {
  private static final String DATABASE = "target/databases/test-import-failure-cleanup";
  private static final String ORIENT   = "target/databases/test-import-failure-cleanup-orient";
  private static final File   FIXTURES = new File("target/test-import-failure-cleanup-fixtures");

  @BeforeEach
  @AfterEach
  void cleanUp() {
    FileUtils.deleteRecursively(new File(DATABASE));
    FileUtils.deleteRecursively(new File(ORIENT));
    FileUtils.deleteRecursively(FIXTURES);
    FIXTURES.mkdirs();
    TestHelper.checkActiveDatabases();
  }

  @Test
  void aLineThatIsNotJsonIsCountedOnceByTheNeo4jImport() throws Exception {
    final File file = new File(FIXTURES, "neo4j.json");
    Files.writeString(file.toPath(), """
        {"type":"node","id":"1","labels":["A"],"properties":{}}
        {not json
        {"type":"node","id":"2","labels":["A"],"properties":{}}
        {"type":"relationship","id":"0","label":"R","start":{"id":"1"},"end":{"id":"2"},"properties":{}}
        """, StandardCharsets.UTF_8);

    try (final Database database = new DatabaseFactory(DATABASE).create()) {
      final Map<String, Object> report = database.command("sql", "IMPORT DATABASE file://" + file.getAbsolutePath()).next().toMap();

      assertThat(report).containsEntry("createdVertices", 2L).containsEntry("createdEdges", 1L).containsEntry("errors", 1L);
    }
  }

  @Test
  void aNodeOnlyTheVertexPassFailsOnIsCounted() throws Exception {
    final File file = new File(FIXTURES, "neo4j-no-id.json");
    // no "id": the schema pass does not read it, the vertex pass does and refuses the line
    Files.writeString(file.toPath(), """
        {"type":"node","id":"1","labels":["A"],"properties":{}}
        {"type":"node","labels":["A"],"properties":{}}
        """, StandardCharsets.UTF_8);

    try (final Database database = new DatabaseFactory(DATABASE).create()) {
      final Map<String, Object> report = database.command("sql", "IMPORT DATABASE file://" + file.getAbsolutePath()).next().toMap();

      assertThat(report).containsEntry("createdVertices", 1L).containsEntry("errors", 1L);
    }
  }

  @Test
  void aFailedOrientDbImportLeavesTheDatabaseOfTheCallerOpen() throws Exception {
    final File export = duplicatedKeyExport();

    try (final Database database = new DatabaseFactory(DATABASE).create()) {
      assertThatThrownBy(() -> database.command("sql", "IMPORT DATABASE file://" + export.getAbsolutePath())).hasStackTraceContaining(
          "Duplicated key");

      assertThat(database.isOpen()).as("the importer did not create this database, so it is not its to close").isTrue();
    }
  }

  @Test
  void aFailedOrientDbImportClosesTheDatabaseItCreated() throws Exception {
    final File export = duplicatedKeyExport();

    final OrientDBImporter importer = new OrientDBImporter(("-i " + export.getAbsolutePath() + " -d " + ORIENT + " -o").split(" "));
    assertThatThrownBy(importer::run).hasStackTraceContaining("Duplicated key");

    // before the fix the importer's database was still open here: "Found active instance of database ... already in use"
    try (final DatabaseFactory factory = new DatabaseFactory(ORIENT)) {
      final Database database = factory.open();
      assertThat(database.isOpen()).isTrue();
      database.close();
    }
  }

  private File duplicatedKeyExport() throws Exception {
    final File export = new File(FIXTURES, "orient.gz");
    OrientDBExportFixture.write(export, "dupes", """
        {"name":"V","default-cluster-id":5,"cluster-ids":[5],"properties":[]},\
        {"name":"Person","default-cluster-id":10,"cluster-ids":[10],"super-classes":["V"],"properties":[{"name":"name","type":"STRING"}]}""",
        """
        {"name":"Person.name","type":"UNIQUE","algorithm":"SBTREE","clustersToIndex":["person"],"indexDefinition":{"@type":"d",\
        "@class":"OIndexDefinition","className":"Person","field":"name","keyType":"STRING","collate":{"@type":"d","@class":"ODefaultCollate",\
        "name":"default"},"nullValuesIgnored":false},"indexDefinitionClass":"com.orientechnologies.orient.core.index.OPropertyIndexDefinition"}""",
        """
        {"@type":"d","@rid":"#10:0","@class":"Person","@version":1,"name":"A"},\
        {"@type":"d","@rid":"#10:1","@class":"Person","@version":1,"name":"A"}""");

    return export;
  }
}
