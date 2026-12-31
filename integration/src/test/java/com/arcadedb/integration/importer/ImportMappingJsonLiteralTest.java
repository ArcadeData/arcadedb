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

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@code IMPORT DATABASE ... WITH mapping = { ... }} handed the importer {@code Map.toString()} of the JSON literal, which is not
 * JSON ({@code {F=[{@type=a b}]}}). The importer's lenient parser read it back only while no key or value held a space, '/', ',',
 * ':', '=', '#', ';' or a bracket, so a mapping like the one of the documentation (an {@code @in} vertex whose id is {@code "<../ManagerID>"})
 * and any type or property name with a space were refused as malformed JSON.
 */
class ImportMappingJsonLiteralTest {
  private static final String DATABASE = "target/databases/test-import-mapping-literal";
  private static final File   FILE     = new File("target/importer-mapping-literal.json");

  private Database database;

  @BeforeEach
  @AfterEach
  void cleanUp() {
    if (database != null && database.isOpen())
      database.close();
    FILE.delete();
    final DatabaseFactory factory = new DatabaseFactory(DATABASE);
    if (factory.exists())
      factory.open().drop();
    else
      FileUtils.deleteRecursively(new File(DATABASE));
    TestHelper.checkActiveDatabases();
  }

  private void importWithMapping(final String json, final String mappingLiteral) throws Exception {
    Files.writeString(FILE.toPath(), json, StandardCharsets.UTF_8);
    database = new DatabaseFactory(DATABASE).create();
    database.command("sql", "IMPORT DATABASE file://" + FILE.getAbsolutePath() + " WITH mapping = " + mappingLiteral).close();
  }

  @Test
  void theMappingShapeOfTheDocumentationIsAccepted() throws Exception {
    importWithMapping("{\"Users\":[{\"id\":\"1234\",\"ManagerID\":\"1230\",\"Name\":\"Marcus\"}]}", """
        {"Users": [{"@cat": "v", "@type": "User", "@id": "id", "@idType": "string", "@strategy": "merge", "EmployeeID": "@ignore",
          "ManagerID": {"@cat": "e", "@type": "HAS_MANAGER", "@cardinality": "no-duplicates",
            "@in": {"@cat": "v", "@type": "User", "@id": "id", "@idType": "string", "@strategy": "merge", "EmployeeID": "@ignore",
              "id": "<../ManagerID>"}}}]}""");

    assertThat(database.countType("User", false)).isEqualTo(2L);
    assertThat(database.countType("HAS_MANAGER", false)).isEqualTo(1L);
    try (final ResultSet result = database.query("sql", "select from User where id = '1230'")) {
      assertThat(result.hasNext()).isTrue();
    }
  }

  @Test
  void aTypeNameWithASpaceOrASlashIsKeptAsWritten() throws Exception {
    importWithMapping("{\"F\":[{\"id\":1}]}", "{\"F\": [{\"@cat\": \"v\", \"@type\": \"My Type/1\"}]}");

    assertThat(database.getSchema().existsType("My Type/1")).isTrue();
    assertThat(database.countType("My Type/1", false)).isEqualTo(1L);
  }
}
