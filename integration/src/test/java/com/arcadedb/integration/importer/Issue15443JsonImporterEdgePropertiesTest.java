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
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.utility.FileUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Regression test for issue #15443 on the JSON importer: an edge of a mapping was created without its properties and then saved
 * again with them, so a MANDATORY edge property was refused at the first save (and the key of an edge type with partitioned bucket
 * selection at the second). The edge is now created once, with its properties.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class Issue15443JsonImporterEdgePropertiesTest {
  private static final String DATABASE_PATH = "target/databases/issue15443-json-edge-properties";

  @BeforeEach
  @AfterEach
  void clean() {
    TestHelper.checkActiveDatabases();
    FileUtils.deleteRecursively(new File(DATABASE_PATH));
  }

  @Test
  void edgeWithAMandatoryPropertyIsImported() throws Exception {
    try (final Database database = new DatabaseFactory(DATABASE_PATH).create()) {
      database.command("sql", "CREATE EDGE TYPE HAS_MANAGER");
      database.command("sql", "CREATE PROPERTY HAS_MANAGER.id STRING (mandatory true)");
    }

    final String mapping = """
        {
          "Users":[
            {
              "@cat":"v",
              "@type":"User",
              "@id":"id",
              "id":"<EmployeeID>",
              "@idType":"string",
              "@strategy": "merge",
              "EmployeeID": "@ignore",
              "ManagerID":{
                "@cat":"e",
                "@type":"HAS_MANAGER",
                "@cardinality":"no-duplicates",
                "@in": {
                  "@cat":"v",
                  "@type":"User",
                  "@id":"id",
                  "@idType": "string",
                  "@strategy": "merge",
                  "EmployeeID": "@ignore",
                  "id":"<../ManagerID>"
                }
              }
            }
          ]
        }""";

    new Importer(new String[] { "-url", "file://src/test/resources/importer-employees.json", "-database", DATABASE_PATH, "-mapping",
        mapping }).load();

    final Database database = new DatabaseFactory(DATABASE_PATH).open();
    try {
      final List<Result> edges = database.query("sql", "SELECT id, out.Name AS source, in.Name AS target FROM HAS_MANAGER ORDER BY source").stream()
          .toList();
      assertThat(edges).hasSize(3);
      assertThat(edges.stream().map(r -> r.<String>getProperty("source") + "->" + r.<String>getProperty("target") + ":" + r.getProperty("id")))
          .containsExactly("Albert->Dave:1232", "Dave->Marcus:1234", "Win->Marcus:1234");
    } finally {
      database.drop();
    }
  }
}
