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
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The relationship line of the documentation's own example has no "id". When its endpoint is not in the file the importer built
 * the "cannot create relationship" message from json.getString("id"), which threw, so the line was counted as a JSON error and the
 * relationship was missing from skippedEdges.
 */
class Neo4jRelationshipWithoutIdTest {
  private static final String DATABASE = "target/databases/test-import-neo4j-rel-without-id";

  @TempDir
  Path tempDir;

  @BeforeEach
  @AfterEach
  void cleanUp() {
    FileUtils.deleteRecursively(new File(DATABASE));
    TestHelper.checkActiveDatabases();
  }

  @Test
  void aRelationshipWithoutAnIdAndAMissingEndpointIsASkippedEdge() throws Exception {
    final File file = tempDir.resolve("neo4j.json").toFile();
    Files.writeString(file.toPath(), """
        {"type":"node","id":"0","labels":["User"],"properties":{"name":"Adam"}}
        {"type":"relationship","label":"KNOWS","properties":{},"start":{"id":"0","labels":["User"]},"end":{"id":"9","labels":["User"]}}
        """, StandardCharsets.UTF_8);

    try (final Database database = new DatabaseFactory(DATABASE).create()) {
      final Map<String, Object> report = database.command("sql", "IMPORT DATABASE file://" + file.getAbsolutePath()).next().toMap();

      assertThat(report).containsEntry("skippedEdges", 1L).doesNotContainKey("errors");
    }
  }
}
