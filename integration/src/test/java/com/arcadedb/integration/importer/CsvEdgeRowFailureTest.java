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

import com.arcadedb.integration.TestHelper;
import com.arcadedb.database.DatabaseFactory;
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
 * An edges file imported without a vertex key setting answered OK with no edge and no error: every row died on a
 * NullPointerException that the edge loop logs and skips. A row that fails for another reason (a from / to value that is not a
 * number under typeIdType Long) was dropped the same way, without being counted anywhere in the report.
 */
class CsvEdgeRowFailureTest {
  private static final String DATABASE = "target/databases/test-import-csv-edge-row-failure";
  private static final File   VERTICES = new File("target/importer-edge-row-failure-v.csv");
  private static final File   EDGES    = new File("target/importer-edge-row-failure-e.csv");

  @BeforeEach
  @AfterEach
  void cleanUp() {
    VERTICES.delete();
    EDGES.delete();
    final DatabaseFactory factory = new DatabaseFactory(DATABASE);
    if (factory.exists())
      factory.open().drop();
    else
      FileUtils.deleteRecursively(new File(DATABASE));
    TestHelper.checkActiveDatabases();
  }

  private Map<String, Object> importGraph(final String edges, final String... extraArgs) throws Exception {
    Files.writeString(VERTICES.toPath(), "id,name\n1,A\n2,B\n3,C\n", StandardCharsets.UTF_8);
    Files.writeString(EDGES.toPath(), edges, StandardCharsets.UTF_8);
    final String[] base = { "-vertices", "file://" + VERTICES.getAbsolutePath(), "-edges", "file://" + EDGES.getAbsolutePath(),
        "-database", DATABASE, "-forceDatabaseCreate", "true", "-delimiter", ",", "-vertexType", "P", "-edgeType", "K",
        "-edgeFromField", "src", "-edgeToField", "dst" };
    final String[] args = new String[base.length + extraArgs.length];
    System.arraycopy(base, 0, args, 0, base.length);
    System.arraycopy(extraArgs, 0, args, base.length, extraArgs.length);
    return new Importer(args).load();
  }

  @Test
  void edgesWithoutATypeIdPropertyAreRefused() {
    assertThatThrownBy(() -> importGraph("src,dst\n1,2\n2,3\n")).hasStackTraceContaining("Specify -typeIdProperty")
        .hasStackTraceContaining("-edgeFromField");
  }

  @Test
  void anEdgeRowThatFailsIsCountedAsAnError() throws Exception {
    final Map<String, Object> report = importGraph("src,dst\n1,2\n1,x\n2,3\n", "-typeIdProperty", "id", "-typeIdUnique", "true",
        "-typeIdType", "Long");

    assertThat(report).containsEntry("createdEdges", 2L);
    assertThat(report).containsEntry("errors", 1L);
  }

  @Test
  void aCleanEdgesFileReportsNoError() throws Exception {
    final Map<String, Object> report = importGraph("src,dst\n1,2\n2,3\n", "-typeIdProperty", "id", "-typeIdUnique", "true");

    assertThat(report).containsEntry("createdEdges", 2L);
    assertThat(report).doesNotContainKey("errors");
  }
}
