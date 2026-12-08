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
package com.arcadedb.integration.exporter;

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.integration.TestHelper;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.utility.FileUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.File;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * An export whose type filters keep an edge type but leave out the vertex type of one of its endpoints wrote the edge anyway: the
 * file then named a vertex it did not hold, and IMPORT DATABASE of it failed with "In vertex not found" although the export had
 * reported OK (issue #14242). The edge is now left out of the export (and counted in skippedEdges), so the file can be imported.
 * <p>
 * The production fix is the exported-vertex check of JsonlExporterFormat (issue #14636): an edge is written only when both of its
 * vertices are in the file, which also covers a vertex type a filter left out. These tests pin the filter cases that check covers:
 * includeTypes as well as excludeTypes, an edge pointing INTO the kept type from the excluded one, and lightweight edges.
 */
class ExportTypeFilterEndpointsTest {
  private static final String SOURCE      = "target/databases/test-export-filter-endpoints-src";
  private static final String TARGET      = "target/databases/test-export-filter-endpoints-dst";
  private static final String EXPORT_FILE = "export-filter-endpoints.jsonl.tgz";

  private Database source;

  @BeforeEach
  @AfterEach
  void cleanUp() {
    if (source != null && source.isOpen())
      source.close();
    FileUtils.deleteRecursively(new File(SOURCE));
    FileUtils.deleteRecursively(new File(TARGET));
    FileUtils.deleteRecursively(new File("exports/" + EXPORT_FILE));
    TestHelper.checkActiveDatabases();
  }

  private void createGraph() {
    source = new DatabaseFactory(SOURCE).create();
    source.getSchema().createVertexType("A");
    source.getSchema().createVertexType("B");
    source.getSchema().createEdgeType("E");
    source.transaction(() -> {
      final MutableVertex a1 = source.newVertex("A").set("n", 1).save();
      final MutableVertex a2 = source.newVertex("A").set("n", 2).save();
      final MutableVertex b1 = source.newVertex("B").set("n", 3).save();
      a1.newEdge("E", a2).save();
      a1.newEdge("E", b1).save();
      b1.newEdge("E", a1).save();
    });
  }

  private Result exportWith(final String filter) {
    return source.command("sql", "EXPORT DATABASE file://" + EXPORT_FILE + " WITH overwrite = true, " + filter).next();
  }

  private Database importExport() {
    final Database target = new DatabaseFactory(TARGET).create();
    target.command("sql", "IMPORT DATABASE file://" + new File("exports/" + EXPORT_FILE).getAbsolutePath()).close();
    return target;
  }

  @Test
  void excludingAVertexTypeLeavesOutTheEdgesThatEndThere() {
    createGraph();

    final Result report = exportWith("excludeTypes = 'B'");

    assertThat(report.<Long>getProperty("vertices")).isEqualTo(2L);
    assertThat(report.<Long>getProperty("edges")).isEqualTo(1L);
    assertThat(report.<Long>getProperty("skippedEdges")).isEqualTo(2L);

    try (final Database target = importExport()) {
      assertThat(target.countType("A", false)).isEqualTo(2L);
      assertThat(target.countType("E", false)).isEqualTo(1L);
    }
  }

  @Test
  void includingTheEdgeTypeWithOnlyOneOfItsVertexTypesImportsToo() {
    createGraph();

    final Result report = exportWith("includeTypes = 'A,E'");

    assertThat(report.<Long>getProperty("edges")).isEqualTo(1L);
    assertThat(report.<Long>getProperty("skippedEdges")).isEqualTo(2L);

    try (final Database target = importExport()) {
      assertThat(target.countType("E", false)).isEqualTo(1L);
    }
  }

  @Test
  void excludingAVertexTypeLeavesOutTheLightweightEdgesThatEndThere() {
    source = new DatabaseFactory(SOURCE).create();
    source.getSchema().createVertexType("A");
    source.getSchema().createVertexType("B");
    source.getSchema().createEdgeType("L");
    source.transaction(() -> {
      final MutableVertex a1 = source.newVertex("A").set("n", 1).save();
      final MutableVertex a2 = source.newVertex("A").set("n", 2).save();
      final MutableVertex b1 = source.newVertex("B").set("n", 3).save();
      a1.newLightEdge("L", a2);
      a1.newLightEdge("L", b1);
      b1.newLightEdge("L", a1);
    });

    final Result report = exportWith("excludeTypes = 'B'");

    assertThat(report.<Long>getProperty("vertices")).isEqualTo(2L);
    assertThat(report.<Long>getProperty("edges")).isEqualTo(1L);
    assertThat(report.<Long>getProperty("skippedEdges")).isEqualTo(2L);

    try (final Database target = importExport()) {
      assertThat(target.countType("A", false)).isEqualTo(2L);
      final long edgesOfA = target.query("sql", "SELECT sum(out('L').size()) AS c FROM A").next().<Number>getProperty("c").longValue();
      assertThat(edgesOfA).isEqualTo(1L);
    }
  }

  @Test
  void withoutATypeFilterEveryEdgeIsExported() {
    createGraph();

    final Result report = exportWith("compressionLevel = 6");

    assertThat(report.<Long>getProperty("edges")).isEqualTo(3L);
    assertThat(report.<Object>getProperty("skippedEdges")).isNull();
  }
}
