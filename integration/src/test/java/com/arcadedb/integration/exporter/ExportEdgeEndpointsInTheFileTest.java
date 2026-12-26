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
import com.arcadedb.graph.Edge;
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
 * The export reads the vertices and then the edges with no snapshot, so an edge written (with its new vertex) by a concurrent writer in
 * between is an edge whose endpoint the file does not hold: IMPORT DATABASE of the file failed with "In vertex not found" although the
 * export had reported OK. That race is covered by {@link Issue14636ExportOfAGraphBeingWrittenToTest}. The same file was made with
 * includeRecords, which named an edge whose other endpoint it did not name: the edge is now left out and counted too (issue #15117).
 */
class ExportEdgeEndpointsInTheFileTest {
  private static final String SOURCE      = "target/databases/test-export-edge-endpoints-src";
  private static final String TARGET      = "target/databases/test-export-edge-endpoints-dst";
  private static final String EXPORT_FILE = "export-edge-endpoints.jsonl.tgz";

  private Database source;
  private String   a1;
  private String   a2;
  private String   edge;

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
    source.getSchema().createEdgeType("E");
    source.transaction(() -> {
      final MutableVertex v1 = source.newVertex("A").set("n", 1).save();
      final MutableVertex v2 = source.newVertex("A").set("n", 2).save();
      final Edge e = v1.newEdge("E", v2);
      a1 = v1.getIdentity().toString();
      a2 = v2.getIdentity().toString();
      edge = e.getIdentity().toString();
    });
  }

  private Result exportRecords(final String records) {
    return source.command("sql", "EXPORT DATABASE file://" + EXPORT_FILE + " WITH overwrite = true, includeRecords = '" + records + "'")
        .next();
  }

  @Test
  void anEdgeWhoseEndpointIsNotInTheFileIsLeftOutAndTheFileImports() {
    createGraph();

    final Result report = exportRecords(a1 + "," + edge);

    assertThat(report.<Long>getProperty("vertices")).isEqualTo(1L);
    assertThat(report.<Object>getProperty("edges")).isNull();
    assertThat(report.<Long>getProperty("skippedEdges")).isEqualTo(1L);

    try (final Database target = new DatabaseFactory(TARGET).create()) {
      target.command("sql", "IMPORT DATABASE file://" + new File("exports/" + EXPORT_FILE).getAbsolutePath()).close();
      assertThat(target.countType("A", false)).isEqualTo(1L);
      assertThat(target.countType("E", false)).isEqualTo(0L);
    }
  }

  @Test
  void anEdgeWithBothEndpointsInTheFileIsExported() {
    createGraph();

    final Result report = exportRecords(a1 + "," + a2 + "," + edge);

    assertThat(report.<Long>getProperty("edges")).isEqualTo(1L);
    assertThat(report.<Object>getProperty("skippedEdges")).isNull();

    try (final Database target = new DatabaseFactory(TARGET).create()) {
      target.command("sql", "IMPORT DATABASE file://" + new File("exports/" + EXPORT_FILE).getAbsolutePath()).close();
      assertThat(target.countType("A", false)).isEqualTo(2L);
      assertThat(target.countType("E", false)).isEqualTo(1L);
    }
  }

  /** A lightweight edge lives in its source vertex: the walk of a named vertex finds it, and its other vertex must be named too. */
  @Test
  void aLightweightEdgeWhoseEndpointIsNotInTheFileIsLeftOutAndTheFileImports() {
    source = new DatabaseFactory(SOURCE).create();
    source.getSchema().createVertexType("A");
    source.getSchema().createEdgeType("L");
    source.transaction(() -> {
      final MutableVertex v1 = source.newVertex("A").set("n", 1).save();
      final MutableVertex v2 = source.newVertex("A").set("n", 2).save();
      final MutableVertex v3 = source.newVertex("A").set("n", 3).save();
      v1.newLightEdge("L", v2);
      v1.newLightEdge("L", v3);
      a1 = v1.getIdentity().toString();
      a2 = v2.getIdentity().toString();
    });

    final Result report = exportRecords(a1 + "," + a2);

    assertThat(report.<Long>getProperty("vertices")).isEqualTo(2L);
    assertThat(report.<Long>getProperty("edges")).isEqualTo(1L);
    assertThat(report.<Long>getProperty("skippedEdges")).isEqualTo(1L);

    try (final Database target = new DatabaseFactory(TARGET).create()) {
      target.command("sql", "IMPORT DATABASE file://" + new File("exports/" + EXPORT_FILE).getAbsolutePath()).close();
      assertThat(target.countType("A", false)).isEqualTo(2L);
      final long edges = target.query("sql", "SELECT sum(out('L').size()) AS c FROM A").next().<Number>getProperty("c").longValue();
      assertThat(edges).isEqualTo(1L);
    }
  }

  /**
   * A named vertex that writes no line (here its type is excluded) still makes the export one with vertices: the edge to it is left
   * out. Deciding "edges alone" from the vertex lines written would have exported it, and the file would not import.
   */
  @Test
  void anEdgeToANamedVertexThatWritesNoLineIsLeftOut() {
    source = new DatabaseFactory(SOURCE).create();
    source.getSchema().createVertexType("A");
    source.getSchema().createVertexType("B");
    source.getSchema().createEdgeType("E");
    source.transaction(() -> {
      final MutableVertex v1 = source.newVertex("A").set("n", 1).save();
      final MutableVertex b1 = source.newVertex("B").set("n", 2).save();
      final Edge e = v1.newEdge("E", b1);
      a2 = b1.getIdentity().toString();
      edge = e.getIdentity().toString();
    });

    final Result report = source.command("sql",
        "EXPORT DATABASE file://" + EXPORT_FILE + " WITH overwrite = true, excludeTypes = 'B', includeRecords = '" + a2 + "," + edge
            + "'").next();

    assertThat(report.<Object>getProperty("vertices")).isNull();
    assertThat(report.<Object>getProperty("edges")).isNull();
    assertThat(report.<Long>getProperty("skippedEdges")).isEqualTo(1L);
  }

  /**
   * includeRecords that names no vertex asks for the edges alone, as an export of the edge types alone does: the edge is exported as
   * it was, its vertices are not asked for. The file is then for a reader other than IMPORT DATABASE, which needs the vertices.
   */
  @Test
  void anEdgeSelectedAloneIsExported() {
    createGraph();

    final Result report = exportRecords(edge);

    assertThat(report.<Long>getProperty("edges")).isEqualTo(1L);
    assertThat(report.<Object>getProperty("skippedEdges")).isNull();
  }

  /**
   * An entry of includeRecords that is not a RID names no record, so no vertex either: it neither fails the export nor turns an
   * export of the edges alone into one that asks for their vertices.
   */
  @Test
  void anEntryThatIsNotARidNamesNoVertex() {
    createGraph();

    final Result report = exportRecords("notARid," + edge);

    assertThat(report.<Object>getProperty("vertices")).isNull();
    assertThat(report.<Long>getProperty("edges")).isEqualTo(1L);
    assertThat(report.<Object>getProperty("skippedEdges")).isNull();
  }
}
