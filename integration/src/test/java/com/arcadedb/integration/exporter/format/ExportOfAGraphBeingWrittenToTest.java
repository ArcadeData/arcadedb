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
package com.arcadedb.integration.exporter.format;

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.RID;
import com.arcadedb.graph.Edge;
import com.arcadedb.graph.LightEdge;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.graph.Vertex;
import com.arcadedb.integration.TestHelper;
import com.arcadedb.integration.exporter.Exporter;
import com.arcadedb.utility.FileUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The export walks the vertices and then the edges. A graph that is written to in between holds edges whose vertex the first walk did
 * not see, and those edges were written all the same: a line of the file naming a vertex the file does not hold, which the importer
 * refuses ("Out vertex not found") so that the whole import fails after an export that reported success. The edges of a vertex the
 * export did not write are now left out and counted in {@code skippedEdges}.
 */
class ExportOfAGraphBeingWrittenToTest {
  private static final String SOURCE_PATH = "target/databases/export-graph-written-to-source";
  private static final String TARGET_PATH = "target/databases/export-graph-written-to-target";
  private static final String FILE        = "target/export-graph-written-to.jsonl.tgz";

  @BeforeEach
  @AfterEach
  void clean() {
    JsonlExporterFormat.afterVerticesForTesting = null;
    TestHelper.checkActiveDatabases();
    FileUtils.deleteRecursively(new File(SOURCE_PATH));
    FileUtils.deleteRecursively(new File(TARGET_PATH));
    new File(FILE).delete();
  }

  @Test
  void edgesOfAVertexCreatedAfterTheVerticesWereWalkedAreLeftOutAndTheExportImports() {
    try (final Database source = new DatabaseFactory(SOURCE_PATH).create()) {
      source.transaction(() -> {
        source.getSchema().buildVertexType().withName("Person").create();
        source.getSchema().buildEdgeType().withName("Knows").create();
        source.getSchema().buildEdgeType().withName("Follows").withLightweight(true).create();
        final MutableVertex a = source.newVertex("Person").set("id", 0).save();
        final MutableVertex b = source.newVertex("Person").set("id", 1).save();
        a.newEdge("Knows", b);
        a.newEdge("Follows", b);
      });

      // a commit between the walk of the vertices and the walk of the edges: a new vertex, and an edge of each kind to it from a
      // vertex the export did write, and from it back
      JsonlExporterFormat.afterVerticesForTesting = () -> source.transaction(() -> {
        final Vertex a = source.query("sql", "select from Person where id = 0").next().getVertex().get();
        final Vertex b = source.query("sql", "select from Person where id = 1").next().getVertex().get();
        final MutableVertex c = source.newVertex("Person").set("id", 2).save();
        a.asVertex().modify().newEdge("Knows", c);
        a.asVertex().modify().newEdge("Follows", c);
        c.newEdge("Knows", b);
      });

      final Map<String, Object> result = new Exporter(source, FILE).setFormat("jsonl").setOverwrite(true).exportDatabase();

      assertThat(result.get("vertices")).isEqualTo(2L);
      assertThat(result.get("edges")).as("the two edges between the vertices the export wrote").isEqualTo(2L);
      assertThat(result.get("skippedEdges")).as("the three edges of the vertex created during the export").isEqualTo(3L);
    }

    try (final Database target = new DatabaseFactory(TARGET_PATH).create()) {
      target.command("sql", "IMPORT DATABASE file://" + new File(FILE).getAbsolutePath()).close();

      assertThat(target.countType("Person", false)).isEqualTo(2);
      assertThat(target.countType("Knows", false)).isEqualTo(1);
      assertThat(outEdgesOf(target, 0)).containsExactlyInAnyOrder("Knows/regular->1", "Follows/light->1");
    }
  }

  @Test
  void aTypeFilterThatKeepsNoVertexTypeStillExportsTheEdgesAlone() {
    try (final Database source = new DatabaseFactory(SOURCE_PATH).create()) {
      source.transaction(() -> {
        source.getSchema().buildVertexType().withName("Person").create();
        source.getSchema().buildEdgeType().withName("Knows").create();
        final MutableVertex a = source.newVertex("Person").set("id", 0).save();
        final MutableVertex b = source.newVertex("Person").set("id", 1).save();
        a.newEdge("Knows", b);
      });

      final Exporter exporter = new Exporter(source, FILE).setFormat("jsonl").setOverwrite(true);
      exporter.setSettings(Map.of("includeTypes", "Knows"));
      final Map<String, Object> result = exporter.exportDatabase();

      assertThat(result.get("edges")).isEqualTo(1L);
      assertThat(result).doesNotContainKey("skippedEdges");
    }
  }

  @Test
  void theExportedVerticesAreTrackedAcrossBucketsAndPastTheRangeOfAnInt() {
    final ExportedVertices exported = new ExportedVertices();
    final RID[] written = { new RID(3, 0), new RID(3, 16_777_215), new RID(3, 16_777_216), new RID(3, (1L << 33) + 5), new RID(250, 7),
        new RID(0, 1L << 40) };
    for (final RID rid : written)
      exported.add(rid);

    for (final RID rid : written)
      assertThat(exported.contains(rid)).as(rid.toString()).isTrue();

    assertThat(exported.contains(new RID(3, 1))).isFalse();
    assertThat(exported.contains(new RID(3, 16_777_214))).isFalse();
    assertThat(exported.contains(new RID(3, (1L << 33) + 4))).isFalse();
    assertThat(exported.contains(new RID(250, 6))).isFalse();
    assertThat(exported.contains(new RID(4, 7))).as("a bucket nothing was written in").isFalse();
    assertThat(exported.contains(new RID(9_999, 0))).as("a bucket past the ones seen").isFalse();
    assertThat(exported.contains(new RID(250, 1L << 50))).as("a chunk past the ones seen").isFalse();
  }

  private static List<String> outEdgesOf(final Database database, final int id) {
    final List<String> found = new ArrayList<>();
    database.transaction(() -> {
      final Vertex vertex = database.query("sql", "select from Person where id = ?", id).next().getVertex().get();
      for (final Edge edge : vertex.getEdges(Vertex.DIRECTION.OUT))
        found.add(edge.getTypeName() + (edge instanceof LightEdge ? "/light" : "/regular") + "->" + edge.getInVertex().get("id"));
    });
    return found;
  }
}
