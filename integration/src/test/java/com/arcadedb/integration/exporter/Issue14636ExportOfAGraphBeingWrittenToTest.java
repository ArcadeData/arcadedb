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
import com.arcadedb.database.RID;
import com.arcadedb.event.AfterRecordReadListener;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.graph.Vertex;
import com.arcadedb.integration.TestHelper;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.utility.FileUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #14636: {@code EXPORT DATABASE} of a graph that is being written to wrote edges whose vertex it had not exported. The
 * vertices, the documents and the edges are three walks, each reading the database as it is when it runs, so a commit between the
 * first and the last adds edges whose vertices the first walk never saw. The export answered success and {@code IMPORT DATABASE}
 * of the file failed with {@code Out vertex not found}, with its records half loaded.
 * <p>
 * The commit is made deterministic: a listener on the one record of a document type, which the exporter reads between the walk of
 * the vertices and the walk of the edges, commits the new vertices and edges from another thread.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class Issue14636ExportOfAGraphBeingWrittenToTest {
  private static final String SOURCE_PATH = "target/databases/issue14636-source";
  private static final String TARGET_PATH = "target/databases/issue14636-target";
  private static final String FILE        = "target/issue14636-export.jsonl.gz";

  @BeforeEach
  @AfterEach
  void clean() {
    TestHelper.checkActiveDatabases();
    FileUtils.deleteRecursively(new File(SOURCE_PATH));
    FileUtils.deleteRecursively(new File(TARGET_PATH));
    new File(FILE).delete();
  }

  // Regression: #14636 an edge whose vertex the export did not write is left out and counted, the file stays importable
  @Test
  void anEdgeWhoseVertexWasCommittedAfterTheVertexWalkIsLeftOutAndCounted() {
    try (final Database source = new DatabaseFactory(SOURCE_PATH).create()) {
      final RID[] seed = seed(source);

      final Map<String, Object> result = exportWhileCommitting(source, () -> {
        final MutableVertex first = source.newVertex("Person").set("id", 100).save();
        final MutableVertex second = source.newVertex("Person").set("id", 101).save();
        // both vertices are new
        first.newEdge("Knows", second);
        // the source of the lightweight edge was exported, its destination was not
        source.lookupByRID(seed[0], true).asVertex().modify().newLightEdge("Follows", second);
        // the destination was exported, the source of the lightweight edge was not
        first.newLightEdge("Follows", seed[2]);
      });

      assertThat(result.get("vertices")).as("the vertices of the walk that ran before the commit").isEqualTo(3L);
      assertThat(result.get("edges")).as("what was there before the commit").isEqualTo(3L);
      assertThat(result.get("skippedEdges")).as("the three edges of the vertices the file does not hold").isEqualTo(3L);
      assertThat(result).as("a consistent file is not a failed export").doesNotContainKey("skippedRecords");
    }

    try (final Database target = new DatabaseFactory(TARGET_PATH).create()) {
      importInto(target);

      assertThat(target.countType("Person", false)).isEqualTo(3);
      assertThat(target.countType("Knows", false)).isEqualTo(2);
      assertThat(countLightEdges(target, "Follows")).isEqualTo(1);
    }
  }

  // Regression: #14636 a commit that added no edge leaves the export as it was, nothing is reported
  @Test
  void anExportOfAGraphNobodyWritesToReportsNoSkippedEdge() {
    try (final Database source = new DatabaseFactory(SOURCE_PATH).create()) {
      seed(source);

      final Map<String, Object> result = new Exporter(source, FILE).setFormat("jsonl").setOverwrite(true).exportDatabase();

      assertThat(result.get("vertices")).isEqualTo(3L);
      assertThat(result.get("edges")).isEqualTo(3L);
      assertThat(result).doesNotContainKey("skippedEdges");
    }

    try (final Database target = new DatabaseFactory(TARGET_PATH).create()) {
      importInto(target);

      assertThat(target.countType("Person", false)).isEqualTo(3);
      assertThat(target.countType("Knows", false)).isEqualTo(2);
      assertThat(countLightEdges(target, "Follows")).isEqualTo(1);
    }
  }

  // Regression: #14636 an export of the edges alone is what was asked for: no vertex is exported, so no edge is left out
  @Test
  void anExportOfTheEdgeTypesAloneKeepsEveryEdge() {
    try (final Database source = new DatabaseFactory(SOURCE_PATH).create()) {
      seed(source);

      final Exporter exporter = new Exporter(source, FILE).setFormat("jsonl").setOverwrite(true);
      exporter.setSettings(Map.of("excludeTypes", "Person"));
      final Map<String, Object> result = exporter.exportDatabase();

      assertThat(result).doesNotContainKey("vertices");
      assertThat(result.get("edges")).isEqualTo(3L);
      assertThat(result).doesNotContainKey("skippedEdges");
    }
  }

  // Regression: #14636 the same check leaves out the edge whose vertex a type filter left out, which the importer refused too
  @Test
  void anEdgeWhoseVertexTypeAFilterLeftOutIsLeftOutAndCounted() {
    try (final Database source = new DatabaseFactory(SOURCE_PATH).create()) {
      seed(source);
      source.transaction(() -> {
        source.getSchema().createVertexType("Company");
        source.getSchema().createEdgeType("WorksAt");
        final MutableVertex company = source.newVertex("Company").set("name", "Acme").save();
        source.iterateType("Person", false).next().asVertex().modify().newEdge("WorksAt", company);
      });

      final Exporter exporter = new Exporter(source, FILE).setFormat("jsonl").setOverwrite(true);
      exporter.setSettings(Map.of("excludeTypes", "Company"));
      final Map<String, Object> result = exporter.exportDatabase();

      assertThat(result.get("vertices")).isEqualTo(3L);
      assertThat(result.get("edges")).as("the edges between the vertices of the file").isEqualTo(3L);
      assertThat(result.get("skippedEdges")).as("the edge to the vertex of the type the filter left out").isEqualTo(1L);
    }

    try (final Database target = new DatabaseFactory(TARGET_PATH).create()) {
      importInto(target);

      assertThat(target.countType("Person", false)).isEqualTo(3);
      assertThat(target.countType("Knows", false)).isEqualTo(2);
    }
  }

  private static RID[] seed(final Database database) {
    final RID[] vertices = new RID[3];
    database.transaction(() -> {
      database.getSchema().createVertexType("Person");
      database.getSchema().createEdgeType("Knows");
      database.getSchema().buildEdgeType().withName("Follows").withLightweight(true).create();
      database.getSchema().createDocumentType("Marker");

      final MutableVertex a = database.newVertex("Person").set("id", 1).save();
      final MutableVertex b = database.newVertex("Person").set("id", 2).save();
      final MutableVertex c = database.newVertex("Person").set("id", 3).save();
      a.newEdge("Knows", b);
      b.newEdge("Knows", c);
      a.newLightEdge("Follows", c);
      database.newDocument("Marker").set("id", 1).save();
      vertices[0] = a.getIdentity();
      vertices[1] = b.getIdentity();
      vertices[2] = c.getIdentity();
    });
    return vertices;
  }

  /**
   * Exports the database and, when the exporter reads the record of {@code Marker} (after every vertex was walked, before any edge
   * is), commits {@code write} from another thread.
   */
  private static Map<String, Object> exportWhileCommitting(final Database database, final Runnable write) {
    final Thread exporterThread = Thread.currentThread();
    final AtomicBoolean armed = new AtomicBoolean(true);
    final AtomicReference<Throwable> failure = new AtomicReference<>();
    final AfterRecordReadListener interleave = record -> {
      if (Thread.currentThread() == exporterThread && armed.compareAndSet(true, false)) {
        final Thread writer = new Thread(() -> {
          try {
            database.transaction(write::run);
          } catch (final Throwable t) {
            failure.set(t);
          }
        });
        writer.start();
        try {
          writer.join();
        } catch (final InterruptedException e) {
          Thread.currentThread().interrupt();
        }
      }
      return record;
    };

    final DocumentType marker = database.getSchema().getType("Marker");
    marker.getEvents().registerListener(interleave);
    try {
      final Map<String, Object> result = new Exporter(database, FILE).setFormat("jsonl").setOverwrite(true).exportDatabase();
      assertThat(armed.get()).as("the commit must have been interleaved between the two walks").isFalse();
      assertThat(failure.get()).isNull();
      return result;
    } finally {
      marker.getEvents().unregisterListener(interleave);
    }
  }

  private static void importInto(final Database target) {
    target.command("sql", "IMPORT DATABASE file://" + new File(FILE).getAbsolutePath()).close();
  }

  private static long countLightEdges(final Database database, final String type) {
    long count = 0;
    try (final ResultSet vertices = database.query("sql", "SELECT FROM Person")) {
      while (vertices.hasNext()) {
        final Vertex vertex = vertices.next().getVertex().get();
        for (final Object edge : vertex.getEdges(Vertex.DIRECTION.OUT, type))
          ++count;
      }
    }
    return count;
  }
}
