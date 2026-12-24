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
package com.arcadedb.gremlin.integration.importer;

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.EmbeddedDocument;
import com.arcadedb.graph.Edge;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.graph.Vertex;
import com.arcadedb.server.TestServerHelper;
import com.arcadedb.utility.FileUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #14894: the GraphSON export writes an embedded document as a map with its {@code @type}, but GraphSON carries no schema,
 * so the import of a vertex or an edge holding one failed as a whole with "Type with name 'Emb' was not found" when the target had
 * no such type. Such a document is now imported as a plain map, as the GraphML import does; a type the target has still gives an
 * embedded document.
 */
class Issue14894GraphSONEmbeddedDocumentImportTest {
  private static final String SOURCE_PATH  = "target/databases/issue14894-source";
  private static final String TARGET_PATH  = "target/databases/issue14894-target";
  private static final String FILE         = "issue14894.graphson.tgz";
  private static final File   HAND_WRITTEN = new File("target/issue14894-string-ids.graphson");

  // AN OTHER PRODUCER'S FILE: STRING IDS, SO THE ID-MAPPING PATH OF THE IMPORTER
  private static final String STRING_IDS = """
      {"id":"a","label":"V1","outE":{"E1":[{"id":"e1","inV":"b","properties":{"w":{"@type":"g:Map","@value":["x",{"@type":"g:Int32","@value":5},"@cat","d","@type","Emb"]}}}]},"properties":{"name":[{"id":"a-name","value":"a"}],"e":[{"id":"a-e","value":{"@type":"g:Map","@value":["x",{"@type":"g:Int32","@value":1},"n",{"@type":"g:Map","@value":["y",{"@type":"g:Int32","@value":2},"@cat","d","@type","Inner"]},"@cat","d","@type","Emb"]}}]}}
      {"id":"b","label":"V1","properties":{"name":[{"id":"b-name","value":"b"}]}}
      """;

  @BeforeEach
  @AfterEach
  void clean() {
    TestServerHelper.checkActiveDatabases();
    FileUtils.deleteRecursively(new File(SOURCE_PATH));
    FileUtils.deleteRecursively(new File(TARGET_PATH));
    new File("exports/" + FILE).delete();
    HAND_WRITTEN.delete();
  }

  @Test
  void roundTripIntoDatabaseWithoutTheTypes() {
    exportSource();
    try (final Database target = new DatabaseFactory(TARGET_PATH).create()) {
      target.command("sql", "IMPORT DATABASE file://" + new File("exports/" + FILE).getAbsolutePath());
      assertPlainMaps(target);

      // A MAP IN A LIST IS STORED AS IT IS BY THE ENGINE, SO IT IS LEFT AS IT IS
      final Object list = vertex(target, "a").get("l");
      assertThat(list).isInstanceOf(List.class);
      assertThat(((Map<?, ?>) ((List<?>) list).getFirst()).get("@type")).isEqualTo("Emb");
    }
  }

  @Test
  void roundTripIntoDatabaseWithTheOuterTypeOnly() {
    exportSource();
    try (final Database target = new DatabaseFactory(TARGET_PATH).create()) {
      target.command("sql", "CREATE DOCUMENT TYPE Emb");
      target.command("sql", "IMPORT DATABASE file://" + new File("exports/" + FILE).getAbsolutePath());
      assertOuterEmbedded(target);
    }
  }

  @Test
  void stringIdsIntoDatabaseWithoutTheTypes() throws Exception {
    Files.writeString(HAND_WRITTEN.toPath(), STRING_IDS, StandardCharsets.UTF_8);
    try (final Database target = new DatabaseFactory(TARGET_PATH).create()) {
      target.command("sql", "IMPORT DATABASE file://" + HAND_WRITTEN.getAbsolutePath());
      assertPlainMaps(target);
    }
  }

  @Test
  void spacedStringIdsIntoDatabaseWithoutTheTypes() throws Exception {
    // THE SAME FILE WITH A SPACE AFTER EVERY SEPARATOR, AS A PRODUCER THAT PRETTY-PRINTS ITS LINES WRITES IT: "@type", "Emb"
    final String spaced = STRING_IDS.replace(",", ", ").replace("\":", "\": ");
    assertThat(spaced).contains("\"@type\", \"Emb\"");
    Files.writeString(HAND_WRITTEN.toPath(), spaced, StandardCharsets.UTF_8);
    try (final Database target = new DatabaseFactory(TARGET_PATH).create()) {
      target.command("sql", "IMPORT DATABASE file://" + HAND_WRITTEN.getAbsolutePath());
      assertPlainMaps(target);
    }
  }

  /**
   * The id-mapping path reads one line at a time (issue #14830) and creates a type for each label it meets: a label that carries
   * the name of the missing document type, on a line read earlier, does not make the maps that follow documents of it.
   */
  @Test
  void aLabelReadEarlierIsNotTheMissingDocumentType() throws Exception {
    Files.writeString(HAND_WRITTEN.toPath(), "{\"id\":\"z\",\"label\":\"Emb\"}\n" + STRING_IDS, StandardCharsets.UTF_8);
    try (final Database target = new DatabaseFactory(TARGET_PATH).create()) {
      target.command("sql", "IMPORT DATABASE file://" + HAND_WRITTEN.getAbsolutePath());
      final Vertex a = vertex(target, "a");
      assertThat(a.get("e")).isEqualTo(Map.of("x", 1, "n", Map.of("y", 2)));
      assertThat(a.getEdges(Vertex.DIRECTION.OUT, "E1").iterator().next().get("w")).isEqualTo(Map.of("x", 5));
    }
  }

  @Test
  void stringIdsIntoDatabaseWithTheOuterTypeOnly() throws Exception {
    Files.writeString(HAND_WRITTEN.toPath(), STRING_IDS, StandardCharsets.UTF_8);
    try (final Database target = new DatabaseFactory(TARGET_PATH).create()) {
      target.command("sql", "CREATE DOCUMENT TYPE Emb");
      target.command("sql", "IMPORT DATABASE file://" + HAND_WRITTEN.getAbsolutePath());
      assertOuterEmbedded(target);
    }
  }

  private static void exportSource() {
    try (final Database source = new DatabaseFactory(SOURCE_PATH).create()) {
      source.command("sql", "CREATE DOCUMENT TYPE Emb");
      source.command("sql", "CREATE DOCUMENT TYPE Inner");
      source.command("sql", "CREATE VERTEX TYPE V1");
      source.command("sql", "CREATE EDGE TYPE E1");
      source.transaction(() -> {
        final MutableVertex a = source.newVertex("V1").set("name", "a").save();
        final MutableVertex b = source.newVertex("V1").set("name", "b").save();
        a.set("e", Map.of("@type", "Emb", "x", 1, "n", Map.of("@type", "Inner", "y", 2)));
        a.set("l", List.of(Map.of("@type", "Emb", "x", 3)));
        a.save();
        a.newEdge("E1", b, "w", Map.of("@type", "Emb", "x", 5));
      });
      source.command("sql", "EXPORT DATABASE file://" + FILE + " WITH overwrite = true, format = 'graphson'");
    }
  }

  private static void assertPlainMaps(final Database target) {
    assertThat(target.getSchema().existsType("Emb")).isFalse();
    assertThat(target.getSchema().existsType("Inner")).isFalse();

    final Vertex a = vertex(target, "a");
    assertThat(a.get("e")).isEqualTo(Map.of("x", 1, "n", Map.of("y", 2)));

    final Edge edge = a.getEdges(Vertex.DIRECTION.OUT, "E1").iterator().next();
    assertThat(edge.get("w")).isEqualTo(Map.of("x", 5));
    assertThat(edge.getInVertex().asVertex().getString("name")).isEqualTo("b");
  }

  private static void assertOuterEmbedded(final Database target) {
    final Object e = vertex(target, "a").get("e");
    assertThat(e).isInstanceOf(EmbeddedDocument.class);
    final EmbeddedDocument embedded = (EmbeddedDocument) e;
    assertThat(embedded.getTypeName()).isEqualTo("Emb");
    assertThat(embedded.getInteger("x")).isEqualTo(1);
    assertThat(embedded.get("n")).isEqualTo(Map.of("y", 2));

    final Object w = vertex(target, "a").getEdges(Vertex.DIRECTION.OUT, "E1").iterator().next().get("w");
    assertThat(w).isInstanceOf(EmbeddedDocument.class);
    assertThat(((EmbeddedDocument) w).getInteger("x")).isEqualTo(5);
  }

  private static Vertex vertex(final Database database, final String name) {
    return database.query("sql", "SELECT FROM V1 WHERE name = ?", name).nextIfAvailable().getVertex().orElseThrow();
  }
}
