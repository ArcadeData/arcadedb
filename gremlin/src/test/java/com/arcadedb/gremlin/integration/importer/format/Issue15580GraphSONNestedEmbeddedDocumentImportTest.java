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
package com.arcadedb.gremlin.integration.importer.format;

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.EmbeddedDocument;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.graph.Vertex;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.TestServerHelper;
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
 * Issue #15580: the GraphSON export writes every embedded document as the map {@code toMap(true)} answers, {@code @type} and
 * {@code @cat} included. The elements of a {@code LIST OF} / {@code MAP OF} document type, and a document nested in a plain map or
 * list, were imported into a target without the type as plain maps that kept those two entries as ordinary keys, while GraphML
 * gives them back without. A map the user stored with an {@code @type} key and no {@code @cat} is left as it is.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class Issue15580GraphSONNestedEmbeddedDocumentImportTest {
  private static final String SOURCE_PATH   = "target/databases/issue15580-source";
  private static final String TARGET_PATH   = "target/databases/issue15580-target";
  private static final String GRAPHML_PATH  = "target/databases/issue15580-graphml";
  private static final String GRAPHSON_FILE = "issue15580.graphson.tgz";
  private static final String GRAPHML_FILE  = "issue15580.graphml.tgz";

  @BeforeEach
  @AfterEach
  void clean() {
    TestServerHelper.checkActiveDatabases();
    FileUtils.deleteRecursively(new File(SOURCE_PATH));
    FileUtils.deleteRecursively(new File(TARGET_PATH));
    FileUtils.deleteRecursively(new File(GRAPHML_PATH));
    new File("exports/" + GRAPHSON_FILE).delete();
    new File("exports/" + GRAPHML_FILE).delete();
  }

  @Test
  void roundTripIntoDatabaseWithoutTheTypes() {
    exportSource();
    try (final Database target = new DatabaseFactory(TARGET_PATH).create()) {
      target.command("sql", "IMPORT DATABASE file://" + new File("exports/" + GRAPHSON_FILE).getAbsolutePath());
      assertThat(target.getSchema().existsType("Emb")).isFalse();
      assertThat(target.getSchema().existsType("Inner")).isFalse();

      final Vertex a = vertex(target, "a");
      // THE ELEMENTS OF A LIST OF / MAP OF A DOCUMENT TYPE, AT ANY DEPTH
      assertThat(a.get("l")).isEqualTo(List.of(Map.of("x", 3)));
      assertThat(a.get("m")).isEqualTo(Map.of("k", Map.of("x", 4, "il", List.of(Map.of("y", 5)))));
      // AN EMBEDDED DOCUMENT IN A LIST IN A PLAIN MAP
      assertThat(a.get("pm")).isEqualTo(Map.of("k", List.of(Map.of("x", 7))));
      // A MAP THE USER STORED WITH AN "@type" KEY AND NO "@cat" IS NOT AN EMBEDDED DOCUMENT OF THE EXPORT: IT KEEPS ITS KEY
      assertThat(a.get("um")).isEqualTo(Map.of("k", Map.of("@type", "Emb", "z", 1)));
      assertThat(a.get("ul")).isEqualTo(List.of(Map.of("@type", "Emb", "z", 2)));

      assertThat(a.getEdges(Vertex.DIRECTION.OUT, "E1").iterator().next().get("el")).isEqualTo(List.of(Map.of("x", 6)));
    }
  }

  @Test
  void graphSONAndGraphMLGiveTheSameValues() {
    exportSource();
    try (final Database target = new DatabaseFactory(TARGET_PATH).create();
        final Database graphml = new DatabaseFactory(GRAPHML_PATH).create()) {
      target.command("sql", "IMPORT DATABASE file://" + new File("exports/" + GRAPHSON_FILE).getAbsolutePath());
      graphml.command("sql", "IMPORT DATABASE file://" + new File("exports/" + GRAPHML_FILE).getAbsolutePath());

      final Vertex fromGraphSON = vertex(target, "a");
      final Vertex fromGraphML = vertex(graphml, "a");
      for (final String name : List.of("l", "m", "pm"))
        assertThat(fromGraphSON.get(name)).as(name).isEqualTo(fromGraphML.get(name));
      assertThat(fromGraphSON.getEdges(Vertex.DIRECTION.OUT, "E1").iterator().next().get("el"))
          .isEqualTo(fromGraphML.getEdges(Vertex.DIRECTION.OUT, "E1").iterator().next().get("el"));
    }
  }

  @Test
  void roundTripIntoDatabaseWithTheTypesStillGivesDocuments() {
    exportSource();
    try (final Database target = new DatabaseFactory(TARGET_PATH).create()) {
      createSchema(target);
      target.command("sql", "IMPORT DATABASE file://" + new File("exports/" + GRAPHSON_FILE).getAbsolutePath());

      final Vertex a = vertex(target, "a");
      final EmbeddedDocument l = (EmbeddedDocument) ((List<?>) a.get("l")).getFirst();
      assertThat(l.getTypeName()).isEqualTo("Emb");
      assertThat(l.getInteger("x")).isEqualTo(3);

      final EmbeddedDocument m = (EmbeddedDocument) ((Map<?, ?>) a.get("m")).get("k");
      assertThat(m.getTypeName()).isEqualTo("Emb");
      assertThat(m.getInteger("x")).isEqualTo(4);
      final EmbeddedDocument inner = (EmbeddedDocument) ((List<?>) m.get("il")).getFirst();
      assertThat(inner.getTypeName()).isEqualTo("Inner");
      assertThat(inner.getInteger("y")).isEqualTo(5);

      final Object el = ((List<?>) a.getEdges(Vertex.DIRECTION.OUT, "E1").iterator().next().get("el")).getFirst();
      assertThat(el).isInstanceOf(EmbeddedDocument.class);
      assertThat(((EmbeddedDocument) el).getInteger("x")).isEqualTo(6);

      assertThat(a.get("ul")).isEqualTo(List.of(Map.of("@type", "Emb", "z", 2)));
    }
  }

  @Test
  void untypedLinesDropTheEntriesOfNestedDocumentsOnly() {
    try (final Database target = new DatabaseFactory(TARGET_PATH).create()) {
      final List<String> lines = new ArrayList<>();
      lines.add("""
          {"id":"a","label":"V1","properties":{"l":[{"id":"a-l","value":[{"x":3,"@cat":"d","@type":"Emb"},{"z":2,"@type":"Emb"}]}],\
          "pm":[{"id":"a-pm","value":{"k":[{"x":7,"@cat":"d","@type":"Emb"}],"u":{"z":1,"@type":"Emb"}}}]}}""");
      GraphSONImporterFormat.plainMapsForMissingDocumentTypes(lines, (DatabaseInternal) target);

      final JSONObject properties = new JSONObject(lines.getFirst()).getJSONObject("properties");
      assertThat(properties.getJSONArray("l").getJSONObject(0).getJSONArray("value").toString())
          .isEqualTo("[{\"x\":3},{\"z\":2,\"@type\":\"Emb\"}]");
      assertThat(properties.getJSONArray("pm").getJSONObject(0).getJSONObject("value").toMap())
          .isEqualTo(Map.of("k", List.of(Map.of("x", 7)), "u", Map.of("z", 1, "@type", "Emb")));
    }
  }

  private static void createSchema(final Database database) {
    database.command("sql", "CREATE DOCUMENT TYPE Inner");
    database.command("sql", "CREATE DOCUMENT TYPE Emb");
    database.command("sql", "CREATE PROPERTY Emb.il LIST OF Inner");
    database.command("sql", "CREATE VERTEX TYPE V1");
    database.command("sql", "CREATE PROPERTY V1.l LIST OF Emb");
    database.command("sql", "CREATE PROPERTY V1.m MAP OF Emb");
    database.command("sql", "CREATE EDGE TYPE E1");
    database.command("sql", "CREATE PROPERTY E1.el LIST OF Emb");
  }

  private static void exportSource() {
    try (final Database source = new DatabaseFactory(SOURCE_PATH).create()) {
      createSchema(source);
      source.transaction(() -> {
        final MutableVertex a = source.newVertex("V1").set("name", "a");
        a.set("l", List.of(Map.of("@type", "Emb", "x", 3)));
        a.set("m", Map.of("k", Map.of("@type", "Emb", "x", 4, "il", List.of(Map.of("@type", "Inner", "y", 5)))));
        a.set("pm", Map.of("k", List.of(((DatabaseInternal) source).newEmbeddedDocument(null, "Emb").set("x", 7))));
        a.set("um", Map.of("k", Map.of("@type", "Emb", "z", 1)));
        a.set("ul", List.of(Map.of("@type", "Emb", "z", 2)));
        a.save();
        final MutableVertex b = source.newVertex("V1").set("name", "b").save();
        a.newEdge("E1", b, "el", List.of(Map.of("@type", "Emb", "x", 6)));
      });
      source.command("sql", "EXPORT DATABASE file://" + GRAPHSON_FILE + " WITH overwrite = true, format = 'graphson'");
      source.command("sql", "EXPORT DATABASE file://" + GRAPHML_FILE + " WITH overwrite = true, format = 'graphml'");
    }
  }

  private static Vertex vertex(final Database database, final String name) {
    return database.query("sql", "SELECT FROM V1 WHERE name = ?", name).nextIfAvailable().getVertex().orElseThrow();
  }
}
