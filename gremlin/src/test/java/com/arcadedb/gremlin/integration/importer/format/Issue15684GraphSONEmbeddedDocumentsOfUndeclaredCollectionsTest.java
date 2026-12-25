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
import com.arcadedb.database.Document;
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
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #15684: the GraphSON export writes every embedded document as the map {@code toMap(true)} answers. Imported into a target
 * that has the document type and does not declare the property {@code LIST OF} / {@code MAP OF} it, the elements of a list and the
 * values of a map stayed maps that kept {@code @type} and {@code @cat} as ordinary keys, where GraphML gives embedded documents.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class Issue15684GraphSONEmbeddedDocumentsOfUndeclaredCollectionsTest {
  private static final String SOURCE_PATH   = "target/databases/issue15684-source";
  private static final String TARGET_PATH   = "target/databases/issue15684-target";
  private static final String GRAPHML_PATH  = "target/databases/issue15684-graphml";
  private static final String GRAPHSON_FILE = "issue15684.graphson.tgz";
  private static final String GRAPHML_FILE  = "issue15684.graphml.tgz";
  private static final File   HAND_WRITTEN  = new File("target/issue15684-string-ids.graphson");

  /** The key {@link #plain} gives the type of an embedded document under: no property can have it. */
  private static final String TYPE = "<embedded document of>";

  private static final List<String> VERTEX_PROPERTIES = List.of("l", "m", "pm", "um", "ul");
  private static final List<String> EDGE_PROPERTIES   = List.of("el", "em");

  @BeforeEach
  @AfterEach
  void clean() {
    TestServerHelper.checkActiveDatabases();
    FileUtils.deleteRecursively(new File(SOURCE_PATH));
    FileUtils.deleteRecursively(new File(TARGET_PATH));
    FileUtils.deleteRecursively(new File(GRAPHML_PATH));
    new File("exports/" + GRAPHSON_FILE).delete();
    new File("exports/" + GRAPHML_FILE).delete();
    HAND_WRITTEN.delete();
  }

  @Test
  void roundTripIntoDatabaseWithTheTypesAndNoDeclaredProperty() {
    exportSource();
    try (final Database target = new DatabaseFactory(TARGET_PATH).create()) {
      createDocumentTypes(target);
      target.command("sql", "IMPORT DATABASE file://" + new File("exports/" + GRAPHSON_FILE).getAbsolutePath());

      assertThat(target.getSchema().getType("V1").existsProperty("l")).isFalse();
      assertEmbeddedDocuments(target);
    }
  }

  @Test
  void graphSONAndGraphMLGiveTheSameValues() {
    exportSource();
    try (final Database target = new DatabaseFactory(TARGET_PATH).create();
        final Database graphml = new DatabaseFactory(GRAPHML_PATH).create()) {
      createDocumentTypes(target);
      createDocumentTypes(graphml);
      target.command("sql", "IMPORT DATABASE file://" + new File("exports/" + GRAPHSON_FILE).getAbsolutePath());
      graphml.command("sql", "IMPORT DATABASE file://" + new File("exports/" + GRAPHML_FILE).getAbsolutePath());

      final Vertex fromGraphSON = vertex(target, "a");
      final Vertex fromGraphML = vertex(graphml, "a");
      for (final String name : VERTEX_PROPERTIES)
        assertThat(plain(fromGraphSON.get(name))).as(name).isEqualTo(plain(fromGraphML.get(name)));
      for (final String name : EDGE_PROPERTIES)
        assertThat(plain(edge(fromGraphSON).get(name))).as(name).isEqualTo(plain(edge(fromGraphML).get(name)));
    }
  }

  /** A file with its own ids takes the id-mapping path of the importer, which sets the values itself. */
  @Test
  void stringIdsIntoDatabaseWithTheTypesAndNoDeclaredProperty() throws Exception {
    Files.writeString(HAND_WRITTEN.toPath(), stringIds(), StandardCharsets.UTF_8);
    try (final Database target = new DatabaseFactory(TARGET_PATH).create()) {
      createDocumentTypes(target);
      target.command("sql", "IMPORT DATABASE file://" + HAND_WRITTEN.getAbsolutePath());
      assertEmbeddedDocuments(target);
    }
  }

  @Test
  void stringIdsIntoDatabaseThatDeclaresTheProperties() throws Exception {
    Files.writeString(HAND_WRITTEN.toPath(), stringIds(), StandardCharsets.UTF_8);
    try (final Database target = new DatabaseFactory(TARGET_PATH).create()) {
      createSchema(target);
      target.command("sql", "IMPORT DATABASE file://" + HAND_WRITTEN.getAbsolutePath());
      assertEmbeddedDocuments(target);
    }
  }

  @Test
  void roundTripIntoDatabaseThatDeclaresTheProperties() {
    exportSource();
    try (final Database target = new DatabaseFactory(TARGET_PATH).create()) {
      createSchema(target);
      target.command("sql", "IMPORT DATABASE file://" + new File("exports/" + GRAPHSON_FILE).getAbsolutePath());
      assertEmbeddedDocuments(target);
    }
  }

  /** The declaration is still checked: a document of a type the declared one is not a parent of is refused, not stored. */
  @Test
  void aDeclaredListStillRefusesADocumentOfAnotherType() throws Exception {
    Files.writeString(HAND_WRITTEN.toPath(),
        "{\"id\":\"a\",\"label\":\"V1\",\"properties\":{" + property("l", list(document("Inner", "\"y\"," + int32(5)))) + "}}\n",
        StandardCharsets.UTF_8);
    try (final Database target = new DatabaseFactory(TARGET_PATH).create()) {
      createSchema(target);
      assertThatThrownBy(() -> target.command("sql", "IMPORT DATABASE file://" + HAND_WRITTEN.getAbsolutePath()))
          .hasStackTraceContaining("LIST of 'Emb'");
      assertThat(target.countType("V1", true)).isZero();
    }
  }

  /** The inner type is missing: its documents are plain maps inside the documents of the type the target has. */
  @Test
  void aMissingInnerTypeIsAPlainMapInsideTheDocument() throws Exception {
    exportSource();
    Files.writeString(HAND_WRITTEN.toPath(), stringIds(), StandardCharsets.UTF_8);
    for (final String file : List.of(new File("exports/" + GRAPHSON_FILE).getAbsolutePath(), HAND_WRITTEN.getAbsolutePath())) {
      FileUtils.deleteRecursively(new File(TARGET_PATH));
      try (final Database target = new DatabaseFactory(TARGET_PATH).create()) {
        target.command("sql", "CREATE DOCUMENT TYPE Emb");
        target.command("sql", "IMPORT DATABASE file://" + file);
        assertThat(target.getSchema().existsType("Inner")).as(file).isFalse();
        assertThat(plain(vertex(target, "a").get("m"))).as(file)
            .isEqualTo(Map.of("k", Map.of(TYPE, "Emb", "x", 4, "il", List.of(Map.of("y", 5)))));
      }
    }
  }

  /**
   * The engine converts the properties of a document as they are set: one it refuses (a map whose {@code @type} names a type the
   * target lacks, or a vertex type) leaves the element the map it was, and the import goes on.
   */
  @Test
  void anElementTheEngineRefusesAsADocumentStaysAMap() throws Exception {
    final String missing = list(document("Emb", "\"payload\"," + typedMap("\"z\"," + int32(1) + ",\"@type\",\"UserTag\"")));
    final String vertexType = list(document("Emb", "\"payload\"," + typedMap("\"z\"," + int32(1) + ",\"@type\",\"V1\"")));
    final String fine = list(document("Emb", "\"x\"," + int32(3)));
    final String properties = property("missing", missing) + "," + property("vertexType", vertexType) + "," + property("l", fine);

    // BOTH PATHS: THE STRING IDS OF ANOTHER PRODUCER, AND THE RIDS THE TINKERPOP READER TAKES
    for (final String id : List.of("a", "#1:0")) {
      Files.writeString(HAND_WRITTEN.toPath(),
          "{\"id\":\"" + id + "\",\"label\":\"V1\",\"properties\":{\"name\":[{\"id\":\"a-name\",\"value\":\"a\"}]," + properties + "}}\n",
          StandardCharsets.UTF_8);
      FileUtils.deleteRecursively(new File(TARGET_PATH));
      try (final Database target = new DatabaseFactory(TARGET_PATH).create()) {
        createDocumentTypes(target);
        target.command("sql", "CREATE VERTEX TYPE V1");
        target.command("sql", "IMPORT DATABASE file://" + HAND_WRITTEN.getAbsolutePath());

        final Vertex a = vertex(target, "a");
        assertThat(a.get("missing")).as(id)
            .isEqualTo(List.of(Map.of("@type", "Emb", "@cat", "d", "payload", Map.of("@type", "UserTag", "z", 1))));
        assertThat(a.get("vertexType")).as(id)
            .isEqualTo(List.of(Map.of("@type", "Emb", "@cat", "d", "payload", Map.of("@type", "V1", "z", 1))));
        assertThat(plain(a.get("l"))).as(id).isEqualTo(List.of(Map.of(TYPE, "Emb", "x", 3)));
      }
    }
  }

  /** A map naming a type no embedded document can be of is not one the export wrote: it stays the map it is. */
  @Test
  void aMapNamingAVertexTypeOrATypeOfTheImportStaysAMap() {
    try (final Database target = new DatabaseFactory(TARGET_PATH).create()) {
      createDocumentTypes(target);
      target.command("sql", "CREATE VERTEX TYPE V1");
      final DatabaseInternal database = (DatabaseInternal) target;

      final Object vertexType = List.of(map("@type", "V1", "@cat", "d", "x", 1));
      assertThat(GraphSONImporterFormat.embeddedDocuments(vertexType, database, Set.of("V1", "Emb"))).isSameAs(vertexType);

      // A TYPE THE TARGET DID NOT HAVE BEFORE THE IMPORT
      final Object createdByTheImport = List.of(map("@type", "Emb", "@cat", "d", "x", 1));
      assertThat(GraphSONImporterFormat.embeddedDocuments(createdByTheImport, database, Set.of("V1"))).isSameAs(createdByTheImport);

      // NO "@cat": A MAP THE USER STORED WITH AN "@type" KEY
      final Object userMap = List.of(map("@type", "Emb", "x", 1));
      assertThat(GraphSONImporterFormat.embeddedDocuments(userMap, database, Set.of("Emb"))).isSameAs(userMap);

      // A KEY THAT IS NO PROPERTY NAME
      final Map<Object, Object> mixedKeys = new LinkedHashMap<>(map("@type", "Emb", "@cat", "d"));
      mixedKeys.put(5, "x");
      assertThat(GraphSONImporterFormat.embeddedDocuments(mixedKeys, database, Set.of("Emb"))).isSameAs(mixedKeys);

      // THE DOCUMENT, AND THE VALUE BESIDE IT UNTOUCHED
      final Object converted = GraphSONImporterFormat.embeddedDocuments(
          List.of("s", map("@type", "Emb", "@cat", "d", "x", 1, "@special", 2)), database, Set.of("Emb"));
      assertThat(plain(converted)).isEqualTo(List.of("s", Map.of(TYPE, "Emb", "x", 1, "@special", 2)));
    }
  }

  private static void assertEmbeddedDocuments(final Database target) {
    final Vertex a = vertex(target, "a");
    // THE ELEMENTS OF A LIST AND THE VALUES OF A MAP, AT ANY DEPTH
    assertThat(((List<?>) a.get("l")).getFirst()).isInstanceOf(EmbeddedDocument.class);
    assertThat(plain(a.get("l"))).isEqualTo(List.of(Map.of(TYPE, "Emb", "x", 3)));
    assertThat(plain(a.get("m"))).isEqualTo(
        Map.of("k", Map.of(TYPE, "Emb", "x", 4, "il", List.of(Map.of(TYPE, "Inner", "y", 5)))));
    // AN EMBEDDED DOCUMENT IN A LIST IN A PLAIN MAP
    assertThat(plain(a.get("pm"))).isEqualTo(Map.of("k", List.of(Map.of(TYPE, "Emb", "x", 7))));
    // A MAP THE USER STORED WITH AN "@type" KEY AND NO "@cat" IS NOT AN EMBEDDED DOCUMENT OF THE EXPORT: IT KEEPS ITS KEY
    assertThat(a.get("um")).isEqualTo(Map.of("k", Map.of("@type", "Emb", "z", 1)));
    assertThat(a.get("ul")).isEqualTo(List.of(Map.of("@type", "Emb", "z", 2)));

    final Edge edge = edge(a);
    assertThat(plain(edge.get("el"))).isEqualTo(List.of(Map.of(TYPE, "Emb", "x", 6)));
    assertThat(plain(edge.get("em"))).isEqualTo(Map.of("k", Map.of(TYPE, "Emb", "x", 8)));
  }

  /** {@code value} with every embedded document as the map of its properties and of its type, to compare and to print. */
  private static Object plain(final Object value) {
    if (value instanceof EmbeddedDocument embedded) {
      final Document document = (Document) embedded;
      final Map<String, Object> result = new LinkedHashMap<>();
      result.put(TYPE, document.getTypeName());
      for (final String name : document.getPropertyNames())
        result.put(name, plain(document.get(name)));
      return result;
    }
    if (value instanceof Map<?, ?> map) {
      final Map<Object, Object> result = new LinkedHashMap<>();
      for (final Map.Entry<?, ?> entry : map.entrySet())
        result.put(entry.getKey(), plain(entry.getValue()));
      return result;
    }
    if (value instanceof Collection<?> collection) {
      final List<Object> result = new ArrayList<>(collection.size());
      for (final Object element : collection)
        result.add(plain(element));
      return result;
    }
    return value;
  }

  private static Map<String, Object> map(final Object... keyValues) {
    final Map<String, Object> result = new LinkedHashMap<>();
    for (int i = 0; i < keyValues.length; i += 2)
      result.put((String) keyValues[i], keyValues[i + 1]);
    return result;
  }

  /** The types only: no property is declared, on the documents or on the vertices and edges the import creates the types of. */
  private static void createDocumentTypes(final Database database) {
    database.command("sql", "CREATE DOCUMENT TYPE Inner");
    database.command("sql", "CREATE DOCUMENT TYPE Emb");
  }

  private static void createSchema(final Database database) {
    createDocumentTypes(database);
    database.command("sql", "CREATE PROPERTY Emb.il LIST OF Inner");
    database.command("sql", "CREATE VERTEX TYPE V1");
    database.command("sql", "CREATE PROPERTY V1.l LIST OF Emb");
    database.command("sql", "CREATE PROPERTY V1.m MAP OF Emb");
    database.command("sql", "CREATE EDGE TYPE E1");
    database.command("sql", "CREATE PROPERTY E1.el LIST OF Emb");
    database.command("sql", "CREATE PROPERTY E1.em MAP OF Emb");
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
        a.newEdge("E1", b, "el", List.of(Map.of("@type", "Emb", "x", 6)), "em", Map.of("k", Map.of("@type", "Emb", "x", 8)));
      });
      source.command("sql", "EXPORT DATABASE file://" + GRAPHSON_FILE + " WITH overwrite = true, format = 'graphson'");
      source.command("sql", "EXPORT DATABASE file://" + GRAPHML_FILE + " WITH overwrite = true, format = 'graphml'");
    }
  }

  /** The values of {@link #exportSource} as another producer's file: string ids and the typed values of GraphSON 3. */
  private static String stringIds() {
    final String l = list(document("Emb", "\"x\"," + int32(3)));
    final String m = typedMap("\"k\"," + document("Emb", "\"x\"," + int32(4) + ",\"il\"," + list(document("Inner", "\"y\"," + int32(5)))));
    final String pm = typedMap("\"k\"," + list(document("Emb", "\"x\"," + int32(7))));
    final String um = typedMap("\"k\"," + typedMap("\"z\"," + int32(1) + ",\"@type\",\"Emb\""));
    final String ul = list(typedMap("\"z\"," + int32(2) + ",\"@type\",\"Emb\""));
    final String el = list(document("Emb", "\"x\"," + int32(6)));
    final String em = typedMap("\"k\"," + document("Emb", "\"x\"," + int32(8)));

    return "{\"id\":\"a\",\"label\":\"V1\",\"outE\":{\"E1\":[{\"id\":\"e1\",\"inV\":\"b\",\"properties\":{\"el\":" + el + ",\"em\":" + em
        + "}}]},\"properties\":{\"name\":[{\"id\":\"a-name\",\"value\":\"a\"}]," + property("l", l) + "," + property("m", m) + ","
        + property("pm", pm) + "," + property("um", um) + "," + property("ul", ul) + "}}\n"
        + "{\"id\":\"b\",\"label\":\"V1\",\"properties\":{\"name\":[{\"id\":\"b-name\",\"value\":\"b\"}]}}\n";
  }

  private static String property(final String name, final String value) {
    return "\"" + name + "\":[{\"id\":\"a-" + name + "\",\"value\":" + value + "}]";
  }

  private static String int32(final int value) {
    return "{\"@type\":\"g:Int32\",\"@value\":" + value + "}";
  }

  private static String list(final String elements) {
    return "{\"@type\":\"g:List\",\"@value\":[" + elements + "]}";
  }

  private static String typedMap(final String pairs) {
    return "{\"@type\":\"g:Map\",\"@value\":[" + pairs + "]}";
  }

  /** An embedded document as the export writes it: the map of its properties, then {@code @cat} and {@code @type}. */
  private static String document(final String type, final String pairs) {
    return typedMap(pairs + ",\"@cat\",\"d\",\"@type\",\"" + type + "\"");
  }

  private static Vertex vertex(final Database database, final String name) {
    return database.query("sql", "SELECT FROM V1 WHERE name = ?", name).nextIfAvailable().getVertex().orElseThrow();
  }

  private static Edge edge(final Vertex vertex) {
    return vertex.getEdges(Vertex.DIRECTION.OUT, "E1").iterator().next();
  }
}
