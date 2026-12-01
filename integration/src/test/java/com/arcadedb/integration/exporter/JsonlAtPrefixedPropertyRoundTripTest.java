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
import com.arcadedb.database.Document;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.graph.Edge;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.graph.Vertex;
import com.arcadedb.integration.TestHelper;
import com.arcadedb.utility.FileUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.nio.file.Files;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A property whose name starts with '@' but is not one of the reserved metadata names ({@code @special}) is an ordinary property
 * of a vertex, an edge, a document and an embedded document, and a JSONL EXPORT DATABASE / IMPORT DATABASE round trip keeps it
 * (issue #14170).
 */
class JsonlAtPrefixedPropertyRoundTripTest {
  private static final String SOURCE_PATH = "target/databases/atprefixed-source";
  private static final String TARGET_PATH = "target/databases/atprefixed-target";
  private static final String FILE        = "atprefixed.jsonl.tgz";

  @BeforeEach
  @AfterEach
  void clean() {
    TestHelper.checkActiveDatabases();
    FileUtils.deleteRecursively(new File(SOURCE_PATH));
    FileUtils.deleteRecursively(new File(TARGET_PATH));
    new File("exports/" + FILE).delete();
    new File(SOURCE_PATH + "-hand.jsonl").delete();
  }

  @Test
  void anAtPrefixedPropertyOfAVertexAnEdgeAndADocumentSurvivesTheRoundTrip() {
    try (final Database source = new DatabaseFactory(SOURCE_PATH).create()) {
      source.getSchema().createVertexType("V");
      source.getSchema().createEdgeType("E");
      source.getSchema().createDocumentType("D");
      source.getSchema().createDocumentType("Emb");
      source.transaction(() -> {
        final MutableVertex a = source.newVertex("V").set("name", "a").set("@special", 1).set("plain", 2);
        a.save();
        final MutableVertex b = source.newVertex("V").set("name", "b");
        b.save();
        a.newEdge("E", b).set("@onEdge", "x").save();
        final MutableDocument d = source.newDocument("D").set("@onDoc", Map.of("@nested", 3L)).set("k", 4);
        d.newEmbeddedDocument("Emb", "emb").set("@inner", "y").set("x", 6);
        d.save();
      });
      source.command("sql", "EXPORT DATABASE file://" + FILE + " WITH overwrite = true");
      source.drop();
    }

    try (final Database target = new DatabaseFactory(TARGET_PATH).create()) {
      target.command("sql", "IMPORT DATABASE file://" + new File("exports/" + FILE).getAbsolutePath());

      target.transaction(() -> {
        final Vertex a = target.query("sql", "SELECT FROM V WHERE name = 'a'").next().getVertex().get();
        assertThat(((Number) a.get("@special")).intValue()).isEqualTo(1);
        assertThat(((Number) a.get("plain")).intValue()).isEqualTo(2);
        final Edge edge = a.getEdges(Vertex.DIRECTION.OUT, "E").iterator().next();
        assertThat(edge.get("@onEdge")).isEqualTo("x");
        final Document d = target.iterateType("D", false).next().asDocument();
        assertThat(d.get("@onDoc")).isEqualTo(Map.of("@nested", 3L));
        final Document emb = (Document) d.get("emb");
        assertThat(emb.get("@inner")).isEqualTo("y");
        assertThat(((Number) emb.get("x")).intValue()).isEqualTo(6);
      });
      target.drop();
    }
  }

  /**
   * A file written before the type tree ({@code "y"}) existed reads an embedded document through the untyped path: it keeps its
   * '@'-prefixed property too, while a reserved name in it ({@code @rid}) is still not taken as a property.
   */
  @Test
  void anAtPrefixedPropertyOfAnEmbeddedDocumentInAFileWithoutATypeTreeSurvivesTheImport() throws Exception {
    final File file = new File(SOURCE_PATH + "-hand.jsonl");
    file.getParentFile().mkdirs();
    Files.writeString(file.toPath(), ""
        + "{\"t\":\"info\",\"c\":{\"description\":\"test\",\"exporterVersion\":2}}\n"
        + "{\"t\":\"schema\",\"c\":{\"settings\":{\"zoneId\":\"UTC\",\"dateFormat\":\"yyyy-MM-dd\",\"dateTimeFormat\":\"yyyy-MM-dd HH:mm:ss\"},\"types\":{"
        + "\"D\":{\"type\":\"d\",\"parents\":[],\"buckets\":[\"D_0\"],\"properties\":{},\"indexes\":{},\"custom\":{}},"
        + "\"Emb\":{\"type\":\"d\",\"parents\":[],\"buckets\":[\"Emb_0\"],\"properties\":{},\"indexes\":{},\"custom\":{}}}}}\n"
        + "{\"t\":\"d\",\"c\":{\"p\":{\"emb\":{\"t\":\"Emb\",\"p\":{\"@inner\":\"y\",\"@rid\":\"#9:9\",\"x\":6}}},\"r\":\"#1:0\",\"t\":\"D\"}}\n");

    try (final Database target = new DatabaseFactory(TARGET_PATH).create()) {
      target.command("sql", "IMPORT DATABASE file://" + file.getAbsolutePath());

      target.transaction(() -> {
        final Document d = target.iterateType("D", false).next().asDocument();
        final Document emb = (Document) d.get("emb");
        assertThat(emb.getTypeName()).isEqualTo("Emb");
        assertThat(emb.get("@inner")).isEqualTo("y");
        assertThat(((Number) emb.get("x")).intValue()).isEqualTo(6);
        assertThat(emb.getPropertyNames()).doesNotContain("@rid");
      });
      target.drop();
    }
  }
}
