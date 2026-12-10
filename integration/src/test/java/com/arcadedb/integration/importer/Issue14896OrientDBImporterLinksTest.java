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
import com.arcadedb.database.Document;
import com.arcadedb.database.EmbeddedDocument;
import com.arcadedb.database.RID;
import com.arcadedb.graph.Edge;
import com.arcadedb.graph.Vertex;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.utility.FileUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.InstanceOfAssertFactories.map;

/**
 * Issue #14896. The OrientDB import re-points every LINK of the export to the new RID of its target, wherever the link is: in
 * an embedded document, in an edge, and to an edge. An embedded document of the export is an embedded document of its type
 * wherever it is, also inside a list, a map or another embedded document. The OrientDB bucket ids are picked so that a link
 * left with its OrientDB RID names an unrelated record of the new database instead of failing.
 */
class Issue14896OrientDBImporterLinksTest {
  private static final String DATABASE_PATH = "target/databases/issue-14896-orientdb-import-links";

  private static final String CLASSES = """
      {"name":"V","default-cluster-id":11,"cluster-ids":[11]},\
      {"name":"E","default-cluster-id":12,"cluster-ids":[12]},\
      {"name":"Person","super-classes":["V"],"default-cluster-id":9,"cluster-ids":[9]},\
      {"name":"Knows","super-classes":["E"],"default-cluster-id":5,"cluster-ids":[5]},\
      {"name":"Doc","default-cluster-id":13,"cluster-ids":[13],"properties":[{"name":"l","type":"LINK"}]},\
      {"name":"Emb","default-cluster-id":-1,"cluster-ids":[-1],"abstract":true,"properties":[{"name":"ref","type":"LINK"}]}""";

  private static final String EMB = """
      {"@type":"d","@version":0,"@class":"Emb","ref":"#9:1","@fieldTypes":"ref=x"}""";

  private static final String RECORDS = String.join(",",
      """
      {"@type":"d","@rid":"#9:0","@version":1,"@class":"Person","name":"p0","out_Knows":["#5:0"],"in_Knows":["#5:1"],\
      "@fieldTypes":"out_Knows=g,in_Knows=g"}""",
      """
      {"@type":"d","@rid":"#9:1","@version":1,"@class":"Person","name":"p1","in_Knows":["#5:0"],"out_Knows":["#5:1"],\
      "@fieldTypes":"in_Knows=g,out_Knows=g"}""",
      "{\"@type\":\"d\",\"@rid\":\"#5:0\",\"@version\":1,\"@class\":\"Knows\",\"out\":\"#9:0\",\"in\":\"#9:1\",\"eref\":\"#9:1\","
          + "\"meta\":" + EMB + ",\"metas\":[" + EMB + "],\"plain\":{\"@type\":\"d\",\"@version\":0,\"n\":\"v\"},"
          + "\"ex\":{\"@type\":\"d\",\"@version\":0,\"@class\":\"OUser\",\"name\":\"u\"},"
          + "\"@fieldTypes\":\"out=x,in=x,eref=x\"}",
      """
      {"@type":"d","@rid":"#5:1","@version":1,"@class":"Knows","out":"#9:1","in":"#9:0","prev":"#5:0",\
      "@fieldTypes":"out=x,in=x,prev=x"}""",
      "{\"@type\":\"d\",\"@rid\":\"#13:0\",\"@version\":1,\"@class\":\"Doc\",\"k\":\"embedded\",\"e\":" + EMB + "}",
      "{\"@type\":\"d\",\"@rid\":\"#13:1\",\"@version\":1,\"@class\":\"Doc\",\"k\":\"list\",\"le\":[" + EMB + "]}",
      "{\"@type\":\"d\",\"@rid\":\"#13:2\",\"@version\":1,\"@class\":\"Doc\",\"k\":\"map\",\"me\":{\"x\":" + EMB + "}}",
      "{\"@type\":\"d\",\"@rid\":\"#13:3\",\"@version\":1,\"@class\":\"Doc\",\"k\":\"nested\","
          + "\"n\":{\"@type\":\"d\",\"@version\":0,\"@class\":\"Emb\",\"inner\":" + EMB + "}}",
      """
      {"@type":"d","@rid":"#13:4","@version":1,"@class":"Doc","k":"edge","l":"#5:0","@fieldTypes":"l=x"}""",
      """
      {"@type":"d","@rid":"#13:5","@version":1,"@class":"Doc","k":"classless",\
      "c":{"@type":"d","@version":0,"ref":"#9:1","@fieldTypes":"ref=x"}}""",
      """
      {"@type":"d","@rid":"#13:6","@version":1,"@class":"Doc","k":"dangling",\
      "e":{"@type":"d","@version":0,"@class":"Emb","ref":"#9:77","s":"#9:88","@fieldTypes":"ref=x"}}""",
      """
      {"@type":"d","@rid":"#13:7","@version":1,"@class":"Doc","k":"linklist","ll":["#9:1"],"@fieldTypes":"ll=z"}""",
      // AN EDGE THAT IS NOT IMPORTED, BECAUSE ITS DESTINATION VERTEX IS NOT IN THE EXPORT, AND A LINK TO IT
      """
      {"@type":"d","@rid":"#5:2","@version":1,"@class":"Knows","out":"#9:0","in":"#9:99","@fieldTypes":"out=x,in=x"}""",
      """
      {"@type":"d","@rid":"#13:8","@version":1,"@class":"Doc","k":"skippededge","l":"#5:2","@fieldTypes":"l=x"}""",
      """
      {"@type":"d","@rid":"#13:9","@version":1,"@class":"Doc","k":"excluded",\
      "ex":{"@type":"d","@version":0,"@class":"OUser","name":"u"}}""");

  @TempDir
  Path tempDir;

  private DatabaseFactory factory;
  private Database        database;
  private RID             p0;
  private RID             p1;

  @BeforeEach
  void importExport() throws Exception {
    FileUtils.deleteRecursively(new File(DATABASE_PATH));
    final File export = tempDir.resolve("links-export.gz").toFile();
    OrientDBExportFixture.write(export, "links", CLASSES, "", RECORDS);

    final OrientDBImporter importer = new OrientDBImporter(
        ("-i " + export.getAbsolutePath() + " -d " + DATABASE_PATH + " -o").split(" "));
    importer.run().close();
    assertThat(importer.isError()).isFalse();

    factory = new DatabaseFactory(DATABASE_PATH);
    database = factory.open();
    p0 = docWhere("Person", "name", "p0").getIdentity();
    p1 = docWhere("Person", "name", "p1").getIdentity();
  }

  @AfterEach
  void dropDatabase() {
    if (database != null && database.isOpen())
      database.drop();
    if (factory != null)
      factory.close();
    FileUtils.deleteRecursively(new File(DATABASE_PATH));
  }

  @Test
  void aLinkInAnEmbeddedDocumentPointsToTheNewRecord() {
    assertEmbeddedLinksTo(doc("embedded").get("e"), p1);
  }

  @Test
  void anEmbeddedDocumentInAListOrAMapIsAnEmbeddedDocumentOfItsType() {
    assertEmbeddedLinksTo(((List<?>) doc("list").get("le")).getFirst(), p1);
    assertEmbeddedLinksTo(((Map<?, ?>) doc("map").get("me")).get("x"), p1);
  }

  @Test
  void anEmbeddedDocumentInAnEmbeddedDocumentIsImported() {
    final Object outer = doc("nested").get("n");
    assertThat(outer).isInstanceOf(EmbeddedDocument.class);
    assertThat(((EmbeddedDocument) outer).getTypeName()).isEqualTo("Emb");
    assertEmbeddedLinksTo(((EmbeddedDocument) outer).get("inner"), p1);
  }

  @Test
  void anEmbeddedDocumentWithoutAClassIsAMapWithoutTheExportMetadata() {
    assertThat(doc("classless").get("c")).asInstanceOf(map(String.class, Object.class)).containsExactly(Map.entry("ref", p1));
  }

  @Test
  void aLinkToAnEdgePointsToTheNewEdge() {
    final Edge knows = edgeFrom(p0);
    assertThat(knows.getIn()).isEqualTo(p1);
    assertThat(doc("edge").get("l")).isEqualTo(knows.getIdentity());
  }

  @Test
  void theLinksOfAnEdgePointToTheNewRecords() {
    final Edge first = edgeFrom(p0);
    assertThat(first.get("eref")).isEqualTo(p1);
    // A LINK FROM AN EDGE TO AN EDGE: THE TARGET IS NOT KNOWN UNTIL THE EDGE PASS
    assertThat(edgeFrom(p1).get("prev")).isEqualTo(first.getIdentity());
  }

  @Test
  void anEmbeddedDocumentOfAnEdgeIsAnEmbeddedDocumentOfItsType() {
    final Edge first = edgeFrom(p0);
    assertEmbeddedLinksTo(first.get("meta"), p1);
    assertEmbeddedLinksTo(((List<?>) first.get("metas")).getFirst(), p1);
    // WITHOUT A CLASS IT IS A MAP WITHOUT THE EXPORT METADATA, AS IN A DOCUMENT
    assertThat(first.get("plain")).asInstanceOf(map(String.class, Object.class)).containsExactly(Map.entry("n", "v"));
  }

  @Test
  void anEdgeIsWiredOnBothItsVerticesAsTheOneVertexNewEdgeCreates() {
    final Edge first = edgeFrom(p0);
    assertThat(p0.asVertex().getEdges(Vertex.DIRECTION.OUT, "Knows")).extracting(Edge::getIdentity)
        .containsExactly(first.getIdentity());
    assertThat(p1.asVertex().getEdges(Vertex.DIRECTION.IN, "Knows")).extracting(Edge::getIdentity)
        .containsExactly(first.getIdentity());
  }

  @Test
  void anEmbeddedDocumentOfAnExcludedClassIsLeftOut() {
    assertThat(doc("excluded").has("ex")).isFalse();
    assertThat(edgeFrom(p0).has("ex")).isFalse();
  }

  @Test
  void aLinkToAnEdgeThatWasNotImportedBecomesNull() {
    // THE EDGE #5:2 NAMES A DESTINATION VERTEX THAT IS NOT IN THE EXPORT: ONLY THE EDGE TO p1 LEAVES p0
    assertThat(p0.asVertex().countEdges(Vertex.DIRECTION.OUT, "Knows")).isEqualTo(1);
    final Document linking = doc("skippededge");
    assertThat(linking.has("l")).isTrue();
    assertThat(linking.get("l")).isNull();
  }

  @Test
  void aLinkInAnEmbeddedDocumentToARecordNotInTheExportBecomesNullAsInALinkList() {
    final Object embedded = doc("dangling").get("e");
    assertThat(embedded).isInstanceOf(EmbeddedDocument.class);
    assertThat(((EmbeddedDocument) embedded).get("ref")).isNull();
    // A STRING THAT ONLY LOOKS LIKE A RID STAYS AS IT IS
    assertThat(((EmbeddedDocument) embedded).get("s")).isEqualTo("#9:88");
  }

  @Test
  void aDocumentWhoseOnlyLinksAreInALinkListIsRemapped() {
    assertThat(doc("linklist").get("ll")).isEqualTo(List.of(p1));
  }

  private static void assertEmbeddedLinksTo(final Object value, final RID expected) {
    assertThat(value).isInstanceOf(EmbeddedDocument.class);
    final EmbeddedDocument embedded = (EmbeddedDocument) value;
    assertThat(embedded.getTypeName()).isEqualTo("Emb");
    assertThat(embedded.getPropertyNames()).containsExactly("ref");
    assertThat(embedded.get("ref")).isEqualTo(expected);
  }

  private Edge edgeFrom(final RID out) {
    try (final ResultSet result = database.query("sql", "select from Knows where @out = ?", out)) {
      return result.next().getEdge().orElseThrow();
    }
  }

  private Document doc(final String key) {
    return docWhere("Doc", "k", key);
  }

  private Document docWhere(final String type, final String property, final String value) {
    try (final ResultSet result = database.query("sql", "select from " + type + " where " + property + " = ?", value)) {
      assertThat(result.hasNext()).isTrue();
      return result.next().getElement().orElseThrow().asDocument();
    }
  }
}
