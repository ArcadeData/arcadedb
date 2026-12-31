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
package com.arcadedb.remote;

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseRID;
import com.arcadedb.database.Document;
import com.arcadedb.database.Identifiable;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.database.RID;
import com.arcadedb.database.Record;
import com.arcadedb.graph.Edge;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.graph.Vertex;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.server.BaseGraphServerTest;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Records and links read back through the HTTP {@link RemoteDatabase}: a record in a projection column, a link in an undeclared
 * property or a bare collection, and a link bound to the remote database.
 * <p>
 * Each nested class keeps its own server fixture.
 */
class RemoteRecordAndLinkReadBackIT {
  // Regression: #12184
  // A record returned as a column of a projection row (Cypher {@code RETURN a, r, b}, SQL {@code @this},
  // {@code first(out())}) reached the remote client as a list of RIDs, every property lost, because the column's LINK type
  // hint converted the record's JSON to an Identifiable.
  @Nested
  class RecordAsAProjectionColumn extends BaseGraphServerTest {
    private RemoteDatabase database;

    @Override
    protected String getDatabaseName() {
      return "issue12184";
    }

    @BeforeEach
    void openAndPopulate() {
      database = new RemoteDatabase("127.0.0.1", getServerHttpPort(), getDatabaseName(), "root",
          BaseGraphServerTest.DEFAULT_PASSWORD_FOR_TESTS);
      database.command("sql", "create vertex type Person12184");
      database.command("sql", "create edge type Knows12184");
      database.command("sql", "create vertex Person12184 set name = 'alice', age = 30");
      database.command("sql", "create vertex Person12184 set name = 'bob', age = 40");
      database.command("sql", "create edge Knows12184 from (select from Person12184 where name = 'alice') "
          + "to (select from Person12184 where name = 'bob') set since = 2020");
    }

    @AfterEach
    void closeDatabase() {
      if (database != null)
        database.close();
    }

    @Test
    void cypherRecordColumnsAreRecords() {
      try (final ResultSet rs = database.query("opencypher", "MATCH (a:Person12184)-[r:Knows12184]->(b:Person12184) RETURN a, r, b")) {
        final Result row = rs.next();

        assertThat(row.<Object>getProperty("a")).isInstanceOf(Vertex.class);
        final Vertex a = row.getProperty("a");
        assertThat(a.getString("name")).isEqualTo("alice");
        assertThat(a.getInteger("age")).isEqualTo(30);

        assertThat(row.<Object>getProperty("r")).isInstanceOf(Edge.class);
        final Edge r = row.getProperty("r");
        assertThat(r.getInteger("since")).isEqualTo(2020);
        assertThat(r.getOut()).isEqualTo(a.getIdentity());

        assertThat(row.<Object>getProperty("b")).isInstanceOf(Vertex.class);
        final Vertex b = row.getProperty("b");
        assertThat(b.getString("name")).isEqualTo("bob");
        assertThat(r.getIn()).isEqualTo(b.getIdentity());
      }
    }

    @Test
    void cypherRecordNextToScalarColumn() {
      try (final ResultSet rs = database.query("opencypher", "MATCH (a:Person12184 {name:'alice'}) RETURN a, a.name AS n")) {
        final Result row = rs.next();
        assertThat(row.<Object>getProperty("a")).isInstanceOf(Vertex.class);
        assertThat(row.<Vertex>getProperty("a").getInteger("age")).isEqualTo(30);
        assertThat(row.<String>getProperty("n")).isEqualTo("alice");
      }
    }

    @Test
    void sqlThisAndFunctionColumnsAreRecords() {
      try (final ResultSet rs = database.query("sql", "SELECT @this AS me, name FROM Person12184 WHERE name = 'alice'")) {
        final Result row = rs.next();
        assertThat(row.<Object>getProperty("me")).isInstanceOf(Vertex.class);
        assertThat(row.<Vertex>getProperty("me").getInteger("age")).isEqualTo(30);
        assertThat(row.<String>getProperty("name")).isEqualTo("alice");
      }

      try (final ResultSet rs = database.query("sql",
          "SELECT first(out('Knows12184')) AS friend FROM Person12184 WHERE name = 'alice'")) {
        final Object friend = rs.next().getProperty("friend");
        assertThat(friend).isInstanceOf(Vertex.class);
        assertThat(((Vertex) friend).getString("name")).isEqualTo("bob");
      }
    }

    @Test
    void cypherListOfRecordsColumn() {
      try (final ResultSet rs = database.query("opencypher", "MATCH (a:Person12184) RETURN collect(a) AS people")) {
        final List<?> people = rs.next().getProperty("people");
        assertThat(people).hasSize(2).allSatisfy(p -> assertThat(p).isInstanceOf(Vertex.class));
        assertThat(people.stream().map(p -> ((Vertex) p).getString("name")).toList()).containsExactlyInAnyOrder("alice", "bob");
      }
    }

    @Test
    void cypherListWhoseFirstItemIsNotARecord() {
      try (final ResultSet rs = database.query("opencypher", "MATCH (a:Person12184 {name:'alice'}) RETURN [1, a] AS mixed, [null, a] AS nullFirst")) {
        final Result row = rs.next();
        for (final String column : new String[] { "mixed", "nullFirst" }) {
          final List<?> items = row.getProperty(column);
          assertThat(items).as(column).hasSize(2);
          assertThat(items.get(1)).as(column).isInstanceOf(Vertex.class);
          assertThat(((Vertex) items.get(1)).getString("name")).as(column).isEqualTo("alice");
        }
      }
    }

    @Test
    void cypherMapLiteralAndNestedListHoldRecords() {
      try (final ResultSet rs = database.query("opencypher",
          "MATCH (a:Person12184 {name:'alice'}) RETURN {who: a, n: a.name} AS m, [[a]] AS nested")) {
        final Result row = rs.next();

        final Map<?, ?> m = row.getProperty("m");
        assertThat(m.get("who")).isInstanceOf(Vertex.class);
        assertThat(((Vertex) m.get("who")).getInteger("age")).isEqualTo(30);
        assertThat(m.get("n")).isEqualTo("alice");

        final List<?> nested = row.getProperty("nested");
        assertThat(((List<?>) nested.getFirst()).getFirst()).isInstanceOf(Vertex.class);
      }
    }

    @Test
    void cypherPathColumnHoldsRecords() {
      try (final ResultSet rs = database.query("opencypher",
          "MATCH path = (a:Person12184)-[:Knows12184]->(b:Person12184) RETURN path")) {
        final Map<?, ?> path = rs.next().getProperty("path");
        final List<?> nodes = (List<?>) path.get("nodes");
        assertThat(nodes).hasSize(2).allSatisfy(n -> assertThat(n).isInstanceOf(Vertex.class));
        assertThat(((Vertex) nodes.getFirst()).getString("name")).isEqualTo("alice");
        final List<?> relationships = (List<?>) path.get("relationships");
        assertThat(relationships).hasSize(1);
        assertThat(relationships.getFirst()).isInstanceOf(Edge.class);
        assertThat(((Edge) relationships.getFirst()).getInteger("since")).isEqualTo(2020);
      }
    }

    @Test
    void embeddedDocumentColumnIsADocument() {
      database.command("sql", "create document type Address12184");
      database.command("sql", "create property Person12184.address embedded of Address12184");
      database.command("sql", "update Person12184 set address = {'@type':'Address12184','city':'Rome'} where name = 'alice'");

      try (final ResultSet rs = database.query("sql", "SELECT address, name FROM Person12184 WHERE name = 'alice'")) {
        final Result row = rs.next();
        assertThat(row.<Object>getProperty("address")).isInstanceOf(Document.class);
        assertThat(row.<Document>getProperty("address").getString("city")).isEqualTo("Rome");
        assertThat(row.<String>getProperty("name")).isEqualTo("alice");
      }
    }
  }

  // Regression: #12195
  // A LINK stored in a property the schema does not declare was read back by the HTTP client as its "#12:0" text,
  // and a list or map of links as strings, so {@code (Identifiable) doc.get(name)} failed.
  // <p>
  // The hint that fixes it must not reach what is no link: an embedded document or a vertex goes out as a JSON object, and the
  // client rebuilds a hinted item as a RID, which used to empty it.
  @Nested
  class LinkInAnUndeclaredProperty extends BaseGraphServerTest {
    private RemoteDatabase db;

    @Override
    protected String getDatabaseName() {
      return "issue12195";
    }

    @BeforeEach
    void connect() {
      db = new RemoteDatabase("127.0.0.1", getServerHttpPort(), getDatabaseName(), "root", DEFAULT_PASSWORD_FOR_TESTS);
      db.command("sql", "CREATE VERTEX TYPE P12195");
      db.command("sql", "CREATE DOCUMENT TYPE Addr12195");
      db.command("sql", "CREATE DOCUMENT TYPE Person12195");
      db.command("sql", "CREATE PROPERTY Person12195.addresses LIST OF Addr12195");
    }

    @AfterEach
    void disconnect() {
      if (db != null)
        db.close();
    }

    @Test
    void linksOfAnUndeclaredPropertyAreReadBackAsRids() {
      final RID other = db.command("sql", "INSERT INTO P12195 SET name = 'other'").next().getIdentity().get();
      final RID me = db.command("sql",
          "INSERT INTO P12195 SET name = 'me', friend = " + other + ", friends = [" + other + "], byName = {'x': " + other + "}").next()
          .getIdentity().get();

      assertLinks(db.lookupByRID(me, true).asDocument(), other);

      // the same record read through a query and through an iteration
      try (final var rs = db.query("sql", "SELECT FROM P12195 WHERE name = 'me'")) {
        assertLinks(rs.next().getElement().get(), other);
      }
      for (final Iterator<Record> it = db.iterateType("P12195", true); it.hasNext(); ) {
        final Document doc = it.next().asDocument();
        if ("me".equals(doc.getString("name")))
          assertLinks(doc, other);
      }
    }

    @Test
    void aProjectedListOfLinksIsAListOfRids() {
      final RID other = db.command("sql", "INSERT INTO P12195 SET name = 'other'").next().getIdentity().get();
      final RID me = db.command("sql", "INSERT INTO P12195 SET name = 'me', friend = " + other + ", friends = [" + other + "]").next()
          .getIdentity().get();

      final Result row = db.query("sql", "SELECT friend, friends FROM " + me).next();
      assertThat(row.<Object>getProperty("friend")).isEqualTo(other);
      assertThat(row.<List<Object>>getProperty("friends")).containsExactly(other);
    }

    @Test
    void aStringThatLooksLikeARidStaysAString() {
      final RID me = db.command("sql", "INSERT INTO P12195 SET name = 'me', code = '#1:0', codes = ['#1:0']").next().getIdentity().get();
      final Document doc = db.lookupByRID(me, true).asDocument();
      assertThat(doc.get("code")).isEqualTo("#1:0");
      assertThat(doc.<Object>getList("codes")).containsExactly("#1:0");
    }

    /** A list of strings that merely look like rids is no list of links, nor is one mixing links and text. */
    @Test
    void aListMixingLinksAndStringsKeepsItsText() {
      final RID other = db.command("sql", "INSERT INTO P12195 SET name = 'other'").next().getIdentity().get();
      final RID me = db.command("sql", "INSERT INTO P12195 SET name = 'me', mixed = ['text', '#1:0', " + other + "]").next()
          .getIdentity().get();
      final List<Object> mixed = db.lookupByRID(me, true).asDocument().getList("mixed");
      assertThat(mixed).hasSize(3);
      assertThat(mixed.get(0)).isEqualTo("text");
      assertThat(mixed.get(1)).isEqualTo("#1:0");
    }

    /** A property the schema DECLARES with its element type reads back through the schema, as it did before the hint. */
    @Test
    void declaredLinkPropertiesReadBackAsRids() {
      db.command("sql", "CREATE PROPERTY P12195.dlink LINK");
      db.command("sql", "CREATE PROPERTY P12195.dlinks LIST OF LINK");
      db.command("sql", "CREATE PROPERTY P12195.dmapl MAP OF LINK");
      final RID other = db.command("sql", "INSERT INTO P12195 SET name = 'other'").next().getIdentity().get();
      final RID me = db.command("sql",
          "INSERT INTO P12195 SET name = 'me', dlink = " + other + ", dlinks = [" + other + "], dmapl = {'x': " + other + "}").next()
          .getIdentity().get();

      final Document doc = db.lookupByRID(me, true).asDocument();
      assertThat(doc.get("dlink")).isEqualTo(other);
      assertThat(doc.<Object>getList("dlinks")).containsExactly(other);
      assertThat(doc.<Map<String, Object>>getMap("dmapl")).containsEntry("x", other);
    }

    /** MATCH (n) RETURN n: the vertex goes through the openCypher projection, which has its own element row. */
    @Test
    void aCypherReturnedVertexReadsItsLinksAsRids() {
      final RID other = db.command("sql", "INSERT INTO P12195 SET name = 'other'").next().getIdentity().get();
      db.command("sql",
          "INSERT INTO P12195 SET name = 'me', friend = " + other + ", friends = [" + other + "], byName = {'x': " + other + "}");

      try (final ResultSet rs = db.query("opencypher", "MATCH (n:P12195 {name: 'me'}) RETURN n")) {
        assertLinks(rs.next().getVertex().get(), other);
      }
    }

    /** The content of an embedded document in an undeclared property: a single one, a list of them and a map of them. */
    @Test
    void undeclaredEmbeddedDocumentsKeepTheirContent() {
      final RID rid = createVertexWithEmbeddedDocuments();

      assertEmbeddedContent(db.lookupByRID(rid, true).asDocument());
      try (final ResultSet rs = db.query("sql", "SELECT FROM P12195 WHERE name = 'emb'")) {
        assertEmbeddedContent(rs.next().getElement().get());
      }
    }

    /** SELECT addresses FROM Person: a declared LIST OF EMBEDDED projected as a column, which always carries a LIST hint. */
    @Test
    void aProjectedListOfEmbeddedDocumentsKeepsItsContent() {
      final Database server = getServerDatabase(0, getDatabaseName());
      server.transaction(() -> {
        final MutableDocument person = server.newDocument("Person12195");
        person.set("name", "ann");
        person.newEmbeddedDocument("Addr12195", "addresses").set("city", "Milan");
        person.newEmbeddedDocument("Addr12195", "addresses").set("city", "Turin");
        person.save();
      });

      try (final ResultSet rs = db.query("sql", "SELECT addresses FROM Person12195")) {
        final List<Object> addresses = rs.next().getProperty("addresses");
        assertThat(addresses).hasSize(2);
        assertThat(cityOf(addresses.get(0))).isEqualTo("Milan");
        assertThat(cityOf(addresses.get(1))).isEqualTo("Turin");
      }
    }

    /** RETURN collect(n): a list of vertices is a LIST column too, and each vertex goes out as a JSON object. */
    @Test
    void aCypherCollectOfVerticesKeepsItsContent() {
      db.command("sql", "INSERT INTO P12195 SET name = 'a', age = 1");
      db.command("sql", "INSERT INTO P12195 SET name = 'b', age = 2");

      try (final ResultSet rs = db.query("opencypher", "MATCH (n:P12195) RETURN collect(n) AS nodes")) {
        final List<Object> nodes = rs.next().getProperty("nodes");
        assertThat(nodes).hasSize(2);
        final List<String> names = new ArrayList<>();
        for (final Object node : nodes)
          names.add(nameOf(node));
        assertThat(names).containsExactlyInAnyOrder("a", "b");
      }
    }

    private RID createVertexWithEmbeddedDocuments() {
      final Database server = getServerDatabase(0, getDatabaseName());
      final RID[] rid = new RID[1];
      server.transaction(() -> {
        final MutableVertex vertex = server.newVertex("P12195").set("name", "emb");
        vertex.set("list", new ArrayList<>()).set("map", new HashMap<>());
        vertex.newEmbeddedDocument("Addr12195", "one").set("city", "Rome");
        vertex.newEmbeddedDocument("Addr12195", "list").set("city", "Milan");
        vertex.newEmbeddedDocument("Addr12195", "map", "home").set("city", "Turin");
        vertex.save();
        rid[0] = vertex.getIdentity();
      });
      return rid[0];
    }

    private static void assertEmbeddedContent(final Document doc) {
      assertThat(cityOf(doc.get("one"))).isEqualTo("Rome");

      final List<Object> list = doc.getList("list");
      assertThat(list).hasSize(1);
      assertThat(cityOf(list.get(0))).isEqualTo("Milan");

      final Map<String, Object> map = doc.getMap("map");
      assertThat(map).containsOnlyKeys("home");
      assertThat(cityOf(map.get("home"))).isEqualTo("Turin");
    }

    private static String cityOf(final Object embedded) {
      return propertyOf(embedded, "city");
    }

    private static String nameOf(final Object node) {
      return propertyOf(node, "name");
    }

    /** An embedded document or a vertex reaches the client as a Map or as a Document, depending on the shape of the row. */
    private static String propertyOf(final Object value, final String name) {
      assertThat(value).as("the content of the nested document, not a rid or an empty value").isNotNull();
      if (value instanceof Map<?, ?> map)
        return (String) map.get(name);
      if (value instanceof Result result)
        return result.getProperty(name);
      if (value instanceof Document document)
        return document.getString(name);
      throw new AssertionError("Unexpected " + value.getClass().getName() + ": " + value);
    }

    private static void assertLinks(final Document doc, final RID other) {
      assertThat(doc.get("friend")).isEqualTo(other);
      assertThat(((Identifiable) doc.get("friend")).getIdentity()).isEqualTo(other);
      assertThat(doc.<Object>getList("friends")).containsExactly(other);
      assertThat(doc.<Map<String, Object>>getMap("byName")).containsEntry("x", other);
    }
  }

  // Regression: #12598
  // The links in a property the schema declares as a bare LIST or MAP (no element type) were read back by the
  // HTTP client as their "#12:0" text, and a non-finite number among the items as its marker string, while a LIST OF LINK
  // and an undeclared property (#12195) read back as RIDs.
  @Nested
  class LinkInABareCollection extends BaseGraphServerTest {
    private RemoteDatabase db;

    @Override
    protected String getDatabaseName() {
      return "issue12598";
    }

    @BeforeEach
    void connect() {
      db = new RemoteDatabase("127.0.0.1", getServerHttpPort(), getDatabaseName(), "root", DEFAULT_PASSWORD_FOR_TESTS);
      db.command("sql", "CREATE VERTEX TYPE V12598");
      db.command("sql", "CREATE PROPERTY V12598.friends LIST");
      db.command("sql", "CREATE PROPERTY V12598.byName MAP");
      db.command("sql", "CREATE PROPERTY V12598.values LIST");
      db.command("sql", "CREATE PROPERTY V12598.names LIST");
    }

    @AfterEach
    void disconnect() {
      if (db != null)
        db.close();
    }

    @Test
    void linksOfABareDeclaredListOrMapAreReadBackAsRids() {
      final RID other = db.command("sql", "INSERT INTO V12598 SET name = 'other'").next().getIdentity().get();
      final RID me = db.command("sql", "INSERT INTO V12598 SET name = 'me', friends = [" + other + "], byName = {'x': " + other + "}")
          .next().getIdentity().get();

      assertLinks(db.lookupByRID(me, true).asDocument(), other);

      try (final ResultSet rs = db.query("sql", "SELECT FROM V12598 WHERE name = 'me'")) {
        assertLinks(rs.next().getElement().get(), other);
      }
      try (final ResultSet rs = db.query("opencypher", "MATCH (n:V12598 {name: 'me'}) RETURN n")) {
        assertLinks(rs.next().getVertex().get(), other);
      }
    }

    @Test
    void aNonFiniteNumberInABareDeclaredListIsReadBackAsANumber() {
      final Database server = getServerDatabase(0, getDatabaseName());
      final RID[] rid = new RID[1];
      server.transaction(() -> rid[0] = server.newVertex("V12598").set("name", "nan")
          .set("values", new ArrayList<>(List.of(Double.NaN, Double.POSITIVE_INFINITY, 1.5D))).save().getIdentity());

      final List<Object> values = db.lookupByRID(rid[0], true).asDocument().getList("values");
      assertThat(values).hasSize(3);
      assertThat(values.get(0)).isInstanceOf(Double.class);
      assertThat((Double) values.get(0)).isNaN();
      assertThat(values.get(1)).isEqualTo(Double.POSITIVE_INFINITY);
      assertThat(values.get(2)).isEqualTo(1.5D);
    }

    @Test
    void textThatLooksLikeARidInABareDeclaredListStaysText() {
      final RID me = db.command("sql", "INSERT INTO V12598 SET name = 'me', names = ['#1:0', 'text']").next().getIdentity().get();
      assertThat(db.lookupByRID(me, true).asDocument().<Object>getList("names")).containsExactly("#1:0", "text");
    }

    private static void assertLinks(final Document doc, final RID other) {
      final List<Object> friends = doc.getList("friends");
      assertThat(friends).containsExactly(other);
      assertThat(friends.get(0)).isInstanceOf(RID.class);
      final Map<String, Object> byName = doc.getMap("byName");
      assertThat(byName).containsEntry("x", other);
      assertThat(byName.get("x")).isInstanceOf(RID.class);
    }
  }

  // Regression: #12603
  // A link read back by the HTTP client was a plain {@link RID}, not bound to the remote database, so
  // {@code rid.asDocument()} failed on a thread that has no embedded database active, while the identity of the record, already a
  // {@link DatabaseRID}, worked.
  // <p>
  // Every link is followed from a NEW thread: the test thread also hosts the server, and a database the server left active on it
  // would resolve the bare RID and hide the defect.
  @Nested
  class LinkBoundToTheRemoteDatabase extends BaseGraphServerTest {
    private RemoteDatabase  db;
    private ExecutorService freshThread;

    @Override
    protected String getDatabaseName() {
      return "issue12603";
    }

    @BeforeEach
    void connect() {
      freshThread = Executors.newSingleThreadExecutor();
      db = new RemoteDatabase("127.0.0.1", getServerHttpPort(), getDatabaseName(), "root", DEFAULT_PASSWORD_FOR_TESTS);
      db.command("sql", "CREATE VERTEX TYPE P12603");
      db.command("sql", "CREATE EDGE TYPE K12603");
      db.command("sql", "CREATE PROPERTY P12603.dlink LINK");
      db.command("sql", "CREATE PROPERTY P12603.dlinks LIST OF LINK");
      db.command("sql", "CREATE PROPERTY P12603.dmapl MAP OF LINK");
    }

    @AfterEach
    void disconnect() throws InterruptedException {
      if (db != null)
        db.close();
      if (freshThread != null) {
        freshThread.shutdownNow();
        freshThread.awaitTermination(10, TimeUnit.SECONDS);
      }
    }

    @Test
    void linksOfARecordAreBoundToTheRemoteDatabase() throws Exception {
      final RID other = db.command("sql", "INSERT INTO P12603 SET name = 'other'").next().getIdentity().get();
      final RID me = insertLinking(other);

      assertLinksResolve(onFreshThread(() -> db.lookupByRID(me, true).asDocument()));
      try (final ResultSet rs = db.query("sql", "SELECT FROM P12603 WHERE name = 'me'")) {
        final Document doc = rs.next().getElement().get();
        assertLinksResolve(doc);
      }
    }

    @Test
    void projectedLinksAreBoundToTheRemoteDatabase() throws Exception {
      final RID other = db.command("sql", "INSERT INTO P12603 SET name = 'other'").next().getIdentity().get();
      final RID me = insertLinking(other);

      final Result row = db.query("sql", "SELECT friend, friends, byName, dlink, @rid FROM " + me).next();
      assertResolves(row.getProperty("friend"));
      assertResolves(row.<List<Object>>getProperty("friends").getFirst());
      assertResolves(row.<Map<String, Object>>getProperty("byName").get("x"));
      assertResolves(row.getProperty("dlink"));
      assertThat(onFreshThread(() -> row.getIdentity().get().asDocument().getString("name"))).isEqualTo("me");
    }

    @Test
    void edgeEndpointsAreBoundToTheRemoteDatabase() throws Exception {
      final RID a = db.command("sql", "INSERT INTO P12603 SET name = 'a'").next().getIdentity().get();
      final RID b = db.command("sql", "INSERT INTO P12603 SET name = 'b'").next().getIdentity().get();
      db.command("sql", "CREATE EDGE K12603 FROM " + a + " TO " + b);

      final Edge edge = db.query("sql", "SELECT FROM K12603").next().getEdge().get();
      assertThat(onFreshThread(() -> edge.getOut().asVertex().getString("name"))).isEqualTo("a");
      assertThat(onFreshThread(() -> edge.getIn().asVertex().getString("name"))).isEqualTo("b");
      assertThat(edge.getOut()).isInstanceOf(DatabaseRID.class);
    }

    private RID insertLinking(final RID other) {
      return db.command("sql", "INSERT INTO P12603 SET name = 'me', friend = " + other + ", friends = [" + other + "], byName = {'x': "
              + other + "}, dlink = " + other + ", dlinks = [" + other + "], dmapl = {'x': " + other + "}").next().getIdentity()
          .get();
    }

    private void assertLinksResolve(final Document doc) throws Exception {
      // undeclared: a link, a list of links and a map of links, read through the @props hint
      assertResolves(doc.get("friend"));
      assertResolves(doc.getList("friends").getFirst());
      assertResolves(doc.getMap("byName").get("x"));
      // declared in the schema: LINK, LIST OF LINK, MAP OF LINK
      assertResolves(doc.get("dlink"));
      assertResolves(doc.getList("dlinks").getFirst());
      assertResolves(doc.getMap("dmapl").get("x"));
    }

    private void assertResolves(final Object link) throws Exception {
      final Identifiable identifiable = (Identifiable) link;
      assertThat(onFreshThread(() -> identifiable.asDocument().getString("name"))).isEqualTo("other");
      assertThat(onFreshThread(() -> identifiable.asVertex().getString("name"))).isEqualTo("other");
      assertThat(onFreshThread(() -> identifiable.getRecord().asDocument().getString("name"))).isEqualTo("other");
      assertThat(link).isInstanceOf(DatabaseRID.class);
    }

    private <T> T onFreshThread(final Callable<T> callable) throws Exception {
      try {
        return freshThread.submit(callable).get(30, TimeUnit.SECONDS);
      } catch (final ExecutionException e) {
        if (e.getCause() instanceof Exception cause)
          throw cause;
        throw e;
      }
    }
  }
}
