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
package com.arcadedb.server;

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseLinks;
import com.arcadedb.database.RID;
import com.arcadedb.engine.ComponentFile;
import com.arcadedb.graph.Edge;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.graph.Vertex;
import com.arcadedb.remote.RemoteDatabase;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.Type;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.Base64;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A client that predates database links reads {@code #1:12:0} as {@code #1:12}, another record: the server refuses to send a linked RID to
 * a client that did not declare that it reads them (issue #15819).
 */
class CrossDatabaseLinkClientIT extends BaseGraphServerTest {
  private static final String TARGET = "linkclienttarget";
  private static final String HEADER = "X-ArcadeDB-Linked-RIDs";

  private Database source;
  private Database target;
  private RID      bike;
  private RID      linked;

  @BeforeEach
  void linkDatabases() {
    source = getServerDatabase(0, getDatabaseName());
    target = getServer(0).createDatabase(TARGET, ComponentFile.MODE.READ_WRITE);
    target.getSchema().createVertexType("Bike");
    target.getSchema().createEdgeType("Has");
    target.transaction(() -> {
      final MutableVertex b = target.newVertex("Bike").set("name", "bike").save();
      b.newEdge("Has", target.newVertex("Bike").set("name", "wheel").save(), "since", 2020);
      bike = b.getIdentity();
    });
    source.getSchema().createVertexType("Order");
    source.getSchema().createVertexType("Audit");
    source.getSchema().buildEdgeType().withName("Contains").withBidirectional(false).create();
    DatabaseLinks.createUnidirectional(source, TARGET);
    linked = DatabaseLinks.newRID(source, TARGET, bike);
    source.transaction(() -> source.newVertex("Order").set("note", "local").save().newEdge("Contains", linked));
  }

  @AfterEach
  void dropTarget() {
    if (target != null && target.isOpen())
      ((ServerDatabase) target).getEmbedded().drop();
    getServer(0).removeDatabase(TARGET);
  }

  @Test
  void linkedRidsAreRefusedToAClientThatDidNotDeclareThem() throws Exception {
    for (final String sql : new String[] { "SELECT FROM Contains", "SELECT @in AS i FROM Contains", "SELECT expand(out('Contains')) FROM Order" }) {
      final HttpResponse<String> refused = command(sql, false, null);
      assertThat(refused.statusCode()).as(sql).isEqualTo(400);
      assertThat(refused.body()).contains(HEADER).doesNotContain(linked.toString());

      final HttpResponse<String> accepted = command(sql, true, null);
      assertThat(accepted.statusCode()).as(sql).isEqualTo(200);
      assertThat(accepted.body()).contains(linked.toString());
    }
  }

  @Test
  void answersWithoutLinkedRidsAreSentToEveryone() throws Exception {
    assertThat(command("SELECT FROM Order", false, null).body()).contains("local");
    // following a link is fine as long as no linked RID is in the answer
    final HttpResponse<String> response = command("SELECT out('Contains').name AS names FROM Order", false, null);
    assertThat(response.statusCode()).isEqualTo(200);
    assertThat(response.body()).contains("bike");
  }

  @Test
  void aDatabaseWithoutLinksNeverRefuses() throws Exception {
    final HttpRequest request = request(TARGET, "SELECT '#1:2:3' AS text", null).build();
    final HttpResponse<String> response = HttpClient.newHttpClient().send(request, HttpResponse.BodyHandlers.ofString());
    assertThat(response.statusCode()).isEqualTo(200);
    assertThat(response.body()).contains("#1:2:3");
  }

  /** The database has its first link only once the command runs: the answer is checked against what it has then. */
  @Test
  void theFirstLinkIsCreatedByTheCommandThatAnswersIt() throws Exception {
    final String script = "CREATE DATABASE LINK TO " + getDatabaseName() + "; SELECT @rid AS local, #1:" + bike.getBucketId() + ":0 AS item FROM Bike;";
    final HttpResponse<String> refused = HttpClient.newHttpClient().send(
        request(TARGET, new JSONObject().put("language", "sqlscript").put("command", script), null).build(), HttpResponse.BodyHandlers.ofString());
    assertThat(refused.statusCode()).as(refused.body()).isEqualTo(400);
    assertThat(refused.body()).contains(HEADER);
  }

  @Test
  void aRefusedCommandWritesNothing() throws Exception {
    final String sql = "INSERT INTO Audit SET item = " + linked;
    final HttpResponse<String> refused = command(sql, false, null);
    assertThat(refused.statusCode()).isEqualTo(400);
    assertThat(refused.body()).doesNotContain("stays committed");
    assertThat(source.countType("Audit", false)).isZero();
    assertThat(command(sql, true, null).statusCode()).isEqualTo(200);
    assertThat(source.countType("Audit", false)).isEqualTo(1);
  }

  /** What a script commits by itself is not taken back by the refusal of its answer, which has to say so (#16109). */
  @Test
  void theRefusalTellsWhatTheScriptCommittedByItself() throws Exception {
    int committed = 0;
    for (final Boolean autoCommit : new Boolean[] { null, false })
      for (final String declared : new String[] { null, UndeclaredLinkedRIDs.REFUSE_TYPED }) {
        final String as = autoCommit + " " + declared;
        final HttpResponse<String> refused = script("BEGIN; INSERT INTO Audit SET note = 'a'; COMMIT; SELECT @in AS i FROM Contains;", autoCommit, declared);
        assertThat(refused.statusCode()).as(as).isEqualTo(400);
        assertThat(refused.body()).as(as).contains(HEADER).contains("stays committed").doesNotContain(linked.toString());
        assertThat(source.countType("Audit", false)).as(as).isEqualTo(++committed);

        // NOTHING WAS COMMITTED: NOTHING IS SAID
        final HttpResponse<String> read = script("LET a = SELECT FROM Audit; SELECT @in AS i FROM Contains;", autoCommit, declared);
        assertThat(read.body()).as(as).contains(HEADER).doesNotContain("stays committed");
      }
  }

  private HttpResponse<String> script(final String script, final Boolean autoCommit, final String declared) throws Exception {
    final JSONObject payload = new JSONObject().put("language", "sqlscript").put("command", script);
    if (autoCommit != null)
      payload.put("autoCommit", autoCommit);
    final HttpRequest.Builder request = request(getDatabaseName(), payload, null);
    if (declared != null)
      request.header(HEADER, declared);
    return HttpClient.newHttpClient().send(request.build(), HttpResponse.BodyHandlers.ofString());
  }

  /** The query names the RID: that the database has no link, so no record of it holds one, does not matter (#16109). */
  @Test
  void aTypedClientIsRefusedARidTheQueryNames() throws Exception {
    assertThat(DatabaseLinks.hasLinks(target)).isFalse();
    for (final String accept : new String[] { null, "application/x-ndjson" }) {
      for (final String sql : new String[] { "SELECT #1:2:3 AS item", "SELECT [#1:2:3] AS items", "SELECT {'a': [#1:2:3]} AS items" })
        assertThat(typedOn(TARGET, sql, accept).body()).as(sql + accept).contains(HEADER);
      for (final String sql : new String[] { "SELECT '#1:2:3' AS item", "SELECT #2:3 AS item", "SELECT FROM Bike", "SELECT outE('Has') AS e FROM Bike" })
        assertThat(typedOn(TARGET, sql, accept).body()).as(sql + accept).doesNotContain(HEADER).doesNotContain("\"error\"");
    }
  }

  @Test
  void aStreamedAnswerIsRefusedInBand() throws Exception {
    final String refused = command("SELECT FROM Contains", false, "application/x-ndjson").body();
    assertThat(refused).contains("\"error\"").contains(HEADER).doesNotContain(linked.toString()).doesNotContain("\"stats\"");
    assertThat(command("SELECT FROM Contains", true, "application/x-ndjson").body()).contains(linked.toString()).contains("\"stats\"");
  }

  /** A node that forwards the command of a client with typed values: a RID is refused wherever it is, a text of the same form is not. */
  @Test
  void aTypedClientIsRefusedTheRidsOnly() throws Exception {
    source.command("sql", "CREATE DOCUMENT TYPE Line").close();
    source.command("sql", "CREATE PROPERTY Line.item LINK").close();
    source.command("sql", "CREATE PROPERTY Line.text STRING").close();
    source.transaction(() -> source.newDocument("Line").set("item", linked, "text", linked.toString()).save());
    for (final String accept : new String[] { null, "application/x-ndjson" }) {
      for (final String sql : new String[] { "SELECT item FROM Line", "SELECT text FROM Line FACETS f: item TERMS TOP 10" }) {
        final HttpResponse<String> refused = typed(sql, accept);
        assertThat(refused.body()).as(sql + accept).contains(HEADER).doesNotContain("\"stats\"");
      }
      for (final String sql : new String[] { "SELECT text FROM Line", "SELECT text FROM Line FACETS f: text TERMS TOP 10", "SELECT *, !item FROM Line" }) {
        final HttpResponse<String> accepted = typed(sql, accept);
        assertThat(accepted.statusCode()).as(sql + accept + accepted.body()).isEqualTo(200);
        assertThat(accepted.body()).as(sql + accept).contains(linked.toString()).doesNotContain(HEADER);
      }
    }
  }

  /** The rows hold only what leads to a linked RID: the lazy edges of a vertex, or the RID of a record that has one in a property. */
  @Test
  void aTypedClientIsRefusedTheRidsTheAnswerIsExpandedTo() throws Exception {
    source.getSchema().getType("Order").createProperty("item", Type.LINK);
    source.transaction(() -> source.newVertex("Order").set("note", "second").set("item", linked).save());
    for (final String accept : new String[] { null, "application/x-ndjson" })
      assertThat(typed("SELECT outE('Contains') AS edges FROM Order WHERE note = 'local'", accept).body()).as(accept).contains(HEADER)
          .doesNotContain(linked.toString());
    for (final String serializer : new String[] { "graph", "studio" })
      for (final String sql : new String[] { "SELECT @rid AS v FROM Order WHERE note = 'second'", "SELECT outE('Contains') AS edges FROM Order",
          "SELECT list(@rid) AS v FROM Order WHERE note = 'second'" }) {
        final HttpResponse<String> refused = typedWith(serializer, getDatabaseName(), sql);
        assertThat(refused.statusCode()).as(serializer + sql + refused.body()).isEqualTo(400);
        assertThat(refused.body()).contains(HEADER).doesNotContain(linked.toString());
      }
    assertThat(typedWith("graph", getDatabaseName(), "SELECT @rid AS v FROM Order WHERE note = 'local'").body()).contains("local");

    // edges without such a RID are checked, and still written whole
    source.command("sql", "CREATE EDGE TYPE Next").close();
    source.command("sql", "CREATE EDGE Next FROM (SELECT FROM Order WHERE note = 'local') TO (SELECT FROM Order WHERE note = 'second')").close();
    final String local = "SELECT outE('Next') AS edges FROM Order WHERE note = 'local'";
    final JSONArray edges = new JSONObject(typed(local, null).body()).getJSONArray("result").getJSONObject(0).getJSONArray("edges");
    assertThat(edges.length()).isEqualTo(1);
    assertThat(edges.toString()).isEqualTo(
        new JSONObject(command(local, true, null).body()).getJSONArray("result").getJSONObject(0).getJSONArray("edges").toString());
  }

  private HttpResponse<String> typedWith(final String serializer, final String database, final String sql) throws Exception {
    return HttpClient.newHttpClient().send(
        request(database, new JSONObject().put("language", "sql").put("command", sql).put("serializer", serializer), null)
            .header(HEADER, UndeclaredLinkedRIDs.REFUSE_TYPED).build(), HttpResponse.BodyHandlers.ofString());
  }

  private HttpResponse<String> typed(final String sql, final String accept) throws Exception {
    return typedOn(getDatabaseName(), sql, accept);
  }

  private HttpResponse<String> typedOn(final String database, final String sql, final String accept) throws Exception {
    return HttpClient.newHttpClient().send(request(database, sql, accept).header(HEADER, UndeclaredLinkedRIDs.REFUSE_TYPED).build(),
        HttpResponse.BodyHandlers.ofString());
  }

  @Test
  void theJavaClientDeclaresThemAndFollowsTheLink() {
    try (final RemoteDatabase remote = new RemoteDatabase("127.0.0.1", getServerHttpPort(), getDatabaseName(), "root",
        DEFAULT_PASSWORD_FOR_TESTS)) {
      final Edge edge = remote.query("sql", "SELECT FROM Contains").next().getEdge().get();
      assertThat(edge.getIn()).isEqualTo(linked);

      final Vertex product = edge.getIn().asVertex();
      assertThat(product.getIdentity()).isEqualTo(linked);
      assertThat(product.getString("name")).isEqualTo("bike");
      assertThat(product.getTypeName()).isEqualTo("Bike");
      final Vertex part = remote.query("sql", "SELECT expand(out('Has')) FROM " + linked).next().getVertex().get();
      assertThat(part.getString("name")).isEqualTo("wheel");
      assertThat(RID.linkOf(part.getIdentity().getBucketId())).isEqualTo(1);

      final Edge has = product.getEdges(Vertex.DIRECTION.OUT, "Has").iterator().next();
      assertThat(has.getInteger("since")).isEqualTo(2020);
      assertThat(has.getOut()).isEqualTo(linked);
      assertThat(has.getInVertex().getString("name")).isEqualTo("wheel");
      assertThat(product.getVertices(Vertex.DIRECTION.OUT).iterator().next().getIdentity()).isEqualTo(part.getIdentity());
      assertThat(part.getVertices(Vertex.DIRECTION.IN, "Has").iterator().next().getIdentity()).isEqualTo(linked);
      assertThat(product.countEdges(Vertex.DIRECTION.OUT)).isEqualTo(1);
      assertThat(product.isConnectedTo(part)).isTrue();
    }
  }

  /** A record in a column of a linked row goes out as an object: a hint that calls it a link would make the client empty it. */
  @Test
  void aRecordInAColumnOfALinkedRowKeepsItsProperties() {
    try (final RemoteDatabase remote = new RemoteDatabase("127.0.0.1", getServerHttpPort(), getDatabaseName(), "root",
        DEFAULT_PASSWORD_FOR_TESTS)) {
      final Object ref = remote.query("sql", "SELECT *, @this AS ref FROM " + linked).next().getProperty("ref");
      assertThat(String.valueOf(ref)).contains("bike").contains(linked.toString());
    }
  }

  /** The client does not have the schema of the linked database: the server tells the type of what JSON does not give back as it was. */
  @Test
  void theDeclaredTypesOfALinkedRecordReachTheJavaClient() {
    final DocumentType type = target.getSchema().getType("Bike");
    type.createProperty("built", Type.DATE);
    type.createProperty("sold", Type.DATETIME);
    type.createProperty("spare", Type.LINK);
    type.createProperty("serial", Type.LONG);
    type.createProperty("price", Type.DECIMAL);
    type.createProperty("services", Type.LIST, "DATE");
    type.createProperty("counts", Type.LIST, "LONG");
    final LocalDateTime sold = LocalDateTime.of(2026, 3, 4, 5, 6, 7);
    target.transaction(() -> bike.asVertex().modify().set("built", LocalDate.of(2026, 1, 2)).set("sold", sold).set("spare", bike).set("serial", 7L)
        .set("price", new BigDecimal("12.50")).set("services", List.of(LocalDate.of(2026, 2, 3))).set("counts", List.of(1L, 2L)).save());

    try (final RemoteDatabase remote = new RemoteDatabase("127.0.0.1", getServerHttpPort(), getDatabaseName(), "root",
        DEFAULT_PASSWORD_FOR_TESTS)) {
      // what the same client answers for the record in its own database
      final Vertex expected;
      try (final RemoteDatabase direct = new RemoteDatabase("127.0.0.1", getServerHttpPort(), TARGET, "root", DEFAULT_PASSWORD_FOR_TESTS)) {
        expected = direct.query("sql", "SELECT FROM " + bike).next().getVertex().get();
        for (final String query : new String[] { "SELECT FROM " + linked, "SELECT expand(out('Contains')) FROM Order" }) {
          final Vertex actual = remote.query("sql", query).next().getVertex().get();
          for (final String property : new String[] { "name", "built", "sold", "serial", "price", "services", "counts" })
            assertThat(actual.<Object>get(property)).as(query + ": " + property).isEqualTo(expected.get(property));
          assertThat(actual.<Object>get("spare")).as(query).isEqualTo(linked).isInstanceOf(RID.class);
        }
        final Vertex loaded = remote.lookupByRID(linked, true).asVertex();
        assertThat(loaded.<Object>get("built")).isEqualTo(expected.get("built"));
      }
    }
  }

  /** The commands of Studio: the query, the relationship picker, the expansion of a linked vertex, the record editor. */
  @Test
  void studioShowsAndExpandsLinkedRecords() throws Exception {
    final JSONObject graph = studio("SELECT expand(outE('Contains')) FROM Order", "studio");
    assertThat(graph.getJSONArray("vertices").toString()).contains("\"" + linked + "\"").contains("\"Bike\"").contains("\"Order\"");
    assertThat(graph.getJSONArray("edges").length()).isEqualTo(1);
    assertThat(graph.getJSONArray("edges").getJSONObject(0).getString("i")).isEqualTo(linked.toString());

    final JSONObject counts = new JSONObject(command(
        "select @type as type, count(*) as total from (select expand( outE() ) from " + linked + ") group by @type", true, null).body());
    assertThat(counts.getJSONArray("result").getJSONObject(0).getString("type")).isEqualTo("Has");

    final JSONObject expanded = studio("select expand( outE() ) from " + linked + " limit 10", "studio");
    assertThat(expanded.getJSONArray("edges").getJSONObject(0).getString("o")).isEqualTo(linked.toString());
    assertThat(expanded.getJSONArray("vertices").toString()).contains("wheel");

    assertThat(studio("select from " + linked, "graph").getJSONArray("vertices").getJSONObject(0).getString("r")).isEqualTo(linked.toString());
  }

  private JSONObject studio(final String sql, final String serializer) throws Exception {
    final HttpResponse<String> response = HttpClient.newHttpClient().send(
        request(getDatabaseName(), new JSONObject().put("language", "sql").put("command", sql).put("serializer", serializer), null)
            .header(HEADER, "true").build(), HttpResponse.BodyHandlers.ofString());
    assertThat(response.statusCode()).as(response.body()).isEqualTo(200);
    return new JSONObject(response.body()).getJSONObject("result");
  }

  /** The Links tab quotes the names. */
  @Test
  void aQuotedLinkIsCreatedAndDropped() throws Exception {
    assertThat(command("DROP DATABASE LINK TO `" + TARGET + "`", false, null).statusCode()).isEqualTo(200);
    final HttpResponse<String> created = command("CREATE DATABASE LINK TO `" + TARGET + "`", false, null);
    assertThat(created.statusCode()).as(created.body()).isEqualTo(200);
    assertThat(command("SELECT FROM schema:databaseLinks", false, null).body()).contains("\"" + TARGET + "\"").contains("\"available\":true");
    assertThat(command("DROP DATABASE LINK TO `" + TARGET + "`", false, null).statusCode()).isEqualTo(200);
  }

  @Test
  void aBatchLoadsEdgesIntoTheLinkedDatabase() throws Exception {
    source.getSchema().createEdgeType("Holds");
    DatabaseLinks.createUnidirectional(target, getDatabaseName());
    final HttpResponse<String> loaded = batch("""
        {"@type":"vertex","@class":"Order","@id":"o1","note":"first"}
        {"@type":"vertex","@class":"Order","@id":"o2","note":"second"}
        {"@type":"edge","@class":"Holds","@from":"o1","@to":"%1$s","quantity":3}
        {"@type":"edge","@class":"Holds","@from":"o2","@to":"%1$s"}
        {"@type":"edge","@class":"Contains","@from":"o2","@to":"%1$s"}
        """.formatted(linked));
    assertThat(loaded.statusCode()).as(loaded.body()).isEqualTo(200);
    assertThat(new JSONObject(loaded.body()).getLong("edgesCreated")).isEqualTo(3);
    target.transaction(() -> assertThat(bike.asVertex(true).getVertices(Vertex.DIRECTION.IN, "Holds").toList()).extracting(v -> v.getString("note"))
        .containsExactlyInAnyOrder("first", "second"));

    final String edge = "{\"@type\":\"edge\",\"@class\":\"Holds\",\"@from\":\"%s\",\"@to\":\"%s\"}\n";
    final RID order = source.iterateType("Order", false).next().getIdentity();
    for (final String wrong : new String[] { edge.formatted(linked, order), edge.formatted(order, linked + ":1"), edge.formatted(order, linked + "9999"),
        edge.formatted(order, linked + ":"), edge.formatted(order, order + ":") }) {
      final HttpResponse<String> refused = batch(wrong);
      assertThat(refused.statusCode()).as(wrong + refused.body()).isBetween(400, 499);
    }
    assertThat(source.countType("Holds", false)).isEqualTo(2);
  }

  private HttpResponse<String> batch(final String body) throws Exception {
    return HttpClient.newHttpClient().send(HttpRequest.newBuilder(URI.create(getServerHttpUrl(0, "/api/v1/batch/" + getDatabaseName())))
        .header("Authorization", "Basic " + Base64.getEncoder()
            .encodeToString(("root:" + DEFAULT_PASSWORD_FOR_TESTS).getBytes(StandardCharsets.UTF_8)))
        .header("Content-Type", "application/x-ndjson")
        .POST(HttpRequest.BodyPublishers.ofString(body)).build(), HttpResponse.BodyHandlers.ofString());
  }

  @Test
  void linksAreManagedOverHttp() throws Exception {
    assertThat(command("DROP DATABASE LINK TO " + TARGET, false, null).statusCode()).isEqualTo(200);
    final HttpResponse<String> created = command("CREATE DATABASE LINK TO " + TARGET, false, null);
    assertThat(created.statusCode()).as(created.body()).isEqualTo(200);
    assertThat(created.body()).as("the number of the dropped link to the same database").contains("\"id\":1");
    assertThat(command("SELECT FROM schema:databaseLinks", false, null).body()).contains(TARGET);
    // the caller's mistakes, not server errors
    assertThat(command("CREATE DATABASE LINK TO " + TARGET, false, null).statusCode()).isBetween(400, 499);
    assertThat(command("CREATE DATABASE LINK TO nope", false, null).statusCode()).isBetween(400, 499);
    assertThat(command("DROP DATABASE LINK TO nope", false, null).statusCode()).isBetween(400, 499);
  }

  private HttpResponse<String> command(final String sql, final boolean declares, final String accept) throws Exception {
    final HttpRequest.Builder request = request(getDatabaseName(), sql, accept);
    if (declares)
      request.header(HEADER, "true");
    return HttpClient.newHttpClient().send(request.build(), HttpResponse.BodyHandlers.ofString());
  }

  private HttpRequest.Builder request(final String database, final String sql, final String accept) {
    return request(database, new JSONObject().put("language", "sql").put("command", sql), accept);
  }

  private HttpRequest.Builder request(final String database, final JSONObject payload, final String accept) {
    final HttpRequest.Builder request = HttpRequest.newBuilder(URI.create(getServerHttpUrl(0, "/api/v1/command/" + database)))
        .header("Authorization", "Basic " + Base64.getEncoder()
            .encodeToString(("root:" + DEFAULT_PASSWORD_FOR_TESTS).getBytes(StandardCharsets.UTF_8)))
        .header("Content-Type", "application/json")
        .POST(HttpRequest.BodyPublishers.ofString(payload.toString()));
    if (accept != null)
      request.header("Accept", accept);
    return request;
  }
}
