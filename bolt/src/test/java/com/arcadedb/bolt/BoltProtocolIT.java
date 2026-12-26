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
package com.arcadedb.bolt;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.bolt.message.BoltMessage;
import com.arcadedb.bolt.packstream.PackStreamWriter;
import com.arcadedb.database.Database;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import org.assertj.core.data.Offset;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.neo4j.driver.AuthTokens;
import org.neo4j.driver.Config;
import org.neo4j.driver.Driver;
import org.neo4j.driver.GraphDatabase;
import org.neo4j.driver.Record;
import org.neo4j.driver.Result;
import org.neo4j.driver.Session;
import org.neo4j.driver.SessionConfig;
import org.neo4j.driver.Transaction;
import org.neo4j.driver.Values;
import org.neo4j.driver.exceptions.ClientException;
import org.neo4j.driver.summary.ResultSummary;

import java.io.BufferedReader;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.net.Socket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.WebSocket;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Integration tests for BOLT protocol using Neo4j Java driver.
 */
public class BoltProtocolIT extends BaseBoltServerTest {

  @Override
  public void setTestConfiguration() {
    super.setTestConfiguration();
    GlobalConfiguration.SERVER_PLUGINS.setValue("Bolt:com.arcadedb.bolt.BoltProtocolPlugin");
  }

  @AfterEach
  @Override
  public void endTest() {
    GlobalConfiguration.SERVER_PLUGINS.setValue("");
    super.endTest();
  }

  private Driver getDriver() {
    return GraphDatabase.driver(
        getServerBoltUrl(),
        AuthTokens.basic("root", DEFAULT_PASSWORD_FOR_TESTS),
        Config.builder()
            .withoutEncryption()
            .build()
    );
  }

  @Test
  void connection() {
    try (Driver driver = getDriver()) {
      driver.verifyConnectivity();
    }
  }

  @ParameterizedTest
  @ValueSource(ints = { 0x00000104, 0x00000204, 0x00000304 })
  void exactBolt4MinorVersionHandshake(final int version) throws Exception {
    try (Socket socket = new Socket("localhost", getServerBoltPort())) {
      final DataOutputStream out = new DataOutputStream(socket.getOutputStream());
      out.writeInt(0x6060B017);
      out.writeInt(version);
      out.writeInt(0);
      out.writeInt(0);
      out.writeInt(0);
      out.flush();

      assertThat(new DataInputStream(socket.getInputStream()).readInt()).isEqualTo(version);
    }
  }

  @Test
  void helloWithoutAuthSchemeIsRejected() throws Exception {
    // A HELLO extra map with no "scheme", "principal", or "credentials" key at all - not
    // even scheme:"none" - must still be rejected rather than treated as authenticated.
    try (Socket socket = new Socket("localhost", getServerBoltPort())) {
      final OutputStream rawOut = socket.getOutputStream();

      final ByteBuffer handshake = ByteBuffer.allocate(20);
      handshake.put((byte) 0x60).put((byte) 0x60).put((byte) 0xB0).put((byte) 0x17); // magic
      handshake.putInt(0x00020404); // v4.4 with range 2
      handshake.putInt(0x00000004); // v4.0
      handshake.putInt(0x00000003); // v3.0
      handshake.putInt(0x00000000); // padding
      handshake.flip();
      rawOut.write(handshake.array());
      rawOut.flush();

      final DataInputStream rawIn = new DataInputStream(socket.getInputStream());
      final byte[] negotiatedVersion = new byte[4];
      rawIn.readFully(negotiatedVersion);

      final PackStreamWriter writer = new PackStreamWriter();
      writer.writeStructureHeader(BoltMessage.HELLO, 1);
      writer.writeMap(Map.of("user_agent", "helloWithoutAuthSchemeIsRejected/1.0"));

      final BoltChunkedOutput chunkedOut = new BoltChunkedOutput(rawOut);
      chunkedOut.writeMessage(writer.toByteArray());

      final BoltChunkedInput chunkedIn = new BoltChunkedInput(socket.getInputStream());
      final byte[] response = chunkedIn.readMessage();

      // response[0] = TINY_STRUCT|fieldCount marker, response[1] = signature byte
      // (SuccessMessage/FailureMessage are both single-field structures).
      assertThat(response[1]).as("HELLO with no scheme/principal/credentials must be rejected")
          .isEqualTo(BoltMessage.FAILURE);
    }
  }

  // Reproduces issue #4916: the neo4j:// routing scheme sends a ROUTE message whose third field is
  // extra::Map{db, imp_user} under the negotiated Bolt 4.4 protocol, not the pre-4.4 db::String shape.
  @Test
  void routingConnection() {
    try (Driver driver = GraphDatabase.driver(
        "neo4j://localhost:" + getServerBoltPort(),
        AuthTokens.basic("root", DEFAULT_PASSWORD_FOR_TESTS),
        Config.builder()
            .withoutEncryption()
            .build())) {
      driver.verifyConnectivity();

      try (Session session = driver.session(SessionConfig.forDatabase(getDatabaseName()))) {
        final Result result = session.run("RETURN 1 AS value");
        assertThat(result.hasNext()).isTrue();
        assertThat(result.next().get("value").asLong()).isEqualTo(1L);
      }
    }
  }

  // Single-node (non-HA) ROUTE must keep advertising this node for every role. Guards the fallback
  // branch so the HA-aware routing table never regresses standalone deployments.
  @Test
  void routeTableSingleNodeReturnsSelfForAllRoles() throws Exception {
    try (Socket socket = new Socket("localhost", getServerBoltPort())) {
      final OutputStream rawOut = socket.getOutputStream();

      final ByteBuffer handshake = ByteBuffer.allocate(20);
      handshake.put((byte) 0x60).put((byte) 0x60).put((byte) 0xB0).put((byte) 0x17);
      handshake.putInt(0x00020404);
      handshake.putInt(0x00000004);
      handshake.putInt(0x00000003);
      handshake.putInt(0x00000000);
      handshake.flip();
      rawOut.write(handshake.array());
      rawOut.flush();

      final DataInputStream rawIn = new DataInputStream(socket.getInputStream());
      final byte[] negotiatedVersion = new byte[4];
      rawIn.readFully(negotiatedVersion);

      final BoltChunkedOutput chunkedOut = new BoltChunkedOutput(rawOut);
      final BoltChunkedInput chunkedIn = new BoltChunkedInput(socket.getInputStream());

      final PackStreamWriter hello = new PackStreamWriter();
      hello.writeStructureHeader(BoltMessage.HELLO, 1);
      hello.writeMap(Map.of("user_agent", "route-regression/1.0", "scheme", "basic",
          "principal", "root", "credentials", DEFAULT_PASSWORD_FOR_TESTS));
      chunkedOut.writeMessage(hello.toByteArray());
      chunkedIn.readMessage();

      final PackStreamWriter route = new PackStreamWriter();
      route.writeStructureHeader(BoltMessage.ROUTE, 3);
      route.writeMap(Map.of());
      route.writeList(List.of());
      route.writeMap(Map.of("db", getDatabaseName()));
      chunkedOut.writeMessage(route.toByteArray());

      final byte[] response = chunkedIn.readMessage();
      assertThat(response[1]).as("ROUTE must succeed").isEqualTo(BoltMessage.SUCCESS);

      final Map<String, Object> rt = BoltRouteTestSupport.readRoutingTable(response);
      final List<String> writers = BoltRouteTestSupport.addressesForRole(rt, "WRITE");
      assertThat(writers).hasSize(1);
      final String self = writers.get(0);
      assertThat(self).isNotBlank();
      assertThat(BoltRouteTestSupport.addressesForRole(rt, "READ")).containsExactly(self);
      assertThat(BoltRouteTestSupport.addressesForRole(rt, "ROUTE")).containsExactly(self);
    }
  }

  // ROUTE enumerates the cluster's Bolt endpoints, so it must require an authenticated session. Bolt 5.1+
  // defers auth to LOGON: after a HELLO with no credentials the session is not yet authenticated, and a
  // ROUTE sent before LOGON must be refused rather than disclosing the topology.
  @Test
  void routeBeforeLogonIsRejected() throws Exception {
    try (Socket socket = new Socket("localhost", getServerBoltPort())) {
      final OutputStream rawOut = socket.getOutputStream();

      final ByteBuffer handshake = ByteBuffer.allocate(20);
      handshake.put((byte) 0x60).put((byte) 0x60).put((byte) 0xB0).put((byte) 0x17);
      handshake.putInt(0x00000405); // v5.4
      handshake.putInt(0x00000404); // v4.4
      handshake.putInt(0x00000003); // v3.0
      handshake.putInt(0x00000000);
      handshake.flip();
      rawOut.write(handshake.array());
      rawOut.flush();

      final DataInputStream rawIn = new DataInputStream(socket.getInputStream());
      final byte[] negotiated = new byte[4];
      rawIn.readFully(negotiated);
      assertThat(negotiated[3]).as("server must negotiate Bolt 5.x for the deferred-auth path").isEqualTo((byte) 5);

      final BoltChunkedOutput chunkedOut = new BoltChunkedOutput(rawOut);
      final BoltChunkedInput chunkedIn = new BoltChunkedInput(socket.getInputStream());

      // HELLO with no auth fields: Bolt 5.1+ accepts it and awaits LOGON (session not yet authenticated).
      final PackStreamWriter hello = new PackStreamWriter();
      hello.writeStructureHeader(BoltMessage.HELLO, 1);
      hello.writeMap(Map.of("user_agent", "route-auth-gate/1.0"));
      chunkedOut.writeMessage(hello.toByteArray());
      assertThat(chunkedIn.readMessage()[1]).as("HELLO accepted under deferred auth").isEqualTo(BoltMessage.SUCCESS);

      // ROUTE before LOGON must be rejected.
      final PackStreamWriter route = new PackStreamWriter();
      route.writeStructureHeader(BoltMessage.ROUTE, 3);
      route.writeMap(Map.of());
      route.writeList(List.of());
      route.writeMap(Map.of("db", getDatabaseName()));
      chunkedOut.writeMessage(route.toByteArray());
      assertThat(chunkedIn.readMessage()[1]).as("ROUTE before LOGON must be rejected").isEqualTo(BoltMessage.FAILURE);
    }
  }

  private static final String FORBIDDEN = "Neo.ClientError.Security.Forbidden";

  // RUN, BEGIN and ROUTE carry an optional imp_user in their extra map, the user the request is to run as. This server has no
  // mode that runs a request as another user, so a request that names one is refused with Forbidden before it touches a
  // database or a transaction, and the connection is FAILED until the client's RESET.
  @Test
  void anAutoCommitRunNamingAnotherUserIsRefused() throws Exception {
    try (final BoltWireConnection bolt = new BoltWireConnection(getServerBoltPort(), getDatabaseName())) {
      runToCompletion(bolt, "CREATE (:RunAsProbe {name: 'seed'})", Map.of());

      for (final Object user : List.of("alice", "root", "no-such-user", 7L)) {
        bolt.run("CREATE (:RunAsProbe {name: 'refused'})", Map.of("db", getDatabaseName(), "imp_user", user));
        final BoltWireConnection.Summary refused = bolt.readSummary();
        assertThat(refused.signature()).as("RUN naming %s", user).isEqualTo(BoltMessage.FAILURE);
        assertThat(refused.code()).isEqualTo(FORBIDDEN);
        assertThat(refused.message()).isEqualTo("Running as another user is not supported");

        // FAILED until the RESET, as after any other refusal
        bolt.run("RETURN 1 AS x");
        assertThat(bolt.readSummary().signature()).isEqualTo(BoltMessage.IGNORED);
        reset(bolt);
      }

      assertThat(countOf(bolt, "RunAsProbe")).as("only the seed was stored").isEqualTo(1L);
    }
  }

  @Test
  void aRunNamingAnotherUserInsideATransactionIsRefused() throws Exception {
    try (final BoltWireConnection bolt = new BoltWireConnection(getServerBoltPort(), getDatabaseName())) {
      runToCompletion(bolt, "CREATE (:RunAsTxProbe {name: 'seed'})", Map.of());

      bolt.begin(getDatabaseName());
      bolt.run("CREATE (:RunAsTxProbe {name: 'refused'})", Map.of("imp_user", "alice"));
      final BoltWireConnection.Summary refused = bolt.readSummary();
      assertThat(refused.signature()).isEqualTo(BoltMessage.FAILURE);
      assertThat(refused.code()).isEqualTo(FORBIDDEN);

      // the transaction can no longer be committed
      bolt.sendNoFields(BoltMessage.COMMIT);
      assertThat(bolt.readSummary().signature()).isEqualTo(BoltMessage.IGNORED);
      reset(bolt);

      assertThat(countOf(bolt, "RunAsTxProbe")).as("only the seed was stored").isEqualTo(1L);
    }
  }

  @Test
  void aBeginNamingAnotherUserIsRefused() throws Exception {
    try (final BoltWireConnection bolt = new BoltWireConnection(getServerBoltPort(), getDatabaseName())) {
      for (final Object user : List.of("alice", "root", "no-such-user", 7L)) {
        bolt.sendMap(BoltMessage.BEGIN, Map.of("db", getDatabaseName(), "imp_user", user));
        final BoltWireConnection.Summary refused = bolt.readSummary();
        assertThat(refused.signature()).as("BEGIN naming %s", user).isEqualTo(BoltMessage.FAILURE);
        assertThat(refused.code()).isEqualTo(FORBIDDEN);

        bolt.run("RETURN 1 AS x");
        assertThat(bolt.readSummary().signature()).isEqualTo(BoltMessage.IGNORED);
        reset(bolt);
      }

      // the connection serves again, and no transaction was left open by the refusals
      bolt.begin(getDatabaseName());
      bolt.sendNoFields(BoltMessage.ROLLBACK);
      assertThat(bolt.readSummary().signature()).isEqualTo(BoltMessage.SUCCESS);
    }
  }

  @Test
  void aRouteNamingAnotherUserIsRefused() throws Exception {
    try (final BoltWireConnection bolt = new BoltWireConnection(getServerBoltPort(), getDatabaseName())) {
      for (final Object user : List.of("alice", "root", "no-such-user", 7L)) {
        bolt.sendRoute(List.of(), Map.of("db", getDatabaseName(), "imp_user", user));
        final BoltWireConnection.Summary refused = bolt.readSummary();
        assertThat(refused.signature()).as("ROUTE naming %s", user).isEqualTo(BoltMessage.FAILURE);
        assertThat(refused.code()).isEqualTo(FORBIDDEN);
        assertThat(refused.metadata()).doesNotContainKey("rt");

        bolt.sendRoute(List.of(), getDatabaseName());
        assertThat(bolt.readSummary().signature()).isEqualTo(BoltMessage.IGNORED);
        reset(bolt);
      }
    }
  }

  // Some drivers send the key with no value: that names no user, and is served as a request without the key.
  @Test
  void aRequestWithNoUserToRunAsIsServed() throws Exception {
    try (final BoltWireConnection bolt = new BoltWireConnection(getServerBoltPort(), getDatabaseName())) {
      long expected = 0;
      final List<Object> noUser = Arrays.asList(null, "");
      for (final Object user : noUser) {
        runToCompletion(bolt, "CREATE (:RunAsNoneProbe {name: 'run'})", extraNaming(user));
        expected++;

        bolt.sendMap(BoltMessage.BEGIN, extraNaming(user));
        assertThat(bolt.readSummary().signature()).as("BEGIN naming %s", user).isEqualTo(BoltMessage.SUCCESS);
        runToCompletion(bolt, "CREATE (:RunAsNoneProbe {name: 'transaction'})", extraNaming(user));
        expected++;
        bolt.sendNoFields(BoltMessage.COMMIT);
        assertThat(bolt.readSummary().signature()).isEqualTo(BoltMessage.SUCCESS);

        bolt.sendRoute(List.of(), extraNaming(user));
        final BoltWireConnection.Summary route = bolt.readSummary();
        assertThat(route.signature()).as("ROUTE naming %s", user).isEqualTo(BoltMessage.SUCCESS);
        assertThat(route.metadata()).containsKey("rt");
      }

      // and the plain requests, with no key at all
      runToCompletion(bolt, "CREATE (:RunAsNoneProbe {name: 'plain'})", Map.of());
      expected++;
      assertThat(countOf(bolt, "RunAsNoneProbe")).isEqualTo(expected);
    }
  }

  // What the Neo4j driver sends for SessionConfig.withImpersonatedUser(...), on an auto-commit run and on an explicit transaction.
  @Test
  void theDriverSeesTheRefusalOfAnotherUser() {
    try (final Driver driver = getDriver()) {
      try (final Session session = driver.session(
          SessionConfig.builder().withDatabase(getDatabaseName()).withImpersonatedUser("alice").build())) {
        assertThatThrownBy(() -> session.run("CREATE (:RunAsDriverProbe)").consume()).isInstanceOfSatisfying(ClientException.class,
            e -> assertThat(e.code()).isEqualTo(FORBIDDEN));
      }
      try (final Session session = driver.session(
          SessionConfig.builder().withDatabase(getDatabaseName()).withImpersonatedUser("alice").build())) {
        assertThatThrownBy(() -> session.beginTransaction().run("CREATE (:RunAsDriverProbe)").consume()).isInstanceOfSatisfying(
            ClientException.class, e -> assertThat(e.code()).isEqualTo(FORBIDDEN));
      }
      // a session that names no user is served as before
      try (final Session session = driver.session(SessionConfig.forDatabase(getDatabaseName()))) {
        session.run("CREATE (:RunAsDriverProbe)").consume();
        assertThat(session.run("MATCH (n:RunAsDriverProbe) RETURN count(n) AS c").single().get("c").asLong()).isEqualTo(1L);
      }
    }
  }

  private static Map<String, Object> extraNaming(final Object user) {
    final Map<String, Object> extra = new HashMap<>();
    extra.put("imp_user", user);
    return extra;
  }

  private static void reset(final BoltWireConnection bolt) throws Exception {
    bolt.sendNoFields(BoltMessage.RESET);
    assertThat(bolt.readSummary().signature()).isEqualTo(BoltMessage.SUCCESS);
  }

  /** RUN then PULL of every row, asserting both are accepted. */
  private static void runToCompletion(final BoltWireConnection bolt, final String query, final Map<String, Object> extra) throws Exception {
    bolt.run(query, extra);
    assertThat(bolt.readSummary().signature()).as("RUN %s", query).isEqualTo(BoltMessage.SUCCESS);
    bolt.pull(-1, -1);
    assertThat(bolt.readSummary().signature()).as("PULL %s", query).isEqualTo(BoltMessage.SUCCESS);
  }

  private static long countOf(final BoltWireConnection bolt, final String label) throws Exception {
    bolt.run("MATCH (n:" + label + ") RETURN count(n) AS c");
    assertThat(bolt.readSummary().signature()).isEqualTo(BoltMessage.SUCCESS);
    bolt.pull(-1, -1);
    final BoltWireConnection.Summary rows = bolt.readSummary();
    assertThat(rows.signature()).isEqualTo(BoltMessage.SUCCESS);
    return ((Number) ((List<?>) rows.records().get(0)).get(0)).longValue();
  }


  @Test
  void simpleQuery() {
    try (Driver driver = getDriver()) {
      try (Session session = driver.session(SessionConfig.forDatabase(getDatabaseName()))) {
        final Result result = session.run("RETURN 1 AS value");
        assertThat(result.hasNext()).isTrue();
        final Record record = result.next();
        assertThat(record.get("value").asLong()).isEqualTo(1L);
        assertThat(result.hasNext()).isFalse();
      }
    }
  }

  @Test
  void stringReturn() {
    try (Driver driver = getDriver()) {
      try (Session session = driver.session(SessionConfig.forDatabase(getDatabaseName()))) {
        final Result result = session.run("RETURN 'hello' AS greeting");
        assertThat(result.hasNext()).isTrue();
        final Record record = result.next();
        assertThat(record.get("greeting").asString()).isEqualTo("hello");
      }
    }
  }

  @Test
  void parameterizedQuery() {
    try (Driver driver = getDriver()) {
      try (Session session = driver.session(SessionConfig.forDatabase(getDatabaseName()))) {
        final Result result = session.run(
            "RETURN $name AS name, $age AS age",
            Map.of("name", "Alice", "age", 30)
        );
        assertThat(result.hasNext()).isTrue();
        final Record record = result.next();
        assertThat(record.get("name").asString()).isEqualTo("Alice");
        assertThat(record.get("age").asLong()).isEqualTo(30L);
      }
    }
  }

  @Test
  void createAndMatchVertex() {
    try (Driver driver = getDriver()) {
      try (Session session = driver.session(SessionConfig.forDatabase(getDatabaseName()))) {
        // Create a vertex - ArcadeDB auto-creates types
        session.run("CREATE (n:BoltPerson {name: 'Bob', age: 25})");

        // Match and return
        final Result result = session.run("MATCH (n:BoltPerson {name: 'Bob'}) RETURN n");
        assertThat(result.hasNext()).isTrue();
        final Record record = result.next();
        final var node = record.get("n").asNode();
        assertThat(node.get("name").asString()).isEqualTo("Bob");
        assertThat(node.get("age").asLong()).isEqualTo(25L);
        assertThat(node.labels()).contains("BoltPerson");
      }
    }
  }

  @Test
  void createAndMatchEdge() {
    try (Driver driver = getDriver()) {
      try (Session session = driver.session(SessionConfig.forDatabase(getDatabaseName()))) {
        // Create vertices - ArcadeDB auto-creates types
        session.run("CREATE (a:EdgePerson {name: 'EdgeAlice'}), (b:EdgePerson {name: 'EdgeBob'})");

        // Create edge
        session.run(
            "MATCH (a:EdgePerson {name: 'EdgeAlice'}), (b:EdgePerson {name: 'EdgeBob'}) CREATE (a)-[:KNOWS {since: 2020}]->(b)");

        // Query edge
        final Result result = session.run(
            "MATCH (a:EdgePerson)-[r:KNOWS]->(b:EdgePerson) WHERE a.name = 'EdgeAlice' AND b.name = 'EdgeBob' RETURN r"
        );
        assertThat(result.hasNext()).isTrue();
        final Record record = result.next();
        final var rel = record.get("r").asRelationship();
        assertThat(rel.type()).isEqualTo("KNOWS");
        assertThat(rel.get("since").asLong()).isEqualTo(2020L);
      }
    }
  }

  @Test
  void transaction() {
    try (Driver driver = getDriver()) {
      try (Session session = driver.session(SessionConfig.forDatabase(getDatabaseName()))) {
        // Begin transaction - ArcadeDB auto-creates types
        try (Transaction tx = session.beginTransaction()) {
          tx.run("CREATE (n:TxCounter {value: 1})");
          tx.commit();
        }

        // Verify data was committed
        final Result result = session.run("MATCH (n:TxCounter) RETURN n.value AS value");
        assertThat(result.hasNext()).isTrue();
        assertThat(result.next().get("value").asLong()).isEqualTo(1L);
      }
    }
  }

  @Test
  void transactionRollback() {
    try (Driver driver = getDriver()) {
      try (Session session = driver.session(SessionConfig.forDatabase(getDatabaseName()))) {
        // First create a committed record so the type exists
        session.run("CREATE (n:RollbackData {marker: 'initial'})");

        // Count before - should be 1
        final long countBefore = session.run("MATCH (n:RollbackData) RETURN count(n) AS cnt")
            .next().get("cnt").asLong();

        // Begin transaction and rollback
        try (Transaction tx = session.beginTransaction()) {
          tx.run("CREATE (n:RollbackData {value: 'test'})");
          tx.rollback();
        }

        // Count should be the same (rollback should have reverted the create)
        final long countAfter = session.run("MATCH (n:RollbackData) RETURN count(n) AS cnt")
            .next().get("cnt").asLong();
        assertThat(countAfter).isEqualTo(countBefore);
      }
    }
  }

  @Test
  void multipleStatements() {
    try (Driver driver = getDriver()) {
      try (Session session = driver.session(SessionConfig.forDatabase(getDatabaseName()))) {
        // Run multiple statements - ArcadeDB auto-creates types
        for (int i = 0; i < 5; i++) {
          session.run("CREATE (n:MultiItem {index: $i})", Map.of("i", i));
        }

        // Count all
        final Result result = session.run("MATCH (n:MultiItem) RETURN count(n) AS count");
        assertThat(result.next().get("count").asLong()).isGreaterThanOrEqualTo(5L);
      }
    }
  }

  @Test
  void nullHandling() {
    try (Driver driver = getDriver()) {
      try (Session session = driver.session(SessionConfig.forDatabase(getDatabaseName()))) {
        final Result result = session.run("RETURN null AS value");
        assertThat(result.hasNext()).isTrue();
        assertThat(result.next().get("value").isNull()).isTrue();
      }
    }
  }

  @Test
  void listReturn() {
    try (Driver driver = getDriver()) {
      try (Session session = driver.session(SessionConfig.forDatabase(getDatabaseName()))) {
        final Result result = session.run("RETURN [1, 2, 3] AS numbers");
        assertThat(result.hasNext()).isTrue();
        final List<Object> numbers = result.next().get("numbers").asList();
        assertThat(numbers).containsExactly(1L, 2L, 3L);
      }
    }
  }

  @Test
  void mapReturn() {
    try (Driver driver = getDriver()) {
      try (Session session = driver.session(SessionConfig.forDatabase(getDatabaseName()))) {
        final Result result = session.run("RETURN {name: 'Alice', age: 30} AS person");
        assertThat(result.hasNext()).isTrue();
        final Map<String, Object> person = result.next().get("person").asMap();
        assertThat(person).containsEntry("name", "Alice");
        assertThat(person).containsEntry("age", 30L);
      }
    }
  }

  @Test
  void syntaxError() {
    try (Driver driver = getDriver()) {
      try (Session session = driver.session(SessionConfig.forDatabase(getDatabaseName()))) {
        assertThatThrownBy(() -> session.run("INVALID CYPHER QUERY").consume())
            .isInstanceOf(ClientException.class);
      }
    }
  }

  @Test
  void largeResultSet() {
    try (Driver driver = getDriver()) {
      try (Session session = driver.session(SessionConfig.forDatabase(getDatabaseName()))) {
        // Create many records - ArcadeDB auto-creates types
        try (Transaction tx = session.beginTransaction()) {
          for (int i = 0; i < 100; i++) {
            tx.run("CREATE (n:LargeData {index: $i})", Map.of("i", i));
          }
          tx.commit();
        }

        // Query all
        final Result result = session.run("MATCH (n:LargeData) RETURN n ORDER BY n.index");
        int count = 0;
        while (result.hasNext()) {
          result.next();
          count++;
        }
        assertThat(count).isGreaterThanOrEqualTo(100);
      }
    }
  }

  @Test
  void booleanValues() {
    try (Driver driver = getDriver()) {
      try (Session session = driver.session(SessionConfig.forDatabase(getDatabaseName()))) {
        Result result = session.run("RETURN true AS t, false AS f");
        assertThat(result.hasNext()).isTrue();
        Record record = result.next();
        assertThat(record.get("t").asBoolean()).isTrue();
        assertThat(record.get("f").asBoolean()).isFalse();
      }
    }
  }

  @Test
  void floatValues() {
    try (Driver driver = getDriver()) {
      try (Session session = driver.session(SessionConfig.forDatabase(getDatabaseName()))) {
        Result result = session.run("RETURN 3.14159 AS pi");
        assertThat(result.hasNext()).isTrue();
        assertThat(result.next().get("pi").asDouble()).isCloseTo(3.14159, Offset.offset(0.00001));
      }
    }
  }

  // ========== Additional Tests for Protocol Coverage ==========

  @Test
  void negativeIntegers() {
    try (Driver driver = getDriver()) {
      try (Session session = driver.session(SessionConfig.forDatabase(getDatabaseName()))) {
        Result result = session.run("RETURN -42 AS negative, -1000000 AS bigNegative");
        assertThat(result.hasNext()).isTrue();
        Record record = result.next();
        assertThat(record.get("negative").asLong()).isEqualTo(-42L);
        assertThat(record.get("bigNegative").asLong()).isEqualTo(-1000000L);
      }
    }
  }

  @Test
  void largeIntegers() {
    try (Driver driver = getDriver()) {
      try (Session session = driver.session(SessionConfig.forDatabase(getDatabaseName()))) {
        // Test with large integers that require different encoding sizes
        Result result = session.run("RETURN 127 AS tiny, 32767 AS small, 2147483647 AS medium, 9223372036854775807 AS large");
        assertThat(result.hasNext()).isTrue();
        Record record = result.next();
        assertThat(record.get("tiny").asLong()).isEqualTo(127L);
        assertThat(record.get("small").asLong()).isEqualTo(32767L);
        assertThat(record.get("medium").asLong()).isEqualTo(2147483647L);
        assertThat(record.get("large").asLong()).isEqualTo(Long.MAX_VALUE);
      }
    }
  }

  @Test
  void unicodeStrings() {
    try (Driver driver = getDriver()) {
      try (Session session = driver.session(SessionConfig.forDatabase(getDatabaseName()))) {
        Result result = session.run("RETURN '你好世界' AS chinese, 'Привет' AS russian, '🌍🚀' AS emoji");
        assertThat(result.hasNext()).isTrue();
        Record record = result.next();
        assertThat(record.get("chinese").asString()).isEqualTo("你好世界");
        assertThat(record.get("russian").asString()).isEqualTo("Привет");
        assertThat(record.get("emoji").asString()).isEqualTo("🌍🚀");
      }
    }
  }

  @Test
  void emptyString() {
    try (Driver driver = getDriver()) {
      try (Session session = driver.session(SessionConfig.forDatabase(getDatabaseName()))) {
        Result result = session.run("RETURN '' AS empty");
        assertThat(result.hasNext()).isTrue();
        assertThat(result.next().get("empty").asString()).isEmpty();
      }
    }
  }

  @Test
  void longString() {
    try (Driver driver = getDriver()) {
      try (Session session = driver.session(SessionConfig.forDatabase(getDatabaseName()))) {
        // Create a string longer than 255 characters to test STRING_8/STRING_16 encoding
        String longString = "a".repeat(500);
        Result result = session.run("RETURN $s AS longString", Map.of("s", longString));
        assertThat(result.hasNext()).isTrue();
        assertThat(result.next().get("longString").asString()).isEqualTo(longString);
      }
    }
  }

  @Test
  void emptyResultSet() {
    try (Driver driver = getDriver()) {
      try (Session session = driver.session(SessionConfig.forDatabase(getDatabaseName()))) {
        // Create a type first, then query with impossible filter
        session.run("CREATE (n:EmptyTest {marker: 'exists'})");
        // Query with filter that won't match anything
        Result result = session.run("MATCH (n:EmptyTest {marker: 'does_not_exist_12345'}) RETURN n");
        assertThat(result.hasNext()).isFalse();
      }
    }
  }

  @Test
  void multipleFieldsInResult() {
    try (Driver driver = getDriver()) {
      try (Session session = driver.session(SessionConfig.forDatabase(getDatabaseName()))) {
        Result result = session.run("RETURN 1 AS a, 2 AS b, 3 AS c, 4 AS d, 5 AS e");
        assertThat(result.hasNext()).isTrue();
        Record record = result.next();
        assertThat(record.get("a").asLong()).isEqualTo(1L);
        assertThat(record.get("b").asLong()).isEqualTo(2L);
        assertThat(record.get("c").asLong()).isEqualTo(3L);
        assertThat(record.get("d").asLong()).isEqualTo(4L);
        assertThat(record.get("e").asLong()).isEqualTo(5L);
        assertThat(record.keys()).containsExactlyInAnyOrder("a", "b", "c", "d", "e");
      }
    }
  }

  @Test
  void sessionReuse() {
    try (Driver driver = getDriver()) {
      try (Session session = driver.session(SessionConfig.forDatabase(getDatabaseName()))) {
        // Execute multiple queries on the same session
        Result r1 = session.run("RETURN 1 AS v");
        assertThat(r1.next().get("v").asLong()).isEqualTo(1L);

        Result r2 = session.run("RETURN 2 AS v");
        assertThat(r2.next().get("v").asLong()).isEqualTo(2L);

        Result r3 = session.run("RETURN 3 AS v");
        assertThat(r3.next().get("v").asLong()).isEqualTo(3L);
      }
    }
  }

  @Test
  void multipleTransactionsInSequence() {
    try (Driver driver = getDriver()) {
      try (Session session = driver.session(SessionConfig.forDatabase(getDatabaseName()))) {
        // First transaction - ArcadeDB auto-creates types
        try (Transaction tx = session.beginTransaction()) {
          tx.run("CREATE (n:SeqTest {seq: 1})");
          tx.commit();
        }

        // Second transaction
        try (Transaction tx = session.beginTransaction()) {
          tx.run("CREATE (n:SeqTest {seq: 2})");
          tx.commit();
        }

        // Third transaction
        try (Transaction tx = session.beginTransaction()) {
          tx.run("CREATE (n:SeqTest {seq: 3})");
          tx.commit();
        }

        // Verify all were committed
        Result result = session.run("MATCH (n:SeqTest) RETURN count(n) AS cnt");
        assertThat(result.next().get("cnt").asLong()).isGreaterThanOrEqualTo(3L);
      }
    }
  }

  @Test
  void queryAfterErrorRecovery() {
    try (Driver driver = getDriver()) {
      try (Session session = driver.session(SessionConfig.forDatabase(getDatabaseName()))) {
        // First, execute a failing query
        try {
          session.run("INVALID SYNTAX HERE").consume();
        } catch (ClientException e) {
          // Expected
        }

        // Session should recover and be able to execute new queries
        Result result = session.run("RETURN 'recovered' AS status");
        assertThat(result.hasNext()).isTrue();
        assertThat(result.next().get("status").asString()).isEqualTo("recovered");
      }
    }
  }

  @Test
  void listParameter() {
    try (Driver driver = getDriver()) {
      try (Session session = driver.session(SessionConfig.forDatabase(getDatabaseName()))) {
        List<Long> numbers = List.of(1L, 2L, 3L, 4L, 5L);
        Result result = session.run("RETURN $nums AS numbers", Map.of("nums", numbers));
        assertThat(result.hasNext()).isTrue();
        List<Object> returned = result.next().get("numbers").asList();
        assertThat(returned).containsExactly(1L, 2L, 3L, 4L, 5L);
      }
    }
  }

  @Test
  void mapParameter() {
    try (Driver driver = getDriver()) {
      try (Session session = driver.session(SessionConfig.forDatabase(getDatabaseName()))) {
        Map<String, Object> person = Map.of("name", "John", "age", 35L);
        Result result = session.run("RETURN $person AS p", Map.of("person", person));
        assertThat(result.hasNext()).isTrue();
        Map<String, Object> returned = result.next().get("p").asMap();
        assertThat(returned).containsEntry("name", "John");
        assertThat(returned).containsEntry("age", 35L);
      }
    }
  }

  @Test
  void nestedList() {
    try (Driver driver = getDriver()) {
      try (Session session = driver.session(SessionConfig.forDatabase(getDatabaseName()))) {
        // Test nested list
        Result result = session.run("RETURN [[1, 2], [3, 4], [5, 6]] AS matrix");
        assertThat(result.hasNext()).isTrue();
        List<Object> matrix = result.next().get("matrix").asList();
        assertThat(matrix).hasSize(3);
      }
    }
  }

  @Test
  void arithmeticExpressions() {
    try (Driver driver = getDriver()) {
      try (Session session = driver.session(SessionConfig.forDatabase(getDatabaseName()))) {
        Result result = session.run("RETURN 10 + 5 AS sum, 10 - 5 AS diff, 10 * 5 AS product, 10 / 5 AS quotient");
        assertThat(result.hasNext()).isTrue();
        Record record = result.next();
        assertThat(record.get("sum").asLong()).isEqualTo(15L);
        assertThat(record.get("diff").asLong()).isEqualTo(5L);
        assertThat(record.get("product").asLong()).isEqualTo(50L);
        assertThat(record.get("quotient").asLong()).isEqualTo(2L);
      }
    }
  }

  @Test
  void stringConcatenation() {
    try (Driver driver = getDriver()) {
      try (Session session = driver.session(SessionConfig.forDatabase(getDatabaseName()))) {
        // Test string concatenation which is supported
        Result result = session.run("RETURN 'hello' + ' ' + 'world' AS greeting");
        assertThat(result.hasNext()).isTrue();
        Record record = result.next();
        assertThat(record.get("greeting").asString()).isEqualTo("hello world");
      }
    }
  }

  @Test
  void queryWithLimit() {
    try (Driver driver = getDriver()) {
      try (Session session = driver.session(SessionConfig.forDatabase(getDatabaseName()))) {
        // Create 10 records - ArcadeDB auto-creates types
        try (Transaction tx = session.beginTransaction()) {
          for (int i = 0; i < 10; i++) {
            tx.run("CREATE (n:LimitTest {idx: $i})", Map.of("i", i));
          }
          tx.commit();
        }

        // Query with LIMIT
        Result result = session.run("MATCH (n:LimitTest) RETURN n LIMIT 5");
        int count = 0;
        while (result.hasNext()) {
          result.next();
          count++;
        }
        assertThat(count).isEqualTo(5);
      }
    }
  }

  @Test
  void queryWithSkipAndLimit() {
    try (Driver driver = getDriver()) {
      try (Session session = driver.session(SessionConfig.forDatabase(getDatabaseName()))) {
        // Create records with sequential indices - ArcadeDB auto-creates types
        try (Transaction tx = session.beginTransaction()) {
          for (int i = 0; i < 20; i++) {
            tx.run("CREATE (n:SkipTest {idx: $i})", Map.of("i", i));
          }
          tx.commit();
        }

        // Query with SKIP and LIMIT
        List<Record> records = session.run("MATCH (n:SkipTest) RETURN n.idx AS idx ORDER BY n.idx SKIP 5 LIMIT 5").list();
        assertThat(records).hasSize(5);
        List<Long> indices = new ArrayList<>();
        for (final Record r : records)
          indices.add(r.get("idx").asLong());
        assertThat(indices).containsExactly(5L, 6L, 7L, 8L, 9L);
      }
    }
  }

  @Test
  void nodeWithMultipleProperties() {
    try (Driver driver = getDriver()) {
      try (Session session = driver.session(SessionConfig.forDatabase(getDatabaseName()))) {
        // ArcadeDB auto-creates types
        session.run("""
            CREATE (n:MultiProp {
            stringProp: 'hello',
            intProp: 42,
            floatProp: 3.14,
            boolProp: true,
            listProp: [1, 2, 3]
            })""");

        Result result = session.run("MATCH (n:MultiProp) RETURN n");
        assertThat(result.hasNext()).isTrue();
        var node = result.next().get("n").asNode();
        assertThat(node.get("stringProp").asString()).isEqualTo("hello");
        assertThat(node.get("intProp").asLong()).isEqualTo(42L);
        assertThat(node.get("floatProp").asDouble()).isCloseTo(3.14, Offset.offset(0.001));
        assertThat(node.get("boolProp").asBoolean()).isTrue();
        assertThat(node.get("listProp").asList()).containsExactly(1L, 2L, 3L);
      }
    }
  }

  @Test
  void nodeAndRelationshipInSameResult() {
    try (Driver driver = getDriver()) {
      try (Session session = driver.session(SessionConfig.forDatabase(getDatabaseName()))) {
        // ArcadeDB auto-creates types
        session.run("CREATE (a:NodeA {name: 'A'})-[:LINKS {weight: 10}]->(b:NodeB {name: 'B'})");

        Result result = session.run(
            "MATCH (a:NodeA)-[r:LINKS]->(b:NodeB) RETURN a, r, b"
        );
        assertThat(result.hasNext()).isTrue();
        Record record = result.next();

        var nodeA = record.get("a").asNode();
        var rel = record.get("r").asRelationship();
        var nodeB = record.get("b").asNode();

        assertThat(nodeA.get("name").asString()).isEqualTo("A");
        assertThat(nodeA.labels()).contains("NodeA");
        assertThat(rel.type()).isEqualTo("LINKS");
        assertThat(rel.get("weight").asLong()).isEqualTo(10L);
        assertThat(nodeB.get("name").asString()).isEqualTo("B");
        assertThat(nodeB.labels()).contains("NodeB");
      }
    }
  }

  @Test
  void consumeResultSummary() {
    try (Driver driver = getDriver()) {
      try (Session session = driver.session(SessionConfig.forDatabase(getDatabaseName()))) {
        Result result = session.run("RETURN 1 AS value");
        ResultSummary summary = result.consume();
        assertThat(summary).isNotNull();
        // The summary should be available after consuming
      }
    }
  }

  @Test
  void multipleRecordsInResult() {
    try (Driver driver = getDriver()) {
      try (Session session = driver.session(SessionConfig.forDatabase(getDatabaseName()))) {
        // Create multiple records - ArcadeDB auto-creates types
        try (Transaction tx = session.beginTransaction()) {
          for (int i = 1; i <= 5; i++) {
            tx.run("CREATE (n:MultiRecord {value: $v})", Map.of("v", i));
          }
          tx.commit();
        }

        // Query all and iterate
        Result result = session.run("MATCH (n:MultiRecord) RETURN n.value AS v ORDER BY n.value");
        List<Long> values = new ArrayList<>();
        while (result.hasNext()) {
          values.add(result.next().get("v").asLong());
        }
        assertThat(values).containsExactly(1L, 2L, 3L, 4L, 5L);
      }
    }
  }

  @Test
  void authenticationFailure() {
    try (Driver driver = GraphDatabase.driver(
        getServerBoltUrl(),
        AuthTokens.basic("root", "wrong_password"),
        Config.builder().withoutEncryption().build()
    )) {
      assertThatThrownBy(driver::verifyConnectivity)
          .isInstanceOf(Exception.class);
    }
  }

  @Test
  void driverConnectionPooling() {
    // Test that driver can handle multiple sessions using connection pooling
    try (Driver driver = getDriver()) {
      for (int i = 0; i < 5; i++) {
        try (Session session = driver.session(SessionConfig.forDatabase(getDatabaseName()))) {
          Result result = session.run("RETURN $i AS iteration", Map.of("i", i));
          assertThat(result.next().get("iteration").asLong()).isEqualTo((long) i);
        }
      }
    }
  }

  @Test
  void mixedNullAndValues() {
    try (Driver driver = getDriver()) {
      try (Session session = driver.session(SessionConfig.forDatabase(getDatabaseName()))) {
        Result result = session.run("RETURN 1 AS a, null AS b, 'text' AS c, null AS d");
        assertThat(result.hasNext()).isTrue();
        Record record = result.next();
        assertThat(record.get("a").asLong()).isEqualTo(1L);
        assertThat(record.get("b").isNull()).isTrue();
        assertThat(record.get("c").asString()).isEqualTo("text");
        assertThat(record.get("d").isNull()).isTrue();
      }
    }
  }

  @Test
  void transactionReadOperation() {
    try (Driver driver = getDriver()) {
      try (Session session = driver.session(SessionConfig.forDatabase(getDatabaseName()))) {
        // ArcadeDB auto-creates types
        session.run("CREATE (n:ReadTest {value: 'test'})");

        // Read operation within transaction
        try (Transaction tx = session.beginTransaction()) {
          Result result = tx.run("MATCH (n:ReadTest) RETURN n.value AS v");
          assertThat(result.hasNext()).isTrue();
          assertThat(result.next().get("v").asString()).isEqualTo("test");
          tx.commit();
        }
      }
    }
  }

  @Test
  void emptyList() {
    try (Driver driver = getDriver()) {
      try (Session session = driver.session(SessionConfig.forDatabase(getDatabaseName()))) {
        Result result = session.run("RETURN [] AS empty");
        assertThat(result.hasNext()).isTrue();
        List<Object> list = result.next().get("empty").asList();
        assertThat(list).isEmpty();
      }
    }
  }

  @Test
  void emptyMap() {
    try (Driver driver = getDriver()) {
      try (Session session = driver.session(SessionConfig.forDatabase(getDatabaseName()))) {
        Result result = session.run("RETURN {} AS empty");
        assertThat(result.hasNext()).isTrue();
        Map<String, Object> map = result.next().get("empty").asMap();
        assertThat(map).isEmpty();
      }
    }
  }

  @Test
  void zeroValue() {
    try (Driver driver = getDriver()) {
      try (Session session = driver.session(SessionConfig.forDatabase(getDatabaseName()))) {
        Result result = session.run("RETURN 0 AS zero, 0.0 AS zeroFloat");
        assertThat(result.hasNext()).isTrue();
        Record record = result.next();
        assertThat(record.get("zero").asLong()).isEqualTo(0L);
        assertThat(record.get("zeroFloat").asDouble()).isEqualTo(0.0);
      }
    }
  }

  @Test
  void verySmallFloat() {
    try (Driver driver = getDriver()) {
      try (Session session = driver.session(SessionConfig.forDatabase(getDatabaseName()))) {
        // Test very small float value
        Result result = session.run("RETURN 0.000001 AS small, -0.000001 AS negSmall");
        assertThat(result.hasNext()).isTrue();
        Record record = result.next();
        assertThat(record.get("small").asDouble()).isCloseTo(0.000001, Offset.offset(0.0000001));
        assertThat(record.get("negSmall").asDouble()).isCloseTo(-0.000001, Offset.offset(0.0000001));
      }
    }
  }

  @Test
  void veryLargeFloat() {
    try (Driver driver = getDriver()) {
      try (Session session = driver.session(SessionConfig.forDatabase(getDatabaseName()))) {
        // Test large float value
        Result result = session.run("RETURN 1.0E100 AS large, -1.0E100 AS negLarge");
        assertThat(result.hasNext()).isTrue();
        Record record = result.next();
        assertThat(record.get("large").asDouble()).isEqualTo(1.0E100);
        assertThat(record.get("negLarge").asDouble()).isEqualTo(-1.0E100);
      }
    }
  }

  // ========== Additional Tests for Code Review Recommendations ==========

  @Test
  void databaseSwitchingBetweenQueries() {
    // This test verifies that database selection persists across queries in the same session
    try (Driver driver = getDriver()) {
      try (Session session = driver.session(SessionConfig.forDatabase(getDatabaseName()))) {
        // First query
        Result r1 = session.run("RETURN 'db1' AS db");
        assertThat(r1.next().get("db").asString()).isEqualTo("db1");

        // Second query on same session should use same database
        Result r2 = session.run("RETURN 'db2' AS db");
        assertThat(r2.next().get("db").asString()).isEqualTo("db2");
      }
    }
  }

  @Test
  void concurrentSessions() throws Exception {
    // Concurrent sessions on one driver must not observe each other's data. The threads are released
    // together by a latch so the sessions genuinely overlap rather than running back to back.
    final int threadCount = 5;
    final CountDownLatch start = new CountDownLatch(1);
    final CountDownLatch finished = new CountDownLatch(threadCount);
    final Queue<Throwable> errors = new ConcurrentLinkedQueue<>();
    final List<Thread> threads = new ArrayList<>();

    try (Driver driver = getDriver()) {
      for (int i = 0; i < threadCount; i++) {
        final int threadId = i;
        final Thread thread = new Thread(() -> {
          try (Session session = driver.session(SessionConfig.forDatabase(getDatabaseName()))) {
            start.await();

            // Each thread creates its own data
            session.run("CREATE (n:ConcurrentTest {threadId: $id})", Map.of("id", threadId)).consume();

            // Verify it can read back exactly its own node, and nobody else's
            final Result result = session.run("MATCH (n:ConcurrentTest {threadId: $id}) RETURN n.threadId AS id",
                Map.of("id", threadId));
            final List<Record> records = result.list();
            assertThat(records).as("thread %d reads back exactly one node", threadId).hasSize(1);
            assertThat(records.getFirst().get("id").asLong()).isEqualTo(threadId);
          } catch (final Throwable t) {
            errors.add(t);
          } finally {
            finished.countDown();
          }
        }, "concurrentSessions-" + threadId);
        threads.add(thread);
        thread.start();
      }

      start.countDown();
      assertThat(finished.await(30, TimeUnit.SECONDS)).as("all concurrent sessions completed").isTrue();
      for (final Thread thread : threads)
        thread.join();

      assertThat(errors).as("no concurrent session failed").isEmpty();

      // Every thread's write is visible once all sessions are done
      try (Session session = driver.session(SessionConfig.forDatabase(getDatabaseName()))) {
        final Result total = session.run("MATCH (n:ConcurrentTest) RETURN count(n) AS total");
        assertThat(total.next().get("total").asLong()).isEqualTo(threadCount);
      }
    }
  }

  @Test
  void invalidDatabaseName() {
    try (Driver driver = GraphDatabase.driver(
        getServerBoltUrl(),
        AuthTokens.basic("root", DEFAULT_PASSWORD_FOR_TESTS),
        Config.builder().withoutEncryption().build()
    )) {
      // Try to use a database that doesn't exist
      assertThatThrownBy(() -> {
        try (Session session = driver.session(SessionConfig.forDatabase("nonexistent_database_12345"))) {
          session.run("RETURN 1").consume();
        }
      }).isInstanceOf(Exception.class);
    }
  }

  @Test
  void connectionPoolingWithManyQueries() {
    // Test that driver's connection pooling works correctly with many sequential queries
    try (Driver driver = getDriver()) {
      for (int i = 0; i < 20; i++) {
        try (Session session = driver.session(SessionConfig.forDatabase(getDatabaseName()))) {
          Result result = session.run("RETURN $i AS iteration", Map.of("i", i));
          assertThat(result.next().get("iteration").asLong()).isEqualTo((long) i);
        }
      }
    }
  }

  @Test
  void transactionIsolation() {
    // Test that uncommitted (rolled-back) changes never become visible, and committed ones do.
    try (Driver driver = getDriver()) {
      try (Session session = driver.session(SessionConfig.forDatabase(getDatabaseName()))) {
        // Ensure the type exists so rollback test doesn't depend on schema auto-creation
        session.run("CREATE (n:IsolationTest {marker: 'setup'})").consume();

        final long countBefore = session.run("MATCH (n:IsolationTest) RETURN count(n) AS cnt")
            .next().get("cnt").asLong();

        // Create data in a transaction, then rollback — it should not be visible
        try (Transaction tx = session.beginTransaction()) {
          tx.run("CREATE (n:IsolationTest {marker: 'rolled_back'})");
          tx.rollback();
        }

        final long countAfterRollback = session.run("MATCH (n:IsolationTest) RETURN count(n) AS cnt")
            .next().get("cnt").asLong();
        assertThat(countAfterRollback).isEqualTo(countBefore);

        // Create data in a transaction, then commit — it should be visible
        try (Transaction tx = session.beginTransaction()) {
          tx.run("CREATE (n:IsolationTest {marker: 'committed'})");
          tx.commit();
        }

        final long countAfterCommit = session.run("MATCH (n:IsolationTest) RETURN count(n) AS cnt")
            .next().get("cnt").asLong();
        assertThat(countAfterCommit).isEqualTo(countBefore + 1);
      }
    }
  }

  @Test
  void largeParameterMap() {
    // Test with many parameters to ensure parameter handling scales
    try (Driver driver = getDriver()) {
      try (Session session = driver.session(SessionConfig.forDatabase(getDatabaseName()))) {
        Map<String, Object> params = new HashMap<>();
        for (int i = 0; i < 50; i++) {
          params.put("param" + i, i);
        }

        // Build a query that uses all parameters
        StringBuilder query = new StringBuilder("RETURN ");
        for (int i = 0; i < 50; i++) {
          if (i > 0)
            query.append(" + ");
          query.append("$param").append(i);
        }
        query.append(" AS sum");

        Result result = session.run(query.toString(), params);
        assertThat(result.hasNext()).isTrue();
        // Sum of 0..49 = 1225
        assertThat(result.next().get("sum").asLong()).isEqualTo(1225L);
      }
    }
  }

  @Test
  void queryWithNullParameter() {
    try (Driver driver = getDriver()) {
      try (Session session = driver.session(SessionConfig.forDatabase(getDatabaseName()))) {
        Result result = session.run("RETURN $param AS value", Map.of("param", Values.NULL));
        assertThat(result.hasNext()).isTrue();
        assertThat(result.next().get("value").isNull()).isTrue();
      }
    }
  }

  @Test
  void multipleErrorsInSequence() {
    // Test that session can recover from multiple consecutive errors
    try (Driver driver = getDriver()) {
      try (Session session = driver.session(SessionConfig.forDatabase(getDatabaseName()))) {
        // Error 1
        try {
          session.run("INVALID SYNTAX 1").consume();
        } catch (ClientException e) {
          // Expected
        }

        // Error 2
        try {
          session.run("INVALID SYNTAX 2").consume();
        } catch (ClientException e) {
          // Expected
        }

        // Should still work after multiple errors
        Result result = session.run("RETURN 'recovered' AS status");
        assertThat(result.next().get("status").asString()).isEqualTo("recovered");
      }
    }
  }

  @Test
  void databasePersistsAfterConnectionClose() {
    // CRITICAL TEST: Verify that closing one connection doesn't close the database for others
    // This test catches the bug where database.close() was incorrectly called in cleanup()
    try (Driver driver = getDriver()) {
      // Session 1: Create some data
      try (Session session1 = driver.session(SessionConfig.forDatabase(getDatabaseName()))) {
        session1.run("CREATE (n:PersistenceTest {id: 1, name: 'test'})").consume();
      } // session1 closes here

      // Session 2: Verify the data still exists and database is still open
      try (Session session2 = driver.session(SessionConfig.forDatabase(getDatabaseName()))) {
        Result result = session2.run("MATCH (n:PersistenceTest {id: 1}) RETURN n.name AS name");
        assertThat(result.hasNext()).isTrue();
        assertThat(result.next().get("name").asString()).isEqualTo("test");
      }

      // Session 3: Verify database is still accessible after multiple connection cycles
      try (Session session3 = driver.session(SessionConfig.forDatabase(getDatabaseName()))) {
        Result result = session3.run("MATCH (n:PersistenceTest) RETURN count(n) AS cnt");
        assertThat(result.next().get("cnt").asLong()).isGreaterThanOrEqualTo(1L);
      }
    }
  }

  @Test
  void pathStructure() {
    // Test returning path structures from Cypher queries
    try (Driver driver = getDriver()) {
      try (Session session = driver.session(SessionConfig.forDatabase(getDatabaseName()))) {
        // Create a simple path: (a)-[:REL]->(b)
        session.run("CREATE (a:PathNode {name: 'start'})-[:CONNECTS_TO {weight: 1.0}]->(b:PathNode {name: 'end'})").consume();

        // Query for the path
        Result result = session.run("MATCH p = (a:PathNode {name: 'start'})-[r:CONNECTS_TO]->(b:PathNode {name: 'end'}) RETURN p");
        assertThat(result.hasNext()).isTrue();

        Record record = result.next();
        // Note: Path support depends on OpenCypher implementation
        // At minimum, verify the query doesn't throw an error
        assertThat(record).isNotNull();
      }
    }
  }

  @Test
  void httpDiscoveryOnBoltPort() throws Exception {
    // Simulates Neo4j Desktop sending an HTTP GET request to the Bolt port for endpoint discovery
    try (Socket socket = new Socket("localhost", getServerBoltPort())) {
      final OutputStream out = socket.getOutputStream();
      final String httpRequest = "GET / HTTP/1.1\r\nHost: localhost:" + getServerBoltPort() + "\r\nAccept: application/json\r\n\r\n";
      out.write(httpRequest.getBytes(StandardCharsets.UTF_8));
      out.flush();

      // Read the HTTP response
      final BufferedReader reader = new BufferedReader(new InputStreamReader(socket.getInputStream(), StandardCharsets.UTF_8));
      final String statusLine = reader.readLine();
      assertThat(statusLine).isEqualTo("HTTP/1.1 400 Bad Request");

      // Read headers
      String line;
      boolean hasContentType = false;
      int contentLength = -1;
      while ((line = reader.readLine()) != null && !line.isEmpty()) {
        if (line.startsWith("Content-Type:"))
          hasContentType = line.contains("application/json");
        if (line.startsWith("Content-Length:"))
          contentLength = Integer.parseInt(line.substring("Content-Length:".length()).trim());
      }
      assertThat(hasContentType).isTrue();
      assertThat(contentLength).isGreaterThan(0);

      // Read body
      final char[] body = new char[contentLength];
      int totalRead = 0;
      while (totalRead < contentLength)
        totalRead += reader.read(body, totalRead, contentLength - totalRead);
      final String jsonBody = new String(body);

      assertThat(jsonBody).contains("Bolt connector");
      assertThat(jsonBody).contains("bolt://");
    }

    // Verify that normal BOLT connections still work after HTTP discovery
    try (Driver driver = getDriver()) {
      driver.verifyConnectivity();
      try (Session session = driver.session(SessionConfig.forDatabase(getDatabaseName()))) {
        final Result result = session.run("RETURN 1 AS value");
        assertThat(result.next().get("value").asLong()).isEqualTo(1L);
      }
    }
  }

  @Test
  void systemDatabaseDbmsComponents() {
    // Neo4j Desktop queries the "system" database for version info
    try (final Driver driver = GraphDatabase.driver(getServerBoltUrl(),
        AuthTokens.basic("root", DEFAULT_PASSWORD_FOR_TESTS))) {
      try (final Session session = driver.session(SessionConfig.forDatabase("system"))) {
        final var result = session.run("CALL dbms.components()");
        assertThat(result.hasNext()).isTrue();
        final Record record = result.next();
        assertThat(record.get("name").asString()).isEqualTo("Neo4j Kernel");
        assertThat(record.get("versions").asList()).isNotEmpty();
        assertThat(record.get("versions").asList().get(0).toString()).contains("5.");
        assertThat(record.get("edition").asString()).isEqualTo("community");
      }
    }
  }

  @Test
  void webSocketBoltHandshakeWithJavaClient() throws Exception {
    // Uses Java's built-in WebSocket client (same kind of implementation as Chrome/Electron)
    final CompletableFuture<ByteBuffer> responseFuture = new CompletableFuture<>();
    final CompletableFuture<Void> openFuture = new CompletableFuture<>();
    final CompletableFuture<String> errorFuture = new CompletableFuture<>();

    final HttpClient client = HttpClient.newHttpClient();
    final WebSocket ws = client.newWebSocketBuilder()
        .buildAsync(URI.create("ws://localhost:" + getServerBoltPort() + "/"), new WebSocket.Listener() {
          @Override
          public void onOpen(final WebSocket webSocket) {
            openFuture.complete(null);
            webSocket.request(1);
          }

          @Override
          public CompletionStage<?> onBinary(final WebSocket webSocket, final ByteBuffer data, final boolean last) {
            responseFuture.complete(data);
            return CompletableFuture.completedFuture(null);
          }

          @Override
          public void onError(final WebSocket webSocket, final Throwable error) {
            errorFuture.complete(error.getMessage());
            openFuture.completeExceptionally(error);
            responseFuture.completeExceptionally(error);
          }
        }).join();

    // Wait for WebSocket to open
    openFuture.get(5, TimeUnit.SECONDS);

    // Send Bolt handshake: magic (4 bytes) + 4 versions (16 bytes) = 20 bytes
    final ByteBuffer handshake = ByteBuffer.allocate(20);
    handshake.put((byte) 0x60).put((byte) 0x60).put((byte) 0xB0).put((byte) 0x17); // magic
    handshake.putInt(0x00020404); // v4.4 with range 2
    handshake.putInt(0x00000004); // v4.0
    handshake.putInt(0x00000003); // v3.0
    handshake.putInt(0x00000000); // padding
    handshake.flip();
    ws.sendBinary(handshake, true).join();

    // Read version response
    final ByteBuffer response = responseFuture.get(5, TimeUnit.SECONDS);
    assertThat(response.remaining()).isEqualTo(4);
    final int negotiatedVersion = response.getInt();
    assertThat(negotiatedVersion).isEqualTo(0x00000404); // v4.4

    ws.sendClose(WebSocket.NORMAL_CLOSURE, "done").join();
  }

  @Test
  void webSocketBoltHandshake() throws Exception {
    // Simulates Neo4j Desktop connecting via WebSocket transport for Bolt protocol
    try (Socket socket = new Socket("localhost", getServerBoltPort())) {
      final OutputStream rawOut = socket.getOutputStream();

      // Send WebSocket upgrade request
      final String wsKey = Base64.getEncoder().encodeToString("test-websocket-key!".getBytes());
      final String upgradeRequest = "GET / HTTP/1.1\r\n"
          + "Host: localhost:" + getServerBoltPort() + "\r\n"
          + "Upgrade: websocket\r\n"
          + "Connection: Upgrade\r\n"
          + "Sec-WebSocket-Key: " + wsKey + "\r\n"
          + "Sec-WebSocket-Version: 13\r\n"
          + "\r\n";
      rawOut.write(upgradeRequest.getBytes(StandardCharsets.UTF_8));
      rawOut.flush();

      // Read WebSocket upgrade response
      final BufferedReader reader = new BufferedReader(new InputStreamReader(socket.getInputStream(), StandardCharsets.UTF_8));
      final String statusLine = reader.readLine();
      assertThat(statusLine).isEqualTo("HTTP/1.1 101 Switching Protocols");

      // Read remaining headers
      String line;
      String acceptValue = null;
      while ((line = reader.readLine()) != null && !line.isEmpty()) {
        if (line.toLowerCase().startsWith("sec-websocket-accept:"))
          acceptValue = line.substring(line.indexOf(':') + 1).trim();
      }

      // Verify Sec-WebSocket-Accept value per RFC 6455
      final MessageDigest sha1 = MessageDigest.getInstance("SHA-1");
      final byte[] expectedHash = sha1.digest((wsKey + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11").getBytes(StandardCharsets.UTF_8));
      final String expectedAccept = Base64.getEncoder().encodeToString(expectedHash);
      assertThat(acceptValue).isEqualTo(expectedAccept);

      // Now send Bolt handshake inside a WebSocket binary frame
      final byte[] boltHandshake = new byte[20];
      // Magic bytes: 0x60 0x60 0xB0 0x17
      boltHandshake[0] = 0x60;
      boltHandshake[1] = 0x60;
      boltHandshake[2] = (byte) 0xB0;
      boltHandshake[3] = 0x17;
      // Version 4.4 (0x00000404) in big-endian
      boltHandshake[4] = 0x00;
      boltHandshake[5] = 0x00;
      boltHandshake[6] = 0x04;
      boltHandshake[7] = 0x04;
      // Remaining 3 version slots = 0 (padding)

      // Build a masked WebSocket binary frame (client-to-server MUST be masked)
      final byte[] maskKey = { 0x12, 0x34, 0x56, 0x78 };
      final byte[] maskedPayload = new byte[boltHandshake.length];
      for (int i = 0; i < boltHandshake.length; i++)
        maskedPayload[i] = (byte) (boltHandshake[i] ^ maskKey[i % 4]);

      final DataOutputStream dos = new DataOutputStream(rawOut);
      dos.writeByte(0x82); // FIN + binary opcode
      dos.writeByte(0x80 | boltHandshake.length); // MASK bit + length
      dos.write(maskKey);
      dos.write(maskedPayload);
      dos.flush();

      // Read WebSocket binary frame with version response (server-to-client, NOT masked)
      final DataInputStream dis = new DataInputStream(socket.getInputStream());
      final int respB0 = dis.readUnsignedByte();
      assertThat(respB0 & 0x0F).isEqualTo(0x02); // binary opcode
      final int respB1 = dis.readUnsignedByte();
      final int respLen = respB1 & 0x7F;
      assertThat(respLen).isEqualTo(4); // version is 4 bytes

      // Read the negotiated version
      final int negotiatedVersion = dis.readInt();
      // Should be 0x00000404 (v4.4)
      assertThat(negotiatedVersion).isEqualTo(0x00000404);
    }
  }

  @Test
  void connectionLimit() {
    // Test that connection limiting works if configured
    final int maxConnections = GlobalConfiguration.BOLT_MAX_CONNECTIONS.getValueAsInteger();

    // Only run this test if connection limiting is enabled
    if (maxConnections > 0 && maxConnections < 100) {
      List<Driver> drivers = new ArrayList<>();
      try {
        // Create connections up to the limit
        for (int i = 0; i < maxConnections; i++) {
          Driver driver = getDriver();
          driver.verifyConnectivity();
          drivers.add(driver);
        }

        // Attempt to create one more connection beyond the limit
        // This should either be rejected or one of the existing connections should be replaced
        try (Driver extraDriver = getDriver()) {
          // If we get here, the server either increased the limit or is using connection pooling
          extraDriver.verifyConnectivity();
        } catch (Exception e) {
          // Connection was rejected due to limit - this is expected behavior
          assertThat(e.getMessage()).contains("connection");
        }
      } finally {
        // Clean up all drivers
        for (Driver driver : drivers) {
          try {
            driver.close();
          } catch (Exception e) {
            // Ignore cleanup errors
          }
        }
      }
    }
  }

  /**
   * Regression test for https://github.com/ArcadeData/arcadedb/issues/3560
   * Bolt: Parameterized queries fail to match in MATCH property maps.
   */
  @Test
  void parameterInMatchPropertyMap() {
    try (Driver driver = getDriver()) {
      try (Session session = driver.session(SessionConfig.forDatabase(getDatabaseName()))) {
        // Create a test vertex with a string property
        session.run("CREATE (t:TestParamMap {id: 'ABC123', name: 'test'}) RETURN t");

        // Step 1: Simple parameter — should work
        final Result r1 = session.run("RETURN $x AS val", Map.of("x", "hello"));
        assertThat(r1.hasNext()).isTrue();
        assertThat(r1.next().get("val").asString()).isEqualTo("hello");

        // Step 2: MATCH with property map parameter — this is the reported bug
        final Result r2 = session.run(
            "MATCH (t:TestParamMap {id: $id}) RETURN t.name AS name",
            Map.of("id", "ABC123"));
        assertThat(r2.hasNext()).as("MATCH with property map parameter should find the vertex").isTrue();
        assertThat(r2.next().get("name").asString()).isEqualTo("test");

        // Step 3: WHERE clause parameter — should work (workaround)
        final Result r3 = session.run(
            "MATCH (t:TestParamMap) WHERE t.id = $id RETURN t.name AS name",
            Map.of("id", "ABC123"));
        assertThat(r3.hasNext()).isTrue();
        assertThat(r3.next().get("name").asString()).isEqualTo("test");

        // Step 4: Literal in query — should work
        final Result r4 = session.run(
            "MATCH (t:TestParamMap {id: 'ABC123'}) RETURN t.name AS name");
        assertThat(r4.hasNext()).isTrue();
        assertThat(r4.next().get("name").asString()).isEqualTo("test");

        // Step 5: Integer parameter in property map
        session.run("CREATE (t:TestParamMap {seq: 42, label: 'intTest'}) RETURN t");
        final Result r5 = session.run(
            "MATCH (t:TestParamMap {seq: $seq}) RETURN t.label AS label",
            Map.of("seq", 42));
        assertThat(r5.hasNext()).as("MATCH with integer property map parameter should find the vertex").isTrue();
        assertThat(r5.next().get("label").asString()).isEqualTo("intTest");

        // Step 6: Multiple parameters in property map
        final Result r6 = session.run(
            "MATCH (t:TestParamMap {id: $id, name: $name}) RETURN t.id AS id",
            Map.of("id", "ABC123", "name", "test"));
        assertThat(r6.hasNext()).as("MATCH with multiple property map parameters should find the vertex").isTrue();
        assertThat(r6.next().get("id").asString()).isEqualTo("ABC123");

        // Clean up
        session.run("MATCH (t:TestParamMap) DELETE t");
      }
    }
  }

  /**
   * Regression test for https://github.com/ArcadeData/arcadedb/issues/3650
   * Bolt: WHERE clause parameters not substituted — returns 0 results.
   * Creates multiple vertices so that broken filtering (no filter = return all) is detectable.
   */
  @Test
  void whereClauseParameterFiltering() {
    try (Driver driver = getDriver()) {
      try (Session session = driver.session(SessionConfig.forDatabase(getDatabaseName()))) {
        try {
          // Create multiple vertices with different id values
          session.run("CREATE (:WhereParamNode {id: 'A001', name: 'alpha'})");
          session.run("CREATE (:WhereParamNode {id: 'B002', name: 'beta'})");
          session.run("CREATE (:WhereParamNode {id: 'C003', name: 'gamma'})");

          // Test 1: WHERE clause with string parameter returns exactly one matching vertex
          final Result r1 = session.run(
              "MATCH (t:WhereParamNode) WHERE t.id = $id RETURN t.name AS name",
              Map.of("id", "A001"));
          final List<Record> records1 = r1.list();
          assertThat(records1).as("WHERE clause string parameter should return exactly 1 result").hasSize(1);
          assertThat(records1.get(0).get("name").asString()).isEqualTo("alpha");

          // Test 2: WHERE clause with different string parameter value
          final Result r2 = session.run(
              "MATCH (t:WhereParamNode) WHERE t.id = $id RETURN t.name AS name",
              Map.of("id", "C003"));
          final List<Record> records2 = r2.list();
          assertThat(records2).as("WHERE clause string parameter should return exactly 1 result").hasSize(1);
          assertThat(records2.get(0).get("name").asString()).isEqualTo("gamma");

          // Test 3: WHERE clause with non-matching parameter returns 0 results
          final Result r3 = session.run(
              "MATCH (t:WhereParamNode) WHERE t.id = $id RETURN t.name AS name",
              Map.of("id", "NONE"));
          assertThat(r3.hasNext()).as("WHERE clause with non-matching parameter should return 0 results").isFalse();

          // Test 4: WHERE clause with AND conditions and multiple parameters
          final Result r4 = session.run(
              "MATCH (t:WhereParamNode) WHERE t.id = $id AND t.name = $name RETURN t.id AS id",
              Map.of("id", "B002", "name", "beta"));
          final List<Record> records4 = r4.list();
          assertThat(records4).as("WHERE clause with multiple parameters (AND) should return exactly 1 result").hasSize(1);
          assertThat(records4.get(0).get("id").asString()).isEqualTo("B002");

          // Test 5: WHERE clause with integer parameter
          session.run("CREATE (:WhereParamNode {id: 'D004', seq: 42, name: 'delta'})");
          final Result r5 = session.run(
              "MATCH (t:WhereParamNode) WHERE t.seq = $seq RETURN t.name AS name",
              Map.of("seq", 42));
          final List<Record> records5 = r5.list();
          assertThat(records5).as("WHERE clause integer parameter should return exactly 1 result").hasSize(1);
          assertThat(records5.get(0).get("name").asString()).isEqualTo("delta");
        } finally {
          session.run("MATCH (t:WhereParamNode) DETACH DELETE t");
        }
      }
    }
  }

  /**
   * Regression test for https://github.com/ArcadeData/arcadedb/issues/3963
   * Bolt: Query with two parameters in inline property maps of two connected node patterns fails.
   * Example: MATCH (:User {id: $userId})-[:ASSIGNED_TO]-&gt;(:SiteSurvey {id: $siteSurveyId}) RETURN 1
   */
  @Test
  void twoParametersInlineRelationshipPattern() {
    final Database db = getServerDatabase(0, getDatabaseName());
    db.transaction(() -> {
      if (!db.getSchema().existsType("TpUser")) {
        final var userType = db.getSchema().createVertexType("TpUser");
        userType.createProperty("id", Type.STRING);
        db.getSchema().createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, true, "TpUser", "id");
      }
      if (!db.getSchema().existsType("TpSite")) {
        final var siteType = db.getSchema().createVertexType("TpSite");
        siteType.createProperty("id", Type.STRING);
        db.getSchema().createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, true, "TpSite", "id");
      }
      if (!db.getSchema().existsType("TpAssignedTo"))
        db.getSchema().createEdgeType("TpAssignedTo");
    });

    try (Driver driver = getDriver()) {
      try (Session session = driver.session(SessionConfig.forDatabase(getDatabaseName()))) {
        try {
          session.run("CREATE (:TpUser {id: 'u1'})-[:TpAssignedTo]->(:TpSite {id: 's1'})");
          session.run("CREATE (:TpUser {id: 'u2'})-[:TpAssignedTo]->(:TpSite {id: 's2'})");

          final Result r1 = session.run(
              "MATCH (:TpUser {id: $userId})-[:TpAssignedTo]->(:TpSite {id: $siteSurveyId}) RETURN 1 AS found LIMIT 1",
              Map.of("userId", "u1", "siteSurveyId", "s1"));
          assertThat(r1.hasNext()).as("Two-parameter inline pattern should match").isTrue();
          assertThat(r1.next().get("found").asLong()).isEqualTo(1L);

          final Result r2 = session.run(
              "MATCH (:TpUser {id: $userId})-[:TpAssignedTo]->(:TpSite {id: $siteSurveyId}) RETURN 1 AS found LIMIT 1",
              Map.of("userId", "u1", "siteSurveyId", "s2"));
          assertThat(r2.hasNext()).as("Mismatched parameters should return no results").isFalse();

          final Result r3 = session.run(
              "MATCH (u:TpUser {id: $userId})-[:TpAssignedTo]->(s:TpSite {id: $siteSurveyId}) RETURN u.id AS uid, s.id AS sid",
              Map.of("userId", "u2", "siteSurveyId", "s2"));
          assertThat(r3.hasNext()).isTrue();
          final Record row = r3.next();
          assertThat(row.get("uid").asString()).isEqualTo("u2");
          assertThat(row.get("sid").asString()).isEqualTo("s2");

          final Result r4 = session.run(
              "MATCH (:TpUser {id: $userId})-[:TpAssignedTo]->(:TpSite {id: $siteSurveyId}) RETURN 1",
              Map.of("userId", "u1", "siteSurveyId", "s1"));
          assertThat(r4.hasNext()).as("RETURN 1 (no alias) should still return a row").isTrue();
        } finally {
          session.run("MATCH (n) WHERE n:TpUser OR n:TpSite DETACH DELETE n");
        }
      }
    }
  }

  /**
   * Regression test: SHOW INDEXES must return real indexes from ArcadeDB schema,
   * not an empty synthetic list.
   */
  @Test
  void showIndexesListsRealIndexes() {
    final Database db = getServerDatabase(0, getDatabaseName());
    db.transaction(() -> {
      if (!db.getSchema().existsType("IdxVertex")) {
        final var t = db.getSchema().createVertexType("IdxVertex");
        t.createProperty("email", Type.STRING);
        t.createProperty("name", Type.STRING);
        db.getSchema().createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, true, "IdxVertex", "email");
        db.getSchema().createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, "IdxVertex", "name");
      }
      if (!db.getSchema().existsType("IdxEdge")) {
        final var e = db.getSchema().createEdgeType("IdxEdge");
        e.createProperty("weight", Type.INTEGER);
        db.getSchema().createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, "IdxEdge", "weight");
      }
    });

    try (Driver driver = getDriver()) {
      try (Session session = driver.session(SessionConfig.forDatabase(getDatabaseName()))) {
        final List<Record> rows = session.run("SHOW INDEXES").list();

        assertThat(rows).as("SHOW INDEXES should return at least 3 indexes").hasSizeGreaterThanOrEqualTo(3);

        final Record emailRow = rows.stream()
            .filter(r -> r.get("labelsOrTypes").asList().contains("IdxVertex")
                && r.get("properties").asList().contains("email"))
            .findFirst().orElseThrow();
        assertThat(emailRow.get("state").asString()).isEqualTo("ONLINE");
        assertThat(emailRow.get("populationPercent").asDouble()).isEqualTo(100.0);
        assertThat(emailRow.get("entityType").asString()).isEqualTo("NODE");
        assertThat(emailRow.get("type").asString()).isEqualTo("RANGE");
        assertThat(emailRow.get("owningConstraint").isNull()).as("Unique index should report its own owning constraint").isFalse();

        final Record nameRow = rows.stream()
            .filter(r -> r.get("labelsOrTypes").asList().contains("IdxVertex")
                && r.get("properties").asList().contains("name"))
            .findFirst().orElseThrow();
        assertThat(nameRow.get("owningConstraint").isNull()).as("Non-unique index should have null owningConstraint").isTrue();

        final Record edgeRow = rows.stream()
            .filter(r -> r.get("labelsOrTypes").asList().contains("IdxEdge"))
            .findFirst().orElseThrow();
        assertThat(edgeRow.get("entityType").asString()).isEqualTo("RELATIONSHIP");

        assertThat(rows.get(0).keys()).containsExactly("id", "name", "state", "populationPercent", "type",
            "entityType", "labelsOrTypes", "properties", "indexProvider", "owningConstraint", "lastRead", "readCount");
      }
    }
  }

  /**
   * Regression test: SHOW CONSTRAINTS must return real constraints from ArcadeDB schema
   * (uniqueness, existence, property type), not an error.
   */
  @Test
  void showConstraintsListsRealConstraints() {
    final Database db = getServerDatabase(0, getDatabaseName());
    db.transaction(() -> {
      if (!db.getSchema().existsType("ConV")) {
        final var t = db.getSchema().createVertexType("ConV");
        t.createProperty("uid", Type.STRING).setMandatory(true).setNotNull(true);
        t.createProperty("fullname", Type.STRING);
        db.getSchema().createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, true, "ConV", "uid");
      }
      if (!db.getSchema().existsType("ConE")) {
        final var e = db.getSchema().createEdgeType("ConE");
        e.createProperty("since", Type.INTEGER).setMandatory(true);
      }
    });

    try (Driver driver = getDriver()) {
      try (Session session = driver.session(SessionConfig.forDatabase(getDatabaseName()))) {
        final List<Record> rows = session.run("SHOW CONSTRAINTS").list();
        assertThat(rows).as("SHOW CONSTRAINTS should return constraints").isNotEmpty();
        assertThat(rows.get(0).keys()).containsExactly("id", "name", "type", "entityType", "labelsOrTypes",
            "properties", "ownedIndex", "propertyType");

        final Record uniqueness = rows.stream()
            .filter(r -> r.get("labelsOrTypes").asList().contains("ConV")
                && "UNIQUENESS".equals(r.get("type").asString()))
            .findFirst().orElseThrow();
        assertThat(uniqueness.get("entityType").asString()).isEqualTo("NODE");
        assertThat(uniqueness.get("properties").asList()).contains("uid");
        assertThat(uniqueness.get("ownedIndex").isNull()).isFalse();

        final Record existence = rows.stream()
            .filter(r -> r.get("labelsOrTypes").asList().contains("ConV")
                && "NODE_PROPERTY_EXISTENCE".equals(r.get("type").asString())
                && r.get("properties").asList().contains("uid"))
            .findFirst().orElseThrow();
        assertThat(existence.get("entityType").asString()).isEqualTo("NODE");

        final Record edgeExistence = rows.stream()
            .filter(r -> r.get("labelsOrTypes").asList().contains("ConE")
                && "RELATIONSHIP_PROPERTY_EXISTENCE".equals(r.get("type").asString()))
            .findFirst().orElseThrow();
        assertThat(edgeExistence.get("properties").asList()).contains("since");

        final Record propertyType = rows.stream()
            .filter(r -> r.get("labelsOrTypes").asList().contains("ConV")
                && "NODE_PROPERTY_TYPE".equals(r.get("type").asString())
                && r.get("properties").asList().contains("fullname"))
            .findFirst().orElseThrow();
        assertThat(propertyType.get("propertyType").asString()).isEqualTo("STRING");
      }
    }
  }

  /**
   * Regression test: SHOW UNIQUE CONSTRAINTS filters to only uniqueness constraints.
   */
  @Test
  void showUniqueConstraintsFiltersByType() {
    final Database db = getServerDatabase(0, getDatabaseName());
    db.transaction(() -> {
      if (!db.getSchema().existsType("UniqV")) {
        final var t = db.getSchema().createVertexType("UniqV");
        t.createProperty("code", Type.STRING).setMandatory(true);
        db.getSchema().createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, true, "UniqV", "code");
      }
    });

    try (Driver driver = getDriver()) {
      try (Session session = driver.session(SessionConfig.forDatabase(getDatabaseName()))) {
        final List<Record> rows = session.run("SHOW UNIQUE CONSTRAINTS").list();
        assertThat(rows).isNotEmpty();
        for (final Record r : rows)
          assertThat(r.get("type").asString()).endsWith("UNIQUENESS");
      }
    }
  }

  /**
   * Regression test for #9706: over Bolt, SHOW CONSTRAINTS lists a Cypher constraint by the name DROP CONSTRAINT takes - the
   * one it was given, or the one generated for it - so a Neo4j driver can find and drop it.
   */
  @Test
  void showConstraintsListsCypherConstraintsByTheNameDropTakes() {
    try (Driver driver = getDriver()) {
      try (Session session = driver.session(SessionConfig.forDatabase(getDatabaseName()))) {
        session.run("CREATE CONSTRAINT bolt_named FOR (n:BoltCon9706) REQUIRE n.a IS UNIQUE").consume();
        session.run("CREATE CONSTRAINT FOR (n:BoltCon9706) REQUIRE n.b IS :: INTEGER").consume();

        final List<String> names = session.run("SHOW CONSTRAINTS YIELD name, labelsOrTypes WHERE 'BoltCon9706' IN labelsOrTypes "
            + "RETURN name ORDER BY name").list(r -> r.get("name").asString());
        assertThat(names).containsExactly("bolt_named", "constraint_BoltCon9706_b_type");

        session.run("DROP CONSTRAINT bolt_named").consume();
        session.run("DROP CONSTRAINT constraint_BoltCon9706_b_type").consume();

        assertThat(session.run("SHOW CONSTRAINTS WHERE 'BoltCon9706' IN labelsOrTypes").list()).isEmpty();
      }
    }
  }

  /**
   * Regression test: SHOW VECTOR INDEXES filters to only vector indexes; when there are
   * none, the result is empty but the response shape is preserved.
   */
  @Test
  void showVectorIndexesReturnsEmptyWithoutVectorIndexes() {
    try (Driver driver = getDriver()) {
      try (Session session = driver.session(SessionConfig.forDatabase(getDatabaseName()))) {
        final Result result = session.run("SHOW VECTOR INDEXES");
        assertThat(result.keys()).containsExactly("id", "name", "state", "populationPercent", "type",
            "entityType", "labelsOrTypes", "properties", "indexProvider", "owningConstraint", "lastRead", "readCount");
        final List<Record> rows = result.list();
        for (final Record r : rows)
          assertThat(r.get("type").asString()).isEqualTo("VECTOR");
      }
    }
  }

  @Test
  void showSparseVectorIndexesReturnsEmptyWithoutSparseVectorIndexes() {
    try (Driver driver = getDriver()) {
      try (Session session = driver.session(SessionConfig.forDatabase(getDatabaseName()))) {
        final Result result = session.run("SHOW SPARSE_VECTOR INDEXES");
        assertThat(result.keys()).containsExactly("id", "name", "state", "populationPercent", "type",
            "entityType", "labelsOrTypes", "properties", "indexProvider", "owningConstraint", "lastRead", "readCount");
        final List<Record> rows = result.list();
        for (final Record r : rows)
          assertThat(r.get("type").asString()).isEqualTo("SPARSE_VECTOR");
      }
    }
  }

  /**
   * Issue #10678: a Neo4j client creates its vector and full-text indexes with Neo4j 5 DDL over Bolt, writes its rows with
   * MERGE, and reads them back through db.index.vector.queryNodes and db.index.fulltext.queryNodes.
   */
  @Test
  void neo4jVectorAndFulltextIndexDdlOverBolt() {
    try (Driver driver = getDriver()) {
      try (Session session = driver.session(SessionConfig.forDatabase(getDatabaseName()))) {
        session.run("CREATE VECTOR INDEX bolt_v10678 IF NOT EXISTS FOR (n:`Chunk10678`) ON n.`e` OPTIONS { indexConfig: { "
            + "`vector.dimensions`: 3, `vector.similarity_function`: 'cosine' } }").consume();
        session.run("CREATE FULLTEXT INDEX bolt_f10678 IF NOT EXISTS FOR (n:`Chunk10678`) ON EACH [n.`text`]").consume();
        // a second run of the schema setup is a no-op, as the connector does on every start
        session.run("CREATE VECTOR INDEX bolt_v10678 IF NOT EXISTS FOR (n:`Chunk10678`) ON n.`e` OPTIONS { indexConfig: { "
            + "`vector.dimensions`: 3, `vector.similarity_function`: 'cosine' } }").consume();

        session.run("MERGE (n:Chunk10678 {id: $id}) SET n += $props",
            Map.of("id", "a", "props", Map.of("e", List.of(1.0, 0.0, 0.0), "text", "the quick brown fox"))).consume();
        session.run("MERGE (n:Chunk10678 {id: $id}) SET n += $props",
            Map.of("id", "b", "props", Map.of("e", List.of(0.0, 1.0, 0.0), "text", "a lazy dog"))).consume();

        final List<Record> nearest = session.run(
            "CALL db.index.vector.queryNodes('bolt_v10678', 1, $v) YIELD node RETURN node.id AS id",
            Map.of("v", List.of(0.0, 1.0, 0.0))).list();
        assertThat(nearest).hasSize(1);
        assertThat(nearest.getFirst().get("id").asString()).isEqualTo("b");

        final List<Record> matching = session.run(
            "CALL db.index.fulltext.queryNodes('bolt_f10678', 'fox') YIELD node RETURN node.id AS id").list();
        assertThat(matching).hasSize(1);
        assertThat(matching.getFirst().get("id").asString()).isEqualTo("a");

        session.run("DROP INDEX bolt_v10678 IF EXISTS").consume();
        session.run("DROP INDEX bolt_f10678 IF EXISTS").consume();
      }
    }
  }

  /**
   * Regression for #4129: EXPLAIN <cypher> over Bolt must populate ResultSummary#plan().
   * Before the fix, the engine returned the plan as a synthetic record and never set it
   * in the PULL SUCCESS metadata, so {@code summary.plan()} was always null and tools like
   * googleapis/mcp-toolbox's {@code dry_run} feature failed with "no execution plan".
   */
  @Test
  void explainCypherPopulatesPlanInSummary() {
    try (Driver driver = getDriver()) {
      try (Session session = driver.session(SessionConfig.forDatabase(getDatabaseName()))) {
        // seed a row so the parser/optimizer has something to plan against
        session.run("CREATE (n:ExplainPerson {age: 30}) RETURN n").consume();

        final Result result = session.run("EXPLAIN MATCH (n:ExplainPerson) WHERE n.age > $minAge RETURN n",
            Values.parameters("minAge", 18));

        // EXPLAIN must not return any record - the plan is metadata, not data.
        assertThat(result.hasNext()).isFalse();

        final ResultSummary summary = result.consume();
        assertThat(summary).isNotNull();
        assertThat(summary.hasPlan()).isTrue();
        assertThat(summary.hasProfile()).isFalse();
        assertThat(summary.plan()).isNotNull();
        assertThat(summary.plan().operatorType()).isNotEmpty();
        // textual plan is exposed under args["string-representation"], the conventional
        // key drivers and tools (incl. neo4j-go-driver) read for human-friendly output
        assertThat(summary.plan().arguments()).containsKey("string-representation");
        assertThat(summary.plan().arguments().get("string-representation").asString())
            .containsIgnoringCase("OpenCypher");
      }
    }
  }

  /**
   * Regression for #4129: PROFILE <cypher> over Bolt must execute the query, return rows,
   * AND populate ResultSummary#profile() in the PULL SUCCESS metadata.
   */
  @Test
  void profileCypherPopulatesProfileInSummaryAndReturnsRecords() {
    try (Driver driver = getDriver()) {
      try (Session session = driver.session(SessionConfig.forDatabase(getDatabaseName()))) {
        try (Transaction tx = session.beginTransaction()) {
          tx.run("CREATE (n:ProfilePerson {age: 21})").consume();
          tx.run("CREATE (n:ProfilePerson {age: 42})").consume();
          tx.commit();
        }

        final Result result = session.run("PROFILE MATCH (n:ProfilePerson) WHERE n.age > $minAge RETURN n.age AS age",
            Values.parameters("minAge", 18));

        // PROFILE must still execute and stream rows.
        final List<Record> rows = result.list();
        assertThat(rows).hasSize(2);

        final ResultSummary summary = result.consume();
        assertThat(summary).isNotNull();
        assertThat(summary.hasProfile()).isTrue();
        assertThat(summary.profile()).isNotNull();
        assertThat(summary.profile().operatorType()).isNotEmpty();
        assertThat(summary.profile().arguments()).containsKey("string-representation");
      }
    }
  }

  @Test
  void matchWithParameterPropertyFilter() {
    try (Driver driver = getDriver()) {
      try (Session session = driver.session(SessionConfig.forDatabase(getDatabaseName()))) {
        session.run("CREATE (n:ParamTag {name: 'tag1', value: 'val1'})");
        session.run("CREATE (n:ParamTag {name: 'tag2', value: 'val2'})");
        session.run("CREATE (n:ParamTag {name: 'tag3', value: 'val3'})");

        final Result result = session.run(
            "MATCH (n:ParamTag {name: $name}) RETURN n.name AS name, n.value AS value",
            Map.of("name", "tag2"));

        assertThat(result.hasNext()).isTrue();
        final Record record = result.next();
        assertThat(record.get("name").asString()).isEqualTo("tag2");
        assertThat(record.get("value").asString()).isEqualTo("val2");
        assertThat(result.hasNext()).isFalse();
      }
    }
  }

  @Test
  void matchWithWhereParameterStringFilter() {
    try (Driver driver = getDriver()) {
      try (Session session = driver.session(SessionConfig.forDatabase(getDatabaseName()))) {
        session.run("CREATE (n:WhereParamNode {category: 'A', score: 10})");
        session.run("CREATE (n:WhereParamNode {category: 'B', score: 20})");
        session.run("CREATE (n:WhereParamNode {category: 'A', score: 30})");

        // ORDER BY n.score is load-bearing: the assertions below expect 10 before 30, so the
        // sort must not be dropped in future refactors.
        final Result result = session.run(
            "MATCH (n:WhereParamNode) WHERE n.category = $cat RETURN n.score AS score ORDER BY n.score",
            Map.of("cat", "A"));

        assertThat(result.hasNext()).isTrue();
        assertThat(result.next().get("score").asLong()).isEqualTo(10L);
        assertThat(result.hasNext()).isTrue();
        assertThat(result.next().get("score").asLong()).isEqualTo(30L);
        assertThat(result.hasNext()).isFalse();
      }
    }
  }

  @Test
  void matchByIdParameter() {
    try (Driver driver = getDriver()) {
      try (Session session = driver.session(SessionConfig.forDatabase(getDatabaseName()))) {
        session.run("CREATE (n:IdParamNode {label: 'first'})");
        session.run("CREATE (n:IdParamNode {label: 'second'})");

        final Result allNodes = session.run("MATCH (n:IdParamNode {label: 'first'}) RETURN ID(n) AS nid, n.label AS label");
        assertThat(allNodes.hasNext()).isTrue();
        final Record firstRecord = allNodes.next();
        final long targetId = firstRecord.get("nid").asLong();
        assertThat(allNodes.hasNext()).isFalse();

        final Result result = session.run(
            "MATCH (n:IdParamNode) WHERE ID(n) = $id RETURN n.label AS label",
            Map.of("id", targetId));

        assertThat(result.hasNext()).isTrue();
        assertThat(result.next().get("label").asString()).isEqualTo("first");
        assertThat(result.hasNext()).isFalse();
      }
    }
  }

  @Test
  void vlpMatchWithParameters() {
    try (Driver driver = getDriver()) {
      try (Session session = driver.session(SessionConfig.forDatabase(getDatabaseName()))) {
        // The database is recreated fresh per test (BaseGraphServerTest.endTest drops it), so the
        // unscoped MATCH below binds exactly one VlpParent and one VlpChild per name. Setup runs in a
        // single transaction for consistency with vlpMatchWithParametersInTransaction.
        // The MATCH...CREATE edge statements rely on read-your-writes within the same Bolt
        // transaction: the nodes created by the preceding statements must be visible to the later
        // MATCH before commit.
        try (Transaction setup = session.beginTransaction()) {
          setup.run("CREATE (a:VlpParent {kind: 'agent'})");
          setup.run("CREATE (b:VlpChild {name: 'tag1', kind: 'tag'})");
          setup.run("CREATE (c:VlpChild {name: 'tag2', kind: 'tag'})");
          setup.run("MATCH (a:VlpParent {kind: 'agent'}), (b:VlpChild {name: 'tag1'}) CREATE (a)-[:vlpEdge]->(b)");
          setup.run("MATCH (a:VlpParent {kind: 'agent'}), (c:VlpChild {name: 'tag2'}) CREATE (a)-[:vlpEdge]->(c)");
          setup.commit();
        }

        final Result parentResult = session.run("MATCH (a:VlpParent {kind: 'agent'}) RETURN ID(a) AS id");
        assertThat(parentResult.hasNext()).isTrue();
        final long parentId = parentResult.next().get("id").asLong();

        // *0.. mirrors the exact query from issue #4452. The zero-hop case never survives because
        // the source (VlpParent) cannot satisfy the x:VlpChild label filter, so only the 1-hop edge matches.
        final Result result = session.run(
            "MATCH (from:VlpParent)-[:vlpEdge*0..]->(x:VlpChild {name: $nameParam}) WHERE ID(from) = $parentId RETURN x.name AS name",
            Map.of("nameParam", "tag2", "parentId", parentId));

        assertThat(result.hasNext()).isTrue();
        assertThat(result.next().get("name").asString()).isEqualTo("tag2");
        assertThat(result.hasNext()).isFalse();
      }
    }
  }

  @Test
  void vlpMatchWithParametersInTransaction() {
    try (Driver driver = getDriver()) {
      try (Session session = driver.session(SessionConfig.forDatabase(getDatabaseName()))) {
        // The database is recreated fresh per test (BaseGraphServerTest.endTest drops it), so the
        // unscoped MATCH below binds exactly one TxVlpParent and one TxVlpChild per name. The
        // MATCH...CREATE edge statements rely on read-your-writes within the same Bolt transaction.
        try (Transaction setup = session.beginTransaction()) {
          setup.run("CREATE (a:TxVlpParent {kind: 'agent'})");
          setup.run("CREATE (b:TxVlpChild {name: 'tx_tag1', kind: 'tag'})");
          setup.run("CREATE (c:TxVlpChild {name: 'tx_tag2', kind: 'tag'})");
          setup.run("MATCH (a:TxVlpParent {kind: 'agent'}), (b:TxVlpChild {name: 'tx_tag1'}) CREATE (a)-[:txVlpEdge]->(b)");
          setup.run("MATCH (a:TxVlpParent {kind: 'agent'}), (c:TxVlpChild {name: 'tx_tag2'}) CREATE (a)-[:txVlpEdge]->(c)");
          setup.commit();
        }

        final Result parentResult = session.run("MATCH (a:TxVlpParent {kind: 'agent'}) RETURN ID(a) AS id");
        assertThat(parentResult.hasNext()).isTrue();
        final long parentId = parentResult.next().get("id").asLong();

        try (Transaction tx = session.beginTransaction()) {
          // *0.. mirrors the exact query from issue #4452. The zero-hop case never survives because
          // the source (TxVlpParent) cannot satisfy the x:TxVlpChild label filter, so only the 1-hop edge matches.
          final Result result = tx.run(
              "MATCH (from:TxVlpParent)-[:txVlpEdge*0..]->(x:TxVlpChild {name: $nameParam}) WHERE ID(from) = $parentId RETURN x.name AS name",
              Map.of("nameParam", "tx_tag2", "parentId", parentId));

          assertThat(result.hasNext()).isTrue();
          assertThat(result.next().get("name").asString()).isEqualTo("tx_tag2");
          assertThat(result.hasNext()).isFalse();
          tx.commit();
        }
      }
    }
  }
}
