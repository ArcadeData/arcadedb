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

import com.arcadedb.ContextConfiguration;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #13330: under the {@code ROUND_ROBIN} strategy (the default) the requests of one remote transaction went to different
 * servers of an HA cluster. {@code begin()}, {@code commit()}, {@code rollback()} and the queries were routed to the current server,
 * while {@code command()} is leader-preferred and went to the leader. With the client connected to a replica (or a load balancer),
 * the session was opened on one node and the writes of the transaction were sent to another, which does not hold it and answered
 * "Remote transaction '...' not found or expired".
 * <p>
 * The nodes here are scripted loopback servers that behave like the real ones on this point: a request that carries a session id
 * is only accepted by the node that issued it.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class Issue13330RemoteTransactionRoutingTest {

  private static final String DATABASE = "db";
  private static final String BEGIN    = "/api/v1/begin/" + DATABASE;
  private static final String COMMAND  = "/api/v1/command/" + DATABASE;
  private static final String QUERY    = "/api/v1/query/" + DATABASE;
  private static final String COMMIT   = "/api/v1/commit/" + DATABASE;
  private static final String ROLLBACK = "/api/v1/rollback/" + DATABASE;

  private final List<Node> nodes = new ArrayList<>();
  private       RemoteDatabase database;

  @AfterEach
  void tearDown() {
    if (database != null)
      database.close();
    for (final Node node : nodes)
      node.stop();
  }

  @Test
  void roundRobinTransactionStaysOnTheReplicaThatAnsweredBegin() throws Exception {
    final Node leader = node("L");
    final Node replica = node("R");
    database = connectToReplica(leader, replica, RemoteHttpComponent.CONNECTION_STRATEGY.ROUND_ROBIN);

    database.begin();
    database.command("sql", "insert into V set a = 1");
    database.query("sql", "select from V");
    database.command("sql", "insert into V set a = 2");
    database.commit();

    assertThat(replica.requestsTo(BEGIN)).isEqualTo(1);
    assertThat(replica.requestsTo(COMMAND)).isEqualTo(2);
    assertThat(replica.requestsTo(QUERY)).isEqualTo(1);
    assertThat(replica.requestsTo(COMMIT)).isEqualTo(1);
    assertThat(leader.transactionRequests()).as("the leader holds no session of this transaction, it must not see a request of it")
        .isZero();
    assertThat(database.getSessionId()).isNull();
  }

  @Test
  void roundRobinRollbackStaysOnTheReplicaThatAnsweredBegin() throws Exception {
    final Node leader = node("L");
    final Node replica = node("R");
    database = connectToReplica(leader, replica, RemoteHttpComponent.CONNECTION_STRATEGY.ROUND_ROBIN);

    database.begin();
    database.command("sql", "insert into V set a = 1");
    database.rollback();

    assertThat(replica.requestsTo(BEGIN)).isEqualTo(1);
    assertThat(replica.requestsTo(COMMAND)).isEqualTo(1);
    assertThat(replica.requestsTo(ROLLBACK)).isEqualTo(1);
    assertThat(leader.transactionRequests()).isZero();
  }

  /** The transaction block of the API is the usual way in: the same routing, and the same refusal on a node that does not hold it. */
  @Test
  void roundRobinTransactionBlockStaysOnTheReplica() throws Exception {
    final Node leader = node("L");
    final Node replica = node("R");
    database = connectToReplica(leader, replica, RemoteHttpComponent.CONNECTION_STRATEGY.ROUND_ROBIN);

    database.transaction(() -> {
      database.command("sql", "insert into V set a = 1");
      database.query("sql", "select from V");
    });

    assertThat(replica.requestsTo(BEGIN)).isEqualTo(1);
    assertThat(replica.requestsTo(COMMAND)).isEqualTo(1);
    assertThat(replica.requestsTo(QUERY)).isEqualTo(1);
    assertThat(replica.requestsTo(COMMIT)).isEqualTo(1);
    assertThat(leader.transactionRequests()).isZero();
  }

  /** The pin ends with the transaction: a command outside one is still answered by the leader, a query by the current server. */
  @Test
  void roundRobinRequestsOutsideATransactionKeepTheirRoute() throws Exception {
    final Node leader = node("L");
    final Node replica = node("R");
    database = connectToReplica(leader, replica, RemoteHttpComponent.CONNECTION_STRATEGY.ROUND_ROBIN);

    database.command("sql", "insert into V set a = 1");
    assertThat(leader.requestsTo(COMMAND)).as("a command without a session goes to the leader").isEqualTo(1);
    assertThat(replica.requestsTo(COMMAND)).isZero();

    database.begin();
    database.command("sql", "insert into V set a = 2");
    database.commit();
    assertThat(replica.requestsTo(COMMAND)).as("the command of the transaction").isEqualTo(1);

    database.command("sql", "insert into V set a = 3");
    assertThat(leader.requestsTo(COMMAND)).as("the pin is released with the session").isEqualTo(2);
    assertThat(replica.requestsTo(COMMAND)).isEqualTo(1);

    database.query("sql", "select from V");
    assertThat(replica.requestsTo(QUERY)).as("a query without a session goes to the current server").isEqualTo(1);
    assertThat(leader.requestsTo(QUERY)).isZero();
  }

  /** Each transaction is pinned on its own: a second one on the same connection starts from the same server and ends there. */
  @Test
  void roundRobinSecondTransactionIsPinnedToo() throws Exception {
    final Node leader = node("L");
    final Node replica = node("R");
    database = connectToReplica(leader, replica, RemoteHttpComponent.CONNECTION_STRATEGY.ROUND_ROBIN);

    for (int i = 0; i < 2; i++) {
      database.begin();
      database.command("sql", "insert into V set a = " + i);
      database.commit();
    }

    assertThat(replica.requestsTo(BEGIN)).isEqualTo(2);
    assertThat(replica.requestsTo(COMMAND)).isEqualTo(2);
    assertThat(replica.requestsTo(COMMIT)).isEqualTo(2);
    assertThat(leader.transactionRequests()).isZero();
  }

  /** A begin the server did not answer with a session leaves no pin behind: the next command goes back to the leader. */
  @Test
  void roundRobinBeginWithoutASessionLeavesNoPin() throws Exception {
    final Node leader = node("L");
    final Node replica = node("R");
    replica.issueSessions(false);
    database = connectToReplica(leader, replica, RemoteHttpComponent.CONNECTION_STRATEGY.ROUND_ROBIN);

    database.begin();
    assertThat(database.getSessionId()).isNull();

    database.command("sql", "insert into V set a = 1");

    assertThat(leader.requestsTo(COMMAND)).isEqualTo(1);
    assertThat(replica.requestsTo(COMMAND)).isZero();
  }

  /**
   * The server the client was connected to is stopped, so the begin fails over to another replica (issue #12615). The commands of
   * the transaction follow it there: the leader, which they prefer outside a transaction, holds no session.
   */
  @Test
  void roundRobinCommandsFollowABeginThatFailedOver() throws Exception {
    final Node leader = node("L");
    final Node connected = node("R");
    final Node liveReplica = node("R2");

    final String cluster = cluster(leader.address(), connected.address(), liveReplica.address());
    leader.answerCluster(cluster);
    connected.answerCluster(cluster);
    liveReplica.answerCluster(cluster);
    database = new RemoteDatabase("127.0.0.1", connected.port(), DATABASE, "root", "test", new ContextConfiguration());
    database.setConnectionStrategy(RemoteHttpComponent.CONNECTION_STRATEGY.ROUND_ROBIN);

    connected.stop();

    database.begin();
    database.command("sql", "insert into V set a = 1");
    database.query("sql", "select from V");
    database.commit();

    assertThat(liveReplica.requestsTo(BEGIN)).isEqualTo(1);
    assertThat(liveReplica.requestsTo(COMMAND)).isEqualTo(1);
    assertThat(liveReplica.requestsTo(QUERY)).isEqualTo(1);
    assertThat(liveReplica.requestsTo(COMMIT)).isEqualTo(1);
    assertThat(leader.transactionRequests()).isZero();
  }

  /** STICKY pins the transaction to the leader, as it always did. */
  @Test
  void stickyTransactionStaysOnTheLeader() throws Exception {
    final Node leader = node("L");
    final Node replica = node("R");
    database = connectToReplica(leader, replica, RemoteHttpComponent.CONNECTION_STRATEGY.STICKY);

    database.begin();
    database.command("sql", "insert into V set a = 1");
    database.query("sql", "select from V");
    database.commit();

    assertThat(leader.requestsTo(BEGIN)).isEqualTo(1);
    assertThat(leader.requestsTo(COMMAND)).isEqualTo(1);
    assertThat(leader.requestsTo(QUERY)).isEqualTo(1);
    assertThat(leader.requestsTo(COMMIT)).isEqualTo(1);
    assertThat(replica.transactionRequests()).isZero();
  }

  /** FIXED always talks to the server it was given, the transaction included. */
  @Test
  void fixedTransactionStaysOnTheServerItWasGiven() throws Exception {
    final Node leader = node("L");
    final Node replica = node("R");
    database = connectToReplica(leader, replica, RemoteHttpComponent.CONNECTION_STRATEGY.FIXED);

    database.begin();
    database.command("sql", "insert into V set a = 1");
    database.query("sql", "select from V");
    database.commit();

    assertThat(replica.requestsTo(BEGIN)).isEqualTo(1);
    assertThat(replica.requestsTo(COMMAND)).isEqualTo(1);
    assertThat(replica.requestsTo(QUERY)).isEqualTo(1);
    assertThat(replica.requestsTo(COMMIT)).isEqualTo(1);
    assertThat(leader.transactionRequests()).isZero();
  }

  /** The client is connected to the replica, and the cluster configuration it reads there names the other node as leader. */
  private RemoteDatabase connectToReplica(final Node leader, final Node replica,
      final RemoteHttpComponent.CONNECTION_STRATEGY strategy) {
    final String cluster = cluster(leader.address(), replica.address());
    leader.answerCluster(cluster);
    replica.answerCluster(cluster);

    final RemoteDatabase remote = new RemoteDatabase("127.0.0.1", replica.port(), DATABASE, "root", "test", new ContextConfiguration());
    remote.setConnectionStrategy(strategy);
    return remote;
  }

  private Node node(final String name) throws IOException {
    final Node node = new Node(name);
    nodes.add(node);
    return node;
  }

  private static String cluster(final String leader, final String... replicas) {
    return "{\"ha\":{\"leaderAddress\":\"" + leader + "\",\"replicaAddresses\":\"" + String.join(",", replicas) + "\"}}";
  }

  /**
   * A loopback node of the cluster. It answers the cluster route with its script, hands out a session of its own on begin, and
   * refuses, as the server does, a request that names a session it did not issue.
   */
  private static final class Node {
    private final    String       name;
    private final    HttpServer   http;
    private final    List<String> requests = new CopyOnWriteArrayList<>();
    private volatile String       clusterAnswer;
    private volatile boolean      issueSessions = true;
    private          boolean      stopped;

    private Node(final String name) throws IOException {
      this.name = name;
      http = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
      http.createContext("/api/v1/", this::handle);
      http.start();
    }

    private void handle(final HttpExchange exchange) throws IOException {
      exchange.getResponseHeaders().add("Connection", "close");

      final String path = exchange.getRequestURI().getPath();
      requests.add(path);
      exchange.getRequestBody().readAllBytes();

      final String session = exchange.getRequestHeaders().getFirst(RemoteDatabase.ARCADEDB_SESSION_ID);

      if ("/api/v1/server".equals(path))
        reply(exchange, 200, clusterAnswer);
      else if (BEGIN.equals(path)) {
        if (issueSessions)
          exchange.getResponseHeaders().add(RemoteDatabase.ARCADEDB_SESSION_ID, sessionId());
        exchange.sendResponseHeaders(204, -1);
        exchange.close();
      } else if (session != null && !sessionId().equals(session))
        reply(exchange, 404, "{\"error\":\"Remote transaction session not found or expired\","
            + "\"detail\":\"Remote transaction '" + session + "' not found or expired\","
            + "\"exception\":\"com.arcadedb.server.http.HttpSessionException\"}");
      else if (COMMAND.equals(path) || QUERY.equals(path))
        reply(exchange, 200, "{\"result\":[]}");
      else {
        exchange.sendResponseHeaders(204, -1);
        exchange.close();
      }
    }

    private static void reply(final HttpExchange exchange, final int status, final String json) throws IOException {
      final byte[] body = json.getBytes(StandardCharsets.UTF_8);
      exchange.getResponseHeaders().add("Content-Type", "application/json");
      exchange.sendResponseHeaders(status, body.length);
      exchange.getResponseBody().write(body);
      exchange.close();
    }

    private String sessionId() {
      return "AS-13330-" + name;
    }

    private void answerCluster(final String clusterAnswer) {
      this.clusterAnswer = clusterAnswer;
    }

    private void issueSessions(final boolean issueSessions) {
      this.issueSessions = issueSessions;
    }

    private int requestsTo(final String route) {
      return (int) requests.stream().filter(route::equals).count();
    }

    /** Every request of the transaction protocol this node saw, whatever its route. */
    private int transactionRequests() {
      return requestsTo(BEGIN) + requestsTo(COMMAND) + requestsTo(QUERY) + requestsTo(COMMIT) + requestsTo(ROLLBACK);
    }

    private int port() {
      return http.getAddress().getPort();
    }

    private String address() {
      return "127.0.0.1:" + port();
    }

    private void stop() {
      if (!stopped) {
        stopped = true;
        http.stop(0);
      }
    }
  }
}
