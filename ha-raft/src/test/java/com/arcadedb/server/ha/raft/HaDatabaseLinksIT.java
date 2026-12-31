/*
 * Copyright 2021-present Arcade Data Ltd (info@arcadedata.com)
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
package com.arcadedb.server.ha.raft;

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.DatabaseLinks;
import com.arcadedb.database.LinkedCommit;
import com.arcadedb.database.RID;
import com.arcadedb.database.TransactionContext;
import com.arcadedb.engine.ComponentFile;
import com.arcadedb.exception.ConcurrentModificationException;
import com.arcadedb.exception.LinkedCommitIncompleteException;
import com.arcadedb.exception.NeedRetryException;
import com.arcadedb.graph.Edge;
import com.arcadedb.graph.GraphBatch;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.graph.Vertex;
import com.arcadedb.network.binary.ServerIsNotTheLeaderException;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.ArcadeDBServer;
import com.arcadedb.utility.FailPoints;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Links between the databases of a cluster (issue #15819): created on the leader, followed on every node, and edges stored on both sides
 * whatever happens to the leader between the entry of one database and the one of the other.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
@Timeout(value = 5, unit = TimeUnit.MINUTES) // a hang detector, not a latency bound
class HaDatabaseLinksIT extends BaseRaftHATest {
  private static final String ORDERS   = "orders15819";
  private static final String PRODUCTS = "products15819";

  private RID order;
  private RID bike;

  @Override
  protected int getServerCount() {
    return 3;
  }

  @BeforeEach
  void createTheDatabases() {
    final ArcadeDBServer leader = getServer(requireLeaderIndex());
    for (final String name : new String[] { ORDERS, PRODUCTS }) {
      leader.createDatabase(name, ComponentFile.MODE.READ_WRITE);
      ((RaftReplicatedDatabase) leader.getDatabase(name).getWrappedDatabaseInstance()).createInReplicas();
    }
    final Database orders = on(leaderIndex(), ORDERS);
    final Database products = on(leaderIndex(), PRODUCTS);
    products.command("sql", "CREATE VERTEX TYPE Product").close();
    orders.command("sql", "CREATE VERTEX TYPE Order").close();
    orders.command("sql", "CREATE EDGE TYPE Contains").close();
    orders.command("sql", "CREATE DATABASE LINK TO " + PRODUCTS).close();
    products.transaction(() -> bike = products.newVertex("Product").set("name", "bike").save().getIdentity());
    orders.transaction(() -> order = orders.newVertex("Order").set("name", "order").save().getIdentity());
    waitForAllServers();
  }

  @AfterEach
  void restore() {
    RaftReplicatedDatabase.TEST_PRE_DISPATCH_HOOK = null;
    for (final String name : new String[] { ORDERS, PRODUCTS })
      for (int i = 0; i < getServerCount(); i++)
        if (getServer(i) != null && getServer(i).isStarted() && getServer(i).existsDatabase(name)) {
          getServer(i).getDatabaseForOperator(name).getEmbedded().drop();
          getServer(i).removeDatabase(name);
        }
  }

  @Test
  void anEdgeIsReadFromBothSidesOnEveryNode() {
    connect();
    awaitEdges(1);
    for (int i = 0; i < getServerCount(); i++) {
      assertThat(values(i, ORDERS, "sql", "SELECT out('Contains')[0].name AS v FROM Order")).as("server %d", i).containsExactly("bike");
      assertThat(values(i, ORDERS, "cypher", "MATCH (o:Order)-[:Contains]->(p) RETURN p.name AS v")).as("server %d", i).containsExactly("bike");
      assertThat(values(i, PRODUCTS, "sql", "SELECT in('Contains')[0].name AS v FROM Product")).as("server %d", i).containsExactly("order");
      assertThat(values(i, PRODUCTS, "cypher", "MATCH (p:Product)<-[:Contains]-(o) RETURN o.name AS v")).as("server %d", i)
          .containsExactly("order");
    }

    on(leaderIndex(), PRODUCTS).transaction(() -> on(leaderIndex(), PRODUCTS).command("sql", "DELETE FROM Product").close());
    awaitEdges(0);
  }

  /** A statement sent to a replica runs on the leader. A transaction that runs on the replica cannot, and is told so before it writes. */
  @Test
  void aReplicaForwardsAStatementAndRefusesATransaction() {
    final int replica = firstFollowerOf(leaderIndex());
    final Database orders = on(replica, ORDERS);
    orders.command("sql", "CREATE EDGE Contains FROM " + order + " TO " + linkedBike(replica)).close();
    awaitEdges(1);

    assertThatThrownBy(() -> orders.transaction(() -> order(replica).newEdge("Contains", linkedBike(replica)))).isInstanceOf(
        ServerIsNotTheLeaderException.class).hasMessageContaining("linked database");
    assertThat(orders.isTransactionActive()).isFalse();
    connect();
    awaitEdges(2);
  }

  /** What a check repairs in the linked database is replicated as any change of it. */
  @Test
  void aCheckRepairsTheOtherDatabaseOnEveryNode() {
    connect();
    awaitEdges(1);
    final Database products = on(leaderIndex(), PRODUCTS);
    products.transaction(() -> {
      final MutableVertex vertex = products.lookupByRID(bike, true).asVertex().modify();
      vertex.setInEdgesHeadChunk(null);
      vertex.save();
    });
    for (int i = 0; i < getServerCount(); i++) {
      final int server = i;
      Awaitility.await("the loss on server " + i).atMost(Duration.ofSeconds(60)).untilAsserted(() -> assertThat(pointers(server)).isZero());
    }
    try (final ResultSet result = on(leaderIndex(), ORDERS).command("sql", "CHECK DATABASE FIX")) {
      final var row = result.next();
      assertThat(row.<Long>getProperty("repairedLinkedEdges")).as(row.toJSON().toString()).isEqualTo(1L);
    }
    awaitEdges(1);
    try (final ResultSet result = on(leaderIndex(), PRODUCTS).command("sql", "CHECK DATABASE")) {
      assertThat(result.next().<Long>getProperty("brokenLinkedEdges")).isZero();
    }
  }

  /** A bulk load with edges into the linked database. */
  @Test
  void aBatchIsReplicatedToBothDatabases() {
    final int leader = leaderIndex();
    try (final GraphBatch batch = on(leader, ORDERS).batch().build()) {
      for (final RID vertex : batch.createVertices("Order", 5))
        batch.newEdge(vertex, "Contains", linkedBike(leader));
    }
    awaitEdges(5);
  }

  /** A client that did not declare that it reads linked RIDs is refused by the leader, before the commit: not by the replica, after it. */
  @Test
  void aForwardedStatementRefusedToItsClientWritesNothing() throws Exception {
    on(leaderIndex(), ORDERS).command("sql", "CREATE DOCUMENT TYPE Audit").close();
    waitForAllServers();
    final int replica = firstFollowerOf(leaderIndex());
    for (final String requestId : new String[] { null, "issue15819" }) {
      final HttpResponse<String> refused = insertAudit(replica, false, requestId);
      assertThat(refused.statusCode()).as(refused.body()).isEqualTo(400);
      assertThat(refused.body()).contains("X-ArcadeDB-Linked-RIDs");
      assertThat(on(leaderIndex(), ORDERS).countType("Audit", false)).isZero();
    }
    final HttpResponse<String> accepted = insertAudit(replica, true, null);
    assertThat(accepted.statusCode()).as(accepted.body()).isEqualTo(200);
    assertThat(on(leaderIndex(), ORDERS).countType("Audit", false)).isEqualTo(1);
  }

  private HttpResponse<String> insertAudit(final int server, final boolean declares, final String requestId) throws Exception {
    final HttpRequest.Builder request = HttpRequest.newBuilder(URI.create(getServerHttpUrl(server, "/api/v1/command/" + ORDERS)))
        .header("Authorization", "Basic " + Base64.getEncoder()
            .encodeToString(("root:" + DEFAULT_PASSWORD_FOR_TESTS).getBytes(StandardCharsets.UTF_8)))
        .header("Content-Type", "application/json")
        .POST(HttpRequest.BodyPublishers.ofString(
            new JSONObject().put("language", "sql").put("command", "INSERT INTO Audit SET item = " + linkedBike(server)).toString()));
    if (declares)
      request.header("X-ArcadeDB-Linked-RIDs", "true");
    if (requestId != null)
      request.header("X-Request-Id", requestId);
    return HttpClient.newHttpClient().send(request.build(), HttpResponse.BodyHandlers.ofString());
  }

  /** A schema change waits for the commits past their first phase (issue #15660): one over linked databases ends in both, committed or not. */
  @Test
  void theSchemaOfBothDatabasesCanChangeAfterALinkedCommit() {
    connect();
    refuseTheEntryOf(ORDERS);
    assertThatThrownBy(this::connectOnce).isInstanceOf(ConcurrentModificationException.class);
    RaftReplicatedDatabase.TEST_PRE_DISPATCH_HOOK = null;
    // from another thread: a schema change does not wait for the commits of its own
    for (final String name : new String[] { ORDERS, PRODUCTS })
      assertThat(CompletableFuture.supplyAsync(() -> {
        on(leaderIndex(), name).command("sql", "CREATE DOCUMENT TYPE Later").close();
        return on(leaderIndex(), name).getSchema().existsType("Later");
      }, task -> new Thread(task).start())).as(name).succeedsWithin(Duration.ofMinutes(1)).isEqualTo(true);
    awaitEdges(1);
  }

  /** Nor is it part of the transaction the caller has open in the linked database. */
  @Test
  void aCallbackDoesNotJoinTheTransactionOfTheCaller() {
    final Database products = on(leaderIndex(), PRODUCTS);
    products.command("sql", "CREATE DOCUMENT TYPE Refreshed").close();
    final AtomicInteger runs = new AtomicInteger();
    owedAfterTheLinkedCommitOf(products, () -> {
      products.transaction(() -> products.newDocument("Refreshed").save());
      runs.incrementAndGet();
    });
    products.begin();
    try {
      connect();
    } finally {
      FailPoints.disarmAll();
      products.rollback();
    }
    assertThat(runs.get()).isEqualTo(1);
    assertThat(products.countType("Refreshed", false)).isEqualTo(1);
    awaitEdges(1);
  }

  /** Has the transaction a linked commit opens on {@code database} owe {@code task}: registered as it stores the list of the first edge of a vertex. */
  private static void owedAfterTheLinkedCommitOf(final Database database, final Runnable task) {
    FailPoints.arm(FailPoints.BUCKET_CREATE_RECORD, name -> {
      if (((DatabaseInternal) database).getTransactionIfExists() instanceof TransactionContext tx && tx.isActive() && tx.isApplyingLinkedChanges())
        tx.addAfterCommitCallbackIfAbsent("issue15819", task);
    });
  }

  /** What the transaction of the linked database owes after its commit can commit in turn: it runs when the locks and the gates are left. */
  @Test
  void aCallbackOfTheLinkedTransactionCanChangeTheSchema() {
    final Database products = on(leaderIndex(), PRODUCTS);
    final AtomicReference<Throwable> failure = new AtomicReference<>();
    final AtomicInteger runs = new AtomicInteger();
    owedAfterTheLinkedCommitOf(products, () -> {
      try {
        products.command("sql", "CREATE DOCUMENT TYPE Refreshed").close();
        products.transaction(() -> products.newDocument("Refreshed").save());
      } catch (final Throwable e) {
        failure.set(e);
      } finally {
        runs.incrementAndGet();
      }
    });
    try {
      connect();
    } finally {
      FailPoints.disarmAll();
    }
    assertThat(runs.get()).isEqualTo(1);
    assertThat(failure.get()).isNull();
    assertThat(products.countType("Refreshed", false)).isEqualTo(1);
    awaitEdges(1);
  }

  @Test
  void aConflictBeforeTheFirstEntryLeavesNothing() {
    // THE FIRST NOTE REGISTERS ITS PROPERTY NAMES, IN A COMMIT OF ITS OWN THE HOOK MUST NOT TAKE FOR THE ONE UNDER TEST
    connect();
    awaitEdges(1);
    refuseTheEntryOf(ORDERS);
    assertThatThrownBy(this::connectOnce).isInstanceOf(ConcurrentModificationException.class);
    assertThat(refused.get()).isEqualTo(1);
    waitForAllServers();
    awaitEdges(1);
    connect();
    awaitEdges(2);
  }

  /** The cluster can refuse the second entry, for a transaction of a replica that wrote the same page: the leader completes the commit, not in the request. */
  @Test
  void aConflictOnTheSecondEntryIsCompletedByTheLeader() {
    refuseTheEntryOf(PRODUCTS);
    assertThatThrownBy(this::connectOnce).isInstanceOf(LinkedCommitIncompleteException.class);
    assertThat(refused.get()).isEqualTo(1);
    awaitEdges(1);
  }

  /** The leadership moves after the first entry: the edge, or its deletion, is in one database only until the new leader completes it. */
  @Test
  void theNextLeaderCompletesTheCommit() {
    final int first = leaderIndex();
    moveLeadershipBeforeTheEntryOf(PRODUCTS);
    ignoringARetry(this::connectOnce);
    assertThat(moved.get()).isTrue();
    assertThat(leaderIndex()).isNotEqualTo(first);
    awaitEdges(1);

    // THE OTHER WAY ROUND: THE DELETE OF THE VERTEX IS COMMITTED IN products, AND THE EDGE IS IN orders
    moveLeadershipBeforeTheEntryOf(ORDERS);
    final Database products = on(leaderIndex(), PRODUCTS);
    ignoringARetry(() -> {
      products.begin();
      products.lookupByRID(bike, true).asVertex().delete();
      products.commit();
    });
    assertThat(moved.get()).isTrue();
    awaitEdges(0);
  }

  @Test
  void aRestartedLeaderFindsBothSides() {
    connect();
    awaitEdges(1);
    final int first = leaderIndex();
    getServer(first).stop();
    Awaitility.await().atMost(Duration.ofSeconds(60)).until(() -> findLeaderIndex() >= 0 && findLeaderIndex() != first);
    connect();
    startServer(first);
    waitForAllServers();
    awaitEdges(2);
  }

  /** Commits in both directions, with schema changes on both databases: they wait for each other in the same order, or this never ends. */
  @Test
  void concurrentCommitsAndSchemaChanges() throws Exception {
    final int leader = leaderIndex();
    final Database orders = on(leader, ORDERS);
    final Database products = on(leader, PRODUCTS);
    products.command("sql", "CREATE EDGE TYPE SoldIn").close();
    final int writers = 6;
    final int edges = 15;
    final List<Future<?>> futures = new ArrayList<>();
    final ExecutorService pool = Executors.newFixedThreadPool(writers + 1);
    try {
      for (int w = 0; w < writers; w++) {
        final boolean fromOrders = w % 2 == 0;
        futures.add(pool.submit(() -> {
          for (int i = 0; i < edges; i++)
            if (fromOrders)
              orders.transaction(() -> orders.newVertex("Order").save().newEdge("Contains", linkedBike(leader)), false, 100);
            else
              products.transaction(
                  () -> products.newVertex("Product").save().newEdge("SoldIn", DatabaseLinks.newRID(products, ORDERS, order)), false, 100);
        }));
      }
      futures.add(pool.submit(() -> {
        for (int i = 0; i < 5; i++) {
          orders.command("sql", "CREATE DOCUMENT TYPE D" + i).close();
          products.command("sql", "CREATE DOCUMENT TYPE D" + i).close();
        }
      }));
      for (final Future<?> future : futures)
        future.get(3, TimeUnit.MINUTES);
    } finally {
      pool.shutdownNow();
    }
    awaitEdges(writers / 2 * edges);
    for (int i = 0; i < getServerCount(); i++) {
      final int server = i;
      Awaitility.await().atMost(Duration.ofSeconds(30)).ignoreExceptions().untilAsserted(() -> on(server, ORDERS).transaction(
          () -> assertThat(order(server).countEdges(Vertex.DIRECTION.IN, "SoldIn")).isEqualTo((long) writers / 2 * edges)));
    }
  }

  /** A rolling upgrade: a node of an earlier version would misread the RIDs, so no link is created until it is gone. */
  @Test
  void aLinkIsRefusedWhileAPeerCannotReadIt() {
    final int leader = leaderIndex();
    final int replica = firstFollowerOf(leader);
    final Database orders = on(leader, ORDERS);
    final Database graph = on(leader, getDatabaseName());
    final Set<String> older = new HashSet<>(PeerCapabilities.LOCAL);
    older.remove(PeerCapabilities.DATABASE_LINKS);
    raft(replica).setAdvertisedCapabilities(older);
    try {
      awaitLeaderSees(leader, replica, false);
      assertThatThrownBy(() -> graph.command("sql", "CREATE DATABASE LINK TO " + PRODUCTS)).hasStackTraceContaining(
          PeerCapabilities.DATABASE_LINKS);
      assertThat(DatabaseLinks.list(graph)).isEmpty();
      assertThat(DatabaseLinks.list(on(leader, PRODUCTS))).hasSize(1);
      assertThat(graph.getSchema().existsType(LinkedCommit.PENDING_TYPE)).isFalse();
      // WHAT DOES NOT NEED IT GOES ON
      orders.transaction(() -> orders.newVertex("Order").save());
      waitForAllServers();
    } finally {
      raft(replica).setAdvertisedCapabilities(PeerCapabilities.LOCAL);
    }
    awaitLeaderSees(leader, replica, true);
    graph.command("sql", "CREATE DATABASE LINK TO " + PRODUCTS).close();
    waitForAllServers();
    for (int i = 0; i < getServerCount(); i++)
      assertThat(DatabaseLinks.list(on(i, getDatabaseName()))).as("server %d", i).hasSize(1);
    for (int i = 0; i < getServerCount(); i++)
      assertThat(DatabaseLinks.list(on(i, PRODUCTS))).as("the link back on server %d", i).extracting(DatabaseLinks.DatabaseLink::database)
          .containsExactly(ORDERS, getDatabaseName());
  }

  // ------------------------------------------------------------------------------------------------------------------------------

  private final AtomicInteger refused = new AtomicInteger();
  private final AtomicBoolean moved   = new AtomicBoolean();

  private void refuseTheEntryOf(final String database) {
    RaftReplicatedDatabase.TEST_PRE_DISPATCH_HOOK = name -> {
      if (database.equals(name) && refused.compareAndSet(0, 1))
        throw new ConcurrentModificationException("refused by the test");
    };
  }

  private void moveLeadershipBeforeTheEntryOf(final String database) {
    moved.set(false);
    final int from = leaderIndex();
    final int to = firstFollowerOf(from);
    RaftReplicatedDatabase.TEST_PRE_DISPATCH_HOOK = name -> {
      if (database.equals(name) && moved.compareAndSet(false, true)) {
        raft(from).transferLeadership(peerIdForIndex(to), 10_000);
        Awaitility.await().atMost(Duration.ofSeconds(60)).until(() -> !raft(from).isLeader() && raft(to).isLeaderReady());
        throw new NeedRetryException("lost by the test");
      }
    };
  }

  private static void ignoringARetry(final Runnable commit) {
    try {
      commit.run();
    } catch (final NeedRetryException | LinkedCommitIncompleteException e) {
      // THE FIRST ENTRY IS COMMITTED OR NOT: THE TWO SIDES AGREE EITHER WAY
    }
  }

  private void connect() {
    final int leader = leaderIndex();
    on(leader, ORDERS).transaction(() -> order(leader).newEdge("Contains", linkedBike(leader)));
  }

  private void connectOnce() {
    final int leader = leaderIndex();
    final Database orders = on(leader, ORDERS);
    orders.begin();
    order(leader).newEdge("Contains", linkedBike(leader));
    orders.commit();
  }

  /** The edges are where they have to be on every node: the records, the outgoing lists and the incoming ones, and no note is left behind. */
  private void awaitEdges(final long expected) {
    for (int i = 0; i < getServerCount(); i++) {
      final int server = i;
      Awaitility.await("edges on server " + i).atMost(Duration.ofSeconds(60)).pollInterval(Duration.ofMillis(200)).ignoreExceptions()
          .untilAsserted(() -> {
            assertThat(on(server, ORDERS).countType("Contains", true)).as("records").isEqualTo(expected);
            assertThat(outgoing(server)).as("outgoing").isEqualTo(expected);
            assertThat(pointers(server)).as("pointers").isEqualTo(expected);
          });
    }
  }

  private long outgoing(final int server) {
    long total = 0;
    final Database orders = on(server, ORDERS);
    orders.begin();
    try {
      for (final var it = orders.iterateType("Order", true); it.hasNext(); )
        for (final Edge edge : it.next().asVertex().getEdges(Vertex.DIRECTION.OUT, "Contains"))
          if (edge.getIn() != null)
            ++total;
    } finally {
      orders.rollback();
    }
    return total;
  }

  private long pointers(final int server) {
    long total = 0;
    final Database products = on(server, PRODUCTS);
    products.begin();
    try {
      for (final var it = products.iterateType("Product", true); it.hasNext(); )
        for (final Edge edge : it.next().asVertex().getEdges(Vertex.DIRECTION.IN, "Contains"))
          if (edge.getOut() != null)
            ++total;
    } finally {
      products.rollback();
    }
    return total;
  }

  private List<Object> values(final int server, final String database, final String language, final String query) {
    final List<Object> result = new ArrayList<>();
    final Database db = on(server, database);
    db.transaction(() -> {
      try (final ResultSet rs = db.query(language, query)) {
        while (rs.hasNext())
          result.add(rs.next().getProperty("v"));
      }
    });
    return result;
  }

  private Vertex order(final int server) {
    return on(server, ORDERS).lookupByRID(order, true).asVertex();
  }

  private RID linkedBike(final int server) {
    return DatabaseLinks.newRID(on(server, ORDERS), PRODUCTS, bike);
  }

  private DatabaseInternal on(final int server, final String database) {
    return (DatabaseInternal) getServerDatabase(server, database);
  }

  private int leaderIndex() {
    return requireLeaderIndex();
  }

  private RaftHAServer raft(final int server) {
    return getRaftPlugin(server).getRaftHAServer();
  }

  private void awaitLeaderSees(final int leader, final int replica, final boolean capable) {
    Awaitility.await().atMost(Duration.ofSeconds(60)).until(() -> {
      final PeerCapabilityRegistry.Advertisement seen = raft(leader).getPeerCapabilityRegistry().freshAdvertisementOf(peerIdForIndex(replica));
      return seen != null && seen.capabilities().contains(PeerCapabilities.DATABASE_LINKS) == capable;
    });
  }
}
