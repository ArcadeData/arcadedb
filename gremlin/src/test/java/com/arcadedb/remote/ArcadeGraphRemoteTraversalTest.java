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
import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.Database;
import com.arcadedb.gremlin.ArcadeGraph;
import com.arcadedb.query.sql.executor.InternalResultSet;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.server.StaticBaseServerTest;
import org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.GraphTraversalSource;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.SocketTimeoutException;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Verifies that ArcadeGraph.traversal() degrades to the embedded fallback when the remote cluster topology
 * is unknown (no leader and no replicas), instead of propagating a NullPointerException from
 * RemoteHttpComponent.getLeaderAddress(). Lives in com.arcadedb.remote so the stub can override the
 * package-private requestClusterConfiguration() and leave leaderServer null. Also verifies which of the two
 * connections the traversal uses according to the scheme the database was opened with.
 */
class ArcadeGraphRemoteTraversalTest {

  /**
   * RemoteDatabase whose cluster configuration is never fetched, so leaderServer stays null and the
   * replica list stays empty - the exact state that triggered the #4550 NPE.
   */
  static class NoLeaderRemoteDatabase extends RemoteDatabase {
    NoLeaderRemoteDatabase() {
      super("localhost", 2480, "test", "root", "test", new ContextConfiguration());
    }

    @Override
    void requestClusterConfiguration() {
      // No-op: leave leaderServer null and replicaServerList empty.
    }
  }

  /**
   * RemoteDatabase with a known leader and no server behind it: statements answer with no rows and transactions are not
   * sent anywhere, so only what {@code ArcadeGraph} does with the Gremlin port is looked at.
   */
  static class KnownLeaderRemoteDatabase extends RemoteDatabase {
    KnownLeaderRemoteDatabase(final String server, final ContextConfiguration configuration) {
      super(server, 1, "test", "root", "test", configuration);
    }

    @Override
    void requestClusterConfiguration() {
      // No-op: there is no server to ask.
    }

    @Override
    public String getLeaderAddress() {
      return "127.0.0.1:1";
    }

    @Override
    public void begin(final Database.TRANSACTION_ISOLATION_LEVEL isolationLevel) {
      // No-op: there is no server to open a transaction on.
    }

    @Override
    protected ResultSet commandUncounted(final String language, final String command, final Map<String, Object> params) {
      return new InternalResultSet();
    }
  }

  @Test
  void httpsDatabaseRunsTraversalsWithoutTheGremlinPort() throws IOException {
    final int gremlinPort = StaticBaseServerTest.allocateFreePorts(1)[0];

    try (final ServerSocket listener = new ServerSocket()) {
      listener.bind(new InetSocketAddress(InetAddress.getLoopbackAddress(), gremlinPort));
      listener.setSoTimeout(500);

      final ContextConfiguration configuration = new ContextConfiguration();
      configuration.setValue(GlobalConfiguration.GREMLIN_CLIENT_PORT, gremlinPort);

      final KnownLeaderRemoteDatabase database = new KnownLeaderRemoteDatabase("https://127.0.0.1", configuration);
      assertThat(database.isHttps()).isTrue();

      try (final ArcadeGraph graph = ArcadeGraph.open(database)) {
        // the traversal source over the HTTP connection is bound to the graph, the Gremlin driver's one to an empty graph
        assertThat(graph.traversal().getGraph()).isSameAs(graph);
        assertThat(graph.traversal().V().count().next()).isZero();

        // a connection made by the traversals above would be waiting in the backlog of the listener
        assertThatThrownBy(listener::accept).isInstanceOf(SocketTimeoutException.class);
      }
    }
  }

  @Test
  void httpDatabaseRunsTraversalsThroughTheGremlinDriver() {
    final KnownLeaderRemoteDatabase database = new KnownLeaderRemoteDatabase("http://127.0.0.1", new ContextConfiguration());
    assertThat(database.isHttps()).isFalse();

    try (final ArcadeGraph graph = ArcadeGraph.open(database)) {
      // the driver connects on the first request, none is made here
      assertThat(graph.traversal().getGraph()).isNotSameAs(graph);
    }
  }

  @Test
  void traversalFallsBackWhenNoLeaderAndNoReplicas() {
    final NoLeaderRemoteDatabase database = new NoLeaderRemoteDatabase();
    assertThat(database.getLeaderAddress()).isNull();
    assertThat(database.getReplicaAddresses()).isEmpty();

    // ArcadeGraph.close() closes the wrapped database, so the try-with-resources covers both.
    try (final ArcadeGraph graph = ArcadeGraph.open(database)) {
      final GraphTraversalSource source = graph.traversal();
      assertThat(source).isNotNull();
    }
  }
}
