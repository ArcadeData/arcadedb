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
package com.arcadedb.server.gremlin;

import com.arcadedb.ContextConfiguration;
import com.arcadedb.GlobalConfiguration;
import com.arcadedb.gremlin.io.ArcadeIoRegistry;
import com.arcadedb.query.sql.executor.QueryAdmissionGate;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.BaseGraphServerTest;
import com.arcadedb.server.security.ServerSecurity;
import org.apache.tinkerpop.gremlin.driver.Client;
import org.apache.tinkerpop.gremlin.driver.Cluster;
import org.apache.tinkerpop.gremlin.driver.RequestOptions;
import org.apache.tinkerpop.gremlin.driver.ResultSet;
import org.apache.tinkerpop.gremlin.driver.exception.ResponseException;
import org.apache.tinkerpop.gremlin.driver.remote.DriverRemoteConnection;
import org.apache.tinkerpop.gremlin.process.traversal.AnonymousTraversalSource;
import org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.GraphTraversalSource;
import org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.__;
import org.apache.tinkerpop.gremlin.structure.io.binary.TypeSerializerRegistry;
import org.apache.tinkerpop.gremlin.util.Tokens;
import org.apache.tinkerpop.gremlin.util.message.ResponseStatusCode;
import org.apache.tinkerpop.gremlin.util.ser.GraphBinaryMessageSerializerV1;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

/**
 * The {@code evaluationTimeout} of the Gremlin Server is the most a request of a user other than the server administrator gets:
 * asking for more, or for 0, is capped at the server value, and asking for less is honoured.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
@Tag("slow")
class GremlinEvaluationTimeoutCapTest extends AbstractGremlinServerIT {
  private static final long   SERVER_TIMEOUT_MS = 3_000L;
  private static final long   ROOT_TIMEOUT_MS   = 6_000L;
  private static final long   LONG_TIMEOUT_MS   = 600_000L;
  private static final long   WAIT_SECONDS      = 30;
  private static final String USER              = "timeoutCapUser";
  private static final String USER_PASSWORD     = "timeoutCapUserPassword";
  private static final String ENDLESS           = ".inject(0).repeat(__.constant(1)).until(__.is(2))";

  @Override
  protected void onServerConfiguration(final ContextConfiguration config) {
    super.onServerConfiguration(config);
    config.setValue("gremlin.evaluationTimeout", String.valueOf(SERVER_TIMEOUT_MS));
    // ONE WORKER, SO THE REQUESTS OF A TEST WAIT FOR EACH OTHER
    config.setValue("gremlin.gremlinPool", "1");
  }

  @BeforeEach
  void createUser() {
    final ServerSecurity security = getServer(0).getSecurity();
    if (!security.existsUser(USER))
      security.createUser(new JSONObject().put("name", USER).put("password", security.encodePassword(USER_PASSWORD))
          .put("databases", new JSONObject().put(getDatabaseName(), new JSONArray().put("admin"))));
  }

  @AfterEach
  @Override
  public void endTest() {
    final ServerSecurity security = getServer(0).getSecurity();
    if (security.existsUser(USER))
      security.dropUser(USER);
    super.endTest();
  }

  @Test
  void theRequestArgumentIsCappedAtTheServerTimeout() throws Exception {
    final Cluster cluster = createCluster(USER, USER_PASSWORD);
    try {
      final GraphTraversalSource g = AnonymousTraversalSource.traversal()
          .withRemote(DriverRemoteConnection.using(cluster, getDatabaseName()));
      final Client client = cluster.connect();

      for (final long requested : new long[] { 0L, -1L, LONG_TIMEOUT_MS }) {
        assertTimesOut(CompletableFuture.supplyAsync(
            () -> g.with(Tokens.ARGS_EVAL_TIMEOUT, requested).inject(0).repeat(__.constant(1)).until(__.is(2)).toList()));
        assertTimesOut(client.submitAsync("g" + ENDLESS, options().timeout(requested).create()).thenCompose(ResultSet::all));
      }

      // THE WORKER SERVES THE NEXT REQUEST
      assertThat(g.V().count().next()).isNotNull();
    } finally {
      cluster.close();
    }
  }

  @Test
  void theTimeoutInTheScriptTextIsCappedAtTheServerTimeout() throws Exception {
    final Cluster cluster = createCluster(USER, USER_PASSWORD);
    try {
      final Client client = cluster.connect();

      for (final String requested : new String[] { "0", LONG_TIMEOUT_MS + "L" })
        assertTimesOut(client.submitAsync("g.with('evaluationTimeout', " + requested + ")" + ENDLESS, options().create())
            .thenCompose(ResultSet::all));

      assertThat(client.submit("g.with('evaluationTimeout', 0).V().count()", options().create()).all()
          .get(WAIT_SECONDS, TimeUnit.SECONDS)).hasSize(1);
    } finally {
      cluster.close();
    }
  }

  @Test
  void theCapCountsTheTimeSpentWaitingForAWorker() throws Exception {
    final Cluster cluster = createCluster(USER, USER_PASSWORD);
    try {
      final Client client = cluster.connect();
      // ONE AFTER THE OTHER ON THE ONLY WORKER, THEY WOULD NEED 16 TIMES THE SERVER TIMEOUT, WELL PAST THE WAIT BELOW
      final int requests = 16;

      final CompletableFuture<?>[] running = new CompletableFuture<?>[requests];
      for (int i = 0; i < requests; i++)
        running[i] = client.submitAsync("g" + ENDLESS, options().timeout(0L).create()).thenCompose(ResultSet::all);

      assertThatThrownBy(() -> CompletableFuture.allOf(running).get(WAIT_SECONDS, TimeUnit.SECONDS))
          .isNotInstanceOf(TimeoutException.class);
      for (final CompletableFuture<?> request : running)
        assertTimesOut(request);
    } finally {
      cluster.close();
    }
  }

  @Test
  void aTraversalRequestThatWaitedPastTheTimeoutIsNotEvaluated() throws Exception {
    final Cluster rootCluster = createCluster("root", BaseGraphServerTest.DEFAULT_PASSWORD_FOR_TESTS);
    final Cluster cluster = createCluster(USER, USER_PASSWORD);
    try {
      final GraphTraversalSource g = AnonymousTraversalSource.traversal()
          .withRemote(DriverRemoteConnection.using(cluster, getDatabaseName()));
      final long before = g.V().count().next();

      // THE ADMINISTRATOR HOLDS THE ONLY WORKER FOR LONGER THAN THE SERVER TIMEOUT
      final CompletableFuture<?> holding = rootCluster.connect()
          .submitAsync("g" + ENDLESS, options().timeout(ROOT_TIMEOUT_MS).create()).thenCompose(ResultSet::all);
      await().atMost(Duration.ofSeconds(WAIT_SECONDS)).pollInterval(Duration.ofMillis(20))
          .until(() -> getServer(0).getRunningQueries().getRunning().stream().anyMatch(q -> "root".equals(q.getUser())));

      final CompletableFuture<?> waiting = CompletableFuture.supplyAsync(
          () -> g.with(Tokens.ARGS_EVAL_TIMEOUT, 0L).addV("V1").toList());

      assertThatThrownBy(() -> waiting.get(WAIT_SECONDS, TimeUnit.SECONDS)).rootCause()
          .isInstanceOfSatisfying(ResponseException.class,
              e -> assertThat(e.getResponseStatusCode()).isEqualTo(ResponseStatusCode.SERVER_ERROR_TIMEOUT));
      assertTimesOut(holding);
      assertThat(g.V().count().next()).isEqualTo(before);
    } finally {
      cluster.close();
      rootCluster.close();
    }
  }

  @Test
  void theWaitForAnAdmissionSlotEndsAtTheServerTimeout() throws Exception {
    final Cluster cluster = createCluster(USER, USER_PASSWORD);
    try {
      final Client client = cluster.connect();
      GlobalConfiguration.QUERY_MAX_CONCURRENT.setValue(1);
      GlobalConfiguration.QUERY_QUEUE_TIMEOUT.setValue(LONG_TIMEOUT_MS);
      // THE TEST HOLDS THE ONLY SLOT, SO THE REQUEST CAN ONLY WAIT FOR IT
      try (final QueryAdmissionGate.Ticket ignored = QueryAdmissionGate.getInstance().admit()) {
        final CompletableFuture<?> request = client.submitAsync("g.V().count()", options().timeout(0L).create())
            .thenCompose(ResultSet::all);
        // THE ANSWER COMES FROM THE WAIT FOR THE SLOT, ENDED BEFORE THE QUEUE'S OWN TIMEOUT
        assertThatThrownBy(() -> request.get(WAIT_SECONDS, TimeUnit.SECONDS))
            .hasStackTraceContaining("interrupted while waiting in the queue");
      }
    } finally {
      GlobalConfiguration.QUERY_MAX_CONCURRENT.reset();
      GlobalConfiguration.QUERY_QUEUE_TIMEOUT.reset();
      cluster.close();
    }
  }

  @Test
  void aShorterTimeoutIsHonoured() throws Exception {
    final Cluster cluster = createCluster(USER, USER_PASSWORD);
    try {
      final Client client = cluster.connect();

      // THE ANSWER NAMES THE TIMEOUT THAT WAS APPLIED
      final CompletableFuture<?> request = client.submitAsync("g" + ENDLESS, options().timeout(500L).create())
          .thenCompose(ResultSet::all);
      assertThatThrownBy(() -> request.get(WAIT_SECONDS, TimeUnit.SECONDS)).hasStackTraceContaining("threshold of 500 ms");
      assertThat(client.submit("g.V().count()", options().timeout(500L).create()).all().get(WAIT_SECONDS, TimeUnit.SECONDS))
          .hasSize(1);
    } finally {
      cluster.close();
    }
  }

  @Test
  void theServerAdministratorKeepsTheRequestedTimeout() throws Exception {
    final Cluster cluster = createCluster("root", BaseGraphServerTest.DEFAULT_PASSWORD_FOR_TESTS);
    try {
      final Client client = cluster.connect();

      final long started = System.nanoTime();
      assertTimesOut(client.submitAsync("g" + ENDLESS, options().timeout(ROOT_TIMEOUT_MS).create()).thenCompose(ResultSet::all));
      assertThat(Duration.ofNanos(System.nanoTime() - started).toMillis()).isGreaterThan(SERVER_TIMEOUT_MS + 1_000L);
    } finally {
      cluster.close();
    }
  }

  private static void assertTimesOut(final CompletableFuture<?> request) {
    // TinkerPop answers a traversal and a script that ran out of time with different messages
    assertThatThrownBy(() -> request.get(WAIT_SECONDS, TimeUnit.SECONDS)).hasStackTraceContaining("evaluationTimeout");
  }

  private static RequestOptions.Builder options() {
    return RequestOptions.build().language("gremlin-lang");
  }

  private Cluster createCluster(final String user, final String password) {
    final GraphBinaryMessageSerializerV1 serializer = new GraphBinaryMessageSerializerV1(
        new TypeSerializerRegistry.Builder().addRegistry(new ArcadeIoRegistry()));
    return Cluster.build().enableSsl(false).addContactPoint("localhost").port(getGremlinPort())
        .credentials(user, password).serializer(serializer).create();
  }
}
