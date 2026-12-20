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

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.exception.TimeoutException;
import com.arcadedb.gremlin.io.ArcadeIoRegistry;
import com.arcadedb.query.RunningQuery;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.BaseGraphServerTest;
import org.apache.tinkerpop.gremlin.driver.Client;
import org.apache.tinkerpop.gremlin.driver.Cluster;
import org.apache.tinkerpop.gremlin.driver.Result;
import org.apache.tinkerpop.gremlin.structure.io.binary.TypeSerializerRegistry;
import org.apache.tinkerpop.gremlin.util.ser.GraphBinaryMessageSerializerV1;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.io.OutputStreamWriter;
import java.io.PrintWriter;
import java.net.HttpURLConnection;
import java.net.URL;
import java.time.Duration;
import java.util.Base64;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

/**
 * A terminate reaches every pass of a {@code repeat()} loop on every way a statement reaches the server (the Gremlin Server and the
 * HTTP endpoint), and the time limit of the statement does over HTTP, as for the statements of the other languages. The loop is a
 * count of passes in the billions, over a step that touches nothing: left alone it is still running long after the test has stopped it.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class GremlinLoopTerminationServerTest extends AbstractGremlinServerIT {
  private static final String ENDLESS = "g.inject(1).repeat(__.identity()).times(2000000000).count()";
  /** The step every pass of the loop goes through, see {@link #awaitLoopBodyRunning()}. */
  private static final String LOOP_GUARD_STEP = "com.arcadedb.gremlin.ArcadeLoopGuardStep";

  @AfterEach
  @Override
  public void endTest() {
    GlobalConfiguration.SERVER_PLUGINS.setValue("");
    super.endTest();
  }

  @Test
  void aGremlinServerRequestStopsWhenTerminated() throws Exception {
    final Cluster cluster = createCluster();
    try {
      final Client client = cluster.connect();
      final CompletableFuture<List<Result>> running = CompletableFuture.supplyAsync(() -> {
        try {
          return client.submit(ENDLESS).all().get();
        } catch (final Exception e) {
          throw new RuntimeException(e);
        }
      });

      final RunningQuery entry = awaitRunning("gremlin");
      awaitLoopBodyRunning();
      entry.terminate("root");
      assertThatThrownBy(() -> running.get(60, TimeUnit.SECONDS)).hasStackTraceContaining("terminated");
      assertThat(entry.awaitEnd(30_000)).isTrue();
      assertThat(entry.getOutcome()).isEqualTo(RunningQuery.Outcome.TERMINATED);

      // The worker serves the next request
      assertThat(client.submit("g.inject(1).count()").all().get().getFirst().getLong()).isEqualTo(1L);
    } finally {
      cluster.close();
    }
  }

  @Test
  void anHttpCommandStopsWhenTerminated() throws Exception {
    final CompletableFuture<JSONObject> running = CompletableFuture.supplyAsync(() -> {
      try {
        return post(ENDLESS, 400, 599);
      } catch (final Exception e) {
        throw new RuntimeException(e);
      }
    });

    final RunningQuery entry = awaitRunning("http");
    awaitLoopBodyRunning();
    entry.terminate("root");
    final JSONObject answer = running.get(60, TimeUnit.SECONDS);
    assertThat(answer.getString("error")).contains("terminated");
    assertThat(entry.awaitEnd(30_000)).isTrue();
    assertThat(entry.getOutcome()).isEqualTo(RunningQuery.Outcome.TERMINATED);
  }

  @Test
  void anHttpCommandStopsAtTheTimeLimit() throws Exception {
    getServerDatabase(0, getDatabaseName()).getConfiguration().setValue(GlobalConfiguration.COMMAND_TIMEOUT, 300L);

    final CompletableFuture<JSONObject> running = CompletableFuture.supplyAsync(() -> {
      try {
        return post(ENDLESS, 400, 400);
      } catch (final Exception e) {
        throw new RuntimeException(e);
      }
    });

    final JSONObject answer = running.get(60, TimeUnit.SECONDS);
    assertThat(answer.getString("exception")).isEqualTo(TimeoutException.class.getName());
  }

  private RunningQuery awaitRunning(final String protocol) {
    final RunningQuery[] found = new RunningQuery[1];
    await().atMost(Duration.ofSeconds(30)).pollInterval(Duration.ofMillis(20)).until(() -> {
      for (final RunningQuery q : getServer(0).getRunningQueries().getRunning())
        if (protocol.equals(q.getProtocol()) && q.getText() != null && q.getText().contains("2000000000")) {
          found[0] = q;
          return true;
        }
      return false;
    });
    return found[0];
  }

  /**
   * Waits until a thread of this JVM, which hosts the server, runs the body of the {@code repeat()} loop: its stack holds the guard
   * step that ends the body (issue #15378). The registration of the statement happens before the traversal is even compiled, so a
   * terminate sent then is seen by the first check of the traversal, and the test passed without the loop having run once. A
   * fixed sleep after the registration only made that less likely on a fast machine.
   */
  private static void awaitLoopBodyRunning() {
    await().atMost(Duration.ofSeconds(30)).pollInterval(Duration.ofMillis(10)).until(() -> {
      for (final StackTraceElement[] stack : Thread.getAllStackTraces().values())
        for (final StackTraceElement frame : stack)
          if (LOOP_GUARD_STEP.equals(frame.getClassName()))
            return true;
      return false;
    });
  }

  private JSONObject post(final String command, final int minStatus, final int maxStatus) throws Exception {
    final HttpURLConnection connection = (HttpURLConnection) new URL(
        "http://127.0.0.1:" + getServerHttpPort(0) + "/api/v1/command/" + getDatabaseName()).openConnection();
    connection.setRequestMethod("POST");
    connection.setRequestProperty("Authorization",
        "Basic " + Base64.getEncoder().encodeToString(("root:" + BaseGraphServerTest.DEFAULT_PASSWORD_FOR_TESTS).getBytes()));
    connection.setDoOutput(true);
    try {
      final JSONObject payload = new JSONObject().put("language", "gremlin").put("command", command);
      try (final PrintWriter pw = new PrintWriter(new OutputStreamWriter(connection.getOutputStream()))) {
        pw.write(payload.toString());
      }

      final int statusCode = connection.getResponseCode();
      final String response = statusCode < 400 ? readResponse(connection) : readError(connection);
      assertThat(statusCode).as("status of the answer (body=%s)", response).isBetween(minStatus, maxStatus);
      return new JSONObject(response);
    } finally {
      connection.disconnect();
    }
  }

  private Cluster createCluster() {
    final GraphBinaryMessageSerializerV1 serializer = new GraphBinaryMessageSerializerV1(
        new TypeSerializerRegistry.Builder().addRegistry(new ArcadeIoRegistry()));
    return Cluster.build().enableSsl(false).addContactPoint("localhost").port(getGremlinPort())
        .credentials("root", BaseGraphServerTest.DEFAULT_PASSWORD_FOR_TESTS).serializer(serializer).create();
  }
}
