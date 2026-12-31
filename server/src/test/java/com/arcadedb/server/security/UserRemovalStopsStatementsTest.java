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
package com.arcadedb.server.security;

import com.arcadedb.database.Database;
import com.arcadedb.query.RunningQuery;
import com.arcadedb.query.RunningQueryRegistry;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.BaseGraphServerTest;
import com.arcadedb.server.ServerControlPlane;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.net.Socket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * Removing a user, or an API token, stops the statements it has running or queued, whether or not a client waits for them, and
 * its background jobs. A password change does not. A command nobody waits for is listed and can be terminated like any other.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
@Timeout(value = 5, unit = TimeUnit.MINUTES)
class UserRemovalStopsStatementsTest extends BaseGraphServerTest {
  private static final String USER        = "report-writer";
  private static final String PASSWORD    = "reportwriter17";
  private static final String GROUP       = "reportWriters";
  /** Commits one record every 50 ms, for ten minutes when it is left alone. */
  private static final String LONG_SCRIPT =
      "LET i = 0; WHILE ($i < 12000) { SLEEP 50; BEGIN; INSERT INTO Entry SET n = $i; COMMIT; LET i = $i + 1; }";

  private final HttpClient client = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).connectTimeout(Duration.ofSeconds(10)).build();

  private ServerSecurity       security;
  private RunningQueryRegistry registry;
  private Database             database;

  @Override
  protected int getServerCount() {
    return 1;
  }

  @BeforeEach
  void createUser() {
    security = getServer(0).getSecurity();
    registry = getServer(0).getRunningQueries();
    database = getServerDatabase(0, getDatabaseName());
    database.command("sql", "CREATE DOCUMENT TYPE Entry").close();
    database.command("sql", "CREATE VERTEX TYPE Job").close();
    // One worker: a command submitted behind a long one is then queued for certain
    database.async().setParallelLevel(1);

    ServerSecurityTestAccess.databaseGroups(security, getDatabaseName()).put(GROUP, new JSONObject()//
        .put("resultSetLimit", -1L).put("readTimeout", -1L).put("access", new JSONArray())//
        .put("types", new JSONObject().put("*", new JSONObject().put("access",
            new JSONArray().put("createRecord").put("readRecord").put("updateRecord").put("deleteRecord")))));
    security.saveGroups();
    addUser();
  }

  @AfterEach
  void removeUser() {
    for (final RunningQuery query : registry.getRunning())
      query.terminate("test");
    if (security.existsUser(USER))
      security.dropUser(USER);
    ServerSecurityTestAccess.databaseGroups(security, getDatabaseName()).remove(GROUP);
    security.saveGroups();
  }

  @Test
  void aCommandNobodyWaitsForIsListedAndCanBeTerminated() throws Exception {
    assertThat(command(basic(), LONG_SCRIPT, false).statusCode()).isEqualTo(202);

    final ServerControlPlane controlPlane = new ServerControlPlane(getServer(0));
    final ServerSecurityUser root = security.getUser("root");
    final JSONArray queries = controlPlane.listQueries(root, getDatabaseName(), null);
    assertThat(queries.length()).isEqualTo(1);
    assertThat(queries.getJSONObject(0).getString("user")).isEqualTo(USER);

    final JSONObject answer = controlPlane.terminateQuery(root, queries.getJSONObject(0).getString("id"), 30_000);
    assertThat(answer.getString("status")).isEqualTo("terminated");
    assertThat(controlPlane.listQueries(root, getDatabaseName(), null).length()).isZero();
    assertNothingIsWrittenAnyMore();
  }

  @Test
  void theCommandsNobodyWaitsForStopWithTheirUser() throws Exception {
    assertThat(command(basic(), LONG_SCRIPT, false).statusCode()).isEqualTo(202);
    assertThat(command(basic(), "INSERT INTO Entry SET n = -1;", false).statusCode()).isEqualTo(202);
    assertThat(registry.getRunning()).hasSize(2);
    await().atMost(Duration.ofSeconds(30)).until(() -> count("Entry") > 0);

    assertThat(security.dropUser(USER)).isTrue();

    awaitNothingRuns();
    assertNothingIsWrittenAnyMore();
    try (final ResultSet result = database.query("sql", "SELECT FROM Entry WHERE n = -1")) {
      assertThat(result.hasNext()).as("the queued command never ran").isFalse();
    }
  }

  @Test
  void aCommandAClientWaitsForStopsWithItsUser() throws Exception {
    final CompletableFuture<HttpResponse<String>> response = client.sendAsync(request(basic(), LONG_SCRIPT, true, null),
        HttpResponse.BodyHandlers.ofString());
    awaitRunning();

    security.dropUser(USER);

    assertThat(response.get(60, TimeUnit.SECONDS).statusCode()).isEqualTo(409);
    awaitNothingRuns();
  }

  /** The rollback of the session waits for the statement that runs in it, so the statement has to be stopped first. */
  @Test
  void theRemovalOfAUserWithAStatementRunningInASessionEnds() throws Exception {
    final HttpResponse<String> begin = client.send(
        HttpRequest.newBuilder(URI.create(getServerHttpUrl(0, "/api/v1/begin/" + getDatabaseName()))).header("Authorization", basic())
            .POST(HttpRequest.BodyPublishers.noBody()).build(), HttpResponse.BodyHandlers.ofString());
    final String session = begin.headers().firstValue("arcadedb-session-id").orElseThrow();
    final CompletableFuture<HttpResponse<String>> response = client.sendAsync(
        request(basic(), "LET i = 0; WHILE ($i < 6000) { SLEEP 100; LET i = $i + 1; }", true, session), HttpResponse.BodyHandlers.ofString());
    awaitRunning();

    assertThat(CompletableFuture.supplyAsync(() -> security.dropUser(USER)).get(60, TimeUnit.SECONDS)).isTrue();

    assertThat(response.get(60, TimeUnit.SECONDS).statusCode()).isEqualTo(409);
    assertThat(getServer(0).getHttpServer().getSessionManager().isSessionRegistered(session)).isFalse();
  }

  /** The user is read with the headers of the request, and the statement is listed only once its body has been received. */
  @Test
  void aRequestStillBeingReceivedWhenItsUserIsRemovedDoesNotRun() throws Exception {
    final byte[] body = body("INSERT INTO Entry SET n = -2;", true).getBytes(StandardCharsets.UTF_8);
    try (final Socket socket = new Socket("localhost", getServerHttpPort(0))) {
      socket.setSoTimeout(60_000);
      final OutputStream out = socket.getOutputStream();
      out.write(("POST /api/v1/command/" + getDatabaseName() + " HTTP/1.1\r\nHost: localhost\r\nAuthorization: " + basic()
          + "\r\nContent-Type: application/json\r\nContent-Length: " + body.length + "\r\n\r\n").getBytes(StandardCharsets.UTF_8));
      out.write(body, 0, 10);
      out.flush();
      // The user is authenticated before the body is read
      await().atMost(Duration.ofSeconds(60)).until(UserRemovalStopsStatementsTest::isABodyBeingRead);

      security.dropUser(USER);
      out.write(body, 10, body.length - 10);
      out.flush();

      final BufferedReader reader = new BufferedReader(new InputStreamReader(socket.getInputStream(), StandardCharsets.UTF_8));
      assertThat(reader.readLine()).startsWith("HTTP/1.1 409");
    }
    assertThat(count("Entry")).isZero();
  }

  @Test
  void aPasswordChangeDoesNotStopTheStatements() throws Exception {
    assertThat(command(basic(), LONG_SCRIPT, false).statusCode()).isEqualTo(202);
    final RunningQuery query = awaitRunning();

    security.updateUser(userDocument("anotherpassword17"));

    assertThat(query.isTerminated()).isFalse();
    final long written = count("Entry");
    await().atMost(Duration.ofSeconds(30)).until(() -> count("Entry") > written);
  }

  /** The replicated list is installed by a thread that must not wait: the statements are stopped by another one. */
  @Test
  void aReplicatedRemovalStopsTheStatementsFromAnotherThread() throws Exception {
    assertThat(command(basic(), LONG_SCRIPT, false).statusCode()).isEqualTo(202);
    final RunningQuery query = awaitRunning();
    final AtomicReference<Thread> stoppedBy = new AtomicReference<>();
    query.onTerminate(() -> stoppedBy.set(Thread.currentThread()));

    final JSONArray users = new JSONArray();
    for (final Object user : new JSONArray(security.getUsersJsonPayload()).toList())
      if (!USER.equals(((Map<?, ?>) user).get("name")))
        users.put(security.getUser((String) ((Map<?, ?>) user).get("name")).toJSON());
    security.applyReplicatedUsers(users.toString());

    awaitNothingRuns();
    assertThat(stoppedBy.get()).isNotNull().isNotSameAs(Thread.currentThread());
    assertThat(query.getTerminatedBy()).isEqualTo(RunningQueryRegistry.USER_REMOVAL);
    assertNothingIsWrittenAnyMore();
  }

  @Test
  void aUserCreatedAgainWorksAsBefore() throws Exception {
    security.dropUser(USER);
    addUser();
    assertThat(command(basic(), "INSERT INTO Entry SET n = 1;", true).statusCode()).isEqualTo(200);
    assertThat(count("Entry")).isEqualTo(1);
  }

  @Test
  void theStatementsOfADeletedApiTokenStop() throws Exception {
    final JSONObject permissions = new JSONObject().put("types", new JSONObject().put("*", new JSONObject().put("access",
        new JSONArray().put("createRecord").put("readRecord"))));
    final String token = security.createApiTokenClusterWide("nightly", getDatabaseName(), 0, permissions).getString("token");
    final String other = security.createApiTokenClusterWide("hourly", getDatabaseName(), 0, permissions).getString("token");
    try {
      assertThat(command("Bearer " + token, LONG_SCRIPT, false).statusCode()).isEqualTo(202);
      awaitRunning();

      assertThat(security.deleteApiTokenClusterWide(ApiTokenConfiguration.hashToken(other))).isTrue();
      Thread.sleep(500);
      assertThat(registry.getRunning()).hasSize(1).noneMatch(RunningQuery::isTerminated);

      assertThat(security.deleteApiTokenClusterWide(ApiTokenConfiguration.hashToken(token))).isTrue();
      awaitNothingRuns();
      assertNothingIsWrittenAnyMore();
    } finally {
      for (final JSONObject left : security.getApiTokenConfiguration().listTokens())
        security.getApiTokenConfiguration().deleteToken(left.getString("tokenHash"));
    }
  }

  /** An expired token authenticates nobody, but what it started before may still be running when it is deleted. */
  @Test
  void theStatementsOfAnExpiredApiTokenStopWhenItIsDeleted() throws Exception {
    final JSONObject permissions = new JSONObject().put("types", new JSONObject().put("*", new JSONObject().put("access",
        new JSONArray().put("createRecord").put("readRecord"))));
    final long expiresAt = System.currentTimeMillis() + 5_000;
    final String token = security.createApiTokenClusterWide("shortly", getDatabaseName(), expiresAt, permissions).getString("token");
    assertThat(command("Bearer " + token, LONG_SCRIPT, false).statusCode()).isEqualTo(202);
    final RunningQuery query = awaitRunning();
    await().atMost(Duration.ofSeconds(30)).until(() -> System.currentTimeMillis() > expiresAt);
    assertThat(query.isTerminated()).isFalse();

    assertThat(security.deleteApiTokenClusterWide(ApiTokenConfiguration.hashToken(token))).isTrue();
    awaitNothingRuns();
    assertThat(query.isUserRemoved()).isTrue();
  }

  @Test
  void theBackgroundJobsOfARemovedUserAreCancelled() throws Exception {
    final HttpResponse<String> started = client.send(HttpRequest.newBuilder(
            URI.create(getServerHttpUrl(0, "/api/v1/command/" + getDatabaseName()))).header("Authorization", basic())
        .POST(HttpRequest.BodyPublishers.ofString(new JSONObject().put("language", "opencypher")
            .put("command", "CALL apoc.periodic.repeat('counter', 'CREATE (:Job)', 1) YIELD name RETURN name").toString())).build(),
        HttpResponse.BodyHandlers.ofString());
    assertThat(started.statusCode()).as(started.body()).isEqualTo(200);
    await().atMost(Duration.ofSeconds(30)).until(() -> count("Job") >= 2);

    security.dropUser(USER);
    // The name is in use again: the job of the removed user is not the one of the new user
    addUser();

    try (final ResultSet jobs = database.query("opencypher", "CALL apoc.periodic.list() YIELD name RETURN name")) {
      assertThat(jobs.hasNext()).isFalse();
    }
    awaitNothingRuns();
    final long created = count("Job");
    Thread.sleep(2_500);
    assertThat(count("Job")).isEqualTo(created);
  }

  private void addUser() {
    security.createUser(userDocument(PASSWORD));
  }

  private JSONObject userDocument(final String password) {
    return new JSONObject().put("name", USER).put("password", security.encodePassword(password))
        .put("databases", new JSONObject().put(getDatabaseName(), new JSONArray().put(GROUP)));
  }

  private static String basic() {
    return "Basic " + Base64.getEncoder().encodeToString((USER + ":" + PASSWORD).getBytes(StandardCharsets.UTF_8));
  }

  private HttpResponse<String> command(final String authorization, final String script, final boolean awaitResponse) throws Exception {
    return client.send(request(authorization, script, awaitResponse, null), HttpResponse.BodyHandlers.ofString());
  }

  private HttpRequest request(final String authorization, final String script, final boolean awaitResponse, final String session) {
    final HttpRequest.Builder builder = HttpRequest.newBuilder(URI.create(getServerHttpUrl(0, "/api/v1/command/" + getDatabaseName())))
        .header("Authorization", authorization).header("Content-Type", "application/json")
        .POST(HttpRequest.BodyPublishers.ofString(body(script, awaitResponse)));
    if (session != null)
      builder.header("arcadedb-session-id", session);
    return builder.build();
  }

  private static String body(final String script, final boolean awaitResponse) {
    return new JSONObject().put("language", "sqlscript").put("command", script).put("awaitResponse", awaitResponse).toString();
  }

  private RunningQuery awaitRunning() {
    await().atMost(Duration.ofSeconds(30)).until(() -> {
      final List<RunningQuery> running = registry.getRunning();
      if (running.size() != 1)
        return false;
      // Null until the request has described its statement
      final String text = running.getFirst().getText();
      return text != null && text.startsWith("LET i");
    });
    return registry.getRunning().getFirst();
  }

  private static boolean isABodyBeingRead() {
    for (final StackTraceElement[] stack : Thread.getAllStackTraces().values())
      for (final StackTraceElement frame : stack)
        if ("readRequestBody".equals(frame.getMethodName()))
          return true;
    return false;
  }

  private void awaitNothingRuns() {
    await().atMost(Duration.ofSeconds(60)).until(() -> registry.size() == 0);
  }

  private void assertNothingIsWrittenAnyMore() throws InterruptedException {
    final long written = count("Entry");
    Thread.sleep(500);
    assertThat(count("Entry")).isEqualTo(written);
  }

  private long count(final String type) {
    return database.countType(type, false);
  }
}
