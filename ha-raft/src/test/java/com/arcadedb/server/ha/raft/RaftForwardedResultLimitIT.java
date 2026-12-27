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
package com.arcadedb.server.ha.raft;

import com.arcadedb.ContextConfiguration;
import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseContext;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.ProtocolContext;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.ForwardedRequestIdContext;

import org.junit.jupiter.api.Test;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.Base64;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A write that a follower forwards to the leader answers with all its rows: the default row limit of the HTTP endpoint, which
 * the forward goes through, is for HTTP clients that state no limit, not for the node. The hard ceiling of a response still
 * holds: a larger answer is cut there, and the write is not refused for it.
 */
class RaftForwardedResultLimitIT extends BaseRaftHATest {
  private static final int DEFAULT_LIMIT = 10;
  private static final int CEILING       = 100;
  private static final int ROWS          = 30;

  @Override
  protected int getServerCount() {
    return 3;
  }

  @Override
  protected void onServerConfiguration(final ContextConfiguration config) {
    super.onServerConfiguration(config);
    config.setValue(GlobalConfiguration.SERVER_HTTP_QUERY_DEFAULT_LIMIT, DEFAULT_LIMIT);
    config.setValue(GlobalConfiguration.SERVER_HTTP_QUERY_MAX_RESULT_ROWS, CEILING);
  }

  @Test
  void aForwardedWriteAnswersAllItsRows() {
    final int leader = findLeaderIndex();
    final Database follower = createRows(leader, "Cut", ROWS);

    assertThat(count(follower, "sql", "UPDATE Cut SET n = n + 1 RETURN AFTER")).as("UPDATE").isEqualTo(ROWS);
    assertThat(count(follower, "sqlScript", "UPDATE Cut SET n = n + 1; SELECT FROM Cut;")).as("script").isEqualTo(ROWS);
    assertThat(count(follower, "opencypher", "MATCH (v:Cut) SET v.n = v.n + 1 RETURN v.n")).as("Cypher").isEqualTo(ROWS);
    assertThat(count(follower, "sql", "INSERT INTO Cut RETURN @this FROM SELECT n FROM Cut")).as("INSERT")
        .isEqualTo(ROWS);
  }

  @Test
  void aForwardedWriteOverTheCeilingIsAppliedAndItsAnswerCutThere() {
    final int leader = findLeaderIndex();
    final Database follower = createRows(leader, "Over", CEILING + 1);

    assertThat(count(follower, "sql", "UPDATE Over SET n = 1000 RETURN AFTER")).isEqualTo(CEILING);
    assertThat(count(follower, "sqlScript", "UPDATE Over SET n = 2000; SELECT FROM Over;")).isEqualTo(CEILING);

    for (int i = 0; i < getServerCount(); i++)
      waitForReplicationIsCompleted(i);
    // counted by the engine, which no response limit reaches
    assertThat(getServerDatabase(leader, getDatabaseName()).query("sql", "SELECT count(*) AS c FROM Over WHERE n = 2000").next()
        .<Long>getProperty("c")).isEqualTo(CEILING + 1L);
  }

  @Test
  void aForwardedWriteAnswersAllItsRowsWithTheCeilingDisabled() {
    final int leader = findLeaderIndex();
    final Database follower = createRows(leader, "Open", CEILING + 1);
    final ContextConfiguration config = getServer(leader).getConfiguration();
    config.setValue(GlobalConfiguration.SERVER_HTTP_QUERY_MAX_RESULT_ROWS, -1);
    try {
      assertThat(count(follower, "sql", "UPDATE Open SET n = n + 1 RETURN AFTER")).isEqualTo(CEILING + 1);
    } finally {
      config.setValue(GlobalConfiguration.SERVER_HTTP_QUERY_MAX_RESULT_ROWS, CEILING);
    }
  }

  @Test
  void aRetryThroughAFollowerWithAnotherCeilingDoesNotRunTheWriteAgain() {
    final int leader = findLeaderIndex();
    createRows(leader, "Once", 1);
    final int first = leader == 0 ? 1 : 0;
    final int second = 3 - leader - first;
    final ContextConfiguration config = getServer(second).getConfiguration();
    config.setValue(GlobalConfiguration.SERVER_HTTP_QUERY_MAX_RESULT_ROWS, CEILING / 2);
    try {
      for (final int node : new int[] { first, second }) {
        // what the HTTP handler publishes for a request with an X-Request-Id
        ForwardedRequestIdContext.set("retry-15996");
        count(getServerDatabase(node, getDatabaseName()), "sql", "UPDATE Once SET n = n + 1 RETURN AFTER");
      }
    } finally {
      ForwardedRequestIdContext.clear();
      config.setValue(GlobalConfiguration.SERVER_HTTP_QUERY_MAX_RESULT_ROWS, CEILING);
    }

    assertThat(getServerDatabase(leader, getDatabaseName()).query("sql", "SELECT n FROM Once").next().<Integer>getProperty("n"))
        .isEqualTo(1);
  }

  @Test
  void aLimitOfTheCommandAboveTheCeilingIsRefusedAndNothingIsWritten() {
    final int leader = findLeaderIndex();
    final Database follower = createRows(leader, "Stated", CEILING + 1);

    assertThatThrownBy(() -> count(follower, "sql", "UPDATE Stated SET n = 1000 RETURN AFTER LIMIT " + CEILING * 10))
        .hasStackTraceContaining(GlobalConfiguration.SERVER_HTTP_QUERY_MAX_RESULT_ROWS.getKey());

    assertThat(getServerDatabase(leader, getDatabaseName()).query("sql", "SELECT count(*) AS c FROM Stated WHERE n = 1000").next()
        .<Long>getProperty("c")).isZero();
  }

  /** Issue #16079: without an X-Request-Id the follower dropped the request's limit, and said that nothing was cut. */
  @Test
  void anHttpClientGetsTheSameAnswerFromAFollowerAsFromTheLeader() throws Exception {
    final int leader = findLeaderIndex();
    createRows(leader, "Http", ROWS);
    final String update = "UPDATE Http SET n = n + 1 RETURN AFTER";

    for (final int node : new int[] { leader, leader == 0 ? 1 : 0 })
      for (final String requestId : new String[] { null, "limit-16079-" + node }) {
        final String as = (node == leader ? "leader" : "follower") + ", X-Request-Id " + requestId;
        assertAnswer(as, postCommand(node, update, 50, requestId), ROWS, false);
        assertAnswer(as, postCommand(node, update, -1, requestId), ROWS, false);
        assertAnswer(as, postCommand(node, update, 5, requestId), 5, true);
        assertAnswer(as, postCommand(node, update, null, requestId), DEFAULT_LIMIT, true);
      }
  }

  @Test
  void anHttpClientOfAFollowerIsRefusedAnAnswerOverTheCeilingAndNothingIsWritten() throws Exception {
    final int leader = findLeaderIndex();
    createRows(leader, "HttpOver", CEILING + 1);

    for (final int node : new int[] { leader, leader == 0 ? 1 : 0 })
      for (final String requestId : new String[] { null, "ceiling-16079-" + node }) {
        final HttpResponse<String> response = postCommand(node, "UPDATE HttpOver SET n = 1000 RETURN AFTER", -1, requestId);
        assertThat(response.statusCode()).isEqualTo(413);
        assertThat(new JSONObject(response.body()).getString("exceptionArgs")).isEqualTo(String.valueOf(CEILING));
      }

    assertThat(getServerDatabase(leader, getDatabaseName()).query("sql", "SELECT count(*) AS c FROM HttpOver WHERE n = 1000").next()
        .<Long>getProperty("c")).isZero();
  }

  /** A forward that is not the client's whole request, as in a session: the node serving the client applies the limit itself. */
  @Test
  void aRebuiltForwardForAnHttpClientAnswersAllItsRows() {
    final int leader = findLeaderIndex();
    final int node = leader == 0 ? 1 : 0;
    final Database follower = createRows(leader, "Web", ROWS);
    // what an HTTP worker carries: its protocol, and the authenticated user without which nothing is forwarded for it
    final DatabaseContext.DatabaseContextTL context = DatabaseContext.INSTANCE.init((DatabaseInternal) follower);
    context.setCurrentUser(getServer(node).getSecurity().getUser("root").getDatabaseUser((DatabaseInternal) follower));
    final String protocol = ProtocolContext.get();
    ProtocolContext.set("http");
    try {
      assertThat(count(follower, "sql", "UPDATE Web SET n = n + 1 RETURN AFTER")).isEqualTo(ROWS);
    } finally {
      ProtocolContext.set(protocol);
      context.setCurrentUser(null);
    }
  }

  private static void assertAnswer(final String as, final HttpResponse<String> response, final int rows, final boolean truncated) {
    assertThat(response.statusCode()).as(as).isEqualTo(200);
    final JSONObject answer = new JSONObject(response.body());
    assertThat(answer.getJSONArray("result").length()).as(as).isEqualTo(rows);
    assertThat(answer.getBoolean("truncated")).as(as).isEqualTo(truncated);
  }

  private HttpResponse<String> postCommand(final int node, final String command, final Integer limit, final String requestId)
      throws Exception {
    final JSONObject body = new JSONObject().put("language", "sql").put("command", command);
    if (limit != null)
      body.put("limit", limit);
    final HttpRequest.Builder request = HttpRequest.newBuilder(
            URI.create(getServerHttpUrl(node, "/api/v1/command/" + getDatabaseName())))//
        .header("Content-Type", "application/json")//
        .header("Authorization",
            "Basic " + Base64.getEncoder().encodeToString(("root:" + DEFAULT_PASSWORD_FOR_TESTS).getBytes()));
    if (requestId != null)
      request.header("X-Request-Id", requestId);
    try (final HttpClient client = HttpClient.newHttpClient()) {
      return client.send(request.POST(HttpRequest.BodyPublishers.ofString(body.toString())).build(),
          HttpResponse.BodyHandlers.ofString());
    }
  }

  /** Creates a vertex type with {@code rows} records on the leader and returns the database of a follower. */
  private Database createRows(final int leader, final String type, final int rows) {
    final Database database = getServerDatabase(leader, getDatabaseName());
    database.command("sql", "CREATE VERTEX TYPE " + type);
    database.transaction(() -> {
      for (int i = 0; i < rows; i++)
        database.newVertex(type).set("n", i).save();
    });
    for (int i = 0; i < getServerCount(); i++)
      waitForReplicationIsCompleted(i);
    return getServerDatabase(leader == 0 ? 1 : 0, getDatabaseName());
  }

  private static int count(final Database database, final String language, final String command) {
    int rows = 0;
    try (final ResultSet result = database.command(language, command)) {
      for (; result.hasNext(); result.next())
        rows++;
    }
    return rows;
  }
}
