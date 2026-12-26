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
package com.arcadedb.server.http.handler;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.Database;
import com.arcadedb.exception.HeapLimitExceededException;
import com.arcadedb.exception.QueryHeapBudgetExceededException;
import com.arcadedb.exception.TimeoutException;
import com.arcadedb.query.sql.executor.QueryHeapBudget;
import com.arcadedb.query.sql.executor.QueryHeapTracker;
import com.arcadedb.query.sql.executor.ResultInternal;
import com.arcadedb.serializer.JsonEncodingBudget;
import com.arcadedb.serializer.JsonSerializer;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.BaseGraphServerTest;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.Collections;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The answer of a buffered query (POST /command, POST /query, GET /query) is held in the heap until it has been sent, so it takes
 * its share of the heap budget all the queries of the JVM share: a response that does not fit is refused, the server keeps
 * serving, and every reservation is given back once the response is gone. The streamed encoding holds one row at a time. A query
 * refused its share is answered 503.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class HttpResponseHeapBudgetTest extends BaseGraphServerTest {
  private static final int        ROWS           = 300;
  private static final int        PAYLOAD_CHARS  = 24 * 1024;
  private static final long       MB             = 1024 * 1024;
  private static final String     SELECT_ALL     = "SELECT FROM Doc";
  private static final String     NDJSON         = "application/x-ndjson";
  private static final HttpClient HTTP           = HttpClient.newHttpClient();
  private static final String[]   SERIALIZERS    = { "record", "studio", "graph", "" };

  @AfterEach
  void resetBudget() {
    GlobalConfiguration.QUERY_MAX_HEAP_RAM.reset();
  }

  @Test
  void aBufferedResponseThatDoesNotFitTheBudgetIsRefusedWhileAStreamedOneIsServed() throws Exception {
    createDocuments();

    final long baseline = QueryHeapBudget.getReservedBytes();
    GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(baseline / MB + 16);

    // Other queries hold all the budget but 512KB
    final QueryHeapTracker others = new QueryHeapTracker();
    others.charge(QueryHeapTracker.UNRESERVED_BYTES + QueryHeapBudget.getLimitBytes() - QueryHeapBudget.getReservedBytes() - MB / 2,
        "other queries");
    try {
      for (final String serializer : SERIALIZERS) {
        assertRefusedAsBusy(postCommand(requestOf(SELECT_ALL, serializer), "application/json"), "POST /command " + serializer);
        assertRefusedAsBusy(postQuery(requestOf(SELECT_ALL, serializer), "application/json"), "POST /query " + serializer);
      }
      assertRefusedAsBusy(get(SELECT_ALL, "application/json"), "GET /query");

      // The server is still serving: a small answer fits what is left of the budget, and so does the same query streamed
      final HttpResponse<String> small = postQuery(requestOf("SELECT FROM Doc LIMIT 3", "record"), "application/json");
      assertThat(small.statusCode()).as(small.body()).isEqualTo(200);
      assertThat(new JSONObject(small.body()).getJSONArray("result").length()).isEqualTo(3);

      final List<HttpResponse<String>> streamedAnswers = List.of(postQuery(requestOf(SELECT_ALL, "record"), NDJSON),
          postCommand(requestOf(SELECT_ALL, "record"), NDJSON), get(SELECT_ALL, NDJSON));
      for (final HttpResponse<String> streamed : streamedAnswers) {
        assertThat(streamed.statusCode()).as(abbreviate(streamed.body())).isEqualTo(200);
        // one line per row, and the trailer
        assertThat(streamed.body().lines().filter(line -> !line.isBlank()).count()).isEqualTo(ROWS + 1);
      }
    } finally {
      others.close();
    }
    awaitReservedBytes(baseline);
  }

  @Test
  void aBufferedResponseLargerThanTheWholeBudgetIsRefusedAndOneThatFitsGivesItsHeapBack() throws Exception {
    createDocuments();

    final long baseline = QueryHeapBudget.getReservedBytes();
    GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(baseline / MB + 16);

    for (final String serializer : SERIALIZERS) {
      final HttpResponse<String> refused = postQuery(requestOf(SELECT_ALL, serializer), "application/json");
      assertThat(refused.statusCode()).as("serializer '" + serializer + "': " + abbreviate(refused.body())).isNotEqualTo(200);
      assertThat(new JSONObject(refused.body()).getString("exception")).isEqualTo(HeapLimitExceededException.class.getName());
    }
    awaitReservedBytes(baseline);

    GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(baseline / MB + 256);
    for (final String serializer : SERIALIZERS) {
      final HttpResponse<String> served = postQuery(requestOf(SELECT_ALL, serializer), "application/json");
      assertThat(served.statusCode()).as("serializer '" + serializer + "': " + abbreviate(served.body())).isEqualTo(200);
      assertThat(served.body().length()).isGreaterThan(ROWS * PAYLOAD_CHARS);
      awaitReservedBytes(baseline);
    }
  }

  @Test
  void theSerializationOfARowStopsAtTheTimeoutOfTheCommand() throws Exception {
    final Database database = getServerDatabase(0, getDatabaseName());
    // the heap is not accounted, and the fixed limit is far
    GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(0L);
    database.getConfiguration().setValue(GlobalConfiguration.COMMAND_TIMEOUT, 1L);
    try (final ResponseHeap heap = new ResponseHeap("test response")) {
      final JsonEncodingBudget budget = heap.encodingBudget(database);
      Thread.sleep(20);
      assertThatThrownBy(() -> JsonSerializer.createJsonSerializer()
          .serializeResult(database, new ResultInternal(Map.of("v", Collections.nCopies(10_000, "text"))), budget))
          .isInstanceOf(TimeoutException.class);

      // the next statement has the whole timeout
      database.getConfiguration().setValue(GlobalConfiguration.COMMAND_TIMEOUT, 3_600_000L);
      heap.beginStatement();
      assertThat(JsonSerializer.createJsonSerializer()
          .serializeResult(database, new ResultInternal(Map.of("v", Collections.nCopies(10_000, "text"))), budget).length()).isEqualTo(1);
    } finally {
      database.getConfiguration().setValue(GlobalConfiguration.COMMAND_TIMEOUT, 0L);
    }
  }

  @Test
  void theGraphElementsOfNestedValuesAreAllWritten() throws Exception {
    final Database database = getServerDatabase(0, getDatabaseName());
    database.getSchema().createVertexType("Doc");
    database.transaction(() -> {
      for (int i = 0; i < 3; i++)
        database.newVertex("Doc").set("id", i).save();
    });

    final JSONObject request = requestOf("MATCH (d:Doc) WITH collect(d) AS l WITH [l, l, [l[0]], [l]] AS n RETURN n, [n, n] AS m", "graph")
        .put("language", "opencypher");
    for (final String serializer : new String[] { "graph", "studio" }) {
      final HttpResponse<String> served = postQuery(request.put("serializer", serializer), "application/json");
      assertThat(served.statusCode()).as(abbreviate(served.body())).isEqualTo(200);
      assertThat(new JSONObject(served.body()).getJSONObject("result").getJSONArray("vertices").length()).as(serializer).isEqualTo(3);
    }
  }

  @Test
  void aDetailedProfileHoldsTheRowsItMaterializesAgainstTheBudget() throws Exception {
    createDocuments();

    final long baseline = QueryHeapBudget.getReservedBytes();
    GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(baseline / MB + 16);

    final QueryHeapTracker others = new QueryHeapTracker();
    others.charge(QueryHeapTracker.UNRESERVED_BYTES + QueryHeapBudget.getLimitBytes() - QueryHeapBudget.getReservedBytes() - MB / 2,
        "other queries");
    try {
      final JSONObject request = requestOf(SELECT_ALL, "record").put("profileExecution", "detailed");
      assertRefusedAsBusy(postCommand(request, "application/json"), "detailed profile");
    } finally {
      others.close();
    }
    awaitReservedBytes(baseline);
  }

  @Test
  void aLargeAnswerOfAnotherEndpointIsHeldAgainstTheBudgetUntilItIsSent() throws Exception {
    final HttpResponse<String> created = postCommand(new JSONObject().put("language", "sql").put("command",
        "CREATE TIMESERIES TYPE metrics TIMESTAMP ts TAGS (loc STRING) FIELDS (temperature DOUBLE)"), "application/json");
    assertThat(created.statusCode()).as(created.body()).isEqualTo(200);

    final StringBuilder samples = new StringBuilder();
    for (int i = 0; i < 16_000; i++)
      samples.append("metrics,loc=a temperature=").append(i).append(".5 ").append(1_000 + i).append('\n');
    final HttpResponse<String> written = HTTP.send(HttpRequest.newBuilder()
        .uri(URI.create(getServerHttpUrl(0, "/api/v1/ts/" + getDatabaseName() + "/write?precision=ms")))
        .header("Content-Type", "text/plain")
        .header("Authorization", authorization())
        .POST(HttpRequest.BodyPublishers.ofString(samples.toString()))
        .build(), HttpResponse.BodyHandlers.ofString());
    assertThat(written.statusCode()).as(written.body()).isEqualTo(204);

    final JSONObject query = new JSONObject().put("type", "metrics").put("from", 0L).put("to", 1_000_000L);
    final long baseline = QueryHeapBudget.getReservedBytes();
    final HttpResponse<String> served = post("/api/v1/ts/", query, "application/json", "/query");
    assertThat(served.statusCode()).as(abbreviate(served.body())).isEqualTo(200);
    assertThat(served.body().length()).isGreaterThan(200_000);
    awaitReservedBytes(baseline);

    GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(baseline / MB + 16);
    // Other queries hold all the budget but 128KB: the text of the answer does not fit what is left
    final QueryHeapTracker others = new QueryHeapTracker();
    others.charge(QueryHeapTracker.UNRESERVED_BYTES + QueryHeapBudget.getLimitBytes() - QueryHeapBudget.getReservedBytes() - MB / 8,
        "other queries");
    try {
      assertRefusedAsBusy(post("/api/v1/ts/", query, "application/json", "/query"), "time series query");
    } finally {
      others.close();
    }
    awaitReservedBytes(baseline);
  }

  private static void assertRefusedAsBusy(final HttpResponse<String> response, final String what) {
    assertThat(response.statusCode()).as(what + ": " + abbreviate(response.body())).isEqualTo(503);
    assertThat(new JSONObject(response.body()).getString("exception")).as(what).isEqualTo(QueryHeapBudgetExceededException.class.getName());
  }

  private static String abbreviate(final String body) {
    return body.length() > 300 ? body.substring(0, 300) + "..." : body;
  }

  private static JSONObject requestOf(final String command, final String serializer) {
    final JSONObject request = new JSONObject().put("language", "sql").put("command", command).put("limit", 100_000);
    if (!serializer.isEmpty())
      request.put("serializer", serializer);
    return request;
  }

  private void createDocuments() {
    final Database database = getServerDatabase(0, getDatabaseName());
    database.getSchema().createVertexType("Doc");
    final String payload = "x".repeat(PAYLOAD_CHARS);
    database.transaction(() -> {
      for (int i = 0; i < ROWS; i++)
        database.newVertex("Doc").set("id", i, "payload", payload).save();
    });
  }

  /** What the reservations of a response that is gone fall back to: its heap is given back when the exchange completes. */
  private static void awaitReservedBytes(final long expected) throws InterruptedException {
    final long deadline = System.nanoTime() + 20_000_000_000L;
    while (QueryHeapBudget.getReservedBytes() != expected && System.nanoTime() < deadline)
      Thread.sleep(25);
    assertThat(QueryHeapBudget.getReservedBytes()).as("the heap the responses took was given back").isEqualTo(expected);
  }

  private HttpResponse<String> postCommand(final JSONObject body, final String accept) throws Exception {
    return post("/api/v1/command/", body, accept);
  }

  private HttpResponse<String> postQuery(final JSONObject body, final String accept) throws Exception {
    return post("/api/v1/query/", body, accept);
  }

  private HttpResponse<String> post(final String path, final JSONObject body, final String accept) throws Exception {
    return post(path, body, accept, "");
  }

  private HttpResponse<String> post(final String path, final JSONObject body, final String accept, final String suffix)
      throws Exception {
    final HttpRequest request = HttpRequest.newBuilder()
        .uri(URI.create(getServerHttpUrl(0, path + getDatabaseName() + suffix)))
        .header("Content-Type", "application/json")
        .header("Accept", accept)
        .header("Authorization", authorization())
        .POST(HttpRequest.BodyPublishers.ofString(body.toString()))
        .build();
    return HTTP.send(request, HttpResponse.BodyHandlers.ofString());
  }

  private HttpResponse<String> get(final String command, final String accept) throws Exception {
    final HttpRequest request = HttpRequest.newBuilder()
        .uri(URI.create(getServerHttpUrl(0, "/api/v1/query/" + getDatabaseName() + "/sql/" + URLEncoder.encode(command, StandardCharsets.UTF_8)
            .replace("+", "%20") + "?limit=100000")))
        .header("Accept", accept)
        .header("Authorization", authorization())
        .GET()
        .build();
    return HTTP.send(request, HttpResponse.BodyHandlers.ofString());
  }

  private static String authorization() {
    return "Basic " + Base64.getEncoder().encodeToString(("root:" + DEFAULT_PASSWORD_FOR_TESTS).getBytes());
  }

  // Regression: #8591
  // Issue #8591 over HTTP: a query refused its share of the heap budget all the running queries share is answered 503,
  // the status a client's retry policy keys on, and a served query gives back every reservation its buffers took by the
  // time the response is sent.
  @Nested
  class QueryRefusedItsShare {
    private static final int        ROWS = 20_000;
    private static final long       MB   = 1024 * 1024;
    private static final HttpClient HTTP = HttpClient.newHttpClient();

    private static final String SQL_SORT    = "SELECT count(*) AS c FROM (SELECT FROM Doc ORDER BY name)";
    private static final String CYPHER_SORT = "MATCH (d:Doc) WITH d ORDER BY d.name RETURN count(*) AS c";

    @AfterEach
    void resetBudget() {
      GlobalConfiguration.QUERY_MAX_HEAP_RAM.reset();
    }

    @Test
    void aRefusedQueryIsAnswered503AndAServedOneGivesItsHeapBack() throws Exception {
      final Database database = getServerDatabase(0, getDatabaseName());
      database.getSchema().createVertexType("Doc");
      database.transaction(() -> {
        for (int i = 0; i < ROWS; i++)
          database.newVertex("Doc").set("id", i, "name", "name-%06d-%s".formatted(i, "x".repeat(80))).save();
      });

      final long baseline = QueryHeapBudget.getReservedBytes();
      GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(baseline / MB + 16);

      // Other queries hold all the budget but 512KB
      final QueryHeapTracker others = new QueryHeapTracker();
      others.charge(QueryHeapTracker.UNRESERVED_BYTES + QueryHeapBudget.getLimitBytes() - QueryHeapBudget.getReservedBytes() - MB / 2,
          "other queries");
      try {
        for (final String[] query : new String[][] { { "sql", SQL_SORT }, { "opencypher", CYPHER_SORT } }) {
          final HttpResponse<String> response = post(query[0], query[1]);
          assertThat(response.statusCode()).as(query[1] + ": " + response.body()).isEqualTo(503);
          assertThat(new JSONObject(response.body()).getString("exception"))
              .isEqualTo(QueryHeapBudgetExceededException.class.getName());
        }
      } finally {
        others.close();
      }

      for (final String[] query : new String[][] { { "sql", SQL_SORT }, { "opencypher", CYPHER_SORT } }) {
        final HttpResponse<String> response = post(query[0], query[1]);
        assertThat(response.statusCode()).as(query[1] + ": " + response.body()).isEqualTo(200);
        assertThat(new JSONObject(response.body()).getJSONArray("result").getJSONObject(0).getLong("c")).isEqualTo(ROWS);
        assertThat(QueryHeapBudget.getReservedBytes()).as("the served query gave its heap back: " + query[1]).isEqualTo(baseline);
      }
    }

    private HttpResponse<String> post(final String language, final String command) throws Exception {
      final HttpRequest request = HttpRequest.newBuilder()
          .uri(URI.create(getServerHttpUrl(0, "/api/v1/command/" + getDatabaseName())))
          .header("Content-Type", "application/json")
          .header("Authorization",
              "Basic " + Base64.getEncoder().encodeToString(("root:" + DEFAULT_PASSWORD_FOR_TESTS).getBytes()))
          .POST(HttpRequest.BodyPublishers.ofString(new JSONObject().put("language", language).put("command", command).toString()))
          .build();
      return HTTP.send(request, HttpResponse.BodyHandlers.ofString());
    }
  }
}
