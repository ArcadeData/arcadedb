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
package com.arcadedb.mcp;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.Database;
import com.arcadedb.query.sql.executor.QueryHeapBudget;
import com.arcadedb.query.sql.executor.QueryHeapTracker;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.BaseGraphServerTest;
import com.arcadedb.server.http.handler.ResponseHeap;
import com.arcadedb.server.security.ServerSecurityUser;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The answer of a tool call is held in the heap until it has been sent, so it takes its share of the heap budget all the queries of
 * the JVM share: an answer that does not fit is refused as a failed call, the server keeps serving, and what an answer took is given
 * back once it is gone.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class MCPAnswerHeapBudgetTest extends BaseGraphServerTest {
  private static final long       MB            = 1024 * 1024;
  private static final int        ROWS          = 300;
  private static final HttpClient HTTP          = HttpClient.newHttpClient();

  private MCPConfiguration   config;
  private ServerSecurityUser user;
  private long               baseline;

  @BeforeEach
  void setupMCP() {
    config = MCPPlugin.of(getServer(0)).getConfiguration();
    config.setEnabled(true);
    config.setAllowReads(true);
    config.setAllowInsert(true);
    config.setAllowUpdate(true);
    config.setAllowedUsers(List.of("root"));
    user = getServer(0).getSecurity().authenticate("root", DEFAULT_PASSWORD_FOR_TESTS, null);

    final Database database = getServerDatabase(0, getDatabaseName());
    database.getSchema().createVertexType("Doc");
    final String payload = "x".repeat(24 * 1024);
    database.transaction(() -> {
      for (int i = 0; i < ROWS; i++)
        database.newVertex("Doc").set("id", i, "payload", payload).save();
    });

    baseline = QueryHeapBudget.getReservedBytes();
    GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(baseline / MB + 16);
  }

  @AfterEach
  void resetBudget() {
    GlobalConfiguration.QUERY_MAX_HEAP_RAM.reset();
  }

  private JSONObject call(final int id, final String tool, final JSONObject arguments) {
    return new JSONObject().put("jsonrpc", "2.0").put("id", id).put("method", "tools/call")
        .put("params", new JSONObject().put("name", tool).put("arguments", arguments.put("database", getDatabaseName())));
  }

  private JSONObject query(final int id, final String language, final String query) {
    return call(id, "query", new JSONObject().put("language", language).put("query", query).put("limit", 1_000));
  }

  private JSONObject largeAnswer(final int id) {
    return query(id, "sql", "SELECT FROM Doc");
  }

  private JSONObject smallAnswer(final int id) {
    return query(id, "sql", "SELECT FROM Doc LIMIT 10");
  }

  private MCPDispatcher dispatcher() {
    return new MCPDispatcher(getServer(0), config, "http");
  }

  private JSONObject dispatch(final JSONObject request) {
    return dispatcher().dispatch(request, user, MCPStdioServer.STDIO_CLIENT).json();
  }

  private static void assertRefused(final JSONObject response, final String what) {
    final JSONObject result = response.getJSONObject("result");
    assertThat(result.getBoolean("isError")).as(what).isTrue();
    assertThat(result.getJSONArray("content").getJSONObject(0).getString("text")).as(what)
        .contains(GlobalConfiguration.QUERY_MAX_HEAP_RAM.getKey());
  }

  private static void assertAnswered(final JSONObject response) {
    assertThat(response.getJSONObject("result").getBoolean("isError")).as(response.toString()).isFalse();
  }

  @Test
  void anAnswerThatDoesNotFitTheBudgetIsRefusedWhateverToolBuildsIt() {
    assertRefused(dispatch(largeAnswer(1)), "query");
    assertRefused(dispatch(call(2, "execute_command",
        new JSONObject().put("language", "sql").put("command", "UPDATE Doc SET n = 1 RETURN AFTER @this").put("limit", 1_000))),
        "execute_command");
    assertThat(QueryHeapBudget.getReservedBytes()).isEqualTo(baseline);

    assertAnswered(dispatch(smallAnswer(3)));
    assertAnswered(dispatch(call(4, "sample_records", new JSONObject().put("types", new JSONArray().put("Doc")).put("limit", 5))));
    assertThat(QueryHeapBudget.getReservedBytes()).isEqualTo(baseline);

    // the statement whose answer was refused is rolled back with it
    assertThat(getServerDatabase(0, getDatabaseName()).query("sql", "SELECT FROM Doc WHERE n = 1").hasNext()).isFalse();
  }

  @Test
  void anAnswerRefusedAfterABatchWasCommittedSaysSo() {
    final JSONObject response = dispatch(call(1, "execute_command", new JSONObject().put("language", "opencypher")
        .put("command", "UNWIND [1] AS i CALL { WITH i CREATE (:Doc {marker: i}) } IN TRANSACTIONS MATCH (d:Doc) RETURN d")
        .put("limit", 1_000)));
    assertRefused(response, "execute_command");
    assertThat(response.toString()).contains("already committed");
    assertThat(getServerDatabase(0, getDatabaseName()).query("sql", "SELECT FROM Doc WHERE marker = 1").hasNext()).isTrue();
    assertThat(QueryHeapBudget.getReservedBytes()).isEqualTo(baseline);
  }

  @Test
  void theToolsThatFillLessStillFindTheBudgetHeldByOtherQueries() {
    final QueryHeapTracker others = new QueryHeapTracker();
    others.charge(QueryHeapTracker.UNRESERVED_BYTES + QueryHeapBudget.getLimitBytes() - QueryHeapBudget.getReservedBytes() - MB / 4,
        "other queries");
    try {
      assertRefused(dispatch(call(1, "sample_records", new JSONObject().put("types", new JSONArray().put("Doc")).put("limit", 20))),
          "sample_records");
      assertRefused(dispatch(call(2, "upsert_entity", new JSONObject().put("typeName", "Doc").put("matchKeys", new JSONObject().put("id", 1_000))
          .put("setProperties", new JSONObject().put("payload", "x".repeat(512 * 1024))))), "upsert_entity");
    } finally {
      others.close();
    }
    assertThat(QueryHeapBudget.getReservedBytes()).isEqualTo(baseline);
  }

  @Test
  void theAnswersOfABatchShareTheBudgetAndAFailedOneGivesItsPartBack() {
    try (final ResponseHeap heap = new ResponseHeap("test")) {
      final JSONArray batch = new JSONArray().put(smallAnswer(1)).put(largeAnswer(2)).put(smallAnswer(3));
      final JSONArray answers = dispatcher().dispatchBatch(batch, user, MCPStdioServer.STDIO_CLIENT, heap);
      assertAnswered(answers.getJSONObject(0));
      assertRefused(answers.getJSONObject(1), "the large one");
      assertAnswered(answers.getJSONObject(2));

      final long heldByTwo = heap.heldBytes();
      dispatcher().dispatch(smallAnswer(4), user, MCPStdioServer.STDIO_CLIENT, heap);
      assertThat(heap.heldBytes()).as("the refused answer holds nothing").isBetween(heldByTwo * 3 / 2 - 1_000, heldByTwo * 3 / 2 + 1_000);
    }
    assertThat(QueryHeapBudget.getReservedBytes()).isEqualTo(baseline);
  }

  @Test
  void theAnswersOverHttpGiveTheirHeapBackOnceSent() throws Exception {
    assertRefused(new JSONObject(post(largeAnswer(1).toString())), "query");
    assertAnswered(new JSONObject(post(smallAnswer(2).toString())));
    final JSONArray batch = new JSONArray(post(new JSONArray().put(smallAnswer(3)).put(largeAnswer(4)).toString()));
    assertAnswered(batch.getJSONObject(0));
    assertRefused(batch.getJSONObject(1), "in a batch");

    final long deadline = System.nanoTime() + 20_000_000_000L;
    while (QueryHeapBudget.getReservedBytes() != baseline && System.nanoTime() < deadline)
      Thread.sleep(25);
    assertThat(QueryHeapBudget.getReservedBytes()).isEqualTo(baseline);
  }

  @Test
  void theAnswersOverStdioGiveTheirHeapBackOnceWritten() {
    final String input = largeAnswer(1) + "\n" + smallAnswer(2) + "\n";
    final ByteArrayOutputStream output = new ByteArrayOutputStream();
    assertThat(new MCPStdioServer(getServer(0), config, user, new ByteArrayInputStream(input.getBytes(StandardCharsets.UTF_8)),
        new PrintStream(output)).run()).isTrue();

    final List<String> lines = output.toString(StandardCharsets.UTF_8).lines().toList();
    assertThat(lines).hasSize(2);
    assertRefused(new JSONObject(lines.get(0)), "query");
    assertAnswered(new JSONObject(lines.get(1)));
    assertThat(QueryHeapBudget.getReservedBytes()).isEqualTo(baseline);
  }

  private String post(final String body) throws Exception {
    final HttpRequest request = HttpRequest.newBuilder()
        .uri(URI.create(getServerHttpUrl(0, "/api/v1/mcp")))
        .header("Content-Type", "application/json")
        .header("Accept", "application/json")
        .header("Authorization", "Basic " + Base64.getEncoder().encodeToString(("root:" + DEFAULT_PASSWORD_FOR_TESTS).getBytes()))
        .POST(HttpRequest.BodyPublishers.ofString(body))
        .build();
    return HTTP.send(request, HttpResponse.BodyHandlers.ofString()).body();
  }
}
