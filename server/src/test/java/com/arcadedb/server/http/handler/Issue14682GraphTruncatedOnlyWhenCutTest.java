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

import com.arcadedb.database.Database;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.BaseGraphServerTest;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.Base64;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #14682: the graph and studio serializers reported {@code truncated: true} on a complete answer whose element count equals
 * {@code limit}, because the cap was tested before each property of a row, also before a property that adds no new element.
 */
class Issue14682GraphTruncatedOnlyWhenCutTest extends BaseGraphServerTest {
  private static final String MATCH_ROW = "MATCH (a:N14682)-[r:L14682]->(b:N14682) RETURN a, r, b";

  private final HttpClient client = HttpClient.newHttpClient();

  @BeforeEach
  void createGraph() {
    final Database database = getServerDatabase(0, getDatabaseName());
    database.getSchema().createVertexType("N14682");
    database.getSchema().createEdgeType("L14682");
    database.transaction(() -> {
      final MutableVertex a = database.newVertex("N14682").set("i", 1).save();
      final MutableVertex b = database.newVertex("N14682").set("i", 2).save();
      database.newVertex("N14682").set("i", 3).save();
      a.newEdge("L14682", b).save();
    });
    database.command("sql", "CREATE EDGE TYPE LW14682 LIGHTWEIGHT");
    database.transaction(() -> database.command("sql",
        "CREATE EDGE LW14682 FROM (SELECT FROM N14682 WHERE i = 1) TO (SELECT FROM N14682 WHERE i = 2)"));
  }

  @Test
  void anElementMetAgainInTheSameRowIsNotACut() throws Exception {
    // The regular and the lightweight edge: the second one is not found by its RID, the #bucket:-1 marker of its type (#14915)
    for (final String edgeType : new String[] { "L14682", "LW14682" }) {
      final String match = "MATCH (a:N14682)-[r:" + edgeType + "]->(b:N14682) ";
      for (final String projection : new String[] { "RETURN a, r, b", "RETURN r, a, b, r AS again", "RETURN a, b, collect(r) AS rs",
          "RETURN a, r, b, 1 AS x" })
        for (final String serializer : new String[] { "graph", "studio" }) {
          final String description = serializer + ": " + match + projection;
          final JSONObject response = query(match + projection, serializer, 3);
          final JSONObject result = response.getJSONObject("result");
          assertThat(result.getJSONArray("vertices").length()).as(description).isEqualTo(2);
          assertThat(result.getJSONArray("edges").length()).as(description).isEqualTo(1);
          assertThat(response.getBoolean("truncated")).as(description).isFalse();
        }
    }
  }

  @Test
  void anEdgeOfACollectionLeftOutIsStillReported() throws Exception {
    // One row holds both edges: the first one and its two vertices fill a limit of 3, the second one is left out
    for (final String serializer : new String[] { "graph", "studio" }) {
      final JSONObject response = query("MATCH (:N14682)-[r]->(:N14682) RETURN collect(r) AS rs", serializer, 3);
      assertThat(response.getJSONObject("result").getJSONArray("edges").length()).as(serializer).isEqualTo(1);
      assertThat(response.getBoolean("truncated")).as(serializer).isTrue();
    }
  }

  @Test
  void aCompleteAnswerOfExactlyLimitElementsIsNotTruncated() throws Exception {
    for (final String serializer : new String[] { "graph", "studio" }) {
      final JSONObject response = query(MATCH_ROW, serializer, 3);
      final JSONObject result = response.getJSONObject("result");
      assertThat(result.getJSONArray("vertices").length()).as(serializer).isEqualTo(2);
      assertThat(result.getJSONArray("edges").length()).as(serializer).isEqualTo(1);
      assertThat(response.getBoolean("truncated")).as(serializer).isFalse();
    }
  }

  @Test
  void anElementLeftOutIsStillReported() throws Exception {
    // One row holds three vertices: with a limit of 2 the third one is left out
    for (final String serializer : new String[] { "graph", "studio" }) {
      final JSONObject response = query("MATCH (n:N14682) RETURN collect(n) AS vs", serializer, 2);
      assertThat(response.getJSONObject("result").getJSONArray("vertices").length()).as(serializer).isEqualTo(2);
      assertThat(response.getBoolean("truncated")).as(serializer).isTrue();
    }
  }

  private JSONObject query(final String command, final String serializer, final int limit) throws Exception {
    final JSONObject payload = new JSONObject().put("language", "opencypher").put("command", command).put("serializer", serializer)
        .put("limit", limit);
    final HttpRequest request = HttpRequest.newBuilder()
        .uri(new URI(getServerHttpUrl("/api/v1/query/" + getDatabaseName())))
        .POST(HttpRequest.BodyPublishers.ofString(payload.toString()))
        .setHeader("Content-Type", "application/json")
        .setHeader("Authorization",
            "Basic " + Base64.getEncoder().encodeToString(("root:" + DEFAULT_PASSWORD_FOR_TESTS).getBytes()))
        .build();
    final HttpResponse<String> response = client.send(request, HttpResponse.BodyHandlers.ofString());
    assertThat(response.statusCode()).as(response.body()).isEqualTo(200);
    return new JSONObject(response.body());
  }
}
