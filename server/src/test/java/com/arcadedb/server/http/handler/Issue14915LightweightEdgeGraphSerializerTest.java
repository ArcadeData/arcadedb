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

import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.BaseGraphServerTest;
import org.junit.jupiter.api.Test;

import java.net.HttpURLConnection;
import java.net.URI;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #14915: the {@code graph} and {@code studio} serializers sent every lightweight edge under the {@code #bucket:-1}
 * marker its whole type shares, and de-duplicated edges by that RID, so parallel twins collapsed into one; Studio keys
 * its graph by {@code r} and drew one lightweight edge per type. Each edge is now sent, and kept apart, under its element
 * id, the one {@code elementId()} answers.
 */
class Issue14915LightweightEdgeGraphSerializerTest extends BaseGraphServerTest {

  @Test
  void everyLightweightEdgeIsSentUnderItsOwnElementId() throws Exception {
    assertEdgesKeptApart("LwV", "LwR", "LIGHTWEIGHT");
  }

  @Test
  void regularEdgesAreUnchanged() throws Exception {
    assertEdgesKeptApart("RegV", "RegR", "");
  }

  private void assertEdgesKeptApart(final String vertexType, final String edgeType, final String flag) throws Exception {
    final StringBuilder script = new StringBuilder("CREATE VERTEX TYPE " + vertexType + "; CREATE EDGE TYPE " + edgeType + " " + flag + ";");
    for (int i = 0; i < 3; i++)
      script.append("CREATE VERTEX ").append(vertexType).append(" SET id = ").append(i).append(";");
    // 0 -> 1 twice: parallel twins
    for (final int[] pair : new int[][] { { 0, 1 }, { 0, 1 }, { 0, 2 }, { 1, 2 } })
      script.append("CREATE EDGE ").append(edgeType).append(" FROM (SELECT FROM ").append(vertexType).append(" WHERE id = ")
          .append(pair[0]).append(") TO (SELECT FROM ").append(vertexType).append(" WHERE id = ").append(pair[1]).append(");");
    command("studio", "sqlscript", script.toString());

    final Set<String> expected = new HashSet<>();
    final JSONArray ids = command("studio", "opencypher", "MATCH ()-[r:" + edgeType + "]->() RETURN elementId(r) AS id").getJSONArray(
        "records");
    for (int i = 0; i < ids.length(); i++)
      expected.add(ids.getJSONObject(i).getString("id"));
    assertThat(expected).hasSize(4);

    final String match = "MATCH (a:" + vertexType + ")-[r:" + edgeType + "]->(b:" + vertexType + ") ";
    final List<String[]> requests = new ArrayList<>();
    for (final String serializer : new String[] { "graph", "studio" }) {
      requests.add(new String[] { serializer, "sql", "SELECT FROM " + edgeType });
      requests.add(new String[] { serializer, "opencypher", match + "RETURN r" });
      requests.add(new String[] { serializer, "opencypher", match + "RETURN a, r, b" });
      requests.add(new String[] { serializer, "opencypher", match + "RETURN collect(r) AS rs" });
      requests.add(new String[] { serializer, "opencypher", "MATCH p = (:" + vertexType + ")-[:" + edgeType + "]->() RETURN p" });
    }
    // only the studio serializer connects the vertices a query returned
    requests.add(new String[] { "studio", "sql", "SELECT FROM " + vertexType });

    for (final String[] request : requests) {
      final JSONArray edges = command(request[0], request[1], request[2]).getJSONArray("edges");
      final List<String> sent = new ArrayList<>();
      for (int i = 0; i < edges.length(); i++)
        sent.add(edges.getJSONObject(i).getString("r"));
      assertThat(sent).as(request[0] + ": " + request[2]).hasSize(4).containsExactlyInAnyOrderElementsOf(expected);
    }
  }

  private JSONObject command(final String serializer, final String language, final String query) throws Exception {
    final HttpURLConnection connection = (HttpURLConnection) new URI(getServerHttpUrl(0, "/api/v1/command/graph")).toURL()
        .openConnection();
    connection.setRequestMethod("POST");
    connection.setRequestProperty("Authorization",
        "Basic " + Base64.getEncoder().encodeToString(("root:" + DEFAULT_PASSWORD_FOR_TESTS).getBytes()));
    formatPayload(connection, language, query, serializer, Collections.emptyMap());
    connection.connect();
    try {
      assertThat(connection.getResponseCode()).as(query).isEqualTo(200);
      return new JSONObject(readResponse(connection)).getJSONObject("result");
    } finally {
      connection.disconnect();
    }
  }
}
