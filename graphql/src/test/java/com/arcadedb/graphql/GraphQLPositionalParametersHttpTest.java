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
package com.arcadedb.graphql;

import com.arcadedb.database.Database;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.BaseGraphServerTest;
import org.junit.jupiter.api.Test;

import java.net.HttpURLConnection;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.Base64;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #14297: {@code "params"} sent as a JSON array reaches the GraphQL engine as a positional {@code <key>, <value>...} list. An
 * element in a key position that is not a String is a mistake of the caller, so the HTTP API answers 400 on both the query and
 * the command endpoint. It answered 500 with a {@link ClassCastException}.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
class GraphQLPositionalParametersHttpTest extends BaseGraphServerTest {
  private static final String   LANGUAGE = "graphql";
  private static final String   SDL      = "type Query { bookById(id: String): Book } type Book { id: String name: String }";
  private static final String   QUERY    = "query Q($i: String) { bookById(id: $i) { id name } }";
  private static final String[] BAD_KEYS = { "[1,2]", "[true,false]", "[null,null]", "[[1],[2]]", "[{\"a\":1},2]" };

  @Test
  void aKeyThatIsNotAStringAnswers400() throws Exception {
    testEachServer(serverIndex -> {
      for (final String endpoint : new String[] { "query", "command" })
        for (final String params : BAD_KEYS)
          assertRefused(serverIndex, endpoint, QUERY, params);
    });
  }

  @Test
  void stringKeysStillBindTheVariables() throws Exception {
    testEachServer(serverIndex -> {
      final Database database = getServerDatabase(serverIndex, getDatabaseName());
      database.getSchema().getOrCreateVertexType("Book");
      database.transaction(() -> database.newVertex("Book").set("id", "book-1").set("name", "first").save());
      execute(serverIndex, "command", SDL, null);

      for (final String endpoint : new String[] { "query", "command" })
        assertThat(execute(serverIndex, endpoint, QUERY, "[\"i\",\"book-1\"]")).contains("first");
    });
  }

  private void assertRefused(final int serverIndex, final String endpoint, final String command, final String params) throws Exception {
    final HttpURLConnection connection = post(serverIndex, endpoint, command, params);
    try {
      final int status = connection.getResponseCode();
      final String answer = status < 400 ? readResponse(connection) : readError(connection);
      assertThat(status).as("%s with params %s answered %s", endpoint, params, answer).isEqualTo(400);
      assertThat(answer).contains("the key at position 0").doesNotContain("ClassCastException");
    } finally {
      connection.disconnect();
    }
  }

  private String execute(final int serverIndex, final String endpoint, final String command, final String params) throws Exception {
    final HttpURLConnection connection = post(serverIndex, endpoint, command, params);
    try {
      final int status = connection.getResponseCode();
      final String answer = status < 400 ? readResponse(connection) : readError(connection);
      assertThat(status).as("%s with params %s answered %s", endpoint, params, answer).isEqualTo(200);
      return answer;
    } finally {
      connection.disconnect();
    }
  }

  /**
   * {@code params} is the JSON text of the array, so a null element can be sent as written.
   */
  private HttpURLConnection post(final int serverIndex, final String endpoint, final String command, final String params) throws Exception {
    final HttpURLConnection connection = (HttpURLConnection) URI.create(
        getServerHttpUrl(serverIndex, "/api/v1/" + endpoint + "/" + getDatabaseName())).toURL().openConnection();
    connection.setRequestMethod("POST");
    connection.setRequestProperty("Authorization",
        "Basic " + Base64.getEncoder().encodeToString(("root:" + DEFAULT_PASSWORD_FOR_TESTS).getBytes(StandardCharsets.UTF_8)));
    connection.setRequestProperty("Content-Type", "application/json");
    connection.setDoOutput(true);
    final JSONObject payload = new JSONObject().put("language", LANGUAGE).put("command", command);
    if (params != null)
      payload.put("params", new JSONArray(params));
    connection.getOutputStream().write(payload.toString().getBytes(StandardCharsets.UTF_8));
    connection.connect();
    return connection;
  }
}
