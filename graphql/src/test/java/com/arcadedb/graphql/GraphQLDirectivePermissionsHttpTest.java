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

import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.BaseGraphServerTest;
import com.arcadedb.server.security.ApiTokenConfiguration;
import org.junit.jupiter.api.Test;

import java.net.HttpURLConnection;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.Base64;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Over HTTP, the statement of a GraphQL directive reads what both the user who declared it and the user who queries the field may read:
 * the ordinary set-up, an administrator who declares and an application user who queries, keeps working.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class GraphQLDirectivePermissionsHttpTest extends BaseGraphServerTest {
  private static final String DESIGNER = "graphql-designer";
  private static final String READER   = "graphql-reader";
  private static final String QUERY    = "{ books { name } }";

  @Test
  void statementReadsWhatBothUsersMayRead() throws Exception {
    testEachServer(serverIndex -> {
      command(serverIndex, "sql", "CREATE VERTEX TYPE Book");
      command(serverIndex, "sql", "CREATE VERTEX TYPE Paper");
      command(serverIndex, "sql", "INSERT INTO Book SET name = 'one book'");
      command(serverIndex, "sql", "INSERT INTO Paper SET name = 'one paper'");

      final JSONObject read = new JSONObject().put("access", new JSONArray().put("readRecord"));
      final JSONObject none = new JSONObject().put("access", new JSONArray());
      final String designer = createToken(serverIndex, DESIGNER, new JSONObject().put("*", none).put("Book", read), "updateSchema");
      final String reader = createToken(serverIndex, READER, new JSONObject().put("*", read));
      try {
        for (final String directive : new String[] { "@sql(statement: \"SELECT FROM %s\")", "@cypher(statement: \"MATCH (n:%s) RETURN n\")" }) {
          // declared by the administrator, queried by a user who may read the type
          assertThat(send(serverIndex, basicAuth(), "command", schema(directive, "Paper"))).startsWith("200");
          assertThat(send(serverIndex, reader, "query", QUERY)).startsWith("200").contains("one paper");
          assertThat(send(serverIndex, designer, "query", QUERY)).startsWith("403");

          // declared by a user who may read the type
          assertThat(send(serverIndex, designer, "command", schema(directive, "Book"))).startsWith("200");
          for (final String auth : new String[] { designer, reader, basicAuth() })
            assertThat(send(serverIndex, auth, "query", QUERY)).startsWith("200").contains("one book");

          // declared by a user who may not
          assertThat(send(serverIndex, designer, "command", schema(directive, "Paper"))).startsWith("200");
          for (final String auth : new String[] { designer, reader, basicAuth() })
            assertThat(send(serverIndex, auth, "query", QUERY)).startsWith("403").doesNotContain("one paper");
        }

        // the user who declared it does not exist any more
        assertThat(send(serverIndex, designer, "command", schema("@sql(statement: \"SELECT FROM %s\")", "Book"))).startsWith("200");
        assertThat(send(serverIndex, reader, "query", QUERY)).startsWith("200");
        deleteToken(serverIndex, DESIGNER);
        assertThat(send(serverIndex, reader, "query", QUERY)).startsWith("403").contains("does not exist any more");
        assertThat(send(serverIndex, basicAuth(), "command", schema("@sql(statement: \"SELECT FROM %s\")", "Book"))).startsWith("200");
        assertThat(send(serverIndex, reader, "query", QUERY)).startsWith("200").contains("one book");
      } finally {
        deleteToken(serverIndex, DESIGNER);
        deleteToken(serverIndex, READER);
      }
    });
  }

  private static String schema(final String directive, final String typeName) {
    return "type Query { books: [Book] " + directive.formatted(typeName) + " } type Book { name: String }";
  }

  private void command(final int serverIndex, final String language, final String text) throws Exception {
    assertThat(send(serverIndex, basicAuth(), "command", language, text)).startsWith("200");
  }

  private String send(final int serverIndex, final String auth, final String endpoint, final String text) throws Exception {
    return send(serverIndex, auth, endpoint, "graphql", text);
  }

  /** The status, a space and the body of the answer. */
  private String send(final int serverIndex, final String auth, final String endpoint, final String language, final String text)
      throws Exception {
    final HttpURLConnection connection = post(serverIndex, "/api/v1/" + endpoint + "/" + getDatabaseName(), auth,
        new JSONObject().put("language", language).put("command", text));
    try {
      final int status = connection.getResponseCode();
      return status + " " + (status < 400 ? readResponse(connection) : readError(connection));
    } finally {
      connection.disconnect();
    }
  }

  private String createToken(final int serverIndex, final String name, final JSONObject types, final String... databaseAccess)
      throws Exception {
    final JSONArray database = new JSONArray();
    for (final String access : databaseAccess)
      database.put(access);
    final HttpURLConnection connection = post(serverIndex, "/api/v1/server/api-tokens", basicAuth(),
        new JSONObject().put("name", name).put("database", getDatabaseName()).put("expiresAt", 0)
            .put("permissions", new JSONObject().put("types", types).put("database", database)));
    try {
      assertThat(connection.getResponseCode()).isEqualTo(201);
      return "Bearer " + new JSONObject(readResponse(connection)).getJSONObject("result").getString("token");
    } finally {
      connection.disconnect();
    }
  }

  private void deleteToken(final int serverIndex, final String name) {
    final ApiTokenConfiguration tokens = getServer(serverIndex).getSecurity().getApiTokenConfiguration();
    tokens.listTokens().stream().filter(t -> name.equals(t.getString("name", ""))).forEach(t -> tokens.deleteToken(t.getString("tokenHash")));
  }

  private HttpURLConnection post(final int serverIndex, final String path, final String auth, final JSONObject body) throws Exception {
    final HttpURLConnection connection = (HttpURLConnection) URI.create(getServerHttpUrl(serverIndex, path)).toURL().openConnection();
    connection.setRequestMethod("POST");
    connection.setRequestProperty("Authorization", auth);
    connection.setRequestProperty("Content-Type", "application/json");
    connection.setDoOutput(true);
    connection.getOutputStream().write(body.toString().getBytes(StandardCharsets.UTF_8));
    return connection;
  }

  private static String basicAuth() {
    return "Basic " + Base64.getEncoder().encodeToString(("root:" + DEFAULT_PASSWORD_FOR_TESTS).getBytes(StandardCharsets.UTF_8));
  }
}
