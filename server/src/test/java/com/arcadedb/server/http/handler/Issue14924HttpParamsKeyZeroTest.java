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
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.remote.RemoteDatabase;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.BaseGraphServerTest;
import org.junit.jupiter.api.Test;

import java.io.InputStream;
import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.Base64;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #14924: a {@code params} object with a key {@code "0"} was always turned into a positional array of {@code size()} slots, so
 * a named key next to it was bound to {@code null}, a key past the size was lost, and openCypher {@code $0} was refused. Only a map
 * keyed exactly {@code "0".."n-1"} (the Java remote client's positional form) is positional now.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class Issue14924HttpParamsKeyZeroTest extends BaseGraphServerTest {

  @Test
  void aNamedKeyNextToKeyZeroIsBound() throws Exception {
    final Response both = post("command", "sql", "SELECT ? AS a, :n AS b", new JSONObject().put("0", 1).put("n", "x"));
    assertThat(both.status).as(both.body).isEqualTo(200);
    assertThat(firstRow(both).getInt("a")).isEqualTo(1);
    assertThat(firstRow(both).getString("b")).isEqualTo("x");

    final Response namedOnly = post("query", "sql", "SELECT :n AS b", new JSONObject().put("0", 1).put("n", "x"));
    assertThat(namedOnly.status).as(namedOnly.body).isEqualTo(200);
    assertThat(firstRow(namedOnly).getString("b")).isEqualTo("x");
  }

  @Test
  void aGapInTheNumericKeysIsRefusedNotBoundToNull() throws Exception {
    final Response response = post("command", "sql", "SELECT ? AS a, ? AS b", new JSONObject().put("0", 1).put("2", 3));
    assertThat(response.status).as(response.body).isEqualTo(400);
  }

  @Test
  void contiguousNumericKeysAndAJsonArrayStayPositional() throws Exception {
    final Response map = post("command", "sql", "SELECT ? AS a, ? AS b", new JSONObject().put("0", 1).put("1", 2));
    assertThat(map.status).as(map.body).isEqualTo(200);
    assertThat(firstRow(map).getInt("b")).isEqualTo(2);

    final Response array = post("query", "sql", "SELECT ? AS a, ? AS b", new JSONArray().put(1).put(2));
    assertThat(array.status).as(array.body).isEqualTo(200);
    assertThat(firstRow(array).getInt("b")).isEqualTo(2);

    final Response tooMany = post("query", "sql", "SELECT ? AS a", new JSONArray().put(1).put(2));
    assertThat(tooMany.status).as("a second value for one ? is still refused (#10721): " + tooMany.body).isEqualTo(400);
  }

  @Test
  void openCypherBindsDollarZero() throws Exception {
    final Response alone = post("query", "opencypher", "RETURN $0 AS a", new JSONObject().put("0", 1));
    assertThat(alone.status).as(alone.body).isEqualTo(200);
    assertThat(firstRow(alone).getInt("a")).isEqualTo(1);

    final Response mixed = post("command", "cypher", "RETURN $0 AS a, $n AS b", new JSONObject().put("0", 1).put("n", "x"));
    assertThat(mixed.status).as(mixed.body).isEqualTo(200);
    assertThat(firstRow(mixed).getInt("a")).isEqualTo(1);
    assertThat(firstRow(mixed).getString("b")).isEqualTo("x");
  }

  /** An empty params object binds nothing, in both languages, and is never mistaken for a positional array. */
  @Test
  void anEmptyParamsObjectBindsNothing() throws Exception {
    final Response cypher = post("command", "opencypher", "RETURN 1 AS a", new JSONObject());
    assertThat(cypher.status).as(cypher.body).isEqualTo(200);
    assertThat(firstRow(cypher).getInt("a")).isEqualTo(1);

    final Response sql = post("query", "sql", "SELECT 1 AS a", new JSONObject());
    assertThat(sql.status).as(sql.body).isEqualTo(200);
    assertThat(firstRow(sql).getInt("a")).isEqualTo(1);
  }

  /** The async command path (awaitResponse = false) reads the params through the same rule: the named key is written, not null. */
  @Test
  void anAsyncCommandBindsTheNamedKeyNextToKeyZero() throws Exception {
    final Database database = getServerDatabase(0, getDatabaseName());
    database.command("sql", "CREATE DOCUMENT TYPE Issue14924Async");

    final Response response = post("command", "sql", "INSERT INTO Issue14924Async SET a = ?, b = :n",
        new JSONObject().put("0", 1).put("n", "x"), false);
    assertThat(response.status).as(response.body).isEqualTo(202);
    database.async().waitCompletion();

    try (final ResultSet rs = database.query("sql", "SELECT a, b FROM Issue14924Async")) {
      final Result row = rs.next();
      assertThat(row.<Number>getProperty("a").intValue()).isEqualTo(1);
      assertThat(row.<String>getProperty("b")).isEqualTo("x");
      assertThat(rs.hasNext()).isFalse();
    }
  }

  @Test
  void theRemoteClientPositionalAndNameValueCallsStillWork() {
    try (final RemoteDatabase remote = new RemoteDatabase("127.0.0.1", getServerHttpPort(0), getDatabaseName(), "root",
        DEFAULT_PASSWORD_FOR_TESTS)) {
      try (final ResultSet rs = remote.query("sql", "SELECT ? AS a, ? AS b", 1, 2)) {
        final Result row = rs.next();
        assertThat(row.<Number>getProperty("a").intValue()).isEqualTo(1);
        assertThat(row.<Number>getProperty("b").intValue()).isEqualTo(2);
      }
      try (final ResultSet rs = remote.query("opencypher", "RETURN $x AS a", "x", 10)) {
        assertThat(rs.next().<Number>getProperty("a").intValue()).isEqualTo(10);
      }
    }
  }

  private static JSONObject firstRow(final Response response) {
    return new JSONObject(response.body).getJSONArray("result").getJSONObject(0);
  }

  private Response post(final String endpoint, final String language, final String command, final Object params)
      throws Exception {
    return post(endpoint, language, command, params, true);
  }

  private Response post(final String endpoint, final String language, final String command, final Object params,
      final boolean awaitResponse) throws Exception {
    final HttpURLConnection connection =
        (HttpURLConnection) new URI(getServerHttpUrl("/api/v1/" + endpoint + "/" + getDatabaseName())).toURL().openConnection();
    connection.setRequestMethod("POST");
    connection.setRequestProperty("Content-Type", "application/json");
    connection.setRequestProperty("Authorization", "Basic " + Base64.getEncoder()
        .encodeToString(("root:" + DEFAULT_PASSWORD_FOR_TESTS).getBytes(StandardCharsets.UTF_8)));
    connection.setDoOutput(true);
    final JSONObject request = new JSONObject().put("language", language).put("command", command).put("params", params);
    if (!awaitResponse)
      request.put("awaitResponse", false);
    try (final OutputStream out = connection.getOutputStream()) {
      out.write(request.toString().getBytes(StandardCharsets.UTF_8));
    }
    try {
      final int status = connection.getResponseCode();
      final InputStream in = status >= 400 ? connection.getErrorStream() : connection.getInputStream();
      return new Response(status, in == null ? "" : new String(in.readAllBytes(), StandardCharsets.UTF_8));
    } finally {
      connection.disconnect();
    }
  }

  private record Response(int status, String body) {
  }
}
