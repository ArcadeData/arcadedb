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
package com.arcadedb.server.http;

import com.arcadedb.database.Database;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.BaseGraphServerTest;
import org.junit.jupiter.api.Test;

import java.net.HttpURLConnection;
import java.net.URI;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.Base64;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #14679: the read-only query routes ran a SQL statement that calls a JavaScript library function, and kept what its body
 * wrote. The body is not a statement, so nothing tells before it runs what it does: it runs with the limits of the query that
 * calls it, where a write is refused. A function that only reads still answers, and {@code /command} is not limited.
 */
class Issue14679QueryJavaScriptFunctionTest extends BaseGraphServerTest {

  private static final String DATABASE_NAME = "graph";
  private static final String CALL          = "SELECT `js14679.add`() AS r";

  // Regression: #14679 POST and GET /query ran a JavaScript function that writes, and the write was kept
  @Test
  void queryRoutesRefuseAJavaScriptFunctionThatWritesAndWriteNothing() throws Exception {
    testEachServer(serverIndex -> {
      final Database database = defineFunctions(serverIndex);
      final long before = database.countType("Fw14679", false);

      // The call itself, the call from a SQL function, and the call from a text that is parsed while the statement runs
      for (final String command : new String[] { CALL, "SELECT `sql14679.viaJs`() AS r", "SELECT eval('`js14679.add`() = 1') AS v" }) {
        final HttpURLConnection post = open(serverIndex, "POST", "/api/v1/query/" + DATABASE_NAME);
        formatPayload(post, new JSONObject().put("language", "sql").put("command", command));
        try {
          assertThat(post.getResponseCode()).as(command).isEqualTo(400);
          assertThat(readError(post)).as(command).contains("only reads");
        } finally {
          post.disconnect();
        }

        final HttpURLConnection get = open(serverIndex, "GET", "/api/v1/query/" + DATABASE_NAME + "/sql/" + encode(command));
        try {
          assertThat(get.getResponseCode()).as(command).isEqualTo(400);
          assertThat(readError(get)).as(command).contains("only reads");
        } finally {
          get.disconnect();
        }
      }

      final HttpURLConnection cypher = open(serverIndex, "POST", "/api/v1/query/" + DATABASE_NAME);
      formatPayload(cypher, new JSONObject().put("language", "cypher").put("command", "RETURN `js14679.add`() AS r"));
      try {
        assertThat(cypher.getResponseCode()).isEqualTo(400);
        assertThat(readError(cypher)).contains("idempotent");
      } finally {
        cypher.disconnect();
      }

      assertThat(database.countType("Fw14679", false)).isEqualTo(before);

      // The same call through /command runs and writes
      final HttpURLConnection command = open(serverIndex, "POST", "/api/v1/command/" + DATABASE_NAME);
      formatPayload(command, new JSONObject().put("language", "sql").put("command", CALL));
      try {
        assertThat(command.getResponseCode()).isEqualTo(200);
      } finally {
        command.disconnect();
      }
      assertThat(database.countType("Fw14679", false)).isEqualTo(before + 1);
    });
  }

  // Regression: #14679 the refusal is of the write, not of the language: a function that only reads is still a query
  @Test
  void queryRoutesStillAnswerAJavaScriptFunctionThatOnlyReads() throws Exception {
    testEachServer(serverIndex -> {
      defineFunctions(serverIndex);
      final String command = "SELECT `js14679.twice`(21) AS r";

      final HttpURLConnection post = open(serverIndex, "POST", "/api/v1/query/" + DATABASE_NAME);
      formatPayload(post, new JSONObject().put("language", "sql").put("command", command));
      try {
        assertThat(post.getResponseCode()).isEqualTo(200);
        assertThat(new JSONObject(readResponse(post)).getJSONArray("result").getJSONObject(0).getInt("r")).isEqualTo(42);
      } finally {
        post.disconnect();
      }

      final HttpURLConnection get = open(serverIndex, "GET", "/api/v1/query/" + DATABASE_NAME + "/sql/" + encode(command));
      try {
        assertThat(get.getResponseCode()).isEqualTo(200);
        assertThat(new JSONObject(readResponse(get)).getJSONArray("result").getJSONObject(0).getInt("r")).isEqualTo(42);
      } finally {
        get.disconnect();
      }
    });
  }

  private Database defineFunctions(final int serverIndex) {
    final Database database = getServerDatabase(serverIndex, DATABASE_NAME);
    if (!database.getSchema().existsType("Fw14679"))
      database.getSchema().createDocumentType("Fw14679");
    if (!database.getSchema().hasFunctionLibrary("js14679")) {
      database.command("sql",
          "DEFINE FUNCTION js14679.add \"database.command('sql', 'INSERT INTO Fw14679 SET x = 1'); return 1;\" LANGUAGE js");
      database.command("sql", "DEFINE FUNCTION js14679.twice \"return n * 2;\" PARAMETERS [n] LANGUAGE js");
      database.command("sql", "DEFINE FUNCTION sql14679.viaJs \"SELECT `js14679.add`() AS r\" LANGUAGE sql");
    }
    return database;
  }

  private static String encode(final String command) {
    return URLEncoder.encode(command, StandardCharsets.UTF_8).replace("+", "%20");
  }

  private HttpURLConnection open(final int serverIndex, final String method, final String path) throws Exception {
    final HttpURLConnection connection = (HttpURLConnection) new URI(getServerHttpUrl(serverIndex, path)).toURL().openConnection();
    connection.setRequestMethod(method);
    connection.setRequestProperty("Authorization",
        "Basic " + Base64.getEncoder().encodeToString(("root:" + DEFAULT_PASSWORD_FOR_TESTS).getBytes()));
    return connection;
  }
}
