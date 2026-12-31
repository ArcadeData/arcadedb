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
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.ArcadeDBServer;
import com.arcadedb.server.BaseGraphServerTest;
import com.arcadedb.utility.FileUtils;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.DataOutputStream;
import java.net.HttpURLConnection;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.Base64;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #15765: the {@code query} and {@code execute_command} tools answer a statement that does not compile (a syntax error, an
 * unknown function, an undefined variable) in full in production mode, as the agent that wrote it needs the reason to correct it
 * and the text names nothing but what it sent. What fails while the statement runs stays concealed.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class Issue15765MCPCompileRefusalInProductionTest extends BaseGraphServerTest {
  private static final String STORED_SECRET = "stored-secret-15765";

  @BeforeEach
  void enableMCP() throws Exception {
    post("/api/v1/mcp/config", new JSONObject()
        .put("enabled", true)
        .put("allowReads", true)
        .put("allowInsert", true)
        .put("allowUpdate", true)
        .put("profile", "all")
        .put("allowedUsers", new JSONArray().put("root")));
  }

  @Test
  void aCypherSyntaxErrorIsAnsweredInFull() throws Exception {
    assertThat(refusalOf("query", "opencypher", "MATCH (n RETURN n")).contains("Syntax error at line 1:9")
        .contains("no viable alternative");
  }

  @Test
  void anUnknownCypherFunctionIsAnsweredInFull() throws Exception {
    assertThat(refusalOf("query", "opencypher", "RETURN nosuchfn(1)")).contains("Unknown function 'nosuchfn'");
  }

  @Test
  void anUndefinedCypherVariableIsAnsweredInFull() throws Exception {
    assertThat(refusalOf("query", "opencypher", "MATCH (n) RETURN m")).contains("Variable 'm' not defined");
  }

  @Test
  void aSqlSyntaxErrorIsAnsweredInFull() throws Exception {
    assertThat(refusalOf("query", "sql", "SELECT FROM V wher x")).contains("wher");
  }

  @Test
  void aCommandThatDoesNotParseIsAnsweredInFull() throws Exception {
    assertThat(refusalOf("execute_command", "opencypher", "CREATE (n:Doc15765 {a: })")).contains("Syntax error");
  }

  /** point() quotes the stored value it refuses, while the statement runs: the class is a parsing one, the failure is not a refusal. */
  @Test
  void aFailureWhileTheStatementRunsStaysConcealed() throws Exception {
    getServerDatabase(0, getDatabaseName()).command("sql", "CREATE VERTEX TYPE Doc15765 IF NOT EXISTS").close();
    getServerDatabase(0, getDatabaseName()).transaction(
        () -> getServerDatabase(0, getDatabaseName()).command("sql", "INSERT INTO Doc15765 SET crs = '" + STORED_SECRET + "'").close());

    final JSONObject response = inProduction(() -> callTool("query", new JSONObject().put("database", getDatabaseName())
        .put("language", "opencypher").put("query", "MATCH (d:Doc15765) RETURN point({x: 1, y: 2, crs: d.crs, srid: 7203})")));

    assertThat(response.getBoolean("isError", false)).isTrue();
    assertThat(textOf(response)).isEqualTo(ArcadeDBServer.CONCEALED_ERROR_MESSAGE);
  }

  /** The engine's refusals about the schema are still concealed: only what names the caller's own text is kept. */
  @Test
  void aMissingTypeIsStillConcealed() throws Exception {
    final JSONObject response = inProduction(() -> callTool("query", new JSONObject().put("database", getDatabaseName())
        .put("language", "sql").put("query", "SELECT FROM TypeThatDoesNotExist15765")));

    assertThat(response.getBoolean("isError", false)).isTrue();
    assertThat(textOf(response)).isEqualTo(ArcadeDBServer.CONCEALED_ERROR_MESSAGE);
  }

  private String refusalOf(final String tool, final String language, final String statement) throws Exception {
    final String argument = "query".equals(tool) ? "query" : "command";
    final JSONObject response = inProduction(() -> callTool(tool, new JSONObject().put("database", getDatabaseName())
        .put("language", language).put(argument, statement)));

    assertThat(response.getBoolean("isError", false)).as("%s of %s must fail", tool, statement).isTrue();
    assertThat(textOf(response)).as("%s of %s must be answered in full, not with the placeholder", tool, statement)
        .isNotEqualTo(ArcadeDBServer.CONCEALED_ERROR_MESSAGE);
    return textOf(response);
  }

  private static String textOf(final JSONObject response) {
    return response.getJSONArray("content").getJSONObject(0).getString("text");
  }

  private JSONObject inProduction(final ThrowingSupplier work) throws Exception {
    final Object previous = getServer(0).getConfiguration().getValue(GlobalConfiguration.SERVER_MODE);
    getServer(0).getConfiguration().setValue(GlobalConfiguration.SERVER_MODE, "production");
    try {
      return work.get();
    } finally {
      getServer(0).getConfiguration().setValue(GlobalConfiguration.SERVER_MODE, previous);
    }
  }

  private JSONObject callTool(final String toolName, final JSONObject arguments) throws Exception {
    final JSONObject response = post("/api/v1/mcp", new JSONObject()
        .put("jsonrpc", "2.0")
        .put("id", 10)
        .put("method", "tools/call")
        .put("params", new JSONObject().put("name", toolName).put("arguments", arguments)));
    assertThat(response.has("result")).isTrue();
    return response.getJSONObject("result");
  }

  private JSONObject post(final String path, final JSONObject payload) throws Exception {
    final HttpURLConnection connection = (HttpURLConnection) new URI(getServerHttpUrl(0, path)).toURL().openConnection();
    connection.setRequestMethod("POST");
    connection.setRequestProperty("Authorization", "Basic " + Base64.getEncoder()
        .encodeToString(("root:" + DEFAULT_PASSWORD_FOR_TESTS).getBytes(StandardCharsets.UTF_8)));
    connection.setRequestProperty("Content-Type", "application/json");
    connection.setDoOutput(true);
    try (final DataOutputStream out = new DataOutputStream(connection.getOutputStream())) {
      out.write(payload.toString().getBytes(StandardCharsets.UTF_8));
    }
    connection.connect();
    try {
      assertThat(connection.getResponseCode()).isEqualTo(200);
      return new JSONObject(FileUtils.readStreamAsString(connection.getInputStream(), "utf8"));
    } finally {
      connection.disconnect();
    }
  }

  @FunctionalInterface
  private interface ThrowingSupplier {
    JSONObject get() throws Exception;
  }
}
