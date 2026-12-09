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

import com.arcadedb.exception.SchemaException;
import com.arcadedb.log.LogManager;
import com.arcadedb.log.Logger;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.BaseGraphServerTest;
import com.arcadedb.server.security.ServerSecurityUser;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.logging.Level;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * What a client names in a request, and what a failure quotes from it, is written to the log as one line of bounded length.
 * The replies to the client keep the text as it was sent.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class MCPRequestLogFormattingTest extends BaseGraphServerTest {
  // Line breaks as the different log readers know them, and other characters a terminal does not print
  private static final String SEPARATORS = "first\nsecond\r\nthird\tfourth\ffifth\u0085sixth\u2028seventh\u2029eighth\u007Fninth\u001Bend";
  private static final String ESCAPED    =
      "first\\nsecond\\r\\nthird\\tfourth\\u000cfifth\\u0085sixth\\u2028seventh\\u2029eighth\\u007fninth\\u001bend";
  private static final int    LONG       = 100_000;

  private MCPConfiguration   config;
  private ServerSecurityUser user;

  @BeforeEach
  void setupMCP() {
    config = MCPPlugin.of(getServer(0)).getConfiguration();
    config.setEnabled(true);
    config.setAllowReads(true);
    config.setToolProfile(MCPConfiguration.ToolProfile.ALL);
    final JSONObject reset = new JSONObject();
    reset.put("principalProfiles", (Object) null);
    reset.put("databases", (Object) null);
    config.updateFrom(reset);
    user = getServer(0).getSecurity().authenticate("root", DEFAULT_PASSWORD_FOR_TESTS, null);
  }

  @Test
  void aMethodNameIsLoggedOnOneLine() throws Exception {
    final List<String> lines = linesLoggedBy(() -> dispatch("ping" + SEPARATORS, new JSONObject()));

    assertThat(lines).containsExactly("MCP[http] ping" + ESCAPED + " (user=root)");
  }

  @Test
  void aToolNameIsLoggedOnOneLineAndAnsweredAsSent() throws Exception {
    final String name = "query" + SEPARATORS;
    final JSONObject[] reply = new JSONObject[1];

    final List<String> lines = linesLoggedBy(() -> reply[0] = dispatch("tools/call", new JSONObject().put("name", name)));

    assertThat(lines).containsExactly(//
        "MCP[http] tools/call (user=root)", //
        "MCP[http] tools/call 'query" + ESCAPED + "' {} (user=root)", //
        "MCP[http] tools/call 'query" + ESCAPED + "' -> error: Unknown tool: query" + ESCAPED);
    assertThat(reply[0].getJSONObject("result").getJSONArray("content").getJSONObject(0).getString("text"))//
        .isEqualTo("Unknown tool: " + name);
  }

  @Test
  void aResourceUriIsLoggedOnOneLineAndAnsweredAsSent() throws Exception {
    final String uri = "arcadedb://" + SEPARATORS;
    final JSONObject[] reply = new JSONObject[1];

    final List<String> lines = linesLoggedBy(() -> reply[0] = dispatch("resources/read", new JSONObject().put("uri", uri)));

    assertThat(lines).containsExactly(//
        "MCP[http] resources/read (user=root)", //
        "MCP[http] resources/read 'arcadedb://" + ESCAPED + "' (user=root)");
    assertThat(reply[0].getJSONObject("error").getString("message")).endsWith(uri);
  }

  @Test
  void aPromptNameIsLoggedOnOneLineAndAnsweredAsSent() throws Exception {
    final String name = "prompt" + SEPARATORS;
    final JSONObject[] reply = new JSONObject[1];

    final List<String> lines = linesLoggedBy(() -> reply[0] = dispatch("prompts/get", new JSONObject().put("name", name)));

    assertThat(lines).containsExactly(//
        "MCP[http] prompts/get (user=root)", //
        "MCP[http] prompts/get 'prompt" + ESCAPED + "' (user=root)");
    assertThat(reply[0].getJSONObject("error").getString("message")).endsWith(name);
  }

  @Test
  void argumentNamesAndRecordValuesAreLoggedOnOneLine() throws Exception {
    final JSONObject arguments = new JSONObject()//
        .put("name" + SEPARATORS, "value")//
        .put("record", new JSONObject().put("member", "a\u0085b\u007Fc"));

    final List<String> lines = linesLoggedBy(
        () -> dispatch("tools/call", new JSONObject().put("name", "list_databases").put("arguments", arguments)));

    assertThat(lines).hasSize(3).allSatisfy(MCPRequestLogFormattingTest::assertOneLine);
    assertThat(lines.get(1)).contains("name" + ESCAPED).contains("a\\u0085b\\u007fc");
  }

  @Test
  void longNamesAreAbbreviated() throws Exception {
    final String name = "n".repeat(LONG);

    final List<String> lines = linesLoggedBy(() -> {
      dispatch(name, new JSONObject());
      dispatch("tools/call", new JSONObject().put("name", name));
      dispatch("resources/read", new JSONObject().put("uri", name));
      return dispatch("prompts/get", new JSONObject().put("name", name));
    });

    assertThat(lines).hasSize(8).allSatisfy(line -> assertThat(line.length()).isLessThan(2_500));
    // The request lines carry the start of the name only; the failure of the unknown tool, which quotes it, has a larger bound
    assertThat(lines).filteredOn(line -> line.contains("nnn") && !line.contains("-> error")).hasSize(4)
        .allSatisfy(line -> assertThat(line).contains("nnn...").hasSizeLessThan(300));
    assertThat(lines).filteredOn(line -> line.contains("-> error")).singleElement()
        .satisfies(line -> assertThat(line).endsWith("nnn..."));
  }

  @Test
  void manyArgumentsAreAbbreviated() throws Exception {
    final JSONObject arguments = new JSONObject();
    for (int i = 0; i < 5_000; i++)
      arguments.put("argument" + i, i);

    final List<String> lines = linesLoggedBy(
        () -> dispatch("tools/call", new JSONObject().put("name", "list_databases").put("arguments", arguments)));

    assertThat(lines).hasSize(3).allSatisfy(line -> assertThat(line.length()).isLessThan(2_500));
    assertThat(lines.get(1)).contains("argument0=0").endsWith("... (user=root)");
  }

  @Test
  void aFailureThatQuotesTheDatabaseNameIsLoggedOnOneLine() throws Exception {
    final JSONObject arguments = new JSONObject().put("database", "db" + SEPARATORS).put("query", "RETURN 1");

    final List<String> lines = linesLoggedBy(
        () -> dispatch("tools/call", new JSONObject().put("name", "query").put("arguments", arguments)));

    assertThat(lines).hasSize(3).allSatisfy(MCPRequestLogFormattingTest::assertOneLine);
    assertThat(lines.get(lines.size() - 1)).contains("-> error: Database 'db" + ESCAPED + "' does not exist");
  }

  @Test
  void aFailureThatQuotesTheLanguageIsLoggedOnOneLine() throws Exception {
    final JSONObject arguments = new JSONObject()//
        .put("database", getDatabaseName())//
        .put("language", "lang" + SEPARATORS)//
        .put("query", "RETURN 1");

    final List<String> lines = linesLoggedBy(
        () -> dispatch("tools/call", new JSONObject().put("name", "query").put("arguments", arguments)));

    assertThat(lines).hasSize(3).allSatisfy(MCPRequestLogFormattingTest::assertOneLine);
    assertThat(lines.get(lines.size() - 1)).contains("lang" + ESCAPED);
  }

  @Test
  void theTextOfAFailureAndOfARefusalIsLoggedOnOneLineAndReturnedAsItIs() throws Exception {
    final MCPDispatcher dispatcher = new MCPDispatcher(getServer(0), config, "http");
    final String message = "message " + SEPARATORS;
    final String[] answers = new String[2];

    final List<String> lines = linesLoggedBy(() -> {
      answers[0] = dispatcher.failureMessage("tools/call 'query'", new SchemaException(message));
      answers[1] = dispatcher.refusalMessage("tools/call 'query'", new MCPRefusalException(message));
      return null;
    });

    assertThat(answers).containsExactly(message, message);
    assertThat(lines).containsExactly(//
        "MCP[http] tools/call 'query' -> error: message " + ESCAPED, //
        "MCP[http] tools/call 'query' -> permission denied: message " + ESCAPED);
  }

  @Test
  void aLongOriginIsAbbreviated() throws Exception {
    final HttpRequest request = HttpRequest.newBuilder(new URI(getServerHttpUrl(0, "/api/v1/mcp")))//
        .header("Authorization", "Basic " + Base64.getEncoder()
            .encodeToString(("root:" + DEFAULT_PASSWORD_FOR_TESTS).getBytes(StandardCharsets.UTF_8)))//
        .header("Content-Type", "application/json")//
        .header("Origin", "http://" + "o".repeat(5_000) + ".example.com")//
        .POST(HttpRequest.BodyPublishers.ofString("{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"ping\"}"))//
        .build();

    final List<String> lines = linesLoggedBy(
        () -> assertThat(HttpClient.newHttpClient().send(request, HttpResponse.BodyHandlers.ofString()).statusCode()).isEqualTo(403));

    assertThat(lines).singleElement().satisfies(line -> assertThat(line).contains("ooo...").hasSizeLessThan(300));
  }

  // ---- Helpers ----

  private JSONObject dispatch(final String method, final JSONObject params) {
    final JSONObject request = new JSONObject().put("jsonrpc", "2.0").put("id", 1).put("method", method).put("params", params);
    return new MCPDispatcher(getServer(0), config, "http").dispatch(request, user, MCPStdioServer.STDIO_CLIENT).json();
  }

  private static void assertOneLine(final String line) {
    assertThat(line.chars().noneMatch(c -> Character.isISOControl(c) || c == 0x2028 || c == 0x2029)).as(line).isTrue();
  }

  /** The lines the MCP classes write while {@code action} runs, formatted as the logger would. */
  private static List<String> linesLoggedBy(final Callable<?> action) throws Exception {
    final CapturingLogger logger = new CapturingLogger();
    final Logger previous = LogManager.instance().getLogger();
    LogManager.instance().setLogger(logger);
    try {
      action.call();
    } finally {
      LogManager.instance().setLogger(previous);
    }
    return logger.lines;
  }

  private static class CapturingLogger implements Logger {
    private final List<String> lines = new CopyOnWriteArrayList<>();

    @Override
    public void log(final Object requester, final Level level, final String message, final Throwable exception,
        final String context, final Object arg1, final Object arg2, final Object arg3, final Object arg4, final Object arg5,
        final Object arg6, final Object arg7, final Object arg8, final Object arg9, final Object arg10, final Object arg11,
        final Object arg12, final Object arg13, final Object arg14, final Object arg15, final Object arg16, final Object arg17) {
      if (message.startsWith("MCP["))
        lines.add(String.format(message, arg1, arg2, arg3, arg4, arg5, arg6, arg7, arg8, arg9, arg10, arg11, arg12, arg13, arg14, arg15,
            arg16, arg17));
    }

    @Override
    public void log(final Object requester, final Level level, final String message, final Throwable exception,
        final String context, final Object... args) {
      if (message.startsWith("MCP["))
        lines.add(String.format(message, args));
    }

    @Override
    public void flush() {
    }
  }
}
