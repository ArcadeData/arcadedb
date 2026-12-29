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

import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.BaseGraphServerTest;
import com.arcadedb.server.security.ServerSecurityUser;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.BufferedReader;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.InputStreamReader;
import java.io.PrintStream;
import java.net.HttpURLConnection;
import java.net.Socket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Transport-envelope conformance for the Model Context Protocol version advertised by
 * {@link MCPDispatcher#MCP_PROTOCOL_VERSION} (issue #5394): JSON-RPC batches, one-way notification
 * and response handling, request-id validation, accepted-message HTTP status, GET handling and
 * Origin validation.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class MCPTransportConformanceTest extends BaseGraphServerTest {

  private String getMcpUrl() {
    return "http://127.0.0.1:" + getServer(0).getHttpServer().getPort() + "/api/v1/mcp";
  }

  @BeforeEach
  void enableMCP() {
    final MCPConfiguration config = MCPPlugin.of(getServer(0)).getConfiguration();
    config.setEnabled(true);
    config.setAllowReads(true);
    config.setAllowedUsers(List.of("root"));
    config.setAllowedOrigins(List.of());
  }

  // ---------------------------------------------------------------- notifications

  @Test
  void notificationReturns202WithoutBody() throws Exception {
    // MCP 2025-03-26: a POST accepted with only notifications must answer 202 Accepted with no body.
    final Response response = post(new JSONObject()
        .put("jsonrpc", "2.0")
        .put("method", "notifications/initialized")
        .put("params", new JSONObject()).toString(), null);

    assertThat(response.status).isEqualTo(202);
    assertThat(response.body).isEmpty();
  }

  @Test
  void unknownNotificationIsSilentlyAccepted() throws Exception {
    // A receiver must not send a response to ANY notification. Before the fix only
    // 'notifications/initialized' was special-cased and every other notification fell through to the
    // default branch, producing a 'Method not found' error carrying a null id.
    final Response response = post(new JSONObject()
        .put("jsonrpc", "2.0")
        .put("method", "notifications/cancelled")
        .put("params", new JSONObject().put("requestId", 1)).toString(), null);

    assertThat(response.status).isEqualTo(202);
    assertThat(response.body).isEmpty();
  }

  // ---------------------------------------------------------------- request envelope

  @Test
  void requestWithExplicitNullIdIsRejected() throws Exception {
    // A request that expects a response must carry a string or integer id; an explicit null is invalid.
    final Response response = post("{\"jsonrpc\":\"2.0\",\"id\":null,\"method\":\"tools/list\"}", null);

    assertThat(response.status).isEqualTo(200);
    final JSONObject json = new JSONObject(response.body);
    assertThat(json.has("error")).isTrue();
    assertThat(json.getJSONObject("error").getInt("code")).isEqualTo(-32600);
  }

  /**
   * A member of the wrong JSON type must still produce a JSON-RPC envelope. The defaulting accessors fall back only
   * for an absent or null member, so a member that is present but of another shape raises out of the read, and a
   * read placed where nothing can answer for it reaches the transport as an HTTP 500 with no envelope at all.
   */
  @Test
  void requestWithNonObjectParamsIsRejected() throws Exception {
    final Response response = post("{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"ping\",\"params\":[\"a\"]}", null);

    assertThat(response.status).isEqualTo(200);
    final JSONObject json = new JSONObject(response.body);
    assertThat(json.has("error")).isTrue();
    assertThat(json.getJSONObject("error").getInt("code")).isEqualTo(-32600);
  }

  /**
   * JSON-RPC 2.0 types 'method' as a String, but the value used to be read through an accessor that delegates to
   * Gson, which unwraps a one-element array to that element and raises only for any other size. Array arity
   * therefore decided whether the request was executed or rejected: {@code ["ping"]} dispatched ping while
   * {@code ["ping","x"]} was refused. Both are the same malformed shape and both must be refused.
   */
  @Test
  void requestWithSingleElementArrayMethodIsRejected() throws Exception {
    final Response response = post("{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":[\"ping\"]}", null);

    assertThat(response.status).isEqualTo(200);
    final JSONObject json = new JSONObject(response.body);
    assertThat(json.has("result")).isFalse();
    assertThat(json.has("error")).isTrue();
    assertThat(json.getJSONObject("error").getInt("code")).isEqualTo(-32600);
  }

  /**
   * The accessor also stringifies a bare non-string primitive, so a numeric or boolean 'method' used to reach the
   * dispatch switch as its text form and be answered with 'Method not found' rather than an invalid request.
   */
  @Test
  void requestWithNonStringPrimitiveMethodIsRejected() throws Exception {
    for (final String method : new String[] { "42", "true" }) {
      final Response response = post("{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":" + method + "}", null);

      assertThat(response.status).as("method=%s", method).isEqualTo(200);
      final JSONObject json = new JSONObject(response.body);
      assertThat(json.has("error")).as("method=%s", method).isTrue();
      assertThat(json.getJSONObject("error").getInt("code")).as("method=%s", method).isEqualTo(-32600);
    }
  }

  /**
   * The same coercion applied to every string-typed params member. Each payload below names a target that exists,
   * so before the fix the coerced value was dispatched and the call succeeded.
   */
  @Test
  void toolsCallWithSingleElementArrayNameIsRejected() throws Exception {
    final Response response = post(
        "{\"jsonrpc\":\"2.0\",\"id\":2,\"method\":\"tools/call\",\"params\":{\"name\":[\"list_databases\"]}}", null);

    assertThat(response.status).isEqualTo(200);
    final JSONObject json = new JSONObject(response.body);
    assertThat(json.has("result")).isFalse();
    assertThat(json.has("error")).isTrue();
    assertThat(json.getJSONObject("error").getInt("code")).isEqualTo(-32602);
  }

  @Test
  void requestWithNonStringMethodIsRejected() throws Exception {
    // An object rather than a one-element array. Both are refused now, but they were not always: the array shape
    // used to be unwrapped into a call to ping, which is what requestWithSingleElementArrayMethodIsRejected pins.
    final Response response = post("{\"jsonrpc\":\"2.0\",\"id\":2,\"method\":{}}", null);

    assertThat(response.status).isEqualTo(200);
    final JSONObject json = new JSONObject(response.body);
    assertThat(json.has("error")).isTrue();
    assertThat(json.getJSONObject("error").getInt("code")).isEqualTo(-32600);
  }

  @Test
  void toolsCallWithNonObjectArgumentsIsRejected() throws Exception {
    final Response response = post(
        "{\"jsonrpc\":\"2.0\",\"id\":3,\"method\":\"tools/call\","
            + "\"params\":{\"name\":\"list_databases\",\"arguments\":[\"a\"]}}", null);

    assertThat(response.status).isEqualTo(200);
    final JSONObject json = new JSONObject(response.body);
    assertThat(json.has("error")).isTrue();
    assertThat(json.getJSONObject("error").getInt("code")).isEqualTo(-32602);
  }

  @Test
  void resourcesReadWithNonStringUriIsRejected() throws Exception {
    final Response response = post(
        "{\"jsonrpc\":\"2.0\",\"id\":4,\"method\":\"resources/read\",\"params\":{\"uri\":{}}}", null);

    assertThat(response.status).isEqualTo(200);
    final JSONObject json = new JSONObject(response.body);
    assertThat(json.has("error")).isTrue();
    assertThat(json.getJSONObject("error").getInt("code")).isEqualTo(-32602);
  }

  /**
   * The response probe reads 'jsonrpc' before any other member is examined, so it is the one read that cannot be
   * placed under a guard: it decides whether a reply is owed at all. It therefore compares the member without
   * demanding a string, and a non-string one simply means the payload is not a response.
   */
  @Test
  void nonStringJsonrpcMemberIsAnsweredRatherThanFailed() throws Exception {
    for (final String jsonrpc : new String[] { "{}", "[\"2.0\",\"x\"]" }) {
      final Response response = post("{\"jsonrpc\":" + jsonrpc + ",\"id\":1}", null);

      assertThat(response.status).as("payload with jsonrpc=%s", jsonrpc).isEqualTo(200);
      final JSONObject json = new JSONObject(response.body);
      assertThat(json.has("error")).as("payload with jsonrpc=%s", jsonrpc).isTrue();
    }
  }

  /**
   * The tools/call request log is built above the handler's try, and it resolves the setting key to decide whether
   * to mask a secret value. A key of another JSON type raised out of that read, so the request failed before the
   * tool ran and reached the transport as an HTTP 500 with no envelope.
   */
  @Test
  void toolsCallWithNonStringSettingKeyStillAnswersWithAnEnvelope() throws Exception {
    final Response response = post(
        "{\"jsonrpc\":\"2.0\",\"id\":6,\"method\":\"tools/call\","
            + "\"params\":{\"name\":\"set_server_setting\",\"arguments\":{\"key\":{},\"value\":\"x\"}}}", null);

    assertThat(response.status).isEqualTo(200);
    final JSONObject json = new JSONObject(response.body);
    assertThat(json.getString("jsonrpc")).isEqualTo("2.0");
    // The argument is the tool's, not a JSON-RPC member, so the tool rejects it as a tool error rather than -32602.
    assertThat(json.has("error") || json.getJSONObject("result").getBoolean("isError")).isTrue();
  }

  @Test
  void promptsGetWithNonStringNameIsRejected() throws Exception {
    final Response response = post(
        "{\"jsonrpc\":\"2.0\",\"id\":5,\"method\":\"prompts/get\",\"params\":{\"name\":{}}}", null);

    assertThat(response.status).isEqualTo(200);
    final JSONObject json = new JSONObject(response.body);
    assertThat(json.has("error")).isTrue();
    assertThat(json.getJSONObject("error").getInt("code")).isEqualTo(-32602);
  }

  @Test
  void resourcesReadWithSingleElementArrayUriIsRejected() throws Exception {
    final Response response = post(
        "{\"jsonrpc\":\"2.0\",\"id\":3,\"method\":\"resources/read\","
            + "\"params\":{\"uri\":[\"arcadedb://graph/schema\"]}}", null);

    assertThat(response.status).isEqualTo(200);
    final JSONObject json = new JSONObject(response.body);
    assertThat(json.has("result")).isFalse();
    assertThat(json.has("error")).isTrue();
    assertThat(json.getJSONObject("error").getInt("code")).isEqualTo(-32602);
  }

  @Test
  void promptsGetWithSingleElementArrayNameIsRejected() throws Exception {
    // Both required arguments are supplied, so the only thing wrong with this request is the shape of 'name'.
    // Omitting them would make the assertion pass on the missing-argument path and prove nothing.
    final Response response = post(
        "{\"jsonrpc\":\"2.0\",\"id\":4,\"method\":\"prompts/get\","
            + "\"params\":{\"name\":[\"graphrag_query\"],"
            + "\"arguments\":{\"database\":\"graph\",\"question\":\"who?\"}}}", null);

    assertThat(response.status).isEqualTo(200);
    final JSONObject json = new JSONObject(response.body);
    assertThat(json.has("result")).isFalse();
    assertThat(json.has("error")).isTrue();
    assertThat(json.getJSONObject("error").getInt("code")).isEqualTo(-32602);
  }

  /**
   * The guard rejects by JSON type, so an absent member must still fall back to its default rather than be caught
   * by it. A request with no 'params' reaches the same handler as one carrying an empty object.
   */
  @Test
  void absentAndNullStringMembersStillFallBackToTheirDefault() throws Exception {
    for (final String params : new String[] { "", ",\"params\":{}", ",\"params\":{\"name\":null}" }) {
      final Response response = post("{\"jsonrpc\":\"2.0\",\"id\":5,\"method\":\"tools/call\"" + params + "}", null);

      assertThat(response.status).as("params=%s", params).isEqualTo(200);
      final JSONObject json = new JSONObject(response.body);
      // An absent name defaults to the empty string, which is a well-formed request naming no tool. That is an
      // unknown tool, answered as an isError tool envelope, and must stay distinct from the -32602 a malformed
      // member now produces.
      assertThat(json.has("error")).as("params=%s", params).isFalse();
      assertThat(json.getJSONObject("result").getBoolean("isError")).as("params=%s", params).isTrue();
    }
  }

  @Test
  void requestWithFractionalIdIsRejected() throws Exception {
    final Response response = post("{\"jsonrpc\":\"2.0\",\"id\":1.5,\"method\":\"tools/list\"}", null);

    final JSONObject json = new JSONObject(response.body);
    assertThat(json.has("error")).isTrue();
    assertThat(json.getJSONObject("error").getInt("code")).isEqualTo(-32600);
  }

  @Test
  void requestWithStringIdIsAccepted() throws Exception {
    final Response response = post(new JSONObject()
        .put("jsonrpc", "2.0")
        .put("id", "req-1")
        .put("method", "ping").toString(), null);

    final JSONObject json = new JSONObject(response.body);
    assertThat(json.has("result")).isTrue();
    assertThat(json.getString("id")).isEqualTo("req-1");
  }

  // ---------------------------------------------------------------- batches

  @Test
  void batchOfRequestsReturnsArrayOfResponses() throws Exception {
    final JSONArray batch = new JSONArray()
        .put(new JSONObject().put("jsonrpc", "2.0").put("id", 1).put("method", "ping"))
        .put(new JSONObject().put("jsonrpc", "2.0").put("id", 2).put("method", "tools/list"));

    final Response response = post(batch.toString(), null);

    assertThat(response.status).isEqualTo(200);
    final JSONArray responses = new JSONArray(response.body);
    assertThat(responses.length()).isEqualTo(2);
    assertThat(responses.getJSONObject(0).getInt("id")).isEqualTo(1);
    assertThat(responses.getJSONObject(0).has("result")).isTrue();
    assertThat(responses.getJSONObject(1).getInt("id")).isEqualTo(2);
    assertThat(responses.getJSONObject(1).getJSONObject("result").has("tools")).isTrue();
  }

  @Test
  void batchOfOnlyNotificationsReturns202WithoutBody() throws Exception {
    final JSONArray batch = new JSONArray()
        .put(new JSONObject().put("jsonrpc", "2.0").put("method", "notifications/initialized"))
        .put(new JSONObject().put("jsonrpc", "2.0").put("method", "notifications/cancelled"));

    final Response response = post(batch.toString(), null);

    assertThat(response.status).isEqualTo(202);
    assertThat(response.body).isEmpty();
  }

  @Test
  void batchMixesRequestsAndNotifications() throws Exception {
    // The notification contributes no entry: the array must hold exactly the one request response.
    final JSONArray batch = new JSONArray()
        .put(new JSONObject().put("jsonrpc", "2.0").put("method", "notifications/initialized"))
        .put(new JSONObject().put("jsonrpc", "2.0").put("id", 7).put("method", "ping"));

    final Response response = post(batch.toString(), null);

    assertThat(response.status).isEqualTo(200);
    final JSONArray responses = new JSONArray(response.body);
    assertThat(responses.length()).isEqualTo(1);
    assertThat(responses.getJSONObject(0).getInt("id")).isEqualTo(7);
  }

  @Test
  void batchWithNonObjectElementReportsInvalidRequestForThatElementOnly() throws Exception {
    final Response response = post("[1,{\"jsonrpc\":\"2.0\",\"id\":9,\"method\":\"ping\"}]", null);

    assertThat(response.status).isEqualTo(200);
    final JSONArray responses = new JSONArray(response.body);
    assertThat(responses.length()).isEqualTo(2);
    assertThat(responses.getJSONObject(0).getJSONObject("error").getInt("code")).isEqualTo(-32600);
    assertThat(responses.getJSONObject(1).getInt("id")).isEqualTo(9);
    assertThat(responses.getJSONObject(1).has("result")).isTrue();
  }

  @Test
  void emptyBatchIsRejected() throws Exception {
    final Response response = post("[]", null);

    final JSONObject json = new JSONObject(response.body);
    assertThat(json.getJSONObject("error").getInt("code")).isEqualTo(-32600);
  }

  @Test
  void batchSizeIsLimited() throws Exception {
    final Response atTheLimit = post(batchOfZeros(MCPDispatcher.MAX_BATCH_ELEMENTS), null);
    assertThat(atTheLimit.status).isEqualTo(200);
    assertThat(new JSONArray(atTheLimit.body).length()).isEqualTo(MCPDispatcher.MAX_BATCH_ELEMENTS);

    final Response over = post(batchOfZeros(MCPDispatcher.MAX_BATCH_ELEMENTS + 1), null);
    assertThat(over.status).isEqualTo(200);
    final JSONObject error = new JSONObject(over.body).getJSONObject("error");
    assertThat(error.getInt("code")).isEqualTo(-32600);
    assertThat(error.getString("message")).contains("batch too large");
  }

  @Test
  void disabledEndpointAnswersABatchOnce() throws Exception {
    MCPPlugin.of(getServer(0)).getConfiguration().setEnabled(false);

    final Response response = post(batchOfZeros(1_000), null);

    assertThat(response.status).isEqualTo(503);
    assertThat(new JSONObject(response.body).getJSONObject("error").getString("message")).contains("disabled");
  }

  @Test
  void userNotAllowedAnswersABatchOnce() throws Exception {
    MCPPlugin.of(getServer(0)).getConfiguration().setAllowedUsers(List.of("somebodyElse"));

    final Response response = post("[1,{\"jsonrpc\":\"2.0\",\"id\":9,\"method\":\"ping\"}]", null);

    assertThat(response.status).isEqualTo(403);
    assertThat(new JSONObject(response.body).getJSONObject("error").getString("message")).contains("not authorized");
  }

  @Test
  void stdioLimitsTheBatchSize() throws Exception {
    final JSONObject response = new JSONObject(runStdio(batchOfZeros(MCPDispatcher.MAX_BATCH_ELEMENTS + 1) + "\n").trim());
    assertThat(response.getJSONObject("error").getString("message")).contains("batch too large");
  }

  private static String batchOfZeros(final int elements) {
    return "[" + "0,".repeat(elements - 1) + "0]";
  }

  @Test
  void malformedArrayBodyIsReportedAsAParseError() throws Exception {
    // A body that starts as an array but does not parse must not be mistaken for an empty request: the MCP
    // endpoint answers the JSON-RPC parse error (-32700) over HTTP 200.
    final Response response = post("[{\"jsonrpc\":\"2.0\",\"id\":5,\"method\":\"ping\"}", null);

    assertThat(response.status).isEqualTo(200);
    final JSONObject json = new JSONObject(response.body);
    assertThat(json.getJSONObject("error").getInt("code")).isEqualTo(-32700);
  }

  @Test
  void malformedObjectBodyIsReportedAsAParseErrorNotAnHttpError() throws Exception {
    // The shared request pipeline answers an unparseable body with HTTP 400 for every other route (issue #10395); JSON-RPC has
    // an error of its own for it, so this endpoint opts out and keeps answering -32700 over HTTP 200.
    for (final String body : new String[] { "{\"jsonrpc\":\"2.0\",\"id\":5,\"method\":", "not json", "123" }) {
      final Response response = post(body, null);

      assertThat(response.status).as(body).isEqualTo(200);
      assertThat(new JSONObject(response.body).getJSONObject("error").getInt("code")).as(body).isEqualTo(-32700);
    }
  }

  @Test
  void batchOfOnlyResponsesReturns202WithoutBody() throws Exception {
    final JSONArray batch = new JSONArray()
        .put(new JSONObject().put("jsonrpc", "2.0").put("id", 1).put("result", new JSONObject()))
        .put(new JSONObject().put("jsonrpc", "2.0").put("id", 2)
            .put("error", new JSONObject().put("code", -32601).put("message", "Method not found")));

    final Response response = post(batch.toString(), null);

    assertThat(response.status).isEqualTo(202);
    assertThat(response.body).isEmpty();
  }

  @Test
  void singleResponseMessageReturns202WithoutBody() throws Exception {
    final Response response = post(new JSONObject()
        .put("jsonrpc", "2.0")
        .put("id", 8)
        .put("result", new JSONObject()).toString(), null);

    assertThat(response.status).isEqualTo(202);
    assertThat(response.body).isEmpty();
  }

  // ---------------------------------------------------------------- HTTP method handling

  @Test
  void getReturns405WithAllowHeader() throws Exception {
    final HttpURLConnection connection = (HttpURLConnection) new URI(getMcpUrl()).toURL().openConnection();
    connection.setRequestMethod("GET");
    connection.setRequestProperty("Authorization", getBasicAuth());
    connection.connect();

    try {
      assertThat(connection.getResponseCode()).isEqualTo(405);
      assertThat(connection.getHeaderField("Allow")).contains("POST");
    } finally {
      connection.disconnect();
    }
  }

  // ---------------------------------------------------------------- Origin validation

  @Test
  void crossOriginRequestIsRejected() throws Exception {
    // DNS-rebinding mitigation: a browser page served from another origin must not drive the endpoint.
    final Response response = post(new JSONObject()
        .put("jsonrpc", "2.0")
        .put("id", 1)
        .put("method", "ping").toString(), "http://evil.example.com");

    assertThat(response.status).isEqualTo(403);
  }

  @Test
  void loopbackOriginIsAccepted() throws Exception {
    final Response response = post(new JSONObject()
        .put("jsonrpc", "2.0")
        .put("id", 1)
        .put("method", "ping").toString(), "http://localhost:" + getServer(0).getHttpServer().getPort());

    assertThat(response.status).isEqualTo(200);
    assertThat(new JSONObject(response.body).has("result")).isTrue();
  }

  @Test
  void configuredOriginIsAccepted() throws Exception {
    MCPPlugin.of(getServer(0)).getConfiguration().setAllowedOrigins(List.of("http://studio.example.com"));
    try {
      final Response response = post(new JSONObject()
          .put("jsonrpc", "2.0")
          .put("id", 1)
          .put("method", "ping").toString(), "http://studio.example.com");

      assertThat(response.status).isEqualTo(200);
    } finally {
      MCPPlugin.of(getServer(0)).getConfiguration().setAllowedOrigins(List.of());
    }
  }

  @Test
  void absentOriginIsAccepted() throws Exception {
    // Non-browser MCP clients send no Origin at all; they must keep working.
    final Response response = post(new JSONObject()
        .put("jsonrpc", "2.0")
        .put("id", 1)
        .put("method", "ping").toString(), null);

    assertThat(response.status).isEqualTo(200);
  }

  @Test
  void matchingAttackerOriginAndHostAreRejected() throws Exception {
    final String payload = new JSONObject()
        .put("jsonrpc", "2.0")
        .put("id", 1)
        .put("method", "ping").toString();
    final int port = getServer(0).getHttpServer().getPort();

    final int status = postWithAuthority(payload, "http://rebind.example", "rebind.example:" + port);

    assertThat(status).isEqualTo(403);
  }

  // ---------------------------------------------------------------- stdio transport

  @Test
  void stdioAcceptsBatchAndOmitsNotificationResponses() throws Exception {
    final String input = "[{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"ping\"},"
        + "{\"jsonrpc\":\"2.0\",\"method\":\"notifications/initialized\"}]\n";

    final JSONArray responses = new JSONArray(runStdio(input).trim());
    assertThat(responses.length()).isEqualTo(1);
    assertThat(responses.getJSONObject(0).getInt("id")).isEqualTo(1);
    assertThat(responses.getJSONObject(0).has("result")).isTrue();
  }

  @Test
  void stdioWritesNothingForNotificationOnlyBatch() throws Exception {
    final String input = "[{\"jsonrpc\":\"2.0\",\"method\":\"notifications/initialized\"}]\n";
    assertThat(runStdio(input).trim()).isEmpty();
  }

  @Test
  void stdioWritesNothingForSingleNotification() throws Exception {
    final String input = "{\"jsonrpc\":\"2.0\",\"method\":\"notifications/cancelled\"}\n";
    assertThat(runStdio(input).trim()).isEmpty();
  }

  @Test
  void stdioWritesNothingForResponseOnlyBatch() throws Exception {
    final String input = "[{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{}},"
        + "{\"jsonrpc\":\"2.0\",\"id\":2,\"error\":{\"code\":-32601,\"message\":\"Method not found\"}}]\n";
    assertThat(runStdio(input).trim()).isEmpty();
  }

  @Test
  void stdioWritesNothingForSingleResponse() throws Exception {
    final String input = "{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{}}\n";
    assertThat(runStdio(input).trim()).isEmpty();
  }

  @Test
  void stdioRejectsEmptyBatch() throws Exception {
    final JSONObject response = new JSONObject(runStdio("[]\n").trim());
    assertThat(response.getJSONObject("error").getInt("code")).isEqualTo(-32600);
  }

  private String runStdio(final String input) throws Exception {
    final ServerSecurityUser user = getServer(0).getSecurity().authenticate("root", DEFAULT_PASSWORD_FOR_TESTS, null);
    final ByteArrayOutputStream out = new ByteArrayOutputStream();
    try (final PrintStream printStream = new PrintStream(out, true, StandardCharsets.UTF_8)) {
      new MCPStdioServer(getServer(0), MCPPlugin.of(getServer(0)).getConfiguration(), user,
          new ByteArrayInputStream(input.getBytes(StandardCharsets.UTF_8)), printStream).run();
    }
    return out.toString(StandardCharsets.UTF_8);
  }

  // ---------------------------------------------------------------- helpers

  private record Response(int status, String body) {
  }

  /**
   * Uses {@link HttpClient} rather than {@code HttpURLConnection}: the latter silently drops an {@code Origin}
   * request header, which is on its restricted list, so the Origin tests could never send one.
   */
  private Response post(final String payload, final String origin) throws Exception {
    final HttpRequest.Builder builder = HttpRequest.newBuilder(new URI(getMcpUrl()))
        .header("Authorization", getBasicAuth())
        .header("Content-Type", "application/json")
        .POST(HttpRequest.BodyPublishers.ofString(payload, StandardCharsets.UTF_8));
    if (origin != null)
      builder.header("Origin", origin);

    final HttpResponse<String> response = HttpClient.newHttpClient()
        .send(builder.build(), HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));

    return new Response(response.statusCode(), response.body());
  }

  private int postWithAuthority(final String payload, final String origin, final String authority) throws Exception {
    final byte[] body = payload.getBytes(StandardCharsets.UTF_8);
    final String headers = "POST /api/v1/mcp HTTP/1.1\r\n"
        + "Host: " + authority + "\r\n"
        + "Origin: " + origin + "\r\n"
        + "Authorization: " + getBasicAuth() + "\r\n"
        + "Content-Type: application/json\r\n"
        + "Content-Length: " + body.length + "\r\n"
        + "Connection: close\r\n\r\n";

    try (final Socket socket = new Socket("127.0.0.1", getServer(0).getHttpServer().getPort())) {
      socket.getOutputStream().write(headers.getBytes(StandardCharsets.UTF_8));
      socket.getOutputStream().write(body);
      socket.getOutputStream().flush();

      final BufferedReader reader = new BufferedReader(
          new InputStreamReader(socket.getInputStream(), StandardCharsets.UTF_8));
      final String statusLine = reader.readLine();
      assertThat(statusLine).isNotNull();
      return Integer.parseInt(statusLine.split(" ")[1]);
    }
  }

  private static String getBasicAuth() {
    return "Basic " + Base64.getEncoder()
        .encodeToString(("root:" + DEFAULT_PASSWORD_FOR_TESTS).getBytes(StandardCharsets.UTF_8));
  }
}
