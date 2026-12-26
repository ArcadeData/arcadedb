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

import com.arcadedb.ContextConfiguration;
import com.arcadedb.GlobalConfiguration;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.BaseGraphServerTest;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.net.Socket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.util.Base64;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Which requests the server accepts from a web page: its own pages, the origins listed in
 * {@code arcadedb.server.httpAllowedOrigins}, and every client that is not a browser.
 */
class RequestOriginHttpTest extends BaseGraphServerTest {
  private static final HttpClient CLIENT        = HttpClient.newHttpClient();
  private static final String     OTHER         = "http://other.example";
  private static final String     CREATED_TYPE  = "OriginDoc";
  private static final String     CREATED_DB    = "originCreated";
  private static final String     CREATE_TYPE   = new JSONObject().put("language", "sql")
      .put("command", "create document type " + CREATED_TYPE).toString();
  private static final String     CREATE_SERVER = new JSONObject().put("command", "create database " + CREATED_DB).toString();
  private static final String     QUERY         = "/api/v1/query/graph/sql/select%201%20as%20one";

  @Override
  protected void onServerConfiguration(final ContextConfiguration config) {
    config.setValue(GlobalConfiguration.SERVER_PLUGINS, PluginRoutesTestPlugin.class.getName());
  }

  @AfterEach
  void resetTheList() {
    allow("");
    if (getServer(0).existsDatabase(CREATED_DB))
      getServer(0).getDatabaseForOperator(CREATED_DB).getEmbedded().drop();
  }

  @Test
  void aCommandFromAnotherOriginIsRefusedAndWritesNothing() throws Exception {
    final HttpResponse<String> response = send("POST", "/api/v1/command/graph", CREATE_TYPE, "Origin", OTHER);

    assertThat(response.statusCode()).as(response.body()).isEqualTo(403);
    assertThat(response.body()).contains("arcadedb.server.httpAllowedOrigins");
    assertThat(response.headers().firstValue("X-Request-Id")).isPresent();
    assertThat(typeCreated()).isFalse();

    // The body is parsed whatever its Content-Type says, so the type makes no difference either
    assertThat(send("POST", "/api/v1/command/graph", CREATE_TYPE, "Origin", OTHER, "Content-Type", "text/plain",
        "Sec-Fetch-Site", "cross-site").statusCode()).isEqualTo(403);
    assertThat(send("POST", "/api/v1/command/graph", CREATE_TYPE, "Origin", "null").statusCode()).isEqualTo(403);
    // Another port of the same host is another origin
    assertThat(send("POST", "/api/v1/command/graph", CREATE_TYPE, "Origin", "http://localhost:1").statusCode()).isEqualTo(403);
    assertThat(typeCreated()).isFalse();
  }

  @Test
  void aServerCommandFromAnotherOriginIsRefusedAndRunsNothing() throws Exception {
    assertThat(send("POST", "/api/v1/server", CREATE_SERVER, "Origin", OTHER).statusCode()).isEqualTo(403);
    assertThat(getServer(0).existsDatabase(CREATED_DB)).isFalse();

    assertThat(send("POST", "/api/v1/server", CREATE_SERVER).statusCode()).isEqualTo(200);
    assertThat(getServer(0).existsDatabase(CREATED_DB)).isTrue();
  }

  @Test
  void theRefusalComesBeforeTheAuthentication() throws Exception {
    final HttpResponse<String> response = CLIENT.send(HttpRequest.newBuilder(uri("/api/v1/databases")).header("Origin", OTHER)
        .GET().build(), HttpResponse.BodyHandlers.ofString());

    assertThat(response.statusCode()).isEqualTo(403);
    assertThat(response.headers().firstValue("WWW-Authenticate")).isEmpty();
  }

  @Test
  void aCommandWithNoOriginIsAccepted() throws Exception {
    assertThat(send("POST", "/api/v1/command/graph", CREATE_TYPE).statusCode()).isEqualTo(200);
    assertThat(typeCreated()).isTrue();
  }

  @Test
  void aCommandFromTheOriginOfTheServerIsAccepted() throws Exception {
    final URI server = uri("/");
    final String own = "http://" + server.getHost() + ":" + server.getPort();
    assertThat(send("POST", "/api/v1/command/graph", CREATE_TYPE, "Origin", own).statusCode()).isEqualTo(200);
    assertThat(typeCreated()).isTrue();
  }

  @Test
  void theServerBehindAReverseProxyAcceptsItsOwnPages() throws Exception {
    // HTTPS ends at the proxy, which passes the Host header on
    assertThat(raw("POST", "/api/v1/query/graph", "db.example.com", "Origin: https://db.example.com")).isEqualTo(200);
    // The proxy changes the Host header: the browser says it is the same origin, over HTTPS
    assertThat(raw("POST", "/api/v1/query/graph", "backend:2480", "Origin: https://db.example.com",
        "Sec-Fetch-Site: same-origin")).isEqualTo(200);
    // Over plain HTTP the browser does not, and the setting is the answer
    assertThat(raw("POST", "/api/v1/query/graph", "backend:2480", "Origin: http://db.example.com")).isEqualTo(403);
    allow("http://db.example.com");
    assertThat(raw("POST", "/api/v1/query/graph", "backend:2480", "Origin: http://db.example.com")).isEqualTo(200);
  }

  @Test
  void aListedOriginIsAccepted() throws Exception {
    allow(" https://app.example.com , http://OTHER.example/ ");
    assertThat(send("POST", "/api/v1/command/graph", CREATE_TYPE, "Origin", OTHER, "Sec-Fetch-Site", "cross-site").statusCode())
        .isEqualTo(200);
    assertThat(typeCreated()).isTrue();
    assertThat(send("GET", QUERY, null, "Origin", "http://unlisted.example").statusCode()).isEqualTo(403);

    // A page without an origin of its own cannot be listed by name
    allow("null");
    assertThat(send("GET", QUERY, null, "Origin", "null").statusCode()).isEqualTo(403);
    allow("*");
    assertThat(send("GET", QUERY, null, "Origin", "null").statusCode()).isEqualTo(200);
    assertThat(send("GET", QUERY, null, "Sec-Fetch-Site", "cross-site").statusCode()).isEqualTo(200);
  }

  @Test
  void aQueryByGetFollowsTheSameRule() throws Exception {
    assertThat(send("GET", QUERY, null).statusCode()).isEqualTo(200);
    assertThat(send("GET", QUERY, null, "Sec-Fetch-Site", "same-origin").statusCode()).isEqualTo(200);
    // Typed in the address bar
    assertThat(send("GET", QUERY, null, "Sec-Fetch-Site", "none", "Sec-Fetch-Mode", "navigate").statusCode()).isEqualTo(200);

    assertThat(send("GET", QUERY, null, "Origin", OTHER).statusCode()).isEqualTo(403);
    // A browser sends no Origin with an image or a link
    assertThat(send("GET", QUERY, null, "Sec-Fetch-Site", "cross-site", "Sec-Fetch-Mode", "no-cors").statusCode()).isEqualTo(403);
    assertThat(send("GET", QUERY, null, "Sec-Fetch-Site", "same-site", "Sec-Fetch-Mode", "no-cors").statusCode()).isEqualTo(403);
    assertThat(send("GET", QUERY, null, "Sec-Fetch-Site", "cross-site", "Sec-Fetch-Mode", "navigate").statusCode())
        .isEqualTo(403);
  }

  @Test
  void aLinkOnAnotherSiteOpensAPage() throws Exception {
    for (final String page : new String[] { "/", "/api/v1/docs" })
      assertThat(send("GET", page, null, "Sec-Fetch-Site", "cross-site", "Sec-Fetch-Mode", "navigate").statusCode())
          .as(page).isEqualTo(200);
    assertThat(send("POST", "/", "{}", "Origin", OTHER).statusCode()).isEqualTo(403);
  }

  @Test
  void aWebSocketFollowsTheSameRule() throws Exception {
    final String host = "localhost:" + getServerHttpPort();
    assertThat(webSocket(host)).isEqualTo(101);
    assertThat(webSocket(host, "Origin: http://" + host)).isEqualTo(101);
    assertThat(webSocket(host, "Origin: " + OTHER)).isEqualTo(403);
    allow(OTHER);
    assertThat(webSocket(host, "Origin: " + OTHER)).isEqualTo(101);
  }

  @Test
  void aPluginHandlerOfItsOwnClassFollowsTheSameRule() throws Exception {
    final HttpResponse<String> refused = send("POST", PluginRoutesTestPlugin.PATH, "{}", "Origin", OTHER);
    assertThat(refused.statusCode()).isEqualTo(403);
    assertThat(refused.body()).contains("arcadedb.server.httpAllowedOrigins");

    assertThat(send("POST", PluginRoutesTestPlugin.PATH, "{}").statusCode()).isEqualTo(200);
  }

  private void allow(final String origins) {
    getServer(0).getConfiguration().setValue(GlobalConfiguration.SERVER_HTTP_ALLOWED_ORIGINS, origins);
  }

  private boolean typeCreated() {
    return getServerDatabase(0, getDatabaseName()).getSchema().existsType(CREATED_TYPE);
  }

  private URI uri(final String path) {
    return URI.create(getServerHttpUrl(path));
  }

  private HttpResponse<String> send(final String method, final String path, final String body, final String... headers)
      throws Exception {
    final HttpRequest.Builder request = HttpRequest.newBuilder(uri(path)).header("Authorization", basicAuth())
        .method(method, body == null ? HttpRequest.BodyPublishers.noBody() : HttpRequest.BodyPublishers.ofString(body));
    for (int i = 0; i < headers.length; i += 2)
      request.header(headers[i], headers[i + 1]);
    return CLIENT.send(request.build(), HttpResponse.BodyHandlers.ofString());
  }

  private int webSocket(final String host, final String... headers) throws Exception {
    final String[] all = new String[headers.length + 3];
    all[0] = "Upgrade: websocket";
    all[1] = "Sec-WebSocket-Version: 13";
    all[2] = "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==";
    System.arraycopy(headers, 0, all, 3, headers.length);
    return exchange("GET", "/ws", host, "Upgrade", "", all);
  }

  private int raw(final String method, final String path, final String host, final String... headers) throws Exception {
    return exchange(method, path, host, "close",
        new JSONObject().put("language", "sql").put("command", "select 1 as one").toString(), headers);
  }

  /** Over a plain socket, because {@link HttpClient} sets the {@code Host} header itself and allows no other value. */
  private int exchange(final String method, final String path, final String host, final String connection, final String body,
      final String... headers) throws Exception {
    final StringBuilder request = new StringBuilder(method + " " + path + " HTTP/1.1\r\nHost: " + host + "\r\nAuthorization: "
        + basicAuth() + "\r\nConnection: " + connection + "\r\n");
    for (final String header : headers)
      request.append(header).append("\r\n");
    if (!body.isEmpty())
      request.append("Content-Length: ").append(body.length()).append("\r\n");
    request.append("\r\n").append(body);

    try (final Socket socket = new Socket("localhost", getServerHttpPort())) {
      socket.getOutputStream().write(request.toString().getBytes(StandardCharsets.UTF_8));
      socket.getOutputStream().flush();
      final String status = new BufferedReader(new InputStreamReader(socket.getInputStream(), StandardCharsets.UTF_8)).readLine();
      assertThat(status).isNotNull();
      return Integer.parseInt(status.split(" ")[1]);
    }
  }

  private static String basicAuth() {
    return "Basic " + Base64.getEncoder()
        .encodeToString(("root:" + DEFAULT_PASSWORD_FOR_TESTS).getBytes(StandardCharsets.UTF_8));
  }
}
