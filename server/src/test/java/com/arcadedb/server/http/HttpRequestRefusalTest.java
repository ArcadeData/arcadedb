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

import com.arcadedb.network.HttpClientLifecycle;
import com.arcadedb.server.BaseGraphServerTest;
import com.arcadedb.server.StaticBaseServerTest;
import com.arcadedb.server.http.handler.NotFoundRouteHandler;
import io.undertow.Undertow;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.io.InputStream;
import java.net.HttpURLConnection;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.util.Base64;

import static com.arcadedb.server.StaticBaseServerTest.allocateFreePorts;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * What the server answers a request it refuses before any statement runs: a missing database name, missing credentials, a path
 * no route serves.
 */
class HttpRequestRefusalTest extends BaseGraphServerTest {
  // Regression: #12407
  // {@code GET /api/v1/exists/{database}} with an empty database name answered 200 {@code {"result":false}},
  // while the HTTP API reference lists a 400 for a request that names no database, and the sibling route
  // {@code GET /api/v1/progress/{database}} already answers 400 for the same empty name. The name is bound from the
  // path, so the request arrived with an empty name rather than with no name at all, and the handler's own check for a
  // missing name never saw it.
  @Nested
  class ExistsWithoutADatabaseName {
    @Test
    void aRequestThatNamesNoDatabaseIsRefused() throws Exception {
      final Response response = send("GET", "/api/v1/exists/");

      assertThat(response.status).as(response.body).isEqualTo(400);
      assertThat(response.body).as("the answer names the cause").contains("Database parameter is null");
    }

    @Test
    void aRequestWithABlankDatabaseNameIsRefused() throws Exception {
      final Response response = send("GET", "/api/v1/exists/%20");

      assertThat(response.status).as(response.body).isEqualTo(400);
      assertThat(response.body).as("the answer names the cause").contains("Database parameter is null");
    }

    @Test
    void aNameThatTheServerDoesNotCallEmptyIsNotRefused() throws Exception {
      // U+2003 (em space) is whitespace for String.isBlank() but not for String.trim(), which is what ArcadeDBServer.checkDatabaseNameIsValid
      // uses: a database of that name is valid, so the route must answer for it like for any other name instead of refusing the request.
      final Response response = send("GET", "/api/v1/exists/%E2%80%83");

      assertThat(response.status).as(response.body).isEqualTo(200);
      assertThat(response.body).as("no such database").contains("\"result\":false");
    }

    @Test
    void aDatabaseThatExistsStillAnswersTrue() throws Exception {
      final Response response = send("GET", "/api/v1/exists/" + getDatabaseName());

      assertThat(response.status).as(response.body).isEqualTo(200);
      assertThat(response.body).as("the database exists").contains("\"result\":true");
    }

    @Test
    void aDatabaseThatDoesNotExistStillAnswersFalse() throws Exception {
      final Response response = send("GET", "/api/v1/exists/nosuchdatabase12407");

      assertThat(response.status).as(response.body).isEqualTo(200);
      assertThat(response.body).as("the database does not exist").contains("\"result\":false");
    }

    private Response send(final String method, final String path) throws Exception {
      final HttpURLConnection connection = (HttpURLConnection) new URI(getServerHttpUrl(path)).toURL().openConnection();
      connection.setRequestMethod(method);
      final String credentials = Base64.getEncoder().encodeToString(("root:" + StaticBaseServerTest.DEFAULT_PASSWORD_FOR_TESTS).getBytes(StandardCharsets.UTF_8));
      connection.setRequestProperty("Authorization", "Basic " + credentials);
      try {
        connection.connect();
        final int status = connection.getResponseCode();
        final InputStream in = status >= 400 ? connection.getErrorStream() : connection.getInputStream();
        final String body = in == null ? "" : new String(in.readAllBytes(), StandardCharsets.UTF_8);
        return new Response(status, body);
      } finally {
        connection.disconnect();
      }
    }

    private record Response(int status, String body) {
    }
  }

  // Regression: #12408
  // A request that carried no credentials at all was answered 401 with an EMPTY error message, where every
  // other 401 of the API names its cause and the HTTP API reference says the 401 of this API answers "Authentication
  // failed".
  // <p>
  // The {@code WWW-Authenticate: Basic} challenge of that same answer is NOT part of the defect and stays: a request with no
  // credentials is exactly the one a browser sends when a person opens the Swagger UI page at {@code /api/v1/docs}, which has
  // no login form of its own, so the challenge is what makes the browser ask for the credentials (RFC 9110 15.5.2: a 401 has
  // to carry one). The answers to credentials that WERE sent carry none, so a browser does not open its native login dialog
  // over the login form of Studio, whose every request carries credentials.
  @Nested
  class RequestWithoutCredentials {
    @Test
    void aRequestWithoutCredentialsIs401WithAMessage() throws Exception {
      final Response response = send("GET", "/api/v1/databases", null);

      assertThat(response.status).as(response.body).isEqualTo(401);
      assertThat(response.body).as("the answer names the cause").contains("\"error\":\"Authentication failed\"");
      assertThat(response.body).as("the answer is not empty").doesNotContain("\"error\":\"\"");
    }

    @Test
    void aRequestWithoutCredentialsKeepsItsChallenge() throws Exception {
      final Response response = send("GET", "/api/v1/databases", null);

      assertThat(response.status).as(response.body).isEqualTo(401);
      assertThat(response.challenge).as("a client that answers a challenge (a browser, the JDK Authenticator, curl) needs it").isEqualTo("Basic");
    }

    @Test
    void theSwaggerUiPageWithoutCredentialsIsChallenged() throws Exception {
      // the page has no login form: the challenge of this answer is the only way a person can sign in to it from a browser
      final Response response = send("GET", "/api/v1/docs", null);

      assertThat(response.status).as(response.body).isEqualTo(401);
      assertThat(response.challenge).as("the browser opens its login dialog on this answer").isEqualTo("Basic");
    }

    @Test
    void theOtherCredentialFailuresKeepTheirAnswerAndSendNoChallenge() throws Exception {
      final Response wrong = send("GET", "/api/v1/databases", basic("root:wrong"));
      assertThat(wrong.status).as(wrong.body).isEqualTo(401);
      assertThat(wrong.body).as("a wrong password names the cause").contains("Authentication failed");
      assertThat(wrong.challenge).as("a challenge here would open the native login dialog over the login form of Studio").isNull();

      final Response malformed = send("GET", "/api/v1/databases", "Basic !!!not-base64!!!");
      assertThat(malformed.status).as(malformed.body).isEqualTo(401);
      assertThat(malformed.body).as("a malformed header names the cause").contains("Basic authentication error");
      assertThat(malformed.challenge).as("no challenge for a malformed header").isNull();

      final Response unsupported = send("GET", "/api/v1/databases", "Weird abcdef");
      assertThat(unsupported.status).as(unsupported.body).isEqualTo(401);
      assertThat(unsupported.body).as("an unsupported scheme names the cause").contains("Authentication not supported");
      assertThat(unsupported.challenge).as("no challenge for an unsupported scheme").isNull();

      final Response token = send("GET", "/api/v1/databases", "Bearer garbage");
      assertThat(token.status).as(token.body).isEqualTo(401);
      assertThat(token.body).as("a bad token names the cause").contains("Invalid or expired authentication token");
      assertThat(token.challenge).as("no challenge for a bad token").isNull();
    }

    @Test
    void correctCredentialsStillAuthenticate() throws Exception {
      final Response response = send("GET", "/api/v1/databases", basic("root:" + StaticBaseServerTest.DEFAULT_PASSWORD_FOR_TESTS));

      assertThat(response.status).as(response.body).isEqualTo(200);
    }

    private static String basic(final String credential) {
      return "Basic " + Base64.getEncoder().encodeToString(credential.getBytes(StandardCharsets.UTF_8));
    }

    private Response send(final String method, final String path, final String authorization) throws Exception {
      final HttpURLConnection connection = (HttpURLConnection) new URI(getServerHttpUrl(path)).toURL().openConnection();
      connection.setRequestMethod(method);
      if (authorization != null)
        connection.setRequestProperty("Authorization", authorization);
      try {
        connection.connect();
        final int status = connection.getResponseCode();
        final InputStream in = status >= 400 ? connection.getErrorStream() : connection.getInputStream();
        final String body = in == null ? "" : new String(in.readAllBytes(), StandardCharsets.UTF_8);
        return new Response(status, body, connection.getHeaderField("WWW-Authenticate"));
      } finally {
        connection.disconnect();
      }
    }

    private record Response(int status, String body, String challenge) {
    }
  }

  // Regression: #12410
  // A request to a path the server does not serve was answered 404 with an empty body: no {@code error}
  // field, no {@code X-Request-Id} and no {@code X-ArcadeDB-Replay-Protection}. The HTTP API reference promises that an
  // erroneous request has an {@code error} field and that every response carries those two headers.
  @Nested
  class UnknownPath {
    private Undertow undertow;

    @Test
    void anUnknownPathAnswersTheDocumentedEnvelope() throws Exception {
      final Response response = send("GET", "/api/v1/nosuchroute");

      assertThat(response.status).as(response.body).isEqualTo(404);
      assertThat(response.body).as("the answer carries the error field").contains("\"error\"");
      assertThat(response.requestId).as("the correlation id is on the answer").isNotNull();
      assertThat(response.replayProtection).as("the replay-protection header is on the answer").isNotNull();
    }

    @Test
    void anUnknownPathUnderTheAiPrefixAnswersTheDocumentedEnvelope() throws Exception {
      final Response response = send("GET", "/api/v1/ai/nosuchroute");

      assertThat(response.status).as(response.body).isEqualTo(404);
      assertThat(response.body).as("the answer carries the error field").contains("\"error\"");
      assertThat(response.requestId).as("the correlation id is on the answer").isNotNull();
    }

    @Test
    void theRequestIdOfTheRequestIsEchoed() throws Exception {
      final Response response = send("GET", "/api/v1/nosuchroute", "my-request-id-12410");

      assertThat(response.status).as(response.body).isEqualTo(404);
      assertThat(response.requestId).as("the id the client sent is echoed").isEqualTo("my-request-id-12410");
      assertThat(response.body).as("the answer names the id it was given").contains("my-request-id-12410");
    }

    /**
     * A path that matches no prefix at all is answered by the handler the path handler hands it to. The server mounts
     * the Studio on {@code /} in development and test mode, and the Studio answers an unknown path with its own
     * "Not Found", so the handler is exercised here on its own.
     */
    @Test
    void aPathThatIsNotEvenAPrefixIsAnsweredByTheNotFoundHandler() throws Exception {
      final PluginPathHandler paths = new PluginPathHandler(new NotFoundRouteHandler());
      final int port = allocateFreePorts(1)[0];
      undertow = Undertow.builder().addHttpListener(port, "127.0.0.1").setHandler(paths).build();
      undertow.start();
      final HttpClient client = HttpClient.newHttpClient();
      try {
        final HttpResponse<String> response = client.send(
            HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/nosuchpath")).GET().build(),
            HttpResponse.BodyHandlers.ofString());

        assertThat(response.statusCode()).as(response.body()).isEqualTo(404);
        assertThat(response.body()).as("the answer carries the error field").contains("\"error\"");
        assertThat(response.headers().firstValue("X-Request-Id")).as("the correlation id is on the answer").isPresent();
        assertThat(response.headers().firstValue("X-ArcadeDB-Replay-Protection")).as("the replay-protection header is on the answer")
            .isPresent();
      } finally {
        HttpClientLifecycle.close(client);
        undertow.stop();
        undertow = null;
      }
    }

    @Test
    void aRegisteredRouteStillAnswersAsBefore() throws Exception {
      final Response response = send("GET", "/api/v1/databases");

      assertThat(response.status).as(response.body).isEqualTo(200);
      assertThat(response.body).as("a registered route still answers with its result").contains("\"result\"");
    }

    private Response send(final String method, final String path) throws Exception {
      return send(method, path, null);
    }

    private Response send(final String method, final String path, final String requestId) throws Exception {
      final HttpURLConnection connection = (HttpURLConnection) new URI(getServerHttpUrl(path)).toURL().openConnection();
      connection.setRequestMethod(method);
      final String credentials = Base64.getEncoder().encodeToString(("root:" + StaticBaseServerTest.DEFAULT_PASSWORD_FOR_TESTS).getBytes(StandardCharsets.UTF_8));
      connection.setRequestProperty("Authorization", "Basic " + credentials);
      if (requestId != null)
        connection.setRequestProperty("X-Request-Id", requestId);
      try {
        connection.connect();
        final int status = connection.getResponseCode();
        final InputStream in = status >= 400 ? connection.getErrorStream() : connection.getInputStream();
        final String body = in == null ? "" : new String(in.readAllBytes(), StandardCharsets.UTF_8);
        return new Response(status, body, connection.getHeaderField("X-Request-Id"),
            connection.getHeaderField("X-ArcadeDB-Replay-Protection"));
      } finally {
        connection.disconnect();
      }
    }

    private record Response(int status, String body, String requestId, String replayProtection) {
    }
  }
}
