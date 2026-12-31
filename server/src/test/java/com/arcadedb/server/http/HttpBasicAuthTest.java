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

import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.remote.RemoteDatabase;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.BaseGraphServerTest;
import com.arcadedb.server.security.ServerSecurity;
import com.arcadedb.server.security.ServerSecurityException;
import java.io.InputStream;
import java.net.HttpURLConnection;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * HTTP Basic authentication: how the credential is parsed and what a failed authentication answers.
 */
class HttpBasicAuthTest {
  // Regression: #10109 wrong Basic credentials answered 403 instead of 401
  /**
   * Issue #10109: a request whose HTTP Basic credentials fail to authenticate was answered 403 "Security error", the
   * same answer as an authenticated caller asking for something it is not allowed. RFC 9110 15.5.2 makes it a 401
   * ("lacks valid authentication credentials"), which is also what an invalid bearer or API token already got. 403
   * stays reserved for an authenticated principal that is refused.
   */
  @Nested
  class WrongCredentialsAnswer401 extends BaseGraphServerTest {

    private static final String USER     = "user10109";
    private static final String PASSWORD = "Passw0rd10109!";
    private static final String LOCKED   = "locked10109";

    @BeforeEach
    void createUsers() {
      final ServerSecurity security = getServer(0).getSecurity();
      if (!security.existsUser(USER))
        security.createUser(USER, PASSWORD);
      if (!security.existsUser(LOCKED))
        security.createUser(LOCKED, PASSWORD);
    }

    @AfterEach
    void dropUsers() {
      getServer(0).getSecurity().dropUser(USER);
      getServer(0).getSecurity().dropUser(LOCKED);
    }

    @Test
    void loginWithAWrongPasswordIs401() throws Exception {
      final Response response = send("POST", "/api/v1/login", basic(USER + ":wrong"));
      assertThat(response.status).as(response.body).isEqualTo(401);
      assertThat(response.body).contains(ServerSecurityException.class.getName());
      assertThat(response.body).contains("User/Password not valid");
    }

    @Test
    void aWrongPasswordOnAnyEndpointIs401() throws Exception {
      final Response response = send("GET", "/api/v1/databases", basic(USER + ":wrong"));
      assertThat(response.status).as(response.body).isEqualTo(401);
    }

    @Test
    void anUnknownUserIs401() throws Exception {
      final Response response = send("GET", "/api/v1/databases", basic("nobody10109:whatever"));
      assertThat(response.status).as(response.body).isEqualTo(401);
    }

    @Test
    void aLockedOutPrincipalIs401() throws Exception {
      // ServerSecurity locks a principal out after 5 failures; the refusal is still a credential failure, answered as
      // the API-token lockout already is
      for (int i = 0; i < 5; i++)
        assertThat(send("GET", "/api/v1/databases", basic(LOCKED + ":wrong")).status).isEqualTo(401);

      final Response response = send("GET", "/api/v1/databases", basic(LOCKED + ":" + PASSWORD));
      assertThat(response.status).as(response.body).isEqualTo(401);
      assertThat(response.body).contains("Too many failed authentication attempts");
    }

    @Test
    void aMalformedBasicHeaderIs401() throws Exception {
      assertThat(send("GET", "/api/v1/databases", "Basic !!!not-base64!!!").status).isEqualTo(401);
      assertThat(send("GET", "/api/v1/databases", basic("no-colon-at-all")).status).isEqualTo(401);
    }

    @Test
    void anUnsupportedSchemeIs401() throws Exception {
      final Response response = send("GET", "/api/v1/databases", "Digest username=\"root\"");
      assertThat(response.status).as(response.body).isEqualTo(401);
      assertThat(response.body).contains("Authentication not supported");
    }

    @Test
    void anAuthenticatedButForbiddenCallerIsStill403() throws Exception {
      final Response response = send("GET", "/api/v1/server/users", basic(USER + ":" + PASSWORD));
      assertThat(response.status).as(response.body).isEqualTo(403);
    }

    @Test
    void correctCredentialsStillAuthenticate() throws Exception {
      final Response response = send("POST", "/api/v1/login", basic(USER + ":" + PASSWORD));
      assertThat(response.status).as(response.body).isEqualTo(200);
    }

    /**
     * The Java client rebuilds the typed exception from the body's exception class name, not from the status, so the
     * caller still gets a SecurityException.
     */
    @Test
    void theJavaClientStillRaisesASecurityException() {
      assertThatThrownBy(() -> {
        try (final RemoteDatabase database = new RemoteDatabase("127.0.0.1", getServerHttpPort(), getDatabaseName(), USER,
            "wrong")) {
          database.query("sql", "select 1").close();
        }
      }).isInstanceOf(SecurityException.class);
    }

    private static String basic(final String credential) {
      return "Basic " + Base64.getEncoder().encodeToString(credential.getBytes(StandardCharsets.UTF_8));
    }

    private Response send(final String method, final String path, final String authorization) throws Exception {
      final HttpURLConnection connection = (HttpURLConnection) new URI(getServerHttpUrl(path)).toURL().openConnection();
      connection.setRequestMethod(method);
      connection.setRequestProperty("Authorization", authorization);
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

  /**
   * RFC 9110 11.1: the authentication scheme of an {@code Authorization} header is case-insensitive, and it is a whole token. The
   * handler matched it with {@code startsWith("Basic")}, so {@code basic <credentials>} was refused as "Authentication not
   * supported" and so was {@code bearer <token>}, while {@code Basicxyz} was taken for Basic.
   */
  @Nested
  class SchemeIsCaseInsensitive extends BaseGraphServerTest {

    private String credentials() {
      return Base64.getEncoder().encodeToString(("root:" + DEFAULT_PASSWORD_FOR_TESTS).getBytes(StandardCharsets.UTF_8));
    }

    @Test
    void basicIsRecognisedInAnyCase() throws Exception {
      for (final String scheme : new String[] { "Basic", "basic", "BASIC", "bAsIc" })
        assertThat(status("/api/v1/databases", scheme + " " + credentials())).as(scheme).isEqualTo(200);
    }

    @Test
    void bearerIsRecognisedInAnyCase() throws Exception {
      final HttpURLConnection login = (HttpURLConnection) new URI(getServerHttpUrl("/api/v1/login")).toURL().openConnection();
      login.setRequestMethod("POST");
      login.setRequestProperty("Authorization", "Basic " + credentials());
      assertThat(login.getResponseCode()).isEqualTo(200);
      final String token = new JSONObject(new String(login.getInputStream().readAllBytes(),
          StandardCharsets.UTF_8)).getString("token");

      for (final String scheme : new String[] { "Bearer", "bearer", "BEARER" })
        assertThat(status("/api/v1/databases", scheme + " " + token)).as(scheme).isEqualTo(200);
    }

    @Test
    void aSchemeIsAWholeToken() throws Exception {
      assertThat(status("/api/v1/databases", "Basicx " + credentials())).isEqualTo(401);
      assertThat(status("/api/v1/databases", "Basic" + credentials())).isEqualTo(401);
      assertThat(status("/api/v1/databases", "Bearerx abc")).isEqualTo(401);
    }

    /** The logout handler reads the header by itself: a session sent as {@code bearer AU-...} was answered 204 and kept alive. */
    @Test
    void logoutRemovesASessionSentWithALowerCaseScheme() throws Exception {
      for (final String scheme : new String[] { "bearer", "BEARER", "Bearer" }) {
        final String token = login();
        assertThat(status("/api/v1/databases", "Bearer " + token)).as(scheme).isEqualTo(200);

        assertThat(status("POST", "/api/v1/logout", scheme + " " + token)).as(scheme).isEqualTo(204);

        assertThat(getServer(0).getHttpServer().getAuthSessionManager().getSessionByToken(token)).as(scheme).isNull();
        assertThat(status("/api/v1/databases", "Bearer " + token)).as(scheme).isEqualTo(401);
      }
    }

    private String login() throws Exception {
      final HttpURLConnection login = (HttpURLConnection) new URI(getServerHttpUrl("/api/v1/login")).toURL().openConnection();
      login.setRequestMethod("POST");
      login.setRequestProperty("Authorization", "Basic " + credentials());
      try {
        assertThat(login.getResponseCode()).isEqualTo(200);
        return new JSONObject(new String(login.getInputStream().readAllBytes(), StandardCharsets.UTF_8)).getString("token");
      } finally {
        login.disconnect();
      }
    }

    private int status(final String path, final String authorization) throws Exception {
      return status("GET", path, authorization);
    }

    private int status(final String method, final String path, final String authorization) throws Exception {
      final HttpURLConnection connection = (HttpURLConnection) new URI(getServerHttpUrl(path)).toURL().openConnection();
      connection.setRequestMethod(method);
      connection.setRequestProperty("Authorization", authorization);
      try {
        return connection.getResponseCode();
      } finally {
        connection.disconnect();
      }
    }
  }

  // Regression: #7783 a password containing ':' or empty was refused
  /**
   * Issue #7783: RFC 7617 defines the Basic credential as {@code user-id ":" password}, where only the user-id is
   * forbidden a colon. The HTTP handler split the decoded pair on EVERY colon and demanded exactly two parts, so a
   * password containing ':' was refused with "Basic authentication error" before it ever reached the credential
   * check, and so was an empty password ({@code String.split} drops the trailing empty string).
   */
  @Nested
  class ColonInPassword extends BaseGraphServerTest {

    private static final String USER     = "colonuser7783";
    private static final String PASSWORD = "Pa:ss:word123!";

    @BeforeEach
    void createColonUser() {
      final ServerSecurity security = getServer(0).getSecurity();
      if (!security.existsUser(USER))
        security.createUser(USER, PASSWORD);
    }

    @AfterEach
    void dropColonUser() {
      getServer(0).getSecurity().dropUser(USER);
    }

    @Test
    void aPasswordWithColonsAuthenticatesOverHttp() throws Exception {
      assertThat(getServer(0).getSecurity().authenticate(USER, PASSWORD, null).getName())
          .as("precondition: the stored credential is valid at the engine level").isEqualTo(USER);

      final Response response = get(USER + ":" + PASSWORD);
      assertThat(response.status).as(response.body).isEqualTo(200);
    }

    @Test
    void aWrongPasswordWithColonsReachesTheCredentialCheck() throws Exception {
      final Response response = get(USER + ":Pa:ss:WRONG");
      assertThat(response.status).isEqualTo(401); // issue #10109: a credential failure, not a refusal
      assertThat(response.body).doesNotContain("Basic authentication error");
      assertThat(response.body).contains("User/Password not valid");
    }

    @Test
    void anEmptyPasswordReachesTheCredentialCheck() throws Exception {
      final Response response = get(USER + ":");
      assertThat(response.status).isEqualTo(401); // issue #10109: a credential failure, not a refusal
      assertThat(response.body).doesNotContain("Basic authentication error");
      assertThat(response.body).contains("User/Password not valid");
    }

    @Test
    void aCredentialWithoutAnyColonIsStillMalformed() throws Exception {
      final Response response = get(USER + PASSWORD.replace(":", ""));
      assertThat(response.status).isEqualTo(401); // issue #10109: a credential failure, not a refusal
      assertThat(response.body).contains("Basic authentication error");
    }

    /**
     * The official Java client builds the header as {@code user + ":" + password}, so it is the other entry point
     * that carried a colon password into the broken split.
     */
    @Test
    void theJavaClientAuthenticatesWithAPasswordContainingColons() {
      try (final RemoteDatabase database = new RemoteDatabase("127.0.0.1", getServerHttpPort(), getDatabaseName(), USER,
          PASSWORD)) {
        try (final ResultSet rs = database.query("sql", "select 1 as one")) {
          assertThat(rs.next().<Integer>getProperty("one")).isEqualTo(1);
        }
      }
    }

    private Response get(final String credential) throws Exception {
      final HttpURLConnection connection = (HttpURLConnection) new URI(getServerHttpUrl("/api/v1/databases")).toURL()
          .openConnection();
      connection.setRequestProperty("Authorization",
          "Basic " + Base64.getEncoder().encodeToString(credential.getBytes(StandardCharsets.UTF_8)));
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
}
