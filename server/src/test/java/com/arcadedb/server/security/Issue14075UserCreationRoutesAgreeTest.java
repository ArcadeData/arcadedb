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
package com.arcadedb.server.security;

import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.BaseGraphServerTest;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.net.HttpURLConnection;
import java.net.URI;
import java.util.Base64;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #14075: the two routes that create a server user - the REST route ({@code POST /api/v1/server/users}) and the
 * {@code create user} server command ({@code POST /api/v1/server}) - answered differently for the same request: a name
 * shorter than the server's own credentials policy allows was created by one route and refused by the other, and a name in
 * the reserved {@code apitoken:} namespace was refused by one route and created by the other.
 * <p>
 * They are one operation with two spellings, so they must agree.
 */
class Issue14075UserCreationRoutesAgreeTest extends BaseGraphServerTest {

  private static final String PASSWORD      = "TestPass123!";
  /** One character under the 4 the default credentials policy asks of a user name. */
  private static final String SHORT_NAME    = "i14";
  private static final String RESERVED_NAME = "apitoken:issue14075";

  @AfterEach
  void dropTheUsersUsed() {
    for (final String name : new String[] { SHORT_NAME, RESERVED_NAME, "issue14075short", "issue14075ok" })
      try {
        getServer(0).getSecurity().dropUser(name);
      } catch (final Exception ignored) {
        // the user was never stored: the point of the test
      }
  }

  @Test
  void aNameShorterThanThePolicyAllowsIsRefusedByBothRoutes() throws Exception {
    assertBothRoutesRefuse(SHORT_NAME, "a name shorter than the policy allows");
  }

  @Test
  void theReservedApitokenPrefixIsRefusedByBothRoutes() throws Exception {
    assertBothRoutesRefuse(RESERVED_NAME, "a name in the reserved namespace");
  }

  @Test
  void aPasswordShorterThanThePolicyAllowsIsRefusedByBothRoutesWithTheSameStatus() throws Exception {
    final String name = "issue14075short";
    final Answer rest = post("/api/v1/server/users", new JSONObject().put("name", name).put("password", "short"));
    final Answer command = post("/api/v1/server",
        new JSONObject().put("command", "create user " + new JSONObject().put("name", name).put("password", "short")));

    assertThat(rest.status()).as(rest.body()).isEqualTo(400);
    assertThat(new JSONObject(rest.body()).getString("error")).contains("User password too short");
    assertThat(command.status()).as(command.body()).isEqualTo(400);
    assertThat(getServer(0).getSecurity().existsUser(name)).isFalse();
  }

  @Test
  void aBodyWithoutNameOrPasswordIsAMalformedRequestOnBothRoutes() throws Exception {
    final Answer noName = post("/api/v1/server/users", new JSONObject().put("password", PASSWORD));
    assertThat(noName.status()).as(noName.body()).isEqualTo(400);
    assertThat(new JSONObject(noName.body()).getString("error")).isEqualTo("User name is required");

    final Answer noPassword = post("/api/v1/server/users", new JSONObject().put("name", "issue14075ok"));
    assertThat(noPassword.status()).as(noPassword.body()).isEqualTo(400);
    assertThat(new JSONObject(noPassword.body()).getString("error")).isEqualTo("User password is required");

    for (final JSONObject body : new JSONObject[] { new JSONObject().put("password", PASSWORD),
        new JSONObject().put("name", "issue14075ok"), new JSONObject().put("name", "issue14075ok").put("password", "") }) {
      final Answer command = post("/api/v1/server", new JSONObject().put("command", "create user " + body));
      assertThat(command.status()).as("%s -> %s", body, command.body()).isEqualTo(400);
    }
    assertThat(getServer(0).getSecurity().existsUser("issue14075ok")).isFalse();
  }

  /**
   * The REST route stores the three keys a user is made of and nothing else the body carries: sharing the creation with the
   * server command must not make it start persisting arbitrary client keys into the users file.
   */
  @Test
  void theRestRouteStoresOnlyTheKeysAUserIsMadeOf() throws Exception {
    final String name = "issue14075ok";
    final Answer rest = post("/api/v1/server/users",
        new JSONObject().put("name", name).put("password", PASSWORD).put("issue14075extra", "kept?"));
    assertThat(rest.status()).as(rest.body()).isEqualTo(201);

    final JSONObject stored = getServer(0).getSecurity().getUser(name).toJSON();
    assertThat(stored.has("issue14075extra")).isFalse();
    assertThat(stored.getString("name")).isEqualTo(name);
    assertThat(stored.getString("password")).isNotEqualTo(PASSWORD);
    assertThat(stored.has("databases")).isTrue();
  }

  @Test
  void anOrdinaryNameIsCreatedByBothRoutes() throws Exception {
    final String name = "issue14075ok";
    final Answer rest = post("/api/v1/server/users", new JSONObject().put("name", name).put("password", PASSWORD));
    assertThat(rest.status()).as(rest.body()).isEqualTo(201);
    assertThat(getServer(0).getSecurity().existsUser(name)).isTrue();

    getServer(0).getSecurity().dropUser(name);

    final Answer command = post("/api/v1/server",
        new JSONObject().put("command", "create user " + new JSONObject().put("name", name).put("password", PASSWORD)));
    assertThat(command.status()).as(command.body()).isEqualTo(200);
    assertThat(getServer(0).getSecurity().existsUser(name)).isTrue();
  }

  /**
   * The two routes must refuse the same name, and neither of them may store it.
   */
  private void assertBothRoutesRefuse(final String name, final String what) throws Exception {
    final Answer rest = post("/api/v1/server/users", new JSONObject().put("name", name).put("password", PASSWORD));
    final Answer command = post("/api/v1/server",
        new JSONObject().put("command", "create user " + new JSONObject().put("name", name).put("password", PASSWORD)));

    assertThat(rest.status()).as("%s: the REST route -> %s", what, rest.body()).isEqualTo(400);
    // The REST route says what to fix in 'error' itself, which production mode does not conceal as it does 'detail'
    assertThat(new JSONObject(rest.body()).getString("error")).as(what).containsIgnoringCase("user name");
    assertThat(command.status()).as("%s: the server command -> %s", what, command.body()).isEqualTo(400);
    assertThat(getServer(0).getSecurity().existsUser(name)).as("%s: no user may be stored", what).isFalse();
  }

  private record Answer(int status, String body) {
  }

  private Answer post(final String path, final JSONObject body) throws Exception {
    final HttpURLConnection connection = (HttpURLConnection) new URI(getServerHttpUrl(0, path)).toURL().openConnection();
    try {
      connection.setRequestMethod("POST");
      connection.setRequestProperty("Authorization",
          "Basic " + Base64.getEncoder().encodeToString(("root:" + DEFAULT_PASSWORD_FOR_TESTS).getBytes()));
      formatPayload(connection, body);
      connection.connect();
      final int status = connection.getResponseCode();
      return new Answer(status, status < 400 ? readResponse(connection) : readError(connection));
    } finally {
      connection.disconnect();
    }
  }
}
