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

import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.BaseGraphServerTest;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.InputStream;
import java.net.HttpURLConnection;
import java.net.URI;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.Base64;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Fine-grained access control end to end: a group's {@code types.<T>.privileges} stored through the groups API are enforced on the
 * queries of its members over HTTP, and an edit of the group takes effect without a restart.
 */
class FineGrainedAclIT extends BaseGraphServerTest {
  private static final String USER     = "fgac-user";
  private static final String PASSWORD = "fgacuserpassword1";
  private static final String GROUP    = "fgacGroup";
  private static final String TYPE     = "FgacDoc";

  private static final JSONArray ALL_ACCESS = new JSONArray().put("createRecord").put("readRecord").put("updateRecord")
      .put("deleteRecord");

  private static JSONObject denySecretRecords() {
    return new JSONObject().put("effect", "deny").put("action", "readRecord")
        .put("where", new JSONObject().put("property", "secret").put("operator", "=").put("value", true));
  }

  private static JSONObject denySsn() {
    return new JSONObject().put("effect", "deny").put("action", "readProperty").put("properties", new JSONArray().put("ssn"));
  }

  private void createData(final int serverIndex) throws Exception {
    command(serverIndex, "CREATE VERTEX TYPE " + TYPE);
    command(serverIndex, "CREATE PROPERTY " + TYPE + ".secret BOOLEAN");
    command(serverIndex, "CREATE VERTEX " + TYPE + " SET name = 'a', secret = false, ssn = '1'");
    command(serverIndex, "CREATE VERTEX " + TYPE + " SET name = 'b', secret = false, ssn = '2'");
    command(serverIndex, "CREATE VERTEX " + TYPE + " SET name = 's', secret = true, ssn = '3'");
  }

  private JSONObject group(final JSONArray privileges) {
    final JSONObject entry = new JSONObject().put("access", ALL_ACCESS);
    if (privileges != null)
      entry.put("privileges", privileges);
    return new JSONObject().put("database", getDatabaseName()).put("name", GROUP).put("resultSetLimit", -1).put("readTimeout", -1)
        .put("access", new JSONArray()).put("types", new JSONObject().put(TYPE, entry));
  }

  private int postGroup(final int serverIndex, final JSONObject payload) throws IOException {
    return send(serverIndex, "POST", "/api/v1/server/groups", rootAuth(), payload.toString(), null);
  }

  private void createUser(final int serverIndex) throws IOException {
    final JSONObject payload = new JSONObject().put("name", USER).put("password", PASSWORD)
        .put("databases", new JSONObject().put(getDatabaseName(), new JSONArray().put(GROUP)));
    assertThat(send(serverIndex, "POST", "/api/v1/server/users", rootAuth(), payload.toString(), null)).isEqualTo(201);
  }

  private void dropUser(final int serverIndex) throws IOException {
    send(serverIndex, "DELETE", "/api/v1/server/users?name=" + URLEncoder.encode(USER, StandardCharsets.UTF_8), rootAuth(), null,
        null);
  }

  private JSONArray query(final int serverIndex, final String sql) throws IOException {
    final StringBuilder body = new StringBuilder();
    final int status = send(serverIndex, "POST", "/api/v1/query/" + getDatabaseName(), userAuth(),
        new JSONObject().put("language", "sql").put("command", sql).toString(), body);
    assertThat(status).as(body.toString()).isEqualTo(200);
    return new JSONObject(body.toString()).getJSONArray("result");
  }

  private static String rootAuth() {
    return "Basic " + Base64.getEncoder().encodeToString(("root:" + DEFAULT_PASSWORD_FOR_TESTS).getBytes());
  }

  private static String userAuth() {
    return "Basic " + Base64.getEncoder().encodeToString((USER + ":" + PASSWORD).getBytes());
  }

  private int send(final int serverIndex, final String method, final String path, final String auth, final String body,
      final StringBuilder response) throws IOException {
    final HttpURLConnection connection = (HttpURLConnection) URI.create(getServerHttpUrl(serverIndex, path)).toURL().openConnection();
    try {
      connection.setRequestMethod(method);
      connection.setRequestProperty("Authorization", auth);
      if (body != null) {
        connection.setDoOutput(true);
        connection.setRequestProperty("Content-Type", "application/json");
        connection.getOutputStream().write(body.getBytes(StandardCharsets.UTF_8));
      }
      final int status = connection.getResponseCode();
      if (response != null) {
        final InputStream stream = status >= 400 ? connection.getErrorStream() : connection.getInputStream();
        if (stream != null)
          response.append(new String(stream.readAllBytes(), StandardCharsets.UTF_8));
      }
      return status;
    } finally {
      connection.disconnect();
    }
  }

  @Test
  void restrictedMemberSeesOnlyVisibleRowsAndProperties() throws Exception {
    testEachServer(serverIndex -> {
      createData(serverIndex);
      assertThat(postGroup(serverIndex, group(new JSONArray().put(denySecretRecords()).put(denySsn())))).isEqualTo(200);
      createUser(serverIndex);
      try {
        final JSONArray rows = query(serverIndex, "SELECT FROM " + TYPE + " ORDER BY name");
        assertThat(rows.length()).isEqualTo(2);
        for (int i = 0; i < rows.length(); i++) {
          final JSONObject row = rows.getJSONObject(i);
          assertThat(row.getString("name")).isIn("a", "b");
          assertThat(row.has("ssn")).as("the hidden property is not in %s", row).isFalse();
        }

        assertThat(query(serverIndex, "SELECT count(*) AS c FROM " + TYPE).getJSONObject(0).getLong("c")).isEqualTo(2);
        assertThat(query(serverIndex, "SELECT count(*) AS c FROM " + TYPE + " WHERE secret = true").getJSONObject(0).getLong("c"))
            .isZero();
        assertThat(query(serverIndex, "SELECT FROM " + TYPE + " WHERE ssn = '3'").length()).isZero();

        final StringBuilder cypher = new StringBuilder();
        final int status = send(serverIndex, "POST", "/api/v1/query/" + getDatabaseName(), userAuth(),
            new JSONObject().put("language", "opencypher")
                .put("command", "MATCH (n:" + TYPE + ") RETURN n.name AS name, n.ssn AS ssn ORDER BY name").toString(), cypher);
        assertThat(status).as(cypher.toString()).isEqualTo(200);
        final JSONArray cypherRows = new JSONObject(cypher.toString()).getJSONArray("result");
        assertThat(cypherRows.length()).isEqualTo(2);
        for (int i = 0; i < cypherRows.length(); i++)
          assertThat(cypherRows.getJSONObject(i).isNull("ssn")).isTrue();
      } finally {
        dropUser(serverIndex);
      }
    });
  }

  @Test
  void aMalformedPrivilegeIsRefusedAndNothingIsStored() throws Exception {
    testEachServer(serverIndex -> {
      final JSONArray bad = new JSONArray().put(new JSONObject().put("effect", "deny").put("action", "explode"));
      final int status = postGroup(serverIndex, group(bad));
      assertThat(status).isBetween(400, 499);

      final StringBuilder groups = new StringBuilder();
      assertThat(send(serverIndex, "GET", "/api/v1/server/groups", rootAuth(), null, groups)).isEqualTo(200);
      final JSONObject databases = new JSONObject(groups.toString()).getJSONObject("result").getJSONObject("databases");
      final boolean stored = databases.has(getDatabaseName()) && databases.getJSONObject(getDatabaseName()).getJSONObject("groups")
          .has(GROUP);
      assertThat(stored).isFalse();
    });
  }

  @Test
  void validPrivilegesRoundTripThroughTheGroupsApi() throws Exception {
    testEachServer(serverIndex -> {
      final JSONArray privileges = new JSONArray().put(denySecretRecords()).put(denySsn());
      assertThat(postGroup(serverIndex, group(privileges))).isEqualTo(200);

      final StringBuilder groups = new StringBuilder();
      assertThat(send(serverIndex, "GET", "/api/v1/server/groups", rootAuth(), null, groups)).isEqualTo(200);
      final JSONObject stored = new JSONObject(groups.toString()).getJSONObject("result").getJSONObject("databases")
          .getJSONObject(getDatabaseName()).getJSONObject("groups").getJSONObject(GROUP);
      assertThat(stored.getJSONObject("types").getJSONObject(TYPE).getJSONArray("privileges").toString())
          .isEqualTo(privileges.toString());
    });
  }

  @Test
  void anApiTokenCarriesPrivilegesAndRefusesMalformedOnes() throws Exception {
    testEachServer(serverIndex -> {
      createData(serverIndex);

      final JSONArray bad = new JSONArray().put(new JSONObject().put("effect", "deny").put("action", "explode"));
      final StringBuilder refused = new StringBuilder();
      assertThat(send(serverIndex, "POST", "/api/v1/server/api-tokens", rootAuth(), tokenPayload("fgac-bad-token", bad).toString(),
          refused)).as(refused.toString()).isBetween(400, 499);

      final StringBuilder created = new StringBuilder();
      assertThat(send(serverIndex, "POST", "/api/v1/server/api-tokens", rootAuth(),
          tokenPayload("fgac-token", new JSONArray().put(denySecretRecords())).toString(), created)).as(created.toString())
          .isEqualTo(201);
      final String token = new JSONObject(created.toString()).getJSONObject("result").getString("token");

      final StringBuilder body = new StringBuilder();
      assertThat(send(serverIndex, "POST", "/api/v1/query/" + getDatabaseName(), "Bearer " + token,
          new JSONObject().put("language", "sql").put("command", "SELECT FROM " + TYPE).toString(), body)).as(body.toString())
          .isEqualTo(200);
      assertThat(new JSONObject(body.toString()).getJSONArray("result").length()).isEqualTo(2);
    });
  }

  private JSONObject tokenPayload(final String name, final JSONArray privileges) {
    return new JSONObject().put("name", name).put("database", getDatabaseName()).put("expiresAt", 0).put("permissions",
        new JSONObject().put("types", new JSONObject().put(TYPE,
            new JSONObject().put("access", new JSONArray().put("readRecord")).put("privileges", privileges))));
  }

  @Test
  void anEditedGroupTakesEffectWithoutARestart() throws Exception {
    testEachServer(serverIndex -> {
      createData(serverIndex);
      assertThat(postGroup(serverIndex, group(null))).isEqualTo(200);
      createUser(serverIndex);
      try {
        assertThat(query(serverIndex, "SELECT FROM " + TYPE).length()).isEqualTo(3);

        assertThat(postGroup(serverIndex, group(new JSONArray().put(denySecretRecords())))).isEqualTo(200);
        assertThat(query(serverIndex, "SELECT FROM " + TYPE).length()).isEqualTo(2);

        // and back
        assertThat(postGroup(serverIndex, group(null))).isEqualTo(200);
        assertThat(query(serverIndex, "SELECT FROM " + TYPE).length()).isEqualTo(3);
      } finally {
        dropUser(serverIndex);
      }
    });
  }
}
