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

import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.BaseGraphServerTest;
import org.junit.jupiter.api.Test;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.Base64;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The permission documents the security endpoints accept: the type entries of a group definition, the group lists of a user and the
 * permissions of an API token. One the permission evaluator cannot read used to be stored as it came, and every request of a user in
 * the group, or of the token, then answered 500 (a {@code NullPointerException} for an unknown database permission, an
 * {@code ArrayStoreException} for a group list holding a non-string) or a 400 "Invalid JSON payload" for a request that was well
 * formed. They are refused with a 400 before anything is stored. The database-level {@code access} of a group is issue #14077.
 */
class HttpSecurityDefinitionsIT extends BaseGraphServerTest {
  private static final String PASSWORD = "Passw0rdForTheTest";

  @Test
  void groupWithAnUnknownRecordVerbIsRefusedAndNotStored() throws Exception {
    final HttpResponse<String> response = post("/api/v1/server/groups", new JSONObject().put("database", getDatabaseName())
        .put("name", "badTypeAccess").put("types",
            new JSONObject().put("*", new JSONObject().put("access", new JSONArray().put("deletedRecord")))));
    assertThat(response.statusCode()).isEqualTo(400);
    assertThat(response.body()).contains("deletedRecord").contains("deleteRecord");
    assertThat(storedGroup("badTypeAccess")).isFalse();
  }

  @Test
  void groupWithMalformedTypesIsRefusedAndNotStored() throws Exception {
    for (final JSONObject types : new JSONObject[] { new JSONObject().put("D", 5), new JSONObject().put("D", new JSONObject()),
        new JSONObject().put("D", new JSONObject().put("access", "readRecord")),
        new JSONObject().put("D", new JSONObject().put("access", new JSONArray().put(1))) }) {
      final HttpResponse<String> response = post("/api/v1/server/groups",
          new JSONObject().put("database", getDatabaseName()).put("name", "badTypes").put("types", types));
      assertThat(response.statusCode()).as(types.toString()).isEqualTo(400);
    }
    assertThat(storedGroup("badTypes")).isFalse();
  }

  @Test
  void validGroupIsStillAccepted() throws Exception {
    final HttpResponse<String> response = post("/api/v1/server/groups", new JSONObject().put("database", getDatabaseName())
        .put("name", "goodGroup").put("access", new JSONArray().put("updateSchema")).put("types", new JSONObject().put("*",
            new JSONObject().put("access", new JSONArray().put("createRecord").put("readRecord")))));
    assertThat(response.statusCode()).isEqualTo(200);
  }

  @Test
  void userWithAGroupListThatIsNotMadeOfNamesIsRefusedAndNotCreated() throws Exception {
    for (final Object groups : new Object[] { new JSONArray().put("admin").put(5), new JSONArray().put(new JSONObject()), 7,
        new JSONObject() }) {
      final HttpResponse<String> response = post("/api/v1/server/users",
          new JSONObject().put("name", "badGroups").put("password", PASSWORD)
              .put("databases", new JSONObject().put(getDatabaseName(), groups)));
      assertThat(response.statusCode()).as(String.valueOf(groups)).isEqualTo(400);
      assertThat(response.body()).contains("databases." + getDatabaseName());
    }
    assertThat(get("/api/v1/server/users").body()).doesNotContain("badGroups");

    // A single group name and a list of names are both fine
    assertThat(post("/api/v1/server/users", new JSONObject().put("name", "goodGroups").put("password", PASSWORD)
        .put("databases", new JSONObject().put(getDatabaseName(), new JSONArray().put("admin")))).statusCode()).isEqualTo(201);
    assertThat(post("/api/v1/server/users", new JSONObject().put("name", "goodGroup").put("password", PASSWORD)
        .put("databases", new JSONObject().put(getDatabaseName(), "admin"))).statusCode()).isEqualTo(201);
  }

  @Test
  void updatingAUserWithAGroupListThatIsNotMadeOfNamesIsRefused() throws Exception {
    assertThat(post("/api/v1/server/users", new JSONObject().put("name", "toUpdate").put("password", PASSWORD)
        .put("databases", new JSONObject().put(getDatabaseName(), new JSONArray().put("admin")))).statusCode()).isEqualTo(201);

    final HttpResponse<String> response = put("/api/v1/server/users?name=toUpdate",
        new JSONObject().put("databases", new JSONObject().put(getDatabaseName(), new JSONArray().put(1))));
    assertThat(response.statusCode()).isEqualTo(400);

    // The user keeps what it had
    final JSONArray users = new JSONObject(get("/api/v1/server/users").body()).getJSONArray("result");
    boolean found = false;
    for (int i = 0; i < users.length(); i++)
      if ("toUpdate".equals(users.getJSONObject(i).getString("name"))) {
        found = true;
        assertThat(users.getJSONObject(i).getJSONObject("databases").getJSONArray(getDatabaseName()).getString(0))
            .isEqualTo("admin");
      }
    assertThat(found).as("the rejected update did not delete the user").isTrue();
  }

  @Test
  void tokenWithAnUnknownDatabaseAccessVerbIsRefused() throws Exception {
    final HttpResponse<String> response = post("/api/v1/server/api-tokens", new JSONObject().put("name", "badToken")
        .put("database", getDatabaseName()).put("permissions", new JSONObject().put("database", new JSONArray().put("bogus"))));
    assertThat(response.statusCode()).isEqualTo(400);
    assertThat(response.body()).contains("bogus").contains("updateSchema");

    assertThat(post("/api/v1/server/api-tokens", new JSONObject().put("name", "goodToken").put("database", getDatabaseName())
        .put("permissions", new JSONObject().put("database", new JSONArray().put("updateSchema")))).statusCode()).isEqualTo(201);
  }

  /**
   * The types of a token become the types of the group the token is evaluated as, so a type without an access list is the
   * document a group is refused for: it was stored with a 201, and the first request of the token then failed.
   */
  @Test
  void tokenWithATypeThatHasNoAccessListIsRefusedAndNotStored() throws Exception {
    for (final JSONObject types : new JSONObject[] { new JSONObject().put("*", new JSONObject()),
        new JSONObject().put("D", 5), new JSONObject().put("D", new JSONObject().put("access", "readRecord")),
        new JSONObject().put("D", new JSONObject().put("access", new JSONArray().put(1))) }) {
      final HttpResponse<String> response = post("/api/v1/server/api-tokens", new JSONObject().put("name", "badTypesToken")
          .put("database", getDatabaseName()).put("permissions", new JSONObject().put("types", types)));
      assertThat(response.statusCode()).as(types.toString()).isEqualTo(400);
      assertThat(response.body()).as(types.toString()).contains("permissions.types.");
    }
    assertThat(get("/api/v1/server/api-tokens").body()).doesNotContain("badTypesToken");
  }

  /**
   * A password change sends no {@code databases}, so it is not answered for the ones the user already has: the check is on
   * what the request carries.
   */
  @Test
  void passwordOnlyUpdateLeavesTheGroupsAlone() throws Exception {
    assertThat(post("/api/v1/server/users", new JSONObject().put("name", "rotated").put("password", PASSWORD)
        .put("databases", new JSONObject().put(getDatabaseName(), "admin"))).statusCode()).isEqualTo(201);

    assertThat(put("/api/v1/server/users?name=rotated", new JSONObject().put("password", PASSWORD + "2")).statusCode())
        .isEqualTo(200);

    final JSONArray users = new JSONObject(get("/api/v1/server/users").body()).getJSONArray("result");
    boolean found = false;
    for (int i = 0; i < users.length(); i++)
      if ("rotated".equals(users.getJSONObject(i).getString("name"))) {
        found = true;
        assertThat(users.getJSONObject(i).getJSONObject("databases").getString(getDatabaseName())).isEqualTo("admin");
      }
    assertThat(found).isTrue();
  }

  private boolean storedGroup(final String name) throws Exception {
    final JSONObject databases = new JSONObject(get("/api/v1/server/groups").body()).getJSONObject("result")
        .getJSONObject("databases");
    return databases.has(getDatabaseName()) && databases.getJSONObject(getDatabaseName()).getJSONObject("groups").has(name);
  }

  private HttpResponse<String> get(final String path) throws Exception {
    return send(HttpRequest.newBuilder(uri(path)).GET());
  }

  private HttpResponse<String> post(final String path, final JSONObject body) throws Exception {
    return send(HttpRequest.newBuilder(uri(path)).POST(HttpRequest.BodyPublishers.ofString(body.toString())));
  }

  private HttpResponse<String> put(final String path, final JSONObject body) throws Exception {
    return send(HttpRequest.newBuilder(uri(path)).PUT(HttpRequest.BodyPublishers.ofString(body.toString())));
  }

  private URI uri(final String path) {
    return URI.create(getServerHttpUrl(path));
  }

  private HttpResponse<String> send(final HttpRequest.Builder request) throws Exception {
    return HttpClient.newHttpClient().send(request.header("Authorization",
        "Basic " + Base64.getEncoder().encodeToString(("root:" + DEFAULT_PASSWORD_FOR_TESTS).getBytes()))
        .header("Content-Type", "application/json").build(), HttpResponse.BodyHandlers.ofString());
  }
}
