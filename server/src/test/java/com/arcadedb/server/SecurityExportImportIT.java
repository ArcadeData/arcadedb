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
package com.arcadedb.server;

import com.arcadedb.log.LogManager;
import com.arcadedb.log.Logger;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.http.handler.openapi.SecurityAdminApiSpec;
import com.arcadedb.server.security.SecurityImportMode;
import com.arcadedb.server.security.SecurityUserFileRepository;
import com.arcadedb.server.security.ServerSecurity;
import com.arcadedb.utility.FileUtils;
import io.swagger.v3.oas.models.Components;
import io.swagger.v3.oas.models.OpenAPI;
import io.swagger.v3.oas.models.Paths;
import io.swagger.v3.oas.models.media.Schema;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.List;
import java.util.logging.Level;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #15716: {@code GET /server/security/export} and {@code POST /server/security/import}, against a live server. What a node
 * does when it is not the leader is {@code SecurityDocumentHandlersTest}'s.
 */
class SecurityExportImportIT extends BaseGraphServerTest {
  private static final String EXPORT   = "/api/v1/server/security/export";
  private static final String IMPORT   = "/api/v1/server/security/import";
  private static final String ROOT     = basic("root", DEFAULT_PASSWORD_FOR_TESTS);
  private static final String PASSWORD = "alice-password";
  private static final String ALICE    = basic("alice", PASSWORD);

  private final HttpClient   client     = HttpClient.newHttpClient();
  private final List<String> audit      = Collections.synchronizedList(new ArrayList<>());
  private final List<String> incomplete = Collections.synchronizedList(new ArrayList<>());
  private       Logger       previousLogger;
  private       JSONObject   original;

  @Override
  protected int getServerCount() {
    return 1;
  }

  @BeforeEach
  void captureTheLogAndTheSecurity() {
    original = security().exportSecurity();
    previousLogger = LogManager.instance().getLogger();
    LogManager.instance().setLogger(new AuditLogger());
  }

  @AfterEach
  void restoreTheLogAndTheSecurity() {
    LogManager.instance().setLogger(previousLogger);
    client.close();
    // The files outlive the server of one test
    security().importSecurityClusterWide(original, SecurityImportMode.REPLACE, true);
  }

  @Test
  void theSameLoginsWorkAfterARoundTrip() throws Exception {
    for (final String mode : new String[] { "merge", "replace" }) {
      createAlice();
      final String token = new JSONObject(send("POST", "/api/v1/server/api-tokens", ROOT, new JSONObject().put("name", "ci")
          .put("database", getDatabaseName()).toString()).body()).getJSONObject("result").getString("token");
      assertThat(send("POST", "/api/v1/server/groups", ROOT, new JSONObject().put("database", getDatabaseName())
          .put("name", "editors").toString()).statusCode()).isEqualTo(200);

      final HttpResponse<String> exported = send("GET", EXPORT, ROOT, null);
      assertThat(exported.statusCode()).isEqualTo(200);
      assertNotStored(exported);
      assertThat(exported.body()).doesNotContain(token).doesNotContain(PASSWORD);

      // As on a server rebuilt from nothing
      security().importSecurityClusterWide(original, SecurityImportMode.REPLACE, false);
      assertThat(statusOf(ALICE)).isEqualTo(401);
      assertThat(statusOf("Bearer " + token)).isEqualTo(401);

      final HttpResponse<String> imported = send("POST", IMPORT + "?mode=" + mode, ROOT, exported.body());
      assertThat(imported.statusCode()).as(imported.body()).isEqualTo(200);
      assertNotStored(imported);
      final JSONObject counts = new JSONObject(imported.body()).getJSONObject("result");
      assertThat(counts.getInt("users")).as("alice, and not root").isEqualTo(1);
      assertThat(counts.getInt("groups")).isGreaterThan(1);
      assertThat(counts.getInt("apiTokens")).isEqualTo(1);

      assertThat(statusOf(ALICE)).isEqualTo(200);
      assertThat(statusOf("Bearer " + token)).isEqualTo(200);
      assertThat(security().groupsToJSON().getJSONObject("databases").getJSONObject(getDatabaseName()).getJSONObject("groups")
          .has("editors")).isTrue();

      security().importSecurityClusterWide(original, SecurityImportMode.REPLACE, false);
    }
  }

  @Test
  void onlyRootMayCallThem() throws Exception {
    createAlice();
    final String document = security().exportSecurity().toString();
    audit.clear();

    final HttpResponse<String> exported = send("GET", EXPORT, ALICE, null);
    final HttpResponse<String> imported = send("POST", IMPORT + "?mode=replace&includeRoot=true", ALICE, document);

    assertThat(exported.statusCode()).isEqualTo(403);
    assertThat(imported.statusCode()).isEqualTo(403);
    assertNotStored(exported);
    assertNotStored(imported);
    assertThat(security().existsUser("alice")).isTrue();
    assertThat(audit).as("refused calls are logged too").hasSize(2);
    assertThat(audit.getFirst()).contains("export refused").contains("'alice'").contains("127.0.0.1");
    assertThat(audit.getLast()).contains("import refused").contains("'alice'").contains("mode replace").contains("includeRoot true");
  }

  @Test
  void theModeAndIncludeRootAreChecked() throws Exception {
    final String document = security().exportSecurity().toString();

    for (final String query : new String[] { "", "?mode=", "?mode=overwrite", "?includeRoot=true", "?mode=merge&includeRoot=yes",
        "?mode=merge&includeRoot=", "?mode=merge&includeRoot=1" }) {
      final HttpResponse<String> answer = send("POST", IMPORT + query, ROOT, document);
      assertThat(answer.statusCode()).as("'%s' answered %s", query, answer.body()).isEqualTo(400);
      assertThat(new JSONObject(answer.body()).getString("error")).as(query).isNotBlank();
      assertNotStored(answer);
    }
    assertThat(send("POST", IMPORT + "?mode=MERGE&includeRoot=false", ROOT, document).statusCode()).isEqualTo(200);
  }

  @Test
  void rootChangesOnlyWithIncludeRoot() throws Exception {
    final JSONObject document = security().exportSecurity();
    final JSONArray users = document.getJSONArray("users");
    for (int i = 0; i < users.length(); i++)
      if ("root".equals(users.getJSONObject(i).getString("name")))
        users.getJSONObject(i).put("password", security().encodePassword("another-root-password"));

    assertThat(send("POST", IMPORT + "?mode=replace", ROOT, document.toString()).statusCode()).isEqualTo(200);
    assertThat(statusOf(ROOT)).as("absent means false").isEqualTo(200);

    assertThat(send("POST", IMPORT + "?mode=replace&includeRoot=true", ROOT, document.toString()).statusCode()).isEqualTo(200);
    assertThat(statusOf(basic("root", "another-root-password"))).isEqualTo(200);
  }

  @Test
  void aMalformedDocumentIsRefusedWithEveryProblem() throws Exception {
    final JSONObject document = security().exportSecurity();
    document.getJSONArray("users").put(new JSONObject().put("name", "mallory").put("password", "in-clear-text"));
    document.remove("groups");
    document.getJSONObject("apiTokens").put("tokens", new JSONArray().put(new JSONObject().put("name", "leaky")
        .put("token", "at-in-clear-text")));
    final String before = security().exportSecurity().toString();
    audit.clear();

    final HttpResponse<String> answer = send("POST", IMPORT + "?mode=replace", ROOT, document.toString());

    assertThat(answer.statusCode()).isEqualTo(400);
    assertNotStored(answer);
    assertThat(new JSONObject(answer.body()).getString("error")).contains("mallory", "'groups'", "leaky");
    assertThat(answer.body()).doesNotContain("in-clear-text");
    assertThat(security().exportSecurity().toString()).isEqualTo(before);
    assertThat(audit).hasSize(1);
    assertThat(audit.getFirst()).contains("import refused").contains("'root'").doesNotContain("mallory").doesNotContain("leaky")
        .doesNotContain("in-clear-text");
  }

  @Test
  void aBodyThatIsNotAJsonObjectIsAClientErrorAndIsLogged() throws Exception {
    for (final String body : new String[] { null, "", "[]", "42", "{\"users\": [" }) {
      audit.clear();
      final HttpResponse<String> answer = send("POST", IMPORT + "?mode=merge", ROOT, body);
      assertThat(answer.statusCode()).as("'%s' answered %s", body, answer.body()).isEqualTo(400);
      assertThat(new JSONObject(answer.body()).getString("error")).contains("JSON object");
      assertNotStored(answer);
      assertThat(audit).as("'%s'", body).hasSize(1);
    }
  }

  /** The export takes no body, so what a client sends as one changes neither the check of the user nor the log. */
  @Test
  void anExportIgnoresABody() throws Exception {
    createAlice();
    for (final String body : new String[] { "[]", "42", "{\"users\": [" }) {
      audit.clear();
      assertThat(send("GET", EXPORT, ROOT, body).statusCode()).as("'%s'", body).isEqualTo(200);
      assertThat(send("GET", EXPORT, ALICE, body).statusCode()).as("'%s'", body).isEqualTo(403);
      assertThat(audit).as("'%s'", body).hasSize(2);
    }
  }

  /** The import takes entries without their optional members, and stores them as they are. */
  @Test
  void anExportOfEntriesWithoutOptionalMembersMatchesItsSchema() throws Exception {
    final JSONObject document = original.copy();
    document.getJSONArray("users").put(new JSONObject().put("name", "bare"));
    document.getJSONObject("groups").getJSONObject("databases").put("bare", new JSONObject())
        .put("other", new JSONObject().put("groups", new JSONObject().put("bare", new JSONObject())));
    document.getJSONObject("apiTokens").getJSONArray("tokens").put(new JSONObject().put("name", "bare").put("database", "*")
        .put("tokenHash", "a".repeat(64)).put("permissions", new JSONObject()));
    final HttpResponse<String> imported = send("POST", IMPORT + "?mode=merge", ROOT, document.toString());
    assertThat(imported.statusCode()).as(imported.body()).isEqualTo(200);

    final JSONObject exported = new JSONObject(send("GET", EXPORT, ROOT, null).body());

    assertThat(exported.toString()).contains("\"bare\"");
    final OpenAPI openAPI = new OpenAPI();
    openAPI.setPaths(new Paths());
    openAPI.setComponents(new Components());
    new SecurityAdminApiSpec().contribute(openAPI);
    assertCarriesWhatIsRequired(openAPI, openAPI.getComponents().getSchemas().get("SecurityDocument"), exported, "document");
  }

  private static void assertCarriesWhatIsRequired(final OpenAPI openAPI, final Schema<?> declared, final Object value,
      final String path) {
    final Schema<?> schema = declared.get$ref() == null ? declared :
        openAPI.getComponents().getSchemas().get(declared.get$ref().substring(declared.get$ref().lastIndexOf('/') + 1));
    if (value instanceof final JSONArray array) {
      for (int i = 0; i < array.length(); i++)
        assertCarriesWhatIsRequired(openAPI, schema.getItems(), array.get(i), path + "[" + i + "]");
    } else if (value instanceof final JSONObject object) {
      if (schema.getRequired() != null)
        assertThat(object.keySet()).as(path).containsAll(schema.getRequired());
      for (final String key : object.keySet()) {
        final Schema<?> member = schema.getProperties() != null ? schema.getProperties().get(key) :
            schema.getAdditionalProperties() instanceof final Schema<?> entry ? entry : null;
        if (member != null)
          assertCarriesWhatIsRequired(openAPI, member, object.get(key), path + "." + key);
      }
    }
  }

  @Test
  void aSessionOfAUserRemovedByReplaceIsClosed() throws Exception {
    final String withoutAlice = security().exportSecurity().toString();
    createAlice();
    final HttpResponse<String> login = send("POST", "/api/v1/login", ALICE, "");
    assertThat(login.statusCode()).as(login.body()).isEqualTo(200);
    final String session = "Bearer " + new JSONObject(login.body()).getString("token");
    assertThat(statusOf(session)).isEqualTo(200);

    assertThat(send("POST", IMPORT + "?mode=replace", ROOT, withoutAlice).statusCode()).isEqualTo(200);

    assertThat(statusOf(session)).isEqualTo(401);
  }

  /**
   * A replicated list that changes a password closes the login sessions and leaves an open transaction, on the thread that applies
   * it. The transaction is out of reach of the old password all the same: every request that names it is authenticated.
   */
  @Test
  void anOpenTransactionIsOutOfReachOfAPasswordAReplicatedListReplaced() throws Exception {
    createAlice();
    final HttpResponse<String> begin = send("POST", "/api/v1/begin/" + getDatabaseName(), ALICE, null);
    final String session = begin.headers().firstValue("arcadedb-session-id").orElseThrow();
    final JSONArray users = new JSONArray(security().getUsersJsonPayload());
    for (int i = 0; i < users.length(); i++)
      if ("alice".equals(users.getJSONObject(i).getString("name")))
        users.getJSONObject(i).put("password", security().encodePassword("another-password"));

    security().applyReplicatedUsers(users.toString());

    final HttpResponse<String> commit = client.send(
        HttpRequest.newBuilder(URI.create(getServerHttpUrl(0, "/api/v1/commit/" + getDatabaseName())))
            .header("Authorization", ALICE).header("arcadedb-session-id", session)
            .POST(HttpRequest.BodyPublishers.noBody()).build(), HttpResponse.BodyHandlers.ofString());
    assertThat(commit.statusCode()).as(commit.body()).isEqualTo(401);
  }

  @Test
  void anIncompleteImportNamesWhatWasApplied() throws Exception {
    createAlice();
    final String document = security().exportSecurity().toString();
    final File usersFile = Path.of(getServer(0).getRootPath(), "config", SecurityUserFileRepository.FILE_NAME).toFile();
    assertThat(usersFile).exists();
    assertThat(usersFile.delete()).isTrue();
    // A directory that is not empty cannot be renamed over, whoever runs the test
    assertThat(new File(usersFile, "blocker").mkdirs()).isTrue();
    audit.clear();
    try {
      final HttpResponse<String> answer = send("POST", IMPORT + "?mode=merge", ROOT, document);

      assertThat(answer.statusCode()).as(answer.body()).isEqualTo(503);
      assertNotStored(answer);
      final JSONObject body = new JSONObject(answer.body());
      assertThat(body.getString("error")).isNotBlank();
      assertThat(body.getString("detail")).contains("Applied: groups").contains("again");
      assertThat(body.getString("exception")).endsWith("SecurityImportIncompleteException");
      assertThat(body.getJSONArray("applied").toList()).isEqualTo(List.of("groups"));
      assertThat(body.getJSONArray("unconfirmed").toList()).isEqualTo(List.of("users"));
      assertThat(body.getJSONArray("notApplied").toList()).isEqualTo(List.of("API tokens"));
      assertThat(audit).hasSize(1);
      assertThat(audit.getFirst()).contains("import incomplete");
      assertThat(incomplete).as("the reason is logged, once").hasSize(1);
      assertThat(incomplete.getFirst()).contains("applied [groups]").contains("unconfirmed [users]").contains("not applied [API tokens]")
          .contains("Exception: ").doesNotContain(security().getUser("alice").getPassword());
    } finally {
      FileUtils.deleteRecursively(usersFile);
    }
    assertThat(send("POST", IMPORT + "?mode=merge", ROOT, document).statusCode()).as("the same import completes it").isEqualTo(200);
  }

  /** The replay cache knows a request by its body and path, without the query: the second import must not get the first's answer. */
  @Test
  void aRequestIdUsedAgainWithAnotherModeDoesNotReplayTheFirstAnswer() throws Exception {
    final String withoutAlice = security().exportSecurity().toString();
    createAlice();

    assertThat(send("POST", IMPORT + "?mode=merge", ROOT, withoutAlice, "X-Request-Id", "same-id").statusCode()).isEqualTo(200);
    assertThat(security().existsUser("alice")).isTrue();
    assertThat(send("POST", IMPORT + "?mode=replace", ROOT, withoutAlice, "X-Request-Id", "same-id").statusCode()).isEqualTo(200);

    assertThat(security().existsUser("alice")).isFalse();
  }

  @Test
  void everyCallIsLoggedWithItsCountsAndWithoutSecrets() throws Exception {
    createAlice();
    final String hash = security().getUser("alice").getPassword();
    audit.clear();

    final String document = send("GET", EXPORT, ROOT, null).body();
    assertThat(document).contains(hash);
    send("POST", IMPORT + "?mode=merge&includeRoot=true", ROOT, document);
    send("POST", IMPORT + "?mode=" + hash.replace("$", "%24") + "%0Aforged&includeRoot=forged", ROOT, document);

    assertThat(audit).hasSize(3);
    assertThat(audit.get(0)).contains("export completed").contains("'root'").contains("127.0.0.1").contains("users 2")
        .contains("API tokens 0");
    assertThat(audit.get(1)).contains("import completed").contains("mode merge").contains("includeRoot true").contains("users 2")
        .contains("API tokens 0");
    assertThat(audit.get(2)).as("only the two modes and the two values are quoted back").contains("import refused")
        .contains("mode invalid").contains("includeRoot invalid").doesNotContain("forged");
    assertThat(audit).noneMatch(line -> line.contains(hash) || line.contains("\n"));
  }

  private void createAlice() throws Exception {
    final HttpResponse<String> created = send("POST", "/api/v1/server/users", ROOT, new JSONObject().put("name", "alice")
        .put("password", PASSWORD).put("databases", new JSONObject().put(getDatabaseName(), new JSONArray().put("admin"))).toString());
    assertThat(created.statusCode()).as(created.body()).isEqualTo(201);
  }

  private ServerSecurity security() {
    return getServer(0).getSecurity();
  }

  private int statusOf(final String authorization) throws Exception {
    return send("GET", "/api/v1/databases", authorization, null).statusCode();
  }

  private static void assertNotStored(final HttpResponse<String> answer) {
    assertThat(answer.headers().allValues("Cache-Control")).containsExactly("no-store");
  }

  private static String basic(final String user, final String password) {
    return "Basic " + Base64.getEncoder().encodeToString((user + ":" + password).getBytes(StandardCharsets.UTF_8));
  }

  private HttpResponse<String> send(final String method, final String path, final String authorization, final String body,
      final String... headers) throws Exception {
    final HttpRequest.Builder request = HttpRequest.newBuilder(URI.create(getServerHttpUrl(0, path)))
        .header("Authorization", authorization)
        .method(method, body != null ? HttpRequest.BodyPublishers.ofString(body) : HttpRequest.BodyPublishers.noBody());
    if (headers.length > 0)
      request.headers(headers);
    return client.send(request.build(), HttpResponse.BodyHandlers.ofString());
  }

  /** Keeps the audit lines and passes nothing else on. */
  private final class AuditLogger implements Logger {
    @Override
    public void log(final Object requester, final Level level, final String message, final Throwable e, final String context,
        final Object a1, final Object a2, final Object a3, final Object a4, final Object a5, final Object a6, final Object a7,
        final Object a8, final Object a9, final Object a10, final Object a11, final Object a12, final Object a13, final Object a14,
        final Object a15, final Object a16, final Object a17) {
      log(requester, level, message, e, context, new Object[] { a1, a2, a3, a4, a5, a6, a7, a8, a9, a10 });
    }

    @Override
    public void log(final Object requester, final Level level, final String message, final Throwable e, final String context,
        final Object... args) {
      if (level == Level.INFO && message.startsWith("Security %s "))
        audit.add(message.formatted(args));
      else if (level == Level.WARNING && message.contains("is incomplete"))
        incomplete.add(message.formatted(args));
    }

    @Override
    public void flush() {
    }
  }
}
