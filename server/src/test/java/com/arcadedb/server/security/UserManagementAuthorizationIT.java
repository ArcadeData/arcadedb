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

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.Database;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.BaseGraphServerTest;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Users belong to the server: only the server administrator manages them, whichever way the request comes, and never a function or
 * a trigger that runs on the administrator's behalf.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class UserManagementAuthorizationIT extends BaseGraphServerTest {
  private static final String DB_ADMIN = "graphAdmin";
  private static final String OTHER    = "otherUser";
  private static final String CREATED  = "createdUser";
  private static final String PASSWORD = "Password123!";
  private static final String CREATE   = "CREATE USER " + CREATED + " SET PASSWORD '" + PASSWORD + "'";

  private final HttpClient client = HttpClient.newHttpClient();

  @BeforeEach
  void createUsers() {
    final ServerSecurity security = getServer(0).getSecurity();
    for (final String name : List.of(DB_ADMIN, OTHER))
      security.createUser(new JSONObject().put("name", name).put("password", security.encodePassword(PASSWORD))
          .put("databases", new JSONObject().put(getDatabaseName(), new JSONArray().put("admin"))));
  }

  @AfterEach
  void dropUsers() {
    final ServerSecurity security = getServer(0).getSecurity();
    for (final String name : List.of(DB_ADMIN, OTHER, CREATED))
      if (security.existsUser(name))
        security.dropUser(name);
  }

  @Test
  void databaseAdministratorDoesNotManageUsers() throws Exception {
    assertUserManagementIsRefused(basic(DB_ADMIN, PASSWORD));

    // What concerns the database, and the user itself, stays available
    assertThat(run(basic(DB_ADMIN, PASSWORD), "opencypher", "SHOW CURRENT USER").statusCode()).isEqualTo(200);
    assertThat(run(basic(DB_ADMIN, PASSWORD), "js", "1 + 1").statusCode()).isEqualTo(200);
  }

  /** SHOW SETTINGS is open to every user, but only the server administrator reads the users the default databases name. */
  @Test
  void onlyTheServerAdministratorReadsTheDefaultDatabasesSetting() throws Exception {
    final GlobalConfiguration setting = GlobalConfiguration.SERVER_DEFAULT_DATABASES;
    final Object previous = setting.getValue();
    final boolean wasChanged = setting.isChanged();
    setting.setValue("shop[alice:secret:admin]");
    try {
      final String query = "SHOW SETTINGS YIELD name, value WHERE name = 'server.defaultDatabases'";
      final HttpResponse<String> asDatabaseAdmin = run(basic(DB_ADMIN, PASSWORD), "opencypher", query);
      assertThat(asDatabaseAdmin.statusCode()).as(asDatabaseAdmin.body()).isEqualTo(200);
      assertThat(asDatabaseAdmin.body()).contains("*****").doesNotContain("alice").doesNotContain("shop");

      final HttpResponse<String> asServerAdmin = run(root(), "opencypher", query);
      assertThat(asServerAdmin.statusCode()).as(asServerAdmin.body()).isEqualTo(200);
      assertThat(asServerAdmin.body()).contains("alice").doesNotContain("secret");
    } finally {
      if (wasChanged)
        setting.setValue(previous);
      else
        setting.reset();
    }
  }

  @Test
  void apiTokenDoesNotManageUsers() throws Exception {
    final String token = getServer(0).getSecurity().createApiTokenClusterWide("userManagement", getDatabaseName(), 0,
        new JSONObject().put("database", new JSONArray().put("updateSecurity"))).getString("token");
    assertUserManagementIsRefused("Bearer " + token);
  }

  @Test
  void serverAdministratorManagesUsers() throws Exception {
    assertThat(run(root(), "opencypher", CREATE).statusCode()).isEqualTo(200);
    assertThat(getServer(0).getSecurity().existsUser(CREATED)).isTrue();
    assertThat(run(root(), "opencypher", "ALTER USER " + CREATED + " SET PASSWORD 'Changed123!'").statusCode()).isEqualTo(200);
    assertThat(run(basic(CREATED, "Changed123!"), "sql", "SELECT 1").statusCode()).isEqualTo(200);
    assertThat(run(root(), "opencypher", "SHOW USERS").body()).contains(CREATED);
    // A script the administrator sends is the administrator's own request
    assertThat(run(root(), "js", "database.command('opencypher', 'DROP USER " + CREATED + "'); 1").statusCode()).isEqualTo(200);
    assertThat(getServer(0).getSecurity().existsUser(CREATED)).isFalse();
  }

  @Test
  void functionCalledByTheAdministratorDoesNotManageUsers() throws Exception {
    final HttpResponse<String> defined = run(basic(DB_ADMIN, PASSWORD), "sql",
        "DEFINE FUNCTION users.make \"database.command('opencypher', `" + CREATE + "`); return 1;\" LANGUAGE js");
    assertThat(defined.statusCode()).as(defined.body()).isEqualTo(200);

    assertThat(run(root(), "sql", "SELECT `users.make`() AS r").body()).contains("cannot be managed from a function or a trigger");
    assertThat(getServer(0).getSecurity().existsUser(CREATED)).isFalse();
  }

  /** The callback of a scan runs on a worker with no user bound. */
  @Test
  void callbackOfAnAsynchronousOperationDoesNotManageUsers() {
    final Database database = getServerDatabase(0, getDatabaseName());
    database.command("sql", "CREATE DOCUMENT TYPE Scanned").close();
    database.command("sql", "INSERT INTO Scanned SET a = 1").close();

    final AtomicReference<Throwable> refusal = new AtomicReference<>();
    database.async().scanType("Scanned", true, record -> {
      try {
        database.command("opencypher", CREATE).close();
      } catch (final Throwable e) {
        refusal.set(e);
      }
      return true;
    });

    assertThat(refusal.get()).isInstanceOf(SecurityException.class);
    assertThat(getServer(0).getSecurity().existsUser(CREATED)).isFalse();
  }

  @Test
  void triggerFiredByTheAdministratorDoesNotManageUsers() throws Exception {
    // On the same thread, on the thread of a nested script, and on the threads of the asynchronous API
    final String nested = "`" + CREATE + "`";
    final String command = "database.command(\"opencypher\", \"" + CREATE + "\")";
    final List<String> scripts = List.of(//
        "database.command('opencypher', " + nested + "); true", //
        "database.command('js', `" + command + "; 1`); true", //
        "database.async().command('opencypher', " + nested + ", null); true", //
        "database.async().transaction(() => database.command('opencypher', " + nested + ")); true", //
        "database.command('opencypher', `CALL apoc.periodic.submit(\"job\", \"" + CREATE + "\")`); true");

    final ServerSecurity security = getServer(0).getSecurity();
    final List<Integer> escaped = new ArrayList<>();
    for (int i = 0; i < scripts.size(); i++) {
      final String type = "Fired" + i;
      assertThat(run(basic(DB_ADMIN, PASSWORD), "sql", "CREATE DOCUMENT TYPE " + type).statusCode()).isEqualTo(200);
      final HttpResponse<String> created = run(basic(DB_ADMIN, PASSWORD), "sql",
          "CREATE TRIGGER trigger" + i + " AFTER CREATE ON TYPE " + type + " EXECUTE JAVASCRIPT \"" + scripts.get(i)
              .replace("\"", "\\\"") + "\"");
      assertThat(created.statusCode()).as(created.body()).isEqualTo(200);

      run(root(), "sql", "INSERT INTO " + type + " SET a = 1");
      for (int wait = 0; wait < 10 && !security.existsUser(CREATED); wait++)
        Thread.sleep(100);
      if (security.existsUser(CREATED)) {
        escaped.add(i);
        security.dropUser(CREATED);
      }
    }
    assertThat(escaped).as("scripts that managed the users").isEmpty();
  }

  private void assertUserManagementIsRefused(final String authorization) throws Exception {
    final ServerSecurity security = getServer(0).getSecurity();
    final String otherHash = security.getUser(OTHER).getPassword();
    final String rootHash = security.getUser("root").getPassword();

    for (final String statement : List.of("SHOW USERS", CREATE, "CREATE USER " + OTHER + " IF NOT EXISTS SET PASSWORD 'Changed123!'",
        "DROP USER " + OTHER, "ALTER USER " + OTHER + " SET PASSWORD 'Changed123!'", "ALTER USER root SET PASSWORD 'Changed123!'")) {
      assertThat(run(authorization, "opencypher", statement).statusCode()).as(statement).isEqualTo(403);
      assertThat(run(authorization, "js", "database.command('opencypher', `" + statement + "`); 1").statusCode()).as(statement)
          .isNotEqualTo(200);
    }

    for (final String call : List.of("getUsers()", "getUserInfo('root')", "createUser('" + CREATED + "', '" + PASSWORD + "')",
        "dropUser('" + OTHER + "')", "setUserPassword('root', 'Changed123!')"))
      assertThat(run(authorization, "js", "database.getSecurity()." + call + "; 1").statusCode()).as(call).isNotEqualTo(200);

    assertThat(security.existsUser(CREATED)).isFalse();
    assertThat(security.getUser(OTHER).getPassword()).isEqualTo(otherHash);
    assertThat(security.getUser("root").getPassword()).isEqualTo(rootHash);
  }

  private HttpResponse<String> run(final String authorization, final String language, final String command) throws Exception {
    return client.send(HttpRequest.newBuilder(URI.create(getServerHttpUrl(0, "/api/v1/command/" + getDatabaseName())))
        .header("Authorization", authorization).header("Content-Type", "application/json")
        .POST(HttpRequest.BodyPublishers.ofString(new JSONObject().put("language", language).put("command", command).toString()))
        .build(), HttpResponse.BodyHandlers.ofString());
  }

  private static String root() {
    return basic("root", DEFAULT_PASSWORD_FOR_TESTS);
  }

  private static String basic(final String user, final String password) {
    return "Basic " + Base64.getEncoder().encodeToString((user + ":" + password).getBytes());
  }
}
