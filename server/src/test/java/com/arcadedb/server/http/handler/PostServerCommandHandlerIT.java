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
package com.arcadedb.server.http.handler;

import com.arcadedb.ContextConfiguration;
import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.Database;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.BaseGraphServerTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.File;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.HttpResponse.BodyHandlers;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Base64;

import static org.assertj.core.api.Assertions.assertThat;

class PostServerCommandHandlerIT extends BaseGraphServerTest {
  private final HttpClient client = HttpClient.newHttpClient();

  @Override
  protected void onServerConfiguration(final ContextConfiguration config) {
    super.onServerConfiguration(config);
    // The 'restore database ... file://<local-backup>' happy path below is a legitimate operator
    // action that, since issue #5027, requires explicitly opting into local-file/private-host URLs.
    config.setValue(GlobalConfiguration.SERVER_RESTORE_IMPORT_ALLOW_LOCAL_URLS, true);
  }

  @Test
  void setDatabaseSettingCommand() throws Exception {

    HttpResponse<String> response = executeServerCommand("""
        set database setting graph `arcadedb.dateTimeFormat` "yyyy-MM-dd HH:mm:ss.SSS"
        """);

    assertThat(response.statusCode()).isEqualTo(200);

  }

  /**
   * Regression test for issue #2553: 'OPEN DATABASE foo' was failing with "Database name empty"
   * Tests that database operations work correctly regardless of command case
   */
  @Test
  void openDatabaseCaseSensitivityFix() throws Exception {
    // First ensure the database is closed
    executeServerCommand("CLOSE DATABASE graph");

    // Test the specific case from issue #2553 - uppercase command
    HttpResponse<String> response = executeServerCommand("OPEN DATABASE graph");
    assertThat(response.statusCode()).isEqualTo(200);

    // Verify the database is actually opened by trying to access it
    response = executeServerCommand("get server events");
    assertThat(response.statusCode()).isEqualTo(200);
  }

  /**
   * Test all database-related commands with different case variations
   */
  @ParameterizedTest
  @CsvSource({
      "OPEN DATABASE graph, open database graph, Open Database graph",
      "CLOSE DATABASE graph, close database graph, Close Database graph"
  })
  void databaseCommandsCaseSensitivity(String uppercase, String lowercase, String mixedcase) throws Exception {
    // Test uppercase command
    HttpResponse<String> response = executeServerCommand(uppercase);
    assertThat(response.statusCode()).isEqualTo(200);

    // Test lowercase command (only if different from uppercase)
    if (!uppercase.equals(lowercase)) {
      response = executeServerCommand(lowercase);
      assertThat(response.statusCode()).isEqualTo(200);
    }

    // Test mixed case command (only if different from others)
    if (!uppercase.equals(mixedcase) && !lowercase.equals(mixedcase)) {
      response = executeServerCommand(mixedcase);
      assertThat(response.statusCode()).isEqualTo(200);
    }
  }

  /**
   * Test create/drop database commands with different case variations
   */
  @Test
  void createDropDatabaseCaseSensitivity() throws Exception {
    // Test creating database with different cases
    HttpResponse<String> response = executeServerCommand("CREATE DATABASE testdb");
    assertThat(response.statusCode()).isEqualTo(200);

    HttpResponse<String> listDatabase = executeServerCommand("LIST DATABASES");
    assertThat(listDatabase.body()).contains("testdb");

    response = executeServerCommand("drop database testdb");
    assertThat(response.statusCode()).isEqualTo(200);

    // Test with mixed case
    response = executeServerCommand("Create Database TestDb2");
    assertThat(response.statusCode()).isEqualTo(200);

    listDatabase = executeServerCommand("LIST DATABASES");
    assertThat(listDatabase.body()).contains("TestDb2");

    response = executeServerCommand("Drop Database TestDb2");
    assertThat(response.statusCode()).isEqualTo(200);
  }

  /**
   * Test user management commands with different case variations
   */
  @Test
  void userCommandsCaseSensitivity() throws Exception {
    // Drop users first to ensure idempotency (stale state from prior test runs)
    executeServerCommand("DROP USER testuser");
    executeServerCommand("DROP USER testuser2");
    executeServerCommand("DROP USER testuser3");

    // CREATE USER expects JSON payload format
    HttpResponse<String> response = executeServerCommand("""
        CREATE USER {"name":"testuser","password":"testpass"}
        """);
    assertThat(response.statusCode()).isEqualTo(200);

    response = executeServerCommand("""
        create user {"name":"testuser2","password":"testpass"}
        """);
    assertThat(response.statusCode()).isEqualTo(200);

    response = executeServerCommand("""
        Create User {"name":"testuser3","password":"testpass"}
        """);
    assertThat(response.statusCode()).isEqualTo(200);

    // Test DROP USER commands
    response = executeServerCommand("DROP USER testuser");
    assertThat(response.statusCode()).isEqualTo(200);

    response = executeServerCommand("drop user testuser2");
    assertThat(response.statusCode()).isEqualTo(200);

    response = executeServerCommand("Drop User testuser3");
    assertThat(response.statusCode()).isEqualTo(200);
  }

  /**
   * Issue #5029: the server-command create-user path must enforce the same minimum password length (8)
   * as the REST create-user path, routed through the shared credentials validator. Passwords of 4-7
   * characters, previously accepted here, must now be rejected with the correct message.
   */
  @Test
  void createUserRejectsShortPassword() throws Exception {
    executeServerCommand("DROP USER shortpwuser");

    final HttpResponse<String> response = executeServerCommand("""
        CREATE USER {"name":"shortpwuser","password":"short"}
        """);

    // 400 and not 403: a credential the policy refuses is a malformed request the caller can fix, and it is the answer
    // POST /api/v1/server/users gives for the same body (issue #14075)
    assertThat(response.statusCode()).isEqualTo(400);
    assertThat(response.body()).contains("User password too short");
  }

  /**
   * Test server setting commands with different case variations
   */
  @ParameterizedTest
  @ValueSource(strings = {
      "SET SERVER SETTING `server.httpSessionTimeout` 300",
      "set server setting `server.httpSessionTimeout` 300",
      "Set Server Setting `server.httpSessionTimeout` 300"
  })
  void serverSettingCommandsCaseSensitivity(String command) throws Exception {
    HttpResponse<String> response = executeServerCommand(command);
    assertThat(response.statusCode()).isEqualTo(200);
  }

  /**
   * Test database setting commands with different case variations
   */
  @ParameterizedTest
  @ValueSource(strings = {
      "SET DATABASE SETTING graph `arcadedb.dateTimeFormat` 'yyyy-MM-dd'",
      "set database setting graph `arcadedb.dateTimeFormat` 'yyyy-MM-dd'",
      "Set Database Setting graph `arcadedb.dateTimeFormat` 'yyyy-MM-dd'"
  })
  void databaseSettingCommandsCaseSensitivity(String command) throws Exception {
    HttpResponse<String> response = executeServerCommand(command);
    assertThat(response.statusCode()).isEqualTo(200);
  }

  /**
   * Issue #15541: a setting no database reads was stored in the database's configuration.json, passwords included. Refused as
   * ALTER DATABASE refuses it, whatever the spelling of the key.
   */
  @ParameterizedTest
  @ValueSource(strings = { "`arcadedb.ssl.keyStorePassword`", "SSL.keystorepassword", "arcadedb.server.name", "arcadedb.profile" })
  void databaseSettingRefusesASettingOfAnotherScope(final String key) throws Exception {
    final HttpResponse<String> response = executeServerCommand("set database setting graph " + key + " value15541");

    assertThat(response.statusCode()).as(response.body()).isEqualTo(400);
    assertThat(response.body()).contains("cannot be set per database").doesNotContain("value15541");
    final Database database = getServer(0).getDatabaseForOperator("graph");
    assertThat(database.getConfiguration().hasValue(key.replace("`", ""))).isFalse();
    assertThat(Files.readString(Path.of(database.getDatabasePath(), "configuration.json"))).doesNotContain("value15541");
  }

  /**
   * Test server information commands with different case variations
   */
  @ParameterizedTest
  @ValueSource(strings = {
      "GET SERVER EVENTS",
      "get server events",
      "Get Server Events"
  })
  void serverInfoCommandsCaseSensitivity(String command) throws Exception {
    HttpResponse<String> response = executeServerCommand(command);
    assertThat(response.statusCode()).isEqualTo(200);
  }

  /**
   * Test cluster management commands with different case variations
   * Note: ALIGN DATABASE executes 'align database' SQL command internally
   */
  @Test
  void clusterCommandsCaseSensitivity() throws Exception {
    // Every case variation reaches the command: no database aligns its replicas, which is refused as the caller's error
    // naming the statement (issue #11796), never as the 500 of a bare UnsupportedOperationException
    for (final String command : new String[] { "ALIGN DATABASE graph", "align database graph", "Align Database graph" }) {
      final HttpResponse<String> response = executeServerCommand(command);
      assertThat(response.statusCode()).as(command).isEqualTo(400);
      assertThat(response.body()).as(command).contains("ALIGN DATABASE is not supported");
    }
  }

  /**
   * Test commands with extra whitespace to ensure trimming works correctly
   */
  @Test
  void commandsWithExtraWhitespace() throws Exception {
    HttpResponse<String> response = executeServerCommand("  OPEN DATABASE graph  ");
    assertThat(response.statusCode()).isEqualTo(200);

    response = executeServerCommand("\tclose database graph\t");
    assertThat(response.statusCode()).isEqualTo(200);

    response = executeServerCommand(" \n open database graph \n ");
    assertThat(response.statusCode()).isEqualTo(200);

    response = executeServerCommand("   get server events   ");
    assertThat(response.statusCode()).isEqualTo(200);
  }

  /**
   * Test mixed case commands with various capitalization patterns
   */
  @Test
  void mixedCaseCommands() throws Exception {
    HttpResponse<String> response = executeServerCommand("oPeN dAtAbAsE graph");
    assertThat(response.statusCode()).isEqualTo(200);

    response = executeServerCommand("cLoSe DaTaBaSe graph");
    assertThat(response.statusCode()).isEqualTo(200);

    response = executeServerCommand("gEt SeRvEr EvEnTs");
    assertThat(response.statusCode()).isEqualTo(200);

    response = executeServerCommand("sEt DaTaBaSe SeTtInG graph `arcadedb.dateTimeFormat` 'yyyy'");
    assertThat(response.statusCode()).isEqualTo(200);

    // Re-open the database for other tests
    response = executeServerCommand("oPeN dAtAbAsE graph");
    assertThat(response.statusCode()).isEqualTo(200);
  }

  /**
   * Test error scenarios to ensure proper error messages are still returned
   */
  @Test
  void invalidCommandsStillReturnErrors() throws Exception {
    // Test invalid command
    HttpResponse<String> response = executeServerCommand("INVALID COMMAND");
    assertThat(response.statusCode()).isEqualTo(400);

    // Test opening non-existent database. 404, not the 500 this asserted before issue #7874: the caller named
    // a database this server does not have, which is the caller's error and not a server fault - and it is the
    // same status the handler already gave for a database that is closed or dropped. What makes it reachable is
    // DatabaseNotFoundException being a DatabaseNotAvailableException, which the handler's 404 arm matches.
    response = executeServerCommand("OPEN DATABASE nonexistent");
    assertThat(response.statusCode()).isEqualTo(404);
  }

  /**
   * Test specific edge cases for command parsing
   */
  @Test
  void commandParsingEdgeCases() throws Exception {
    // Test what actually happens with malformed commands
    // These tests document the actual behavior rather than guessing

    // Test command without database name
    HttpResponse<String> response = executeServerCommand("OPEN DATABASE");
    // Accept either 400 or 500 - depends on internal parsing logic
    assertThat(response.statusCode()).isIn(400, 500);

    // Test command with just spaces after
    response = executeServerCommand("OPEN DATABASE   ");
    // Accept either 400 or 500 - depends on internal parsing logic
    assertThat(response.statusCode()).isIn(400, 500);

    // Test that well-formed commands still work
    response = executeServerCommand("OPEN DATABASE graph");
    assertThat(response.statusCode()).isEqualTo(200);
  }

  /**
   * Test that case sensitivity fix doesn't break existing functionality
   */
  @Test
  void backwardCompatibility() throws Exception {
    // Test that all the original patterns still work
    HttpResponse<String> response = executeServerCommand("close database graph");
    assertThat(response.statusCode()).isEqualTo(200);

    response = executeServerCommand("open database graph");
    assertThat(response.statusCode()).isEqualTo(200);

    response = executeServerCommand("get server events");
    assertThat(response.statusCode()).isEqualTo(200);

    // Test complex commands with parameters
    response = executeServerCommand("set database setting graph `arcadedb.dateTimeFormat` 'yyyy-MM-dd HH:mm:ss'");
    assertThat(response.statusCode()).isEqualTo(200);
  }

  /**
   * Tests the restore database server command: create a backup, drop the db, then restore via HTTP.
   */
  @Test
  void restoreDatabaseCommand() throws Exception {
    // Create a backup of the existing "graph" database
    HttpRequest backupReq = HttpRequest.newBuilder()
        .uri(new URI(getServerHttpUrl("/api/v1/command/graph")))
        .POST(HttpRequest.BodyPublishers.ofString(new JSONObject()
            .put("language", "sql")
            .put("command", "backup database")
            .toString()))
        .setHeader("Authorization",
            "Basic " + Base64.getEncoder().encodeToString(("root:" + BaseGraphServerTest.DEFAULT_PASSWORD_FOR_TESTS).getBytes()))
        .build();
    HttpResponse<String> backupResp = client.send(backupReq, BodyHandlers.ofString());
    assertThat(backupResp.statusCode()).isEqualTo(200);

    // Extract the backup file name from the response and resolve to the backup directory
    JSONObject result = new JSONObject(backupResp.body()).getJSONArray("result").getJSONObject(0);
    String backupFileName = result.getString("backupFile");
    File backupPath = new File("./target/backups/graph", backupFileName);
    assertThat(backupPath.exists()).as("Backup file should exist at: " + backupPath.getAbsolutePath()).isTrue();

    // Now restore as a new database using the server command
    HttpResponse<String> response = executeServerCommand(
        "restore database restored_graph file://" + backupPath.getAbsolutePath());
    assertThat(response.statusCode()).isEqualTo(200);

    // Verify the restored database is accessible
    HttpResponse<String> listResp = executeServerCommand("list databases");
    assertThat(listResp.body()).contains("restored_graph");

    // Clean up
    executeServerCommand("drop database restored_graph");
  }

  /**
   * Regression test for issue #6474: {@code import database <name> <url>}'s pre-check
   * ({@code PostServerCommandHandler.validateClientRestoreImportUrl}) and the importer's actual fetch (deep inside
   * {@code SourceDiscovery}) used to consult two different, independently-configured flags -
   * {@code SERVER_RESTORE_IMPORT_ALLOW_LOCAL_URLS} (set on this server's own configuration by {@code
   * onServerConfiguration} above) and {@code SERVER_SECURITY_IMPORT_BLOCK_LOCAL_NETWORKS} (left at its static
   * default here, blocking). Before the fix, the pre-check accepted a loopback URL because of the first flag, but
   * the deep fetch refused it anyway because of the second, unrelated one - a confusing fail-closed divergence, not
   * an active SSRF hole, but the same class of bug already fixed for {@code restore database} in #6381/#6449.
   * <p>
   * This exercises the synchronous (non-SSE) code path specifically, since that is the one that goes through {@code
   * ImportDatabaseStatement} rather than constructing {@code Importer} directly.
   */
  @Test
  void importDatabaseCommandHonorsTheSameLocalUrlsFlagAtTheFetchLayer() throws Exception {
    final com.sun.net.httpserver.HttpServer localServer =
        com.sun.net.httpserver.HttpServer.create(new java.net.InetSocketAddress(java.net.InetAddress.getLoopbackAddress(), 0), 0);
    try {
      localServer.createContext("/data", exchange -> {
        final byte[] body = "not a real export file, only the SSRF gate is under test here".getBytes();
        exchange.sendResponseHeaders(200, body.length);
        exchange.getResponseBody().write(body);
        exchange.close();
      });
      localServer.start();

      final String url = "http://127.0.0.1:" + localServer.getAddress().getPort() + "/data";

      // onServerConfiguration() already enabled SERVER_RESTORE_IMPORT_ALLOW_LOCAL_URLS: the pre-check accepts this
      // loopback URL. SERVER_SECURITY_IMPORT_BLOCK_LOCAL_NETWORKS is left at its default (blocking) - before the
      // fix the deep fetch re-derived its own answer from that untouched key and refused the loopback host the
      // pre-check had just accepted, surfacing as a 403 "blocked ... non-public or restricted address" instead of
      // whatever error the (deliberately unparsable) content would otherwise cause.
      final HttpResponse<String> response = executeServerCommand("import database issue6474_import_ssrf_test " + url);

      assertThat(response.statusCode()).as(response.body()).isNotEqualTo(403);
      assertThat(response.body()).as(response.body()).doesNotContain("non-public or restricted address");
    } finally {
      localServer.stop(0);
      executeServerCommand("drop database issue6474_import_ssrf_test");
    }
  }

  /**
   * Same regression as {@link #importDatabaseCommandHonorsTheSameLocalUrlsFlagAtTheFetchLayer()}, but for the SSE
   * code path: {@code PostServerCommandHandler.importDatabase()} takes a different branch (constructing {@code
   * Importer} directly, rather than going through {@code ImportDatabaseStatement}) when the request sends {@code
   * Accept: text/event-stream}, and that branch has its own {@code setAllowLocalUrls} call site to get right.
   */
  @Test
  void importDatabaseCommandSsePathHonorsTheSameLocalUrlsFlagAtTheFetchLayer() throws Exception {
    final com.sun.net.httpserver.HttpServer localServer =
        com.sun.net.httpserver.HttpServer.create(new java.net.InetSocketAddress(java.net.InetAddress.getLoopbackAddress(), 0), 0);
    try {
      localServer.createContext("/data", exchange -> {
        final byte[] body = "not a real export file, only the SSRF gate is under test here".getBytes();
        exchange.sendResponseHeaders(200, body.length);
        exchange.getResponseBody().write(body);
        exchange.close();
      });
      localServer.start();

      final String url = "http://127.0.0.1:" + localServer.getAddress().getPort() + "/data";

      final HttpRequest request = HttpRequest.newBuilder()
          .uri(new URI(getServerHttpUrl("/api/v1/server")))
          .POST(HttpRequest.BodyPublishers.ofString(new JSONObject()
              .put("command", "import database issue6474_import_ssrf_test_sse " + url)
              .toString()))
          .setHeader("Authorization",
              "Basic " + Base64.getEncoder().encodeToString(("root:" + BaseGraphServerTest.DEFAULT_PASSWORD_FOR_TESTS).getBytes()))
          .setHeader("Accept", "text/event-stream")
          .build();
      final HttpResponse<String> response = client.send(request, BodyHandlers.ofString());

      assertThat(response.statusCode()).as(response.body()).isEqualTo(200);

      // Parse the SSE frames looking for the specific "blocked" error a pre-fix disagreement between the two flags
      // would have produced. Any other outcome (completed, or an error about the unparsable fake content) is fine -
      // only the SSRF-specific refusal is what this test rules out.
      for (final String frame : response.body().split("\n\n")) {
        final String trimmed = frame.trim();
        if (trimmed.startsWith("data: ")) {
          final JSONObject event = new JSONObject(trimmed.substring("data: ".length()));
          if ("error".equals(event.getString("status")))
            assertThat(event.getString("message")).as(event.toString()).doesNotContain("non-public or restricted address");
        }
      }
    } finally {
      localServer.stop(0);
      executeServerCommand("drop database issue6474_import_ssrf_test_sse");
    }
  }

  /**
   * Helper method to execute server commands consistently
   */
  private HttpResponse<String> executeServerCommand(String command) throws Exception {
    HttpRequest request = HttpRequest.newBuilder()
        .uri(new URI(getServerHttpUrl("/api/v1/server")))
        .POST(HttpRequest.BodyPublishers.ofString(new JSONObject()
            .put("command", command)
            .toString()))
        .setHeader("Authorization",
            "Basic " + Base64.getEncoder().encodeToString(("root:" + BaseGraphServerTest.DEFAULT_PASSWORD_FOR_TESTS).getBytes()))
        .build();

    return client.send(request, BodyHandlers.ofString());
  }
}
