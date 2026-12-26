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

import java.net.HttpURLConnection;
import java.net.URL;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Base64;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Security report (ArcadeData/arcadedb-operations#654, email #650): {@code EXPORT DATABASE} and {@code BACKUP DATABASE}
 * carry no per-statement authorization check and, unlike the other DDL statements flagged in the same report, do not
 * route through any gated schema/record path either. Both read the entire database - bypassing the per-type read grants
 * the identity actually holds - and write a file to the server filesystem. Their sibling whole-database operation
 * {@code IMPORT DATABASE} already requires {@code UPDATE_SECURITY} ({@code ImportDatabaseStatement.java:55}), so a
 * read-only identity being able to dump the whole database is an authorization inconsistency (CRITICAL: data
 * exfiltration).
 *
 * <p>A read-only API token (neither {@code backupDatabase} nor {@code updateSecurity}) must be rejected with HTTP 403 on EXPORT and BACKUP, while an
 * administrator must still be able to perform them.</p>
 */
class ExportBackupAuthorizationIT extends BaseGraphServerTest {

  @Test
  void readOnlyTokenCannotExportOrBackup() throws Exception {
    testEachServer(serverIndex -> {
      // ARRANGE (as admin): a type with a record, so the export/backup have real data to exfiltrate
      assertThat(adminCommand(serverIndex, "CREATE DOCUMENT TYPE Secret")).isEqualTo(200);
      assertThat(adminCommand(serverIndex, "INSERT INTO Secret SET value = 'top-secret'")).isEqualTo(200);

      final String token = "Bearer " + createReadOnlyToken(serverIndex, "export-backup-token");
      try {
        assertThat(command(serverIndex, token, "EXPORT DATABASE file://probe-export.jsonl.tgz WITH `overwrite` = true"))
            .as("read-only token must not EXPORT the whole database").isEqualTo(403);
        assertThat(command(serverIndex, token, "BACKUP DATABASE"))
            .as("read-only token must not BACKUP the whole database").isEqualTo(403);
      } finally {
        deleteToken(serverIndex, "export-backup-token");
      }
    });
  }

  /**
   * Issue #11334: a user whose group grants full CRUD on every type (the shipped {@code crud} group) stays refused, because these
   * statements also write to the server filesystem and bypass any narrower per-type grant, but the refusal has to name the statement
   * and the permission. It said "is not allowed to update security", which reads like an unrelated bug.
   */
  @Test
  void crudTokenIsToldWhichStatementIsRefusedAndWhichPermissionItTakes() throws Exception {
    testEachServer(serverIndex -> {
      final String token = "Bearer " + createToken(serverIndex, "crud-token",
          new JSONArray().put("createRecord").put("readRecord").put("updateRecord").put("deleteRecord"));
      try {
        for (final String[] statement : new String[][] { { "BACKUP DATABASE", "BACKUP DATABASE" },
            { "EXPORT DATABASE file://probe-export.jsonl.tgz WITH `overwrite` = true", "EXPORT DATABASE" },
            { "IMPORT DATABASE file://nowhere.csv", "IMPORT DATABASE" } }) {
          final HttpURLConnection connection = post(serverIndex, token, statement[0]);
          try {
            assertThat(connection.getResponseCode()).as(statement[0]).isEqualTo(403);
            assertThat(readError(connection)).as(statement[0])//
                .contains("not allowed to run " + statement[1]).contains("'updateSecurity' database permission")
                .doesNotContain("not allowed to update security");
          } finally {
            connection.disconnect();
          }
        }
      } finally {
        deleteToken(serverIndex, "crud-token");
      }
    });
  }

  /**
   * Issue #11334: {@code backupDatabase} is enough to back up, with no grant on any record, and gives nothing else: not the
   * import, and none of what {@code updateSecurity} or the schema permission open. An export reads the records through the grants of
   * the user, so it takes the read permission too.
   */
  @Test
  void backupPermissionAllowsBackupAndExportAndNothingElse() throws Exception {
    testEachServer(serverIndex -> {
      assertThat(adminCommand(serverIndex, "CREATE DOCUMENT TYPE Guarded")).isEqualTo(200);

      final String token = "Bearer " + createToken(serverIndex, "backup-token", new JSONArray(),
          new JSONArray().put("backupDatabase"));
      try {
        assertThat(command(serverIndex, token, "BACKUP DATABASE")).isEqualTo(200);

        for (final String refused : new String[] { "IMPORT DATABASE file://nowhere.csv",
            "EXPORT DATABASE", "INSERT INTO Guarded SET value = 1",
            "CREATE DOCUMENT TYPE NotAllowed", "ALTER DATABASE `arcadedb.dateFormat` 'yyyy'",
            "DEFINE FUNCTION my.f \"return 1\" LANGUAGE js" })
          assertThat(command(serverIndex, token, refused)).as(refused).isEqualTo(403);
      } finally {
        deleteToken(serverIndex, "backup-token");
      }

      final String reader = "Bearer " + createToken(serverIndex, "backup-reader-token", new JSONArray().put("readRecord"),
          new JSONArray().put("backupDatabase"));
      try {
        assertThat(command(serverIndex, reader, "EXPORT DATABASE")).isEqualTo(200);
      } finally {
        deleteToken(serverIndex, "backup-reader-token");
      }
    });
  }

  /**
   * Issue #11334: every database of the server exports into the same directory, so {@code overwrite} can replace the export of a
   * database the user has no access to. {@code backupDatabase} creates new files only, whatever way the setting is written.
   */
  @Test
  void backupPermissionCannotReplaceAnExistingExport() throws Exception {
    testEachServer(serverIndex -> {
      final String fileName = "overwrite-" + UUID.randomUUID() + ".jsonl.tgz";
      final Path exported = Path.of("exports", fileName);
      final String export = "EXPORT DATABASE file://" + fileName;

      final String token = "Bearer " + createToken(serverIndex, "overwrite-token", new JSONArray().put("readRecord"),
          new JSONArray().put("backupDatabase"));
      try {
        assertThat(command(serverIndex, token, export + " WITH overwrite = false")).isEqualTo(200);

        final byte[] marker = "the export of another database".getBytes();
        Files.write(exported, marker);

        for (final String overwrite : new String[] { "overwrite = true", "`overwrite` = true", "'overwrite' = true",
            "\"overwrite\" = true", "overwrite = 'true'", "overwrite = 'TRUE'", "overwrite = false, `overwrite` = true" }) {
          final HttpURLConnection connection = post(serverIndex, token, export + " WITH " + overwrite);
          try {
            final int status = connection.getResponseCode();
            assertThat(Files.readAllBytes(exported)).as(overwrite).isEqualTo(marker);
            // A SPELLING THE PARSER DOES NOT TAKE IS A 400, THE OTHERS ARE REFUSED FOR THE PERMISSION
            if (status != 400)
              assertThat(status).as(overwrite).isEqualTo(403);
            if (overwrite.equals("overwrite = true"))
              assertThat(readError(connection)).contains("'overwrite'").contains("'updateSecurity' database permission");
          } finally {
            connection.disconnect();
          }
        }

        // NO overwrite: THE EXISTING FILE STAYS
        assertThat(command(serverIndex, token, export)).isNotEqualTo(200);
        assertThat(Files.readAllBytes(exported)).isEqualTo(marker);

        // updateSecurity STILL REPLACES IT
        assertThat(adminCommand(serverIndex, export + " WITH overwrite = true")).isEqualTo(200);
        assertThat(Files.readAllBytes(exported)).isNotEqualTo(marker);
      } finally {
        deleteToken(serverIndex, "overwrite-token");
        Files.deleteIfExists(exported);
      }
    });
  }

  @Test
  void adminCanStillExportAndBackup() throws Exception {
    testEachServer(serverIndex -> {
      assertThat(adminCommand(serverIndex, "CREATE DOCUMENT TYPE Doc")).isEqualTo(200);
      assertThat(adminCommand(serverIndex, "INSERT INTO Doc SET title = 'hello'")).isEqualTo(200);

      // Positive controls: an administrator (root) must not be blocked by the new checks
      assertThat(adminCommand(serverIndex, "EXPORT DATABASE file://admin-export.jsonl.tgz WITH `overwrite` = true")).isEqualTo(200);
      assertThat(adminCommand(serverIndex, "BACKUP DATABASE")).isEqualTo(200);
    });
  }

  private int adminCommand(final int serverIndex, final String sql) throws Exception {
    return command(serverIndex, basicAuth(), sql);
  }

  private int command(final int serverIndex, final String auth, final String sql) throws Exception {
    final HttpURLConnection connection = post(serverIndex, auth, sql);
    try {
      return connection.getResponseCode();
    } finally {
      connection.disconnect();
    }
  }

  private HttpURLConnection post(final int serverIndex, final String auth, final String sql) throws Exception {
    final HttpURLConnection connection = open(serverIndex, "/api/v1/command/" + getDatabaseName(), "POST", auth);
    connection.setDoOutput(true);
    connection.setRequestProperty("Content-Type", "application/json");
    final JSONObject payload = new JSONObject().put("language", "sql").put("command", sql);
    connection.getOutputStream().write(payload.toString().getBytes());
    connection.connect();
    return connection;
  }

  private String createReadOnlyToken(final int serverIndex, final String name) throws Exception {
    return createToken(serverIndex, name, new JSONArray().put("readRecord"));
  }

  private String createToken(final int serverIndex, final String name, final JSONArray typeAccess) throws Exception {
    return createToken(serverIndex, name, typeAccess, new JSONArray()); // no database permission
  }

  private String createToken(final int serverIndex, final String name, final JSONArray typeAccess, final JSONArray databaseAccess)
      throws Exception {
    final ApiTokenConfiguration tokenConfig = getServer(serverIndex).getSecurity().getApiTokenConfiguration();
    tokenConfig.listTokens().stream()
        .filter(t -> name.equals(t.getString("name", "")))
        .forEach(t -> tokenConfig.deleteToken(t.getString("tokenHash")));

    final JSONObject permissions = new JSONObject()
        .put("types", new JSONObject().put("*", new JSONObject().put("access", typeAccess)))
        .put("database", databaseAccess);

    final HttpURLConnection connection = open(serverIndex, "/api/v1/server/api-tokens", "POST", basicAuth());
    connection.setDoOutput(true);
    connection.setRequestProperty("Content-Type", "application/json");
    final JSONObject payload = new JSONObject()
        .put("name", name)
        .put("database", getDatabaseName())
        .put("expiresAt", 0)
        .put("permissions", permissions);
    connection.getOutputStream().write(payload.toString().getBytes());
    connection.connect();
    try {
      assertThat(connection.getResponseCode()).isEqualTo(201);
      return new JSONObject(readResponse(connection)).getJSONObject("result").getString("token");
    } finally {
      connection.disconnect();
    }
  }

  private void deleteToken(final int serverIndex, final String name) {
    try {
      final ApiTokenConfiguration tokenConfig = getServer(serverIndex).getSecurity().getApiTokenConfiguration();
      tokenConfig.listTokens().stream()
          .filter(t -> name.equals(t.getString("name", "")))
          .forEach(t -> tokenConfig.deleteToken(t.getString("tokenHash")));
    } catch (final Exception ignore) {
    }
  }

  private HttpURLConnection open(final int serverIndex, final String path, final String method, final String auth)
      throws Exception {
    final HttpURLConnection connection = (HttpURLConnection) new URL("http://127.0.0.1:" + getServerHttpPort(serverIndex) + path).openConnection();
    connection.setRequestMethod(method);
    connection.setRequestProperty("Authorization", auth);
    return connection;
  }

  private String basicAuth() {
    return "Basic " + Base64.getEncoder().encodeToString(("root:" + DEFAULT_PASSWORD_FOR_TESTS).getBytes());
  }
}
