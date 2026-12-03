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
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.BaseGraphServerTest;
import com.arcadedb.utility.FileUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.io.IOException;
import java.net.HttpURLConnection;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Base64;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Which local files {@code IMPORT DATABASE} and {@code LOAD CSV} open over HTTP: the administrator of one database gets none
 * unless the server lists the directories, root keeps them, and a list holds every user to it.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class LocalSourceAccessIT extends BaseGraphServerTest {
  private static final String CONTENT  = "local-source-content-value";
  private static final String USERNAME = "tenantadmin";
  private static final String DATA_DIR = "target/test-data/LocalSourceAccessIT";

  @AfterEach
  void restoreSettings() {
    GlobalConfiguration.SERVER_SECURITY_IMPORT_ALLOWED_LOCAL_PATHS.reset();
    FileUtils.deleteRecursively(new File(DATA_DIR));
  }

  @Test
  void theAdministratorOfOneDatabaseGetsNoLocalFileWhenNoDirectoryIsListed() throws Exception {
    testEachServer(serverIndex -> {
      final Path file = writeCsv("not-listed.csv");
      final String adminAuth = createDatabaseAdmin(serverIndex);
      try {
        final Response loadCsv = command(serverIndex, adminAuth, "opencypher",
            "LOAD CSV WITH HEADERS FROM 'file://" + file + "' AS row RETURN row.name AS name");
        assertThat(loadCsv.status).as("LOAD CSV of a local file").isEqualTo(403);
        assertThat(loadCsv.body).doesNotContain(CONTENT);

        final Response importDatabase = command(serverIndex, adminAuth, "sql", "IMPORT DATABASE file://" + file);
        assertThat(importDatabase.status).as("IMPORT DATABASE of a local file").isEqualTo(403);

        final Response importVertices = command(serverIndex, adminAuth, "sql",
            "IMPORT DATABASE WITH vertices = 'file://" + file + "', verticesFileType = 'csv', vertexType = 'LocalSourceVertex'");
        assertThat(importVertices.status).as("IMPORT DATABASE of a local file named by a setting").isEqualTo(403);
      } finally {
        dropUser(serverIndex);
      }
    });
  }

  @Test
  void rootKeepsLocalFilesWhenNoDirectoryIsListed() throws Exception {
    testEachServer(serverIndex -> {
      final Path file = writeCsv("root.csv");

      final Response loadCsv = command(serverIndex, rootAuth(), "opencypher",
          "LOAD CSV WITH HEADERS FROM 'file://" + file + "' AS row RETURN row.name AS name");
      assertThat(loadCsv.status).isEqualTo(200);
      assertThat(loadCsv.body).contains(CONTENT);

      final Response importDatabase = command(serverIndex, rootAuth(), "sql", "IMPORT DATABASE file://" + file);
      assertThat(importDatabase.status).isEqualTo(200);
    });
  }

  @Test
  void aListedDirectoryServesTheAdministratorOfOneDatabaseAndConfinesRoot() throws Exception {
    testEachServer(serverIndex -> {
      final Path listed = writeCsv("listed/inside.csv");
      final Path unlisted = writeCsv("unlisted/outside.csv");
      // ONLY IN THE CONFIGURATION OF THE SERVER, NOT IN THE PROCESS-WIDE SETTING: A DATABASE THE SERVER OPENS INHERITS NONE OF IT
      getServer(serverIndex).getConfiguration()
          .setValue(GlobalConfiguration.SERVER_SECURITY_IMPORT_ALLOWED_LOCAL_PATHS, listed.getParent().toString());
      final String adminAuth = createDatabaseAdmin(serverIndex);
      try {
        final Response inside = command(serverIndex, adminAuth, "opencypher",
            "LOAD CSV WITH HEADERS FROM 'file://" + listed + "' AS row RETURN row.name AS name");
        assertThat(inside.status).isEqualTo(200);
        assertThat(inside.body).contains(CONTENT);
        assertThat(command(serverIndex, adminAuth, "sql", "IMPORT DATABASE file://" + listed).status).isEqualTo(200);

        for (final String auth : new String[] { adminAuth, rootAuth() }) {
          final Response outside = command(serverIndex, auth, "opencypher",
              "LOAD CSV WITH HEADERS FROM 'file://" + unlisted + "' AS row RETURN row.name AS name");
          assertThat(outside.status).isEqualTo(403);
          assertThat(outside.body).doesNotContain(CONTENT);
          assertThat(command(serverIndex, auth, "sql", "IMPORT DATABASE file://" + unlisted).status).isEqualTo(403);
        }
      } finally {
        getServer(serverIndex).getConfiguration().setValue(GlobalConfiguration.SERVER_SECURITY_IMPORT_ALLOWED_LOCAL_PATHS, null);
        dropUser(serverIndex);
      }
    });
  }

  private Path writeCsv(final String name) throws IOException {
    final Path file = Path.of(DATA_DIR, name).toAbsolutePath();
    Files.createDirectories(file.getParent());
    Files.writeString(file, "name\n" + CONTENT + "\n", StandardCharsets.UTF_8);
    return file;
  }

  /** The administrator of this database alone: it holds every database permission and is not the server administrator. */
  private String createDatabaseAdmin(final int serverIndex) throws Exception {
    dropUser(serverIndex);

    final JSONObject payload = new JSONObject();
    payload.put("name", USERNAME);
    payload.put("password", "tenant123secret");
    payload.put("databases", new JSONObject().put(getDatabaseName(), new JSONArray().put("admin")));

    final HttpURLConnection connection = open(serverIndex, "/api/v1/server/users", "POST", rootAuth());
    connection.setDoOutput(true);
    connection.setRequestProperty("Content-Type", "application/json");
    connection.getOutputStream().write(payload.toString().getBytes());
    connection.connect();
    try {
      assertThat(connection.getResponseCode()).isEqualTo(201);
    } finally {
      connection.disconnect();
    }
    return "Basic " + Base64.getEncoder().encodeToString((USERNAME + ":tenant123secret").getBytes());
  }

  private void dropUser(final int serverIndex) {
    try {
      if (getServer(serverIndex) != null && getServer(serverIndex).getSecurity().existsUser(USERNAME))
        getServer(serverIndex).getSecurity().dropUser(USERNAME);
    } catch (final Exception ignore) {
    }
  }

  private record Response(int status, String body) {
  }

  private Response command(final int serverIndex, final String auth, final String language, final String query) throws Exception {
    final HttpURLConnection connection = open(serverIndex, "/api/v1/command/" + getDatabaseName(), "POST", auth);
    connection.setDoOutput(true);
    connection.setRequestProperty("Content-Type", "application/json");
    final JSONObject payload = new JSONObject().put("language", language).put("command", query);
    connection.getOutputStream().write(payload.toString().getBytes());
    connection.connect();
    try {
      final int status = connection.getResponseCode();
      final var stream = status < 400 ? connection.getInputStream() : connection.getErrorStream();
      final String body = stream == null ? "" : new String(stream.readAllBytes(), StandardCharsets.UTF_8);
      return new Response(status, body);
    } finally {
      connection.disconnect();
    }
  }

  private HttpURLConnection open(final int serverIndex, final String path, final String method, final String auth) throws Exception {
    final HttpURLConnection connection = (HttpURLConnection) new URL(getServerHttpUrl(serverIndex, path)).openConnection();
    connection.setRequestMethod(method);
    connection.setRequestProperty("Authorization", auth);
    return connection;
  }

  private String rootAuth() {
    return "Basic " + Base64.getEncoder().encodeToString(("root:" + DEFAULT_PASSWORD_FOR_TESTS).getBytes());
  }
}
