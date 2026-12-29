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

import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.BaseGraphServerTest;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.net.HttpURLConnection;
import java.net.URI;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.Base64;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@code GET /api/v1/query} answers from the database alone: a statement that reads or writes a file or a URL is sent with
 * {@code POST}.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class GetQueryExternalAccessTest extends BaseGraphServerTest {

  private static final String VALUE   = "value-from-a-file";
  private static final String ARCHIVE = "get-request-archive.zip";

  @Test
  void statementsThatUseAFileOrAUrlAreRefused() throws Exception {
    final File csv = File.createTempFile("get-query", ".csv");
    final File archive = new File("target/backups/" + getDatabaseName() + "/" + ARCHIVE);
    archive.delete();
    try {
      Files.writeString(csv.toPath(), "name\n" + VALUE + "\n", StandardCharsets.UTF_8);
      final String load = "LOAD CSV WITH HEADERS FROM 'file://" + csv.getAbsolutePath().replace("\\", "/") + "' AS row";

      final String[][] statements = { //
          { "cypher", load + " RETURN row.name AS name" }, //
          { "opencypher", "PROFILE " + load + " RETURN row.name AS name" }, //
          { "cypher", "CALL { " + load + " RETURN row.name AS name } RETURN name" }, //
          { "cypher", "RETURN 'x' AS name UNION " + load + " RETURN row.name AS name" }, //
          // The statement is only known while it runs
          { "cypher", "CALL cypher.run(\"" + load + " \" + \"RETURN row.name AS name\", {}) YIELD value RETURN value" }, //
          { "cypher", "LOAD CSV FROM 'http://127.0.0.1:1/x.csv' AS row RETURN row" }, //
          { "sql", "BACKUP DATABASE file://" + ARCHIVE }, //
          { "sql", "PROFILE BACKUP DATABASE file://" + ARCHIVE }, //
          { "sqlscript", "BACKUP DATABASE file://" + ARCHIVE + ";" } };

      for (final String[] statement : statements) {
        final Response response = get(statement[0], statement[1], null);

        assertThat(response.status).as(statement[1] + " -> " + response.body).isEqualTo(400);
        assertThat(response.body).as(statement[1]).contains("POST").doesNotContain(VALUE);
      }

      final Response streamed = get("cypher", load + " RETURN row.name AS name", "application/x-ndjson");
      assertThat(streamed.body).contains("POST").doesNotContain(VALUE);

      assertThat(archive).doesNotExist();
    } finally {
      csv.delete();
      archive.delete();
    }
  }

  @Test
  void exportAndImportAreRefused() throws Exception {
    for (final String command : new String[] { "EXPORT DATABASE file://get-request-export.jsonl.tgz",
        "IMPORT DATABASE http://127.0.0.1:1/x.jsonl.tgz" }) {
      final Response response = get("sql", command, null);

      assertThat(response.status).as(command + " -> " + response.body).isEqualTo(400);
    }
  }

  @Test
  void otherQueriesStillRun() throws Exception {
    for (final String[] statement : new String[][] { //
        { "sql", "SELECT 1 AS one" }, //
        { "cypher", "RETURN 1 AS one" }, //
        { "cypher", "EXPLAIN LOAD CSV FROM 'file:///nowhere.csv' AS row RETURN row" }, //
        { "sql", "EXPLAIN BACKUP DATABASE file://" + ARCHIVE } }) {
      final Response response = get(statement[0], statement[1], null);

      assertThat(response.status).as(statement[1] + " -> " + response.body).isEqualTo(200);
    }
  }

  @Test
  void postStillRunsThem() throws Exception {
    final File csv = File.createTempFile("post-query", ".csv");
    try {
      Files.writeString(csv.toPath(), "name\n" + VALUE + "\n", StandardCharsets.UTF_8);

      final HttpURLConnection connection = open(getServerHttpUrl(0, "/api/v1/query/" + getDatabaseName()));
      connection.setRequestMethod("POST");
      formatPayload(connection, new JSONObject().put("language", "cypher")
          .put("command", "LOAD CSV WITH HEADERS FROM 'file://" + csv.getAbsolutePath().replace("\\", "/")
              + "' AS row RETURN row.name AS name"));

      final Response response = read(connection);
      assertThat(response.status).as(response.body).isEqualTo(200);
      assertThat(response.body).contains(VALUE);

      // A GET on the same worker threads is still refused, and the POST after it is still served
      assertThat(get("sql", "BACKUP DATABASE file://" + ARCHIVE, null).status).isEqualTo(400);
      assertThat(executeCommand(0, "sql", "SELECT 1 AS one")).isNotNull();
    } finally {
      csv.delete();
    }
  }

  private Response get(final String language, final String command, final String accept) throws Exception {
    final HttpURLConnection connection = open(getServerHttpUrl(0, "/api/v1/query/" + getDatabaseName() + "/" + language + "/"
        + URLEncoder.encode(command, StandardCharsets.UTF_8).replace("+", "%20")));
    if (accept != null)
      connection.setRequestProperty("Accept", accept);
    return read(connection);
  }

  private static HttpURLConnection open(final String url) throws Exception {
    final HttpURLConnection connection = (HttpURLConnection) new URI(url).toURL().openConnection();
    connection.setRequestProperty("Authorization",
        "Basic " + Base64.getEncoder().encodeToString(("root:" + DEFAULT_PASSWORD_FOR_TESTS).getBytes(StandardCharsets.UTF_8)));
    return connection;
  }

  private static Response read(final HttpURLConnection connection) throws IOException {
    try {
      final int status = connection.getResponseCode();
      try (final InputStream in = status < 400 ? connection.getInputStream() : connection.getErrorStream()) {
        return new Response(status, in == null ? "" : new String(in.readAllBytes(), StandardCharsets.UTF_8));
      }
    } finally {
      connection.disconnect();
    }
  }

  private record Response(int status, String body) {
  }
}
