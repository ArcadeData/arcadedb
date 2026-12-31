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

import com.arcadedb.database.Database;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.BaseGraphServerTest;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.net.HttpURLConnection;
import java.net.URI;
import java.net.URL;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.Base64;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * What the query endpoints run: only what cannot write (a writing statement, a JavaScript function that writes, or a request
 * that does not await its response is refused before it runs), planned as the same read whichever query route carries it.
 */
class QueryEndpointReadOnlyTest extends BaseGraphServerTest {

  private static final String DATABASE_NAME = "graph";

  @Test
  void queryEndpointRejectsSqlInsert() throws Exception {
    testEachServer(serverIndex -> {
      executeCommand(serverIndex, "sql", "CREATE DOCUMENT TYPE ReadOnlyTest IF NOT EXISTS");

      final HttpURLConnection connection = (HttpURLConnection) new URL(getServerHttpUrl(serverIndex, "/api/v1/query/" + DATABASE_NAME)).openConnection();
      connection.setRequestMethod("POST");
      connection.setRequestProperty("Authorization",
          "Basic " + Base64.getEncoder().encodeToString(("root:" + DEFAULT_PASSWORD_FOR_TESTS).getBytes()));

      final JSONObject payload = new JSONObject();
      payload.put("language", "sql");
      payload.put("command", "INSERT INTO ReadOnlyTest SET name='should_fail'");

      formatPayload(connection, payload);
      connection.connect();

      try {
        assertThat(connection.getResponseCode()).isEqualTo(400);
        final String error = readError(connection);
        assertThat(error).contains("idempotent");
      } finally {
        connection.disconnect();
      }
    });
  }

  @Test
  void queryEndpointRejectsSqlScriptInsert() throws Exception {
    testEachServer(serverIndex -> {
      executeCommand(serverIndex, "sql", "CREATE DOCUMENT TYPE ReadOnlyTest2 IF NOT EXISTS");

      final HttpURLConnection connection = (HttpURLConnection) new URL(getServerHttpUrl(serverIndex, "/api/v1/query/" + DATABASE_NAME)).openConnection();
      connection.setRequestMethod("POST");
      connection.setRequestProperty("Authorization",
          "Basic " + Base64.getEncoder().encodeToString(("root:" + DEFAULT_PASSWORD_FOR_TESTS).getBytes()));

      final JSONObject payload = new JSONObject();
      payload.put("language", "sqlscript");
      payload.put("command", "INSERT INTO ReadOnlyTest2 SET name='should_fail';");

      formatPayload(connection, payload);
      connection.connect();

      try {
        assertThat(connection.getResponseCode()).isEqualTo(400);
        final String error = readError(connection);
        assertThat(error).contains("idempotent");
      } finally {
        connection.disconnect();
      }
    });
  }

  @Test
  void queryEndpointAllowsSqlSelect() throws Exception {
    testEachServer(serverIndex -> {
      executeCommand(serverIndex, "sql", "CREATE DOCUMENT TYPE ReadOnlyTest3 IF NOT EXISTS");
      executeCommand(serverIndex, "sql", "INSERT INTO ReadOnlyTest3 SET name='readable'");

      final HttpURLConnection connection = (HttpURLConnection) new URL(getServerHttpUrl(serverIndex, "/api/v1/query/" + DATABASE_NAME)).openConnection();
      connection.setRequestMethod("POST");
      connection.setRequestProperty("Authorization",
          "Basic " + Base64.getEncoder().encodeToString(("root:" + DEFAULT_PASSWORD_FOR_TESTS).getBytes()));

      final JSONObject payload = new JSONObject();
      payload.put("language", "sql");
      payload.put("command", "SELECT FROM ReadOnlyTest3");

      formatPayload(connection, payload);
      connection.connect();

      try {
        final String response = readResponse(connection);
        assertThat(connection.getResponseCode()).isEqualTo(200);

        final JSONObject responseJson = new JSONObject(response);
        assertThat(responseJson.has("result")).isTrue();
      } finally {
        connection.disconnect();
      }
    });
  }

  // Issue #9628: POST /api/v1/query is the route that cannot write, because the engine refuses anything that is not
  // idempotent. A write nested in a LET, a projection or a FROM target was classified by the outer statement alone and
  // walked through it, durably - including the server's own rewrite of the text with the truncation probe limit.
  // Regression: #9628 a write nested in a LET, projection or FROM walked through POST /query
  @Test
  void queryEndpointRefusesANestedWriteAndWritesNothing() throws Exception {
    executeCommand(0, "sql", "CREATE DOCUMENT TYPE Victim IF NOT EXISTS");

    for (final String command : new String[] { //
        "SELECT FROM Victim LET $y = (INSERT INTO Victim SET a = 2)", //
        "SELECT (INSERT INTO Victim SET a = 5) as p FROM Victim", //
        "SELECT FROM (INSERT INTO Victim SET a = 6)", //
        "LET $x = (INSERT INTO Victim SET a = 1)", //
        "LET $z = (CREATE DOCUMENT TYPE SneakDur)" }) {
      final HttpURLConnection connection = post("sql", command);
      try {
        assertThat(connection.getResponseCode()).as(command).isEqualTo(400);
        assertThat(readError(connection)).as(command).contains("idempotent");
      } finally {
        connection.disconnect();
      }
    }

    assertThat(getServerDatabase(0, getDatabaseName()).countType("Victim", false)).isZero();
    assertThat(getServerDatabase(0, getDatabaseName()).getSchema().existsType("SneakDur")).isFalse();
  }

  // Regression: #9628 a write nested in a LET, projection or FROM walked through POST /query
  @Test
  void queryEndpointStillRunsANestedRead() throws Exception {
    executeCommand(0, "sql", "CREATE DOCUMENT TYPE Readable IF NOT EXISTS");
    executeCommand(0, "sql", "INSERT INTO Readable SET a = 1");

    final HttpURLConnection connection = post("sql", "SELECT $y FROM Readable LET $y = (SELECT count(*) FROM Readable)");
    try {
      assertThat(connection.getResponseCode()).isEqualTo(200);
      assertThat(new JSONObject(readResponse(connection)).getJSONArray("result").length()).isEqualTo(1);
    } finally {
      connection.disconnect();
    }
  }

  private HttpURLConnection post(final String language, final String command) throws Exception {
    final HttpURLConnection connection = (HttpURLConnection) new URI(getServerHttpUrl(0, "/api/v1/query/" + getDatabaseName())).toURL()
        .openConnection();
    connection.setRequestMethod("POST");
    connection.setRequestProperty("Authorization",
        "Basic " + Base64.getEncoder().encodeToString(("root:" + DEFAULT_PASSWORD_FOR_TESTS).getBytes()));
    final JSONObject payload = new JSONObject();
    payload.put("language", language);
    payload.put("command", command);
    formatPayload(connection, payload);
    connection.connect();
    return connection;
  }


  // A read-only {@code POST /api/v1/query} used to run inside the auto-commit transaction every handler inherits, so its
  // full scans were always sequential: a scan inside a transaction is, to keep isolation, and the parallel one needs none
  // (#8775). A query cannot write, so it has nothing to wrap, exactly like {@code GET /query}.
  private static final String SCAN = "EXPLAIN SELECT count(*) AS n FROM Scan8775 WHERE grp = 5";

  // Regression: #8775 a read-only POST /query ran inside an auto-commit transaction, so its scans were sequential
  @Test
  void postQueryPlansTheSameParallelScanAsGetQuery() throws Exception {
    testEachServer(serverIndex -> {
      final Database database = getServerDatabase(serverIndex, "graph");
      fill(database, "Scan8775");

      final String viaGet = explainOf(serverIndex, "GET");
      assertThat(viaGet).as("GET /query is the reference: it never had a transaction").contains("(parallel)");
      assertThat(explainOf(serverIndex, "POST")).contains("(parallel)");
    });
  }

  // Regression: #8775 a read-only POST /query ran inside an auto-commit transaction, so its scans were sequential
  @Test
  void postQueryInsideASessionTransactionStaysSequential() throws Exception {
    testEachServer(serverIndex -> {
      final Database database = getServerDatabase(serverIndex, "graph");
      fill(database, "Scan8775S");

      final HttpURLConnection begin = open(serverIndex, "POST", "/api/v1/begin/graph");
      begin.setDoOutput(true);
      begin.getOutputStream().close();
      assertThat(begin.getResponseCode()).isEqualTo(204);
      final String session = begin.getHeaderField("arcadedb-session-id");
      begin.disconnect();
      assertThat(session).isNotNull();

      try {
        final HttpURLConnection query = open(serverIndex, "POST", "/api/v1/query/graph");
        query.setRequestProperty("arcadedb-session-id", session);
        final JSONObject payload = new JSONObject();
        payload.put("language", "sql");
        payload.put("command", "EXPLAIN SELECT count(*) AS n FROM Scan8775S WHERE grp = 5");
        formatPayload(query, payload);
        final String explain = new JSONObject(readResponse(query)).getString("explain");
        query.disconnect();
        // the type in the plan: a plan that says nothing must not pass for a sequential one
        assertThat(explain).contains("Scan8775S").doesNotContain("(parallel)");
      } finally {
        final HttpURLConnection rollback = open(serverIndex, "POST", "/api/v1/rollback/graph");
        rollback.setRequestProperty("arcadedb-session-id", session);
        rollback.setDoOutput(true);
        rollback.getOutputStream().close();
        rollback.getResponseCode();
        rollback.disconnect();
      }
    });
  }

  // Regression: #8775 a read-only POST /query ran inside an auto-commit transaction, so its scans were sequential
  @Test
  void postQueryWithAnUnknownSessionIdIsStillRefused() throws Exception {
    testEachServer(serverIndex -> {
      final HttpURLConnection query = open(serverIndex, "POST", "/api/v1/query/graph");
      query.setRequestProperty("arcadedb-session-id", "AS-does-not-exist");
      final JSONObject payload = new JSONObject();
      payload.put("language", "sql");
      payload.put("command", "SELECT 1 AS n");
      formatPayload(query, payload);
      try {
        // NOT silently run outside the transaction its caller believes it is in (#7402)
        assertThat(query.getResponseCode()).isEqualTo(404);
      } finally {
        query.disconnect();
      }
    });
  }

  // Regression: #8775 a read-only POST /query ran inside an auto-commit transaction, so its scans were sequential
  @Test
  void queryCallingAFunctionThatWritesIsRefusedAndWritesNothing() throws Exception {
    testEachServer(serverIndex -> {
      final Database database = getServerDatabase(serverIndex, "graph");
      if (!database.getSchema().existsType("Fw8775"))
        database.getSchema().createDocumentType("Fw8775");
      executeCommand(serverIndex, "sql", "DEFINE FUNCTION fw8775.add \"INSERT INTO Fw8775 SET x = 1\" LANGUAGE sql");

      final HttpURLConnection post = open(serverIndex, "POST", "/api/v1/query/graph");
      final JSONObject payload = new JSONObject();
      payload.put("language", "sql");
      payload.put("command", "SELECT `fw8775.add`() AS r");
      formatPayload(post, payload);
      final int status = post.getResponseCode();
      post.disconnect();
      // THE SAME ANSWER AS WITH THE AUTO-COMMIT WRAPPER: DROPPING IT DOES NOT LET A READ WRITE
      assertThat(status).isGreaterThanOrEqualTo(400);
      assertThat(database.countType("Fw8775", false)).isZero();
    });
  }

  // A script is not a statement: nothing says before it runs what it will ask of the database, so the query that calls it holds it
  // to what the query does. Inside the transaction of a session a write of the script would be committed with it.
  @Test
  void queryCallingAScriptThatWritesIsRefusedInsideASessionTransaction() throws Exception {
    testEachServer(serverIndex -> {
      final Database database = getServerDatabase(serverIndex, "graph");
      if (!database.getSchema().existsType("FsScript"))
        database.getSchema().createDocumentType("FsScript");
      executeCommand(serverIndex, "sql",
          "DEFINE FUNCTION fsscript.add \"database.command('sql', 'INSERT INTO FsScript SET x = 1'); return 1;\" LANGUAGE js");
      executeCommand(serverIndex, "sql", "DEFINE FUNCTION fsscript.count \"return database.query('sql', "
          + "'SELECT count(*) AS c FROM FsScript').next().getProperty('c');\" LANGUAGE js");

      final HttpURLConnection begin = open(serverIndex, "POST", "/api/v1/begin/graph");
      begin.setDoOutput(true);
      begin.getOutputStream().close();
      assertThat(begin.getResponseCode()).isEqualTo(204);
      final String session = begin.getHeaderField("arcadedb-session-id");
      begin.disconnect();
      assertThat(session).isNotNull();

      try {
        final HttpURLConnection write = open(serverIndex, "POST", "/api/v1/query/graph");
        write.setRequestProperty("arcadedb-session-id", session);
        final JSONObject payload = new JSONObject();
        payload.put("language", "sql");
        payload.put("command", "SELECT `fsscript.add`() AS r");
        formatPayload(write, payload);
        assertThat(write.getResponseCode()).isGreaterThanOrEqualTo(400);
        assertThat(readError(write)).contains("only reads");
        write.disconnect();

        final HttpURLConnection read = open(serverIndex, "POST", "/api/v1/query/graph");
        read.setRequestProperty("arcadedb-session-id", session);
        final JSONObject readPayload = new JSONObject();
        readPayload.put("language", "sql");
        readPayload.put("command", "SELECT `fsscript.count`() AS r");
        formatPayload(read, readPayload);
        assertThat(read.getResponseCode()).isEqualTo(200);
        assertThat(new JSONObject(readResponse(read)).getJSONArray("result").length()).isEqualTo(1);
        read.disconnect();
      } finally {
        // Committed, so that a write the script got through would stay
        final HttpURLConnection commit = open(serverIndex, "POST", "/api/v1/commit/graph");
        commit.setRequestProperty("arcadedb-session-id", session);
        commit.setDoOutput(true);
        commit.getOutputStream().close();
        commit.getResponseCode();
        commit.disconnect();
      }
      assertThat(database.countType("FsScript", false)).isZero();
    });
  }

  private static void fill(final Database database, final String type) {
    if (database.getSchema().existsType(type))
      return;
    database.getSchema().createDocumentType(type, 8);
    database.transaction(() -> {
      for (int i = 0; i < 20_000; i++)
        database.newDocument(type).set("id", i, "grp", i % 100).save();
    });
  }

  private String explainOf(final int serverIndex, final String method) throws Exception {
    final HttpURLConnection connection;
    if (method.equals("GET")) {
      connection = open(serverIndex, "GET",
          "/api/v1/query/graph/sql/" + URLEncoder.encode(SCAN, StandardCharsets.UTF_8).replace("+", "%20"));
    } else {
      connection = open(serverIndex, "POST", "/api/v1/query/graph");
      final JSONObject payload = new JSONObject();
      payload.put("language", "sql");
      payload.put("command", SCAN);
      formatPayload(connection, payload);
    }
    try {
      return new JSONObject(readResponse(connection)).getString("explain");
    } finally {
      connection.disconnect();
    }
  }

  private HttpURLConnection open(final int serverIndex, final String method, final String path) throws Exception {
    final HttpURLConnection connection = (HttpURLConnection) new URL(getServerHttpUrl(serverIndex, path)).openConnection();
    connection.setRequestMethod(method);
    connection.setRequestProperty("Authorization",
        "Basic " + Base64.getEncoder().encodeToString(("root:" + DEFAULT_PASSWORD_FOR_TESTS).getBytes()));
    return connection;
  }

  // Regression: #14679
  // The read-only query routes ran a SQL statement that calls a JavaScript library function, and kept what its body
  // wrote. The body is not a statement, so nothing tells before it runs what it does: it runs with the limits of the query that
  // calls it, where a write is refused. A function that only reads still answers, and {@code /command} is not limited.
  @Nested
  class JavaScriptFunction {
    private static final String DATABASE_NAME = "graph";
    private static final String CALL          = "SELECT `js14679.add`() AS r";

    // Regression: #14679 POST and GET /query ran a JavaScript function that writes, and the write was kept
    @Test
    void queryRoutesRefuseAJavaScriptFunctionThatWritesAndWriteNothing() throws Exception {
      testEachServer(serverIndex -> {
        final Database database = defineFunctions(serverIndex);
        final long before = database.countType("Fw14679", false);

        // The call itself, the call from a SQL function, and the call from a text that is parsed while the statement runs
        for (final String command : new String[] { CALL, "SELECT `sql14679.viaJs`() AS r", "SELECT eval('`js14679.add`() = 1') AS v" }) {
          final HttpURLConnection post = open(serverIndex, "POST", "/api/v1/query/" + DATABASE_NAME);
          formatPayload(post, new JSONObject().put("language", "sql").put("command", command));
          try {
            assertThat(post.getResponseCode()).as(command).isEqualTo(400);
            assertThat(readError(post)).as(command).contains("only reads");
          } finally {
            post.disconnect();
          }

          final HttpURLConnection get = open(serverIndex, "GET", "/api/v1/query/" + DATABASE_NAME + "/sql/" + encode(command));
          try {
            assertThat(get.getResponseCode()).as(command).isEqualTo(400);
            assertThat(readError(get)).as(command).contains("only reads");
          } finally {
            get.disconnect();
          }
        }

        final HttpURLConnection cypher = open(serverIndex, "POST", "/api/v1/query/" + DATABASE_NAME);
        formatPayload(cypher, new JSONObject().put("language", "cypher").put("command", "RETURN `js14679.add`() AS r"));
        try {
          assertThat(cypher.getResponseCode()).isEqualTo(400);
          assertThat(readError(cypher)).contains("idempotent");
        } finally {
          cypher.disconnect();
        }

        assertThat(database.countType("Fw14679", false)).isEqualTo(before);

        // The same call through /command runs and writes
        final HttpURLConnection command = open(serverIndex, "POST", "/api/v1/command/" + DATABASE_NAME);
        formatPayload(command, new JSONObject().put("language", "sql").put("command", CALL));
        try {
          assertThat(command.getResponseCode()).isEqualTo(200);
        } finally {
          command.disconnect();
        }
        assertThat(database.countType("Fw14679", false)).isEqualTo(before + 1);
      });
    }

    // Regression: #14679 the refusal is of the write, not of the language: a function that only reads is still a query
    @Test
    void queryRoutesStillAnswerAJavaScriptFunctionThatOnlyReads() throws Exception {
      testEachServer(serverIndex -> {
        defineFunctions(serverIndex);
        final String command = "SELECT `js14679.twice`(21) AS r";

        final HttpURLConnection post = open(serverIndex, "POST", "/api/v1/query/" + DATABASE_NAME);
        formatPayload(post, new JSONObject().put("language", "sql").put("command", command));
        try {
          assertThat(post.getResponseCode()).isEqualTo(200);
          assertThat(new JSONObject(readResponse(post)).getJSONArray("result").getJSONObject(0).getInt("r")).isEqualTo(42);
        } finally {
          post.disconnect();
        }

        final HttpURLConnection get = open(serverIndex, "GET", "/api/v1/query/" + DATABASE_NAME + "/sql/" + encode(command));
        try {
          assertThat(get.getResponseCode()).isEqualTo(200);
          assertThat(new JSONObject(readResponse(get)).getJSONArray("result").getJSONObject(0).getInt("r")).isEqualTo(42);
        } finally {
          get.disconnect();
        }
      });
    }

    private Database defineFunctions(final int serverIndex) {
      final Database database = getServerDatabase(serverIndex, DATABASE_NAME);
      if (!database.getSchema().existsType("Fw14679"))
        database.getSchema().createDocumentType("Fw14679");
      if (!database.getSchema().hasFunctionLibrary("js14679")) {
        database.command("sql",
            "DEFINE FUNCTION js14679.add \"database.command('sql', 'INSERT INTO Fw14679 SET x = 1'); return 1;\" LANGUAGE js");
        database.command("sql", "DEFINE FUNCTION js14679.twice \"return n * 2;\" PARAMETERS [n] LANGUAGE js");
        database.command("sql", "DEFINE FUNCTION sql14679.viaJs \"SELECT `js14679.add`() AS r\" LANGUAGE sql");
      }
      return database;
    }

    private static String encode(final String command) {
      return URLEncoder.encode(command, StandardCharsets.UTF_8).replace("+", "%20");
    }

    private HttpURLConnection open(final int serverIndex, final String method, final String path) throws Exception {
      final HttpURLConnection connection = (HttpURLConnection) new URI(getServerHttpUrl(serverIndex, path)).toURL().openConnection();
      connection.setRequestMethod(method);
      connection.setRequestProperty("Authorization",
          "Basic " + Base64.getEncoder().encodeToString(("root:" + DEFAULT_PASSWORD_FOR_TESTS).getBytes()));
      return connection;
    }
  }

  // Regression: #14680
  // {@code POST /api/v1/query} with {@code "awaitResponse": false} ran the statement through the asynchronous command
  // path, which skipped the read-only check: writes and DDL answered 202 and ran. The query route now refuses the flag.
  @Nested
  class AwaitResponseFalse {
    @Test
    void queryRefusesAwaitResponseFalseAndRunsNothing() throws Exception {
      testEachServer(serverIndex -> {
        final Database database = getServerDatabase(serverIndex, "graph");
        if (!database.getSchema().existsType("Victim14680"))
          database.getSchema().createDocumentType("Victim14680");

        assertThat(postQuery(serverIndex, "sql", "INSERT INTO Victim14680 SET x = 1")).isEqualTo(400);
        assertThat(postQuery(serverIndex, "sql", "CREATE DOCUMENT TYPE Sneak14680")).isEqualTo(400);
        assertThat(postQuery(serverIndex, "cypher", "CREATE (:CyNode14680 {x: 2})")).isEqualTo(400);
        assertThat(postQuery(serverIndex, "sql", "DROP TYPE Victim14680 UNSAFE")).isEqualTo(400);
        // A read is refused too: nobody receives the rows of an asynchronous query
        assertThat(postQuery(serverIndex, "sql", "SELECT 1 AS n")).isEqualTo(400);

        // Refused before anything was handed to the asynchronous executor, so there is nothing to wait for
        database.async().waitCompletion();
        assertThat(database.getSchema().existsType("Victim14680")).isTrue();
        assertThat(database.countType("Victim14680", false)).isZero();
        assertThat(database.getSchema().existsType("Sneak14680")).isFalse();
        assertThat(database.getSchema().existsType("CyNode14680")).isFalse();
      });
    }

    private int postQuery(final int serverIndex, final String language, final String command) throws Exception {
      final HttpURLConnection connection = (HttpURLConnection) new URL(getServerHttpUrl(serverIndex, "/api/v1/query/graph")).openConnection();
      connection.setRequestMethod("POST");
      connection.setRequestProperty("Authorization",
          "Basic " + Base64.getEncoder().encodeToString(("root:" + DEFAULT_PASSWORD_FOR_TESTS).getBytes()));
      formatPayload(connection, new JSONObject().put("language", language).put("command", command).put("awaitResponse", false));
      try {
        return connection.getResponseCode();
      } finally {
        connection.disconnect();
      }
    }
  }
}
