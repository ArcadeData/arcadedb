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

import com.arcadedb.database.Database;
import com.arcadedb.exception.CommandSQLParsingException;
import com.arcadedb.exception.CommandSemanticException;
import com.arcadedb.exception.GraphBatchInProgressException;
import com.arcadedb.exception.InvalidArgumentException;
import com.arcadedb.exception.TypeMismatchException;
import com.arcadedb.exception.ValidationException;
import com.arcadedb.graph.GraphBatch;
import com.arcadedb.serializer.json.JSONObject;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.io.InputStream;
import java.io.OutputStream;
import java.io.OutputStreamWriter;
import java.io.PrintWriter;
import java.net.HttpURLConnection;
import java.net.URI;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.util.Base64;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Over the wire, a caller's mistake answers a 4xx with its message, never a 500 with a stack trace in the server log.
 * <p>
 * Each nested class keeps its own server fixture.
 */
class HttpCallerMistakeStatusIT {
  // Regression: #11893
  // Issue #11893, over the wire: a SQL script that makes a mistake in its own values or order - a SLEEP on a non-number, an unknown
  // CONSOLE level, a LOCK after a modification or twice, a comparison between two rows, a COMMIT with no transaction open, a BEGIN
  // past the nesting limit - must answer 400 with the message, not 500 with a stack trace in the server log.
  // <p>
  // The engine half is {@code SqlScriptControlFlowTest.ScriptUserErrors}; this pins the HTTP half, which classifies the exception in a ladder of
  // its own in {@code AbstractServerHttpHandler}.
  @Nested
  class ScriptUserErrors extends BaseGraphServerTest {
    @Test
    void aSleepOnANonNumberReturns400() throws Exception {
      testEachServer(serverIndex -> {
        final JSONObject json = executeScript(serverIndex, "SLEEP \"a\";", 400);
        assertThat(json.getString("exception")).isEqualTo(TypeMismatchException.class.getName());
        assertThat(json.getString("detail")).contains("Invalid value for SLEEP");
      });
    }

    @Test
    void anUnknownConsoleLevelReturns400() throws Exception {
      testEachServer(serverIndex -> {
        final JSONObject json = executeScript(serverIndex, "CONSOLE.nope \"x\";", 400);
        assertThat(json.getString("exception")).isEqualTo(CommandSQLParsingException.class.getName());
        assertThat(json.getString("detail")).contains("Unsupported CONSOLE level 'nope'");
      });
    }

    @Test
    void aLockAfterAModificationReturns400() throws Exception {
      testEachServer(serverIndex -> {
        createType(serverIndex);
        final JSONObject json = executeScript(serverIndex, "INSERT INTO S11893 SET k = 2; LOCK TYPE S11893;", 400);
        assertThat(json.getString("exception")).isEqualTo(CommandSemanticException.class.getName());
        assertThat(json.getString("detail")).contains("Explicit lock must be acquired before any modification");
      });
    }

    @Test
    void aSecondLockReturns400() throws Exception {
      testEachServer(serverIndex -> {
        createType(serverIndex);
        final JSONObject json = executeScript(serverIndex, "LOCK TYPE S11893; LOCK TYPE S11893;", 400);
        assertThat(json.getString("exception")).isEqualTo(CommandSemanticException.class.getName());
        assertThat(json.getString("detail")).contains("Explicit lock already acquired");
      });
    }

    @Test
    void aComparisonBetweenTwoRowsReturns400() throws Exception {
      testEachServer(serverIndex -> {
        createType(serverIndex);
        final JSONObject json = executeScript(serverIndex,
            "LET $x = SELECT FROM S11893 LIMIT 1; IF ($x[0] < $x[0]) { RETURN 1; }", 400);
        assertThat(json.getString("exception")).isEqualTo(TypeMismatchException.class.getName());
        assertThat(json.getString("detail")).contains("Cannot compare a record with a record using '<'");
      });
    }

    @Test
    void aCommitInALoopWithNoTransactionLeftReturns400() throws Exception {
      testEachServer(serverIndex -> {
        // the request's own transaction is not the script's to end: the first COMMIT is refused (issue #14961)
        final JSONObject json = executeScript(serverIndex, "LET $i = 0; WHILE ($i < 2) { LET $i = $i + 1; COMMIT; }", 400);
        assertThat(json.getString("exception")).isEqualTo(CommandSQLParsingException.class.getName());
        assertThat(json.getString("detail")).contains("Found COMMIT statement without a BEGIN");
      });
    }

    /**
     * Issue #14961: a COMMIT with no BEGIN of its own in an IF body committed the request's transaction, so the statement before it
     * stayed stored when a later one failed. It is refused, and the request stores nothing.
     */
    @Test
    void aNestedCommitDoesNotCommitTheRequestsTransaction() throws Exception {
      testEachServer(serverIndex -> {
        executeScript(serverIndex, "CREATE DOCUMENT TYPE N14961 IF NOT EXISTS; CREATE PROPERTY N14961.a IF NOT EXISTS INTEGER (MAX 10);",
            200);
        final JSONObject json = executeScript(serverIndex,
            "INSERT INTO N14961 SET n = 3; IF (1 = 1) { COMMIT; } INSERT INTO N14961 SET n = 99, a = 99;", 400);
        assertThat(json.getString("exception")).isEqualTo(CommandSQLParsingException.class.getName());
        assertThat(json.getString("detail")).contains("Found COMMIT statement without a BEGIN");

        // count(@rid) scans, where count(*) answers the cached bucket counter
        final JSONObject count = executeScript(serverIndex, "SELECT count(@rid) AS c FROM N14961;", 200);
        assertThat(count.getJSONArray("result").getJSONObject(0).getLong("c")).isZero();
      });
    }

    @Test
    void aBeginPastTheNestingLimitReturns400() throws Exception {
      testEachServer(serverIndex -> {
        final JSONObject json = executeScript(serverIndex, "LET $i = 0; WHILE ($i < 5) { LET $i = $i + 1; BEGIN; }", 400);
        assertThat(json.getString("exception")).isEqualTo(CommandSemanticException.class.getName());
        assertThat(json.getString("detail")).contains("nested transactions");
      });
    }

    /** The counter-case: a script that makes none of these mistakes still answers 200, so the 400s are the engine's verdict. */
    @Test
    void aWellFormedScriptStillReturns200() throws Exception {
      testEachServer(serverIndex -> {
        createType(serverIndex);
        executeScript(serverIndex, "LET $x = 1; SLEEP $x; CONSOLE.log \"x\"; LOCK TYPE S11893; INSERT INTO S11893 SET k = 3; RETURN 1;",
            200);
      });
    }

    private void createType(final int serverIndex) throws Exception {
      executeScript(serverIndex, "CREATE DOCUMENT TYPE S11893 IF NOT EXISTS; INSERT INTO S11893 SET k = 1;", 200);
    }

    private JSONObject executeScript(final int serverIndex, final String script, final int expectedStatus) throws Exception {
      final HttpURLConnection connection = (HttpURLConnection) new URL(
          "http://127.0.0.1:" + getServerHttpPort(serverIndex) + "/api/v1/command/graph").openConnection();
      connection.setRequestMethod("POST");
      connection.setRequestProperty("Authorization",
          "Basic " + Base64.getEncoder().encodeToString(("root:" + BaseGraphServerTest.DEFAULT_PASSWORD_FOR_TESTS).getBytes()));
      connection.setDoOutput(true);
      try {
        final JSONObject payload = new JSONObject().put("language", "sqlscript").put("command", script);
        try (final PrintWriter pw = new PrintWriter(new OutputStreamWriter(connection.getOutputStream()))) {
          pw.write(payload.toString());
        }

        final int statusCode = connection.getResponseCode();
        final String response = statusCode < 400 ? readResponse(connection) : readError(connection);

        assertThat(statusCode).as("expected %d, got %d (body=%s)", expectedStatus, statusCode, response).isEqualTo(expectedStatus);

        return new JSONObject(response);
      } finally {
        connection.disconnect();
      }
    }
  }

  // Regression: #12809
  // Issue #12809, over the wire: a property attribute, an index definition, a script statement or a procedure argument the statement
  // alone decides is wrong answers 400 with its message, and so does a constraint the stored records violate, never 500 with a
  // stack trace in the server log. The engine half is {@code SqlCallerMistakesTest}; this pins the status each type is
  // answered with by {@code AbstractServerHttpHandler}.
  @Nested
  class StatementMistakes extends BaseGraphServerTest {
    @Test
    void propertyAttributeMistakesReturn400() throws Exception {
      testEachServer(serverIndex -> {
        createType(serverIndex);
        assertAnswer(serverIndex, "sql", "ALTER PROPERTY Q12809.k MANDATORY 'x'", 400, InvalidArgumentException.class,
            "MANDATORY takes true or false, not `x`");
        assertAnswer(serverIndex, "sql", "ALTER PROPERTY Q12809.k MIN 1.5", 400, InvalidArgumentException.class,
            "The MIN '1.5' of property 'Q12809.k' cannot be read as INTEGER");
        assertAnswer(serverIndex, "sql", "ALTER PROPERTY Q12809.k REGEXP '[a-z]+'", 400, InvalidArgumentException.class,
            "matches no text a value of INTEGER can be written as");
        assertAnswer(serverIndex, "sql", "CREATE PROPERTY Q12809.p1 STRING (custom 'x')", 400, CommandSQLParsingException.class,
            "Invalid attribute definition: 'custom'");
        final JSONObject single = assertAnswer(serverIndex, "sql", "CREATE PROPERTY Q12809.p4 BYTE (mandatory -1)", 400,
            InvalidArgumentException.class, "MANDATORY takes true or false, not `-1`");
        assertThat(single.getString("detail")).isEqualTo("MANDATORY takes true or false, not `-1`");
      });
    }

    @Test
    void aValueThatNeedsARecordReturns400() throws Exception {
      testEachServer(serverIndex -> {
        createType(serverIndex);
        assertAnswer(serverIndex, "sql", "ALTER PROPERTY Q12809.k mandatory @rid", 400, CommandSemanticException.class,
            "the value must be a constant");
        assertAnswer(serverIndex, "sql", "ALTER PROPERTY Q12809.k max @rid", 400, CommandSemanticException.class,
            "the value must be a constant");
        assertAnswer(serverIndex, "sql", "ALTER TYPE Q12809 CUSTOM x = @rid", 400, CommandSemanticException.class,
            "the value must be a constant");
      });
    }

    @Test
    void indexDefinitionMistakesReturn400() throws Exception {
      testEachServer(serverIndex -> {
        createType(serverIndex);
        assertAnswer(serverIndex, "sql", "CREATE INDEX ON Q12809 (m BY KEY) COLUMNAR", 400, IllegalArgumentException.class,
            "A COLUMNAR index does not support BY KEY or BY VALUE");
        assertAnswer(serverIndex, "sql", "CREATE INDEX ON Q12809 (s, k) COLUMNAR", 400, IllegalArgumentException.class,
            "A COLUMNAR index is defined on exactly one property");
        assertAnswer(serverIndex, "sql", "CREATE INDEX ON Q12809 (k) FULL_TEXT", 400, IllegalArgumentException.class,
            "Full text index can only be defined on STRING properties, found: INTEGER");
        assertAnswer(serverIndex, "sql", "CREATE INDEX ON Q12809 (k) GEOSPATIAL", 400, IllegalArgumentException.class,
            "Geospatial index can only be defined on STRING properties, found: INTEGER");
      });
    }

    @Test
    void scriptAndSettingMistakesReturn400() throws Exception {
      testEachServer(serverIndex -> {
        createType(serverIndex);
        assertAnswer(serverIndex, "sqlscript", "BEGIN; INSERT INTO Q12809 SET k = 1; COMMIT RETRY 0;", 400,
            CommandSQLParsingException.class, "Invalid retry number 0");
        assertAnswer(serverIndex, "sql", "ALTER DATABASE `arcadedb.dateFormat` null", 400, IllegalArgumentException.class,
            "arcadedb.dateFormat");
      });
    }

    @Test
    void procedureArgumentMistakesReturn400() throws Exception {
      testEachServer(serverIndex -> {
        createType(serverIndex);
        assertAnswer(serverIndex, "opencypher", "CALL db.index.fulltext.queryNodes('Q12809[s]', 'abc')", 400,
            InvalidArgumentException.class, "Index 'Q12809[s]' is not a full-text index");
        assertAnswer(serverIndex, "opencypher", "CALL db.index.fulltext.queryNodes(null, 'x')", 400, InvalidArgumentException.class,
            "db.index.fulltext.queryNodes(): indexName cannot be null");
        assertAnswer(serverIndex, "opencypher", "CALL db.index.vector.queryNodes(null, 3, [1.0])", 400,
            InvalidArgumentException.class, "db.index.vector.queryNodes(): indexName cannot be null");
      });
    }

    @Test
    void aConstraintTheRecordsViolateReturns400WithItsKind() throws Exception {
      testEachServer(serverIndex -> {
        createType(serverIndex);
        // the SQL spellings answered so already (issue #12436); the openCypher type constraint answered 500
        assertThat(assertAnswer(serverIndex, "sql", "CREATE PROPERTY Q12809.p2 BOOLEAN (MANDATORY true)", 400, ValidationException.class,
            "Cannot create property 'Q12809.p2': record #").getString("error")).isEqualTo("Constraint violated (MANDATORY)");
        assertThat(assertAnswer(serverIndex, "sql", "ALTER PROPERTY Q12809.s notnull true", 400, ValidationException.class,
            "Cannot set NOTNULL: record #").getString("error")).isEqualTo("Constraint violated (NOT_NULL)");
        execute(serverIndex, "sql", "UPDATE Q12809 SET loose = 'x' WHERE k = 1", 200);
        assertThat(assertAnswer(serverIndex, "opencypher", "CREATE CONSTRAINT q12809_loose_int FOR (n:Q12809) REQUIRE n.loose IS :: INTEGER",
            400, ValidationException.class, "Cannot require Q12809.loose IS :: INTEGER: record #").getString("error")).isEqualTo(
            "Constraint violated (TYPE)");
      });
    }

    private void createType(final int serverIndex) throws Exception {
      for (final String statement : new String[] { "CREATE VERTEX TYPE Q12809 IF NOT EXISTS", "CREATE PROPERTY Q12809.k IF NOT EXISTS INTEGER",
          "CREATE PROPERTY Q12809.s IF NOT EXISTS STRING", "CREATE PROPERTY Q12809.m IF NOT EXISTS MAP",
          "CREATE INDEX IF NOT EXISTS ON Q12809 (s) NOTUNIQUE", "DELETE FROM Q12809", "INSERT INTO Q12809 SET k = 1, s = 'a'",
          "INSERT INTO Q12809 SET k = 2, s = null" })
        execute(serverIndex, "sql", statement, 200);
    }

    private JSONObject assertAnswer(final int serverIndex, final String language, final String command, final int expectedStatus,
        final Class<? extends Throwable> expectedException, final String expectedDetail) throws Exception {
      final JSONObject json = execute(serverIndex, language, command, expectedStatus);
      assertThat(json.getString("exception")).as(command).isEqualTo(expectedException.getName());
      assertThat(json.getString("detail")).as(command).contains(expectedDetail);
      return json;
    }

    private JSONObject execute(final int serverIndex, final String language, final String command, final int expectedStatus)
        throws Exception {
      final HttpURLConnection connection = (HttpURLConnection) new URL(getServerHttpUrl(serverIndex, "/api/v1/command/graph"))
          .openConnection();
      connection.setRequestMethod("POST");
      connection.setRequestProperty("Authorization",
          "Basic " + Base64.getEncoder().encodeToString(("root:" + BaseGraphServerTest.DEFAULT_PASSWORD_FOR_TESTS).getBytes()));
      connection.setDoOutput(true);
      try {
        final JSONObject payload = new JSONObject().put("language", language).put("command", command);
        try (final PrintWriter pw = new PrintWriter(new OutputStreamWriter(connection.getOutputStream()))) {
          pw.write(payload.toString());
        }

        final int statusCode = connection.getResponseCode();
        final String response = statusCode < 400 ? readResponse(connection) : readError(connection);

        assertThat(statusCode).as("%s: expected %d, got %d (body=%s)", command, expectedStatus, statusCode, response)
            .isEqualTo(expectedStatus);

        return new JSONObject(response);
      } finally {
        connection.disconnect();
      }
    }
  }

  // Regression: #12871
  // Over {@code POST /api/v1/command/graph}, a property write on an edge of a {@code LIGHTWEIGHT} type is a caller mistake
  // and answers 400 on every path, as openCypher {@code CREATE (a)-[:K {x: 1}]->(b)} already did, where SQL {@code CREATE EDGE ...
  // SET/CONTENT}, SQL {@code UPDATE} and openCypher {@code SET} answered 500. An empty {@code CONTENT {}} describes no property and
  // creates the edge.
  @Nested
  class LightweightEdgeProperties extends BaseGraphServerTest {
    private static final String FROM_TO = " from (select from P12871 where k = 1) to (select from P12871 where k = 2)";

    @Test
    void anEmptyContentCreatesTheEdge() throws Exception {
      testEachServer(serverIndex -> {
        prepare(serverIndex);
        post(serverIndex, "sql", "create edge K12871" + FROM_TO + " content {}", null, 200);
        post(serverIndex, "sql", "create edge K12871" + FROM_TO + " content :props",
            new JSONObject().put("props", new JSONObject()), 200);
        assertThat(post(serverIndex, "sql", "select count() as c from K12871", null, 200).getJSONArray("result").getJSONObject(0)
            .getLong("c")).isEqualTo(2L);
      });
    }

    @Test
    void aCreateEdgeContentWithAPropertyAnswers400() throws Exception {
      testEachServer(serverIndex -> {
        prepare(serverIndex);
        assertRefused(post(serverIndex, "sql", "create edge K12871" + FROM_TO + " content {\"x\": 1}", null, 400));
      });
    }

    @Test
    void aCreateEdgeSetAnswers400() throws Exception {
      testEachServer(serverIndex -> {
        prepare(serverIndex);
        assertRefused(post(serverIndex, "sql", "create edge K12871" + FROM_TO + " set x = 1", null, 400));
      });
    }

    @Test
    void anUpdateSetAnswers400() throws Exception {
      testEachServer(serverIndex -> {
        prepareWithEdge(serverIndex);
        assertRefused(post(serverIndex, "sql", "update K12871 set x = 1", null, 400));
      });
    }

    @Test
    void aCypherSetPropertyAnswers400() throws Exception {
      testEachServer(serverIndex -> {
        prepareWithEdge(serverIndex);
        assertRefused(post(serverIndex, "opencypher", "MATCH (:P12871 {k: 1})-[r:K12871]->() SET r.x = 5", null, 400));
      });
    }

    @Test
    void aCypherSetMergeMapAnswers400() throws Exception {
      testEachServer(serverIndex -> {
        prepareWithEdge(serverIndex);
        assertRefused(post(serverIndex, "opencypher", "MATCH (:P12871 {k: 1})-[r:K12871]->() SET r += {y: 1}", null, 400));
      });
    }

    @Test
    void aCypherSetReplaceMapAnswers400() throws Exception {
      testEachServer(serverIndex -> {
        prepareWithEdge(serverIndex);
        assertRefused(post(serverIndex, "opencypher", "MATCH (:P12871 {k: 1})-[r:K12871]->() SET r = {y: 1}", null, 400));
      });
    }

    private static void assertRefused(final JSONObject body) {
      assertThat(body.getString("exception")).isEqualTo(IllegalArgumentException.class.getName());
      assertThat(body.getString("detail")).contains("Edge type 'K12871' is declared LIGHTWEIGHT, so its edges cannot have properties");
    }

    private void prepare(final int serverIndex) throws Exception {
      post(serverIndex, "sql", "create vertex type P12871", null, 200);
      post(serverIndex, "sql", "create edge type K12871 lightweight", null, 200);
      post(serverIndex, "sql", "create vertex P12871 set k = 1", null, 200);
      post(serverIndex, "sql", "create vertex P12871 set k = 2", null, 200);
    }

    private void prepareWithEdge(final int serverIndex) throws Exception {
      prepare(serverIndex);
      post(serverIndex, "sql", "create edge K12871" + FROM_TO, null, 200);
    }

    /**
     * Posts the command to {@code /api/v1/command/graph} on {@code serverIndex}, asserts the HTTP status and returns the parsed body:
     * the response stream below 400, the error stream from 400 on.
     */
    private JSONObject post(final int serverIndex, final String language, final String command, final JSONObject params,
        final int expectedStatus) throws Exception {
      final JSONObject payload = new JSONObject().put("language", language).put("command", command);
      if (params != null)
        payload.put("params", params);

      final HttpURLConnection connection = (HttpURLConnection) new URL(getServerHttpUrl(serverIndex, "/api/v1/command/graph"))
          .openConnection();
      connection.setRequestMethod("POST");
      connection.setRequestProperty("Authorization",
          "Basic " + Base64.getEncoder().encodeToString(("root:" + BaseGraphServerTest.DEFAULT_PASSWORD_FOR_TESTS).getBytes()));
      connection.setDoOutput(true);
      try {
        try (final PrintWriter pw = new PrintWriter(new OutputStreamWriter(connection.getOutputStream()))) {
          pw.write(payload.toString());
        }
        final int statusCode = connection.getResponseCode();
        final String response;
        try (final InputStream in = statusCode < 400 ? connection.getInputStream() : connection.getErrorStream()) {
          response = in != null ? new String(in.readAllBytes(), StandardCharsets.UTF_8) : "{}";
        }
        assertThat(statusCode).as("%s answered %d, expected %d (body=%s)", payload, statusCode, expectedStatus, response)
            .isEqualTo(expectedStatus);
        return new JSONObject(response);
      } finally {
        connection.disconnect();
      }
    }
  }

  // Regression: #11907
  // A {@code POST /api/v1/batch} load refused because another GraphBatch is open on the same database answered
  // 500 "Internal error" and was logged with a stack trace. Nothing of it runs and the same load succeeds once the other one is
  // closed, so it is a 409 conflict, as a backup or a restore refused by another one in progress is. Both encodings of the answer
  // are pinned: the buffered one, and the streamed one a caller negotiates with {@code Accept: application/x-ndjson}, whose
  // refusal comes before the first line is written and so keeps its real status.
  @Nested
  class BatchInProgressConflict extends BaseGraphServerTest {
    private static final String REFUSAL_LABEL = "A GraphBatch load is already in progress on this database";
    private static final String LOAD          = "{\"@type\":\"vertex\",\"@class\":\"Issue11907V\",\"k\":\"a\"}\n";

    @Override
    protected int getServerCount() {
      return 1;
    }

    @Test
    void aLoadRefusedForAnotherBatchInProgressIsAConflictAndLoadsOnceItIsClosed() throws Exception {
      final Database database = getServerDatabase(0, getDatabaseName());
      database.getSchema().getOrCreateVertexType("Issue11907V");

      try (final GraphBatch holder = database.batch().build()) {
        assertThat(holder).isNotNull();

        final JSONObject refusal = new JSONObject(post(409, null, LOAD));
        assertThat(refusal.getString("error")).isEqualTo(REFUSAL_LABEL);
        assertThat(refusal.getString("exception")).isEqualTo(GraphBatchInProgressException.class.getName());
        assertThat(database.countType("Issue11907V", false)).isZero();
      }

      assertThat(new JSONObject(post(200, null, LOAD)).getLong("verticesCreated")).isEqualTo(1);
      assertThat(database.countType("Issue11907V", false)).isEqualTo(1);
    }

    @Test
    void aStreamedLoadRefusedForAnotherBatchInProgressIsTheSameConflictAndLoadsOnceItIsClosed() throws Exception {
      final Database database = getServerDatabase(0, getDatabaseName());
      database.getSchema().getOrCreateVertexType("Issue11907V");

      try (final GraphBatch holder = database.batch().build()) {
        assertThat(holder).isNotNull();

        // Nothing of the answer is written when the batch is refused, so the status line is still the load's to choose
        final JSONObject refusal = new JSONObject(post(409, "application/x-ndjson", LOAD));
        assertThat(refusal.getString("error")).isEqualTo(REFUSAL_LABEL);
        assertThat(refusal.getString("exception")).isEqualTo(GraphBatchInProgressException.class.getName());
        assertThat(database.countType("Issue11907V", false)).isZero();
      }

      final String streamed = post(200, "application/x-ndjson", LOAD).strip();
      final String terminal = streamed.substring(streamed.lastIndexOf('\n') + 1);
      assertThat(new JSONObject(terminal).getJSONObject("summary").getLong("verticesCreated")).isEqualTo(1);
      assertThat(database.countType("Issue11907V", false)).isEqualTo(1);
    }

    private String post(final int expectedStatus, final String accept, final String body) throws Exception {
      final HttpURLConnection conn = (HttpURLConnection) URI.create(getServerHttpUrl("/api/v1/batch/" + getDatabaseName()))
          .toURL().openConnection();
      try {
        conn.setRequestMethod("POST");
        conn.setRequestProperty("Authorization",
            "Basic " + Base64.getEncoder().encodeToString(("root:" + DEFAULT_PASSWORD_FOR_TESTS).getBytes(StandardCharsets.UTF_8)));
        conn.setRequestProperty("Content-Type", "application/x-ndjson");
        if (accept != null)
          conn.setRequestProperty("Accept", accept);
        conn.setDoOutput(true);

        final byte[] data = body.getBytes(StandardCharsets.UTF_8);
        conn.setFixedLengthStreamingMode(data.length);
        try (final OutputStream out = conn.getOutputStream()) {
          out.write(data);
        }

        final int status = conn.getResponseCode();
        final InputStream in = status < 400 ? conn.getInputStream() : conn.getErrorStream();
        final String response = new String(in.readAllBytes(), StandardCharsets.UTF_8);
        assertThat(status).as("response: %s", response).isEqualTo(expectedStatus);
        return response;
      } finally {
        conn.disconnect();
      }
    }
  }
}
