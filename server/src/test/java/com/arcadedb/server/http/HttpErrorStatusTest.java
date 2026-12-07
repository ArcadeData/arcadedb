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
import com.arcadedb.exception.CommandParsingException;
import com.arcadedb.exception.CommandSQLParsingException;
import com.arcadedb.exception.CommandSemanticException;
import com.arcadedb.exception.DeletedEntityException;
import com.arcadedb.exception.ExternalResourceException;
import com.arcadedb.exception.InvalidArgumentException;
import com.arcadedb.exception.ObjectInUseException;
import com.arcadedb.exception.QueryNotIdempotentException;
import com.arcadedb.exception.SchemaException;
import com.arcadedb.exception.TypeMismatchException;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.BaseGraphServerTest;
import com.arcadedb.server.ServerControlPlane;
import com.arcadedb.server.StaticBaseServerTest;
import com.arcadedb.utility.FileUtils;
import org.assertj.core.api.AbstractStringAssert;
import org.junit.jupiter.api.BeforeEach;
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
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The HTTP status and message a failed command or query answers with: a caller's mistake is a 4xx, and a failure is
 * classified by what actually failed.
 */
class HttpErrorStatusTest {
  // Regression: #11211 a Cypher type error answered 500 instead of 400
  /**
   * Issue #11211 over HTTP, the surface it was reported from: {@code r.weight} on a variable-length relationship answered
   * 500 "Cannot execute command" from both the command and the query endpoint. It is the caller's error, refused before
   * the query runs as Neo4j refuses it; and a type error met only while the rows are serialized is the caller's too.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class CypherTypeError extends BaseGraphServerTest {

    @Test
    void propertyAccessOnAVariableLengthRelationshipIsAClientError() throws Exception {
      testEachServer(serverIndex -> {
        executeCommand(serverIndex, "opencypher", "CREATE (:N11211 {id: 1})-[:R11211 {weight: 7}]->(:N11211 {id: 2})");

        for (final String endpoint : new String[] { "command", "query" }) {
          final JSONObject error = post(serverIndex, endpoint, 400,
              "MATCH (n:N11211)<-[r:R11211*1..3]-(m:N11211) RETURN r.weight AS w");
          assertThat(error.getString("exception")).as(endpoint).isEqualTo(CommandSemanticException.class.getName());
          assertThat(error.getString("detail")).as(endpoint).contains("List<Relationship>");
        }

        // the control: the relationship list itself, and a fixed-length relationship's property, still answer 200
        post(serverIndex, "query", 200, "MATCH (n:N11211)<-[r:R11211*1..3]-(m:N11211) RETURN size(r) AS s");
        post(serverIndex, "query", 200, "MATCH (n:N11211)<-[r:R11211]-(m:N11211) RETURN r.weight AS w");
      });
    }

    @Test
    void aTypeErrorMetWhileTheRowsAreSerializedIsAClientError() throws Exception {
      testEachServer(serverIndex -> {
        for (final String endpoint : new String[] { "command", "query" }) {
          final JSONObject error = post(serverIndex, endpoint, 400, "UNWIND [[1, 2]] AS l RETURN l.x AS v");
          assertThat(error.getString("exception")).as(endpoint).isEqualTo(TypeMismatchException.class.getName());
          assertThat(error.getString("detail")).as(endpoint).contains("TypeError: Cannot access property 'x'");
          assertThat(error.getString("error")).as(endpoint).isEqualTo("Cannot execute command");
        }
      });
    }

    /** Posts a Cypher statement to an endpoint, asserts the HTTP status, and returns the parsed body. */
    private JSONObject post(final int serverIndex, final String endpoint, final int expectedStatus, final String command)
        throws Exception {
      final HttpURLConnection connection = (HttpURLConnection) new URL(
          getServerHttpUrl(serverIndex, "/api/v1/" + endpoint + "/graph")).openConnection();
      connection.setRequestMethod("POST");
      connection.setRequestProperty("Authorization",
          "Basic " + Base64.getEncoder().encodeToString(("root:" + DEFAULT_PASSWORD_FOR_TESTS).getBytes()));

      final JSONObject payload = new JSONObject();
      payload.put("language", "opencypher");
      payload.put("command", command);
      formatPayload(connection, payload);
      connection.connect();

      try {
        final int status = connection.getResponseCode();
        final String body = status < 400 ? readResponse(connection) : readError(connection);
        assertThat(status).as("HTTP status of /%s for `%s`; body: %s", endpoint, command, body).isEqualTo(expectedStatus);
        return new JSONObject(body);
      } finally {
        connection.disconnect();
      }
    }
  }

  // Regression: #11589 a function given a wrong argument answered 500
  /**
   * Issue #11589 over HTTP, the surface it was reported from: SQL and openCypher functions given an argument of the wrong kind or a
   * null answered 500, some with a raw {@code NullPointerException}, {@code ClassCastException} or {@code DateTimeParseException}.
   * Every statement of the report now answers below 500: 400 for the argument the caller got wrong, 200 for the two that were
   * never wrong ({@code out('E', null)}, whose null names no edge type, and {@code intersect(@this)}).
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class FunctionArgumentError extends BaseGraphServerTest {
    private static final List<String> SQL_ANSWERED = List.of("SELECT out('E11589', null) AS v FROM V11589 WHERE id = 1",
        "SELECT outE('E11589', null) AS v FROM V11589 WHERE id = 1", "SELECT in('E11589', null) AS v FROM V11589 WHERE id = 2",
        "SELECT both('E11589', null) AS v FROM V11589 WHERE id = 1", "SELECT intersect(@this) AS v FROM V11589 WHERE id = 1");

    private static final List<String> SQL_REFUSED = List.of("SELECT geo.lineString(1) AS v FROM V11589 WHERE id = 1",
        "SELECT geo.polygon(@rid) AS v FROM V11589 WHERE id = 1", "SELECT ts.rate(1, 'abc') AS v FROM V11589 WHERE id = 1",
        "SELECT ts.last(1, 'x') AS v FROM V11589 WHERE id = 1", "SELECT duration(1, '') AS v FROM V11589 WHERE id = 1",
        "SELECT cypherrid('a', 'b') AS v FROM V11589 WHERE id = 1",
        "SELECT fulltext.searchIndexMore('x', 1, 2, 3) AS v FROM V11589 WHERE id = 1");

    private static final List<String> CYPHER_REFUSED = List.of("MATCH (n:V11589 {id: 1}) RETURN date.fields('abc') AS v",
        "MATCH (n:V11589 {id: 1}) RETURN duration(1) AS v", "MATCH (n:V11589 {id: 1}) RETURN duration.between(n, date()) AS v",
        "MATCH (n:V11589 {id: 1}) RETURN duration.inDays(1, 2) AS v", "MATCH (n:V11589 {id: 1}) RETURN toIntegerList(1) AS v",
        "MATCH (n:V11589 {id: 1}) RETURN toStringList('a') AS v", "MATCH (n:V11589 {id: 1}) RETURN point.distance(1, 2) AS v",
        "MATCH (n:V11589 {id: 1}) RETURN percentileCont(n.id, 1.5) AS v", "MATCH (n:V11589 {id: 1}) RETURN format(1, 'yyyy') AS v");

    @Test
    void aWrongFunctionArgumentIsAClientError() throws Exception {
      testEachServer(serverIndex -> {
        executeCommand(serverIndex, "opencypher", "CREATE (:V11589 {id: 1})-[:E11589]->(:V11589 {id: 2})");

        for (final String sql : SQL_ANSWERED)
          post(serverIndex, "sql", sql, 200);
        for (final String sql : SQL_REFUSED)
          post(serverIndex, "sql", sql, 400);
        for (final String cypher : CYPHER_REFUSED)
          post(serverIndex, "opencypher", cypher, 400);
        // a null unit is a null answer, as a null temporal value is
        post(serverIndex, "opencypher", "MATCH (n:V11589 {id: 1}) RETURN time.truncate(null, true) AS v", 200);

        // the exception names the kind of mistake, which a Java client rebuilds
        assertThat(post(serverIndex, "opencypher", "MATCH (n:V11589 {id: 1}) RETURN toIntegerList(1) AS v", 400).getString("exception"))
            .isEqualTo(TypeMismatchException.class.getName());
        assertThat(post(serverIndex, "sql", "SELECT ts.rate(1, 'abc') AS v FROM V11589 WHERE id = 1", 400).getString("exception"))
            .isEqualTo(InvalidArgumentException.class.getName());
      });
    }

    /** Posts a statement to the command endpoint, asserts the HTTP status, and returns the parsed body. */
    private JSONObject post(final int serverIndex, final String language, final String command, final int expectedStatus)
        throws Exception {
      final HttpURLConnection connection = (HttpURLConnection) new URL(getServerHttpUrl(serverIndex, "/api/v1/command/graph"))
          .openConnection();
      connection.setRequestMethod("POST");
      connection.setRequestProperty("Authorization",
          "Basic " + Base64.getEncoder().encodeToString(("root:" + DEFAULT_PASSWORD_FOR_TESTS).getBytes()));

      final JSONObject payload = new JSONObject();
      payload.put("language", language);
      payload.put("command", command);
      formatPayload(connection, payload);
      connection.connect();

      try {
        final int status = connection.getResponseCode();
        final String body = status < 400 ? readResponse(connection) : readError(connection);
        assertThat(status).as("HTTP status for `%s`; body: %s", command, body).isEqualTo(expectedStatus);
        return new JSONObject(body);
      } finally {
        connection.disconnect();
      }
    }
  }

  // Regression: #5898 a broken LINK dereference was reported as a commit failure
  /**
   * Issue #5898 over HTTP, which is the surface it was reported from. Dereferencing a Cypher property whose stored
   * LINK no longer resolves used to let a {@code RecordNotFoundException} out of the query engine; the auto-commit
   * wrapper in {@code DatabaseAbstractHandler} re-throws it inside a {@code TransactionException}, and
   * {@code AbstractServerHttpHandler} - which classifies by {@code getCause()} - has no arm for it, so the client was
   * told "Error on transaction commit" and learned nothing about what actually failed.
   * <p>
   * What this pins is the message, not the status: a Cypher {@code TypeError} is a 500 by deliberate design (the
   * #5219 rationale in {@code AbstractServerHttpHandler}, matching TinkerPop's {@code SERVER_ERROR_SCRIPT_EVALUATION}),
   * and this failure must be classified as one of those rather than as the catch-all commit failure. Asserting the
   * status alone would pass on the very bug being fixed, since both shapes answer 500.
   */
  @Nested
  class BrokenLinkPropertyAccess extends BaseGraphServerTest {

    @Test
    void aDanglingLinkIsReportedAsACypherTypeError() throws Exception {
      testEachServer(serverIndex -> {
        executeCommand(serverIndex, "opencypher",
            "CREATE (holder:LinkHolder {role: 'holder'}), (target:LinkHolder {role: 'target', id: 42}) "
                + "SET holder.ref = target");

        // Deleted in its own request, so the read below meets a genuinely unresolvable RID rather than the
        // in-transaction deleted-entity marker.
        executeCommand(serverIndex, "sql", "DELETE FROM LinkHolder WHERE role = 'target'");

        final JSONObject error = commandExpecting(serverIndex, 500, "opencypher",
            "MATCH (holder:LinkHolder {role: 'holder'}) RETURN holder.ref.id AS referencedId");

        assertThat(error.getString("detail"))
            .as("the client is told which property could not be read, and through which link")
            .contains("TypeError: Cannot access property 'id'");
        assertThat(error.getString("error"))
            .as("classified as a failed command, not as a failed commit")
            .isEqualTo("Cannot execute command");
      });
    }

    /**
     * The control: a link that still resolves must keep answering 200 with the referenced value, so the test above
     * cannot pass by breaking every dereference.
     */
    @Test
    void aLiveLinkStillDereferences() throws Exception {
      testEachServer(serverIndex -> {
        executeCommand(serverIndex, "opencypher",
            "CREATE (holder:LiveLinkHolder {role: 'holder'}), (target:LiveLinkHolder {role: 'target', id: 7}) "
                + "SET holder.ref = target");

        final JSONObject response = executeCommand(serverIndex, "opencypher",
            "MATCH (holder:LiveLinkHolder {role: 'holder'}) RETURN holder.ref.id AS referencedId");

        // The Cypher engine answers a records/columns envelope rather than the flat array SQL returns.
        final JSONObject result = response.getJSONObject("result");
        assertThat(result.getJSONArray("records").getJSONObject(0).getInt("referencedId")).isEqualTo(7);
      });
    }

    /** Posts a command, asserts the HTTP status, and returns the parsed body (the error body on a failure). */
    private JSONObject commandExpecting(final int serverIndex, final int expectedStatus, final String language,
        final String command) throws Exception {
      final HttpURLConnection connection = (HttpURLConnection) new URL(getServerHttpUrl(serverIndex, "/api/v1/command/graph")).openConnection();
      connection.setRequestMethod("POST");
      connection.setRequestProperty("Authorization",
          "Basic " + Base64.getEncoder().encodeToString(("root:" + DEFAULT_PASSWORD_FOR_TESTS).getBytes()));

      final JSONObject payload = new JSONObject();
      payload.put("language", language);
      payload.put("command", command);
      formatPayload(connection, payload);
      connection.connect();

      try {
        // The status is read BEFORE the body: which stream carries it depends on the status, and asking for the error
        // stream of a successful response hands back null.
        final int status = connection.getResponseCode();
        final String body = status < 400 ? readResponse(connection) : readError(connection);
        assertThat(status).as("HTTP status for `%s`; body: %s", command, body).isEqualTo(expectedStatus);
        return new JSONObject(body);
      } finally {
        connection.disconnect();
      }
    }
  }

  // Regression: #5675 an unsatisfiable CREATE INDEX IF NOT EXISTS answered 200
  /**
   * Issue #5675 over HTTP, which is how it was reported. A {@code CREATE INDEX IF NOT EXISTS ... UNIQUE} that a
   * pre-existing {@code NOTUNIQUE} index cannot satisfy answered 200 with {@code "created": false}; the caller had no
   * way to tell that from the constraint actually being there.
   * <p>
   * The status matters as much as the refusal: an unsatisfiable schema request is a client mistake, so it has to come
   * back as 400. It reaches the handler as an {@code IllegalArgumentException}, which is one of the few exception types
   * with a 400 arm of its own - reporting it as anything else would degrade the answer to a 500 and tell clients and
   * load balancers to retry a request that can only ever fail the same way.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class CreateIndexIfNotExists extends BaseGraphServerTest {

    private static final String DATABASE_NAME = "graph";

    @Test
    void aGuardedUniqueOverANotUniqueIndexIsAClientError() throws Exception {
      testEachServer(serverIndex -> {
        executeCommand(serverIndex, "sql", "CREATE VERTEX TYPE TightenHttp");
        executeCommand(serverIndex, "sql", "CREATE PROPERTY TightenHttp.Scalar STRING");
        executeCommand(serverIndex, "sql", "CREATE INDEX ON TightenHttp (Scalar) NOTUNIQUE");

        final JSONObject error = commandExpecting(serverIndex, 400,
            "CREATE INDEX IF NOT EXISTS ON TightenHttp (Scalar) UNIQUE");

        // Asserting the status alone would not do: an unrelated 400 would pass for the refusal under test.
        assertThat(error.getString("detail"))
            .as("the reason travels to the client, not just the status")
            .contains("TightenHttp[Scalar]");

        // And the duplicate the caller was told was impossible must still be impossible to hide: the index is
        // unchanged, so the insert that used to be silently accepted still is - loudly this time, because the caller
        // now knows the constraint was never created.
        commandExpecting(serverIndex, 200, "INSERT INTO TightenHttp SET Scalar = 'x'");
        commandExpecting(serverIndex, 200, "INSERT INTO TightenHttp SET Scalar = 'x'");
      });
    }

    /**
     * The idempotent case the guard exists for must stay a 200 answering {@code created: false}, so the test above
     * cannot pass by refusing every guarded statement.
     */
    @Test
    void aGuardedRepeatOfTheSameDefinitionIsStillANoOp() throws Exception {
      testEachServer(serverIndex -> {
        executeCommand(serverIndex, "sql", "CREATE VERTEX TYPE RepeatHttp");
        executeCommand(serverIndex, "sql", "CREATE PROPERTY RepeatHttp.Scalar STRING");
        executeCommand(serverIndex, "sql", "CREATE INDEX ON RepeatHttp (Scalar) UNIQUE");

        final JSONObject response = commandExpecting(serverIndex, 200,
            "CREATE INDEX IF NOT EXISTS ON RepeatHttp (Scalar) UNIQUE");

        assertThat(response.getJSONArray("result").getJSONObject(0).getBoolean("created")).isFalse();
      });
    }

    /** Posts a SQL command, asserts the HTTP status, and returns the parsed body (the error body on a failure). */
    private JSONObject commandExpecting(final int serverIndex, final int expectedStatus, final String sql)
        throws Exception {
      final HttpURLConnection connection = (HttpURLConnection) new URL(getServerHttpUrl(serverIndex, "/api/v1/command/" + DATABASE_NAME)).openConnection();
      connection.setRequestMethod("POST");
      connection.setRequestProperty("Authorization",
          "Basic " + Base64.getEncoder().encodeToString(("root:" + DEFAULT_PASSWORD_FOR_TESTS).getBytes()));

      final JSONObject payload = new JSONObject();
      payload.put("language", "sql");
      payload.put("command", sql);
      formatPayload(connection, payload);
      connection.connect();

      try {
        // The status is read BEFORE the body: which stream carries it depends on the status, and asking for the error
        // stream of a successful response hands back null.
        final int status = connection.getResponseCode();
        final String body = status < 400 ? readResponse(connection) : readError(connection);
        assertThat(status).as("HTTP status for `%s`; body: %s", sql, body).isEqualTo(expectedStatus);
        return new JSONObject(body);
      } finally {
        connection.disconnect();
      }
    }
  }

  // Regression: #12795 eight caller mistakes answered 500
  /**
   * Issue #12795 over HTTP, the surface the fuzzer found it on: statement shapes that are the caller's mistake, or forms the
   * engine refuses on purpose, answered 500. Each now answers 400 with the exception that names the kind of mistake, and
   * {@code FROM []}, the empty target the grammar accepts, answers 200 with no rows.
   */
  @Nested
  class CallerMistakes extends BaseGraphServerTest {

    @Test
    void callerMistakesAreClientErrors() throws Exception {
      testEachServer(serverIndex -> {
        executeCommand(serverIndex, "sql", "CREATE VERTEX TYPE P12795");
        executeCommand(serverIndex, "sql", "CREATE PROPERTY P12795.name STRING");
        executeCommand(serverIndex, "sql", "CREATE INDEX ON P12795 (name) FULL_TEXT");
        executeCommand(serverIndex, "sql", "INSERT INTO P12795 SET id = 1, name = 'a b', tags = ['a'], n = 1");

        expect(serverIndex, "sql", "UPDATE P12795 ADD tags = 'x' WHERE id = 1", null, CommandSemanticException.class)
            .contains("SET tags = tags || 'x'");
        expect(serverIndex, "sql", "SELECT FROM P12795 WHERE distinct(n) = 1", null, CommandSemanticException.class);
        expect(serverIndex, "sql", "SELECT FROM :p", new JSONObject().put("p", 1), TypeMismatchException.class);
        expect(serverIndex, "sql", "INSERT INTO P12795 CONTENT :p", new JSONObject().put("p", 1), TypeMismatchException.class)
            .contains("INSERT");
        expect(serverIndex, "sql", "SELECT expand(@this) FROM P12795", null, TypeMismatchException.class).doesNotContain("a b");
        expect(serverIndex, "sql", "SELECT FROM P12795 WHERE SEARCH_INDEX(@type, 'a') = true", null, SchemaException.class);
        expect(serverIndex, "opencypher", "LOAD CSV FROM null AS row RETURN row", null, InvalidArgumentException.class);

        final JSONObject empty = post(serverIndex, "sql", "SELECT FROM []", null, 200);
        assertThat(empty.getJSONArray("result").length()).isZero();
      });
    }

    /**
     * Issue #14114: an UPDATE ... MERGE payload that is not a map answered 500. A value of the wrong kind answers 400 as the same
     * value under CONTENT does, and a list of other than one item as an invalid argument.
     */
    @Test
    void mergePayloadThatIsNotAMapIsAClientError() throws Exception {
      testEachServer(serverIndex -> {
        executeCommand(serverIndex, "sql", "CREATE DOCUMENT TYPE P14114");
        executeCommand(serverIndex, "sql", "INSERT INTO P14114 SET a = 1");

        expect(serverIndex, "sql", "UPDATE P14114 MERGE 5", null, TypeMismatchException.class).contains("UPDATE MERGE");
        expect(serverIndex, "sql", "UPDATE P14114 MERGE :p", new JSONObject().put("p", "x"), TypeMismatchException.class)
            .contains("UPDATE MERGE");
        expect(serverIndex, "sql", "UPDATE P14114 MERGE [1, 2]", null, InvalidArgumentException.class).contains("2 items");

        post(serverIndex, "sql", "UPDATE P14114 MERGE {\"b\": 2}", null, 200);
      });
    }

    /** Asserts a 400 carrying the exception, and returns an assertion on its detail. */
    private AbstractStringAssert<?> expect(final int serverIndex, final String language, final String command,
        final JSONObject params, final Class<? extends Throwable> exception) throws Exception {
      final JSONObject error = post(serverIndex, language, command, params, 400);
      assertThat(error.getString("exception")).as(command).isEqualTo(exception.getName());
      return assertThat(error.getString("detail")).as(command);
    }

    /** Posts a statement to the command endpoint, asserts the HTTP status, and returns the parsed body. */
    private JSONObject post(final int serverIndex, final String language, final String command, final JSONObject params,
        final int expectedStatus) throws Exception {
      final HttpURLConnection connection = (HttpURLConnection) new URL(getServerHttpUrl(serverIndex, "/api/v1/command/graph"))
          .openConnection();
      connection.setRequestMethod("POST");
      connection.setRequestProperty("Authorization",
          "Basic " + Base64.getEncoder().encodeToString(("root:" + DEFAULT_PASSWORD_FOR_TESTS).getBytes()));

      final JSONObject payload = new JSONObject();
      payload.put("language", language);
      payload.put("command", command);
      if (params != null)
        payload.put("params", params);
      formatPayload(connection, payload);
      connection.connect();

      try {
        final int status = connection.getResponseCode();
        final String body = status < 400 ? readResponse(connection) : readError(connection);
        assertThat(status).as("HTTP status for `%s`; body: %s", command, body).isEqualTo(expectedStatus);
        return new JSONObject(body);
      } finally {
        connection.disconnect();
      }
    }
  }

  // Regression: #11974
  // Three openCypher user errors answered HTTP 500 (a {@code CommandExecutionException} no arm classified). They
  // are the caller's: a DELETE of a node that still has relationships is 409, a use of a node the statement deleted is 404, and a
  // {@code LOAD CSV} URL that cannot be opened is 400.
  @Nested
  class CypherUserErrors extends BaseGraphServerTest {
    @BeforeEach
    void createGraph() {
      final Database database = getServerDatabase(0, getDatabaseName());
      database.transaction(() -> database.command("opencypher", "CREATE (:Issue11974A {x: 1})-[:Issue11974R]->(:Issue11974B), (:Issue11974C {x: 1})"));
    }

    @Test
    void deletingANodeThatStillHasRelationshipsIs409() throws Exception {
      assertAnswer("MATCH (n:Issue11974A) DELETE n", 409, ObjectInUseException.class, "DeleteConnectedNode");
    }

    @Test
    void usingANodeDeletedEarlierInTheStatementIs404() throws Exception {
      assertAnswer("MATCH (n:Issue11974C) DELETE n RETURN n.x AS x", 404, DeletedEntityException.class, "DeletedEntityAccess");
      assertAnswer("MATCH (n:Issue11974C) DELETE n CREATE (n)-[:Issue11974R]->(:Issue11974B)", 404, DeletedEntityException.class,
          "DeletedEntityAccess");
      assertThat(getServerDatabase(0, getDatabaseName()).countType("Issue11974C", false)).isEqualTo(1);
    }

    @Test
    void aLoadCsvFileThatDoesNotExistIs400() throws Exception {
      assertAnswer("LOAD CSV FROM 'file:///Issue11974-no-such-file.csv' AS l RETURN l", 400, ExternalResourceException.class,
          "Error opening CSV file");
    }

    private void assertAnswer(final String statement, final int status, final Class<? extends Throwable> exception, final String detail)
        throws Exception {
      final HttpURLConnection connection = (HttpURLConnection) new URI(
          getServerHttpUrl(0, "/api/v1/command/" + getDatabaseName())).toURL().openConnection();
      connection.setRequestMethod("POST");
      connection.setRequestProperty("Authorization",
          "Basic " + Base64.getEncoder().encodeToString(("root:" + DEFAULT_PASSWORD_FOR_TESTS).getBytes()));
      formatPayload(connection, "opencypher", statement, null, Map.of());
      connection.connect();
      try {
        assertThat(connection.getResponseCode()).as(statement).isEqualTo(status);
        final String body;
        try (final InputStream in = connection.getErrorStream()) {
          body = FileUtils.readStreamAsString(in, "UTF-8");
        }
        final JSONObject answer = new JSONObject(body);
        assertThat(answer.getString("exception", "")).as(statement).isEqualTo(exception.getName());
        assertThat(answer.getString("detail", "")).as(statement).contains(detail);
      } finally {
        connection.disconnect();
      }
    }
  }

  // Regression: #12904
  // Four caller mistakes answered HTTP 500 - a polyglot statement sent to {@code /query}, {@code connect} /
  // {@code disconnect cluster} on a server without HA, a function returning no record used as a FROM target, and a write on a
  // type whose trigger body did not parse, which CREATE TRIGGER had accepted. Each is the caller's, so each answers 400, and the
  // trigger is refused where it is created rather than on every later write.
  @Nested
  class ServerCommandAndTriggerMistakes extends BaseGraphServerTest {
    @BeforeEach
    void createType() {
      final Database database = getServerDatabase(0, getDatabaseName());
      if (!database.getSchema().existsType("Issue12904P"))
        database.command("sql", "CREATE DOCUMENT TYPE Issue12904P");
      if (!database.getSchema().existsType("Issue12904Log"))
        database.command("sql", "CREATE DOCUMENT TYPE Issue12904Log");
    }

    @Test
    void aPolyglotStatementSentToQueryIs400() throws Exception {
      final JSONObject answer = post("/api/v1/query/" + getDatabaseName(),
          new JSONObject().put("language", "js").put("command", "1 + 1"), 400);
      assertThat(answer.getString("exception", "")).isEqualTo(QueryNotIdempotentException.class.getName());
      assertThat(answer.getString("detail", "")).contains("Use command instead");
    }

    @Test
    void clusterCommandsWithoutHAAre400() throws Exception {
      for (final String command : new String[] { "disconnect cluster", "connect cluster x" }) {
        final JSONObject answer = post("/api/v1/server", new JSONObject().put("command", command), 400);
        assertThat(answer.getString("exception", "")).as(command)
            .isEqualTo(ServerControlPlane.OperationNotAvailableException.class.getName());
        assertThat(answer.getString("detail", "")).as(command).contains("High Availability");
      }
    }

    @Test
    void aFunctionReturningNoRecordUsedAsTargetIs400() throws Exception {
      final JSONObject answer = post("/api/v1/query/" + getDatabaseName(),
          new JSONObject().put("language", "sql").put("command", "SELECT FROM date('2024-01-01', 'yyyy-MM-dd')"), 400);
      assertThat(answer.getString("exception", "")).isEqualTo(CommandSemanticException.class.getName());
      assertThat(answer.getString("detail", "")).contains("did not return a record or RID");
    }

    @Test
    void createTriggerWithAnSqlBodyThatDoesNotParseIs400AndWritesKeepWorking() throws Exception {
      final JSONObject answer = command(
          "CREATE TRIGGER issue12904bad BEFORE CREATE ON TYPE Issue12904P EXECUTE SQL 'THIS IS NOT SQL'", 400);
      assertThat(answer.getString("exception", "")).isEqualTo(CommandSQLParsingException.class.getName());
      assertThat(getServerDatabase(0, getDatabaseName()).getSchema().existsTrigger("issue12904bad")).isFalse();

      command("INSERT INTO Issue12904P SET k = 1", 200);
    }

    @Test
    void createTriggerWithAJavaScriptBodyThatDoesNotParseIs400AndWritesKeepWorking() throws Exception {
      final JSONObject answer = command(
          "CREATE TRIGGER issue12904badjs BEFORE CREATE ON TYPE Issue12904P EXECUTE JAVASCRIPT 'var = ;'", 400);
      assertThat(answer.getString("exception", "")).isEqualTo(CommandParsingException.class.getName());
      assertThat(answer.getString("detail", "")).contains("issue12904badjs");
      assertThat(getServerDatabase(0, getDatabaseName()).getSchema().existsTrigger("issue12904badjs")).isFalse();

      command("INSERT INTO Issue12904P SET k = 3", 200);
    }

    @Test
    void createTriggerWithAnSqlBodyThatParsesIsStillAccepted() throws Exception {
      command("CREATE TRIGGER issue12904ok AFTER CREATE ON TYPE Issue12904P EXECUTE SQL \"INSERT INTO Issue12904Log SET what = 'x'\"",
          200);
      try {
        command("INSERT INTO Issue12904P SET k = 2", 200);
        assertThat(getServerDatabase(0, getDatabaseName()).countType("Issue12904Log", false)).isEqualTo(1);
      } finally {
        command("DROP TRIGGER issue12904ok", 200);
      }
    }

    private JSONObject command(final String sql, final int status) throws Exception {
      return post("/api/v1/command/" + getDatabaseName(), new JSONObject().put("language", "sql").put("command", sql), status);
    }

    private JSONObject post(final String path, final JSONObject payload, final int status) throws Exception {
      final HttpURLConnection connection = (HttpURLConnection) new URI(getServerHttpUrl(0, path)).toURL().openConnection();
      connection.setRequestMethod("POST");
      connection.setRequestProperty("Authorization",
          "Basic " + Base64.getEncoder().encodeToString(("root:" + DEFAULT_PASSWORD_FOR_TESTS).getBytes()));
      formatPayload(connection, payload);
      connection.connect();
      try {
        final int code = connection.getResponseCode();
        final String body;
        try (final InputStream in = code >= 400 ? connection.getErrorStream() : connection.getInputStream()) {
          body = FileUtils.readStreamAsString(in, "UTF-8");
        }
        assertThat(code).as(path + " " + payload + " -> " + body).isEqualTo(status);
        return new JSONObject(body);
      } finally {
        connection.disconnect();
      }
    }
  }

  // Regression: #12425
  // The graph statements answered HTTP 500 for a mistake of the caller, and one of them leaked a raw
  // {@code java.lang.ClassCastException}. The HTTP API reference reserves 500 for a failure of the server itself and lists 400
  // for a statement the server refuses to run. Nothing is written by any of them.
  @Nested
  class GraphStatementMistakes extends BaseGraphServerTest {
    @Test
    void anEndpointThatIsADocumentIsRefusedWithAMessageAndNothingIsWritten() throws Exception {
      final String documentRid = createFixtures();

      final Response response = command("sql", "CREATE EDGE Link12425 FROM " + documentRid + " TO " + vertexRid);

      assertThat(response.status).as(response.body).isEqualTo(400);
      assertThat(response.body).as("the answer names the cause").contains("Invalid vertex for edge creation");
      assertThat(response.body).as("the answer names the record").contains(documentRid);
      assertThat(response.body).as("no Java class name reaches the client").doesNotContain("java.lang.ClassCastException");
      assertThat(edgeCount()).as("nothing is written").isZero();
    }

    @Test
    void anEndpointThatIsADocumentRidGivenAsAStringIsRefusedNotAnsweredAsMissing() throws Exception {
      final String documentRid = createFixtures();

      final Response response = command("sql", "CREATE EDGE Link12425 FROM :from TO :to",
          new JSONObject().put("from", documentRid).put("to", vertexRid));

      assertThat(response.status).as("the record exists, so 404 would be a wrong answer: " + response.body).isEqualTo(400);
      assertThat(response.body).contains("Invalid vertex for edge creation");
      assertThat(response.body).contains(documentRid);
      assertThat(edgeCount()).as("nothing is written").isZero();
    }

    @Test
    void aQueryThatReturnsADocumentAsAnEndpointIsRefusedWithAMessageAndNothingIsWritten() throws Exception {
      createFixtures();

      final Response from = command("sql", "CREATE EDGE Link12425 FROM (SELECT FROM Doc12425) TO (SELECT FROM V12425)");
      assertThat(from.status).as(from.body).isEqualTo(400);
      assertThat(from.body).contains("Invalid vertex for edge creation");

      final Response to = command("sql", "CREATE EDGE Link12425 FROM (SELECT FROM V12425) TO (SELECT FROM Doc12425)");
      assertThat(to.status).as(to.body).isEqualTo(400);
      assertThat(to.body).contains("Invalid vertex for edge creation");

      assertThat(edgeCount()).as("nothing is written").isZero();
    }

    @Test
    void aRidThatIsNotARidIsRefusedWithAMessage() throws Exception {
      createFixtures();

      final Response response = command("sql", "MATCH {rid: 'garbage', as: p} RETURN p");

      assertThat(response.status).as(response.body).isEqualTo(400);
      assertThat(response.body).contains("Cannot convert to RID: garbage");
    }

    @Test
    void aBareRidOrderByOnTheRowsOfAMatchIsRefusedWithAMessage() throws Exception {
      createFixtures();

      final Response response = command("sql", "MATCH {type: V12425, as: p} RETURN p.k AS k ORDER BY @rid");

      assertThat(response.status).as(response.body).isEqualTo(400);
      assertThat(response.body).contains("ORDER BY @rid has no meaning on the rows of this MATCH");
    }

    @Test
    void aValidEdgeBetweenTwoVerticesIsStillCreated() throws Exception {
      createFixtures();

      final Response response = command("sql", "CREATE EDGE Link12425 FROM " + vertexRid + " TO " + vertexRid);

      assertThat(response.status).as(response.body).isEqualTo(200);
      assertThat(edgeCount()).isEqualTo(1L);
    }

    private String vertexRid;

    /** Creates the types and one record of each kind; answers the RID of the document and keeps the RID of the vertex. */
    private String createFixtures() throws Exception {
      for (final String sql : new String[] { "CREATE VERTEX TYPE V12425", "CREATE PROPERTY V12425.k STRING",
          "CREATE EDGE TYPE Link12425", "CREATE DOCUMENT TYPE Doc12425" })
        assertThat(command("sql", sql).status).as(sql).isEqualTo(200);

      vertexRid = ridOf(command("sql", "INSERT INTO V12425 SET k = 'a'"));
      return ridOf(command("sql", "INSERT INTO Doc12425 SET k = 'd'"));
    }

    private static String ridOf(final Response response) {
      assertThat(response.status).as(response.body).isEqualTo(200);
      return new JSONObject(response.body).getJSONArray("result").getJSONObject(0).getString("@rid");
    }

    private long edgeCount() throws Exception {
      final Response response = command("sql", "SELECT count(@rid) AS n FROM Link12425");
      assertThat(response.status).as(response.body).isEqualTo(200);
      return new JSONObject(response.body).getJSONArray("result").getJSONObject(0).getLong("n");
    }

    private Response command(final String language, final String command) throws Exception {
      return command(language, command, null);
    }

    private Response command(final String language, final String command, final JSONObject params) throws Exception {
      final HttpURLConnection connection =
          (HttpURLConnection) new URI(getServerHttpUrl("/api/v1/command/" + getDatabaseName())).toURL().openConnection();
      connection.setRequestMethod("POST");
      connection.setRequestProperty("Content-Type", "application/json");
      final String credentials =
          Base64.getEncoder().encodeToString(("root:" + StaticBaseServerTest.DEFAULT_PASSWORD_FOR_TESTS).getBytes(StandardCharsets.UTF_8));
      connection.setRequestProperty("Authorization", "Basic " + credentials);
      connection.setDoOutput(true);
      final JSONObject request = new JSONObject().put("language", language).put("command", command);
      if (params != null)
        request.put("params", params);
      final byte[] payload = request.toString().getBytes(StandardCharsets.UTF_8);
      try (final OutputStream out = connection.getOutputStream()) {
        out.write(payload);
      }
      try {
        final int status = connection.getResponseCode();
        final InputStream in = status >= 400 ? connection.getErrorStream() : connection.getInputStream();
        final String body = in == null ? "" : new String(in.readAllBytes(), StandardCharsets.UTF_8);
        return new Response(status, body);
      } finally {
        connection.disconnect();
      }
    }

    private record Response(int status, String body) {
    }
  }

  // Regression: #12436
  // DDL statements that fail on a caller's mistake answered HTTP 500 "Internal error", and one of them crashed with a
  // raw {@code NullPointerException}. The HTTP API reference lists 400 for a statement the server refuses to run and reserves 500
  // for a failure of the server itself. Every refusal here is a 400 with the message that names the problem, as the issue expects:
  // a bad value in the statement, a bucket a type owns, and records or samples that break the constraint being declared, whether
  // it is a missing MANDATORY/NOTNULL or a value over a MAX (which already answered 400).
  @Nested
  class DdlMistakes extends BaseGraphServerTest {
    @Test
    void aBucketNamedByIdDoesNotCrashTheStatement() throws Exception {
      final Response unknown = command("CREATE DOCUMENT TYPE WithBuckets12436 BUCKET 999999");

      assertThat(unknown.status).as(unknown.body).isEqualTo(400);
      assertThat(unknown.body).as("no Java crash reaches the client").doesNotContain("NullPointerException");
      assertThat(command("SELECT FROM schema:types WHERE name = 'WithBuckets12436'").body).as("the type is not created")
          .contains("\"result\":[]");
    }

    @Test
    void aBareWordAsAnAttributeValueIsRefusedWithAMessage() throws Exception {
      setUpType();

      final Response mandatory = command("CREATE PROPERTY T12436.bad STRING (mandatory maybe)");
      assertThat(mandatory.status).as(mandatory.body).isEqualTo(400);
      assertThat(mandatory.body).contains("field reference");

      final Response regexp = command("CREATE PROPERTY T12436.bad2 STRING (regexp abc)");
      assertThat(regexp.status).as(regexp.body).isEqualTo(400);
      assertThat(regexp.body).contains("field reference");
    }

    @Test
    void aBoundThatCannotBeReadIsRefusedWithAMessage() throws Exception {
      setUpType();

      final Response response = command("ALTER PROPERTY T12436.x MIN 'abc'");

      assertThat(response.status).as(response.body).isEqualTo(400);
      assertThat(response.body).contains("cannot be read as a number");
    }

    @Test
    void aConstraintTheStoredRecordsBreakIsRefusedAndThePropertyIsNotCreated() throws Exception {
      setUpType();

      final Response response = command("CREATE PROPERTY T12436.m STRING (mandatory true)");

      assertThat(response.status).as(response.body).isEqualTo(400);
      assertThat(response.body).as("the constraint is named for production mode").contains("Constraint violated (MANDATORY)");
      assertThat(response.body).contains("violates it").contains("Fix or delete the non-conforming records first");
      assertThat(command("SELECT FROM schema:types WHERE name = 'T12436'").body).as("the property is not created")
          .doesNotContain("\"name\":\"m\"");
    }

    @Test
    void aBucketATypeOwnsCannotBeDropped() throws Exception {
      setUpType();

      final Response response = command("DROP BUCKET T12436_0");

      assertThat(response.status).as(response.body).isEqualTo(400);
      assertThat(response.body).contains("because used by type 'T12436'");
      assertThat(command("SELECT count(@rid) AS n FROM T12436").body).as("the records are still there").contains("\"n\":1");
    }

    /** Control: a value constraint the stored records break (#12037) already answered 400 and is not changed by this fix. */
    @Test
    void aMaxTheStoredValuesBreakStillAnswers400() throws Exception {
      setUpType();

      final Response response = command("ALTER PROPERTY T12436.x MAX 0");

      assertThat(response.status).as(response.body).isEqualTo(400);
    }

    /** The same refusal on a TIMESERIES type: a value that breaks the bound is the caller's mistake (400). */
    @Test
    void aMaxTheStoredSamplesBreakIsAnswered400() throws Exception {
      for (final String sql : new String[] { "CREATE TIMESERIES TYPE M12436 TIMESTAMP ts TAGS (h STRING) FIELDS (v LONG) SHARDS 1",
          "INSERT INTO M12436 SET ts = 1000, h = 'a', v = 10" })
        assertThat(command(sql).status).as(sql).isEqualTo(200);

      final Response response = command("ALTER PROPERTY M12436.v MAX 5");

      assertThat(response.status).as(response.body).isEqualTo(400);
      assertThat(response.body).contains("violates it");
    }

    /** A MANDATORY the stored samples lack is the same 400 as the value bound above, and as the one over document records. */
    @Test
    void aMandatoryTheStoredSamplesLackIsAnswered400() throws Exception {
      for (final String sql : new String[] { "CREATE TIMESERIES TYPE S12436 TIMESTAMP ts TAGS (h STRING) FIELDS (v LONG) SHARDS 1",
          "INSERT INTO S12436 SET ts = 1000, h = 'a'" })
        assertThat(command(sql).status).as(sql).isEqualTo(200);

      final Response response = command("ALTER PROPERTY S12436.v MANDATORY true");

      assertThat(response.status).as(response.body).isEqualTo(400);
      assertThat(response.body).contains("violates it").contains("Constraint violated (MANDATORY)");
    }

    @Test
    void aValidPropertyIsStillCreated() throws Exception {
      setUpType();

      final Response response = command("CREATE PROPERTY T12436.ok STRING (mandatory false)");

      assertThat(response.status).as(response.body).isEqualTo(200);
    }

    private void setUpType() throws Exception {
      for (final String sql : new String[] { "CREATE DOCUMENT TYPE T12436", "CREATE PROPERTY T12436.x STRING",
          "INSERT INTO T12436 SET x = 'a'" })
        assertThat(command(sql).status).as(sql).isEqualTo(200);
    }

    private Response command(final String command) throws Exception {
      final HttpURLConnection connection =
          (HttpURLConnection) new URI(getServerHttpUrl("/api/v1/command/" + getDatabaseName())).toURL().openConnection();
      connection.setRequestMethod("POST");
      connection.setRequestProperty("Content-Type", "application/json");
      final String credentials =
          Base64.getEncoder().encodeToString(("root:" + StaticBaseServerTest.DEFAULT_PASSWORD_FOR_TESTS).getBytes(StandardCharsets.UTF_8));
      connection.setRequestProperty("Authorization", "Basic " + credentials);
      connection.setDoOutput(true);
      final byte[] payload = new JSONObject().put("language", "sql").put("command", command).toString().getBytes(StandardCharsets.UTF_8);
      try (final OutputStream out = connection.getOutputStream()) {
        out.write(payload);
      }
      try {
        final int status = connection.getResponseCode();
        final InputStream in = status >= 400 ? connection.getErrorStream() : connection.getInputStream();
        final String body = in == null ? "" : new String(in.readAllBytes(), StandardCharsets.UTF_8);
        return new Response(status, body);
      } finally {
        connection.disconnect();
      }
    }

    private record Response(int status, String body) {
    }
  }

  // Regression: #12847
  // Issue #12847, over the wire: a function or procedure argument the caller got wrong answers 400 naming it, never 500. The engine
  // half is {@code CypherFunctionArgumentValidationTest.FunctionArgumentMistakes}; this pins the status
  // {@code AbstractServerHttpHandler} answers each with.
  @Nested
  class FunctionArgumentMistakes extends BaseGraphServerTest {
    // already fixed by #12744: kept as a guard for the shape the issue lists
    @Test
    void trimWithANullModeAnswersNull() throws Exception {
      testEachServer(serverIndex -> {
        final JSONObject json = execute(serverIndex, "RETURN trim(null, 'P', 'x') AS v", 200);
        assertThat(json.getJSONArray("result").getJSONObject(0).isNull("v")).isTrue();
      });
    }

    @Test
    void argumentMistakesReturn400() throws Exception {
      testEachServer(serverIndex -> {
        createSchema(serverIndex);
        assertAnswer(serverIndex, "MATCH (n:P12847 {id: 1}) CALL algo.randomWalk(n, 'x', 'K12847') YIELD * RETURN count(*)",
            IllegalArgumentException.class, "algo.randomWalk(): steps must be a number, got String");
        assertAnswer(serverIndex, "MATCH (n:P12847 {id: 1}) CALL algo.randomWalk(n, [[1]], [null]) YIELD * RETURN count(*)",
            IllegalArgumentException.class, "algo.randomWalk(): steps must be a number");
        assertAnswer(serverIndex, "MATCH (n:P12847 {id: 1}) CALL algo.randomWalk(n, null, 'K12847') YIELD * RETURN count(*)",
            IllegalArgumentException.class, "algo.randomWalk(): steps cannot be null");
        assertAnswer(serverIndex, "MATCH (n:P12847 {id: 1}) CALL path.expand(n, 'K12847>', '', 'x', 2) YIELD path RETURN count(*)",
            IllegalArgumentException.class, "path.expand(): minDepth must be a number, got String");
        assertAnswer(serverIndex, "RETURN facet.searchValues('P12847', 'name', 'a', 5) AS v", InvalidArgumentException.class,
            "facet.searchValues: no COLUMNAR index on P12847.name");
        assertAnswer(serverIndex, "CALL db.index.fulltext.queryRelationships('K12847[x]', null) YIELD * RETURN count(*)",
            InvalidArgumentException.class, "db.index.fulltext.queryRelationships(): queryString cannot be null");
        assertAnswer(serverIndex, "CALL db.index.fulltext.queryRelationships('P12847[id]', 'a') YIELD * RETURN count(*)",
            InvalidArgumentException.class, "Index 'P12847[id]' is not a full-text index");
        assertAnswer(serverIndex, "CALL fulltext.searchIndex('P12847[id]', 'alpha') YIELD * RETURN count(*)",
            InvalidArgumentException.class, "Index 'P12847[id]' is not a full-text index");
      });
    }

    private void createSchema(final int serverIndex) throws Exception {
      for (final String statement : new String[] { "CREATE VERTEX TYPE P12847 IF NOT EXISTS",
          "CREATE PROPERTY P12847.id IF NOT EXISTS INTEGER", "CREATE PROPERTY P12847.name IF NOT EXISTS STRING",
          "CREATE INDEX IF NOT EXISTS ON P12847 (name) FULL_TEXT", "CREATE INDEX IF NOT EXISTS ON P12847 (id) UNIQUE",
          "CREATE EDGE TYPE K12847 IF NOT EXISTS", "CREATE PROPERTY K12847.x IF NOT EXISTS STRING",
          "CREATE INDEX IF NOT EXISTS ON K12847 (x) NOTUNIQUE", "DELETE FROM P12847",
          "INSERT INTO P12847 SET id = 1, name = 'alpha'" }) {
        final HttpURLConnection connection = post(serverIndex, "sql", statement);
        try {
          final int statusCode = connection.getResponseCode();
          assertThat(statusCode).as("%s: %s", statement, statusCode < 400 ? "" : readError(connection)).isEqualTo(200);
        } finally {
          connection.disconnect();
        }
      }
    }

    private void assertAnswer(final int serverIndex, final String command, final Class<? extends Throwable> expectedException,
        final String expectedDetail) throws Exception {
      final JSONObject json = execute(serverIndex, command, 400);
      assertThat(json.getString("exception")).as(command).isEqualTo(expectedException.getName());
      assertThat(json.getString("detail")).as(command).contains(expectedDetail);
    }

    private JSONObject execute(final int serverIndex, final String command, final int expectedStatus) throws Exception {
      final HttpURLConnection connection = post(serverIndex, "opencypher", command);
      try {
        final int statusCode = connection.getResponseCode();
        final String response = statusCode < 400 ? readResponse(connection) : readError(connection);
        assertThat(statusCode).as("%s: expected %d, got %d (body=%s)", command, expectedStatus, statusCode, response)
            .isEqualTo(expectedStatus);
        return new JSONObject(response);
      } finally {
        connection.disconnect();
      }
    }

    private HttpURLConnection post(final int serverIndex, final String language, final String command) throws Exception {
      final HttpURLConnection connection = (HttpURLConnection) new URL(getServerHttpUrl(serverIndex, "/api/v1/command/graph"))
          .openConnection();
      connection.setRequestMethod("POST");
      connection.setRequestProperty("Authorization",
          "Basic " + Base64.getEncoder().encodeToString(("root:" + BaseGraphServerTest.DEFAULT_PASSWORD_FOR_TESTS).getBytes()));
      connection.setDoOutput(true);
      final JSONObject payload = new JSONObject().put("language", language).put("command", command);
      try (final PrintWriter pw = new PrintWriter(new OutputStreamWriter(connection.getOutputStream()))) {
        pw.write(payload.toString());
      }
      return connection;
    }
  }

  // Regression: #13240
  // Issue #13240 over {@code /api/v1/command}: a SQL UPSERT or a Cypher MERGE whose key is null is refused with a client error
  // (400), however many times it is sent, and stores nothing. The gRPC InsertStream upsert and the {@code /ws} insert session
  // were aligned with this.
  @Nested
  class UpsertOnANullKey extends BaseGraphServerTest {
    @Test
    void anUpsertOrMergeOnANullKeyIsRefusedAndStoresNothing() throws Exception {
      final Database database = getServerDatabase(0, getDatabaseName());
      database.command("sql", "CREATE VERTEX TYPE T13240");
      database.command("sql", "CREATE PROPERTY T13240.k STRING");
      database.command("sql", "CREATE INDEX ON T13240 (k) UNIQUE");
      database.command("sql", "CREATE VERTEX TYPE C13240");
      database.command("sql", "CREATE PROPERTY C13240.a INTEGER");
      database.command("sql", "CREATE PROPERTY C13240.b INTEGER");
      database.command("sql", "CREATE INDEX ON C13240 (a, b) UNIQUE");

      final Map<String, Object> nullParam = new HashMap<>();
      nullParam.put("p", null);

      for (int i = 0; i < 2; i++) {
        assertRefused("sql", "UPDATE T13240 SET x = 1 UPSERT WHERE k = null", Map.of(), "non-null equality");
        assertRefused("sql", "UPDATE T13240 SET x = 1 UPSERT WHERE k = :p", nullParam, "non-null equality");
        assertRefused("sql", "UPDATE C13240 SET x = 1 UPSERT WHERE a = 1 AND b = :p", nullParam, "non-null equality");
        assertRefused("opencypher", "MERGE (n:T13240 {k: null}) SET n.x = 1", Map.of(), "MergeReadOwnWrites");
        assertRefused("opencypher", "MERGE (n:T13240 {k: $p}) SET n.x = 1", nullParam, "MergeReadOwnWrites");
        assertRefused("opencypher", "MERGE (n:C13240 {a: 1, b: $p})", nullParam, "MergeReadOwnWrites");
      }

      assertThat(count(database, "T13240")).isZero();
      assertThat(count(database, "C13240")).isZero();
    }

    private void assertRefused(final String language, final String command, final Map<String, Object> params,
        final String detail) throws Exception {
      final HttpURLConnection connection = (HttpURLConnection) new URI(getServerHttpUrl(0, "/api/v1/command/" + getDatabaseName()))
          .toURL().openConnection();
      try {
        connection.setRequestMethod("POST");
        connection.setRequestProperty("Authorization",
            "Basic " + Base64.getEncoder().encodeToString(("root:" + DEFAULT_PASSWORD_FOR_TESTS).getBytes()));
        formatPayload(connection, language, command, null, params);
        final int status = connection.getResponseCode();
        final String body = status < 400 ? readResponse(connection) : readError(connection);
        assertThat(status).as("%s: %s -> %s", language, command, body).isEqualTo(400);
        assertThat(new JSONObject(body).getString("detail", "")).as(command).contains(detail);
      } finally {
        connection.disconnect();
      }
    }

    private static long count(final Database database, final String type) {
      try (final ResultSet rs = database.query("sql", "SELECT count(@rid) AS cnt FROM " + type)) {
        return rs.next().<Number>getProperty("cnt").longValue();
      }
    }
  }
}
