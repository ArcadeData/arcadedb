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

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.exception.CommandParsingException;
import com.arcadedb.exception.CommandSemanticException;
import com.arcadedb.exception.CommandSQLParsingException;
import com.arcadedb.exception.DuplicatedKeyException;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.BaseGraphServerTest;
import com.arcadedb.utility.FileUtils;
import org.junit.jupiter.api.Test;

import java.io.DataOutputStream;
import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.net.URI;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.Base64;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Integration test for issue #5037 item 1, verifying the {@code isProductionMode()} wiring end-to-end (not just
 * {@code buildErrorBody} in isolation). With {@code arcadedb.server.mode=production} a typed error over HTTP must:
 * conceal the free-form {@code detail} cause chain (no file paths / engine internals leaked), yet preserve the
 * {@code exception} class name and structured {@code exceptionArgs} on which the remote Java driver and HA
 * leader-exception reconstruction depend to rebuild the typed exception and its duplicate-key details. A refusal whose
 * message is the answer, such as an unknown line-protocol precision (issue #11875), still names what the caller got wrong.
 */
class ProductionModeErrorBodyIT extends BaseGraphServerTest {

  @Override
  public void setTestConfiguration() {
    super.setTestConfiguration();
    GlobalConfiguration.SERVER_MODE.setValue("production");
  }

  @Test
  void productionModePreservesTypedExceptionContractButConcealsCauseChain() throws Exception {
    // Build a unique index so a second insert with the same key raises a DuplicatedKeyException (409),
    // which carries structured exceptionArgs (index name | keys | existing RID).
    command(0, "CREATE VERTEX TYPE Person5037");
    command(0, "CREATE PROPERTY Person5037.name STRING");
    command(0, "CREATE INDEX ON Person5037 (name) UNIQUE");
    command(0, "INSERT INTO Person5037 SET name = 'duplicate'");

    final HttpURLConnection connection = post("INSERT INTO Person5037 SET name = 'duplicate'");
    try {
      assertThat(connection.getResponseCode()).isEqualTo(409);

      final String body = FileUtils.readStreamAsString(connection.getErrorStream(), "utf8");
      final JSONObject json = new JSONObject(body);

      // Generic, static top-level message - never the raw exception text.
      assertThat(json.getString("error")).isEqualTo("Found duplicate key in index");

      // Wire contract preserved so the remote driver / HA reconstruct the typed exception and its details.
      assertThat(json.getString("exception")).isEqualTo(DuplicatedKeyException.class.getName());
      assertThat(json.has("exceptionArgs")).isTrue();
      assertThat(json.getString("exceptionArgs")).contains("Person5037");

      // Free-form cause chain concealed in production.
      assertThat(json.has("detail")).isFalse();
    } finally {
      connection.disconnect();
    }
  }

  // Regression: #15691, #15765
  // A syntax error says where it is in every mode, so Studio can mark the failing token, and says what it is: it is the refusal of
  // the caller's own text, which names nothing the caller did not send
  @Test
  void aSyntaxErrorSendsItsPositionAndItsMessageInProductionMode() throws Exception {
    final String cypher = "MATCH (e:Entity {name: 'Kissimmee'}\nreturn e";
    final JSONObject cypherBody = errorBodyOf(post("opencypher", cypher));

    assertThat(cypherBody.getString("exception")).isEqualTo(CommandParsingException.class.getName());
    assertThat(cypherBody.getString("detail")).startsWith("Syntax error at line 2:0");
    final JSONObject cypherPosition = cypherBody.getJSONObject("position");
    assertThat(cypherPosition.getInt("line")).isEqualTo(2);
    assertThat(cypherPosition.getInt("column")).isEqualTo(0);
    assertThat(cypherPosition.getInt("length")).isEqualTo("return".length());

    final JSONObject sqlBody = errorBodyOf(post("sql", "SELECT FROM V wher x"));

    assertThat(sqlBody.getString("exception")).isEqualTo(CommandSQLParsingException.class.getName());
    assertThat(sqlBody.getString("detail")).isNotBlank();
    assertThat(sqlBody.getJSONObject("position").getInt("line")).isEqualTo(1);
    assertThat(sqlBody.getJSONObject("position").getInt("column")).isEqualTo(19);
    assertThat(sqlBody.getJSONObject("position").getInt("length")).isEqualTo(1);
  }

  // The server trims the command and the Cypher engine strips comments and EXPLAIN / PROFILE before it parses: the position is
  // still the one in the text the caller sent, which is the text the editor of Studio shows
  @Test
  void thePositionIsInTheTextTheCallerSentNotInWhatTheServerParsed() throws Exception {
    final JSONObject cypher = errorBodyOf(post("opencypher", "\n\n  // look here\n  EXPLAIN MATCH (n RETURN n"));
    final JSONObject cypherPosition = cypher.getJSONObject("position");
    assertThat(cypherPosition.getInt("line")).isEqualTo(4);
    assertThat(cypherPosition.getInt("column")).isEqualTo("  EXPLAIN MATCH (n ".length());
    assertThat(cypherPosition.getInt("length")).isEqualTo("RETURN".length());

    final JSONObject sql = errorBodyOf(post("sql", "\n\n   SELECT FROM V wher x\n\n"));
    assertThat(sql.getJSONObject("position").getInt("line")).isEqualTo(3);
    assertThat(sql.getJSONObject("position").getInt("column")).isEqualTo("   SELECT FROM V wher ".length());
  }

  // The statement a procedure runs from a string fails to parse in that string: no place in the caller's text is the right one
  @Test
  void aSyntaxErrorOfANestedStatementSendsNoPosition() throws Exception {
    final JSONObject body = errorBodyOf(post("opencypher", "CALL apoc.cypher.run('MATCH (n RETURN n', {}) YIELD value RETURN value"));

    // dropped on purpose, and said so: a client must not read the nested coordinates from the message instead
    assertThat(body.has("position")).isTrue();
    assertThat(body.isNull("position")).isTrue();
    // and the text stays concealed: the statement was compiled from a string the engine was handed, which can be stored data (#15765)
    assertThat(body.has("detail")).isFalse();
  }

  // Regression: #15765
  // What does not compile is answered in full in every mode, whatever the language and the endpoint
  @Test
  void aStatementThatDoesNotCompileIsAnsweredInFullInProductionMode() throws Exception {
    assertThat(errorBodyOf(post("opencypher", "RETURN nosuchfn(1)")).getString("detail")).contains("Unknown function 'nosuchfn'");
    assertThat(errorBodyOf(post("opencypher", "CALL no.such.proc()")).getString("detail"))
        .contains("Unknown procedure/function: no.such.proc");
    assertThat(errorBodyOf(post("opencypher", "MATCH (n) RETURN m")).getString("detail")).contains("Variable 'm' not defined");
    // the reporter's reproduction runs it behind EXPLAIN, which the engine strips before it parses
    assertThat(errorBodyOf(post("opencypher", "EXPLAIN MATCH (n RETURN n")).getString("detail")).contains("no viable alternative");
    assertThat(errorBodyOf(post("sql", "SELECT FROM V wher x")).getString("detail")).contains("wher");
  }

  // Regression: #15765
  @Test
  void aStatementThatDoesNotCompileIsAnsweredInFullByTheQueryEndpointsToo() throws Exception {
    final HttpURLConnection get = (HttpURLConnection) new URI(getServerHttpUrl(
        "/api/v1/query/graph/opencypher/" + URLEncoder.encode("MATCH (n) RETURN m", StandardCharsets.UTF_8).replace("+", "%20")))
        .toURL().openConnection();
    get.setRequestMethod("GET");
    get.setRequestProperty("Authorization",
        "Basic " + Base64.getEncoder().encodeToString(("root:" + DEFAULT_PASSWORD_FOR_TESTS).getBytes()));
    assertThat(errorBodyOf(get).getString("detail")).contains("Variable 'm' not defined");
  }

  // Regression: #15765
  // A refusal worded while the statement RUNS can quote what it read: point() names the stored crs, and stays concealed
  @Test
  void aFailureWhileTheStatementRunsStaysConcealedInProductionMode() throws Exception {
    command(0, "CREATE VERTEX TYPE Doc15765");
    command(0, "INSERT INTO Doc15765 SET crs = 'stored-secret-15765'");

    final JSONObject body = errorBodyOf(
        post("opencypher", "MATCH (d:Doc15765) RETURN point({x: 1, y: 2, crs: d.crs, srid: 7203})"));

    assertThat(body.getString("exception")).isEqualTo(CommandSemanticException.class.getName());
    assertThat(body.has("detail")).isFalse();
    assertThat(body.toString()).doesNotContain("stored-secret-15765");
  }

  // Regression: #15765
  // The statement the engine compiles is the script with the closing semicolon the server adds, which the caller's text has not
  @Test
  void aScriptThatDoesNotParseIsAnsweredInFullWithOrWithoutItsClosingSemicolon() throws Exception {
    assertThat(errorBodyOf(post("sqlscript", "SELECT FROM ) V")).getString("detail")).isNotBlank();
    assertThat(errorBodyOf(post("sqlscript", "SELECT FROM ) V;")).getString("detail")).isNotBlank();
  }

  // The server adds the closing semicolon of a script to what it parses, and the caller's text has none
  @Test
  void aScriptWithoutItsClosingSemicolonKeepsThePositionOfTheSyntaxError() throws Exception {
    final JSONObject body = errorBodyOf(post("sqlscript", "\n  SELECT FROM ) V"));

    final JSONObject position = body.getJSONObject("position");
    assertThat(position.getInt("line")).isEqualTo(2);
    assertThat(position.getInt("column")).isEqualTo("  SELECT FROM ".length());
  }

  // The GET endpoint runs the command too: its position is in the text of the URL, as it is for a POST
  @Test
  void aQueryRunByGetSendsThePositionOfItsSyntaxErrorToo() throws Exception {
    final String command = "\n\n  EXPLAIN MATCH (n RETURN n";
    final HttpURLConnection connection = (HttpURLConnection) new URI(getServerHttpUrl(
        "/api/v1/query/graph/opencypher/" + URLEncoder.encode(command, StandardCharsets.UTF_8).replace("+", "%20"))).toURL()
        .openConnection();
    connection.setRequestMethod("GET");
    connection.setRequestProperty("Authorization",
        "Basic " + Base64.getEncoder().encodeToString(("root:" + DEFAULT_PASSWORD_FOR_TESTS).getBytes()));

    final JSONObject position = errorBodyOf(connection).getJSONObject("position");
    assertThat(position.getInt("line")).isEqualTo(3);
    assertThat(position.getInt("column")).isEqualTo("  EXPLAIN MATCH (n ".length());
    assertThat(position.getInt("length")).isEqualTo("RETURN".length());
  }

  // A command the parser accepted and the engine then refused is no syntax error: no position, so Studio keeps its toast
  @Test
  void aFailureThatIsNotASyntaxErrorSendsNoPosition() throws Exception {
    final JSONObject body = errorBodyOf(post("sql", "SELECT FROM NoSuchTypeAnywhere"));

    assertThat(body.has("position")).isFalse();
  }

  private JSONObject errorBodyOf(final HttpURLConnection connection) throws Exception {
    try {
      assertThat(connection.getResponseCode()).isGreaterThanOrEqualTo(400);
      return new JSONObject(FileUtils.readStreamAsString(connection.getErrorStream(), "utf8"));
    } finally {
      connection.disconnect();
    }
  }

  private HttpURLConnection post(final String sqlCommand) throws Exception {
    return post("sql", sqlCommand);
  }

  private HttpURLConnection post(final String language, final String command) throws Exception {
    final HttpURLConnection connection = (HttpURLConnection) new URI(
        getServerHttpUrl("/api/v1/command/graph")).toURL().openConnection();
    connection.setRequestMethod("POST");
    connection.setRequestProperty("Authorization",
        "Basic " + Base64.getEncoder().encodeToString(("root:" + DEFAULT_PASSWORD_FOR_TESTS).getBytes()));
    connection.setRequestProperty("Content-Type", "application/json");
    connection.setDoOutput(true);
    final byte[] payload = new JSONObject().put("language", language).put("command", command).toString()
        .getBytes(StandardCharsets.UTF_8);
    connection.setRequestProperty("Content-Length", Integer.toString(payload.length));
    try (final DataOutputStream wr = new DataOutputStream(connection.getOutputStream())) {
      wr.write(payload);
    }
    connection.connect();
    return connection;
  }

  // Regression: #11875
  // The 400 for an unknown line-protocol precision names the accepted values in production mode too, where the
  // 'detail' of a mapped exception is concealed.
  @Test
  void unknownPrecisionNamesTheAcceptedValuesInProductionMode() throws Exception {
    command(0, "CREATE TIMESERIES TYPE precisionprod TIMESTAMP ts TAGS (host STRING) FIELDS (v DOUBLE)");

    final HttpURLConnection connection = (HttpURLConnection) new URI(
        "http://127.0.0.1:" + getServerHttpPort(0) + "/api/v1/ts/graph/write?precision=sec").toURL().openConnection();
    try {
      connection.setRequestMethod("POST");
      connection.setRequestProperty("Authorization",
          "Basic " + Base64.getEncoder().encodeToString(("root:" + DEFAULT_PASSWORD_FOR_TESTS).getBytes()));
      connection.setRequestProperty("Content-Type", "text/plain");
      connection.setDoOutput(true);
      try (final OutputStream os = connection.getOutputStream()) {
        os.write("precisionprod,host=a v=1 1700000000".getBytes(StandardCharsets.UTF_8));
      }

      assertThat(connection.getResponseCode()).isEqualTo(400);
      final JSONObject json = new JSONObject(FileUtils.readStreamAsString(connection.getErrorStream(), "utf8"));
      assertThat(json.getString("error")).contains("'sec'").contains("ns, us (or u), ms or s");
    } finally {
      connection.disconnect();
    }

    assertThat(executeCommand(0, "sql", "SELECT FROM precisionprod").getJSONObject("result").getJSONArray("records").length())
        .isZero();
  }
}
