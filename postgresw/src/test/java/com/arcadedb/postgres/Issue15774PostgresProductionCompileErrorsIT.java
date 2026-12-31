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
package com.arcadedb.postgres;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.Database;
import com.arcadedb.server.ArcadeDBServer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.util.List;
import java.util.Map;

import static com.arcadedb.postgres.PostgresWireMessages.WireMessage;
import static com.arcadedb.postgres.PostgresWireMessages.errorFields;
import static com.arcadedb.postgres.PostgresWireMessages.messageTypesOf;
import static com.arcadedb.postgres.PostgresWireMessages.readUntilReadyForQuery;
import static com.arcadedb.postgres.PostgresWireMessages.sendBind;
import static com.arcadedb.postgres.PostgresWireMessages.sendDescribe;
import static com.arcadedb.postgres.PostgresWireMessages.sendExecute;
import static com.arcadedb.postgres.PostgresWireMessages.sendParse;
import static com.arcadedb.postgres.PostgresWireMessages.sendSimpleQuery;
import static com.arcadedb.postgres.PostgresWireMessages.sendSync;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #15774: in production mode the PostgreSQL wire answered a statement that does not compile (a syntax error, an unknown
 * function or procedure, an undefined variable) with the concealment placeholder, where Bolt, HTTP, gRPC and MCP answer it in full
 * since issue #15765. The text is built from the statement the client sent, never from stored data. What fails while the statement
 * RUNS stays concealed, and so does the failure of a statement the engine compiles from a stored value.
 * <p>
 * The statement the engine refuses is the ENGINE text: a SQL literal is rewritten into the lexer's form before it gets there, and
 * the engine of a {@code COPY (query) TO STDOUT} compiles the query inside it.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class Issue15774PostgresProductionCompileErrorsIT extends PostgresWireProtocolTestBase {
  private static final String TYPE   = "Doc15774";
  private static final String SECRET = "secret15774";

  /** How the statement reaches the server: one simple-query message, or the messages of the extended protocol. */
  private enum Protocol {
    SIMPLE {
      @Override
      void send(final DataOutputStream out, final String statement) throws Exception {
        sendSimpleQuery(out, statement);
      }
    },
    /** Parse, Bind, Execute: what a driver sends for a statement whose shape it does not ask for. */
    EXTENDED {
      @Override
      void send(final DataOutputStream out, final String statement) throws Exception {
        sendParse(out, "", statement);
        sendBind(out, "", "");
        sendExecute(out, "");
        sendSync(out);
      }
    },
    /** With the Describe of the portal in front of the Execute, which is where a statement in another language first runs. */
    EXTENDED_DESCRIBED {
      @Override
      void send(final DataOutputStream out, final String statement) throws Exception {
        sendParse(out, "", statement);
        sendBind(out, "", "");
        sendDescribe(out, 'P', "");
        sendExecute(out, "");
        sendSync(out);
      }
    };

    abstract void send(DataOutputStream out, String statement) throws Exception;
  }

  @BeforeEach
  void createStoredValues() {
    final Database database = getServerDatabase(0, getDatabaseName());
    database.command("sql", "CREATE VERTEX TYPE " + TYPE + " IF NOT EXISTS");
    database.command("sql", "CREATE PROPERTY " + TYPE + ".k IF NOT EXISTS STRING");
    database.command("sql", "CREATE INDEX IF NOT EXISTS ON " + TYPE + " (k) UNIQUE");
    database.command("sql", "DELETE FROM " + TYPE);
    // a statement kept as data, which a procedure compiles while the outer statement runs: a syntax error that names the stored text
    database.transaction(() -> database.newVertex(TYPE).set("k", SECRET, "statement", "MATCH (" + SECRET + " RETURN 1").save());
  }

  @ParameterizedTest
  @EnumSource(Protocol.class)
  void sqlSyntaxErrorIsAnsweredInFullInProductionMode(final Protocol protocol) throws Exception {
    final Map<Character, String> error = inProduction(protocol, "SELECT FROM " + TYPE + " wher k = 1");

    assertThat(error.get('C')).isEqualTo("42601");
    assertThat(error.get('M')).startsWith("Syntax error on ").contains("wher");
  }

  /** A backslash in a literal is rewritten for the engine's lexer: the statement the engine refused is not the text on the wire. */
  @ParameterizedTest
  @EnumSource(Protocol.class)
  void sqlSyntaxErrorOfAStatementWhoseLiteralsAreRewrittenIsAnsweredInFull(final Protocol protocol) throws Exception {
    final Map<Character, String> error = inProduction(protocol, "SELECT FROM " + TYPE + " wher k = 'C:\\dir'");

    assertThat(error.get('C')).isEqualTo("42601");
    assertThat(error.get('M')).startsWith("Syntax error on ").contains("wher");
  }

  @ParameterizedTest
  @EnumSource(Protocol.class)
  void sqlScriptSyntaxErrorIsAnsweredInFullInProductionMode(final Protocol protocol) throws Exception {
    final Map<Character, String> error = inProduction(protocol, "{sqlscript}LET a = 1; SELECT FROM ) " + TYPE);

    assertThat(error.get('C')).isEqualTo("42601");
    assertThat(error.get('M')).isNotEqualTo(ArcadeDBServer.CONCEALED_ERROR_MESSAGE).contains(")");
  }

  @ParameterizedTest
  @EnumSource(Protocol.class)
  void cypherSyntaxErrorIsAnsweredInFullInProductionMode(final Protocol protocol) throws Exception {
    final Map<Character, String> error = inProduction(protocol, "{cypher}MATCH (n RETURN n");

    assertThat(error.get('C')).isEqualTo("42601");
    assertThat(error.get('M')).contains("Syntax error at line 1:9").contains("no viable alternative");
  }

  @ParameterizedTest
  @EnumSource(Protocol.class)
  void cypherUnknownFunctionIsAnsweredInFullInProductionMode(final Protocol protocol) throws Exception {
    assertThat(inProduction(protocol, "{cypher}RETURN nosuchfn(1)").get('M')).contains("Unknown function 'nosuchfn'");
  }

  @ParameterizedTest
  @EnumSource(Protocol.class)
  void cypherUnknownProcedureIsAnsweredInFullInProductionMode(final Protocol protocol) throws Exception {
    assertThat(inProduction(protocol, "{opencypher}CALL no.such.proc()").get('M')).contains("Unknown procedure/function: no.such.proc");
  }

  @ParameterizedTest
  @EnumSource(Protocol.class)
  void cypherUndefinedVariableIsAnsweredInFullInProductionMode(final Protocol protocol) throws Exception {
    assertThat(inProduction(protocol, "{cypher}MATCH (n) RETURN m").get('M')).contains("Variable 'm' not defined");
  }

  /** The engine compiles the query inside the COPY, so that is the statement its refusal names. */
  @ParameterizedTest
  @EnumSource(Protocol.class)
  void syntaxErrorOfTheQueryInsideACopyIsAnsweredInFullInProductionMode(final Protocol protocol) throws Exception {
    final Map<Character, String> error = inProduction(protocol, "COPY (SELECT FROM " + TYPE + " wher k = 'C:\\dir') TO STDOUT");

    assertThat(error.get('C')).isEqualTo("42601");
    assertThat(error.get('M')).startsWith("Syntax error on ").contains("wher");
  }

  @ParameterizedTest
  @EnumSource(Protocol.class)
  void cypherRefusalOfTheQueryInsideACopyIsAnsweredInFullInProductionMode(final Protocol protocol) throws Exception {
    assertThat(inProduction(protocol, "{cypher}COPY (MATCH (n) RETURN m) TO STDOUT").get('M')).contains("Variable 'm' not defined");
  }

  /** The SQLSTATE is what a driver branches on: revealing the text changes nothing of it. */
  @ParameterizedTest
  @EnumSource(Protocol.class)
  void theSqlStateIsTheOneOfDevelopmentMode(final Protocol protocol) throws Exception {
    for (final String statement : new String[] { "SELECT FROM " + TYPE + " wher k = 1", "{sqlscript}LET a = 1; SELECT FROM ) " + TYPE,
        "{cypher}MATCH (n RETURN n", "{cypher}RETURN nosuchfn(1)", "{cypher}CALL no.such.proc()", "{cypher}MATCH (n) RETURN m",
        "{cypher}COPY (MATCH (n) RETURN m) TO STDOUT", "COPY (SELECT FROM " + TYPE + " wher k = 1) TO STDOUT" }) {
      final Map<Character, String> development = withMode("development", protocol, statement);
      final Map<Character, String> production = withMode("production", protocol, statement);

      assertThat(production.get('C')).as(statement).isEqualTo(development.get('C'));
      assertThat(development.get('M')).as(statement).isNotEqualTo(ArcadeDBServer.CONCEALED_ERROR_MESSAGE);
    }
  }

  /** A duplicated key names the stored value: a failure of a statement that compiled, concealed as before (issue #8931). */
  @ParameterizedTest
  @EnumSource(Protocol.class)
  void duplicatedKeyStaysConcealedInProductionMode(final Protocol protocol) throws Exception {
    // the backslash makes the engine text differ from the wire text, as in the revealed case above
    final Map<Character, String> error = inProduction(protocol,
        "INSERT INTO " + TYPE + " SET k = '" + SECRET + "', statement = 'C:\\dir'");

    assertThat(error.get('C')).isEqualTo("23505");
    assertThat(error.get('M')).isEqualTo(ArcadeDBServer.CONCEALED_ERROR_MESSAGE);
  }

  /** A failure raised while the statement runs can quote what it read, and stays concealed. */
  @ParameterizedTest
  @EnumSource(Protocol.class)
  void runtimeFailureStaysConcealedInProductionMode(final Protocol protocol) throws Exception {
    final Map<Character, String> error = inProduction(protocol,
        "{cypher}MATCH (d:" + TYPE + ") RETURN point({x: 1, y: 2, crs: d.statement, srid: 7203})");

    assertThat(error.get('M')).isEqualTo(ArcadeDBServer.CONCEALED_ERROR_MESSAGE);
  }

  /** A statement compiled from a stored value is not the client's text: its failure names stored data, and stays concealed. */
  @ParameterizedTest
  @EnumSource(Protocol.class)
  void statementCompiledFromStoredDataStaysConcealedInProductionMode(final Protocol protocol) throws Exception {
    final Map<Character, String> error = inProduction(protocol,
        "{cypher}MATCH (d:" + TYPE + ") CALL apoc.cypher.run(d.statement, {}) YIELD value RETURN value");

    assertThat(error.get('M')).isEqualTo(ArcadeDBServer.CONCEALED_ERROR_MESSAGE);
  }

  /** The same failures in development mode, to prove the two cases above do fail with the stored value in their text. */
  @Test
  void theConcealedFailuresDoQuoteTheStoredValue() throws Exception {
    assertThat(withMode("development", Protocol.SIMPLE,
        "{cypher}MATCH (d:" + TYPE + ") RETURN point({x: 1, y: 2, crs: d.statement, srid: 7203})").get('M')).contains(SECRET);
    assertThat(withMode("development", Protocol.SIMPLE,
        "{cypher}MATCH (d:" + TYPE + ") CALL apoc.cypher.run(d.statement, {}) YIELD value RETURN value").get('M')).contains(SECRET);
  }

  /** A commit has no statement to have compiled: its failure stays concealed (issue #8931). */
  @Test
  void failedCommitStaysConcealedInProductionMode() throws Exception {
    final Map<Character, String> error = withMode("production", (out, in) -> {
      sendSimpleQuery(out, "BEGIN");
      readUntilReadyForQuery(in);
      sendSimpleQuery(out, "INSERT INTO " + TYPE + " SET k = '" + SECRET + "'");
      readUntilReadyForQuery(in);
      sendSimpleQuery(out, "COMMIT");
      return failureOf(readUntilReadyForQuery(in));
    });

    assertThat(error.get('C')).isEqualTo("23505");
    assertThat(error.get('M')).isEqualTo(ArcadeDBServer.CONCEALED_ERROR_MESSAGE);
  }

  /** The refusal leaves the session usable: the next statement of the connection is answered. */
  @ParameterizedTest
  @EnumSource(Protocol.class)
  void theConnectionAnswersTheNextStatementAfterARevealedRefusal(final Protocol protocol) throws Exception {
    final List<Character> next = withMode("production", (out, in) -> {
      protocol.send(out, "{cypher}MATCH (n RETURN n");
      assertThat(failureOf(readUntilReadyForQuery(in)).get('M')).contains("no viable alternative");
      protocol.send(out, "SELECT 1 AS one");
      return messageTypesOf(readUntilReadyForQuery(in));
    });

    assertThat(next).contains('D').doesNotContain('E');
  }

  private Map<Character, String> inProduction(final Protocol protocol, final String statement) throws Exception {
    return withMode("production", protocol, statement);
  }

  private Map<Character, String> withMode(final String mode, final Protocol protocol, final String statement) throws Exception {
    return withMode(mode, (out, in) -> {
      protocol.send(out, statement);
      return failureOf(readUntilReadyForQuery(in));
    });
  }

  private interface WireScript<T> {
    T run(DataOutputStream out, DataInputStream in) throws Exception;
  }

  private <T> T withMode(final String mode, final WireScript<T> script) throws Exception {
    final String previous = getServer(0).getConfiguration().getValueAsString(GlobalConfiguration.SERVER_MODE);
    getServer(0).getConfiguration().setValue(GlobalConfiguration.SERVER_MODE, mode);
    try (final Socket socket = new Socket()) {
      socket.connect(new InetSocketAddress("localhost", getServerPostgresPort()), 2000);
      final DataOutputStream out = new DataOutputStream(socket.getOutputStream());
      final DataInputStream in = new DataInputStream(socket.getInputStream());
      sendStartupMessage(out, "root", getDatabaseName());
      readMessage(in);
      sendPasswordMessage(out, DEFAULT_PASSWORD_FOR_TESTS);
      readMessageOfType(in, 'Z');
      return script.run(out, in);
    } finally {
      getServer(0).getConfiguration().setValue(GlobalConfiguration.SERVER_MODE, previous);
    }
  }

  private static Map<Character, String> failureOf(final List<WireMessage> response) {
    assertThat(messageTypesOf(response)).as("the statement must be refused").contains('E');
    return errorFields(response.stream().filter(m -> m.type() == 'E').findFirst().orElseThrow());
  }
}
