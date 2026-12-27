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

import org.junit.jupiter.api.Test;
import org.postgresql.util.PSQLException;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;

import static com.arcadedb.postgres.PostgresWireMessages.WireMessage;
import static com.arcadedb.postgres.PostgresWireMessages.firstDataRowValue;
import static com.arcadedb.postgres.PostgresWireMessages.messageTypesOf;
import static com.arcadedb.postgres.PostgresWireMessages.readUntilReadyForQuery;
import static com.arcadedb.postgres.PostgresWireMessages.sendBind;
import static com.arcadedb.postgres.PostgresWireMessages.sendExecute;
import static com.arcadedb.postgres.PostgresWireMessages.sendParse;
import static com.arcadedb.postgres.PostgresWireMessages.sendSimpleQuery;
import static com.arcadedb.postgres.PostgresWireMessages.sendSync;
import static com.arcadedb.postgres.PostgresWireMessages.sqlStateOf;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;

/**
 * A value the client writes into the text of a {@code {cypher}} or {@code {gremlin}} statement as a PostgreSQL literal is the value
 * the engine reads, whatever {@code standard_conforming_strings} is and whichever protocol carries the statement.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class PostgresLanguageLiteralsIT extends PostgresWireProtocolTestBase {
  private static final String[] VALUES = { "\\' //", "\\' '", "x\\' y //", "\\') //", "\\u0027 //", "it's", "C:\\new\\", "a\nb\\nc", "''", "\\", "$x ${y} \"q\" `t`; -- /* #",
      "E'x'" };

  @Test
  void aBoundValueIsMatchedAsItIs() throws Exception {
    try (final Connection conn = connect(true)) {
      createPeople(conn);
      for (final String setting : new String[] { "on", "off" }) {
        try (final Statement st = conn.createStatement()) {
          st.execute("SET standard_conforming_strings = " + setting);
        }
        for (final String value : VALUES) {
          final String label = setting + " " + value;
          for (final String query : new String[] { "{cypher}MATCH (n:LitPerson) WHERE n.name = ? RETURN n.name AS name",
              "{opencypher}MATCH (n:LitPerson) /* it's */ WHERE \"o'k\" <> n.name AND n.name = ? RETURN n.name AS name" })
            assertThat(read(conn, query, value)).as("%s: %s", label, query).isEmpty();

          try (final PreparedStatement ps = conn.prepareStatement("{cypher}CREATE (n:LitPerson {name: ?})")) {
            ps.setString(1, value);
            ps.execute();
          }
          assertThat(read(conn, "SELECT name FROM LitPerson WHERE name = ?", value)).as(label).containsExactly(value);
          assertThat(read(conn, "{cypher}MATCH (n:LitPerson) WHERE n.name = ? RETURN n.name AS name", value)).as(label)
              .containsExactly(value);
          // pgjdbc writes (E'...'), and gremlin-lang takes no parenthesis there: the form psycopg2 writes
          final String literal = " E'" + value.replace("\\", "\\\\").replace("'", "''").replace("?", "??") + "'";
          assertThat(read(conn, "{gremlin}g.V().hasLabel('LitPerson').has('name'," + literal + ").values('name')")).as(label)
              .containsExactly(value);
          try (final PreparedStatement ps = conn.prepareStatement("DELETE FROM LitPerson WHERE name = ?")) {
            ps.setString(1, value);
            assertThat(ps.executeUpdate()).as(label).isEqualTo(1);
          }
          assertThat(count(conn)).as(label).isEqualTo(2);
        }
      }
    }
  }

  /** pgjdbc spells a value with a backslash {@code E'...'}; other clients, libpq's PQescapeStringConn among them, spell it plain. */
  @Test
  void aPlainLiteralIsMatchedAsItIs() throws Exception {
    for (final boolean simple : new boolean[] { true, false })
      try (final Connection conn = connect(simple)) {
        createPeople(conn);
        for (final String setting : new String[] { "on", "off" }) {
          try (final Statement st = conn.createStatement()) {
            st.execute("SET standard_conforming_strings = " + setting);
          }
          for (final String value : VALUES) {
            final String label = setting + " " + value;
            final String literal = "'" + ("on".equals(setting) ? value : value.replace("\\", "\\\\")).replace("'", "''") + "'";
            assertThat(read(conn, "{cypher}RETURN " + literal + " AS name")).as(label).containsExactly(value);
            assertThat(read(conn, "{gremlin}g.inject(" + literal + ")")).as(label).containsExactly(value);
            assertThat(read(conn, "{cypher}MATCH (n:LitPerson) WHERE n.name = " + literal + " RETURN n.name AS name")).as(label).isEmpty();
            assertThat(read(conn, "{gremlin}g.V().hasLabel('LitPerson').has('name', " + literal + ").values('name')")).as(label).isEmpty();
          }
        }
        assertThat(count(conn)).isEqualTo(2);
      }
  }

  @Test
  void anEscapeStringIsReadOnBothProtocols() throws Exception {
    for (final boolean simple : new boolean[] { true, false })
      try (final Connection conn = connect(simple)) {
        createPeople(conn);
        for (final String value : VALUES) {
          final String literal = " E'" + value.replace("\\", "\\\\").replace("'", "''").replace("?", "??") + "'";
          assertThat(read(conn, "{cypher}RETURN" + literal + " AS name")).containsExactly(value);
          assertThat(read(conn, "{cypher}MATCH (n:LitPerson) WHERE n.name =" + literal + " RETURN n.name AS name")).isEmpty();
          assertThat(read(conn, "{gremlin}g.inject(" + literal + ")")).containsExactly(value);
        }
        // a plain literal: the backslash is an ordinary character, and the double-quoted string keeps Cypher's own escapes
        assertThat(read(conn, "{cypher}RETURN 'a\\nb' + \"\\n\" + E'\\n' AS name")).containsExactly("a\\nb\n\n");
        assertThatThrownBy(() -> read(conn, "{cypher}RETURN 'it\\' AS a, s' AS name")).isInstanceOf(PSQLException.class)
            .satisfies(e -> assertThat(((SQLException) e).getSQLState()).isEqualTo("42601"));
        assertThat(count(conn)).isEqualTo(2);
      }
  }

  @Test
  void statementsWithoutABackslashInALiteralAnswerAsBefore() throws Exception {
    for (final boolean simple : new boolean[] { true, false })
      try (final Connection conn = connect(simple)) {
        createPeople(conn);
        assertThat(read(conn, "{cypher}MATCH (n:LitPerson)--(m) // it's\n WHERE n.name = 'alice' RETURN m.name AS name")).containsExactly("bob");
        assertThat(read(conn, "{cypher}MATCH (n:LitPerson) WHERE n.name STARTS WITH \"al\" AND n.name <> 'x' RETURN n.name AS `its`"))
            .containsExactly("alice");
        assertThat(read(conn, "{gremlin}g.V().has('LitPerson', 'name', 'alice').out('LitKnows').values('name')")).containsExactly("bob");
      }
  }

  @Test
  void aStatementAmongSeveralAndACopiedQueryEndWhereTheirTokensEnd() throws Exception {
    try (final Connection conn = connect(true)) {
      createPeople(conn);
    }
    onRawConnection((out, in) -> {
      sendSimpleQuery(out, "SELECT 1 AS one; {cypher}MATCH (n:LitPerson) WHERE \"a\\\"\" <> n.name AND n.name = '\"; {cypher}RETURN 7 AS x //' "
          + "RETURN n.name AS name; {cypher}RETURN 'last;' AS name");
      final List<WireMessage> answered = readUntilReadyForQuery(in);
      assertThat(messageTypesOf(answered)).doesNotContain('E');
      assertThat(messageTypesOf(answered).stream().filter(t -> t == 'C').count()).isEqualTo(3);
      assertThat(firstDataRowValue(answered.subList(messageTypesOf(answered).lastIndexOf('T'), answered.size()))).isEqualTo("last;");

      sendSimpleQuery(out, "{cypher}COPY (MATCH (n:LitPerson)--(m) WHERE n.name = 'alice' AND \"a\\\")'\" <> n.name AND m.name <> '\\'') //' "
          + "RETURN m.name AS name) TO STDOUT");
      final List<WireMessage> copied = readUntilReadyForQuery(in);
      assertThat(messageTypesOf(copied)).contains('d').doesNotContain('E');
      assertThat(messageTypesOf(copied).stream().filter(t -> t == 'd').count()).isEqualTo(1);
    });
  }

  @Test
  void aPreparedStatementKeepsTheRulesItWasParsedWith() throws Exception {
    onRawConnection((out, in) -> {
      sendParse(out, "on", "{cypher}RETURN 'a\\nb' AS v");
      sendSync(out);
      assertThat(messageTypesOf(readUntilReadyForQuery(in))).containsExactly('1', 'Z');
      sendSimpleQuery(out, "SET standard_conforming_strings = off");
      readUntilReadyForQuery(in);
      sendParse(out, "off", "{cypher}RETURN 'a\\nb' AS v");
      sendSync(out);
      readUntilReadyForQuery(in);

      assertThat(execute(out, in, "on")).isEqualTo("a\\nb");
      assertThat(execute(out, in, "off")).isEqualTo("a\nb");

      // the whole message is read with the setting it was received under
      sendSimpleQuery(out, "SET standard_conforming_strings = on; {cypher}RETURN 'a\\nb' AS v");
      assertThat(firstDataRowValue(readUntilReadyForQuery(in))).isEqualTo("a\nb");
      sendSimpleQuery(out, "{cypher}RETURN 'a\\nb' AS v");
      assertThat(firstDataRowValue(readUntilReadyForQuery(in))).isEqualTo("a\\nb");
    });
  }

  /** A text whose literals cannot be read is refused as any other statement: once, and not at all in a pipeline that has failed. */
  @Test
  void aParseWithAnUnterminatedLiteralKeepsTheConnectionInStep() throws Exception {
    onRawConnection((out, in) -> {
      sendParse(out, "", "{cypher}RETURN 'open AS v");
      sendSync(out);
      final List<WireMessage> refused = readUntilReadyForQuery(in);
      assertThat(messageTypesOf(refused)).containsExactly('E', 'Z');
      assertThat(sqlStateOf(refused)).isEqualTo("42601");

      sendParse(out, "", "SELEC FROM nowhere");
      sendParse(out, "", "{cypher}RETURN 'open AS v");
      sendSync(out);
      assertThat(messageTypesOf(readUntilReadyForQuery(in))).containsExactly('E', 'Z');

      sendSimpleQuery(out, "BEGIN; SELEC FROM nowhere");
      readUntilReadyForQuery(in);
      sendParse(out, "", "{cypher}RETURN 'open AS v");
      sendSync(out);
      final List<WireMessage> aborted = readUntilReadyForQuery(in);
      assertThat(messageTypesOf(aborted)).containsExactly('E', 'Z');
      assertThat(sqlStateOf(aborted)).isEqualTo("25P02");
      sendSimpleQuery(out, "ROLLBACK");
      readUntilReadyForQuery(in);

      sendSimpleQuery(out, "{cypher}RETURN 'closed' AS v");
      assertThat(firstDataRowValue(readUntilReadyForQuery(in))).isEqualTo("closed");
    });
  }

  @Test
  void aRefusedParseLeavesNoUnnamedStatementBehind() throws Exception {
    onRawConnection((out, in) -> {
      for (final String refused : new String[] { "{cypher}RETURN 'open AS v", "{nolanguage}RETURN 1" }) {
        sendParse(out, "", "{cypher}RETURN 'previous' AS v");
        sendParse(out, "named", "{cypher}RETURN 'named' AS v");
        sendSync(out);
        assertThat(messageTypesOf(readUntilReadyForQuery(in))).containsExactly('1', '1', 'Z');

        // discarded with the rest of a pipeline that failed: it replaces nothing
        sendBind(out, "", "missing");
        sendParse(out, "", refused);
        sendSync(out);
        assertThat(messageTypesOf(readUntilReadyForQuery(in))).containsExactly('E', 'Z');
        assertThat(execute(out, in, "")).isEqualTo("previous");

        sendParse(out, "", refused);
        sendSync(out);
        assertThat(messageTypesOf(readUntilReadyForQuery(in))).as(refused).containsExactly('E', 'Z');
        sendBind(out, "", "");
        sendExecute(out, "");
        sendSync(out);
        final List<WireMessage> gone = readUntilReadyForQuery(in);
        assertThat(messageTypesOf(gone)).as(refused).containsExactly('E', 'Z');
        assertThat(sqlStateOf(gone)).isEqualTo("26000");

        assertThat(execute(out, in, "named")).isEqualTo("named");
        sendSimpleQuery(out, "DEALLOCATE named");
        readUntilReadyForQuery(in);
      }
    });
  }

  private static String execute(final DataOutputStream out, final DataInputStream in, final String statement) throws Exception {
    sendBind(out, "", statement);
    sendExecute(out, "");
    sendSync(out);
    return firstDataRowValue(readUntilReadyForQuery(in));
  }

  private static void createPeople(final Connection conn) throws SQLException {
    try (final Statement st = conn.createStatement()) {
      st.execute("CREATE VERTEX TYPE LitPerson IF NOT EXISTS");
      st.execute("CREATE EDGE TYPE LitKnows IF NOT EXISTS");
      st.execute("DELETE FROM LitPerson");
      st.execute("{cypher}CREATE (:LitPerson {name: 'alice'})-[:LitKnows]->(:LitPerson {name: 'bob'})");
    }
  }

  private static List<String> read(final Connection conn, final String query, final String... values) throws SQLException {
    try (final PreparedStatement ps = conn.prepareStatement(query)) {
      for (int i = 0; i < values.length; i++)
        ps.setString(i + 1, values[i]);
      final List<String> rows = new ArrayList<>();
      try (final ResultSet rs = ps.executeQuery()) {
        while (rs.next())
          rows.add(rs.getString(1));
      }
      return rows;
    }
  }

  private static int count(final Connection conn) throws SQLException {
    return Integer.parseInt(read(conn, "SELECT count(*) AS c FROM LitPerson").get(0));
  }

  private interface RawConnectionTest {
    void run(DataOutputStream out, DataInputStream in) throws Exception;
  }

  private void onRawConnection(final RawConnectionTest test) throws Exception {
    try (final Socket socket = new Socket()) {
      socket.connect(new InetSocketAddress("localhost", getServerPostgresPort()), 2000);
      final DataOutputStream out = new DataOutputStream(socket.getOutputStream());
      final DataInputStream in = new DataInputStream(socket.getInputStream());
      sendStartupMessage(out, "root", getDatabaseName());
      readMessage(in); // AuthenticationCleartextPassword
      sendPasswordMessage(out, DEFAULT_PASSWORD_FOR_TESTS);
      readMessageOfType(in, 'Z');

      assertTimeoutPreemptively(Duration.ofSeconds(30), () -> test.run(out, in));
    }
  }

  private Connection connect(final boolean simpleQueryMode) throws SQLException {
    final Properties props = new Properties();
    props.setProperty("user", "root");
    props.setProperty("password", DEFAULT_PASSWORD_FOR_TESTS);
    props.setProperty("ssl", "false");
    // A hang detector: a reply the server never sends fails the test instead of stalling the build
    props.setProperty("socketTimeout", "30");
    if (simpleQueryMode)
      // pgjdbc interpolates the bound values into the statement text, escaped as string literals
      props.setProperty("preferQueryMode", "simple");
    return DriverManager.getConnection(getServerPostgresJdbcUrl(), props);
  }
}
