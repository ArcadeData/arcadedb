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
import com.arcadedb.query.RunningQuery;
import com.arcadedb.query.sql.executor.QueryAdmissionGate;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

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
import java.util.List;
import java.util.Properties;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeUnit;

import static com.arcadedb.postgres.PostgresWireMessages.messageTypesOf;
import static com.arcadedb.postgres.PostgresWireMessages.readUntilReadyForQuery;
import static com.arcadedb.postgres.PostgresWireMessages.readWireMessage;
import static com.arcadedb.postgres.PostgresWireMessages.sendBind;
import static com.arcadedb.postgres.PostgresWireMessages.sendDescribe;
import static com.arcadedb.postgres.PostgresWireMessages.sendExecute;
import static com.arcadedb.postgres.PostgresWireMessages.sendParse;
import static com.arcadedb.postgres.PostgresWireMessages.sendSync;
import static com.arcadedb.postgres.PostgresWireMessages.sqlStateOf;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

/**
 * A statement the emulated catalog answers is a statement like any other to the connection that sends it: it takes a slot of the
 * query admission gate, it is listed in the server's running statements, a {@code CancelRequest} stops it with
 * {@code 57014 query_canceled} and so does the {@code statement_timeout} of the session, on the simple and the extended protocol.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class PostgresCatalogStatementLimitsIT extends PostgresWireProtocolTestBase {
  private static final String[] MODES = { "simple", "extended" };

  private static final String CATALOG_SQL = "SELECT count(*) AS c FROM pg_class";

  /** Rows enough that reading them takes far longer than the millisecond the timeout tests allow. */
  private static final String MANY_ROWS_SQL =
      "SELECT count(*) AS c FROM (SELECT i FROM generate_series(1, 200000) s(i) WHERE i > 0) pg_rows";

  /** Two equal texts of more than a million characters, compared for each of 100,000 rows: seconds of work when left alone. */
  private static final String LONG_SQL = "SELECT count(*) AS c FROM (SELECT i FROM (SELECT array_to_string(array_agg(j), ',')"
      + " AS a, array_to_string(array_agg(j), ',') AS b FROM generate_series(1, 200000) t(j)) x, generate_series(1, 100000) s(i)"
      + " WHERE i < 0 OR a = b) pg_rows";

  private final QueryAdmissionGate gate = QueryAdmissionGate.getInstance();

  @AfterEach
  @Override
  public void endTest() {
    GlobalConfiguration.QUERY_MAX_CONCURRENT.reset();
    GlobalConfiguration.QUERY_QUEUE_TIMEOUT.reset();
    super.endTest();
  }

  @Test
  void aCatalogStatementTakesAnAdmissionSlot() throws Exception {
    GlobalConfiguration.QUERY_MAX_CONCURRENT.setValue(1);
    GlobalConfiguration.QUERY_QUEUE_TIMEOUT.setValue(0L);

    for (final String mode : MODES) {
      try (final Connection conn = connect(mode); final Statement st = conn.createStatement()) {
        // The test takes the only slot itself, so what the statement does while it is taken does not depend on timing
        try (final QueryAdmissionGate.Ticket ignored = gate.admit()) {
          assertThatThrownBy(() -> st.executeQuery(CATALOG_SQL)).as(mode).isInstanceOf(SQLException.class)
              .satisfies(e -> assertThat(((SQLException) e).getSQLState()).as(mode).isEqualTo("40001"));
        }

        // Every statement gives its slot back: with one slot and no waiting, a leaked one would refuse the next
        for (int i = 0; i < 2; i++)
          try (final ResultSet rs = st.executeQuery(CATALOG_SQL)) {
            assertThat(rs.next()).as(mode).isTrue();
          }
      }
      assertThat(gate.getRunning()).as(mode).isZero();
    }
  }

  @Test
  void aStatementThatOnlyMentionsACatalogNameIsStillRunByTheEngine() throws Exception {
    GlobalConfiguration.QUERY_MAX_CONCURRENT.setValue(1);
    GlobalConfiguration.QUERY_QUEUE_TIMEOUT.setValue(0L);
    getServerDatabase(0, getDatabaseName()).getSchema().getOrCreateDocumentType("CatalogMention");

    int expected = 0;
    for (final String mode : MODES) {
      try (final Connection conn = connect(mode); final Statement st = conn.createStatement()) {
        st.execute("INSERT INTO CatalogMention SET note = 'every pg_ name except the union'");
        try (final ResultSet rs = st.executeQuery("SELECT count(*) AS c FROM CatalogMention WHERE note LIKE '%pg_%'")) {
          assertThat(rs.next()).as(mode).isTrue();
          assertThat(rs.getInt("c")).as(mode).isEqualTo(++expected);
        }
      }
      assertThat(gate.getRunning()).as(mode).isZero();
    }
  }

  @Test
  void theStatementTimeoutAppliesToACatalogStatement() throws Exception {
    for (final String mode : MODES) {
      try (final Connection conn = connect(mode); final Statement st = conn.createStatement()) {
        st.execute("SET statement_timeout = 1");
        assertThatThrownBy(() -> st.executeQuery(MANY_ROWS_SQL)).as(mode).isInstanceOf(SQLException.class)
            .satisfies(e -> assertThat(((SQLException) e).getSQLState()).as(mode).isEqualTo("57014"));

        // The timeout was the statement's, not the connection thread's: without it the same statement is answered
        st.execute("SET statement_timeout = 0");
        try (final ResultSet rs = st.executeQuery(MANY_ROWS_SQL)) {
          assertThat(rs.next()).as(mode).isTrue();
          assertThat(rs.getLong("c")).as(mode).isEqualTo(200_000L);
        }
      }
    }
  }

  @Test
  void theStatementTimeoutAppliesToACatalogStatementWithBoundParameters() throws Exception {
    try (final Connection conn = connect("extended"); final Statement st = conn.createStatement();
        final PreparedStatement query = conn.prepareStatement(
            "SELECT count(*) AS c FROM (SELECT i FROM generate_series(1, 200000) s(i) WHERE i > ?) pg_rows")) {
      query.setInt(1, 0);
      st.execute("SET statement_timeout = 1");
      assertThatThrownBy(query::executeQuery).isInstanceOf(SQLException.class)
          .satisfies(e -> assertThat(((SQLException) e).getSQLState()).isEqualTo("57014"));

      st.execute("SET statement_timeout = 0");
      try (final ResultSet rs = query.executeQuery()) {
        assertThat(rs.next()).isTrue();
        assertThat(rs.getLong("c")).isEqualTo(200_000L);
      }
    }
  }

  @Test
  void aCatalogStatementIsListedAndCanBeCancelled() throws Exception {
    for (final String mode : MODES) {
      try (final Connection conn = connect(mode); final Statement st = conn.createStatement()) {
        final int pid = backendPid(conn);
        final CompletableFuture<Void> running = CompletableFuture.runAsync(() -> {
          try (final ResultSet rs = st.executeQuery(LONG_SQL)) {
            rs.next();
          } catch (final SQLException e) {
            throw new CompletionException(e);
          }
        });

        final RunningQuery entry = awaitRunning(pid, running);
        assertThat(entry.getProtocol()).as(mode).isEqualTo("postgres");
        assertThat(entry.getUser()).as(mode).isEqualTo("root");

        st.cancel();
        assertThatThrownBy(() -> running.get(60, TimeUnit.SECONDS)).as(mode)
            .satisfies(e -> assertThat(sqlStateOfCause(e)).as(mode).isEqualTo("57014"));
        assertThat(entry.awaitEnd(30_000)).as(mode).isTrue();
        assertThat(entry.getOutcome()).as(mode).isEqualTo(RunningQuery.Outcome.TERMINATED);

        // The connection is still there and serves the next statement
        assertThat(backendPid(conn)).as(mode).isEqualTo(pid);
      }
    }
  }

  @Test
  void describeAndExecuteOfACatalogStatementTakeASlotToo() throws Exception {
    GlobalConfiguration.QUERY_MAX_CONCURRENT.setValue(1);
    GlobalConfiguration.QUERY_QUEUE_TIMEOUT.setValue(0L);

    try (final Socket socket = new Socket()) {
      socket.connect(new InetSocketAddress("localhost", getServerPostgresPort()), 5_000);
      socket.setSoTimeout(30_000);
      final DataOutputStream out = new DataOutputStream(socket.getOutputStream());
      final DataInputStream in = new DataInputStream(socket.getInputStream());
      sendStartupMessage(out, "root", getDatabaseName());
      readMessage(in); // AuthenticationCleartextPassword
      sendPasswordMessage(out, DEFAULT_PASSWORD_FOR_TESTS);
      readMessageOfType(in, 'Z');

      // Without parameters: answered at Parse and read again at Execute
      sendParse(out, "answeredAtParse", CATALOG_SQL);
      assertThat(readWireMessage(in).type()).isEqualTo('1');
      sendBind(out, "", "answeredAtParse");
      assertThat(readWireMessage(in).type()).isEqualTo('2');
      try (final QueryAdmissionGate.Ticket ignored = gate.admit()) {
        sendExecute(out, "");
        sendSync(out);
        assertThat(sqlStateOf(readUntilReadyForQuery(in))).as("Execute").isEqualTo("40001");
      }

      // With a parameter: its columns are named at the statement Describe
      sendParse(out, "namedAtDescribe", "SELECT relname FROM pg_class WHERE relname = $1");
      assertThat(readWireMessage(in).type()).isEqualTo('1');
      try (final QueryAdmissionGate.Ticket ignored = gate.admit()) {
        sendDescribe(out, 'S', "namedAtDescribe");
        sendSync(out);
        assertThat(sqlStateOf(readUntilReadyForQuery(in))).as("Describe").isEqualTo("40001");
      }

      // The connection goes on
      sendParse(out, "after", CATALOG_SQL);
      sendBind(out, "", "after");
      sendExecute(out, "");
      sendSync(out);
      final List<Character> types = messageTypesOf(readUntilReadyForQuery(in));
      assertThat(types).contains('D', 'C').doesNotContain('E');
    }
    await().atMost(Duration.ofSeconds(30)).until(() -> gate.getRunning() == 0);
  }

  private RunningQuery awaitRunning(final int pid, final CompletableFuture<Void> running) {
    final RunningQuery[] found = new RunningQuery[1];
    await().atMost(Duration.ofSeconds(60)).pollInterval(Duration.ofMillis(10)).until(() -> {
      for (final RunningQuery q : getServer(0).getRunningQueries().getRunning())
        if (String.valueOf(pid).equals(q.getConnectionId()) && LONG_SQL.equals(q.getText())) {
          found[0] = q;
          return true;
        }
      // a statement that ended without ever being listed fails below rather than waits out the timeout
      return running.isDone();
    });
    assertThat(found[0]).as("the running statement is listed").isNotNull();
    return found[0];
  }

  private static String sqlStateOfCause(final Throwable error) {
    Throwable cause = error;
    while (cause != null && !(cause instanceof SQLException))
      cause = cause.getCause();
    return cause != null ? ((SQLException) cause).getSQLState() : null;
  }

  private static int backendPid(final Connection conn) throws SQLException {
    try (final Statement st = conn.createStatement(); final ResultSet rs = st.executeQuery("SELECT pg_backend_pid() AS pid")) {
      assertThat(rs.next()).isTrue();
      return rs.getInt("pid");
    }
  }

  private Connection connect(final String mode) throws Exception {
    Class.forName("org.postgresql.Driver");
    final Properties props = new Properties();
    props.setProperty("user", "root");
    props.setProperty("password", DEFAULT_PASSWORD_FOR_TESTS);
    props.setProperty("ssl", "false");
    // simple: every statement is a 'Q' message; extended: Parse/Bind/Describe/Execute
    props.setProperty("preferQueryMode", mode);
    return DriverManager.getConnection(getServerPostgresJdbcUrl(), props);
  }
}
