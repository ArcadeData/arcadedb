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
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.ArcadeDBServer;
import com.arcadedb.server.security.ServerSecurity;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.postgresql.geometric.PGpoint;
import org.postgresql.util.PGobject;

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
import java.util.Map;
import java.util.Properties;

import static com.arcadedb.postgres.PostgresWireMessages.WireMessage;
import static com.arcadedb.postgres.PostgresWireMessages.errorFields;
import static com.arcadedb.postgres.PostgresWireMessages.messageTypesOf;
import static com.arcadedb.postgres.PostgresWireMessages.readUntilReadyForQuery;
import static com.arcadedb.postgres.PostgresWireMessages.sendBind;
import static com.arcadedb.postgres.PostgresWireMessages.sendExecute;
import static com.arcadedb.postgres.PostgresWireMessages.sendParse;
import static com.arcadedb.postgres.PostgresWireMessages.sendParseWithTypes;
import static com.arcadedb.postgres.PostgresWireMessages.sendSimpleQuery;
import static com.arcadedb.postgres.PostgresWireMessages.sendSync;
import static com.arcadedb.postgres.PostgresWireMessages.sqlStateOf;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowableOfType;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;

/**
 * How errors are reported over the PostgreSQL wire protocol: the SQLSTATE a constraint violation is answered with, and
 * what a server in production mode conceals from the client.
 */
class PostgresErrorReportingIT extends PostgresWireProtocolTestBase {

  /*
   * Issue #11314, end to end: the refusals of the issue's own repro reach pgjdbc with the SQLSTATE PostgreSQL answers the same
   * refusal with, on both query modes, where they all came back {@code 22023} and an unknown function {@code XX000}. The controls
   * the issue recorded as already right keep their codes.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  // Regression: #11314
  @ParameterizedTest
  @ValueSource(strings = { "extended", "simple" })
  @DisplayName("[#11314] a violated constraint, a refused conversion and an unknown function answer PostgreSQL's SQLSTATEs")
  void everyRefusalAnswersPostgresSqlState(final String queryMode) throws Exception {
    try (final Connection conn = connect(queryMode); final Statement st = conn.createStatement()) {
      st.execute("CREATE DOCUMENT TYPE Ty IF NOT EXISTS");
      st.execute("CREATE PROPERTY Ty.i IF NOT EXISTS INTEGER (mandatory true, min 1, max 10)");
      st.execute("CREATE PROPERTY Ty.nn IF NOT EXISTS STRING (notnull true)");
      st.execute("CREATE PROPERTY Ty.rx IF NOT EXISTS STRING (regexp '[a-z]+')");
      st.execute("CREATE PROPERTY Ty.mx IF NOT EXISTS STRING (max 3)");
      st.execute("CREATE PROPERTY Ty.d IF NOT EXISTS DATE");
      st.execute("CREATE INDEX IF NOT EXISTS ON Ty (nn) UNIQUE");

      final String[][] cases = {
          { "INSERT INTO Ty SET i = 1, nn = null", "23502" },              // not_null_violation
          { "INSERT INTO Ty SET nn = 'm'", "23502" },                     // MANDATORY: not_null_violation
          { "INSERT INTO Ty SET i = 11, nn = 'a'", "23514" },             // check_violation
          { "INSERT INTO Ty SET i = 1, nn = 'b', rx = 'ABC'", "23514" },  // check_violation
          { "INSERT INTO Ty SET i = 1, nn = 'c', mx = 'abcdef'", "22001" }, // string_data_right_truncation
          { "INSERT INTO Ty SET i = 'abc', nn = 'd'", "22P02" },          // invalid_text_representation
          { "INSERT INTO Ty SET i = 99999999999, nn = 'e'", "22003" },    // numeric_value_out_of_range
          { "INSERT INTO Ty SET i = 1, nn = 'f', d = 'notadate'", "22007" }, // invalid_datetime_format
          { "SELECT foo(1)", "42883" },                                   // undefined_function
          { "SELECT now()", "42883" },                                    // undefined_function
          // the controls the issue recorded as already right
          { "SELECT 1 / 0", "22012" },                                    // division_by_zero
          { "SELECT FROM NoSuchType", "42P01" } };                        // undefined_table

      for (final String[] c : cases) {
        final SQLException refused = catchThrowableOfType(SQLException.class, () -> st.execute(c[0]));
        assertThat((Throwable) refused).as("%s [%s] was not refused", c[0], queryMode).isNotNull();
        assertThat(refused.getSQLState()).as("%s [%s]: %s", c[0], queryMode, refused.getMessage()).isEqualTo(c[1]);
      }

      st.execute("INSERT INTO Ty SET i = 1, nn = 'dup'");
      final SQLException duplicate = catchThrowableOfType(SQLException.class, () -> st.execute("INSERT INTO Ty SET i = 2, nn = 'dup'"));
      assertThat(duplicate.getSQLState()).isEqualTo("23505"); // unique_violation
    }
  }

  // Regression: #11314
  /**
   * A bound parameter declared DATE or TIMESTAMP whose text is no date is the client's value, answered {@code 22007}
   * invalid_datetime_format at the Bind, as the same text written into the statement is. Its parse failure reached the wire raw
   * and was answered {@code XX000} internal_error.
   */
  @Test
  @DisplayName("[#11314] a DATE or TIMESTAMP parameter whose text is no date is refused with 22007 at the Bind")
  void anUnparsableTemporalParameterIsInvalidDatetimeFormat() throws Exception {
    try (final Socket socket = new Socket()) {
      socket.connect(new InetSocketAddress("localhost", getServerPostgresPort()), 2000);
      final DataOutputStream out = new DataOutputStream(socket.getOutputStream());
      final DataInputStream in = new DataInputStream(socket.getInputStream());
      sendStartupMessage(out, "root", getDatabaseName());
      readMessage(in); // AuthenticationCleartextPassword
      sendPasswordMessage(out, DEFAULT_PASSWORD_FOR_TESTS);
      readMessageOfType(in, 'Z');

      assertTimeoutPreemptively(Duration.ofSeconds(30), () -> {
        for (final int typeOid : new int[] { 1082, 1114 }) { // date, timestamp
          sendParseWithTypes(out, "", "SELECT ? AS d", typeOid);
          sendBind(out, "", "", "notadate");
          sendExecute(out, "");
          sendSync(out);
          final List<WireMessage> answer = readUntilReadyForQuery(in);
          assertThat(sqlStateOf(answer)).as("type oid %s", typeOid).isEqualTo("22007");
        }
      });
    }
  }

  // Regression: #12312
  /**
   * A parameter pgjdbc binds under an OID the wire does not decode - a {@code PGpoint} is bound as {@code point}, OID 600 - is a
   * type this server does not implement, answered {@code 0A000} feature_not_supported as PostgreSQL answers what it does not
   * implement. It was {@code XX000} internal_error, which tells the client the server broke.
   */
  @Test
  @DisplayName("[#12312] a parameter of a type the wire does not decode is refused with 0A000 through pgjdbc")
  void anUnsupportedParameterTypeIsFeatureNotSupportedThroughPgjdbc() throws Exception {
    try (final Connection conn = connect("extended");
        final PreparedStatement ps = conn.prepareStatement("SELECT ? AS p")) {
      ps.setObject(1, new PGpoint(1, 2));
      final SQLException refused = catchThrowableOfType(SQLException.class, ps::executeQuery);
      assertThat((Throwable) refused).as("the query must be refused").isNotNull();
      assertThat(refused.getSQLState()).as(refused.getMessage()).isEqualTo("0A000");
      assertThat(refused.getMessage()).contains("600");

      // the connection is still usable: the refusal is an ordinary ErrorResponse, not a broken channel
      try (final Statement st = conn.createStatement(); final ResultSet rs = st.executeQuery("SELECT 1 AS one")) {
        assertThat(rs.next()).isTrue();
      }
    }
  }

  // Regression: #12312
  /**
   * The same refusal on the raw wire, for both an OID decoded in neither format ({@code money}, 790) and in production mode: the
   * text is the protocol layer's own, naming only the OID the client sent, so it is not concealed - the client can act on it.
   */
  @Test
  @DisplayName("[#12312] an unsupported parameter OID keeps 0A000 and its explanation in production mode")
  void anUnsupportedParameterTypeKeepsItsExplanationInProductionMode() throws Exception {
    final Map<Character, String> error = withMode("production", (out, in) -> {
      sendParseWithTypes(out, "", "SELECT ? AS m", 790);
      sendBind(out, "", "", "12.34");
      sendExecute(out, "");
      sendSync(out);
      return failureOf(readUntilReadyForQuery(in));
    });

    assertThat(error.get('C')).isEqualTo("0A000");
    assertThat(error.get('M')).contains("790").isNotEqualTo(ArcadeDBServer.CONCEALED_ERROR_MESSAGE);
  }

  // Regression: #14424
  /**
   * A parameter value that is no value of its type ({@code x} bound as a {@code bool}, OID 16) is the client's mistake: it keeps
   * {@code 22P02} and its explanation in production mode, where it used to be concealed and logged as a server fault. The text
   * holds nothing but what the client sent.
   */
  @Test
  @DisplayName("[#14424] a malformed parameter value keeps 22P02 and its explanation in production mode")
  void aMalformedParameterValueKeepsItsExplanationInProductionMode() throws Exception {
    final Map<Character, String> error = withMode("production", (out, in) -> {
      sendParseWithTypes(out, "", "SELECT ? AS b", 16);
      sendBind(out, "", "", "x");
      sendExecute(out, "");
      sendSync(out);
      return failureOf(readUntilReadyForQuery(in));
    });

    assertThat(error.get('C')).isEqualTo("22P02");
    assertThat(error.get('M')).isNotEqualTo(ArcadeDBServer.CONCEALED_ERROR_MESSAGE);
  }

  // Regression: #14424
  /**
   * A refused value is echoed in the message, and a value can hold a NUL. Every field of an ErrorResponse ends at its first NUL
   * and the response ends at a NUL where a field should start, so the echo cut the severity and the SQLSTATE off: the client
   * was left with an error of no code.
   */
  @Test
  @DisplayName("[#14424] a NUL in a refused parameter value does not cut the SQLSTATE off the ErrorResponse")
  void aNulInARefusedValueDoesNotEndTheErrorResponse() throws Exception {
    final Map<Character, String> error = withMode("production", (out, in) -> {
      sendParseWithTypes(out, "", "SELECT ? AS u", 2950);
      sendBind(out, "", "", "1\0\0");
      sendExecute(out, "");
      sendSync(out);
      return failureOf(readUntilReadyForQuery(in));
    });

    assertThat(error.get('C')).isEqualTo("22P02");
    assertThat(error.get('S')).isEqualTo("ERROR");
    assertThat(error.get('M')).contains("uuid").contains("1\\0\\0");
  }

  private static final String ROW_TYPE = "comp13978";

  // Regression: #13978
  /**
   * pgjdbc binds a {@code PGobject} under the OID pg_type answers for its type name, here the row type of a relation (issue
   * #10873). The wire does not decode a composite, so the Bind is refused with {@code 0A000}, and the refusal names the row type
   * as pg_type does, besides the OID: it named only the OID.
   */
  @Test
  @DisplayName("[#13978] a parameter bound under a relation's row type is refused naming both the OID and the row type")
  void aRowTypeParameterIsRefusedNamingTheRowType() throws Exception {
    final long oid = rowTypeOid();
    try (final Connection conn = connect("extended");
        final PreparedStatement ps = conn.prepareStatement("SELECT ? AS p")) {
      final PGobject value = new PGobject();
      value.setType(ROW_TYPE);
      value.setValue("(1)");
      ps.setObject(1, value);
      final SQLException refused = catchThrowableOfType(SQLException.class, ps::executeQuery);
      assertThat((Throwable) refused).as("the query must be refused").isNotNull();
      assertThat(refused.getSQLState()).as(refused.getMessage()).isEqualTo("0A000");
      assertThat(refused.getMessage()).contains("OID " + oid).contains("row type " + ROW_TYPE);
    }
  }

  // Regression: #13978
  /**
   * The same refusal on the raw wire in production mode: the row type's name is one pg_type hands the same user, so the
   * explanation is not concealed.
   */
  @Test
  @DisplayName("[#13978] a row-type parameter OID keeps 0A000 and the row type's name in production mode")
  void aRowTypeParameterKeepsItsNameInProductionMode() throws Exception {
    final long oid = rowTypeOid();
    final Map<Character, String> error = withMode("production", (out, in) -> {
      sendParseWithTypes(out, "", "SELECT ? AS p", (int) oid);
      sendBind(out, "", "", "(1)");
      sendExecute(out, "");
      sendSync(out);
      return failureOf(readUntilReadyForQuery(in));
    });

    assertThat(error.get('C')).isEqualTo("0A000");
    assertThat(error.get('M')).endsWith("Parameter type with OID " + oid + " (row type " + ROW_TYPE + ") is not supported");
  }

  // Regression: #13978
  /**
   * A user who may not read the relation is not told its name: pg_type leaves its row type out for that user, so the refusal
   * names only the OID, exactly as for an OID that is no type at all.
   */
  @Test
  @DisplayName("[#13978] a row-type parameter OID of a relation the user cannot read names only the OID")
  void aRowTypeOfAnUnreadableRelationIsNotNamed() throws Exception {
    final long oid = rowTypeOid();
    final ServerSecurity security = getServer(0).getSecurity();
    final String group = "noread13978";
    final String user = "noread13978";
    final String password = "noread13978-secret";
    security.saveGroup(getDatabaseName(), group, new JSONObject().put("access", new JSONArray())
        .put("types", new JSONObject().put("*", new JSONObject().put("access", new JSONArray()))));
    security.createUser(new JSONObject().put("name", user).put("password", security.encodePassword(password))
        .put("databases", new JSONObject().put(getDatabaseName(), new JSONArray(new String[] { group }))));
    try (final Socket socket = new Socket()) {
      socket.connect(new InetSocketAddress("localhost", getServerPostgresPort()), 2000);
      final DataOutputStream out = new DataOutputStream(socket.getOutputStream());
      final DataInputStream in = new DataInputStream(socket.getInputStream());
      sendStartupMessage(out, user, getDatabaseName());
      readMessage(in);
      sendPasswordMessage(out, password);
      readMessageOfType(in, 'Z');

      sendParseWithTypes(out, "", "SELECT ? AS p", (int) oid);
      sendBind(out, "", "", "(1)");
      sendExecute(out, "");
      sendSync(out);
      final Map<Character, String> error = failureOf(readUntilReadyForQuery(in));
      assertThat(error.get('C')).isEqualTo("0A000");
      assertThat(error.get('M')).endsWith("Parameter type with OID " + oid + " is not supported");
    } finally {
      security.dropUser(user);
      security.deleteGroup(getDatabaseName(), group);
    }
  }

  /** Creates the relation of the row-type tests and answers its row type's OID, read from pg_type as a client reads it. */
  private long rowTypeOid() throws Exception {
    try (final Connection conn = connect("extended"); final Statement st = conn.createStatement()) {
      st.execute("CREATE DOCUMENT TYPE " + ROW_TYPE + " IF NOT EXISTS");
      try (final ResultSet rs = st.executeQuery("SELECT oid FROM pg_catalog.pg_type WHERE typname = '" + ROW_TYPE + "'")) {
        assertThat(rs.next()).as("pg_type lists the row type of " + ROW_TYPE).isTrue();
        return rs.getLong(1);
      }
    }
  }

  private Connection connect(final String queryMode) throws Exception {
    Class.forName("org.postgresql.Driver");
    final Properties props = new Properties();
    props.setProperty("user", "root");
    props.setProperty("password", DEFAULT_PASSWORD_FOR_TESTS);
    props.setProperty("ssl", "false");
    props.setProperty("preferQueryMode", queryMode);
    return DriverManager.getConnection(getServerPostgresJdbcUrl(), props);
  }

  /*
   * Regression test for issue #8931: the PostgreSQL wire protocol answered every failure with the raw exception message
   * in the {@code M} field of the ErrorResponse, so in production mode a duplicated-key failure handed any authenticated
   * database user the stored key value, which the HTTP and gRPC surfaces replace with a placeholder. The SQLSTATE in
   * {@code C} stays, because it is the bounded part a driver acts on.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  private static final String TYPE   = "Issue8931Unique";
  private static final String SECRET = "already-there-8931";

  // Regression: #8931
  @Test
  void simpleQueryDuplicatedKeyIsConcealedInProductionMode() throws Exception {
    final Map<Character, String> error = withMode("production", (out, in) -> {
      prepare(out, in);
      sendSimpleQuery(out, "INSERT INTO " + TYPE + " SET k = '" + SECRET + "'");
      return failureOf(readUntilReadyForQuery(in));
    });

    assertThat(error.get('C')).isEqualTo("23505");
    assertThat(error.get('M')).isEqualTo(ArcadeDBServer.CONCEALED_ERROR_MESSAGE);
  }

  // Regression: #8931
  @Test
  void extendedProtocolDuplicatedKeyIsConcealedInProductionMode() throws Exception {
    final Map<Character, String> error = withMode("production", (out, in) -> {
      prepare(out, in);
      sendParse(out, "", "INSERT INTO " + TYPE + " SET k = '" + SECRET + "'");
      sendBind(out, "", "");
      sendExecute(out, "");
      sendSync(out);
      return failureOf(readUntilReadyForQuery(in));
    });

    assertThat(error.get('C')).isEqualTo("23505");
    assertThat(error.get('M')).isEqualTo(ArcadeDBServer.CONCEALED_ERROR_MESSAGE);
  }

  // Regression: #8931
  @Test
  void failedCommitIsConcealedInProductionMode() throws Exception {
    final Map<Character, String> error = withMode("production", (out, in) -> {
      prepare(out, in);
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

  // Regression: #8931, #15774
  /**
   * A statement that does not parse is refused with text built from the statement the client sent, never from a stored value, so
   * production mode answers it in full, as every other surface does since issue #15765. It was concealed with the rest by the fix
   * of #8931, which left the client to guess what to correct (issue #15774). The duplicated key and the failed commit above, which
   * name what is stored, stay concealed.
   */
  @Test
  void syntaxErrorKeepsItsSqlStateAndItsText() throws Exception {
    final Map<Character, String> error = withMode("production", (out, in) -> {
      prepare(out, in);
      sendSimpleQuery(out, "SELEC FROM WHERE");
      return failureOf(readUntilReadyForQuery(in));
    });

    assertThat(error.get('C')).isEqualTo("42601");
    assertThat(error.get('M')).startsWith("Syntax error on executing query: ").contains("SELEC")
        .isNotEqualTo(ArcadeDBServer.CONCEALED_ERROR_MESSAGE);
  }

  // Regression: #8931
  @Test
  void developmentModeKeepsTheFullMessage() throws Exception {
    final Map<Character, String> error = withMode("development", (out, in) -> {
      prepare(out, in);
      sendSimpleQuery(out, "INSERT INTO " + TYPE + " SET k = '" + SECRET + "'");
      return failureOf(readUntilReadyForQuery(in));
    });

    assertThat(error.get('C')).isEqualTo("23505");
    assertThat(error.get('M')).contains(SECRET);
  }

  // Regression: #8931
  /**
   * A refused catalog query is text the protocol layer wrote, with no stored value in it (the relation named is the one the client
   * typed), and a client mistake rather than a server fault: production mode keeps its explanation, as it does for a refused SET
   * (issue #10371). Concealed, the client would read "an internal error happened" for a question it can only fix by asking another.
   */
  @Test
  void aRefusedCatalogQueryKeepsItsExplanationInProductionMode() throws Exception {
    final Map<Character, String> error = withMode("production", (out, in) -> {
      sendSimpleQuery(out, "select count(*) from pg_catalog.pg_extension");
      return failureOf(readUntilReadyForQuery(in));
    });

    assertThat(error.get('C')).isEqualTo("0A000");
    assertThat(error.get('M')).contains("pg_extension").isNotEqualTo(ArcadeDBServer.CONCEALED_ERROR_MESSAGE);
  }

  // Regression: #8931
  /** The same for the refusal of a catalog query that costs too much (issue #10228): fixed text, a client-driven failure. */
  @Test
  void aCatalogQueryOverItsWorkBudgetKeepsItsExplanationInProductionMode() throws Exception {
    final Map<Character, String> error = withMode("production", (out, in) -> {
      sendSimpleQuery(out, "CREATE DOCUMENT TYPE " + "x".repeat(40) + " IF NOT EXISTS");
      readUntilReadyForQuery(in);
      sendSimpleQuery(out, "select relname from pg_catalog.pg_class where relname ~ '^(.*)(.*)(.*)(.*)(.*)Y$'");
      return failureOf(readUntilReadyForQuery(in));
    });

    assertThat(error.get('C')).isEqualTo("54000");
    assertThat(error.get('M')).contains("more work").isNotEqualTo(ArcadeDBServer.CONCEALED_ERROR_MESSAGE);
  }

  private interface WireScript {
    Map<Character, String> run(DataOutputStream out, DataInputStream in) throws Exception;
  }

  private Map<Character, String> withMode(final String mode, final WireScript script) throws Exception {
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

  private static void prepare(final DataOutputStream out, final DataInputStream in) throws Exception {
    for (final String statement : new String[] { "CREATE DOCUMENT TYPE " + TYPE + " IF NOT EXISTS",
        "CREATE PROPERTY " + TYPE + ".k IF NOT EXISTS STRING", "CREATE INDEX IF NOT EXISTS ON " + TYPE + " (k) UNIQUE",
        "DELETE FROM " + TYPE, "INSERT INTO " + TYPE + " SET k = '" + SECRET + "'" }) {
      sendSimpleQuery(out, statement);
      assertThat(messageTypesOf(readUntilReadyForQuery(in))).as(statement).doesNotContain('E');
    }
  }

  private static Map<Character, String> failureOf(final List<WireMessage> response) {
    return errorFields(response.stream().filter(m -> m.type() == 'E').findFirst().orElseThrow());
  }
}
