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
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.SocketException;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.Map;
import java.util.Properties;

import static com.arcadedb.postgres.PostgresWireMessages.WireMessage;
import static com.arcadedb.postgres.PostgresWireMessages.errorFields;
import static com.arcadedb.postgres.PostgresWireMessages.readWireMessage;
import static com.arcadedb.postgres.PostgresWireMessages.show;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;

/**
 * A startup packet that asks for another user, for read-only transactions or for an isolation level the server does not
 * run at ends the connection with a {@code FATAL} {@code 0A000} once the client is authenticated, as the same {@code SET}
 * on an open connection is refused; a request the connection can honour, and a preference it cannot apply, still connect.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class PostgresStartupRequestIT extends PostgresWireProtocolTestBase {

  @ParameterizedTest(name = "{0}={1} in the packet")
  @CsvSource({ "role,somebody", "session_authorization,somebody", "transaction_read_only,on", "default_transaction_read_only,on",
      "transaction_isolation,serializable", "default_transaction_isolation,serializable" })
  void aRequestTheConnectionCannotHonourEndsItAfterTheLogin(final String name, final String value) throws Exception {
    assertRefusedAfterTheLogin(name, value, DEFAULT_PASSWORD_FOR_TESTS);
  }

  @ParameterizedTest(name = "-c {0}={1} in options")
  @CsvSource({ "role,somebody", "session_authorization,somebody", "transaction_read_only,on", "default_transaction_read_only,on",
      "transaction_isolation,serializable", "default_transaction_isolation,serializable" })
  void aSwitchOfOptionsTheConnectionCannotHonourEndsItAfterTheLogin(final String name, final String value) throws Exception {
    assertRefusedAfterTheLogin("options", "-c " + name + "=" + value, DEFAULT_PASSWORD_FOR_TESTS);
  }

  @Test
  void aClientThatDidNotLoginIsToldNothingAboutTheRequest() throws Exception {
    try (final Socket socket = connect()) {
      final DataOutputStream out = new DataOutputStream(socket.getOutputStream());
      final DataInputStream in = new DataInputStream(socket.getInputStream());

      assertTimeoutPreemptively(Duration.ofSeconds(30), () -> {
        sendStartup(out, "role", "somebody");
        readMessage(in); // AuthenticationCleartextPassword
        sendPasswordMessage(out, "not the password");

        final Map<Character, String> error = errorFields(readWireMessage(in));
        assertThat(error.get('C')).as("the login failed first").isEqualTo("28P01");
        assertThat(error.get('S')).isEqualTo("FATAL");
        assertThat(error.get('M')).doesNotContain("role", "somebody");
        assertClosed(in);
      });
    }
  }

  @ParameterizedTest(name = "{0}={1} in the packet")
  @CsvSource({ "role,root", "role,none", "session_authorization,root", "transaction_read_only,off", "default_transaction_read_only,off",
      "transaction_isolation,read committed", "default_transaction_isolation,read committed" })
  void aRequestTheConnectionCanHonourStartsIt(final String name, final String value) throws Exception {
    assertConnects(name, value);
  }

  @ParameterizedTest(name = "-c {0}={1} in options")
  @CsvSource({ "role,root", "role,none", "session_authorization,root", "transaction_read_only,off", "default_transaction_read_only,off",
      "transaction_isolation,read committed", "default_transaction_isolation,read committed" })
  void aSwitchOfOptionsTheConnectionCanHonourStartsIt(final String name, final String value) throws Exception {
    // The options parser splits on a space that is not escaped, so a value with one is sent as one switch
    assertConnects("options", "-c " + name + "=" + value.replace(" ", "\\ "));
  }

  @ParameterizedTest(name = "{0}={1} in the packet")
  @CsvSource({ "server_version,99", "DateStyle,nonsense", "client_encoding,LATIN1", "default_transaction_read_only,maybe",
      "transaction_isolation,nonsense", "application_name,pgjdbc" })
  void aPreferenceTheConnectionCannotApplyStillStartsIt(final String name, final String value) throws Exception {
    assertConnects(name, value);
  }

  @Test
  void aClientOfTheJdbcDriverIsRefusedWhatTheConnectionCannotHonour() throws Exception {
    for (final String options : new String[] { "-c role=somebody", "-c session_authorization=somebody",
        "-c default_transaction_read_only=on", "-c transaction_isolation=serializable" }) {
      assertThatThrownBy(() -> openJdbcConnection(options)).as(options).isInstanceOf(SQLException.class)
          .satisfies(e -> assertThat(((SQLException) e).getSQLState()).as(options).isEqualTo("0A000"));
    }
  }

  @Test
  void aClientOfTheJdbcDriverIsServedWhatTheConnectionCanHonour() throws Exception {
    for (final String options : new String[] { "-c role=root", "-c default_transaction_read_only=off", "-c application_name=pooled" })
      try (final Connection connection = openJdbcConnection(options); final Statement statement = connection.createStatement();
          final ResultSet resultSet = statement.executeQuery("SHOW session_authorization")) {
        assertThat(resultSet.next()).as(options).isTrue();
        assertThat(resultSet.getString(1)).as(options).isEqualTo("root");
      }
  }

  private void assertRefusedAfterTheLogin(final String name, final String value, final String password) throws Exception {
    try (final Socket socket = connect()) {
      final DataOutputStream out = new DataOutputStream(socket.getOutputStream());
      final DataInputStream in = new DataInputStream(socket.getInputStream());

      assertTimeoutPreemptively(Duration.ofSeconds(30), () -> {
        sendStartup(out, name, value);
        readMessage(in); // AuthenticationCleartextPassword
        sendPasswordMessage(out, password);

        final WireMessage answer = readWireMessage(in);
        assertThat(answer.type()).as("an ErrorResponse, not the AuthenticationOk of a connection that would run as the login user")
            .isEqualTo('E');
        final Map<Character, String> error = errorFields(answer);
        assertThat(error.get('S')).isEqualTo("FATAL");
        assertThat(error.get('C')).isEqualTo("0A000");
        assertClosed(in);
      });
    }
  }

  private void assertConnects(final String name, final String value) throws Exception {
    try (final Socket socket = connect()) {
      final DataOutputStream out = new DataOutputStream(socket.getOutputStream());
      final DataInputStream in = new DataInputStream(socket.getInputStream());

      assertTimeoutPreemptively(Duration.ofSeconds(30), () -> {
        sendStartup(out, name, value);
        readMessage(in); // AuthenticationCleartextPassword
        sendPasswordMessage(out, DEFAULT_PASSWORD_FOR_TESTS);
        readMessageOfType(in, 'Z');

        assertThat(show(out, in, "session_authorization")).isEqualTo("root");
      });
    }
  }

  private static void assertClosed(final DataInputStream in) throws Exception {
    try {
      assertThat(in.read()).as("the server closes the connection").isEqualTo(-1);
    } catch (final SocketException e) {
      // closed with a reset: closed all the same
    }
  }

  private void sendStartup(final DataOutputStream out, final String name, final String value) throws Exception {
    final ByteArrayOutputStream body = new ByteArrayOutputStream();
    for (final String s : new String[] { "user", "root", "database", getDatabaseName(), name, value })
      writeCString(body, s);
    body.write(0);
    final byte[] bodyBytes = body.toByteArray();
    out.writeInt(4 + 4 + bodyBytes.length);
    out.writeInt(196608); // protocol version 3.0
    out.write(bodyBytes);
    out.flush();
  }

  private Socket connect() throws Exception {
    final Socket socket = new Socket();
    socket.connect(new InetSocketAddress("localhost", getServerPostgresPort()), 2000);
    return socket;
  }

  private Connection openJdbcConnection(final String options) throws Exception {
    Class.forName("org.postgresql.Driver");
    final Properties properties = new Properties();
    properties.setProperty("user", "root");
    properties.setProperty("password", DEFAULT_PASSWORD_FOR_TESTS);
    properties.setProperty("ssl", "false");
    properties.setProperty("sslMode", "disable");
    properties.setProperty("options", options);
    return DriverManager.getConnection(getServerPostgresJdbcUrl(), properties);
  }
}
