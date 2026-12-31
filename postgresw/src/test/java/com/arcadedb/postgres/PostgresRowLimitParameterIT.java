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

import com.arcadedb.database.Database;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;

import static com.arcadedb.postgres.PostgresWireMessages.WireMessage;
import static com.arcadedb.postgres.PostgresWireMessages.messageTypesOf;
import static com.arcadedb.postgres.PostgresWireMessages.readUntilReadyForQuery;
import static com.arcadedb.postgres.PostgresWireMessages.sendBind;
import static com.arcadedb.postgres.PostgresWireMessages.sendBindWithFormats;
import static com.arcadedb.postgres.PostgresWireMessages.sendDescribe;
import static com.arcadedb.postgres.PostgresWireMessages.sendExecute;
import static com.arcadedb.postgres.PostgresWireMessages.sendParse;
import static com.arcadedb.postgres.PostgresWireMessages.sendParseWithTypes;
import static com.arcadedb.postgres.PostgresWireMessages.sendSync;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * The count of a {@code LIMIT}, {@code SKIP} or {@code OFFSET} is a bigint in PostgreSQL whatever the client sent it as, so a driver that
 * binds it as text (node-postgres and libpq send every parameter with no type, pgjdbc does with {@code stringtype=unspecified}) is
 * understood, and so is the count of the SQL:2008 spelling {@code FETCH FIRST n ROWS ONLY}. It was announced as {@code varchar} and
 * bound as a string, which the engine refuses as "LIMIT takes a number", so the pagination every application writes
 * ({@code LIMIT $1 OFFSET $2}) failed for those drivers.
 */
class PostgresRowLimitParameterIT extends PostgresWireProtocolTestBase {
  private static final int BIGINT  = 20;
  private static final int INT4    = 23;
  private static final int VARCHAR = 1043;

  @BeforeEach
  void createData() {
    final Database database = getServerDatabase(0, getDatabaseName());
    database.transaction(() -> {
      database.command("sql", "CREATE DOCUMENT TYPE RowLimitT");
      for (int i = 0; i < 6; i++)
        database.command("sql", "INSERT INTO RowLimitT SET id = ?", i);
    });
  }

  @ParameterizedTest(name = "prepareThreshold={0}")
  @ValueSource(strings = { "0", "-1", "1" })
  void aTextCountOfLimitSkipAndOffsetIsUnderstood(final String prepareThreshold) throws Exception {
    final Properties properties = new Properties();
    properties.setProperty("user", "root");
    properties.setProperty("password", DEFAULT_PASSWORD_FOR_TESTS);
    properties.setProperty("stringtype", "unspecified");
    properties.setProperty("prepareThreshold", prepareThreshold);
    try (final Connection connection = DriverManager.getConnection(getServerPostgresJdbcUrl(), properties)) {
      assertThat(ids(connection, "SELECT id FROM RowLimitT ORDER BY id LIMIT ?", "2")).containsExactly(0, 1);
      assertThat(ids(connection, "SELECT id FROM RowLimitT ORDER BY id LIMIT ? OFFSET ?", "2", "3")).containsExactly(3, 4);
      assertThat(ids(connection, "SELECT id FROM RowLimitT ORDER BY id SKIP ? LIMIT ?", "4", "10")).containsExactly(4, 5);
      // the SQL:2008 spelling of the same two clauses, which ORMs emit
      assertThat(ids(connection, "SELECT id FROM RowLimitT ORDER BY id OFFSET ? ROWS FETCH FIRST ? ROWS ONLY", "1", "2")).containsExactly(1, 2);
      // run again: the second execution of a statement the driver kept is bound the same way
      assertThat(ids(connection, "SELECT id FROM RowLimitT ORDER BY id LIMIT ? OFFSET ?", "1", "5")).containsExactly(5);
    }
  }

  /** What an asyncpg, pgx or tokio-postgres reads out of the ParameterDescription to encode its own values, and node-postgres sends as text. */
  @Test
  void theCountIsDescribedAsABigintAndTheOtherParametersAreNot() throws Exception {
    try (final Socket socket = new Socket()) {
      socket.connect(new InetSocketAddress("localhost", getServerPostgresPort()), 2000);
      socket.setSoTimeout(20_000);
      final DataOutputStream out = new DataOutputStream(socket.getOutputStream());
      final DataInputStream in = new DataInputStream(socket.getInputStream());
      sendStartupMessage(out, "root", getDatabaseName());
      readMessage(in); // AuthenticationCleartextPassword
      sendPasswordMessage(out, DEFAULT_PASSWORD_FOR_TESTS);
      readMessageOfType(in, 'Z');

      sendParse(out, "paged", "SELECT id FROM RowLimitT WHERE id >= $1 ORDER BY id LIMIT $2 OFFSET $3");
      sendDescribe(out, 'S', "paged");
      sendSync(out);
      assertThat(parameterTypesOf(readUntilReadyForQuery(in))).containsExactly(1043L, (long) BIGINT, (long) BIGINT);

      // The values go as the text a driver with no types sends, and are read as the bigints they were announced as
      sendBind(out, "", "paged", "1", "2", "1");
      sendExecute(out, "");
      sendSync(out);
      final List<WireMessage> answer = readUntilReadyForQuery(in);
      assertThat(messageTypesOf(answer)).containsExactly('2', 'D', 'D', 'C', 'Z');
      assertThat(PostgresWireMessages.firstDataRowValue(answer)).isEqualTo("2");
    }
  }

  /**
   * The types a client declares are kept, and they need not cover every placeholder: one declared as 0 and one past the end of the
   * declared list are both left to the server, which infers the bigint, where a declared varchar stays the varchar the client asked for.
   */
  @Test
  void onlyTheCountsTheClientLeftUntypedAreInferred() throws Exception {
    try (final Socket socket = new Socket()) {
      socket.connect(new InetSocketAddress("localhost", getServerPostgresPort()), 2000);
      socket.setSoTimeout(20_000);
      final DataOutputStream out = new DataOutputStream(socket.getOutputStream());
      final DataInputStream in = new DataInputStream(socket.getInputStream());
      sendStartupMessage(out, "root", getDatabaseName());
      readMessage(in); // AuthenticationCleartextPassword
      sendPasswordMessage(out, DEFAULT_PASSWORD_FOR_TESTS);
      readMessageOfType(in, 'Z');

      final String paged = "SELECT id FROM RowLimitT WHERE id >= $1 ORDER BY id LIMIT $2 OFFSET $3";
      // $1 declared int4, $2 declared as unspecified, $3 not declared at all
      sendParseWithTypes(out, "partlyTyped", paged, INT4, 0);
      sendDescribe(out, 'S', "partlyTyped");
      sendSync(out);
      assertThat(parameterTypesOf(readUntilReadyForQuery(in))).containsExactly((long) INT4, (long) BIGINT, (long) BIGINT);

      // $2 declared varchar: the client's own choice is not overridden
      sendParseWithTypes(out, "typedCount", paged, INT4, VARCHAR);
      sendDescribe(out, 'S', "typedCount");
      sendSync(out);
      assertThat(parameterTypesOf(readUntilReadyForQuery(in))).containsExactly((long) INT4, (long) VARCHAR, (long) BIGINT);
    }
  }

  /**
   * A driver that encodes by the announced type (asyncpg, pgx, tokio-postgres) sends the count as the 8 bytes of an int8 once
   * ParameterDescription says so: the same statement is bound that way, next to a text value for the parameter left as varchar.
   */
  @Test
  void aBinaryBigintCountIsUnderstood() throws Exception {
    try (final Socket socket = new Socket()) {
      socket.connect(new InetSocketAddress("localhost", getServerPostgresPort()), 2000);
      socket.setSoTimeout(20_000);
      final DataOutputStream out = new DataOutputStream(socket.getOutputStream());
      final DataInputStream in = new DataInputStream(socket.getInputStream());
      sendStartupMessage(out, "root", getDatabaseName());
      readMessage(in); // AuthenticationCleartextPassword
      sendPasswordMessage(out, DEFAULT_PASSWORD_FOR_TESTS);
      readMessageOfType(in, 'Z');

      sendParse(out, "paged", "SELECT id FROM RowLimitT WHERE id >= $1 ORDER BY id LIMIT $2 OFFSET $3");
      // Format codes: text, binary, binary. Each binary value is the big-endian int8, whose bytes below 0x80 are their own UTF-8
      sendBindWithFormats(out, "", "paged", new int[] { 0, 1, 1 }, "1", "\0\0\0\0\0\0\0\2", "\0\0\0\0\0\0\0\3");
      sendExecute(out, "");
      sendSync(out);
      final List<WireMessage> answer = readUntilReadyForQuery(in);
      assertThat(messageTypesOf(answer)).containsExactly('1', '2', 'D', 'D', 'C', 'Z');
      assertThat(PostgresWireMessages.firstDataRowValue(answer)).isEqualTo("4");
    }
  }

  private static List<Long> parameterTypesOf(final List<WireMessage> messages) {
    for (final WireMessage message : messages)
      if (message.type() == 't') {
        final ByteBuffer body = ByteBuffer.wrap(message.body());
        final int count = body.getShort();
        final List<Long> types = new ArrayList<>(count);
        for (int i = 0; i < count; i++)
          types.add(body.getInt() & 0xFFFFFFFFL);
        return types;
      }
    throw new AssertionError("no ParameterDescription among " + messageTypesOf(messages));
  }

  private static List<Integer> ids(final Connection connection, final String sql, final String... values) throws Exception {
    final List<Integer> ids = new ArrayList<>();
    try (final PreparedStatement statement = connection.prepareStatement(sql)) {
      for (int i = 0; i < values.length; i++)
        statement.setString(i + 1, values[i]);
      try (final ResultSet resultSet = statement.executeQuery()) {
        while (resultSet.next())
          ids.add(resultSet.getInt(1));
      }
    }
    return ids;
  }
}
