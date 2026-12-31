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
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.security.ServerSecurity;
import org.junit.jupiter.api.Test;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static com.arcadedb.postgres.PostgresWireMessages.WireMessage;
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
 * The columns announced over the PostgreSQL protocol follow the type grants of the session's user: they are named and typed from
 * the declarations of the queried type when the user may read that type, or a type below it, which inherits them. Otherwise the
 * type is described like a name that matches no type.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class PostgresDescribeTypeGrantsIT extends PostgresWireProtocolTestBase {
  private static final String GROUP       = "describeTypeGrants";
  private static final String USER        = "describeTypeGrantsUser";
  private static final String PASSWORD    = "describeTypeGrantsUser-secret";
  private static final String NOT_GRANTED = "LedgerBase";
  private static final String MISSING     = "NoSuchType";
  private static final int    OID_INTEGER = 23;

  @Test
  void statementDescribeFollowsTheTypeGrants() throws Exception {
    withReader((out, in) -> {
      for (final String template : List.of(//
          "SELECT FROM %s",//
          "SELECT FROM %s WHERE 1=0",//
          "SELECT * FROM (SELECT FROM %s) probe WHERE 1=0",//
          "UPDATE %s SET ledgerCode = 'x' RETURN AFTER",//
          "DELETE FROM %s RETURN BEFORE"))
        assertThat(describeStatement(out, in, template.formatted(NOT_GRANTED))).as(template)
            .isEqualTo(describeStatement(out, in, template.formatted(MISSING)));
    });
  }

  @Test
  void emptyAnswerFollowsTheTypeGrants() throws Exception {
    withReader((out, in) -> {
      for (final String query : List.of("SELECT FROM LedgerBase", "SELECT FROM LedgerBase WHERE 1=0",
          "SELECT FROM LedgerBase LIMIT 0")) {
        sendSimpleQuery(out, query);
        final List<WireMessage> simple = readUntilReadyForQuery(in);
        assertThat(messageTypesOf(simple)).as(query).doesNotContain('E', 'D');
        assertThat(rowDescriptionOf(simple)).as(query).isNullOrEmpty();

        final List<WireMessage> extended = describeAndExecutePortal(out, in, query);
        assertThat(messageTypesOf(extended)).as(query).doesNotContain('E', 'D');
        assertThat(rowDescriptionOf(extended)).as(query).isNullOrEmpty();
      }
    });
  }

  @Test
  void copyHeaderFollowsTheTypeGrants() throws Exception {
    withReader((out, in) -> {
      for (final String query : List.of("COPY LedgerBase TO STDOUT (FORMAT csv, HEADER)",
          "COPY (SELECT FROM LedgerBase) TO STDOUT (FORMAT csv, HEADER)")) {
        sendSimpleQuery(out, query);
        final List<WireMessage> answer = readUntilReadyForQuery(in);
        assertThat(messageTypesOf(answer)).as(query).doesNotContain('E');
        final StringBuilder copied = new StringBuilder();
        for (final WireMessage message : answer)
          if (message.type() == 'd')
            copied.append(new String(message.body(), StandardCharsets.UTF_8));
        assertThat(copied.toString()).as(query).doesNotContain("ledger");
      }
    });
  }

  @Test
  void expressionColumnTypesFollowTheTypeGrants() throws Exception {
    withReader((out, in) -> {
      // a declared property and an undeclared one are typed alike
      sendSimpleQuery(out, "SELECT count(*) AS total, ledgerTotal AS probe FROM LedgerBase");
      final Map<String, Integer> declared = rowDescriptionOf(readUntilReadyForQuery(in));
      sendSimpleQuery(out, "SELECT count(*) AS total, noSuchProperty AS probe FROM LedgerBase");
      final Map<String, Integer> undeclared = rowDescriptionOf(readUntilReadyForQuery(in));
      assertThat(declared).containsKey("probe").isEqualTo(undeclared);

      sendSimpleQuery(out, "SELECT count(*) AS total, ledgerTotal FROM LedgerBase");
      assertThat(rowDescriptionOf(readUntilReadyForQuery(in))).containsKey("ledgerTotal")
          .doesNotContainEntry("ledgerTotal", OID_INTEGER);
    });
  }

  @Test
  void aReadableTypeIsDescribedFromItsDeclarations() throws Exception {
    withReader((out, in) -> {
      // with and without records to sample
      assertThat(describeStatement(out, in, "SELECT FROM ShelfBase")).containsKeys("shelfCode", "shelfSlot");
      assertThat(describeStatement(out, in, "SELECT FROM StockItem")).containsKeys("stockCode", "stockLevel");
      sendSimpleQuery(out, "SELECT FROM ShelfBase WHERE 1=0");
      assertThat(rowDescriptionOf(readUntilReadyForQuery(in))).containsEntry("shelfSlot", OID_INTEGER);
    });
  }

  @Test
  void aTypeWithAReadableSubTypeIsStillDescribed() throws Exception {
    withReader((out, in) -> {
      // the sub type inherits every declaration of its parent, so the parent's columns are among the ones the user may read
      assertThat(describeStatement(out, in, "SELECT FROM StockBase")).containsKeys("stockCode", "stockLevel");

      final List<WireMessage> answer = describeAndExecutePortal(out, in, "SELECT FROM StockBase");
      assertThat(messageTypesOf(answer)).contains('D').doesNotContain('E');
      assertThat(rowDescriptionOf(answer)).containsEntry("stockLevel", OID_INTEGER);

      // and with no record below it to sample
      assertThat(describeStatement(out, in, "SELECT FROM CrateBase")).containsKeys("crateCode");
    });
  }

  @FunctionalInterface
  private interface WireSession {
    void run(DataOutputStream out, DataInputStream in) throws Exception;
  }

  /** Runs {@code session} as a user who may read every type but {@code LedgerBase}, {@code StockBase} and {@code CrateBase}. */
  private void withReader(final WireSession session) throws Exception {
    createSchema();

    final ServerSecurity security = getServer(0).getSecurity();
    final JSONObject readable = new JSONObject().put("access", new JSONArray(new String[] { "readRecord" }));
    final JSONObject none = new JSONObject().put("access", new JSONArray());
    security.saveGroup(getDatabaseName(), GROUP, new JSONObject().put("access", new JSONArray())
        .put("types", new JSONObject().put("*", readable).put(NOT_GRANTED, none).put("StockBase", none).put("CrateBase", none)));
    security.updateSchema((DatabaseInternal) getServerDatabase(0, getDatabaseName()));
    security.createUser(new JSONObject().put("name", USER).put("password", security.encodePassword(PASSWORD))
        .put("databases", new JSONObject().put(getDatabaseName(), new JSONArray(new String[] { GROUP }))));

    try (final Socket socket = new Socket()) {
      socket.connect(new InetSocketAddress("localhost", getServerPostgresPort()), 2000);
      socket.setSoTimeout(30_000); // a stalled response fails the test instead of blocking it indefinitely
      final DataOutputStream out = new DataOutputStream(socket.getOutputStream());
      final DataInputStream in = new DataInputStream(socket.getInputStream());

      sendStartupMessage(out, USER, getDatabaseName());
      readMessage(in); // AuthenticationCleartextPassword
      sendPasswordMessage(out, PASSWORD);
      readMessageOfType(in, 'Z');

      session.run(out, in);
    } finally {
      security.dropUser(USER);
      security.deleteGroup(getDatabaseName(), GROUP);
    }
  }

  private void createSchema() {
    final Database database = getServerDatabase(0, getDatabaseName());
    database.command("sql", "CREATE DOCUMENT TYPE LedgerBase BUCKETS 0");
    database.command("sql", "CREATE PROPERTY LedgerBase.ledgerCode STRING");
    database.command("sql", "CREATE PROPERTY LedgerBase.ledgerTotal INTEGER");

    database.command("sql", "CREATE DOCUMENT TYPE ShelfBase BUCKETS 0");
    database.command("sql", "CREATE PROPERTY ShelfBase.shelfCode STRING");
    database.command("sql", "CREATE PROPERTY ShelfBase.shelfSlot INTEGER");

    database.command("sql", "CREATE DOCUMENT TYPE StockBase BUCKETS 0");
    database.command("sql", "CREATE PROPERTY StockBase.stockCode STRING");
    database.command("sql", "CREATE PROPERTY StockBase.stockLevel INTEGER");
    database.command("sql", "CREATE DOCUMENT TYPE StockItem EXTENDS StockBase");
    database.transaction(() -> database.command("sql", "INSERT INTO StockItem SET stockCode = 'a1', stockLevel = 3"));

    database.command("sql", "CREATE DOCUMENT TYPE CrateBase BUCKETS 0");
    database.command("sql", "CREATE PROPERTY CrateBase.crateCode STRING");
    database.command("sql", "CREATE DOCUMENT TYPE CrateItem EXTENDS CrateBase");
  }

  /** The columns a {@code Describe('S')} of {@code query} announces, by name with their type OID, or null for NoData. */
  private static Map<String, Integer> describeStatement(final DataOutputStream out, final DataInputStream in, final String query)
      throws Exception {
    sendParse(out, "", query);
    sendDescribe(out, 'S', "");
    sendSync(out);
    final List<WireMessage> answer = readUntilReadyForQuery(in);
    assertThat(messageTypesOf(answer)).as(query).doesNotContain('E').containsAnyOf('T', 'n');
    return rowDescriptionOf(answer);
  }

  private static List<WireMessage> describeAndExecutePortal(final DataOutputStream out, final DataInputStream in,
      final String query) throws Exception {
    sendParse(out, "", query);
    sendBind(out, "", "");
    sendDescribe(out, 'P', "");
    sendExecute(out, "");
    sendSync(out);
    return readUntilReadyForQuery(in);
  }

  /** The columns of the first RowDescription among {@code messages}, by name with their type OID, or null without one. */
  private static Map<String, Integer> rowDescriptionOf(final List<WireMessage> messages) {
    for (final WireMessage message : messages)
      if (message.type() == 'T') {
        final ByteBuffer buffer = ByteBuffer.wrap(message.body());
        final int count = buffer.getShort();
        final Map<String, Integer> columns = new LinkedHashMap<>();
        for (int i = 0; i < count; i++) {
          final int start = buffer.position();
          while (buffer.get() != 0) {
            // skip to the terminator of the name
          }
          final String name = new String(message.body(), start, buffer.position() - start - 1, StandardCharsets.UTF_8);
          buffer.getInt(); // table OID
          buffer.getShort(); // column attribute number
          columns.put(name, buffer.getInt()); // data type OID
          buffer.position(buffer.position() + 8); // type size, type modifier, format
        }
        return columns;
      }
    return null;
  }
}
