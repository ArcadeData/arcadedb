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
import com.arcadedb.postgres.PostgresWireMessages.WireMessage;
import com.arcadedb.query.RunningQuery;
import com.arcadedb.query.sql.executor.QueryHeapBudget;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.Type;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

import static com.arcadedb.postgres.PostgresWireMessages.readWireMessage;
import static com.arcadedb.postgres.PostgresWireMessages.sendBind;
import static com.arcadedb.postgres.PostgresWireMessages.sendClose;
import static com.arcadedb.postgres.PostgresWireMessages.sendDescribe;
import static com.arcadedb.postgres.PostgresWireMessages.sendExecute;
import static com.arcadedb.postgres.PostgresWireMessages.sendParse;
import static com.arcadedb.postgres.PostgresWireMessages.sendSimpleQuery;
import static com.arcadedb.postgres.PostgresWireMessages.sendSync;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;

/**
 * A portal that waits for its next Execute keeps its rows while there is room in the heap budget the queries share
 * ({@link GlobalConfiguration#QUERY_MAX_HEAP_RAM}), and gives them up to a query that runs when there is none.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class PostgresSuspendedPortalIT extends PostgresWireProtocolTestBase {
  private static final long   MB        = 1024 * 1024;
  private static final int    BUDGET_MB = 14;
  private static final int    ROWS      = 40;
  private static final String TYPE      = "WaitingRow";
  // Declared columns: served from a live cursor, whose sort holds the rows. About 4 MB
  private static final String STREAMED  = "SELECT id, payload FROM " + TYPE + " ORDER BY payload";
  // A wildcard: the whole answer is read before its first row is sent, and the connection holds it
  private static final String HELD      = "SELECT FROM " + TYPE + " ORDER BY payload";

  private long baseline;

  @BeforeEach
  void createRowsAndLimitTheBudget() {
    final Database database = getServerDatabase(0, getDatabaseName());
    database.transaction(() -> {
      final DocumentType type = database.getSchema().createDocumentType(TYPE);
      type.createProperty("id", Type.INTEGER);
      type.createProperty("payload", Type.STRING);
      for (int i = 0; i < ROWS; i++)
        database.newDocument(TYPE).set("id", i).set("payload", String.format("%03d", i) + "x".repeat(100_000)).save();
    });
    baseline = QueryHeapBudget.getReservedBytes();
    GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(baseline / MB + BUDGET_MB);
  }

  @AfterEach
  @Override
  public void endTest() {
    GlobalConfiguration.QUERY_MAX_HEAP_RAM.reset();
    super.endTest();
  }

  @Test
  void waitingPortalsGiveTheirRowsUpToTheQueriesThatRun() throws Exception {
    for (final String query : List.of(STREAMED, HELD))
      withConnection((out, in) -> {
        simple(out, in, "BEGIN");
        final int open = openUntilRefused(out, in, query);
        assertThat(open).as(query).isBetween(2, 5);

        // Another client, on another thread
        assertThat(sortElsewhere()).as(query).isEqualTo(ROWS);

        // The connection goes on, and starts over
        assertThat(types(simple(out, in, "ROLLBACK"))).doesNotContain('E');
        assertReleased();
        assertThat(types(simple(out, in, "SELECT 1 AS one"))).contains('D', 'C').doesNotContain('E');
      });
  }

  @Test
  void theNextFetchOfAClosedPortalSaysSo() throws Exception {
    for (final String query : List.of(STREAMED, HELD))
      for (final boolean describe : new boolean[] { false, true })
        withConnection((out, in) -> {
          GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(baseline / MB + 4 * BUDGET_MB);
          simple(out, in, "BEGIN");
          sendParse(out, "S", query);
          for (int i = 0; i < 3; i++) {
            sendBind(out, "P" + i, "S");
            sendExecute(out, "P" + i, 1);
            assertThat(types(sync(out, in))).as(query).contains('s').doesNotContain('E');
          }
          // Less room than the sort needs, by less than what one portal holds
          GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(QueryHeapBudget.getReservedBytes() / MB + 3);
          assertThat(sortElsewhere()).isEqualTo(ROWS);

          // Only the one that waited for the longest had to go
          sendExecute(out, "P2", 0);
          final List<WireMessage> rest = sync(out, in);
          assertThat(types(rest).stream().filter(t -> t == 'D').count()).as(query).isEqualTo(ROWS - 1);
          sendClose(out, 'P', "P1");
          assertThat(types(sync(out, in))).contains('3').doesNotContain('E');

          if (describe)
            sendDescribe(out, 'P', "P0");
          else
            sendExecute(out, "P0", 1);
          final List<WireMessage> refused = sync(out, in);
          assertThat(types(refused)).as(query).contains('E').doesNotContain('D', 'T', 'C', 's');
          assertThat(errorField(refused, 'C')).isEqualTo("53200");
          assertThat(errorField(refused, 'M')).contains("cursor was closed", GlobalConfiguration.QUERY_MAX_HEAP_RAM.getKey());

          assertThat(types(simple(out, in, "ROLLBACK"))).doesNotContain('E');
          assertReleased();
        });
  }

  @Test
  void aPortalKeepsItsRowsWhileThereIsRoom() throws Exception {
    for (final String query : List.of(STREAMED, HELD))
      withConnection((out, in) -> {
        simple(out, in, "BEGIN");
        sendParse(out, "", query);
        sendBind(out, "P", "");
        for (int i = 0; i < ROWS; i++) {
          sendExecute(out, "P", 1);
          assertThat(types(sync(out, in))).as(query + " row " + i).contains('D').doesNotContain('E');
          if (i % 10 == 0)
            assertThat(sortElsewhere()).isEqualTo(ROWS);
        }
        assertThat(types(simple(out, in, "COMMIT"))).doesNotContain('E');
        assertReleased();
      });
  }

  @Test
  void aStatementAskedToStopEndsWhileItsPortalWaits() throws Exception {
    withConnection((out, in) -> {
      simple(out, in, "BEGIN");
      sendParse(out, "", STREAMED);
      sendBind(out, "P", "");
      sendExecute(out, "P", 1);
      assertThat(types(sync(out, in))).contains('s');
      assertThat(QueryHeapBudget.getReservedBytes()).isGreaterThan(baseline);

      final RunningQuery statement = getServer(0).getRunningQueries().getRunning().stream().filter(q -> STREAMED.equals(q.getText())).findFirst()
          .orElseThrow();
      assertThat(statement.terminate("test")).isTrue();
      assertThat(statement.awaitEnd(20_000)).isTrue();
      assertThat(statement.getOutcome()).isEqualTo(RunningQuery.Outcome.TERMINATED);
      assertReleased();

      sendExecute(out, "P", 1);
      final List<WireMessage> refused = sync(out, in);
      assertThat(errorField(refused, 'C')).isEqualTo("57014");
      assertThat(errorField(refused, 'M')).contains("terminated by test");
      assertThat(types(simple(out, in, "ROLLBACK"))).doesNotContain('E');
    });
  }

  private int openUntilRefused(final DataOutputStream out, final DataInputStream in, final String query) throws Exception {
    sendParse(out, "S", query);
    for (int i = 0; i < 50; i++) {
      sendBind(out, "P" + i, "S");
      sendExecute(out, "P" + i, 1);
      if (types(sync(out, in)).contains('E'))
        return i;
    }
    throw new AssertionError("never refused");
  }

  private int sortElsewhere() {
    int rows = 0;
    try (final ResultSet result = getServerDatabase(0, getDatabaseName()).query("sql", STREAMED)) {
      while (result.hasNext()) {
        result.next();
        ++rows;
      }
    }
    return rows;
  }

  private interface WireSession {
    void run(DataOutputStream out, DataInputStream in) throws Exception;
  }

  private void withConnection(final WireSession session) throws Exception {
    try (final Socket socket = new Socket()) {
      socket.connect(new InetSocketAddress("localhost", getServerPostgresPort()), 2000);
      final DataOutputStream out = new DataOutputStream(socket.getOutputStream());
      final DataInputStream in = new DataInputStream(socket.getInputStream());
      sendStartupMessage(out, "root", getDatabaseName());
      readMessage(in);
      sendPasswordMessage(out, DEFAULT_PASSWORD_FOR_TESTS);
      readMessageOfType(in, 'Z');
      assertTimeoutPreemptively(Duration.ofSeconds(120), () -> session.run(out, in));
    }
  }

  private static List<WireMessage> simple(final DataOutputStream out, final DataInputStream in, final String query) throws Exception {
    sendSimpleQuery(out, query);
    return readUntilReady(in);
  }

  private static List<WireMessage> sync(final DataOutputStream out, final DataInputStream in) throws Exception {
    sendSync(out);
    return readUntilReady(in);
  }

  private static List<WireMessage> readUntilReady(final DataInputStream in) throws Exception {
    final List<WireMessage> messages = new ArrayList<>();
    do {
      messages.add(readWireMessage(in));
    } while (messages.getLast().type() != 'Z');
    return messages;
  }

  private static List<Character> types(final List<WireMessage> messages) {
    return messages.stream().map(WireMessage::type).toList();
  }

  private void assertReleased() {
    await().atMost(Duration.ofSeconds(20)).until(() -> QueryHeapBudget.getReservedBytes() == baseline);
  }

  private static String errorField(final List<WireMessage> messages, final char field) {
    for (final WireMessage message : messages)
      if (message.type() == 'E')
        for (final String part : new String(message.body(), StandardCharsets.UTF_8).split("\0"))
          if (!part.isEmpty() && part.charAt(0) == field)
            return part.substring(1);
    throw new AssertionError("no field " + field + " in " + types(messages));
  }
}
