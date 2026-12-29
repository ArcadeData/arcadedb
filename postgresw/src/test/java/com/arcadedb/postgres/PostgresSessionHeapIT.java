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
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.postgres.PostgresWireMessages.WireMessage;
import com.arcadedb.query.sql.executor.QueryHeapBudget;
import com.arcadedb.query.sql.executor.QueryHeapTracker;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.Schema;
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
 * What a connection holds - the rows read ahead of the client, its portals, its prepared statements, the row being sent - takes its
 * share of the heap budget all the queries share ({@link GlobalConfiguration#QUERY_MAX_HEAP_RAM}): past it the client gets an
 * error, the connection stays usable, and the share goes back however what is held ends.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class PostgresSessionHeapIT extends PostgresWireProtocolTestBase {
  private static final long   MB        = 1024 * 1024;
  private static final int    BUDGET_MB = 16;
  private static final int    ROWS      = 40;
  private static final String TYPE      = "HeldRow";
  // A wildcard: only the rows name the columns, so the whole result is read before the first row goes out. About 4 MB
  private static final String QUERY     = "SELECT FROM " + TYPE;

  // Enough to read the large row and to hold its update until the commit, not to encode it. Both are estimates made of the size of the
  // row, not of what the heap does: the update asks for less than 2350 KB, the encoding (4 copies of the text, less the 256 KB a
  // connection holds unreserved) for 2478 KB
  private static final long   ROOM_TO_WRITE_THE_LARGE_ROW = 2400 * 1024;

  private long baseline;

  @BeforeEach
  void createRowsAndLimitTheBudget() {
    final Database database = getServerDatabase(0, getDatabaseName());
    database.transaction(() -> {
      database.getSchema().createDocumentType(TYPE);
      for (int i = 0; i < ROWS; i++)
        database.newDocument(TYPE).set("id", i).set("payload", "x".repeat(100_000)).save();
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
  void theRowsHeldByThePortalsOfABlockAddUp() throws Exception {
    withConnection((out, in) -> {
      simple(out, in, "BEGIN");
      int opened = 0;
      List<WireMessage> response;
      do {
        // Both sites that read a whole result, each from a statement of its own: a described one has its rows streamed later on
        sendParse(out, "S" + opened, QUERY);
        sendBind(out, "P" + opened, "S" + opened);
        if (opened % 2 == 0)
          sendDescribe(out, 'P', "P" + opened);
        sendExecute(out, "P" + opened, 1);
        response = sync(out, in);
        ++opened;
      } while (!types(response).contains('E') && opened < 50);

      assertThat(opened).as("a few portals fit the budget, not any number").isBetween(3, 6);
      assertThat(errorField(response, 'M')).contains(GlobalConfiguration.QUERY_MAX_HEAP_RAM.getKey());

      assertThat(types(simple(out, in, "ROLLBACK"))).doesNotContain('E');
      assertReleased();
      assertStillServing(out, in);
    });
  }

  @Test
  void aPortalGivesItsShareBackWithItsLastRowAndWhenItIsClosed() throws Exception {
    withConnection((out, in) -> {
      simple(out, in, "BEGIN");
      sendParse(out, "S", QUERY);
      for (int i = 0; i < 12; i++) {
        final String portal = "P" + i;
        sendBind(out, portal, "S");
        sendExecute(out, portal, ROWS / 2);
        assertThat(types(sync(out, in))).as("portal " + i).contains('s').doesNotContain('E');
        assertThat(QueryHeapBudget.getReservedBytes()).isGreaterThan(baseline);
        if (i % 2 == 0) {
          sendExecute(out, portal, 0);
          final List<WireMessage> rest = sync(out, in);
          assertThat(types(rest).stream().filter(t -> t == 'D').count()).isEqualTo(ROWS / 2);
          assertThat(commandTag(rest)).isEqualTo("SELECT " + ROWS);
          assertReleased();
          // It is still there, with no more rows to give
          sendExecute(out, portal, 0);
          assertThat(types(sync(out, in))).contains('C').doesNotContain('D', 'E');
        } else {
          sendClose(out, 'P', portal);
          assertThat(types(sync(out, in))).doesNotContain('E');
          assertReleased();
        }
      }
      // The unnamed portal is replaced by the next Bind
      for (int i = 0; i < 12; i++) {
        sendBind(out, "", "S");
        sendExecute(out, "", 1);
        assertThat(types(sync(out, in))).as("Bind " + i).contains('s').doesNotContain('E');
      }
      simple(out, in, "COMMIT");
      assertReleased();
    });
  }

  /** Whatever finds the records: a scan, an index, another language. */
  @Test
  void theRecordsAnIndexFindsAreChargedAsTheOnesOfAScan() throws Exception {
    final Database database = getServerDatabase(0, getDatabaseName());
    // The rows are written with the default budget: what the transaction holds is charged too, and this test is about the reads
    GlobalConfiguration.QUERY_MAX_HEAP_RAM.reset();
    database.transaction(() -> {
      final DocumentType type = database.getSchema().createVertexType("HeldVertex");
      type.createProperty("id", Type.INTEGER);
      type.createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, true, "id");
      database.getSchema().createVertexType("HeldRoot");
      database.getSchema().createEdgeType("HeldEdge");
      final MutableVertex root = database.newVertex("HeldRoot").save();
      for (int i = 0; i < ROWS; i++)
        root.newEdge("HeldEdge", database.newVertex("HeldVertex").set("id", i).set("payload", "x".repeat(100_000)).save());
    });
    GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(baseline / MB + BUDGET_MB);
    withConnection((out, in) -> {
      for (final String query : List.of("SELECT FROM HeldVertex", "SELECT FROM HeldVertex WHERE id >= 0",
          "SELECT expand(out('HeldEdge')) FROM HeldRoot", "SELECT @this AS v FROM HeldVertex WHERE id >= 0",
          "{cypher}MATCH (n:HeldVertex) RETURN n", "{cypher}MATCH (r:HeldRoot)-[:HeldEdge]->(n) RETURN n", "{cypher}MATCH (n:HeldVertex) WHERE n.id >= 0 RETURN n")) {
        simple(out, in, "BEGIN");
        sendParse(out, "", query);
        sendBind(out, "P", "");
        sendExecute(out, "P", 1);
        assertThat(types(sync(out, in))).as(query).contains('s').doesNotContain('E');
        assertThat(QueryHeapBudget.getReservedBytes() - baseline).as(query).isGreaterThan(3 * MB);
        simple(out, in, "ROLLBACK");
        assertReleased();
      }
    });
  }

  @Test
  void theNeighboursAColumnHoldsAreCharged() throws Exception {
    final Database database = getServerDatabase(0, getDatabaseName());
    database.transaction(() -> {
      database.getSchema().createVertexType("HeldHub");
      database.getSchema().createEdgeType("HeldLink");
      final MutableVertex hub = database.newVertex("HeldHub").save();
      for (int i = 0; i < 20_000; i++)
        hub.newEdge("HeldLink", hub);
    });
    withConnection((out, in) -> {
      simple(out, in, "BEGIN");
      sendParse(out, "", "SELECT out('HeldLink') AS neighbours FROM HeldHub");
      sendBind(out, "P", "");
      sendDescribe(out, 'P', "P");
      assertThat(types(sync(out, in))).contains('T').doesNotContain('E');
      assertThat(QueryHeapBudget.getReservedBytes()).isGreaterThan(baseline);
      simple(out, in, "ROLLBACK");
      assertReleased();

      GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(1);
      assertRefused(simple(out, in, "SELECT out('HeldLink') AS neighbours FROM HeldHub"));
      assertReleased();
    });
  }

  @Test
  void aResultLargerThanTheBudgetIsRefusedOnEveryPath() throws Exception {
    GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(baseline / MB + 2);
    withConnection((out, in) -> {
      for (int i = 0; i < 3; i++) {
        assertRefused(simple(out, in, QUERY));
        assertReleased();
        // Only the rows of another language name its columns; a COPY the schema describes streams them, whatever their number
        assertRefused(simple(out, in, "{cypher}COPY (UNWIND range(1, 20000) AS i RETURN {a: i, b: 'some text'} AS m) TO STDOUT"));
        assertReleased();
        sendParse(out, "", QUERY);
        sendBind(out, "", "");
        sendExecute(out, "", 0);
        assertRefused(sync(out, in));
        assertReleased();
      }
      assertStillServing(out, in);
    });
  }

  @Test
  void thePreparedStatementsOfAConnectionAddUp() throws Exception {
    final String list = "1,".repeat(5_000);
    withConnection((out, in) -> {
      for (final String end : List.of("DEALLOCATE ALL", "DISCARD ALL")) {
        int prepared = 0;
        List<WireMessage> response;
        do {
          sendParse(out, "S" + prepared, "SELECT [" + list + prepared + "] AS v");
          response = sync(out, in);
          ++prepared;
        } while (!types(response).contains('E') && prepared < 200);
        assertThat(prepared).isBetween(5, 100);
        assertRefused(response);

        // The refused one is not there
        sendBind(out, "", "S" + (prepared - 1));
        assertThat(errorField(sync(out, in), 'C')).isEqualTo("26000");

        // Closing some makes room for others, and for what the ones that stay run
        for (int i = 1; i < prepared - 1; i++)
          sendClose(out, 'S', "S" + i);
        sendParse(out, "S1", "SELECT [" + list + "0] AS v");
        assertThat(types(sync(out, in))).doesNotContain('E');
        sendBind(out, "", "S0");
        sendExecute(out, "", 0);
        assertThat(types(sync(out, in))).contains('D').doesNotContain('E');

        assertThat(types(simple(out, in, end))).doesNotContain('E');
        assertReleased();
      }
    });
  }

  @Test
  void theValuesBoundToThePortalsOfABlockAddUp() throws Exception {
    final String value = "x".repeat(500_000);
    withConnection((out, in) -> {
      simple(out, in, "BEGIN");
      sendParse(out, "S", "SELECT $1 AS v");
      int bound = 0;
      List<WireMessage> response;
      do {
        sendBind(out, "P" + bound, "S", value);
        response = sync(out, in);
        ++bound;
      } while (!types(response).contains('E') && bound < 200);
      assertThat(bound).isBetween(5, 60);
      assertRefused(response);
      simple(out, in, "ROLLBACK");
      assertReleased();
      assertStillServing(out, in);
    });
  }

  @Test
  void aPortalKeepsTheAnswerOfItsClosedStatementCharged() throws Exception {
    withConnection((out, in) -> {
      simple(out, in, "BEGIN");
      final String list = "1,".repeat(5_000);
      sendParse(out, "S", "SELECT [" + list + "1] AS v");
      sendBind(out, "P", "S");
      sendClose(out, 'S', "S");
      assertThat(types(sync(out, in))).doesNotContain('E');
      assertThat(QueryHeapBudget.getReservedBytes()).isGreaterThan(baseline);
      sendClose(out, 'P', "P");
      assertThat(types(sync(out, in))).doesNotContain('E');
      assertReleased();
      simple(out, in, "ROLLBACK");
    });
  }

  @Test
  void aBlockCanAlwaysBeEnded() throws Exception {
    withConnection((out, in) -> {
      simple(out, in, "BEGIN");
      sendParse(out, "S", QUERY);
      sendBind(out, "P", "S");
      sendExecute(out, "P", 1);
      assertThat(types(sync(out, in))).contains('s');
      // No room for anything more, whatever its size
      GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(1);
      final String wide = "x".repeat(2_000_000);
      sendParse(out, "", "SELECT '" + wide + "' AS v");
      final List<WireMessage> refused = sync(out, in);
      assertRefused(refused);
      assertThat(errorField(refused, 'C')).isEqualTo("54000");
      sendParse(out, "", "ROLLBACK");
      sendBind(out, "", "");
      sendExecute(out, "", 0);
      final List<WireMessage> ended = sync(out, in);
      assertThat(types(ended)).doesNotContain('E');
      assertThat(commandTag(ended)).isEqualTo("ROLLBACK");
      simple(out, in, "DEALLOCATE ALL");
      assertReleased();
    });
  }

  /** The statements that save the work of a block and reset a session go through also when nothing else does. */
  @Test
  void aBlockIsCommittedAndASessionResetWithNoRoomLeft() throws Exception {
    createLargeRow();
    withConnection((out, in) -> {
      GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(1);
      int prepared = 0;
      List<WireMessage> response;
      do {
        sendParse(out, "S" + prepared, "SELECT 1");
        response = sync(out, in);
        ++prepared;
      } while (!types(response).contains('E') && prepared < 10_000);
      assertRefused(response);

      // The write needs room of its own, and holds more than the whole budget once it shrinks: the commit asks for nothing
      GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(baseline / MB + BUDGET_MB);
      simple(out, in, "BEGIN");
      assertThat(types(simple(out, in, "UPDATE Large SET touched = true"))).doesNotContain('E');
      assertThat(QueryHeapBudget.getReservedBytes() - baseline).isGreaterThan(MB);
      GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(1);
      // More of them than the room a refused statement may leave
      for (final String name : List.of("C1", "C2", "C3", "")) {
        sendParse(out, name, "COMMIT");
        sendBind(out, "P" + name, name);
      }
      sendExecute(out, "P", 0);
      final List<WireMessage> committed = sync(out, in);
      assertThat(types(committed)).doesNotContain('E');
      assertThat(commandTag(committed)).isEqualTo("COMMIT");
      assertThat(touched()).isEqualTo(1);

      sendParse(out, "", "DISCARD ALL");
      sendBind(out, "", "");
      sendExecute(out, "", 0);
      assertThat(types(sync(out, in))).contains('C').doesNotContain('E');
      assertReleased();
      assertStillServing(out, in);
    });
  }

  @Test
  void aConnectionThatEndsGivesItsShareBack() throws Exception {
    withConnection((out, in) -> {
      simple(out, in, "BEGIN");
      sendParse(out, "S", QUERY);
      sendBind(out, "P", "S");
      sendExecute(out, "P", 1);
      assertThat(types(sync(out, in))).contains('s');
      assertThat(QueryHeapBudget.getReservedBytes()).isGreaterThan(baseline);
    });
    await().atMost(Duration.ofSeconds(20)).until(() -> QueryHeapBudget.getReservedBytes() == baseline);
  }

  /** The writes of a message are committed after its last row: one that cannot be sent takes them back. */
  @Test
  void theWritesOfAMessageWhoseLastRowIsRefusedAreRolledBack() throws Exception {
    createLargeRow();
    withConnection((out, in) -> withRoomLeft(ROOM_TO_WRITE_THE_LARGE_ROW, () -> {
      final List<WireMessage> refused = simple(out, in, "UPDATE Large SET touched = true; SELECT FROM Large");
      assertThat(types(refused)).as("refused while it is encoded").contains('T', 'E').doesNotContain('D');
      assertThat(errorField(refused, 'C')).isEqualTo("53200");
      assertThat(touched()).isZero();

      assertThat(types(simple(out, in, "UPDATE Large SET touched = true; SELECT 1 AS one"))).contains('D').doesNotContain('E');
      assertThat(touched()).isEqualTo(1);
    }));
  }

  /** A driver runs again what is answered 40001: an answer that is refused never is, as its write may be committed. */
  @Test
  void aWriteThatIsAppliedIsNotAnsweredAsOneToRunAgain() throws Exception {
    createLargeRow();
    withConnection((out, in) -> withRoomLeft(ROOM_TO_WRITE_THE_LARGE_ROW, () -> {
      assertThat(errorField(simple(out, in, "SELECT FROM Large"), 'C')).isEqualTo("53200");
      assertThat(errorField(simple(out, in, "UPDATE Large SET touched = true RETURN AFTER"), 'C')).isEqualTo("53200");
      assertThat(touched()).isEqualTo(1);

      assertThat(errorField(simple(out, in, "COPY (SELECT FROM Large) TO STDOUT"), 'C')).isEqualTo("53200");
      sendParse(out, "", "SELECT FROM Large");
      sendBind(out, "", "");
      sendExecute(out, "", 0);
      assertThat(errorField(sync(out, in), 'C')).isEqualTo("53200");
      assertThat(errorField(simple(out, in, "COPY (UPDATE Large SET touched = false RETURN AFTER) TO STDOUT"), 'C')).isEqualTo("53200");
      assertThat(touched()).isZero();
      assertStillServing(out, in);
    }));
  }

  /** A write refused the heap for what its transaction holds is not applied: that one is answered 40001, and can be run again. */
  @Test
  void aWriteThatIsRefusedIsAnsweredAsOneToRunAgainAndIsNotApplied() throws Exception {
    createLargeRow();
    withConnection((out, in) -> {
      withRoomLeft(MB / 2, () -> {
        for (final String update : List.of("UPDATE Large SET touched = true", "UPDATE Large SET touched = true RETURN AFTER")) {
          assertThat(errorField(simple(out, in, update), 'C')).as(update).isEqualTo("40001");
          assertThat(touched()).as(update).isZero();
        }
        simple(out, in, "BEGIN");
        assertThat(errorField(simple(out, in, "UPDATE Large SET touched = true"), 'C')).isEqualTo("40001");
        simple(out, in, "COMMIT");
        assertThat(touched()).isZero();
      });
      assertReleased();
      assertThat(types(simple(out, in, "UPDATE Large SET touched = true"))).contains('C').doesNotContain('E');
      assertThat(touched()).isEqualTo(1);
    });
  }

  private void createLargeRow() {
    final Database database = getServerDatabase(0, getDatabaseName());
    database.transaction(() -> {
      database.getSchema().createDocumentType("Large");
      database.newDocument("Large").set("payload", "x".repeat(700_000)).save();
    });
  }

  private interface Requests {
    void run() throws Exception;
  }

  /** Other queries hold all the budget but {@code room} bytes. */
  private static void withRoomLeft(final long room, final Requests requests) throws Exception {
    final QueryHeapTracker others = new QueryHeapTracker();
    others.charge(QueryHeapTracker.UNRESERVED_BYTES + QueryHeapBudget.getLimitBytes() - QueryHeapBudget.getReservedBytes() - room,
        "other queries");
    try {
      requests.run();
    } finally {
      others.close();
    }
  }

  private long touched() {
    try (final ResultSet result = getServerDatabase(0, getDatabaseName()).query("sql",
        "SELECT count(*) AS c FROM Large WHERE touched = true")) {
      return result.next().<Number>getProperty("c").longValue();
    }
  }

  /** With a budget and without one, where a fixed limit applies. */
  @Test
  void aLargeNestedValueIsRefusedAndTheConnectionGoesOn() throws Exception {
    final StringBuilder nested = new StringBuilder("WITH [1] AS a ");
    for (int i = 0; i < 30; i++)
      nested.append("WITH [a,a] AS a ");
    for (final String result : List.of("RETURN a", "RETURN {m: a} AS a", "RETURN [{m: a}] AS a"))
      for (final long budget : new long[] { baseline / MB + BUDGET_MB, 0 }) {
        GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(budget);
        final String query = "{cypher}" + nested + result;
        withConnection((out, in) -> {
          final List<WireMessage> refused = simple(out, in, query);
          assertRefused(refused);
          assertThat(errorField(refused, 'C')).isEqualTo("54000");
          sendParse(out, "", query);
          sendBind(out, "", "");
          sendDescribe(out, 'P', "");
          sendExecute(out, "", 0);
          assertRefused(sync(out, in));
          for (final String format : List.of("text", "csv", "binary"))
            assertRefused(simple(out, in, "{cypher}COPY (" + nested + result + ") TO STDOUT (FORMAT " + format + ")"));
          assertStillServing(out, in);
        });
      }
  }

  @Test
  void aRowOfACopyIsSizedBeforeItIsBuilt() throws Exception {
    withConnection((out, in) -> {
      final StringBuilder columns = new StringBuilder("payload AS c0");
      for (int i = 1; i < 100; i++)
        columns.append(", payload AS c").append(i);
      for (final String format : List.of("text", "csv", "binary")) {
        assertRefused(simple(out, in, "COPY (SELECT " + columns + " FROM " + TYPE + " LIMIT 1) TO STDOUT (FORMAT " + format + ")"));
        assertReleased();
        final List<WireMessage> whole = simple(out, in, "COPY (SELECT id, payload FROM " + TYPE + ") TO STDOUT (FORMAT " + format + ")");
        assertThat(types(whole)).doesNotContain('E');
        assertThat(commandTag(whole)).isEqualTo("COPY " + ROWS);
        assertReleased();
      }
      assertRefused(simple(out, in, "COPY (SELECT 1) TO STDOUT (NULL '" + "x".repeat(2000) + "')"));
      assertStillServing(out, in);
    });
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

  private static void assertRefused(final List<WireMessage> response) {
    assertThat(types(response)).contains('E').doesNotContain('C');
  }

  /** The reservation goes back before the reply that ends the statement is written, or right after it. */
  private void assertReleased() {
    await().atMost(Duration.ofSeconds(20)).until(() -> QueryHeapBudget.getReservedBytes() == baseline);
  }

  private static void assertStillServing(final DataOutputStream out, final DataInputStream in) throws Exception {
    assertThat(types(simple(out, in, "SELECT 1 AS one"))).contains('D', 'C').doesNotContain('E');
  }

  private static String commandTag(final List<WireMessage> messages) {
    for (final WireMessage message : messages)
      if (message.type() == 'C')
        return new String(message.body(), 0, message.body().length - 1, StandardCharsets.UTF_8);
    throw new AssertionError("no CommandComplete in " + types(messages));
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
