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
import com.arcadedb.query.RunningQuery;
import com.arcadedb.query.sql.executor.QueryAdmissionGate;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.Type;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.BufferedInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * A statement whose rows are sent as they are produced - COPY TO STDOUT, a fetch from a live cursor - holds its slot of the query
 * admission gate while it produces a batch of rows and not while it writes one, and a terminated statement ends also when it is in
 * the middle of a write. The same for the error and the tag of a simple query.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
@Timeout(value = 5, unit = TimeUnit.MINUTES)
class PostgresRowStreamAdmissionIT extends PostgresWireProtocolTestBase {
  private static final String TYPE = "RowStreamDoc";
  /** Together far more than the buffers of the two ends of a connection hold. */
  private static final int    ROWS = 40_000;
  /** Within the number of rows, and the heap, a result read before it is sent may take. */
  private static final int    READ_AHEAD_ROWS = 15_000;
  private static final String TEXT = "x".repeat(1_000);

  private final QueryAdmissionGate gate = QueryAdmissionGate.getInstance();

  @Override
  public void setTestConfiguration() {
    super.setTestConfiguration();
    // How long a write of a terminated statement may take
    GlobalConfiguration.NETWORK_SOCKET_TIMEOUT.setValue(5_000);
  }

  @BeforeEach
  void populate() {
    final Database database = getServerDatabase(0, getDatabaseName());
    final DocumentType type = database.getSchema().createDocumentType(TYPE);
    type.createProperty("id", Type.INTEGER);
    type.createProperty("text", Type.STRING);
    database.transaction(() -> {
      for (int i = 0; i < ROWS; i++)
        database.newDocument(TYPE).set("id", i, "text", TEXT).save();
    });
    GlobalConfiguration.QUERY_MAX_CONCURRENT.setValue(1);
    GlobalConfiguration.QUERY_QUEUE_TIMEOUT.setValue(10_000L);
  }

  @AfterEach
  @Override
  public void endTest() {
    GlobalConfiguration.QUERY_MAX_CONCURRENT.reset();
    GlobalConfiguration.QUERY_QUEUE_TIMEOUT.reset();
    GlobalConfiguration.NETWORK_SOCKET_TIMEOUT.reset();
    super.endTest();
  }

  @Test
  void aCopyWaitingForItsClientHoldsNoSlot() throws Exception {
    for (final String format : List.of("text", "binary"))
      try (final WireClient client = new WireClient()) {
        client.simpleQuery("COPY " + TYPE + " TO STDOUT (FORMAT " + format + ")");
        assertThat(client.in.readUnsignedByte()).isEqualTo('H');
        client.in.skipNBytes(client.in.readInt() - 4);
        assertAnotherStatementRuns(client);

        // The client reads on: every row arrives
        final Answer answer = client.readAnswer();
        assertThat(answer.error).isNull();
        assertThat(answer.tag).isEqualTo("COPY " + ROWS);
        if ("text".equals(format))
          assertThat(answer.copyData).isEqualTo(ROWS);
      }
  }

  @Test
  void aCopyWithTheExtendedProtocolWaitingForItsClientHoldsNoSlot() throws Exception {
    try (final WireClient client = new WireClient()) {
      client.extendedQuery("COPY (SELECT id, text FROM " + TYPE + ") TO STDOUT", 0);
      assertAnotherStatementRuns(client);
      final Answer answer = client.readAnswer();
      assertThat(answer.error).isNull();
      assertThat(answer.tag).isEqualTo("COPY " + ROWS);
      assertThat(answer.copyData).isEqualTo(ROWS);
    }
  }

  @Test
  void aCopyOfRowsReadAheadWaitingForItsClientHoldsNoSlot() throws Exception {
    try (final WireClient client = new WireClient()) {
      client.simpleQuery("{cypher}COPY (UNWIND range(1, " + READ_AHEAD_ROWS + ") AS id RETURN id, '" + TEXT + "' AS text) TO STDOUT");
      assertAnotherStatementRuns(client);
      // Its rows are all there: it needs no slot to go on
      try (final QueryAdmissionGate.Ticket ignored = gate.admit()) {
        final Answer answer = client.readAnswer();
        assertThat(answer.error).isNull();
        assertThat(answer.tag).isEqualTo("COPY " + READ_AHEAD_ROWS);
      }
    }
  }

  @Test
  void aFetchFromACursorWaitingForItsClientHoldsNoSlot() throws Exception {
    for (final int limit : new int[] { 0, ROWS - 1 })
      try (final WireClient client = new WireClient()) {
        client.extendedQuery("SELECT id, text FROM " + TYPE, limit);
        assertAnotherStatementRuns(client);
        final Answer answer = client.readAnswer();
        assertThat(answer.error).isNull();
        assertThat(answer.dataRows).isEqualTo(limit == 0 ? ROWS : limit);
        assertThat(answer.suspended).isEqualTo(limit != 0);
      }
  }

  /** The first row is short enough to share its batch with the second one, which is close to the longest write a channel accepts. */
  @Test
  void aBatchLongerThanOneWriteOfTheChannelArrivesWhole() throws Exception {
    for (final int limit : new int[] { (Integer) GlobalConfiguration.HA_REPLICATION_CHUNK_MAXSIZE.getDefValue(), 128 * 1024 })
      assertBatchArrivesWhole(limit);
  }

  private void assertBatchArrivesWhole(final int limit) throws Exception {
    // Read by each connection when it opens
    getServer(0).getConfiguration().setValue(GlobalConfiguration.HA_REPLICATION_CHUNK_MAXSIZE, limit);
    final String type = "RowStreamLarge" + limit;
    final Database database = getServerDatabase(0, getDatabaseName());
    database.getSchema().createDocumentType(type).createProperty("text", Type.STRING);
    database.transaction(() -> {
      database.newDocument(type).set("text", "a".repeat(50_000)).save();
      database.newDocument(type).set("text", "b".repeat(limit - 10_000)).save();
    });
    for (final boolean copy : new boolean[] { true, false })
      try (final WireClient client = new WireClient()) {
        if (copy)
          client.simpleQuery("COPY " + type + " TO STDOUT");
        else
          client.extendedQuery("SELECT text FROM " + type, 0);
        final Answer answer = client.readAnswer();
        assertThat(answer.error).as("copy=%s", copy).isNull();
        assertThat(copy ? answer.copyData : answer.dataRows).isEqualTo(2);
        assertThat(answer.rowBytes).isGreaterThan(50_000L + limit - 10_000);
      }
  }

  @Test
  void theRowsReadBeforeAFetchFailsAreSentAheadOfItsError() throws Exception {
    final Database database = getServerDatabase(0, getDatabaseName());
    // One bucket: with more, the scan is parallel, and the bucket with the failing row can fail it before a row of the others is read
    database.getSchema().buildDocumentType().withName("RowStreamFailing").withTotalBuckets(1).create().createProperty("id", Type.INTEGER);
    database.transaction(() -> {
      for (int i = 0; i < 1_000; i++)
        database.newDocument("RowStreamFailing").set("id", i).save();
    });
    try (final WireClient client = new WireClient()) {
      client.extendedQuery("SELECT id FROM RowStreamFailing WHERE id < 999 OR (id / 0) = 1", 0);
      final Answer answer = client.readAnswer();
      assertThat(answer.error).isNotNull();
      assertThat(answer.dataRows).isEqualTo(999);
    }
  }

  @Test
  void aStatementThatFindsNoSlotForItsNextRowsFailsAndTheConnectionStaysUsable() throws Exception {
    for (final boolean copy : new boolean[] { true, false })
      try (final WireClient client = new WireClient()) {
        if (copy)
          client.simpleQuery("COPY " + TYPE + " TO STDOUT");
        else
          client.extendedQuery("SELECT id, text FROM " + TYPE, 0);
        client.awaitWriting();
        GlobalConfiguration.QUERY_QUEUE_TIMEOUT.setValue(0L);
        final Answer answer;
        try (final QueryAdmissionGate.Ticket ignored = gate.admit()) {
          answer = client.readAnswer();
        }
        GlobalConfiguration.QUERY_QUEUE_TIMEOUT.setValue(10_000L);
        assertThat(answer.error).as("copy=%s", copy).isEqualTo("40001");
        assertThat(answer.tag).isNull();

        client.simpleQuery("SELECT 1 AS one");
        assertThat(client.readAnswer().dataRows).isEqualTo(1);
      }
  }

  @Test
  void aTerminatedStatementEndsWhenItsClientDoesNotReadAndOneThatReadsKeepsItsConnection() throws Exception {
    for (final boolean copy : new boolean[] { true, false })
      for (final boolean reads : new boolean[] { true, false })
        try (final WireClient client = new WireClient()) {
          if (copy)
            client.simpleQuery("COPY " + TYPE + " TO STDOUT");
          else
            client.extendedQuery("SELECT id, text FROM " + TYPE, 0);
          final RunningQuery statement = client.awaitWriting();
          assertThat(statement.terminate("test")).isTrue();

          if (reads) {
            assertThat(client.readAnswer().error).as("copy=%s", copy).isEqualTo("57014");
            client.simpleQuery("SELECT 1 AS one");
            assertThat(client.readAnswer().dataRows).isEqualTo(1);
          } else
            assertThat(statement.awaitEnd(60_000)).as("copy=%s", copy).isTrue();
          assertThat(statement.getOutcome()).isEqualTo(RunningQuery.Outcome.TERMINATED);
        }
  }

  @Test
  void aBackendInTheMiddleOfAWriteIsTerminated() throws Exception {
    // Left at a value the test would not wait for: the connection ends without it
    getServer(0).getConfiguration().setValue(GlobalConfiguration.NETWORK_SOCKET_TIMEOUT, 600_000);
    try (final WireClient client = new WireClient(); final Connection other = connect(); final Statement st = other.createStatement()) {
      client.simpleQuery("COPY " + TYPE + " TO STDOUT");
      final RunningQuery statement = client.awaitWriting();
      try (final ResultSet rs = st.executeQuery("SELECT pg_terminate_backend(" + client.pid + ") AS terminated")) {
        assertThat(rs.next()).isTrue();
        assertThat(rs.getBoolean("terminated")).isTrue();
      }
      assertThat(statement.awaitEnd(60_000)).isTrue();
      await().atMost(Duration.ofSeconds(60)).until(() -> PostgresNetworkExecutor.getBackend(client.pid) == null);
    }
  }

  @Test
  void theErrorOfASimpleQueryIsWrittenWithoutASlot() throws Exception {
    try (final WireClient client = new WireClient()) {
      // Each error quotes the name of the type
      final String query = "SELECT FROM " + "T".repeat(30_000);
      client.sendUntilTheServerStopsReading(query);
      assertAnotherStatementRuns();
    }
  }

  // ---------------------------------------------------------------------------------------------

  private void assertAnotherStatementRuns(final WireClient client) throws Exception {
    client.awaitWriting();
    assertAnotherStatementRuns();
  }

  /** With one slot in all, another connection's statement runs only when nothing else holds it. */
  private void assertAnotherStatementRuns() throws Exception {
    await().atMost(Duration.ofSeconds(30)).until(() -> gate.getRunning() == 0);
    try (final Connection other = connect(); final Statement st = other.createStatement();
        final ResultSet rs = st.executeQuery("SELECT 1 AS one")) {
      assertThat(rs.next()).isTrue();
      assertThat(rs.getInt("one")).isEqualTo(1);
    }
  }

  private Connection connect() throws SQLException {
    final Properties props = new Properties();
    props.setProperty("user", "root");
    props.setProperty("password", DEFAULT_PASSWORD_FOR_TESTS);
    props.setProperty("ssl", "false");
    props.setProperty("preferQueryMode", "simple");
    // In seconds: a statement that waits for another connection to be read fails the test, instead of hanging it
    props.setProperty("socketTimeout", "60");
    return DriverManager.getConnection(getServerPostgresJdbcUrl(), props);
  }

  private static final class Answer {
    private int     copyData;
    private int     dataRows;
    private long    rowBytes;
    private boolean suspended;
    private String  tag;
    private String  error;
  }

  /** A connection that reads only when it is asked to, through a small receive buffer. */
  private final class WireClient implements AutoCloseable {
    private final Socket           socket = new Socket();
    private final DataOutputStream out;
    private final DataInputStream  in;
    private final int              pid;

    private WireClient() throws Exception {
      socket.setReceiveBufferSize(16 * 1024);
      socket.connect(new InetSocketAddress("localhost", getServerPostgresPort()), 5_000);
      socket.setSoTimeout(60_000);
      out = new DataOutputStream(socket.getOutputStream());
      in = new DataInputStream(new BufferedInputStream(socket.getInputStream(), 1024));

      sendStartupMessage(out, "root", getDatabaseName());
      readMessage(in);
      sendPasswordMessage(out, DEFAULT_PASSWORD_FOR_TESTS);
      while (in.readUnsignedByte() != 'K')
        in.skipNBytes(in.readInt() - 4);
      in.readInt();
      pid = in.readInt();
      in.readInt();
      readMessageOfType(in, 'Z');
    }

    private void simpleQuery(final String query) throws Exception {
      final ByteArrayOutputStream body = new ByteArrayOutputStream();
      writeCString(body, query);
      send('Q', body);
      out.flush();
    }

    private void extendedQuery(final String query, final int limit) throws Exception {
      final ByteArrayOutputStream parse = new ByteArrayOutputStream();
      writeCString(parse, "");
      writeCString(parse, query);
      parse.writeBytes(new byte[2]);
      send('P', parse);
      final ByteArrayOutputStream bind = new ByteArrayOutputStream();
      bind.writeBytes(new byte[2 + 6]);
      send('B', bind);
      out.writeByte('E');
      out.writeInt(4 + 1 + 4);
      out.writeByte(0);
      out.writeInt(limit);
      out.writeByte('S');
      out.writeInt(4);
      out.flush();
    }

    private void send(final char type, final ByteArrayOutputStream body) throws Exception {
      out.writeByte(type);
      out.writeInt(4 + body.size());
      body.writeTo(out);
    }

    /** Waits until the thread that serves this connection is in a socket write, and answers the statement it runs. */
    private RunningQuery awaitWriting() {
      final PostgresNetworkExecutor backend = PostgresNetworkExecutor.getBackend(pid);
      awaitInWrite(backend);
      for (final RunningQuery query : getServer(0).getRunningQueries().getRunning())
        if (String.valueOf(pid).equals(query.getConnectionId()))
          return query;
      throw new AssertionError("The statement of connection " + pid + " is not listed");
    }

    /** Sends the query again and again, reading nothing, until its answers fill the connection. */
    private void sendUntilTheServerStopsReading(final String query) throws Exception {
      final PostgresNetworkExecutor backend = PostgresNetworkExecutor.getBackend(pid);
      final Thread sender = new Thread(() -> {
        try {
          for (int i = 0; i < 5_000; i++)
            simpleQuery(query);
        } catch (final Exception e) {
          // The connection is closed at the end of the test
        }
      });
      sender.setDaemon(true);
      sender.start();
      awaitInWrite(backend);
    }

    private static void awaitInWrite(final Thread backend) {
      final int[] inARow = new int[1];
      await().atMost(Duration.ofSeconds(60)).pollInterval(Duration.ofMillis(50)).until(() -> {
        boolean writing = false;
        for (final StackTraceElement frame : backend.getStackTrace())
          if (frame.getClassName().startsWith("sun.nio.ch.") && frame.getMethodName().contains("rite"))
            writing = true;
        inARow[0] = writing ? inARow[0] + 1 : 0;
        // Not a write that is only passing by
        return inARow[0] >= 30;
      });
    }

    /** Reads up to the ReadyForQuery that ends the answer. */
    private Answer readAnswer() throws Exception {
      final Answer answer = new Answer();
      while (true) {
        final int type = in.readUnsignedByte();
        final byte[] body = new byte[in.readInt() - 4];
        in.readFully(body);
        switch (type) {
        case 'd' -> {
          answer.copyData++;
          answer.rowBytes += body.length;
        }
        case 'D' -> {
          answer.dataRows++;
          answer.rowBytes += body.length;
        }
        case 's' -> answer.suspended = true;
        case 'C' -> answer.tag = new String(body, 0, body.length - 1, StandardCharsets.UTF_8);
        case 'E' -> answer.error = sqlState(body);
        case 'Z' -> {
          return answer;
        }
        default -> {
        }
        }
      }
    }

    private static String sqlState(final byte[] body) {
      for (final String field : new String(body, StandardCharsets.UTF_8).split("\0"))
        if (field.startsWith("C"))
          return field.substring(1);
      return "";
    }

    @Override
    public void close() throws Exception {
      socket.close();
    }
  }
}
