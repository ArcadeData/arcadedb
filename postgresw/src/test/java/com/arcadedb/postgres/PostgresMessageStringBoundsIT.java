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
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.SocketException;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;

import static com.arcadedb.postgres.PostgresWireMessages.WireMessage;
import static com.arcadedb.postgres.PostgresWireMessages.errorFields;
import static com.arcadedb.postgres.PostgresWireMessages.firstDataRowValue;
import static com.arcadedb.postgres.PostgresWireMessages.messageTypesOf;
import static com.arcadedb.postgres.PostgresWireMessages.readUntilReadyForQuery;
import static com.arcadedb.postgres.PostgresWireMessages.readWireMessage;
import static com.arcadedb.postgres.PostgresWireMessages.sendBind;
import static com.arcadedb.postgres.PostgresWireMessages.sendParse;
import static com.arcadedb.postgres.PostgresWireMessages.sendSimpleQuery;
import static com.arcadedb.postgres.PostgresWireMessages.sendSync;
import static com.arcadedb.postgres.PostgresWireMessages.sqlStateOf;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The text of a simple Query, and the name a Describe, Close or Execute carries, are held to the length their message declares
 * (issue #15572): a string with no terminator inside its message does not take the messages behind it, and one whose terminator
 * comes early does not leave the rest of its message to be read as the next one.
 * <p>
 * A connection that lost step with its client either waits for bytes that never come or answers a message that was never sent, so
 * every socket has a read timeout that turns the wait into a failure instead of a stuck build. The timeout is a hang detector, not
 * a latency bound.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class PostgresMessageStringBoundsIT extends PostgresWireProtocolTestBase {
  private static final String TYPE_NAME          = "QueryBoundsT";
  private static final int    READ_TIMEOUT_MS    = 20_000;
  /** What the server reads a name or a statement text into, terminator included. */
  private static final int    READ_BUFFER_LENGTH = 32 * 1024;
  private static final String SQLSTATE_PROTOCOL  = "08P01";
  /** The longest statement text the server of this test accepts: a statement is not bounded by the read buffer (issue #14305). */
  private static final int    STATEMENT_LIMIT    = 200_000;

  @Override
  public void setTestConfiguration() {
    super.setTestConfiguration();
    // Read when the server starts, so it has to be in place before it comes up
    GlobalConfiguration.POSTGRES_MAX_PARAM_SIZE.setValue(STATEMENT_LIMIT);
  }

  @AfterEach
  @Override
  public void endTest() {
    GlobalConfiguration.POSTGRES_MAX_PARAM_SIZE.reset();
    super.endTest();
  }

  @BeforeEach
  void createType() {
    getServerDatabase(0, getDatabaseName()).getSchema().getOrCreateDocumentType(TYPE_NAME);
  }

  /** The message behind the unterminated one is answered as itself, rather than read as the tail of the first text. */
  @ParameterizedTest(name = "{0}")
  @ValueSource(strings = { "a short text", "no text at all", "a text longer than the read buffer",
      "a text longer than a statement may be" })
  void aQueryThatIsNotTerminatedInsideItsMessageDoesNotTakeTheNextMessage(final String shape) throws Exception {
    try (final Socket socket = connectedSocket()) {
      final DataOutputStream out = new DataOutputStream(socket.getOutputStream());
      final DataInputStream in = new DataInputStream(socket.getInputStream());
      authenticate(out, in);

      final byte[] text = switch (shape) {
        case "a short text" -> "SELECT 1".getBytes(StandardCharsets.UTF_8);
        case "no text at all" -> new byte[0];
        case "a text longer than the read buffer" -> {
          final byte[] blanks = new byte[READ_BUFFER_LENGTH + 100];
          Arrays.fill(blanks, (byte) ' ');
          yield blanks;
        }
        default -> {
          // Unterminated comes first: a text past the maximum whose message ends before its terminator is not a too long one
          final byte[] blanks = new byte[STATEMENT_LIMIT + 100];
          Arrays.fill(blanks, (byte) ' ');
          yield blanks;
        }
      };

      // Both messages in one write, so the second is on the wire when the first is read
      final ByteArrayOutputStream wire = new ByteArrayOutputStream();
      wire.writeBytes(framed('Q', text));
      wire.writeBytes(framed('Q', cString("SELECT 42 AS answer")));
      out.write(wire.toByteArray());
      out.flush();

      assertRefusedAndStillInStep(readUntilReadyForQuery(in));

      final List<WireMessage> second = readUntilReadyForQuery(in);
      assertThat(messageTypesOf(second)).doesNotContain('E');
      assertThat(firstDataRowValue(second)).isEqualTo("42");
    }
  }

  /** The bytes after the terminator belong to the message that declared them: they are not the header of a next message. */
  @ParameterizedTest(name = "{0}")
  @ValueSource(strings = { "one byte", "a whole forged message", "a second terminated text" })
  void aQueryWithBytesAfterItsTerminatorIsRefusedAndThoseBytesAreNotReadAsAMessage(final String trailing) throws Exception {
    try (final Socket socket = connectedSocket()) {
      final DataOutputStream out = new DataOutputStream(socket.getOutputStream());
      final DataInputStream in = new DataInputStream(socket.getInputStream());
      authenticate(out, in);

      final ByteArrayOutputStream body = new ByteArrayOutputStream();
      body.writeBytes(cString("SELECT 1"));
      switch (trailing) {
      case "one byte" -> body.write('x');
      case "a whole forged message" -> body.writeBytes(framed('Q', cString("INSERT INTO " + TYPE_NAME + " SET k = 1")));
      default -> body.writeBytes(cString("INSERT INTO " + TYPE_NAME + " SET k = 1"));
      }
      out.write(framed('Q', body.toByteArray()));
      out.flush();

      assertRefusedAndStillInStep(readUntilReadyForQuery(in));

      sendSimpleQuery(out, "SELECT 42 AS answer");
      final List<WireMessage> next = readUntilReadyForQuery(in);
      assertThat(messageTypesOf(next)).doesNotContain('E');
      assertThat(firstDataRowValue(next)).isEqualTo("42");
    }

    assertNothingWasInserted();
  }

  /**
   * A Query met while the pipeline waits for its Sync is dropped by its length, whatever is inside it: the Sync behind it is still
   * read as a Sync, and the text is not run.
   */
  @ParameterizedTest(name = "{0}")
  @ValueSource(strings = { "not terminated", "bytes after the terminator", "longer than the read buffer" })
  void aMalformedQueryIsDroppedByItsLengthWhileThePipelineWaitsForItsSync(final String shape) throws Exception {
    try (final Socket socket = connectedSocket()) {
      final DataOutputStream out = new DataOutputStream(socket.getOutputStream());
      final DataInputStream in = new DataInputStream(socket.getInputStream());
      authenticate(out, in);

      // A Bind of a statement that does not exist fails, and the messages up to the Sync are dropped
      sendBind(out, "", "missing");

      final String insert = "INSERT INTO " + TYPE_NAME + " SET k = 2";
      final ByteArrayOutputStream body = new ByteArrayOutputStream();
      switch (shape) {
      case "not terminated" -> body.writeBytes(insert.getBytes(StandardCharsets.UTF_8));
      case "bytes after the terminator" -> {
        body.writeBytes(cString(insert));
        body.writeBytes(framed('Q', cString(insert)));
      }
      default -> body.writeBytes(cString(insert + " ".repeat(READ_BUFFER_LENGTH)));
      }
      final ByteArrayOutputStream wire = new ByteArrayOutputStream();
      wire.writeBytes(framed('Q', body.toByteArray()));
      wire.writeBytes(framed('S', new byte[0]));
      out.write(wire.toByteArray());
      out.flush();

      // The failed Bind's error, then the ReadyForQuery of the Sync: nothing for the dropped Query
      assertThat(messageTypesOf(readUntilReadyForQuery(in))).containsExactly('E', 'Z');

      sendSimpleQuery(out, "SELECT 42 AS answer");
      final List<WireMessage> next = readUntilReadyForQuery(in);
      assertThat(messageTypesOf(next)).doesNotContain('E');
      assertThat(firstDataRowValue(next)).isEqualTo("42");
    }

    assertNothingWasInserted();
  }

  /** A well-formed text the read buffer cannot hold is a statement as any other (issue #14305), read within its message. */
  @Test
  void aWellFormedQueryLongerThanTheReadBufferIsRunAndTheConnectionStaysInStep() throws Exception {
    try (final Socket socket = connectedSocket()) {
      final DataOutputStream out = new DataOutputStream(socket.getOutputStream());
      final DataInputStream in = new DataInputStream(socket.getInputStream());
      authenticate(out, in);

      // Both messages in one write, so the second is on the wire when the first is read
      final ByteArrayOutputStream wire = new ByteArrayOutputStream();
      wire.writeBytes(framed('Q', cString("SELECT 41 AS answer" + " ".repeat(READ_BUFFER_LENGTH))));
      wire.writeBytes(framed('Q', cString("SELECT 42 AS answer")));
      out.write(wire.toByteArray());
      out.flush();

      final List<WireMessage> first = readUntilReadyForQuery(in);
      assertThat(messageTypesOf(first)).doesNotContain('E');
      assertThat(firstDataRowValue(first)).isEqualTo("41");

      final List<WireMessage> second = readUntilReadyForQuery(in);
      assertThat(messageTypesOf(second)).doesNotContain('E');
      assertThat(firstDataRowValue(second)).isEqualTo("42");
    }
  }

  /**
   * A well-formed text longer than a statement may be is an error of that statement, told apart from a malformed one, and the
   * message behind it is answered as itself.
   */
  @ParameterizedTest(name = "{0}")
  @ValueSource(ints = { 1, 100_000 })
  void aWellFormedQueryLongerThanAStatementMayBeFailsAndTheConnectionStaysInStep(final int excess) throws Exception {
    try (final Socket socket = connectedSocket()) {
      final DataOutputStream out = new DataOutputStream(socket.getOutputStream());
      final DataInputStream in = new DataInputStream(socket.getInputStream());
      authenticate(out, in);

      final String query = "SELECT 1";
      final ByteArrayOutputStream wire = new ByteArrayOutputStream();
      wire.writeBytes(framed('Q', cString(query + " ".repeat(STATEMENT_LIMIT + excess - query.length()))));
      wire.writeBytes(framed('Q', cString("SELECT 42 AS answer")));
      out.write(wire.toByteArray());
      out.flush();

      final List<WireMessage> answers = readUntilReadyForQuery(in);
      assertThat(messageTypesOf(answers)).containsExactly('E', 'Z');
      assertThat(sqlStateOf(answers)).isEqualTo("54000");
      assertThat(errorFields(answers.get(0)).get('S')).isEqualTo("ERROR");

      final List<WireMessage> next = readUntilReadyForQuery(in);
      assertThat(messageTypesOf(next)).doesNotContain('E');
      assertThat(firstDataRowValue(next)).isEqualTo("42");
    }
  }

  /** The longest text a statement may be is still run. */
  @Test
  void aQueryOfExactlyTheLongestStatementIsRun() throws Exception {
    try (final Socket socket = connectedSocket()) {
      final DataOutputStream out = new DataOutputStream(socket.getOutputStream());
      final DataInputStream in = new DataInputStream(socket.getInputStream());
      authenticate(out, in);

      final String query = "SELECT 42 AS answer";
      sendSimpleQuery(out, query + " ".repeat(STATEMENT_LIMIT - query.length()));
      final List<WireMessage> answers = readUntilReadyForQuery(in);
      assertThat(messageTypesOf(answers)).doesNotContain('E');
      assertThat(firstDataRowValue(answers)).isEqualTo("42");
    }
  }

  /** The longest text the read buffer holds, its terminator included, is still run. */
  @Test
  void aQueryThatExactlyFillsTheReadBufferIsRun() throws Exception {
    try (final Socket socket = connectedSocket()) {
      final DataOutputStream out = new DataOutputStream(socket.getOutputStream());
      final DataInputStream in = new DataInputStream(socket.getInputStream());
      authenticate(out, in);

      final String query = "SELECT 42 AS answer";
      sendSimpleQuery(out, query + " ".repeat(READ_BUFFER_LENGTH - 1 - query.length()));
      final List<WireMessage> answers = readUntilReadyForQuery(in);
      assertThat(messageTypesOf(answers)).doesNotContain('E');
      assertThat(firstDataRowValue(answers)).isEqualTo("42");
    }
  }

  @ParameterizedTest(name = "{0}")
  @ValueSource(strings = { "describe, name not terminated", "describe, bytes after the name", "describe, no body",
      "close, name not terminated", "close, bytes after the name", "close, no body", "execute, name not terminated",
      "execute, bytes after the row limit", "execute, no room for the row limit", "execute, name fills the read buffer" })
  void aNameThatDoesNotFitItsMessageIsRefused(final String shape) throws Exception {
    try (final Socket socket = connectedSocket()) {
      final DataOutputStream out = new DataOutputStream(socket.getOutputStream());
      final DataInputStream in = new DataInputStream(socket.getInputStream());
      authenticate(out, in);

      sendParse(out, "s", "SELECT 1");
      readWireMessage(in); // ParseComplete
      sendBind(out, "p", "s");
      readWireMessage(in); // BindComplete

      final char type = shape.startsWith("describe") ? 'D' : shape.startsWith("close") ? 'C' : 'E';
      final ByteArrayOutputStream body = new ByteArrayOutputStream();
      if (type != 'E' && !shape.endsWith("no body"))
        body.write('P');
      switch (shape.substring(shape.indexOf(',') + 2)) {
      case "name not terminated" -> body.writeBytes("p".getBytes(StandardCharsets.UTF_8));
      case "bytes after the name" -> {
        body.writeBytes(cString("p"));
        body.write('x');
      }
      case "bytes after the row limit" -> {
        body.writeBytes(cString("p"));
        body.writeBytes(new byte[5]);
      }
      case "no room for the row limit" -> {
        body.writeBytes(cString("p"));
        body.writeBytes(new byte[3]);
      }
      case "name fills the read buffer" -> {
        final byte[] name = new byte[READ_BUFFER_LENGTH];
        Arrays.fill(name, (byte) 'a');
        body.writeBytes(name);
        body.writeBytes(new byte[5]);
      }
      default -> {
        // no body
      }
      }

      // The Sync is on the wire behind the message, where a read past the end of the message would find it
      final ByteArrayOutputStream wire = new ByteArrayOutputStream();
      wire.writeBytes(framed(type, body.toByteArray()));
      wire.writeBytes(framed('S', new byte[0]));
      out.write(wire.toByteArray());
      out.flush();

      final WireMessage answer = readWireMessage(in);
      assertThat(answer.type()).isEqualTo('E');
      assertThat(errorFields(answer).get('C')).isEqualTo(SQLSTATE_PROTOCOL);
      assertThatThrownBy(in::readUnsignedByte).isInstanceOfAny(EOFException.class, SocketException.class);
    }

    // A refused connection must not have wedged the listener: a new client is served right after
    try (final Socket socket = connectedSocket()) {
      final DataOutputStream out = new DataOutputStream(socket.getOutputStream());
      final DataInputStream in = new DataInputStream(socket.getInputStream());
      authenticate(out, in);
      sendSimpleQuery(out, "SELECT 1");
      assertThat(messageTypesOf(readUntilReadyForQuery(in))).doesNotContain('E');
    }
  }

  /** An ErrorResponse naming the protocol and a ReadyForQuery: the message was read whole, so the connection goes on. */
  private static void assertRefusedAndStillInStep(final List<WireMessage> answers) {
    assertThat(messageTypesOf(answers)).containsExactly('E', 'Z');
    assertThat(sqlStateOf(answers)).isEqualTo(SQLSTATE_PROTOCOL);
    assertThat(errorFields(answers.get(0)).get('S')).isEqualTo("ERROR");
  }

  private void assertNothingWasInserted() {
    final Database database = getServerDatabase(0, getDatabaseName());
    assertThat(database.countType(TYPE_NAME, false)).isZero();
  }

  private Socket connectedSocket() throws Exception {
    final Socket socket = new Socket();
    socket.connect(new InetSocketAddress("localhost", getServerPostgresPort()), 2000);
    socket.setSoTimeout(READ_TIMEOUT_MS);
    return socket;
  }

  private void authenticate(final DataOutputStream out, final DataInputStream in) throws Exception {
    sendStartupMessage(out, "root", getDatabaseName());
    readMessage(in); // AuthenticationCleartextPassword
    sendPasswordMessage(out, DEFAULT_PASSWORD_FOR_TESTS);
    readMessageOfType(in, 'Z'); // AuthenticationOk/BackendKeyData/ParameterStatus.../ReadyForQuery
  }

  private static byte[] cString(final String text) {
    final ByteArrayOutputStream out = new ByteArrayOutputStream();
    writeCString(out, text);
    return out.toByteArray();
  }

  private static byte[] framed(final char type, final byte[] body) {
    final ByteArrayOutputStream message = new ByteArrayOutputStream(body.length + 5);
    message.write(type);
    final int length = 4 + body.length;
    message.write(length >>> 24);
    message.write(length >>> 16);
    message.write(length >>> 8);
    message.write(length);
    message.writeBytes(body);
    return message.toByteArray();
  }
}
