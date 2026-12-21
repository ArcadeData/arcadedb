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
import static com.arcadedb.postgres.PostgresWireMessages.messageTypesOf;
import static com.arcadedb.postgres.PostgresWireMessages.readUntilReadyForQuery;
import static com.arcadedb.postgres.PostgresWireMessages.readWireMessage;
import static com.arcadedb.postgres.PostgresWireMessages.sendParse;
import static com.arcadedb.postgres.PostgresWireMessages.sendSimpleQuery;
import static com.arcadedb.postgres.PostgresWireMessages.sendSync;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * How the executor answers frontend messages PostgreSQL treats specially: CopyData, CopyDone and CopyFail outside a COPY are read and ignored
 * (a client that is still sending a COPY's data after the server failed it must be able to read the error), a message type that does not
 * exist is answered {@code FATAL 08P01 invalid frontend message type N} before the connection ends instead of ending it silently, and a
 * Bind format code that is neither text nor binary is refused with 22023 (invalid_parameter_value, PostgreSQL's SQLSTATE for it), not
 * answered as a server fault (XX000) or silently read as text.
 */
class PostgresFrontendMessageIT extends PostgresWireProtocolTestBase {

  @ParameterizedTest(name = "message type {0}")
  @ValueSource(chars = { 'd', 'c', 'f' })
  void copyMessagesOutsideACopyAreIgnored(final char type) throws Exception {
    try (final Socket socket = connect()) {
      final DataOutputStream out = new DataOutputStream(socket.getOutputStream());
      final DataInputStream in = new DataInputStream(socket.getInputStream());
      authenticate(out, in);

      out.write(framed(type, type == 'd' ? "a,b\n".getBytes(StandardCharsets.UTF_8) : new byte[0]));
      sendSimpleQuery(out, "SELECT 1 AS one");
      final List<WireMessage> answer = readUntilReadyForQuery(in);
      assertThat(messageTypesOf(answer)).containsExactly('T', 'D', 'C', 'Z');
    }
  }

  @ParameterizedTest(name = "message type {0}")
  @ValueSource(chars = { 'c', 'f' })
  void aCopyDoneOrCopyFailLongerThanPostgresReadsEndsTheConnectionWithAnError(final char type) throws Exception {
    try (final Socket socket = connect()) {
      final DataOutputStream out = new DataOutputStream(socket.getOutputStream());
      final DataInputStream in = new DataInputStream(socket.getInputStream());
      authenticate(out, in);

      // Only the header: the length is refused as declared, so the body is not waited for. 0x80000004 is a body of 2 GB, the
      // length an int counter read as negative and skipped nothing of
      out.write(new byte[] { (byte) type, (byte) 0x80, 0, 0, 4 });
      out.flush();

      final WireMessage answer = readWireMessage(in);
      assertThat(answer.type()).isEqualTo('E');
      assertThat(errorFields(answer)).containsEntry('S', "FATAL").containsEntry('C', "08P01").containsEntry('M', "invalid message length");
      assertThatThrownBy(in::readUnsignedByte).isInstanceOfAny(EOFException.class, SocketException.class);
    }
  }

  @Test
  void aCopyDataLongerThanAStatementIsSkippedToItsEnd() throws Exception {
    try (final Socket socket = connect()) {
      final DataOutputStream out = new DataOutputStream(socket.getOutputStream());
      final DataInputStream in = new DataInputStream(socket.getInputStream());
      authenticate(out, in);

      // Filled with what reads as a Terminate message wherever the skip would stop short
      final byte[] rows = new byte[200_000];
      Arrays.fill(rows, (byte) 'X');
      out.write(framed('d', rows));
      sendSimpleQuery(out, "SELECT 1 AS one");
      assertThat(messageTypesOf(readUntilReadyForQuery(in))).containsExactly('T', 'D', 'C', 'Z');
    }
  }

  @ParameterizedTest(name = "message type {0}")
  @ValueSource(chars = { 'z', 'A' })
  void aMessageTypeThatDoesNotExistIsAnsweredBeforeTheConnectionEnds(final char type) throws Exception {
    try (final Socket socket = connect()) {
      final DataOutputStream out = new DataOutputStream(socket.getOutputStream());
      final DataInputStream in = new DataInputStream(socket.getInputStream());
      authenticate(out, in);

      out.write(framed(type, new byte[] { 1, 2, 3 }));
      out.flush();

      final WireMessage answer = readWireMessage(in);
      assertThat(answer.type()).isEqualTo('E');
      assertThat(errorFields(answer)).containsEntry('S', "FATAL").containsEntry('C', "08P01").containsEntry('M',
          "invalid frontend message type " + (int) type);
      assertThatThrownBy(in::readUnsignedByte).isInstanceOfAny(EOFException.class, SocketException.class);
    }
  }

  @Test
  void aMessageTypeIsRefusedWithoutWaitingForTheBodyItDeclares() throws Exception {
    try (final Socket socket = connect()) {
      final DataOutputStream out = new DataOutputStream(socket.getOutputStream());
      final DataInputStream in = new DataInputStream(socket.getInputStream());
      authenticate(out, in);

      // A body of 1000 bytes is declared and none is sent: the answer must not wait for it (the socket read times out otherwise)
      out.write(new byte[] { 'z', 0, 0, 0x03, (byte) 0xEC });
      out.flush();

      final WireMessage answer = readWireMessage(in);
      assertThat(answer.type()).isEqualTo('E');
      assertThat(errorFields(answer)).containsEntry('S', "FATAL").containsEntry('C', "08P01").containsEntry('M',
          "invalid frontend message type 122");
    }
  }

  /** FunctionCall exists in the protocol and is not implemented here: it is refused as unsupported, not as a type that does not exist. */
  @Test
  void aFunctionCallIsRefusedAsNotSupported() throws Exception {
    try (final Socket socket = connect()) {
      final DataOutputStream out = new DataOutputStream(socket.getOutputStream());
      final DataInputStream in = new DataInputStream(socket.getInputStream());
      authenticate(out, in);

      out.write(framed('F', new byte[] { 0, 0, 0, 1, 0, 0, 0, 0, 0, 0 }));
      out.flush();

      final WireMessage answer = readWireMessage(in);
      assertThat(answer.type()).isEqualTo('E');
      assertThat(errorFields(answer)).containsEntry('S', "FATAL").containsEntry('C', "0A000").containsEntry('M',
          "fastpath function calls are not supported");
      assertThatThrownBy(in::readUnsignedByte).isInstanceOfAny(EOFException.class, SocketException.class);
    }
  }

  /** The generic "invalid frontend message type" is the main loop's: the password stage says what it was waiting for, as PostgreSQL does. */
  @Test
  void aMessageThatIsNotThePasswordIsNamedAsSuchBeforeAuthentication() throws Exception {
    try (final Socket socket = connect()) {
      final DataOutputStream out = new DataOutputStream(socket.getOutputStream());
      final DataInputStream in = new DataInputStream(socket.getInputStream());
      sendStartupMessage(out, "root", getDatabaseName());
      readMessage(in); // AuthenticationCleartextPassword

      sendSimpleQuery(out, "SELECT 1 AS one");

      final WireMessage answer = readWireMessage(in);
      assertThat(answer.type()).isEqualTo('E');
      assertThat(errorFields(answer)).containsEntry('S', "FATAL").containsEntry('C', "08P01").containsEntry('M',
          "expected password response, got message type 81");
      assertThatThrownBy(in::readUnsignedByte).isInstanceOfAny(EOFException.class, SocketException.class);
    }
  }

  @ParameterizedTest(name = "{0}")
  @ValueSource(strings = { "parameter", "result" })
  void aFormatCodeThatIsNeitherTextNorBinaryIsRefused(final String where) throws Exception {
    try (final Socket socket = connect()) {
      final DataOutputStream out = new DataOutputStream(socket.getOutputStream());
      final DataInputStream in = new DataInputStream(socket.getInputStream());
      authenticate(out, in);

      sendParse(out, "fmt", "SELECT $1");
      final ByteArrayOutputStream body = new ByteArrayOutputStream();
      body.writeBytes("\0fmt\0".getBytes(StandardCharsets.UTF_8));
      if (where.equals("parameter"))
        body.writeBytes(new byte[] { 0, 1, 0, 2 }); // one parameter format code: 2
      else
        body.writeBytes(new byte[] { 0, 0 });
      body.writeBytes(new byte[] { 0, 1, 0, 0, 0, 1, '5' }); // one value of one byte
      if (where.equals("result"))
        body.writeBytes(new byte[] { 0, 1, 0, 9 }); // one result format code: 9
      else
        body.writeBytes(new byte[] { 0, 0 });
      out.write(framed('B', body.toByteArray()));
      sendSync(out);

      final List<WireMessage> answer = readUntilReadyForQuery(in);
      assertThat(messageTypesOf(answer)).containsExactly('1', 'E', 'Z');
      assertThat(errorFields(answer.get(1))).containsEntry('S', "ERROR").containsEntry('C', "22023").containsEntry('M',
          "unsupported format code: " + (where.equals("parameter") ? 2 : 9));

      // the connection is usable after the Sync
      sendSimpleQuery(out, "SELECT 1 AS one");
      assertThat(messageTypesOf(readUntilReadyForQuery(in))).containsExactly('T', 'D', 'C', 'Z');
    }
  }

  /** PostgreSQL's order: the counts of the Bind are checked (08P01) before any format code is looked at. */
  @Test
  void aBindWhoseCountsDoNotMatchIsRefusedForThatBeforeItsFormatCodes() throws Exception {
    try (final Socket socket = connect()) {
      final DataOutputStream out = new DataOutputStream(socket.getOutputStream());
      final DataInputStream in = new DataInputStream(socket.getInputStream());
      authenticate(out, in);

      sendParse(out, "fmt", "SELECT $1");
      final ByteArrayOutputStream body = new ByteArrayOutputStream();
      body.writeBytes("\0fmt\0".getBytes(StandardCharsets.UTF_8));
      body.writeBytes(new byte[] { 0, 2, 0, 2, 0, 2 }); // two parameter format codes, both 2
      body.writeBytes(new byte[] { 0, 1, 0, 0, 0, 1, '5' }); // one value of one byte
      body.writeBytes(new byte[] { 0, 0 });
      out.write(framed('B', body.toByteArray()));
      sendSync(out);

      final List<WireMessage> answer = readUntilReadyForQuery(in);
      assertThat(messageTypesOf(answer)).containsExactly('1', 'E', 'Z');
      assertThat(errorFields(answer.get(1))).containsEntry('C', "08P01").containsEntry('M',
          "bind message has 2 parameter formats but 1 parameters");
    }
  }

  /** PostgreSQL reads a parameter format code when it reads the parameter it applies to: the lone code of a Bind without parameters is unread. */
  @Test
  void aParameterFormatCodeThatAppliesToNoParameterIsNotLookedAt() throws Exception {
    try (final Socket socket = connect()) {
      final DataOutputStream out = new DataOutputStream(socket.getOutputStream());
      final DataInputStream in = new DataInputStream(socket.getInputStream());
      authenticate(out, in);

      sendParse(out, "fmt", "SELECT 1 AS one");
      final ByteArrayOutputStream body = new ByteArrayOutputStream();
      body.writeBytes("\0fmt\0".getBytes(StandardCharsets.UTF_8));
      body.writeBytes(new byte[] { 0, 1, 0, 2, 0, 0, 0, 0 }); // one parameter format code: 2, no parameter, no result format
      out.write(framed('B', body.toByteArray()));
      out.write(framed('E', "\0\0\0\0\0".getBytes(StandardCharsets.UTF_8)));
      sendSync(out);
      assertThat(messageTypesOf(readUntilReadyForQuery(in))).containsExactly('1', '2', 'D', 'C', 'Z');
    }
  }

  @Test
  void textAndBinaryFormatCodesStillWork() throws Exception {
    try (final Socket socket = connect()) {
      final DataOutputStream out = new DataOutputStream(socket.getOutputStream());
      final DataInputStream in = new DataInputStream(socket.getInputStream());
      authenticate(out, in);

      sendParse(out, "fmt", "SELECT $1");
      final ByteArrayOutputStream body = new ByteArrayOutputStream();
      body.writeBytes("\0fmt\0".getBytes(StandardCharsets.UTF_8));
      body.writeBytes(new byte[] { 0, 1, 0, 0, 0, 1, 0, 0, 0, 1, '5', 0, 1, 0, 1 }); // text parameter, binary result
      out.write(framed('B', body.toByteArray()));
      out.write(framed('E', "\0\0\0\0\0".getBytes(StandardCharsets.UTF_8)));
      sendSync(out);
      assertThat(messageTypesOf(readUntilReadyForQuery(in))).containsExactly('1', '2', 'D', 'C', 'Z');
    }
  }

  private Socket connect() throws Exception {
    final Socket socket = new Socket();
    socket.connect(new InetSocketAddress("localhost", getServerPostgresPort()), 2000);
    socket.setSoTimeout(20_000);
    return socket;
  }

  private void authenticate(final DataOutputStream out, final DataInputStream in) throws Exception {
    sendStartupMessage(out, "root", getDatabaseName());
    readMessage(in); // AuthenticationCleartextPassword
    sendPasswordMessage(out, DEFAULT_PASSWORD_FOR_TESTS);
    readMessageOfType(in, 'Z');
  }

  private static byte[] framed(final char type, final byte[] body) {
    final ByteArrayOutputStream out = new ByteArrayOutputStream();
    out.write(type);
    out.writeBytes(new byte[] { (byte) ((body.length + 4) >>> 24), (byte) ((body.length + 4) >>> 16), (byte) ((body.length + 4) >>> 8),
        (byte) (body.length + 4) });
    out.writeBytes(body);
    return out.toByteArray();
  }
}
