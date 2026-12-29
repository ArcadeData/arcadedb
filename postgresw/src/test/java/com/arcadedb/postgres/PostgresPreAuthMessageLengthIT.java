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

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.SocketException;
import java.net.SocketTimeoutException;
import java.util.Arrays;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.fail;

/**
 * The message a client sends after the startup message, before it has authenticated, is held to what a password can be: the
 * length it declares is checked when it is read, and a client that declares more has its connection closed without the server
 * waiting for the rest.
 *
 * @author lvca
 */
class PostgresPreAuthMessageLengthIT extends PostgresWireProtocolTestBase {

  private static final int READ_TIMEOUT_MS = 10_000;

  @Test
  void aPasswordMessageDeclaringMoreThanAPasswordCanHoldEndsTheConnectionWithoutItsBody() throws Exception {
    try (final Socket socket = connect()) {
      final DataOutputStream out = new DataOutputStream(socket.getOutputStream());
      final DataInputStream in = new DataInputStream(socket.getInputStream());
      sendStartupMessage(out, "root", getDatabaseName());
      assertThat(readMessageType(in)).as("the request for the password").isEqualTo((int) 'R');

      // A password message that declares 100MB, a few bytes of it, then nothing
      final byte[] start = new byte[100];
      Arrays.fill(start, (byte) 'a');
      out.writeByte('p');
      out.writeInt(100_000_000);
      out.write(start);
      out.flush();

      assertTheConnectionEnds(in);
    }
  }

  @Test
  void aMessageOfAnotherTypeDeclaringMoreThanAPasswordCanHoldEndsTheConnectionWithoutItsBody() throws Exception {
    try (final Socket socket = connect()) {
      final DataOutputStream out = new DataOutputStream(socket.getOutputStream());
      final DataInputStream in = new DataInputStream(socket.getInputStream());
      sendStartupMessage(out, "root", getDatabaseName());
      assertThat(readMessageType(in)).as("the request for the password").isEqualTo((int) 'R');

      out.writeByte('Q');
      out.writeInt(Integer.MAX_VALUE);
      out.write(new byte[100]);
      out.flush();

      assertTheConnectionEnds(in);
    }
  }

  @Test
  void aPasswordMessageWithinTheLimitStillAuthenticates() throws Exception {
    try (final Socket socket = connect()) {
      final DataOutputStream out = new DataOutputStream(socket.getOutputStream());
      final DataInputStream in = new DataInputStream(socket.getInputStream());
      sendStartupMessage(out, "root", getDatabaseName());
      assertThat(readMessageType(in)).as("the request for the password").isEqualTo((int) 'R');

      sendPasswordMessage(out, DEFAULT_PASSWORD_FOR_TESTS);

      // AuthenticationOk
      assertThat(readMessageType(in)).isEqualTo((int) 'R');
    }
  }

  private Socket connect() throws Exception {
    final Socket socket = new Socket();
    socket.connect(new InetSocketAddress("localhost", getServerPostgresPort()), 5_000);
    socket.setSoTimeout(READ_TIMEOUT_MS);
    return socket;
  }

  /** The server may send an error first, and then it closes the connection: a read that times out means it kept it open. */
  private static void assertTheConnectionEnds(final DataInputStream in) throws Exception {
    try {
      // Whatever the server sends, it has to end the connection: reading to the end finds it
      while (in.read() != -1) {
      }
    } catch (final SocketTimeoutException e) {
      fail("the server kept the connection open, waiting for the rest of the message");
    } catch (final EOFException | SocketException e) {
      // The connection ended
    }
  }
}
