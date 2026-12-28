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

import com.arcadedb.server.ArcadeDBServer;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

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
 * The replies of a statement are written to the socket as one write, as PostgreSQL's backend does (it flushes at ReadyForQuery): the
 * server used to flush after every reply message, so a point read or an insert went out as three to five writes and TCP segments
 * (ParseComplete, BindComplete, RowDescription, the DataRows, CommandComplete, ReadyForQuery), with {@code TCP_NODELAY} set.
 * <p>
 * The executor is run on a socket of this test's own that counts the writes that reach it: the stream under the executor's buffer sees
 * exactly one {@code write} per flush, for a reply smaller than that buffer (8 KiB) as the ones here are: a larger one is as many
 * writes as buffers it fills.
 * <p>
 * The listener takes its port from the system and is never released before the client dials it, bound to the address the client
 * dials: the shape {@code HardcodedTestServerPortsTest} accepts for a listener the test holds itself.
 */
class PostgresReplyCoalescingIT extends PostgresWireProtocolTestBase {

  /** A socket whose output counts the writes made to it. */
  private static final class CountingSocket extends Socket {
    final AtomicInteger writes = new AtomicInteger();
    private OutputStream counting;

    @Override
    public synchronized OutputStream getOutputStream() throws IOException {
      if (counting == null) {
        final OutputStream real = super.getOutputStream();
        counting = new OutputStream() {
          @Override
          public void write(final int b) throws IOException {
            writes.incrementAndGet();
            real.write(b);
          }

          @Override
          public void write(final byte[] b, final int off, final int len) throws IOException {
            writes.incrementAndGet();
            real.write(b, off, len);
          }

          @Override
          public void flush() throws IOException {
            real.flush();
          }
        };
      }
      return counting;
    }
  }

  @Test
  void theRepliesOfAStatementAreOneWrite() throws Exception {
    final ArcadeDBServer server = getServer(0);
    getServerDatabase(0, getDatabaseName()).command("sql", "CREATE DOCUMENT TYPE CoalesceT");
    getServerDatabase(0, getDatabaseName()).command("sql", "INSERT INTO CoalesceT SET id = 1");

    final CountingSocket[] served = new CountingSocket[1];
    try (final ServerSocket listener = new ServerSocket(0, 50, InetAddress.getLoopbackAddress()) {
      @Override
      public Socket accept() throws IOException {
        final CountingSocket socket = new CountingSocket();
        implAccept(socket);
        served[0] = socket;
        return socket;
      }
    }) {
      final Thread accepting = new Thread(() -> {
        try {
          final Socket socket = listener.accept();
          new PostgresNetworkExecutor(server, socket, null, null, new PostgresSslHelper(server.getConfiguration())).start();
        } catch (final IOException e) {
          throw new IllegalStateException(e);
        }
      });
      accepting.start();

      try (final Socket client = new Socket()) {
        client.connect(new InetSocketAddress(listener.getInetAddress(), listener.getLocalPort()), 2000);
        client.setSoTimeout(20_000);
        final DataOutputStream out = new DataOutputStream(client.getOutputStream());
        final DataInputStream in = new DataInputStream(client.getInputStream());

        sendStartupMessage(out, "root", getDatabaseName());
        readMessage(in); // AuthenticationCleartextPassword
        sendPasswordMessage(out, DEFAULT_PASSWORD_FOR_TESTS);
        readMessageOfType(in, 'Z');
        accepting.join();
        final CountingSocket socket = served[0];

        // One packet from the client: Parse, Bind, Describe, Execute, Sync, as pgjdbc sends a statement it executes once
        final ByteArrayOutputStream pipeline = new ByteArrayOutputStream();
        final DataOutputStream pipelineOut = new DataOutputStream(pipeline);
        sendParse(pipelineOut, "", "SELECT id FROM CoalesceT WHERE id = $1");
        sendBind(pipelineOut, "", "", "1");
        sendDescribe(pipelineOut, 'P', "");
        sendExecute(pipelineOut, "");
        sendSync(pipelineOut);
        final int before = socket.writes.get();
        out.write(pipeline.toByteArray());
        out.flush();

        final List<WireMessage> extended = readUntilReadyForQuery(in);
        assertThat(messageTypesOf(extended)).containsExactly('1', '2', 'T', 'D', 'C', 'Z');
        assertThat(socket.writes.get() - before).as("writes of the extended protocol reply").isEqualTo(1);

        final int beforeSimple = socket.writes.get();
        sendSimpleQuery(out, "SELECT id FROM CoalesceT");
        final List<WireMessage> simple = readUntilReadyForQuery(in);
        assertThat(messageTypesOf(simple)).containsExactly('T', 'D', 'C', 'Z');
        assertThat(socket.writes.get() - beforeSimple).as("writes of the simple query reply").isEqualTo(1);

        // An answer the client waits for without a Sync still goes out: Parse + Describe + Flush
        final ByteArrayOutputStream describe = new ByteArrayOutputStream();
        final DataOutputStream describeOut = new DataOutputStream(describe);
        sendParse(describeOut, "described", "SELECT id FROM CoalesceT");
        sendDescribe(describeOut, 'S', "described");
        describeOut.writeByte('H');
        describeOut.writeInt(4);
        out.write(describe.toByteArray());
        out.flush();
        assertThat(readWireMessage(in).type()).as("ParseComplete answered to a Flush").isEqualTo('1');
        assertThat(readWireMessage(in).type()).as("ParameterDescription").isEqualTo('t');
        assertThat(readWireMessage(in).type()).as("RowDescription").isEqualTo('T');

        // And so does one it asked neither a Sync nor a Flush for: the server sends what it owes before it waits for the client
        final ByteArrayOutputStream parse = new ByteArrayOutputStream();
        sendParse(new DataOutputStream(parse), "unasked", "SELECT id FROM CoalesceT");
        out.write(parse.toByteArray());
        out.flush();
        assertThat(readWireMessage(in).type()).as("ParseComplete answered to a client that only waits").isEqualTo('1');

        sendSync(out);
        assertThat(messageTypesOf(readUntilReadyForQuery(in))).containsExactly('Z');

        // A statement that fails in the middle of a pipeline: what precedes the error, the error and the ReadyForQuery all arrive
        final ByteArrayOutputStream failing = new ByteArrayOutputStream();
        final DataOutputStream failingOut = new DataOutputStream(failing);
        sendParse(failingOut, "", "SELECT id FROM CoalesceT");
        sendBind(failingOut, "", "");
        sendExecute(failingOut, "");
        sendParse(failingOut, "", "SELECT FROM CoalesceMissingType");
        sendBind(failingOut, "", "");
        sendExecute(failingOut, "");
        sendSync(failingOut);
        out.write(failing.toByteArray());
        out.flush();
        final List<Character> failed = messageTypesOf(readUntilReadyForQuery(in));
        assertThat(failed).startsWith('1', '2', 'D', 'C').contains('E').endsWith('Z');
      }
    }
  }

  private static WireMessage readWireMessage(final DataInputStream in) throws Exception {
    return PostgresWireMessages.readWireMessage(in);
  }
}
