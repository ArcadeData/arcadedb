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
import org.junit.jupiter.api.Test;
import org.postgresql.PGConnection;

import javax.net.ssl.SSLSocket;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * Issue #8840: with {@code arcadedb.postgres.ssl=OPTIONAL} the client chooses, and a client that negotiates TLS
 * through the SSLRequest handshake (the JDBC driver at {@code sslmode=require}, {@code psql}, Spark) is served.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class PostgresTlsOptionalIT extends PostgresTlsTestBase {
  @Override
  protected String tlsMode() {
    return "OPTIONAL";
  }

  @Override
  public void setTestConfiguration() {
    super.setTestConfiguration();
    // The stalled-handshake test waits for this pre-authentication timeout to close the connection.
    GlobalConfiguration.NETWORK_SOCKET_TIMEOUT.setValue(3000);
  }

  @Test
  void jdbcSslmodeRequireIsServed() throws Exception {
    try (final Connection connection = connect(true)) {
      assertThat(selectOne(connection)).isEqualTo(1);
    }
  }

  @Test
  void plaintextClientIsStillServed() throws Exception {
    try (final Connection connection = connect(false)) {
      assertThat(selectOne(connection)).isEqualTo(1);
    }
  }

  @Test
  void serverAnswersSAndTheStartupRunsInsideTls() throws Exception {
    try (final Socket socket = newSocket()) {
      assertThat(sslRequestAnswer(socket)).isEqualTo((byte) 'S');

      try (final SSLSocket tls = startClientTls(socket)) {
        assertThat(tls.getSession().getProtocol()).startsWith("TLS");

        final DataOutputStream out = new DataOutputStream(tls.getOutputStream());
        final DataInputStream in = new DataInputStream(tls.getInputStream());
        sendStartupMessage(out, "root", getDatabaseName());
        // THE SERVER ASKS FOR A CLEAR-TEXT PASSWORD: 'R', length 8, code 3
        assertThat(in.readByte()).isEqualTo((byte) 'R');
        assertThat(in.readInt()).isEqualTo(8);
        assertThat(in.readInt()).isEqualTo(3);
      }
    }
  }

  @Test
  void gssEncryptionRequestIsAnsweredNAndTheSslRequestStillWorks() throws Exception {
    try (final Socket socket = newSocket()) {
      final DataOutputStream out = new DataOutputStream(socket.getOutputStream());
      out.write(ByteBuffer.allocate(8).putInt(8).putInt(GSSENC_REQUEST_CODE).array());
      out.flush();
      assertThat(new DataInputStream(socket.getInputStream()).readByte()).isEqualTo((byte) 'N');

      assertThat(sslRequestAnswer(socket)).isEqualTo((byte) 'S');
    }
  }

  @Test
  void aSecondSslRequestInsideTlsClosesTheConnection() throws Exception {
    try (final Socket socket = newSocket()) {
      assertThat(sslRequestAnswer(socket)).isEqualTo((byte) 'S');

      try (final SSLSocket tls = startClientTls(socket)) {
        final DataOutputStream out = new DataOutputStream(tls.getOutputStream());
        out.writeInt(8);
        out.writeInt(SSL_REQUEST_CODE);
        out.flush();
        assertThat(tls.getInputStream().read()).isEqualTo(-1);
      }
    }
  }

  @Test
  void bytesPipelinedBehindTheSslRequestAreRefusedWithoutAnswering() throws Exception {
    try (final Socket socket = newSocket()) {
      final DataOutputStream out = new DataOutputStream(socket.getOutputStream());
      // THE SSLREQUEST AND FOUR MORE BYTES IN ONE WRITE: THE CLIENT DID NOT WAIT FOR THE ANSWER
      final ByteBuffer packet = ByteBuffer.allocate(12);
      packet.putInt(8).putInt(SSL_REQUEST_CODE).putInt(0x16030100);
      out.write(packet.array());
      out.flush();
      assertThat(readOrClosed(socket.getInputStream())).isEqualTo(-1);
    }
    assertServerStillServes();
  }

  @Test
  void aHandshakeFailureClosesTheConnectionAndTheServerKeepsServing() throws Exception {
    try (final Socket socket = newSocket()) {
      assertThat(sslRequestAnswer(socket)).isEqualTo((byte) 'S');
      final DataOutputStream out = new DataOutputStream(socket.getOutputStream());
      out.write(new byte[] { 'n', 'o', 't', ' ', 't', 'l', 's', '!', 0, 0, 0, 0, 0, 0, 0, 0 });
      out.flush();
      assertThat(readOrClosed(socket.getInputStream())).isNotEqualTo('S');
    }
    assertServerStillServes();
  }

  @Test
  void aClientThatStallsAfterSIsClosedByThePreAuthTimeout() throws Exception {
    try (final Socket socket = newSocket()) {
      assertThat(sslRequestAnswer(socket)).isEqualTo((byte) 'S');
      // NO CLIENTHELLO: THE SERVER MUST GIVE UP ON ITS OWN
      assertThat(readOrClosed(socket.getInputStream())).isEqualTo(-1);
    }
    assertServerStillServes();
  }

  @Test
  void aBackendInTheMiddleOfAWriteIsTerminatedOverTls() throws Exception {
    final Connection client = connect(true);
    try (final Connection other = connect(true); final Statement st = other.createStatement()) {
      // A termination that waits for the write it has to end fails the test, instead of hanging it
      other.setNetworkTimeout(Runnable::run, 60_000);
      final PGConnection copying = client.unwrap(PGConnection.class);
      final int pid = copying.getBackendPID();
      // Started and never read: far more rows than the connection buffers
      copying.getCopyAPI().copyOut("{cypher}COPY (UNWIND range(1, 15000) AS id RETURN id, '" + "x".repeat(1_000) + "' AS text) TO STDOUT");
      final PostgresNetworkExecutor backend = PostgresNetworkExecutor.getBackend(pid);
      // Longer than a write that is only passing by
      await().during(Duration.ofSeconds(1)).atMost(Duration.ofSeconds(60)).until(() -> isWriting(backend));

      try (final ResultSet rs = st.executeQuery("SELECT pg_terminate_backend(" + pid + ") AS terminated")) {
        assertThat(rs.next()).isTrue();
        assertThat(rs.getBoolean("terminated")).isTrue();
      }
      await().atMost(Duration.ofSeconds(60)).until(() -> PostgresNetworkExecutor.getBackend(pid) == null);
    } finally {
      // Not close(), which reads the rest of the copy
      client.abort(Runnable::run);
    }
    assertServerStillServes();
  }

  private static boolean isWriting(final Thread backend) {
    for (final StackTraceElement frame : backend.getStackTrace())
      if (frame.getClassName().startsWith("sun.nio.ch.") && frame.getMethodName().contains("rite"))
        return true;
    return false;
  }

  private void assertServerStillServes() throws Exception {
    try (final Connection connection = connect(true)) {
      assertThat(selectOne(connection)).isEqualTo(1);
    }
  }
}
