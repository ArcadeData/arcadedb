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
package com.arcadedb.bolt;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.bolt.message.BoltMessage;
import com.arcadedb.bolt.packstream.PackStreamWriter;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.OutputStream;
import java.net.Socket;
import java.net.SocketException;
import java.net.SocketTimeoutException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayDeque;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.fail;

/**
 * A connection that has not logged on is read for much smaller messages and WebSocket frames than one that has: the
 * configured limits (16MB by default) apply once the connection is authenticated, and again after a LOGOFF. The request
 * of a connection that has not logged on is a HELLO or a LOGON, which are a few hundred bytes, or a token of about 1MB at
 * the most.
 * <p>
 * The server runs with the default limits here: a test that lowers them would not tell the two limits apart.
 *
 * @author lvca
 */
class BoltPreAuthMessageLimitIT extends BaseBoltServerTest {
  private static final int READ_TIMEOUT_MS = 10_000;

  /** Above what a connection that has not logged on is read for, and well below the default limit of one that has. */
  private static final int ABOVE_THE_LIMIT = 3 * 1024 * 1024;

  /** The largest credentials field a client has a reason to send: a bearer token. */
  private static final int LARGE_CREDENTIALS = 1024 * 1024;

  private static final int FRAGMENT_SIZE = 512 * 1024;

  @Override
  public void setTestConfiguration() {
    super.setTestConfiguration();
    GlobalConfiguration.SERVER_PLUGINS.setValue("Bolt:com.arcadedb.bolt.BoltProtocolPlugin");
  }

  @AfterEach
  @Override
  public void endTest() {
    GlobalConfiguration.SERVER_PLUGINS.setValue("");
    super.endTest();
  }

  /** The sizes the tests send are on the two sides of the limit, and the configured limits are not what they are tested against. */
  @Test
  void theSizesOfTheTestsAreOnTheTwoSidesOfTheLimit() {
    assertThat(ABOVE_THE_LIMIT).isGreaterThan(BoltChunkedInput.PRE_AUTH_MAX_MESSAGE_SIZE);
    assertThat(LARGE_CREDENTIALS).isLessThan(BoltChunkedInput.PRE_AUTH_MAX_MESSAGE_SIZE);
    assertThat(8 * 1024 * 1024).isGreaterThan(BoltChunkedInput.PRE_AUTH_MAX_MESSAGE_SIZE);
    assertThat(ABOVE_THE_LIMIT).isLessThan(GlobalConfiguration.BOLT_MAX_MESSAGE_SIZE.getValueAsInteger());
    assertThat(8 * 1024 * 1024).isLessThan(GlobalConfiguration.BOLT_WEBSOCKET_MAX_FRAME_SIZE.getValueAsInteger());
  }

  @Test
  void aMessageOverTheLimitBeforeHelloEndsTheConnection() throws Exception {
    try (final BoltWireConnection bolt = BoltWireConnection.beforeHello(getServerBoltPort())) {
      bolt.setReadTimeout(READ_TIMEOUT_MS);
      sendUntilTheConnectionEnds(bolt, chunked(new byte[ABOVE_THE_LIMIT]));

      assertTheConnectionEnds(() -> bolt.readSummary().signature());
    }
  }

  @Test
  void aMessageOverTheLimitAfterHelloBeforeLogonEndsTheConnection() throws Exception {
    try (final BoltWireConnection bolt = BoltWireConnection.beforeHello(getServerBoltPort())) {
      bolt.setReadTimeout(READ_TIMEOUT_MS);
      bolt.hello();
      sendUntilTheConnectionEnds(bolt, chunked(new byte[ABOVE_THE_LIMIT]));

      assertTheConnectionEnds(() -> bolt.readSummary().signature());
    }
  }

  /** The limit is on what the peer sends, not on how it is cut up: many small chunks add up to one message. */
  @Test
  void aMessageOverTheLimitIsNotBelowItBecauseItIsSplitInSmallChunks() throws Exception {
    try (final BoltWireConnection bolt = BoltWireConnection.beforeHello(getServerBoltPort())) {
      bolt.setReadTimeout(READ_TIMEOUT_MS);
      final ByteArrayOutputStream chunks = new ByteArrayOutputStream();
      final DataOutputStream out = new DataOutputStream(chunks);
      final byte[] piece = new byte[1024];
      for (int sent = 0; sent < ABOVE_THE_LIMIT; sent += piece.length) {
        out.writeShort(piece.length);
        out.write(piece);
      }
      out.writeShort(0);
      sendUntilTheConnectionEnds(bolt, chunks.toByteArray());

      assertTheConnectionEnds(() -> bolt.readSummary().signature());
    }
  }

  /** What the limit must leave alone: the largest credentials a client sends before logging on are read and answered. */
  @Test
  void aLargeCredentialsFieldBeforeLogonIsStillAnswered() throws Exception {
    try (final BoltWireConnection bolt = BoltWireConnection.beforeHello(getServerBoltPort())) {
      bolt.setReadTimeout(READ_TIMEOUT_MS);
      bolt.hello();
      bolt.sendMap(BoltMessage.LOGON,
          Map.of("scheme", "bearer", "principal", "root", "credentials", "t".repeat(LARGE_CREDENTIALS)));

      final BoltWireConnection.Summary summary = bolt.readSummary();
      assertThat(summary.signature()).isEqualTo(BoltMessage.FAILURE);
      assertThat(summary.code()).isEqualTo(BoltException.AUTHENTICATION_ERROR);
    }
  }

  @Test
  void aMessageOverTheLimitAfterLogonIsServed() throws Exception {
    try (final BoltWireConnection bolt = new BoltWireConnection(getServerBoltPort(), getDatabaseName())) {
      bolt.setReadTimeout(READ_TIMEOUT_MS);
      bolt.run("RETURN size($v) AS n", Map.of("v", "v".repeat(ABOVE_THE_LIMIT)), Map.of());
      assertThat(bolt.readSummary().signature()).isEqualTo(BoltMessage.SUCCESS);
      bolt.pull(-1, -1);
      assertThat(bolt.readSummary().records()).hasSize(1);
    }
  }

  /** A LOGOFF takes the connection back to what it was before the LOGON, limit included. */
  @Test
  void aMessageOverTheLimitAfterLogoffEndsTheConnection() throws Exception {
    try (final BoltWireConnection bolt = new BoltWireConnection(getServerBoltPort(), getDatabaseName())) {
      bolt.setReadTimeout(READ_TIMEOUT_MS);
      bolt.sendNoFields(BoltMessage.LOGOFF);
      assertThat(bolt.readSummary().signature()).isEqualTo(BoltMessage.SUCCESS);

      sendUntilTheConnectionEnds(bolt, chunked(new byte[ABOVE_THE_LIMIT]));

      assertTheConnectionEnds(() -> bolt.readSummary().signature());
    }
  }

  /**
   * A frame that declares more than the limit is refused from its header, without waiting for the payload the peer never
   * sends: the connection ends while the client is silent.
   */
  @Test
  void aWebSocketFrameOverTheLimitBeforeLogonEndsTheConnectionWithoutItsPayload() throws Exception {
    try (final WebSocketBolt ws = new WebSocketBolt(getServerBoltPort())) {
      ws.upgradeAndNegotiate();

      // The header of a binary frame that declares 8MB, then a few bytes of it, then nothing
      ws.sendRaw(frameHeader(8 * 1024 * 1024));
      ws.sendRaw(new byte[100]);

      assertTheConnectionEnds(ws::nextSignature);
    }
  }

  /** Each fragment is small and the message they make up is not. */
  @Test
  void aFragmentedWebSocketMessageOverTheLimitBeforeLogonEndsTheConnection() throws Exception {
    try (final WebSocketBolt ws = new WebSocketBolt(getServerBoltPort())) {
      ws.upgradeAndNegotiate();

      final byte[] fragment = new byte[FRAGMENT_SIZE];
      try {
        ws.sendMaskedFrame(false, 0x02, fragment);
        for (int sent = FRAGMENT_SIZE; sent < ABOVE_THE_LIMIT; sent += FRAGMENT_SIZE)
          ws.sendMaskedFrame(false, 0x00, fragment);
      } catch (final SocketException e) {
        // The server ended the connection while the rest was still being sent
      }

      assertTheConnectionEnds(ws::nextSignature);
    }
  }

  @Test
  void aWebSocketMessageOverTheLimitAfterLogonIsServed() throws Exception {
    try (final WebSocketBolt ws = new WebSocketBolt(getServerBoltPort())) {
      ws.upgradeAndNegotiate();
      ws.authenticate(getDatabaseName());

      final PackStreamWriter run = new PackStreamWriter();
      run.writeStructureHeader(BoltMessage.RUN, 3);
      run.writeString("RETURN size($v) AS n");
      run.writeMap(Map.of("v", "v".repeat(ABOVE_THE_LIMIT)));
      run.writeMap(Map.of());
      ws.sendMaskedFrame(true, 0x02, chunked(run.toByteArray()));

      assertThat(ws.nextSignature()).isEqualTo(BoltMessage.SUCCESS);
    }
  }

  /** The server may end the connection before the peer has sent all of it: what matters is what the peer finds when it reads. */
  private static void sendUntilTheConnectionEnds(final BoltWireConnection bolt, final byte[] bytes) throws IOException {
    try {
      bolt.sendRaw(bytes);
    } catch (final SocketException e) {
      // The server ended the connection while the rest was still being sent
    }
  }

  /**
   * The server may answer once, with a FAILURE, and then it ends the connection: whatever else it sends means it went on
   * serving, and a read that times out means it left the connection open.
   */
  private static void assertTheConnectionEnds(final SignatureReader reader) throws IOException {
    try {
      assertThat(reader.next()).as("the server went on serving the connection").isEqualTo(BoltMessage.FAILURE);
      // Nothing may follow that one answer: the next read has to find the connection closed
      final byte second = reader.next();
      fail("the server sent a second message (signature 0x%02X) and kept the connection open", second);
    } catch (final SocketTimeoutException e) {
      fail("the server kept the connection open");
    } catch (final EOFException | SocketException e) {
      // The connection ended
    }
  }

  private static byte[] chunked(final byte[] message) throws IOException {
    final ByteArrayOutputStream bytes = new ByteArrayOutputStream();
    new BoltChunkedOutput(bytes).writeMessage(message);
    return bytes.toByteArray();
  }

  /** The header of an unmasked binary frame whose declared payload is {@code length} bytes. */
  private static byte[] frameHeader(final long length) throws IOException {
    final ByteArrayOutputStream bytes = new ByteArrayOutputStream();
    final DataOutputStream out = new DataOutputStream(bytes);
    out.writeByte(0x82);
    out.writeByte(127);
    out.writeLong(length);
    return bytes.toByteArray();
  }

  /** The signature of the next message the server sent. */
  @FunctionalInterface
  private interface SignatureReader {
    byte next() throws IOException;
  }

  /** Just enough of a WebSocket client to carry Bolt: masked frames out, whole frames in. */
  private static final class WebSocketBolt implements AutoCloseable {
    private final Socket           socket;
    private final DataInputStream  in;
    private final OutputStream     out;
    private final ArrayDeque<Byte> pending = new ArrayDeque<>();

    WebSocketBolt(final int port) throws IOException {
      socket = new Socket("localhost", port);
      socket.setSoTimeout(READ_TIMEOUT_MS);
      in = new DataInputStream(socket.getInputStream());
      out = socket.getOutputStream();
    }

    /** The upgrade, then the Bolt magic and one proposed version (4.4), which the server answers in a frame. */
    void upgradeAndNegotiate() throws IOException {
      final String upgrade = "GET / HTTP/1.1\r\nHost: localhost:" + socket.getPort() + "\r\nUpgrade: websocket\r\n"
          + "Connection: Upgrade\r\nSec-WebSocket-Key: dGVzdC13ZWJzb2NrZXQta2V5IQ==\r\nSec-WebSocket-Version: 13\r\n\r\n";
      sendRaw(upgrade.getBytes(StandardCharsets.UTF_8));
      final StringBuilder response = new StringBuilder();
      while (response.length() < 4 || !response.substring(response.length() - 4).equals("\r\n\r\n"))
        response.append((char) in.readUnsignedByte());
      assertThat(response.toString()).startsWith("HTTP/1.1 101");

      sendMaskedFrame(true, 0x02, new byte[] { 0x60, 0x60, (byte) 0xB0, 0x17, 0, 0, 4, 4, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0 });
      assertThat(readFrame()).containsExactly(0, 0, 4, 4);
    }

    void authenticate(final String database) throws IOException {
      final PackStreamWriter hello = new PackStreamWriter();
      hello.writeStructureHeader(BoltMessage.HELLO, 1);
      hello.writeMap(Map.of("user_agent", "framing-test/1.0", "scheme", "basic", "principal", "root", "credentials",
          DEFAULT_PASSWORD_FOR_TESTS, "routing", Map.of("db", database)));
      sendMaskedFrame(true, 0x02, chunked(hello.toByteArray()));
      assertThat(nextSignature()).isEqualTo(BoltMessage.SUCCESS);
    }

    void sendRaw(final byte[] bytes) throws IOException {
      out.write(bytes);
      out.flush();
    }

    /** A masked frame, as a client must send it: {@code fin} false for a fragment that another one follows. */
    void sendMaskedFrame(final boolean fin, final int opcode, final byte[] payload) throws IOException {
      final byte[] maskKey = { 0x12, 0x34, 0x56, 0x78 };
      final ByteArrayOutputStream bytes = new ByteArrayOutputStream();
      final DataOutputStream frame = new DataOutputStream(bytes);
      frame.writeByte((fin ? 0x80 : 0) | opcode);
      if (payload.length < 126)
        frame.writeByte(0x80 | payload.length);
      else if (payload.length <= 0xFFFF) {
        frame.writeByte(0x80 | 126);
        frame.writeShort(payload.length);
      } else {
        frame.writeByte(0x80 | 127);
        frame.writeLong(payload.length);
      }
      frame.write(maskKey);
      final byte[] masked = new byte[payload.length];
      for (int i = 0; i < payload.length; i++)
        masked[i] = (byte) (payload[i] ^ maskKey[i % 4]);
      frame.write(masked);
      sendRaw(bytes.toByteArray());
    }

    /** The payload of the next frame the server sent (the server does not mask). */
    byte[] readFrame() throws IOException {
      in.readUnsignedByte();
      long length = in.readUnsignedByte() & 0x7F;
      if (length == 126)
        length = in.readUnsignedShort();
      else if (length == 127)
        length = in.readLong();
      final byte[] payload = new byte[(int) length];
      in.readFully(payload);
      return payload;
    }

    byte nextSignature() throws IOException {
      while (pending.isEmpty()) {
        final BoltChunkedInput chunks = new BoltChunkedInput(new ByteArrayInputStream(readFrame()));
        while (chunks.available() > 0)
          pending.add(chunks.readMessage()[1]);
      }
      return pending.poll();
    }

    @Override
    public void close() throws IOException {
      socket.close();
    }
  }
}
