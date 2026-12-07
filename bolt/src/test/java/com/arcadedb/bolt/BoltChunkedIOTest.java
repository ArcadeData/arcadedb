/*
 * Copyright 2021-present Arcade Data Ltd (info@arcadedata.com)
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

import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.util.Arrays;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Unit tests for BOLT chunked I/O classes.
 */
class BoltChunkedIOTest {

  // ============ BoltChunkedOutput tests ============

  /** Counts the write calls that reach the "socket", each one being a syscall and a TCP segment on a real connection. */
  private static final class CountingStream extends ByteArrayOutputStream {
    int writes;

    @Override
    public synchronized void write(final int b) {
      writes++;
      super.write(b);
    }

    @Override
    public synchronized void write(final byte[] b, final int off, final int len) {
      writes++;
      super.write(b, off, len);
    }
  }

  @Test
  void messageReachesTheSocketInOneWrite() throws Exception {
    final CountingStream socket = new CountingStream();
    final BoltChunkedOutput output = new BoltChunkedOutput(socket);

    output.writeMessage(new byte[] { 1, 2, 3, 4, 5 });

    assertThat(socket.writes).isEqualTo(1);
    assertThat(socket.size()).isEqualTo(9);
  }

  @Test
  void unflushedMessagesAreBatchedUntilFlush() throws Exception {
    final CountingStream socket = new CountingStream();
    final BoltChunkedOutput output = new BoltChunkedOutput(socket);

    for (int i = 0; i < 100; i++)
      output.writeMessage(new byte[] { 1, 2, 3, 4, 5 }, false);
    assertThat(socket.writes).isEqualTo(0);

    output.flush();
    assertThat(socket.writes).isEqualTo(1);
    assertThat(socket.size()).isEqualTo(900);
  }

  @Test
  void flushingMessageEmitsPriorUnflushedMessagesInOrder() throws Exception {
    final CountingStream socket = new CountingStream();
    final BoltChunkedOutput output = new BoltChunkedOutput(socket);

    output.writeMessage(new byte[] { 1 }, false);
    output.writeMessage(new byte[] { 2 }, false);
    output.writeMessage(new byte[] { 3 });

    assertThat(socket.toByteArray()).containsExactly(0, 1, 1, 0, 0, 0, 1, 2, 0, 0, 0, 1, 3, 0, 0);
  }

  @Test
  void unflushedMessagesLargerThanTheBufferSpillWithoutFlush() throws Exception {
    final CountingStream socket = new CountingStream();
    final BoltChunkedOutput output = new BoltChunkedOutput(socket);

    for (int i = 0; i < 10; i++)
      output.writeMessage(new byte[10_000], false);

    assertThat(socket.size()).isGreaterThan(0).isLessThan(10 * 10_004);

    output.flush();
    assertThat(socket.size()).isEqualTo(10 * 10_004);
  }

  @Test
  void writeEmptyMessage() throws Exception {
    final ByteArrayOutputStream baos = new ByteArrayOutputStream();
    final BoltChunkedOutput output = new BoltChunkedOutput(baos);

    output.writeMessage(new byte[0]);

    final byte[] result = baos.toByteArray();
    // Should only contain end marker (0x00 0x00)
    assertThat(result).hasSize(2);
    assertThat(result[0]).isEqualTo((byte) 0x00);
    assertThat(result[1]).isEqualTo((byte) 0x00);
  }

  @Test
  void writeSmallMessage() throws Exception {
    final ByteArrayOutputStream baos = new ByteArrayOutputStream();
    final BoltChunkedOutput output = new BoltChunkedOutput(baos);

    final byte[] message = { 0x01, 0x02, 0x03, 0x04, 0x05 };
    output.writeMessage(message);

    final byte[] result = baos.toByteArray();
    // 2 bytes for size + 5 bytes data + 2 bytes end marker
    assertThat(result).hasSize(9);
    // Check chunk size (big-endian)
    assertThat(result[0]).isEqualTo((byte) 0x00);
    assertThat(result[1]).isEqualTo((byte) 0x05);
    // Check data
    assertThat(result[2]).isEqualTo((byte) 0x01);
    assertThat(result[3]).isEqualTo((byte) 0x02);
    assertThat(result[4]).isEqualTo((byte) 0x03);
    assertThat(result[5]).isEqualTo((byte) 0x04);
    assertThat(result[6]).isEqualTo((byte) 0x05);
    // Check end marker
    assertThat(result[7]).isEqualTo((byte) 0x00);
    assertThat(result[8]).isEqualTo((byte) 0x00);
  }

  @Test
  void writeMessageExactlyMaxChunkSize() throws Exception {
    final ByteArrayOutputStream baos = new ByteArrayOutputStream();
    final BoltChunkedOutput output = new BoltChunkedOutput(baos);

    // Create message exactly 65535 bytes (max chunk size)
    final byte[] message = new byte[65535];
    Arrays.fill(message, (byte) 0xAB);
    output.writeMessage(message);

    final byte[] result = baos.toByteArray();
    // 2 bytes for size + 65535 bytes data + 2 bytes end marker
    assertThat(result).hasSize(65539);
    // Check chunk size (0xFFFF = 65535)
    assertThat(result[0]).isEqualTo((byte) 0xFF);
    assertThat(result[1]).isEqualTo((byte) 0xFF);
  }

  @Test
  void writeMessageLargerThanMaxChunkSize() throws Exception {
    final ByteArrayOutputStream baos = new ByteArrayOutputStream();
    final BoltChunkedOutput output = new BoltChunkedOutput(baos);

    // Create message larger than max chunk size (65535 + 100 = 65635 bytes)
    final byte[] message = new byte[65635];
    Arrays.fill(message, 0, 65535, (byte) 0xAA);
    Arrays.fill(message, 65535, 65635, (byte) 0xBB);
    output.writeMessage(message);

    final byte[] result = baos.toByteArray();
    // First chunk: 2 bytes size + 65535 bytes
    // Second chunk: 2 bytes size + 100 bytes
    // End marker: 2 bytes
    assertThat(result).hasSize(65641);

    // First chunk size (0xFFFF)
    assertThat(result[0]).isEqualTo((byte) 0xFF);
    assertThat(result[1]).isEqualTo((byte) 0xFF);

    // Second chunk size (0x0064 = 100)
    assertThat(result[65537]).isEqualTo((byte) 0x00);
    assertThat(result[65538]).isEqualTo((byte) 0x64);

    // End marker at the end
    assertThat(result[65639]).isEqualTo((byte) 0x00);
    assertThat(result[65640]).isEqualTo((byte) 0x00);
  }

  @Test
  void writeRawBytes() throws Exception {
    final ByteArrayOutputStream baos = new ByteArrayOutputStream();
    final BoltChunkedOutput output = new BoltChunkedOutput(baos);

    final byte[] raw = { 0x60, 0x60, (byte) 0xB0, 0x17 }; // BOLT magic
    output.writeRaw(raw);

    assertThat(baos.toByteArray()).isEqualTo(raw);
  }

  @Test
  void writeRawInt() throws Exception {
    final ByteArrayOutputStream baos = new ByteArrayOutputStream();
    final BoltChunkedOutput output = new BoltChunkedOutput(baos);

    output.writeRawInt(0x00000404); // BOLT version 4.4

    final byte[] result = baos.toByteArray();
    assertThat(result).hasSize(4);
    assertThat(result[0]).isEqualTo((byte) 0x00);
    assertThat(result[1]).isEqualTo((byte) 0x00);
    assertThat(result[2]).isEqualTo((byte) 0x04);
    assertThat(result[3]).isEqualTo((byte) 0x04);
  }

  // ============ BoltChunkedInput tests ============

  @Test
  void readEmptyMessage() throws Exception {
    // Just end marker
    final byte[] input = { 0x00, 0x00 };
    final BoltChunkedInput chunkedInput = new BoltChunkedInput(new ByteArrayInputStream(input));

    final byte[] message = chunkedInput.readMessage();
    assertThat(message).isEmpty();
  }

  @Test
  void readSmallMessage() throws Exception {
    // Size (5) + data + end marker
    final byte[] input = {
        0x00, 0x05,  // chunk size = 5
        0x01, 0x02, 0x03, 0x04, 0x05,  // data
        0x00, 0x00   // end marker
    };
    final BoltChunkedInput chunkedInput = new BoltChunkedInput(new ByteArrayInputStream(input));

    final byte[] message = chunkedInput.readMessage();
    assertThat(message).containsExactly(0x01, 0x02, 0x03, 0x04, 0x05);
  }

  @Test
  void readMultiChunkMessage() throws Exception {
    // Two chunks: 3 bytes + 2 bytes
    final byte[] input = {
        0x00, 0x03,  // first chunk size = 3
        0x0A, 0x0B, 0x0C,  // first chunk data
        0x00, 0x02,  // second chunk size = 2
        0x0D, 0x0E,  // second chunk data
        0x00, 0x00   // end marker
    };
    final BoltChunkedInput chunkedInput = new BoltChunkedInput(new ByteArrayInputStream(input));

    final byte[] message = chunkedInput.readMessage();
    assertThat(message).containsExactly(0x0A, 0x0B, 0x0C, 0x0D, 0x0E);
  }

  @Test
  void readRawBytes() throws Exception {
    final byte[] input = { 0x60, 0x60, (byte) 0xB0, 0x17, 0x00, 0x00 };
    final BoltChunkedInput chunkedInput = new BoltChunkedInput(new ByteArrayInputStream(input));

    final byte[] raw = chunkedInput.readRaw(4);
    assertThat(raw).containsExactly(0x60, 0x60, 0xB0, 0x17);
  }

  @Test
  void readRawInt() throws Exception {
    final byte[] input = { 0x00, 0x00, 0x01, 0x04 };
    final BoltChunkedInput chunkedInput = new BoltChunkedInput(new ByteArrayInputStream(input));

    final int value = chunkedInput.readRawInt();
    assertThat(value).isEqualTo(0x00000104);
  }

  @Test
  void readRawShort() throws Exception {
    final byte[] input = { 0x00, 0x05 };
    final BoltChunkedInput chunkedInput = new BoltChunkedInput(new ByteArrayInputStream(input));

    final int value = chunkedInput.readRawShort();
    assertThat(value).isEqualTo(5);
  }

  @Test
  void readLargeChunkSize() throws Exception {
    // Chunk size 0xFFFF (65535)
    final byte[] input = new byte[65535 + 4]; // size header + data + end marker
    input[0] = (byte) 0xFF;
    input[1] = (byte) 0xFF;
    Arrays.fill(input, 2, 65537, (byte) 0xCC);
    input[65537] = 0x00;
    input[65538] = 0x00;

    final BoltChunkedInput chunkedInput = new BoltChunkedInput(new ByteArrayInputStream(input));
    final byte[] message = chunkedInput.readMessage();

    assertThat(message).hasSize(65535);
    assertThat(message[0]).isEqualTo((byte) 0xCC);
    assertThat(message[message.length - 1]).isEqualTo((byte) 0xCC);
  }

  @Test
  void available() throws Exception {
    final byte[] input = { 0x01, 0x02, 0x03 };
    final BoltChunkedInput chunkedInput = new BoltChunkedInput(new ByteArrayInputStream(input));

    assertThat(chunkedInput.available()).isEqualTo(3);
  }

  /**
   * Regression for issue #5918: a client that never sends the terminating zero-length chunk previously grew the
   * reassembly buffer without limit, before the BOLT handshake or authentication ever ran. Two 10-byte chunks
   * against a 15-byte bound must be rejected once the running total crosses the bound, without ever seeing (or
   * needing) a terminator.
   */
  @Test
  void readMessageExceedingMaxSizeRejectedBeforeUnboundedGrowth() {
    final byte[] input = {
        0x00, 0x0A, // first chunk size = 10
        0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
        0x00, 0x0A, // second chunk size = 10 (running total 20 > bound 15)
        0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
        0x00, 0x00  // terminator (never reached)
    };
    final BoltChunkedInput chunkedInput = new BoltChunkedInput(new ByteArrayInputStream(input), 15);

    assertThatThrownBy(chunkedInput::readMessage)
        .isExactlyInstanceOf(IOException.class)
        .hasMessageContaining("too large");
  }

  @Test
  void readMessageWithinMaxSizeStillParses() throws Exception {
    final byte[] input = {
        0x00, 0x0A, // chunk size = 10
        1, 2, 3, 4, 5, 6, 7, 8, 9, 10,
        0x00, 0x00  // terminator
    };
    final BoltChunkedInput chunkedInput = new BoltChunkedInput(new ByteArrayInputStream(input), 10);

    assertThat(chunkedInput.readMessage()).containsExactly(1, 2, 3, 4, 5, 6, 7, 8, 9, 10);
  }

  /**
   * A {@code maxMessageSize} of 0 (or negative) would reject essentially every real BOLT message outright. The
   * config-reading constructor must fall back to the built-in default rather than enforcing the misconfigured
   * value literally.
   */
  @Test
  void maxMessageSizeBelowUsableFloorFallsBackToDefault() throws Exception {
    final int original = GlobalConfiguration.BOLT_MAX_MESSAGE_SIZE.getValueAsInteger();
    GlobalConfiguration.BOLT_MAX_MESSAGE_SIZE.setValue(0);
    try {
      final byte[] input = {
          0x00, 0x0A, // chunk size = 10; would be rejected outright by a literal maxMessageSize=0
          1, 2, 3, 4, 5, 6, 7, 8, 9, 10,
          0x00, 0x00  // terminator
      };
      final BoltChunkedInput chunkedInput = new BoltChunkedInput(new ByteArrayInputStream(input));

      assertThat(chunkedInput.readMessage()).containsExactly(1, 2, 3, 4, 5, 6, 7, 8, 9, 10);
    } finally {
      GlobalConfiguration.BOLT_MAX_MESSAGE_SIZE.setValue(original);
    }
  }

  // ============ Limit before authentication ============

  private static byte[] chunkedMessage(final int size) throws IOException {
    final ByteArrayOutputStream bytes = new ByteArrayOutputStream();
    new BoltChunkedOutput(bytes).writeMessage(new byte[size]);
    return bytes.toByteArray();
  }

  /** The limit of a connection that has not authenticated is smaller than the configured one. */
  @Test
  void aMessageOverThePreAuthenticationLimitIsRefused() throws Exception {
    final BoltChunkedInput chunkedInput = new BoltChunkedInput(
        new ByteArrayInputStream(chunkedMessage(BoltChunkedInput.PRE_AUTH_MAX_MESSAGE_SIZE + 1)));
    chunkedInput.setPreAuthentication(true);

    assertThatThrownBy(chunkedInput::readMessage).isExactlyInstanceOf(IOException.class).hasMessageContaining("too large");
  }

  /** The configured limit applies once the connection has authenticated, and again after it is taken back. */
  @Test
  void theLimitFollowsTheAuthenticationOfTheConnection() throws Exception {
    final int size = BoltChunkedInput.PRE_AUTH_MAX_MESSAGE_SIZE + 1;
    final ByteArrayOutputStream stream = new ByteArrayOutputStream();
    stream.write(chunkedMessage(size));
    stream.write(chunkedMessage(size));

    final BoltChunkedInput chunkedInput = new BoltChunkedInput(new ByteArrayInputStream(stream.toByteArray()));
    chunkedInput.setPreAuthentication(true);
    chunkedInput.setPreAuthentication(false);
    assertThat(chunkedInput.readMessage()).hasSize(size);

    chunkedInput.setPreAuthentication(true);
    assertThatThrownBy(chunkedInput::readMessage).isExactlyInstanceOf(IOException.class).hasMessageContaining("too large");
  }

  @Test
  void aMessageOfThePreAuthenticationLimitIsRead() throws Exception {
    final BoltChunkedInput chunkedInput = new BoltChunkedInput(
        new ByteArrayInputStream(chunkedMessage(BoltChunkedInput.PRE_AUTH_MAX_MESSAGE_SIZE)));
    chunkedInput.setPreAuthentication(true);

    assertThat(chunkedInput.readMessage()).hasSize(BoltChunkedInput.PRE_AUTH_MAX_MESSAGE_SIZE);
  }

  /** The largest token a client has a reason to send, with room for the rest of the message around it. */
  @Test
  void aMessageCarryingATokenOfOneMegabyteIsReadBeforeAuthentication() throws Exception {
    final int size = 1024 * 1024 + 1024;
    final BoltChunkedInput chunkedInput = new BoltChunkedInput(new ByteArrayInputStream(chunkedMessage(size)));
    chunkedInput.setPreAuthentication(true);

    assertThat(chunkedInput.readMessage()).hasSize(size);
  }

  /** A configured limit below the one of a connection that has not authenticated is the limit, authenticated or not. */
  @Test
  void aConfiguredLimitBelowThePreAuthenticationLimitStillApplies() {
    final BoltChunkedInput chunkedInput = new BoltChunkedInput(new ByteArrayInputStream(new byte[] { 0x00, 0x0B, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0 }), 10);
    chunkedInput.setPreAuthentication(true);

    assertThatThrownBy(chunkedInput::readMessage).isExactlyInstanceOf(IOException.class).hasMessageContaining("too large");
  }

  /** Chunks of one message are added up, however many and however small. */
  @Test
  void manySmallChunksAddUpToTheMessageAgainstTheLimit() throws Exception {
    final int chunks = 4 * BoltChunkedInput.PRE_AUTH_MAX_MESSAGE_SIZE / 1024;
    final ByteArrayOutputStream bytes = new ByteArrayOutputStream();
    for (int i = 0; i < chunks; i++) {
      bytes.write(0x04);
      bytes.write(0x00);
      bytes.write(new byte[1024]);
    }
    bytes.write(new byte[] { 0x00, 0x00 });

    final BoltChunkedInput chunkedInput = new BoltChunkedInput(new ByteArrayInputStream(bytes.toByteArray()));
    chunkedInput.setPreAuthentication(true);

    assertThatThrownBy(chunkedInput::readMessage).isExactlyInstanceOf(IOException.class).hasMessageContaining("too large");
  }

  @Test
  void aMessageOfSeveralChunksIsJoinedInOrder() throws Exception {
    final byte[] message = new byte[3 * 65535 + 17];
    for (int i = 0; i < message.length; i++)
      message[i] = (byte) (i * 31);
    final ByteArrayOutputStream bytes = new ByteArrayOutputStream();
    new BoltChunkedOutput(bytes).writeMessage(message);

    final BoltChunkedInput chunkedInput = new BoltChunkedInput(new ByteArrayInputStream(bytes.toByteArray()));
    chunkedInput.setPreAuthentication(true);

    assertThat(chunkedInput.readMessage()).isEqualTo(message);
  }

  // ============ Round-trip tests ============

  @Test
  void roundTripSmallMessage() throws Exception {
    final byte[] originalMessage = { 0x01, 0x02, 0x03, 0x04, 0x05 };

    // Write
    final ByteArrayOutputStream baos = new ByteArrayOutputStream();
    final BoltChunkedOutput output = new BoltChunkedOutput(baos);
    output.writeMessage(originalMessage);

    // Read
    final BoltChunkedInput input = new BoltChunkedInput(new ByteArrayInputStream(baos.toByteArray()));
    final byte[] readMessage = input.readMessage();

    assertThat(readMessage).isEqualTo(originalMessage);
  }

  @Test
  void roundTripLargeMessage() throws Exception {
    // Message larger than max chunk size
    final byte[] originalMessage = new byte[100000];
    for (int i = 0; i < originalMessage.length; i++) {
      originalMessage[i] = (byte) (i % 256);
    }

    // Write
    final ByteArrayOutputStream baos = new ByteArrayOutputStream();
    final BoltChunkedOutput output = new BoltChunkedOutput(baos);
    output.writeMessage(originalMessage);

    // Read
    final BoltChunkedInput input = new BoltChunkedInput(new ByteArrayInputStream(baos.toByteArray()));
    final byte[] readMessage = input.readMessage();

    assertThat(readMessage).isEqualTo(originalMessage);
  }

  @Test
  void roundTripEmptyMessage() throws Exception {
    final byte[] originalMessage = new byte[0];

    // Write
    final ByteArrayOutputStream baos = new ByteArrayOutputStream();
    final BoltChunkedOutput output = new BoltChunkedOutput(baos);
    output.writeMessage(originalMessage);

    // Read
    final BoltChunkedInput input = new BoltChunkedInput(new ByteArrayInputStream(baos.toByteArray()));
    final byte[] readMessage = input.readMessage();

    assertThat(readMessage).isEqualTo(originalMessage);
  }
}
