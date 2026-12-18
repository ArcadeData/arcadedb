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

import com.arcadedb.ContextConfiguration;
import com.arcadedb.GlobalConfiguration;
import com.arcadedb.log.LogManager;

import java.io.DataInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.logging.Level;

/**
 * Handles chunked message framing for BOLT protocol input.
 * Messages are received as: [chunk_size (2 bytes)][chunk_data]...[0x00 0x00]
 */
public class BoltChunkedInput {
  /**
   * The largest message, and the largest WebSocket frame ({@link BoltWebSocketInputStream}), read from a connection that has
   * not authenticated yet, whatever the configured limits are: the requests such a connection can make are a HELLO or a LOGON,
   * a few hundred bytes, with a token of about 1MB at the most. The configured limits apply once it has authenticated, and
   * again after a LOGOFF; a configured limit below this one applies throughout.
   */
  public static final int PRE_AUTH_MAX_MESSAGE_SIZE = 2 * 1024 * 1024;

  private static final byte[] NO_BYTES = new byte[0];

  private final DataInputStream in;
  private final int             configuredMaxMessageSize;
  private       int             maxMessageSize;

  // See PackStreamReader.WARNED_MISCONFIGURED_LIMITS: bounds the misconfiguration WARNING to once per JVM
  // rather than once per connection (issue #5918 review).
  private static final Set<GlobalConfiguration> WARNED_MISCONFIGURED_LIMITS = ConcurrentHashMap.newKeySet();

  /**
   * Reads {@link GlobalConfiguration#BOLT_MAX_MESSAGE_SIZE}, falling back to its built-in default (with a
   * warning) if configured below 1: a limit that low would reject essentially every message outright, so it is
   * treated as a misconfiguration rather than an intentional (if impractical) lockdown.
   * <p>
   * Through {@code configuration} and not off the enum: the setting is SCOPE.SERVER, so it is authoritative in the
   * SERVER's overlay, which is where the configuration file, {@code SET SERVER SETTING} and the MCP tool all write.
   * The enum carries a system property or an environment variable and nothing else (issue #7233).
   */
  private static int sanitizedMaxMessageSize(final ContextConfiguration configuration) {
    final int configured = configuration.getValueAsInteger(GlobalConfiguration.BOLT_MAX_MESSAGE_SIZE);
    if (configured < 1) {
      final int fallback = ((Number) GlobalConfiguration.BOLT_MAX_MESSAGE_SIZE.getDefValue()).intValue();
      if (WARNED_MISCONFIGURED_LIMITS.add(GlobalConfiguration.BOLT_MAX_MESSAGE_SIZE))
        LogManager.instance().log(BoltChunkedInput.class, Level.WARNING,
            "BOLT: '%s' is set to %d, below the minimum usable value (1); falling back to the default (%d)",
            GlobalConfiguration.BOLT_MAX_MESSAGE_SIZE.getKey(), configured, fallback);
      return fallback;
    }
    return configured;
  }

  /**
   * For a caller with no server in reach - the protocol unit tests. An empty {@link ContextConfiguration} reads
   * through to the enum's value, which is what this constructor always did.
   */
  public BoltChunkedInput(final InputStream in) {
    this(in, new ContextConfiguration());
  }

  public BoltChunkedInput(final InputStream in, final ContextConfiguration configuration) {
    this(in, sanitizedMaxMessageSize(configuration));
  }

  /**
   * As {@link #BoltChunkedInput(InputStream)}, with the reassembled-message size bound passed explicitly instead
   * of read from {@link GlobalConfiguration}, so unit tests can exercise the bound without mutating global config.
   */
  public BoltChunkedInput(final InputStream in, final int maxMessageSize) {
    this.in = new DataInputStream(in);
    this.configuredMaxMessageSize = maxMessageSize;
    this.maxMessageSize = maxMessageSize;
  }

  /**
   * Chooses the bound the next messages are read against: the configured one, or - while the connection has not authenticated -
   * the smaller of it and {@link #PRE_AUTH_MAX_MESSAGE_SIZE}. Called from the connection's own thread, between two messages.
   */
  public void setPreAuthentication(final boolean preAuthentication) {
    maxMessageSize = preAuthentication ? Math.min(configuredMaxMessageSize, PRE_AUTH_MAX_MESSAGE_SIZE) : configuredMaxMessageSize;
  }

  /**
   * Read a complete message by dechunking.
   * Reads chunks until a zero-length chunk is encountered.
   * <p>
   * Memory held is what the peer has sent so far: each chunk is allocated from its own declared size (at most 64KB) only after
   * the total has been checked against the bound, and the chunks of a message that has several are joined once, at its end.
   * A message of a single chunk, which is nearly every one, is returned as read, without a copy.
   */
  public byte[] readMessage() throws IOException {
    final int limit = maxMessageSize;

    // Read chunk size (2 bytes, big-endian)
    int chunkSize = in.readUnsignedShort();
    if (chunkSize == 0)
      // End of message, with no content
      return NO_BYTES;

    // A client that never sends the terminating zero-length chunk would otherwise grow this buffer unbounded
    // (issue #5918), before the BOLT handshake or authentication ever runs. Checked as "chunkSize > remaining"
    // rather than "totalSize + chunkSize > maxMessageSize": the latter can wrap totalSize negative (permanently
    // defeating the bound) once enough chunks accumulate against a maxMessageSize configured close to
    // Integer.MAX_VALUE, since chunkSize is only bounded by the 16-bit chunk-size field, not by this check.
    if (chunkSize > limit)
      throw tooLarge(limit);

    final byte[] first = new byte[chunkSize];
    in.readFully(first);

    chunkSize = in.readUnsignedShort();
    if (chunkSize == 0)
      return first;

    final List<byte[]> chunks = new ArrayList<>();
    chunks.add(first);
    int totalSize = first.length;

    while (chunkSize != 0) {
      if (chunkSize > limit - totalSize)
        throw tooLarge(limit);
      totalSize += chunkSize;

      final byte[] chunk = new byte[chunkSize];
      in.readFully(chunk);
      chunks.add(chunk);

      chunkSize = in.readUnsignedShort();
    }

    final byte[] message = new byte[totalSize];
    int position = 0;
    for (final byte[] chunk : chunks) {
      System.arraycopy(chunk, 0, message, position, chunk.length);
      position += chunk.length;
    }
    return message;
  }

  private static IOException tooLarge(final int limit) {
    return new IOException("BOLT message too large: exceeds " + limit + " bytes after chunk reassembly");
  }

  /**
   * Read raw bytes directly (for handshake).
   */
  public byte[] readRaw(final int length) throws IOException {
    final byte[] data = new byte[length];
    in.readFully(data);
    return data;
  }

  /**
   * Read raw int (for handshake).
   */
  public int readRawInt() throws IOException {
    return in.readInt();
  }

  /**
   * Read raw unsigned short (for chunk sizes).
   */
  public int readRawShort() throws IOException {
    return in.readUnsignedShort();
  }

  /**
   * Check if data is available.
   */
  public int available() throws IOException {
    return in.available();
  }
}
