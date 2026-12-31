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
package com.arcadedb.server.http;

import com.arcadedb.ContextConfiguration;
import com.arcadedb.GlobalConfiguration;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.BaseGraphServerTest;
import com.arcadedb.server.security.ServerSecurity;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A request body is read at a minimum average rate: after {@code arcadedb.network.socketTimeout} of waiting, a body has to have
 * arrived at 16 KB per second on average. The socket timeout is lowered to three seconds here.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
// A hang detector, not a latency bound
@Timeout(value = 5, unit = TimeUnit.MINUTES)
class RequestBodyTransferRateTest extends BaseGraphServerTest {
  private static final int    SOCKET_TIMEOUT_MS  = 3_000;
  private static final long   DEADLINE_NANOS     = TimeUnit.SECONDS.toNanos(40);
  private static final String USER_WITHOUT_GRANT = "nogrant";

  @Override
  protected void onServerConfiguration(final ContextConfiguration config) {
    super.onServerConfiguration(config);
    config.setValue(GlobalConfiguration.NETWORK_SOCKET_TIMEOUT, SOCKET_TIMEOUT_MS);
  }

  @Test
  void aBodyBelowTheMinimumRateIsAnswered408OnABufferedRoute() throws Exception {
    final Answer answer = trickle("/api/v1/command/" + getDatabaseName(), "application/json", "{", "root");

    assertThat(answer.text).startsWith("HTTP/1.1 408 ");
    assertThat(answer.connectionEnded).isTrue();
  }

  @Test
  void aBodyBelowTheMinimumRateIsAnswered408OnTheBatchRoute() throws Exception {
    final Answer answer = trickle("/api/v1/batch/" + getDatabaseName(), "application/x-ndjson", "\n", "root");

    assertThat(answer.text).startsWith("HTTP/1.1 408 ");
    assertThat(answer.connectionEnded).isTrue();
  }

  /** A batch refused before its body is read does not leave a thread waiting for that body. */
  @Test
  void aRefusedBatchLeavesNoThreadWaitingForItsBody() throws Exception {
    final ServerSecurity security = getServer(0).getSecurity();
    security.createUser(new JSONObject().put("name", USER_WITHOUT_GRANT)
        .put("password", security.encodePassword(DEFAULT_PASSWORD_FOR_TESTS)).put("databases", new JSONObject()));
    try (final Socket socket = connect()) {
      final OutputStream out = socket.getOutputStream();
      final InputStream in = socket.getInputStream();
      out.write(head("/api/v1/batch/" + getDatabaseName(), "application/x-ndjson", 1_000_000, USER_WITHOUT_GRANT));
      out.write('\n');
      out.flush();

      final byte[] buffer = new byte[8192];
      final int read = in.read(buffer);
      assertThat(new String(buffer, 0, Math.max(read, 0), StandardCharsets.UTF_8)).startsWith("HTTP/1.1 403 ");

      socket.setSoTimeout(1_000);
      try {
        in.read(buffer);
      } catch (final SocketTimeoutException nothingMore) {
        // The connection stays open and silent
      }
      assertThat(threadsInTheRequestStream()).isEmpty();
    } finally {
      security.dropUser(USER_WITHOUT_GRANT);
    }
  }

  /** A request refused after blocking mode started reads what is left of its body for a bounded time only. */
  @Test
  void theRestOfTheBodyOfARefusedRequestIsReadForABoundedTime() throws Exception {
    final Answer answer = trickle("/api/v1/batch/" + getDatabaseName() + "?vertexBatchSize=abc", "application/x-ndjson", "\n",
        "root");

    assertThat(answer.text).startsWith("HTTP/1.1 400 ");
    assertThat(answer.connectionEnded).isTrue();
  }

  /** A stream of HTTP/2 whose body arrives below the minimum rate is reset. */
  @Test
  void anHttp2StreamBelowTheMinimumRateIsReset() throws Exception {
    try (final Socket socket = connect()) {
      socket.setSoTimeout(500);
      final OutputStream out = socket.getOutputStream();
      out.write("PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n".getBytes(StandardCharsets.US_ASCII));
      writeFrame(out, 4, 0, 0, new byte[0]);

      final ByteArrayOutputStream block = new ByteArrayOutputStream();
      header(block, ":method", "POST");
      header(block, ":scheme", "http");
      header(block, ":path", "/api/v1/command/" + getDatabaseName());
      header(block, ":authority", "localhost");
      header(block, "authorization", basicAuth("root"));
      header(block, "content-type", "application/json");
      header(block, "content-length", "1000");
      // END_HEADERS, and no END_STREAM: the body follows, one byte per second
      writeFrame(out, 1, 0x4, 1, block.toByteArray());

      final DataInputStream in = new DataInputStream(socket.getInputStream());
      final long started = System.nanoTime();
      long lastData = started;
      boolean reset = false;
      while (!reset && System.nanoTime() - started < DEADLINE_NANOS) {
        if (System.nanoTime() - lastData > TimeUnit.SECONDS.toNanos(1)) {
          writeFrame(out, 0, 0, 1, new byte[] { ' ' });
          lastData = System.nanoTime();
        }
        try {
          final int length = (in.readUnsignedByte() << 16) | in.readUnsignedShort();
          final int type = in.readUnsignedByte();
          in.readUnsignedByte();
          final int streamId = in.readInt() & 0x7FFFFFFF;
          in.readNBytes(length);
          reset = type == 3 && streamId == 1;
        } catch (final SocketTimeoutException nothingYet) {
          // Go on sending
        }
      }
      assertThat(reset).as("stream 1 was reset").isTrue();
    }
  }

  /** A body that takes longer than the grace time, but keeps above the minimum rate, is served. */
  @Test
  void aSlowBodyAboveTheMinimumRateIsServed() throws Exception {
    final byte[] body = ("{\"language\":\"sql\",\"command\":\"SELECT 1\",\"params\":{\"p\":\"" + "x".repeat(400_000) + "\"}}")
        .getBytes(StandardCharsets.UTF_8);
    try (final Socket socket = connect()) {
      final OutputStream out = socket.getOutputStream();
      out.write(head("/api/v1/command/" + getDatabaseName(), "application/json", body.length, "root"));
      // About 80 KB per second, for five seconds
      for (int offset = 0; offset < body.length; offset += 8_000) {
        out.write(body, offset, Math.min(8_000, body.length - offset));
        out.flush();
        Thread.sleep(100);
      }

      final byte[] buffer = new byte[8192];
      final int read = socket.getInputStream().read(buffer);
      assertThat(new String(buffer, 0, Math.max(read, 0), StandardCharsets.UTF_8)).startsWith("HTTP/1.1 200 ");
    }
  }

  /**
   * Announces a body of 100,000 bytes and sends {@code first}, then a space every 200 ms, reading what the server answers in
   * between, until the server ends the connection or the deadline passes.
   */
  private Answer trickle(final String path, final String contentType, final String first, final String user) throws IOException {
    final ByteArrayOutputStream received = new ByteArrayOutputStream();
    boolean ended = false;
    try (final Socket socket = connect()) {
      socket.setSoTimeout(200);
      final OutputStream out = socket.getOutputStream();
      final InputStream in = socket.getInputStream();
      out.write(head(path, contentType, 100_000, user));
      out.write(first.getBytes(StandardCharsets.UTF_8));
      out.flush();

      final byte[] buffer = new byte[8192];
      final long started = System.nanoTime();
      while (!ended && System.nanoTime() - started < DEADLINE_NANOS)
        try {
          final int read = in.read(buffer);
          if (read < 0)
            ended = true;
          else
            received.write(buffer, 0, read);
        } catch (final SocketTimeoutException nothingYet) {
          try {
            out.write(' ');
            out.flush();
          } catch (final IOException closed) {
            ended = true;
          }
        } catch (final IOException closed) {
          ended = true;
        }
    }
    return new Answer(received.toString(StandardCharsets.UTF_8), ended);
  }

  private Socket connect() throws IOException {
    final Socket socket = new Socket("localhost", getServerHttpPort(0));
    socket.setSoTimeout(30_000);
    return socket;
  }

  private static List<String> threadsInTheRequestStream() {
    final List<String> threads = new ArrayList<>();
    for (final Map.Entry<Thread, StackTraceElement[]> thread : Thread.getAllStackTraces().entrySet())
      for (final StackTraceElement frame : thread.getValue())
        if ("io.undertow.io.UndertowInputStream".equals(frame.getClassName())) {
          threads.add(thread.getKey().getName() + " in " + frame.getMethodName());
          break;
        }
    return threads;
  }

  private static byte[] head(final String path, final String contentType, final int contentLength, final String user) {
    return ("POST " + path + " HTTP/1.1\r\n" + "Host: localhost\r\n" + "Authorization: " + basicAuth(user) + "\r\n"
        + "Content-Type: " + contentType + "\r\n" + "Content-Length: " + contentLength + "\r\n\r\n").getBytes(StandardCharsets.UTF_8);
  }

  private static String basicAuth(final String user) {
    return "Basic " + Base64.getEncoder()
        .encodeToString((user + ":" + DEFAULT_PASSWORD_FOR_TESTS).getBytes(StandardCharsets.UTF_8));
  }

  private static void writeFrame(final OutputStream out, final int type, final int flags, final int streamId, final byte[] payload)
      throws IOException {
    out.write(new byte[] { (byte) (payload.length >>> 16), (byte) (payload.length >>> 8), (byte) payload.length, (byte) type,
        (byte) flags, (byte) (streamId >>> 24), (byte) (streamId >>> 16), (byte) (streamId >>> 8), (byte) streamId });
    out.write(payload);
    out.flush();
  }

  /** An HPACK literal header field without indexing, with no Huffman coding (RFC 7541, section 6.2.2). */
  private static void header(final ByteArrayOutputStream block, final String name, final String value) throws IOException {
    block.write(0);
    for (final String text : new String[] { name, value }) {
      final byte[] bytes = text.getBytes(StandardCharsets.UTF_8);
      if (bytes.length < 127)
        block.write(bytes.length);
      else {
        block.write(127);
        block.write(bytes.length - 127);
      }
      block.write(bytes);
    }
  }

  private record Answer(String text, boolean connectionEnded) {
  }
}
