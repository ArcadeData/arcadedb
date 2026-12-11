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
package com.arcadedb.server.http.handler;

import com.arcadedb.query.RunningQuery;
import com.arcadedb.query.RunningQueryRegistry;
import com.arcadedb.server.StaticBaseServerTest;
import io.undertow.Undertow;
import io.undertow.server.HttpHandler;
import io.undertow.server.HttpServerExchange;
import io.undertow.server.protocol.http.HttpServerConnection;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.xnio.ChannelListener;
import org.xnio.ChannelListeners;
import org.xnio.Options;
import org.xnio.conduits.ConduitStreamSourceChannel;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.fail;

/**
 * Issue #14296: about once in 10^7 to 10^8 requests, a request sent on a kept-alive connection was never read. It stayed
 * in the server's socket with the connection open and the I/O threads idle, and the client waited for its read timeout.
 * <p>
 * The client-disconnect watch resumes reads on the connection while a statement runs, so a read event can be on its way
 * to the connection's listener when the watch is disarmed: XNIO looks the listener up when it dispatches the event, and a
 * key selected while another connection of the same I/O thread was being closed is dispatched one turn of that thread
 * later. Undertow removes the connection's listener once it has read a request body, the watch put that "no listener"
 * back when it was disarmed, and XNIO answers an event on a channel without a listener by suspending its reads. When the
 * I/O thread did that after Undertow had resumed reads for the next request, the connection was left waiting for a
 * request with its reads suspended.
 * <p>
 * The window is a few instructions wide on the I/O thread, so the test takes its two halves apart, as
 * {@code org.xnio.conduits.ReadReadyHandler.ChannelListenerHandler#readReady()} runs them: the listener is looked up
 * between the disarm and the end of the exchange, and what the handler does with it runs on the I/O thread once Undertow
 * has resumed reads. The server is Undertow itself with the watch armed by a handler, because the interleaving cannot be
 * forced from outside a running ArcadeDB server.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
// A hang detector, not a latency bound
@Timeout(value = 2, unit = TimeUnit.MINUTES)
class DisconnectWatchLateReadEventTest {
  private final RunningQueryRegistry             registry       = new RunningQueryRegistry();
  /** One permit per request whose late read event has been dispatched. */
  private final Semaphore                        lateDispatches = new Semaphore(0);
  /** What each request found: whether the watch was armed, and the listener Undertow left on the connection. */
  private final ConcurrentLinkedQueue<Boolean>   armed          = new ConcurrentLinkedQueue<>();
  private final ConcurrentLinkedQueue<Boolean>   foundAListener = new ConcurrentLinkedQueue<>();
  private final ConcurrentLinkedQueue<Throwable> failures       = new ConcurrentLinkedQueue<>();
  private       Undertow                         undertow;

  @AfterEach
  void stopServer() {
    if (undertow != null)
      undertow.stop();
  }

  // Regression: #14296 a read event dispatched after the watch is disarmed does not leave the connection deaf
  @Test
  void theRequestAfterALateReadEventIsRead() throws Exception {
    final int port = StaticBaseServerTest.allocateFreePorts(1)[0];
    undertow = Undertow.builder().addHttpListener(port, "127.0.0.1")
        // As the HTTP server of ArcadeDB sets it: the connection carries a read timeout, which the watch lifts and restores
        .setSocketOption(Options.READ_TIMEOUT, 30_000).setHandler(new WatchedStatement()).build();
    undertow.start();

    try (final Socket socket = new Socket()) {
      socket.connect(new InetSocketAddress("127.0.0.1", port), 5_000);
      socket.setSoTimeout(10_000);
      final InputStream in = socket.getInputStream();

      send(socket);
      assertThat(readResponse(in)).startsWith("HTTP/1.1 200");
      // The late event of the first request has been dispatched: the connection is now as the I/O thread left it
      assertThat(lateDispatches.tryAcquire(30, TimeUnit.SECONDS)).as("the late read event was dispatched").isTrue();

      send(socket);
      try {
        assertThat(readResponse(in)).as("the request that follows on the kept connection is answered").startsWith("HTTP/1.1 200");
      } catch (final SocketTimeoutException e) {
        fail("The request that follows on the kept connection was never read: a read event dispatched after the watch was "
            + "disarmed suspended the reads Undertow had resumed for it");
      }
    }

    assertThat(failures).isEmpty();
    // The test reaches the case it names: the watch was armed on a connection Undertow had left without a listener
    assertThat(armed).as("the watch was armed for both requests").containsExactly(true, true);
    assertThat(foundAListener.peek()).as("Undertow removes the connection's listener once the request body is read").isFalse();
  }

  /** A request served as ArcadeDB serves a statement: on a worker thread, its body read, the watch armed around the work. */
  private final class WatchedStatement implements HttpHandler {
    @Override
    public void handleRequest(final HttpServerExchange exchange) {
      if (exchange.isInIoThread()) {
        exchange.dispatch(this);
        return;
      }
      try {
        exchange.startBlocking();
        exchange.getInputStream().readAllBytes();

        final ConduitStreamSourceChannel channel = ((HttpServerConnection) exchange.getConnection()).getChannel().getSourceChannel();
        foundAListener.add(channel.getReadListener() != null);

        final RunningQuery query = registry.open(null, "root", "http", null, null, RunningQuery.Client.NONE);
        final ChannelListener<? super ConduitStreamSourceChannel> lookedUpLate;
        try {
          final HttpClientDisconnectWatch watch = HttpClientDisconnectWatch.arm(exchange, query);
          armed.add(watch != null);
          if (watch != null)
            watch.disarm();
          // First half of readReady(), for an event the selector reported while the watch was armed: the lookup
          lookedUpLate = channel.getReadListener();
        } finally {
          query.close();
        }

        // Registered after the watch's own listener, so it runs before it: proceeding first lets the watch and then
        // Undertow complete the exchange, which resumes reads for the next request
        exchange.addExchangeCompleteListener((completed, next) -> {
          next.proceed();
          // Second half of readReady(), on the I/O thread as XNIO runs it: no listener suspends the reads
          completed.getIoThread().execute(() -> {
            try {
              if (lookedUpLate == null)
                channel.suspendReads();
              else
                ChannelListeners.invokeChannelListener(channel, lookedUpLate);
            } finally {
              lateDispatches.release();
            }
          });
        });
        exchange.getResponseSender().send("ok");
      } catch (final Throwable e) {
        failures.add(e);
        exchange.setStatusCode(500);
        exchange.endExchange();
      }
    }
  }

  /** A request with a body: reading it is what makes Undertow remove the connection's listener. */
  private static void send(final Socket socket) throws IOException {
    final byte[] body = "{\"command\":\"select 1\"}".getBytes(StandardCharsets.UTF_8);
    final String head = "POST /statement HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: " + body.length
        + "\r\n\r\n";
    socket.getOutputStream().write((head + new String(body, StandardCharsets.UTF_8)).getBytes(StandardCharsets.UTF_8));
    socket.getOutputStream().flush();
  }

  /** Reads one response with a Content-Length body: the status line, the headers and the body. */
  private static String readResponse(final InputStream in) throws IOException {
    final ByteArrayOutputStream head = new ByteArrayOutputStream();
    int matched = 0;
    while (matched < 4) {
      final int b = in.read();
      if (b < 0)
        throw new IOException("Connection closed while reading the response headers: " + head);
      head.write(b);
      matched = (b == '\r' && (matched == 0 || matched == 2)) || (b == '\n' && (matched == 1 || matched == 3)) ? matched + 1 : 0;
    }
    final String headers = head.toString(StandardCharsets.UTF_8);
    int length = 0;
    for (final String line : headers.split("\r\n"))
      if (line.toLowerCase().startsWith("content-length:"))
        length = Integer.parseInt(line.substring("content-length:".length()).trim());
    return headers + new String(in.readNBytes(length), StandardCharsets.UTF_8);
  }
}
