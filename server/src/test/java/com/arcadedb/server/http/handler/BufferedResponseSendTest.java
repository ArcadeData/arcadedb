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

import com.arcadedb.server.StaticBaseServerTest;
import io.undertow.Undertow;
import io.undertow.io.IoCallback;
import io.undertow.io.Sender;
import io.undertow.server.HttpServerExchange;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@link WriteBoundedOutputStream#send} on a real exchange in blocking mode, with the callback form a caller uses to do
 * something after the response, and the per-chunk timers underneath it.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class BufferedResponseSendTest {
  private static final int BUDGET_MS = 1_000;

  /** The callback runs once: completed for a client that reads, failed once the budget passes for one that does not. */
  @Test
  @Timeout(120)
  void theCallbackFollowsTheOutcomeOfTheWrite() throws Exception {
    assertThat(sendAndAwaitOutcome(1_000, true)).isEqualTo("complete");
    assertThat(sendAndAwaitOutcome(32 * 1024 * 1024, false)).isEqualTo("failed");
  }

  @Test
  void aBodyIsBoundedPerChunkAndClosedUnderTheTimerOfTheLast() throws Exception {
    final int chunk = WriteBoundedOutputStream.MAX_BOUNDED_CHUNK;
    final int[] sizes = { 0, 17, chunk, chunk * 3 + 17 };
    final int[] timers = { 1, 1, 1, 4 };
    for (int s = 0; s < sizes.length; s++) {
      final AtomicInteger armed = new AtomicInteger();
      final AtomicInteger disarmed = new AtomicInteger();
      final List<Integer> pendingAtClose = new ArrayList<>();
      final ByteArrayOutputStream sink = new ByteArrayOutputStream() {
        @Override
        public void close() {
          pendingAtClose.add(armed.get() - disarmed.get());
        }
      };
      final byte[] body = new byte[sizes[s]];
      Arrays.fill(body, (byte) 7);

      WriteBoundedOutputStream.writeAndClose(sink, body, () -> {
        armed.incrementAndGet();
        return disarmed::incrementAndGet;
      });

      assertThat(sink.toByteArray()).isEqualTo(body);
      assertThat(armed.get()).isEqualTo(timers[s]);
      assertThat(disarmed.get()).isEqualTo(timers[s]);
      assertThat(pendingAtClose).containsExactly(1);
    }
  }

  private static String sendAndAwaitOutcome(final int size, final boolean read) throws Exception {
    final CompletableFuture<String> outcome = new CompletableFuture<>();
    final IoCallback callback = new IoCallback() {
      @Override
      public void onComplete(final HttpServerExchange exchange, final Sender sender) {
        outcome.complete("complete");
        IoCallback.END_EXCHANGE.onComplete(exchange, sender);
      }

      @Override
      public void onException(final HttpServerExchange exchange, final Sender sender, final IOException exception) {
        outcome.complete("failed");
        IoCallback.END_EXCHANGE.onException(exchange, sender, exception);
      }
    };

    final int port = StaticBaseServerTest.allocateFreePorts(1)[0];
    final Undertow server = Undertow.builder().addHttpListener(port, "127.0.0.1").setHandler(exchange -> {
      if (exchange.isInIoThread()) {
        exchange.dispatch(e -> {
          e.startBlocking();
          WriteBoundedOutputStream.send(e, new byte[size], BUDGET_MS, callback);
        });
      }
    }).build();
    server.start();
    try (final Socket socket = new Socket()) {
      socket.setReceiveBufferSize(4096);
      socket.connect(new InetSocketAddress("127.0.0.1", port), 30_000);
      socket.setSoTimeout(60_000);
      final OutputStream out = socket.getOutputStream();
      out.write("GET / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n".getBytes(StandardCharsets.US_ASCII));
      out.flush();
      if (read)
        socket.getInputStream().readAllBytes();
      return outcome.get(60, TimeUnit.SECONDS);
    } finally {
      server.stop();
    }
  }
}
