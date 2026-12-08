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

import com.arcadedb.engine.ComponentFile;
import com.arcadedb.server.ArcadeDBServer;
import com.arcadedb.server.StaticBaseServerTest;
import com.sun.management.ThreadMXBean;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.lang.management.ManagementFactory;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.util.Base64;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * The body of an HTTP request was read into a buffer of 8 KB, whatever the size of the body: a query
 * request carries a few bytes, so every request of a service that answers thousands of them a second
 * threw 8 KB away.
 * <p>
 * The cost is measured in the bytes the server allocates, not in time: the buffer is a fixed size, so
 * the bytes per request say what a clock cannot say without one, and they do not move with the load of
 * the machine.
 * <p>
 * A budget on the whole request still moves with the JDK, the collector and Undertow, so this runs in the benchmark
 * lane. The regression test of the read itself is {@link HttpRequestBodyReadTest}.
 */
@Tag("benchmark")
class HttpRequestBodyAllocationTest extends StaticBaseServerTest {
  private static final int WARMUP_REQUESTS = 200;
  private static final int MEASURED_REQUESTS = 1000;

  private ArcadeDBServer server;
  private HttpClient      client;

  @BeforeEach
  void startServer() {
    setTestConfiguration();
    server = new ArcadeDBServer();
    server.start();
    server.createDatabase("perftest", ComponentFile.MODE.READ_WRITE);
    client = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build();
  }

  @AfterEach
  void stopServer() {
    if (server != null)
      server.stop();
  }

  @Test
  void aSmallRequestBodyIsReadIntoABufferOfItsOwnSize() {
    assumeTrue(allocatedBytesAreAvailable());

    final String url = getServerHttpUrl(server, "/api/v1/command/perftest");
    for (int i = 0; i < WARMUP_REQUESTS; i++)
      execute(url);

    // the smallest of the rounds: the background threads of the server allocate on their own schedule, the
    // garbage of the requests does not
    double best = Double.MAX_VALUE;
    for (int round = 0; round < 3; round++) {
      final long before = allocatedBytes();
      for (int i = 0; i < MEASURED_REQUESTS; i++)
        execute(url);
      final long after = allocatedBytes();
      best = Math.min(best, (after - before) / (double) MEASURED_REQUESTS);
    }

    // The budget sits between the two figures measured when issue #14079 was fixed: 30,513 bytes per request with
    // the 8 KB scratch buffer, 22,746 without it. Both move with the JDK and Undertow: measure the two again before
    // changing it
    assertThat(best).as("bytes allocated by the server for one request").isLessThan(26_000);
  }

  /**
   * A query request: the body is a few bytes long, and the server must not reserve a buffer of 8 KB for
   * it.
   */
  private void execute(final String url) {
    try {
      final HttpRequest request = HttpRequest.newBuilder(URI.create(url))
          .header("Content-Type", "application/json")
          .header("Authorization", "Basic " + Base64.getEncoder().encodeToString(
              ("root:" + DEFAULT_PASSWORD_FOR_TESTS).getBytes(StandardCharsets.UTF_8)))
          .POST(HttpRequest.BodyPublishers.ofString("{\"language\":\"sql\",\"command\":\"SELECT 1\"}"))
          .build();
      final HttpResponse<String> response = client.send(request, HttpResponse.BodyHandlers.ofString());
      assertThat(response.statusCode()).isEqualTo(200);
    } catch (final Exception e) {
      throw new RuntimeException(e);
    }
  }

  private static boolean allocatedBytesAreAvailable() {
    return ManagementFactory.getThreadMXBean() instanceof ThreadMXBean;
  }

  /**
   * The bytes the worker threads of the server have allocated: the request is answered by one of them,
   * and the client of the test is not one of them, so its own garbage stays out of the measure.
   */
  private static long allocatedBytes() {
    final ThreadMXBean threads = (ThreadMXBean) ManagementFactory.getThreadMXBean();
    long total = 0;
    for (final Thread thread : Thread.getAllStackTraces().keySet())
      if (thread.getName().startsWith("XNIO"))
        total += threads.getThreadAllocatedBytes(thread.getId());
    return total;
  }
}
