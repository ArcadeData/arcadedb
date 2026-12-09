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
package com.arcadedb.query.opencypher;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.exception.ExternalResourceException;
import com.arcadedb.exception.QueryTerminatedException;
import com.arcadedb.exception.TimeoutException;
import com.arcadedb.query.RunningQuery;
import com.arcadedb.query.RunningQueryRegistry;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.utility.StallAwareStopwatch;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.zip.GZIPOutputStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * LOAD CSV applies {@code arcadedb.command.timeout} and the termination of its statement while it fetches and reads its
 * source, and reads a source the same way with either of them set.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class LoadCSVCommandBoundsTest {

  private static final long   COMMAND_TIMEOUT_MS = 1_000;
  private static final long   GIVE_UP_BOUND_MS   = 20_000;
  private static final String RESPONSE_OK        = "HTTP/1.1 200 OK\r\nContent-Type: text/csv\r\n\r\n";
  private static final String OPEN_HEADERS       = "HTTP/1.1 200 OK\r\nX-Pad: ";
  private static final String OPEN_TRAILERS      =
      "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n8\r\nid,name\n\r\n0\r\nX-Pad: ";

  private Database database;

  @BeforeEach
  void setUp() {
    database = new DatabaseFactory("./target/databases/testloadcsvcommandbounds").create();
    // The sources of these tests listen on the loopback address
    database.getConfiguration().setValue(GlobalConfiguration.OPENCYPHER_LOAD_CSV_BLOCKED_IP_RANGES, "");
  }

  @AfterEach
  void tearDown() {
    database.drop();
  }

  @Test
  @Timeout(120)
  void theCommandTimeoutAppliesWhileHeadersAreRead() throws Exception {
    // JDK17: the guarded fetch runs on a platform thread here, and interrupting one does not close the socket it blocks on (a virtual
    // thread's does, JEP 444), so a source that keeps sending headers or trailers is only disconnected when it stops sending
    assumeTrue(Runtime.version().feature() >= 21, "needs interruptible socket I/O (virtual threads, Java 21+)");
    assertEndsAtTheCommandTimeout(OPEN_HEADERS, "a");
  }

  @Test
  @Timeout(120)
  void theCommandTimeoutAppliesWhileALineIsRead() throws Exception {
    assertEndsAtTheCommandTimeout(RESPONSE_OK, "a");
  }

  @Test
  @Timeout(120)
  void theCommandTimeoutAppliesInsideAQuotedField() throws Exception {
    assertEndsAtTheCommandTimeout(RESPONSE_OK + "id,name\n1,\"", "a\n");
  }

  @Test
  @Timeout(120)
  void theCommandTimeoutAppliesWhileTrailersAreRead() throws Exception {
    // JDK17: the guarded fetch runs on a platform thread here, and interrupting one does not close the socket it blocks on (a virtual
    // thread's does, JEP 444), so a source that keeps sending headers or trailers is only disconnected when it stops sending
    assumeTrue(Runtime.version().feature() >= 21, "needs interruptible socket I/O (virtual threads, Java 21+)");
    assertEndsAtTheCommandTimeout(OPEN_TRAILERS, "a");
  }

  @Test
  @Timeout(120)
  void theCommandTimeoutAppliesBetweenRows() throws Exception {
    // A thousand rows per write, as fast as they are taken
    try (final PacedSource source = PacedSource.repeating(RESPONSE_OK + "id,name\n", "1,Jay\n".repeat(1_000), 1)) {
      database.getConfiguration().setValue(GlobalConfiguration.COMMAND_TIMEOUT, COMMAND_TIMEOUT_MS);
      final StallAwareStopwatch stopwatch = StallAwareStopwatch.start();

      assertThatThrownBy(() -> drain(source.url)).isInstanceOf(TimeoutException.class)
          .hasMessageContaining(GlobalConfiguration.COMMAND_TIMEOUT.getKey());

      stopwatch.assertGaveUpWithin(GIVE_UP_BOUND_MS, "a load bounded by the command timeout from an unbounded one");
      assertThat(source.awaitDisconnected()).as("the connection to the source was closed").isTrue();
    }
  }

  @Test
  @Timeout(120)
  void terminationAppliesWhileHeadersAreRead() throws Exception {
    // JDK17: the guarded fetch runs on a platform thread here, and interrupting one does not close the socket it blocks on (a virtual
    // thread's does, JEP 444), so a source that keeps sending headers or trailers is only disconnected when it stops sending
    assumeTrue(Runtime.version().feature() >= 21, "needs interruptible socket I/O (virtual threads, Java 21+)");
    assertEndsWhenTerminated(OPEN_HEADERS, "a");
  }

  @Test
  @Timeout(120)
  void terminationAppliesWhileTheBodyIsRead() throws Exception {
    assertEndsWhenTerminated(RESPONSE_OK, "a");
  }

  @Test
  @Timeout(120)
  void aSourceSendingInPiecesIsReadCompletely() throws Exception {
    final StringBuilder body = new StringBuilder("id,name\n");
    for (int i = 0; i < 20; i++)
      body.append(i).append(",name").append(i).append('\n');

    // Each pause leaves nothing to read, so the load has to wait for every piece
    try (final PacedSource source = PacedSource.once(RESPONSE_OK, body.toString(), 7, 5)) {
      database.getConfiguration().setValue(GlobalConfiguration.COMMAND_TIMEOUT, 60_000L);

      final List<Result> rows = load(source.url);
      assertThat(rows).hasSize(20);
      assertThat(rows.get(0).<String>getProperty("name")).isEqualTo("name0");
      assertThat(rows.get(19).<String>getProperty("name")).isEqualTo("name19");
    }
  }

  @Test
  @Timeout(120)
  void largeChunkedAndCompressedSourcesAreReadCompletely() throws Exception {
    final StringBuilder body = new StringBuilder("id,name\n");
    for (int i = 0; i < 50_000; i++)
      body.append(i).append(",name").append(i).append('\n');
    final byte[] plain = body.toString().getBytes(StandardCharsets.UTF_8);

    final HttpServer server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
    server.createContext("/plain.csv", exchange -> {
      // Length 0 makes the response chunked
      exchange.sendResponseHeaders(200, 0);
      try (final OutputStream out = exchange.getResponseBody()) {
        out.write(plain);
      }
    });
    server.createContext("/compressed.csv.gz", exchange -> {
      exchange.sendResponseHeaders(200, 0);
      try (final OutputStream out = new GZIPOutputStream(exchange.getResponseBody())) {
        out.write(plain);
      }
    });
    server.start();
    try {
      database.getConfiguration().setValue(GlobalConfiguration.COMMAND_TIMEOUT, 60_000L);
      final String base = "http://127.0.0.1:" + server.getAddress().getPort();

      for (final String path : new String[] { "/plain.csv", "/compressed.csv.gz" }) {
        final List<Result> rows = load(base + path);
        assertThat(rows).as(path).hasSize(50_000);
        assertThat(rows.get(49_999).<String>getProperty("name")).as(path).isEqualTo("name49999");
      }
    } finally {
      server.stop(0);
    }
  }

  @Test
  @Timeout(120)
  void aSilentSourceStillReportsTheReadTimeout() throws Exception {
    try (final PacedSource source = PacedSource.repeating("", "", 60_000)) {
      database.getConfiguration().setValue(GlobalConfiguration.COMMAND_TIMEOUT, 60_000L);
      database.getConfiguration().setValue(GlobalConfiguration.NETWORK_REMOTE_FETCH_READ_TIMEOUT, 300);

      assertThatThrownBy(() -> load(source.url)).isInstanceOf(ExternalResourceException.class)
          .hasStackTraceContaining(GlobalConfiguration.NETWORK_REMOTE_FETCH_READ_TIMEOUT.getKey());
    }
  }

  @Test
  @Timeout(120)
  void errorsKeepTheirTypeWithACommandTimeoutSet() throws Exception {
    try (final PacedSource source = PacedSource.repeating("HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n", "", 60_000)) {
      database.getConfiguration().setValue(GlobalConfiguration.COMMAND_TIMEOUT, 60_000L);

      assertThatThrownBy(() -> load(source.url)).isInstanceOf(ExternalResourceException.class)
          .hasStackTraceContaining("received HTTP 404");

      database.getConfiguration().setValue(GlobalConfiguration.OPENCYPHER_LOAD_CSV_BLOCKED_IP_RANGES, "127.0.0.0/8");
      assertThatThrownBy(() -> load(source.url)).isInstanceOf(SecurityException.class)
          .hasMessageContaining("non-public or restricted address");
    }
  }

  @Test
  @Timeout(120)
  void aLocalFileIsReadWithACommandTimeoutSet() throws Exception {
    final Path file = Path.of("./target/test-data/loadcsvcommandbounds/local.csv");
    Files.createDirectories(file.getParent());
    Files.writeString(file, "id,name\n1,Jay\n2,Ann\n");
    try {
      database.getConfiguration().setValue(GlobalConfiguration.COMMAND_TIMEOUT, 60_000L);

      assertThat(load(file.toAbsolutePath().toUri().toString())).extracting(row -> row.<String>getProperty("name"))
          .containsExactly("Jay", "Ann");
    } finally {
      Files.delete(file);
    }
  }

  private void assertEndsAtTheCommandTimeout(final String head, final String piece) throws Exception {
    try (final PacedSource source = PacedSource.repeating(head, piece, 20)) {
      database.getConfiguration().setValue(GlobalConfiguration.COMMAND_TIMEOUT, COMMAND_TIMEOUT_MS);
      final StallAwareStopwatch stopwatch = StallAwareStopwatch.start();

      assertThatThrownBy(() -> load(source.url)).isInstanceOf(TimeoutException.class)
          .hasMessageContaining(GlobalConfiguration.COMMAND_TIMEOUT.getKey());

      stopwatch.assertGaveUpWithin(GIVE_UP_BOUND_MS, "a load bounded by the command timeout from an unbounded one");
      assertThat(source.awaitDisconnected()).as("the connection to the source was closed").isTrue();
    }
  }

  private void assertEndsWhenTerminated(final String head, final String piece) throws Exception {
    // No command timeout: only the termination can end the statement
    try (final PacedSource source = PacedSource.repeating(head, piece, 20);
        final RunningQuery statement = new RunningQueryRegistry().register(database.getName(), "reader", "test", null, null,
            RunningQuery.Client.NONE)) {
      final Thread terminator = new Thread(() -> {
        source.awaitRequest();
        statement.terminate("root");
      });
      terminator.start();

      final StallAwareStopwatch stopwatch = StallAwareStopwatch.start();

      assertThatThrownBy(() -> load(source.url)).isInstanceOf(QueryTerminatedException.class);

      stopwatch.assertGaveUpWithin(GIVE_UP_BOUND_MS, "a terminated load from one that goes on");
      terminator.join();
      assertThat(source.awaitDisconnected()).as("the connection to the source was closed").isTrue();
    }
  }

  private List<Result> load(final String url) {
    final List<Result> rows = new ArrayList<>();
    try (final ResultSet resultSet = query(url)) {
      while (resultSet.hasNext())
        rows.add(resultSet.next());
    }
    return rows;
  }

  /** Reads the result without keeping it, for a source with more rows than a test should hold. */
  private void drain(final String url) {
    try (final ResultSet resultSet = query(url)) {
      while (resultSet.hasNext())
        resultSet.next();
    }
  }

  private ResultSet query(final String url) {
    return database.query("opencypher", "LOAD CSV WITH HEADERS FROM '" + url + "' AS row RETURN row.name AS name");
  }

  /**
   * An HTTP source on the loopback address that answers a request with a head and then writes a piece of the body after
   * every pause. It gives up on its own after {@link #LIFETIME_MS}, so a load nothing else ends fails its test instead of
   * hanging it.
   */
  private static final class PacedSource implements AutoCloseable {
    private static final long LIFETIME_MS = 40_000;

    private final ServerSocket   listener;
    private final CountDownLatch requested    = new CountDownLatch(1);
    private final CountDownLatch disconnected = new CountDownLatch(1);
    private final CountDownLatch closing      = new CountDownLatch(1);
    private final String         url;

    /** Writes {@code piece} again and again, for as long as the client stays. An empty piece leaves it silent. */
    static PacedSource repeating(final String head, final String piece, final long pauseMs) throws IOException {
      return new PacedSource(head, piece, pauseMs, 0);
    }

    /** Writes {@code body} once, cut into pieces of {@code pieceSize} bytes, and ends the response with it. */
    static PacedSource once(final String head, final String body, final long pauseMs, final int pieceSize) throws IOException {
      return new PacedSource(head, body, pauseMs, pieceSize);
    }

    private PacedSource(final String head, final String body, final long pauseMs, final int pieceSize) throws IOException {
      listener = new ServerSocket(0, 50, InetAddress.getByName("127.0.0.1"));
      url = "http://127.0.0.1:" + listener.getLocalPort() + "/source.csv";
      final byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
      final Thread thread = new Thread(() -> answer(head, bytes, pauseMs, pieceSize), "paced-source");
      thread.setDaemon(true);
      thread.start();
    }

    private void answer(final String head, final byte[] body, final long pauseMs, final int pieceSize) {
      try (final Socket client = listener.accept()) {
        client.getInputStream().read(new byte[8192]);
        requested.countDown();
        final OutputStream out = client.getOutputStream();
        out.write(head.getBytes(StandardCharsets.UTF_8));
        out.flush();

        if (pieceSize > 0) {
          for (int from = 0; from < body.length; from += pieceSize) {
            if (closing.await(pauseMs, TimeUnit.MILLISECONDS))
              return;
            out.write(body, from, Math.min(pieceSize, body.length - from));
            out.flush();
          }
          return;
        }

        final long end = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(LIFETIME_MS);
        while (System.nanoTime() < end && !closing.await(pauseMs, TimeUnit.MILLISECONDS))
          if (body.length > 0) {
            out.write(body);
            out.flush();
          }
      } catch (final IOException e) {
        // Writing failed: the client closed its connection
        disconnected.countDown();
      } catch (final InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    }

    void awaitRequest() {
      try {
        requested.await(30, TimeUnit.SECONDS);
      } catch (final InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    }

    boolean awaitDisconnected() throws InterruptedException {
      return disconnected.await(30, TimeUnit.SECONDS);
    }

    @Override
    public void close() throws IOException {
      closing.countDown();
      listener.close();
    }
  }
}
