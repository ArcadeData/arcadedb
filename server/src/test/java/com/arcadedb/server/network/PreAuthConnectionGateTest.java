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
package com.arcadedb.server.network;

import com.arcadedb.ContextConfiguration;
import com.arcadedb.GlobalConfiguration;
import com.arcadedb.index.columnar.LogCapture;
import com.arcadedb.log.DefaultLogger;
import com.arcadedb.log.LogManager;
import com.arcadedb.log.Logger;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.Test;

import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLSocket;
import java.net.Socket;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.logging.Level;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Unit tests for the pre-authentication connection cap of issue #6412.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class PreAuthConnectionGateTest {

  @Test
  void connectionsPastTheCapAreRefused() {
    final PreAuthConnectionGate gate = new PreAuthConnectionGate("TEST", 2);

    assertThat(gate.accept()).isNotNull();
    assertThat(gate.accept()).isNotNull();

    assertThat(gate.accept()).as("the third connection is over the cap").isNull();
    assertThat(gate.getPending()).isEqualTo(2);
    assertThat(gate.getRefused()).isEqualTo(1);
  }

  @Test
  void aReleasedPermitLetsTheNextConnectionIn() {
    final PreAuthConnectionGate gate = new PreAuthConnectionGate("TEST", 1);

    final PreAuthConnectionGate.Ticket ticket = gate.accept();
    assertThat(ticket).isNotNull();
    assertThat(gate.accept()).isNull();

    ticket.release();

    assertThat(gate.getPending()).isZero();
    assertThat(gate.accept()).isNotNull();
  }

  @Test
  void releasingTwiceGivesBackOnlyOnePermit() {
    // A connection releases when it authenticates and again when it closes, which is the normal life of
    // one: a second release must not create a permit out of nothing.
    final PreAuthConnectionGate gate = new PreAuthConnectionGate("TEST", 1);

    final PreAuthConnectionGate.Ticket ticket = gate.accept();
    ticket.release();
    ticket.release();

    assertThat(gate.accept()).isNotNull();
    assertThat(gate.accept()).as("the cap is still 1, not 2").isNull();
  }

  @Test
  void anAbandonedConnectionGivesItsPermitBackAndClosesItsSocket() throws Exception {
    final PreAuthConnectionGate gate = new PreAuthConnectionGate("TEST", 1);

    try (final Socket socket = new Socket()) {
      final PreAuthConnectionGate.Ticket ticket = gate.accept(socket);
      assertThat(ticket).isNotNull();
      assertThat(gate.accept()).isNull();

      ticket.abandon();

      assertThat(socket.isClosed()).as("the socket handed to the ticket is closed").isTrue();
      assertThat(ticket.isReleased()).isTrue();
      assertThat(gate.getPending()).isZero();
      assertThat(gate.accept()).as("the permit is back").isNotNull();
    }
  }

  @Test
  void aTlsSocketIsNotTakenByTheGate() throws Exception {
    // the gate takes the plain socket a TLS layer is added on, never the TLS socket itself
    final PreAuthConnectionGate gate = new PreAuthConnectionGate("TEST", 1, 500);

    try (final SSLSocket socket = (SSLSocket) SSLContext.getDefault().getSocketFactory().createSocket()) {
      assertThatThrownBy(() -> gate.accept(socket)).isInstanceOf(IllegalArgumentException.class);

      assertThat(gate.getPending()).as("no permit is held for a socket the gate refused").isZero();
      assertThat(socket.isClosed()).as("the caller owns the socket it was refused").isFalse();
    }
  }

  @Test
  void abandoningAfterTheReleaseAndATicketWithoutASocketAreHarmless() {
    final PreAuthConnectionGate gate = new PreAuthConnectionGate("TEST", 1);

    final PreAuthConnectionGate.Ticket ticket = gate.accept();
    ticket.release();
    ticket.abandon();

    assertThat(gate.accept()).isNotNull();
    assertThat(gate.accept()).as("the cap is still 1, not 2").isNull();
  }

  @Test
  void aCapOfZeroMeansUnlimited() {
    final PreAuthConnectionGate gate = new PreAuthConnectionGate("TEST", 0);

    for (int i = 0; i < 1_000; i++)
      assertThat(gate.accept()).isNotNull();

    assertThat(gate.getRefused()).isZero();
    assertThat(gate.getPending()).isZero();
  }

  @Test
  void theCapHoldsUnderConcurrentAccepts() throws Exception {
    final int cap = 8;
    final int threads = 32;
    final PreAuthConnectionGate gate = new PreAuthConnectionGate("TEST", cap);

    final CountDownLatch start = new CountDownLatch(1);
    final CountDownLatch done = new CountDownLatch(threads);
    final AtomicInteger accepted = new AtomicInteger();
    final List<Thread> workers = new ArrayList<>(threads);

    for (int i = 0; i < threads; i++) {
      final Thread worker = new Thread(() -> {
        try {
          start.await();
          if (gate.accept() != null)
            accepted.incrementAndGet();
        } catch (final InterruptedException e) {
          Thread.currentThread().interrupt();
        } finally {
          done.countDown();
        }
      });
      workers.add(worker);
      worker.start();
    }

    start.countDown();
    assertThat(done.await(30, TimeUnit.SECONDS)).isTrue();
    for (final Thread worker : workers)
      worker.join();

    assertThat(accepted.get()).isEqualTo(cap);
    assertThat(gate.getRefused()).isEqualTo(threads - cap);
  }

  @Test
  void aConnectionStillUnauthenticatedAtTheDeadlineIsClosedAndItsPermitReturned() throws Exception {
    final PreAuthConnectionGate gate = new PreAuthConnectionGate("TEST", 1, 500);
    final Socket socket = new Socket();

    final PreAuthConnectionGate.Ticket ticket = gate.accept(socket);
    assertThat(ticket).isNotNull();
    assertThat(gate.accept(new Socket())).as("the cap is 1").isNull();

    // a hang detector, not a latency bound: the reaper ticks every second
    final long giveUpAt = System.currentTimeMillis() + 30_000;
    while (!socket.isClosed() && System.currentTimeMillis() < giveUpAt)
      Thread.sleep(50);

    assertThat(socket.isClosed()).isTrue();
    assertThat(ticket.isReleased()).isTrue();
    assertThat(gate.getExpired()).isEqualTo(1);
    assertThat(gate.getPending()).isZero();
    assertThat(gate.accept(new Socket())).as("the reclaimed permit lets the next connection in").isNotNull();
  }

  @Test
  void anAuthenticatedConnectionIsNeverClosedByTheDeadline() throws Exception {
    final PreAuthConnectionGate gate = new PreAuthConnectionGate("TEST", 1, 200);
    final Socket socket = new Socket();

    gate.accept(socket).release();
    Thread.sleep(2_500);

    assertThat(socket.isClosed()).isFalse();
    assertThat(gate.getExpired()).isZero();
    socket.close();
  }

  @Test
  void aDeadlineOfZeroClosesNothing() throws Exception {
    final PreAuthConnectionGate gate = new PreAuthConnectionGate("TEST", 1, 0);
    final Socket socket = new Socket();

    gate.accept(socket);
    Thread.sleep(1_500);

    assertThat(socket.isClosed()).isFalse();
    socket.close();
  }

  @Test
  void protocolErrorsOfUnauthenticatedConnectionsAreLoggedAtMostOncePerInterval() {
    final PreAuthConnectionGate gate = new PreAuthConnectionGate("TEST", 0);
    final AtomicInteger records = new AtomicInteger();
    final Object source = new Object();
    LogManager.instance().setLogger(countingLogger(source, records));
    try {
      for (int i = 0; i < 1_000; i++)
        gate.accept().logProtocolError(source, "junk %d", i);
      assertThat(records.get()).isEqualTo(1);
      assertThat(gate.getPreAuthProtocolErrors()).isEqualTo(1_000);

      // after authentication an error is the client's own and is logged as such
      final PreAuthConnectionGate.Ticket authenticated = gate.accept();
      authenticated.release();
      authenticated.logProtocolError(source, "junk after auth");
      assertThat(records.get()).isEqualTo(2);
    } finally {
      // process-wide: put the default back, or every later log-asserting test in this fork captures nothing
      LogManager.instance().setLogger(new DefaultLogger());
    }
  }

  @Test
  void theTextsOfAProtocolErrorAreRecordedOnOneLine() {
    final PreAuthConnectionGate gate = new PreAuthConnectionGate("TEST", 0);
    final Object source = new Object();
    final List<String> records = new ArrayList<>();
    try (final LogCapture capture = new LogCapture()) {
      gate.accept().logProtocolError(source, "junk '%s' at %d", "first\r\nsecond", 7);

      final PreAuthConnectionGate.Ticket authenticated = gate.accept();
      authenticated.release();
      authenticated.logProtocolError(source, "junk '%s' at %d", "third\nfourth", 8);

      records.addAll(capture.messages(Level.WARNING, "junk"));
    }

    assertThat(records).hasSize(2);
    assertThat(records.get(0)).startsWith("junk 'first  second' at 7 (connection not authenticated");
    assertThat(records.get(1)).isEqualTo("junk 'third fourth' at 8");
  }

  private static Logger countingLogger(final Object source, final AtomicInteger records) {
    final Logger delegate = new DefaultLogger();
    return new Logger() {
      @Override
      public void log(final Object requester, final Level level, final String message, final Throwable exception,
          final String context, final Object arg1, final Object arg2, final Object arg3, final Object arg4, final Object arg5,
          final Object arg6, final Object arg7, final Object arg8, final Object arg9, final Object arg10, final Object arg11,
          final Object arg12, final Object arg13, final Object arg14, final Object arg15, final Object arg16,
          final Object arg17) {
        if (requester == source)
          records.incrementAndGet();
      }

      @Override
      public void log(final Object requester, final Level level, final String message, final Throwable exception,
          final String context, final Object... args) {
        if (requester == source)
          records.incrementAndGet();
      }

      @Override
      public boolean isLoggable(final Object requester, final Level level) {
        return delegate.isLoggable(requester, level);
      }

      @Override
      public void flush() {
        delegate.flush();
      }
    };
  }

  @Test
  void aConnectionWithoutASocketKeepsItsPermitUntilItIsClosed() {
    final PreAuthConnectionGate gate = new PreAuthConnectionGate("TEST", 1, 100L);
    final AtomicInteger expirations = new AtomicInteger();
    final PreAuthConnectionGate.Ticket ticket = gate.accept(null, expirations::incrementAndGet);
    assertThat(ticket).isNotNull();

    Awaitility.await().atMost(30, TimeUnit.SECONDS).until(() -> expirations.get() > 0);
    assertThat(gate.getExpired()).isEqualTo(1);
    assertThat(gate.getPending()).isEqualTo(1);
    assertThat(gate.accept(null, expirations::incrementAndGet)).as("the first one is not closed yet").isNull();

    ticket.release();
    assertThat(gate.getPending()).isZero();
    assertThat(expirations.get()).isEqualTo(1);
  }

  @Test
  void aConnectionWithoutASocketThatAuthenticatedDoesNotExpire() {
    final PreAuthConnectionGate gate = new PreAuthConnectionGate("TEST", 2, 100L);
    final AtomicInteger expirations = new AtomicInteger();
    gate.accept(null, () -> expirations.addAndGet(100)).release();

    // the deadline of the second one passes after that of the first
    final PreAuthConnectionGate.Ticket second = gate.accept(null, expirations::incrementAndGet);
    Awaitility.await().atMost(30, TimeUnit.SECONDS).until(() -> expirations.get() > 0);
    assertThat(expirations.get()).isEqualTo(1);
    second.release();
  }

  // ------------------------------------------------------------------------------------------------------------
  // Regression: #7233
  // Issue #7233: {@code arcadedb.network.maxPreAuthConnections} is SCOPE.SERVER, so a value written into the server's
  // {@link ContextConfiguration} - by the server configuration file, {@code SET SERVER SETTING} or the MCP tool - has
  // to reach the gate. It used to be read off the {@link GlobalConfiguration} enum, which only a system property or
  // an environment variable ever writes, so every listener ran on the compiled-in default instead.
  //
  // @author Luca Garulli (l.garulli@arcadedata.com)
  // ------------------------------------------------------------------------------------------------------------

  // Regression: #7233 the cap was read off the GlobalConfiguration enum only
  @Test
  void theCapComesFromTheServerConfiguration() {
    final ContextConfiguration configuration = new ContextConfiguration();
    configuration.setValue(GlobalConfiguration.NETWORK_MAX_PREAUTH_CONNECTIONS, 7);

    assertThat(new PreAuthConnectionGate("TEST", configuration).getMaxConnections()).isEqualTo(7);
  }

  // Regression: #7233 the cap was read off the GlobalConfiguration enum only
  @Test
  void aServerConfigurationFileValueReachesTheCapToo() {
    final ContextConfiguration configuration = new ContextConfiguration();
    configuration.fromJSON("{\"configuration\":{\"network.maxPreAuthConnections\":11}}");

    assertThat(new PreAuthConnectionGate("TEST", configuration).getMaxConnections()).isEqualTo(11);
  }

  // Regression: #7233 the cap was read off the GlobalConfiguration enum only
  @Test
  void anEmptyConfigurationStillReadsTheDefault() {
    assertThat(new PreAuthConnectionGate("TEST", new ContextConfiguration()).getMaxConnections()).isEqualTo(
        GlobalConfiguration.NETWORK_MAX_PREAUTH_CONNECTIONS.getValueAsInteger());
  }
}
