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
import java.io.Closeable;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.UnknownHostException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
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
  void aFullGateClosesTheOldestConnectionOfTheAddressThatHoldsTheMost() throws Exception {
    final PreAuthConnectionGate gate = new PreAuthConnectionGate("TEST", 4);
    final FakeConnection single = new FakeConnection(gate, "10.0.0.1");
    final FakeConnection first = new FakeConnection(gate, "10.0.0.2");
    final FakeConnection second = new FakeConnection(gate, "10.0.0.2");
    final FakeConnection third = new FakeConnection(gate, "10.0.0.2");

    final FakeConnection newcomer = new FakeConnection(gate, "10.0.0.3");

    assertThat(newcomer.ticket).as("a client at another address is admitted").isNotNull();
    assertThat(first.closed()).as("the oldest of the address with three").isTrue();
    assertThat(first.ticket.isReleased()).isTrue();
    assertThat(List.of(single.closed(), second.closed(), third.closed(), newcomer.closed())).containsOnly(false);
    assertThat(gate.getPending()).as("one permit changed hands").isEqualTo(4);
    assertThat(gate.getDisplaced()).isEqualTo(1);
    assertThat(gate.getRefused()).isZero();
  }

  @Test
  void anAddressPastItsShareOfAFullGateReplacesItsOwnConnections() throws Exception {
    final PreAuthConnectionGate gate = new PreAuthConnectionGate("TEST", 4);
    final FakeConnection other = new FakeConnection(gate, "10.0.0.1");
    final List<FakeConnection> crowd = new ArrayList<>();
    for (int i = 0; i < 20; i++) {
      final FakeConnection connection = new FakeConnection(gate, "10.0.0.2");
      crowd.add(connection);
      for (final FakeConnection c : crowd)
        c.endIfClosed();
    }

    assertThat(other.closed()).as("the client that holds one connection keeps it").isFalse();
    for (int i = 0; i < crowd.size(); i++)
      assertThat(crowd.get(i).closed()).as("connection %d", i).isEqualTo(i < 17);
    assertThat(gate.getPending()).isEqualTo(4);
  }

  @Test
  void betweenAddressesThatHoldAsManyTheNewcomersOwnOrTheOldestIsClosed() throws Exception {
    final PreAuthConnectionGate gate = new PreAuthConnectionGate("TEST", 2);
    final FakeConnection first = new FakeConnection(gate, "10.0.0.1");
    final FakeConnection second = new FakeConnection(gate, "10.0.0.2");

    // counted with the new one, the address of the second holds the most
    final FakeConnection third = new FakeConnection(gate, "10.0.0.2");
    assertThat(first.closed()).isFalse();
    assertThat(second.closed()).isTrue();

    final FakeConnection fourth = new FakeConnection(gate, "10.0.0.3");
    assertThat(first.closed()).as("all hold one: the oldest of all").isTrue();
    assertThat(third.closed()).isFalse();
    assertThat(fourth.ticket).isNotNull();
  }

  @Test
  void anAuthenticatedConnectionIsNeverClosedToAdmitAnother() throws Exception {
    final PreAuthConnectionGate gate = new PreAuthConnectionGate("TEST", 1);
    final FakeConnection authenticated = new FakeConnection(gate, "10.0.0.1");
    authenticated.ticket.release();

    final FakeConnection pending = new FakeConnection(gate, "10.0.0.1");
    assertThat(new FakeConnection(gate, "10.0.0.1").ticket).isNotNull();

    assertThat(authenticated.closed()).isFalse();
    assertThat(pending.closed()).isTrue();
    assertThat(pending.ticket.isPreAuthentication()).as("closed, and never authenticated").isTrue();
    assertThat(authenticated.ticket.isPreAuthentication()).isFalse();
  }

  @Test
  void theConnectionsOfOneIPv6NetworkAreCountedTogether() throws Exception {
    final PreAuthConnectionGate gate = new PreAuthConnectionGate("TEST", 3);
    final FakeConnection other = new FakeConnection(gate, "2001:db8:0:1::1");
    final FakeConnection first = new FakeConnection(gate, "2001:db8:0:2::1");
    final FakeConnection second = new FakeConnection(gate, "2001:db8:0:2::2");

    assertThat(new FakeConnection(gate, "2001:db8:0:3::1").ticket).isNotNull();

    assertThat(other.closed()).isFalse();
    assertThat(first.closed()).isTrue();
    assertThat(second.closed()).isFalse();
  }

  @Test
  void anAddressWhoseClosedConnectionsHaveNotEndedIsRefusedAndAnotherIsNot() throws Exception {
    // closing a socket does not end a thread that is busy with something else: those threads are bounded by the cap too
    final PreAuthConnectionGate gate = new PreAuthConnectionGate("TEST", 2);
    final List<FakeConnection> admitted = new ArrayList<>();
    for (int i = 0; i < 4; i++)
      admitted.add(new FakeConnection(gate, "10.0.0.1"));
    assertThat(admitted.get(0).closed()).isTrue();
    assertThat(admitted.get(1).closed()).isTrue();

    final FakeConnection refused = new FakeConnection(gate, "10.0.0.1");
    assertThat(refused.ticket).as("two closed connections of the address are still running").isNull();
    assertThat(gate.getRefused()).isEqualTo(1);
    assertThat(admitted.get(2).closed()).isFalse();

    final FakeConnection other = new FakeConnection(gate, "10.0.0.2");
    assertThat(other.ticket).as("another address is not concerned").isNotNull();
    assertThat(admitted.get(2).closed()).isTrue();

    for (final FakeConnection connection : admitted)
      connection.endIfClosed();
    assertThat(new FakeConnection(gate, "10.0.0.1").ticket).as("they ended").isNotNull();
    assertThat(gate.getPending()).isEqualTo(2);
  }

  @Test
  void theCapHoldsWhenManyThreadsAcceptAndRelease() throws Exception {
    final int cap = 8;
    final int threads = 16;
    final PreAuthConnectionGate gate = new PreAuthConnectionGate("TEST", cap, 60_000);
    final AtomicInteger overTheCap = new AtomicInteger();
    final AtomicInteger open = new AtomicInteger();
    final List<Thread> workers = new ArrayList<>(threads);

    for (int i = 0; i < threads; i++) {
      final String address = "10.0.0." + (i % 5 + 1);
      final Thread worker = new Thread(() -> {
        for (int j = 0; j < 2_000; j++) {
          final AtomicBoolean closed = new AtomicBoolean();
          final PreAuthConnectionGate.Ticket ticket = gate.accept(new InetSocketAddress(address, 1), () -> closed.set(true));
          if (gate.getPending() > cap)
            overTheCap.incrementAndGet();
          if (ticket != null) {
            open.incrementAndGet();
            ticket.release();
          }
        }
      });
      workers.add(worker);
      worker.start();
    }
    for (final Thread worker : workers)
      worker.join();

    assertThat(open.get()).isPositive();
    assertThat(overTheCap.get()).isZero();
    assertThat(gate.getPending()).as("every permit came back exactly once").isZero();
  }

  @Test
  void aRenewedTicketOutlivesTheDeadlineAndExpiresWhenNoLongerRenewed() throws Exception {
    final PreAuthConnectionGate gate = new PreAuthConnectionGate("TEST", 1, 3_000, true);
    final FakeConnection connection = new FakeConnection(gate, "10.0.0.1");

    final long renewUntil = System.nanoTime() + TimeUnit.SECONDS.toNanos(6);
    while (System.nanoTime() < renewUntil) {
      connection.ticket.renew();
      Thread.sleep(50);
    }
    assertThat(connection.closed()).as("renewed for twice the deadline").isFalse();

    // a hang detector, not a latency bound: the reaper ticks every second
    final long giveUpAt = System.currentTimeMillis() + 30_000;
    while (!connection.closed() && System.currentTimeMillis() < giveUpAt)
      Thread.sleep(50);
    assertThat(connection.closed()).isTrue();
    assertThat(gate.getExpired()).isEqualTo(1);
  }

  @Test
  void theIdleTimeoutIsFarLongerThanTheTimeADriverLeavesBetweenTwoRequests() {
    final ContextConfiguration configuration = new ContextConfiguration();
    assertThat(PreAuthConnectionGate.forIdleConnections("TEST", configuration).getPreAuthTimeoutMs()).isEqualTo(120_000);

    configuration.setValue(GlobalConfiguration.NETWORK_PREAUTH_TIMEOUT, 1_000L);
    assertThat(PreAuthConnectionGate.forIdleConnections("TEST", configuration).getPreAuthTimeoutMs()).isEqualTo(120_000);

    configuration.setValue(GlobalConfiguration.NETWORK_PREAUTH_TIMEOUT, 60_000L);
    assertThat(PreAuthConnectionGate.forIdleConnections("TEST", configuration).getPreAuthTimeoutMs()).isEqualTo(240_000);

    configuration.setValue(GlobalConfiguration.NETWORK_PREAUTH_TIMEOUT, 0L);
    assertThat(PreAuthConnectionGate.forIdleConnections("TEST", configuration).getPreAuthTimeoutMs()).isZero();
  }

  /** A connection of a client at a given address, which ends when the test says so. */
  private static final class FakeConnection implements Closeable {
    private final AtomicBoolean                closed = new AtomicBoolean();
    private final PreAuthConnectionGate.Ticket ticket;

    private FakeConnection(final PreAuthConnectionGate gate, final String address) throws UnknownHostException {
      ticket = gate.accept(new InetSocketAddress(InetAddress.getByName(address), 1234), this);
    }

    @Override
    public void close() {
      closed.set(true);
    }

    private boolean closed() {
      return closed.get();
    }

    /** What the thread of a connection does when its socket was closed under it. */
    private void endIfClosed() {
      if (closed())
        ticket.release();
    }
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
    final PreAuthConnectionGate.Ticket ticket = gate.accept(null, () -> {}, expirations::incrementAndGet);
    assertThat(ticket).isNotNull();

    Awaitility.await().atMost(30, TimeUnit.SECONDS).until(() -> expirations.get() > 0);
    assertThat(gate.getExpired()).isEqualTo(1);
    assertThat(gate.getPending()).isEqualTo(1);
    assertThat(gate.accept(null, () -> {}, expirations::incrementAndGet)).as("the first one is not closed yet").isNull();

    ticket.release();
    assertThat(gate.getPending()).isZero();
    assertThat(expirations.get()).isEqualTo(1);
  }

  @Test
  void aConnectionWithoutASocketThatAuthenticatedDoesNotExpire() {
    final PreAuthConnectionGate gate = new PreAuthConnectionGate("TEST", 2, 100L);
    final AtomicInteger expirations = new AtomicInteger();
    gate.accept(null, () -> {}, () -> expirations.addAndGet(100)).release();

    // the deadline of the second one passes after that of the first
    final PreAuthConnectionGate.Ticket second = gate.accept(null, () -> {}, expirations::incrementAndGet);
    Awaitility.await().atMost(30, TimeUnit.SECONDS).until(() -> expirations.get() > 0);
    assertThat(expirations.get()).isEqualTo(1);
    second.release();
  }

  @Test
  void aConnectionThatIsEndingAfterItsDeadlineIsClosedAtOnceToAdmitAnother() {
    final PreAuthConnectionGate gate = new PreAuthConnectionGate("TEST", 1, 100L);
    final AtomicInteger expirations = new AtomicInteger();
    final AtomicInteger closes = new AtomicInteger();
    final InetSocketAddress client = new InetSocketAddress("10.0.0.1", 1234);
    final PreAuthConnectionGate.Ticket ending = gate.accept(client, closes::incrementAndGet, expirations::incrementAndGet);
    Awaitility.await().atMost(30, TimeUnit.SECONDS).until(() -> expirations.get() > 0);
    assertThat(closes.get()).as("the deadline only asks it to end").isZero();
    assertThat(gate.getPending()).as("and it is counted meanwhile").isEqualTo(1);

    final PreAuthConnectionGate.Ticket newcomer = gate.accept(client, () -> {}, () -> {});
    assertThat(newcomer).isNotNull();
    assertThat(closes.get()).isEqualTo(1);
    assertThat(gate.getDisplaced()).isEqualTo(1);
    assertThat(gate.getPending()).isEqualTo(1);

    ending.release();
    ending.release();
    assertThat(gate.getPending()).as("its permit went to the new one").isEqualTo(1);
    newcomer.release();
    assertThat(gate.getPending()).isZero();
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
