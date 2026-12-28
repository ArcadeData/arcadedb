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
import com.arcadedb.log.LogManager;
import com.arcadedb.server.ErrorConcealment;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Metrics;

import javax.net.ssl.SSLSocket;
import java.io.Closeable;
import java.io.IOException;
import java.net.Inet6Address;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.SocketAddress;
import java.nio.ByteBuffer;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.logging.Level;

/**
 * Caps how many connections a wire-protocol listener may hold in the phase before authentication (issue
 * #6412).
 * <p>
 * Each binary protocol listener commits a file descriptor per accepted socket, and all but the MongoDB and gRPC ones (whose
 * connections share the threads of an event loop) an operating-system thread too, before anyone has proved who they are.
 * Bounding how <i>long</i> a connection may stay in that phase - the handshake read timeout of #6377, #5912 and #5978 - only sets the
 * rate at which those are reclaimed; it does not bound how <i>many</i> exist at once, so a client that opens
 * connections faster than the timeout reaps them still drives thread and descriptor count arbitrarily high.
 * This is the other half: past the cap, one connection is closed for each one that is admitted.
 * <p>
 * Three deliberate properties:
 * <ul>
 * <li><b>The connection closed at the cap is the oldest one of the client address that holds the most</b>, the new one
 * counted, and the new one is admitted, so the cap is shared between the addresses. An IPv6 client is known by the first 64
 * bits of its address, which is what one host is given. A connection that has authenticated is never closed for this. The new connection is refused
 * instead when there is none to close, or while {@code maxConnections} connections of its own address that were closed this
 * way have not ended yet: a connection's thread can still be busy when its socket is closed, and those threads have to stay
 * bounded too.</li>
 * <li><b>The refusal is a close, not a message.</b> Writing a protocol-level "too many connections" error
 * would be friendlier, but it would be a write performed on the accept thread, and a peer that never reads
 * its socket can stall that write - which would hand an attacker the whole listener rather than one
 * connection. Nothing that a remote peer can slow down belongs on the accept path.</li>
 * <li><b>A permit is released once, when the connection first authenticates</b> (or when it dies before
 * doing so). Protocols that can return to an unauthenticated state - BOLT's LOGOFF, Redis re-AUTH - do not
 * take a permit again: the cap exists to bound connections that have not yet proved anything, and a
 * connection that has authenticated once is no longer one of those.</li>
 * </ul>
 * Each listener owns its own gate rather than sharing one server-wide, so a flood against one protocol
 * cannot use up the budget that lets clients of another protocol log in.
 * <p>
 * The gate also owns the two properties every pre-authentication phase must have whatever the protocol, so that a new
 * listener inherits them by taking a ticket rather than by re-implementing them in its codec:
 * <ul>
 * <li><b>A deadline</b> ({@link GlobalConfiguration#NETWORK_PREAUTH_TIMEOUT}), counted from the accept. The handshake read
 * timeout only closes a connection that sends nothing: one that sends a few bytes now and then - a command it is refused
 * for, a frame answered with an error - is never idle, and could hold its permit, and so a share of the cap, for ever:
 * enough of them lock every other client out of the listener. A ticket handed the socket ({@link #accept(Socket)}) is
 * closed by the reaper when the deadline passes and it has not been released: the blocked read on the connection's own
 * thread then fails, and the connection ends as one that hung up. A protocol that lets the open calls of a connection end
 * first says so with {@link #accept(SocketAddress, Closeable, Runnable)}, and the connection keeps its permit
 * meanwhile. The reaper is one JVM-wide daemon thread, created on first use, that walks the outstanding tickets once a second; closing a plain socket never waits on the peer, so a
 * listener speaking TLS hands over the plain socket the TLS one is layered on, and {@link #accept(Socket)} refuses a TLS
 * socket.</li>
 * <li><b>A bounded log</b> ({@link Ticket#logProtocolError}): what an unauthenticated peer sends is under its control, so a
 * record per refused frame, or even per connection, lets it write the server log at the rate it can open connections, and
 * rotate the history out. At most one record per {@link #LOG_INTERVAL_MS} per listener, saying how many it held back.</li>
 * </ul>
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public class PreAuthConnectionGate {
  /** How often a listener that is refusing connections says so, so that a flood cannot flood the log too. */
  private static final long LOG_INTERVAL_MS  = 10_000;
  /** How often the reaper walks the outstanding tickets: the granularity of the pre-authentication deadline. */
  private static final long REAPER_PERIOD_MS = 1_000;

  /** The tickets of every gate of the JVM that carry a deadline and are not released yet: what the reaper walks. */
  private static final Set<Ticket> TRACKED = ConcurrentHashMap.newKeySet();

  /** How many times longer than the pre-authentication deadline a {@link #forIdleConnections} gate waits for a request. */
  private static final long IDLE_TIMEOUT_FACTOR = 4;
  /** The least a {@link #forIdleConnections} gate waits for a request: many times the 10 s a driver leaves between two. */
  private static final long MIN_IDLE_TIMEOUT_MS = 120_000;

  private final String     protocol;
  private final int        maxConnections;
  private final long       preAuthTimeoutMs;
  /** Whether the deadline counts from the last {@link Ticket#renew()} rather than from the accept. */
  private final boolean    renewable;
  private final Counter    refusedCounter;
  private final Counter    expiredCounter;
  private final AtomicLong refused              = new AtomicLong();
  private final AtomicLong lastLogTime          = new AtomicLong();
  private final AtomicLong displaced            = new AtomicLong();
  private final AtomicLong lastDisplacedLogTime = new AtomicLong();
  private final AtomicLong expired              = new AtomicLong();
  private final AtomicLong lastExpiredLogTime   = new AtomicLong();
  private final AtomicLong protocolErrors       = new AtomicLong();
  private final AtomicLong suppressedErrors     = new AtomicLong();
  private final AtomicLong lastProtocolLogTime  = new AtomicLong();

  /**
   * Guards {@link #holders}, {@link #pending} and the state of the tickets. Taken when a connection is accepted, when it
   * authenticates and when it ends, never while it is served, and never held across a call on a connection.
   */
  private final Object              lock    = new Object();
  /** What each client address holds. An entry goes with the last connection of the address, so there are few of them. */
  private final Map<Object, Holder> holders = new HashMap<>();
  /** The permits taken. Always 0 when the number of connections is not limited. */
  private       int                 pending;
  /** The number the next ticket gets: the lower one of two is the older. */
  private       long                nextSequence;

  /** The connections of one client address. */
  private static final class Holder {
    /** The ones holding a permit, oldest first. */
    private final LinkedHashSet<Ticket> tickets = new LinkedHashSet<>();
    /** How many the gate closed that have not ended yet. */
    private       int                   ending;
  }

  private enum State {
    /** Not counted yet. */
    NEW,
    /** Holds a permit. */
    HELD,
    /** Gave its permit back: the connection authenticated or ended. */
    RELEASED,
    /** The gate took the permit back and closes the connection, which has not ended yet. */
    RECLAIMED,
    /** The connection the gate closed has ended. */
    ENDED
  }

  /**
   * A held permit. Releasing it is idempotent, so the connection can hand it back at the point it
   * authenticates and again when it terminates without the count going wrong.
   */
  public static class Ticket {
    private final    PreAuthConnectionGate gate;
    private final    Closeable             connection;
    /** Asks the connection to end once the deadline passed, or null when it is closed at once. */
    private final    Runnable              onExpired;
    private final    SocketAddress         remoteAddress;
    /** What the connections of the same client are counted under, or null when the address is not known. */
    private final    Object                client;
    private volatile State                 state = State.NEW;
    private volatile long                  deadlineNanos;
    private          long                  sequence;

    private Ticket(final PreAuthConnectionGate gate, final SocketAddress remoteAddress, final Closeable connection,
        final Runnable onExpired) {
      this.gate = gate;
      this.connection = connection;
      this.onExpired = onExpired;
      this.remoteAddress = remoteAddress;
      this.client = connection != null && gate.maxConnections > 0 ? clientOf(remoteAddress) : null;
      this.deadlineNanos = connection != null && gate.preAuthTimeoutMs > 0 ? gate.newDeadline() : 0L;
    }

    public void release() {
      gate.release(this);
    }

    /**
     * Counts the deadline of a {@link #forIdleConnections} gate again from now: the connection has just sent a request. Does
     * nothing on a ticket of any other gate, whose deadline counts from the accept whatever the connection sends.
     */
    public void renew() {
      if (gate.renewable && deadlineNanos != 0L)
        deadlineNanos = gate.newDeadline();
    }

    /**
     * For a connection whose thread could not be started: nothing will ever read from it, or hand its permit back, so the
     * permit is returned and the socket this ticket was handed is closed. Safe to call after {@link #release()}.
     */
    public void abandon() {
      release();
      closeQuietly(connection);
    }

    /** Whether the connection is past the pre-authentication phase: authenticated once, or gone. */
    public boolean isReleased() {
      return state != State.HELD;
    }

    /**
     * Whether the connection has not authenticated. Unlike {@link #isReleased()} it stays true for a connection the gate
     * closed: what it still reports while it ends is not the error of an authenticated client.
     */
    public boolean isPreAuthentication() {
      return state != State.RELEASED;
    }

    /**
     * Logs a protocol error of the connection holding this ticket: before it authenticates through the listener's bounded
     * log (see the class javadoc), after it as a WARNING, as any other error of an authenticated client. {@code message} is
     * a {@link String#format} pattern, and each text among {@code args} is written on one line.
     */
    public void logProtocolError(final Object source, final String message, final Object... args) {
      if (!isPreAuthentication())
        LogManager.instance().log(source, Level.WARNING, message, singleLineTexts(args));
      else
        gate.logPreAuthProtocolError(source, message, args);
    }

    private void expire() {
      if (onExpired != null) {
        // the connection ends in its own time and keeps its permit until then, so it can still be closed to admit another one
        if (TRACKED.remove(this) && state == State.HELD)
          try {
            gate.countExpiry(remoteAddress);
          } finally {
            onExpired.run();
          }
        return;
      }

      // the gate decides the race with the connection authenticating at the same moment: only one of the two wins it
      synchronized (gate.lock) {
        if (state != State.HELD)
          return;
        gate.reclaim(this);
      }

      try {
        TRACKED.remove(this);
        gate.countExpiry(remoteAddress);
      } finally {
        // the close is what the deadline is: nothing above may leave the socket open with its permit already returned
        closeQuietly(connection);
      }
    }

    /** Closes a connection whose permit went to another one. */
    private void displace() {
      try {
        if (deadlineNanos != 0L)
          TRACKED.remove(this);
        gate.displaced.incrementAndGet();
        gate.refusedCounter.increment();
        gate.logDisplacement(remoteAddress);
      } finally {
        closeQuietly(connection);
      }
    }
  }

  /**
   * The JVM-wide reaper thread, created by the first ticket that carries a deadline. A creation that fails leaves nothing
   * behind, so the next ticket tries again instead of finding a holder class that can never be initialized.
   */
  private static final class Reaper {
    private static volatile ScheduledThreadPoolExecutor executor;

    private static ScheduledThreadPoolExecutor create() {
      final ScheduledThreadPoolExecutor created = new ScheduledThreadPoolExecutor(1, r -> {
        final Thread t = new Thread(r, "ArcadeDB Pre-Auth Reaper");
        t.setDaemon(true);
        return t;
      });
      created.scheduleWithFixedDelay(Reaper::reap, REAPER_PERIOD_MS, REAPER_PERIOD_MS, TimeUnit.MILLISECONDS);
      return created;
    }

    private static void reap() {
      final long now = System.nanoTime();
      for (final Ticket ticket : TRACKED)
        if (now - ticket.deadlineNanos >= 0)
          try {
            ticket.expire();
          } catch (final RuntimeException | Error e) {
            // never let one ticket end the periodic task, which would silently stop every deadline of the JVM
            LogManager.instance().log(PreAuthConnectionGate.class, Level.WARNING, "Error on closing an expired connection", e);
          }
    }

    static void start() {
      if (executor != null)
        return;
      synchronized (Reaper.class) {
        if (executor == null)
          executor = create();
      }
    }
  }

  /**
   * The cap is SCOPE.SERVER, so it is read from the SERVER's own configuration and not off the
   * {@link GlobalConfiguration} enum, which only a system property or an environment variable ever writes: taking
   * it from the enum meant a server configuration file or a {@code SET SERVER SETTING} that raised or lowered the
   * cap was silently ignored, and every listener ran on the compiled-in default (issue #7233). The pre-authentication
   * deadline is read the same way.
   */
  public PreAuthConnectionGate(final String protocol, final ContextConfiguration configuration) {
    this(protocol, configuration.getValueAsInteger(GlobalConfiguration.NETWORK_MAX_PREAUTH_CONNECTIONS),
        configuration.getValueAsLong(GlobalConfiguration.NETWORK_PREAUTH_TIMEOUT));
  }

  public PreAuthConnectionGate(final String protocol, final int maxConnections) {
    this(protocol, maxConnections, 0L);
  }

  public PreAuthConnectionGate(final String protocol, final int maxConnections, final long preAuthTimeoutMs) {
    this(protocol, maxConnections, preAuthTimeoutMs, false);
  }

  /**
   * @param renewable whether the deadline counts from the last {@link Ticket#renew()} instead of from the accept
   */
  public PreAuthConnectionGate(final String protocol, final int maxConnections, final long preAuthTimeoutMs,
      final boolean renewable) {
    this.renewable = renewable;
    this.protocol = protocol;
    this.maxConnections = maxConnections;
    this.preAuthTimeoutMs = Math.max(preAuthTimeoutMs, 0L);
    final String metricPrefix = protocol.toLowerCase(Locale.ROOT);
    this.refusedCounter = Metrics.counter(metricPrefix + ".connection.refused");
    this.expiredCounter = Metrics.counter(metricPrefix + ".connection.preauth.expired");
  }

  /**
   * The gate of the connections that talk to the listener without ever authenticating, for a protocol where that is part of
   * its normal use: a MongoDB driver keeps a connection of its own open for as long as it lives, to ask the server for its
   * state every few seconds. They are counted apart from the ones that have not sent anything yet, up to the same maximum,
   * and what closes one is not its age but the time since its last request ({@link Ticket#renew()}), derived from the
   * pre-authentication deadline and never short enough to end a connection in use. No deadline when that one is disabled.
   */
  public static PreAuthConnectionGate forIdleConnections(final String protocol, final ContextConfiguration configuration) {
    final long deadline = configuration.getValueAsLong(GlobalConfiguration.NETWORK_PREAUTH_TIMEOUT);
    return new PreAuthConnectionGate(protocol, configuration.getValueAsInteger(GlobalConfiguration.NETWORK_MAX_PREAUTH_CONNECTIONS),
        deadline > 0 ? Math.max(deadline * IDLE_TIMEOUT_FACTOR, MIN_IDLE_TIMEOUT_MS) : 0L, true);
  }

  /**
   * Takes a permit for a freshly accepted connection, or returns null when the listener is already holding
   * as many unauthenticated connections as it is allowed to and none can be closed for it. A null answer means the
   * caller must close the socket and carry on accepting. The ticket carries no deadline: {@link #accept(Socket)} is the form a listener uses.
   */
  public Ticket accept() {
    return accept(null, null);
  }

  /**
   * Same as {@link #accept()}, for the accepted {@code socket}: when the gate has a pre-authentication deadline, the socket is
   * closed once it passes with the ticket still held. The socket is also what the gate closes when it is full and gives the
   * permit to another connection.
   *
   * @param socket the plain socket of the connection, which a listener speaking TLS layers its TLS socket over
   *
   * @throws IllegalArgumentException when {@code socket} is a TLS socket; nothing is taken and the socket is left open
   */
  public Ticket accept(final Socket socket) {
    if (socket instanceof SSLSocket)
      throw new IllegalArgumentException("The plain socket is expected, not the TLS socket layered over it");

    return socket == null ? accept(null, null) : accept(socket.getRemoteSocketAddress(), socket);
  }

  /**
   * Same as {@link #accept(Socket)}, for a listener that does not hold a {@link Socket} per connection.
   *
   * @param remoteAddress the address of the client. A connection whose address is not known is never closed for another one
   * @param connection    closes the connection. Called on any thread, the accepting one included, so it must not wait on the peer
   */
  public Ticket accept(final SocketAddress remoteAddress, final Closeable connection) {
    return accept(remoteAddress, connection, null);
  }

  /**
   * Same as {@link #accept(SocketAddress, Closeable)}, for a connection that is given time to end what it is doing once the
   * deadline passed. Its permit stays taken until {@link Ticket#release()}, which the caller calls when the connection is closed,
   * whatever closed it. When the gate needs that permit for another connection, {@code connection} closes this one at once.
   *
   * @param onExpired asks the connection to end. Run once, on the thread that looks after every deadline of the JVM, so it must
   *                  not wait. Null to have {@code connection} close it, as the other forms do
   */
  public Ticket accept(final SocketAddress remoteAddress, final Closeable connection, final Runnable onExpired) {
    Ticket ticket = null;
    Ticket displacedTicket = null;
    try {
      ticket = new Ticket(this, remoteAddress, connection, onExpired);
      if (ticket.deadlineNanos != 0L)
        Reaper.start();

      synchronized (lock) {
        if (maxConnections > 0 && pending >= maxConnections) {
          displacedTicket = selectForDisplacement(ticket.client);
          if (displacedTicket != null)
            reclaim(displacedTicket);
        }
        if (maxConnections < 1 || pending < maxConnections)
          hold(ticket);
      }

      if (ticket.state == State.NEW) {
        refused.incrementAndGet();
        refusedCounter.increment();
        return null;
      }

      if (ticket.deadlineNanos != 0L) {
        TRACKED.add(ticket);
        if (ticket.state != State.HELD)
          // another thread displaced it before it was tracked, and so could not stop tracking it
          TRACKED.remove(ticket);
      }
      return ticket;
    } catch (final Throwable e) {
      // nobody receives the ticket, so nobody can hand the permit back or close the connection. The try block throws no checked
      // exception, so the rethrow below (precise rethrow of the caught type) leaves the signature of this method unchanged
      if (ticket != null)
        ticket.abandon();
      else
        closeQuietly(connection);
      throw e;
    } finally {
      // out of the lock, and whatever happened above: its permit is already gone
      if (displacedTicket != null)
        displacedTicket.displace();
    }
  }

  /** Gives {@code ticket} a permit. Called with the lock held. */
  private void hold(final Ticket ticket) {
    ticket.sequence = nextSequence++;
    if (ticket.client != null)
      holders.computeIfAbsent(ticket.client, k -> new Holder()).tickets.add(ticket);
    if (maxConnections > 0)
      ++pending;
    ticket.state = State.HELD;
  }

  /** Takes the permit back from a connection that is about to be closed. Called with the lock held. */
  private void reclaim(final Ticket ticket) {
    ticket.state = State.RECLAIMED;
    if (maxConnections > 0)
      --pending;
    if (ticket.client != null) {
      final Holder holder = holders.get(ticket.client);
      holder.tickets.remove(ticket);
      ++holder.ending;
    }
  }

  private void release(final Ticket ticket) {
    synchronized (lock) {
      switch (ticket.state) {
      case NEW -> ticket.state = State.RELEASED;
      case HELD -> {
        ticket.state = State.RELEASED;
        if (maxConnections > 0)
          --pending;
        if (ticket.client != null) {
          final Holder holder = holders.get(ticket.client);
          holder.tickets.remove(ticket);
          removeIfEmpty(ticket.client, holder);
        }
      }
      case RECLAIMED -> {
        ticket.state = State.ENDED;
        if (ticket.client != null) {
          final Holder holder = holders.get(ticket.client);
          --holder.ending;
          removeIfEmpty(ticket.client, holder);
        }
        return;
      }
      default -> {
        return;
      }
      }
    }
    if (ticket.deadlineNanos != 0L)
      TRACKED.remove(ticket);
  }

  private void removeIfEmpty(final Object client, final Holder holder) {
    if (holder.tickets.isEmpty() && holder.ending == 0)
      holders.remove(client);
  }

  /**
   * The connection to close so that a new one of {@code client} can be admitted: the oldest of the address that holds the most
   * once the new one is counted, and between addresses that hold as many the oldest of all. Null when there is none, or when
   * too many connections of {@code client} that were closed have not ended yet. Called with the lock held, and only when the
   * gate is full.
   */
  private Ticket selectForDisplacement(final Object client) {
    final Holder own = client != null ? holders.get(client) : null;
    if (own != null && own.ending >= maxConnections)
      return null;

    Ticket selected = null;
    int most = 0;
    if (own != null && !own.tickets.isEmpty()) {
      selected = own.tickets.getFirst();
      most = own.tickets.size() + 1;
    }
    for (final Holder holder : holders.values()) {
      final int size = holder.tickets.size();
      if (holder == own || size == 0 || size < most)
        continue;
      final Ticket oldest = holder.tickets.getFirst();
      if (size > most || oldest.sequence < selected.sequence) {
        selected = oldest;
        most = size;
      }
    }
    return selected;
  }

  /** What the connections from {@code address} are counted under, or null when it says nothing about the client. */
  private static Object clientOf(final SocketAddress address) {
    if (!(address instanceof InetSocketAddress socketAddress))
      return null;
    final InetAddress ip = socketAddress.getAddress();
    return ip instanceof Inet6Address ? (Object) ByteBuffer.wrap(ip.getAddress()).getLong() : ip;
  }

  private long newDeadline() {
    return System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(preAuthTimeoutMs);
  }

  private static void closeQuietly(final Closeable connection) {
    if (connection != null)
      try {
        connection.close();
      } catch (final IOException | RuntimeException e) {
        // IGNORE IT: THE CONNECTION IS BEING DROPPED ANYWAY
      }
  }

  /**
   * Logs a refusal, at most once per {@link #LOG_INTERVAL_MS}: the message is worth having, but under the
   * flood it describes it would otherwise be written thousands of times a second.
   */
  public void logRefusal(final Object source, final Object remoteAddress) {
    if (!acquireLogSlot(lastLogTime))
      return;

    LogManager.instance().log(source, Level.WARNING,
        "%s: refused connection from %s, already holding the maximum of %d connections that have not authenticated "
            + "(%d refused so far; raise %s to allow more)", protocol, remoteAddress, maxConnections, refused.get(),
        GlobalConfiguration.NETWORK_MAX_PREAUTH_CONNECTIONS.getKey());
  }

  /** Logs a connection closed to admit another one, at most once per {@link #LOG_INTERVAL_MS}. */
  private void logDisplacement(final Object remoteAddress) {
    if (!acquireLogSlot(lastDisplacedLogTime))
      return;

    LogManager.instance().log(this, Level.WARNING,
        "%s: closed connection from %s, not authenticated, to admit a new one: already holding the maximum of %d connections that have "
            + "not authenticated, and its address holds the most (%d closed so far; raise %s to allow more)", protocol, remoteAddress,
        maxConnections, displaced.get(), GlobalConfiguration.NETWORK_MAX_PREAUTH_CONNECTIONS.getKey());
  }

  private void countExpiry(final Object remoteAddress) {
    expired.incrementAndGet();
    expiredCounter.increment();
    logExpiry(remoteAddress);
  }

  /** Logs a connection closed for not authenticating in time, at most once per {@link #LOG_INTERVAL_MS}. */
  private void logExpiry(final Object remoteAddress) {
    if (!acquireLogSlot(lastExpiredLogTime))
      return;

    LogManager.instance().log(this, Level.WARNING,
        renewable ? "%s: closed connection from %s, not authenticated and without a request for %d ms (%d closed so far; see %s)" :
            "%s: closed connection from %s, not authenticated within %d ms (%d closed so far; see %s)", protocol, remoteAddress,
        preAuthTimeoutMs, expired.get(), GlobalConfiguration.NETWORK_PREAUTH_TIMEOUT.getKey());
  }

  private void logPreAuthProtocolError(final Object source, final String message, final Object... args) {
    protocolErrors.incrementAndGet();
    if (!acquireLogSlot(lastProtocolLogTime)) {
      suppressedErrors.incrementAndGet();
      return;
    }

    final long held = suppressedErrors.getAndSet(0);
    final String text = args == null || args.length == 0 ? message : String.format(message, singleLineTexts(args));
    LogManager.instance().log(source, Level.WARNING, "%s (connection not authenticated; %d similar errors not logged since the last one)",
        text, held);
  }

  /** {@code args} with each text among them on one line. The same array when none of them has to change. */
  private static Object[] singleLineTexts(final Object[] args) {
    if (args == null)
      return null;

    Object[] copy = null;
    for (int i = 0; i < args.length; i++)
      if (args[i] instanceof String text) {
        final String shown = ErrorConcealment.singleLine(text);
        // singleLine() hands back the same instance when nothing changed, which equals() answers without reading the text
        if (!shown.equals(text)) {
          if (copy == null)
            copy = args.clone();
          copy[i] = shown;
        }
      }
    return copy == null ? args : copy;
  }

  /** Whether the caller may write the record a throttled log is about, claiming the slot of this interval if so. */
  private static boolean acquireLogSlot(final AtomicLong lastTime) {
    final long now = System.currentTimeMillis();
    final long last = lastTime.get();
    if (last != 0 && now - last < LOG_INTERVAL_MS)
      return false;
    return lastTime.compareAndSet(last, now);
  }

  /** Connections currently accepted but not yet authenticated. */
  public int getPending() {
    synchronized (lock) {
      return pending;
    }
  }

  /** How many connections have been refused because the cap was already reached and none could be closed for them. */
  public long getRefused() {
    return refused.get();
  }

  /** How many connections that had not authenticated were closed at the cap to admit a new one. */
  public long getDisplaced() {
    return displaced.get();
  }

  /** How many connections were closed for not authenticating within the pre-authentication deadline. */
  public long getExpired() {
    return expired.get();
  }

  /** How many protocol errors connections that had not authenticated reported through {@link Ticket#logProtocolError}. */
  public long getPreAuthProtocolErrors() {
    return protocolErrors.get();
  }

  public long getPreAuthTimeoutMs() {
    return preAuthTimeoutMs;
  }

  public int getMaxConnections() {
    return maxConnections;
  }
}
