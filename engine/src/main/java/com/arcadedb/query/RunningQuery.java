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
package com.arcadedb.query;

import com.arcadedb.exception.QueryTerminatedException;
import com.arcadedb.log.LogManager;
import com.arcadedb.serializer.json.JSONObject;

import java.net.SocketAddress;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;
import java.util.logging.Level;

/**
 * One statement in progress, as {@link RunningQueryRegistry} lists it, and the switch that stops it (issue #9680).
 * <p>
 * <b>How a termination reaches the work.</b> Cooperatively, through a flag: {@link #terminate(String)} sets it and every
 * {@link com.arcadedb.query.sql.executor.WorkGuard} of the statement reads it, as does the first phase of every commit
 * the statement attempts. The statement then fails with a {@link QueryTerminatedException} and its transaction rolls
 * back on the way out like after any other failure. {@link Thread#interrupt()} is never an option: an interrupted
 * thread that is reading or writing a {@code FileChannel} closes it, and the channel is the database file every other
 * thread reads too.
 * <p>
 * <b>How the work finds its entry.</b> Opening an entry publishes it on the calling thread ({@link #current()}), and the
 * root command context of every statement run on that thread picks it up; derived contexts inherit it from their
 * parent and parallel workers from the context they are copied from, exactly as they share the command deadline. The
 * entry is closed on the thread that opened it, in a {@code finally} block: request threads are pooled.
 * <p>
 * <b>What the entry proves.</b> It is removed from the registry only once the work is over, so its absence from the
 * list is the evidence that the server stopped working on it. {@link #awaitEnd(long)} waits for that moment, and
 * {@link #getOutcome()} then says whether it was the termination that ended the statement or the statement ended on
 * its own first - a write that committed before it reached a check is not undone by a termination that came too late,
 * and the caller is told so rather than told it was stopped.
 * <p>
 * <b>Work that does not run on the thread that opened the entry</b> (issue #9689): a protocol that serves a statement
 * across several messages - Bolt's RUN then PULL, a gRPC call hopping to its transaction's thread, a script running on
 * the polyglot pool - opens the entry with {@link RunningQueryRegistry#open} and {@link #bind() binds} it wherever and
 * whenever the statement's work runs. Work no flag can reach - a guest language loop, a statement forwarded to another
 * server - registers a {@link #onTerminate(Runnable) termination listener} that stops it by its own means.
 * <p>
 * <b>Work that outlives the statement that started it</b> - a command accepted for asynchronous execution, a background
 * job - runs under an entry of its own, {@link #openDetached() opened from} the one of that statement, which ends with the
 * request it came in.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public final class RunningQuery implements AutoCloseable {
  /** Longest statement text kept for the listing: the text is for recognizing the statement, not for re-running it. */
  public static final int MAX_TEXT_LENGTH = 1024;
  /** How far past {@link #MAX_TEXT_LENGTH} the masking looks, so a credential cut by the limit is still recognized. */
  private static final int MASKING_MARGIN = 256;

  /** What the statement's end, once reached, owes to a termination. */
  public enum Outcome {
    /** Still running. */
    RUNNING,
    /** Ended without being asked to stop. */
    COMPLETED,
    /** Asked to stop, but ended on its own before any check saw the request: what it did stands. */
    COMPLETED_BEFORE_TERMINATION,
    /** Stopped by the termination: it failed, or its transaction session was ended, and what it wrote was rolled back. */
    TERMINATED
  }

  /** The registration of a listener that already ran: there is nothing to withdraw. */
  private static final Registration              NO_REGISTRATION = () -> {
  };
  private static final ThreadLocal<RunningQuery> CURRENT    = new ThreadLocal<>();
  private final RunningQueryRegistry registry;
  private final long                 id;
  private final String               externalId;
  private final String               database;
  private final String               user;
  private final String               protocol;
  private final String               sessionId;
  private final String               tag;
  private final long                 startedAt;
  private final long                 startedNanos;
  private       RunningQuery         previous;
  private final CountDownLatch       ended = new CountDownLatch(1);
  private volatile String            language;
  private volatile String            text;
  /** The statement's text, for a protocol that would pay to build it on every request: computed only when listed. */
  private volatile Supplier<String>  textSupplier;
  private volatile String            terminatedBy;
  /** Whether the termination is the one of the removal of the user: a name in {@link #terminatedBy} may be spelled like it. */
  private volatile boolean           userRemoved;
  /** Which client connection runs the statement, in the protocol's own terms (a Postgres backend pid, a Bolt connection). */
  private volatile String            connectionId;
  private volatile String            clientAddress;
  /** The query id this statement has on the server that forwarded it here, when it was forwarded (HA). */
  private volatile String            forwardedFrom;
  /** The server this statement was forwarded to and is running on, while it is (HA). */
  private volatile String            forwardedTo;
  /** Who to tell when the statement is asked to stop, besides the flag. Guarded by this entry's monitor. */
  private          List<Runnable>    terminationListeners;
  /** Whether a check saw the termination and failed the statement for it. */
  private volatile boolean           terminationObserved;
  /** Whether what the statement wrote was rolled back after it ended, with the transaction session it ran in. */
  private volatile boolean           rolledBack;
  /** What the buffers of the statement hold reserved from the heap budget of the queries. */
  private final    AtomicLong        reservedHeap = new AtomicLong();

  RunningQuery(final RunningQueryRegistry registry, final long id, final String database, final String user,
      final String protocol, final String sessionId, final String tag) {
    this.registry = registry;
    this.id = id;
    this.externalId = "q" + id + "-" + registry.getInstanceTag();
    this.database = database;
    this.user = user;
    this.protocol = protocol;
    this.sessionId = sessionId;
    this.tag = tag;
    this.startedAt = System.currentTimeMillis();
    this.startedNanos = System.nanoTime();
  }

  /**
   * Publishes the entry on the calling thread. Called by {@link RunningQueryRegistry#register} once the entry is in the
   * registry and nothing can fail any more, so an entry that never made it there cannot be left behind on a pooled thread,
   * where the next request would obey its termination.
   */
  void publish() {
    previous = CURRENT.get();
    CURRENT.set(this);
  }

  /** The entry of the statement running on this thread, or {@code null} when nothing registered one. */
  public static RunningQuery current() {
    final RunningQuery query = CURRENT.get();
    // An entry that has ended no longer stands for anything running on the thread, whatever order entries were closed in
    return query != null && query.ended.getCount() > 0 ? query : null;
  }

  /**
   * Records what the statement is, once the protocol has parsed it out of the request. Kept as it came: it is masked and
   * truncated only when it is listed ({@link #getText()}), so a request pays nothing for a listing that seldom happens, and
   * the masking sees the whole text rather than one cut in the middle of a credential.
   */
  public void setStatement(final String language, final String text) {
    this.language = language;
    this.text = text;
    this.textSupplier = null;
  }

  /**
   * Records what the statement is as a function that builds its text, for a protocol whose requests do not carry it as
   * text - a MongoDB command document, a Redis command line - so building it is paid only by a listing (issue #9689).
   * The function runs on the listing thread while the statement runs: it must only read what the request carries.
   */
  public void setStatement(final String language, final Supplier<String> text) {
    this.language = language;
    this.text = null;
    this.textSupplier = text;
  }

  /**
   * The text with the value after {@code IDENTIFIED BY}, {@code PASSWORD} (also {@code PASSWD}, {@code PWD}), {@code TOKEN},
   * {@code SECRET}, {@code API_KEY}
   * (also {@code APIKEY}, {@code API-KEY}), {@code AUTHORIZATION} or {@code BEARER} replaced by {@code ***}, in
   * statement form ({@code IDENTIFIED BY x}, {@code password = 'x'}, {@code PASSWORD FROM 'x' TO 'y'}) as in JSON form
   * ({@code "password": "x"}), comments in between included, then cut to {@link #MAX_TEXT_LENGTH}. The listing is read by the
   * server administrator for every user's statements, and a credential
   * written in clear in a statement is not something it needs to show.
   * <p>
   * Best effort: it recognizes those keywords, not every way a secret can be spelled in a statement. Parameters, the
   * proper place for one, are never listed at all.
   */
  static String maskAndTruncate(final String text) {
    // Only what can be shown is scanned, plus a margin for a credential that straddles the cut: the listing costs the same
    // for a statement of a kilobyte and for one of a hundred megabytes
    final String scanned = text.length() > MAX_TEXT_LENGTH + MASKING_MARGIN ? text.substring(0, MAX_TEXT_LENGTH + MASKING_MARGIN) : text;
    final String masked = maskCredentials(scanned);
    return masked.length() > MAX_TEXT_LENGTH ? masked.substring(0, MAX_TEXT_LENGTH) + "..." : masked;
  }

  /**
   * {@code text} with the value after the keywords {@link #maskAndTruncate(String)} recognizes replaced by {@code ***}: the same
   * rule, without the cut, for a surface that shows a statement or a record its own way (a request log). The whole text is
   * scanned, in one pass, so a surface that shows only the start of a long text hands over that start and a margin past it
   * rather than the whole of it; a quoted value that is not closed inside what it is handed is masked up to the end of it, so a
   * cut made after the masking never leaves the start of a value behind. Best effort, like the listing: it recognizes those
   * keywords, not every way a secret can be spelled.
   *
   * @return {@code text} itself when nothing in it is masked
   */
  public static String maskCredentials(final String text) {
    return CredentialMask.mask(text);
  }

  /**
   * Asks the statement to stop. The first request wins and names who made it; the statement stops at its next check.
   *
   * @return {@code false} if the statement had already been asked to stop
   */
  public boolean terminate(final String by) {
    return terminate(by, false);
  }

  /**
   * {@link #terminate(String)} because the user of the statement was removed: {@link #isUserRemoved()} answers {@code true} from
   * then on.
   */
  public boolean terminateForUserRemoval() {
    return terminate(RunningQueryRegistry.USER_REMOVAL, true);
  }

  private boolean terminate(final String by, final boolean forUserRemoval) {
    final List<Runnable> listeners;
    synchronized (this) {
      if (terminatedBy != null)
        return false;
      // First, so whoever reads who terminated the statement reads why too
      userRemoved = forUserRemoval;
      terminatedBy = by != null ? by : "unknown";
      listeners = terminationListeners;
      terminationListeners = null;
    }
    // Outside the monitor: a listener may block for a while (a guest language unwinding, a request to another server)
    if (listeners != null)
      for (final Runnable listener : listeners)
        notifyTermination(listener);
    return true;
  }

  /**
   * Runs {@code listener} when the statement is asked to stop, on the thread that asks - at once if it already was. For
   * work the flag cannot reach: a guest language loop, a statement forwarded to another server. The listener must not
   * block - the terminating thread may be a network I/O thread (a client that went away, a cancelled gRPC call) - so
   * anything slow is handed to another thread; it must not throw, and must stop only this statement's work: it may run
   * after the work it was registered for is over, so it has to check that before acting.
   *
   * @return closing it unregisters the listener; a listener that ran, or was never registered, closes as a no-op
   */
  public Registration onTerminate(final Runnable listener) {
    synchronized (this) {
      if (terminatedBy == null) {
        if (terminationListeners == null)
          terminationListeners = new ArrayList<>(2);
        terminationListeners.add(listener);
        return () -> {
          synchronized (RunningQuery.this) {
            if (terminationListeners != null)
              terminationListeners.remove(listener);
          }
        };
      }
    }
    notifyTermination(listener);
    return NO_REGISTRATION;
  }

  /** Withdraws a termination listener; closing it never fails, and closing it twice is harmless. */
  @FunctionalInterface
  public interface Registration extends AutoCloseable {
    @Override
    void close();
  }


  private void notifyTermination(final Runnable listener) {
    try {
      listener.run();
    } catch (final Throwable t) {
      LogManager.instance().log(this, Level.WARNING, "Error notifying the termination of query %s", t, getId());
    }
  }

  /**
   * Publishes the entry on the calling thread until the returned binding is closed, for an entry opened with
   * {@link RunningQueryRegistry#open} or one whose work continues on another thread. Every command context created on
   * the thread meanwhile carries the entry, and every commit the thread attempts checks it. Closing the binding gives
   * the thread back the entry it had before; it does not end the entry, which {@link #close()} does.
   * <p>
   * Close the binding on the thread that created it, in a try-with-resources or a {@code finally}: the thread-local it
   * restores is that thread's.
   */
  public Binding bind() {
    return new Binding();
  }

  /** The time an entry is published on a thread other than through its registration, see {@link #bind()}. */
  public final class Binding implements AutoCloseable {
    private final RunningQuery previousOnThread = CURRENT.get();
    private       boolean      closed;

    private Binding() {
      CURRENT.set(RunningQuery.this);
    }

    @Override
    public void close() {
      if (closed)
        return;
      closed = true;
      if (CURRENT.get() == RunningQuery.this) {
        if (previousOnThread != null && !previousOnThread.isEnded())
          CURRENT.set(previousOnThread);
        else
          CURRENT.remove();
      }
    }
  }

  /**
   * Opens the entry of work this statement hands over without waiting for it: same database, user, protocol, tag, client and
   * text, an id of its own, and no transaction session, because the work does not run in the transaction of the submitter.
   * This statement may have ended already. A termination of this statement does not reach the work, which is listed and
   * terminated by its own id.
   * <p>
   * The entry is not published on the calling thread: whoever runs the work {@link #bind() binds} it there, and
   * {@link #close() closes} it once the work is over, or was dropped without running.
   */
  public RunningQuery openDetached() {
    final RunningQuery detached = registry.open(database, user, protocol, null, tag, new Client(connectionId, clientAddress));
    detached.language = language;
    detached.text = text;
    detached.textSupplier = textSupplier;
    return detached;
  }

  /** Whether the entry was opened after {@code nanoTime}, a reading of {@link System#nanoTime()}. */
  public boolean isOpenedAfter(final long nanoTime) {
    return startedNanos - nanoTime > 0;
  }

  public boolean isTerminated() {
    return terminatedBy != null;
  }

  /** Whether the statement was asked to stop because its user was removed. */
  public boolean isUserRemoved() {
    return userRemoved;
  }

  /** Fails the statement if it was asked to stop. {@code what} names the work that noticed, for the message. */
  public void checkNotTerminated(final String what) {
    if (terminatedBy != null && ended.getCount() > 0) {
      terminationObserved = true;
      throw new QueryTerminatedException(
          (what != null ? what : "the command") + " has been terminated (query " + getId() + ", terminated by " + terminatedBy
              + ")");
    }
  }

  /**
   * Waits up to {@code timeoutMs} for the statement to end.
   *
   * @return whether it has ended
   */
  public boolean awaitEnd(final long timeoutMs) throws InterruptedException {
    return timeoutMs <= 0 ? ended.getCount() == 0 : ended.await(timeoutMs, TimeUnit.MILLISECONDS);
  }

  public boolean isEnded() {
    return ended.getCount() == 0;
  }

  public Outcome getOutcome() {
    if (!isEnded())
      return Outcome.RUNNING;
    if (terminatedBy == null)
      return Outcome.COMPLETED;
    return terminationObserved || rolledBack ? Outcome.TERMINATED : Outcome.COMPLETED_BEFORE_TERMINATION;
  }

  /**
   * Records that what the statement wrote was rolled back after it ended - its transaction session was ended because it
   * had been terminated - so it counts as terminated even if it finished before any check saw the request.
   */
  public void setRolledBack() {
    rolledBack = true;
  }

  /**
   * Ends the entry: removes it from the registry and gives the thread back the entry it had before. Must run on the
   * thread that opened the entry, and entries opened on one thread close in the reverse order they were opened (a
   * try-with-resources nesting does that). An entry closed out of turn is not left behind: an ended entry is never what
   * {@link #current()} answers, and closing the inner entry later restores the closest enclosing one still running.
   */
  @Override
  public void close() {
    if (ended.getCount() == 0)
      return;
    try {
      registry.unregister(this);
    } finally {
      ended.countDown();
      // Nothing is left to stop: listeners a caller did not withdraw go with the entry, and whatever they reference
      synchronized (this) {
        terminationListeners = null;
      }
      if (CURRENT.get() == this) {
        // Back to the closest enclosing entry still running: one closed out of turn is skipped, never restored
        RunningQuery restore = previous;
        while (restore != null && restore.isEnded())
          restore = restore.previous;
        if (restore != null)
          CURRENT.set(restore);
        else
          CURRENT.remove();
      }
    }
  }

  /**
   * The id clients list and terminate it by: {@code q<n>-<instance>}, where the instance tag tells this server's registry
   * from any other's, so a terminate that a load balancer routes to another node finds nothing there instead of stopping
   * that node's statement number {@code n}.
   */
  public String getId() {
    return externalId;
  }

  long getNumericId() {
    return id;
  }

  public String getDatabase() {
    return database;
  }

  public String getUser() {
    return user;
  }

  public String getProtocol() {
    return protocol;
  }

  public String getSessionId() {
    return sessionId;
  }

  public String getTag() {
    return tag;
  }

  public String getLanguage() {
    return language;
  }

  /** The statement as it is listed: masked and truncated, see {@link #maskAndTruncate(String)}. */
  public String getText() {
    String raw = text;
    if (raw == null) {
      final Supplier<String> supplier = textSupplier;
      if (supplier != null)
        try {
          raw = supplier.get();
        } catch (final RuntimeException e) {
          // A request read while it is served: what cannot be described is listed without its text
          LogManager.instance().log(this, Level.FINE, "Cannot describe query %s for the listing", e, getId());
          return null;
        }
    }
    return raw == null ? null : maskAndTruncate(raw);
  }

  public String getTerminatedBy() {
    return terminatedBy;
  }

  /** The registry the entry belongs to: the server's, which lists and terminates the statements running there. */
  public RunningQueryRegistry getRegistry() {
    return registry;
  }

  /**
   * Who asked for a statement, as the listing names it beside the user (issue #9962). One value rather than two strings
   * next to the others {@link RunningQueryRegistry#register} takes, so the two cannot be swapped silently.
   *
   * @param connectionId the client connection in the protocol's own terms (the Postgres backend pid a
   *                     {@code pg_cancel_backend} takes, a Bolt connection, a channel id), or {@code null} when the
   *                     protocol has none
   * @param address      the address of the client, or the name of a transport that has none ({@code stdio}), or
   *                     {@code null}
   */
  public record Client(String connectionId, String address) {
    /** No client: work that does not come from a connection, such as a test's or an embedded caller's. */
    public static final Client NONE = new Client(null, null);

    /**
     * A socket client. A peer the transport does not report (a closed channel, an in-process transport) is no address at
     * all, so the listing omits the field instead of showing {@code "null"}.
     */
    public static Client of(final String connectionId, final SocketAddress peer) {
      return new Client(connectionId, peer != null ? peer.toString() : null);
    }
  }

  /** Set only by {@link RunningQueryRegistry#open}, as part of opening the entry (issue #9962). */
  RunningQuery setClient(final Client client) {
    this.connectionId = client.connectionId();
    this.clientAddress = client.address();
    return this;
  }

  public String getConnectionId() {
    return connectionId;
  }

  public String getClientAddress() {
    return clientAddress;
  }

  /** Records the id the statement has on the server that forwarded it here (HA): that server's terminate finds it by it. */
  public void setForwardedFrom(final String forwardedFrom) {
    this.forwardedFrom = forwardedFrom;
  }

  public String getForwardedFrom() {
    return forwardedFrom;
  }

  /** Records, while it is so, that the statement runs on another server it was forwarded to (HA); {@code null} when back. */
  public void setForwardedTo(final String forwardedTo) {
    this.forwardedTo = forwardedTo;
  }

  public String getForwardedTo() {
    return forwardedTo;
  }

  /** The buffers of the statement reserved {@code bytes} more of the heap budget, or gave them back when negative. */
  public void addReservedHeap(final long bytes) {
    reservedHeap.addAndGet(bytes);
  }

  /** What the buffers of the statement hold reserved from the heap budget, in bytes. Past its end too, until its result is closed. */
  public long getReservedHeap() {
    return reservedHeap.get();
  }

  public long getStartedAt() {
    return startedAt;
  }

  public long getElapsedMillis() {
    return TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startedNanos);
  }

  public JSONObject toJSON() {
    final JSONObject json = new JSONObject()//
        .put("id", getId())//
        .put("database", database)//
        .put("user", user)//
        .put("protocol", protocol)//
        .put("language", language)//
        .put("text", getText())//
        .put("startedAt", startedAt)//
        .put("elapsedMs", getElapsedMillis())//
        .put("terminating", terminatedBy != null);
    if (sessionId != null)
      json.put("sessionId", sessionId);
    if (tag != null)
      json.put("tag", tag);
    if (terminatedBy != null)
      json.put("terminatedBy", terminatedBy);
    if (connectionId != null)
      json.put("connectionId", connectionId);
    if (clientAddress != null)
      json.put("clientAddress", clientAddress);
    if (forwardedFrom != null)
      json.put("forwardedFrom", forwardedFrom);
    if (forwardedTo != null)
      json.put("forwardedTo", forwardedTo);
    return json;
  }

  @Override
  public String toString() {
    return getId() + " " + language + " '" + getText() + "'";
  }
}
