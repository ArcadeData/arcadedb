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

import com.arcadedb.database.DatabaseContext;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.TransactionContext;
import com.arcadedb.log.LogManager;
import com.arcadedb.server.security.ServerSecurityUser;

import java.lang.ref.WeakReference;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.logging.Level;

/**
 * Handles the stateful transactions in HTTP protocol as sessions. A HTTP transaction starts with the `/begin` command and is committed with `/commit` and
 * rolled back with `/rollback`.
 * <p>
 * <b>No lock on the request path (issue #12115).</b> Every request of a session resolves it here, and `/begin` and `/commit`
 * add and remove it, so the open sessions live in a {@link ConcurrentHashMap}: a lookup, a registration and a removal are each
 * one atomic map operation and never wait for one another. A fair read-write lock used to guard the map, and under concurrent
 * sessions most requests parked on it behind a queued writer. What needs more than one map operation to stay true is kept true
 * without a manager-wide lock:
 * <ul>
 * <li>an expired session is rolled back and then unregistered under its own session lock ({@link HttpSession#cancelIfIdle}), so
 * a request that resolved it before the sweep and takes the session lock after it finds it unregistered and runs nothing
 * ({@link HttpSession#execute} re-checks {@link #isSessionRegistered} under that lock), and the session stays registered
 * until its rollback is over, so {@link #hasSessionOnDatabase} never calls a database free while the sweep is still rolling
 * a transaction back on it;</li>
 * <li>the sessions of a dropped or re-passworded user are each removed with a conditional remove before their transaction is
 * rolled back, so none of them is resolvable once {@link #removeSessionsForUser} returns;</li>
 * <li>the committed sessions remembered for a retried `/commit` (issue #10164) form an ordered, capped map, guarded by its own
 * monitor: only `/commit`, a retried `/commit` and the sweep touch it.</li>
 * </ul>
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public class HttpSessionManager {
  public static final String                                  ARCADEDB_SESSION_ID    = "arcadedb-session-id";
  /**
   * How many committed sessions {@link #recordCommitted} remembers at most: a few hundred KB at worst, whatever the commit
   * rate, while a retry normally arrives within seconds of the answer it replaces (issue #10164).
   */
  static final        int                                     MAX_REMEMBERED_COMMITS = 10_000;
  private final       ConcurrentHashMap<String, HttpSession>  sessions               = new ConcurrentHashMap<>();
  /**
   * The sessions a /commit ended, by id, with their owner's name and when they committed, oldest first: session ids are
   * unique, so every put appends. Lets a retried commit of one of them still answer 204 while a commit naming any other
   * unresolvable session answers 404 (issue #10164). Kept for {@link #transactionTimeoutInMs}, and never more than
   * {@link #MAX_REMEMBERED_COMMITS} of them. Per server and in memory: a retry sent to another server, or after a restart,
   * is not recognised. Guarded by its own monitor.
   */
  private final       LinkedHashMap<String, CommittedSession> committedSessions      = new LinkedHashMap<>();
  /**
   * The work the rolled back transactions of ended sessions owe and that has not run yet (issue #13430), see {@link #runOwedWork}.
   * Until it has, its database counts as one a session is open on: the session is unregistered, its transaction is on no thread,
   * and the work is queued on a thread that has not begun it, so nothing else tells a server closing idle databases that the
   * database is about to be written to.
   */
  private final       Set<OwedWork>                           owedWork               = ConcurrentHashMap.newKeySet();
  private final       long                                    transactionTimeoutInMs;
  private final       Timer                                   timer;

  /**
   * Work owed on a database, by identity. The database is the embedded instance, which never reopens once closed, held weakly: an
   * entry whose work the close of its database dropped answers for nothing and is forgotten at the next look.
   */
  private static final class OwedWork {
    private final String                          databaseName;
    private final WeakReference<DatabaseInternal> database;

    private OwedWork(final DatabaseInternal database) {
      this.databaseName = database.getName();
      this.database = new WeakReference<>(database);
    }

    private boolean isPending() {
      final DatabaseInternal instance = database.get();
      return instance != null && instance.isOpen();
    }
  }

  private record CommittedSession(String userName, long committedAt) {
  }

  public HttpSessionManager(final long transactionTimeoutInMs) {
    this.transactionTimeoutInMs = transactionTimeoutInMs;

    timer = new Timer();
    timer.schedule(new TimerTask() {
      @Override
      public void run() {
        try {
          final int expired = checkSessionsValidity();
          if (expired > 0)
            LogManager.instance().log(this, Level.FINE, "Removed %d expired sessions", null, expired);
        } catch (Exception e) {
          // IGNORE IT
        }
      }
    }, transactionTimeoutInMs, transactionTimeoutInMs);
  }

  public void close() {
    timer.cancel();

    // A SNAPSHOT: session.cancel() BELOW CAN BLOCK FOR A WHILE ON AN IN-FLIGHT COMMAND
    final List<HttpSession> snapshot = new ArrayList<>(sessions.values());

    // CANCEL ALL THE SESSIONS. THE WORK THEIR TRANSACTIONS OWE RUNS HERE, BEFORE THE DATABASES CLOSE: NO BACKGROUND THREAD WOULD GET
    // TO IT BEFORE THEY DO (issue #13430)
    for (final HttpSession session : snapshot)
      session.cancelAtShutdown();

    sessions.clear();
    synchronized (committedSessions) {
      committedSessions.clear();
    }
  }

  public int checkSessionsValidity() {
    pruneCommittedSessions(System.currentTimeMillis());

    int expired = 0;
    for (final HttpSession session : sessions.values()) {
      if (isIdleBeyondTimeout(session)) {
        // ONLY END THE SESSION IF IT'S ACTUALLY IDLE (NO COMMAND CURRENTLY EXECUTING ON IT): cancelIfIdle() ROLLS IT BACK AND
        // UNREGISTERS IT UNDER THE SESSION LOCK. A BUSY SESSION IS LEFT ALONE FOR THIS SWEEP AND RE-EVALUATED ON THE NEXT TICK, ONE ANOTHER
        // REQUEST ENDED MEANWHILE (COMMIT, ROLLBACK, TERMINATE) IS THAT REQUEST'S BUSINESS
        final HttpSession.IdleCancelOutcome outcome = session.cancelIfIdle();
        if (outcome == HttpSession.IdleCancelOutcome.ROLLED_BACK)
          LogManager.instance().log(this, Level.FINE, "Canceling session %s because of timeout (%dms)", session.id,
              transactionTimeoutInMs);

        if (outcome == HttpSession.IdleCancelOutcome.ROLLED_BACK || outcome == HttpSession.IdleCancelOutcome.ALREADY_IDLE)
          expired++;
      }
    }
    return expired;
  }

  /**
   * Resolves the session {@code txId} for {@code user}. Not a plain lookup: a session of that principal found idle for longer
   * than the timeout is ended here ({@link HttpSession#cancelIfIdle}, the call the sweep makes) and not returned, so the timeout
   * holds whatever the phase of the sweep (issue #13943).
   *
   * @return the session, or {@code null} when there is none under that id, when it belongs to another principal, or when it
   * had expired and this call ended it
   */
  public HttpSession getSessionById(final ServerSecurityUser user, final String txId) {
    // A ConcurrentHashMap refuses a null key where the HashMap answered "no such session": keep that answer
    final HttpSession session = txId != null ? sessions.get(txId) : null;
    if (session == null)
      return null;
    // Enforce ownership BEFORE the caller attaches the session to the thread context: a session must only be
    // resolvable by the principal that opened it, so another user cannot adopt (and commit) its transaction.
    // A session with no recorded owner is never resolvable by an authenticated principal (null-safe).
    // NOTE: ownership compares by ServerSecurityUser identity/name, so protection against a dropped-then-
    // recreated same-name principal relies on removeSessionsForUser() being invoked from every user
    // removal/mutation path (ServerSecurity.dropUser/setUserPassword). Any future path that replaces the
    // users map without routing through those hooks must also invalidate the affected sessions here.
    if (user != null && (session.user == null || !session.user.equals(user)))
      return null;

    // The sweep runs once per timeout, so a session idle for more than the timeout lives on until its next tick, up to twice the
    // timeout, and the request that finds it there refreshes the clock (HttpSession.execute) and keeps it for good: the timeout
    // 'computed from the latest command' was not honoured. The session is ended here the way the sweep ends it - rolled back and
    // unregistered under its own lock, left alone while a command runs on it - and the request is answered as one naming a session
    // that no longer resolves. After the ownership check, so a request of another principal cannot end the session.
    // A session that cancelIfIdle() finds refreshed meanwhile (NOT_EXPIRED) or busy is the caller's to use
    if (isIdleBeyondTimeout(session)) {
      final HttpSession.IdleCancelOutcome outcome = session.cancelIfIdle();
      if (outcome != HttpSession.IdleCancelOutcome.BUSY && outcome != HttpSession.IdleCancelOutcome.NOT_EXPIRED) {
        // the line the sweep logs, so an expiry reads the same whichever of the two found it
        if (outcome == HttpSession.IdleCancelOutcome.ROLLED_BACK)
          LogManager.instance().log(this, Level.FINE, "Canceling session %s because of timeout (%dms)", session.id,
              transactionTimeoutInMs);
        return null;
      }
    }
    return session;
  }

  boolean isIdleBeyondTimeout(final HttpSession session) {
    return session.elapsedFromLastUpdate() > transactionTimeoutInMs;
  }

  /**
   * Returns true if a session with the given id is still tracked. Used by {@link HttpSession#execute} to
   * re-validate, under the session lock, that the idle sweep did not remove the session between the manager
   * lookup and lock acquisition.
   */
  public boolean isSessionRegistered(final String id) {
    return id != null && sessions.containsKey(id);
  }

  public HttpSession createSession(final ServerSecurityUser user, final TransactionContext dbTx) {
    final String id = "AS-" + UUID.randomUUID();
    final HttpSession session = new HttpSession(user, id, dbTx, this);
    sessions.put(id, session);
    return session;
  }

  public HttpSession removeSession(final String id) {
    return id != null ? sessions.remove(id) : null;
  }

  /**
   * Unregisters {@code session} if it is still the one registered under its id. Called by the session itself, under its own
   * lock, when the idle sweep ends it.
   *
   * @return whether this call removed it
   */
  boolean unregister(final HttpSession session) {
    return sessions.remove(session.id, session);
  }

  /**
   * Remembers that a /commit ended the session {@code id} of {@code user}, so a retry of that commit - whose first answer
   * may never have reached the client - can still be told it committed (issue #10164).
   */
  public void recordCommitted(final String id, final ServerSecurityUser user) {
    if (id == null || user == null)
      return;
    final CommittedSession committed = new CommittedSession(user.getName(), System.currentTimeMillis());
    synchronized (committedSessions) {
      committedSessions.put(id, committed);
      if (committedSessions.size() > MAX_REMEMBERED_COMMITS) {
        // Oldest first, so the overflow is always the head
        final Iterator<CommittedSession> it = committedSessions.values().iterator();
        while (committedSessions.size() > MAX_REMEMBERED_COMMITS && it.hasNext()) {
          it.next();
          it.remove();
        }
      }
    }
  }

  /**
   * True when a /commit by the principal {@code user} ended the session {@code id} within the session timeout. Gated on the
   * owner like {@link #getSessionById}, so nobody else learns that the session existed.
   */
  public boolean wasCommittedBy(final ServerSecurityUser user, final String id) {
    if (user == null || id == null)
      return false;
    final long oldest = System.currentTimeMillis() - transactionTimeoutInMs;
    final CommittedSession committed;
    synchronized (committedSessions) {
      committed = committedSessions.get(id);
    }
    return committed != null && committed.committedAt >= oldest && committed.userName.equals(user.getName());
  }

  /** How many committed sessions are remembered right now. For tests. */
  int getRememberedCommits() {
    synchronized (committedSessions) {
      return committedSessions.size();
    }
  }

  /** Forgets the commits older than the session timeout at {@code now}. Called by the idle sweep. */
  void pruneCommittedSessions(final long now) {
    final long oldest = now - transactionTimeoutInMs;
    synchronized (committedSessions) {
      // Oldest first: stop at the first one still young enough
      for (final Iterator<CommittedSession> it = committedSessions.values().iterator(); it.hasNext(); ) {
        if (it.next().committedAt >= oldest)
          break;
        it.remove();
      }
    }
  }

  /**
   * Invalidates every live session owned by the named principal: the sessions are unregistered and their
   * open transactions rolled back. Called when a user is dropped or its password is changed so a stale (or
   * recreated same-name) principal cannot adopt a session opened by the previous principal.
   *
   * @return the number of sessions removed
   */
  public int removeSessionsForUser(final String userName) {
    if (userName == null)
      return 0;

    // Unregister first, then cancel() (rollback): cancel() waits on the per-session lock for any in-flight command. The
    // conditional remove makes each session go exactly once, whoever else ends it at the same time
    final List<HttpSession> removed = new ArrayList<>();
    for (final HttpSession session : sessions.values())
      if (session.user != null && userName.equals(session.user.getName()) && sessions.remove(session.id, session))
        removed.add(session);

    // A recreated same-name principal must not be told it committed the prior principal's sessions (issue #10164)
    synchronized (committedSessions) {
      committedSessions.values().removeIf(committed -> userName.equals(committed.userName));
    }

    for (final HttpSession session : removed)
      session.cancel();

    return removed.size();
  }

  /**
   * Runs the work the transaction of a session owed when it was rolled back by a thread that does not carry it (issue #13430): the
   * refresh of the continuous aggregates over the TIMESERIES types the session wrote to, whose samples the rollback leaves stored
   * (#7410, #10687). The callers are the idle sweep on the one timer thread that expires every session, a request ending the
   * session of another one ({@code terminate transaction}), and the thread applying a user change, which under HA can be inside
   * the replication layer (#12251). None of them may run a refresh, which begins and commits a transaction of its own, so it goes
   * to the background thread of the database.
   * <p>
   * The work runs with no user set, as the periodic maintenance of the database does: what it computes is fixed by the definition
   * of the aggregate, and the user of the session may be the one that was just dropped.
   * <p>
   * {@code atShutdown} is for the sessions the server ends as it stops, on the stopping thread: the databases close right after,
   * before a background thread would run anything, so the work runs here. Not on a replicated database: the HA service has
   * stopped before the HTTP one, and the commit of the refresh could only wait for a quorum that is gone. Its aggregate catches up
   * at its next refresh, as it did before.
   */
  void runOwedWork(final DatabaseInternal database, final Runnable owed, final boolean atShutdown) {
    if (atShutdown) {
      if (database.isReplicated()) {
        logDroppedOwedWork(database, "the server is stopping and replication has stopped");
        return;
      }
      final String databasePath = database.getDatabasePath();
      final boolean contextInstalledHere = DatabaseContext.INSTANCE.getContextIfExists(databasePath) == null;
      try {
        owed.run();
      } finally {
        if (contextInstalledHere)
          DatabaseContext.INSTANCE.removeContext(databasePath);
      }
      return;
    }

    final OwedWork pending = new OwedWork(database.getEmbedded());
    owedWork.add(pending);
    boolean accepted = false;
    try {
      accepted = database.getSchema().getEmbedded().runOwedInBackground(owed, () -> owedWork.remove(pending));
    } finally {
      if (!accepted) {
        owedWork.remove(pending);
        logDroppedOwedWork(database, "the database is closing");
      }
    }
  }

  private void logDroppedOwedWork(final DatabaseInternal database, final String reason) {
    LogManager.instance().log(this, Level.INFO,
        "Dropping the work the rolled back transaction of a session of database '%s' owed (%s): the continuous aggregates it would "
            + "have refreshed catch up at their next refresh", null, database.getName(), reason);
  }

  /** Whether work owed by an ended session is still to run on {@code databaseName}. Forgets the work a close dropped. */
  private boolean hasOwedWorkOn(final String databaseName) {
    for (final Iterator<OwedWork> it = owedWork.iterator(); it.hasNext(); ) {
      final OwedWork pending = it.next();
      if (!pending.isPending())
        it.remove();
      else if (databaseName.equals(pending.databaseName))
        return true;
    }
    return false;
  }

  /** A snapshot of the open transaction sessions (issue #9680). */
  public List<HttpSession> getSessions() {
    return new ArrayList<>(sessions.values());
  }

  public int getActiveSessions() {
    return sessions.size();
  }

  /**
   * Whether a transaction session is open on {@code databaseName}. Its transaction lives in the session between two requests,
   * attached to no thread, so a server closing idle databases asks here before it closes one (issue #11068). So does a database
   * the transaction of an ended session still owes work on (issue #13430, see {@link #runOwedWork}).
   */
  public boolean hasSessionOnDatabase(final String databaseName) {
    for (final HttpSession session : sessions.values())
      if (session.transaction != null && databaseName.equals(session.transaction.getDatabase().getName()))
        return true;
    // AN ENDED SESSION WHOSE TRANSACTION STILL OWES WORK ON THE DATABASE KEEPS IT OPEN UNTIL THE WORK HAS RUN (issue #13430)
    return hasOwedWorkOn(databaseName);
  }

  /** The names of the databases a transaction session is open on, read once for a whole idle check (issue #11068). */
  public Set<String> getSessionDatabaseNames() {
    final Set<String> names = new HashSet<>();
    for (final HttpSession session : sessions.values())
      if (session.transaction != null)
        names.add(session.transaction.getDatabase().getName());
    // ... AND THOSE AN ENDED SESSION STILL OWES WORK ON (issue #13430)
    for (final Iterator<OwedWork> it = owedWork.iterator(); it.hasNext(); ) {
      final OwedWork pending = it.next();
      if (pending.isPending())
        names.add(pending.databaseName);
      else
        it.remove();
    }
    return names;
  }
}
