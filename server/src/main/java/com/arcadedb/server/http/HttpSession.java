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

import com.arcadedb.database.TransactionContext;
import com.arcadedb.exception.LockTimeoutException;
import com.arcadedb.log.LogManager;
import com.arcadedb.query.QuerySession;
import com.arcadedb.server.security.ServerSecurityUser;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;
import java.util.logging.Level;

/**
 * Manage a transaction on the HTTP protocol. Also acts as the {@link QuerySession} that ISO GQL Session
 * Management statements ({@code SESSION SET/RESET/CLOSE}) operate on: it carries session parameters that
 * subsequent commands in the same session see as query parameters.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public class HttpSession implements QuerySession {
  private static final long                DEFAULT_TIMEOUT = 5_000;
  public final         String              id;
  public final         TransactionContext  transaction;
  public final         ServerSecurityUser  user;
  private final        HttpSessionManager  manager;
  // Accessed only under the session lock (see execute()), so a plain HashMap is sufficient.
  private final        Map<String, Object> parameters      = new HashMap<>();
  // Cached live read-only view over 'parameters' (reflects mutations), so getParameters() allocates nothing.
  private final        Map<String, Object> parametersView  = Collections.unmodifiableMap(parameters);
  private final        ReentrantLock       lock            = new ReentrantLock();
  private volatile     long                lastUpdate      = System.currentTimeMillis();
  // Set when a failed command rolled the transaction back (issue #9006): what the client wrote before is gone, so the session
  // refuses every request that would run in it, instead of running them in autocommit and letting /commit report success.
  private volatile     boolean             rolledBackByFailure;
  // The label the client gave the session at /begin (issue #9680): the statements run in it are listed with it, unless a
  // request carries a label of its own, and "terminate transaction" finds the session by it
  private volatile     String              tag;
  // Raised by a bounded cancel that did not get the lock in time (issue #9774): the request holding it rolls the transaction
  // back as it lets go, so a session removed from the manager cannot leak its transaction
  private volatile     boolean             rollbackOnRelease;
  // The worker that runs a request of the session right now and so carries its transaction (issues #12805, #13430): a rollback it
  // runs runs the work the transaction owes, one by any other thread hands that work over. Read and written under the lock
  private              Thread              carrier;

  public HttpSession(final ServerSecurityUser user, final String id, final TransactionContext dbTx,
      final HttpSessionManager manager) {
    this.user = user;
    this.id = id;
    this.transaction = dbTx;
    this.manager = manager;
  }

  @Override
  public void setParameter(final String name, final Object value) {
    parameters.put(name, value);
  }

  @Override
  public Map<String, Object> getParameters() {
    return parametersView;
  }

  @Override
  public void reset() {
    parameters.clear();
  }

  @Override
  public void close() {
    // Invalidate the session so later references to its id fail, then roll back its open transaction.
    manager.removeSession(id);
    cancel();
  }

  public String getTag() {
    return tag;
  }

  public void setTag(final String tag) {
    this.tag = tag;
  }

  /** Whether a request is running in the session right now. A snapshot: the answer can change as soon as it is read. */
  public boolean isBusy() {
    return lock.isLocked();
  }

  /** Whether a request is waiting for the request running in the session to finish. A snapshot, for tests. */
  boolean hasWaitingRequests() {
    return lock.hasQueuedThreads();
  }

  public long elapsedFromLastUpdate() {
    return System.currentTimeMillis() - lastUpdate;
  }

  /**
   * Rolls back the session's transaction. Waits for any in-flight {@link #execute} to finish before doing so.
   * This wait is unbounded on purpose: callers such as {@link #close()} remove the session from
   * {@link HttpSessionManager} tracking first, so a bounded wait that gave up while a command was still
   * in-flight would leak the transaction - nothing else would ever roll it back. Logs a throttled WARNING if
   * the wait exceeds {@link #DEFAULT_TIMEOUT}, so a stuck server shutdown (which calls this per session) is
   * diagnosable instead of a silent hang. Residual gap: if the calling thread is itself interrupted while
   * waiting for the lock, this returns without rolling back and, since {@link #close()} has already
   * untracked the session, nothing retries it - narrower than the bounded-timeout leak this method was
   * written to close, but not eliminated for that one case.
   */
  public boolean cancel() {
    return cancel(false);
  }

  /**
   * {@link #cancel()} for the sessions a stopping server ends ({@link HttpSessionManager#close}): the work their transactions owe
   * runs on the calling thread, since the databases close before a background thread would get to it (issue #13430).
   */
  boolean cancelAtShutdown() {
    return cancel(true);
  }

  private boolean cancel(final boolean atShutdown) {
    try {
      final long start = System.currentTimeMillis();
      while (!lock.tryLock(DEFAULT_TIMEOUT, TimeUnit.MILLISECONDS))
        LogManager.instance().log(this, Level.WARNING,
            "Session %s cancel() still waiting for an in-flight command to finish (%dms so far)", id,
            System.currentTimeMillis() - start);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      return false;
    }

    try {
      // ends the session: what a bounded cancel that gave up asked for is done here (issue #9774)
      rollbackOnRelease = false;
      return rollbackIfActive(atShutdown);
    } finally {
      lock.unlock();
    }
  }

  /**
   * {@link #cancel()} for a caller that must not wait longer than {@code timeoutMs} for an in-flight {@link #execute} - a
   * request thread ending the session on an administrator's behalf, {@code terminate transaction} (issue #9774). The wait of
   * {@link #cancel()} is unbounded so a removed session cannot leak its transaction; this one is bounded for the same
   * guarantee by other means: the rollback is asked of the session first, and whichever of the two lets go of the lock
   * first performs it - this call if it gets the lock in time, the in-flight request on its way out otherwise. The
   * request's way out is the {@code finally} of {@link #execute}, which a request cannot skip; only a thread that never
   * returns from its command would leave the transaction open, and such a thread holds the session in any case. Every other
   * holder of the lock - {@link #cancel()}, the idle sweep - rolls back itself and clears the request. The flag is cleared
   * nowhere else: a failed command rolls back and then begins a fresh transaction, which the release must still end.
   *
   * @return {@code true} when the transaction was rolled back here (or there was none to roll back), {@code false} when a
   * request still runs in the session and will roll it back as it ends
   */
  public boolean cancel(final long timeoutMs) {
    rollbackOnRelease = true;
    try {
      if (!lock.tryLock(Math.max(0, timeoutMs), TimeUnit.MILLISECONDS))
        return false;
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
      // An interrupted wait may never have tried the lock: with nobody holding it, nobody would roll back. One attempt that
      // cannot block settles it - taken, the rollback happens here; held, the holder performs it on release
      if (!lock.tryLock())
        return false;
    }

    try {
      rollbackOnRelease = false;
      rollbackIfActive();
      return true;
    } finally {
      lock.unlock();
    }
  }

  /**
   * Ends the session if no command is currently executing on it: unregisters it from the manager and rolls back its
   * transaction. Used by the idle-timeout sweep ({@link HttpSessionManager#checkSessionsValidity}), which runs on a background
   * timer thread and must never tear down a transaction while a worker thread is still inside {@link #execute} mutating it -
   * doing so raced {@code TransactionContext.rollback()} against in-flight page mutations and could surface as an NPE on a
   * just-nulled transaction field (issue #4857). If a command is in-flight, this is a no-op; the session is re-evaluated on the
   * sweep's next tick once the command finishes and refreshes {@link #lastUpdate}.
   * <p>
   * Both happen under the session lock (issue #12115): a request that resolved the session before the sweep and takes the lock
   * after it finds the session unregistered in {@link #execute} and runs nothing, the same guarantee the manager's write lock
   * gave when it covered the whole sweep.
   * <p>
   * The rollback comes first, the unregistration after it, on purpose: a transaction session's transaction is attached to no
   * thread, so the registration is all that tells the server closing idle databases
   * ({@link HttpSessionManager#hasSessionOnDatabase}) that the database is still in use. Unregistering first would let it close
   * the database while this rollback is still running on it. The session goes in a {@code finally}, so one whose rollback
   * fails is not left registered either. The work the transaction owes (the refresh of a continuous aggregate, issue #13430) runs
   * in the background after this returns: the database reports itself in use until it has
   * ({@link HttpSessionManager#runOwedWork}), from before the session is unregistered.
   *
   * @return what was done with the session:
   * <ul>
   * <li>{@link IdleCancelOutcome#BUSY}: a command is in flight on it, on another thread or on the calling one, and it was left
   * alone. The sweep looks again on its next tick</li>
   * <li>{@link IdleCancelOutcome#ENDED}: another request (commit, rollback, close, terminate) already unregistered it and ends
   * it itself</li>
   * <li>{@link IdleCancelOutcome#NOT_EXPIRED}: a request refreshed it after the caller saw it idle, and it was left alone</li>
   * <li>{@link IdleCancelOutcome#ROLLED_BACK}: it was idle and its active transaction was rolled back</li>
   * <li>{@link IdleCancelOutcome#ALREADY_IDLE}: it was idle and had no active transaction to roll back</li>
   * </ul>
   */
  IdleCancelOutcome cancelIfIdle() {
    // The lock is reentrant: the worker that runs a command on the session would take it again below and roll back the very
    // transaction it is working in. That happens when the worker looks its own session up (HttpSessionManager.getSessionById)
    // after the command outlasted the timeout - a /commit that took that long and then unregisters the session, a load that
    // waited for the admission gate inside this lock. A command in flight is BUSY, whichever thread asks (issue #13943)
    if (lock.isHeldByCurrentThread() || !lock.tryLock())
      return IdleCancelOutcome.BUSY;

    try {
      // Whoever unregistered it ends its transaction too. Every request of the session that unregisters it holds this lock or
      // waits for it before it touches the transaction, so the answer cannot turn under the rollback below
      if (!manager.isSessionRegistered(id))
        return IdleCancelOutcome.ENDED;
      // The caller saw the session idle before it had the lock: a request may have used it and refreshed the clock since, and
      // that request's work is not to be rolled back
      if (!manager.isIdleBeyondTimeout(this))
        return IdleCancelOutcome.NOT_EXPIRED;
      try {
        // ends the session's transaction: what a bounded cancel that gave up asked for is done here (issue #9774)
        rollbackOnRelease = false;
        return rollbackIfActive() ? IdleCancelOutcome.ROLLED_BACK : IdleCancelOutcome.ALREADY_IDLE;
      } finally {
        // AFTER the rollback: until here the idle-database check still sees a session on the database (issue #12115)
        manager.unregister(this);
      }
    } finally {
      lock.unlock();
    }
  }

  enum IdleCancelOutcome {BUSY, ENDED, NOT_EXPIRED, ROLLED_BACK, ALREADY_IDLE}

  private void restartTransaction() {
    try {
      transaction.begin(transaction.getIsolationLevel());
      // THE END OF THE LAST TRANSACTION RESET THE FLAG THAT /begin SET: THE CLIENT STILL ENDS THIS ONE WITH /commit OR /rollback, AND AN
      // HA REPLICA RUNS ITS WRITES IN IT (issue #10040)
      transaction.setClientManaged(true);
    } catch (final Exception ex) {
      // THE SESSION CANNOT GO ON IN A TRANSACTION: IT IS REFUSED RATHER THAN RUN IN AUTOCOMMIT
      LogManager.instance().log(this, Level.WARNING, "Session %s could not start a new transaction", ex, id);
      rolledBackByFailure = true;
    }
  }

  /**
   * Rolls back the transaction if active. Must be called while holding {@code lock}.
   */
  private boolean rollbackIfActive() {
    return rollbackIfActive(false);
  }

  /**
   * Rolls back the transaction if active. Must be called while holding {@code lock}.
   * <p>
   * The transaction owes work whichever way it ends: the refresh of the continuous aggregates over the TIMESERIES types the session
   * wrote to, whose samples a rollback leaves stored (#7410, #10687). The worker that runs a request of the session carries the
   * transaction and runs that work as it rolls back (issue #12805). Every other thread that ends the session - the idle sweep,
   * {@code terminate transaction}, a user change, the server stopping - used to drop it, and the aggregate disagreed with its
   * defining query until a later write of its source (issue #13430): it takes the work from the rollback and hands it to
   * {@link HttpSessionManager#runOwedWork}.
   *
   * @param atShutdown the server is stopping: work handed over runs on the calling thread
   */
  private boolean rollbackIfActive(final boolean atShutdown) {
    try {
      if (transaction != null && transaction.isActive()) {
        if (Thread.currentThread().equals(carrier))
          transaction.rollback();
        else {
          final Runnable owed = transaction.rollbackTakingOwedCallbacks();
          if (owed != null)
            manager.runOwedWork(transaction.getDatabase(), owed, atShutdown);
        }
        return true;
      }
    } catch (Exception e) {
      // THE SESSION IS ENDING: NOTHING MORE CAN BE DONE HERE, BUT A ROLLBACK THAT FAILED HANDED NO OWED WORK OVER EITHER (issue #13430)
      LogManager.instance().log(this, Level.FINE, "Session %s could not roll back its transaction", e, id);
    }
    return false;
  }

  public HttpSession execute(final ServerSecurityUser user, final Callable callback) throws Exception {
    return execute(user, callback, true);
  }

  /**
   * {@link #execute(ServerSecurityUser, Callable)} with control over what a failure does to the session's
   * transaction (issue #7734).
   * <p>
   * {@code rollbackOnFailure} is true for every request that runs INSIDE the caller's transaction, which is what
   * the single-argument form means and what it has always done: the command failed part way, so the transaction
   * it was running in cannot be trusted and is rolled back before the exception leaves.
   * <p>
   * It is false for a route that must not destroy the transaction when it fails. That is a different question from
   * whether the route runs in it, which the five-argument form's {@code joinsTransaction} answers (issue #9312): the
   * /ws insert session passes false here and still writes into the caller's transaction. It is also false for a route
   * whose documented contract is that it does not participate in that transaction at all
   * - the three {@code /api/v1/ts} routes since issue #7402, which resolve the session for its lock, principal
   * and idle clock but write through {@code TimeSeriesShard.appendSamples}' own nested begin/commit or read
   * without touching it. For those the rollback was pure collateral damage: a 400 from a body the line-protocol
   * parser refused before a single byte reached the engine, or a 413 from a read answering "too many rows",
   * destroyed a transaction the client had opened with {@code /begin} and still believed it owned - and left the
   * session registered, so its later {@code /commit} reported nothing lost.
   * <p>
   * The session lock, the registration re-validation and the idle-clock refresh are identical either way. Only
   * the {@code catch} arm differs, so a handler that declares itself independent cannot accidentally get a
   * WEAKER lock or a stale {@code lastUpdate} out of the choice.
   */
  public HttpSession execute(final ServerSecurityUser user, final Callable callback, final boolean rollbackOnFailure)
      throws Exception {
    return execute(user, callback, rollbackOnFailure, false);
  }

  public HttpSession execute(final ServerSecurityUser user, final Callable callback, final boolean rollbackOnFailure,
      final boolean endsSession) throws Exception {
    return execute(user, callback, rollbackOnFailure, endsSession, rollbackOnFailure);
  }

  /** True when a failed command rolled the transaction back (issue #9006). */
  public boolean isRolledBackByFailure() {
    return rolledBackByFailure;
  }

  /**
   * @param endsSession true for the routes that end the session (/commit, /rollback): they run even when a failed command already
   *                    rolled the transaction back, every other one is refused (issue #9006)
   * @param joinsTransaction true when the callback writes into the session's transaction, whatever it wants done with that
   *                    transaction on failure: such a request is refused once a failed command rolled the transaction back, because
   *                    the work would otherwise autocommit into the gap (issue #9312). Independent of {@code rollbackOnFailure}
   */
  public HttpSession execute(final ServerSecurityUser user, final Callable callback, final boolean rollbackOnFailure,
      final boolean endsSession, final boolean joinsTransaction) throws Exception {
    if (!this.user.equals(user))
      throw new SecurityException("Cannot use the requested transaction because in use by a different user");

    lastUpdate = System.currentTimeMillis();

    if (lock.tryLock(DEFAULT_TIMEOUT, TimeUnit.MILLISECONDS)) {
      // A REQUEST THAT RUNS INSIDE ANOTHER ONE OF THE SAME WORKER (THE LOCK IS REENTRANT) LEAVES THE OUTER ONE CARRYING THE TRANSACTION
      final Thread outerCarrier = carrier;
      try {
        // RE-VALIDATE UNDER THE LOCK: THE IDLE-TIMEOUT SWEEP (OR A commit/rollback/close) COULD HAVE ROLLED BACK
        // AND REMOVED THIS SESSION IN THE GAP BETWEEN THE MANAGER LOOKUP AND ACQUIRING THIS LOCK. RUNNING THE
        // CALLBACK NOW WOULD OPERATE ON A ROLLED-BACK TRANSACTION AND LEAK A FRESH ONE (NOTHING WOULD EVER
        // COMMIT/ROLL IT BACK, SINCE THE SESSION IS ALREADY UNTRACKED). THE SAME HOLDS FOR A REQUEST THAT WAITED ON ANOTHER ONE ENDING
        // THE SESSION, SUCH AS A RETRIED /commit WAITING ON THE FIRST: THE ROUTE DECIDES WHAT TO ANSWER (issue #10171)
        if (!manager.isSessionRegistered(id))
          // A route that ends the session can still have an answer for it (a retried /commit of a session that committed, issue #10171)
          throw new HttpSessionEndedException(id);

        if (rolledBackByFailure && joinsTransaction && !endsSession)
          throw new HttpSessionException("Remote transaction '" + id
              + "' was rolled back after a failed command and cannot run anything more. Send /rollback to end the session");

        LogManager.instance().log(this, Level.FINE, "Executing session %s for user %s", id, user.getName());
        // THIS WORKER CARRIES THE SESSION'S TRANSACTION UNTIL IT LETS GO OF THE LOCK: A ROLLBACK IT RUNS (THE /rollback ROUTE, A FAILED
        // COMMAND) RUNS THE WORK THE TRANSACTION OWES WHICHEVER WAY IT ENDS, REGISTERED BY THE WORKER OF AN EARLIER REQUEST (issue #12805)
        if (transaction != null)
          transaction.transferToCurrentThread();
        carrier = Thread.currentThread();
        callback.call();
        // A COMMIT OR ROLLBACK STATEMENT ENDED THE SESSION'S TRANSACTION (issue #14671): THE SESSION GOES ON IN A NEW ONE, AS AFTER A
        // BATCH BOUNDARY (#8062). WITHOUT IT EVERY LATER WRITE COMMITTED ON ITS OWN AND /rollback UNDID NOTHING
        // NOT FOR A SESSION THE COMMAND ITSELF ENDED (SESSION CLOSE, WHICH UNREGISTERS IT AND ROLLS IT BACK): NOTHING WOULD EVER END A
        // TRANSACTION BEGUN ON IT NOW
        if (!endsSession && !rolledBackByFailure && transaction != null && !transaction.isActive()
            && manager.isSessionRegistered(id))
          restartTransaction();
        // REFRESH WHILE STILL HOLDING THE LOCK: OTHERWISE THE IDLE-TIMEOUT SWEEP COULD tryLock() SUCCESSFULLY
        // IN THE GAP BETWEEN UNLOCK AND THIS ASSIGNMENT, SEE A STALE lastUpdate, AND ROLL BACK A TRANSACTION
        // WHOSE COMMAND JUST FINISHED
        lastUpdate = System.currentTimeMillis();
      } catch (final RequestRefusedBeforeExecutionException | HttpSessionEndedException e) {
        // A REQUEST REFUSED BEFORE ANYTHING REACHED THE ENGINE LEAVES THE TRANSACTION AS IT WAS: THERE IS NOTHING IN IT TO DISTRUST
        // (issue #9784). NOR IN A SESSION ANOTHER REQUEST ALREADY ENDED: ITS TRANSACTION IS THAT REQUEST'S BUSINESS (issue #10171)
        throw e;
      } catch (Exception e) {
        // ROLLBACK SERVER-SIDE TRANSACTION. CALL rollbackIfActive() DIRECTLY (NOT cancel()): THIS THREAD
        // ALREADY HOLDS `lock` HERE, AND ReentrantLock.lockInterruptibly() CHECKS Thread.interrupted() BEFORE
        // ITS REENTRANT FAST PATH - IF THIS THREAD'S INTERRUPT FLAG IS SET, cancel() WOULD THROW
        // InterruptedException AND SILENTLY SKIP THE ROLLBACK
        if (rollbackOnFailure) {
          final boolean wasActive = transaction != null && transaction.isActive();
          final boolean hadChanges = wasActive && transaction.hasChanges();
          final boolean rolledBack = rollbackIfActive();
          // A TRANSACTION THE ENGINE ALREADY ENDED BENEATH THE COMMAND TOOK ITS WORK WITH IT: NOTHING CAN BE SAID TO BE SAFE
          if (!wasActive || hadChanges)
            // WORK THE CLIENT WROTE BEFORE THE FAILURE IS GONE (OR ITS ROLLBACK FAILED): THE SESSION MUST NOT PRETEND OTHERWISE (issue #9006)
            rolledBackByFailure = true;
          else if (rolledBack && manager.isSessionRegistered(id))
            // NOTHING WAS LOST (A FAILED READ, AN ERROR BEFORE THE FIRST WRITE): THE SESSION GOES ON IN A FRESH TRANSACTION
            // INSTEAD OF FALLING BACK TO AUTOCOMMIT. NOT ONE THE COMMAND UNREGISTERED BEFORE IT FAILED: NOTHING WOULD END IT
            restartTransaction();
        }
        throw e;
      } finally {
        try {
          if (rollbackOnRelease) {
            // A bounded cancel gave up waiting for this request and removed the session: ending its transaction is this
            // request's job now, before anything else can take the lock (issue #9774)
            rollbackOnRelease = false;
            rollbackIfActive();
          }
        } finally {
          carrier = outerCarrier;
          lock.unlock();
        }
      }
    } else {
      throw new LockTimeoutException("Timeout on locking http session");
    }

    return this;
  }
}
