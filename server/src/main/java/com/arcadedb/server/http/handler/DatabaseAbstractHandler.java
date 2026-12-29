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

import com.arcadedb.ContextConfiguration;
import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseContext;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.DatabaseLinks;
import com.arcadedb.database.TransactionContext;
import com.arcadedb.exception.DatabaseIsClosedException;
import com.arcadedb.exception.LinkedRecordsNotSupportedException;
import com.arcadedb.exception.DatabaseIsReopeningException;
import com.arcadedb.exception.NeedRetryException;
import com.arcadedb.exception.TransactionException;
import com.arcadedb.log.LogManager;
import com.arcadedb.query.RunningQuery;
import com.arcadedb.query.sql.executor.QueryAdmissionGate;
import com.arcadedb.security.SecurityDatabaseUser;
import com.arcadedb.security.StoredCodeUser;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.ForwardedRequestIdContext;
import com.arcadedb.server.HAReadConsistency;
import com.arcadedb.server.HAReplicatedDatabase;
import com.arcadedb.server.UndeclaredLinkedRIDs;
import com.arcadedb.server.http.HttpServer;
import com.arcadedb.server.http.HttpSession;
import com.arcadedb.server.http.HttpSessionEndedException;
import com.arcadedb.server.http.HttpSessionException;
import com.arcadedb.server.http.HttpSessionManager;
import com.arcadedb.server.http.RetryLaterException;
import com.arcadedb.server.security.ServerSecurityUser;
import io.undertow.server.HttpServerExchange;
import io.undertow.util.HeaderMap;
import io.undertow.util.HeaderValues;
import io.undertow.util.HttpString;

import java.util.Deque;
import java.util.concurrent.atomic.AtomicReference;
import java.util.logging.Level;

public abstract class DatabaseAbstractHandler extends AbstractServerHttpHandler {
  private static final HttpString SESSION_ID_HEADER = new HttpString(HttpSessionManager.ARCADEDB_SESSION_ID);

  /** Sent by a client that reads the RIDs of linked databases, {@code #link:bucket:position} (issue #15819). */
  public static final String LINKED_RIDS_HEADER = "X-ArcadeDB-Linked-RIDs";

  /**
   * Response header naming a session id this server could not resolve, on a request that ran ANYWAY (issue
   * #7714). A client can tell "your transaction is gone, this answer was produced outside it" apart from "your
   * transaction answered this".
   * <p>
   * The value is the id the request sent, SANITIZED and bounded - see {@link #sanitizedSessionId}, which reduces
   * it to the characters a session id is made of and caps its length. For an id this server issued that is the
   * id verbatim; for anything else it is a bounded rendering of it, and a client comparing the two must expect
   * that (CodeRabbit on PR #7730).
   * <p>
   * The degrade itself is deliberate and is not changing: it is what keeps a read-after-commit and an idempotent
   * retry of {@code /commit} working, and refusing instead would turn a currently-succeeding retry into an error
   * for every client that does one. What it should not be is SILENT. Until now the only signal was the ABSENCE
   * of {@code arcadedb-session-id} in the response - inferable, but only by a client that knew to look for
   * something that is not there. This header is the positive statement, it is additive, and a client that ignores
   * it sees exactly what it saw before.
   *
   * @see #rejectsUnresolvableSession()
   */
  public static final String SESSION_EXPIRED = "arcadedb-session-expired";

  private static final HttpString SESSION_EXPIRED_HEADER = new HttpString(SESSION_EXPIRED);

  /**
   * Response header saying that the client-managed session transaction this request ran in published a COMMIT
   * while the request was executing, so part of the client's block is already durable (issue #8062).
   * <p>
   * A statement with an explicit batch boundary - {@code UPDATE/DELETE/MOVE VERTEX ... BATCH n} - calls
   * {@code commit(); begin();} in the MIDDLE of the session's transaction and re-begins straight afterwards, so
   * from the client's side the session looks exactly as it did going in. {@code RemoteDatabase.transaction()}'s
   * retry loop cannot see it from anything it holds: its entire view of the transaction is the session id, and
   * that does not change. Without this header it re-runs a block whose earlier half is already on disk and then
   * reports clean success - the defect issue #7916 fixed for the two EMBEDDED retry loops, which detect it
   * locally with {@link TransactionContext#isPartiallyCommitted(TransactionContext, long)}.
   * <p>
   * This header is that same predicate, evaluated on the server where the {@link TransactionContext} lives and
   * sent to the one loop that cannot evaluate it itself. It is emitted on a FAILING response as much as on a
   * successful one, because the guard is consulted exactly when something went wrong. It is additive: a client
   * that ignores it behaves as it did before, and an older server that never sends it leaves the client's guard
   * off, which is today's behaviour.
   * <p>
   * Only ever emitted with the value {@code "true"}; its ABSENCE is the negative.
   */
  public static final String SESSION_PARTIAL_COMMIT = "arcadedb-session-partial-commit";

  private static final HttpString SESSION_PARTIAL_COMMIT_HEADER = new HttpString(SESSION_PARTIAL_COMMIT);

  /**
   * Response header saying that this request ended the session it named, so a client has nothing left to release on
   * it (issue #8618). Sent by {@code /commit}, which ends its session whether the commit succeeded or failed: a client
   * that reads it on a failed commit skips the {@code /rollback} it would otherwise send to release a session the
   * server may still hold. It is additive: an older server never sends it, and a refusal issued before the handler ran
   * (the 503 of a node installing a snapshot) cannot, and the client releases the session as before.
   * <p>
   * Only ever emitted with the value {@code "true"}; its ABSENCE is the negative. Deliberately duplicated as
   * {@code RemoteDatabase.ARCADEDB_SESSION_CLOSED} in the {@code network} module.
   */
  public static final String SESSION_CLOSED = "arcadedb-session-closed";

  protected static final HttpString SESSION_CLOSED_HEADER = new HttpString(SESSION_CLOSED);

  /** A session id is a UUID, 36 characters. See {@link #sanitizedSessionId}. */
  private static final int MAX_ECHOED_SESSION_ID_LENGTH = 64;

  protected DatabaseAbstractHandler(final HttpServer httpServer) {
    super(httpServer);
  }

  /**
   * Whether {@code json}, part of an answer, must be refused: the client did not declare that it reads the RIDs of linked databases, and it
   * holds one. Asked after the command ran, which can be the one that created the first link. The rows for a client with typed values are
   * checked one by one before they become JSON, see {@link UndeclaredLinkedRIDs#checked}.
   */
  protected static boolean refusesLinkedRIDs(final Database database, final Object json) {
    return UndeclaredLinkedRIDs.isSet() && !UndeclaredLinkedRIDs.isTyped() && hasLinks(database) && DatabaseLinks.containsLinkedRID(json.toString());
  }

  private static boolean hasLinks(final Database database) {
    try {
      return DatabaseLinks.hasLinks(database);
    } catch (final DatabaseIsClosedException e) {
      // THIS COPY IS BEING REPLACED, AND THE ANSWER CAN BE THE ONE OF THE LEADER
      return true;
    }
  }

  /** Checks the answer inside the transaction of the request, so a refused command writes nothing. A streamed one checks each row. */
  private ExecutionResponse executeForClient(final HttpServerExchange exchange, final ServerSecurityUser user, final Database database,
      final JSONObject payload) throws Exception {
    final String declared = exchange.getRequestHeaders().getFirst(LINKED_RIDS_HEADER);
    if (database == null || "true".equalsIgnoreCase(declared))
      return execute(exchange, user, database, payload);
    if (UndeclaredLinkedRIDs.REFUSE_TYPED.equals(declared))
      return UndeclaredLinkedRIDs.callTyped(() -> execute(exchange, user, database, payload));

    // WHETHER THE DATABASE HAS LINKS OR NOT: THE COMMAND CAN CREATE THE FIRST ONE, AND A REPLICA MAY NOT HAVE APPLIED IT YET
    return UndeclaredLinkedRIDs.call(() -> {
      final ExecutionResponse response = execute(exchange, user, database, payload);
      if (response != null && response.getResponse() != null && refusesLinkedRIDs(database, response.getResponse()))
        throw LinkedRecordsNotSupportedException.undeclared(LINKED_RIDS_HEADER);
      return response;
    });
  }

  protected abstract ExecutionResponse execute(HttpServerExchange exchange, ServerSecurityUser user, Database database,
      JSONObject payload) throws Exception;

  @Override
  public ExecutionResponse execute(final HttpServerExchange exchange, final ServerSecurityUser user, final JSONObject payload)
      throws Exception {
    final DatabaseInternal database;
    HttpSession activeSession = null;
    boolean atomicTransaction = false;
    final int retries;

    DatabaseContext.DatabaseContextTL current;

    // Read BEFORE the database is resolved: a database resolved while the flag is false is the HA wrapped one, and one resolved while
    // it is true may be the plain instance, which a read that asks for more than EVENTUAL consistency must not be served from
    final boolean haWrapperPending = httpServer.getServer().isAwaitingHAWrapper();

    if (requiresDatabase()) {
      final Deque<String> databaseName = exchange.getQueryParameters().get("database");
      if (databaseName.isEmpty())
        return new ExecutionResponse(400, "{ \"error\" : \"Database parameter is null\"}");

      if (user != null && !user.canAccessToDatabase(databaseName.getFirst()))
        throw new SecurityException(
            "User '" + user.getName() + "' is not allowed to access database '" + databaseName.getFirst() + "'");

      // OPENED ON ITS FIRST REQUEST WHEN IT IS ON DISK BUT NOT OPEN (#10234), AS THE BINARY PROTOCOLS ALWAYS DID
      database = httpServer.getServer().getDatabaseForRequest(databaseName.getFirst());

      current = DatabaseContext.INSTANCE.getContextIfExists(database.getDatabasePath());
      if (current != null && !current.transactions.isEmpty() && current.transactions.getFirst().isActive()) {
        LogManager.instance().log(this, Level.WARNING, "Found a pending transaction from a previous operation. Rolling it back...");
        cleanTL(database, current);
      }

      // EVERYTHING BETWEEN BINDING THE REQUEST TO THIS POOLED WORKER THREAD AND THE TRY BLOCK BELOW THAT ALWAYS UNBINDS IT RUNS HERE:
      // A REQUEST REFUSED ON ANY VALUE OF ITS BODY LEAVES NOTHING OF ITSELF ON THE THREAD FOR THE NEXT ONE TO FIND
      try {
        activeSession = setTransactionInThreadLocal(exchange, database, user);
        if (activeSession == null)
          // A transaction control of its own acts on this request's transaction alone: refused before anything runs (issue #12202)
          refuseOutsideSession(database, payload);

        // #8062: the session's transaction is the object a BATCH boundary commits and re-begins under this
        // request, and its commit counter is the only witness that it happened - LocalDatabase.begin() reuses the
        // same context object for the next transaction and the counter is never reset. Sampled here, before a
        // single byte of the body runs, and compared when the response is committed. A response-commit listener
        // rather than the finally block below, so the answer is read at the last possible moment and the header
        // still lands on a response the handler wrote itself (the NDJSON streaming encoding of issue #7306),
        // exactly as the read-your-writes bookmark does.
        //
        // That costs one captured lambda per SESSION-BOUND request - deliberately, and it is the reason the
        // registration sits behind the activeSession null check rather than inside the listener: a request with
        // no session (the overwhelming majority, every auto-commit command and every read) allocates nothing and
        // pays one reference comparison. For a request that does have one, the allocation buys a verdict that
        // survives a handler writing its own response, which the finally block cannot give: the alternative is a
        // signal that is simply missing whenever the response was streamed. A session-bound request has already
        // parsed a JSON body and will build a JSON response, so this is not the allocation that decides its cost
        // (code review on PR #8138).
        if (activeSession != null && reportsSessionPartialCommit()) {
          final TransactionContext sessionTxAtStart = activeSession.transaction;
          final long sessionCommitCountAtStart = sessionTxAtStart != null ? sessionTxAtStart.getCommitCount() : 0;
          exchange.addResponseCommitListener(ex -> {
            if (TransactionContext.isPartiallyCommitted(sessionTxAtStart, sessionCommitCountAtStart))
              ex.getResponseHeaders().put(SESSION_PARTIAL_COMMIT_HEADER, "true");
          });
        }

        current = DatabaseContext.INSTANCE.getContextIfExists(database.getDatabasePath());
        if (current == null)
          // INITIALIZE THE DATABASE CONTEXT
          current = DatabaseContext.INSTANCE.init(database);

        final SecurityDatabaseUser currentUser = current.getCurrentUser();
        if (currentUser == null || !currentUser.equals(user.getDatabaseUser(database)))
          current.setCurrentUser(user != null ? user.getDatabaseUser(database) : null);
        if (exchange.getAttachment(FORWARDED_STORED_CODE) != null)
          current.setCurrentUser(StoredCodeUser.of(current.getCurrentUser()));

        // A session request attaches its QuerySession in setTransactionInThreadLocal above. A non-session
        // request must never inherit a stale session from a thread-context reused on this pooled thread,
        // which would leak another user's SESSION SET parameters into this request.
        if (activeSession == null)
          current.setQuerySession(null);

        // Warn if autoCommit parameter conflicts with session
        if (activeSession != null && payload != null && payload.has("autoCommit")) {
          final boolean explicitAutoCommit = payload.getBoolean("autoCommit");
          if (explicitAutoCommit) {
            LogManager.instance().log(this, Level.WARNING,
                "autoCommit parameter 'true' ignored: session transaction is already active (session ID: %s)",
                activeSession.id);
          }
        }

        final Boolean explicitAutoCommit = extractAutoCommitParameter(payload);
        atomicTransaction = determineAtomicTransaction(explicitAutoCommit, activeSession);
        // THE WRAPPER IS OPENED ON THE CALLER'S BEHALF, SO A COMMAND THAT COMMITS ITS OWN BATCHES GOES WITHOUT IT UNLESS THE CALLER
        // ASKED FOR IT: INSIDE IT A WHOLE IMPORT WAS ONE TRANSACTION HELD IN MEMORY TO THE END (ISSUE #11728)
        if (atomicTransaction && explicitAutoCommit == null && managesItsOwnTransactions(database, payload))
          atomicTransaction = false;

        retries = resolveRetries(payload, database.getConfiguration());
      } catch (final Throwable failure) {
        releaseThreadContext(database, activeSession);
        throw failure;
      }

    } else {
      database = null;
      retries = resolveRetries(payload, httpServer.getServer().getConfiguration());
    }

    // Resolve HA database for read consistency (may be wrapped inside ServerDatabase).
    final HAReplicatedDatabase haDbForRead = resolveHAReplicatedDatabase(database);

    // A handler that writes the response itself - the NDJSON streaming query encoding of issue #7306 - has
    // already closed the output stream by the time the emitCommitIndexBookmark call below runs, so that call
    // lands on a header map nothing will serialize again and the bookmark is silently dropped (issue #7351).
    // Registered here rather than inside the streaming path, so it holds for any response however written and
    // for whatever streams next. It defers to the eager call below wherever that one got there first, which is
    // every buffered response.
    emitCommitIndexBookmarkOnResponseCommit(exchange, haDbForRead);

    final AtomicReference<ExecutionResponse> response = new AtomicReference<>();
    QueryAdmissionGate.Ticket admission = null;
    RunningQuery runningQuery = null;
    HttpClientDisconnectWatch disconnectWatch = null;
    boolean keepsTheLeadersAnswer = false;
    try {
      // A write forwarded to the leader leaves its answer here (ForwardedRequestIdContext), for the catch below. Only an HA
      // request outside a session forwards: a session's statements run on this node. And only a route whose body is one command: the
      // leader's answer to the write it forwarded is the answer to that command, and to nothing else a request could ask for
      keepsTheLeadersAnswer = haDbForRead != null && activeSession == null && commandForwardIsWholeRequest();
      if (keepsTheLeadersAnswer)
        ForwardedRequestIdContext.armCommittedWriteAnswer();
      // A server that is configured for HA but whose HA plugin has not wrapped the databases yet serves them as plain instances, from
      // what the crash recovery left on disk and before the Raft log was replayed over it: a read that needs the Raft log to be
      // answered correctly (LINEARIZABLE, or READ_YOUR_WRITES with a bookmark) would be answered from a copy that misses acknowledged
      // writes. The configuration is read only inside the window, so a request outside it pays two volatile reads. The refusal is a
      // RetryLaterException, like the ReadIndex one of the Raft layer: the 503 asks the client to wait a second instead of retrying at
      // once, because the window lasts until the HA plugin has started Raft
      if (database != null && haDbForRead == null && haWrapperPending
          && asksForAConsistentRead(exchange.getRequestHeaders(), httpServer.getServer().getConfiguration()))
        throw new RetryLaterException(HAReadConsistency.STARTING_REFUSAL, HAReadConsistency.STARTING_RETRY_AFTER_SECONDS);
      // Set read consistency context for HA follower reads.
      // Must be inside the try block so the finally always clears the ThreadLocal.
      if (haDbForRead != null) {
        final HeaderMap requestHeaders = exchange.getRequestHeaders();
        final HeaderValues bookmarkHeader = readBookmarkHeader(requestHeaders);

        final Database.READ_CONSISTENCY consistency = requestedReadConsistency(requestHeaders, httpServer.getServer().getConfiguration());

        final long bookmarkIndex;
        try {
          bookmarkIndex = parseReadBookmark(bookmarkHeader != null && !bookmarkHeader.isEmpty() ? bookmarkHeader.getFirst() : null);
        } catch (final IllegalArgumentException e) {
          // Malformed client-supplied bookmark header: surface as HTTP 400 instead of a 500. The raw value is
          // not echoed back to avoid reflecting hostile input.
          return new ExecutionResponse(400, "{ \"error\" : \"Invalid read-consistency bookmark header\" }");
        }

        // A value that names no level sets no context: the read is served as EVENTUAL
        if (consistency != null)
          haDbForRead.setReadConsistencyContext(consistency, bookmarkIndex);
      }
      boolean finalAtomicTransaction = atomicTransaction;
      // A label that cannot be one was refused with the request envelope, before the request could take a slot it would
      // only give back (issues #9680, #9775)
      admission = admit(exchange);
      // Once admitted, so a statement waiting for its slot is not listed as running, and a terminate never races a
      // request that has not started yet (issue #9680)
      if (registersRunningQuery())
        runningQuery = registerRunningQuery(exchange, user, database != null ? database.getName() : null,
            activeSession != null ? activeSession.id : null, activeSession != null ? activeSession.getTag() : null);
      if (runningQuery != null && httpServer.getServer().getConfiguration()
          .getValueAsBoolean(GlobalConfiguration.SERVER_HTTP_TERMINATE_ON_CLIENT_DISCONNECT))
        // A client that goes away while the statement runs terminates it: nobody is left to read the answer (issue #9689)
        disconnectWatch = HttpClientDisconnectWatch.arm(exchange, runningQuery);
      if (activeSession != null) {
        // EXECUTE THE CODE LOCKING THE CURRENT SESSION. THIS AVOIDS USING THE SAME SESSION FROM MULTIPLE THREADS AT THE SAME TIME
        try {
          activeSession.execute(user, () -> {
            if (finalAtomicTransaction)
              executeInTransaction(exchange, user, database, payload, response, retries);
            else
              response.set(executeForClient(exchange, user, database, payload));
            return null;
          }, rollsBackSessionTransactionOnFailure(), endsSession(), participatesInSessionTransaction());
        } catch (final HttpSessionEndedException e) {
          // THE SESSION WAS ENDED WHILE THIS REQUEST WAITED FOR ITS LOCK: NOTHING RAN, AND THE ROUTE DECIDES THE ANSWER (issue #10171)
          final ExecutionResponse answer = answerForEndedSession(exchange, user, e.getSessionId());
          if (answer == null)
            throw e;
          response.set(answer);
        }
      } else {
        if (finalAtomicTransaction)
          executeInTransaction(exchange, user, database, payload, response, retries);
        else
          response.set(executeForClient(exchange, user, database, payload));
      }

      if (database != null && atomicTransaction && database.isTransactionActive())
        // STARTED ATOMIC TRANSACTION, COMMIT
        database.commit();

      // Emit bookmark header for read-your-writes consistency
      emitCommitIndexBookmark(exchange, haDbForRead);

    } catch (final RuntimeException failure) {
      // A write this request forwarded to the leader is durable there: a refusal the client is told to retry, raised by what this
      // node does afterwards (its copy of the database replaced by an HA resync under the request, a commit gate refusing the empty
      // transaction around the forward), must not be answered as one, because the retry would run the write a second time. Any
      // other failure (a security or serialization error, a timeout, a cancel) is not a statement about the write and is raised.
      // The error mapping decides what is a refusal to retry, so a failure it answers otherwise keeps its answer
      if (!keepsTheLeadersAnswer || !isRetryableRefusal(failure) || !answerWithTheLeadersAnswer(response, failure))
        throw failure;
    } finally {
      // Whatever way the request ends, a pooled worker thread keeps no answer of this request (handleRequest clears the rest)
      if (keepsTheLeadersAnswer)
        ForwardedRequestIdContext.disarmCommittedWriteAnswer();
      try {
        if (haDbForRead != null) {
          // A request that left the try through an exception skipped the emit above and is answered after this block, by
          // handleRequest's error mapping: the response-commit listener would then read the bookmark with the writes this
          // request forwarded to the leader already cleared below (issue #11740), so it is set here, while they are known
          if (!exchange.isResponseStarted())
            emitCommitIndexBookmarkIfAbsent(exchange, haDbForRead);
          // Clear read consistency context
          haDbForRead.clearReadConsistencyContext();
        }

        if (activeSession != null)
          // DETACH CURRENT CONTEXT/TRANSACTIONS FROM CURRENT THREAD
          DatabaseContext.INSTANCE.removeContext(database.getDatabasePath());
        else if (database != null) {
          try {
            if (!atomicTransaction)
              // NO TRANSACTION, ROLLBACK TO MAKE SURE ANY PENDING OPERATION IS REMOVED
              database.rollbackAllNested();
          } finally {
            // DO NOT CLEAN THE CURRENT SESSION BECAUSE IT COULD HAVE AN OPEN TX
            cleanTL(database, null);
          }
        }
      } finally {
        try {
          // LAST: THE SLOT COVERS THE WHOLE REQUEST, ITS COMMIT AND ITS CLEANUP INCLUDED
          if (admission != null)
            admission.close();
        } finally {
          // AFTER EVERYTHING ELSE: THE ENTRY LEAVING THE LIST IS THE PROOF THE WORK IS OVER (issue #9680)
          if (runningQuery != null)
            endRunningQuery(exchange, runningQuery, activeSession, disconnectWatch);
        }
      }
    }

    return response.get();
  }

  /**
   * Whether a failure is one the client is told to retry: the error mapping ({@link #classifyError}) answers it 503 because of a
   * {@link NeedRetryException} or a {@link DatabaseIsReopeningException}. Asked of the mapping itself rather than of the cause chain,
   * so the two cannot disagree: an engine wrapper around the refusal (a transaction or command failure) is looked through exactly as
   * the mapping looks through it, and a failure the mapping answers otherwise (a security refusal wrapping a retryable one is a 403)
   * is not turned into a success.
   */
  boolean isRetryableRefusal(final Throwable failure) {
    final ErrorClassification classification = classifyError(failure);
    if (classification.status() == 503
        && (classification.reported() instanceof NeedRetryException || classification.reported() instanceof DatabaseIsReopeningException))
      return true;

    // A forwarded write counts as a commit of the block, so the retry loop around the request reports a refusal raised after it
    // as not retryable, with the refusal suppressed (TransactionContext.notReplayable, issue #13251). That is the refusal this
    // method is asked about, and the leader's answer still stands for the request
    if (failure instanceof TransactionException && failure.getCause() == null)
      for (final Throwable suppressed : failure.getSuppressed())
        if (suppressed instanceof NeedRetryException && isRetryableRefusal(suppressed))
          return true;
    return false;
  }

  /**
   * Settles a request that failed with a retryable refusal ({@link #isRetryableRefusal}) after the leader answered the write it
   * forwarded: the answer of the request becomes the leader's own, unless the handler had rendered one already. Such a refusal can
   * only be of what this node does with a write the leader has committed, so it says nothing about the write, and the 503 it maps to
   * invites the replay that applies it twice.
   * <p>
   * Only when the leader's answer can stand for the whole request ({@link ForwardedRequestIdContext#takeCommittedWriteAnswer()}):
   * one write forwarded, no forward that failed after it, no command executed on this node. The body is the leader's rendering of
   * the forwarded statement, which is the client's own only when that forward was the client's whole request with its key relayed.
   * Package-private for direct unit testing.
   *
   * @return true when the request has an answer now, false when the failure has to be raised as it is
   */
  static boolean answerWithTheLeadersAnswer(final AtomicReference<ExecutionResponse> response, final RuntimeException failure) {
    final String leaderAnswer = ForwardedRequestIdContext.takeCommittedWriteAnswer();
    if (leaderAnswer == null)
      return false;
    LogManager.instance().log(DatabaseAbstractHandler.class, Level.WARNING,
        "Request failed with %s (%s) after the leader committed the write it forwarded: answering with the leader's answer",
        failure.getClass().getSimpleName(), failure.getMessage());
    if (response.get() == null)
      response.set(new ExecutionResponse(200, leaderAnswer));
    return true;
  }

  /**
   * Whether the requests of this handler are listed by {@code list queries} and can be terminated (issue #9680). The
   * same requests the admission gate holds back, since both mean "a request that does work": session management and
   * probes are neither.
   */
  protected boolean registersRunningQuery() {
    return goesThroughAdmissionGate();
  }

  /**
   * Closes the registry entry of the request. A request terminated while it ran in a transaction session also ends the
   * session, rolling back its transaction, before the entry goes (issue #9680) - when the route is one whose failure
   * rolls that transaction back ({@link #rollsBackSessionTransactionOnFailure()}).
   * <p>
   * The session goes because a client that stops a statement wants none of it to stand, and in a session the
   * statement's writes are the session's: they would otherwise survive a statement that ended before it reached a check,
   * to be published by the next {@code /commit}. Ending the session makes the answer the same whenever the termination
   * landed, and a later {@code /commit} is told the session is gone instead of committing what is left of it.
   * <p>
   * A route that cannot leave anything half applied in the caller's transaction - a read, or a {@code /ts}, vector or
   * observability route that stands outside it - has nothing of its own in the session to undo, so a terminate ends the
   * statement and leaves the transaction alone, exactly as a failure of the same route does (issue #9798). The question is
   * the route's, asked once: a terminate is a failure of the statement, and the two paths that can end the caller's
   * transaction must agree. It matters most for the client-disconnect watch, which terminates a statement whenever a
   * connection closes: an HTTP client's read timeout on a long read must not roll back the writes the client made in its
   * {@code /begin} transaction, which it reaches again from any connection.
   */
  private void endRunningQuery(final HttpServerExchange exchange, final RunningQuery runningQuery,
      final HttpSession activeSession, final HttpClientDisconnectWatch disconnectWatch) {
    try {
      // First: the connection is Undertow's again, and a client going away from here on no longer reaches the statement
      if (disconnectWatch != null)
        disconnectWatch.disarm();
      if (activeSession != null && runningQuery.isTerminated() && rollsBackSessionTransactionOnFailure()
          && httpServer.getSessionManager().removeSession(activeSession.id) != null) {
        activeSession.cancel();
        runningQuery.setRolledBack();
        if (!exchange.isResponseStarted())
          exchange.getResponseHeaders().put(SESSION_CLOSED_HEADER, "true");
      }
    } finally {
      runningQuery.close();
    }
  }

  /**
   * Runs {@link #execute(HttpServerExchange, ServerSecurityUser, Database, JSONObject)} inside the auto-commit
   * transaction, retrying it up to {@code retries} times.
   * <p>
   * A {@link RuntimeException} is rethrown <b>unchanged</b>. Wrapping it - which this block used to do for every
   * exception alike - broke the two contracts the wrapper itself depends on (issue #6201):
   * <ul>
   * <li>{@code LocalDatabase.transaction(...)} decides what to retry by type
   * ({@code catch (NeedRetryException | DuplicatedKeyException)}). A conflict raised while {@code execute()} runs -
   * a {@code save()} losing an MVCC race, an index update hitting a concurrent key - arrived there already wrapped,
   * matched neither arm and propagated on the first attempt, so {@code retries} had no effect on anything but a
   * conflict detected by the wrapper's own {@code commit()}.</li>
   * <li>The HTTP error mapping in {@link AbstractServerHttpHandler} keys on the exception type, so a retryable
   * conflict was answered as an opaque 500 "Error on transaction commit" rather than the documented 503, and a
   * client whose retry policy keys on 503 gave up on a write that would have succeeded on retry.</li>
   * </ul>
   * Only a CHECKED exception still needs the wrapper, because {@code TransactionScope.execute()} declares none;
   * every ArcadeDB exception is unchecked and therefore reaches both dispatchers as itself.
   * <p>
   * Package-private for direct unit testing.
   */
  void executeInTransaction(final HttpServerExchange exchange, final ServerSecurityUser user,
      final DatabaseInternal database, final JSONObject payload, final AtomicReference<ExecutionResponse> response,
      final int retries) {
    database.transaction(() -> {
      // Opened by this server around one request: an implicit transaction, where CALL { ... } IN TRANSACTIONS runs (issue #11588)
      database.getTransaction().setImplicit(true);
      // Each attempt forwards to the leader under the same request ids as the first, so a retried write is
      // deduplicated there against the attempt that may already have applied it (issue #8323).
      ForwardedRequestIdContext.restartOrdinals();
      try {
        response.set(executeForClient(exchange, user, database, payload));
      } catch (final RuntimeException e) {
        throw e;
      } catch (final Exception e) {
        throw new TransactionException("Error on executing command", e);
      }
    }, false, retries);
  }

  /**
   * How many attempts an auto-committed request gets: the {@code retries} field of the payload when the client
   * asked for a specific number, {@link GlobalConfiguration#TX_RETRIES} otherwise.
   * <p>
   * The default used to be a hard-coded 1, which meant nothing retried unless the client asked for retries it had
   * no reason to know existed. That was invisible until #6201: the auto-commit wrapper converted every exception
   * into a {@code TransactionException}, so {@code LocalDatabase.transaction}'s
   * {@code catch (NeedRetryException | DuplicatedKeyException)} never matched anything raised while the command
   * ran and the value was dead. It is live now, so an MVCC conflict that a second attempt would have committed is
   * answered 503 on the first.
   * <p>
   * Following {@code TX_RETRIES} is what makes the HTTP entry point behave like every other one - the embedded
   * {@code Database.transaction(txBlock)} and {@code RemoteDatabase} both take their attempt count from it - and
   * it is a knob an operator can already turn per database, including down to 1. Re-running a command that is not
   * idempotent is safe here for the reason it is safe there: the engine retries only after rolling the
   * transaction back, so the retried attempt starts from committed state and nothing the failed one wrote
   * survives to be duplicated. Only the two conflict families are retried at all; every other failure propagates
   * on the first attempt.
   * <p>
   * Package-private for direct unit testing.
   */
  static int resolveRetries(final JSONObject payload, final ContextConfiguration configuration) {
    if (payload != null && !payload.isNull("retries"))
      return payload.getInt("retries");
    return configuration.getValueAsInteger(GlobalConfiguration.TX_RETRIES);
  }

  /**
   * Parses a client-supplied HA read-consistency bookmark header (X-ArcadeDB-Read-After or the legacy
   * X-ArcadeDB-Commit-Index). Returns {@code -1} when the header is absent/blank, and throws
   * {@link IllegalArgumentException} on a non-numeric value so the caller can answer HTTP 400 rather than
   * letting a raw {@link NumberFormatException} bubble up to a 500. Package-private for direct unit testing.
   */
  static long parseReadBookmark(final String raw) {
    if (raw == null || raw.isBlank())
      return -1;
    try {
      return Long.parseLong(raw.trim());
    } catch (final NumberFormatException e) {
      throw new IllegalArgumentException("Invalid read-consistency bookmark header value");
    }
  }

  /**
   * The read-consistency bookmark header of a request: X-ArcadeDB-Read-After, the canonical request-side header (since v26.4.1), else
   * X-ArcadeDB-Commit-Index, accepted only as a legacy fallback because it is the response echo header. Null or empty when the request
   * carries none. Package-private for direct unit testing.
   */
  static HeaderValues readBookmarkHeader(final HeaderMap headers) {
    final HeaderValues readAfter = headers.get("X-ArcadeDB-Read-After");
    if (readAfter != null && !readAfter.isEmpty())
      return readAfter;
    return headers.get("X-ArcadeDB-Commit-Index");
  }

  /**
   * The read consistency a request asks for: its X-ArcadeDB-Read-Consistency header, else the default of the server
   * ({@code arcadedb.ha.readConsistency}). Null when the value names no level: no read-consistency context is set for it, so it is
   * served as EVENTUAL. The one definition of the level, shared by the HA branch of {@link #execute} and by the gate that refuses a
   * read while the databases are not wrapped yet, so the two cannot disagree. Package-private for direct unit testing.
   * <p>
   * This method only reads the header: the default and the reason it comes from the configuration of the server, never from the
   * one of the database, are {@link HAReadConsistency#serverDefault}, which gRPC reads too (issue #14725). The default is read only
   * when the request carries no header, so a request that names its level pays no lookup.
   */
  static Database.READ_CONSISTENCY requestedReadConsistency(final HeaderMap headers, final ContextConfiguration serverConfiguration) {
    final HeaderValues header = headers.get("X-ArcadeDB-Read-Consistency");
    return header != null && !header.isEmpty() ? HAReadConsistency.levelOf(header.getFirst())
        : HAReadConsistency.serverDefault(serverConfiguration);
  }

  /**
   * Whether the request needs the Raft log to be answered correctly, which a database that is not wrapped by the HA plugin cannot do:
   * its effective consistency (see {@link #requestedReadConsistency}) is LINEARIZABLE, or READ_YOUR_WRITES with a bookmark to wait
   * for. The rule itself is {@link HAReadConsistency#needsTheRaftLog}, the one gRPC decides on too (issue #14725): this method only
   * reads the two headers it is asked about. Package-private for direct unit testing.
   */
  static boolean asksForAConsistentRead(final HeaderMap headers, final ContextConfiguration serverConfiguration) {
    final HeaderValues bookmark = readBookmarkHeader(headers);
    return HAReadConsistency.needsTheRaftLog(requestedReadConsistency(headers, serverConfiguration),
        bookmark != null && !bookmark.isEmpty() && !bookmark.getFirst().isBlank());
  }

  /**
   * Unbinds from this pooled worker thread what a request bound to it before it reached the try block of {@link #execute} that
   * always does so. The transaction of a session belongs to the session, so it is only detached from the thread, exactly as when the
   * request ends normally; a request outside a session leaves no transaction behind. Never throws: the failure of the request is
   * the one the caller raises.
   */
  private void releaseThreadContext(final DatabaseInternal database, final HttpSession activeSession) {
    try {
      if (activeSession != null)
        DatabaseContext.INSTANCE.removeContext(database.getDatabasePath());
      else
        cleanTL(database, null);
    } catch (final RuntimeException e) {
      LogManager.instance().log(this, Level.WARNING, "Error on releasing the context of the thread after a refused request", e);
    }
  }

  /**
   * Whether this request names a session at all - the one question a {@link #mustExecuteOnWorkerThread(HttpServerExchange)}
   * override needs in order to keep answering a session-less request on the IO thread while dispatching a
   * session-scoped one to a worker.
   * <p>
   * It has to be asked, because a session-scoped request runs inside {@code HttpSession.execute}, which blocks
   * on the session lock for up to five seconds. An Undertow IO thread serves many connections, so that wait is
   * not paid by the caller that queued behind its own session: it is paid by every unrelated connection
   * multiplexed onto the same thread. Introduced with {@code GET /api/v1/ts/{database}/latest} in issue #7402
   * and shared from here since issue #7681, which put eight more IO-thread handlers on this base class.
   * <p>
   * Only tests the header's presence, which is deliberately the SAME test {@link #setTransactionInThreadLocal}
   * and {@link #removeSession} make on the same header - all three read it as
   * {@code sessionId != null && !sessionId.isEmpty()}, where {@code isEmpty()} asks whether the header carries
   * any value at all, not whether that value is blank. Keeping them identical is the point: this method decides
   * which THREAD the request is answered on and that one decides what the id RESOLVES to, so tightening one
   * without the other would answer a request on the IO thread and then block it on the session lock anyway, or
   * dispatch one that was never going to touch a session. A value that turns out not to resolve has by then
   * cost a dispatch, which is the cheap half of the trade (code review on PR #7723).
   */
  protected boolean carriesSessionId(final HttpServerExchange exchange) {
    final HeaderValues sessionId = exchange.getRequestHeaders().get(SESSION_ID_HEADER);
    return sessionId != null && !sessionId.isEmpty();
  }

  /**
   * Whether a failure raised by this handler must roll back the session's transaction (issue #7734).
   * <p>
   * True for every handler that runs INSIDE the caller's transaction, which is the default and what
   * {@code HttpSession.execute} has always done: the command failed part way, so what it was running in cannot
   * be trusted.
   * <p>
   * False for a route whose documented contract is that it does not participate in that transaction - the three
   * {@code /api/v1/ts} routes, which resolve the session for its LOCK, PRINCIPAL and IDLE CLOCK (issue #7402)
   * but write through {@code TimeSeriesShard.appendSamples}' own nested begin/commit, or read without touching
   * it. Before #7402 those routes extended {@link AbstractServerHttpHandler} and never resolved a session at
   * all, so nothing they did could reach a client's transaction; moving them onto this class put them inside
   * {@code HttpSession.execute}'s rollback arm, where a 400 from a malformed line-protocol body - refused before
   * one byte reached the engine - and a 413 from a read answering "too many rows" both destroyed a transaction
   * the client opened with {@code /begin} and still believed it owned, leaving the session registered so its
   * later {@code /commit} reported nothing lost.
   * <p>
   * This is deliberately a property of the HANDLER rather than of the individual failure. The two sharp cases
   * are pure client input, but the contract the routes publish is not "these two errors are harmless": it is
   * that the samples are durable before the caller commits anything and the reads detach from the session. A
   * per-exception rule would have to be re-derived every time one of those routes grew a new failure mode.
   *
   * @see PostTimeSeriesWriteHandler
   */
  protected boolean participatesInSessionTransaction() {
    return true;
  }

  /**
   * Whether a failure raised by this handler rolls the session's transaction back (issue #9784).
   * <p>
   * A different question from {@link #participatesInSessionTransaction()}, which says whether the request RUNS INSIDE the
   * caller's transaction and is therefore refused once a failed command has rolled it back (issue #9312). The two used to be
   * one flag, which is right for a command and for the routes that stand outside the transaction altogether, and wrong for a
   * route that runs inside it but provably writes nothing: its failure leaves nothing half applied, so rolling back destroys
   * work the client wrote before it, for no benefit. {@code GET} and {@code POST /api/v1/query} are those routes. They keep
   * joining the transaction - a query must see the writes the caller made in it - and stop destroying it when they fail.
   * <p>
   * Defaults to {@link #participatesInSessionTransaction()}, which is what every handler did before the split.
   *
   * @see GetQueryHandler
   * @see PostQueryHandler
   */
  protected boolean rollsBackSessionTransactionOnFailure() {
    return participatesInSessionTransaction();
  }

  /**
   * Waits until the query admission gate (issue #9518) lets the request start: in arrival order, when a slot is free and
   * the running queries leave enough of the heap budget. The caller holds the ticket until the request is done - its
   * auto-commit and its cleanup included - so the next request starts only once this one has given back the heap its
   * buffers reserved. Null when the handler does not go through the gate.
   * <p>
   * Taken BEFORE the session lock, never inside it: a request waiting for its slot while holding its session's lock would
   * keep a concurrent {@code /rollback} from ending the session for as long as it waits. Taken first, the only wait a slot
   * holder can still do is the bounded wait for its session lock, held by a request that already runs, so there is no cycle.
   * A request that reached this point on an IO thread - the gate was enabled after it was dispatched - does not wait there:
   * it is refused if it cannot start at once.
   */
  private QueryAdmissionGate.Ticket admit(final HttpServerExchange exchange) {
    if (!goesThroughAdmissionGate())
      return null;
    final QueryAdmissionGate gate = QueryAdmissionGate.getInstance();
    return exchange.isInIoThread() ? gate.admit(0) : gate.admit();
  }

  /**
   * Whether the requests of this handler wait for the query admission gate (issue #9518). True for every request that runs
   * work in a database; a handler that only manages a session or answers a health probe answers false, because it must
   * never be held behind the queries it would release or report on.
   */
  protected boolean goesThroughAdmissionGate() {
    return true;
  }

  @Override
  protected boolean mayWaitForAdmission() {
    return goesThroughAdmissionGate() && QueryAdmissionGate.getInstance().isEnabled();
  }

  protected boolean requiresDatabase() {
    return true;
  }

  protected boolean requiresTransaction() {
    return true;
  }

  /**
   * Whether the request runs a command that commits its own work in batches (see
   * {@link com.arcadedb.query.QueryEngine.AnalyzedQuery#managesItsOwnTransactions()}), so the auto-commit wrapper
   * {@link #requiresTransaction()} asks for must not be opened around it on the caller's behalf (issue #11728). Asked only when
   * the wrapper would otherwise be opened: never under a session transaction, never when the request set {@code autoCommit}.
   */
  protected boolean managesItsOwnTransactions(final DatabaseInternal database, final JSONObject payload) {
    return false;
  }

  /**
   * Refuses, with an exception, a request that cannot run outside a session: a SQL {@code BEGIN}, {@code COMMIT} or
   * {@code ROLLBACK} sent as a command of its own would act on the transaction of this one request and end with it (issue
   * #12202). Called only for a request that runs in no session. Refuses nothing by default.
   */
  protected void refuseOutsideSession(final DatabaseInternal database, final JSONObject payload) {
    // NOTHING TO REFUSE BY DEFAULT: ONLY THE HANDLERS THAT RUN A COMMAND OVERRIDE THIS
  }

  /**
   * Whether an {@code arcadedb-session-id} this server cannot resolve must be refused rather than silently
   * degraded to a session-less request. See the branch in {@link #setTransactionInThreadLocal} for what the two
   * answers mean.
   * <p>
   * Defaults to {@link #requiresTransaction()}, which is the answer for every handler whose auto-commit wrapper
   * IS the thing a stale id would substitute for the caller's transaction. It is a separate question for a
   * handler that writes without wanting that wrapper: {@code POST /api/v1/ts/{database}/write} appends through
   * {@code TimeSeriesShard.appendSamples}, which opens and commits its own transaction per shard whatever the
   * caller has open (#7410), so an outer auto-commit transaction would buy it nothing - it would neither make
   * the write atomic nor take it back on rollback, and the samples are published by the shard's own commit
   * either way. That handler answers {@code false} to {@link #requiresTransaction()} and {@code true} here: a
   * write must still not run outside the transaction its caller believes it is inside (issue #7402).
   * <p>
   * What that {@code false} does NOT buy is the parallel shard dispatch, which this javadoc used to give as the
   * reason (issue #7741): {@code TimeSeriesGateway.write} calls {@code database.begin()} itself before the
   * appends whenever no transaction is already active (a resolved session's transaction counts as one), so
   * {@code TimeSeriesEngine.appendBatch} always sees an active transaction and keeps the shard writes
   * in-thread on this route whatever the wrapper does. The dispatch is taken by callers that append with no
   * transaction of their own (#4957); the line-protocol ingest has never been one. This is the only copy of that
   * reasoning: {@link PostTimeSeriesWriteHandler}'s class javadoc points here instead of repeating it (#7857).
   */
  protected boolean rejectsUnresolvableSession() {
    return requiresTransaction();
  }

  /**
   * Whether this operation reports a commit published under the caller's session transaction in the
   * {@link #SESSION_PARTIAL_COMMIT} response header (issue #8062). True for every route that RUNS work inside
   * the caller's transaction, which is where a {@code BATCH n} boundary can fire.
   * <p>
   * False for {@code /commit}, the one route whose whole job is to move that counter: it calls
   * {@code database.commit()} on the session's own transaction, so the counter moves on every successful call
   * and the header would be set on all of them. It would not mislead this driver - {@code RemoteDatabase}
   * clears the latch in {@code begin()} and the transaction is over by then either way - but the header would
   * be saying "part of your block is durable, do not replay it" about a transaction that committed in full and
   * has nothing left to replay. A wire signal that is true of the case it was written for and also of a case it
   * was not is the one that gets misread later.
   * <p>
   * {@code /rollback} needs no exemption: {@code TransactionContext} bumps the counter in exactly one place
   * ({@code resetAndFireCallbacks}, reached from the commit paths only), so a rollback cannot move it. Left as
   * true so a future change that DID make it move would surface here rather than pass silently.
   */
  protected boolean reportsSessionPartialCommit() {
    return true;
  }

  /**
   * Extracts the autoCommit parameter from the request payload.
   *
   * @param payload The request payload (may be null)
   * @return null if not specified, true to force atomic transaction, false to disable transaction
   */
  protected Boolean extractAutoCommitParameter(final JSONObject payload) {
    if (payload == null)
      return null;

    if (payload.has("autoCommit"))
      return payload.getBoolean("autoCommit");

    return null;
  }

  /**
   * Determines whether to use an atomic transaction based on the explicit parameter,
   * session state, and handler's default transaction requirement.
   *
   * @param explicitAutoCommit null (auto), true (force), or false (disable)
   * @param activeSession The active session if any
   * @return true if atomic transaction should be used
   */
  protected boolean determineAtomicTransaction(final Boolean explicitAutoCommit, final HttpSession activeSession) {
    // If there's an active session, never use atomic transaction (session manages the transaction)
    if (activeSession != null)
      return false;

    // Explicit parameter takes precedence
    if (explicitAutoCommit != null)
      return explicitAutoCommit;

    // Fall back to handler's default behavior
    return requiresTransaction();
  }

  /**
   * Unregisters the server-side session referenced by the request's session-id header, if any - but only when
   * it is owned by {@code user}. Called by the {@code /commit} and {@code /rollback} endpoints so a stale
   * session id is no longer resolvable. The ownership gate (via {@link HttpSessionManager#getSessionById})
   * ensures a request carrying another principal's session id cannot evict (and orphan) that session; it is
   * also a no-op when the id is already gone (e.g. an idempotent retry).
   *
   * @return true when this call removed the session
   */
  protected boolean removeSession(final HttpServerExchange exchange, final ServerSecurityUser user) {
    final HeaderValues sessionId = exchange.getRequestHeaders().get(HttpSessionManager.ARCADEDB_SESSION_ID);
    if (sessionId != null && !sessionId.isEmpty()) {
      final HttpSession session = httpServer.getSessionManager().getSessionById(user, sessionId.getFirst());
      if (session != null)
        return httpServer.getSessionManager().removeSession(session.id) != null;
    }
    return false;
  }

  /**
   * The id to echo in {@link #SESSION_EXPIRED}, reduced to the shape a session id actually has (issue #7714).
   * <p>
   * This is the first value that travels from a REQUEST header into a RESPONSE header, and the only one on this
   * path the client chose rather than the server. Undertow's parser already refuses CR and LF inside a header
   * value, so response splitting is not reachable - but a session id is a UUID, and anything that is not one is
   * a client that is already wrong, so nothing is lost by reducing what is echoed to the characters a UUID is
   * made of and a length no id exceeds. That also keeps an arbitrary caller-chosen string out of whatever reads
   * these headers downstream, which is a log scraper as often as it is a client (code review on PR #7730).
   */
  private static String sanitizedSessionId(final String sessionId) {
    // The common case by far is an id that needs nothing done to it - a UUID this server issued, echoed back by
    // a client whose session has since expired. Scanned first and returned UNCHANGED when it is already clean,
    // so the ordinary degrade allocates nothing (code review on PR #7730).
    final int length = sessionId.length();
    if (length <= MAX_ECHOED_SESSION_ID_LENGTH) {
      int i = 0;
      while (i < length && isSessionIdChar(sessionId.charAt(i)))
        i++;
      if (i == length)
        return sessionId;
    }

    final int kept = Math.min(length, MAX_ECHOED_SESSION_ID_LENGTH);
    final StringBuilder sanitized = new StringBuilder(kept);
    for (int i = 0; i < kept; i++) {
      final char c = sessionId.charAt(i);
      sanitized.append(isSessionIdChar(c) ? c : '?');
    }
    return sanitized.toString();
  }

  /** The alphabet a session id is made of: a UUID's, plus the underscore. See {@link #sanitizedSessionId}. */
  private static boolean isSessionIdChar(final char c) {
    return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '-' || c == '_';
  }

  protected HttpSession setTransactionInThreadLocal(final HttpServerExchange exchange, final Database database,
      final ServerSecurityUser user) {
    final HeaderValues sessionId = exchange.getRequestHeaders().get(HttpSessionManager.ARCADEDB_SESSION_ID);
    if (sessionId != null && !sessionId.isEmpty()) {
      // LOOK UP FOR THE SESSION ID
      HttpSession session = httpServer.getSessionManager().getSessionById(user, sessionId.getFirst());
      // The database the session was begun on: both fields are final, read once for the two checks below
      final DatabaseInternal sessionDatabase = session != null && session.transaction != null ?
          session.transaction.getDatabase() :
          null;
      if (sessionDatabase != null && endedWithItsDatabase(session, sessionDatabase))
        session = null;
      if (session == null) {
        // The session id is not resolvable (committed/rolled back, expired, its database closed, or owned by another principal).
        // A write-capable handler MUST reject it: falling through session-less would run the command in an
        // implicit auto-committing transaction while the client believes it is inside a transaction it can
        // still roll back. Read-only handlers (GET /query, and the nine read routes under /api/v1/ts that
        // issues #7402 and #7681 moved onto this class) and the transaction endpoints (/begin, /commit,
        // /rollback) instead degrade to a session-less request, keeping read-after-commit and idempotent
        // retries of commit/rollback working.
        if (rejectsUnresolvableSession())
          throw new HttpSessionException("Remote transaction '" + sessionId.getFirst() + "' not found or expired");

        // The degrade is deliberate but must not be silent: the caller believes it is inside a transaction and is
        // about to be answered from outside one (issue #7714). See SESSION_EXPIRED.
        exchange.getResponseHeaders().put(SESSION_EXPIRED_HEADER, sanitizedSessionId(sessionId.getFirst()));

        return null;
      }

      // A SESSION BELONGS TO THE DATABASE (INSTANCE) IT WAS BEGUN ON: ATTACHED TO ANOTHER ONE THE ENGINE REFUSES ITS TRANSACTION LATER,
      // AND THE FAILURE ROLLS THE SESSION BACK. THE REQUEST THAT NAMED THE WRONG DATABASE IS REFUSED HERE INSTEAD, BEFORE IT CAN
      // TOUCH THE SESSION (issue #12810). EVERY ROUTE REFUSES, THE ONES THAT DEGRADE AN UNRESOLVABLE ID TOO: A DEGRADED /commit WOULD
      // FIND THE SESSION BY ITS ID, COMMIT NOTHING, ANSWER 204 AND REMOVE IT
      if (sessionDatabase != null && sessionDatabase.getEmbedded() != ((DatabaseInternal) database).getEmbedded())
        throw new HttpSessionException("Remote transaction '" + session.id + "' was not begun on database '" + database.getName()
            + "' and cannot run in it");

      // Before the binding below, so that once the session's transaction is on the thread nothing is left to fail before the caller
      // holds the session it has to release it with
      exchange.getResponseHeaders().put(SESSION_ID_HEADER, session.id);

      // FORCE THE RESET OF TL
      final DatabaseContext.DatabaseContextTL ctx = DatabaseContext.INSTANCE.init((DatabaseInternal) database,
          session.transaction);
      // Attach the session to the thread context so the engine can reach it for GQL SESSION statements and
      // session-parameter merging.
      ctx.setQuerySession(session);

      return session;
    }
    return null;
  }

  /**
   * Ends a session whose database instance is closed (a {@code close database}, a drop, a copy replaced under it), and says
   * whether it did (issue #12810). The transaction of such a session can never be committed: the engine refuses it on any
   * instance but its own, and its own is gone. The session is therefore over, exactly as an expired one is, and the request
   * that finds it is answered as one naming an id that no longer resolves. Left registered it answered every request, its
   * {@code /rollback} included, with an error until the idle sweep, and kept the reopened database counted as in use.
   * <p>
   * Never waits: a request still running in the session rolls the transaction back as it lets go of it.
   */
  private boolean endedWithItsDatabase(final HttpSession session, final DatabaseInternal sessionDatabase) {
    if (sessionDatabase.getEmbedded().isOpen())
      return false;
    if (httpServer.getSessionManager().removeSession(session.id) != null)
      session.cancel(0);
    return true;
  }

  /**
   * True for the routes that end the session ({@code /commit}, {@code /rollback}): they are answered even when a failed command
   * already rolled the session's transaction back, where every other route is refused (issue #9006).
   */
  protected boolean endsSession() {
    return false;
  }

  /**
   * The answer to a request whose session another request ended while this one waited for the session lock, or null to refuse
   * it with 404 like any request naming a session that is no longer resolvable. Nothing of this request ran. A route answers for
   * itself only when the session's end is what the request asked for, as a retried {@code /commit} of a session that committed
   * does (issue #10171).
   */
  protected ExecutionResponse answerForEndedSession(final HttpServerExchange exchange, final ServerSecurityUser user,
      final String sessionId) {
    return null;
  }

  /** The session the request names that the principal owns, or null when it names none or it is no longer resolvable. */
  protected HttpSession findSession(final HttpServerExchange exchange, final ServerSecurityUser user) {
    final HeaderValues sessionId = exchange.getRequestHeaders().get(HttpSessionManager.ARCADEDB_SESSION_ID);
    return sessionId != null && !sessionId.isEmpty() ? httpServer.getSessionManager().getSessionById(user, sessionId.getFirst()) : null;
  }
}
