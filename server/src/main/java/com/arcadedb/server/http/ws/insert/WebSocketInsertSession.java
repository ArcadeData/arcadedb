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
package com.arcadedb.server.http.ws.insert;

import com.arcadedb.database.DatabaseContext;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.database.RID;
import com.arcadedb.database.TransactionContext;
import com.arcadedb.exception.DuplicatedKeyException;
import com.arcadedb.exception.ErrorCategory;
import com.arcadedb.exception.LockTimeoutException;
import com.arcadedb.exception.QueryTerminatedException;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.graph.Vertex;
import com.arcadedb.log.LogManager;
import com.arcadedb.network.binary.ServerIsNotTheLeaderException;
import com.arcadedb.query.RunningQuery;
import com.arcadedb.query.RunningQueryRegistry;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.query.sql.parser.Identifier;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.EdgeType;
import com.arcadedb.schema.Property;
import com.arcadedb.schema.Type;
import com.arcadedb.schema.VertexType;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.ErrorConcealment;
import com.arcadedb.server.http.HttpSession;
import com.arcadedb.server.security.ServerSecurityUser;
import io.undertow.websockets.core.WebSocketChannel;

import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.logging.Level;

/**
 * One duplex insert session opened on {@code /ws} by a {@code start} frame (issue #7382). Mirrors the state the
 * gRPC {@code InsertBidirectional} RPC keeps for the lifetime of its stream: the transaction, the running totals,
 * and the chunk watermark that makes a replayed chunk idempotent.
 * <p>
 * <b>Conflicts.</b> The {@code conflictMode} / {@code keyColumns} / {@code updateColumnsOnConflict} /
 * {@code validateOnly} options are honoured the way {@code ArcadeDbGrpcService.insertRows} honours them (issue
 * #7404): a row is first matched on its {@code keyColumns} with a {@code SELECT} against its type, and the mode
 * decides whether a match is updated in place, dropped, or reported as a {@code CONFLICT}. A duplicate the engine
 * itself detects - a unique index the session named no key columns for - is answered by the same mode, wherever
 * it surfaces: at the row's own {@code save()} when the twin was written by this same transaction, at the chunk's
 * commit under {@code per_batch}, at the row's commit under {@code per_row}, and at the session's {@code commit}
 * frame under {@code per_stream}. That last case is the engine's contract, not this session's: a unique index is
 * checked against durable state when the transaction commits, so a session that wants a conflict reported on
 * the row that caused it names its {@code keyColumns}.
 * <p>
 * <b>External transactions.</b> Under {@link InsertSessionOptions.TransactionMode#NONE} the session writes into
 * a transaction begun with {@code POST /api/v1/begin} and named by the {@code start} frame's
 * {@code transactionId} (issue #7403). It never begins, commits or rolls that transaction back: the HTTP
 * {@code /commit} or {@code /rollback} on the same id owns its lifecycle, exactly as {@code InsertContext}'s
 * external-transaction path does on the gRPC side. Each chunk runs inside {@code HttpSession.execute}, so it
 * takes the same lock an HTTP command on that transaction takes and refreshes the same idle clock.
 * <p>
 * <b>Threading.</b> The session's {@link TransactionContext} is bound to whichever thread is currently running one
 * of its frames and detached again when that frame finishes - the same borrow-per-request lifecycle
 * {@code DatabaseAbstractHandler} gives an {@code arcadedb-session-id} transaction, and the reason no thread has to
 * be dedicated to a session. {@link WebSocketInsertSessionManager} guarantees the frames of one channel do not
 * overlap; {@link #lock} guards against the idle sweep and the connection-close hook, which do not come through
 * that ordering.
 *
 * @author Arcade Data Ltd
 */
public class WebSocketInsertSession {
  /** Record keys that name the record itself rather than one of its properties. */
  private static final String CLASS_KEY = "@class";
  private static final String FROM_KEY  = "@from";
  private static final String TO_KEY    = "@to";
  /** gRPC spells an edge's endpoints {@code out} / {@code in}; accepted so a ported loader keeps working. */
  private static final String OUT_KEY   = "out";
  private static final String IN_KEY    = "in";

  public final  String                        id;
  public final  String                        databaseName;
  /** Replaced with the live principal on every frame (issue #9311); see {@code WebSocketInsertSessionManager.resolve}. */
  public volatile ServerSecurityUser          user;
  public final  UUID                          channelId;
  public final  InsertSessionOptions          options;
  private final DatabaseInternal              database;
  /**
   * The HTTP session whose transaction this session writes into, or {@code null} for a server-managed one
   * (issue #7403). Non-null exactly when {@link InsertSessionOptions.TransactionMode#NONE} is in force, and the
   * reason {@link #transaction} stays null in that mode: every path that ends a session - the {@code commit}
   * frame, the connection-close hook, the idle sweep, server shutdown - acts on {@link #transaction}, so a
   * transaction this session does not own is unreachable from all of them by construction rather than by four
   * separate guards.
   */
  private final HttpSession                   externalSession;
  /** Whether the server runs in production mode, read per chunk: the per-row errors then conceal the engine text (issue #8749). */
  private final BooleanSupplier               concealErrors;
  private final String                        externalTransactionId;
  /**
   * Where every chunk is listed while it runs, whatever the transaction mode (issues #9774, #9838), or {@code null}. A
   * chunk is bounded only by the frame the client sends, and under {@code PER_STREAM}, the default, it writes into one
   * transaction held for the whole load: work an administrator has to be able to see and stop.
   */
  private final RunningQueryRegistry          runningQueries;
  private final ReentrantLock                 lock       = new ReentrantLock();
  private final long                          startedAt  = System.currentTimeMillis();
  /** Null in every mode but {@code PER_STREAM}, where it is the transaction the client's frames decide. */
  private       TransactionContext            transaction;
  private       long                          received;
  private       long                          inserted;
  private       long                          updated;
  private       long                          ignored;
  private       long                          failed;
  /** Highest chunk sequence already applied. A chunk at or below it is acknowledged without being applied again. */
  private       long                          watermark;
  /**
   * The rows of the one chunk that failed as a whole and has not been replayed yet, held OUT of the totals above
   * (issue #7471).
   * <p>
   * A whole-chunk failure leaves the watermark where it is and the protocol tells the client to resend that
   * sequence, so folding its rows into the session totals counted them twice: once as {@code failed} here and once
   * again as written when the replay landed. A client reconciling "rows sent" against "rows written" off the final
   * summary got a mismatch on exactly the path it had been instructed to take.
   * <p>
   * Held aside instead, and added back only when the summary is built, which keeps BOTH readings honest: a chunk
   * the client never replayed still shows up as failed, and one it did replay is superseded rather than added to.
   * At most one chunk can ever be in this state - a failure does not advance the watermark, so the next chunk the
   * session will accept is the failed one, and nothing beyond it can be applied until it is.
   */
  private       long                          failedChunkRows;
  private volatile boolean                    closed;
  /** Set once the "out/in in updateColumnsOnConflict are ignored" warning has been logged for this session. */
  private          boolean                    warnedEdgeEndpointUpdateColumns;
  private volatile long                       lastUsed   = System.currentTimeMillis();
  /** The connection this session was opened on, so the idle sweep can tell its client it gave up on it. */
  private volatile WebSocketChannel            channel;

  WebSocketInsertSession(final String id, final DatabaseInternal database, final ServerSecurityUser user,
      final UUID channelId, final InsertSessionOptions options, final String externalTransactionId,
      final HttpSession externalSession, final BooleanSupplier concealErrors, final RunningQueryRegistry runningQueries) {
    this.id = id;
    this.runningQueries = runningQueries;
    this.concealErrors = concealErrors;
    this.database = database;
    this.databaseName = database.getName();
    this.user = user;
    this.channelId = channelId;
    this.options = options;
    this.externalTransactionId = externalTransactionId;
    this.externalSession = externalSession;
  }

  /** The {@code arcadedb-session-id} this session writes into, or {@code null} when it manages its own. */
  public String getExternalTransactionId() {
    return externalTransactionId;
  }

  /**
   * Begins the session's own transaction. Only {@code PER_STREAM} has one: the other modes open and commit a
   * transaction inside {@link #applyChunk}, which is what makes their acknowledged chunks durable before the
   * client has said anything.
   * <p>
   * Under {@link #lock} and behind {@link #requireOpen()} like every other mutating entry point, because this one
   * races the connection-close hook as well (CodeRabbit on PR #7855). {@link WebSocketInsertSessionManager#start}
   * registers the session BEFORE beginning it - it has to, or the close hook and the idle sweep could not see it -
   * so a close landing in that gap runs {@link #cancel()} on a session whose transaction does not exist yet. That
   * sets {@code closed} and rolls back nothing, and {@code begin()} would then open a transaction anyway; every
   * later {@code cancel()} returns immediately on the {@code closed} flag, so nothing would ever roll it back, and
   * the session is no longer registered for the sweep to find. Taking the lock and re-checking {@code closed}
   * makes the two orderings exhaustive: close first and this THROWS - {@code start} unregisters and reports it -
   * or begin first and the close that follows finds the transaction and rolls it back.
   *
   * @throws IllegalStateException when the session was closed underneath the caller
   */
  void begin() {
    lock.lock();
    try {
      requireOpen();

      if (options.transactionMode != InsertSessionOptions.TransactionMode.PER_STREAM)
        return;

      DatabaseContext.INSTANCE.init(database);
      try {
        database.begin();
        transaction = database.getTransaction();
        // The requester is what lets a lock taken on this thread be released from another one, which is exactly
        // what a session whose frames land on different worker threads needs. Same reason PostBeginHandler sets it.
        transaction.setRequester(id);
      } finally {
        DatabaseContext.INSTANCE.removeContext(database.getDatabasePath());
      }
    } finally {
      lock.unlock();
    }
  }

  /**
   * Attaches the connection the session belongs to. Called by {@link WebSocketInsertSessionManager#start} BEFORE
   * the session is registered, so the idle sweep can never find a registered session with no channel to dispatch
   * its expiry to - and therefore never has to run a rollback on the one sweep thread for the whole server.
   */
  void setChannel(final WebSocketChannel channel) {
    this.channel = channel;
  }

  public WebSocketChannel getChannel() {
    return channel;
  }

  public long elapsedFromLastUse() {
    return System.currentTimeMillis() - lastUsed;
  }

  public boolean isClosed() {
    return closed;
  }

  /**
   * Applies one {@code chunk} frame and returns the {@code batchAck} to answer it with.
   * <p>
   * A chunk at or below the watermark is a replay: it is acknowledged with zero tallies and NOT applied again,
   * mirroring the gRPC path. A row that fails is counted in {@code failed} and described in {@code errors}; the
   * rest of the chunk still goes in, because a duplex session exists so the client can decide what to do about a
   * partial chunk rather than have the server decide by aborting.
   * <p>
   * What "applied" means differs by transaction mode, and the difference is visible to a client that replays.
   * Under {@code PER_STREAM} and {@code PER_BATCH} the chunk is all-or-nothing, so a chunk whose transaction failed
   * leaves the watermark where it was and replaying that sequence applies it. Under {@code PER_ROW} every row
   * commits on its own, so no chunk is all-or-nothing and the watermark advances on any chunk that was tried -
   * including one whose rows ALL failed. Resending that sequence is answered as a replay rather than retried; a
   * client that wants a failed row in resends it under a new sequence, reading which rows off {@code errors[]}.
   * Retrying the whole chunk instead would double-apply the rows of it that had succeeded.
   * <p>
   * Anything else - a sequence that skips ahead of the next one due - is REFUSED. A watermark that simply
   * follows whatever arrives would jump to 5 when a client sent chunk 5 before chunk 2, and chunk 2 would then
   * be acknowledged as a replay of something that never happened: every row it carried silently dropped, with a
   * successful-looking answer. Chunks are therefore contiguous from 1, which a client sending them in order
   * satisfies without doing anything, and a gap is an error rather than an undocumented hazard.
   */
  JSONObject applyChunk(final long chunkSeq, final JSONArray records) {
    lock.lock();
    try {
      requireOpen();
      // Stamped on entry as well as on the way out: a frame that throws - a skipped sequence, a malformed record -
      // never reaches the closing stamp, and a client whose chunks are being refused is still a client using the
      // session. Without this, a run of refusals would let the idle sweep roll the session back underneath it.
      lastUsed = System.currentTimeMillis();

      final JSONObject ack = new JSONObject();
      ack.put("result", "ok");
      ack.put("action", "batchAck");
      ack.put("sessionId", id);
      ack.put("chunkSeq", chunkSeq);

      if (chunkSeq > watermark + 1)
        throw new IllegalArgumentException(
            "Chunk " + chunkSeq + " skips ahead: session '" + id + "' has applied up to chunk " + watermark
                + " and expects " + (watermark + 1) + " next. Chunk sequences must be contiguous from 1");

      if (chunkSeq <= watermark) {
        ack.put("received", 0L);
        ack.put("inserted", 0L);
        ack.put("updated", 0L);
        ack.put("ignored", 0L);
        ack.put("failed", 0L);
        ack.put("replay", true);
        return ack;
      }

      final ChunkCounts counts = new ChunkCounts(concealErrors.getAsBoolean());
      final int rows = records == null ? 0 : records.length();

      // Listed by "list queries" and stopped by "terminate query" in EVERY transaction mode (issue #9838), and under the
      // caller's session by SHOW TRANSACTIONS and "terminate transaction" in NONE (issue #9774). Opened here rather than in
      // the NONE branch: what it names - a database, a user, a protocol, a statement - the session has in every mode, and
      // the modes the session manages itself are the ones with no other administrative handle at all. Published on this
      // thread, so the rows applied below, and the commit of a chunk's own transaction, obey a terminate
      final RunningQuery entry = openChunkEntry(chunkSeq);
      boolean terminationObserved = false;
      boolean retracted = true;
      RuntimeException otherFailure = null;
      try {
        if (externalSession != null)
          // Under the caller's own session lock, which is what an HTTP request on that transaction takes too: the
          // /ws frames of this session and the /commit that ends it arrive on different threads and would
          // otherwise mutate the same TransactionContext concurrently. It also re-validates that the session is
          // still registered and refreshes its idle clock, so a loader pausing between chunks does not have the
          // transaction swept out from under it. rollbackOnFailure is false: a frame this session refuses - a
          // skipped sequence, a malformed record - is not a reason to destroy a transaction the client still owns.
          runInExternalSession(() -> applyUnderTransaction(records, rows, counts));
        else
          applyUnderTransaction(records, rows, counts);
      } catch (final QueryTerminatedException e) {
        // reported below, once the mode's retraction has run
        terminationObserved = true;
      } catch (final RuntimeException e) {
        // Another failure racing a terminate: thrown as is unless the terminate closed the session, which the client
        // must then be told about rather than only about the other failure
        otherFailure = e;
      } finally {
        if (entry != null)
          retracted = endRunningChunk(entry, terminationObserved);
      }

      if (entry != null && entry.isTerminated())
        throw new IllegalStateException(terminatedChunkMessage(entry, chunkSeq, terminationObserved, retracted), otherFailure);
      if (otherFailure != null)
        throw otherFailure;

      // Either way round, this attempt SUPERSEDES any earlier attempt at the same sequence: a whole-chunk failure
      // does not advance the watermark, so the chunk being applied here is the one that failed (issue #7471).
      if (counts.wholeChunkFailed)
        // Deliberately NOT folded into the totals: the client is being told to replay this chunk, and the replay
        // would count its rows a second time. Held aside so the summary can still report it if no replay comes.
        failedChunkRows = rows;
      else {
        failedChunkRows = 0;
        received += rows;
        inserted += counts.inserted;
        updated += counts.updated;
        ignored += counts.ignored;
        failed += counts.failed;
        // The watermark advances only on a chunk that was applied without a whole-chunk failure, so a client that
        // replays a chunk whose transaction never committed gets it applied rather than acknowledged as a duplicate.
        // Only PER_STREAM and PER_BATCH can report a whole-chunk failure: PER_ROW commits row by row, so it advances
        // even when every row failed, and the client resends those rows under a new sequence. See the javadoc.
        watermark = chunkSeq;
      }

      ack.put("received", (long) rows);
      ack.put("inserted", counts.inserted);
      ack.put("updated", counts.updated);
      ack.put("ignored", counts.ignored);
      ack.put("failed", counts.failed);
      if (!counts.errors.isEmpty())
        ack.put("errors", counts.errors);

      lastUsed = System.currentTimeMillis();
      return ack;
    } finally {
      lock.unlock();
    }
  }

  /**
   * Applies the rows of a chunk with the session's transaction bound to this thread. Split out of
   * {@link #applyChunk} so an externally-managed transaction (issue #7403) can wrap exactly this - and only
   * this - in the owning {@link HttpSession}'s lock, without the replay and watermark bookkeeping around it
   * taking a lock the client's HTTP requests contend on.
   */
  private void applyUnderTransaction(final JSONArray records, final int rows, final ChunkCounts counts) {
    DatabaseContext.INSTANCE.init(database, externalSession != null ? externalSession.transaction : transaction);
    // The key lookups below are real SQL, metered by the transport they serve (the misattribution issue #7407 found on the
    // gRPC streaming inserts): the thread is tagged by WebSocketInsertProtocol around the whole frame (issue #11779).
    try {
      DatabaseContext.INSTANCE.getContext(database.getDatabasePath()).setCurrentUser(user.getDatabaseUser(database));

      switch (options.transactionMode) {
      // NONE writes into the caller's transaction exactly as PER_STREAM writes into its own: rows are applied
      // and nothing is committed. The difference is only in who commits, which is decided in finish().
      case PER_STREAM, NONE -> applyRows(records, rows, counts);
      case PER_BATCH -> {
        try {
          counts.absorb(inOwnTransaction(attempt -> applyRows(records, rows, attempt)));
        } catch (final QueryTerminatedException e) {
          // The chunk was asked to stop, and Database.transaction() rolled its transaction back: not a failure of the
          // chunk to tally and answer with a batchAck, but the end of the load (issue #9838)
          throw e;
        } catch (final Exception e) {
          // The chunk's own transaction failed to commit, so nothing in it is durable. Report the whole chunk
          // as failed - the per-row tallies the attempts produced describe transactions that no longer exist.
          counts.resetToWholeChunkFailure(rows, e);
        }
      }
      case PER_ROW -> {
        final RunningQuery entry = RunningQuery.current();
        for (int i = 0; i < rows; i++) {
          // Before each row's own transaction: the rows already committed stand, the rest are not applied (issue #9838)
          if (entry != null)
            entry.checkNotTerminated("insert chunk");
          final int row = i;
          try {
            // applyRow, not applyRowCounting: a row that fails must take its own transaction down with it rather
            // than be tallied inside it and committed anyway (issue #7467). The row IS the transaction here, so
            // letting the exception out is the whole retraction, whatever the failure was and whether or not the
            // engine could undo it on its own. The tallies are identical either way - the two arms below record
            // the same CONFLICT or DB_ERROR the swallowed catch did.
            counts.absorb(inOwnTransaction(attempt -> applyRow(records.getJSONObject(row), row, attempt)));
          } catch (final DuplicatedKeyException e) {
            // The row's own commit hit a unique index the session named no key columns for. The row IS the
            // transaction here, so the mode can still answer per row: dropped under ignore, a CONFLICT
            // otherwise.
            if (options.conflictMode == InsertSessionOptions.ConflictMode.IGNORE)
              counts.ignored++;
            else
              counts.conflict(row, e);
          } catch (final QueryTerminatedException e) {
            // Seen by the row's commit: that row's transaction is rolled back, and the load ends here
            throw e;
          } catch (final Exception e) {
            // Anything else that stops the row's commit is reported on the row, since the row is the transaction.
            counts.fail(row, e);
          }
        }
      }
      default -> throw new IllegalStateException("Unsupported transaction mode " + options.transactionMode);
      }
    } finally {
      DatabaseContext.INSTANCE.removeContext(database.getDatabasePath());
    }
  }

  /**
   * Runs {@code work} inside the caller's HTTP session, translating what that can refuse into the exceptions
   * {@link WebSocketInsertProtocol} already answers with an {@code error} frame.
   */
  private void runInExternalSession(final Runnable work) {
    try {
      externalSession.execute(user, () -> {
        work.run();
        return null;
      }, /* rollbackOnFailure */ false, /* endsSession */ false, /* joinsTransaction */ true);
    } catch (final QueryTerminatedException e) {
      // Ahead of the catch-alls below, which would turn it into an IllegalStateException: applyChunk ends the session and
      // reports it
      throw e;
    } catch (final LockTimeoutException e) {
      // An HTTP command is running on the caller's own transaction right now. Translated rather than allowed to
      // propagate: LockTimeoutException is a NeedRetryException, which WebSocketInsertProtocol does not name, so
      // it would have been answered "Internal error" - telling a client the server had broken when the truth is
      // that its own two clients contended and this chunk can simply be sent again (code review on PR #7811).
      throw new IllegalStateException("Transaction '" + externalTransactionId
          + "' is busy with another command on it. Send this chunk again once that command has finished", e);
    } catch (final RuntimeException e) {
      throw e;
    } catch (final Exception e) {
      // HttpSessionException - the transaction ended between this session's start and now - is checked here only
      // because HttpSession.execute declares Exception. It is not an internal error either.
      throw new IllegalStateException(
          "Transaction '" + externalTransactionId + "' could not be used: " + e.getMessage(), e);
    }
  }

  /**
   * Opens and publishes the registry entry of one chunk, or answers {@code null} when the server keeps no registry. Its
   * statement names the session and the mode, since a server-managed session has no {@code transactionId} to be listed
   * under (issue #9838). Listed with the session as its connection and the peer of the socket the session was opened on
   * as its client, in every mode (issue #9962).
   */
  private RunningQuery openChunkEntry(final long chunkSeq) {
    if (runningQueries == null)
      return null;
    final WebSocketChannel current = channel;
    final RunningQuery entry = runningQueries.register(databaseName, user.getName(), "ws", externalTransactionId,
        externalSession != null ? externalSession.getTag() : null,
        RunningQuery.Client.of(id, current != null ? current.getPeerAddress() : null));
    entry.setStatement("ws", () -> "insert chunk " + chunkSeq + " of session " + id + " (" + options.transactionModeName() + ")");
    return entry;
  }

  /**
   * Closes the registry entry of a chunk. A terminated chunk first stops the whole load, retracting what its mode can
   * still retract, so the answer is the same wherever the termination landed:
   * <ul>
   * <li>{@code NONE}: the caller's session is ended, rolling its transaction back, as a terminated HTTP command does
   * (issue #9680): part of the chunk's rows may already be in it, and the chunk's sequence does not advance, so a replay
   * would apply them twice; the client's {@code /commit} is told the session is gone;</li>
   * <li>{@code PER_STREAM}: the session's own transaction is rolled back, for the same reason, and the session closed
   * (issue #9838);</li>
   * <li>{@code PER_BATCH}: the chunk's own transaction was already rolled back by the termination that stopped it, if one
   * did; chunks acknowledged before it stay committed, and the session is closed;</li>
   * <li>{@code PER_ROW}: the rows committed before the termination stand, the rest were never applied, and the session is
   * closed.</li>
   * </ul>
   * Must be called holding {@link #lock}.
   *
   * @return {@code false} when the retraction of a terminated chunk failed, so the client is not told it happened
   */
  private boolean endRunningChunk(final RunningQuery entry, final boolean terminationObserved) {
    try {
      if (entry.isTerminated()) {
        if (externalSession != null) {
          externalSession.close();
          entry.setRolledBack();
        } else {
          rollbackAndClose();
          if (options.transactionMode == InsertSessionOptions.TransactionMode.PER_STREAM
              || (options.transactionMode == InsertSessionOptions.TransactionMode.PER_BATCH && terminationObserved))
            entry.setRolledBack();
        }
      }
    } catch (final RuntimeException e) {
      // Runs in a finally: a retraction that fails must not mask what the chunk itself threw, nor keep the entry listed
      LogManager.instance().log(this, Level.WARNING, "Cannot retract terminated chunk of /ws insert session %s", e, id);
      return false;
    } finally {
      // LAST: THE ENTRY LEAVING THE LIST IS THE PROOF THE WORK IS OVER
      entry.close();
    }
    return true;
  }

  /** What the client of a terminated chunk is told happened to what it sent, mode by mode (see {@link #endRunningChunk}). */
  private String terminatedChunkMessage(final RunningQuery entry, final long chunkSeq, final boolean terminationObserved,
      final boolean retracted) {
    final String prefix = "Chunk " + chunkSeq + " terminated by '" + entry.getTerminatedBy() + "': ";
    if (!retracted)
      return prefix + "the server could not retract what it wrote (see the server log); insert session '" + id + "' ("
          + options.transactionModeName() + ") is closed";
    return switch (options.transactionMode) {
      case NONE -> prefix + "transaction '" + externalTransactionId + "' was rolled back and ended";
      case PER_STREAM -> prefix + "the transaction of insert session '" + id + "' (per_stream) was rolled back, chunks"
          + " acknowledged before it included, and the session closed";
      // Not observed: the terminate landed between the chunk's own commit and the end of its entry. The commit stands,
      // and the session is closed all the same, because the terminate is a request to stop the load, not only the chunk
      case PER_BATCH -> prefix + (terminationObserved ?
          "its transaction was rolled back" :
          "it had committed before the termination was seen, so its rows are durable and must not be sent again")
          + "; chunks acknowledged before it stay committed and insert session '" + id + "' (per_batch) is closed";
      case PER_ROW -> prefix + "the rows it committed before the termination stand, the rest were not applied, and insert"
          + " session '" + id + "' (per_row) is closed";
    };
  }

  /**
   * Ends the session, committing or discarding what it wrote, and returns the {@code committed} frame carrying the
   * full-session totals.
   *
   * @param commit {@code true} for a {@code commit} frame, {@code false} for a {@code rollback} one
   */
  JSONObject finish(final boolean commit) {
    lock.lock();
    try {
      requireOpen();

      // Closed BEFORE the commit is attempted: a commit the engine refuses - a unique index it checks only now,
      // see the class comment - rolls the transaction back, and a session whose transaction is gone must not
      // stay open to take more chunks.
      closed = true;

      if (transaction != null) {
        DatabaseContext.INSTANCE.init(database, transaction);
        try {
          if (commit)
            database.commit();
          else
            database.rollback();
        } finally {
          DatabaseContext.INSTANCE.removeContext(database.getDatabasePath());
          transaction = null;
        }
      }

      // The totals count every chunk EXACTLY ONCE, and count each one as its LATEST attempt left it: a chunk that
      // failed as a whole is not in them, because the protocol tells the client to replay it and the replay would
      // count the same rows again (issue #7471). A chunk still outstanding when the session ends - failed, never
      // replayed - is added back here, so 'received' remains "rows this session was given" and 'failed' remains
      // "rows it did not write", rather than either quietly losing them.
      final JSONObject summary = new JSONObject();
      summary.put("received", received + failedChunkRows);
      summary.put("inserted", inserted);
      summary.put("updated", updated);
      summary.put("ignored", ignored);
      summary.put("failed", failed + failedChunkRows);
      summary.put("executionTimeMs", System.currentTimeMillis() - startedAt);
      // PER_BATCH and PER_ROW commit as they go, so a rollback frame cannot take back a chunk the client has
      // already been acknowledged for. Say so in the answer rather than letting the outcome imply otherwise.
      // An externally-managed session has committed nothing either way, so it is never a partial commit: what
      // its rows are worth is decided by the HTTP /commit or /rollback the client still has to send.
      summary.put("partialCommit",
          externalSession == null && options.transactionMode != InsertSessionOptions.TransactionMode.PER_STREAM);
      if (externalSession != null) {
        summary.put("externalTransaction", true);
        summary.put("transactionId", externalTransactionId);
      }

      final JSONObject response = new JSONObject();
      response.put("result", "ok");
      response.put("action", "committed");
      response.put("sessionId", id);
      // 'detached', not 'commit'/'rollback': neither frame decided anything about a transaction this session
      // does not own, and answering 'commit' would tell a client its rows were durable when nothing had been
      // committed. See WebSocketInsertProtocol's frame documentation.
      response.put("outcome", externalSession != null ? "detached" : (commit ? "commit" : "rollback"));
      response.put("summary", summary);
      return response;
    } finally {
      lock.unlock();
    }
  }

  /**
   * What {@link #cancelIfIdle()} did, so the idle sweep can tell "leave it registered and look again next tick"
   * from "it is gone".
   */
  enum CancelOutcome {
    /** A frame is being applied right now: the session is NOT idle and must be left alone this sweep. */
    BUSY,
    /** This call is the one that closed the session. */
    CANCELLED,
    /** Somebody else had already closed it. */
    ALREADY_CLOSED
  }

  /**
   * Discards whatever the session wrote and marks it closed. Called by the connection-close hook and by server
   * shutdown - paths that end a session WITHOUT the client having said what to do with it, which is why the
   * answer is always rollback. Waits for a frame in flight rather than tearing its transaction down underneath
   * it, which is the race issue #4857 fixed for the HTTP sessions; callers therefore run it off the I/O thread.
   *
   * @return {@code true} when this call is the one that closed the session
   */
  boolean cancel() {
    lock.lock();
    try {
      return rollbackAndClose();
    } finally {
      lock.unlock();
    }
  }

  /**
   * The idle sweep's version: gives up rather than waiting. A session with a frame in flight is not idle at all -
   * its {@code lastUsed} was stamped when that frame STARTED, so a chunk that takes longer than the timeout looks
   * abandoned from outside - and rolling its transaction back from the timer thread while a worker thread is
   * still writing into it is the same defect issue #4857 closed for {@code HttpSession}.
   */
  CancelOutcome cancelIfIdle() {
    if (!lock.tryLock())
      return CancelOutcome.BUSY;
    try {
      return rollbackAndClose() ? CancelOutcome.CANCELLED : CancelOutcome.ALREADY_CLOSED;
    } finally {
      lock.unlock();
    }
  }

  /**
   * Must be called holding {@link #lock}.
   * <p>
   * Only ever rolls back {@link #transaction}, which is null for an externally-managed session (issue #7403), so
   * a connection that drops, an idle sweep that gives up and a server that stops all leave the caller's
   * transaction exactly where the caller left it: still open, still theirs to commit or roll back over HTTP,
   * still on the HTTP session's own idle budget.
   */
  private boolean rollbackAndClose() {
    if (closed)
      return false;
    closed = true;

    if (transaction != null) {
      DatabaseContext.INSTANCE.init(database, transaction);
      try {
        database.rollback();
      } catch (final Exception e) {
        // The session is being torn down; a rollback that cannot run leaves nothing further to do here.
      } finally {
        DatabaseContext.INSTANCE.removeContext(database.getDatabasePath());
        transaction = null;
      }
    }
    return true;
  }

  private void requireOpen() {
    if (closed)
      throw new IllegalStateException("Insert session '" + id + "' is closed");
  }

  /**
   * Runs {@code work} inside a transaction of its own and returns the tallies of the attempt that COMMITTED.
   * <p>
   * {@link com.arcadedb.database.Database#transaction(com.arcadedb.database.Database.TransactionScope)} re-runs
   * its block up to {@code arcadedb.txRetries} times when the commit hits a transient conflict, and this engine
   * conflicts at page granularity, so under concurrent load that is an ordinary outcome rather than an exotic
   * one. Every attempt therefore gets a FRESH {@link ChunkCounts}: a single accumulator shared across attempts
   * counts every row of every attempt, so a chunk that landed once, correctly, on the second try would be
   * acknowledged with twice its true {@code inserted} and a duplicate entry per {@code errors} row - and a
   * bulk-load protocol whose whole value is a trustworthy acknowledgement cannot afford that. The tallies of the
   * abandoned attempts are dropped with the transaction that produced them.
   */
  private ChunkCounts inOwnTransaction(final Consumer<ChunkCounts> work) {
    final ChunkCounts[] committed = new ChunkCounts[1];
    database.transaction(() -> {
      final ChunkCounts attempt = new ChunkCounts(concealErrors.getAsBoolean());
      committed[0] = attempt;
      work.accept(attempt);
    });
    return committed[0];
  }

  private void applyRows(final JSONArray records, final int rows, final ChunkCounts counts) {
    // The entry of the chunk (issues #9774, #9838), published by applyChunk in every mode
    final RunningQuery entry = RunningQuery.current();
    for (int i = 0; i < rows; i++) {
      if (entry != null)
        entry.checkNotTerminated("insert chunk");
      applyRowCounting(records, i, counts);
    }
  }

  /**
   * {@link #applyRow} with its outcome tallied: a row that cannot be applied is counted, never thrown, so the
   * rest of the chunk still goes in.
   * <p>
   * <b>The invariant this rests on</b> (issue #7467): a row reported here as not written must not be in the
   * transaction the chunk goes on to commit. That is not the caller's to arrange - the row's work is already in
   * the shared transaction by the time the exception reaches this frame - it is the engine's, and
   * {@code LocalDatabase.createRecordNoLock} keeps it: a create whose indexing refuses the record takes the
   * record body, the bucket delta, the cache entry and the index entries added before the refusal back out
   * before the exception leaves. Until it did, a duplicate key was tallied CONFLICT here and committed anyway,
   * leaving a record that exists in the bucket, is absent from the unique index that was supposed to forbid it,
   * and was acknowledged to the client as not written.
   * <p>
   * Only the modes that share ONE transaction across rows rely on that. {@code PER_ROW} calls {@link #applyRow}
   * directly, so a failing row rolls its own transaction back and needs no engine guarantee at all.
   */
  private void applyRowCounting(final JSONArray records, final int rowIndex, final ChunkCounts counts) {
    try {
      applyRow(records.getJSONObject(rowIndex), rowIndex, counts);
    } catch (final DuplicatedKeyException e) {
      // Reaches here only from the modes that report a duplicate rather than absorb it.
      counts.conflict(rowIndex, e);
    } catch (final QueryTerminatedException e) {
      // The chunk was asked to stop: not a failure of this row, and not one to tally and go on past (issue #9774)
      throw e;
    } catch (final Exception e) {
      counts.fail(rowIndex, e);
    }
  }

  /**
   * Applies one record under the session's conflict mode. Throws for a row that could not be applied; the
   * caller decides how that is tallied. A {@link DuplicatedKeyException} that escapes is one the mode wants
   * reported as a {@code CONFLICT}.
   */
  private void applyRow(final JSONObject record, final int rowIndex, final ChunkCounts counts) {
    final String typeName = record.getString(CLASS_KEY, options.targetType);
    if (typeName == null || typeName.isBlank())
      throw new IllegalArgumentException(
          "Record " + rowIndex + " has no type: set '@class' on it or 'targetType' in the start frame options");

    final DocumentType type = database.getSchema().getType(typeName);
    final boolean isEdge = type instanceof EdgeType;
    final Map<String, Object> properties = record.toMap();
    properties.remove(CLASS_KEY);

    String from = null;
    String to = null;
    if (isEdge) {
      from = firstNonBlank(record.getString(FROM_KEY, null), record.getString(OUT_KEY, null));
      to = firstNonBlank(record.getString(TO_KEY, null), record.getString(IN_KEY, null));
      if (from == null || to == null)
        throw new IllegalArgumentException(
            "Edge record " + rowIndex + " of type '" + typeName + "' needs both '@from' and '@to' (or 'out' and 'in')");

      properties.remove(FROM_KEY);
      properties.remove(TO_KEY);
      properties.remove(OUT_KEY);
      properties.remove(IN_KEY);

      warnAboutEdgeEndpointUpdateColumns(typeName);
    }

    // An update or ignore matches by key, and a null key matches nothing: inserting the row would write a keyless record on
    // every send, which a UNIQUE index does not stop. Refused as a Cypher MERGE on a null property is, and as gRPC's
    // InsertStream refuses it (issue #13240). Checked before the dry run stops, so a dry run reports it too.
    if (options.conflictMode == InsertSessionOptions.ConflictMode.UPDATE
        || options.conflictMode == InsertSessionOptions.ConflictMode.IGNORE) {
      final String missingKey = missingKeyColumn(properties);
      if (missingKey != null) {
        counts.missingKey(rowIndex, missingKey, options.conflictMode);
        return;
      }
    }

    // A dry run parses and validates the row - the type, the endpoints, the key - and stops here, so `received` counts it
    // and nothing else does. Same as gRPC's validate_only.
    if (options.validateOnly)
      return;

    try {
      switch (options.conflictMode) {
      case UPDATE -> {
        if (counts.upserted(updateExisting(type, properties)))
          return;
      }
      case IGNORE -> {
        if (findByKey(type, properties) != null) {
          counts.ignored++;
          return;
        }
      }
      case ERROR, ABORT -> {
        // With key columns the conflict is found on the row that caused it rather than left to the engine,
        // which reports it only where the transaction commits.
        // The "index" the exception names is the session's key, which reads as such: "Keyed on [name]".
        final RID taken = findByKey(type, properties);
        if (taken != null)
          throw new DuplicatedKeyException(typeName + " on " + options.keyColumns, keyValues(properties), taken);
      }
      }

      counts.inserted(insert(type, typeName, properties, from, to));
    } catch (final DuplicatedKeyException dup) {
      switch (options.conflictMode) {
      case IGNORE -> counts.ignored++;
      // A concurrent writer landed this key after the lookup above; the index proves it exists now, so update
      // it rather than lose the row. If the match is gone again (a transient window), or a third writer races
      // the retry too, it is a retriable CONFLICT. Anything else is a real failure, not a conflict.
      case UPDATE -> {
        if (!counts.upserted(updateExisting(type, properties)))
          throw dup;
      }
      case ERROR, ABORT -> throw dup;
      }
    }
  }

  /**
   * @return {@code true} when the record was created, {@code false} when a before-create listener vetoed it: the engine's answer,
   * which {@code save()} and {@code newEdge()} do not give, so a refused row is not counted as written (issue #10084)
   */
  private boolean insert(final DocumentType type, final String typeName, final Map<String, Object> properties,
      final String from, final String to) {
    if (type instanceof EdgeType) {
      final Vertex fromVertex = database.lookupByRID(database.newRID(from), false).asVertex(false);
      // The properties go INTO the creation rather than into a save() after it (issue #7467). newEdge() sets
      // them on the edge before its save() and links the two vertices' edge lists after, so a unique index that
      // refuses one of them refuses the CREATE - which LocalDatabase now undoes whole. Created and then updated,
      // the refusal arrived at the update, leaving a property-less edge already wired into both vertices and
      // acknowledged to the client as not written.
      return database.getGraphEngine().newEdgeReportingVeto(fromVertex, typeName, database.newRID(to), properties) != null;
    }

    if (type instanceof VertexType) {
      final MutableVertex vertex = database.newVertex(typeName);
      setProperties(vertex, properties);
      return vertex.saveReportingVeto();
    }

    final MutableDocument document = database.newDocument(typeName);
    setProperties(document, properties);
    return document.saveReportingVeto();
  }

  /**
   * Sets the properties of a row on a new record. {@link MutableDocument#set(Map)} skips EVERY {@code @}-prefixed key as foreign
   * metadata, but only the record's own metadata names ({@code @rid}, {@code @type}...) are: any other {@code @}-prefixed name
   * ({@code @special}) is an ordinary property, as the gRPC inserts and the JSONL import keep it. Setting each name through the
   * positional setter keeps those and still leaves the reserved ones out, which that setter would refuse (issue #15234).
   */
  private static void setProperties(final MutableDocument record, final Map<String, Object> properties) {
    for (final Map.Entry<String, Object> property : properties.entrySet())
      if (!MutableDocument.isReservedName(property.getKey()))
        record.set(property.getKey(), property.getValue());
  }

  /**
   * Matches an existing record of {@code type} on the session's key columns and merges the incoming values
   * onto it: the {@code updateColumnsOnConflict} when the session names some, every non-key property sent
   * otherwise. A property whose incoming value is absent or null is left as it is, so nothing can be nulled
   * through this path. An edge's endpoints are never rewritten - {@code set()} would bypass the graph engine's
   * edge-list bookkeeping - which needs no check here: {@link #applyRow} strips {@code @from}/{@code @to} and
   * {@code out}/{@code in} out of {@code properties} before this runs, so naming them in
   * {@code updateColumnsOnConflict} finds no value and is skipped like any absent column. The same rules as
   * gRPC's {@code applyConflictUpdates}.
   *
   * @return {@link UpsertOutcome#NO_MATCH} when no record matched, in which case the caller inserts. A veto is not "no match", or
   * the caller would insert a second record for the key (issue #10084)
   */
  private UpsertOutcome updateExisting(final DocumentType type, final Map<String, Object> properties) {
    try (final ResultSet rs = lookupByKey(type, properties)) {
      if (!rs.hasNext())
        return UpsertOutcome.NO_MATCH;

      final Result match = rs.next();
      if (!match.isElement())
        return UpsertOutcome.NO_MATCH;

      final MutableDocument existing = match.getElement().get().asDocument().modify();
      // The upsert writes the client's values, not values computed from the record read: no stale-read refusal (#8610)
      existing.clearBasedOnStaleRead();

      final boolean mergeAll = options.updateColumnsOnConflict.isEmpty();
      final Iterable<String> columns = mergeAll ? properties.keySet() : options.updateColumnsOnConflict;
      for (final String column : columns) {
        // The record's metadata is not a property; any other @-prefixed name is (issue #15234)
        if (MutableDocument.isReservedName(column))
          continue;
        if (mergeAll && options.keyColumnSet.contains(column))
          continue;
        final Object value = properties.get(column);
        if (value == null)
          continue;
        existing.set(column, value);
      }
      // an update a BeforeRecordUpdateListener vetoed is not counted as one
      return existing.saveReportingVeto() ? UpsertOutcome.UPDATED : UpsertOutcome.VETOED;
    }
  }

  /**
   * @return the first of the session's key columns the row leaves absent or null, the value the key lookup would bind, or
   * {@code null} when every key column has a value (issue #13240). A composite key with any part null is as unmatchable as a
   * single null key.
   */
  private String missingKeyColumn(final Map<String, Object> properties) {
    for (final String key : options.keyColumns)
      if (properties.get(key) == null)
        return key;
    return null;
  }

  /** @return the record of {@code type} carrying this row's key values, or {@code null} when there is none */
  private RID findByKey(final DocumentType type, final Map<String, Object> properties) {
    if (options.keyColumns.isEmpty())
      return null;
    try (final ResultSet rs = lookupByKey(type, properties)) {
      return rs.hasNext() ? rs.next().getIdentity().orElse(null) : null;
    }
  }

  /**
   * {@code SELECT FROM type WHERE k1 = ? AND k2 = ?} on the session's key columns. Identifiers are
   * backtick-quoted so a client-supplied name cannot inject SQL; the values stay parameters, each one as its column STORES it
   * ({@link #storedValue}).
   */
  private ResultSet lookupByKey(final DocumentType type, final Map<String, Object> properties) {
    final List<String> keys = options.keyColumns;
    final StringBuilder sql = new StringBuilder("SELECT FROM ").append(Identifier.quote(type.getName())).append(" WHERE ");
    final Object[] params = new Object[keys.size()];
    for (int i = 0; i < params.length; i++) {
      final String key = keys.get(i);
      if (i > 0)
        sql.append(" AND ");
      sql.append(Identifier.quote(key)).append(" = ?");

      final Object value = properties.get(key);
      final Property property = value == null ? null : type.getPolymorphicPropertyIfExists(key);
      params[i] = property == null ? value : storedValue(value, property);
    }
    return database.query("sql", sql.toString(), params);
  }

  /**
   * The value of a key column as the column holds it, which is what a key lookup has to compare. The insert applies the declared
   * type of each column to the value it writes: a DATETIME keeps milliseconds, a DATETIME_SECOND seconds, a DATETIME_MICROS
   * microseconds. A key looked up as the row sent it, a timestamp with nanoseconds, equals no stored value, so an upsert or an ignore
   * of a row stored already did not find it and inserted it again on every send (issue #15235). Same as the gRPC inserts.
   * <p>
   * The property is read from the schema for every row, as the insert reads it: a session outlives the schema it started with.
   */
  private Object storedValue(final Object value, final Property property) {
    try {
      return Type.convert(database, value, property.getType().getJavaImplementation(database), property);
    } catch (final RuntimeException e) {
      // A value the column cannot hold matches nothing, and the insert that follows refuses it with the engine's own message
      return value;
    }
  }

  private String keyValues(final Map<String, Object> properties) {
    final List<String> keys = options.keyColumns;
    final Object[] values = new Object[keys.size()];
    for (int i = 0; i < values.length; i++)
      values[i] = properties.get(keys.get(i));
    return Arrays.toString(values);
  }

  /**
   * Tells the operator, once per session, that the endpoints named in {@code updateColumnsOnConflict} are not
   * going to be rewritten, rather than dropping them silently. Same warning gRPC logs for an edge target.
   */
  private void warnAboutEdgeEndpointUpdateColumns(final String typeName) {
    if (warnedEdgeEndpointUpdateColumns || options.conflictMode != InsertSessionOptions.ConflictMode.UPDATE)
      return;
    if (!options.updateColumnsOnConflict.contains(OUT_KEY) && !options.updateColumnsOnConflict.contains(IN_KEY))
      return;
    warnedEdgeEndpointUpdateColumns = true;
    LogManager.instance().log(this, Level.WARNING,
        "/ws insert session %s: upsert on edge type '%s' ignores 'out'/'in' in updateColumnsOnConflict (edge endpoints cannot be re-pointed by an upsert)",
        id, typeName);
  }

  private static String firstNonBlank(final String first, final String second) {
    if (first != null && !first.isBlank())
      return first;
    return second != null && !second.isBlank() ? second : null;
  }

  /** What an upsert by key did: a veto is not "no match", or the caller would insert a second record for the key. */
  private enum UpsertOutcome {NO_MATCH, UPDATED, VETOED}

  /** Per-chunk tallies, the shape of the gRPC {@code BatchAck} counters. */
  private static final class ChunkCounts {
    private final boolean   concealErrors;
    // WHETHER A SERVER FAULT OF THIS CHUNK WAS LOGGED WITH ITS STACK TRACE ALREADY: THE NEXT ONES ARE LOGGED WITHOUT
    private       boolean   serverFaultTraced;
    private       JSONArray errors = new JSONArray();
    private       long      inserted;
    private       long      updated;
    private       long      ignored;
    private       long      failed;
    private       boolean   wholeChunkFailed;

    private ChunkCounts(final boolean concealErrors) {
      this.concealErrors = concealErrors;
    }

    /**
     * Counts the outcome of an upsert by key, answering whether a record matched (so nothing is to be inserted). A write a
     * listener vetoed is counted as ignored: the row was refused on purpose, not applied and not failed (issue #10084).
     */
    private boolean upserted(final UpsertOutcome outcome) {
      switch (outcome) {
      case UPDATED -> updated++;
      case VETOED -> ignored++;
      case NO_MATCH -> {
        return false;
      }
      }
      return true;
    }

    /** Counts a create, which a {@code BeforeRecordCreateListener} may have vetoed (issue #10084). */
    private void inserted(final boolean created) {
      if (created)
        inserted++;
      else
        ignored++;
    }

    /** Adds the tallies of a committed attempt to the chunk's running totals. */
    private void absorb(final ChunkCounts other) {
      inserted += other.inserted;
      updated += other.updated;
      ignored += other.ignored;
      failed += other.failed;
      for (final Object error : other.errors)
        errors.put(error);
    }

    private void fail(final int rowIndex, final Exception e) {
      failed++;
      errors.put(error(rowIndex, codeOf(e), e));
    }

    /**
     * A row refused because a key column it is matched on is absent or null: the {@code MISSING_KEY} code of the gRPC
     * {@code InsertError}, with {@code field} naming the column (issue #13240).
     */
    private void missingKey(final int rowIndex, final String column, final InsertSessionOptions.ConflictMode mode) {
      failed++;
      final JSONObject error = error(rowIndex, "MISSING_KEY", new IllegalArgumentException(
          "Key column '" + column + "' is null or absent: conflictMode '" + mode.name().toLowerCase(Locale.ROOT)
              + "' matches records by keyColumns and a null key matches none, so the row is refused"));
      error.put("field", column);
      errors.put(error);
    }

    /** A row refused because its key is already taken: the {@code CONFLICT} code of the gRPC {@code InsertError}. */
    private void conflict(final int rowIndex, final DuplicatedKeyException e) {
      failed++;
      errors.put(error(rowIndex, "CONFLICT", e));
    }

    /**
     * A duplicate the engine reported on a commit rather than on a row is still a conflict, not a server fault. Nor is a
     * refusal by a node that is not the leader and names the one that is: {@code NOT_LEADER}, which tells a client to
     * send the load to {@code leaderAddress} rather than report a broken server (issue #9868).
     */
    private static String codeOf(final Exception e) {
      if (e instanceof DuplicatedKeyException)
        return "CONFLICT";
      return ServerIsNotTheLeaderException.redirectIn(e) != null ? "NOT_LEADER" : "DB_ERROR";
    }

    /**
     * A failure that belongs to the chunk's transaction rather than to any one row: nothing in the chunk is
     * durable, so the per-row tallies are replaced instead of added to. Reported with {@code rowIndex} -1, the
     * "not applicable" value the gRPC {@code InsertError} contract uses for the same case.
     */
    private void resetToWholeChunkFailure(final int rows, final Exception e) {
      inserted = 0;
      updated = 0;
      ignored = 0;
      failed = rows;
      wholeChunkFailed = true;
      errors = new JSONArray();
      errors.put(error(-1, codeOf(e), e));
    }

    /**
     * One {@code errors} entry. The code and the exception class are what a client branches on and stay; the message is
     * the engine's text - for a conflict, the key VALUES the row carried - and production mode conceals it, logging it at
     * {@code FINE} when the client caused it, as a bulk load can refuse thousands of rows by design (issue #8749). A
     * server fault is logged with its stack trace once per chunk: a chunk whose every row fails for the same server-side
     * reason must not write a trace per row.
     */
    private JSONObject error(final int rowIndex, final String code, final Exception e) {
      final JSONObject error = new JSONObject();
      error.put("rowIndex", rowIndex);
      error.put("code", code);
      final boolean traceServerFault = !serverFaultTraced;
      if (concealErrors && ErrorCategory.of(e) == ErrorCategory.SERVER)
        serverFaultTraced = true;
      error.put("message", ErrorConcealment.clientMessage(concealErrors, WebSocketInsertSession.class, "/ws insert row " + rowIndex,
          e.getMessage() != null ? e.getMessage() : e.toString(), e, Level.FINE, traceServerFault));
      error.put("exception", e.getClass().getName());
      putLeaderAddress(error, e);
      return error;
    }
  }

  /**
   * Adds {@code leaderAddress} to {@code json} when {@code e} is a leader refusal that names the leader (issue #9868). A
   * field of its own rather than a sentence in the message: the message is concealed in production mode, and the
   * exception's {@code getMessage()} never carried the address anyway. The address is the one the HTTP handler and the
   * gRPC trailers already hand out for the same refusal, so it reveals nothing those do not.
   */
  static void putLeaderAddress(final JSONObject json, final Throwable e) {
    final ServerIsNotTheLeaderException refusal = ServerIsNotTheLeaderException.redirectIn(e);
    if (refusal != null)
      json.put("leaderAddress", refusal.getLeaderAddress());
  }
}
