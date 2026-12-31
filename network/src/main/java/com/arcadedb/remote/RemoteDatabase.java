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
package com.arcadedb.remote;

import com.arcadedb.ContextConfiguration;
import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.BasicDatabase;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseRID;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.database.RID;
import com.arcadedb.database.Record;
import com.arcadedb.database.TransactionRetryPolicy;
import com.arcadedb.database.async.ErrorCallback;
import com.arcadedb.database.async.OkCallback;
import com.arcadedb.exception.ArcadeDBException;
import com.arcadedb.exception.DatabaseIsClosedException;
import com.arcadedb.exception.DatabaseOperationException;
import com.arcadedb.exception.DuplicatedKeyException;
import com.arcadedb.exception.NeedRetryException;
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.exception.RecordVetoedException;
import com.arcadedb.exception.TransactionException;
import com.arcadedb.log.LogManager;
import com.arcadedb.query.facet.FacetResults;
import com.arcadedb.query.sql.executor.InternalResultSet;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultInternal;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.query.sql.parser.Identifier;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.EdgeType;
import com.arcadedb.schema.Property;
import com.arcadedb.schema.Type;
import com.arcadedb.schema.VertexType;
import com.arcadedb.serializer.BinarySerializer;
import com.arcadedb.engine.timeseries.LineProtocolWriter;
import com.arcadedb.remote.timeseries.TimeSeriesBucket;
import com.arcadedb.remote.timeseries.TimeSeriesLatestResult;
import com.arcadedb.remote.timeseries.TimeSeriesPoint;
import com.arcadedb.remote.timeseries.TimeSeriesQuery;
import com.arcadedb.remote.timeseries.TimeSeriesQueryResult;
import com.arcadedb.remote.timeseries.TimeSeriesWriteSummary;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONException;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.utility.Pair;
import com.arcadedb.utility.RetryBackoff;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.net.URLEncoder;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.ListIterator;
import java.util.Locale;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import java.util.logging.Level;

import static com.arcadedb.schema.Property.CAT_PROPERTY;

/**
 * Remote Database implementation. It's not thread safe. For multi-thread usage create one instance of RemoteDatabase
 * per thread.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public class RemoteDatabase extends RemoteHttpComponent implements BasicDatabase {
  /**
   * Media type of the HTTP streaming query encoding (issue #7306), sent in {@code Accept} to select it. The
   * server keeps answering the buffered {@code application/json} body to anything else, which is what let this
   * be added without changing a single existing response.
   * <p>
   * Deliberately duplicated as {@code NdJsonResultStream.CONTENT_TYPE} in the {@code server} module: this module
   * cannot depend on it. Change one and you must change the other, or this driver stops selecting the encoding
   * and silently falls back to the buffered body.
   */
  public static final String NDJSON_CONTENT_TYPE = "application/x-ndjson";

  public static final String ARCADEDB_SESSION_ID = "arcadedb-session-id";

  /** The longest an interrupted thread waits for the answer of the rollback it still sends, see {@link #rollback()}. */
  private static final long INTERRUPTED_ROLLBACK_TIMEOUT_MS = 5_000L;

  /**
   * Response header the server sets when the session transaction a request ran in published a COMMIT while that
   * request was executing (issue #8062). Deliberately duplicated as
   * {@code DatabaseAbstractHandler.SESSION_PARTIAL_COMMIT} in the {@code server} module: this module cannot
   * depend on it. Change one and you must change the other, or this driver stops seeing the signal and silently
   * goes back to replaying a block whose earlier half is already durable.
   */
  public static final String ARCADEDB_SESSION_PARTIAL_COMMIT = "arcadedb-session-partial-commit";

  /**
   * Response header the server sets when the request ended the session it named (issue #8618): a failed commit that
   * carries it leaves nothing for this driver to release. Deliberately duplicated as
   * {@code DatabaseAbstractHandler.SESSION_CLOSED} in the {@code server} module, which this module cannot depend on.
   */
  public static final String ARCADEDB_SESSION_CLOSED = "arcadedb-session-closed";

  private final    String                               databaseName;
  // The name as it is written into a request path: the name never changes, so it is encoded once and not on every request
  private final    String                               databaseSegment;
  private          BinarySerializer                     serializer;
  private          String                               sessionId;
  private          Database.TRANSACTION_ISOLATION_LEVEL transactionIsolationLevel =
      Database.TRANSACTION_ISOLATION_LEVEL.READ_COMMITTED;
  private final    RemoteSchema                         schema                    = new RemoteSchema(this);
  private          boolean                              open                      = true;
  // Records created inside the current transaction. If the transaction is rolled back (explicitly or by a commit that
  // provably did not land), their server-assigned RID no longer exists, so the identity is reset to provisional letting the
  // same in-memory object be cleanly re-inserted in a later transaction, matching the embedded engine (issue #4562). A commit
  // whose outcome is unknown keeps them (issue #11541).
  protected final  List<MutableDocument>                txCreatedRecords          = new ArrayList<>();
  private          RemoteTransactionExplicitLock        explicitLock;
  private          int                                  cachedHashCode            = 0;
  private volatile ParsedPropertyTypes                  lastParsedPropertyTypes;
  private volatile ReadConsistency                      readConsistency           = ReadConsistency.EVENTUAL;
  private final    AtomicLong                           lastCommitIndex           = new AtomicLong(-1L);
  // #8062: set - and only ever set, never cleared by a response - when the server answers a request made inside
  // the CURRENT transaction with the ARCADEDB_SESSION_PARTIAL_COMMIT header. Reset by begin(), which is where
  // every client-managed transaction starts. Read by transaction()'s retry loop, which must not replay a block
  // whose earlier half the server already made durable.
  private volatile boolean                              sessionPartiallyCommitted;
  private volatile int                                  electionRetryCount;
  private volatile long                                 electionRetryDelayMs;

  public RemoteDatabase(final String server, final int port, final String databaseName, final String userName,
                        final String userPassword) {
    this(server, port, databaseName, userName, userPassword, new ContextConfiguration());
  }

  public RemoteDatabase(final String server, final int port, final String databaseName, final String userName,
                        final String userPassword, final ContextConfiguration configuration) {
    super(server, port, userName, userPassword, configuration);
    this.databaseName = databaseName;
    this.databaseSegment = pathSegment(databaseName);
    // Issue #7163: no longer wrapped in a catch that logged and carried on with a NULL serializer. An
    // unresolvable arcadedb.dateImplementation now fails the construction with a ConfigurationException naming
    // the class, which is the better of the two: the degraded path only deferred the failure to the first
    // record this database tried to serialize, as a NullPointerException with nothing to say about the cause.
    this.serializer = new BinarySerializer(configuration);
    this.electionRetryCount = configuration.getValueAsInteger(GlobalConfiguration.HA_CLIENT_ELECTION_RETRY_COUNT);
    this.electionRetryDelayMs = configuration.getValueAsLong(GlobalConfiguration.HA_CLIENT_ELECTION_RETRY_DELAY_MS);
  }

  @Override
  public String getName() {
    return databaseName;
  }

  @Override
  public String getDatabasePath() {
    return protocol + "://" + currentServer + ":" + currentPort + "/" + databaseName;
  }

  @Override
  public long getSize() {
    checkDatabaseIsOpen();
    try (final ResultSet resultSet = commandUncounted("sql", "select size from schema:database", null)) {
      final Result result = resultSet.nextIfAvailable();
      if (result != null)
        return (long) Type.convert(null, result.getProperty("size"), Long.class);
      return 0L;
    }
  }

  @Override
  public boolean isOpen() {
    return open;
  }

  @Override
  public RemoteSchema getSchema() {
    return schema;
  }

  @Override
  public void close() {
    super.close();
    setSessionId(null);
    open = false;
  }

  /**
   * Goes through {@code httpCommand} like {@link RemoteServer#drop}, for its election retry, failover and typed exceptions.
   */
  @Override
  public void drop() {
    checkDatabaseIsOpen();
    httpCommand("POST", null, "server", null, "drop database " + databaseName, null, true, true, null);
    close();
  }

  @Override
  public MutableDocument newDocument(final String typeName) {
    checkDatabaseIsOpen();
    if (typeName == null)
      throw new IllegalArgumentException("Type is null");

    // Issue #12190: as the embedded API, a vertex or edge type is refused here. Not checked, save() ran INSERT INTO <type>,
    // which on a vertex type created a vertex. The kind is the one of the cached schema: the server stays the authority for a
    // type another client recreated as a different kind since
    final DocumentType type = getSchema().getType(typeName);
    if (type instanceof VertexType || type instanceof EdgeType)
      throw new IllegalArgumentException("Cannot create a document of type '" + typeName + "' because is not a document type");

    return new RemoteMutableDocument(this, typeName);
  }

  @Override
  public int hashCode() {
    if (cachedHashCode == 0 && getDatabasePath() != null)
      cachedHashCode = getDatabasePath().hashCode();
    return cachedHashCode;
  }

  @Override
  public RemoteMutableVertex newVertex(final String typeName) {
    checkDatabaseIsOpen();
    if (typeName == null)
      throw new IllegalArgumentException("Type is null");

    // Issue #12190: the embedded API's refusal, instead of the ClassCastException of RemoteMutableVertex's cast
    if (!(getSchema().getType(typeName) instanceof VertexType))
      throw new IllegalArgumentException("Cannot create a vertex of type '" + typeName + "' because is not a vertex type");

    return new RemoteMutableVertex(this, typeName);
  }

  @Override
  public void transaction(final TransactionScope txBlock) {
    transaction(txBlock, true, configuration.getValueAsInteger(GlobalConfiguration.TX_RETRIES), null, null);
  }

  @Override
  public boolean transaction(final TransactionScope txBlock, final boolean joinCurrentTransaction) {
    return transaction(txBlock, joinCurrentTransaction,
        configuration.getValueAsInteger(GlobalConfiguration.TX_RETRIES), null,
        null);
  }

  @Override
  public boolean transaction(final TransactionScope txBlock, final boolean joinCurrentTransaction, final int attempts) {
    return transaction(txBlock, joinCurrentTransaction, attempts, null, null);
  }

  @Override
  public boolean transaction(final TransactionScope txBlock, final boolean joinCurrentTransaction, int attempts,
                             final OkCallback ok, final ErrorCallback error) {
    checkDatabaseIsOpen();
    if (txBlock == null)
      throw new IllegalArgumentException("Transaction block is null");

    ArcadeDBException lastException = null;

    if (attempts < 1)
      attempts = 1;

    final TransactionRetryPolicy retryPolicy = TransactionRetryPolicy.fromClient();

    for (int retry = 0; retry < attempts; ++retry) {
      boolean createdNewTx = true;
      // #10135: a session that was open before this attempt belongs to the caller, whatever happens below - joined, or
      // refused by begin() ("Transaction already begun") when not joining
      final boolean callerTxActive = isTransactionActive();
      try {
        if (joinCurrentTransaction && callerTxActive)
          createdNewTx = false;
        else
          begin();

        txBlock.execute();

        if (createdNewTx)
          commit();

        if (ok != null)
          ok.call();

        return createdNewTx;

      } catch (final NeedRetryException | DuplicatedKeyException e) {
        // #661 (issue #7030 ported the guard here from LocalDatabase.transaction()): when we joined a
        // transaction owned by the caller (createdNewTx == false) we must NOT retry here. The retry would
        // re-run the block inside the caller's still-open transaction, which then accumulates the partial
        // effects of the failed attempt on top of the ones the caller made before the call, without ever
        // being told; and re-running against the same conflicted state cannot succeed anyway. Propagate the
        // exception so the real transaction owner retries the whole logical unit with fresh bindings.
        if (!createdNewTx)
          throw e;

        // RETRY
        lastException = e;
        // Sampled BEFORE the rollback below: that rollback is itself an HTTP send, and although
        // captureResponseHeaders only ever latches the flag ON, reading it first keeps the verdict this loop
        // acts on the one that describes the attempt that just failed.
        final boolean partiallyCommitted = sessionPartiallyCommitted;
        // Close the server-side transaction before the next attempt: leaving it open keeps its locks until the
        // server times it out, so attempt N+1 would contend with the locks of attempt N and be MORE likely to
        // need a retry, not less (issue #7030). A failure raised by commit() has already ended the session
        // (commit() releases a session the server still holds and clears the id in its finally, issue #8618), so
        // this only fires when the block itself failed.
        rollbackQuietly();
        setSessionId(null);
        // The tx (server-side) is gone: reset records created in it so a retry/re-save inserts cleanly (issue #4562)
        resetCreatedRecordsIdentity();

        if (error != null)
          error.call(e);

        // #8062: the third loop of this shape, after LocalDatabase.transaction() and
        // DatabaseAsyncTransaction.executeTransaction() (issue #7916). A block that already published part of
        // its work cannot be re-run - the rollback above could not take that part back, and a second pass would
        // apply it twice and then report clean success. The commit came from a statement with an explicit batch
        // boundary (UPDATE/DELETE/MOVE VERTEX ... BATCH n), which re-begins straight after, so nothing this
        // client holds - not the session id, not isTransactionActive() - can see that it happened. The server
        // says so instead, in the ARCADEDB_SESSION_PARTIAL_COMMIT response header, which is
        // TransactionContext.isPartiallyCommitted() evaluated where the transaction actually lives. The conflict
        // goes to the caller, who is the only one who knows how to compensate for the half that stands.
        if (partiallyCommitted) {
          LogManager.instance().log(this, Level.WARNING,
              "Transaction block on remote database '%s' committed part of its work before failing (a statement with "
                  + "a BATCH boundary): NOT retrying, because replaying it would apply the already durable half a "
                  + "second time. Propagating %s to the caller",
              null, databaseName, e.getClass().getSimpleName());
          throw e;
        }

        // #4959, ported from LocalDatabase.transaction(): a genuine duplicate is deterministic and fails identically on
        // every attempt. Only racing a commit that landed between attempts can succeed on a retry, and one retry per key is
        // enough to tell (#14189): fail fast instead of burning the remaining attempts and their pauses (issue #8617). The client policy
        // keeps retrying a node-bound refusal: the next attempt can reach another node. Shared with every retry loop (#10759)
        if (!retryPolicy.mayRetry(e))
          throw e;

        if (retry + 1 < attempts)
          pauseBeforeRetry(retry, e);

      } catch (final Throwable e) {
        // Same as above: the transaction this attempt left open on the server is never going to be committed,
        // so release it now instead of holding its locks until the server-side timeout (issue #7030).
        // #10135: but only when this call OPENED it. A call that joined the caller's transaction owns nothing, and
        // rolling it back here would discard the caller's earlier work and drop its session, so its next request
        // would run outside any transaction. The same ownership rule the retryable arm above applies. Throwable, not
        // Exception: an Error thrown by a block this call opened must release the server-side transaction too. Best
        // effort for an OutOfMemoryError or StackOverflowError: rollbackQuietly() swallows its own failure.
        if (!callerTxActive) {
          rollbackQuietly();
          setSessionId(null);
          resetCreatedRecordsIdentity();
        }

        if (error != null)
          error.call(e);

        throw e;
      }
    }

    throw lastException;
  }

  /**
   * Waits before the next attempt of {@link #transaction(TransactionScope, boolean, int, OkCallback, ErrorCallback)}
   * (issue #8617). The pause is the exponential backoff with full jitter {@code LocalDatabase.transaction()} applies
   * ({@link RetryBackoff}: {@code arcadedb.txRetryDelayBase} doubling up to {@code arcadedb.txRetryDelay}), stretched to
   * the {@code Retry-After} the server sent with the refusal, if any, bounded by
   * {@code arcadedb.network.retryAfterMaxWait} and spread by a random tenth of it. Retrying at once spent the whole
   * budget within a few milliseconds against a node that had said when to come back, and ran transport failures (gRPC's
   * {@code UNAVAILABLE}) back to back.
   * <p>
   * The worst case a refused {@code begin()} or {@code commit()} adds is {@code attempts - 1} pauses of at most 1.1 times
   * {@code retryAfterMaxWait}: both calls send their request once, outside the election retry loop of {@code httpCommand}.
   * <p>
   * An interrupt ends the retries: the exception of the attempt that just failed is the answer, and the interrupt flag is
   * restored for the caller.
   */
  private void pauseBeforeRetry(final int attempt, final ArcadeDBException cause) {
    final long delayMs = Math.max(
        RetryBackoff.delayMs(attempt, configuration.getValueAsInteger(GlobalConfiguration.TX_RETRY_DELAY_BASE),
            configuration.getValueAsInteger(GlobalConfiguration.TX_RETRY_DELAY)), retryAfterPauseMs(cause));
    if (delayMs <= 0)
      return;

    LogManager.instance()
        .log(this, Level.FINE, "Waiting %d ms before retrying the transaction on remote database '%s' (attempt=%d cause=%s)",
            null, delayMs, databaseName, attempt + 1, cause.getClass().getSimpleName());
    try {
      sleepBeforeRetry(delayMs);
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
      throw cause;
    }
  }

  /**
   * Sleeps the pause computed before the next attempt of
   * {@link #transaction(TransactionScope, boolean, int, OkCallback, ErrorCallback)}. Overridable so a test can record the
   * pauses instead of waiting them out.
   */
  protected void sleepBeforeRetry(final long delayMs) throws InterruptedException {
    Thread.sleep(delayMs);
  }

  public boolean isTransactionActive() {
    return getSessionId() != null;
  }

  @Override
  public int getNestedTransactions() {
    return isTransactionActive() ? 1 : 0;
  }

  @Override
  public RemoteTransactionExplicitLock acquireLock() {
    if (explicitLock == null)
      explicitLock = new RemoteTransactionExplicitLock(this);

    return explicitLock;
  }

  /**
   * Returns a builder for configuring a remote batch graph import.
   * The builder mirrors the server-side GraphBatch.Builder parameters.
   * <p>
   * The load travels over the same protocol as the connection it is started from: this class sends it as JSONL
   * to {@code POST /api/v1/batch}, while a subclass speaking another protocol overrides this method to return a
   * builder for its own loader - {@code RemoteGrpcDatabase} returns one backed by the {@code GraphBatchLoad}
   * streaming RPC (issue #6070). Every option below means the same thing either way.
   *
   * @return a new {@link RemoteGraphBatch.Builder}
   */
  public RemoteGraphBatch.Builder batch() {
    checkDatabaseIsOpen();
    return new RemoteGraphBatch.Builder(this);
  }

  @Override
  public void begin() {
    begin(transactionIsolationLevel);
  }

  @Override
  public void begin(final Database.TRANSACTION_ISOLATION_LEVEL isolationLevel) {
    checkDatabaseIsOpen();
    if (getSessionId() != null)
      throw new TransactionException("Transaction already begun");

    txCreatedRecords.clear();
    // #8062: a fresh transaction has published nothing yet. Cleared BEFORE the call, so the /begin response
    // cannot be answered against a stale verdict left by the transaction that came before it.
    resetSessionPartiallyCommitted();

    // For STICKY strategy: pin to a concrete cluster member before the HTTP call so
    // that begin, command, and commit all reach the same physical node. Prefer the
    // leader (already resolved from the cluster topology) to avoid an extra LB hop. The other strategies pin the transaction to the
    // server that answers the begin (see sendBegin()).
    if (getConnectionStrategy() == CONNECTION_STRATEGY.STICKY)
      setStickyTransactionServer(resolveStickyTargetServer());

    try {
      final JSONObject jsonRequest = new JSONObject().put("isolationLevel", isolationLevel);
      String payload = getRequestPayload(jsonRequest);

      HttpResponse<String> response = sendBegin(payload);

      if (response.statusCode() != 204) {
        final Exception detail = manageException(response, "begin transaction");

        // No transaction exists yet and nothing ran: a retryable refusal keeps its type for transaction()'s retry loop
        if (detail instanceof NeedRetryException retryable)
          throw retryable;

        throw new TransactionException("Error on transaction begin", detail);
      }

      captureResponseHeaders(response);
      setSessionId(response.headers().firstValue(ARCADEDB_SESSION_ID).orElse(null));
    } catch (final NeedRetryException e) {
      throw e;
    } catch (final TransactionException e) {
      // THE ONE THROWN ABOVE, WITH THE MAPPED FAILURE AS ITS CAUSE: NOT WRAPPED A SECOND TIME BY THE GENERIC CLAUSE (ISSUE #11387)
      throw e;
    } catch (final IOException e) {
      // A connection that could not even be established proves the begin never reached the server, the verdict gRPC's
      // UNAVAILABLE carries on the same call: retryable as well (issue #8617). Any other transport failure may have
      // left a session open on the server and stays a TransactionException, as a timeout does over gRPC.
      if (provablyNeverSent(e))
        throw new NeedRetryException("Error on transaction begin: the server could not be reached", e);
      throw new TransactionException("Error on transaction begin", e);
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new TransactionException("Error on transaction begin", e);
    } catch (final Exception e) {
      throw new TransactionException("Error on transaction begin", e);
    } finally {
      if (getSessionId() == null)
        setStickyTransactionServer(null);
    }
  }

  /**
   * Sends the begin request, moving to another server while it provably never reached one (issue #12615). No transaction exists
   * yet, so unlike a request inside one this may go to any live server. Only {@code httpCommand()} failed over before, so with the
   * server the client was connected to stopped, every {@code begin()} failed and nothing moved {@code currentServer} to a live node.
   * The FIXED strategy keeps to its server, as it does for every other request.
   * <p>
   * The next server is chosen the way {@code httpCommand()} chooses it ({@link #nextFailoverServer}): the one that answered the
   * reload, else the next known replica, never the advertised leader, which during an election can still be the stopped node.
   * <p>
   * The server that answers is the one the transaction is bound to, whatever the strategy (issue #13330): the HTTP session lives on
   * that node only, so the commands, the queries, the commit and the rollback all have to reach it. Without the pin a command, which
   * prefers the leader, left the node that held the session. After a failover the current server moves to the answering node too, so
   * that what follows the transaction does not start on a node that was found stopped; STICKY keeps its current server, as before.
   */
  private HttpResponse<String> sendBegin(final String payload) throws IOException, InterruptedException {
    final CONNECTION_STRATEGY strategy = getConnectionStrategy();
    final int maxAttempts = strategy == CONNECTION_STRATEGY.FIXED ? 1 : maxFailoverAttempts();
    final String command = "begin/" + databaseSegment;

    Pair<String, Integer> target = getRoutedServer();
    boolean failedOver = false;
    // Once a reload found no server able to answer, asking them all again on every attempt only multiplies the timeouts
    boolean reloadFailed = false;
    // The servers this begin could not reach, so the walk tries every known server once before it revisits one
    Set<Pair<String, Integer>> unreachable = null;

    for (int attempt = 1; ; attempt++) {
      final HttpRequest request = createRequestBuilder("POST", getUrl(target, command)).POST(
          HttpRequest.BodyPublishers.ofString(payload)).header("Content-Type", "application/json").build();
      try {
        final HttpResponse<String> response = sendWithWatchdog(request);
        // The server answered, so it is alive and, when it opened a session, holds it: the rest of the transaction goes where the
        // session is. begin() releases the pin again when no session came back
        setStickyTransactionServer(target);
        if (failedOver && strategy != CONNECTION_STRATEGY.STICKY) {
          currentServer = target.getFirst();
          currentPort = target.getSecond();
        }
        return response;
      } catch (final IOException e) {
        if (attempt >= maxAttempts || !provablyNeverSent(e))
          throw e;

        if (!reloadFailed)
          reloadFailed = !reloadClusterConfiguration();

        if (unreachable == null)
          unreachable = new HashSet<>();
        unreachable.add(target);
        final Pair<String, Integer> next = nextFailoverServer(target, false, unreachable);
        if (next == null)
          throw e;

        LogManager.instance()
            .log(this, Level.WARNING, "Remote server (%s:%d) seems unreachable, switching to server %s:%d to begin the transaction...",
                target.getFirst(), target.getSecond(), next.getFirst(), next.getSecond());

        target = next;
        failedOver = true;
      }
    }
  }

  // Prefer the leader (concrete pod) over currentServer (typically the LB hostname).
  Pair<String, Integer> resolveStickyTargetServer() {
    final Pair<String, Integer> leader = getLeaderServer();
    return leader != null ? leader : new Pair<>(currentServer, currentPort);
  }

  /**
   * Commits the server-side transaction.
   * <p>
   * On a failure the records created in the transaction go back to provisional identities (so re-saving them inserts them
   * again, issue #4562) only when the failure proves the commit was not applied: a retryable refusal of the server, a
   * duplicated key, or a connection that could not even be established. Every other failure leaves the outcome open (a
   * dispatched replication that timed out, a 503 page of a hop in front of the server, a transport failure after the
   * request was sent) or reports a commit that did land (409 committed remotely), and keeps the identities the server
   * assigned: the records may be durable under them, and a re-save then updates them instead of inserting them a second
   * time. The caller has to reconcile such an outcome before saving the records again (issue #11541). Any other answer of the
   * server (a validation or schema error raised at commit, a session the server no longer holds) keeps them as well: it is
   * not on the short list of answers that prove nothing was applied, and a re-save of a record the server does not hold
   * fails loudly with a {@code RecordNotFoundException}, where a reset that turned out wrong inserts a silent duplicate.
   */
  public void commit() {
    checkDatabaseIsOpen();
    stats.writeTx.incrementAndGet();

    if (getSessionId() == null)
      throw new TransactionException("Transaction not begun");

    boolean committed = false;
    boolean provenNotApplied = false;
    try {
      // An interrupted thread sends no commit (issue #16002), which proves it was not applied. The session is still open on the
      // server, and this method forgets it on its way out: released here, or it would hold its locks until its timeout
      if (Thread.currentThread().isInterrupted()) {
        provenNotApplied = true;
        rollbackQuietly();
        throw new TransactionException("Error on transaction commit: the thread is interrupted, the commit was not sent",
            new InterruptedException("Interrupted before sending the commit"));
      }

      HttpRequest request =
          createRequestBuilder("POST", getDatabaseUrl("commit")).POST(HttpRequest.BodyPublishers.noBody())
              .build();

      HttpResponse<String> response = sendWithWatchdog(request);

      if (response.statusCode() != 204) {
        final Exception detail = manageException(response, "commit transaction");
        provenNotApplied = provesCommitNotApplied(detail);

        // A 503 page from a hop in front of the server (issue #11387) does not prove the commit did not land: the hop may have
        // forwarded it. Not retried and not rolled back, like any outcome that may have landed
        if (detail instanceof RemoteIntermediaryRefusalException)
          throw new TransactionException(
              "Error on transaction commit: a hop in front of the server answered 503, so the commit may have been applied", detail);

        // Issue #8618: the server ANSWERED, so nothing of this commit is still running on it, and it may still hold the
        // session. A refusal issued before the handler ran (the 503 of a node installing a snapshot) left the
        // transaction open, and a server that predates the fix keeps the session of a commit that failed inside the
        // handler. Released now rather than at the server's session timeout, and before the retry loop begins the next
        // attempt. Best-effort: a node still installing refuses the rollback too, which leaves the timeout to do it.
        //
        // Only for the outcomes that prove the commit did not land, which are also the ones the retry loop re-runs. A
        // commit that did or may have landed (409 committed remotely, a dispatched replication that timed out) is not
        // retried, and a rollback sent for it would only count as one in the stats. Neither is a commit that failed in
        // transport: it may still be running, on a server that may not be reachable at all. And not when the server
        // says it already ended the session, which a server with the fix does for every commit its handler ran.
        if ((detail instanceof NeedRetryException || detail instanceof DuplicatedKeyException)
            && response.headers().firstValue(ARCADEDB_SESSION_CLOSED).isEmpty())
          rollbackQuietly();

        // SUPPORT RETRY. The server answers a NeedRetryException only for a commit it refused BEFORE the entry
        // reached the replicated log, so a retry runs it for the first time. An outcome that may have landed is a
        // TransactionException (ReplicationDispatchedTimeoutException) and one that did land is
        // TransactionCommittedRemotelyException (409): neither is retried.
        if (detail instanceof NeedRetryException || detail instanceof DuplicatedKeyException)
          throw (RuntimeException) detail;

        throw new TransactionException("Error on transaction commit", detail);
      }
      captureResponseHeaders(response);
      committed = true;
    } catch (final NeedRetryException | DuplicatedKeyException | TransactionException e) {
      throw e;
    } catch (final InterruptedException e) {
      // INTERRUPTED WHILE WAITING FOR THE ANSWER: THE COMMIT MAY HAVE BEEN APPLIED
      Thread.currentThread().interrupt();
      throw new TransactionException("Error on transaction commit", e);
    } catch (final Exception e) {
      // A CONNECTION THAT COULD NOT BE ESTABLISHED PROVES THE COMMIT NEVER REACHED THE SERVER; ANY OTHER TRANSPORT FAILURE MAY
      // HAVE BEEN RAISED AFTER THE SERVER APPLIED IT
      provenNotApplied = provesCommitNotApplied(e);
      throw new TransactionException("Error on transaction commit", e);
    } finally {
      endCommitTracking(committed, provenNotApplied);
      setSessionId(null);
    }
  }

  /**
   * Whether the failure a commit ended with proves the server did NOT apply it (issue #11541): a retryable refusal of the
   * server, which it answers only for a commit it refused before the entry reached the replicated log, a duplicated key,
   * or a transport failure that proves the request never left this client. A 503 page of a hop in front of the server
   * (issue #11387) is a {@link NeedRetryException} too, but does not carry that guarantee: the hop may have forwarded the
   * commit. Everything else - a commit that landed remotely, an outcome the server could not learn, an answer this client
   * cannot type, a transport failure after the request was sent - leaves open that the commit was applied.
   *
   * @param failure the exception the server's answer was mapped to, or the transport failure, before any wrapping
   */
  protected static boolean provesCommitNotApplied(final Throwable failure) {
    if (failure instanceof RemoteIntermediaryRefusalException)
      return false;
    if (failure instanceof NeedRetryException || failure instanceof DuplicatedKeyException)
      return true;
    return failure instanceof IOException io && provablyNeverSent(io);
  }

  /**
   * Ends the tracking of the records created in the transaction a commit closed. A committed transaction keeps the RIDs the
   * server assigned, and so does one whose commit may have landed (issue #11541): resetting them would turn the caller's
   * re-save of a durable record into a second insert. Only a commit proven not applied resets them, so the same in-memory
   * objects can be cleanly inserted again (issue #4562). The tracking is dropped either way, so a later reset (the failure
   * arm of {@link #transaction(TransactionScope, boolean, int, OkCallback, ErrorCallback)}) cannot undo the decision.
   */
  protected void endCommitTracking(final boolean committed, final boolean provenNotApplied) {
    if (!committed && provenNotApplied)
      resetCreatedRecordsIdentity();
    else
      txCreatedRecords.clear();
  }

  /**
   * Rolls back the server-side transaction.
   * <p>
   * The one request an interrupted thread still sends (issue #16002): it releases the session and its locks, which would
   * otherwise stay on the server until its timeout. The interrupt is put aside for the exchange, waited on for at most
   * {@link #INTERRUPTED_ROLLBACK_TIMEOUT_MS}, and set again on the way out.
   */
  public void rollback() {
    checkDatabaseIsOpen();
    stats.txRollbacks.incrementAndGet();

    // NOTHING TO ROLL BACK IS NOT AN ERROR, AS ON THE EMBEDDED ENGINE ("ALREADY ROLLED BACK" IN LocalDatabase.rollback()):
    // commit() CLEARS THE SESSION IN ITS finally, SO THE DEFENSIVE ROLLBACK IN A finally RUNS HERE ON THE SUCCESS PATH,
    // AFTER THE DATA IS DURABLE, AND THROWING WOULD REPORT A COMMITTED UNIT OF WORK AS FAILED (ISSUE #11057)
    if (getSessionId() == null)
      return;

    final boolean interrupted = Thread.interrupted();
    try {
      HttpRequest request =
          createRequestBuilder("POST", getDatabaseUrl("rollback")).POST(HttpRequest.BodyPublishers.noBody())
              .build();

      HttpResponse<String> response = interrupted ?
          sendWithWatchdog(request, INTERRUPTED_ROLLBACK_TIMEOUT_MS) :
          sendWithWatchdog(request);

      if (response.statusCode() != 204) {
        final Exception detail = manageException(response, "rollback transaction");
        throw new TransactionException("Error on transaction rollback", detail);
      }
      captureResponseHeaders(response);
    } catch (final TransactionException e) {
      // THE ONE THROWN ABOVE, WITH THE MAPPED FAILURE AS ITS CAUSE: NOT WRAPPED A SECOND TIME BY THE GENERIC CLAUSE (ISSUE #11387)
      throw e;
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new TransactionException("Error on transaction rollback", e);
    } catch (final Exception e) {
      throw new TransactionException("Error on transaction rollback", e);
    } finally {
      if (interrupted)
        Thread.currentThread().interrupt();
      resetCreatedRecordsIdentity();
      setSessionId(null);
    }
  }

  /**
   * Rolls back the server-side transaction, if one is still open, without ever throwing. Used on the failure paths
   * of {@link #transaction(TransactionScope, boolean, int, OkCallback, ErrorCallback)}, where the exception being
   * handled is the one the caller has to see: a rollback that fails on its way out (the session is already gone
   * server-side, the connection is broken) must not replace it, and there is nothing left to do about it anyway
   * since the server releases the transaction on its own timeout. Issue #7030.
   */
  private void rollbackQuietly() {
    if (!isTransactionActive())
      return;

    try {
      rollback();
    } catch (final Exception e) {
      LogManager.instance()
          .log(this, Level.FINE, "Error on rolling back the transaction of a failed attempt (ignored)", e);
    }
  }

  /**
   * Captures the per-response state this driver carries forward, on every send: the raw
   * {@link #begin()}/{@link #commit()}/{@link #rollback()} calls and {@link #streamingCommand}, which bypass
   * {@link RemoteHttpComponent#httpCommand}, and {@code httpCommand} itself for everything else.
   * <p>
   * <b>{@code X-ArcadeDB-Commit-Index}</b> (issue #5845) - the server emits it on every begin/commit/rollback
   * response once the database has an applied index, so all three call sites can carry the just-committed
   * bookmark forward for the next {@link ReadConsistency#READ_YOUR_WRITES} read. The wildcard on the response
   * type is for {@link #streamingCommand}, whose body is an {@link java.io.InputStream} rather than a
   * {@code String}: the bookmark lives entirely in the headers, and a streamed read has to advance it exactly
   * as the buffered one does (issue #7351).
   * <p>
   * <b>{@link #ARCADEDB_SESSION_PARTIAL_COMMIT}</b> (issue #8062) - the server saying that the session
   * transaction this request ran in published a commit under it, which is what a statement with an explicit
   * {@code BATCH n} boundary does. Latched, never cleared here: once any response in the current transaction
   * has said it, it stays said until {@link #begin()} starts the next one. In particular the {@code /rollback}
   * this driver sends on its way out of a failed attempt must not be able to un-say it.
   */
  void captureResponseHeaders(final HttpResponse<?> response) {
    response.headers().firstValue("X-ArcadeDB-Commit-Index").ifPresent(val -> {
      try {
        updateLastCommitIndex(Long.parseLong(val));
      } catch (final NumberFormatException ignored) {
        // server sent an invalid header; ignore
      }
    });

    if (response.headers().firstValue(ARCADEDB_SESSION_PARTIAL_COMMIT).isPresent())
      markSessionPartiallyCommitted();
  }

  /**
   * Latches the verdict that the CURRENT transaction has already published part of the caller's block, so
   * {@link #transaction(TransactionScope, boolean, int, OkCallback, ErrorCallback)} must not replay it.
   * <p>
   * Protected because the verdict reaches a subclass over its own wire: {@code RemoteGrpcDatabase} reads it
   * from the {@code arcadedb-session-partial-commit} call TRAILER, which is the same contract this class reads
   * from the response header of the same name (issue #8134). Latched, never cleared here - see
   * {@link #captureResponseHeaders(HttpResponse)} - so that the teardown a failed attempt performs on its way
   * out cannot un-say it.
   */
  protected void markSessionPartiallyCommitted() {
    sessionPartiallyCommitted = true;
  }

  /**
   * Clears the latch, which is what STARTING a transaction means: a fresh transaction has published nothing
   * yet. Called by {@link #begin(Database.TRANSACTION_ISOLATION_LEVEL)} and, separately, by any subclass whose
   * own {@code begin} does not delegate here - {@code RemoteGrpcDatabase} begins over gRPC and never calls
   * {@code super.begin(...)}, so without its own call the verdict reached in one transaction would disable
   * retries for the rest of the connection's life (issue #8134).
   */
  protected void resetSessionPartiallyCommitted() {
    sessionPartiallyCommitted = false;
  }

  /**
   * Tracks a record created in the current transaction so its identity can be reset if the transaction is rolled
   * back (issue #4562). Only meaningful inside an explicit transaction: outside one each save is auto-committed and
   * the assigned RID is durable.
   */
  protected void trackCreatedRecord(final MutableDocument record) {
    if (getSessionId() != null)
      txCreatedRecords.add(record);
  }

  /**
   * Resets to provisional the identity of every record created in the (now rolled-back) transaction, so re-saving the
   * same in-memory object cleanly inserts a new record instead of being treated as an update of a missing record.
   */
  protected void resetCreatedRecordsIdentity() {
    for (final MutableDocument r : txCreatedRecords)
      r.setIdentity(null);
    txCreatedRecords.clear();
  }

  @Override
  public long countBucket(final String bucketName) {
    checkDatabaseIsOpen();
    stats.countBucket.incrementAndGet();
    return ((Number) ((ResultSet) databaseCommand("query", "sql",
        "select count(*) as count from " + bucketTarget(bucketName), null, false,
        (connection, response) -> createResultSet(response))).nextIfAvailable().getProperty("count")).longValue();
  }

  @Override
  public long countType(final String typeName, final boolean polymorphic) {
    checkDatabaseIsOpen();
    stats.countType.incrementAndGet();
    // The target is escaped as an IDENTIFIER and the @type filter bound as a string PARAMETER, the same split
    // iterateType() uses: unescaped, a type name carrying a back-tick or a quote counted a different type or
    // failed to parse (PR #7942 review).
    final String appendix = polymorphic ? "" : " where @type = :typeName";
    final Map<String, Object> params = polymorphic ? null : Map.of("typeName", typeName);
    return ((Number) ((ResultSet) databaseCommand("query", "sql",
        "select count(*) as count from " + Identifier.quote(typeName) + appendix, params,
        false, (connection, response) -> createResultSet(response))).nextIfAvailable().getProperty("count")).longValue();
  }

  public Record lookupByRID(final RID rid) {
    // NOT COUNTED HERE: THE OVERLOAD IT DELEGATES TO COUNTS THE READ, AND COUNTING IN BOTH MADE ONE READ TWO (ISSUE #11056)
    return lookupByRID(rid, true);
  }

  @Override
  public boolean existsRecord(RID rid) {
    stats.existsRecord.incrementAndGet();
    if (rid == null)
      throw new IllegalArgumentException("Record is null");

    checkDatabaseIsOpen();
    try {
      // UNCOUNTED: AN EXISTENCE CHECK IS ONE existsRecord, AS ON THE EMBEDDED ENGINE, NOT ALSO A READ AND A QUERY (ISSUE #11056)
      lookupByRIDUncounted(rid);
      return true;
    } catch (RecordNotFoundException e) {
      return false;
    }
  }

  @Override
  public Record lookupByRID(final RID rid, final boolean loadContent) {
    checkDatabaseIsOpen();
    stats.readRecord.incrementAndGet();
    if (rid == null)
      throw new IllegalArgumentException("Record is null");

    return lookupByRIDUncounted(rid);
  }

  private Record lookupByRIDUncounted(final RID rid) {
    final ResultSet result = queryUncounted("sql", "select from " + rid, null);
    if (!result.hasNext())
      throw new RecordNotFoundException("Record " + rid + " not found", rid);

    final Record record = result.next().getRecord().get();
    if (record == null)
      throw new RecordNotFoundException("Record " + rid + " not found", rid);

    return record;
  }

  @Override
  public void deleteRecord(final Record record) {
    checkDatabaseIsOpen();

    if (record.getIdentity() == null)
      throw new IllegalArgumentException("Cannot delete a non persistent record");

    // a SQL DELETE answers one row whose "count" is the number of records deleted (DeleteExecutionPlanner chains CountStep),
    // the same contract the update arm of saveRecord reads
    final long deleted;
    try (final ResultSet result = command("SQL", "delete from " + record.getIdentity())) {
      deleted = result.hasNext() ? result.next().<Number>getProperty("count", 0).longValue() : 0;
    }
    // a DELETE matches zero records both when the RID no longer exists and when a before-delete listener vetoed it. The first
    // fails with RecordNotFoundException as the embedded engine and the gRPC remote do, the second with RecordVetoedException,
    // as the update arm of saveRecord does (issue #10230): the probe tells them apart, on the refusal path only. It is the same
    // heuristic as saveRecord's (see recordExistsUncounted): a record another client deletes or recreates between the DELETE and
    // the probe is reported as it stands at the probe. A probe that fails (network, permission) raises its own error, the only
    // one there is: the DELETE raised nothing
    if (deleted == 0) {
      if (recordExistsUncounted(record.getIdentity()))
        throw RecordVetoedException.ofDelete(record.getIdentity());
      throw new RecordNotFoundException("Record " + record.getIdentity() + " not found", record.getIdentity());
    }
    // counted only once the server reported the row it deleted, like createRecord and updateRecord in saveRecord: a
    // record that never left the client, a refused delete or one that matched nothing is not a delete (issue #10141)
    stats.deleteRecord.incrementAndGet();
  }

  @Override
  public Iterator<Record> iterateType(final String typeName, final boolean polymorphic) {
    // Both halves escaped: the name reaches the server as an IDENTIFIER in the target and as a string PARAMETER in
    // the filter, so a name carrying a back-tick or a quote is the name the caller asked for rather than a
    // different one or a parse error (issue #7914).
    final String query = "select from " + Identifier.quote(typeName)
        + (polymorphic ? "" : " where @type = :typeName");

    checkDatabaseIsOpen();
    stats.iterateType.incrementAndGet();
    final ResultSet resultSet = queryAllRows(query, polymorphic ? null : Map.of("typeName", typeName));
    return countedRecordIterator(resultSet);
  }

  /**
   * The records of an iteration, one {@code readRecord} per record yielded, as the embedded {@code BucketIterator} counts every
   * record it reads (issue #11056).
   */
  private Iterator<Record> countedRecordIterator(final ResultSet resultSet) {
    return new Iterator<>() {
      @Override
      public boolean hasNext() {
        return resultSet.hasNext();
      }

      @Override
      public Record next() {
        final Record record = resultSet.next().getElement().get();
        stats.readRecord.incrementAndGet();
        return record;
      }
    };
  }

  /**
   * The SQL spelling of a bucket as a query TARGET, with the name escaped.
   * <p>
   * Not {@code bucket:} + a quoted name: the grammar's bucket target in a FROM position is the single lexer token
   * {@code BUCKET_IDENTIFIER: BUCKET COLON IDENTIFIER}, and that {@code IDENTIFIER} is the BARE form - back-ticks
   * there are a parse error, which is how #7914's first pass turned a working {@code countBucket} into one that
   * counted nothing (PR #7942 review). The single-element bucket LIST is the form that does take an
   * {@code identifier}, quoted ones included, and it addresses the same one bucket.
   */
  private static String bucketTarget(final String bucketName) {
    return "bucket:[" + Identifier.quote(bucketName) + "]";
  }

  @Override
  public Iterator<Record> iterateBucket(final String bucketName) {
    checkDatabaseIsOpen();
    stats.iterateBucket.incrementAndGet();
    final ResultSet resultSet = queryAllRows("select from " + bucketTarget(bucketName), null);
    return countedRecordIterator(resultSet);
  }

  @Override
  public ResultSet command(final String language, final String command, final Map<String, Object> params) {
    return command(language, command, null, params);
  }

  @Override
  public ResultSet command(final String language, final String command, final ContextConfiguration configuration,
                           final Object... args) {
    return command(language, command, args);
  }

  @Override
  public ResultSet command(final String language, final String command, final ContextConfiguration configuration,
                           final Map<String, Object> params) {
    checkDatabaseIsOpen();
    stats.commands.incrementAndGet();
    return commandUncounted(language, command, params);
  }

  /**
   * Runs a command without moving any statistic, for the driver's own reads of the schema metadata ({@link RemoteSchema},
   * {@link #getSize()}): the embedded schema answers them without running anything, so they are not a {@code command()} of the
   * application, and filing them as one grew {@code commands} on a read-only workload (issue #11056). Sent as a command
   * rather than a query so it is still answered by the leader, as before.
   */
  protected ResultSet commandUncounted(final String language, final String command, final Map<String, Object> params) {
    checkDatabaseIsOpen();
    return (ResultSet) databaseCommand("command", language, command, params, true,
        (connection, response) -> createResultSet(response));
  }

  @Override
  public ResultSet command(final String language, final String command) {
    return command(language, command, new HashMap<>());
  }

  @Override
  public ResultSet command(final String language, final String command, final Object... args) {
    checkDatabaseIsOpen();
    stats.commands.incrementAndGet();

    final Map<String, Object> params = mapArgs(args);
    return (ResultSet) databaseCommand("command", language, command, params, true,
        (connection, response) -> createResultSet(response));
  }

  @Override
  public ResultSet query(final String language, final String query) {
    return query(language, query, new HashMap<>());
  }

  @Override
  public ResultSet query(final String language, final String query, final Object... args) {
    checkDatabaseIsOpen();
    stats.queries.incrementAndGet();

    final Map<String, Object> params = mapArgs(args);
    return (ResultSet) databaseCommand("query", language, query, params, false,
        (connection, response) -> createResultSet(response));
  }

  @Override
  public ResultSet query(final String language, final String query, final Map<String, Object> params) {
    checkDatabaseIsOpen();
    // A QUERY, LIKE THE OTHER TWO OVERLOADS AND THE EMBEDDED ENGINE'S THREE: THIS ONE USED TO COUNT INTO commands, AND THE
    // TWO-ARGUMENT FORM DELEGATES HERE (ISSUE #11056)
    stats.queries.incrementAndGet();
    return queryUncounted(language, query, params);
  }

  /**
   * Runs a query without moving any statistic. For the driver's own helpers that are not a {@code query()} call of the
   * application ({@link #lookupByRID}, {@link #iterateType}, the edge and vertex walks of {@link RemoteVertex}): each of them
   * counts its own statistic, the one the embedded engine counts for the same call, so routing them through the public
   * {@code query()} also filed every one of them as a query (issue #11056).
   */
  protected ResultSet queryUncounted(final String language, final String query, final Map<String, Object> params) {
    checkDatabaseIsOpen();
    return (ResultSet) databaseCommand("query", language, query, params, false,
        (connection, response) -> createResultSet(response));
  }

  /**
   * Reads one record by RID for the remote records that need an empty answer rather than a {@link RecordNotFoundException}
   * (the endpoint vertices of an edge). Counted as one {@code readRecord}, as the embedded edge counts its
   * {@code lookupByRID}, and not as a query (issue #11056).
   */
  ResultSet readRecordOrEmpty(final RID rid) {
    stats.readRecord.incrementAndGet();
    return queryUncounted("sql", "select from " + rid, null);
  }

  /**
   * @deprecated use {@link #command(String, String, Object...)} instead
   */
  @Deprecated
  @Override
  public ResultSet execute(final String language, final String command, final Object... args) {
    checkDatabaseIsOpen();
    stats.commands.incrementAndGet();

    final Map<String, Object> params = mapArgs(args);
    return (ResultSet) databaseCommand("command", language, command, params, false,
        (connection, response) -> createResultSet(response));
  }

  /**
   * Runs a query and returns a {@link ResultSet} that reads the rows off the connection as they arrive, instead
   * of the buffered {@link #query(String, String, Map)}, which waits for the server to serialize the entire
   * result before it can return anything (issue #7306).
   * <p>
   * Both ends are streamed: the server holds one row at a time while it writes, and this driver holds one row at
   * a time while it reads. That is a memory property, not only a latency one - it is what makes a result larger
   * than either heap iterable at all.
   * <p>
   * The returned {@link ResultSet} owns an open HTTP connection until it is exhausted or closed, so it belongs in
   * a try-with-resources. It is also single-pass: {@code reset()} is not supported, and the rows are gone once
   * read. A caller that needs the whole result in memory, or the {@code explain} / {@code stats} envelope
   * properties, wants {@link #query(String, String, Map)} instead - which is unchanged.
   * <p>
   * Unlike the buffered {@link #query(String, String, Map)}, a stream is not capped by the server's default row limit
   * ({@code arcadedb.server.httpQueryDefaultLimit}): it asks for every row unless {@link #setMaxResultRows(Integer)} set a
   * cap of the application's own (issue #12185). The server's hard ceiling still applies and ends the stream with an
   * error rather than a short result.
   *
   * @param params named parameters, or an empty map
   *
   * @throws RemoteException if the server answers anything other than 200, or the stream ends without its
   *                         trailer
   */
  public ResultSet queryStream(final String language, final String query, final Map<String, Object> params) {
    checkDatabaseIsOpen();
    stats.queries.incrementAndGet();
    return streamingCommand("query", language, query, params);
  }

  /**
   * Positional-parameter form of {@link #queryStream(String, String, Map)}.
   */
  public ResultSet queryStream(final String language, final String query, final Object... args) {
    return queryStream(language, query, mapArgs(args));
  }

  /**
   * Streaming counterpart of {@link #command(String, String, Map)}, for a command whose result is a row stream
   * too large to buffer. Same contract and same caveats as {@link #queryStream(String, String, Map)}.
   */
  public ResultSet commandStream(final String language, final String command, final Map<String, Object> params) {
    checkDatabaseIsOpen();
    stats.commands.incrementAndGet();
    return streamingCommand("command", language, command, params);
  }

  /**
   * kNN search over a dense {@code LSM_VECTOR} or sparse {@code LSM_SPARSE_VECTOR} index (issue #7306).
   * <p>
   * The request and response shapes, and every bound the server enforces on them, are documented under
   * {@code POST /api/v1/vector/{database}/search} in the OpenAPI document, and are shared with the gRPC
   * {@code VectorSearch} RPC and the MCP {@code vector_search} tool. ArcadeDB does not generate embeddings: the
   * caller supplies {@code queryVector}.
   *
   * @param request at least {@code indexName}, {@code queryVector} and {@code k}
   *
   * @return the server's response object, carrying {@code results} plus the {@code scoring}, {@code count} and
   *         {@code truncated} accounting
   */
  public JSONObject vectorSearch(final JSONObject request) {
    return vectorOperation("search", request);
  }

  /**
   * Fused vector + full-text + graph-expansion search, documented under
   * {@code POST /api/v1/vector/{database}/hybrid}. Same sharing as {@link #vectorSearch(JSONObject)}.
   *
   * @param request at least {@code vectorIndexName}, {@code queryVector} and {@code k}
   */
  public JSONObject hybridSearch(final JSONObject request) {
    return vectorOperation("hybrid", request);
  }

  /**
   * Full-text search over a {@code FULL_TEXT} index, documented under
   * {@code POST /api/v1/vector/{database}/fulltext}. Same sharing as {@link #vectorSearch(JSONObject)}.
   *
   * @param request at least {@code queryText}, plus {@code indexName} or {@code typeName} to address the index
   */
  public JSONObject fullTextSearch(final JSONObject request) {
    return vectorOperation("fulltext", request);
  }

  private JSONObject vectorOperation(final String operation, final JSONObject request) {
    checkDatabaseIsOpen();
    if (request == null)
      throw new IllegalArgumentException("The search request cannot be null");
    stats.queries.incrementAndGet();

    try {
      final HttpRequest httpRequest = addReadConsistencyHeaders(createRequestBuilder("POST",
          getUrl("vector/" + databaseSegment + "/" + operation)))
          .method("POST", HttpRequest.BodyPublishers.ofString(request.toString()))
          .header("Content-Type", "application/json")
          .build();

      // Through the same watchdog every other request uses, so a server that accepts the connection and then
      // stops answering is bounded by the configured timeout rather than by the JDK's default of none.
      final HttpResponse<String> response = sendWithWatchdog(httpRequest);
      if (response.statusCode() != 200)
        throw asRuntime(manageException(response, "vector " + operation), "vector " + operation);

      return new JSONObject(response.body());
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new RemoteException("Request interrupted", e);
    } catch (final RuntimeException e) {
      // Unchanged, for the reason RemoteHttpComponent.httpCommand gives at its own generic clause: manageException
      // reconstructs the server's exception type, and SecurityException and NoSuchElementException are neither
      // RemoteException nor ArcadeDBException. Catching only those two supertypes buried a denied vector search as
      // a generic RemoteException, so a caller could not tell authorization from transport (code review).
      throw e;
    } catch (final Exception e) {
      throw new RemoteException("Error on executing vector " + operation, e);
    }
  }

  /**
   * Rethrows what {@link #manageException} mapped a failed response onto, unchanged when it is already an
   * unchecked exception. Unchanged is the point: the mapping reconstructs the engine's own exception type and
   * carries the server's explanation in its message, and re-wrapping it would hide both behind a generic
   * "error on executing" - which is exactly what makes a bound crossed on one surface unreadable on another.
   * This mirrors what the buffered {@code httpCommand} path does with the same value.
   */
  private static RuntimeException asRuntime(final Exception mapped, final String operation) {
    if (mapped instanceof final RuntimeException runtime)
      return runtime;
    return new RemoteException("Error on executing " + operation, mapped);
  }

  /**
   * {@link #asRuntime} for a request that may write. A proxy's 503 page may come after the proxy forwarded the request
   * (issue #11387), so it is no proof the write did not run: it is raised as a {@link RemoteException}, which no retry loop
   * ({@code transaction()} included) runs again, instead of the retryable type a read keeps. The server's own 503 keeps its
   * type: it is sent only for a request refused before it ran.
   */
  private static RuntimeException asRuntimeForAWrite(final Exception mapped, final String operation) {
    if (mapped instanceof RemoteIntermediaryRefusalException)
      return new RemoteException("Error on executing " + operation + ": a hop in front of the server answered 503 (" + mapped.getMessage()
          + "), possibly after forwarding the request, so the server may already have applied it", mapped);
    return asRuntime(mapped, operation);
  }

  /**
   * The result set over a streamed body: rows converted as the buffered encoding converts them, and an in-band
   * {@code error} line rebuilt into the typed exception the buffered encoding would have raised (issue #8874).
   */
  RemoteStreamingResultSet newStreamingResultSet(final BufferedReader reader, final boolean warnOnTruncation,
      final String command) {
    return new RemoteStreamingResultSet(reader, this::json2Result, warnOnTruncation,
        error -> manageStreamedError(error, command), this::json2Facets);
  }

  /**
   * Issues one query/command and hands back its NDJSON body as a lazily-read {@link ResultSet}.
   * <p>
   * Deliberately a single attempt against the currently selected server, unlike the buffered
   * {@code httpCommand} path with its failover loop: a stream cannot be replayed once bytes have been delivered,
   * and silently re-running a command on a second server after the first one failed mid-stream would hand the
   * caller two partial results glued together. A failure before the stream starts still surfaces as a
   * {@link RemoteException} naming the cause, which is what a caller can act on.
   */
  private ResultSet streamingCommand(final String operation, final String language, final String command,
      final Map<String, Object> params) {
    final JSONObject jsonRequest = new JSONObject();
    if (language != null)
      jsonRequest.put("language", language);
    jsonRequest.put("command", command);
    jsonRequest.put("serializer", "record");
    // Same opt-in the buffered path makes (issue #5812): this driver rebuilds the exact Java type of a
    // projection/aggregate column from the @props hint, so it has to ask for it.
    jsonRequest.put("typeHints", true);
    jsonRequest.put("retries", txRetries);
    // Every row unless the application set its own cap: the default row limit of the server exists to bound a BUFFERED
    // response, and a stream is the API for results too large to buffer (issue #12185)
    final Integer maxRows = getMaxResultRows();
    jsonRequest.put("limit", maxRows != null ? maxRows : UNLIMITED_ROWS);
    if (params != null && !params.isEmpty())
      jsonRequest.put("params", new JSONObject(encodeParameters(params)));

    InputStream body = null;
    try {
      // No request timeout: on JDK 26+ it covers the whole body, which would cap how long a result may stream.
      // sendStreamed bounds the wait for the headers and then every read of the body instead (issue #8473).
      final HttpRequest request = addReadConsistencyHeaders(
          createRequestBuilder("POST", getUrl(operation + "/" + databaseSegment), false))
          .method("POST", HttpRequest.BodyPublishers.ofString(jsonRequest.toString()))
          .header("Content-Type", "application/json")
          .header("Accept", NDJSON_CONTENT_TYPE)
          .build();

      final HttpResponse<InputStream> response = sendStreamed(request, streamSilenceMs());
      body = response.body();

      // Before the status check, and deliberately: on an HA cluster the bookmark is meaningful on a refused
      // request too - whatever the server had applied when it answered is still a valid barrier for the next
      // read (issue #7351). Same capture the buffered path makes in RemoteHttpComponent.httpCommand.
      captureResponseHeaders(response);

      if (response.statusCode() != 200) {
        // The failure body is small and already complete: read it so the standard error mapping can name the
        // exception type, exactly as the buffered path does.
        final String errorBody = new String(body.readAllBytes(), StandardCharsets.UTF_8);
        body.close();
        body = null;
        final Exception mapped = manageException(response.statusCode(), errorBody, command);
        throw isReplayable("POST", operation) ? asRuntime(mapped, "streamed " + operation) :
            asRuntimeForAWrite(mapped, "streamed " + operation);
      }

      // A server that predates #7306 ignores the Accept header and answers the buffered envelope with a 200.
      // Without this check the driver would hand that body to the NDJSON reader and fail somewhere in the middle
      // of it with a parse error, which says nothing about the actual cause. Checking the type the server
      // committed to says it once, up front.
      final String contentType = response.headers().firstValue("content-type").orElse("");
      if (!contentType.toLowerCase(Locale.ROOT).contains(NDJSON_CONTENT_TYPE)) {
        body.close();
        body = null;
        throw new RemoteException("The server answered '" + (contentType.isEmpty() ? "no content type" : contentType)
            + "' instead of '" + NDJSON_CONTENT_TYPE + "': it does not support streamed queries. Use query() "
            + "instead, or upgrade the server");
      }

      final BufferedReader reader = new BufferedReader(new InputStreamReader(body, StandardCharsets.UTF_8));
      body = null; // ownership passes to the ResultSet, which closes it
      return newStreamingResultSet(reader, maxRows == null, command);

    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new RemoteException("Request interrupted", e);
    } catch (final ArcadeDBException e) {
      // A RemoteException is one too (issue #11045)
      throw e;
    } catch (final IOException e) {
      throw new RemoteException("Error on executing streamed " + operation, e);
    } finally {
      if (body != null)
        try {
          body.close();
        } catch (final IOException ignored) {
          // Nothing left to do: the request already failed, and the connection is being discarded anyway.
        }
    }
  }

  public Database.TRANSACTION_ISOLATION_LEVEL getTransactionIsolationLevel() {
    return transactionIsolationLevel;
  }

  public void setTransactionIsolationLevel(final Database.TRANSACTION_ISOLATION_LEVEL transactionIsolationLevel) {
    this.transactionIsolationLevel = transactionIsolationLevel;
  }

  public ReadConsistency getReadConsistency() {
    return readConsistency;
  }

  public void setReadConsistency(final ReadConsistency readConsistency) {
    if (readConsistency == null)
      throw new IllegalArgumentException("readConsistency cannot be null");
    this.readConsistency = readConsistency;
  }

  public long getLastCommitIndex() {
    return lastCommitIndex.get();
  }

  void updateLastCommitIndex(final long newValue) {
    lastCommitIndex.accumulateAndGet(newValue, Math::max);
  }

  public int getElectionRetryCount() {
    return electionRetryCount;
  }

  public void setElectionRetryCount(final int electionRetryCount) {
    this.electionRetryCount = electionRetryCount;
  }

  public long getElectionRetryDelayMs() {
    return electionRetryDelayMs;
  }

  public void setElectionRetryDelayMs(final long electionRetryDelayMs) {
    this.electionRetryDelayMs = electionRetryDelayMs;
  }

  @Override
  public String toString() {
    return databaseName;
  }

  private Object databaseCommand(final String operation, final String language, final String payloadCommand,
                                 final Map<String, Object> params, final boolean requiresLeader,
                                 final Callback callback) {
    checkDatabaseIsOpen();
    return httpCommand("POST", databaseSegment, operation, language, payloadCommand, params, requiresLeader, true,
        callback);
  }

  /**
   * Reads every row of a SQL query, whatever the server's default row limit and {@link #getMaxResultRows()}: for the
   * driver's own iterations whose contract is the whole type or bucket ({@link #iterateType}, {@link #iterateBucket}),
   * which the embedded engine answers in full. Stopping at the server default (20,000 rows) handed the caller a partial
   * iteration that {@code countType()} contradicted (issue #12185). A result above the server's hard ceiling is refused
   * (HTTP 413) rather than cut. Not counted in any statistic, as {@link #queryUncounted} is not.
   */
  private ResultSet queryAllRows(final String query, final Map<String, Object> params) {
    checkDatabaseIsOpen();
    return (ResultSet) httpQueryWithRowLimit(databaseSegment, "sql", query, params,
        (connection, response) -> createResultSet(response), UNLIMITED_ROWS);
  }

  /**
   * Returns the long-running maintenance operations (CHECK DATABASE, ...) currently in progress on the
   * connected server for this database (issue #5372), one JSON object per operation carrying
   * {@code operation}, {@code stepName}, {@code stepIndex}, {@code totalSteps}, {@code done}, {@code total}
   * and {@code percentage} (-1 when the step total is unknown). Safe to poll at any frequency: the server side
   * answers from a lock-free in-memory snapshot without touching the database.
   */
  public List<JSONObject> getProgress() {
    checkDatabaseIsOpen();
    try {
      final HttpRequest request = createRequestBuilder("GET", getDatabaseUrl("progress")).GET().build();
      final HttpResponse<String> response = sendWithWatchdog(request);

      if (response.statusCode() != 200)
        throw new RemoteException("Error on requesting operation progress", manageException(response, "progress"));

      final JSONArray result = new JSONObject(response.body()).getJSONArray("result");
      final List<JSONObject> operations = new ArrayList<>(result.length());
      for (int i = 0; i < result.length(); i++)
        operations.add(result.getJSONObject(i));
      return operations;
    } catch (final RemoteException | SecurityException e) {
      throw e;
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new RemoteException("Request interrupted", e);
    } catch (final Exception e) {
      throw new RemoteException("Error on requesting operation progress", e);
    }
  }

  // ---------------------------------------------------------------------------------------------------------
  // Time series API (issue #7305)
  //
  // The server has had /ts/write, /ts/query and /ts/latest for a long time; this client could not reach any of
  // them, so a Java application had to hand-roll HTTP to use its own database's time-series store. These four
  // methods close that, in a shape RemoteGrpcDatabase overrides with the equivalent gRPC RPCs - so the same
  // application code runs over either protocol, and the two are testable against each other.
  // ---------------------------------------------------------------------------------------------------------

  /**
   * Ingests time-series samples.
   * <p>
   * Not atomic: each measurement's batch commits its own shard transaction as it is appended, so a summary
   * reporting drops is a partial write and not a rollback - see {@link TimeSeriesWriteSummary}. A caller that
   * needs to know nothing was dropped checks {@link TimeSeriesWriteSummary#isComplete()}.
   *
   * @param points the samples; timestamps are epoch milliseconds
   *
   * @return what was written and what was dropped
   */
  public TimeSeriesWriteSummary timeSeriesWrite(final List<TimeSeriesPoint> points) {
    checkDatabaseIsOpen();
    if (points == null || points.isEmpty())
      return TimeSeriesWriteSummary.empty();

    final StringBuilder body = new StringBuilder(points.size() * 64);
    for (final TimeSeriesPoint point : points)
      LineProtocolWriter.appendLine(body, point.type(), point.tags(), point.fields(), point.timestampMs());

    try {
      // precision=ms is not optional: the endpoint defaults to nanoseconds, which would divide every timestamp
      // LineProtocolWriter emits by a million.
      final HttpRequest request = createRequestBuilder("POST",
          getDatabaseUrl("ts") + "/write?precision=ms")
          .POST(HttpRequest.BodyPublishers.ofString(body.toString()))
          .header("Content-Type", "text/plain")
          .build();

      final HttpResponse<String> response = sendWithWatchdog(request);

      // Captured unconditionally, not only on success: a partial write's already-appended samples are durable,
      // so a READ_YOUR_WRITES client that skipped the bookmark on the 400 would silently miss them - the same
      // reasoning sendBatch applies to a partially committed batch.
      captureResponseHeaders(response);

      if (response.statusCode() == 204)
        return new TimeSeriesWriteSummary(points.size(), points.size(), 0, List.of(), List.of(), List.of());

      if (response.statusCode() == 400) {
        // A partial write and a rejected request share the 400. The counts are what tells them apart: a
        // rejected request (empty body, missing database) carries none. A body that is not JSON (a proxy's
        // error page, issue #11387) carries none either, and goes to manageException with its status code
        JSONObject error = null;
        try {
          error = new JSONObject(response.body());
        } catch (final JSONException e) {
          // NOT THE SERVER'S ANSWER: MAPPED ON THE STATUS CODE BELOW
        }
        if (error != null && error.has("written") && error.has("dropped"))
          return new TimeSeriesWriteSummary(points.size(), error.getLong("written"), error.getLong("dropped"),
              stringList(error.getJSONArray("unknownTypes", null)), stringList(error.getJSONArray("nonTimeSeriesTypes", null)),
              stringList(error.getJSONArray("unavailableTypes", null)),
              stringList(error.getJSONArray("undeclaredKeys", null)), stringList(error.getJSONArray("unreadableValues", null)));
      }

      // The server's sentence in the message, for the reason postToTimeSeriesEndpoint gives (issue #7716).
      throw asRuntimeForAWrite(manageException(response, "ts write"), "time series write");
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new RemoteException("Request interrupted", e);
    } catch (final JSONException e) {
      // Before the RuntimeException clause, for the reason postToTimeSeriesEndpoint gives at its own. Reachable
      // on this method from the partial-write branch above, which parses the 400 body to tell a rejected
      // request from a partially applied one.
      throw new RemoteException("Error on time series write", e);
    } catch (final RuntimeException e) {
      throw e;
    } catch (final Exception e) {
      throw new RemoteException("Error on time series write", e);
    }
  }

  /**
   * Ingests time-series samples in chunks, for a producer whose whole batch should not be materialized as one
   * request. Over HTTP this is one request per chunk, whose summaries are added together; over gRPC
   * ({@code RemoteGrpcDatabase}) it is a single client-streaming call.
   * <p>
   * Because each chunk is its own write, a failure part-way leaves the earlier chunks durable - the same
   * partial-write contract a single call has, one level up.
   *
   * @param points    the samples to ingest
   * @param chunkSize samples per chunk; must be positive
   */
  public TimeSeriesWriteSummary timeSeriesWriteStream(final Iterable<TimeSeriesPoint> points, final int chunkSize) {
    checkDatabaseIsOpen();
    if (chunkSize <= 0)
      throw new IllegalArgumentException("chunkSize must be positive");

    TimeSeriesWriteSummary summary = TimeSeriesWriteSummary.empty();
    final List<TimeSeriesPoint> chunk = new ArrayList<>(chunkSize);
    for (final TimeSeriesPoint point : points) {
      chunk.add(point);
      if (chunk.size() == chunkSize) {
        summary = summary.plus(timeSeriesWrite(chunk));
        chunk.clear();
      }
    }
    if (!chunk.isEmpty())
      summary = summary.plus(timeSeriesWrite(chunk));
    return summary;
  }

  /**
   * Reads samples from a time-series type, raw or aggregated into fixed-interval buckets according to whether
   * {@code query} states an aggregation.
   */
  public TimeSeriesQueryResult timeSeriesQuery(final TimeSeriesQuery query) {
    checkDatabaseIsOpen();

    final JSONObject payload = new JSONObject();
    payload.put("type", query.getType());
    if (query.getFromTimestamp() != null)
      payload.put("from", query.getFromTimestamp().longValue());
    if (query.getToTimestamp() != null)
      payload.put("to", query.getToTimestamp().longValue());
    if (!query.getFields().isEmpty())
      payload.put("fields", new JSONArray(query.getFields()));
    if (!query.getTags().isEmpty()) {
      final JSONObject tags = new JSONObject();
      for (final Map.Entry<String, Object> tag : query.getTags().entrySet())
        tags.put(tag.getKey(), tag.getValue());
      payload.put("tags", tags);
    }
    if (query.getLimit() > 0)
      payload.put("limit", query.getLimit());
    if (query.isAggregated()) {
      final JSONArray requests = new JSONArray();
      for (final TimeSeriesQuery.Aggregation aggregation : query.getAggregations()) {
        final JSONObject request = new JSONObject();
        request.put("field", aggregation.field());
        request.put("type", aggregation.type().name());
        request.put("alias", aggregation.resolvedAlias());
        requests.put(request);
      }
      final JSONObject aggregation = new JSONObject();
      aggregation.put("bucketInterval", query.getBucketIntervalMs());
      if (query.getBucketOriginMs() != 0)
        aggregation.put("bucketOrigin", query.getBucketOriginMs());
      aggregation.put("requests", requests);
      payload.put("aggregation", aggregation);
    }

    final JSONObject response = postToTimeSeriesEndpoint("query", payload, "ts query");

    if (query.isAggregated()) {
      final JSONArray aggregations = response.getJSONArray("aggregations", null);
      final JSONArray buckets = response.getJSONArray("buckets", null);
      final List<TimeSeriesBucket> parsed = new ArrayList<>(buckets == null ? 0 : buckets.length());
      if (buckets != null)
        for (int i = 0; i < buckets.length(); i++) {
          final JSONObject bucket = buckets.getJSONObject(i);
          parsed.add(new TimeSeriesBucket(bucket.getLong("timestamp"), jsonValues(bucket.getJSONArray("values"))));
        }
      return new TimeSeriesQueryResult(response.getString("type"), List.of(), List.of(), stringList(aggregations),
          parsed, response.getBoolean("truncated", false));
    }

    final JSONArray rows = response.getJSONArray("rows", null);
    final List<Object[]> parsed = new ArrayList<>(rows == null ? 0 : rows.length());
    if (rows != null)
      for (int i = 0; i < rows.length(); i++)
        parsed.add(jsonValues(rows.getJSONArray(i)));

    return new TimeSeriesQueryResult(response.getString("type"), stringList(response.getJSONArray("columns", null)),
        parsed, List.of(), List.of(), response.getBoolean("truncated", false));
  }

  /** The newest sample of {@code typeName}, across every series. */
  public TimeSeriesLatestResult timeSeriesLatest(final String typeName) {
    return timeSeriesLatest(typeName, null, null);
  }

  /**
   * The newest sample of {@code typeName} among the series whose {@code tagName} equals {@code tagValue}.
   * <p>
   * One predicate, not a map, because that is what both protocols express identically: the HTTP endpoint's
   * {@code tag} query parameter carries a single {@code name:value} pair and ignores any repeat, a contract
   * {@code TimeSeriesApiSpecTest} pins. The gRPC {@code TimeSeriesLatest} RPC does accept a whole filter map -
   * a gRPC client using the proto directly can use it - and closing that asymmetry on the HTTP side is tracked
   * separately (see the follow-up named in the PR for issue #7305).
   *
   * @param tagName  the tag column, or {@code null} to select every series
   * @param tagValue the value that tag must equal
   */
  public TimeSeriesLatestResult timeSeriesLatest(final String typeName, final String tagName,
      final Object tagValue) {
    checkDatabaseIsOpen();

    final StringBuilder url = new StringBuilder(getDatabaseUrl("ts")).append("/latest?type=")
        .append(URLEncoder.encode(typeName, DatabaseFactory.getDefaultCharset()));
    if (tagName != null && !tagName.isBlank())
      url.append("&tag=").append(URLEncoder.encode(tagName + ":" + tagValue, DatabaseFactory.getDefaultCharset()));

    try {
      final HttpRequest request = createRequestBuilder("GET", url.toString()).GET().build();
      final HttpResponse<String> response = sendWithWatchdog(request);

      if (response.statusCode() != 200)
        // The server's sentence in the message, for the reason postToTimeSeriesEndpoint gives (issue #7716).
        throw asRuntime(manageException(response, "ts latest"), "time series latest");

      final JSONObject body = new JSONObject(response.body());
      final Object[] latest = body.isNull("latest") ? null : jsonValues(body.getJSONArray("latest"));
      return new TimeSeriesLatestResult(body.getString("type"), stringList(body.getJSONArray("columns", null)), latest);
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new RemoteException("Request interrupted", e);
    } catch (final JSONException e) {
      // Before the RuntimeException clause, for the reason postToTimeSeriesEndpoint gives at its own.
      throw new RemoteException("Error on time series latest", e);
    } catch (final RuntimeException e) {
      throw e;
    } catch (final Exception e) {
      throw new RemoteException("Error on time series latest", e);
    }
  }

  private JSONObject postToTimeSeriesEndpoint(final String endpoint, final JSONObject payload,
      final String operation) {
    try {
      final HttpRequest request = createRequestBuilder("POST", getDatabaseUrl("ts") + "/" + endpoint)
          .POST(HttpRequest.BodyPublishers.ofString(payload.toString()))
          .header("Content-Type", "application/json")
          .build();

      final HttpResponse<String> response = sendWithWatchdog(request);
      if (response.statusCode() != 200)
        // asRuntime, not a fixed "Error on time series <endpoint>" with the reason hung off it as the cause
        // (issue #7716). The server names the offending member in its refusal - which is the whole point of
        // issues #7334, #7340 and #7675 - and an application that logs getMessage(), the common thing to do,
        // used to log a sentence carrying none of it. The gRPC client puts the server's sentence in the
        // message, so the two protocols now answer the same refusal the same way.
        throw asRuntime(manageException(response, operation), "time series " + endpoint);

      return new JSONObject(response.body());
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new RemoteException("Request interrupted", e);
    } catch (final JSONException e) {
      // A body this client could not parse is a transport failure, not one of the server's typed exceptions, so
      // it keeps the "Error on time series <endpoint>" context the generic clause below used to give it.
      // Placed BEFORE the RuntimeException clause on purpose: JSONException extends RuntimeException, so
      // without this it would ride the
      // pass-through meant for the reconstructed server types and reach the caller as a bare parser error.
      // RemoteHttpComponent wraps the same failure the same way.
      throw new RemoteException("Error on time series " + endpoint, e);
    } catch (final RuntimeException e) {
      // Unchanged, for the reason vectorOperation gives at its own generic clause: manageException reconstructs
      // the server's exception type, and SecurityException, NoSuchElementException and SchemaException are
      // none of them a RemoteException. Catching only those supertypes buried a denied or malformed
      // time-series request as a generic RemoteException.
      throw e;
    } catch (final Exception e) {
      throw new RemoteException("Error on time series " + endpoint, e);
    }
  }

  /**
   * Reads a JSON array of sample values, turning JSON null into Java null. A value that stands for "no
   * measurement" - an absent MIN/MAX, a non-finite sample - arrives as JSON null and must not become the
   * string "null" or a zero.
   * <p>
   * Numbers keep whatever concrete {@link Number} the JSON parser chose for their text, so a caller comparing
   * against an embedded or gRPC result should compare numerically rather than by {@code equals}.
   */
  private static Object[] jsonValues(final JSONArray array) {
    final Object[] values = new Object[array.length()];
    for (int i = 0; i < values.length; i++)
      values[i] = array.isNull(i) ? null : array.get(i);
    return values;
  }

  private static List<String> stringList(final JSONArray array) {
    if (array == null || array.length() == 0)
      return List.of();
    final List<String> values = new ArrayList<>(array.length());
    for (int i = 0; i < array.length(); i++)
      values.add(array.getString(i));
    return values;
  }

  String getSessionId() {
    return sessionId;
  }

  /**
   * Opens a duplex insert session on {@code /ws} (issue #7403): the {@code start} / {@code chunk} /
   * {@code commit} / {@code rollback} control frames, with the acknowledgement of every chunk handed back to the
   * caller before it decides what to send next.
   * <p>
   * This is the half {@link RemoteGraphBatch} structurally cannot offer. Its progress callback reports what
   * {@code POST /api/v1/batch} did, but the commit policy of that endpoint is fixed by query parameters before
   * the load starts; here the caller sees the acknowledgements and only then decides whether to
   * {@link RemoteInsertSession#commit()} at all.
   * <p>
   * Example:
   * <pre>{@code
   * try (final RemoteInsertSession session = database.newInsertSession().targetType("Person").open()) {
   *   final JSONObject ack = session.sendChunk(List.of(new JSONObject().put("name", "Elon")));
   *   if (ack.getLong("failed", 0) == 0)
   *     session.commit();
   * }
   * }</pre>
   */
  public RemoteInsertSession.Builder newInsertSession() {
    checkDatabaseIsOpen();
    return new RemoteInsertSession.Builder(this);
  }

  protected void setSessionId(final String sessionId) {
    this.sessionId = sessionId;
    if (sessionId == null)
      setStickyTransactionServer(null);
  }

  /**
   * Adds the transaction's session header. Overrides the three-argument form, which the two-argument one delegates to,
   * so a request built without the request timeout - a streamed query or batch load (issue #8473) - still runs inside
   * the caller's open transaction.
   */
  @Override
  HttpRequest.Builder createRequestBuilder(final String httpMethod, final String url, final boolean withRequestTimeout) {
    final HttpRequest.Builder builder = super.createRequestBuilder(httpMethod, url, withRequestTimeout);

    if (getSessionId() != null)
      builder.header(ARCADEDB_SESSION_ID, getSessionId());

    return builder;
  }

  /** The URL of a route that takes the database as its next path segment, {@code /api/v1/<command>/<database>}. */
  private String getDatabaseUrl(final String command) {
    return getUrl(command) + "/" + databaseSegment;
  }

  /**
   * Convenience form for a caller with nothing to listen to. Delegates, and never sends: there is exactly one
   * method on this class that puts a batch on the wire, and it is {@link #sendBatch(String, Map, Consumer)}.
   */
  JSONObject sendBatch(final String content, final Map<String, String> queryParams) {
    return sendBatch(content, queryParams, null);
  }

  /**
   * Sends one bulk-load payload to {@code POST /api/v1/batch} and returns the load's summary object.
   * <p>
   * <b>The single place a batch request is sent</b>, and therefore the method a subclass overrides to intercept
   * every flush this client makes. It used to be the two-argument overload, with this one delegating to it for a
   * {@code null} listener and duplicating it otherwise - which meant a subclass intercepting flushes saw only
   * the ones that asked for no progress, silently, since the compiler is perfectly happy to call the sibling
   * method nobody overrode. Now that {@code RemoteGraphBatch} always negotiates the streaming encoding
   * (issue #7353) that split would have hidden every flush it makes, so the two paths were folded into one:
   * there is no second method to forget.
   * <p>
   * With an {@code onProgress} listener the request negotiates the streaming encoding of issue #7311
   * ({@code Accept: application/x-ndjson}) and the listener is handed every {@code progress} line as it arrives,
   * so a caller learns what the server has committed - and, since issue #7353, which temporary ids it resolved -
   * while the rest of its payload is still being read. The object returned is the terminal {@code summary} line,
   * which carries exactly the fields the buffered encoding returns, so nothing downstream of this method has to
   * know which encoding was used.
   *
   * @param onProgress notified once per chunk acknowledgement, or {@code null} to send an unnegotiated request
   *                   answered by the single buffered object
   */
  JSONObject sendBatch(final String content, final Map<String, String> queryParams,
      final Consumer<JSONObject> onProgress) {
    checkDatabaseIsOpen();

    try {
      // The streamed answer carries no request timeout, which on JDK 26+ would cap how long the load may report
      // progress; sendStreamed bounds the wait for the headers and then every read of the body (issue #8473).
      final HttpRequest.Builder builder = createRequestBuilder("POST", batchUrl(queryParams), onProgress == null)
          .POST(HttpRequest.BodyPublishers.ofString(content))
          .header("Content-Type", NDJSON_CONTENT_TYPE);

      if (onProgress != null)
        return readStreamedBatch(sendStreamed(builder.header("Accept", NDJSON_CONTENT_TYPE).build(), streamSilenceMs()),
            onProgress);

      final HttpResponse<String> response = sendWithWatchdog(builder.build());

      // GraphBatch commits internally every commitEvery records (issue #5862), so unlike a single
      // begin/commit/rollback a non-200 response here can still carry chunks the server already made
      // durable (see PostBatchHandler's partialCommit responses): the bookmark is captured unconditionally,
      // not only on success, or a READ_YOUR_WRITES client would silently miss the records that did commit.
      captureResponseHeaders(response);

      if (response.statusCode() != 200) {
        final Exception detail = manageException(response, "batch import");
        throw new DatabaseOperationException("Error on batch import", detail);
      }

      return new JSONObject(response.body());
    } catch (final DatabaseOperationException e) {
      throw e;
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new DatabaseOperationException("Error on batch import", e);
    } catch (final Exception e) {
      throw new DatabaseOperationException("Error on batch import", e);
    }
  }

  /** The {@code POST /api/v1/batch} URL with the caller's options rendered as its query string. */
  private String batchUrl(final Map<String, String> queryParams) {
    final StringBuilder urlBuilder = new StringBuilder(getDatabaseUrl("batch"));
    if (queryParams != null && !queryParams.isEmpty()) {
      urlBuilder.append('?');
      boolean first = true;
      for (final Map.Entry<String, String> entry : queryParams.entrySet()) {
        if (!first)
          urlBuilder.append('&');
        urlBuilder.append(entry.getKey()).append('=').append(entry.getValue());
        first = false;
      }
    }
    return urlBuilder.toString();
  }

  /**
   * Consumes the streaming answer of a bulk load: dispatches every {@code progress} line to the listener and
   * returns the terminal {@code summary} (issue #7311).
   * <p>
   * A server that answered with the buffered encoding after being asked for the stream is an older node, and is
   * read as the single object it is rather than fed to the line reader - the same fallback check
   * {@code query()} makes for the streaming query, and for the same reason: without it the driver would fail
   * somewhere in the middle of a body that is perfectly valid.
   * <p>
   * A stream that ends with neither {@code summary} nor {@code error} did not arrive whole - a dropped
   * connection, a proxy that cut it - and is raised as a failure rather than returned as a load with no
   * counters, which would look to the caller exactly like a load of an empty payload.
   */
  private JSONObject readStreamedBatch(final HttpResponse<InputStream> response,
      final Consumer<JSONObject> onProgress) throws IOException {

    final String contentType = response.headers().firstValue("Content-Type").orElse("");
    if (!contentType.toLowerCase(Locale.ROOT).contains(NDJSON_CONTENT_TYPE)) {
      // Compatibility only: reachable against a server that predates issue #7311 and ignored the Accept header.
      // Deliberately not routed through manageException, which wants an HttpResponse<String> this path does not
      // have - and building one to reuse it would add a conversion to a branch whose only job is to surface a
      // server too old to stream, on its way to being unreachable.
      try (final InputStream in = response.body()) {
        final String body = new String(in.readAllBytes(), DatabaseFactory.getDefaultCharset());
        // A failed status is no proof of an old server: the server's own refusals and a proxy's error page (issue
        // #11387) arrive without the streaming encoding too. Mapped as the buffered batch path maps them, so the
        // status and the server's type survive, and a page that is not JSON reaches the message bounded
        if (response.statusCode() != 200)
          throw new DatabaseOperationException("Error on batch import (HTTP " + response.statusCode() + ")",
              manageException(response.statusCode(), body, "batch import"));
        return new JSONObject(body);
      }
    }

    try (final BufferedReader reader = new BufferedReader(
        new InputStreamReader(response.body(), DatabaseFactory.getDefaultCharset()))) {
      for (String line = reader.readLine(); line != null; line = reader.readLine()) {
        if (line.isBlank())
          continue;
        final JSONObject event = new JSONObject(line);
        if (event.has("progress")) {
          onProgress.accept(event.getJSONObject("progress"));
          continue;
        }
        if (event.has("summary")) {
          final JSONObject summary = event.getJSONObject("summary");
          // The bookmark of issue #5862 rides in the terminal line on this encoding, because the response has
          // already started by the time the server knows it and a header set then would be dropped in silence.
          if (summary.has("commitIndex"))
            updateLastCommitIndex(summary.getLong("commitIndex"));
          return summary;
        }
        if (event.has("error")) {
          final JSONObject error = event.getJSONObject("error");
          if (error.has("commitIndex"))
            updateLastCommitIndex(error.getLong("commitIndex"));
          throw new DatabaseOperationException("Error on batch import (status " + error.getInt("status", 0) + "): "
              + error.getString("error", "no message") + ". The load is not atomic: "
              + error.getLong("verticesCreated", 0) + " vertices and " + error.getLong("edgesCreated", 0)
              + " edges were attempted before it failed, and the chunks before the failure are durable - "
              + "re-sending the whole payload would duplicate them");
        }
      }
    }

    throw new DatabaseOperationException(
        "The streamed batch answer ended without a summary or an error line, so the load did not complete and how "
            + "much of it was committed is unknown");
  }

  protected ResultSet createResultSet(final JSONObject response) {
    final ResultSet resultSet = new InternalResultSet();

    if (getMaxResultRows() == null && response.getBoolean("truncated", false))
      // The server dropped rows this driver never asked to drop: without this the caller would receive a
      // partial ResultSet indistinguishable from a complete one, and would silently disagree with the same
      // query executed on the embedded API (issue #5711). An application that set its own cap with
      // setMaxResultRows() asked for the truncation, so it is not warned about it - the same rule the server
      // applies to a request carrying its own 'limit', and what keeps a paging application out of the log.
      LogManager.instance().log(this, Level.WARNING,
          "The server truncated the result set to %d rows (its limit is %d): the returned result is incomplete. Add an explicit "
              + "LIMIT to the query, or raise the cap with RemoteDatabase.setMaxResultRows().",
          response.getInt("returned", -1), response.getInt("limit", -1));

    final JSONArray resultArray = response.getJSONArray("result");
    for (int i = 0; i < resultArray.length(); ++i) {
      final JSONObject result = resultArray.getJSONObject(i);
      ((InternalResultSet) resultSet).add(json2Result(result));
    }
    // The facets of a SELECT ... FACETS query, in the one shape every transport shares
    if (response.has("facets"))
      ((InternalResultSet) resultSet).setFacets(json2Facets(response.getJSONObject("facets")));
    return resultSet;
  }

  /**
   * The facets of a response, their values decoded as {@link #json2Result} decodes a projection row's (final review C-I8): a terms
   * facet whose {@code @props} hint names a type JSON does not round-trip has its values restored to that type, exactly as a column
   * with that hint; any other value is kept as the JSON parse gives it, as a row's would be.
   */
  FacetResults json2Facets(final JSONObject facets) {
    return FacetResults.fromJSON(facets, (value, type) -> type != null ? convertWithHint(value, new ColumnTypeHint(type, null)) : value);
  }

  protected Result json2Result(final JSONObject result) {
    // Issue #8332: every row is converted to a Map exactly once. Whether it is a record is answered on the parsed
    // JSON, so a projection row, which carries no @cat, no longer pays a toMap() in json2Record() only to learn that,
    // and then a second one below.
    if (result.has(CAT_PROPERTY)) {
      final Record record = json2Record(result);
      if (record != null)
        return new ResultInternal(record);
    }

    // toMap() hands back a fresh LinkedHashMap nobody else holds, so the row is typed and stripped in place.
    final Map<String, Object> map = result.toMap();
    // Issue #4267: honor the per-column type hints emitted by JsonSerializer.serializeResult so
    // numeric aggregates like count(*) preserve their declared Java type (e.g. Long) instead of
    // collapsing to the JSONObject default of Integer when the value fits in 32 bits. Matches the
    // behavior of the gRPC client, which already routes the value through a typed channel.
    final Map<String, ColumnTypeHint> propTypes = map.containsKey(Property.PROPERTY_TYPES_PROPERTY) ?
        propertyTypeHints((String) map.remove(Property.PROPERTY_TYPES_PROPERTY)) :
        Collections.emptyMap();
    // Issue #9804: the hint is the ONLY key of the metadata vocabulary this row can carry. The row has no @cat, so it is a
    // projection and the server wrote every other key as a column name chosen by the query: a record never carries @props
    // (serializeResult emits it for a non-element row alone), and a row carrying @rid, @type, @in or @out is one that selected
    // them - SELECT @rid always does, its LINK column being what arms the hint - or a Gremlin map named by ArcadeGremlin
    for (final Map.Entry<String, Object> entry : map.entrySet()) {
      final Object value = entry.getValue();
      if (value == null)
        continue;
      // Issue #12184: a column holding a record (Cypher RETURN a, r, b; SQL @this, first(out())), or a list, map or path holding
      // records (collect(a), {who: a}, a path's nodes and relationships), arrives as the records' JSON with their @cat, and is
      // rebuilt as the records a whole-row record is. The column's hint must not touch what was rebuilt: it is written for the
      // JSON, and a LINK hint converted the record's map to an Identifiable, which kept the strings that parse as RIDs (@rid,
      // @in, @out) and dropped every property.
      final Record record = recordOf(value);
      if (record != null) {
        entry.setValue(record);
        continue;
      }
      if (rebuildRecordsIn(value))
        continue;
      final ColumnTypeHint hint = propTypes.get(entry.getKey());
      if (hint != null)
        entry.setValue(convertWithHint(value, hint));
    }
    return new ResultInternal(map);
  }

  /**
   * The record a value of a projection column describes as JSON, or null when the value is not one: a map that carries a record's
   * {@code @cat} and the {@code @type} that names its type (issue #12184). A map with the key and no type is a map the query built,
   * and building it as a record would ask the schema for a type it does not have.
   */
  private Record recordOf(final Object value) {
    return value instanceof Map<?, ?> map && map.get(Property.TYPE_PROPERTY) instanceof String ? map2Record(map) : null;
  }

  /**
   * Replaces, in place, every record held as JSON by the list or map {@code container} - at any depth, in the lists, maps and
   * path objects it holds - with the record it describes, and tells whether it replaced any (issue #12184). Nothing is allocated for
   * a container that holds none. In place is safe: a row is converted by {@code toMap()}, which hands back a tree of fresh
   * {@code LinkedHashMap}s and {@code ArrayList}s that nobody else holds. A record's own map is never walked: it is the record's
   * attributes, and the record reads its nested values itself.
   *
   * @return false when {@code container} is not a list or a map, or holds no record
   */
  @SuppressWarnings("unchecked")
  private boolean rebuildRecordsIn(final Object container) {
    boolean rebuilt = false;
    if (container instanceof List<?> list) {
      final ListIterator<Object> iterator = ((List<Object>) list).listIterator();
      while (iterator.hasNext()) {
        final Object item = iterator.next();
        final Record record = recordOf(item);
        if (record != null) {
          iterator.set(record);
          rebuilt = true;
        } else
          rebuilt |= rebuildRecordsIn(item);
      }
    } else if (container instanceof Map<?, ?> map) {
      for (final Map.Entry<Object, Object> entry : ((Map<Object, Object>) map).entrySet()) {
        final Object item = entry.getValue();
        final Record record = recordOf(item);
        if (record != null) {
          entry.setValue(record);
          rebuilt = true;
        } else
          rebuilt |= rebuildRecordsIn(item);
      }
    }
    return rebuilt;
  }

  /**
   * Returns the parsed form of a row's {@code @props} hint. Every row of a projection carries the identical string, so
   * the last one parsed is kept and handed back while the rows keep matching it, instead of splitting and parsing the
   * string again for every row (issue #8332). A row of a different shape simply replaces it.
   * <p>
   * The cache is one immutable holder swapped as a whole, so a thread reading it sees either a complete pair or the
   * previous one, and the worst a race costs is one extra parse.
   */
  Map<String, ColumnTypeHint> propertyTypeHints(final String propTypesAsString) {
    if (propTypesAsString == null || propTypesAsString.isEmpty())
      return Collections.emptyMap();

    final ParsedPropertyTypes last = lastParsedPropertyTypes;
    if (last != null && last.source().equals(propTypesAsString))
      return last.hints();

    final Map<String, ColumnTypeHint> parsed = parsePropertyTypes(propTypesAsString);
    lastParsedPropertyTypes = new ParsedPropertyTypes(propTypesAsString, parsed);
    return parsed;
  }

  /**
   * Restores a projection column value to its declared Java type using the per-column {@code @props}
   * hint. Temporal columns honor the configured date/datetime implementation (matching the schema
   * driven document path), and - issue #4849 - a LIST/MAP column carrying an element-type hint has
   * every item coerced to that element type, so a projected {@code List}/{@code Map} of temporals
   * reaches the caller as {@code List<LocalDateTime>}/{@code Map<String,LocalDateTime>} instead of a
   * raw container of epoch-millis {@code Long} values.
   */
  private Object convertWithHint(final Object value, final ColumnTypeHint hint) {
    if (hint.elementType() != null) {
      final Class<?> elementImplementation = javaImplementationForType(hint.elementType());
      if (value instanceof List<?> list) {
        final List<Object> converted = new ArrayList<>(list.size());
        for (final Object item : list)
          converted.add(item == null ? null : bindLink(Type.convertOrKeep(null, item, elementImplementation)));
        return converted;
      }
      if (value instanceof Map<?, ?> map) {
        final Map<Object, Object> converted = new LinkedHashMap<>(map.size());
        for (final Map.Entry<?, ?> mapEntry : map.entrySet())
          converted.put(mapEntry.getKey(),
              mapEntry.getValue() == null ? null : bindLink(Type.convertOrKeep(null, mapEntry.getValue(), elementImplementation)));
        return converted;
      }
    }
    return bindLink(Type.convertOrKeep(null, value, javaImplementationForType(hint.type())));
  }

  /**
   * A link this driver decoded, bound to this database, and any other value as it is. The conversion has no embedded database to
   * give {@code RID.create()}, so it answers a plain {@link RID}, and {@code rid.asDocument()} on a plain RID looks for a database
   * active on the calling thread, which an application that only uses a remote client never has (issue #12603). The record's own
   * identity was already bound ({@link #newRID(String)}); this binds the links it holds the same way, as the embedded API does.
   * Only a RID is touched: any other value costs one type check.
   */
  private Object bindLink(final Object value) {
    return bindLink(this, value);
  }

  /** {@code value} with a link bound to {@code database}; see {@link #bindLink(Object)} (issue #12603). */
  static Object bindLink(final RemoteDatabase database, final Object value) {
    return value instanceof RID rid ? bindRID(database, rid) : value;
  }

  /**
   * {@code rid} bound to {@code database} when it is a plain {@link RID} (issue #12603). Any subclass is kept as it is: a
   * {@link DatabaseRID} is bound already, and another kind carries state a copy would drop.
   */
  static RID bindRID(final RemoteDatabase database, final RID rid) {
    return rid.getClass() == RID.class ? new DatabaseRID(database, rid) : rid;
  }

  private Class<?> javaImplementationForType(final Type type) {
    if (type == Type.DATE)
      return serializer.getDateImplementation();
    if (type == Type.DATETIME)
      return serializer.getDateTimeImplementation();
    return type.getDefaultJavaType();
  }

  /**
   * Parses a {@code @props} hint ({@code "name:typeId,..."}, a collection column optionally followed by its element type
   * id in parentheses) into an unmodifiable map. Shared with {@link RemoteImmutableDocument}.
   */
  static Map<String, ColumnTypeHint> parsePropertyTypes(final String propTypesAsString) {
    if (propTypesAsString == null || propTypesAsString.isEmpty())
      return Collections.emptyMap();

    final Map<String, ColumnTypeHint> propTypes = new HashMap<>();
    for (final String entry : propTypesAsString.split(",")) {
      final int sep = entry.lastIndexOf(':');
      if (sep <= 0 || sep == entry.length() - 1)
        continue;
      final String fieldName = entry.substring(0, sep);
      String typePart = entry.substring(sep + 1);

      // Issue #4849: an optional element-type id is encoded in parentheses for collection columns,
      // e.g. "dates:9(6)" -> LIST(9) of DATETIME(6).
      Type elementType = null;
      final int paren = typePart.indexOf('(');
      if (paren > 0 && typePart.endsWith(")")) {
        try {
          elementType = Type.getById((byte) Integer.parseInt(typePart.substring(paren + 1, typePart.length() - 1)));
        } catch (final NumberFormatException ignored) {
          // ignore a malformed element-type suffix and fall back to the column type only
        }
        typePart = typePart.substring(0, paren);
      }

      try {
        propTypes.put(fieldName, new ColumnTypeHint(Type.getById((byte) Integer.parseInt(typePart)), elementType));
      } catch (final NumberFormatException ignored) {
        // skip malformed entries rather than fail the whole result row
      }
    }
    return Collections.unmodifiableMap(propTypes);
  }

  /**
   * Per-column type metadata parsed from the {@code @props} hint: the column {@link Type} and, for a
   * collection column, the optional element {@link Type} (issue #4849).
   */
  record ColumnTypeHint(Type type, Type elementType) {
  }

  /** The last {@code @props} string parsed, with its parsed form (issue #8332). */
  private record ParsedPropertyTypes(String source, Map<String, ColumnTypeHint> hints) {
  }

  /**
   * Builds the record a result row describes, or returns null when the row is not a record. {@link #json2Result} calls
   * it only for a row that carries {@code @cat}: a row without it is a projection and is never offered here (#8332).
   */
  protected Record json2Record(final JSONObject result) {
    // Answered on the parsed JSON first: a row without @cat is not a record, and converting it just to find out is
    // the cost issue #8332 measured.
    if (!result.has(CAT_PROPERTY))
      return null;

    // A category no record has is answered on the parsed JSON too, so the projection it falls back to is converted once (#8332)
    final String cat = result.getString(CAT_PROPERTY);
    if (!"d".equals(cat) && !"v".equals(cat) && !"e".equals(cat))
      return null;

    return map2Record(result.toMap());
  }

  /**
   * Builds the record a parsed record JSON describes, or returns null when its {@code @cat} names no record category: the
   * shared step of a whole-row record ({@link #json2Record}) and a record held by a projection column (issue #12184).
   */
  @SuppressWarnings("unchecked")
  private Record map2Record(final Map<?, ?> map) {
    if (!(map.get(CAT_PROPERTY) instanceof String cat))
      return null;

    final Map<String, Object> attributes = (Map<String, Object>) map;
    return switch (cat) {
      case "d" -> new RemoteImmutableDocument(this, attributes);
      case "v" -> new RemoteImmutableVertex(this, attributes);
      case "e" -> new RemoteImmutableEdge(this, attributes);
      default -> null; // Or throw an exception for unknown category
    };
  }

  protected RID saveRecord(final MutableDocument record) {
    RID rid = record.getIdentity();
    // Each value travels as a PARAMETER of the CONTENT document, not as JSON text spliced into the statement: the parameter
    // encoding keeps the Java type of every value (a link, a decimal, binary, a date-time), which a JSON literal cannot, so an
    // undeclared property is stored as the embedded API stores it (issue #12186)
    final Content content = Content.of(record);
    if (rid != null) {
      // SQL UPDATE matches zero records both when the RID no longer exists (e.g. the record was deleted or the transaction
      // that created it was rolled back) and when a before-update listener vetoed the write. The first must fail with
      // RecordNotFoundException to be consistent with the embedded engine and the gRPC remote (issue #4562), the second with
      // RecordVetoedException, as the gRPC remote does (issue #10161): the probe tells them apart, on the refusal path only
      final long updated;
      try (final ResultSet result = command("sql", "update " + rid + " content " + content.json(), content.params())) {
        updated = result.hasNext() ? result.next().<Number>getProperty("count").longValue() : 0;
      }
      if (updated == 0) {
        if (recordExistsUncounted(rid))
          throw RecordVetoedException.ofUpdate(record.getTypeName(), rid);
        throw new RecordNotFoundException("Record " + rid + " not found", rid);
      }
      // each arm counts its own statistic, and only once the server confirmed the write (issue #10095)
      stats.updateRecord.incrementAndGet();
    } else {
      final ResultSet result = command("sql",
          "insert into " + Identifier.quote(record.getTypeName()) + " content " + content.json(), content.params());
      rid = insertedRID(result, record);
      trackCreatedRecord(record);
      stats.createRecord.incrementAndGet();
    }
    return rid;
  }

  protected RID saveRecord(final MutableDocument record, final String bucketName) {
    RID rid = record.getIdentity();
    if (rid != null)
      throw new IllegalStateException("Cannot update a record in a custom bucket");

    final Content content = Content.of(record);
    // Both names escaped: the bucket name is caller-supplied on this overload, and the type name is only as
    // trustworthy as whoever built the record (PR #7942 review).
    final ResultSet result = command("sql",
        "insert into " + Identifier.quote(record.getTypeName()) + " bucket " + Identifier.quote(bucketName)
            + " content " + content.json(), content.params());
    final RID newRID = insertedRID(result, record);
    trackCreatedRecord(record);
    stats.createRecord.incrementAndGet();
    return newRID;
  }

  /**
   * The CONTENT document of the INSERT/UPDATE that saves a record: its property names as JSON keys, each value bound to its
   * own top-level parameter ({@code {"name": :p0, ...}}), metadata left out. One parameter per property rather than the whole
   * document as one map parameter: the server reads a numeric array nested in a map parameter as a primitive array, which
   * would store a schemaless LIST as an ARRAY_OF_LONGS, while a top-level parameter's array stays a list (#9002). A null
   * value is written as the literal {@code null}.
   */
  private record Content(String json, Map<String, Object> params) {
    static Content of(final MutableDocument record) {
      final Map<String, Object> properties = record.toMap(false);
      final Map<String, Object> params = new HashMap<>((int) (properties.size() / 0.75f) + 1);
      final StringBuilder json = new StringBuilder(16 + properties.size() * 16).append('{');
      for (final Map.Entry<String, Object> entry : properties.entrySet()) {
        if (json.length() > 1)
          json.append(", ");
        appendJsonString(json, entry.getKey()).append(": ");
        if (entry.getValue() == null)
          json.append("null");
        else {
          final String param = "p" + params.size();
          json.append(':').append(param);
          params.put(param, entry.getValue());
        }
      }
      return new Content(json.append('}').toString(), params);
    }

    /** A property name as a double-quoted JSON string, escaped the way the SQL parser reads a JSON key back. */
    private static StringBuilder appendJsonString(final StringBuilder buffer, final String text) {
      buffer.append('"');
      for (int i = 0; i < text.length(); i++) {
        final char c = text.charAt(i);
        switch (c) {
        case '"' -> buffer.append("\\\"");
        case '\\' -> buffer.append("\\\\");
        case '\n' -> buffer.append("\\n");
        case '\r' -> buffer.append("\\r");
        case '\t' -> buffer.append("\\t");
        case '\b' -> buffer.append("\\b");
        case '\f' -> buffer.append("\\f");
        default -> {
          if (c < 0x20)
            buffer.append("\\u00").append(Character.forDigit(c >> 4, 16)).append(Character.forDigit(c & 0xF, 16));
          else
            buffer.append(c);
        }
        }
      }
      return buffer.append('"');
    }
  }

  /**
   * The {@code saveReportingVeto()} of the remote records: runs their {@code save()}, which raises {@link RecordVetoedException}
   * for a create or an update a server side listener refused, and answers that refusal as {@code false} (issue #10161).
   */
  static boolean savedUnlessVetoed(final Runnable save) {
    try {
      save.run();
      return true;
    } catch (final RecordVetoedException e) {
      return false;
    }
  }

  /**
   * Whether {@code rid} names a record, asked on the refusal path of {@link #saveRecord(MutableDocument)} and
   * {@link #deleteRecord(Record)} to tell a veto from a missing record. Not counted in any statistic: the caller made no read,
   * and the statistics count what the caller did (issue #10095). It runs in the caller's session, so inside a remote
   * transaction it sees that transaction's records.
   * <p>
   * A heuristic, as an UPDATE that matched nothing says no more: a record deleted by someone else between the UPDATE and this
   * probe reads as missing, which it is by then, and a record the UPDATE could not change for any other reason that leaves it
   * readable and raises nothing reads as vetoed. A listener's veto is the one such reason the server has today.
   */
  private boolean recordExistsUncounted(final RID rid) {
    // ASKED OF THE LEADER, AS THE UPDATE WAS: A LAGGING REPLICA COULD STILL HOLD A RECORD THE LEADER DELETED, OR NOT YET HOLD ONE
    // IT JUST CREATED
    try (final ResultSet result = (ResultSet) databaseCommand("query", "sql", "select @rid from " + rid, null, true,
        (connection, response) -> createResultSet(response))) {
      return result.hasNext();
    } catch (final RecordNotFoundException e) {
      return false;
    }
  }

  /**
   * The RID an INSERT answered. An INSERT a before-create listener vetoed answers no row at all, which used to escape as a bare
   * {@link NoSuchElementException} out of {@code save()} (issue #10161).
   */
  private static RID insertedRID(final ResultSet result, final MutableDocument record) {
    try (result) {
      if (!result.hasNext())
        throw RecordVetoedException.ofCreate(record.getTypeName());
      return result.next().getIdentity().get();
    }
  }

  protected Map<String, Object> mapArgs(final Object[] args) {
    Map<String, Object> params = null;
    if (args != null && args.length > 0) {
      // same semantics as the embedded engine: every argument is positional, a Map included (issue #9046)
      params = new HashMap<>();
      for (final Object o : args)
        params.put("" + params.size(), o);
    }
    return params;
  }

  protected void checkDatabaseIsOpen() {
    if (!open)
      throw new DatabaseIsClosedException(databaseName);
  }

  public BinarySerializer getSerializer() {
    return serializer;
  }

  public void setSerializer(final BinarySerializer serializer) {
    this.serializer = serializer;
  }
}
