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
package com.arcadedb.server.grpc;

import com.arcadedb.ContextConfiguration;
import com.arcadedb.GlobalConfiguration;
import com.arcadedb.query.opencypher.executor.steps.FinalProjectionStep;
import com.arcadedb.query.opencypher.traversal.TraversalPath;
import com.arcadedb.query.sql.parser.Identifier;
import com.arcadedb.database.Database;
import com.arcadedb.database.ProtocolContext;
import com.arcadedb.database.DatabaseContext;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.Document;
import com.arcadedb.database.Identifiable;
import com.arcadedb.database.IsolationLevels;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.database.MutableEmbeddedDocument;
import com.arcadedb.database.RID;
import com.arcadedb.database.Record;
import com.arcadedb.database.StatementSavepoint;
import com.arcadedb.engine.ComponentFile;
import com.arcadedb.engine.timeseries.AggregationLimits;
import com.arcadedb.engine.timeseries.AggregationMetrics;
import com.arcadedb.engine.timeseries.AggregationType;
import com.arcadedb.engine.timeseries.ColumnDefinition;
import com.arcadedb.engine.timeseries.LineProtocolParser.Sample;
import com.arcadedb.engine.timeseries.MultiColumnAggregationRequest;
import com.arcadedb.engine.timeseries.MultiColumnAggregationResult;
import com.arcadedb.engine.timeseries.TagFilter;
import com.arcadedb.engine.timeseries.TimeBucketGrid;
import com.arcadedb.engine.timeseries.TimeSeriesEngine;
import com.arcadedb.engine.timeseries.TimeSeriesGateway;
import com.arcadedb.engine.timeseries.TimeSeriesGateway.TypeResolution;
import com.arcadedb.engine.timeseries.TimeSeriesGateway.WriteReport;
import com.arcadedb.engine.timeseries.TimeSeriesReadBounds;
import com.arcadedb.exception.CauseChain;
import com.arcadedb.exception.CommandSemanticException;
import com.arcadedb.exception.DatabaseOperationException;
import com.arcadedb.exception.DuplicatedKeyException;
import com.arcadedb.exception.ErrorCategory;
import com.arcadedb.exception.HeapLimitExceededException;
import com.arcadedb.exception.QueryTerminatedException;
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.exception.RecordVetoedException;
import com.arcadedb.exception.TypeMismatchException;
import com.arcadedb.graph.Edge;
import com.arcadedb.graph.GraphBatch;
import com.arcadedb.graph.MutableEdge;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.graph.Vertex;
import com.arcadedb.log.LogManager;
import com.arcadedb.network.binary.ServerIsNotTheLeaderException;
import com.arcadedb.query.RunningQuery;
import com.arcadedb.query.RunningQueryRegistry;
import com.arcadedb.query.facet.FacetResults;
import com.arcadedb.query.sql.executor.CommandTimeoutOverride;
import com.arcadedb.query.sql.executor.HeapEstimator;
import com.arcadedb.query.sql.executor.QueryAdmissionGate;
import com.arcadedb.query.sql.executor.QueryHeapBudget;
import com.arcadedb.query.sql.executor.QueryHeapTracker;
import com.arcadedb.query.sql.executor.QueryStatistics;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultInternal;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.query.sql.executor.TimeSeriesQueryBounds;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.EdgeType;
import com.arcadedb.schema.Property;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import com.arcadedb.schema.VertexType;
import com.arcadedb.security.SecurityDatabaseUser;
import com.arcadedb.security.SecurityHelper;
import com.arcadedb.security.SecurityManager;
import com.arcadedb.serializer.JsonSerializer;
import com.arcadedb.server.ArcadeDBServer;
import com.arcadedb.server.HAServerPlugin;
import com.arcadedb.server.StandaloneTransactionControl;
import com.arcadedb.server.grpc.GrpcAdmissionInterceptor.CallAdmission;
import com.arcadedb.server.grpc.InsertOptions.ConflictMode;
import com.arcadedb.server.grpc.InsertOptions.TransactionMode;
import com.arcadedb.server.grpc.ProjectionSettings.ProjectionEncoding;
import com.arcadedb.server.monitor.QueryProfile;
import com.arcadedb.server.monitor.ServerQueryProfiler;
import com.arcadedb.server.monitor.TimeSeriesReadMetrics;
import com.arcadedb.server.security.ServerSecurity;
import com.arcadedb.server.security.ServerSecurityException;
import com.arcadedb.server.security.ServerSecurityUser;
import io.micrometer.core.instrument.Metrics;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonPrimitive;
import com.google.protobuf.ByteString;
import com.google.protobuf.Timestamp;
import io.grpc.Context;
import io.grpc.Metadata;
import io.grpc.Status;
import io.grpc.StatusException;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.ServerCallStreamObserver;
import io.grpc.stub.StreamObserver;

import com.arcadedb.utility.DateUtils;
import com.arcadedb.utility.StringUtils;

import java.io.File;
import java.io.IOException;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.DateTimeException;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.Collection;
import java.util.Collections;
import java.util.Date;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.ListIterator;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.logging.Level;

/**
 * gRPC Service implementation for ArcadeDB
 */
public class ArcadeDbGrpcService extends ArcadeDbServiceGrpc.ArcadeDbServiceImplBase {
  /** The {@code protocol} tag every query this service runs is metered under. */
  private static final String GRPC_PROTOCOL = GrpcProtocolContextInterceptor.GRPC_PROTOCOL;

  // Pick serializer once. The type hints are the ones of the records of linked databases, whose schema the client does not have (#15819)
  private static final JsonSerializer FAST = JsonSerializer.createJsonSerializer().setIncludeVertexEdges(false)
      .setUseVertexEdgeSize(true)
      .setUseCollectionSizeForEdges(true).setUseCollectionSize(false).setIncludeTypeHints(true);

  private static final JsonSerializer SAFE = JsonSerializer.createJsonSerializer().setIncludeVertexEdges(false)
      .setUseVertexEdgeSize(true)
      .setUseCollectionSizeForEdges(false).setUseCollectionSize(false).setIncludeTypeHints(true);

  private static final int GRAPH_BATCH_VERTEX_BUFFER = 10_000;

  /**
   * Past this many temp IDs the mapping is dropped from {@link GraphBatchResult} instead of travelling with it,
   * and the caller is told so through {@code id_mapping_omitted} / {@code id_mapping_size}. Mirrors the HTTP
   * endpoint's {@code MAX_ID_MAPPING_IN_RESPONSE}: a mapping of a few million vertices is both larger than the
   * default 4 MB gRPC message limit (which would fail the whole load at the very end, after everything was
   * committed) and larger than any caller can usefully consume in one response. Callers that need it regardless
   * set {@code return_id_mapping=true}; callers that never need it set false and lift the ceiling entirely.
   */
  private static final int GRAPH_BATCH_MAX_ID_MAPPING = 10_000;

  /**
   * Ceiling on the vertex buffer a caller may ask for. The buffer is a caller-supplied list length held for the
   * whole stream, so without a bound a single request could name a size large enough to exhaust the server's
   * heap before sending a second chunk. The cap is far above any legitimate setting: the reason to touch this
   * option at all is to make the buffer smaller than the 10,000 default, not larger, one buffer being one Raft
   * entry on a replicated database.
   */
  private static final int GRAPH_BATCH_MAX_VERTEX_BUFFER = 1_000_000;

  /**
   * The approximate heap the records a graph batch load buffers may take before they are written, for the vertices waiting here and
   * for the properties of the edges waiting in the {@link GraphBatch}. A buffer is flushed when it reaches either this or its number
   * of records. Well above what a default buffer of ordinary records takes, so only a load of large records commits in smaller
   * units. It bounds a buffer, not a record: a larger record is flushed on its own.
   */
  static final long GRAPH_BATCH_MAX_BUFFER_BYTES = 32L * 1024 * 1024;

  /** The longest {@code temp_id} a vertex may declare, in characters: every one of them is kept until the load ends. */
  static final int GRAPH_BATCH_MAX_TEMP_ID_LENGTH = 4 * 1024;

  /** What a {@code temp_id} takes beside its text while the load keeps it: the entry of the map and the RID. */
  private static final int GRAPH_BATCH_TEMP_ID_ENTRY_BYTES = HeapEstimator.HASH_ENTRY_BYTES + 24;

  // Transaction management - now stores TransactionContext with executor for thread affinity
  private final Map<String, TransactionContext> activeTransactions = new ConcurrentHashMap<>();

  /**
   * Holds transaction state including a single-thread executor to ensure all
   * transaction operations run on the same thread (required by ArcadeDB's thread-local transactions).
   */
  static final class TransactionContext {
    final Database           db;
    // A raw ThreadPoolExecutor (not just ExecutorService) so requireTransactionStillActive's test coverage
    // can poll getQueue().size() for deterministic finalize-races-dispatch synchronization instead of a
    // fixed sleep (issue #6709 cycle-2 review); behaviorally identical to the previous
    // Executors.newSingleThreadExecutor(...) call, which returns exactly this configuration wrapped.
    final ThreadPoolExecutor executor;
    final String             txId;
    // Principal that opened this transaction. Bound at beginTransaction so a transaction-scoped RPC can
    // reject any caller other than the owner. Null only when the transaction was opened on a server with
    // security disabled (open mode), where there is no authenticated identity to bind to.
    final String          owner;
    // The owner as the transaction authenticated it. Its statements run on the transaction's own thread, long after the call
    // that began it, so each of them resolves the owner again through this, and runs with what the owner holds NOW. Null when
    // the server authenticates nobody
    final GrpcCallUser    user;
    final long            createdAtMs;
    volatile long         lastAccessMs;
    // Statements of this transaction that are executing right now: a transaction in the middle of one is in use, however long
    // the statement outlasts the idle window, and the idle reaper must not roll it back under it (issue #13253)
    final AtomicInteger   runningStatements = new AtomicInteger();
    // A statement running in this transaction was terminated (issue #9689): it is rolled back, and a commit that claimed
    // the transaction while the statement still ran - its task queued behind the statement's - must not publish anything
    volatile boolean      terminated;
    // A statement running in this transaction failed (issue #11961): the transaction was rolled back on its own thread, as
    // HTTP, Postgres and Bolt do, and stays registered so the client learns it at its next call: a statement is refused, a
    // commit answers committed=false and a rollback ends it. Written and read on the transaction's own thread
    volatile boolean      failed;
    // The ENGINE's transaction object behind this gRPC transaction, captured once on the dedicated thread right
    // after database.begin() (issue #8134). Its commit counter is the only witness that a statement with a
    // BATCH boundary published part of the caller's block: LocalDatabase.begin() reuses the same context object
    // for the next transaction and the counter is never reset, which is exactly what the HTTP handler relies on
    // when it holds the session's TransactionContext across a request.
    // Fully qualified because this class is itself called TransactionContext - as is the protobuf message the
    // requests carry - so all three names meet in this file and only one of them can be the short one.
    volatile com.arcadedb.database.TransactionContext engineTransaction;

    TransactionContext(Database db, String txId, String owner) {
      this(db, txId, owner, null);
    }

    TransactionContext(final Database db, final String txId, final String owner, final GrpcCallUser user) {
      this.db = db;
      this.txId = txId;
      this.owner = owner;
      this.user = user;
      this.createdAtMs = System.currentTimeMillis();
      this.lastAccessMs = this.createdAtMs;
      // Single-thread executor ensures all tx operations happen on the same thread. Built directly (not via
      // Executors.newSingleThreadExecutor, which hides its ThreadPoolExecutor behind a non-tunable wrapper)
      // so callers can inspect it, e.g. getQueue().size() in tests.
      this.executor = new ThreadPoolExecutor(1, 1, 0L, TimeUnit.MILLISECONDS, new LinkedBlockingQueue<>(), r -> {
        // The thread ends with the transaction: its contexts go with it, not with the dead-thread sweep that runs every 1000
        // init() calls, which left hundreds of them (page lists, undo journals) on the heap of a busy server
        Thread t = new Thread(() -> {
          try {
            r.run();
          } finally {
            DatabaseContext.INSTANCE.releaseCurrentThreadContextsIfIdle();
          }
        }, "arcadedb-tx-" + txId);
        t.setDaemon(true);
        return t;
      });
    }

    /**
     * Records that the transaction has just been used so the idle reaper does not reclaim it while a client is
     * actively working with it.
     */
    void touch() {
      this.lastAccessMs = System.currentTimeMillis();
    }

    /** True when the transaction has been unused for {@code idleMs}: no statement is running in it and the last use is that old. */
    boolean isIdleFor(final long idleMs, final long now) {
      return runningStatements.get() == 0 && now - lastAccessMs >= idleMs;
    }

    void shutdown() {
      executor.shutdown();
    }
  }

  // Database connection pool
  private final Map<String, Database> databasePool = new ConcurrentHashMap<>();

  // Track highest answered chunk (applied or failed) per session for idempotency
  private final Map<String, Long> sessionWatermark = new ConcurrentHashMap<>();

  /** The {@code InsertError} code of the acknowledgement of a replayed chunk that had been answered as failed (issue #15386). */
  static final String CHUNK_ALREADY_FAILED = "CHUNK_ALREADY_FAILED";

  // ArcadeDB server reference (optional, for accessing existing databases)
  private final ArcadeDBServer arcadeServer;

  /** Stands in for a server that was not supplied; reads through to each setting's process-wide value. */
  private static final ContextConfiguration EMPTY_CONFIGURATION = new ContextConfiguration();

  /**
   * This server's configuration, or an empty overlay when the service was built without one.
   * <p>
   * Every gRPC setting read through here is SCOPE.SERVER, so it is authoritative in the SERVER's own
   * {@link ContextConfiguration} - which is what the server configuration file, {@code SET SERVER SETTING} and the
   * MCP {@code set_server_setting} tool all write into. The {@link GlobalConfiguration} enum is populated by
   * {@code readConfiguration()} alone, i.e. by a system property or an environment variable, so reading the enum
   * directly ignored every other channel the scope advertises, silently (issue #7233).
   */
  ContextConfiguration serverConfiguration() {
    return arcadeServer != null ? arcadeServer.getConfiguration() : EMPTY_CONFIGURATION;
  }

  // Database directory path
  private final String databasePath;

  // Idle reaper defaults (milliseconds). A registered transaction idle longer than maxIdle, or older than maxAge
  // (when > 0), is rolled back and released so an abandoned client cannot leak its executor thread, open
  // transaction and database reference forever.
  static final long DEFAULT_TX_MAX_IDLE_MS      = 300_000L; // 5 minutes
  static final long DEFAULT_TX_MAX_AGE_MS       = 0L;       // disabled by default
  static final long DEFAULT_TX_REAPER_PERIOD_MS = 30_000L;  // 30 seconds

  // Concurrent-transaction caps (issue #5048). Each open transaction owns a dedicated executor thread, so an
  // unbounded number of concurrent transactions is a thread/memory-exhaustion DoS vector for an authenticated
  // client. A non-positive value disables the corresponding bound.
  static final int DEFAULT_MAX_CONCURRENT_TX               = 1_000;
  static final int DEFAULT_MAX_CONCURRENT_TX_PER_PRINCIPAL = 100;

  // How long the thread of an InsertBidirectional stream that holds no transaction of its own outlives its last message
  static final long BIDI_IDLE_THREAD_MS = 1_000L;

  // Sentinel used as the per-principal counter key when a transaction is opened on a security-disabled server
  // (no authenticated identity to bind to).
  private static final String ANONYMOUS_PRINCIPAL = "";

  /** The three values of {@code @cat}, immutable and shared by every record that carries one. */
  private static final GrpcValue CATEGORY_VERTEX   = GrpcValue.newBuilder().setStringValue("v").build();
  private static final GrpcValue CATEGORY_EDGE     = GrpcValue.newBuilder().setStringValue("e").build();
  private static final GrpcValue CATEGORY_DOCUMENT = GrpcValue.newBuilder().setStringValue("d").build();

  private final long                     txMaxIdleMs;
  private final long                     txMaxAgeMs;
  private final ScheduledExecutorService txReaper;

  private final int                            maxConcurrentTransactions;
  private final int                            maxConcurrentTransactionsPerPrincipal;
  private final AtomicInteger                  globalTransactionCount     = new AtomicInteger();
  private final Map<String, AtomicInteger>     perPrincipalTransactionCount = new ConcurrentHashMap<>();
  // The slots of the open InsertStream and InsertBidirectional calls that hold a transaction of their own
  private final Set<StreamTransactionSlot>     streamTransactionSlots     = ConcurrentHashMap.newKeySet();

  public ArcadeDbGrpcService(String databasePath, ArcadeDBServer server) {
    this(databasePath, server, DEFAULT_TX_MAX_IDLE_MS, DEFAULT_TX_MAX_AGE_MS, DEFAULT_TX_REAPER_PERIOD_MS);
  }

  public ArcadeDbGrpcService(String databasePath, ArcadeDBServer server, final long txMaxIdleMs, final long txMaxAgeMs,
      final long txReaperPeriodMs) {
    this(databasePath, server, txMaxIdleMs, txMaxAgeMs, txReaperPeriodMs, DEFAULT_MAX_CONCURRENT_TX,
        DEFAULT_MAX_CONCURRENT_TX_PER_PRINCIPAL);
  }

  public ArcadeDbGrpcService(String databasePath, ArcadeDBServer server, final long txMaxIdleMs, final long txMaxAgeMs,
      final long txReaperPeriodMs, final int maxConcurrentTransactions, final int maxConcurrentTransactionsPerPrincipal) {
    this.databasePath = databasePath;
    this.arcadeServer = server;
    this.txMaxIdleMs = txMaxIdleMs;
    this.txMaxAgeMs = txMaxAgeMs;
    this.maxConcurrentTransactions = maxConcurrentTransactions;
    this.maxConcurrentTransactionsPerPrincipal = maxConcurrentTransactionsPerPrincipal;

    // Start the reaper only when at least one expiry bound is active and a positive period is configured.
    // A non-positive maxIdleMs/maxAgeMs disables that individual bound; non-positive for both (or a non-positive
    // period) disables the reaper entirely.
    if ((txMaxIdleMs > 0 || txMaxAgeMs > 0) && txReaperPeriodMs > 0) {
      this.txReaper = Executors.newSingleThreadScheduledExecutor(r -> {
        final Thread t = new Thread(r, "arcadedb-grpc-tx-reaper");
        t.setDaemon(true);
        return t;
      });
      this.txReaper.scheduleWithFixedDelay(this::reapIdleTransactions, txReaperPeriodMs, txReaperPeriodMs,
          TimeUnit.MILLISECONDS);
    } else {
      this.txReaper = null;
    }
  }

  /**
   * Returns the active transaction count, exposed for testing and monitoring.
   */
  int getActiveTransactionCount() {
    return activeTransactions.size();
  }

  /**
   * Returns whether the idle-transaction reaper is running. Exposed for testing the configuration wiring.
   */
  boolean isIdleReaperActive() {
    return txReaper != null;
  }

  /**
   * Returns whether the idle-transaction reaper thread has actually terminated (as opposed to merely
   * configured, or merely told to shut down). Unlike {@link #isIdleReaperActive()} - which only reflects
   * the constructor-time decision and stays {@code true} forever once a reaper was created - this reflects
   * live state, so it is the right check for "did {@link #close()} actually stop the background thread"
   * (issue #6756). {@code shutdownNow()} returns as soon as shutdown is requested, so
   * {@code isShutdown()} alone would be true well before the thread has actually stopped running; wait
   * (briefly, bounded) for real termination instead.
   */
  boolean isIdleReaperShutdown() {
    if (txReaper == null)
      return true;
    if (!txReaper.isShutdown())
      return false;
    try {
      return txReaper.awaitTermination(2, TimeUnit.SECONDS);
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
      return false;
    }
  }

  /**
   * Returns the number of open transactions currently attributed to the given principal. Exposed for testing the
   * per-principal concurrency cap.
   */
  int getTransactionCountForPrincipal(final String owner) {
    final AtomicInteger counter = perPrincipalTransactionCount.get(owner == null ? ANONYMOUS_PRINCIPAL : owner);
    return counter == null ? 0 : counter.get();
  }

  /**
   * Registers a synthetic transaction directly, bypassing beginTransaction's authorization and concurrency-cap
   * machinery. Exposed for deterministically testing the finalize-races-dispatch guard (issue #6709) without a
   * real timing race: the returned context can be finalized with {@link #finalizeTransactionForTesting} to
   * simulate a concurrent commitTransaction/rollbackTransaction/idle-reap winning the race.
   */
  TransactionContext registerTransactionForTesting(final String txId) {
    final TransactionContext txCtx = new TransactionContext(null, txId, null);
    activeTransactions.put(txId, txCtx);
    return txCtx;
  }

  /**
   * Removes a transaction registered via {@link #registerTransactionForTesting} and shuts down its executor,
   * simulating a concurrent commitTransaction/rollbackTransaction/idle-reap finalizing it. Exposed for testing
   * issue #6709.
   */
  void finalizeTransactionForTesting(final String txId) {
    final TransactionContext txCtx = activeTransactions.remove(txId);
    if (txCtx != null)
      txCtx.shutdown();
  }

  /**
   * Returns the transaction context currently registered under {@code txId}, or {@code null} if none.
   * Exposed for testing the finalize-races-dispatch guard (issue #6709) against a real, network-driven RPC:
   * lets a test occupy a real transaction's dedicated executor with a synthetic blocking task before racing a
   * client-issued RPC against a concurrent {@link #finalizeTransactionForTesting}.
   */
  TransactionContext getActiveTransactionForTesting(final String txId) {
    return activeTransactions.get(txId);
  }

  /**
   * Atomically reserves a slot for a new transaction against the global and per-principal caps. Returns {@code true}
   * when both bounds admit the transaction; on rejection no counter is left incremented. A non-positive cap disables
   * that bound. Reserving before the dedicated executor thread is created is what makes the cap effective against a
   * beginTransaction flood: the thread is never allocated for a rejected request.
   */
  boolean tryReserveTransactionSlot(final String owner) {
    final int global = globalTransactionCount.incrementAndGet();
    if (maxConcurrentTransactions > 0 && global > maxConcurrentTransactions) {
      globalTransactionCount.decrementAndGet();
      return false;
    }

    // Reserve the per-principal slot under an atomic compute so admission and the counter mutation happen as one
    // step per key; this also lets releaseTransactionSlot remove the entry at zero without racing a concurrent
    // reserve, keeping perPrincipalTransactionCount from growing unbounded across many distinct principals.
    // The per-principal cap does not apply to the anonymous principal (security-disabled server): a single shared
    // identity is not a fairness boundary, so only the global cap bounds it. The count is still tracked for metrics.
    final String key = owner == null ? ANONYMOUS_PRINCIPAL : owner;
    final int perPrincipalCap = owner == null ? 0 : maxConcurrentTransactionsPerPrincipal;
    final boolean[] admitted = { true };
    perPrincipalTransactionCount.compute(key, (k, counter) -> {
      if (counter == null)
        return new AtomicInteger(1);
      if (perPrincipalCap > 0 && counter.get() >= perPrincipalCap) {
        admitted[0] = false;
        return counter;
      }
      counter.incrementAndGet();
      return counter;
    });

    if (!admitted[0]) {
      globalTransactionCount.decrementAndGet();
      return false;
    }
    return true;
  }

  /**
   * Releases a previously reserved transaction slot. Called exactly once per successful reservation when the
   * transaction is torn down (commit, rollback, reap, or a failed begin) so the caps track live transactions. The
   * per-principal entry is dropped when its count returns to zero so the map does not accumulate stale keys.
   */
  void releaseTransactionSlot(final String owner) {
    globalTransactionCount.decrementAndGet();
    final String key = owner == null ? ANONYMOUS_PRINCIPAL : owner;
    perPrincipalTransactionCount.computeIfPresent(key, (k, counter) -> counter.decrementAndGet() <= 0 ? null : counter);
  }

  /** What a caller beyond the concurrent-transaction caps is answered, whatever asked for the transaction. */
  private static Status tooManyTransactionsStatus() {
    return Status.RESOURCE_EXHAUSTED.withDescription(
        "Too many concurrent transactions; retry after committing or rolling back open transactions");
  }

  /**
   * The slot of a streamed insert that holds a transaction of its own ({@link #holdsOwnTransaction}), reserved against the same
   * caps as a transaction begun by {@code BeginTransaction} and before the stream begins anything. It also carries what the idle
   * reaper needs: whether a message of the stream is being worked on, and when the last one was done.
   * <p>
   * Created with the message that reserved it counted as running: the handler closes every message with {@link #exit()}.
   */
  private final class StreamTransactionSlot {
    private final String          owner;
    // Ends the stream if it is still idle, answering whether it did. Runs on the reaper thread
    private final BooleanSupplier endIfIdle;
    private final AtomicInteger   runningMessages = new AtomicInteger(1);
    private final AtomicBoolean   released        = new AtomicBoolean();
    private volatile long         lastAccessMs    = System.currentTimeMillis();

    private StreamTransactionSlot(final String owner, final BooleanSupplier endIfIdle) {
      this.owner = owner;
      this.endIfIdle = endIfIdle;
    }

    void enter() {
      runningMessages.incrementAndGet();
    }

    void exit() {
      // the idle window counts from the end of the message, not from its arrival
      lastAccessMs = System.currentTimeMillis();
      runningMessages.decrementAndGet();
    }

    boolean isIdle() {
      return txMaxIdleMs > 0 && runningMessages.get() == 0 && System.currentTimeMillis() - lastAccessMs >= txMaxIdleMs;
    }

    /** Gives the slot back, once: every path that may be the last one of the stream calls it. */
    void release() {
      if (released.compareAndSet(false, true)) {
        streamTransactionSlots.remove(this);
        releaseTransactionSlot(owner);
      }
    }
  }

  /**
   * Reserves the slot of a streamed insert that holds a transaction of its own, or answers {@code null} when the caller has as
   * many open transactions as it may.
   */
  private StreamTransactionSlot reserveStreamTransactionSlot(final String rpc, final String owner, final BooleanSupplier endIfIdle) {
    if (!tryReserveTransactionSlot(owner)) {
      LogManager.instance().log(this, Level.WARNING,
          "%s: rejected for principal=%s - concurrent transaction limit reached (caps: global=%s, perPrincipal=%s)", rpc,
          owner != null ? owner : "<anonymous>", maxConcurrentTransactions, maxConcurrentTransactionsPerPrincipal);
      return null;
    }
    final StreamTransactionSlot slot = new StreamTransactionSlot(owner, endIfIdle);
    streamTransactionSlots.add(slot);
    return slot;
  }

  /** What the client of a streamed insert is told when it sent nothing for the whole idle window. */
  private Status idleStreamStatus(final String rpc) {
    return Status.FAILED_PRECONDITION.withDescription(rpc + ": the stream was idle for more than " + txMaxIdleMs + " ms ("
        + GlobalConfiguration.GRPC_TX_MAX_IDLE_MS.getKey() + "), so it was ended and what it had not committed yet was rolled back");
  }

  /** Whether a streamed insert with these options, outside a client transaction, keeps a transaction open between two messages. */
  private static boolean holdsOwnTransaction(final InsertOptions options) {
    // A dry run applies its rows in a transaction of its own under every mode (issue #14734)
    return options.getValidateOnly() || beginsTransactionToCommit(options);
  }

  private static boolean beginsTransactionToCommit(final InsertOptions options) {
    final TransactionMode mode = options.getTransactionMode();
    return !options.getValidateOnly() && (mode == TransactionMode.PER_STREAM || mode == TransactionMode.PER_BATCH
        || mode == TransactionMode.PER_REQUEST || mode == TransactionMode.PER_ROW);
  }

  /**
   * Looks up an active transaction and refreshes its last-access timestamp so that genuine activity keeps it alive.
   * Returns {@code null} for a blank/unknown id, preserving the previous inline behaviour.
   */
  private TransactionContext lookupActiveTransaction(final String txId) {
    if (txId == null || txId.isBlank())
      return null;
    final TransactionContext ctx = activeTransactions.get(txId);
    if (ctx != null)
      ctx.touch();
    return ctx;
  }

  /**
   * Resolves an active transaction for a transaction-scoped RPC and enforces that the caller is allowed to
   * drive it. Returns {@code null} when no transaction id was supplied (or none is registered) so the
   * caller falls back to the non-transactional path. When a transaction IS found the caller must pass the
   * same authentication + per-database authorization enforced by {@link #getDatabase} and be the principal
   * that opened it; otherwise a gRPC {@code PERMISSION_DENIED} (or {@code UNAUTHENTICATED}) is thrown. This
   * closes the transaction-hijack where a caller guessing another user's transaction id could drive it on a
   * database it cannot otherwise access.
   * <p>
   * A transaction runs in the database it was begun on, whatever the request names, so a request that names another
   * database is refused rather than run where the caller did not send it (issue #13241).
   *
   * @param requestDatabase     the database the request itself names, blank when it names none
   * @param transactionDatabase the database the request's TransactionContext names, blank when it names none
   */
  private TransactionContext resolveAuthorizedTransaction(final String txId, final DatabaseCredentials credentials,
      final String requestDatabase, final String transactionDatabase) {
    final TransactionContext txCtx = lookupActiveTransaction(txId);
    if (txCtx == null)
      return null;
    authorizeTransactionAccess(txCtx, credentials);
    requireTransactionDatabase(txCtx, requestDatabase);
    requireTransactionDatabase(txCtx, transactionDatabase);
    return txCtx;
  }

  /**
   * Refuses a request that names a database other than the one its transaction was begun on (issue #13241). The
   * transaction's own database is where every statement of it runs, so a statement addressed elsewhere would be
   * executed in a database the caller did not name and answered as a success: HTTP refuses the same mix-up with
   * "Invalid transactional context (different db)". A blank name is no name: the transaction id alone selects the
   * database, which keeps a client that sends only the id working.
   * <p>
   * Called after {@link #authorizeTransactionAccess}, so the transaction's database is named only to a caller that is
   * allowed on it and owns the transaction.
   */
  private static void requireTransactionDatabase(final TransactionContext txCtx, final String namedDatabase) {
    if (namedDatabase == null || namedDatabase.isBlank())
      return;
    final String transactionDatabase = txCtx.db.getName();
    if (!namedDatabase.equals(transactionDatabase))
      throw Status.INVALID_ARGUMENT.withDescription(
          "Invalid transactional context (different db): transaction " + txCtx.txId + " was begun on database '"
              + transactionDatabase + "', the request names database '" + namedDatabase + "'").asRuntimeException();
  }

  /**
   * Authenticates the caller and authorizes them for the transaction's REAL database (never a
   * request-supplied database name), mirroring {@link #getDatabase}'s gate, then enforces transaction
   * ownership: only the principal that opened the transaction may drive it. Throws a gRPC status exception
   * (fail-closed) on any mismatch.
   */
  private void authorizeTransactionAccess(final TransactionContext txCtx, final DatabaseCredentials credentials) {
    try {
      // Authorize against the transaction's actual database so a caller cannot lie about the database name.
      validateCredentials(credentials, txCtx.db.getName());

      final String caller = resolvedUsername(credentials);
      if (txCtx.owner != null && !txCtx.owner.equals(caller))
        throw Status.PERMISSION_DENIED.withDescription("Transaction is owned by another user").asRuntimeException();
    } catch (final StatusRuntimeException e) {
      // A refused call may be the last one that ever reaches a transaction whose owner can no longer act (the owner's own
      // calls are refused here too): the transaction is ended now, on its own thread, not left to the idle reaper
      if (txCtx.user != null && !txCtx.user.isValid())
        try {
          txCtx.executor.submit(() -> endTransactionOfInvalidUser(txCtx));
        } catch (final RejectedExecutionException ignore) {
          // already being ended by a commit, a rollback or the reaper
        }
      throw e;
    }
  }

  /**
   * True when the caller explicitly supplied a non-blank transaction id that resolves to no active
   * transaction - typically because the idle reaper already rolled it back. This is distinct from a
   * genuinely absent/blank id, which legitimately means "no external transaction, use the auto-transaction
   * path". A transaction-scoped write RPC must fail loudly in this case instead of silently auto-committing.
   */
  private static boolean isUnknownSuppliedTransaction(final String txId, final TransactionContext txCtx) {
    return txCtx == null && txId != null && !txId.isBlank();
  }

  /**
   * True when an ExecuteCommand's inline transaction context asks for a transaction around the call ({@code begin}, or the
   * {@code commit} or {@code rollback} that ends one). A context with none of them (empty, only the {@code read_only} or
   * {@code timeout_ms} hint, only {@code database}, or a blank id) asks for nothing and runs like a request without the
   * field, in the per-call transaction: it used to run in no transaction at all, so a failing script kept its earlier
   * statements (issue #14925).
   * <p>
   * The flags are read by {@link #opensCallTransaction}, the one test of "the client asked for a transaction around the call":
   * the transaction {@code executeCommandInternal} begins and the one the retry wrapper stays out of are then the same by
   * construction.
   */
  private static boolean asksForCallTransaction(final ExecuteCommandRequest req) {
    return req.hasTransaction() && opensCallTransaction(req.getTransaction());
  }

  /**
   * gRPC status for a write/stream RPC that carried a non-blank transaction id no longer registered on the
   * server. FAILED_PRECONDITION signals the client that the transaction it believed it was inside is gone,
   * so the call must not silently fall through to a per-call auto-commit and lose the atomicity the client
   * expected.
   */
  private static Status unknownTransactionStatus(final String txId) {
    return Status.FAILED_PRECONDITION.withDescription(
        "Unknown or expired transaction id: " + txId
            + " (it was committed or rolled back, ended by a terminated statement, or reaped as idle)");
  }

  /**
   * Re-checks, from inside a transaction's dedicated executor task, that {@code txCtx} is still the
   * transaction registered under its id. A concurrent commitTransaction/rollbackTransaction/idle-reap can
   * finalize the transaction and shut down its executor between a transaction-scoped RPC's initial resolve
   * (via {@link #resolveAuthorizedTransaction}) and the dispatched task actually running on it. Without this
   * check that race surfaces as an opaque {@code RejectedExecutionException} -> {@code Status.INTERNAL}
   * instead of the same friendly unknown-transaction status callers already get when the id is gone at
   * resolve time (issue #6709). Package-private so it can be exercised directly in tests without needing a
   * real timing race.
   * <p>
   * This checks map membership, not queue position, so it is intentionally stricter than the old "no
   * in-flight work is lost" FIFO guarantee documented on {@link #reapIdleTransactions}: a task that is
   * genuinely queued ahead of a concurrent finalizer's own task (and would have completed correctly under
   * that guarantee) can still observe the finalizer's {@code activeTransactions} removal - which is a cheap,
   * synchronous map operation unrelated to the executor's queue - and reject here instead of running to
   * completion. This trades a rare, previously-undefined outcome (a client-side race between an in-flight
   * write and its own commit/rollback, or a write landing in the idle-reaper's narrow re-check window) for a
   * loud, well-defined {@code FAILED_PRECONDITION} instead of silent inclusion in - or corruption by - a
   * transaction the caller no longer holds a live handle to. See {@link #submitToActiveTransaction} for the
   * companion case where the executor is already shut down before the task can even be submitted.
   */
  void requireTransactionStillActive(final TransactionContext txCtx) {
    if (activeTransactions.get(txCtx.txId) != txCtx)
      throw unknownTransactionStatus(txCtx.txId).asRuntimeException();
  }

  /**
   * Submits {@code task} onto {@code txCtx}'s dedicated executor, first re-validating (inside the submitted
   * task, via {@link #requireTransactionStillActive}) that the transaction is still the one registered under
   * its id. Also covers the narrower window where a concurrent commitTransaction/rollbackTransaction/idle-reap
   * has already finished and shut the executor down by the time this call happens: {@code submit()} itself
   * then throws {@link RejectedExecutionException} synchronously, before the task (and its liveness check)
   * ever runs. That is converted here to the same unknown-transaction status instead of leaking a raw
   * executor-internals exception up through the RPC's catch block (issue #6709 cycle-2 review).
   */
  <T> Future<T> submitToActiveTransaction(final TransactionContext txCtx, final Callable<T> task) {
    return submitToActiveTransaction(txCtx, task, false, false);
  }

  <T> Future<T> submitToActiveTransaction(final TransactionContext txCtx, final Callable<T> task,
      final boolean notFoundIsAnAnswer) {
    return submitToActiveTransaction(txCtx, task, notFoundIsAnAnswer, false);
  }

  /**
   * As {@link #submitToActiveTransaction(TransactionContext, Callable)}. A task that fails ends the transaction (issue
   * #11961): it is rolled back and every later statement of it is refused, so the commit the client sends afterwards does
   * not publish what the statements before the failure wrote.
   *
   * @param notFoundIsAnAnswer true for a call that addresses one record by its RID (LookupByRid, UpdateRecord,
   *                           DeleteRecord): a record that does not exist is the answer to the call, which wrote nothing,
   *                           not a failure of the transaction. The HTTP client asks the same with a query that matches
   *                           nothing, which leaves its session open
   * @param read               true for a call that only reads - a query through {@link Database#query}, which refuses a
   *                           statement that writes, a lookup by RID, a search or a time-series read: a client that gives up
   *                           on it - it cancels the call, its deadline expires, its connection drops - stops the read and
   *                           leaves its transaction open, since a read leaves nothing half applied in it (issue #14732).
   *                           The Java client cancels a stream it closes before its end. Any other terminate of the read
   *                           still ends the transaction (issue #9689), as HTTP keeps a session's transaction when its
   *                           client disconnects from a read (issue #9798)
   */
  <T> Future<T> submitToActiveTransaction(final TransactionContext txCtx, final Callable<T> task,
      final boolean notFoundIsAnAnswer, final boolean read) {
    // #8134: read HERE, on the thread the RPC was dispatched on, because that is where the gRPC Context is
    // attached - the transaction's dedicated executor thread has none. Every RPC that runs work inside a
    // CLIENT-MANAGED transaction comes through this method, which is why the sampling lives here rather than
    // in each of the dozen RPCs: commitTransaction and rollbackTransaction submit to the executor directly and
    // are therefore exempt, exactly as /commit is exempt from the HTTP header
    // (DatabaseAbstractHandler.reportsSessionPartialCommit()) - a transaction that committed in full has
    // nothing left to replay and must not be described as half-published.
    final GrpcSessionPartialCommitInterceptor.Verdict partialCommit =
        GrpcSessionPartialCommitInterceptor.currentVerdict();
    // The RPC's registry entry, published on the gRPC thread by GrpcAdmissionInterceptor: the statement runs on the
    // transaction's thread, so the entry goes with it there, where its checks and its commits read it (issue #9689)
    final RunningQuery runningQuery = RunningQuery.current();
    // The RPC's admission slot, taken on the gRPC thread by GrpcAdmissionInterceptor: the statement runs on the
    // transaction's thread, so the slot goes with it there, where a forward to the leader or a wait on an explicit lock
    // gives it back (issue #10140). Left behind, those releases read an empty thread and hold the slot for the whole wait
    final QueryAdmissionGate.Handoff admission = QueryAdmissionGate.getInstance().handOff();
    // The call's read consistency, read here for the same reason, and applied on the transaction's thread, where the
    // statement reads (issue #11948)
    final GrpcReadConsistencyInterceptor.ReadConsistency readConsistency = GrpcReadConsistencyInterceptor.current();
    // A transaction begun while the HA plugin had not wrapped the databases yet holds the plain instance until the plugin
    // wraps it: a statement of it that needs the Raft log is refused here, before it is handed to the transaction's thread,
    // so nothing of it runs and the transaction is left as it was (issue #14725). The flag is read before the database is
    // looked at: once it is clear every database is wrapped, this one included, and the statement runs through the wrapper
    GrpcReadConsistencyInterceptor.refuseWhatNeedsTheRaftLog(readConsistency, txCtx.db,
        arcadeServer != null && arcadeServer.isAwaitingHAWrapper(), serverConfiguration());
    // The call's consent to packed array results, read from the gRPC Context the transaction's thread lacks: a statement that
    // runs there encodes its rows there (issue #11714)
    final boolean packedArrays = GrpcPackedArraysInterceptor.requested();
    final boolean linkedRIDs = GrpcLinkedRIDsInterceptor.supported();
    try {
      return txCtx.executor.submit(() -> {
        requireTransactionStillActive(txCtx);
        requireTransactionNotFailed(txCtx);
        final com.arcadedb.database.TransactionContext engineTx = txCtx.engineTransaction;
        final long commitCountAtStart = engineTx != null ? engineTx.getCommitCount() : 0;
        // Tagged as the client request it is (issue #8363): this thread runs outside the call's listener callbacks,
        // where GrpcProtocolContextInterceptor tags the work, and RaftReplicatedDatabase tells a client from the
        // engine by the tag when it refuses requests on a database being replaced from the leader's snapshot.
        ProtocolContext.set(GRPC_PROTOCOL);
        if (readConsistency != null)
          readConsistency.applyTo(txCtx.db, serverConfiguration());
        final RunningQuery.Binding binding = runningQuery != null ? runningQuery.bind() : null;
        final QueryAdmissionGate.Adoption adoption = admission.adopt();
        Throwable failure = null;
        txCtx.runningStatements.incrementAndGet();
        try {
          // The owner as it stands now, for every statement: the thread was bound once, when the transaction began
          bindOwnerToCurrentThread(txCtx);
          final T result = GrpcPackedArraysInterceptor.callWith(packedArrays,
              () -> GrpcLinkedRIDsInterceptor.callWith(linkedRIDs, task));
          // The client's transaction stays the only level on this thread (issue #14670). Before the result is handed out: a
          // statement whose own writes were just rolled back is a failed statement, and ends the transaction as one
          if (endLevelsAboveClientTransaction(txCtx))
            throw new CommandSemanticException("The command began a transaction (BEGIN or START TRANSACTION) inside transaction "
                + txCtx.txId + " and did not end it: what it wrote in it was rolled back. End the block with COMMIT in the same "
                + "command, or leave the BEGIN out: the statements of a client transaction already run in it");
          // After the levels above it are gone, so what is asked is the client's own level: a COMMIT that ended a level the same
          // command began left the client's transaction open, and nothing is begun for a statement about to be answered as failed
          continueInClientTransaction(txCtx);
          return result;
        } catch (final Throwable t) {
          failure = t;
          throw t;
        } finally {
          // the idle window counts from the end of the statement, not from its dispatch
          txCtx.touch();
          txCtx.runningStatements.decrementAndGet();
          adoption.close();
          if (readConsistency != null)
            readConsistency.clear();
          if (binding != null)
            binding.close();
          if (failure instanceof GrpcCallUser.NoLongerValid)
            endTransactionOfInvalidUser(txCtx);
          else if (runningQuery != null && runningQuery.isTerminated()) {
            // A read its client gave up on keeps the transaction (issue #14732), and keeps it even when the read failed for
            // a reason of its own while it was being stopped: this branch is tested before the failure one, and a read leaves
            // nothing half applied for a later commit to publish, whichever way it ended. Any other terminate - of a
            // statement that may write, or by anybody but the client of the call - ends the transaction (issue #9689)
            if (!read || !GrpcAdmissionInterceptor.stoppedByItsClient(runningQuery))
              endTerminatedTransaction(txCtx, runningQuery);
          } else if (failure != null && !(notFoundIsAnAnswer && failure instanceof RecordNotFoundException))
            endFailedTransaction(txCtx);
          ProtocolContext.clear();
          // In a finally, because the statement that publishes half the block is often the same one that then
          // fails: a verdict only reported on the success path would miss the case the guard exists for.
          //
          // Raised on the executor thread and read on the gRPC thread when the call closes. Every one of this
          // method's callers joins the Future it returns before that close - the unary RPCs on the response
          // they send, streamQuery and the chunked inserts on each unit of work - so the verdict is always
          // established before it is read, whatever kind of RPC asked for it.
          if (com.arcadedb.database.TransactionContext.isPartiallyCommitted(engineTx, commitCountAtStart))
            GrpcSessionPartialCommitInterceptor.raise(partialCommit);
        }
      });
    } catch (final RejectedExecutionException ree) {
      throw unknownTransactionStatus(txCtx.txId).asRuntimeException();
    }
  }

  /**
   * Begins a new transaction on the thread of the client transaction when the statement that just ran ended it there (issue
   * #14671): a COMMIT or ROLLBACK statement. The client transaction goes on in the new one, at the same isolation level, as an
   * HTTP session does. Without it every later statement committed on its own, and RollbackTransaction undid nothing. Called on
   * the transaction's thread once the levels above the client's are gone ({@link #endLevelsAboveClientTransaction}).
   */
  private void continueInClientTransaction(final TransactionContext txCtx) {
    // The engine's transaction, fully qualified as everywhere in this file: the short name is this service's own class
    final com.arcadedb.database.TransactionContext engineTx = txCtx.engineTransaction;
    if (engineTx == null || txCtx.db.isTransactionActive())
      return;
    final DatabaseInternal database = (DatabaseInternal) txCtx.db;
    try {
      database.begin(engineTx.getIsolationLevel());
      // The end of the last transaction reset the flag BeginTransaction set: the client still ends this one with its own
      // Commit/Rollback, and an HA replica runs its writes in it (issue #10040)
      database.getTransaction().setClientManaged(true);
      // LocalDatabase.begin() reuses the inactive transaction object, so the commit counter of #8134 is the same one
      txCtx.engineTransaction = database.getTransactionIfExists();
    } catch (final Exception e) {
      // The statement that just ran did what it was asked, and a COMMIT is durable: THIS call is answered as done, not as
      // failed. The client transaction cannot go on in a transaction, so it is flagged failed: every LATER statement of it is
      // refused (requireTransactionNotFailed) rather than run in a transaction of its own that nothing ends, its commit
      // answers committed=false and its rollback ends it. An HTTP session does the same (issue #9006)
      LogManager.instance().log(this, Level.WARNING, "Transaction %s could not start a new transaction after a statement ended it",
          e, txCtx.txId);
      txCtx.failed = true;
    }
  }

  /**
   * Scans the registered transactions and reclaims any that have been idle past {@code txMaxIdleMs}, or (when
   * configured) older than {@code txMaxAgeMs}. Each reaped transaction is removed atomically so the sweep never
   * races a concurrent commit/rollback, then rolled back on its own dedicated thread and its executor shut down. A streamed
   * insert that holds a transaction of its own ends the same way once it has been idle for {@code txMaxIdleMs}.
   */
  private void reapIdleTransactions() {
    try {
      final long now = System.currentTimeMillis();
      int reaped = 0;
      for (final Map.Entry<String, TransactionContext> entry : activeTransactions.entrySet()) {
        final TransactionContext ctx = entry.getValue();
        final long idleMs = now - ctx.lastAccessMs;
        final long ageMs = now - ctx.createdAtMs;
        final boolean idleExpired = txMaxIdleMs > 0 && ctx.isIdleFor(txMaxIdleMs, now);
        final boolean ageExpired = txMaxAgeMs > 0 && ageMs >= txMaxAgeMs;
        if (!idleExpired && !ageExpired)
          continue;

        // CON-5: for an idle-only reap, re-read lastAccessMs immediately before claiming the transaction so a
        // request that touched it (via lookupActiveTransaction()) between the staleness read above and the
        // remove below is not reaped out from under an active caller. An age-expired transaction is reaped
        // regardless, since createdAtMs never advances on touch().
        if (!ageExpired && (txMaxIdleMs <= 0 || !ctx.isIdleFor(txMaxIdleMs, System.currentTimeMillis())))
          continue;

        // remove(key, value) ensures only one of the reaper / commit / rollback wins the cleanup.
        // Residual TOCTOU note: a request could lookupActiveTransaction() (touch + submit work) in the instant
        // between the re-read above and this remove. That window only opens for an already-idle transaction;
        // the executor still lets that already-submitted command run to completion before the asynchronous
        // shutdown() in reapTransaction() lets the thread terminate, so it is never silently discarded or
        // interrupted - but as of issue #6709, requireTransactionStillActive() means the command itself now
        // observes this remove() and rejects with FAILED_PRECONDITION rather than completing normally. Trading
        // "always completes" for "completes or fails loudly, never silently corrupted" was judged the better
        // default for a window this narrow (a caller racing its own request against the idle reaper).
        if (activeTransactions.remove(entry.getKey(), ctx)) {
          LogManager.instance().log(this, Level.FINE,
              "Reaping abandoned gRPC transaction txId=%s (idleMs=%s ageMs=%s)", entry.getKey(), idleMs, ageMs);
          releaseTransactionSlot(ctx.owner);
          reapTransaction(ctx);
          reaped++;
        }
      }
      // A single summary line per sweep instead of one WARNING per transaction avoids flooding the log when a
      // burst of abandoned transactions is reclaimed at once.
      if (reaped > 0)
        LogManager.instance().log(this, Level.WARNING,
            "Reaped %s abandoned gRPC transaction(s): rolled back and released their executor/database resources",
            reaped);
    } catch (final Exception e) {
      LogManager.instance().log(this, Level.WARNING, "Error while reaping idle gRPC transactions", e);
    }

    try {
      int ended = 0;
      for (final StreamTransactionSlot slot : streamTransactionSlots)
        if (slot.isIdle() && slot.endIfIdle.getAsBoolean())
          ended++;
      if (ended > 0)
        LogManager.instance().log(this, Level.WARNING, "Ended %s idle gRPC insert stream(s): rolled back what they held open", ended);
    } catch (final Exception e) {
      LogManager.instance().log(this, Level.WARNING, "Error while ending idle gRPC insert streams", e);
    }
  }

  /**
   * Ends the client transaction a terminated statement ran in, on the transaction's own thread (issue #9689): its
   * transaction is rolled back and the transaction removed, so a later commit is told it does not exist instead of
   * publishing what the stopped statement left in it. The client that stops a statement wants none of it to stand,
   * whether or not the statement reached a check before it ended - the same rule as for an HTTP transaction session.
   */
  private void endTerminatedTransaction(final TransactionContext txCtx, final RunningQuery runningQuery) {
    // First, whoever owns the transaction now: a commit or rollback that claimed it while this statement ran has its
    // task queued behind this one on the same thread, and reads the flag before it touches anything
    txCtx.terminated = true;
    try {
      if (txCtx.db != null && txCtx.db.isTransactionActive())
        // Every level: the statement that ends the transaction may have left one above the client's (issue #14670)
        txCtx.db.rollbackAllNested();
      runningQuery.setRolledBack();
    } catch (final Exception e) {
      LogManager.instance().log(this, Level.WARNING, "Error rolling back the transaction of a terminated statement txId=%s", e,
          txCtx.txId);
    } finally {
      // Released here only if nobody claimed it meanwhile: a commit or rollback that did releases it itself
      if (activeTransactions.remove(txCtx.txId, txCtx)) {
        releaseTransactionSlot(txCtx.owner);
        txCtx.shutdown();
      }
    }
  }

  /**
   * Ends every transaction level left above the client's own on the calling thread, which must be the transaction's (issue
   * #14670). A SQL {@code BEGIN} or an openCypher {@code START TRANSACTION} run as a statement of a client transaction pushes a
   * nested transaction, and this thread keeps its context from one call to the next: the statements that followed wrote into the
   * nested level, could not see what the client had written before it, and {@code CommitTransaction} committed that level alone
   * and answered {@code committed=true} while the client's own writes went away with the thread. Over HTTP the nested level ends
   * with the request that opened it, so the later statements join the session's transaction: this does the same at the end of
   * every statement, and the client's transaction is committed once, as a whole. One thread-local lookup per statement.
   *
   * @return true when a level that was rolled back held changes: writes of the statement that the caller must not report as done
   */
  private static boolean endLevelsAboveClientTransaction(final TransactionContext txCtx) {
    if (txCtx.db == null)
      return false;
    final DatabaseContext.DatabaseContextTL context = DatabaseContext.INSTANCE.getContextIfExists(
        ((DatabaseInternal) txCtx.db).getDatabasePath());
    if (context == null)
      return false;

    boolean lostChanges = false;
    int depth;
    while ((depth = context.getTransactionDepth()) > 1) {
      // The engine's transaction, fully qualified as everywhere in this file: the short name is this service's own class
      final com.arcadedb.database.TransactionContext level = context.getLastTransaction();
      if (level.isActive()) {
        if (!level.hasChangedNothing())
          lostChanges = true;
        // Through the database, so a replicated one runs what the rolled back level owes
        txCtx.db.rollback();
      }
      if (context.getTransactionDepth() >= depth)
        // Not active: nothing to roll back, only to take off the stack
        context.popIfNotLastTransaction();
    }
    return lostChanges;
  }

  /**
   * Binds the owner of {@code txCtx}, as it stands now, onto the calling thread, which must be the transaction's own. The
   * engine's permission checks read the user bound to the thread, and the transaction's statements all run on this one, so
   * the user bound when the transaction began would otherwise be the user of every statement for as long as the transaction
   * lives: its groups as they were then, whatever an administrator changed since. One lookup per statement.
   *
   * @throws GrpcCallUser.NoLongerValid when the owner was dropped, or its password changed, since the transaction began
   */
  private void bindOwnerToCurrentThread(final TransactionContext txCtx) {
    final GrpcCallUser user = txCtx.user;
    if (user != null)
      user.bindTo(txCtx.db);
  }

  /**
   * Ends the transaction of an owner who can no longer act, on the transaction's own thread: rolled back and removed, so
   * nothing of it can be committed and its thread, its slot and its locks are given back now instead of at the idle reaper.
   * A commit that claimed the transaction while the statement ran, and queued behind it, finds it failed and publishes nothing.
   */
  private void endTransactionOfInvalidUser(final TransactionContext txCtx) {
    txCtx.failed = true;
    try {
      if (txCtx.db != null && txCtx.db.isTransactionActive())
        // Every level: the statement that ends the transaction may have left one above the client's (issue #14670)
        txCtx.db.rollbackAllNested();
    } catch (final Exception e) {
      LogManager.instance().log(this, Level.WARNING, "Error rolling back the transaction of a user no longer valid txId=%s", e,
          txCtx.txId);
    } finally {
      // Released here only if nobody claimed it meanwhile: a commit or rollback that did releases it itself
      if (activeTransactions.remove(txCtx.txId, txCtx)) {
        releaseTransactionSlot(txCtx.owner);
        txCtx.shutdown();
      }
    }
  }

  /**
   * As {@link #endTransactionOfInvalidUser}, for a caller that is not on the transaction's thread: a stream whose user can no
   * longer act ends the transaction it writes into, which is that user's. Waits for the transaction to be ended, so the call
   * that reports the refusal finds it gone.
   */
  private void endTransactionOfInvalidUserFrom(final TransactionContext txCtx) {
    if (txCtx == null || activeTransactions.get(txCtx.txId) != txCtx)
      return;
    try {
      txCtx.executor.submit(() -> endTransactionOfInvalidUser(txCtx)).get();
    } catch (final RejectedExecutionException | ExecutionException e) {
      LogManager.instance().log(this, Level.WARNING, "Cannot end the transaction of a user no longer valid txId=%s", e, txCtx.txId);
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }

  /**
   * Ends the client transaction a failed statement ran in, on the transaction's own thread (issue #11961): the transaction is
   * rolled back, as HTTP (#9006), Postgres and Bolt do, so a commit cannot publish what the statements before the failure
   * wrote. Unlike a terminated statement's, the transaction stays registered: its next statement is refused, its commit
   * answers {@code committed=false} and its rollback ends it, so the client reads why at its next call and a rollback in its
   * error handling succeeds. The idle reaper reclaims it if the client never sends either.
   */
  private void endFailedTransaction(final TransactionContext txCtx) {
    if (txCtx.failed)
      return;
    txCtx.failed = true;
    try {
      if (txCtx.db != null && txCtx.db.isTransactionActive())
        // Every level: the statement that ends the transaction may have left one above the client's (issue #14670)
        txCtx.db.rollbackAllNested();
    } catch (final Exception e) {
      LogManager.instance().log(this, Level.WARNING, "Error rolling back the transaction of a failed statement txId=%s", e,
          txCtx.txId);
    }
  }

  /**
   * Refuses a statement sent to a transaction a failed statement already rolled back (issue #11961): run outside it, the
   * statement would write in a transaction of its own that nothing ends.
   */
  private static void requireTransactionNotFailed(final TransactionContext txCtx) {
    if (txCtx.failed)
      throw Status.FAILED_PRECONDITION.withDescription(failedTransactionMessage(txCtx.txId)
          + " and cannot run anything more: send RollbackTransaction to end it").asRuntimeException();
  }

  private static String failedTransactionMessage(final String txId) {
    return "Transaction " + txId + " was rolled back after a failed statement";
  }

  /**
   * Rolls back the abandoned transaction on its dedicated thread (where its DatabaseContext lives) and shuts the
   * executor down. The rollback is submitted without blocking the single reaper thread: {@code shutdown()} (not
   * {@code shutdownNow()}) lets the just-submitted rollback run to completion before the executor terminates, so a
   * slow rollback never stalls reclamation of the remaining transactions in the same sweep.
   */
  private void reapTransaction(final TransactionContext txCtx) {
    try {
      if (txCtx.db != null && txCtx.db.isOpen()) {
        txCtx.executor.submit(() -> {
          try {
            // A failed statement already rolled it back (issue #11961)
            if (!txCtx.failed)
              txCtx.db.rollbackAllNested();
          } catch (final Exception e) {
            LogManager.instance().log(this, Level.WARNING, "Failed to rollback abandoned transaction %s during reaping",
                e, txCtx.txId);
          }
        });
      }
    } catch (final RejectedExecutionException e) {
      LogManager.instance().log(this, Level.WARNING,
          "Could not submit rollback for abandoned transaction %s; executor already shutting down", e, txCtx.txId);
    } finally {
      txCtx.shutdown();
    }
  }

  public void close() {
    // Stop the idle reaper first so it does not race the shutdown drain below.
    if (txReaper != null)
      txReaper.shutdownNow();

    // Close all open databases
    for (Database db : databasePool.values()) {
      try {
        if (db != null && db.isOpen()) {
          db.close();
        }
      } catch (Exception e) {
        LogManager.instance().log(this, Level.SEVERE, "Error closing database", e);
      }
    }
    databasePool.clear();

    // Clean up transactions - shutdown executors and rollback
    for (TransactionContext txCtx : activeTransactions.values()) {
      try {
        if (txCtx.db != null && txCtx.db.isOpen()) {
          // Execute rollback on the transaction's thread
          txCtx.executor.submit(() -> {
            try {
              // A failed statement already rolled it back (issue #11961)
              if (!txCtx.failed)
                txCtx.db.rollbackAllNested();
            } catch (Exception e) {
              LogManager.instance().log(this, Level.WARNING, "Failed to rollback transaction %s during shutdown", e,
                  txCtx.txId);
            }
          }).get();
        }
      } catch (Exception e) {
        LogManager.instance().log(this, Level.SEVERE, "Error closing transaction", e);
      } finally {
        txCtx.shutdown();
      }
    }
    activeTransactions.clear();
  }

  @Override
  public void executeCommand(ExecuteCommandRequest req, StreamObserver<ExecuteCommandResponse> resp) {

    final long t0 = System.nanoTime();
    // Guards the catch block against calling onError once the success path has already fully delivered a
    // terminal onNext/onCompleted pair - the same double-close exposure noted for the in-band error response
    // this replaces (issue #6192).
    boolean responded = false;

    try {
      // Check if this is an externally-managed transaction (started via beginTransaction RPC)
      final boolean hasTx = req.hasTransaction();
      final var tx = hasTx ? req.getTransaction() : null;
      final String incomingTxId = hasTx && tx != null ? tx.getTransactionId() : null;
      final TransactionContext txCtx = resolveAuthorizedTransaction(incomingTxId, req.getCredentials(), req.getDatabase(), req.getTransaction().getDatabase());

      if (isUnknownSuppliedTransaction(incomingTxId, txCtx)) {
        // The client supplied a transaction id that is no longer active (e.g. reaped). Reject instead of
        // silently auto-committing this write outside the transaction the client believes it is in.
        resp.onError(unknownTransactionStatus(incomingTxId).asException());
        return;
      }

      final ExecuteCommandResponse response;
      if (txCtx != null) {
        // External transaction - execute command on the transaction's dedicated thread
        LogManager.instance().log(this, Level.FINE,
            "executeCommand(): using external transaction %s, executing on dedicated thread", incomingTxId);

        final Future<ExecuteCommandResponse> future =
            submitToActiveTransaction(txCtx, () -> executeCommandInternal(req, t0, txCtx.db, true));

        response = future.get();
      } else {
        // No external transaction - execute on current thread
        Database db = getDatabase(req.getDatabase(), req.getCredentials());
        if (!req.hasTransaction() || !req.getTransaction().getBegin())
          // A transaction control of its own acts on this call's transaction alone: refused before anything runs (issue #12202).
          // Keyed on begin alone, on purpose narrower than opensCallTransaction(): a transaction message that names no registered
          // transaction and sets only commit or rollback gets a transaction for the call (issue #14203), which a BEGIN, COMMIT or
          // ROLLBACK statement would still begin or end alone
          StandaloneTransactionControl.refuse(db, langOrDefault(req.getLanguage()), req.getCommand());
        response = executeCommandWithRetries(req, t0, db);
      }
      resp.onNext(response);
      // Set before onCompleted(), not after: once onNext has handed a response to the observer, the RPC must
      // never fall through to onError, regardless of what onCompleted() itself does. A concurrent client-side
      // cancel landing between the two calls can make onCompleted() throw; setting the flag only after it
      // returns would leave that narrow window where the catch below still calls onError on an already-
      // -delivered call, hitting the exact double-close IllegalStateException the guard exists to prevent.
      responded = true;
      resp.onCompleted();

    } catch (Exception e) {
      // Unwrap ExecutionException to get the root cause
      Throwable cause = e;
      if (e instanceof ExecutionException && e.getCause() != null) {
        cause = e.getCause();
      }
      GrpcErrorMapper.logFailure(this, "ERROR in executeCommand", cause);

      // Every failure now goes through GrpcErrorMapper and a gRPC error status, the same as createRecord,
      // beginTransaction, commitTransaction and graphBatchLoad - not just the leader refusal that needed the
      // redirect trailers (issue #6183). The in-band success=false envelope this RPC used to fall back to for
      // everything else erased the exception type on the wire; the client's handleGrpcException/
      // GrpcClientErrorMapper already rebuilds the exact type from the status + trailers (issue #6192).
      if (!responded)
        resp.onError(mapError(cause, "ExecuteCommand", req.getCommand()));
    }
  }

  /**
   * Runs an executeCommand that is not part of a client-managed transaction. An auto-commit command (no transaction in the
   * request and none active on the thread) is retried on a transient write conflict up to {@link GlobalConfiguration#TX_RETRIES}
   * attempts, exactly as the HTTP handler does (issue #10942); {@code ABORTED} reaches the client only once they are used up.
   * <p>
   * Re-running is safe for the reason it is safe over HTTP: each failed attempt has rolled its own transaction back before the
   * exception leaves {@code LocalDatabase.transaction}, so the next one starts from committed state. A command whose request
   * asks for a transaction ({@link #asksForCallTransaction}), or that runs inside one already active, is never retried: the
   * retry would discard work the client owns.
   */
  private ExecuteCommandResponse executeCommandWithRetries(final ExecuteCommandRequest req, final long t0, final Database db) {
    // A commit or rollback flag without begin stays out of the retry wrapper on purpose, like begin: it opens the client-managed
    // transaction of the call (issue #14203), which the wrapper's own transaction would replace and its retry re-run
    if (asksForCallTransaction(req) || db.isTransactionActive())
      return executeCommandInternal(req, t0, db, false);

    // LocalDatabase.transaction() owns the retry loop: the rollback between attempts and the jittered back-off that keeps
    // contending writers from colliding again in lock step, the same call the HTTP handler makes
    final int retries = Math.max(1, serverConfiguration().getValueAsInteger(GlobalConfiguration.TX_RETRIES));
    final AtomicReference<ExecuteCommandResponse> response = new AtomicReference<>();
    ((DatabaseInternal) db).transaction(() -> {
      // Opened by this server around one request: an implicit transaction, where CALL { ... } IN TRANSACTIONS runs (issue #11588)
      ((DatabaseInternal) db).getTransaction().setImplicit(true);
      response.set(executeCommandInternal(req, t0, db, false));
    }, false, retries);
    return response.get();
  }

  /**
   * Internal implementation of executeCommand that runs on the appropriate thread.
   *
   * @param req                   the command request
   * @param t0                    start time in nanos
   * @param db                    the database to use
   * @param isExternalTransaction true if this is part of an externally-managed transaction
   * @return the response
   */
  private ExecuteCommandResponse executeCommandInternal(ExecuteCommandRequest req, long t0,
                                                        Database db, boolean isExternalTransaction) {
    // the encoding the client asked for, as ExecuteQuery and StreamQuery honour it (issue #11959)
    final ProjectionConfig projectionConfig = projectionConfigOf(req.hasProjectionSettings(), req.getProjectionSettings());
    boolean beganHere = false;
    final QueryProfile profile = new QueryProfile();
    QueryProfile.pushCurrent(profile);
    ProtocolContext.set("grpc");
    String profileLanguage = null;

    try {
      final long deserStart = System.nanoTime();
      final Map<String, Object> params = GrpcTypeConverter.convertParameters(req.getParametersMap());

      final String language = langOrDefault(req.getLanguage());
      profileLanguage = language;
      profile.addDeserializationNanos(System.nanoTime() - deserStart);

      // Transaction: begin if requested
      final boolean hasTx = req.hasTransaction();
      final var tx = hasTx ? req.getTransaction() : null;

      LogManager.instance().log(this, Level.FINE, "executeCommandInternal(): hasTx = %s tx = %s isExternal = %s",
          hasTx, tx, isExternalTransaction);

      // Auto-wrap in a tx if the client didn't ask for one and none is active (only for non-external)
      final boolean activeAtEntry = db.isTransactionActive();
      final boolean callTransaction = asksForCallTransaction(req);
      final boolean autoWrap = !isExternalTransaction && !callTransaction && !activeAtEntry;

      if (isExternalTransaction) {
        // Transaction already started via beginTransaction() - don't begin again
        LogManager.instance().log(this, Level.FINE,
            "executeCommandInternal(): external transaction - tx already active, not beginning");
      } else if (callTransaction) {
        db.begin();
        // The client asked for this transaction and ends it with its own commit/rollback flag: an HA replica runs the
        // statement in it rather than forwarding it, which would commit it on the leader whatever the flag says (#10040)
        ((DatabaseInternal) db).getTransaction().setClientManaged(true);
        beganHere = true;
      } else if (autoWrap) {
        // Server-side safety: keep UPDATE/UPSERT/MERGE pipelines atomic
        LogManager.instance().log(this, Level.FINE,
            "executeCommandInternal(): auto-wrapping in tx because no client tx and none active");
        db.begin();
        beganHere = true;
      }

      // the rows the statement answered, and the number the {count: N} row of an UPDATE or DELETE carries when it is the first one
      long rowCount = 0L;
      long updateCount = -1L;

      final boolean returnRows = req.getReturnRows();
      // The configured ceiling that bounds ExecuteQuery (0 or -1 = unlimited) also bounds ExecuteCommand: a request
      // without max_rows gets it as its default, and a larger max_rows cannot bypass it, exactly as for ExecuteQuery.
      // It replaces a private hard-coded 1000 that made the client's schema and metadata commands, which send no
      // max_rows, fail on any database with more than 1000 types (issue #9861).
      final int configuredMaxRows = serverConfiguration().getValueAsInteger(GlobalConfiguration.SERVER_GRPC_QUERY_MAX_RESULT_ROWS);
      final int ceilingRows = configuredMaxRows > 0 ? configuredMaxRows : Integer.MAX_VALUE;
      final int maxRows = req.getMaxRows() > 0 ? Math.min(req.getMaxRows(), ceilingRows) : ceilingRows;

      ExecuteCommandResponse.Builder out = ExecuteCommandResponse.newBuilder()
          .setSuccess(true)
          .setMessage("OK");

      // Execute the command

      LogManager.instance().log(this, Level.FINE, "executeCommandInternal(): command = %s", req.getCommand());

      long serializationAccum = 0L;
      final long engineStart = System.nanoTime();
      QueryStatistics writeStats = null;
      FacetResults facets = null;

      try (ResultSet rs = db.command(language, req.getCommand(), params)) {

        if (rs != null) {

          LogManager.instance().log(this, Level.FINE, "executeCommandInternal(): rs = %s", rs);

          if (returnRows) {

            LogManager.instance().log(this, Level.FINE, "executeCommandInternal(): returning rows ...");

            int emitted = 0;
            // the rows go out in one response: they share what it may encode
            final GrpcEncodingBudget encodingBudget = newRecordEncodingBudget();

            while (rs.hasNext()) {

              Result result = rs.next();
              if (emitted == 0)
                out.addAllColumnNames(projectionColumns(result));

              if (rowCount++ == 0L)
                updateCount = updateCountOf(result);

              final long serRowStart = System.nanoTime();
              // Convert Result to GrpcRecord, preserving aliases and all properties
              GrpcRecord grpcRecord = convertResultToGrpcRecord(result, db, projectionConfig, encodingBudget);
              out.addRecords(grpcRecord);
              serializationAccum += System.nanoTime() - serRowStart;

              emitted++;

              // Issue #6756 (3): mirror executeQuery's hard ceiling (RESOURCE_EXHAUSTED) instead of
              // silently dropping rows past maxRows with no indication to the caller that the result was
              // incomplete.
              if (emitted >= maxRows && rs.hasNext())
                throw Status.RESOURCE_EXHAUSTED
                    .withDescription("ExecuteCommand result exceeds the maximum of " + maxRows
                        + " rows; set a larger max_rows, add a LIMIT, or use return_rows=false")
                    .asRuntimeException();
            }
          } else {

            LogManager.instance().log(this, Level.FINE, "executeCommandInternal(): not returning rows ... rs = %s", rs);

            // Not returning rows: still consume to compute 'affected'
            while (rs.hasNext()) {
              final Result r = rs.next();
              if (rowCount++ == 0L)
                updateCount = updateCountOf(r);
            }
          }

          writeStats = rs.getStatistics().orElse(null);
          // before the try closes the result set, which discards the facets
          facets = rs.getFacets();
        }
      }

      final long engineEnd = System.nanoTime();
      profile.addEngineNanos(engineEnd - engineStart - serializationAccum);
      profile.addSerializationNanos(serializationAccum);

      LogManager.instance().log(this, Level.FINE, "executeCommandInternal(): after - hasTx = %s tx = %s", hasTx, tx);

      // Handle transaction commit/rollback
      if (isExternalTransaction) {
        // Transaction was started via beginTransaction() RPC - don't touch its lifecycle
        LogManager.instance().log(this, Level.FINE,
            "executeCommandInternal(): external transaction - skipping auto-commit/rollback");
      } else if (hasTx) {
        // Transaction end — precedence: rollback > commit > begin-only⇒commit
        if (tx.getRollback()) {
          LogManager.instance()
              .log(this, Level.FINE, "executeCommandInternal(): rolling back db=%s tid=%s", db.getName(),
                  tx.getTransactionId());
          db.rollback();
        } else if (tx.getCommit()) {
          LogManager.instance()
              .log(this, Level.FINE, "executeCommandInternal(): committing [tx.getCommit() == true] db=%s tid=%s",
                  db.getName(),
                  tx.getTransactionId());
          db.commit();
        } else if (beganHere && db.isTransactionActive()) {
          // Began but no explicit commit/rollback flag — default to commit (HTTP parity)
          LogManager.instance()
              .log(this, Level.FINE, "executeCommandInternal(): committing [beganHere == true] db=%s tid=%s",
                  db.getName(),
                  tx.getTransactionId());
          db.commit();
        }
      } else if (beganHere && db.isTransactionActive()) {
        // Auto-wrapped tx: ensure we commit after fully draining ResultSet
        LogManager.instance().log(this, Level.FINE, "executeCommandInternal(): committing [autoWrap] db=%s",
            db.getName());
        db.commit();
      }

      final long ms = (System.nanoTime() - t0) / 1_000_000L;
      final long serFinalStart = System.nanoTime();
      out.setAffectedRecords(rowCount == 1L && updateCount >= 0L ? updateCount : rowCount).setExecutionTimeMs(ms);
      if (facets != null)
        out.setFacets(FacetProtocol.toProto(facets, this::toGrpcValue));
      if (writeStats != null && writeStats.containsUpdates())
        out.setStats(QueryUpdateStats.newBuilder()
            .setNodesCreated(writeStats.getNodesCreated())
            .setNodesDeleted(writeStats.getNodesDeleted())
            .setRelationshipsCreated(writeStats.getRelationshipsCreated())
            .setRelationshipsDeleted(writeStats.getRelationshipsDeleted())
            .setPropertiesSet(writeStats.getPropertiesSet())
            .setLabelsAdded(writeStats.getLabelsAdded())
            .setLabelsRemoved(writeStats.getLabelsRemoved())
            .setIndexesAdded(writeStats.getIndexesAdded())
            .setIndexesRemoved(writeStats.getIndexesRemoved())
            .setConstraintsAdded(writeStats.getConstraintsAdded())
            .setConstraintsRemoved(writeStats.getConstraintsRemoved())
            .setContainsUpdates(true)
            .build());
      final ExecuteCommandResponse response = out.build();
      profile.addSerializationNanos(System.nanoTime() - serFinalStart);
      return response;

    } catch (Exception e) {

      // Not logged here: the exception is rethrown below and executeCommand logs it once, at the level its category earns (issue #10943)

      // Best-effort rollback if we began here and failed (only for non-external transactions)
      try {
        if (beganHere && db != null && !isExternalTransaction) {
          db.rollback();
        } else if (isExternalTransaction) {
          // The client's transaction is ended where the statement ran, by submitToActiveTransaction (issue #11961)
          LogManager.instance().log(this, Level.FINE,
              "executeCommandInternal(): error occurred in external transaction - ended by the transaction's executor");
        }
      } catch (Exception ignore) {
        /* no-op */
      }

      // Every failure is rethrown, once the rollback above has run, for executeCommand to map through
      // GrpcErrorMapper into a gRPC error status (issue #6192) - this response envelope has nowhere to carry
      // the exception type, and for a leader refusal nowhere to carry the redirect trailers either
      // (issue #6183). A statement sent to a follower does not normally raise that one at all:
      // RaftReplicatedDatabase.command forwards a DDL or non-idempotent statement to the leader rather than
      // refusing it. What reaches this branch is the leadership change that lands between that decision and
      // the schema write - the second isLeader() check inside recordFileChanges - where the caller is holding
      // a failure it can only act on if it is told which node to repeat it against.
      // Every engine exception (ArcadeDBException and its subtypes, including ServerIsNotTheLeaderException)
      // is unchecked, so this branch is not expected to trigger in practice. It stays only because the method
      // has no throws clause; if it ever did fire, the synthetic RuntimeException it wraps with would itself
      // become the reported class name on the trailer instead of the real cause - the same class of type
      // erasure this fix eliminates for everything else - since GrpcErrorMapper.unwrap only peels one level of
      // ExecutionException, not an arbitrary wrapper.
      if (e instanceof RuntimeException re)
        throw re;
      throw new RuntimeException(e);
    } finally {
      ProtocolContext.clear();
      recordGrpcProfile("grpc.command", profile, db != null ? db.getName() : req.getDatabase(),
          profileLanguage != null ? profileLanguage : req.getLanguage(), req.getCommand());
      QueryProfile.popCurrent();
    }
  }

  private void recordGrpcProfile(final String metricPrefix, final QueryProfile profile, final String databaseName,
                                 final String language, final String queryText) {
    Metrics.counter(metricPrefix).increment();
    Metrics.timer(metricPrefix + ".deserialization").record(profile.getDeserializationNanos(), TimeUnit.NANOSECONDS);
    Metrics.timer(metricPrefix + ".engine").record(profile.getEngineNanos(), TimeUnit.NANOSECONDS);
    Metrics.timer(metricPrefix + ".serialization").record(profile.getSerializationNanos(), TimeUnit.NANOSECONDS);

    if (arcadeServer == null)
      return;
    final ServerQueryProfiler serverProfiler = arcadeServer.getQueryProfiler();
    if (serverProfiler == null || !serverProfiler.isRecording())
      return;
    serverProfiler.recordQuery(databaseName, language, queryText, profile, null);
  }

  /**
   * Whether a request's inline {@code TransactionContext} (the one without a transaction id) asks for a transaction around the
   * call: {@code begin}, or the {@code commit} or {@code rollback} that ends it. A flag that ends a transaction no flag began was
   * not obeyed: the statement ran on its own and committed itself, so a {@code rollback} stored what it ran, and a {@code commit}
   * then failed with INTERNAL "Transaction not begun" after the statement had been stored.
   * <p>
   * The parameter type is spelled in full because the plain name is this service's nested {@code TransactionContext} class
   * (the registry entry of a BeginTransaction), which shadows the proto message of the same package.
   */
  private static boolean opensCallTransaction(final com.arcadedb.server.grpc.TransactionContext tx) {
    return tx.getBegin() || tx.getCommit() || tx.getRollback();
  }

  @Override
  public void createRecord(CreateRecordRequest req, StreamObserver<CreateRecordResponse> resp) {
    // Check for external transaction
    final String incomingTxId = req.hasTransaction() ? req.getTransaction().getTransactionId() : null;
    final TransactionContext txCtx;
    try {
      txCtx = resolveAuthorizedTransaction(incomingTxId, req.getCredentials(), req.getDatabase(), req.getTransaction().getDatabase());
    } catch (final StatusRuntimeException e) {
      resp.onError(e);
      return;
    }

    if (isUnknownSuppliedTransaction(incomingTxId, txCtx)) {
      // Non-blank transaction id the server no longer knows about (e.g. reaped): fail loudly instead of
      // silently auto-committing this write outside the transaction the client believes it is in.
      resp.onError(unknownTransactionStatus(incomingTxId).asException());
      return;
    }

    // Issue #6756 (2): guards each catch below against calling onError once onNext has already handed a
    // response to the observer - a concurrent client-side cancel landing between onNext and onCompleted can
    // make onCompleted() throw, and without this guard the catch would call onError on an already-closed
    // call (the same double-terminate exposure fixed for executeCommand in #6192).
    boolean responded = false;

    if (txCtx != null) {
      // External transaction — execute on its dedicated thread to maintain thread-local state
      try {
        final Future<CreateRecordResponse> future =
            submitToActiveTransaction(txCtx, () -> createRecordInternal(req, txCtx.db));
        resp.onNext(future.get());
        responded = true;
        resp.onCompleted();
      } catch (Exception e) {
        final Throwable cause = e instanceof ExecutionException && e.getCause() != null ? e.getCause() : e;
        GrpcErrorMapper.logFailure(this, "ERROR in createRecord (external tx)", cause);
        // Preserve the engine exception type (e.g. DuplicatedKeyException -> ALREADY_EXISTS with index/keys)
        // so the client can reconstruct it instead of receiving an opaque INTERNAL.
        if (!responded)
          resp.onError(mapError(cause, "CreateRecord"));
      }
      return;
    }

    // No external transaction — inline per-call handling
    try {
      final Database db = getDatabase(req.getDatabase(), req.getCredentials());
      resp.onNext(createRecordInternal(req, db));
      responded = true;
      resp.onCompleted();
    } catch (Exception e) {
      GrpcErrorMapper.logFailure(this, "ERROR in createRecord", e);
      if (!responded)
        resp.onError(mapError(e, "CreateRecord"));
    }
  }

  private CreateRecordResponse createRecordInternal(final CreateRecordRequest req, final Database db) {
    final String cls = req.getType();
    if (cls == null || cls.isEmpty())
      throw new IllegalArgumentException("targetClass is required");

    final Schema schema = db.getSchema();
    // getType refuses a missing type with a SchemaException, answered as one by every protocol (issue #11633)
    final DocumentType dt = schema.getType(cls);

    // All properties from the request (proto map) — nested under "record"
    final Map<String, GrpcValue> props = req.getRecord().getPropertiesMap();

    final boolean beganHere = !db.isTransactionActive();
    if (beganHere)
      db.begin();

    try {
      // --- Vertex ---
      if (dt instanceof VertexType) {
        final MutableVertex v = db.newVertex(cls);
        props.forEach((k, val) -> v.set(k, toJavaForProperty(db, v, dt, k, val)));
        // The reply names the record, so a create a listener vetoed is a refusal and not a RID that was never assigned (issue #10085)
        if (!v.saveReportingVeto())
          throw vetoed(cls);

        // read before the transaction ends: a rolled back record has no identity left
        final String rid = v.getIdentity().toString();
        if (beganHere)
          endOwnTransaction(db, req);

        return CreateRecordResponse.newBuilder().setRid(rid).build();
      }

      // --- Edge ---
      if (dt instanceof EdgeType) {
        String outStr = null, inStr = null;

        if (props.containsKey("out")) {
          GrpcValue pv = props.get("out");
          outStr = pv.getKindCase() == GrpcValue.KindCase.STRING_VALUE ? pv.getStringValue() :
              String.valueOf(fromGrpcValue(pv));
        }

        if (props.containsKey("in")) {
          GrpcValue pv = props.get("in");
          inStr = pv.getKindCase() == GrpcValue.KindCase.STRING_VALUE ? pv.getStringValue() :
              String.valueOf(fromGrpcValue(pv));
        }

        if (outStr == null || inStr == null)
          throw new IllegalArgumentException("Edge requires 'out' and 'in' RIDs");

        // Both endpoints are read before the edge is created: the engine saves the edge record first and wires it after, so
        // an endpoint that is no vertex raised a ClassCastException (INTERNAL) from inside the wiring
        final Vertex outV = requireEndpointVertex(db, outStr);
        final Vertex inV = requireEndpointVertex(db, inStr);

        // The properties are set on the edge BEFORE it is saved, so they are part of the create: a listener's veto and a unique index
        // that refuses one of them refuse the whole edge, and nothing is left wired in an externally managed transaction (issue #10085)
        // (an embedded property is created on its owner, which is why the values cannot be converted before the edge exists)
        final Consumer<MutableEdge> setProperties = edge -> props.forEach((k, val) -> {
          if (!isEdgeEndpointColumn(k))
            edge.set(k, toJavaForProperty(db, edge, dt, k, val));
        });
        final MutableEdge e = ((DatabaseInternal) db).getGraphEngine().newEdgeInitializedReportingVeto(outV, cls, inV, setProperties);
        if (e == null)
          throw vetoed(cls, outStr, inStr);

        // read before the transaction ends: a rolled back record has no identity left
        final String rid = e.getIdentity().toString();
        if (beganHere)
          endOwnTransaction(db, req);

        return CreateRecordResponse.newBuilder().setRid(rid).build();
      }

      // --- Document ---
      final MutableDocument d = db.newDocument(cls);
      props.forEach((k, val) -> d.set(k, toJavaForProperty(db, d, dt, k, val)));
      if (!d.saveReportingVeto())
        throw vetoed(cls);

      // read before the transaction ends: a rolled back record has no identity left
      final String rid = d.getIdentity().toString();
      if (beganHere)
        endOwnTransaction(db, req);

      return CreateRecordResponse.newBuilder().setRid(rid).build();
    } catch (Exception e) {
      if (beganHere) {
        try { db.rollback(); } catch (Exception ignore) { }
      }
      throw e;
    }
  }

  /**
   * Ends the transaction a CreateRecord began for itself: rolled back when the request's TransactionContext says so, committed
   * otherwise, as UpdateRecord and DeleteRecord end theirs. The flag was ignored here, so a create that asked to be rolled back
   * was committed.
   */
  private static void endOwnTransaction(final Database db, final CreateRecordRequest req) {
    if (req.hasTransaction() && req.getTransaction().getRollback())
      db.rollback();
    else
      db.commit();
  }

  /**
   * The vertex an edge is created from or to, read before anything of the edge is stored. A record that does not exist is refused as
   * SQL {@code CREATE EDGE} refuses it (NOT_FOUND), and one that is no vertex as a {@link TypeMismatchException} (INVALID_ARGUMENT).
   * Left to the engine, an endpoint was refused only after the edge record was saved: a ClassCastException (INTERNAL) for a document,
   * and, for a row of a load that goes on after a failed row, an edge stored and half wired under a row reported as failed.
   */
  private static Vertex requireEndpointVertex(final Database db, final String rid) {
    final Record record = db.lookupByRID(new RID(rid), true);
    if (record instanceof Vertex vertex)
      return vertex;
    throw new TypeMismatchException(
        "Invalid vertex for edge creation: the " + (record instanceof Edge ? "edge " : "document ") + rid + " is not a vertex");
  }

  /** The refusal of a write that has to answer a record, which a listener's veto leaves without one (issue #10085). */
  private static RecordVetoedException vetoed(final String typeName) {
    return RecordVetoedException.ofCreate(typeName);
  }

  /** The same for an edge, which names the vertices it would have connected. */
  private static RecordVetoedException vetoed(final String typeName, final String from, final String to) {
    return new RecordVetoedException("Cannot create edge of type '" + typeName + "' from " + from + " to " + to + ": a listener vetoed it");
  }

  @Override
  public void lookupByRid(LookupByRidRequest req, StreamObserver<LookupByRidResponse> resp) {
    // When the read is part of an externally-managed transaction, execute it on the transaction's dedicated thread so the
    // record version is tracked in that transaction. Under REPEATABLE_READ this is what lets a later write detect a
    // concurrent modification on commit, mirroring the HTTP behavior (issue #4533).
    final String incomingTxId = req.hasTransaction() ? req.getTransaction().getTransactionId() : null;
    final TransactionContext txCtx;
    try {
      txCtx = resolveAuthorizedTransaction(incomingTxId, req.getCredentials(), req.getDatabase(), req.getTransaction().getDatabase());
    } catch (final StatusRuntimeException e) {
      resp.onError(e);
      return;
    }

    if (isUnknownSuppliedTransaction(incomingTxId, txCtx)) {
      // Non-blank transaction id the server no longer knows about (e.g. reaped): fail loudly instead of
      // silently auto-committing this write outside the transaction the client believes it is in.
      resp.onError(unknownTransactionStatus(incomingTxId).asException());
      return;
    }

    // Issue #6756 (2): guards each catch below against calling onError once onNext has already handed a
    // response to the observer - see the identical guard on executeCommand (#6192) / createRecord.
    boolean responded = false;

    if (txCtx != null) {
      try {
        final Future<LookupByRidResponse> future =
            submitToActiveTransaction(txCtx, () -> lookupByRidInternal(req, txCtx.db), true, true);
        resp.onNext(future.get());
        responded = true;
        resp.onCompleted();
      } catch (Exception e) {
        // GrpcErrorMapper both classifies the failure (RecordNotFoundException -> NOT_FOUND, etc. - issue
        // #7123) and passes an already-mapped StatusRuntimeException through unchanged (e.g.
        // FAILED_PRECONDITION from requireTransactionStillActive) instead of masking it as INTERNAL.
        if (!responded)
          resp.onError(mapError(e, "LookupByRid"));
      }
      return;
    }

    try {
      final Database db = getDatabase(req.getDatabase(), req.getCredentials());
      resp.onNext(lookupByRidInternal(req, db));
      responded = true;
      resp.onCompleted();
    } catch (Exception e) {
      if (!responded)
        resp.onError(mapError(e, "LookupByRid"));
    }
  }

  private LookupByRidResponse lookupByRidInternal(final LookupByRidRequest req, final Database db) {
    final String ridStr = req.getRid();
    if (ridStr == null || ridStr.isBlank())
      throw new IllegalArgumentException("rid is required");

    final var el = db.lookupByRID(new RID(ridStr), true);

    return LookupByRidResponse.newBuilder().setFound(true).setRecord(convertToGrpcRecord(el.getRecord(), db)).build();
  }

  @Override
  public void updateRecord(final UpdateRecordRequest req, final StreamObserver<UpdateRecordResponse> resp) {
    // Check for external transaction
    final String incomingTxId = req.hasTransaction() ? req.getTransaction().getTransactionId() : null;
    final TransactionContext txCtx;
    try {
      txCtx = resolveAuthorizedTransaction(incomingTxId, req.getCredentials(), req.getDatabase(), req.getTransaction().getDatabase());
    } catch (final StatusRuntimeException e) {
      resp.onError(e);
      return;
    }

    if (isUnknownSuppliedTransaction(incomingTxId, txCtx)) {
      // Non-blank transaction id the server no longer knows about (e.g. reaped): fail loudly instead of
      // silently auto-committing this write outside the transaction the client believes it is in.
      resp.onError(unknownTransactionStatus(incomingTxId).asException());
      return;
    }

    // Issue #6756 (2): guards each catch below against calling onError once onNext has already handed a
    // response to the observer - see the identical guard on executeCommand (#6192) / createRecord.
    boolean responded = false;

    if (txCtx != null) {
      // External transaction — execute on its dedicated thread to maintain thread-local state
      try {
        final Future<UpdateRecordResponse> future =
            submitToActiveTransaction(txCtx, () -> updateRecordInternal(req, txCtx.db), true);
        resp.onNext(future.get());
        responded = true;
        resp.onCompleted();
      } catch (Exception e) {
        GrpcErrorMapper.logFailure(this, "ERROR in updateRecord (external tx)", e);
        // GrpcErrorMapper both classifies the failure (RecordNotFoundException -> NOT_FOUND, etc. - issue
        // #7123) and passes an already-mapped StatusRuntimeException through unchanged (e.g.
        // FAILED_PRECONDITION from requireTransactionStillActive) instead of masking it as INTERNAL.
        if (!responded)
          resp.onError(mapError(e, "UpdateRecord"));
      }
      return;
    }

    // No external transaction — inline per-call handling
    try {
      final Database db = getDatabase(req.getDatabase(), req.getCredentials());
      resp.onNext(updateRecordInternal(req, db));
      responded = true;
      resp.onCompleted();
    } catch (Exception e) {
      GrpcErrorMapper.logFailure(this, "ERROR in updateRecord", e);
      if (!responded)
        resp.onError(mapError(e, "UpdateRecord"));
    }
  }

  private UpdateRecordResponse updateRecordInternal(final UpdateRecordRequest req, final Database db) {
    boolean beganHere = false;

    String ridStr = null;
    try {
      ridStr = req.getRid();

      if (ridStr == null || ridStr.isEmpty())
        throw new IllegalArgumentException("rid is required");
      // The shape is checked here, before the transaction is opened, so a malformed record id is refused without
      // opening (and rolling back) a transaction for it
      final RID rid = new RID(ridStr);

      // Begin transaction if requested by inline tx flags (not external transaction)
      final boolean hasTx = req.hasTransaction();
      final var tx = hasTx ? req.getTransaction() : null;

      if (hasTx && tx.getBegin()) {
        db.begin();
        beganHere = true;
      } else if (!db.isTransactionActive()) {
        db.begin();
        beganHere = true;
      }

      // Lookup the record by RID. BaseRecord upgrades the stored identity to a DatabaseRID at construction, so modify()/getPageId() stay correct.
      var el = db.lookupByRID(rid, true);

      final var dbRef = db;
      // What the engine answered to the save: false when a BeforeRecordUpdateListener vetoed it (issue #10084)
      boolean applied = true;

      // THE RECORD BY ITS IDENTITY, NOT ITS CONTENT: SEE LOG_SHOW_VALUES (#9984)
      LogManager.instance().log(this, Level.FINE, "updateRecord(): el = %s; type = %s", summarizeJava(el), el.getRecordType());

      if (el instanceof Vertex elAsVertex) {

        LogManager.instance().log(this, Level.FINE, "updateRecord(): Processing Vertex ...");

        // Get mutable view for updates (works for docs, vertices, edges)
        MutableVertex mvertex = elAsVertex.modify();
        // The values come from the request, not from the record read: no stale-read refusal (#8610)
        mvertex.clearBasedOnStaleRead();

        var dtype = db.getSchema().getType(mvertex.getTypeName());

        // Apply updates

        final Map<String, GrpcValue> props = req.hasRecord() ? req.getRecord().getPropertiesMap()
            : req.hasPartial() ? req.getPartial().getPropertiesMap() : Collections.emptyMap();

        // In full-replacement mode (oneof "record") remove the properties that are no longer present, so a
        // client-side save() that dropped a property is mirrored on the server (matches the HTTP "update content"
        // semantics). In partial mode (oneof "partial") only the provided keys are merged.
        if (req.hasRecord()) {
          for (final String existing : new ArrayList<>(mvertex.getPropertyNames()))
            if (!props.containsKey(existing))
              mvertex.remove(existing);
        }

        // Exclude ArcadeDB system fields during update

        props.forEach((k, v) -> {
          String key = k.trim().toLowerCase(Locale.ROOT);
          if ("@rid".equals(key) || "@type".equals(key) || "@cat".equals(key)) {
            // Skip internal fields to prevent accidental overwrites
            LogManager.instance().log(this, Level.FINE, "Skipping internal field during update: %s", k);
            return;
          }
          // Perform the update for user-defined fields
          mvertex.set(k, toJavaForProperty(dbRef, mvertex, dtype, k, v));
        });

        applied = mvertex.saveReportingVeto();
      } else if (el instanceof Document elAsDocument) {

        LogManager.instance().log(this, Level.FINE, "updateRecord(): Processing Document ...");

        MutableDocument mdoc = elAsDocument.modify();
        // The values come from the request, not from the record read: no stale-read refusal (#8610)
        mdoc.clearBasedOnStaleRead();

        var dtype = db.getSchema().getType(mdoc.getTypeName());

        // Apply updates

        final Map<String, GrpcValue> props = req.hasRecord() ? req.getRecord().getPropertiesMap()
            : req.hasPartial() ? req.getPartial().getPropertiesMap() : Collections.emptyMap();

        // In full-replacement mode (oneof "record") remove the properties that are no longer present, so a
        // client-side save() that dropped a property is mirrored on the server (matches the HTTP "update content"
        // semantics). In partial mode (oneof "partial") only the provided keys are merged.
        if (req.hasRecord()) {
          for (final String existing : new ArrayList<>(mdoc.getPropertyNames()))
            if (!props.containsKey(existing))
              mdoc.remove(existing);
        }

        // Exclude ArcadeDB system fields during update

        props.forEach((k, v) -> {
          String key = k.trim().toLowerCase(Locale.ROOT);
          if ("@rid".equals(key) || "@type".equals(key) || "@cat".equals(key)) {
            // Skip internal fields to prevent accidental overwrites
            LogManager.instance().log(this, Level.FINE, "Skipping internal field during update: %s", k);
            return;
          }
          // Perform the update for user-defined fields
          mdoc.set(k, toJavaForProperty(dbRef, mdoc, dtype, k, v));
        });

        applied = mdoc.saveReportingVeto();
      }

      // Commit/rollback with proper precedence (only for per-call transactions, not external)
      if (beganHere) {
        if (hasTx && tx.getRollback())
          db.rollback();
        else
          db.commit();
      }

      // Both false for a vetoed update: the clients read success (RemoteGrpcDatabase.updateRecord() returns it) as "the record was updated"
      return UpdateRecordResponse.newBuilder().setUpdated(applied).setSuccess(applied).build();
    } catch (RecordNotFoundException e) {
      if (beganHere) {
        try { db.rollback(); } catch (Exception ignore) { }
      }
      throw e;
    } catch (Exception e) {
      // Not logged here: rethrown to updateRecord, which logs it once (issue #10943)
      if (beganHere) {
        try { db.rollback(); } catch (Exception ignore) { }
      }
      throw e;
    }
  }

  @Override
  public void deleteRecord(DeleteRecordRequest req, StreamObserver<DeleteRecordResponse> resp) {
    // Check for external transaction
    final String incomingTxId = req.hasTransaction() ? req.getTransaction().getTransactionId() : null;
    final TransactionContext txCtx;
    try {
      txCtx = resolveAuthorizedTransaction(incomingTxId, req.getCredentials(), req.getDatabase(), req.getTransaction().getDatabase());
    } catch (final StatusRuntimeException e) {
      resp.onError(e);
      return;
    }

    if (isUnknownSuppliedTransaction(incomingTxId, txCtx)) {
      // Non-blank transaction id the server no longer knows about (e.g. reaped): fail loudly instead of
      // silently auto-committing this write outside the transaction the client believes it is in.
      resp.onError(unknownTransactionStatus(incomingTxId).asException());
      return;
    }

    // Issue #6756 (2): guards each catch below against calling onError once onNext has already handed a
    // response to the observer - see the identical guard on executeCommand (#6192) / createRecord.
    boolean responded = false;

    if (txCtx != null) {
      // External transaction — execute on its dedicated thread to maintain thread-local state
      try {
        final Future<DeleteRecordResponse> future =
            submitToActiveTransaction(txCtx, () -> deleteRecordInternal(req, txCtx.db), true);
        resp.onNext(future.get());
        responded = true;
        resp.onCompleted();
      } catch (Exception e) {
        GrpcErrorMapper.logFailure(this, "ERROR in deleteRecord (external tx)", e);
        // GrpcErrorMapper both classifies the failure (RecordNotFoundException -> NOT_FOUND, etc. - issue
        // #7123) and passes an already-mapped StatusRuntimeException through unchanged (e.g.
        // FAILED_PRECONDITION from requireTransactionStillActive) instead of masking it as INTERNAL.
        if (!responded)
          resp.onError(mapError(e, "DeleteRecord"));
      }
      return;
    }

    // No external transaction — inline per-call handling
    try {
      final Database db = getDatabase(req.getDatabase(), req.getCredentials());
      resp.onNext(deleteRecordInternal(req, db));
      responded = true;
      resp.onCompleted();
    } catch (Exception e) {
      GrpcErrorMapper.logFailure(this, "ERROR in deleteRecord", e);
      if (!responded)
        resp.onError(mapError(e, "DeleteRecord"));
    }
  }

  private DeleteRecordResponse deleteRecordInternal(final DeleteRecordRequest req, final Database db) {
    final String ridStr = req.getRid();
    if (ridStr == null || ridStr.isBlank())
      throw new IllegalArgumentException("rid is required");
    // The shape is checked here, before the transaction is opened, so a malformed record id is refused without
    // opening (and rolling back) a transaction for it
    final RID rid = new RID(ridStr);

    final boolean hasTx = req.hasTransaction();
    final boolean beganHere;

    if (hasTx && req.getTransaction().getBegin()) {
      db.begin();
      beganHere = true;
    } else if (!db.isTransactionActive()) {
      db.begin();
      beganHere = true;
    } else {
      beganHere = false;
    }

    try {
      final var el = db.lookupByRID(rid, false);
      // what the engine answered, which el.delete() throws away: a delete a before-delete listener vetoed was replied as
      // deleted, so the client counted it and returned normally (issue #10230)
      final boolean deleted = ((DatabaseInternal) db).deleteRecordReportingVeto(el);

      // committed even after a veto: the vetoed delete left nothing in the transaction, so the commit writes nothing
      if (beganHere) {
        if (hasTx && req.getTransaction().getRollback())
          db.rollback();
        else
          db.commit();
      }

      // Both false for a vetoed delete, as for a vetoed update: the clients read either as "the record was deleted"
      return DeleteRecordResponse.newBuilder().setSuccess(deleted).setDeleted(deleted).build();
    } catch (Exception e) {
      if (beganHere) {
        try { db.rollback(); } catch (Exception ignore) { }
      }
      throw e;
    }
  }

  @Override
  public void executeQuery(ExecuteQueryRequest request, StreamObserver<ExecuteQueryResponse> responseObserver) {
    // Force compression for streaming (usually beneficial)
    CompressionAwareService.setResponseCompression(responseObserver, "gzip");

    // If the client is inside an externally-managed transaction (started via beginTransaction RPC),
    // route the query to that transaction's dedicated executor thread. ArcadeDB transactions are
    // thread-bound: changes pending in the transaction (e.g. a record created via createRecord or
    // executeCommand and not yet committed) are only visible to the thread that owns the
    // transaction. Running the query on the gRPC worker thread would miss those in-flight
    // changes and yield "Record not found" for a record the client just saved (issue #4260).
    if (request.hasTransaction()) {
      final String incomingTxId = request.getTransaction().getTransactionId();
      LogManager.instance().log(this, Level.FINE, "executeQuery(): has Tx %s", incomingTxId);

      final TransactionContext txCtx;
      try {
        txCtx = resolveAuthorizedTransaction(incomingTxId, request.getCredentials(), request.getDatabase(), request.getTransaction().getDatabase());
      } catch (final StatusRuntimeException e) {
        // Preserve the authz/authn status (PERMISSION_DENIED/UNAUTHENTICATED) instead of masking it.
        responseObserver.onError(e);
        return;
      }
      if (isUnknownSuppliedTransaction(incomingTxId, txCtx)) {
        // Unknown/expired transaction id is a client-side precondition failure, not a server fault, so the
        // client can tell a programming error apart from an INTERNAL error. Worded as every other transaction-scoped RPC
        // words it: a client classifies the refusal of a reaped transaction by that text
        responseObserver.onError(unknownTransactionStatus(incomingTxId).asException());
        return;
      }

      if (txCtx != null) {
        executeQueryInTransaction(request, responseObserver, txCtx);
        return;
      }
      // A blank transaction id names no transaction (issue #13940), as on every other RPC: the context may carry only the
      // database or flags, and the query runs on the per-call path below
    }

    // No external transaction: run on the gRPC worker thread.
    // Issue #6756 (2): guards each catch below against calling onError once onNext has already handed a
    // response to the observer - see the identical guard on executeCommand (#6192) / createRecord.
    boolean responded = false;
    Database database = null;
    try {
      database = getDatabase(request.getDatabase(), request.getCredentials());
      final ExecuteQueryResponse response = executeQueryInternal(request, database);
      responseObserver.onNext(response);
      responded = true;
      responseObserver.onCompleted();
    } catch (final StatusRuntimeException e) {
      // Preserve the status code chosen by getDatabase (e.g. INVALID_ARGUMENT for a rejected
      // database name, PERMISSION_DENIED/UNAUTHENTICATED for authz/authn failures) instead of
      // masking it as INTERNAL.
      LogManager.instance().log(this, Level.FINE, "Query rejected: %s", e, e.getMessage());
      if (!responded)
        responseObserver.onError(e);
    } catch (Exception e) {
      GrpcErrorMapper.logFailure(this, "Error executing query", e);
      if (!responded)
        responseObserver.onError(mapError(e, "Query execution failed", request.getQuery()));
    }
  }

  private void executeQueryInTransaction(final ExecuteQueryRequest request, final StreamObserver<ExecuteQueryResponse> responseObserver,
      final TransactionContext txCtx) {
    // Issue #6756 (2): guards the catch below against calling onError once onNext has already handed a
    // response to the observer - see the identical guard on executeCommand (#6192) / createRecord.
    boolean txResponded = false;
    try {
      final Future<ExecuteQueryResponse> future =
          submitToActiveTransaction(txCtx, () -> executeQueryInternal(request, txCtx.db), false, true);
      final ExecuteQueryResponse response = future.get();
      responseObserver.onNext(response);
      txResponded = true;
      responseObserver.onCompleted();
    } catch (Exception e) {
      final Throwable cause = e instanceof ExecutionException && e.getCause() != null ? e.getCause() : e;
      if (cause instanceof StatusRuntimeException sre) {
        // Preserve an explicit gRPC status (e.g. RESOURCE_EXHAUSTED from the result cap, or the
        // authz/authn status from getDatabase) instead of masking it as INTERNAL.
        LogManager.instance().log(this, Level.FINE, "Query rejected: %s", sre, sre.getMessage());
        if (!txResponded)
          responseObserver.onError(sre);
      } else {
        GrpcErrorMapper.logFailure(this, "Error executing query", cause);
        if (!txResponded)
          responseObserver.onError(mapError(cause, "Query execution failed", request.getQuery()));
      }
    }
  }

  private ExecuteQueryResponse executeQueryInternal(final ExecuteQueryRequest request, final Database database) {
    final QueryProfile profile = new QueryProfile();
    QueryProfile.pushCurrent(profile);
    ProtocolContext.set("grpc");
    String profileLanguage = null;
    // The request's timeout_ms is the budget the engine enforces on the query (arcadedb.command.timeout), as the Postgres
    // statement_timeout and the Bolt transaction timeout are: the earlier of it and the database setting wins (issue #11813).
    // Restored afterwards, not cleared: the thread may serve a forwarded request that published its own budget
    final long publishedBudget = CommandTimeoutOverride.get();
    if (request.getTimeoutMs() > 0) {
      final long databaseTimeout = database != null ?
          database.getConfiguration().getValueAsLong(GlobalConfiguration.COMMAND_TIMEOUT) :
          0L;
      CommandTimeoutOverride.set(databaseTimeout > 0 ? Math.min(databaseTimeout, request.getTimeoutMs()) : request.getTimeoutMs());
    }
    try {
      final long deserStart = System.nanoTime();
      ProjectionConfig projectionConfig = projectionConfigOf(request.hasProjectionSettings(), request.getProjectionSettings());

      LogManager.instance().log(this, Level.FINE, """
              executeQuery(): projectionConfig.include = %s projectionConfig\
              .mode = %s""",
          projectionConfig.isInclude(),
          projectionConfig.getEnc());

      // Execute the query
      long startTime = System.currentTimeMillis();

      final String language = langOrDefault(request.getLanguage());
      profileLanguage = language;

      LogManager.instance().log(this, Level.FINE, "executeQuery(): language = %s query = %s", language, request.getQuery());

      final Map<String, Object> queryParams = GrpcTypeConverter.convertParameters(request.getParametersMap());
      profile.addDeserializationNanos(System.nanoTime() - deserStart);

      final long engineStart = System.nanoTime();
      long serializationAccum = 0L;
      try (final ResultSet resultSet = database.query(language, request.getQuery(), queryParams)) {

        LogManager.instance()
            .log(this, Level.FINE, "executeQuery(): to get resultSet = %s", System.currentTimeMillis() - startTime);

        // Build response
        QueryResult.Builder resultBuilder = QueryResult.newBuilder();

        // Process results
        int count = 0;
        // the rows go out in one response: they share what it may encode
        final GrpcEncodingBudget encodingBudget = newEncodingBudget();

        // Bound the materialized response. An explicit positive limit at or below the configured cap is the
        // client's own bound and is honored silently. The configured cap (when > 0) is otherwise a HARD ceiling:
        // a client cannot bypass DoS protection by requesting a larger limit, and a result that exceeds the cap
        // fails loudly with RESOURCE_EXHAUSTED - consistent with the MATERIALIZE_ALL stream path - instead of
        // silently truncating and dropping data without telling the caller.
        final int requestedLimit = request.getLimit();
        final int configuredMax = serverConfiguration().getValueAsInteger(
            GlobalConfiguration.SERVER_GRPC_QUERY_MAX_RESULT_ROWS);
        final boolean capEnabled = configuredMax > 0;
        // The client's explicit limit applies as its own bound only when it does not exceed the hard ceiling.
        final boolean clientLimitWithinCap = requestedLimit > 0 && (!capEnabled || requestedLimit <= configuredMax);

        LogManager.instance().log(this, Level.FINE, "executeQuery(): resultSet.size = %s",
            resultSet.getExactSizeIfKnown());

        while (resultSet.hasNext()) {

          Result result = resultSet.next();
          if (count == 0)
            resultBuilder.addAllColumnNames(projectionColumns(result));

          // THE ROW BY ITS SHAPE, NOT ITS CONTENT: SEE LOG_SHOW_VALUES (#9984)
          if (LogManager.instance().isLoggable(this, Level.FINE))
            LogManager.instance().log(this, Level.FINE, "executeQuery(): result = %s", summarizeResult(result));

          final long serRowStart = System.nanoTime();
          // Convert Result to GrpcRecord, preserving aliases and all properties
          GrpcRecord grpcRecord = convertResultToGrpcRecord(result, database, projectionConfig, encodingBudget);

          LogManager.instance().log(this, Level.FINE, "executeQuery(): grpcRecord -> @rid = %s", grpcRecord.getRid());

          resultBuilder.addRecords(grpcRecord);
          serializationAccum += System.nanoTime() - serRowStart;

          count++;

          // Honor the client's explicit limit (guaranteed not to exceed the hard ceiling).
          if (clientLimitWithinCap && count >= requestedLimit)
            break;

          // Hard ceiling reached with more rows still available: fail loudly so the caller is never silently
          // truncated and cannot bypass the cap with an oversized limit.
          if (capEnabled && count >= configuredMax && resultSet.hasNext())
            throw Status.RESOURCE_EXHAUSTED
                .withDescription("ExecuteQuery result exceeds the maximum of " + configuredMax
                    + " rows (arcadedb.server.grpcQueryMaxResultRows); add a LIMIT or use StreamQuery with CURSOR/PAGED retrieval mode for large results")
                .asRuntimeException();
        }
        // Before the try closes the result set. A client limit stopped the rows early: the facets still cover every match
        final FacetResults facets = resultSet.getFacets();
        profile.addEngineNanos(System.nanoTime() - engineStart - serializationAccum);

        LogManager.instance().log(this, Level.FINE, "executeQuery(): count = %s", count);

        final long serBuildStart = System.nanoTime();
        resultBuilder.setTotalRecordsInBatch(count);

        long executionTime = System.currentTimeMillis() - startTime;

        final ExecuteQueryResponse.Builder responseBuilder = ExecuteQueryResponse.newBuilder().addResults(resultBuilder.build())
            .setExecutionTimeMs(executionTime);
        if (facets != null)
          responseBuilder.setFacets(FacetProtocol.toProto(facets, this::toGrpcValue));
        final ExecuteQueryResponse response = responseBuilder.build();
        profile.addSerializationNanos(serializationAccum + (System.nanoTime() - serBuildStart));

        LogManager.instance().log(this, Level.FINE, "executeQuery(): executionTime + response generation = %s",
            executionTime);

        return response;
      }
    } finally {
      if (request.getTimeoutMs() > 0)
        CommandTimeoutOverride.set(publishedBudget);
      ProtocolContext.clear();
      recordGrpcProfile("grpc.query", profile, database != null ? database.getName() : request.getDatabase(),
          profileLanguage != null ? profileLanguage : request.getLanguage(), request.getQuery());
      QueryProfile.popCurrent();
    }
  }

  /**
   * The projection encoding a request asks for, or the JSON default when it sets none. The one reading of the settings that
   * ExecuteQuery, StreamQuery and ExecuteCommand share, so the three RPCs encode one statement's nested records alike (issue #11959).
   */
  private static ProjectionConfig projectionConfigOf(final boolean hasSettings, final ProjectionSettings settings) {
    if (!hasSettings)
      return new ProjectionConfig(true, ProjectionEncoding.PROJECTION_AS_JSON, 0);
    // 0 = no soft limit
    final int softLimit = settings.hasSoftLimitBytes() ? settings.getSoftLimitBytes().getValue() : 0;
    return new ProjectionConfig(settings.getIncludeProjections(), settings.getProjectionEncoding(), softLimit);
  }

  /**
   * Maps the wire-protocol {@link TransactionIsolation} of a begin request to the engine
   * {@link Database.TRANSACTION_ISOLATION_LEVEL}, or REFUSES it (issue #10386). The engine provides READ_COMMITTED and
   * REPEATABLE_READ. READ_UNCOMMITTED is accepted and runs at READ_COMMITTED, a STRONGER level than asked for: it is the proto
   * default, so every client that leaves the field unset sends it. SERIALIZABLE is refused, and so is a value this server does
   * not know (a newer client's constant, which the generated code reads as UNRECOGNIZED): either would otherwise begin at a
   * weaker level than the caller asked for, the one failure a client cannot detect. HTTP, SQL, openCypher and Postgres refuse
   * the same way, with the same words. The level the transaction really runs at is reported back in
   * {@code BeginTransactionResponse.effective_isolation} (issue #10322).
   *
   * @throws IllegalArgumentException when the engine cannot provide the requested level
   */
  private static Database.TRANSACTION_ISOLATION_LEVEL mapIsolationLevel(final BeginTransactionRequest request) {
    final TransactionIsolation isolation = request.getIsolation();
    return switch (isolation) {
      case READ_UNCOMMITTED, READ_COMMITTED -> Database.TRANSACTION_ISOLATION_LEVEL.READ_COMMITTED;
      case REPEATABLE_READ -> Database.TRANSACTION_ISOLATION_LEVEL.REPEATABLE_READ;
      case SERIALIZABLE -> throw IsolationLevels.refusal("'" + isolation.name() + "'");
      case UNRECOGNIZED -> throw IsolationLevels.refusal("'" + request.getIsolationValue() + "'");
    };
  }

  /**
   * The wire-protocol value of the level an engine transaction runs at. The engine provides only these two levels.
   */
  private static TransactionIsolation toWireIsolation(final Database.TRANSACTION_ISOLATION_LEVEL level) {
    return level == Database.TRANSACTION_ISOLATION_LEVEL.REPEATABLE_READ ?
        TransactionIsolation.REPEATABLE_READ :
        TransactionIsolation.READ_COMMITTED;
  }

  @Override
  public void beginTransaction(BeginTransactionRequest request,
                               StreamObserver<BeginTransactionResponse> responseObserver) {
    final String reqDb = request.getDatabase();
    final String user = request.hasCredentials() ? request.getCredentials().getUsername() : null;

    LogManager.instance()
        .log(this, Level.FINE, "beginTransaction(): received request db=%s user=%s activeTxCount(before)=%s", reqDb,
            user != null ? user : "<none>",
            activeTransactions.size());

    // Declare txCtx outside try block so we can clean it up on failure
    TransactionContext txCtx = null;
    // Track whether we hold a reserved concurrency slot so the failure path releases it exactly once.
    boolean reserved = false;
    String owner = null;
    // Issue #6756 (2): guards the catch below against calling onError once onNext has already handed a
    // response to the observer - see the identical guard on executeCommand (#6192) / createRecord.
    boolean responded = false;

    try {
      // The user the call is authorized as, applied again to the thread of the transaction further down
      final ServerSecurityUser principal = authorizeDatabase(reqDb, request.getCredentials());
      final Database database = openDatabaseAs(reqDb, principal);

      // Honor the isolation level requested by the client (defaults to READ_COMMITTED). This is required so that
      // REPEATABLE_READ transactions track the version of the records they read and a write-write conflict raises a
      // ConcurrentModificationException on commit, exactly as on HTTP (issue #4533). A level the engine cannot provide is
      // refused here, once the caller is known to be allowed in and before a transaction slot or a thread is taken for it
      // (issue #10386): it is a mistake of the caller, so it is answered as one and not logged as a server error.
      final Database.TRANSACTION_ISOLATION_LEVEL isolationLevel;
      try {
        isolationLevel = mapIsolationLevel(request);
      } catch (final IllegalArgumentException e) {
        responseObserver.onError(Status.INVALID_ARGUMENT.withDescription(e.getMessage()).asException());
        return;
      }

      LogManager.instance().log(this, Level.FINE, """
              beginTransaction(): resolved database instance dbName=%s class=%s \
              hash=%s""",
          database != null ? database.getName() : "<null>", database != null ?
              database.getClass().getSimpleName() : "<null>",
          database != null ? System.identityHashCode(database) : 0);

      // Generate transaction ID first so we can create the context
      final String transactionId = generateTransactionId();

      // Bind the transaction to the authenticated principal so a transaction-scoped RPC can later reject
      // any caller other than the owner (authorizeDatabase() above already authenticated/authorized this user).
      owner = resolvedUsername(request.getCredentials());
      // The owner as it is now, kept for the life of the transaction: each statement resolves it again (see bindOwnerToCurrentThread)
      final GrpcCallUser ownerUser = GrpcCallUser.of(arcadeServer, owner, principal);

      // Enforce the concurrent-transaction caps BEFORE allocating the dedicated executor thread, so a
      // beginTransaction flood is rejected without ever creating the thread it is trying to exhaust.
      if (!tryReserveTransactionSlot(owner)) {
        // Report the configured caps rather than live counts: tryReserveTransactionSlot has already rolled back its
        // increments on rejection, so a live read here would be post-decrement and misleadingly below the cap.
        LogManager.instance().log(this, Level.WARNING,
            "beginTransaction(): rejected for principal=%s - concurrent transaction limit reached (caps: global=%s, perPrincipal=%s)",
            owner != null ? owner : "<anonymous>", maxConcurrentTransactions, maxConcurrentTransactionsPerPrincipal);
        responseObserver.onError(tooManyTransactionsStatus().asException());
        return;
      }
      reserved = true;

      // Create transaction context with dedicated executor thread
      txCtx = new TransactionContext(database, transactionId, owner, ownerUser);

      LogManager.instance().log(this, Level.FINE, """
          beginTransaction(): calling database.begin() on dedicated thread \
          for txId=%s""", transactionId);

      // Begin transaction ON THE DEDICATED THREAD - this is critical because ArcadeDB
      // transactions are thread-local
      // txCtx is cleared to null once the transaction is registered, so the task below cannot close over it.
      final TransactionContext startedTxCtx = txCtx;
      Future<?> beginFuture = txCtx.executor.submit(() -> {
        // Initialize the DatabaseContext on this dedicated thread before any DB operation
        DatabaseContext.INSTANCE.init((DatabaseInternal) database);

        // Bind the principal that opened the transaction onto its dedicated thread. Every transaction-scoped RPC
        // (executeCommand, executeQuery, createRecord, updateRecord, deleteRecord, ...) is later dispatched onto THIS
        // thread, so without the binding they all ran with a null current user and the engine permission gates - which
        // are deliberate no-ops when no user is bound - silently passed. That let a read-only caller run LANGUAGE js
        // inside an external transaction and reach database.getSecurity().createUser(), escalating to server admin
        // (GHSA-p29f-345w-4qwf; same defect class as GHSA-5j4x on the HTTP async worker and GHSA-6x73 on MCP).
        // What the call authenticated is bound first, so the thread never runs without a user; then the owner's rights as they
        // stand now, refused if the owner can no longer act. Bound again before every later statement (submitToActiveTransaction):
        // the executor is single-threaded and dedicated to this transaction, so what is bound here would otherwise stay the user
        // of every statement however the owner changes meanwhile.
        bindPrincipalToCurrentThread(database, principal);
        bindOwnerToCurrentThread(startedTxCtx);

        // A client request, on a thread no listener callback runs on (issue #8363): see submitToActiveTransaction.
        ProtocolContext.set(GRPC_PROTOCOL);
        try {
          database.begin(isolationLevel);
        } finally {
          ProtocolContext.clear();
        }
        // The client ends this transaction with its own Commit/Rollback: an HA replica runs its writes in it (issue #10040)
        ((DatabaseInternal) database).getTransaction().setClientManaged(true);

        // #8134: the engine's transaction object, taken on the thread whose DatabaseContext owns it and
        // therefore the only thread that can see it. Held for the transaction's whole life so that every RPC
        // dispatched onto this thread can sample the same counter, the way the HTTP handler samples the
        // counter of the session's TransactionContext.
        startedTxCtx.engineTransaction = ((DatabaseInternal) database).getTransactionIfExists();
      });
      beginFuture.get(); // Wait for begin to complete

      // Register the transaction context. putIfAbsent (never plain put) so two concurrent begins can never
      // silently overwrite one another's context; with UUID ids a collision is effectively impossible, so a
      // non-null return is treated as an internal error. Roll back the transaction we just started on its
      // own thread before failing so it does not leak.
      final TransactionContext registered = txCtx;
      final TransactionContext existing = activeTransactions.putIfAbsent(transactionId, registered);
      if (existing != null) {
        try {
          registered.executor.submit(() -> database.rollback()).get();
        } catch (final Exception rollbackError) {
          LogManager.instance().log(this, Level.WARNING,
              "Failed to roll back transaction after id collision for txId=%s", rollbackError, transactionId);
        }
        throw new IllegalStateException("Transaction id collision for id=" + transactionId);
      }

      // Registration succeeded: the reserved slot and the executor now belong to the live transaction, which is
      // torn down (and its slot released) by commit/rollback/reap. Clear the local cleanup handles so the catch
      // block below cannot double-release the slot or shut down the live transaction's executor.
      txCtx = null;
      reserved = false;

      LogManager.instance()
          .log(this, Level.FINE, "beginTransaction(): started txId=%s for db=%s activeTxCount(after)=%s", transactionId,
              database != null ? database.getName() : "<null>", activeTransactions.size());

      // Issue #10322: report the level the transaction REALLY runs at, read from the engine transaction rather than
      // recomputed from the request, so a mapped (or a future, differently-mapped) request can never be mis-reported.
      // Fully qualified because this class imports the gRPC-generated TransactionContext of the same simple name.
      final com.arcadedb.database.TransactionContext engineTx = startedTxCtx.engineTransaction;
      final TransactionIsolation effectiveIsolation = toWireIsolation(
          engineTx != null ? engineTx.getIsolationLevel() : isolationLevel);
      final BeginTransactionResponse response = BeginTransactionResponse.newBuilder().setTransactionId(transactionId)
          .setTimestamp(System.currentTimeMillis()).setEffectiveIsolation(effectiveIsolation).build();

      responseObserver.onNext(response);
      responded = true;
      responseObserver.onCompleted();
    } catch (Throwable t) {
      // Shutdown the executor if it was created but not registered (prevents thread leak)
      if (txCtx != null) {
        txCtx.shutdown();
      }
      // Release the reserved concurrency slot if the transaction never became live.
      if (reserved) {
        releaseTransactionSlot(owner);
      }
      Throwable cause = t instanceof ExecutionException && t.getCause() != null ? t.getCause() : t;
      LogManager.instance()
          .log(this, Level.FINE, "beginTransaction(): FAILED db=%s user=%s err=%s", reqDb, user != null ? user :
                  "<none>",
              cause.toString(), cause);
      // At the level the failure deserves, as every other RPC logs it: a begin a starting node turns away because it asks for
      // a consistency the plain database cannot give (issue #14725) is not a server fault worth a stack trace per retry
      GrpcErrorMapper.logFailure(this, "Error beginning transaction", cause);
      // Pass through an already-mapped status (e.g. UNAUTHENTICATED/PERMISSION_DENIED from getDatabase)
      // instead of masking it as INTERNAL, and preserve the exception type for everything else.
      if (!responded)
        responseObserver.onError(mapError(cause, "Failed to begin transaction"));
    }
  }

  @Override
  public void commitTransaction(CommitTransactionRequest req, StreamObserver<CommitTransactionResponse> rsp) {
    final String txId = req.getTransaction().getTransactionId();

    LogManager.instance().log(this, Level.FINE, "commitTransaction(): received request txId=%s", txId);

    if (txId == null || txId.isBlank()) {
      LogManager.instance().log(this, Level.FINE, "commitTransaction(): missing/blank txId");
      rsp.onError(Status.INVALID_ARGUMENT.withDescription("Missing transaction id").asException());
      return;
    }

    // Peek (do NOT remove yet) so an unauthorized caller cannot evict the real owner's transaction.
    final TransactionContext txCtx = lookupActiveTransaction(txId);

    if (txCtx == null) {
      // Idempotent no-op
      LogManager.instance()
          .log(this, Level.FINE, "commitTransaction(): no active tx for id=%s, responding committed=false", txId);
      rsp.onNext(CommitTransactionResponse.newBuilder().setSuccess(true).setCommitted(false)
          .setMessage("No active transaction for id=" + txId + " (already committed/rolled back?)").build());
      rsp.onCompleted();
      return;
    }

    // Enforce ownership + per-database authorization before mutating anything. A denied caller must not be
    // able to commit (or, via the removal, disrupt) another user's transaction.
    try {
      authorizeTransactionAccess(txCtx, req.getCredentials());
      // Refused before the claim below, so the transaction stays open for the commit that names it correctly
      requireTransactionDatabase(txCtx, req.getTransaction().getDatabase());
    } catch (final StatusRuntimeException e) {
      rsp.onError(e);
      return;
    }

    // Now atomically claim the transaction. remove(key, value) avoids double-commit races: if a concurrent
    // commit/rollback/reaper already took it, treat this as the same idempotent no-op as an unknown id.
    if (!activeTransactions.remove(txId, txCtx)) {
      LogManager.instance()
          .log(this, Level.FINE, "commitTransaction(): tx id=%s already claimed concurrently, responding committed=false",
              txId);
      rsp.onNext(CommitTransactionResponse.newBuilder().setSuccess(true).setCommitted(false)
          .setMessage("No active transaction for id=" + txId + " (already committed/rolled back?)").build());
      rsp.onCompleted();
      return;
    }

    // Issue #6756 (2): guards the catch below against calling onError once onNext has already handed a
    // response to the observer - see the identical guard on executeCommand (#6192) / createRecord.
    boolean responded = false;

    try {
      LogManager.instance().log(this, Level.FINE, """
          commitTransaction(): committing txId=%s on db=%s (on dedicated \
          thread)""", txId, txCtx.db.getName());

      // The commit is a gated RPC too: its slot goes with it to the transaction's thread (issue #10140), as in
      // submitToActiveTransaction
      final QueryAdmissionGate.Handoff admission = QueryAdmissionGate.getInstance().handOff();
      // The response carries the read-your-writes bookmark of this commit (issue #11948). Bound, not applied: a commit reads
      // nothing, and the statements of the transaction had the consistency applied on its thread by
      // submitToActiveTransaction. The commit itself runs on that thread, and what it is committed at is kept for the
      // response by the clear below, which the thread that writes the response could not read from it (issue #11742)
      final GrpcReadConsistencyInterceptor.ReadConsistency readConsistency = GrpcReadConsistencyInterceptor.current();
      if (readConsistency != null)
        readConsistency.bind(txCtx.db);
      // Execute commit ON THE SAME THREAD that began the transaction
      final Future<Boolean> commitFuture = txCtx.executor.submit(() -> {
        // A statement of this transaction was terminated while this commit waited behind it: what it wrote was rolled
        // back, and nothing of the transaction is published (issue #9689)
        if (txCtx.terminated)
          throw new QueryTerminatedException(
              "Transaction " + txId + " was ended: a statement running in it was terminated, and everything it wrote rolled back");
        // A statement of this transaction failed, possibly while this commit waited behind it: the transaction was rolled
        // back then, and nothing of it is published (issue #11961)
        if (txCtx.failed)
          return false;
        // A client request, on a thread no listener callback runs on (issue #8363): see submitToActiveTransaction.
        ProtocolContext.set(GRPC_PROTOCOL);
        try (final QueryAdmissionGate.Adoption ignored = admission.adopt()) {
          // What the commit runs on this thread (the triggers of the records it publishes) runs as the owner as it stands now
          try {
            bindOwnerToCurrentThread(txCtx);
          } catch (final GrpcCallUser.NoLongerValid e) {
            // An owner that can no longer act publishes nothing
            txCtx.failed = true;
            txCtx.db.rollbackAllNested();
            throw e;
          }
          // The client's transaction is the only level here: every statement ended the levels it left above it (issue #14670,
          // endLevelsAboveClientTransaction), so this one commit publishes all the client wrote, or nothing. Asked once more as
          // the last line of defence: a commit of a level left above it would publish that level alone, answer committed=true
          // and lose the client's own writes with the thread
          endLevelsAboveClientTransaction(txCtx);
          txCtx.db.commit();
        } finally {
          ProtocolContext.clear();
          if (readConsistency != null)
            readConsistency.clear();
        }
        return true;
      });
      // Wait for commit to complete
      if (!commitFuture.get()) {
        LogManager.instance().log(this, Level.FINE, "commitTransaction(): txId=%s was rolled back by a failed statement", txId);
        rsp.onNext(CommitTransactionResponse.newBuilder().setSuccess(true).setCommitted(false)
            .setMessage(failedTransactionMessage(txId) + ": nothing of it was committed").build());
        responded = true;
        rsp.onCompleted();
        return;
      }

      LogManager.instance().log(this, Level.FINE, "commitTransaction(): commit OK txId=%s", txId);
      rsp.onNext(CommitTransactionResponse.newBuilder().setSuccess(true).setCommitted(true).build());
      responded = true;
      rsp.onCompleted();
    } catch (Throwable t) {
      Throwable cause = t instanceof ExecutionException && t.getCause() != null ? t.getCause() : t;
      LogManager.instance().log(this, Level.FINE, "commitTransaction(): commit FAILED txId=%s err=%s", txId,
          cause.toString(), cause);
      // tx is unusable; do not reinsert into the map. Map by the real cause type so a retryable
      // ConcurrentModificationException/NeedRetryException stays ABORTED while a permanent commit-time
      // DuplicatedKeyException becomes ALREADY_EXISTS (not retried forever), carrying the exception class
      // name so the client rebuilds the exact type.
      // Issue #6756 (2): guard against a concurrent client cancel making onCompleted() throw above and
      // this catch calling onError on an already-closed call - see the identical guard on executeCommand
      // (#6192) / createRecord.
      if (!responded)
        rsp.onError(mapError(cause, "Commit failed"));
    } finally {
      // The transaction was claimed above (removed from activeTransactions), so release its concurrency slot and
      // shut the executor down exactly once here.
      releaseTransactionSlot(txCtx.owner);
      txCtx.shutdown();
    }
  }

  @Override
  public void rollbackTransaction(RollbackTransactionRequest req, StreamObserver<RollbackTransactionResponse> rsp) {
    final String txId = req.getTransaction().getTransactionId();

    LogManager.instance().log(this, Level.FINE, "rollbackTransaction(): received request txId=%s", txId);

    if (txId == null || txId.isBlank()) {
      LogManager.instance().log(this, Level.FINE, "rollbackTransaction(): missing/blank txId");
      rsp.onError(Status.INVALID_ARGUMENT.withDescription("Missing transaction id").asException());
      return;
    }

    // Peek (do NOT remove yet) so an unauthorized caller cannot evict the real owner's transaction.
    final TransactionContext txCtx = lookupActiveTransaction(txId);

    if (txCtx == null) {
      LogManager.instance()
          .log(this, Level.FINE, "rollbackTransaction(): no active tx for id=%s, responding rolledBack=false", txId);
      rsp.onNext(RollbackTransactionResponse.newBuilder().setSuccess(true).setRolledBack(false)
          .setMessage("No active transaction for id=" + txId + " (already committed/rolled back?)").build());
      rsp.onCompleted();
      return;
    }

    // Enforce ownership + per-database authorization before mutating anything.
    try {
      authorizeTransactionAccess(txCtx, req.getCredentials());
      requireTransactionDatabase(txCtx, req.getTransaction().getDatabase());
    } catch (final StatusRuntimeException e) {
      rsp.onError(e);
      return;
    }

    // Atomically claim the transaction; if a concurrent commit/rollback/reaper already took it, treat this
    // as the same idempotent no-op as an unknown id.
    if (!activeTransactions.remove(txId, txCtx)) {
      LogManager.instance()
          .log(this, Level.FINE, "rollbackTransaction(): tx id=%s already claimed concurrently, responding rolledBack=false",
              txId);
      rsp.onNext(RollbackTransactionResponse.newBuilder().setSuccess(true).setRolledBack(false)
          .setMessage("No active transaction for id=" + txId + " (already committed/rolled back?)").build());
      rsp.onCompleted();
      return;
    }

    // Issue #6756 (2): guards the catch below against calling onError once onNext has already handed a
    // response to the observer - see the identical guard on executeCommand (#6192) / createRecord.
    boolean responded = false;

    try {
      LogManager.instance().log(this, Level.FINE, """
          rollbackTransaction(): rolling back txId=%s on db=%s (on dedicated\
           thread)""", txId, txCtx.db.getName());

      // Execute rollback ON THE SAME THREAD that began the transaction
      Future<?> rollbackFuture = txCtx.executor.submit(() -> {
        // A failed statement already rolled it back (issue #11961): this call only ends it, and answers rolledBack=true
        // so a client's rollback in its error handling does not fail on top of the statement
        if (!txCtx.failed)
          txCtx.db.rollbackAllNested();
      });
      rollbackFuture.get(); // Wait for rollback to complete

      LogManager.instance().log(this, Level.FINE, "rollbackTransaction(): rollback OK txId=%s", txId);
      rsp.onNext(RollbackTransactionResponse.newBuilder().setSuccess(true).setRolledBack(true).build());
      responded = true;
      rsp.onCompleted();
    } catch (Throwable t) {
      Throwable cause = t instanceof ExecutionException && t.getCause() != null ? t.getCause() : t;
      LogManager.instance().log(this, Level.FINE, "rollbackTransaction(): rollback FAILED txId=%s err=%s", txId,
          cause.toString(), cause);
      if (!responded)
        rsp.onError(Status.ABORTED.withDescription(concealable("Rollback failed", cause)).asException());
    } finally {
      // The transaction was claimed above (removed from activeTransactions), so release its concurrency slot and
      // shut the executor down exactly once here.
      releaseTransactionSlot(txCtx.owner);
      txCtx.shutdown();
    }
  }

  @Override
  public void streamQuery(StreamQueryRequest request, StreamObserver<QueryResult> responseObserver) {
    final QueryProfile profile = new QueryProfile();
    QueryProfile.pushCurrent(profile);
    final long engineStart = System.nanoTime();
    final AtomicBoolean cancelled = new AtomicBoolean(false);
    // Distinguishes a server-induced write timeout (we gave up on a healthy-but-slow client) from a genuine
    // client cancel: only the former should surface an explicit DEADLINE_EXCEEDED terminal to the client.
    final AtomicBoolean serverTimedOut = new AtomicBoolean(false);

    Database db = null;
    boolean beganHere = false;
    String profileLanguage = null;
    // Set before every terminal in the try; `cancelled` is set asynchronously and cannot guard a throwing terminal.
    boolean terminated = false;
    // The slot the call was admitted with, read here: the stream may run on the thread of a client-managed transaction, which has
    // no Context of the call. The stream gives it back while it waits for its client (issue #9518)
    final CallAdmission admission = GrpcAdmissionInterceptor.currentAdmission();

    ProtocolContext.set("grpc");
    try {
      final ProjectionConfig projectionConfig = projectionConfigOf(request.hasProjectionSettings(), request.getProjectionSettings());

      final ServerCallStreamObserver<QueryResult> scso = (ServerCallStreamObserver<QueryResult>) responseObserver;
      onCancel(scso, cancelled);

      final int batchSize = Math.max(1, request.getBatchSize());
      final String language = langOrDefault(request.getLanguage());
      profileLanguage = language;

      final boolean hasTx = request.hasTransaction();
      final var tx = hasTx ? request.getTransaction() : null;
      final String incomingTxId = hasTx ? tx.getTransactionId() : null;

      // If the client is inside an externally-managed transaction (started via BeginTransaction), route the
      // whole stream to that transaction's dedicated executor thread. ArcadeDB transactions are thread-bound,
      // so a stream running on the gRPC worker thread would miss the transaction's own uncommitted writes -
      // the streaming analogue of the #4260 executeQuery fix. A non-blank id that no longer resolves (e.g.
      // reaped) is rejected instead of silently running as a throwaway read.
      final TransactionContext txCtx;
      try {
        txCtx = resolveAuthorizedTransaction(incomingTxId, request.getCredentials(), request.getDatabase(), request.getTransaction().getDatabase());
      } catch (final StatusRuntimeException e) {
        terminated = true;
        responseObserver.onError(e);
        return;
      }
      if (isUnknownSuppliedTransaction(incomingTxId, txCtx)) {
        terminated = true;
        responseObserver.onError(unknownTransactionStatus(incomingTxId).asException());
        return;
      }

      if (txCtx != null) {
        db = txCtx.db;
        final Database streamDb = db;
        // Work queued behind the stream on the transaction's thread belongs to calls that hold a slot and wait for the stream
        admission.waitedForBy(() -> !txCtx.executor.getQueue().isEmpty());
        // The transaction lifecycle (begin/commit/rollback) stays with the Begin/Commit/Rollback RPCs, exactly
        // like executeQuery - do NOT begin or commit a throwaway read tx here.
        final Future<?> future = submitToActiveTransaction(txCtx, () -> {
          dispatchStream(streamDb, request, batchSize, scso, cancelled, serverTimedOut, admission, projectionConfig, language);
          return null;
        }, false, true);
        try {
          future.get();
        } catch (final InterruptedException ie) {
          // Restore the interrupt status and surface an explicit CANCELLED terminal rather than letting the
          // outer catch mask it as a generic INTERNAL error with the interrupt flag swallowed.
          Thread.currentThread().interrupt();
          terminated = true;
          // The executor is still iterating the result set: stop it at its next batch boundary instead of letting it
          // write into the call this CANCELLED terminal closes (issue #8752). Not future.cancel(true): an interrupt
          // aimed at the transaction's thread would hit its file I/O
          // Flagged BEFORE taking the monitor: monitors are not fair, so a producer sending in a tight loop could
          // otherwise keep winning it and write the whole rest of the result set before this handler gets in
          stopInTransactionStream(future, cancelled);
          synchronized (scso) {
            responseObserver.onError(
                Status.CANCELLED.withDescription("Stream query execution was interrupted").asRuntimeException());
          }
          return;
        } catch (final ExecutionException ee) {
          final Throwable cause = ee.getCause() != null ? ee.getCause() : ee;
          if (cause instanceof RuntimeException re)
            throw re;
          if (cause instanceof Error err)
            throw err;
          throw new RuntimeException(cause);
        }

        if (cancelled.get()) {
          if (serverTimedOut.get()) {
            terminated = true;
            sendStreamWriteTimeout(scso);
          } else if (admission.refusal() != null) {
            terminated = true;
            sendFinalError(responseObserver, mapError(admission.refusal(), "Stream query failed"), "Stream query");
          }
          return; // terminal already sent (DEADLINE_EXCEEDED, ABORTED) or intentionally omitted (client cancel)
        }
        terminated = true;
        scso.onCompleted();
        return;
      }

      // No external transaction: run on the gRPC worker thread against a pooled database handle.
      db = getDatabase(request.getDatabase(), request.getCredentials());

      // --- TX begin if requested ---
      if (hasTx && opensCallTransaction(tx)) {
        db.begin();
        beganHere = true;
      }

      // --- Dispatch on mode (helpers do NOT manage transactions) ---
      dispatchStream(db, request, batchSize, scso, cancelled, serverTimedOut, admission, projectionConfig, language);

      // If the client cancelled mid-stream, choose rollback unless caller explicitly
      // asked to commit/rollback.
      if (cancelled.get()) {
        // A server-induced write timeout is not a client cancel: the client transport is healthy, we gave up
        // on it. Surface an explicit DEADLINE_EXCEEDED first (before the best-effort rollback, so the client is
        // always signaled even if rollback fails) so it fails fast instead of blocking on its own deadline. A
        // genuine client cancel needs no terminal - its transport is already tearing down.
        if (serverTimedOut.get()) {
          terminated = true;
          // Never throws, so the transaction outcome below is still applied.
          sendStreamWriteTimeout(scso);
        } else if (admission.refusal() != null) {
          terminated = true;
          sendFinalError(responseObserver, mapError(admission.refusal(), "Stream query failed"), "Stream query");
        }
        if (hasTx) {
          if (tx.getRollback()) {
            db.rollback();
          } else if (tx.getCommit()) {
            db.commit(); // caller explicitly wanted commit even if they cancelled
          } else if (beganHere) {
            db.rollback(); // safe default on cancellation
          }
        }
        return; // terminal already sent (DEADLINE_EXCEEDED) or intentionally omitted (client cancel)
      }

      // --- TX end (normal path) — precedence: rollback > commit > begin-only ⇒
      // commit ---
      if (hasTx) {
        if (tx.getRollback()) {
          db.rollback();
        } else if (tx.getCommit()) {
          db.commit();
        } else if (beganHere) {
          db.commit();
        }
      }

      terminated = true;
      scso.onCompleted();

    } catch (Exception e) {
      // Best-effort rollback of the transaction this call began, whatever flag came with it: a call that failed cannot honour
      // its commit flag, and a transaction left open stays on this pooled worker thread until the thread serves another call
      // on the database, where it counts as a transaction in progress and keeps an idle database from being closed (issue
      // #14203). Nothing is active when the failure came after the commit or the rollback of the normal path
      try {
        if (beganHere && db != null && db.isTransactionActive())
          db.rollback();
      } catch (Exception ignore) {
        /* no-op */
      }

      if (terminated)
        // A terminal was already sent (or attempted): never send a second one on a closed call.
        logFailureAfterTerminal("Stream query", e);
      else if (!cancelled.get())
        // GrpcErrorMapper both classifies the failure (a SQL syntax error, a missing type, etc. - issue
        // #7123) and passes an already-mapped StatusRuntimeException through unchanged (e.g.
        // RESOURCE_EXHAUSTED from the MATERIALIZE_ALL cap) instead of masking it as INTERNAL.
        sendFinalError(responseObserver, mapError(e, "Stream query failed", request.getQuery()), "Stream query");
    } finally {
      // Stream endpoints mix engine iteration and row serialization throughout; expose the
      // total cost as engineNanos so the Server Profiler still captures query-level metrics.
      profile.addEngineNanos(System.nanoTime() - engineStart - profile.getEngineNanos());
      recordGrpcProfile("grpc.stream", profile, db != null ? db.getName() : request.getDatabase(),
          profileLanguage != null ? profileLanguage : request.getLanguage(), request.getQuery());
      QueryProfile.popCurrent();
      ProtocolContext.clear();
    }
  }

  /**
   * Dispatches a stream to the retrieval-mode-specific helper. The helpers do NOT manage transactions; the
   * caller owns begin/commit/rollback (or, for an externally-managed transaction, leaves the lifecycle to the
   * Begin/Commit/Rollback RPCs).
   * <p>
   * PAGED is CURSOR (issue #11800): the query runs once and its rows leave in batches of {@code batch_size}. It used to
   * re-run a SQL query for every page, wrapped in {@code SKIP n LIMIT batch}, so each page paid for every row before it
   * and a stream of N rows cost O(N^2 / batch), while the other languages already went through the cursor. A stream is
   * one call inside one transaction, so re-running the query released nothing a cursor holds, and without an
   * {@code ORDER BY} over a unique key the pages of a re-run were not even guaranteed to partition the rows.
   */
  private void dispatchStream(final Database db, final StreamQueryRequest request, final int batchSize,
      final ServerCallStreamObserver<QueryResult> scso, final AtomicBoolean cancelled,
      final AtomicBoolean serverTimedOut, final CallAdmission admission, final ProjectionConfig projectionConfig,
      final String language) {
    switch (request.getRetrievalMode()) {
      case MATERIALIZE_ALL ->
          streamMaterialized(db, request, batchSize, scso, cancelled, serverTimedOut, admission, projectionConfig, language);
      default -> streamCursor(db, request, batchSize, scso, cancelled, serverTimedOut, admission, projectionConfig, language);
    }
  }

  /**
   * Mode 1 (existing behavior-ish): run once and iterate results, batching as we
   * go.
   */
  private void streamCursor(Database db, StreamQueryRequest request, int batchSize,
                            ServerCallStreamObserver<QueryResult> scso,
                            AtomicBoolean cancelled, AtomicBoolean serverTimedOut, CallAdmission admission,
                            ProjectionConfig projectionConfig, String language) {

    long running = 0L;

    QueryResult.Builder batch = QueryResult.newBuilder();
    int inBatch = 0;
    // the rows of a batch go out in one message: they share what it may encode
    GrpcEncodingBudget encodingBudget = newRecordEncodingBudget();
    // A completed full batch is held back one step: it is emitted (non-terminal) only once the next row
    // proves more data follows; otherwise it is the terminal batch and is marked is_last_batch=true at the
    // end. This keeps is_last_batch correct when the total row count is an exact multiple of batchSize
    // (previously the final full batch went out with is_last_batch=false and no terminal followed).
    QueryResult pending = null;
    final FacetResults facets;
    // the first row's, on every batch that carries rows (issue #13464)
    List<String> columns = null;

    try (ResultSet rs = db.query(language, request.getQuery(),
        GrpcTypeConverter.convertParameters(request.getParametersMap()))) {

      while (rs.hasNext()) {

        if (cancelled.get())
          return;
        // Another row follows: the slot is given back for a wait, and taken again for the row
        waitUntilReady(scso, cancelled, serverTimedOut, admission, true);
        // The wait may have just flagged a server timeout (or observed a client cancel); bail out before
        // converting/emitting another row against an aborted stream.
        if (cancelled.get())
          return;

        Result r = rs.next();

        // Another row follows, so any held-back full batch is definitely not the last: flush it now.
        if (pending != null) {
          safeOnNext(scso, cancelled, pending);
          pending = null;
        }

        if (columns == null)
          columns = projectionColumns(r);
        if (inBatch == 0)
          batch.addAllColumnNames(columns);

        // The row, not the record behind it: a SELECT *, !name row must not stream the excluded column back and a
        // SELECT *, x AS y row must keep its alias, exactly as ExecuteQuery answers them (issue #11942)
        GrpcRecord converted;
        try {
          converted = convertResultToGrpcRecord(r, db, projectionConfig, encodingBudget);
        } catch (final StatusRuntimeException e) {
          // The rows of the batch so far leave no room for this one in a message: the batch is sent as it is and the row opens the next,
          // so a stream of large rows answers in batches smaller than batch_size instead of failing. A row that does not fit a message
          // on its own fails again below, with the same refusal. Only the size is a reason to cut: a value nested too deeply is refused
          // in any batch, so it fails here, before a batch is sent ahead of an error that was certain
          if (inBatch == 0 || !encodingBudget.exhausted())
            throw e;
          safeOnNext(scso, cancelled, batch.setTotalRecordsInBatch(inBatch).setRunningTotalEmitted(running).setIsLastBatch(false).build());
          if (cancelled.get())
            return;
          batch = QueryResult.newBuilder().addAllColumnNames(columns);
          inBatch = 0;
          // counted from where a batch holds its records, as every other batch of the stream is (issue #14141)
          encodingBudget = newRecordEncodingBudget();
          converted = convertResultToGrpcRecord(r, db, projectionConfig, encodingBudget);
        }
        batch.addRecords(converted);

        inBatch++;
        running++;

        if (inBatch >= batchSize) {
          pending = batch.setTotalRecordsInBatch(inBatch).setRunningTotalEmitted(running).setIsLastBatch(false).build();
          batch = QueryResult.newBuilder();
          inBatch = 0;
          encodingBudget = newRecordEncodingBudget();
        }
      }
      // a cancel after the last row: nobody reads the facets any more, so they are not computed
      if (cancelled.get())
        return;
      // before the try closes the result set, which discards the facets
      facets = rs.getFacets();
    }

    if (cancelled.get())
      return;

    if (inBatch > 0) {
      // Trailing partial batch is the terminal batch.
      safeOnNext(scso, cancelled,
          withFacets(batch.setTotalRecordsInBatch(inBatch).setRunningTotalEmitted(running).setIsLastBatch(true), facets).build());
    } else if (pending != null) {
      // Exact-multiple boundary: the last full batch is the terminal batch.
      safeOnNext(scso, cancelled, withFacets(pending.toBuilder().setIsLastBatch(true), facets).build());
    } else if (facets != null) {
      // No row matched: the facets still need a terminal batch to travel on
      safeOnNext(scso, cancelled, emptyTerminalBatch(running, facets));
    }
  }

  /** Attaches the facets of a FACETS query (null for any other query) to the terminal batch. */
  private static QueryResult.Builder withFacets(final QueryResult.Builder terminalBatch, final FacetResults facets) {
    if (facets != null)
      // the values encoded as the rows' scalars are
      terminalBatch.setFacets(FacetProtocol.toProto(facets, GrpcTypeConverter::toGrpcFacetValue));
    return terminalBatch;
  }

  private static QueryResult emptyTerminalBatch(final long running, final FacetResults facets) {
    return withFacets(QueryResult.newBuilder().setTotalRecordsInBatch(0).setRunningTotalEmitted(running).setIsLastBatch(true), facets)
        .build();
  }

  /**
   * Mode 2: materialize everything first (simple, but can be memory-heavy).
   *
   * @param projectionConfig
   */
  private void streamMaterialized(Database db, StreamQueryRequest request, int batchSize,
                                  ServerCallStreamObserver<QueryResult> scso,
                                  AtomicBoolean cancelled, AtomicBoolean serverTimedOut, CallAdmission admission,
                                  ProjectionConfig projectionConfig, String language) {

    final List<GrpcRecord> all = new ArrayList<>();
    // the whole result is held in memory before it goes out: it shares what one message may encode
    final GrpcEncodingBudget encodingBudget = newRecordEncodingBudget();

    // MATERIALIZE_ALL buffers the whole result before emitting, so bound it: a limitless query in this mode
    // would otherwise build an unbounded list and exhaust heap (DoS). Exceeding the cap fails the call with
    // RESOURCE_EXHAUSTED so the client can fall back to CURSOR/PAGED streaming.
    final int maxMaterializedRows = serverConfiguration().getValueAsInteger(
        GlobalConfiguration.SERVER_GRPC_STREAM_MAX_MATERIALIZED_ROWS);
    final FacetResults facets;
    // the first row's, on every batch (issue #13464)
    List<String> columns = List.of();

    try (ResultSet rs = db.query(language, request.getQuery(),
        GrpcTypeConverter.convertParameters(request.getParametersMap()))) {

      while (rs.hasNext()) {
        if (cancelled.get())
          return;

        Result r = rs.next();
        if (all.isEmpty())
          columns = projectionColumns(r);

        // The row, not the record behind it, as in streamCursor (issue #11942)
        all.add(convertResultToGrpcRecord(r, db, projectionConfig, encodingBudget));

        if (maxMaterializedRows > 0 && all.size() > maxMaterializedRows) {
          throw Status.RESOURCE_EXHAUSTED
              .withDescription("MATERIALIZE_ALL result exceeds the maximum of " + maxMaterializedRows
                  + " buffered rows (arcadedb.server.grpcStreamMaxMaterializedRows); use CURSOR or PAGED retrieval mode for large results")
              .asRuntimeException();
        }
      }
      // before the try closes the result set, which discards the facets
      facets = rs.getFacets();
    }

    if (all.isEmpty() && facets != null) {
      // No row matched: the facets still need a terminal batch to travel on
      safeOnNext(scso, cancelled, emptyTerminalBatch(0L, facets));
      return;
    }

    long running = 0L;
    for (int i = 0; i < all.size(); i += batchSize) {
      if (cancelled.get())
        return;
      // The query has run, under the slot the call was admitted with, which is held until the first wait for the client: the rows
      // are all here, and handing them out is no work for the admission gate, so the slot given back for a wait is not taken again
      waitUntilReady(scso, cancelled, serverTimedOut, admission, false);
      // The wait may have just flagged a server timeout (or observed a client cancel); bail out before
      // building/emitting another batch against an aborted stream.
      if (cancelled.get())
        return;

      int end = Math.min(i + batchSize, all.size());
      QueryResult.Builder b = QueryResult.newBuilder().addAllColumnNames(columns);
      for (int j = i; j < end; j++)
        b.addRecords(all.get(j));

      running += end - i;
      final boolean last = end == all.size();
      b.setTotalRecordsInBatch(end - i).setRunningTotalEmitted(running).setIsLastBatch(last);
      safeOnNext(scso, cancelled, (last ? withFacets(b, facets) : b).build());
    }
  }

  private void safeOnNext(ServerCallStreamObserver<QueryResult> scso, AtomicBoolean cancelled, QueryResult payload) {
    // Check and send under the call's monitor, which the interruption terminal also takes: a producer cannot be
    // inside onNext while the handler closes the call (issue #8752)
    synchronized (scso) {
      if (cancelled.get())
        return;
      try {
        scso.onNext(payload);
      } catch (StatusRuntimeException e) {
        if (e.getStatus().getCode() == Status.Code.CANCELLED) {
          cancelled.set(true);
          return;
        }
        throw e;
      }
    }
  }

  /**
   * Sets {@code cancelled} when the client cancels the call. A server-streaming handler runs inside the call's half-close callback
   * and keeps it until the stream ends, and gRPC delivers the call's other callbacks, the cancel handler included, on the same
   * serialized executor: the handler set by {@code setOnCancelHandler} alone could only run once the stream was over. A stream the
   * client cancelled therefore went on waiting for the transport to become ready until arcadedb.server.grpcStreamWriteTimeoutMs
   * (60 s), holding its worker thread, its result set and its query admission slot, so that arcadedb.queryMaxConcurrent cancelled
   * streams made every remote query wait. The call's context is cancelled as the cancel arrives, on the server's own executor
   * and not on the call's serialized one (the gRPC server here has no executor of its own configured, so that is an unbounded
   * cached pool and the cancel never queues behind a busy worker), and a listener with a direct executor sees it at once, as
   * {@code GrpcAdmissionInterceptor} already does. The listener is not removed: the context is cancelled when the call ends,
   * which clears its listeners, and outside a call the current context is the root one, which takes none.
   */
  private static void onCancel(final ServerCallStreamObserver<?> call, final AtomicBoolean cancelled) {
    call.setOnCancelHandler(() -> cancelled.set(true));
    Context.current().addListener(context -> cancelled.set(true), Runnable::run);
  }

  /**
   * Waits for the client to be ready for the next message, giving the call's slot of the admission gate back for as long as it
   * waits: the slot covers the work of producing a batch, not the time the client takes to read it.
   *
   * @param producesMore true when the stream has more to compute once the client reads on: it takes a slot again before it does,
   *                     and stops, flagging {@code cancelled}, when none can be had: the call ends with the status of any other
   *                     refused request, whatever its transaction holds untouched; a statement terminated meanwhile fails as
   *                     terminated. False when only what is already in hand is left to send
   */
  private void waitUntilReady(final ServerCallStreamObserver<?> scso, final AtomicBoolean cancelled,
      final AtomicBoolean serverTimedOut, final CallAdmission admission, final boolean producesMore) {
    // A client that reads as fast as the stream writes is never waited for
    if (scso.isReady())
      return;

    admission.giveBack();

    // Both waits below end when the client cancels, and when the statement is terminated (issue #15259): this thread runs the
    // stream, so its entry is the one the statement was listed with
    final RunningQuery running = RunningQuery.current();
    final BooleanSupplier abandoned = running != null ? () -> cancelled.get() || running.isTerminated() : cancelled::get;

    // Honor transport readiness, but bound the wait: a slow or abandoned client must not pin this worker
    // thread (and the open ResultSet/transaction) indefinitely.
    final long timeoutMs = serverConfiguration().getValueAsLong(GlobalConfiguration.SERVER_GRPC_STREAM_WRITE_TIMEOUT_MS);
    if (!awaitTransportReady(scso::isReady, abandoned, timeoutMs)) {
      // Not ready: either the caller already cancelled, the statement was terminated, or we hit the deadline / were
      // interrupted. On the deadline mark the stream cancelled so the surrounding loop stops, rolls back, and releases the
      // ResultSet/transaction instead of busy-waiting forever, and flag it as a server-induced timeout so the
      // caller surfaces an explicit DEADLINE_EXCEEDED to the client rather than silently dropping the stream.
      if (cancelled.get())
        return;
      if (running != null && running.isTerminated()) {
        stopTerminatedStream(running, cancelled);
        return;
      }
      serverTimedOut.set(true);
      cancelled.set(true);
      LogManager.instance().log(this, Level.WARNING,
          "gRPC stream aborted: client transport not ready within %d ms (slow or abandoned consumer)", timeoutMs);
      return;
    }

    if (producesMore && !cancelled.get() && !admission.admitAgain(abandoned)) {
      if (running != null && running.isTerminated())
        stopTerminatedStream(running, cancelled);
      else
        cancelled.set(true);
    }
  }

  /**
   * Stops a stream whose statement was terminated while it waited. A terminate by the client of the call is its cancel, which
   * gRPC reports on the same Context a moment apart: the stream stops quietly as for a cancel, the client is gone. Any other
   * terminate fails the stream as it does when the engine notices it, so the client is told the statement was terminated.
   */
  private static void stopTerminatedStream(final RunningQuery running, final AtomicBoolean cancelled) {
    if (!GrpcAdmissionInterceptor.stoppedByItsClient(running))
      running.checkNotTerminated("the stream");
    cancelled.set(true);
  }

  /**
   * Waits for {@code ready} to report {@code true}, bounded by {@code timeoutMs}. Returns {@code true} only if
   * the transport became ready; returns {@code false} if {@code abandoned} reports {@code true} (the client cancelled, or the
   * statement was terminated), the deadline elapses, or the thread is interrupted. A non-positive {@code timeoutMs} means wait
   * indefinitely (legacy behavior).
   *
   * <p>Extracted from {@link #waitUntilReady} so the deadline can be unit-tested without a live gRPC transport.
   */
  static boolean awaitTransportReady(final BooleanSupplier ready, final BooleanSupplier abandoned, final long timeoutMs) {
    if (ready.getAsBoolean())
      return true;
    // Use a monotonic clock for the deadline: System.nanoTime() is immune to wall-clock adjustments (NTP/manual)
    // and the elapsed-since-start comparison avoids the overflow a large System.currentTimeMillis()+timeoutMs sum
    // could otherwise produce.
    final long startNanos = System.nanoTime();
    final long timeoutNanos = timeoutMs > 0 ? TimeUnit.MILLISECONDS.toNanos(timeoutMs) : Long.MAX_VALUE;
    while (!ready.getAsBoolean()) {
      if (abandoned.getAsBoolean())
        return false;
      if (timeoutMs > 0 && (System.nanoTime() - startNanos) >= timeoutNanos)
        return false;
      // avoid burning CPU:
      try {
        Thread.sleep(1);
      } catch (final InterruptedException ie) {
        Thread.currentThread().interrupt();
        return false;
      }
    }
    return true;
  }

  // --- 1) Unary bulk ---
  @Override
  public void bulkInsert(BulkInsertRequest req, StreamObserver<InsertSummary> resp) {
    final long started = System.currentTimeMillis();

    // Issue #6756 (2): guards every catch below against calling onError once onNext has already handed a
    // response to the observer - see the identical guard on executeCommand (#6192) / createRecord.
    boolean responded = false;

    ProtocolContext.set("grpc");
    try {
      final boolean hasTx = req.hasTransaction();
      final String incomingTxId = hasTx ? req.getTransaction().getTransactionId() : "";
      // Resolved outside the outer catch below so a StatusRuntimeException it throws (e.g.
      // PERMISSION_DENIED/UNAUTHENTICATED from authorizeTransactionAccess) reaches the client as-is
      // instead of being downgraded to Status.INTERNAL, mirroring createRecord/updateRecord/etc.
      final TransactionContext txCtx;
      try {
        txCtx = resolveAuthorizedTransaction(incomingTxId, req.getCredentials(), req.getDatabase(), req.getTransaction().getDatabase());
        // The options name a database too, the one a load outside a transaction opens
        if (txCtx != null)
          requireTransactionDatabase(txCtx, req.getOptions().getDatabase());
      } catch (final StatusRuntimeException e) {
        resp.onError(e);
        return;
      }

      if (isUnknownSuppliedTransaction(incomingTxId, txCtx)) {
        resp.onError(unknownTransactionStatus(incomingTxId).asException());
        return;
      }

      final InsertOptions opts = defaults(withDatabase(req.getOptions(), req.getDatabase()));

      if (txCtx != null) {
        // External transaction — run on the transaction's dedicated thread
        try {
          final InsertSummary summary = submitToActiveTransaction(txCtx, () -> {
            try (InsertContext ctx = new InsertContext(txCtx.db, opts, txCtx.user)) {
              final Counts totals = insertRows(ctx, req.getRowsList().iterator(), new Counts());
              ctx.flushCommit(true); // no-op in external tx mode
              return ctx.summary(totals, started);
            }
          }).get();
          resp.onNext(summary);
          responded = true;
          resp.onCompleted();
        } catch (final Exception e) {
          // GrpcErrorMapper unwraps a Future.get() ExecutionException the same way this used to by hand, both
          // classifies the failure (issue #7123) and passes an already-mapped StatusRuntimeException through
          // unchanged (e.g. FAILED_PRECONDITION from requireTransactionStillActive, or the bare
          // StatusRuntimeException submitToActiveTransaction throws synchronously when the executor was
          // already shut down - RejectedExecutionException case, issue #6709) instead of masking it as INTERNAL.
          if (!responded)
            resp.onError(mapError(e, "bulkInsert"));
        }
      } else {
        try (InsertContext ctx = new InsertContext(opts)) {
          final Counts totals = new Counts();
          try {
            insertRows(ctx, req.getRowsList().iterator(), totals);
            ctx.flushCommit(true);
          } catch (final QueryTerminatedException e) {
            throw e;
          } catch (final Exception e) {
            // Nothing committed yet: the call stored nothing, and the status says so. A failure after batches (PER_BATCH) or rows
            // (PER_ROW) were committed is answered as InsertStream answers it, with the counts of what stands: an error status
            // here told the client nothing about the rows already stored, which a retry of the whole request would insert again
            if (!ctx.committedAny)
              throw e;
            final long notApplied = req.getRowsCount() - totals.received;
            totals.received += notApplied;
            recordTransactionFailure(totals, ctx, notApplied, insertError(-1, commitErrorCode(e), e));
          }
          resp.onNext(ctx.summary(totals, started));
          responded = true;
          resp.onCompleted();
        }
      }
    } catch (Exception e) {
      if (!responded)
        resp.onError(mapError(e, "bulkInsert"));
    } finally {
      ProtocolContext.clear();
    }
  }

  // --- 2) Client-streaming; single summary at end ---
  @Override
  public StreamObserver<InsertChunk> insertStream(StreamObserver<InsertSummary> resp) {
    final ServerCallStreamObserver<InsertSummary> call = (ServerCallStreamObserver<InsertSummary>) resp;

    call.disableAutoInboundFlowControl();

    // gRPC StreamObserver is not thread-safe. Route every write/terminal call through a single
    // serialization point so a cancellation racing a terminal call cannot interleave terminal calls.
    final SynchronizedStreamObserver<InsertSummary> out = new SynchronizedStreamObserver<>(resp);

    final long startedAt = System.currentTimeMillis();

    final AtomicBoolean cancelled = new AtomicBoolean(false);
    final AtomicReference<InsertContext> ctxRef = new AtomicReference<>();

    // Issue #6607: the external TransactionContext resolved on the first chunk, cached so every later
    // chunk can dispatch its insertRows() call onto the transaction's dedicated executor thread. Null
    // when there is no external transaction (ctx.externalTransaction == false).
    final AtomicReference<TransactionContext> extTxCtxRef = new AtomicReference<>();

    // Issue #4806: set when a chunk fails at the transaction level (e.g. a mid-stream commit that
    // rolled the transaction back). Once set, no further rows are inserted: the stream just drains
    // the remaining inbound chunks and delivers the summary in onCompleted.
    final AtomicBoolean streamFailed = new AtomicBoolean(false);

    final Counts totals = new Counts();

    // cache the first-chunk effective options to validate consistency
    final AtomicReference<InsertOptions> firstOptsRef = new AtomicReference<>();

    // Issue #9875: listed by "list queries" from the first chunk to the end of the stream, and stopped by "terminate query"
    final StreamingLoadEntry entry = new StreamingLoadEntry(runningQueries(), "InsertStream");

    // The slot of the transaction the stream holds, from its first chunk to the end of that transaction. Null for a stream that
    // holds none: one in a client transaction, which has its own, and one under NONE
    final AtomicReference<StreamTransactionSlot> slotRef = new AtomicReference<>();
    final Runnable releaseSlot = () -> {
      final StreamTransactionSlot slot = slotRef.get();
      if (slot != null)
        slot.release();
    };
    // Ends a stream whose client sent nothing for the idle window, only between two chunks: a running chunk holds the entry
    final BooleanSupplier endIfIdle = () -> {
      final boolean[] ended = { false };
      entry.runIfIdle(() -> {
        final StreamTransactionSlot slot = slotRef.get();
        // Asked again now that no chunk can run. A terminated load is ended by its own path
        if (slot == null || !slot.isIdle() || entry.isTerminated() || !cancelled.compareAndSet(false, true))
          return;
        final InsertContext ctx = ctxRef.getAndSet(null);
        if (ctx != null)
          ctx.closeQuietly();
        slot.release();
        out.onError(idleStreamStatus("insertStream").asRuntimeException());
        entry.close();
        ended[0] = true;
      });
      return ended[0];
    };

    // Ends a terminated load, on a thread of the call's own: what the mode can still retract is retracted, the client is
    // told, and the entry goes. Once: whatever runs it next finds no context left
    final Runnable endTerminated = () -> {
      final InsertContext ctx = ctxRef.getAndSet(null);
      if (ctx != null)
        retractTerminatedInsert(ctx, extTxCtxRef.get(), entry);
      releaseSlot.run();
      out.onError(mapError(entry.terminated(terminatedInsertOutcome(firstOptsRef.get(), extTxCtxRef.get() != null)), "insertStream"));
      entry.close();
    };

    call.setOnCancelHandler(() -> {
      cancelled.set(true);
      out.markTerminated();
    });
    // A load terminated between two chunks was closed by the termination listener: this is where it is cleaned up. The
    // close callback is serialized with onNext/onCompleted like every listener callback of the call, and the rollback
    // re-binds the stream's parked transaction on whichever thread runs it (InsertContext.close())
    setOnCloseHandler(call, () -> {
      if (entry.isTerminated())
        endTerminated.run();
      entry.close();
      releaseSlot.run();
    });

    // Pull the very first inbound message
    call.request(1);

    return new StreamObserver<>() {

      @Override
      public void onNext(InsertChunk c) {

        if (cancelled.get()) {
          return;
        }

        // A chunk that arrived after the load was terminated: nothing more is written
        if (entry.isTerminated()) {
          endTerminated.run();
          return;
        }

        // Issue #4806: a previous chunk failed at the transaction level and rolled the transaction
        // back. Do not insert further rows into the broken transaction; just keep draining the
        // remaining inbound chunks so the stream still reaches onCompleted and delivers the summary.
        if (streamFailed.get()) {
          // The rows of the chunks that arrive after the failure are received and not applied: counted so, as the rows of the failing
          // chunk the stream never reached are, or the summary reports fewer rows than the client sent
          totals.received += c.getRowsCount();
          totals.failed += c.getRowsCount();
          if (!cancelled.get())
            call.request(1);
          return;
        }

        // Bound for the chunk: the rows' checks and the commits it attempts - on this thread or on the client
        // transaction's - obey a termination, and the termination listener leaves a running chunk alone
        final StreamingLoadEntry.Bound bound = entry.enter();
        // Filled row by row, so a chunk that fails part way still tells what its rows did before the failure (issue #12130)
        final Counts chunk = new Counts();
        final StreamTransactionSlot openSlot = slotRef.get();
        if (openSlot != null)
          openSlot.enter();
        try {
          // Terminated between the check above and the lock: the finally below ends the load. Ended as idle meanwhile: the
          // client was told already
          if (entry.isTerminated() || cancelled.get())
            return;

          InsertContext ctx = ctxRef.get();

          if (ctx == null) {

            // -------- First chunk: derive effective options and build context --------

            // Options may be provided on the first chunk; otherwise use server defaults
            InsertOptions sent = c.hasOptions() ? c.getOptions() : InsertOptions.getDefaultInstance();

            // Issue #6597: InsertChunk.database is documented as REQUIRED on the first chunk,
            // mirroring graphBatchLoad's chunk.getDatabase(). Honour it here, keeping
            // InsertOptions.database as a fallback for callers that set it there instead: the one rule
            // bulkInsert and insertBidirectional follow too (issue #14284).
            final InsertOptions effective = defaults(withDatabase(sent, c.getDatabase()));

            // Issue #6607: honour TransactionContext on the first chunk
            final boolean hasTx = c.hasTransaction();
            final String incomingTxId = hasTx ? c.getTransaction().getTransactionId() : "";
            // Issue #6795: resolved outside the per-chunk catch below, mirroring bulkInsert/insertBidirectional,
            // so a StatusRuntimeException (e.g. PERMISSION_DENIED from authorizeTransactionAccess) reaches the
            // client as-is instead of being folded by that catch into a transaction-level error entry inside an
            // otherwise "successful" InsertSummary.
            final TransactionContext txCtx;
            try {
              txCtx = resolveAuthorizedTransaction(incomingTxId, c.getCredentials(), c.getDatabase(), c.getTransaction().getDatabase());
              // The options as the client sent them: "effective" already carries the chunk's database over theirs
              if (txCtx != null)
                requireTransactionDatabase(txCtx, sent.getDatabase());
            } catch (final StatusRuntimeException sre) {
              cancelled.set(true);
              out.onError(sre);
              return;
            }

            if (isUnknownSuppliedTransaction(incomingTxId, txCtx)) {
              streamFailed.set(true);
              totals.received += c.getRowsCount();
              totals.err(-1, "UNKNOWN_TRANSACTION", "Unknown or expired transaction id: " + incomingTxId, "");
              // No row of the refused chunk is applied: the error is the failure of the first, the others are counted here, so
              // the summary balances as it does for the chunks drained after it (issue #14288)
              totals.failed += Math.max(c.getRowsCount() - 1, 0);
              if (!cancelled.get())
                call.request(1);
              return;
            }

            // Create and cache context
            if (txCtx != null) {
              // External transaction — build InsertContext with the transaction's database.
              // The InsertContext skips begin/commit/rollback; the external TransactionContext
              // manages the lifecycle on its dedicated executor thread.
              ctx = new InsertContext(txCtx.db, effective, txCtx.user);
            } else {
              // The transaction the stream is about to begin counts against the caps like a client transaction
              if (holdsOwnTransaction(effective)) {
                final StreamTransactionSlot slot = reserveStreamTransactionSlot("insertStream()",
                    resolvedUsername(c.hasCredentials() ? c.getCredentials() : effective.getCredentials()), endIfIdle);
                if (slot == null) {
                  cancelled.set(true);
                  out.onError(tooManyTransactionsStatus().asRuntimeException());
                  return;
                }
                slotRef.set(slot);
              }
              ctx = new InsertContext(effective); // begins tx if PER_STREAM / PER_BATCH per your logic
            }

            extTxCtxRef.set(txCtx);
            ctxRef.set(ctx);

            firstOptsRef.set(effective);

            // Once the database has authenticated the caller: the entry names who runs the load, and where
            final InsertOptions listed = effective;
            entry.open(ctx.db.getName(), resolvedUsername(c.hasCredentials() ? c.getCredentials() : effective.getCredentials()),
                txCtx != null ? txCtx.txId : null, () -> insertLoadText("InsertStream", listed, null),
                () -> entry.runIfIdle(() -> {
                  // Between two chunks: the call is closed now, and the close handler retracts on the call's thread, as
                  // soon as the transport reports the call closed - it does not wait for the client. Until then the
                  // stream's transaction stays open, holding what it wrote; a commit the client sends meanwhile on its
                  // own transaction is refused from here on
                  final TransactionContext ext = extTxCtxRef.get();
                  if (ext != null)
                    ext.terminated = true;
                  out.onError(mapError(entry.terminated(terminatedInsertOutcome(listed, ext != null)), "insertStream"));
                }));

            LogManager.instance().log(this, Level.FINE, "insertStream: initialized context with options:\n%s",
                effective);
          } else {

            // The user of the stream as it stands now: the chunk is written with what that user holds, and one dropped or
            // given other credentials since the stream began ends the call (see the catch below)
            ctx.refreshUser();

            // Issue #4644: a later chunk may be dispatched on a different pool thread than the one
            // that began the transaction; re-bind the transaction to this thread before inserting.
            ctx.bindToCurrentThread();

            // Issue #6755: resolveAuthorizedTransaction() (via lookupActiveTransaction()) touches the
            // external transaction only on the first chunk. A stream whose active duration between
            // chunks exceeds txMaxIdleMs was reaped mid-stream even though the client was still
            // sending. Touch it on every subsequent chunk too, matching every other transaction-scoped
            // RPC (each of which calls resolveAuthorizedTransaction/touch() per call).
            final TransactionContext extTxCtx = extTxCtxRef.get();
            if (extTxCtx != null)
              extTxCtx.touch();

            // -------- Subsequent chunks: optionally validate option consistency --------
            if (c.hasOptions()) {
              InsertOptions prev = firstOptsRef.get();
              InsertOptions cur = defaults(c.getOptions());
              // Minimal consistency check (customize as you wish)
              if (!sameInsertContract(prev, cur)) {
                // contract changed mid-stream -> fail fast
                throw new IllegalArgumentException("insertStream: options changed after first chunk");
              }
            }
          }

          // -------- Insert rows for this chunk --------
          final InsertContext runCtx = ctxRef.get();
          if (runCtx.externalTransaction) {
            // Issue #6607: dispatch onto the external transaction's dedicated executor thread, the
            // same way every other transaction-scoped RPC (bulkInsert, createRecord, executeCommand,
            // ...) does. ArcadeDB transactions are bound to the calling thread via the DatabaseContext
            // ThreadLocal, so inserting on whichever pool thread onNext happens to run on left the
            // external transaction not actually active there.
            try {
              submitToActiveTransaction(extTxCtxRef.get(), () -> insertRows(runCtx, c.getRowsList().iterator(), chunk)).get();
            } catch (final ExecutionException ee) {
              final Throwable cause = ee.getCause();
              throw cause instanceof Exception ex ? ex : ee;
            }
          } else
            insertRows(runCtx, c.getRowsList().iterator(), chunk);
          totals.add(chunk);
        } catch (Exception e) {
          // The user of the stream can no longer act - found before the chunk, or by the thread of the client transaction it
          // writes into: not a failure of the chunk to report in the summary, but the end of the call, with what the stream
          // holds open rolled back and the client transaction it wrote into
          if (e instanceof GrpcCallUser.NoLongerValid invalid) {
            cancelled.set(true);
            final InsertContext ended = ctxRef.getAndSet(null);
            if (ended != null)
              ended.closeQuietly();
            releaseSlot.run();
            endTransactionOfInvalidUserFrom(extTxCtxRef.get());
            out.onError(invalid);
            entry.close();
            return;
          }
          // Terminated (issue #9875): not a failure of the chunk to report in the summary, but the end of the load,
          // which the finally below carries out
          if (entry.isTerminated())
            return;
          // Issue #4806: per-row errors are handled row-by-row inside insertRows, so an exception
          // reaching here is a transaction-level failure (typically a mid-stream PER_BATCH/PER_ROW
          // commit that has already rolled the transaction back, or a structural error such as an
          // "options changed mid-stream" rejection in any mode). Record it once at the transaction
          // level (rowIndex -1) instead of mis-attributing it to a single row, and mark the stream
          // failed so subsequent chunks are not inserted into the broken transaction. onCompleted
          // delivers the summary. This is deliberately all-or-nothing for the open transaction:
          // the open batch under PER_BATCH, the whole stream under PER_STREAM / PER_REQUEST. A
          // structural failure is not a recoverable per-row error, so the deferred commit is skipped
          // rather than persisting a partial stream the client did not intend.
          streamFailed.set(true);
          // A structural failure (e.g. "options changed mid-stream") leaves the transaction still
          // active and bound to this pooled gRPC thread. Roll it back here (on the failing thread,
          // where it is bound) so its locks are released immediately and it is not leaked into a later
          // request that reuses the thread.
          final InsertContext failedCtx = ctxRef.get();
          if (failedCtx != null)
            failedCtx.abortTransaction();
          // Whether the chunk failed in the transaction or before one was begun, the stream holds none from here on
          releaseSlot.run();
          // Issue #12130: what the chunk's rows did before the failure stands - under PER_ROW, and under
          // PER_BATCH with batches smaller than the chunk, rows of this chunk were committed before it - and
          // the rows the client sent but the stream never reached are counted as received too, so the
          // summary cannot report failed > received.
          totals.add(chunk);
          totals.received += c.getRowsCount() - chunk.received;
          if (failedCtx != null)
            // The rows of the failed transaction, from this chunk and from earlier ones alike, are gone
            recordTransactionFailure(totals, failedCtx, c.getRowsCount() - chunk.received, insertError(-1, commitErrorCode(e), e));
          else {
            // No context: the first chunk could not be opened, so none of its rows is applied. The error is the failure of
            // the first, the others are counted here (issue #14288)
            totals.err(insertError(-1, commitErrorCode(e), e));
            totals.failed += Math.max(c.getRowsCount() - chunk.received - 1, 0);
          }
        } finally {
          final StreamTransactionSlot slot = slotRef.get();
          if (slot != null)
            slot.exit();
          bound.close();
          if (entry.isTerminated())
            // Seen by the chunk, or requested while it ran: the load ends here, on the thread its transaction is bound to
            endTerminated.run();
          else {
            // Issue #5041 (TX-4): detach the transaction from this (shared) pool thread before
            // returning, so it is not left parked in the thread-local DatabaseContext between
            // callbacks where an unrelated request reusing the thread would roll it back. onNext /
            // onCompleted re-bind it via bindToCurrentThread().
            final InsertContext parkedCtx = ctxRef.get();
            if (parkedCtx != null)
              parkedCtx.unbindFromCurrentThread();
            if (!cancelled.get())
              call.request(1);
          }
        }
      }

      @Override
      public void onError(Throwable t) {
        out.markTerminated();
        if (entry.isTerminated())
          endTerminated.run();
        else {
          // Taken, not read: the idle reaper may be ending the stream at the same moment
          final InsertContext ctx = ctxRef.getAndSet(null);
          if (ctx != null)
            ctx.closeQuietly();
        }
        releaseSlot.run();
        entry.close();
      }

      @Override
      public void onCompleted() {

        final StreamingLoadEntry.Bound bound = entry.enter();
        try {
          // Terminated: nothing is committed, the finally below ends the load
          if (entry.isTerminated())
            return;

          InsertContext ctx = ctxRef.get();

          if (ctx == null) {
            // Client closed without sending a first chunk, or the first chunk failed before a context
            // could be built (Issue #4806). Deliver whatever was recorded: zeros when truly empty, or
            // the recorded error when first-chunk setup failed. Route through the thread-safe observer
            // (Issue #4801).
            out.onNext(InsertSummary.newBuilder()
                .setReceived(totals.received).setInserted(totals.inserted).setUpdated(totals.updated)
                .setIgnored(totals.ignored).setFailed(totals.failed).addAllErrors(totals.errors)
                .setExecutionTimeMs(System.currentTimeMillis() - startedAt).build());

            out.onCompleted();
            return;
          }

          // A user dropped or given other credentials since the last chunk commits nothing: the call ends with the refusal
          // (the finally below rolls back what the stream holds open) and the client transaction it wrote into goes with it.
          // Asked after a failed chunk too: such a stream commits nothing, but its client transaction is still open
          try {
            ctx.refreshUser();
          } catch (final GrpcCallUser.NoLongerValid invalid) {
            endTransactionOfInvalidUserFrom(extTxCtxRef.get());
            throw invalid;
          }

          // Issue #4198: PER_STREAM / PER_REQUEST defer the commit to here. A commit-time constraint
          // violation (e.g. DuplicatedKeyException) used to bubble up to the outer catch and become
          // Status.INTERNAL, leaving the client without an InsertSummary. Instead, surface those as
          // structured errors in totals.errors and still deliver the summary.
          //
          // Issue #4806: when a chunk already failed at the transaction level mid-stream the
          // transaction was rolled back, so there is nothing left to commit - attempting the deferred
          // commit would just re-raise "Transaction not begun". Skip it and deliver the summary as-is.
          if (!streamFailed.get()) {
            try {
              // Issue #4644: onCompleted may run on a different pool thread than the onNext that began
              // the transaction; re-bind it to this thread so the deferred commit finds it.
              ctx.bindToCurrentThread();
              ctx.flushCommit(true); // commit if not validate-only
            } catch (Exception commitEx) {
              // A commit refused because the load was terminated is the end of the load, not a commit failure to report
              if (entry.isTerminated())
                return;
              recordTransactionFailure(totals, ctx, 0, insertError(-1, commitErrorCode(commitEx), commitEx));
            }
          }
          // Issue #4806: when streamFailed is set the onNext catch already aborted the transaction on
          // the thread it was bound to and cleared the handle, so there is nothing to clean up here.
          // Deliberately do NOT call abortTransaction()/rollback() on this (possibly different, pooled)
          // thread: it could roll back an unrelated transaction that another request left bound to it.

          // The transaction is over before the client is told: with its answer in hand the client can begin the next one. A
          // failed commit may have left it open, and a context without one has nothing to close
          ctx.closeQuietly();
          releaseSlot.run();

          if (!cancelled.get()) {
            out.onNext(ctx.summary(totals, startedAt));
            out.onCompleted();
          }
        } catch (Exception e) {
          if (!entry.isTerminated())
            out.onError(mapError(e, "insertStream"));
        } finally {
          bound.close();
          // A commit that succeeded before the termination was seen stands, and the client has its summary already
          if (entry.isTerminated())
            endTerminated.run();
          InsertContext ctx = ctxRef.get();
          if (ctx != null)
            ctx.closeQuietly();
          releaseSlot.run();
          // LAST: THE ENTRY LEAVING THE LIST IS THE PROOF THE WORK IS OVER
          entry.close();
        }
      }
    };
  }

  /**
   * Runs {@code handler} once the server closed the call and the client saw it (issue #9875). gRPC's own observer always
   * supports it; an observer that does not - a test double built on the abstract class - leaves the stream to its other
   * ends, onCompleted and onError, which close the running-query entry as well.
   */
  private static void setOnCloseHandler(final ServerCallStreamObserver<?> call, final Runnable handler) {
    try {
      call.setOnCloseHandler(handler);
    } catch (final UnsupportedOperationException e) {
      LogManager.instance().log(ArcadeDbGrpcService.class, Level.FINE, "Call observer %s takes no close handler", call.getClass());
    }
  }

  /** The server's running statements, or {@code null} when this service runs without a server (embedded tests). */
  private RunningQueryRegistry runningQueries() {
    return arcadeServer != null ? arcadeServer.getRunningQueries() : null;
  }

  /** What the listing shows for a streamed insert (issue #9875): the RPC, the target type and the transaction mode. */
  private static String insertLoadText(final String rpc, final InsertOptions options, final String sessionId) {
    return rpc + (sessionId != null ? " session " + sessionId : "") + " into " + options.getTargetClass() + " ("
        + (options.getValidateOnly() ? "validate only" : options.getTransactionMode().name().toLowerCase(Locale.ENGLISH)) + ")";
  }

  /**
   * What the client of a terminated streamed insert is told became of what it sent (issue #9875), mode by mode - see
   * {@link #retractTerminatedInsert}.
   */
  private static String terminatedInsertOutcome(final InsertOptions options, final boolean externalTransaction) {
    if (externalTransaction)
      return "the client transaction it wrote into was rolled back and ended";
    if (options == null || options.getValidateOnly())
      return "nothing was written";
    return switch (options.getTransactionMode()) {
      case PER_ROW -> "the rows committed before the termination stand, the rest were not applied";
      case PER_BATCH -> "the batches committed before the termination stand, the open batch was rolled back";
      default -> "its transaction was rolled back, nothing it sent was committed";
    };
  }

  /**
   * Retracts what a terminated streamed insert can still retract (issue #9875), on a thread of the stream's own: the
   * transaction it holds is rolled back - the whole load under {@code PER_STREAM} and {@code PER_REQUEST}, the open batch
   * under {@code PER_BATCH}, nothing under {@code PER_ROW}, whose rows commit one by one - and a client transaction it
   * wrote into is ended, as a terminated statement's is (issue #9689), so a later commit cannot publish half a load.
   */
  private void retractTerminatedInsert(final InsertContext ctx, final TransactionContext extTxCtx,
      final StreamingLoadEntry entry) {
    if (ctx.externalTransaction) {
      endTransactionOfTerminatedLoad(extTxCtx, entry.get());
      return;
    }
    final TransactionMode mode = ctx.opts.getTransactionMode();
    final boolean wholeLoadRolledBack = ctx.tx != null && !ctx.opts.getValidateOnly()//
        && (mode == TransactionMode.PER_STREAM || mode == TransactionMode.PER_REQUEST);
    ctx.closeQuietly();
    if (wholeLoadRolledBack)
      entry.setRolledBack();
  }

  /**
   * Ends the client transaction a terminated load wrote into, on the transaction's own thread, unless a statement of the
   * load already ended it there ({@link #submitToActiveTransaction}) or the client did.
   */
  private void endTransactionOfTerminatedLoad(final TransactionContext txCtx, final RunningQuery runningQuery) {
    if (txCtx == null || runningQuery == null || activeTransactions.get(txCtx.txId) != txCtx)
      return;
    try {
      txCtx.executor.submit(() -> endTerminatedTransaction(txCtx, runningQuery)).get();
    } catch (final RejectedExecutionException | ExecutionException e) {
      LogManager.instance().log(this, Level.WARNING, "Cannot end the transaction of a terminated load txId=%s", e, txCtx.txId);
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }

  /**
   * Counts a transaction-level failure of a streamed insert into {@code counts}, which the client receives as a structured
   * {@link InsertError} instead of a stream-level {@code Status.INTERNAL} (issue #4198). The rows the context held in its
   * open transaction went with the failed commit or with the rollback after it, so they move from inserted/updated to
   * failed; the rows committed before - earlier batches under {@code PER_BATCH}, earlier rows under {@code PER_ROW} -
   * stand (issue #12130). So do the {@code notApplied} rows the failure kept the stream from reaching. A context that holds
   * no transaction of its own has no open rows (see {@code InsertContext.ownsTransaction}): a client transaction is not the
   * stream's to lose, and under {@code NONE} the rows are stored as they come, so their counts stay as they were.
   * <p>
   * {@code counts} is either the running totals or one chunk's acknowledgement. In an acknowledgement the open rows of
   * earlier chunks were acknowledged as inserted with those chunks, so they are counted as failed here without being taken
   * off this chunk's inserted, which only loses the open rows that are its own: the open rows are always the latest ones.
   */
  private static void recordTransactionFailure(final Counts counts, final InsertContext ctx, final long notApplied,
      final InsertError error) {
    final long lostInserted = ctx.openInserted;
    final long lostUpdated = ctx.openUpdated;
    counts.inserted -= Math.min(lostInserted, counts.inserted);
    counts.updated -= Math.min(lostUpdated, counts.updated);
    final long failed = lostInserted + lostUpdated + notApplied;
    // An error that cost no row is still one failure
    counts.failed += failed == 0 ? 1 : failed;
    counts.addError(error);
  }

  /**
   * Classifies a transaction-level exception into the structured {@link InsertError} code:
   * {@code CONFLICT} for a {@link DuplicatedKeyException}, {@code CONTRACT_VIOLATION} for a stream
   * contract rejection ({@link IllegalArgumentException}, e.g. "options changed mid-stream", which is
   * not a commit failure at all), {@code NOT_LEADER} for a refusal by a follower that names the leader (issue #9930;
   * {@link #insertError} puts the address beside it), and {@code COMMIT_FAILED} otherwise. Shared by the mid-stream onNext
   * failure path (Issue #4806) and the deferred whole-stream commit path (Issue #4198) so the two stay
   * in sync.
   * <p>
   * The duplicated key is found along the cause chain, like the leader refusal, because a commit failure reaches here
   * as the engine wrapped it (issue #10158). The contract rejection is not: it is the stream's OWN refusal, raised as
   * itself, and an {@link IllegalArgumentException} buried under a commit failure is that commit failing.
   */
  // @VisibleForTesting
  static String commitErrorCode(final Exception e) {
    if (CauseChain.contains(e, DuplicatedKeyException.class))
      return "CONFLICT";
    if (ServerIsNotTheLeaderException.redirectIn(e) != null)
      return "NOT_LEADER";
    if (e instanceof IllegalArgumentException)
      return "CONTRACT_VIOLATION";
    return "COMMIT_FAILED";
  }

  /**
   * Builds the {@link InsertError} for a failure that is not a duplicated key: {@code code} unless {@code e} is a
   * refusal by a node that is not the leader and names the one that is, which is {@code NOT_LEADER} with the leader in
   * {@code leader_address} - a client is to send the load there rather than report a broken server (issue #9930, the
   * gRPC counterpart of #9868). A field of its own rather than a sentence in the message: the message is concealed in
   * production mode, and {@code getMessage()} never carried the address anyway. The address is the one the gRPC
   * trailers already hand out for the same refusal, so it reveals nothing those do not.
   * <p>
   * {@code code} is used only when {@code e} names no leader: a refusal that does always answers {@code NOT_LEADER},
   * whatever the caller passed ({@link #commitErrorCode} already returns it for the commit paths, the row and bidi chunk
   * paths pass {@code DB_ERROR}). {@code redirectIn} returns only a refusal whose address is neither null nor blank.
   */
  private InsertError insertError(final long rowIndex, final String code, final Throwable e) {
    final InsertError.Builder error = InsertError.newBuilder().setRowIndex(rowIndex).setMessage(insertErrorMessage(e)).setField("");
    final ServerIsNotTheLeaderException refusal = ServerIsNotTheLeaderException.redirectIn(e);
    if (refusal == null)
      return error.setCode(code).build();
    return error.setCode("NOT_LEADER").setLeaderAddress(refusal.getLeaderAddress()).build();
  }

  /**
   * The free-form text of an {@code InsertError} - the per-row and per-chunk failure channel that
   * {@code insertStream} and {@code insertBidirectional} report through - concealed and logged in production mode.
   * <p>
   * This channel is a protobuf MESSAGE FIELD rather than a gRPC {@code Status}, so none of the concealment applied
   * to the status paths reached it: a {@link DuplicatedKeyException} here still carried the index name and the
   * offending key VALUE, and a {@code DB_ERROR} wrapping an {@code IOException} still carried a file path, on the
   * two RPCs that use it (PR #7755 review). It is the same defect class #7472 is about, on the one channel the
   * audit did not cover.
   * <p>
   * The {@code code} beside it - {@code CONFLICT}, {@code DB_ERROR} - is NOT concealed, and that is the same split
   * as everywhere else: a bounded, structured value a client branches on survives, the free text does not.
   */
  private String insertErrorMessage(final Throwable e) {
    if (!concealErrors())
      return e.getMessage() != null ? e.getMessage() : e.getClass().getSimpleName();

    GrpcErrorMapper.logConcealed(this, "insert", e);
    return GrpcErrorMapper.CONCEALED_DESCRIPTION;
  }

  // --- 3) Client-streaming graph batch load ---

  /**
   * How a bulk-streaming RPC in this service reports a stream that failed with work already committed
   * (issue #6083 item 5). Two RPCs here answered the same question differently with no stated rule, so a third
   * had two precedents and no way to choose; this is that rule.
   * <p>
   * <b>A failed stream terminates with {@code onError}. Counters of what is already durable ride the trailers,
   * not a terminal message.</b> That is what {@link #graphBatchLoad} does, via
   * {@code GraphBatchProtocol.RESULT_TRAILER}. A failure IS a failure at the transport level: the caller keeps
   * its status code and whatever generic error handling it already has, and a stream that committed half a load
   * does not complete "successfully". Carrying the counters in the trailers is what keeps that from costing the
   * caller the information it needs to reconcile.
   * <p>
   * {@link #insertStream} predates the rule and does the opposite - it reports through a terminal
   * {@code InsertSummary} on the normal {@code onNext}/{@code onCompleted} path. It is left as it is because its
   * summary is a per-chunk outcome report that a caller consumes on the success path too, so the failure case is
   * not a separate channel there; changing it would break every existing caller for no gain. It is the exception,
   * not a second precedent.
   * <p>
   * A NEW bulk-streaming RPC follows {@code graphBatchLoad}.
   */
  @Override
  public StreamObserver<GraphBatchChunk> graphBatchLoad(final StreamObserver<GraphBatchResult> resp) {
    final ServerCallStreamObserver<GraphBatchResult> call = (ServerCallStreamObserver<GraphBatchResult>) resp;
    call.disableAutoInboundFlowControl();

    // gRPC StreamObserver is not thread-safe. Route every write/terminal call through a single
    // serialization point so a cancellation racing a terminal call cannot interleave terminal calls.
    final SynchronizedStreamObserver<GraphBatchResult> out = new SynchronizedStreamObserver<>(resp);

    final long startedAt = System.currentTimeMillis();
    // Resolved once, up front: the error paths below run on the stream's own threads and must answer the same way
    // for every chunk of one load (issue #7472).
    final boolean conceal = concealErrors();
    final AtomicBoolean cancelled = new AtomicBoolean(false);
    // errorSent gates the onCompleted flush and the call.request(1) flow-control pull; the
    // SynchronizedStreamObserver above independently guarantees terminal-call safety.
    final boolean[] errorSent = { false };
    final AtomicReference<GraphBatch> batchRef = new AtomicReference<>();
    final AtomicReference<Database> dbRef = new AtomicReference<>();
    // The user the first chunk authenticated, applied again by every later callback, which may run on another thread.
    // Like the rest of the state of the stream it needs no guard: gRPC never runs two callbacks of one call at once
    final String[] principal = { null };
    final Map<String, RID> tempIdMap = new HashMap<>();

    // Vertex accumulation state
    final ArrayList<Object[]> vertexPropsBatch = new ArrayList<>();
    final ArrayList<String> vertexTempIds = new ArrayList<>();
    // The temp_ids of the buffered vertices. Those of the flushed ones are in tempIdMap, so between the two a temp_id that was
    // already declared is known (issue #14527) without a second structure that grows with the whole load: this one is emptied
    // at every flush, so it never outgrows the vertex buffer
    final Set<String> bufferedTempIds = new HashSet<>();
    final String[] currentType = { null };
    final long[] counts = new long[2]; // [0]=vertices, [1]=edges
    // The approximate heap of what is buffered and not flushed yet, see GRAPH_BATCH_MAX_BUFFER_BYTES
    final long[] bufferedBytes = new long[2]; // [0]=vertices, [1]=properties of the edges
    // The temp_ids of the flushed vertices are kept until the end of the load: charged to the budget the buffers of the queries
    // share, and given back with the entry of the load, on every path that ends it. Null when the budget is disabled
    final QueryHeapTracker tempIdHeap = QueryHeapBudget.isEnabled() ? new QueryHeapTracker() : null;
    final boolean[] inEdgePhase = { false };
    // Resolved from the first chunk's options, then fixed for the whole stream.
    final int[] vertexBatchSize = { GRAPH_BATCH_VERTEX_BUFFER };
    final Boolean[] returnIdMapping = { null };
    // The user the first chunk authenticated, resolved again by every later chunk and by the end of the call
    final GrpcCallUser[] streamUser = { null };

    // Issue #9875: listed by "list queries" from the first chunk to the end of the stream, and stopped by "terminate query"
    final StreamingLoadEntry entry = new StreamingLoadEntry(runningQueries(), "GraphBatchLoad");
    // The load is over: idempotent, as every callback that may be the last one of the call runs it
    final Runnable endOfLoad = () -> {
      if (tempIdHeap != null)
        tempIdHeap.close();
      entry.close();
    };
    // Ends a terminated load: the batch is dropped like after any other failure - what it flushed stays committed and is
    // finished into whole edges by abandon() (issue #13163), the trailers say how much - and the entry goes. Idempotent:
    // whatever runs it next finds no batch left, and the synchronized observer drops a second terminal call. Runs on a
    // thread of the call's own (a chunk, the half-close, the close, cancel or error callback), never under a running
    // chunk's binding, so the commits of abandon() are not refused as part of the terminated statement
    final Runnable endTerminated = () -> {
      errorSent[0] = true;
      final GraphBatch abandoned = batchRef.getAndSet(null);
      try {
        abandonAsStreamUser(abandoned, dbRef.get(), principal[0], streamUser[0]);
        out.onError(terminatedLoadError(entry, abandoned, counts, tempIdMap, startedAt, conceal));
      } finally {
        endOfLoad.run();
      }
    };

    // A load terminated between two chunks only had its call closed by the terminating thread (see entry.open below): the
    // batch is dropped by whichever callback of the call comes next, and the close handler is only one of them. The status
    // of a call the client has already half-closed may never reach it, and then the transport reports a cancellation
    // and no close; a batch left behind there would keep the database's single-batch slot and its relaxed settings until
    // the restart (the #5666 class of leak)
    call.setOnCancelHandler(() -> {
      cancelled.set(true);
      out.markTerminated();
      if (entry.isTerminated())
        endTerminated.run();
    });
    setOnCloseHandler(call, () -> {
      if (entry.isTerminated())
        endTerminated.run();
      endOfLoad.run();
    });
    call.request(1);

    return new StreamObserver<>() {

      @Override
      public void onNext(final GraphBatchChunk chunk) {
        if (cancelled.get())
          return;
        // A chunk that arrived after the load was terminated: nothing more is written
        if (entry.isTerminated()) {
          endTerminated.run();
          return;
        }
        // Bound for the chunk: the commits of the flushes it triggers obey a termination, and the termination listener
        // leaves a running chunk alone
        final StreamingLoadEntry.Bound bound = entry.enter();
        Exception failure = null;
        PrincipalScope principalScope = null;
        try {
          // Terminated between the check above and the lock: the finally below ends the load
          if (entry.isTerminated())
            return;
          GraphBatch batch = batchRef.get();
          if (batch == null) {
            // First chunk: initialize
            if (chunk.getDatabase().isEmpty())
              throw new IllegalArgumentException("First chunk must contain the database name");

            // Authenticate first, exactly as every other RPC on this service does. The leadership check below
            // answers with the cluster's topology, which is not something to hand to a caller that has not
            // shown it may talk to this database at all.
            final Database db = getDatabase(chunk.getDatabase(), chunk.getCredentials());
            principal[0] = resolvedUsername(chunk.getCredentials());

            // On a follower of a replicated database the load must not run here: the bulk path mutates shared
            // state (schema dictionary, type metadata) that only the leader can serialize, and running it on a
            // follower hits the race in Dictionary.getIdByName as the local state-machine apply runs
            // concurrently with this thread (issue #4122). The HTTP endpoint relays the payload to the leader;
            // this stream does not, because relaying a bulk load through a follower would double the traffic of
            // the transport chosen to avoid exactly that. It is refused before a single record is written, and
            // names an address the caller can dial, so redirecting costs it neither a partial load to reconcile
            // nor knowledge of the deployment's port-mapping convention.
            final HAServerPlugin ha = ha();
            if (ha != null && !ha.isLeader()) {
              errorSent[0] = true;
              out.onError(notTheLeader("graphBatchLoad", "a graph batch load must run on the leader"));
              return;
            }

            // Before the batch is opened: the database runs one at a time
            SecurityHelper.checkCreateOnAnyGraphType(db);

            dbRef.set(db);
            final GraphBatchOptions options = chunk.hasOptions() ? chunk.getOptions() : null;
            if (options != null) {
              if (options.getVertexBatchSize() > 0) {
                final int requested = options.getVertexBatchSize();
                vertexBatchSize[0] = Math.min(requested, GRAPH_BATCH_MAX_VERTEX_BUFFER);
                if (vertexBatchSize[0] != requested)
                  LogManager.instance().log(this, Level.WARNING,
                      "graphBatchLoad: requested vertexBatchSize %d exceeds the server-side cap, clamping to %d",
                      null, requested, vertexBatchSize[0]);
              }
              if (options.hasReturnIdMapping())
                returnIdMapping[0] = options.getReturnIdMapping();
            }
            // Sized once the buffer is known, rather than at the default, so a load that asked for a different
            // one does not spend the start of the stream growing two lists it keeps for the whole load.
            // The default at most: past it the lists grow with the vertices that arrive.
            vertexPropsBatch.ensureCapacity(Math.min(vertexBatchSize[0], GRAPH_BATCH_VERTEX_BUFFER));
            vertexTempIds.ensureCapacity(Math.min(vertexBatchSize[0], GRAPH_BATCH_VERTEX_BUFFER));
            final GraphBatch.Builder builder = db.batch();
            configureGraphBatchOptions(builder, options);
            try {
              batch = builder.build();
            } catch (final DatabaseOperationException e) {
              // Another batch already owns the database: that is the caller's problem to retry, not an
              // internal fault. Scoped to build() so genuine engine failures keep reporting as INTERNAL.
              errorSent[0] = true;
              out.onError(Status.FAILED_PRECONDITION.withDescription(
                  concealable("graphBatchLoad", e)).asException());
              return;
            }
            batchRef.set(batch);
            streamUser[0] = GrpcCallUser.of(arcadeServer, principal[0]);

            // Once the database has authenticated the caller: the entry names who runs the load, and where
            // Between two chunks the termination only closes the call: abandon() writes what the batch flushed (issue
            // #13163), which must not block the terminating thread, nor run inside a transaction it may hold, nor as the
            // user that asked for the termination. The close handler drops the batch on the call's thread as soon as the
            // transport reports the call closed, and the entry stays listed until then. The trailer is the same either way:
            // abandon() writes no edge of its own
            entry.open(db.getName(), principal[0], null, () -> "GraphBatchLoad",
                () -> entry.runIfIdle(() -> {
                  errorSent[0] = true;
                  out.onError(terminatedLoadError(entry, batchRef.get(), counts, tempIdMap, startedAt, conceal));
                }));
            // getDatabase() set this thread up: only the rights are brought up to date, so a user changed since the call
            // started is refused before anything is written
            if (streamUser[0] != null)
              streamUser[0].bindTo(dbRef.get());
          } else
            // A later chunk may run on another thread than the first: the user of the stream is applied to this one as it
            // stands now. One dropped or given other credentials since the first chunk ends the load, which drops the batch
            // instead of writing what it still buffers
            principalScope = bindStreamUser(dbRef.get(), principal[0], streamUser[0]);

          // Process records in this chunk
          for (final GraphBatchRecord rec : chunk.getRecordsList()) {
            // Before each record: a terminated load stops here
            entry.checkNotTerminated();
            if (rec.getKind() == GraphBatchRecord.Kind.EDGE) {
              // Flush remaining vertices on transition to edge phase
              if (!inEdgePhase[0]) {
                if (!vertexPropsBatch.isEmpty())
                  counts[0] += flushVertexBatch(batch, currentType[0], vertexPropsBatch, vertexTempIds, bufferedTempIds, tempIdMap,
                      bufferedBytes, tempIdHeap);
                inEdgePhase[0] = true;
              }
              processEdge(batch, rec, dbRef.get(), tempIdMap);
              counts[1]++;
              if (batch.getBufferedEdgeCount() == 0)
                // The edge filled the buffer of the batch, which flushed it
                bufferedBytes[1] = 0L;
              else if (!rec.getPropertiesMap().isEmpty()) {
                bufferedBytes[1] += GrpcTypeConverter.heapSizeOf(rec.getPropertiesMap());
                if (bufferedBytes[1] >= GRAPH_BATCH_MAX_BUFFER_BYTES) {
                  batch.flushAll();
                  bufferedBytes[1] = 0L;
                }
              }
            } else {
              if (inEdgePhase[0])
                throw new IllegalArgumentException("Vertex record received after edges. All vertices must appear before edges");

              // Type change -> flush
              final String prevType = currentType[0];
              if (prevType != null && !prevType.equals(rec.getTypeName()))
                counts[0] += flushVertexBatch(batch, prevType, vertexPropsBatch, vertexTempIds, bufferedTempIds, tempIdMap,
                    bufferedBytes, tempIdHeap);
              currentType[0] = rec.getTypeName();

              final String tempId = rec.getTempId().isEmpty() ? null : rec.getTempId();
              if (tempId != null && tempId.length() > GRAPH_BATCH_MAX_TEMP_ID_LENGTH)
                throw new IllegalArgumentException("Vertex record declares a temp_id of " + tempId.length()
                    + " characters, the maximum is " + GRAPH_BATCH_MAX_TEMP_ID_LENGTH);
              // A temporary id names one vertex, as HTTP /batch refuses it (#11801): a second one took the id over, and the
              // edges that named it attached to the later vertex only (issue #14527). Refused before the vertex is buffered, so
              // it is never created: the flushed vertices are in tempIdMap, the buffered ones in bufferedTempIds
              if (tempId != null && (tempIdMap.containsKey(tempId) || !bufferedTempIds.add(tempId)))
                throw new IllegalArgumentException("Vertex record declares temp_id '" + tempId
                    + "', which an earlier vertex record of the load already declared. A temporary id names one vertex: give every"
                    + " vertex its own temp_id, or none if no edge references it");
              final Object[] props = rec.getPropertiesMap().isEmpty() ? new Object[0] : toPropertyArray(rec.getPropertiesMap());
              vertexPropsBatch.add(props);
              vertexTempIds.add(tempId);
              bufferedBytes[0] += 2 * HeapEstimator.REFERENCE_BYTES + HeapEstimator.OBJECT_BYTES
                  + GrpcTypeConverter.heapSizeOf(rec.getPropertiesMap());
              if (tempId != null)
                bufferedBytes[0] += HeapEstimator.HASH_ENTRY_BYTES + GrpcTypeConverter.heapSizeOf(tempId);

              if (vertexPropsBatch.size() >= vertexBatchSize[0] || bufferedBytes[0] >= GRAPH_BATCH_MAX_BUFFER_BYTES)
                counts[0] += flushVertexBatch(batch, currentType[0], vertexPropsBatch, vertexTempIds, bufferedTempIds, tempIdMap,
                    bufferedBytes, tempIdHeap);
            }
          }
        } catch (final Exception e) {
          errorSent[0] = true;
          // Handled below, once the chunk's binding is closed
          failure = e;
        } finally {
          if (principalScope != null)
            principalScope.close();
          bound.close();
          if (failure != null) {
            // Null batchRef so onCompleted skips processing. The batch is abandoned rather than closed, so the edges
            // still buffered are dropped and not written by a load that failed; abandon() still finishes the edges
            // an earlier flush committed (issue #13163), and hands the slot back, or one failed load would stop the
            // database batching for good. After the binding is closed: on a terminated load the commits of that
            // finishing pass would otherwise be refused as part of the terminated statement. And as the user of the stream,
            // bound again here: the pass asks that user for the grants on what it writes, and the scope of the chunk is
            // closed above.
            final GraphBatch abandoned = batchRef.getAndSet(null);
            abandonAsStreamUser(abandoned, dbRef.get(), principal[0], streamUser[0]);
            // What the batch already flushed is committed and stays committed: report it on the trailers so the
            // caller can reconcile instead of re-sending a load that is partly in the database already. The
            // abandoned batch is still the one holding the flushed-edge count, and abandon() writes no edge of its own.
            final Metadata trailers = partialCommitTrailer(abandoned, counts, tempIdMap, startedAt);
            out.onError(graphBatchLoadError(entry.failureFor(failure), trailers, ha(), conceal));
          }
          // Requested while the chunk ran: the load ends here. endTerminated sets errorSent, so no chunk is asked for below
          if (entry.isTerminated())
            endTerminated.run();
          else if (errorSent[0])
            endOfLoad.run();
          if (!cancelled.get() && !errorSent[0])
            call.request(1);
        }
      }

      @Override
      public void onError(final Throwable t) {
        out.markTerminated();
        if (entry.isTerminated())
          endTerminated.run();
        else
          closeQuietly(batchRef.getAndSet(null), dbRef.get(), principal[0], streamUser[0]);
        endOfLoad.run();
      }

      @Override
      public void onCompleted() {
        if (errorSent[0]) {
          // Terminated between two chunks: the terminating thread closed the call and left the batch to the call's own
          // thread, and this half-close may be the last callback that reaches it (no close is reported for a status the
          // transport could not deliver). After a failed chunk there is no batch left and this drops nothing
          if (entry.isTerminated())
            endTerminated.run();
          endOfLoad.run();
          return;
        }
        final StreamingLoadEntry.Bound bound = entry.enter();
        PrincipalScope principalScope = null;
        try {
          // Terminated: the batch is not closed, the finally below drops it
          if (entry.isTerminated())
            return;
          final GraphBatch batch = batchRef.get();
          if (batch == null) {
            out.onNext(GraphBatchResult.newBuilder().build());
            out.onCompleted();
            return;
          }

          // The completion may run on another thread than the chunks. The user of the stream is applied to this one as it stands
          // now: one dropped or given other credentials since the last chunk writes nothing more, and the buffer is dropped
          principalScope = bindStreamUser(dbRef.get(), principal[0], streamUser[0]);

          // Flush remaining vertices
          if (!vertexPropsBatch.isEmpty())
            counts[0] += flushVertexBatch(batch, currentType[0], vertexPropsBatch, vertexTempIds, bufferedTempIds, tempIdMap,
                bufferedBytes, tempIdHeap);

          // Close batch -> flushes edges, connects incoming edges
          batch.close();
          // Closed: nothing is left for a termination to drop
          batchRef.compareAndSet(batch, null);

          final GraphBatchResult.Builder result = GraphBatchResult.newBuilder()
              .setVerticesCreated(counts[0])
              .setEdgesCreated(counts[1])
              .setElapsedMs(System.currentTimeMillis() - startedAt)
              .setIdMappingSize(tempIdMap.size());

          // AUTO (unset) returns the mapping only while it stays consumable; explicit true demands it whatever
          // its size; explicit false never sends it. The mapping is all-or-nothing: a truncated one would
          // resolve some of the caller's references and silently drop the rest.
          if (returnIdMapping[0] == null ?
              tempIdMap.size() <= GRAPH_BATCH_MAX_ID_MAPPING :
              returnIdMapping[0]) {
            for (final Map.Entry<String, RID> entry : tempIdMap.entrySet())
              result.putIdMapping(entry.getKey(), entry.getValue().toString());
          } else if (returnIdMapping[0] == null)
            result.setIdMappingOmitted(true);

          if (!cancelled.get()) {
            out.onNext(result.build());
            out.onCompleted();
          }
        } catch (final Exception e) {
          // close() is where the deferred incoming edges are connected, so a failure here can leave edges
          // buffered that the counters must not claim: the batch is asked what it actually flushed.
          final Metadata trailers = partialCommitTrailer(batchRef.get(), counts, tempIdMap, startedAt);
          out.onError(graphBatchLoadError(entry.failureFor(e), trailers, ha(), conceal));
          closeQuietly(batchRef.getAndSet(null), dbRef.get(), principal[0], streamUser[0]);
        } finally {
          if (principalScope != null)
            principalScope.close();
          bound.close();
          if (entry.isTerminated())
            endTerminated.run();
          // LAST: THE ENTRY LEAVING THE LIST IS THE PROOF THE WORK IS OVER
          endOfLoad.run();
        }
      }
    };
  }

  /**
   * Builds the {@code onError} exception for a {@code graphBatchLoad} failure: the answer
   * {@link GrpcErrorMapper#toStatusRuntimeException} builds for the same throwable on any other RPC, with
   * {@code trailers} - this handler's partial-commit summary - carried alongside the mapper's own.
   * <p>
   * Routed through the mapper rather than classified here so a {@link ServerIsNotTheLeaderException} raised
   * <b>during</b> the load - the replicated database declining a schema change on a follower, as opposed to the
   * explicit leadership check the first chunk runs - answers {@code FAILED_PRECONDITION} with the leader's
   * address on the {@link LeaderRedirectProtocol} trailers, exactly as that up-front refusal does. It used to be
   * classified as a bare retryable conflict: {@code ABORTED} with the address dropped, which sent the client back
   * to the same follower to be refused again (issue #7624). An already-mapped status - a {@code getDatabase()}
   * auth refusal, say - is still passed through with its own description and trailers.
   *
   * @param ha      this server's HA plugin, or null outside a cluster
   * @param conceal true when the server runs in production mode, so the description carries no engine text
   */
  private static StatusException graphBatchLoadError(final Throwable e, final Metadata trailers,
      final HAServerPlugin ha, final boolean conceal) {
    return GrpcErrorMapper.toStatusException(e, "graphBatchLoad", ha, trailers, conceal);
  }

  // ---------------------------------------------------------------------------------------------------------
  // Time series API (issue #7305)
  //
  // The ingest and read semantics themselves live in TimeSeriesGateway, shared with the HTTP /ts/* handlers,
  // so the per-type ACL, the measurement grouping and the drop sets are one implementation rather than two
  // that happen to agree today. What is here is the gRPC shape: precision, streaming, batching, and the status
  // codes a client can act on.
  // ---------------------------------------------------------------------------------------------------------

  /** Rows (or buckets) per streamed TimeSeriesQueryResult when the client states no batch size. */
  private static final int TS_DEFAULT_BATCH_SIZE  = 1_000;
  /**
   * Ceiling on a client-stated batch size, so an unbounded batch size cannot ask for an unbounded message.
   * <p>
   * This is a row count, and a row count is only a HEURISTIC for message size - it used to be documented as if
   * it kept a message under {@code maxInboundMessageSize}, which it cannot: a series with many tags or long
   * string values crosses 4 MiB at a row count well inside this cap, and the failure lands on the client as a
   * rejected frame rather than as a status it can act on (issue #7394). {@link #TS_MAX_BATCH_BYTES} is the
   * bound that actually holds; this one keeps the per-message row count sane and bounds the accumulator.
   */
  private static final int TS_MAX_BATCH_SIZE      = 10_000;
  /**
   * Byte budget for one streamed {@code TimeSeriesQueryResult}, measured on the serialized rows or buckets it
   * carries. A batch is emitted as soon as either this or the row count is reached.
   * <p>
   * Half of gRPC's 4 MiB default inbound limit, which is what a client that has not raised
   * {@code maxInboundMessageSize} will accept. The margin covers the parts of the message not counted here -
   * the type name, the column or aggregation names, and the protobuf framing - without needing to model them.
   * <p>
   * This bounds a BATCH, not a row: one row larger than the budget is still emitted on its own, because a row
   * cannot be split. That is the residual the byte budget cannot remove.
   */
  private static final int TS_MAX_BATCH_BYTES     = 2 * 1024 * 1024;

  /**
   * Whether an accumulating batch should be emitted now: it has reached the client's (capped) row count, or it
   * has reached the byte budget. Package-private so the two bounds can be exercised without streaming a
   * multi-megabyte answer through a real server.
   *
   * @param rows      rows or buckets accumulated so far
   * @param bytes     sum of their serialized sizes
   * @param batchSize the effective row bound for this request
   */
  static boolean timeSeriesBatchIsFull(final int rows, final int bytes, final int batchSize) {
    return rows >= batchSize || bytes >= TS_MAX_BATCH_BYTES;
  }

  @Override
  public void timeSeriesWrite(final TimeSeriesWriteRequest req, final StreamObserver<TimeSeriesWriteSummary> resp) {
    final long started = System.currentTimeMillis();

    // Guards the catch below against calling onError once onNext has already handed a response to the
    // observer - the same double-terminate guard every other handler here carries (issues #6192, #6756).
    boolean responded = false;

    ProtocolContext.set("grpc");
    try {
      final Database db = getDatabase(req.getDatabase(), req.getCredentials());
      final List<Sample> samples = GrpcTimeSeriesSupport.toSamples(req.getPointsList(), req.getType(),
          req.getPrecision());

      final WriteReport report = TimeSeriesGateway.write((DatabaseInternal) db, samples);

      resp.onNext(toWriteSummary(report, samples.size(), started));
      responded = true;
      resp.onCompleted();
    } catch (final Exception e) {
      if (!responded)
        resp.onError(mapError(e, "TimeSeriesWrite"));
    } finally {
      ProtocolContext.clear();
    }
  }

  @Override
  public StreamObserver<TimeSeriesWriteChunk> timeSeriesWriteStream(final StreamObserver<TimeSeriesWriteSummary> resp) {
    final ServerCallStreamObserver<TimeSeriesWriteSummary> call = (ServerCallStreamObserver<TimeSeriesWriteSummary>) resp;

    // Pull one chunk at a time: a client that can produce faster than this server can append must be made to
    // wait on the transport rather than have its chunks queue up in this process' heap.
    call.disableAutoInboundFlowControl();

    // StreamObserver is not thread-safe. Route every write and terminal call through one serialization point so
    // a cancellation racing a terminal call cannot interleave terminal calls.
    final SynchronizedStreamObserver<TimeSeriesWriteSummary> out = new SynchronizedStreamObserver<>(resp);

    final long startedAt = System.currentTimeMillis();
    final AtomicBoolean cancelled = new AtomicBoolean(false);
    final AtomicBoolean failed = new AtomicBoolean(false);
    final AtomicReference<Database> dbRef = new AtomicReference<>();
    // The user the first chunk authenticated, applied again by every later chunk, which may run on another thread
    final String[] principal = { null };
    // The same user, resolved again by every later chunk
    final GrpcCallUser[] streamUser = { null };

    // Totals across the whole stream. Each chunk is appended as it arrives and its measurements commit their
    // own shard transactions, so these are counts of what is already durable, not of what a final commit would
    // make durable - there is no such commit.
    final long[] totals = new long[3]; // received, written, dropped
    final Set<String> unknownTypes = new LinkedHashSet<>();
    final Set<String> nonTimeSeriesTypes = new LinkedHashSet<>();
    final Set<String> unavailableTypes = new LinkedHashSet<>();
    final Set<String> undeclaredKeys = new LinkedHashSet<>();
    final Set<String> unreadableValues = new LinkedHashSet<>();

    // Issue #9875: listed by "list queries" from the first chunk to the end of the stream, and stopped by "terminate query"
    final StreamingLoadEntry entry = new StreamingLoadEntry(runningQueries(), "TimeSeriesWriteStream");
    // Ends a terminated load. Nothing to retract: every append commits its own shard transactions as it is made
    final Runnable endTerminated = () -> {
      failed.set(true);
      try {
        out.onError(mapError(entry.terminated("the samples appended before the termination stay written"), "TimeSeriesWriteStream"));
      } finally {
        entry.close();
      }
    };

    call.setOnCancelHandler(() -> {
      cancelled.set(true);
      out.markTerminated();
    });
    setOnCloseHandler(call, entry::close);

    call.request(1);

    return new StreamObserver<>() {

      @Override
      public void onNext(final TimeSeriesWriteChunk chunk) {
        if (cancelled.get() || failed.get())
          return;
        // A chunk that arrived after the load was terminated: nothing more is appended
        if (entry.isTerminated()) {
          endTerminated.run();
          return;
        }

        ProtocolContext.set("grpc");
        // Bound for the chunk: the commits of its appends obey a termination, and the termination listener leaves a
        // running chunk alone
        final StreamingLoadEntry.Bound bound = entry.enter();
        PrincipalScope principalScope = null;
        try {
          // Terminated between the check above and the lock: the finally below ends the load
          if (entry.isTerminated())
            return;
          Database db = dbRef.get();
          if (db == null) {
            if (chunk.getDatabase().isEmpty())
              throw Status.INVALID_ARGUMENT
                  .withDescription("The first TimeSeriesWriteChunk must name the database")
                  .asRuntimeException();
            // Authenticated once and cached, mirroring graphBatchLoad: the credentials are not checked again on every
            // chunk, since the stream is one authenticated call. What every chunk does apply again is the user of the
            // stream (below), because the chunk may run on another thread than the one this binding was made on.
            db = getDatabase(chunk.getDatabase(), chunk.getCredentials());
            principal[0] = resolvedUsername(chunk.getCredentials());
            dbRef.set(db);

            // Once the database has authenticated the caller: the entry names who runs the load, and where
            entry.open(db.getName(), principal[0], null, () -> "TimeSeriesWriteStream",
                () -> entry.runIfIdle(endTerminated));
            streamUser[0] = GrpcCallUser.of(arcadeServer, principal[0]);
            // getDatabase() set this thread up: only the rights are brought up to date, so a user changed since the call started
            // is refused before anything is appended
            if (streamUser[0] != null)
              streamUser[0].bindTo(db);
          } else
            // One dropped or given other credentials since the first chunk ends the stream, and the chunk is not appended
            principalScope = bindStreamUser(db, principal[0], streamUser[0]);

          entry.checkNotTerminated();
          final List<Sample> samples = GrpcTimeSeriesSupport.toSamples(chunk.getPointsList(), chunk.getType(),
              chunk.getPrecision());
          final WriteReport report = TimeSeriesGateway.write((DatabaseInternal) db, samples);

          totals[0] += samples.size();
          totals[1] += report.written();
          totals[2] += report.dropped();
          // Capped across the stream as the gateway caps it per call, so a long stream cannot grow the summary
          addCapped(unknownTypes, report.unknownTypes(), TimeSeriesGateway.MAX_REPORTED_TYPES);
          addCapped(nonTimeSeriesTypes, report.nonTimeSeriesTypes(), TimeSeriesGateway.MAX_REPORTED_TYPES);
          addCapped(unavailableTypes, report.unavailableTypes(), TimeSeriesGateway.MAX_REPORTED_TYPES);
          addCapped(undeclaredKeys, report.undeclaredKeys(), TimeSeriesGateway.MAX_REPORTED_UNDECLARED_KEYS);
          addCapped(unreadableValues, report.unreadableValues(), TimeSeriesGateway.MAX_REPORTED_UNREADABLE_VALUES);

          call.request(1);
        } catch (final Exception e) {
          // Stop appending and terminate now. Unlike insertStream there is nothing to roll back and nothing to
          // drain for: every chunk before this one is already durable, so the client's useful next step is the
          // error, and the counts it can read from a subsequent query.
          // Terminated: the finally below tells the client, with what became of the samples already appended
          if (entry.isTerminated())
            return;
          failed.set(true);
          out.onError(mapError(e, "TimeSeriesWriteStream"));
        } finally {
          if (principalScope != null)
            principalScope.close();
          bound.close();
          ProtocolContext.clear();
          // Requested while the chunk ran, or the chunk failed: the load is over
          if (entry.isTerminated())
            endTerminated.run();
          else if (failed.get())
            entry.close();
        }
      }

      @Override
      public void onError(final Throwable t) {
        cancelled.set(true);
        LogManager.instance().log(this, Level.FINE, "TimeSeriesWriteStream client error: %s", t.getMessage());
        out.markTerminated();
        entry.close();
      }

      @Override
      public void onCompleted() {
        if (cancelled.get() || failed.get()) {
          entry.close();
          return;
        }
        if (entry.isTerminated()) {
          endTerminated.run();
          return;
        }
        // The summary is the end of the load: the entry goes after it
        try {
          sendTimeSeriesWriteSummary();
        } finally {
          entry.close();
        }
      }

      private void sendTimeSeriesWriteSummary() {
        out.onNext(TimeSeriesWriteSummary.newBuilder()
            .setReceived(totals[0])
            .setWritten(totals[1])
            .setDropped(totals[2])
            .addAllUnknownTypes(unknownTypes)
            .addAllNonTimeSeriesTypes(nonTimeSeriesTypes)
            .addAllUnavailableTypes(unavailableTypes)
            .addAllUndeclaredKeys(undeclaredKeys)
            .addAllUnreadableValues(unreadableValues)
            .setExecutionTimeMs(System.currentTimeMillis() - startedAt)
            .build());
        out.onCompleted();
      }
    };
  }

  /**
   * Adds the entries of {@code source} to {@code target} while it holds fewer than {@code cap}: the names a write stream's summary
   * carries come from the client, and the stream is as long as the client keeps it open.
   */
  private static void addCapped(final Set<String> target, final Set<String> source, final int cap) {
    for (final String entry : source) {
      if (target.size() >= cap)
        return;
      target.add(entry);
    }
  }

  /**
   * Streams a time-series answer, inside the caller's transaction when the request names one (issue #7370).
   * <p>
   * The dispatch is {@code streamQuery}'s rather than {@link #readInTransaction}'s: a server-streaming RPC
   * produces no single value to hand back, so the whole stream - the row walk, the bounded
   * {@code waitUntilReady} inside every {@link #emitTimeSeriesBatch}, and the terminal message - runs on the
   * transaction's single-threaded executor, and this gRPC worker blocks on the future until it finishes. The
   * refusals are the same as everywhere else: an unknown non-blank id is FAILED_PRECONDITION rather than a
   * silent read outside the transaction the caller believes it is inside.
   * <p>
   * <b>What this does and does not change about what the caller reads.</b> It puts the read on the
   * transaction's thread and against the transaction's own handle, which is the contract every other
   * transaction-scoped RPC on this service carries. It does <i>not</i> make time-series samples appear or
   * disappear with the caller's transaction, because they never did: {@code TimeSeriesShard.appendSamples}
   * opens its own {@code begin}/{@code commit} around the mutable-bucket write, and an ArcadeDB nested
   * transaction is an independent transaction rather than a savepoint, so an append made inside a caller's
   * transaction is already durable and already visible to every other reader. Issue #7410 corrected
   * {@code TimeSeriesEngine}'s javadoc, which used to claim the opposite; #7657 tracks whether the behaviour
   * itself should change.
   */
  @Override
  public void timeSeriesQuery(final TimeSeriesQueryRequest req, final StreamObserver<TimeSeriesQueryResult> resp) {
    final ServerCallStreamObserver<TimeSeriesQueryResult> call = (ServerCallStreamObserver<TimeSeriesQueryResult>) resp;
    final AtomicBoolean cancelled = new AtomicBoolean(false);
    final AtomicBoolean serverTimedOut = new AtomicBoolean(false);
    onCancel(call, cancelled);
    // Set before every terminal in the try; `cancelled` is set asynchronously and cannot guard a throwing terminal.
    boolean terminated = false;
    // The slot the call was admitted with, read here as in streamQuery: the stream gives it back while it waits for its client
    final CallAdmission admission = GrpcAdmissionInterceptor.currentAdmission();

    Future<?> streamFuture = null;

    ProtocolContext.set("grpc");
    try {
      final String incomingTxId = req.hasTransaction() ? req.getTransaction().getTransactionId() : null;
      final TransactionContext txCtx = resolveAuthorizedTransaction(incomingTxId, req.getCredentials(), req.getDatabase(), req.getTransaction().getDatabase());
      if (isUnknownSuppliedTransaction(incomingTxId, txCtx))
        throw unknownTransactionStatus(incomingTxId).asRuntimeException();

      if (txCtx == null)
        streamTimeSeries(call, cancelled, serverTimedOut, admission, req,
            (DatabaseInternal) getDatabase(req.getDatabase(), req.getCredentials()));
      else
        try {
          // Work queued behind the stream on the transaction's thread belongs to calls that hold a slot and wait for the stream
          admission.waitedForBy(() -> !txCtx.executor.getQueue().isEmpty());
          streamFuture = submitToActiveTransaction(txCtx, () -> {
            streamTimeSeries(call, cancelled, serverTimedOut, admission, req, (DatabaseInternal) txCtx.db);
            return null;
          }, false, true);
          streamFuture.get();
        } catch (final ExecutionException e) {
          // Surface the real failure - the resolution status, the RESOURCE_EXHAUSTED ceiling,
          // requireTransactionStillActive's FAILED_PRECONDITION - instead of letting the catch below map every
          // in-transaction stream fault to one opaque status.
          throw rethrowCauseOf(e);
        } catch (final InterruptedException e) {
          Thread.currentThread().interrupt();
          terminated = true;
          // A client cancel already closed the call, so it needs no terminal; either way the executor must stop
          // streaming into it (issue #8752)
          final boolean clientCancelled = cancelled.get();
          // Flagged before taking the monitor, for the same fairness reason as in streamQuery
          stopInTransactionStream(streamFuture, cancelled);
          synchronized (call) {
            if (!clientCancelled)
              resp.onError(Status.CANCELLED
                  .withDescription("TimeSeriesQuery was interrupted while streaming inside the transaction")
                  .asRuntimeException());
          }
          return;
        }

      if (serverTimedOut.get()) {
        // The consumer stopped reading and the bounded wait elapsed. Say so explicitly rather than letting the
        // stream end as if it were complete, which would look like an empty tail to the client.
        terminated = true;
        resp.onError(Status.DEADLINE_EXCEEDED
            .withDescription("TimeSeriesQuery aborted: the client transport was not ready in time")
            .asRuntimeException());
        return;
      }
      if (admission.refusal() != null) {
        // No slot for the next batch: ended like any other refused request
        terminated = true;
        resp.onError(mapError(admission.refusal(), "TimeSeriesQuery"));
        return;
      }
      terminated = true;
      if (!cancelled.get())
        resp.onCompleted();
    } catch (final Exception e) {
      if (terminated)
        logFailureAfterTerminal("TimeSeriesQuery", e);
      else if (!cancelled.get())
        sendFinalError(resp, mapError(e, "TimeSeriesQuery"), "TimeSeriesQuery");
    } finally {
      ProtocolContext.clear();
    }
  }

  /**
   * Stops a stream running on a transaction's executor after the handler waiting for it was interrupted (issue #8752):
   * the producer checks {@code cancelled} before every row and every batch, so it quits at its next boundary instead of
   * iterating the rest of the result set into a call the handler is about to close. {@code cancel(false)} only keeps a
   * not-yet-started task from running; the thread is never interrupted, because that would reach the transaction's
   * file I/O and close its channels.
   */
  private static void stopInTransactionStream(final Future<?> future, final AtomicBoolean cancelled) {
    cancelled.set(true);
    if (future != null)
      future.cancel(false);
  }

  /**
   * The catch-block terminal of a server-streaming handler. A client cancel can close the call between the
   * asynchronous {@code cancelled} check and this send, so a failing {@code onError} is logged, never let escape.
   */
  private void sendFinalError(final StreamObserver<?> observer, final Throwable error, final String rpc) {
    try {
      observer.onError(error);
    } catch (final RuntimeException e) {
      LogManager.instance().log(this, Level.FINE, "%s: error terminal failed (client cancelled?): %s", e, rpc, e.getMessage());
    }
  }

  /**
   * Logs a failure raised after a streaming handler already sent (or attempted) its terminal. The terminal itself
   * failing on a closed call is expected and stays at FINE; anything else - a requested commit failing after the
   * DEADLINE_EXCEEDED terminal, say - is a real failure the client can no longer be told about.
   */
  private void logFailureAfterTerminal(final String rpc, final Exception e) {
    if (e instanceof IllegalStateException || e instanceof StatusRuntimeException)
      LogManager.instance().log(this, Level.FINE, "%s: terminal failed on a closed call (client cancelled?): %s", e, rpc,
          e.getMessage());
    else
      LogManager.instance().log(this, Level.WARNING, "%s failed after its terminal was sent: %s", e, rpc, e.getMessage());
  }

  /** Ends a stream whose consumer stopped reading with DEADLINE_EXCEEDED. Never throws: the call may already be closed. */
  private void sendStreamWriteTimeout(final ServerCallStreamObserver<?> scso) {
    final long timeoutMs = serverConfiguration().getValueAsLong(GlobalConfiguration.SERVER_GRPC_STREAM_WRITE_TIMEOUT_MS);
    sendFinalError(scso, Status.DEADLINE_EXCEEDED
        .withDescription("gRPC stream aborted: client transport not ready within " + timeoutMs
            + " ms (arcadedb.server.grpcStreamWriteTimeoutMs); slow or abandoned consumer")
        .asRuntimeException(), "Stream query");
  }

  /**
   * Resolves the request against {@code db} and streams either its rows or its aggregation buckets. Split out
   * of {@link #timeSeriesQuery} so the identical body can run either inline on the gRPC worker or on a
   * transaction's executor thread, against whichever database handle that choice implies.
   */
  private void streamTimeSeries(final ServerCallStreamObserver<TimeSeriesQueryResult> call,
      final AtomicBoolean cancelled, final AtomicBoolean serverTimedOut, final CallAdmission admission,
      final TimeSeriesQueryRequest req, final DatabaseInternal db) throws Exception {

    final TypeResolution resolved = TimeSeriesGateway.resolveForRead(db, req.getType());
    if (!resolved.isSuccess())
      throw GrpcTimeSeriesSupport.resolutionFailure(req.getType(), resolved);

    final TimeSeriesEngine engine = resolved.engine();
    final List<ColumnDefinition> columns = resolved.columns();

    // Unset means unbounded, which is not the same as 0: 0 is a real epoch timestamp.
    final long fromTs = req.hasFromTimestamp() ? req.getFromTimestamp() : Long.MIN_VALUE;
    final long toTs = req.hasToTimestamp() ? req.getToTimestamp() : Long.MAX_VALUE;
    final TagFilter tagFilter = TimeSeriesGateway.buildTagFilter(db, GrpcTimeSeriesSupport.toTagMap(req.getTags()),
        columns);

    final int batchSize = req.getBatchSize() > 0 ? Math.min(req.getBatchSize(), TS_MAX_BATCH_SIZE)
        : TS_DEFAULT_BATCH_SIZE;

    // Closed once the stream has ended: the rows and the buckets are held until then
    try (final TimeSeriesQueryBounds bounds = TimeSeriesQueryBounds.forCurrentUser(db)) {
      if (req.hasAggregation())
        // The names the read counters are filed under are the resolved ones: the database field of a request that
        // names a transaction is not what the read ran against.
        streamTimeSeriesBuckets(call, cancelled, serverTimedOut, admission, req, db.getName(), resolved.type().getName(), engine,
            columns, fromTs, toTs, tagFilter, batchSize, bounds);
      else
        streamTimeSeriesRows(call, cancelled, serverTimedOut, admission, req, engine, columns, fromTs, toTs, tagFilter,
            batchSize, bounds);
    }
  }

  /**
   * Streams the raw rows of a time-series query.
   * <p>
   * <b>A client-stated {@code limit} bounds the FETCH</b> (issue #7663), through
   * {@link TimeSeriesEngine#queryAscending}: every shard stops walking blocks once its own bound is satisfied, so
   * {@code limit: 10} over an unbounded range costs O(shards x blocks touched) instead of O(matching rows). One
   * row past the limit is fetched and never emitted - that extra row is what still tells a cut answer from a
   * complete one, and so decides {@code truncated}.
   * <p>
   * A request stating NO limit keeps {@link TimeSeriesEngine#iterateQuery}, and that arm really does hold the
   * whole range: {@code iterateQuery}'s own javadoc says {@code TimeSeriesSealedStore#iterateRange} materialises
   * every matching row of the sealed layer before the iterator is returned, because the directory read lock has
   * to be released before the caller iterates. What it saves against {@code query} is the second copy and the
   * sort, not the series. This comment used to claim the opposite - one block per shard, bounded by the client's
   * consumption - which was the next bug report rather than a description of the code.
   */
  private void streamTimeSeriesRows(final ServerCallStreamObserver<TimeSeriesQueryResult> call,
      final AtomicBoolean cancelled, final AtomicBoolean serverTimedOut, final CallAdmission admission,
      final TimeSeriesQueryRequest req, final TimeSeriesEngine engine, final List<ColumnDefinition> columns, final long fromTs,
      final long toTs, final TagFilter tagFilter, final int batchSize, final TimeSeriesReadBounds bounds) throws Exception {

    // requireColumnIndices, not resolveColumnIndices: a 'fields' name that matches no column is refused rather
    // than dropped (issue #7675), so a typo cannot silently narrow the projection - or, when NO name resolves,
    // widen it to every column. The IllegalArgumentException reaches the client as INVALID_ARGUMENT, and it is
    // raised BEFORE the first streamed message, so a client is never handed a plausible wrong set of columns.
    final int[] columnIndices = TimeSeriesGateway.requireColumnIndices(req.getFieldsList(), columns);
    final List<String> columnNames = TimeSeriesGateway.columnNames(columns, columnIndices);

    // Same bounding contract as executeQuery: an explicit positive limit at or below the configured cap is the
    // client's own bound and is honoured silently; the cap is otherwise a HARD ceiling a client cannot widen by
    // asking for more, and exceeding it fails loudly instead of silently dropping rows.
    //
    // The ceiling is TimeSeriesQuery's own and not the unary ExecuteQuery one (issue #7390). The unary ceiling's
    // default is deliberately the low one BECAUSE its response is a single gRPC message - the one property a
    // server-streaming RPC does not have - so reading it here refused at a tenth of what the HTTP twin serves,
    // and refused it mid-stream, after the client had already consumed part of the series.
    final int configuredMax = serverConfiguration().getValueAsInteger(
        GlobalConfiguration.SERVER_GRPC_TIMESERIES_MAX_RESULT_ROWS);
    final boolean capEnabled = configuredMax > 0;
    final int requestedLimit = req.getLimit();
    // A limit that already exceeds the ceiling is refused HERE, before the first message: the answer is known
    // without walking a row, and a client told up front can narrow its request, where one told at row
    // `configuredMax` has already been handed a partial series that looks exactly like a complete one.
    if (capEnabled && requestedLimit > configuredMax)
      throw timeSeriesCeilingExceeded(requestedLimit + " rows were requested, more than the maximum of "
          + configuredMax, TS_ROW_CEILING_REMEDY);
    // The resultSetLimit of the user's groups cuts the answer as a limit of the client does. One above the ceiling is not what bounds
    // the answer: the ceiling still is
    final int tighterLimit = bounds.tighterRowLimit(requestedLimit);
    final int rowLimit = capEnabled && tighterLimit > configuredMax ? -1 : tighterLimit;
    final boolean limited = rowLimit >= 0;

    // Issue #7663: the bound the client stated belongs to the FETCH, not to the emission. Reading it and then
    // asking the engine for the whole range is what the HTTP twin did before #7336.
    // The +1 is the row that decides `truncated` below and is never emitted. It cannot overflow while the ceiling
    // is on - rowLimit is <= configuredMax then - and the one case it could, a ceiling-less
    // Integer.MAX_VALUE limit, is a request for everything: fetch it unbounded rather than wrap to a negative.
    final int fetchLimit = rowLimit == Integer.MAX_VALUE ? 0 : rowLimit + 1;
    final Iterator<Object[]> rows = limited
        ? engine.queryAscending(fromTs, toTs, columnIndices, tagFilter, fetchLimit, null, bounds).iterator()
        : engine.iterateQuery(fromTs, toTs, columnIndices, tagFilter, null, null, bounds);

    final List<TimeSeriesRow> batch = new ArrayList<>(Math.min(batchSize, 1024));
    // Serialized size of what is in `batch`, so the message can be bounded by bytes and not only by rows.
    // TimeSeriesRow memoizes its own size, so accumulating it here costs one field read per row.
    int batchBytes = 0;
    long emitted = 0;
    boolean truncated = false;

    while (rows.hasNext()) {
      if (cancelled.get())
        return;

      if (limited && emitted >= rowLimit) {
        // The loop condition already proved another row exists, so this answer really is cut short.
        truncated = true;
        break;
      }
      // Reached only by a request that stated NO limit: one that stated a limit was either bounded by it above
      // or refused before the first message. The lazy walk cannot know the row count in advance, so this is the
      // one case the ceiling still has to fire mid-stream - which is why `truncated` and `last` exist.
      if (capEnabled && emitted >= configuredMax)
        throw timeSeriesCeilingExceeded("the result exceeds the maximum of " + configuredMax + " rows",
            TS_ROW_CEILING_REMEDY);

      final TimeSeriesRow row = GrpcTimeSeriesSupport.toRow(rows.next());
      batch.add(row);
      batchBytes += row.getSerializedSize();
      emitted++;

      if (timeSeriesBatchIsFull(batch.size(), batchBytes, batchSize)) {
        // More rows follow when they are read lazily, which a stream with no limit of its own does, and one is left to read: they
        // are read from the engine under a slot, taken again once the client reads on. Asked here, with the slot still held. A
        // stream with a limit holds its rows already
        final boolean readsMore = !limited && rows.hasNext();
        emitTimeSeriesBatch(call, cancelled, serverTimedOut, admission, readsMore, TimeSeriesQueryResult.newBuilder()
            .setType(req.getType())
            .addAllColumns(columnNames)
            .addAllRows(batch)
            .setRunningTotalEmitted(emitted)
            .setLast(false));
        if (cancelled.get())
          return;
        batch.clear();
        batchBytes = 0;
      }
    }

    // Always emit a terminal message, even with no rows left over: `last` is what tells the client the stream
    // ended by exhausting the answer, and `truncated` only means anything on it.
    emitTimeSeriesBatch(call, cancelled, serverTimedOut, admission, false, TimeSeriesQueryResult.newBuilder()
        .setType(req.getType())
        .addAllColumns(columnNames)
        .addAllRows(batch)
        .setRunningTotalEmitted(emitted)
        .setTruncated(truncated)
        .setLast(true));
  }

  /**
   * The refusal EVERY TimeSeriesQuery ceiling answers with - the two on the raw row path and the one on the
   * aggregated bucket path - worded the same way and naming the setting that actually applies (issue #7390).
   * <p>
   * The remedy is a parameter rather than a constant because the three are not the same advice: a bucket count
   * is narrowed by widening the interval, which does nothing for a row count. It is carried at all because
   * RESOURCE_EXHAUSTED on its own tells a client nothing it can act on.
   */
  private static StatusRuntimeException timeSeriesCeilingExceeded(final String what, final String remedy) {
    return Status.RESOURCE_EXHAUSTED
        .withDescription("TimeSeriesQuery refused: " + what
            + " (arcadedb.server.grpcTimeSeriesMaxResultRows); " + remedy)
        .asRuntimeException();
  }

  /** The row-path remedy, shared by the up-front refusal and the mid-stream one. */
  private static final String TS_ROW_CEILING_REMEDY =
      "narrow the time range, add a tag filter, or lower the limit";

  /**
   * Streams the fixed-interval buckets of an aggregated time-series query. Unlike the raw path this cannot be
   * lazy - the aggregation is computed across the whole range before any bucket exists - so the ceiling is
   * checked against the bucket count up front, which is the only bound an aggregated answer has: a small
   * bucketInterval over a wide range produces one row per bucket.
   */
  private void streamTimeSeriesBuckets(final ServerCallStreamObserver<TimeSeriesQueryResult> call,
      final AtomicBoolean cancelled, final AtomicBoolean serverTimedOut, final CallAdmission admission,
      final TimeSeriesQueryRequest req, final String databaseName, final String typeName, final TimeSeriesEngine engine,
      final List<ColumnDefinition> columns, final long fromTs, final long toTs, final TagFilter tagFilter,
      final int batchSize, final TimeSeriesReadBounds bounds) throws Exception {

    final TimeSeriesAggregation aggregation = req.getAggregation();
    // Both refusals moved into TimeSeriesGateway (issue #7675): the RULE is now the one the two HTTP endpoints
    // enforce as well, and the member is still named in THIS protocol's spelling. The status a client reads is
    // unchanged - GrpcErrorMapper classifies an IllegalArgumentException as VALIDATION, which maps to
    // INVALID_ARGUMENT - so what moved is where the rule lives, not what this RPC answers.
    TimeSeriesGateway.requireBucketInterval(aggregation.getBucketIntervalMs(),
        "TimeSeriesAggregation.bucket_interval_ms");
    TimeSeriesGateway.requireAggregationRequests(aggregation.getRequestsCount(), columns,
        "TimeSeriesAggregation.requests");

    final List<MultiColumnAggregationRequest> requests = new ArrayList<>(aggregation.getRequestsCount());
    final List<String> aliases = new ArrayList<>(aggregation.getRequestsCount());

    for (final TimeSeriesAggregationRequest request : aggregation.getRequestsList()) {
      final AggregationType type = GrpcTimeSeriesSupport.toAggregationType(request.getType());
      final int columnIndex = TimeSeriesGateway.findColumnIndex(request.getField(), columns);
      if (columnIndex < 0)
        throw Status.INVALID_ARGUMENT
            .withDescription("Field '" + request.getField() + "' not found in type").asRuntimeException();
      try {
        // Refused here rather than inside the engine, where it used to surface as zeros before compaction and an
        // internal error after it (issue #7725). Rendered as INVALID_ARGUMENT, the same status the two refusals
        // around it use, so a client reads one contract for a request it stated wrong.
        TimeSeriesGateway.requireAggregatableColumn(columns.get(columnIndex), type);
      } catch (final IllegalArgumentException e) {
        throw Status.INVALID_ARGUMENT.withDescription(e.getMessage()).asRuntimeException();
      }

      // Same default alias as the HTTP endpoint, so the two protocols name the same computed column alike.
      final String alias = request.getAlias().isEmpty()
          ? request.getField() + "_" + type.name().toLowerCase(Locale.ROOT)
          : request.getAlias();
      // As on the two HTTP endpoints: the factory owns both rules a producer has to get right (issue #8140).
      requests.add(MultiColumnAggregationRequest.of(columns, columnIndex, type, alias));
      aliases.add(alias);
    }

    final int configuredMax = serverConfiguration().getValueAsInteger(
        GlobalConfiguration.SERVER_GRPC_TIMESERIES_MAX_RESULT_ROWS);

    // What the read actually did, published to whatever the server's metrics subsystem feeds (issue #7717).
    // null - and therefore free - whenever metrics are off.
    final AggregationMetrics readMetrics = TimeSeriesReadMetrics.start();

    // The ceiling is carried INTO the scan, so a request that will be refused stops costing the whole range
    // first (issue #7724). The engine stops one block past the ceiling, which leaves a result the check below
    // necessarily refuses - it is over the ceiling by construction - so the refusal and its wording are
    // unchanged and only its price differs.
    final MultiColumnAggregationResult result;
    try {
      result = engine.aggregateMulti(fromTs, toTs, requests, aggregation.getBucketIntervalMs(),
          TimeBucketGrid.normalizeOffset(aggregation.getBucketOriginMs(), aggregation.getBucketIntervalMs()), tagFilter,
          null, readMetrics, new AggregationLimits(configuredMax, bounds));
    } finally {
      TimeSeriesReadMetrics.publish(readMetrics, databaseName, typeName, TimeSeriesReadMetrics.SURFACE_GRPC);
    }
    final List<Long> computed = result.getBucketTimestamps();

    if (configuredMax > 0 && computed.size() > configuredMax)
      throw timeSeriesCeilingExceeded("the aggregation produced " + computed.size() + " buckets, more than the "
          + "maximum of " + configuredMax, "widen bucket_interval_ms or narrow the time range");

    // Cut to what the groups of the user let one answer carry, once every bucket is complete
    final List<Long> timestamps = TimeSeriesReadBounds.earliest(computed, bounds.getRowLimit());

    final List<TimeSeriesBucket> batch = new ArrayList<>(Math.min(batchSize, 1024));
    int batchBytes = 0;
    long emitted = 0;

    for (final long timestamp : timestamps) {
      if (cancelled.get())
        return;

      final TimeSeriesBucket.Builder bucket = TimeSeriesBucket.newBuilder().setTimestamp(timestamp);
      for (int r = 0; r < requests.size(); r++)
        // NOT setDoubleValue: an absent MIN/MAX answers NaN, which a client would otherwise read as a number.
        bucket.addValues(GrpcTimeSeriesSupport.toSampleValue(result.getWireValue(timestamp, r)));
      final TimeSeriesBucket built = bucket.build();
      batch.add(built);
      batchBytes += built.getSerializedSize();
      emitted++;

      if (timeSeriesBatchIsFull(batch.size(), batchBytes, batchSize)) {
        // The aggregation has run: the buckets are all here, and handing them out is no work for the admission gate
        emitTimeSeriesBatch(call, cancelled, serverTimedOut, admission, false, TimeSeriesQueryResult.newBuilder()
            .setType(req.getType())
            .addAllAggregations(aliases)
            .addAllBuckets(batch)
            .setRunningTotalEmitted(emitted)
            .setLast(false));
        if (cancelled.get())
          return;
        batch.clear();
        batchBytes = 0;
      }
    }

    emitTimeSeriesBatch(call, cancelled, serverTimedOut, admission, false, TimeSeriesQueryResult.newBuilder()
        .setType(req.getType())
        .addAllAggregations(aliases)
        .addAllBuckets(batch)
        .setRunningTotalEmitted(emitted)
        .setTruncated(timestamps.size() < computed.size())
        .setLast(true));
  }

  /**
   * Sends one message, first waiting - with a bound - for the transport to be ready, so a slow or abandoned
   * consumer cannot make this server buffer the whole answer on its behalf. A cancel racing the send is
   * absorbed into {@code cancelled} rather than escaping as an exception, exactly as {@code safeOnNext} does
   * for {@code streamQuery}. The call's slot of the admission gate is given back for the wait, and taken again when
   * {@code producesMore} says rows are still to be read from the engine ({@link #waitUntilReady}).
   */
  private void emitTimeSeriesBatch(final ServerCallStreamObserver<TimeSeriesQueryResult> call,
      final AtomicBoolean cancelled, final AtomicBoolean serverTimedOut, final CallAdmission admission,
      final boolean producesMore, final TimeSeriesQueryResult.Builder payload) {
    waitUntilReady(call, cancelled, serverTimedOut, admission, producesMore);
    final TimeSeriesQueryResult message = payload.build();
    // Same monitor as the interruption terminal in timeSeriesQuery (issue #8752)
    synchronized (call) {
      if (cancelled.get())
        return;
      try {
        call.onNext(message);
      } catch (final StatusRuntimeException e) {
        if (e.getStatus().getCode() == Status.Code.CANCELLED) {
          cancelled.set(true);
          return;
        }
        throw e;
      }
    }
  }

  /**
   * The newest sample of a type, inside the caller's transaction when the request names one (issue #7370).
   * Same contract, and the same caveat about what it does not change, as {@link #timeSeriesQuery}.
   */
  @Override
  public void timeSeriesLatest(final TimeSeriesLatestRequest req,
      final StreamObserver<TimeSeriesLatestResponse> resp) {
    boolean responded = false;

    ProtocolContext.set("grpc");
    try {
      final TimeSeriesLatestResponse response = readInTransaction(
          req.hasTransaction() ? req.getTransaction().getTransactionId() : null,
          req.getDatabase(), req.getTransaction().getDatabase(), req.getCredentials(), db -> latestOf(req, (DatabaseInternal) db));

      resp.onNext(response);
      responded = true;
      resp.onCompleted();
    } catch (final Exception e) {
      if (!responded)
        resp.onError(mapError(e, "TimeSeriesLatest"));
    } finally {
      ProtocolContext.clear();
    }
  }

  /** Builds the TimeSeriesLatest answer against {@code db}, whichever handle {@link #readInTransaction} chose. */
  private static TimeSeriesLatestResponse latestOf(final TimeSeriesLatestRequest req, final DatabaseInternal db)
      throws IOException {
    final TypeResolution resolved = TimeSeriesGateway.resolveForRead(db, req.getType());
    if (!resolved.isSuccess())
      throw GrpcTimeSeriesSupport.resolutionFailure(req.getType(), resolved);

    final List<ColumnDefinition> columns = resolved.columns();
    final TagFilter tagFilter = TimeSeriesGateway.buildTagFilter(db, GrpcTimeSeriesSupport.toTagMap(req.getTags()),
        columns);
    // What the read actually did, published to whatever the server's metrics subsystem feeds (issue #7717),
    // under the same surface tag its HTTP sibling uses. Without this the new counters would answer for
    // GET /ts/{db}/latest and stay silent for the RPC that asks the identical question, which is the sort of
    // half-instrumented surface that makes a dashboard lie.
    final AggregationMetrics readMetrics = TimeSeriesReadMetrics.start();
    final Object[] latest;
    try (final TimeSeriesQueryBounds bounds = TimeSeriesQueryBounds.forCurrentUser(db)) {
      latest = TimeSeriesGateway.latest(resolved.engine(), tagFilter, readMetrics, bounds);
    } finally {
      TimeSeriesReadMetrics.publish(readMetrics, db.getName(), resolved.type().getName(),
          TimeSeriesReadMetrics.SURFACE_TS_LATEST);
    }

    final TimeSeriesLatestResponse.Builder response = TimeSeriesLatestResponse.newBuilder()
        .setType(req.getType())
        .addAllColumns(TimeSeriesGateway.columnNames(columns, null))
        .setFound(latest != null);
    if (latest != null)
      response.setLatest(GrpcTimeSeriesSupport.toRow(latest));

    return response.build();
  }

  /** Renders a gateway write report as the summary the unary write RPC answers with. */
  private static TimeSeriesWriteSummary toWriteSummary(final WriteReport report, final int received,
      final long startedAt) {
    return TimeSeriesWriteSummary.newBuilder()
        .setReceived(received)
        .setWritten(report.written())
        .setDropped(report.dropped())
        .addAllUnknownTypes(report.unknownTypes())
        .addAllNonTimeSeriesTypes(report.nonTimeSeriesTypes())
        .addAllUnavailableTypes(report.unavailableTypes())
        .addAllUndeclaredKeys(report.undeclaredKeys())
        .addAllUnreadableValues(report.unreadableValues())
        .setExecutionTimeMs(System.currentTimeMillis() - startedAt)
        .build();
  }

  /** What the client of a terminated {@code graphBatchLoad} is told, with the partial-commit counters of {@code batch} on the trailers. */
  private StatusException terminatedLoadError(final StreamingLoadEntry entry, final GraphBatch batch, final long[] counts,
      final Map<String, RID> tempIdMap, final long startedAt, final boolean conceal) {
    return graphBatchLoadError(entry.terminated(
            "what it flushed before the termination stays committed (see the result trailer), the rest was dropped"),
        partialCommitTrailer(batch, counts, tempIdMap, startedAt), ha(), conceal);
  }

  /**
   * Builds the trailers that carry a failed load's partial-commit counters. The whole point of them is that a
   * caller can reconcile instead of re-sending, so they have to count what is durable and nothing more.
   * <p>
   * That makes the edge count a different number from the one the success path reports. {@code counts[1]} is
   * incremented when an edge record is <i>buffered</i>, and a buffered edge is not a created one: outgoing
   * edges reach the database in {@code commitEvery}-sized flushes, and the incoming direction is connected at
   * {@link GraphBatch#close()}. A load that dies before or during either still holds buffered edges that never
   * landed, and reporting those as committed would make a caller re-send too little and lose them silently -
   * exactly the failure these counters exist to prevent. The batch's own {@code totalEdgesCreated} advances
   * only after a flush has committed, so it is what gets reported here. Vertices need no such care:
   * {@code counts[0]} is only advanced by {@code createVertices}, which returns after its commit.
   * <p>
   * The id mapping itself is never attached - trailers are bounded far below a message, and a caller
   * reconciling a failed load re-reads the database rather than trusting a mapping the failure may have cut
   * short - so {@code id_mapping_omitted} is always set here, and means "not in this message" rather than the
   * success path's narrower "dropped because it exceeded the cap".
   *
   * @param batch the batch the load was running on, or null if it never got one or has already been abandoned
   */
  private static Metadata partialCommitTrailer(final GraphBatch batch, final long[] counts,
      final Map<String, RID> tempIdMap, final long startedAt) {
    final long edgesCommitted = batch != null ? batch.getTotalEdgesCreated() : 0;

    final Metadata trailers = new Metadata();
    trailers.put(GraphBatchProtocol.RESULT_TRAILER, GraphBatchResult.newBuilder()
        .setVerticesCreated(counts[0])
        .setEdgesCreated(edgesCommitted)
        .setElapsedMs(System.currentTimeMillis() - startedAt)
        .setIdMappingSize(tempIdMap.size())
        .setIdMappingOmitted(true)
        .setPartialCommit(counts[0] > 0 || edgesCommitted > 0)
        .build());
    return trailers;
  }

  /**
   * The refusal a follower answers with when an RPC may only run on the cluster leader (issue #6091). Raising
   * the engine's own {@link ServerIsNotTheLeaderException} through the shared mapper rather than assembling a
   * status here is what keeps an explicit leadership check and an engine-raised refusal - a schema change the
   * replicated database rejects on a follower - indistinguishable to a caller (issue #6183): same status, same
   * trailers, same typed exception rebuilt on the client. All that is left to choose here is the wording.
   */
  private StatusRuntimeException notTheLeader(final String rpc, final String why) {
    return mapError(new ServerIsNotTheLeaderException("this server is not the cluster leader and " + why, null), rpc);
  }

  /** This server's HA plugin, or null when HA is inactive: the source of the leader address on a refusal. */
  private HAServerPlugin ha() {
    return arcadeServer != null ? arcadeServer.getHA() : null;
  }

  /**
   * Every failure this service answers with, mapped in ONE place.
   * <p>
   * It was 20-odd direct {@code GrpcErrorMapper.toStatusRuntimeException(...)} calls, half of which passed
   * {@link #ha()} and half of which did not - so a leader refusal was actionable or not depending on which RPC
   * raised it - and none of which applied the server's production-mode concealment. Routing them through a single
   * method is what makes both of those one decision rather than twenty (issue #7472).
   */
  private StatusRuntimeException mapError(final Throwable t, final String contextPrefix) {
    return GrpcErrorMapper.toStatusRuntimeException(t, contextPrefix, ha(), concealErrors());
  }

  /**
   * {@link #mapError(Throwable, String)} for the failure of {@code statement}, the text the RPC handed the engine: the refusal of
   * that statement at compilation is answered in full in every mode (issue #15765).
   */
  private StatusRuntimeException mapError(final Throwable t, final String contextPrefix, final String statement) {
    return GrpcErrorMapper.toStatusRuntimeException(t, contextPrefix, ha(), statement, concealErrors());
  }

  /**
   * Whether this server conceals the free-form part of an error from the client. Null-tolerant for the embedded and
   * test constructions that pass no server: no server means no configured mode, and the verbose answer is what the
   * pre-#7472 behaviour was.
   */
  private boolean concealErrors() {
    return arcadeServer != null && arcadeServer.isProductionMode();
  }

  /**
   * A description for a failure this service maps DIRECTLY - keeping a status code it chose deliberately rather
   * than one {@link GrpcErrorMapper} would classify - with the exception's own text concealed in production.
   * <p>
   * {@link #mapError} covers everything that goes through the mapper. These do not, because the status is the
   * point: a rollback failure is {@code ABORTED} whatever the cause was, and a batch already owning the database
   * is {@code FAILED_PRECONDITION}. Concealment still applies, because the leaking part is the MESSAGE and it is
   * engine text either way (PR #7755 review).
   * <p>
   * Logs the throwable before returning, so the "check the server log" the concealed text promises is true. That
   * promise is the whole reason concealment is acceptable: with it the operator still has the detail, without it
   * the failure is simply gone.
   */
  private String concealable(final String prefix, final Throwable e) {
    return GrpcErrorMapper.concealableDescription(this, prefix, e, concealErrors());
  }

  private Object[] toPropertyArray(final Map<String, GrpcValue> properties) {
    final Object[] result = new Object[properties.size() * 2];
    int i = 0;
    for (final Map.Entry<String, GrpcValue> entry : properties.entrySet()) {
      result[i++] = entry.getKey();
      result[i++] = GrpcTypeConverter.fromGrpcValue(entry.getValue());
    }
    return result;
  }

  private RID resolveRef(final String ref, final Database db, final Map<String, RID> tempIdMap) {
    if (ref == null || ref.isEmpty())
      throw new IllegalArgumentException("Edge record is missing from_ref or to_ref");
    if (ref.charAt(0) == '#') {
      final int colonIdx = ref.indexOf(':');
      if (colonIdx < 0)
        throw new IllegalArgumentException("Malformed RID '" + ref + "'");
      if (ref.indexOf(':', colonIdx + 1) > 0) {
        // A VERTEX OF A LINKED DATABASE: #link:bucket:position (#15819). THE RID ITSELF IGNORES WHAT FOLLOWS A THIRD NUMBER, AND A LAST SEPARATOR
        if (ref.endsWith(":") || !RID.is(ref))
          throw new IllegalArgumentException("Malformed RID '" + ref + "'");
        return new RID(ref);
      }
      final int bucketId = Integer.parseInt(ref.substring(1, colonIdx));
      final long position = Long.parseLong(ref.substring(colonIdx + 1));
      return db.newRID(bucketId, position);
    }
    final RID rid = tempIdMap.get(ref);
    if (rid == null)
      throw new IllegalArgumentException("Unknown temporary ID '" + ref + "'. Vertices must appear before edges that reference them");
    return rid;
  }

  /**
   * Creates the buffered vertices and moves their temporary ids from {@code bufferedTempIds} to {@code tempIdMap}: from then on
   * an id is known by the map, which {@code graphBatchLoad} reads together with the buffered ids to refuse a temporary id that
   * a second vertex declares (issue #14527). What the map takes is charged to {@code tempIdHeap} before the vertices are created,
   * so a refusal writes none of them.
   */
  private int flushVertexBatch(final GraphBatch batch, final String typeName,
      final List<Object[]> propsBatch, final List<String> tempIds, final Set<String> bufferedTempIds,
      final Map<String, RID> tempIdMap, final long[] bufferedBytes, final QueryHeapTracker tempIdHeap) {
    final int count = propsBatch.size();
    if (tempIdHeap != null && !bufferedTempIds.isEmpty())
      chargeTempIds(tempIdHeap, bufferedTempIds);
    final Object[][] propsArray = propsBatch.toArray(new Object[count][]);
    final RID[] rids = batch.createVertices(typeName, propsArray);
    for (int i = 0; i < count; i++) {
      final String tempId = tempIds.get(i);
      if (tempId != null)
        tempIdMap.put(tempId, rids[i]);
    }
    propsBatch.clear();
    tempIds.clear();
    bufferedTempIds.clear();
    bufferedBytes[0] = 0L;
    return count;
  }

  /** Charges what {@code tempIds} take in the map of the load, or ends the load with {@code RESOURCE_EXHAUSTED}. */
  private static void chargeTempIds(final QueryHeapTracker heap, final Set<String> tempIds) {
    long bytes = 0;
    for (final String tempId : tempIds)
      bytes += GRAPH_BATCH_TEMP_ID_ENTRY_BYTES + GrpcTypeConverter.heapSizeOf(tempId);
    try {
      heap.charge(bytes, "mapping of the temp_ids of a graph batch load");
    } catch (final HeapLimitExceededException e) {
      // The map alone is larger than the budget: no retry can help, unlike when the other queries hold most of it
      throw Status.RESOURCE_EXHAUSTED.withDescription("graphBatchLoad: " + e.getMessage()).withCause(e).asRuntimeException();
    }
  }

  private void processEdge(final GraphBatch batch, final GraphBatchRecord rec, final Database db,
      final Map<String, RID> tempIdMap) {
    final RID srcRID = resolveRef(rec.getFromRef(), db, tempIdMap);
    final RID dstRID = resolveRef(rec.getToRef(), db, tempIdMap);
    requireExistingVertex(batch, rec.getFromRef(), srcRID);
    requireExistingVertex(batch, rec.getToRef(), dstRID);
    if (rec.getPropertiesMap().isEmpty())
      batch.newEdge(srcRID, rec.getTypeName(), dstRID);
    else
      batch.newEdge(srcRID, rec.getTypeName(), dstRID, toPropertyArray(rec.getPropertiesMap()));
  }

  /**
   * An endpoint given as a RID comes from the client and is taken on trust by {@link GraphBatch#newEdge}: one that does not exist
   * or is not a vertex used to fail at the close of the batch with the edge records written and unreachable (issue #12895).
   * Refused here, before the edge is buffered, as the client error it is. The endpoints given as temporary ids are vertices of
   * this load and need no check.
   * <p>
   * A missing record is re-raised as an {@link IllegalArgumentException} without it as the cause: the record is data of the
   * stream, not the resource the call addresses, so it is {@code INVALID_ARGUMENT} like the rest of the stream's mistakes and not
   * the {@code NOT_FOUND} of a missing record (a cause is read by the error classification, which would answer it as one).
   */
  private static void requireExistingVertex(final GraphBatch batch, final String ref, final RID rid) {
    if (ref.charAt(0) != '#')
      return;
    try {
      batch.requireVertex(rid);
    } catch (final IllegalArgumentException | RecordNotFoundException e) {
      throw new IllegalArgumentException("Edge endpoint '" + ref + "': " + e.getMessage());
    }
  }

  private void configureGraphBatchOptions(final GraphBatch.Builder builder, final GraphBatchOptions opts) {
    if (opts == null)
      return;
    if (opts.getBatchSize() > 0) {
      final int requested = opts.getBatchSize();
      final int batchSize = Math.min(requested, GraphBatch.Builder.MAX_BATCH_SIZE);
      if (batchSize != requested)
        LogManager.instance().log(this, Level.WARNING,
            "graphBatchLoad: requested batchSize %d exceeds the server-side cap, clamping to %d", null, requested, batchSize);
      builder.withBatchSize(batchSize);
    }
    if (opts.getLightEdges())
      builder.withLightEdges(true);
    if (opts.getWal())
      builder.withWAL(true);
    // Only need to disable: builder defaults to true; setting true explicitly is a no-op
    if (opts.hasParallelFlush() && !opts.getParallelFlush())
      builder.withParallelFlush(false);
    if (opts.hasPreAllocateEdgeChunks() && !opts.getPreAllocateEdgeChunks())
      builder.withPreAllocateEdgeChunks(false);
    if (opts.getEdgeListInitialSize() > 0)
      builder.withEdgeListInitialSize(opts.getEdgeListInitialSize());
    if (opts.hasBidirectional() && !opts.getBidirectional())
      builder.withBidirectional(false);
    if (opts.getCommitEvery() > 0)
      builder.withCommitEvery(opts.getCommitEvery());
    if (opts.getExpectedEdgeCount() > 0)
      builder.withExpectedEdgeCount(opts.getExpectedEdgeCount());
    // Zero is a setting here, not an absence: no retries, and no back-off before the first one.
    if (opts.hasCommitRetries())
      builder.withCommitRetries(opts.getCommitRetries());
    if (opts.hasCommitRetryDelayMs())
      builder.withCommitRetryDelay(opts.getCommitRetryDelayMs());
  }

  /**
   * Closes the batch of a stream that ended, as the user of that stream: closing writes the edges the batch still buffers, on
   * whichever thread runs the end of the call. A stream whose user can no longer be resolved drops them instead, which gives the
   * batch slot of the database back and writes no edge (see {@link #abandonAsStreamUser}).
   */
  private void closeQuietly(final GraphBatch batch, final Database db, final String principal, final GrpcCallUser user) {
    if (batch == null)
      return;

    final PrincipalScope scope;
    try {
      scope = bindStreamUser(db, principal, user);
    } catch (final RuntimeException e) {
      LogManager.instance().log(this, Level.WARNING,
          "graphBatchLoad: the edges still buffered by an ended stream were dropped: its user is not valid any more");
      abandonAsNoUser(batch, db);
      return;
    }
    try {
      batch.close();
    } catch (final Exception e) {
      // The call is over, so there is nobody to answer: what could not be written is dropped
      LogManager.instance().log(this, Level.FINE, "graphBatchLoad: error on closing the batch of an ended stream", e);
    } finally {
      scope.close();
    }
  }

  /**
   * Drops the batch of a load that failed or was terminated, as the user of its stream. {@link GraphBatch#abandon()} writes no
   * edge of its own, but it finishes the edges the load already committed (issue #13163): the incoming side of their
   * destination vertices and the head pointers of both ends, for which the engine asks the user bound to the thread. Every
   * caller runs on a callback of the call (a chunk, the half-close, the close, cancel or error callback) after the scope of
   * that callback is closed, or on one that never opened any, so the user is bound here.
   * <p>
   * A stream whose user is not valid any more is finished with no user bound ({@link #abandonAsNoUser}).
   */
  private void abandonAsStreamUser(final GraphBatch batch, final Database db, final String principal, final GrpcCallUser user) {
    if (batch == null)
      return;

    final PrincipalScope scope;
    try {
      scope = bindStreamUser(db, principal, user);
    } catch (final RuntimeException e) {
      abandonAsNoUser(batch, db);
      return;
    }
    try {
      batch.abandon();
    } finally {
      scope.close();
    }
  }

  /**
   * {@link GraphBatch#abandon()} for a stream whose user was dropped, or given other credentials, since its first chunk. No
   * user is bound for it, rather than whichever one the pooled thread was left with: nothing the stream still buffers is
   * written, and what is left to write are the two ends of edges that are committed already, each of which the stream's user
   * was asked for when the edge was buffered. Left unwritten, those edges are in the database and reachable from no vertex.
   */
  private void abandonAsNoUser(final GraphBatch batch, final Database db) {
    final PrincipalScope scope = bindCallback(db, () -> null);
    try {
      batch.abandon();
    } finally {
      scope.close();
    }
  }

  /**
   * Minimal consistency check: same "contract" for the stream.
   */
  private boolean sameInsertContract(InsertOptions a, InsertOptions b) {
    if (a == null || b == null)
      return a == b;
    // lock down the knobs that must not change mid-stream
    if (a.getTargetClass() != null && !a.getTargetClass().equals(b.getTargetClass()))
      return false;
    if (a.getConflictMode() != b.getConflictMode())
      return false;
    if (a.getTransactionMode() != b.getTransactionMode())
      return false;
    // You can also compare key/update columns if you require strict equality:
    if (!a.getKeyColumnsList().equals(b.getKeyColumnsList()))
      return false;
    if (!a.getUpdateColumnsOnConflictList().equals(b.getUpdateColumnsOnConflictList()))
      return false;
    return true;
  }

  @Override
  public StreamObserver<InsertRequest> insertBidirectional(StreamObserver<InsertResponse> resp) {
    final ServerCallStreamObserver<InsertResponse> call = (ServerCallStreamObserver<InsertResponse>) resp;
    call.disableAutoInboundFlowControl();

    // gRPC StreamObserver is not thread-safe and the single-threaded executor below dispatches
    // database work off the gRPC inbound thread. Funnel every write/terminal call through one
    // serialization point so a cancellation or duplicate terminal can never interleave on the call.
    final SynchronizedStreamObserver<InsertResponse> out = new SynchronizedStreamObserver<>(resp);

    final AtomicReference<InsertContext> ref = new AtomicReference<>();
    final AtomicBoolean cancelled = new AtomicBoolean(false);
    final AtomicBoolean started = new AtomicBoolean(false);
    // Issue #15386: the sequences of the chunks this stream answered as failed. Such a chunk spends its sequence (the watermark
    // moves to it) but its rows were not all applied, so a replay of it must not be answered like the replay of an applied one.
    // One bit per chunk, only touched on the stream's own executor thread
    final BitSet failedChunks = new BitSet();
    // Issue #6795: the external TransactionContext resolved from Start.transaction, if any. CHUNK dispatches
    // its insertRows() call onto this transaction's own dedicated executor (mirroring insertStream/bulkInsert),
    // since the ArcadeDB transaction begun there is bound via ThreadLocal to that executor's thread, not to
    // this stream's own streamExecutor thread.
    final AtomicReference<TransactionContext> extTxCtxRef = new AtomicReference<>();

    // Issue #5041 (CON-1): capture the gRPC Context here, on the inbound thread where the auth
    // interceptor has attached it, so the header/Bearer-authenticated user (USER_CONTEXT_KEY) is
    // visible to resolvedUsername() on the single-thread executor below. Without this the executor
    // thread runs under Context.ROOT and header-only auth resolves to null.
    final Context grpcContext = Context.current();

    // Single-threaded executor ensures all database operations for this stream happen on the same thread.
    // This is critical because ArcadeDB transactions are ThreadLocal - if begin() and commit() happen
    // on different threads, the transaction context is lost.
    // Created by the START message once the stream is admitted, so a call that is refused, or that never starts, has no thread.
    // Set by the call's own callbacks, which gRPC runs one at a time
    final AtomicReference<ExecutorService> executorRef = new AtomicReference<>();

    // The slot of the transaction the stream holds. Null for a stream that holds none: one in a client transaction, which has
    // its own, and one under NONE. Given back when the executor has ended at the latest, whichever path ends it
    final AtomicReference<StreamTransactionSlot> slotRef = new AtomicReference<>();
    final Runnable releaseSlot = () -> {
      final StreamTransactionSlot slot = slotRef.get();
      if (slot != null)
        slot.release();
    };

    // Send responses directly - gRPC handles backpressure internally for server-side.
    // Using a queue with isReady() check doesn't work well when sending from a non-gRPC thread
    // because isReady() may return false, causing responses to be stuck.
    final Consumer<InsertResponse> sendResponse = out::onNext;

    // Issue #9875: listed by "list queries" from START to the end of the stream, and stopped by "terminate query"
    final StreamingLoadEntry entry = new StreamingLoadEntry(runningQueries(), "InsertBidirectional");

    // Drops the session, if one is open, and rolls back what it holds: on the thread of the stream, and before the client is told
    // the outcome, so with its answer in hand the client can open the next stream
    final Runnable closeSession = () -> {
      final InsertContext ctx = ref.getAndSet(null);
      if (ctx != null) {
        sessionWatermark.remove(ctx.sessionId);
        ctx.closeQuietly();
      }
      releaseSlot.run();
      entry.close();
    };

    // Ends a terminated load on the stream's executor, where its transaction lives: what the mode can still retract is
    // retracted, the client is told, and the entry goes. Once: whatever runs it next finds no context left
    final Runnable endTerminated = () -> {
      final InsertContext ctx = ref.getAndSet(null);
      final String outcome = terminatedInsertOutcome(ctx != null ? ctx.opts : null, extTxCtxRef.get() != null);
      try {
        if (ctx != null) {
          sessionWatermark.remove(ctx.sessionId);
          retractTerminatedInsert(ctx, extTxCtxRef.get(), entry);
        }
        releaseSlot.run();
        out.onError(mapError(entry.terminated(outcome), "insertBidirectional"));
      } finally {
        entry.close();
        executorRef.get().shutdown();
      }
    };

    // Ends a stream whose client sent nothing for the idle window. As a termination does, behind any message that slipped in
    // meanwhile, which returns at once
    final BooleanSupplier endIfIdle = () -> {
      if (!cancelled.compareAndSet(false, true))
        return false;
      final ExecutorService streamExecutor = executorRef.get();
      try {
        streamExecutor.submit(grpcContext.wrap(() -> {
          closeSession.run();
          out.onError(idleStreamStatus("insertBidirectional").asRuntimeException());
        }));
      } catch (final RejectedExecutionException ignore) {
        // The stream already ended
        return false;
      }
      streamExecutor.shutdown();
      return true;
    };

    // Runs the last work of a started stream on its thread, behind the messages it still has queued, and ends the thread
    final Consumer<Runnable> runLast = work -> {
      final ExecutorService streamExecutor = executorRef.get();
      try {
        streamExecutor.submit(grpcContext.wrap(work));
      } catch (final RejectedExecutionException ignore) {
        // Executor already shut down - cleanup was already done
        entry.close();
      } catch (final OutOfMemoryError noThread) {
        // Only a stream that holds no transaction can be without a thread here, and any thread can close its session
        work.run();
      } finally {
        streamExecutor.shutdown();
      }
    };

    // Cleanup helper that can be called multiple times safely
    final Runnable cleanupAndShutdown = () -> {
      cancelled.set(true);
      out.markTerminated();
      // Never started: nothing to clean up
      if (executorRef.get() != null)
        runLast.accept(closeSession);
    };

    call.setOnCancelHandler(cleanupAndShutdown);

    call.request(1);

    return new StreamObserver<>() {
      @Override
      public void onNext(InsertRequest reqMsg) {
        if (cancelled.get())
          return;

        if (reqMsg.getMsgCase() == InsertRequest.MsgCase.MSG_NOT_SET) {
          // Nothing to do, on this thread or on the stream's
          call.request(1);
          return;
        }

        final boolean starts = reqMsg.hasStart() && started.compareAndSet(false, true);
        if (!starts && executorRef.get() == null) {
          cancelled.set(true);
          out.onError(mapError(Status.FAILED_PRECONDITION.withDescription("session not started").asRuntimeException(),
              "insertBidirectional"));
          return;
        }
        if (starts && !admit(reqMsg.getStart()))
          return;

        final ExecutorService streamExecutor = executorRef.get();
        final StreamTransactionSlot slot = slotRef.get();
        // The slot counts the START that reserved it as running already
        if (slot != null && !starts)
          slot.enter();

        // Process every message on the single-threaded executor so the transaction ThreadLocal
        // context is preserved. Issue #5041 (CON-1): the task is wrapped with the captured gRPC
        // Context at submit time so header/Bearer auth survives the thread hop.
        final Runnable task = () -> {
          if (cancelled.get()) {
            if (slot != null)
              slot.exit();
            return;
          }

          // Bound for the message: the rows' checks and the commits it attempts - on this thread or on the client
          // transaction's - obey a termination (issue #9875)
          final StreamingLoadEntry.Bound bound = entry.bind();
          try {
            switch (reqMsg.getMsgCase()) {

              case START -> {
                if (!starts) {
                  // Issue #5041: this is a terminal error - clean up any in-flight context (rolling
                  // back its transaction) and stop the per-stream executor so its thread does not leak.
                  closeSession.run();
                  out.onError(
                      Status.FAILED_PRECONDITION.withDescription("insertBidirectional: START already received").asException());
                  streamExecutor.shutdown();
                  return;
                }

                final Start startMsg = reqMsg.getStart();
                final InsertOptions sent = startMsg.getOptions();
                final InsertOptions opts = defaults(withDatabase(sent, startMsg.getDatabase()));

                // Issue #6795: honour Start.transaction, mirroring insertStream/bulkInsert. Before this,
                // insertBidirectional always began its OWN transaction (getStart().getTransaction() was never
                // read), so rows never joined the caller's transaction and a client rollback could not undo them.
                final boolean hasTx = startMsg.hasTransaction();
                final String incomingTxId = hasTx ? startMsg.getTransaction().getTransactionId() : "";
                final TransactionContext txCtx;
                try {
                  txCtx = resolveAuthorizedTransaction(incomingTxId, startMsg.getCredentials(), startMsg.getDatabase(),
                      startMsg.getTransaction().getDatabase());
                  // The options as the client sent them: "opts" already carries the database of START over theirs, and a
                  // transaction refuses every database the request names that is not its own (issue #13241)
                  if (txCtx != null)
                    requireTransactionDatabase(txCtx, sent.getDatabase());
                } catch (final StatusRuntimeException sre) {
                  out.onError(sre);
                  streamExecutor.shutdown();
                  return;
                }

                if (isUnknownSuppliedTransaction(incomingTxId, txCtx)) {
                  out.onError(unknownTransactionStatus(incomingTxId).asException());
                  streamExecutor.shutdown();
                  return;
                }

                // External transaction: skip begin/commit/rollback (the caller's TransactionContext owns the
                // lifecycle) and, below, dispatch CHUNK's insertRows() onto its own dedicated executor. COMMIT's
                // ctx.flushCommit(true) is already a no-op for an external transaction (InsertContext.close()
                // too), so the stream's own COMMIT/half-close never touches the caller's transaction.
                final InsertContext ctx = txCtx != null ? new InsertContext(txCtx.db, opts, txCtx.user) : new InsertContext(opts);
                ctx.startedAt = System.currentTimeMillis();
                ctx.totals = new Counts();

                ref.set(ctx);
                extTxCtxRef.set(txCtx);
                sessionWatermark.put(ctx.sessionId, 0L);

                // Once the database has authenticated the caller: the entry names who runs the load, and where. A
                // termination is carried out on this executor, after the message running now, which sees it by itself
                entry.open(ctx.db.getName(), resolvedUsername(startMsg.getCredentials()), txCtx != null ? txCtx.txId : null,
                    () -> insertLoadText("InsertBidirectional", opts, ctx.sessionId), () -> {
                      // Messages queued behind the running one now return at once, so endTerminated, queued last, is
                      // what closes the entry - unless the running message sees the termination and runs it first
                      cancelled.set(true);
                      try {
                        streamExecutor.submit(grpcContext.wrap(endTerminated));
                      } catch (final RejectedExecutionException ignore) {
                        // The stream already ended, and whatever ended it closes the entry
                      }
                    });

                sendResponse.accept(
                    InsertResponse.newBuilder().setStarted(Started.newBuilder().setSessionId(ctx.sessionId).build()).build());

                // pull next message
                call.request(1);
              }

              case CHUNK -> {
                final InsertContext ctx = require(ref.get(), "session not started");
                final InsertChunk c = reqMsg.getChunk();

                // The user of the stream as it stands now, before anything is acknowledged: the chunk is written with what that
                // user holds, and one dropped or given other credentials since START ends the session instead of being
                // acknowledged as a failed chunk (or as a replay)
                try {
                  ctx.refreshUser();
                } catch (final GrpcCallUser.NoLongerValid invalid) {
                  endTransactionOfInvalidUserFrom(extTxCtxRef.get());
                  throw invalid;
                }
                // A stream that holds no transaction of its own may run each message on another thread. No-op on the same one
                ctx.bindToCurrentThread();

                // The chunks are numbered 1, 2, 3, ... (arcadedb-server.proto): an unset chunk_seq (the proto3 default 0) or a
                // negative one read as a replay below the watermark, and its rows were dropped with status OK (issue #14529)
                if (c.getChunkSeq() < 1)
                  throw Status.INVALID_ARGUMENT.withDescription(
                      "insertBidirectional: chunk_seq must be 1 or more (1, 2, 3, ...), got " + c.getChunkSeq()).asRuntimeException();

                // The watermark is the last chunk ANSWERED, applied or failed: a failed chunk is acknowledged as failed and the
                // session goes on with the chunk after it (issue #12130), so it spends its sequence like an applied one. Were it
                // left below the watermark, the next chunk would move the watermark past it and a replay of it would read as a
                // replay of an applied chunk, its rows dropped with a successful-looking acknowledgement (issue #15386), or, for a
                // chunk that failed part way, would apply the rows that had committed a second time (issue #12576)
                final long hi = sessionWatermark.getOrDefault(ctx.sessionId, 0L);

                // A sequence that skips ahead of the one due next is refused, as the /ws insert session does (issue #15236): chunk
                // 3 sent before chunk 2 moved the watermark to 3 and chunk 2 then read as a replay below it, its rows dropped
                if (c.getChunkSeq() > hi + 1)
                  throw Status.INVALID_ARGUMENT.withDescription(
                      "insertBidirectional: chunk " + c.getChunkSeq() + " skips ahead: the session has answered up to chunk " + hi
                          + " and expects " + (hi + 1) + " next. Chunk sequences must be contiguous from 1").asRuntimeException();

                // idempotent replay guard
                if (c.getChunkSeq() <= hi) {
                  // A replay of a chunk that was answered as failed applies nothing either, and says so: its rows were not all
                  // stored, and the client resends the ones its acknowledgement listed as failed under a new sequence. So is a chunk
                  // acknowledged as applied whose rows a later chunk's failed commit took with it (issue #15520): those rows are in
                  // the failed tally of that later chunk
                  final BatchAck.Builder replay = BatchAck.newBuilder().setSessionId(ctx.sessionId).setChunkSeq(c.getChunkSeq())
                      .setInserted(0).setUpdated(0).setIgnored(0).setFailed(0);
                  if (failedChunks.get(Math.toIntExact(c.getChunkSeq())))
                    replay.setFailed(c.getRowsCount()).addErrors(InsertError.newBuilder().setRowIndex(-1).setCode(CHUNK_ALREADY_FAILED)
                        .setField("").setMessage("insertBidirectional: chunk " + c.getChunkSeq() + " was already answered as failed, "
                            + "or lost rows to the failed commit of a later chunk of the same batch, so its sequence is spent and a replay "
                            + "applies nothing. Resend the rows that were not stored under a new chunk_seq").build());

                  out.onNext(InsertResponse.newBuilder().setBatchAck(replay.build()).build());

                  call.request(1);
                  return;
                }

                // Filled row by row, so a chunk that fails part way still acknowledges what its rows did (issue #12130)
                final Counts perChunk = new Counts();
                ctx.applyingChunk = Math.toIntExact(c.getChunkSeq());
                try {
                  if (ctx.externalTransaction) {
                    // Issue #6795: dispatch onto the external transaction's own dedicated executor, the same
                    // way insertStream/bulkInsert do - the transaction begun there is bound via ThreadLocal to
                    // that executor's thread, not to this stream's streamExecutor thread. Also touches the
                    // transaction (issue #6755's fix for insertStream): resolveAuthorizedTransaction only ran
                    // once, on START, so later chunks must refresh it themselves or the idle reaper can reap a
                    // transaction that is still actively receiving chunks.
                    final TransactionContext extTxCtx = extTxCtxRef.get();
                    extTxCtx.touch();
                    try {
                      submitToActiveTransaction(extTxCtx, () -> insertRows(ctx, c.getRowsList().iterator(), perChunk)).get();
                    } catch (final ExecutionException ee) {
                      final Throwable cause = ee.getCause();
                      throw cause instanceof Exception ex ? ex : ee;
                    }
                  } else
                    insertRows(ctx, c.getRowsList().iterator(), perChunk);
                  ctx.totals.add(perChunk);
                  sessionWatermark.put(ctx.sessionId, c.getChunkSeq());
                  // Applied, but with rows that failed (a duplicate caught at save, a missing key): answered as failed in part, so
                  // the replay is not a zero-count success either. A chunk whose rows all went in stays a plain replay
                  if (perChunk.failed > 0)
                    failedChunks.set(Math.toIntExact(c.getChunkSeq()));

                  sendResponse.accept(InsertResponse.newBuilder()
                      .setBatchAck(BatchAck.newBuilder().setSessionId(ctx.sessionId).setChunkSeq(c.getChunkSeq())
                          .setInserted(perChunk.inserted).setUpdated(perChunk.updated).setIgnored(perChunk.ignored)
                          .setFailed(perChunk.failed).addAllErrors(perChunk.errors).build())
                      .build());

                } catch (Exception e) {
                  // The thread of the client transaction found the user no longer valid, after the check above: the end of
                  // the session, not a failed chunk to acknowledge
                  if (e instanceof GrpcCallUser.NoLongerValid invalid)
                    throw invalid;
                  // Terminated: not a failed chunk to acknowledge, but the end of the load, which the finally below
                  // carries out
                  if (entry.isTerminated())
                    return;
                  // surface as failed chunk and continue (or switch to resp.onError(...) if you
                  // want to fail fast)

                  // A whole-chunk exception is transaction-level, not attributable to a single row, so report
                  // row_index=-1 ("not applicable") per the InsertError contract, matching the non-bidi
                  // insertStream path. Per-row failures are already reported chunk-relative inside insertRows.
                  // A follower's refusal of the chunk's commit is NOT_LEADER with the leader's address, not a
                  // server fault (issue #9930)
                  final InsertError error = insertError(-1, "DB_ERROR", e);
                  // Issue #12130: the rows of this chunk committed before the failure stand, the rows of the
                  // failed transaction and the rows never reached are failed - in the totals and in the
                  // acknowledgement alike, the totals first, while they still hold this chunk as it was applied
                  final long notApplied = c.getRowsCount() - perChunk.received;
                  ctx.totals.add(perChunk);
                  // The client did send the rows the chunk never reached: counted as received, like insertStream
                  // does, so the summary cannot report more rows failed than received
                  ctx.totals.received += notApplied;
                  recordTransactionFailure(ctx.totals, ctx, notApplied, error);
                  recordTransactionFailure(perChunk, ctx, notApplied, error);
                  // The chunk is answered all the same, so its sequence is spent: the watermark moves to it and the one after it is
                  // the next due. A replay of it is not applied (the rows that committed before the failure stand, the others are
                  // reported failed to be resent under a new sequence) and is answered as a failure, see the replay guard above
                  sessionWatermark.put(ctx.sessionId, c.getChunkSeq());
                  failedChunks.set(Math.toIntExact(c.getChunkSeq()));
                  // The open rows counted as failed above are not all this chunk's: under PER_BATCH the batch spans chunks, so the
                  // earlier chunks of the batch were acknowledged as applied and lost their rows here too. A replay of one of them
                  // is answered as failed as well, not as the replay of an applied chunk with its rows gone (issue #15520). Before
                  // restartTransaction(), which forgets the open rows
                  ctx.addOpenChunksTo(failedChunks);

                  sendResponse.accept(InsertResponse.newBuilder()
                      .setBatchAck(BatchAck.newBuilder().setSessionId(ctx.sessionId).setChunkSeq(c.getChunkSeq())
                          .setInserted(perChunk.inserted).setUpdated(perChunk.updated).setIgnored(perChunk.ignored)
                          .setFailed(perChunk.failed).addAllErrors(perChunk.errors).build())
                      .build());

                  // Makes the acknowledgement true and lets the session go on: the rows just declared failed are rolled
                  // back if the failure left their transaction open, rather than committed by a later COMMIT, and the
                  // next chunk gets a transaction of its own in place of the one that ended here. After the
                  // acknowledgement, so a transaction that cannot be begun does not cost the client the report of the
                  // chunk that failed: the session then ends with the error of the unexpected-failure path below. The
                  // next message is not handled before this one returns, so nothing can run in between
                  ctx.restartTransaction();
                }

                call.request(1);
              }

              case COMMIT -> {
                final InsertContext ctx = require(ref.get(), "session not started");
                try {
                  final Commit commitMsg = reqMsg.getCommit();
                  // Both flags ask for opposite outcomes: neither is guessed at, and nothing the session holds open is committed
                  if (commitMsg.getCommit() && commitMsg.getRollback())
                    throw new IllegalArgumentException("insertBidirectional: COMMIT sets both commit and rollback, set one of them");
                  // A user dropped or given other credentials since the last chunk commits nothing. Asked before a rollback too: a
                  // session writing into a client transaction rolls back nothing itself, and that transaction goes with the refusal
                  try {
                    ctx.refreshUser();
                  } catch (final GrpcCallUser.NoLongerValid invalid) {
                    endTransactionOfInvalidUserFrom(extTxCtxRef.get());
                    throw invalid;
                  }
                  ctx.bindToCurrentThread();
                  if (commitMsg.getRollback())
                    ctx.rollbackSession(ctx.totals);
                  else
                    ctx.flushCommit(true); // commit unless validate_only in your InsertContext logic
                  final InsertSummary sum = ctx.summary(ctx.totals, ctx.startedAt);
                  // The transaction is over: with its answer in hand the client can begin the next one
                  releaseSlot.run();
                  out.onNext(InsertResponse.newBuilder().setCommitted(Committed.newBuilder().setSummary(sum).build()).build());
                  out.onCompleted();
                } catch (Exception e) {
                  // A failed commit may have left the transaction open
                  ctx.closeQuietly();
                  releaseSlot.run();
                  out.onError(mapError(entry.failureFor(e), "commit"));
                } finally {
                  closeSession.run();
                  // Issue #5041: COMMIT (success or failure) is terminal - stop the per-stream
                  // executor so its thread does not leak when the client does not half-close.
                  streamExecutor.shutdown();
                }
              }

              case MSG_NOT_SET -> {
                // answered in onNext()
              }
            }
          } catch (Exception unexpected) {
            // defensive: fail fast on unexpected exceptions
            closeSession.run();
            out.onError(mapError(entry.failureFor(unexpected), "insertBidirectional"));
            // Issue #5041: an unexpected failure is terminal - stop the per-stream executor so its
            // thread does not leak after the error is delivered to the client.
            streamExecutor.shutdown();
          } finally {
            bound.close();
            // Seen by the message, or requested while it ran: the load ends here
            if (entry.isTerminated())
              endTerminated.run();
            if (slot != null)
              slot.exit();
          }
        };

        // Issue #5041 (CON-4): guard the submit against a RejectedExecutionException thrown when a
        // racing cancel shut the executor down between the cancelled check above and this submit
        // (onCompleted already guards this).
        try {
          // START resolves the database on this stream's own thread, which sets the call's read consistency there
          // (issue #11948): no listener callback runs on that thread to clear it, so the task does
          streamExecutor.submit(grpcContext.wrap(GrpcReadConsistencyInterceptor.clearingAfter(task)));
        } catch (final RejectedExecutionException ignore) {
          // a racing cancel shut the executor down; drop the message instead of throwing out of the callback
          if (slot != null)
            slot.exit();
        } catch (final OutOfMemoryError e) {
          // The thread of the stream could not be started: the message did not run and nothing else will. Shut down before the
          // session is closed here, so that a stream that holds a transaction gives its slot back
          cancelled.set(true);
          streamExecutor.shutdown();
          closeSession.run();
          out.onError(mapError(e, "insertBidirectional"));
        }
      }

      /**
       * Admits the stream its START message opens: reserves the slot of the transaction the stream is about to hold, unless it
       * holds none, and creates its executor. Answers the client, and {@code false}, when the slot is refused.
       */
      private boolean admit(final Start start) {
        final InsertOptions options = defaults(start.getOptions());
        // Like resolveAuthorizedTransaction: a blank id names no client transaction
        final boolean ownTransaction = start.getTransaction().getTransactionId().isBlank() && holdsOwnTransaction(options);
        if (ownTransaction) {
          final StreamTransactionSlot reserved = reserveStreamTransactionSlot("insertBidirectional()",
              resolvedUsername(start.hasCredentials() ? start.getCredentials() : options.getCredentials()), endIfIdle);
          if (reserved == null) {
            cancelled.set(true);
            out.onError(tooManyTransactionsStatus().asRuntimeException());
            return false;
          }
          slotRef.set(reserved);
        }
        final ThreadPoolExecutor executor = new ThreadPoolExecutor(1, 1, BIDI_IDLE_THREAD_MS, TimeUnit.MILLISECONDS,
            new LinkedBlockingQueue<>(), r -> {
          final Thread t = new Thread(() -> {
            try {
              r.run();
            } finally {
              DatabaseContext.INSTANCE.releaseCurrentThreadContextsIfIdle();
            }
          }, "grpc-bidi-stream-" + System.nanoTime());
          t.setDaemon(true);
          return t;
        }) {
          @Override
          protected void terminated() {
            releaseSlot.run();
          }
        };
        // The thread is kept between two messages for the transaction bound to it, and only for that
        executor.allowCoreThreadTimeOut(!ownTransaction);
        executorRef.set(executor);
        return true;
      }

      @Override
      public void onError(Throwable t) {
        cleanupAndShutdown.run();
      }

      @Override
      public void onCompleted() {
        // Issue #5041 (TX-6): half-close WITHOUT an explicit COMMIT must roll back. The previous
        // flushCommit(false) actually COMMITTED the buffered rows for PER_ROW/PER_BATCH
        // (db.commit();db.begin()) and left the open transaction leaked for PER_STREAM, contradicting
        // the "commit only on explicit COMMIT" contract. closeQuietly() -> close() rebinds and rolls
        // back the still-open transaction (a no-op if a prior per-batch commit already terminated it)
        // for every mode, then drops the thread-local context - a single rollback path.
        if (executorRef.get() == null) {
          // Never started: no session to answer for
          out.onCompleted();
          return;
        }
        runLast.accept(() -> {
          final boolean sessionOpen = ref.get() != null;
          closeSession.run();
          // The call ends here too, or a client without a deadline waited forever (issue #14529). A session still open is
          // answered with what the half-close did, which the client has to know (it commits nothing; a client transaction is
          // left to its owner, and nothing is said of its outcome, which the owner may have changed since); a COMMIT or a
          // failure already ended the call and SynchronizedStreamObserver drops a second terminal
          if (sessionOpen)
            out.onError(Status.FAILED_PRECONDITION.withDescription(extTxCtxRef.get() != null ?
                "insertBidirectional: the stream was half-closed without COMMIT, the half-close neither commits nor rolls back "
                    + "the client transaction it wrote into, its owner ends it" :
                "insertBidirectional: the stream was half-closed without COMMIT, so what it had not committed yet was rolled back")
                .asRuntimeException());
          else
            out.onCompleted();
        });
      }
    };
  }

  private Object recordValue(final GrpcRecord r, final String col) {
    final GrpcValue v = r.getPropertiesMap().get(col);
    return v == null ? null : fromGrpcValue(v);
  }

  // Merge incoming values onto the matched record (explicit update_columns, else all non-key props).
  // Skips the record's metadata (@rid, @type...; any other @-prefixed name is an ordinary property), absent/null columns (so a
  // field cannot be nulled here), and edge out/in - writing those via set() would bypass the graph engine's vertex edge-list
  // bookkeeping.
  private void applyConflictUpdates(final InsertContext ctx, final GrpcRecord r, final boolean isEdge,
      final MutableDocument existing) {
    final boolean mergeAll = ctx.updateCols.isEmpty();
    final Iterable<String> cols = mergeAll ? r.getPropertiesMap().keySet() : ctx.updateCols;
    for (final String col : cols) {
      if (MutableDocument.isReservedName(col))
        continue;
      if (mergeAll && ctx.keyColsSet.contains(col))
        continue;
      if (isEdge && isEdgeEndpointColumn(col))
        continue;
      final Object value = recordValue(r, col);
      if (value == null)
        continue;
      existing.set(col, value);
    }
  }

  // Backtick-quote a client-supplied identifier (target class / key column) so it cannot inject SQL;
  // values stay parameterized via '?'. Embedded backticks are escaped per the SQL grammar, which
  // also requires at least one character between the backticks.
  private static String quoteName(final String name) {
    if (name == null || name.isEmpty())
      throw new IllegalArgumentException("SQL identifier must not be empty");
    return Identifier.quote(name);
  }

  /** What an upsert by key did: a veto is not "no match", or the caller would insert a second record for the key. */
  private enum UpsertOutcome {NO_MATCH, UPDATED, VETOED}

  // Match an existing row by key and merge onto it; NO_MATCH when none matched (caller then inserts).
  // MutableVertex and MutableEdge both extend MutableDocument, so asDocument().modify() returns the
  // record's real mutable subtype; saveReportingVeto() therefore persists a vertex/edge through its own path.
  private UpsertOutcome tryUpsertByRecord(final InsertContext ctx, final GrpcRecord r, final boolean isEdge) {
    if (ctx.keyCols.isEmpty())
      return UpsertOutcome.NO_MATCH;

    try (final ResultSet rs = ctx.db.query("sql", ctx.keyLookupSql(), keyValues(ctx, r))) {
      if (!rs.hasNext())
        return UpsertOutcome.NO_MATCH;

      final Result res = rs.next();
      if (!res.isElement())
        return UpsertOutcome.NO_MATCH;

      final MutableDocument existing = res.getElement().get().asDocument().modify();
      // The upsert writes the request's values, not values computed from the record read: no stale-read refusal (#8610)
      existing.clearBasedOnStaleRead();
      applyConflictUpdates(ctx, r, isEdge, existing);
      // an update a BeforeRecordUpdateListener vetoed is not counted as one (issue #9974)
      return existing.saveReportingVeto() ? UpsertOutcome.UPDATED : UpsertOutcome.VETOED;
    }
  }

  /**
   * The first of the key columns the row leaves absent or null, the value the key lookup would bind, or null when every key
   * column has a value (issue #13240). A composite key with any part null is as unmatchable as a single null key.
   */
  private String missingKeyColumn(final InsertContext ctx, final GrpcRecord r) {
    for (final String key : ctx.keyCols)
      if (recordValue(r, key) == null)
        return key;
    return null;
  }

  private boolean keyExistsByRecord(final InsertContext ctx, final GrpcRecord r) {
    if (ctx.keyCols.isEmpty())
      return false;
    try (final ResultSet rs = ctx.db.query("sql", ctx.keyLookupSql(), keyValues(ctx, r))) {
      return rs.hasNext();
    }
  }

  /**
   * Issue #14734: a dry run inside a client transaction applies the rows of one call (one chunk of a stream) as one statement of
   * that transaction and takes the statement back to its savepoint afterwards, so what the client wrote before stays and nothing
   * of the dry run does. A key repeated in two chunks of a stream is therefore not seen, as it is not across the batches of a dry
   * run outside a client transaction (see {@code InsertContext.dryRunRowApplied}).
   * <p>
   * The early unique check is armed for the statement only: a key a committed record holds is refused by the row that writes it,
   * as a key taken by an earlier row is, where the real load is refused it by the client's commit. The transaction is the
   * client's, so the check is put back as the client had it.
   * <p>
   * A transaction that gives no savepoint cannot take the rows back, so none is applied and the summary says why.
   * <p>
   * When the statement cannot be taken back exactly (it outgrew {@code arcadedb.txStatementSavepointMaxEntries}) the client
   * transaction is refused its commit, as for any statement that fails that way: the rows of a dry run are never committed. The
   * summary then says so, with an error of the transaction (row index -1).
   */
  private Counts dryRunInClientTransaction(final InsertContext ctx, final Iterator<GrpcRecord> it, final Counts c) {
    final com.arcadedb.database.TransactionContext tx = ((DatabaseInternal) ctx.db).getTransaction();
    final long writesBefore = tx.getCompletedRecordWrites();
    final boolean rollbackOnlyBefore = tx.getRollbackOnlyReason() != null;
    final boolean earlyUniqueCheckBefore = tx.isEarlyUniqueCheckArmed();
    // Counted by the transaction even when it answers no savepoint, so it is always paired with endStatement()
    final StatementSavepoint savepoint = tx.beginStatement();
    try {
      if (savepoint == null) {
        // Answered in the summary and not as a failure of the call, which would end the client's transaction (issue #11961)
        c.err(-1, "CONTRACT_VIOLATION", "validate_only cannot run in this client transaction: it gives no statement savepoint to "
            + "take the rows back to (the transaction is not begun, or arcadedb.txStatementSavepointMaxEntries is 0). No row was "
            + "applied", "");
        return c;
      }
      tx.armEarlyUniqueCheck();
      return insertRowsTagged(ctx, it, c);
    } finally {
      try {
        if (savepoint != null)
          tx.statementFailed(savepoint, writesBefore, DRY_RUN_ROLLBACK);
      } finally {
        tx.endStatement(savepoint);
        if (!earlyUniqueCheckBefore)
          tx.disarmEarlyUniqueCheck();
      }
      if (!rollbackOnlyBefore && tx.getRollbackOnlyReason() != null)
        c.addError(InsertError.newBuilder().setRowIndex(-1).setCode("TRANSACTION_ROLLBACK_ONLY").setField("").setMessage(
            "The rows of validate_only could not be taken back from the client transaction, which can only be rolled back now: "
                + tx.getRollbackOnlyReason()).build());
    }
  }

  /**
   * What the statement of a dry run "failed" with: it is taken back whatever became of its rows. One instance for every call, so
   * it carries no stack trace and takes no suppressed exception: nothing a call leaves on it reaches another.
   */
  private static final class DryRunRollback extends RuntimeException {
    private DryRunRollback() {
      super("validate_only rolls its rows back", null, false, false);
    }
  }

  private static final DryRunRollback DRY_RUN_ROLLBACK = new DryRunRollback();

  /**
   * The values of the key columns of a row as the columns STORE them, which is what a key lookup has to compare. The insert applies the
   * declared type of each column to the value it writes: a DATETIME keeps milliseconds, a DATETIME_SECOND seconds, a DATETIME_MICROS
   * microseconds. A key looked up as the row sent it, an {@link java.time.Instant} with nanoseconds, equals no stored value, so an
   * upsert (CONFLICT_UPDATE) or an ignore (CONFLICT_IGNORE) of a row it has stored already did not find it and inserted it again on every
   * send.
   * <p>
   * The type and its properties are read from the schema for every row, as the insert reads them: a stream outlives the schema
   * it started with, and a property resolved once would convert the key by a declaration the column no longer has.
   */
  private Object[] keyValues(final InsertContext ctx, final GrpcRecord r) {
    final DocumentType type = ctx.db.getSchema().getType(ctx.opts.getTargetClass());
    final Object[] values = new Object[ctx.keyCols.size()];
    for (int i = 0; i < values.length; i++) {
      final String column = ctx.keyCols.get(i);
      final Object value = recordValue(r, column);
      final Property property = value == null ? null : type.getPolymorphicPropertyIfExists(column);
      values[i] = property == null ? value : storedValue(ctx.db, value, property);
    }
    return values;
  }

  private static Object storedValue(final Database db, final Object value, final Property property) {
    try {
      return Type.convert(db, value, property.getType().getJavaImplementation(db), property);
    } catch (final RuntimeException e) {
      // A value the column cannot hold matches nothing, and the insert that follows refuses it with the engine's own message
      return value;
    }
  }

  // ---------- Core insert plumbing ----------

  // @VisibleForTesting
  static final class Counts {

    long received, inserted, updated, ignored, failed;

    final List<InsertError> errors = new ArrayList<>();

    /**
     * The most row errors a summary or an acknowledgement lists, as the time series write summary caps what it lists at 100:
     * {@code failed} still counts every failed row. Unbounded, a load with many bad rows answered a response larger than a default
     * gRPC client accepts (4 MB, about 25,000 failed rows) for a call that had committed the good ones, and held every error in
     * memory for the life of the stream.
     */
    static final int MAX_REPORTED_ERRORS = 1000;

    /**
     * The most bytes the listed row errors take together. A count alone bounds nothing: a message echoes the record that failed
     * ({@code ... not found on record: @D[...]}), so a thousand errors on wide records were again more than the 4 MB a default
     * client reads. 1 MB leaves that client room for the transaction-level errors and the rest of the message.
     */
    static final int MAX_REPORTED_ERROR_BYTES = 1024 * 1024;

    /**
     * The most transaction-level errors (row index -1) listed. A stream or a session that goes on can record one per chunk,
     * for as many chunks as the client sends, so they have a bound of their own, apart from the row errors.
     */
    static final int MAX_REPORTED_CALL_ERRORS = 100;

    /** The most bytes the listed transaction-level errors take together, besides the latest one of a full list. */
    static final int MAX_REPORTED_CALL_ERROR_BYTES = 256 * 1024;

    /** The serialized size of the row errors in {@link #errors}. */
    private int rowErrorBytes;

    /**
     * How many of {@link #errors} are transaction-level, and the serialized size of those listed as they came. The list of
     * them is full once {@link #latestCallError} is set: from then on that one entry is replaced by each new error.
     */
    private int callErrors;
    private int callErrorBytes;

    /** Where the latest transaction-level error sits in {@link #errors} once the list of them is full, otherwise -1. */
    private int latestCallError = -1;

    /** Whether an entry that stays in {@link #errors} already names the leader to send the load to. */
    private boolean redirectKept;

    /**
     * Lists {@code error}, its message cut to what an error description takes anywhere else on this transport
     * ({@link GrpcErrorMapper#boundDescription}). A row error is listed while both row bounds hold. A transaction-level one
     * (row index -1) is bounded apart, see {@link #addCallError}.
     */
    void addError(final InsertError error) {
      final boolean rowError = error.getRowIndex() >= 0;
      if (rowError && (errors.size() - callErrors >= MAX_REPORTED_ERRORS || rowErrorBytes >= MAX_REPORTED_ERROR_BYTES))
        return;

      final String message = error.getMessage();
      final String bounded = GrpcErrorMapper.boundDescription(message);
      // boundDescription answers the same instance when there is nothing to cut
      final InsertError listed = bounded == message ? error : error.toBuilder().setMessage(bounded).build();
      if (rowError) {
        final int size = listed.getSerializedSize();
        if (size > MAX_REPORTED_ERROR_BYTES - rowErrorBytes) {
          // Closes the list, so that it stays the first failed rows and a later, shorter error does not slip in
          rowErrorBytes = MAX_REPORTED_ERROR_BYTES;
          return;
        }
        rowErrorBytes += size;
        errors.add(listed);
      } else
        addCallError(listed);
    }

    /**
     * The first transaction-level errors are listed as they come. Past their count or their bytes one more entry is kept, for
     * the latest of them: the error that ended a load (a failed commit, a rollback) is recorded last and is always listed.
     * One error naming the leader stays listed too, as a client that reads only the summary has no other way to learn it.
     */
    private void addCallError(final InsertError error) {
      if (latestCallError >= 0) {
        if (redirectKept || errors.get(latestCallError).getLeaderAddress().isEmpty())
          errors.remove(latestCallError);
        else {
          // The only one naming the leader: it stays where it is, and the latest takes an entry after it
          redirectKept = true;
          callErrors++;
        }
        latestCallError = errors.size();
      } else {
        final int size = error.getSerializedSize();
        if (callErrors < MAX_REPORTED_CALL_ERRORS - 1 && size <= MAX_REPORTED_CALL_ERROR_BYTES - callErrorBytes) {
          callErrorBytes += size;
          redirectKept |= !error.getLeaderAddress().isEmpty();
        } else
          latestCallError = errors.size();
        callErrors++;
      }
      errors.add(error);
    }

    void add(Counts o) {
      received += o.received;
      inserted += o.inserted;
      updated += o.updated;
      ignored += o.ignored;
      failed += o.failed;
      for (final InsertError error : o.errors)
        addError(error);
    }

    /**
     * Counts the outcome of an upsert by key, answering whether a record matched (so nothing is to be inserted). A write a listener
     * vetoed is counted as ignored: the row was refused on purpose, not applied and not failed (issue #9974).
     */
    boolean upserted(final UpsertOutcome outcome) {
      switch (outcome) {
      case UPDATED -> updated++;
      case VETOED -> ignored++;
      case NO_MATCH -> {
        return false;
      }
      }
      return true;
    }

    /** Counts a create, which a {@code BeforeRecordCreateListener} may have vetoed (issue #9974). */
    void inserted(final boolean created) {
      if (created)
        inserted++;
      else
        ignored++;
    }

    /**
     * For a failure that is no exception the server could have been refused with (a conflict, a missing endpoint, a
     * contract check). One built from an exception goes through {@link ArcadeDbGrpcService#insertError} and {@link #err(InsertError)},
     * which answer a leader refusal as {@code NOT_LEADER} with the leader's address (issue #9930).
     */
    void err(long rowIndex, String code, String msg, String field) {
      failed++;
      addError(InsertError.newBuilder().setRowIndex(rowIndex).setCode(code).setMessage(msg).setField(field).build());
    }

    void err(final InsertError error) {
      failed++;
      addError(error);
    }
  }

  /**
   * Runs on whichever thread the caller hands it: {@code bulkInsert}'s own, a transaction's dedicated executor,
   * or the {@code insertStream} / {@code insertBidirectional} stream executors. The upsert and ignore lookups
   * inside are real SQL, so the protocol tag is set HERE, around the work, rather than on the RPC's entry thread:
   * the streaming RPCs do their work from observer callbacks that hop threads, and a tag set in {@code onNext}
   * never reached the thread the lookup ran on, which metered every conflict probe as {@code internal}
   * (issue #7407). Left alone when the caller already tagged the thread, so {@code bulkInsert}'s outer
   * set/clear pair still owns it.
   */
  private Counts insertRows(final InsertContext ctx, final Iterator<GrpcRecord> it, final Counts c) {
    final boolean tagHere = !GRPC_PROTOCOL.equals(ProtocolContext.get());
    if (tagHere)
      ProtocolContext.set(GRPC_PROTOCOL);
    try {
      if (ctx.externalTransaction && ctx.opts.getValidateOnly())
        return dryRunInClientTransaction(ctx, it, c);
      return insertRowsTagged(ctx, it, c);
    } finally {
      if (tagHere)
        ProtocolContext.clear();
    }
  }

  /**
   * Inserts the rows of one chunk into {@code c}, which the caller owns, so the counts of a chunk that fails part way
   * survive the exception. Deliberately contains no {@code commit()} and no {@code begin()}: inside a
   * client-managed transaction the client owns the lifecycle, and outside one the caller wraps.
   * <p>
   * Issue #8134 depends on that. This runs under {@link #submitToActiveTransaction}, which reports to the
   * caller "your transaction published a commit under this call" by comparing the transaction's commit counter
   * across the task. Adding a commit here would start setting that signal on every streamed chunk, telling a
   * client's retry loop not to replay blocks that are perfectly replayable. If a commit ever does belong here,
   * read {@link GrpcSessionPartialCommitInterceptor} first and give the change a test of its own.
   */
  private Counts insertRowsTagged(final InsertContext ctx, final Iterator<GrpcRecord> it, final Counts c) {

    Schema schema = ctx.db.getSchema();
    DocumentType dt = schema.getType(ctx.opts.getTargetClass());
    final boolean isVertex = dt instanceof VertexType;
    final boolean isEdge = dt instanceof EdgeType;

    // Tell callers their out/in update columns are being ignored, rather than dropping them silently.
    if (isEdge && !ctx.warnedEdgeEndpointUpdateCols && (ctx.updateCols.contains("out") || ctx.updateCols.contains("in"))) {
      ctx.warnedEdgeEndpointUpdateCols = true;
      LogManager.instance().log(this, Level.WARNING,
          "InsertStream upsert on edge type '%s': 'out'/'in' in update_columns_on_conflict are ignored (edge endpoints cannot be re-pointed via upsert)",
          ctx.opts.getTargetClass());
    }

    // Reject blank key columns with a clear client-visible error instead of letting the per-row
    // identifier quoting throw a generic DB_ERROR for every record.
    for (final String kc : ctx.keyCols)
      if (kc == null || kc.isBlank()) {
        c.err(-1, "INVALID_KEY_COLUMN", "key_columns must not contain empty names", "");
        return c;
      }

    // The entry of the stream the rows come from (issue #9875), bound by the stream on this thread
    final RunningQuery runningQuery = RunningQuery.current();

    while (it.hasNext()) {

      // Before each row: a terminated load stops here, and the stream retracts what its mode can
      if (runningQuery != null)
        runningQuery.checkNotTerminated("the insert");

      GrpcRecord r = it.next();

      c.received++;
      ctx.received++;

      final long insertedBefore = c.inserted;
      final long updatedBefore = c.updated;
      try {
        if (ctx.opts.getValidateOnly())
          ctx.requireDryRunTransaction();

        final ConflictMode mode = ctx.opts.getConflictMode();

        // An upsert or ignore matches by key, and a null key matches nothing: inserting the row would write a keyless record
        // on every send, which a UNIQUE index does not stop. Refused as a Cypher MERGE on a null property is (issue #13240)
        final String missingKey = mode == ConflictMode.CONFLICT_UPDATE || mode == ConflictMode.CONFLICT_IGNORE ?
            missingKeyColumn(ctx, r) :
            null;

        if (missingKey != null)
          c.err(c.received - 1, "MISSING_KEY", "Key column '" + missingKey + "' is null or absent: " + mode
              + " matches records by key_columns and a null key matches none, so the row is refused", missingKey);
        else if (isVertex) {
          if (mode == ConflictMode.CONFLICT_UPDATE && c.upserted(tryUpsertByRecord(ctx, r, false))) {
            // matched: counted as updated, or as ignored when a listener vetoed the update
          } else if (mode == ConflictMode.CONFLICT_IGNORE && keyExistsByRecord(ctx, r)) {
            c.ignored++;
          } else {
            final MutableVertex v = ctx.db.newVertex(ctx.opts.getTargetClass());
            applyGrpcRecord(v, r);
            c.inserted(v.saveReportingVeto());
          }
        } else if (isEdge) {
          // Edges must honor conflict_mode / key_columns like documents and vertices. newEdge()
          // persists and links the edge immediately, so the upsert/ignore check has to run before the
          // edge is created, otherwise a match would leave a dangling edge.
          if (mode == ConflictMode.CONFLICT_UPDATE && c.upserted(tryUpsertByRecord(ctx, r, true))) {
            // matched: counted as updated, or as ignored when a listener vetoed the update
          } else if (mode == ConflictMode.CONFLICT_IGNORE && keyExistsByRecord(ctx, r)) {
            c.ignored++;
          } else {
            final String outRid = getStringProp(r, "out");
            final String inRid = getStringProp(r, "in");

            if (outRid == null || inRid == null) {

              c.failed++;

              c.addError(InsertError.newBuilder().setRowIndex(c.received - 1).setCode("MISSING_ENDPOINTS")
                  .setMessage("Edge requires 'out' and 'in'").build());
            } else {
              // Both endpoints are read before the edge is created, as SQL CREATE EDGE does: the engine saves the edge record first
              // and wires it after, so an endpoint refused only then left a stored edge behind a row reported as failed
              final Vertex outV = requireEndpointVertex(ctx.db, outRid);
              requireEndpointVertex(ctx.db, inRid);

              // Under NONE nothing begins a transaction for the row: the edge is saved and then wired, which needs one, so the
              // record stayed stored, wired to neither vertex, under a row reported as failed. A row with no transaction around it is
              // its own
              final boolean ownTransaction = !ctx.db.isTransactionActive();
              if (ownTransaction)
                ctx.db.begin();
              try {
                // Create edge from the OUT vertex. The `in` RID is stored in the edge record; use DatabaseRID so edge.getIn() resolves across threads.
                // The properties go INTO the creation, so one a unique index refuses refuses the create and a listener's veto is the answer
                // to the whole edge: created and then updated, a refusal arrived at the update with the edge already wired (issue #10085)
                final boolean created = ((DatabaseInternal) ctx.db).getGraphEngine()
                    .newEdgeReportingVeto(outV, ctx.opts.getTargetClass(), ctx.db.newRID(inRid), edgeProperties(r)) != null;
                if (ownTransaction)
                  ctx.db.commit();
                // Counted after the row's own commit: a unique index refuses a duplicate there, and a row counted before it was
                // reported as inserted and as failed (or ignored) at once
                c.inserted(created);
              } finally {
                if (ownTransaction && ctx.db.isTransactionActive())
                  ctx.db.rollback();
              }
            }
          }
        } else {
          if (mode == ConflictMode.CONFLICT_UPDATE && c.upserted(tryUpsertByRecord(ctx, r, false))) {
            // matched: counted as updated, or as ignored when a listener vetoed the update
          } else if (mode == ConflictMode.CONFLICT_IGNORE && keyExistsByRecord(ctx, r)) {
            c.ignored++;
          } else {
            final MutableDocument d = ctx.db.newDocument(ctx.opts.getTargetClass());
            applyGrpcRecord(d, r);
            c.inserted(d.saveReportingVeto());
          }
        }

      } catch (DuplicatedKeyException dup) {
        switch (ctx.opts.getConflictMode()) {
          case CONFLICT_IGNORE -> c.ignored++;
          case CONFLICT_ABORT, UNRECOGNIZED -> c.err(c.received - 1, "CONFLICT", insertErrorMessage(dup), "");
          // A concurrent stream inserted this key after our check; the unique index proves it exists
          // now, so retry as an update instead of losing the row. Not exercised by
          // GrpcInsertStreamConflictIT: the race needs two concurrent streams hitting the
          // same new key, which is not deterministically reproducible single-threaded.
          case CONFLICT_UPDATE -> {
            try {
              if (!c.upserted(tryUpsertByRecord(ctx, r, isEdge)))
                // The match vanished between the conflict and the retry (transient MVCC window): report
                // it as a retriable CONFLICT rather than guessing.
                c.err(c.received - 1, "CONFLICT", insertErrorMessage(dup), "");
            } catch (DuplicatedKeyException retryDup) {
              // A third writer can race the retry too: still a retriable conflict.
              c.err(c.received - 1, "CONFLICT", insertErrorMessage(retryDup), "");
            } catch (Exception retryEx) {
              // Anything else (IO error, etc.) is a real failure - do not mask it as a CONFLICT.
              c.err(insertError(c.received - 1, "DB_ERROR", retryEx));
            }
          }
          case CONFLICT_ERROR -> c.err(c.received - 1, "CONFLICT", insertErrorMessage(dup), "");
        }
      } catch (QueryTerminatedException e) {
        // Not a failure of the row: the end of the load
        throw e;
      } catch (Exception e) {
        c.err(insertError(c.received - 1, "DB_ERROR", e));
      }
      if (ctx.opts.getValidateOnly()) {
        // Issue #14734: the row was applied to find out whether the load would refuse it, and is rolled back: nothing is written
        c.inserted = insertedBefore;
        c.updated = updatedBefore;
        ctx.dryRunRowApplied(serverBatchSize(ctx));
        continue;
      }
      if (ctx.ownsTransaction) {
        final long written = c.inserted - insertedBefore + c.updated - updatedBefore;
        ctx.openInserted += c.inserted - insertedBefore;
        ctx.openUpdated += c.updated - updatedBefore;
        if (written > 0)
          ctx.chunkWroteOpenRow();
      }

      // The batch is the stream's, not the chunk's: it spans chunks smaller than server_batch_size (issue #12130)
      if (ctx.opts.getTransactionMode() == TransactionMode.PER_BATCH && ++ctx.inBatch >= serverBatchSize(ctx)) {
        ctx.inBatch = 0;
        ctx.flushCommit(false);
      } else if (ctx.opts.getTransactionMode() == TransactionMode.PER_ROW)
        ctx.flushCommit(false);
    }
    return c;
  }

  private String getStringProp(GrpcRecord r, String key) {
    if (r == null || key == null || key.isEmpty())
      return null;
    GrpcValue v = r.getPropertiesMap().get(key);
    if (v == null)
      return null;
    if (v.getKindCase() == GrpcValue.KindCase.STRING_VALUE)
      return v.getStringValue();
    return String.valueOf(fromGrpcValue(v));
  }

  private int serverBatchSize(InsertContext ctx) {
    return ctx.opts.getServerBatchSize() == 0 ? 1000 : ctx.opts.getServerBatchSize();
  }

  private void applyGrpcRecord(MutableDocument doc, GrpcRecord r) {
    r.getPropertiesMap().forEach((k, grpcVal) -> {
      // Skip the record's metadata, not every @-prefixed name: `@special` is an ordinary property
      if (MutableDocument.isReservedName(k))
        return;
      Object javaVal = fromGrpcValue(grpcVal);
      if (LogManager.instance().isLoggable(this, Level.FINE))
        LogManager.instance().log(this, Level.FINE, "APPLY-DOC %s <= %s -> %s", k, summarizeGrpc(grpcVal),
            summarizeJava(javaVal));
      doc.set(k, javaVal);
    });
  }

  private void applyGrpcRecord(MutableVertex vertex, GrpcRecord r) {
    r.getPropertiesMap().forEach((k, grpcVal) -> {
      // Skip the record's metadata, not every @-prefixed name: `@special` is an ordinary property
      if (MutableDocument.isReservedName(k))
        return;
      Object javaVal = fromGrpcValue(grpcVal);
      if (LogManager.instance().isLoggable(this, Level.FINE))
        LogManager.instance()
            .log(this, Level.FINE, "APPLY-VERTEX %s <= %s -> %s", k, summarizeGrpc(grpcVal), summarizeJava(javaVal));
      vertex.set(k, javaVal);
    });
  }

  /**
   * The properties of an edge row, as the name/value pairs {@code newEdge()} takes: the system fields and the {@code out} / {@code in}
   * columns that name the endpoints left out. The endpoints are the edge's own, and stored as properties they would be two more
   * columns (a copy of {@code @out} and {@code @in}) on every edge the load writes; {@link #createRecordInternal} and
   * {@link #applyConflictUpdates} leave them out as well.
   */
  private Object[] edgeProperties(final GrpcRecord r) {
    final Map<String, GrpcValue> properties = r.getPropertiesMap();
    // Filled by index, once per edge row of a bulk insert. Sized without the two endpoint columns, which every row that reaches here
    // carries (a row with no endpoints is refused before), so the array is trimmed only when a system field was skipped as well
    final int endpointColumns = (properties.containsKey("out") ? 1 : 0) + (properties.containsKey("in") ? 1 : 0);
    final Object[] pairs = new Object[(properties.size() - endpointColumns) * 2];
    int used = 0;
    for (final Map.Entry<String, GrpcValue> entry : properties.entrySet()) {
      // Skip the record's metadata (@rid, @type, @cat, @in, @out...), which a row read from the database carries (any other
      // @-prefixed name is an ordinary property, MutableDocument.isReservedName) and the out / in columns that name the endpoints
      final String name = entry.getKey();
      if (MutableDocument.isReservedName(name) || isEdgeEndpointColumn(name))
        continue;
      final Object javaVal = fromGrpcValue(entry.getValue());
      if (LogManager.instance().isLoggable(this, Level.FINE))
        LogManager.instance().log(this, Level.FINE, "APPLY-EDGE %s <= %s -> %s", name, summarizeGrpc(entry.getValue()),
            summarizeJava(javaVal));
      pairs[used++] = name;
      pairs[used++] = javaVal;
    }
    return used == pairs.length ? pairs : Arrays.copyOf(pairs, used);
  }

  /**
   * Whether {@code name} is one of the two columns that name an edge row's endpoints. They are read to wire the edge and are never
   * its properties: every path that writes an edge's properties asks here, so none of them can store the endpoints a second time.
   */
  private static boolean isEdgeEndpointColumn(final String name) {
    return "out".equals(name) || "in".equals(name);
  }

  private Object fromGrpcValue(GrpcValue v) {
    if (v == null)
      return dbgDec("fromGrpcValue", v, null, null);
    switch (v.getKindCase()) {
      case BOOL_VALUE:
        return dbgDec("fromGrpcValue", v, v.getBoolValue(), null);
      case INT32_VALUE:
        return dbgDec("fromGrpcValue", v, v.getInt32Value(), null);
      case INT64_VALUE:
        return dbgDec("fromGrpcValue", v, v.getInt64Value(), null);
      case FLOAT_VALUE:
        return dbgDec("fromGrpcValue", v, v.getFloatValue(), null);
      case DOUBLE_VALUE:
        return dbgDec("fromGrpcValue", v, v.getDoubleValue(), null);
      case STRING_VALUE:
        // Issue #9969: a zoned datetime or a time of day travels as text tagged with its logical type
        return dbgDec("fromGrpcValue", v, GrpcTemporalCodec.decodeString(v.getStringValue(), v.getLogicalType()), null);
      case BYTES_VALUE:
        return dbgDec("fromGrpcValue", v, v.getBytesValue().toByteArray(), null);
      case TIMESTAMP_VALUE:
        // Issue #4149: an Instant keeps nanosecond precision for DATETIME_MICROS / DATETIME_NANOS. Issue #11956: a timestamp
        // tagged "date" is a LocalDate
        return dbgDec("fromGrpcValue", v, GrpcTypeConverter.decodeTimestamp(v.getTimestampValue(), v.getLogicalType()), null);
      case LINK_VALUE:
        return dbgDec("fromGrpcValue", v, new RID(v.getLinkValue().getRid()), null);

      case DECIMAL_VALUE: {
        var d = v.getDecimalValue();
        return dbgDec("fromGrpcValue", v, GrpcTypeConverter.toBigDecimal(d), null);
      }

      case LIST_VALUE: {
        var out = new ArrayList<>();
        for (GrpcValue e : v.getListValue().getValuesList())
          out.add(fromGrpcValue(e));
        return dbgDec("fromGrpcValue", v, out, null);
      }

      case FLOAT_ARRAY_VALUE:
        // Issue #11714: straight into the float[] an ARRAY_OF_FLOATS property and the vector functions take, no element boxed
        return dbgDec("fromGrpcValue", v, GrpcPackedArrays.toFloats(v.getFloatArrayValue()), null);

      case DOUBLE_ARRAY_VALUE:
        return dbgDec("fromGrpcValue", v, GrpcPackedArrays.toDoubles(v.getDoubleArrayValue()), null);

      case MAP_VALUE: {
        var out = new LinkedHashMap<String, Object>();
        v.getMapValue().getEntriesMap().forEach((k, vv) -> out.put(k, fromGrpcValue(vv)));
        return dbgDec("fromGrpcValue", v, out, null);
      }

      case EMBEDDED_VALUE:
        // Issue #14733: decoded by GrpcTypeConverter, the one place that carries the type as the "@type" entry. This arm was a
        // copy of that one and both dropped the type: a second copy is how the next change reaches one route and not the other
        return dbgDec("fromGrpcValue", v, GrpcTypeConverter.fromGrpcValue(v), null);

      case KIND_NOT_SET:
        return dbgDec("fromGrpcValue", v, null, null);
    }
    return dbgDec("fromGrpcValue", v, null, null);
  }

  /**
   * The collection {@link #fromGrpcValue} built, with every nested float_array_value (a {@code float[]}) replaced by the list of its
   * elements: a STRING property then writes it as its content, as it writes the top-level one and a nested double_array_value,
   * where the engine refuses a nested {@code float[]} (issue #14919). The list and maps are the mutable ones fromGrpcValue made.
   */
  @SuppressWarnings("unchecked")
  private static Object nestedFloatArraysAsLists(final Object value) {
    if (value instanceof float[] floats) {
      final List<Float> list = new ArrayList<>(floats.length);
      for (final float f : floats)
        list.add(f);
      return list;
    }
    if (value instanceof List<?> list) {
      final ListIterator<Object> it = ((List<Object>) list).listIterator();
      while (it.hasNext())
        it.set(nestedFloatArraysAsLists(it.next()));
    } else if (value instanceof Map<?, ?> map)
      ((Map<Object, Object>) map).replaceAll((k, e) -> nestedFloatArraysAsLists(e));
    return value;
  }

  /** A budget for one outgoing message, sized by the server's {@code arcadedb.grpc.maxMessageSize}. */
  private GrpcEncodingBudget newEncodingBudget() {
    return GrpcEncodingBudget.of(serverConfiguration());
  }

  /**
   * A budget for a message that holds its records itself (a batch of StreamQuery, ExecuteCommandResponse, LookupByRidResponse):
   * their values sit one level less deep than in an ExecuteQueryResponse, so one more level of them is one a client reads.
   */
  private GrpcEncodingBudget newRecordEncodingBudget() {
    return newEncodingBudget().valuesAt(GrpcEncodingBudget.RECORD_VALUE_DEPTH);
  }

  /** A facet value: it gets a budget of its own, counting its nesting from where a facet bucket places it. */
  private GrpcValue toGrpcValue(final Object o) {
    return toGrpcValue(o, null, newEncodingBudget().valuesAt(GrpcEncodingBudget.FACET_VALUE_DEPTH));
  }

  /**
   * Encodes {@code o} for the client, charging every value to {@code budget}, the one of the outgoing message the value goes
   * out in. The encoding stops with {@code RESOURCE_EXHAUSTED} once the message would be larger than the server accepts, or would nest
   * deeper than a protobuf decoder reads (see {@link GrpcEncodingBudget#MAX_MESSAGE_DEPTH}).
   */
  private GrpcValue toGrpcValue(final Object o, final ProjectionConfig pc, final GrpcEncodingBudget budget) {

    // This method runs per value on the read hot path (recursively for collections/maps), so all
    // FINE logging is guarded to avoid building the delegated varargs array at the default log level.
    final boolean debug = LogManager.instance().isLoggable(this, Level.FINE);

    if (debug)
      LogManager.instance().log(this, Level.FINE, "toGrpcValue(): Converting\n   value = %s\n   class = %s", summarizeJava(o),
          o == null ? "null" : o.getClass().getName());

    budget.chargeValue();

    if (o instanceof JsonElement je) {
      return gsonToGrpc(je, budget);
    }

    // Null, booleans, numbers, text, bytes, temporals (issue #9969), RIDs and decimals: the arms GrpcTypeConverter shares, so the
    // search and time series RPCs encode a value exactly as this one does (issue #11207)
    final GrpcValue scalar = GrpcTypeConverter.toGrpcScalar(o);
    if (scalar != null)
      return dbgEnc(debug, o, budget.chargeScalar(scalar));

    if (o instanceof Document edoc && edoc.getIdentity() == null) {
      GrpcEmbedded.Builder eb = GrpcEmbedded.newBuilder();
      if (edoc.getType() != null)
        eb.setType(edoc.getTypeName());
      budget.descend(GrpcEncodingBudget.MAP_LEVELS);
      try {
        for (String k : edoc.getPropertyNames()) {
          eb.putFields(k, toGrpcValue(edoc.get(k), pc, budget));
        }
      } finally {
        budget.ascend(GrpcEncodingBudget.MAP_LEVELS);
      }
      return dbgEnc(debug, o, GrpcValue.newBuilder().setEmbeddedValue(eb.build()).build());
    }

    // ===== PROJECTION-AWARE Document handling =====
    if (o instanceof Document doc) {

      final boolean inProjection = pc != null && pc.include;

      if (!inProjection) {
        // Not a projection row: send as LINK if possible, else fall back
        if (doc.getIdentity() != null && doc.getIdentity().isValid()) {
          if (debug)
            LogManager.instance()
                .log(this, Level.FINE, "GRPC-ENC [toGrpcValue] DOC-NON-PROJECTION -> LINK rid=%s", doc.getIdentity());
          return linkTo(doc, budget);
        }
        // No identity → treat as EMBEDDED-like MAP
        if (debug)
          LogManager.instance().log(this, Level.FINE, "GRPC-ENC [toGrpcValue] DOC-NON-PROJECTION (no rid) -> MAP");
        GrpcMap.Builder mb = GrpcMap.newBuilder();
        budget.descend(GrpcEncodingBudget.MAP_LEVELS);
        try {
          if (doc.getType() != null)
            mb.putEntries("@type", budget.placed(GrpcValue.newBuilder().setStringValue(doc.getTypeName()).build()));
          for (String k : doc.getPropertyNames()) {
            mb.putEntries(k, toGrpcValue(doc.get(k), pc, budget));
          }
        } finally {
          budget.ascend(GrpcEncodingBudget.MAP_LEVELS);
        }
        return GrpcValue.newBuilder().setMapValue(mb.build()).build();
      }

      // In a PROJECTION row: obey encoding mode
      ProjectionEncoding enc = pc.enc;

      // 3.1 LINK mode
      if (enc == ProjectionEncoding.PROJECTION_AS_LINK) {
        if (doc.getIdentity() != null && doc.getIdentity().isValid()) {
          if (debug)
            LogManager.instance().log(this, Level.FINE, "GRPC-ENC [toGrpcValue] PROJECTION -> LINK rid=%s",
                doc.getIdentity());
          return linkTo(doc, budget);
        }
        // No rid: fall back to MAP
        if (debug)
          LogManager.instance().log(this, Level.FINE, "GRPC-ENC [toGrpcValue] PROJECTION LINK fallback -> MAP (no rid)");
        enc = ProjectionEncoding.PROJECTION_AS_MAP;
      }

      // 3.2 MAP mode
      if (enc == ProjectionEncoding.PROJECTION_AS_MAP) {
        if (debug)
          LogManager.instance().log(this, Level.FINE, "GRPC-ENC [toGrpcValue] PROJECTION -> MAP rid=%s type=%s",
              doc.getIdentity() != null ? doc.getIdentity() : "null", doc.getType() != null ? doc.getTypeName() :
                  "null");
        GrpcMap.Builder mb = GrpcMap.newBuilder();

        budget.descend(GrpcEncodingBudget.MAP_LEVELS);
        try {
          // meta: the keys the top-level record carries (issue #13545), each one counted by the soft limit and by the budget of
          // the message
          if (doc.getIdentity() != null && doc.getIdentity().isValid())
            putProjectedMeta(mb, pc, budget, Property.RID_PROPERTY, ridValue(doc.getIdentity()));
          if (doc.getType() != null)
            putProjectedMeta(mb, pc, budget, Property.TYPE_PROPERTY, GrpcValue.newBuilder().setStringValue(doc.getTypeName()).build());

          putProjectedMeta(mb, pc, budget, Property.CAT_PROPERTY, categoryOf(doc));

          if (doc instanceof Edge edge) {
            if (edge.getOut() != null)
              putProjectedMeta(mb, pc, budget, Property.OUT_PROPERTY, ridValue(edge.getOut()));
            if (edge.getIn() != null)
              putProjectedMeta(mb, pc, budget, Property.IN_PROPERTY, ridValue(edge.getIn()));
          }

          for (String k : doc.getPropertyNames()) {
            GrpcValue child = toGrpcValue(doc.get(k), pc, budget); // recurse with config
            int add = GrpcTypeConverter.bytesOf(k) + child.getSerializedSize();
            if (pc.wouldExceed(add)) {
              if (debug)
                LogManager.instance()
                    .log(this, Level.FINE, """
                            GRPC-ENC [toGrpcValue] PROJECTION MAP soft-limit hit; skipping '%s' \
                            (limit=%s, used~%s)""",
                        k,
                        pc.softLimitBytes, pc.used.get());
              pc.truncated = true;
              break;
            }
            budget.charge(k.length());
            mb.putEntries(k, child);
          }
        } finally {
          budget.ascend(GrpcEncodingBudget.MAP_LEVELS);
        }

        return GrpcValue.newBuilder().setMapValue(mb.build()).build();
      }

      // 3.3 JSON mode
      if (enc == ProjectionEncoding.PROJECTION_AS_JSON) {
        if (debug)
          LogManager.instance().log(this, Level.FINE, "GRPC-ENC [toGrpcValue] PROJECTION -> JSON rid=%s type=%s",
              doc.getIdentity() != null ? doc.getIdentity() : "null", doc.getType() != null ? doc.getTypeName() :
                  "null");

        try {

          // Let ArcadeDB serialize the document/result properly

          boolean hasEmptyCollection = false;
          for (String k : doc.getPropertyNames()) {
            Object v = doc.get(k);
            if (v instanceof Collection<?> c && c.isEmpty()) {
              hasEmptyCollection = true;
              break;
            }
          }

          var json = (hasEmptyCollection ? SAFE : FAST).serializeDocument(GrpcLinkedRIDsInterceptor.checked(doc));

          byte[] jsonBytes = json.toString().getBytes(StandardCharsets.UTF_8);

          // Soft limit handling: against what is LEFT of the request's budget, as the MAP encoding counts it. Each record checked
          // against the whole budget let a list of them, each under the limit, add up to many times it (issue #11048)
          if (pc.softLimitBytes > 0 && pc.used.get() + jsonBytes.length > pc.softLimitBytes) {
            pc.truncated = true;
            if (debug)
              LogManager.instance().log(this, Level.FINE, """
                      GRPC-ENC [toGrpcValue] PROJECTION JSON soft-limit hit; \
                      size=%s limit=%s""",
                  jsonBytes.length,
                  pc.softLimitBytes);
            // Prefer a RID fallback if we have one
            if (doc.getIdentity() != null && doc.getIdentity().isValid()) {
              return linkTo(doc, budget);
            } else {
              jsonBytes = "{\"__truncated\":true}".getBytes(StandardCharsets.UTF_8);
            }
          } else {
            pc.used.addAndGet(jsonBytes.length);
          }

          budget.charge(jsonBytes.length);

          return GrpcValue.newBuilder().setBytesValue(ByteString.copyFrom(jsonBytes)).setLogicalType("json")
              .build();
        } catch (final StatusRuntimeException e) {
          // the message is too large: the MAP fallback below would meet the same ceiling
          throw e;
        } catch (Throwable t) {
          // Safe fallback: send as MAP (typed GrpcValue tree)
          LogManager.instance().log(this, Level.WARNING,
              "GRPC-ENC [toGrpcValue] PROJECTION_AS_JSON failed for rid=%s type=%s, falling back to MAP; err=%s",
              doc.getIdentity() != null ? doc.getIdentity() : "null", doc.getType() != null ? doc.getTypeName() :
                  "null",
              t.toString());

          GrpcMap.Builder mb = GrpcMap.newBuilder();

          budget.descend(GrpcEncodingBudget.MAP_LEVELS);
          try {
            if (doc.getIdentity() != null && doc.getIdentity().isValid()) {
              mb.putEntries("@rid", linkTo(doc, budget));
            }
            if (doc.getType() != null) {
              mb.putEntries("@type", budget.placed(GrpcValue.newBuilder().setStringValue(doc.getTypeName()).build()));
            }
            for (String k : doc.getPropertyNames()) {
              mb.putEntries(k, toGrpcValue(doc.get(k), pc, budget));
            }
          } finally {
            budget.ascend(GrpcEncodingBudget.MAP_LEVELS);
          }

          return GrpcValue.newBuilder().setMapValue(mb.build()).build();
        }
      }

      // Shouldn't get here, but fall back
      if (debug)
        LogManager.instance()
            .log(this, Level.FINE, "GRPC-ENC [toGrpcValue] PROJECTION unknown encoding %s; falling back to LINK/STRING",
                enc.name());
      if (doc.getIdentity() != null && doc.getIdentity().isValid()) {
        return linkTo(doc, budget);
      }

      // else small MAP fallback
      GrpcMap.Builder mb = GrpcMap.newBuilder();
      budget.descend(GrpcEncodingBudget.MAP_LEVELS);
      try {
        for (String k : doc.getPropertyNames())
          mb.putEntries(k, toGrpcValue(doc.get(k), pc, budget));
      } finally {
        budget.ascend(GrpcEncodingBudget.MAP_LEVELS);
      }
      return GrpcValue.newBuilder().setMapValue(mb.build()).build();
    }

    // a path as its {_type, nodes, relationships, length} map rather than its toString() (issue #9913)
    if (o instanceof TraversalPath path)
      return toGrpcValue(path.toMap(), pc, budget);

    // Issue #11048: every container arm below recurses WITH the request's projection config, as the document arms above do. A
    // record reached through a list, a map or an array (SELECT both('E') AS n) is a projected value like a top-level one: without
    // the config it was sent as a bare link where HTTP answers the record, and soft_limit_bytes never saw its bytes.
    // Issue #11044: the Iterable arm covers what out(), in(), outE(), inE() and the other graph functions return, a lazy
    // Iterable that is not a Collection, and the Iterator arm a nested result set: both are lists on the wire, as the HTTP
    // serializer sends them. The arms are GrpcTypeConverter's (issue #11207), so no container can be added to one encoder only.
    // Ahead of the Identifiable and Result arms below safely: every record (vertex, edge, document) took a Document arm above,
    // and neither a RID nor a Result is a Map, an Iterable or an Iterator
    final GrpcValue container = GrpcTypeConverter.toGrpcContainer(o, e -> toGrpcValue(e, pc, budget), budget);
    if (container != null)
      return dbgEnc(debug, o, container);

    // RID/Identifiable string fallback
    if (o instanceof Identifiable id)
      return dbgEnc(debug, o, linkTo(id, budget));

    // Support ArcadeDB Result/ResultInternal as structural MAP
    if (o instanceof Result res) {
      GrpcMap.Builder mb = GrpcMap.newBuilder();
      final Document element = res.isElement() ? res.toElement() : null;
      // A nested SELECT *, !@rid row keeps its exclusions too, as the top-level row does in convertResultToGrpcRecord (issue #11942)
      final Set<String> excluded = element != null && res instanceof ResultInternal internal ? internal.getProjectionExcludes() : null;
      // A result that is just a record (a sub-query row) is that record, encoded as the request asks for records. Ahead of the
      // descend below: the record's own arm counts the levels it writes, and counting them here too refused a row a client reads
      if (element != null && excluded == null && res.getPropertyNames().equals(element.getPropertyNames()))
        return toGrpcValue(element, pc, budget);
      budget.descend(GrpcEncodingBudget.MAP_LEVELS);
      try {
        if (element != null) {
          // A row with columns of its own besides the record (SELECT *, name AS alias; a Cypher RETURN n row): its columns, with
          // the record's @rid, @type, @cat and, for an edge, @out and @in, as the HTTP serializer sends it (issue #13545)
          if (!isExcluded(excluded, Property.CAT_PROPERTY))
            mb.putEntries(Property.CAT_PROPERTY, chargedCategoryOf(element, budget));
          if (element instanceof Edge edge) {
            if (edge.getOut() != null && !isExcluded(excluded, Property.OUT_PROPERTY))
              mb.putEntries(Property.OUT_PROPERTY, chargedRidValue(edge.getOut(), budget));
            if (edge.getIn() != null && !isExcluded(excluded, Property.IN_PROPERTY))
              mb.putEntries(Property.IN_PROPERTY, chargedRidValue(edge.getIn(), budget));
          }
          if (element.getIdentity() != null && element.getIdentity().isValid() && !isExcluded(excluded, Property.RID_PROPERTY))
            mb.putEntries(Property.RID_PROPERTY, linkTo(element, budget));
          if (element.getType() != null && !isExcluded(excluded, Property.TYPE_PROPERTY))
            mb.putEntries(Property.TYPE_PROPERTY, budget.placed(GrpcValue.newBuilder().setStringValue(element.getTypeName()).build()));
        }
        // ONE PASS OVER THE RECORD BEHIND THE ROW, NOT ONE PER PROPERTY (issue #11738)
        for (final Map.Entry<String, Object> property : ResultInternal.propertiesOf(res).entrySet())
          mb.putEntries(property.getKey(), toGrpcValue(property.getValue(), pc, budget));
      } catch (final StatusRuntimeException e) {
        // the message is too large or too deep: a row that stopped here would answer fewer columns than it has
        throw e;
      } catch (Throwable ignore) {
      } finally {
        budget.ascend(GrpcEncodingBudget.MAP_LEVELS);
      }

      return dbgEnc(debug, o, GrpcValue.newBuilder().setMapValue(mb.build()).build());
    }

    // Fallback
    if (debug)
      LogManager.instance()
          .log(this, Level.FINE, "GRPC-ENC [toGrpcValue] FALLBACK-TO-STRING for class=%s value=%s",
              o.getClass().getName(),
              summarizeJava(o));

    return dbgEnc(debug, o, budget.chargeScalar(GrpcTypeConverter.toGrpcString(o)));
  }

  /**
   * The options with the database of the message that carries them: {@code BulkInsertRequest.database} and {@code Start.database}
   * are documented as the database of the call, as {@code InsertChunk.database} is for InsertStream (issue #6597), which wins over
   * the one in the options. Both were ignored, so a call that named its database there and not in the options was refused with
   * "Invalid database name: name is required".
   */
  private static InsertOptions withDatabase(final InsertOptions options, final String database) {
    return database.isEmpty() ? options : options.toBuilder().setDatabase(database).build();
  }

  /** The link a record is sent as, refused when it would sit deeper in the message than a client reads (issue #14141). */
  private static GrpcValue linkTo(final Identifiable record, final GrpcEncodingBudget budget) {
    return budget.placed(
        GrpcValue.newBuilder().setLinkValue(GrpcLink.newBuilder().setRid(GrpcLinkedRIDsInterceptor.text(record.getIdentity())).build()).setLogicalType("rid")
            .build());
  }

  private InsertOptions defaults(InsertOptions in) {
    InsertOptions.Builder b = in.toBuilder();
    if (in.getServerBatchSize() == 0)
      b.setServerBatchSize(1000);
    if (in.getTransactionMode() == TransactionMode.UNRECOGNIZED)
      b.setTransactionMode(TransactionMode.PER_BATCH);
    return b.build();
  }

  private static <T> T require(T v, String msg) {
    if (v == null)
      throw Status.FAILED_PRECONDITION.withDescription(msg).asRuntimeException();
    return v;
  }

  private static Timestamp ts(long ms) {
    return Timestamp.newBuilder().setSeconds(ms / 1000).setNanos((int) ((ms % 1000) * 1_000_000)).build();
  }

  private final class InsertContext implements AutoCloseable {

    protected Counts totals;

    final InsertOptions opts;

    final Database db;

    final List<String> keyCols;
    final List<String> updateCols;
    final Set<String> keyColsSet;

    // Mutable latch (single-stream, no concurrent access): set once after the "out/in in
    // update_columns ignored for edges" warning fires so it is logged at most once per stream.
    boolean warnedEdgeEndpointUpdateCols;
    final boolean externalTransaction;

    long startedAt;

    final String sessionId = UUID.randomUUID().toString();
    long received = 0;

    // Issue #12130: whether this context begins, and so holds, a transaction of its own to commit. Not under NONE (the caller
    // manages it, the rows are stored as they come), not for validate_only (its transaction is always rolled back, issue #14734)
    // and not inside a client transaction (the client owns it): in each of those a failure has no transaction of the stream's to
    // lose
    final boolean ownsTransaction;

    // Issue #12130: the rows of the PER_BATCH batch open so far, carried across chunks, and the rows inserted and updated
    // in the transaction this context holds open, which a failed commit or a rollback takes with it. Reset by every commit.
    // The open rows are counted only when the context owns a transaction
    int  inBatch;
    // Whether a commit of this context has stored rows: after one, a failure leaves a partial load, not nothing
    boolean committedAny;
    long openInserted;
    long openUpdated;

    // Issue #15520: the InsertBidirectional chunk being applied (0 for the other insert calls, which answer no chunk on its own),
    // and the chunks with a row in the open transaction. That transaction spans chunks under PER_BATCH and PER_STREAM, so a commit
    // that fails, or a rollback, takes rows of chunks acknowledged before with it, not only rows of the chunk it ends in. One bit
    // per chunk, set only for the chunks that wrote into the transaction (a chunk whose rows were all ignored or failed lost
    // nothing), cleared by every commit over the range [firstOpenChunk, lastOpenChunk] alone, so a commit per row stays cheap
    int            applyingChunk;
    private BitSet openChunks;
    private int    firstOpenChunk;
    private int    lastOpenChunk;

    /** The chunk being applied ({@link #applyingChunk}) has written a row into the open transaction. */
    void chunkWroteOpenRow() {
      if (applyingChunk < 1 || applyingChunk == lastOpenChunk)
        return;
      if (openChunks == null)
        openChunks = new BitSet();
      openChunks.set(applyingChunk);
      if (firstOpenChunk == 0)
        firstOpenChunk = applyingChunk;
      lastOpenChunk = applyingChunk;
    }

    /**
     * Adds to {@code chunks} every chunk with a row in the open transaction: what a failure of that transaction loses. To be called
     * before the transaction is ended, while the open rows are still known.
     */
    void addOpenChunksTo(final BitSet chunks) {
      if (firstOpenChunk > 0)
        chunks.or(openChunks);
    }

    // Issue #4644: ArcadeDB transactions are bound to the calling thread via the DatabaseContext
    // ThreadLocal. The gRPC serializing executor may run onNext (which calls db.begin()) and
    // onCompleted (which calls db.commit()) on different pool threads, so the transaction begun on
    // one callback thread must be explicitly re-bound onto whichever thread runs the next callback,
    // otherwise the deferred commit fails with "Transaction not begun". We capture the active
    // transaction and its security user here and re-apply them in bindToCurrentThread().
    private com.arcadedb.database.TransactionContext tx;
    private SecurityDatabaseUser                     txUser;

    // The user the stream authenticated as, resolved again by refreshUser() before each chunk: txUser alone is the user as
    // it stood on the first chunk. Null when the server authenticates nobody
    private final GrpcCallUser user;

    // The statement of the key lookup of CONFLICT_UPDATE / CONFLICT_IGNORE. It depends on the options alone, so it is built
    // for the first row and bound again for every other one, instead of being assembled row by row
    private String keyLookupSql;

    String keyLookupSql() {
      if (keyLookupSql == null) {
        final StringBuilder sql = new StringBuilder("SELECT FROM ").append(quoteName(opts.getTargetClass())).append(" WHERE ");
        for (int i = 0; i < keyCols.size(); i++) {
          if (i > 0)
            sql.append(" AND ");
          sql.append(quoteName(keyCols.get(i))).append(" = ?");
        }
        keyLookupSql = sql.toString();
      }
      return keyLookupSql;
    }

    InsertContext(InsertOptions opts) {

      this.opts = opts;

      this.db = getDatabase(opts.getDatabase(), opts.getCredentials());
      this.user = GrpcCallUser.of(arcadeServer, resolvedUsername(opts.getCredentials()));
      // Checked before anything is begun or written: the first message of a stream can arrive long after the call started
      if (user != null)
        user.live();

      this.keyCols = opts.getKeyColumnsList();
      this.keyColsSet = Set.copyOf(this.keyCols);

      this.updateCols = opts.getUpdateColumnsOnConflictList();
      this.externalTransaction = false;

      this.ownsTransaction = beginsTransactionToCommit(opts);
      // Issue #14734: a dry run applies its rows in a transaction of its own as well, which is always rolled back
      if (opts.getValidateOnly())
        beginDryRunTransaction();
      else if (ownsTransaction)
        db.begin();

      // Issue #4806: if anything after db.begin() throws, the caller never receives this context (it is
      // not yet stored in ctxRef), so its mid-stream failure path cannot roll the just-begun transaction
      // back - it would leak, bound to this pooled gRPC thread. Clean up our own transaction before
      // propagating the failure.
      try {
        captureTransaction();
      } catch (final RuntimeException e) {
        abortTransaction();
        throw e;
      }
    }

    /**
     * Constructs an InsertContext that uses the given database (typically from an external
     * {@link TransactionContext}) instead of resolving one from the options. The caller is
     * responsible for managing the transaction lifecycle: begin/commit/rollback are skipped.
     */
    InsertContext(final Database externalDb, final InsertOptions opts, final GrpcCallUser user) {
      this.opts = opts;
      this.db = externalDb;
      this.user = user;
      this.externalTransaction = true;
      this.ownsTransaction = false;
      this.keyCols = opts.getKeyColumnsList();
      this.keyColsSet = Set.copyOf(this.keyCols);
      this.updateCols = opts.getUpdateColumnsOnConflictList();
      // Skip db.begin() — the external transaction is already active on the executor thread.
      // Skip captureTransaction() — the external TransactionContext manages its own lifecycle.
    }

    /**
     * Resolves the user of the stream as it stands now, before a chunk (or the end of the stream) runs: the rows of the chunk
     * are written with what that user holds, not with what it held on the first chunk, and a user that was dropped, or whose
     * password changed, since the stream began ends the stream. Applied to the calling thread's context when it holds one for
     * the database; {@link #bindToCurrentThread()} carries it to the thread a transaction is moved to. A stream in a client
     * transaction only checks the user: its rows run on the transaction's own thread, which resolves its owner itself.
     *
     * @throws GrpcCallUser.NoLongerValid when the user can no longer act
     */
    void refreshUser() {
      if (user == null)
        return;

      if (externalTransaction) {
        user.live();
        return;
      }

      txUser = user.bindTo(db);
    }

    /**
     * Issue #4644: re-bind the transaction begun on a previous callback thread onto the thread that
     * is about to run the current callback. gRPC serializes a call's StreamObserver callbacks but
     * does not pin them to a single thread, so begin/insert/commit can land on different pool
     * threads. This is a no-op when the transaction is already bound to the current thread (the
     * common no-hop case), so it never rolls back its own active transaction.
     */
    void bindToCurrentThread() {
      if (tx == null)
        return;

      final DatabaseContext.DatabaseContextTL tl = DatabaseContext.INSTANCE.getContextIfExists(db.getDatabasePath());
      if (tl != null && tl.getLastTransaction() == tx)
        return; // already bound to this thread

      final DatabaseContext.DatabaseContextTL rebound = DatabaseContext.INSTANCE.init((DatabaseInternal) db, tx);
      rebound.setCurrentUser(txUser);
    }

    /**
     * Issue #5041 (TX-4): detach the captured transaction from the current thread's
     * {@link DatabaseContext} WITHOUT rolling it back, so a still-open insert-stream transaction is
     * never left parked on a shared gRPC pool thread between callbacks. Left parked, an unrelated
     * request that reuses the same pool thread calls {@link DatabaseContext#init(DatabaseInternal)},
     * which rolls back whatever transaction it finds bound to the thread - silently discarding this
     * stream's rows. {@link #bindToCurrentThread()} re-attaches the transaction on the next callback.
     * The captured {@code tx} handle keeps the transaction (and its buffered rows) alive across the
     * detach. No-op when there is no captured transaction or it is not bound to this thread.
     */
    void unbindFromCurrentThread() {
      if (tx == null)
        return;

      final DatabaseContext.DatabaseContextTL tl = DatabaseContext.INSTANCE.getContextIfExists(db.getDatabasePath());
      if (tl != null && tl.getLastTransaction() == tx)
        DatabaseContext.INSTANCE.removeContext(db.getDatabasePath());
    }

    /**
     * Issue #4644: snapshot the transaction (and its security user) currently bound to this thread so
     * it can be re-bound on the next callback thread by {@link #bindToCurrentThread()}.
     */
    private void captureTransaction() {
      final DatabaseContext.DatabaseContextTL tl = DatabaseContext.INSTANCE.getContextIfExists(db.getDatabasePath());
      if (tl != null) {
        tx = tl.getLastTransaction();
        txUser = tl.getCurrentUser();
      } else {
        tx = null;
        txUser = null;
      }
    }

    /**
     * Issue #4806: abort the in-flight transaction after a transaction-level failure. Rolls back the
     * transaction if it is still active on the calling thread - which releases its locks and clears
     * this thread's binding - and drops the captured handle so the (now dead) transaction is never
     * re-bound onto a pooled gRPC thread. Idempotent and best-effort: a mid-stream commit failure has
     * usually already terminated the transaction (isTransactionActive() == false), in which case this
     * only clears the handle. Must be called on the thread whose context holds the transaction.
     *
     * @return {@code true} if an active transaction was actually rolled back (its uncommitted rows are
     *         no longer in the database); {@code false} if there was nothing to roll back (the
     *         transaction had already been terminated by a failed commit, so earlier batches persisted).
     */
    boolean abortTransaction() {
      try {
        if (db.isTransactionActive()) {
          db.rollback();
          return true;
        }
        return false;
      } catch (final Exception ignore) {
        // best-effort: the engine may have already rolled the transaction back on the failed commit
        return false;
      } finally {
        tx = null;
      }
    }

    void flushCommit(boolean end) {

      if (externalTransaction)
        return; // external transaction owns commit/rollback

      if (opts.getValidateOnly()) {
        // Issue #14734: what the dry run applied is never committed
        if (end)
          abortTransaction();
        return;
      }
      switch (opts.getTransactionMode()) {
        case PER_ROW, PER_BATCH -> {
          commit();
          if (!end) {
            db.begin();
            captureTransaction();
          } else
            tx = null;
        }
        case PER_REQUEST, PER_STREAM -> {
          if (end) {
            commit();
            tx = null;
          }
        }
        default -> {
        }
      }
    }

    /** Commits the open transaction: its rows stand from here on, whatever becomes of the next one. */
    private void commit() {
      db.commit();
      if (openInserted + openUpdated > 0)
        committedAny = true;
      forgetOpenRows();
    }

    /**
     * Ends the transaction a failed chunk leaves behind and begins the next one, for a stream that goes on after the
     * failure ({@code InsertBidirectional}). A failed commit has already ended the transaction, and without a new one every
     * later chunk and the final {@code COMMIT} fail with "Transaction not begun"; any other failure leaves it open with
     * rows the stream has just reported as failed, which a later commit would persist. A context that holds no transaction
     * of its own begins none: a client transaction is neither rolled back nor replaced, it is the client's, and under
     * {@code NONE} a transaction begun here would be one nothing commits. The dry run of {@code validate_only} starts over in
     * a new one (issue #14734). Must run on the thread the transaction is bound to.
     */
    void restartTransaction() {
      forgetOpenRows();
      if (externalTransaction)
        return;
      if (opts.getValidateOnly()) {
        abortTransaction();
        beginDryRunTransaction();
        captureTransaction();
        return;
      }
      if (!ownsTransaction)
        return;
      abortTransaction();
      db.begin();
      captureTransaction();
    }

    /**
     * Issue #14734: begins the transaction a dry run applies its rows in. A unique index refuses a key held by a stored record
     * when the transaction commits, which this one never does, so it is asked to refuse it at the write, where a key taken by an
     * earlier row of the dry run is refused.
     */
    private void beginDryRunTransaction() {
      db.begin();
      ((DatabaseInternal) db).getTransaction().armEarlyUniqueCheck();
    }

    /**
     * Issue #14734: a row of a dry run is only ever applied inside the transaction that is rolled back. The server's databases
     * begin a transaction of their own for a write made outside one, and commit it: a row applied after its transaction was lost
     * would be stored. The dry run's own transaction is begun again; a client transaction that ended is the client's, and the row
     * is refused.
     */
    void requireDryRunTransaction() {
      if (db.isTransactionActive())
        return;
      if (externalTransaction)
        throw new IllegalStateException("validate_only: the client transaction is no longer active, the row was not applied");
      restartTransaction();
    }

    /**
     * Issue #14734: a row of a dry run was applied. A load that commits as it goes ({@code PER_BATCH}, {@code PER_ROW},
     * {@code NONE}) holds no more than a batch of rows in memory, and neither does its dry run: every {@code batchSize} rows what
     * was applied is rolled back and the dry run goes on in a new transaction. The price is that a key repeated further apart
     * than that is not reported, where the real load refuses it. {@code PER_STREAM} and {@code PER_REQUEST} hold the whole load
     * in one transaction, and so does their dry run. Inside a client transaction the rows of a call are one statement, taken
     * back when the call ends.
     */
    void dryRunRowApplied(final int batchSize) {
      if (externalTransaction)
        return;
      final TransactionMode mode = opts.getTransactionMode();
      if (mode == TransactionMode.PER_STREAM || mode == TransactionMode.PER_REQUEST)
        return;
      if (++inBatch >= batchSize)
        restartTransaction();
    }

    /**
     * The client's rollback of the session ({@code Commit.rollback}): what the transaction this context holds open has written is
     * undone and counted as failed, the way a commit that failed is ({@link #recordTransactionFailure}), so the summary says what
     * is stored. What was committed already stands: the earlier batches under {@code PER_BATCH}, the rows under {@code PER_ROW} and
     * {@code NONE}. A client transaction is the client's to end, and {@code validate_only} holds nothing: neither is touched. Must
     * run on the thread the transaction is bound to.
     */
    void rollbackSession(final Counts counts) {
      if (!ownsTransaction)
        return;
      final long lostInserted = openInserted;
      final long lostUpdated = openUpdated;
      abortTransaction();
      // a session that had written nothing since its last commit loses nothing to report. Counted before the rows are
      // forgotten, because recordTransactionFailure reads them off the context
      if (lostInserted + lostUpdated > 0)
        recordTransactionFailure(counts, this, 0, InsertError.newBuilder().setRowIndex(-1).setCode("ROLLED_BACK").setField("")
            .setMessage("The session was rolled back at the client's request: " + lostInserted + " inserted and " + lostUpdated
                + " updated rows were not committed").build());
      forgetOpenRows();
    }

    /** The open transaction is over, committed or lost, and the next one starts empty. */
    private void forgetOpenRows() {
      openInserted = 0;
      openUpdated = 0;
      inBatch = 0;
      if (firstOpenChunk > 0) {
        openChunks.clear(firstOpenChunk, lastOpenChunk + 1);
        firstOpenChunk = 0;
        lastOpenChunk = 0;
      }
    }

    InsertSummary summary(Counts c, long startedAtMs) {

      long now = System.currentTimeMillis();

      return InsertSummary.newBuilder().setReceived(c.received).setInserted(c.inserted).setUpdated(c.updated).setIgnored(c.ignored)
          .setFailed(c.failed).addAllErrors(c.errors).setStartedAt(ts(startedAtMs)).setFinishedAt(ts(now)).build();
    }

    /**
     * Issue #5041 (TX-3): roll back any still-active captured transaction. Previously this was an
     * empty no-op, so {@link #closeQuietly()} on every error/cancel path (insertStream.onError, the
     * cancel handler, insertBidirectional cleanup, bulkInsert try-with-resources) left the
     * transaction begun in the ctor active and bound to a pooled gRPC thread. It is not tracked in
     * {@code activeTransactions}, so the reaper cannot reclaim it either; the next unrelated request
     * reusing that thread would silently join the orphaned transaction. Rebind the transaction onto
     * this thread first (it may have been detached by {@link #unbindFromCurrentThread()} or begun on
     * another callback thread) so the rollback releases its locks. Idempotent: after a successful
     * {@link #flushCommit(boolean)} the transaction handle is already {@code null} and this is a
     * no-op.
     * <p>
     * When a transaction WAS captured, {@link #bindToCurrentThread()} above binds it to the current
     * thread, so the current thread's {@link DatabaseContext} entry is provably ours: drop it to
     * release the stale per-thread state (currentUser, querySession, temporary buffers) left on the
     * pooled gRPC thread. We deliberately do NOT remove the context on the {@code tx == null} path:
     * {@code close()} can then be running on a different pooled callback thread (e.g. the
     * {@code streamFailed} branch of {@code insertStream.onCompleted}), where the entry may belong to
     * an unrelated request - the same "don't touch a foreign pooled thread's transaction" caution the
     * surrounding code observes.
     */
    @Override
    public void close() {
      if (externalTransaction)
        return; // external transaction owns cleanup
      final boolean hadTransaction = tx != null;
      try {
        if (hadTransaction) {
          bindToCurrentThread();
          abortTransaction();
        }
      } catch (final RuntimeException ignore) {
        // best-effort cleanup: the engine may already have terminated the transaction
      } finally {
        tx = null;
        if (hadTransaction)
          DatabaseContext.INSTANCE.removeContext(db.getDatabasePath());
      }
    }

    void closeQuietly() {
      try {
        close();
      } catch (Exception ignore) {
      }
    }
  }

  // ═══════════════════════════════════════════════════════════════════
  //  Vector, hybrid and full-text retrieval (issue #7306)
  // ═══════════════════════════════════════════════════════════════════

  /**
   * kNN search over a dense {@code LSM_VECTOR} or sparse {@code LSM_SPARSE_VECTOR} index.
   * <p>
   * Vector search had no wire surface at all on either protocol before #7306. These three handlers close that on
   * the gRPC side, and they close it with the <i>same</i> implementation the HTTP {@code /api/v1/vector/*} routes
   * and the MCP search tools use - see {@link GrpcVectorSearch} - so the asymmetry the issue is about is not
   * re-created one protocol lower down.
   */
  @Override
  public void vectorSearch(final VectorSearchRequest request, final StreamObserver<VectorSearchResponse> resp) {
    GrpcUnaryCall.respond(resp,
        () -> readInTransaction(request.hasTransaction() ? request.getTransaction().getTransactionId() : null,
            request.getDatabase(), request.getTransaction().getDatabase(), request.getCredentials(),
            db -> GrpcVectorSearch.search(db, request, newEncodingBudget())),
        e -> toSearchStatus("VectorSearch", e));
  }

  /**
   * Fused vector + full-text + graph-expansion search. Same sharing as {@link #vectorSearch}.
   */
  @Override
  public void hybridSearch(final HybridSearchRequest request, final StreamObserver<HybridSearchResponse> resp) {
    GrpcUnaryCall.respond(resp,
        () -> readInTransaction(request.hasTransaction() ? request.getTransaction().getTransactionId() : null,
            request.getDatabase(), request.getTransaction().getDatabase(), request.getCredentials(),
            db -> GrpcVectorSearch.hybridSearch(db, request, newEncodingBudget())),
        e -> toSearchStatus("HybridSearch", e));
  }

  /**
   * Full-text search over a {@code FULL_TEXT} index. Same sharing as {@link #vectorSearch}.
   */
  @Override
  public void fullTextSearch(final FullTextSearchRequest request, final StreamObserver<FullTextSearchResponse> resp) {
    GrpcUnaryCall.respond(resp,
        () -> readInTransaction(request.hasTransaction() ? request.getTransaction().getTransactionId() : null,
            request.getDatabase(), request.getTransaction().getDatabase(), request.getCredentials(),
            db -> GrpcVectorSearch.fullTextSearch(db, request, newEncodingBudget())),
        e -> toSearchStatus("FullTextSearch", e));
  }

  /**
   * A read body dispatched by {@link #readInTransaction}. Declared instead of {@link Function} so a body may
   * raise a checked exception - {@code TimeSeriesGateway.latest} throws {@link java.io.IOException} - without
   * each caller having to wrap and the mapper having to unwrap it again.
   */
  @FunctionalInterface
  private interface DatabaseRead<T> {
    T apply(Database db) throws Exception;
  }

  /**
   * Runs a read body against the database it must actually read (issues #7326, #7370).
   * <p>
   * An ArcadeDB transaction is thread-bound: its uncommitted changes are visible only on the thread that owns
   * it. So when the request names a live transaction the body runs on that transaction's own executor thread
   * through {@link #submitToActiveTransaction}, against the transaction's own database handle - never against a
   * handle re-resolved from the request's database name, which {@link #authorizeTransactionAccess} also refuses
   * to trust. Without a transaction id the body runs inline on the calling gRPC worker against a freshly
   * authorized handle, exactly as before.
   * <p>
   * A non-blank transaction id the server no longer knows (reaped, committed, or invented) is refused with
   * FAILED_PRECONDITION instead of quietly falling through to a read outside the transaction the caller
   * believes it is inside - the same contract {@code lookupByRid} and {@code updateRecord} carry. A blank id is
   * not a supplied one and legitimately means "no external transaction".
   * <p>
   * Used by the three search RPCs (#7326) and by {@code TimeSeriesLatest} (#7370). {@code TimeSeriesQuery} is
   * server-streaming and cannot hand back a single value, so it dispatches the same way inline rather than
   * through here.
   * <p>
   * The {@link ProtocolContext} pair wraps the BODY rather than the RPC method, and that placement is the
   * point: the context is a thread-local, the vector and hybrid legs execute SQL through
   * {@code Database.query}, and {@code QueryMetricsRecorder}/{@code QueryTracer} read the protocol off
   * whichever thread that SQL runs on. In-transaction searches run on the transaction's own executor thread,
   * not on the calling gRPC worker, so tagging the worker would have left exactly the path #7326 added still
   * reporting {@code protocol="internal"} (issue #7394). {@code executeCommandInternal} places it the same way
   * and for the same reason.
   *
   * @param incomingTxId the request's transaction id, or null when the request carried no TransactionContext
   * @param body         the read, which must not retain the database handle beyond the call
   */
  private <T> T readInTransaction(final String incomingTxId, final String databaseName, final String transactionDatabase,
      final DatabaseCredentials credentials, final DatabaseRead<T> body) throws Exception {
    final TransactionContext txCtx = resolveAuthorizedTransaction(incomingTxId, credentials, databaseName, transactionDatabase);

    if (isUnknownSuppliedTransaction(incomingTxId, txCtx))
      throw unknownTransactionStatus(incomingTxId).asRuntimeException();

    if (txCtx == null)
      return asGrpcProtocol(() -> body.apply(getDatabase(databaseName, credentials)));

    try {
      return submitToActiveTransaction(txCtx, () -> asGrpcProtocol(() -> body.apply(txCtx.db)), false, true).get();
    } catch (final ExecutionException e) {
      // Unwrap so the caller's mapper (toSearchStatus, or GrpcErrorMapper for TimeSeriesLatest) sees the real
      // failure - an explicit gRPC status raised by requireTransactionStillActive, or the
      // IllegalArgumentException a shared implementation reports a crossed bound with - rather than mapping
      // every in-transaction read fault to INTERNAL.
      throw rethrowCauseOf(e);
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
      throw e;
    }
  }

  /**
   * Runs {@code body} with the calling thread tagged as the gRPC protocol, and untags it afterwards.
   * <p>
   * The clear is unconditional because both threads this runs on are pooled and reused - the gRPC worker
   * across unrelated RPCs, a transaction executor across the RPCs of its transaction - and a tag left behind
   * would attribute the next piece of work on that thread to gRPC whatever it actually was.
   */
  private static <T> T asGrpcProtocol(final Callable<T> body) throws Exception {
    ProtocolContext.set("grpc");
    try {
      return body.call();
    } finally {
      ProtocolContext.clear();
    }
  }

  /**
   * Rethrows the real failure a transaction executor wrapped in an {@link ExecutionException}, so the RPC's own
   * error mapper sees the status that was actually raised instead of flattening every in-transaction fault to
   * INTERNAL. Shared by {@link #readInTransaction} and {@code timeSeriesQuery}'s streaming dispatch, which
   * cannot use it - a server-streaming RPC hands back no value - but needs the identical unwrapping. The two
   * differ only in what they do with an {@link InterruptedException}, which is why that is not folded in here.
   * <p>
   * Declared as returning what it never returns so a caller can write {@code throw rethrowCauseOf(e)} and keep
   * definite-assignment analysis happy without a dead {@code return} after it.
   */
  private static RuntimeException rethrowCauseOf(final ExecutionException e) throws Exception {
    final Throwable cause = e.getCause();
    if (cause instanceof final Error error)
      throw error;
    if (cause instanceof final Exception exception)
      throw exception;
    throw e;
  }

  /**
   * Maps a search failure to the status the client receives. Every bound the shared implementation enforces is
   * reported as an {@link IllegalArgumentException} naming the offending argument, so it must reach the client as
   * INVALID_ARGUMENT with that message intact - a caller that crossed a documented limit has to be able to tell
   * that from a server fault, exactly as the HTTP surface distinguishes 400 from 500.
   * <p>
   * Everything else goes through {@link GrpcErrorMapper#toStatusException}, the same entry point {@code mapError} and
   * {@code graphBatchLoad} answer through (issue #10090). The classification alone is not the answer: the mapper also
   * attaches the {@code arcadedb-exception-class} trailer the driver rebuilds the engine's own type from, names a
   * termination as {@link QueryTerminatedException} whatever wraps it (so the driver does not retry a search somebody
   * stopped), and carries a leader refusal's {@code FAILED_PRECONDITION} and address. {@code GrpcErrorMapper.statusCodeFor}
   * is private for that reason: a handler that takes the code without the rest has nowhere to take it from.
   * <p>
   * Package-private only so the unit test can drive it without a running server.
   */
  StatusException toSearchStatus(final String operation, final Exception e) {
    if (e instanceof final StatusException se)
      return se;
    if (e instanceof final StatusRuntimeException sre)
      return new StatusException(sre.getStatus(), sre.getTrailers());
    // ServerSecurityException does NOT extend java.lang.SecurityException (see GrpcErrorMapper), so it needs
    // its own arm here; everything else - including IllegalArgumentException, which ErrorCategory's
    // VALIDATION category already maps to INVALID_ARGUMENT - falls through to the same classification
    // every other wire protocol uses (issue #7123) instead of collapsing to INTERNAL. Found along the cause chain:
    // ErrorCategory reads a ServerSecurityException as a SERVER fault, so this arm is all that stands between a
    // wrapped refusal and an INTERNAL that tells the client the server broke (issue #10158). Not for a search stopped on
    // request, which the mapper answers CANCELLED whatever else its chain carries, as the admin service does (issue #9689)
    final ServerSecurityException refusal =
        ErrorCategory.of(e) != ErrorCategory.TERMINATED ? CauseChain.find(e, ServerSecurityException.class) : null;
    if (refusal != null)
      return Status.PERMISSION_DENIED.withDescription(operation + ": " + refusal.getMessage()).asException();
    // THE MAPPER CONCEALS ENGINE TEXT - A SCHEMA NAME, A FILE PATH, AN INDEX - IN PRODUCTION LIKE EVERY OTHER FREE-FORM
    // DESCRIPTION, AND LOGS IT. THE ARM ABOVE IS NOT CONCEALED: A SECURITY REFUSAL IS A SENTENCE THIS SERVER WROTE
    // ABOUT THE REQUEST, WHICH IS WHAT MAKES IT ACTIONABLE (PR #7755 REVIEW)
    return GrpcErrorMapper.toStatusException(e, operation, ha(), new Metadata(), concealErrors());
  }

  // Helper methods

  private Database getDatabase(final String databaseName, final DatabaseCredentials credentials) {
    return openDatabaseAs(databaseName, authorizeDatabase(databaseName, credentials));
  }

  /**
   * Validates the database name, then authenticates the caller and authorizes it for that database.
   *
   * @return the user to apply to every thread that runs the work of this call, as {@link #validateCredentials} resolved it:
   *         {@code null} only when no users are configured
   */
  private ServerSecurityUser authorizeDatabase(final String databaseName, final DatabaseCredentials credentials) {

    // Reject path-traversal / path-bearing database names before any filesystem access, so a
    // request-supplied name can never escape the configured databases directory.
    validateDatabaseName(databaseName);

    // Authenticate the caller and authorize access to the requested database.
    return validateCredentials(credentials, databaseName);
  }

  /** Resolves the database, opening it when needed, and sets up the calling thread to run on it as {@code user}. */
  private Database openDatabaseAs(final String databaseName, final ServerSecurityUser user) {

    // Use the same approach as Postgres/Redis plugins
    if (arcadeServer != null) {

      // Read BEFORE the database is resolved, as HTTP does: a database resolved while the flag is false is the HA wrapped one,
      // and one resolved while it is true may be the plain instance, which a read that asks for more than EVENTUAL
      // consistency must not be served from (issue #14725)
      final boolean haWrapperPending = arcadeServer.isAwaitingHAWrapper();

      // This is how other plugins do it - get the already-open database
      Database db = arcadeServer.getDatabaseForClient(databaseName);

      LogManager.instance().log(this, Level.FINE, "getDatabase(): db = %s isOpen = %s", db, db.isOpen());

      if (db != null) {
        // Initialize the DatabaseContext thread-local for this thread (required by ArcadeDB's
        // transaction management). Other wire protocols (HTTP, Postgres) do this as well.
        // Always call init() to ensure the context references the correct database instance,
        // since gRPC reuses threads from its pool and a stale context may exist.
        DatabaseContext.INSTANCE.init((DatabaseInternal) db);

        bindPrincipalToCurrentThread(db, user);

        // The call's read consistency, on the thread that runs its statements, and the database whose applied index
        // its response carries (issue #11948). GrpcReadConsistencyInterceptor clears it when the callback ends
        final GrpcReadConsistencyInterceptor.ReadConsistency readConsistency = GrpcReadConsistencyInterceptor.current();
        // Before anything of the call runs on it: the plain database of a server whose HA plugin has not wrapped it yet
        // cannot answer a read that needs the Raft log, and applyTo below is a no-op on it
        GrpcReadConsistencyInterceptor.refuseWhatNeedsTheRaftLog(readConsistency, db, haWrapperPending, serverConfiguration());
        if (readConsistency != null)
          readConsistency.applyTo(db, serverConfiguration());

        return db;
      }
    }

    // Below this line the service is running WITHOUT an ArcadeDBServer, which only a standalone or embedded use of
    // this class does - GrpcServerPlugin, the single production construction site, always passes one. The branch
    // above returns or throws in that case: ArcadeDBServer.getDatabaseForClient(name) opens from disk and raises
    // DatabaseNotFoundException (NOT_FOUND, issue #10795), or DatabaseNotAvailableException when a restore holds the name or
    // a 'close database' closed it (issue #10533), rather than returning null, so `db != null` never falls
    // through on a real server. That is what keeps the raw DatabaseFactory.create() below outside the set of
    // database creators the restore name reservation has to bind (issue #7441).

    // Check if database is already in the pool
    String poolKey = databaseName;
    Database database = databasePool.get(poolKey);

    if (database != null && database.isOpen()) {
      // Return existing open database
      return database;
    }

    // Create new database connection
    synchronized (databasePool) {
      // Double-check after acquiring lock
      database = databasePool.get(poolKey);
      if (database != null && database.isOpen()) {
        return database;
      }

      // Create database factory for the specific database
      // File.separator AND NOT A LITERAL '/': THIS LOCATES A WHOLE DATABASE DIRECTORY, AND EVERY OTHER PATH THE
      // ENGINE BUILDS FOR ONE USES THE PLATFORM SEPARATOR (ISSUE #7588)
      DatabaseFactory dbFactory = new DatabaseFactory(databasePath + File.separator + databaseName);

      try {
        // Open database - ArcadeDB requires MODE parameter
        if (dbFactory.exists()) {
          // Try READ_ONLY first to avoid conflicts
          try {
            database = dbFactory.open(ComponentFile.MODE.READ_ONLY);
          } catch (Exception e) {
            // If READ_ONLY fails, try READ_WRITE
            LogManager.instance().log(this, Level.FINE, "Opening database in READ_WRITE mode: %s", databaseName);
            database = dbFactory.open(ComponentFile.MODE.READ_WRITE);
          }
        } else {
          // Create if it doesn't exist
          database = dbFactory.create();
        }

        // Add to pool
        databasePool.put(poolKey, database);
        return database;

      } catch (Exception e) {
        LogManager.instance().log(this, Level.SEVERE, "Failed to open database: %s", e, databaseName);
        throw new RuntimeException("Cannot open database: " + databaseName + " - " + e.getMessage(), e);
      }
    }
  }

  /**
   * Resolves the authenticated username for the current request. Prefers the interceptor-set
   * gRPC context (Bearer or basic auth flows) and falls back to the credentials carried by the
   * request payload. Single source of truth for username precedence; every caller that needs the name
   * delegates here, {@link #validateCredentials(DatabaseCredentials, String)} first of all, so the rule
   * cannot drift between callers.
   */
  private String resolvedUsername(final DatabaseCredentials credentials) {
    final String contextUser = GrpcAuthInterceptor.USER_CONTEXT_KEY.get();
    if (contextUser != null && !contextUser.isEmpty())
      return contextUser;
    if (credentials != null) {
      final String credUser = credentials.getUsername();
      if (credUser != null && !credUser.isEmpty())
        return credUser;
    }
    return null;
  }

  /**
   * Binds the authenticated principal onto the calling thread's {@link DatabaseContext}, which must already have been
   * initialised for {@code db}.
   * <p>
   * This binding carries two responsibilities:
   * <ul>
   *   <li><b>Authorization.</b> The engine per-user gates
   *   ({@code LocalDatabase.checkPermissionsOnDatabase}/{@code checkPermissionsOnFile}, and the polyglot scripting
   *   gate) are deliberate no-ops when no user is bound - the mechanism embedded and HA-apply contexts rely on. A
   *   command-executing thread that never binds therefore runs entirely ungated
   *   (GHSA-p29f-345w-4qwf).</li>
   *   <li><b>HA leader-forwarding.</b> {@code forwardCommandToLeaderViaRaft} reads {@code getCurrentUserName()} to set
   *   the {@code X-ArcadeDB-Forwarded-User} header; without it every command issued through a follower fails.</li>
   * </ul>
   * Mirrors {@code DatabaseAbstractHandler} (HTTP) and {@code PostgresNetworkExecutor.openDatabase()}.
   *
   * @param principal the user {@link #validateCredentials} resolved for the call, {@code null} when no users are configured
   */
  private void bindPrincipalToCurrentThread(final Database db, final ServerSecurityUser principal) {
    final DatabaseContext.DatabaseContextTL ctx = DatabaseContext.INSTANCE.getContextIfExists(db.getDatabasePath());
    if (ctx != null)
      ctx.setCurrentUser(principal != null ? principal.getDatabaseUser(db) : null);
  }

  /**
   * Applies, on the thread that runs one callback of a client-streaming call after its first chunk, the context of {@code db}
   * and the per-type grants of {@code principal}, the user the first chunk authenticated.
   * <p>
   * gRPC does not tie the callbacks of a call (a later chunk, the completion, the error) to the thread of the first chunk,
   * so each of them sets up on its own thread what {@link #getDatabase} set up there. The user is resolved again on every
   * callback: one that does not exist any more ends the call with {@code UNAUTHENTICATED}. Only a server with no user
   * configured, which authenticates nobody, runs without one.
   * <p>
   * The credentials of the later chunks are not read: the stream is one authenticated call, whoever it names.
   * <p>
   * Package-private so a test can state which users it binds, and which it refuses, without a stream behind it.
   *
   * @return the scope to close when the callback is done, which puts back the user the thread held
   */
  PrincipalScope bindCallbackPrincipal(final Database db, final String principal) {
    return bindCallback(db, () -> databaseUserNamed(db, principal));
  }

  /**
   * {@link #bindCallbackPrincipal} for a stream that holds the user its call authenticated: that user is re-validated, so one
   * dropped or given other credentials since is refused. Without one to re-validate, the user is resolved by name.
   *
   * @throws GrpcCallUser.NoLongerValid when the user was dropped, or its password changed, since the stream began
   */
  private PrincipalScope bindStreamUser(final Database db, final String principal, final GrpcCallUser user) {
    return user != null ? bindCallback(db, () -> user.databaseUser(db)) : bindCallbackPrincipal(db, principal);
  }

  private PrincipalScope bindCallback(final Database db, final Supplier<SecurityDatabaseUser> userOf) {
    // Asked before the user is resolved: the first resolution of the rights reads the schema, which creates a context by itself
    final boolean created = DatabaseContext.INSTANCE.getContextIfExists(db.getDatabasePath()) == null;
    final DatabaseContext.DatabaseContextTL ctx = DatabaseContext.INSTANCE.init((DatabaseInternal) db);
    final PrincipalScope scope = new PrincipalScope(ctx, ctx.getCurrentUser(), created ? db.getDatabasePath() : null);
    try {
      ctx.setCurrentUser(userOf.get());
    } catch (final RuntimeException e) {
      scope.close();
      throw e;
    }
    return scope;
  }

  private SecurityDatabaseUser databaseUserNamed(final Database db, final String principal) {
    if (!usersConfigured())
      return null;
    final ServerSecurityUser secUser = principal != null ? arcadeServer.getSecurity().getUser(principal) : null;
    if (secUser == null)
      throw Status.UNAUTHENTICATED.withDescription("User/Password not valid").asRuntimeException();
    return secUser.getDatabaseUser(db);
  }

  /** Whether the server has users configured, that is, authenticates its callers. */
  private boolean usersConfigured() {
    final ServerSecurity security = arcadeServer != null ? arcadeServer.getSecurity() : null;
    return security != null && security.getUsers() != null && !security.getUsers().isEmpty();
  }

  /**
   * What a thread held before {@link #bindCallbackPrincipal} bound the user of a call. {@link #close()} gives the user back,
   * and removes the database context the binding created, unless a transaction is open in it, so a pooled thread is left as it
   * was found.
   */
  static final class PrincipalScope implements AutoCloseable {
    private final DatabaseContext.DatabaseContextTL ctx;
    private final SecurityDatabaseUser              previous;
    private final String                            createdFor;

    private PrincipalScope(final DatabaseContext.DatabaseContextTL ctx, final SecurityDatabaseUser previous,
        final String createdFor) {
      this.ctx = ctx;
      this.previous = previous;
      this.createdFor = createdFor;
    }

    @Override
    public void close() {
      ctx.setCurrentUser(previous);
      if (createdFor != null && !ctx.hasActiveTransaction())
        DatabaseContext.INSTANCE.removeContext(createdFor);
    }
  }

  /**
   * Rejects database names that could escape the configured databases directory. A request-supplied
   * name containing a path separator ({@code /} or {@code \}) or a parent reference ({@code ..})
   * would otherwise be concatenated straight onto the databases path and let a caller open or create
   * databases anywhere on the filesystem (path traversal). Mirrors the validation already used by the
   * HTTP server handlers (e.g. {@code PostServerCommandHandler}).
   */
  private static void validateDatabaseName(final String databaseName) {
    if (databaseName == null || databaseName.isBlank())
      throw Status.INVALID_ARGUMENT.withDescription("Invalid database name: name is required").asRuntimeException();
    // A bare "." would resolve to the databases directory itself, so it is rejected alongside the
    // separator and parent-reference checks.
    if (".".equals(databaseName) || databaseName.contains("/") || databaseName.contains("\\") || databaseName.contains(".."))
      throw Status.INVALID_ARGUMENT.withDescription("Invalid database name: " + databaseName).asRuntimeException();
  }

  /**
   * Authenticates the caller and authorizes access to the named database.
   * <p>
   * A resolvable username alone is NOT proof of identity. When server security is active (at least
   * one user is configured) this enforces real authentication and per-database authorization:
   * <ul>
   *   <li>if the auth interceptor already verified this connection's credentials (context user set),
   *       the resolved user is authorized for the requested database;</li>
   *   <li>otherwise the request-payload username/password are authenticated and the requested
   *       database authorized in a single {@link ServerSecurity#authenticate} call.</li>
   * </ul>
   * When no users are configured the server is intentionally open (security disabled) and only the
   * presence of a username is required, matching the auth interceptor's {@code securityEnabled} gate.
   *
   * @return the user that was authenticated and authorized, never {@code null} when users are configured; {@code null} when
   *         none is
   */
  private ServerSecurityUser validateCredentials(final DatabaseCredentials credentials, final String databaseName) {
    final String authenticatedUser = resolvedUsername(credentials);
    if (authenticatedUser == null)
      throw Status.UNAUTHENTICATED.withDescription("Invalid credentials").asRuntimeException();

    final ServerSecurity security = arcadeServer != null ? arcadeServer.getSecurity() : null;
    ServerSecurityUser user = null;
    if (security != null && security.getUsers() != null && !security.getUsers().isEmpty()) {
      final String contextUser = GrpcAuthInterceptor.USER_CONTEXT_KEY.get();
      if (contextUser != null && !contextUser.isEmpty()) {
        // The auth interceptor already verified the password for this connection; only authorize the
        // already-authenticated user for the specific database named in the request.
        user = security.getUser(contextUser);
        if (user == null)
          throw Status.UNAUTHENTICATED.withDescription("User/Password not valid").asRuntimeException();
        final Set<String> allowedDatabases = user.getAuthorizedDatabases();
        if (!allowedDatabases.contains(SecurityManager.ANY) && !allowedDatabases.contains(databaseName))
          throw Status.PERMISSION_DENIED.withDescription("User has not access to database '" + databaseName + "'")
              .asRuntimeException();
      } else {
        // No interceptor context (request-payload credentials only): authenticate the
        // username/password pair and authorize the requested database in one step.
        final String password = credentials != null ? credentials.getPassword() : null;
        if (password == null || password.isEmpty())
          throw Status.UNAUTHENTICATED.withDescription("Authentication required").asRuntimeException();
        try {
          user = security.authenticate(authenticatedUser, password, databaseName);
        } catch (final ServerSecurityException e) {
          throw Status.PERMISSION_DENIED.withDescription(e.getMessage()).asRuntimeException();
        }
        if (user == null)
          throw Status.UNAUTHENTICATED.withDescription("User/Password not valid").asRuntimeException();
      }
    }

    LogManager.instance().log(this, Level.FINE, "validateCredentials(): resolved user '%s'", authenticatedUser);
    return user;
  }

  /**
   * Converts a Result to GrpcRecord, preserving all properties including aliases.
   * This method works at the Result level (not Record level) to maintain alias information.
   * Package-private so a test can convert a row it built, without a query behind it.
   *
   * @param result           the Result object from a query execution
   * @param db               the database instance
   * @param projectionConfig optional projection configuration
   * @return GrpcRecord with all properties and aliases preserved
   */
  GrpcRecord convertResultToGrpcRecord(Result result, Database db, ProjectionConfig projectionConfig) {
    return convertResultToGrpcRecord(result, db, projectionConfig, newEncodingBudget());
  }

  /**
   * The number an UPDATE or a DELETE without a RETURN clause answers: one row, {@code {count: N}}, which is not a record and
   * carries how many records the statement changed. {@code ExecuteCommandResponse.affected_records} reports N for it and one per
   * row for every other answer, so a projection of the user's own values ({@code RETURN AFTER v}, {@code RETURN k * 100 AS z}) is
   * not added up as if it were a count (issue #14813).
   *
   * @return N when the row has that shape, -1 for any other row
   */
  private static long updateCountOf(final Result result) {
    if (result.isElement())
      return -1L;
    final Set<String> names = result.getPropertyNames();
    if (names.size() == 1 && result.getProperty("count") instanceof Number count && count.longValue() >= 0L)
      return count.longValue();
    return -1L;
  }

  /**
   * The column names of a projection row in projection order, which GrpcRecord.properties (a protobuf map) cannot carry (issue #13464).
   * A row that is a single node or relationship (RETURN n) goes out as that record, whose properties are not columns: its one column
   * is named by the projection, so a client can wrap the record under it. A record row a projection reshaped (SELECT *, x AS y) goes
   * out as its projected columns, which it lists in order. A plain record row (SELECT FROM T) has no columns, only properties.
   */
  private static List<String> projectionColumns(final Result result) {
    if (!result.isElement())
      return new ArrayList<>(result.getPropertyNames());
    if (result.getMetadata(FinalProjectionStep.PROJECTION_NAME_METADATA) instanceof String name)
      return List.of(name);
    final Set<String> columns = result.getPropertyNames();
    return columns.equals(result.toElement().getPropertyNames()) ? List.of() : new ArrayList<>(columns);
  }

  /**
   * As {@link #convertResultToGrpcRecord(Result, Database, ProjectionConfig)}, charging what the row encodes to {@code budget}:
   * the caller shares one budget between the rows that go out in the same message.
   */
  GrpcRecord convertResultToGrpcRecord(final Result result, final Database db, final ProjectionConfig projectionConfig,
      final GrpcEncodingBudget budget) {
    budget.chargeValue();
    GrpcRecord.Builder builder = GrpcRecord.newBuilder();

    // The record attributes a SELECT *, !@rid projection excluded stay excluded: the row still wraps the record, but the
    // statement asked not to answer them, as ResultInternal.toJSON() does over HTTP (issue #11942)
    final Set<String> excluded = result instanceof ResultInternal internal ? internal.getProjectionExcludes() : null;

    // If this result wraps an element (Document/Vertex/Edge), get its metadata
    if (result.isElement()) {
      Document dbRecord = result.toElement();

      if (dbRecord.getIdentity() != null && !isExcluded(excluded, Property.RID_PROPERTY)) {
        builder.setRid(GrpcLinkedRIDsInterceptor.text(dbRecord.getIdentity()));
      }

      if (dbRecord.getType() != null && !isExcluded(excluded, Property.TYPE_PROPERTY)) {
        builder.setType(dbRecord.getTypeName());
      }
    }

    // A row a follower rebuilt from the JSON its leader answered a forwarded command with is a non-element projection: recover the
    // record type from its @type property (issue #4688). Only for such a row, which the follower marked where it built it. A local
    // projection with a column of that name (SELECT @type, name FROM P) has the same shape and is not a record: typing it turned it
    // into a record of that type without the column (issues #12196, #12519)
    if (builder.getType().isEmpty() && result.getMetadata(ResultInternal.FORWARDED_ROW_METADATA) != null) {
      final Object typeProperty = result.getProperty(Property.TYPE_PROPERTY);
      if (typeProperty instanceof String typeName && !typeName.isEmpty())
        builder.setType(typeName);
    }

    // Issue #12196: a Cypher row that returns a node or a relationship (RETURN n) is the element plus its alias column. It goes out
    // as the element, its own properties, as the HTTP serializer sends it: the alias column alone made a record whose only
    // property was "n"
    final Document projectedElement = result.isElement()
        && result.getMetadata(FinalProjectionStep.PROJECTION_NAME_METADATA) != null ? result.toElement() : null;

    // Iterate over ALL properties from the Result, including aliases.
    // Null-valued projections must be included (unset GrpcValue) so clients can always
    // address every projected alias by key, matching the HTTP serializer's {"key": null} behavior.
    final boolean debug = LogManager.instance().isLoggable(this, Level.FINE);
    if (projectedElement != null) {
      // the element's own properties, read by name, not the row's alias column (issue #12196)
      for (final String propertyName : projectedElement.getPropertyNames())
        putResultProperty(builder, propertyName, projectedElement.get(propertyName), projectionConfig, budget, debug);
    } else
      // ONE PASS OVER THE RECORD BEHIND THE ROW, NOT ONE PER PROPERTY (issue #11738)
      for (final Map.Entry<String, Object> property : ResultInternal.propertiesOf(result).entrySet())
        putResultProperty(builder, property.getKey(), property.getValue(), projectionConfig, budget, debug);

    // Ensure @rid and @type are always in the properties map when there's an element
    // This matches JsonSerializer behavior and works around client-side limitations
    if (result.isElement()) {
      final Document document = result.toElement();

      if (!builder.containsProperties(Property.RID_PROPERTY) && document.getIdentity() != null
          && !isExcluded(excluded, Property.RID_PROPERTY)) {
        builder.putProperties(Property.RID_PROPERTY, toGrpcValue(document.getIdentity(), null, budget));
      }

      if (!builder.containsProperties(Property.TYPE_PROPERTY) && document instanceof Document doc
          && doc.getType() != null && !isExcluded(excluded, Property.TYPE_PROPERTY)) {
        builder.putProperties(Property.TYPE_PROPERTY, toGrpcValue(doc.getTypeName(), null, budget));
      }

      // @cat identifies the record's Java shape (document/vertex/edge), matching what JsonSerializer sends over
      // HTTP (issue #6404). Sending it removes the client's need to resolve the type through the remote schema -
      // RemoteGrpcDatabase.lookupByRID() has no result to fall back to when that resolution fails or lags.
      if (!builder.containsProperties(Property.CAT_PROPERTY) && !isExcluded(excluded, Property.CAT_PROPERTY))
        builder.putProperties(Property.CAT_PROPERTY, chargedCategoryOf(document, budget));
    }

    // If this is an Edge and @out/@in are not already in properties, add them
    if (result.isElement() && result.getElement().get() instanceof Edge edge) {
      if (!builder.containsProperties(Property.OUT_PROPERTY) && !isExcluded(excluded, Property.OUT_PROPERTY)) {
        builder.putProperties(Property.OUT_PROPERTY, toGrpcValue(edge.getOut().getIdentity(), null, budget));
      }
      if (!builder.containsProperties(Property.IN_PROPERTY) && !isExcluded(excluded, Property.IN_PROPERTY)) {
        builder.putProperties(Property.IN_PROPERTY, toGrpcValue(edge.getIn().getIdentity(), null, budget));
      }
    }

    if (debug)
      LogManager.instance().log(this, Level.FINE, "ENC-RES DONE rid=%s type=%s props=%s",
          builder.getRid(), builder.getType(), builder.getPropertiesCount());

    return builder.build();
  }

  /** Puts one column of a row converted by {@link #convertResultToGrpcRecord}. */
  private void putResultProperty(final GrpcRecord.Builder builder, final String propertyName, final Object value,
      final ProjectionConfig projectionConfig, final GrpcEncodingBudget budget, final boolean debug) {
    if (debug)
      LogManager.instance()
          .log(this, Level.FINE, "convertResultToGrpcRecord(): Converting %s\n  value = %s\n  class = %s",
              propertyName, summarizeJava(value), value == null ? "null" : value.getClass().getName());

    budget.charge(propertyName.length());
    final GrpcValue gv = toGrpcValue(value, projectionConfig, budget);

    if (debug)
      LogManager.instance()
          .log(this, Level.FINE, "ENC-RES %s: %s -> %s", propertyName, summarizeJava(value), summarizeGrpc(gv));

    builder.putProperties(propertyName, gv);
  }

  private static boolean isExcluded(final Set<String> excluded, final String name) {
    return excluded != null && excluded.contains(name);
  }

  /** Package-private so a test can convert a record it loaded, without a LookupByRid call behind it. */
  GrpcRecord convertToGrpcRecord(Record dbRecord, Database db) {

    // its one caller is LookupByRid, whose response holds the record itself
    final GrpcEncodingBudget budget = newRecordEncodingBudget();
    GrpcRecord.Builder builder = GrpcRecord.newBuilder().setRid(GrpcLinkedRIDsInterceptor.text(dbRecord.getIdentity()));

    if (dbRecord instanceof Document doc) {

      if (doc.getType() != null)
        builder.setType(doc.getTypeName());

      if (doc.getIdentity() != null)
        builder.setRid(GrpcLinkedRIDsInterceptor.text(doc.getIdentity()));

      // set all properties
      final boolean debug = LogManager.instance().isLoggable(this, Level.FINE);
      for (String propertyName : doc.getPropertyNames()) {

        Object value = doc.get(propertyName);

        // A property stored as null is still a property of the record: it is sent as an unset value, as
        // convertResultToGrpcRecord sends a null projection, so the client's has() and getPropertyNames() see it as the
        // embedded API and the HTTP serializer ({"key": null}) do (issue #12197)
        if (value == null) {
          builder.putProperties(propertyName, GrpcValue.getDefaultInstance());
          continue;
        }

        if (debug)
          LogManager.instance()
              .log(this, Level.FINE, "convertToGrpcRecord(): Converting %s\n  value = %s\n  class = %s", propertyName
                  , summarizeJava(value),
                  value.getClass());

        GrpcValue gv = toGrpcValue(value, null, budget);

        if (debug)
          LogManager.instance()
              .log(this, Level.FINE, "ENC-REC %s.%s: %s -> %s", builder.getRid(), propertyName, summarizeJava(value),
                  summarizeGrpc(gv));

        builder.putProperties(propertyName, gv);
      }

      // If this is an Edge, include @out / @in for convenience (string rid or link)
      if (dbRecord instanceof Edge edge) {

        if (!builder.containsProperties("@out")) {
          builder.putProperties("@out", toGrpcValue(edge.getOut().getIdentity(), null, budget));
        }

        if (!builder.containsProperties("@in")) {
          builder.putProperties("@in", toGrpcValue(edge.getIn().getIdentity(), null, budget));
        }
      }

      // @cat identifies the record's Java shape (document/vertex/edge), matching what JsonSerializer sends over
      // HTTP (issue #6404). Sending it removes the client's need to resolve the type through the remote schema -
      // RemoteGrpcDatabase.lookupByRID() has no result to fall back to when that resolution fails or lags.
      if (!builder.containsProperties(Property.CAT_PROPERTY))
        builder.putProperties(Property.CAT_PROPERTY, chargedCategoryOf(doc, budget));
    }

    LogManager.instance().log(this, Level.FINE, "ENC-REC DONE rid=%s type=%s props=%s", builder.getRid(),
        builder.getType(),
        builder.getPropertiesCount());

    return builder.build();
  }

  private Object toJavaForProperty(final Database db, final MutableDocument parent, final DocumentType dtype,
                                   final String propName,
                                   final GrpcValue grpcValue) {

    if (grpcValue == null)
      return null;

    // Issue #4263: a property explicitly set to null travels over the wire as a GrpcValue with no
    // kind set. Treat it as a real null regardless of the declared schema type, otherwise the STRING
    // branch below would store the literal string "null" (String.valueOf(null)).
    if (grpcValue.getKindCase() == GrpcValue.KindCase.KIND_NOT_SET)
      return null;

    // Issue #14638: polymorphic, so an inherited property is converted as a declared one is, not by the generic path below
    final Property prop = dtype != null ? dtype.getPolymorphicPropertyIfExists(propName) : null;

    if (prop != null)
      return convertWithSchemaType(db, parent, prop, propName, grpcValue);

    // No schema → generic
    return fromGrpcValue(grpcValue);
  }

  /**
   * Issue #11382: a scalar arm hands the request's value on as it came and lets {@code MutableDocument.set()} apply the declared type with
   * its range checks, exactly as the bulk routes ({@code applyGrpcRecord}) do. A narrowing cast here wrapped an out-of-range number
   * and a {@code null} arm erased a value of a kind the property cannot hold, so the engine's refusal never ran. A kind the declared
   * type cannot take is refused with the property and the kind named.
   */
  private Object convertWithSchemaType(Database db, MutableDocument parent, Property prop, String propName,
                                       GrpcValue v) {

    var t = prop.getType();

    switch (t) {

      case BOOLEAN:
        return switch (v.getKindCase()) {
          case BOOL_VALUE -> v.getBoolValue();
          case STRING_VALUE -> StringUtils.parseStrictBoolean(v.getStringValue());
          default -> throw cannotConvert(propName, t, v);
        };

      case BYTE:
      case SHORT:
      case INTEGER:
      case LONG:
      case FLOAT:
      case DOUBLE:
        return switch (v.getKindCase()) {
          case INT32_VALUE, INT64_VALUE, DOUBLE_VALUE, FLOAT_VALUE, STRING_VALUE -> fromGrpcValue(v);
          default -> throw cannotConvert(propName, t, v);
        };

      case STRING:
        return switch (v.getKindCase()) {
          case STRING_VALUE -> v.getStringValue();
          // The text a list_value of the same elements gives, not the array's identity hash
          case FLOAT_ARRAY_VALUE -> Arrays.toString(GrpcPackedArrays.toFloats(v.getFloatArrayValue()));
          case DOUBLE_ARRAY_VALUE -> Arrays.toString(GrpcPackedArrays.toDoubles(v.getDoubleArrayValue()));
          // Not String.valueOf(byte[]), which is the identity hash ("[B@1b2c3d"): the engine refuses a byte[] for a STRING property
          // as well, on the bulk, stream and parameter paths
          case BYTES_VALUE -> throw cannotConvert(propName, t, v);
          // Handed to the engine as the collection it is, not as its text: String.valueOf embedded a nested bytes_value as its
          // identity hash ("[[B@7885776b]"), where the engine refuses it as it refuses the top-level one (issue #14919)
          case LIST_VALUE, MAP_VALUE, EMBEDDED_VALUE -> nestedFloatArraysAsLists(fromGrpcValue(v));
          default -> String.valueOf(fromGrpcValue(v));
        };

      case DECIMAL:
        return switch (v.getKindCase()) {
          case DECIMAL_VALUE -> GrpcTypeConverter.toBigDecimal(v.getDecimalValue());
          case STRING_VALUE -> GrpcTypeConverter.parseBoundedDecimal(v.getStringValue());
          case DOUBLE_VALUE -> BigDecimal.valueOf(v.getDoubleValue());
          // Issue #14735: the Float itself, which MutableDocument.set() converts as it does the same value from a bulk row
          case FLOAT_VALUE -> fromGrpcValue(v);
          case INT32_VALUE -> BigDecimal.valueOf(v.getInt32Value());
          case INT64_VALUE -> BigDecimal.valueOf(v.getInt64Value());
          default -> throw cannotConvert(propName, t, v);
        };

      case DATE:
      case DATETIME:
        // Prefer timestamp_value; else accept a number in int64; else parse string (a number or ISO 8601). Issue #14638: a number
        // for a DATE goes to the engine as it came, which reads it as a count of days (or the milliseconds of a UTC midnight) as
        // every other write path does (#10910, #11025); for a DATETIME it is epoch milliseconds
        return switch (v.getKindCase()) {
          case TIMESTAMP_VALUE -> new Date(GrpcTypeConverter.tsToMillis(v.getTimestampValue()));
          case INT64_VALUE -> t == Type.DATE ? v.getInt64Value() : new Date(v.getInt64Value());
          case INT32_VALUE -> {
            if (t != Type.DATE)
              throw cannotConvert(propName, t, v);
            yield v.getInt32Value();
          }
          case STRING_VALUE -> {
            final String s = v.getStringValue();
            // Issue #9969: a ZonedDateTime travels as zoned text; its instant is exact, so it must not be re-read through the
            // string chain, which rebases an offset onto the database's zone
            if (GrpcTemporalCodec.ZONED_DATETIME.equalsIgnoreCase(v.getLogicalType())
                && GrpcTemporalCodec.decodeString(s, v.getLogicalType()) instanceof ZonedDateTime zdt)
              yield Date.from(zdt.toInstant());
            try {
              final long number = Long.parseLong(s);
              yield t == Type.DATE ? number : new Date(number);
            } catch (NumberFormatException ignored) {
              // the exact conversion: a date whose milliseconds do not fit a long is refused instead of saturated (issue #9725)
              yield new Date(DateUtils.dateTimeToTimestampExact(db, parseTemporalText(db, s, propName, t, v), ChronoUnit.MILLIS));
            }
          }
          default -> throw cannotConvert(propName, t, v);
        };

      case BINARY:
        return switch (v.getKindCase()) {
          case BYTES_VALUE -> v.getBytesValue().toByteArray();
          case STRING_VALUE -> v.getStringValue().getBytes(StandardCharsets.UTF_8);
          default -> throw cannotConvert(propName, t, v);
        };

      case LINK:
        return switch (v.getKindCase()) {
          case LINK_VALUE -> new RID(v.getLinkValue().getRid());
          case STRING_VALUE -> new RID(v.getStringValue());
          default -> throw cannotConvert(propName, t, v);
        };

      case EMBEDDED: {

        // Use schema ofType if present; otherwise use embedded.type from the payload
        LogManager.instance()
            .log(this, Level.FINE, "EMBEDDED: prop='%s', incoming kind=%s, schema ofType='%s'", propName,
                v.getKindCase(),
                prop.getOfType());

        String embeddedTypeName =
            v.getKindCase() == GrpcValue.KindCase.EMBEDDED_VALUE && !v.getEmbeddedValue().getType().isEmpty()
                ? v.getEmbeddedValue().getType()
                : prop.getOfType();

        // If still unknown, try to discover from MAP payload keys
        // (type/@type/empowerType)
        if ((embeddedTypeName == null || embeddedTypeName.isEmpty()) && v.getKindCase() == GrpcValue.KindCase.MAP_VALUE) {
          var entries = v.getMapValue().getEntriesMap();
          GrpcValue tv = entries.getOrDefault("type", entries.getOrDefault("@type", entries.get("empowerType")));
          if (tv != null && tv.getKindCase() == GrpcValue.KindCase.STRING_VALUE) {
            embeddedTypeName = tv.getStringValue();
            LogManager.instance()
                .log(this, Level.FINE, "EMBEDDED: discovered embeddedTypeName='%s' from MAP payload", embeddedTypeName);
          }
        }

        // If we still don't know the type and payload isn't EMBEDDED, fall back to Map
        if ((embeddedTypeName == null || embeddedTypeName.isEmpty()) && v.getKindCase() != GrpcValue.KindCase.EMBEDDED_VALUE) {

          LogManager.instance()
              .log(this, Level.FINE, "EMBEDDED: fallback to Map for prop='%s' (kind=%s, embeddedTypeName='%s')",
                  propName,
                  v.getKindCase(),
                  embeddedTypeName);
          return fromGrpcValue(v);
        }

        final String source =
            v.getKindCase() == GrpcValue.KindCase.EMBEDDED_VALUE && !v.getEmbeddedValue().getType().isEmpty()
                ? "payload"
                : "schema/discovered";
        int fields = v.getKindCase() == GrpcValue.KindCase.EMBEDDED_VALUE ? v.getEmbeddedValue().getFieldsCount()
            : v.getKindCase() == GrpcValue.KindCase.MAP_VALUE ? v.getMapValue().getEntriesCount() : 0;
        LogManager.instance()
            .log(this, Level.FINE, "EMBEDDED: resolved embeddedTypeName='%s' (source=%s), fields=%s",
                embeddedTypeName, source,
                fields);

        // Build typed embedded document
        MutableEmbeddedDocument ed = parent.newEmbeddedDocument(embeddedTypeName, propName);
        DocumentType embeddedType = null;
        try {
          embeddedType = db.getSchema().getType(embeddedTypeName);
          LogManager.instance().log(this, Level.FINE, "EMBEDDED: schema type lookup '%s' -> %s", embeddedTypeName,
              embeddedType != null ? "FOUND" : "NOT FOUND");
        } catch (Exception e) {
          LogManager.instance()
              .log(this, Level.FINE, "EMBEDDED: schema type lookup failed for '%s': %s", embeddedTypeName,
                  e.toString());
        }
        final DocumentType embeddedTypeFinal = embeddedType;

        // Populate from either EMBEDDED_VALUE.fields or MAP_VALUE.entries
        switch (v.getKindCase()) {
          case EMBEDDED_VALUE:
            v.getEmbeddedValue().getFieldsMap().forEach((k, vv) -> {
              LogManager.instance().log(this, Level.FINE, "EMBEDDED: field '%s' raw kind=%s", k, vv.getKindCase());
              Object j = embeddedTypeFinal != null ? toJavaForProperty(db, ed, embeddedTypeFinal, k, vv) :
                  fromGrpcValue(vv);
              LogManager.instance().log(this, Level.FINE, "EMBEDDED: field '%s' converted -> %s", k,
                  j == null ? "null" : j.getClass().getSimpleName());
              ed.set(k, j);
            });
            break;

          case MAP_VALUE:
            v.getMapValue().getEntriesMap().forEach((k, vv) -> {
              LogManager.instance().log(this, Level.FINE, "EMBEDDED: field '%s' raw kind=%s", k, vv.getKindCase());
              Object j = embeddedTypeFinal != null ? toJavaForProperty(db, ed, embeddedTypeFinal, k, vv) :
                  fromGrpcValue(vv);
              LogManager.instance().log(this, Level.FINE, "EMBEDDED: field '%s' converted -> %s", k,
                  j == null ? "null" : j.getClass().getSimpleName());
              ed.set(k, j);
            });
            break;

          default:
            // Shouldn't happen; be safe
            LogManager.instance()
                .log(this, Level.FINE, "EMBEDDED: unexpected kind=%s, falling back to Map for prop='%s'",
                    v.getKindCase(), propName);
            return fromGrpcValue(v);
        }

        LogManager.instance()
            .log(this, Level.FINE, "EMBEDDED: built embedded doc type='%s' for prop='%s'", embeddedTypeName, propName);
        return ed;
      }

      case MAP:
        if (v.getKindCase() == GrpcValue.KindCase.MAP_VALUE) {
          var m = new LinkedHashMap<String, Object>();
          v.getMapValue().getEntriesMap().forEach((k, vv) -> m.put(k, fromGrpcValue(vv)));
          return m;
        }
        throw cannotConvert(propName, t, v);

      case LIST:
        if (v.getKindCase() == GrpcValue.KindCase.LIST_VALUE) {
          var list = new ArrayList<>();
          for (GrpcValue item : v.getListValue().getValuesList()) {
            list.add(fromGrpcValue(item));
          }
          return list;
        }
        // A packed array goes to the engine as the array, which its LIST conversion turns into the list of its elements
        if (v.getKindCase() == GrpcValue.KindCase.FLOAT_ARRAY_VALUE || v.getKindCase() == GrpcValue.KindCase.DOUBLE_ARRAY_VALUE)
          return fromGrpcValue(v);
        throw cannotConvert(propName, t, v);

      case ARRAY_OF_SHORTS:
      case ARRAY_OF_INTEGERS:
      case ARRAY_OF_LONGS:
      case ARRAY_OF_FLOATS:
      case ARRAY_OF_DOUBLES:
        // The items go to the engine as they came: its conversion of the array range-checks each one (issue #11382). A packed
        // array is already the float[] / double[] it converts from (issue #11714)
        return switch (v.getKindCase()) {
          case LIST_VALUE, FLOAT_ARRAY_VALUE, DOUBLE_ARRAY_VALUE -> fromGrpcValue(v);
          default -> throw cannotConvert(propName, t, v);
        };

      case DATETIME_SECOND:
      case DATETIME_MICROS:
      case DATETIME_NANOS: {
        // Keep full nanosecond precision from the proto Timestamp (matching the parameter-binding
        // path fromGrpcValue). Type.convert() truncates the Instant to the column's declared
        // precision via DateUtils.getPrecisionFromType(...); a java.util.Date would collapse the
        // value to milliseconds up front, discarding the sub-millisecond digits these types keep.
        return switch (v.getKindCase()) {
          case TIMESTAMP_VALUE -> GrpcTypeConverter.tsToInstant(v.getTimestampValue());
          case INT64_VALUE -> new Date(v.getInt64Value()); // epoch ms expected
          case STRING_VALUE -> {
            // Issue #5045 (COR-12): mirror the DATE/DATETIME branch. A numeric string is epoch
            // milliseconds (backward compatible); anything else is parsed as ISO-8601 (or a
            // schema-configured format) instead of throwing NumberFormatException. Return an Instant
            // (not java.util.Date) so sub-millisecond precision survives - Type.convert() truncates
            // to the column's declared precision.
            final String s = v.getStringValue();
            // Issue #9969: see the DATE/DATETIME branch
            if (GrpcTemporalCodec.ZONED_DATETIME.equalsIgnoreCase(v.getLogicalType())
                && GrpcTemporalCodec.decodeString(s, v.getLogicalType()) instanceof ZonedDateTime zdt)
              yield zdt.toInstant();
            try {
              yield Instant.ofEpochMilli(Long.parseLong(s));
            } catch (final NumberFormatException ignored) {
              // Straight to an Instant, not through a count of nanoseconds: that count saturates past 2262-04-11, so a later
              // date was stored as that day, also in a DATETIME_SECOND or DATETIME_MICROS property, which holds it
              yield parseTemporalText(db, s, propName, t, v).toInstant(ZoneOffset.UTC);
            }
          }
          default -> throw cannotConvert(propName, t, v);
        };
      }
    }

    // default fallback
    return fromGrpcValue(v);
  }

  /** The refusal of a value whose kind the declared type cannot hold, answered {@code INVALID_ARGUMENT} like the engine's own (issue #11382). */
  private static IllegalArgumentException cannotConvert(final String propName, final Type type, final GrpcValue value) {
    return new IllegalArgumentException(
        "Cannot convert a gRPC value of kind " + value.getKindCase() + " to type " + type + " for property '" + propName + "'");
  }

  /**
   * The text of a date or datetime value, as {@link DateUtils#parseDateTime} reads it: zone-less, anchored at UTC. The refusal of
   * text that is no date is a {@code DateTimeParseException}, which is not an {@link IllegalArgumentException} and so answered
   * {@code INTERNAL}, where HTTP answers the same text 400: it is refused here as the mistake of the caller it is.
   */
  private static LocalDateTime parseTemporalText(final Database db, final String text, final String propName, final Type type,
      final GrpcValue value) {
    try {
      return DateUtils.parseDateTime(db, text);
    } catch (final DateTimeException e) {
      throw new IllegalArgumentException(
          "Cannot convert a gRPC value of kind " + value.getKindCase() + " to type " + type + " for property '" + propName + "': "
              + e.getMessage(), e);
    }
  }

  private String generateTransactionId() {
    // UUID (CSPRNG-backed) instead of System.nanoTime(): high-entropy so it cannot be enumerated by an
    // attacker guessing values around a known point in time, and collision-free so two concurrent begins
    // can never map to the same id and drive one another's server-side transaction.
    return "tx_" + UUID.randomUUID();
  }

  private static String langOrDefault(String language) {
    return language == null || language.isEmpty() ? "sql" : language;
  }

  // ---- Debug helpers ----

  /**
   * The FINE traces of the conversions describe a value by its shape - type, length, size - and show what it holds only
   * when this is set, the same opt-in the client's {@code ProtoUtils} reads. The traces became reachable once their
   * guards started following the logging configuration (#9984), and turning a logger to FINE to watch the wire must
   * not also start copying record content into the log.
   */
  private static final boolean LOG_SHOW_VALUES = Boolean.getBoolean("arcadedb.grpc.log.showString");

  private static String summarizeJava(Object o) {
    if (o == null)
      return "null";
    try {
      if (o instanceof CharSequence s)
        return LOG_SHOW_VALUES ?
            "String(" + s.length() + ")=\"" + (s.length() > 120 ? s.subSequence(0, 120) + "…" : s) + "\"" :
            "String(" + s.length() + ")";
      if (o instanceof byte[] b)
        return "bytes[" + b.length + "]";
      if (o instanceof Collection<?> c)
        return o.getClass().getSimpleName() + "[size=" + c.size() + "]";
      if (o instanceof Map<?, ?> m)
        return o.getClass().getSimpleName() + "[size=" + m.size() + "]";
      if (o instanceof Identifiable id)
        return o.getClass().getSimpleName() + "(" + id.getIdentity() + ")";
      return LOG_SHOW_VALUES ? o.getClass().getSimpleName() + "(" + o + ")" : o.getClass().getSimpleName();
    } catch (Exception e) {
      return o.getClass().getSimpleName();
    }
  }

  private static String summarizeResult(final Result result) {
    if (LOG_SHOW_VALUES)
      return String.valueOf(result);
    return "Result(rid=" + result.getIdentity().map(Object::toString).orElse("none") + ", properties=" + result.getPropertyNames() + ")";
  }

  private static String summarizeGrpc(GrpcValue v) {
    if (v == null)
      return "GrpcValue(null)";
    if (!LOG_SHOW_VALUES)
      return switch (v.getKindCase()) {
        case STRING_VALUE -> "STRING(" + v.getStringValue().length() + ")";
        case BYTES_VALUE -> "BYTES[" + v.getBytesValue().size() + "]";
        case LIST_VALUE -> "LIST[size=" + v.getListValue().getValuesCount() + "]";
        case FLOAT_ARRAY_VALUE -> "FLOAT_ARRAY[size=" + v.getFloatArrayValue().getValuesCount() + "]";
        case DOUBLE_ARRAY_VALUE -> "DOUBLE_ARRAY[size=" + v.getDoubleArrayValue().getValuesCount() + "]";
        case MAP_VALUE -> "MAP[size=" + v.getMapValue().getEntriesCount() + "]";
        case EMBEDDED_VALUE -> "EMBEDDED[type=" + v.getEmbeddedValue().getType() + ", size=" + v.getEmbeddedValue().getFieldsCount() + "]";
        case LINK_VALUE -> "LINK(" + v.getLinkValue().getRid() + ")";
        default -> v.getKindCase().name();
      };
    switch (v.getKindCase()) {
      case BOOL_VALUE:
        return "BOOL(" + v.getBoolValue() + ")";
      case INT32_VALUE:
        return "INT32(" + v.getInt32Value() + ")";
      case INT64_VALUE:
        return "INT64(" + v.getInt64Value() + ")";
      case FLOAT_VALUE:
        return "FLOAT(" + v.getFloatValue() + ")";
      case DOUBLE_VALUE:
        return "DOUBLE(" + v.getDoubleValue() + ")";
      case STRING_VALUE: {
        String s = v.getStringValue();
        return "STRING(" + s.length() + ")=\"" + (s.length() > 120 ? s.substring(0, 120) + "…" : s) + "\"";
      }
      case BYTES_VALUE:
        return "BYTES[" + v.getBytesValue().size() + "]";
      case TIMESTAMP_VALUE:
        return "TIMESTAMP(" + v.getTimestampValue().getSeconds() + "." + v.getTimestampValue().getNanos() + ")";
      case LIST_VALUE:
        return "LIST[size=" + v.getListValue().getValuesCount() + "]";
      case FLOAT_ARRAY_VALUE:
        return "FLOAT_ARRAY[size=" + v.getFloatArrayValue().getValuesCount() + "]";
      case DOUBLE_ARRAY_VALUE:
        return "DOUBLE_ARRAY[size=" + v.getDoubleArrayValue().getValuesCount() + "]";
      case MAP_VALUE:
        return "MAP[size=" + v.getMapValue().getEntriesCount() + "]";
      case EMBEDDED_VALUE:
        return "EMBEDDED[type=" + v.getEmbeddedValue().getType() + ", size=" + v.getEmbeddedValue().getFieldsCount() + "]";
      case LINK_VALUE:
        return "LINK(" + v.getLinkValue().getRid() + ")";
      case DECIMAL_VALUE:
        // Unbounded: this also describes the values the server encodes, and a stored decimal may be beyond the request bounds
        return "DECIMAL(" + GrpcTypeConverter.toUnboundedBigDecimal(v.getDecimalValue()) + ")";
      case KIND_NOT_SET:
      default:
        return "GrpcValue(KIND_NOT_SET)";
    }
  }

  private static GrpcValue ridValue(final RID rid) {
    return GrpcValue.newBuilder().setLinkValue(GrpcLink.newBuilder().setRid(GrpcLinkedRIDsInterceptor.text(rid)).build()).setLogicalType("rid")
        .build();
  }

  /** A link charged to {@code budget} as a value of the message. */
  private static GrpcValue chargedRidValue(final RID rid, final GrpcEncodingBudget budget) {
    budget.chargeValue();
    return budget.placed(ridValue(rid));
  }

  /**
   * The {@code @cat} of a record: its Java shape and, for a record that has none of its own (a detached document), its schema
   * type. The rule of {@code JsonSerializer}, so the three encodings of a record agree on it. The values are shared: there are
   * only three, and the MAP encoding asks for one per nested record.
   */
  private static GrpcValue categoryOf(final Document document) {
    if (document instanceof Vertex)
      return CATEGORY_VERTEX;
    if (document instanceof Edge)
      return CATEGORY_EDGE;
    final DocumentType type = document.getType();
    return type instanceof VertexType ? CATEGORY_VERTEX : type instanceof EdgeType ? CATEGORY_EDGE : CATEGORY_DOCUMENT;
  }

  /** Charges {@code budget} what {@link #toGrpcValue(Object, ProjectionConfig, GrpcEncodingBudget)} charges for a text. */
  private static GrpcValue chargedCategoryOf(final Document document, final GrpcEncodingBudget budget) {
    budget.chargeValue();
    return budget.chargeScalar(categoryOf(document));
  }

  /**
   * Puts one metadata entry of a record nested in a MAP projection, unless the soft limit of the projection has no room for it.
   * An entry that goes out is charged to the budget of the message as a property is: its key, and its value.
   */
  private static void putProjectedMeta(final GrpcMap.Builder mb, final ProjectionConfig pc, final GrpcEncodingBudget budget,
      final String key, final GrpcValue value) {
    if (pc.wouldExceed(GrpcTypeConverter.bytesOf(key) + value.getSerializedSize())) {
      pc.truncated = true;
      return;
    }
    budget.charge(key.length() + GrpcEncodingBudget.VALUE_COST);
    budget.chargeScalar(value);
    mb.putEntries(key, budget.placed(value));
  }

  /**
   * {@code debug} is what {@link #toGrpcValue(Object, ProjectionConfig, GrpcEncodingBudget)} already asked the logger: once per
   * value is enough.
   */
  private GrpcValue dbgEnc(final boolean debug, final Object in, final GrpcValue out) {
    if (debug)
      LogManager.instance().log(this, Level.FINE, "GRPC-ENC [toGrpcValue] in=%s -> out=%s", summarizeJava(in), summarizeGrpc(out));
    return out;
  }

  private Object dbgDec(String where, GrpcValue in, Object out, String ctx) {
    // Guard the eager summary building so nothing is allocated at the default (non-debug) log level.
    if (LogManager.instance().isLoggable(this, Level.FINE))
      LogManager.instance()
          .log(this, Level.FINE, "GRPC-DEC [%s]%s in=%s -> out=%s", where, ctx == null ? "" : " " + ctx,
              summarizeGrpc(in),
              summarizeJava(out));
    return out;
  }

  // --- Gson structural encoder: JsonElement -> GrpcValue ---
  private GrpcValue gsonToGrpc(final JsonElement n, final GrpcEncodingBudget budget) {

    budget.chargeValue();

    GrpcValue.Builder b = GrpcValue.newBuilder();

    if (n == null || n.isJsonNull()) {
      return b.build(); // KIND_NOT_SET => null on the client
    }

    if (n.isJsonPrimitive()) {
      JsonPrimitive p = n.getAsJsonPrimitive();
      if (p.isBoolean())
        return b.setBoolValue(p.getAsBoolean()).build();
      if (p.isNumber()) {
        BigDecimal bd;
        try {
          bd = p.getAsBigDecimal();
        } catch (Exception e) {
          return b.setDoubleValue(p.getAsDouble()).build();
        }
        if (bd.scale() == 0) {
          try {
            int i = bd.intValueExact();
            return b.setInt32Value(i).build();
          } catch (ArithmeticException ignore) {
          }
          try {
            long l = bd.longValueExact();
            return b.setInt64Value(l).build();
          } catch (ArithmeticException ignore) {
          }
        }
        return budget.placed(b.setDecimalValue(GrpcTypeConverter.toGrpcDecimal(bd)).build());
      }
      final String text = p.getAsString();
      budget.charge(text.length());
      return b.setStringValue(text).build();
    }

    if (n.isJsonArray()) {
      GrpcList.Builder lb = GrpcList.newBuilder();
      budget.descend(GrpcEncodingBudget.LIST_LEVELS);
      try {
        for (JsonElement e : n.getAsJsonArray()) {
          lb.addValues(gsonToGrpc(e, budget));
        }
      } finally {
        budget.ascend(GrpcEncodingBudget.LIST_LEVELS);
      }
      return b.setListValue(lb.build()).build();
    }

    if (n.isJsonObject()) {
      GrpcMap.Builder mb = GrpcMap.newBuilder();
      JsonObject obj = n.getAsJsonObject();
      budget.descend(GrpcEncodingBudget.MAP_LEVELS);
      try {
        for (var entry : obj.entrySet()) {
          budget.charge(entry.getKey().length());
          mb.putEntries(entry.getKey(), gsonToGrpc(entry.getValue(), budget));
        }
      } finally {
        budget.ascend(GrpcEncodingBudget.MAP_LEVELS);
      }
      return b.setMapValue(mb.build()).build();
    }

    final String text = n.toString();
    budget.charge(text.length());
    return b.setStringValue(text).build();
  }

  static final class ProjectionConfig {
    final boolean            include;
    final ProjectionEncoding enc;
    final int                softLimitBytes; // 0 = no soft limit

    // Running counter for MAP/JSON builds:
    final    AtomicInteger used      = new AtomicInteger(0);
    volatile boolean       truncated = false;

    ProjectionConfig(boolean include, ProjectionEncoding enc, int softLimitBytes) {
      this.include = include;
      this.enc = enc == null ? ProjectionEncoding.PROJECTION_AS_LINK : enc;
      this.softLimitBytes = Math.max(softLimitBytes, 0);
    }

    boolean wouldExceed(int add) {
      if (softLimitBytes <= 0)
        return false;
      int after = used.addAndGet(add);
      if (after > softLimitBytes) {
        truncated = true;
      }
      return after > softLimitBytes;
    }

    public boolean isInclude() {
      return include;
    }

    public ProjectionEncoding getEnc() {
      return enc;
    }
  }
}
