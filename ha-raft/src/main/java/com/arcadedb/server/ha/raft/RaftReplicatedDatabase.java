/*
 * Copyright 2021-present Arcade Data Ltd (info@arcadedata.com)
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
package com.arcadedb.server.ha.raft;

import com.arcadedb.ContextConfiguration;
import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.DataEncryption;
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseContext;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.DocumentCallback;
import com.arcadedb.database.DocumentIndexer;
import com.arcadedb.database.EmbeddedModifier;
import com.arcadedb.database.GlobalVariableStore;
import com.arcadedb.database.LinkedCommit;
import com.arcadedb.database.LocalDatabase;
import com.arcadedb.database.LocalTransactionExplicitLock;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.database.MutableEmbeddedDocument;
import com.arcadedb.database.ProtocolContext;
import com.arcadedb.database.RID;
import com.arcadedb.database.Record;
import com.arcadedb.database.RecordCallback;
import com.arcadedb.database.RecordEvents;
import com.arcadedb.database.RecordFactory;
import com.arcadedb.database.RefusedBeforePublishingException;
import com.arcadedb.database.TransactionContext;
import com.arcadedb.database.UserCodeNesting;
import com.arcadedb.database.async.AsyncQuiesce;
import com.arcadedb.database.async.DatabaseAsyncExecutor;
import com.arcadedb.database.async.ErrorCallback;
import com.arcadedb.database.async.OkCallback;
import com.arcadedb.engine.BasePage;
import com.arcadedb.engine.ComponentFile;
import com.arcadedb.engine.Dictionary;
import com.arcadedb.engine.ErrorRecordCallback;
import com.arcadedb.engine.FileManager;
import com.arcadedb.engine.LocalBucket;
import com.arcadedb.engine.PageId;
import com.arcadedb.engine.PageManager;
import com.arcadedb.engine.PaginatedComponent;
import com.arcadedb.engine.PaginatedComponentFile;
import com.arcadedb.engine.TransactionManager;
import com.arcadedb.engine.UnreferencedFiles;
import com.arcadedb.engine.WALFile;
import com.arcadedb.engine.WALFileFactory;
import com.arcadedb.exception.ArcadeDBException;
import com.arcadedb.exception.CommandExecutionException;
import com.arcadedb.exception.CommandParsingException;
import com.arcadedb.exception.CommandSQLParsingException;
import com.arcadedb.exception.CommandSemanticException;
import com.arcadedb.exception.DatabaseIsClosedException;
import com.arcadedb.exception.DeletedEntityException;
import com.arcadedb.exception.DuplicatedKeyException;
import com.arcadedb.exception.ExternalResourceException;
import com.arcadedb.exception.LeaderNotAvailableException;
import com.arcadedb.exception.LinkedCommitIncompleteException;
import com.arcadedb.exception.LockTimeoutException;
import com.arcadedb.exception.NeedRetryException;
import com.arcadedb.exception.QueryNotIdempotentException;
import com.arcadedb.exception.ReadConsistencyNotConfirmedException;
import com.arcadedb.exception.SchemaException;
import com.arcadedb.exception.TimeoutException;
import com.arcadedb.exception.TransactionCommittedRemotelyException;
import com.arcadedb.exception.TransactionException;
import com.arcadedb.exception.TransactionOutcomeUnknownException;
import com.arcadedb.exception.ImplicitTransactionRequiredException;
import com.arcadedb.exception.InvalidArgumentException;
import com.arcadedb.exception.ObjectInUseException;
import com.arcadedb.exception.UnknownFunctionException;
import com.arcadedb.exception.ValidationException;
import com.arcadedb.function.sql.misc.SQLFunctionEnsureLabelTypes;
import com.arcadedb.graph.Edge;
import com.arcadedb.graph.GraphBatch;
import com.arcadedb.graph.GraphEngine;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.graph.Vertex;
import com.arcadedb.index.IndexBuildRefusedException;
import com.arcadedb.index.IndexCursor;
import com.arcadedb.index.columnar.ColumnarIndexManager;
import com.arcadedb.index.fulltext.FullTextCorpusDeltas;
import com.arcadedb.log.LogManager;
import com.arcadedb.network.binary.QuorumNotReachedException;
import com.arcadedb.network.binary.ReplicatedEntryTooLargeException;
import com.arcadedb.network.binary.ReplicationQueueFullException;
import com.arcadedb.network.binary.ServerIsNotTheLeaderException;
import com.arcadedb.query.OperationType;
import com.arcadedb.query.QueryEngine;
import com.arcadedb.query.RunningQuery;
import com.arcadedb.query.facet.FacetResults;
import com.arcadedb.query.opencypher.optimizer.statistics.GraphStatisticsCache;
import com.arcadedb.query.opencypher.query.CypherPlanCache;
import com.arcadedb.query.opencypher.query.CypherStatementCache;
import com.arcadedb.query.select.Select;
import com.arcadedb.query.sql.executor.CommandTimeoutOverride;
import com.arcadedb.query.sql.executor.InternalResultSet;
import com.arcadedb.query.sql.executor.QueryAdmissionGate;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultInternal;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.query.sql.parser.ExecutionPlanCache;
import com.arcadedb.query.sql.parser.StatementCache;
import com.arcadedb.remote.RemoteExceptionRebuilder;
import com.arcadedb.schema.LocalSchema;
import com.arcadedb.schema.Schema;
import com.arcadedb.security.LocalSourceAccess;
import com.arcadedb.security.SecurityDatabaseUser;
import com.arcadedb.security.SecurityManager;
import com.arcadedb.security.StoredCodeUser;
import com.arcadedb.serializer.BinarySerializer;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.ArcadeDBServer;
import com.arcadedb.server.ClusterCapabilityNotReadyException;
import com.arcadedb.server.ForwardedRequestIdContext;
import com.arcadedb.server.HAReplicatedDatabase;
import com.arcadedb.server.HAServerPlugin;
import com.arcadedb.server.LeaderForwardContext;
import com.arcadedb.server.PeerRequest;
import com.arcadedb.server.UndeclaredLinkedRIDs;
import com.arcadedb.server.http.handler.DatabaseAbstractHandler;
import com.arcadedb.server.http.handler.AbstractServerHttpHandler;
import com.arcadedb.server.http.IdempotencyCache;
import com.arcadedb.server.http.RequestStillInFlightException;
import com.arcadedb.server.http.ResultSetTooLargeException;
import com.arcadedb.server.http.RetryLaterException;
import com.arcadedb.server.http.handler.LeaderDial;
import com.arcadedb.utility.CallableNoReturn;
import org.apache.ratis.protocol.RaftPeerId;

import java.io.IOException;
import java.net.ConnectException;
import java.nio.ByteBuffer;
import java.net.http.HttpClient;
import java.net.http.HttpConnectTimeoutException;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.HttpTimeoutException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.IntPredicate;
import java.util.function.IntSupplier;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.function.UnaryOperator;
import java.util.logging.Level;
import java.util.zip.CRC32;

import javax.net.ssl.SSLHandshakeException;

/**
 * A {@link DatabaseInternal} wrapper that intercepts commit() to submit WAL changes through Raft consensus.
 * On the leader, the transaction is committed locally after Raft consensus is reached.
 * On replicas, the transaction is forwarded to the leader via the Raft client.
 */
public class RaftReplicatedDatabase implements DatabaseInternal, HAReplicatedDatabase {
  /**
   * Carries transaction state between Phase 1 (WAL capture under lock) and
   * Replication (without lock) and Phase 2 (local apply under lock).
   * Package-private so unit tests can build one for {@link #replicateAndCommitLocally}.
   */
  record ReplicationPayload(
      TransactionContext tx,
      TransactionContext.TransactionPhase1 phase1,
      byte[] walData,
      Map<Integer, Integer> bucketDeltas,
      List<FullTextCorpusDeltas.CorpusDelta> corpusDeltas
  ) {
    /** A transaction that wrote no full-text index: no BM25 corpus counters to carry. */
    ReplicationPayload(final TransactionContext tx, final TransactionContext.TransactionPhase1 phase1, final byte[] walData,
        final Map<Integer, Integer> bucketDeltas) {
      this(tx, phase1, walData, bucketDeltas, Collections.emptyList());
    }
  }

  /** A leader commit past its phase 1 (issue #15660): the thread that runs it, and its registration once it has one. */
  private static final class PreparedCommit {
    private final    Thread      committer = Thread.currentThread();
    private volatile LocalCommit registered;

    /** Whether the committed state of this node may still lack what the commit wrote, for want of its publication. */
    private boolean isUnsettled() {
      final LocalCommit local = registered;
      return local == null || !local.isSettled();
    }
  }

  // Thread-local buffers used to accumulate WAL data when commit() is called inside
  // a recordFileChanges() callback. The buffered entries are then embedded in the
  // SCHEMA_ENTRY so replicas receive them atomically with the file-creation step.
  private static final ThreadLocal<List<byte[]>>                schemaWalBuffer         = ThreadLocal.withInitial(ArrayList::new);
  private static final ThreadLocal<List<Map<Integer, Integer>>> schemaBucketDeltaBuffer = ThreadLocal.withInitial(ArrayList::new);
  // Set to TRUE only on the thread executing a recordFileChanges() DDL callback, so that
  // commit() knows to buffer WAL to schemaWalBuffer rather than replicate via Raft.
  // This MUST be thread-local: using the shared getRecordedChanges() != null check would
  // cause concurrent user-transaction threads to buffer their WAL and lose it, producing
  // WALVersionGapException on followers (version gap from unreplicated writes).
  private static final ThreadLocal<Boolean>                     isSchemaCommitThread    = new ThreadLocal<>();
  // Accumulates TimeSeries sealed-store blobs recorded during a runWithCompactionReplication session
  // (issue #4382). Drained into the SCHEMA_ENTRY shipped at the end of the session so followers
  // install the rewritten sealed files atomically with the buffered mutable-bucket clear WAL.
  private static final ThreadLocal<List<RaftLogEntryCodec.TsSealedBlob>> compactionSealedBuffer =
      ThreadLocal.withInitial(ArrayList::new);
  /**
   * What the compaction running on this thread persists of its swap - the schema save, the drops of the files it replaced -
   * held back until the entry publishing it is accepted (issue #11240). Non-null only inside
   * {@link #runWithCompactionReplication}; per database, unlike the buffers above, because the deferral is asked through
   * the database the compaction runs on.
   */
  private final ThreadLocal<List<CallableNoReturn>> compactionPersistence = new ThreadLocal<>();
  /**
   * The commit locks of the files the compaction running on this thread created, held until the entry publishing it is
   * accepted or the compaction fails (issue #12236). Non-null only inside {@link #runWithCompactionReplication}, like
   * {@link #compactionPersistence}.
   */
  private final ThreadLocal<List<Integer>> compactionHeldLocks = new ThreadLocal<>();

  /**
   * The page count every file had when the compaction running on this thread started: what the file holds past it is shipped. Lowered
   * by {@link #compactionRollsBackPagesOf}. Non-null only inside {@link #runWithCompactionReplication} (issue #16394).
   */
  private final ThreadLocal<Map<Integer, Integer>> compactionPageCountsBefore = new ThreadLocal<>();
  /**
   * Leader commits that passed the recording-session gate of {@link #commit()} and have not ended, and how many of them the
   * current thread accounts for (issue #12098). A schema session waits for them before it asks for the exclusive lock, see
   * {@link #awaitCommitsPastRecordingSessionGate()}.
   */
  private final AtomicInteger      commitsPastRecordingSessionGate = new AtomicInteger();
  private final ThreadLocal<int[]> gatedCommitsOfThisThread        = ThreadLocal.withInitial(() -> new int[1]);
  /**
   * The leader commits past their phase 1, by their transaction (issue #15660). Added under the database read lock and removed when
   * the commit ends, so a schema session that holds the write lock sees every commit whose records the committed state may still
   * lack, see {@link #awaitPublicationOfPreparedCommits}.
   */
  private final ConcurrentMap<TransactionContext, PreparedCommit> preparedCommits = new ConcurrentHashMap<>();
  /**
   * The outermost {@code recordFileChanges} sessions of this database whose callback has begun and whose outcome is not settled yet
   * (issue #14576). The change a session makes is in this node's schema from the moment its callback runs, and it is the cluster's
   * only once the entry publishing it is accepted. A session that is refused quarantines the database, and does so BEFORE it
   * settles its ticket, so a ticket that is gone means that any quarantine its session earned is already standing. See
   * {@link #refuseDdlAnsweredFromAnUnpublishedSchema}.
   */
  private final SchemaSessionTracker schemaSessions = new SchemaSessionTracker();
  /**
   * Non-null only while a {@code recordFileChanges} session on THIS thread is shipping its buffered WAL in
   * instalments (issue #6136). Thread-local for the same reason the buffers are, and null everywhere else - notably
   * in {@code runWithCompactionReplication}, which buffers too but produces a bounded amount of it and chunks its
   * synthetic WAL as it serializes.
   */
  private static final ThreadLocal<SchemaInstalmentState>                schemaInstalments      = new ThreadLocal<>();
  /**
   * Schema-WAL instalments this DATABASE has shipped since it was opened, and what they cost (issues #6136, #6144).
   * <p>
   * PER DATABASE, not per JVM, which is the whole reason these are instance fields: a multi-database server would
   * otherwise report one number for every database on it, and "which database stalls its writers while it ships"
   * is precisely the question being asked. Exported as Micrometer gauges tagged {@code database=<name>} through
   * {@code RaftHAServer.getSchemaInstalmentSamples()}.
   * <p>
   * DURATION is the number that matters more than the count. Each instalment is a quorum round trip taken while the
   * database write lock is held (see {@link #flushSchemaWalBufferIfFull}), so it is what a stalled writer is waiting
   * on and what eats into the {@code arcadedb.ha.quorumTimeout} budget; a count alone cannot tell 200 fast
   * instalments from 3 that each waited on a slow quorum member, which is why the max is kept alongside the total.
   * <p>
   * Zero on a node that never crossed the threshold, which is every node until an index is rebuilt or a DDL callback
   * writes more than half a Raft entry's worth of pages. Monotonic for the life of the open database and reset by a
   * close/reopen, like every other counter on this instance.
   */
  private final        AtomicLong                                        schemaInstalmentsShipped = new AtomicLong();
  private final        AtomicLong                                        schemaInstalmentTotalMs  = new AtomicLong();
  private final        AtomicLong                                        schemaInstalmentMaxMs    = new AtomicLong();

  /**
   * Sealed-store slices this database has shipped since it opened (issue #4416). Zero on every node whose sealed
   * stores fit one Raft entry, which is what makes it worth reading: a non-zero value says compaction is now
   * shipping a store that would previously have been refused, and how much Raft traffic that costs per cycle.
   */
  private final        AtomicLong                                        sealedChunksShipped      = new AtomicLong();
  private final        AtomicLong                                        sealedChunksMaxSequence  = new AtomicLong();

  /**
   * The schema document this node last SHIPPED to the followers, and the length of the last WHOLE document it
   * shipped (issue #6989). Together they are what lets the next schema change go out as a delta:
   * {@link SchemaDelta#compute} diffs against the former, and the latter says whether the result is small
   * enough to be worth shipping instead of the document.
   * <p>
   * Written only after {@code replicateSchema} has returned - an entry that never reached the log did not move
   * the followers - and only from inside a recording session, which is exclusive per database. Volatile for
   * visibility across the threads that take that session in turn, not for atomicity between the two.
   * <p>
   * <b>Staleness is caught by the RAFT TERM the cache was filled in.</b> Only the leader ships schema entries,
   * and a new leader always runs in a strictly higher term, so within one term this node is the only node that
   * can have moved the followers - and across a term boundary the cache says nothing about what the other leader
   * shipped. {@link #schemaDeltaFor} therefore compares the cached term against the current one and falls back
   * to the whole document when they differ, which covers leadership loss, a re-election, and a step-down that
   * this node won again.
   * <p>
   * The schema VERSION cannot do that job: {@code saveConfiguration()} defers while a transaction is active, so
   * the version a DDL run inside {@code db.transaction(...)} produces lands AFTER the entry has shipped, and a
   * version-based guard would refuse every delta. It is carried in the payload for diagnostics only.
   * <p>
   * <b>Cost:</b> one parsed schema document retained per replicated database, which for the multi-MB schema this
   * issue is about is tens of MB of heap. That is why it is held only while a delta could actually ship - the
   * setting on AND every peer advertising the capability, issue #7219; see {@link #rememberReplicatedSchema} -
   * and why the base is kept parsed rather than as text: a diff
   * against text would have to re-parse it on every DDL, which is one of the very costs the delta exists to
   * avoid.
   */
  private volatile     JSONObject                                        lastReplicatedSchema     = null;
  private volatile     long                                              lastReplicatedSchemaTerm = -1L;
  private volatile     int                                               lastFullSchemaLength     = 0;

  /**
   * How many schema changes this database has shipped as a DELTA, and how many as a whole document (issue
   * #6989). Read together they are the operator's answer to "is the delta path actually engaged?", which a
   * boolean setting alone cannot give: the leader falls back to the document on its own whenever the cached
   * base is not what the followers hold, so a cluster with {@code arcadedb.ha.schemaDelta} on can still be
   * shipping documents - and a ratio that never moves is the symptom to chase.
   */
  private final        AtomicLong                                        schemaDeltasShipped      = new AtomicLong();
  private final        AtomicLong                                        schemaDocumentsShipped   = new AtomicLong();

  /** Throttle window for the "deltas are on but withheld" report (issue #7219), per database. */
  private static final long                                              SCHEMA_DELTA_WITHHELD_LOG_THROTTLE_MS = 5 * 60_000L;
  private static final long                                              TX_PREPARED_AT_WITHHELD_LOG_THROTTLE_MS = 5 * 60_000L;
  private volatile long                                                  lastTxPreparedAtWithheldLog;
  private static final long                                              CORPUS_DELTAS_WITHHELD_LOG_THROTTLE_MS = 5 * 60_000L;
  private volatile long                                                  lastCorpusDeltasWithheldLog;

  private static final long                                              FORWARDED_ANSWER_CUT_LOG_THROTTLE_MS = 5 * 60_000L;
  private volatile long                                                  lastForwardedAnswerCutLog;

  /**
   * Throttle window for the "releasing entry unpublished" warning (issue #9411): during a prolonged in-place restart
   * every in-flight commit reaches it, so it is said once per window, with the count of the commits it stood for.
   */
  static final         long                                              UNPUBLISHED_RELEASE_LOG_THROTTLE_NS = TimeUnit.MINUTES.toNanos(1);
  private final        AtomicLong                                        lastUnpublishedReleaseLog = new AtomicLong(Long.MIN_VALUE);
  private final        AtomicLong                                        unpublishedReleasesSinceLog = new AtomicLong();
  /** Orders the configuration changes this node submits (issue #9763), see {@link #saveConfiguration()}. */
  private final        Object                                            configurationReplicationLock = new Object();

  /**
   * When {@link #logSchemaDeltaWithheld} last reported that a peer is holding deltas back. Plain volatile rather
   * than an atomic: a duplicate line costs nothing and the schema-replication path should not take a lock for a
   * diagnostic.
   */
  private volatile     long                                              lastSchemaDeltaWithheldLog = 0L;
  private volatile     long                                              lastSchemaDeltaDeclinedLog = 0L;
  private volatile     long                                              lastCompactionSkippedLog   = 0L;

  /**
   * Memoized unreferenced-file count behind the (file modification count, schema version) gate (issue #6168).
   * <p>
   * Lives HERE, on the database instance, rather than in a map on the server: the gauge that reads it is refreshed
   * per open replicated database, so a per-instance holder needs no keying and no eviction - it is collected with
   * the database it describes. See {@link UnreferencedFiles.MemoizedCount} for why the cached value cannot go stale.
   */
  private final        UnreferencedFiles.MemoizedCount                   unreferencedFiles        = new UnreferencedFiles.MemoizedCount();

  /**
   * Bookkeeping for a {@code recordFileChanges} session that ships its WAL incrementally (issue #6136).
   * <p>
   * An index rebuild inside such a session commits once per {@code IndexBuilder.BUILD_BATCH_SIZE} records, and
   * every one of those commits buffered a full WAL image that was only drained when the callback returned: peak
   * leader heap was the whole rebuilt index, plus a repeat of every page touched by more than one batch. This
   * accumulates the same thing but flushes it as an ordered prefix once it crosses a threshold, so heap is bounded
   * by the threshold instead of by the size of the index.
   */
  private static final class SchemaInstalmentState {
    /**
     * Raw buffered bytes at which the next instalment goes out: {@code RaftTransactionBroker.walChunkBudget()},
     * shared with the compaction path so the two cannot drift apart. Zero until the session's FIRST BUFFERED
     * commit resolves it.
     * <p>
     * Resolved once, and lazily, for two different reasons. Once, because it cannot change under a session and the
     * alternative puts a {@code requireRaftServer().getTransactionBroker()} hop on every batch commit of an index
     * build. Lazily, because {@code requireRaftServer()} throws a retryable {@code NeedRetryException} while the
     * Raft server is transiently absent (restart, failover), and resolving it when the session OPENS would fail a
     * {@code recordFileChanges} that buffers nothing and would have completed as a harmless no-op. A session that
     * does buffer needs the server to replicate anyway, so nothing is lost by asking then.
     */
    private long                       threshold;
    /** Raw bytes of WAL currently sitting in {@link #schemaWalBuffer}. */
    private long                       bufferedBytes;
    /**
     * Files an instalment told the followers to create - or MAY have, see the increment site - so the final entry
     * neither re-ships them nor forgets to retire one that the session went on to drop:
     * {@code FileManager.dropFile} CANCELS the recorded create when both happen inside one session, which would
     * otherwise leave the file on the followers only.
     */
    private final Map<Integer, String> shippedFiles = new LinkedHashMap<>();
    /**
     * How many instalments were STARTED; the final entry is unconditional once this is non-zero. Counted before
     * the entry is submitted rather than after, for the reason given at the increment: an instalment over the cap
     * is several entries, and a failure part-way through one still leaves the followers holding what its first
     * chunk created.
     */
    private int                        instalments;
    /**
     * Milliseconds this session spent inside {@code replicateSchemaInstalment}, for the end-of-session summary
     * (issue #6144). Session-scoped rather than read off the database counters, which are cumulative and would
     * describe every session since the database opened.
     */
    private long                       elapsedMs;
    /**
     * The definite refusal of one of this session's entries (issue #9555): the leader turned it away before appending
     * it, so the change the callback already made here will never reach another node. Recorded where the entry is
     * submitted, because the exception itself may reach the session wrapped by the engine code it unwinds through.
     * Never an indeterminate failure ({@link ReplicationDispatchedTimeoutException}), whose entry may still commit.
     * <p>
     * Why a {@code NeedRetryException} from the broker is definite: {@code RaftGroupCommitter} raises one only for an
     * entry the leader refused before appending it ({@code refusedBeforeAppend}: a page conflict, or a leader stepping down
     * for a leadership transfer, issue #11951, when no earlier attempt of the entry may have reached a log), one that never left its queue
     * ({@code QuorumNotReachedException} from {@code dispatchAware} on a PENDING or CANCELLED entry, from {@code stop()}
     * draining the queue, or from a send Ratis rejected synchronously) and one it never queued
     * ({@code ReplicationQueueFullException}). A dispatched entry with no answer is a {@code ReplicationDispatchedTimeoutException}.
     * One more comes from {@code RaftTransactionBroker} (issue #15890): a chunk of a split change with no answer, after which the chunk
     * that publishes the change was never sent.
     * <p>
     * Since issue #9558 also any other failure of an instalment's submit that is not indeterminate, such as a
     * {@code ReplicatedEntryTooLargeException} from the splitter: it leaves the instalment's pages just as unpublished,
     * and is deterministic rather than transient. A failure BEFORE the submit (the broker lookup) is not recorded here:
     * nothing was announced yet, the pages are still in the buffer, and a final entry that goes out later carries them.
     * <p>
     * Sticky: once set, the session cannot publish any more (see {@code recordFileChanges}), even if the callback
     * swallowed the exception. A plain field, because a session and its instalments run on the one thread that owns it.
     */
    private RuntimeException           refusal;
    /**
     * An instalment failed with an outcome nobody knows yet ({@link #isIndeterminatePublishFailure}): its entry may
     * still commit, so a session that then fails is NOT quarantined on the strength of pages that entry may yet carry
     * to every node (issue #9558). A definite {@link #refusal} still is.
     */
    private boolean                    indeterminate;
    /**
     * Whether an entry of this session has committed (issue #13437): an instalment, or a chunk of one that was split. Until it
     * has, nothing of the session's commits reached another node, and the resync a definite refusal starts discards them here.
     */
    private boolean                    delivered;
    /**
     * The commit counts of the session's thread when the session opened (issue #13437), which tell a block that committed only
     * inside the session from one that published something before it: see {@link RefusedBeforePublishingException}.
     */
    private RefusedBeforePublishingException.Watermark watermark;
  }

  /**
   * Registry of leader-side exception class names to a factory that rebuilds the same type from its
   * message, used by {@link #reconstructLeaderException} on forwarded-command errors. Reconstructing
   * the exact type (rather than collapsing to a common supertype) preserves retry semantics for
   * callers: a {@link com.arcadedb.exception.ConcurrentModificationException} or
   * {@link LockTimeoutException} stays a {@link NeedRetryException} subtype and therefore retryable,
   * while a non-retryable {@link TimeoutException} stays distinct instead of being mistaken for a
   * retryable one. It also lets callers catch the specific type directly.
   * <p>
   * Only types with a single {@code (String)} constructor belong here: types that need structured
   * arguments (e.g. {@link DuplicatedKeyException}) are reconstructed explicitly in
   * {@link #reconstructLeaderException}. New entries are safe to add as one line each; extending this
   * map is preferred over reflectively instantiating an arbitrary class name from the response.
   * {@link Map#ofEntries} is used (rather than {@link Map#of}) because the latter caps at ten pairs.
   * <p>
   * A class of a 4xx answer that is not here is read from the remote client's table
   * ({@code RemoteExceptionRebuilder}, issue #12931), so only a type that must be rebuilt as itself
   * on a 5xx or a 503 needs a line here. That table also holds types that are not an
   * {@link ArcadeDBException} ({@code IllegalArgumentException}, {@code SecurityException},
   * {@code NoSuchElementException}): the forwarding path rethrows the refusal it rebuilt as it is,
   * whatever its type, so they reach the client as the leader raised them instead of being wrapped.
   * <p>
   * ArcadeDB's {@code ConcurrentModificationException} is referenced by its fully qualified name, and
   * {@link java.util.ConcurrentModificationException} is intentionally NOT imported, so that a bare
   * {@code ConcurrentModificationException} anywhere in this file cannot silently bind to the JDK type
   * (which the engine never throws) - the root cause of issue #5018.
   */
  private static final Map<String, Function<String, RuntimeException>> LEADER_EXCEPTION_FACTORIES = Map.ofEntries(
      Map.entry(NeedRetryException.class.getName(), NeedRetryException::new),
      // #13437: the leader's session refused before anything of it was published. It describes the leader's own thread, so it is
      // rebuilt as the plain retryable refusal it extends
      Map.entry(RefusedBeforePublishingException.class.getName(), NeedRetryException::new),
      Map.entry(com.arcadedb.exception.ConcurrentModificationException.class.getName(), com.arcadedb.exception.ConcurrentModificationException::new),
      Map.entry(LockTimeoutException.class.getName(), LockTimeoutException::new),
      // #8479: the refusals the leader answers a forwarded commit with BEFORE its entry reaches the Raft log, so the
      // leader rolled it back and a retry runs it for the first time. The lookup is by exact class name, so without
      // these entries they fell through to a plain, non-retryable TransactionException: the follower's retry loop
      // gave up on the first attempt and its HTTP client got a 500 for a conflict that a retry resolves. The page
      // conflict's (String) constructor parses its '[6965 ...]' header back, so the page and version survive the hop.
      // #8481: neither of the two outcomes that follow a DISPATCHED entry is retryable, and neither is a
      // NeedRetryException any more: MajorityCommittedAllFailedException means the entry IS committed (the leader answers
      // it 409 "do not retry", as the TransactionCommittedRemotelyException it now is, and it is rebuilt as itself so this
      // node answers its client the same), and ReplicationDispatchedTimeoutException that it may yet be.
      // #11887: the latter is rebuilt as the engine's TransactionOutcomeUnknownException, so this node answers its client the
      // 504 "outcome unknown" the leader answers, not a 500. Not as the HA type itself: on this node that type means one of
      // ITS OWN entries is indeterminate, which the commit and schema paths reconcile locally.
      Map.entry(MajorityCommittedAllFailedException.class.getName(), MajorityCommittedAllFailedException::new),
      Map.entry(ReplicatedPageConflictException.class.getName(), ReplicatedPageConflictException::new),
      // #8686: the refusal of a transaction prepared before a schema change the leader has applied. Same as the page conflict
      // above: without an entry it would fall through to the non-retryable TransactionException.
      Map.entry(ReplicatedSchemaConflictException.class.getName(), ReplicatedSchemaConflictException::new),
      Map.entry(ReplicationQueueFullException.class.getName(), ReplicationQueueFullException::new),
      Map.entry(QuorumNotReachedException.class.getName(), QuorumNotReachedException::new),
      Map.entry(TimeoutException.class.getName(), TimeoutException::new),
      Map.entry(ReplicationDispatchedTimeoutException.class.getName(), TransactionOutcomeUnknownException::new),
      Map.entry(TransactionOutcomeUnknownException.class.getName(), TransactionOutcomeUnknownException::new),
      Map.entry(TransactionException.class.getName(), TransactionException::new),
      // #5064: preserves the 'committed cluster-wide, do NOT retry' contract when a follower forwards a
      // write to the leader - without this entry the 409 body would collapse to a generic
      // TransactionException on the follower and the client would lose the do-not-retry signal.
      Map.entry(TransactionCommittedRemotelyException.class.getName(), TransactionCommittedRemotelyException::new),
      // #16109: the same contract, for a commit the leader is completing in a linked database
      Map.entry(LinkedCommitIncompleteException.class.getName(), LinkedCommitIncompleteException::new),
      Map.entry(CommandExecutionException.class.getName(), CommandExecutionException::new),
      Map.entry(CommandParsingException.class.getName(), CommandParsingException::new),
      Map.entry(CommandSQLParsingException.class.getName(), CommandSQLParsingException::new),
      Map.entry(CommandSemanticException.class.getName(), CommandSemanticException::new),
      Map.entry(QueryNotIdempotentException.class.getName(), QueryNotIdempotentException::new),
      // #11314: the caller's mistake, which a TransactionException would turn into a server fault; ValidationException is rebuilt
      // with its kind by its own arm, ahead of this table
      Map.entry(UnknownFunctionException.class.getName(), message -> new UnknownFunctionException(null, message)),
      // #11803: a statement refused for what the database holds now, the caller's to resolve and not a server fault
      Map.entry(ObjectInUseException.class.getName(), ObjectInUseException::new),
      // #14115: an index build refused for the definition or a key the caller wrote (400); without an entry the forwarded refusal fell through
      // to the plain TransactionException and this node answered its client 500
      Map.entry(IndexBuildRefusedException.class.getName(), message -> new IndexBuildRefusedException(message, null)),
      // #11974: an openCypher statement that uses an entity it deleted itself (404), and a LOAD CSV URL that cannot be read (400):
      // the caller's to fix, where a TransactionException would answer the client 500 "Error on transaction commit"
      Map.entry(DeletedEntityException.class.getName(), DeletedEntityException::new),
      Map.entry(ExternalResourceException.class.getName(), ExternalResourceException::new),
      // #12161: a statement refused for the transaction the caller holds, the caller's to resolve
      Map.entry(ImplicitTransactionRequiredException.class.getName(), ImplicitTransactionRequiredException::new),
      // #12436: a value the statement carries that the leader refuses (a bare word, a bound that cannot be read, a bucket a type owns),
      // the caller's mistake: without an entry a forwarded DDL answered the follower's client 500 where the leader answers 400
      Map.entry(InvalidArgumentException.class.getName(), InvalidArgumentException::new),
      Map.entry(SchemaException.class.getName(), SchemaException::new));

  /**
   * The back-off a refusal from the leader is relayed with when the leader did not state one this node can read: an
   * in-flight refusal whose body carries none (issue #8343), or an untyped 503 with no delta-seconds
   * {@code Retry-After} (issue #8355). Five seconds is what the leader itself sends for both.
   */
  static final long DEFAULT_IN_FLIGHT_RETRY_AFTER_SECONDS = 5L;

  /** Poll cadence while waiting for a leader to be (re)elected before forwarding a write (issue #4728 follow-up). */
  private static final long LEADER_WAIT_POLL_INTERVAL_MS = 100;

  /**
   * Emits the "no security context, forwarding as root" notice only once per JVM so embedded
   * deployments that legitimately issue writes from background threads don't get log-spammed.
   */
  private final AtomicBoolean forwardAsRootWarned = new AtomicBoolean(false);

  /**
   * Emits the "the leader resolved to this node's own address" notice only once per database, so a
   * misconfigured cluster under load reports the configuration to fix instead of one line per refused
   * write (issue #6191).
   */
  private final AtomicBoolean selfForwardWarned = new AtomicBoolean(false);
  /** The leader's answer to ensureLabelTypes was "unknown function" (issue #11064): said once per database, as {@link #selfForwardWarned}. */
  private final AtomicBoolean unknownEnsureLabelTypesWarned = new AtomicBoolean(false);

  /**
   * Emits the "a peer forwarded a write here and this node is not the leader either" notice only once per
   * database. The refusal itself travels back to the caller; this is so the node that proved the address
   * wrong also says so in its own log (issue #6191).
   */
  private final AtomicBoolean forwardedAgainWarned = new AtomicBoolean(false);

  /** Whether the once-per-database "the leader address names the wrong node" warning has been logged. For tests. */
  boolean misconfigurationWarned() {
    return forwardedAgainWarned.get();
  }

  /** Logged at most once: {@code arcadedb.ha.proxyCommandTimeout} was misconfigured to 0 or negative. */
  private final AtomicBoolean commandTimeoutClampWarned = new AtomicBoolean(false);

  /**
   * Test-only fault-injection hook. Fires after Raft replication succeeds but BEFORE the committing thread completes
   * the local commit (the pages were already published by the state machine at the entry's log position, #6965).
   * Set to a non-null Consumer to simulate a leader crash in this window. Always null in production.
   */
  static volatile Consumer<String> TEST_POST_REPLICATION_HOOK = null;

  /**
   * Test-only fault-injection hook. Fires after the leader registered the prepared transaction with its state machine
   * and BEFORE the entry is dispatched to Raft: an in-place Ratis restart run from here replaces the state machine the
   * transaction is registered with, so the entry is applied by the replacement from its WAL bytes (issue #9411, the
   * race of #8785). Always null in production.
   */
  static volatile Consumer<String> TEST_PRE_DISPATCH_HOOK = null;

  /**
   * Test-only fault-injection hook. Fires on the leader just before the pages of a locally-originated transaction are
   * published - on the Raft apply thread, at the entry's log position, after Raft has already committed the entry.
   * Throw from the consumer to simulate a leader-side phase-2 commit failure while the followers are already ahead
   * (issue #4740). Always null in production.
   */
  static volatile Consumer<String> TEST_PHASE2_COMMIT_FAULT = null;

  public record ReadConsistencyContext(Database.READ_CONSISTENCY consistency, long readAfterIndex) {
  }

  private static final ThreadLocal<ReadConsistencyContext> READ_CONSISTENCY_CONTEXT = new ThreadLocal<>();

  /**
   * The highest index a write of the request served on this thread is known to be committed at, in its only slot, or -1 when it
   * wrote nothing: the bookmark the leader answered with for a write the request forwarded to it (issue #11740), and the index
   * the cluster acknowledged a write committed here at (issue #11742). Reset with the read-consistency context, when a request
   * sets it and when it ends, so a commit made on this thread outside such a request (an async executor, a handler that sets no
   * context) does not outlive the thread's next request. A mutable slot rather than a boxed {@code Long}: it is raised on every
   * commit, and a slot reset in place costs no allocation after the first write of a thread. {@code null} on a thread that
   * never wrote.
   */
  private static final ThreadLocal<long[]> REQUEST_WRITE_BOOKMARK = new ThreadLocal<>();

  public static ReadConsistencyContext getReadConsistencyContext() {
    return READ_CONSISTENCY_CONTEXT.get();
  }

  /**
   * Static helper for setting the read consistency context from tests or non-instance contexts.
   */
  static void applyReadConsistencyContext(final Database.READ_CONSISTENCY consistency, final long readAfterIndex) {
    READ_CONSISTENCY_CONTEXT.set(new ReadConsistencyContext(consistency, readAfterIndex));
  }

  /**
   * Static helper for clearing the read consistency context from tests or non-instance contexts.
   */
  static void removeReadConsistencyContext() {
    READ_CONSISTENCY_CONTEXT.remove();
  }

  @Override
  public void setReadConsistencyContext(final Database.READ_CONSISTENCY consistency, final long readAfterIndex) {
    READ_CONSISTENCY_CONTEXT.set(new ReadConsistencyContext(consistency, readAfterIndex));
    resetRequestWriteBookmark();
  }

  @Override
  public void clearReadConsistencyContext() {
    READ_CONSISTENCY_CONTEXT.remove();
    resetRequestWriteBookmark();
  }

  private static void resetRequestWriteBookmark() {
    final long[] written = REQUEST_WRITE_BOOKMARK.get();
    if (written != null)
      written[0] = -1;
  }

  /**
   * The read-your-writes bookmark: the index of the last entry this node's state machine applied (a transaction, a schema or
   * a security change), not the Ratis applied index (issue #11742). The Ratis index also counts the metadata entry Ratis
   * appends after an entry to record that it committed, and a follower learns that this metadata entry is committed only with
   * the leader's next append: on a quiet cluster the next heartbeat, about 2.5 s later. A read that waited for a bookmark
   * pointing at it waited for that heartbeat rather than for the write, which a follower applies within milliseconds. A
   * metadata entry carries no data, so leaving it out loses nothing a read could see.
   * <p>
   * Two cases still answer an index that is not an entry this state machine applied: while it has applied nothing (its counter
   * is -1) the Ratis applied index stands in, which may be a metadata entry; and after a restart or a snapshot install the
   * counter starts at the snapshot marker, the last index the previous state machine applied, until the next entry moves it.
   * Both are at or past every entry this node holds, so a read that waits for them never misses a write; it may only wait
   * for one more entry than it needs.
   */
  @Override
  public long getLastAppliedIndex() {
    if (raftHAServer == null)
      return -1;
    final ArcadeStateMachine stateMachine = raftHAServer.getStateMachine();
    final long applied = stateMachine != null ? stateMachine.readAppliedIndexCounter() : -1;
    return applied >= 0 ? applied : raftHAServer.getLastAppliedIndex();
  }

  /**
   * The index of the last entry this node's state machine applied (see {@link #getLastAppliedIndex()}, which leaves out the
   * metadata entries Ratis appends on its own, issue #11742), raised to the highest index a write of this request is known to
   * be committed at. That is the leader's bookmark for a write the request forwarded (issue #11740): with a majority quorum
   * the leader can commit it before this node has it, so this node's own index can stand below the write. It is also the index
   * the cluster acknowledged a write committed on this node at: the wait for the local apply of that entry gives up after its
   * deadline, and an apply that failed or is still running leaves the counter below it. The maximum is taken, not the
   * leader's bookmark alone: this node may have applied past it by the time the response is written.
   */
  @Override
  public long getCommitIndexBookmark() {
    final long applied = getLastAppliedIndex();
    final long[] written = REQUEST_WRITE_BOOKMARK.get();
    return written != null ? Math.max(applied, written[0]) : applied;
  }

  /**
   * Raises the bookmark of the request served on this thread to {@code index}, an index a write of the request is committed
   * at (issues #11740, #11742). Package-private for tests.
   */
  static void recordRequestWrite(final long index) {
    if (index < 0)
      return;
    final long[] written = REQUEST_WRITE_BOOKMARK.get();
    if (written == null)
      REQUEST_WRITE_BOOKMARK.set(new long[] { index });
    else if (written[0] < index)
      written[0] = index;
  }

  private final ArcadeDBServer server;
  private final LocalDatabase  proxied;
  private final RaftHAServer   raftHAServer;
  private final HttpClient     httpClient;
  /** The marker a schema session of this database leaves for the next start (issue #14592). */
  private final SchemaSessionMarker schemaSessionMarker;
  /** One instance for every transaction end, which asks it only while a marker stands. */
  private final BooleanSupplier     schemaSessionMarkerStillOwed = this::isSchemaSessionMarkerStillOwed;

  public RaftReplicatedDatabase(final ArcadeDBServer server, final LocalDatabase proxied, final RaftHAServer raftHAServer) {
    this(server, proxied, raftHAServer, null);
  }

  /**
   * @param sharedHttpClient the connect-timeout-bounded client to dial the leader on, or {@code null} to build
   *                         one locally instead. {@code RaftHAPlugin} passes {@link RaftHAServer#getForwardHttpClient()}
   *                         here - ONE client shared by every database this node replicates, not one per
   *                         database (review finding on PR #7650): {@code server.setDatabaseWrapper} constructs
   *                         a {@code RaftReplicatedDatabase} per database, and each unshared
   *                         {@code java.net.http.HttpClient} owns its own default executor/selector thread. A
   *                         {@code null} server, or one whose {@code getConfiguration()} answers null, is not a
   *                         production state - some unit tests drive this class directly with a bare
   *                         {@code mock()} of {@code ArcadeDBServer}, the same tolerance {@code requireRaftServer()}
   *                         and others in this file already extend to a partially-stubbed server; those callers
   *                         pass {@code null} for this parameter too (via the three-arg constructor) and get a
   *                         locally-built client, same as before this parameter existed.
   */
  public RaftReplicatedDatabase(final ArcadeDBServer server, final LocalDatabase proxied, final RaftHAServer raftHAServer,
      final HttpClient sharedHttpClient) {
    this.server = server;
    this.proxied = proxied;
    this.raftHAServer = raftHAServer;
    if (sharedHttpClient != null)
      this.httpClient = sharedHttpClient;
    else {
      final ContextConfiguration configForClient = server != null ? server.getConfiguration() : null;
      this.httpClient = configForClient != null
          ? LeaderDial.newConnectTimeoutBoundedClient(configForClient)
          : HttpClient.newHttpClient();
    }
    this.proxied.setWrappedDatabaseInstance(this);
    this.schemaSessionMarker = new SchemaSessionMarker(proxied.getName(), () -> {
      final ArcadeStateMachine stateMachine = stateMachineOrNull();
      return stateMachine != null ? stateMachine.appliedIndexes : null;
    });
    // A peer of a build that predates the fixed-width float arrays could not read a record holding one (issue #10856)
    final BinarySerializer serializer = proxied.getSerializer();
    if (serializer != null)
      serializer.setFixedWidthFloatArrays(this::fixedWidthFloatArraysAllowed);
  }

  /**
   * Whether a record of this database may hold a float or double array in its fixed-width form: only once every peer has
   * advertised that it reads it (issue #10856). Asked on every write of such an array; the answer is cached for a second.
   */
  private boolean fixedWidthFloatArraysAllowed() {
    final RaftHAServer raft = raftHAServer;
    return raft != null && raft.canWriteFixedWidthFloatArrays();
  }

  /** Only once every peer has advertised that it reads the record (issue #12669): the sealed file is shipped to them as it is. */
  @Override
  public boolean canWriteDownsampledGranularity() {
    final RaftHAServer raft = raftHAServer;
    return raft != null && raft.canWriteDownsampledGranularity();
  }

  /**
   * Only once every peer has advertised that it keeps the digits (issue #16367). Asked once per index created, and asked now rather than
   * read from the cache: a "no" that is no longer true would leave the index with cut keys until its next rebuild.
   */
  @Override
  public boolean canKeepSubMillisKeys() {
    final RaftHAServer raft = raftHAServer;
    return raft != null && raft.peersMissingCapabilityNow(PeerCapabilities.SUB_MILLIS_KEYS).isEmpty();
  }

  /** Whether a {@code recordFileChanges} session of this database has begun and its outcome is not settled yet. */
  boolean isSchemaSessionInFlight() {
    return schemaSessions.inFlight() > 0;
  }

  @Override
  public boolean isReplicated() {
    return true;
  }

  private RaftHAServer requireRaftServer() {
    final RaftHAServer s = raftHAServer;
    if (s == null)
      throw new NeedRetryException("Raft HA server is not available (server may be restarting)");
    return s;
  }


  /**
   * Commits the current transaction through Raft consensus.
   * <p>
   * <b>Two-phase flow with lock release during replication:</b>
   * <ol>
   *   <li><b>Phase 1 (read lock held):</b> Capture WAL bytes and bucket record deltas
   *       via {@code commit1stPhase}. The read lock ensures a consistent snapshot of the
   *       transaction's page changes.</li>
   *   <li><b>Replication (no lock held):</b> Submit the WAL entry to Raft via
   *       {@link RaftTransactionBroker#replicateTransaction} and wait for quorum. Releasing the lock
   *       here allows concurrent transactions to proceed through Phase 1 while this
   *       transaction waits for Raft consensus, significantly improving throughput.</li>
   *   <li><b>Phase 2 (on the Raft apply thread):</b> the state machine publishes the pages when the entry
   *       reaches its position in the log - on the leader from the pages this transaction prepared
   *       ({@code publishCommittedPages}), on replicas from the entry's WAL bytes (issue #6965). Once the entry is
   *       acknowledged, this thread completes the transaction ({@code completeCommit}) on the leader, or waits for
   *       the local apply on a replica.</li>
   * </ol>
   * <p>
   * <b>Phase 2 failure handling:</b> If the local publication fails after Raft has committed the entry,
   * the entry is already in the log and other replicas will apply it. The pages are reconciled from the
   * replicated payload, the leader logs SEVERE and steps down rather than continue with diverged state.
   * <p>
   * <b>Schema WAL buffering:</b> When {@code commit()} is called from inside a
   * {@code recordFileChanges()} callback, the files being created do not yet exist on replicas.
   * Instead of sending a {@code TX_ENTRY} that would fail, the WAL data is buffered in
   * {@link #schemaWalBuffer} and embedded in the {@code SCHEMA_ENTRY} sent after the callback.
   */
  @Override
  public void commit() {
    // Before anything is prepared (issue #8363): a transaction a client began before its database started being
    // replaced read the copy the cluster is discarding, and its page deltas are computed against those pages. It is
    // rolled back here rather than left open, the same end a conflict at commit gives it, so the retry the refusal
    // asks for starts from a clean slate.
    //
    // Not for the empty transaction that closes a write this node forwarded to the leader (issue #12889): it has no page delta to
    // compute against a discarded copy, and by the time it commits the leader has applied the write, so refusing it answers "retry"
    // for what is already done. The HTTP handler's transaction around the forward is exactly that, and the 503 the refusal turned it
    // into is replayed by the client (the retry loop is stopped by #12635, the answer is not). Asked only once a refusal is about to
    // be raised, so a healthy commit pays nothing for it.
    try {
      refuseClientWhileDirectoryIsReplaced();
    } catch (final NeedRetryException e) {
      if (!commitsOnlyAWriteForwardedToTheLeader()) {
        if (proxied.isTransactionActive())
          proxied.rollback();
        throw e;
      }
    }

    proxied.incrementStatsWriteTx();

    final boolean leader = isLeader();

    // Wait for any in-flight FileManager recording session before dispatching a TX_ENTRY.
    // The leader's compaction path (runWithCompactionReplication) creates new index files
    // and ships them via SCHEMA_ENTRY only after the compaction callback returns. If a user
    // transaction commits during that window, its TX_ENTRY may reach Raft before the
    // SCHEMA_ENTRY that creates the file on followers, where TransactionManager.applyChanges
    // silently skips pages whose fileId does not exist - dropping the writes and surfacing
    // later as missing index entries (issue #4083). The schema-commit thread itself uses the
    // schemaWalBuffer below and must not wait on its own session. A commit that passes is counted until it ends, so a
    // schema session can wait for it before asking for the exclusive lock (issue #12098). A commit that passes this check
    // just before a compaction opens its session is ordered by the lock the compaction keeps on the files it creates until
    // its entry is accepted (issue #12236, keepLockedUntilCompactionIsPublished).
    // The statements a nested transaction ran move to the one it is nested in before its after-commit callbacks run, as in
    // LocalDatabase.commit(): a callback can begin this context again and end it, and pop it, itself (issue #15389)
    final DatabaseContext.DatabaseContextTL statementsContext = DatabaseContext.INSTANCE.getContextIfExists(proxied.getDatabasePath());
    if (statementsContext != null)
      statementsContext.handStatementsToOuterTransaction();

    if (statementsContext != null && LinkedCommit.isNeededBy(statementsContext.getLastTransaction())) {
      commitOverLinkedDatabases(statementsContext, statementsContext.getLastTransaction());
      return;
    }

    final boolean gated = leader && !Boolean.TRUE.equals(isSchemaCommitThread.get());
    if (gated)
      commitCountedAtTheRecordingSessionGate(leader);
    else
      commitPastRecordingSessionGate(leader);
  }

  /**
   * The commit of a transaction that changed edges between this database and linked ones (issue #15819), which {@link LinkedCommit} drives
   * through {@link #linkedCommitReplication}. Its callbacks run after it left the gates and the locks, as the ones of any leader commit (issue
   * #12251).
   */
  private void commitOverLinkedDatabases(final DatabaseContext.DatabaseContextTL context, final TransactionContext tx) {
    tx.deferCallbacks();
    try {
      if (Boolean.TRUE.equals(isSchemaCommitThread.get()))
        throw new TransactionException("Edges into a linked database cannot be changed by the commit of a schema change");
      LinkedCommit.commitReplicated(proxied, tx);
    } catch (final Throwable failure) {
      if (tx.isActive())
        rollbackRefusedCommit(tx, failure);
      try {
        runDeferredCallbacks(context, tx);
      } catch (final Throwable fromCallbacks) {
        if (fromCallbacks != failure)
          failure.addSuppressed(fromCallbacks);
      }
      throw failure;
    }
    runDeferredCallbacks(context, tx);
  }

  /** What {@link LinkedCommit} needs of this database: the pieces {@link #commit()} is made of, one at a time. */
  private final LinkedCommit.Replication linkedCommitReplication = new LinkedCommit.Replication() {
    @Override
    public void checkCanCommit() {
      if (!isLeader()) {
        final RaftHAServer raft = raftHAServer;
        final String leader = raft != null ? raft.getLeaderForRefusal() : null;
        throw new ServerIsNotTheLeaderException("Edges into a linked database must be changed on the leader server", leader != null ? leader : "",
            true);
      }
      refuseClientWhileDirectoryIsReplaced();
      refuseCommitWhileStateMachineIsClosed();
    }

    @Override
    public void enter() {
      passRecordingSessionGate();
    }

    @Override
    public void leave() {
      leaveRecordingSessionGate();
    }

    @Override
    public Object prepare() {
      return prepareReplication(true);
    }

    @Override
    public RuntimeException publish(final Object prepared) {
      try {
        replicateAndCommitLocally((ReplicationPayload) prepared, true, stateMachineOrNull());
        return null;
      } catch (final TransactionCommittedRemotelyException e) {
        return e;
      } finally {
        endPreparedCommit((ReplicationPayload) prepared);
      }
    }

    @Override
    public void abandon(final Object prepared) {
      try {
        final TransactionContext tx = ((ReplicationPayload) prepared).tx();
        proxied.incrementStatsTxRollbacks();
        if (tx.isActive())
          tx.rollback();
      } finally {
        endPreparedCommit((ReplicationPayload) prepared);
      }
    }
  };

  @Override
  public LinkedCommit.Replication getLinkedCommitReplication() {
    return linkedCommitReplication;
  }

  /** The number of the link is in the RIDs the transactions replicate, see {@link PeerCapabilities#DATABASE_LINKS}. */
  @Override
  public void checkDatabaseLinksCanBeCreated() {
    if (!isLeader())
      throw schemaChangesNeedTheLeader();
    refuseWhilePeersMiss(PeerCapabilities.DATABASE_LINKS, "Refusing to create a link in database '" + getName() + "'",
        "so they would misread the records that use it (issue #15819). Nothing was created.", "to create it");
  }

  /**
   * The WAL record of a commit as an array nobody writes any more. The record is built in a buffer of its exact size, whose array is
   * handed over as it is; one that does not fill its array is copied.
   */
  static byte[] walBytes(final TransactionContext.TransactionPhase1 phase1) {
    return phase1.result.getNotReusable().getContent();
  }

  /**
   * Whether the transaction this thread would commit is the empty one that closes a write this node forwarded to the leader (issue
   * #12889): the leader answered it ({@link TransactionContext#getWritesCommittedByAnotherNode()}, set on every transaction of the
   * thread by {@link #forwardCommandToLeaderViaRaft}) and the transaction has changed nothing
   * ({@link TransactionContext#hasChangedNothing()}), so its commit is a read-only one that publishes and replicates nothing.
   * <p>
   * Both parts matter. An empty transaction that forwarded nothing is a client transaction that began before the replacement, and the
   * gates keep refusing it. One that forwarded a write and wrote on its own account as well has pages computed against the copy being
   * discarded, or an entry the closed state machine cannot apply, and is refused too.
   * <p>
   * The count lives as long as the thread's transaction context, which an HTTP request drops at its end; on a thread that keeps its
   * context (a wire-protocol connection) it also covers a later empty transaction, which has nothing to compute against the discarded
   * copy either.
   */
  private boolean commitsOnlyAWriteForwardedToTheLeader() {
    final DatabaseContext.DatabaseContextTL context = DatabaseContext.INSTANCE.getContextIfExists(proxied.getDatabasePath());
    final TransactionContext tx = context != null ? context.getLastTransaction() : null;
    return tx != null && tx.isActive() && tx.getWritesCommittedByAnotherNode() > 0 && tx.hasChangedNothing();
  }

  /**
   * {@link #commitPastRecordingSessionGate} of a leader commit counted at the gate (issue #12098), which runs the callbacks its
   * transaction owes only once it has left the gate and every lock of its commit (issue #12251).
   * <p>
   * A callback is work of its own, the refresh of a continuous aggregate or of a materialized view, with a transaction and a commit
   * of its own, and that commit waits at the gate for any schema session in progress. The session of another client waits for the
   * commits counted at the gate and then for the database write lock, and the commit running the callback was counted and held the
   * read lock (a read-only commit concludes under it, a commit that writes takes it again to complete): the session waited for the
   * very commit that waited for it, until the quorum timeout, and so did every client behind them. Every TIMESERIES insert into a
   * type with a continuous aggregate ends this way, since its samples commit in a transaction of their own and the statement's
   * transaction owes the aggregate a refresh.
   * <p>
   * The transaction defers its callbacks for the length of the commit, whichever arm concludes it (see
   * {@link TransactionContext#deferCallbacks()}), and they run here, in the order they would have run where the transaction
   * concluded. Its context stays on the stack until they have run and is popped once after them, as off HA: a nested commit popped
   * first leaves the enclosing transaction on top, and the {@code database.transaction()} of a callback joins it (see
   * {@link #popEndedTransaction}).
   */
  private void commitCountedAtTheRecordingSessionGate(final boolean leader) {
    final DatabaseContext.DatabaseContextTL context = DatabaseContext.INSTANCE.getContextIfExists(proxied.getDatabasePath());
    final TransactionContext committing = context != null ? context.getLastTransaction() : null;
    // none active: the arms below refuse the commit, as they always did
    final boolean deferring = committing != null && committing.isActive();
    if (deferring)
      committing.deferCallbacks();
    try {
      passRecordingSessionGate();
      try {
        commitPastRecordingSessionGate(leader);
      } finally {
        leaveRecordingSessionGate();
      }
    } catch (final Throwable failure) {
      // what the transaction owed is owed whatever happened to the commit afterwards, but never at the price of the failure
      if (deferring)
        try {
          runDeferredCallbacks(context, committing);
        } catch (final Throwable fromCallbacks) {
          failure.addSuppressed(fromCallbacks);
        }
      throw failure;
    }
    if (deferring)
      runDeferredCallbacks(context, committing);
  }

  /**
   * Runs what the commit of {@code committing} deferred (see {@link TransactionContext#takeDeferredCallbacks()}), and then pops the
   * context of the transaction if the commit ended it and no arm of the commit popped it already.
   */
  private static void runDeferredCallbacks(final DatabaseContext.DatabaseContextTL context, final TransactionContext committing) {
    // read before the callbacks run: their transactions begin on this very context
    final boolean ended = !committing.isActive();
    try {
      runOwedCallbacks(committing);
    } finally {
      if (ended && context.getLastTransaction() == committing)
        context.popIfNotLastTransaction();
    }
  }

  /**
   * Pops the context of a transaction the commit ended, but leaves it to {@link #runDeferredCallbacks} while the commit defers the
   * callbacks that transaction owes (issue #12251): they run with it still on top of the stack, as they do off HA.
   */
  private static void popEndedTransaction(final DatabaseContext.DatabaseContextTL context, final TransactionContext tx) {
    if (tx.isActive() || !tx.isDeferringCallbacks())
      context.popIfNotLastTransaction();
  }

  /** The two arms of {@link #commit()} past its recording-session gate: the schema-commit thread's and the replicated one. */
  private void commitPastRecordingSessionGate(final boolean leader) {
    // When commit() is called from inside a recordFileChanges() DDL callback on the leader,
    // the files being created do not yet exist on replicas. Sending a TX_ENTRY now would
    // fail on replicas because the target files are missing. Instead, buffer the WAL data
    // here and embed it in the SCHEMA_ENTRY that recordFileChanges() sends after the callback.
    // NOTE: we check the thread-local flag (not the shared getRecordedChanges() != null) so that
    // concurrent user transactions on OTHER threads are never affected by an active recording
    // session (e.g. compaction) and continue to replicate normally via TX_ENTRY.
    if (leader && Boolean.TRUE.equals(isSchemaCommitThread.get())) {
      proxied.executeInReadLock(() -> {
        proxied.checkTransactionIsActive(false);
        final DatabaseContext.DatabaseContextTL current = DatabaseContext.INSTANCE.getContext(proxied.getDatabasePath());
        final TransactionContext tx = current.getLastTransaction();
        try {
          requireReplicationBuffer(tx);
          // Issue #11921: this commit publishes its pages here before the session's entry carries them, so its check and its
          // publication run as one step for the leader's validation of other nodes' entries, see publishOutsideTheLog
          final FullTextCorpusDeltas[] corpusDeltasRead = new FullTextCorpusDeltas[1];
          final TransactionContext.TransactionPhase1 phase1 = publishOutsideTheLog(() -> {
            final TransactionContext.TransactionPhase1 checked = tx.commit1stPhase(true);
            if (checked != null) {
              // Read before the commit concludes: the accumulator is released with the transaction
              corpusDeltasRead[0] = FullTextCorpusDeltas.peek(tx);
              tx.commit2ndPhase(checked);
            }
            return checked;
          });
          if (phase1 != null) {
            final FullTextCorpusDeltas corpusDeltas = corpusDeltasRead[0];
            // This WAL ships inside the SCHEMA_ENTRY, which carries no corpus deltas (a TX_ENTRY would): a follower would keep
            // the token-length total of a document this transaction rewrote, and a document count cannot tell. The entry does
            // carry the schema, and with it the leader's counters, which hold the deltas now: a newer epoch makes a follower
            // adopt them (see FullTextIndexMetadata.adoptPersistedCounters). The session serializes the schema after this
            if (corpusDeltas != null)
              corpusDeltas.advanceEpochs();
            final byte[] wal = walBytes(phase1);
            schemaWalBuffer.get().add(wal);
            schemaBucketDeltaBuffer.get().add(new HashMap<>(tx.getBucketRecordDelta()));
            final SchemaInstalmentState state = schemaInstalments.get();
            if (state != null)
              state.bufferedBytes += wal.length;
          } else
            // Nothing to write, but still a commit: the same end commit() gives it off HA (issue #8784)
            tx.concludeCommitWithoutPublishing();
          // THIS ARM RUNS ONLY ON THE THREAD OF AN OPEN recordFileChanges FRAME, WHICH WRITES THE FILE ON ITS WAY OUT (#8635)
          saveSchemaAtTransactionEnd();
        } catch (final ArcadeDBException e) {
          // Issue #8149: the same answer as the ordinary arm below. Without it a refused DDL commit left its
          // transaction ACTIVE - the pop in the finally removes nothing from a single-level stack - with the read
          // lock released on the way out and nothing guaranteeing the caller rolls it back.
          rollbackRefusedCommit(tx, e);
          throw e;
        } catch (final Exception e) {
          // Not necessarily phase 1: this try also covers phase 2 and the schema save that follows it, and a failure
          // there finds the transaction already concluded - the helper then rolls nothing back.
          final TransactionException refusal = new TransactionException("Error on commit of schema transaction", e);
          rollbackRefusedCommit(tx, refusal);
          throw refusal;
        } finally {
          current.popIfNotLastTransaction();
        }
        return null;
      });
      // Ships OUTSIDE the read lock: the instalment is a Raft round trip, and it needs none of what the block
      // above holds. The enclosing recordFileChanges callback still owns the database WRITE lock throughout - it
      // has for the whole build already - so this adds round trips to a window that is fully exclusive anyway,
      // and it is what keeps the buffer bounded rather than growing with the whole rebuilt index (issue #6136).
      flushSchemaWalBufferIfFull();
      return;
    }

    // Issue #9411: a closed local state machine applies nothing, so an entry committed now could neither be published by
    // it nor by this thread without racing the replacement a restart builds (#8785): the commit would block for the
    // whole quorum timeout and be released unpublished. Refuse it before anything is prepared, retryably. The empty transaction that
    // closes a write this node forwarded to the leader publishes no entry, so it is not refused (see commit()).
    try {
      refuseCommitWhileStateMachineIsClosed();
    } catch (final NeedRetryException e) {
      if (!commitsOnlyAWriteForwardedToTheLeader()) {
        if (proxied.isTransactionActive())
          proxied.rollback();
        throw e;
      }
    }

    final ReplicationPayload payload = prepareReplication(leader);

    // Read-only transaction: nothing more to do.
    if (payload == null)
      return;

    // The state machine publishes this node's own entry at its position in the Raft log (issue #6965): the prepared
    // transaction is registered with it right before the entry is dispatched, and this thread finishes the commit once
    // the entry is acknowledged. Only the leader has a state machine that applies its own entries this way.
    try {
      replicateAndCommitLocally(payload, leader, leader ? stateMachineOrNull() : null);
    } finally {
      endPreparedCommit(payload);
    }
  }

  /** Ends what {@link #prepareReplication} registered: a schema change (issue #15660) and a restore (issue #10881) wait for it no more. */
  private void endPreparedCommit(final ReplicationPayload payload) {
    preparedCommits.remove(payload.tx());
    proxied.endCommitInFlight();
  }

  /**
   * Phase 1 of a replicated commit, under the read lock: captures the WAL bytes and the record deltas of the transaction of this thread.
   *
   * @return null for a read-only transaction, which is concluded here. Any other one is a commit in flight, to end with
   * {@link #endPreparedCommit}
   */
  private ReplicationPayload prepareReplication(final boolean leader) {
    return proxied.executeInReadLock(() -> {
      proxied.checkTransactionIsActive(false);

      final DatabaseContext.DatabaseContextTL current = DatabaseContext.INSTANCE.getContext(proxied.getDatabasePath());
      final TransactionContext tx = current.getLastTransaction();
      try {
        requireReplicationBuffer(tx);
        final TransactionContext.TransactionPhase1 phase1 = tx.commit1stPhase(leader);

        if (phase1 != null) {
          // The gates of commit() let the empty transaction that closes a forwarded write through, because it publishes nothing. A
          // before-commit callback runs in the phase above, after they were asked: if it wrote, this commit does publish an entry, and
          // the gates are asked again. Refused like any commit they refuse, before anything is registered or replicated
          if (tx.getWritesCommittedByAnotherNode() > 0) {
            refuseClientWhileDirectoryIsReplaced();
            refuseCommitWhileStateMachineIsClosed();
          }
          // Issue #15256: only a commit that publishes an entry, so a transaction that wrote nothing (every read a request runs
          // inside one) is served. Asked after the recording-session gate, which a failed session leaves only once it has
          // quarantined, so a commit that waited for it finds the quarantine
          refuseWriteWhileASchemaChangeIsUnpublished();
          final byte[] walData = walBytes(phase1);
          final Map<Integer, Integer> bucketDeltas = new HashMap<>(tx.getBucketRecordDelta());
          // Read before the commit concludes: the accumulator is released with the transaction
          final FullTextCorpusDeltas corpusDeltas = FullTextCorpusDeltas.peek(tx);
          final ReplicationPayload prepared = new ReplicationPayload(tx, phase1, walData, bucketDeltas,
              corpusDeltas != null ? corpusDeltas.snapshot() : Collections.emptyList());
          // Issue #15660: still under the lock, so a schema session that takes the write lock next sees this commit
          if (leader)
            preparedCommits.put(tx, new PreparedCommit());
          // Issue #10881: phase 1 checked the write refusal under this lock, and the rest of the commit - quorum, publication,
          // acknowledgement - runs after it is released. Registered here, still under the lock, so a restore that refuses
          // writes and then awaits the commits in flight waits for this one too, instead of swapping its target away after
          // the client has been told the commit succeeded. The last statement of the arm: nothing below can throw past it
          proxied.beginCommitInFlight();
          return prepared;
        }

        // Read-only transaction: nothing to replicate, but still a commit - its after-commit callbacks fire and it is
        // counted, as commit() does off HA (issue #8784). A RAM-only Redis transaction is exactly this shape. On the leader
        // the callbacks are not run here, under the read lock, but once the commit has left it (issue #12251, see
        // commitCountedAtTheRecordingSessionGate)
        tx.concludeCommitWithoutPublishing();
        // BEFORE THE POP ON PURPOSE: A FAILED SAVE AFTER IT WOULD POP AGAIN IN THE CATCH BELOW, TAKING THE ENCLOSING
        // TRANSACTION WITH IT. THE SAVE TELLS A NESTED TRANSACTION FROM ITS STACK DEPTH, WHICHEVER SIDE OF THE POP (#8635)
        if (leader)
          saveSchemaAtTransactionEnd();
        popEndedTransaction(current, tx);
        return null;
      } catch (final ArcadeDBException e) {
        rollbackRefusedCommit(tx, e);
        popEndedTransaction(current, tx);
        throw e;
      } catch (final Exception e) {
        final TransactionException refusal = new TransactionException("Error on commit distributed transaction (phase 1)", e);
        rollbackRefusedCommit(tx, refusal);
        popEndedTransaction(current, tx);
        throw refusal;
      }
    });
  }

  /**
   * Replication ships the WAL buffer phase 1 builds, and phase 1 builds none when the WAL is off, so a replicated
   * commit always writes it (issue #8291). One transaction only: {@code reset()} clears the override.
   */
  private static void requireReplicationBuffer(final TransactionContext tx) {
    if (!tx.isUseWAL())
      tx.setUseWALForThisTransaction(true);
  }

  /**
   * Rolls back a transaction whose commit was refused before it left this node - by phase 1, or by what the
   * schema-commit arm runs right after it - and leaves the context stack to the caller. Both arms of
   * {@link #commit()} end here, so what a refused commit leaves behind cannot drift between them again (issue #8149).
   * <p>
   * The transaction is rolled back directly rather than through {@link #rollback()}: that pops a nested transaction
   * as well, and the schema-commit arm pops in its own {@code finally}, so the two together would discard the
   * enclosing transaction too. The ordinary arm pops right after this call; before, it relied on {@link #rollback()}
   * to do it, which silently did nothing when phase 1 had already rolled the transaction back itself (a conflict, a
   * duplicate key), leaving an inactive nested transaction on top of the enclosing one.
   * <p>
   * A transaction that is no longer active is left alone: phase 1 rolled it back on its own, or phase 2 concluded
   * it - after a failure past the WAL append that conclusion is a deliberate reset without rollback (issue #5053),
   * and rolling back there would drop record state that recovery is going to replay. A failure of the rollback
   * itself is attached to the refusal rather than replacing it.
   */
  private void rollbackRefusedCommit(final TransactionContext tx, final Throwable refusal) {
    proxied.incrementStatsTxRollbacks();
    if (!tx.isActive())
      return;
    try {
      tx.rollback();
    } catch (final RuntimeException e) {
      refusal.addSuppressed(e);
    }
  }

  /**
   * Replicates the captured payload through Raft and finishes the commit locally.
   * <p>
   * On the leader the pages are NOT published by this thread: the transaction is registered with the state machine
   * before the entry is dispatched, and the Raft apply thread publishes the prepared pages when the entry reaches its
   * position in the log (issue #6965). That gives the leader the same page-write order as every follower. Before,
   * phase 2 ran here after the acknowledgement and raced the apply of the neighbouring entries on the same pages, so
   * a delta validated against a stale page version could be spliced over a committed one on every node. Once the
   * entry is acknowledged this thread only completes the bookkeeping ({@link TransactionContext#completeCommit()}).
   * <p>
   * The registration is a handshake (see {@link LocalCommit}): every failure exit withdraws it, and a withdrawal that
   * fails because the apply thread already claimed the transaction means the entry committed after all - the outcome
   * of the publication is then awaited and the commit completes, whatever the replication call reported.
   * <p>
   * Package-private for direct unit testing: which exit does what with the registration is the load-bearing part,
   * and driving every branch through {@link #commit()} would need the whole phase-1 capture stubbed out.
   */
  // @VisibleForTesting
  void replicateAndCommitLocally(final ReplicationPayload payload, final boolean leader, final ArcadeStateMachine stateMachine) {
    final LocalCommit local = leader && stateMachine != null ?
        new LocalCommit(getName(), localWalTxId(payload), payload.tx(), payload.phase1(), payload.walData()) :
        null;
    if (local != null && !stateMachine.registerLocalCommit(local)) {
      // The WAL transaction id is a per-database counter: a second registration under the same id is a bug, and
      // proceeding on a slot another commit owns would let the apply thread publish the wrong pages.
      rollback();
      throw new TransactionException("Transaction id " + local.walTxId() + " on database '" + getName()
          + "' is already being replicated; this indicates a WAL transaction id collision");
    }
    if (local != null) {
      final PreparedCommit prepared = preparedCommits.get(payload.tx());
      if (prepared != null)
        prepared.registered = local;
    }

    try {
      replicateAndConclude(payload, leader, stateMachine, local);
    } catch (final Error e) {
      concludeAfterError(payload, stateMachine, local, e);
      throw e;
    } finally {
      // Whatever exit was taken above, nothing may stay registered: a claim consumed it, a withdrawal removed it, and an
      // Error that skipped both is withdrawn here (a no-op on anything already claimed or withdrawn).
      if (local != null)
        stateMachine.withdrawLocalCommit(local);
    }
  }

  /**
   * Concludes a transaction whose replication an {@link Error} interrupted on the committing thread (issue #12347): an
   * {@link OutOfMemoryError} while it waited for the quorum, typically. Every arm of {@link #replicateAndConclude} catches
   * {@code Exception} only, so the Error left the transaction in its commit phase holding its file locks, and the caller's
   * cleanup (a Bolt session's {@code rollback()}) then rolled it back while the apply thread, which had claimed it, was
   * publishing the very same transaction: locks released before the pages were visible, a torn publication, a record delta
   * cleared under the fold.
   * <p>
   * Claimed, the entry is committed and its pages are the apply thread's: this thread waits for the publication and completes
   * the commit, as the other arms do once a withdrawal fails. Not claimed (withdrawn here, or a replica's commit), it is rolled
   * back like any failed replication, and should the entry commit regardless the state machine applies it from its WAL bytes.
   * A transaction already concluded is left alone. Nothing thrown here replaces the Error: it is attached to it.
   */
  private void concludeAfterError(final ReplicationPayload payload, final ArcadeStateMachine stateMachine, final LocalCommit local,
      final Error error) {
    try {
      if (payload.tx().getStatus() == TransactionContext.STATUS.INACTIVE)
        return;
      if (local != null && !local.isClaimed()) {
        // The withdrawal is the point: rolled back, the transaction must not be claimable by the apply thread any more. It fails
        // when the apply thread claimed it in between (the commit is then concluded below), or when an arm of
        // replicateAndConclude had already withdrawn it (and isClaimed() stays false)
        stateMachine.withdrawLocalCommit(local);
      }
      if (local != null && local.isClaimed())
        concludeLocalCommit(local, payload);
      else if (payload.tx().getStatus() == TransactionContext.STATUS.COMMIT_1ST_PHASE)
        rollback();
    } catch (final Throwable t) {
      error.addSuppressed(t);
    }
  }

  private void replicateAndConclude(final ReplicationPayload payload, final boolean leader, final ArcadeStateMachine stateMachine,
      final LocalCommit local) {
    // --- REPLICATION (no lock held): send WAL to Raft and wait for quorum ---
    long committedLogIndex = -1;
    try {
      final Consumer<String> preDispatchHook = TEST_PRE_DISPATCH_HOOK;
      if (preDispatchHook != null)
        preDispatchHook.accept(getName());

      final RaftHAServer raft = requireRaftServer();
      // Issue #9510: here rather than before phase 1 with the closed-state-machine refusal, so a read-only transaction -
      // what every HTTP query is wrapped in - still commits on a removed node: only a payload is ever submitted. Thrown
      // before the dispatch, it is the definite refusal the ArcadeDBException arm below rolls back.
      refuseWhileRemovedFromConfiguration("commit");
      final RaftTransactionBroker broker = RaftHAServer.requireTransactionBroker(raft);
      final long preparedAt = preparedAtIndexToState(raft, payload);
      committedLogIndex = broker.replicateTransaction(getName(), payload.walData(), payload.bucketDeltas(), preparedAt,
          corpusDeltasToState(raft, payload));
    } catch (final MajorityCommittedAllFailedException e) {
      // MAJORITY committed but the ALL-quorum watch failed: the entry is durable cluster-wide, so the local commit is
      // completed before the failure is reported, to prevent a permanent divergence of this node. The MAJORITY
      // acknowledgement follows an apply, but not necessarily THIS node's: a replica's, or a deposed leader's, apply
      // thread may still be behind the entry (issue #8781).
      HALog.log(this, HALog.BASIC,
          "ALL quorum watch failed after MAJORITY commit; completing the local commit to prevent leader divergence: db=%s",
          getName());
      concludeAfterMajorityCommit(local, leader, stateMachine, payload, e.getLogIndex());
      throw e;
    } catch (final ReplicationDispatchedTimeoutException e) {
      // INDETERMINATE outcome (issue #4790): the entry was dispatched to Ratis but the quorum wait timed out before we
      // learned its fate. If the apply thread has not claimed the transaction, withdraw it and roll back: should the
      // entry commit regardless, the apply thread applies it from its own WAL bytes, the way a follower does, so the
      // write is never lost on this node. If the apply thread DID claim it, the entry is committed and its pages are
      // being published right now: the outcome is known after all and the commit completes normally (#6848).
      if (local == null || stateMachine.withdrawLocalCommit(local)) {
        rollback();
        throw e;
      }
      LogManager.instance().log(this, Level.WARNING,
          "Replication of tx %d on database '%s' timed out after the entry had already been applied by the state "
              + "machine; completing the commit locally", local.walTxId(), getName());
      concludeLocalCommit(local, payload);
      return;
    } catch (final ArcadeDBException e) {
      // Replication failed outright - including the leader refusing the entry before appending it, because it was
      // validated against a page version the log had already moved past (a retryable ConcurrentModificationException,
      // issue #6965). The entry never reached the log, unless the apply thread proves otherwise by holding a claim.
      if (local == null || stateMachine.withdrawLocalCommit(local)) {
        rollback();
        if (e instanceof ReplicatedSchemaConflictException schemaConflict)
          // Prepared under a schema the cluster has moved past: the retry is prepared under the same one, and refused again,
          // until the schema change has been applied here.
          awaitSchemaChange(schemaConflict);
        else if (e instanceof ReplicatedPageConflictException conflict)
          // The page this node validated against is behind the log: the retry only stands a chance once the entry
          // that moved it on is applied here. On a replica the apply trails the leader by a couple of entries and a
          // retry that does not wait is refused every time; on the leader the entry that took the page over is still
          // in flight for a few milliseconds. Either way, waiting is cheaper than a refused round trip.
          awaitPageVersion(conflict);
        throw e;
      }
      concludeLocalCommit(local, payload);
      return;
    } catch (final Exception e) {
      if (local == null || stateMachine.withdrawLocalCommit(local)) {
        rollback();
        throw new TransactionException("Error on commit distributed transaction (replication)", e);
      }
      concludeLocalCommit(local, payload);
      return;
    }

    // Test-only fault injection: simulate a leader crash between the acknowledgement and the completion of the commit
    final Consumer<String> postReplicationHook = TEST_POST_REPLICATION_HOOK;
    if (postReplicationHook != null)
      postReplicationHook.accept(getName());

    concludeCommittedEntry(local, leader, stateMachine, payload, committedLogIndex, false);
  }

  /**
   * Finishes a transaction whose entry the cluster committed, on the acknowledged path and on the MAJORITY-committed
   * path whose ALL-quorum watch failed (issue #9411 shares the sequence between the two).
   * <p>
   * On the leader, Ratis acknowledges an entry only after the state machine applied it, so normally the apply thread
   * has claimed the transaction and published its pages. A registration still unclaimed means this node's apply thread
   * did not publish it: either it is behind (a leader deposed mid-commit, #8781: it applies the entry from its WAL bytes
   * once the registration is withdrawn) or it is gone - a Raft server torn down between dispatch and acknowledgement -
   * and waiting for a claim would hang the caller for good. Withdraw it, then leave the pages to the state machine that
   * will apply the entry (this one, or the replacement of an in-place restart, #8785), or publish on this thread during
   * a shutdown, the way every leader commit did before issue #6965. A withdrawal that fails is the normal case (the
   * claim happened) and the outcome is awaited. A replica always waits for its own apply and releases (#5503).
   *
   * @param fallBackToCommitIndex whether a missing log index is replaced by this node's commit index for the wait: the
   *                              MAJORITY path's exception can lose the index, the acknowledged path's reply cannot
   */
  private void concludeCommittedEntry(final LocalCommit local, final boolean leader, final ArcadeStateMachine stateMachine,
      final ReplicationPayload payload, final long committedLogIndex, final boolean fallBackToCommitIndex) {
    // The cluster acknowledged the write at this index: the response's bookmark covers it even when the local apply below
    // fails or outlasts its wait (issue #11742)
    if (committedLogIndex > 0)
      recordRequestWrite(committedLogIndex);
    if (local != null && !stateMachine.withdrawLocalCommit(local)) {
      concludeLocalCommit(local, payload);
      return;
    }
    // Issue #8781: "acknowledged" does not prove this node's apply thread is gone. A leader deposed mid-commit has its
    // entry re-sent to the new leader and acknowledged after THAT leader's apply, while this node's apply thread is
    // alive and entries behind: with the registration withdrawn it applies the entry from its WAL bytes, and a second
    // publication here would fold the record delta into the bucket counters twice. While a state machine will apply
    // the entry - this one, or the replacement an in-place Ratis restart builds (#8785), or this one still draining the
    // log during a shutdown (#15487) - this thread never publishes, however long the apply takes: it waits like a replica
    // does, then releases.
    if (!leader || (local != null && stateMachineWillApply())) {
      awaitLocalApplyAndRelease(payload,
          fallBackToCommitIndex ? committedLogIndexOrCommitIndex(committedLogIndex) : committedLogIndex);
      return;
    }
    if (local != null)
      LogManager.instance().log(this, Level.WARNING,
          "Entry of tx %d on database '%s' was committed during a shutdown; publishing its pages on the committing "
              + "thread", local.walTxId(), getName());

    // No state machine wired (the Raft server is still starting), or a shutdown has already closed it (#15487: not merely
    // been requested, the apply thread runs until Ratis closes it): nobody publishes the pages at the log position, so
    // this thread does.
    commitLocallyWithoutStateMachine(payload);
  }

  /**
   * Waits for the state machine to apply the entry this transaction was replicated at, then releases the transaction
   * without publishing anything: the replica's commit tail (#5503), and since issue #8781 also the tail of a leader
   * whose unclaimed entry a live state machine applies from its WAL bytes.
   */
  // @VisibleForTesting
  void awaitLocalApplyAndRelease(final ReplicationPayload payload, final long committedLogIndex) {
    // #5503: this thread never runs phase 2 - the state machine writes the pages asynchronously, on a replica and on a
    // leader whose entry it applies from the WAL bytes - so the local page cache still holds the pre-commit version of
    // every page this transaction touched.
    // Concluding the transaction below releases the commit locks taken in phase 1, and the next transaction to take them
    // would read that stale version, pass its own version check and ship a delta stamped with the same
    // next version, which the state machine then splices onto this one. Wait for THIS entry's index:
    // the replica's own commit index still trails the leader here, so waiting for it would not cover
    // the entry just written.
    //
    // The field is read directly instead of through requireRaftServer(): the cluster has already
    // committed this transaction, so a server that disappeared under a concurrent shutdown must not
    // turn into a NeedRetryException telling the caller to retry a write that is durably committed.
    final RaftHAServer raft = raftHAServer;
    if (raft != null && committedLogIndex > 0) {
      raft.waitForAppliedIndex(getName(), committedLogIndex);

      // The wait degrades to best-effort on timeout, and releasing the locks below with the pages still
      // behind is exactly the pre-#5503 condition. waitForAppliedIndex does log, but as a READ_YOUR_WRITES
      // consistency warning, which reads like a stale-read risk rather than a page-corruption one - so say
      // plainly here what is being risked and what to look at.
      // getLastAppliedIndex() reports -1 ("unknown") while an in-place restart re-initializes the Ratis
      // division (#5271). That is not a race with another committer, so do not raise the alarm for it -
      // the wait above will simply have run its full deadline, which is inherent to the restart window. Since
      // #8785 that includes a leader commit acknowledged across the restart: it is left to the replacement state
      // machine instead of being published here, and so stalls here for the restart.
      //
      // Issue #9411: the state machine is read BEFORE the applied index. A restart completing between the two reads then
      // shows up as a closed machine and an applied index that has caught up, which is no warning at all; read the
      // other way round, the old division's stale index and the new machine read as the #5503 alarm. A closed machine
      // with the entry still unapplied is the restart window, whatever the old division reports (-1 or a stale index).
      final ArcadeStateMachine current = raft.getStateMachine();
      final long applied = raft.getLastAppliedIndex();
      if (applied < committedLogIndex) {
        if (current != null && current.isClosed())
          // #8785: still no replacement for a closed state machine after the whole wait. The transaction is released
          // unpublished; the entry is applied by the replacement once there is one, or by the log replay on restart.
          logUnpublishedRelease(committedLogIndex);
        else if (applied >= 0)
          LogManager.instance().log(this, Level.WARNING,
              "Commit on database '%s' is releasing its commit locks before entry %d was applied locally "
                  + "(applied=%d). Concurrent transactions on these files can now validate against stale page "
                  + "versions - the condition behind issue #5503. Investigate the state machine apply lag.",
              getName(), committedLogIndex, applied);
      }
    }
    // Issue #8784: committed cluster-wide, so it ends as a commit - records clean, counted, after-commit callbacks fired
    // on this, the originating node - however the pages reach the page cache. A bare reset() dropped all three. Here,
    // AFTER the wait above, so a callback that reads what was committed (a materialized-view refresh) finds it applied.
    // Only a timed-out wait, warned about above, lets one run before the local apply.
    payload.tx().concludeCommitWithoutPublishing();
    popCommittingTransaction();
  }

  /**
   * Pops the committing thread's transaction at the end of a commit tail that ran after the entry left this node (issue
   * #9548). A close of the database on another thread - the engine's JVM shutdown hook, say - removes the context of
   * EVERY thread ({@code DatabaseContext.removeAllContexts}), this one's included, while it is waiting for the quorum or
   * for the publication. Requiring the context here then replaced the outcome the caller is owed (committed, or committed
   * cluster-wide but not applied here) with "Transaction context not found on current thread". With no context left
   * there is nothing to pop: the close has already discarded it. A commit that defers the callbacks of its transaction pops it after
   * them (issue #12251, see {@link #popEndedTransaction}).
   */
  private void popCommittingTransaction() {
    final DatabaseContext.DatabaseContextTL current = DatabaseContext.INSTANCE.getContextIfExists(proxied.getDatabasePath());
    if (current == null)
      return;
    // an empty stack has nothing to pop
    final TransactionContext committing = current.getLastTransaction();
    if (committing != null)
      popEndedTransaction(current, committing);
  }

  /**
   * Warns that a committed entry is released unpublished because the local state machine is closed (#8785), at most
   * once per {@link #UNPUBLISHED_RELEASE_LOG_THROTTLE_NS} per database (issue #9411): during a prolonged in-place restart
   * every commit in flight reaches here, and one line per commit buries the line that says why. The line that is logged
   * carries how many releases it stands for.
   */
  private void logUnpublishedRelease(final long committedLogIndex) {
    unpublishedReleasesSinceLog.incrementAndGet();
    // Monotonic: a wall-clock jump must neither silence the warning nor let it through early.
    final long now = System.nanoTime();
    final long last = lastUnpublishedReleaseLog.get();
    if (last != Long.MIN_VALUE && now - last < UNPUBLISHED_RELEASE_LOG_THROTTLE_NS)
      return;
    // One winner per window when several committers reach the end of their wait together.
    if (!lastUnpublishedReleaseLog.compareAndSet(last, now))
      return;
    final long releases = unpublishedReleasesSinceLog.getAndSet(0);
    LogManager.instance().log(this, Level.WARNING,
        "Commit on database '%s' is releasing entry %d unpublished: the local state machine is closed and none has "
            + "replaced it yet (%d commit(s) released this way since the last report, this one included). The entries are applied by its "
            + "replacement or by the log replay on restart; check why the Raft server did not restart in place.",
        getName(), committedLogIndex, releases);
  }

  /**
   * The entry's index, or when the exception lost it this node's current Raft commit index. That fallback is a weak bound:
   * on a replica the commit index may still trail the entry, so the wait may not cover it. It covers at least every entry
   * this node already knows committed, which beats releasing the commit locks at once (#5503). Every leader-side message
   * carries the index, so this is reached only for a garbled or foreign one.
   */
  private long committedLogIndexOrCommitIndex(final long committedLogIndex) {
    if (committedLogIndex > 0)
      return committedLogIndex;
    final RaftHAServer raft = raftHAServer;
    final long commitIndex = raft != null ? raft.getCommitIndex() : -1L;
    if (commitIndex > 0)
      LogManager.instance().log(this, Level.WARNING,
          "MAJORITY-committed transaction on database '%s' carries no log index; waiting for the local commit index %d instead",
          getName(), commitIndex);
    else
      LogManager.instance().log(this, Level.WARNING,
          "MAJORITY-committed transaction on database '%s' carries no log index and the local commit index is unknown; "
              + "releasing its commit locks without waiting for the local apply", getName());
    return commitIndex;
  }

  /**
   * Whether a state machine on this node will apply the entries the one the commit registered with did not: that one
   * while it lives, or the replacement an in-place Ratis restart builds. Only when none will can the committing thread
   * publish an acknowledged entry without racing an apply of it, which folds its record delta twice (#8781, #8785).
   * <p>
   * A replaced or closed state machine is not enough (#8785): the replacement replays the log from the snapshot marker,
   * which cannot be past an entry the old machine never applied, possibly while this thread is still in phase 2. A
   * machine closed without a shutdown is the restart window before {@code RaftHAServer.restartRatis} reassigns the field,
   * which it never clears. The caller's waits read the current division, so they track the replacement, and are bounded
   * by the quorum timeout. Only a requested shutdown whose state machine is closed, after which no apply runs in this
   * process, leaves the entry to the committing thread.
   * <p>
   * Issue #9411: a closed machine is also what a division closed for good leaves behind - a dead division nobody
   * restarts (health monitor off or giving up short of a shutdown), or one removed from the server by a Ratis group
   * removal. This still answers true there: publishing on this thread is safe only if no replacement ever appears in
   * this process, which nothing here can prove. What keeps that state from stalling every commit is
   * {@link #refuseCommitWhileStateMachineIsClosed()}, which refuses a new commit before it is prepared, so only the
   * commits already in flight when the division closed get here, each paying one quorum timeout.
   * <p>
   * Issue #15487: a requested shutdown is not yet a stopped apply. {@code RaftHAServer.prepareForShutdown()} raises the
   * flag first, then hands the leadership off while Raft keeps running, and the Ratis server is closed only once the
   * other plugins have stopped: until then the apply thread goes on applying, and Ratis drains every committed entry
   * before it closes the state machine. The hand-off is exactly the leader change that leaves an acknowledged entry
   * unclaimed (#8781), so publishing it here while the apply thread applies it from its WAL bytes folded its record
   * delta twice when the two interleaved (the apply read the page version before this thread published, and wrote it
   * after this thread validated it): a counter one record too high on identical pages, which the clean close then
   * persists. During a shutdown this thread therefore publishes only once the state machine is CLOSED, which
   * Ratis does on the apply thread itself after its last apply, or when none is wired at all.
   */
  private boolean stateMachineWillApply() {
    final RaftHAServer raft = raftHAServer;
    if (raft == null)
      return false;
    final ArcadeStateMachine stateMachine = raft.getStateMachine();
    if (stateMachine == null)
      return false;
    return !raft.isShutdownRequested() || !stateMachine.isClosed();
  }

  /**
   * Refuses a commit, retryably, while this node's state machine is closed and no shutdown was requested (issue #9411).
   * <p>
   * Ratis does not change a division's role when it closes, so a leader whose division closed - its apply thread died,
   * or a group removal tore it down - keeps answering {@link RaftHAServer#isLeader()} with true. Its commits were
   * prepared as leader commits and dispatched through the client, which reaches the leader the other peers have elected
   * meanwhile; the acknowledged entry then had no local machine to apply it, so the commit waited for the replacement
   * of a restart for the whole quorum timeout and was released unpublished - every commit, for as long as the division
   * stayed closed. A replica's commit blocked the same way waiting for its own apply. Refused here, the caller retries
   * on this node once an in-place restart has wired a live machine, or on another server.
   * <p>
   * During a requested shutdown the commit is left to the paths that already handle it ({@link #stateMachineWillApply()}).
   */
  private void refuseCommitWhileStateMachineIsClosed() {
    final RaftHAServer raft = raftHAServer;
    if (raft == null || raft.isShutdownRequested())
      return;
    final ArcadeStateMachine stateMachine = raft.getStateMachine();
    if (stateMachine != null && stateMachine.isClosed())
      throw new NeedRetryException("Database '" + getName() + "' cannot commit on this server: its Raft state machine is "
          + "closed and has not been restarted yet, so a committed entry could not be applied here. Retry shortly, or send "
          + "the request to another server of the cluster");
  }

  /**
   * Refuses an operation that submits an entry, retryably, while this node is no longer a member of the Raft
   * configuration (issue #9510).
   * <p>
   * A removed node's division stays open, so {@link #refuseCommitWhileStateMachineIsClosed()} lets it through, and it
   * is not the leader any more, so a commit takes the replica path. Its Raft client still reaches the cluster's leader,
   * which accepts a request from a non-member: the entry committed cluster-wide, then this node waited the whole quorum
   * timeout for a local apply its division never receives, and released the transaction unapplied. A drop went further:
   * it dropped the database on every member and then failed here. Refused before the entry is submitted, the caller
   * retries on a member of the cluster, or here once the node has been added back.
   */
  private void refuseWhileRemovedFromConfiguration(final String operation) {
    final RaftHAServer raft = raftHAServer;
    if (raft != null && raft.isRemovedFromConfiguration())
      throw new NeedRetryException("Database '" + getName() + "' cannot " + operation + " on this server: it is not a "
          + "member of the Raft cluster's configuration any more (it left or was removed), so it receives no entries and "
          + "could not apply this one. Send the request to a server of the cluster, or add this server back to it");
  }

  /**
   * Refuses, retryably, to send a command to the leader while this node cannot name a user of the cluster: it left or was removed, or
   * was added back and has not received the user list since. The leader runs the command as the user this node names.
   */
  private void refuseForwardOutsideTheCluster(final RaftHAServer raft) {
    final String refusal = raft.getForwardRefusal();
    if (refusal != null)
      throw new NeedRetryException("Database '" + getName() + "' cannot forward a command to the leader: " + refusal);
  }

  /** Upper bound on the wait for a refused page to catch up locally: a committed entry is a heartbeat away, not more. */
  private static final long CONFLICT_CATCH_UP_TIMEOUT_MS = 2_000L;

  /** With the default 10 s quorum timeout, one warning per minute per stalled committer after the first. */
  private static final int PUBLICATION_WAIT_WARN_EVERY_CYCLES = 6;

  /**
   * The index to state on the entry (issue #8686): the position the transaction began at, or {@code -1} to state none when
   * there is none to state or a peer could not read the section. Every peer is asked, this node's own build being covered
   * by the same answer, because an older build halts on the trailing bytes of a section it does not know.
   */
  private long preparedAtIndexToState(final RaftHAServer raft, final ReplicationPayload payload) {
    final long preparedAt = payload.tx().getReplicationBasePosition();
    if (preparedAt < 0)
      return -1L;
    if (!raft.canStateTxPreparedAt()) {
      // Silent protection loss is the failure this check exists against, so it is said out loud, but not once per commit.
      final long now = System.currentTimeMillis();
      if (now - lastTxPreparedAtWithheldLog > TX_PREPARED_AT_WITHHELD_LOG_THROTTLE_MS) {
        lastTxPreparedAtWithheldLog = now;
        LogManager.instance().log(this, Level.WARNING,
            "Database '%s': transactions do not state the index they were prepared at, so a replica transaction prepared before a "
                + "schema change is NOT refused. Some peer does not advertise '%s': %s",
            getName(), PeerCapabilities.TX_PREPARED_AT_INDEX, raft.explainMissingCapability(PeerCapabilities.TX_PREPARED_AT_INDEX));
      }
      return -1L;
    }
    return preparedAt;
  }

  /**
   * What the transaction did to the BM25 corpus counters, to be carried by its entry (issue #10018): nothing while a peer cannot
   * read the section, because an older build halts on trailing bytes it does not know. Withholding costs the nodes that miss the
   * deltas one repair by their own drift check, which is the behavior before the section existed.
   */
  private List<FullTextCorpusDeltas.CorpusDelta> corpusDeltasToState(final RaftHAServer raft, final ReplicationPayload payload) {
    if (payload.corpusDeltas().isEmpty())
      return Collections.emptyList();
    if (!raft.canStateFullTextCorpusDeltas()) {
      // The followers will not count these transactions, which is silent drift between nodes: said out loud, but not once per commit
      final long now = System.currentTimeMillis();
      if (now - lastCorpusDeltasWithheldLog > CORPUS_DELTAS_WITHHELD_LOG_THROTTLE_MS) {
        lastCorpusDeltasWithheldLog = now;
        LogManager.instance().log(this, Level.WARNING,
            "Database '%s': transactions do not carry their effect on the BM25 corpus counters, so the other nodes do not count "
                + "them. Some peer does not advertise '%s': %s. Once every peer does, run "
                + "REBUILD INDEX <name> WITH statsOnly = true on the leader to bring the counters of every node back in line",
            getName(), PeerCapabilities.TX_FULLTEXT_CORPUS_DELTAS, raft.explainMissingCapability(PeerCapabilities.TX_FULLTEXT_CORPUS_DELTAS));
      }
      return Collections.emptyList();
    }
    return payload.corpusDeltas();
  }

  /** Waits for the schema change the leader refused a transaction over to be applied locally, so the retry sees it. */
  private void awaitSchemaChange(final ReplicatedSchemaConflictException conflict) {
    final RaftHAServer raft = raftHAServer;
    if (raft == null || conflict.getSchemaIndex() < 0)
      return;
    try {
      if (!raft.awaitApplied(() -> raft.getTrustedAppliedIndex(getName()) >= conflict.getSchemaIndex(),
          Math.min(raft.getQuorumTimeout(), CONFLICT_CATCH_UP_TIMEOUT_MS)))
        HALog.log(this, HALog.BASIC,
            "Timed out waiting to apply the schema change at index %d on database '%s'; the retry may be refused again",
            conflict.getSchemaIndex(), getName());
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }

  /** Best effort: waits for the page the leader refused this replica on to reach, locally, the version the cluster is at. */
  private void awaitPageVersion(final ReplicatedPageConflictException conflict) {
    final RaftHAServer raft = raftHAServer;
    if (raft == null || conflict.getClusterVersion() < 0)
      return;
    try {
      final FileManager fileManager = proxied.getFileManager();
      if (!fileManager.existsFile(conflict.getFileId()))
        return;
      final int pageSize = ((PaginatedComponentFile) fileManager.getFile(conflict.getFileId())).getPageSize();
      final PageId pageId = new PageId(proxied, conflict.getFileId(), conflict.getPageNumber());
      final PageManager pageManager = proxied.getPageManager();
      raft.awaitApplied(() -> {
        try {
          return pageManager.getMostRecentVersionOfPage(pageId, pageSize) >= conflict.getClusterVersion();
        } catch (final IOException e) {
          return true;
        }
      }, Math.min(raft.getQuorumTimeout(), CONFLICT_CATCH_UP_TIMEOUT_MS));
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
    } catch (final Exception ignored) {
      // The refusal is what the caller needs to see; a failed catch-up only costs it another round trip.
    }
  }

  /**
   * Finishes a commit whose entry the apply thread claimed: waits for the publication of its pages and completes the
   * transaction, or surfaces the failure the way issue #5064 requires - committed cluster-wide, do not retry.
   */
  private void concludeLocalCommit(final LocalCommit local, final ReplicationPayload payload) {
    final LocalCommit.Outcome outcome = awaitPublication(local);

    proxied.executeInReadLock(() -> {
      try {
        // #5064: from here the transaction is durably committed CLUSTER-WIDE - a local failure below releases resources
        // without rolling back user-held record identities (a retry would insert duplicates of records the cluster
        // already committed).
        payload.tx().setRemotelyCommitted(true);

        if (outcome == LocalCommit.Outcome.PUBLISHED) {
          try {
            payload.tx().completeCommit();
            saveSchemaAtTransactionEnd();
            return null;
          } catch (final Exception e) {
            // The pages are published: only the bookkeeping after them failed (completeCommit fenced and reset the
            // transaction when it was its own step that failed).
            LogManager.instance().log(this, Level.SEVERE, phase2CommitFailureMessage(e), getName(), payload.tx(), e.getMessage());
            recoverLeadershipAfterPhase2Failure(payload.tx().toString());
            throw new TransactionCommittedRemotelyException(
                "Transaction " + payload.tx() + " is committed cluster-wide and its pages are published, but completing it "
                    + "locally failed. Do NOT retry: reload the records and continue", e);
          }
        }

        final Throwable failure = local.failure();
        // Same failure regime commit2ndPhase applies inline: fence past the WAL append, release without touching the
        // record identities the cluster committed.
        payload.tx().concludeFailedPhase2(failure);
        throw committedRemotelyButNotApplied(payload, failure, local.reconciled());
      } finally {
        popCommittingTransaction();
      }
    });
  }

  /**
   * Waits for the apply thread to conclude the publication of a claimed transaction. The wait is not given up on: the
   * transaction's pages and file locks belong to the apply thread until it concludes, and releasing them under it
   * would let the next committer on those files validate against a publication still in flight. The publication is a
   * validation, a WAL append and a page-cache put, so a wait past the quorum timeout is worth a warning, not an abort.
   */
  private LocalCommit.Outcome awaitPublication(final LocalCommit local) {
    final RaftHAServer raft = raftHAServer;
    final long timeout = Math.max(1_000L, raft != null ? raft.getQuorumTimeout() :
        server != null ? server.getConfiguration().getValueAsLong(GlobalConfiguration.HA_QUORUM_TIMEOUT) : 10_000L);
    boolean interrupted = false;
    try {
      for (int cycles = 0; ; cycles++) {
        try {
          final LocalCommit.Outcome outcome = local.awaitOutcome(timeout);
          if (outcome != LocalCommit.Outcome.PENDING)
            return outcome;
          // A stalled apply thread holds every committing thread of the node here: the first timeout is worth a line
          // from each of them, the following ones one line per minute or so, not one per thread per timeout.
          if (cycles == 0 || cycles % PUBLICATION_WAIT_WARN_EVERY_CYCLES == 0)
            LogManager.instance().log(this, Level.WARNING,
                "Still waiting for the state machine to publish the pages of tx %d on database '%s' (registered %d ms ago)",
                local.walTxId(), getName(), System.currentTimeMillis() - local.registeredAtMs());
        } catch (final InterruptedException e) {
          interrupted = true;
        }
      }
    } finally {
      if (interrupted)
        Thread.currentThread().interrupt();
    }
  }

  /**
   * Completes the local commit after a MAJORITY commit whose ALL-quorum watch failed. The caller reports the watch
   * failure itself, so a local failure here is logged and recovered from (reconcile, step down) rather than surfaced.
   */
  private void concludeAfterMajorityCommit(final LocalCommit local, final boolean leader, final ArcadeStateMachine stateMachine,
      final ReplicationPayload payload, final long committedLogIndex) {
    try {
      // Same rule as the acknowledged path (issue #8781): an entry nobody claimed is applied from its WAL bytes by this
      // node's state machine - always on a replica, on a leader while its state machine or the replacement of a Ratis
      // restart will (#8785) - so this thread only waits and releases; it publishes only once a shutdown closed the state
      // machine (#15487).
      concludeCommittedEntry(local, leader, stateMachine, payload, committedLogIndex, true);
    } catch (final TransactionCommittedRemotelyException e) {
      LogManager.instance().log(this, Level.SEVERE,
          "Local commit failed during ALL-quorum recovery (db=%s, txId=%s): %s", getName(), payload.tx(), e.getMessage());
    }
  }

  /**
   * Publishes the pages on this thread, the pre-#6965 phase 2, for the cases where no state machine can do it at
   * the log position: the Raft server is not wired yet, or a shutdown stops every apply (issue #8785). A failure after
   * the quorum accepted the entry is reconciled from the replicated payload and surfaced as
   * {@link TransactionCommittedRemotelyException} (issue #5064).
   */
  private void commitLocallyWithoutStateMachine(final ReplicationPayload payload) {
    proxied.executeInReadLock(() -> {
      try {
        payload.tx().setRemotelyCommitted(true);

        // Test-only fault injection: simulate a phase-2 commit failure while followers are ahead.
        final Consumer<String> phase2Fault = TEST_PHASE2_COMMIT_FAULT;
        if (phase2Fault != null)
          phase2Fault.accept(getName());

        payload.tx().commit2ndPhase(payload.phase1());

        saveSchemaAtTransactionEnd();
      } catch (final Exception e) {
        // NOTE (#5075 review): this catch can fire after commit2ndPhase SUCCEEDED, when the failure came from the
        // bookkeeping after it (the schema save itself never throws). Reconciling then replays the payload WAL
        // against pages the commit already published - safe by the #4926 replay semantics: an equal-version entry
        // re-applies the same absolute bytes (idempotent), a lower-version one is skipped.
        throw committedRemotelyButNotApplied(payload, e, reconcileLeaderPagesAfterPhase2Failure(payload));
      } finally {
        popCommittingTransaction();
      }
      return null;
    });
  }

  /**
   * The one way a phase-2 failure after a cluster-wide commit is reported (issue #5064): logged at SEVERE, this leader
   * steps down, and the caller learns that the transaction IS committed and must not be retried.
   */
  private TransactionCommittedRemotelyException committedRemotelyButNotApplied(final ReplicationPayload payload,
      final Throwable failure, final boolean reconciled) {
    LogManager.instance().log(this, Level.SEVERE, phase2CommitFailureMessage(failure), getName(), payload.tx(), failure.getMessage());
    recoverLeadershipAfterPhase2Failure(payload.tx().toString());
    final String reconcileOutcome = reconciled ? " (local pages reconciled from the replicated payload)"
        : " (local reconciliation ALSO failed - this node steps down and repairs on rejoin)";
    return new TransactionCommittedRemotelyException(
        "Transaction " + payload.tx() + " is committed cluster-wide but the local apply failed" + reconcileOutcome
            + ". Do NOT retry: reload the records and continue", failure);
  }

  /** The local state machine, or {@code null} when the Raft server is not wired yet (e.g. during startup). */
  private ArcadeStateMachine stateMachineOrNull() {
    final RaftHAServer raft = raftHAServer;
    return raft != null ? raft.getStateMachine() : null;
  }

  /**
   * Runs a commit of a schema or compaction session, which publishes its pages on this leader before the session's entry
   * carries them, as one step for the validation of other nodes' entries (issue #11921), see
   * {@link PageVersionLedger#publishOutsideTheLog}. Without a state machine there is no validation to order it against.
   */
  private <T> T publishOutsideTheLog(final Callable<T> commit) throws Exception {
    final ArcadeStateMachine stateMachine = stateMachineOrNull();
    return stateMachine != null ? stateMachine.publishOutsideTheLog(proxied, commit) : commit.call();
  }

  /**
   * Sentinel for "this payload's WAL transaction id could not be read". The id is the key the committing thread and
   * the Raft apply thread meet on (see {@link LocalCommit}); a registration under an unreadable id could never be
   * claimed, so the commit is still registered but nothing is lost when it is not: the apply thread then applies the
   * entry from its WAL bytes, and the committing thread's withdrawal succeeds.
   * <p>
   * {@code Long.MIN_VALUE} is that number here because a replicated WAL transaction id is either the
   * per-database counter ({@code TransactionManager.getNextTransactionId()}, an {@code AtomicLong}
   * starting at zero) or the literal {@code -1} that flags a compaction/sealed-store entry for
   * {@code forceApply} - the only negative value any writer puts in that header. Nothing negates the
   * counter, so a real id can never collide with this sentinel and be mistaken for an unreadable
   * payload.
   */
  private static final long UNKNOWN_WAL_TX_ID = Long.MIN_VALUE;

  /**
   * Reads the WAL transaction id of a captured payload - the correlation key shared with the Raft
   * apply thread. Best-effort: a payload we cannot parse yields {@link #UNKNOWN_WAL_TX_ID} rather
   * than masking the replication failure that is already on its way to the caller.
   */
  private long localWalTxId(final ReplicationPayload payload) {
    try {
      return CommittedEntryDecoding.peekWalTransactionId(payload.walData());
    } catch (final Exception e) {
      LogManager.instance().log(this, Level.WARNING,
          "Could not read the WAL transaction id of a replicated entry (db=%s): %s", getName(), e.getMessage());
      return UNKNOWN_WAL_TX_ID;
    }
  }

  private static final int  STEP_DOWN_MAX_RETRIES    = 3;
  private static final long STEP_DOWN_RETRY_DELAY_MS = 500;

  /**
   * Selects the SEVERE log template for a phase-2 commit failure that happened AFTER Raft had already
   * replicated the entry (followers applied it, the leader did not). A page-version conflict - the
   * engine's {@link com.arcadedb.exception.ConcurrentModificationException}, NOT
   * {@link java.util.ConcurrentModificationException} - gets the more specific wording because it
   * points at a locking bug rather than an arbitrary failure. Both templates take
   * {@code (db, txId, errorMessage)} as their three arguments.
   * <p>
   * The type test is written against the fully qualified engine exception on purpose: before issue
   * #5018 the check bound to the JDK {@code java.util.ConcurrentModificationException} (an unrelated
   * type the engine never throws), so the page-conflict branch was dead and every phase-2 conflict
   * was logged with the generic wording.
   */
  static String phase2CommitFailureMessage(final Throwable e) {
    if (e instanceof com.arcadedb.exception.ConcurrentModificationException)
      return """
          Phase 2 commit failed AFTER successful Raft replication with a page version conflict (db=%s, txId=%s). \
          A page was concurrently modified under file lock - this may indicate a locking bug. \
          Followers have applied this transaction but the leader has not. \
          Stepping down to prevent stale reads. Error: %s""";

    return """
        Phase 2 commit failed AFTER successful Raft replication (db=%s, txId=%s). \
        Followers have applied this transaction but the leader has not. \
        Stepping down to prevent stale reads. Error: %s""";
  }

  /**
   * Attempts to bring the leader's pages into sync with the committed Raft entry after
   * {@code commit2ndPhase} has failed. The WAL bytes in {@code payload} are the same bytes
   * that Raft replicated to the followers; calling {@link com.arcadedb.engine.TransactionManager#applyChanges}
   * with them uses page-version guards so already-applied pages are skipped and un-applied
   * ones are written. After this call the leader's page versions match what the followers
   * applied, so when this node steps down and replays the log as a follower it will not
   * encounter a {@link com.arcadedb.exception.WALVersionGapException} for this entry.
   * <p>
   * Called by the phase-2 failure handlers while they still hold the read lock that the failed
   * {@code commit2ndPhase} ran under. {@code applyChanges} mutates pages under the per-page I/O
   * lock, so running it under the same read lock keeps the page-write coordination identical to
   * the normal phase-2 path and avoids racing a concurrent phase-1 snapshot.
   * <p>
   * Uses {@code ignoreErrors=true}: this is a best-effort reconciliation, so if some page is more
   * than one version behind (the leader was already lagging before this tx) {@code applyChanges}
   * skips that page rather than aborting the whole replay on the first gap. Every page it CAN apply
   * is applied; any page it cannot is left for the normal follower-side WAL-gap path to resync once
   * this node steps down (issue #4740 Fix 2 makes that recoverable instead of fatal).
   */
  private boolean reconcileLeaderPagesAfterPhase2Failure(final ReplicationPayload payload) {
    // #5075 review: this also runs when the post-append failure FENCED the database. applyChanges operates
    // at the FileManager/PageManager level and never passes through checkDatabaseIsOpen (the fence's only
    // choke point besides the pre-append guard), so reconciliation works on a fenced database - it is the
    // same page-level machinery recovery replay uses on reopen.
    try {
      final WALFile.WALTransaction walTx = CommittedEntryDecoding.deserializeWalTransaction(payload.walData());
      // The BM25 corpus deltas ride with the bucket record counts and obey the same rule: applyChanges folds them only when it
      // advances a page. The local commit folds both as the LAST step of publishing its pages, so a failure before that leaves a
      // page to advance here, and one after it finds every page published and folds nothing (a fold counted twice would be
      // silent; ReplicatedApplyCorpusDeltaTest pins the replay of an entry already applied)
      proxied.getTransactionManager().applyChanges(walTx, payload.bucketDeltas(), payload.corpusDeltas(), true);
      LogManager.instance().log(this, Level.INFO,
          "Phase 2 failure: leader pages reconciled via WAL replay (db=%s, tx=%s)", getName(), payload.tx());
      return true;
    } catch (final Exception reconcileEx) {
      LogManager.instance().log(this, Level.SEVERE,
          "Phase 2 failure: leader page reconciliation also failed (db=%s, tx=%s): %s",
          getName(), payload.tx(), reconcileEx.getMessage());
      return false;
    }
  }

  private void recoverLeadershipAfterPhase2Failure(final String txDescription) {
    if (raftHAServer == null || !raftHAServer.isLeader())
      return;

    for (int attempt = 1; attempt <= STEP_DOWN_MAX_RETRIES; attempt++) {
      try {
        raftHAServer.stepDown();
        LogManager.instance().log(this, Level.WARNING,
            "Step-down succeeded on attempt %d/%d after phase-2 failure (db=%s, tx=%s)",
            attempt, STEP_DOWN_MAX_RETRIES, getName(), txDescription);
        return;
      } catch (final NotTheLeaderRefusalException notLeader) {
        // Leadership moved between the isLeader() check above and the transfer. Retrying cannot help - there is
        // nothing left to step down from - so stop immediately instead of burning the whole retry budget on a
        // condition that is already resolved (issue #7134 follow-up).
        LogManager.instance().log(this, Level.WARNING,
            "Step-down after phase-2 failure is moot: this node is no longer the leader (db=%s, tx=%s): %s",
            getName(), txDescription, notLeader.getMessage());
        return;
      } catch (final Exception stepDownEx) {
        LogManager.instance().log(this, Level.SEVERE,
            "Step-down attempt %d/%d failed after phase-2 failure (db=%s, tx=%s): %s",
            attempt, STEP_DOWN_MAX_RETRIES, getName(), txDescription, stepDownEx.getMessage());
        if (attempt < STEP_DOWN_MAX_RETRIES) {
          try {
            Thread.sleep(STEP_DOWN_RETRY_DELAY_MS);
          } catch (final InterruptedException ie) {
            Thread.currentThread().interrupt();
            break;
          }
        }
      }
    }

    final boolean stopServer = server.getConfiguration()
        .getValueAsBoolean(GlobalConfiguration.HA_STOP_SERVER_ON_REPLICATION_FAILURE);
    if (stopServer) {
      LogManager.instance().log(this, Level.SEVERE,
          """
          CRITICAL: All %d step-down attempts failed (db=%s, tx=%s). \
          Forcing server stop to prevent leader-follower divergence.""",
          STEP_DOWN_MAX_RETRIES, getName(), txDescription);
      final Thread stopThread = new Thread(() -> {
        try {
          server.stop();
        } catch (final Throwable t) {
          LogManager.instance().log(this, Level.SEVERE,
              "Server stop also failed (db=%s). Manual intervention required: %s",
              getName(), t.getMessage());
        }
      }, "arcadedb-emergency-stop");
      stopThread.setDaemon(true);
      stopThread.start();
    } else {
      LogManager.instance().log(this, Level.SEVERE,
          """
          CRITICAL: All %d step-down attempts failed (db=%s, tx=%s). \
          HA_STOP_SERVER_ON_REPLICATION_FAILURE=false, server continues in degraded state.""",
          STEP_DOWN_MAX_RETRIES, getName(), txDescription);
    }
  }

  @Override
  public ResultSet command(final String language, final String query, final ContextConfiguration configuration,
      final Object... args) {
    refuseClientWhileDirectoryIsReplaced();
    // Before the statement runs: a session that ends unpublished from here on is one the statement may have met (issue #14576)
    final long unpublishedBefore = schemaSessions.endedUnpublished();
    refuseDdlWhileASchemaChangeIsUnpublished(language, query);
    settleSchemaSessionsBeforeAScript(language, query);
    if (!isLeader()) {
      final QueryEngine queryEngine = proxied.getQueryEngineManager().getEngine(language, this);
      // Before the analysis, which runs a script: refused after it, the script would have done its work already
      if (!isInAClientBlock())
        refuseScriptOfUserCode(queryEngine);
      final QueryEngine.AnalyzedQuery analyzed = queryEngine.analyze(query);
      if (analyzed.inspectsTheLocalNode())
        // A diagnostic of this node's own files (CHECK DATABASE without FIX): forwarded, it would answer for the leader's
        // (issues #12347, #12348)
        return runInspectionOfThisNode(language, query, configuration, args);
      // Forward write commands to the leader. Executing writes locally on a follower would
      // bypass leader-coordinated mutations of shared state (e.g., the schema dictionary,
      // see issue #4039), where the local page cache lags behind the asynchronous state
      // machine apply and produces inconsistent IDs across the cluster.
      if (queryEngine.isExecutedByTheLeader() || analyzed.isDDL() || !analyzed.isIdempotent()) {
        if (!runsInTheClientTransaction(queryEngine, analyzed)) {
          refuseScriptOfUserCode(queryEngine);
          return forwardCommandToLeaderViaRaft(language, query, null, args, analyzed.isDDL() || !analyzed.isIdempotent());
        }
        ForwardedRequestIdContext.markExecutedLocally();
        return proxied.command(language, query, configuration, args);
      }
      // Read-only command executed locally on this follower: honor the read-consistency header
      // exactly like query() does. /api/v1/command can carry read-only statements (a SELECT), and
      // a LINEARIZABLE/READ_YOUR_WRITES caller must not get a silently weaker guarantee than via
      // /api/v1/query (the original Jepsen stale-read was a SELECT routed through command()).
      applyReadConsistencyForReadOnlyCommand(analyzed);
      // Executed here, so a write it forwards is a part of the client's request, not the whole of it (issue #8347).
      ForwardedRequestIdContext.markExecutedLocally();
      return proxied.command(language, query, configuration, args);
    }

    // On the leader, a read-only command must also satisfy LINEARIZABLE (ReadIndex barrier). Only
    // analyze when a non-EVENTUAL read-consistency header is actually present, so the common write
    // path pays no extra parsing.
    applyReadConsistencyForReadOnlyCommandIfRequested(language, query);
    return refuseDdlAnsweredFromAnUnpublishedSchema(language, query, proxied.command(language, query, configuration, args),
        "sqlscript".equalsIgnoreCase(language), unpublishedBefore);
  }

  private boolean isUserNarrowed() {
    final SecurityDatabaseUser user = LocalSourceAccess.currentUser(proxied);
    return user != null && user.isNarrowed();
  }

  /** Whether the current transaction ends as one block of several statements, see {@link #runsInTheClientTransaction}. */
  private boolean isInAClientBlock() {
    final TransactionContext tx = proxied.getTransactionIfExists();
    return tx != null && tx.isActive() && tx.isEndedAsOneBlock();
  }

  /**
   * Refuses to forward a script (a polyglot command) that a function or a trigger issued on this replica. The leader would run it as
   * a command the user sent, with nothing to tell it that user code did, so what user code may not do would be allowed there.
   */
  static void refuseScriptOfUserCode(final QueryEngine queryEngine) {
    if (UserCodeNesting.current() > 0 && queryEngine.analysisEvaluatesQuery())
      throw new SecurityException("A function or a trigger cannot run a '" + queryEngine.getLanguage()
          + "' command on a replica server: run it on the leader");
  }

  /**
   * Runs, on this replica, a statement that reports on this node's own files and writes nothing (issues #12347, #12348): a
   * {@code CHECK DATABASE} without FIX. Forwarded like any non-idempotent statement, it inspected the leader's pages, so a replica
   * whose record counter or index had drifted was reported clean by the one statement an operator runs to find out. No
   * read-consistency barrier: what it reports is this node's state as it stands, which is the question asked.
   */
  private ResultSet runInspectionOfThisNode(final String language, final String query, final ContextConfiguration configuration,
      final Object... args) {
    ForwardedRequestIdContext.markExecutedLocally();
    return proxied.command(language, query, configuration, args);
  }

  private ResultSet runInspectionOfThisNode(final String language, final String query, final ContextConfiguration configuration,
      final Map<String, Object> args) {
    ForwardedRequestIdContext.markExecutedLocally();
    return proxied.command(language, query, configuration, args);
  }

  /**
   * Whether a statement this follower would forward to the leader runs here instead, inside the transaction the client
   * opened (issue #10040). Forwarded, a write runs and commits on the leader as a request of its own: the client's
   * ROLLBACK then discards an empty local transaction, and a block of several writes is no longer atomic. Run here, it
   * joins the client's transaction, whose commit replicates through Raft like any other follower commit - the leader
   * refuses a stale base page there, which reaches the client as a retryable conflict at COMMIT.
   * <p>
   * Only a transaction that ends as one block of several statements counts ({@link TransactionContext#isEndedAsOneBlock()}): one
   * the CLIENT opened, or the implicit block of a Postgres pipeline, which its Sync commits or discards as a whole (issue #13760).
   * A principal that holds less than the user of its name is the exception, see {@link #runsHereForANarrowedUser}.
   * The HTTP auto-commit wrapper and the gRPC auto-wrap open one around a single request too, and those keep forwarding, which is
   * what gives a retried request its exactly-once execution on the leader (#8323, #8347).
   * <p>
   * A script (an engine the leader executes) that writes nothing keeps being forwarded, as before this rule existed.
   * <p>
   * DDL keeps being forwarded: a schema change is not transactional anywhere - a ROLLBACK does not undo one on the
   * leader either - and a follower cannot write the schema at all. A script carrying DDL is refused, because it cannot
   * be honoured either way: forwarded, its writes would escape the transaction; run here, its DDL could not.
   */
  private boolean runsInTheClientTransaction(final QueryEngine queryEngine, final QueryEngine.AnalyzedQuery analyzed) {
    final SecurityDatabaseUser user = LocalSourceAccess.currentUser(proxied);
    if (user != null && user.isNarrowed())
      return runsHereForANarrowedUser(user, analyzed);
    if (!isInAClientBlock())
      return false;
    if (queryEngine.isExecutedByTheLeader() && analyzed.isIdempotent())
      // A script that writes nothing has nothing to keep in the transaction, and may hold an operation that belongs on the
      // leader: BACKUP DATABASE, which rolls back a transaction holding changes before it archives. Forwarded, as always.
      return false;
    if (!analyzed.isDDL())
      return true;
    if (queryEngine.isExecutedByTheLeader())
      throw new TransactionException("A script that changes the schema cannot run inside a transaction on a replica server: "
          + "its writes would commit outside the transaction. Run it outside the transaction, or send its schema changes "
          + "as separate commands");
    return false;
  }

  /**
   * Whether a statement of a principal that holds less than the user of its name ({@link SecurityDatabaseUser#isNarrowed()}) runs here.
   * The leader is told the name only, so every such statement runs on this replica, under the principal, whether or not a transaction
   * is open. The exceptions are the ones a replica cannot run, a schema change and the management of the server: these are still
   * forwarded, once the principal has been checked here for the right to change the schema or to administer the server. What a script
   * does besides is checked by the leader for the user: a principal that holds that right and is narrowed otherwise would need more.
   */
  private boolean runsHereForANarrowedUser(final SecurityDatabaseUser user, final QueryEngine.AnalyzedQuery analyzed) {
    final Set<OperationType> operations = analyzed.getOperationTypes();
    final boolean administers = operations.contains(OperationType.ADMIN);
    final boolean changesSchema = analyzed.isDDL() || operations.contains(OperationType.SCHEMA);
    if (!administers && !changesSchema)
      return true;
    if (changesSchema)
      checkPermissionsOnDatabase(SecurityDatabaseUser.DATABASE_ACCESS.UPDATE_SCHEMA);
    if (administers && !user.isServerAdministrator())
      throw new SecurityException("User '" + user.getName() + "' is not allowed to administer the server");
    return false;
  }

  /**
   * The type a statement running in the client's transaction on this replica needs is created by the leader (issue #10067).
   * Since issue #10040 such a statement runs here instead of being forwarded, and an openCypher {@code CREATE}/{@code MERGE} of a
   * label no type exists for yet creates that type while it executes: a schema change a replica cannot make, which used to be
   * forwarded with the rest of the statement and so succeeded.
   * <p>
   * What goes to the leader is the type alone, as the idempotent DDL the schema is everywhere - a ROLLBACK does not take a type
   * back, on the leader or here. The DATA write stays in the client's transaction, which is the whole point of #10040, and the type
   * is applied here before this returns, so the statement finds it as if it had been there all along. The command is this node's
   * own and not the client's request ({@code clientRequest=false}): nothing of the client's idempotency key or termination travels
   * with it, and the statement keeps its admission slot.
   * <p>
   * <b>The transaction was prepared under the schema without the type</b> (issue #8686): the leader refuses an entry prepared before
   * a schema change this node has since applied, because its pages were built against a schema that no longer holds. A transaction
   * that has written nothing yet has nothing built against anything, so it is re-based on the position that includes the type, as
   * if it began now. One that has already written is re-based too when the type is the only schema change since it was prepared and
   * this very command made it (see {@link #transactionStaysValidPastTheType}); when somebody else's DDL landed meanwhile it would be
   * refused at its commit, after the rest of its work, so it fails here, at once, with the retryable error the retry succeeds after:
   * the type exists now.
   * <p>
   * Only inside a transaction the client opened, or one of a principal whose statements run here anyway (see
   * {@link #runsHereForANarrowedUser}), such as each batch of a {@code CALL {} IN TRANSACTIONS}: anywhere else a replica is refused a
   * schema change, as before. The permission is
   * checked here first, as the builder would on the node that creates the type; the leader checks it again for the user it is
   * forwarded as.
   *
   * @return true when the type exists here now
   */
  @Override
  public boolean createMissingTypeOnTheLeader(final String typeName, final Supplier<String> createStatementSupplier) {
    if (isLeader())
      return false;
    final TransactionContext tx = proxied.getTransactionIfExists();
    final RaftHAServer raft = raftHAServer;
    if (raft == null || tx == null || !tx.isActive() || !(tx.isEndedAsOneBlock() || isUserNarrowed()))
      return false;

    // Built only now that this node is going to send it; a description with no SQL form is left to the refusal that stands
    final String createStatement = createStatementSupplier.get();
    if (createStatement == null)
      return false;

    checkPermissionsOnDatabase(SecurityDatabaseUser.DATABASE_ACCESS.UPDATE_SCHEMA);

    // Read before the request leaves, so everything the schema does from here on is counted, ours included
    final ArcadeStateMachine stateMachine = raft.getStateMachine();
    final long preparedAt = tx.getReplicationBasePosition();
    final boolean hadWritten = tx.hasChanges();
    final long appliedBefore = raft.getTrustedAppliedIndex(getName());
    // Unchanged is known only where this node remembers what the schema did: a restart or an install forgets (see the state machine)
    final boolean schemaUnchangedSincePrepared = stateMachine != null && stateMachine.schemaHistoryCovers(preparedAt)
        && stateMachine.lastSchemaChangeIndexOf(getName()) <= preparedAt;

    final AtomicLong leaderApplied = new AtomicLong(-1L);
    final boolean createdByThisRequest;
    try (final ResultSet answer = forwardCommandToLeaderViaRaft("sql", createStatement, null, null, false, true, leaderApplied)) {
      // The row CREATE ... TYPE answers with says whether this very command made the type (created=false: it was there already)
      final Result row = answer.hasNext() ? answer.next() : null;
      createdByThisRequest = row != null && Boolean.TRUE.equals(row.<Boolean>getProperty("created"));
      if (row == null || row.getProperty("created") == null)
        // A leader whose answer has another shape: the transaction is then never re-based past the type (it fails closed), said here
        // so that a statement told to retry for no apparent reason can be explained
        LogManager.instance().log(this, Level.FINE, "The leader's answer to '%s' carries no 'created' flag: a transaction that "
            + "already wrote is not re-based past type '%s'", createStatement, typeName);
    } catch (final RuntimeException e) {
      // A leader that predates the function (a mixed-version cluster, issue #11064) answers a SQL error, not the retryable refusal:
      // nothing was created, so go on as before the function existed and let the caller's own schema change be refused as it was
      if (!isUnknownFunctionAnswer(e, SQLFunctionEnsureLabelTypes.NAME))
        throw e;
      if (unknownEnsureLabelTypesWarned.compareAndSet(false, true))
        LogManager.instance().log(this, Level.WARNING, "The leader does not know the function '%s' (it runs an older version): "
            + "a multi-label CREATE in a client transaction on this node is refused until the leader is upgraded. This notice is "
            + "logged only once per database.", SQLFunctionEnsureLabelTypes.NAME);
      return false;
    }
    awaitTypeApplied(raft, typeName, leaderApplied.get());

    // Nothing to account for when the leader will not ask: no position was stated for this transaction
    if (preparedAt < 0)
      return true;

    final long appliedNow = raft.getTrustedAppliedIndex(getName());
    // The count is the history of the instance the request started with: one that replaced it while the request was in flight (an
    // in-place Ratis restart) has a history that starts later, and a stretch across the change is unknown, not empty
    final int schemaChangesInTheStretch = stateMachine != null && stateMachine == raft.getStateMachine() ?
        stateMachine.schemaChangesAppliedBetween(getName(), appliedBefore, appliedNow) :
        Integer.MAX_VALUE;
    if (transactionStaysValidPastTheType(hadWritten, schemaUnchangedSincePrepared, createdByThisRequest, schemaChangesInTheStretch))
      stampReplicationBase(appliedNow);
    else
      // Fully qualified, as the rest of this file does: the JDK type of the same name is deliberately not imported
      throw new com.arcadedb.exception.ConcurrentModificationException("Type '" + typeName + "' was created on the leader for this "
          + "statement, but this transaction had already written under a schema that is not the current one (it was prepared at "
          + "Raft index " + preparedAt + ", and another schema change was applied since), so it could not commit. The type exists "
          + "now: retry the transaction");
    return true;
  }

  /**
   * Whether a failed forward is the answer of a leader that has no SQL function of that name, in the message or in a cause (issue
   * #11064). The SQL engine words it two ways, "Unknown function name 'name'" (the lookup) and "Function not found: name" (the call).
   */
  // @VisibleForTesting
  static boolean isUnknownFunctionAnswer(final Throwable error, final String functionName) {
    final String lookup = ("Unknown function name '" + functionName + "'").toLowerCase(Locale.ENGLISH);
    final String call = ("Function not found: " + functionName).toLowerCase(Locale.ENGLISH);
    for (Throwable t = error; t != null; t = t.getCause()) {
      final String message = t.getMessage() != null ? t.getMessage().toLowerCase(Locale.ENGLISH) : null;
      if (message != null && (message.contains(lookup) || message.contains(call)))
        return true;
    }
    return false;
  }

  /**
   * Whether a transaction can be prepared from the position that includes a type the leader created for it (issue #10067): the
   * leader's check (#8686) refuses an entry prepared before a schema change, and cannot tell a new type from a change to a type the
   * transaction wrote to.
   * <p>
   * A transaction that wrote nothing has nothing built against any schema, so it is simply prepared from here. One that did is
   * prepared from here too only when everything below holds, because only then is the single schema entry applied since the request
   * KNOWN to be the creation of that type, which changes nothing a record already saved depended on - not a page, not an index of a
   * type that existed:
   * <ul>
   * <li>the schema had not changed since the transaction was prepared;</li>
   * <li>the leader's answer says its command made the type ({@code created=true}); a type that was there already was made by an entry
   * this replica had not applied yet, which may be a DDL that changed more than the type (a script that also adds an index);</li>
   * <li>exactly one schema entry was applied in the stretch from before the request to now. More is somebody else's change; a
   * history too short to vouch for the stretch counts as more.</li>
   * </ul>
   * Otherwise the leader's verdict stands, and the transaction is told to retry now instead of at its commit.
   */
  // @VisibleForTesting
  static boolean transactionStaysValidPastTheType(final boolean hadWritten, final boolean schemaUnchangedSincePrepared,
      final boolean createdByThisRequest, final int schemaChangesInTheStretch) {
    return !hadWritten || (schemaUnchangedSincePrepared && createdByThisRequest && schemaChangesInTheStretch == 1);
  }

  /**
   * Waits until this node has applied the entry that created the type: the index the leader answered with (its last applied one,
   * which is at or past that entry), and the type itself, read under the read lock the apply's write lock excludes so it is seen
   * whole and not half built. The applied index advances past a schema entry only after the entry is recorded as a schema change,
   * so a position read afterwards stands for a schema that includes the type.
   */
  private void awaitTypeApplied(final RaftHAServer raft, final String typeName, final long leaderApplied) {
    final long timeoutMs = raft.getQuorumTimeout();
    final boolean applied;
    try {
      applied = raft.awaitApplied(() -> (leaderApplied < 0 || raft.getTrustedAppliedIndex(getName()) >= leaderApplied)
          && proxied.executeInReadLock(() -> proxied.getSchema().existsType(typeName)), timeoutMs);
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new NeedRetryException("Interrupted while waiting for type '" + typeName + "' to be applied on this replica", e);
    }
    if (!applied)
      throw new NeedRetryException("Type '" + typeName + "' was created on the leader for this statement but this replica has not "
          + "applied it within " + timeoutMs + "ms (" + GlobalConfiguration.HA_QUORUM_TIMEOUT.getKey() + "): retry the transaction");
  }

  @Override
  public ResultSet command(final String language, final String query) {
    return command(language, query, server.getConfiguration());
  }

  @Override
  public ResultSet command(final String language, final String query, final Object... args) {
    return command(language, query, server.getConfiguration(), args);
  }

  @Override
  public ResultSet command(final String language, final String query, final Map<String, Object> args) {
    return command(language, query, server.getConfiguration(), args);
  }

  @Override
  public ResultSet command(final String language, final String query, final ContextConfiguration configuration,
      final Map<String, Object> args) {
    refuseClientWhileDirectoryIsReplaced();
    // Before the statement runs: a session that ends unpublished from here on is one the statement may have met (issue #14576)
    final long unpublishedBefore = schemaSessions.endedUnpublished();
    refuseDdlWhileASchemaChangeIsUnpublished(language, query);
    settleSchemaSessionsBeforeAScript(language, query);
    if (!isLeader()) {
      final QueryEngine queryEngine = proxied.getQueryEngineManager().getEngine(language, this);
      // Before the analysis, which runs a script: refused after it, the script would have done its work already
      if (!isInAClientBlock())
        refuseScriptOfUserCode(queryEngine);
      final QueryEngine.AnalyzedQuery analyzed = queryEngine.analyze(query);
      if (analyzed.inspectsTheLocalNode())
        return runInspectionOfThisNode(language, query, configuration, args);
      if (queryEngine.isExecutedByTheLeader() || analyzed.isDDL() || !analyzed.isIdempotent()) {
        if (!runsInTheClientTransaction(queryEngine, analyzed)) {
          refuseScriptOfUserCode(queryEngine);
          return forwardCommandToLeaderViaRaft(language, query, args, null, analyzed.isDDL() || !analyzed.isIdempotent());
        }
        ForwardedRequestIdContext.markExecutedLocally();
        return proxied.command(language, query, configuration, args);
      }
      // Read-only command executed locally on this follower: honor the read-consistency header.
      applyReadConsistencyForReadOnlyCommand(analyzed);
      // Executed here, so a write it forwards is a part of the client's request, not the whole of it (issue #8347).
      ForwardedRequestIdContext.markExecutedLocally();
      return proxied.command(language, query, configuration, args);
    }

    applyReadConsistencyForReadOnlyCommandIfRequested(language, query);
    return refuseDdlAnsweredFromAnUnpublishedSchema(language, query, proxied.command(language, query, configuration, args),
        "sqlscript".equalsIgnoreCase(language), unpublishedBefore);
  }

  @Override
  public DatabaseInternal getWrappedDatabaseInstance() {
    return this;
  }

  @Override
  public Map<String, Object> getWrappers() {
    return proxied.getWrappers();
  }

  @Override
  public void setWrapper(final String name, final Object instance) {
    proxied.setWrapper(name, instance);
  }

  // Global variables are NOT replicated through Raft: unlike every other mutating method on this class, the seven
  // accessors below (getGlobalVariable, setGlobalVariable, setGlobalVariableIfAbsent, setGlobalVariableIfPresent,
  // computeGlobalVariable, getGlobalVariables, and getGlobalVariableStore, the raw map the Redis wrapper keys by the client's
  // key) all delegate straight to the local node's own database, with no consensus proposal
  // involved at all. A value set on one node of an HA cluster is invisible to every other node, including after a
  // failover, so setGlobalVariableIfAbsent/setGlobalVariableIfPresent's per-node atomicity does NOT make Redis
  // "SET k v NX" (or any other caller) a real cluster-wide distributed lock. A full fix would mean replicating
  // global variables through Raft, which none of these seven methods attempt (issue #6560). Each accessor below
  // carries its own Javadoc pointer to the full caveat on DatabaseInternal, since a Javadoc comment attaches only
  // to the single declaration it precedes and would not otherwise show up in generated docs/IDE hover for the
  // other six.

  /**
   * Not replicated in an HA cluster - see the caveat on {@link DatabaseInternal#getGlobalVariable(String)}.
   */
  @Override
  public Object getGlobalVariable(final String name) {
    return proxied.getGlobalVariable(name);
  }

  /**
   * Not replicated in an HA cluster - see the caveat on {@link DatabaseInternal#getGlobalVariable(String)}.
   */
  @Override
  public Object setGlobalVariable(final String name, final Object value) {
    return proxied.setGlobalVariable(name, value);
  }

  /**
   * Not a cluster-wide distributed lock in an HA cluster - see the caveat on
   * {@link DatabaseInternal#setGlobalVariableIfAbsent(String, Object)}.
   */
  @Override
  public Object setGlobalVariableIfAbsent(final String name, final Object value) {
    return proxied.setGlobalVariableIfAbsent(name, value);
  }

  /**
   * Not a cluster-wide distributed lock in an HA cluster - see the caveat on
   * {@link DatabaseInternal#setGlobalVariableIfAbsent(String, Object)}.
   */
  @Override
  public Object setGlobalVariableIfPresent(final String name, final Object value) {
    return proxied.setGlobalVariableIfPresent(name, value);
  }

  /**
   * Atomic on this node only - see the caveat on
   * {@link DatabaseInternal#setGlobalVariableIfAbsent(String, Object)}. Two Redis clients incrementing one counter
   * through DIFFERENT nodes of the cluster still each increment their node's own copy.
   */
  @Override
  public Object computeGlobalVariable(final String name, final UnaryOperator<Object> remapping) {
    return proxied.computeGlobalVariable(name, remapping);
  }

  /**
   * Not replicated in an HA cluster - see the caveat on {@link DatabaseInternal#getGlobalVariable(String)}. Each
   * entry of the returned map is this node's own local value, not a cluster-wide view.
   */
  @Override
  public Map<String, Object> getGlobalVariables() {
    return proxied.getGlobalVariables();
  }

  /**
   * Not replicated in an HA cluster - see the caveat on {@link DatabaseInternal#getGlobalVariable(String)}.
   */
  @Override
  public GlobalVariableStore getGlobalVariableStore() {
    return proxied.getGlobalVariableStore();
  }

  @Override
  public void checkPermissionsOnDatabase(final SecurityDatabaseUser.DATABASE_ACCESS access) {
    proxied.checkPermissionsOnDatabase(access);
  }

  @Override
  public void checkPermissionsOnFile(final int fileId, final SecurityDatabaseUser.ACCESS access) {
    proxied.checkPermissionsOnFile(fileId, access);
  }

  @Override
  public void checkPermissionsOnType(final String typeName, final SecurityDatabaseUser.ACCESS access) {
    proxied.checkPermissionsOnType(typeName, access);
  }

  @Override
  public long getResultSetLimit() {
    return proxied.getResultSetLimit();
  }

  @Override
  public long getReadTimeout() {
    return proxied.getReadTimeout();
  }

  @Override
  public Map<String, Object> getStats() {
    return proxied.getStats();
  }

  @Override
  public long getModificationCount() {
    return proxied.getModificationCount();
  }

  @Override
  public LocalDatabase getEmbedded() {
    return proxied;
  }

  @Override
  public DatabaseContext.DatabaseContextTL getContext() {
    return proxied.getContext();
  }

  @Override
  public void close() {
    // Read while the database is open: a closed one refuses to hand out its schema. The close writes a schema whose save a
    // transaction postponed, which is what the marker of a schema session waits for (issue #14592)
    final LocalSchema schema = schemaSessionMarker.isOnDisk() ? embeddedSchemaOrNull() : null;
    try {
      proxied.close();
    } finally {
      if (schema != null)
        schemaSessionMarker.schemaSaved(() -> isSchemaSessionMarkerStillOwed(schema));
    }
  }

  @Override
  public void drop() {
    throw new UnsupportedOperationException("Server proxied database instance cannot be drop");
  }

  @Override
  public void registerCallback(final CALLBACK_EVENT event, final Callable<Void> callback) {
    proxied.registerCallback(event, callback);
  }

  @Override
  public void unregisterCallback(final CALLBACK_EVENT event, final Callable<Void> callback) {
    proxied.unregisterCallback(event, callback);
  }

  @Override
  public void executeCallbacks(final CALLBACK_EVENT event) throws IOException {
    proxied.executeCallbacks(event);
  }

  @Override
  public GraphEngine getGraphEngine() {
    return proxied.getGraphEngine();
  }

  @Override
  public TransactionManager getTransactionManager() {
    return proxied.getTransactionManager();
  }

  @Override
  public ColumnarIndexManager getColumnarIndexManager() {
    return proxied.getColumnarIndexManager();
  }

  @Override
  public void createRecord(final MutableDocument record) {
    proxied.createRecord(record);
  }

  @Override
  public void createRecord(final Record record, final String bucketName) {
    proxied.createRecord(record, bucketName);
  }

  @Override
  public boolean createRecordNoLock(final Record record, final String bucketName, final boolean discardRecordAfter) {
    return proxied.createRecordNoLock(record, bucketName, discardRecordAfter);
  }

  @Override
  public boolean createRecordReportingVeto(final Record record, final String bucketName) {
    return proxied.createRecordReportingVeto(record, bucketName);
  }

  @Override
  public RID restoreRecord(final Record record, final LocalBucket bucket, final long position) {
    return proxied.restoreRecord(record, bucket, position);
  }

  @Override
  public void updateRecord(final Record record) {
    proxied.updateRecord(record);
  }

  @Override
  public boolean updateRecordReportingVeto(final Record record) {
    return proxied.updateRecordReportingVeto(record);
  }

  @Override
  public void updateRecordWithoutEvents(final Record record) {
    proxied.updateRecordWithoutEvents(record);
  }

  @Override
  public void updateRecordNoLock(final Record record, final boolean discardRecordAfter) {
    proxied.updateRecordNoLock(record, discardRecordAfter);
  }

  @Override
  public boolean updateRecordWithEventsNoLock(final Record record, final boolean discardRecordAfter) {
    return proxied.updateRecordWithEventsNoLock(record, discardRecordAfter);
  }

  @Override
  public boolean deleteRecordNoLock(final Record record) {
    return proxied.deleteRecordNoLock(record);
  }

  @Override
  public boolean deleteEdgeSkippingEndpoint(final Edge edge, final RID skipEndpoint, final Vertex.DIRECTION skipDirection) {
    return proxied.deleteEdgeSkippingEndpoint(edge, skipEndpoint, skipDirection);
  }

  @Override
  public DocumentIndexer getIndexer() {
    return proxied.getIndexer();
  }

  @Override
  public void kill() {
    proxied.kill();
  }

  @Override
  public WALFileFactory getWALFileFactory() {
    return proxied.getWALFileFactory();
  }

  @Override
  public StatementCache getStatementCache() {
    return proxied.getStatementCache();
  }

  @Override
  public ExecutionPlanCache getExecutionPlanCache() {
    return proxied.getExecutionPlanCache();
  }

  @Override
  public CypherStatementCache getCypherStatementCache() {
    return proxied.getCypherStatementCache();
  }

  @Override
  public CypherPlanCache getCypherPlanCache() {
    return proxied.getCypherPlanCache();
  }

  @Override
  public GraphStatisticsCache getGraphStatisticsCache() {
    return proxied.getGraphStatisticsCache();
  }

  @Override
  public String getName() {
    return proxied.getName();
  }

  @Override
  public ComponentFile.MODE getMode() {
    return proxied.getMode();
  }

  @Override
  public DatabaseAsyncExecutor async() {
    // A client handing work to the async executor (POST /api/v1/command with awaitResponse=false): the work runs on
    // the executor's own threads, which read as the engine, so this is the last point it can be refused (#8363).
    // A command or a query is the exception since #15079: it carries the protocol of its submitter onto the thread that
    // runs it, so it is gated again there, as the client's request it is.
    refuseClientWhileDirectoryIsReplaced();
    return proxied.async();
  }

  @Override
  public String getDatabasePath() {
    return proxied.getDatabasePath();
  }

  @Override
  public TransactionContext getTransaction() {
    return DatabaseInternal.super.getTransaction();
  }

  @Override
  public long getSize() {
    return proxied.getSize();
  }

  @Override
  public String getCurrentUserName() {
    return proxied.getCurrentUserName();
  }

  @Override
  public Select select() {
    return proxied.select();
  }

  @Override
  public GraphBatch.Builder batch() {
    return proxied.batch();
  }

  @Override
  public ContextConfiguration getConfiguration() {
    return proxied.getConfiguration();
  }

  /**
   * The configuration this node's Raft layer was built from (issue #9430): {@code RaftHAServer} sizes the
   * transaction broker's per-entry cap from it, and it is the server's configuration, so a cap set only in
   * {@code config/server-configuration.json} reaches the engine code that sizes its work against it. The
   * database's own configuration falls back to the JVM-global values instead and would miss that cap.
   * <p>
   * Falls back to the server's configuration, then to the database's, only where no Raft server is attached - a
   * state some unit tests construct, never a running cluster.
   */
  @Override
  public ContextConfiguration getReplicationConfiguration() {
    final RaftHAServer raft = raftHAServer;
    final ContextConfiguration raftConfiguration = raft != null ? raft.getConfiguration() : null;
    if (raftConfiguration != null)
      return raftConfiguration;
    final ContextConfiguration serverConfiguration = server != null ? server.getConfiguration() : null;
    return serverConfiguration != null ? serverConfiguration : proxied.getConfiguration();
  }

  @Override
  public Record invokeAfterReadEvents(final Record record) {
    return record;
  }

  @Override
  public TransactionContext getTransactionIfExists() {
    return proxied.getTransactionIfExists();
  }

  @Override
  public boolean isTransactionActive() {
    return proxied.isTransactionActive();
  }

  @Override
  public int getNestedTransactions() {
    return proxied.getNestedTransactions();
  }

  @Override
  public boolean checkTransactionIsActive(final boolean createTx) {
    return proxied.checkTransactionIsActive(createTx);
  }

  @Override
  public boolean isAsyncProcessing() {
    return proxied.isAsyncProcessing();
  }

  @Override
  public void waitForAsyncCompletion() {
    proxied.waitForAsyncCompletion();
  }

  @Override
  public AsyncQuiesce quiesceAsync() {
    return proxied.quiesceAsync();
  }

  @Override
  public LocalTransactionExplicitLock acquireLock() {
    return proxied.acquireLock();
  }

  @Override
  public void transaction(final TransactionScope txBlock) {
    proxied.transaction(txBlock);
  }

  @Override
  public boolean isAutoTransaction() {
    return proxied.isAutoTransaction();
  }

  @Override
  public void setAutoTransaction(final boolean autoTransaction) {
    proxied.setAutoTransaction(autoTransaction);
  }

  @Override
  public void begin() {
    refuseClientWhileDirectoryIsReplaced();
    final long applied = appliedPositionAtBegin();
    proxied.begin();
    stampReplicationBase(applied);
  }

  @Override
  public void begin(final TRANSACTION_ISOLATION_LEVEL isolationLevel) {
    refuseClientWhileDirectoryIsReplaced();
    final long applied = appliedPositionAtBegin();
    proxied.begin(isolationLevel);
    stampReplicationBase(applied);
  }

  /**
   * The Raft log index this node has applied, read BEFORE the transaction begins (issue #8686): a transaction stages its
   * index changes as its records are saved, against the schema this node holds at that moment, so a position sampled
   * before the first save can only be older than the schema the transaction was prepared under, never newer. Older is
   * the safe direction - at worst the leader refuses a transaction that would have been fine and it is retried.
   * <p>
   * Relies on the apply order in {@code ArcadeStateMachine}: a schema-changing entry is applied and recorded BEFORE the applied
   * index advances past it, so an index read here always stands for a schema at least as new as it says.
   * <p>
   * {@code -1} when there is no Raft server, when the check is switched off ({@code arcadedb.ha.txSchemaCheck}), or when
   * the node has applied nothing yet, all of which read as "unknown" on the leader and are never refused.
   */
  private long appliedPositionAtBegin() {
    final RaftHAServer raft = raftHAServer;
    if (raft == null || !raft.isTxSchemaCheckEnabled())
      return -1L;
    return raft.getTrustedAppliedIndex(getName());
  }

  private void stampReplicationBase(final long applied) {
    if (applied >= 0)
      DatabaseContext.INSTANCE.getContext(proxied.getDatabasePath()).getLastTransaction().setReplicationBasePosition(applied);
  }

  @Override
  public void rollback() {
    rollbackDeferringCallbacks(false);
  }

  @Override
  public void rollbackAllNested() {
    rollbackDeferringCallbacks(true);
  }

  /**
   * {@link #rollback()} or {@link #rollbackAllNested()} of the engine, with the callbacks the rolled back transactions owe run once
   * it has released the database read lock it takes (issue #12251): a rollback owes the after-completion ones (#10687, the refresh
   * of a continuous aggregate over samples a rolled back transaction wrote beside itself), and the engine runs them under that lock,
   * which the schema session a refresh commit waits for is waiting to be rid of, as it is for the one of a commit (see
   * {@link #commitCountedAtTheRecordingSessionGate}). On the leader only, and not for a rollback inside a commit, whose callbacks
   * that commit runs.
   */
  private void rollbackDeferringCallbacks(final boolean allNested) {
    final List<TransactionContext> deferred = deferCallbacksOfTransactionsToRollBack(allNested);
    if (deferred.isEmpty()) {
      rollbackLevels(allNested);
      return;
    }
    try {
      rollbackLevels(allNested);
    } catch (final Throwable failure) {
      try {
        runOwedCallbacks(deferred);
      } catch (final Throwable fromCallbacks) {
        failure.addSuppressed(fromCallbacks);
      }
      throw failure;
    }
    runOwedCallbacks(deferred);
  }

  private void rollbackLevels(final boolean allNested) {
    try {
      if (allNested)
        proxied.rollbackAllNested();
      else
        proxied.rollback();
    } finally {
      // The engine's rollback writes a schema whose save the transaction postponed, as a commit does (issue #8635): a schema
      // change is not transactional. The marker of the session that made it has nothing left to say then (issue #14592)
      schemaSessionMarker.schemaSaved(schemaSessionMarkerStillOwed);
    }
  }

  /**
   * Defers the callbacks of the transactions of this thread that a rollback is about to roll back, innermost first: the innermost
   * one, or every active level for {@code allNested}, which stops at the first level that is not active. A level whose callbacks
   * something else defers already (a commit that is rolling back what it refused) is left to it, and ends the walk.
   *
   * @return the transactions whose callbacks are deferred, empty on a replica or when there is nothing to roll back
   */
  private List<TransactionContext> deferCallbacksOfTransactionsToRollBack(final boolean allNested) {
    if (!isLeader())
      return Collections.emptyList();
    final DatabaseContext.DatabaseContextTL context = DatabaseContext.INSTANCE.getContextIfExists(proxied.getDatabasePath());
    if (context == null)
      return Collections.emptyList();
    List<TransactionContext> deferred = null;
    for (int level = context.transactions.size() - 1; level > -1; --level) {
      final TransactionContext tx = context.transactions.get(level);
      if (!tx.isActive() || tx.isDeferringCallbacks())
        break;
      tx.deferCallbacks();
      if (deferred == null)
        deferred = new ArrayList<>(2);
      deferred.add(tx);
      if (!allNested)
        break;
    }
    return deferred != null ? deferred : Collections.emptyList();
  }

  private static void runOwedCallbacks(final TransactionContext tx) {
    final Runnable owed = tx.takeDeferredCallbacks();
    if (owed != null)
      owed.run();
  }

  /** The callbacks of every one of the transactions, innermost first: a failure of one does not take the others' from them. */
  private static void runOwedCallbacks(final List<TransactionContext> transactions) {
    for (int i = 0; i < transactions.size(); ++i)
      try {
        runOwedCallbacks(transactions.get(i));
      } catch (final Throwable failure) {
        for (int next = i + 1; next < transactions.size(); ++next)
          try {
            runOwedCallbacks(transactions.get(next));
          } catch (final Throwable fromNext) {
            failure.addSuppressed(fromNext);
          }
        throw failure;
      }
  }

  @Override
  public void scanType(final String typeName, final boolean polymorphic, final DocumentCallback callback) {
    refuseClientWhileDirectoryIsReplaced();
    proxied.scanType(typeName, polymorphic, callback);
  }

  @Override
  public void scanType(final String typeName, final boolean polymorphic, final DocumentCallback callback,
      final ErrorRecordCallback errorRecordCallback) {
    refuseClientWhileDirectoryIsReplaced();
    proxied.scanType(typeName, polymorphic, callback, errorRecordCallback);
  }

  @Override
  public void scanBucket(final String bucketName, final RecordCallback callback) {
    refuseClientWhileDirectoryIsReplaced();
    proxied.scanBucket(bucketName, callback);
  }

  @Override
  public void scanBucket(final String bucketName, final RecordCallback callback,
      final ErrorRecordCallback errorRecordCallback) {
    refuseClientWhileDirectoryIsReplaced();
    proxied.scanBucket(bucketName, callback, errorRecordCallback);
  }

  @Override
  public boolean existsRecord(final RID rid) {
    refuseClientWhileDirectoryIsReplaced();
    return proxied.existsRecord(rid);
  }

  @Override
  public Record lookupByRID(final RID rid, final boolean loadContent) {
    refuseClientWhileDirectoryIsReplaced();
    return proxied.lookupByRID(rid, loadContent);
  }

  @Override
  public Iterator<Record> iterateType(final String typeName, final boolean polymorphic) {
    refuseClientWhileDirectoryIsReplaced();
    return proxied.iterateType(typeName, polymorphic);
  }

  @Override
  public Iterator<Record> iterateBucket(final String bucketName) {
    refuseClientWhileDirectoryIsReplaced();
    return proxied.iterateBucket(bucketName);
  }

  @Override
  public IndexCursor lookupByKey(final String type, final String keyName, final Object keyValue) {
    refuseClientWhileDirectoryIsReplaced();
    return proxied.lookupByKey(type, keyName, keyValue);
  }

  @Override
  public IndexCursor lookupByKey(final String type, final String[] keyNames, final Object[] keyValues) {
    refuseClientWhileDirectoryIsReplaced();
    return proxied.lookupByKey(type, keyNames, keyValues);
  }

  @Override
  public void deleteRecord(final Record record) {
    proxied.deleteRecord(record);
  }

  @Override
  public long countType(final String typeName, final boolean polymorphic) {
    refuseClientWhileDirectoryIsReplaced();
    return proxied.countType(typeName, polymorphic);
  }

  @Override
  public long countBucket(final String bucketName) {
    refuseClientWhileDirectoryIsReplaced();
    return proxied.countBucket(bucketName);
  }

  @Override
  public MutableDocument newDocument(final String typeName) {
    return proxied.newDocument(typeName);
  }

  @Override
  public MutableEmbeddedDocument newEmbeddedDocument(final EmbeddedModifier modifier, final String typeName) {
    return proxied.newEmbeddedDocument(modifier, typeName);
  }

  @Override
  public MutableVertex newVertex(final String typeName) {
    return proxied.newVertex(typeName);
  }

  @Override
  public Edge newEdgeByKeys(final Vertex sourceVertex, final String destinationVertexType,
      final String[] destinationVertexKeyNames, final Object[] destinationVertexKeyValues,
      final boolean createVertexIfNotExist, final String edgeType, final boolean bidirectional,
      final Object... properties) {
    return proxied.newEdgeByKeys(sourceVertex, destinationVertexType, destinationVertexKeyNames,
        destinationVertexKeyValues, createVertexIfNotExist, edgeType, bidirectional, properties);
  }

  @Override
  public QueryEngine getQueryEngine(final String language) {
    return proxied.getQueryEngine(language);
  }

  @Override
  public Edge newEdgeByKeys(final String sourceVertexType, final String[] sourceVertexKeyNames,
      final Object[] sourceVertexKeyValues, final String destinationVertexType,
      final String[] destinationVertexKeyNames, final Object[] destinationVertexKeyValues,
      final boolean createVertexIfNotExist, final String edgeType, final boolean bidirectional,
      final Object... properties) {
    return proxied.newEdgeByKeys(sourceVertexType, sourceVertexKeyNames, sourceVertexKeyValues,
        destinationVertexType, destinationVertexKeyNames, destinationVertexKeyValues, createVertexIfNotExist,
        edgeType, bidirectional, properties);
  }

  @Override
  public Schema getSchema() {
    return proxied.getSchema();
  }

  @Override
  public Dictionary getDictionary() {
    return proxied.getDictionary();
  }

  @Override
  public RecordEvents getEvents() {
    return proxied.getEvents();
  }

  @Override
  public FileManager getFileManager() {
    return proxied.getFileManager();
  }

  @Override
  public boolean transaction(final TransactionScope txBlock, final boolean joinActiveTx) {
    return proxied.transaction(txBlock, joinActiveTx);
  }

  @Override
  public boolean transaction(final TransactionScope txBlock, final boolean joinCurrentTx, final int retries) {
    return proxied.transaction(txBlock, joinCurrentTx, retries);
  }

  @Override
  public boolean transaction(final TransactionScope txBlock, final boolean joinCurrentTx, final int retries,
      final OkCallback ok, final ErrorCallback error) {
    return proxied.transaction(txBlock, joinCurrentTx, retries, ok, error);
  }

  @Override
  public RecordFactory getRecordFactory() {
    return proxied.getRecordFactory();
  }

  @Override
  public BinarySerializer getSerializer() {
    return proxied.getSerializer();
  }

  @Override
  public PageManager getPageManager() {
    return proxied.getPageManager();
  }

  @Override
  public int hashCode() {
    return proxied.hashCode();
  }

  public boolean equals(final Object o) {
    if (this == o)
      return true;
    if (!(o instanceof Database))
      return false;

    final Database other = (Database) o;
    return Objects.equals(getDatabasePath(), other.getDatabasePath());
  }

  @Override
  public ResultSet query(final String language, final String query) {
    refuseClientWhileDirectoryIsReplaced();
    waitForReadConsistency();
    return proxied.query(language, query);
  }

  @Override
  public ResultSet query(final String language, final String query, final Object... args) {
    refuseClientWhileDirectoryIsReplaced();
    waitForReadConsistency();
    return proxied.query(language, query, args);
  }

  @Override
  public ResultSet query(final String language, final String query, final Map<String, Object> args) {
    refuseClientWhileDirectoryIsReplaced();
    waitForReadConsistency();
    return proxied.query(language, query, args);
  }

  /**
   * Applies the read-consistency barrier for a command, but ONLY when the statement is read-only
   * (idempotent and not DDL). A read-only command (e.g. a SELECT sent to {@code /api/v1/command})
   * must honor {@code X-ArcadeDB-Read-Consistency} exactly like {@link #query} does; a mutating
   * command or DDL must NOT get a read barrier (it would be meaningless and could mask routing).
   */
  private void applyReadConsistencyForReadOnlyCommand(final QueryEngine.AnalyzedQuery analyzed) {
    if (analyzed != null && analyzed.isIdempotent() && !analyzed.isDDL())
      waitForReadConsistency();
  }

  /**
   * Like {@link #applyReadConsistencyForReadOnlyCommand}, but defers the (relatively expensive)
   * query analysis until we know a non-EVENTUAL read-consistency context is actually set. Used on
   * the leader's command() path so the common write path (no consistency header) pays no extra
   * parsing.
   */
  private void applyReadConsistencyForReadOnlyCommandIfRequested(final String language, final String query) {
    if (raftHAServer == null)
      return;
    final ReadConsistencyContext ctx = READ_CONSISTENCY_CONTEXT.get();
    if (ctx == null || ctx.consistency() == null || ctx.consistency() == Database.READ_CONSISTENCY.EVENTUAL)
      return;
    final QueryEngine queryEngine = proxied.getQueryEngineManager().getEngine(language, this);
    applyReadConsistencyForReadOnlyCommand(queryEngine.analyze(query));
  }

  /**
   * A leader whose schema change could not be published ({@link DivergenceCause#UNPUBLISHED_SCHEMA_CHANGE}) holds that change in its
   * own schema until the resync it asked for replaces the copy. A DDL statement run meanwhile - typically the retry of the very
   * statement that was refused - is judged against that schema: {@code CREATE ... IF NOT EXISTS} finds the unpublished object and
   * {@code DROP ... IF EXISTS} misses one, they run no schema session, publish nothing and answer success, and the resync then
   * removes what the client was told exists. The statement is refused instead, retryable, so the client's retry lands on the leader
   * that follows. Reads are untouched, and so are the node's own calls ({@link ProtocolContext#INTERNAL}). Record writes are refused
   * at the commit instead, and a schema session when it opens (issue #15256, see {@link #refuseWriteWhileASchemaChangeIsUnpublished}).
   * A node that is not the leader forwards DDL and judges nothing locally.
   * <p>
   * The refusal lasts as long as the quarantine, which also follows a failed compaction: the leadership hand-off the quarantine asked
   * for and the resync end it, and the health tick keeps asking for the hand-off. Where no peer can take over, the leader refuses
   * client DDL (retryable) until one can, which is the price of not acknowledging a change nobody else holds.
   * <p>
   * This is the refusal BEFORE the statement runs, so that it changes nothing here. It cannot be the only one, see
   * {@link #refuseDdlAnsweredFromAnUnpublishedSchema}.
   * <p>
   * A session whose entry timed out once dispatched earns no quarantine, since the entry may still commit, and leaves its change
   * in this node's schema all the same (issue #15257). Until the log tells what became of that entry, a statement here would be
   * judged against a change the cluster may never hold, so it waits for the outcome first ({@link #awaitUnsettledPublications}),
   * bounded by the quorum timeout, and is refused, retryable, when the outcome is still unknown then. A committed entry lets it
   * run as usual, and one the log does not hold has quarantined the database by the time the wait ends, which refuses it.
   * <p>
   * The statement is analyzed only while the quarantine stands or such an outcome is pending, so every other request pays one map
   * read and one volatile read.
   */
  private void refuseDdlWhileASchemaChangeIsUnpublished(final String language, final String query) {
    final boolean quarantined = schemaChangeIsUnpublished();
    if (!quarantined && schemaSessions.unsettledPublications() == 0)
      return;
    if (!isLeader() || !isDdlOfAClient(language, query))
      return;
    // A command a schema callback issues runs inside a session its statement opened, after that statement waited
    if (!quarantined && !proxied.getFileManager().isRecordingChangesOnCurrentThread())
      awaitUnsettledPublications();
    if (quarantined || schemaChangeIsUnpublished())
      throw unpublishedSchemaChangeRefusal();
  }

  /**
   * Records the publication of a schema session that timed out once dispatched (issue #15257), and settles it once the log tells
   * what became of its entry: committed, it is forgotten, and the change stays as the one the cluster holds; truncated by a
   * leadership change, or past the point where anything can tell any more, this node holds a change the log does not, and the
   * database is quarantined like one whose entry was refused, so the resync replaces it with what the cluster holds. Never
   * throws: it runs in the session's last finally.
   */
  private void leaveUnsettled(final ArcadeStateMachine.PendingPublication publication) {
    try {
      schemaSessions.leaveUnsettled(publication);
      LogManager.instance().log(this, Level.WARNING,
          "The schema change on database '%s' timed out after its entry was dispatched: until the log tells whether it holds the "
              + "entry, schema statements on this leader wait for it and are refused as retryable (issue #15257)", null, getName());
      // After it is on record: a settlement that came first would find nothing to remove, and the record would stay for good
      publication.whenSettled(committed -> settlePublication(publication, committed));
    } catch (final Throwable t) {
      LogManager.instance().log(this, Level.SEVERE,
          "Could not follow the outcome of the schema change on database '%s' that timed out once dispatched", t, getName());
      settlePublication(publication, null);
    }
  }

  /** See {@link #leaveUnsettled}. Runs off the apply thread, which settles the publication. */
  private void settlePublication(final ArcadeStateMachine.PendingPublication publication, final Boolean committed) {
    try {
      final ArcadeStateMachine stateMachine = stateMachineOrNull();
      if (stateMachine != null)
        stateMachine.forgetPublication(publication);
      if (Boolean.TRUE.equals(committed))
        LogManager.instance().log(this, Level.INFO,
            "The schema change on database '%s' that timed out once dispatched was committed by the log: schema statements on "
                + "this leader are answered again (issue #15257)", null, getName());
      else if (proxied.isOpen())
        quarantineUnpublishedChange("schema change", new ReplicationException(committed == null ?
            "the entry publishing the schema change timed out once dispatched, and nothing can tell any more whether the log "
                + "holds it (issue #15257)" :
            "the entry publishing the schema change timed out once dispatched and was then truncated by a leadership change "
                + "(issue #15257)"), false);
    } catch (final Throwable t) {
      LogManager.instance().log(this, Level.SEVERE,
          "Could not settle the outcome of the schema change on database '%s' that timed out once dispatched", t, getName());
    } finally {
      // After the quarantine: a statement the settlement wakes finds it
      schemaSessions.settle(publication);
    }
  }

  /**
   * Waits, up to the quorum timeout, for the publications of the schema sessions that timed out once dispatched to settle (issue
   * #15257), and refuses the statement, retryable, when they outlast the wait. A publication registered with a state machine an
   * in-place restart has replaced since is settled by nothing any more: it is abandoned first, which quarantines the database.
   */
  private void awaitUnsettledPublications() {
    final ArcadeStateMachine stateMachine = stateMachineOrNull();
    if (stateMachine != null)
      for (final Object pending : schemaSessions.unsettledPublicationList())
        if (pending instanceof ArcadeStateMachine.PendingPublication publication && !publication.isSettled()
            && !stateMachine.expectsPublication(publication))
          publication.abandon();

    final long started = System.nanoTime();
    final boolean settled = schemaSessions.awaitPublicationsSettled(quorumTimeoutOrZero());
    final long waitedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started);
    if (settled) {
      HALog.log(this, HALog.DETAILED,
          "A DDL statement on database '%s' waited %dms for the outcome of a schema change that timed out once dispatched",
          getName(), waitedMs);
      return;
    }
    HALog.log(this, HALog.BASIC,
        "A DDL statement on database '%s' waited %dms for the outcome of a schema change that timed out once dispatched and gave "
            + "up; refusing it as retryable, since nothing says yet whether the cluster holds that change", getName(), waitedMs);
    throw unsettledSchemaChangeRefusal();
  }

  /**
   * Whether {@code failure} leaves the publishing entry of a schema session dispatched with its outcome unknown (issue #15257): a
   * {@link ReplicationDispatchedTimeoutException}, and not a {@link MajorityCommittedAllFailedException}, whose entry is committed.
   */
  // @VisibleForTesting
  static boolean isUnknownPublishOutcome(final Throwable failure) {
    return causeChainContains(failure, ReplicationDispatchedTimeoutException.class) && !isCommittedPublishFailure(failure);
  }

  /**
   * The refusal AFTER a DDL statement ran on this leader, for a statement the one before it could not stop (issue #14576): the
   * quarantine was not standing when it was admitted. Two orders put it there.
   * <ul>
   * <li>The statement waited for the schema session of another one, which then failed: it ran afterwards, found that session's
   * change in the schema and answered from it ({@code IF NOT EXISTS} re-checks under the schema lock, and answers as if it had seen
   * the object all along).</li>
   * <li>The statement met the change while its session was still publishing. The change is in the schema from the moment the
   * session's callback returns, long before its entry is accepted, and an existence check that takes no lock sees it. The statement
   * is answered at once, and only the end of that session can say whether the cluster will hold what it saw.</li>
   * </ul>
   * So a DDL statement that returns while a session of this database is still in flight waits for it
   * ({@link #awaitSchemaSessionsToSettle}), bounded by the quorum timeout, and the quarantine is read when the statement can no longer
   * be told from one that ran afterwards. It waits only for the sessions whose callback had begun when it returned: a session that
   * starts later cannot have put anything in front of it, so a stream of DDL from other clients cannot keep it waiting. A session
   * that is refused quarantines the database before its ticket is removed. The statement is answered when nothing was earned, and
   * refused, retryable, when something was: its client's retry is idempotent, and once the resync has landed it is judged against
   * the schema the cluster holds. A statement that did publish while the quarantine stands is refused too, which is the same cost:
   * an error for a change that exists, and a retry without {@code IF NOT EXISTS} then fails with "already exists".
   * <p>
   * The quarantine is not the whole outcome of a session, so the statement is also refused when any session ended without
   * publishing after it started ({@link SchemaSessionTracker#endedUnpublished}, read before it runs): a session whose entry timed out
   * once dispatched earns no quarantine, since the entry may still commit, and a resync can lift a quarantine before it is read
   * here. A concurrent session that failed for its own reasons costs a statement a retry, which only a failing schema change pays.
   * A statement that starts after such a session ended is held off before it runs instead, until the log tells what became of the
   * entry ({@link #refuseDdlWhileASchemaChangeIsUnpublished}, issue #15257).
   * <p>
   * A wait that ends without the session settling (the timeout, an interrupt) establishes nothing, and the statement is refused, retryable,
   * as well: a session can take several quorum timeouts to learn what became of its entry and to quarantine, so answering then would be
   * the acknowledgement this method exists to prevent. A statement that opens a session of its own meets the same wall in
   * {@link #acquireRecordingSession}, which gives up with a timeout.
   * <p>
   * Allocation-free and two volatile reads plus a map read when no session is in flight, none ended unpublished and nothing is
   * quarantined, which is every request of a healthy leader. A statement is analyzed only while one of them holds, and a script is a
   * DDL when any of its statements is.
   *
   * @return {@code result}, when it may be answered
   */
  private ResultSet refuseDdlAnsweredFromAnUnpublishedSchema(final String language, final String query, final ResultSet result,
      final boolean script, final long unpublishedBefore) {
    // A session of this very thread (a command a schema callback issues) is not waited for: it ends after this call returns.
    // The horizon is read before anything else, so the sessions waited for are those that had begun when the statement returned
    final boolean sessionInFlight = schemaSessions.inFlight() > 0 && !proxied.getFileManager().isRecordingChangesOnCurrentThread();
    final long horizon = sessionInFlight ? schemaSessions.horizon() : 0L;
    if (!sessionInFlight && schemaSessions.endedUnpublished() == unpublishedBefore && !schemaChangeIsUnpublished())
      return result;
    if (!isDdlOfAClient(language, query))
      return result;
    final boolean settled = !sessionInFlight || awaitSchemaSessionsToSettle(horizon);
    // A session that ended unpublished while the statement ran or waited is refused on that outcome, not on the quarantine alone:
    // a session whose entry timed out once dispatched earns no quarantine (the entry may still commit), and a resync can lift a
    // quarantine before it is read here. Either way nothing says the cluster holds what the statement found
    if (settled && schemaSessions.endedUnpublished() == unpublishedBefore && !schemaChangeIsUnpublished())
      return result;
    // Not answered, so not left open either
    result.close();
    // A script has run by now, the statements before its DDL included, and a retry would run them again: not retryable
    if (script)
      throw new CommandExecutionException("Database '" + getName() + "' held a schema change the cluster does not hold while this script ran: "
          + "its statements were executed and are not repeated automatically, check what it did before running it again");
    throw settled && schemaChangeIsUnpublished() ? unpublishedSchemaChangeRefusal() : unsettledSchemaChangeRefusal();
  }

  /**
   * A script that holds DDL waits for the schema sessions in flight BEFORE it runs, and is refused, retryable, when they outlast the wait:
   * refused after it ran, its statements ahead of the DDL (a record insert) would have committed and a client that retries the refusal
   * would run them again.
   */
  private void settleSchemaSessionsBeforeAScript(final String language, final String script) {
    if (!"sqlscript".equalsIgnoreCase(language) || schemaSessions.inFlight() == 0
        || proxied.getFileManager().isRecordingChangesOnCurrentThread())
      return;
    final long horizon = schemaSessions.horizon();
    if (isDdlOfAClient(language, script) && !awaitSchemaSessionsToSettle(horizon))
      throw unsettledSchemaChangeRefusal();
  }

  /**
   * Waits until no schema session with a ticket up to {@code horizon} is in flight, up to the quorum timeout. Sessions that began
   * after the horizon are not waited for, so a stream of later ones cannot keep the caller waiting.
   * <p>
   * The price is latency, and it is paid only by a DDL statement that returns while a session of the same database is running: it
   * waits for that session as a statement that opens a session of its own already does, and is refused, retryable, when the session
   * is still running at the timeout (a long index build, a replication that is stuck): nothing says yet what became of what the
   * statement found. The session signals its end ({@link SchemaSessionTracker#end}), so nothing polls. A session is ticketed only
   * once its callback runs under the database write lock, so the sessions waited for never need a lock: they are past it.
   * <p>
   * Only a client DDL statement waits (reads and record writes never reach here), and only while a session it could have met is in
   * flight, so a wire protocol's threads pile up here no more than they already do on {@link #acquireRecordingSession}, which a DDL
   * that opens a session of its own waits on with the same bound. Each wait is logged at {@link HALog#DETAILED} with how long it
   * took, and one that gives up at {@link HALog#BASIC}.
   *
   * @return {@code true} when every session up to the horizon has settled, {@code false} when the wait gave up or was interrupted
   */
  private boolean awaitSchemaSessionsToSettle(final long horizon) {
    final RaftHAServer raft = raftHAServer;
    final long timeout = raft != null ? raft.getQuorumTimeout() : 0L;
    final long started = System.nanoTime();
    final boolean settled = schemaSessions.awaitSettled(horizon, timeout);
    final long waitedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started);
    if (settled)
      HALog.log(this, HALog.DETAILED, "A DDL statement on database '%s' waited %dms for the schema changes in flight to settle",
          getName(), waitedMs);
    else
      HALog.log(this, HALog.BASIC,
          "A DDL statement on database '%s' waited %dms for a schema change still being published and gave up; refusing it as "
              + "retryable, since nothing says yet whether the cluster will hold what it found", getName(), waitedMs);
    return settled;
  }

  /** Whether this node holds a schema change of its own that the cluster refused to publish, and is waiting to be resynced for it. */
  private boolean schemaChangeIsUnpublished() {
    final RaftHAServer raft = raftHAServer;
    if (raft == null)
      return false;
    final ArcadeStateMachine stateMachine = raft.getStateMachine();
    return stateMachine != null && stateMachine.quarantineCause(getName()) == DivergenceCause.UNPUBLISHED_SCHEMA_CHANGE;
  }

  /**
   * Whether {@code query} is a client's DDL: not the node's own call, and a statement (or a script) that changes the schema. Asked only
   * while a quarantine stands or a session is in flight. A statement that does not parse fails here with its parse error, which is
   * the answer it gets when it runs.
   */
  private boolean isDdlOfAClient(final String language, final String query) {
    return !ProtocolContext.INTERNAL.equals(ProtocolContext.get())
        && proxied.getQueryEngineManager().getEngine(language, this).analyze(query).isDDL();
  }

  private NeedRetryException unpublishedSchemaChangeRefusal() {
    return new NeedRetryException("Database '" + getName() + "' holds a schema change on this server that the cluster refused to "
        + "publish, and this server will be resynced from the leader that takes over: a schema statement answered now would be "
        + "judged against a schema the cluster does not hold. Retry shortly, the retry goes to the leader that follows");
  }

  /**
   * A transaction that publishes an entry while this node holds a schema change the cluster refused to publish (issue #15256). Its
   * pages are computed against a copy no other node holds: the files the change created (a type's buckets, an index), the
   * dictionary entries it added, the page versions it moved. A follower skips the pages of a file it does not have and meets a
   * version gap on the others, and the resync that follows replaces this copy, so the write would be acknowledged and then held by
   * no node. The SQL DDL guards ({@link #refuseDdlWhileASchemaChangeIsUnpublished}) cannot see the routes that reach those files
   * without a DDL statement: the Java schema API ({@code getOrCreateDocumentType} finds the refused type and opens no session) and
   * an openCypher {@code CREATE}/{@code MERGE} of a label whose type exists only here. The commit is where they all meet.
   * <p>
   * Refused whoever commits, the node's own writers ({@link ProtocolContext#INTERNAL}: a server plugin, a scheduled job) included,
   * since their pages are computed against the same copy, and whatever this node's role: a follower holding the quarantine (a
   * restart inside a schema session) commits a client-managed transaction against it too. Retryable: the quarantine ends with the
   * leadership hand-off and the resync it asked for. One map read on every commit that publishes, none on one that does not.
   */
  private void refuseWriteWhileASchemaChangeIsUnpublished() {
    if (schemaChangeIsUnpublished())
      throw new NeedRetryException("Database '" + getName() + "' holds a schema change on this server that the cluster refused to "
          + "publish, and this server will be resynced: a transaction committed now would write pages computed against a copy no "
          + "other server holds, and the resync would discard it. The transaction was rolled back. Retry shortly, the retry goes "
          + "to the leader that follows");
  }

  private NeedRetryException unsettledSchemaChangeRefusal() {
    return new NeedRetryException("Database '" + getName() + "' has a schema change that is still being published, and what became of "
        + "it is not known yet: a schema statement answered now could be judged against a change the cluster does not hold. Retry "
        + "shortly");
  }

  /**
   * Whether {@code language} runs a script through {@link Database#execute}, which is SQL only. Whatever else is asked for is refused
   * by the engine, and is none of the guards' business.
   */
  private static boolean isSqlScriptLanguage(final String language) {
    return "sql".equalsIgnoreCase(language) || "sqlscript".equalsIgnoreCase(language);
  }

  /**
   * The two refusals of {@link #refuseDdlWhileASchemaChangeIsUnpublished} and {@link #refuseDdlAnsweredFromAnUnpublishedSchema}
   * around a script run through the deprecated {@code execute} entry points, which the engine runs as a {@code sqlscript} command.
   */
  private ResultSet executeScriptGuarded(final String language, final String script, final Supplier<ResultSet> execution) {
    if (!isSqlScriptLanguage(language))
      return execution.get();
    final long unpublishedBefore = schemaSessions.endedUnpublished();
    refuseDdlWhileASchemaChangeIsUnpublished("sqlscript", script);
    settleSchemaSessionsBeforeAScript("sqlscript", script);
    return refuseDdlAnsweredFromAnUnpublishedSchema("sqlscript", script, execution.get(), true, unpublishedBefore);
  }

  /** The schema sessions of this database that have begun and whose outcome is not settled yet (a gauge for the tests). */
  // @VisibleForTesting
  int schemaSessionsInFlight() {
    return schemaSessions.inFlight();
  }

  /** The publications of schema sessions that timed out once dispatched and are not settled yet (issue #15257, for the tests). */
  // @VisibleForTesting
  int unsettledSchemaPublications() {
    return schemaSessions.unsettledPublications();
  }

  /**
   * Refuses a CLIENT request on this database while its directory is being replaced from the leader's snapshot
   * (issue #8363), with a {@link NeedRetryException} - what every wire protocol already answers as retryable (HTTP
   * 503, Bolt {@code TransientError}, gRPC {@code ABORTED}, ...), not the {@code DatabaseIsClosedException} a client
   * would otherwise meet at the swap.
   * <p>
   * <b>Why here.</b> Every protocol's request reaches the database through this wrapper, including the sessions that
   * hold on to it for their whole life - a Bolt session, a Postgres connection, a gRPC transaction - which the
   * readiness gate of issue #7519 cannot reach: that one only stops an orchestrator routing NEW connections to the
   * node. The node-wide {@code snapshotInstallInProgress} 503 covers neither the download (it opens only around the
   * swap at the end) nor anything but HTTP, and widening it to the download would refuse every database on the
   * node for minutes on an ordinary resync. This refuses one database, for exactly as long as it is being replaced.
   * <p>
   * <b>What "being replaced" means.</b> Either of two registries says so:
   * <ul>
   *   <li>{@link SnapshotInstaller#isInstallInFlight(String)} - an install of this directory is running, from
   *       before its download to the end of its swap. Every driver goes through that one method: the bootstrap
   *       installs, the operator resync ({@code POST /api/v1/cluster/resync}), the leader-driven full resync, the
   *       reconciler and the forced-snapshot arm of an install-database entry. For each, what is on disk for the
   *       length of the download is a copy the cluster has decided to discard.</li>
   *   <li>{@link ArcadeStateMachine#isBootstrapInstallInFlight(String)} - the first-formation bootstrap holds the
   *       database, which also covers the gap between a failed bootstrap download and the retry it scheduled, when
   *       no install is registered above.</li>
   * </ul>
   * The start of the bootstrap window is refused too (issue #8368): {@link ArcadeStateMachine#isBootstrapPassPending}
   * says a first-formation pass has announced it is deciding on this database and has not settled it here yet, so
   * the copy on disk may be the one it is about to reject.
   * <p>
   * <b>Clients only.</b> The engine's own paths go through these same objects - the apply thread, the install
   * itself (which reopens the database at the end of its swap), the reconciler, the health monitor - and refusing
   * them would turn the replacement into a divergence. What tells them apart is {@link ProtocolContext}: every wire
   * listener tags its request threads with its protocol and clears the tag afterwards, and everything else reads
   * {@link ProtocolContext#INTERNAL}. {@link SnapshotInstaller#install} re-tags its own thread INTERNAL for its
   * duration, because the operator resync runs it on the HTTP worker that received the request.
   * <p>
   * <b>Why the record mutators carry no gate of their own.</b> {@code createRecord}, {@code updateRecord},
   * {@code deleteRecord} and a document's {@code save()} need an active transaction, and this wrapper installs itself
   * as the proxied database's {@code wrappedDatabaseInstance}, so every transaction - an explicit one, a
   * {@code transaction(...)} block, or the implicit one {@code LocalDatabase.checkTransactionIsActive} opens - begins
   * and commits through {@link #begin()} and {@link #commit()} here, both gated. Anything that changes that routing
   * has to gate the mutators instead.
   * <p>
   * Allocation-free and a map read or two when nothing is being replaced, which is every request on a healthy node.
   */
  private void refuseClientWhileDirectoryIsReplaced() {
    final RaftHAServer raft = raftHAServer;
    if (raft == null)
      return;
    final ArcadeStateMachine stateMachine = raft.getStateMachine();
    final boolean anyInstall = SnapshotInstaller.hasInstallsInFlight();
    // Each read once: the answers decide the refusal and then pick its message, and a hold that lapses in between must
    // not turn a refusal decided here into a request served against the copy. Both are an empty-map check on a
    // healthy node.
    final boolean passPending = stateMachine != null && stateMachine.isBootstrapPassPending(getName());
    final boolean bootstrapInstall = stateMachine != null && stateMachine.isBootstrapInstallInFlight(getName());
    // Issue #11281: a copy a crash left torn is quarantined and waits for its resync; until it lands it must not answer.
    final DivergenceCause quarantine = stateMachine != null ? stateMachine.quarantineCause(getName()) : null;
    final boolean tornCopy = quarantine != null && quarantine.isLocalCopyUntrustworthy();
    if (!anyInstall && !passPending && !bootstrapInstall && !tornCopy)
      return;
    if (ProtocolContext.INTERNAL.equals(ProtocolContext.get()))
      return;
    if ((anyInstall && SnapshotInstaller.isInstallInFlight(getDatabasePath())) || bootstrapInstall)
      throw new NeedRetryException("Database '" + getName() + "' is being replaced on this server from the leader's "
          + "snapshot: the copy on disk is one the cluster has decided to discard, so it cannot serve this request. "
          + "Retry shortly, or send the request to another server of the cluster");
    // Issue #11281: the copy on disk is torn and the resync that replaces it is pending or running.
    if (tornCopy)
      throw new NeedRetryException("Database '" + getName() + "' is quarantined on this server because its local copy may be "
          + "incomplete (" + quarantine.getDescription() + ") and is waiting to be re-installed from the leader. Retry "
          + "shortly, or send the request to another server of the cluster");
    // Issue #8368: the start of the same window, before the baseline reaches this node.
    if (passPending)
      throw new NeedRetryException("Database '" + getName() + "' cannot serve this request yet: the cluster's "
          + "first-formation bootstrap is still deciding whether the copy on this server is the one the cluster keeps. "
          + "Retry shortly, or send the request to another server of the cluster");
  }

  private void waitForReadConsistency() {
    if (raftHAServer == null)
      return;

    final ReadConsistencyContext ctx = READ_CONSISTENCY_CONTEXT.get();
    if (ctx == null)
      return;

    final Database.READ_CONSISTENCY consistency = ctx.consistency();
    if (consistency == null || consistency == Database.READ_CONSISTENCY.EVENTUAL)
      return;

    // Scoped to THIS database: a snapshot install that gave up on one database publishes a read floor for it
    // alone, and the healthy co-located databases must keep serving unclamped reads (issue #6760).
    if (consistency == Database.READ_CONSISTENCY.READ_YOUR_WRITES) {
      if (!isLeader() && ctx.readAfterIndex() >= 0) {
        // A bookmark already applied here needs no wait, so membership only matters for one still ahead of this node.
        if (raftHAServer.getTrustedAppliedIndex(getName()) < ctx.readAfterIndex()) {
          refuseReadWhileRemovedFromConfiguration(consistency);
          // Refused at once if this node is removed while waiting (issue #9606)
          raftHAServer.waitForAppliedIndexForRead(getName(), ctx.readAfterIndex(), consistency);
          // Removed while waiting: the wait gave up short of the bookmark, and serving now would hand back data missing
          // the write the bookmark names, from a node that will never catch up. A member that timed out keeps the
          // documented degrade-to-EVENTUAL contract. The applied index is read again on purpose: the one above predates the
          // wait, so deduplicating the two reads would refuse every read that caught up.
          if (raftHAServer.getTrustedAppliedIndex(getName()) < ctx.readAfterIndex())
            refuseReadWhileRemovedFromConfiguration(consistency);
        }
      }
    } else if (consistency == Database.READ_CONSISTENCY.LINEARIZABLE) {
      refuseReadWhileRemovedFromConfiguration(consistency);
      // A read index that could not be obtained, a leadership lost under the read and a local apply that timed out are
      // ReplicationExceptions, which the HTTP layer answers 500 "Internal error". Nothing was served and the same read
      // can succeed on the next try, so the caller is told to retry (503). Not a NeedRetryException: the transaction an
      // HTTP request runs in retries those in place, and every attempt would wait the quorum timeout again
      try {
        if (isLeader())
          raftHAServer.ensureLinearizableRead(getName());
        else
          raftHAServer.ensureLinearizableFollowerRead(getName());
      } catch (final ReplicationException e) {
        throw new ReadConsistencyNotConfirmedException(
            "A LINEARIZABLE read of database '" + getName() + "' could not be confirmed against the quorum: " + e.getMessage(), e);
      }
    }
  }

  /**
   * Refuses a READ_YOUR_WRITES read whose bookmark this node has not applied, or any LINEARIZABLE read, retryably, while
   * this node is no longer a member of the Raft configuration (issue #9590, the read side of #9510).
   * <p>
   * A removed node's division stays open and receives no more appends, so the index such a read waits for is never
   * applied here: READ_YOUR_WRITES waited the whole quorum timeout and then degraded to EVENTUAL, serving data missing
   * the write the bookmark names, and LINEARIZABLE failed only at the timeout. Refused at once, the client retries on a
   * member of the cluster. EVENTUAL reads promise nothing about recency and are still served.
   */
  private void refuseReadWhileRemovedFromConfiguration(final Database.READ_CONSISTENCY consistency) {
    if (raftHAServer.isRemovedFromConfiguration())
      throw AppliedIndexWaits.readRefusedWhileRemovedFromConfiguration(getName(), consistency);
  }

  @Deprecated
  @Override
  public ResultSet execute(final String language, final String script, final Object... args) {
    refuseClientWhileDirectoryIsReplaced();
    return executeScriptGuarded(language, script, () -> proxied.execute(language, script, args));
  }

  @Deprecated
  @Override
  public ResultSet execute(final String language, final String script, final Map<String, Object> args) {
    refuseClientWhileDirectoryIsReplaced();
    return executeScriptGuarded(language, script, () -> proxied.execute(language, script, server.getConfiguration(), args));
  }

  @Override
  public <RET> RET executeInReadLock(final Callable<RET> callable) {
    return proxied.executeInReadLock(callable);
  }

  @Override
  public <RET> RET executeInWriteLock(final Callable<RET> callable) {
    return proxied.executeInWriteLock(callable);
  }

  @Override
  public <RET> RET executeLockingFiles(final Collection<Integer> fileIds, final Callable<RET> callable) {
    return proxied.executeLockingFiles(fileIds, callable);
  }

  @Override
  public void setDataEncryption(DataEncryption encryption) {
    DatabaseInternal.super.setDataEncryption(encryption);
  }

  @Override
  public boolean isReadYourWrites() {
    return proxied.isReadYourWrites();
  }

  @Override
  public Database setReadYourWrites(final boolean value) {
    proxied.setReadYourWrites(value);
    return this;
  }

  @Override
  public Database setTransactionIsolationLevel(final TRANSACTION_ISOLATION_LEVEL level) {
    return proxied.setTransactionIsolationLevel(level);
  }

  @Override
  public TRANSACTION_ISOLATION_LEVEL getTransactionIsolationLevel() {
    return proxied.getTransactionIsolationLevel();
  }

  @Override
  public Database setUseWAL(final boolean useWAL) {
    return proxied.setUseWAL(useWAL);
  }

  @Override
  public Database setWALFlush(final WALFile.FlushType flush) {
    return proxied.setWALFlush(flush);
  }

  @Override
  public boolean isAsyncFlush() {
    return proxied.isAsyncFlush();
  }

  @Override
  public Database setAsyncFlush(final boolean value) {
    return proxied.setAsyncFlush(value);
  }

  @Override
  public boolean isOpen() {
    return proxied.isOpen();
  }

  @Override
  public boolean isFencedForRecovery() {
    return proxied.isFencedForRecovery();
  }

  @Override
  public String toString() {
    return proxied.toString() + "[" + server.getServerName() + "]";
  }

  @Override
  public <RET> RET recordFileChanges(final Callable<Object> callback) {
    if (!isLeader())
      throw schemaChangesNeedTheLeader();

    // A recording session already open ON THIS THREAD means we are nested inside our own DDL or
    // compaction session (schema DDL nests routinely: the outer callback creates the type, an inner one
    // creates its buckets). The outer frame captures these file changes and ships them, so delegating is
    // correct. A session owned by ANOTHER thread carries no such promise, which is why the bare
    // "is a session open?" test cannot decide this - see acquireRecordingSession (#5728). The ownership
    // question is asked of this database's own FileManager rather than of isSchemaCommitThread, which is
    // static and would also answer yes for a thread nested in a DIFFERENT database's session.
    if (proxied.getFileManager().isRecordingChangesOnCurrentThread())
      return proxied.recordFileChanges(callback);

    // Issue #15256: a new session's entry carries this node's schema, the change the cluster refused included, to followers that
    // hold none of its files. Refused before it changes anything, whoever asks: the Java schema API and an openCypher label that
    // creates its type reach here without a statement the DDL guards could recognise
    if (schemaChangeIsUnpublished())
      throw unpublishedSchemaChangeRefusal();

    // Issue #9547: a freshly elected leader is a few applies away from ready. Wait for that here, BEFORE claiming the
    // recording session, so the wait does not hold off every other DDL and compaction on this database. The binding
    // itself happens under the session below, which is what makes it exclusive per database, and re-checks readiness
    // without waiting.
    awaitLeaderReady();

    // On the leader, record file changes and send them via Raft immediately
    // (like the legacy HA system) so replicas have the files before WAL pages arrive
    acquireRecordingSession();

    // Claiming the session can take seconds under contention, so leadership is re-checked afterwards:
    // running the callback on a node that became a follower in the meantime would apply the schema change
    // there and propose nothing, the same divergence this fix exists to prevent, just from the other end.
    if (!isLeader()) {
      proxied.getFileManager().stopRecordingChanges();
      throw schemaChangesNeedTheLeader();
    }

    // Issue #15256, asked again once the session is held: a session that failed while this caller waited for it quarantines
    // before it releases the recording session, so the check above, made before the wait, did not see it
    if (schemaChangeIsUnpublished()) {
      proxied.getFileManager().stopRecordingChanges();
      throw unpublishedSchemaChangeRefusal();
    }

    final long schemaVersionBefore = proxied.getSchema().getEmbedded().getVersion();

    // Capture schema changes, then send via Raft after releasing the write lock
    final Map<Integer, String> addFiles = new HashMap<>();
    final Map<Integer, String> removeFiles = new HashMap<>();
    String serializedSchema = "";

    // Clear thread-local WAL buffers so any commits inside the callback are captured fresh,
    // and mark THIS thread as the schema-commit thread so commit() buffers rather than replicates.
    // The flag is saved and restored rather than removed on the way out: it is static, so a session on
    // another database opened from inside an outer callback would otherwise clear the outer frame's mark,
    // and the outer callback's remaining commits would ship separate TX_ENTRYs instead of riding its
    // SCHEMA_ENTRY - the ordering hazard of issue #4083.
    final Boolean outerSchemaCommitThread = isSchemaCommitThread.get();
    // Saved and restored for exactly the reason the mark above is: a session opened on ANOTHER database from
    // inside this callback must not take over this one's instalment bookkeeping (issue #6136).
    final SchemaInstalmentState outerInstalments = schemaInstalments.get();
    final SchemaInstalmentState instalmentState = new SchemaInstalmentState();
    schemaWalBuffer.get().clear();
    schemaBucketDeltaBuffer.get().clear();
    isSchemaCommitThread.set(Boolean.TRUE);
    schemaInstalments.set(instalmentState);
    instalmentState.watermark = RefusedBeforePublishingException.Watermark.ofCurrentThread(proxied.getDatabasePath());

    // Exclusive on the cluster for the whole session (issue #7438). The session publishes its pages locally before its
    // SCHEMA_ENTRY is appended, and the write lock keeps out this leader's own writers but not a replica's: an entry
    // accepted in between would claim the same page versions as the DDL's embedded WAL. Ended in the finally below,
    // after the final entry is committed and applied, which is when the log carries the DDL's versions itself.
    ArcadeStateMachine exclusiveOn = null;

    // Set only once the session's FINAL entry has gone out. Everything an instalment shipped before that is
    // delivery-only, so leaving this false is what tells the finally block that the followers are holding an
    // abandoned prefix and it has to be retired - see retireAbandonedInstalments (issue #6136).
    boolean published = false;

    // The term this session is bound to (issue #9547), or below zero while it is bound to none.
    long sessionTerm = NOT_A_READY_LEADER;

    // Issue #9558: what the finally block needs to tell a session that left a change on this node only from one that did
    // not. The failure the session ends with, and whether it ended in the callback or after it: past the callback, every
    // failure that stops the final entry leaves the callback's change unpublished here.
    Throwable sessionFailure = null;
    boolean callbackReturned = false;
    // Set once the session registered itself as a commit in flight (issue #10881), so the finally below ends it exactly once
    final boolean[] sessionInFlight = { false };
    // Set once the session told its marker it is open (issue #14592), so the finally below ends it exactly once
    boolean sessionMarked = false;
    // The ticket of this session once its callback runs (issue #14576), zero until then: see SchemaSessionTracker
    final long[] schemaSessionTicket = { 0L };
    // The publication of this session when its entry was dispatched and its outcome is unknown (issue #15257), see leaveUnsettled
    ArcadeStateMachine.PendingPublication unsettledPublication = null;

    try {
      // Before the callback allocates a single file id (issue #9547): see bindSchemaSessionToTerm. The wait for
      // readiness already happened above, outside the session. Inside the try, like the exclusive window below, so
      // whatever follows the binding unwinds through the finally that ends it - a binding left behind would vouch for a
      // later resend in the same term.
      sessionTerm = bindSchemaSessionToTerm();
      if (sessionTerm == NOT_A_READY_LEADER) {
        if (!isLeader())
          throw schemaChangesNeedTheLeader();
        throw new NeedRetryException("Database '" + getName() + "': this server was elected leader but has not applied "
            + "every entry committed before its term yet (waited up to " + quorumTimeoutOrZero()
            + " ms), so a schema change cannot allocate file ids safely right now. Please retry");
      }
      // Before the callback changes a file: a process that ends inside the session leaves a copy no entry accounts for, and the
      // next start quarantines it on the strength of this marker (see SchemaSessionMarker). Before the wait below, too: a
      // commit it waits for cannot remove the marker of an open session
      sessionMarked = true;
      schemaSessionMarker.sessionOpened();

      // Issue #12098: the commits that passed the gate before this session opened end first, while no writer is queued ahead
      // of the shared lock they re-enter to conclude. Their entries then apply ahead of the exclusive window below, too.
      // Issue #15660: refused, retryably and with nothing changed, when they do not
      awaitCommitsPastRecordingSessionGate();

      // Inside the try so a refusal to start (entries still in flight) unwinds through the finally like any failure.
      exclusiveOn = beginLeaderExclusive();
      // Issue #10881: the callback runs under the write lock, where LocalDatabase.recordFileChanges has just checked the write
      // refusal, and the entry that makes the change durable is shipped below, after the lock is released. Registered from
      // inside the lock, so a restore claiming the database waits for this session to publish rather than swapping its
      // target away under a schema change the caller is about to be told succeeded. Ended in the finally below.
      final ArcadeStateMachine drainedOn = exclusiveOn;
      final RET result = proxied.recordFileChanges(() -> {
        // Issue #15660: asked under the write lock, which no commit can pass its phase 1 against, and before anything changes
        awaitPublicationOfPreparedCommits(drainedOn);
        // Issue #14576: from here the change can be seen by a statement of another client, which then waits for this ticket.
        // Settled in the last finally below, after the quarantine this session may earn. Taken under the write lock, so a
        // statement waiting for it never waits for a session that still needs a lock
        schemaSessionTicket[0] = schemaSessions.begin();
        proxied.beginCommitInFlight();
        sessionInFlight[0] = true;
        return callback.call();
      });
      callbackReturned = true;

      // Issue #9555: an instalment of this session was definitely refused, and the callback went on as if it had not (it
      // swallowed the exception, or a caller between it and the instalment did). That instalment's files were already
      // folded into shippedFiles, so the final entry below would leave them out and publish a change the followers
      // cannot apply. The session is failed instead, which sends the finally block into the quarantine.
      if (instalmentState.refusal != null)
        throw instalmentState.refusal;

      // Capture file changes
      final List<FileManager.FileChange> fileChanges = proxied.getFileManager().getRecordedChanges();
      final boolean schemaChanged = proxied.getSchema().getEmbedded().isDirty() ||
          schemaVersionBefore < 0 || proxied.getSchema().getEmbedded().getVersion() != schemaVersionBefore;

      if (fileChanges != null)
        for (final FileManager.FileChange c : fileChanges) {
          if (c.create)
            addFiles.put(c.fileId, c.fileName);
          else
            removeFiles.put(c.fileId, c.fileName);
        }

      reconcileInstalmentFiles(instalmentState.shippedFiles, addFiles, removeFiles);

      // Issue #9762: the files a type rename moved inside this session. A follower moves the same files before it
      // loads the schema below, which names them by their new names.
      final Map<Integer, String> renameFiles = proxied.getFileManager().getRecordedRenames();

      // Issue #6989: ship what the DDL changed rather than the whole schema document, when the cluster is
      // configured for it and the cached base is still what the followers hold. schemaDeltaFor() returns null
      // whenever either is not true, and then the whole document goes out exactly as before.
      final JSONObject fullSchema = schemaChanged ? proxied.getSchema().getEmbedded().toJSON() : null;
      final SchemaDelta.Payload schemaDelta = fullSchema != null ? schemaDeltaFor(fullSchema) : null;
      if (fullSchema != null && schemaDelta == null)
        serializedSchema = fullSchema.toString();

      // Collect any WAL entries buffered by commit() calls that occurred inside the callback
      final List<byte[]> walEntries = new ArrayList<>(schemaWalBuffer.get());
      final List<Map<Integer, Integer>> bucketDeltas = new ArrayList<>(schemaBucketDeltaBuffer.get());
      schemaWalBuffer.get().clear();
      schemaBucketDeltaBuffer.get().clear();
      // Issue #10569: the pages of files this session created and dropped again go nowhere - no node is told to create them
      dropWalOfCancelledFiles(proxied.getFileManager().getCancelledCreates(), walEntries, bucketDeltas);

      // Send schema changes via Raft so replicas have the files before WAL pages arrive.
      // Embedded walEntries carry the initial page writes (e.g. index root pages) so
      // replicas apply them immediately after creating the files - in the correct order.
      //
      // walEntries must be part of this condition. commit() above already ran commit2ndPhase, so the
      // pages are on the leader; this buffer holds the ONLY copy that can reach a follower, and the
      // finally block clears it. A callback that writes records without creating a file or moving the
      // schema version would otherwise leave followers trailing by exactly those page versions, and the
      // next ordinary transaction touching one of those pages fails on them with WALVersionGapException,
      // marking the database diverged. The sibling runWithCompactionReplication guards the same buffers
      // with walEntries.isEmpty() included.
      // ... and unconditionally once an instalment went out: those entries are all marked as delivery-only, so
      // the session's final entry is the only thing that publishes the change. Leaving it out because nothing was
      // left to say would strand the followers on a half-delivered state they never reload from.
      final int shippedInstalments = instalmentState.instalments;
      if (!addFiles.isEmpty() || !removeFiles.isEmpty() || !renameFiles.isEmpty() || schemaChanged
          || !walEntries.isEmpty() || shippedInstalments > 0) {
        // A failure here leaves the callback's change on this node only, and the finally block quarantines the database
        // once the session is wound down (issue #9555 for a refusal, #9558 for an entry too large to split or a broker
        // that is gone). A ReplicationDispatchedTimeoutException is left alone there: that entry may still commit.
        final RaftHAServer raft = requireRaftServer();
        // Issue #15257: the publication the log settles for this session, registered BEFORE the entry is dispatched so an apply
        // that races a timeout is not missed (the mechanism of issue #11240). Forgotten once the entry is accepted or refused;
        // one whose outcome stays unknown is left behind instead, see leaveUnsettled
        final ArcadeStateMachine publicationStateMachine = stateMachineOrNull();
        final ArcadeStateMachine.PendingPublication publication = publicationStateMachine != null ?
            publicationStateMachine.expectPublication(getName(), sessionTerm) : null;
        if (publication != null) {
          if (schemaDelta != null)
            publication.identify(schemaDelta);
          else
            publication.identify(serializedSchema);
        }
        try {
          RaftHAServer.requireTransactionBroker(raft).replicateSchema(getName(), serializedSchema, addFiles, removeFiles,
              walEntries, bucketDeltas, Collections.emptyList(), Collections.emptyList(), schemaDelta, renameFiles,
              () -> instalmentState.delivered = true);
        } catch (final RuntimeException e) {
          if (publication != null && isUnknownPublishOutcome(e))
            unsettledPublication = publication;
          throw refusedBeforePublishing(instalmentState, e);
        } finally {
          if (publication != null && unsettledPublication != publication)
            publicationStateMachine.forgetPublication(publication);
        }
        // Set HERE, not after the logging below: the change is published the moment that call returns, and a
        // diagnostic that threw would otherwise send the finally block into retireAbandonedInstalments to report a
        // divergence that does not exist. Harmless for on-disk state - the compensation only ever targets files
        // this node no longer has, and it still has them - but it would put an operator on a phantom hunt.
        //
        // Assigned a SECOND time after this block, and neither assignment is redundant: this one covers a throw
        // between here and there, the other covers the path where this block is not entered at all.
        published = true;

        // Deliberately BELOW the assignment above, for the reason it documents: this only records what the
        // followers now hold so the NEXT change can be diffed against it (issue #6989), and it must not be able
        // to send the finally block hunting a divergence that did not happen. It runs after the entry has gone
        // out for the converse reason - an entry that threw on its way to the log did not move the followers, so
        // the base must not advance past it.
        if (fullSchema != null)
          rememberReplicatedSchema(fullSchema, schemaDelta == null ? serializedSchema.length() : -1);

        HALog.log(this, HALog.DETAILED,
            "Schema changes replicated via Raft: addFiles=%d, removeFiles=%d, renameFiles=%d, schemaChanged=%s, "
                + "schemaPayload=%s, embeddedWalEntries=%d, instalments=%d",
            addFiles.size(), removeFiles.size(), renameFiles.size(), schemaChanged,
            schemaDelta != null ?
                "delta of " + schemaDelta.deltaJson().length() + " chars" :
                "document of " + serializedSchema.length() + " chars",
            walEntries.size(), shippedInstalments);

        // The document, not the payload: with a delta the payload is not a schema document at all, and the
        // #4083 cross-reference below is about the schema being published, not about how it is encoded. Only
        // reached at DETAILED, so the render this costs is one an operator asked for.
        if (HALog.isEnabled(HALog.DETAILED))
          logSchemaPayloadDiagnostics("recordFileChanges",
              fullSchema != null ? fullSchema.toString() : serializedSchema, addFiles, removeFiles);
      }

      // The SECOND of the two assignments (see the one inside the block above). This one covers the path where the
      // block was not entered at all: there was nothing to say, which can only happen when no instalment went out
      // either - an instalment forces the condition - so there is nothing for the compensation to do.
      //
      // ADDING CODE ABOVE THIS LINE: everything between the first assignment and here is code that can throw AFTER
      // the change has already been published, and this flag is what decides whether the finally block goes on to
      // retire the instalments' files. Decide deliberately which side of it your code belongs on rather than
      // dropping it in above.
      published = true;

      // Issue #6144: one INFO line for a session that had to ship incrementally, so the common case is visible with
      // no metrics backend at all and without first turning on detailed HA logging - which, for a stall, means
      // reproducing it. Only sessions that shipped print anything, so an ordinary DDL stays silent. Deliberately
      // BELOW the assignment above: it is a diagnostic, and one that threw before it would send the finally block
      // into retiring files that are in fact published.
      if (shippedInstalments > 0)
        LogManager.instance().log(this, Level.INFO,
            "Schema session on database '%s' shipped its WAL in %d instalment(s) totalling %d ms, each of them a "
                + "quorum round trip taken with the database write lock held (every writer on this database waits "
                + "them out). Lower arcadedb.ha.appendBufferSize multiplies them, raising it makes each one bigger",
            null, getName(), shippedInstalments, instalmentState.elapsedMs);

      return result;
    } catch (final Throwable t) {
      sessionFailure = t;
      throw t;
    } finally {
      // Released last and in a finally of its own: this cleanup must not be able to leave the registration open, which is
      // silent and permanent (every replica write to the database is refused until the node restarts). It stays open
      // through the retire submit above, which still belongs to the exclusive operation.
      try {
        if (!published) {
          // Asked BEFORE the retirement and before the buffers are cleared below: what the callback committed here and
          // never shipped is read off the buffered WAL itself (issue #9558).
          final Throwable unpublished = unpublishedSchemaChange(instalmentState, sessionFailure, callbackReturned);
          retireAbandonedInstalments(instalmentState);
          // After the retirement, which still needs the session bound to submit its own entry, and before the session
          // is released, so no other session on this database can start from the diverged state first (issue #9555).
          // Cheap to do while the session is held: the quarantine is an in-memory mark plus one small file write, and
          // the resync and the leadership hand-off it requests are both submitted to executors rather than run here.
          if (unpublished != null)
            quarantineUnpublishedChange("schema change", unpublished, false);
        }
        if (outerSchemaCommitThread == null)
          isSchemaCommitThread.remove();
        else
          isSchemaCommitThread.set(outerSchemaCommitThread);
        if (outerInstalments == null)
          schemaInstalments.remove();
        else {
          // The WAL buffers are STATIC thread-locals shared with the outer frame, and the lines below clear them.
          // The outer frame's byte count must not go on describing WAL that is no longer there, or its next
          // threshold test would fire against a buffer that no longer holds what the count claims. Zeroing it keeps
          // the counter and the buffer telling the same story.
          //
          // NOTE this does not make a nested session on ANOTHER database safe - the outer frame's buffered WAL is
          // destroyed by that clear, which is a pre-existing property of sharing one static buffer and is why
          // isSchemaCommitThread is saved and restored around it. Nothing in the index-rebuild path nests that way.
          outerInstalments.bufferedBytes = 0;
          schemaInstalments.set(outerInstalments);
        }
        schemaWalBuffer.get().clear();
        schemaBucketDeltaBuffer.get().clear();
        try {
          // After the retirement above, which submits an entry of its own and must still find the session bound, and
          // before the recording session is released: the next session on this database can bind the same term, and
          // ending this binding after it would end that one (issue #9547).
          unbindSchemaSession(sessionTerm);
        } finally {
          try {
            // After the quarantine above: a session that left an unpublished change has put it on record by now. The marker
            // stays while schema.json is unsaved, see isSchemaSessionMarkerStillOwed
            if (sessionMarked)
              schemaSessionMarker.sessionEnded(schemaSessionMarkerStillOwed);
          } finally {
            proxied.getFileManager().stopRecordingChanges();
            // The compactions this schema change kept from swapping, which an open session would skip (issue #14339)
            proxied.scheduleRefusedCompactions();
          }
        }
      } finally {
        try {
          endLeaderExclusive(exclusiveOn);
        } finally {
          // Last: the session's entry is published, or the session failed and was wound down, either way nothing of it is
          // still on its way to the cluster (issue #10881)
          try {
            if (sessionInFlight[0])
              proxied.endCommitInFlight();
          } finally {
            // Before the ticket ends: no statement may find this session settled and its unknown outcome not on record (issue
            // #15257)
            if (unsettledPublication != null)
              leaveUnsettled(unsettledPublication);
            // After the quarantine above: a DDL that waits for this ticket then finds the quarantine (issue #14576)
            if (schemaSessionTicket[0] != 0L)
              schemaSessions.end(schemaSessionTicket[0], published);
          }
        }
      }
    }
  }

  @Override
  public boolean limitsSchemaDocumentSize() {
    return raftHAServer != null;
  }

  @Override
  public String refuseSchemaDocumentSize(final long size, final long growth, final long sizeBefore, final boolean publishes) {
    final RaftHAServer raft = raftHAServer;
    final RaftTransactionBroker broker = raft != null ? raft.getTransactionBroker() : null;
    if (broker == null || !isLeader())
      // Nothing is published from here: the session reports it
      return null;

    final long entryCap = broker.maxEntrySize();
    final long after = size + growth;
    final long limit = maxSchemaDocumentSize(entryCap);
    if (growth > 0L && after > limit && after > sizeBefore)
      return schemaDocumentRefusal(after, limit);
    // A document over what one entry carries, written before the limit or under a larger entry size: only a delta can publish it
    if (publishes && after > maxPublishableSchemaDocumentSize(entryCap) && !baseIsUsable(schemaDeltaEnabled(), lastReplicatedSchema != null,
        lastReplicatedSchemaTerm, currentRaftTerm()))
      return schemaDocumentRefusal(after, maxPublishableSchemaDocumentSize(entryCap));
    return null;
  }

  private String schemaDocumentRefusal(final long size, final long limit) {
    return "Schema change refused: the schema document of database '" + getName() + "' would take " + size + " bytes, above the maximum of "
        + limit + " bytes the servers of the cluster can replicate. Remove what the schema does not need, or raise "
        + "arcadedb.ha.appendBufferSize - and with it arcadedb.ha.writeBufferSize, which must stay >= appendBufferSize + 8 bytes";
  }

  /**
   * The size a schema change may not grow the schema document past. The whole document has to fit one Raft entry whatever the change was
   * sent as: the first change of a new leader and every compaction send it whole. The rest of the entry is left to what goes with it
   * (the file maps, the last slices of the sealed stores) and to what a change adds beyond its estimate.
   */
  // @VisibleForTesting
  static long maxSchemaDocumentSize(final long entryCap) {
    return entryCap - entryCap / 4;
  }

  /** The largest schema document one Raft entry is taken to carry, its header and its file maps aside. */
  // @VisibleForTesting
  static long maxPublishableSchemaDocumentSize(final long entryCap) {
    return entryCap - entryCap / 16;
  }

  /**
   * Whether the marker of a schema session must outlive it (issue #14592). A DDL run inside a transaction (every HTTP command is
   * one) postpones the save of schema.json to the end of that transaction (issue #8635), which is AFTER the entry is published: a
   * leader that dies in between keeps a file that lacks a change the log commits, and the replay after its restart takes the entry
   * for one this copy already applied. Writing the file before publishing would write it once per DDL instead of once per
   * transaction, so the marker stays instead while the schema is unsaved, and the save that writes it removes it: a crash in
   * between quarantines the copy, which is re-installed from the cluster. A quarantine already on record says the same and more,
   * but only once it is on disk: its write is best effort, and until it took the marker is all a restart has to read, whether
   * the schema is saved or not (issue #15900).
   */
  private boolean isSchemaSessionMarkerStillOwed() {
    final LocalSchema schema = embeddedSchemaOrNull();
    // A database closed under the caller says nothing about its schema file: the marker stays, the safe side
    return schema == null || isSchemaSessionMarkerStillOwed(schema);
  }

  private boolean isSchemaSessionMarkerStillOwed(final LocalSchema schema) {
    final ArcadeStateMachine stateMachine = stateMachineOrNull();
    if (stateMachine != null && stateMachine.quarantineCause(getName()) != null)
      return !stateMachine.appliedIndexes.isQuarantineOnDisk(getName());
    return schema.isDirty();
  }

  /** The schema of the proxied database, or {@code null} when it is closed. */
  private LocalSchema embeddedSchemaOrNull() {
    try {
      return proxied.getSchema().getEmbedded();
    } catch (final DatabaseIsClosedException e) {
      return null;
    }
  }

  /** The save of schema.json a transaction end owes (issue #8635), and the end of the marker a session left until it is written. */
  private void saveSchemaAtTransactionEnd() {
    getSchema().getEmbedded().saveConfigurationAtTransactionEnd();
    schemaSessionMarker.schemaSaved(schemaSessionMarkerStillOwed);
  }

  /**
   * Returned by {@link #bindSchemaSessionToTerm} when this node is not a leader that may allocate file ids now. Kept apart
   * from the {@code -1} of an unreadable term, which lets the session run (unbound); both are below zero, which is all
   * {@link #unbindSchemaSession} tests.
   */
  private static final long NOT_A_READY_LEADER = Long.MIN_VALUE;

  /**
   * Waits, up to the quorum timeout, for this leader to become ready (issue #9547). Called before the recording session
   * is claimed; {@link #bindSchemaSessionToTerm} then decides under the session, so giving up here is not a refusal.
   */
  private long quorumTimeoutOrZero() {
    final RaftHAServer raft = raftHAServer;
    return raft != null ? raft.getQuorumTimeout() : 0L;
  }

  private void awaitLeaderReady() {
    final RaftHAServer raft = raftHAServer;
    if (raft == null || raft.isLeaderReady())
      return;
    try {
      raft.awaitApplied(raft::isLeaderReady, raft.getQuorumTimeout());
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new NeedRetryException("Database '" + getName() + "': interrupted while waiting for this leader to become "
          + "ready for a schema change. Please retry");
    }
  }

  /**
   * Binds the schema session this thread has just claimed to the current Raft term, so the leader refuses to append its
   * entries once that term is over (issue #9547, see {@code ArcadeStateMachine.staleSchemaProposalRefusal}). Called once
   * the file recording session is held, which makes the binding exclusive per database, and before the session
   * allocates any file id. A session nested on the same database never gets here - {@code recordFileChanges} delegates
   * to the frame already recording on this thread - so the outer frame's binding is the only one and stays in place.
   * Never waits: a caller that can afford to wait for readiness does so before claiming the session.
   * <p>
   * Requires the leader to be READY, which Ratis reports only once it has applied the first entry of its own term, and
   * with it every entry committed before that term. That is what makes the ids this node's file manager hands out
   * safe to publish: an entry a previous leader committed but this node has not applied yet can already use the next
   * id, and this node would allocate it again - the entry would then reach the log behind the one it collides with, and
   * each node would hold one of the two files. Readiness is re-checked after the term is read, so a session that saw a
   * later term become ready is bound to the earlier one and refused at append, never the other way around.
   *
   * @return the term the session is bound to, {@code -1} when the term cannot be read (the session runs unbound and the
   * leader refuses its entries), or {@link #NOT_A_READY_LEADER}
   */
  private long bindSchemaSessionToTerm() {
    final RaftHAServer raft = raftHAServer;
    if (raft == null || !raft.isLeaderReady())
      return NOT_A_READY_LEADER;

    final long term = raft.getCurrentTerm();
    if (!raft.isLeaderReady())
      return NOT_A_READY_LEADER;
    if (term < 0) {
      // The division could not be read (an in-place restart, issue #5271). Run unbound rather than guess a term: the
      // leader then refuses this session's entries, which is the safe answer, and this line says why before it does.
      LogManager.instance().log(this, Level.WARNING,
          "Schema session on database '%s' could not read the Raft term, so it is not bound to one and its changes will "
              + "be refused by the leader; retry once the Raft server is back (issue #9547)", getName());
      return -1L;
    }

    // The same accessor unbindSchemaSession uses, so the two can never address different state machines.
    final ArcadeStateMachine stateMachine = stateMachineOrNull();
    if (stateMachine != null)
      stateMachine.bindSchemaSession(getName(), term);
    return term;
  }

  /**
   * Quarantines this database and starts its resync because a schema session changed it locally and the change could not
   * be published (issue #9555 for a definite refusal, #9558 for every other failure that is not indeterminate), see
   * {@link ArcadeStateMachine#quarantineUnpublishedSchemaChange}. Never throws: it runs on the failure path of the
   * session, whose own exception is the one the caller must see.
   * <p>
   * A compaction that failed DETERMINISTICALLY ({@link #isDeterministicPublishFailure}) is also held off on this node
   * (issue #9558): the resync brings back the state the compaction started from, and the next schedule would otherwise
   * run it again, fail again and quarantine again. Only then: a retryable refusal, an interrupt, an I/O error or an
   * {@link Error} leaves the change just as unpublished - so it is still quarantined - but says nothing about the next
   * run, and holding compactions off for up to hours on its account would cost more than the one resync it might
   * repeat. A DDL is never held off: it runs once per request, and the caller who sees it fail decides whether to send
   * it again.
   *
   * @param compaction whether the session was a compaction, which a scheduler re-runs on its own
   */
  private void quarantineUnpublishedChange(final String session, final Throwable failure, final boolean compaction) {
    try {
      final ArcadeStateMachine stateMachine = stateMachineOrNull();
      if (stateMachine != null) {
        stateMachine.quarantineUnpublishedSchemaChange(getName(), session, failure);
        // Beside the quarantine, not instead of it, and recorded whether or not the quarantine took (the only voter is
        // not quarantined): either way the next schedule would hit the same wall
        if (compaction && isDeterministicPublishFailure(failure))
          stateMachine.deferCompactionAfterUnpublishableChange(getName());
      } else
        LogManager.instance().log(this, Level.SEVERE,
            "The %s on database '%s' was applied locally but could not be replicated (%s), and there is no Raft state "
                + "machine to quarantine the database on: this node holds a change no other node has (issues #9555, #9558)",
            session, getName(), failure.getClass().getSimpleName() + ": " + failure.getMessage());
    } catch (final Throwable e) {
      // Throwable, not RuntimeException: an Error raised here would otherwise replace the session's own failure, which is
      // the one the caller must see
      LogManager.instance().log(this, Level.SEVERE,
          "Could not quarantine database '%s' after its %s could not be replicated: this node may hold a change no "
              + "other node has (issues #9555, #9558)", e, getName(), session);
    }
  }

  /** How deep {@link #isIndeterminatePublishFailure} and {@link #isDeterministicPublishFailure} follow a cause chain. */
  private static final int MAX_CAUSE_DEPTH = 32;

  /**
   * Whether {@code failure} leaves the outcome of its entry unknown (issue #9558): the entry was dispatched and may still
   * commit ({@link ReplicationDispatchedTimeoutException}), or it is committed and only its local apply failed
   * ({@link MajorityCommittedAllFailedException}). Either way the local change may be exactly what the log will say, so
   * it must not be quarantined. The cause chain is walked because the engine code a schema session unwinds through can
   * wrap the broker's exception (a commit inside the callback reports its instalment as a {@code TransactionException}).
   */
  // @VisibleForTesting
  static boolean isIndeterminatePublishFailure(final Throwable failure) {
    return causeChainContains(failure, ReplicationDispatchedTimeoutException.class,
        MajorityCommittedAllFailedException.class);
  }

  /**
   * Whether {@code failure} or one of its causes is an instance of one of {@code types}. Bounded, so a cause chain that
   * loops back on itself further down cannot spin forever.
   */
  private static boolean causeChainContains(final Throwable failure, final Class<?>... types) {
    Throwable t = failure;
    for (int depth = 0; t != null && depth < MAX_CAUSE_DEPTH; t = t.getCause() == t ? null : t.getCause(), depth++)
      for (final Class<?> type : types)
        if (type.isInstance(t))
          return true;
    return false;
  }

  /**
   * Whether {@code failure} would recur, identically, on the next attempt at the same change (issue #9558): an entry too
   * large to replicate ({@link ReplicatedEntryTooLargeException}), which is a function of the payload and the configured
   * entry cap and of nothing that changes by itself. The cause chain is walked for the reason
   * {@link #isIndeterminatePublishFailure} gives. Deliberately narrow: what is not provably deterministic is not held off.
   */
  // @VisibleForTesting
  static boolean isDeterministicPublishFailure(final Throwable failure) {
    return causeChainContains(failure, ReplicatedEntryTooLargeException.class);
  }

  /**
   * The failure to raise for {@code failure}, an entry of the session that the broker did not commit (issue #13437). A definite
   * refusal that arrives before any entry of the session committed is raised as a {@link RefusedBeforePublishingException}: the
   * commits the session made here reached no other node, the quarantine that follows discards them, and a retry loop around the
   * block may then let the caller replay it on the next leader instead of reporting it as partially committed. Anything else is
   * raised as it is: an entry that committed earlier (an instalment, or a chunk of a split one) left pages on the followers, and an
   * indeterminate failure, of this entry or of an earlier one, may still commit.
   * <p>
   * A {@code NeedRetryException} from the broker is definite: see {@link SchemaInstalmentState#refusal}.
   */
  // @VisibleForTesting
  static RuntimeException refusedBeforePublishing(final SchemaInstalmentState state, final RuntimeException failure) {
    if (state.delivered || state.indeterminate || state.watermark == null || failure instanceof RefusedBeforePublishingException
        || !(failure instanceof NeedRetryException refusal) || isIndeterminatePublishFailure(failure))
      return failure;
    return new RefusedBeforePublishingException(refusal, state.watermark);
  }

  /** Records an instalment's failure on its session, see {@link SchemaInstalmentState#refusal} (issues #9555, #9558). */
  private static void recordInstalmentFailure(final SchemaInstalmentState state, final RuntimeException failure) {
    if (isIndeterminatePublishFailure(failure))
      state.indeterminate = true;
    else if (state.refusal == null)
      state.refusal = failure;
  }

  /**
   * The failure a {@code recordFileChanges} session that did not publish must be quarantined for, or {@code null} when it
   * left nothing on this node that the other nodes lack (issue #9558). Decided per failure class:
   * <ul>
   *   <li>an instalment that failed definitely ({@link SchemaInstalmentState#refusal}): always, the pages it carried are
   *       committed here;</li>
   *   <li>an indeterminate failure, of the session or of one of its instalments: never, its entry may still commit;</li>
   *   <li>a failure AFTER the callback returned - the final entry refused, too large to split, the broker gone: always,
   *       since the callback's change is complete here and the final entry is the only thing that publishes it;</li>
   *   <li>a failure of the callback itself: only when a commit it made is still sitting unshipped in the buffer with a
   *       page in a file this node still has, or when it dropped a file the session did not create (issue #10506: a
   *       replacing index build drops the index it replaces before it fails, and every other node still holds that
   *       file; since issue #10569 that build puts the index back inside the session and publishes, so this is left to
   *       a restore that could not run there). A callback that failed before committing anything, or whose engine code
   *       dropped what it had built (a failed index build drops its index, inside the session), left nothing behind, and
   *       quarantining it would turn every refused DDL into a resync.</li>
   * </ul>
   */
  private Throwable unpublishedSchemaChange(final SchemaInstalmentState state, final Throwable sessionFailure,
      final boolean callbackReturned) {
    // Ahead of the indeterminate test on purpose: an instalment with an unknown outcome earlier in the session does not
    // make a REFUSED one any less refused, and the pages that one carried are committed here and nowhere else
    if (state.refusal != null)
      return state.refusal;
    if (sessionFailure == null || state.indeterminate || isIndeterminatePublishFailure(sessionFailure))
      return null;
    if (callbackReturned || bufferedWalTouchesFilesStillHere() || droppedAFileFromBeforeTheSession())
      return sessionFailure;
    return null;
  }

  /**
   * Whether the failed session dropped a file it did not create (issue #10506): the file is gone here and still on every
   * other node. The file manager cancels the recorded create of a file the session dropped again, so a DROP still in the
   * recorded changes names a file that existed before the session started. Asked on the failure path only.
   */
  private boolean droppedAFileFromBeforeTheSession() {
    final List<FileManager.FileChange> changes = proxied.getFileManager().getRecordedChanges();
    if (changes != null)
      for (final FileManager.FileChange change : changes)
        if (!change.create)
          return true;
    return false;
  }

  /**
   * Leaves out of a session's final entry the buffered WAL that wrote only into files the session created and dropped again
   * (issue #10569): a refused index build that the session outlives - a replacing build puts the replaced index back inside
   * it - committed batches into files that are gone, and that no other node is ever told to create. A follower would skip
   * every such page, one log line each, after carrying them through the log. An entry that also wrote into a file that is
   * still there is kept whole. Costs nothing on a session that cancelled no create, the usual case; one that did decodes every
   * buffered WAL image once, which for a large refused build is one pass over pages the leader is about to drop anyway.
   */
  // @VisibleForTesting
  static void dropWalOfCancelledFiles(final Set<Integer> cancelledCreates, final List<byte[]> walEntries,
      final List<Map<Integer, Integer>> bucketDeltas) {
    if (cancelledCreates == null || cancelledCreates.isEmpty() || walEntries.isEmpty())
      return;
    // The two buffers are filled in step, one delta per WAL image. Lists that disagree are not stripped at all: removing by
    // index would pair every later delta with the wrong WAL image, where shipping a few useless pages costs only bytes
    if (bucketDeltas.size() != walEntries.size()) {
      LogManager.instance().log(RaftReplicatedDatabase.class, Level.WARNING,
          "Schema session buffered %d WAL entries but %d bucket deltas: shipping them whole", walEntries.size(),
          bucketDeltas.size());
      return;
    }

    for (int i = walEntries.size() - 1; i >= 0; i--) {
      final WALFile.WALTransaction tx;
      try {
        tx = CommittedEntryDecoding.deserializeWalTransaction(walEntries.get(i));
      } catch (final RuntimeException e) {
        // Unreadable here means unreadable to nobody's benefit: shipped as it is, as before
        continue;
      }
      if (onlyWritesInto(tx, cancelledCreates)) {
        walEntries.remove(i);
        bucketDeltas.remove(i);
      }
    }
  }

  private static boolean onlyWritesInto(final WALFile.WALTransaction tx, final Set<Integer> fileIds) {
    if (tx.pages == null || tx.pages.length == 0)
      return false;
    for (final WALFile.WALPage page : tx.pages)
      if (!fileIds.contains(page.fileId))
        return false;
    return true;
  }

  /**
   * Whether the WAL buffered by this thread's schema session - committed here, never shipped - wrote a page into a file
   * this node still has (issue #9558): those pages are on this node only. Read off the WAL itself, on the failure path
   * only, so the commits of a session that publishes pay nothing for it. A WAL image that cannot be read answers
   * {@code true}: it was committed here, and nothing shows it landed only in files that are gone.
   */
  private boolean bufferedWalTouchesFilesStillHere() {
    final List<byte[]> buffered = schemaWalBuffer.get();
    if (buffered.isEmpty())
      return false;
    final FileManager fileManager = proxied.getFileManager();
    for (final byte[] wal : buffered) {
      final WALFile.WALTransaction tx;
      try {
        tx = CommittedEntryDecoding.deserializeWalTransaction(wal);
      } catch (final RuntimeException e) {
        return true;
      }
      if (tx.pages != null)
        for (final WALFile.WALPage page : tx.pages)
          if (fileManager.existsFile(page.fileId))
            return true;
    }
    return false;
  }

  /**
   * Whether a compaction that failed before its entry was sent left this node changed (issues #9558, #12348): it deferred
   * the persistence of a swap ({@link #runOnceCompactionIsPublished}, which only a swap registers), a file it created is still
   * here (a failure before the swap drops the file it was filling), or a commit it buffered wrote into a file this node still
   * has. Any of them is a layout no other node holds.
   */
  // @VisibleForTesting
  boolean compactionChangedThisNode(final List<CallableNoReturn> persistence) {
    if (persistence != null && !persistence.isEmpty())
      return true;
    final FileManager fileManager = proxied.getFileManager();
    final List<FileManager.FileChange> changes = fileManager.getRecordedChanges();
    if (changes != null)
      for (final FileManager.FileChange change : changes)
        if (change.create && fileManager.existsFile(change.fileId))
          return true;
    return bufferedWalTouchesFilesStillHere();
  }

  /** Ends the binding {@link #bindSchemaSessionToTerm} took, if it took one. */
  private void unbindSchemaSession(final long term) {
    if (term < 0)
      return;
    final ArcadeStateMachine stateMachine = stateMachineOrNull();
    if (stateMachine != null)
      stateMachine.unbindSchemaSession(getName(), term);
  }

  /**
   * Makes the leader exclusive on this database for a DDL, a drop or a reinstall (issue #7438), see
   * {@link ArcadeStateMachine#beginLeaderExclusive}. Returns the state machine the registration was made on, to hand
   * back to {@link #endLeaderExclusive}, or {@code null} when there is none (a database outside a Raft server).
   */
  private ArcadeStateMachine beginLeaderExclusive() {
    final ArcadeStateMachine stateMachine = stateMachineOrNull();
    if (stateMachine != null && !stateMachine.beginLeaderExclusive(getName(), RaftHAServer.CLIENT_REQUEST_TIMEOUT_MS)) {
      // Entries the log already gave page versions to are still not applied here: going ahead would publish this
      // operation's pages over versions the followers have been told are taken, the corruption the window exists to
      // prevent. Failing is the safe answer, and a retryable one - the entries apply or expire and the caller asks again.
      stateMachine.endLeaderExclusive(getName());
      throw entriesInFlightRefusal();
    }
    return stateMachine;
  }

  private NeedRetryException entriesInFlightRefusal() {
    return new NeedRetryException("Database '" + getName() + "' still has replicated transactions in flight on the "
        + "leader, so a schema change, drop or install cannot start safely right now. Please retry");
  }

  private void endLeaderExclusive(final ArcadeStateMachine stateMachine) {
    if (stateMachine != null)
      stateMachine.endLeaderExclusive(getName());
  }

  /**
   * Retires what the instalments of a session that never reached its final entry left on the followers
   * (issue #6136).
   * <p>
   * WHY THIS IS NEEDED, and it is a risk the instalments introduce rather than one that was already there. Before
   * them, the whole buffered WAL sat in leader heap and NOTHING reached a follower until the callback returned, so
   * a build that threw part-way - a source record the builder cannot read, an I/O error, a quorum timeout on a
   * later instalment - left the followers untouched. Now the files an instalment announced and the pages it
   * delivered are already there, and the entry that would have published or retired them is never sent, because it
   * lives after the line that threw. Every instalment chunk is marked {@code moreChunksFollow} by design, so there
   * is no "this sequence is abandoned" signal a follower could act on by itself; the leader has to say so.
   * <p>
   * WHAT IT SENDS is one ordinary publishing entry - {@code moreChunksFollow} false - carrying nothing but
   * {@code filesToRemove}, and the removal list FOLLOWS THE LEADER rather than simply undoing every announcement.
   * That distinction is the whole correctness of this method, and getting it wrong swaps one divergence for
   * another:
   * <ul>
   *   <li>a file the leader NO LONGER HAS is retired. This is the case that matters, because it is the one the
   *       principal caller produces: {@code BucketIndexBuilder.create()} drops the half-built index from its own
   *       error handler, so the leader has already let the file go and only the followers are still holding it;</li>
   *   <li>a file the leader STILL HAS is left alone, and reported. A failed DDL can leave the leader holding a
   *       created-but-unpublished file - the schema was never saved, so nothing references it there either - and
   *       retiring it on the followers would take a state both sides agree on and make them disagree. The
   *       leader-side orphan is a pre-existing consequence of a DDL that throws, not something instalments
   *       introduce, and this method deliberately does not try to repair it.</li>
   * </ul>
   * Pages an instalment applied to PRE-EXISTING files are left alone for the same reason: {@code commit()} ran
   * {@code commit2ndPhase} before buffering, so the leader holds them too and the two sides already agree.
   * <p>
   * IT CANNOT THROW. It runs from a {@code finally} that is usually unwinding the build's own exception, and
   * masking that with a replication error would replace a diagnosable failure with a confusing one. A compensation
   * that fails is therefore logged at SEVERE naming every file it could not retire, which is what an operator
   * needs to clean them up by hand.
   * <p>
   * WHEN THE COMPENSATION ITSELF CANNOT RUN, named because it is the most Raft-idiomatic way for this path to fail
   * and it is a consequence instalments introduce. {@code recordFileChanges} checks {@code isLeader()} once, at the
   * top; nothing re-checks it per instalment, and {@code requireRaftServer()} only asserts that a server exists,
   * not that this node still leads. If leadership moves away after an instalment has shipped - failover, a brief
   * partition, a manual step-down, all normal Raft events rather than application bugs - this node can no longer
   * submit entries, so the removal below fails and lands in the SEVERE branch.
   * <p>
   * Before instalments that case cost nothing: nothing had reached a follower, so the final {@code replicateSchema}
   * simply failed and the caller saw a retryable error. Now it leaves files on the other nodes that only an
   * operator can remove, which is why the log line has to name them. Deliberately not "solved" here: re-checking
   * leadership per instalment would narrow the window without closing it (leadership can move between the check
   * and the submit), and a node that is no longer leader has no way to make the cluster do anything. The real fix
   * is for the new leader to reclaim unreferenced files, which is a garbage-collection feature this database does
   * not have. Tracked as issue #6143, together with the diagnostic that lets an operator FIND those files on the
   * nodes still holding them - {@code CHECK DATABASE} names them and every node publishes its own count as the
   * {@code arcadedb.ha.schema.unreferenced_files} gauge - since only this node logs anything about them.
   */
  private InstalmentRetirement retireAbandonedInstalments(final SchemaInstalmentState state) {
    if (state == null)
      return InstalmentRetirement.NOTHING_SHIPPED;

    return retireAbandonedInstalments(this, getName(), state.instalments, state.shippedFiles,
        proxied.getFileManager()::existsFile,
        filesToRemove -> RaftHAServer.requireTransactionBroker(requireRaftServer()).replicateSchema(getName(), "",
            Collections.emptyMap(), filesToRemove, Collections.emptyList(), Collections.emptyList()),
        this::isLeader);
  }

  /**
   * The compensation itself, with everything it touches passed in (issue #6143).
   * <p>
   * Split from the method above and made static so the branch that MATTERS most can be tested at all: a submitter
   * that throws is a node that lost leadership mid-session, and reproducing that on a real cluster needs a step-down
   * to land between an instalment and the unwind. It reports what it did through the return value rather than only
   * through the log, so a test asserts behaviour instead of scraping messages - and a caller could act on it.
   *
   * @param logContext    what the log lines are attributed to, so they still read as coming from the database
   * @param existsLocally answers whether THIS node still holds a given file id, the rule the whole method turns on
   * @param submitter     replicates the removal; the only thing here that can fail
   * @param stillLeader   used solely to phrase the failure, never to decide anything
   */
  static InstalmentRetirement retireAbandonedInstalments(final Object logContext, final String databaseName,
      final int instalments, final Map<Integer, String> shippedFiles, final IntPredicate existsLocally,
      final SchemaRetirementSubmitter submitter, final BooleanSupplier stillLeader) {
    if (instalments == 0)
      return InstalmentRetirement.NOTHING_SHIPPED;

    // Only what the leader has already let go of - see the javadoc: retiring a file the leader kept would turn an
    // agreed state into a diverged one.
    final Map<Integer, String> toRetire = new LinkedHashMap<>();
    final Map<Integer, String> keptByLeader = new LinkedHashMap<>();
    partitionAbandonedFiles(shippedFiles, existsLocally, toRetire, keptByLeader);

    if (!keptByLeader.isEmpty())
      LogManager.instance().log(logContext, Level.WARNING,
          "Schema session on database '%s' failed after shipping %d instalment(s); file(s) %s exist on every node "
              + "but no schema references them, because the change was never published. Left in place: this node "
              + "holds them too, so the cluster is consistent", null, databaseName, instalments,
          keptByLeader.values());

    if (toRetire.isEmpty()) {
      if (keptByLeader.isEmpty()) {
        // WAL-only instalments: those pages went to files that already existed and the leader committed them
        // locally before buffering, so there is nothing to undo. Still reported, because an interrupted
        // replicated session is not a normal event.
        LogManager.instance().log(logContext, Level.WARNING,
            "Schema session on database '%s' failed after shipping %d WAL instalment(s); they created no file, so "
                + "there is nothing to retire on the other nodes", null, databaseName, instalments);
        return InstalmentRetirement.NOTHING_TO_RETIRE;
      }
      return InstalmentRetirement.KEPT_BY_THIS_NODE;
    }

    try {
      submitter.retire(toRetire);

      LogManager.instance().log(logContext, Level.WARNING,
          "Schema session on database '%s' failed after shipping %d instalment(s); retired the %d file(s) they had "
              + "created on the other nodes, matching this node: %s", null, databaseName, instalments,
          toRetire.size(), toRetire.values());

      return InstalmentRetirement.RETIRED;

    } catch (final Exception e) {
      // Names the leadership case, because it is both the likeliest cause and the one where "retry the operation"
      // is the wrong advice: this node cannot make the cluster do anything any more, so the files stay until
      // somebody removes them. It also names how to find them, because the nodes that HOLD them log nothing.
      LogManager.instance().log(logContext, Level.SEVERE,
          "Schema session on database '%s' failed after shipping %d instalment(s) AND the compensating removal "
              + "could not be replicated%s. The other nodes are holding file(s) this node does not have and nothing "
              + "will reclaim them: %s. Run CHECK DATABASE, or read the arcadedb.ha.schema.unreferenced_files "
              + "gauge, on each node to find them, and remove them once the cluster is healthy", e, databaseName,
          instalments, stillLeader.getAsBoolean() ? "" : " because this node is no longer the leader",
          toRetire.values());

      return InstalmentRetirement.NOT_REPLICATED;
    }
  }

  /** What one compensation run did. Returned rather than only logged so the failure branches can be tested. */
  enum InstalmentRetirement {
    /** No instalment went out, so nothing on any other node is waiting to be undone. */
    NOTHING_SHIPPED,
    /** Instalments went out but created no file: their pages landed in files that already existed everywhere. */
    NOTHING_TO_RETIRE,
    /** Every announced file is still here, so both sides agree and retiring would be the divergence. */
    KEPT_BY_THIS_NODE,
    /** The other nodes were told to drop what this node no longer has. */
    RETIRED,
    /** The removal could not be replicated - typically lost leadership. The files stay until an operator acts. */
    NOT_REPLICATED
  }

  /** Replicates the compensating removal. Separate from the broker so a test can make it fail (issue #6143). */
  @FunctionalInterface
  interface SchemaRetirementSubmitter {
    void retire(Map<Integer, String> filesToRemove) throws Exception;
  }

  /**
   * Folds what the instalments already shipped into the session's FINAL file maps (issue #6136).
   * <p>
   * A file an instalment created is not re-announced - it exists on the followers already. More importantly, one
   * the session went on to DROP has to be retired explicitly: {@code FileManager.dropFile} CANCELS the recorded
   * create when both happen inside one session, so the final entry would say nothing about a file the followers
   * were told to create, and it would survive there and nowhere else.
   * <p>
   * A no-op when no instalment went out, which is every session small enough to ship in one entry.
   */
  // @VisibleForTesting
  static void reconcileInstalmentFiles(final Map<Integer, String> shippedFiles, final Map<Integer, String> addFiles,
      final Map<Integer, String> removeFiles) {
    if (shippedFiles == null || shippedFiles.isEmpty())
      return;

    for (final Map.Entry<Integer, String> shipped : shippedFiles.entrySet())
      if (addFiles.remove(shipped.getKey()) == null)
        removeFiles.putIfAbsent(shipped.getKey(), shipped.getValue());
  }

  /**
   * Ships the buffered schema WAL as an ordered instalment once it crosses the threshold (issue #6136).
   * <p>
   * WHAT THIS FIXES. {@code BucketIndexBuilder.create()} wraps the whole build in {@code recordFileChanges}, which
   * marks this thread so that {@code commit()} BUFFERS instead of replicating; {@code LSMTreeIndex.build()} then
   * commits once per {@code IndexBuilder.BUILD_BATCH_SIZE} records. Every one of those WAL images stayed in leader
   * heap until the callback returned, so peak heap was roughly the whole rebuilt index plus a repeat of every page
   * more than one batch touched. A {@code CHECK DATABASE FIX} that rebuilds the indexes of a large damaged type is
   * exactly that shape, on a node that is already the cluster's leader.
   * <p>
   * WHY IT IS SAFE, which is the whole question on this path - #4083, #4743 and #5492 all surfaced here as SILENT
   * follower divergence rather than as an exception. It ships nothing new: it is the ordered-prefix sequence
   * {@code splitSchemaEntry} has produced since #4743, emitted as the payload is produced rather than after it is
   * built. Files first, WAL in the middle, and the publishing fields - schema JSON, {@code filesToRemove} - only in
   * the session's final entry, so every prefix a follower can be left holding is self-consistent: the files exist
   * before pages land in them, and a partially written new file is unreferenced bytes until the last entry
   * publishes it. Followers need no new code, because that sequence is the one they already receive.
   * <p>
   * THE THRESHOLD is derived, not configured: half the maximum replicated entry size, the same expression
   * {@code runWithCompactionReplication} uses for its own chunk budget. It is SOFT - tested between buffered
   * commits, so one batch can overshoot it - which is why {@code replicateSchemaInstalment} can still split.
   * <p>
   * THE RISK IT DOES INTRODUCE, and how it is paid for: a build that throws after an instalment has gone out
   * leaves the followers holding files and pages the session will never publish, where before them nothing reached
   * a follower until the callback returned. {@link #retireAbandonedInstalments} sends the compensating removal.
   * <p>
   * WHAT IT COSTS, stated precisely because it is a real trade and not only a heap win. The recording session stays
   * open for the whole build, so a concurrent writer still waits on {@link #waitForActiveRecordingSession()} and,
   * before that, on the database write lock the callback holds. Bounding the heap does not shorten that window -
   * and each instalment LENGTHENS it, because {@code submitAndWait} is a quorum round trip taken while that write
   * lock is held, where the single final entry has always been submitted after the callback returned and the lock
   * was released. Normally that is milliseconds against a build measured in minutes. Against a slow or briefly
   * partitioned quorum member it is up to {@code HA_QUORUM_TIMEOUT} per instalment, and the whole database's
   * writers wait it out.
   * <p>
   * Accepted, because the alternative is not "no round trips": without instalments the one final entry carries the
   * whole index, {@code splitSchemaEntry} splits it, and the same number of round trips happens anyway - after the
   * lock, but only after the leader has held the entire rebuilt index in heap, which is the failure this exists to
   * prevent. Paying for a bounded heap with round trips inside a window that is already fully exclusive is the
   * better side of that trade. Making the window itself shorter means taking the build out of the recording
   * session altogether - a different change, on the same code path, worth its own judgement.
   */
  private void flushSchemaWalBufferIfFull() {
    final SchemaInstalmentState state = schemaInstalments.get();
    // bufferedBytes == 0 covers BOTH "nothing buffered yet" and "just flushed", and is tested before the threshold
    // is resolved rather than after. This method runs after EVERY commit inside the session, including ones that
    // buffered nothing (commit1stPhase returning null), so resolving first would call requireRaftServer() on a
    // no-op commit - the case the lazy resolution exists to keep working while the Raft server is transiently
    // absent. Zero bytes can never reach a positive threshold anyway, so nothing is lost by leaving early.
    if (state == null || state.bufferedBytes == 0)
      return;

    if (state.threshold == 0)
      state.threshold = RaftHAServer.requireTransactionBroker(requireRaftServer()).walChunkBudget();

    if (state.bufferedBytes < state.threshold)
      return;

    final RaftTransactionBroker broker = RaftHAServer.requireTransactionBroker(requireRaftServer());

    // Only the files created since the previous instalment: an already-announced one exists on the followers, and
    // re-announcing it would make createNewFiles run over a file that is being written into.
    //
    // The split is carried FORWARD by the file manager rather than re-derived here (issue #6142): this used to walk
    // the whole cumulative recorded-changes list on every instalment and filter it against shippedFiles, which is
    // O(instalments x file changes) - harmless for an index rebuild, which records one or two file changes however
    // many instalments its WAL volume produces, but quadratic for a DDL that creates many files through this same
    // buffered path. Draining a queue makes the whole session cost one pass over its creations. An index into the
    // cumulative list would NOT have worked: FileManager.dropFile removes the cancelled create from the middle of
    // it, so a saved position stops meaning what it meant.
    final Map<Integer, String> newFiles = proxied.getFileManager().drainRecordedCreates();

    final List<byte[]> walEntries = new ArrayList<>(schemaWalBuffer.get());
    final List<Map<Integer, Integer>> bucketDeltas = new ArrayList<>(schemaBucketDeltaBuffer.get());

    // ANNOUNCED BEFORE IT IS SENT, and deliberately so. replicateSchemaInstalment is not one entry: an instalment
    // that overshoots the cap - which the SOFT threshold makes reachable, since it is tested between buffered
    // commits and one batch can carry more than the whole budget - goes through splitSchemaEntry and becomes
    // several submitAndWait calls, the FIRST of which carries the file creations. A failure on a later chunk would
    // then leave the followers holding files this bookkeeping had never recorded, so retireAbandonedInstalments
    // would not know to retire them, and on a first instalment it would not even log, having seen no instalment at
    // all. Recording the intent first makes the bookkeeping pessimistic: it says "the followers MAY hold these",
    // which is what a compensation needs. Over-retiring costs nothing - the follower's FileManager.dropFile
    // no-ops on a file id it does not have.
    state.shippedFiles.putAll(newFiles);
    ++state.instalments;
    schemaInstalmentsShipped.incrementAndGet();

    // Timed because the elapsed time IS the cost of this design (issue #6144): submitAndWait is a quorum round trip
    // taken while the database write lock is held, so this interval is what every other writer on the database is
    // waiting out. Measured around the send alone - the bookkeeping above and the buffer drain below are local.
    final long startedAtNanos = System.nanoTime();
    try {
      broker.replicateSchemaInstalment(getName(), newFiles, walEntries, bucketDeltas, () -> state.delivered = true);
    } catch (final RuntimeException e) {
      // RuntimeException is all the broker raises - its submit path declares no checked exception - and an Error is no
      // replication outcome to record: it unwinds the session, whose own failure the finally block then classifies.
      // The pages this instalment carried are already committed here (issue #9555): see SchemaInstalmentState.refusal.
      // Any failure but an indeterminate one, since issue #9558: an instalment too large to split is just as unpublished.
      // Decided before the failure is recorded, which marks an indeterminate one as possibly delivered, and recorded as raised,
      // so a callback that swallows it still ends the session with the same refusal (issue #13437)
      final RuntimeException raised = refusedBeforePublishing(state, e);
      recordInstalmentFailure(state, raised);
      throw raised;
    } finally {
      // In a finally so a failed instalment is counted too: an instalment that timed out against a slow quorum
      // member held the write lock for the whole timeout, which is exactly the event an operator is looking for.
      final long elapsedMs = (System.nanoTime() - startedAtNanos) / 1_000_000;
      state.elapsedMs += elapsedMs;
      schemaInstalmentTotalMs.addAndGet(elapsedMs);
      schemaInstalmentMaxMs.accumulateAndGet(elapsedMs, Math::max);
    }

    // The WAL buffer, by contrast, is drained only AFTER the entry is committed: it holds the ONLY copy of those
    // pages that can reach a follower, so clearing it before a failure would turn a replication error into silent
    // divergence - the failure mode this whole code path exists to avoid. The two orders are opposite because the
    // two risks are: announcing too much costs a no-op removal, forgetting WAL costs a diverged follower.
    schemaWalBuffer.get().clear();
    schemaBucketDeltaBuffer.get().clear();
    state.bufferedBytes = 0;

    HALog.log(this, HALog.DETAILED,
        "Schema WAL instalment %d for database '%s' shipped: newFiles=%d, walEntries=%d",
        state.instalments, getName(), newFiles.size(), walEntries.size());
  }

  /**
   * Splits what the instalments announced into what must be retired on the other nodes and what must be left alone,
   * by the one rule that keeps the compensation from trading one divergence for another: THIS NODE OWNS THE TRUTH.
   * A file it no longer has is retired; a file it still has is left, because both sides holding an unpublished file
   * is a state they agree on and retiring it would end that agreement. See {@link #retireAbandonedInstalments}.
   * <p>
   * Static and side-effect-free so the bookkeeping can be pinned without a cluster - it is map arithmetic across a
   * session, which is exactly the kind of logic that regresses silently.
   *
   * @param existsLocally answers whether this node still holds a given file id
   */
  // @VisibleForTesting
  static void partitionAbandonedFiles(final Map<Integer, String> shippedFiles, final IntPredicate existsLocally,
      final Map<Integer, String> toRetire, final Map<Integer, String> keptLocally) {
    for (final Map.Entry<Integer, String> shipped : shippedFiles.entrySet())
      if (existsLocally.test(shipped.getKey()))
        keptLocally.put(shipped.getKey(), shipped.getValue());
      else
        toRetire.put(shipped.getKey(), shipped.getValue());
  }

  /** Sealed-store slices this database has shipped since it opened - see {@link #sealedChunksShipped}. */
  public long getSealedStoreChunksShipped() {
    return sealedChunksShipped.get();
  }

  /**
   * The most slices any ONE sealed store has been cut into since this database opened (issue #4416).
   * <p>
   * The cumulative {@link #getSealedStoreChunksShipped()} cannot answer the question an operator actually has,
   * which is whether a SINGLE store is producing a burst: a thousand slices reads the same there whether it was
   * one pathological store or a thousand healthy one-slice ones. This is the burst gauge. Anything at or above
   * {@link GlobalConfiguration#MAX_REPLICATED_SEALED_CHUNKS} means the WARNING in {@link #planSealedSlices} fired
   * and the leader is holding a FileManager recording session open across that many sequential quorum round
   * trips, which shows up as leader commit latency (see that constant's javadoc for exactly what it blocks).
   */
  public long getSealedStoreMaxSliceSequence() {
    return sealedChunksMaxSequence.get();
  }

  /**
   * How ONE sealed store will be shipped: metadata only, no bytes (issues #4416, #6933).
   * <p>
   * The slices are described here and CUT ON DEMAND by {@link #slice}, because materializing them all up front
   * doubled leader heap for the whole shipping loop - the source image stays strongly reachable throughout, so a
   * 600MB sealed store cost 1.2GB, and #6917 raised the per-shard ceiling from one 32MB entry to the
   * {@code Integer.MAX_VALUE} clamp in {@link GlobalConfiguration#maxReplicatedSealedStoreSize}. Cutting one
   * slice at a time bounds the extra copy by one slice.
   * <p>
   * A plan has a BODY of up to {@code count - 1} slices of {@code bodySliceSize} bytes and a final slice of
   * {@code tailSize} bytes. The two sizes differ because they are spent in different places: every body slice
   * gets a delivery-only entry to itself, so it may use the whole per-entry budget, while every store's final
   * slice has to share ONE publishing entry with every other store of the same maintenance session (#6933).
   *
   * @param count         how many slices carry the store; {@code 0} when it ships whole as a
   *                      {@link RaftLogEntryCodec.TsSealedBlob}
   * @param bodySliceSize how many bytes each slice but the last carries
   * @param tailSize      how many bytes the final - publishing - slice carries
   * @param fileCrc       CRC32 of the whole image, carried on every slice so the follower validates what it
   *                      reassembled against the leader's own copy
   * @param fileLength    the whole image's length
   */
  // @VisibleForTesting
  record SealedSlicePlan(int count, int bodySliceSize, int tailSize, long fileCrc, int fileLength) {

    /** Whether the store needs slicing at all, or ships whole exactly as it did before #4416. */
    boolean sliced() {
      return count > 0;
    }

    /**
     * Cuts slice {@code index} out of {@code blob}. The returned chunk is the ONLY copy this plan makes, and it
     * is the caller's to drop as soon as it has been shipped.
     */
    RaftLogEntryCodec.TsSealedChunk slice(final RaftLogEntryCodec.TsSealedBlob blob, final int index) {
      final boolean last = index == count - 1;
      final int bodyLength = fileLength - tailSize;
      final int from = last ? bodyLength : (int) Math.min(bodyLength, (long) index * bodySliceSize);
      final int to = last ? fileLength : (int) Math.min(bodyLength, (long) from + bodySliceSize);
      return new RaftLogEntryCodec.TsSealedChunk(blob.typeName(), blob.shardIndex(), blob.fileName(), fileLength,
          fileCrc, from, Arrays.copyOfRange(blob.bytes(), from, to), last);
    }
  }

  /** The plan of a store that ships whole. */
  private static final SealedSlicePlan NOT_SLICED = new SealedSlicePlan(0, 0, 0, 0L, 0);

  /**
   * What the codec writes for one sealed slice besides its payload, MEASURED rather than guessed (issue #6933):
   * the type and file names are variable-length, and a long type name lengthens the derived
   * {@code .ts.sealed} name with it, so a flat constant is a bound that a sufficiently verbose schema walks past.
   * <p>
   * Encoding a whole empty entry rather than the slice section alone overstates it by the entry header, which is
   * the safe direction: {@link GlobalConfiguration#REPLICATED_SEALED_CHUNK_FRAMING_BYTES} already reserves for
   * ONE slice, so this is only charged for the stores BEYOND the first.
   */
  private static int sealedSliceFraming(final RaftLogEntryCodec.TsSealedBlob blob) {
    final RaftLogEntryCodec.TsSealedChunk empty = new RaftLogEntryCodec.TsSealedChunk(blob.typeName(),
        blob.shardIndex(), blob.fileName(), 0L, 0L, 0L, EMPTY_SLICE_PAYLOAD, true);
    return RaftLogEntryCodec.encodeSchemaEntry("", "", Collections.emptyMap(), Collections.emptyMap(),
        Collections.emptyList(), Collections.emptyList(), Collections.emptyList(), false, List.of(empty)).size();
  }

  private static final byte[] EMPTY_SLICE_PAYLOAD = new byte[0];

  /**
   * What the publishing entry spends on everything that is NOT sealed payload, measured by encoding it (issue
   * #6933). Both file maps are measured even though {@code splitSchemaEntry} may move {@code filesToAdd} to the
   * FIRST chunk of a split: overstating the header can only make the sealed payload smaller, understating it puts
   * the entry over the cap.
   */
  private static int publishingHeaderSize(final String databaseName, final String schemaJson,
      final Map<Integer, String> filesToAdd, final Map<Integer, String> filesToRemove) {
    return RaftLogEntryCodec.encodeSchemaEntry(databaseName, schemaJson, filesToAdd, filesToRemove,
        Collections.emptyList(), Collections.emptyList(), Collections.emptyList()).size();
  }

  /**
   * How many raw sealed bytes the PUBLISHING entry may carry in total (issue #6933) - all the whole blobs plus
   * every sliced store's final slice.
   * <p>
   * Two different bounds meet here and both have to hold. {@code sealedEntryBudget} is the POLICY one,
   * {@code arcadedb.ha.tsMaxSealedInlineSize} less its framing and compression reserve, and it says nothing about
   * a schema JSON riding beside the payload because a delivery-only entry carries none. The transport one does:
   * the publishing entry also carries the schema JSON and the file maps, and it is the WHOLE entry that must stay
   * under the cap. Subtracting the header from the policy budget instead would be wrong in the direction that
   * matters - with a deliberately small inline cap the header is larger than the whole budget, and a shard that
   * used to seal would stop sealing.
   *
   * @param sealedEntryBudget    {@link GlobalConfiguration#replicatedSealedChunkBudget}; {@code <= 0} means
   *                             slicing is off entirely
   * @param entryCap             the transport's maximum replicated entry size
   * @param publishingHeaderSize what {@link #publishingHeaderSize} measured for this session
   */
  // @VisibleForTesting
  static long publishingSealedCapacity(final long sealedEntryBudget, final long entryCap,
      final int publishingHeaderSize) {
    if (sealedEntryBudget <= 0)
      return 0;
    final long transportRoom = entryCap - publishingHeaderSize
        - GlobalConfiguration.REPLICATED_SEALED_CHUNK_FRAMING_BYTES - entryCap / 128;
    return Math.min(sealedEntryBudget, transportRoom);
  }

  /**
   * Plans how EVERY sealed store of one compaction/maintenance session is shipped (issue #6933), before a single
   * entry is committed.
   * <p>
   * WHY THIS IS A SESSION-WIDE DECISION AND NOT A PER-STORE ONE. {@code TimeSeriesEngine.runSealedMaintenanceReplicated}
   * runs retention and downsampling for every shard of a type inside ONE
   * {@link #runWithCompactionReplication(Callable)} session, so {@code recordedSealed} routinely holds several
   * stores. Everything that PUBLISHES rides one entry: the whole blobs, and the final slice of every sliced
   * store. Sizing each store's final slice against the whole per-entry budget - which is what #6917 did - asks
   * that one entry to carry N budgets, and {@code RaftTransactionBroker.splitSchemaEntry} cannot split it,
   * because what blows the cap is the header rather than the WAL: it computes {@code walBudget <= 0} and throws.
   * By then {@code replicateSealedChunk} has already committed every earlier slice of every store to the Raft
   * log, leaving the followers staging sealed stores they will never install while the leader has swapped its own
   * and cleared its mutable buckets.
   * <p>
   * So the publishing entry's sealed capacity is divided evenly among the stores: a store no larger than its
   * share ships whole, a larger one is sliced with a final slice capped at that share. The body slices keep the
   * full per-entry budget, because each of them travels alone. The resulting publishing payload is at most
   * {@code stores x share}, which is the capacity itself - it fits by construction, at any shard count.
   *
   * WHY THE CAPACITY IS DIVIDED EVENLY AND NOT BY SIZE. A size-weighted allocation would fit a session that an
   * even one refuses - one tiny store beside one huge one, on a cap tight enough that the huge one's even share is
   * smaller than the tiny store already is. Even division is chosen anyway because the property that matters here
   * is the one a reader can check in a line: no store contributes more than its share, so the total cannot exceed
   * the capacity, at any shard count and in any order. A weighted split has to be re-derived every time the
   * publishing entry's contents change, and it buys headroom only in a regime an operator reaches by lowering
   * {@code arcadedb.ha.tsMaxSealedInlineSize} far below the cap - which the refusal message tells them to undo.
   *
   * @param sealedEntryBudget  raw sealed bytes one DELIVERY-ONLY entry may carry, from
   *                           {@link GlobalConfiguration#replicatedSealedChunkBudget}; {@code <= 0} means a cap
   *                           too small to slice at all, where every store keeps shipping whole exactly as it did
   *                           before #4416 and {@code TimeSeriesShard}'s own guard is what bounds it
   * @param publishingCapacity raw sealed bytes the PUBLISHING entry may carry in total, from
   *                           {@link #publishingSealedCapacity}
   *
   * @throws ReplicatedEntryTooLargeException when the publishing entry cannot carry even one slice per store.
   *                                          Thrown HERE, where nothing has been shipped yet, rather than from
   *                                          the splitter after the delivery-only slices are already committed.
   */
  // @VisibleForTesting
  static List<SealedSlicePlan> planSealedShipping(final List<RaftLogEntryCodec.TsSealedBlob> blobs,
      final long sealedEntryBudget, final long publishingCapacity, final String databaseName) {
    final List<SealedSlicePlan> plans = new ArrayList<>(blobs.size());
    if (blobs.isEmpty())
      return plans;

    if (sealedEntryBudget <= 0) {
      // A cap too small to hold even one slice's framing. Slicing is impossible, so this is the pre-#4416 world:
      // ship whole and let TimeSeriesShard's guard keep the stores under one entry.
      for (int i = 0; i < blobs.size(); i++)
        plans.add(NOT_SLICED);
      return plans;
    }

    // Every store beyond the first pays for its own slice framing outright; the FIRST one pays only for whatever
    // it costs ABOVE the flat reserve already held back inside publishingSealedCapacity. Charging it in full would
    // reserve twice for the same slice and shrink the tail of every single-shard cluster for nothing, and not
    // charging it at all would leave the flat reserve as the last unmeasured assumption here - a type name of a
    // few thousand characters really does outgrow it, and nothing caps type-name length.
    long extraFraming = Math.max(0L,
        sealedSliceFraming(blobs.getFirst()) - GlobalConfiguration.REPLICATED_SEALED_CHUNK_FRAMING_BYTES);
    for (int i = 1; i < blobs.size(); i++)
      extraFraming += sealedSliceFraming(blobs.get(i));

    final long share = (publishingCapacity - extraFraming) / blobs.size();
    if (share <= 0)
      throw new ReplicatedEntryTooLargeException(String.format(
          """
          Schema change for database '%s' publishes %d TimeSeries sealed store(s) but only %d bytes of one Raft \
          entry are left for them once the schema JSON and the file maps are on it, %d each after their framing. \
          Raise arcadedb.ha.appendBufferSize - and with it arcadedb.ha.writeBufferSize, which must stay >= \
          appendBufferSize + 8 bytes.""",
          databaseName, blobs.size(), Math.max(0L, publishingCapacity), Math.max(0L, share)));

    for (final RaftLogEntryCodec.TsSealedBlob blob : blobs)
      plans.add(planSealedSlices(blob, sealedEntryBudget, share, databaseName));
    return plans;
  }

  /**
   * Plans the slices of ONE sealed-store image (issue #4416), or returns a plan that is not
   * {@link SealedSlicePlan#sliced()} when it fits its share of the publishing entry and must ship inline as a
   * {@link RaftLogEntryCodec.TsSealedBlob} exactly as before.
   * <p>
   * Static and side-effect-free so the arithmetic that a follower's reassembly depends on - contiguous offsets, a
   * whole-file CRC every slice agrees on, exactly one slice flagged {@code last} - can be pinned without a cluster.
   * <p>
   * Slices are cut against the budgets rather than against the entry cap directly: the codec compresses each one,
   * so a slice that fits uncompressed always fits encoded, and the framing the budget already subtracts covers
   * the rest. A store needing more than {@code MAX_REPLICATED_SEALED_CHUNKS} slices is still shipped - refusing
   * here would leave the follower holding a stale sealed file the leader has already replaced, which is
   * divergence - but it is reported, because the shard guard in {@code TimeSeriesShard.compactInternal} is
   * supposed to have kept it from ever getting this far and the maintenance path (retention, downsampling) has no
   * such guard.
   * <p>
   * When the tail fits without shrinking anything the slicing is UNIFORM - the shape #4416 shipped. That is not
   * quite "every single-shard cluster keeps its old byte layout": a lone store owns the whole publishing capacity,
   * but the capacity itself is now the entry cap less the measured schema JSON and file maps, so a store whose
   * uniform tail was within a schema JSON of the budget gets one more, smaller, final slice than it used to. That
   * IS the thin-margin half of #6933, not a side effect of it.
   *
   * @param bodyBudget how many raw bytes of sealed content one delivery-only entry may carry; {@code <= 0}
   *                   disables slicing
   * @param tailBudget how many of those this store may spend on the shared publishing entry; {@code <= 0}
   *                   disables slicing
   */
  // @VisibleForTesting
  static SealedSlicePlan planSealedSlices(final RaftLogEntryCodec.TsSealedBlob blob, final long bodyBudget,
      final long tailBudget, final String databaseName) {
    final byte[] bytes = blob.bytes() != null ? blob.bytes() : new byte[0];
    if (bodyBudget <= 0 || tailBudget <= 0 || bytes.length <= tailBudget)
      return NOT_SLICED;

    final CRC32 crc = new CRC32();
    crc.update(bytes);

    final int length = bytes.length;
    final int bodySliceSize = (int) Math.min(bodyBudget, Integer.MAX_VALUE);

    // The uniform shape first, because it is the one #4416 pinned and the one a single-shard type always gets.
    final int uniformCount = (int) (((long) length + bodySliceSize - 1) / bodySliceSize);
    final long uniformTail = length - (long) (uniformCount - 1) * bodySliceSize;

    final int count;
    final int tailSize;
    if (uniformTail <= tailBudget) {
      count = uniformCount;
      tailSize = (int) uniformTail;
    } else {
      // The tail would not fit this store's share of the publishing entry: cap it, and let the body absorb the
      // difference. The body is at least one byte long here, because length > tailBudget >= tailSize.
      tailSize = (int) Math.min(tailBudget, Integer.MAX_VALUE);
      count = (int) (((long) length - tailSize + bodySliceSize - 1) / bodySliceSize) + 1;
    }

    if (count > GlobalConfiguration.MAX_REPLICATED_SEALED_CHUNKS)
      LogManager.instance().log(RaftReplicatedDatabase.class, Level.WARNING,
          """
          Sealed TimeSeries store '%s' of database '%s' is %d bytes and needs %d replicated entries of %d bytes, \
          above the %d one compaction is expected to produce. Shipping it anyway - withholding it would leave the \
          other nodes on a sealed store this one has already replaced - but raise arcadedb.ha.appendBufferSize, or \
          shorten the retention on this type, before the burst starts costing write latency.""",
          null, blob.fileName(), databaseName, length, count, bodySliceSize,
          GlobalConfiguration.MAX_REPLICATED_SEALED_CHUNKS);

    return new SealedSlicePlan(count, bodySliceSize, tailSize, crc.getValue(), length);
  }

  /**
   * The eager form of {@link #planSealedSlices}, for the single-store case where the whole entry budget is this
   * store's to spend. Kept because the #4416 tests pin the arithmetic through it; the shipping path uses the plan
   * directly so it never holds more than one slice at a time.
   *
   * @param budget how many raw bytes of sealed content one entry may carry; {@code <= 0} disables slicing
   */
  // @VisibleForTesting
  static List<RaftLogEntryCodec.TsSealedChunk> sliceSealedBlob(final RaftLogEntryCodec.TsSealedBlob blob,
      final long budget, final String databaseName) {
    final SealedSlicePlan plan = planSealedSlices(blob, budget, budget, databaseName);
    if (!plan.sliced())
      return Collections.emptyList();

    final List<RaftLogEntryCodec.TsSealedChunk> slices = new ArrayList<>(plan.count());
    for (int i = 0; i < plan.count(); i++)
      slices.add(plan.slice(blob, i));
    return slices;
  }

  /** Schema-WAL instalments this database has shipped since it opened - see {@link #schemaInstalmentsShipped}. */
  public long getSchemaWalInstalmentsShipped() {
    return schemaInstalmentsShipped.get();
  }

  /** Milliseconds this database spent shipping schema-WAL instalments, write lock held throughout (issue #6144). */
  public long getSchemaWalInstalmentTotalTimeMs() {
    return schemaInstalmentTotalMs.get();
  }

  /** The longest single instalment this database has shipped, in milliseconds (issue #6144). */
  public long getSchemaWalInstalmentMaxTimeMs() {
    return schemaInstalmentMaxMs.get();
  }

  /**
   * Files this node holds that no schema component claims (issue #6143), memoized behind the gate described on
   * {@link UnreferencedFiles.MemoizedCount}: the walk runs only when a file or the schema has actually changed
   * since the last refresh.
   */
  public long getUnreferencedFilesCount() {
    return unreferencedFiles.get(proxied);
  }

  @Override
  public void recordTimeSeriesSealedChange(final String typeName, final int shardIndex, final String sealedFileName,
      final byte[] sealedBytes) {
    // Only meaningful while a runWithCompactionReplication session is active on this thread (it sets
    // isSchemaCommitThread); outside such a session there is nothing to drain the buffer, so ignore.
    if (!Boolean.TRUE.equals(isSchemaCommitThread.get()))
      return;
    compactionSealedBuffer.get().add(new RaftLogEntryCodec.TsSealedBlob(typeName, shardIndex, sealedFileName, sealedBytes));
  }

  /** Whether one Raft entry carries the schema document as it is. Reports, throttled, that it does not. */
  private boolean canPublishWholeSchemaDocument() {
    final RaftHAServer raft = raftHAServer;
    final RaftTransactionBroker broker = raft != null ? raft.getTransactionBroker() : null;
    if (broker == null)
      return true;
    final long size = proxied.getSchema().getEmbedded().getDocumentSize();
    final long limit = maxPublishableSchemaDocumentSize(broker.maxEntrySize());
    if (size <= limit)
      return true;

    final long now = System.currentTimeMillis();
    if (now - lastCompactionSkippedLog >= SCHEMA_DELTA_WITHHELD_LOG_THROTTLE_MS) {
      // Racy by design, as logSchemaDeltaWithheld: a duplicate line is cheaper than a lock on this path.
      lastCompactionSkippedLog = now;
      LogManager.instance().log(this, Level.WARNING,
          "Compactions of database '%s' are skipped: its schema document takes %d bytes, above the maximum of %d bytes the servers of "
              + "the cluster can replicate. Remove what the schema does not need, or raise arcadedb.ha.appendBufferSize - and with it "
              + "arcadedb.ha.writeBufferSize, which must stay >= appendBufferSize + 8 bytes", null, getName(), size, limit);
    }
    return false;
  }

  @Override
  public boolean runWithCompactionReplication(final Callable<Boolean> compaction) throws IOException, InterruptedException {
    if (!isLeader()) {
      // Followers receive compacted state from the leader; running compaction independently
      // would create different file IDs and diverge from the leader's replication stream.
      return false;
    }

    // Issue #9558: the last compaction of this database could not be published for a reason that does not go away by
    // itself, and was quarantined for it. Running it again before the window ends would only repeat that. Deferred like a
    // contended session below, so the caller's own contract (reschedule on the next trigger) is all that is needed.
    final ArcadeStateMachine backOffOn = stateMachineOrNull();
    if (backOffOn != null && backOffOn.isCompactionHeldOff(getName())) {
      HALog.log(this, HALog.DETAILED,
          "Skipping compaction for database '%s' because the last one could not be published and compactions are held "
              + "off on this node; will retry on a later schedule", getName());
      return false;
    }

    // Issue #12348: a quarantined copy is not the one the cluster holds - typically a compaction swapped files here that the log
    // never carried - and a compaction of it builds on that layout: an incremental round appends to a compacted file no other
    // node has and publishes a new mutable file that names it, which every follower then loads as an index without its
    // sub-index. Deferred until the resync restores the committed copy, or the hand-off moves the leadership away.
    if (backOffOn != null && backOffOn.isDatabaseDiverged(getName())) {
      HALog.log(this, HALog.DETAILED,
          "Skipping compaction for database '%s' because its local copy is quarantined on this node; will retry once it is resynced",
          getName());
      return false;
    }

    // The entry of a compaction carries the whole schema document. One it could not carry is known before the compaction swaps a file
    if (!canPublishWholeSchemaDocument())
      return false;

    if (!proxied.getFileManager().startRecordingChanges()) {
      // Another recordFileChanges/runWithCompactionReplication session is already active on this
      // node. Running the compaction now would either share the active session's recordedChanges
      // list (and lose its WAL pages, which are written outside the schema-commit-thread buffer)
      // or skip replication entirely - both produce leader/follower divergence: the leader's
      // mutable file gets renamed but followers either never see the new pages or never see the
      // new file at all. That is what surfaces later as the "Cannot find index ..." warning on
      // followers (issue #4063).
      //
      // Defer instead. Returning false bubbles up to LSMTreeIndex.compact(), which resets the
      // index status to AVAILABLE in its finally block; the next onAfterCommit will reschedule
      // the compaction once the contending recording session has released the file manager.
      HALog.log(this, HALog.DETAILED,
          "Skipping compaction for database '%s' because a recording session is in progress; will retry on next schedule",
          getName());
      // Issue #14339: an index compaction is scheduled again when that session ends (it calls scheduleRefusedCompactions), not only
      // by the next commit past its threshold, which may never come. A compaction retried after a schema change refused its swap was
      // otherwise lost when a second session met its retry
      proxied.deferCompactionToTheSessionEnd();
      return false;
    }

    // Mark this thread so commits executed inside the compaction (e.g. the TimeSeries Phase-4c
    // mutable-bucket clear) buffer their WAL into schemaWalBuffer instead of shipping a separate
    // TX_ENTRY. They then ride the SCHEMA_ENTRY below, atomically with any sealed-store blobs and
    // newly created files. Clear all buffers up-front so we only collect this session's entries.
    schemaWalBuffer.get().clear();
    schemaBucketDeltaBuffer.get().clear();
    compactionSealedBuffer.get().clear();
    isSchemaCommitThread.set(Boolean.TRUE);
    // The term this session is bound to (issue #9547), or below zero while it is bound to none.
    long sessionTerm = NOT_A_READY_LEADER;
    try {
      // Issue #9547: the compaction allocates the id of the file it writes from this node's file manager, so it must not
      // start before every entry committed ahead of this term has been applied here, and its entries must not be
      // appended in any other term. Deferred rather than waited for: it runs again on the next schedule. Bound inside
      // the try so the finally always ends the binding.
      // An unreadable term (-1) skips too: the session would run unbound and the leader would refuse every entry it
      // produced, after the whole compaction had been done locally for nothing.
      sessionTerm = bindSchemaSessionToTerm();
      if (sessionTerm < 0) {
        HALog.log(this, HALog.DETAILED,
            "Skipping compaction for database '%s' because this node is not a ready leader with a readable Raft term; "
                + "will retry on next schedule", getName());
        return false;
      }

      // #5443: remember how long every paginated file is BEFORE the compaction, so the pages it appends
      // to already-existing files can be shipped afterwards (see the loop below).
      final Map<Integer, Integer> pageCountsBefore = snapshotPageCounts();
      compactionPageCountsBefore.set(pageCountsBefore);

      // Issue #11240: what the compaction persists of its swap waits for the entry publishing it (see
      // runOnceCompactionIsPublished), so a leader that crashes before, or loses the entry to a leadership change, still holds
      // the layout every other node holds
      final List<CallableNoReturn> persistence = new ArrayList<>();
      compactionPersistence.set(persistence);
      // Issue #12236: the files the compaction creates stay locked until its entry is in the log (see
      // keepLockedUntilCompactionIsPublished)
      compactionHeldLocks.set(new ArrayList<>(1));

      final boolean result;
      try {
        result = invokeCompaction(compaction);
      } catch (final Throwable t) {
        // Issue #9558: the compaction failed on its own, but a commit it made (the TimeSeries mutable-bucket clear) may
        // already be applied here and sitting unshipped in the buffer, which the finally block below throws away.
        // Issue #12348: so may its swap. An LSM compaction writes its files without the WAL, so the buffer says nothing about
        // it, and a failure after the swap (an OutOfMemoryError formatting its log line, registering its deferred persistence)
        // left this node serving a compacted file and a mutable file the log never created. The next incremental round then
        // appended to that file and published a mutable file naming it, and every follower loaded the index without its
        // sub-index ("File with id N was not found"), for good.
        if (!isIndeterminatePublishFailure(t) && compactionChangedThisNode(persistence))
          quarantineUnpublishedChange("compaction", t, true);
        throw t;
      }
      // A compaction that swapped something and still answered false publishes what it swapped all the same
      if (!result && persistence.isEmpty())
        return false;

      // Issue #9555 / #9558: from here on the compaction has ALREADY run on this node - the file id is allocated, the
      // compacted file written and the index's sub-indexes swapped - so every failure up to the moment the publishing
      // entry is accepted leaves this node with a layout no other node has: a refusal, the broker gone, a plan or an
      // entry too large to replicate, a page that cannot be read back. All of them quarantine and resync this node; the
      // deterministic ones also hold the next compactions off (see quarantineUnpublishedChange). An indeterminate failure
      // (ReplicationDispatchedTimeoutException) passes through: its entry may still commit, and then this node's layout
      // is the committed one. Why every NeedRetryException the broker raises is definite is listed on
      // SchemaInstalmentState.refusal.
      //
      // Issue #11240: an indeterminate failure of the PUBLISHING entry is no longer let through as if the layout were the
      // committed one. Its entry is either committed or truncated by a leadership change, and the Raft log tells which: the
      // state machine applies it, or applies an entry of a later term first. The wait below holds the session, so no other
      // change on this database can persist the swapped layout while the answer is pending. Committed, the swap is persisted
      // like a published one; truncated, or still unknown when the wait ends, this node holds a layout no other node has and
      // is quarantined. An indeterminate failure of anything shipped BEFORE the publishing entry (a sealed-store slice)
      // means that entry was never sent at all: unpublished, like a definite failure.
      final boolean[] published = { false };
      final boolean[] dispatched = { false };
      // Set when what the entry publishes could not be persisted here: the publication is then handed to the held entries, so
      // the state machine keeps the entry replayable for the restart (see ArcadeStateMachine.holdUnpersistedPublication)
      final boolean[] unpersisted = { false };
      final ArcadeStateMachine stateMachine = stateMachineOrNull();
      final ArcadeStateMachine.PendingPublication pending =
          stateMachine != null ? stateMachine.expectPublication(getName(), sessionTerm) : null;
      try {
        final boolean outcome = publishCompaction(result, pageCountsBefore, published, dispatched, pending);
        unpersisted[0] = !persistPublishedCompaction(persistence);
        return outcome;
      } catch (final Throwable t) {
        if (published[0] || dispatched[0] && isCommittedPublishFailure(t))
          // In the log: only what came after the publication failed
          unpersisted[0] = !persistPublishedCompaction(persistence);
        else if (dispatched[0] && isIndeterminatePublishFailure(t)) {
          final Boolean committed = awaitPublicationOutcome(pending);
          if (Boolean.TRUE.equals(committed)) {
            LogManager.instance().log(this, Level.WARNING,
                "The compaction on database '%s' timed out on its way to the log, and the log then committed it: the swap is "
                    + "persisted (issue #11240)", getName());
            unpersisted[0] = !persistPublishedCompaction(persistence);
            if (stateMachine != null)
              stateMachine.clearCompactionHoldOff(getName());
            return result;
          }
          quarantineUnpublishedChange("compaction", new ReplicationException(committed == null ?
              "the entry publishing the compaction timed out and its outcome was still unknown when the wait for it ended" :
              "the entry publishing the compaction timed out and was then truncated by a leadership change (issue #11240)", t),
              true);
        } else
          quarantineUnpublishedChange("compaction", t, true);
        throw t;
      } finally {
        if (pending != null) {
          if (unpersisted[0])
            stateMachine.holdUnpersistedPublication(pending);
          else
            stateMachine.forgetPublication(pending);
        }
      }
    } finally {
      releaseCompactionLocks();
      compactionPersistence.remove();
      compactionPageCountsBefore.remove();
      // A bare remove() is enough here, unlike recordFileChanges: a compaction runs on its own scheduler
      // thread and defers (returns false above) whenever a session is already open, so it never nests
      // inside another session whose mark it could clear.
      isSchemaCommitThread.remove();
      schemaWalBuffer.get().clear();
      schemaBucketDeltaBuffer.get().clear();
      compactionSealedBuffer.get().clear();
      try {
        // Before the recording session is released, for the reason recordFileChanges gives (issue #9547).
        unbindSchemaSession(sessionTerm);
      } finally {
        proxied.getFileManager().stopRecordingChanges();
        proxied.scheduleRefusedCompactions();
      }
    }
  }

  /**
   * Ships what a compaction that has already run here changed, as one publishing entry preceded by the delivery-only
   * slices of any sealed store too big for it. Split from {@link #runWithCompactionReplication} so everything that can
   * fail after the compaction ran is in one place for its caller to classify (issue #9558).
   *
   * @param published  set to {@code true} the moment the publishing entry is accepted, so a failure after it - of the
   *                   bookkeeping or of a diagnostic - is not mistaken for an unpublished change
   * @param dispatched set to {@code true} right before the publishing entry is handed to the broker, so a failure whose
   *                   outcome is unknown can be told from one of an entry shipped before it (issue #11240)
   * @param pending   the publication the state machine settles for a proposer whose wait timed out, told the document the
   *                   entry carries; null without a state machine
   *
   * @return {@code result}, once the change is published or there was nothing to publish
   */
  private boolean publishCompaction(final boolean result, final Map<Integer, Integer> pageCountsBefore,
      final boolean[] published, final boolean[] dispatched, final ArcadeStateMachine.PendingPublication pending)
      throws IOException {
    final Map<Integer, String> addFiles = new HashMap<>();
    final Map<Integer, String> removeFiles = new HashMap<>();
    final List<FileManager.FileChange> changes = proxied.getFileManager().getRecordedChanges();
    if (changes != null)
      for (final FileManager.FileChange change : changes) {
        if (change.create)
          addFiles.put(change.fileId, change.fileName);
        else
          removeFiles.put(change.fileId, change.fileName);
      }

    // Buffered WAL from commits that ran inside the compaction (e.g. the TimeSeries mutable-bucket
    // clear). These are correctly-versioned (positive txId) and apply over the existing follower
    // pages without a version gap. Each pairs index-aligned with its bucket-delta map.
    final List<byte[]> walEntries = new ArrayList<>(schemaWalBuffer.get());
    final List<Map<Integer, Integer>> bucketDeltas = new ArrayList<>(schemaBucketDeltaBuffer.get());

    // Synthetic WAL for genuinely new paginated files (e.g. LSM index compaction output).
    // txId=-1 on followers signals forceApply to bypass version-gap checks. The TimeSeries sealed
    // store is not a paginated file, so it contributes none here - it ships as a blob instead.
    // #4743: chunked against the maximum replicated entry size so a big compacted index does not
    // produce one oversized Raft entry (which would make the leader step down, over and over).
    final RaftTransactionBroker broker = RaftHAServer.requireTransactionBroker(requireRaftServer());
    final long walChunkBudget = broker.walChunkBudget();
    for (final int fileId : addFiles.keySet())
      appendFilePagesAsWal(fileId, walChunkBudget, walEntries, bucketDeltas, 0);

    // #5443: a compaction does not only CREATE files - an incremental round APPENDS a new series to the
    // already-existing compacted file. Those pages are written eagerly and deliberately without WAL, and
    // the file is not in addFiles because it is not new, so nothing replicated them: the follower kept
    // the shorter file and every key in the appended series became unfindable there, silently, while the
    // records themselves replicated normally through their own transactions. Ship the appended range of
    // every pre-existing paginated component that grew during this session.
    for (final Map.Entry<Integer, Integer> grown : pagesGrownDuringSession(pageCountsBefore, addFiles).entrySet())
      appendFilePagesAsWal(grown.getKey(), walChunkBudget, walEntries, bucketDeltas, grown.getValue());

    final List<RaftLogEntryCodec.TsSealedBlob> recordedSealed = new ArrayList<>(compactionSealedBuffer.get());
    // Released here rather than only in the finally (#6933): the shipping loop below drops each sliced store's
    // image as it goes, and a second list still holding it would make that release do nothing. Nothing can add
    // to the buffer any more - the compaction callback has returned.
    compactionSealedBuffer.get().clear();

    if (addFiles.isEmpty() && removeFiles.isEmpty() && walEntries.isEmpty() && recordedSealed.isEmpty())
      return result;

    // #4416: a sealed store bigger than one Raft entry is shipped as an ordered sequence of slices instead of
    // being refused. Everything but the final slice of each store goes out HERE, ahead of the publishing entry,
    // as a delivery-only entry the follower merely stages; the final slice is handed to replicateSchema below
    // so the install lands in the same entry as the mutable-bucket clear WAL.
    //
    // WHAT A FAILURE PART-WAY THROUGH THIS LOOP LEAVES, since the loop makes several quorum round trips where
    // the whole-file path made one, and nothing here retries or rolls back. The compaction has already run
    // LOCALLY - the sealed file is swapped and the mutable-bucket clear is committed on this node, because
    // commit() inside the session buffers the WAL for shipping AFTER applying it here - so a throw leaves this
    // node sealed and the others still holding those samples in their (fully replicated) mutable bucket. Every
    // node still answers the same sample count; what diverges is where the samples live, and the page versions
    // this node advanced past theirs. The recovery is the one that already existed for a failed whole-file
    // compaction, not a new one: the next entry touching those pages hits a version gap on the followers and
    // escalates to a snapshot resync, and a follower's part-written staging file is truncated by the first
    // slice of the next sequence. Since issues #9555 and #9558 any failure but an indeterminate one (a definite
    // refusal, an entry too large to replicate, a broker that is gone) quarantines and resyncs this node at once
    // instead - see the caller; what this paragraph describes remains the outcome of an indeterminate one. Deliberately
    // not retried here - a retry would re-ship a sealed image the next compaction is about to rewrite anyway.
    // #6933: the whole session is planned BEFORE anything ships, because the publishing entry has to carry the
    // final slice of EVERY sliced store plus every whole blob, and a plan that cannot fit has to be refused
    // here rather than by the splitter after the delivery-only slices are already in the Raft log. The schema
    // JSON is serialized early for the same reason - its encoded size is part of what the sealed payload has
    // to leave room for.
    final JSONObject compactionSchema = proxied.getSchema().getEmbedded().toJSON();
    final String serializedSchema = compactionSchema.toString();
    final long sealedChunkBudget = GlobalConfiguration.replicatedSealedChunkBudget(getReplicationConfiguration());
    final List<SealedSlicePlan> sealedPlans = planSealedShipping(recordedSealed, sealedChunkBudget,
        publishingSealedCapacity(sealedChunkBudget, broker.maxEntrySize(),
            publishingHeaderSize(getName(), serializedSchema, addFiles, removeFiles)), getName());

    final List<RaftLogEntryCodec.TsSealedBlob> sealedBlobs = new ArrayList<>(recordedSealed.size());
    final List<RaftLogEntryCodec.TsSealedChunk> finalSealedChunks = new ArrayList<>();
    int sealedSlicesShipped = 0;
    // A failure of any of these entries, or of anything above, is classified by the caller (issues #9555, #9558).
    for (int store = 0; store < recordedSealed.size(); store++) {
      final RaftLogEntryCodec.TsSealedBlob blob = recordedSealed.get(store);
      final SealedSlicePlan plan = sealedPlans.get(store);
      if (!plan.sliced()) {
        sealedBlobs.add(blob);
        continue;
      }
      // One slice materialized at a time (#6933): the source image is already one whole-file array on this
      // thread, and cutting the sequence up front made it two.
      for (int i = 0; i < plan.count() - 1; i++)
        broker.replicateSealedChunk(getName(), plan.slice(blob, i));
      finalSealedChunks.add(plan.slice(blob, plan.count() - 1));
      sealedSlicesShipped += plan.count();
      // Nothing needs this store's image any more - only its final slice publishes - so let an N-shard session
      // stop holding N whole-file arrays at once.
      recordedSealed.set(store, null);
      // Per-STORE, not per-session: the burst that costs latency is one store's sequence of round trips, and
      // summing across stores would hide a single pathological shard behind a busy-but-healthy cycle.
      sealedChunksMaxSequence.accumulateAndGet(plan.count(), Math::max);
    }
    sealedChunksShipped.addAndGet(sealedSlicesShipped);

    if (pending != null)
      pending.identify(serializedSchema);
    dispatched[0] = true;
    broker.replicateSchema(getName(), serializedSchema, addFiles, removeFiles, walEntries, bucketDeltas,
        sealedBlobs, finalSealedChunks);
    // Published: nothing below may send the caller into a quarantine for a change every node now holds.
    published[0] = true;
    // The entry creating the new files is in the log: a commit waiting on one of them dispatches after it, so the locks need
    // not stay held through the deferred persistence (issue #12236). The outer finally releases whatever is left.
    releaseCompactionLocks();
    // And whatever held this database's compactions off is over (issue #9558). Only HERE, not on the early return of a
    // compaction that had nothing to publish: that one proves nothing about the payload that was too large to ship.
    final ArcadeStateMachine stateMachine = stateMachineOrNull();
    if (stateMachine != null)
      stateMachine.clearCompactionHoldOff(getName());

    // A compaction entry always carries the whole document - its size is what the sealed payload was budgeted
    // against, so there is nothing to gain from a delta here - but it still MOVES the followers, so the base a
    // later delta is diffed against has to advance with it (issue #6989).
    rememberReplicatedSchema(compactionSchema, serializedSchema.length());

    HALog.log(this, HALog.DETAILED,
        "Compaction for database '%s' replicated via Raft: addFiles=%d, removeFiles=%d, walEntries=%d, "
            + "sealedBlobs=%d, sealedSlices=%d",
        getName(), addFiles.size(), removeFiles.size(), walEntries.size(), sealedBlobs.size(), sealedSlicesShipped);

    if (HALog.isEnabled(HALog.DETAILED))
      logSchemaPayloadDiagnostics("compaction", serializedSchema, addFiles, removeFiles);

    return result;
  }

  @Override
  public void runOnceCompactionIsPublished(final int droppedFileId, final CallableNoReturn action) {
    final List<CallableNoReturn> persistence = compactionPersistence.get();
    if (persistence == null) {
      proxied.runOnceCompactionIsPublished(droppedFileId, action);
      return;
    }
    // The entry announces the drop now, the file goes once the entry is accepted (issue #11240)
    if (droppedFileId > -1)
      proxied.getFileManager().recordDeferredDrop(droppedFileId);
    persistence.add(action);
  }

  /**
   * Takes over the commit lock of a file the compaction running on this thread created, until the entry publishing the
   * compaction is accepted (released right then, before the deferred persistence) or the compaction fails (issue #12236). A commit that passed {@link #waitForActiveRecordingSession}
   * before the compaction opened its session, and reached its file locks only after the swap, used to lock the new mutable
   * file the swap had just released and dispatch its entry while the compaction was still building the one that creates the
   * file: the followers skipped its pages, the file did not exist there yet, then created the file one version behind and
   * refused the next commit on it as a WAL version gap. Waiting for this lock, the commit dispatches after that entry.
   */
  @Override
  public boolean keepLockedUntilCompactionIsPublished(final int fileId) {
    final List<Integer> held = compactionHeldLocks.get();
    if (held == null)
      return proxied.keepLockedUntilCompactionIsPublished(fileId);
    held.add(fileId);
    return true;
  }

  /**
   * The pages from {@code pages} on are written again by this compaction, so they are shipped as appended ones. The other nodes never
   * had what this one held there (issue #16394).
   */
  @Override
  public void compactionRollsBackPagesOf(final int fileId, final int pages) {
    final Map<Integer, Integer> pageCountsBefore = compactionPageCountsBefore.get();
    if (pageCountsBefore != null)
      pageCountsBefore.computeIfPresent(fileId, (id, before) -> Math.min(before, pages));
  }

  /** Releases the locks {@link #keepLockedUntilCompactionIsPublished} took over, on every way out of the session. */
  private void releaseCompactionLocks() {
    final List<Integer> held = compactionHeldLocks.get();
    if (held == null)
      return;
    compactionHeldLocks.remove();
    for (final int fileId : held)
      proxied.getTransactionManager().unlockFile(fileId, Thread.currentThread());
  }

  /**
   * Runs, in order, what a compaction whose entry the log holds deferred of its swap (issue #11240). The first failure ends
   * the run: the schema save comes first, and the drops after it must not remove files the schema on disk still names. The
   * change is the committed one and this node already serves it from memory; what it did not persist comes back from the
   * entry the next restart replays, which the caller keeps replayable for it.
   *
   * @return {@code true} when every step succeeded
   */
  private boolean persistPublishedCompaction(final List<CallableNoReturn> persistence) {
    try {
      for (final CallableNoReturn action : persistence)
        action.call();
      return true;
    } catch (final Throwable e) {
      LogManager.instance().log(this, Level.SEVERE,
          "Error on persisting the published compaction of database '%s': the files it replaced stay, the log keeps the entry "
              + "replayable and the next restart replays it (issue #11240)", e, getName());
      return false;
    } finally {
      persistence.clear();
    }
  }

  /**
   * Waits for the Raft log to settle the entry of a compaction whose publication timed out (issue #11240), at most the
   * quorum timeout the publication already waited.
   *
   * @return {@code TRUE} when the log committed it, {@code FALSE} when it was truncated, {@code null} when this node could
   * not tell in time (or has no state machine to ask)
   */
  private Boolean awaitPublicationOutcome(final ArcadeStateMachine.PendingPublication pending) {
    if (pending == null)
      return null;
    final long timeout = server.getConfiguration().getValueAsLong(GlobalConfiguration.HA_QUORUM_TIMEOUT);
    try {
      return pending.awaitOutcome(timeout);
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
      return null;
    }
  }

  /**
   * Whether {@code failure} reports an entry the log committed although the publication failed afterwards
   * ({@link MajorityCommittedAllFailedException}): the change is published (issue #11240).
   */
  static boolean isCommittedPublishFailure(final Throwable failure) {
    return causeChainContains(failure, MajorityCommittedAllFailedException.class);
  }

  private static boolean invokeCompaction(final Callable<Boolean> compaction) throws IOException, InterruptedException {
    try {
      return compaction.call();
    } catch (final IOException | InterruptedException e) {
      throw e;
    } catch (final RuntimeException e) {
      throw e;
    } catch (final Exception e) {
      throw new IOException("Compaction failed", e);
    }
  }

  /**
   * Polls until the leader's FileManager recording session ends. Bounded by
   * {@link GlobalConfiguration#HA_QUORUM_TIMEOUT} so we never deadlock if a recorder thread
   * crashed without releasing the session; on timeout we proceed with the original ordering
   * race rather than locking up writes indefinitely.
   * <p>
   * Note: the TimeSeries compaction/append deadlock (issue #4458) is fixed at the source -
   * {@code TimeSeriesShard.appendSamples} no longer holds the compaction read lock while calling
   * this method, so Phase 4c can complete and end the recording session promptly. This timeout
   * remains as a defensive safety net for any other recorder thread that crashes mid-session; it
   * is intentionally retained, not dead code.
   */
  private boolean waitForActiveRecordingSession() {
    if (proxied.getFileManager().getRecordedChanges() == null)
      return true;
    final long timeout = server.getConfiguration().getValueAsLong(GlobalConfiguration.HA_QUORUM_TIMEOUT);
    final long deadline = System.currentTimeMillis() + timeout;
    while (proxied.getFileManager().getRecordedChanges() != null) {
      if (System.currentTimeMillis() >= deadline) {
        HALog.log(this, HALog.BASIC,
            "commit waited %dms for FileManager recording session and gave up; proceeding with TX_ENTRY",
            timeout);
        return false;
      }
      try {
        Thread.sleep(2);
      } catch (final InterruptedException ie) {
        Thread.currentThread().interrupt();
        return false;
      }
    }
    return true;
  }

  /**
   * The recording-session gate of a leader commit, counted (issue #12098). The commit is counted BEFORE it looks for a session,
   * and a schema session counts the commits AFTER it opened ({@link #awaitCommitsPastRecordingSessionGate()}), so the two cannot
   * miss each other: either the commit sees the session and waits for it, or the session sees the commit and waits for it to
   * end. A commit that finds a session stands aside while it waits, so the session does not wait for it in turn. One that gave
   * up waiting goes on, counted, as it did before the count existed.
   */
  private void passRecordingSessionGate() {
    while (true) {
      commitsPastRecordingSessionGate.incrementAndGet();
      if (proxied.getFileManager().getRecordedChanges() == null)
        break;
      commitsPastRecordingSessionGate.decrementAndGet();
      if (!waitForActiveRecordingSession()) {
        commitsPastRecordingSessionGate.incrementAndGet();
        break;
      }
    }
    gatedCommitsOfThisThread.get()[0]++;
  }

  private void leaveRecordingSessionGate() {
    gatedCommitsOfThisThread.get()[0]--;
    commitsPastRecordingSessionGate.decrementAndGet();
  }

  /**
   * Waits, with this schema session already open, for the leader commits that passed the gate of {@link #commit()} before it
   * opened (issue #12098). Each of them holds, or is waiting for, its commit file locks, and after the quorum round trip it
   * takes the shared lock again to conclude. Asking for the exclusive lock while one of them is in between deadlocks with them:
   * the concluding commit cannot re-enter the shared lock behind the queued writer, the writer waits for the commits inside
   * phase 1, and those wait under the shared lock for the concluding commit's file locks, until {@code commitLockTimeout}
   * fails them. No commit passes the gate while the session is open, so the count only goes down; the commits of this very
   * thread (a schema change run from inside a commit) are not waited for.
   * <p>
   * Bounded by the quorum timeout, after which the schema change is refused, retryably (issue #15660). It used to go on: a commit
   * past its phase 1 has already asked which indexes and views were registered since it began, and what the schema change scans
   * lacks its records until they are published, so the new index missed their entries (a UNIQUE one then accepted a duplicate) and
   * the new view their rows, and nothing said so.
   * <p>
   * A caller that already holds the database write lock ({@code TypeBuilder.create}) does not wait here: a commit counted at the
   * gate needs the read lock to end, so the wait could only run out. Under that lock no commit is inside phase 1, and
   * {@link #awaitPublicationOfPreparedCommits} waits for those past it, which are published without any lock.
   */
  private void awaitCommitsPastRecordingSessionGate() {
    if (proxied.isWriteLockedByCurrentThread())
      return;
    final int own = gatedCommitsOfThisThread.get()[0];
    if (commitsPastRecordingSessionGate.get() <= own)
      return;
    awaitCommitsOrRefuseSchemaChange(() -> Math.max(0, commitsPastRecordingSessionGate.get() - own));
  }

  /**
   * Waits, holding the database write lock and before the schema change touches anything, until the committed state of this node has
   * the records of every leader commit past its phase 1 (issue #15660). {@link #awaitCommitsPastRecordingSessionGate} normally
   * leaves none. It leaves some to a caller that held the write lock already, and to a commit that gave up waiting at the gate for
   * this very session and passed its phase 1 before the write lock was taken.
   * <p>
   * What is waited for is the publication of the pages, not the end of the commit: the apply thread publishes them without a
   * database lock, while the committing thread needs the read lock to end. A commit that was withdrawn is not waited for: if the
   * log has accepted its entry, its pages are still reserved, which is the second wait here, and if it has not, the leader refuses it
   * from now on (see {@link ArcadeStateMachine#startTransaction}).
   */
  private void awaitPublicationOfPreparedCommits(final ArcadeStateMachine exclusiveOn) {
    if (unsettledCommitsOfOtherThreads() > 0)
      awaitCommitsOrRefuseSchemaChange(this::unsettledCommitsOfOtherThreads);
    if (exclusiveOn != null && !exclusiveOn.awaitAcceptedEntriesApplied(getName(), RaftHAServer.CLIENT_REQUEST_TIMEOUT_MS))
      throw entriesInFlightRefusal();
  }

  private int unsettledCommitsOfOtherThreads() {
    if (preparedCommits.isEmpty())
      return 0;
    final Thread current = Thread.currentThread();
    int unsettled = 0;
    for (final PreparedCommit commit : preparedCommits.values())
      if (commit.committer != current && commit.isUnsettled())
        ++unsettled;
    return unsettled;
  }

  /** Waits for {@code pending} to reach zero, at most the quorum timeout, or refuses the schema change with a retryable error. */
  private void awaitCommitsOrRefuseSchemaChange(final IntSupplier pending) {
    final long started = System.currentTimeMillis();
    final long deadline = started + server.getConfiguration().getValueAsLong(GlobalConfiguration.HA_QUORUM_TIMEOUT);
    int left;
    while ((left = pending.getAsInt()) > 0) {
      boolean interrupted = false;
      if (System.currentTimeMillis() < deadline)
        try {
          Thread.sleep(1);
          continue;
        } catch (final InterruptedException ie) {
          Thread.currentThread().interrupt();
          interrupted = true;
        }
      final long waited = System.currentTimeMillis() - started;
      HALog.log(this, HALog.BASIC, "Schema change on database '%s' refused: %d commit(s) still in progress after %dms%s", getName(),
          left, waited, interrupted ? " (interrupted)" : "");
      throw new NeedRetryException("Database '" + getName() + "' still has " + left + " transaction(s) being committed on the leader "
          + (interrupted ? "and the wait for them was interrupted" : "after waiting " + waited + " ms for them")
          + ", so a schema change could miss their records. Nothing was changed. Please retry");
    }
  }

  /** The schema session marker stands for the whole rename, not only for the session that publishes it (issue #14585). */
  @Override
  public void runFileRenames(final Runnable renames) {
    schemaSessionMarker.fileRenamesStarted();
    try {
      renames.run();
    } finally {
      schemaSessionMarker.fileRenamesEnded(schemaSessionMarkerStillOwed);
    }
  }

  /**
   * Issue #9762: what the session that publishes a type rename would refuse is refused here, before the rename drains the flush
   * queue and opens it; the files move inside that session (issue #15037), so a refusal of the session finds nothing moved. A
   * replica cannot publish a schema change at all; and a peer that has not advertised
   * {@link PeerCapabilities#SCHEMA_FILE_RENAMES} would receive a schema naming files it does not have, there being no form of
   * the rename it could read instead. Asked of {@code peersMissingCapabilityNow}, not of the cache alone: the verdict has to be
   * the same whichever node asks (see the module's CLAUDE.md), and a leader that has just started has not filled its cache yet.
   */
  @Override
  public void checkFileRenamesCanBePublished() {
    if (!isLeader())
      throw schemaChangesNeedTheLeader();

    refuseWhilePeersMiss(PeerCapabilities.SCHEMA_FILE_RENAMES, "Refusing to rename files of database '" + getName() + "'",
        "so they could not move the renamed files and would lose the type's buckets on their next schema reload (issue #9762). Nothing was "
            + "renamed.", "to rename");
  }

  /** Refuses a schema change that a peer without {@code capability} would misread. */
  private void refuseWhilePeersMiss(final String capability, final String refusal, final String consequence, final String operation) {
    final RaftHAServer raft = raftHAServer;
    if (raft == null)
      return;

    final List<String> missing = raft.peersMissingCapabilityNow(capability);
    if (missing.isEmpty())
      return;

    final StringBuilder message = new StringBuilder(256);
    message.append(refusal).append(": peer(s) ").append(missing).append(" have not advertised the '").append(capability)
        .append("' capability, ").append(consequence);
    final PeerCapabilityRegistry registry = raft.getPeerCapabilityRegistry();
    for (final String peer : missing) {
      final String reason = registry != null ? registry.unknownReasonOf(peer) : null;
      if (reason != null)
        message.append(" Peer '").append(peer).append("': ").append(reason).append('.');
    }
    // No override, unlike the security entries (issue #9891): see PeerCapabilities.SCHEMA_FILE_RENAMES. Said in the
    // refusal so an operator does not go looking for one, nor reach for arcadedb.ha.securityEntryCapabilityGate.
    message.append(" Finish the rolling upgrade - or restore contact with those peers - and reissue the request. There is "
        + "no setting that overrides this refusal: ").append(operation).append(
        " while a peer is gone for good, remove it from the Raft configuration first.");
    throw new ClusterCapabilityNotReadyException(message.toString(), capability, missing);
  }

  /**
   * The refusal names the leader the way every leader refusal does ({@link RaftHAServer#getLeaderForRefusal}): by its HTTP
   * address, or by its server name when that address is this node's own, so it never sends the client back to the follower that
   * just refused it (issues #6191, #10060). No address at all still names nobody: the refusal stays the retryable one an
   * election in flight gets.
   */
  private ServerIsNotTheLeaderException schemaChangesNeedTheLeader() {
    final RaftHAServer raft = raftHAServer;
    final String leader = raft != null ? raft.getLeaderForRefusal() : null;
    // Holds on this node until leadership moves: a local retry would only repeat it (issue #9995)
    return new ServerIsNotTheLeaderException("Changes to the schema must be executed on the leader server",
        leader != null ? leader : "", true);
  }

  /**
   * Claims the file-manager recording session so this thread's schema change can be captured and shipped
   * as a {@code SCHEMA_ENTRY}, waiting for a session owned by another thread to be released first. In
   * practice that owner is an LSM compaction inside {@link #runWithCompactionReplication}: a second
   * schema change normally never gets this far, because the DDL entry points that take the database write
   * lock around the whole operation (e.g. {@code TypeBuilder.create}) serialize on it first.
   * <p>
   * The session used to be a single per-database slot with no owner, so a contended caller fell back to
   * running the DDL straight on the inner database: applied on the leader, proposed to nobody, nothing
   * thrown (#5728). The window it lost to is real work, not an instant - the owning session releases the
   * database write lock when its callback returns but keeps the session until its {@code replicateSchema()}
   * Raft round trip completes, which is why the divergence only appeared under load. Waiting is the only
   * correct answer here: unlike a compaction, a schema change cannot be deferred and rescheduled.
   * <p>
   * <b>The wait can run while the caller holds the database write lock</b>, since {@code TypeBuilder.create}
   * wraps the whole operation in {@code executeInWriteLock}. A contended schema change therefore stalls
   * writers on that database for as long as it polls. That is a deliberate trade: an availability pause
   * bounded by {@link GlobalConfiguration#HA_QUORUM_TIMEOUT}, in place of a leader that silently stops
   * replicating its schema. The bound is also what keeps the stall from becoming permanent if the session's
   * owner ever needs a lock this caller is holding - it gives up and throws rather than waiting forever.
   *
   * @throws TimeoutException if the session could not be claimed, so the caller fails loudly instead of
   *                          diverging. Interruption raises the same type - both mean "this schema change
   *                          never claimed the session", and callers already treat {@code TimeoutException}
   *                          as the non-retryable give-up signal - but says so in its message rather than
   *                          reporting an elapsed timeout that never elapsed.
   */
  private void acquireRecordingSession() {
    if (proxied.getFileManager().startRecordingChanges())
      return;

    final long timeout = server.getConfiguration().getValueAsLong(GlobalConfiguration.HA_QUORUM_TIMEOUT);
    final long started = System.currentTimeMillis();
    final long deadline = started + timeout;
    while (System.currentTimeMillis() < deadline) {
      try {
        Thread.sleep(2);
      } catch (final InterruptedException ie) {
        Thread.currentThread().interrupt();
        throw new TimeoutException("Interrupted while waiting for the file recording session to replicate a schema change on database '"
            + getName() + "'");
      }
      if (proxied.getFileManager().startRecordingChanges()) {
        // Logged because this wait can block writers on the database: an operator seeing writes pause
        // should find the reason here rather than having to infer it.
        HALog.log(this, HALog.BASIC,
            "Schema change on database '%s' waited %dms for the file recording session held by another thread",
            getName(), System.currentTimeMillis() - started);
        return;
      }
    }
    throw new TimeoutException("Timeout of " + timeout
        + "ms waiting for the file recording session to replicate a schema change on database '" + getName() + "'");
  }

  /**
   * The schema change as a DELTA against what the followers already hold (issue #6989), or null when the whole
   * document has to go out instead.
   * <p>
   * Null is returned - and the whole document shipped - whenever any of these is true:
   * <ul>
   *   <li>{@code arcadedb.ha.schemaDelta} is off, or some peer in the Raft configuration has not proved it can
   *       decode a delta - unknown, unreachable, stale, or running a build that predates the section (issue
   *       #7219). See {@link #schemaDeltaEnabled()}; both halves of that answer land in this one arm.</li>
   *   <li>Nothing has been shipped yet in this instance's lifetime, so there is no base to diff against.</li>
   *   <li>The Raft term moved since the cache was filled, so another node has been leader in between and what
   *       the followers hold is whatever IT shipped - see {@link #lastReplicatedSchema}. An unknown term
   *       ({@code -1}, which is what a division being restarted in place reports) counts as moved.</li>
   *   <li>The delta is not meaningfully smaller than the document - a bulk drop, a settings change that
   *       rewrites everything - in which case shipping it would cost the size of the document plus the delta's
   *       own key sets.</li>
   * </ul>
   */
  private SchemaDelta.Payload schemaDeltaFor(final JSONObject fullSchema) {
    final JSONObject base = lastReplicatedSchema;
    final long term = currentRaftTerm();

    if (!baseIsUsable(schemaDeltaEnabled(), base != null, lastReplicatedSchemaTerm, term)) {
      if (base != null)
        HALog.log(this, HALog.DETAILED,
            "Shipping the whole schema for database '%s': the cached base was shipped in term %d, this node is "
                + "in term %d",
            getName(), lastReplicatedSchemaTerm, term);
      else
        HALog.log(this, HALog.DETAILED,
            "Shipping the whole schema for database '%s': no schema has been replicated from this node yet, so "
                + "there is no base to diff against",
            getName());
      return null;
    }

    final String deltaJson = SchemaDelta.compute(base, fullSchema).toString();
    if (!deltaIsWorthShipping(deltaJson.length(), lastFullSchemaLength)) {
      logSchemaDeltaDeclined(deltaJson.length(), lastFullSchemaLength);
      return null;
    }

    return new SchemaDelta.Payload(base.getLong(SchemaDelta.SCHEMA_VERSION, -1L), deltaJson);
  }

  /**
   * Whether the cached base can be diffed against at all: the setting is on, a base exists, and the Raft term
   * has not moved since it was cached.
   * <p>
   * Static and side-effect-free so the arms can be pinned without a cluster, the way
   * {@link #partitionAbandonedFiles} is: forcing a re-election in an integration test to reach the term arm is
   * expensive and flaky, and this is the branch whose failure mode is silent - it does not break replication,
   * it just quietly stops the feature from ever engaging, which is exactly how the two defects the integration
   * test caught behaved.
   *
   * @param currentTerm the term this node is in, or {@code -1} when it cannot be read (a division restarting in
   *                    place). Unknown counts as moved: we cannot show the cache is still valid.
   */
  // @VisibleForTesting
  static boolean baseIsUsable(final boolean enabled, final boolean hasBase, final long cachedTerm,
      final long currentTerm) {
    return enabled && hasBase && currentTerm >= 0 && currentTerm == cachedTerm;
  }

  /**
   * Whether a delta is small enough to be worth shipping in place of the document.
   * <p>
   * Halving is the bar because the Raft entry is not the only cost a delta avoids: the follower still parses and
   * rewrites whatever arrives, so a "delta" worth most of the document buys nothing and costs the authoritative
   * key sets on top.
   * <p>
   * The yardstick is deliberately loose. {@code lastFullSchemaLength} is refreshed only when a WHOLE document
   * ships, so on a schema that keeps growing through delta-only entries it drifts below the real document size
   * and the bar tightens. That errs the safe way - the worst case is one extra whole-document entry, which
   * immediately re-primes the yardstick - and tracking the true size would mean rendering the document on every
   * DDL, which is the cost this whole path exists to avoid.
   *
   * @param lastFullSchemaLength the length of the last whole document shipped, or {@code 0} when none has been
   *                             (nothing to compare against, so the delta is taken)
   */
  // @VisibleForTesting
  static boolean deltaIsWorthShipping(final int deltaLength, final int lastFullSchemaLength) {
    return lastFullSchemaLength <= 0 || deltaLength * 2L < lastFullSchemaLength;
  }

  /**
   * Whether this cluster may ship schema deltas right now: the setting allows it AND every peer in the Raft
   * configuration has proved it can decode one (issue #7219).
   * <p>
   * The setting is read off the SERVER's configuration, like every other {@code SCOPE.SERVER} setting this class
   * consults ({@code HA_QUORUM_TIMEOUT}, {@code HA_FORWARD_LEADER_WAIT_TIMEOUT_MS}): the per-database
   * {@code ContextConfiguration} does not carry what a server-scoped setting was set to, so reading it there
   * silently answers "default".
   * <p>
   * <b>The capability half is what makes the setting safe to default to on.</b> A delta rides an optional trailing
   * section of {@code SCHEMA_ENTRY}; a node predating that section stops decoding before it, sees an entry with an
   * empty {@code schemaJson}, applies nothing and diverges with no error. Until #7219 nothing could tell the leader
   * that such a peer was in the cluster, so the setting carried an operator instruction ("upgrade every node
   * first") that nothing enforced. Now the leader asks - {@link RaftHAServer#peersMissingCapability} - and any peer
   * that is unknown, unreachable, stale or explicitly without the capability sends the whole document instead.
   * <p>
   * Read on every schema change rather than cached, so a peer that stops answering stops receiving deltas from the
   * next DDL on, and one that finishes upgrading starts receiving them without a leader restart.
   */
  private boolean schemaDeltaEnabled() {
    if (server == null || !server.getConfiguration().getValueAsBoolean(GlobalConfiguration.HA_SCHEMA_DELTA))
      return false;

    final RaftHAServer raft = raftHAServer;
    if (raft == null)
      // No Raft server to ask, so nothing has proved it can decode a delta. The same answer the capability
      // registry gives for an unknown peer, for the same reason.
      return false;

    final List<String> missing = raft.peersMissingCapability(PeerCapabilities.SCHEMA_DELTA);
    if (missing.isEmpty())
      return true;

    logSchemaDeltaWithheld(missing);
    return false;
  }

  /**
   * Reports, at most once per {@link #SCHEMA_DELTA_WITHHELD_LOG_THROTTLE_MS} per database, that deltas are
   * configured but withheld and WHICH peers withheld them.
   * <p>
   * The whole failure mode this replaces was silent, and a mechanism that silently declines to engage is only
   * marginally better than one that silently diverges: an operator who has turned the setting on and sees no
   * change in entry sizes needs to be told that peer {@code arcadedb2} has not answered, not left to infer it.
   * Throttled because the alternative is a line per DDL, and a bulk migration is thousands of them.
   */
  private void logSchemaDeltaWithheld(final List<String> peersMissingTheCapability) {
    final long now = System.currentTimeMillis();
    final long last = lastSchemaDeltaWithheldLog;
    if (now - last < SCHEMA_DELTA_WITHHELD_LOG_THROTTLE_MS)
      return;
    // Racy by design: two DDL threads crossing the window at the same instant cost one duplicate line, which is
    // a far better trade than a lock on the schema-replication path.
    lastSchemaDeltaWithheldLog = now;
    LogManager.instance().log(this, Level.INFO,
        "Schema changes on database '%s' are shipping as whole documents even though %s is on: peer(s) %s have not "
            + "advertised the '%s' capability, so a delta could not be decoded there (issue #7219). Upgrade or "
            + "restore contact with those peers and deltas resume by themselves.",
        getName(), GlobalConfiguration.HA_SCHEMA_DELTA.getKey(), peersMissingTheCapability,
        PeerCapabilities.SCHEMA_DELTA);
  }

  /**
   * Reports, at most once per {@link #SCHEMA_DELTA_WITHHELD_LOG_THROTTLE_MS} per database, that a delta was computed
   * and thrown away because it was not at least twice as small as the last whole document (issue #11489). Without
   * the line a cluster shipping 100+ MB schema documents on every LSM compaction gave no hint that the delta path
   * had engaged and been declined, nor how big either side was.
   */
  private void logSchemaDeltaDeclined(final int deltaLength, final int lastFullSchemaLength) {
    final long now = System.currentTimeMillis();
    if (now - lastSchemaDeltaDeclinedLog < SCHEMA_DELTA_WITHHELD_LOG_THROTTLE_MS)
      return;
    // Racy by design, as logSchemaDeltaWithheld: a duplicate line is cheaper than a lock on this path.
    lastSchemaDeltaDeclinedLog = now;
    LogManager.instance().log(this, Level.INFO,
        "Schema change on database '%s' is shipping as a whole document: the delta is %d characters, which is not "
            + "less than half of the last whole document (%d characters), so it was declined as not worth shipping "
            + "(issue #11489)",
        getName(), deltaLength, lastFullSchemaLength);
  }

  /** The Raft term this node is in, or {@code -1} when it cannot be read (no server, division restarting). */
  private long currentRaftTerm() {
    final RaftHAServer raft = raftHAServer;
    return raft != null ? raft.getCurrentTerm() : -1L;
  }

  /**
   * Records the schema document the followers now hold, so the NEXT change can be diffed against it (issue
   * #6989). Call only once the entry carrying it has actually been replicated.
   *
   * <p>
   * <b>The three fields are written separately, not swapped atomically</b>, and what makes that safe is that both
   * callers - {@code recordFileChanges} and {@code runWithCompactionReplication} - hold this database's file
   * RECORDING SESSION, which is exclusive per database (compaction defers rather than nesting when a session is
   * already open). That invariant is inherited from a lock taken much earlier in the call chain and nothing at
   * this call site enforces it, so it is checked here rather than only asserted in prose: whoever changes the
   * recording-session mechanism gets a log line rather than a silently torn cache. Warn-only deliberately - a
   * torn base costs one extra whole-document entry, and failing replication over a diagnostic would be a far
   * worse trade.
   *
   * @param fullSchemaLength the length of the whole document when that is what was shipped, or {@code -1} when a
   *                         delta was shipped and the last known whole-document length therefore still stands as
   *                         the yardstick {@link #schemaDeltaFor} sizes the next delta against
   */
  private void rememberReplicatedSchema(final JSONObject fullSchema, final int fullSchemaLength) {
    if (!proxied.getFileManager().isRecordingChangesOnCurrentThread())
      LogManager.instance().log(this, Level.WARNING,
          "Schema delta base for database '%s' updated outside a file recording session; the session is what "
              + "serializes the two writers, so this cache can now be torn (issue #6989)", getName());

    // Only retained when deltas can actually ship: the document is the size of the schema, and a cluster that
    // cannot use it would otherwise pay several MB per replicated database for a base nothing will ever diff
    // against. Deliberately the SAME predicate the emission gate uses (issue #7219), so a cluster holding a base
    // is exactly a cluster that could ship a delta from it - a peer that has not advertised the capability
    // releases the base too, rather than leaving the leader paying for a diff it may not send.
    //
    // The cost of the predicate flipping back to true - the setting turned on at runtime, or the last peer
    // finishing its upgrade - is one more whole-document entry, because the base is null until then, which is
    // already one of the fallback arms.
    final boolean wanted = schemaDeltaEnabled();
    lastReplicatedSchema = wanted ? fullSchema : null;
    lastReplicatedSchemaTerm = wanted ? currentRaftTerm() : -1L;
    if (fullSchemaLength >= 0) {
      lastFullSchemaLength = fullSchemaLength;
      schemaDocumentsShipped.incrementAndGet();
    } else
      schemaDeltasShipped.incrementAndGet();
  }

  /** Schema changes this database has shipped as a delta since it opened - see {@link #schemaDeltasShipped}. */
  public long getSchemaDeltasShipped() {
    return schemaDeltasShipped.get();
  }

  /** Schema changes this database has shipped as a whole document since it opened. */
  public long getSchemaDocumentsShipped() {
    return schemaDocumentsShipped.get();
  }

  /**
   * Cross-references a {@code SCHEMA_ENTRY} payload to highlight when the in-memory schema JSON
   * being shipped names indexes whose backing file is NOT in {@code addFiles}. Such names are the
   * symptom mdre observed as "Cannot find indexes [...]" warnings on followers (issue #4083) -
   * with this trace the leader's outbound payload becomes inspectable so we can pin the
   * divergence to (a) wrong file naming captured during the recording session, (b) schema
   * mutations made outside the session, or (c) a missing addFiles entry from a prior compaction
   * that lingered in the in-memory schema.
   */
  private void logSchemaPayloadDiagnostics(final String origin, final String schemaJson,
      final Map<Integer, String> addFiles, final Map<Integer, String> removeFiles) {
    HALog.log(this, HALog.DETAILED, "[%s] addFiles=%s", origin, addFiles);
    HALog.log(this, HALog.DETAILED, "[%s] removeFiles=%s", origin, removeFiles);

    if (schemaJson == null || schemaJson.isEmpty())
      return;

    try {
      final JSONObject root = LocalSchema.parseSchemaJSON(schemaJson);
      final JSONObject types = root.has("types") ? root.getJSONObject("types") : null;
      if (types == null)
        return;

      // Build a set of index names (component name level) that are accounted for by the addFiles
      // entries shipped in this SCHEMA_ENTRY. addFiles values are full file names like
      // "BulkRace_0_<nanos>.13.65536.v0.umtidx"; the schema "indexes" key strips the trailing
      // dot-separated tail so we compare on a stable prefix.
      final Set<String> shippedIndexNames = new HashSet<>();
      for (final String fullName : addFiles.values()) {
        final int firstDot = fullName.indexOf('.');
        shippedIndexNames.add(firstDot > 0 ? fullName.substring(0, firstDot) : fullName);
      }

      for (final String typeName : types.keySet()) {
        if (!(types.get(typeName) instanceof JSONObject type))
          continue;
        if (!type.has("indexes"))
          continue;
        final JSONObject indexes = type.getJSONObject("indexes");
        for (final String idxName : indexes.keySet()) {
          final boolean shipped = shippedIndexNames.contains(idxName);
          HALog.log(this, HALog.DETAILED,
              "[%s] schemaJson.types.%s.indexes['%s'] %s",
              origin, typeName, idxName, shipped ? "= matched in addFiles" : "= NOT in addFiles (orphan candidate)");
        }
      }
    } catch (final RuntimeException e) {
      HALog.log(this, HALog.DETAILED,
          "[%s] schema JSON parse failed for diagnostics: %s", origin, e.getMessage());
    }
  }

  /**
   * Page count of every registered paginated component, keyed by file id. Taken before a compaction so
   * {@link #pagesGrownDuringSession} can tell which pre-existing files it appended to (issue #5443).
   */
  private Map<Integer, Integer> snapshotPageCounts() {
    final Map<Integer, Integer> counts = new HashMap<>();
    for (final ComponentFile componentFile : proxied.getFileManager().getFiles()) {
      if (componentFile == null)
        continue;
      final int fileId = componentFile.getFileId();
      // getFileByIdIfExists(), not getFileById(): the latter THROWS on an id the schema does not know,
      // and this walks every file the FileManager holds - a dropped file leaves a null slot in the
      // schema's list, so one of those would abort the whole compaction replication instead of being
      // skipped, which is what the type test below reads as if it were doing.
      if (proxied.getSchema().getEmbedded().getFileByIdIfExists(fileId) instanceof PaginatedComponent component)
        counts.put(fileId, component.getTotalPages());
    }
    return counts;
  }

  /**
   * File ids of pre-existing paginated components that gained pages during the compaction session, mapped
   * to the page number the new pages start at. Files created by the session are excluded: they are shipped
   * whole. A file that shrank (or is new) contributes nothing. A file the compaction first rolled back (issue #16394) starts at the
   * count it was rolled back to, see {@link #compactionRollsBackPagesOf}.
   * <p>
   * <b>Invariant this relies on:</b> a compaction only ever APPENDS to a pre-existing file, and touches no
   * interior page other than the root page 0 that registers the appended series - which is why the caller
   * ships page 0 alongside the appended range. A compaction path that rewrote an interior page in place
   * would not be replicated by this, and the follower's index would go short again exactly as in #5443.
   * Any change to the compaction write path has to preserve that, or teach this method to track the pages
   * it dirtied instead of only how many it added.
   */
  private Map<Integer, Integer> pagesGrownDuringSession(final Map<Integer, Integer> before,
      final Map<Integer, String> createdFiles) {
    final Map<Integer, Integer> grown = new HashMap<>();
    for (final Map.Entry<Integer, Integer> entry : snapshotPageCounts().entrySet()) {
      final int fileId = entry.getKey();
      if (createdFiles.containsKey(fileId))
        continue;
      final Integer pagesBefore = before.get(fileId);
      if (pagesBefore != null && entry.getValue() > pagesBefore)
        grown.put(fileId, pagesBefore);
    }
    return grown;
  }

  /**
   * Serializes every page of a newly created paginated file (e.g. an LSM index compaction output) as
   * synthetic WAL, split into as many self-contained WAL transactions as needed to keep each one
   * within {@code maxChunkBytes}.
   * <p>
   * Issue #4743: this used to produce ONE WAL entry covering the whole file. Because the whole file
   * then rode a single {@code SCHEMA_ENTRY}, the Raft entry size grew with the index: a 517k-key
   * index produced a 21.5MB entry, and Ratis rejects a single log entry above
   * {@code arcadedb.ha.appendBufferSize} (4MB by default) with a {@code StateMachineException} that
   * makes the LEADER STEP DOWN - so a big-enough index made compaction topple every elected leader
   * in turn and the cluster never recovered. It also allocated the entire file on the heap at once.
   * <p>
   * Each chunk covers a contiguous page range and carries {@code txId=-1}, which makes followers
   * {@code forceApply} it without a version-gap check, so the chunks are order-independent among
   * themselves and individually idempotent on replay.
   *
   * @param maxChunkBytes soft cap for one chunk; always at least one page per chunk, so a single
   *                      page bigger than the cap still ships (and is caught by the group committer's
   *                      hard pre-check with an actionable error)
   *
   * @return number of chunks appended to {@code walOut}
   */
  private int appendFilePagesAsWal(final int fileId, final long maxChunkBytes, final List<byte[]> walOut,
      final List<Map<Integer, Integer>> bucketDeltasOut, final int fromPage) throws IOException {
    final PaginatedComponentFile file = (PaginatedComponentFile) proxied.getFileManager().getFile(fileId);
    final int pageSize = file.getPageSize();

    // #5443: the page COUNT and the page CONTENT must both come from the page manager, never from the
    // file on disk. The count used below is PaginatedComponent.getTotalPages(), which is bumped synchronously at
    // commit and so includes pages that are published but not yet written; the FILE's own
    // PaginatedComponentFile.getTotalPages() advances only once a physical write has landed, so it only sees
    // what the asynchronous writer has already persisted: a compaction that has just published 13 pages
    // can still measure 10 on disk. Serializing from the file then shipped a TRUNCATED index - the
    // follower's compacted sub-index came out three pages short, and every key that lived in them became
    // unfindable there while the records themselves replicated normally. The component knows the real
    // count, and getImmutablePage() resolves each page through the cache and the pending-flush queue
    // before falling back to disk, so both are correct regardless of flush timing.
    // Only the component knows how many pages really exist: the file's own count is what is on disk, and
    // trusting it is exactly what left followers with a short index. No caller can hand us anything else -
    // the ids come from addFiles or from snapshotPageCounts(), which already filtered on PaginatedComponent -
    // so a miss here is a bug in the caller, and it fails rather than quietly shipping a truncated range.
    if (!(proxied.getSchema().getEmbedded().getFileByIdIfExists(fileId) instanceof PaginatedComponent component))
      throw new IllegalStateException(
          "Cannot replicate file id '" + fileId + "' of database '" + getName()
              + "': it is not a registered paginated component, so its real page count is unknown");

    final int totalPages = component.getTotalPages();

    if (totalPages <= fromPage)
      return 0;

    final int perPageWalSize = walPerPageSize(pageSize);

    // The root page carries the series registry: an appended series is invisible until page 0 says it
    // exists, so a partial ship must always include it. Without this the follower stores the new pages
    // and still reports the old entry count - which is exactly how issue #5443 stayed silent.
    if (fromPage > 0)
      appendPageRangeAsWal(fileId, pageSize, 0, 1, walOut, bucketDeltasOut);

    final long budget = maxChunkBytes - WAL_CHUNK_FRAMING_SIZE;
    final int pagesToShip = totalPages - fromPage;
    final int pagesPerChunk = budget >= perPageWalSize ? (int) Math.min(pagesToShip, budget / perPageWalSize) : 1;

    int chunks = 0;
    for (int firstPage = fromPage; firstPage < totalPages; firstPage += pagesPerChunk) {
      appendPageRangeAsWal(fileId, pageSize, firstPage, Math.min(pagesPerChunk, totalPages - firstPage),
          walOut, bucketDeltasOut);
      chunks++;
    }

    return chunks;
  }

  /**
   * Framing a WAL chunk carries: txId, timestamp, page count, segment size, then the trailing segment
   * size and magic number. Both the chunking maths and the buffer that gets written have to agree on
   * these three, so neither computes them for itself.
   */
  private static final int WAL_CHUNK_FRAMING_SIZE = 2 * Long.BYTES + 3 * Integer.BYTES + Long.BYTES;

  /** Bytes of a page that travel in the WAL: everything after the page header. */
  private static int walPageDeltaSize(final int pageSize) {
    return pageSize - BasePage.PAGE_HEADER_SIZE;
  }

  /** Per-page WAL cost: the six ints of the page record, plus the delta itself. */
  private static int walPerPageSize(final int pageSize) {
    return 6 * Integer.BYTES + walPageDeltaSize(pageSize);
  }

  /**
   * Serializes {@code pageCount} pages starting at {@code firstPage} as one synthetic WAL transaction.
   * <p>
   * Both the page count and the content come from the page manager, never from the file: the count is
   * {@code PaginatedComponent.getTotalPages()}, which includes pages pending persistence, where the file's own
   * {@code PaginatedComponentFile.getTotalPages()} advances only once a physical write has landed - and reading the
   * file directly can serialize a page that has not been written yet.
   */
  private void appendPageRangeAsWal(final int fileId, final int pageSize, final int firstPage,
      final int pageCount, final List<byte[]> walOut, final List<Map<Integer, Integer>> bucketDeltasOut)
      throws IOException {
    final int deltaSize = walPageDeltaSize(pageSize);
    final int segmentSize = pageCount * walPerPageSize(pageSize);

    final ByteBuffer walBuf = ByteBuffer.allocate(WAL_CHUNK_FRAMING_SIZE + segmentSize);
    walBuf.putLong(-1L); // txId=-1 → forceApply on followers
    walBuf.putLong(System.currentTimeMillis());
    walBuf.putInt(pageCount);
    walBuf.putInt(segmentSize);

    for (int pageNum = firstPage; pageNum < firstPage + pageCount; pageNum++) {
      final BasePage page = proxied.getPageManager()
          .getImmutablePage(new PageId(proxied, fileId, pageNum), pageSize, false, true);

      walBuf.putInt(fileId);
      walBuf.putInt(pageNum);
      walBuf.putInt(BasePage.PAGE_HEADER_SIZE);  // changesFrom = 8
      walBuf.putInt(pageSize - 1);               // changesTo
      walBuf.putInt((int) page.getVersion());
      walBuf.putInt(page.getContentSize());

      // Absolute bulk copy: it leaves both positions alone, so the shared page buffer is never
      // disturbed, and it does not care whether either side is heap-backed.
      walBuf.put(walBuf.position(), page.getContent(), BasePage.PAGE_HEADER_SIZE, deltaSize);
      walBuf.position(walBuf.position() + deltaSize);
    }

    walBuf.putInt(segmentSize);
    walBuf.putLong(WALFile.MAGIC_NUMBER);

    walOut.add(walBuf.array());
    bucketDeltasOut.add(Collections.emptyMap());
  }

  /**
   * Replicates the settings changed in this database's {@code configuration.json} to every node instead of writing
   * them here only (issue #9763).
   * <p>
   * {@code ALTER DATABASE} and the "set database setting" command change the in-memory configuration and then call
   * this. It used to proxy straight to {@link LocalDatabase#saveConfiguration()}: the setting was in force, and on
   * disk, on the node that ran the command alone, so the followers - and whichever of them became leader after a
   * failover - kept the previous value. {@code arcadedb.dateImplementation} made that a wrong read, not only a
   * tuning drift. Every DATABASE-scope setting changed this way is cluster-wide.
   * <p>
   * What is shipped is the difference between memory and this node's {@code configuration.json}
   * ({@link LocalDatabase#pendingConfigurationChanges()}), and every node, the originator included, applies it on top
   * of its own configuration. Not the whole document: one composed from this node's view would overwrite, cluster-wide,
   * a change another node committed that this one had not applied yet. The difference is computed and submitted under
   * a lock, so two changes made on this node are submitted in order. Refused before anything is submitted when a peer
   * cannot decode the entry yet (the same interlock as the replicated security documents), or when this node is no
   * longer a member of the cluster and would never apply it; the caller then undoes its in-memory change. An entry
   * dispatched before the wait gave up ({@link ReplicationDispatchedTimeoutException}, an engine
   * {@code TransactionOutcomeUnknownException}) may still commit: the caller then settles the setting on what this
   * node's {@code configuration.json} holds, which the apply of that entry writes, instead of undoing it (issue #9904).
   */
  @Override
  public void saveConfiguration() throws IOException {
    final RaftHAServer raft = raftHAServer;
    if (raft == null) {
      proxied.saveConfiguration();
      return;
    }
    replicateConfiguration(raft, null, null);
  }

  /**
   * Replicates the change to the setting {@code key} alone, which {@code ALTER DATABASE} and the "set database setting"
   * command just put in force (issue #9959). {@link #saveConfiguration()} ships every setting memory holds that this
   * node's {@code configuration.json} does not, and that includes a value ANOTHER statement on this node has put in
   * force and not submitted yet, since the in-memory store and the submit are not one step. Carried in this entry, it
   * committed cluster-wide even when that statement's own save was then refused, and its caller was told nothing had
   * changed. The entry names one setting, so it cannot carry another statement's change, whatever the interleaving.
   * <p>
   * The value it carries is the one in memory when the entry is built, which is another statement's when that statement
   * stored the SAME setting in between (issue #10108): {@link #saveConfiguration(LocalDatabase.SettingChange)} is what the
   * statements call, and ships the value their change set. This one is for a caller that has no such change.
   */
  @Override
  public void saveConfiguration(final String key) throws IOException {
    final RaftHAServer raft = raftHAServer;
    if (raft == null) {
      proxied.saveConfiguration(key);
      return;
    }
    replicateConfiguration(raft, key, null);
  }

  /**
   * Replicates the setting {@code change} stored, with the value it stored (issue #10108). The entry was captured when the
   * value went in, under the lock the apply of a replicated change takes, so it is this statement's whatever another
   * statement stores on the same setting before this one reaches its save. Without that, the entry carried the value memory
   * held at submit time: statement A's committed entry held statement B's value, and when B's own submit was refused its
   * caller was told that nothing had been submitted, so that nothing had changed anywhere in the cluster.
   */
  @Override
  public void saveConfiguration(final LocalDatabase.SettingChange change) throws IOException {
    final RaftHAServer raft = raftHAServer;
    if (raft == null) {
      proxied.saveConfiguration(change);
      return;
    }
    replicateConfiguration(raft, change.key(), change);
  }

  /**
   * Submits the configuration change: the one {@code change} made, the one to {@code key} as memory holds it now when there
   * is no change, or every pending change when {@code key} is null, and waits for this node to apply it. See
   * {@link #saveConfiguration()}.
   */
  private void replicateConfiguration(final RaftHAServer raft, final String key, final LocalDatabase.SettingChange change)
      throws IOException {
    refuseWhileRemovedFromConfiguration("change the database configuration");
    SecurityEntryCapabilityGate.requireEveryPeerCanDecode(server, raft, RaftLogEntryType.DATABASE_CONFIGURATION_ENTRY,
        "configuration of database '" + getName() + "'");

    final long committedLogIndex;
    synchronized (configurationReplicationLock) {
      final String changes = change != null ?
          proxied.pendingConfigurationChange(change) :
          key != null ? proxied.pendingConfigurationChange(key) : proxied.pendingConfigurationChanges();
      if (changes == null)
        // Nothing this node holds that its file does not: the value set was already the stored one
        return;
      committedLogIndex = RaftHAServer.requireTransactionBroker(raft).replicateDatabaseConfiguration(getName(), changes);
    }
    // The apply on THIS node is what writes the file here too, so the caller reads its own change back from disk once
    // this returns. Lenient: the entry is committed cluster-wide whatever the wait says, so a failure of the wait itself
    // must not reach the caller, which would undo a committed change on this node alone.
    try {
      raft.waitForAppliedIndex(getName(), committedLogIndex);
    } catch (final RuntimeException e) {
      LogManager.instance().log(this, Level.WARNING,
          "The configuration change of database '%s' committed at index %d, but waiting for it to apply on this node "
              + "failed: %s", getName(), committedLogIndex, e.getMessage());
    }
  }

  @Override
  public long getLastUpdatedOn() {
    return proxied.getLastUpdatedOn();
  }

  @Override
  public long getLastUsedOn() {
    return proxied.getLastUsedOn();
  }

  @Override
  public long getOpenedOn() {
    return proxied.getOpenedOn();
  }

  @Override
  public Map<String, Object> alignToReplicas() {
    return proxied.alignToReplicas();
  }

  @Override
  public SecurityManager getSecurity() {
    return proxied.getSecurity();
  }

  @Override
  public boolean isLeader() {
    return raftHAServer != null && raftHAServer.isLeader();
  }

  /**
   * The term is read on both sides of the role (issue #14339): the role and the term are two reads of the division, and a term that
   * did not move while this node was seen leading is a term it led in. Leading again after an election is another term, so a caller
   * holding the earlier one sees the difference.
   */
  @Override
  public long getLeadershipTerm() {
    final RaftHAServer raft = raftHAServer;
    if (raft == null)
      return -1L;
    final long term = raft.getCurrentTerm();
    if (term < 0 || !raft.isLeader() || raft.getCurrentTerm() != term)
      return -1L;
    return term;
  }

  /** On the leader, queues the run that creates them (issue #14339); nothing on a node that does not lead. */
  @Override
  public void pendingIndexRebuildsLeftByATruncate() {
    final RaftHAServer raft = raftHAServer;
    if (raft != null)
      raft.recoverPendingIndexRebuildsOfOpenedDatabase(proxied.getName(), proxied);
  }

  @Override
  public String getLeaderHttpAddress() {
    return raftHAServer != null ? raftHAServer.getLeaderHttpAddress() : null;
  }

  @Override
  public HAServerPlugin.QUORUM getQuorum() {
    // Raft consensus is inherently majority-based
    return HAServerPlugin.QUORUM.MAJORITY;
  }

  @Override
  public void createInReplicas() {
    refuseWhileRemovedFromConfiguration("install the database cluster-wide");
    final ArcadeStateMachine exclusiveOn = beginLeaderExclusive();
    try {
      final RaftHAServer raft = requireRaftServer();
      RaftHAServer.requireTransactionBroker(raft).replicateInstallDatabase(getName(), false);
    } catch (final TransactionException e) {
      throw e;
    } catch (final Exception e) {
      throw new TransactionException("Error sending install-database entry via Raft for database '" + getName() + "'", e);
    } finally {
      endLeaderExclusive(exclusiveOn);
    }
    LogManager.instance().log(this, Level.INFO, "Database '%s' install-database entry committed via Raft", getName());
  }

  @Override
  public void createInReplicas(final boolean forceSnapshot) {
    refuseWhileRemovedFromConfiguration("install the database cluster-wide");
    final ArcadeStateMachine exclusiveOn = beginLeaderExclusive();
    try {
      final RaftHAServer raft = requireRaftServer();
      // The install a restore forces is fenced to the leadership that held the database for it (issue #10974)
      RaftHAServer.requireTransactionBroker(raft).replicateInstallDatabase(getName(), forceSnapshot,
          raft.restoreFenceTerm(getName()));
    } catch (final TransactionException e) {
      throw e;
    } catch (final Exception e) {
      throw new TransactionException("Error sending install-database entry via Raft for database '" + getName() + "'", e);
    } finally {
      endLeaderExclusive(exclusiveOn);
    }
    LogManager.instance()
        .log(this, Level.INFO, "Database '%s' install-database (forceSnapshot=%s) entry committed via Raft", getName(),
            forceSnapshot);
  }

  /**
   * Drops this database across the cluster and does not return until this node's OWN copy is gone, not merely
   * once the drop entry is Raft-committed.
   * <p>
   * {@code submitAndWait}'s return is the committed log index, not proof of a local apply: the state machine
   * applies entries asynchronously on every node, leader included - there is no local-commit fast path here the
   * way a transaction has one, so unlike {@link #replicateAndConclude} there is no leader/follower split to make,
   * every caller waits the same way. Without the wait, {@code ServerControlPlane.dropDatabase}'s {@code finally}
   * released {@link com.arcadedb.engine.MaintenanceCoordinator.Operation#DROP} as soon as the entry committed,
   * which can be before {@code ArcadeStateMachine.applyDropDatabaseEntry} has actually deleted the directory here
   * - so a backup, restore, import or export admitted into the now-free slot could start reading or writing a
   * directory the apply thread was still in the middle of deleting. Exactly the #5503 async-apply gap, on the
   * drop path this time (issue #7641, review of PR #7649).
   * <p>
   * {@code throwOnTimeout=true}: a timeout here means this node cannot prove its own copy is gone, and the
   * caller's slot is about to be released regardless (the {@code finally} in {@code ServerControlPlane}) - so
   * silently returning would hand out the "drop finished" guarantee on nothing but hope. Throwing surfaces a
   * clear failure instead of a directory that might still be there when the next operation starts.
   * <p>
   * An entry the majority committed and not every peer confirmed ({@link MajorityCommittedAllFailedException}, the ALL
   * quorum) is applied here like any other, so it is waited for too before the exception is rethrown (issue #15760): the
   * restore that replaces the database goes on after it, and must not swap its files in ahead of the delete.
   * <p>
   * The caller must hold this database's maintenance slot as an exclusive operation ({@code DROP}, or
   * {@code RESTORE} for the drop a restore performs): the local apply of the entry relies on it rather than
   * reserving the slot a second time (issue #8035, see {@link LocalDropVerbs}).
   */
  @Override
  public void dropInReplicas() {
    // Issue #9510: before the entry is submitted. A removed node's drop was committed by the leader, dropped the
    // database on every member, and then timed out here waiting for an apply this node never receives.
    refuseWhileRemovedFromConfiguration("drop the database");
    final long committedLogIndex;
    // Exclusive until this node has applied the drop (issue #7438): an entry of another node that wins the append race
    // against the drop would otherwise be published on a database the drop has just closed, and surface as a
    // transaction committed remotely that its originator never sees applied.
    final ArcadeStateMachine exclusiveOn = beginLeaderExclusive();
    try {
      final RaftHAServer raft = requireRaftServer();
      // Registered for the length of the submit and the wait (issue #8035): the caller holds this database's
      // maintenance slot, and the apply of this entry on THIS node reserves the same slot before it drops the
      // database. The registration is how the apply knows the slot is already held for it, rather than waiting on
      // the request thread that is waiting on it.
      final LocalDropVerbs localDropVerbs = raft.getLocalDropVerbs();
      final LocalDropVerbs.Registration registration = localDropVerbs.register(getName());
      try {
        // The drop of a target a restore replaces is fenced to the leadership that held it for the restore (issue #10974)
        committedLogIndex = RaftHAServer.requireTransactionBroker(raft).replicateDropDatabase(getName(),
            raft.restoreFenceTerm(getName()));
        raft.waitForAppliedIndex(getName(), committedLogIndex, true);
      } catch (final MajorityCommittedAllFailedException e) {
        if (e.getLogIndex() >= 0)
          try {
            raft.waitForAppliedIndex(getName(), e.getLogIndex(), true);
          } catch (final RuntimeException notApplied) {
            // Still committed, which is what the caller must be told
            e.addSuppressed(notApplied);
          }
        throw e;
      } finally {
        localDropVerbs.release(getName(), registration);
      }
    } catch (final TransactionException e) {
      throw e;
    } catch (final Exception e) {
      // Covers both phases behind one message deliberately: a caller cannot act differently on "the entry never
      // committed" versus "it committed but this node cannot prove it applied the delete locally" - either way
      // the drop is not confirmed done on this node, and ServerControlPlane.dropDatabase's finally is about to
      // release the DROP slot regardless.
      throw new TransactionException("Error dropping database '" + getName() + "' via Raft", e);
    } finally {
      endLeaderExclusive(exclusiveOn);
    }
    LogManager.instance().log(this, Level.INFO, "Database '%s' drop-database entry applied locally at index %d", getName(),
        committedLogIndex);
  }

  /**
   * Forwards a client's DDL or leader-only command to the Raft leader via HTTP POST to
   * {@code /api/v1/command/{dbName}}. The response JSON is parsed back into a
   * {@link ResultSet} so the caller sees results transparently.
   * <p>
   * The bookmark the leader answers with is kept for the request (issue #11740), so the one this node answers the client with
   * covers the write: see {@link #getCommitIndexBookmark()}.
   * <p>
   * The result is returned once this node has applied the write too, as a commit made on this node waits for its own entry
   * (issue #12635). Its records are only references: the caller reads them from this node's copy, an HTTP answer serializes
   * them from it, and with a majority quorum the leader can answer before this node holds them. A record missing there was
   * answered as a conflict, which the request's retry loop took as a reason to run the forwarded statement again. Lenient, like
   * that commit: on timeout the result is returned anyway.
   */
  private ResultSet forwardCommandToLeaderViaRaft(final String language, final String query,
      final Map<String, Object> mapArgs, final Object[] positionalArgs, final boolean mayWrite) {
    final AtomicLong leaderBookmark = new AtomicLong(-1L);
    // So the request knows a write of it went out and, when it ends, whether the leader answered it (issue #12889): the leader's
    // answer to one write stands for the request only while no other write of it failed
    if (mayWrite)
      ForwardedRequestIdContext.writeForwardStarted();
    try {
      final ResultSet result = forwardCommandToLeaderViaRaft(language, query, mapArgs, positionalArgs, true, mayWrite, leaderBookmark);
      // Whatever this node's role is now: one elected since the forward has not necessarily applied the old leader's entry yet
      final long bookmark = leaderBookmark.get();
      if (bookmark >= 0)
        requireRaftServer().waitForAppliedIndex(getName(), bookmark);
      return result;
    } finally {
      // Also when the forward failed after the leader answered: the bookmark is only ever set from a 200
      recordRequestWrite(leaderBookmark.get());
      if (mayWrite)
        ForwardedRequestIdContext.writeForwardEnded();
    }
  }

  /**
   * The user a command is forwarded to the leader as: the one bound to this thread for the database, or the root user for an
   * in-process caller that runs with none (an embedded application thread, a scheduler, an engine-internal task), which locally
   * passes every permission check too. The forward itself is authenticated server-to-server with the cluster token.
   * <p>
   * Only an engine-internal caller of an OPEN database runs with no user. A close removes the context of every thread, the user a
   * request bound included ({@code DatabaseContext.removeAllContexts}, after the open flag is cleared), and every wire listener binds
   * a user and tags its thread with its protocol ({@link ProtocolContext}). A command that finds no user on a closed database, or on
   * a thread serving a client, is therefore not forwarded: nothing was executed, so it is refused as retryable, and the retry
   * resolves the database and binds its user again.
   */
  String resolveForwardedUser() {
    final String user = proxied.getCurrentUserName();
    if (user != null && !user.isBlank())
      return user;

    if (!proxied.isOpen() || !ProtocolContext.INTERNAL.equals(ProtocolContext.get()))
      throw new NeedRetryException(
          "Database '" + getName() + "' has no user bound to this request: the command was not executed, retry it");

    if (forwardAsRootWarned.compareAndSet(false, true))
      LogManager.instance().log(this, Level.WARNING,
          "No authenticated user in the security context while forwarding a write to the leader (db=%s): "
              + "this is expected for embedded/in-process callers and the command is forwarded as 'root'. "
              + "This notice is logged only once.", getName());
    return RaftHAServer.FORWARDED_ROOT_USER;
  }

  /**
   * @param clientRequest {@code true} when the forward IS the client's request (every statement a follower hands to the
   *                      leader), {@code false} for a command this node issues on its own account while it goes on running the
   *                      client's statement (the creation of a type that statement needs, issue #10067). The second kind
   *                      relays nothing of the client's request - not its idempotency key, not its termination - and keeps
   *                      the statement's admission slot, since the statement carries on here afterwards.
   * @param mayWrite      whether the command can write on the leader (DDL, or not idempotent): only then does the leader's answer
   *                      mark the transactions on this thread as holding a write nothing may replay (issue #12635)
   * @param commitIndexOut when not {@code null}, receives the read-your-writes bookmark the leader answered with: the last index
   *                      it had applied, which is at or past the entry of the command it just ran
   */
  private ResultSet forwardCommandToLeaderViaRaft(final String language, final String query,
      final Map<String, Object> mapArgs, final Object[] positionalArgs, final boolean clientRequest, final boolean mayWrite,
      final AtomicLong commitIndexOut) {
    final RaftHAServer raft = requireRaftServer();

    // Before the wait for a leader too: a statement accepted while this node is out of the cluster is not sent once it is back
    refuseForwardOutsideTheCluster(raft);

    // Resolved first, before the statement leaves this node or takes anything (an ordinal, the admission slot back)
    // The flag before the name: a database closed in between leaves no name to resolve, so the name never travels without it
    final boolean storedCode = StoredCodeUser.isBound(proxied);
    final String proxiedUser = resolveForwardedUser();

    // The request waits on the leader from here on and does no work on this node: its query admission slot goes back now
    // (issue #9518), so it is not held for as long as the leader takes, nor taken from a leader sharing this JVM
    if (clientRequest)
      QueryAdmissionGate.getInstance().releaseCurrentSlot();

    // This request is already the result of a peer redirecting it to what it believed was the leader, and it
    // arrived on a node that is not the leader either. Redirecting it once more sends it round the cycle the
    // wrong address created; refuse instead, so the peer that forwarded it (and through it the client) gets a
    // typed, retryable answer in one hop rather than a hang (issue #6191).
    //
    // Deliberately before the leader-address wait below, unlike the self-address check that follows it: waiting
    // would only make sense if this node might forward the request onward once a leader appears, and it must
    // not. A leadership change in flight and an address that names the wrong node are indistinguishable from
    // here, so the caller retries - which re-resolves the leader from scratch - rather than this node posting a
    // non-idempotent write a second time on a path that cannot prove the first one did not execute.
    if (LeaderForwardContext.isAlreadyForwarded()) {
      // The peer says which node it meant to reach, and that separates the two causes (issue #7603). If it meant
      // THIS node, the address was right and leadership moved while the write travelled: an ordinary election the
      // retry gets past. The refusal then names no leader, which the HTTP layer answers 503 - retryable - rather
      // than the 400 a named leader gets, and it leaves the warning latch to the misconfiguration it reports.
      //
      // A refusal nobody can classify is answered the same way (issue #8393). The peer names no leader when
      // leadership changed while it resolved the address, or when it predates the header during a rolling upgrade:
      // an election far more often than a configuration fault. Only the refusal that proves the address named the
      // wrong node keeps the 400 and the notice.
      final RaftPeerId localPeer = raft.getLocalPeerId();
      final LeaderForwardContext.Refusal refusal = LeaderForwardContext.classifyRefusal(
          localPeer != null ? localPeer.toString() : null);
      if (refusal != LeaderForwardContext.Refusal.ADDRESS_DOES_NOT_IDENTIFY_LEADER) {
        final String currentLeader = raft.getLeaderName();
        final String nowLeads = currentLeader != null ? " (the leader is now " + currentLeader + ")" : "";
        if (refusal == LeaderForwardContext.Refusal.LEADERSHIP_MOVED)
          throw new ServerIsNotTheLeaderException(
              "A cluster peer forwarded this write here as the leader, and leadership moved away from this node while "
                  + "the request was in flight" + nowLeads + ". The write was not executed: retry it", null);

        LogManager.instance().log(this, Level.FINE,
            "A cluster peer forwarded a write to this node as the leader without saying which node it meant to reach, "
                + "and this node is not the leader (db=%s): refused as retryable", getName());
        throw new ServerIsNotTheLeaderException(
            "A cluster peer already forwarded this write to the leader and it arrived on this node, which is not the "
                + "leader" + nowLeads + ". Leadership most likely moved while the request was in flight: the write was "
                + "not executed, retry it. If this persists, the HTTP address that peer resolved for the leader may not "
                + "identify it, which declaring every node's HTTP port ('host:raftPort:httpPort') in "
                + GlobalConfiguration.HA_SERVER_LIST.getKey() + " prevents", null);
      }

      // Said once in this node's own log too: the refusal travels back to the peer that forwarded the write
      // and from there to the client, so without this line the only node that can name the misconfiguration -
      // the one that proved the address wrong by receiving the request - says nothing about it anywhere.
      if (forwardedAgainWarned.compareAndSet(false, true))
        LogManager.instance().log(this, Level.WARNING,
            "A cluster peer forwarded a write to this node as the leader, but this node is not the leader (db=%s). "
                + "That peer resolved an HTTP address for the leader which does not identify it - it meant to reach "
                + "another node, so declare every node's HTTP port explicitly with the 'host:raftPort:httpPort' syntax "
                + "in %s. The write is refused rather than forwarded on. This notice is logged only once per database.",
            getName(), GlobalConfiguration.HA_SERVER_LIST.getKey());
      throw new ServerIsNotTheLeaderException(
          "Refusing to forward a write that a cluster peer already forwarded to the leader: it arrived on this node, "
              + "which is neither the leader nor the node that peer meant to reach, so the HTTP address that peer "
              + "resolved for the leader does not identify it. Declaring every node's HTTP port "
              + "('host:raftPort:httpPort') in " + GlobalConfiguration.HA_SERVER_LIST.getKey() + " prevents this",
          raft.getLeaderName(), true);
    }

    // During cluster startup or a leader change there is a window with no elected leader. Rather than failing
    // the forwarded write immediately (which loses the caller's transaction - issue #4728 follow-up), wait a
    // bounded time for a leader to appear and forward as soon as one does. If this node becomes the leader
    // while waiting, getLeaderHttpAddress() returns its own address and the POST to self executes locally.
    final long leaderWaitMs = server.getConfiguration().getValueAsLong(GlobalConfiguration.HA_FORWARD_LEADER_WAIT_TIMEOUT_MS);
    //
    // The leader's peer id is captured with every read of its address, so the id this write names on the wire is the
    // one the address was resolved for (issue #7603) - checked again once the dial below is resolved.
    final AtomicReference<RaftPeerId> leaderIdAtAddressRead = new AtomicReference<>();
    final String leaderHttpAddress = awaitLeaderAddress(() -> {
      leaderIdAtAddressRead.set(raft.getLeaderId());
      return raft.getLeaderHttpAddress();
    }, leaderWaitMs, LEADER_WAIT_POLL_INTERVAL_MS);
    if (leaderHttpAddress == null)
      // Nothing was executed and an election clears the condition: retryable (503), not an internal error (500)
      throw new LeaderNotAvailableException("Cannot forward command to leader: leader HTTP address is not available "
          + "(no leader elected within " + leaderWaitMs + "ms; tune " + GlobalConfiguration.HA_FORWARD_LEADER_WAIT_TIMEOUT_MS.getKey() + ")");
    // Again after the wait, which may have been long enough for this node to leave the cluster
    refuseForwardOutsideTheCluster(raft);

    // The scheme the write travels on: the leader's HTTPS endpoint when the cluster has one for it, the
    // plain-HTTP address awaited above otherwise (issue #7508). On an SSL cluster the plain branch puts the
    // cluster token and the whole write on the wire in cleartext. Only the encrypted half is taken from the
    // dial - the plain address stays the one awaited above, so the self-address check below and the URL built
    // further down cannot vet one address and dial another across a leadership change in between.
    final HAServerPlugin haPlugin = server.getHA();
    final LeaderDial dial = haPlugin != null ? LeaderDial.resolve(haPlugin, httpClient) : null;
    final RaftPeerId leaderIdBeforeDial = leaderIdAtAddressRead.get();
    final RaftPeerId leaderIdAfterDial = raft.getLeaderId();
    final String intendedLeaderId = LeaderForwardContext.stableLeaderId(
        leaderIdBeforeDial != null ? leaderIdBeforeDial.toString() : null,
        leaderIdAfterDial != null ? leaderIdAfterDial.toString() : null);
    // The refusal hold is keyed on the node dialled, even when leadership moved during the resolution (issue #8709).
    final String holdLeaderId = LeaderForwardContext.holdLeaderId(intendedLeaderId,
        leaderIdBeforeDial != null ? leaderIdBeforeDial.toString() : null,
        leaderIdAfterDial != null ? leaderIdAfterDial.toString() : null);

    // The cluster named an HTTPS endpoint for the leader and this node cannot reach it. Posting the write to the
    // plain listener instead would put it, and the cluster token below, on the wire in clear; refuse with the
    // typed error the caller already retries on (issue #7508).
    //
    // Ahead of the "this node became the leader while waiting" branch below, and it cannot steal a write from it:
    // a refusal needs getLeaderHttpsAddress() to have named an endpoint, and that method resolves the LEADER's
    // HTTPS address and withholds it when it is this node's own. On a node that has just become the leader those
    // are the same resolve() of the same peer id, so it answers null and no refusal can be raised (PR #7554 review).
    if (dial != null && dial.refused())
      throw new ServerIsNotTheLeaderException("Cannot forward the command: " + dial.refusal(), raft.getLeaderName());

    final String leaderHttpsAddress = dial != null && dial.https() ? dial.address() : null;

    // The address resolved for the leader is this node's own, and this node is not the leader: the POST would
    // come back here, be forwarded again, and consume one more HTTP worker thread per hop. This is what the
    // derive fallback produces when the peers share a host and no 'http' port is declared - it pairs the
    // leader's Raft host with THIS node's HTTP port. Refuse with the typed error the HTTP and gRPC layers
    // already know how to report (issue #6191). The one case where the self-address is right - this node
    // became the leader while waiting above - is left alone: that POST executes locally and terminates.
    //
    // Asked only when the write is about to travel on that plain-HTTP address: isOwnHttpAddress answers for this
    // node's HTTP listener and cannot speak for an HTTPS endpoint, which getLeaderHttpsAddress() withholds when
    // it is this node's own.
    //
    // Captured once: the same answer also decides, further down, whether the request id is relayed (issue #8323), so
    // the two decisions are about the one destination the write is actually posted to.
    final boolean postsToItself = leaderHttpsAddress == null && raft.isOwnHttpAddress(leaderHttpAddress);
    if (!raft.isLeader() && postsToItself) {
      // Issue #11951: the address is this node's own because the leader it was resolved for IS this node - Raft still
      // named it the leader while it was handing leadership over (a leadership transfer, a step-down) - and not because
      // another peer's address lands on this node, the misconfiguration described above. Leadership is moving: refused
      // naming no leader, the retryable answer a write gets mid-election, so a retry (this node's own transaction retry
      // included) re-resolves the leader once the move settles. It used to be the 400 below, which tells a client the
      // request is malformed and sends its operator after the server list.
      final RaftPeerId localPeerId = raft.getLocalPeerId();
      if (localPeerId != null && localPeerId.equals(leaderIdBeforeDial))
        throw new ServerIsNotTheLeaderException(
            "Cannot forward the command: this node was still named the leader although it no longer is, so leadership is "
                + "moving away from it (a leadership transfer or step-down). The write was not executed: retry it", null);
      if (selfForwardWarned.compareAndSet(false, true))
        LogManager.instance().log(this, Level.WARNING,
            "The HTTP address resolved for the leader (%s) is this node's own, so a write forwarded to it would come "
                + "back here and be forwarded again. Writes issued on this node are refused until the cluster can tell "
                + "its peers' HTTP endpoints apart: declare every node's HTTP port explicitly with the "
                + "'host:raftPort:httpPort' syntax in %s. This notice is logged only once per database.",
            leaderHttpAddress, GlobalConfiguration.HA_SERVER_LIST.getKey());
      throw new ServerIsNotTheLeaderException(
          "Cannot forward the command: the HTTP address resolved for the leader (" + leaderHttpAddress
              + ") is this node's own, and this node is not the leader. Declare every node's HTTP port explicitly with "
              + "the 'host:raftPort:httpPort' syntax in " + GlobalConfiguration.HA_SERVER_LIST.getKey(),
          raft.getLeaderName(), true);
    }

    // Counted here, past every refusal above, so a forward that never leaves this node takes no ordinal.
    final int forwardOrdinal = clientRequest ? ForwardedRequestIdContext.nextForwardOrdinal() : 0;
    final String clusterToken = raftHAServer.getClusterToken();
    final boolean ordinalTrusted = PeerRequest.hasToken(clusterToken);
    final boolean relaysRequestId = forwardOrdinal > 0 && !postsToItself && (forwardOrdinal == 1 || ordinalTrusted);

    // This forward is the client's whole request, and relays its key (issue #8347): it posts the client's own body, not
    // one rebuilt from the statement (issue #8359). The key settles one answer on the leader, and it has to be the one
    // the client's request asks for - its 'serializer', 'limit', 'typeHints', 'profileExecution' - both for a retry
    // the client sends straight to the leader and for this forward when a direct attempt settled the key first. The
    // answer comes back in that rendering and is handed to the handler as it is, below. Under the cluster token only,
    // like the key. A request with no id posts its own body too, with no key to relay (issue #16079).
    // Never for stored code: what it runs is not the client's request, even when the text is the same
    final ForwardedRequestIdContext.WholeRequest wholeRequest =
        clientRequest && !storedCode && ordinalTrusted && (relaysRequestId || forwardOrdinal == 0) ?
            ForwardedRequestIdContext.wholeRequestForward(forwardOrdinal, language, query) :
            null;

    final String requestBody = wholeRequest != null ? wholeRequest.clientBody() : rebuildForwardBody(language, query, mapArgs,
        positionalArgs);

    // Built once and used for both the request and the failure messages below: a TLS handshake error reported
    // against the plain-HTTP address the request was never sent to is the message an operator would take to a
    // truststore problem (PR #7554 review).
    // The name as one segment of the path (issue #15630): as it is, a name with a space made a URL no request can be built
    // from, and one with a '#', a ';' or a '%' had the leader apply the write to another database.
    final String leaderUrl = (leaderHttpsAddress != null
        ? "https://" + leaderHttpsAddress
        : "http://" + leaderHttpAddress) + "/api/v1/command/" + PeerRequest.pathSegment(getName());

    // Captured once, ahead of the deadline that depends on it, so the headroom below and the catch blocks further
    // down both use the connect timeout THIS forward actually dials with, not necessarily this instance's own
    // plain-HTTP httpClient (an HTTPS-scheme forward uses dial.client() instead, whose connect timeout is read
    // from its own cache).
    final HttpClient dialClient = leaderHttpsAddress != null ? dial.client() : httpClient;

    // The response deadline (issues #7527/#7543): driven by the command's own arcadedb.command.timeout when one
    // is set, because a forwarded command's legitimate duration is bounded by the query rather than by a fixed
    // administrative deadline - arcadedb.ha.proxyReadTimeout cannot make that distinction, which is why it is
    // not used here. Falling back to arcadedb.ha.proxyCommandTimeout otherwise, since arcadedb.command.timeout
    // defaults to 0 (unbounded) and the wait still has to be finite: it is an HTTP worker, wire-protocol, or
    // embedded caller's thread parked on send() below.
    //
    // The command budget plus headroom, never the budget alone (issue #7737). The leader enforces the same
    // arcadedb.command.timeout against the same command, but its clock starts strictly later - after connect,
    // transit, HTTP parse, auth and dispatch - and it does not count the Raft quorum commit or the response
    // transit that follow execution. A deadline equal to the budget therefore always expired here first: a
    // write the leader committed inside its budget came back as an unknown, do-not-retry failure, and the
    // leader's own TimeoutException naming arcadedb.command.timeout could never reach the client. The headroom
    // is the leader's quorum wait (arcadedb.ha.quorumTimeout) plus this dial's connect budget, which bounds the
    // round trip on the same order of magnitude, so the leader always gets to answer first.
    //
    // The budget is the one this command would run under here - this database's arcadedb.command.timeout - resolved by
    // the same rule every command context applies, and it travels with the forward so the leader enforces that number
    // rather than whatever its own configuration holds (issue #8313). It used to be read from the configuration the
    // caller passed to command(), which no command context reads and which the convenience overloads fill with the
    // SERVER configuration: the two sides agreed only when all of those happened to hold the same number.
    final long configuredCommandTimeout = CommandTimeoutOverride.effectiveTimeout(proxied);
    final long resolvedTimeoutMs;
    if (configuredCommandTimeout > 0)
      resolvedTimeoutMs = commandTimeoutWithHeadroom(configuredCommandTimeout,
          server.getConfiguration().getValueAsLong(GlobalConfiguration.HA_QUORUM_TIMEOUT),
          dialClient.connectTimeout().map(Duration::toMillis).orElse(0L));
    else {
      resolvedTimeoutMs = server.getConfiguration().getValueAsLong(GlobalConfiguration.HA_PROXY_COMMAND_TIMEOUT);
      if (resolvedTimeoutMs < LeaderDial.MIN_FORWARD_TIMEOUT_MS && commandTimeoutClampWarned.compareAndSet(false, true))
        LogManager.instance().log(this, Level.WARNING,
            "%s is set to %,d, which does not switch the bound off - a write forwarded to the leader is never "
                + "unbounded. It is clamped to %,d ms instead, so forwarded writes on this node will fail almost "
                + "immediately. Set a positive value in milliseconds. This notice is logged only once.",
            GlobalConfiguration.HA_PROXY_COMMAND_TIMEOUT.getKey(), resolvedTimeoutMs, LeaderDial.MIN_FORWARD_TIMEOUT_MS);
    }
    final long deadlineMs = Math.max(resolvedTimeoutMs, LeaderDial.MIN_FORWARD_TIMEOUT_MS);

    // The cluster token and the user it is forwarded as, together or not at all (issue #9999); and the one notice a plain
    // dial on an SSL cluster owes the operator, since this forward carries every client write that lands on a follower.
    final boolean sslEnabled = server.getConfiguration().getValueAsBoolean(GlobalConfiguration.NETWORK_USE_SSL);
    final HttpRequest.Builder builder = PeerRequest.newRequest(leaderUrl, sslEnabled, RaftReplicatedDatabase.class,
            "forwarding a write to the leader", clusterToken, proxiedUser)
        .timeout(Duration.ofMillis(deadlineMs))
        .header("Content-Type", "application/json")
        .POST(HttpRequest.BodyPublishers.ofString(requestBody));

    // This node reads the RIDs of linked databases. The client whose command this is may not: the leader then refuses the answer before it
    // commits, as this node does with a command it runs itself (issue #15819)
    if (!clientRequest || !UndeclaredLinkedRIDs.isSet())
      builder.header(DatabaseAbstractHandler.LINKED_RIDS_HEADER, "true");
    else if (UndeclaredLinkedRIDs.isTyped())
      builder.header(DatabaseAbstractHandler.LINKED_RIDS_HEADER, UndeclaredLinkedRIDs.REFUSE_TYPED);

    if (ordinalTrusted) {
      // One hop, and the receiving node knows it: if this address does not identify the leader, the node it
      // does reach refuses the command instead of resolving the same wrong address and forwarding it again
      // (issue #6191). Sent only with the token, because that is the only form in which a receiving node
      // trusts the marker - same pairing as PostServerCommandHandler's forward.
      builder.header(LeaderForwardContext.FORWARDED_TO_LEADER_HEADER, "true");
      // Which node this write means to reach, so a node that has to refuse the hop can tell a leadership change in
      // flight from an address that names the wrong node (issue #7603). Same gate as the marker.
      if (intendedLeaderId != null)
        builder.header(LeaderForwardContext.FORWARDED_LEADER_ID_HEADER, intendedLeaderId);
      // The budget the deadline above is sized from, so the leader aborts the command when this node would expect it
      // to (issue #8313). Not sent when unbounded: the leader then applies its own setting, and this node still waits
      // for arcadedb.ha.proxyCommandTimeout. Same gate as the marker: the leader honours it under the token only.
      if (configuredCommandTimeout > 0)
        builder.header(LeaderForwardContext.FORWARDED_COMMAND_TIMEOUT_HEADER, Long.toString(configuredCommandTimeout));
    }

    // The client's request id, so the leader executes this write inside its own idempotency cache (issue #8323). The
    // HTTP handler that served the request on this node reserves the id too, but it caches only what the leader
    // answered: without the relay a retry after a lost answer - above all after the deadline below expires - that
    // lands on another node, or here again once the reservation is gone, ran the write on the leader a second time.
    // Published by AbstractServerHttpHandler only for a request it treats as idempotent, so a session-scoped or
    // streamed request, a request with no id, and an embedded caller relay nothing. A second forward taken by the
    // same request carries its ordinal beside the id (see ForwardedRequestIdContext), so two forwards of one statement
    // never share a cache key on the leader. The ordinal is honored there only under the cluster token, so without a
    // token a forward after the first relays no id at all: sent bare, it would share the first forward's key. The id
    // is read from a thread-local, so it reaches this forward only when the command runs on the HTTP worker thread
    // that published it; a caller that ran it on another thread would relay nothing, which is the pre-#8323
    // behaviour and never a wrong replay.
    //
    // Not when the POST goes to this node itself - it became the leader while waiting above, the only way past the
    // self-address refusal: this node's cache is then the leader's cache and the request being served already holds
    // its reservation, and a forward whose body happens to match the client's would find that reservation pending and
    // wait out the in-flight timeout for nothing. Decided on the destination captured above, not on a fresh
    // isLeader() read, so a leadership change in between cannot make the two disagree.
    if (relaysRequestId) {
      try {
        builder.header(IdempotencyCache.HEADER_REQUEST_ID, ForwardedRequestIdContext.requestId());
        if (forwardOrdinal > 1)
          builder.header(ForwardedRequestIdContext.FORWARD_ORDINAL_HEADER, Integer.toString(forwardOrdinal));
        // The key the client's own request has on this node, when this forward is that whole request (issue #8347). The
        // body is the client's own now (issue #8359), so the leader usually computes the same key for this forward; the
        // key is relayed anyway, because it is this node's computation and the leader's may differ in what it hashes.
        // The leader claims it too, and a retry sent to it directly then finds the forward's entry. Under the cluster
        // token only, the one form in which the leader honors it.
        if (wholeRequest != null)
          builder.header(ForwardedRequestIdContext.CLIENT_KEY_HEADER, wholeRequest.clientKey());
      } catch (final IllegalArgumentException e) {
        // A value the JDK client refuses to put on the wire: the write still runs, only without the leader-side
        // replay protection, exactly as it did before the relay existed.
        LogManager.instance().log(this, Level.FINE, "Request id not relayed on the forward to the leader: %s", e.getMessage());
      }
    }

    // A body rebuilt from the statement states no limit, and the leader's default one is not for it: a caller that is no HTTP
    // client has none, and for one that is this node applies the limit, and must see the rows past it to report the cut (issue
    // #16079). Said in a header, so the body, and with it the leader's replay key, does not depend on this node (issue #15996)
    final boolean noDefaultLimit = wholeRequest == null;
    if (noDefaultLimit)
      builder.header(LeaderForwardContext.FORWARDED_NO_DEFAULT_LIMIT_HEADER, "true");

    // The user travels by name, and the leader binds the user of that name: stored code stays stored code there
    if (storedCode)
      builder.header(LeaderForwardContext.FORWARDED_STORED_CODE_HEADER, "true");

    // The statement this forward is the work of, on this node (issue #9689). The leader records this node's id for it,
    // so a terminate here reaches the work there: relayed as "terminate query <this id>", which the leader resolves to
    // its own entry. Listed meanwhile as forwarded to the leader, and the client's tag travels with it. Under the cluster
    // token only, the one form in which the leader honours the id
    final RunningQuery runningQuery = clientRequest ? RunningQuery.current() : null;
    RunningQuery.Registration terminationRelay = null;
    // The leader's refusal this method rethrows as it is, so the catch-all below does not wrap it (see there)
    RuntimeException leaderRefusal = null;
    if (runningQuery != null && ordinalTrusted && !postsToItself) {
      builder.header(LeaderForwardContext.FORWARDED_QUERY_HEADER, runningQuery.getId());
      if (runningQuery.getTag() != null)
        builder.header(AbstractServerHttpHandler.QUERY_TAG_HEADER, runningQuery.getTag());
      runningQuery.setForwardedTo(raft.getLeaderName());
      final String leaderServerUrl = leaderUrl.substring(0, leaderUrl.indexOf("/api/v1/command/")) + "/api/v1/server";
      terminationRelay = runningQuery.onTerminate(() -> relayTermination(dialClient, leaderServerUrl, sslEnabled, clusterToken,
          runningQuery));
    }

    try {
      // Bounded over the whole exchange, body included, on every JDK (issue #8325): the request timeout above stops at
      // the response headers on JDK 21-25, so a leader that stalled inside its body parked this thread unbounded. The
      // request timeout stays: on JDK 26+ it covers the same span with the same value, and either one firing lands in
      // the HttpTimeoutException arm below.
      final HttpResponse<String> response = LeaderDial.sendBounded(dialClient, builder.build(),
          HttpResponse.BodyHandlers.ofString(), deadlineMs);
      if (response.statusCode() != 200) {
        final RuntimeException refusal = reconstructLeaderException(response.statusCode(), response.body(),
            response.headers().firstValue("Retry-After").orElse(null));
        // The node this write was sent to as the leader answered that it is not the leader and could name none. Until
        // this node's own view stops naming it, a retry would go straight back to it and be refused the same way,
        // hundreds of times a second for a caller that retries without back-off (issue #8480). Hold the refusal
        // until the view moves, bounded by the same wait a leaderless forward gets, so the retry dials the new one.
        if (refusedByTheLeaderItNamedNoOther(refusal, holdLeaderId))
          awaitLeaderViewMovedFrom(raft::getLeaderId, holdLeaderId, leaderWaitMs, LEADER_WAIT_POLL_INTERVAL_MS);
        // Stopped on the leader because it was terminated here: the termination, whatever shape the answer took
        if (runningQuery != null)
          runningQuery.checkNotTerminated("the command forwarded to the leader");
        leaderRefusal = refusal;
        throw refusal;
      }

      // The leader executed the client's statement and answered it: it is durable there whatever happens on this node from here
      // on, so the block running it must not be replayed (issue #12635). Before parsing the answer, which can still fail
      // A script the leader runs only because scripts always go there, and that writes nothing, has nothing to replay: its block keeps
      // its retries. Every transaction on the thread, not only the innermost, which a nested commit pops before the loop can see it
      if (clientRequest && mayWrite) {
        final DatabaseContext.DatabaseContextTL threadContext = DatabaseContext.INSTANCE.getContextIfExists(proxied.getDatabasePath());
        if (threadContext != null)
          threadContext.reportWriteCommittedByAnotherNode();
        // Kept for the handler: should anything on this node fail from here on, the client is given this answer, not a refusal
        // it would retry (the database of an HA resync closed under the request, for one)
        ForwardedRequestIdContext.publishCommittedWriteAnswer(response.body());
      }

      if (commitIndexOut != null)
        response.headers().firstValue(AbstractServerHttpHandler.COMMIT_INDEX_HEADER_NAME).ifPresent(bookmark -> {
          try {
            commitIndexOut.set(Long.parseLong(bookmark.trim()));
          } catch (final NumberFormatException e) {
            // A bookmark this build cannot read is no bookmark: the caller treats it as absent
          }
        });

      final JSONObject answer = new JSONObject(response.body());
      // Cut by the leader's ceiling (by its default limit on a leader that does not read the header), and the write may be
      // committed: said in the log, not thrown (issue #15996)
      if (noDefaultLimit && answer.getBoolean("truncated", false))
        logForwardedAnswerCut(answer.getInt("returned", -1));

      final ResultSet resultSet = parseResultSetFromJson(answer);
      // The answer to the client's own body, in the rendering it asked for (issue #8359): the handler sends it as it is.
      // Parsed as well, for a caller that reads the result set, but only a 'record'-shaped body parses to its rows.
      if (wholeRequest != null)
        ForwardedRequestIdContext.publishWholeRequestAnswer(response.body());
      return resultSet;
    } catch (final ArcadeDBException e) {
      throw e;
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new TransactionException("Interrupted while forwarding command to leader at " + leaderUrl, e);
    } catch (final HttpConnectTimeoutException e) {
      // ORDER IS LOAD-BEARING: HttpConnectTimeoutException is a SUBCLASS of HttpTimeoutException, so this arm
      // has to come first or it is dead code and a black-holed SYN reports itself as "did not answer", matching
      // the same trap LeaderCommandForwarder.Transport.send documents. NeedRetryException rather than the
      // generic TransactionException below (issues #7527/#7543): the caller's existing retry loops already
      // know to resend a NeedRetryException to whichever node is leader by then, which is the right answer for
      // a leader that cannot be reached at all.
      throw new NeedRetryException(
          "Cannot connect to the leader at " + leaderUrl + " within "
              + dialClient.connectTimeout().map(Duration::toMillis).orElse(-1L) + "ms ("
              // The setting governs BOTH dials since issue #7741: the HTTPS one is built by
              // TrustedHttpClientCache, which reads the same arcadedb.ha.proxyConnectTimeout the plain client
              // does, so naming it here is accurate whichever transport this forward took. It used to be a
              // hardcoded 5s on the HTTPS path, which is why this arm once had to hedge.
              + GlobalConfiguration.HA_PROXY_CONNECT_TIMEOUT.getKey()
              + "); the leader may be down or partitioned", e);
    } catch (final ConnectException e) {
      // The OTHER half of "cannot be reached": the host actively refused the connection (ECONNREFUSED) rather
      // than never answering the SYN, which arrives immediately rather than after the connect timeout and so
      // is a plain ConnectException, not an HttpConnectTimeoutException - caught here (found by this
      // fix's own test) so it does not fall through to the generic, non-retryable arm below. Same NeedRetryException
      // reasoning: a leader whose process is down or whose port nothing is listening on is exactly the case the
      // caller's retry loop exists for.
      throw new NeedRetryException("Cannot connect to the leader at " + leaderUrl + ": " + e.getMessage(), e);
    } catch (final HttpTimeoutException e) {
      // The leader accepted the connection but did not answer within the deadline computed above - the
      // failure #7527/#7543 were filed about. NOT NeedRetryException, unlike the connect-timeout/refused arms above
      // (review finding on PR #7650): a connect failure means the command never left this node, so retrying is
      // provably safe, but a response timeout means the leader may already have applied a non-idempotent write before
      // the answer was lost. NeedRetryException here would resend it through RemoteDatabase.transaction's automatic
      // retry (NeedRetryException -> HTTP 503 -> RemoteHttpComponent.reconstructException -> NeedRetryException again)
      // and could double-apply an already-committed write. TransactionCommittedRemotelyException is the codebase's
      // shape for a KNOWN outcome; this one is unknown, which the HTTP layer answers 504 (issue #11887).
      throw new TransactionOutcomeUnknownException(
          "The leader at " + leaderUrl + " did not answer within " + deadlineMs
              + "ms; whether the command reached the leader is unknown - it must not be blindly retried", e);
    } catch (final SSLHandshakeException e) {
      // No byte of the request leaves this node before the handshake completes: the write did not reach the leader
      throw new TransactionException("Error forwarding command to leader at " + leaderUrl, e);
    } catch (final IOException e) {
      // The connection was lost after it was established - the leader died, or its connection was reset, while the
      // request was in flight (issue #11887). The leader may have committed the write before it went away: measured with
      // a killed leader, 3 of 12 such writes were stored. Outcome unknown, like the deadline above, and not a server fault:
      // as a plain TransactionException it left as a 500 naming java.io.EOFException. A retry with the same X-Request-Id
      // does not settle it either, since the leader's idempotency cache lives in the memory of the process that died.
      throw new TransactionOutcomeUnknownException(
          "The connection to the leader at " + leaderUrl + " was lost before it answered (" + e
              + "); the write may have been applied there - check before retrying it", e);
    } catch (final Exception e) {
      // A client error the leader answered, rebuilt as the JDK type it raised (an IllegalArgumentException for a value that
      // does not convert, say): not an ArcadeDBException, so the first arm let it by, and wrapping it here would answer the
      // client the wrapper's message instead of the leader's (issue #12931)
      if (e == leaderRefusal)
        throw leaderRefusal;
      throw new TransactionException("Error forwarding command to leader at " + leaderUrl, e);
    } finally {
      if (terminationRelay != null) {
        terminationRelay.close();
        runningQuery.setForwardedTo(null);
      }
    }
  }

  /**
   * Asks the leader to terminate the statement this node forwarded to it as its statement {@code runningQuery}
   * (issue #9689). Runs on the thread that terminated it here and does not wait: this node's own wait for the leader's
   * answer is what reports the outcome - the leader answers the forward with the termination once its statement has
   * stopped. A relay that fails is logged; the statement then runs to its end on the leader, as it did before.
   */
  private void relayTermination(final HttpClient client, final String leaderServerUrl, final boolean sslEnabled,
      final String clusterToken, final RunningQuery runningQuery) {
    if (runningQuery.getUser() == null) {
      // Nobody to terminate it as: fail closed rather than relay as root. Every statement a client sends has a user
      LogManager.instance().log(this, Level.WARNING,
          "Cannot relay the termination of query %s to the leader: the statement has no user", runningQuery.getId());
      return;
    }
    try {
      final String body = new JSONObject().put("command", "terminate query " + runningQuery.getId()).put("wait", 0).toString();
      // The statement's own user: who may stop it there as here. The authority of whoever terminated it was checked on
      // this node, against the same entry
      final HttpRequest request = PeerRequest.newRequest(leaderServerUrl, sslEnabled, RaftReplicatedDatabase.class,
              "relaying a query termination to the leader", clusterToken, runningQuery.getUser())
          .timeout(Duration.ofSeconds(10))
          .header("Content-Type", "application/json")//
          .POST(HttpRequest.BodyPublishers.ofString(body)).build();
      client.sendAsync(request, HttpResponse.BodyHandlers.discarding()).whenComplete((response, error) -> {
        if (error != null || response.statusCode() != 200)
          LogManager.instance().log(this, Level.WARNING, "Cannot relay the termination of query %s to the leader at %s: %s",
              runningQuery.getId(), leaderServerUrl, error != null ? error.toString() : "HTTP " + response.statusCode());
      });
    } catch (final Exception e) {
      LogManager.instance().log(this, Level.WARNING, "Cannot relay the termination of query %s to the leader at %s", e,
          runningQuery.getId(), leaderServerUrl);
    }
  }

  private void logForwardedAnswerCut(final int returned) {
    final long now = System.currentTimeMillis();
    if (now - lastForwardedAnswerCutLog < FORWARDED_ANSWER_CUT_LOG_THROTTLE_MS)
      return;
    lastForwardedAnswerCutLog = now;
    LogManager.instance().log(this, Level.WARNING,
        "The leader cut the answer to a command forwarded on database '%s' at %d rows, the command itself being applied in full"
            + " (see '%s'; a leader older than this node cuts at '%s')", getName(), returned,
        GlobalConfiguration.SERVER_HTTP_QUERY_MAX_RESULT_ROWS.getKey(),
        GlobalConfiguration.SERVER_HTTP_QUERY_DEFAULT_LIMIT.getKey());
  }

  /**
   * The body of a forward that is not the client's whole request: rebuilt from the statement and its arguments. Built
   * only when it is posted - a whole-request forward posts the client's own body instead (issue #8359).
   */
  private static String rebuildForwardBody(final String language, final String query, final Map<String, Object> mapArgs,
      final Object[] positionalArgs) {
    final JSONObject body = new JSONObject();
    body.put("language", language);
    body.put("command", query);
    if (mapArgs != null && !mapArgs.isEmpty())
      body.put("params", new JSONObject(mapArgs));
    else if (positionalArgs != null && positionalArgs.length > 0) {
      // Use ordinal-map format {"0": v0, "1": v1, ...} so the leader's PostCommandHandler
      // can safely parse params as a Map regardless of the toMap(true) numeric-array optimization.
      // Sending a plain JSON array like [110] causes toMap(true) to return a primitive array
      // (long[] for integer-only, float[] for fractional - see issues #3864 and #4148), which
      // then cannot be cast to Map at the params-extraction site.
      final JSONObject ordinalParams = new JSONObject();
      for (int i = 0; i < positionalArgs.length; i++)
        ordinalParams.put("" + i, positionalArgs[i]);
      body.put("params", ordinalParams);
    }
    return body.toString();
  }

  /**
   * The follower's response deadline for a forwarded command that carries its own {@code arcadedb.command.timeout}:
   * that budget plus the leader's quorum wait plus the connect budget of the dial (issue #7737), so the leader, whose
   * identical deadline starts later and does not cover the commit or the response transit, always answers first.
   * A non-positive component adds nothing, and the sum saturates at the command budget rather than overflowing:
   * a budget that large is already effectively unbounded, and an overflowed deadline would be negative.
   */
  static long commandTimeoutWithHeadroom(final long commandTimeoutMs, final long quorumTimeoutMs,
      final long connectTimeoutMs) {
    try {
      return Math.addExact(commandTimeoutMs, Math.addExact(Math.max(quorumTimeoutMs, 0L), Math.max(connectTimeoutMs, 0L)));
    } catch (final ArithmeticException e) {
      // Either sum overflowed: the budget is already effectively unbounded, so it is kept as it is.
      return commandTimeoutMs;
    }
  }

  /**
   * Resolves the Raft leader address, polling for up to {@code timeoutMs} when none is known yet so a write
   * forwarded during a startup/leader-change election window is delayed rather than lost (issue #4728 follow-up).
   *
   * @param leaderAddressProbe supplier of the current leader address, or {@code null} when no leader is known
   * @param timeoutMs          maximum time to wait for a leader; {@code <= 0} disables waiting (fail-fast)
   * @param pollIntervalMs     poll cadence while waiting
   * @return the leader address, or {@code null} if none appeared within the timeout
   */
  static String awaitLeaderAddress(final Supplier<String> leaderAddressProbe, final long timeoutMs, final long pollIntervalMs) {
    String addr = leaderAddressProbe.get();
    if (addr != null || timeoutMs <= 0)
      return addr;

    final long deadline = System.currentTimeMillis() + timeoutMs;
    while (addr == null) {
      final long remaining = deadline - System.currentTimeMillis();
      if (remaining <= 0)
        break;
      try {
        Thread.sleep(Math.min(pollIntervalMs, remaining));
      } catch (final InterruptedException e) {
        Thread.currentThread().interrupt();
        break;
      }
      addr = leaderAddressProbe.get();
    }
    return addr;
  }

  /**
   * Whether {@code refusal} is the node this write was forwarded to as the leader saying it is not the leader, without
   * naming another one (issue #8480). That is the answer of a leader that stepped down while this node still names
   * it: the only refusal worth holding back, since a retry would dial the very same node until this node's view
   * moves. A refusal that names a leader is left alone, and so is one received without a stable intended leader.
   */
  static boolean refusedByTheLeaderItNamedNoOther(final RuntimeException refusal, final String intendedLeaderId) {
    if (intendedLeaderId == null || !(refusal instanceof ServerIsNotTheLeaderException notTheLeader))
      return false;
    final String named = notTheLeader.getLeaderAddress();
    return named == null || named.isBlank();
  }

  /**
   * Waits until {@code leaderIdProbe} stops naming {@code refusingLeaderId} - a different leader, or none while an
   * election runs - or {@code timeoutMs} elapses (issue #8480). Either outcome returns: the caller rethrows the
   * refusal regardless, and its retry then waits for, or dials, whatever this node now believes.
   *
   * @return true when the view moved within the timeout
   */
  static boolean awaitLeaderViewMovedFrom(final Supplier<RaftPeerId> leaderIdProbe, final String refusingLeaderId,
      final long timeoutMs, final long pollIntervalMs) {
    return awaitLeaderAddress(() -> {
      final RaftPeerId current = leaderIdProbe.get();
      return current == null || !current.toString().equals(refusingLeaderId) ? "moved" : null;
    }, timeoutMs, pollIntervalMs) != null;
  }

  /**
   * Parses the JSON response from the leader's /api/v1/command endpoint into a {@link ResultSet}.
   * Expected format: {@code {"result": [{...}, {...}, ...]}}, plus {@code "facets": {...}} for a {@code SELECT ... FACETS} query.
   * <p>
   * Every row is a plain projection of the JSON map, whatever it was on the leader (a record, a projection), and carries
   * {@link ResultInternal#FORWARDED_ROW_METADATA}: the only way left to tell the record a row stood for (its {@code @type} column)
   * from a local projection with a column of that name, which the gRPC service needs (issues #4688, #12519).
   */
  static ResultSet parseResultSetFromJson(final String json) {
    return parseResultSetFromJson(new JSONObject(json));
  }

  private static ResultSet parseResultSetFromJson(final JSONObject responseJson) {
    final InternalResultSet resultSet = new InternalResultSet();

    if (responseJson.has("result")) {
      final Object resultObj = responseJson.get("result");
      if (resultObj instanceof JSONArray resultArray) {
        for (int i = 0; i < resultArray.length(); i++) {
          final Object item = resultArray.get(i);
          final ResultInternal row = item instanceof JSONObject jsonObj ?
              new ResultInternal(jsonObj.toMap()) :
              new ResultInternal(Map.of("value", item));
          row.setMetadata(ResultInternal.FORWARDED_ROW_METADATA, Boolean.TRUE);
          resultSet.add(row);
        }
      }
    }

    // The facets of a SELECT ... FACETS query the leader answered, in the shape every transport shares; their values kept as the JSON
    // parse gives them, as the rows above keep theirs (final review C-I8)
    if (responseJson.has("facets"))
      resultSet.setFacets(FacetResults.fromJSON(responseJson.getJSONObject("facets"), (value, type) -> value));

    return resultSet;
  }

  /**
   * The back-off the leader stated for a refusal, in seconds: the {@code exceptionArgs} of a typed refusal, or the
   * {@code Retry-After} header of an untyped 503. A value that is missing or not a number - an answer from a node that
   * phrased it differently, or a {@code Retry-After} given as an HTTP date - falls back to
   * {@link #DEFAULT_IN_FLIGHT_RETRY_AFTER_SECONDS} rather than failing the reconstruction: the refusal itself is what
   * the client must not lose.
   */
  static long parseRetryAfterSeconds(final String retryAfter) {
    if (retryAfter != null)
      try {
        return Math.max(1L, Long.parseLong(retryAfter.trim()));
      } catch (final NumberFormatException ignored) {
        // fall back below
      }
    return DEFAULT_IN_FLIGHT_RETRY_AFTER_SECONDS;
  }

  /**
   * Parses the JSON error body returned by the leader and reconstructs the original exception so
   * the Follower throws the same type the Leader would have thrown locally. For example, a
   * {@link DuplicatedKeyException} is reconstructed with its index name, keys, and existing RID so
   * callers can catch it directly instead of having to inspect a generic
   * {@link TransactionException} message string. Other known types are reconstructed via
   * {@link #LEADER_EXCEPTION_FACTORIES} to keep their exact type (and retry semantics).
   * <p>
   * The untyped {@code 503} of a leader that predates issue #8355 is the one exception to that fallback: see
   * {@link #reconstructLeaderException(int, String, String)}.
   * <p>
   * If the body is non-JSON, or the exception class is missing or not recognised, a generic
   * {@link TransactionException} wrapping the full response body is returned as a safe fallback.
   */
  static RuntimeException reconstructLeaderException(final int httpStatus, final String body) {
    return reconstructLeaderException(httpStatus, body, null);
  }

  /**
   * As {@link #reconstructLeaderException(int, String)}, with the {@code Retry-After} header the leader sent, or
   * {@code null} when it sent none.
   * <p>
   * A node installing a snapshot refuses every request before any handler runs, so the forwarded command did not run.
   * Since issue #8355 it says so with a typed body, rebuilt below as a {@link RetryLaterException}; a leader that
   * predates that fix sends the same refusal untyped, and is recognized by the gate's exact
   * {@link RetryLaterException#SNAPSHOT_INSTALL_REFUSAL} text, with the back-off from its {@code Retry-After} header.
   * As a plain {@link TransactionException} the refusal left this node as a 500 "Error on transaction commit" with no
   * back-off, for a write that is safe to retry. It is a {@link com.arcadedb.exception.NeedRetryException}, so a
   * server-side retry loop on this node may forward the command again under a new forward ordinal (issue #8323); that
   * is safe because the refusing node answered before its idempotency gate, so it neither ran the command nor reserved
   * its id.
   * <p>
   * Any other untyped 503 keeps the generic fallback, deliberately narrower than the "every untyped 503 is a refusal"
   * contract {@code RemoteHttpComponent.manageException} applies (PR #8402 review): this node retries on its own, and
   * a 503 it cannot attribute to the leader's gate may have been produced by something between the two nodes after the
   * command ran. Retried under a new ordinal, which the leader keys separately, it would run a second time.
   */
  static RuntimeException reconstructLeaderException(final int httpStatus, final String body, final String retryAfterHeader) {
    final String message = "Leader returned HTTP " + httpStatus + " for forwarded command: " + body;
    String detail = null;
    String reason = null;
    String exceptionClass = null;
    String exceptionArgs = null;

    try {
      if (body != null && !body.isEmpty()) {
        final JSONObject json = new JSONObject(body);
        reason = json.getString("error", null);
        detail = json.getString("detail", reason);
        exceptionClass = json.getString("exception", null);
        exceptionArgs = json.getString("exceptionArgs", null);
      }
    } catch (final Exception ignored) {
      return new TransactionException(message);
    }

    if (exceptionClass == null) {
      // The user was removed from the cluster, or is one this node alone knows: a refusal of the client, not a failure of the leader
      if (httpStatus == 401 && AbstractServerHttpHandler.UNKNOWN_FORWARDED_USER.equals(reason))
        return new SecurityException("The leader does not know the user of the forwarded command");
      if (httpStatus == 503 && RetryLaterException.SNAPSHOT_INSTALL_REFUSAL.equals(reason))
        return new RetryLaterException("The leader refused the forwarded command without executing it: " + reason,
            parseRetryAfterSeconds(retryAfterHeader));
      return new TransactionException(message);
    }

    // ServerIsNotTheLeaderException carries the leader address as its second constructor argument (the HTTP
    // layer sends it as exceptionArgs), so it too is rebuilt explicitly. Without this arm a leader-side "I am
    // not the leader either" - the answer a node gives to a write forwarded onto it by a peer whose leader
    // address was wrong (issue #6191) - collapsed into a plain TransactionException, and the caller lost both
    // the retryability it inherits from NeedRetryException and the leader it names.
    if (ServerIsNotTheLeaderException.class.getName().equals(exceptionClass))
      return new ServerIsNotTheLeaderException(detail != null ? detail : message, exceptionArgs);

    // The leader refused this forward because an identical request - same X-Request-Id, relayed since issue #8323 - is
    // still executing there (issue #8324). Nothing ran for it. Rebuilt as the typed refusal, with the back-off the
    // leader put in exceptionArgs, so this node answers its client 409 + Retry-After as the leader would have: as a
    // plain TransactionException it left as a 500 "Error on transaction commit" with no back-off, telling the client
    // the write failed when it only has to be retried later with the same id (issue #8343). Deliberately not a
    // NeedRetryException, see RequestStillInFlightException.
    if (RequestStillInFlightException.class.getName().equals(exceptionClass))
      return new RequestStillInFlightException(detail != null ? detail : message, parseRetryAfterSeconds(exceptionArgs));

    // A refusal-before-execution with a back-off: a node installing a snapshot, or another hop that already rebuilt one
    // and answered it typed (issue #8355).
    if (RetryLaterException.class.getName().equals(exceptionClass))
      return new RetryLaterException(detail != null ? detail : message, parseRetryAfterSeconds(exceptionArgs));

    // The answer the client asked for is over the leader's ceiling, and the leader rolled the command back: 413 with the ceiling
    // here too, not a 500 (issue #16079)
    if (ResultSetTooLargeException.class.getName().equals(exceptionClass))
      try {
        return new ResultSetTooLargeException(detail != null ? detail : message, Integer.parseInt(exceptionArgs));
      } catch (final NumberFormatException ignored) {
        // no ceiling to name: the generic fallback below
      }

    // DuplicatedKeyException carries structured args (index name, keys, existing RID), so it is
    // reconstructed explicitly rather than from a plain message. The same parser the remote client uses, so a key value
    // containing the '|' separator survives the hop typed (issue #9473); malformed args fall through.
    if (DuplicatedKeyException.class.getName().equals(exceptionClass)
        && DuplicatedKeyException.fromExceptionArgs(exceptionArgs) instanceof final DuplicatedKeyException duplicatedKey)
      return duplicatedKey;

    // A refused value carries the constraint it violates in exceptionArgs (issue #11314), so this node answers its client with
    // the same kind the leader would have
    if (ValidationException.class.getName().equals(exceptionClass))
      return new ValidationException(ValidationException.Kind.fromName(exceptionArgs), detail != null ? detail : message);

    final Function<String, RuntimeException> factory = LEADER_EXCEPTION_FACTORIES.get(exceptionClass);
    if (factory != null)
      return factory.apply(detail != null ? detail : message);

    // A refusal of the client's own statement (issue #12931): a name that is taken (409), a value that does not convert or
    // divides by zero (400), a record or a function that does not exist (404/400). The leader answered it with its status and
    // class, and without an entry above this node answered its client 500 "Error on transaction commit" for it, where the
    // leader would have said what the client did wrong. The remote client owns the complete table of such types, so it is
    // read here rather than grown one class per issue.
    //
    // Only a 4xx: a retryable type rebuilt from a 503 is replayed by this node's own retry loop, which is safe only for the
    // refusals the table above lists as raised before the entry reached the log
    if (httpStatus >= 400 && httpStatus < 500) {
      final RuntimeException clientError = rebuildClientError(exceptionClass, exceptionArgs, detail != null ? detail : message);
      // The same rule held by construction: the leader answers a retryable refusal 503, so one that arrives under a 4xx (another
      // build, something between the two nodes) is not made retryable here either
      if (clientError != null && !(clientError instanceof NeedRetryException))
        return clientError;
    }

    return new TransactionException(message);
  }

  /**
   * The client error the leader answered with, rebuilt as the class it named, or {@code null} when it names none this node
   * can rebuild. Read from the remote client's own table, the types whose answer carries more than a message first (the kind
   * of the object that holds a taken name, the RID of a missing record or edge endpoint), so the two cannot drift apart.
   */
  private static RuntimeException rebuildClientError(final String exceptionClass, final String exceptionArgs, final String text) {
    final RuntimeException withArguments = RemoteExceptionRebuilder.rebuildWithArguments(exceptionClass, exceptionArgs, text);
    return withArguments != null ? withArguments : RemoteExceptionRebuilder.rebuild(exceptionClass, text);
  }
}
