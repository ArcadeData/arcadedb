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
package com.arcadedb.database;

import com.arcadedb.ContextConfiguration;
import com.arcadedb.GlobalConfiguration;
import com.arcadedb.Profiler;
import com.arcadedb.database.async.AsyncQuiesce;
import com.arcadedb.database.async.DatabaseAsyncExecutor;
import com.arcadedb.database.async.DatabaseAsyncExecutorImpl;
import com.arcadedb.database.async.ErrorCallback;
import com.arcadedb.database.async.OkCallback;
import com.arcadedb.database.bucketselectionstrategy.PartitionedBucketSelectionStrategy;
import com.arcadedb.engine.Bucket;
import com.arcadedb.engine.RawRecordCallback;
import com.arcadedb.engine.ComponentFile;
import com.arcadedb.engine.Dictionary;
import com.arcadedb.engine.DroppedFilesManifest;
import com.arcadedb.engine.ErrorRecordCallback;
import com.arcadedb.engine.FileManager;
import com.arcadedb.engine.LocalBucket;
import com.arcadedb.engine.MutablePage;
import com.arcadedb.engine.NodeLocalFiles;
import com.arcadedb.engine.PageManager;
import com.arcadedb.engine.PageVersionReservations;
import com.arcadedb.engine.PageSnapshot;
import com.arcadedb.engine.PaginatedComponent;
import com.arcadedb.engine.RenamedFilesManifest;
import com.arcadedb.engine.TransactionManager;
import com.arcadedb.engine.WALFile;
import com.arcadedb.engine.WALFileFactory;
import com.arcadedb.engine.WALFileFactoryEmbedded;
import com.arcadedb.engine.timeseries.TimeSeriesBucket;
import com.arcadedb.engine.timeseries.TimeSeriesEngine;
import com.arcadedb.engine.timeseries.TimeSeriesTagDictionary;
import com.arcadedb.exception.ArcadeDBException;
import com.arcadedb.exception.BrokenChunkChainException;
import com.arcadedb.exception.CommandExecutionException;
import com.arcadedb.exception.ConcurrentModificationException;
import com.arcadedb.exception.DatabaseIsClosedException;
import com.arcadedb.exception.DatabaseIsReadOnlyException;
import com.arcadedb.exception.DatabaseIsReopeningException;
import com.arcadedb.exception.DatabaseMetadataException;
import com.arcadedb.exception.DatabaseNotAvailableException;
import com.arcadedb.exception.DatabaseNotFoundException;
import com.arcadedb.exception.DatabaseOperationException;
import com.arcadedb.exception.DuplicatedKeyException;
import com.arcadedb.exception.GraphBatchInProgressException;
import com.arcadedb.exception.InvalidArgumentException;
import com.arcadedb.exception.InvalidDatabaseInstanceException;
import com.arcadedb.exception.LinkedCommitIncompleteException;
import com.arcadedb.exception.NeedRetryException;
import com.arcadedb.exception.QueryNotIdempotentException;
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.exception.RecordVetoedException;
import com.arcadedb.exception.SerializationException;
import com.arcadedb.exception.TransactionException;
import com.arcadedb.graph.Edge;
import com.arcadedb.graph.GraphBatch;
import com.arcadedb.graph.GraphEngine;
import com.arcadedb.graph.GraphTraversalProviderRegistry;
import com.arcadedb.graph.ImmutableVertex;
import com.arcadedb.graph.MutableEdgeSegment;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.graph.StripeDirectory;
import com.arcadedb.graph.Vertex;
import com.arcadedb.graph.VertexInternal;
import com.arcadedb.graph.olap.GraphAnalyticalView;
import com.arcadedb.graph.olap.GraphAnalyticalViewAutoCreate;
import com.arcadedb.graph.olap.GraphAnalyticalViewPersistence;
import com.arcadedb.graph.olap.GraphAnalyticalViewRegistry;
import com.arcadedb.index.ConsistentKeyLookup;
import com.arcadedb.index.Index;
import com.arcadedb.index.IndexCursor;
import com.arcadedb.index.IndexInternal;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.index.columnar.ColumnarIndexManager;
import com.arcadedb.index.fulltext.LSMTreeFullTextIndex;
import com.arcadedb.index.hash.HashIndexBucket;
import com.arcadedb.index.lsm.LSMTreeIndexBloomFilter;
import com.arcadedb.index.lsm.LSMTreeIndexCompacted;
import com.arcadedb.index.lsm.LSMTreeIndexMutable;
import com.arcadedb.index.sparsevector.SparsePostingLog;
import com.arcadedb.index.sparsevector.SparseSegmentComponent;
import com.arcadedb.index.vector.LSMVectorIndex;
import com.arcadedb.index.vector.LSMVectorIndexGraphFile;
import com.arcadedb.index.vector.VectorDeltaPayloadLedger;
import com.arcadedb.index.vector.VectorGraphBuildCacheLedger;
import com.arcadedb.log.LogManager;
import com.arcadedb.query.QueryEngine;
import com.arcadedb.query.QueryEngineManager;
import com.arcadedb.query.opencypher.optimizer.statistics.GraphStatisticsCache;
import com.arcadedb.query.opencypher.query.CypherPlanCache;
import com.arcadedb.query.opencypher.query.CypherStatementCache;
import com.arcadedb.query.select.Select;
import com.arcadedb.query.sql.SQLQueryEngine;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.query.sql.parser.ExecutionPlanCache;
import com.arcadedb.query.sql.parser.StatementCache;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.EdgeType;
import com.arcadedb.schema.ExternalBucketFiles;
import com.arcadedb.schema.FullTextIndexMetadata;
import com.arcadedb.schema.LocalDocumentType;
import com.arcadedb.schema.LocalSchema;
import com.arcadedb.schema.LocalTimeSeriesType;
import com.arcadedb.schema.LocalVertexType;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.VertexType;
import com.arcadedb.security.PropertyMask;
import com.arcadedb.security.SecurityDatabaseUser;
import com.arcadedb.security.SecurityHelper;
import com.arcadedb.security.SecurityManager;
import com.arcadedb.security.StoredCodeUser;
import com.arcadedb.security.TypeAccessPolicy;
import com.arcadedb.serializer.BinaryComparator;
import com.arcadedb.serializer.BinarySerializer;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONException;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.utility.CollectionUtils;
import com.arcadedb.utility.CoarseClock;
import com.arcadedb.utility.FailPoints;
import com.arcadedb.utility.FileUtils;
import com.arcadedb.utility.LockException;
import com.arcadedb.utility.MultiIterator;
import com.arcadedb.utility.RWLockContext;
import com.arcadedb.utility.RetryBackoff;
import com.arcadedb.utility.VectorApiSupport;

import java.io.File;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.BufferUnderflowException;
import java.nio.channels.ClosedByInterruptException;
import java.nio.channels.ClosedChannelException;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.file.DirectoryIteratorException;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Queue;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.Callable;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.Consumer;
import java.util.function.UnaryOperator;
import java.util.logging.Level;

/**
 * Local implementation of {@link Database}. It is based on files opened on the local file system.
 * <p>
 * Thread safe and therefore the same instance can be shared among threads.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public class LocalDatabase extends RWLockContext implements DatabaseInternal {
  public static final int EDGE_LIST_INITIAL_CHUNK_SIZE         = 64;
  // #6965: page versions the replication log assigned but this node has not applied yet (HA leader only)
  private volatile PageVersionReservations pageVersionReservations;
  /**
   * Why this database refuses writes right now, empty when it accepts them (issue #8270). Never mutated: replaced as a whole
   * under {@link #writeRefusalLock}, so the commit path reads it with one volatile load and no lock.
   * <p>
   * Set by a server that has opened the database before it can replicate it: on a node configured for high
   * availability the databases are opened, and the network listeners started, before the HA plugin wraps each
   * database for replication. A commit or a schema change reaching this instance in that window would be applied
   * here and nowhere else, and the Raft replay that follows would then splice the cluster's committed pages over it
   * at the same page versions. And by a server restoring a backup over it (issue #10689): every write made until the
   * restore swaps the backup in would be acknowledged and then destroyed. Unlike the recovery fence it does not block
   * reads. Several refusals can stand at once, and each is lifted by whoever put it, so ending one never ends another.
   */
  private volatile WriteRefusal[]          writeRefusals     = NO_WRITE_REFUSAL;
  private final    Object                  writeRefusalLock  = new Object();
  private static final WriteRefusal[]      NO_WRITE_REFUSAL  = new WriteRefusal[0];
  /**
   * The commits that passed the write refusal's check under this database's lock and go on completing after they left it (issue
   * #10881): an HA leader replicates between its two commit phases with no lock held, and a schema session ships its entry after
   * the write lock is released. {@link #awaitCommitsInFlight()} waits for them as well as for the holders of the shared lock. One
   * atomic increment and decrement per replicated commit, a quorum round trip, and nothing at all on a standalone commit.
   */
  private final    AtomicInteger           commitsInFlightOutsideLock = new AtomicInteger();
  private final    Object                  commitsInFlightDrained     = new Object();
  // Changed only under commitsInFlightDrained; read without it by endCommitInFlight(), so a decrement that finds no waiter skips
  // the monitor. A waiter arriving just after that read re-checks the counter under the monitor, and waits timed anyway
  private volatile int                     commitsInFlightWaiters;
  private static final long                COMMITS_IN_FLIGHT_WARNING_NANOS = TimeUnit.SECONDS.toNanos(10);

  /**
   * @param unavailable {@code true} when the refusal lasts as long as an operator's operation (a restore), and so is answered
   *                    as a database not available rather than as a conflict a retry resolves at once
   */
  private record WriteRefusal(String reason, boolean unavailable) {
  }
  public static final int MAX_RECOMMENDED_EDGE_LIST_CHUNK_SIZE = 8192;
  /** Header ({@code MutableEdgeSegment.CONTENT_START_POSITION}) plus room for a couple of maximum-width entries. */
  public static final int MIN_EDGE_LIST_CHUNK_SIZE             = 32;

  /**
   * The per-database settings file, next to {@code schema.json} in the database directory. Named here rather than
   * spelled out at each use so the snapshot's t0 configuration capture (#6114) and this class agree by construction.
   */
  public static final String CONFIGURATION_FILE_NAME = "configuration.json";

  static {
    // BEFORE ANY JVECTOR CLASS RESOLVES ITS PROVIDER: A NATIVE IMAGE RUNS THE VECTOR API WITHOUT SIMD (#10072)
    VectorApiSupport.configureJVectorProvider();
  }

  /** The indexes whose compaction gave up because another thread had the exclusive lock, see {@link #retryCompaction}. */
  private final        Queue<IndexInternal> refusedCompactions = new ConcurrentLinkedQueue<>();
  /** The indexes a commit found due for a compaction that could not be scheduled, see {@link #postponeCompaction}. */
  private final        Set<IndexInternal>   postponedCompactions = ConcurrentHashMap.newKeySet();
  /** Set on the thread whose index compaction an HA leader deferred for a recording session in progress, see {@link #deferCompactionToTheSessionEnd}. */
  private final        ThreadLocal<Boolean> compactionDeferredToTheSessionEnd = new ThreadLocal<>();

  /** What {@link #quiesceAsync()} hands back on a database that never created an async executor: nothing to park. */
  private static final AsyncQuiesce NO_ASYNC_TO_QUIESCE = () -> {
  };

  /** The most lists whose census failure is reported at WARNING by one database; the counter is not bounded (#10100). */
  private static final int MAX_REPORTED_CENSUS_FAILURES = 64;

  private static final Set<String> SUPPORTED_FILE_EXT = Set.of(
      Dictionary.DICT_EXT,
      LocalBucket.BUCKET_EXT,
      LSMTreeIndexMutable.NOTUNIQUE_INDEX_EXT,
      LSMTreeIndexMutable.UNIQUE_INDEX_EXT,
      LSMTreeIndexCompacted.NOTUNIQUE_INDEX_EXT,
      LSMTreeIndexCompacted.UNIQUE_INDEX_EXT,
      LSMTreeIndexBloomFilter.FILE_EXT,
      LSMVectorIndex.FILE_EXT,
      LSMVectorIndexGraphFile.FILE_EXT,
      SparseSegmentComponent.FILE_EXT,
      SparsePostingLog.FILE_EXT,
      TimeSeriesBucket.BUCKET_EXT,
      TimeSeriesTagDictionary.DICT_EXT,
      HashIndexBucket.UNIQUE_INDEX_EXT,
      HashIndexBucket.NOTUNIQUE_INDEX_EXT);

  /**
   * True when {@code fileName}'s extension is one the {@link FileManager} treats as a component file, i.e. one whose
   * content a point-in-time page snapshot (#6075) covers. The extension is taken from the NAME, never the path, so a
   * database directory containing a dot does not confuse it - the same rule
   * {@code FileManager.scanDirectoryForComponentFiles} applies when deciding what to register.
   * <p>
   * Exposed (#6116) so a reader walking the database DIRECTORY rather than the registered files - the HA
   * {@code /checksums} endpoint - can tell a page file from a configuration or time-series file by name alone. The
   * obvious alternative, asking the {@code FileManager} which files it currently has registered, is a moving target:
   * index compaction creates and drops component files WITHOUT the database write lock, so a set captured a moment
   * earlier can miss a file that is already on disk.
   */
  public static boolean isComponentFileName(final String fileName) {
    final int lastDot = fileName.lastIndexOf('.');
    return lastDot >= 0 && SUPPORTED_FILE_EXT.contains(fileName.substring(lastDot + 1));
  }

  public final       AtomicLong                                indexCompactions          = new AtomicLong();
  // #8649: count() recomputes not cached because a replicated apply wrote the bucket without its lock during the scan
  public final       AtomicLong                                recountPublishesRefused   = new AtomicLong();
  // #10100: lightweight-edge census builds that failed, so that every edge of the list walks it alone
  private final      AtomicLong                                lightEdgeCensusFallbacks  = new AtomicLong();
  private final      Set<String>                               lightEdgeCensusReported   = ConcurrentHashMap.newKeySet();
  protected final    String                                    name;
  protected final    ComponentFile.MODE                        mode;
  protected final    ContextConfiguration                      configuration;
  protected final    String                                    databasePath;
  // #12025: tells the instances of one path apart in DatabaseFactory's list of closes that left pages to the recovery
  private static final AtomicLong                                INSTANCE_SEQUENCE         = new AtomicLong();
  private final      long                                      instanceSequence          = INSTANCE_SEQUENCE.incrementAndGet();
  protected final    BinarySerializer                          serializer;
  protected final    RecordFactory                             recordFactory             = new RecordFactory();
  protected final    GraphEngine                               graphEngine;
  protected final    WALFileFactory                            walFactory;
  protected final    DocumentIndexer                           indexer;
  protected final    DatabaseStats                             stats                     = new DatabaseStats();
  // SEE getModificationCount(): A DEDICATED COUNTER, NOT A SUM OF STATISTICS THAT MISS SOME WRITE PATHS (#8400)
  private final      AtomicLong                                modificationCount         = new AtomicLong();
  protected          FileManager                               fileManager;
  protected          LocalSchema                               schema;
  protected          TransactionManager                        transactionManager;
  // Created in openInternal() before the schema loads, so the load can register the COLUMNAR indexes it finds
  private            ColumnarIndexManager                      columnarIndexManager;
  /**
   * The heap the delta buffers of this database's vector indexes hold in payloads, which
   * {@code arcadedb.vectorIndex.deltaCacheMaxHeapPercent} bounds for all of them together (issue #12379).
   */
  private final      VectorDeltaPayloadLedger                  vectorDeltaPayloadLedger  = new VectorDeltaPayloadLedger();
  /**
   * The heap the caches of the graph builds running on this database's vector indexes plan on (issue #12544), charged to
   * the search caches, to the other builds and to the delta payload budget.
   */
  private final      VectorGraphBuildCacheLedger               vectorGraphBuildCacheLedger = new VectorGraphBuildCacheLedger();
  protected volatile DatabaseAsyncExecutorImpl                 async                     = null;
  // Held only for short, non-blocking sections: setWrappedDatabaseInstance() takes it from the HA wrapper's constructor,
  // so nothing may ever wait for the async workers while holding it.
  protected final    Lock                                      asyncLock                 = new ReentrantLock();
  protected          boolean                                   autoTransaction           = false;
  private            boolean                                   replicatedNode            = false;
  protected volatile boolean                                   open                      = false;
  /**
   * Set by {@link #closeForReopen()}: this instance was closed so that the same database could be reopened (#8199). Never
   * reset, because an instance is single-use: it is opened once, by the factory that builds it, and a reopen is a new one.
   */
  private volatile boolean                                     closedForReopen           = false;
  private final    LinkedCommit.State                          linkedCommitState         = new LinkedCommit.State();
  private            boolean                                   readYourWrites            = true;
  // Database-wide durability settings (issue #8352): null until set, so every thread follows the database's
  // configuration as it is at its commit (issue #15265). A thread's own setting (Transaction.setUseWAL() and siblings) wins.
  private volatile   Boolean                                   useWALSetting;
  private volatile   WALFile.FlushType                         walFlushSetting;
  private volatile   boolean                                   asyncFlush                = true;
  private final      Map<CALLBACK_EVENT, List<Callable<Void>>> callbacks;
  private final      StatementCache                            statementCache;
  private final      ExecutionPlanCache                        executionPlanCache;
  private final      CypherStatementCache                      cypherStatementCache;
  private final      CypherPlanCache                           cypherPlanCache;
  private final      GraphStatisticsCache                      graphStatisticsCache      = new GraphStatisticsCache();
  private final      File                                      configurationFile;
  /** Serializes the writers of {@link #configurationFile} (issue #9763: the HA apply read-modify-writes it). */
  private final      Object                                    configurationFileLock     = new Object();
  /**
   * Orders a replicated configuration change against an undo of a setting whose save failed or had an unknown
   * outcome, so the undo reads {@code configuration.json} and puts the setting back as one step the apply cannot
   * interleave with (issue #9904).
   */
  private final      Object                                    configurationApplyLock    = new Object();
  /**
   * The {@link #changeSetting(String, Runnable) change} whose value each setting holds, by key, when that value was
   * stored by one: what tells an undo whether its change is still the latest, and whether the value it would put back
   * belongs to a change that was itself refused (issue #9951). A setting written since by anything else (the apply of a
   * replicated change, a restore from {@code configuration.json}) has no entry. Guarded by {@link #configurationApplyLock}.
   */
  private final      Map<String, SettingToken>                 settingTokens             = new HashMap<>();
  // VOLATILE: the HA wrap installs the wrapper from the plugin's thread, and handles resolved before it
  // (ServerDatabase.commit(), issue #8282) read it from connection threads with no lock in common
  private volatile   DatabaseInternal                          wrappedDatabaseInstance   = this;
  private final      SecurityManager                           security;
  /**
   * Per-database attachments, keyed by name: the lazily built query engine of each language, and the server's
   * {@link com.arcadedb.engine.MaintenanceCoordinator} when one is bound.
   * <p>
   * CONCURRENT, and that is not decoration. The query-engine factories write here from a request thread the
   * first time a language is used on this database, so two requests in two languages already raced on a plain
   * {@code HashMap} - and a put concurrent with a get on one is not merely lost, it can corrupt the table. Since
   * issue #7443 the server also writes here when it wraps a live database (HA rewraps one that is already
   * serving requests) and {@code BACKUP DATABASE} / {@code IMPORT DATABASE} read it, so the exposure is wider
   * than it was. A {@link ConcurrentHashMap} read is no slower than a {@code HashMap} one and takes no lock.
   */
  private final      Map<String, Object>                       wrappers                  = new ConcurrentHashMap<>();
  private            File                                      lockFile;
  private            RandomAccessFile                          lockFileIO;
  private            FileChannel                               lockFileIOChannel;
  private            FileLock                                  lockFileLock;
  private final      RecordEventsRegistry                      events                    = new RecordEventsRegistry();
  private final      ConcurrentHashMap<String, QueryEngine>    reusableQueryEngines      = new ConcurrentHashMap<>();
  private final      GlobalVariableStore                       globalVariables           = new GlobalVariableStore(this);
  private            TRANSACTION_ISOLATION_LEVEL               transactionIsolationLevel = TRANSACTION_ISOLATION_LEVEL.READ_COMMITTED;
  private            long                                      openedOn;
  private            long                                      lastUpdatedOn;
  private            long                                      lastUsedOn;
  private            int                                       cachedHashCode            = 0;
  /** Guards against concurrent GraphBatch instances on this database. Never routed through a wrapper. */
  private final      AtomicBoolean                             batchInProgress           = new AtomicBoolean(false);

  protected LocalDatabase(final String path, final ComponentFile.MODE mode, final ContextConfiguration configuration,
      final SecurityManager security, final Map<CALLBACK_EVENT, List<Callable<Void>>> callbacks) {
    // #8838: STRIPED, SO CONCURRENT RECORD LOOKUPS DO NOT ALL WRITE THE SAME LOCK WORD
    super(defaultStripeCount());
    try {
      this.mode = mode;
      this.configuration = configuration;
      this.security = security;
      this.callbacks = callbacks;
      this.serializer = new BinarySerializer(configuration);
      this.walFactory = mode == ComponentFile.MODE.READ_WRITE ? new WALFileFactoryEmbedded() : null;
      this.statementCache = new StatementCache(this,
          configuration.getValueAsInteger(GlobalConfiguration.SQL_STATEMENT_CACHE));
      this.executionPlanCache = new ExecutionPlanCache(this,
          configuration.getValueAsInteger(GlobalConfiguration.SQL_STATEMENT_CACHE));
      this.cypherStatementCache =
          new CypherStatementCache(this, configuration.getValueAsInteger(GlobalConfiguration.OPENCYPHER_STATEMENT_CACHE));
      this.cypherPlanCache = new CypherPlanCache(this,
          configuration.getValueAsInteger(GlobalConfiguration.OPENCYPHER_PLAN_CACHE));

      // BOTH SEPARATOR CONVENTIONS, NOT ONLY THIS JVM'S OWN File.separator. THE path IS CALLER-SUPPLIED - EMBEDDED
      // API, CONFIGURATION FILE, ENVIRONMENT VARIABLE - AND IS ROUTINELY WRITTEN WITH '/' EVEN ON WINDOWS. WITH THE
      // File.separator-ONLY LOOKUP, A WINDOWS USER PASSING "C:/data/mydb" GOT THE WHOLE PATH AS THE DATABASE NAME
      // INSTEAD OF "mydb" - AND A TRAILING '/' WAS NOT STRIPPED EITHER, WHICH THEN MADE THE NAME EMPTY (ISSUE #7588)
      databasePath = FileUtils.stripTrailingSeparator(path);

      configurationFile = new File(databasePath + File.separator + CONFIGURATION_FILE_NAME);

      name = FileUtils.getFileNameFromPath(databasePath);

      checkDatabaseName();

      indexer = new DocumentIndexer(this);
      graphEngine = new GraphEngine(this);

    } catch (DatabaseOperationException e) {
      throw e;
    } catch (Exception e) {
      throw new DatabaseOperationException("Error on creating new database instance", e);
    }
  }

  public static int getNewEdgeListSize(final int previousSize) {
    if (previousSize == 0)
      // Floored: the chunk buffer is not auto-resizable, so a configured value that cannot hold the header plus one
      // entry fails at the first append with "Cannot resize the buffer" rather than at configuration time.
      return Math.max(MIN_EDGE_LIST_CHUNK_SIZE,
          GlobalConfiguration.GRAPH_EDGE_LIST_INITIAL_CHUNK_SIZE.getValueAsInteger());

    int newSize = previousSize * 2;
    if (newSize > MAX_RECOMMENDED_EDGE_LIST_CHUNK_SIZE)
      newSize = MAX_RECOMMENDED_EDGE_LIST_CHUNK_SIZE;
    return newSize;
  }

  protected void open() {
    // A DIRECTORY THAT HOLDS NO SCHEMA IS NO DATABASE, THE RULE DatabaseFactory.exists() AND create() APPLY TOO (ISSUE #14365): A
    // READ-WRITE OPEN OF IT USED TO SUCCEED AND WRITE A DICTIONARY, A WAL AND A LOCK FILE INTO WHATEVER DIRECTORY THE PATH NAMED, AN
    // EMPTY ONE, A DIRECTORY OF DATABASES OR AN UNRELATED ONE, AND A READ_ONLY OPEN FAILED ON THE MISSING DICTIONARY WITH A
    // DatabaseMetadataException INSTEAD OF SAYING THAT NO DATABASE IS THERE
    final File databaseDirectory = new File(databasePath);
    if (!DatabaseFactory.holdsDatabase(databaseDirectory))
      // The narrower type, not the generic DatabaseOperationException: "you named a database that is not here" is
      // permanent and the caller's, and a protocol that can say so - HTTP's 404, Bolt's DatabaseNotFound - could
      // otherwise tell it apart only by matching on this message's wording (issue #7874).
      throw new DatabaseNotFoundException(
          "Database '" + databasePath + "' does not exist" + (databaseDirectory.exists() ? ": the directory holds no database" : ""));

    if (configurationFile.exists()) {
      try {
        final String content = FileUtils.readFileAsString(configurationFile);
        configuration.reset();
        configuration.fromJSON(content, "configuration of database '" + name + "'");
      } catch (final IOException e) {
        LogManager.instance().log(this, Level.SEVERE, "Error on loading configuration from file '%s'", e,
            configurationFile);
      }
    }

    openInternal();

    try {
      executeCallbacks(CALLBACK_EVENT.DB_AFTER_OPEN);
    } catch (final IOException e) {
      LogManager.instance().log(this, Level.SEVERE, "Error on executing DB_AFTER_OPEN callbacks", e);
    }

    // Restore Graph Analytical Views persisted in schema extensions
    try {
      GraphAnalyticalViewPersistence.restoreAll(this);
    } catch (final Exception e) {
      LogManager.instance().log(this, Level.WARNING, "Error restoring Graph Analytical Views on database open", e);
    }

    // Builds a view for a small graph that has none (arcadedb.gavAutoCreate, off by default, issue #11439)
    GraphAnalyticalViewAutoCreate.apply(this);
  }

  protected void create() {
    final File databaseDirectory = new File(databasePath);
    if (DatabaseFactory.holdsDatabase(databaseDirectory))
      throw new DatabaseOperationException("Database '" + databasePath + "' already exists");

    if (!databaseDirectory.exists() && !databaseDirectory.mkdirs())
      throw new DatabaseOperationException("Cannot create directory '" + databasePath + "'");

    openInternal();

    schema.saveConfiguration();

    try {
      saveConfiguration();
    } catch (final IOException e) {
      LogManager.instance().log(this, Level.SEVERE, "Error on saving configuration to file '%s'", e, configurationFile);
    }
  }

  @Override
  public void drop() {
    // THE PATH STAYS TAKEN, IN THE FACTORY'S REGISTRY, UNTIL THE FILES ARE GONE (ISSUE #12808): THE CLOSE BELOW USED TO RELEASE IT,
    // AND A create() OR open() OF THE SAME PATH IN THE WINDOW BEFORE THE DELETE FINISHED BUILT ITS INSTANCE OVER THE FILES BEING
    // DELETED, WHICH THE DELETE THEN TOOK FROM UNDER IT AND LEFT A TORN DIRECTORY THAT COULD BE NEITHER OPENED NOR CREATED. A CALLER
    // IN THE WINDOW IS REFUSED AS "ACTIVE INSTANCE" INSTEAD, WHICH IS WHAT IT WOULD BE TOLD BY A DATABASE STILL CLOSING.
    // THE DEFERRAL IS DECIDED BY THE CALL THAT WINS THE CLOSING CAS AND HANDED BACK AS ITS RESULT, NEVER THROUGH A FIELD: A
    // close() RACING THIS DROP ON ANOTHER THREAD MUST NOT SEE THIS DROP'S INTENT, OR IT LEFT ITS UNREGISTRATION TO A DROP THAT
    // WAS REFUSED, AND THE CLOSED INSTANCE STAYED IN THE REGISTRY FOR THE REST OF THE JVM (THE #8316 SYMPTOM)
    checkDatabaseIsOpen(true, "Cannot drop database");
    final List<File> externalBucketFiles = getExternalBucketFilesOutsideDatabase();
    final boolean registrationKept = closeForDrop(true);
    try {
      final Consumer<LocalDatabase> afterDropCloseHook = TEST_AFTER_DROP_CLOSE_HOOK;
      if (afterDropCloseHook != null)
        afterDropCloseHook.accept(this);

      final File databaseDirectory = new File(databasePath);
      executeInWriteLock(() -> {
        FileUtils.deleteRecursively(databaseDirectory);
        return null;
      });

      // THE DELETE ONLY LOGS WHAT IT COULD NOT REMOVE (ISSUE #12865): A DROP THAT LEFT FILES BEHIND MUST NOT REPORT SUCCESS, OR THE
      // CALLER IS TOLD THE DATABASE IS GONE WHILE create() OF THE PATH IS REFUSED AS "ALREADY EXISTS" AND open() BRINGS THE DATA
      // BACK. CHECKED WHILE THE PATH IS STILL HELD IN THE REGISTRY, SO NO create() CAN PUT NEW FILES THERE IN BETWEEN. AN EMPTY
      // DIRECTORY LEFT BEHIND (A MOUNT POINT, A PARENT THAT REFUSES THE UNLINK) HOLDS NO DATABASE AND IS NOT A FAILURE
      checkDatabaseDirectoryIsGone(databaseDirectory.toPath());

      // THE EXTERNAL BUCKETS KEPT ON ANOTHER PATH GO WITH IT (ISSUE #16272). LAST, SO A DROP THAT IS REFUSED ABOVE LEAVES THEM. ONE THAT
      // CANNOT BE DELETED IS LOGGED AND DOES NOT FAIL THE DROP: THE DATABASE IS GONE, AND A RESTORE THAT REPLACES IT MUST GO ON
      ExternalBucketFiles.delete(externalBucketFiles);
    } finally {
      // WHATEVER BECAME OF THE DELETE: NOTHING IS LEFT TO KEEP THE PATH FOR. A DROP THAT LOST THE CLOSING CAS TO A CONCURRENT
      // close() HAS NOTHING TO UNREGISTER, THAT CLOSE DID IT
      if (registrationKept)
        unregisterClosedInstance();
    }
  }

  /**
   * The files of the external-property buckets of this open database that are not in its directory, for whoever deletes the directory to
   * delete them too. Without the ones in a directory the database is not allowed to use: these are reported and stay.
   */
  public List<File> getExternalBucketFilesOutsideDatabase() {
    final List<File> result = new ArrayList<>();
    final File databaseDirectory = new File(databasePath);
    final Set<String> missing = new TreeSet<>();
    for (final DocumentType type : schema.getTypes()) {
      final LocalDocumentType localType = (LocalDocumentType) type;
      missing.addAll(localType.getMissingExternalBuckets());
      for (final LocalBucket bucket : localType.getExternalBuckets()) {
        final File file = bucket.getOSFile();
        if (!ExternalBucketFiles.isInDirectory(file, databasePath)
            && !schema.isExternalBucketDirectoryContested(file.getAbsoluteFile().getParentFile())
            && ExternalBucketFiles.isAllowed(file.getAbsoluteFile().getParentFile(), databaseDirectory))
          result.add(file);
      }
    }
    if (!missing.isEmpty())
      LogManager.instance().log(this, Level.WARNING,
          "Database '%s' is being removed, but the files of its external buckets %s were not found when it was opened: they stay where "
              + "they are and are to be deleted by hand", null, name, missing);
    return result;
  }

  /**
   * Throws when the directory of the database is still there with any entry in it, or cannot be inspected: only a directory
   * that is gone (NoSuchFileException) or empty holds no database. File.exists() and File.list() are not enough, because they
   * answer "absent" or null for a directory they are not allowed to look at (an unreadable directory, an ancestor without
   * search permission), where the delete removed nothing either.
   */
  private void checkDatabaseDirectoryIsGone(final Path databaseDirectory) {
    final List<String> leftOver = new ArrayList<>();
    try (final DirectoryStream<Path> entries = Files.newDirectoryStream(databaseDirectory)) {
      for (final Path entry : entries)
        leftOver.add(entry.getFileName().toString());
    } catch (final NoSuchFileException e) {
      return;
    } catch (final IOException | DirectoryIteratorException e) {
      throw new DatabaseOperationException(
          "Database '" + databasePath + "' was closed but its files could not be deleted: its directory cannot be inspected (" + e
              + ")", e);
    }

    if (leftOver.isEmpty())
      return;

    Collections.sort(leftOver);
    final int listed = Math.min(leftOver.size(), 10);
    final StringBuilder buffer = new StringBuilder();
    for (int i = 0; i < listed; i++) {
      if (i > 0)
        buffer.append(", ");
      buffer.append(leftOver.get(i));
    }
    if (leftOver.size() > listed)
      buffer.append(" and ").append(leftOver.size() - listed).append(" more");
    throw new DatabaseOperationException("Database '" + databasePath + "' was closed but its files could not be deleted: " + buffer);
  }

  /**
   * Closes the database with the same semantics {@link #drop()} uses - no index flush and no file sync, since
   * the content is about to be discarded - but leaves the files at {@link #getDatabasePath()} in place, so the
   * caller owns their removal. Callers that must not pay for the recursive delete on their own thread use this
   * to rename the directory aside and delete it elsewhere.
   */
  @Override
  public void closeForDrop() {
    closeForDrop(false);
  }

  /**
   * @param keepRegistration true to leave this instance in the factory's registry once closed, for the caller to unregister
   *
   * @return true when this call closed the instance and left its registration to the caller (only with keepRegistration)
   */
  private boolean closeForDrop(final boolean keepRegistration) {
    checkDatabaseIsOpen(true, "Cannot drop database");

    if (isTransactionActive())
      throw new DatabaseOperationException("Cannot drop the database in transaction");

    return closeInternal(true, keepRegistration);
  }

  @Override
  public void close() {
    closeInternal(false, false);
  }

  /**
   * Closes this instance because the same database is about to be reopened under its name, by whoever closes it - an HA
   * snapshot reinstall swapping its files, say. An operation still holding this handle is then refused with the
   * retryable {@link DatabaseIsReopeningException} instead of the permanent {@link DatabaseIsClosedException}, since the
   * database resolved again is the reopened one (issue #8199).
   */
  @Override
  public void closeForReopen() {
    closedForReopen = true;
    closeInternal(false, false);
  }

  /**
   * True once {@link #closeForReopen()} has started: from then on {@code begin()} is refused, so close-time work that needs a
   * transaction (a vector index's graph build on flush) must be deferred rather than attempted.
   */
  public boolean isClosedForReopen() {
    return closedForReopen;
  }

  /**
   * What an operation on this closed handle is refused with: the retryable {@link DatabaseIsReopeningException} when it was closed
   * for a reopen, the permanent one otherwise.
   */
  private DatabaseIsClosedException closedException() {
    return closedForReopen ? new DatabaseIsReopeningException(name) : DatabaseIsClosedException.of(name);
  }

  /**
   * Test only API. Simulates a forced kill of the JVM leaving the database with the .lck file on the file system.
   * <p>
   * NOTE (#4927): kill() deliberately does NOT release this instance's PageManager lifecycle reference -
   * the documented kill-then-close contract relies on the following {@code close()} releasing it
   * (closeInternal's release runs with {@code open == false} too, exactly once via its CAS). A kill()
   * never followed by close() pins the page manager open for the JVM's life.
   */
  @Override
  public void kill() {
    if (async != null)
      async.kill();

    if (getTransaction().isActive())
      // ROLLBACK ANY PENDING OPERATION
      getTransaction().kill();

    // #5418: a real crash takes the index background threads down with the process, so the simulation must too -
    // otherwise a vector index inactivity timer survives the "crash" and later fires against a dead database. The schema's
    // index warm-up thread is one of them (#10156).
    try {
      schema.stopIndexWarmUp();
    } catch (final Exception e) {
      // IGNORE IT: THIS IS A CRASH SIMULATION
    }
    for (final Index idx : schema.getIndexes()) {
      try {
        ((IndexInternal) idx).releaseBackgroundResources();
      } catch (final Exception e) {
        // IGNORE IT: THIS IS A CRASH SIMULATION
      }
    }

    // no I/O and no wait: the columnar apply tick and maintenance stop scheduling, as a crash would stop them
    columnarIndexManager.kill();

    try {
      schema.close();
      PageManager.INSTANCE.simulateKillOfDatabase(this);
      fileManager.close();
      transactionManager.kill();

      if (lockFile != null) {
        try {
          if (lockFileLock != null) {
            lockFileLock.release();
          }
          if (lockFileIOChannel != null)
            lockFileIOChannel.close();
          if (lockFileIO != null)
            lockFileIO.close();
        } catch (final IOException e) {
          // IGNORE IT
        }
      }

    } finally {
      open = false;

      // CLEAR ANY THREAD-LOCAL CONTEXT POINTING AT THIS (NOW DEAD) DATABASE, OTHERWISE A SUBSEQUENT OPERATION ON THE SAME
      // THREAD (E.G. RESOLVING A BARE RID) WOULD STILL FIND THE KILLED DATABASE AS THE ACTIVE ONE. MIRRORS close().
      // UNLIKE closeInternal, THE RETURNED CONTEXTS ARE NOT ROLLED BACK, AND ONCE UNLINKED HERE THE DEAD-THREAD
      // SWEEP CAN NEVER REACH THEM EITHER. THAT IS SAFE ONLY IN THIS TEST-ONLY CRASH SIMULATION: THE FILE LOCKS
      // THEY COULD HOLD LIVE IN THIS INSTANCE'S TransactionManager LockManager, WHICH transactionManager.kill()
      // ALREADY CLOSED ABOVE - A REOPENED DATABASE STARTS WITH A FRESH LockManager, SO NOTHING CAN LEAK
      try {
        DatabaseContext.INSTANCE.removeAllContexts(databasePath);
      } catch (final Throwable e) {
        // IGNORE IT
      }

      Profiler.INSTANCE.unregisterDatabase(LocalDatabase.this);
    }
  }

  @Override
  public boolean isAsyncProcessing() {
    if (async != null) {
      asyncLock.lock();
      try {
        return async.isProcessing();
      } finally {
        asyncLock.unlock();
      }
    }
    return false;
  }

  @Override
  public void waitForAsyncCompletion() {
    // Read the field, never async(): that accessor CREATES the executor - worker threads included - and a database
    // that never used async must not grow a thread pool just because somebody asked whether it was idle.
    //
    // And read it WITHOUT asyncLock, unlike isAsyncProcessing() one method up. That lock exists to serialize the
    // lazy creation in async(); the field is volatile and, once assigned, is never assigned again - not even on
    // close - so the only two values this read can see are "no executor yet" and "the one and only executor". A
    // lock here would buy nothing and would be held across a blocking wait.
    final DatabaseAsyncExecutorImpl executor = async;
    if (executor == null)
      return;

    // REFUSED, not attempted, when the caller is one of the executor's own workers. waitCompletion() enqueues a
    // marker on every worker - this thread's own included - and blocks until each has run, and the only consumer of
    // a worker's queue is that worker: it would park on a marker nobody can dequeue and be lost for the life of the
    // process. There is no honest alternative to refusing, either. Silently skipping the wait would put back exactly
    // the bug this barrier exists to close, over the caller's OWN uncommitted batch; committing that batch here would
    // commit the enclosing task's writes mid-task, which is the per-task atomicity AsyncThread.executeTask guards.
    //
    // NeedRetryException, and worded like it, because that is what RebuildIndexStatement.buildIndex already threw for
    // this exact situation (issue #2097) - the guard now lives once, on the operation that cannot be satisfied,
    // instead of once per call site that happens to remember it.
    if (executor.isCurrentThreadOneOfMyWorkers())
      throw new NeedRetryException(
          "Cannot wait for the asynchronous executor of database '" + name + "' from one of its own worker threads: "
              + "the wait would never end. Run this command synchronously (awaitResponse=true) instead");

    // ALREADY QUIESCED BY THIS THREAD (issue #10537): the quiescence committed every worker's batch before it parked the worker, which
    // is all this barrier asks for, and the park holds the workers until it is released - after this call returns. The marker the
    // barrier would enqueue on each of them is therefore never dequeued, and a builder reached from under a frame that took its
    // quiescence before the write lock (the CREATE ... TYPE statement, TypeBuilder, Labels.ensureCompositeType) waited here until its
    // timeout. A nested quiescence rides on the outer one for the same reason (see quiesceWorkers).
    if (executor.isQuiescedByCurrentThread())
      return;

    // Unconditional, and that is the whole point (issue #6281). isProcessing() is not a precondition that can be
    // tested first: a worker keeps ONE transaction open across up to ASYNC_TX_BATCH_SIZE tasks, so an executor whose
    // queues are drained and whose workers are parked can still be holding thousands of uncommitted records.
    // waitCompletion() is the only operation that closes that batch - it enqueues a marker BEHIND everything already
    // submitted on every worker and that marker commits - so it has to run even when the executor looks idle.
    //
    // ONE call, not a loop while isAsyncProcessing() (issue #11155). waitCompletion() already goes around again for
    // what a single pass can miss, the cascades a worker schedules (#6462). What the loop added on top was waiting for
    // the tasks OTHER threads submit after this call began, which a steady async producer never stops doing, so the
    // build waited for ever. Those tasks race the build whether it waits for them or not: quiesceAsync() is what keeps
    // them out of a scan. An interrupt makes waitCompletion() restore the flag and return, left for the caller.
    executor.waitCompletion();
  }

  @Override
  public AsyncQuiesce quiesceAsync() {
    // The field, never async(), for the same reason waitForAsyncCompletion() reads it: quiescing an executor that
    // does not exist must not CREATE one. This is the reason BucketIndexBuilder no longer calls async() itself - it
    // did, unconditionally, so building an index on a database that had never touched the async API started a full
    // set of worker threads to park them (issue #6303, item 2).
    final DatabaseAsyncExecutorImpl executor = async;
    if (executor == null)
      return NO_ASYNC_TO_QUIESCE;

    return executor.quiesceWorkers();
  }

  /**
   * The asynchronous executor of this database <b>if one already exists</b>, and {@code null} otherwise - never a
   * newly created one, unlike {@link #async()}, whose lazy creation starts a full set of worker threads.
   * <p>
   * The same rule {@link #waitForAsyncCompletion()} and {@link #quiesceAsync()} follow, and for the same reason,
   * exported for the one caller that lives outside this class: {@code Profiler} reads async counters on every metrics
   * scrape AND on every database close, and going through {@code async()} there made merely observing a database
   * grow it a worker pool - one that the close path had already passed, so nothing was left to shut it down
   * (issue #6526 review).
   *
   * @see #async()
   */
  public DatabaseAsyncExecutorImpl getAsyncIfExists() {
    // The volatile field, unlocked: asyncLock serializes the lazy creation in async(), and once assigned this field
    // is never assigned again - not even on close - so the only two values a reader can see are "no executor yet"
    // and "the one and only executor".
    return async;
  }

  /**
   * The asynchronous executor of this database, created on the first call. A database that is closing (or closed) and has none
   * yet is refused instead, with the exception the other entry points of a closed database throw: the executor starts a whole
   * pool of worker threads, and one created after the close decided there was nothing to stop is stopped by nobody but the safety
   * net inside the write-locked teardown, whose join waits for workers that need the very lock the closer holds (issue #14191).
   * An executor that already exists is returned whatever the state, so the tasks a close is draining can still schedule
   * their follow-ups.
   *
   * @see #getAsyncUnlessClosing()
   */
  public DatabaseAsyncExecutor async() {
    // Its tasks run on threads of their own, outside of the scope the caller is in
    ReadOnlyScope.checkWrite("use the asynchronous executor");
    final DatabaseAsyncExecutorImpl executor = getAsyncUnlessClosing();
    if (executor == null)
      throw closedException();
    return executor;
  }

  /**
   * Like {@link #async()}, but answering {@code null} instead of throwing when the executor does not exist and this database is
   * closing or closed: for the callers that schedule BACKGROUND work and can simply skip it. The index compaction hooks are the
   * ones, and they have to skip rather than throw: they run after the WAL point of no return of the commit, where an exception
   * fences the database (#6505), and a compaction scheduled while the database closes is moot, as the close flushes the indexes.
   * <p>
   * The flag is read under {@link #asyncLock}, the lock the executor is created under, and the close takes that lock once after
   * it set the flag ({@link #closeInternal}): a creation that saw the flag clear has published its executor by the time the
   * close looks for one, and a creation that comes later sees the flag set. There is no moment where the close finds none and
   * the executor appears anyway.
   */
  public DatabaseAsyncExecutorImpl getAsyncUnlessClosing() {
    DatabaseAsyncExecutorImpl executor = async;
    if (executor == null) {
      asyncLock.lock();
      try {
        executor = async;
        if (executor == null && !closing.get())
          async = executor = new DatabaseAsyncExecutorImpl(wrappedDatabaseInstance, getConfiguration());
      } finally {
        asyncLock.unlock();
      }
    }
    return executor;
  }

  /**
   * <b>Must stay lock-free, and must stay callable on a closed database (#5636.)</b> {@code Profiler} reads this
   * while holding its own monitor - both on a metrics scrape and from {@code unregisterDatabase} on the close path -
   * so acquiring a database lock here would put a database lock on the other side of a wait for that monitor, which
   * is a deadlock. It reads plain atomics today; keep it that way.
   */
  @Override
  public void countRecordsRead(final long count) {
    stats.readRecord.addAndGet(count);
  }

  @Override
  public long getModificationCount() {
    return modificationCount.get();
  }

  /**
   * Moves {@link #getModificationCount()}. Called at every write boundary: a record created, updated or deleted, a
   * write transaction committed, a replicated or recovered transaction applied to the files, and a command (which
   * may be DDL or a bulk operation that bypasses the record paths). Over-counting only costs a memoized result;
   * under-counting serves a stale one, so a NEW write path that bypasses all of these must call this too.
   */
  public void markModified() {
    modificationCount.incrementAndGet();
  }

  /**
   * A number that moves whenever this instance is used - a query, a command, a transaction ended, a record read or written, a
   * scan, a count, a write of any kind - and only then: two equal samples mean nothing used the database in between. What a
   * server samples to tell an idle database from a used one (issue #11068), read without allocating or taking a lock.
   */
  public long getActivityCount() {
    return stats.total() + modificationCount.get();
  }

  /**
   * Whether any thread, not only the calling one, has a transaction open on this database (issue #11068): what a server asks
   * before closing a database nobody is using. The asynchronous workers' batch transactions do not count, since a close drains
   * and commits them; ask {@link #isAsyncProcessing()} for the work they still have queued.
   */
  public boolean hasActiveTransactionOnAnyThread() {
    final DatabaseAsyncExecutorImpl executor = async;
    return DatabaseContext.INSTANCE.hasActiveTransaction(databasePath, executor != null ? executor::isOneOfMyWorkers : null);
  }

  @Override
  public Map<String, Object> getStats() {
    final Map<String, Object> map = stats.toMap();
    map.put("indexCompactions", indexCompactions.get());
    map.put("recountPublishesRefused", recountPublishesRefused.get());
    map.put("lightEdgeCensusFallbacks", lightEdgeCensusFallbacks.get());
    return map;
  }

  /**
   * Counts a lightweight-edge census that could not count the edge list of {@code owner} in {@code direction}: from then
   * on every lightweight edge of that list resolves its occurrence by walking the list itself, the per-vertex quadratic
   * cost the census exists to remove (#10100). Every failure is counted ({@code lightEdgeCensusFallbacks} in
   * {@link #getStats()}); what is bounded is how many are worth a WARNING.
   *
   * @return true when this is the first failure reported for this list and the database is still within its budget of
   *         distinct lists, so the caller logs it at WARNING; false for a repeat or past the budget, which are not worth
   *         a line each (a query meets the same list once per vertex) and are counted all the same
   */
  public boolean countLightEdgeCensusFallback(final RID owner, final Vertex.DIRECTION direction) {
    lightEdgeCensusFallbacks.incrementAndGet();
    // PAST THE BUDGET NOTHING IS BUILT: A DATABASE WHOSE LISTS KEEP FAILING PAYS A COUNTER INCREMENT AND A SIZE READ. UNDER IT
    // THE CHECK AND THE ADD ARE ONE STEP, SO THE BUDGET IS EXACT UNDER CONCURRENCY; A FAILURE IS RARE, SO THE MONITOR IS NOT HOT
    if (lightEdgeCensusReported.size() >= MAX_REPORTED_CENSUS_FAILURES)
      return false;
    synchronized (lightEdgeCensusReported) {
      return lightEdgeCensusReported.size() < MAX_REPORTED_CENSUS_FAILURES && lightEdgeCensusReported.add(owner + "|" + direction);
    }
  }

  @Override
  public String getDatabasePath() {
    return databasePath;
  }

  @Override
  public long getSize() {
    return executeInReadLock(() -> {
      checkDatabaseIsOpen();
      try {
        return FileUtils.getDirectorySize(Path.of(databasePath));
      } catch (final IOException e) {
        throw new DatabaseOperationException("Error calculating database size", e);
      }
    });
  }

  @Override
  public String getCurrentUserName() {
    final DatabaseContext.DatabaseContextTL dbContext = DatabaseContext.INSTANCE.getContextIfExists(databasePath);
    if (dbContext == null)
      return null;
    final SecurityDatabaseUser user = dbContext.getCurrentUser();
    return user != null ? user.getName() : null;
  }

  @Override
  public int getNestedTransactions() {
    final DatabaseContext.DatabaseContextTL dbContext = DatabaseContext.INSTANCE.getContextIfExists(databasePath);
    if (dbContext != null)
      return dbContext.transactions.size();
    return 0;
  }

  public TransactionContext getTransactionIfExists() {
    return transactionOf(DatabaseContext.INSTANCE.getContextIfExists(databasePath));
  }

  /**
   * {@link #getTransactionIfExists()} for a caller that holds this thread's context of the database already: the record read
   * resolves it once for both the open check and the transaction (it was two thread-local look-ups per record read).
   */
  private TransactionContext transactionOf(final DatabaseContext.DatabaseContextTL dbContext) {
    if (dbContext != null) {
      final TransactionContext tx = dbContext.getLastTransaction();
      if (tx != null) {
        final DatabaseInternal txDb = tx.getDatabase();
        if (txDb == null) {
          tx.rollback();
          throw new InvalidDatabaseInstanceException("Invalid transactional context (db is null)");
        }
        if (txDb.getEmbedded() != this) {
          try {
            DatabaseContext.INSTANCE.init(this);
          } catch (final Exception e) {
            // IGNORE IT
          }
          throw new InvalidDatabaseInstanceException("Invalid transactional context (different db)");
        }
        return tx;
      }
    }

    return null;
  }

  @Override
  public void begin() {
    begin(transactionIsolationLevel);
  }

  @Override
  public void begin(final TRANSACTION_ISOLATION_LEVEL isolationLevel) {
    executeInReadLock(() -> {
      checkDatabaseIsOpen();
      // A CLOSE FOR REOPEN HAS STARTED (AN IDLE CLOSE, issue #11068; AN HA REINSTALL): THE INSTANCE IS STILL OPEN WHILE IT DRAINS
      // ITS ASYNCHRONOUS WORK, BUT ITS TEARDOWN WOULD ROLL BACK A TRANSACTION BEGUN NOW. REFUSED AS RETRYABLE: THE RETRY FINDS THE
      // DATABASE REOPENED. NOT TO THE ASYNCHRONOUS WORKERS, WHOSE BATCHES ARE WHAT THE DRAIN WAITS FOR
      if (closedForReopen) {
        final DatabaseAsyncExecutorImpl executor = async;
        if (executor == null || !executor.isCurrentThreadOneOfMyWorkers())
          throw new DatabaseIsReopeningException(name);
      }

      // FORCE THE RESET OF TL
      final DatabaseContext.DatabaseContextTL current = DatabaseContext.INSTANCE.getContext(databasePath);
      TransactionContext tx = current.getLastTransaction();
      // NOT ONE WHOSE TRANSACTION IS STILL CONCLUDING EITHER (#10687): ITS COMMIT COUNT IS ABOUT TO BE READ BY THE CALLER OF THE
      // COMMIT THAT ENDED IT, SEE TransactionContext.isRunningAfterCompletionCallbacks()
      // NULL WHEN DatabaseContext.init() ROLLED BACK THE TRANSACTIONS OF A CONTEXT THIS THREAD ALREADY HAD AND COULD NOT BUILD THE
      // ONE THAT REPLACES THEM (#12817): THE CONTEXT STAYS, IT CARRIES THE CURRENT USER, AND GETS ITS TRANSACTION HERE
      if (tx == null || tx.isActive() || tx.isRunningAfterCompletionCallbacks()) {
        // CREATE A NESTED TX
        tx = new TransactionContext(getWrappedDatabaseInstance());
        current.pushTransaction(tx);
      }

      tx.begin(isolationLevel);

      return null;
    });
  }

  public void incrementStatsWriteTx() {
    stats.writeTx.incrementAndGet();
    markModified();
  }

  public void incrementStatsReadTx() {
    stats.readTx.incrementAndGet();
  }

  public void incrementStatsTxRollbacks() {
    stats.txRollbacks.incrementAndGet();
  }

  LinkedCommit.State getLinkedCommitState() {
    return linkedCommitState;
  }

  @Override
  public void commit() {
    final TransactionContext tx = getTransactionIfExists();
    if (tx != null && tx.getLinkedChanges() != null)
      // EDGES BETWEEN THIS DATABASE AND A LINKED ONE (#15819): ONE COMMIT WRITES BOTH
      commitOverLinkedDatabases(tx);
    else
      commitTransaction(null);
  }

  private void commitOverLinkedDatabases(final TransactionContext tx) {
    final DatabaseContext.DatabaseContextTL context = DatabaseContext.INSTANCE.getContext(getDatabasePath());
    final List<Runnable> owed = new ArrayList<>(0);
    try {
      LinkedCommit.underLocks(this, tx, () -> commitTransaction(owed));
    } finally {
      // READ BEFORE THE CALLBACKS RUN, WITH THE ENDED TRANSACTION STILL ON TOP: THEIRS BEGIN ON THIS VERY CONTEXT
      final boolean ended = tx.getStatus() != TransactionContext.STATUS.BEGUN;
      try {
        LinkedCommit.runOwed(this, owed);
      } finally {
        if (ended && context.getLastTransaction() == tx)
          context.popIfNotLastTransaction();
      }
    }
  }

  /** @param owed gets the callbacks of a commit over linked databases, which its caller runs before it pops the transaction. Null for any other */
  private void commitTransaction(final List<Runnable> owed) {
    executeInReadLock(() -> {
      checkTransactionToEnd();

      final DatabaseContext.DatabaseContextTL current =
          DatabaseContext.INSTANCE.getContext(LocalDatabase.this.getDatabasePath());
      final TransactionContext committing = current.getLastTransaction();
      // before the commit runs its after-commit callbacks, which can begin and end this context again (issue #15389)
      current.handStatementsToOuterTransaction();
      try {
        schema.saveConfigurationBeforeCommit();
        final Binary result = owed != null ? LinkedCommit.commit(this, committing, owed) : committing.commit();
        if (result != null) {
          stats.writeTx.incrementAndGet();
          markModified();
        } else
          stats.readTx.incrementAndGet();
      } catch (final LinkedCommitIncompleteException e) {
        // COMMITTED HERE, WHATEVER A LINKED DATABASE MISSES
        stats.writeTx.incrementAndGet();
        markModified();
        throw e;
      } finally {
        // A COMMIT REFUSED BEFORE IT STARTED (ROLLBACK-ONLY AFTER A STATEMENT THAT COULD NOT BE TAKEN BACK, A TERMINATED QUERY, A NODE
        // THAT CANNOT TAKE WRITES) LEAVES THE TRANSACTION BEGUN, FOR THE CALLER TO ROLL BACK (TransactionContext.commit1stPhase). A
        // NESTED ONE POPPED HERE WAS DROPPED LIVE: NEVER ROLLED BACK, ITS EXPLICIT LOCKS AND COMPLETION CALLBACKS NEVER RELEASED, AND
        // THE ROLLBACK() THE EXCEPTION ASKS FOR ROLLED BACK THE ENCLOSING TRANSACTION INSTEAD
        if (owed == null && committing.getStatus() != TransactionContext.STATUS.BEGUN)
          current.popIfNotLastTransaction();
        // AFTER THE POP, AND FOR A FAILED COMMIT TOO: THE DDL IT RAN STANDS EITHER WAY (#8635). A COMMIT CANCELLED IN ITS 2ND PHASE
        // CARRIES THE INTERRUPT FLAG OUT (#10416): THE SAVE CLEARS IT FOR ITSELF AND HANDS IT BACK (#13431)
        schema.saveConfigurationAtTransactionEnd();
      }

      return null;
    });
  }

  @Override
  public void rollback() {
    stats.txRollbacks.incrementAndGet();
    rollbackUncounted();
  }

  /**
   * {@link #rollback()} without counting a rollback in the database statistics: for an engine-internal read-only transaction (the
   * shared build of a COLUMNAR hierarchy view) whose end is no rollback of any user's work.
   */
  public void rollbackUncounted() {
    executeInReadLock(() -> {
      try {
        checkTransactionToEnd();

        final DatabaseContext.DatabaseContextTL current =
            DatabaseContext.INSTANCE.getContext(LocalDatabase.this.getDatabasePath());
        current.popIfNotLastTransaction().rollback();

      } catch (final TransactionException e) {
        // ALREADY ROLLED BACK
      }

      schema.saveConfigurationAtTransactionEnd();
      return null;
    });
  }

  @Override
  public void rollbackAllNested() {
    if (!isTransactionActive())
      return;

    stats.txRollbacks.incrementAndGet();

    executeInReadLock(() -> {
      final DatabaseContext.DatabaseContextTL current =
          DatabaseContext.INSTANCE.getContext(LocalDatabase.this.getDatabasePath());

      TransactionContext tx;
      while ((tx = current.popIfNotLastTransaction()) != null) {
        try {
          if (tx.isActive())
            tx.rollback();
          else
            break;

        } catch (final InvalidDatabaseInstanceException e) {
          current.popIfNotLastTransaction().rollback();
        } catch (final TransactionException e) {
          // ALREADY ROLLED BACK
        }
      }

      schema.saveConfigurationAtTransactionEnd();
      return null;
    });
  }

  @Override
  public long countBucket(final String bucketName) {
    stats.countBucket.incrementAndGet();
    return (Long) executeInReadLock((Callable<Object>) () -> {
      // Under the read lock (issue #14391): a close flips the flag and empties the schema under the write lock, so a closed
      // database is refused as closed instead of answering that the bucket was not found
      if (!open)
        throw closedException();
      return countVisible(schema.getBucketByName(bucketName));
    });
  }

  /**
   * The records of {@code bucket} the bound user may read: the bucket's own counter unless a read rule can hide some of them, in
   * which case they are counted through the read path, the same one every other read of the bucket takes. An edge bucket is counted
   * that way too for a user with any read rule, because an edge is readable only when both its endpoints are.
   */
  private long countVisible(final Bucket bucket) {
    if (security != null) {
      final SecurityDatabaseUser user = getBoundUserIfOpen();
      if (user != null && user.hasRecordReadPolicies()) {
        final TypeAccessPolicy policy = user.getAccessPolicy(bucket.getFileId());
        if ((policy != null && policy.hasRecordReadRules()) || schema.getTypeByBucketId(bucket.getFileId()) instanceof EdgeType) {
          long counted = 0L;
          final Iterator<Record> iterator = bucket.iterator();
          while (iterator.hasNext()) {
            iterator.next();
            ++counted;
          }
          return counted;
        }
      }
    }
    return bucket.count();
  }

  @Override
  public long countType(final String typeName, final boolean polymorphic) {
    stats.countType.incrementAndGet();

    final Object counted = executeInReadLock((Callable<Object>) () -> {
      // Under the read lock (issue #14391): a close flips the flag and empties the schema under the write lock, so a closed
      // database is refused as closed instead of answering that the type was not found
      if (!open)
        throw closedException();
      final DocumentType type = schema.getType(typeName);

      // TimeSeries types store data in their own engine, not in regular buckets
      if (type instanceof LocalTimeSeriesType tsType) {
        // Counting samples never loads a record through a bucket, so apply the equivalent per-type read check here. It is
        // made by the type, on the name it is registered under: typeName can be one of its aliases.
        return tsType.requireEngine(SecurityDatabaseUser.ACCESS.READ_RECORD);
      }

      long total = 0;
      for (final Bucket b : type.getBuckets(polymorphic))
        total += countVisible(b);

      return total;
    });

    if (counted instanceof TimeSeriesEngine engine) {
      // Counted OUTSIDE the database read lock (issue #9716): the count waits on each shard's compaction read lock,
      // and a compaction holding that lock's write side commits, which takes the database read lock. Waiting for the
      // compaction lock while holding the database lock would let a close() queued for the write lock in between
      // park all three. The query paths that read a TimeSeries type take the compaction lock without it, too. A close()
      // that lands after this check still races the count, as it races those paths: it fails with the exception below.
      checkDatabaseIsOpen();
      try {
        return engine.countSamples();
      } catch (final IOException e) {
        throw new DatabaseOperationException("Error counting TimeSeries samples for type '" + typeName + "'", e);
      }
    }
    return (Long) counted;
  }

  @Override
  public void scanType(final String typeName, final boolean polymorphic, final DocumentCallback callback) {
    scanType(typeName, polymorphic, callback, null);
  }

  @Override
  public void scanType(final String typeName, final boolean polymorphic, final DocumentCallback callback,
      final ErrorRecordCallback errorRecordCallback) {
    stats.scanType.incrementAndGet();

    executeInReadLock(() -> {
      boolean success = false;
      final boolean implicitTransaction = checkTransactionIsActive(autoTransaction);
      try {
        final DocumentType type = schema.getType(typeName);

        final AtomicBoolean continueScan = new AtomicBoolean(true);
        final DatabaseContext.DatabaseContextTL context = checkDatabaseIsOpenAndGetContext(false, null);

        for (final Bucket b : type.getBuckets(polymorphic)) {
          // A record is of the type that owns its bucket, not of the type the scan was asked for (#11066): the
          // delete events and every getType() read are dispatched off it. Resolved once per bucket, not per record.
          final DocumentType bucketType = polymorphic ? schema.getTypeByBucketId(b.getFileId()) : type;
          final DocumentType recordType = bucketType != null ? bucketType : type;
          b.scan(new RawRecordCallback() {
            @Override
            public boolean onRecord(final RID rid, final Binary view) {
              return onRecord(rid, view, false);
            }

            @Override
            public boolean onRecord(final RID rid, final Binary view, final boolean fromOwnImage) {
              return onRecord(rid, view, fromOwnImage, -1);
            }

            @Override
            public boolean onRecord(final RID rid, final Binary view, final boolean fromOwnImage, final long readInTransaction) {
              final Record written = writtenByTransaction(context, rid);
              final Record record = written != null ? written : newScanned(recordType, rid, view, fromOwnImage, readInTransaction);
              // A RECORD THE USER MAY NOT READ DOES NOT EXIST FOR THE SCAN: THE SAME RULE THE ITERATORS APPLY (applyReadPolicy)
              final Record visible = security == null ? record : applyReadPolicy(record, record);
              if (visible == null)
                return true;
              continueScan.set(callback.onRecord((Document) visible));
              return continueScan.get();
            }
          }, errorRecordCallback);

          if (!continueScan.get())
            break;
        }

        success = true;

      } finally {
        if (implicitTransaction)
          if (success)
            wrappedDatabaseInstance.commit();
          else
            wrappedDatabaseInstance.rollback();
      }
      return null;
    });
  }

  @Override
  public void scanBucket(final String bucketName, final RecordCallback callback) {
    scanBucket(bucketName, callback, null);
  }

  @Override
  public void scanBucket(final String bucketName, final RecordCallback callback,
      final ErrorRecordCallback errorRecordCallback) {
    stats.scanBucket.incrementAndGet();

    executeInReadLock(() -> {

      final DatabaseContext.DatabaseContextTL context = checkDatabaseIsOpenAndGetContext(false, null);

      // NULL FOR A BUCKET NO TYPE OWNS ANY MORE, WHOSE RECORDS ARE STILL THERE TO READ (ISSUE #11335)
      final Bucket bucket = schema.getBucketByName(bucketName);
      final DocumentType type = schema.getTypeByBucketId(bucket.getFileId());
      bucket.scan(new RawRecordCallback() {
        @Override
        public boolean onRecord(final RID rid, final Binary view) {
          return onRecord(rid, view, false);
        }

        @Override
        public boolean onRecord(final RID rid, final Binary view, final boolean fromOwnImage) {
          return onRecord(rid, view, fromOwnImage, -1);
        }

        @Override
        public boolean onRecord(final RID rid, final Binary view, final boolean fromOwnImage, final long readInTransaction) {
          final Record written = writtenByTransaction(context, rid);
          final Record record = written != null ? written : newScanned(type, rid, view, fromOwnImage, readInTransaction);
          final Record visible = security == null ? record : applyReadPolicy(record, record);
          return visible == null || callback.onRecord(visible);
        }
      }, errorRecordCallback);
      return null;
    });
  }

  @Override
  public Iterator<Record> iterateType(final String typeName, final boolean polymorphic) {
    stats.iterateType.incrementAndGet();

    return executeInReadLock(() -> {
      checkDatabaseIsOpen();
      var type = schema.getType(typeName);
      var iter = new MultiIterator<Record>();

      // THE resultSetLimit IS A ROW CAP OF THE QUERY ENGINES, NOT A SCAN CAP (ISSUE #12888): ONLY THE readTimeout APPLIES HERE
      iter.setTimeout(getReadTimeout(), true);

      for (final Bucket b : type.getBuckets(polymorphic))
        iter.addIterator(b.iterator());
      return iter;
    });
  }

  @Override
  public Iterator<Record> iterateBucket(final String bucketName) {
    stats.iterateBucket.incrementAndGet();

    return executeInReadLock(() -> {
      checkDatabaseIsOpen();
      try {
        final Bucket bucket = schema.getBucketByName(bucketName);
        // THE readTimeout BOUNDS A BUCKET SCAN AS IT BOUNDS A TYPE SCAN: THE resultSetLimit IS NOT A SCAN CAP (ISSUE #12888)
        final long readTimeout = getReadTimeout();
        if (readTimeout < 0)
          return bucket.iterator();
        final MultiIterator<Record> iter = new MultiIterator<>();
        iter.setTimeout(readTimeout, true);
        iter.addIterator(bucket.iterator());
        return iter;
      } catch (final Exception e) {
        throw new DatabaseOperationException("Error on executing scan of bucket '" + bucketName + "'", e);
      }
    });
  }

  public void checkPermissionsOnDatabase(final SecurityDatabaseUser.DATABASE_ACCESS access) {
    // Issue #8270: a schema or settings change that only rewrites the configuration - ALTER PROPERTY, ALTER TYPE,
    // ALTER DATABASE - reaches neither a commit nor recordFileChanges(), and this is the one check every one of them
    // makes first. Checked before the security early-returns below, which skip it for an unsecured database.
    // UPDATE_SECURITY is exempt on purpose: it is a PRIVILEGE check, not a write marker. It guards operations that
    // need not write at all - BACKUP DATABASE, LOAD CSV, running a polyglot script - and whatever one of them does
    // write (IMPORT DATABASE, JS function and trigger definitions, a script's own transaction) reaches a commit,
    // recordFileChanges() or an UPDATE_SCHEMA check as well, each of which is refused.
    // BACKUP_DATABASE is exempt for the same reason: a backup writes nothing to the database.
    if (access != SecurityDatabaseUser.DATABASE_ACCESS.UPDATE_SECURITY
        && access != SecurityDatabaseUser.DATABASE_ACCESS.BACKUP_DATABASE)
      checkWritesAccepted();

    if (security == null)
      return;

    final SecurityDatabaseUser user = getBoundUserIfOpen();
    if (user == null)
      return;

    if (user.requestAccessOnDatabase(access))
      return;

    throw new SecurityException("User '" + user.getName() + "' is not allowed to " + access.fullName);
  }

  @Override
  public void checkPermissionsOnFile(final int fileId, final SecurityDatabaseUser.ACCESS access) {
    if (security == null)
      return;

    final SecurityDatabaseUser user = getBoundUserIfOpen();
    if (user == null)
      return;

    if (RID.linkOf(fileId) != 0) {
      // THE BUCKET OF A LINKED DATABASE (issue #15819): THE GRANT IS THE ONE THE USER HAS THERE
      DatabaseLinks.checkPermissionsOnBucket(this, fileId, access);
      return;
    }

    if (access != SecurityDatabaseUser.ACCESS.READ_RECORD) {
      final DocumentType written = schema.getTypeByBucketId(fileId);
      if (written != null)
        LinkedCommit.checkNotPendingType(this, written.getName());
    }

    if (user.requestAccessOnFile(fileId, access))
      return;

    String resource = "file '" + schema.getFileById(fileId).getName() + "'";
    final DocumentType type = schema.getTypeByBucketId(fileId);
    if (type != null)
      resource = "type '" + type + "'";

    throw new SecurityException("User '" + user.getName() + "' is not allowed to " + access.fullName + " on " + resource);
  }

  @Override
  public void checkPermissionsOnType(final String typeName, final SecurityDatabaseUser.ACCESS access) {
    if (security == null)
      return;

    final SecurityDatabaseUser user = getBoundUserIfOpen();
    if (user == null)
      return;

    if (user.requestAccessOnType(typeName, access))
      return;

    throw new SecurityException("User '" + user.getName() + "' is not allowed to " + access.fullName + " on type '" + typeName + "'");
  }

  /**
   * The user bound to the calling thread for this database, or {@code null} when none is bound: the permission checks then let the
   * call through as the engine's own work (embedded use). That reading holds only while this instance is open. A close removes the
   * context of EVERY thread ({@code DatabaseContext.removeAllContexts}), the user a server request bound included, and it clears the
   * open flag before it does: a thread that finds no user on a closed instance is refused with the exception any other operation on
   * a closed database gets, the retryable one when it was closed to be reopened.
   */
  SecurityDatabaseUser getBoundUserIfOpen() {
    final DatabaseContext.DatabaseContextTL dbContext = DatabaseContext.INSTANCE.getContextIfExists(databasePath);
    final SecurityDatabaseUser user = dbContext != null ? dbContext.getCurrentUser() : null;
    if (user == null && !open)
      throw closedException();
    return user;
  }

  @Override
  public long getResultSetLimit() {
    if (security == null)
      return -1L;

    final DatabaseContext.DatabaseContextTL dbContext = DatabaseContext.INSTANCE.getContextIfExists(databasePath);
    if (dbContext == null)
      return -1L;
    final SecurityDatabaseUser user = dbContext.getCurrentUser();
    if (user == null)
      return -1L;

    return user.getResultSetLimit();
  }

  @Override
  public long getReadTimeout() {
    if (security == null)
      return -1L;

    final DatabaseContext.DatabaseContextTL dbContext = DatabaseContext.INSTANCE.getContextIfExists(databasePath);
    if (dbContext == null)
      return -1L;
    final SecurityDatabaseUser user = dbContext.getCurrentUser();
    if (user == null)
      return -1L;

    return user.getReadTimeout();
  }

  @Override
  public boolean existsRecord(final RID rid) {
    stats.existsRecord.incrementAndGet();

    if (rid == null)
      throw new IllegalArgumentException("Record is null");

    if (rid.getBucketId() > RID.MAX_LINK_BUCKET)
      // A RECORD OF A LINKED DATABASE (#15819): AN UNAVAILABLE OR REFUSED DATABASE IS AN ERROR, NOT A MISSING RECORD
      try {
        return DatabaseLinks.lookup(wrappedDatabaseInstance, rid) != null;
      } catch (final RecordNotFoundException e) {
        return false;
      }

    return (boolean) executeInReadLock((Callable<Object>) () -> {
      checkDatabaseIsOpen();

      // CHECK IN TX CACHE FIRST
      final TransactionContext tx = getTransaction();
      Record record = tx.getRecordFromCache(rid);
      boolean exists = record != null;
      if (!exists) {
        // A dangling RID can reference a bucket that no longer exists: the record simply does not exist. See issue #4501.
        final LocalBucket bucket = schema.getBucketById(rid.getBucketId(), false);
        exists = bucket != null && bucket.existsRecord(rid);
      }
      // a record the user may not read does not exist for them: answered by the read path, which applies the rules
      if (exists && SecurityHelper.hasFineGrainedReadRules(this)) {
        try {
          lookupByRID(rid, false);
        } catch (final RecordNotFoundException e) {
          return false;
        }
      }
      return exists;
    });
  }

  // An update reaches the pages a scan reads only at the commit, so a record the running transaction has written is answered
  // from the transaction (#16031). Asked per record: a callback may commit and begin another transaction.
  private static Record writtenByTransaction(final DatabaseContext.DatabaseContextTL context, final RID rid) {
    final TransactionContext tx = context.getLastTransaction();
    return tx != null ? tx.getWrittenRecord(rid) : null;
  }

  private Record newScanned(final DocumentType type, final RID rid, final Binary view, final boolean fromOwnImage,
      final long readInTransaction) {
    final Record record = recordFactory.newImmutableRecord(wrappedDatabaseInstance, type, rid, view, null);
    markScanned(record, fromOwnImage, readInTransaction);
    return record;
  }

  /**
   * Marks a record {@code scanType} or {@code scanBucket} built as {@code BucketIterator} and {@code lookupByRID} mark theirs:
   * as read in the transaction that read its page (#12575), so a delete or a property write that meets a concurrent commit in
   * between raises the retryable conflict of #8984 and #8610 and not a {@code RecordNotFoundException} or a lost update; and,
   * for a vertex built from the transaction's own image of its page, as carrying the heads of that image (#12320).
   *
   * @param readInTransaction begin sequence of the transaction that read the page, -1 when unknown (the marker stays unset)
   */
  private static void markScanned(final Record record, final boolean fromOwnImage, final long readInTransaction) {
    if (record instanceof ImmutableDocument document) {
      if (readInTransaction > -1)
        document.setReadInTransaction(readInTransaction);
      if (fromOwnImage && document instanceof ImmutableVertex vertex)
        vertex.markReadFromOwnImage();
    }
  }

  @Override
  public Record lookupByRID(final RID rid, final boolean loadContent) {
    stats.readRecord.incrementAndGet();

    if (rid == null)
      throw new IllegalArgumentException("Record id is null");

    // A RECORD OF A LINKED DATABASE (#15819): RESOLVED OUTSIDE THIS DATABASE'S LOCK, AS IT TAKES THE TARGET'S ONE
    if (rid.getBucketId() > RID.MAX_LINK_BUCKET)
      return DatabaseLinks.lookup(wrappedDatabaseInstance, rid);

    return (Record) executeInReadLock((Callable<Object>) () -> {
      // CHECK IN TX CACHE FIRST. THE THREAD'S CONTEXT IS RESOLVED ONCE FOR THE OPEN CHECK AND THE TRANSACTION: A GRAPH WALK READS
      // A RECORD PER ADJACENCY ENTRY, AND THE SECOND THREAD-LOCAL LOOK-UP WAS A VISIBLE SHARE OF IT
      final DatabaseContext.DatabaseContextTL dbContext = checkDatabaseIsOpenAndGetContext(false, null);
      final TransactionContext tx = transactionOf(dbContext);
      if (tx == null)
        throw new TransactionException("Transaction not started on current thread");
      Record record = tx.getRecordFromCache(rid);
      if (record != null) {
        final Record readable = judgeCachedRecord(record);
        if (readable == null)
          throw RecordNotFoundException.hiddenByReadRule(rid);
        return readable;
      }

      final DocumentType type = schema.getTypeByBucketId(rid.getBucketId());

      // A USER WITH A READ RULE NEVER GETS A LAZY STUB: THE RULE NEEDS THE CONTENT, SO IT IS EVALUATED HERE AND A HIDDEN RECORD
      // FAILS AT ONCE INSTEAD OF ON THE FIRST PROPERTY ACCESS
      final SecurityDatabaseUser boundUser = security != null ? dbContext.getCurrentUser() : null;
      final boolean readPolicyActive = boundUser != null && !dbContext.isReadPolicyBypassed() && boundUser.hasRecordReadPolicies();

      // loadContent || tx.isRepeatableRead(): FORCE LOAD OF CONTENT TO GUARANTEE THE LOADING OF MULTI-PAGE RECORD INTO THE TX CONTEXT
      final boolean loadRecordContent = loadContent || readPolicyActive || tx.isRepeatableRead();

      if (loadRecordContent || type == null) {
        // A dangling index entry can reference an RID whose bucket no longer exists (e.g. the record/bucket
        // was removed but the index entry survived). Treat it as a missing record so callers that already
        // handle RecordNotFoundException (like index scans) can skip it, instead of aborting with a
        // SchemaException ("Bucket with id 'NNN' was not found"). See issue #4501.
        final LocalBucket bucket = schema.getBucketById(rid.getBucketId(), false);
        if (bucket == null)
          throw new RecordNotFoundException("Record " + rid + " not found", rid);
        final long ownImageReads = tx.getOwnImageReads();
        final Binary buffer = bucket.getRecord(rid);
        record = recordFactory.newImmutableRecord(wrappedDatabaseInstance, type, rid, buffer.copyOfContent(), null);
        // #8610: recorded before the read events run, which may hand back another record
        if (record instanceof ImmutableDocument document)
          document.setReadInTransaction(tx.getBeginSequence());
        // #12320: a vertex read from the transaction's own image of its page carries the heads of that image
        if (record instanceof ImmutableVertex vertex && tx.getOwnImageReads() != ownImageReads)
          vertex.markReadFromOwnImage();
        record = invokeAfterReadEvents(record);
        if (record == null)
          throw readPolicyActive ?
              RecordNotFoundException.hiddenByReadRule(rid) :
              new RecordNotFoundException("Record " + rid + " not found", rid);
        return record;
      }

      record = recordFactory.newImmutableRecord(wrappedDatabaseInstance, type, rid, type.getType());
      if (record instanceof ImmutableDocument document)
        document.setReadInTransaction(tx.getBeginSequence());

      return record;
    });
  }

  /**
   * The index {@link #lookupByKey} reads for these properties of the type, or an {@link IllegalArgumentException} when no index can
   * answer an exact key lookup on them. Reads the schema only: for a caller that looks the key up later, on another thread.
   */
  public static TypeIndex requireKeyIndex(final DocumentType type, final String[] keyNames) {
    final TypeIndex idx = type.getPolymorphicIndexByProperties(keyNames);
    if (idx == null)
      throw new IllegalArgumentException(
          "No index has been created on type '" + type.getName() + "' properties " + Arrays.toString(keyNames));
    // An index a concurrent DDL has taken away, or is still populating, is no index yet (#9331): isBuiltForQueries() is
    // false for both and getType() of the former is null, which a bare dereference would turn into a NullPointerException
    // the transaction of this thread is not asked: the lookup can be another thread's
    final Schema.INDEX_TYPE indexType = idx.isBuiltForQueries() ? idx.getType() : null;
    if (indexType == null && !idx.isDropped() && !idx.isComplete())
      // there is no scan to fall back on here: an index missing a bucket's sub-index would answer short (#11303)
      throw new IllegalArgumentException(
          "Index '" + idx.getName() + "' on type '" + type.getName() + "' has no bucket index for buckets " + idx.getBucketsWithoutIndex()
              + " and cannot answer a lookup. Run `REBUILD INDEX `" + idx.getName() + "`` to repair it");
    if (indexType == null)
      throw new IllegalArgumentException(
          "No index has been created on type '" + type.getName() + "' properties " + Arrays.toString(keyNames));
    if (!indexType.isExactKeyLookup())
      // A FULL_TEXT (or vector, geospatial) index does not answer "value equals key": handing its answer back as one
      // attached edges to every vertex sharing a token with the key, and to none when the key has no token (#8439)
      throw new IllegalArgumentException(
          "No key index has been created on type '" + type.getName() + "' properties " + Arrays.toString(keyNames) + ": index '"
              + idx.getName() + "' is " + indexType + " and cannot look up a record by exact key");

    return idx;
  }

  @Override
  public IndexCursor lookupByKey(final String type, final String keyName, final Object keyValue) {
    return lookupByKey(type, new String[] { keyName }, new Object[] { keyValue });
  }

  @Override
  public IndexCursor lookupByKey(final String type, final String[] keyNames, final Object[] keyValues) {
    stats.readRecord.incrementAndGet();

    return (IndexCursor) executeInReadLock((Callable<Object>) () -> {

      checkDatabaseIsOpen();
      final DocumentType t = schema.getType(type);

      final TypeIndex idx = requireKeyIndex(t, keyNames);
      // nor is there a scan when the index misses what this transaction wrote (#14689)
      idx.requireVisibleToTransaction();

      // the entries and their records are read against one committed state: a commit that deletes and re-creates the key
      // cannot make it vanish, appear twice or name a record that is gone by the time the caller loads it (#9397). And the
      // index is read whole or not at all: a lookup a concurrent DROP INDEX left short raises instead of answering "no such
      // key" (#9811)
      return ConsistentKeyLookup.getForQuery(this, idx, keyValues);
    });
  }

  @Override
  public void registerCallback(final CALLBACK_EVENT event, final Callable<Void> callback) {
    // COPY-ON-WRITE: SCHEMA_AFTER_FILE_CHANGES FIRES ON EVERY DDL (#7457), SO A CALLBACK REGISTERED OR REMOVED FROM
    // ANOTHER THREAD MUST NOT RACE THE ITERATION IN executeCallbacks
    final List<Callable<Void>> callbacks = this.callbacks.computeIfAbsent(event, k -> new CopyOnWriteArrayList<>());
    callbacks.add(callback);
  }

  @Override
  public void unregisterCallback(final CALLBACK_EVENT event, final Callable<Void> callback) {
    this.callbacks.computeIfPresent(event, (k, callbacks) -> {
      callbacks.remove(callback);
      return callbacks.isEmpty() ? null : callbacks;
    });
  }

  @Override
  public GraphEngine getGraphEngine() {
    return graphEngine;
  }

  @Override
  public TransactionManager getTransactionManager() {
    return transactionManager;
  }

  @Override
  public ColumnarIndexManager getColumnarIndexManager() {
    return columnarIndexManager;
  }

  /**
   * The ledger the vector indexes of this database charge their buffered payloads to (issue #12379). Answered
   * whatever the state of the database: an index gives its share back while the database is closing.
   */
  public VectorDeltaPayloadLedger getVectorDeltaPayloadLedger() {
    return vectorDeltaPayloadLedger;
  }

  /**
   * The ledger the graph builds of this database's vector indexes charge their caches to while they run (issue #12544).
   * Answered whatever the state of the database: a build gives its charge back when it ends, even while the database closes.
   */
  public VectorGraphBuildCacheLedger getVectorGraphBuildCacheLedger() {
    return vectorGraphBuildCacheLedger;
  }

  /**
   * Highest transaction id persisted in this database. Used by the HA bootstrap path
   * (issue #4147) as the recency signal when peers compare their local database state at
   * first cluster formation. Returns -1 if no transaction has ever been committed.
   */
  public long getLastTransactionId() {
    return transactionManager == null ? -1L : transactionManager.getLastTransactionId();
  }

  @Override
  public boolean isReadYourWrites() {
    return readYourWrites;
  }

  @Override
  public Database setReadYourWrites(final boolean readYourWrites) {
    this.readYourWrites = readYourWrites;
    return this;
  }

  @Override
  public TRANSACTION_ISOLATION_LEVEL getTransactionIsolationLevel() {
    return transactionIsolationLevel;
  }

  @Override
  public Database setTransactionIsolationLevel(final TRANSACTION_ISOLATION_LEVEL level) {
    transactionIsolationLevel = level;
    return this;
  }

  @Override
  public LocalDatabase setUseWAL(final boolean useWAL) {
    this.useWALSetting = useWAL;
    return this;
  }

  /**
   * @return the database-wide WAL setting, or {@code null} when never set and the configuration applies
   */
  public Boolean getUseWALSetting() {
    return useWALSetting;
  }

  @Override
  public LocalDatabase setWALFlush(final WALFile.FlushType flush) {
    this.walFlushSetting = flush;
    return this;
  }

  /**
   * @return the database-wide WAL flush strategy, or {@code null} when never set and the configuration applies
   */
  public WALFile.FlushType getWALFlushSetting() {
    return walFlushSetting;
  }

  /**
   * @return whether the calling thread's transactions flush their pages in the background: the thread's own setting
   * when it has one, otherwise the database's
   */
  @Override
  public boolean isAsyncFlush() {
    return getTransaction().isAsyncFlush();
  }

  /** @return the database-wide asynchronous flush setting, ignoring any thread's own. */
  public boolean isAsyncFlushSetting() {
    return asyncFlush;
  }

  @Override
  public LocalDatabase setAsyncFlush(final boolean value) {
    this.asyncFlush = value;
    return this;
  }

  @Override
  public void createRecord(final MutableDocument record) {
    // the same path as the caller that counts: createRecordReportingVeto(), so the two cannot drift (issue #9974)
    createRecordReportingVeto(record, null);
  }

  @Override
  public RecordEvents getEvents() {
    return events;
  }

  @Override
  public void createRecord(final Record record, final String bucketName) {
    createRecordReportingVeto(record, bucketName);
  }

  @Override
  public boolean createRecordNoLock(final Record record, final String bucketName, final boolean discardRecordAfter) {
    markModified();
    if (record.getIdentity() != null)
      throw new IllegalArgumentException("Cannot create record " + record.getIdentity() + " because it is already " +
          "persistent");

    if (mode == ComponentFile.MODE.READ_ONLY)
      throw new DatabaseIsReadOnlyException("Cannot create a new record");
    ReadOnlyScope.checkWrite("create a new record");

    useCurrentTypeOf(record);

    // only the refresh of a materialized view or a continuous aggregate writes its backing type (issue #11020)
    if (record instanceof Document doc)
      schema.checkBackingTypeWrite(doc.getTypeName(), "insert into");
    if (bucketName != null) {
      // and the bucket named explicitly, which can belong to another type than the document's (INSERT INTO BUCKET:...)
      final Bucket target = schema.getBucketByNameIfExists(bucketName);
      if (target != null) {
        schema.checkBackingTypeWrite(target.getFileId(), "insert into");
        // Reject direct writes to internal buckets (e.g. paired external-property buckets). They are infrastructure
        // for the serializer, not user data containers; allowing user DML to write here would corrupt the schema's
        // accounting of which records are real records vs. payload blobs. Checked before the owner, because no type owns
        // an internal bucket and "attach it to the type" is not a remedy for one
        if (target instanceof LocalBucket local && local.getPurpose() != LocalBucket.Purpose.PRIMARY)
          throw new IllegalArgumentException(
              "Bucket '" + bucketName + "' is internal (purpose=" + local.getPurpose() + ") and cannot be written to directly");
        // The grant of the bucket asked for is checked before its owner is looked at (the grant of the type is checked below)
        if (record instanceof Document)
          checkPermissionsOnFile(target.getFileId(), SecurityDatabaseUser.ACCESS.CREATE_RECORD);
        // A record written into a bucket another type owns is read back as that type, so its own type's indexes and
        // listeners would answer for a record that is not theirs (issue #11206). INSERT INTO BUCKET:x already types the
        // record by the bucket's owner; this is the same rule for the API. A bucket no type owns is read back as no type at
        // all: the record would skip its type's indexes (a UNIQUE key taken twice), stay out of every walk of the type and
        // refuse every later update (issue #12959). Records that are not typed documents (edge-list chunks and other
        // engine-internal records) belong to no type by design and are exempt
        if (record instanceof Document doc && doc.getTypeName() != null) {
          final DocumentType owner = schema.getTypeByBucketId(target.getFileId());
          if (owner == null)
            throw new IllegalArgumentException(
                "Cannot create a record of type '" + doc.getTypeName() + "' in bucket '" + bucketName
                    + "', which belongs to no type: attach it first with ALTER TYPE `" + doc.getTypeName() + "` BUCKET +`" + bucketName
                    + "`");
          if (!owner.getName().equals(doc.getTypeName()))
            throw new IllegalArgumentException(
                "Cannot create a record of type '" + doc.getTypeName() + "' in bucket '" + bucketName + "', which belongs to type '"
                    + owner.getName() + "'");
        }
      }
    }

    // THE CREATE GRANT IS CHECKED BEFORE THE RECORD IS EVALUATED, the order a delete follows (issue #9305). LocalBucket.createRecord
    // checks CREATE_RECORD too, but it is the last step of a create: the defaults, the constraints and the before-create
    // listeners and triggers run before it. Every bucket of a type carries the same access array, so the first one answers for
    // the type. A named bucket was checked above. Records that are not typed documents (edge segments and other engine-internal
    // records) stay checked by their bucket
    if (bucketName == null && security != null && record instanceof Document doc)
      SecurityHelper.checkAccessOnType(this, doc.getType(), SecurityDatabaseUser.ACCESS.CREATE_RECORD);
    if (record instanceof MutableDocument created)
      SecurityHelper.requireCreatable(this, created, bucketName);

    setDefaultValues(record);

    if (record instanceof MutableDocument doc)
      doc.validate();

    // INVOKE EVENT CALLBACKS
    final boolean beforeListened = events.hasBeforeCreateListeners()
        || record instanceof Document typed && ((LocalDocumentType) typed.getType()).hasBeforeCreateListeners();
    final int edgeAppend = suspendEdgeAppendForListeners(beforeListened);
    try {
      if (!events.onBeforeCreate(record))
        return false;
      if (record instanceof Document doc)
        if (!((LocalDocumentType) doc.getType()).fireBeforeCreate(record))
          return false;
    } finally {
      resumeEdgeAppendAfterListeners(edgeAppend);
    }

    // #14976: WHAT A BEFORE CREATE LISTENER OR TRIGGER WROTE IS VALIDATED TOO. The validation above stays first, so an invalid record
    // never reaches the listeners
    if (beforeListened && record instanceof MutableDocument doc)
      doc.validate();

    if (record instanceof MutableDocument doc)
      ((LocalDocumentType) doc.getType()).applyDerivedProperties(doc);

    boolean success = false;
    final boolean implicitTransaction = checkTransactionIsActive(autoTransaction);
    try {
      final LocalBucket bucket;

      if (bucketName == null && record instanceof Document doc)
        bucket = (LocalBucket) doc.getType().getBucketIdByRecord(doc,
            DatabaseContext.INSTANCE.getContext(databasePath).perThreadBucketSelection);
      else {
        // an internal bucket was refused above, where the bucket was looked up the first time
        bucket = (LocalBucket) schema.getBucketByName(bucketName);
        // A record of a partitioned type goes only to the bucket its partition key maps to (issue #14697). Checked once the defaults
        // and the before-create listeners have set the key. The bucket the async executor picks by itself for a create that names
        // none is not a named one: it reaches this method as no bucket and is routed above (see DatabaseAsyncCreateRecord)
        if (record instanceof Document doc)
          PartitionedBucketSelectionStrategy.checkNamedBucket(doc, bucket);
      }

      ((RecordInternal) record).setIdentity(bucket.createRecord(record, discardRecordAfter));

      final TransactionContext transaction = getTransaction();
      // TRACK USER DOCUMENTS (NOT INTERNAL RECORDS LIKE EDGE SEGMENTS) SO A ROLLBACK CAN RESET THEIR IDENTITY AND ALLOW
      // A CLEAN RE-INSERT INSTEAD OF AN UPDATE OF A MISSING RECORD (ISSUE #4562). First of all: the record cache can refuse the record
      if (record instanceof MutableDocument)
        transaction.registerNewRecord(record);
      transaction.updateRecordInCache(record);
      noteWriterOfCachedRecord(record);
      transaction.updateBucketRecordDelta(bucket.getFileId(), +1);

      // A brand-new edge chunk cannot be edge-append rebased: the committed version of its page does not contain
      // this chunk yet, so replaying appends against it would target the wrong bytes. Exclude the whole page
      // (it may be shared with a pre-existing chunk) from the commutative append merge. Same for a new stripe
      // directory (super-node promotion, #5156). See TransactionContext.
      if (record instanceof MutableEdgeSegment || record instanceof StripeDirectory)
        transaction.poisonEdgeAppendPage(record.getIdentity());

      if (record instanceof MutableDocument doc) {
        // THE CREATE IS ATOMIC WITHIN THE TRANSACTION (issue #7467). Everything above has already written the
        // record: the body is in the bucket's page, the identity is assigned, the bucket delta is incremented and
        // the transaction's record cache holds it - and only NOW does indexer.createDocument run the unique
        // check. A DuplicatedKeyException from it used to leave all of that in the transaction, so a caller that
        // tallies the refusal and carries on - the /ws insert session, the gRPC insert stream, an HTTP batch, a
        // SQL script with its own error handling - committed a record that exists in the bucket, is counted by
        // count(*), is NOT in the unique index that was supposed to forbid it, and was acknowledged to the
        // client as not written. Three views of the system, and no single one of them reveals the problem.
        //
        // The undo covers every unchecked throwable rather than the duplicate alone - an Error included, since
        // nothing about a Lucene analyzer running out of stack makes the half-written record less corrupting:
        // anything raised past bucket.createRecord leaves exactly the same residue, and enumerating the types
        // would leave the next one out. Both arms rethrow, so nothing is swallowed (claude-review on PR #7936).
        final TransactionIndexContext indexChanges = transaction.getIndexChanges();
        indexChanges.armRecordUndo();
        try {
          indexer.createDocument(doc, doc.getType(), bucket);
        } catch (final RuntimeException | Error e) {
          indexChanges.undoRecordChanges();
          undoRecordWrite(record, bucket, transaction, e);
          throw e;
        } finally {
          indexChanges.disarmRecordUndo();
        }
      }

      ((RecordInternal) record).unsetDirty();

      success = true;
      countCreatedRecord(record);
      transaction.countCompletedRecordWrite();
      if (DeferredExistenceChecks.anyScopeArmed())
        DeferredExistenceChecks.createCounted(this, record.getIdentity());

      // INVOKE EVENT CALLBACKS
      final int edgeAppendAfter = suspendEdgeAppendForListeners(events.hasAfterCreateListeners()
          || record instanceof Document listened && ((LocalDocumentType) listened.getType()).hasAfterCreateListeners());
      try {
        events.onAfterCreate(record);
        if (record instanceof Document doc)
          ((LocalDocumentType) doc.getType()).fireAfterCreate(record);
      } finally {
        resumeEdgeAppendAfterListeners(edgeAppendAfter);
      }

    } finally {
      if (implicitTransaction) {
        if (success)
          wrappedDatabaseInstance.commit();
        else
          wrappedDatabaseInstance.rollback();
      }
    }
    return true;
  }

  /**
   * Counts a record the database has just created (issue #10095). The create-side twin of the {@code deleteRecord} counter in
   * {@link #deleteRecordNoLock(Record)} and of the {@code updateRecord} counter in {@code applyUpdate}: incremented by the single owner of the
   * operation, after the write happened, so a record that was instantiated and discarded, refused by validation or vetoed by a
   * listener is not counted, and an edge is, whichever API made it. Only the records of the user are counted: the edge segments and
   * stripe directories the graph engine allocates through the same method are storage of the engine, not records created. Counted
   * when the write is made, not when the transaction commits, so a transaction rolled back later still counts its creates, as it does
   * its updates and deletes.
   */
  private void countCreatedRecord(final Record record) {
    if (record instanceof Document)
      stats.createRecord.incrementAndGet();
  }

  /**
   * Takes the record body back out of the transaction after the indexing of a record just written refused it
   * (issue #7467). Shared by {@link #createRecordNoLock} and {@code restoreRecordInTransaction}, which write the
   * body, assign the identity, fold the bucket delta and register the new record in the same order and only then
   * hand it to the indexer - so they leave the same residue behind and it comes back the same way.
   * <p>
   * The mirror image of those statements, undone in the reverse order, plus the identity reset that makes the
   * same object cleanly re-insertable - which is what {@link TransactionContext#rollback} does for the whole
   * transaction and what a caller retrying the row after fixing it needs here.
   * <p>
   * An implicit transaction rolls back anyway, so this changes nothing for one; the case it exists for is a
   * caller inside its OWN transaction that intends to keep going.
   * <p>
   * <b>When the physical free itself fails</b> the transaction is marked rollback-only (CodeRabbit on PR #7936).
   * Logging a warning and carrying on would have left the caller free to commit precisely the state this method
   * exists to prevent - a body in the bucket whose index entries have just been taken away - so the answer is
   * not "the compensation succeeded": {@link TransactionContext#setRollbackOnly} makes the later commit fail
   * instead - in {@link TransactionContext#commit1stPhase(boolean)}, the method every commit path converges on,
   * the replicated one included (issue #8053) - and the caller's own error handling reaches the rollback that
   * discards the whole transaction. The failure is attached to {@code cause} as a suppressed exception rather
   * than thrown in its place, because {@code cause} is the reason the record was refused and that is what the
   * caller is reporting. A direct rollback from here is not an option: this method does not own the transaction.
   *
   * @param cause the throwable the indexer raised, which is about to be rethrown by the caller
   */
  private void undoRecordWrite(final Record record, final LocalBucket bucket, final TransactionContext transaction,
      final Throwable cause) {
    final RID rid = record.getIdentity();
    try {
      // The body write also externalised the EXTERNAL properties into the paired bucket: take those back first, while the
      // record still holds its pointers (issue #8922). Isolated, so a failure here never skips the retraction of the body
      if (record instanceof Document document)
        cascadeDeleteExternalValues(document, true);
    } catch (final Exception e) {
      takeBackFailed(cause, transaction, rid, "its external values", e);
    }

    try {
      bucket.retractRecord(rid);
    } catch (final Exception e) {
      takeBackFailed(cause, transaction, rid, "the record body", e);
    }

    transaction.updateBucketRecordDelta(bucket.getFileId(), -1);
    transaction.removeRecordFromCache(rid);
    transaction.unregisterNewRecord(record);
    ((RecordInternal) record).setIdentity(null);
  }

  private void takeBackFailed(final Throwable cause, final TransactionContext transaction, final RID rid, final String what,
      final Exception e) {
    cause.addSuppressed(e);
    transaction.setRollbackOnly(
        "record " + rid + " could not be taken back after its indexing refused it (" + e.getMessage() + "), failed to take back " + what);
    LogManager.instance().log(this, Level.SEVERE,
        "Cannot take back %s of record %s after its indexing refused it: the transaction is marked rollback-only, "
            + "because committing it would publish what the index never accepted. %s", what, rid, e.getMessage());
  }

  @Override
  public RID restoreRecord(final Record record, final LocalBucket bucket, final long position) {
    if (record.getIdentity() != null)
      throw new IllegalArgumentException(
          "Cannot restore record " + record.getIdentity() + " because it is already persistent");

    if (mode == ComponentFile.MODE.READ_ONLY)
      throw new DatabaseIsReadOnlyException("Cannot restore a record");
    ReadOnlyScope.checkWrite("restore a record");

    // Restoring into an infrastructure bucket would recreate a serializer payload blob as if it were a user record,
    // corrupting the schema's accounting of which records are real - same reason createRecordNoLock refuses it.
    if (bucket.getPurpose() != LocalBucket.Purpose.PRIMARY)
      throw new IllegalArgumentException(
          "Bucket '" + bucket.getName() + "' is internal (purpose=" + bucket.getPurpose() + ") and cannot be restored into");

    // only the refresh of a materialized view or a continuous aggregate writes its backing type (issue #11020)
    schema.checkBackingTypeWrite(bucket.getFileId(), "restore a record into");

    // Auto-transaction parity with createRecordNoLock: on a database opened with setAutoTransaction(true) a plain
    // INSERT wraps itself in a transaction, and RESTORE must not be the one statement that throws instead. Without
    // it, both paths still fail identically outside a transaction (autoTransaction defaults to false).
    // The implicit transaction is opened AND committed inside the SAME read lock the restore write holds, the way
    // createRecord wraps all of createRecordNoLock. Committing after releasing it would leave a window - unique in
    // this class - for an executeInWriteLock caller (drop(), close()) to interleave between the physical page write
    // and the commit that persists it. The whole sequence below - validation and the beforeCreate listeners
    // included - is inside that lock for the same reason createRecord puts them there: a listener is arbitrary user
    // code, and it must not run against a database an executeInWriteLock caller is free to close underneath it.
    return executeInReadLock(() -> {
      boolean success = false;
      // Opened BEFORE the checks below, where createRecordNoLock opens it after them - forced, not an oversight:
      // checkRestoreTargetIsFree reads the target page through the transaction, so there has to be one to read it
      // through. The only visible difference is that with autoTransaction a RESTORE that fails validation opens and
      // rolls back an empty implicit transaction where the equivalent INSERT would not have opened one, which costs
      // nothing - a rollback with no modified page is a no-op.
      final boolean implicitTransaction = checkTransactionIsActive(autoTransaction);
      try {
        useCurrentTypeOf(record);

        // Checked before the record's own constraints (#6127 review): aiming at a RID that is still live is the
        // likeliest mistake with this statement and used to be the only error it could return, so a
        // mandatory-property violation must not be what a caller sees first and goes off to fix. Advisory only -
        // restoreRecordAtPosition runs the same check again, authoritatively, on the page it writes.
        bucket.checkRestoreTargetIsFree(position);

        // #6127: the schema contract, applied exactly as createRecordNoLock applies it. RESTORE used to skip both of
        // these on the grounds that an emergency repair must never be blocked - but a record written past its own
        // MANDATORY/NOTNULL constraints cannot even be UPDATEd afterwards (updateRecord validates too, so every later
        // write throws until the missing property is supplied), and CHECK DATABASE was then a purely structural check
        // that never looked at schema constraints, so nothing downstream caught it either. Refusing up front costs the
        // caller one explicit `SET name = '<unknown>'` and yields a record the rest of the engine can actually work
        // with. CHECK DATABASE does report such a record since #7952, whatever wrote it - which is the safety net for
        // the copies already on disk, not a reason to relax this refusal.
        setDefaultValues(record);

        if (record instanceof MutableDocument doc)
          doc.validate();

        // #6127: the create events, likewise. Whoever may RESTORE may also INSERT, and the same triggers already run
        // on every INSERT, so firing them here adds no privilege or behavioural surface that was not already
        // reachable - while NOT firing them silently drifts any derived state a trigger maintains. Unlike
        // createRecordNoLock, a veto raises instead of returning quietly: a repair that reports success without
        // writing the record is the one outcome this statement must never produce.
        if (!events.onBeforeCreate(record))
          throw new DatabaseOperationException(
              "Cannot restore record at position " + position + " in bucket '" + bucket.getName()
                  + "': a database-level beforeCreate listener vetoed it");
        if (record instanceof Document doc)
          if (!((LocalDocumentType) doc.getType()).fireBeforeCreate(record))
            throw new DatabaseOperationException(
                "Cannot restore record at position " + position + " in bucket '" + bucket.getName()
                    + "': a beforeCreate listener on type '" + doc.getTypeName() + "' vetoed it");

        // #14976: what the listeners wrote is validated too, as createRecordNoLock does
        if (record instanceof MutableDocument doc && (events.hasBeforeCreateListeners()
            || ((LocalDocumentType) doc.getType()).hasBeforeCreateListeners()))
          doc.validate();

        if (record instanceof MutableDocument doc)
          ((LocalDocumentType) doc.getType()).applyDerivedProperties(doc);

        final RID restoredRid = restoreRecordInTransaction(record, bucket, position);
        success = true;
        countCreatedRecord(record);
        getTransaction().countCompletedRecordWrite();

        // INVOKE EVENT CALLBACKS - before the implicit commit, exactly where createRecordNoLock fires them.
        events.onAfterCreate(record);
        if (record instanceof Document doc)
          ((LocalDocumentType) doc.getType()).fireAfterCreate(record);

        return restoredRid;
      } finally {
        if (implicitTransaction) {
          if (success)
            wrappedDatabaseInstance.commit();
          else
            wrappedDatabaseInstance.rollback();
        }
      }
    });
  }

  private RID restoreRecordInTransaction(final Record record, final LocalBucket bucket, final long position) {
    final RID rid = bucket.restoreRecordAtPosition(position, record);

    final TransactionContext transaction = getTransaction();
    // The record did not exist before this transaction, so for a rollback it is a NEW record: keep it out of
    // the reload loop and reset its identity to provisional (#4562, #4940) rather than leaving a dangling RID
    // on the caller's object. Registered BEFORE all that can refuse it, as createRecordNoLock does: the cache, which asks for the
    // heap the record takes, and the indexing below, which can throw inline (issue #7467).
    if (record instanceof MutableDocument)
      transaction.registerNewRecord(record);
    transaction.updateRecordInCache(record);
    // #6069: restoreRecordAtPosition does the physical page write only, so fold the same +1 on the cached bucket
    // record-count delta that count(*) reads and a normal create applies.
    transaction.updateBucketRecordDelta(bucket.getFileId(), +1);

    // Same reason createRecordNoLock poisons it: a restored edge chunk or stripe directory is absent from the
    // committed version of its page, so replaying this transaction's appends against that page at commit would
    // target the wrong bytes. No current caller restores one - every RESTORE arm passes a document/vertex/edge
    // shell - but this is a general Record-typed primitive on a shared interface, and a future caller should get
    // the correct behaviour rather than a silent gap. (restoreRecordAtPosition already poisons the SLOT merge;
    // this is the separate commutative edge-append merge.)
    if (record instanceof MutableEdgeSegment || record instanceof StripeDirectory)
      transaction.poisonEdgeAppendPage(record.getIdentity());

    if (record instanceof MutableDocument doc) {
      // #6120: the index entries. Without this the restored record is returned by a full scan but not by any
      // index-resolved query, and a UNIQUE index never learns the key came back - so a later restore or insert
      // could hand the same key to a second record unchallenged. Deliberately the same call createRecordNoLock
      // makes: a restored record is indexed exactly like an inserted one, duplicate rejection included.
      //
      // And undone exactly as createRecordNoLock undoes it (issue #7467): everything above has already written
      // the record, so an exception here would leave a body in the bucket that no index entry points at - the
      // same three-way disagreement between the scan, the index and the answer given to the caller, on a
      // RESTORE instead of on a CREATE.
      final TransactionIndexContext indexChanges = transaction.getIndexChanges();
      indexChanges.armRecordUndo();
      try {
        indexer.createDocument(doc, doc.getType(), bucket);
      } catch (final RuntimeException | Error e) {
        indexChanges.undoRecordChanges();
        undoRecordWrite(record, bucket, transaction, e);
        throw e;
      } finally {
        indexChanges.disarmRecordUndo();
      }
    }

    ((RecordInternal) record).unsetDirty();

    return rid;
  }

  /**
   * The user whose fine-grained rules apply to a write: the bound user, unless there is none (embedded use) or the engine is working
   * on the stored graph for an operation the user may make (see {@link SecurityHelper#suspendReadPolicy}).
   */
  private SecurityDatabaseUser userOfWritePolicy() {
    if (security == null)
      return null;
    final DatabaseContext.DatabaseContextTL context = DatabaseContext.INSTANCE.getContextIfExists(databasePath);
    return context == null || context.isReadPolicyBypassed() ? null : context.getCurrentUser();
  }

  /** The record as its slot holds it now, with no read event and no read rule applied; null when the slot holds none. */
  private Document storedOriginal(final RID rid) {
    final LocalBucket bucket = schema.getBucketById(rid.getBucketId(), false);
    if (bucket == null)
      return null;
    final Binary stored = bucket.getRecordWithoutEvents(rid);
    if (stored == null)
      return null;
    return recordFactory.newImmutableRecord(wrappedDatabaseInstance, schema.getTypeByBucketId(rid.getBucketId()), rid,
        stored.copyOfContent(), null) instanceof final Document document ? document : null;
  }

  /** A record a read rule hides is refused a write as it is refused a read: not found. */
  private void enforceReadRuleOnWrite(final Document document) {
    final SecurityDatabaseUser user = userOfWritePolicy();
    if (user == null)
      return;
    final TypeAccessPolicy policy = user.getAccessPolicy(document.getIdentity().getBucketId());
    if (policy == null || !policy.hasRecordReadRules())
      return;
    final Document stored = storedOriginal(document.getIdentity());
    if (stored != null && !policy.canRead(stored))
      throw new RecordNotFoundException("Record " + document.getIdentity() + " not found", document.getIdentity());
  }

  /**
   * The rules of an update: a record the user may not read is not found; a property the user may not read can be neither changed nor
   * taken away (the mutable copy {@code modify()} handed out holds its stored value, hidden by a mask, and is saved with it); a
   * property the user may not update cannot change. Evaluated against the record as its slot holds it, on the whole content of the
   * record, whatever its mask hides.
   */
  void enforcePropertyRulesOnUpdate(final MutableDocument record) {
    final SecurityDatabaseUser user = userOfWritePolicy();
    if (user == null)
      return;
    final RID rid = record.getIdentity();
    final TypeAccessPolicy policy = user.getAccessPolicy(rid.getBucketId());
    if (policy == null)
      return;
    final Document stored = storedOriginal(rid);
    if (stored == null)
      return;
    if (!policy.canRead(stored))
      throw new RecordNotFoundException("Record " + rid + " not found", rid);

    final Set<String> hidden = policy.hiddenNames(stored);
    if (hidden != null)
      for (final String name : hidden) {
        final boolean has = record.storedHas(name);
        if (has != stored.has(name) || has && !sameValue(record.storedGet(name), stored.get(name)))
          throw new SecurityException(
              "User '" + user.getName() + "' may not change property '" + record.getTypeName() + "." + name + "'");
      }
    // the mask follows the record as it is stored now, also on an instance that did not come from a masked read
    record.setHiddenSet(policy.maskIdOf(stored));

    if (policy.hasPropertyUpdateRules()) {
      final Set<String> names = new HashSet<>(record.propertiesAsMapForStorage().keySet());
      names.addAll(stored.getPropertyNames());
      for (final String name : names)
        if (!policy.canUpdateProperty(name) && !sameValue(record.storedGet(name), stored.get(name)))
          throw new SecurityException(
              "User '" + user.getName() + "' is not allowed to update property '" + record.getTypeName() + "." + name + "'");
    }
  }

  /**
   * Whether a stored value and the one a write holds are the same: the comparison of the engine's READONLY check, which compares the
   * content of arrays (a vector, BINARY), lists, maps and embedded documents, on top of the numeric comparison of the binary
   * serialization. Two independently decoded {@code float[]} of one vector are two objects, and are not a change.
   */
  private static boolean sameValue(final Object a, final Object b) {
    if (a == null || b == null)
      return a == b;
    return DocumentValidator.sameReadonlyValue(a, b) || BinaryComparator.equals(a, b);
  }

  @Override
  public void updateRecord(final Record record) {
    // the same path as the caller that counts: updateRecordReportingVeto(), so the two cannot drift (issue #9974)
    updateRecordReportingVeto(record);
  }

  @Override
  public boolean updateRecordReportingVeto(final Record record) {
    return updateRecord(record, false, false, true);
  }

  @Override
  public void updateRecordWithoutEvents(final Record record) {
    updateRecord(record, false, false, false);
  }

  @Override
  public boolean updateRecordWithEventsNoLock(final Record record, final boolean discardRecordAfter) {
    return updateRecord(record, true, discardRecordAfter, true);
  }

  /**
   * The one owner of an update's contract - preconditions, validation, the before/after-update events and the
   * {@code updateRecord} statistic - shared by the synchronous update and the asynchronous one, the shape the delete
   * already has in {@link #deleteRecordNoLock(Record)}. The asynchronous task used to re-implement the validation and
   * the events around the bare page write and miss the statistic, so the metrics endpoint undercounted every
   * asynchronous update (issue #9987).
   *
   * @param writeNow   true for the asynchronous worker: no database read lock, and the record is written to its page
   *                   now, inside the caller's transaction, rather than queued for the commit
   * @param fireEvents false for the engine's own bookkeeping on a record, see {@link #updateRecordWithoutEvents(Record)}
   */
  private boolean updateRecord(final Record record, final boolean writeNow, final boolean discardRecordAfter,
      final boolean fireEvents) {
    if (record.getIdentity() == null)
      throw new IllegalArgumentException("Cannot update the record because it is not persistent");

    if (mode == ComponentFile.MODE.READ_ONLY)
      throw new DatabaseIsReadOnlyException("Cannot update a record");
    ReadOnlyScope.checkWrite("update a record");

    useCurrentTypeOf(record);

    // only the refresh of a materialized view or a continuous aggregate writes its backing type (issue #11020)
    schema.checkBackingTypeWrite(record.getIdentity().getBucketId(), "update a record of");

    // THE UPDATE GRANT IS CHECKED BEFORE THE RECORD IS EVALUATED, the order a delete follows (issue #9305). LocalBucket.updateRecord
    // checks UPDATE_RECORD too, but an update queued in a transaction reaches it at the commit, after the constraints and the
    // before-update listeners and triggers. Every bucket of a type carries the same access array, so the bucket of the record
    // answers for the type. Records that are not typed documents (edge segments and other engine-internal records) stay checked
    // by their bucket
    if (record instanceof Document)
      checkPermissionsOnFile(record.getIdentity().getBucketId(), SecurityDatabaseUser.ACCESS.UPDATE_RECORD);
    if (record instanceof MutableDocument document && !isEdgeListHeadOnlyWrite(record))
      enforcePropertyRulesOnUpdate(document);

    final long declarationsValidated = transactionManager.getLastConstraintDeclaration();
    try {
      // A vertex whose edge-list head was set and whose properties were never decoded holds them exactly as they were stored: there is
      // nothing to validate or to check for lost content, and decoding them (a 1,024-float embedding among them) is what this skips
      if (record instanceof MutableDocument document && !isEdgeListHeadOnlyWrite(record)) {
        // #10955: NEVER SAVE BACK A RECORD THAT LOST A PROPERTY IT COULD NOT DECODE
        document.checkContentIsComplete();
        document.validate();
      }

      // INVOKE EVENT CALLBACKS
      if (fireEvents) {
        final boolean beforeListened = events.hasBeforeUpdateListeners()
            || record instanceof Document typed && ((LocalDocumentType) typed.getType()).hasBeforeUpdateListeners();
        final int edgeAppend = suspendEdgeAppendForListeners(beforeListened);
        try {
          if (!events.onBeforeUpdate(record))
            return refusedUpdateOfQueuedRecordDoomsCommit(record);
          if (record instanceof Document document)
            if (!((LocalDocumentType) document.getType()).fireBeforeUpdate(record))
              return refusedUpdateOfQueuedRecordDoomsCommit(record);
        } finally {
          resumeEdgeAppendAfterListeners(edgeAppend);
        }

        // #14976: WHAT A BEFORE UPDATE LISTENER OR TRIGGER WROTE IS VALIDATED TOO, READONLY against the stored image as above. Only
        // when a listener that may write the record ran: the capture of a grouped materialized view, which every update of its
        // source type goes through, only reads it, and a second validation there (in a database that has a trigger on any type)
        // would double the cost of the update for nothing
        if (beforeListened && record instanceof MutableDocument document && !isEdgeListHeadOnlyWrite(record)
            && (events.hasRecordWritingBeforeUpdateListeners()
            || ((LocalDocumentType) document.getType()).hasRecordWritingBeforeUpdateListeners()))
          document.validate();
      }
    } catch (final RuntimeException | Error e) {
      // Whatever refused the update, a validation, a listener, even an Error: the values are on the queued instance, and over-refusing
      // the commit is the safe side of not knowing why it failed. Counting changes nothing for an exception that is rethrown as is
      countRefusedUpdateOfQueuedRecord(record);
      throw e;
    }

    if (writeNow)
      return applyUpdate(record, true, discardRecordAfter, fireEvents);
    return executeInReadLock(() -> {
      // #14770: a property declared between the validation above and this lock. Its check of the stored records did not find this update,
      // and the commit takes a record as validated against what was declared when the transaction first wrote to the bucket
      if (transactionManager.getLastConstraintDeclaration() != declarationsValidated && record instanceof MutableDocument document
          && !isEdgeListHeadOnlyWrite(record))
        try {
          document.validate();
        } catch (final RuntimeException | Error e) {
          countRefusedUpdateOfQueuedRecord(record);
          throw e;
        }
      return applyUpdate(record, false, false, fireEvents);
    });
  }

  /**
   * Sets the properties a module derives from the others on a record that is about to be updated (#12592). Under the lock of the write,
   * which excludes a schema change: the indexes the properties are for are the ones the write then feeds.
   */
  private void deriveProperties(final Record record, final boolean fireEvents) {
    if (!(record instanceof MutableDocument document))
      return;
    if (fireEvents ? isEdgeListHeadOnlyWrite(record) : !document.isAssignedAfterSave()
        || !(getTransactionIfExists() instanceof TransactionContext tx) || tx.getWrittenRecord(record.getIdentity()) != record)
      // Without events, an edge written on a vertex of this transaction takes along what was assigned to it after its save, and leaves
      // nothing of it to the commit. A record the transaction had not written is the engine's own, stored as it is given
      return;
    try {
      ((LocalDocumentType) document.getType()).applyDerivedProperties(document);
    } catch (final RuntimeException | Error e) {
      countRefusedUpdateOfQueuedRecord(record);
      throw e;
    }
  }

  /**
   * The write half of {@link #updateRecord(Record, boolean, boolean, boolean)}, after the before-update listeners let it through.
   */
  private boolean applyUpdate(final Record record, final boolean writeNow, final boolean discardRecordAfter,
      final boolean fireEvents) {
    deriveProperties(record, fireEvents);

    // Whether the update is an edge-list write only, read ONCE here, before either arm writes anything (issue #11024): the write-now
    // arm reaches the page before it counts the write, and a page write that keeps the instance (discardRecordAfter false) hands it
    // the new buffer through setBuffer(), which clears the flags. Read after it, every property write of that arm was property-less.
    // Known positively, not from the absence of an assignment: a list or map changed in place assigns no property either, and it
    // is content all the same.
    final boolean structural = isEdgeListWriteOnly(record);
    // read before addUpdatedRecord() below, which clears the flag it is told by
    final boolean headOnly = isEdgeListHeadOnlyWrite(record);
    final boolean deferred = !writeNow && isTransactionActive();
    // An update that writes now hands the record the new content before the AFTER UPDATE listeners run: what it replaces is read here
    final boolean announceContent = announcesContentToAfterUpdateTriggers(record, fireEvents && !deferred && !discardRecordAfter);
    final Binary contentBeforeWrite = announceContent ? ((BaseRecord) record).getBuffer() : null;
    if (deferred) {
      // MARK THE RECORD FOR UPDATE IN TX AND DEFER THE SERIALIZATION AT COMMIT TIME. THIS SPEEDS UP CASES WHEN THE
      // SAME RECORDS ARE UPDATE MULTIPLE TIME INSIDE
      // THE SAME TX. THE MOST CLASSIC EXAMPLE IS INSERTING EDGES: THE RECORD CHUNK IS UPDATED EVERYTIME A NEW EDGE
      // IS CREATED IN THE SAME CHUNK.
      // THE PAGE IS EARLY LOADED IN TX CACHE TO USE THE PAGE MVCC IN CASE OF CONCURRENT OPERATIONS ON THE MODIFIED
      // RECORD
      try {
        final TransactionContext tx = getTransaction();
        // #7149: false means this transaction has already deleted the record, so there is nothing to write and
        // nothing to index - the delete wins, and the index entries went with it. Returning here also keeps the
        // after-update events from firing for a write that never happened.
        // #8066: remembered before queueing, so a refused update takes back only what THIS call queued
        final boolean alreadyQueued = tx.isUpdateQueued(record.getIdentity());
        // The index entries follow the stored properties of a head-only write only while no other instance of the record is queued:
        // one that is carries what an earlier save brought the indexes to, and this write replaces it with the stored content
        final boolean indexesAlreadyFollow = headOnly && (!alreadyQueued || tx.isQueuedInstance(record));
        if (!tx.addUpdatedRecord(record))
          return false;

        // No property of a head-only write differs from what the indexes hold, so no index entry does either
        if (record instanceof Document document && !indexesAlreadyFollow) {
          // UPDATE THE INDEX IN MEMORY BEFORE UPDATING THE PAGE
          final List<IndexInternal> indexes = indexer.getInvolvedIndexes(document);
          if (!indexes.isEmpty()) {
            // UPDATE THE INDEXES TOO.
            // #4935: when the same record is updated more than once in this tx, diff against the previous
            // in-tx indexed state (snapshot below), not the committed buffer returned by
            // getOriginalDocument() - the buffer stays frozen until commit because serialization is
            // deferred, so diffing against it leaks a phantom index entry for every intermediate value.
            // The snapshot holds ONLY the indexed property values (not a full detach of the document) to
            // stay light on allocations for wide documents and bulk updates.
            // updateDocumentInTransaction records a refreshed snapshot (built from the key values it already extracted
            // for the diff) ONLY when an index actually changed: otherwise the previous diff source
            // (committed buffer or an earlier snapshot) still describes the indexed state, and updates
            // that touch only non-indexed properties pay no snapshot cost at all.
            // #8066: same invariant as the create path (#7467) - a refused row leaves no trace. Without the undo the
            // new key stays queued in the transaction's index changes and the chunk's commit dies naming the row
            // the caller was already told was refused, discarding every row that was accepted.
            final RID rid = record.getIdentity();
            final TransactionIndexContext indexChanges = tx.getIndexChanges();
            indexChanges.armRecordUndo();
            try {
              indexer.updateDocumentInTransaction(tx, document, indexes);
            } catch (final RuntimeException | Error e) {
              indexChanges.undoRecordChanges();
              // The deferred write must not reach the commit either: it would store the refused values in a body
              // no index entry describes. A record already queued by an earlier update keeps its queue entry,
              // because the earlier update's indexed state is still what the index holds.
              // (The page pinned and the off-page fingerprint recorded by addUpdatedRecord stay: the next update of
              // the record overwrites them, so they are harmless.)
              if (!alreadyQueued)
                tx.removeRecordFromCache(rid);
              else if (record instanceof MutableDocument mutable)
                takeRefusedValuesOffQueuedRecord(tx, mutable, indexes, e);
              throw e;
            } finally {
              indexChanges.disarmRecordUndo();
            }
          }
        }
        // #11751: the indexes now hold what the record holds. The commit writes the record as it is THEN, so an assignment made after
        // this save is the commit's to index, and this is the point it is counted from
        if (record instanceof MutableDocument mutable) {
          mutable.clearAssignedAfterSave();
          // #12612: a READONLY value this write completed the record with under a deferral stays allowed, the commit validating again
          DocumentValidator.rememberReadonlyValuesOfDeferredWrite(tx, mutable);
        }
        countCompletedUpdate(tx, record, structural);
      } catch (final IOException e) {
        throw new DatabaseOperationException("Error on update the record " + record.getIdentity() + " in " +
            "transaction", e);
      }
    } else {
      updateRecordNoLock(record, discardRecordAfter);
      countCompletedUpdate(getTransaction(), record, structural);
    }
    // the record is in the transaction's cache now: remembered, as the write is made by the user or by the engine with the rules lifted
    noteWriterOfCachedRecord(record);

    // Counted HERE rather than before the branch (#7149): the statistic reports records this database actually
    // updated, and the two ways out above that are not an update - a listener vetoing the write, and a write to a
    // record this transaction already deleted - both leave without reaching it. Both also skip the after-update
    // events right below, so the two stay in step. NOT in updateRecordNoLock(): the commit flushes every deferred
    // update through it, so an update made in a transaction would be counted twice (#9987).
    stats.updateRecord.incrementAndGet();
    // THE IN-TRANSACTION BRANCH DEFERS THE WRITE TO COMMIT AND NEVER REACHES updateRecordNoLock()
    markModified();

    // INVOKE EVENT CALLBACKS
    if (fireEvents) {
      final int edgeAppend = suspendEdgeAppendForListeners(events.hasAfterUpdateListeners()
          || record instanceof Document listened && ((LocalDocumentType) listened.getType()).hasAfterUpdateListeners());
      // A listener can update other records, which announce their own content in turn: this one is put back when the dispatch is done
      final DatabaseContext.DatabaseContextTL context = announceContent ? getContext() : null;
      final DatabaseContext.ContentBeforeUpdate outer =
          context != null ? context.setContentBeforeUpdate(new DatabaseContext.ContentBeforeUpdate(record, contentBeforeWrite)) : null;
      try {
        events.onAfterUpdate(record);
        if (record instanceof Document document)
          ((LocalDocumentType) document.getType()).fireAfterUpdate(record);
      } finally {
        if (context != null)
          context.setContentBeforeUpdate(outer);
        resumeEdgeAppendAfterListeners(edgeAppend);
      }
    }

    return true;
  }

  /**
   * Whether an update that is written at once has to keep the content it replaces, for the AFTER UPDATE triggers to be given as
   * {@code oldRecord} (issue #14378). The write hands the record its new content as its buffer before those triggers run, so the
   * content is read before it, and announced even when there is none: a trigger must not take the new content for the old one.
   * The record's {@link BaseRecord#getBuffer() buffer} is read, not the stored image: {@code oldRecord} is the record as it was read,
   * the way {@code record} is, which differs from the stored image only for content an after-read listener rewrote.
   * <p>
   * The deferred write of a transaction leaves the buffer as it was read until the commit, and a write that discards the record
   * leaves it alone too: both pass {@code false} and nothing is kept.
   *
   * @param writtenNow whether the update writes now, keeps the record and fires events
   */
  private static boolean announcesContentToAfterUpdateTriggers(final Record record, final boolean writtenNow) {
    return writtenNow && record instanceof BaseRecord && record instanceof Document document
        && ((LocalDocumentType) document.getType()).hasAfterUpdateTriggerListeners();
  }

  /**
   * An index refused the save of a record that an earlier save of this transaction had queued for the commit (issue #13130): the values
   * the caller assigned are on the queued instance, and its queue entry stays, as the earlier save's indexed state is what the indexes
   * still hold. The commit writes that instance and indexes whatever was assigned to it since its last accepted save (#11751), so it
   * would fail on the refused value and lose every valid write of the transaction, when the caller handled the refusal and went on. The
   * indexed properties go back to what the indexes hold, which leaves the commit nothing to index; when one cannot be put back (see
   * {@link DocumentIndexer#restoreIndexedValues}) the commit is refused with the reason, as for a before-update listener that vetoes the
   * update of a queued record ({@link #refusedUpdateOfQueuedRecordDoomsCommit}), rather than storing a value no index describes.
   * <p>
   * Not for a statement that runs inside the transaction: its savepoint takes the record back to the content it held before the
   * statement (issue #10346), and refuses the commit itself when it cannot.
   *
   * @param cause the refusal, which the caller rethrows: what goes wrong here is added to it, never thrown over it
   */
  private void takeRefusedValuesOffQueuedRecord(final TransactionContext tx, final MutableDocument record, final List<IndexInternal> indexes,
      final Throwable cause) {
    if (tx.getActiveStatement() != null)
      return;

    boolean restored;
    try {
      restored = indexer.restoreIndexedValues(tx, record, indexes);
    } catch (final RuntimeException | Error t) {
      cause.addSuppressed(t);
      restored = false;
    }

    if (restored) {
      // the indexes hold what the record holds, the state a save leaves it in. Not when an indexed property is computed from others, which
      // hold the refused values still: the commit computes and indexes it again, and is refused if they have not been changed (#12592)
      if (!((LocalDocumentType) record.getType()).hasDerivedProperties(record))
        record.clearAssignedAfterSave();
    } else
      tx.setRollbackOnly("an index refused the update of record " + record.getIdentity() + " (" + cause.getClass().getSimpleName()
          + "), which the transaction had already updated, and the transaction cannot take the value it assigned back off the record");
  }

  /**
   * A refusal of an update (a constraint, a before-update listener) comes after the caller set the new values on the record, and for
   * a record the transaction has not updated yet that instance is thrown away with the statement. For one it HAS already updated the
   * instance is the one queued for the commit (the transaction's own copy answers the lookup), so the refused values stay on it and
   * the commit would store them: a {@code w} above its {@code MAX}, an update a listener vetoed (issue #10482). The statement that raised
   * the refusal is taken back to the content its savepoint kept of that instance (issue #10346); when it cannot be, the refusal is
   * counted as a write that stands, so the transaction is refused its commit, as for any other half-applied statement (see
   * {@link #takeBackFailedStatement}).
   */
  private void countRefusedUpdateOfQueuedRecord(final Record record) {
    final TransactionContext tx = getTransactionIfExists();
    if (tx != null && tx.isActive() && tx.isQueuedInstance(record))
      tx.countCompletedRecordWrite();
  }

  /**
   * The same refusal answered by a listener that returns {@code false} instead of throwing: nothing is raised, so no statement fails
   * and the guard above never looks. The refused values are on the queued instance all the same, so the commit is refused here, directly,
   * where a refusal that throws is only counted: counting leaves the decision to the guard, which does not refuse a script that handles
   * its own failures ({@code COMMIT RETRY ... ELSE}).
   *
   * @return false, the answer of an update that was not made
   */
  private boolean refusedUpdateOfQueuedRecordDoomsCommit(final Record record) {
    final TransactionContext tx = getTransactionIfExists();
    if (tx != null && tx.isActive() && tx.isQueuedInstance(record))
      tx.setRollbackOnly("a before-update listener refused the update of record " + record.getIdentity()
          + ", which the transaction had already updated, and the transaction has no savepoint to take it back to");
    return false;
  }

  /**
   * Whether the update sets an edge-list head of a vertex that never decoded its properties: they are the stored ones, so validating
   * them, diffing the indexes on them and serializing them again would all find nothing. What {@code GraphEngine.writeEdgeListHead}
   * writes for the first edge of a direction, on a vertex it just took from {@code modify()}.
   * <p>
   * A {@code reload()} or a statement taken back ({@code restoreContent}) also leaves the properties undecoded, over content the last
   * save did not bring the indexes to: both mark the record assigned after its save, and such a write is no head-only one.
   */
  private static boolean isEdgeListHeadOnlyWrite(final Record record) {
    return record instanceof MutableVertex vertex && vertex.areEdgeListHeadsAssigned() && !vertex.arePropertiesLoaded()
        && !((MutableDocument) vertex).isAssignedAfterSave();
  }

  /**
   * Counts an update that completed (issue #10194) and, while an openCypher statement holds the record provisional, tallies it.
   *
   * @param structural true when the update assigned no property, as the caller observed it BEFORE the write: the record cannot be
   *                   asked here, since a write that reached the page already cleared what it would answer (issue #11024)
   */
  private static boolean isEdgeListWriteOnly(final Record record) {
    if (!(record instanceof MutableDocument document))
      // an edge segment, or any other record that holds no properties
      return true;
    return document instanceof MutableVertex vertex && vertex.areEdgeListHeadsAssigned() && !document.arePropertiesAssigned();
  }

  private void countCompletedUpdate(final TransactionContext tx, final Record record, final boolean structural) {
    tx.countCompletedRecordWrite();
    if (DeferredExistenceChecks.anyScopeArmed())
      DeferredExistenceChecks.updateCounted(this, record.getIdentity(), structural);
  }

  public Document getOriginalDocument(final Record record) {
    // THE STORED IMAGE: THE INDEXES WERE WRITTEN FROM IT, NOT FROM THE CONTENT AN AFTER-READ LISTENER RETURNED FOR THE RECORD (#12579)
    final Binary originalBuffer =
        record instanceof BaseRecord base ? base.getStoredBuffer() : ((RecordInternal) record).getBuffer();
    if (originalBuffer == null)
      throw new IllegalStateException("Cannot read original buffer for record " + record.getIdentity()
          + ". In case of tx retry check the record is created inside the transaction");
    originalBuffer.rewind();
    return (Document) recordFactory.newImmutableRecord(this, ((Document) record).getType(), record.getIdentity(),
        originalBuffer,
        null);
  }

  /**
   * Writes a record to its page immediately, without the read lock {@link #updateRecord(Record)} takes.
   * <p>
   * <b>The #6950 MVCC guard lives on the two paths INTO this method, not inside it.</b> A caller already holding a
   * transaction gets it from {@code TransactionContext.addUpdatedRecord}, which pins the record's page and checks the
   * image the moment the record is taken for update; a caller with no transaction gets it from the implicit-transaction
   * branch below. Everything that reaches this method with a transaction someone ELSE opened - the edge-append rebase
   * and the commit-time {@code updatedRecords} flush - is deliberately unguarded here, because the check already ran
   * once for it. A NEW direct caller that opens its own transaction and then calls this is therefore the one shape
   * that would slip through both: route it through {@link #updateRecord(Record)} instead of adding a third bypass.
   * <p>
   * <b>Indexes are not maintained while the transaction is in {@code COMMIT_1ST_PHASE} (#8983).</b> The only caller there
   * is the flush of deferred updates, whose index changes {@code updateRecord()} queued at save time; indexing again would
   * write them twice. A new caller running in that phase must queue its own index changes. What the flush writes is the record as
   * it is at the commit, which is not always the record as it was at its last {@code save()}: a property assigned after it is
   * indexed by the commit BEFORE the status leaves {@code BEGUN}, the one state an index queues an entry instead of writing it
   * (#11751, {@link DocumentIndexer#updateDocumentAssignedAfterSave}), so the flush never has to.
   */
  @Override
  public void updateRecordNoLock(final Record record, final boolean discardRecordAfter) {
    markModified();
    boolean success = false;
    final boolean implicitTransaction = checkTransactionIsActive(autoTransaction);

    try {
      if (implicitTransaction) {
        // #6950: the transaction was opened by THIS call, so the record was read before it existed and nothing has
        // put its page under the MVCC check yet. Pin it and verify it still holds the image this update is diffed
        // against: a concurrent commit that landed in between would otherwise be overwritten silently, since the
        // page loaded here is already the newer one and the commit-time version check has nothing to refuse. The
        // transactional path does the same at the moment the record is taken for update (addUpdatedRecord).
        final RID rid = record.getIdentity();
        final LocalBucket bucket = (LocalBucket) schema.getBucketById(rid.getBucketId());
        try {
          TransactionContext.checkRecordIsStillTheOneRead(bucket, rid, bucket.fetchPageInTransaction(rid), record);
        } catch (final IOException e) {
          throw new DatabaseOperationException("Error on update the record " + rid, e);
        }
      }

      // #8983: the commit-time flush of a deferred update runs in COMMIT_1ST_PHASE, and the index changes of that update
      // were already queued by updateRecord() when it was saved. Indexing again here diffs against the committed buffer
      // and, because the status is no longer BEGUN, writes the index directly (outside the queue and before the unique
      // check), so the queue replay then applies the same change a second time.
      final List<IndexInternal> indexes =
          record instanceof Document d && getTransaction().getStatus() != TransactionContext.STATUS.COMMIT_1ST_PHASE ?
              indexer.getInvolvedIndexes(d) : Collections.emptyList();

      if (!indexes.isEmpty()) {
        // UPDATE THE INDEXES TOO
        final Document original = getOriginalDocument(record);
        // #15897: AN EXTERNAL VALUE IS OVERWRITTEN IN ITS SLOT BY THE WRITE BELOW, SO THE ONE THE INDEX HOLDS IS READ BEFORE IT
        final Document originalRecord =
            DocumentIndexer.isAnyIndexed(indexes, serializer.findExistingExternalRids(this, original).keySet()) ?
                DocumentIndexer.withValuesLoaded(original) :
                original;

        schema.getBucketById(record.getIdentity().getBucketId()).updateRecord(record, discardRecordAfter);

        indexer.updateDocument(originalRecord, (Document) record, indexes);
      } else
        // NO INDEXES
        schema.getBucketById(record.getIdentity().getBucketId()).updateRecord(record, discardRecordAfter);

      final TransactionContext tx = getTransaction();
      tx.updateRecordInCache(record);
      if (!implicitTransaction)
        // #12472: A DELETE LATER IN THIS TRANSACTION FINDS THIS WRITE IN THE SLOT, AND MUST KNOW IT AS ITS OWN (THE COMMIT'S OWN
        // WRITES ARE NOT TRACKED, SEE trackImmediateWrite)
        tx.trackImmediateWrite(record.getIdentity());
      tx.removeImmutableRecordsOfSamePage(record.getIdentity());

      success = true;

    } finally {
      if (implicitTransaction) {
        if (success)
          wrappedDatabaseInstance.commit();
        else
          wrappedDatabaseInstance.rollback();
      }
    }
  }

  @Override
  public void deleteRecord(final Record record) {
    // the same path as the caller that counts: deleteRecordReportingVeto(), so the two cannot drift (issue #9837)
    deleteRecordReportingVeto(record);
  }

  @Override
  public boolean deleteEdgeSkippingEndpoint(final Edge edge, final RID skipEndpoint, final Vertex.DIRECTION skipDirection) {
    return executeInReadLock(() -> deleteRecordNoLock(edge, skipEndpoint, skipDirection, false));
  }

  @Override
  public boolean deleteRecordNoLock(final Record record) {
    return deleteRecordNoLock(record, null, null, false);
  }

  /**
   * Deletes a record the graph engine keeps for the edge lists of the vertices: a segment of an edge list, a stripe directory. Only the
   * graph engine calls it, when the vertex or the edge list that owns the record goes; a record named by any other caller goes through
   * {@link #deleteRecordNoLock(Record)} and is refused there while a type keeps its bucket.
   */
  public void deleteEdgeListRecord(final Record record) {
    executeInReadLock(() -> deleteRecordNoLock(record, null, null, true));
  }

  /**
   * #8984: a record this transaction read from its bucket and then finds gone at the delete was removed by a concurrent
   * transaction that committed in between (nothing else can take it: this transaction's own delete is excluded), which is the
   * conflict {@code UPDATE} and REPEATABLE_READ already report. Retrying re-reads the data and no longer sees the record.
   * Anything else keeps the not-found: a reference that was never read from the bucket (a lazy handle, a stale edge entry, a RID
   * held past a delete) names a record that is gone for good, and no retry can change that (#6572, #6586).
   * <p>
   * Limit: only an {@link ImmutableDocument} carries the read marker. A record turned into a {@code MutableDocument} by
   * {@code modify()} and then deleted keeps the not-found, since the mutable copy does not remember where it was read.
   */
  private RuntimeException asConcurrentDeleteIfReadHere(final Record record, final RecordNotFoundException e) {
    final RID rid = record.getIdentity();
    if (rid.equals(e.getRID()) && record instanceof ImmutableDocument document) {
      final TransactionContext tx = getTransaction();
      if (!tx.isDeletedInTransaction(rid) && document.wasLoadedInTransaction(tx.getBeginSequence()))
        return new ConcurrentModificationException(
            "Record " + rid + " was deleted by a concurrent transaction after it was read in this transaction. Please retry the operation",
            e);
    }
    return e;
  }

  /**
   * A delete that fails after it removed index entries or EXTERNAL values, took an edge out of a list, or deleted an edge of
   * the vertex is a half that a caller who handles the failure must not commit. The half is counted as a write, so the delete
   * of the vertex that asked for this one sees it: that delete refuses the commit, or goes on where it repairs a damaged
   * vertex and leaves the edge behind.
   */
  private void failedInDelete(final Record record, final long writesBefore, final boolean cleaned, final boolean ofVertex,
      final Throwable e) {
    final TransactionContext tx = getTransaction();
    if (cleaned)
      tx.countCompletedRecordWrite();
    if (!ofVertex && tx.getCompletedRecordWrites() != writesBefore)
      tx.failedHalfway("deleting " + (record instanceof Vertex ? "vertex " : record instanceof Edge ? "edge " : "record ") + record.getIdentity(), e);
  }

  /**
   * @param skipEdgeEndpoint when {@code record} is an edge, the endpoint vertex whose edge list must NOT be
   *                         touched by the disconnection (#5760, see
   *                         {@link #deleteEdgeSkippingEndpoint(Edge, RID, Vertex.DIRECTION)}). Ignored for any other
   *                         record type, and always {@code null} on the ordinary delete path.
   * @param skipEdgeDirection  the one list of {@code skipEdgeEndpoint} to leave alone, {@code null} for both of them
   * @param byTheGraphEngine   whether the graph engine is removing the storage of an edge list ({@link #deleteEdgeListRecord(Record)})
   */
  private boolean deleteRecordNoLock(final Record record, final RID skipEdgeEndpoint,
      final Vertex.DIRECTION skipEdgeDirection, final boolean byTheGraphEngine) {
    markModified();
    if (record.getIdentity() == null)
      throw new IllegalArgumentException("Cannot delete a non persistent record");
    if (record.getIdentity().getBucketId() > RID.MAX_LINK_BUCKET)
      throw DatabaseLinks.readOnly("Deleting", record.getIdentity());

    // THE STORAGE OF AN EDGE LIST IS REMOVED BY THE GRAPH ENGINE, WITH THE VERTEX OR THE EDGE LIST THAT OWNS IT. Named by a caller it is refused: the
    // grants of its bucket are those of the vertex type, which say nothing of the edge types the list holds. A bucket no type keeps any more
    // (issue #11335) is cleaned up record by record, as any other
    if (!byTheGraphEngine && (record instanceof MutableEdgeSegment || record instanceof StripeDirectory)) {
      final DocumentType keptBy = schema.getInvolvedTypeByBucketId(record.getIdentity().getBucketId());
      if (keptBy != null)
        throw new InvalidArgumentException("Cannot delete the record " + record.getIdentity() + ": it belongs to the edge lists of the type '"
            + keptBy.getName() + "'. Delete the vertices or the edges instead");
    }

    // AN EDGE RECORD THIS TRANSACTION ALREADY DELETED IS NOT DELETED A SECOND TIME (issue #12253). GraphEngine.deleteEdge ignores
    // the not-found of its physical delete, so the -1 folded below would drift the persisted record count behind count(*) and the
    // listeners and the index cleanup would run again. A vertex and a document already answer a second delete with their
    // not-found. A lightweight edge owns no record, so there is nothing to check for it
    if (record instanceof Edge && record.getIdentity().getPosition() >= 0 && getTransactionIfExists() instanceof TransactionContext tx
        && tx.isDeletedInTransaction(record.getIdentity()))
      throw new RecordNotFoundException("Record " + record.getIdentity() + " not found", record.getIdentity());

    if (mode == ComponentFile.MODE.READ_ONLY)
      throw new DatabaseIsReadOnlyException("Cannot delete record " + record.getIdentity());
    ReadOnlyScope.checkWrite("delete record " + record.getIdentity());

    useCurrentTypeOf(record);

    // only the refresh of a materialized view or a continuous aggregate writes its backing type (issue #11020)
    schema.checkBackingTypeWrite(record.getIdentity().getBucketId(), "delete from");

    // REFUSE UP FRONT (issue #9305). LocalBucket.deleteRecord checks DELETE_RECORD too, but it is the LAST thing a delete
    // does: by then the index entries, the EXTERNAL values and the edges are already gone, and a caller that owns its
    // transaction and carries on after the refusal would commit that half-applied delete.
    //
    // Unconditional, record-less RIDs included (issue #9619): a lightweight edge owns no slot, so LocalBucket.deleteRecord
    // never runs for it and THIS is the only place its DELETE_RECORD grant can be enforced. Its LightEdgeRID carries the
    // edge type's first bucket id, the file id the grant array is keyed on, and every bucket of a type carries the same
    // access array, so the first bucket answers for the type.
    checkPermissionsOnFile(schema.getBucketById(record.getIdentity().getBucketId()).getFileId(),
        SecurityDatabaseUser.ACCESS.DELETE_RECORD);

    // A RECORD THE USER MAY NOT READ DOES NOT EXIST FOR THEM: IT IS NOT DELETED EITHER (the rule of an update)
    if (record instanceof Document document && record.getIdentity().getPosition() >= 0)
      enforceReadRuleOnWrite(document);

    // INVOKE EVENT CALLBACKS. This is the ONE place the delete listeners are dispatched from: every caller, the
    // asynchronous delete task included, reaches the listeners through here (issue #7003).
    if (!events.onBeforeDelete(record))
      return false;
    // A RECORD OF A BUCKET NO TYPE OWNS ANY MORE HAS NO TYPE, HENCE NO LISTENER OF ONE: DELETING IT IS HOW THE BUCKET IS CLEANED UP
    // (ISSUE #11335)
    if (record instanceof Document document && document.getType() instanceof LocalDocumentType type)
      if (!type.fireBeforeDelete(record))
        return false;

    boolean success = false;
    final boolean implicitTransaction = checkTransactionIsActive(autoTransaction);

    try {
      final LocalBucket bucket = schema.getBucketById(record.getIdentity().getBucketId());

      // Set only when the index-cleanup read confirmed a structurally broken multi-page chain (below): the physical
      // removal must then also use the force path, otherwise deleteRecordInternal would re-hit the broken link and throw
      // the #4932 retry signal, leaving the record undeletable. Scoped to the exact record the caller asked to delete.
      boolean forceBrokenChainDelete = false;
      final boolean tolerateBrokenChain = configuration.getValueAsBoolean(GlobalConfiguration.DELETE_TOLERATE_BROKEN_CHAIN);

      final long writesBefore = getTransaction().getCompletedRecordWrites();
      // the edge goes because its vertex does: that delete says what a failure means
      final boolean ofVertex = skipEdgeEndpoint != null && skipEdgeDirection == null;
      // whether index entries or EXTERNAL values are gone
      boolean cleaned = false;
      if (record instanceof Document document) {
        try {
          // #11733: the entries to remove are those the index holds for the record now, not those of the values the caller's
          // object carries. A concurrent commit may have changed the record since it was read, and this transaction may have
          // moved the index forward with an update saved before the delete, or assigned a property it never saved
          final Document current = storedImageForCleanup(bucket, document);
          final Document indexed = getTransaction().getLastIndexedSnapshot(document.getIdentity());
          cleaned = indexer.deleteDocument(indexed != null ? indexed : current);
          // Cascade-delete EXTERNAL property values living in paired external buckets. This must run BEFORE the primary
          // record is deleted, so the buffer is still readable. Both deletes ride the same transaction.
          cleaned |= cascadeDeleteExternalValues(current, false);
        } catch (final SerializationException | NegativeArraySizeException | BufferUnderflowException
                       | IndexOutOfBoundsException | IllegalArgumentException e) {
          // The record buffer is corrupted (e.g. written by a version affected by issue #4319 in HA), so its indexed
          // keys and EXTERNAL pointers cannot be read for cleanup. A malformed buffer surfaces as one of a small family
          // of exceptions depending on which field decodes wrong: out-of-range length (SerializationException /
          // NegativeArraySizeException), a content offset past the end (IllegalArgumentException "Invalid position"), or
          // a truncated read (BufferUnderflowException / IndexOutOfBoundsException) - see issues #4420 and #4432.
          // Proceed with the physical deletion anyway so the stuck record can finally be removed; leftover index/external
          // entries are best-effort and a database check can repair them afterwards.
          LogManager.instance().log(this, Level.WARNING,
              "Cannot read record %s for index/external cleanup on delete (corrupted buffer): %s. Deleting the record anyway; "
                  + "run a database check to repair any dangling index entries.", record.getIdentity(), e.getMessage());
        } catch (final SecurityException e) {
          // A user that is refused on the paired external bucket: the index entries are already gone (issue #9305)
          doomAfterRefusedDelete(record, e);
          throw e;
        } catch (final BrokenChunkChainException e) {
          // The loader itself confirmed the chunk chain is structurally broken (#6258), so there is nothing left to
          // disambiguate here: the body cannot be assembled and never will be. Same tolerant path as the branch below,
          // minus the structural probe that branch has to run because a ConcurrentModificationException does not say
          // which of the two problems it is. Still gated on the opt-in: forcing through is an admin decision either way.
          if (!tolerateBrokenChain) {
            failedInDelete(record, writesBefore, cleaned, ofVertex, e);
            throw e;
          }
          forceBrokenChainDelete = true;
          logBrokenChainForceDelete(record.getIdentity(), e);
        } catch (final RuntimeException | Error e) {
          failedInDelete(record, writesBefore, cleaned, ofVertex, e);
          throw e;
        }
        // NO ConcurrentModificationException ARM, AND ITS REMOVAL IS THE POINT (#6282). It used to re-walk the chain
        // with isChunkChainBroken and force the delete through when that walk agreed. That probe asks a STRICTLY
        // WEAKER question than the one the loader has already answered above: it walks the newest committed image
        // and stops there, where loadMultiPageRecord walks the same image AND proves the chunks this read consumed
        // are still byte-for-byte the ones it holds - which is what rules out a chain caught half-published. So a
        // CME arriving here is the loader saying "I could not confirm it", and overruling that with the weaker
        // walk is how a HEALTHY record whose commit was mid-publication gets force-deleted with its index cleanup
        // skipped. Propagate instead: the retry machinery re-runs the DELETE, and a record that really is corrupt
        // comes back as BrokenChunkChainException on an attempt that is not racing a publication.
      }

      try {
        if (record instanceof Edge edge) {
          if (!graphEngine.deleteEdge(edge, skipEdgeEndpoint, skipEdgeDirection))
            // THE EDGE RECORD WAS NOT THERE TO REMOVE (issue #13190): A HANDLE LOADED BY AN EARLIER TRANSACTION, OF AN EDGE A TRANSACTION
            // THAT COMMITTED SINCE DELETED. The same not-found a vertex or a document answers, and the one this transaction's own second
            // delete answers above (issue #12253), raised before the delete is counted or reported to the listeners. Normally refused
            // before any write by storedImageForCleanup: this is the backstop that keeps the counter right whatever reaches here
            throw new RecordNotFoundException("Record " + record.getIdentity() + " not found", record.getIdentity());
        } else if (record instanceof Vertex) {
          try {
            graphEngine.deleteVertex((VertexInternal) record, forceBrokenChainDelete);
          } catch (final BrokenChunkChainException e) {
            // The record body could not be assembled to reach the vertex's edge lists, and the loader has already
            // confirmed why (#6258): no structural probe needed, only the opt-in and the guard against re-forcing a
            // delete that was already forced.
            if (!tolerateBrokenChain || forceBrokenChainDelete)
              throw e;
            logBrokenChainForcePhysicalDelete(record.getIdentity(), e);
            graphEngine.deleteVertex((VertexInternal) record, true);
          }
          // NO ConcurrentModificationException ARM: see the index-cleanup branch above (#6282). Both sources of a CME
          // here have already asked the stronger question and declined to confirm - the loader for the read of the
          // edge lists, deleteRecordInternal for the physical free - so the answer is a retry, not a force.
        } else {
          try {
            bucket.deleteRecord(record.getIdentity(), forceBrokenChainDelete);
          } catch (final BrokenChunkChainException e) {
            // THE ARM #6258 LEFT OUT AS DEAD CODE, LIVE SINCE #6282: deleteRecordInternal walks the chunk chain itself
            // and never loads the record, so it used to report a break as the #4932 retry signal and this branch had
            // to walk the chain a second time to find out which of the two it was holding. It now confirms the break
            // against the newest committed image and says so, exactly as the loader does for the vertex branch above.
            if (!tolerateBrokenChain || forceBrokenChainDelete)
              throw e;
            logBrokenChainForcePhysicalDelete(record.getIdentity(), e);
            bucket.deleteRecord(record.getIdentity(), true);
          }
          // NO ConcurrentModificationException ARM: see the index-cleanup branch above (#6282). deleteRecordInternal
          // raises this only for a break its own confirmation could NOT prove - a chain caught mid-publication, or one
          // that broke somewhere else in the committed image - and for the ordinary page conflicts of a busy bucket.
          // Every one of those is answered by retrying, none of them by deleting.
        }
      } catch (final RecordNotFoundException e) {
        // nothing of the record itself was missing where edges of the vertex were deleted before it. Entries cleaned for a record that
        // is gone are no half, hence not counted here
        failedInDelete(record, writesBefore, false, ofVertex, e);
        throw asConcurrentDeleteIfReadHere(record, e);
      } catch (final RecordVetoedException e) {
        // A LISTENER REFUSED THE DELETE OF AN EDGE OF THIS VERTEX (issue #14696), so the vertex stays. Its index entries and EXTERNAL
        // values are already gone, and so are the edges deleted before the refused one, whose entries the vertex's own lists still
        // hold. The write counter sees only those edges, so it cannot tell whether the delete changed anything: a direct call, which
        // has no savepoint to take the delete back to, refuses the commit of the transaction, as a refusal on a bucket reached late
        // does (#9305). A statement is taken back to its savepoint by the layer that runs it when it fails with this; one that goes
        // on (a function that catches the refusal) or that cannot be taken back exactly is refused its commit when it ends
        final TransactionContext tx = getTransaction();
        final StatementSavepoint statement = tx.getActiveStatement();
        if (statement == null)
          doomAfterRefusedDelete(record, e);
        else if (statement.hasChanges())
          statement.nestedStatementFailed(e);
        throw e;
      } catch (final SecurityException e) {
        // The up-front check above covers the record's own bucket; this refusal came from a bucket reached only after the
        // delete had started (the edges of a vertex, say), so index entries, external values or links are already gone and
        // nothing undoes them. Make the commit fail rather than let a caller that goes on publish the half-applied delete
        // (issue #9305).
        doomAfterRefusedDelete(record, e);
        throw e;
      } catch (final RuntimeException | Error e) {
        failedInDelete(record, writesBefore, cleaned, ofVertex, e);
        throw e;
      }

      success = true;
      stats.deleteRecord.incrementAndGet();

      // COUNTED BEFORE THE LISTENERS THAT RUN ONCE THE DELETE IS APPLIED, as a create and an update are: a listener that fails leaves a
      // delete in the transaction, and the guard of a failed statement (issues #10194, #10346) has to see it
      final TransactionContext transaction = getTransaction();
      transaction.countCompletedRecordWrite();
      if (DeferredExistenceChecks.anyScopeArmed())
        DeferredExistenceChecks.deleteCounted(this, record.getIdentity());
      if (record.getIdentity().getPosition() >= 0)
        // A record-less RID (a lightweight edge) never allocated a record in the bucket, so there is nothing to
        // subtract. Folding a -1 anyway drifts the cached counter behind count(*), and the drift is persisted in
        // statistics.json, so it survives a reopen.
        transaction.updateBucketRecordDelta(bucket.getFileId(), -1);

      // INVOKE EVENT CALLBACKS
      events.onAfterDelete(record);
      if (record instanceof Document document && document.getType() instanceof LocalDocumentType type)
        type.fireAfterDelete(record);

    } finally {
      if (implicitTransaction) {
        if (success)
          wrappedDatabaseInstance.commit();
        else
          wrappedDatabaseInstance.rollback();
      }
    }
    return true;
  }

  private void doomAfterRefusedDelete(final Record record, final RuntimeException e) {
    getTransaction().setRollbackOnly("delete of " + record.getIdentity() + " was refused after it had started: " + e.getMessage());
  }

  /**
   * The stored image of {@code document}, the one its delete removes the index entries and the EXTERNAL values of (issue
   * #11733). Not the object the caller holds, for two reasons.
   * <p>
   * Under READ_COMMITTED a record read, then changed by a transaction that commits before the delete reaches it, still holds
   * the values it was read with. Cleaning up with those removes the entries the concurrent change already replaced and keeps
   * the ones it added, now naming a record that is gone; once the RID is reused, an indexed lookup returns a record holding
   * another value. The page is pinned here, as an update pins it (#6950), and with it the page of the content a placeholder
   * points to ({@code LocalBucket.pinRecordForDelete}), so the commit-time version check covers what is compared now, and when
   * the record's slot no longer holds the image the record was read with, the cleanup reads the slot.
   * <p>
   * When the difference is a concurrent transaction's, the delete is refused with the retryable
   * {@link ConcurrentModificationException} an update gets in the same position (#6950), instead of removing whatever sits at the
   * RID now (issue #12472): a record deleted and its RID reused by an insert would lose the unrelated new record, and a
   * {@code DELETE ... WHERE} would remove a record a concurrent update made stop matching the predicate. The retry reads again and
   * decides again. See {@link #isChangedByAnotherTransaction} for the changes that are the transaction's own and are not refused.
   * Known limit, inherent to comparing images: a reused RID whose new record is byte for byte the old one (same type, same
   * properties, and for a vertex the same edge-list heads) cannot be told from the record read, and is deleted. The heads of a
   * vertex are compared with the rest: a vertex whose head moved since the read is refused anyway by
   * {@code GraphEngine.deleteVertex}, which walks the heads the caller holds and then checks them against the record.
   * <p>
   * The slot is read without the READ_RECORD check
   * a user read takes and without the before-read events: the delete was granted, and the image only tells the delete which
   * entries to remove, so a listener hiding the record must not send the cleanup back to the image the caller read.
   * <p>
   * And a {@link MutableDocument} answers a property with the value assigned to it, saved or not, while the index was written
   * from what was saved: for one with a pending change the image is an immutable record over its buffer, which a deferred update
   * leaves alone until the commit. The same resolution {@code GraphEngine.indexedImageOf} applies to a moved edge. The caller
   * asks the transaction's last indexed snapshot first, for the index only: an update saved earlier in this transaction moved
   * the index past the stored image.
   * <p>
   * A record that was never loaded has no image to compare: it is read from the slot once the page is pinned, instead of
   * loading itself, unpinned, when the cleanup asks its properties. Nothing is refused for it either: its caller decided on a RID,
   * not on content, and the RID still names a record.
   * <p>
   * The image the slot is compared with is the stored one, which is not always the buffer of the record: when an after-read listener
   * handed back other content than the stored one (a decryption), the record answers that content and its buffer holds it, so the slot
   * differed from the record with no other transaction involved, and every delete of it was refused (issue #12579). Such a record
   * keeps the image it was read as ({@link BaseRecord#getStoredBuffer()}), which is what is compared, and what the cleanup reads the
   * entries to remove from: the listener may have rewritten an indexed property, and the index holds the stored value. A record a
   * listener filtered away holds no content at all, and is read from the slot like one that was never loaded.
   * <p>
   * The record that is neither changed in its slot nor pending costs the pin, which its delete takes anyway a few lines later,
   * and one comparison in place: nothing is allocated for it.
   */
  private Document storedImageForCleanup(final LocalBucket bucket, final Document document) {
    final RID rid = document.getIdentity();
    if (rid == null || rid.getPosition() < 0 || !(document instanceof BaseRecord base))
      return document;
    // A RECORD A READ RULE MASKED ANSWERS ITS HIDDEN PROPERTIES AS ABSENT, WHICH WOULD LEAVE THEIR INDEX ENTRIES AND EXTERNAL VALUES
    // BEHIND: THE CLEANUP READS WHAT THE SLOT HOLDS
    if (document instanceof ImmutableDocument immutable && immutable.hasHiddenProperties()
        || document instanceof MutableDocument mutable && mutable.hasHiddenProperties()) {
      final Document whole = storedOriginal(rid);
      if (whole != null)
        return whole;
    }
    // THE STORED IMAGE, NOT THE CONTENT AN AFTER-READ LISTENER RETURNED FOR IT (ISSUE #12579): THE SLOT NEVER HELD THAT, SO THE RECORD
    // WOULD BE REFUSED AS CHANGED BY A CONCURRENT TRANSACTION ON EVERY ATTEMPT
    final Binary readImage = base.getStoredBuffer();

    // A RECORD WITH NO BUFFER WAS NOT LOADED YET (lookupByRID(rid, false)): LEFT TO LOAD ITSELF WHEN THE CLEANUP ASKS ITS PROPERTIES,
    // IT WOULD BE READ BEFORE ITS PAGE IS PINNED, WITH THE SAME WINDOW FOR A CONCURRENT COMMIT. IT IS READ FROM THE SLOT, PINNED
    final boolean readSlot;
    try {
      final MutablePage page = bucket.pinRecordForDelete(rid);
      // AN EDGE THAT IS NO LONGER THERE IS REFUSED HERE, BEFORE ITS INDEX ENTRIES, ITS EXTERNAL VALUES AND THE ENTRIES OF ITS
      // ENDPOINTS ARE CLEANED UP FROM THE IMAGE THE HANDLE CARRIES (issue #13190): A HANDLE LOADED BY AN EARLIER TRANSACTION, OF AN
      // EDGE A TRANSACTION THAT COMMITTED SINCE DELETED. A CALLER THAT CATCHES THE NOT-FOUND AND COMMITS KEEPS NONE OF THOSE WRITES,
      // AND THE EXTERNAL RECORDS THE STALE IMAGE NAMES MAY ALREADY HOLD THE VALUES OF ANOTHER RECORD
      if (page != null && document instanceof Edge && bucket.holdsNoRecordAt(rid, page))
        throw asConcurrentDeleteIfReadHere(document, new RecordNotFoundException("Record " + rid + " not found", rid));
      readSlot = page != null && (readImage == null || bucket.hasRecordChangedSinceRead(rid, page, readImage));
    } catch (final IOException e) {
      throw new DatabaseOperationException("Error on delete the record " + rid, e);
    }

    final Binary stored;
    if (readSlot) {
      final Binary current;
      try {
        current = bucket.getRecordWithoutEvents(rid);
      } catch (final RecordNotFoundException e) {
        // THE DELETE ITSELF REPORTS IT, AS THE CONCURRENT DELETE IT IS WHEN THE RECORD WAS READ IN THIS TRANSACTION
        return document;
      }
      if (current == null)
        // A concurrent transaction deleted the record: the version check fails this delete at commit
        return document;
      if (readImage != null && isChangedByAnotherTransaction(rid, readImage, current))
        // #12472: THE SLOT HOLDS ANOTHER RECORD, OR THE SAME ONE CHANGED, AND THE CHANGE IS NOT THIS TRANSACTION'S: THE DELETE WAS
        // DECIDED ON A RECORD THAT IS NO LONGER THERE. NOTHING HAS BEEN WRITTEN YET, SO THE REFUSAL LEAVES NOTHING HALF-APPLIED
        throw new ConcurrentModificationException("Record " + rid + " was modified by a concurrent transaction between its read "
            + "and its delete. Please retry the operation");
      // THE COPY DETACHES THE IMAGE FROM A PAGE THAT CHANGED UNDER THE CALLER'S; A RECORD READ HERE FIRST IS A VIEW, AS ANY READ IS
      stored = readImage == null ? current : current.copyOfContent();
    } else if (readImage != null && ((document instanceof MutableDocument mutable && mutable.isDirty())
        || base.isContentRewrittenByListener())) {
      // A RECORD A LISTENER REWROTE ANSWERS WHAT THE LISTENER RETURNED, WHICH IS NOT WHAT THE INDEXES AND THE EXTERNAL VALUES WERE
      // WRITTEN FROM: THE STORED IMAGE IS (ISSUE #12579)
      readImage.rewind();
      stored = readImage;
    } else
      return document;

    return (Document) recordFactory.newImmutableRecord(wrappedDatabaseInstance, schema.getTypeByBucketId(rid.getBucketId()), rid,
        stored, null);
  }

  /**
   * Whether the record a delete is about to remove is no longer, byte for byte, the image the caller read, because of a
   * transaction other than this one (issue #12472). Asked only once the slot was found to differ, so the record that is still the
   * one read pays nothing for it.
   * <p>
   * The images are compared again here, whole, because {@code LocalBucket.hasRecordChangedSinceRead} also answers "changed" for an
   * off-page record it could not assemble (a chain caught moving, or broken): only a difference between two images that were both
   * read is a refusal, and a chain that cannot be read keeps the path that reports it (#6258).
   * <p>
   * A slot this transaction wrote itself is the transaction's own business: an insert is written to its page at once, and so is a
   * write of the asynchronous executor, so the slot can differ from an image read before that write with no concurrent transaction
   * involved, and refusing it would fail every retry the same way. A concurrent change committed before such a write was refused by
   * the write itself ({@code TransactionContext.checkRecordIsStillTheOneRead}), and one committed after it fails the commit-time
   * version check of the page the write holds. Every other write of the transaction is deferred to the commit and leaves the slot
   * alone, so it never explains a difference: a record the transaction updated, or gave an edge, is refused like any other when the
   * object deleted was read before a concurrent change (the update itself may have been computed from a newer read, or queued for
   * the commit-time merge of the edge-list heads, #11498).
   */
  private boolean isChangedByAnotherTransaction(final RID rid, final Binary readImage, final Binary current) {
    final int size = current.size();
    if (size == readImage.size() && readImage.isSameRegionAs(0, current, 0, size))
      return false;
    return !getTransaction().isSlotWrittenInTransaction(rid);
  }

  /** The INDEX/EXTERNAL cleanup could not read the record, so the delete proceeds without it. */
  private void logBrokenChainForceDelete(final RID rid, final Exception e) {
    LogManager.instance().log(this, Level.WARNING,
        "Cannot read record %s for index/external cleanup on delete (broken multi-page chunk chain): %s. Deleting the "
            + "record anyway; run a database check to repair any dangling index entries.", rid, e.getMessage());
  }

  /**
   * The PHYSICAL removal could not read the record - a vertex's edge lists, or the chunks to free. A different stage
   * from the index cleanup above, leaving different things behind, so it says so instead of reusing that message:
   * an operator running with {@code DELETE_TOLERATE_BROKEN_CHAIN} on was told to look for dangling index entries
   * when what survived was edges and orphaned chunks (code review on #6258).
   */
  private void logBrokenChainForcePhysicalDelete(final RID rid, final Exception e) {
    LogManager.instance().log(this, Level.WARNING,
        "Cannot read record %s to remove it physically (broken multi-page chunk chain): %s. Deleting it anyway; the "
            + "chunks it can no longer reach, and any edge left pointing at it, are repaired by a database check.",
        rid, e.getMessage());
  }

  /**
   * Deletes all external-bucket records referenced by the given document's TYPE_EXTERNAL property pointers, in the same
   * transaction as the primary delete. No-op if the type that owns the record's bucket never had paired external buckets
   * or the document was not loaded with a buffer.
   *
   * @param retract true when the engine undoes its own write (a refused create): the external records are retracted
   *                without the user-delete permission check, like the primary body (issue #8922)
   * @return whether an external record was deleted
   */
  private boolean cascadeDeleteExternalValues(final Document document, final boolean retract) {
    // No hasExternalProperties() pre-gate (#9683): it is false between setExternal(false) and REBUILD TYPE, and wrong for a
    // record a polymorphic scan tagged with its parent type. findExistingExternalRids gates on the bucket owner instead.
    final Map<String, RID> externalRids = serializer.findExistingExternalRids(this, document);
    RuntimeException failure = null;
    boolean deleted = false;
    for (final RID extRid : externalRids.values()) {
      final LocalBucket externalBucket = schema.getBucketById(extRid.getBucketId(), false);
      if (externalBucket != null) {
        try {
          if (retract)
            externalBucket.retractRecord(extRid);
          else
            externalBucket.deleteRecord(extRid);
          deleted = true;
          getTransaction().trackExternalValueWrite(extRid);
        } catch (final RuntimeException e) {
          // A retraction takes back as many external records as it can, so one failure does not strand the others
          if (!retract) {
            if (deleted)
              // a part of the values is gone, see failedInDelete
              getTransaction().countCompletedRecordWrite();
            throw e;
          }
          if (failure == null)
            failure = e;
          else
            failure.addSuppressed(e);
          continue;
        } catch (final Error e) {
          if (!retract && deleted)
            getTransaction().countCompletedRecordWrite();
          throw e;
        }
        // Keep the external bucket's count consistent (mirrors the +1 in BinarySerializer.writeExternalPropertyValue).
        getTransaction().updateBucketRecordDelta(externalBucket.getFileId(), -1);
      }
    }
    if (failure != null)
      throw failure;
    return deleted;
  }

  @Override
  public boolean isTransactionActive() {
    final Transaction tx = getTransactionIfExists();
    return tx != null && tx.isActive();
  }

  @Override
  public LocalTransactionExplicitLock acquireLock() {
    checkTransactionIsActive(false);
    return getTransaction().lock();
  }

  @Override
  public void transaction(final TransactionScope txBlock) {
    transaction(txBlock, true, configuration.getValueAsInteger(GlobalConfiguration.TX_RETRIES), null, null);
  }

  @Override
  public boolean transaction(final TransactionScope txBlock, final boolean joinCurrentTx) {
    return transaction(txBlock, joinCurrentTx, configuration.getValueAsInteger(GlobalConfiguration.TX_RETRIES), null,
        null);
  }

  @Override
  public boolean transaction(final TransactionScope txBlock, final boolean joinCurrentTx, final int attempts) {
    return transaction(txBlock, joinCurrentTx, attempts, null, null);
  }

  @Override
  public boolean transaction(final TransactionScope txBlock, final boolean joinCurrentTx, final int attempts,
      final OkCallback ok,
      final ErrorCallback error) {
    if (txBlock == null)
      throw new IllegalArgumentException("Transaction block is null");

    // The outermost call owns the RetryScope, which outlives the rollbacks between its attempts (issue #9322)
    // A thread that never touched this database has no context yet: begin() creates it on first use, so it is created here
    // instead, or the first retried call of the thread would run without a scope
    final DatabaseContext.DatabaseContextTL existing = DatabaseContext.INSTANCE.getContextIfExists(databasePath);
    final DatabaseContext.DatabaseContextTL context = existing != null ? existing : DatabaseContext.INSTANCE.init(this);
    context.enterRetryScope();
    try {
      return transactionWithRetries(txBlock, joinCurrentTx, attempts, ok, error, context);
    } finally {
      context.exitRetryScope();
    }
  }

  private boolean transactionWithRetries(final TransactionScope txBlock, final boolean joinCurrentTx, int attempts,
      final OkCallback ok, final ErrorCallback error, final DatabaseContext.DatabaseContextTL context) {

    ArcadeDBException lastException = null;

    // Where this call's slots begin, so each of its own retries meets the slots its first attempt filled
    final int retryScopeBase = context != null ? context.retryScopeCursor() : 0;

    if (attempts < 1)
      attempts = 1;

    final int retryDelay = configuration.getValueAsInteger(GlobalConfiguration.TX_RETRY_DELAY);
    final int retryDelayBase = configuration.getValueAsInteger(GlobalConfiguration.TX_RETRY_DELAY_BASE);

    final TransactionRetryPolicy retryPolicy = TransactionRetryPolicy.onThisNode();

    // #10135: how many transaction levels belong to the CALLER. On failure only the levels above it are rolled back.
    // Sampled once: every failed attempt rolls back to exactly this depth, so it is the same before each attempt
    final int callerLevels = activeTransactionLevels();

    for (int retry = 0; retry < attempts; ++retry) {
      boolean createdNewTx = true;

      if (retry > 0 && context != null)
        context.restoreRetryScopeCursor(retryScopeBase);

      // Declared OUTSIDE the try so the catch can read them; sampled just after begin(), so they refer to the
      // transaction this attempt's block actually runs in. See the guard in the catch below (#7916).
      TransactionContext txAtStart = null;
      long commitCountAtStart = 0;

      try {
        if (joinCurrentTx && callerLevels > 0)
          createdNewTx = false;
        else
          wrappedDatabaseInstance.begin();

        txAtStart = wrappedDatabaseInstance.getTransactionIfExists();
        commitCountAtStart = txAtStart != null ? txAtStart.getCommitCount() : 0;

        txBlock.execute();

        if (createdNewTx && wrappedDatabaseInstance.isTransactionActive())
          wrappedDatabaseInstance.commit();

        if (ok != null)
          ok.call();

        // OK
        return createdNewTx;

      } catch (final NeedRetryException | DuplicatedKeyException e) {
        // #661: when we joined a transaction owned by the caller (createdNewTx == false) we must NOT retry
        // here. Retrying would roll back the caller's outer transaction - discarding work the caller did
        // before this call and resetting the RID of any records it created to null (surfacing later as
        // "Target vertex is not persistent" when a stale, now-unsaved record reference is reused) - and
        // re-running the block against the same conflicted state cannot succeed anyway. Propagate the
        // exception so the real transaction owner retries the whole logical unit with fresh bindings.
        if (!createdNewTx) {
          // A level the block opened itself and left open is not the caller's: take it back, keep the caller's (#10135)
          rollbackLevelsAbove(callerLevels);
          // The caller may be no retry loop of ours, but its own code or a client: a block that committed part of its work
          // does not reach it as a retryable conflict either (#13251)
          if (TransactionContext.isPartiallyCommitted(txAtStart, commitCountAtStart))
            throw TransactionContext.notReplayable(e, "Transaction block", txAtStart, commitCountAtStart);
          throw e;
        }

        // RETRY
        lastException = e;
        // Back to the caller's depth, including a level the block began and left open, so the next attempt starts
        // from the same state as this one (#10135)
        rollbackLevelsAbove(callerLevels);

        // Decided before the error callback runs, so the callback is told the failure the caller is (#13251)
        final boolean partiallyCommitted = TransactionContext.isPartiallyCommitted(txAtStart, commitCountAtStart);
        final ArcadeDBException failure = partiallyCommitted ? TransactionContext.notReplayable(e, "Transaction block", txAtStart, commitCountAtStart) : e;

        if (error != null)
          error.call(failure);

        // #7916: a block that already published part of its work cannot be re-run - the rollback above could not
        // take that part back, and a second pass would apply it twice and then report clean success. The commit
        // came from a statement with an explicit batch boundary (UPDATE/DELETE/MOVE VERTEX ... BATCH n), which
        // re-begins straight after, so isTransactionActive() alone cannot see it. The conflict goes to the
        // caller, who is the only one who knows how to compensate for the half that stands. Not as the retryable conflict
        // it is, which every layer above would retry anyway (#13251)
        if (partiallyCommitted) {
          LogManager.instance().log(this, Level.WARNING,
              "Transaction block on database '%s' committed part of its work before failing (a statement with a BATCH "
                  + "boundary, a Cypher CALL IN TRANSACTIONS, a write forwarded to the leader, or a schema change): NOT retrying, because replaying it would apply the "
                  + "already durable half a second time. Propagating %s to the caller",
              null, name, e.getClass().getSimpleName());
          throw failure;
        }

        // #9995: a refusal this node repeats until something outside it changes - a follower refusing leader-only work
        // and naming the leader - fails every attempt the same way, so the caller gets it now instead of after every
        // retry delay. #4959: a genuine duplicate is deterministic and fails identically on every attempt, so each
        // duplicated key gets one retry, which covers the only nondeterministic case: racing a COMMIT that lands between
        // attempts (#5061: a transient duplicate from an in-flight sibling transaction is unreachable - checkUniqueIndexKeys
        // reads committed pages plus THIS transaction's own overlay). Both rules live in TransactionRetryPolicy, shared by
        // every retry loop (#10759)
        if (!retryPolicy.mayRetry(e))
          throw e;

        if (retry < attempts - 1)
          delayBetweenRetries(retry, retryDelayBase, retryDelay);

      } catch (final Throwable e) {
        // #10135: the same ownership rule as the arm above. A call that JOINED the caller's transaction owns nothing,
        // so whatever the block threw - not only a retryable exception - must leave the caller's transaction alive with
        // its earlier work. Only the levels this call opened (its own transaction, or one the block began and left
        // open) are rolled back: rolling back the caller's would discard work done before this call, and the caller
        // would only find out at its next write ("Transaction not begun").
        rollbackLevelsAbove(callerLevels);

        if (error != null)
          error.call(e);

        throw e;
      }
    }

    // the error callback was told about each failed attempt in the retry arm above, the last one included: telling it again here
    // reported the last failure twice
    throw lastException;
  }

  /**
   * Number of active transaction levels on this thread: 0 without a transaction, otherwise the nesting depth.
   */
  private int activeTransactionLevels() {
    return wrappedDatabaseInstance.isTransactionActive() ? wrappedDatabaseInstance.getNestedTransactions() : 0;
  }

  /**
   * Rolls back the innermost transaction levels until only {@code levelsToKeep} remain active (issue #10135).
   */
  private void rollbackLevelsAbove(final int levelsToKeep) {
    int levels;
    while ((levels = activeTransactionLevels()) > levelsToKeep) {
      wrappedDatabaseInstance.rollback();
      if (activeTransactionLevels() >= levels) {
        // NO PROGRESS: STOP INSTEAD OF SPINNING ON A TRANSACTION THAT CANNOT BE ROLLED BACK
        LogManager.instance().log(this, Level.WARNING,
            "Rollback of transaction level %d on database '%s' made no progress: leaving %d level(s) active, the caller "
                + "owns %d", null, levels, name, levels, levelsToKeep);
        break;
      }
    }
  }

  @Override
  public RecordFactory getRecordFactory() {
    return recordFactory;
  }

  @Override
  public Schema getSchema() {
    checkDatabaseIsOpen();
    return schema;
  }

  @Override
  public Dictionary getDictionary() {
    // NO lastUsedOn STAMP, UNLIKE checkDatabaseIsOpen(): READING A PROPERTY OF A RECORD ALREADY LOADED IS NOT A DATABASE ACCESS, AND
    // THE LOOKUP OR QUERY THAT LOADED THE RECORD HAS STAMPED IT ALREADY
    checkOpenAndNotFenced();
    return schema.getDictionary();
  }

  @Override
  public BinarySerializer getSerializer() {
    return serializer;
  }

  /**
   * Page versions the replication log has already assigned but this node has not applied yet (issue #6965), or
   * {@code null} on a standalone database. See {@link PageVersionReservations}.
   */
  public PageVersionReservations getPageVersionReservations() {
    return pageVersionReservations;
  }

  public void setPageVersionReservations(final PageVersionReservations reservations) {
    this.pageVersionReservations = reservations;
  }

  @Override
  public PageManager getPageManager() {
    checkDatabaseIsOpen();
    return PageManager.INSTANCE;
  }

  @Override
  public MutableDocument newDocument(final String typeName) {
    if (typeName == null)
      throw new IllegalArgumentException("Type is null");

    final LocalDocumentType type = schema.getType(typeName);
    if (!type.getClass().equals(LocalDocumentType.class) && !(type instanceof LocalTimeSeriesType))
      throw new IllegalArgumentException("Cannot create a document of type '" + typeName + "' because is not a " +
          "document type");

    return new MutableDocument(wrappedDatabaseInstance, type, null);
  }

  @Override
  public MutableEmbeddedDocument newEmbeddedDocument(final EmbeddedModifier modifier, final String typeName) {
    if (typeName == null)
      throw new IllegalArgumentException("Type is null");

    final LocalDocumentType type = schema.getType(typeName);
    if (!type.getClass().equals(LocalDocumentType.class))
      throw new IllegalArgumentException(
          "Cannot create an embedded document of type '" + typeName + "' because it is a " + type.getClass().getName()
              + " instead of a document type ");

    return new MutableEmbeddedDocument(wrappedDatabaseInstance, type, modifier);
  }

  @Override
  public MutableVertex newVertex(final String typeName) {
    if (typeName == null)
      throw new IllegalArgumentException("Type is null");

    final LocalDocumentType type = schema.getType(typeName);
    if (!type.getClass().equals(LocalVertexType.class))
      throw new IllegalArgumentException("Cannot create a vertex of type '" + typeName + "' because is not a vertex " +
          "type");

    return new MutableVertex(wrappedDatabaseInstance, (VertexType) type, null);
  }

  public Edge newEdgeByKeys(final String sourceVertexType, final String[] sourceVertexKeyNames,
      final Object[] sourceVertexKeyValues, final String destinationVertexType,
      final String[] destinationVertexKeyNames,
      final Object[] destinationVertexKeyValues, final boolean createVertexIfNotExist,
      final String edgeType,
      final boolean bidirectional, final Object... properties) {
    if (sourceVertexKeyNames == null)
      throw new IllegalArgumentException("Source vertex key is null");

    if (sourceVertexKeyNames.length != sourceVertexKeyValues.length)
      throw new IllegalArgumentException("Source vertex key and value arrays have different sizes");

    if (destinationVertexKeyNames == null)
      throw new IllegalArgumentException("Destination vertex key is null");

    if (destinationVertexKeyNames.length != destinationVertexKeyValues.length)
      throw new IllegalArgumentException("Destination vertex key and value arrays have different sizes");

    final Iterator<Identifiable> v1Result = lookupByKey(sourceVertexType, sourceVertexKeyNames, sourceVertexKeyValues);

    final Vertex sourceVertex;
    if (!v1Result.hasNext()) {
      if (createVertexIfNotExist) {
        sourceVertex = newVertex(sourceVertexType);
        for (int i = 0; i < sourceVertexKeyNames.length; ++i)
          ((MutableVertex) sourceVertex).set(sourceVertexKeyNames[i], sourceVertexKeyValues[i]);
        ((MutableVertex) sourceVertex).save();
      } else
        throw new RecordNotFoundException(
            "Cannot find source vertex with key " + Arrays.toString(sourceVertexKeyNames) + "=" + Arrays.toString(
                sourceVertexKeyValues), null);
    } else
      sourceVertex = v1Result.next().getIdentity().asVertex();

    final Iterator<Identifiable> v2Result = lookupByKey(destinationVertexType, destinationVertexKeyNames,
        destinationVertexKeyValues);
    final Vertex destinationVertex;
    if (!v2Result.hasNext()) {
      if (createVertexIfNotExist) {
        destinationVertex = newVertex(destinationVertexType);
        for (int i = 0; i < destinationVertexKeyNames.length; ++i)
          ((MutableVertex) destinationVertex).set(destinationVertexKeyNames[i], destinationVertexKeyValues[i]);
        ((MutableVertex) destinationVertex).save();
      } else
        throw new RecordNotFoundException(
            "Cannot find destination vertex with key " + Arrays.toString(destinationVertexKeyNames) + "=" + Arrays.toString(
                destinationVertexKeyValues), null);
    } else
      destinationVertex = v2Result.next().getIdentity().asVertex();

    return sourceVertex.newEdge(edgeType, destinationVertex, properties);
  }

  @Deprecated
  public Edge newEdgeByKeys(final Vertex sourceVertex, final String destinationVertexType,
      final String[] destinationVertexKeyNames,
      final Object[] destinationVertexKeyValues, final boolean createVertexIfNotExist,
      final String edgeType,
      final boolean bidirectional, final Object... properties) {
    if (!bidirectional && schema.getType(edgeType) instanceof EdgeType type && type.isBidirectional())
      throw new IllegalArgumentException(GraphEngine.unidirectionalEdgeOnBidirectionalTypeMessage(edgeType));

    return newEdgeByKeys(sourceVertex, destinationVertexType, destinationVertexKeyNames, destinationVertexKeyValues,
        createVertexIfNotExist, edgeType, properties);
  }

  public Edge newEdgeByKeys(final Vertex sourceVertex, final String destinationVertexType,
      final String[] destinationVertexKeyNames,
      final Object[] destinationVertexKeyValues, final boolean createVertexIfNotExist,
      final String edgeType,
      final Object... properties) {
    if (sourceVertex == null)
      throw new IllegalArgumentException("Source vertex is null");

    if (destinationVertexKeyNames == null)
      throw new IllegalArgumentException("Destination vertex key is null");

    if (destinationVertexKeyNames.length != destinationVertexKeyValues.length)
      throw new IllegalArgumentException("Destination vertex key and value arrays have different sizes");

    final Iterator<Identifiable> v2Result = lookupByKey(destinationVertexType, destinationVertexKeyNames,
        destinationVertexKeyValues);
    final Vertex destinationVertex;
    if (!v2Result.hasNext()) {
      if (createVertexIfNotExist) {
        destinationVertex = newVertex(destinationVertexType);
        for (int i = 0; i < destinationVertexKeyNames.length; ++i)
          ((MutableVertex) destinationVertex).set(destinationVertexKeyNames[i], destinationVertexKeyValues[i]);
        ((MutableVertex) destinationVertex).save();
      } else
        throw new RecordNotFoundException(
            "Cannot find destination vertex with key " + Arrays.toString(destinationVertexKeyNames) + "=" + Arrays.toString(
                destinationVertexKeyValues), null);
    } else
      destinationVertex = v2Result.next().getIdentity().asVertex();

    return sourceVertex.newEdge(edgeType, destinationVertex, properties);
  }

  @Override
  public boolean isAutoTransaction() {
    return autoTransaction;
  }

  @Override
  public void setAutoTransaction(final boolean autoTransaction) {
    this.autoTransaction = autoTransaction;
  }

  /** See {@link DatabaseFactory#setReplicatedNode(boolean)}. */
  void setReplicatedNode(final boolean replicatedNode) {
    this.replicatedNode = replicatedNode;
  }

  /**
   * Whether this database is opened as a node of an HA cluster (issue #11240), known from the open on, before the replicated
   * wrapper is installed.
   */
  public boolean isReplicatedNode() {
    return replicatedNode;
  }

  @Override
  public FileManager getFileManager() {
    checkDatabaseIsOpen();
    return fileManager;
  }

  /**
   * The file manager with no open check, which {@link #getFileManager()} does. Three callers rely on that, so do not add one:
   * <ul>
   * <li>the page flush, which looks at the state of the database once, before it asks: it still writes the pages no WAL record
   * describes while the database is fenced for recovery, because the reopen could not replay them, and a fence that lands after that
   * look must not refuse the page either (see {@code PageManager.flushPage});</li>
   * <li>{@code Profiler.collectDatabaseStats()}, which reads {@link FileManager#getStats()} of every registered database. A
   * database stays registered until the END of its close while {@link #getFileManager()} refuses from the START of it, and a
   * check here would make every metrics snapshot taken in between throw (#15075).</li>
   * <li>the drop of a vector index of a database that is closed already, which still deletes the side files of the index.</li>
   * </ul>
   */
  public FileManager getFileManagerWhileFenced() {
    return fileManager;
  }

  @Override
  public String getName() {
    return name;
  }

  /**
   * Where a new external-property bucket is created: the override root + dbName subdir, or null if not configured. The
   * subdir prevents collisions across databases. The root is checked here, where the directory and the file are created,
   * and not only where the setting is changed: a value can reach the database's configuration another way (a
   * configuration file written before the check existed, embedded code).
   *
   * @throws SecurityException if the root lies outside the directories a database may use, see
   *                           {@link GlobalConfiguration#checkDatabaseStorageDirectory(String, String)}
   */
  public String resolveExternalBucketPath() {
    final String configured = configuredExternalBucketPath();
    if (configured == null)
      return null;
    GlobalConfiguration.EXTERNAL_PROPERTY_BUCKET_PATH.checkDatabaseStorageDirectory(configured, databasePath);
    return configured + File.separator + name;
  }

  /** The configured override root, trimmed so the directory checked is the directory used, or null if not configured. */
  private String configuredExternalBucketPath() {
    final String configured = configuration.getValueAsString(GlobalConfiguration.EXTERNAL_PROPERTY_BUCKET_PATH);
    if (configured == null || configured.isBlank())
      return null;
    return configured.trim();
  }

  /**
   * The directory the external-property buckets created by {@link #resolveExternalBucketPath()} are found in when the
   * database opens. Not refused when the root lies outside the directories a database may use, because the buckets
   * already there hold records and only reading them is at stake: no directory is created and no file is added. Such a root
   * is reported, since no new bucket can be created there.
   */
  private String externalBucketScanPath() {
    final String configured = configuredExternalBucketPath();
    if (configured == null)
      return null;
    try {
      GlobalConfiguration.EXTERNAL_PROPERTY_BUCKET_PATH.checkDatabaseStorageDirectory(configured, databasePath);
    } catch (final SecurityException e) {
      LogManager.instance().log(this, Level.WARNING,
          "Database '%s': %s. The external-property buckets already there are loaded, new ones cannot be created", null, name,
          e.getMessage());
    }
    return configured + File.separator + name;
  }

  @Override
  public ComponentFile.MODE getMode() {
    return mode;
  }

  /**
   * What {@link #commit()} and {@link #rollback()} check: the database is open and a transaction is active. Not
   * {@link #checkTransactionIsActive(boolean)}, which asserts a WRITE intent: on a read-only database it raised
   * {@code DatabaseIsReadOnlyException} before looking for a transaction, so the read transaction {@link #begin()} opens there
   * could be neither committed nor rolled back, and an idle {@code rollback()} threw instead of being the no-op
   * {@code BasicDatabase.rollback()} promises (issue #11057). A write inside that transaction is still refused where it is made.
   */
  private void checkTransactionToEnd() {
    checkDatabaseIsOpen();
    if (!isTransactionActive())
      throw new TransactionException("Transaction not begun");
  }

  @Override
  public boolean checkTransactionIsActive(final boolean createTx) {
    checkDatabaseIsOpen(true, "Cannot begin a transaction on a read only database");

    if (!isTransactionActive()) {
      if (createTx) {
        wrappedDatabaseInstance.begin();
        return true;
      }
      throw new TransactionException("Transaction not begun");
    }

    return false;
  }

  @Override
  public DocumentIndexer getIndexer() {
    return indexer;
  }

  @Override
  public QueryEngine getQueryEngine(final String language) {
    QueryEngine engine = reusableQueryEngines.get(language);
    if (engine == null) {
      engine = QueryEngineManager.getInstance().getEngine(language, this);
      if (engine.isReusable()) {
        final QueryEngine prev = reusableQueryEngines.putIfAbsent(language, engine);
        if (prev != null)
          engine = prev;
      }
    }

    return engine;
  }

  /**
   * The transaction the caller has open on this thread, or {@code null}: what a statement joins instead of owning one. Every
   * {@code command()} and {@code query()} overload carries the check built on it, see
   * {@link #takeBackFailedStatement}: a new overload has to as well. It covers what the call runs, and the engines of this
   * module run a write statement to its end inside the call; an engine whose result runs the statement while it is read (a Gremlin
   * traversal) carries the check on its result. {@link #execute} routes a script through {@code command()}.
   */
  private TransactionContext activeTransaction() {
    final TransactionContext tx = getTransactionIfExists();
    return tx != null && tx.isActive() ? tx : null;
  }

  /**
   * A statement of any language that fails inside the caller's transaction after part of its records were written leaves that part
   * behind, and a caller that catches the error and commits publishes half a statement (issues #10194, #10379). The statement is taken
   * back to its savepoint, and the transaction goes on as if it had never run (issue #10346). When the engine cannot take it back
   * exactly (see {@link StatementSavepoint}) the transaction can no longer be committed, see
   * {@link TransactionContext#refuseCommitIfWrittenSince}. It is asked here, where every engine is dispatched, so a language cannot
   * opt out by not asking, except through {@link QueryEngine#handlesItsOwnFailures}. A transaction the statement itself concluded (a
   * script's own {@code ROLLBACK}) is not touched: there is nothing of the statement left in it, and a reason set now would outlive
   * it into the next transaction of the context.
   * <p>
   * A statement run by another statement of the transaction (a function, a trigger) has no savepoint of its own: the statement that runs
   * it answers for it, see {@link StatementSavepoint#nestedStatementFailed}.
   */
  private void takeBackFailedStatement(final String language, final String query, final TransactionContext tx,
      final StatementSavepoint savepoint, final long writesBefore, final Throwable cause) {
    if (tx == null || !tx.isActive())
      return;
    // A statement that wrote nothing and changed nothing the savepoint holds leaves the transaction as it found it
    if (tx.getCompletedRecordWrites() == writesBefore && (savepoint == null || !savepoint.hasChanges()))
      return;

    // The engine is asked last: it may parse the statement again, and only a statement that wrote before it failed needs the answer.
    // This runs on the way out of the failure it reports, so it cannot throw: an engine that cannot say (a parse that fails in an
    // unexpected way, a stack that is gone) is taken to leave the statement half applied, which is the safe answer, and the failure
    // the caller sees is still the statement's own
    boolean ownFailures = false;
    try {
      ownFailures = getQueryEngine(language).handlesItsOwnFailures(query);
    } catch (final RuntimeException | Error e) {
      cause.addSuppressed(e);
    }
    if (!ownFailures)
      tx.statementFailed(savepoint, writesBefore, cause);
  }

  /**
   * Optimized overload for commands with no parameters - avoids varargs array allocation.
   */
  @Override
  public ResultSet command(final String language, final String query) {
    checkDatabaseIsOpen(true, "Cannot execute command on a read only database");
    if (ReadOnlyScope.isActive())
      return commandAsQuery(language, query, null, null, null);
    stats.commands.incrementAndGet();
    markModified();
    final TransactionContext callerTx = activeTransaction();
    final long writesBefore = callerTx != null ? callerTx.getCompletedRecordWrites() : 0L;
    final StatementSavepoint savepoint = callerTx != null ? callerTx.beginStatement() : null;
    final long start = QueryMetricsRecorder.Holder.startNanos();
    final QueryTracer.Span span = QueryTracer.Holder.begin(name, language, "command", query);
    try {
      return StoredCodeUser.keepWith(this, getQueryEngine(language).command(query, new ContextConfiguration()));
    } catch (final RuntimeException | Error e) {
      span.error(e);
      takeBackFailedStatement(language, query, callerTx, savepoint, writesBefore, e);
      throw e;
    } finally {
      span.close();
      if (callerTx != null)
        callerTx.endStatement(savepoint);
      QueryMetricsRecorder.Holder.record(start, name, language, "command");
    }
  }

  @Override
  public ResultSet command(final String language, final String query, final Object... parameters) {
    checkDatabaseIsOpen(true, "Cannot execute command on a read only database");
    if (ReadOnlyScope.isActive())
      return commandAsQuery(language, query, null, parameters, null);
    stats.commands.incrementAndGet();
    markModified();
    final TransactionContext callerTx = activeTransaction();
    final long writesBefore = callerTx != null ? callerTx.getCompletedRecordWrites() : 0L;
    final StatementSavepoint savepoint = callerTx != null ? callerTx.beginStatement() : null;
    final long start = QueryMetricsRecorder.Holder.startNanos();
    final QueryTracer.Span span = QueryTracer.Holder.begin(name, language, "command", query);
    try {
      return StoredCodeUser.keepWith(this, getQueryEngine(language).command(query, new ContextConfiguration(), parameters));
    } catch (final RuntimeException | Error e) {
      span.error(e);
      takeBackFailedStatement(language, query, callerTx, savepoint, writesBefore, e);
      throw e;
    } finally {
      span.close();
      if (callerTx != null)
        callerTx.endStatement(savepoint);
      QueryMetricsRecorder.Holder.record(start, name, language, "command");
    }
  }

  @Override
  public ResultSet command(final String language, final String query, final ContextConfiguration configuration,
      final Object... parameters) {
    checkDatabaseIsOpen(true, "Cannot execute command on a read only database");
    if (ReadOnlyScope.isActive())
      return commandAsQuery(language, query, configuration, parameters, null);
    stats.commands.incrementAndGet();
    markModified();
    final TransactionContext callerTx = activeTransaction();
    final long writesBefore = callerTx != null ? callerTx.getCompletedRecordWrites() : 0L;
    final StatementSavepoint savepoint = callerTx != null ? callerTx.beginStatement() : null;
    final long start = QueryMetricsRecorder.Holder.startNanos();
    final QueryTracer.Span span = QueryTracer.Holder.begin(name, language, "command", query);
    try {
      return StoredCodeUser.keepWith(this, getQueryEngine(language).command(query, configuration, parameters));
    } catch (final RuntimeException | Error e) {
      span.error(e);
      takeBackFailedStatement(language, query, callerTx, savepoint, writesBefore, e);
      throw e;
    } finally {
      span.close();
      if (callerTx != null)
        callerTx.endStatement(savepoint);
      QueryMetricsRecorder.Holder.record(start, name, language, "command");
    }
  }

  @Override
  public ResultSet command(final String language, final String query, final Map<String, Object> parameters) {
    return command(language, query, new ContextConfiguration(), parameters);
  }

  @Override
  public ResultSet command(final String language, final String query, final ContextConfiguration configuration,
      final Map<String, Object> parameters) {
    checkDatabaseIsOpen(true, "Cannot execute command on a read only database");
    if (ReadOnlyScope.isActive())
      return commandAsQuery(language, query, configuration, null, parameters);
    stats.commands.incrementAndGet();
    markModified();
    final TransactionContext callerTx = activeTransaction();
    final long writesBefore = callerTx != null ? callerTx.getCompletedRecordWrites() : 0L;
    final StatementSavepoint savepoint = callerTx != null ? callerTx.beginStatement() : null;
    final long start = QueryMetricsRecorder.Holder.startNanos();
    final QueryTracer.Span span = QueryTracer.Holder.begin(name, language, "command", query);
    try {
      return StoredCodeUser.keepWith(this, getQueryEngine(language).command(query, configuration, parameters));
    } catch (final RuntimeException | Error e) {
      span.error(e);
      takeBackFailedStatement(language, query, callerTx, savepoint, writesBefore, e);
      throw e;
    } finally {
      span.close();
      if (callerTx != null)
        callerTx.endStatement(savepoint);
      QueryMetricsRecorder.Holder.record(start, name, language, "command");
    }
  }

  /**
   * What a command is inside a {@link ReadOnlyScope}: a query. A statement that reads answers as it does anywhere, and a statement
   * that writes, or an engine that cannot tell, is refused like any other write of the scope.
   */
  private ResultSet commandAsQuery(final String language, final String query, final ContextConfiguration configuration,
      final Object[] positionalParameters, final Map<String, Object> namedParameters) {
    final ContextConfiguration config = configuration != null ? configuration : new ContextConfiguration();
    try {
      final QueryEngine engine = getQueryEngine(language);
      if (namedParameters != null)
        return engine.query(query, config, namedParameters);
      if (positionalParameters != null)
        return engine.query(query, config, positionalParameters);
      return engine.query(query, config);
    } catch (final ReadOnlyScope.WriteRefusedException e) {
      throw e;
    } catch (final QueryNotIdempotentException e) {
      throw ReadOnlyScope.refusal("run a statement that writes", e);
    }
  }

  @Deprecated
  @Override
  public ResultSet execute(final String language, final String script, final Map<String, Object> params) {
    if (!"sql".equalsIgnoreCase(language))
      throw new CommandExecutionException("Language '" + language + "' does not support script");
    return command("sqlscript", script, params);
  }

  @Deprecated
  @Override
  public ResultSet execute(final String language, final String script, final Object... args) {
    if (!"sqlscript".equalsIgnoreCase(language) && !"sql".equalsIgnoreCase(language))
      throw new CommandExecutionException("Language '" + language + "' does not support script");
    return command("sqlscript", script, args);
  }

  /**
   * Optimized overload for queries with no parameters - avoids varargs array allocation.
   */
  @Override
  public ResultSet query(final String language, final String query) {
    checkDatabaseIsOpen();
    stats.queries.incrementAndGet();
    final TransactionContext callerTx = activeTransaction();
    final long writesBefore = callerTx != null ? callerTx.getCompletedRecordWrites() : 0L;
    final StatementSavepoint savepoint = callerTx != null ? callerTx.beginStatement() : null;
    final long start = QueryMetricsRecorder.Holder.startNanos();
    final QueryTracer.Span span = QueryTracer.Holder.begin(name, language, "query", query);
    try {
      return StoredCodeUser.keepWith(this, getQueryEngine(language).query(query, new ContextConfiguration()));
    } catch (final RuntimeException | Error e) {
      span.error(e);
      takeBackFailedStatement(language, query, callerTx, savepoint, writesBefore, e);
      throw e;
    } finally {
      span.close();
      if (callerTx != null)
        callerTx.endStatement(savepoint);
      QueryMetricsRecorder.Holder.record(start, name, language, "query");
    }
  }

  @Override
  public ResultSet query(final String language, final String query, final Object... parameters) {
    checkDatabaseIsOpen();
    stats.queries.incrementAndGet();
    final TransactionContext callerTx = activeTransaction();
    final long writesBefore = callerTx != null ? callerTx.getCompletedRecordWrites() : 0L;
    final StatementSavepoint savepoint = callerTx != null ? callerTx.beginStatement() : null;
    final long start = QueryMetricsRecorder.Holder.startNanos();
    final QueryTracer.Span span = QueryTracer.Holder.begin(name, language, "query", query);
    try {
      return StoredCodeUser.keepWith(this, getQueryEngine(language).query(query, new ContextConfiguration(), parameters));
    } catch (final RuntimeException | Error e) {
      span.error(e);
      takeBackFailedStatement(language, query, callerTx, savepoint, writesBefore, e);
      throw e;
    } finally {
      span.close();
      if (callerTx != null)
        callerTx.endStatement(savepoint);
      QueryMetricsRecorder.Holder.record(start, name, language, "query");
    }
  }

  @Override
  public ResultSet query(final String language, final String query, final Map<String, Object> parameters) {
    checkDatabaseIsOpen();
    stats.queries.incrementAndGet();
    final TransactionContext callerTx = activeTransaction();
    final long writesBefore = callerTx != null ? callerTx.getCompletedRecordWrites() : 0L;
    final StatementSavepoint savepoint = callerTx != null ? callerTx.beginStatement() : null;
    final long start = QueryMetricsRecorder.Holder.startNanos();
    final QueryTracer.Span span = QueryTracer.Holder.begin(name, language, "query", query);
    try {
      return StoredCodeUser.keepWith(this, getQueryEngine(language).query(query, new ContextConfiguration(), parameters));
    } catch (final RuntimeException | Error e) {
      span.error(e);
      takeBackFailedStatement(language, query, callerTx, savepoint, writesBefore, e);
      throw e;
    } finally {
      span.close();
      if (callerTx != null)
        callerTx.endStatement(savepoint);
      QueryMetricsRecorder.Holder.record(start, name, language, "query");
    }
  }

  @Override
  public Select select() {
    return new Select(this);
  }

  @Override
  public GraphBatch.Builder batch() {
    // Use the outermost wrapper so that commits flow through any HA/replication layer.
    // Without this, GraphBatch.commit() would short-circuit the Raft replication wrapper
    // installed by the HA plugin and writes would never reach followers (issue #4076).
    //
    // The guard owner is this instance and NOT the wrapper: the wrapper only delegates batch(),
    // so a release routed through it would never reach the flag below and the first batch would
    // lock out every later one on a replicated database (issue #5666).
    return GraphBatch.builder(wrappedDatabaseInstance, this);
  }

  /**
   * Reserves the single-batch slot of this database. Two concurrent {@link GraphBatch} instances on the same
   * database silently lose edges: the head pointer is deferred to close(), so the last writer wins and the
   * loser's segment chain is orphaned. Called by {@code GraphBatch.Builder.build()}, released by
   * {@link #batchFinished()}.
   *
   * @throws GraphBatchInProgressException if a batch is already open on this database
   */
  public void batchStarted() {
    if (!batchInProgress.compareAndSet(false, true))
      throw new GraphBatchInProgressException(
          "A GraphBatch is already in progress on this database. Concurrent batches silently lose edges. "
              + "Use a single GraphBatch (parallelFlush for parallel fan-out).");
  }

  /**
   * Releases the single-batch slot reserved by {@link #batchStarted()}. Idempotent, and safe to call on a
   * database that never opened a batch.
   */
  public void batchFinished() {
    batchInProgress.set(false);
  }

  @Override
  public int hashCode() {
    if (cachedHashCode == 0 && databasePath != null)
      cachedHashCode = databasePath.hashCode();
    return cachedHashCode;
  }

  /**
   * Returns true if two databases are the same.
   */
  public boolean equals(final Object o) {
    if (this == o)
      return true;
    if (!(o instanceof Database other))
      return false;

    return Objects.equals(getDatabasePath(), other.getDatabasePath());
  }

  public DatabaseContext.DatabaseContextTL getContext() {
    return DatabaseContext.INSTANCE.getContext(databasePath);
  }

  public SecurityManager getSecurity() {
    return security;
  }

  /**
   * Executes a callback in a shared lock.
   */
  @Override
  public <RET> RET executeInReadLock(final Callable<RET> callable) {
    final ReentrantReadWriteLock.ReadLock readLock = readLock();
    try {

      return callable.call();

    } catch (final ClosedChannelException e) {
      // NEVER close() HERE: THIS THREAD HOLDS THE READ LOCK AND close() WAITS FOR THE WRITE LOCK, WHICH A
      // ReentrantReadWriteLock NEVER GRANTS TO A READER, SO THE DATABASE WOULD NEVER CLOSE AGAIN (#8944). THE CALLER
      // GETS THE EXCEPTION AND DECIDES
      if (e instanceof ClosedByInterruptException)
        LogManager.instance().log(this, Level.WARNING, "Database '%s' has a file closed by an interrupt", e, name);
      else
        LogManager.instance().log(this, Level.SEVERE, "Database '%s' has some files that are closed", e, name);
      throw new DatabaseOperationException("Database '" + name + "' has some files that are closed", e);

    } catch (final RuntimeException e) {
      throw e;

    } catch (final Throwable e) {
      throw new DatabaseOperationException("Error during read lock", e);

    } finally {
      readUnlock(readLock);
    }
  }

  /**
   * Takes the shared lock for the swap of an index compaction (issue #14339), from right before the swap until the schema on disk
   * names the new file, so it never overlaps a schema change of another thread: the save of the swap is then not postponed by that
   * change, and a commit the change makes does not land in a file the schema on disk does not name. Never waits, because the
   * compaction holds the commit lock of the index, and can run on a worker of the asynchronous executor or hold the recording
   * session of an HA leader: a schema change waits for all of these while it has the exclusive lock. With locking off
   * ({@code arcadedb.backup.enabled=false}) the lock excludes nothing, and {@link LocalSchema#beginIndexSwap()} gives the same exclusion:
   * the swap gives up while a schema change of another thread is open, and a change that starts during the swap waits for its end.
   *
   * @return {@code false} when another thread has the exclusive lock, or a schema change open: the compaction gives up its round and calls
   * {@link #retryCompaction} once the index can be scheduled again
   */
  public boolean tryLockForIndexSwap() {
    FailPoints.hit(FailPoints.INDEX_BEFORE_SWAP);
    if (!tryReadLock()) {
      FailPoints.hit(FailPoints.INDEX_SWAP_REFUSED);
      return false;
    }
    // Locking off, the shared lock excludes nothing: the schema keeps the changes of other threads out of the swap itself
    if (!schema.beginIndexSwap()) {
      releaseReadLock();
      FailPoints.hit(FailPoints.INDEX_SWAP_REFUSED);
      return false;
    }
    try {
      FailPoints.hit(FailPoints.INDEX_SWAP_LOCKED);
      return true;
    } catch (final RuntimeException | Error e) {
      // An Error too (an assertion of a test hook): the caller never gets the lock to release, and a reader holding it refuses every
      // later exclusive lock on this thread
      schema.endIndexSwap();
      releaseReadLock();
      throw e;
    }
  }

  /** Releases the lock {@link #tryLockForIndexSwap()} took. */
  public void unlockAfterIndexSwap() {
    try {
      schema.endIndexSwap();
    } finally {
      releaseReadLock();
    }
  }

  /**
   * Schedules again the compaction of {@code index} that {@link #tryLockForIndexSwap()} refused, as soon as the thread that has the
   * exclusive lock releases it, or at once when it already has. With the locks off, as soon as the schema change that refused it ends.
   */
  public void retryCompaction(final IndexInternal index) {
    // Registered before the lock is asked for: a writer that ends in between finds it
    refusedCompactions.add(index);
    if (!tryReadLock())
      return;
    releaseReadLock();
    scheduleRefusedCompactions();
  }

  /**
   * Called by an HA leader that did not run the compaction asked on this thread because another recording session is in progress
   * (issue #14339). That session schedules the refused compactions when it ends, so an index that takes the mark with
   * {@link #takeCompactionDeferredToTheSessionEnd()} once it is available again is compacted then, rather than at the next commit past
   * its threshold, which may never come: a retried compaction that met a second schedule change was otherwise lost.
   */
  public void deferCompactionToTheSessionEnd() {
    compactionDeferredToTheSessionEnd.set(Boolean.TRUE);
  }

  /** Whether the compaction asked on this thread was deferred to the end of a recording session, and clears the mark. */
  public boolean takeCompactionDeferredToTheSessionEnd() {
    if (compactionDeferredToTheSessionEnd.get() == null)
      return false;
    compactionDeferredToTheSessionEnd.remove();
    return true;
  }

  /**
   * Keeps an index whose compaction found the queue of the workers full, or the page flushing suspended by a backup (issue #15871): a
   * worker asks again with {@link #schedulePostponedCompactions()} when it has nothing to do.
   */
  public void postponeCompaction(final IndexInternal index) {
    postponedCompactions.add(index);
  }

  /**
   * Schedules the compactions that had no room in the queue of the workers, or met a suspended flush, when that is over. Called by an idle
   * worker of the asynchronous executor. A postponed index decides again whether it is due, as after a commit: it can have been compacted
   * meanwhile.
   */
  public void schedulePostponedCompactions() {
    if ((postponedCompactions.isEmpty() && refusedCompactions.isEmpty()) || getPageManager().isPageFlushingSuspended(this))
      return;

    // Not while a writer has the exclusive lock: the swap would be refused again
    if (!refusedCompactions.isEmpty() && tryReadLock()) {
      releaseReadLock();
      scheduleRefusedCompactions();
    }

    for (final IndexInternal index : postponedCompactions)
      if (postponedCompactions.remove(index))
        try {
          if (index.isValid())
            index.getComponent().onAfterCommit();
        } catch (final RuntimeException e) {
          LogManager.instance().log(this, Level.FINE, "Cannot schedule the postponed compaction of index '%s': %s", null, index.getName(),
              e.getMessage());
        }
  }

  /**
   * Schedules the compactions that gave up because a thread had the exclusive lock. Called when that lock is released and, by an HA
   * leader, when a recording session ends: a compaction is skipped while another session is open, and the one of a schema change
   * outlives its exclusive lock.
   */
  public void scheduleRefusedCompactions() {
    // With the locks off (arcadedb.backup.enabled=false) every thread reads as the holder of the exclusive lock, which no thread holds
    // Nor while a schema change is open (issue #14339): with the locks off a retry would be refused at once again, and the change
    // schedules them when it ends
    if (refusedCompactions.isEmpty() || (isLockingEnabled() && isWriteLockedByCurrentThread())
        || fileManager.getRecordedChanges() != null || schema.isChangeOpen())
      return;

    // Counted first: a compaction refused again while this runs is for the writer that refused it
    for (int left = refusedCompactions.size(); left > 0; --left) {
      final IndexInternal index = refusedCompactions.poll();
      if (index == null)
        return;
      try {
        if (index.isValid() && !DatabaseAsyncExecutorImpl.compactUnlessClosing(this, index))
          // No room in the queue of the worker, or a backup suspends the flush: kept for the next end of an exclusive lock or of a
          // recording session, or for an idle worker, rather than waited for here, on the thread of the schema change
          refusedCompactions.add(index);
      } catch (final RuntimeException e) {
        // Dropped meanwhile, or the database is closing: never a failure of the schema change that just ended
        LogManager.instance().log(this, Level.FINE, "Cannot schedule again the compaction of index '%s': %s", null, index.getName(),
            e.getMessage());
      }
    }
  }

  /**
   * Executes a callback in an exclusive lock.
   */
  @Override
  public <RET> RET executeInWriteLock(final Callable<RET> callable) {
    final ReentrantReadWriteLock.WriteLock[] writeLock = writeLock();
    try {

      return callable.call();

    } catch (final ClosedChannelException e) {
      // A CHANNEL CLOSED BY AN INTERRUPT (A CANCELLED QUERY) IS NOT A FAILING DISK: PaginatedComponentFile REOPENS IT
      if (e instanceof ClosedByInterruptException)
        LogManager.instance().log(this, Level.WARNING, "Database '%s' has a file closed by an interrupt", e, name);
      else {
        LogManager.instance().log(this, Level.SEVERE, "Database '%s' has some files that are closed", e, name);
        close();
      }
      throw new DatabaseOperationException("Database '" + name + "' has some files that are closed", e);

    } catch (final RuntimeException e) {
      throw e;

    } catch (final Throwable e) {
      throw new DatabaseOperationException("Error during write lock", e);

    } finally {
      writeUnlock(writeLock);
      scheduleRefusedCompactions();
    }
  }

  @Override
  public <RET> RET executeLockingFiles(final Collection<Integer> fileIds, Callable<RET> callable) {
    // #4959: file locks are keyed by requester (thread or session). Lock on behalf of the current
    // transaction's requester when one exists, so a thread acting for a session does not time out on locks
    // its own session already holds (a re-acquisition by the same requester is ALREADY_ACQUIRED and is not
    // released below, only the locks actually acquired here are). ACQUISITION PATH: captureRequester()
    // pins the identity on the owner thread (getTransactionIfExists resolves the CURRENT thread's tx, so
    // this thread IS the owner); see the INVARIANT on TransactionContext.requester (#4941).
    final TransactionContext tx = getTransactionIfExists();
    final Object requester = tx != null ? tx.captureRequester() : Thread.currentThread();

    List<Integer> lockedFiles = null;
    try {
      lockedFiles = transactionManager.tryLockFiles(fileIds, 5_000, requester);

      return callable.call();

    } catch (final RuntimeException e) {
      throw e;

    } catch (final Throwable e) {
      throw new DatabaseOperationException("Error during write lock", e);

    } finally {
      if (lockedFiles != null)
        transactionManager.unlockFilesInOrder(lockedFiles, requester);
    }
  }

  @Override
  public <RET> RET recordFileChanges(final Callable<Object> callback) {
    // A schema change is a write too (issue #8270): refused before anything is created or saved.
    checkWritesAccepted();
    return (RET) executeInWriteLock(() -> {
      // Again under the lock (issue #10881): a refusal raised while this caller waited for the lock was followed by an
      // awaitCommitsInFlight() that took the lock first and returned, so the check above is all that would have stood between
      // this schema change and a restore that has already stopped waiting for writers
      checkWritesAccepted();
      // A schema change that waited for the lock while a close took it finds the schema emptied (issue #14391): refused as closed
      // instead of failing on what the close released, the dictionary among them
      if (!open)
        throw closedException();
      return callback.call();
    });
  }

  @Override
  public StatementCache getStatementCache() {
    return statementCache;
  }

  @Override
  public ExecutionPlanCache getExecutionPlanCache() {
    return executionPlanCache;
  }

  public CypherStatementCache getCypherStatementCache() {
    return cypherStatementCache;
  }

  public CypherPlanCache getCypherPlanCache() {
    return cypherPlanCache;
  }

  @Override
  public GraphStatisticsCache getGraphStatisticsCache() {
    return graphStatisticsCache;
  }

  @Override
  public WALFileFactory getWALFileFactory() {
    return walFactory;
  }

  @Override
  public void executeCallbacks(final CALLBACK_EVENT event) throws IOException {
    final List<Callable<Void>> callbacks = this.callbacks.get(event);
    if (callbacks != null && !callbacks.isEmpty()) {
      for (final Callable<Void> cb : callbacks) {
        try {
          cb.call();
        } catch (final RuntimeException | IOException e) {
          throw e;
        } catch (final Exception e) {
          throw new IOException("Error on executing test callback EVENT=" + event, e);
        }
      }
    }
  }

  public File getConfigurationFile() {
    return configurationFile;
  }

  @Override
  public DatabaseInternal getEmbedded() {
    return this;
  }

  @Override
  public ContextConfiguration getConfiguration() {
    return configuration;
  }

  @Override
  public boolean isOpen() {
    return open;
  }

  @Override
  public String toString() {
    return name;
  }

  @Override
  public Map<String, Object> alignToReplicas() {
    throw new UnsupportedOperationException("Align Database not supported");
  }

  @Override
  public DatabaseInternal getWrappedDatabaseInstance() {
    return wrappedDatabaseInstance;
  }

  /**
   * Installs the instance this database is served through - under HA the Raft-replicated wrapper - and points the async
   * executor at it too (issue #8292). The executor is created lazily and bound to the wrapper as it stood at that
   * moment, so one created before the HA wrap, or before a plugin restart replaced the wrapper, kept committing every
   * async write on an instance that does not replicate. Under {@link #asyncLock}, the lock {@link #async()} creates the
   * executor under, so the executor is either created after this assignment or rebound by it - never neither.
   */
  public void setWrappedDatabaseInstance(final DatabaseInternal wrappedDatabaseInstance) {
    asyncLock.lock();
    try {
      this.wrappedDatabaseInstance = wrappedDatabaseInstance;
      final DatabaseAsyncExecutorImpl executor = async;
      if (executor != null)
        executor.rebindDatabase(wrappedDatabaseInstance);
    } finally {
      asyncLock.unlock();
    }
  }

  public void registerReusableQueryEngine(final QueryEngine queryEngine) {
    reusableQueryEngines.put(queryEngine.getLanguage(), queryEngine);
  }

  public Map<String, Object> getWrappers() {
    return wrappers;
  }

  public void setWrapper(final String name, final Object instance) {
    if (instance == null)
      this.wrappers.remove(name);
    else
      this.wrappers.put(name, instance);
  }

  @Override
  public Object getGlobalVariable(String name) {
    if (name == null)
      return null;
    if (name.startsWith("$"))
      name = name.substring(1);
    // A name SQL reserves is the context's ($parent, $depth...): SQL cannot set it as a global, and an entry another key space put
    // in the store under it (a Redis key, issue #10790) must not answer for it where the context has none
    if (SQLQueryEngine.RESERVED_VARIABLE_NAMES.contains(name))
      return null;
    return globalVariables.get(name);
  }

  @Override
  public Object setGlobalVariable(String name, final Object value) {
    if (name == null)
      throw new IllegalArgumentException("Variable name cannot be null");
    if (name.startsWith("$"))
      name = name.substring(1);
    SQLQueryEngine.validateVariableName(name);
    if (value == null)
      return globalVariables.remove(name);
    return globalVariables.put(name, value);
  }

  @Override
  public Object setGlobalVariableIfAbsent(String name, final Object value) {
    if (name == null)
      throw new IllegalArgumentException("Variable name cannot be null");
    if (name.startsWith("$"))
      name = name.substring(1);
    SQLQueryEngine.validateVariableName(name);
    return globalVariables.putIfAbsent(name, value);
  }

  @Override
  public Object setGlobalVariableIfPresent(String name, final Object value) {
    if (name == null)
      throw new IllegalArgumentException("Variable name cannot be null");
    if (name.startsWith("$"))
      name = name.substring(1);
    SQLQueryEngine.validateVariableName(name);
    final Object[] previous = new Object[1];
    globalVariables.computeIfPresent(name, (key, current) -> {
      previous[0] = current;
      return value;
    });
    return previous[0];
  }

  /**
   * One {@code ConcurrentHashMap.compute}, so the read, the computation and the write are a single atomic operation
   * on this node (issue #7776). {@code remapping} runs while the map holds the key's bin, which is why the contract
   * on {@link DatabaseInternal#computeGlobalVariable} requires it to be short and to not re-enter this map.
   */
  @Override
  public Object computeGlobalVariable(String name, final UnaryOperator<Object> remapping) {
    if (name == null)
      throw new IllegalArgumentException("Variable name cannot be null");
    if (name.startsWith("$"))
      name = name.substring(1);
    SQLQueryEngine.validateVariableName(name);
    return globalVariables.compute(name, (key, current) -> remapping.apply(current));
  }

  @Override
  public Map<String, Object> getGlobalVariables() {
    return CollectionUtils.immutableMap(globalVariables);
  }

  @Override
  public GlobalVariableStore getGlobalVariableStore() {
    return globalVariables;
  }

  public QueryEngineManager getQueryEngineManager() {
    return QueryEngineManager.getInstance();
  }

  @Override
  public long getLastUpdatedOn() {
    return lastUpdatedOn;
  }

  @Override
  public long getLastUsedOn() {
    return lastUsedOn;
  }

  @Override
  public long getOpenedOn() {
    return openedOn;
  }

  /**
   * #6114: atomic, like {@code LocalSchema.update()}. The truncate-then-write this replaces left configuration.json
   * observably partial for the duration of the write, which the full backup's lock-free t0 capture of the two
   * configuration files cannot tolerate - it reads the file by name, with no lock excluding this writer.
   * <p>
   * Readable by other users only when it holds no secret, see {@link DatabaseConfigurationFile} (issue #15541).
   */
  public void saveConfiguration() throws IOException {
    synchronized (configurationFileLock) {
      DatabaseConfigurationFile.write(configurationFile, configuration.toJSON());
    }
  }

  /**
   * Saves the configuration after {@code key} changed (issue #9959). A database of its own writes the whole
   * configuration to its file, as {@link #saveConfiguration()} does: there is nothing to replicate. The key matters to
   * the Raft HA wrapper, which replicates the change to that setting alone.
   */
  @Override
  public void saveConfiguration(final String key) throws IOException {
    saveConfiguration();
  }

  /**
   * The settings this database holds in memory that its {@code configuration.json} does not hold yet, as a document
   * {@link #applyConfigurationChanges(String)} takes: {@code {"configuration": {changed settings}, "removed": [keys]}},
   * keys without the {@code arcadedb.} prefix as in the file. {@code null} when memory and file agree.
   * <p>
   * Issue #9763: under Raft HA this is what {@code ALTER DATABASE} replicates. Only the changed settings, never the
   * whole document: a node composing a whole document from its own view would overwrite, cluster-wide, a change
   * another node committed that it had not applied yet, and a value a node holds in its own file only would be lost
   * on every other change.
   */
  public String pendingConfigurationChanges() throws IOException {
    return pendingConfigurationChanges(null);
  }

  /**
   * The change to ONE setting this database holds in memory that its {@code configuration.json} does not hold yet, in
   * the document {@link #pendingConfigurationChanges()} produces, {@code null} when memory and file agree on it.
   * {@code key} is the setting's key as the configuration stores it ({@code arcadedb.} prefix included).
   * <p>
   * Issue #9959: what {@code ALTER DATABASE} and the "set database setting" command replicate under Raft HA. The whole
   * difference between memory and file also holds what ANOTHER statement on this node has put in force and not
   * submitted yet: shipped with this statement's entry, it was in force cluster-wide even when that statement's own save
   * was then refused and the caller told nothing had changed.
   */
  public String pendingConfigurationChange(final String key) throws IOException {
    return pendingConfigurationChanges(fileKeyOf(key));
  }

  /**
   * The entry that replicates {@code change} (issue #10108): the one captured when the change stored its value, so it
   * carries the value THIS change set and not whatever the in-memory configuration holds by the time the caller submits it,
   * which another statement on the same setting may have replaced. {@code null} when {@code configuration.json} already
   * holds what the change stored. A change made without {@link #changeSetting(String, Runnable)} captured nothing, and
   * takes {@link #pendingConfigurationChange(String)}.
   */
  public String pendingConfigurationChange(final SettingChange change) throws IOException {
    final String document = change.document();
    if (document == null)
      return pendingConfigurationChange(change.key());

    final JSONObject captured = new JSONObject(document);
    final JSONObject changed = captured.getJSONObject("configuration", new JSONObject());
    final JSONArray removed = captured.getJSONArray("removed", new JSONArray());
    final JSONObject saved = readSavedConfiguration().getJSONObject("configuration", new JSONObject());
    for (final String key : changed.keySet())
      if (!saved.has(key) || !String.valueOf(saved.get(key)).equals(String.valueOf(changed.get(key))))
        return document;
    for (int i = 0; i < removed.length(); i++)
      if (saved.has(removed.getString(i)))
        return document;
    return null;
  }

  /**
   * Saves the configuration after {@code change} stored its value (issue #10108). A database of its own writes the whole
   * configuration to its file, as {@link #saveConfiguration()} does: there is nothing to replicate. The change matters to
   * the Raft HA wrapper, which replicates the setting with the value that change set and nothing else.
   */
  @Override
  public void saveConfiguration(final SettingChange change) throws IOException {
    saveConfiguration();
  }

  /** The setting as {@code configuration.json} names it, however the caller spelled the key. */
  private static String fileKeyOf(final String key) {
    // A declared setting under its declared key, the one the configuration stores it under, however the caller spelled it
    final GlobalConfiguration setting = GlobalConfiguration.findByKey(key);
    return ContextConfiguration.jsonKey(setting != null ? setting.getKey() : key);
  }

  /**
   * The entry that replicates the setting {@code key} as it stands now, in the shape {@link #pendingConfigurationChanges()}
   * produces: the setting with its value, or named as removed when the configuration no longer holds it. Read under
   * {@link #configurationApplyLock}, right after the value was stored, so it cannot hold another statement's value.
   */
  private String settingChangeDocument(final String key) {
    final String fileKey = fileKeyOf(key);
    final JSONObject current = new JSONObject(configuration.toJSON()).getJSONObject("configuration", new JSONObject());
    final JSONObject changed = new JSONObject();
    final JSONArray removed = new JSONArray();
    if (current.has(fileKey))
      changed.put(fileKey, current.get(fileKey));
    else
      removed.put(fileKey);
    return new JSONObject().put("configuration", changed).put("removed", removed).toString();
  }

  /** The difference between memory and {@code configuration.json}, restricted to {@code onlyFileKey} when not null. */
  private String pendingConfigurationChanges(final String onlyFileKey) throws IOException {
    final JSONObject saved = readSavedConfiguration().getJSONObject("configuration", new JSONObject());
    final JSONObject current = new JSONObject(configuration.toJSON()).getJSONObject("configuration", new JSONObject());

    final JSONObject changed = new JSONObject();
    for (final String key : current.keySet()) {
      if (onlyFileKey != null && !onlyFileKey.equals(key))
        continue;
      final Object value = current.get(key);
      if (!saved.has(key) || !String.valueOf(saved.get(key)).equals(String.valueOf(value)))
        changed.put(key, value);
    }
    final JSONArray removed = new JSONArray();
    for (final String key : saved.keySet())
      if ((onlyFileKey == null || onlyFileKey.equals(key)) && !current.has(key))
        removed.put(key);

    if (changed.keySet().isEmpty() && removed.length() == 0)
      return null;
    return new JSONObject().put("configuration", changed).put("removed", removed).toString();
  }

  /**
   * Applies a document {@link #pendingConfigurationChanges()} produced, in memory with the per-database effects, and
   * to {@code configuration.json} (issue #9763). Every setting the document does not name keeps its value, in memory
   * and in the file. The file is updated from its own content, not from memory, so a change made on this node that
   * is still on its way through the replication is not written ahead of it.
   */
  public void applyConfigurationChanges(final String changesJson) throws IOException {
    synchronized (configurationApplyLock) {
      applyConfigurationChangesLocked(changesJson);
    }
  }

  private void applyConfigurationChangesLocked(final String changesJson) throws IOException {
    final JSONObject changes = new JSONObject(changesJson);
    final JSONObject changed = changes.getJSONObject("configuration", new JSONObject());
    final JSONArray removed = changes.getJSONArray("removed", new JSONArray());

    final ContextConfiguration incoming = new ContextConfiguration();
    incoming.fromJSON(new JSONObject().put("configuration", changed).toString());
    configuration.merge(incoming);
    for (int i = 0; i < removed.length(); i++)
      configuration.setValue(GlobalConfiguration.PREFIX + removed.getString(i), null);
    configurationChanged();
    // The values just installed belong to no change made on this node: an undo of one finds it superseded (issue #9951)
    for (final String key : changed.keySet())
      settingTokens.remove(tokenKey(GlobalConfiguration.PREFIX + key));
    for (int i = 0; i < removed.length(); i++)
      settingTokens.remove(tokenKey(GlobalConfiguration.PREFIX + removed.getString(i)));

    writeConfigurationFile(changed, removed);
  }

  /**
   * Writes a document {@link #pendingConfigurationChanges()} produced to {@code configuration.json} alone, leaving the
   * configuration in memory as it is (issue #10124): for a replicated change already in force here whose write failed, so
   * the file catches up with it once the volume takes the write again. Every setting the document does not name keeps the
   * value the file holds, exactly as in {@link #applyConfigurationChanges(String)}, and for the same reason: memory may
   * hold a change made on this node that is still on its way through the replication, which must not reach the file ahead
   * of its own entry.
   * <p>
   * For the Raft state machine's recovery of a replicated change only: memory and file are left disagreeing on purpose
   * when the document holds a value memory does not. Any other caller wants {@link #saveConfiguration()} or
   * {@link #applyConfigurationChanges(String)}.
   */
  public void writeConfigurationChanges(final String changesJson) throws IOException {
    final JSONObject changes = new JSONObject(changesJson);
    synchronized (configurationApplyLock) {
      writeConfigurationFile(changes.getJSONObject("configuration", new JSONObject()),
          changes.getJSONArray("removed", new JSONArray()));
    }
  }

  private void writeConfigurationFile(final JSONObject changed, final JSONArray removed) throws IOException {
    // Read-modify-write, so under the lock every writer of the file takes
    synchronized (configurationFileLock) {
      final JSONObject saved = readSavedConfiguration();
      final JSONObject savedSettings = saved.getJSONObject("configuration", new JSONObject());
      for (final String key : changed.keySet())
        savedSettings.put(key, changed.get(key));
      for (int i = 0; i < removed.length(); i++)
        savedSettings.remove(removed.getString(i));
      saved.put("configuration", savedSettings);
      DatabaseConfigurationFile.write(configurationFile, saved.toString());
    }
  }

  /**
   * The {@code configuration.json} on disk, or an empty document when there is none yet. A file that is not valid JSON
   * counts as empty, with a warning: what it held is unreadable anyway, and refusing would fail every replicated change
   * on this node instead of letting the next one write a valid file.
   */
  private JSONObject readSavedConfiguration() throws IOException {
    if (!configurationFile.exists())
      return new JSONObject();
    final String content = FileUtils.readFileAsString(configurationFile);
    if (content.isBlank())
      return new JSONObject();
    try {
      return new JSONObject(content);
    } catch (final JSONException e) {
      LogManager.instance().log(this, Level.WARNING, "Database configuration file '%s' is not valid JSON, treated as empty: %s",
          configurationFile, e.getMessage());
      return new JSONObject();
    }
  }

  /**
   * The rollback fence of the fixed-width float and double arrays (issue #12234). No build before 26.11.1 decodes that form: it
   * reads such an array as null and drops it on the record's next update. So a database that may hold the form carries a
   * dictionary labelled {@link Dictionary#FIXED_WIDTH_FLOAT_ARRAYS_VERSION}, which every build from 26.8.1 on refuses to open.
   * <br>
   * "May hold" is decided by the setting, not by looking for a value: while {@code arcadedb.serializer.fixedWidthFloatArrays} is
   * on, a read-write database is labelled when it opens and when the setting is turned on. That makes the label a property of
   * the node's configuration, the same on every replica, whatever each of them happened to write or read: a replica receives
   * the form as pages without ever serializing it, and a database written by 26.11.x already holds it under the old label. It
   * also keeps the rename out of the record paths: the serializer only reads a flag.
   * <br>
   * When the label cannot be written the serializer keeps the varint form every build reads, until the next open or the next
   * change of the configuration tries again. A read-only open labels nothing and writes nothing. The label is never taken back:
   * turning the setting off does not rewrite the arrays already stored.
   */
  private void fenceFixedWidthFloatArrays() {
    final LocalSchema current = schema;
    final Dictionary dictionary = current != null ? current.getDictionary() : null;
    if (dictionary == null || !open)
      return;
    if (!dictionary.isFixedWidthFloatArraysFenced() && mode == ComponentFile.MODE.READ_WRITE && configuration.getValueAsBoolean(
        GlobalConfiguration.SERIALIZER_FIXED_WIDTH_FLOAT_ARRAYS))
      try {
        dictionary.fenceFixedWidthFloatArrays();
      } catch (final IOException e) {
        LogManager.instance().log(this, Level.WARNING,
            "Database '%s': cannot relabel the dictionary for the fixed-width float array form, float and double arrays are written "
                + "in the varint form, which every build reads, until the database is reopened", e, name);
      }
    serializer.setFixedWidthFloatArraysFenced(dictionary.isFixedWidthFloatArraysFenced());
  }

  /**
   * Warns, naming the property, about a REGEXP on a DATE or DATETIME property that the class in force holds no value of (issue
   * #10104). Reached when the database opens and whenever the serializer's class changes, which is where a statement that can refuse
   * is not the one changing it. Skipped while there is no loaded schema to walk.
   * <p>
   * Never throws: it is a diagnostic, run by an open that must not fail over a constraint and by a setter that has already changed
   * the class, so a failure to check is reported and does not take either of them down.
   */
  private void warnAboutUnsatisfiableDateRegexps(final String cause) {
    if (schema == null || !open)
      return;
    try {
      DocumentValidator.warnAboutUnsatisfiableDateRegexps(this, cause);
    } catch (final RuntimeException e) {
      LogManager.instance().log(this, Level.WARNING, "Cannot check the REGEXP of the DATE and DATETIME properties of database '%s' after %s",
          e, name, cause);
    }
  }

  /** Re-derives what {@link #open()} derives from the configuration, after it changed in memory (issue #9763). */
  private void configurationChanged() {
    serializer.readConfiguration(configuration);
    // THE SETTING MAY HAVE BEEN TURNED ON: THE LABEL COMES BEFORE THE FIRST VALUE WRITTEN UNDER IT (ISSUE #12234)
    fenceFixedWidthFloatArrays();

    // ALL FOUR QUERY CACHES, THE PLAN CACHES TOO: A SETTING READ AT PLANNING TIME IS BAKED INTO THE PLAN (issue #10155). ONE
    // SETTING SIZES BOTH SQL CACHES, AS IN THE CONSTRUCTOR
    statementCache.resize(configuration.getValueAsInteger(GlobalConfiguration.SQL_STATEMENT_CACHE));
    executionPlanCache.resize(configuration.getValueAsInteger(GlobalConfiguration.SQL_STATEMENT_CACHE));
    cypherStatementCache.resize(configuration.getValueAsInteger(GlobalConfiguration.OPENCYPHER_STATEMENT_CACHE));
    cypherPlanCache.resize(configuration.getValueAsInteger(GlobalConfiguration.OPENCYPHER_PLAN_CACHE));
  }

  /**
   * One change to one setting, as {@link #changeSetting(String, Runnable)} made it: the value the setting held before
   * ({@code null}: not set) and the value the change stored. What {@link #undoSettingChange(SettingChange)} needs to put
   * the previous value back only while nothing else changed the setting since (issue #9919). {@code token} identifies
   * this change, {@code previousToken} the change whose value it replaced ({@code null}: a value no change on this node
   * stored), so an undo can tell whether that value belongs to a change that was itself refused (issue #9951).
   * {@code document} is the entry that replicates this change, captured when the value was stored (issue #10108): the
   * setting named with the value this change set, whatever another statement stores before this one reaches its save.
   * {@code null} for a change made without {@link #changeSetting(String, Runnable)}, which has no such moment.
   */
  public record SettingChange(String key, Object previousValue, Object valueSet, SettingToken previousToken,
                              SettingToken token, String document) {
    /** A change made without {@link #changeSetting(String, Runnable)}: no token, so nothing to undo it against. */
    public SettingChange(final String key, final Object previousValue, final Object valueSet) {
      this(key, previousValue, valueSet, null, null, null);
    }
  }

  /**
   * Identifies one {@link #changeSetting(String, Runnable) change} to a setting (issue #9951). Compared by identity, so
   * a change storing the same value as another is still told apart from it. Its state is guarded by
   * {@link #configurationApplyLock}.
   */
  public static final class SettingToken {
    /** The change was refused while another change to the setting had already replaced its value. */
    private boolean refusedWhileSuperseded;
  }

  /**
   * Runs {@code change}, which stores a new value for {@code key} (side effects included), and returns the value it
   * replaced and the value it stored, read under the lock {@link #applyConfigurationChanges(String)} holds. Capturing
   * the previous value and storing the new one are then one step for the apply: under Raft HA a change to the same
   * setting committed by another node cannot land between them, where the previous value captured would be one the
   * apply had already replaced, and an undo of a refused save would put it back (issue #9919).
   * <p>
   * {@code change} runs under that lock, so it must only store the value and re-derive in-memory state from it: the
   * setting's {@link GlobalConfiguration} callback and the per-database side effects (serializer, statement caches),
   * as {@link #restoreSetting(String, Object)} already does under the same lock. Nothing that replicates or waits on
   * the replication, and nothing that writes {@code configuration.json}: the caller saves once this returns, so a value
   * this method puts back after a failed re-derivation never reached the file. That keeps the lock order acyclic: the Raft state machine takes this lock holding no database lock,
   * and under it only {@code configurationFileLock}.
   * <p>
   * The per-database state derived from the configuration is re-derived here once {@code change} has stored the value,
   * so a writer that only stores it - {@code set database setting} over HTTP and gRPC - leaves the open database running
   * with it too, not only once reopened (issue #9949). If that fails, the previous value goes back before the error is
   * rethrown, so the configuration never names a value the database is not running with.
   */
  public SettingChange changeSetting(final String key, final Runnable change) {
    synchronized (configurationApplyLock) {
      final String tokenKey = tokenKey(key);
      final Object previousValue = settingValue(key);
      final SettingToken previousToken = settingTokens.get(tokenKey);
      try {
        change.run();
        try {
          configurationChanged();
        } catch (final RuntimeException | Error e) {
          // null: the setting was not set, and setValue() then removes it rather than storing an explicit entry
          configuration.setValue(key, previousValue);
          try {
            configurationChanged();
          } catch (final RuntimeException | Error restoreFailure) {
            // the failure that caused the restore is the one to report
            e.addSuppressed(restoreFailure);
          }
          throw e;
        }
      } catch (final RuntimeException | Error e) {
        // A change that fails puts the previous value back (restoreSetting(), which forgets the token): that value is
        // the previous change's again, so an undo of that change must still find it the latest (issue #9951)
        if (previousToken != null)
          settingTokens.put(tokenKey, previousToken);
        throw e;
      }
      final SettingToken token = new SettingToken();
      settingTokens.put(tokenKey, token);
      return new SettingChange(key, previousValue, settingValue(key), previousToken, token, settingChangeDocument(key));
    }
  }

  /**
   * Undoes a {@link #changeSetting(String, Runnable) change} whose save was refused outright: the previous value goes
   * back, side effects included, unless another writer changed the setting since (issue #9919) - under Raft HA the
   * apply of a change to the same setting another node committed, or another change to it on this node whose save is
   * still under way - and that value stands: putting the previous one back would leave this node on a value no other
   * node holds, and that its own {@code configuration.json} does not hold. "Changed since" is told by the change's
   * token, not by comparing values, so another writer that stored the SAME value is not mistaken for no writer at all
   * (issue #9951); a value that differs from the one the change stored counts as changed too, for a writer that
   * bypassed {@link #changeSetting(String, Runnable)}.
   * <p>
   * The previous value is itself not put back when it was stored by a change that was refused meanwhile, while this
   * one had already replaced it (issue #9951): it is held by no other node and not by {@code configuration.json}. The
   * setting then takes what {@code configuration.json} holds, as {@link #restoreSettingFromSavedConfiguration(String)}
   * does. The checks and the put run under the lock the apply holds, so an apply cannot land between them.
   * {@link #restoreSetting(String, Object)} does the rest, a value already saved included.
   */
  public void undoSettingChange(final SettingChange change) {
    synchronized (configurationApplyLock) {
      final String tokenKey = tokenKey(change.key());
      if (change.token() != null && settingTokens.get(tokenKey) != change.token()
          || !Objects.equals(settingValue(change.key()), change.valueSet())) {
        // Changed since by another writer: its value stands. Should this change's value come back through the undo of
        // the change that replaced it, that undo must know it was refused
        if (change.token() != null)
          change.token().refusedWhileSuperseded = true;
        return;
      }
      if (change.previousToken() != null && change.previousToken().refusedWhileSuperseded) {
        // The value this change replaced belongs to a refused change: settle on what the file holds
        restoreSettingFromSavedConfigurationLocked(change.key());
        return;
      }
      if (restoreSettingLocked(change.key(), change.previousValue()) && change.token() != null) {
        // The value back in force is the previous change's again, so an undo of that change still finds it the latest
        if (change.previousToken() != null)
          settingTokens.put(tokenKey, change.previousToken());
        else
          settingTokens.remove(tokenKey);
      }
    }
  }

  /**
   * Puts ONE setting back to {@code previousValue} ({@code null}: not set, so it falls back to the default) after a
   * change to it could not be saved, side effects included (issue #9763). Not when {@code configuration.json} already
   * holds the value in force: under HA a concurrent change made on this node may have shipped it in its own entry,
   * which committed, and undoing it here would leave this node alone on the previous value. Every other setting is
   * left untouched, so
   * a change to another setting that lands meanwhile, such as a replicated configuration entry, is kept: the put is
   * one atomic map operation, with no snapshot of the rest of the configuration taken or written back.
   */
  public void restoreSetting(final String key, final Object previousValue) {
    synchronized (configurationApplyLock) {
      if (restoreSettingLocked(key, previousValue))
        // A value no change made on this node stored (issue #9951)
        settingTokens.remove(tokenKey(key));
    }
  }

  /** {@link #restoreSetting(String, Object)} without the token bookkeeping. Whether the value was put back. */
  private boolean restoreSettingLocked(final String key, final Object previousValue) {
    if (isSaved(key))
      // The value in force already reached configuration.json: another save shipped it, so it is committed and stays
      return false;
    configuration.setValue(key, previousValue);
    configurationChanged();
    return true;
  }

  /**
   * Puts ONE setting back to the value this database's {@code configuration.json} holds for it, side effects
   * included, after a save whose outcome is unknown: the change was handed to the replication and may still commit,
   * or never (issue #9904). Under Raft HA the file on this node is written by the apply of a replicated configuration
   * entry, the one this node submitted included, so it holds what the replication has installed here so far:
   * <ul>
   *   <li>the change was applied here already: the file holds the new value, which stays in force;</li>
   *   <li>it was not applied yet: the previous value is back, and the apply installs the new one if the change does
   *       commit later;</li>
   *   <li>it never commits: the previous value is back, matching every other node, and nothing is left pending for
   *       the next change made on this node to carry along.</li>
   * </ul>
   * Reading the file and putting the value back happen under the lock {@link #applyConfigurationChanges} holds, so an
   * apply cannot land between them and be overwritten. A setting the file does not name falls back to its default.
   * A file that cannot be read leaves the setting as it is, logged: with no record of what was installed, keeping
   * the value just asked for is no worse a guess than the previous one.
   */
  public void restoreSettingFromSavedConfiguration(final String key) {
    synchronized (configurationApplyLock) {
      restoreSettingFromSavedConfigurationLocked(key);
    }
  }

  private void restoreSettingFromSavedConfigurationLocked(final String key) {
    final JSONObject savedSettings;
    try {
      savedSettings = readSavedConfiguration().getJSONObject("configuration", new JSONObject());
    } catch (final IOException | RuntimeException e) {
      LogManager.instance().log(this, Level.WARNING,
          "Cannot read '%s' to settle setting '%s' after a change whose replication outcome is unknown: it keeps the value just set",
          e, configurationFile, key);
      return;
    }
    final String fileKey = key.startsWith(GlobalConfiguration.PREFIX) ? key.substring(GlobalConfiguration.PREFIX.length()) : key;

    Object savedValue = null;
    if (savedSettings.has(fileKey) && GlobalConfiguration.findByKey(key) == null)
      // A setting nothing declares is stored as given, and fromJSON() skips it: take the file's value as it is
      savedValue = savedSettings.get(fileKey);
    else if (savedSettings.has(fileKey)) {
      // Read back the way open() and the apply read the file, so the value is coerced and stored the same way
      final ContextConfiguration saved = new ContextConfiguration();
      saved.fromJSON(new JSONObject().put("configuration", new JSONObject().put(fileKey, savedSettings.get(fileKey))).toString());
      savedValue = saved.hasValue(key) ? saved.getValue(key, null) : null;
    }
    configuration.setValue(key, savedValue);
    configurationChanged();
    // The value the file holds belongs to no change made on this node (issue #9951)
    settingTokens.remove(tokenKey(key));
  }

  /** The key {@link #settingTokens} holds {@code key}'s token under: the declared spelling, as the configuration stores it. */
  private static String tokenKey(final String key) {
    final GlobalConfiguration cfg = GlobalConfiguration.findByKey(key);
    return cfg != null ? cfg.getKey() : key;
  }

  /** The value this database's configuration stores for {@code key}, {@code null} when it stores none. */
  private Object settingValue(final String key) {
    return configuration.hasValue(key) ? configuration.getValue(key, null) : null;
  }

  /** Whether {@code configuration.json} holds the value {@code key} has in memory. Unreadable file: no. */
  private boolean isSaved(final String key) {
    final String fileKey = key.startsWith(GlobalConfiguration.PREFIX) ? key.substring(GlobalConfiguration.PREFIX.length()) : key;
    final JSONObject saved;
    try {
      saved = readSavedConfiguration().getJSONObject("configuration", new JSONObject());
    } catch (final IOException e) {
      return false;
    }
    final JSONObject current = new JSONObject(configuration.toJSON()).getJSONObject("configuration", new JSONObject());
    if (!current.has(fileKey))
      return !saved.has(fileKey);
    return saved.has(fileKey) && String.valueOf(saved.get(fileKey)).equals(String.valueOf(current.get(fileKey)));
  }

  /**
   * Fires the AFTER READ listeners, under the same re-entrancy guard as the BEFORE READ ones - see
   * {@code LocalBucket.fireBeforeReadEvents}, which owns the explanation.
   * <p>
   * This side receives the materialised record, so it does not have to load anything itself and the shipped trigger
   * adapter never did. The body of an {@code AFTER READ} trigger is arbitrary SQL or JavaScript though, and one that
   * reads its own type re-enters the read that fired it exactly as the before side would. ONE flag covers both
   * directions because it answers one question - "is a read listener running on this thread for this database?" -
   * and while one is, no read event of either kind should fire.
   */
  @Override
  public Record invokeAfterReadEvents(final Record record) {
    final Record dispatched = dispatchAfterReadEvents(record);
    return security == null ? dispatched : applyReadPolicy(record, dispatched);
  }

  private Record dispatchAfterReadEvents(final Record record) {
    // The type's own listeners and the triggers of its lineage, a trigger on a super type included (issue #10207)
    final LocalDocumentType typeEvents = record instanceof Document document ? (LocalDocumentType) document.getType() : null;

    final boolean listening = events.hasAfterReadListeners() || typeEvents != null && typeEvents.hasAfterReadListeners();
    if (!listening && !events.hasBeforeReadListenersInDatabase())
      return record;

    final DatabaseContext.DatabaseContextTL context = DatabaseContext.INSTANCE.getContextIfExists(databasePath);
    if (context == null)
      return listening ? dispatchAfterRead(record, typeEvents) : record;

    if (context.isFiringReadEvents())
      return record;

    final DeferredReadEvents deferred = context.getDeferredReadEvents();
    if (deferred != null) {
      // The BEFORE READ events were kept back too (LocalBucket.fireBeforeReadEvents)
      deferred.add(record);
      return record;
    }

    if (!listening)
      return record;

    context.setFiringReadEvents(true);
    try {
      return dispatchAfterRead(record, typeEvents);
    } finally {
      context.setFiringReadEvents(false);
    }
  }

  @Override
  public Record judgeCachedRecord(final Record cached) {
    if (security == null || !(cached instanceof final MutableDocument document) || !document.isWrittenWithRulesLifted())
      return cached;
    return applyReadPolicy(cached, cached);
  }

  /** Remembers whether {@code record}, just put in the transaction's cache, was written with the read rules lifted. */
  private void noteWriterOfCachedRecord(final Record record) {
    if (security == null || !(record instanceof final MutableDocument document))
      return;
    final DatabaseContext.DatabaseContextTL context = DatabaseContext.INSTANCE.getContextIfExists(databasePath);
    document.setWrittenWithRulesLifted(context != null && context.isReadPolicyBypassed());
  }

  /**
   * Applies the fine-grained read privileges of the bound user to a record about to be handed out: {@code null} when the record is
   * hidden (it does not exist for this user: lookups, scans, iterators and walks all skip or refuse it), otherwise the record with
   * the properties the user may not read masked. A user with no read rule (every embedded caller, and every server user whose
   * groups carry no {@code privileges}) costs one bound-user lookup and one null test.
   * <p>
   * Order is load-bearing: the conditions are evaluated BEFORE the mask is installed, so they see the stored values.
   * <p>
   * An edge is readable only when its own type rules pass and both endpoint vertices are readable. The endpoints are looked up
   * with the full read path, so they are subject to their own rules; a vertex never recurses into this step.
   *
   * @param original the record as it was loaded
   * @param result   what the read listeners made of it, possibly another record or {@code null}
   */
  private Record applyReadPolicy(final Record original, final Record result) {
    if (result == null || !(result instanceof final Document document))
      return result;
    final RID rid = document.getIdentity();
    if (rid == null)
      return result;

    final DatabaseContext.DatabaseContextTL context = DatabaseContext.INSTANCE.getContextIfExists(databasePath);
    final SecurityDatabaseUser user = context != null ? context.getCurrentUser() : null;
    if (user == null || context.isReadPolicyBypassed() || !user.hasRecordReadPolicies())
      return result;

    final TypeAccessPolicy policy = user.getAccessPolicy(rid.getBucketId());
    if (policy != null) {
      // A RELOAD READS AGAIN A RECORD THAT ALREADY CARRIES A MASK: THE CONDITIONS MUST SEE THE STORED VALUES, NOT WHAT THE LAST MASK LEFT
      if (result instanceof final ImmutableDocument immutable)
        immutable.setHiddenSet((char) 0);
      else if (result instanceof final MutableDocument mutable)
        mutable.setHiddenSet((char) 0);
      if (original != result && original instanceof final ImmutableDocument immutableOriginal)
        immutableOriginal.setHiddenSet((char) 0);
      if (!policy.canRead(document))
        return null;
    }

    if (document instanceof final Edge edge && endpointsMayBeHidden(user, edge)) {
      try {
        lookupByRID(edge.getOut(), true);
        lookupByRID(edge.getIn(), true);
      } catch (final RecordNotFoundException e) {
        return null;
      }
    }

    if (policy != null) {
      final char maskId = policy.maskIdOf(document);
      if (result instanceof final ImmutableDocument immutable)
        immutable.setHiddenSet(maskId);
      else if (result instanceof final MutableDocument mutable)
        mutable.setHiddenSet(maskId);
      if (original != result && original instanceof final ImmutableDocument immutableOriginal)
        immutableOriginal.setHiddenSet(maskId);
    }
    return result;
  }

  /**
   * Whether reading the endpoints of an edge can tell the edge is hidden: an endpoint type carries a record read rule, or the user may
   * not read it at all (which the read refuses, as it always did). With a property mask alone, or a rule on other types, no endpoint
   * can be hidden and the two reads (a third of the cost of scanning the edges) are not made.
   */
  private static boolean endpointsMayBeHidden(final SecurityDatabaseUser user, final Edge edge) {
    final int outBucket = edge.getOut().getBucketId();
    final int inBucket = edge.getIn().getBucketId();
    final TypeAccessPolicy outPolicy = user.getAccessPolicy(outBucket);
    final TypeAccessPolicy inPolicy = user.getAccessPolicy(inBucket);
    return outPolicy != null && outPolicy.hasRecordReadRules() || inPolicy != null && inPolicy.hasRecordReadRules()
        || !user.requestAccessOnFile(outBucket, SecurityDatabaseUser.ACCESS.READ_RECORD)
        || !user.requestAccessOnFile(inBucket, SecurityDatabaseUser.ACCESS.READ_RECORD);
  }

  private Record dispatchAfterRead(Record record, final LocalDocumentType typeEvents) {
    // INVOKE EVENT CALLBACKS
    // only reached when a listener is registered: dispatchAfterReadEvents returns first otherwise
    final int edgeAppend = suspendEdgeAppendForListeners(true);
    try {
      record = events.onAfterRead(record);
      if (record == null)
        return null;
      return typeEvents != null ? typeEvents.fireAfterRead(record) : record;
    } finally {
      resumeEdgeAppendAfterListeners(edgeAppend);
    }
  }

  /**
   * #11590: a record listener is the application, also when an edge append's own loads and saves fire it, so its reads are recorded
   * as the application's rather than taken for the append's (see {@link TransactionContext#suspendEdgeAppend()}). The transaction is
   * looked up only when a listener could fire for the event: with none registered, the common case, this costs one branch.
   *
   * @param listening whether a listener of the database or of the record's type is registered for the event
   *
   * @return the depth of the suspended window, 0 when none was open
   */
  private int suspendEdgeAppendForListeners(final boolean listening) {
    if (!listening)
      return 0;
    final TransactionContext tx = getTransactionIfExists();
    return tx != null ? tx.suspendEdgeAppend() : 0;
  }

  private void resumeEdgeAppendAfterListeners(final int edgeAppend) {
    if (edgeAppend > 0)
      getTransactionIfExists().resumeEdgeAppend(edgeAppend);
  }

  private void lockDatabase() {
    try {
      lockFileIO = new RandomAccessFile(lockFile, "rw");
      lockFileIOChannel = lockFileIO.getChannel();
      lockFileLock = lockFileIOChannel.tryLock();
      if (lockFileLock == null) {
        lockFileIOChannel.close();
        lockFileIO.close();
        throw new LockException(
            "Database '" + name + "' is locked by another process (path=" + new File(databasePath).getAbsolutePath() + ")");
      }

      //LogManager.instance().log(this, Level.INFO, "LOCKED DATABASE FILE '%s' (thread=%s)", null, lockFile, Thread
      // .currentThread().threadId());

    } catch (final Exception e) {
      try {
        if (lockFileIOChannel != null)
          lockFileIOChannel.close();
        if (lockFileIO != null)
          lockFileIO.close();
      } catch (final Exception e2) {
        // IGNORE
      }

      throw new LockException(
          "Database '" + name + "' is locked by another process (path=" + new File(databasePath).getAbsolutePath() +
              ")", e);
    }
  }

  private void checkDatabaseName() {
    if (name.contains("*") || name.contains(".."))
      throw new IllegalArgumentException("Invalid characters used in database name '" + name + "'");
  }

  /**
   * #8356: a graceful shutdown can reach this from two independent JVM shutdown hooks at once
   * (DatabaseFactory's registry sweep and the embedding ArcadeDBServer's own hook), and the {@code isOpen()}
   * check the caller does beforehand is not atomic with this call. The previous guard - the {@code open} flag
   * checked inside {@code closeDurableParts}'s write lock - only covered that one lambda; the async drain and
   * the per-index teardown that run before it were unguarded, so two threads both running them was silent
   * double work, and (per the reports behind this issue) the two could still end up racing inside the
   * write-locked section itself. The CAS below makes the teardown run AT MOST ONCE: a losing thread waits for
   * the winner instead of repeating (or interleaving with) any part of it, which is the "one shutdown path
   * owns the closing" behaviour the class Javadoc already promised but this method did not yet provide.
   * <p>
   * The winner's {@code drop} flag decides for both: a {@code close()} racing a {@code drop()} keeps or deletes the
   * files according to whichever took the CAS, and the loser's intent is discarded (as the old {@code open} check did).
   */
  private final AtomicBoolean   closing      = new AtomicBoolean(false);
  private final CountDownLatch  closedSignal = new CountDownLatch(1);

  /**
   * Test-only hook (issue #8356): when set, invoked on the winning thread right after it takes ownership of
   * {@link #closing} and before any teardown work runs, so a test can deterministically drive a second,
   * concurrent {@code close()} call while the first is confirmed to be in progress.
   */
  static volatile Runnable TEST_CLOSE_HOOK = null;

  /**
   * Test-only hook (issue #14191): when set, invoked on the closing thread once the close has decided what to do about the async
   * executor and flushed the indexes, right before the write-locked teardown starts. The window where a commit that crosses a
   * compaction threshold used to create the executor after the close had decided there was none to stop.
   */
  static volatile Runnable TEST_BEFORE_WRITE_LOCKED_TEARDOWN_HOOK = null;

  /**
   * Test-only hook (issue #8316): when set, invoked inside the write-locked teardown right after the instance is
   * marked closed, so a test can make a close fail at the point where it already reports itself closed.
   */
  static volatile Runnable TEST_AFTER_MARKED_CLOSED_HOOK = null;

  /**
   * Test-only hook (issue #12808): when set, invoked by {@link #drop()} on the dropping thread once the instance is closed and
   * before its files are deleted, so a test can act in the window in which the path used to be free while the files were still
   * there.
   */
  static volatile Consumer<LocalDatabase> TEST_AFTER_DROP_CLOSE_HOOK = null;

  /**
   * Test-only hook (issue #8626): when set, invoked by {@link #performRecovery()} after every file is marked unsynced and
   * before the WAL is replayed, so a test can break a data file's fsync on the instance being recovered.
   */
  static volatile Consumer<LocalDatabase> TEST_BEFORE_RECOVERY_REPLAY_HOOK = null;

  /**
   * @param keepRegistration true to leave the closed instance in the factory's registry for the caller to unregister (issue
   *                         #12808). Passed down the call, never kept in a field: only the thread that wins the closing CAS runs
   *                         the teardown, so the decision belongs to that one call and a concurrent close() cannot observe it
   *
   * @return true when this call ran the teardown, marked the instance closed, and left its registration to the caller as asked
   */
  private boolean closeInternal(final boolean drop, final boolean keepRegistration) {
    if (!closing.compareAndSet(false, true)) {
      // ANOTHER THREAD IS ALREADY CLOSING (OR HAS ALREADY CLOSED) THIS INSTANCE: WAIT FOR IT TO FINISH RATHER
      // THAN RUNNING closeSteps() A SECOND TIME CONCURRENTLY, THEN RETURN - THIS CALL IS A NO-OP.
      try {
        closedSignal.await();
      } catch (final InterruptedException e) {
        Thread.currentThread().interrupt();
      }
      return false;
    }

    // #14191: from now on async() creates no executor (it reads the flag set above under asyncLock), and one that read the flag
    // before it was set may still be creating its executor, which the steps below must find. Taking the lock waits for it: the
    // executor is published before the creator releases it, so every read of the field after this point sees the final answer.
    // Held only for the creation of an executor, never across a wait for its workers (see asyncLock)
    asyncLock.lock();
    asyncLock.unlock();

    final Runnable testHook = TEST_CLOSE_HOOK;
    if (testHook != null)
      testHook.run();

    // #7458: a point-in-time snapshot window (a backup) reads this database's files without holding its lock, so
    // the close waits for the open windows to be released BEFORE tearing anything down - the database keeps serving
    // in the meantime - and marks itself so no new window opens on it. The mark is lifted at the end whatever
    // happened: this instance is closed by then, and a later open of the same path is a new instance. The mark is
    // set inside the try so that a wait that threw could not leak it either.
    try {
      PageManager.INSTANCE.beginDatabaseClose(this);
      return closeSteps(drop, keepRegistration);
    } finally {
      PageManager.INSTANCE.endDatabaseClose(this);
      closedSignal.countDown();
    }
  }

  private boolean closeSteps(final boolean drop, final boolean keepRegistration) {
    try {
      executeCallbacks(CALLBACK_EVENT.DB_CLOSING);
    } catch (final Throwable e) {
      LogManager.instance().log(this, Level.WARNING, "Error on executing the closing callbacks of database '%s'", e, name);
    }

    // Graceful async drain FIRST, with the caller's interrupt flag INTACT so an interrupted caller bails
    // this wait fast; the warning distinguishes an interrupt from a real timeout.
    if (async != null) {
      try {
        // EXECUTE OUTSIDE LOCK
        // #5080: bound the graceful drain so a worker wedged inside a user task or callback cannot make
        // close()/drop() hang forever. On expiry, closeDurableParts() below force-shuts the workers (that
        // path is itself bounded: FORCE_EXIT offer + interrupt + a ~10s join, escalated to a second one).
        final long asyncCloseTimeout = configuration.getValueAsLong(GlobalConfiguration.ASYNC_CLOSE_TIMEOUT);
        if (!async.waitCompletion(asyncCloseTimeout)) {
          // waitCompletion also returns false when the caller thread is interrupted (it re-sets the flag
          // and returns), not only on timeout - distinguish the two so the message is accurate and never
          // prints "within 0 ms" for the wait-forever (interrupt) case.
          if (Thread.currentThread().isInterrupted())
            LogManager.instance().log(this, Level.WARNING, """
                Interrupted while draining the asynchronous tasks of database '%s' on close: forcing the \
                async workers down. A task blocked inside user code may not have completed""", name);
          else
            LogManager.instance().log(this, Level.WARNING, """
                Asynchronous tasks of database '%s' did not drain within %d ms on close: forcing the async \
                workers down. A task blocked inside user code may not have completed""", name, asyncCloseTimeout);
        }
      } catch (final Throwable e) {
        LogManager.instance()
            .log(this, Level.WARNING, """
                Error while draining the asynchronous manager during closing operation for database \
                '%s'""", e, name);
      }
    }

    // #5105 review: the DURABLE part of the close (async force-shutdown + the page flush in
    // executeInWriteLock) uses INTERRUPTIBLE steps - the bounded FORCE_EXIT offer/join, and PageManager
    // throws InterruptedIOException on a set flag. A set interrupt would therefore skip interrupting a
    // wedged worker AND truncate the flush into a needless crash-equivalent close. Run it all with the
    // flag CLEARED (unconditionally, so async == null is covered too) and restore it for the caller after.
    final boolean callerWasInterrupted = Thread.interrupted();
    try {
      return closeDurableParts(drop, keepRegistration);
    } finally {
      if (callerWasInterrupted)
        Thread.currentThread().interrupt();
    }
  }

  private boolean closeDurableParts(final boolean drop, final boolean keepRegistration) {
    if (async != null) {
      try {
        async.close();
      } catch (final Throwable e) {
        LogManager.instance()
            .log(this, Level.WARNING, """
                Error on stopping asynchronous manager during closing operation for database \
                '%s'""", e, name);
      }
    }

    // #10156: the warm-up of the indexes a schema reload re-created is index background work too, owned by the schema rather than
    // by any one index, so the loop below cannot reach it. Stopped first, before the flush it would otherwise race, and before
    // the write-locked teardown purges this database's pages from the shared read cache: a warm-up read landing after that purge
    // put a page keyed by this closed instance back into the cache (the retention #6133 removed), and on a drop it read files
    // about to be deleted (the page-parse errors #5418 names)
    try {
      schema.stopIndexWarmUp();
    } catch (final Exception e) {
      LogManager.instance().log(this, Level.WARNING, "Error on stopping the index warm-up of database '%s'", e, name);
    }

    // The columnar projections are flushed while the database is still open, as the indexes below; a drop discards them
    try {
      if (drop)
        columnarIndexManager.closeForDrop();
      else
        columnarIndexManager.close();
    } catch (final Exception e) {
      LogManager.instance().log(this, Level.SEVERE, "Error on closing the columnar indexes of database '%s'", e, name);
    }

    for (final Index idx : schema.getIndexes()) {
      final IndexInternal index = (IndexInternal) idx;

      if (!drop) {
        // FLUSH ALL INDEXES WHILE THE DATABASE IS STILL OPEN
        try {
          index.flush();
        } catch (final Exception e) {
          LogManager.instance().log(this, Level.SEVERE, "Error on flushing index %s: %s", e, idx.getName(),
              e.getMessage());
        }
      }

      // #5418: then stop whatever this index keeps running in the BACKGROUND. Nothing did before, so the vector
      // index inactivity rebuild timer outlived Database.close() and fired minutes later against a closed - or
      // by then already deleted - database: DatabaseIsClosedException, page-parse errors on dropped files, and
      // a race with JVM shutdown. Deliberately AFTER the flush above (an index whose graceful shutdown is a
      // graph build needs its build pool alive for it) and deliberately NOT index.close(), which also closes
      // the index files: those must stay open until the page flush in the write-lock section below has run,
      // and it is fileManager.close() that closes them, once, at the right point.
      try {
        index.releaseBackgroundResources();
      } catch (final Exception e) {
        LogManager.instance().log(this, Level.WARNING, "Error on releasing the background resources of index %s: %s", e,
            idx.getName(), e.getMessage());
      }
    }

    // Shutdown all Graph Analytical Views before closing the database
    try {
      GraphAnalyticalViewRegistry.shutdownAll(this);
    } catch (final Throwable e) {
      LogManager.instance().log(this, Level.WARNING,
          "Error on shutting down Graph Analytical Views during close for database '%s'", e, name);
    } finally {
      // Safety net: clear any orphaned traversal providers that were not cleaned up
      // by individual view shutdown() calls (e.g., if a view was registered directly
      // in GraphTraversalProviderRegistry without being in GraphAnalyticalViewRegistry)
      GraphTraversalProviderRegistry.clearAll(this);
    }

    final Runnable beforeTeardownHook = TEST_BEFORE_WRITE_LOCKED_TEARDOWN_HOOK;
    if (beforeTeardownHook != null)
      beforeTeardownHook.run();

    boolean tornDown = false;
    try {
      closeUnderWriteLock(drop);
      tornDown = true;
    } finally {
      // In a finally, and on the flag rather than on how the teardown ended (issue #8316): a close that marked this
      // instance closed and then threw used to skip everything below, leaving a CLOSED instance in the factory's
      // active-instance registry. The next open of the path was refused as "already in use", and the server's
      // lookup reused the dead instance instead of opening the files. An instance that is still open - the teardown
      // failed before marking it closed - keeps its registration and its PageManager reference, which is what it
      // still holds.
      // A caller that asked to keep the registration (drop(), issue #12808) is handed it only when the teardown completed:
      // one that threw propagates to that caller, which then deletes nothing, so the path is released here as before.
      if (!open && !(keepRegistration && tornDown))
        unregisterClosedInstance();
    }
    return keepRegistration && !open;
  }

  private void closeUnderWriteLock(final boolean drop) {
    executeInWriteLock(() -> {
      if (!open)
        return null;

      // #12025: listed BEFORE the instance reports itself closed, and unlisted below only once the close forced the files
      // (or deleted them). A Raft checkpoint that finds the instance closed therefore finds it listed too, whichever way the
      // close is going to end, and does not declare its pages durable on the strength of a close that may not force them
      DatabaseFactory.markClosingWithPagesAtRisk(this);

      try {
        if (async != null)
          async.close();
      } catch (final Throwable e) {
        LogManager.instance()
            .log(this, Level.WARNING, """
                Error on stopping asynchronous manager during closing operation for database \
                '%s'""", e, name);
      }

      if (drop)
        // NOT redundant with the unconditional purge further down (#6133), and it has to stay BEFORE the wait:
        // the files of a dropped database are about to be deleted, so its queued pages must leave the pipeline
        // here or the wait below would sit through a backlog that nobody will ever need on disk. The later call
        // then finds nothing left to purge and only does the forgetting, which is all a drop still needs from it.
        // dropped=true: the deferred batches of a database suspended at this point have their WAL acks released (#9881)
        PageManager.INSTANCE.removeModifiedPagesOfDatabase(this, true);

      // #4928: bounded wait. When it gives up (wedged flush / unwritable disk), this close becomes
      // CRASH-EQUIVALENT: the WAL files and the lock file are preserved below, so the next open runs
      // recovery and replays the pages that never reached the disk, instead of this close silently
      // deleting the only durable copy of them.
      boolean dataSafeOnDisk = PageManager.INSTANCE.waitAllPagesOfDatabaseAreFlushed(this);

      if (!drop && !fileManager.syncFiles()) {
        // #4934: the fsync failed, so the OS may have dropped the dirty pages (fsyncgate semantics) - the
        // pages the wait above considered flushed may never reach the platter. Deleting the WAL below would
        // then make the committed data unrecoverable after a power loss, with only a log line as evidence.
        // Treat the close as crash-equivalent instead: preserve WAL + lock file, recover on next open.
        dataSafeOnDisk = false;
      }

      // A fenced database (#5053) is waiting for exactly this close and the reopen's recovery: the flush pipeline discards its
      // queued pages, and acks their WAL entries, precisely because recovery is to replay them. Deleting the WAL here would
      // leave nothing to replay - the case of a group commit whose shared WAL flush failed after its pages were published
      if (fenceReason != null)
        dataSafeOnDisk = false;

      if (dataSafeOnDisk && !drop)
        // every page, those of the no-WAL commits included, is on disk now: a projection that flushed them all is no older than them
        columnarIndexManager.deleteNoWalMarkersAfterCleanClose();

      // spec 6.5: what the columnar trackers still hold once the pages are flushed and synced, under the write lock so no commit
      // marks a page past it (one may have landed between the columnar close and this lock): empty after a complete close flush.
      // A set that cannot be written makes the close crash-equivalent (final review B-I1): the WAL and the lock file stay, so the
      // next open replays the commits the projections did not persist and marks their pages again
      if (!drop && !columnarIndexManager.persistRecoverySet()) {
        LogManager.instance().log(this, Level.SEVERE,
            "The columnar recovery set of database '%s' cannot be written on close: its WAL is kept for the next open to recover", null, name);
        dataSafeOnDisk = false;
      }

      final boolean preserveWalForRecovery = !dataSafeOnDisk && !drop;

      if (!drop)
        try {
          // THE LAST STEP WHILE THE DATABASE IS STILL OPEN, AFTER THE INDEX FLUSHES AND UNDER THE WRITE LOCK SO NO COMMIT MOVES
          // THE FULL-TEXT COUNTERS PAST IT: A SCHEMA SERIALIZED ONCE THE DATABASE REPORTS ITSELF CLOSED CANNOT RESOLVE THE
          // BUCKETS OF ITS INDEXES, AND A CHANGE POSTPONED BY AN OPEN TRANSACTION WAS LOST (#10059)
          schema.saveBeforeClose();
        } catch (final Exception e) {
          // THE CLOSE CARRIES ON: ONE THAT FAILS HERE WOULD LEAVE THE FILES OPEN
          LogManager.instance().log(this, Level.SEVERE,
              "Error on saving the schema of database '%s' before closing it: a schema change not saved yet may be lost", e, name);
        }

      open = false;
      // the serializer must not keep a lambda that references this instance once it is closed (issue #10104)
      serializer.setImplementationChangeListener(null);

      // From here on the instance reports itself closed, so every step below must run whatever the one before it did
      // (issue #8316): the files, the WAL and the lock file are released at the end, and a failure that skipped them
      // left a closed instance holding the lock - a later close() is a no-op and cannot finish the job, and the next
      // open of the path failed on the lock. A step that throws is recorded and rethrown once the teardown is done.
      Throwable teardownFailure = null;
      try {
        final Runnable afterMarkedClosedHook = TEST_AFTER_MARKED_CLOSED_HOOK;
        if (afterMarkedClosedHook != null)
          afterMarkedClosedHook.run();

        // #4928: the give-up close leaves the stuck pages in the shared flush thread's index, referencing a
        // now-closed database - they can never be flushed once open=false (flushPage early-returns). Purge them
        // so the JVM-wide flush thread does not leak entries; their content is safe in the preserved WAL.
        // #6133: done on EVERY close, not only the give-up one. On a clean close the page purge itself is a
        // no-op - the wait above proved this database's pipeline empty - but this call is also where the
        // JVM-wide flush thread FORGETS the database: its suspend and replay-drain locks, its deferred batches,
        // its flush-progress counter and its pending-page counter are all keyed by the Database instance, as is
        // the page manager's snapshot barrier monitor. Skipping it on the common path pinned one dead
        // LocalDatabase (and everything it references) per closed database for the lifetime of
        // PageManager.INSTANCE, which any process cycling through databases pays forever.
        // dropped=drop: on a plain close the deferred batches keep their WAL acks, so the preserved WAL replays them (#9881)
        PageManager.INSTANCE.removeModifiedPagesOfDatabase(this, drop);

        PageManager.INSTANCE.removeAllReadPagesOfDatabase(this);
      } catch (final Throwable t) {
        teardownFailure = t;
      }

      try {
        final List<DatabaseContext.DatabaseContextTL> dbContexts =
            DatabaseContext.INSTANCE.removeAllContexts(databasePath);
        for (DatabaseContext.DatabaseContextTL dbContext : dbContexts) {
          if (!dbContext.transactions.isEmpty()) {
            // ROLLBACK ALL THE TX FROM LAST TO FIRST
            for (int i = dbContext.transactions.size() - 1; i > -1; --i) {
              final TransactionContext tx = dbContext.transactions.get(i);
              if (tx.isActive())
                // ROLLBACK ANY PENDING OPERATION
                tx.rollback();
            }
            dbContext.transactions.clear();
          }
        }
      } catch (final Throwable e) {
        LogManager.instance()
            .log(this, Level.WARNING, """
                Error on clearing transaction status during closing operation for database \
                '%s'""", e, name);
      }

      // One engine that fails to close must not skip the rest of the teardown below: the files, the WAL and the lock
      // file would stay held by an instance that already reports itself closed (issue #8316).
      for (final QueryEngine e : reusableQueryEngines.values()) {
        try {
          e.close();
        } catch (final Throwable t) {
          LogManager.instance().log(this, Level.WARNING, "Error on closing query engine '%s' during closing operation "
              + "for database '%s'", t, e.getLanguage(), name);
        }
      }

      // Whether the WAL was ACTUALLY preserved: either this close's flush wait gave up, or the
      // TransactionManager found unacked WAL pages (a contained flush failure, #4928). Drives the lock-file
      // decision below so the next open runs recovery exactly when there is something to recover.
      boolean walPreservedForRecovery = preserveWalForRecovery;
      // #11514: whether the close-time flush of schema.prev.json failed, which leaves the copy to the next open's recovery
      boolean schemaCopyLeftToRecovery = false;
      try {
        try {
          schema.close();
        } finally {
          // ALSO WHEN THE SCHEMA CLOSE THREW: THE COPY IT MAY NOT HAVE REACHED IS STILL OWED
          schemaCopyLeftToRecovery = !drop && schema.isPreviousSchemaCopyUnsynced();
        }
        fileManager.close();
        walPreservedForRecovery = transactionManager.close(drop, preserveWalForRecovery);
        statementCache.clear();
        reusableQueryEngines.clear();

      } catch (final Throwable e) {
        LogManager.instance()
            .log(this, Level.WARNING, """
                Error on closing internal components during closing operation for database \
                '%s'""", e, name);
      } finally {
        Profiler.INSTANCE.unregisterDatabase(LocalDatabase.this);
      }

      if (lockFile != null) {
        try {
          if (lockFileLock != null) {
            lockFileLock.release();
            //LogManager.instance().log(this, Level.INFO, "RELEASED DATABASE FILE '%s' (thread=%s)", null, lockFile,
            // Thread.currentThread().threadId());
          }
          if (lockFileIOChannel != null)
            lockFileIOChannel.close();
          if (lockFileIO != null)
            lockFileIO.close();

          if (walPreservedForRecovery)
            // #4928: leave the lock file as the unclean-shutdown marker - together with the preserved WAL it
            // makes the next open run recovery and replay the pages this close could not flush.
            LogManager.instance().log(this, Level.SEVERE,
                "Database '%s' closed with unflushed pages: the lock file and the WAL were preserved so the next open will recover them",
                null, name);
          else if (schemaCopyLeftToRecovery)
            // #11514: THE SAME MARKER MAKES THE NEXT OPEN RE-SECURE THE RECOVERY COPY OF THE SCHEMA THIS CLOSE COULD NOT FLUSH
            LogManager.instance().log(this, Level.WARNING,
                "Database '%s' closed without flushing the recovery copy of its schema: the lock file was preserved so the next open will re-secure it",
                null, name);
          else {
            if (lockFile.exists())
              Files.delete(Path.of(lockFile.getAbsolutePath()));

            if (lockFile.exists() && !lockFile.delete())
              LogManager.instance().log(this, Level.WARNING, "Error on deleting lock file '%s'", lockFile);
          }
        } catch (final IOException e) {
          // IGNORE IT
          LogManager.instance().log(this, Level.WARNING, "Error on deleting lock file '%s'", e, lockFile);
        }
      }

      // #12025: a clean close forced every file (the sync above succeeded and no WAL was left to the recovery), and a drop
      // deleted them: either way nothing of this path is at risk any more. A close that left pages to the recovery stays
      // listed until a later instance forces the files, and so does one whose teardown failed
      if (teardownFailure == null && (drop || (!walPreservedForRecovery && dataSafeOnDisk)))
        DatabaseFactory.releasePagesLeftToRecovery(this, true);

      if (teardownFailure instanceof RuntimeException runtime)
        throw runtime;
      if (teardownFailure instanceof Error error)
        throw error;
      if (teardownFailure != null)
        throw new DatabaseOperationException("Error on closing database '" + name + "'", teardownFailure);
      return null;
    });
  }

  private void unregisterClosedInstance() {
    // A no-op after a teardown that completed (its own finally already did it), and the only unregistration a teardown
    // that threw part way gets (issue #8316): a closed instance left in the JVM-wide profiler fails every stats read.
    Profiler.INSTANCE.unregisterDatabase(this);

    // Unconditional on purpose: a KILLED database (crash simulation) reaches close() with open == false and
    // must still unregister - removeActiveDatabaseInstance is naturally idempotent (false on the second
    // call), which is exactly how the pre-#4927 code stayed double-close-safe. The executor teardown stays
    // on the map-emptiness heuristic DELIBERATELY (#5070): unlike the flush thread, a shutdown
    // executor lazily re-creates itself on the next getExecutor(), so the mid-flight-open race self-heals.
    // A redundant double-close of the LAST database calls it twice (the empty map returns true again):
    // harmless, closeExecutor() is idempotent (early-returns on null/isShutdown under its class lock).
    if (DatabaseFactory.removeActiveDatabaseInstance(databasePath, this))
      GraphAnalyticalView.closeExecutor();

    // #4927: paired with the acquire in DatabaseFactory.open/create - the flush machinery is torn down by
    // the refcount reaching zero, never by the racy "was this the last registered instance" check (an open
    // in flight on another thread holds a reference before it registers, so it can no longer be pulled out
    // from under). The atomic flag makes the release EXACTLY ONCE per database instance (#5070): a
    // redundant double-close cannot steal another database's reference, and when registerActiveInstance
    // closes a same-path open race loser, the factory's catch sees the flag and does not release again.
    if (pageManagerReferenceReleased.compareAndSet(false, true))
      PageManager.INSTANCE.release();
  }

  /** #4927/#5070: whether this instance already consumed its PageManager lifecycle reference (see closeInternal). */
  private final AtomicBoolean pageManagerReferenceReleased = new AtomicBoolean(false);

  /** Increases with every instance created in this JVM, so a later open of a path has a higher one (issue #12025). */
  long getInstanceSequence() {
    return instanceSequence;
  }

  boolean isPageManagerReferenceReleased() {
    return pageManagerReferenceReleased.get();
  }

  /**
   * Takes ownership of the database before any of its content is touched: acquires the exclusive lock on
   * {@code database.lck} and settles the read-only rejection. Runs BEFORE the schema is loaded, because loading a
   * database that needs recovery writes to it - the sorted-index-build marker cleanup drops component files, and a
   * dictionary whose page never reached disk has its header page written and committed. Doing that ahead of the lock
   * let an open mutate a database another process owns.
   *
   * @return {@code true} when the marker file was present, so the WAL still has to be replayed by
   * {@link #performRecovery()} once the schema is loaded.
   */
  private boolean prepareRecovery() throws IOException {
    lockFile = new File(databasePath + "/" + NodeLocalFiles.DATABASE_LOCK_FILE_NAME);

    if (lockFile.exists()) {
      if (mode == ComponentFile.MODE.READ_ONLY) {
        // A READ_ONLY open cannot perform recovery: reject WITHOUT acquiring the exclusive write lock, so the OS file
        // lock on database.lck is never taken (and therefore cannot be leaked). The marker is left untouched so the
        // next READ_WRITE open still recovers.
        lockFile = null;
        throw new DatabaseMetadataException("Database needs recovery but has been open in read only mode");
      }

      lockDatabase();
      return true;
    }

    if (mode == ComponentFile.MODE.READ_WRITE) {
      lockFile.createNewFile();
      lockDatabase();
    } else
      lockFile = null;

    return false;
  }

  /**
   * Replays the WAL of a database that was not closed properly. Runs after the schema is loaded, because the replay
   * resolves file ids and the dictionary through the registered components.
   */
  private void performRecovery() throws IOException {
    LogManager.instance().log(this, Level.WARNING, "Database '%s' was not closed properly last time", null, name);

    // RESET THE COUNT OF RECORD IN CASE THE DATABASE WAS NOT CLOSED PROPERLY
    for (Bucket b : schema.getBuckets())
      ((LocalBucket) b).setCachedRecordCount(-1);

    // THE SAME FOR THE BM25 CORPUS COUNTERS (ISSUE #10133): THE SCHEMA HOLDS THE PAIR OF ITS LAST SAVE, THE REPLAY RESTORES
    // EVERYTHING COMMITTED AFTER IT. THE DRIFT CHECK ONLY COMPARES DOCUMENT COUNTS, SO A WORKLOAD THAT LEFT THE COUNT WHERE IT WAS
    // (A DOCUMENT REPLACED BY A LONGER ONE) WOULD KEEP THE OLD LENGTH FOREVER: THE FIRST SEARCH RESCANS UNCONDITIONALLY INSTEAD
    final int bm25Indexes = requireBM25Rescan();
    if (bm25Indexes > 0)
      LogManager.instance().log(this, Level.INFO,
          "The BM25 corpus counters of %d full-text index(es) of database '%s' will be recomputed by a full scan at their first search",
          null, bm25Indexes, name);

    executeCallbacks(CALLBACK_EVENT.DB_NOT_CLOSED);

    // #8626: A SYNC FORCES ONLY THE FILES WRITTEN SINCE THEIR LAST FSYNC, AND A CLEAN CLOSE IS WHAT LEAVES EVERY FILE
    // SYNCED FOR THE NEXT OPEN. AFTER A CRASH NOTHING IS KNOWN ABOUT WHICH WRITES OF THE DEAD PROCESS REACHED THE DISK
    // (A PROCESS CRASH LEAVES THEM IN THE OS PAGE CACHE, WHERE A LATER POWER LOSS STILL DROPS THEM), SO EVERY FILE IS
    // TREATED AS UNSYNCED UNTIL THE FIRST SUCCESSFUL SYNC
    fileManager.markAllFilesUnsynced();

    // #11514: THE SAME HOLDS FOR schema.prev.json, WHOSE FLUSH A SCHEMA WRITE DEFERS TO THE CLOSE THE CRASH SKIPPED
    schema.securePreviousSchemaCopyAfterCrash();

    final Consumer<LocalDatabase> beforeReplayHook = TEST_BEFORE_RECOVERY_REPLAY_HOOK;
    if (beforeReplayHook != null)
      beforeReplayHook.accept(this);

    transactionManager.checkIntegrity();

    // THE LOAD ABOVE, WHICH RUNS BEFORE THE REPLAY, LEFT TO IT WHAT ONLY THE WAL CAN HOLD AND LOADS THE SCHEMA AGAIN NOW:
    // - AN INDEX CREATED JUST BEFORE THE CRASH CAN HAVE ITS HEADER PAGE IN THE WAL ONLY: THE LOAD FOUND ITS FILE EMPTY AND LEFT
    //   IT OUT (#10046), AND THE REPLAY HAS JUST WRITTEN THE HEADER. A UNIQUE ONE WOULD OTHERWISE ENFORCE NOTHING UNTIL THE NEXT OPEN
    // - A PROPERTY NAME THE FLUSH HAD NOT WRITTEN TO THE DICTIONARY (ISSUE #12111): THE LOAD DID NOT REGISTER IT ITSELF, OR THE
    //   REPLAY WOULD HAVE SKIPPED THE WAL'S DICTIONARY PAGES AS SUPERSEDED BY THAT NEWER VERSION
    // THE RELOAD CARRIES THE BUCKET COUNTERS RESET ABOVE OVER, NOT THE BM25 RESCAN MARKS OF THE METADATA IT REBUILDS, SO THOSE
    // ARE SET AGAIN
    final boolean nameLeftToTheReplay = schema.endWalReplay(!transactionManager.isLastRecoveryIncomplete());
    final boolean indexCompleted = schema.hasUnavailableIndexCompletedSinceLoad();
    if (mode == ComponentFile.MODE.READ_WRITE && (nameLeftToTheReplay || indexCompleted)) {
      final String missing = nameLeftToTheReplay && indexCompleted ?
          "a property name not yet in the dictionary and the file of an index with no header page" :
          nameLeftToTheReplay ? "a property name not yet in the dictionary" : "the file of an index with no header page";
      LogManager.instance().log(this, Level.WARNING,
          "The schema load of database '%s' ahead of the WAL replay found something missing (%s): reloading the schema now that the "
              + "replay is over", null, name, missing);
      schema.load(mode, true, true);
      requireBM25Rescan();

      if (nameLeftToTheReplay) {
        // #16334: ONLY ON A NODE OF A CLUSTER, WHERE THE RELOAD REGISTERS NO NAME. ELSEWHERE THE RELOAD HAS JUST REGISTERED THEM
        final Set<String> notRestored = schema.getPropertyNamesMissingFromDictionary();
        if (!notRestored.isEmpty())
          LogManager.instance().log(this, Level.WARNING,
              "The dictionary of database '%s' does not hold the property names %s and the WAL did not either: they are left to the "
                  + "replicated log", null, name, notRestored);
      }
    }
  }

  private int requireBM25Rescan() {
    int bm25Indexes = 0;
    for (final Index index : schema.getIndexes()) {
      final FullTextIndexMetadata ftMetadata = LSMTreeFullTextIndex.metadataOf(index);
      if (ftMetadata != null && ftMetadata.isBM25()) {
        ftMetadata.requireRescan();
        ++bm25Indexes;
      }
    }
    return bm25Indexes;
  }

  /**
   * Removes any index-compaction temporary ({@code *.temp_<ext>}, see {@link PaginatedComponent#isTemporaryFileName})
   * left in the database directory (#8849). The compaction that owned it is gone - a crash or kill mid-compaction, a
   * snapshot shipped by a leader that predates #8019, a backup taken during a compaction and restored - and the
   * component scan never registers it, because its extension is not in {@link #SUPPORTED_FILE_EXT}. Without this sweep
   * it would occupy disk for the life of the node.
   * <p>
   * Safe because a temporary is never referenced across an open: both producers rename it to its final extension
   * ({@link PaginatedComponent#removeTempSuffix()}) BEFORE the schema is pointed at it, so neither the schema nor a
   * registered component can name a {@code temp_} file. Index files live only in the primary directory, never under
   * the external-property bucket path, so that is the only directory swept.
   */
  private void deleteOrphanCompactionTemporaries() {
    final File[] orphans = new File(databasePath).listFiles((dir, name) -> PaginatedComponent.isTemporaryFileName(name));
    if (orphans == null)
      return;
    for (final File orphan : orphans) {
      if (!orphan.isFile())
        continue;
      final long size = orphan.length();
      try {
        // Files.delete AND NOT File.delete: A FAILURE (PERMISSIONS, A FILE HELD OPEN ON WINDOWS) THEN CARRIES ITS
        // REASON INTO THE WARNING. IT NEVER FAILS THE OPEN - A LEFTOVER TEMPORARY COSTS DISK, NOT CORRECTNESS
        Files.delete(orphan.toPath());
        LogManager.instance().log(this, Level.INFO, "Deleted orphan index-compaction temporary file '%s' (%d bytes) from database '%s'",
            null, orphan.getName(), size, name);
      } catch (final IOException e) {
        LogManager.instance().log(this, Level.WARNING, "Cannot delete orphan index-compaction temporary file '%s' (%d bytes) from database '%s'",
            e, orphan.getName(), size, name);
      }
    }
  }

  /**
   * Removes the staging files ({@code <name>.<random>.tmp}) of the writes of {@code schema.json}, {@code schema.prev.json},
   * {@code configuration.json} and the manifest of dropped files (#14339) that a process death or a power loss interrupted
   * before their rename (#14337). Nothing else ever deletes them, so they piled up, one per interrupted write. Safe only here:
   * the open holds the exclusive lock on {@code database.lck}, and no writer of these files of this instance exists before the
   * open completes.
   */
  private void deleteInterruptedAtomicWrites() {
    final int deleted = FileUtils.deleteAtomicWriteLeftovers(new File(databasePath), LocalSchema.SCHEMA_FILE_NAME,
        LocalSchema.SCHEMA_PREV_FILE_NAME, CONFIGURATION_FILE_NAME, DroppedFilesManifest.FILE_NAME, RenamedFilesManifest.FILE_NAME);
    if (deleted > 0)
      LogManager.instance().log(this, Level.INFO, "Deleted %d temporary file(s) of interrupted writes from database '%s'", null,
          deleted, name);
  }

  /** Removes any {@code .pshadow} scratch file left behind by a snapshot window that a crash interrupted (#6075). */
  private void deleteOrphanSnapshotShadows() {
    final File[] orphans = new File(databasePath).listFiles(
        (dir, name) -> name.endsWith("." + PageSnapshot.SHADOW_FILE_EXT));
    if (orphans == null)
      return;
    for (final File orphan : orphans) {
      LogManager.instance().log(this, Level.FINE, "Deleting orphan snapshot shadow file '%s'", null, orphan.getName());
      if (!orphan.delete())
        LogManager.instance().log(this, Level.WARNING, "Cannot delete the orphan snapshot shadow file '%s'", null, orphan);
    }
  }

  private void openInternal() {
    try {
      DatabaseContext.INSTANCE.init(this);
      setLockingEnabled(configuration.getValueAsBoolean(GlobalConfiguration.BACKUP_ENABLED));

      fileManager = new FileManager(databasePath, mode, SUPPORTED_FILE_EXT, externalBucketScanPath());
      fileManager.setDroppedFileHandler(file -> PageManager.INSTANCE.deferFileDrop(wrappedDatabaseInstance, file));
      transactionManager = new TransactionManager(wrappedDatabaseInstance);
      columnarIndexManager = new ColumnarIndexManager(this);

      open = true;

      try {
        schema = new LocalSchema(wrappedDatabaseInstance, databasePath, security);

        // OWN THE DATABASE BEFORE READING IT: LOADING THE SCHEMA OF A CRASHED DATABASE WRITES TO IT.
        final boolean recoveryPending = prepareRecovery();

        // #6075 (challenge C8): the copy-on-write shadow of a snapshot window is pure scratch - recovery never reads
        // it - so a crash mid-window leaves nothing but an orphan file to delete. Only an owner of the database can say
        // that nobody has a window open (#9412): after the exclusive lock, and never for a READ_ONLY open, which takes
        // none. The extension is deliberately absent from SUPPORTED_FILE_EXT, so the FileManager scan never mistakes
        // one for a data file.
        if (mode == ComponentFile.MODE.READ_WRITE)
          deleteOrphanSnapshotShadows();

        // #8849: AN INDEX-COMPACTION TEMPORARY NEVER OUTLIVES THE PROCESS THAT BUILT IT, SO ONE FOUND AT OPEN IS AN
        // ORPHAN. ONLY A READ_WRITE OPEN DELETES IT: THAT IS THE ONE THAT NOW HOLDS THE EXCLUSIVE LOCK ON database.lck
        if (mode == ComponentFile.MODE.READ_WRITE)
          deleteOrphanCompactionTemporaries();

        // #14337: THE STAGING FILES OF schema.json, schema.prev.json AND configuration.json WRITES A KILL INTERRUPTED. HERE, ONCE
        // PER OPEN, AND NOT IN THE SCHEMA LOAD: A LOAD ALSO RUNS ON A LIVE DATABASE (HA FULL RELOAD), WHERE A WRITE CAN BE IN FLIGHT
        if (mode == ComponentFile.MODE.READ_WRITE)
          deleteInterruptedAtomicWrites();

        // #15775: A TYPE RENAME A CRASH INTERRUPTED BEFORE ITS SCHEMA WAS SAVED LEFT FILES UNDER NAMES THE SCHEMA ON DISK DOES NOT KNOW.
        // THEY GO BACK BEFORE THE SCHEMA IS LOADED, SO BEFORE A COMPONENT IS BUILT ON ANY OF THEM. ONCE PER OPEN, NOT IN THE LOAD,
        // WHICH ALSO RUNS ON A LIVE DATABASE WHERE A RENAME CAN BE IN FLIGHT. A READ_ONLY OPEN MOVES NOTHING: IT IS REFUSED WHEN A
        // FILE HAS TO MOVE
        RenamedFilesManifest.recover(wrappedDatabaseInstance, mode);

        if (fileManager.getFiles().isEmpty())
          schema.create(mode);
        else {
          // THE TIMESERIES ENGINES READ THEIR PAGES WHEN THEY ARE BUILT, SO ON A CRASHED DATABASE THEY ARE BUILT AFTER
          // THE WAL REPLAY, NOT FROM THE STALE PAGES THE SCHEMA LOAD FINDS ON DISK (ISSUE #9452). AND NO PROPERTY NAME IS
          // REGISTERED IN THE DICTIONARY BY THE LOAD WHEN A WAL REPLAY FOLLOWS: SEE LocalSchema.beginWalReplay()
          if (recoveryPending)
            schema.beginWalReplay();
          schema.load(mode, true, recoveryPending);
        }

        serializer.readConfiguration(configuration);

        // The configuration this open read may hold dates as another class than the one a REGEXP was declared against, and the
        // schema load does not search the text forms (that is paid at the declaration, not at every open). An open must not fail
        // over a constraint, so it warns (issue #10104)
        warnAboutUnsatisfiableDateRegexps("opening the database with dates held as " + serializer.getDateImplementation().getSimpleName()
            + " and datetimes as " + serializer.getDateTimeImplementation().getSimpleName());

        // From here on the class can change by routes that cannot refuse (a replicated setting, any other caller of the setter), and
        // none of them is silent. Registered after the two assignments above, which are the open's own and were just reported
        serializer.setImplementationChangeListener(() -> warnAboutUnsatisfiableDateRegexps("the class dates are held as changed"));

        // ISSUE #12234: BEFORE THE FIRST RECORD IS WRITTEN OR REPLICATED INTO THIS DATABASE
        fenceFixedWidthFloatArrays();

        if (recoveryPending) {
          try {
            performRecovery();
          } catch (final RuntimeException | Error e) {
            // The open fails: the engines it deferred are not built over a replay that did not finish. The schema is left loaded
            // with those TimeSeries types registered and engine-less, and is closed by the failed-open cleanup below
            schema.discardDeferredTimeSeriesEngines();
            throw e;
          }
          schema.openDeferredTimeSeriesEngines();
        }

        // AFTER THE WHOLE RECOVERY BLOCK, NOT INSIDE IT: A CLEAN OPEN APPLIES TOO, AND A CRASHED ONE ONLY ONCE THE WAL REPLAY MARKED
        // THE PAGES IT REWROTE
        columnarIndexManager.startApplying(recoveryPending);

        if (security != null)
          security.updateSchema(this);

        // After the WAL replay, so the passes read every committed change of the source types: a per-record materialized view lost
        // its pending delta with the crashed process (issue #11550), and a view refreshed as a whole the after-commit refresh not made
        // yet (issue #12220). Handed to the scheduler thread, never run here
        schema.recoverIncrementalMaterializedViewsAfterOpen(recoveryPending);

        // The indexes a truncate dropped and did not create again (issue #14339): after the WAL replay, so over the records it left, and
        // before the open returns, so no write comes in without their UNIQUE check. Outside any schema frame, and never failing the open
        schema.rebuildPendingIndexesAfterOpen();

        openedOn = lastUsedOn = lastUpdatedOn = System.currentTimeMillis();

        Profiler.INSTANCE.registerDatabase(this);

      } catch (final RuntimeException e) {
        open = false;
        PageManager.INSTANCE.removeAllReadPagesOfDatabase(this);
        throw e;
      } catch (final Exception e) {
        open = false;
        PageManager.INSTANCE.removeAllReadPagesOfDatabase(this);
        throw new DatabaseOperationException("Error on creating new database instance", e);
      }
    } catch (final Exception e) {
      open = false;

      // ISSUE #4511: RELEASE THE FILE LOCK AND CLOSE THE I/O RESOURCES ACQUIRED BEFORE THE FAILURE, OTHERWISE THE
      // DATABASE STAYS PERMANENTLY UNOPENABLE WITHIN THIS JVM (AND THE LOCK FILE CANNOT BE REMOVED ON WINDOWS).
      try {
        releaseResourcesOnOpenFailure(null);
      } catch (final Error cleanupError) {
        // THE ERROR PROPAGATES, BUT NOT AT THE COST OF THE REASON THE OPEN FAILED
        cleanupError.addSuppressed(e);
        throw cleanupError;
      }

      if (e instanceof DatabaseOperationException exception)
        throw exception;

      // PRESERVE THE READ_ONLY-NEEDS-RECOVERY REJECTION (AND ANY OTHER METADATA ERROR) SO THE CALLER SEES THE REASON
      // INSTEAD OF AN OPAQUE WRAPPED MESSAGE.
      if (e instanceof DatabaseMetadataException exception)
        throw exception;

      throw new DatabaseOperationException("Error on creating new database instance", e);
    } catch (final Error e) {
      // An Error (an OutOfMemoryError replaying a large WAL, a StackOverflowError, a class that failed to load) used to
      // skip the release above: the instance stayed marked open, kept database.lck locked and its WAL timer running,
      // and the path could not be opened again in this JVM until a restart. Rethrown as it is, never wrapped.
      open = false;
      try {
        PageManager.INSTANCE.removeAllReadPagesOfDatabase(this);
      } catch (final Throwable t) {
        e.addSuppressed(t);
      }
      releaseResourcesOnOpenFailure(e);
      throw e;
    }
  }

  /**
   * Releases the resources acquired during {@link #openInternal()} when the open fails partway through (issue #4511).
   * In particular it releases the JVM file lock and closes the lock-file I/O channels, the {@link FileManager} and the
   * {@link TransactionManager}. The {@code database.lck} marker is intentionally left on disk so the next open still
   * performs recovery. Every step is best-effort and isolated so a failure in one does not skip the others.
   *
   * @param primaryError the Error that failed the open, or null when an Exception did. With one, a step's failure of
   *                     any kind is attached to it as suppressed and the next step still runs: a second Error thrown
   *                     from here (an OutOfMemoryError is likely to strike again right away) would otherwise replace
   *                     the original and skip the steps after it, leaving database.lck locked. Without one, the first
   *                     Error a step raises is thrown once every step has run, with the later failures suppressed in it.
   */
  private void releaseResourcesOnOpenFailure(final Error primaryError) {
    Error pending = primaryError;

    // THE TRANSACTION CONTEXT openInternal() REGISTERED FOR THIS THREAD, FIRST, WHILE THE MANAGERS IT MAY HOLD LOCKS IN ARE STILL
    // THERE: IT BELONGS TO AN INSTANCE THAT NEVER OPENED. LEFT BEHIND, IT PINNED THAT INSTANCE FOR AS LONG AS THE THREAD LIVES AND
    // FAILED THE THREAD'S FIRST USE OF A DATABASE OF THE SAME PATH OPENED LATER, BY ANY THREAD ("Invalid transactional context
    // (different db)"). NO LIVE INSTANCE OF THE PATH CAN OWN A CONTEXT OF THIS THREAD: THE FACTORY BUILDS THIS INSTANCE UNDER THE
    // PATH'S MONITOR AND ONLY WHEN NO ACTIVE INSTANCE OF THE PATH IS REGISTERED, AND A CLOSED INSTANCE TOOK ITS CONTEXTS WITH IT
    // (removeAllContexts). EACH TRANSACTION IS ROLLED BACK ON ITS OWN: ONE THAT FAILS MUST NOT KEEP THE OUTER ONES' LOCKS HELD
    try {
      final DatabaseContext.DatabaseContextTL context = DatabaseContext.INSTANCE.removeContext(databasePath);
      if (context != null)
        for (int i = context.transactions.size() - 1; i > -1; --i) {
          try {
            final TransactionContext tx = context.transactions.get(i);
            if (tx.isActive())
              tx.rollback();
          } catch (final Throwable e) {
            pending = onOpenFailureReleaseError(pending, e, "Error on rolling back a transaction after a failed open of database '%s'",
                name);
          }
        }
    } catch (final Throwable e) {
      pending = onOpenFailureReleaseError(pending, e, "Error on clearing the transaction context after a failed open of database '%s'",
          name);
    }

    try {
      if (columnarIndexManager != null) {
        // a failed open is no clean close: nothing is flushed, the projections opened by the schema load only release their files
        columnarIndexManager.kill();
        columnarIndexManager.close();
      }
    } catch (final Throwable e) {
      pending = onOpenFailureReleaseError(pending, e, "Error on closing the columnar indexes after a failed open of database '%s'", name);
    }

    try {
      if (lockFile != null) {
        if (lockFileLock != null) {
          lockFileLock.release();
          lockFileLock = null;
        }
        if (lockFileIOChannel != null) {
          lockFileIOChannel.close();
          lockFileIOChannel = null;
        }
        if (lockFileIO != null) {
          lockFileIO.close();
          lockFileIO = null;
        }
      }
    } catch (final Throwable e) {
      pending = onOpenFailureReleaseError(pending, e, "Error on releasing lock file '%s' after a failed open", lockFile);
    }

    try {
      if (fileManager != null)
        fileManager.close();
    } catch (final Throwable e) {
      pending = onOpenFailureReleaseError(pending, e, "Error on closing file manager after a failed open of database '%s'", name);
    }

    try {
      if (transactionManager != null)
        // preserveWalFiles: an open that failed is not a clean close and must never delete the WAL. The
        // deletion branch is directory-wide and mode-blind, so a rejected open (a READ_ONLY open of a
        // database needing recovery, for instance) would otherwise remove the very WAL files the next
        // recovery-capable open needs to replay - discarding every change that had not yet reached the
        // data files. This instance may not even own a WAL pool; it never owns the right to delete one.
        transactionManager.close(false, true);
    } catch (final Throwable e) {
      pending = onOpenFailureReleaseError(pending, e, "Error on closing transaction manager after a failed open of database '%s'",
          name);
    }

    if (pending != primaryError)
      // AN ERROR OF THE EXCEPTION PATH: IT STILL PROPAGATES, BUT ONLY NOW THAT EVERY STEP RAN (ISSUE #4511: database.lck RELEASED)
      throw pending;
  }

  /**
   * One step of {@link #releaseResourcesOnOpenFailure(Error)} failed. With an Error already pending (the one that failed the
   * open, or the first one a step raised) the failure is attached to it as suppressed. Otherwise an Exception is logged and an
   * Error becomes the pending one, thrown once the last step has run.
   *
   * @return the Error pending after this failure, or null when there is none
   */
  private Error onOpenFailureReleaseError(final Error pending, final Throwable failure, final String message,
      final Object argument) {
    if (pending != null) {
      pending.addSuppressed(failure);
      return pending;
    }
    if (failure instanceof Error error)
      return error;
    LogManager.instance().log(this, Level.WARNING, message, failure, argument);
    return null;
  }

  /**
   * #5053: set when a commit fails AFTER its transaction was appended to the WAL (the point of no
   * return) but BEFORE its pages were published. From that moment the WAL and the live state diverge: the
   * transaction is durable (recovery will replay it) but invisible, and letting new transactions run would
   * let them bump the same page versions and append conflicting WAL records for the same target versions.
   * Fencing turns the divergence into the same crash-equivalent close/reopen cycle used elsewhere (#4928):
   * the orphaned record's pages were never flush-acked, so the ack-gated close preserves the WAL and the
   * lock file, and the next open replays it.
   * <p>
   * HA note: on a replica this fences the wrapped LocalDatabase too, halting replication apply until the
   * node restarts - intended: the fence surfaces exactly like a crash, and the standard restart
   * reconciliation (recovery replay, or snapshot re-install via the DatabaseReconciler) repairs the node.
   */
  private volatile String fenceReason = null;

  public void fenceForRecovery(final String reason) {
    fenceForRecovery(reason, null);
  }

  /**
   * Same as {@link #fenceForRecovery(String)}, plus the exception that crossed the WAL point of no return, if
   * one is known. Fencing is one of the most serious events a database can log - without the cause attached
   * here, the only place that exception was otherwise recorded is {@code TransactionContext.commit2ndPhase}'s
   * generic catch, at FINE (invisible under any default logging configuration): a fenced database with no
   * visible reason (#6505).
   */
  public void fenceForRecovery(final String reason, final Throwable cause) {
    if (fenceReason == null) {
      fenceReason = reason;
      LogManager.instance().log(this, Level.SEVERE,
          "Database '%s' fenced for recovery: %s. Close and reopen the database to replay the WAL", cause, name, reason);
    }
  }

  public boolean isFencedForRecovery() {
    return fenceReason != null;
  }

  /**
   * Refuses every commit carrying changes, and every schema change, with a retryable {@link NeedRetryException}
   * naming {@code reason}, until {@link #acceptWrites(String)} lifts it. Reads are unaffected.
   */
  public void refuseWrites(final String reason) {
    refuseWrites(reason, false);
  }

  /**
   * As {@link #refuseWrites(String)}, and with {@code unavailable} set the refusal is a {@link DatabaseNotAvailableException}
   * instead: the database is taken away for as long as an operator's operation lasts (a restore replacing it, issue #10689), which
   * a client must read as "not available", not as a conflict to retry at once. A refusal already standing for the same reason is
   * not added twice, and keeps the {@code unavailable} it was first given: a reason is one refusal, owned by whoever lifts it with
   * {@link #acceptWrites(String)}, so callers pass a constant.
   */
  public void refuseWrites(final String reason, final boolean unavailable) {
    synchronized (writeRefusalLock) {
      final WriteRefusal[] current = writeRefusals;
      for (final WriteRefusal refusal : current)
        if (refusal.reason().equals(reason))
          return;
      final WriteRefusal[] updated = Arrays.copyOf(current, current.length + 1);
      updated[current.length] = new WriteRefusal(reason, unavailable);
      writeRefusals = updated;
    }
  }

  /**
   * Lifts the refusal given for {@code reason} only, leaving any other in place: a server that stops waiting for its HA plugin
   * must not end the refusal a restore in progress put on the same database, nor the other way round.
   */
  public void acceptWrites(final String reason) {
    synchronized (writeRefusalLock) {
      final WriteRefusal[] current = writeRefusals;
      for (int i = 0; i < current.length; i++)
        if (current[i].reason().equals(reason)) {
          final WriteRefusal[] updated = new WriteRefusal[current.length - 1];
          System.arraycopy(current, 0, updated, 0, i);
          System.arraycopy(current, i + 1, updated, i, current.length - i - 1);
          writeRefusals = updated.length == 0 ? NO_WRITE_REFUSAL : updated;
          return;
        }
    }
  }

  /**
   * Returns once every commit that was already running has ended. A commit checks the write refusal and writes its pages under
   * the shared lock, so taking the exclusive one waits exactly for the commits that may have passed the check before a
   * {@link #refuseWrites} and are still writing: after this, no commit can complete that did not see the refusal (issue
   * #10689). A commit that goes on after leaving the lock - an HA leader replicating between its two commit phases, a schema
   * session shipping its entry - is registered with {@link #beginCommitInFlight()} before it leaves, and waited for too (issue
   * #10881). Must not be called holding the shared lock.
   *
   * @throws DatabaseOperationException when interrupted while a commit is still in flight; the interrupt flag is set again
   */
  public void awaitCommitsInFlight() {
    executeInWriteLock(() -> null);
    // Every commit that passed the refusal's check under the lock and goes on outside it registered itself before releasing the
    // lock, so after the exclusive section above the counter holds all of them, and any commit registering later saw the refusal
    if (commitsInFlightOutsideLock.get() == 0)
      return;
    synchronized (commitsInFlightDrained) {
      commitsInFlightWaiters++;
      try {
        // Normally bounded by the quorum timeout of the commits waited for. Said at WARNING while it lasts, so a wait that does not
        // end (a commit wedged on its way to the cluster) is visible to the operator whose restore it is holding up
        long nextWarning = System.nanoTime() + COMMITS_IN_FLIGHT_WARNING_NANOS;
        // Timed only as a backstop: endCommitInFlight() notifies as the counter reaches zero
        while (commitsInFlightOutsideLock.get() > 0) {
          commitsInFlightDrained.wait(100);
          if (System.nanoTime() - nextWarning >= 0 && commitsInFlightOutsideLock.get() > 0) {
            LogManager.instance().log(this, Level.WARNING,
                "Still waiting for %d commit(s) in flight on database '%s' to reach the cluster and end before going on", null,
                commitsInFlightOutsideLock.get(), name);
            nextWarning = System.nanoTime() + COMMITS_IN_FLIGHT_WARNING_NANOS;
          }
        }
      } catch (final InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new DatabaseOperationException(
            "Interrupted while waiting for " + commitsInFlightOutsideLock.get() + " commit(s) in flight on database '" + name
                + "' to end", e);
      } finally {
        commitsInFlightWaiters--;
      }
    }
  }

  /**
   * Registers a commit that has passed the write refusal's check and will go on after it releases this database's lock (issue
   * #10881), so {@link #awaitCommitsInFlight()} waits for it to end. Must be called holding this database's lock (shared or
   * exclusive), after the check, and paired with exactly one {@link #endCommitInFlight()} in a {@code finally}.
   */
  public void beginCommitInFlight() {
    commitsInFlightOutsideLock.incrementAndGet();
  }

  /** Ends what {@link #beginCommitInFlight()} registered, whatever the outcome of the commit. */
  public void endCommitInFlight() {
    if (commitsInFlightOutsideLock.decrementAndGet() == 0 && commitsInFlightWaiters > 0)
      synchronized (commitsInFlightDrained) {
        commitsInFlightDrained.notifyAll();
      }
  }

  /** The commits registered with {@link #beginCommitInFlight()} that have not ended yet. */
  public int getCommitsInFlight() {
    return commitsInFlightOutsideLock.get();
  }

  /** The reason of the first refusal {@link #refuseWrites(String)} put in place, or {@code null} when this database accepts writes. */
  public String getWriteRefusal() {
    final WriteRefusal[] current = writeRefusals;
    return current.length == 0 ? null : current[0].reason();
  }

  /**
   * Throws the refusal of {@link #refuseWrites(String)}, if one is in place: retryable, or not available when it was given so. A
   * not-available refusal wins over a retryable one standing beside it, so a client is not told to retry at once into an outage
   * that lasts as long as an operator's operation.
   */
  public void checkWritesAccepted() {
    final WriteRefusal[] current = writeRefusals;
    if (current.length == 0)
      return;
    for (final WriteRefusal refusal : current)
      if (refusal.unavailable())
        throw new DatabaseNotAvailableException("Database '" + name + "' does not accept writes: " + refusal.reason(),
            DatabaseNotAvailableException.Reason.WRITES_REFUSED);
    throw new NeedRetryException("Database '" + name + "' does not accept writes yet: " + current[0].reason());
  }

  protected void checkDatabaseIsOpen() {
    checkDatabaseIsOpen(false, null);
  }

  protected void checkDatabaseIsOpen(final boolean updateIntent, final String databaseReadOnlyErrorMessage) {
    checkDatabaseIsOpenAndGetContext(updateIntent, databaseReadOnlyErrorMessage);
  }

  /** {@link #checkDatabaseIsOpen(boolean, String)}, answering this thread's context of the database it found or created. */
  private DatabaseContext.DatabaseContextTL checkDatabaseIsOpenAndGetContext(final boolean updateIntent,
      final String databaseReadOnlyErrorMessage) {
    checkOpenAndNotFenced();
    DatabaseContext.DatabaseContextTL context = DatabaseContext.INSTANCE.getContextIfExists(databasePath);
    if (context == null)
      context = DatabaseContext.INSTANCE.init(this);

    // #8523: THIS RUNS ON EVERY SCHEMA LOOKUP AND RECORD READ OF EVERY THREAD, SO IT READS THE COARSE CLOCK (A VOLATILE)
    // RATHER THAN THE SYSTEM ONE, AND WRITES THE STAMPS ONLY WHEN THE TICK CHANGED. AN UNCONDITIONAL STORE MADE EACH CORE TAKE
    // THE CACHE LINE (SHARED WITH open AND fenceReason, READ JUST ABOVE) AWAY FROM ALL THE OTHERS: A SCAN ON 12 THREADS
    // RAN NO FASTER THAN ON ONE
    final long now = CoarseClock.currentTimeMillis();
    if (updateIntent) {
      if (mode == ComponentFile.MODE.READ_ONLY)
        throw new DatabaseIsReadOnlyException(databaseReadOnlyErrorMessage);

      if (lastUpdatedOn != now)
        lastUpdatedOn = now;
    }

    if (lastUsedOn != now)
      lastUsedOn = now;
    return context;
  }

  private void checkOpenAndNotFenced() {
    if (!open)
      throw closedException();
    if (fenceReason != null)
      // #5053: a commit failed AFTER its WAL append - the WAL holds a record whose pages were never
      // published, so the live in-memory state diverges from what recovery will reconstruct. Every further
      // operation is fenced until the database is closed (the close-time ack gate preserves the WAL, since
      // the orphaned record's pages were never flush-acked) and reopened, which replays the record.
      throw new DatabaseOperationException(
          "Database '" + name + "' is fenced after a failure past the WAL commit point: close and reopen the database to run recovery ("
              + fenceReason + ")");
  }

  /** Every create, update, restore and delete starts with it: see {@link BaseDocument#useCurrentType()} (issue #16329). */
  private static void useCurrentTypeOf(final Record record) {
    if (record instanceof BaseDocument document)
      document.useCurrentType();
  }

  private void setDefaultValues(final Record record) {
    // The rule lives in DocumentType.applyDefaultValues, shared with ApplyDefaultsStep, so the two cannot diverge
    // again on what a null-evaluating default means (issue #6134).
    if (record instanceof MutableDocument doc)
      doc.getType().applyDefaultValues(doc);
  }

  /**
   * Sleeps an exponential-backoff-with-full-jitter interval before the next transaction retry (issue #5587):
   * the window widens with every failed {@code attempt} instead of staying flat, so a transaction that has
   * already lost several races backs off further than one on its first attempt. See {@link RetryBackoff} for
   * the shared policy.
   *
   * @param attempt        zero-based count of retries already performed in this transaction
   * @param retryDelayBase the backoff window's starting size ({@link GlobalConfiguration#TX_RETRY_DELAY_BASE})
   * @param retryDelayCap  the backoff window's cap, and the on/off switch ({@link
   *                       GlobalConfiguration#TX_RETRY_DELAY})
   */
  private void delayBetweenRetries(final int attempt, final int retryDelayBase, final int retryDelayCap) {
    if (retryDelayCap > 0) {
      LogManager.instance()
          .log(this, Level.FINE, "Wait up to %d ms before the next retry for transaction commit (attempt=%d, threadId=%d)",
              RetryBackoff.windowMs(attempt, retryDelayBase, retryDelayCap), attempt + 1, Thread.currentThread().threadId());

      RetryBackoff.sleep(attempt, retryDelayBase, retryDelayCap);
    }
  }
}
