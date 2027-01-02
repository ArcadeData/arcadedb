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
package com.arcadedb.schema;

import com.arcadedb.Constants;
import com.arcadedb.ContextConfiguration;
import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseContext;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.DatabaseLinkTable;
import com.arcadedb.database.DocumentValidator;
import com.arcadedb.database.LinkedCommit;
import com.arcadedb.database.LocalDatabase;
import com.arcadedb.database.Document;
import com.arcadedb.database.ExternalValueRecord;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.database.ReadOnlyScope;
import com.arcadedb.database.Record;
import com.arcadedb.database.RecordEventsRegistry;
import com.arcadedb.database.TransactionContext;
import com.arcadedb.database.async.AsyncQuiesce;
import com.arcadedb.database.bucketselectionstrategy.BucketSelectionStrategy;
import com.arcadedb.database.bucketselectionstrategy.PartitionedBucketSelectionStrategy;
import com.arcadedb.database.bucketselectionstrategy.RoundRobinBucketSelectionStrategy;
import com.arcadedb.engine.Bucket;
import com.arcadedb.engine.Component;
import com.arcadedb.engine.ComponentFactory;
import com.arcadedb.engine.ComponentFile;
import com.arcadedb.engine.Dictionary;
import com.arcadedb.engine.DroppedFilesManifest;
import com.arcadedb.engine.FileManager;
import com.arcadedb.engine.LocalBucket;
import com.arcadedb.engine.OwnTransaction;
import com.arcadedb.engine.PageId;
import com.arcadedb.engine.PaginatedComponent;
import com.arcadedb.engine.PaginatedComponentFile;
import com.arcadedb.engine.RenamedFilesManifest;
import com.arcadedb.engine.TransactionManager;
import com.arcadedb.engine.timeseries.TimeSeriesBucket;
import com.arcadedb.engine.timeseries.TimeSeriesMaintenanceScheduler;
import com.arcadedb.engine.timeseries.TimeSeriesSealedStore;
import com.arcadedb.engine.timeseries.TimeSeriesTagDictionary;
import com.arcadedb.event.*;
import com.arcadedb.exception.AlreadyExistsException;
import com.arcadedb.exception.ConcurrentModificationException;
import com.arcadedb.exception.ConfigurationException;
import com.arcadedb.exception.DatabaseIsClosedException;
import com.arcadedb.exception.DatabaseIsReadOnlyException;
import com.arcadedb.exception.DatabaseIsReopeningException;
import com.arcadedb.exception.DatabaseMetadataException;
import com.arcadedb.exception.DatabaseOperationException;
import com.arcadedb.exception.NeedRetryException;
import com.arcadedb.exception.SchemaException;
import com.arcadedb.exception.TransactionException;
import com.arcadedb.exception.UnknownFunctionException;
import com.arcadedb.exception.ValidationException;
import com.arcadedb.function.FunctionDefinition;
import com.arcadedb.function.FunctionLibraryDefinition;
import com.arcadedb.function.FunctionLibraryFactory;
import com.arcadedb.function.FunctionMemberWithCreator;
import com.arcadedb.function.cypher.CypherFunctionDefinition;
import com.arcadedb.function.polyglot.PolyglotFunctionDefinition;
import com.arcadedb.function.polyglot.PolyglotFunctionLibraryDefinition;
import com.arcadedb.function.sql.SQLFunctionDefinition;
import com.arcadedb.graph.EdgeSegment;
import com.arcadedb.graph.StripeDirectory;
import com.arcadedb.graph.olap.GraphAnalyticalViewPersistence;
import com.arcadedb.index.Index;
import com.arcadedb.index.IndexBuildTestHooks;
import com.arcadedb.index.IndexException;
import com.arcadedb.index.IndexFactory;
import com.arcadedb.index.IndexInternal;
import com.arcadedb.index.SubMillisKeys;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.index.columnar.ColumnarIndex;
import com.arcadedb.index.columnar.ColumnarIndexFactoryHandler;
import com.arcadedb.index.columnar.ColumnarIndexManager;
import com.arcadedb.index.fulltext.LSMTreeFullTextIndex;
import com.arcadedb.index.geospatial.LSMTreeGeoIndex;
import com.arcadedb.index.hash.HashIndex;
import com.arcadedb.index.hash.HashIndexBucket;
import com.arcadedb.index.lsm.LSMTreeIndex;
import com.arcadedb.index.lsm.LSMTreeIndexAbstract;
import com.arcadedb.index.sparsevector.LSMSparseVectorIndex;
import com.arcadedb.index.sparsevector.SparsePostingLog;
import com.arcadedb.index.sparsevector.SparseSegmentComponent;
import com.arcadedb.index.lsm.LSMTreeIndexAbstract.NULL_STRATEGY;
import com.arcadedb.index.lsm.LSMTreeIndexBloomFilter;
import com.arcadedb.index.lsm.LSMTreeIndexCompacted;
import com.arcadedb.index.lsm.LSMTreeIndexMutable;
import com.arcadedb.index.vector.LSMVectorIndex;
import com.arcadedb.index.vector.LSMVectorIndexMutable;
import com.arcadedb.log.LogManager;
import com.arcadedb.query.StatementLengthLimit;
import com.arcadedb.schema.trigger.*;
import com.arcadedb.security.SecurityDatabaseUser;
import com.arcadedb.security.SecurityManager;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONFactory;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.utility.FailPoints;
import com.arcadedb.utility.FileUtils;
import com.google.gson.Gson;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.stream.JsonWriter;

import java.io.File;
import java.io.FileInputStream;
import java.io.FileWriter;
import java.io.IOException;
import java.io.StringWriter;
import java.io.UncheckedIOException;
import java.nio.channels.ClosedByInterruptException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.time.ZoneId;
import java.util.*;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;
import java.util.function.BiFunction;
import java.util.function.BiPredicate;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.LongPredicate;
import java.util.function.LongSupplier;
import java.util.function.Predicate;
import java.util.logging.Level;

/**
 * Local implementation of the database schema.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public class LocalSchema implements Schema {
  public static final String                                 DEFAULT_ENCODING              = "UTF-8";
  public static final String                                 SCHEMA_FILE_NAME              = "schema.json";
  public static final String                                 SCHEMA_PREV_FILE_NAME         = "schema.prev.json";
  /**
   * The nesting limit of the reader of the schema document, in levels. The default of the JSON library is 255, while the
   * document is written with no limit and holds values of the users (custom values, defaults), nested as they were set.
   */
  public static final int                                    SCHEMA_JSON_NESTING_LIMIT     = 1000;
  public static final String                                 CACHED_COUNT_FILE_NAME_LEGACY = "cached-count.json"; // DEPRECATED FROM v25.2.1
  public static final String                                 STATISTICS_FILE_NAME          = "statistics.json";
  /**
   * The schema extension that holds the definitions of the indexes a truncate dropped and has not created again (issue #14339),
   * see {@link PendingIndexRebuilds}. Reserved: {@link #setExtension} refuses it.
   */
  public static final String                                 PENDING_INDEX_REBUILD         = "pendingIndexRebuild";
  static final         String                                TYPES                         = "types";
  /**
   * Format version of {@link #STATISTICS_FILE_NAME}, written as a reserved top-level key and bumped whenever a
   * value the file carries stops being trustworthy when written by an older build. Version 1 means "the cached
   * record counts in this file were maintained by a build that carries the #7126 fix" (issue #8040): every build
   * up to and including 26.9.1 folded a replayed Raft entry's record-count delta twice, so a counter it persisted
   * may be wrong in either direction and nothing in the file says which. A file with no marker - which is every
   * file written before this change - therefore has its counts dropped on load, and the buckets recompute
   * authoritatively on their next {@code count()}. The marker is written back on the next clean close, so the
   * recount is paid once and never again.
   * <p>
   * The comparison is {@code >=}, and the contract that makes that right is monotonic: a bump means "counts written
   * before this version cannot be trusted", never "counts written after it cannot be read". A future change of the
   * opposite kind - one that makes a NEWER file unsafe for an older build to believe - is not expressible by
   * bumping this, and would need the older build to refuse what it does not recognise instead.
   */
  public static final int                                    STATISTICS_FORMAT_VERSION     = 1;
  /**
   * Cannot collide with a bucket name: {@link #checkValidBucketName} rejects ':' as illegal on Windows.
   */
  static final String                                        STATISTICS_FORMAT_VERSION_KEY = "@arcadedb:statisticsFormat";
  /**
   * Schema setting naming how openCypher temporals are stored (issue #9636): {@code native} for the self-describing
   * binary types, absent for a schema written by a release that stored them as text.
   */
  static final String                                        TEMPORAL_STORAGE_SETTING      = "temporalStorage";
  static final String                                        TEMPORAL_STORAGE_NATIVE       = "native";
  static final String                                        TEMPORAL_STORAGE_TEXT         = "text";
  public static final int                                    BUILD_TX_BATCH_SIZE           = 100_000;

  // The rest of the NTFS/Windows-reserved character set beyond '/', '\' and '*', which checkValidBucketName()
  // checks separately: '<', '>', ':', '"', '|' and '?'.
  private static final String                                WINDOWS_ILLEGAL_CHARS         = "<>:\"|?";

  // Windows reserves these as device names for the segment of a file name up to (and not including) the first
  // dot, regardless of what an extension or further dotted segment says: "CON.txt" is refused exactly like "CON".
  private static final Set<String>                           WINDOWS_RESERVED_NAMES        = Set.of(//
      "CON", "PRN", "AUX", "NUL",//
      "COM1", "COM2", "COM3", "COM4", "COM5", "COM6", "COM7", "COM8", "COM9",//
      "LPT1", "LPT2", "LPT3", "LPT4", "LPT5", "LPT6", "LPT7", "LPT8", "LPT9");

  /**
   * Components whose load has a side effect on ANOTHER component, so they cannot be ADDED to an already-loaded
   * schema in isolation (issue #6988):
   * <ul>
   *   <li>the dictionary is what every component resolves property names through;</li>
   *   <li>a compacted index is claimed by the mutable index that names it in its page 0 - and the claim is what
   *       {@link #sweepOrphanCompactedIndexFiles} distinguishes a live compacted file from an orphan by;</li>
   *   <li>a bloom filter is in turn claimed by its compacted index.</li>
   * </ul>
   * An entry carrying one of these falls back to the full rebuild, where every component is re-instantiated and
   * every claim is re-established in one pass.
   * <p>
   * This set governs the FIRST pass of {@link #loadIncremental} only - files with no component yet. A file that
   * already has one and was merely written into is a different question, and
   * {@link #NON_INCREMENTAL_TOUCHED_COMPONENT_EXTENSIONS} answers it.
   */
  private static final Set<String> NON_INCREMENTAL_COMPONENT_EXTENSIONS = Set.of(//
      Dictionary.DICT_EXT, //
      LSMTreeIndexCompacted.UNIQUE_INDEX_EXT, //
      LSMTreeIndexCompacted.NOTUNIQUE_INDEX_EXT, //
      LSMTreeIndexBloomFilter.FILE_EXT);

  /**
   * Components whose already-registered instance cannot be refreshed in isolation when an entry writes pages INTO
   * it, so the second pass of {@link #loadIncremental} hands the caller back to the full rebuild (issue #7266).
   * <ul>
   *   <li>a compacted index is claimed by the mutable index holding it as its sub-index, so handing the file id a
   *       new instance would leave that claim pointing at the old one;</li>
   *   <li>a bloom filter reads its directory into RAM once, in {@code loadDirectory()} by way of
   *       {@link #attachBloomFilters}, and no load hook re-reads it - so pages appended to the file leave the
   *       in-RAM directory describing the file as it was before the entry.</li>
   * </ul>
   * <b>Deliberately NOT the same set as {@link #NON_INCREMENTAL_COMPONENT_EXTENSIONS}: the dictionary is absent.</b>
   * A dictionary that ARRIVES has to be adopted by the full load, but a dictionary merely written into needs
   * nothing here - {@code TransactionManager.applyChanges} reloads it itself - and every DDL entry that adds a type
   * or a property name writes dictionary pages. Refusing on those would send the common case straight back to the
   * O(total files) rebuild issue #6988 removed, which is the cost this whole method exists to avoid.
   */
  private static final Set<String> NON_INCREMENTAL_TOUCHED_COMPONENT_EXTENSIONS = Set.of(//
      LSMTreeIndexCompacted.UNIQUE_INDEX_EXT, //
      LSMTreeIndexCompacted.NOTUNIQUE_INDEX_EXT, //
      LSMTreeIndexBloomFilter.FILE_EXT);

  // The index files a load leaves out, making no component of them, while their first page is missing (issue #10046)
  private static final Set<String> HEADER_PAGE_INDEX_EXTENSIONS = Set.of(//
      LSMTreeIndexMutable.UNIQUE_INDEX_EXT, //
      LSMTreeIndexMutable.NOTUNIQUE_INDEX_EXT);

  // The statuses an index is taken out of service from, and given back from, by the statements that drop indexes (executeDroppingFiles)
  private static final IndexInternal.INDEX_STATUS[]          AVAILABLE_ONLY                = { IndexInternal.INDEX_STATUS.AVAILABLE };
  private static final IndexInternal.INDEX_STATUS[]          UNAVAILABLE_ONLY              = { IndexInternal.INDEX_STATUS.UNAVAILABLE };
  // How long a statement that drops files waits, under the database write lock, for their committed pages to reach the disk
  private static final long                                  DROP_FLUSH_TIMEOUT_MS         = 30_000L;

  final               IndexFactory                           indexFactory                  = new IndexFactory();
  /**
   * The published schema state: the logical type graph and the two bucket-id maps derived from it, in ONE
   * immutable holder behind ONE volatile field (issue #7961, then PR #8001's review).
   * <p>
   * A REFERENCE and not a fixed map, because a load publishes a whole new graph at one instant rather than tearing
   * this one down and refilling it in place. And one holder rather than three fields, because three assigned one
   * after another left two problems a reader could hit: it could see the new graph through {@code getType()} while
   * {@code getTypeByBucketId()} still answered from the previous maps - two generations in one query - and the
   * maps were plain fields, so the contents of the {@code HashMap}s a load built were not safely published at all.
   * One volatile write of one holder settles both: a reader sees all three of the previous generation or all three
   * of the new one, and everything reachable from the holder is published with it.
   * <p>
   * The graph inside is read through {@link #typeMap()} by everything that can run while a load is in flight -
   * which includes the load itself, and {@link LocalDocumentType}/{@link TypeBuilder}, whose writes reach the graph
   * the rebuild is assembling rather than the one still being served.
   */
  private volatile    SchemaState                            published                     = SchemaState.empty();

  /**
   * One generation of the schema's published state. A record, so nothing in it can be swapped out from under a
   * reader that has taken the reference: the maps are replaced wholesale by a load, never edited in place by one.
   * <p>
   * The type map itself stays mutable - ordinary DDL adds and removes types through {@link #typeMap()} without
   * going near a load - so what this makes immutable is WHICH maps a generation consists of, not their contents. The
   * bucket maps are concurrent for the same reason: a bucket attached by DDL is added to them in place rather than by a
   * rebuild over every type (issue #10247), with readers resolving buckets lock-free meanwhile.
   */
  private record SchemaState(Map<String, LocalDocumentType> types, Map<Integer, LocalDocumentType> bucketId2TypeMap,
                             Map<Integer, LocalDocumentType> bucketId2InvolvedTypeMap) {
    private static SchemaState empty() {
      return new SchemaState(new ConcurrentHashMap<>(), new ConcurrentHashMap<>(), new ConcurrentHashMap<>());
    }
  }

  /**
   * The type graph a load is assembling, reachable only by {@link #stagingThread} until it is published (issue
   * #7961).
   * <p>
   * #7213 staged the by-NAME component maps; this is the other half of the same window. {@code readConfiguration()}
   * used to open with {@code types.clear()} and rebuild the {@link LocalDocumentType} objects in place, and
   * {@code LocalDocumentType.addIndexInternal()} binds an index into its type WHILE that runs - which is by
   * construction before the {@code onAfterSchemaLoad()} pass. So a reader resolving an index through its TYPE
   * rather than by name - {@code getType(t).getAllIndexes()}, {@code getPolymorphicIndexByProperties()}, which is
   * what SQL query planning uses to pick an index for a {@code WHERE} clause - could still obtain an
   * {@code LSMVectorIndex} whose vectors had not been loaded: a search that silently finds nothing. The same reader
   * could also see a type whose properties or buckets were only half restored, on every {@code load()} and every
   * {@code loadIncremental()}.
   * <p>
   * Held as a separate map and swapped in whole, rather than merged the way the component maps are: a load REBUILDS
   * the graph from {@code schema.json}, so a type the new one does not carry is a type that must be gone, which a
   * merge cannot express.
   */
  private final       Map<String, LocalDocumentType>         stagedTypes                   = new ConcurrentHashMap<>();

  /**
   * The graph {@link #stagedTypes} is replacing, kept from the moment the staging window opens so the
   * {@code TimeSeries} types it holds can be closed once the new graph is published - never before, which is what
   * {@code readConfiguration()} used to do to types a concurrent reader could still be holding.
   */
  private             Map<String, LocalDocumentType>         supersededTypes;
  /**
   * The bucket indexes the load in flight has announced to the open transactions, see {@link #announceNewIndexes()}, and
   * {@code null} otherwise. Only the staging thread touches it.
   */
  private             Set<String>                            announcedIndexes;

  /**
   * The bucket-id maps a load has derived from {@link #stagedTypes}, held back with it (PR #8001 review).
   * <p>
   * {@code readConfiguration()} rebuilds these from the graph it has just assembled, and it does so BEFORE the
   * barrier. Assigning them to the live fields there would let {@code getTypeByBucketId()} hand out a
   * new-generation type - carrying indexes whose {@code onAfterSchemaLoad()} has not run - while {@code getType()}
   * still answers with the previous graph, and would publish the involved-bucket map security reads through a
   * generation early. They are published in the same step as the graph they describe instead.
   */
  private             Map<Integer, LocalDocumentType>        stagedBucketId2TypeMap;
  private             Map<Integer, LocalDocumentType>        stagedBucketId2InvolvedTypeMap;
  /**
   * The owner of every bucket the load in flight has attached to a type of the graph it assembles, so the check that a
   * bucket belongs to one type only answers in one lookup instead of walking every type: once per bucket, it made opening
   * a schema of N types O(N^2) (issue #10247). Reachable by the staging thread only, like the graph it describes.
   */
  private final       Map<Integer, LocalDocumentType>        stagedBucketOwners            = new HashMap<>();
  /**
   * Set when a change left the published bucket maps behind in a way only a full {@link #rebuildBucketTypeMap()} can
   * follow (a bucket detached from its type, a type dropped): the additive changes, which are what DDL makes nearly all
   * the time, update the maps in place (issue #10247). Read and written under the database write lock DDL holds.
   * <p>
   * THE CONTRACT OF IN-PLACE MAINTENANCE: every change of which buckets a type owns or involves reports itself here, or
   * the maps go stale with nothing to say so outside of {@code -ea}, where every refresh compares them with a full
   * rebuild. The reporting sites are {@code LocalDocumentType.addBucketInternal} ({@link #bucketAttached}),
   * {@code removeBucketInternal} ({@link #bucketDetached}), the external-bucket pairing and unpairing
   * ({@link #involvedBucketAttached}, {@link #bucketMembershipChanged}), {@code LocalVertexType.addBucketInternal} (its
   * edge-list buckets), the type rename, {@link #dropType}, {@link #dropBucket} and a stripe-pool bucket created through
   * {@link #createBucket}. A new way to change a type's buckets has to report itself too.
   * <p>
   * THE GUARANTEE TO READERS. Readers resolve a bucket lock-free, but only the transactions that resolve one are excluded
   * from DDL: every site above runs under the database write lock (a DDL frame, or a load that stages its own maps), which
   * a transaction's reads and writes take shared. So no reader works on a bucket between the two puts of an attach - the
   * type map first, the involved-bucket map second - and the same lock is what makes the flag and the rebuild that
   * publishes a new generation single-writer.
   */
  private volatile    boolean                                bucketTypeMapsStale           = false;
  /**
   * How many times the bucket maps were marked stale. A rebuild resets {@link #bucketTypeMapsStale} only when this has not
   * moved since it started reading the types: a mark is a plain write that does not wait for a rebuild in flight on another
   * thread, and a reset over it would lose it (issue #13736).
   */
  private final       AtomicLong                             bucketTypeMapsStaleMarks      = new AtomicLong();
  /** Length of the last schema file written, to size the buffer of the next one (issue #10247). */
  private             int                                    lastSchemaFileLength          = 0;
  private             long                                   bucketTypeMapRebuilds         = 0;

  /**
   * The graph {@link #commitStagedPublication()} published, so {@link #endStagedPublication()} can tell an abort
   * from a commit and close only what an abort leaves behind.
   */
  private             Map<String, LocalDocumentType>         publishedFromStaging;
  private             String                                 encoding                      = DEFAULT_ENCODING;
  private final       DatabaseInternal                       database;
  private final       SecurityManager                        security;
  private final       FileSlots                              files                         = new FileSlots();
  // Concurrent for the same reason indexMap below is, and the reason is not symmetry: the bucket lookup maps are
  // written by the schema load and by DDL from arbitrary user threads while queries resolve bucket names on the
  // correctness path (LocalDocumentType.restoreExternalBuckets and ensureExternalBucketFor read it directly). A
  // plain HashMap made that publication rest on whichever file lock the two sides happened to share, and left a
  // concurrent getBuckets() free to throw ConcurrentModificationException at a reader that did nothing wrong
  // (issue #7213). Null keys and values never reach it: every put passes a component's own name, and the accessors
  // below (existsBucket, getBucketByName, getBucketByNameIfExists) null-guard the one name a caller supplies.
  final               Map<String, LocalBucket>               bucketMap                     = new ConcurrentHashMap<>();
  // Concurrent, not because the map is written often, but because it is written from threads that are not the ones
  // reading it and the reads are on the correctness path. DDL (CREATE/DROP INDEX) has always mutated it from
  // arbitrary user threads while queries resolve index names; since #6105 a compaction re-keys it too
  // ({@link #indexRenamed}), and an AUTOMATIC compaction runs on the async executor - a thread the writer whose
  // commit then has to see the new key never synchronizes with. Under a plain HashMap that publication rested on
  // whichever file lock the two sides happened to share, which is not a guarantee anyone should have to reconstruct.
  // Null keys and values never reach it, which is what makes the map type safe to change: the accessors below
  // (existsIndex, getIndexByName, dropIndexInternal, checkIndexIsNotBackingAConstraint) null-guard the one name a
  // caller supplies, and the three places that touch this field directly rather than through them pass a name that
  // cannot be null - LocalDocumentType uses the TypeIndex's own name, and ManualIndexBuilder.create() rejects a null
  // one up front, it being the only route by which a caller-supplied name reaches this map unmediated.
  protected final     Map<String, IndexInternal>             indexMap                      = new ConcurrentHashMap<>();
  // The index entries the running load read from schema.json (file and logical names): what sweepOrphanBucketIndexFiles() must
  // not touch. Filled and emptied by the loading thread, within one load
  private final       Set<String>                            indexEntriesReadAtLoad        = new HashSet<>();
  // Set once the load of the open has published: the orphan sweep runs only before it, when no build of this process can be in flight
  private volatile    boolean                                openLoadDone;
  // Whether the running load read schema.prev.json because schema.json was missing, empty or unreadable
  private             boolean                                schemaReadFromPreviousCopy;
  // #11514: whether this open has seen schema.json published by an atomic rename, which is what lets a write defer the flush of
  // schema.prev.json; and whether a write did, so close() still owes it. Both guarded by the writeSchemaFile() monitor
  private             boolean                                primaryPublishedAtomically;
  private             boolean                                previousSchemaCopyUnsynced;
  // #11514: the crash recovery found the copy lost (missing or not a whole schema) and could not rebuild it: the close rebuilds it
  private             boolean                                previousSchemaCopyNeedsRebuild;
  // #14339: the files whose drop a schema on disk has published and that are not known to be gone, by absolute path, with the checksums of
  // the schemas published since: what the manifest of dropped files has to list. Most are in the queue of the file manager too; one the
  // open could not delete, or refused to, is only here. Guarded by this monitor
  private final       Map<Path, List<String>>                publishedDrops                = new LinkedHashMap<>();
  // How many of the schemas saved since a drop was published its entry keeps the checksum of, the most recent ones
  static final        int                                    CHECKSUMS_KEPT_PER_DROP       = 16;
  // #14339: the threads swapping the result of an index compaction in, see beginIndexSwap(). Guarded by this monitor
  private final       List<Thread>                           indexSwapThreads              = new ArrayList<>(2);
  // The files the manifest on disk lists, which the next open deletes: no file may be created at one of them. Guarded by this monitor
  private final       Set<Path>                              dropsInManifest               = new HashSet<>();
  // #15775: the moves of the files of the type renames the schema on disk does not name yet, in the order they were listed, and the
  // checksum of that schema: what the manifest of renamed files lists. Empty exactly when there is no manifest. Guarded by
  // renamedFilesLock, never by this monitor: a file moves under the database write lock, which a holder of this monitor can wait for
  private final       Object                                 renamedFilesLock              = new Object();
  private final       List<RenamedFilesManifest.Entry>       renamedFiles                  = new ArrayList<>();
  private             String                                 renamedFilesSchemaChecksum;
  // The moves a rename listed in one write before it made any of them, and has not made yet. Guarded by renamedFilesLock
  private final       Set<RenamedFilesManifest.Entry>        announcedRenames              = new HashSet<>();
  // #10046: per type, the definitions of the bucket indexes whose file the last load refused for a missing header page,
  // keyed by file name. Re-emitted by LocalDocumentType.toJSON() so a save does not lose them, see readConfiguration().
  private volatile    Map<String, Map<String, JSONObject>>   unavailableIndexDefinitions   = Map.of();
  // The file names, among unavailableIndexDefinitions, of the indexes the last load left out because it refused their persisted
  // definition (issue #11568), as opposed to a file with no header page (issue #10046)
  private volatile    Set<String>                            refusedIndexDefinitionFiles   = Set.of();
  // Issue #16253: file name to logical name of the MANUAL indexes a compaction renamed and the last load left out for a missing header
  // page. Re-emitted by toJSON() so that a save does not lose the name they are dropped by
  private volatile    Map<String, String>                    lostManualIndexNames          = Map.of();
  // Between beginWalReplay() and endWalReplay(): the load of a crashed database, ahead of its WAL replay (issue #12111). Only
  // LocalDatabase.openInternal() opens and closes this window, so it is never set once the database is open
  private volatile    boolean                                walReplayPending;
  // A property name that load found missing from the dictionary and left to the replay, see dictionaryIdOfPropertyName()
  private volatile    boolean                                namesLeftToTheReplay;

  /**
   * The index and bucket components an in-flight schema load has instantiated but whose {@code onAfterSchemaLoad()}
   * has not run yet (issue #7213).
   * <p>
   * Both {@link #load(ComponentFile.MODE, boolean)} and {@link #loadIncremental} have to make a component resolvable
   * BY NAME before {@link #readConfiguration()} runs, because that is how the logical schema binds an index to its
   * type and a type to its buckets; and {@code readConfiguration()} in turn has to run before the schema hooks,
   * because a hook reads what it set - {@code LSMVectorIndexMutable.onAfterSchemaLoad()} loads the index' vectors
   * only once {@code readConfiguration()} has set its dimensions. Publishing straight into {@link #indexMap} and
   * {@link #bucketMap} therefore left a window in which {@link #getIndexByName} answered with an index whose hook
   * had not run, which for a vector index is an index with no vectors loaded: a search that silently finds nothing.
   * <p>
   * These two maps hold the new components for the length of that window. Only the thread named by
   * {@link #stagingThread} ever reads them, so no other thread can reach a component through them, and
   * {@link #commitStagedPublication()} moves them into the live maps once every hook has run. Publication is atomic
   * PER NAME rather than for the map as a whole: a concurrent lookup resolves a name to the fully initialized new
   * component or to the previous generation's, never to one in between. Both load paths leave the previous
   * generation published for the duration; the full load used to empty the maps up front, answering "not found" to
   * every concurrent lookup until it finished (issue #7963).
   * <p>
   * The loading thread itself sees straight through the barrier: {@link #lookupIndex} and {@link #lookupBucket}
   * resolve its staged components first, so the schema rebuild resolves the components it has just built exactly as
   * it did when they went into the live maps directly. Every by-name accessor on this class goes through those two.
   */
  // Plain maps, and safely so although SUCCESSIVE loads run on different threads (a database open, then the Ratis
  // apply thread on a follower): the only writes to them happen between a successful compareAndSet on
  // stagingThread and the set(null) that releases it, so the release/acquire pair on that AtomicReference orders
  // one load's last write before the next load's first read. Nothing outside that window touches them - every
  // accessor reaches them only after isStagingPublication() has answered true, which only the owning thread gets.
  private final       Map<String, IndexInternal>             stagedIndexMap                = new HashMap<>();
  // Names a load in flight withdraws from the PUBLISHED index map (issue #11568: an incremental reload refusing the definition of
  // an index it kept), with the instance each one resolved to. Withdrawn by the publication barrier, so readers keep the
  // previous generation whole until then, and an aborted load leaves them untouched
  private final       Map<String, IndexInternal>             stagedIndexWithdrawals        = new HashMap<>();
  private final       Map<String, LocalBucket>               stagedBucketMap               = new HashMap<>();

  /**
   * The FILE-ID half of the same barrier (issue #7962).
   * <p>
   * #7213 staged the by-name maps and left the file-id array published at once, because {@code readConfiguration()}
   * and the load hooks resolve SIBLING components through it while the load runs - an LSM mutable index reads its
   * compacted sub-index by file id in {@code onAfterLoad()}, and the dictionary has to be file-id-resolvable before
   * it may write a missing header page. So {@code getFileById()} kept handing a concurrent caller a component whose
   * {@code onAfterSchemaLoad()} had not run: on {@link #loadIncremental} that is a freshly built LSM vector index
   * with no vectors loaded, reachable the instant it took over the slot.
   * <p>
   * This map is that overlay. Reads go through {@link #lookupFile}, which resolves it FIRST and only for
   * {@link #stagingThread} - so the load sees the components it has just built, exactly as it did when they went
   * straight into {@code files}, and every other thread keeps seeing the slot's previous occupant until
   * {@link #commitStagedPublication()} moves the overlay into the array.
   * <p>
   * Filled by both load paths. The full {@link #load(ComponentFile.MODE, boolean)} used to empty the array on the
   * way in and refill it as it built, so a record read through the still-published previous type graph (#7961)
   * resolved its bucket BY FILE ID to nothing until the load reached that file: the "Bucket with id 'N' was not
   * found" of issue #7963. It now leaves the previous generation in every slot until the barrier, where
   * {@link #commitStagedPublication()} replaces the whole array under its lock. The one caller that resolves a file
   * id from another thread and CHANGES the component - the page manager raising a page count after a flush - is
   * reconciled there too: every staged component re-reads its page count from its file at publication.
   * <p>
   * Plain {@link HashMap}, for the same reason and with the same proof as the two maps above: only the thread that
   * won {@link #stagingThread} ever touches it, and that reference's release/acquire orders one load's last write
   * before the next load's first read.
   */
  private final       Map<Integer, Component>                stagedFiles                   = new HashMap<>();

  /**
   * Whether the load holding {@link #stagingThread} routes its file-id registrations through {@link #stagedFiles}.
   * True for both {@link #loadIncremental} and, since issue #7963, the full load.
   */
  private             boolean                                stagingFileIds;

  /**
   * Whether the load holding {@link #stagingThread} is the full {@link #load(ComponentFile.MODE, boolean)}, which
   * rebuilds every component rather than a few (issue #7963). Such a load must resolve ONLY what it has staged: the
   * published generation it is replacing is still fully reachable to everybody else, and letting the rebuild fall
   * through to it would bind the new type graph to the previous generation's components. {@link #loadIncremental}
   * does the opposite on purpose - the components it leaves untouched ARE the published ones.
   */
  private             boolean                                rebuildingEverything;

  /**
   * The thread whose load owns {@link #stagedIndexMap}/{@link #stagedBucketMap}, or {@code null} when nothing is
   * staging. Read by threads other than the loading one - every staged-aware lookup tests it, and the
   * external-bucket restore in {@link LocalDocumentType} reaches one from DDL threads too - and claimed with a
   * {@code compareAndSet} rather than a plain write, so two loads arriving at the same instant cannot both decide
   * the window is free.
   */
  private final       AtomicReference<Thread>                stagingThread                 = new AtomicReference<>();
  protected final     Map<String, Trigger>                   triggers                      = new HashMap<>();
  protected final     Map<String, MaterializedViewImpl>     materializedViews             = new BackingTypeRegistry<>();
  protected final     Map<String, ContinuousAggregateImpl> continuousAggregates          = new BackingTypeRegistry<>();
  /**
   * The owner of every backing type by the type's name, rebuilt by the two registries above on every change (issue #11020). Read on
   * every record write: empty, the common case, it costs one volatile read.
   */
  private volatile    Map<String, BackingTypeOwner>         backingTypeOwners             = Map.of();
  /** Replaced by a copy on every change, never changed in place: a reader takes no lock, and always finds a whole generation. */
  protected volatile  Map<String, JSONObject>               extensions                    = Map.of();
  // THE EXTENSION OF THE DATABASE LINKS, READ (ISSUE #15819)
  private volatile    ReadDatabaseLinks                     databaseLinks;
  /** The index names of the truncates running on this node, each with its thread (issue #14339), see {@link #truncateRunning}. */
  private final       Map<String, Thread>                   runningTruncates              = new ConcurrentHashMap<>();
  /**
   * The failed definitions (database path, index name and failure) this process reported with a SEVERE line already (issue #14339):
   * one entry per definition that failed, which an operator fixes and removes, so it stays small.
   */
  private static final Set<String>                          FAILED_DEFINITIONS_REPORTED   = ConcurrentHashMap.newKeySet();
  /**
   * What {@link #readPendingIndexRebuilds} logged it cannot read since the schema was loaded, by index name ({@code ""} for the whole
   * set of an unknown version), so it is logged once per load and not at every read. Guarded by this monitor.
   */
  private final       Set<String>                           reportedPendingIndexRebuildProblems = new HashSet<>();
  // Concurrent: its emptiness is read on every record write, to skip the trigger walk on a database without triggers
  private final       Map<String, TriggerListenerAdapter> triggerAdapters = new ConcurrentHashMap<>();
  // The views, aggregates and triggers with no creator the log has named already, so a schema reload does not repeat them
  private final       Set<String>                         reportedWithoutCreator = ConcurrentHashMap.newKeySet();
  // INCREMENTAL MATERIALIZED VIEWS LISTENING ON THE POLYMORPHIC (TRIGGER) REGISTRIES OF THEIR SOURCE TYPES (issue #10205)
  private final       AtomicInteger                       polymorphicViewListeners = new AtomicInteger();
  /**
   * The TimeSeries types whose engine waits for the WAL replay of the open in progress, {@code null} when engines are
   * built as their types are read. See {@link #openDeferredTimeSeriesEngines()}.
   */
  // Written by load() and openDeferredTimeSeriesEngines(), both on the single thread that opens the database, and by close();
  // volatile for the close() that can come from another thread
  private volatile    List<LocalTimeSeriesType>             timeSeriesEnginesAwaitingReplay;
  /**
   * The schema members that live beside {@code "types"} (triggers, materialized views, continuous aggregates,
   * function libraries, extensions) as a load in flight has restored them, or {@code null} when nothing is staging.
   * Published by {@link #publishStagedMembers()} at the same barrier as the type graph and discarded by
   * {@link #endStagedPublication()} when the load aborts, so a failed load leaves the previous generation's members
   * exactly as it found them (issue #8230).
   */
  private             StagedMembers                          stagedMembers;
  private final       String                                 databasePath;
  private final       File                                   configurationFile;
  private final       ComponentFactory                       componentFactory;
  private             Dictionary                             dictionary;
  private             String                                 dateFormat                    = GlobalConfiguration.DATE_FORMAT.getValueAsString();
  private             String                                 dateTimeFormat                = GlobalConfiguration.DATE_TIME_FORMAT.getValueAsString();
  private             TimeZone                               timeZone                      = TimeZone.getDefault();
  private             ZoneId                                 zoneId                        = ZoneId.systemDefault();
  /**
   * True for a database whose records may hold an openCypher {@code time()}, {@code localtime()}, zoned
   * {@code datetime()} or {@code duration()} as its ISO text, the way every release before the native temporal types
   * stored them (issue #9636). Decided by the schema file: one written before {@link #TEMPORAL_STORAGE_SETTING} existed
   * has none and comes from such a release; a database created since starts and stays native. Cleared only by the
   * one-off conversion ({@code CALL db.migrateLegacyTemporals()}), once the text is rewritten in the native types.
   */
  private volatile    boolean                                legacyTemporalText            = false;
  /**
   * The thread reading the schema from file, null when none does (issue #16274). A thread and not a flag: a follower reads the schema
   * again for the entries it applies while other threads use the database, and what they do is no step of that load. With a flag, a
   * schema change of theirs skipped the write lock and the database that replicates it, so a node that did not lead changed its own
   * schema. Only the loading thread writes it, so any other one reads a value that is not itself, however stale.
   */
  private volatile    Thread                                 readingThread;
  private final       AtomicLong                             dirtyGeneration               = new AtomicLong(0);
  private volatile    long                                   savedGeneration               = 0;
  /** Whether the schema was created or read once. A later load does not reset it: see {@link #isSchemaLoaded()} */
  private volatile    boolean                                loadInRamCompleted            = false;
  // True when the last readConfiguration() built the schema from schema.prev.json instead of schema.json (issue #11224)
  private volatile    boolean                                loadedFromPreviousSchema      = false;
  // Why the last readConfiguration() could not read the schema, null when it could
  private volatile    UnreadableSchema                       unreadableSchema;
  // statistics.json reflects the last graceful close: applied once on open, never over live state on a later reload.
  private             boolean                                storedStatisticsApplied     = false;
  private             boolean                                multipleUpdate                = false;
  /**
   * Non-null while {@link #dropType} is dropping its own indexes as part of removing the type entirely (issue
   * #5646 review follow-up on PR #5946). Checked by {@link #dropIndexInternal} to skip the partition-suitability
   * report for a type that is going away in the same operation - at every nesting depth, including the bucket
   * sub-index drops {@link com.arcadedb.index.TypeIndex#drop()} makes back into the public {@link #dropIndex}, which
   * a parameter on {@code dropIndexInternal} alone cannot reach. A field rather than a parameter because the
   * suppression has to cross that public-API boundary; save/restore around the cascade, matching {@link #multipleUpdate}.
   */
  private             String                                 typeBeingDropped              = null;

  /**
   * Whether a {@link #dropType} cascade is in flight, which is the one caller that severs a super-type link WITHOUT
   * meaning the subtree to stop being indexed by the ancestor (issue #7892 follow-up).
   * <p>
   * {@code dropType} unlinks the doomed type from each of its super types only so it can re-parent the SURVIVING
   * sub types onto those same super types a few lines later, and it re-links them with {@code createIndexes=false}
   * precisely because the propagated components are still on disk and still attached. A drop of "the components the
   * ancestor no longer reaches" in between is therefore reading a relationship the schema is halfway through
   * rewriting, and it takes the surviving grandchildren's components with it, with nothing to put them back.
   */
  boolean isTypeBeingDropped() {
    return typeBeingDropped != null;
  }

  /** Whether the drop in progress is the one of {@code typeName} itself. Read under the database write lock, as it is written. */
  boolean isTypeBeingDropped(final String typeName) {
    return typeName.equals(typeBeingDropped);
  }

  /** Asks a database that limits the size of the schema document whether a change fits, before the change is applied. */
  private final       SchemaDocumentSize                     documentSize;

  /** Nesting depth of {@link #recordFileChanges} frames. Read and written under the database write lock only. */
  private             int                                    recordingDepth                = 0;
  /**
   * The thread running the outermost {@link #recordFileChanges} frame, {@code null} while none is open (issue #8635).
   * Written under the database write lock; read by {@link #saveConfigurationAtTransactionEnd()} without it, hence
   * volatile.
   */
  private volatile    Thread                                 recordingThread               = null;
  /**
   * The thread running the outermost {@link #recordFileChanges} frame, from its entry to its very end (issue #13696): unlike
   * {@link #recordingThread} it is not cleared before the frame's own save, so it covers every step the frame takes under the
   * database write lock. While it is set, only that thread publishes the bucket maps. A schema save made by another thread
   * without the write lock (an index compaction swap, a vector index persisting its build state) used to rebuild them from a
   * snapshot of the type graph the frame was changing, and publish that snapshot over the frame's own maps after the frame had
   * detached a bucket. Set under this monitor, so a thread that checks it under the monitor and finds it {@code null} cannot
   * see a frame start before it has published.
   */
  private volatile    Thread                                 bucketMapsWriter              = null;
  /**
   * The thread whose outermost {@link #recordFileChanges} frame is open (issue #14339), from before the frame changes any state to after
   * the last. A frame of the same thread is nested in it, and one of another thread waits for it to end: with locking off
   * ({@code arcadedb.backup.enabled=false}) the database write lock does not keep two threads out of each other's frames. Set and cleared
   * under this monitor.
   */
  private volatile    Thread                                 frameOwner                    = null;
  /**
   * Whether another thread asked for a save while a frame was open (issue #14339). The schema the frame is changing must not reach
   * the disk half done, so that save was postponed, and nothing would repeat it: the frame writes it before it ends. Guarded by this
   * monitor, together with {@link #bucketMapsWriter}.
   */
  private             boolean                                saveOwedByTheFrame            = false;
  /**
   * Whether a save was left to the outermost {@link #recordFileChanges} frame by a nested frame or by a transaction
   * that ended inside it (issue #8635). Read only when the frame FAILS: a successful one saves unconditionally. Read
   * and written by the frame's thread under the database write lock only.
   */
  private             boolean                                recordingSavePending          = false;
  private final       AtomicLong                             versionSerial                 = new AtomicLong();
  private final       AtomicLong                             saveRequests                  = new AtomicLong();
  private volatile    UnidirectionalFlag                     unidirectionalFlag;
  private final       AtomicLong                             typesChangeSerial             = new AtomicLong();
  // Tells the types whose records hold properties a module computes (issue #12592), null while no module does
  private volatile    DerivedProperties.Provider             derivedPropertiesProvider;
  private final       Map<String, FunctionLibraryDefinition> functionLibraries             = new ConcurrentHashMap<>();
  private final       Map<Integer, Integer>                  migratedFileIds               = new ConcurrentHashMap<>();
  /**
   * The names each component file carried before a rename, per file id (issue #14585). A node of a cluster replays the Raft log
   * after a restart, which brings back the entry that created a file under its first name: this is what tells a renamed file
   * from a file id another history reused. Part of the schema, so it travels with the database (snapshot resync, backup) and
   * goes with it on a drop.
   */
  private final       Map<Integer, Set<String>>              formerFileNames               = new ConcurrentHashMap<>();
  /**
   * Logical index names whose {@link IndexInternal#getUpgradeWarning()} has already been logged. The schema is
   * re-read on every DDL and on every HA SCHEMA_ENTRY apply, and one logical index is N bucket sub-indexes, so
   * without this the advice would be repeated N times per reload forever.
   */
  private final       Set<String>                            reportedUpgradeWarnings       = ConcurrentHashMap.newKeySet();
  // Issue #13430: the work handed to runOwedInBackground() that has not run yet
  private final       AtomicInteger                          owedWorkInBackground          = new AtomicInteger();
  private              MaterializedViewScheduler              materializedViewScheduler;
  /**
   * Warms, in the background, the indexes a reload re-created cold (issue #10021). Holds no thread until it is asked to.
   */
  private final           IndexWarmUpScheduler                   indexWarmUp;
  private              TimeSeriesMaintenanceScheduler         timeSeriesMaintenanceScheduler;

  public LocalSchema(final DatabaseInternal database, final String databasePath, final SecurityManager security) {
    this.database = database;
    this.databasePath = databasePath;
    this.security = security;
    this.indexWarmUp = new IndexWarmUpScheduler(database.getName());

    componentFactory = new ComponentFactory(database);
    componentFactory.registerComponent(Dictionary.DICT_EXT, new Dictionary.PaginatedComponentFactoryHandler());
    componentFactory.registerComponent(LocalBucket.BUCKET_EXT, new LocalBucket.PaginatedComponentFactoryHandler());
    componentFactory.registerComponent(LSMTreeIndexMutable.UNIQUE_INDEX_EXT,
        new LSMTreeIndex.PaginatedComponentFactoryHandlerUnique());
    componentFactory.registerComponent(LSMTreeIndexMutable.NOTUNIQUE_INDEX_EXT,
        new LSMTreeIndex.PaginatedComponentFactoryHandlerNotUnique());
    componentFactory.registerComponent(LSMTreeIndexCompacted.UNIQUE_INDEX_EXT,
        new LSMTreeIndex.PaginatedComponentFactoryHandlerUnique());
    componentFactory.registerComponent(LSMTreeIndexCompacted.NOTUNIQUE_INDEX_EXT,
        new LSMTreeIndex.PaginatedComponentFactoryHandlerNotUnique());
    componentFactory.registerComponent(LSMTreeIndexBloomFilter.FILE_EXT,
        new LSMTreeIndexBloomFilter.PaginatedComponentFactoryHandler());
    componentFactory.registerComponent(LSMVectorIndex.FILE_EXT, new LSMVectorIndex.PaginatedComponentFactoryHandlerUnique());
    componentFactory.registerComponent(SparseSegmentComponent.FILE_EXT,
        new SparseSegmentComponent.PaginatedComponentFactoryHandler());
    componentFactory.registerComponent(SparsePostingLog.FILE_EXT, new SparsePostingLog.PaginatedComponentFactoryHandler());
    componentFactory.registerComponent(TimeSeriesBucket.BUCKET_EXT, new TimeSeriesBucket.PaginatedComponentFactoryHandler());
    componentFactory.registerComponent(TimeSeriesTagDictionary.DICT_EXT,
        new TimeSeriesTagDictionary.PaginatedComponentFactoryHandler());
    componentFactory.registerComponent(HashIndexBucket.UNIQUE_INDEX_EXT,
        new HashIndex.PaginatedComponentFactoryHandlerUnique());
    componentFactory.registerComponent(HashIndexBucket.NOTUNIQUE_INDEX_EXT,
        new HashIndex.PaginatedComponentFactoryHandlerNotUnique());
    // Note: LSMVectorIndexGraphFile is NOT registered here - it's a sub-component discovered by its parent LSMVectorIndex

    indexFactory.register(INDEX_TYPE.LSM_TREE.name(), new LSMTreeIndex.LSMTreeIndexFactoryHandler());
    indexFactory.register(INDEX_TYPE.FULL_TEXT.name(), new LSMTreeFullTextIndex.LSMTreeFullTextIndexFactoryHandler());
    indexFactory.register(INDEX_TYPE.LSM_VECTOR.name(), new LSMVectorIndex.LSMVectorIndexFactoryHandler());
    indexFactory.register(INDEX_TYPE.LSM_SPARSE_VECTOR.name(), new LSMSparseVectorIndex.LSMSparseVectorIndexFactoryHandler());
    indexFactory.register(INDEX_TYPE.GEOSPATIAL.name(), new LSMTreeGeoIndex.GeoIndexFactoryHandler());
    indexFactory.register(INDEX_TYPE.HASH.name(), new HashIndex.HashIndexFactoryHandler());
    indexFactory.register(INDEX_TYPE.COLUMNAR.name(), new ColumnarIndexFactoryHandler());
    configurationFile = new File(databasePath + File.separator + SCHEMA_FILE_NAME);
    documentSize = new SchemaDocumentSize(this, configurationFile);
  }

  @Override
  public LocalSchema getEmbedded() {
    return this;
  }

  public void create(final ComponentFile.MODE mode) {
    loadInRamCompleted = true;
    database.begin();
    try {
      dictionary = new Dictionary(database, "dictionary", databasePath + File.separator + "dictionary", mode, Dictionary.DEF_PAGE_SIZE);
      files.add(dictionary);

      database.commit();

    } catch (final Exception e) {
      LogManager.instance().log(this, Level.SEVERE, "Error on opening dictionary '%s' (error=%s)", e, databasePath, e.toString());
      database.rollback();
      throw new DatabaseMetadataException("Error on loading dictionary (error=" + e + ")", e);
    }
  }

  public void load(final ComponentFile.MODE mode, final boolean initialize) throws IOException {
    load(mode, initialize, false);
  }

  /**
   * @param deferTimeSeriesEngines registers the TimeSeries types without building their engines, for an open that
   *                               replays the WAL after this load (issue #9452). The caller MUST then call
   *                               {@link #openDeferredTimeSeriesEngines()} once the replay is over
   */
  public void load(final ComponentFile.MODE mode, final boolean initialize, final boolean deferTimeSeriesEngines)
      throws IOException {
    load(mode, initialize, deferTimeSeriesEngines, Collections.emptySet());
  }

  /**
   * @param retiringFileIds files the new generation must not have, that the previous one still reads from until the barrier
   *                        replaces it: those of a replicated compaction an HA replica retires only once this load has
   *                        published (issue #12358). Left out of the components this load builds, as if already deleted
   */
  public void load(final ComponentFile.MODE mode, final boolean initialize, final boolean deferTimeSeriesEngines,
      final Set<Integer> retiringFileIds) throws IOException {
    Objects.requireNonNull(retiringFileIds, "retiringFileIds");
    // Claim the staging window FIRST. beginStagedPublication() refuses a load that overlaps another, and a refusal
    // has to leave the schema exactly as it found it.
    // stageFileIds=true: the previous generation keeps its file-id slots until the barrier, which is what keeps the
    // previous type graph (issue #7961) able to read its records meanwhile.
    // rebuildEverything=true: the loading thread resolves only what it has staged, see isRebuildingEverything().
    beginStagedPublication(true, true);
    // The dictionary is the one component swapped in before the barrier (see below), so it is also the one a load
    // that aborts has to put back itself: the file-id array still resolves the previous instance, and serving the
    // new one by getDictionary() would split name lookups and page reloads across two in-RAM caches.
    final Dictionary previousDictionary = dictionary;
    boolean published = false;
    try {
      timeSeriesEnginesAwaitingReplay = deferTimeSeriesEngines ? new ArrayList<>() : null;
      // NOTHING is cleared (issue #7963). The previous generation - type graph (issue #7961), by-name maps and
      // file-id array alike - stays published, whole, until the new one replaces it at the barrier below, so a query
      // running on a live HA follower while this rebuild runs keeps resolving its buckets and indexes instead of
      // being told they do not exist. The rebuild stages everything it builds and sees ONLY that (see
      // isRebuildingEverything()), never the generation it is replacing.
      // The dropped files first (issue #14339): what they are is known for certain, and the next recovery reads the registered ones
      recoverPublishedDrops(mode);
      SortedIndexBuildRecoveryMarker.recoverInterruptedBuilds(database, mode);

      final Collection<ComponentFile> filesToOpen = database.getFileManager().getFiles();

      // REGISTER THE DICTIONARY FIRST
      Dictionary loadedDictionary = null;
      for (final ComponentFile file : filesToOpen) {
        if (file != null)
          if (Dictionary.DICT_EXT.equals(file.getFileExtension())) {
            loadedDictionary = (Dictionary) componentFactory.createComponent(file, mode);
            // On a reload of a live database the new instance counts the pages of the file, which lags a commit until
            // the flush thread writes the page (see Dictionary.reload()), and the committed pages the flush queue holds
            // past its end (issue #12101, see PaginatedComponent). A committed page it can still miss: one past a gap
            // in the queue (a page number reserved by a transaction that did not commit), or one the file does not
            // hold for another reason (emptied behind the committed count, see SchemaReloadDictionaryPagesNotFlushedTest).
            // Take the committed count of the instance it replaces BEFORE anything reads the names
            // or decides that the header page is missing, or the names on that page are silently dropped (a new name
            // then reuses their ids) and, for page 0 of a young database, createHeaderPageIfMissing() writes a fresh
            // page 0 over the committed one and fails its commit with a ConcurrentModificationException. The barrier
            // carries the rest over later (see the carryOverFrom() call there), which is too late for the dictionary.
            if (previousDictionary != null && previousDictionary != loadedDictionary
                && previousDictionary.getFileId() == loadedDictionary.getFileId()
                && previousDictionary.getName().equals(loadedDictionary.getName())
                && previousDictionary.getCommittedPageCount() > loadedDictionary.getCommittedPageCount()) {
              loadedDictionary.carryOverFrom(previousDictionary);
              loadedDictionary.reload();
            }
            // A copy whose dictionary the open found emptied stays reported as such across the reload (issue #11518)
            loadedDictionary.inheritHeaderPageRecreated(previousDictionary);
            registerFile(loadedDictionary);
            // Swapped in at once rather than nulled first: both instances front the same file, and a reader
            // serializing a record in the meantime needs one.
            dictionary = loadedDictionary;
            // Only now can the dictionary write a missing header page: doing so commits a transaction
            // that has to resolve the dictionary's file id, which registerFile above has just made
            // resolvable. Relevant when the database was killed before the page reached disk. Ahead of a WAL replay
            // too: the page it writes is the image of the dictionary's creation (version 1, no name), the lowest version
            // a WAL entry of that page can carry, so an entry at that version is applied again over it and every later
            // one follows. When the WAL no longer holds the creation, the replay needs this page to start from (issue
            // #12111, see Dictionary.onWalReplayCompleted())
            if (mode == ComponentFile.MODE.READ_WRITE)
              loadedDictionary.createHeaderPageIfMissing();
            break;
          }
      }

      if (loadedDictionary == null)
        throw new ConfigurationException("Dictionary file not found in database directory");

      for (final ComponentFile file : filesToOpen) {
        if (file != null && !Dictionary.DICT_EXT.equals(file.getFileExtension()) && !retiringFileIds.contains(file.getFileId())) {
          final Component pf = componentFactory.createComponent(file, mode);

          if (pf != null)
            registerLoadedComponent(pf);
        }
      }

      if (initialize)
        initComponents();

      indexEntriesReadAtLoad.clear();
      final boolean schemaRead = readConfiguration();
      if (!schemaRead) {
        if (mustKeepPreviousGeneration())
          throw new SchemaException("Cannot load the schema from '" + SCHEMA_FILE_NAME
              + "': it could not be read. The previous schema stays in place, see the log for the cause");
        throw unreadableSchemaFailure();
      }

      // Only over a schema read whole: not one read from schema.prev.json (it can predate the last indexes created, whose files
      // are no leftovers), and not one whose read failed part-way, which leaves only the index entries parsed before the error
      if (schemaRead && mode == ComponentFile.MODE.READ_WRITE && !openLoadDone && !schemaReadFromPreviousCopy)
        sweepOrphanBucketIndexFiles();
      indexEntriesReadAtLoad.clear();

      // filesDuringLoad(), not `files`: the components this load built live in the staged file-id overlay until
      // the barrier below, while the live array still carries the previous generation (issues #7962, #7963).
      final List<Component> snapshot = filesDuringLoad();
      for (final Component f : snapshot)
        if (f != null)
          f.onAfterSchemaLoad();

      // Every component is registered by now, which is what resolving a filter to its compacted index by name needs.
      attachBloomFilters(snapshot);

      if (mode == ComponentFile.MODE.READ_WRITE)
        sweepOrphanCompactedIndexFiles(snapshot);

      // Only here, with every hook run and every bloom filter attached, do the new components become reachable, by
      // name and by file id. A lookup that arrives before this point gets the previous generation's component
      // rather than one that has not finished loading itself - or, before issue #7963, than nothing at all.
      commitStagedPublication();
      published = true;
      openLoadDone = true;

      updateSecurity();
    } finally {
      if (!published) {
        if (previousDictionary != null)
          dictionary = previousDictionary;
        // Engines left waiting by a load that did not publish must not leak into the next one
        timeSeriesEnginesAwaitingReplay = null;
      }
      endStagedPublication();
    }
  }

  /**
   * Registers a component instantiated by {@link ComponentFactory} into the by-name lookup map its main component
   * belongs to, and into the file-id array. Shared by the full {@link #load(ComponentFile.MODE, boolean)} and by
   * {@link #loadIncremental} so the two paths cannot drift apart on what "registered" means.
   */
  private void registerLoadedComponent(final Component component) {
    registerInLookupMaps(component);
    registerFile(component);
  }

  /**
   * Same as {@link #registerLoadedComponent} for a file id that ALREADY has a component: the new instance takes
   * the old one's slot in a single write, so a concurrent {@link #getFileById} never observes the slot empty.
   * <p>
   * Both registrations are staged while a load is in flight - the by-name one through
   * {@link #registerInLookupMaps} (issue #7213), the file-id one through {@link #stagedFiles} (issue #7962) - so
   * {@link #getIndexByName} AND {@link #getFileById} keep answering with the component the previous load published
   * until every schema hook of this one has run. The loading thread itself resolves the new one through
   * {@link #lookupFile}, which is what the sibling lookups inside {@code readConfiguration()} and the load hooks
   * need.
   */
  private void replaceLoadedComponent(final Component component) {
    registerInLookupMaps(component);

    if (isStagingFileIds()) {
      stagedFiles.put(component.getFileId(), component);
      return;
    }

    synchronized (files) {
      files.set(component.getFileId(), component);
    }
  }

  private void registerInLookupMaps(final Component component) {
    final Object mainComponent = component.getMainComponent();
    final boolean staged = isStagingPublication();

    if (mainComponent instanceof LocalBucket bucket)
      (staged ? stagedBucketMap : bucketMap).put(component.getName(), bucket);
    else if (mainComponent instanceof IndexInternal internal)
      (staged ? stagedIndexMap : indexMap).put(component.getName(), internal);
  }

  /**
   * Whether THIS thread is the one running a load that is staging its components (issue #7213). Every staged-aware
   * accessor below tests this rather than merely "is a load running", so a component in {@link #stagedIndexMap} is
   * reachable only by the load that built it.
   */
  public boolean isLoadingOnCurrentThread() {
    return isStagingPublication();
  }

  private boolean isStagingPublication() {
    return stagingThread.get() == Thread.currentThread();
  }

  /** Whether THIS thread's load stages its file-id registrations (issues #7962, #7963). */
  private boolean isStagingFileIds() {
    return stagingFileIds && isStagingPublication();
  }

  /**
   * Whether THIS thread is running the full rebuild, and must therefore resolve nothing but what it has staged: the
   * published generation is the one it is replacing (issue #7963).
   */
  private boolean isRebuildingEverything() {
    return rebuildingEverything && isStagingPublication();
  }

  /**
   * The factory that turns a {@link ComponentFile} into its {@link Component}. Package-visible so the regression
   * test for issue #7213 can register a handler whose {@code onAfterSchemaLoad()} blocks: holding a load inside the
   * window between publication and the schema hooks is the only way to observe that window from another thread.
   */
  ComponentFactory getComponentFactory() {
    return componentFactory;
  }

  /**
   * Opens the window in which a load's new components are held back from {@link #indexMap}/{@link #bucketMap}.
   * Paired with {@link #commitStagedPublication()} on the way out, and with {@link #endStagedPublication()} in a
   * {@code finally} so a load that throws leaves nothing staged behind.
   */
  private void beginStagedPublication(final boolean stageFileIds, final boolean rebuildEverything) {
    // ONE load at a time per schema, and the refusal is loud on purpose. Two loads sharing these maps would have the
    // second clear the first one's staged components and take `stagingThread` from under it, so the first would
    // commit nothing and the schema would come up missing whatever it had staged - silently, on a database that
    // opened. Concurrent loads already corrupt each other through the `files.clear()` at the head of load(), so this
    // is not a new restriction; it is the first place that says so out loud rather than leaving the next caller to
    // find out from a schema that lost half its indexes.
    final Thread current = Thread.currentThread();
    if (!stagingThread.compareAndSet(null, current)) {
      // compareAndSet and not "read, test, write": the whole point is to refuse a load that arrives at the same
      // instant as another, and a check-then-act on a volatile field lets both of them pass the check.
      final Thread other = stagingThread.get();
      throw new IllegalStateException(
          "A schema load is already in flight on thread '" + (other != null ? other.getName() : "?") + "'"
              + (other == current ? " (this one)" : "") + ": loads of the same schema cannot overlap");
    }

    stagingFileIds = stageFileIds;
    rebuildingEverything = rebuildEverything;
    stagedIndexMap.clear();
    stagedBucketMap.clear();
    stagedFiles.clear();
    // The graph the load is about to assemble, and the one it is replacing (issue #7961). The superseded one is
    // remembered rather than dropped: its TimeSeries types own engines that have to be closed, and closing them
    // before the replacement is published would close them under readers still holding the old graph.
    stagedTypes.clear();
    stagedBucketOwners.clear();
    supersededTypes = published.types();
    stagedMembers = new StagedMembers(timeZone, zoneId, dateFormat, dateTimeFormat, legacyTemporalText, versionSerial.get());
  }

  /**
   * Publishes everything staged by this thread's load, which is what makes the new components reachable by name.
   * {@code putAll} on a {@link ConcurrentHashMap} is a sequence of single puts, so this is atomic per NAME and not
   * for the map as a whole - and per name is exactly the guarantee issue #7213 asks for: no lookup can resolve a
   * name to a component whose {@code onAfterSchemaLoad()} has not run.
   */
  private void commitStagedPublication() {
    if (!isStagingPublication())
      return;

    // Before anything of the new generation is reachable, and while what it replaces still is
    announceNewIndexes();
    // On the types this load is about to publish, which nothing reaches yet: the swap below brings each type with its listeners
    // (issue #16347). Here, before the first map is touched: a load that fails while it builds them has published nothing
    prepareStagedListeners();

    // The file-id slots first of all (issue #7962): a component resolvable by NAME whose file id still answers with
    // the previous generation - or with nothing - is the mismatch this ordering exists to rule out. Nothing
    // resolves the other way round, so no reader can be caught between the two.
    if (rebuildingEverything || !stagedFiles.isEmpty())
      synchronized (files) {
        // The full rebuild REPLACES the array (issue #7963): a slot it did not stage belongs to a file the new
        // generation does not have. The new table is built aside and published in one step (issue #8634), so a
        // lock-free reader never sees it half rewritten.
        Component[] table = files.toArray();
        if (rebuildingEverything)
          for (int i = 0; i < table.length; ++i)
            if (!stagedFiles.containsKey(i))
              table[i] = null;

        for (final Map.Entry<Integer, Component> entry : stagedFiles.entrySet()) {
          final int fileId = entry.getKey();
          if (table.length < fileId + 1)
            table = Arrays.copyOf(table, fileId + 1);
          final Component component = entry.getValue();
          // A page committed or flushed while this load ran raised the page count of the component that was
          // published THEN, the previous generation's, and not the one staged here. Neither source alone is the
          // truth: the file lags a commit until the flush thread writes the page (see Dictionary.reload()), and
          // the previous instance misses nothing only up to this point. So the larger of the two, and
          // updatePageCount() never lowers what the staged instance already counts. A page flushed after this
          // point resolves its component under this same lock, so it reaches the new instance; a write that
          // resolved the previous one before it had written its page before, and the file size covers it.
          if (component instanceof PaginatedComponent paginated && paginated.getComponentFile() != null) {
            final Component previous = table[fileId];
            // Everything else a running transaction reserved on the previous instance - the page numbers it was
            // handed, the new pages and slots it owns until it ends - has to survive the swap too, or the new
            // instance hands them out again (issue #9835). The component knows what that is; see carryOverFrom().
            if (previous instanceof PaginatedComponent previousPaginated && previous.getName().equals(component.getName()))
              paginated.carryOverFrom(previousPaginated);
            try {
              paginated.updatePageCount((int) (paginated.getComponentFile().getSize() / paginated.getPageSize()));
            } catch (final IOException e) {
              LogManager.instance().log(this, Level.WARNING, "Cannot refresh the page count of '%s' on schema reload", e,
                  component.getName());
            }
          }
          table[fileId] = component;
        }
        files.replaceAll(table);
      }

    // What the maps serve right now, taken before they change, so the instances this publication retires can be
    // released once it is done (issue #8310). Skipped when nothing is staged, which leaves nothing to replace.
    final Set<IndexInternal> previousIndexes;
    // The names of the indexes whose successor has to be warmed once published (issue #10021): the replaced instances that
    // had something resident, plus the ones a previous reload already asked to warm and has not got to yet - re-created
    // twice before warm, they must not fall out of the chain. Read here, while the instances are still the published ones.
    final Set<String> namesToWarm;
    // Read ONCE for the whole publication: the two decisions below (who to warm, and after how long) must agree, and the setting
    // can be changed at any moment
    final long warmUpDelayMs = warmUpDelayMs();
    if (rebuildingEverything || !stagedIndexMap.isEmpty() || !stagedIndexWithdrawals.isEmpty()) {
      previousIndexes = Collections.newSetFromMap(new IdentityHashMap<>(indexMap.size()));
      previousIndexes.addAll(indexMap.values());
      namesToWarm = indexesToWarm(previousIndexes, warmUpDelayMs);
    } else {
      previousIndexes = null;
      namesToWarm = null;
    }

    // Buckets first, and the order is not arbitrary: a published index names the bucket it is associated with, so
    // publishing indexes first would let a reader resolve an index by name a few instructions before the bucket it
    // points at is resolvable. Nothing points the other way.
    bucketMap.putAll(stagedBucketMap);
    indexMap.putAll(stagedIndexMap);
    // only a name still resolving to the instance the load withdrew, which nothing staged under it replaced
    for (final Map.Entry<String, IndexInternal> withdrawal : stagedIndexWithdrawals.entrySet())
      if (!stagedIndexMap.containsKey(withdrawal.getKey()))
        indexMap.remove(withdrawal.getKey(), withdrawal.getValue());

    // The full rebuild REPLACES the maps too, and drops what it did not stage only AFTER the put: a name both
    // generations carry never goes unresolvable, not even for an instant (issue #7963). Indexes before buckets,
    // the reverse of the put and for the same reason.
    if (rebuildingEverything) {
      indexMap.keySet().retainAll(stagedIndexMap.keySet());
      bucketMap.keySet().retainAll(stagedBucketMap.keySet());
    }

    // The type graph goes last and goes whole (issue #7961). A reader that resolves an index through its type
    // reaches it only from here on, by which point every component's onAfterSchemaLoad() has run - and it sees
    // either the previous graph entire or the new one entire, never a type mid-rebuild, because what changes is
    // one reference and not the contents of a map somebody may be walking.
    //
    // Last, and therefore AFTER the two maps above, which leaves a window where getIndexByName() answers with a
    // new-generation index while getType() still answers with the old-generation type. That window is harmless in
    // the one direction it could matter (PR #8001 review): a LocalDocumentType holds its own TypeIndex references
    // in indexesByProperties and never resolves an index through indexMap, so no reader that goes THROUGH a type
    // can observe the mismatch. The reverse order would not be harmless - it would publish a type graph pointing
    // at indexes whose names do not resolve yet - which is why this order and not the other one.
    final Map<String, LocalDocumentType> publishedTypes = new ConcurrentHashMap<>(stagedTypes);
    final Map<String, LocalDocumentType> superseded = supersededTypes;

    // A COPY of the staged graph, not a merge with the live one - so a type written to the previous generation
    // while this load ran is discarded the instant this publishes (PR #8001 review asked for this to be stated
    // rather than assumed). Before the graph was staged at all, readConfiguration() cleared and refilled the same
    // map instance, so such a write was at least landing in the map that survived; the failure mode has changed
    // from "racy, might survive" to "deterministically lost", which is only acceptable because no such write
    // exists:
    //
    //   - load() runs from LocalDatabase.open(), before the database is open for business. There is no session to
    //     issue DDL yet;
    //   - loadIncremental(), and the load() it falls back to, run from ArcadeStateMachine.applySchemaEntry on the
    //     single Ratis apply thread, where the entry being applied IS the DDL. A follower does not execute local
    //     DDL of its own - it forwards it to the leader and receives it back as an entry - so there is nothing to
    //     race with, and entries are applied one at a time in log order.
    //
    // beginStagedPublication() already refuses a second overlapping LOAD. What is written down here is the other
    // half: that nothing else is concurrently mutating the graph either. A caller that breaks that has to publish
    // by merge instead, and nothing here would raise to tell it so.
    //
    // ONE volatile write, carrying the graph and both maps derived from it. getType(), getTypeByBucketId() and
    // getInvolvedTypeByBucketId() therefore cannot be caught answering from two different generations, and the
    // maps the load built are safely published rather than handed over through a plain field (PR #8001 review).
    final SchemaState previous = published;
    final Set<RecordEventsRegistry> listenersKept = pairWithReplaced(superseded, previous.bucketId2TypeMap(), publishedTypes);
    final Map<LocalDocumentType, Map<Integer, LocalDocumentType>> splitTypes = findSplitTypes(superseded, previous.bucketId2TypeMap(),
        publishedTypes);
    final Map<LocalDocumentType, LocalDocumentType> pairedWithSplit = new IdentityHashMap<>();
    if (!splitTypes.isEmpty())
      for (final LocalDocumentType type : publishedTypes.values())
        for (final LocalDocumentType split : splitTypes.keySet())
          if (type != split && type.isPairedWith(split)) {
            pairedWithSplit.put(split, type);
            type.startIncarnation();
            break;
          }
    // Before the swap, so that no commit reads a changed declaration without its sequence...
    final boolean declarationsChanged = takeDeclarationSequences(superseded, publishedTypes);
    // Nothing fails from here to the swap. The writes ask this map whether any trigger listens at all: it must say so before
    // the first of them finds a type of the new generation, and the listeners it gives up leave it only after (issue #16347)
    announceStagedTriggerListeners();
    published = new SchemaState(publishedTypes,
        stagedBucketId2TypeMap != null ? stagedBucketId2TypeMap : previous.bucketId2TypeMap(),
        stagedBucketId2InvolvedTypeMap != null ? stagedBucketId2InvolvedTypeMap : previous.bucketId2InvolvedTypeMap());
    publishedFromStaging = publishedTypes;
    // Before the registration: a transaction the new indexes are not hidden from has seen it, so its saves feed them (issue #16316)
    if (superseded != null) {
      for (final LocalDocumentType type : publishedTypes.values())
        type.markCurrent();
      for (final Map.Entry<LocalDocumentType, Map<Integer, LocalDocumentType>> split : splitTypes.entrySet())
        split.getKey().markSplit(split.getValue(), pairedWithSplit.get(split.getKey()));
      for (final LocalDocumentType type : superseded.values())
        if (publishedTypes.get(type.getName()) != type)
          type.markSuperseded();
    }
    registerAnnouncedIndexes();
    // ...and after it, for the records saved in between, validated against the previous generation
    if (declarationsChanged)
      takeDeclarationSequences(superseded, publishedTypes);
    publishStagedMembers();
    // The staged load rebuilt the bucket map before this swap, while readers still saw the previous graph: an answer
    // derived from the types in that window describes the old generation (issue #8625)
    typesChanged();

    // Only now, with nothing able to reach them through the schema any more. A TimeSeries type owns an engine with
    // open files; the rebuild has already opened a fresh one per type, so leaving these behind would leak them.
    // Never the types the new graph carries: a rebuild that reused an instance would otherwise close the live one.
    if (superseded != null && !superseded.isEmpty()) {
      // The survivors as an identity SET, built once. containsValue() is itself a scan, so asking it per superseded
      // type made this O(superseded x published) - and a follower rebuilds its schema once per applied entry, on
      // schemas that reach four figures of types (issue #6982 reported 1209). By identity because what must not be
      // closed is the very INSTANCE the new graph is serving, whatever it calls itself (PR #8001 review).
      final Set<LocalDocumentType> survivors = Collections.newSetFromMap(new IdentityHashMap<>(publishedTypes.size()));
      survivors.addAll(publishedTypes.values());

      for (final LocalDocumentType type : superseded.values()) {
        if (survivors.contains(type))
          continue;

        // ITS LISTENERS ARE NO LONGER REACHED BY ANY READ: THEY MUST NOT KEEP THE DATABASE ON THE DISPATCH PATH (#9997)
        if (!listenersKept.contains(type.events))
          type.events.detachFromDatabase();
        type.triggerEvents.detachFromDatabase();

        if (type instanceof final LocalTimeSeriesType tsType) {
          // Retired, not closed (issue #9886): the replacement engine is built on the same registered files
          try {
            tsType.closeSuperseded();
          } catch (final Exception e) {
            LogManager.instance().log(this, Level.WARNING,
                "Error retiring TimeSeries type '%s' superseded by a schema reload: %s", null, tsType.getName(),
                e.getMessage());
          }
        }
      }
    }

    // The same for the indexes, and for the same reason: nothing reaches them through the schema any more, and
    // LocalDatabase releases only what the schema still lists on close and drop, so without this nobody ever would
    // (issue #8310). An LSMVectorIndex keeps an inactivity rebuild timer that any write arms,
    // and the retired instance used to wake up when it expired and run a full graph build: against the live
    // database, holding the JVM-wide rebuild permit and persisting a graph file its successor owns too, or against
    // a database closed in between. Retired, never closed or released: the files are shared with the instance that
    // replaced it, and a query that resolved it before the swap may still be running on it.
    if (previousIndexes != null)
      retireIndexesNoLongerPublished(previousIndexes);

    endStagedPublication();

    // After the staging window closes, not before: the warm-up thread resolves components through the schema, and must not
    // do it while this publication still holds the window open
    if (namesToWarm != null)
      requestWarmUpOf(namesToWarm, warmUpDelayMs);
  }

  /**
   * Pairs the types of the previous generation with the ones the load publishes in their place, before it does: the records that have no
   * bucket yet and the listeners an application registered follow the pair (issue #16329). The schema document does not say what was
   * renamed. The pair is the type of the same name when they have a bucket in common. Else it is the one that has the buckets, all of them
   * when the former name is still in use, or a bucket given to another type would read as a rename. Else it is the one of the same name:
   * its buckets can all be new, or it can have none. Not when the buckets it had are gone, which is what a drop does and taking them from
   * the type does not: that is another type created under the name. A type that lost all its buckets and had them dropped in the same
   * change reads as that too, and its listeners end with it.
   *
   * @return the registries that stay in use, compared by identity
   */
  private Set<RecordEventsRegistry> pairWithReplaced(final Map<String, LocalDocumentType> previousTypes,
      final Map<Integer, LocalDocumentType> previousOwners, final Map<String, LocalDocumentType> newTypes) {
    if (previousTypes == null || previousTypes.isEmpty())
      return Collections.emptySet();

    final Set<RecordEventsRegistry> kept = Collections.newSetFromMap(new IdentityHashMap<>(newTypes.size()));
    List<LocalDocumentType> others = null;
    for (final LocalDocumentType type : newTypes.values()) {
      final LocalDocumentType sameName = previousTypes.get(type.getName());
      if (sameName != null && !Collections.disjoint(sameName.getBucketIds(false), type.getBucketIds(false)))
        replace(sameName, type, kept);
      else {
        if (others == null)
          others = new ArrayList<>();
        others.add(type);
      }
    }
    if (others != null) {
      for (final LocalDocumentType type : others)
        for (final Integer bucketId : type.getBucketIds(false)) {
          final LocalDocumentType owner = previousOwners.get(bucketId);
          if (owner != null && (!newTypes.containsKey(owner.getName()) || type.getBucketIds(false).containsAll(owner.getBucketIds(false))))
            replace(owner, type, kept);
        }
      for (final LocalDocumentType type : others) {
        final LocalDocumentType sameName = previousTypes.get(type.getName());
        // found under an alias it is not of the same name
        if (sameName != null && sameName.getName().equals(type.getName()) && (sameName.getBucketIds(false).isEmpty() || hasAnyBucket(
            sameName.getBucketIds(false))))
          replace(sameName, type, kept);
      }
    }
    return kept;
  }

  /**
   * The types of the previous generation the load cannot tell what became of, each with the types that have its buckets now (issue
   * #16348): no type has both its name and a bucket of it, and one that can be the renamed type has some of its buckets, not all.
   * Called once the types are paired and before they are published.
   */
  private static Map<LocalDocumentType, Map<Integer, LocalDocumentType>> findSplitTypes(final Map<String, LocalDocumentType> previousTypes,
      final Map<Integer, LocalDocumentType> previousOwners, final Map<String, LocalDocumentType> newTypes) {
    if (previousTypes == null || previousTypes.isEmpty())
      return Collections.emptyMap();

    Map<LocalDocumentType, Map<Integer, LocalDocumentType>> splitTypes = null;
    for (final LocalDocumentType type : newTypes.values()) {
      if (isSameType(previousTypes.get(type.getName()), type))
        continue;
      for (final Integer bucketId : type.getBucketIds(false)) {
        final LocalDocumentType owner = previousOwners.get(bucketId);
        if (owner == null || type.getBucketIds(false).containsAll(owner.getBucketIds(false)) || isSameType(owner,
            newTypes.get(owner.getName())))
          continue;
        if (splitTypes == null)
          splitTypes = new IdentityHashMap<>();
        splitTypes.put(owner, new HashMap<>());
      }
    }
    if (splitTypes == null)
      return Collections.emptyMap();

    for (final LocalDocumentType type : newTypes.values())
      for (final Integer bucketId : type.getBucketIds(false)) {
        final Map<Integer, LocalDocumentType> byBucket = splitTypes.get(previousOwners.get(bucketId));
        if (byBucket != null)
          byBucket.put(bucketId, type);
      }
    return splitTypes;
  }

  /** Whether the two, either of which can be null, are of one name and have a bucket in common. */
  private static boolean isSameType(final LocalDocumentType previous, final LocalDocumentType type) {
    return previous != null && type != null && previous.getName().equals(type.getName()) && !Collections.disjoint(
        previous.getBucketIds(false), type.getBucketIds(false));
  }

  private boolean hasAnyBucket(final List<Integer> bucketIds) {
    for (final Integer bucketId : bucketIds)
      if (getBucketByIdIfExists(bucketId) != null)
        return true;
    return false;
  }

  /** Once for each of the two: a type has one registry, and is met twice when it has an alias. */
  private static void replace(final LocalDocumentType replaced, final LocalDocumentType type, final Set<RecordEventsRegistry> kept) {
    if (replaced != type && !kept.contains(type.events) && kept.add(replaced.events))
      type.replace(replaced);
  }

  /**
   * Tells the open transactions of the bucket indexes this load is about to publish that were bound to no type so far (issue #16289).
   * That is how a replica gets the indexes its leader creates, and what a transaction open here wrote to their buckets has no entry in
   * them, exactly as on the leader when {@code createBucketIndex} binds one (issues #10588 and #14689).
   * <p>
   * Not the others: a load binds every index of the schema again, and an index taken for a new one is hidden from every transaction
   * that wrote to its bucket. An index is the one the previous generation had when it has its name, or a file of it: a rename of its type
   * changes the names of the files, a compaction the files, and with them the name of a vector index. Nor an index on a bucket the
   * previous generation did not have, which no open transaction can have written to: a type created with its indexes, and the first load
   * of a database, announce nothing.
   */
  private void announceNewIndexes() {
    final Map<String, LocalDocumentType> previousTypes = supersededTypes;
    if (previousTypes == null || previousTypes.isEmpty())
      return;

    final Map<Integer, LocalDocumentType> previousOwners = published.bucketId2TypeMap();
    List<IndexInternal> candidates = null;
    for (final LocalDocumentType type : stagedTypes.values())
      for (final Map.Entry<Integer, List<IndexInternal>> onBucket : type.bucketIndexesByBucket.entrySet()) {
        final int bucketId = onBucket.getKey();
        if (files.get(bucketId) == null)
          continue;
        final LocalDocumentType previousOwner = previousOwners.get(bucketId);
        final List<IndexInternal> previous = previousOwner != null ? previousOwner.bucketIndexesByBucket.get(bucketId) : null;
        for (final IndexInternal index : onBucket.getValue())
          if (previous == null || !containsIndexNamed(previous, index.getName())) {
            if (candidates == null)
              candidates = new ArrayList<>();
            candidates.add(index);
          }
      }
    if (candidates == null)
      return;

    // Rare from here on: the change created an index, renamed one, or moved a bucket to another type
    final Set<String> previousNames = new HashSet<>();
    final Map<Integer, String> previousNameByFile = new HashMap<>();
    for (final LocalDocumentType type : previousTypes.values())
      for (final List<IndexInternal> onBucket : type.bucketIndexesByBucket.values())
        for (final IndexInternal index : onBucket) {
          previousNames.add(index.getName());
          for (final Integer fileId : index.getFileIds())
            previousNameByFile.put(fileId, index.getName());
        }
    if (stagedMembers != null)
      for (final Map.Entry<Integer, Integer> migration : stagedMembers.migratedFileIds.entrySet()) {
        final String previousName = previousNameByFile.get(migration.getKey());
        if (previousName != null)
          previousNameByFile.putIfAbsent(migration.getValue(), previousName);
      }

    final TransactionManager transactionManager = database.getTransactionManager();
    final Set<String> newIndexes = new HashSet<>();
    for (final IndexInternal index : candidates) {
      final String name = index.getName();
      if (previousNames.contains(name))
        continue;
      String previousName = null;
      for (final Integer fileId : index.getFileIds())
        if (previousName == null)
          previousName = previousNameByFile.get(fileId);
      if (previousName != null)
        transactionManager.indexRenamedByLoad(previousName, name);
      else
        newIndexes.add(name);
    }

    if (!newIndexes.isEmpty()) {
      announcedIndexes = newIndexes;
      transactionManager.indexesBeingRegistered(newIndexes);
    }
  }

  private static boolean containsIndexNamed(final List<IndexInternal> indexes, final String name) {
    for (final IndexInternal index : indexes)
      if (index.getName().equals(name))
        return true;
    return false;
  }

  /**
   * Registers the indexes {@link #announceNewIndexes()} announced, once every write queues its entry for them, and forgets the ones the
   * new generation does not have.
   */
  private void registerAnnouncedIndexes() {
    final TransactionManager transactionManager = database.getTransactionManager();
    final Set<String> announced = announcedIndexes;
    announcedIndexes = null;
    if (announced != null)
      transactionManager.indexesRegistered(announced, indexMap::containsKey);
    transactionManager.retainIndexRegistrations(indexMap::containsKey);
  }

  /**
   * A reload replaces every property by a new instance: each takes over the declaration sequences of the one it replaces, and one the
   * reload declared, or constrained in another way, gets a new sequence, as the statement that did it got where it ran (issue #14770).
   *
   * @return whether the reload changed any declaration
   */
  private boolean takeDeclarationSequences(final Map<String, LocalDocumentType> previousTypes,
      final Map<String, LocalDocumentType> newTypes) {
    // The open of the database: no transaction wrote anything yet
    if (previousTypes == null || previousTypes.isEmpty())
      return false;

    long sequence = 0L;
    for (final LocalDocumentType type : newTypes.values()) {
      // by its name and not by the key, which can be an alias
      final LocalDocumentType previousType = previousTypes.get(type.getName());
      if (previousType == type)
        continue;
      for (final Property property : type.getProperties()) {
        if (!(property instanceof LocalProperty local))
          continue;
        final LocalProperty previous = previousType != null
            && previousType.getPropertyIfExists(local.getName()) instanceof LocalProperty replaced ? replaced : null;
        if (sequence == 0L && local.declaresOtherThan(previous))
          sequence = database.getTransactionManager().constraintDeclaredByReload();
        local.takeDeclarationSequences(previous, sequence);
      }
    }
    return sequence != 0L;
  }

  /**
   * The names, among {@code previousIndexes}, whose successor has to be warmed in the background (issue #10021): the
   * instances that are {@link IndexInternal#isWarm() warm}, and those a previous reload asked to warm and the warm-up has
   * not finished with. Empty when the warm-up is disabled, which is also what makes the reload of a database that is being
   * opened - where nothing was published before it - ask for nothing.
   */
  private Set<String> indexesToWarm(final Collection<IndexInternal> previousIndexes, final long warmUpDelayMs) {
    if (warmUpDelayMs < 0)
      return Collections.emptySet();

    Set<String> names = null;
    for (final IndexInternal index : previousIndexes)
      if (index.isWarm()) {
        if (names == null)
          names = new HashSet<>();
        names.add(index.getName());
      }

    // Also asked of the scheduler even when nothing was warm: a reload that re-creates an index a previous reload had already queued
    // finds an instance that is not warm (the queue has not run), and returning only the warm names would drop it from the chain.
    // The empty set this can return is not a no-op either: requestWarmUpOf() hands the scheduler an empty list, which CANCELS
    // whatever was waiting, and that is right when none of the queued names exists any more.
    final Set<String> unfinished = indexWarmUp.unfinishedNames();
    if (names == null)
      return unfinished;
    names.addAll(unfinished);
    return names;
  }

  /** Schedules the warm-up of whatever {@link #indexMap} now serves under {@code names}. */
  private void requestWarmUpOf(final Set<String> names, final long delayMs) {
    if (delayMs < 0)
      return;

    final List<IndexWarmUpScheduler.Task> tasks = new ArrayList<>(names.size());
    for (final String name : names) {
      final IndexInternal successor = indexMap.get(name);
      // A name the new generation does not carry is an index the reload dropped; one that cannot answer is not worth a load
      if (successor != null && successor.isValid())
        tasks.add(new IndexWarmUpScheduler.Task(name, successor::warmUp));
    }

    // Sorted, so the order the indexes are loaded in does not depend on a hash: the same schema warms the same way every time
    tasks.sort(Comparator.comparing(IndexWarmUpScheduler.Task::name));
    indexWarmUp.request(tasks, delayMs);
  }

  private long warmUpDelayMs() {
    return database.getConfiguration().getValueAsInteger(GlobalConfiguration.VECTOR_INDEX_WARM_UP_AFTER_SCHEMA_RELOAD_DELAY_MS);
  }

  /**
   * Waits until the background warm-up of the indexes the last schema reload re-created has finished (issue #10021). The
   * warm-up exists so that nothing has to wait for it; this is for a caller that wants the indexes warm before it carries on,
   * such as a test, or a readiness check after a restart sequence.
   *
   * @return {@code false} when the timeout elapsed first
   */
  public boolean awaitIndexWarmUp(final long timeoutMs) {
    return indexWarmUp.awaitIdle(timeoutMs);
  }

  /**
   * Retires every index in {@code candidates} the schema no longer publishes (issue #8310), through
   * {@link IndexInternal#onSuperseded()}. By identity, as with the TimeSeries types above: an incremental refresh
   * re-registers the instances it did not touch, and those must keep running.
   */
  private void retireIndexesNoLongerPublished(final Collection<IndexInternal> candidates) {
    final Set<IndexInternal> stillPublished = Collections.newSetFromMap(new IdentityHashMap<>(indexMap.size()));
    stillPublished.addAll(indexMap.values());

    for (final IndexInternal index : candidates)
      if (!stillPublished.contains(index)) {
        try {
          index.onSuperseded();
        } catch (final Exception e) {
          LogManager.instance().log(this, Level.WARNING,
              "Error retiring index '%s' superseded by a schema reload: %s", null,
              index.getName(), e.getMessage());
        }
      }
  }

  /**
   * Closes the window without publishing. Idempotent, and a no-op on any thread that is not the staging one, so it
   * is safe in the {@code finally} that follows {@link #commitStagedPublication()}.
   */
  private void endStagedPublication() {
    if (!isStagingPublication())
      return;

    // A publication that failed half way: whatever it left reachable is registered, and nothing stays announced
    if (announcedIndexes != null)
      registerAnnouncedIndexes();

    stagedBucketMap.clear();
    // Dropping the overlay IS the file-id rollback for the incremental path (issue #7962): nothing it built ever
    // reached the live array, so an aborted refresh leaves the slots exactly as it found them with no undo
    // bookkeeping. The full load has no slots to put back - it emptied the array on the way in.
    stagedFiles.clear();
    stagingFileIds = false;
    rebuildingEverything = false;
    final boolean committed = published.types() == publishedFromStaging;
    if (!committed && stagedMembers != null) {
      // The load overwrote these on its way in, before anything was known to have worked (issue #8230): they belong
      // to the generation that is still published.
      timeZone = stagedMembers.previousTimeZone;
      zoneId = stagedMembers.previousZoneId;
      dateFormat = stagedMembers.previousDateFormat;
      dateTimeFormat = stagedMembers.previousDateTimeFormat;
      legacyTemporalText = stagedMembers.previousLegacyTemporalText;
      versionSerial.set(stagedMembers.previousVersion);
      // While the staged types still resolve: what was brought up on them goes with them
      releaseStagedListeners(stagedMembers);
    }
    stagedMembers = null;
    // Only when the graph was NOT published: after a successful commit these very instances are the live ones
    // (PR #8001 review). A load that dies after readConfiguration() has initialised a TimeSeries engine per type
    // would otherwise leak one engine, and its file handles, per failed reload.
    if (published.types() != publishedFromStaging) {
      retireTimeSeriesTypesOf(stagedTypes);
      // And the indexes it built that never went live (issue #8310), for the same reason. The staged map can carry
      // instances the published generation is still serving - an incremental refresh re-registers the ones it did
      // not touch - which is why this goes through the identity check rather than releasing the map wholesale.
      if (!stagedIndexMap.isEmpty())
        retireIndexesNoLongerPublished(new ArrayList<>(stagedIndexMap.values()));
    }
    stagedIndexMap.clear();
    stagedIndexWithdrawals.clear();
    publishedFromStaging = null;
    stagedTypes.clear();
    stagedBucketOwners.clear();
    stagedBucketId2TypeMap = null;
    stagedBucketId2InvolvedTypeMap = null;
    supersededTypes = null;
    stagingThread.set(null);

    // Only now can the columnar projections of the indexes this load registered be opened: they look their bucket and type up, which
    // answered the previous generation until the publication. Never fails the load: the generation is published already
    final ColumnarIndexManager columnar = database.getColumnarIndexManager();
    if (columnar != null)
      try {
        columnar.schemaLoadEnded(committed);
      } catch (final RuntimeException e) {
        LogManager.instance().log(this, Level.SEVERE, "Cannot open the columnar projections of the loaded schema", e);
      }
    // a published generation (a follower's schema entry included) may have added, dropped or renamed COLUMNAR columns (V-B5)
    if (committed)
      requestColumnarReconcile();
  }

  /** Spec 6.4: the columnar projections are reconciled with the COLUMNAR indexes of the schema by the next apply pass. */
  private void requestColumnarReconcile() {
    final ColumnarIndexManager columnar = database.getColumnarIndexManager();
    if (columnar != null)
      columnar.requestReconcile();
  }

  /**
   * The index registered under {@code name} AS THIS THREAD SEES IT: a load in flight sees what it has staged, every
   * other thread sees only what is published. Every by-name index accessor resolves through this, which is what
   * makes the barrier invisible to the load itself - the schema rebuild resolves the components it has just built,
   * exactly as it did when they went straight into {@link #indexMap} - while a concurrent reader cannot reach one
   * whose {@code onAfterSchemaLoad()} has not run (issue #7213).
   */
  IndexInternal lookupIndex(final String name) {
    if (name == null)
      return null;

    if (isStagingPublication()) {
      final IndexInternal staged = stagedIndexMap.get(name);
      if (staged != null || rebuildingEverything)
        return staged;
    }
    return indexMap.get(name);
  }

  /**
   * The type graph AS THIS THREAD SEES IT: the one a load in flight is assembling for that load's own thread, the
   * published one for everybody else (issue #7961).
   * <p>
   * Every read AND every write of the graph goes through this, which is what makes the barrier invisible to the
   * load - the rebuild resolves and mutates the types it has just built, exactly as it did when they went straight
   * into the live map - while a concurrent reader keeps seeing the previous graph, whole, until the new one is
   * published in one reference swap.
   * <p>
   * Package-visible because {@link LocalDocumentType} and {@link TypeBuilder} reach the graph directly, and two of
   * those reaches happen DURING a load: {@code setAliases} registers a type's aliases as it is restored, and
   * {@code addSuperType} resolves the parents the rebuild wires up.
   */
  Map<String, LocalDocumentType> typeMap() {
    return isStagingPublication() ? stagedTypes : published.types();
  }

  /**
   * Retires the TimeSeries engines of a graph that is about to be discarded by a reload. Retired, not closed (issue
   * #9886): every caller discards the graph in favour of another built on the same registered files - the published
   * one a failed load keeps, or the one a rebuild is about to produce - so closing those files would close them under
   * the engines still serving the type. The database close releases them.
   */
  private void retireTimeSeriesTypesOf(final Map<String, LocalDocumentType> graph) {
    for (final DocumentType type : graph.values())
      if (type instanceof final LocalTimeSeriesType tsType)
        try {
          tsType.closeSuperseded();
        } catch (final Exception e) {
          LogManager.instance().log(this, Level.WARNING,
              "Error retiring TimeSeries type '%s' during schema reload: %s", null, tsType.getName(), e.getMessage());
        }
  }

  /**
   * Bucket counterpart of {@link #lookupIndex}. Package-visible because {@link LocalDocumentType} resolves bucket
   * names directly while {@link #readConfiguration()} rebuilds it - {@code restoreExternalBuckets} and
   * {@code ensureExternalBucketFor} - and a load that staged its buckets would otherwise be told they do not exist
   * and create a second one under the same name.
   */
  LocalBucket lookupBucket(final String name) {
    if (name == null)
      return null;

    if (isStagingPublication()) {
      final LocalBucket staged = stagedBucketMap.get(name);
      if (staged != null || rebuildingEverything)
        return staged;
    }
    return bucketMap.get(name);
  }

  /**
   * Registers a bucket by name, staged while a load is in flight. The one caller that is not the component
   * registration itself is {@link #createBucket}, which the schema rebuild reaches through
   * {@code LocalDocumentType.ensureExternalBucketFor} when a type's paired external-property bucket is missing.
   */
  private void publishBucketDuringLoad(final String name, final LocalBucket bucket) {
    if (isStagingPublication())
      stagedBucketMap.put(name, bucket);
    else
      bucketMap.put(name, bucket);
  }

  /**
   * Every bucket this thread can see, published plus this thread's staged ones. Same rule as
   * {@link #indexesDuringLoad()}.
   */
  private Collection<LocalBucket> bucketsDuringLoad() {
    if (isRebuildingEverything())
      return stagedBucketMap.values();
    if (!isStagingPublication() || stagedBucketMap.isEmpty())
      return bucketMap.values();

    final Map<String, LocalBucket> merged = new LinkedHashMap<>(bucketMap);
    merged.putAll(stagedBucketMap);
    return merged.values();
  }

  /**
   * Registers an index by name on behalf of the schema-rebuilding code, staged while a load is in flight. Three
   * kinds of registration come through here, and all three are part of rebuilding the logical schema rather than of
   * serving a reader:
   * <ul>
   *   <li>the decorating index types {@link #readConfiguration()} mints - full-text, geospatial, sparse vector -
   *       taking over the name of the plain LSM index the load registered;</li>
   *   <li>the {@link com.arcadedb.index.TypeIndex} wrapper {@link LocalDocumentType#addIndexInternal} mints, which
   *       is the name a user's {@code SELECT} resolves ({@code MyType[myProperty]}) and therefore the one that made
   *       issue #7213 observable at all: it wraps the bucket-level index whose schema hook has not run;</li>
   *   <li>the bucket-level index {@code createBucketIndex} builds, which {@link #readConfiguration()} can reach
   *       through {@code LocalDocumentType.addBucketInternal} - that propagates the type's existing indexes onto a
   *       bucket it is binding, and the load calls it for every bucket of every type it restores.</li>
   * </ul>
   */
  void publishIndexDuringLoad(final String name, final IndexInternal index) {
    if (isStagingPublication())
      stagedIndexMap.put(name, index);
    else
      indexMap.put(name, index);
  }

  /**
   * Withdraws a name the schema-rebuilding code registered. It has to reach the live map even mid-load: the one
   * caller is {@link LocalDocumentType#addIndexInternal} dislodging a {@code TypeIndex} wrapper that a previous
   * drop left behind invalid, and leaving that entry published would hand a reader an index that answers
   * {@code isValid() == false}.
   */
  void removeIndexDuringLoad(final String name) {
    if (isStagingPublication())
      stagedIndexMap.remove(name);

    // The full rebuild leaves the published generation alone: the barrier drops every name it did not stage.
    if (!isRebuildingEverything())
      indexMap.remove(name);
  }

  /**
   * Bucket counterpart of {@link #removeIndexDuringLoad}, and the same reason: a name withdrawn while a load is
   * staging has to leave the staged map too, or the commit would publish it after the drop.
   */
  private void removeBucketDuringLoad(final String name) {
    if (isStagingPublication())
      stagedBucketMap.remove(name);

    if (!isRebuildingEverything())
      bucketMap.remove(name);
  }

  /**
   * Every index the schema-rebuilding code can see: the published ones plus this thread's staged ones, staged
   * winning on a name they share. {@link #readConfiguration()}'s orphan-relinking pass walks this, and on a full
   * load every index in the database is staged, so walking {@link #indexMap} alone would walk nothing.
   */
  Collection<IndexInternal> indexesDuringLoad() {
    if (isRebuildingEverything())
      return stagedIndexMap.values();
    if (!isStagingPublication() || stagedIndexMap.isEmpty())
      return indexMap.values();

    final Map<String, IndexInternal> merged = new LinkedHashMap<>(indexMap);
    merged.putAll(stagedIndexMap);
    return merged.values();
  }

  /**
   * Incremental counterpart of {@link #load(ComponentFile.MODE, boolean)} for the HA follower apply path (issue
   * #6988). {@code load()} is a from-scratch rebuild: it drops every {@code Component} instance and re-instantiates
   * one per file in the database, reading page 0 of each. Running it once per committed DDL entry - which is what
   * {@code ArcadeStateMachine.applySchemaEntry} used to do - makes a schema build cost O(entries x total files),
   * i.e. quadratic in the number of types, all of it on the single Ratis apply thread (a 1209-type schema took
   * about 2h53m to replicate in issue #6982).
   * <p>
   * This method instead instantiates a component only for the files that do not have one yet, plus a replacement for
   * the already-registered INDEX components this entry wrote pages into ({@code touchedFileIds} - that is what
   * re-reads an LSM mutable index' page 0 for its key types, sub-index pointer and mutable page count), and then
   * refreshes the logical schema from {@code schema.json} through the very same {@link #readConfiguration()} the full
   * load runs. Every other component instance is left untouched, so the cost is O(changed files) rather than
   * O(total files) - the file walk itself stays O(total files) but touches no page and allocates no component.
   * <p>
   * WHY THE SET OF NEW COMPONENTS IS DERIVED FROM THE FILE MANAGER and not from the entry's {@code filesToAdd}. A
   * schema change too large for one Raft entry is split (see {@code RaftTransactionBroker.splitSchemaEntry}): the
   * leading chunks carry {@code filesToAdd} and NO schema JSON, and their apply deliberately skips the refresh
   * entirely (issue #5443), so their files sit in the {@link com.arcadedb.engine.FileManager} with no component. Only
   * the last chunk publishes the schema, and its own {@code filesToAdd} does not name them. Registering just that
   * chunk's files would leave the index unregistered exactly when {@link #readConfiguration()} looks for it, and that
   * is not a transient miss: the unresolvable index reference is dropped from the in-memory schema and SAVED, so the
   * follower loses the index permanently (the #4083 self-heal path). Asking the file manager what has no component
   * yet converges on precisely the set {@code load()} would have registered, whatever produced the files.
   * <p>
   * The logical refresh is deliberately NOT made incremental here: the leader ships the whole schema JSON in every
   * entry, so parsing it is O(schema size) no matter what this method does. Removing that term is the separate
   * "delta schema shipping" change.
   *
   * @param mode           open mode for the newly instantiated components
   * @param removedFileIds file ids retired by this entry; any removal forces the full rebuild (see below)
   * @param touchedFileIds file ids this entry wrote pages into; an already-registered index component among them is
   *                       rebuilt from its file rather than refreshed in place (see the second pass), and one
   *                       carrying a {@link #NON_INCREMENTAL_TOUCHED_COMPONENT_EXTENSIONS} extension forces the
   *                       full rebuild instead. May be {@code null}
   *
   * @return {@code true} when the schema was refreshed incrementally, {@code false} when the caller must fall back
   * to {@link #load(ComponentFile.MODE, boolean)}. When {@code false} is returned nothing has been modified. A caller
   * that wants to say WHY it fell back calls {@link #tryLoadIncremental} instead.
   */
  public boolean loadIncremental(final ComponentFile.MODE mode, final Collection<Integer> removedFileIds,
      final Collection<Integer> touchedFileIds) throws IOException {
    return tryLoadIncremental(mode, removedFileIds, touchedFileIds) == null;
  }

  /**
   * {@link #loadIncremental} that says why it declined (issue #10020): a replica falling back to the full load on its
   * apply thread is the event an operator has to be able to tie an apply-lag spike, or a vector search rebuilding after a
   * DDL, back to.
   *
   * @return {@code null} when the schema was refreshed incrementally, otherwise the reason the caller must fall back to
   * {@link #load(ComponentFile.MODE, boolean)}, and what triggered it. When a refusal is returned nothing has been
   * modified.
   */
  public IncrementalLoadRefusal tryLoadIncremental(final ComponentFile.MODE mode, final Collection<Integer> removedFileIds,
      final Collection<Integer> touchedFileIds) throws IOException {

    // Nothing was ever loaded in this lifecycle, so there is no baseline to add to.
    if (dictionary == null || !loadInRamCompleted)
      return IncrementalLoadRefusal.of(FullSchemaLoadReason.NOT_LOADED, "");

    // A retired file leaves a stale entry behind in bucketMap/indexMap (removeFile() only clears the file-id array),
    // and the mutable index that superseded it has to re-read its page 0 anyway. Both are what the full rebuild is
    // for, and both are the ordering the comments on issues #4743 and #5443 in applySchemaEntry pin down.
    if (removedFileIds != null && !removedFileIds.isEmpty())
      return IncrementalLoadRefusal.of(FullSchemaLoadReason.FILE_RETIRED, "file ids " + removedFileIds);

    // FIRST PASS decides, without modifying anything, so a refusal leaves the caller's fallback a consistent state.

    // Files the file manager holds that no component is registered for yet.
    final List<ComponentFile> toInstantiate = new ArrayList<>();
    for (final ComponentFile file : database.getFileManager().getFiles()) {
      if (file == null || getFileByIdIfExists(file.getFileId()) != null)
        continue;

      if (NON_INCREMENTAL_COMPONENT_EXTENSIONS.contains(file.getFileExtension()))
        return IncrementalLoadRefusal.of(FullSchemaLoadReason.NON_INCREMENTAL_NEW_FILE,
            "file '" + file.getFileName() + "' (id " + file.getFileId() + ", extension '" + file.getFileExtension() + "')");

      toInstantiate.add(file);
    }

    // Files this entry wrote pages into whose component is already registered AND caches on-disk state its load
    // hooks re-derive. Only index components do, and only three classes override a hook at all:
    // LSMTreeIndexMutable.onAfterLoad re-reads page 0 (key types, sub-index file id, mutable page count),
    // HashIndexBucket re-reads its metadata in BOTH hooks, and LSMVectorIndexMutable overrides
    // onAfterSchemaLoad ONLY, to load its vectors once readConfiguration has set its dimensions. Every other
    // component inherits the no-ops on Component, so writing pages into a bucket - or into the dictionary, which
    // TransactionManager.applyChanges reloads on its own - needs nothing here.
    final List<ComponentFile> toReplace = new ArrayList<>();
    if (touchedFileIds != null)
      for (final Integer fileId : touchedFileIds) {
        final Component current = getFileByIdIfExists(fileId);
        if (current == null)
          continue;

        if (!database.getFileManager().existsFile(fileId))
          return IncrementalLoadRefusal.of(FullSchemaLoadReason.TOUCHED_FILE_MISSING, "file id " + fileId);

        final ComponentFile file = database.getFileManager().getFile(fileId);

        // Issue #7266: the extension check comes BEFORE the instanceof narrowing below, and not after it as it
        // used to. Neither component this set names answers an IndexInternal from getMainComponent() by its own
        // construction - a bloom filter answers ITSELF, and a compacted index answers the mutable index only once
        // that mutable's onAfterLoad() wired the field, which a factory-built instance starts with null - so the
        // narrowing dropped a touched bloom filter out of the loop before the guard could refuse the entry, and
        // left the compacted index refusing by accident rather than by rule.
        if (NON_INCREMENTAL_TOUCHED_COMPONENT_EXTENSIONS.contains(file.getFileExtension()))
          return IncrementalLoadRefusal.of(FullSchemaLoadReason.NON_INCREMENTAL_TOUCHED_FILE,
              "file '" + file.getFileName() + "' (id " + fileId + ", extension '" + file.getFileExtension() + "')");

        if (!(current.getMainComponent() instanceof IndexInternal))
          continue;

        toReplace.add(file);
      }

    // SECOND PASS instantiates. A touched component is REPLACED by a freshly built instance rather than having its
    // load hooks re-run on it: those hooks write plain, non-volatile fields (an LSM mutable index' keyTypes,
    // binaryKeyTypes, storageKeyTypes, subIndex) that readers reach WITHOUT the index lock through
    // LSMTreeIndex.getKeyTypes()/getBinaryKeyTypes()/convertKeys(). Their safety rests on publish-once,
    // mutate-never-after - which is exactly why LSMTreeIndexAbstract#splitIndex() builds a new instance and swaps
    // the volatile reference instead of updating the old one in place. Re-running the hooks on an instance a
    // follower's query threads are already reading could let one observe a torn combination of those fields. This
    // way the component's construction is finished before anything can reach it, and the swap is the single write
    // in replaceLoadedComponent - which, since #7962, does not even reach the live array until every hook has run:
    // a concurrent reader sees the previous instance throughout, and the new one only whole.
    final List<Component> loaded = new ArrayList<>(toInstantiate.size() + toReplace.size());

    // Nothing instantiated below reaches the by-name lookup maps until every schema hook has run (issue #7213).
    // On this path that is a stronger guarantee than on the full load: every index this entry did not touch keeps
    // its published instance throughout, and a REPLACED index keeps answering with the instance the previous load
    // published until its replacement has finished loading itself.
    beginStagedPublication(true, false);
    try {
      for (final ComponentFile file : toInstantiate) {
        final Component component = componentFactory.createComponent(file, mode);
        if (component == null)
          continue;

        registerLoadedComponent(component);
        loaded.add(component);
      }

      for (final ComponentFile file : toReplace) {
        final Component component = componentFactory.createComponent(file, mode);
        if (component == null)
          continue;

        replaceLoadedComponent(component);
        loaded.add(component);
      }

      // Same ordering as load(): every load hook runs BEFORE readConfiguration(), because the logical schema binds
      // to what the hooks published (an index' key types, a hash index' metadata)...
      for (final Component component : loaded)
        component.onAfterLoad();

      if (!readConfiguration()) {
        if (mustKeepPreviousGeneration())
          throw new SchemaException("Cannot refresh the schema from '" + SCHEMA_FILE_NAME
              + "': it could not be read. The previous schema stays in place, see the log for the cause");
        throw unreadableSchemaFailure();
      }

      // ...and every schema hook runs AFTER it, because those read what readConfiguration() just set on the index
      // metadata (a vector index loads its vectors only once its dimensions are known).
      for (final Component component : loaded)
        component.onAfterSchemaLoad();

      commitStagedPublication();

      // attachBloomFilters() is not called: it acts only on LSMTreeIndexCompacted, and a compacted index can never
      // be in `loaded` - the entry is refused instead, by NON_INCREMENTAL_COMPONENT_EXTENSIONS in the first pass and
      // by NON_INCREMENTAL_TOUCHED_COMPONENT_EXTENSIONS in the second. Relaxing either set means restoring the call.
      //
      // sweepOrphanCompactedIndexFiles() is deliberately NOT run here either. It proves a compacted file is an
      // orphan by observing that no mutable index claimed it during the load - a proof that only holds when EVERY
      // mutable index was re-instantiated in the same pass. On this path most of them were not, so the sweep would
      // drop live files. An orphan left behind is reclaimed by the next full load (a restart, or any entry that
      // falls back).

      updateSecurity();

      return null;
    } finally {
      // No file-id rollback to do: every slot this load took is in the staged overlay, and endStagedPublication()
      // drops it (issue #7962). Before the overlay existed the slots were taken immediately and had to be put back
      // by hand, which is the bookkeeping this replaces.
      endStagedPublication();
    }
  }

  /**
   * One SEVERE line per type index that lacks the bucket index of a bucket of its type, the state a rebuild interrupted by an
   * earlier version left behind (11 of 16 buckets without a bucket index, the index still reported valid). Such an index misses
   * every record of those buckets and, for a UNIQUE one, no longer refuses a duplicate there: it is reported as not valid
   * ({@link TypeIndex#isValid()}), the planners do not use it, and the line names the statement that repairs it.
   */
  private void reportIncompleteTypeIndexes(final Map<String, LocalDocumentType> graph) {
    for (final LocalDocumentType type : graph.values())
      for (final TypeIndex typeIndex : type.getAllIndexes(false)) {
        if (typeIndex.isDropped() || !typeIndex.getTypeName().equals(type.getName()))
          continue;
        final List<Bucket> missing = typeIndex.getBucketsWithoutIndex();
        if (!missing.isEmpty()) {
          final List<String> names = new ArrayList<>(missing.size());
          for (final Bucket bucket : missing)
            names.add(bucket.getName());
          LogManager.instance().log(this, Level.SEVERE,
              "Index '%s' on type '%s' has no bucket index for %d of its %d buckets %s: it is NOT valid, queries do not use it and a "
                  + "UNIQUE constraint is not enforced on those buckets. Run `REBUILD INDEX `%s`` to repair it", null,
              // out of the buckets it covers, its sub types' included, which is what the missing ones are counted from
              typeIndex.getName(), type.getName(), missing.size(), type.getBuckets(true).size(), names, typeIndex.getName());
        }
      }
  }

  /**
   * Links every {@code .bfidx} bloom filter component (#5517) to the compacted index it was written for, matching it
   * by name. Only a compacted index the load claimed gets one: an orphan is about to be dropped anyway, and an
   * unattached filter is inert, since nothing but its compacted index ever probes it.
   */
  private void attachBloomFilters(final List<Component> snapshot) {
    for (final Component component : snapshot)
      if (component instanceof LSMTreeIndexCompacted compacted && compacted.getMainIndex() != null)
        compacted.attachBloomFilter();
  }

  /**
   * Drops the files of LSM bucket indexes no index of the schema references: an index build or rebuild
   * that stopped half way (a REBUILD INDEX of an earlier version interrupted by a stop, one of this version stopped before it filled
   * a bucket index it created) leaves mutable index files on disk with no schema entry. Each open re-created them as type-less
   * indexes nothing reads, and the ones whose compacted file was already gone logged an "Invalid sub-index" line advising a
   * REBUILD of a name no statement can reach.
   * <p>
   * Only what is proven unreferenced is dropped, and only by the first load of an open, when no build of this process can be in
   * flight: a plain LSM_TREE index (never a bucket, never a wrapper index, never a compacted file, which
   * {@link #sweepOrphanCompactedIndexFiles} reclaims once its mutable file is gone), or a HASH index (the new file of a rebuild in place
   * stopped before its swap, or the previous one of a rebuild stopped after it), or an LSM_VECTOR index (the file of an index a load
   * left out for a refused definition, which an index created on the same properties since replaced, issue #11568), left without a
   * type by the whole load including
   * its orphan-relinking pass, whose name is no schema entry's, and whose name is the {@code <bucket>_<number>} name of a bucket
   * index of a bucket that exists (a manual index is named by its creator). Not on an HA node, where the files of an index being
   * created by the leader can arrive before its schema entry.
   */
  /**
   * Whether this database is served by a node of an HA cluster: the server says so through the open
   * ({@code DatabaseFactory.setReplicatedNode}), and the settings are read too, on the rule the HA plugin starts on (the flag, or
   * a server list alone), for a node configured JVM-wide.
   */
  public boolean isReplicatedNode() {
    if (database.getEmbedded() instanceof LocalDatabase local && local.isReplicatedNode())
      return true;
    final ContextConfiguration configuration = database.getConfiguration();
    return configuration.getValueAsBoolean(GlobalConfiguration.HA_ENABLED) || configuration.isHAImplicitlyEnabled();
  }

  private void sweepOrphanBucketIndexFiles() {
    // A follower restarted in the middle of a chunked compaction holds the delivered files of the new index before the entry
    // that names them (issue #11240). The server says so through the open (DatabaseFactory.setReplicatedNode): the database's
    // configuration alone cannot, its configuration.json replaces what the opener put there. The settings are read too, on the
    // rule the HA plugin starts on (the flag, or a server list alone), for a node configured JVM-wide
    if (isReplicatedNode())
      return;

    // The FILES, not the index map: the previous file of an index that never compacted is named after the index, and the live
    // index re-keyed under that logical name (restoreLogicalIndexName) has already taken its place in the map
    for (final Component component : filesDuringLoad()) {
      // a plain LSM_TREE bucket index, or a HASH one (a rebuild in place of a hash index fills a new file before it swaps it in)
      final IndexInternal orphan;
      if (component instanceof LSMTreeIndexMutable mutable) {
        final LSMTreeIndex lsm = mutable.getMainIndex();
        if (lsm == null || lsm.getClass() != LSMTreeIndex.class)
          continue;
        orphan = lsm;
      } else if (component instanceof HashIndexBucket hashBucket && hashBucket.getMainComponent() instanceof HashIndex hashIndex)
        orphan = hashIndex;
      else if (component instanceof LSMVectorIndexMutable vectorMutable && vectorMutable.getMainIndex() != null)
        // the file of a vector index whose definition a load refused and an index created since replaced (issue #11568)
        orphan = vectorMutable.getMainIndex();
      else
        continue;
      if (orphan.getTypeName() != null)
        continue;
      final String fileName = component.getName();
      if (indexEntriesReadAtLoad.contains(fileName))
        continue;
      final Bucket bucket = bucketOfBucketIndexName(fileName);
      if (bucket == null || getBucketOwner(bucket.getFileId()) == null)
        continue;

      final int fileId = component.getFileId();
      LogManager.instance().log(this, Level.WARNING,
          "Dropping index file '%s' (fileId=%d) of bucket '%s': no index of the schema references it, it was left behind by an "
              + "index build or rebuild that did not complete", null, fileName, fileId, bucket.getName());
      try {
        if (orphan instanceof LSMVectorIndex vectorIndex)
          // its graph and PQ companions and its compacted file go with it, as DROP INDEX drops them
          vectorIndex.drop();
        else {
          database.getPageManager().deleteFile(database, fileId);
          database.getFileManager().dropFile(fileId);
          removeFile(fileId);
        }
        // only the names that still resolve to this very index: the live one may answer to the same logical name
        for (final String name : new String[] { orphan.getName(), fileName })
          if (lookupIndex(name) == orphan)
            removeIndexDuringLoad(name);
      } catch (final Exception e) {
        LogManager.instance().log(this, Level.WARNING, "Error on dropping the unreferenced index file '%s'", e, fileName);
      }
    }

    sweepOrphanHeaderlessIndexFiles();
  }

  /**
   * The part of {@link #sweepOrphanBucketIndexFiles} no component stands for (issue #16253): a mutable LSM index file with no first page
   * is made no component by the load, so the walk above never meets it, and one no schema entry names was never removed. The same
   * proofs are asked of it: named after a bucket a type owns, and by no schema entry, neither of a type nor of a manual index.
   * <p>
   * Not while a WAL replay is still to run: the schema of a crashed database is loaded ahead of it, and it can write the page. The next
   * clean open removes the file.
   */
  private void sweepOrphanHeaderlessIndexFiles() {
    if (walReplayPending)
      return;
    for (final ComponentFile file : database.getFileManager().getFiles()) {
      if (!isHeaderlessIndexFile(file) || indexEntriesReadAtLoad.contains(file.getComponentName()))
        continue;
      final Bucket bucket = bucketOfBucketIndexName(file.getComponentName());
      if (bucket == null || getBucketOwner(bucket.getFileId()) == null)
        continue;
      LogManager.instance().log(this, Level.WARNING,
          "Dropping index file '%s' (fileId=%d) of bucket '%s': it has no first page and no index of the schema references it, it was "
              + "left behind by an index build, rebuild or compaction that did not complete", null, file.getComponentName(),
          file.getFileId(), bucket.getName());
      dropFileOfLostIndex(file);
    }
  }

  /**
   * Whether {@code file} is a mutable LSM index file the load made no component of because its first page is missing or blank (issue
   * #10046), the only reason it refuses one for.
   */
  private boolean isHeaderlessIndexFile(final ComponentFile file) {
    return file != null && HEADER_PAGE_INDEX_EXTENSIONS.contains(file.getFileExtension()) && lookupFile(file.getFileId()) == null;
  }

  /** Deletes a file no component stands for. One that cannot be deleted is logged and left: no index is served by it either way. */
  private void dropFileOfLostIndex(final ComponentFile file) {
    try {
      database.getPageManager().deleteFile(database, file.getFileId());
      database.getFileManager().dropFile(file.getFileId());
    } catch (final Exception e) {
      LogManager.instance().log(this, Level.WARNING, "Error on dropping the index file '%s', whose first page is lost", e,
          file.getComponentName());
    }
  }

  /**
   * The indexes the last load left out, on some buckets of their type or on all of them, because the first page of a file is lost
   * (issue #16253), and that were not rebuilt since. An index whose DEFINITION was refused (issue #11568) is not among them: its file is
   * whole, and correcting the definition brings it back.
   */
  public List<UnavailableIndex> getUnavailableIndexes() {
    final Map<String, Map<String, JSONObject>> unavailable = unavailableIndexDefinitions;
    if (unavailable.isEmpty())
      return List.of();
    final Set<String> refused = refusedIndexDefinitionFiles;
    final List<UnavailableIndex> result = new ArrayList<>();
    for (final Map.Entry<String, Map<String, JSONObject>> typeEntry : unavailable.entrySet()) {
      final String typeName = typeEntry.getKey();
      if (!existsType(typeName))
        continue;
      final int firstOfType = result.size();
      for (final Map.Entry<String, JSONObject> entry : typeEntry.getValue().entrySet()) {
        final JSONObject definition = entry.getValue();
        if (refused.contains(entry.getKey()))
          continue;
        final INDEX_TYPE indexType;
        try {
          indexType = INDEX_TYPE.valueOf(definition.getString("type", INDEX_TYPE.LSM_TREE.name()).toUpperCase(Locale.ENGLISH));
        } catch (final IllegalArgumentException e) {
          // a kind this version does not know: kept in the schema file, and nothing here can build it
          continue;
        }
        final List<String> properties = definition.getJSONArray("properties", new JSONArray()).toListOfStrings();

        UnavailableIndex sameIndex = null;
        for (int i = firstOfType; i < result.size() && sameIndex == null; i++)
          if (result.get(i).isSameIndexAs(typeName, properties, indexType))
            sameIndex = result.get(i);
        if (sameIndex != null) {
          sameIndex.definitionsByFile().put(entry.getKey(), definition);
          continue;
        }

        final TypeIndex served = getType(typeName).getIndexByProperties(properties, indexType);
        final String manualName = definition.getString("typeIndexName", null);
        final String indexName = served != null ?
            served.getName() :
            manualName != null ? manualName : LocalDocumentType.defaultIndexName(typeName, properties, indexType);
        final Map<String, JSONObject> definitionsByFile = new TreeMap<>();
        definitionsByFile.put(entry.getKey(), definition);
        result.add(new UnavailableIndex(indexName, typeName, properties, indexType, definition.getBoolean("unique", false),
            definitionsByFile));
      }
    }
    return result;
  }

  /** The index of {@link #getUnavailableIndexes} with that name, the one of the logical index, or null. */
  public UnavailableIndex getUnavailableIndex(final String indexName) {
    for (final UnavailableIndex unavailable : getUnavailableIndexes())
      if (unavailable.name().equals(indexName))
        return unavailable;
    return null;
  }

  /** The index of {@link #getUnavailableIndexes} that lost the file of that name, or null. */
  public UnavailableIndex getUnavailableIndexByFile(final String fileName) {
    for (final UnavailableIndex unavailable : getUnavailableIndexes())
      if (unavailable.definitionsByFile().containsKey(fileName))
        return unavailable;
    return null;
  }

  /** The type index that serves the buckets {@code unavailable} was not lost on, or null when it was lost on all of them. */
  public TypeIndex servedPartOf(final UnavailableIndex unavailable) {
    final LocalDocumentType type = getTypeOrNull(unavailable.typeName());
    return type != null ? type.getIndexByProperties(unavailable.propertyNames(), unavailable.indexType()) : null;
  }

  /** Whether {@code DROP INDEX} of that name, which no index of the schema has, removes an index whose first page is lost. */
  public boolean isLostIndex(final String indexName) {
    return getUnavailableIndex(indexName) != null || lostManualIndexFile(indexName) != null;
  }

  boolean isLostManualIndex(final String indexName) {
    return lostManualIndexFile(indexName) != null;
  }

  /** Whether the schema still names the file {@code fileName} of an index the last load left out. */
  public boolean isFileOfLostIndex(final String fileName) {
    if (lostManualIndexNames.containsKey(fileName))
      return true;
    for (final Map<String, JSONObject> definitions : unavailableIndexDefinitions.values())
      if (definitions.containsKey(fileName))
        return true;
    return false;
  }

  /**
   * The file of the MANUAL index {@code indexName} when its first page is lost (issue #16253), or null. No entry of the schema file
   * tells a manual index that never compacted, whose file has its name: it is a headerless file no type names.
   */
  private ComponentFile lostManualIndexFile(final String indexName) {
    if (indexName == null || lookupIndex(indexName) != null)
      return null;
    for (final Map.Entry<String, String> entry : lostManualIndexNames.entrySet())
      if (entry.getValue().equals(indexName)) {
        final ComponentFile file = database.getFileManager().getFileByComponentName(entry.getKey());
        if (isHeaderlessIndexFile(file))
          return file;
      }
    final ComponentFile file = database.getFileManager().getFileByComponentName(indexName);
    return isLostManualIndexFile(file) ? file : null;
  }

  /**
   * The names of the MANUAL indexes the last load left out because the first page of their file is lost (issue #16253). A headerless
   * file named as the bucket index of a bucket is no manual index, but the leftover of a build.
   */
  public List<String> getLostManualIndexNames() {
    final List<String> names = new ArrayList<>(lostManualIndexNames.values());
    for (final ComponentFile file : database.getFileManager().getFiles())
      if (isLostManualIndexFile(file))
        names.add(file.getComponentName());
    return names;
  }

  /** Reads the first page: a file no component stands for is lost only when that page is missing or blank. */
  private boolean isLostManualIndexFile(final ComponentFile file) {
    if (!isHeaderlessIndexFile(file) || isFileOfLostIndex(file.getComponentName())
        || bucketOfBucketIndexName(file.getComponentName()) != null)
      return false;
    try {
      return file.getSize() == 0 || hasBlankHeaderPage(file);
    } catch (final IOException e) {
      LogManager.instance().log(this, Level.WARNING, "Cannot read the first page of index file '%s'", e, file.getComponentName());
      return false;
    }
  }

  private boolean hasBlankHeaderPage(final ComponentFile file) throws IOException {
    return file instanceof PaginatedComponentFile paginated && LSMTreeIndexMutable.isBlankHeaderPage(
        database.getPageManager().getImmutablePage(new PageId(database, paginated.getFileId(), 0), paginated.getPageSize(), false, false));
  }

  /**
   * Creates again, from the definition the schema keeps, an index whose first page is lost on every bucket of its type (issue #16253):
   * same name, properties, kind, uniqueness, null strategy, page size and settings of the kind. The lost files and the definitions go
   * with the save that publishes the index; a build that fails, on a duplicate accepted while the constraint was not enforced, leaves both.
   */
  public TypeIndex rebuildUnavailableIndex(final UnavailableIndex unavailable, final Consumer<TypeIndexBuilder> buildSettings) {
    database.checkPermissionsOnDatabase(SecurityDatabaseUser.DATABASE_ACCESS.UPDATE_SCHEMA);
    final Map.Entry<String, JSONObject> lost = unavailable.definitionsByFile().entrySet().iterator().next();
    final int pageSize = database.getFileManager().getFileByComponentName(lost.getKey()) instanceof PaginatedComponentFile file ?
        file.getPageSize() :
        LSMTreeIndexAbstract.DEF_PAGE_SIZE;
    LogManager.instance().log(this, Level.INFO, "Rebuilding index '%s' of type '%s', whose first page is lost", null, unavailable.name(),
        unavailable.typeName());
    return PendingIndexRebuild.ofBucketDefinition(unavailable.name(), unavailable.typeName(), lost.getValue(), pageSize)
        .create(this, builder -> {
          // the index of the type itself: one a super type declares on the same properties must not refuse it
          builder.withReplayOfOwnIndex(true);
          buildSettings.accept(builder);
        });
  }

  /**
   * Forgets the definitions, and deletes the files, of the bucket indexes a lost first page left out and that {@code index} serves
   * again (issue #16253). Called once every bucket of the index is filled; before that nothing is forgotten.
   */
  void unavailableIndexReplaced(final TypeIndex index) {
    if (unavailableIndexDefinitions.isEmpty() || !index.isComplete())
      return;
    final List<UnavailableIndex> replaced = new ArrayList<>(1);
    for (final UnavailableIndex unavailable : getUnavailableIndexes())
      if (unavailable.isSameIndexAs(index.getTypeName(), index.getPropertyNames(), index.getType()))
        replaced.add(unavailable);
    if (!replaced.isEmpty())
      recordFileChanges(() -> {
        forgetUnavailableIndexes(replaced);
        return null;
      });
  }

  private void forgetUnavailableIndexes(final Collection<UnavailableIndex> unavailableIndexes) {
    final Set<String> fileNames = new HashSet<>();
    for (final UnavailableIndex unavailable : unavailableIndexes)
      fileNames.addAll(unavailable.definitionsByFile().keySet());
    if (!fileNames.isEmpty())
      forgetUnavailableDefinitions((typeName, entry) -> fileNames.contains(entry.getKey()));
  }

  /**
   * Forgets the definitions {@code which} accepts, by the name of the type that declares the index and the entry of the file, and deletes
   * their files. Called inside a schema frame, whose save publishes both and whose entry ships them to the replicas.
   * <p>
   * The compacted file of a lost index stays until the next open: which of them it was is written in the page that is lost, and the load
   * keeps the ones a headerless file could claim and drops them once there is none ({@link #sweepOrphanCompactedIndexFiles}).
   */
  private void forgetUnavailableDefinitions(final BiPredicate<String, Map.Entry<String, JSONObject>> which) {
    final Map<String, Map<String, JSONObject>> kept = new HashMap<>();
    final Map<String, JSONObject> forgotten = new TreeMap<>();
    for (final Map.Entry<String, Map<String, JSONObject>> typeEntry : unavailableIndexDefinitions.entrySet())
      for (final Map.Entry<String, JSONObject> entry : typeEntry.getValue().entrySet())
        if (which.test(typeEntry.getKey(), entry))
          forgotten.put(entry.getKey(), entry.getValue());
        else
          kept.computeIfAbsent(typeEntry.getKey(), k -> new TreeMap<>()).put(entry.getKey(), entry.getValue());
    if (forgotten.isEmpty())
      return;

    unavailableIndexDefinitions = kept.isEmpty() ? Map.of() : kept;
    for (final Map.Entry<String, JSONObject> entry : forgotten.entrySet()) {
      final ComponentFile file = database.getFileManager().getFileByComponentName(entry.getKey());
      if (isHeaderlessIndexFile(file))
        dropFileOfLostIndex(file);
      if (INDEX_TYPE.LSM_SPARSE_VECTOR.name().equalsIgnoreCase(entry.getValue().getString("type", null)))
        dropSparseVectorFilesOf(entry.getValue().getString(LOGICAL_INDEX_NAME, entry.getKey()));
    }
  }

  /** The postings of a sparse vector index are in files of their own, named after it, which only the index itself drops otherwise. */
  private void dropSparseVectorFilesOf(final String indexName) {
    for (final ComponentFile file : database.getFileManager().getFiles()) {
      if (file == null)
        continue;
      final String prefix = SparseSegmentComponent.FILE_EXT.equals(file.getFileExtension()) ?
          indexName + "_seg" :
          SparsePostingLog.FILE_EXT.equals(file.getFileExtension()) ? indexName + "_plog" : null;
      if (prefix == null || !file.getComponentName().startsWith(prefix) || !file.getComponentName().substring(prefix.length())
          .chars().allMatch(Character::isDigit))
        continue;
      dropFileOfLostIndex(file);
      if (!database.getFileManager().existsFile(file.getFileId()))
        removeFile(file.getFileId());
    }
  }

  /** The definitions of the indexes a lost first page left out follow the rename of the type, and of its buckets (issue #16253). */
  private void renameUnavailableDefinitions(final String oldName, final String newName) {
    if (unavailableIndexDefinitions.isEmpty())
      return;
    final Map<String, Map<String, JSONObject>> renamed = new HashMap<>();
    for (final Map.Entry<String, Map<String, JSONObject>> typeEntry : unavailableIndexDefinitions.entrySet()) {
      final Map<String, JSONObject> definitions = new TreeMap<>();
      for (final Map.Entry<String, JSONObject> entry : typeEntry.getValue().entrySet()) {
        // the index of a super type covers the buckets of the renamed type too
        final String bucketName = entry.getValue().getString("bucket", "");
        final String newBucketName = rebaseComponentName(bucketName, oldName, newName, encoding);
        definitions.put(entry.getKey(), newBucketName != null && lookupBucket(bucketName) == null && lookupBucket(newBucketName) != null ?
            entry.getValue().copy().put("bucket", newBucketName) :
            entry.getValue());
      }
      renamed.put(typeEntry.getKey().equals(oldName) ? newName : typeEntry.getKey(), definitions);
    }
    unavailableIndexDefinitions = renamed;
  }

  /** The bucket a bucket index is named after ({@code <bucket>_<number>}, a compaction adds one more number), or null. */
  private Bucket bucketOfBucketIndexName(final String indexName) {
    String candidate = indexName;
    for (int i = 0; i < 4; i++) {
      final String base = LSMTreeIndexAbstract.compactionBaseName(candidate);
      if (base.equals(candidate))
        return null;
      final Bucket bucket = lookupBucket(base);
      if (bucket != null)
        return bucket;
      candidate = base;
    }
    return null;
  }

  /**
   * Drops compacted index files that no mutable index claimed during the load, together with the bloom filter files
   * that describe them. A crash between a
   * compaction's publication (schema saved, the mutable header already pointing at its CURRENT compacted
   * file) and the physical drop of a replaced or aborted compacted file leaves the stale file on disk; the
   * directory scan re-registers it at the next open, but nothing references it anymore, leaking its space
   * forever. Every legitimate compacted component gets its mainIndex set by the owning mutable index while
   * reading its header (SUB-INDEX FILE ID), so a compacted component still unclaimed after the whole schema
   * load is provably an orphan. A claim counts only while the mutable file that made it is still registered: the orphan sweep
   * ({@link #sweepOrphanBucketIndexFiles}) drops the mutable file of an interrupted rebuild in the same load, and the compacted
   * file and bloom filter it pointed at went on until the next open, the whole new index of the bucket, because the
   * back-pointer of the dropped mutable file still marked them claimed.
   * <p>
   * With one exception: a compacted file of the same index as a mutable file the load left out because its header page
   * has not arrived yet (issue #10046). That mutable is the one that would claim it, so the compacted file is kept - with
   * its bloom filter - until a later load finds the header, or the index is rebuilt.
   */
  private void sweepOrphanCompactedIndexFiles(final List<Component> snapshot) {
    final Set<String> awaitingHeader = headerlessMutableIndexBaseNames();
    final Set<Integer> claimed = new HashSet<>();
    for (final Component component : snapshot)
      if (component instanceof LSMTreeIndexMutable mutable && mutable.getSubIndex() != null)
        claimed.add(mutable.getSubIndex().getFileId());
    for (final Component component : snapshot) {
      if (component instanceof LSMTreeIndexBloomFilter filter) {
        // A filter is owned by exactly one compacted index; without it nothing can ever read the file again.
        final Component owner = filter.getOwnerName() != null ? getFileByName(filter.getOwnerName()) : null;
        if (owner instanceof LSMTreeIndexCompacted compactedOwner && awaitingHeader.contains(
            LSMTreeIndexAbstract.compactionBaseName(compactedOwner.getName())))
          continue;
        if (!(owner instanceof LSMTreeIndexCompacted compactedOwner) || compactedOwner.getMainIndex() == null
            || !claimed.contains(compactedOwner.getFileId())) {
          LogManager.instance().log(this, Level.INFO,
              "Dropping orphan index bloom filter file '%s' (fileId=%d)", null, filter.getName(), filter.getFileId());
          filter.dropQuietly();
        }
        continue;
      }

      if (!(component instanceof LSMTreeIndexCompacted compacted) || (compacted.getMainIndex() != null && claimed.contains(compacted.getFileId())))
        continue;

      if (awaitingHeader.contains(LSMTreeIndexAbstract.compactionBaseName(compacted.getName()))) {
        LogManager.instance().log(this, Level.WARNING,
            "Keeping unclaimed compacted index file '%s' (fileId=%d): a mutable file of the same index has no header page yet. "
                + "If it never arrives, run 'REBUILD INDEX' on that index or 'CHECK DATABASE FIX'",
            null, compacted.getName(), compacted.getFileId());
        continue;
      }

      LogManager.instance().log(this, Level.INFO,
          "Dropping orphan compacted index file '%s' (fileId=%d) left behind by an interrupted compaction", null,
          compacted.getName(), compacted.getFileId());
      try {
        database.getPageManager().deleteFile(database, compacted.getFileId());
        database.getFileManager().dropFile(compacted.getFileId());
        removeFile(compacted.getFileId());
      } catch (final Exception e) {
        LogManager.instance()
            .log(this, Level.WARNING, "Error on dropping orphan compacted index file '%s'", e, compacted.getName());
      }
    }
  }

  /** Called once the properties of every type are loaded, see {@link LSMTreeIndex#checkKeysOfDeclaredProperties}. */
  private static void checkKeysOfDeclaredProperties(final IndexInternal index, final LocalDocumentType type, final JSONObject indexJSON) {
    if (index instanceof LSMTreeIndex lsmTree)
      lsmTree.checkKeysOfDeclaredProperties(type, indexJSON);
    else if (index instanceof HashIndex hash)
      hash.checkKeysOfDeclaredProperties(type, indexJSON);
  }

  /**
   * Restores one property of {@code type} from its definition in the schema file, and contains the failure to it (issue #11301): a
   * property loop that aborts on its first refusal loses every property, type index and inheritance link the loop had not reached
   * yet, so a UNIQUE index stopped being enforced, and the next DDL statement saved the truncated schema over the file. Like the
   * index pass below (unavailable index definitions), what cannot be served is kept, not dropped: an attribute a setter refuses is
   * written back as read until it is set again, and a property that cannot be created at all keeps its whole definition until
   * CREATE PROPERTY or DROP PROPERTY of its name.
   */
  private void restoreProperty(final LocalDocumentType type, final String propName, final JSONObject definition) {
    final JSONObject unrestored = new JSONObject();
    final Property property;
    try {
      property = type.createProperty(propName, definition, (attribute, e) -> {
        LogManager.instance().log(this, Level.SEVERE,
            "Cannot restore the attribute '%s' of property '%s.%s' from the schema (%s): the property is loaded without it, and the "
                + "schema keeps the stored value until the attribute is set again", null, attribute, type.getName(), propName,
            reasonOf(e));
        if (attribute.startsWith("custom.")) {
          final String customKey = attribute.substring("custom.".length());
          JSONObject customKept = unrestored.getJSONObject("custom", null);
          if (customKept == null) {
            customKept = new JSONObject();
            unrestored.put("custom", customKept);
          }
          customKept.put(customKey, definition.getJSONObject("custom", new JSONObject()).opt(customKey));
        } else {
          unrestored.put(attribute, definition.get(attribute));
          if ("default".equals(attribute) && definition.has(AbstractProperty.DEFAULT_CREATOR))
            unrestored.put(AbstractProperty.DEFAULT_CREATOR, definition.get(AbstractProperty.DEFAULT_CREATOR));
        }
      }, (created, value) -> ((LocalProperty) created).restoreDefaultValue(value,
          definition.getString(AbstractProperty.DEFAULT_CREATOR, null)));
    } catch (final RuntimeException e) {
      LogManager.instance().log(this, Level.SEVERE,
          "Cannot restore property '%s.%s' from the schema (%s): the property is not loaded, and the schema keeps its definition "
              + "until the property is created or dropped", null, type.getName(), propName, reasonOf(e));
      type.keepUnrestorableProperty(propName, definition.copy());
      return;
    }

    if (property instanceof final LocalProperty local) {
      if (!unrestored.isEmpty())
        local.keepUnrestoredAttributes(unrestored);
      if (local.isDefaultWithoutCreator())
        warnAboutMissingCreator("The default value of property", type.getName() + "." + propName, null,
            "it is evaluated as whoever creates the record");
    }
  }

  /**
   * The refusal's own message: during the load, {@code recordFileChanges} wraps what a schema change throws in a generic
   * {@link DatabaseOperationException}, which would otherwise be all the log says.
   */
  private static String reasonOf(final RuntimeException e) {
    final Throwable reason = e instanceof DatabaseOperationException && e.getCause() != null ? e.getCause() : e;
    return reason.getMessage();
  }

  /**
   * Leaves out of the load in flight a bucket index whose persisted definition its index refused (issue #11568), the way a file
   * with no header page is left out (issue #10046): the index is not served and queries on its type scan instead, while its
   * definition is kept in the schema file verbatim and its file stays where it is, so correcting {@code schema.json} and
   * reopening brings the index back as it was. Creating an index on the same properties replaces the definition.
   * <p>
   * The loaded component is dropped from the load's index map, or it would stay there as a type-less index that the
   * orphan-relinking pass could bind to the definition of another index of the same bucket.
   */
  private void leaveOutRefusedIndexDefinition(final String typeName, final String indexName, final String registeredName,
      final IndexInternal component, final JSONObject indexJSON, final RuntimeException reason,
      final Map<String, Map<String, JSONObject>> unavailableIndexes, final Set<String> refusedIndexFiles) {
    final boolean incremental = isStagingPublication() && !isRebuildingEverything();
    IndexInternal published = null;
    for (final String name : new String[] { registeredName, indexName })
      if (lookupIndex(name) == component) {
        if (incremental) {
          // An incremental reload, whether it kept the component or staged a new one for a touched file: the name stays
          // published until the barrier withdraws the instance published under it, and an aborted load leaves it as it was
          stagedIndexMap.remove(name);
          final IndexInternal publishedUnderName = indexMap.get(name);
          if (publishedUnderName != null) {
            stagedIndexWithdrawals.put(name, publishedUnderName);
            published = publishedUnderName;
          }
        } else
          removeIndexDuringLoad(name);
      }
    // The published type index of the withdrawn instance goes with it at the barrier, unless this load registers one under the
    // same name again (another of its bucket indexes loads): left published, it would answer for a bucket index withdrawn
    final TypeIndex typeIndex = published != null ? published.getTypeIndex() : null;
    if (typeIndex != null && lookupIndex(typeIndex.getName()) == typeIndex)
      stagedIndexWithdrawals.putIfAbsent(typeIndex.getName(), typeIndex);
    // Its file is referenced by a schema entry, though not under its own name when the orphan-relinking pass met it: recorded,
    // or the sweep of unreferenced bucket-index files at the end of this open would drop the file the log says is kept
    if (!openLoadDone)
      indexEntriesReadAtLoad.add(component.getMostRecentFileName());

    unavailableIndexes.computeIfAbsent(typeName, k -> new TreeMap<>()).put(indexName, indexJSON.copy());
    refusedIndexFiles.add(indexName);

    // A UNIQUE one says so: nothing refuses a duplicate key until the definition is corrected (an HA node also re-installs the
    // database from its cluster, see getUnavailableUniqueIndexNames())
    final String unenforced = indexJSON.getBoolean("unique", false) ?
        " Its UNIQUE constraint on " + indexJSON.getJSONArray("properties", new JSONArray()) + " is NOT enforced meanwhile." :
        "";
    LogManager.instance().log(this, Level.SEVERE,
        "Index '%s' of type '%s' is unavailable: its definition in schema.json is refused (%s). Queries on the type scan instead of "
            + "using it.%s Its definition and its file are kept: correct the definition in schema.json and reopen the database, or "
            + "create an index on the same properties again with 'CREATE INDEX'", null, indexName, typeName,
        Objects.requireNonNullElse(reasonOf(reason), reason.getClass().getSimpleName()), unenforced);
  }

  /**
   * The definitions, keyed by file name, of the bucket indexes of {@code typeName} that the last load found bound to a file
   * with no header page (issue #10046): not served, but kept in the schema file until they can be again.
   */
  Map<String, JSONObject> getUnavailableIndexDefinitions(final String typeName) {
    final Map<String, JSONObject> definitions = unavailableIndexDefinitions.get(typeName);
    return definitions != null ? definitions : Map.of();
  }

  /**
   * Opens the window of a crashed database's open in which the schema is loaded ahead of the WAL replay (issue #12111). In it
   * a property name the load does not find in the dictionary is left to the replay instead of being registered. Registering it
   * committed a transaction of the open's own, which advanced the dictionary's page past the versions the WAL holds for it: the
   * replay then skipped the dead process's dictionary pages as superseded, and the names its records reference were lost, or
   * the replay of a later entry aborted the recovery on the misaligned page. Closed by {@link #endWalReplay(boolean)} once the
   * replay is over.
   */
  public void beginWalReplay() {
    namesLeftToTheReplay = false;
    walReplayPending = true;
  }

  /**
   * Closes the window {@link #beginWalReplay()} opened.
   *
   * @param replayCompleted whether the replay applied every transaction of the WAL
   *
   * @return whether the load left a property name to the replay, and the schema has to be loaded again: the replay restored it,
   *     or the WAL did not hold it either and that load decides, see {@link #dictionaryIdOfPropertyName(String)}
   */
  public boolean endWalReplay(final boolean replayCompleted) throws IOException {
    walReplayPending = false;
    final Dictionary current = dictionary;
    if (replayCompleted && current != null)
      current.onWalReplayCompleted();
    return namesLeftToTheReplay;
  }

  /**
   * The dictionary id of a property's name, registered when the dictionary does not have it yet; within the WAL-replay window
   * of an open the name is not registered (see {@link #beginWalReplay()}) and -1 comes back for it until the reload that follows
   * the replay.
   * <p>
   * A schema READ on a node of an HA cluster never registers a name either (issue #16334). Its dictionary pages come from the
   * replicated log, and a name that is not there was lost with a page a power loss dropped: the log still has the entry that wrote
   * it. Registering it here commits a local transaction, so the replay of that entry skips the page as superseded, the names end up
   * under other ids than the rest of the cluster's, and the copy counts transactions the cluster does not have, which the bootstrap
   * verification took for fresher data. Without the entry, the first record that uses the name registers it, replicated.
   */
  int dictionaryIdOfPropertyName(final String name) {
    final int id = getDictionary().getIdByName(name, false);
    if (id >= 0)
      return id;
    if (walReplayPending) {
      namesLeftToTheReplay = true;
      return id;
    }
    if (isReadingFromFile() && isReplicatedNode())
      return id;
    return getDictionary().getIdByName(name, true);
  }

  /** The names of the declared properties the dictionary does not hold, see {@link #dictionaryIdOfPropertyName(String)}. */
  public Set<String> getPropertyNamesMissingFromDictionary() {
    final Dictionary current = getDictionary();
    final Set<String> missing = new TreeSet<>();
    for (final DocumentType type : getTypes())
      for (final Property property : type.getProperties())
        if (current.getIdByName(property.getName(), false) < 0)
          missing.add(property.getName());
    return missing;
  }

  /**
   * True when a bucket index the last load left out for a missing header page (issue #10046) now has a page in its file. The
   * schema of a crashed database is loaded before the WAL replay, so an index created just before the crash, whose header page
   * the WAL holds but the asynchronous flush never wrote, is found headerless by that load and completed by the replay.
   * <p>
   * A manual index has no entry under a type to be missed by, so the files are asked too: one of an index the load made no
   * component of, and that has a page (issue #16249). A HASH index is not left out: it stays, not valid, and is asked itself.
   */
  public boolean hasUnavailableIndexCompletedSinceLoad() {
    final Set<String> refused = refusedIndexDefinitionFiles;
    for (final Map<String, JSONObject> definitions : unavailableIndexDefinitions.values())
      for (final String fileName : definitions.keySet()) {
        // its file is complete: what is wrong is the definition, which no replay changes
        if (refused.contains(fileName))
          continue;
        final ComponentFile file = database.getFileManager().getFileByComponentName(fileName);
        try {
          if (file != null && file.getSize() > 0)
            return true;
        } catch (final IOException e) {
          LogManager.instance().log(this, Level.WARNING, "Cannot read the size of index file '%s'", e, fileName);
        }
      }

    for (final ComponentFile file : database.getFileManager().getFiles())
      if (file != null && HEADER_PAGE_INDEX_EXTENSIONS.contains(file.getFileExtension()) && getFileByIdIfExists(file.getFileId()) == null)
        try {
          if (file.getSize() > 0)
            return true;
        } catch (final IOException e) {
          LogManager.instance().log(this, Level.WARNING, "Cannot read the size of index file '%s'", e, file.getFileName());
        }

    for (final Index index : indexMap.values())
      if (index instanceof HashIndex hashIndex)
        try {
          if (hashIndex.isMetadataPageCompletedSinceLoad())
            return true;
        } catch (final IOException e) {
          LogManager.instance().log(this, Level.WARNING, "Cannot read the metadata page of index '%s'", e, hashIndex.getName());
        }
    return false;
  }

  /**
   * The file names of the UNIQUE bucket indexes the last load could not serve for a missing header page (issue #11258) and
   * that no index on the same properties has replaced since. A unique index in that state enforces nothing: the node that
   * loaded it accepts duplicates a healthy peer would refuse, and no local step can tell a half-arrived compaction file
   * from one a power loss emptied. An HA node reads this to re-install the database from its cluster.
   * <p>
   * A UNIQUE definition the load refused (issue #11568) is listed too: it enforces nothing either, and a definition edited on
   * this node alone is what a re-install from the cluster repairs. When the cluster holds the same refused definition the
   * re-install cannot repair it, but it cannot loop on it either: the HA node reads this list once, when its Raft server starts,
   * and the quarantine lifts when the re-install completes, so a restart costs one re-install and the cluster stays uniform.
   * <p>
   * A UNIQUE HASH index with no metadata page (issue #16249) is listed as well: it stays in the schema, but it can check nothing and
   * refuses the writes of its bucket.
   */
  public List<String> getUnavailableUniqueIndexNames() {
    final List<String> names = new ArrayList<>();
    for (final Index index : indexMap.values())
      if (index instanceof HashIndex hashIndex && hashIndex.isUnique() && hashIndex.isAutomatic() && hashIndex.isContentMissing())
        names.add(hashIndex.getMostRecentFileName());

    final Map<String, Map<String, JSONObject>> unavailable = unavailableIndexDefinitions;
    if (unavailable.isEmpty())
      return names;

    for (final Map.Entry<String, Map<String, JSONObject>> typeEntry : unavailable.entrySet()) {
      final LocalDocumentType type = existsType(typeEntry.getKey()) ? getType(typeEntry.getKey()) : null;
      for (final Map.Entry<String, JSONObject> entry : typeEntry.getValue().entrySet()) {
        final JSONObject definition = entry.getValue();
        if (!definition.getBoolean("unique", false))
          continue;
        final List<String> properties = definition.getJSONArray("properties", new JSONArray()).toListOfStrings();
        // Replaced by REBUILD INDEX or CREATE INDEX since the load: the unique index is served again. A VALID one only: the type
        // index the other buckets of a multi-bucket type still load is there too, incomplete, and enforces nothing on this bucket
        if (type != null && !properties.isEmpty() && hasValidIndex(type.getIndexesByProperties(properties)))
          continue;
        names.add(entry.getKey());
      }
    }
    return names;
  }

  /**
   * The names of the UNIQUE bucket indexes served without the compacted sub-index their header names, because the load could not
   * attach it ("File with id N was not found", issue #12348). Such an index answers from its mutable pages alone, so it refuses no
   * duplicate of a key only the lost sub-index held: an HA node reads this, with {@link #getUnavailableUniqueIndexNames()}, to
   * re-install the database from its cluster rather than serve, and lead with, a constraint it does not enforce. REBUILD INDEX
   * replaces the index and empties the list.
   */
  public List<String> getPartiallyLoadedUniqueIndexNames() {
    List<String> names = null;
    for (final Index index : getIndexes())
      if (index instanceof LSMTreeIndex lsm && lsm.isUnique() && lsm.getMutableIndex().getDetachedSubIndex() != null) {
        if (names == null)
          names = new ArrayList<>(2);
        names.add(lsm.getName());
      }
    return names != null ? names : List.of();
  }

  private static boolean hasValidIndex(final List<TypeIndex> indexes) {
    for (final TypeIndex index : indexes)
      if (index.isValid())
        return true;
    return false;
  }

  /**
   * Whether the dictionary file was found without any committed page at load while the schema declares types (issue #11258):
   * a power loss kept the file name and dropped its content, so every type and property name the records refer to is gone and
   * they read back as null. A dictionary is never legitimately empty once a type exists, because creating a type or a property
   * writes its name there. An HA node reads this to re-install the database from its cluster.
   */
  public boolean isDictionaryLostForExistingTypes() {
    final Dictionary current = dictionary;
    return current != null && current.wasHeaderPageRecreated() && !typeMap().isEmpty();
  }

  /**
   * The compaction base names ({@link LSMTreeIndexAbstract#compactionBaseName}) of the mutable LSM index files the file
   * manager holds and this load did not turn into a component: the ones refused for a missing header (issue #10046).
   */
  private Set<String> headerlessMutableIndexBaseNames() {
    Set<String> names = null;
    for (final ComponentFile file : database.getFileManager().getFiles()) {
      if (file == null)
        continue;
      final String ext = file.getFileExtension();
      if ((LSMTreeIndexMutable.UNIQUE_INDEX_EXT.equals(ext) || LSMTreeIndexMutable.NOTUNIQUE_INDEX_EXT.equals(ext))
          && lookupFile(file.getFileId()) == null) {
        if (names == null)
          names = new HashSet<>();
        names.add(LSMTreeIndexAbstract.compactionBaseName(file.getComponentName()));
      }
    }
    return names != null ? names : Collections.emptySet();
  }

  // KEY PREFIX IN reportedUpgradeWarnings: A TYPE LEFT BEHIND BY AN OLDER VERSION (#8169) IS AN UPGRADE LEFTOVER TOO
  private static final String BUCKETLESS_TYPE_WARNING_PREFIX = "bucketless-type:";
  // KEY PREFIX IN reportedUpgradeWarnings: A LIGHTWEIGHT EDGE TYPE WITH A CONSTRAINT IT CANNOT APPLY, ACCEPTED BEFORE #9846
  private static final String UNENFORCED_LIGHTWEIGHT_CONSTRAINT_WARNING_PREFIX = "unenforced-lightweight-constraint:";
  // KEY PREFIX IN reportedUpgradeWarnings: A CONTINUOUS AGGREGATE CREATED BEFORE #10804, WITH NO INDEX ON ITS BUCKET COLUMN
  private static final String UNINDEXED_AGGREGATE_WARNING_PREFIX = "unindexed-continuous-aggregate:";
  // KEY PREFIX IN reportedUpgradeWarnings: A TYPE LINKED BELOW A BACKING TYPE BEFORE #11204
  private static final String BACKING_SUBTYPE_WARNING_PREFIX     = "subtype-of-backing-type:";

  /**
   * Issue #10804: names, once per aggregate for the life of this schema, a continuous aggregate whose refresh scans its whole backing
   * type, with the statements that index it. Never breaks the load: the warning is advice.
   */
  private void warnAboutUnindexedContinuousAggregate(final ContinuousAggregateImpl aggregate) {
    final String warning;
    try {
      warning = aggregate.getUpgradeWarning();
    } catch (final Exception e) {
      LogManager.instance().log(this, Level.FINE, "Cannot tell whether continuous aggregate '%s' has an index on its bucket column", e,
          aggregate.getName());
      return;
    }
    if (warning != null && reportedUpgradeWarnings.add(UNINDEXED_AGGREGATE_WARNING_PREFIX + aggregate.getName()))
      LogManager.instance().log(this, Level.WARNING, "Database '%s': %s", null, database.getName(), warning);
  }

  /**
   * #8187: a {@code schema.json} written by a version affected by #8169 carries a dropped type as a real entry with no
   * buckets, and it was loaded silently: the first sign was an insert failing. A document, vertex or edge type with no
   * bucket and no subtype can never hold a record, so name it at open together with the remedy. It is not removed
   * automatically: {@code ALTER TYPE ... BUCKET -<name>} can legitimately leave a type without buckets.
   */
  private void warnAboutTypesThatCannotHoldRecords(final Collection<String> typeNames) {
    for (final String typeName : typeNames) {
      final LocalDocumentType type = getType(typeName);
      if (type instanceof LocalTimeSeriesType || !type.getBuckets(false).isEmpty() || !type.getSubTypes().isEmpty())
        continue;
      // ONCE PER TYPE FOR THE LIFE OF THIS SCHEMA: UNDER HA loadIncremental() RE-READS THE CONFIGURATION FOR EVERY
      // REPLICATED DDL, AND THE TYPE IS DELIBERATELY LEFT IN PLACE
      if (!reportedUpgradeWarnings.add(BUCKETLESS_TYPE_WARNING_PREFIX + typeName))
        continue;
      LogManager.instance().log(this, Level.WARNING,
          "Type '%s' in database '%s' has no buckets and no subtypes, so it cannot hold any record. If it is a type dropped by a version "
              + "affected by issue #8169, remove it with DROP TYPE `%s`; otherwise add a bucket with ALTER TYPE `%s` BUCKET +<bucket>",
          null, typeName, database.getName(), typeName, typeName);
    }
  }

  @Override
  public TimeZone getTimeZone() {
    return timeZone;
  }

  @Override
  public void setTimeZone(final TimeZone timeZone) {
    this.timeZone = timeZone;
  }

  @Override
  public ZoneId getZoneId() {
    return zoneId;
  }

  /**
   * Saved with the schema and, under HA, replicated with it (issue #9747): see {@link #recordChange(Runnable)}.
   */
  public void setZoneId(final ZoneId zoneId) {
    database.checkPermissionsOnDatabase(SecurityDatabaseUser.DATABASE_ACCESS.UPDATE_DATABASE_SETTINGS);
    if (!Objects.equals(this.zoneId, zoneId))
      recordChange(() -> this.zoneId = zoneId);
  }

  /**
   * Whether this database's records may hold openCypher temporals as the ISO text releases before the native temporal
   * types wrote (issue #9636). openCypher then restores such a text, on a property the schema does not declare, the
   * way those releases read it back.
   */
  public boolean isLegacyTemporalText() {
    return legacyTemporalText;
  }

  /**
   * Marks the openCypher temporals of this database as stored natively, once {@code db.migrateLegacyTemporals()} has
   * rewritten the legacy text (issue #9636). Saved with the schema. There is no way back: a String written after this
   * point is a String.
   * <p>
   * Flipped inside a schema recording session, not by a bare {@link #saveConfiguration()}: under HA the session is what
   * ships the schema to the followers, and a bare save only rewrote the leader's own file, so every follower stayed
   * legacy and answered the same openCypher read differently (issue #9712).
   */
  public void markTemporalStorageNative() {
    database.checkPermissionsOnDatabase(SecurityDatabaseUser.DATABASE_ACCESS.UPDATE_DATABASE_SETTINGS);
    // Read outside the write lock on purpose: two callers racing past it both set the same value, one save more. And no
    // reset on a failed session: past the callback the leader holds the change and the HA session handles a change it
    // could not publish (issue #9558); putting the flag back would only make memory disagree with this node's file
    if (!legacyTemporalText)
      return;
    recordFileChanges(() -> {
      legacyTemporalText = false;
      return null;
    });
  }

  @Override
  public String getDateFormat() {
    return dateFormat;
  }

  @Override
  public void setDateFormat(final String dateFormat) {
    database.checkPermissionsOnDatabase(SecurityDatabaseUser.DATABASE_ACCESS.UPDATE_DATABASE_SETTINGS);
    if (!Objects.equals(this.dateFormat, dateFormat))
      recordChange(() -> {
        // the MIN and MAX of a date property are read through this pattern on every write (issue #9976 follow-up). Checked
        // under the write lock, which a concurrent ALTER PROPERTY ... MIN takes too
        DocumentValidator.requireDateConstraintsSatisfiableUnder(database, "the date format to '" + dateFormat + "'",
            database.getSerializer().getDateImplementation(), database.getSerializer().getDateTimeImplementation(),
            this.dateTimeFormat, dateFormat);
        this.dateFormat = dateFormat;
      }, () -> SchemaValueSize.of(dateFormat) - SchemaValueSize.of(this.dateFormat));
  }

  @Override
  public String getDateTimeFormat() {
    return dateTimeFormat;
  }

  @Override
  public void setDateTimeFormat(final String dateTimeFormat) {
    database.checkPermissionsOnDatabase(SecurityDatabaseUser.DATABASE_ACCESS.UPDATE_DATABASE_SETTINGS);
    if (!Objects.equals(this.dateTimeFormat, dateTimeFormat))
      recordChange(() -> {
        DocumentValidator.requireDateConstraintsSatisfiableUnder(database, "the datetime format to '" + dateTimeFormat + "'",
            database.getSerializer().getDateImplementation(), database.getSerializer().getDateTimeImplementation(),
            dateTimeFormat, this.dateFormat);
        this.dateTimeFormat = dateTimeFormat;
      }, () -> SchemaValueSize.of(dateTimeFormat) - SchemaValueSize.of(this.dateTimeFormat));
  }

  /**
   * Applies a schema change that creates or drops no file inside a schema recording session (issue #9747). The session
   * saves {@code schema.json} on its way out and, under HA, is what ships the schema to the followers. A bare
   * {@link #saveConfiguration()} did the former and not the latter: the change existed on the leader alone, so a
   * constraint was not enforced by a follower - nor by the node that became leader after a failover - and the date
   * settings answered differently per node. Validate before calling, so a refused value touches nothing. During the
   * schema load the session is a plain call. Nested in another frame on this thread, the outermost one saves.
   */
  void recordChange(final Runnable change) {
    recordChange(change, null);
  }

  /** @param documentGrowth as in {@link #recordFileChanges(Callable, LongSupplier)} */
  void recordChange(final Runnable change, final LongSupplier documentGrowth) {
    recordFileChanges(() -> {
      change.run();
      return null;
    }, documentGrowth);
  }

  /**
   * Runs {@code change}, one schema change preceded by the check of the records it is declared over, in one session: no transaction
   * commits between the two (issue #14770), and on an HA leader the ones already past the first phase of their commit are published before.
   * A refusal leaves the session with nothing to publish, so the check comes first and changes nothing.
   */
  public void recordCheckedChange(final Runnable change) {
    // several changes: the frame of the change itself, nested in this one, asks whether the schema document has room for it
    recordFileChanges(() -> {
      change.run();
      return null;
    }, false, true, null);
  }

  /** Runs a change that takes back one made in the same session: it is never refused for the size of the schema document. */
  public void recordTakeBack(final Runnable change) {
    recordChange(change);
  }

  /**
   * Refuses a change made of several sessions, before the first one, when the schema document has no room for it: the ones after it
   * would be refused with the first one applied.
   */
  public void requireRoomInDocument(final long growth) {
    documentSize.requireRoom(growth);
  }

  /** The size of the schema document in bytes, as far as it is known without rendering it. */
  public long getDocumentSize() {
    return documentSize.current();
  }

  @Override
  public JSONObject getExtension(final String name) {
    final JSONObject ext = extensions.get(name);
    return ext != null ? ext.copy() : null;
  }

  /** The links of this database to other ones (issue #15819), null when it never had any. */
  public DatabaseLinkTable getDatabaseLinks() {
    // A CHANGE REPLACES THE EXTENSION, SEE setExtension()
    final JSONObject extension = extensions.get(DatabaseLinkTable.EXTENSION);
    if (extension == null)
      return null;
    final ReadDatabaseLinks read = databaseLinks;
    if (read != null && read.extension == extension)
      return read.table;
    final DatabaseLinkTable table = DatabaseLinkTable.of(extension);
    databaseLinks = new ReadDatabaseLinks(extension, table);
    return table;
  }

  private record ReadDatabaseLinks(JSONObject extension, DatabaseLinkTable table) {
  }

  /**
   * Runs {@code change}, which reads the links and then writes them, in one schema frame: with locking off
   * ({@code arcadedb.backup.enabled=false}) the write lock of the database lets another one in between, the frame does not.
   */
  public <T> T changeDatabaseLinks(final Callable<Object> change) {
    database.checkPermissionsOnDatabase(SecurityDatabaseUser.DATABASE_ACCESS.UPDATE_SCHEMA);
    // The size is asked by setExtension(), which writes the links
    return recordFileChanges(change, false, true, null);
  }

  /** Whether the calling thread is inside a schema change of this database, whose write lock it holds then. */
  public boolean isChangedByCurrentThread() {
    return frameOwner == Thread.currentThread();
  }

  @Override
  public void setExtension(final String name, final JSONObject value) {
    if (PENDING_INDEX_REBUILD.equals(name))
      throw new SchemaException("The schema extension '" + name + "' is reserved: it holds the definitions of the indexes a TRUNCATE "
          + "TYPE has to create again. Use REBUILD INDEX or DROP INDEX on them instead");
    database.checkPermissionsOnDatabase(SecurityDatabaseUser.DATABASE_ACCESS.UPDATE_SCHEMA);
    // Inside a schema recording session, not followed by a bare saveConfiguration(): under HA only the session ships the
    // schema, so the extension existed on the leader alone (issue #9747)
    // THE CALLER GOES ON CHANGING ITS OWN OBJECT
    recordChange(() -> replaceExtension(name, value != null ? value.copy() : null),
        () -> SchemaValueSize.ofEntry(name, value) - SchemaValueSize.ofEntry(name, extensions.get(name)));
  }

  private synchronized void replaceExtension(final String name, final JSONObject value) {
    final Map<String, JSONObject> changed = new LinkedHashMap<>(extensions);
    if (value == null)
      changed.remove(name);
    else
      changed.put(name, value);
    extensions = changed;
  }

  /**
   * Drops the indexes of {@code definitions} and records the definitions under {@link #PENDING_INDEX_REBUILD}, in one schema frame
   * and so in one save (issue #14339): no {@code schema.json} has the indexes gone and their definitions not recorded. A drop that is
   * refused leaves the definitions as they were, except those of the indexes it dropped before it failed.
   */
  public void dropIndexesKeepingDefinitions(final List<PendingIndexRebuild> definitions) {
    if (definitions.isEmpty())
      return;

    database.checkPermissionsOnDatabase(SecurityDatabaseUser.DATABASE_ACCESS.UPDATE_SCHEMA);

    final List<String> indexNames = new ArrayList<>(definitions.size());
    for (final PendingIndexRebuild definition : definitions)
      indexNames.add(definition.name());

    recordFileChanges(() -> {
      final JSONObject before;
      synchronized (this) {
        before = extensions.get(PENDING_INDEX_REBUILD);
        final PendingIndexRebuilds pending = PendingIndexRebuilds.fromExtension(before);
        // BEFORE ANYTHING IS DROPPED OR RECORDED: A DEFINITION READ BEFORE A RENAME OR A DROP OF ITS TYPE OR INDEX NAMES WHAT IS GONE
        for (final PendingIndexRebuild definition : definitions)
          checkDefinitionIsCurrent(definition, pending);
        for (final PendingIndexRebuild definition : definitions)
          pending.add(definition);
        storePendingIndexRebuilds(pending);
      }
      try {
        dropIndexes(indexNames);
      } catch (final RuntimeException e) {
        synchronized (this) {
          final PendingIndexRebuilds pending = PendingIndexRebuilds.fromExtension(before);
          // only the definitions of the indexes this call dropped: one held before keeps what it was, its failure mark included
          for (final PendingIndexRebuild definition : definitions)
            if (pending.get(definition.name()) == null && lookupIndex(definition.name()) == null)
              pending.add(definition);
          storePendingIndexRebuilds(pending);
        }
        throw e;
      }
      return null;
    });
  }

  /**
   * Refuses, with a retryable {@link ConcurrentModificationException}, a definition that no longer describes what the schema holds
   * (issue #14339): its type is gone, or its name is neither an index of its type nor a definition held. A truncate reads the
   * definitions before it claims them and drops the indexes in a frame of its own, so a rename of the type in between (which moves the
   * indexes and the held definitions to the names of the new type) would have it drop nothing and record definitions nothing creates.
   */
  private void checkDefinitionIsCurrent(final PendingIndexRebuild definition, final PendingIndexRebuilds pending) {
    final IndexInternal index = lookupIndex(definition.name());
    final boolean current = existsType(definition.typeName()) && (index != null ?
        definition.typeName().equals(index.getTypeName()) :
        pending.get(definition.name()) != null);
    if (!current)
      throw new ConcurrentModificationException(
          "The index '" + definition.name() + "' of type '" + definition.typeName() + "' changed after it was read to be dropped and "
              + "created again (a rename or a drop of the type or of the index ran meanwhile): try again");
  }

  /** The definitions of the indexes a truncate dropped and that are not created again yet (issue #14339), failed ones included. */
  public List<PendingIndexRebuild> getPendingIndexRebuilds() {
    return readPendingIndexRebuilds().list();
  }

  /** The definition of the index {@code indexName} a truncate dropped and that is not created again yet, or null. */
  public PendingIndexRebuild getPendingIndexRebuild(final String indexName) {
    return readPendingIndexRebuilds().get(indexName);
  }

  /** Discards the definition of {@code indexName} ({@code DROP INDEX} of an index that waits for its rebuild). Whether there was one. */
  public boolean forgetPendingIndexRebuild(final String indexName) {
    // an entry this version cannot read is held under its name too, and is discarded the same way
    if (!readPendingIndexRebuilds().holds(indexName))
      return false;

    database.checkPermissionsOnDatabase(SecurityDatabaseUser.DATABASE_ACCESS.UPDATE_SCHEMA);
    final boolean[] removed = new boolean[1];
    recordChange(() -> changePendingIndexRebuilds(pending -> {
      // in the frame: a truncate claims before the frame that records its definitions, so a claim made before this frame is seen here
      checkNotHeldByARunningTruncate(indexName);
      return removed[0] = pending.remove(indexName);
    }));
    return removed[0];
  }

  /**
   * Refuses, with a retryable {@link ConcurrentModificationException}, to discard the definition of {@code indexName} while a truncate
   * running in another thread holds it (issue #14339): the truncate creates the index from it when it ends, and with the definition
   * gone it would end with neither. A build of the definition by {@link #rebuildPendingIndexes} in another thread (the open, the leader
   * of a cluster, a REBUILD INDEX) holds it the same way, and is refused the same way.
   */
  private void checkNotHeldByARunningTruncate(final String indexName) {
    final Thread running = runningTruncates.get(indexName);
    if (running != null && running != Thread.currentThread() && running.isAlive())
      throw new ConcurrentModificationException(
          "The index '" + indexName + "' is created again from its definition by a TRUNCATE TYPE, a REBUILD INDEX or the rebuild of "
              + "the indexes a truncate left running in another thread: try again once it ends");
  }

  /**
   * Refuses, with a retryable {@link ConcurrentModificationException}, a CREATE INDEX of {@code indexType}'s family on
   * {@code propertyNames} of {@code type} while a truncate or a REBUILD INDEX running in another thread holds a definition the index
   * would replace (issue #14339). The new index would consume the definition when it is published, and the other thread then count it
   * accounted for: a truncate holding a UNIQUE definition reported success with a NOT UNIQUE index in its place, and the writes admitted
   * meanwhile without the constraint. The holder's own build is not refused. Asked by the build under the schema write lock.
   */
  void checkNoClaimedDefinitionReplacedBy(final LocalDocumentType type, final List<String> propertyNames,
      final Schema.INDEX_TYPE indexType) {
    if (runningTruncates.isEmpty())
      return;
    final Thread current = Thread.currentThread();
    for (final PendingIndexRebuild definition : getPendingIndexRebuilds()) {
      if (!definition.typeName().equals(type.getName()) || !definition.propertyNames().equals(propertyNames)
          || !sameIndexFamily(definition.indexType(), indexType))
        continue;
      final Thread holder = runningTruncates.get(definition.name());
      if (holder != null && holder != current && holder.isAlive())
        throw new ConcurrentModificationException(
            "Cannot create the index on type '" + type.getName() + "', properties " + propertyNames + ": it would replace the index '"
                + definition.name() + "', which a TRUNCATE TYPE, a REBUILD INDEX or the rebuild of the indexes a truncate left, running "
                + "in another thread, creates again from its definition. Try again once it ends");
    }
  }

  /** Whether an index of {@code a} and one of {@code b} on the same properties are of one family: COLUMNAR, FULL_TEXT, or a key index. */
  static boolean sameIndexFamily(final Schema.INDEX_TYPE a, final Schema.INDEX_TYPE b) {
    if (a == Schema.INDEX_TYPE.COLUMNAR || b == Schema.INDEX_TYPE.COLUMNAR)
      return a == b;
    return (a == Schema.INDEX_TYPE.FULL_TEXT) == (b == Schema.INDEX_TYPE.FULL_TEXT);
  }

  /**
   * Creates the indexes of the definitions {@code which} accepts (issue #14339). Each creation removes its definition in its own save.
   * Skipped: a definition marked as failed, and one another thread holds: a truncate running on it ({@link #truncateRunning}), or
   * another call of this method building it. Discarded, with a WARNING: one whose type is not the type it was taken from
   * ({@link PendingIndexRebuild#isOfType}). Every one is tried, whatever the ones before did.
   * <p>
   * This thread holds each definition, in the map a truncate claims its indexes in, from before it is read again until its build
   * ended: a truncate of the type that comes meanwhile is refused before it drops anything, and so is a DROP INDEX of the definition.
   * Checked only before the build, a truncate could claim and drop in between, and the build then made the index live under its
   * deletes (#4352) and removed the definition the truncate had just recorded.
   * <p>
   * A failure is marked on its definition, with a SEVERE line, and the definition is not tried again by a later call, unless it is one
   * that a retry can cure: a {@link NeedRetryException} (a leader refusal extends it), a {@link DatabaseIsReadOnlyException}, or any
   * failure once the database is closed.
   *
   * @return the first failure, or null when every definition tried was created
   */
  public RuntimeException rebuildPendingIndexes(final Predicate<PendingIndexRebuild> which) {
    return rebuildPendingIndexes(which, PendingIndexRebuild.DEFAULT_BUILD_SETTINGS);
  }

  /**
   * As {@link #rebuildPendingIndexes(Predicate)}, each build set up by {@code buildSettings} ({@code REBUILD INDEX ... WITH batchSize,
   * maxAttempts}, and the callback that counts what it indexed).
   */
  public RuntimeException rebuildPendingIndexes(final Predicate<PendingIndexRebuild> which,
      final Consumer<TypeIndexBuilder> buildSettings) {
    final Thread current = Thread.currentThread();
    // AN INDEX BUILD WAITS FOR THE ASYNC WORKERS, WHICH NEED THE WRITE LOCK A FRAME OF THIS THREAD HOLDS: IT WOULD NEVER END
    if (frameOwner == current)
      throw new SchemaException("The indexes a truncate dropped cannot be created again from inside a schema change: the build waits "
          + "for the asynchronous writers, which wait for the schema change to end");
    RuntimeException first = null;
    for (final PendingIndexRebuild definition : getPendingIndexRebuilds()) {
      if (definition.failure() != null || !which.test(definition))
        continue;
      final Claim claim = claim(definition.name(), current);
      if (claim == Claim.HELD_BY_ANOTHER)
        continue;
      try {
        final RuntimeException failure = buildHeldDefinition(definition, buildSettings);
        if (failure != null && first == null)
          first = failure;
      } finally {
        if (claim == Claim.TAKEN)
          runningTruncates.remove(definition.name(), current);
      }
    }
    return first;
  }

  /** Builds the index of {@code definition}, which this thread holds. The failure, or null when it was created or was not needed. */
  private RuntimeException buildHeldDefinition(final PendingIndexRebuild definition, final Consumer<TypeIndexBuilder> buildSettings) {
    // READ AGAIN: ANOTHER CALLER (THE OPEN, A REBUILD INDEX, A CREATE INDEX) MAY HAVE CREATED IT SINCE THE LIST WAS READ, OR MARKED IT
    final PendingIndexRebuild latest = getPendingIndexRebuild(definition.name());
    if (latest == null || latest.failure() != null)
      return null;

    // A TYPE OF THE NAME THAT IS NOT THE ONE THE DEFINITION WAS TAKEN FROM (DROPPED AND CREATED AGAIN BY A VERSION THAT KEEPS THE
    // DEFINITIONS WITHOUT READING THEM): ITS INDEX, A UNIQUE CONSTRAINT MAYBE, IS NOT THE NEW TYPE'S. ONE LOOKUP, WHICH A CONCURRENT
    // DROP TYPE CANNOT MAKE THROW: A TYPE GONE IS THE CASE OF NO TYPE, AND THE OTHER DEFINITIONS ARE TRIED ALL THE SAME
    final LocalDocumentType currentType = getTypeOrNull(latest.typeName());
    if (currentType != null && !latest.isOfType(currentType)) {
      LogManager.instance().log(this, Level.WARNING,
          "The index '%s' that a truncate dropped is not created again and its definition is discarded: the type '%s' is not the one it "
              + "was taken from, which was dropped, and a type of the same name created since", null, latest.name(), latest.typeName());
      recordChange(() -> changePendingIndexRebuilds(pending -> pending.remove(latest.name())));
      return null;
    }

    // AN INDEX OF THE FAMILY IS ON THE PROPERTIES ALREADY (CREATED BEFORE THE DEFINITION WAS RECORDED, OR BY A NODE THAT DOES NOT
    // KNOW THE DEFINITIONS): IT REPLACES THE DEFINITION AS A CREATE INDEX DOES, AND THE BUILD WOULD ONLY BE REFUSED AS A DUPLICATE
    final TypeIndex replacing = replacingIndex(latest);
    if (replacing != null) {
      if (latest.unique() && !replacing.isUnique())
        LogManager.instance().log(this, Level.WARNING,
            "The UNIQUE index '%s' of type '%s' that a truncate dropped is not created again: the type has the NOT UNIQUE index '%s' "
                + "of the same kind on %s, which replaces it. The UNIQUE constraint on %s is not enforced: drop '%s' and create the "
                + "index UNIQUE to restore it", null, latest.name(), latest.typeName(), replacing.getName(), latest.propertyNames(),
            latest.propertyNames(), replacing.getName());
      else
        LogManager.instance().log(this, Level.INFO,
            "The index '%s' of type '%s' that a truncate dropped is not created again: the type has the index '%s' of the same kind "
                + "on %s already", null, latest.name(), latest.typeName(), replacing.getName(), latest.propertyNames());
      recordChange(() -> changePendingIndexRebuilds(pending -> pending.remove(latest.name())));
      return null;
    }

    try {
      FailPoints.hit(FailPoints.SCHEMA_BEFORE_PENDING_INDEX_REBUILD);
      // THE BUILD CHECKS, UNDER THE SCHEMA WRITE LOCK, THAT THE DEFINITION IS STILL HELD AND ITS TYPE STILL THE ONE IT WAS TAKEN FROM
      latest.create(this, builder -> {
        builder.withPendingDefinition(latest);
        buildSettings.accept(builder);
      });
      return null;
    } catch (final RuntimeException e) {
      // CREATED BY ANOTHER CALLER BETWEEN THE READ ABOVE AND THE BUILD: NOTHING FAILED, THE INDEX IS THERE
      if (getPendingIndexRebuild(definition.name()) == null)
        return null;
      if (isRetryableRebuildFailure(e))
        LogManager.instance().log(this, Level.WARNING,
            "The index '%s' of type '%s' was not created again after a truncate, it will be tried again: %s", null,
            definition.name(), definition.typeName(), e.toString());
      else
        markPendingIndexRebuildFailed(definition, e);
      return e;
    }
  }

  /**
   * Declares the truncate of this thread as running on {@code indexNames} until the answer is closed (issue #14339): meanwhile
   * {@link #rebuildPendingIndexes} of any other thread skips their definitions, so it does not take the truncate for one a crash ended.
   * <p>
   * An index another live thread holds (its truncate, or its build of the index from the definition) is not taken over: a truncate
   * would then skip the definition when it creates its indexes again and report success without it, and a build would make the index
   * live under the deletes. What this call claimed is released, and it is refused with a retryable
   * {@link ConcurrentModificationException}, before the caller has dropped anything. A name this thread holds already stays held
   * by the outer claim.
   * <p>
   * When the claim ends with definitions of its indexes left that are not marked failed (the truncate could not create them again,
   * and a retry can), the database is told ({@link DatabaseInternal#pendingIndexRebuildsLeftByATruncate}): on the leader of a cluster
   * that queues the run that creates them, which skipped them while they were claimed.
   */
  public TruncateClaim truncateRunning(final Collection<String> indexNames) {
    final Thread current = Thread.currentThread();
    final List<String> claimed = new ArrayList<>(indexNames.size());
    for (final String indexName : indexNames) {
      final Claim claim = claim(indexName, current);
      if (claim == Claim.HELD_BY_ANOTHER) {
        for (final String name : claimed)
          runningTruncates.remove(name, current);
        // a run of the leader meanwhile skipped what this call held: queued again, as the end of a claim does
        if (!claimed.isEmpty())
          notifyDefinitionsLeft(claimed);
        throw new ConcurrentModificationException(
            "The index '" + indexName + "' is created again from its definition by a TRUNCATE TYPE, a REBUILD INDEX or the rebuild of "
                + "the indexes a truncate left running in another thread: try again once it ends");
      }
      if (claim == Claim.TAKEN)
        claimed.add(indexName);
    }
    return () -> {
      for (final String indexName : claimed)
        runningTruncates.remove(indexName, current);
      if (!claimed.isEmpty())
        notifyDefinitionsLeft(claimed);
    };
  }

  /** What {@link #claim} did with a name. */
  private enum Claim {TAKEN, HELD_ALREADY, HELD_BY_ANOTHER}

  /**
   * Holds {@code indexName} for {@code current} in {@link #runningTruncates}, unless another live thread holds it. A thread that ended
   * without releasing its hold does not keep it.
   */
  private Claim claim(final String indexName, final Thread current) {
    final boolean[] taken = new boolean[1];
    final Thread holder = runningTruncates.compute(indexName, (name, running) -> {
      if (running != null && running != current && running.isAlive())
        return running;
      taken[0] = running != current;
      return current;
    });
    if (holder != current)
      return Claim.HELD_BY_ANOTHER;
    return taken[0] ? Claim.TAKEN : Claim.HELD_ALREADY;
  }

  /** The end of a truncate's claim on {@code indexNames}: tells the database when some of them still wait for their index. */
  private void notifyDefinitionsLeft(final List<String> indexNames) {
    try {
      final PendingIndexRebuilds pending = readPendingIndexRebuilds();
      for (final String indexName : indexNames) {
        final PendingIndexRebuild definition = pending.get(indexName);
        if (definition != null && definition.failure() == null) {
          database.getWrappedDatabaseInstance().pendingIndexRebuildsLeftByATruncate();
          return;
        }
      }
    } catch (final RuntimeException e) {
      // the claim ends whatever happens here: the next leader or open creates them
      LogManager.instance().log(this, Level.WARNING, "Cannot schedule the creation of the indexes %s a truncate left dropped: %s", e,
          indexNames, e.getMessage());
    }
  }

  /** The claim {@link #truncateRunning} answers: closing it ends the claim, and throws nothing. */
  public interface TruncateClaim extends AutoCloseable {
    @Override
    void close();
  }

  /**
   * {@code REBUILD INDEX <name>} of an index a truncate dropped and did not create again (issue #14339): the definition is tried again,
   * a failed one included, and what fails is thrown, the definition marked failed again. Answers false when no definition has the name.
   */
  public boolean rebuildPendingIndex(final String indexName) {
    return rebuildPendingIndex(indexName, PendingIndexRebuild.DEFAULT_BUILD_SETTINGS);
  }

  /** As {@link #rebuildPendingIndex(String)}, the build set up by {@code buildSettings}. */
  public boolean rebuildPendingIndex(final String indexName, final Consumer<TypeIndexBuilder> buildSettings) {
    final PendingIndexRebuild definition = getPendingIndexRebuild(indexName);
    if (definition == null)
      return false;

    database.checkPermissionsOnDatabase(SecurityDatabaseUser.DATABASE_ACCESS.UPDATE_SCHEMA);
    // CLAIMED FOR THE BUILD, AS A TRUNCATE CLAIMS IT: A DROP INDEX MEANWHILE WOULD DISCARD THE DEFINITION AND THE BUILD PUBLISH THE INDEX
    // ANYWAY, AND A CREATE INDEX OF ANOTHER THREAD WOULD CONSUME IT. BOTH ARE REFUSED WHILE THE CLAIM IS HELD, AND A TRUNCATE HOLDING IT
    // REFUSES THIS STATEMENT (issue #14339). TAKEN OUTSIDE ANY LOCK
    try (final TruncateClaim claim = truncateRunning(List.of(indexName))) {
      return rebuildClaimedPendingIndex(indexName, definition, buildSettings);
    }
  }

  private boolean rebuildClaimedPendingIndex(final String indexName, final PendingIndexRebuild definition,
      final Consumer<TypeIndexBuilder> buildSettings) {
    if (definition.failure() != null)
      recordChange(() -> changePendingIndexRebuilds(pending -> {
        final PendingIndexRebuild latest = pending.get(indexName);
        if (latest == null || latest.failure() == null)
          return false;
        pending.add(latest.withoutFailure());
        return true;
      }));

    final RuntimeException failure = rebuildPendingIndexes(candidate -> candidate.name().equals(indexName), buildSettings);
    if (failure != null)
      throw failure;
    if (lookupIndex(indexName) == null && replacingIndex(definition) == null) {
      if (getPendingIndexRebuild(indexName) != null)
        throw new SchemaException("The index '" + indexName + "' was not created: the TRUNCATE TYPE running on type '"
            + definition.typeName() + "', or the creation of the index already running, creates it when it ends");
      // the definition is gone and no index took its place: discarded, its type not the one it was taken from
      throw new SchemaException("The index '" + indexName + "' was not created and its definition is discarded: the type '"
          + definition.typeName() + "' is not the one it was taken from (it was dropped and a type of the same name created since). "
          + "Create the index again with CREATE INDEX if the new type needs it");
    }
    return true;
  }

  /**
   * {@code DROP INDEX *} (issue #14339): drops {@code indexNames} and discards every definition of an index a truncate dropped and did
   * not create again, in one schema frame and so in one save. Answers the names of the definitions discarded.
   */
  public List<String> dropIndexesForgettingPendingRebuilds(final Collection<String> indexNames) {
    database.checkPermissionsOnDatabase(SecurityDatabaseUser.DATABASE_ACCESS.UPDATE_SCHEMA);
    final List<String> forgotten = new ArrayList<>();
    // the indexes of which only the definition is left, their first page being lost, go too (issue #16253): they are no index of the
    // schema, so the caller cannot have listed them
    for (final UnavailableIndex unavailable : getUnavailableIndexes())
      if (servedPartOf(unavailable) == null && !indexNames.contains(unavailable.name()))
        forgotten.add(unavailable.name());
    final Collection<String> toDrop;
    if (forgotten.isEmpty())
      toDrop = indexNames;
    else {
      toDrop = new ArrayList<>(indexNames);
      toDrop.addAll(forgotten);
    }
    if (readPendingIndexRebuilds().names().isEmpty()) {
      dropIndexes(toDrop);
      return forgotten;
    }

    recordFileChanges(() -> {
      // before anything is dropped: the definitions a running truncate holds are not this statement's to discard
      for (final String name : readPendingIndexRebuilds().names())
        checkNotHeldByARunningTruncate(name);
      dropIndexes(toDrop);
      // the entries this version cannot read included
      changePendingIndexRebuilds(pending -> {
        for (final String name : pending.names())
          if (pending.remove(name))
            forgotten.add(name);
        return !forgotten.isEmpty();
      });
      return null;
    });
    return forgotten;
  }

  /**
   * Creates again, before the open returns, the indexes a truncate dropped and that a process death kept it from creating (issue
   * #14339), so no write can slip in without their UNIQUE check. Over the records that are still there: the truncate is not resumed.
   * <p>
   * Nothing on a READ_ONLY open, which cannot write, nor on a node of a cluster, where the leader creates them through the replicated
   * schema. A definition marked as failed is only logged. Never fails the open: a failure is marked on its definition and logged, and
   * the type is served without that index. Called outside any schema frame, as the build waits for the asynchronous writers.
   */
  public void rebuildPendingIndexesAfterOpen() {
    if (database.getMode() != ComponentFile.MODE.READ_WRITE || isReplicatedNode())
      return;
    restorePendingIndexes(definition -> true, "the database opens without them");
  }

  /**
   * The leader of a cluster creating again the indexes a truncate dropped and that a process death, or a leader that stepped down,
   * kept it from creating (issue #14339): what {@link #rebuildPendingIndexesAfterOpen} does on a database of its own, through the
   * replicated schema. {@code which} is asked again right before each index is built, so a caller that stopped leading meanwhile
   * builds no more. The definitions a truncate running on this node claimed are left to it. Never throws: a failure is marked on its
   * definition, or left for the next leader when a retry can cure it, and logged.
   */
  public void rebuildPendingIndexesAsLeader(final Predicate<PendingIndexRebuild> which) {
    restorePendingIndexes(which, "the type is served without them until the next leader or REBUILD INDEX creates them");
  }

  private void restorePendingIndexes(final Predicate<PendingIndexRebuild> which, final String whenFailed) {
    try {
      final List<PendingIndexRebuild> pending = getPendingIndexRebuilds();
      if (pending.isEmpty())
        return;

      final Thread current = Thread.currentThread();
      final List<String> toCreate = new ArrayList<>();
      for (final PendingIndexRebuild definition : pending)
        if (definition.failure() != null)
          // SEVERE the first time this process sees the failure, FINE at the next elections and opens, which would repeat it each time
          LogManager.instance().log(this, FAILED_DEFINITIONS_REPORTED.add(
                  database.getDatabasePath() + '\u0000' + definition.name() + '\u0000' + definition.failure()) ? Level.SEVERE : Level.FINE,
              "The index '%s' of type '%s' was not created again after a truncate and is not tried again: %s. The type is served "
                  + "without it. Run REBUILD INDEX `%s` to try again once the cause is removed, DROP INDEX `%s` to discard it, or "
                  + "CREATE INDEX of the same kind on the same properties to replace it", null, definition.name(),
              definition.typeName(), definition.failure(), definition.name(), definition.name());
        else {
          final Thread truncating = runningTruncates.get(definition.name());
          if ((truncating == null || truncating == current) && which.test(definition))
            toCreate.add(definition.name());
        }
      if (toCreate.isEmpty())
        return;

      LogManager.instance().log(this, Level.WARNING,
          "Creating again the indexes %s of database '%s': a truncate dropped them and did not end. The records it did not delete "
              + "are kept", null, toCreate, database.getName());
      rebuildPendingIndexes(which);
    } catch (final RuntimeException e) {
      LogManager.instance().log(this, Level.SEVERE, "Error on creating again the indexes a truncate dropped in database '%s': %s", e,
          database.getName(), whenFailed);
    }
  }

  /**
   * Removes the definitions the index just created replaces (issue #14339): called by the frame that creates it, so the removal is
   * published by the same save as the index.
   */
  void pendingIndexCreated(final TypeIndex index) {
    synchronized (this) {
      if (!extensions.containsKey(PENDING_INDEX_REBUILD))
        return;
    }
    // replaced: a definition of the same type and properties whose family the type now answers with this index
    changePendingIndexRebuilds(pending -> pending.removeReplacedBy(definition -> {
      if (!definition.typeName().equals(index.getTypeName()) || !definition.propertyNames().equals(index.getPropertyNames()))
        return false;
      final LocalDocumentType type = getTypeOrNull(definition.typeName());
      return type != null && type.getIndexByProperties(definition.propertyNames(), definition.indexType()) == index;
    }));
  }

  /**
   * Whether the index {@code definition} describes is accounted for (issue #14339): the definition is still held, or the index is there,
   * under its name or replaced by one of its family on its properties, or its type is gone. False when the definition was discarded and
   * nothing took its place, which a truncate that held it reports.
   */
  public boolean isPendingIndexRebuildAccountedFor(final PendingIndexRebuild definition) {
    return getPendingIndexRebuild(definition.name()) != null || lookupIndex(definition.name()) != null || !existsType(definition.typeName())
        || replacingIndex(definition) != null;
  }

  /** The index of the family of {@code definition} its type holds on its properties, the one a create would be refused for, or null. */
  private TypeIndex replacingIndex(final PendingIndexRebuild definition) {
    final LocalDocumentType type = getTypeOrNull(definition.typeName());
    return type != null ? type.getIndexByProperties(definition.propertyNames(), definition.indexType()) : null;
  }

  private boolean isRetryableRebuildFailure(final Throwable failure) {
    // A build interrupted (the shutdown of the node that runs it) fails with whatever the interrupt broke: never a FAILED mark, which
    // would wait for an operator's REBUILD INDEX
    if (!database.isOpen() || Thread.currentThread().isInterrupted())
      return true;
    // The causes and the SUPPRESSED exceptions: a block that committed part of its work reports the refusal it failed with as a
    // suppressed one of its TransactionException (TransactionContext.notReplayable), which is how the build on a leader that is
    // stopping fails. Bounded by identity: a graph that comes back to an exception already met ends there
    final Set<Throwable> seen = Collections.newSetFromMap(new IdentityHashMap<>());
    final ArrayDeque<Throwable> toVisit = new ArrayDeque<>();
    toVisit.add(failure);
    while (!toVisit.isEmpty()) {
      final Throwable current = toVisit.poll();
      if (!seen.add(current))
        continue;
      if (current instanceof NeedRetryException || current instanceof DatabaseIsReadOnlyException
          || current instanceof InterruptedException || current instanceof ClosedByInterruptException)
        return true;
      if (current.getCause() != null)
        toVisit.add(current.getCause());
      for (final Throwable suppressed : current.getSuppressed())
        toVisit.add(suppressed);
    }
    return false;
  }

  private void markPendingIndexRebuildFailed(final PendingIndexRebuild definition, final RuntimeException failure) {
    final String reason = failure.getMessage() != null ? failure.getMessage() : failure.getClass().getName();
    LogManager.instance().log(this, Level.SEVERE,
        "The index '%s' of type '%s' cannot be created again after a truncate, the type is served without it: %s. It is not tried "
            + "again by itself. Run REBUILD INDEX `%s` to try again once the cause is removed, DROP INDEX `%s` to discard it, or CREATE "
            + "INDEX of the same kind on the same properties to replace it", failure, definition.name(), definition.typeName(), reason,
        definition.name(), definition.name());
    try {
      recordChange(() -> changePendingIndexRebuilds(pending -> pending.markFailed(definition.name(), reason)));
    } catch (final RuntimeException e) {
      LogManager.instance().log(this, Level.WARNING, "Cannot mark the definition of the index '%s' as failed: %s", e,
          definition.name(), e.getMessage());
    }
  }

  /** The definitions held now, a working copy. What this version cannot read in them is logged once per load of the schema. */
  private synchronized PendingIndexRebuilds readPendingIndexRebuilds() {
    final PendingIndexRebuilds pending = PendingIndexRebuilds.fromExtension(extensions.get(PENDING_INDEX_REBUILD));
    if (pending.notReadReason() != null) {
      if (reportedPendingIndexRebuildProblems.add(""))
        LogManager.instance().log(this, Level.WARNING,
            "The definitions of the indexes a truncate dropped in database '%s' are %s, which this version does not read: they are kept "
                + "as they are and not created again", null, database.getName(), pending.notReadReason());
    } else
      for (final Map.Entry<String, String> unreadable : pending.unreadable().entrySet())
        if (reportedPendingIndexRebuildProblems.add(unreadable.getKey()))
          LogManager.instance().log(this, Level.WARNING,
              "The definition of the index '%s' that a truncate dropped in database '%s' cannot be read, it is kept as it is and not "
                  + "created again: %s. DROP INDEX `%s` discards it", null, unreadable.getKey(), database.getName(),
              unreadable.getValue(), unreadable.getKey());
    return pending;
  }

  /**
   * Applies {@code change} to the definitions held and stores them when it answers true. Called inside the schema frame that publishes
   * the change, so under the database write lock, and takes this monitor after it: the order every save takes.
   */
  private synchronized void changePendingIndexRebuilds(final Predicate<PendingIndexRebuilds> change) {
    final PendingIndexRebuilds pending = readPendingIndexRebuilds();
    if (change.test(pending))
      storePendingIndexRebuilds(pending);
  }

  /** Replaces the extension by {@code pending}, or removes it when it is empty. A new object, so a copy read before stays as it was. */
  private synchronized void storePendingIndexRebuilds(final PendingIndexRebuilds pending) {
    replaceExtension(PENDING_INDEX_REBUILD, pending.toExtension());
  }

  @Override
  public Component getFileById(final int id) {
    final Component p = lookupFile(id);
    if (p == null) {
      checkOpenOnMiss();
      throw new SchemaException("File with id '" + id + "' was not found");
    }
    return p;
  }

  @Override
  public Component getFileByIdIfExists(final int id) {
    return lookupFile(id);
  }

  public Component getFileByName(final String name) {
    if (name == null)
      return null;

    // The staged overlay wins, so it is scanned first - a replacement carries the name of the component whose slot
    // it takes, and the loading thread must resolve its own (issue #7962). Scanned rather than merged into a
    // snapshot: this runs on ordinary lookups, and off a load it must not allocate a copy of the whole array.
    if (isStagingPublication()) {
      for (final Component f : stagedFiles.values())
        if (f != null && name.equals(f.getName()))
          return f;
      if (rebuildingEverything)
        return null;
    }

    return files.findByName(name);
  }

  /**
   * The component in file-id slot {@code id} AS THIS THREAD SEES IT: the twin of {@link #lookupIndex} on the
   * file-id side (issue #7962).
   * <p>
   * A load in flight resolves what it has staged - the sibling lookups in {@code readConfiguration()} and in the
   * load hooks depend on that - while every other thread sees only the slot's published occupant, so no caller can
   * obtain a component whose {@code onAfterSchemaLoad()} has not run.
   */
  private Component lookupFile(final int id) {
    if (id < 0)
      return null;

    if (isStagingPublication()) {
      final Component staged = stagedFiles.get(id);
      if (staged != null || rebuildingEverything)
        return staged;
    }

    // lock-free (issue #8634): this is the per-record bucket resolution of every query thread
    return files.get(id);
  }

  /**
   * Every component this thread can see, published plus this thread's staged ones, as a snapshot indexed by file
   * id. The file-id counterpart of {@link #bucketsDuringLoad()}; the load's own passes - the hooks, the bloom
   * filter attach, the orphan sweep - iterate this rather than {@code files}, which during a full load still
   * carries the generation being replaced (issue #7963).
   */
  private List<Component> filesDuringLoad() {
    final List<Component> snapshot;
    if (isRebuildingEverything())
      snapshot = new ArrayList<>();
    else
      snapshot = files.toList();

    if (isStagingPublication() && !stagedFiles.isEmpty())
      for (final Map.Entry<Integer, Component> entry : stagedFiles.entrySet()) {
        final int fileId = entry.getKey();
        while (snapshot.size() < fileId + 1)
          snapshot.add(null);
        snapshot.set(fileId, entry.getValue());
      }

    return snapshot;
  }

  public void removeFile(final int fileId) {
    // A component a load staged and then removes (the orphan sweep) must not be published by the barrier.
    if (isStagingFileIds())
      stagedFiles.remove(fileId);

    // The full rebuild leaves the published slot to the barrier, which empties every slot it did not stage.
    if (!isRebuildingEverything())
      synchronized (files) {
        if (fileId >= files.size())
          return;

        files.set(fileId, null);
      }

    final Integer replacementFileId = migratedFileIds.get(fileId);
    for (final Map.Entry<Integer, Integer> migration : migratedFileIds.entrySet())
      if (migration.getValue() == fileId) {
        if (replacementFileId != null)
          migratedFileIds.replace(migration.getKey(), fileId, replacementFileId);
        else
          migratedFileIds.remove(migration.getKey(), fileId);
      }

    database.getTransaction().removeFile(fileId);
  }

  @Override
  public Collection<? extends Bucket> getBuckets() {
    return Collections.unmodifiableCollection(bucketsDuringLoad());
  }

  public boolean existsBucket(final String bucketName) {
    // Null-guarded because bucketMap is a ConcurrentHashMap, which rejects a null key with an NPE where the previous
    // HashMap simply answered "absent". Callers pass a name straight from SQL, so keep the old answer.
    return lookupBucket(bucketName) != null;
  }

  /**
   * {@inheritDoc}
   *
   * @throws SchemaException if no bucket is registered under that name. Callers that want to handle the missing case
   *                         must use {@link #getBucketByNameIfExists(String)}; a {@code null} check after this call is
   *                         unreachable.
   */
  @Override
  public Bucket getBucketByName(final String name) {
    // Same null guard as existsBucket, for the same reason.
    final Bucket p = lookupBucket(name);
    if (p == null) {
      checkOpenOnMiss();
      throw new SchemaException("Bucket with name '" + name + "' was not found");
    }
    return p;
  }

  @Override
  public Bucket getBucketByNameIfExists(final String name) {
    // Same null guard as existsBucket, for the same reason.
    return lookupBucket(name);
  }

  /**
   * {@inheritDoc}
   *
   * @throws SchemaException if the id is out of range or the component it maps to is not a bucket. Callers that want to
   *                         handle the missing case must use {@link #getBucketByIdIfExists(int)}; a {@code null} check
   *                         after this call is unreachable.
   */
  @Override
  public LocalBucket getBucketById(final int id) {
    return getBucketById(id, true);
  }

  @Override
  public LocalBucket getBucketByIdIfExists(final int id) {
    return getBucketById(id, false);
  }

  public LocalBucket getBucketById(final int id, final boolean throwExceptionIfNotFound) {
    // Through lookupFile, like every other file-id accessor: a load in flight resolves what it has staged, and
    // readConfiguration() is itself such a caller - it saves the schema, and serialising an index asks for the
    // bucket its file id names (issue #7962).
    if (lookupFile(id) instanceof LocalBucket bucket)
      return bucket;

    if (throwExceptionIfNotFound) {
      checkOpenOnMiss();
      throw new SchemaException("Bucket with id '" + id + "' was not found");
    }
    return null;
  }

  @Override
  public LocalBucket createBucket(final String bucketName) {
    return createBucket(bucketName, database.getConfiguration().getValueAsInteger(GlobalConfiguration.BUCKET_DEFAULT_PAGE_SIZE));
  }

  public LocalBucket createBucket(final String bucketName, final int pageSize) {
    return createBucket(bucketName, pageSize, databasePath, LocalBucket.CURRENT_VERSION);
  }

  /**
   * Refuses a page a bucket of the file format {@code version} could not write a record into ({@link LocalBucket#minimumPageSize}),
   * or one above {@link LocalBucket#MAXIMUM_PAGE_SIZE}, naming the setting the size comes from when the caller did not choose one
   * (issue #10876). Asked before anything is created, so the refusal comes where the size was given, and not at the first insert
   * into a bucket.
   */
  public static void checkBucketPageSize(final String bucketName, final int pageSize, final int version) {
    final int minimum = LocalBucket.minimumPageSize(version);
    if (pageSize < minimum)
      throw invalidBucketPageSize(bucketName, pageSize, version,
          "the minimum is " + minimum + " bytes, the room a page needs for its header, its slot table and 4KB of record area");
    if (pageSize > LocalBucket.MAXIMUM_PAGE_SIZE)
      throw invalidBucketPageSize(bucketName, pageSize, version, "the maximum is " + LocalBucket.MAXIMUM_PAGE_SIZE + " bytes");
  }

  private static SchemaException invalidBucketPageSize(final String bucketName, final int pageSize, final int version,
      final String limit) {
    return new SchemaException("Cannot create bucket '" + bucketName + "' with a page size of " + pageSize + " bytes: " + limit
        + ". Without an explicit page size it comes from the database setting '" + (version >= LocalBucket.EXTERNAL_BUCKET_VERSION ?
        GlobalConfiguration.EXTERNAL_PROPERTY_BUCKET_DEFAULT_PAGE_SIZE.getKey() :
        GlobalConfiguration.BUCKET_DEFAULT_PAGE_SIZE.getKey()) + "'");
  }

  /**
   * {@link #checkBucketPageSize} for the paired EXTERNAL-property bucket of {@code primaryBucketName}, when it would have to be
   * created: a caller about to attach a primary bucket to a type with EXTERNAL properties asks it first, so a refused pairing
   * cannot leave the primary bucket attached without its pair (issue #10876).
   */
  public void checkPairedExternalBucketPageSize(final String primaryBucketName) {
    final String externalName = InternalBucketNaming.externalPropertyBucketName(primaryBucketName);
    if (lookupBucket(externalName) == null)
      checkBucketPageSize(externalName,
          database.getConfiguration().getValueAsInteger(GlobalConfiguration.EXTERNAL_PROPERTY_BUCKET_DEFAULT_PAGE_SIZE),
          LocalBucket.EXTERNAL_BUCKET_VERSION);
  }

  /** Creates the bucket file under {@code parentDirectory} instead of the database directory; null/empty falls back. */
  public LocalBucket createBucket(final String bucketName, final int pageSize, final String parentDirectory) {
    return createBucket(bucketName, pageSize, parentDirectory, LocalBucket.CURRENT_VERSION);
  }

  /**
   * Full overload: creates a bucket with an explicit file-format version. Paired external-property buckets pass
   * {@link LocalBucket#EXTERNAL_BUCKET_VERSION} so they get the smaller (256-slot) page-slot table appropriate for
   * heavy payloads; everything else uses {@link LocalBucket#CURRENT_VERSION}.
   */
  public LocalBucket createBucket(final String bucketName, final int pageSize, final String parentDirectory, final int version) {
    database.checkPermissionsOnDatabase(SecurityDatabaseUser.DATABASE_ACCESS.UPDATE_SCHEMA);

    checkValidBucketName(bucketName);
    checkBucketPageSize(bucketName, pageSize, version);

    if (lookupBucket(bucketName) != null)
      throw new AlreadyExistsException(AlreadyExistsException.Kind.BUCKET,
          "Cannot create bucket '" + bucketName + "' because already exists");

    // Discoverability warning for the EXTERNAL property naming convention. The engine creates paired buckets
    // as '<primary>_ext' with file-format version EXTERNAL_BUCKET_VERSION, so version == CURRENT_VERSION (0)
    // here means a user-driven CREATE BUCKET. A user bucket named '*_ext' will collide if a primary bucket
    // with the matching prefix later gains an EXTERNAL property; ensureExternalBucketFor() rejects with a
    // SchemaException at that point. Surfacing the constraint at create time is much cheaper than debugging
    // the later failure.
    if (version == LocalBucket.CURRENT_VERSION && InternalBucketNaming.looksLikeAnExternalPropertyBucketName(bucketName))
      LogManager.instance().log(this, Level.WARNING,
          """
          Bucket name '%s' ends with '_ext'. The engine reserves the '<primaryName>_ext' suffix for paired\
           EXTERNAL-property buckets. If a primary bucket whose name + '_ext' equals this name later\
           gains an EXTERNAL property, that property change will fail with a SchemaException. Consider\
           renaming this bucket to avoid the collision.""",
          null, bucketName);

    final String dir = parentDirectory == null || parentDirectory.isEmpty() ? databasePath : parentDirectory;

    return recordFileChanges(() -> {
      // Again under the write lock, which the check above does not hold (issue #12715): a type rename claims the names it moves
      // its buckets to under this lock, and so does a concurrent creation of the same name, so the one that comes second is
      // refused here instead of registering a second bucket under a name the first one holds
      if (lookupBucket(bucketName) != null)
        throw new AlreadyExistsException(AlreadyExistsException.Kind.BUCKET,
            "Cannot create bucket '" + bucketName + "' because already exists");

      publishDropsInTheWayOf(bucketName);
      publishRenamesThatLeft(bucketName);

      try {
        final File parent = new File(dir);
        if (!parent.exists() && !parent.mkdirs())
          throw new SchemaException("Cannot create directory '" + dir + "' for bucket '" + bucketName + "'");
        final LocalBucket bucket = new LocalBucket(database, bucketName, dir + File.separator + bucketName,
            ComponentFile.MODE.READ_WRITE, pageSize, version);
        registerFile((Component) bucket);
        publishBucketDuringLoad(bucketName, bucket);

        if (bucketName.contains(InternalBucketNaming.Convention.SUPER_NODE_STRIPE.suffix()))
          // A super-node stripe pool is among the involved buckets of the vertex type it is named after, found by its name
          // alone: the bucket maps are rebuilt from the types when this frame ends (issue #10247)
          bucketMembershipChanged();

        return bucket;

      } catch (final IOException e) {
        throw new SchemaException("Cannot create bucket '" + bucketName + "' (error=" + e + ")", e);
      }
    });
  }

  /**
   * The rules every type name follows, whether the type is created or an existing one is renamed: not empty, and no ',' (it separates
   * the names of a list of types in SQL).
   */
  public static void checkValidTypeName(final String typeName) {
    if (typeName == null || typeName.isEmpty())
      throw new IllegalArgumentException("Missing type");
    if (typeName.indexOf(',') > -1)
      throw new IllegalArgumentException("Type name '" + typeName + "' contains non valid characters");
  }

  /**
   * A bucket name becomes the last path segment of its component file, so it must address a file inside the
   * database directory and nothing else. A type name reaches the same place already percent-encoded by
   * {@link FileUtils#encode} (which escapes both separators), so a bucket created directly is the only unencoded
   * route in.
   * <p>
   * Dots inside the name are deliberately allowed: the component-file name is parsed right-to-left, peeling the
   * fixed {@code .fileId.pageSize.vVersion.ext} tail, so a dot in the name survives the round trip. Only a name
   * that is exactly "." or ".." references a directory.
   * <p>
   * The remaining checks reject the rest of the NTFS/Windows-illegal character set and the reserved device stems
   * ({@code CON}, {@code PRN}, {@code AUX}, {@code NUL}, {@code COM1}-{@code COM9}, {@code LPT1}-{@code LPT9}).
   * Nothing here is a directory-escape concern, since a bucket name is never used as anything but the last path
   * segment: it is error quality on Windows, turning a raw {@code IOException} out of {@code Files.move}/file
   * creation into a {@code SchemaException} that names the offending character or stem at validation time.
   */
  public static void checkValidBucketName(final String bucketName) {
    if (bucketName == null || bucketName.isEmpty())
      throw new SchemaException("Invalid bucket name '" + bucketName + "'");

    if (bucketName.indexOf('/') > -1 || bucketName.indexOf('\\') > -1 || ".".equals(bucketName) || "..".equals(bucketName))
      throw new SchemaException("Invalid bucket name '" + bucketName + "': it cannot reference a path");

    // '*' is left untouched by URLEncoder and is not a legal file name character on Windows.
    if (bucketName.indexOf('*') > -1)
      throw new SchemaException("Invalid bucket name '" + bucketName + "': it cannot contain '*'");

    for (int i = 0; i < bucketName.length(); ++i) {
      final char c = bucketName.charAt(i);
      if (c < 0x20 || WINDOWS_ILLEGAL_CHARS.indexOf(c) > -1) {
        // A control character is not printable, so render it as \\uXXXX to keep the exception message and any
        // log it lands in readable.
        final String printableChar = c < 0x20 ? String.format("\\u%04x", (int) c) : String.valueOf(c);
        throw new SchemaException(
            "Invalid bucket name '" + bucketName + "': it cannot contain the character '" + printableChar + "' (illegal on Windows)");
      }
    }

    final int firstDot = bucketName.indexOf('.');
    final String stem = firstDot > -1 ? bucketName.substring(0, firstDot) : bucketName;
    if (WINDOWS_RESERVED_NAMES.contains(stem.toUpperCase(Locale.ROOT)))
      throw new SchemaException("Invalid bucket name '" + bucketName + "': '" + stem + "' is a reserved device name on Windows");
  }

  /**
   * Re-bases a component name built as {@code <encodedTypeName><suffix>} onto a new type name, keeping the suffix
   * verbatim. The suffix carries the bucket index, the {@code _out_edges}/{@code _in_edges} marker and the index
   * timestamp, so it must not be re-derived by searching for a delimiter: both '_' and '.' are legal inside a type
   * name and any such search picks the wrong one.
   * <p>
   * Returns {@code null} when the component name is not derived from the old type name, which is the case for a
   * bucket created on its own and attached with {@link DocumentType#addBucket} (and for anything named after such a
   * bucket). A name that was never built from the type name must not follow it when the type is renamed, so the
   * caller leaves that component untouched.
   * <p>
   * The suffix needs no further validation: it came from a name that was validated by {@link #checkValidBucketName} when
   * its bucket was created. The new type name does: {@link FileUtils#encode} leaves characters no bucket name may carry
   * ('*' among them), so a rename judges the result with {@link #checkValidBucketName} before it moves a file (issue #14465).
   */
  public static String rebaseComponentName(final String componentName, final String oldTypeName, final String newTypeName,
      final String encoding) {
    final String oldPrefix = FileUtils.encode(oldTypeName, encoding);

    // Every derived name is '<encodedTypeName>_<something>': '_<index>' for a bucket, plus '_out_edges'/'_in_edges'
    // or '_<timestamp>' for what hangs off it. Requiring the '_' is what separates a derived name from an attached
    // bucket that merely happens to start with the type name, e.g. "OrderArchive" on type "Order": a bare prefix
    // match would rebase that one too, which is the same infer-the-boundary-from-content mistake this method exists
    // to remove.
    if (componentName.length() <= oldPrefix.length() || !componentName.startsWith(oldPrefix)
        || componentName.charAt(oldPrefix.length()) != '_')
      return null;

    return FileUtils.encode(newTypeName, encoding) + componentName.substring(oldPrefix.length());
  }

  public String getEncoding() {
    return encoding;
  }

  @Override
  public void setEncoding(final String encoding) {
    this.encoding = encoding;
  }

  /**
   * Creates {@code newTypeName} as a copy of {@code typeName}: its properties, its records, and the definitions of the
   * indexes it declares itself.
   * <p>
   * <b>Not atomic, by construction.</b> The records commit first - in batches of {@code transactionBatchSize}, so a
   * large type does not hold one transaction open - and only then are the indexes built, each in its own transaction.
   * The index build has to run outside the record-copy transaction to see the records at all (see the comment at that
   * call site), which is what puts a commit boundary in the middle of the operation. The safety net for a failure on
   * either side of it is the {@code catch} below: it drops {@code newTypeName}, and with it the buckets and records
   * already committed, so a failed copy leaves the schema as it found it rather than a half-built type. The SOURCE type
   * is only ever read, so it is unaffected either way.
   * <p>
   * What the safety net cannot cover is a hard CRASH inside that same window - after the records commit, before or
   * during the index build - because nothing runs to drop the copy. What survives is a populated type whose indexes are
   * empty or partial, which reads as a working type that silently answers nothing to an indexed query, and
   * {@code CHECK DATABASE} does not report it: index checking here is STRUCTURAL ({@code IndexInternal.checkIntegrity}
   * walks the key order of the index's own pages), so an index that is merely missing entries looks healthy. The repair
   * is {@code REBUILD INDEX <name>} on the copy's indexes, or simply dropping the copy and running {@code copyType()}
   * again; both are cheap next to making the operation atomic, which would mean holding every copied record in one
   * transaction (issue #5742).
   * <p>
   * Under HA every record batch commits through the replicated database, so each one is a replication round trip:
   * a larger {@code transactionBatchSize} makes fewer of them.
   *
   * @param typeName             type to copy from, left untouched
   * @param newTypeName          type to create, which must not exist yet
   * @param newTypeClass         {@link LocalDocumentType} or {@link LocalVertexType}; edge types are not supported
   * @param buckets              number of buckets of the new type
   * @param pageSize             page size of the new type's buckets, not of its indexes - those keep the page size of
   *                             the index they are copied from
   * @param transactionBatchSize records to copy per transaction, or 0 to copy them all in one
   */
  @Override
  public DocumentType copyType(final String typeName, final String newTypeName, final Class<? extends DocumentType> newTypeClass,
      final int buckets, final int pageSize, final int transactionBatchSize) {
    database.checkPermissionsOnDatabase(SecurityDatabaseUser.DATABASE_ACCESS.UPDATE_SCHEMA);

    if (existsType(newTypeName))
      throw new AlreadyExistsException(AlreadyExistsException.Kind.TYPE, "Type '" + newTypeName + "' already exists");

    final DocumentType oldType = getType(typeName);

    DocumentType newType = null;
    try {
      // CREATE THE NEW TYPE
      if (newTypeClass == LocalVertexType.class)
        newType = buildVertexType().withName(newTypeName).withTotalBuckets(buckets).withPageSize(pageSize).create();
      else if (newTypeClass == LocalEdgeType.class)
        throw new IllegalArgumentException("Type '" + newTypeClass + "' not supported");
      else if (newTypeClass == LocalDocumentType.class)
        newType = buildDocumentType().withName(newTypeName).withTotalBuckets(buckets).withPageSize(pageSize).create();
      else
        throw new IllegalArgumentException("Type '" + newTypeClass + "' not supported");

      // COPY PROPERTIES
      for (final String propName : oldType.getPropertyNames()) {
        if (MutableDocument.isReservedName(propName))
          // declared by an earlier release under a record metadata name (issue #14467): no record holds a value under it, and the copy is
          // never an edge type, so there is nothing to copy and the declaration would be refused
          continue;
        final Property prop = oldType.getProperty(propName);
        newType.createProperty(propName, prop.getType(), prop.getOfType());
      }

      // COPY ALL THE RECORDS. Through the database's current wrapper, not the schema's own reference to the inner
      // instance (issue #8292): under HA that wrapper is the replicated database, and a batch committed on the inner
      // instance applies its pages on this node only - the type exists everywhere, its records only here.
      final DatabaseInternal db = database.getWrappedDatabaseInstance();
      long copied = 0;
      // The transaction THIS copy owns, and the only one it may roll back (issue #9851): a nested transaction is an independent
      // one, so once a commit has popped it `db.isTransactionActive()` answers for the CALLER's, and the rollback guarded by it
      // discarded the caller's uncommitted work - on the successful path too. Re-taken after every batch commit.
      OwnTransaction copyTransaction = OwnTransaction.begin(db);
      try {
        for (final Iterator<Record> iter = db.iterateType(typeName, false); iter.hasNext(); ) {

          final Document record = (Document) iter.next();

          final MutableDocument newRecord;
          if (newType instanceof LocalVertexType)
            newRecord = db.newVertex(newTypeName);
          else
            newRecord = db.newDocument(newTypeName);

          newRecord.fromMap(record.propertiesAsMap());
          newRecord.save();

          ++copied;

          if (transactionBatchSize > 0 && copied % transactionBatchSize == 0) {
            copyTransaction.commit();
            copyTransaction = OwnTransaction.begin(db);
          }
        }

        copyTransaction.commit();

      } finally {
        // A no-op when the last commit succeeded, when a commit threw (it pops its context either way) and when the begin() after
        // a batch commit threw: the handle then still names the committed context, which is no longer on the thread's stack.
        copyTransaction.rollbackIfMine();
      }

      // COPY INDEXES. Deliberately outside the record-copy transaction: each index build opens its own transaction
      // (TypeIndexBuilder.create wraps every bucket's build in a database.transaction(..., joinCurrent=false, ...)) and
      // has to both see the copied records and commit its own entries. Run from inside an enclosing transaction it did
      // neither, so every index on the copy came out EMPTY - a copy whose indexed queries silently answer nothing.
      for (final Index index : oldType.getAllIndexes(false))
        copyIndexDefinition((IndexInternal) index, newTypeName);

    } catch (final Exception e) {
      // "copying", not "renaming": nothing here renames anything, and the source type is still there afterwards. The
      // old wording is why issue #5723 was filed against a renameType() that does not exist - a rename goes through
      // LocalDocumentType.rename(), which renames buckets in place and never recreates an index.
      LogManager.instance().log(this, Level.SEVERE, "Error on copying type '%s' into '%s'", e, typeName, newTypeName);

      if (newType != null)
        try {
          dropType(newTypeName);
        } catch (final Exception e2) {
          LogManager.instance()
              .log(this, Level.WARNING, "Error on dropping temporary type '%s' created during copyType() operation from type '%s'",
                  e2, newTypeName, typeName);
        }

      throw e;
    }

    return newType;
  }

  /**
   * Recreates one index of the source type on the copy, carrying the WHOLE definition over rather than only the index
   * type, the uniqueness flag and the property list.
   * <p>
   * Everything else used to be silently replaced by a default (issue #5723): the page size deliberately tuned at
   * creation, the null strategy, the collations that make an index case-insensitive, and the type-specific
   * configuration - a full-text index's analyzers and BM25 parameters, a geospatial index's resolution, a vector
   * index's dimensions and similarity, without which the copy is not merely differently tuned but unusable.
   * <p>
   * The one attribute deliberately NOT carried over is a user-supplied index name: it is unique across the schema, so
   * reusing it would collide with the index still held by the source type. The copy takes the auto-derived
   * {@code newTypeName[properties]} form instead.
   */
  private void copyIndexDefinition(final IndexInternal index, final String newTypeName) {
    final List<String> propertyNames = index.getPropertyNames();
    final String[] properties = propertyNames.toArray(new String[propertyNames.size()]);

    // withType() may swap the builder for a type-specific subclass (TypeFullTextIndexBuilder, TypeLSMVectorIndexBuilder,
    // ...), so call it first and keep the returned reference instead of chaining off the original.
    final TypeIndexBuilder builder = buildTypeIndex(newTypeName, properties).withType(index.getType());
    builder.withUnique(index.isUnique());
    // getPageSizeForNewFile(), not getPageSize(): the definition goes back through the validating creation path, and a
    // HASH index predating #5713 can hold a page size that path refuses - which must not make copyType() fail.
    builder.withPageSize(index.getPageSizeForNewFile());
    builder.withNullStrategy(index.getNullStrategy());
    // a property the source type indexes without declaring it is not declared on the copy either (issue #16374)
    builder.withDefaultKeyTypesForUndeclaredProperties(index.getKeyTypes());

    final IndexMetadata sourceMetadata = index.getMetadataForNewFile();
    if (sourceMetadata != null) {
      // bucketId -1: the per-bucket builder binds each sub-index during create().
      final IndexMetadata metadata = sourceMetadata.copy(newTypeName, properties, -1);
      metadata.typeIndexName = null;
      builder.withMetadata(metadata);
    }

    builder.create();
  }

  @Override
  public boolean existsIndex(final String indexName) {
    // Null-guarded because indexMap is a ConcurrentHashMap, which rejects a null key with an NPE where the previous
    // HashMap simply answered "absent". Callers pass a name straight from SQL, so keep the old answer.
    return lookupIndex(indexName) != null;
  }

  @Override
  public Index[] getIndexes() {
    // toArray, not an array sized by size() and filled by a walk: the map is concurrent, and an index created between the two
    // (a schema save of another thread runs without the write lock, issue #13696) overflowed it
    return indexesDuringLoad().toArray(new Index[0]);
  }

  @Override
  public void dropIndex(final String indexName) {
    dropIndexes(List.of(indexName));
  }

  /**
   * Drops several indexes as ONE statement: a refusal from any of them leaves every one of them in place (issue #10589).
   * <p>
   * {@code DROP PROPERTY ... FORCE} and {@code TRUNCATE TYPE} drop the indexes of a type one after the other; asked one at a time,
   * the verdict of the second came after the first was already gone. The guards are asked of every index, and the files of all of
   * them are probed and locked once, before the first is dropped.
   */
  public void dropIndexes(final Collection<String> indexNames) {
    if (indexNames.isEmpty())
      // nothing to drop is no schema change: no session, no save of schema.json, no schema entry shipped by HA
      return;

    database.checkPermissionsOnDatabase(SecurityDatabaseUser.DATABASE_ACCESS.UPDATE_SCHEMA);

    // The guard and the drop run in one schema session, under the write lock that orders every other schema change (#9848,
    // the same shape as #7672 on dropProperty). A guard evaluated before the lock could pass against a state that a
    // concurrent ALTER TYPE ... WITH unique = true changes before the drop gets the lock, and the drop would then remove the
    // index that ALTER had just built.
    recordFileChanges(() -> {
      // issue #10589: dropping a TypeIndex deletes one file per bucket sub-index, and the first file that refused left every
      // sub-index before it dropped and saved - the wrapper kept covering a subset of the buckets, and the records of the others
      // were invisible to it. Everything that can refuse is asked before the first change
      final List<Integer> fileIds = new ArrayList<>();
      final List<IndexInternal> subIndexes = new ArrayList<>();
      // What a lost first page left of the indexes to drop (issue #16253): the definitions and the files of the buckets a type index does
      // not serve, those of an index that is served on none, and the file of a manual index
      final List<UnavailableIndex> unavailable = new ArrayList<>();
      final List<ComponentFile> lostManualFiles = new ArrayList<>();
      for (final String indexName : indexNames) {
        checkIndexIsNotBackingAConstraint(indexName);
        final IndexInternal index = lookupIndex(indexName);
        if (index == null || index instanceof TypeIndex) {
          final UnavailableIndex lost = getUnavailableIndex(indexName);
          final ComponentFile manualFile = index == null && lost == null ? lostManualIndexFile(indexName) : null;
          if (lost != null && (index == null || servedPartOf(lost) == index))
            unavailable.add(lost);
          else if (manualFile != null)
            lostManualFiles.add(manualFile);
        }
        if (index != null) {
          fileIds.addAll(index.getFileIds());
          // a type index is dropped through its sub-indexes, which are the ones a compaction holds: getIndexesOnBuckets() lists every one
          if (index instanceof TypeIndex typeIndex)
            subIndexes.addAll(Arrays.asList(typeIndex.getIndexesOnBuckets()));
          else
            subIndexes.add(index);
        }
      }

      executeDroppingFiles(
          indexNames.size() == 1 ? "drop the index '" + indexNames.iterator().next() + "'" : "drop the indexes " + indexNames,
          fileIds, fileIds, subIndexes, () -> {
            for (final String indexName : indexNames)
              dropIndexInternal(indexName);
            forgetUnavailableIndexes(unavailable);
            for (final ComponentFile file : lostManualFiles) {
              dropFileOfLostIndex(file);
              final Map<String, String> manualNames = new HashMap<>(lostManualIndexNames);
              manualNames.remove(file.getComponentName());
              lostManualIndexNames = manualNames;
            }
            return null;
          });
      return null;
    }, () -> -sizeOfIndexes(indexNames));
  }

  /**
   * Refuses to drop the index that materialises an edge type's {@code UNIQUE} declaration.
   * <p>
   * The type flag is the source of truth for the constraint, so dropping its index directly would leave the schema
   * advertising a guarantee that nothing enforces. Withdraw the declaration instead - {@code ALTER TYPE <name> WITH
   * unique = false} - which drops the flag and this index together.
   */
  private void checkIndexIsNotBackingAConstraint(final String indexName) {
    final IndexInternal index = lookupIndex(indexName);
    final UnavailableIndex unavailable = index == null ? getUnavailableIndex(indexName) : null;
    final String typeName = index != null ? index.getTypeName() : unavailable != null ? unavailable.typeName() : null;
    if (typeName == null || !existsType(typeName))
      return;

    if (getType(typeName) instanceof LocalEdgeType edgeType && edgeType.isUnique()
        && indexName.equals(LocalEdgeType.uniqueIndexName(edgeType.getName())))
      throw new SchemaException("Cannot drop index '" + indexName + "' because it enforces the UNIQUE declaration of "
          + "edge type '" + edgeType.getName() + "'. Use ALTER TYPE " + edgeType.getName()
          + " WITH unique = false to withdraw the constraint and drop this index");
  }

  private void dropIndexInternal(final String indexName) {
    recordFileChanges(() -> {
      boolean setMultipleUpdate = !multipleUpdate;
      if (!multipleUpdate)
        multipleUpdate = true;

      try {
        final IndexInternal index = lookupIndex(indexName);
        if (index == null)
          return null;

        final LocalDocumentType affectedType =
            index.getTypeName() != null && existsType(index.getTypeName()) ? getType(index.getTypeName()) : null;

        if (affectedType != null) {
          final BucketSelectionStrategy strategy = affectedType.getBucketSelectionStrategy();
          if (strategy instanceof PartitionedBucketSelectionStrategy selectionStrategy) {
            if (List.of(selectionStrategy.getProperties()).equals(index.getPropertyNames()))
              // CURRENT INDEX WAS USED FOR PARTITION, SETTING DEFAULT STRATEGY
              affectedType.setBucketSelectionStrategy(new RoundRobinBucketSelectionStrategy());
          }
        }

        try {
          database.executeLockingFiles(index.getFileIds(), () -> {
            final TypeIndex parentTypeIndex = index.getTypeIndex();
            if (parentTypeIndex != null)
              parentTypeIndex.removeIndexOnBucket(index);

            index.drop();
            // Staging-aware: createBucketIndex()'s failure rollback reaches this method for an index it registered
            // through publishIndexDuringLoad(), and readConfiguration() can reach createBucketIndex() by way of
            // LocalDocumentType.addBucketInternal(). A plain indexMap.remove() would be a no-op against a staged
            // entry and commitStagedPublication() would then publish the dropped index as live.
            removeIndexDuringLoad(indexName);
            database.getTransactionManager().indexUnregistered(indexName);

            if (index.getTypeName() != null) {
              final LocalDocumentType type = getType(index.getTypeName());
              if (index instanceof TypeIndex typeIndex)
                type.removeTypeIndexInternal(typeIndex);
              else {
                type.removeBucketIndexInternal(index);
                // A TypeIndex with no remaining bucket children must not stay in indexesByProperties:
                // schema serialization (toJSON) calls TypeIndex.getPropertyNames(), which fails on an
                // empty wrapper.
                //
                // The walk UP from `type`, the subtype that owned the bucket component, finds whichever type declares
                // the wrapper only while the link between them stands. LocalDocumentType#dropSubIndexesNoLongerCovered
                // and dropType call in here with that link already severed - they drop components precisely because it
                // was just severed - so the wrapper is also taken off the type that declares it, by name (issue #10412):
                // dropType left an indexed super type that had lost its own buckets holding a wrapper with no sub-index
                // after dropping its last sub type, which the next schema save failed on ("is not valid")
                if (parentTypeIndex != null && parentTypeIndex.countIndexesOnBuckets() == 0) {
                  type.removeTypeIndexInternal(parentTypeIndex);
                  final LocalDocumentType declaringType = getTypeOrNull(parentTypeIndex.getTypeName());
                  if (declaringType != null && declaringType != type)
                    declaringType.removeTypeIndexInternal(parentTypeIndex);
                  removeIndexDuringLoad(parentTypeIndex.getName());
                }
              }
            }
            return null;
          });

        } catch (final NeedRetryException e) {
          throw e;
        } catch (final Exception e) {
          throw new SchemaException("Cannot drop the index '" + indexName + "' (error=" + e + ")", e);
        }

        // Symmetric with the CREATE INDEX side (TypeIndexBuilder, issue #5637): the index just dropped is half of
        // what decided whether the partition is any use, so losing the automatic unique index on the partition
        // properties can turn a suitable partition into one with none left to prune with. That used to go
        // unreported until the next open (issue #5646); reportPartitionSuitabilityAfterSchemaChange() defers to the
        // enclosing transaction's commit when one is active, so a DROP immediately followed by a re-CREATE
        // (recollating, or any other index-surface edit on the same type in one transaction) is diagnosed once
        // against the settled state rather than reporting the transient gap.
        if (affectedType != null && !affectedType.getName().equals(typeBeingDropped)) {
          try {
            affectedType.reportPartitionSuitabilityAfterSchemaChange();
          } catch (final RuntimeException e) {
            // By this point the index is already dropped and the schema updated, so letting a diagnostic fault
            // escape would fail a DROP INDEX that otherwise succeeded over nothing more than a reporting bug.
            LogManager.instance().log(this, Level.WARNING,
                "Cannot report the partition suitability of type '%s' after dropping index '%s'. The index itself "
                    + "was dropped successfully", e, affectedType.getName(), indexName);
          }
        }

        return null;

      } finally {
        if (setMultipleUpdate)
          multipleUpdate = false;
      }
    });
  }

  // TRIGGER MANAGEMENT

  @Override
  public boolean existsTrigger(final String triggerName) {
    return triggers.containsKey(triggerName);
  }

  @Override
  public Trigger getTrigger(final String triggerName) {
    return triggers.get(triggerName);
  }

  @Override
  public Trigger[] getTriggers() {
    return triggers.values().toArray(new Trigger[0]);
  }

  @Override
  public Trigger[] getTriggersForType(final String typeName) {
    // Either side may be an alias (#10750): the argument because the caller typed it, the stored name because a schema written
    // before triggers were bound to the type's own name kept the one the statement used
    final String canonicalTypeName = TypeNameDependant.canonicalNameOf(this, typeName);
    return triggers.values().stream()
        .filter(t -> canonicalTypeName.equals(TypeNameDependant.canonicalNameOf(this, t.getTypeName())))
        .toArray(Trigger[]::new);
  }

  /**
   * The trigger bound to the NAME OF ITS TYPE, never to the alias the statement or the schema file named it with (#10750). An
   * alias is a second name of the type, not a part of it: it can be removed, and after a {@code DROP TYPE} it names nothing until
   * an unrelated type takes it. A trigger that stored the alias was missed by the cleanup of the drop, which compares the type's
   * own name, and bound itself to that later type at the next open; it was also missing from the listing of its own type, and
   * orphaned by an {@code ALTER TYPE ... ALIASES} that removed the alias. Resolved once, where the trigger enters the schema, so
   * no comparison downstream can be alias-blind. The name is left as it is when the type does not exist.
   */
  private TriggerImpl bindToTypeName(final Trigger trigger) {
    final LocalDocumentType type = getTypeOrNull(trigger.getTypeName());
    final String typeName = type != null ? type.getName() : trigger.getTypeName();
    if (trigger instanceof TriggerImpl impl) {
      if (!typeName.equals(impl.getTypeName()))
        impl.retargetType(typeName);
      return impl;
    }
    return new TriggerImpl(trigger.getName(), trigger.getTiming(), trigger.getEvent(), typeName, trigger.getActionType(),
        trigger.getActionCode());
  }

  @Override
  public void createTrigger(final Trigger definition) {
    // A JAVASCRIPT or JAVA trigger is host code: the JS executor binds the real database object
    // into a GraalVM context (HostAccess.ALL minus reflection), so the script reaches the public API of the
    // database as the creator of the trigger, and the JAVA executor loads and runs an arbitrary class.
    // Creating one therefore requires security-admin (UPDATE_SECURITY), not
    // merely UPDATE_SCHEMA - mirroring the DEFINE FUNCTION ... LANGUAGE js gate (GHSA-vwjc-v7x7-cm6g) and closing
    // the UPDATE_SCHEMA -> server-admin escalation (GHSA-38pf-6hp2-pxww). A declarative SQL trigger is not host
    // code and keeps the standard schema-level protection: its body runs with the permissions of its creator (see CreatorScope).
    // The trigger is a schema object too, so the schema permission is asked of the one that creates host code as well: the security
    // permission is asked on top of it, never instead of it.
    database.checkPermissionsOnDatabase(SecurityDatabaseUser.DATABASE_ACCESS.UPDATE_SCHEMA);
    LinkedCommit.checkNotPendingType(database, definition.getTypeName());
    if (definition.getActionType() == Trigger.ActionType.JAVASCRIPT || definition.getActionType() == Trigger.ActionType.JAVA)
      database.checkPermissionsOnDatabase(SecurityDatabaseUser.DATABASE_ACCESS.UPDATE_SECURITY);

    // A body that does not parse is refused here, while the caller can still be told (issue #12904): accepted, it failed every
    // later write on the type. Outside recordFileChanges, so the first JavaScript context is not built under the schema lock. A
    // trigger loaded from the schema file is not checked, so one stored before the check existed still lets the database open
    if (definition.getActionType() == Trigger.ActionType.SQL)
      SQLTriggerExecutor.checkSyntax(database, definition.getName(), definition.getActionCode());
    else if (definition.getActionType() == Trigger.ActionType.JAVASCRIPT)
      ScriptTriggerExecutor.checkSyntax(database, definition.getName(), definition.getActionCode());

    recordFileChanges(() -> {
      // Validate trigger does not already exist
      if (triggers.containsKey(definition.getName())) {
        throw new AlreadyExistsException(AlreadyExistsException.Kind.TRIGGER, "Trigger '" + definition.getName() + "' already exists");
      }

      // Validate type exists
      if (!existsType(definition.getTypeName())) {
        throw new SchemaException("Type '" + definition.getTypeName() + "' does not exist");
      }

      final TriggerImpl trigger = bindToTypeName(definition);
      // Whatever the definition says: the body runs with the permissions of the user recorded here
      trigger.setCreator(CreatorScope.current(database));

      // The listener is built BEFORE the trigger is stored (issue #14333): building it is what refuses a JAVA trigger whose class
      // cannot be loaded or initialized, which can be an Error (ExceptionInInitializerError, NoClassDefFoundError) as well as a
      // TriggerExecutionException. Refused after the put, the trigger stayed in the map: the name was taken and nothing was saved.
      // Nothing that follows the put can refuse it
      final TriggerListenerAdapter adapter = newTriggerListenerAdapter(trigger);

      triggers.put(trigger.getName(), trigger);
      registerTriggerListener(adapter);

      return null;
    }, () -> SchemaDocumentSize.PROPERTY_SIZE + SchemaValueSize.of(definition.getName()) * 2L + SchemaValueSize.of(
        definition.getTypeName()) + SchemaValueSize.of(definition.getActionCode()) + SchemaValueSize.of(CreatorScope.current(database)));
  }

  @Override
  public void dropTrigger(final String triggerName) {
    database.checkPermissionsOnDatabase(SecurityDatabaseUser.DATABASE_ACCESS.UPDATE_SCHEMA);

    recordFileChanges(() -> {
      final Trigger trigger = triggers.get(triggerName);
      if (trigger == null) {
        throw new SchemaException("Trigger '" + triggerName + "' does not exist");
      }

      // Unregister event listener
      unregisterTriggerListener(triggerName);

      // Remove trigger
      triggers.remove(triggerName);

      return null;
    }, () -> triggers.get(triggerName) instanceof TriggerImpl trigger ? -SchemaValueSize.ofEntry(triggerName, trigger.toJSON()) : 0L);
  }

  // -- Materialized View management --

  @Override
  public synchronized boolean existsMaterializedView(final String viewName) {
    return materializedViews.containsKey(viewName);
  }

  @Override
  public synchronized MaterializedView getMaterializedView(final String viewName) {
    final MaterializedViewImpl view = materializedViews.get(viewName);
    if (view == null)
      throw new SchemaException("Materialized view '" + viewName + "' not found");
    return view;
  }

  /**
   * The recovery an open owes the INCREMENTAL materialized views, called once the open has replayed the WAL. A per-record view's
   * pending delta and recovery mark live in memory only (issue #11550), and a view refreshed as a whole is brought up to date by an
   * after-commit callback that runs once the source commit is durable (issue #12220): a process that died in between leaves a view
   * persisted VALID without the commits whose pass had not run yet. After an unclean shutdown every INCREMENTAL view gets the
   * recovery full pass, otherwise only the ones the load found owing it (persisted non-VALID: a pass that failed, or one a close
   * dropped, issue #11464). Each says STALE before the open returns, and the passes run on the scheduler thread, so the open does
   * not wait on them. Not on an HA node, where the refresh is the leader's (issue #11031) and the open happens before the node knows
   * whether it leads: there the leader runs {@link #recoverIncrementalMaterializedViews()} when it takes the leadership, and for a
   * database it opens only later, once the HA wrapper is installed on it (issue #11555).
   *
   * @param uncleanShutdown whether the open found the database not closed properly
   */
  public void recoverIncrementalMaterializedViewsAfterOpen(final boolean uncleanShutdown) {
    if (database.getMode() != ComponentFile.MODE.READ_WRITE || isReplicatedNode())
      return;
    recoverIncrementalMaterializedViews(uncleanShutdown);
  }

  /**
   * Hands the recovery full pass of every INCREMENTAL materialized view to the scheduler thread (issues #11550, #12220): what a
   * node that has just become the leader of an HA cluster owes the views, whose pending deltas, and the after-commit refreshes not
   * made yet, died with the previous leader. Each view says STALE until its pass ends. Returns the number of views asked.
   */
  public int recoverIncrementalMaterializedViews() {
    return recoverIncrementalMaterializedViews(true);
  }

  /**
   * As {@link #recoverIncrementalMaterializedViews()}, or, with {@code everyView} false, for the views that owe the recovery full
   * pass only (persisted non-VALID): what an HA leader owes a database it opens again within the leadership that already
   * recovered it (issue #11555), and what a clean open owes. Returns the number of views asked.
   */
  public int recoverIncrementalMaterializedViews(final boolean everyView) {
    int asked = 0;
    for (final MaterializedView v : getMaterializedViews()) {
      final MaterializedViewImpl view = (MaterializedViewImpl) v;
      if (view.getRefreshMode() != MaterializedViewRefreshMode.INCREMENTAL)
        continue;
      if (!everyView && !view.owesRecoveryPass())
        continue;
      if (!MaterializedViewRefresher.recoverInBackground(database, view))
        LogManager.instance().log(this, Level.WARNING,
            "The recovery pass of materialized view '%s' could not be scheduled: the next refresh of any trigger makes it",
            view.getName());
      ++asked;
    }
    return asked;
  }

  @Override
  public synchronized MaterializedView[] getMaterializedViews() {
    return materializedViews.values().toArray(new MaterializedView[0]);
  }

  @Override
  public void dropMaterializedView(final String viewName) {
    database.checkPermissionsOnDatabase(SecurityDatabaseUser.DATABASE_ACCESS.UPDATE_SCHEMA);

    // #7457: THE MONITOR IS NEVER HELD ACROSS THE recordFileChanges CALL. That call waits for the database write lock,
    // and every schema save runs under that lock and takes this monitor (saveConfiguration is synchronized): a thread
    // holding the monitor while waiting for the write lock is the reverse order, and it deadlocks against any
    // concurrent DDL that is saving. The same shape is kept by alterMaterializedView and dropContinuousAggregate.
    synchronized (this) {
      if (!materializedViews.containsKey(viewName))
        throw new SchemaException("Materialized view '" + viewName + "' not found");
    }

    // Wrap in recordFileChanges so that the MV metadata removal and backing type
    // drop are replicated atomically to HA replicas. THE WHOLE LIFECYCLE TRANSITION - REMOVAL, SCHEDULER, LISTENERS,
    // BACKING TYPE - RUNS UNDER THE WRITE LOCK, SO IT CANNOT INTERLEAVE WITH A CREATE OR AN ALTER OF THE SAME VIEW
    // THAT IS STILL INSTALLING ITS REFRESH RESOURCES: WHAT IS TORN DOWN HERE IS WHAT THE VIEW REMOVED HERE OWNED
    recordFileChanges(() -> {
      final MaterializedViewImpl registered;
      synchronized (this) {
        // Two drops of the same view can both pass the check above: the second loses here
        registered = materializedViews.get(viewName);
      }
      if (registered == null)
        throw new SchemaException("Materialized view '" + viewName + "' not found");

      // #10590: THE DROP OF THE BACKING TYPE IS THE STEP THAT CAN REFUSE, AND IT COMES LAST: EVERYTHING IT WILL ASK IS ASKED, AND
      // THE LOCKS OF ITS INDEX FILES ARE TAKEN, BEFORE THE VIEW STOPS BEING REGISTERED. A refusal after the removal left a view that
      // no longer existed beside a backing type that did, which no statement but DROP TYPE could repair
      return executeDroppingBackingType("drop the materialized view '" + viewName + "'", registered.getBackingTypeName(), registered, () -> {
        final MaterializedViewImpl view;
        final MaterializedViewScheduler scheduler;
        synchronized (this) {
          view = materializedViews.remove(viewName);
          if (view == null)
            throw new SchemaException("Materialized view '" + viewName + "' not found");
          scheduler = materializedViewScheduler;
        }

        // Cancel periodic scheduler if active
        if (scheduler != null)
          scheduler.cancel(viewName);

        // Unregister incremental listeners from source types
        if (view.getRefreshMode() == MaterializedViewRefreshMode.INCREMENTAL)
          MaterializedViewBuilder.unregisterListeners(this, view);

        // Drop the backing type (which drops buckets and indexes)
        if (existsType(view.getBackingTypeName()))
          dropType(view.getBackingTypeName());

        saveConfiguration();
        return null;
      });
    }, () -> materializedViews.get(viewName) instanceof MaterializedViewImpl view ?
        -sizeOfType(view.getBackingTypeName()) - SchemaValueSize.ofEntry(viewName, view.toJSON()) :
        0L);
  }

  @Override
  public void alterMaterializedView(final String viewName, final MaterializedViewRefreshMode newMode,
      final long newIntervalMs) {
    database.checkPermissionsOnDatabase(SecurityDatabaseUser.DATABASE_ACCESS.UPDATE_SCHEMA);
    // The same refusals the remote alter makes before rendering ALTER MATERIALIZED VIEW (issue #8726): an interval on a
    // non-PERIODIC mode used to be stored here although nothing schedules it, and a null mode reached the view
    MaterializedViewBuilder.validateRefresh(newMode, newIntervalMs);

    // See dropMaterializedView for why the monitor is not held across recordFileChanges, and why the teardown of the
    // old refresh resources and the setup of the new ones both run inside it (#7457)
    final MaterializedViewImpl registered;
    synchronized (this) {
      registered = materializedViews.get(viewName);
      if (registered == null)
        throw new SchemaException("Materialized view '" + viewName + "' not found");
    }

    // ALTER ... REFRESH INCREMENTAL is the upgrade path of a view whose rows map 1:1 to source records (issue #11475): it gains
    // the source link, and the index on it is built under the async quiescence taken OUTSIDE the write lock of the frame, as at
    // creation (#10537). Decided on the view read above: the flag only ever goes from false to true and a source rename keeps the
    // query's shape, so the frame can only find less to do, never more. On a view already flagged it is a no-op for the link
    final boolean upgradeCandidate = newMode == MaterializedViewRefreshMode.INCREMENTAL && !registered.isPerRecord()
        && MaterializedViewQueryClassifier.isPerRecord(registered.getQuery(), database);

    // The failure of the upgrade or catch-up pass, caught inside the frame and reported after it (issue #11475)
    final AtomicReference<RuntimeException> passFailure = new AtomicReference<>();
    try (final AsyncQuiesce asyncPaused = upgradeCandidate ? database.quiesceAsync() : null) {
      recordFileChanges(() -> {
        final MaterializedViewImpl oldView;
        final MaterializedViewImpl newView;
        final MaterializedViewScheduler scheduler;
        synchronized (this) {
          oldView = materializedViews.get(viewName);
          if (oldView == null)
            throw new SchemaException("Materialized view '" + viewName + "' not found");
          // A view whose query reads what no type's events report cannot become INCREMENTAL (issue #10205). Checked here, on
          // the query of the view this ALTER replaces, before anything changes
          if (newMode == MaterializedViewRefreshMode.INCREMENTAL)
            MaterializedViewSources.of(database, oldView.getQuery()).checkIncremental(viewName);
          // Create new view instance with updated refresh mode
          newView = oldView.copyWithRefreshMode(newMode, newIntervalMs);
        }

        final boolean upgrade = upgradeCandidate && !newView.isPerRecord();
        // A view that was MANUAL or PERIODIC missed every commit since it left INCREMENTAL, and a per-record view only ever
        // re-reads the records a later commit reports: without a full pass here it kept the old rows and said VALID (#15043). That
        // pass alone builds no index and never waits for the async workers, so it needs no quiescence: only the upgrade takes one
        final boolean catchUp = upgrade || (newMode == MaterializedViewRefreshMode.INCREMENTAL
            && oldView.getRefreshMode() != MaterializedViewRefreshMode.INCREMENTAL);
        if (upgrade) {
          // Before the new view is registered: a refusal here leaves the old one in place, maintained as before
          MaterializedViewPerRecordRefresher.addLink(this, newView);
          newView.setPerRecord(true);
        }
        // The schema saved below says INCREMENTAL before the full pass has run: BUILDING, as at creation, makes a crash in between
        // reopen as STALE with a full pass owed, instead of a VALID view over unlinked or missed rows
        if (catchUp)
          newView.setStatus(MaterializedViewStatus.BUILDING);

        synchronized (this) {
          adoptEveryReadType(newView);
          materializedViews.put(viewName, newView);
          // A transaction open across this ALTER captured its changes against the old instance: its commit follows this link
          oldView.replacedBy(newView);
          scheduler = materializedViewScheduler;
        }

        // Tear down old refresh infrastructure
        if (oldView.getRefreshMode() == MaterializedViewRefreshMode.INCREMENTAL)
          MaterializedViewBuilder.unregisterListeners(this, oldView);
        if (scheduler != null)
          scheduler.cancel(viewName);

        saveConfiguration();

        try {
          // One full pass writes the link on every row, matching rows by it from then on, and applies what a MANUAL or PERIODIC
          // view missed. Under the write lock, before the listeners exist, so no commit of a source lands between the pass and
          // the registration
          if (catchUp) {
            try {
              MaterializedViewRefresher.fullRefresh(database, newView);
              saveConfiguration();
            } catch (final RuntimeException e) {
              // The new mode (and on an upgrade the link, its index and the flag) are in the schema already, and the failed
              // pass left the view in ERROR with a recovery full pass owed, persisted. The frame must still end normally: under
              // HA a frame that throws ships nothing (RaftReplicatedDatabase.recordFileChanges), and the followers would lack
              // the index file the leader's next pass writes pages of. The failure is reported once the frame is over
              passFailure.set(new SchemaException("Materialized view '" + viewName + "' was switched to REFRESH INCREMENTAL"
                  + (upgrade ? " and carries the " + MaterializedViewPerRecordRefresher.SOURCE_RID + " link, but the full pass that "
                  + "writes the link on every row failed" : ", but the full pass that applies the changes made meanwhile failed")
                  + ": the view is in ERROR until its next full pass, which the next commit on a source type starts, or run "
                  + "REFRESH MATERIALIZED VIEW " + viewName + ". Cause: " + e.getMessage(), e));
            }
          }
        } finally {
          // Set up new refresh infrastructure, also after a failed upgrade or catch-up pass: the view then owes a recovery
          // full pass, which the next commit hands to the scheduler, rather than being left with no listener at all
          if (newMode == MaterializedViewRefreshMode.INCREMENTAL)
            MaterializedViewBuilder.registerListeners(this, newView, newView.getSourceTypeNames());
          if (newMode == MaterializedViewRefreshMode.PERIODIC && newIntervalMs > 0)
            getMaterializedViewScheduler().schedule(database, newView);
        }

        return null;
      });
    }

    final RuntimeException failure = passFailure.get();
    if (failure != null)
      throw failure;
  }

  @Override
  public MaterializedViewBuilder buildMaterializedView() {
    return new MaterializedViewBuilder((DatabaseInternal) database);
  }

  // -- Continuous Aggregate management --

  @Override
  public synchronized boolean existsContinuousAggregate(final String name) {
    return continuousAggregates.containsKey(name);
  }

  @Override
  public synchronized ContinuousAggregate getContinuousAggregate(final String name) {
    final ContinuousAggregateImpl ca = continuousAggregates.get(name);
    if (ca == null)
      throw new SchemaException("Continuous aggregate '" + name + "' not found");
    return ca;
  }

  /**
   * The continuous aggregate registered under {@code name} right now, or {@code null}: for work that was queued for an aggregate
   * and runs later, when it may have been dropped, or dropped and created again (issue #13430).
   */
  synchronized ContinuousAggregateImpl getContinuousAggregateOrNull(final String name) {
    return continuousAggregates.get(name);
  }

  @Override
  public synchronized ContinuousAggregate[] getContinuousAggregates() {
    return continuousAggregates.values().toArray(new ContinuousAggregate[0]);
  }

  @Override
  public void dropContinuousAggregate(final String name) {
    database.checkPermissionsOnDatabase(SecurityDatabaseUser.DATABASE_ACCESS.UPDATE_SCHEMA);

    // See dropMaterializedView for why the monitor is not held across recordFileChanges (#7457)
    final ContinuousAggregateImpl ca;
    synchronized (this) {
      ca = continuousAggregates.get(name);
      if (ca == null)
        throw new SchemaException("Continuous aggregate '" + name + "' not found");
    }

    recordFileChanges(() -> {
      // #10590: the refusals of the drop of the backing type are asked before the aggregate stops being registered, see dropMaterializedView
      return executeDroppingBackingType("drop the continuous aggregate '" + name + "'", ca.getBackingTypeName(), ca, () -> {
        synchronized (this) {
          if (continuousAggregates.remove(name) == null)
            throw new SchemaException("Continuous aggregate '" + name + "' not found");
        }

        if (existsType(ca.getBackingTypeName()))
          dropType(ca.getBackingTypeName());

        saveConfiguration();
        return null;
      });
    }, () -> -sizeOfType(ca.getBackingTypeName()) - SchemaValueSize.ofEntry(name, ca.toJSON()));
  }

  @Override
  public ContinuousAggregateBuilder buildContinuousAggregate() {
    return new ContinuousAggregateBuilder((DatabaseInternal) database);
  }

  /**
   * Register a trigger as an event listener on the appropriate type.
   */
  private void registerTriggerListener(final Trigger trigger) {
    registerTriggerListener(newTriggerListenerAdapter(trigger));
  }

  /**
   * Builds the listener of a trigger without registering it. Every check that can refuse a trigger is made here (its type exists,
   * its executor can be built), so a caller that builds it before changing the schema has nothing to undo when it is refused.
   */
  private TriggerListenerAdapter newTriggerListenerAdapter(final Trigger trigger) {
    // typeMap(): triggers are restored from inside readConfiguration(), so during a load the type they bind to is
    // one of the graph being assembled, not one of the graph still being served (issue #7961).
    if (!typeMap().containsKey(trigger.getTypeName()))
      throw new SchemaException("Type '" + trigger.getTypeName() + "' not found");

    // Create executor
    final TriggerExecutor executor;
    if (trigger.getActionType() == Trigger.ActionType.SQL) {
      executor = new SQLTriggerExecutor(trigger);
    } else if (trigger.getActionType() == Trigger.ActionType.JAVASCRIPT) {
      executor = new ScriptTriggerExecutor(trigger);
    } else if (trigger.getActionType() == Trigger.ActionType.JAVA) {
      executor = new JavaClassTriggerExecutor(trigger);
    } else {
      throw new SchemaException("Unknown trigger action type: " + trigger.getActionType());
    }

    return new TriggerListenerAdapter(database, trigger, executor);
  }

  /**
   * Registers a listener built by {@link #newTriggerListenerAdapter(Trigger)} on the type of its trigger.
   */
  private void registerTriggerListener(final TriggerListenerAdapter adapter) {
    final Trigger trigger = adapter.getTrigger();
    final LocalDocumentType type = typeMap().get(trigger.getTypeName());
    if (type == null)
      throw new SchemaException("Type '" + trigger.getTypeName() + "' not found");

    attachTriggerListener(adapter, type.getTriggerEvents());

    // Store adapter for cleanup
    triggerAdapters.put(trigger.getName(), adapter);
  }

  /**
   * Registers the listener for the timing and the event of its trigger. On a type's TRIGGER registry, not on getEvents(): a trigger
   * fires for the records of every subtype as well, which the type's lineage does at dispatch (issue #10207).
   */
  private static void attachTriggerListener(final TriggerListenerAdapter adapter, final RecordEventsRegistry events) {
    final Trigger trigger = adapter.getTrigger();
    switch (trigger.getTiming()) {
      case BEFORE -> {
        switch (trigger.getEvent()) {
          case CREATE -> events.registerListener((BeforeRecordCreateListener) adapter);
          case READ -> events.registerListener((BeforeRecordReadListener) adapter);
          case UPDATE -> events.registerListener((BeforeRecordUpdateListener) adapter);
          case DELETE -> events.registerListener((BeforeRecordDeleteListener) adapter);
        }
      }
      case AFTER -> {
        switch (trigger.getEvent()) {
          case CREATE -> events.registerListener((AfterRecordCreateListener) adapter);
          case READ -> events.registerListener((AfterRecordReadListener) adapter);
          case UPDATE -> events.registerListener((AfterRecordUpdateListener) adapter);
          case DELETE -> events.registerListener((AfterRecordDeleteListener) adapter);
        }
      }
    }
  }

  /** The reverse of {@link #attachTriggerListener}. */
  private static void detachTriggerListener(final TriggerListenerAdapter adapter, final RecordEventsRegistry events) {
    final Trigger trigger = adapter.getTrigger();
    switch (trigger.getTiming()) {
      case BEFORE -> {
        switch (trigger.getEvent()) {
          case CREATE -> events.unregisterListener((BeforeRecordCreateListener) adapter);
          case READ -> events.unregisterListener((BeforeRecordReadListener) adapter);
          case UPDATE -> events.unregisterListener((BeforeRecordUpdateListener) adapter);
          case DELETE -> events.unregisterListener((BeforeRecordDeleteListener) adapter);
        }
      }
      case AFTER -> {
        switch (trigger.getEvent()) {
          case CREATE -> events.unregisterListener((AfterRecordCreateListener) adapter);
          case READ -> events.unregisterListener((AfterRecordReadListener) adapter);
          case UPDATE -> events.unregisterListener((AfterRecordUpdateListener) adapter);
          case DELETE -> events.unregisterListener((AfterRecordDeleteListener) adapter);
        }
      }
    }
  }

  /**
   * Unregister a trigger's event listener.
   */
  private void unregisterTriggerListener(final String triggerName) {
    final TriggerListenerAdapter adapter = triggerAdapters.get(triggerName);
    if (adapter == null) {
      return; // Already unregistered
    }

    final LocalDocumentType type = typeMap().get(adapter.getTrigger().getTypeName());
    if (type != null)
      detachTriggerListener(adapter, type.getTriggerEvents());

    // Cleanup executor resources
    adapter.cleanup();

    // Remove adapter
    triggerAdapters.remove(triggerName);
  }

  @Override
  public Index getIndexByName(final String indexName) {
    // Same null guard as existsIndex: a null name must still surface as "not found", not as the NPE a
    // ConcurrentHashMap raises on a null key.
    final Index p = lookupIndex(indexName);
    if (p == null) {
      checkOpenOnMiss();
      throw new SchemaException("Index with name '" + indexName + "' was not found");
    }
    return p;
  }

  @Override
  public TypeIndexBuilder buildTypeIndex(final String typeName, final String[] propertyNames) {
    return new TypeIndexBuilder(database, typeName, propertyNames);
  }

  @Override
  public BucketIndexBuilder buildBucketIndex(final String typeName, final String bucketName, final String[] propertyNames) {
    return new BucketIndexBuilder(database, typeName, bucketName, propertyNames);
  }

  @Override
  public ManualIndexBuilder buildManualIndex(final String indexName, final Type[] keyTypes) {
    return new ManualIndexBuilder(database, indexName, keyTypes);
  }


  @Override
  public TypeIndex createTypeIndex(final INDEX_TYPE indexType, final boolean unique, final String typeName,
      final String... propertyNames) {
    return buildTypeIndex(typeName, propertyNames).withType(indexType).withUnique(unique).create();
  }

  @Override
  @Deprecated
  public TypeIndex createTypeIndex(final INDEX_TYPE indexType, final boolean unique, final String typeName,
      final String[] propertyNames, final int pageSize) {
    return buildTypeIndex(typeName, propertyNames).withType(indexType).withUnique(unique).withPageSize(pageSize).create();
  }

  @Override
  @Deprecated
  public TypeIndex createTypeIndex(final INDEX_TYPE indexType, final boolean unique, final String typeName,
      final String[] propertyNames, final int pageSize, final Index.BuildIndexCallback callback) {
    return buildTypeIndex(typeName, propertyNames).withType(indexType).withUnique(unique).withPageSize(pageSize)
        .withCallback(callback).create();
  }

  @Override
  @Deprecated
  public TypeIndex createTypeIndex(final INDEX_TYPE indexType, final boolean unique, final String typeName,
      final String[] propertyNames, final int pageSize, final NULL_STRATEGY nullStrategy,
      final Index.BuildIndexCallback callback) {
    return buildTypeIndex(typeName, propertyNames).withType(indexType).withUnique(unique).withPageSize(pageSize)
        .withCallback(callback).withNullStrategy(nullStrategy).create();
  }

  @Override
  public TypeIndex getOrCreateTypeIndex(final INDEX_TYPE indexType, final boolean unique, final String typeName,
      final String... propertyNames) {
    return buildTypeIndex(typeName, propertyNames).withType(indexType).withUnique(unique).withIgnoreIfExists(true).create();
  }

  @Override
  @Deprecated
  public TypeIndex getOrCreateTypeIndex(final INDEX_TYPE indexType, final boolean unique, final String typeName,
      final String[] propertyNames, final int pageSize) {
    return buildTypeIndex(typeName, propertyNames).withType(indexType).withUnique(unique).withPageSize(pageSize)
        .withIgnoreIfExists(true).create();
  }

  @Override
  @Deprecated
  public TypeIndex getOrCreateTypeIndex(final INDEX_TYPE indexType, final boolean unique, final String typeName,
      final String[] propertyNames, final int pageSize, final Index.BuildIndexCallback callback) {
    return buildTypeIndex(typeName, propertyNames).withType(indexType).withUnique(unique).withPageSize(pageSize)
        .withCallback(callback).withIgnoreIfExists(true).create();
  }

  @Override
  @Deprecated
  public TypeIndex getOrCreateTypeIndex(final INDEX_TYPE indexType, final boolean unique, final String typeName,
      final String[] propertyNames, final int pageSize, final NULL_STRATEGY nullStrategy,
      final Index.BuildIndexCallback callback) {
    return buildTypeIndex(typeName, propertyNames).withType(indexType).withUnique(unique).withPageSize(pageSize)
        .withNullStrategy(nullStrategy).withCallback(callback).withIgnoreIfExists(true).create();
  }

  @Override
  @Deprecated
  public Index createBucketIndex(final INDEX_TYPE indexType, final boolean unique, final String typeName, final String bucketName,
      final String[] propertyNames, final int pageSize, final NULL_STRATEGY nullStrategy,
      final Index.BuildIndexCallback callback) {
    return buildBucketIndex(typeName, bucketName, propertyNames).withType(indexType).withUnique(unique).withPageSize(pageSize)
        .withNullStrategy(nullStrategy).withCallback(callback).create();
  }

  @Override
  @Deprecated
  public Index createManualIndex(final INDEX_TYPE indexType, final boolean unique, final String indexName, final Type[] keyTypes,
      final int pageSize, final NULL_STRATEGY nullStrategy) {
    // withType is NOT optional here: the index factory resolves the handler by index type, so dropping the argument
    // this overload takes made every call through it fail with a NullPointerException (issue #5765).
    return buildManualIndex(indexName, keyTypes).withType(indexType).withUnique(unique).withPageSize(pageSize)
        .withNullStrategy(nullStrategy).create();
  }

  /**
   * Stops the background warm-up of the indexes a schema reload re-created (issue #10021), dropping what is waiting and waiting,
   * bounded, for a load in flight. The database close calls it where every index stops its background work, before the page
   * flush and long before the files are closed or, on a drop, deleted (issue #10156): the warm-up reads index pages, and one read
   * landing after the close purged this database's pages from the shared read cache would pin the closed instance there. Further
   * warm-up requests are refused from then on; calling it again returns at once.
   */
  public void stopIndexWarmUp() {
    indexWarmUp.close();
  }

  public void close() {
    // The database close has stopped it already, before its flush (issue #10156). Kept, and free when it has, for a schema closed
    // some other way, e.g. by an open that failed: a load in flight reads the index files, which are closed right after this
    indexWarmUp.close();
    // An open that failed before the replay finished leaves the engines it deferred behind
    timeSeriesEnginesAwaitingReplay = null;
    // Save dirty configuration before clearing everything. The database's close has saved it already while it was still open
    // (saveBeforeClose()): this only catches a schema closed some other way, e.g. by an open that failed
    // Not for a READ_ONLY handle, which never writes its schema (#10507)
    if (dirtyGeneration.get() > savedGeneration && database.getMode() == ComponentFile.MODE.READ_WRITE) {
      try {
        // Force save even if transaction is active - this is the last chance to save
        LogManager.instance().log(this, Level.INFO, "Saving dirty schema configuration before close");
        final long capturedGeneration = dirtyGeneration.get();
        writeNextGeneration();
        savedGeneration = capturedGeneration;
      } catch (final Exception e) {
        LogManager.instance().log(this, Level.SEVERE, "Error saving schema configuration during close: %s", e,
            e.getMessage());
      }
    }

    final List<MaterializedViewImpl> droppedRefreshes;
    // Under the monitor runOwedInBackground() hands work over under (issue #13430): it finds the scheduler running, or the database
    // closed, and never creates a scheduler behind this
    synchronized (this) {
      droppedRefreshes = materializedViewScheduler != null ? materializedViewScheduler.shutdown() : null;
      materializedViewScheduler = null;
    }
    if (droppedRefreshes != null) {
      // A refresh a committer handed to the scheduler and the shutdown dropped before it ran (issue #11464): that committer has
      // returned, so the view would reopen as VALID without the change. Say so, and persist it
      if (!droppedRefreshes.isEmpty()) {
        for (final MaterializedViewImpl dropped : droppedRefreshes) {
          dropped.setStatus(MaterializedViewStatus.STALE);
          dropped.endRefresh();
        }
        if (database.getMode() == ComponentFile.MODE.READ_WRITE) {
          try {
            writeNextGeneration();
          } catch (final Exception e) {
            LogManager.instance().log(this, Level.SEVERE, "Error saving the STALE status of %d materialized views on close: %s", e,
                droppedRefreshes.size(), e.getMessage());
          }
        }
      }
    }

    shutdownTimeSeriesMaintenance();

    // A READ_ONLY handle writes nothing to the directory: its counters are those of its open, and a read-write process may have
    // committed since, so writing them back would rewind the writer's record counts (#10507)
    if (database.getMode() == ComponentFile.MODE.READ_WRITE)
      writeStatisticsFile();
    // After the last schema write of this open: the recovery copy a write left unflushed is made durable once (#11514)
    syncPreviousSchemaCopy();
    materializedViews.clear();
    continuousAggregates.clear();
    extensions = Map.of();
    files.clear();
    for (final DocumentType type : published.types().values()) {
      if (type instanceof LocalTimeSeriesType tsType)
        tsType.close();
    }
    published = SchemaState.empty();
    bucketMap.clear();
    indexMap.clear();
    dictionary = null;
  }

  public synchronized MaterializedViewScheduler getMaterializedViewScheduler() {
    if (materializedViewScheduler == null)
      materializedViewScheduler = new MaterializedViewScheduler(database.getName());
    return materializedViewScheduler;
  }

  /**
   * Runs, on the background thread of this database (the one of {@link MaterializedViewScheduler}), the work a transaction owes
   * whichever way it ends, for a transaction rolled back by a thread that must not run that work itself (issue #13430, see
   * {@code TransactionContext.rollbackTakingOwedCallbacks()}). {@code done} runs after the work, whatever its outcome.
   * <p>
   * Under the monitor of this schema, which {@link #close()} shuts the scheduler down under and which is held briefly, and under no
   * lock of the database: the callers include the thread applying a replicated change, which must not wait for one. A close reports the database closed before it closes the
   * schema, so the work is either handed to a scheduler the close has not stopped yet, or refused. A scheduler created here
   * after the close would be a thread nothing stops.
   *
   * <p>
   * From here until the work has run, {@link #hasOwedWorkInBackground()} answers true: the work is queued on a thread that has
   * not begun its transaction yet, so nothing else tells a server closing idle databases that this one is about to be written to.
   *
   * @return whether the work was accepted. When it was not (the database is closed or closing), neither it nor {@code done} runs
   */
  public synchronized boolean runOwedInBackground(final Runnable work, final Runnable done) {
    if (!database.isOpen())
      return false;
    owedWorkInBackground.incrementAndGet();
    boolean accepted = false;
    try {
      accepted = getMaterializedViewScheduler().handOff(database.getWrappedDatabaseInstance(), work, () -> {
        owedWorkInBackground.decrementAndGet();
        if (done != null)
          done.run();
      });
    } finally {
      if (!accepted)
        owedWorkInBackground.decrementAndGet();
    }
    return accepted;
  }

  /**
   * Whether work handed to {@link #runOwedInBackground} has not run yet (issue #13430): the database is in use, although no
   * transaction, statement or session says so. Work a close dropped stays counted, on a schema that is closed with it.
   */
  public boolean hasOwedWorkInBackground() {
    return owedWorkInBackground.get() > 0;
  }

  public synchronized TimeSeriesMaintenanceScheduler getTimeSeriesMaintenanceScheduler() {
    if (timeSeriesMaintenanceScheduler == null)
      timeSeriesMaintenanceScheduler = new TimeSeriesMaintenanceScheduler();
    return timeSeriesMaintenanceScheduler;
  }

  /** Stops the automatic maintenance of every TIMESERIES type, and releases the threads of the scheduler. */
  private synchronized void shutdownTimeSeriesMaintenance() {
    if (timeSeriesMaintenanceScheduler != null) {
      timeSeriesMaintenanceScheduler.shutdown();
      timeSeriesMaintenanceScheduler = null;
    }
  }

  /** Stops the automatic maintenance of a TIMESERIES type, without starting a scheduler only to find nothing scheduled in it. */
  synchronized void cancelTimeSeriesMaintenance(final String typeName) {
    if (timeSeriesMaintenanceScheduler != null)
      timeSeriesMaintenanceScheduler.cancel(typeName);
  }

  private void readStatisticsFile() {
    if (storedStatisticsApplied) {
      carryLiveRecordCountsIntoRebuiltBuckets();
      return;
    }
    storedStatisticsApplied = true;

    try {
      boolean legacyFile = false;
      File file = new File(databasePath + File.separator + STATISTICS_FILE_NAME);
      if (!file.exists() || file.length() == 0) {
        // TRY LEGACY FILE (<v25.2.1)
        file = new File(databasePath + File.separator + CACHED_COUNT_FILE_NAME_LEGACY);
        if (!file.exists() || file.length() == 0)
          return;

        legacyFile = true;
      }

      final JSONObject json;
      try (final FileInputStream fis = new FileInputStream(file)) {
        final String fileContent = FileUtils.readStreamAsString(fis, encoding);
        json = new JSONObject(fileContent);
      }

      // #8040: a file written by a build that predates the #7126 fix may carry a record count that was folded
      // twice on a Raft replay, and nothing in it says which counters those are. The legacy file (<v25.2.1) is
      // older still, so it is never trusted either. Only the counts are dropped: the page free-space entries are
      // allocation hints that cost a wrong guess at worst, and the counter is what count(*) answers from.
      final boolean countsAreTrustworthy = !legacyFile && json.getInt(STATISTICS_FORMAT_VERSION_KEY, 0) >= STATISTICS_FORMAT_VERSION;
      int droppedCounts = 0;

      for (String key : json.keySet()) {
        if (STATISTICS_FORMAT_VERSION_KEY.equals(key))
          continue;

        final LocalBucket bucket = lookupBucket(key);
        if (bucket != null) {
          if (legacyFile) {
            ++droppedCounts;
          } else {
            final JSONObject obj = json.getJSONObject(key);
            if (!obj.isNull("count")) {
              if (countsAreTrustworthy)
                bucket.setCachedRecordCount(obj.getLong("count"));
              else
                ++droppedCounts;
            }
            if (!obj.isNull("pages"))
              bucket.setPageStatistics(obj.getJSONArray("pages"));
          }
        }
      }

      if (droppedCounts > 0)
        // WARNING, not INFO: this is the one line that tells an operator why count(*) on this node is about to
        // change, and #8040 is a report of that drift being mistaken for HA state divergence. A message nobody's
        // log configuration shows would leave them in exactly the position the fix exists to get them out of.
        LogManager.instance().log(this, Level.WARNING,
            "Database '%s': discarded the cached record count of %d bucket(s) because '%s' was written by a build that"
                + " could persist a wrong count (issue #8040). The affected buckets recompute on their next count().",
            null, database.getName(), droppedCounts, file.getName());

    } catch (Throwable e) {
      LogManager.instance().log(this, Level.WARNING, "Error on reading cached count file", e);
    }
  }

  /**
   * A full reload builds new bucket instances before publishing them: each inherits the counter and page hints of the
   * live instance on the same file id. Exact because schema reloads on a live database run on the Raft apply thread,
   * serially with record writes. An unknown live counter (-1) stays unknown and is recomputed.
   */
  private void carryLiveRecordCountsIntoRebuiltBuckets() {
    for (final Component component : filesDuringLoad()) {
      if (!(component instanceof LocalBucket rebuilt))
        continue;

      final Component live = files.get(rebuilt.getFileId());
      if (live instanceof LocalBucket liveBucket && liveBucket != rebuilt && liveBucket.getName().equals(rebuilt.getName())) {
        rebuilt.setCachedRecordCount(liveBucket.getCachedRecordCount());
        rebuilt.setPageStatistics(liveBucket.getStatistics().getJSONArray("pages"));
      }
    }
  }

  private void writeStatisticsFile() {
    final File directory = new File(databasePath);
    if (!directory.exists())
      // DATABASE DIRECTORY WAS DELETED
      return;

    try {
      final JSONObject json = new JSONObject();
      for (Map.Entry<String, LocalBucket> b : bucketMap.entrySet())
        json.put(b.getKey(), b.getValue().getStatistics());

      // Written last and only if no bucket claimed the key: ':' is not a legal bucket name character, so this
      // cannot happen - and if it somehow did, losing a bucket's statistics to the marker would be the worse
      // trade. A file with no marker is simply read as untrustworthy, which costs one recount.
      if (!json.has(STATISTICS_FORMAT_VERSION_KEY))
        json.put(STATISTICS_FORMAT_VERSION_KEY, STATISTICS_FORMAT_VERSION);

      try (final FileWriter file = new FileWriter(new File(directory, STATISTICS_FILE_NAME))) {
        file.write(json.toString());
      }
    } catch (Throwable e) {
      LogManager.instance().log(this, Level.WARNING, "Error on saving statistics file", e);
    }
  }

  public Dictionary getDictionary() {
    return dictionary;
  }

  public Database getDatabase() {
    return database;
  }

  public Collection<DocumentType> getTypes() {
    // Use a LinkedHashSet to deduplicate: aliases map to the same DocumentType object in the types map,
    // so values() can contain the same instance multiple times
    return new ArrayList<>(new LinkedHashSet<>(typeMap().values()));
  }

  /**
   * The refusal of a call on a schema whose database is closed: the retryable {@link DatabaseIsReopeningException} when the
   * database was closed to be reopened, as the rest of the API of such a handle answers.
   */
  DatabaseIsClosedException closedDatabaseException() {
    return database.getEmbedded() instanceof LocalDatabase local && local.isClosedForReopen() ?
        new DatabaseIsReopeningException(database.getName()) :
        DatabaseIsClosedException.of(database.getName());
  }

  /**
   * Called on the miss path of a lookup by name or id, so the lookup that finds what it asks for pays nothing (issue #14391). A
   * close empties the schema, so a schema kept past the close of its database misses everything: that is refused as closed,
   * as the rest of the API of a closed database is, instead of answering that the type, bucket or index was not found.
   */
  private void checkOpenOnMiss() {
    if (!database.isOpen())
      throw closedDatabaseException();
  }

  public LocalDocumentType getType(final String typeName) {
    final LocalDocumentType t = typeMap().get(typeName);
    if (t == null) {
      checkOpenOnMiss();
      throw new SchemaException("Type with name '" + typeName + "' was not found");
    }
    return t;
  }

  @Override
  public LocalDocumentType getTypeOrNull(final String typeName) {
    return typeMap().get(typeName);
  }

  @Override
  public String getTypeNameByBucketId(final int bucketId) {
    final DocumentType type = getTypeByBucketId(bucketId);
    return type != null ? type.getName() : null;
  }

  @Override
  public DocumentType getTypeByBucketId(final int bucketId) {
    return published.bucketId2TypeMap().get(bucketId);
  }

  @Override
  public DocumentType getInvolvedTypeByBucketId(final int bucketId) {
    return published.bucketId2InvolvedTypeMap().get(bucketId);
  }

  @Override
  public DocumentType getTypeByBucketName(final String bucketName) {
    return published.bucketId2TypeMap().get(getBucketByName(bucketName).getFileId());
  }

  public boolean existsType(final String typeName) {
    return typeMap().containsKey(typeName);
  }

  public void dropType(final String typeName) {
    database.checkPermissionsOnDatabase(SecurityDatabaseUser.DATABASE_ACCESS.UPDATE_SCHEMA);
    LinkedCommit.checkNotPendingTypeInUse(database, typeName);

    // A RENAME OF THE TYPE MOVES ITS FILES OUTSIDE THE WRITE LOCK, SO THE ONLY LOCK THAT KEEPS A DROP FROM RUNNING IN THE MIDDLE OF THOSE
    // MOVES IS THE ONE OF THE TYPE: A DROP THAT DID TORE DOWN THE TYPE AND ITS BUCKETS, AND THE RENAME THEN PUBLISHED THE TYPE UNDER THE NEW
    // NAME WITH NONE OF THEM (#14340). TAKEN BEFORE THE WRITE LOCK, THE ORDER THE RENAME TAKES THEM IN
    while (true) {
      final LocalDocumentType type = getTypeOrNull(typeName);
      if (type == null) {
        // NO SUCH TYPE: REFUSED AS EVER
        dropTypeNotRenaming(typeName);
        return;
      }

      if (bucketMapsWriter == Thread.currentThread()) {
        // INSIDE A SCHEMA FRAME, SO HOLDING THE WRITE LOCK THAT A RENAME NEEDS TO GO ON: WAITING FOR IT HERE WOULD WAIT FOR EACH OTHER
        if (!type.renameLock.tryLock())
          throw new SchemaException("Cannot drop the type '" + type.getName() + "': it is being renamed. Retry when the rename is done");
      } else
        type.renameLock.lock();
      try {
        // THE NAME CAN HAVE BEEN GIVEN TO ANOTHER TYPE WHILE THE RENAME WAS RUNNING: THE ONE THIS CALL LOCKED IS NOT THE ONE IT WOULD DROP
        if (getTypeOrNull(typeName) == type) {
          dropTypeNotRenaming(typeName);
          return;
        }
      } finally {
        type.renameLock.unlock();
      }
    }
  }

  /** The drop of the type, called with the rename lock of the type held (or with no type of that name, which it refuses). */
  private void dropTypeNotRenaming(final String typeName) {
    // A CHEAP EARLY-OUT ONLY: THE DECISION THAT COUNTS IS THE ONE REPEATED INSIDE THE CALLBACK, UNDER THE WRITE LOCK
    // (#9978). A view or an aggregate registered on this type after this check and before the lock below is taken would
    // otherwise be left naming a type the drop then removes - the shape #7672 fixed on dropProperty
    checkTypeHasNoDependants(typeName);

    recordFileChanges(() -> {
      // UNDER THE WRITE LOCK EVERY VIEW AND AGGREGATE REGISTRATION TAKES TOO, SO NOTHING CAN COME TO DEPEND ON THE TYPE
      // BETWEEN THIS VERDICT AND THE DROP (#9978). Before anything below changes, so a refusal leaves the type intact
      final String canonicalTypeName = checkTypeHasNoDependants(typeName);

      boolean setMultipleUpdate = !multipleUpdate;
      if (!multipleUpdate)
        multipleUpdate = true;

      final String previousTypeBeingDropped = typeBeingDropped;
      // Covers the whole cascade below, not just the index-drop loop: dropBucket() a few lines down can also
      // reach dropIndexInternal() for a leftover bucket-associated index, and the suppression must hold there too.
      // The CANONICAL name, for the same reason the guards above use it: line ~1785 compares this against
      // affectedType.getName(), so a drop that named the type by an alias suppressed nothing and reported the
      // partition suitability of a type that was being dropped (#8169).
      typeBeingDropped = canonicalTypeName;

      final List<MaterializedViewImpl> viewsLosingRows;
      try {
        final LocalDocumentType type = (LocalDocumentType) database.getSchema().getType(typeName);
        checkSubTypesCanBeReattached(type);
        checkNoSubTypeIndexLosesItsProperty(type);
        // issue #14691: asked while the type is still linked to its super types and its records can be read
        viewsLosingRows = MaterializedViewRefresher.viewsLosingRowsOnDrop(this, type);

        // issue #10421: everything that can refuse is asked before the first change. The sub types are unlinked, the indexes
        // dropped and the buckets removed one after the other, and a refusal from any of them left the ones before it done
        // (and saved): the file of an index that cannot be deleted, the lock of a file another thread holds. The files are
        // probed here, and the locks of the index files taken once, up front, so the drops below re-acquire what is held
        final List<Integer> filesOfTheDrop = new ArrayList<>();
        final List<Integer> indexFilesOfTheDrop = new ArrayList<>();
        final List<IndexInternal> subIndexesOfTheDrop = new ArrayList<>();
        collectFilesOfTheDrop(type, filesOfTheDrop, indexFilesOfTheDrop, subIndexesOfTheDrop);
        executeDroppingFiles("drop the type '" + type.getName() + "'", filesOfTheDrop, indexFilesOfTheDrop, subIndexesOfTheDrop, () -> {
          dropTypeInternal(type, typeName, canonicalTypeName);
          return null;
        });
        reportFilesTheDropLeft(type.getName(), filesOfTheDrop);
      } finally {
        typeBeingDropped = previousTypeBeingDropped;
        if (setMultipleUpdate)
          multipleUpdate = false;
        // The type's edge-list and stripe buckets went with it without being detached one by one, and it left the type map
        // after the last refresh: the bucket maps are rebuilt from the types (issue #10247)
        bucketMembershipChanged();
        saveConfiguration();
        updateSecurity();
      }
      // After the drop, with the sub types linked again and the bucket maps rebuilt: the records of the type are gone with it
      MaterializedViewRefresher.refreshViewsAfterTypeDrop(this, viewsLosingRows, canonicalTypeName);
      return null;
    }, () -> -sizeOfType(typeName));
  }

  /**
   * Runs {@code mutation}, the unregistration of {@code owner} - a materialized view or a continuous aggregate - and the drop of
   * its backing type, after everything the drop of that type is going to ask has been asked: another dependant built from the
   * backing type, a file that cannot be deleted, the locks of the index files (issue #10590). {@link #dropType} asks the same, but
   * it is the LAST step of those statements, so a refusal from it came after the owner was no longer registered, with its refresh
   * scheduler cancelled and its listeners off the source types, while the message claimed that nothing was changed. The owner is
   * left out of the dependants: it is the one going.
   * <p>
   * Called under the database write lock, which every registration of a view or an aggregate takes too, so no dependant can be
   * added between this verdict and the mutation that follows it.
   *
   * @param statement what the statement does, for the refusal message: "drop the materialized view 'V'"
   */
  private <RET> RET executeDroppingBackingType(final String statement, final String backingTypeName, final TypeNameDependant owner,
      final Callable<RET> mutation) {
    checkTypeHasNoDependants(backingTypeName, owner);

    final List<Integer> filesOfTheDrop = new ArrayList<>();
    final List<Integer> indexFilesOfTheDrop = new ArrayList<>();
    final List<IndexInternal> subIndexesOfTheDrop = new ArrayList<>();
    final LocalDocumentType backingType = getTypeOrNull(backingTypeName);
    if (backingType != null) {
      // #12318: a sub type linked to the backing type before #11204 can hold an index on a property only the backing type declares
      checkNoSubTypeIndexLosesItsProperty(backingType);
      collectFilesOfTheDrop(backingType, filesOfTheDrop, indexFilesOfTheDrop, subIndexesOfTheDrop);
    }
    return executeDroppingFiles(statement, filesOfTheDrop, indexFilesOfTheDrop, subIndexesOfTheDrop, mutation);
  }

  /**
   * Asks, before {@link #dropTypeInternal} changes anything, what linking each sub type of {@code type} directly to each of its super
   * types would be refused for (issue #11272). The reattachment links them with the flag of a linkage that already holds, which
   * skips those refusals and creates the link anyway: dropping {@code Mid} out of {@code Deep -> Mid -> mv}, a schema written before
   * #11204, hung {@code Deep} directly under the backing type {@code mv}. A link the sub type already has is no new linkage.
   * <p>
   * The linkage check holds the stored records of each sub type, and of the types below it, to the declarations of the super type it
   * does not meet yet (#12030, #14766), which is every declaration {@code type} shadowed for it: dropping {@code type} would hand those
   * records a declaration they violate, and every later write to them would fail (issue #13177).
   */
  private void checkSubTypesCanBeReattached(final LocalDocumentType type) {
    for (final LocalDocumentType sub : type.subTypes)
      for (final LocalDocumentType parent : type.superTypes) {
        if (sub.superTypes.contains(parent))
          continue;
        try {
          sub.checkCanAddSuperType(parent, true);
        } catch (final SchemaException e) {
          throw new SchemaException("Cannot drop the type '" + type.getName() + "': its sub type '" + sub.getName()
              + "' would be linked directly to '" + parent.getName() + "', which is refused (" + e.getMessage()
              + "). Take the link out first with ALTER TYPE `" + sub.getName() + "` SUPERTYPE -`" + type.getName() + "`", e);
        } catch (final ValidationException e) {
          // issue #13177: a stored record of the sub type, or of a type below it, violates a declaration of the super type that the
          // dropped type shadowed for it. Refused with the record named, as the link would be, and under the name of the statement
          throw new ValidationException(e.getKind(), "Cannot drop the type '" + type.getName() + "': its sub type '" + sub.getName()
              + "' would be linked directly to '" + parent.getName() + "', whose declarations it would be held to. " + e.getMessage(), e);
        }
      }
  }

  /**
   * Refuses the drop of {@code type} while an index of a type below it stands on a property that type would stop inheriting: one
   * that only {@code type} declares (issue #12318). {@code DROP PROPERTY} refuses the same declaration while such an index stands,
   * and the drop left the index keyed on a property its type no longer declares, so later writes were judged by the index's stale
   * key type. A property the sub type still has after the drop does not count: one it declares itself, one it reaches through
   * another super type, or one declared above {@code type}, which the sub type inherits once it is linked to {@code type}'s super
   * types. Asked before anything changes.
   */
  private static void checkNoSubTypeIndexLosesItsProperty(final LocalDocumentType type) {
    final Map<LocalDocumentType, Set<String>> memo = new IdentityHashMap<>();
    final Deque<LocalDocumentType> toVisit = new ArrayDeque<>(type.subTypes);
    final Set<LocalDocumentType> visited = Collections.newSetFromMap(new IdentityHashMap<>());
    while (!toVisit.isEmpty()) {
      final LocalDocumentType sub = toVisit.pop();
      if (!visited.add(sub))
        continue;
      toVisit.addAll(sub.subTypes);

      final Set<String> before = sub.getPolymorphicPropertyNames();
      for (final TypeIndex index : sub.getAllIndexes(false))
        for (final String indexProperty : index.getPropertyNames()) {
          final String property = Index.basePropertyName(indexProperty);
          if (before.contains(property) && !propertyNamesWithout(sub, type, memo).contains(property))
            throw new SchemaException(
                "Cannot drop the type '" + type.getName() + "' because the property '" + property + "' that type '" + sub.getName()
                    + "' would no longer inherit is used by index '" + index.getName() + "'. Drop the index first, or declare the"
                    + " property on '" + sub.getName() + "'");
        }
    }
  }

  /**
   * The polymorphic property names {@code sub} will have once {@code dropped} is gone and its sub types are linked to its super
   * types, computed without changing anything. Memoized in {@code memo} per type: a type reached twice (a diamond) is asked once.
   */
  private static Set<String> propertyNamesWithout(final LocalDocumentType sub, final LocalDocumentType dropped,
      final Map<LocalDocumentType, Set<String>> memo) {
    final Set<String> known = memo.get(sub);
    if (known != null)
      return known;
    // published before the walk up, so a hierarchy that holds a cycle (a schema written before cycles were refused) ends
    final Set<String> names = new HashSet<>(sub.getPropertyNames());
    memo.put(sub, names);
    for (final LocalDocumentType parent : sub.superTypes)
      if (parent == dropped)
        for (final LocalDocumentType grandParent : dropped.superTypes)
          names.addAll(grandParent.getPolymorphicPropertyNames());
      else if (parent.isSubTypeOf(dropped.getName()))
        names.addAll(propertyNamesWithout(parent, dropped, memo));
      else
        names.addAll(parent.getPolymorphicPropertyNames());
    return names;
  }

  /** The changes of {@link #dropType} once everything that can refuse has been asked (issue #10421). */
  private void dropTypeInternal(final LocalDocumentType type, final String typeName, final String canonicalTypeName) {
    // CHECK INHERITANCE TREE AND ATTACH SUB-TYPES DIRECTLY TO THE PARENT TYPE
    final List<LocalDocumentType> superTypes = new ArrayList<>(type.superTypes);
    for (final LocalDocumentType parent : superTypes)
      type.removeSuperType(parent);

    for (final LocalDocumentType sub : type.subTypes) {
      sub.superTypes.remove(type);
      for (final LocalDocumentType parent : superTypes)
        sub.addSuperType(parent, false);
    }
    // THE SUB TYPES NO LONGER INHERIT THE PROPERTIES OF THE DROPPED TYPE: THE LINE ABOVE BYPASSES unlinkSuperType(), SO
    // AN ANSWER DERIVED FROM THEIR INHERITED PROPERTIES IS RETIRED HERE, NOT LEFT TO THE SAVE AT THE END (#9997)
    if (!type.subTypes.isEmpty())
      typesChanged();

    // DELETE ALL ASSOCIATED INDEXES. typeBeingDropped (set above) makes dropIndexInternal() skip the
    // partition-suitability report it would otherwise trigger on this type - directly, and through the nested
    // calls TypeIndex.drop() makes back into dropIndex() for each bucket sub-index. Reporting here would
    // describe a type that no longer exists by the time anyone reads it (issue #5646 review follow-up on
    // PR #5946).
    for (final Index m : new ArrayList<>(type.getAllIndexes(true)))
      dropIndexInternal(m.getName());

    if (type instanceof LocalVertexType vertexType)
      // DELETE IN/OUT EDGE FILES
      database.getGraphEngine().dropVertexType(vertexType);

    // DELETE ALL ASSOCIATED BUCKETS
    final List<Bucket> buckets = new ArrayList<>(type.getBuckets(false));
    for (final Bucket b : buckets) {
      // THE PAIRED EXTERNAL-PROPERTY BUCKET OF A PRIMARY ONE GOES WITH IT, ITS FILE AND THE RECORDS OF EVERY EXTERNAL VALUE: IT IS NO
      // BUCKET OF THE TYPE, SO THIS LOOP LEFT IT IN THE SCHEMA AND ON DISK, AND A TYPE CREATED LATER UNDER THE SAME NAME ADOPTED IT WITH
      // THE RECORDS OF THE ONE DROPPED (issue #12995). Only the pair of a bucket the type OWNS: a bucket detached from the type earlier
      // stays in the schema, and its records still point into its pair
      final Integer externalBucketId = type.externalBucketIdByPrimaryBucketId.remove(b.getFileId());
      type.removeBucket(b);
      dropBucket(b.getName(), false);

      if (externalBucketId != null) {
        final LocalBucket external = getBucketByIdIfExists(externalBucketId);
        if (external != null)
          dropBucket(external.getName(), false);
      }
    }

    if (type instanceof LocalTimeSeriesType tsType)
      tsType.drop();

    // EVERY NAME THE TYPE ANSWERS TO GOES, NOT ONLY THE ONE THE CALLER TYPED (#8169). Two reasons, and the
    // second is the damaging one:
    //   - getType() above resolves aliases, so typeName can BE an alias. Removing that one key would leave the
    //     type registered under its own name with its buckets and indexes already torn down.
    //   - an alias key left behind keeps the dropped instance reachable through typeMap().values(), which
    //     toJSON() - reached from the saveConfiguration() in the finally below - writes back into schema.json
    //     keyed by t.getName(), so the dropped type is re-serialised under its own name with zero
    //     buckets and comes back alive, unusable, at the next open. It also kept existsType(alias) answering
    //     true, made a later ALTER TYPE ... ALIASES refuse the alias naming a type that no longer exists, and
    //     left the instance in getTypes(), which is what CHECK DATABASE walks.
    // remove(key, value) rather than remove(key), for the same reason setAliases() unwinds with the two-argument
    // form: a name that has since been taken over by another type must not be taken away from it.
    // THE TRIGGERS DECLARED ON THE TYPE GO WITH IT, AS ITS INDEXES DO: LEFT BEHIND, A TRIGGER STAYED IN THE SCHEMA NAMING A
    // TYPE THAT NO LONGER EXISTS, AND BOUND ITSELF TO A TYPE CREATED LATER UNDER THE SAME NAME (issue #10207). As late as it
    // can be, so a step above that fails leaves the type with its triggers: once every file is gone, and before the type
    // leaves the type map, which is where the listener is unregistered from
    // Compared by the name each stored type name resolves to, the aliases being still registered here: a trigger is bound to the
    // type's own name where it enters the schema (#10750), and this still catches one that is not, whatever wrote it
    for (final Trigger trigger : new ArrayList<>(triggers.values()))
      if (canonicalTypeName.equals(TypeNameDependant.canonicalNameOf(this, trigger.getTypeName()))) {
        unregisterTriggerListener(trigger.getName());
        triggers.remove(trigger.getName());
      }

    // THE DEFINITIONS OF THE INDEXES A TRUNCATE OF THE TYPE HAS STILL TO CREATE AGAIN GO WITH IT, IN THE SAME SAVE (#14339). As late as
    // the triggers, for the same reason: a step above that fails leaves the type with them
    final List<String> namesOfTheType = new ArrayList<>(type.getAliases());
    namesOfTheType.add(type.getName());
    changePendingIndexRebuilds(pending -> pending.removeType(namesOfTheType));
    // AND SO DO THOSE OF THE INDEXES A LOST FIRST PAGE LEFT OUT, WHICH A TYPE CREATED LATER UNDER THE NAME WOULD TAKE FOR ITS OWN (#16253)
    forgetUnavailableDefinitions((declaringType, entry) -> declaringType.equals(type.getName()));

    for (final String alias : type.getAliases())
      typeMap().remove(alias, type);

    if (!typeMap().remove(type.getName(), type))
      throw new SchemaException("Type '" + typeName + "' not found");

    // NO READ REACHES ITS LISTENERS ANY MORE: THEY MUST NOT KEEP THE DATABASE ON THE DISPATCH PATH (#9997)
    type.events.detachFromDatabase();
    type.triggerEvents.detachFromDatabase();

    // #8187: A TYPE CREATED LATER UNDER THIS NAME IS A DIFFERENT TYPE AND IS REPORTED ON ITS OWN MERITS
    reportedUpgradeWarnings.remove(BUCKETLESS_TYPE_WARNING_PREFIX + type.getName());
  }

  /**
   * The files {@link #dropType} is going to delete for {@code type} (issue #10421): the sub-indexes of the indexes it declares and
   * the ones it inherits over its own buckets, its buckets, and the edge buckets of a vertex type. The index files are told apart
   * because their locks are taken up front. An index naming a type that does not exist is refused here: the drop of it would
   * fail on that name after the sub types were unlinked.
   */
  private void collectFilesOfTheDrop(final LocalDocumentType type, final List<Integer> files, final List<Integer> indexFiles,
      final List<IndexInternal> subIndexes) {
    final Set<Integer> ownBucketIds = new HashSet<>(type.getBucketIds(false));
    final Collection<TypeIndex> declared = type.getAllIndexes(false);
    for (final TypeIndex index : type.getAllIndexes(true)) {
      boolean declaredHere = false;
      for (final TypeIndex candidate : declared)
        // BY IDENTITY: TypeIndex.equals() is content-based and asks the wrapper for its property names
        if (candidate == index) {
          declaredHere = true;
          break;
        }
      for (final IndexInternal subIndex : index.getIndexesOnBuckets())
        if (declaredHere || ownBucketIds.contains(subIndex.getAssociatedBucketId())) {
          if (subIndex.getTypeName() != null && !existsType(subIndex.getTypeName()))
            throw new SchemaException("Cannot drop the type '" + type.getName() + "': its index '" + subIndex.getName()
                + "' names the type '" + subIndex.getTypeName() + "', which does not exist. Nothing was changed");
          indexFiles.addAll(subIndex.getFileIds());
          subIndexes.add(subIndex);
        }
    }
    files.addAll(indexFiles);
    // the files of the storage the type owns besides its buckets, the same list a rename moves (issue #10749)
    type.collectOwnedComponentFiles(files);

    for (final Bucket bucket : type.getBuckets(false)) {
      files.add(bucket.getFileId());
      if (type instanceof LocalVertexType)
        for (final String edgeBucketName : List.of(InternalBucketNaming.outEdgesBucketName(bucket.getName()),
            InternalBucketNaming.inEdgesBucketName(bucket.getName())))
          if (existsBucket(edgeBucketName))
            files.add(getBucketByName(edgeBucketName).getFileId());

      // THE PAIRED EXTERNAL-PROPERTY BUCKET IS NO BUCKET OF THE TYPE, IT BELONGS TO ITS PRIMARY ONE (issue #12995)
      final Integer externalBucketId = type.getExternalBucketIdFor(bucket.getFileId());
      if (externalBucketId != null)
        files.add(externalBucketId);
    }
  }

  /**
   * Makes up, for a transaction that is about to commit, the entries of every bucket index bound to its type after the transaction
   * began and covering a bucket it wrote (issue #10588).
   * <p>
   * An index build scans the committed state. What a transaction has written and not committed is out of its reach whoever holds
   * it - another session, or an outer frame of the builder's own stack - and the transaction queued no entry for the index when it
   * saved the record, because there was no index to queue it for. Nothing the builder can do about a transaction on another thread
   * is safe (its pages are being written by that thread), so the transaction itself is asked, at the one moment its thread is
   * holding the database read lock a {@code CREATE INDEX} excludes: the schema cannot move under it, and the committed state it
   * reads is the one the build indexed. The result is the one the record would have had if it had been saved after the index was
   * bound: the same entries, queued on the same transaction, committed or rolled back with it.
   * <p>
   * The transaction must be {@code BEGUN} on the calling thread, which is the only state an index queues instead of writing.
   *
   * @param sequence the registration sequence the transaction took when it began, see {@link TransactionManager#getIndexRegistrationSequence}
   */
  public void reconcileIndexesRegisteredSince(final TransactionContext tx, final long sequence) {
    List<IndexInternal> owed = null;
    for (final Map.Entry<String, Long> registration : database.getTransactionManager().getIndexesRegisteredSince(sequence).entrySet()) {
      final String indexName = registration.getKey();
      final IndexInternal index = lookupIndex(indexName);
      if (index == null || index.getAssociatedBucketId() < 0 || tx.isIndexReconciled(registration.getValue()))
        continue;

      // Owed an entry only for what was written before the index was bound: a bucket the transaction first wrote to after it had
      // its entries queued as they were written
      if (!tx.wroteToBucketBefore(index.getAssociatedBucketId(), registration.getValue()))
        continue;

      // A transaction that wrote to the bucket on BOTH sides of the registration has queued the entries of what it wrote after it
      // already, and cannot tell them from the ones it owes: queueing the owed ones from the committed state would queue those
      // again. Idempotent for an index keyed by (key, record), not for one that counts what it is given (the corpus counters of a
      // full-text index): it is refused, retryably, and the retry finds the index there from its first write
      // An index on a property a module derives from the others is owed the property too: the records were saved without it, because no
      // index asked for it, and the entries queued from them would hold no key (issue #12592). The retry saves them with it
      if (tx.hasQueuedIndexEntriesIn(index.getFileIds())
          || getTypeByBucketId(index.getAssociatedBucketId()) instanceof LocalDocumentType type && type.derivesAnyOf(index.getPropertyNames()))
        throw new ConcurrentModificationException(
            "The index '" + (index.getTypeIndex() != null ? index.getTypeIndex().getName() : indexName) + "' was created on type '"
                + index.getTypeName() + "' while this transaction was writing to it. Please retry the transaction");

      if (owed == null)
        owed = new ArrayList<>(2);
      owed.add(index);
    }

    if (owed == null)
      return;

    // The entries are queued on the transaction on top of the calling thread's stack, through the indexer. Queueing the ones this
    // transaction owes from underneath another would put them in the wrong transaction, and skipping them would publish records the
    // new index does not know: it is refused instead, and the commit of the transaction on top has to come first
    if (database.getTransactionIfExists() != tx)
      throw new TransactionException("Cannot commit a transaction that owes the entries of the index '" + owed.getFirst().getName()
          + "', created after it began, while another transaction is open on top of it: commit or roll back the innermost one first");

    for (final IndexInternal index : owed)
      IndexBuildCallerChanges.apply(database, tx, index, null, 0L);
  }

  /**
   * Whether a bucket index bound after {@code sequence}, whose registration is one of {@code registrations}, has that name or belongs to
   * the type index that has it: a duplicate names either.
   */
  public boolean isIndexRegisteredSince(final String indexName, final long sequence, final LongPredicate registrations) {
    for (final Map.Entry<String, Long> registration : database.getTransactionManager().getIndexesRegisteredSince(sequence).entrySet())
      if (registrations.test(registration.getValue())) {
        if (registration.getKey().equals(indexName))
          return true;
        final IndexInternal index = lookupIndex(registration.getKey());
        if (index != null && index.getTypeIndex() != null && index.getTypeIndex().getName().equals(indexName))
          return true;
      }
    return false;
  }

  /** Whether one of the indexes bound after {@code sequence} is hidden from the transaction, see {@link TransactionContext#isIndexHidden}. */
  public boolean isAnyIndexHiddenFrom(final TransactionContext tx, final long sequence) {
    for (final String indexName : database.getTransactionManager().getIndexesRegisteredSince(sequence).keySet()) {
      final IndexInternal index = lookupIndex(indexName);
      if (index != null && tx.isIndexHidden(index))
        return true;
    }
    return false;
  }

  /**
   * Hands every REFRESH INCREMENTAL materialized view whose listeners were registered after the committing transaction wrote to one
   * of its source types the pass that reads what it wrote (issue #15582): the records it saved before the registration reached no
   * listener of the view, and the full pass of the statement that registered them could not read them uncommitted. A transaction
   * that wrote to the source only after the registration had every change caught as it was made, and owes nothing.
   * <p>
   * The view is told through its listener, as if the transaction had changed more records than a delta can carry: a per-record or
   * grouped view takes a full pass, and a view refreshed as a whole the pass it takes after every commit.
   *
   * @param sequence the registration sequence the transaction took when it began, see {@link TransactionManager#getIndexRegistrationSequence}
   */
  public void reconcileMaterializedViewsRegisteredSince(final TransactionContext tx, final long sequence) {
    final MaterializedViewImpl[] views;
    synchronized (this) {
      if (materializedViews.isEmpty())
        return;
      views = materializedViews.values().toArray(new MaterializedViewImpl[0]);
    }
    for (final MaterializedViewImpl view : views) {
      final MaterializedViewChangeListener listener = view.getChangeListener();
      if (listener == null)
        continue;
      final long registeredAt = listener.getRegistrationSequence();
      if (registeredAt > sequence && wroteToSourceBefore(tx, view, registeredAt))
        listener.missedChangesOf(tx);
    }
  }

  private boolean wroteToSourceBefore(final TransactionContext tx, final MaterializedViewImpl view, final long registeredAt) {
    for (final String sourceTypeName : view.getSourceTypeNames()) {
      final LocalDocumentType sourceType = getTypeOrNull(sourceTypeName);
      if (sourceType == null)
        continue;
      // polymorphic, as the listeners are: a record of a subtype fires them
      for (final Bucket bucket : sourceType.getBuckets(true))
        if (tx.wroteToBucketBefore(bucket.getFileId(), registeredAt))
          return true;
    }
    return false;
  }

  /**
   * The one way a statement that deletes component files runs its mutation (issues #10421, #10589): the files are probed
   * ({@link #requireFilesCanBeDeleted}) and their locks taken once, and only then does the mutation start. The probe is private and
   * this is its only door, so reaching a file delete without asking whether it can be done is not expressible - it was easy to
   * forget, and {@code DROP INDEX} did.
   *
   * @param statement what the statement does, for the refusal message: "drop the index 'T[p]'"
   */
  public <RET> RET executeDroppingFiles(final String statement, final Collection<Integer> fileIds, final Callable<RET> mutation) {
    return executeDroppingFiles(statement, fileIds, fileIds, mutation);
  }

  /**
   * As {@link #executeDroppingFiles(String, Collection, Callable)} for a statement whose set of files to probe is wider than the
   * one whose locks it takes up front: {@code DROP TYPE} probes the buckets too, and locks the index files only.
   */
  public <RET> RET executeDroppingFiles(final String statement, final Collection<Integer> filesToProbe,
      final Collection<Integer> filesToLock, final Callable<RET> mutation) {
    return executeDroppingFiles(statement, filesToProbe, filesToLock, List.of(), mutation);
  }

  /**
   * As {@link #executeDroppingFiles(String, Collection, Collection, Callable)} for a statement that drops indexes: every one of
   * {@code indexesToDrop} (the bucket-level indexes, not the type indexes that wrap them) is taken out of service before the mutation
   * starts, and a compaction that holds one of them refuses the whole statement before it changes anything.
   * <p>
   * {@link TypeIndex#drop} takes the sub-indexes of ONE index and refuses with a {@link NeedRetryException} when one of them is being
   * compacted, which is a refusal of that index only: asked one index at a time, it came after the sub types of a dropped type were
   * unlinked, after the first index of {@code TRUNCATE TYPE} or {@code DROP INDEX *} was gone, and the schema was saved in that state.
   * A compaction is scheduled by the commit of any writer, so no statement can know beforehand that none is.
   */
  public <RET> RET executeDroppingFiles(final String statement, final Collection<Integer> filesToProbe,
      final Collection<Integer> filesToLock, final Collection<? extends IndexInternal> indexesToDrop, final Callable<RET> mutation) {
    // BEFORE THE FIRST STATE CHANGE OF THE MUTATION, WHICH CAN BE ONE OF AN OBJECT IT DOES NOT RESTORE WHEN THE SCHEMA FRAME REFUSES IT
    // LATER: A TypeIndex TAKES ITS SUB-INDEXES OUT OF SERVICE BEFORE IT ASKS THE SCHEMA TO DROP THEM (issue #14360), and so does the
    // taking of the indexes below
    requireReadWriteMode(statement);
    requireFilesCanBeDeleted(statement, filesToProbe);
    requirePagesOnDisk(statement, filesToProbe);
    final List<IndexInternal> taken = takeIndexesOutOfServiceForDrop(statement, indexesToDrop);
    try {
      return database.executeLockingFiles(filesToLock, mutation);
    } finally {
      giveBackIndexes(taken);
    }
  }

  /**
   * Waits, {@link #DROP_FLUSH_TIMEOUT_MS} at most in total, until every committed page of the files a statement is going to drop is
   * on disk, and refuses the statement when one is not (issue #14339). The drop discards the pages still queued for the flush, and
   * the files have to be whole for as long as the schema on disk names them: a crash before the save brings them back.
   */
  private void requirePagesOnDisk(final String statement, final Collection<Integer> fileIds) {
    final FileManager fileManager = database.getFileManager();
    final long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(DROP_FLUSH_TIMEOUT_MS);
    for (final Integer fileId : fileIds) {
      final ComponentFile file = fileManager.getFileIfExists(fileId);
      if (file == null)
        continue;

      // The component knows of the committed pages past the end of the file, which the file does not
      int pages = file instanceof PaginatedComponentFile paginated ? (int) paginated.getTotalPages() : 0;
      if (getFileByIdIfExists(fileId) instanceof PaginatedComponent component)
        pages = Math.max(pages, component.getCommittedPageCount());

      final long remaining = Math.max(0L, TimeUnit.NANOSECONDS.toMillis(deadline - System.nanoTime()));
      if (database.getPageManager().flushAndSyncWithoutWAL(database, fileId, pages, remaining).length > 0)
        throw new NeedRetryException("Cannot " + statement + " because the last changes of the file '" + file.getFileName()
            + "' are not on disk yet (a backup or a slow disk holds them back). Retry the statement later. Nothing was changed");
    }
  }

  /**
   * Takes out of service (AVAILABLE to UNAVAILABLE), before the first change of a statement, every index it is going to drop. An
   * index that is out of service already is accepted as it is, as {@link TypeIndex#drop} accepts it, and is not given back by
   * {@link #giveBackIndexes}.
   *
   * @return the indexes this call took out of service
   *
   * @throws NeedRetryException when one of the indexes is being compacted: the ones taken are given back, nothing was changed
   */
  private List<IndexInternal> takeIndexesOutOfServiceForDrop(final String statement, final Collection<? extends IndexInternal> indexes) {
    final List<IndexInternal> taken = new ArrayList<>(indexes.size());
    for (final IndexInternal index : indexes) {
      if (index.setStatus(AVAILABLE_ONLY, IndexInternal.INDEX_STATUS.UNAVAILABLE))
        taken.add(index);
      else if (!index.setStatus(UNAVAILABLE_ONLY, IndexInternal.INDEX_STATUS.UNAVAILABLE)) {
        giveBackIndexes(taken);
        throw new NeedRetryException("Cannot " + statement + " because the index '"
            + (index.getTypeIndex() != null ? index.getTypeIndex().getName() : index.getName())
            + "' is being compacted. Nothing was changed: retry the statement once the compaction is over");
      }
    }
    return taken;
  }

  /**
   * Gives back the indexes {@link #takeIndexesOutOfServiceForDrop} took and the statement did not drop. Not the sub-indexes of a type
   * index whose drop has started ({@link TypeIndex#isDropping()}): a drop that fails past its first sub-index leaves the survivors out
   * of service on purpose, the wrapper answers no query until the drop is run again, and a survivor given back could be taken by a
   * compaction that refuses that run.
   */
  private void giveBackIndexes(final List<IndexInternal> taken) {
    for (final IndexInternal index : taken) {
      final TypeIndex typeIndex = index.getTypeIndex();
      if (typeIndex != null && typeIndex.isDropping())
        continue;

      if (lookupIndex(index.getName()) == index)
        index.setStatus(UNAVAILABLE_ONLY, IndexInternal.INDEX_STATUS.AVAILABLE);
    }
  }

  /**
   * Refuses, before anything changes, a statement that creates, moves or deletes files of a database open in read-only mode: that
   * handle owns nothing of its directory, and the schema it would then write is never saved (issue #14360). The one test of the mode
   * for every door a schema change takes: {@link #recordFileChanges}, {@link #executeDroppingFiles} and the rename of a type, which
   * calls this before anything moves, ahead of the frame that moves and publishes its files. Never refuses while the schema is
   * being loaded: that is no change of it, and {@link #recordFileChanges} does not frame it either.
   *
   * @param statement what the statement does, for the message: "drop the index 'T[p]'"
   *
   * @throws DatabaseIsReadOnlyException when the database is open in read-only mode
   */
  void requireReadWriteMode(final String statement) {
    if (!isSchemaLoaded())
      return;
    if (database.getMode() == ComponentFile.MODE.READ_ONLY)
      throw new DatabaseIsReadOnlyException("Cannot " + statement + ": the database is open in read-only mode");
    ReadOnlyScope.checkWrite(statement);
  }

  /**
   * Reports every file the drop of a type probed as its own and did not delete (issue #10866). The probe names "the files this
   * statement is going to delete", and nothing checked that it did: the files of a TIMESERIES type whose engine had not started stayed
   * registered, came back at every open and were adopted by the next type of that name, with CHECK DATABASE silent about them. A
   * leftover is logged rather than thrown: the type is already gone, and failing the statement now would only hide that it was.
   */
  private void reportFilesTheDropLeft(final String typeName, final Collection<Integer> fileIds) {
    final FileManager fileManager = database.getFileManager();
    for (final Integer fileId : fileIds) {
      final ComponentFile file = fileManager.getFileIfExists(fileId);
      if (file != null)
        LogManager.instance().log(this, Level.SEVERE, "The drop of the type '%s' left its file '%s' (id=%d) behind", null, typeName,
            file.getFileName(), fileId);
    }
  }

  /**
   * Refuses, before a statement changes anything, a file it is going to delete that cannot be (issue #10421): one that is not a
   * regular file, or sits in a directory that cannot be written. The delete of such a file fails after the statement has changed
   * the files and the schema graph in front of it, and what it leaves behind is neither the schema it found nor the one it meant to
   * reach. A file that is already gone is not a refusal: the delete of it fails as it always did, and the statement is the one that
   * finds it out.
   * <p>
   * A best-effort pre-check, not a guarantee: the state of a file can change between the check and the delete, and
   * {@link Files#isWritable} on a directory says nothing reliable on some platforms or for a process that runs as root. What the
   * check does not detect fails the delete as it always did.
   *
   * @param statement what the statement does, for the message: "drop the type 'T'"
   */
  void requireFilesCanBeDeleted(final String statement, final Collection<Integer> fileIds) {
    final FileManager fileManager = database.getFileManager();
    for (final Integer fileId : fileIds) {
      final ComponentFile file = fileManager.getFileIfExists(fileId);
      if (file == null)
        continue;

      final Path path = Path.of(file.getFilePath());
      final String reason;
      if (Files.exists(path, LinkOption.NOFOLLOW_LINKS) && !Files.isRegularFile(path, LinkOption.NOFOLLOW_LINKS))
        reason = "it is not a regular file";
      else if (path.getParent() != null && !Files.isWritable(path.getParent()))
        reason = "its directory cannot be written";
      else
        continue;

      throw new SchemaException("Cannot " + statement + ": the file '" + file.getFileName() + "' of '" + file.getComponentName()
          + "' cannot be deleted, " + reason + ". Nothing was changed");
    }
  }

  /**
   * Refuses to drop a type a dependant is built from: the backing or a source type of a materialized view or a continuous
   * aggregate, a vertex or edge type of a Graph Analytical View - every {@link TypeNameDependant} (issue #10368).
   * <p>
   * The guards compare the CANONICAL name, not the string the caller typed (#8169): {@link #getType} resolves aliases,
   * so {@code typeName} can be an alias - and comparing the raw argument let {@code DROP TYPE <alias>} walk straight
   * past these checks and drop a materialized view's backing or source type out from under it.
   * <p>
   * {@link #dropType} runs it twice: before the write lock as a cheap early-out, and again inside its
   * {@code recordFileChanges} callback, which is the verdict that counts (#9978). The monitor orders the walk against
   * the registries' synchronized accessors; it is taken under the write lock there, the order every schema save uses
   * (#7457).
   *
   * @return the canonical name of the type
   */
  private String checkTypeHasNoDependants(final String typeName) {
    return checkTypeHasNoDependants(typeName, null);
  }

  /**
   * @param owner the dependant whose own statement drops the type, which does not refuse it, or {@code null} (issue #10590)
   */
  private String checkTypeHasNoDependants(final String typeName, final TypeNameDependant owner) {
    final LocalDocumentType resolvedType = getTypeOrNull(typeName);
    final String canonicalTypeName = resolvedType != null ? resolvedType.getName() : typeName;

    synchronized (this) {
      for (final TypeNameDependant dependant : getTypeNameDependants())
        if (dependant != owner)
          dependant.checkTypeDrop(this, typeName, canonicalTypeName);
    }
    return canonicalTypeName;
  }

  /**
   * Every schema object that stores the NAME of a type (issue #10368): the one list the drop guard, the rename check and the
   * rename carry walk, so a kind of dependant is protected by all three or by none. Materialized views, continuous aggregates
   * and triggers live in this schema; Graph Analytical Views keep their definitions in the schema extension
   * {@code graphAnalyticalViews}, which is what a reopen restores them from. A property declared {@code EMBEDDED}, {@code LINK},
   * {@code LIST} or {@code MAP OF} a type lives in the type that declares it, and is collected from the types (issue #11305).
   */
  public List<TypeNameDependant> getTypeNameDependants() {
    synchronized (this) {
      final List<TypeNameDependant> dependants = new ArrayList<>(
          materializedViews.size() + continuousAggregates.size() + triggers.size());
      dependants.addAll(materializedViews.values());
      dependants.addAll(continuousAggregates.values());
      for (final Trigger trigger : triggers.values())
        if (trigger instanceof TriggerImpl impl)
          dependants.add(impl);
      dependants.addAll(GraphAnalyticalViewPersistence.getTypeNameDependants(database));
      // getTypes(), not the type map: an alias maps to the same type, whose properties would be collected once per name
      for (final DocumentType type : getTypes())
        for (final Property property : type.getProperties())
          if (property instanceof LocalProperty local && local.storesATypeName())
            dependants.add(local);
      return dependants;
    }
  }

  /**
   * Refuses the write {@code operation} ("insert into", "truncate", ...) on the type {@code typeName} when it is the backing type of a
   * materialized view or a continuous aggregate and the current thread is not running that owner's refresh (issue #11020). The rows
   * of a backing type are derived, and its owner's state accounts for exactly the rows its refresh wrote: a materialized view kept
   * answering a row written beside its query, or emptied by a {@code TRUNCATE}, until its next refresh while reporting VALID, and a
   * continuous aggregate never recomputed a bucket deleted behind its watermark, so the loss was permanent. PostgreSQL refuses the
   * same writes on a materialized view.
   * <p>
   * The rule is asked by every record create, update and delete ({@code LocalDatabase}) and, before anything is changed, by the
   * statements that empty a type or a bucket, so that one of them is refused whole and not half-way.
   */
  public void checkBackingTypeWrite(final String typeName, final String operation) {
    final Map<String, BackingTypeOwner> owners = backingTypeOwners;
    if (owners.isEmpty())
      return;
    final BackingTypeOwner owner = owners.get(typeName);
    if (owner != null && !BackingTypeWriteScope.isRefreshing(owner))
      throw new SchemaException("Cannot " + operation + " type '" + typeName + "' because it is the backing type for " + owner.kind()
          + " '" + owner.getName() + "': its rows are computed from its source types and only its refresh writes them. Change the "
          + "source data and run: " + owner.refreshStatement() + ", or remove the " + owner.kind() + " with: " + owner.dropStatement());
  }

  /**
   * Refuses to link {@code superType} above the type {@code typeName} when {@code superType} is the backing type of a materialized
   * view or a continuous aggregate, or a type below one (issue #11204). {@code SELECT FROM} a type is polymorphic, so every row of a
   * subtype is answered by the view, counted in its {@code count(*)} and sorted into its {@code ORDER BY} while the view reports
   * VALID, and no refresh takes it out: a refresh rewrites the backing type's own buckets only. The write guard of
   * {@link #checkBackingTypeWrite} cannot stand in for this refusal, because a type linked with its rows already in it brings all of
   * them into the view without writing one. Asked of a NEW linkage only: a database whose schema already holds such a link still
   * opens, and the link can be taken out with {@code ALTER TYPE ... SUPERTYPE -}.
   */
  public void checkCanExtend(final String typeName, final DocumentType superType) {
    if (backingTypeOwners.isEmpty())
      return;
    final DocumentType backingType = backingTypeAtOrAbove(superType, new HashSet<>());
    if (backingType == null)
      return;
    final BackingTypeOwner owner = backingTypeOwners.get(backingType.getName());
    final String what = backingType == superType ?
        "'" + superType.getName() + "' is the backing type for " :
        "'" + superType.getName() + "' extends '" + backingType.getName() + "', the backing type for ";
    throw new SchemaException("Cannot make type '" + typeName + "' a subtype of '" + superType.getName() + "' because " + what
        + owner.kind() + " '" + owner.getName() + "': every row of a subtype is answered by SELECT FROM '" + backingType.getName()
        + "', while only its refresh writes the rows of the " + owner.kind() + ". Store the rows in a type of their own");
  }

  /** {@code type} or the first of its super types that is a backing type, or null when none is. */
  private DocumentType backingTypeAtOrAbove(final DocumentType type, final Set<String> visited) {
    if (!visited.add(type.getName()))
      return null;
    if (backingTypeOwners.containsKey(type.getName()))
      return type;
    for (final DocumentType superType : type.getSuperTypes()) {
      final DocumentType found = backingTypeAtOrAbove(superType, visited);
      if (found != null)
        return found;
    }
    return null;
  }

  /**
   * Names, once per type for the life of this schema, every type a database written before issue #11204 linked below a backing
   * type: its rows are answered by the view, and the link is what to take out.
   */
  private void warnAboutSubtypesOfBackingTypes(final Collection<? extends BackingTypeOwner> owners) {
    for (final BackingTypeOwner owner : owners) {
      final String backingTypeName = owner.getBackingTypeName();
      if (!existsType(backingTypeName))
        continue;
      for (final DocumentType subType : getType(backingTypeName).getSubTypes())
        if (reportedUpgradeWarnings.add(BACKING_SUBTYPE_WARNING_PREFIX + subType.getName()))
          LogManager.instance().log(this, Level.WARNING,
              "Type '%s' in database '%s' is a subtype of '%s', the backing type for %s '%s': every row of it is answered by the %s "
                  + "as if its refresh had computed it. Take the link out with ALTER TYPE `%s` SUPERTYPE -`%s`", null, subType.getName(),
              database.getName(), backingTypeName, owner.kind(), owner.getName(), owner.kind(), subType.getName(), backingTypeName);
    }
  }

  /** As {@link #checkBackingTypeWrite(String, String)}, for a record known by its bucket. */
  public void checkBackingTypeWrite(final int bucketId, final String operation) {
    if (backingTypeOwners.isEmpty())
      return;
    final DocumentType type = getTypeByBucketId(bucketId);
    if (type != null)
      checkBackingTypeWrite(type.getName(), operation);
  }

  /**
   * Rebuilds the snapshot from both registries. Not synchronized on purpose: it runs inside the mutation of a registry, which is
   * serialized already (under the schema's monitor or the database write lock, as every other access to the registries is), and
   * taking the monitor here from a thread that holds only the write lock is the order #7457 forbids. Readers never see a partial
   * map: the snapshot is built aside and published with one volatile write.
   */
  private void backingTypeOwnersChanged() {
    final Map<String, BackingTypeOwner> owners = new HashMap<>();
    for (final MaterializedViewImpl view : materializedViews.values())
      owners.put(view.getBackingTypeName(), view);
    for (final ContinuousAggregateImpl aggregate : continuousAggregates.values())
      owners.put(aggregate.getBackingTypeName(), aggregate);
    backingTypeOwners = owners.isEmpty() ? Map.of() : owners;
  }

  /**
   * A registry of backing type owners that keeps {@link #backingTypeOwners} in step with itself on every change, so that no code
   * path that registers or removes a view or an aggregate (creation, drop, schema load, the restore of a staged schema) can leave
   * the write guard of issue #11020 behind. Every mutator of the map refreshes the snapshot, and the key, value and entry views
   * are read-only, so a removal through one of them fails instead of leaving the guard stale. So are the entries they hand out
   * (issue #11203): {@code Collections.unmodifiableSet} over the entry set hands out the live entries, whose {@code setValue}
   * replaced an owner behind the snapshot.
   */
  private final class BackingTypeRegistry<V extends BackingTypeOwner> extends LinkedHashMap<String, V> {
    @Override
    public V putIfAbsent(final String key, final V value) {
      final V previous = super.putIfAbsent(key, value);
      backingTypeOwnersChanged();
      return previous;
    }

    @Override
    public V computeIfAbsent(final String key, final Function<? super String, ? extends V> function) {
      final V result = super.computeIfAbsent(key, function);
      backingTypeOwnersChanged();
      return result;
    }

    @Override
    public V computeIfPresent(final String key,
        final BiFunction<? super String, ? super V, ? extends V> function) {
      final V result = super.computeIfPresent(key, function);
      backingTypeOwnersChanged();
      return result;
    }

    @Override
    public V compute(final String key, final BiFunction<? super String, ? super V, ? extends V> function) {
      final V result = super.compute(key, function);
      backingTypeOwnersChanged();
      return result;
    }

    @Override
    public V merge(final String key, final V value,
        final BiFunction<? super V, ? super V, ? extends V> function) {
      final V result = super.merge(key, value, function);
      backingTypeOwnersChanged();
      return result;
    }

    @Override
    public V replace(final String key, final V value) {
      final V previous = super.replace(key, value);
      backingTypeOwnersChanged();
      return previous;
    }

    @Override
    public boolean replace(final String key, final V oldValue, final V newValue) {
      final boolean replaced = super.replace(key, oldValue, newValue);
      backingTypeOwnersChanged();
      return replaced;
    }

    @Override
    public void replaceAll(final BiFunction<? super String, ? super V, ? extends V> function) {
      super.replaceAll(function);
      backingTypeOwnersChanged();
    }

    @Override
    public boolean remove(final Object key, final Object value) {
      final boolean removed = super.remove(key, value);
      backingTypeOwnersChanged();
      return removed;
    }

    @Override
    public Set<String> keySet() {
      return Collections.unmodifiableSet(super.keySet());
    }

    @Override
    public Collection<V> values() {
      return Collections.unmodifiableCollection(super.values());
    }

    @Override
    public Set<Map.Entry<String, V>> entrySet() {
      return new ReadOnlyEntries<>(super.sequencedEntrySet());
    }

    // THE SequencedMap MUTATORS AND VIEWS OF LinkedHashMap (JAVA 21) GO AROUND put/remove, SO THEY ARE COVERED TOO
    @Override
    public V putFirst(final String key, final V value) {
      final V previous = super.putFirst(key, value);
      backingTypeOwnersChanged();
      return previous;
    }

    @Override
    public V putLast(final String key, final V value) {
      final V previous = super.putLast(key, value);
      backingTypeOwnersChanged();
      return previous;
    }

    // the default ones remove through the entry view, which is read-only here: through remove(key), which refreshes the snapshot
    @Override
    public Map.Entry<String, V> pollFirstEntry() {
      return isEmpty() ? null : poll(super.firstEntry());
    }

    @Override
    public Map.Entry<String, V> pollLastEntry() {
      return isEmpty() ? null : poll(super.lastEntry());
    }

    private Map.Entry<String, V> poll(final Map.Entry<String, V> entry) {
      remove(entry.getKey());
      return entry;
    }

    @Override
    public SequencedSet<String> sequencedKeySet() {
      return Collections.unmodifiableSequencedSet(super.sequencedKeySet());
    }

    @Override
    public SequencedCollection<V> sequencedValues() {
      return Collections.unmodifiableSequencedCollection(super.sequencedValues());
    }

    @Override
    public SequencedSet<Map.Entry<String, V>> sequencedEntrySet() {
      return new ReadOnlyEntries<>(super.sequencedEntrySet());
    }

    @Override
    public SequencedMap<String, V> reversed() {
      return Collections.unmodifiableSequencedMap(super.reversed());
    }

    @Override
    public V put(final String key, final V value) {
      final V previous = super.put(key, value);
      backingTypeOwnersChanged();
      return previous;
    }

    @Override
    public void putAll(final Map<? extends String, ? extends V> map) {
      super.putAll(map);
      backingTypeOwnersChanged();
    }

    @Override
    public V remove(final Object key) {
      final V previous = super.remove(key);
      backingTypeOwnersChanged();
      return previous;
    }

    @Override
    public void clear() {
      super.clear();
      backingTypeOwnersChanged();
    }
  }

  /**
   * The entries of a {@link BackingTypeRegistry}, read-only down to each entry (issue #11203). Not a JDK wrapper over the registry:
   * {@code Collections.unmodifiableMap(registry).entrySet()} asks the registry for its entry set, which is this view, and the
   * sequenced wrappers route back the same way. It wraps the map's own entry set instead, whose iterator walks the map's nodes.
   */
  private static final class ReadOnlyEntries<V> extends AbstractSet<Map.Entry<String, V>> implements SequencedSet<Map.Entry<String, V>> {
    private final SequencedSet<Map.Entry<String, V>> entries;

    private ReadOnlyEntries(final SequencedSet<Map.Entry<String, V>> entries) {
      this.entries = entries;
    }

    @Override
    public Iterator<Map.Entry<String, V>> iterator() {
      final Iterator<Map.Entry<String, V>> iterator = entries.iterator();
      // no remove(): the default refuses it
      return new Iterator<>() {
        @Override
        public boolean hasNext() {
          return iterator.hasNext();
        }

        @Override
        public Map.Entry<String, V> next() {
          return new AbstractMap.SimpleImmutableEntry<>(iterator.next());
        }
      };
    }

    @Override
    public int size() {
      return entries.size();
    }

    @Override
    public boolean contains(final Object o) {
      return entries.contains(o);
    }

    @Override
    public SequencedSet<Map.Entry<String, V>> reversed() {
      return new ReadOnlyEntries<>(entries.reversed());
    }
  }

  /**
   * Decides, before a single file moves, whether the rename of {@code type} to {@code newName} can keep every dependant of it
   * consistent (issue #10096): each {@link TypeNameDependant} refuses what it could not follow with certainty. A materialized
   * view or a continuous aggregate refuses the rename of its BACKING type - a view is named after it, which is the name
   * {@code SELECT FROM <view>} answers to - and of a SOURCE type its defining query cannot be re-pointed at with certainty
   * ({@link DependantQueryRetargeter}). A dependant that stores the type by one of its ALIASES needs nothing: the alias stays in
   * the type map across a rename, and the definition that names it keeps resolving.
   */
  void checkTypeRenameKeepsDependants(final LocalDocumentType type, final String newName) {
    // A NAME THAT IS TAKEN IS REFUSED BY THE RENAME ITSELF, WITH ITS OWN MESSAGE
    if (existsType(newName))
      return;

    final String oldName = type.getName();
    checkNoTruncateRunningOn(type, newName);
    synchronized (this) {
      for (final TypeNameDependant dependant : getTypeNameDependants())
        dependant.checkTypeRename(this, oldName, newName);
    }
  }

  /**
   * Refuses the rename of {@code type} while a truncate of it, or of a type below it, runs (issue #14339): the truncate creates its
   * indexes again by the names it claimed, which a rename moves to the derived names of the new type, so nothing would create them and
   * the truncate would report success without them.
   * <p>
   * Asked before the rename starts, to refuse it early, and again inside the frame that moves the files, before the first one moves: a
   * truncate that claimed and dropped in between is refused there, under the write lock the drop of the truncate takes too. The other
   * order, a rename between the read of the definitions by a truncate and their drop, is refused by
   * {@link #dropIndexesKeepingDefinitions}.
   */
  void checkNoTruncateRunningOn(final LocalDocumentType type, final String newName) {
    if (runningTruncates.isEmpty())
      return;

    final Set<String> typeNames = new HashSet<>();
    typeNames.add(type.getName());
    for (final DocumentType subType : TypeHierarchy.allSubTypes(type))
      typeNames.add(subType.getName());

    final PendingIndexRebuilds pending = readPendingIndexRebuilds();
    for (final Map.Entry<String, Thread> running : runningTruncates.entrySet()) {
      if (!running.getValue().isAlive())
        continue;
      final String indexName = running.getKey();
      // the definition once the truncate dropped the index, the index itself before
      final PendingIndexRebuild definition = pending.get(indexName);
      final IndexInternal index = definition == null ? lookupIndex(indexName) : null;
      final String indexTypeName = definition != null ? definition.typeName() : index != null ? index.getTypeName() : null;
      if (indexTypeName != null && typeNames.contains(indexTypeName))
        throw new SchemaException("Cannot rename type '" + type.getName() + "' to '" + newName + "' while a TRUNCATE TYPE runs on '"
            + indexTypeName + "': it creates the index '" + indexName + "' again when it ends. Try again once it ends");
    }
  }

  /** {@code query} naming the type {@code newName} where it names {@code oldName}, or null when that cannot be done with certainty. */
  String retargetQuery(final String query, final String oldName, final String newName) {
    return DependantQueryRetargeter.retarget(database, query, oldName, newName);
  }

  static SchemaException cannotRepointQuery(final String oldName, final String newName, final String kind,
      final String dependantName, final String dropStatement) {
    return new SchemaException("Cannot rename type '" + oldName + "' to '" + newName + "' because it is a source type for the "
        + kind + " '" + dependantName + "' and its query cannot be re-pointed at the new name with certainty (the name appears "
        + "more than once in the query - a subquery, a join, but also a string literal or a comment that holds it - or in a form "
        + "that is not rewritten). Drop the " + kind + " first with: " + dropStatement
        + ", rename the type, and create the " + kind + " again");
  }

  /**
   * Carries the rename of the type {@code oldName} to every dependant (issue #10096): each {@link TypeNameDependant} names
   * {@code newName} wherever it named {@code oldName} - a materialized view or a continuous aggregate in its source names and in
   * the defining query that spells them, a trigger in the type it is bound to, a Graph Analytical View in its vertex and edge
   * types (issue #10368).
   * Runs inside the schema recording session that publishes the rename, so under the database write lock that every dependant
   * registration takes too and before the session saves the schema: the names that reach {@code schema.json} are the new ones,
   * and nothing can register a dependant between the carry and the save. {@link #checkTypeRenameKeepsDependants} already
   * refused what cannot be carried, so this does not throw: the files have moved by now.
   */
  void carryTypeRenameToDependants(final String oldName, final String newName) {
    synchronized (this) {
      for (final TypeNameDependant dependant : getTypeNameDependants())
        dependant.carryTypeRename(this, oldName, newName);
      // NOT A TypeNameDependant, WHICH WOULD REFUSE DROP TYPE: THE DEFINITIONS A TRUNCATE HOLDS FOLLOW THE TYPE TOO (#14339)
      changePendingIndexRebuilds(pending -> pending.renameType(oldName, newName));
      renameUnavailableDefinitions(oldName, newName);
    }
  }

  /**
   * The query naming {@code newName}, or the query as it is when that cannot be done with certainty. Only a dependant registered
   * AFTER the check of the rename can get here: its names follow all the same, so that the drop guard keeps protecting the type,
   * and the refresh that fails on the old name says why.
   */
  String retargetedQuery(final String kind, final String dependantName, final String query, final String oldName,
      final String newName) {
    final String retargeted = retargetQuery(query, oldName, newName);
    if (retargeted != null)
      return retargeted;

    LogManager.instance().log(this, Level.WARNING,
        "The query of the %s '%s' still names the type '%s', renamed to '%s': it cannot be re-pointed with certainty, so its "
            + "refresh will fail until the %s is dropped and created again", kind, dependantName, oldName, newName, kind);
    return query;
  }

  @Override
  public void dropBucket(final String bucketName) {
    dropBucket(bucketName, true);
  }

  /**
   * @param withExternalPair false when {@code DROP TYPE} drops the buckets of the type: it drops the pairs of the type itself, after it
   *                         probed their files with every other one, so none is looked for here, half way through its changes
   */
  private void dropBucket(final String bucketName, final boolean withExternalPair) {
    database.checkPermissionsOnDatabase(SecurityDatabaseUser.DATABASE_ACCESS.UPDATE_SCHEMA);

    final Bucket bucket = getBucketByName(bucketName);

    recordFileChanges(() -> {
      boolean setMultipleUpdate = !multipleUpdate;
      if (!multipleUpdate)
        multipleUpdate = true;

      try {
        final LocalDocumentType owner = getBucketOwner(bucket.getFileId());
        if (owner != null)
          throw new SchemaException(
              "Error on dropping bucket '" + bucketName + "' because it is assigned to type '" + owner.getName()
                  + "'. Remove the association first");

        // Drop the dependent sub-indexes BEFORE deleting the bucket file. This ordering matters for crash
        // consistency: these steps are not atomic, so if the process dies mid-drop the surviving on-disk state
        // must be recoverable. Deleting the bucket file first would leave an index file whose bucket is gone -
        // on reload that index cannot be relinked to any bucket, stays an orphan in indexMap with
        // associatedBucketId=-1, and breaks REBUILD INDEX * (getBucketById(-1)) as well as its own toJSON().
        // Dropping the indexes first leaves at worst a bucket with no index, which is fully recoverable with a
        // plain REBUILD/CREATE INDEX. Both directions still need schema.json saved (finally) to be complete.
        //
        // issue #10589: the files of the indexes and of the bucket are probed before the first index is dropped
        final List<String> indexNames = new ArrayList<>();
        final List<Integer> indexFileIds = new ArrayList<>();
        final List<IndexInternal> bucketIndexes = new ArrayList<>();
        for (final IndexInternal idx : new ArrayList<>(indexMap.values()))
          if (idx.getAssociatedBucketId() == bucket.getFileId()) {
            indexNames.add(idx.getName());
            indexFileIds.addAll(idx.getFileIds());
            bucketIndexes.add(idx);
          }

        final List<Integer> filesOfTheDrop = new ArrayList<>(indexFileIds);
        filesOfTheDrop.add(bucket.getFileId());
        final List<Bucket> edgeListBuckets = edgeListBucketsToDropWith(bucket);
        for (final Bucket edgeList : edgeListBuckets)
          filesOfTheDrop.add(edgeList.getFileId());
        final List<Bucket> externalBuckets = withExternalPair ? externalBucketsToDropWith(bucket) : List.of();
        for (final Bucket external : externalBuckets)
          filesOfTheDrop.add(external.getFileId());

        executeDroppingFiles("drop the bucket '" + bucketName + "'", filesOfTheDrop, indexFileIds, bucketIndexes, () -> {
          for (final String indexName : indexNames)
            dropIndexInternal(indexName);

          deleteBucketFile(bucket);
          // The edge-list buckets go in the same step as the bucket, their files probed with its own: a drop of their own after
          // this one could be refused, and leave them behind a bucket that is gone
          for (final Bucket edgeList : edgeListBuckets)
            deleteBucketFile(edgeList);

          // No type pairs a bucket that is gone (issue #13165): the type the bucket was detached from kept the entry for the
          // records still in the bucket, and a file id is handed out again, so the entry would pair the next bucket that gets it
          for (final LocalDocumentType type : typeMap().values())
            type.externalBucketIdByPrimaryBucketId.remove(bucket.getFileId());
          for (final Bucket external : externalBuckets)
            deleteBucketFile(external);
          // the bucket indexes a lost first page left out are no index of the bucket the list above finds (issue #16253)
          forgetUnavailableDefinitions((declaringType, entry) -> bucketName.equals(entry.getValue().getString("bucket", null)));

          // it can be a bucket a type involves without owning it (an edge-list, external or stripe bucket)
          bucketMembershipChanged();
          return null;
        });

        return null;

      } finally {
        if (setMultipleUpdate)
          multipleUpdate = false;
        saveConfiguration();
      }
    });
  }

  /**
   * The edge-list buckets that a vertex type made for {@code bucket} while it was attached to it, which go with it (issue #14693):
   * they hold the edge lists of the vertices of {@code bucket} only, so nothing reads them once it is dropped. As
   * {@code DROP TYPE} drops them for the buckets of a vertex type. A bucket with that name that a type owns or uses is left alone:
   * it is user data, as {@code CHECK DATABASE} also takes it. So is one that no type owns but that holds something else than edge
   * lists (the bucket a type was created on and then detached from, with its records) or that an index is built on: only the name
   * says it is an edge-list bucket, and a name is not enough to delete records.
   */
  private List<Bucket> edgeListBucketsToDropWith(final Bucket bucket) {
    final List<Bucket> result = new ArrayList<>(2);
    addEdgeListBucketToDropWith(result, InternalBucketNaming.outEdgesBucketName(bucket.getName()));
    addEdgeListBucketToDropWith(result, InternalBucketNaming.inEdgesBucketName(bucket.getName()));
    return result;
  }

  private void addEdgeListBucketToDropWith(final List<Bucket> result, final String name) {
    final Bucket edgeList = getBucketByNameIfExists(name);
    if (edgeList == null || getBucketInvolvedBy(edgeList.getFileId()) != null)
      return;

    for (final IndexInternal idx : indexMap.values())
      if (idx.getAssociatedBucketId() == edgeList.getFileId())
        return;

    // Every record is looked at, up to the first one of another kind: a type can be created on this bucket once nothing owns it, and
    // its documents then follow the records the bucket already held
    final boolean[] holdsOtherRecords = new boolean[1];
    edgeList.scan((rid, view) -> {
      final byte recordType = view.size() > 0 ? view.getByte(0) : -1;
      holdsOtherRecords[0] = recordType != EdgeSegment.RECORD_TYPE && recordType != StripeDirectory.RECORD_TYPE;
      return !holdsOtherRecords[0];
    }, (rid, exception) -> {
      // A record that cannot be read may be the user's
      holdsOtherRecords[0] = true;
      return false;
    });

    if (!holdsOtherRecords[0])
      result.add(edgeList);
  }

  /**
   * The paired external-property bucket of {@code bucket}, which goes with it (issue #13165): it holds the EXTERNAL values of the
   * records of {@code bucket} only, so nothing reads it once the bucket is dropped. As {@code DROP TYPE} drops it for the buckets
   * the type owns (issue #12995). Only a bucket no type owns can be dropped, so the pair is the one a type the bucket was detached
   * from still maps to it, or, when that type is gone too and the mapping with it, the bucket with the name of the pair. One that
   * a type owns, that another bucket is paired with, that an index is built on or that holds something else than EXTERNAL values
   * is left alone, as an edge-list bucket is ({@link #edgeListBucketsToDropWith}): it is user data.
   */
  private List<Bucket> externalBucketsToDropWith(final Bucket bucket) {
    final List<Bucket> result = new ArrayList<>(1);
    for (final LocalDocumentType type : typeMap().values()) {
      final Integer externalBucketId = type.getExternalBucketIdFor(bucket.getFileId());
      if (externalBucketId != null)
        addExternalBucketToDropWith(result, bucket, getBucketByIdIfExists(externalBucketId));
    }
    addExternalBucketToDropWith(result, bucket, lookupBucket(InternalBucketNaming.externalPropertyBucketName(bucket.getName())));
    return result;
  }

  private void addExternalBucketToDropWith(final List<Bucket> result, final Bucket primary, final Bucket external) {
    if (external == null || external.getFileId() == primary.getFileId() || result.contains(external)
        || getBucketOwner(external.getFileId()) != null)
      return;

    for (final LocalDocumentType type : typeMap().values())
      for (final Map.Entry<Integer, Integer> pair : type.externalBucketIdByPrimaryBucketId.entrySet())
        if (pair.getValue() == external.getFileId() && pair.getKey() != primary.getFileId())
          return;

    for (final IndexInternal idx : indexMap.values())
      if (idx.getAssociatedBucketId() == external.getFileId())
        return;

    // Every record is looked at, up to the first one of another kind: a type can be created on this bucket once nothing owns it, and
    // its documents then follow the records the bucket already held
    final boolean[] holdsOtherRecords = new boolean[1];
    external.scan((rid, view) -> {
      holdsOtherRecords[0] = view.size() == 0 || view.getByte(0) != ExternalValueRecord.RECORD_TYPE;
      return !holdsOtherRecords[0];
    }, (rid, exception) -> {
      // A record that cannot be read may be the user's
      holdsOtherRecords[0] = true;
      return false;
    });

    if (!holdsOtherRecords[0])
      result.add(external);
  }

  /** Deletes the file of {@code bucket} and takes the bucket out of the schema. The caller probed the file and holds what the drop needs. */
  private void deleteBucketFile(final Bucket bucket) {
    database.getPageManager().deleteFile(database, bucket.getFileId());
    try {
      database.getFileManager().dropFile(bucket.getFileId());
    } catch (final IOException e) {
      LogManager.instance().log(this, Level.SEVERE, "Error on deleting bucket '%s'", e, bucket.getName());
    }
    removeFile(bucket.getFileId());
    removeBucketDuringLoad(bucket.getName());
  }

  @Override
  public DocumentType createDocumentType(final String typeName) {
    return buildDocumentType().withName(typeName).create();
  }

  public DocumentType createDocumentType(final String typeName, final int buckets) {
    return buildDocumentType().withName(typeName).withTotalBuckets(buckets).create();
  }

  @Override
  public DocumentType createDocumentType(final String typeName, final int buckets, final int pageSize) {
    return buildDocumentType().withName(typeName).withTotalBuckets(buckets).withPageSize(pageSize).create();
  }

  @Override
  public DocumentType createDocumentType(final String typeName, final List<Bucket> buckets) {
    return buildDocumentType().withName(typeName).withBuckets(buckets).create();
  }

  @Override
  public DocumentType createDocumentType(final String typeName, final List<Bucket> buckets, final int pageSize) {
    return buildDocumentType().withName(typeName).withBuckets(buckets).withPageSize(pageSize).create();
  }

  @Override
  public DocumentType getOrCreateDocumentType(final String typeName) {
    return buildDocumentType().withName(typeName).withIgnoreIfExists(true).create();
  }

  @Override
  public DocumentType getOrCreateDocumentType(final String typeName, final int buckets) {
    return buildDocumentType().withName(typeName).withTotalBuckets(buckets).withIgnoreIfExists(true).create();
  }

  @Override
  public DocumentType getOrCreateDocumentType(final String typeName, final int buckets, final int pageSize) {
    return buildDocumentType().withName(typeName).withTotalBuckets(buckets).withPageSize(pageSize).withIgnoreIfExists(true)
        .create();
  }

  @Override
  public TypeBuilder<LocalDocumentType> buildDocumentType() {
    return new TypeBuilder<>(database, LocalDocumentType.class);
  }

  @Override
  public VertexType createVertexType(final String typeName) {
    return buildVertexType().withName(typeName).create();
  }

  @Override
  public VertexType createVertexType(final String typeName, final int buckets) {
    return buildVertexType().withName(typeName).withTotalBuckets(buckets).create();
  }

  @Override
  public VertexType createVertexType(final String typeName, final List<Bucket> bucketInstances) {
    return buildVertexType().withName(typeName).withBuckets(bucketInstances).create();
  }

  @Override
  public VertexType createVertexType(final String typeName, final int buckets, final int pageSize) {
    return buildVertexType().withName(typeName).withTotalBuckets(buckets).withPageSize(pageSize).create();
  }

  @Override
  public VertexType createVertexType(final String typeName, final List<Bucket> bucketInstances, final int pageSize) {
    return buildVertexType().withName(typeName).withBuckets(bucketInstances).withPageSize(pageSize).create();
  }

  @Override
  public VertexType getOrCreateVertexType(final String typeName) {
    return buildVertexType().withName(typeName).withIgnoreIfExists(true).create();
  }

  @Override
  public VertexType getOrCreateVertexType(final String typeName, final int buckets) {
    return buildVertexType().withName(typeName).withTotalBuckets(buckets).withIgnoreIfExists(true).create();
  }

  @Override
  public VertexType getOrCreateVertexType(final String typeName, final int buckets, final int pageSize) {
    return buildVertexType().withName(typeName).withTotalBuckets(buckets).withPageSize(pageSize).withIgnoreIfExists(true).create();
  }

  @Override
  public TypeBuilder<VertexType> buildVertexType() {
    return new TypeBuilder<>(database, VertexType.class);
  }

  @Override
  public EdgeType createEdgeType(final String typeName) {
    return buildEdgeType().withName(typeName).create();
  }

  @Override
  public EdgeType createEdgeType(final String typeName, final int buckets) {
    return buildEdgeType().withName(typeName).withTotalBuckets(buckets).create();
  }

  @Override
  public EdgeType createEdgeType(final String typeName, final int buckets, final int pageSize) {
    return buildEdgeType().withName(typeName).withTotalBuckets(buckets).withPageSize(pageSize).create();
  }

  @Override
  public EdgeType createEdgeType(final String typeName, final List<Bucket> buckets) {
    return buildEdgeType().withName(typeName).withBuckets(buckets).create();
  }

  @Override
  public EdgeType createEdgeType(final String typeName, final List<Bucket> buckets, final int pageSize) {
    return buildEdgeType().withName(typeName).withBuckets(buckets).withPageSize(pageSize).create();
  }

  @Override
  public EdgeType getOrCreateEdgeType(final String typeName) {
    return buildEdgeType().withName(typeName).withIgnoreIfExists(true).create();
  }

  @Override
  public EdgeType getOrCreateEdgeType(final String typeName, final int buckets) {
    return buildEdgeType().withName(typeName).withTotalBuckets(buckets).withIgnoreIfExists(true).create();
  }

  @Override
  public EdgeType getOrCreateEdgeType(final String typeName, final int buckets, final int pageSize) {
    return buildEdgeType().withName(typeName).withTotalBuckets(buckets).withPageSize(pageSize).withIgnoreIfExists(true).create();
  }

  @Override
  public TypeBuilder<EdgeType> buildEdgeType() {
    return new TypeBuilder<>(database, EdgeType.class);
  }

  @Override
  public TimeSeriesTypeBuilder buildTimeSeriesType() {
    return new TimeSeriesTypeBuilder(database);
  }

  private static String fullTextMetadataKey(final String typeName, final JSONArray properties) {
    final StringBuilder key = new StringBuilder(typeName);
    for (int i = 0; i < properties.length(); ++i)
      key.append('\0').append(properties.getString(i));
    return key.toString();
  }

  /**
   * Returns the one {@link FullTextIndexMetadata} every bucket sub-index of a logical full-text index must share: a
   * surviving wrapper's if there is one, else the first one this load read. A later bucket sub-index whose persisted
   * counters disagree with the first one's comes from a schema written while the copies were split, so none of them can
   * be trusted: the counters are invalidated and the first search rebuilds them from the live data, once.
   */
  private FullTextIndexMetadata shareFullTextMetadata(final String key, final FullTextIndexMetadata loaded,
      final Map<String, FullTextIndexMetadata> live, final Map<String, FullTextIndexMetadata> loadedSoFar) {
    final FullTextIndexMetadata survivor = live.get(key);
    if (survivor != null)
      return survivor;

    final FullTextIndexMetadata first = loadedSoFar.putIfAbsent(key, loaded);
    if (first == null)
      return loaded;

    if (first.isCountersValid() && (!loaded.isCountersValid() || loaded.getTotalDocs() != first.getTotalDocs()
        || loaded.getSumDocLength() != first.getSumDocLength())) {
      LogManager.instance().log(this, Level.INFO,
          "BM25 corpus counters of the full-text index on type '%s' %s disagree across its bucket indexes; they will be "
              + "recomputed on the first search", null, loaded.typeName, loaded.propertyNames);
      first.setCountersValid(false);
    }
    return first;
  }

  /**
   * Builds the storage engine of a TimeSeries type read from the schema and schedules its maintenance. A failure leaves
   * the type registered without an engine rather than dropping it from the schema (issue #6356).
   */
  private void openTimeSeriesEngine(final LocalTimeSeriesType tsType) {
    try {
      tsType.releaseDroppedSealedFiles();
      tsType.initEngine();
    } catch (final IOException | SchemaException e) {
      // A SchemaException is the name of a stored type that the files of its engine cannot be built on (LocalTimeSeriesType.checkValidName),
      // handled like the failure below.
      // Register the type anyway rather than letting it vanish from the schema (issue #6356): the
      // exception this catches means one derived file (a .ts.sealed most commonly, rebuildable under HA
      // by recompacting the replicated mutable pages) failed to open, not that the type or its mutable
      // data is gone. Registering it keeps the type VISIBLE - CHECK DATABASE already has a branch for
      // exactly this (DatabaseChecker#checkTimeSeries: "the storage engine is not initialised") that a
      // type missing from the schema map could never reach - and every read/write against it now fails
      // loudly through LocalTimeSeriesType#requireEngine() instead of the type silently reappearing empty
      // on the next write. Not registering it here is what issue #6356 reported: the database opened
      // cleanly with the type simply gone and nothing said why.
      tsType.markEngineUnavailable(e.getMessage());
      LogManager.instance().log(this, Level.SEVERE,
          "Error initializing TimeSeries engine for type '%s', the type is registered but its storage is "
              + "unavailable until this is resolved: %s", e, tsType.getName(), e.getMessage());
    }
    // Schedule automatic retention/downsampling if policies are defined. Kept OUTSIDE the try above and
    // behind its own catch: this can only run once the engine is actually available, and a scheduling
    // failure (the executor rejecting the task, e.g. mid-shutdown) is unrelated to whether the engine
    // itself works - it must not be mistaken for one and must not escape to the outer catch in this
    // method, which would abort every type the load has not reached yet for a reason that has nothing to
    // do with any of them.
    if (tsType.isEngineAvailable()) {
      try {
        getTimeSeriesMaintenanceScheduler().schedule(database, tsType);
      } catch (final RejectedExecutionException e) {
        LogManager.instance().log(this, Level.WARNING,
            "Could not schedule automatic TimeSeries maintenance for type '%s': %s", e, tsType.getName(), e.getMessage());
      }
    }
  }

  /**
   * Forgets the engines a {@link #load(ComponentFile.MODE, boolean, boolean)} deferred, for an open whose WAL replay failed: they
   * must not be built over a replay that did not finish (issue #9452).
   */
  public void discardDeferredTimeSeriesEngines() {
    timeSeriesEnginesAwaitingReplay = null;
  }

  /**
   * Builds the engines of the TimeSeries types a {@link #load(ComponentFile.MODE, boolean, boolean)} deferred, once the
   * WAL replay of the open is over (issue #9452). Before the replay the pages of a crashed database are whatever the
   * dead process had flushed, and an engine built on them acts on a past that the WAL is about to overwrite: the shard
   * repair took a compaction whose last step was committed but not flushed for an interrupted one and truncated its
   * sealed blocks, which the replay then followed by clearing the mutable pages that still held the same rows; the tag
   * dictionary loaded a map without the values interned since the last flush, and interned them again under new ids.
   */
  public void openDeferredTimeSeriesEngines() {
    final List<LocalTimeSeriesType> pending = timeSeriesEnginesAwaitingReplay;
    timeSeriesEnginesAwaitingReplay = null;
    if (pending != null)
      for (final LocalTimeSeriesType tsType : pending)
        try {
          openTimeSeriesEngine(tsType);
        } catch (final RuntimeException e) {
          // One type must not leave the ones after it without an engine: it stays registered and fails loudly, as a type whose
          // engine could not be opened does (issue #6356)
          tsType.markEngineUnavailable(e.toString());
          LogManager.instance().log(this, Level.SEVERE,
              "Error initializing TimeSeries engine for type '%s' after the recovery, the type is registered but its storage is "
                  + "unavailable until this is resolved: %s", e, tsType.getName(), e.getMessage());
        }
  }

  /**
   * Rebuilds the logical schema from {@code schema.json}.
   *
   * @return {@code false} when the file could not be read into a schema (issue #8230). The failure is logged and the
   * schema is left as far as it got, which is what a caller with nothing to protect goes on with; a load with a
   * previous generation to protect must not publish it, see {@link #mustKeepPreviousGeneration()}.
   */
  protected synchronized boolean readConfiguration() {
    // The graph this rebuild produces goes into the map typeMap() resolves to, which for a load in flight is the
    // staged one - so the published graph is neither emptied nor mutated here, and the TimeSeries types it holds
    // are closed by commitStagedPublication() once the replacement is live rather than before it exists (issue
    // #7961). A readConfiguration() outside a staging window still writes straight into the live map and is
    // responsible for its own tear-down, which is what the arm below does.
    //
    // That arm is unreachable today - both callers, load() and loadIncremental(), run inside a
    // beginStagedPublication()/endStagedPublication() bracket - and is kept for the same reason the setKeys
    // fallback in TransactionIndexContext.getIndexKeyLanes is: a third caller must not silently inherit the
    // staging assumption. It is NOT covered by a test, so anything relying on it needs to bring one.
    final Map<String, LocalDocumentType> graph = typeMap();
    if (graph == published.types()) {
      retireTimeSeriesTypesOf(graph);
      // the bucket maps describe the graph being emptied: rebuilt from the new one as it is assembled
      markBucketTypeMapsStale();
    }
    graph.clear();
    if (isStagingPublication())
      stagedBucketOwners.clear();

    readingThread = Thread.currentThread();
    loadedFromPreviousSchema = false;

    boolean saveConfiguration = false;
    boolean readable = true;
    // Whether the previous copy was read (or tried) already: it is then no way out of a failure, and is not offered as one
    boolean previousCopyTried = false;
    schemaReadFromPreviousCopy = false;
    unreadableSchema = null;
    // What the schema holds was accepted when it was defined, whatever the maximum length of a statement is now
    final long outerLength = StatementLengthLimit.allow(Long.MAX_VALUE);
    try {
      FailPoints.hit(FailPoints.SCHEMA_READING_CONFIGURATION);

      File file = new File(databasePath + File.separator + SCHEMA_FILE_NAME);
      final File prevFile = new File(databasePath + File.separator + SCHEMA_PREV_FILE_NAME);
      if (!file.exists() || file.length() == 0) {
        file = prevFile;
        if (!file.exists())
          return true;

        LogManager.instance().log(this, Level.WARNING, "Could not find schema file, loading the previous version saved");
        loadedFromPreviousSchema = true;
        previousCopyTried = true;
      }

      JSONObject root;
      try (final FileInputStream fis = new FileInputStream(file)) {
        final String fileContent = FileUtils.readStreamAsString(fis, encoding);
        root = parseSchemaJSON(fileContent);
        schemaReadFromPreviousCopy = file == prevFile;
      } catch (final Exception e) {
        // The primary schema.json is non-empty but unparseable: this is the classic "server killed in the middle of a
        // schema save" corruption (issue #1249). Fall back to the previous good copy saved in schema.prev.json instead
        // of letting the schema reset to empty (which would make every type/index disappear even though the records are
        // still on disk). Self-heal by flagging a rewrite so the next save restores a valid schema.json.
        if (file != prevFile && prevFile.exists() && prevFile.length() > 0) {
          LogManager.instance().log(this, Level.WARNING,
              "Schema file '%s' is corrupt (%s), loading the previous version saved in '%s'", null, file.getName(),
              e.getMessage(), prevFile.getName());
          previousCopyTried = true;
          try (final FileInputStream fis = new FileInputStream(prevFile)) {
            root = parseSchemaJSON(FileUtils.readStreamAsString(fis, encoding));
          }
          loadedFromPreviousSchema = true;
          schemaReadFromPreviousCopy = true;
          saveConfiguration = true;
        } else
          throw e;
      }

      if (root.names() == null || root.names().isEmpty())
        // EMPTY SCHEMA
        return true;

      versionSerial.set(root.has("schemaVersion") ? root.getLong("schemaVersion") : 0L);

      final JSONObject settings = root.getJSONObject("settings");

      if (settings.has("timeZone")) {
        timeZone = TimeZone.getTimeZone(settings.getString("timeZone"));
        zoneId = timeZone.toZoneId();
      } else if (settings.has("zoneId")) {
        zoneId = ZoneId.of(settings.getString("zoneId"));
        timeZone = TimeZone.getTimeZone(zoneId);
      }

      dateFormat = settings.getString("dateFormat");
      dateTimeFormat = settings.getString("dateTimeFormat");
      // A schema written before the setting existed comes from a release that stored the openCypher temporals as text
      legacyTemporalText = !TEMPORAL_STORAGE_NATIVE.equals(settings.getString(TEMPORAL_STORAGE_SETTING, TEMPORAL_STORAGE_TEXT));

      final JSONObject types = root.getJSONObject("types");

      final Map<String, String[]> parentTypes = new HashMap<>();

      final Map<String, JSONObject> orphanIndexes = new HashMap<>();
      // The index kind each orphan entry declared: the entry's own "type" is overwritten with the name of the owning type, which
      // the relinking pass reads, so the kind a refused definition is kept with is read here (issue #11568)
      final Map<String, String> orphanIndexKinds = new HashMap<>();

      for (final String typeName : types.keySet()) {
        final JSONObject schemaType = types.getJSONObject(typeName);

        final LocalDocumentType type;

        final String kind = (String) schemaType.get("type");
        type = switch (kind) {
          case "v" -> new LocalVertexType(this, typeName);
          case "e" -> new LocalEdgeType(this, typeName,
              !schemaType.has("bidirectional") || schemaType.getBoolean("bidirectional"),
              schemaType.getBoolean("lightweight", false), schemaType.getBoolean("unique", false));
          case "d" -> new LocalDocumentType(this, typeName);
          case "t" -> {
            final LocalTimeSeriesType tsType = new LocalTimeSeriesType(this, typeName);
            tsType.fromJSON(schemaType);
            // Not built here when the open has a WAL to replay (issue #9452): see openDeferredTimeSeriesEngines()
            if (timeSeriesEnginesAwaitingReplay != null)
              timeSeriesEnginesAwaitingReplay.add(tsType);
            else
              openTimeSeriesEngine(tsType);
            yield tsType;
          }
          case null, default -> throw new ConfigurationException("Type '" + kind + "' is not supported");
        };

        graph.put(typeName, type);

        final Set<String> aliases = !schemaType.isNull("aliases") ?
            new HashSet<>(schemaType.getJSONArray("aliases").toListOfStrings()) :
            Collections.emptySet();
        type.setAliases(aliases);

        final JSONArray schemaParent = schemaType.getJSONArray("parents");
        if (schemaParent != null) {
          // SAVE THE PARENT HIERARCHY FOR LATER
          final String[] parents = new String[schemaParent.length()];
          parentTypes.put(typeName, parents);
          for (int i = 0; i < schemaParent.length(); ++i)
            parents[i] = schemaParent.getString(i);
        }

        final JSONArray schemaBucket = schemaType.getJSONArray("buckets");
        if (schemaBucket != null) {
          for (int i = 0; i < schemaBucket.length(); ++i) {
            final Bucket bucket = lookupBucket(schemaBucket.getString(i));
            if (bucket == null) {
              LogManager.instance()
                  .log(this, Level.WARNING, "Cannot find bucket '%s' for type '%s', removing it from type configuration", null,
                      schemaBucket.getString(i), type);

              // GO BACK
              schemaBucket.remove(i);
              --i;

              saveConfiguration = true;
            } else
              type.addBucketInternal(bucket);
          }
        }

        // RESTORE THE primaryBucket -> externalBucket MAP BEFORE PROPERTIES ARE LOADED, SO THAT setExternal(true) ON A
        // PROPERTY DOES NOT TRY TO LAZY-CREATE BUCKETS THAT ALREADY EXIST. Always call restoreExternalBuckets
        // - even when the JSON has no externalBuckets key - so the name-based heuristic inside it can adopt
        // any orphan '<primary>_ext' files that exist on disk but were lost from the JSON (partial corruption,
        // migration from an older snapshot, etc.). Without that pass the affected buckets would default to
        // purpose=PRIMARY and our DML write guard would let users target them.
        final Map<String, String> primaryToExternal = new HashMap<>();
        if (schemaType.has("externalBuckets")) {
          final JSONObject extBuckets = schemaType.getJSONObject("externalBuckets");
          for (final String primaryName : extBuckets.keySet())
            primaryToExternal.put(primaryName, extBuckets.getString(primaryName));
        }
        type.restoreExternalBuckets(primaryToExternal);

        // built aside and published whole, so a reader of a type reloaded in place never sees its custom values cleared
        type.custom = schemaType.has("custom") ?
            Collections.unmodifiableMap(new HashMap<>(schemaType.getJSONObject("custom").toMap())) :
            Collections.emptyMap();
      }

      reserveIdsOfMissingExternalBuckets(root);

      // CREATE THE PROPERTIES AFTER ALL THE TYPES HAVE BEEN CREATED TO FIND ALL THE REFERENCES LINKED WITH `TO`
      for (final String typeName : types.keySet()) {
        final JSONObject schemaType = types.getJSONObject(typeName);
        final LocalDocumentType type = getType(typeName);
        if (schemaType.has("properties")) {
          final JSONObject schemaProperties = schemaType.getJSONObject("properties");
          if (schemaProperties != null) {
            for (final String propName : schemaProperties.keySet())
              restoreProperty(type, propName, schemaProperties.getJSONObject(propName));
          }
        }
      }

      // RESTORE THE INHERITANCE
      for (final Map.Entry<String, String[]> entry : parentTypes.entrySet()) {
        final LocalDocumentType type = getType(entry.getKey());
        for (final String p : entry.getValue()) {
          final LocalDocumentType parent = getType(p);
          // A schema saved with a cycle (issue #12028: a refused ALTER TYPE ... SUPERTYPE + used to leave it in memory, for the next schema
          // save to write) cannot be linked as written: every polymorphic walk would recurse until the stack overflows. The link that
          // would close the cycle is left out, so the database opens. The types are compared by identity: two types whose names differ
          // only by case are two types, and the link between them is no cycle
          if (parent.isSameOrSubTypeOf(type)) {
            LogManager.instance().log(this, Level.WARNING,
                "Type '%s' is declared a sub type of '%s', which is the type itself or already one of its sub types: the link is left out "
                    + "because a type hierarchy cannot have a cycle", type.getName(), parent.getName());
            continue;
          }
          type.addSuperType(parent, false);
        }
      }

      warnAboutTypesThatCannotHoldRecords(types.keySet());

      restoreManualIndexNames(root);

      // PARSE INDEXES. Warnings for indexes that are not yet present in {@code indexMap} are
      // deferred: the orphan-relinking pass below can match them by bucket prefix when index
      // files have been renamed (e.g. by LSM compaction). Logging upfront produces noisy
      // "Cannot find index" warnings for cases that are then silently relinked, which masks
      // the genuine cases where the file is truly missing (issue #4063).
      final Map<String, List<String>> deferredMissingIndexWarnings = new LinkedHashMap<>();
      final Map<String, Map<String, JSONObject>> unavailableIndexes = new HashMap<>();
      // The file names of the indexes left out because their persisted definition was refused (issue #11568): kept with the
      // unavailable ones, but no WAL replay can complete them, which is what hasUnavailableIndexCompletedSinceLoad() asks
      final Set<String> refusedIndexFiles = new HashSet<>();
      // The type that OWNS each bucket (issue #10093): an index is listed under the type that declares it, and its
      // sub-indexes on the buckets of the types below it are bound to the type that owns the bucket, as they are when created
      final Map<Integer, LocalDocumentType> ownerOfBucket = new HashMap<>();
      for (final LocalDocumentType t : graph.values())
        for (final Bucket b : t.getBuckets(false))
          ownerOfBucket.put(b.getFileId(), t);
      // The BM25 corpus counters of a full-text index are TYPE-wide, so every bucket sub-index of one logical index has to
      // share ONE FullTextIndexMetadata, as the creation path does. Building one per bucket sub-index here made each copy
      // count only its own bucket's inserts, ran the once-per-session stale check (a full type scan) once per bucket, and
      // left REBUILD INDEX ... statsOnly repairing only the first copy. Keyed by type and indexed properties: a type cannot
      // carry two full-text indexes on the same properties. The live map holds the metadata of the wrappers that survive
      // this load (loadIncremental keeps its untouched components), which a new sub-index must join rather than fork.
      final Map<String, FullTextIndexMetadata> liveFullTextMetadata = new HashMap<>();
      final Map<String, FullTextIndexMetadata> loadedFullTextMetadata = new HashMap<>();
      for (final String typeName : types.keySet()) {
        final JSONObject schemaType = types.getJSONObject(typeName);
        final JSONObject typeIndexesJSON = schemaType.getJSONObject("indexes");
        if (typeIndexesJSON != null) {
          final LocalDocumentType type = getType(typeName);

          final List<String> orderedIndexes = new ArrayList<>(typeIndexesJSON.keySet());
          orderedIndexes.sort(Comparator.naturalOrder());

          for (final String indexName : orderedIndexes)
            if (lookupIndexEntry(indexName, typeIndexesJSON.getJSONObject(indexName)) instanceof LSMTreeFullTextIndex ftIndex
                && ftIndex.getFullTextMetadata() != null)
              liveFullTextMetadata.putIfAbsent(
                  fullTextMetadataKey(typeName, typeIndexesJSON.getJSONObject(indexName).getJSONArray("properties")),
                  ftIndex.getFullTextMetadata());

          for (final String indexName : orderedIndexes) {
            final JSONObject indexJSON = typeIndexesJSON.getJSONObject(indexName);
            final boolean awaitingFill = indexJSON.getBoolean(AWAITING_FILL, false);
            // FILE names only: the logical name of an index that never compacted is the name of its first file, which a rebuild
            // in place stopped before deleting it leaves behind once the entry names the new file
            // only the open load's sweep reads it: loadIncremental (every applied schema entry on an HA follower) must not grow it
            if (!awaitingFill && !openLoadDone)
              indexEntriesReadAtLoad.add(indexName);

            final JSONArray schemaIndexProperties = indexJSON.getJSONArray("properties");
            final String[] properties = new String[schemaIndexProperties.length()];
            for (int i = 0; i < properties.length; ++i)
              properties[i] = schemaIndexProperties.getString(i);

            // The entry is keyed by the index's CURRENT file, which a compaction renames; an LSM index whose name no
            // longer matches its file carries the name it answers to as well (issue #9213). A component this load
            // built is still registered under its file name and gets that name back here; one an incremental load
            // left untouched is already registered under it.
            IndexInternal index = lookupIndexEntry(indexName, indexJSON);
            if (index != null)
              restoreLogicalIndexName(indexName, indexJSON.getString(LOGICAL_INDEX_NAME, null), index);
            final String registeredName = index != null ? index.getName() : indexName;

            if (index != null) {
              // Applying the persisted definition can refuse it: a value a hand-edited, corrupted or imported schema.json carries that
              // the creation path refuses (issue #11568), a reserved property name, an unknown enum constant. That refusal must cost
              // this index alone: escaping into the catch of this method it reported the whole schema as "reset" and left out every
              // index of every type the loop had not reached yet - an unrelated UNIQUE index included, which then enforced nothing.
              final IndexInternal loadedComponent = index;
              try {
                index.setMetadata(indexJSON);
                checkKeysOfDeclaredProperties(index, type, indexJSON);
                // Apply the user-supplied TypeIndex name (issue #4139) here so it works for every
                // index implementation (LSM, Hash, FullText, Geo, Sparse/Dense Vector). Each
                // {@code setMetadata(JSONObject)} differs across classes and we do not want to
                // duplicate this read in all of them; addIndexInternal below consults the metadata.
                if (indexJSON.has("typeIndexName"))
                  index.getMetadata().typeIndexName = indexJSON.getString("typeIndexName");

                if (indexJSON.has("type")) {
                  final String configuredIndexType = indexJSON.getString("type");

                  if (!index.getType().toString().equals(configuredIndexType)) {
                    if (configuredIndexType.equalsIgnoreCase(Schema.INDEX_TYPE.FULL_TEXT.toString())) {
                      // bucketId = -1 ("not set"): the bucket association is already established on the underlying index and read via
                      // its getAssociatedBucketId(); this metadata only carries the full-text/BM25 configuration, not the binding.
                      final FullTextIndexMetadata loadedMeta = new FullTextIndexMetadata(typeName, properties, -1);
                      loadedMeta.fromJSON(indexJSON);
                      // The bucket-level index JSON carries no "typeName" key, so fromJSON() above skipped the base-field
                      // read: take the collations and the manual TypeIndex name from the underlying definition, which
                      // setMetadata(indexJSON) has just populated. Without this the full-text metadata comes back from a
                      // restart missing both, and every site that carries the definition into a new index file through
                      // getMetadataForNewFile() loses them (issue #5742).
                      loadedMeta.inheritCommonSettingsFrom(index.getMetadata());
                      // Same reserved-name guard as the creation path, in case a hand-edited/restored schema reintroduced a property
                      // colliding with the query parser's default-field sentinel.
                      LSMTreeFullTextIndex.checkReservedPropertyNames(loadedMeta.propertyNames);
                      index = new LSMTreeFullTextIndex((LSMTreeIndex) index,
                          shareFullTextMetadata(fullTextMetadataKey(typeName, schemaIndexProperties), loadedMeta,
                              liveFullTextMetadata, loadedFullTextMetadata));
                      publishIndexDuringLoad(registeredName, index);
                    } else if (configuredIndexType.equalsIgnoreCase(Schema.INDEX_TYPE.GEOSPATIAL.toString())) {
                      final int precision = indexJSON.getInt("precision", GeoIndexMetadata.DEFAULT_PRECISION);
                      // A definition with no tokenization field predates the FRONTIER layout (#5478), so its entries are
                      // the full ancestor chain: reading it as anything else would make put/remove miss them.
                      index = new LSMTreeGeoIndex((LSMTreeIndex) index, precision, GeoIndexMetadata.readTokenization(indexJSON),
                          GeoIndexMetadata.readPlanar(indexJSON));
                      ((LSMTreeGeoIndex) index).setBoundedDetail(GeoIndexMetadata.readBoundedDetail(indexJSON));
                      publishIndexDuringLoad(registeredName, index);
                    } else if (configuredIndexType.equalsIgnoreCase(Schema.INDEX_TYPE.LSM_SPARSE_VECTOR.toString())) {
                      final LSMSparseVectorIndexMetadata sparseMeta = new LSMSparseVectorIndexMetadata(typeName, properties, -1);
                      sparseMeta.fromJSON(indexJSON);
                      // Same reason as the full-text branch above (issue #5742).
                      sparseMeta.inheritCommonSettingsFrom(index.getMetadata());
                      index = new LSMSparseVectorIndex((LSMTreeIndex) index, sparseMeta);
                      publishIndexDuringLoad(registeredName, index);
                    } else if (configuredIndexType.equalsIgnoreCase(Schema.INDEX_TYPE.COLUMNAR.toString())) {
                      final ColumnarIndexMetadata columnarMeta = new ColumnarIndexMetadata(typeName, properties, -1);
                      columnarMeta.fromJSON(indexJSON);
                      // Same reason as the full-text branch above (issue #5742).
                      columnarMeta.inheritCommonSettingsFrom(index.getMetadata());
                      final ColumnarIndex columnarIndex = new ColumnarIndex((LSMTreeIndex) index, columnarMeta);
                      database.getColumnarIndexManager().register(columnarIndex);
                      index = columnarIndex;
                      publishIndexDuringLoad(registeredName, index);
                    } else {
                      orphanIndexes.put(indexName, indexJSON);
                      orphanIndexKinds.put(indexName, indexJSON.getString("type", null));
                      indexJSON.put("type", typeName);
                      LogManager.instance()
                          .log(this, Level.WARNING, "Index '%s' of type %s is different from definition %s. Ignoring it",//
                              index.getName(), index.getType(), configuredIndexType);
                      continue;
                    }
                  }
                }
              } catch (final RuntimeException e) {
                leaveOutRefusedIndexDefinition(typeName, indexName, registeredName, loadedComponent, indexJSON, e, unavailableIndexes,
                    refusedIndexFiles);
                continue;
              }

              final String bucketName = indexJSON.getString("bucket");
              final Bucket bucket = lookupBucket(bucketName);
              if (bucket == null) {
                // Orphans stay keyed by the FILE name, like the schema entry: the relinking pass below matches them to a
                // bucket by that name's "<bucketName>_" prefix, which a restored logical name need not share.
                orphanIndexes.put(indexName, indexJSON);
                orphanIndexKinds.put(indexName, indexJSON.getString("type", null));
                indexJSON.put("type", typeName);
                LogManager.instance()
                    .log(this, Level.WARNING, "Cannot find bucket '%s' defined in index '%s'. Ignoring it", null, bucketName,
                        index.getName());
              } else if (awaitingFill) {
                // Created by a REBUILD INDEX that stopped before filling it: bound, it would make its type index look complete
                // with no entry for the records of its bucket. Left out instead, and its file goes with the other leftovers
                // (sweepOrphanBucketIndexFiles): the type index reopens incomplete, reported as not valid, until REBUILD INDEX
                // runs again
                LogManager.instance().log(this, Level.WARNING,
                    "Index '%s' of bucket '%s' was created by a REBUILD INDEX that stopped before filling it: it is left out",
                    null, index.getName(), bucketName);
                saveConfiguration = true;
              } else {
                addLoadedIndex(type, ownerOfBucket, index, bucket.getFileId(), properties);
                reportUpgradeWarning(index, typeName, properties);
              }

            } else if (database.getFileManager().getFileByComponentName(indexName) != null) {
              // The file is there, but its load was refused for a missing header page (issue #10046): the index cannot
              // serve, and queries scan instead. Its definition is KEPT, unlike a missing file's below: dropping it from
              // the schema would lose a user index for good (#4743), where the file may yet be completed - an HA entry
              // still to apply writes its header - or the index rebuilt from this very definition.
              unavailableIndexes.computeIfAbsent(typeName, k -> new TreeMap<>()).put(indexName, indexJSON.copy());
              LogManager.instance().log(this, Level.SEVERE,
                  "Index '%s' of type '%s' on %s is unavailable: its file has no header page. Queries on the type scan instead of "
                      + "using it.%s Its definition is kept until the file is complete or the index is rebuilt with "
                      + "'REBUILD INDEX `%s`' or 'CHECK DATABASE FIX'", null, indexName, typeName, schemaIndexProperties,
                  indexJSON.getBoolean("unique", false) ? " Its UNIQUE constraint is NOT enforced meanwhile." : "", indexName);
            } else {
              orphanIndexes.put(indexName, indexJSON);
              orphanIndexKinds.put(indexName, indexJSON.getString("type", null));
              indexJSON.put("type", typeName);
              deferredMissingIndexWarnings.computeIfAbsent(typeName, k -> new ArrayList<>()).add(indexName);
            }
          }
        }
      }

      // ASSOCIATE ORPHAN INDEXES. Bucket-prefix matching reattaches orphans to indexes already
      // present in {@code indexMap} under a different (renamed) name. When this succeeds, the
      // earlier "missing" entry must be dropped from {@code deferredMissingIndexWarnings} so we
      // do not emit a misleading warning at the end of this method.
      final Set<String> relinkedOrphanNames = new HashSet<>();
      boolean completed = false;
      while (!completed) {
        completed = true;
        for (final IndexInternal index : indexesDuringLoad()) {
          if (index.getTypeName() == null) {
            final String indexName = index.getName();

            // A type-less index is USUALLY a bucket sub-index whose schema entry could not be matched by name, and
            // those are always named "<bucketName>_<timestamp>". A MANUAL index is type-less too and is named by the
            // caller, so it can carry no underscore at all - and lastIndexOf then returned -1, making this substring
            // raise StringIndexOutOfBoundsException. That exception escaped into this method's own catch, reported as
            // "Error on loading schema. The schema will be reset". The types are already parsed by this point and
            // survive, which is what hid it: what a database merely CONTAINING such an index silently lost on every
            // open was everything the loader had not reached yet - the bucket selection strategies, the triggers, the
            // materialized views and continuous aggregates, the function libraries, the extensions, and the
            // compaction file-migration map WAL recovery redirects through (issue #5780). Nothing to relink here.
            final int pos = indexName.lastIndexOf("_");
            if (pos < 1)
              continue;

            final String bucketName = indexName.substring(0, pos);
            final Bucket bucket = lookupBucket(bucketName);
            if (bucket != null) {
              for (final Map.Entry<String, JSONObject> entry : orphanIndexes.entrySet()) {
                // Same guard as above, for the same reason: these keys are persisted schema entries, so a hand-edited
                // or restored schema.json is enough to put a name with no underscore here.
                final int pos2 = entry.getKey().lastIndexOf("_");
                if (pos2 < 1)
                  continue;

                final String bucketNameIndex = entry.getKey().substring(0, pos2);

                if (bucketName.equals(bucketNameIndex)) {
                  final LocalDocumentType type = graph.get(entry.getValue().getString("type"));
                  if (type != null) {
                    final JSONArray schemaIndexProperties = entry.getValue().getJSONArray("properties");

                    final String[] properties = new String[schemaIndexProperties.length()];
                    for (int i = 0; i < properties.length; ++i)
                      properties[i] = schemaIndexProperties.getString(i);

                    try {
                      final NULL_STRATEGY nullStrategy = entry.getValue().has("nullStrategy") ?
                          NULL_STRATEGY.valueOf(entry.getValue().getString("nullStrategy")) :
                          NULL_STRATEGY.ERROR;

                      index.setNullStrategy(nullStrategy);
                      // Apply the persisted definition, exactly as the by-name path above does. An LSM-tree index
                      // carries its key types in its own file header and survives without this, but an index whose
                      // whole definition lives in schema.json - a vector index with its dimensions, similarity and
                      // quantization - comes up empty when its file is relinked under a new name after a compaction:
                      // with dimensions still 0 the component skips loading its vectors at the end of this load.
                      // The entry names the type where the by-name path above read the kind of the index (the orphan pass replaced it): the
                      // kind it declared is given back for this call, or an LSM_TREE index an older build wrote would read as another kind
                      // and lose the keys it holds under their old spelling (issues #12160 and #12233)
                      final String declaredKind = orphanIndexKinds.get(entry.getKey());
                      final JSONObject definition =
                          declaredKind != null ? entry.getValue().copy().put("type", declaredKind) : entry.getValue();
                      index.setMetadata(definition);
                      checkKeysOfDeclaredProperties(index, type, definition);
                    } catch (final RuntimeException e) {
                      // Refused like on the by-name path above (issue #11568), and left out the same way. The definition is kept
                      // with the index kind it declared, not the component's: a full-text index relinks as its LSM-tree file.
                      // Leaving out drops the component from the load's index map, so this pass starts over.
                      final String kind = orphanIndexKinds.get(entry.getKey());
                      final JSONObject definition = entry.getValue().copy().put("type", kind != null ? kind : index.getType().name());
                      leaveOutRefusedIndexDefinition(type.getName(), entry.getKey(), indexName, index, definition, e,
                          unavailableIndexes, refusedIndexFiles);
                      relinkedOrphanNames.add(entry.getKey());
                      orphanIndexes.remove(entry.getKey());
                      completed = false;
                      break;
                    }
                    // Carry the manual TypeIndex name (issue #4139) onto the metadata for the
                    // orphan-relinking path too. addIndexInternal reads this when minting the
                    // TypeIndex; without this hop, an index file renamed by compaction loses its
                    // user-supplied name on the next reload.
                    if (entry.getValue().has("typeIndexName"))
                      index.getMetadata().typeIndexName = entry.getValue().getString("typeIndexName");
                    addLoadedIndex(type, ownerOfBucket, index, bucket.getFileId(), properties);
                    LogManager.instance()
                        .log(this, Level.FINE, "Relinked orphan index '%s' to type '%s'", null, indexName, type.getName());
                    relinkedOrphanNames.add(entry.getKey());
                    saveConfiguration = true;
                    completed = false;
                    break;
                  }
                }
              }

              if (!completed)
                break;
            }
          }
        }
      }

      // Emit warnings only for indexes that the orphan-relinking pass could not reattach. The
      // orphan reference is dropped from the in-memory schema (no addIndexInternal call), so the
      // next saveConfiguration() will rewrite schema.json without it - mark the schema dirty so
      // we self-heal: subsequent loads do not repeat the same warning forever (#4083 follow-up
      // reported by mdre on 2026-05-07; an HA follower whose SCHEMA_ENTRY apply produced an
      // unrelinkable index reference would log "Cannot find indexes [...]" on every later
      // SCHEMA_ENTRY apply because applySchemaEntry calls load() each time and the persisted
      // schema.json kept the dangling reference).
      unavailableIndexDefinitions = unavailableIndexes.isEmpty() ? Map.of() : unavailableIndexes;
      refusedIndexDefinitionFiles = refusedIndexFiles.isEmpty() ? Set.of() : refusedIndexFiles;

      for (final Map.Entry<String, List<String>> entry : deferredMissingIndexWarnings.entrySet()) {
        final List<String> stillMissing = new ArrayList<>(entry.getValue().size());
        for (final String n : entry.getValue())
          if (!relinkedOrphanNames.contains(n))
            stillMissing.add(n);
        if (!stillMissing.isEmpty()) {
          LogManager.instance()
              .log(this, Level.WARNING, "Cannot find indexes %s defined in type '%s'. Ignoring them", null, stillMissing,
                  entry.getKey());
          saveConfiguration = true;
        }
      }

      reportIncompleteTypeIndexes(graph);

      // SET THE BUCKET STRATEGY AFTER THE INDEXES BECAUSE SOME OF THEM REQUIRE INDEXES (LIKE THE PARTITIONED)
      for (final String typeName : types.keySet()) {
        final JSONObject schemaType = types.getJSONObject(typeName);
        if (schemaType.has("bucketSelectionStrategy")) {
          final JSONObject bucketSelectionStrategy = schemaType.getJSONObject("bucketSelectionStrategy");

          final Object[] properties = bucketSelectionStrategy.has("properties") ?
              bucketSelectionStrategy.getJSONArray("properties").toList().toArray() :
              new Object[0];

          final DocumentType type = getType(typeName);
          try {
            type.setBucketSelectionStrategy(bucketSelectionStrategy.getString("name"), properties);
          } catch (final Exception e) {
            // One type's strategy must not take the rest of the load down with it (issue #5637). This block sits
            // near the end of readConfiguration, so an exception escaping here aborts every remaining type's
            // strategy AND everything the loader has not reached yet - triggers, function libraries, extensions,
            // and the compaction file-migration map WAL recovery redirects through - while the outer catch reports
            // the whole schema as "reset". The type stays on its default round-robin strategy, which loses the
            // partition pruning but leaves a database that opens and says why.
            //
            // The catch has to be broad to give that guarantee, so the LEVEL carries what the type cannot: a
            // SchemaException or IllegalArgumentException is the strategy declining to be restored - an
            // unresolvable implementation class, a configuration the suitability check refuses - which is a
            // property of this database and worth a WARNING. Anything else reaching here is a fault in the bind
            // path itself, and would otherwise be indistinguishable from an expected refusal in the log of a
            // database that opens successfully.
            // IllegalArgumentException is listed alongside SchemaException for the strategies this engine does not
            // ship: a custom BucketSelectionStrategy named by class in schema.json runs its own setType() here, and
            // rejecting the type it is handed is what that exception is for. The engine's own strategies no longer
            // raise it from the bind path - that is the change this issue made - so on a stock database only the
            // SchemaException arm fires.
            final boolean expected = e instanceof SchemaException || e instanceof IllegalArgumentException;
            LogManager.instance().log(this, expected ? Level.WARNING : Level.SEVERE,
                "Cannot restore the '%s' bucket selection strategy on type '%s': %s. The type falls back to `%s`",
                // Falling back to toString() because the failures this catch is broad enough to reach include the
                // ones that carry no message - an NPE most of all - and "...: null" names neither what went wrong
                // nor where, on the one line an operator is likely to read.
                e, bucketSelectionStrategy.getString("name"), typeName,
                e.getMessage() != null ? e.getMessage() : e.toString(), RoundRobinBucketSelectionStrategy.NAME);
          }
        }
        // Restore the persisted needsRepartition flag AFTER the strategy is set. We always force
        // the flag to the persisted value (true OR false), because {@link
        // LocalDocumentType#setBucketSelectionStrategy} can itself flip the flag to true when
        // it sees a strategy shape change with records present - which is exactly the picture
        // during load (default round-robin -> persisted partitioned, with records on disk). The
        // persisted value wins: if the previous run cleared the flag via REBUILD TYPE WITH
        // repartition, that cleared state must survive the restart.
        final DocumentType type = getType(typeName);
        if (type instanceof LocalDocumentType ldt) {
          final boolean persisted = schemaType.has("needsRepartition") && schemaType.getBoolean("needsRepartition");
          ldt.setNeedsRepartition(persisted);
        }
      }

      reportUnenforcedLightweightConstraints(types.keySet());

      if (saveConfiguration)
        saveConfiguration();

      // The five members that live beside "types" in the schema object: triggers, materialized views, continuous
      // aggregates, function libraries and extensions. Restored through the same method any other reader of a
      // schema object uses, so a second reader cannot come back with a subset of them (issue #7886).
      restoreSchemaMembersFromJSON(root, SchemaMemberSource.SCHEMA_FILE);

      // Restore compaction file-migration map so WAL recovery can redirect or safely skip
      // pages that reference old (pre-compaction) file IDs.
      // Staged with the five members above (issue #8230): applied at the barrier, and dropped with them on an abort.
      final Map<Integer, Integer> migratedTarget =
          isStagingPublication() && stagedMembers != null ? stagedMembers.migratedFileIds : migratedFileIds;
      migratedTarget.clear();
      if (root.has("migratedFileIds") && !root.isNull("migratedFileIds")) {
        final JSONObject migratedJSON = root.getJSONObject("migratedFileIds");
        for (final String key : migratedJSON.keySet())
          migratedTarget.put(Integer.parseInt(key), migratedJSON.getInt(key));
      }

      // Staged like the map above
      final Map<Integer, Set<String>> formerTarget =
          isStagingPublication() && stagedMembers != null ? stagedMembers.formerFileNames : formerFileNames;
      formerTarget.clear();
      if (root.has(FORMER_FILE_NAMES) && !root.isNull(FORMER_FILE_NAMES)) {
        final JSONObject formerJSON = root.getJSONObject(FORMER_FILE_NAMES);
        for (final String key : formerJSON.keySet()) {
          final JSONArray names = formerJSON.getJSONArray(key);
          final Set<String> former = ConcurrentHashMap.newKeySet();
          for (int i = 0; i < names.length(); i++)
            former.add(names.getString(i));
          formerTarget.put(Integer.parseInt(key), former);
        }
      }

      // The files on disk rebuild the id slots, so the ids of the highest files dropped before are free again unless the
      // schema says they were used (issue #11240)
      database.getFileManager().reserveFileIdsBelow(root.getInt(NEXT_FILE_ID, 0));

      recordExternalBucketDirectories();

    } catch (final Exception e) {
      readable = false;
      // What the load that asked reports to the operator. The previous copy is offered only when it reads back as a schema document
      unreadableSchema = new UnreadableSchema(e, !previousCopyTried && isWholeSchema(getPreviousSchemaCopyFile()));
      final boolean previousGenerationStays = mustKeepPreviousGeneration();
      LogManager.instance().log(this, Level.SEVERE, "Error on loading schema. %s", e,
          previousGenerationStays ? "The previous schema stays in place" : "The database is not opened");
      // With nothing published, the maintenance the types read before the failure scheduled has no schema left to serve
      if (!previousGenerationStays)
        shutdownTimeSeriesMaintenance();
    } finally {
      StatementLengthLimit.restore(outerLength);
      readingThread = null;
      loadInRamCompleted = true;

      // Never over a schema file that could not be read: what is in memory is the fragment that got as far as the
      // error, and writing it out would destroy the file the operator has to fix (issue #8230).
      if (dirtyGeneration.get() > savedGeneration && readable)
        saveConfiguration();

      // NO WRITER CHECK (issue #13696): EVERY CALLER (load(), loadIncremental()) RUNS INSIDE A STAGED PUBLICATION, SO ON THIS
      // THREAD THE REBUILD FILLS THE STAGED MAPS THE LOAD PUBLISHES WITH ITS GRAPH, NOT THE PUBLISHED ONES A FRAME COULD OWN
      rebuildBucketTypeMap();
      readStatisticsFile();
    }
    return readable;
  }

  /**
   * Whether a schema file that could not be read leaves a published generation in place (issue #8230): true when there is one
   * to protect. It decides what the load that stopped reports; every load stops on a schema file that could not be read, the
   * first open of a database included, which used to go on with an empty schema.
   */
  private boolean mustKeepPreviousGeneration() {
    return isStagingPublication() && !published.types().isEmpty();
  }

  /**
   * Why the last {@link #readConfiguration()} could not read the schema, and whether {@code schema.prev.json} is on offer as the
   * way out: it is not when it was read already, or when it does not read back as a schema document.
   */
  private record UnreadableSchema(Exception cause, boolean previousCopyOffered) {
  }

  /**
   * The failure of a load that could not read {@code schema.json} and has no published generation to leave in place: the
   * database is not opened. It says where the previous version of the schema is, when there is one, and what to do with it.
   */
  private DatabaseMetadataException unreadableSchemaFailure() {
    final UnreadableSchema failure = unreadableSchema;
    final Exception cause = failure != null ? failure.cause() : null;

    final StringBuilder message = new StringBuilder("Cannot load the schema of database '").append(database.getName())
        .append("': the file '").append(configurationFile).append("' cannot be read");
    if (cause != null) {
      message.append(" (").append(cause.getMessage());
      if (cause.getCause() != null && cause.getCause().getMessage() != null)
        message.append(": ").append(cause.getCause().getMessage());
      message.append(')');
    }
    message.append(". ");

    if (failure != null && failure.previousCopyOffered())
      message.append("The previous version of the schema in '").append(getPreviousSchemaCopyFile())
          .append("' can be used instead: close the database, keep a copy of '").append(SCHEMA_FILE_NAME).append("', copy '")
          .append(SCHEMA_PREV_FILE_NAME).append("' over it and open the database again. It is read with the same checks, and the open "
              + "reports why if it cannot be read either");
    else
      message.append("There is no usable previous version of the schema ('").append(SCHEMA_PREV_FILE_NAME).append("')");

    return new DatabaseMetadataException(message.toString(), cause);
  }

  /**
   * Parses a schema document ({@code schema.json}, {@code schema.prev.json}, or the document a replica receives) with the nesting
   * limit of {@link #SCHEMA_JSON_NESTING_LIMIT}: the document is written without one, so a value of a user nested past the default
   * of the JSON library would otherwise make a file the engine itself wrote unreadable.
   */
  public static JSONObject parseSchemaJSON(final String schema) {
    return new JSONObject(schema, SCHEMA_JSON_NESTING_LIMIT);
  }

  /**
   * Where a schema object handed to {@link #restoreSchemaMembersFromJSON} came from. One argument rather than two
   * booleans, because the two decisions it settles - replace or merge, and trusted or not - are never independent:
   * every combination other than these two is incoherent.
   */
  public enum SchemaMemberSource {
    /**
     * The database's own {@code schema.json}. Trusted: it records what this database already had installed, so
     * nothing in it is an escalation, and refusing a member here would make the database unopenable. Replaces.
     */
    SCHEMA_FILE,

    /**
     * A file handed to the engine from outside - a JSONL export being restored. Merges, and a member that is
     * arbitrary host code has to earn the same permission creating it by hand would need: a {@code JAVASCRIPT} or
     * {@code JAVA} trigger fires with the engine's privileges, so {@code createTrigger} gates it on
     * {@code UPDATE_SECURITY} rather than {@code UPDATE_SCHEMA} (GHSA-38pf-6hp2-pxww), and a {@code js} function
     * library is host code a later {@code SELECT} can invoke, which {@code DefineFunctionStatement} gates the same
     * way (GHSA-vwjc-v7x7-cm6g). Restoring either from a file without that gate would hand the escalation back
     * through the file (found in review of PR #7943).
     * <p>
     * Defence in depth rather than the only gate: {@code IMPORT DATABASE} itself already requires
     * {@code UPDATE_SECURITY}. The check belongs here too, at the layer that actually installs the code, because
     * that is the layer every route into a restore passes through.
     */
    IMPORTED_FILE
  }

  /**
   * Restores the schema-level members a schema object carries beside {@code "types"}: triggers, materialized views,
   * continuous aggregates, user-defined function libraries and module extensions.
   * <p>
   * Extracted so that every reader of a {@link #toJSON()} object restores the same set. It was inline in the
   * schema-file loader and nowhere else, so the JSONL importer - which reads the very object the JSONL exporter
   * writes - read only {@code settings} and {@code types} out of it: a database restored from a JSONL export came
   * back with no triggers, no materialized views, no continuous aggregates, no {@code DEFINE FUNCTION} libraries and
   * no extension configuration, with no warning and an import that reported success (issue #7886).
   * <p>
   * Every member is restored under its own {@code try}: one that cannot be recreated is logged and counted, and the
   * rest still land. Aborting is the wrong trade in both callers - on open it would reset a schema over one bad
   * trigger, and on import it would discard a restore that has already rebuilt every type.
   * <p>
   * The caller MUST have registered the types first: a trigger binds to a type by name, and a materialized view to
   * its backing type and its sources.
   *
   * @param root   the schema object, as written by {@link #toJSON()}. Members it does not carry are left alone (or
   *               cleared, see {@link SchemaMemberSource}); none of the five is mandatory.
   * @param source where that object came from, which settles both whether to replace or merge and whether the
   *               members in it are privileged to install themselves. See {@link SchemaMemberSource}.
   *
   * @return how many members could not be restored, for a caller that reports warnings
   */
  public int restoreSchemaMembersFromJSON(final JSONObject root, final SchemaMemberSource source) {
    if (source == SchemaMemberSource.SCHEMA_FILE)
      // The database's own schema.json being read back: what it names is already this node's (and, under HA, the
      // cluster's) state, so there is nothing to publish. Its one caller is the schema-file loader, which already
      // holds this schema's monitor
      return restoreSchemaMembersFromJSONLocked(root, source);

    // Every member of a file handed to the engine is a schema object, exactly as when it is created by hand, so the schema
    // permission is asked before any of them is installed: a principal narrowed to leave the schema as it found it (or one that
    // never had the permission) gets the members of a file refused as it gets each of them refused one by one. The members of host
    // code are asked UPDATE_SECURITY on top of this, one by one, below
    database.checkPermissionsOnDatabase(SecurityDatabaseUser.DATABASE_ACCESS.UPDATE_SCHEMA);

    // Issue #9764: an imported file is a schema change, so it runs inside a schema recording session, which saves the
    // schema and, under Raft HA, ships it as a SCHEMA_ENTRY. A bare saveConfiguration() reached this node's schema.json
    // only, and the followers never got the triggers, views, aggregates and function libraries.
    //
    // THE FRAME IS ENTERED BEFORE THE MONITOR IS TAKEN (#7457): entering it waits for the database write lock, and a
    // thread holding the monitor while waiting for that lock deadlocks against any DDL that is saving.
    //
    // A FAILURE IS RETHROWN AFTER THE FRAME, NOT THROUGH IT, as in bulkChange(). The members restored before it are
    // installed and no schema rollback exists; failing the frame would keep them on this node only. Closing it normally
    // saves and ships that prefix, so every node holds the same thing, and the caller still sees the failure.
    final RuntimeException[] failure = new RuntimeException[1];
    final Integer failures = recordFileChanges(() -> {
      try {
        return restoreSchemaMembersFromJSONLocked(root, source);
      } catch (final RuntimeException e) {
        failure[0] = e;
        return null;
      }
    }, () -> growthOfSchemaMembers(root));

    if (failure[0] != null)
      throw failure[0];

    // Null only when the callback failed, which threw just above
    return failures;
  }

  /** What the members {@link #restoreSchemaMembersFromJSON} installs from a file add to the schema document, net of what they replace. */
  private long growthOfSchemaMembers(final JSONObject root) {
    return growthOfMembers(root, "triggers", name -> triggers.get(name) instanceof TriggerImpl trigger ? trigger.toJSON() : null)
        + growthOfMembers(root, "materializedViews", name -> materializedViews.get(name) instanceof MaterializedViewImpl view ?
        view.toJSON() :
        null) + growthOfMembers(root, "continuousAggregates",
        name -> continuousAggregates.get(name) instanceof ContinuousAggregateImpl aggregate ? aggregate.toJSON() : null)
        + growthOfMembers(root, "functions", name -> functionLibraries.get(name) instanceof FunctionLibraryDefinition<?> library
        && library.getLanguage() != null ? library.toJSON() : null) + growthOfMembers(root, "extensions", name -> extensions.get(name));
  }

  /** Whether an extension describes the database it was written by, so that the import of a file leaves it out. */
  private static boolean isExtensionNotImported(final String name) {
    return PENDING_INDEX_REBUILD.equals(name) || DatabaseLinkTable.EXTENSION.equals(name);
  }

  /** @param replaced answers the definition a member of the same name replaces, or {@code null} when there is none */
  private static long growthOfMembers(final JSONObject root, final String member, final Function<String, JSONObject> replaced) {
    final JSONObject incoming = root.getJSONObject(member, null);
    if (incoming == null)
      return 0L;
    long growth = SchemaValueSize.of(member);
    for (final String name : incoming.keySet())
      if (!"extensions".equals(member) || !isExtensionNotImported(name))
        growth += SchemaValueSize.ofEntry(name, incoming.get(name)) - SchemaValueSize.ofEntry(name, replaced.apply(name));
    return growth;
  }

  /** Said once for each of them, not at every reload of the schema. */
  private void warnAboutMissingCreator(final String kind, final String name, final String creator, final String whatRuns) {
    if (!CreatorScope.isRecorded(creator) && database.getSecurity() != null && reportedWithoutCreator.add(kind + " " + name))
      LogManager.instance().log(this, Level.WARNING,
          "%s '%s' of database '%s' has no creator recorded (created by an earlier version, or by the server itself), so %s. "
              + "Drop it and create it again to record one", null, kind, name, database.getName(), whatRuns);
  }

  private synchronized int restoreSchemaMembersFromJSONLocked(final JSONObject root, final SchemaMemberSource source) {
    // The schema file IS the database's own state: what it names is already installed, so re-reading it replaces
    // rather than merges. An imported file is a second database's state arriving into a live one, which keeps
    // whatever the export did not name.
    final boolean replaceExisting = source == SchemaMemberSource.SCHEMA_FILE;

    // A schema-file read inside a load's staging window restores into staged copies and installs nothing: the
    // previous generation's members, listeners and refresh resources stay exactly as they are until
    // publishStagedMembers() runs at the barrier, so a load that aborts has touched none of them (issue #8230).
    final StagedMembers stage = replaceExisting && isStagingPublication() ? stagedMembers : null;
    if (stage != null)
      stage.restored = true;
    final Map<String, Trigger> triggerTarget = stage != null ? stage.triggers : triggers;
    final Map<String, MaterializedViewImpl> viewTarget = stage != null ? stage.materializedViews : materializedViews;
    final Map<String, ContinuousAggregateImpl> aggregateTarget =
        stage != null ? stage.continuousAggregates : continuousAggregates;
    final Map<String, FunctionLibraryDefinition> libraryTarget =
        stage != null ? stage.functionLibraries : functionLibraries;
    final Map<String, JSONObject> extensionTarget = stage != null ? stage.extensions : new LinkedHashMap<>(extensions);

    int failures = 0;

    // LOAD TRIGGERS
    // Dropped and repopulated on a schema-file read, the way the four members below already were. A bare
    // triggers.clear() would NOT have been the equivalent and is why this was left out when the blocks sat inline:
    // a trigger owns a listener adapter registered on its type's event registry, so forgetting the map entry
    // without unregistering leaves the trigger FIRING while invisible to the schema. dropTrigger() pairs the two,
    // and so does this. Without it a trigger deleted from schema.json by hand survived a reload, while the same
    // edit to a materialized view or an extension took effect.
    if (replaceExisting) {
      if (stage == null)
        for (final String triggerName : new ArrayList<>(triggers.keySet()))
          unregisterTriggerListener(triggerName);
      triggerTarget.clear();
    }
    if (root.has("triggers")) {
      final JSONObject triggersJSON = root.getJSONObject("triggers");
      for (final String triggerName : triggersJSON.keySet()) {
        final JSONObject triggerJSON = triggersJSON.getJSONObject(triggerName);
        try {
          TriggerImpl trigger = TriggerImpl.fromJSON(triggerJSON);
          if (!replaceExisting)
            // As for a view below: whoever imports a file creates what is in it
            trigger.setCreator(CreatorScope.current(database));

          // ARBITRARY HOST CODE ARRIVING IN A FILE EARNS THE PERMISSION IT WOULD HAVE EARNED AT THE KEYBOARD.
          // createTrigger() gates a JAVASCRIPT or JAVA trigger on UPDATE_SECURITY and not UPDATE_SCHEMA for the
          // reason written there - the executor binds the real database into the script, so the trigger can mint a
          // server admin (GHSA-38pf-6hp2-pxww). Running an import needs only UPDATE_SCHEMA, so restoring one of
          // these without the gate would hand that escalation straight back through a JSONL file. Refused per
          // trigger and counted, not thrown: the rest of the restore is legitimate and has already landed.
          if (source == SchemaMemberSource.IMPORTED_FILE
              && (trigger.getActionType() == Trigger.ActionType.JAVASCRIPT
              || trigger.getActionType() == Trigger.ActionType.JAVA)) {
            try {
              database.checkPermissionsOnDatabase(SecurityDatabaseUser.DATABASE_ACCESS.UPDATE_SECURITY);
            } catch (final SecurityException e) {
              ++failures;
              LogManager.instance().log(this, Level.SEVERE,
                  "Refused trigger '%s' from the imported schema: a %s trigger runs with the engine's own "
                      + "privileges, so installing one requires security-admin (UPDATE_SECURITY) and not merely "
                      + "UPDATE_SCHEMA. Everything else in the import is unaffected", null, triggerName,
                  trigger.getActionType());
              continue;
            }
          }

          // CHECKED BEFORE THE MAP IS TOUCHED. Putting first and warning after left an entry no listener backed,
          // which saveConfiguration() then wrote to schema.json: the name stayed occupied, so createTrigger()
          // refused a later valid definition of it, and on the merge path a live, correctly registered trigger of
          // that name was replaced by one that could never fire.
          if (!existsType(trigger.getTypeName())) {
            ++failures;
            LogManager.instance().log(this, Level.WARNING,
                "Cannot register trigger '%s' because type '%s' does not exist",
                null, triggerName, trigger.getTypeName());

            // Recorded only when the name is free, which on the replace path it always is - the sweep above just
            // emptied the map - so a trigger whose type is merely absent right now keeps its definition across the
            // reload instead of being silently dropped from the schema on the next save.
            if (!triggerTarget.containsKey(trigger.getName()))
              triggerTarget.put(trigger.getName(), trigger);
            continue;
          }

          // A schema written before #10750 can name the type by an alias: the trigger registered and saved below is the one bound
          // to the type's own name, so the next save repairs the file
          trigger = bindToTypeName(trigger);
          warnAboutMissingCreator(trigger.getActionType() + " trigger", triggerName, trigger.getCreator(),
              "its body runs as whoever fires it");

          // A trigger of this name already installed is being REPLACED by this one, not joined by it - the map
          // holds one entry per name either way. The sweep above covers that on the replace path; on the MERGE
          // path (an import into a database with a trigger of its own by that name) nothing did, and the put
          // below would have left the previous adapter registered on ITS type's event registry with nothing
          // pointing at it any more: firing on every matching record, unreachable even to dropTrigger(), which
          // would only ever find the newer one. Redundant after the sweep and harmless there - the adapter is
          // already gone, so this returns immediately.
          if (stage == null)
            unregisterTriggerListener(trigger.getName());

          triggerTarget.put(trigger.getName(), trigger);
          // Staged: registered by prepareStagedListeners(), on the type the published graph carries.
          if (stage == null)
            registerTriggerListener(trigger);

        } catch (final Exception e) {
          ++failures;
          LogManager.instance().log(this, Level.SEVERE,
              "Error loading trigger '%s': %s", e, triggerName, e.getMessage());
        }
      }
    }

    // Load materialized views
    // On a schema-file read, always clear and re-populate to keep in sync - taking the refresh resources of every
    // view down first, for the reason the trigger sweep above does: an INCREMENTAL view holds listeners on its
    // source types and a PERIODIC one holds a scheduled task, and neither goes away with the map entry.
    // The instances the sweep forgets are kept until their replacement is registered: see replacedBy below
    final Map<String, MaterializedViewImpl> sweptViews = replaceExisting && stage == null ? new HashMap<>(materializedViews) : Map.of();
    if (replaceExisting) {
      if (stage == null)
        for (final String viewName : new ArrayList<>(materializedViews.keySet()))
          unregisterMaterializedViewRefresh(viewName);
      viewTarget.clear();
    }
    if (root.has("materializedViews")) {
      final JSONObject mvJSON = root.getJSONObject("materializedViews");
      for (final String viewName : mvJSON.keySet()) {
        // What was installed under this name before the restore touched it, so a replacement that fails halfway
        // can be undone rather than left as the registered view. Null on the replace path, where the sweep above
        // has already emptied the map.
        final MaterializedViewImpl replaced = viewTarget.get(viewName);
        // The live instance this one takes the place of, on either path (none when staged: publishStagedMembers links those)
        final MaterializedViewImpl predecessor = stage != null ? null : replaced != null ? replaced : sweptViews.get(viewName);

        try {
          final JSONObject viewDef = mvJSON.getJSONObject(viewName);
          final MaterializedViewImpl view = MaterializedViewImpl.fromJSON(database, viewDef);
          if (!replaceExisting)
            // Whoever imports a file creates what is in it: the name in the file is of a user of another server
            view.setCreator(CreatorScope.current(database));
          warnAboutMissingCreator("Materialized view", viewName, view.getCreator(), "its scheduled refreshes may only read records and write its own rows");
          adoptEveryReadType(view);

          // Same replacement rule as the trigger above, and the same merge-path hole: a same-named view already
          // installed has its own listeners and schedule, and the put below is the only thing that used to happen
          // to it - leaving the old instance maintaining itself off records the new one is also maintaining.
          if (stage == null)
            unregisterMaterializedViewRefresh(viewName);

          // A transaction open across the restore captured its changes against the instance replaced here, as across an ALTER
          // (issue #11475): its commit, and a pass of that instance still running, follow this link to the registered view instead
          // of refreshing an instance nothing else refreshes, whose failure would leave its recovery where no pass reads it
          if (predecessor != null)
            predecessor.replacedBy(view);
          viewTarget.put(viewName, view);

          // Staged: installed by prepareStagedListeners() and publishStagedMembers().
          if (stage == null)
            installMaterializedViewRefresh(view);

          // Crash recovery: if status is BUILDING, it was interrupted
          if (MaterializedViewStatus.BUILDING.name().equals(view.getStatus()))
            view.setStatus(MaterializedViewStatus.STALE);

          // A per-record view loaded non-VALID may be missing the records of a failed or interrupted pass, and the recovery mark
          // that said so lived in memory (issue #11475): its next pass must be the recovery full pass, not a delta pass
          // A view refreshed as a whole and loaded non-VALID owes a pass too (issue #12220): its refresh after the source commit failed
          // or a close dropped it (issue #11464), and the open recovers it rather than leaving it STALE until the next source commit
          if (view.getRefreshMode() == MaterializedViewRefreshMode.INCREMENTAL
              && !MaterializedViewStatus.VALID.name().equals(view.getStatus()))
            view.requestFullPass(true);
        } catch (final Exception e) {
          ++failures;
          LogManager.instance().log(this, Level.SEVERE, "Error loading materialized view '%s': %s", e, viewName,
              e.getMessage() != null ? e.getMessage() : e.toString());

          // UNDONE, not left half-installed. The failure can come from registering the listeners themselves -
          // MaterializedViewBuilder.registerListeners walks the source types and raises on the first one the
          // target does not have, after the earlier ones are already registered - and by then the view this one
          // replaced has had its own resources taken down. Logging and moving on would leave the name mapped to a
          // view that is refreshed by nothing, which reads as a working view and is not one.
          if (stage != null) {
            // Nothing was installed and nothing was replaced: the staged map started empty.
            viewTarget.remove(viewName);
            continue;
          }

          unregisterMaterializedViewRefresh(viewName);

          // The link to the instance being thrown away goes with it: the reinstated one is its own registered view again, and a
          // swept one with no replacement refreshes itself, as before the restore
          if (predecessor != null)
            predecessor.replacedBy(null);

          if (replaced != null) {
            materializedViews.put(viewName, replaced);
            try {
              installMaterializedViewRefresh(replaced);
            } catch (final Exception restoreFailure) {
              LogManager.instance().log(this, Level.SEVERE,
                  "Could not reinstate the materialized view '%s' the failed restore replaced: it stays registered "
                      + "but is no longer refreshed, and a REFRESH MATERIALIZED VIEW reinstalls it", restoreFailure,
                  viewName);
            }
          } else
            materializedViews.remove(viewName);
        }
      }
    }

    // Load continuous aggregates
    if (replaceExisting)
      aggregateTarget.clear();
    if (root.has("continuousAggregates")) {
      final JSONObject caJSON = root.getJSONObject("continuousAggregates");
      for (final String caName : caJSON.keySet()) {
        try {
          final JSONObject caDef = caJSON.getJSONObject(caName);
          final ContinuousAggregateImpl ca = ContinuousAggregateImpl.fromJSON(database, caDef);
          if (!replaceExisting)
            ca.setCreator(CreatorScope.current(database));
          warnAboutMissingCreator("Continuous aggregate", caName, ca.getCreator(), "its scheduled refreshes may only read records and write its own rows");
          aggregateTarget.put(caName, ca);

          // Crash recovery: if status is BUILDING, it was interrupted
          if (MaterializedViewStatus.BUILDING.name().equals(ca.getStatus()))
            ca.setStatus(MaterializedViewStatus.STALE);
          warnAboutUnindexedContinuousAggregate(ca);
        } catch (final Exception e) {
          ++failures;
          LogManager.instance().log(this, Level.SEVERE, "Error loading continuous aggregate '%s': %s", e, caName,
              e.getMessage() != null ? e.getMessage() : e.toString());
        }
      }
    }

    warnAboutSubtypesOfBackingTypes(viewTarget.values());
    warnAboutSubtypesOfBackingTypes(aggregateTarget.values());

    // Load user-defined function libraries (DEFINE FUNCTION, issue #5121). Only persistable libraries (js/sql/cypher)
    // are stored, so drop any previously loaded persistable library and rebuild from the schema file, while keeping
    // libraries registered programmatically from native Java code (getLanguage() == null).
    if (replaceExisting && stage == null)
      functionLibraries.values().removeIf(l -> l.getLanguage() != null);
    if (root.has("functions")) {
      final JSONObject functionsJSON = root.getJSONObject("functions");
      for (final String libraryName : functionsJSON.keySet()) {
        try {
          final JSONObject libraryJSON = functionsJSON.getJSONObject(libraryName);
          final String language = libraryJSON.getString("language");

          // THE SIBLING OF THE TRIGGER GATE ABOVE, AND THE SAME RULE. DefineFunctionStatement requires
          // UPDATE_SECURITY on top of UPDATE_SCHEMA for LANGUAGE js, because a polyglot function is arbitrary host
          // code a later SELECT can invoke (GHSA-vwjc-v7x7-cm6g, over the scripting gate GHSA-48qw introduced).
          // A library arriving in a file is the same code by another route, so it earns the same permission.
          // SQL and Cypher libraries are declarative and keep the schema-level protection, exactly as that
          // statement treats them.
          if (source == SchemaMemberSource.IMPORTED_FILE && "js".equalsIgnoreCase(language)) {
            try {
              database.checkPermissionsOnDatabase(SecurityDatabaseUser.DATABASE_ACCESS.UPDATE_SECURITY);
            } catch (final SecurityException e) {
              ++failures;
              LogManager.instance().log(this, Level.SEVERE,
                  "Refused function library '%s' from the imported schema: a '%s' function is host code a query can "
                      + "invoke, so installing one requires security-admin (UPDATE_SECURITY) and not merely "
                      + "UPDATE_SCHEMA. Everything else in the import is unaffected", null, libraryName, language);
              continue;
            }
          }

          if (source == SchemaMemberSource.IMPORTED_FILE) {
            // The library of the file takes the place of the one installed under its name, with all its functions
            final FunctionLibraryDefinition<?> installed = libraryTarget.get(libraryName);
            if (installed != null && installed.getLanguage() != null)
              checkMayRemoveFunctionLibrary(installed);
          }

          final FunctionLibraryDefinition library = FunctionLibraryFactory.createLibrary(database, libraryName, language);
          // As for the members above: whoever imports a file creates what is in it, the name in the file is of a user of another server
          final String importer = replaceExisting ? null : CreatorScope.current(database);
          setFunctionCreator(library,
              replaceExisting ? libraryJSON.getString(FunctionMemberWithCreator.CREATOR, null) : importer);

          final JSONObject funcsJSON = libraryJSON.getJSONObject("functions");
          for (final String funcName : funcsJSON.keySet()) {
            // A function named like a built-in is never the one a call runs: the schema still loads, without it
            if (FunctionLibraryFactory.isBuiltInName(libraryName, funcName)) {
              if (source == SchemaMemberSource.IMPORTED_FILE)
                ++failures;
              LogManager.instance().log(this, Level.WARNING,
                  "Skipped function '%s.%s' of the loaded schema: the name is already used by a built-in function", null, libraryName,
                  funcName);
              continue;
            }

            final JSONObject funcJSON = funcsJSON.getJSONObject(funcName);
            final String[] params = funcJSON.getJSONArray("parameters").toListOfStrings().toArray(new String[0]);
            final FunctionDefinition function = FunctionLibraryFactory.createFunction(database, language, funcName,
                funcJSON.getString("code"), params);
            setFunctionCreator(function, replaceExisting ? funcJSON.getString(FunctionMemberWithCreator.CREATOR, null) : importer);
            library.registerFunction(function);
          }

          libraryTarget.put(libraryName, library);
        } catch (final Exception e) {
          ++failures;
          LogManager.instance().log(this, Level.SEVERE, "Error loading function library '%s': %s", e, libraryName,
              e.getMessage());
        }
      }
    }

    // Load extensions (module-specific configuration). Under its own try like the four members above, and not
    // because a malformed entry is expected - ArcadeDB's own exporter is the only writer - but because the
    // alternative on the import path is an uncaught throw AFTER every type and every record has already landed,
    // which is the "abort everything over one bad member" outcome this whole method is shaped to avoid.
    if (replaceExisting)
      extensionTarget.clear();
    if (root.has("extensions")) {
      final JSONObject extJSON = root.getJSONObject("extensions");
      for (final String extName : extJSON.keySet()) {
        // INTERNAL TO THE DATABASE THAT WROTE IT (issue #14339): THE INDEXES ONE OF ITS TRUNCATES OWES, WHICH AN IMPORT DOES NOT OWE
        // SO ARE ITS LINKS (issue #15819): THE FILE HOLDS NO RID THAT GOES THROUGH THEM, AND THEY WOULD REPLACE THE ONES THIS DATABASE HAS,
        // WHOSE RIDS WOULD THEN LEAD TO ANOTHER DATABASE
        if (source == SchemaMemberSource.IMPORTED_FILE && isExtensionNotImported(extName))
          continue;
        try {
          extensionTarget.put(extName, extJSON.getJSONObject(extName));
        } catch (final Exception e) {
          ++failures;
          LogManager.instance().log(this, Level.SEVERE, "Error loading extension '%s': %s", e, extName,
              e.getMessage() != null ? e.getMessage() : e.toString());
        }
      }
    }
    if (stage == null)
      extensions = extensionTarget;

    return failures;
  }

  /**
   * Brings up, on the types a load is about to publish, the listeners of the members it staged: one per trigger, and the ones of
   * every INCREMENTAL materialized view (issue #16347). The types come with their listeners in the one write that publishes them,
   * so no save finds a type of the new generation whose trigger is not there yet. Nothing reaches these types before that write,
   * and the previous generation keeps its own listeners on its own types, so a load that aborts has taken nothing down
   * (issue #8230): {@link #releaseStagedListeners} then gives back what was built here.
   * <p>
   * A member that cannot be brought up is reported and skipped, exactly as the restore does for one that cannot be installed.
   */
  private synchronized void prepareStagedListeners() {
    final StagedMembers stage = stagedMembers;
    if (stage == null || !stage.restored)
      return;

    for (final Trigger trigger : stage.triggers.values()) {
      // A trigger whose type is absent keeps its definition without a listener, as the restore leaves it.
      final LocalDocumentType type = typeMap().get(trigger.getTypeName());
      if (type == null)
        continue;
      try {
        final TriggerListenerAdapter adapter = newTriggerListenerAdapter(trigger);
        // Before the listener: an abort then finds it here, whatever the registration did
        stage.triggerAdapters.put(trigger.getName(), adapter);
        attachTriggerListener(adapter, type.getTriggerEvents());
      } catch (final Exception e) {
        LogManager.instance().log(this, Level.SEVERE, "Error loading trigger '%s': %s", e, trigger.getName(), e.getMessage());
        final TriggerListenerAdapter adapter = stage.triggerAdapters.remove(trigger.getName());
        if (adapter != null)
          releaseStagedTriggerListener(adapter);
      }
    }

    for (final MaterializedViewImpl view : new ArrayList<>(stage.materializedViews.values())) {
      if (view.getRefreshMode() != MaterializedViewRefreshMode.INCREMENTAL)
        continue;
      try {
        MaterializedViewBuilder.registerListeners(this, view, view.getSourceTypeNames());
      } catch (final Exception e) {
        LogManager.instance().log(this, Level.SEVERE, "Error loading materialized view '%s': %s", e, view.getName(),
            e.getMessage() != null ? e.getMessage() : e.toString());
        // Not published at all: a view of that name refreshed by nothing reads as a working view and is not one
        MaterializedViewBuilder.unregisterListeners(this, view);
        stage.materializedViews.remove(view.getName());
      }
    }
  }

  /**
   * Makes the listeners {@link #prepareStagedListeners} built the ones the schema answers for, right before their types are
   * published. A name both generations have changes hands in one write and the map is never emptied, so
   * {@link #hasTriggerListeners()} does not answer false while a trigger exists on either side of the publication. The listeners
   * of the previous generation that this leaves out are released by {@link #publishStagedMembers()}, once it is published.
   */
  private void announceStagedTriggerListeners() {
    final StagedMembers stage = stagedMembers;
    if (stage == null || !stage.restored)
      return;
    stage.replacedTriggerAdapters = new HashMap<>(triggerAdapters);
    triggerAdapters.putAll(stage.triggerAdapters);
  }

  /**
   * Gives back what {@link #prepareStagedListeners} brought up for a load that did not publish: the executors of its triggers,
   * the BEFORE READ listeners its types counted in the database's total, the count of the views that listen, and the names
   * {@link #announceStagedTriggerListeners} may have handed over. The previous generation is as it was.
   */
  private void releaseStagedListeners(final StagedMembers stage) {
    if (stage.replacedTriggerAdapters != null) {
      for (final Map.Entry<String, TriggerListenerAdapter> entry : stage.triggerAdapters.entrySet())
        triggerAdapters.remove(entry.getKey(), entry.getValue());
      triggerAdapters.putAll(stage.replacedTriggerAdapters);
      stage.replacedTriggerAdapters = null;
    }
    for (final TriggerListenerAdapter adapter : stage.triggerAdapters.values())
      releaseStagedTriggerListener(adapter);
    stage.triggerAdapters.clear();

    for (final MaterializedViewImpl view : stage.materializedViews.values())
      try {
        MaterializedViewBuilder.unregisterListeners(this, view);
      } catch (final Exception e) {
        LogManager.instance().log(this, Level.SEVERE, "Error releasing materialized view '%s': %s", e, view.getName(),
            e.getMessage() != null ? e.getMessage() : e.toString());
      }
  }

  private void releaseStagedTriggerListener(final TriggerListenerAdapter adapter) {
    try {
      final LocalDocumentType type = typeMap().get(adapter.getTrigger().getTypeName());
      if (type != null)
        detachTriggerListener(adapter, type.getTriggerEvents());
      adapter.cleanup();
    } catch (final Exception e) {
      LogManager.instance().log(this, Level.SEVERE, "Error unregistering trigger '%s': %s", e, adapter.getTrigger().getName(),
          e.getMessage());
    }
  }

  /**
   * Replaces the previous generation's triggers, materialized views, continuous aggregates, function libraries,
   * extensions and file-migration map with the ones the load staged, and only NOW takes down what the previous generation
   * owned (issue #8230): a load that aborted before this point never touched it. Runs right after the type graph is published.
   * <p>
   * The listeners of the new generation are not brought up here: they were published with their types, by
   * {@link #prepareStagedListeners} (issue #16347). What is left for this side of the publication is what must not run twice,
   * the scheduled task of a PERIODIC view.
   * <p>
   * A member that cannot be brought up is reported and skipped, exactly as the restore does for one that cannot be
   * installed: the generation is already published, so there is nothing left to abort.
   */
  private synchronized void publishStagedMembers() {
    final StagedMembers stage = stagedMembers;
    if (stage == null || !stage.restored)
      return;

    // Best effort from here on, like the install loop below: the generation is already published, so a teardown that
    // throws must not leave the members half swapped
    if (stage.replacedTriggerAdapters != null) {
      final Map<String, LocalDocumentType> superseded = supersededTypes;
      for (final Map.Entry<String, TriggerListenerAdapter> entry : stage.replacedTriggerAdapters.entrySet()) {
        final TriggerListenerAdapter adapter = entry.getValue();
        // Only a name the new generation has no listener for: the others changed hands before the publication
        triggerAdapters.remove(entry.getKey(), adapter);
        try {
          // Left on the type it was registered on, which a save that found that type before the publication is still about to
          // fire and no later one reaches. Unless the new generation carries that very instance: there it would fire again
          final String typeName = adapter.getTrigger().getTypeName();
          final LocalDocumentType type = superseded != null ? superseded.get(typeName) : null;
          if (type != null && typeMap().get(typeName) == type && stage.triggerAdapters.get(entry.getKey()) != adapter)
            detachTriggerListener(adapter, type.getTriggerEvents());
          adapter.cleanup();
        } catch (final Exception e) {
          LogManager.instance().log(this, Level.SEVERE, "Error unregistering trigger '%s': %s", e, entry.getKey(), e.getMessage());
        }
      }
      stage.replacedTriggerAdapters = null;
    }
    triggers.clear();
    triggers.putAll(stage.triggers);

    for (final String viewName : new ArrayList<>(materializedViews.keySet()))
      try {
        unregisterMaterializedViewRefresh(viewName);
      } catch (final Exception e) {
        LogManager.instance().log(this, Level.SEVERE, "Error releasing materialized view '%s': %s", e, viewName,
            e.getMessage() != null ? e.getMessage() : e.toString());
      }
    // Each replaced instance follows its successor, as in the restore that does not stage (issue #11475), linked before the
    // successor is published
    final Map<String, MaterializedViewImpl> previousViews = new HashMap<>(materializedViews);
    for (final Map.Entry<String, MaterializedViewImpl> entry : stage.materializedViews.entrySet()) {
      final MaterializedViewImpl previous = previousViews.get(entry.getKey());
      if (previous != null)
        previous.replacedBy(entry.getValue());
    }
    materializedViews.clear();
    materializedViews.putAll(stage.materializedViews);

    continuousAggregates.clear();
    continuousAggregates.putAll(stage.continuousAggregates);

    // Libraries registered programmatically from native Java code (getLanguage() == null) are not in the file and
    // survive, as they did when the restore replaced the persistable ones in place.
    functionLibraries.values().removeIf(l -> l.getLanguage() != null);
    functionLibraries.putAll(stage.functionLibraries);

    extensions = new LinkedHashMap<>(stage.extensions);
    reportedPendingIndexRebuildProblems.clear();

    migratedFileIds.clear();
    migratedFileIds.putAll(stage.migratedFileIds);

    formerFileNames.clear();
    formerFileNames.putAll(stage.formerFileNames);

    for (final MaterializedViewImpl view : new ArrayList<>(materializedViews.values())) {
      try {
        // The listeners of an INCREMENTAL view are registered already, and this is a no-op for it
        installMaterializedViewRefresh(view);
      } catch (final Exception e) {
        LogManager.instance().log(this, Level.SEVERE, "Error loading materialized view '%s': %s", e, view.getName(),
            e.getMessage() != null ? e.getMessage() : e.toString());
        unregisterMaterializedViewRefresh(view.getName());
        materializedViews.remove(view.getName());
        final MaterializedViewImpl previous = previousViews.get(view.getName());
        if (previous != null)
          previous.replacedBy(null);
      }
    }
  }

  /**
   * What a schema load restores into, instead of the live maps, for as long as it has not published (issue #8230).
   * Nothing here owns a listener or an executor until {@link #prepareStagedListeners} builds them, on the staged types and at
   * the very end of the load, and nothing ever owns a scheduled task: {@link #publishStagedMembers()} starts those once the
   * generation is live. The previous generation's are taken down only then, which is what keeps a load that aborts from having
   * torn them down.
   * <p>
   * The settings and version the load overwrites on its way in are remembered here too, so the abort path can put
   * them back beside the types that were never replaced.
   */
  private static final class StagedMembers {
    final Map<String, Trigger>                  triggers            = new HashMap<>();
    final Map<String, MaterializedViewImpl>     materializedViews   = new LinkedHashMap<>();
    final Map<String, ContinuousAggregateImpl>  continuousAggregates = new LinkedHashMap<>();
    final Map<String, FunctionLibraryDefinition> functionLibraries  = new LinkedHashMap<>();
    final Map<String, JSONObject>               extensions          = new LinkedHashMap<>();
    final Map<Integer, Integer>                 migratedFileIds     = new HashMap<>();
    final Map<Integer, Set<String>>             formerFileNames     = new HashMap<>();
    /** The listeners of the staged triggers, registered on the staged types (issue #16347). */
    final Map<String, TriggerListenerAdapter>   triggerAdapters     = new HashMap<>();
    /** What the schema answered for before these took over, {@code null} until they do and once the previous ones are released. */
    Map<String, TriggerListenerAdapter>         replacedTriggerAdapters;
    /**
     * Whether the schema file was actually read: a load that found no file leaves the live members alone. The
     * file-migration map is staged with the members and shares this gate.
     */
    boolean                                     restored;

    final TimeZone previousTimeZone;
    final ZoneId   previousZoneId;
    final String   previousDateFormat;
    final String   previousDateTimeFormat;
    final boolean  previousLegacyTemporalText;
    final long     previousVersion;

    StagedMembers(final TimeZone timeZone, final ZoneId zoneId, final String dateFormat, final String dateTimeFormat,
        final boolean legacyTemporalText, final long version) {
      this.previousTimeZone = timeZone;
      this.previousZoneId = zoneId;
      this.previousDateFormat = dateFormat;
      this.previousDateTimeFormat = dateTimeFormat;
      this.previousLegacyTemporalText = legacyTemporalText;
      this.previousVersion = version;
    }
  }

  /**
   * Installs the refresh resources a registered materialized view needs: an INCREMENTAL view's listeners on its
   * source types, a PERIODIC view's scheduled task. The counterpart of {@link #unregisterMaterializedViewRefresh},
   * and the view must already be in {@code materializedViews} so that one can find it again to take them down.
   */
  private void installMaterializedViewRefresh(final MaterializedViewImpl view) {
    if (view.getRefreshMode() == MaterializedViewRefreshMode.INCREMENTAL)
      MaterializedViewBuilder.registerListeners(this, view, view.getSourceTypeNames());

    if (view.getRefreshMode() == MaterializedViewRefreshMode.PERIODIC)
      getMaterializedViewScheduler().schedule(database, view);
  }

  /**
   * Takes down the refresh resources a registered materialized view owns - an INCREMENTAL view's listeners on its
   * source types, a PERIODIC view's scheduled task - leaving the view itself in the map for the caller to replace or
   * remove.
   * <p>
   * What {@link #dropMaterializedView} tears down, minus the backing type: that type holds the view's rows, and a
   * definition replacing this one names the same type, so dropping it here would delete the data the restore is
   * about to adopt. A view of that name that is not registered is a no-op.
   */
  private void unregisterMaterializedViewRefresh(final String viewName) {
    final MaterializedViewImpl previous = materializedViews.get(viewName);
    if (previous == null)
      return;

    if (materializedViewScheduler != null)
      materializedViewScheduler.cancel(viewName);

    if (previous.getRefreshMode() == MaterializedViewRefreshMode.INCREMENTAL)
      MaterializedViewBuilder.unregisterListeners(this, previous);
  }

  public synchronized void saveConfiguration() {
    saveConfiguration(false);
  }

  /**
   * Marks the schema as having a change to write, which the next transaction end or the close does. For a change made
   * outside a schema recording session that must still reach the file, e.g. the corpus counters repaired by a query.
   */
  public void markDirty() {
    // A database opened read-only never writes its schema: the change stays in memory, as it did before it could be marked
    if (database.getMode() == ComponentFile.MODE.READ_ONLY)
      return;
    dirtyGeneration.updateAndGet(cur -> Math.max(cur, savedGeneration + 1));
  }

  /**
   * Runs {@code change} of the persisted statistics of an index inside a schema recording session, so that under HA it is
   * shipped to the followers like any other schema change instead of existing in the leader's file alone.
   */
  public void recordIndexStatisticsChange(final Runnable change) {
    recordChange(change);
  }

  /**
   * Runs {@code change}, the several steps of an {@code ALTER TYPE}, inside one schema recording session (issue #16013): the database
   * write lock is held from the first step to the last, so no record is created while the type is between two of them. Unlike
   * {@link #bulkChange}, an exception ends the session without publishing it: {@code change} throws only when it changed nothing.
   *
   * @param customValues the custom values of {@code type} the steps set, whose size decides whether the statement fits in the schema
   *                     document
   */
  public void recordTypeAlteration(final DocumentType type, final Map<String, Object> customValues, final Runnable change) {
    recordFileChanges(() -> {
      change.run();
      return null;
    }, false, true, () -> type instanceof LocalDocumentType local ? local.growthOfCustomValues(customValues) : 0L);
  }

  /**
   * Runs {@code change} of the refresh state of the continuous aggregates (the range of samples appended behind a watermark) inside
   * a schema recording session, so that under HA the followers receive it as well and a follower promoted to leader refreshes with
   * it (issue #10634). An append ships it before committing its samples (issue #10673). The state a refresh writes is not shipped
   * this way: see {@code ContinuousAggregateRefresher}. Takes the database write lock: never call it from code running under the
   * read lock, such as an after-commit callback.
   */
  public void recordContinuousAggregateChange(final Runnable change) {
    recordChange(change);
  }

  /**
   * The close's save, run by the database while it is still open, as the last step before it marks itself closed: a
   * schema serialized once the database reports itself closed cannot resolve its buckets, because the indexes name theirs
   * through the checked schema accessor (issue #10059). Writes a schema whose save a transaction or {@code multipleUpdate}
   * postponed - the close is the point where that save is owed, whatever is still open - and the BM25 corpus counters the
   * commits since the last save moved, which a commit changes without dirtying the schema, because that would rewrite
   * {@code schema.json} after every commit (#10051).
   * <p>
   * Called under the database write lock, then taking this schema's monitor: the order every schema save made under
   * {@code recordFileChanges} already takes, and the one {@link #close()} took when it saved, so no new lock order is added.
   * <p>
   * It writes the file and records the saved generation, and nothing else {@link #saveConfiguration} does: the postponement
   * it applies is what this save exists to override, and refreshing the bucket map, the modification counter and the
   * security file map serves readers of a database that is about to stop having any.
   *
   * @throws IOException when the schema file cannot be written: the caller logs it and carries on with the close
   */
  public synchronized void saveBeforeClose() throws IOException {
    // A schema still loading would be written half-restored over the complete file it is being read from
    if (database.getMode() != ComponentFile.MODE.READ_WRITE || !isSchemaLoaded())
      return;

    final boolean dirty = isDirty();
    if (!dirty && !hasUnsavedFullTextCounters())
      return;

    if (dirty)
      LogManager.instance().log(this, Level.INFO, "Saving dirty schema configuration before close");
    final long capturedGeneration = dirtyGeneration.get();
    writeNextGeneration();
    savedGeneration = capturedGeneration;
  }

  private boolean hasUnsavedFullTextCounters() {
    // getIndexes() holds the bucket-level indexes (the LSMTreeFullTextIndex wrappers) next to the logical TypeIndex objects, and
    // every bucket index of a logical index shares one metadata, so any of them answers for the lot
    for (final Index index : getIndexes())
      if (index instanceof LSMTreeFullTextIndex ftIndex && ftIndex.getFullTextMetadata() != null
          && ftIndex.getFullTextMetadata().isCountersDirty())
        return true;
    return false;
  }

  /**
   * @param ignoreOpenTransaction {@code true} for the one caller that saves on purpose while a transaction is open: the
   *                              commit of the outermost transaction, right before its durable phase
   */
  private synchronized void saveConfiguration(final boolean ignoreOpenTransaction) {
    try {
      writeConfiguration(ignoreOpenTransaction);
    } catch (final IOException e) {
      LogManager.instance().log(this, Level.SEVERE, "Error on saving schema configuration to file: %s", e,
          databasePath + File.separator + SCHEMA_FILE_NAME);
    }
  }

  /**
   * As {@link #saveConfiguration()}, for a caller that acts on the file holding the schema afterwards (issue #11240): an HA
   * compaction drops the files the previous schema names only once the new one is on disk, and releases the replay of its
   * entry then. Fails instead of logging.
   *
   * @throws IOException when the file could not be written, or the save was postponed (a load, a multiple update, an open
   *                     transaction or a schema change of another thread in progress)
   */
  public synchronized void saveConfigurationOrThrow() throws IOException {
    if (!writeConfiguration(false))
      throw new IOException("The schema of database '" + database.getName()
          + "' cannot be saved now: a load, a multiple update, a transaction or a schema change is in progress");
  }

  /**
   * @return {@code false} when the save is postponed, {@code true} when the file was written
   *
   * @throws IOException when the file could not be written
   */
  private synchronized boolean writeConfiguration(final boolean ignoreOpenTransaction) throws IOException {
    saveRequests.incrementAndGet();
    refreshBucketTypeMap();

    // A SCHEMA CHANGE MADE THROUGH THE JAVA API NEVER GOES THROUGH A COMMAND: MOVE THE MODIFICATION COUNTER HERE TOO, SO
    // A MEMOIZED QUERY RESULT (THE PER-RECORD LET CACHE, #8400) DOES NOT OUTLIVE IT
    if (database.getEmbedded() instanceof LocalDatabase localDatabase)
      localDatabase.markModified();

    // #14339: ALSO WHILE A FRAME OF ANOTHER THREAD IS OPEN. IT CAN HAVE CHANGED THE SCHEMA IN PART, WITH THE FILES IT IS GOING TO DROP
    // NOT EVEN QUEUED YET. THAT FRAME WRITES THE CHANGE OF THIS CALLER TOO, BEFORE IT ENDS
    final boolean leftToTheFrame = isFrameOpenOnAnotherThread();
    if (leftToTheFrame)
      saveOwedByTheFrame = true;

    if (leftToTheFrame || !isSchemaLoaded() || multipleUpdate
        || (!ignoreOpenTransaction && database.isTransactionActive())) {
      // POSTPONE THE SAVING - ensure at least one generation is marked dirty
      dirtyGeneration.updateAndGet(cur -> Math.max(cur, savedGeneration + 1));
      return false;
    }

    // Capture the generation BEFORE serializing. Any concurrent modification that increments
    // dirtyGeneration after this point will remain unsaved, so isDirty() stays true.
    final long capturedGeneration = dirtyGeneration.get();

    try {
      LogManager.instance().log(this, Level.FINE, "Saving schema configuration to file - current versionSerial = %s ", versionSerial);
      writeNextGeneration();

      savedGeneration = capturedGeneration;
      saveOwedByTheFrame = false;

      // every successful DDL persists through here (V-B5)
      requestColumnarReconcile();

    } catch (final IOException e) {
      // A FAILED WRITE LEAVES THE SCHEMA DIRTY, WHATEVER ASKED FOR IT: A CHANGE THAT SAVES WITHOUT MARKING ITSELF DIRTY (A
      // COMPACTION SWAP, #11240) WOULD OTHERWISE NEVER BE WRITTEN AGAIN, NOT AT THE NEXT TRANSACTION END NOR AT THE CLOSE
      dirtyGeneration.updateAndGet(cur -> Math.max(cur, savedGeneration + 1));
      throw e;
    } finally {
      // #5269: the schema reached a stable state (buckets/indexes just created are now registered). Refresh the per-user
      // security file-access map so runtime-created files are covered immediately, instead of chronically falling through
      // the "allow by default" path in ServerSecurityDatabaseUser.requestAccessOnFile() (which also floods the logs).
      // Refreshed whether or not the write succeeded, as before it could report the failure.
      updateSecurity();
    }
    return true;
  }

  /**
   * Writes the current schema to disk as the next generation. The version is carried in the document only:
   * {@link #update(JSONObject)} publishes it to {@code versionSerial} once the bytes are on disk, so a failed write leaves
   * the in-memory version equal to the one the file holds instead of a generation ahead of it (issue #7604).
   */
  private synchronized void writeNextGeneration() throws IOException {
    // A database opened READ_ONLY owns nothing of its directory, a writer may be replacing this very file: a schema recovered from the
    // previous generation (the current file torn) stays in memory, whatever asks for the save (issue #10507)
    if (database.getMode() == ComponentFile.MODE.READ_ONLY)
      return;

    // The generations are read BEFORE the document is serialized and recorded only once the file is on disk: a counter changed
    // meanwhile, or a write that fails, leaves it unsaved
    final Map<FullTextIndexMetadata, Long> counterGenerations = new IdentityHashMap<>();
    for (final Index index : getIndexes())
      if (index instanceof LSMTreeFullTextIndex ftIndex && ftIndex.getFullTextMetadata() != null)
        counterGenerations.computeIfAbsent(ftIndex.getFullTextMetadata(), FullTextIndexMetadata::getCountersGeneration);
    final long schemaVersion = versionSerial.get() + 1;
    writeSchemaFile(serializeSchema(schemaVersion), schemaVersion);
    recordExternalBucketDirectories();
    counterGenerations.forEach(FullTextIndexMetadata::markCountersSaved);
  }

  /**
   * The schema file's text, byte for byte what {@code toJSON(schemaVersion).toString()} answers, without assembling the
   * document of every type first (issue #10247). Inserting each type into the root's {@code types} object - a tree map
   * the whole schema is serialized from - was the larger half of the cost of a schema change at tens of thousands of
   * types: each type is now serialized as it is visited, into the same Gson writer the document's {@code toString()}
   * uses, so the formatting cannot differ.
   */
  // Byte identity with toJSON().toString() is pinned by SchemaMaintenanceTest.SchemaChangeScaling, which writes the same schema both ways
  private String serializeSchema(final long schemaVersion) throws IOException {
    final JSONObject root = toJSON(schemaVersion, false);
    final Gson gson = JSONFactory.INSTANCE.getGson();
    final StringWriter out = new StringWriter(Math.max(1024, lastSchemaFileLength + 1024));
    final JsonWriter writer = gson.newJsonWriter(out);
    writer.beginObject();
    for (final Map.Entry<String, JsonElement> member : ((JsonObject) root.getInternal()).entrySet()) {
      writer.name(member.getKey());
      if (TYPES.equals(member.getKey())) {
        writer.beginObject();
        forEachTypeToWrite((name, type) -> {
          try {
            writer.name(name);
            gson.toJson(type.getInternal(), writer);
          } catch (final IOException e) {
            throw new UncheckedIOException(e);
          }
        });
        writer.endObject();
      } else
        gson.toJson(member.getValue(), writer);
    }
    writer.endObject();
    writer.flush();
    final String text = out.toString();
    lastSchemaFileLength = text.length();
    return text;
  }

  public synchronized JSONObject toJSON() {
    return toJSON(versionSerial.get());
  }

  private synchronized JSONObject toJSON(final long schemaVersion) {
    return toJSON(schemaVersion, true);
  }

  /**
   * Visits the types the schema file holds, in name order (issue #8206): hash-map order depends on table capacity, which
   * differs between a map grown by DDL and one rebuilt by a reload, so replicas would write different files. Sorts a key
   * array instead of copying into a TreeMap, to spare the garbage.
   */
  private void forEachTypeToWrite(final BiConsumer<String, JSONObject> consumer) {
    final Map<String, LocalDocumentType> typesToWrite = typeMap();
    final String[] typeNames = typesToWrite.keySet().toArray(new String[0]);
    Arrays.sort(typeNames);
    // The map also holds a type under each of its aliases: a type is written once, under its own name, at the place of the
    // first key that reaches it - as a JSON object keyed by name did - where a streamed writer would repeat the key
    Set<String> aliasedWritten = null;
    for (final String typeName : typeNames) {
      final DocumentType t = typesToWrite.get(typeName);
      if (t == null)
        continue;
      if (!t.getAliases().isEmpty()) {
        if (aliasedWritten == null)
          aliasedWritten = new HashSet<>();
        if (!aliasedWritten.add(t.getName()))
          continue;
      }
      consumer.accept(t.getName(), t.toJSON());
    }
  }

  /**
   * @param withTypes false to leave the {@code types} object empty, for {@link #serializeSchema} to write it type by type
   */
  private synchronized JSONObject toJSON(final long schemaVersion, final boolean withTypes) {
    final JSONObject root = new JSONObject();
    root.put("schemaVersion", schemaVersion);
    root.put("dbmsVersion", Constants.getRawVersion());
    root.put("dbmsBuild", Constants.getBuildNumber());

    final JSONObject settings = new JSONObject();
    root.put("settings", settings);

    settings.put("zoneId", zoneId.getId());
    settings.put("dateFormat", dateFormat);
    settings.put("dateTimeFormat", dateTimeFormat);
    settings.put(TEMPORAL_STORAGE_SETTING, legacyTemporalText ? TEMPORAL_STORAGE_TEXT : TEMPORAL_STORAGE_NATIVE);

    // Every keyed map below is written in key order (issue #8206): hash-map order depends on table capacity, which
    // differs between a map grown by DDL and one rebuilt by a reload, so replicas would write different files.
    // Large maps (types, properties) sort a key array instead of copying into a TreeMap, to spare the garbage.
    final JSONObject types = new JSONObject();
    root.put(TYPES, types);
    if (withTypes)
      forEachTypeToWrite(types::put);

    final JSONObject triggersJson = new JSONObject();
    root.put("triggers", triggersJson);

    // A load in flight serializes what IT has restored (issue #8230), like the types just above: the postponed save
    // at the end of readConfiguration() must not write the previous generation's members beside the new types.
    final StagedMembers members = isStagingPublication() && stagedMembers != null && stagedMembers.restored ?
        stagedMembers : null;

    for (final Trigger trigger : new TreeMap<>(members != null ? members.triggers : this.triggers).values())
      triggersJson.put(trigger.getName(), trigger.toJSON());

    // Serialize materialized views
    final JSONObject mvJSON = new JSONObject();
    for (final Map.Entry<String, MaterializedViewImpl> entry : (members != null ? members.materializedViews :
        materializedViews).entrySet())
      mvJSON.put(entry.getKey(), entry.getValue().toJSON());
    root.put("materializedViews", mvJSON);

    // Serialize continuous aggregates
    final JSONObject caJSON = new JSONObject();
    for (final Map.Entry<String, ContinuousAggregateImpl> entry : (members != null ? members.continuousAggregates :
        continuousAggregates).entrySet())
      caJSON.put(entry.getKey(), entry.getValue().toJSON());
    root.put("continuousAggregates", caJSON);

    // Serialize user-defined function libraries (DEFINE FUNCTION) so they survive a restart (issue #5121). Libraries
    // backed by native Java code are not persistable and return null from toJSON(): they are skipped here.
    final JSONObject functionsJSON = new JSONObject();
    for (final FunctionLibraryDefinition library : new TreeMap<>(
        members != null ? members.functionLibraries : functionLibraries).values()) {
      final JSONObject libraryJSON = library.toJSON();
      if (libraryJSON != null)
        functionsJSON.put(library.getName(), libraryJSON);
    }
    root.put("functions", functionsJSON);

    // Serialize extensions (module-specific configuration)
    final Map<String, JSONObject> extensionsToWrite = members != null ? members.extensions : extensions;
    if (!extensionsToWrite.isEmpty()) {
      final JSONObject extJSON = new JSONObject();
      for (final Map.Entry<String, JSONObject> entry : extensionsToWrite.entrySet())
        extJSON.put(entry.getKey(), entry.getValue().copy());
      root.put("extensions", extJSON);
    }

    // Serialize compaction file-migration map so WAL recovery after a restart can distinguish
    // safe compaction skips from genuinely unexpected missing files.
    final Map<Integer, Integer> migratedToWrite = members != null ? members.migratedFileIds : migratedFileIds;
    if (!migratedToWrite.isEmpty()) {
      final JSONObject migratedJSON = new JSONObject();
      // Numeric file-id order, not lexicographic: deterministic either way, which is all the file needs.
      for (final Map.Entry<Integer, Integer> entry : new TreeMap<>(migratedToWrite).entrySet())
        migratedJSON.put(String.valueOf(entry.getKey()), entry.getValue());
      root.put("migratedFileIds", migratedJSON);
    }

    // Sorted, so every node writes the same document. A dropped file takes its former names with it
    final Map<Integer, Set<String>> formerToWrite = members != null ? members.formerFileNames : formerFileNames;
    if (!formerToWrite.isEmpty()) {
      final JSONObject formerJSON = new JSONObject();
      for (final Map.Entry<Integer, Set<String>> entry : new TreeMap<>(formerToWrite).entrySet())
        if (database.getFileManager().existsFile(entry.getKey()))
          formerJSON.put(String.valueOf(entry.getKey()), new JSONArray(new TreeSet<>(entry.getValue())));
      if (!formerJSON.isEmpty())
        root.put(FORMER_FILE_NAMES, formerJSON);
    }

    // Only past the highest file held (issue #11240): ids of dropped files are never handed out again after a reopen
    // or when an open can miss a file, one of an external bucket kept elsewhere: its id is not to be taken either (issue #16270)
    int nextFileId = database.getFileManager().getNextFileIdPastDroppedFiles();
    if (nextFileId < 0)
      for (final LocalDocumentType type : typeMap().values())
        if (type.keepsExternalBucketsElsewhere()) {
          nextFileId = database.getFileManager().getNextFileId();
          break;
        }
    if (nextFileId > -1)
      root.put(NEXT_FILE_ID, nextFileId);

    final Map<String, String> manualNames = manualIndexLogicalNames();
    if (!manualNames.isEmpty()) {
      final JSONObject manualJSON = new JSONObject();
      for (final Map.Entry<String, String> entry : manualNames.entrySet())
        manualJSON.put(entry.getKey(), entry.getValue());
      root.put(MANUAL_INDEXES, manualJSON);
    }

    return root;
  }

  void registerType(final LocalDocumentType type) {
    typeMap().put(type.getName(), type);
  }

  /**
   * Takes the file-id slot for a component that has none yet.
   * <p>
   * Staged while a load is in flight (issue #7962): the component is resolvable by file id to the loading thread
   * at once - which is what the dictionary's header page write and the load hooks' sibling lookups need - and to
   * everyone else only once {@link #commitStagedPublication()} has run every {@code onAfterSchemaLoad()}. The
   * occupied-slot refusal weighs the staged overlay and the published array together, so a load cannot quietly
   * hand the same id to two components.
   */
  public void registerFile(final Component file) {
    final int fileId = file.getFileId();

    if (isStagingFileIds()) {
      final Component previous = lookupFile(fileId);
      if (previous != null)
        throw new SchemaException(
            "File with id '" + fileId + "' already exists (previous=" + previous + " new=" + file + ")");

      stagedFiles.put(fileId, file);
      return;
    }

    synchronized (files) {
      if (files.get(fileId) != null)
        throw new SchemaException(
            "File with id '" + fileId + "' already exists (previous=" + files.get(fileId) + " new=" + file + ")");

      files.set(fileId, file);
    }
  }

  public void initComponents() {
    for (final Component f : filesDuringLoad())
      if (f != null)
        f.onAfterLoad();
  }

  /**
   * Registers a function library. A library written to the schema file (js, sql, cypher: {@code getLanguage() != null})
   * is registered inside a schema recording session for the reason {@link #defineFunction} is (issue #9422): a bare map
   * insertion reached {@code schema.json} only if some unrelated DDL happened to save it later, and was never proposed
   * to the HA followers. Registering a polyglot library takes security-admin on top of UPDATE_SCHEMA, as
   * {@code DEFINE FUNCTION ... LANGUAGE js} does. A library backed by native Java code is never in the schema file, so
   * its registration stays in memory only and costs no schema save.
   * <p>
   * The library is serialized when the schema is saved: functions added to it afterwards through
   * {@link FunctionLibraryDefinition#registerFunction} directly are not a schema change and are neither saved nor
   * replicated; use {@link #defineFunction} (or {@code DEFINE FUNCTION}) for that.
   */
  @Override
  public Schema registerFunctionLibrary(final FunctionLibraryDefinition library) {
    database.checkPermissionsOnDatabase(SecurityDatabaseUser.DATABASE_ACCESS.UPDATE_SCHEMA);
    if (library.getLanguage() == null) {
      if (functionLibraries.putIfAbsent(library.getName(), library) != null)
        throw new AlreadyExistsException(AlreadyExistsException.Kind.FUNCTION_LIBRARY,
            "Function library '" + library.getName() + "' already registered");
      return this;
    }

    if (library instanceof PolyglotFunctionLibraryDefinition)
      database.checkPermissionsOnDatabase(SecurityDatabaseUser.DATABASE_ACCESS.UPDATE_SECURITY);

    // Only a library written to the schema file (the early return above took every library of native Java code) holds functions
    // with the names DEFINE FUNCTION may take. A native Java library is the application's own, and a name of it that a built-in
    // answers is simply answered by the built-in. The typed reference reads the elements of the raw type as functions
    final FunctionLibraryDefinition<?> typedLibrary = library;
    for (final FunctionDefinition function : typedLibrary.getFunctions())
      FunctionLibraryFactory.checkNotBuiltInName(library.getName(), function.getName());

    recordFileChanges(() -> {
      if (functionLibraries.containsKey(library.getName()))
        throw new AlreadyExistsException(AlreadyExistsException.Kind.FUNCTION_LIBRARY,
            "Function library '" + library.getName() + "' already registered");
      final String creator = CreatorScope.current(database);
      setFunctionCreator(library, creator);
      for (final FunctionDefinition function : typedLibrary.getFunctions())
        setFunctionCreator(function, creator);
      functionLibraries.put(library.getName(), library);
      return null;
    }, () -> SchemaDocumentSize.PROPERTY_SIZE + SchemaValueSize.ofEntry(library.getName(), library.toJSON()));
    return this;
  }

  /**
   * Removes a function library. A library written to the schema file ({@code DEFINE FUNCTION}: js, sql, cypher) is
   * removed inside a schema recording session for the reason {@link #defineFunction} is (issue #8879): a bare map
   * removal was neither saved, so the library came back on reopen, nor replicated, so under HA the followers kept it.
   * A library backed by native Java code is never in the schema file, so its removal stays in memory only and costs no
   * schema save.
   * <p>
   * Removing a library written to the schema file removes its functions, so it is for the user who created it and all of them, or for
   * one who may update the security.
   */
  @Override
  public Schema unregisterFunctionLibrary(final String name) {
    database.checkPermissionsOnDatabase(SecurityDatabaseUser.DATABASE_ACCESS.UPDATE_SCHEMA);
    final FunctionLibraryDefinition library = functionLibraries.get(name);
    if (library == null)
      return this;

    if (library.getLanguage() == null) {
      functionLibraries.remove(name, library);
      return this;
    }

    // remove(name, library): only the library whose language was checked above, never one swapped in since
    recordFileChanges(() -> {
      if (functionLibraries.get(name) == library) {
        checkMayRemoveFunctionLibrary(library);
        functionLibraries.remove(name, library);
      }
      return null;
    }, () -> -SchemaValueSize.ofEntry(name, library.toJSON()));
    return this;
  }

  /**
   * Adds a user-defined function to the library {@code libraryName}: the schema change behind {@code DEFINE FUNCTION}.
   * When the schema has no such library yet, {@code newLibrary} is registered under that name - AFTER the function was
   * accepted into it, so a definition the library rejects (a polyglot body that does not compile) leaves no empty
   * library behind to be persisted. If a library of that name appeared since the caller looked (a concurrent
   * {@code DEFINE FUNCTION} on the same new name, possibly in another language), the definition is refused rather than
   * merged into a library the caller did not build.
   * <p>
   * Runs inside a schema recording session (issue #8404), so the change is persisted to {@code schema.json} and,
   * under HA, proposed to the followers as a {@code SCHEMA_ENTRY} like any other DDL. A bare
   * {@link #saveConfiguration()} did the former and not the latter, and the function existed on one node only.
   *
   * @param libraryName name of the library that receives the function
   * @param newLibrary  library to register under {@code libraryName} if the schema has none, or {@code null} when the
   *                    library already exists
   * @param function    the function to add
   */
  public void defineFunction(final String libraryName, final FunctionLibraryDefinition newLibrary,
      final FunctionDefinition function) {
    database.checkPermissionsOnDatabase(SecurityDatabaseUser.DATABASE_ACCESS.UPDATE_SCHEMA);
    // A polyglot function is host code a later SELECT can invoke, so defining one takes security-admin on top of
    // UPDATE_SCHEMA - the DEFINE FUNCTION ... LANGUAGE js gate (GHSA-vwjc-v7x7-cm6g), held here as well so a direct
    // call to this public method is no way around it.
    if (function instanceof PolyglotFunctionDefinition)
      database.checkPermissionsOnDatabase(SecurityDatabaseUser.DATABASE_ACCESS.UPDATE_SECURITY);
    // A call by the name of a built-in always runs the built-in, so a function defined under it would never be called
    FunctionLibraryFactory.checkNotBuiltInName(libraryName, function.getName());
    // A body that does not parse is refused here, while the caller can still be told (issue #14692), before the recording session
    // as CREATE TRIGGER refuses its own (issue #12904): accepted, the function failed every call
    FunctionLibraryFactory.checkBodyParses(database, libraryName, function);
    recordFileChanges(() -> {
      final String creator = CreatorScope.current(database);
      final FunctionLibraryDefinition existing = functionLibraries.get(libraryName);
      if (existing != null) {
        if (newLibrary != null)
          throw new AlreadyExistsException(AlreadyExistsException.Kind.FUNCTION_LIBRARY,
              "Function library '" + libraryName + "' already registered");
        // A library holds functions of its own language only (issue #8423): checked here, under the schema's lock, so
        // a library dropped and recreated in another language since the caller looked is refused too
        final String functionLanguage = FunctionLibraryFactory.languageOf(function);
        if (functionLanguage != null)
          FunctionLibraryFactory.checkLibraryLanguage(existing, functionLanguage);
        // One already there is refused by the library, and keeps its creator
        if (!existing.hasFunction(function.getName()))
          setFunctionCreator(function, creator);
        existing.registerFunction(function);
      } else {
        if (newLibrary == null)
          throw new UnknownFunctionException(libraryName, "Function library '" + libraryName + "' not defined");
        setFunctionCreator(newLibrary, creator);
        setFunctionCreator(function, creator);
        newLibrary.registerFunction(function);
        functionLibraries.put(libraryName, newLibrary);
      }
      return null;
    }, () -> sizeOfFunction(libraryName, function));
  }

  /** What the definition of {@code function} adds to the schema document, the library it may be the first one of included. */
  private static long sizeOfFunction(final String libraryName, final FunctionDefinition function) {
    long size = 2L * SchemaDocumentSize.PROPERTY_SIZE + 2L * SchemaValueSize.of(libraryName) + 2L * SchemaValueSize.of(function.getName());
    final String[] parameters;
    switch (function) {
    case SQLFunctionDefinition sql -> {
      size += SchemaValueSize.of(sql.getImplementation());
      parameters = sql.getParameters();
    }
    case CypherFunctionDefinition cypher -> {
      size += SchemaValueSize.of(cypher.getImplementation());
      parameters = cypher.getParameters();
    }
    case PolyglotFunctionDefinition polyglot -> {
      size += SchemaValueSize.of(polyglot.getImplementation());
      parameters = polyglot.getParameters();
    }
    default -> parameters = null;
    }
    if (parameters != null)
      for (final String parameter : parameters)
        size += SchemaValueSize.of(parameter) + 1L;
    return size;
  }

  /**
   * What a type rename adds to the schema document: its buckets, its indexes, its files, the views and the other types repeat
   * the name. Renders the document to count them: only a longer name on a database that limits the document pays for it.
   */
  long growthOfTypeRename(final String oldName, final String newName) {
    final long longer = SchemaValueSize.of(newName) - SchemaValueSize.of(oldName);
    if (longer <= 0L)
      return longer;
    final String document = toJSON().toString();
    long occurrences = 0L;
    for (int i = document.indexOf(oldName); i >= 0; i = document.indexOf(oldName, i + oldName.length())) {
      final int end = i + oldName.length();
      if ((i == 0 || !Character.isLetterOrDigit(document.charAt(i - 1))) && (end == document.length()
          || !Character.isLetterOrDigit(document.charAt(end))))
        ++occurrences;
    }
    return longer * occurrences;
  }

  /** What the definition of a type takes in the schema document, zero when there is no such type. */
  private long sizeOfType(final String typeName) {
    final LocalDocumentType type = typeMap().get(typeName);
    return type != null ? SchemaValueSize.ofEntry(type.getName(), type.toJSON()) : 0L;
  }

  /** What the definitions of the indexes take in the schema document. */
  long sizeOfIndexes(final Collection<String> indexNames) {
    long size = 0L;
    for (final String indexName : indexNames) {
      final IndexInternal index = lookupIndex(indexName);
      if (index instanceof TypeIndex typeIndex)
        for (final IndexInternal onBucket : typeIndex.getIndexesOnBuckets())
          size += SchemaValueSize.ofEntry(onBucket.getName(), onBucket.toJSON());
      else if (index != null)
        size += SchemaValueSize.ofEntry(index.getName(), index.toJSON());
    }
    return size;
  }

  /**
   * Removes a user-defined function from its library: the schema change behind {@code DELETE FUNCTION}. Runs inside a
   * schema recording session for the reason {@link #defineFunction} does (issue #8404). It is for the user who created the function, or
   * for one who may update the security. A function is replaced by deleting it and defining it again.
   *
   * @throws SecurityException        if the function has another creator, or none recorded, and the user may not update the security
   * @throws UnknownFunctionException if the library is not defined
   */
  public void deleteFunction(final String libraryName, final String functionName) {
    database.checkPermissionsOnDatabase(SecurityDatabaseUser.DATABASE_ACCESS.UPDATE_SCHEMA);
    recordFileChanges(() -> {
      final FunctionLibraryDefinition<?> library = getFunctionLibrary(libraryName);
      if (library.getLanguage() != null && library.hasFunction(functionName))
        checkIsCreatorOrMayUpdateSecurity(library.getFunction(functionName), "function '" + libraryName + "." + functionName + "'");
      library.unregisterFunction(functionName);
      return null;
    });
  }

  private void checkMayRemoveFunctionLibrary(final FunctionLibraryDefinition<?> library) {
    checkIsCreatorOrMayUpdateSecurity(library, "function library '" + library.getName() + "'");
    for (final FunctionDefinition function : library.getFunctions())
      checkIsCreatorOrMayUpdateSecurity(function, "function '" + library.getName() + "." + function.getName() + "'");
  }

  /** @param member the function or the library to replace or remove */
  private void checkIsCreatorOrMayUpdateSecurity(final Object member, final String what) {
    final String creator = member instanceof final FunctionMemberWithCreator withCreator ? withCreator.getCreator() : null;
    final String caller = CreatorScope.current(database);
    if (CreatorScope.isRecorded(creator) && creator.equals(caller))
      return;
    try {
      database.checkPermissionsOnDatabase(SecurityDatabaseUser.DATABASE_ACCESS.UPDATE_SECURITY);
    } catch (final SecurityException e) {
      throw new SecurityException("User '" + caller + "' is not allowed to replace or remove the " + what
          + ": it was not created by this user, so the permission to update the security is needed", e);
    }
  }

  private static void setFunctionCreator(final Object member, final String creator) {
    if (member instanceof final FunctionMemberWithCreator withCreator)
      withCreator.setCreator(creator);
  }

  /**
   * Takes the creators of the default values out of {@code schema}, a schema document that comes from another server, as
   * {@link #removeFunctionCreators} does for the functions.
   *
   * @return the names of the properties that had one, as {@code type.property}
   */
  public static Set<String> removeDefaultCreators(final JSONObject schema) {
    final Set<String> changed = new TreeSet<>();
    if (schema.get(TYPES, null) instanceof final JSONObject types)
      for (final String typeName : types.keySet())
        if (types.get(typeName, null) instanceof final JSONObject type
            && type.get("properties", null) instanceof final JSONObject properties)
          for (final String propertyName : properties.keySet())
            if (properties.get(propertyName, null) instanceof final JSONObject property
                && property.remove(AbstractProperty.DEFAULT_CREATOR) != null)
              changed.add(typeName + "." + propertyName);
    return changed;
  }

  /**
   * Takes the creators of the function libraries and of their functions out of {@code schema}, a schema document that comes from another
   * server: a creator is recorded by name, and the name is of a user of that server.
   *
   * @return the names of the libraries that had one
   */
  public static Set<String> removeFunctionCreators(final JSONObject schema) {
    final Set<String> changed = new TreeSet<>();
    if (schema.get("functions", null) instanceof final JSONObject libraries)
      for (final String libraryName : libraries.keySet())
        if (libraries.get(libraryName, null) instanceof final JSONObject library) {
          if (library.remove(FunctionMemberWithCreator.CREATOR) != null)
            changed.add(libraryName);
          if (library.get("functions", null) instanceof final JSONObject functions)
            for (final String functionName : functions.keySet())
              if (functions.get(functionName, null) instanceof final JSONObject function
                  && function.remove(FunctionMemberWithCreator.CREATOR) != null)
                changed.add(libraryName);
        }
    return changed;
  }

  @Override
  public Iterable<FunctionLibraryDefinition> getFunctionLibraries() {
    return functionLibraries.values();
  }

  @Override
  public boolean hasFunctionLibrary(final String name) {
    return functionLibraries.containsKey(name);
  }

  public FunctionLibraryDefinition getFunctionLibrary(final String name) {
    final FunctionLibraryDefinition flib = functionLibraries.get(name);
    if (flib == null)
      throw new UnknownFunctionException(name, "Function library '" + name + "' not defined");
    return flib;
  }

  @Override
  public FunctionDefinition getFunction(final String libraryName, final String functionName) {
    return getFunctionLibrary(libraryName).getFunction(functionName);
  }

  public void setMigratedFileId(final int oldFileId, final int newFileId) {
    setMigratedFileId(oldFileId, newFileId, true);
  }

  public void setMigratedFileId(final int oldFileId, final int newFileId, final boolean saveConfiguration) {
    LogManager.instance().log(this, Level.FINE, "Migrating file id %d to %d", null, oldFileId, newFileId);
    migratedFileIds.put(oldFileId, newFileId);
    if (saveConfiguration)
      saveConfiguration();
  }

  /** Withdraws a migration {@link #setMigratedFileId} recorded, for a swap undone before the schema naming it was saved. */
  public void removeMigratedFileId(final int oldFileId, final int newFileId) {
    migratedFileIds.remove(oldFileId, newFileId);
  }

  public Integer getMigratedFileId(final int oldFileId) {
    return migratedFileIds.get(oldFileId);
  }

  /**
   * Key of the bucket-level index entry in {@code schema.json} carrying the name an LSM index answers to, written only
   * when that name differs from the file the entry is keyed by (issue #9213). See {@link LSMTreeIndex#restoreLogicalName}.
   */
  static final String LOGICAL_INDEX_NAME = "logicalName";

  /**
   * Key of the schema member that maps the current file of a MANUAL (type-less) LSM index to the name its creator gave
   * it, written only for an index whose name differs from its file's, i.e. one a compaction has swapped (issue #9434).
   * A manual index has no type entry to carry a {@link #LOGICAL_INDEX_NAME}, so without this a restart named it after
   * its post-compaction file.
   */
  static final String MANUAL_INDEXES = "manualIndexes";

  /**
   * Key of the first file id never handed out, written only when it is past the highest file the database holds, i.e. when
   * the highest files were dropped (issue #11240). See {@link FileManager#getNextFileIdPastDroppedFiles()}.
   */
  static final String NEXT_FILE_ID = "nextFileId";

  /** Key of {@link #formerFileNames}, written only once a file of the database has been renamed. */
  static final String FORMER_FILE_NAMES = "formerFileNames";

  /**
   * Ids kept free past the last known file when a bucket was not found and the schema does not say which ids were handed out (saved by
   * a version before issue #16270): the id of the missing file is only in its name. More files than these would have to be created and
   * dropped before the external bucket, with no later one left, for its id to be past them.
   */
  private static final int IDS_RESERVED_FOR_MISSING_FILES = 16_384;

  /** What {@link #recordExternalBucketDirectories()} wrote last, null before the first time. */
  private Set<File> recordedExternalBucketDirectories;

  /** The directories an open found external buckets in that may be of another database, null before the first look. */
  private volatile Set<File> contestedExternalBucketDirectories;

  /** Whether the external buckets in {@code directory} may be of another database: they are used, but not moved or deleted. */
  public boolean isExternalBucketDirectoryContested(final File directory) {
    final Set<File> contested = contestedExternalBucketDirectories;
    return contested != null && contested.contains(directory.getAbsoluteFile());
  }

  /**
   * Writes down where the external buckets of this database are when it is not in its directory, for whoever deletes or replaces the
   * database once it is closed (issue #16272). A failure is only reported: the files are then left where they are.
   */
  private synchronized void recordExternalBucketDirectories() {
    if (database.getMode() == ComponentFile.MODE.READ_ONLY)
      return;
    final File databaseDirectory = new File(databasePath);
    if (contestedExternalBucketDirectories == null)
      contestedExternalBucketDirectories = findContestedExternalBucketDirectories(databaseDirectory);
    final Set<File> directories = new TreeSet<>();
    // THE RECORD OF AN EARLIER OPEN STANDS UNTIL IT IS KNOWN WHOSE FILES THESE ARE
    boolean missing = !contestedExternalBucketDirectories.isEmpty();
    for (final LocalDocumentType type : typeMap().values())
      missing |= !type.getMissingExternalBuckets().isEmpty();
    // EVERY BUCKET AND NOT THE ONES OF THE TYPES: ONE CAN OUTLIVE ITS TYPE, AND ANOTHER TAKE IT LATER
    for (final Bucket loaded : getBuckets())
      if (loaded instanceof LocalBucket bucket && !ExternalBucketFiles.isInDirectory(bucket.getOSFile(), databasePath)
          && !isExternalBucketDirectoryContested(bucket.getOSFile().getAbsoluteFile().getParentFile()))
        directories.add(bucket.getOSFile().getAbsoluteFile().getParentFile());
    final Set<File> before = ExternalBucketFiles.recordedDirectories(databaseDirectory);
    if (before == null && new File(databaseDirectory, ExternalBucketFiles.RECORD_FILE_NAME).exists())
      // IT CANNOT BE READ: WITHOUT IT THE NEXT OPEN WOULD TAKE WHATEVER FILES IT FINDS FOR ITS OWN
      return;
    if (missing || before != null && mayHoldBucketsWithNoType(before)) {
      // THE BUCKETS THIS OPEN DID NOT FIND ARE STILL WHERE AN EARLIER ONE FOUND THEM
      if (before == null && directories.isEmpty())
        return;
      if (before != null)
        directories.addAll(before);
    }
    if (directories.equals(recordedExternalBucketDirectories))
      return;
    try {
      ExternalBucketFiles.record(databaseDirectory, directories);
      recordedExternalBucketDirectories = directories;
    } catch (final IOException e) {
      LogManager.instance().log(this, Level.WARNING,
          "Cannot record where the external buckets of database '%s' are: their files will be left there when it is replaced or deleted while closed",
          e, database.getName());
    }
  }

  /** A bucket detached from its type keeps its external one, and no type is left to tell that an open did not find it. */
  private boolean mayHoldBucketsWithNoType(final Set<File> directories) {
    final Set<String> notFound = new HashSet<>();
    for (final Bucket loaded : getBuckets())
      if (getTypeByBucketId(loaded.getFileId()) == null
          && !(loaded instanceof LocalBucket bucket && bucket.getPurpose() == LocalBucket.Purpose.EXTERNAL_PROPERTY)) {
        final String externalName = InternalBucketNaming.externalPropertyBucketName(loaded.getName());
        if (!existsBucket(externalName))
          notFound.add(externalName);
      }
    return ExternalBucketFiles.mayHold(directories, notFound);
  }

  /** The setting can name the directory of another database with the same name by now, with files this one loads as its own. */
  private Set<File> findContestedExternalBucketDirectories(final File databaseDirectory) {
    final Set<File> recorded = ExternalBucketFiles.recordedDirectories(databaseDirectory);
    if (recorded == null && !new File(databaseDirectory, ExternalBucketFiles.RECORD_FILE_NAME).exists())
      // CREATED NOW, OR LAST OPENED BY A VERSION THAT KEPT NO RECORD: THE FILES IT IS OPENED WITH ARE ITS OWN
      return Set.of();
    // EVERY BUCKET, AS WHEN THE RECORD IS WRITTEN
    final Map<File, List<File>> found = new HashMap<>();
    for (final Bucket loaded : getBuckets())
      if (loaded instanceof LocalBucket bucket && !ExternalBucketFiles.isInDirectory(bucket.getOSFile(), databasePath))
        found.computeIfAbsent(bucket.getOSFile().getAbsoluteFile().getParentFile(), k -> new ArrayList<>()).add(bucket.getOSFile());
    final Set<File> contested = new TreeSet<>();
    for (final Map.Entry<File, List<File>> entry : found.entrySet())
      // WITH A RECORD THAT CANNOT BE READ NOTHING SAYS WHERE THEY WERE
      if (recorded == null || ExternalBucketFiles.isContested(entry.getKey(), entry.getValue(), recorded))
        contested.add(entry.getKey());
    if (!contested.isEmpty())
      LogManager.instance().log(this, Level.SEVERE,
          "Database '%s' kept its external buckets in %s, and now loads the ones in %s, which can be those of another database with the same "
              + "name: check '%s'. They will not be deleted with this database. If they are its own, moved or copied there, delete '%s' in its "
              + "directory while it is closed", null, database.getName(),
          recorded != null ? recorded : "a place that cannot be read any more", contested,
          GlobalConfiguration.EXTERNAL_PROPERTY_BUCKET_PATH.getKey(), ExternalBucketFiles.RECORD_FILE_NAME);
    return contested;
  }

  /**
   * Keeps the ids of the external buckets the load did not find from being handed out (issue #16270). Before the properties are
   * restored, which can create the buckets of a type that has none.
   */
  private void reserveIdsOfMissingExternalBuckets(final JSONObject root) {
    for (final LocalDocumentType type : typeMap().values())
      if (!type.getMissingExternalBuckets().isEmpty()) {
        final FileManager fileManager = database.getFileManager();
        fileManager.reserveFileIdsBelow(
            root.has(NEXT_FILE_ID) ? root.getInt(NEXT_FILE_ID) : fileManager.getNextFileId() + IDS_RESERVED_FOR_MISSING_FILES);
        return;
      }
  }

  /** Records that the component file {@code fileId} was named {@code fileName} before a rename, see {@link #formerFileNames}. */
  public void addFormerFileName(final int fileId, final String fileName) {
    formerFileNames.computeIfAbsent(fileId, k -> ConcurrentHashMap.newKeySet()).add(fileName);
  }

  /** Whether the component file {@code fileId} was named {@code fileName} before a rename, see {@link #formerFileNames}. */
  public boolean isFormerFileName(final int fileId, final String fileName) {
    final Set<String> names = formerFileNames.get(fileId);
    return names != null && names.contains(fileName);
  }

  /** Marks the schema entry of a bucket index a REBUILD INDEX created and has not filled yet, see {@link LSMTreeIndex#isAwaitingFill()}. */
  static final String AWAITING_FILL = "awaitingFill";

  /** Current file name -> logical name of every manual LSM index a compaction renamed, in file name order. */
  private Map<String, String> manualIndexLogicalNames() {
    final Map<String, String> result = new TreeMap<>();
    for (final IndexInternal index : indexesDuringLoad()) {
      if (index.getTypeName() != null)
        continue;
      final LSMTreeIndex lsm = lsmTreeIndexOf(index);
      if (lsm != null && !lsm.getName().equals(lsm.getMostRecentFileName()))
        result.put(lsm.getMostRecentFileName(), lsm.getName());
    }
    result.putAll(lostManualIndexNames);
    return result;
  }

  /** Gives the manual LSM indexes this load has just built from their files the names they were created with (issue #9434). */
  private void restoreManualIndexNames(final JSONObject root) {
    lostManualIndexNames = Map.of();
    if (!root.has(MANUAL_INDEXES) || root.isNull(MANUAL_INDEXES))
      return;
    final Map<String, String> lost = new HashMap<>();
    final JSONObject manual = root.getJSONObject(MANUAL_INDEXES);
    for (final String fileName : manual.keySet()) {
      if (!openLoadDone)
        indexEntriesReadAtLoad.add(fileName);
      final IndexInternal index = lookupIndex(fileName);
      if (index != null)
        restoreLogicalIndexName(fileName, manual.getString(fileName), index);
      else if (isHeaderlessIndexFile(database.getFileManager().getFileByComponentName(fileName))
          && lookupIndex(manual.getString(fileName)) == null)
        // left out for a missing first page: its name is kept, it is the one the index is dropped by (issue #16253)
        lost.put(fileName, manual.getString(fileName));
    }
    if (!lost.isEmpty())
      lostManualIndexNames = lost;
  }

  /**
   * The {@link LSMTreeIndex} behind a bucket-level index - itself, or the one a full-text, geospatial or sparse vector
   * index wraps - or {@code null} for any other index type.
   */
  static LSMTreeIndex lsmTreeIndexOf(final IndexInternal index) {
    return index.getComponent() instanceof LSMTreeIndexMutable mutable ? mutable.getMainIndex() : null;
  }

  /**
   * Adds {@link #LOGICAL_INDEX_NAME} to a bucket-level index entry when the LSM index answers to a name other than its
   * current file's, which is the case after any compaction (issue #9213). An index that never compacted gets nothing, so
   * its entry is unchanged.
   */
  static void putLogicalIndexName(final IndexInternal index, final JSONObject indexJSON) {
    final LSMTreeIndex lsm = lsmTreeIndexOf(index);
    if (lsm != null && !lsm.getName().equals(lsm.getMostRecentFileName()))
      indexJSON.put(LOGICAL_INDEX_NAME, lsm.getName());
    else if (index instanceof HashIndex hashIndex && !hashIndex.getName().equals(hashIndex.getMostRecentFileName()))
      // a hash index rebuilt in place keeps its name on a new file
      indexJSON.put(LOGICAL_INDEX_NAME, hashIndex.getName());
  }

  /**
   * The index a bucket-level {@code schema.json} entry resolves to: by the file it is keyed by, or - for an LSM index an
   * earlier load or the live schema already registered under its logical name - by {@link #LOGICAL_INDEX_NAME}.
   */
  private IndexInternal lookupIndexEntry(final String fileName, final JSONObject indexJSON) {
    final IndexInternal byFile = lookupIndex(fileName);
    if (byFile != null)
      return byFile;
    return lookupIndex(indexJSON.getString(LOGICAL_INDEX_NAME, null));
  }

  /**
   * Gives an LSM index this load has just built from its file the name it answered to when the schema was saved, and
   * re-keys it under that name (issue #9213). Without this a restart, and the full {@code load()} an HA follower takes
   * for a compaction entry, named the index after its post-compaction file while the live instance kept its name.
   * <p>
   * Only an instance still named after its file is touched: that is one this load built, not yet published, so no
   * transaction can have queued entries under the file name. One an incremental load kept is found by its logical name
   * by the caller and never reaches here with a different name.
   */
  private void restoreLogicalIndexName(final String fileName, final String logicalName, final IndexInternal index) {
    if (logicalName == null || logicalName.equals(index.getName()))
      return;

    final LSMTreeIndex lsm = lsmTreeIndexOf(index);
    if (lsm != null) {
      if (!fileName.equals(lsm.getName()))
        return;
      lsm.restoreLogicalName(logicalName);
    } else if (index instanceof HashIndex hashIndex && fileName.equals(hashIndex.getName()))
      hashIndex.restoreLogicalName(logicalName);
    else
      return;
    publishIndexDuringLoad(logicalName, index);
    removeIndexDuringLoad(fileName);
  }

  /**
   * Re-keys {@code indexMap} after an index changed the name it answers to, so the schema keeps resolving it under
   * {@link IndexInternal#getName()} at every moment of its life.
   * <p>
   * Only {@link com.arcadedb.index.vector.LSMVectorIndex} renames itself: it is named after the component file it
   * holds and a compaction swaps that file in, a rename every node has to follow or a leader's schema stops matching
   * the followers that rebuilt the index from the file it shipped them. Every other index type keeps its creation
   * name for life, which is why this had no counterpart before.
   * <p>
   * Leaving the map keyed by the retired name is not a cosmetic inconsistency: index maintenance is queued on
   * {@link com.arcadedb.database.TransactionIndexContext} under {@code index.getName()}, and its {@code commit()}
   * opens by discarding the lanes of indexes the schema no longer knows - the TYPE DROP case. A freshly compacted
   * vector index matched that filter exactly, so the first writes after a {@code COMPACT INDEX} were dropped without
   * a word while the records themselves were written (issue #6105).
   * <p>
   * The new name is published BEFORE the old one is retired, so a concurrent lookup sees the index under one name or
   * transiently under both, never under neither. The removal is conditional on the value so a name already taken over
   * by another index - two components can only share a name after a hand-edited or restored schema, but the map is
   * the only thing standing between that and a lost registration - is left alone.
   *
   * @param oldName the name the index was registered under
   * @param index   the index, already answering to its new name
   */
  public void indexRenamed(final String oldName, final IndexInternal index) {
    final String newName = index.getName();
    if (newName == null || newName.equals(oldName))
      return;

    // Never over another index: the map is the only way to reach it (issue #10751). A type rename refuses this before it starts
    final IndexInternal holder = indexMap.get(newName);
    if (holder != null && holder != index)
      throw new AlreadyExistsException(AlreadyExistsException.Kind.INDEX,
          "Cannot rename index '" + oldName + "' to '" + newName + "': an index with that name already exists");

    LogManager.instance().log(this, Level.FINE, "Index '%s' renamed to '%s'", null, oldName, newName);

    indexMap.put(newName, index);
    if (oldName != null) {
      indexMap.remove(oldName, index);
      // The registration follows the index: a transaction that wrote before it was bound still owes it entries after a rename of its type
      database.getTransactionManager().indexRenamed(oldName, newName);
    }
  }

  public boolean isDirty() {
    return dirtyGeneration.get() > savedGeneration;
  }

  public File getConfigurationFile() {
    return configurationFile;
  }

  public long getVersion() {
    return versionSerial.get();
  }

  /**
   * How many times a change of this schema asked for it to be saved, whether the file was written or not. {@link #getVersion()} moves
   * only when the file is written, which a transaction in progress postpones to its commit, so inside a transaction the version cannot
   * tell that a statement changed the schema and this can (issue #14550). A change that asks for no save (a statement that finds the
   * schema as it wants it) leaves it where it was.
   */
  public long getSaveRequests() {
    return saveRequests.get();
  }

  public synchronized void update(final JSONObject newSchema) throws IOException {
    // Validate before touching either file: getLong() throws on a non-numeric or explicitly null value, and a
    // rejected schema must leave both generations exactly as they were. An ABSENT version keeps the current one,
    // which is why the default-value getter cannot be used here - it treats an explicit null as absent too.
    final long newVersion = newSchema.has("schemaVersion") ? newSchema.getLong("schemaVersion") : versionSerial.get();
    writeSchemaFile(newSchema.toString(), newVersion);
  }

  /** Publishes {@code latestSchema} as the schema file of version {@code newVersion}, keeping the previous one aside. */
  private synchronized void writeSchemaFile(final String latestSchema, final long newVersion) throws IOException {
    final boolean everyDropIsPublished = !isFrameOpenOnAnotherThread();
    final String droppedWithChecksum = writeDroppedFilesManifest(latestSchema, everyDropIsPublished);

    if (configurationFile.exists()) {
      // #6114: A COPY, NOT A RENAME. The rename this replaces moved schema.json out of the way and only then wrote
      // the new one, so between the two statements schema.json DID NOT EXIST and while the writer ran it was
      // truncated. A crash in that window left a database whose schema file was missing - recoverable only from
      // schema.prev.json - and any concurrent reader (the backup's lock-free t0 configuration capture, the HA
      // snapshot ship) could observe nothing, or half a JSON document. The copy is atomic on the target:
      // schema.prev.json is what readConfiguration() falls back TO, so it can never be half-written. It is a byte copy
      // - the same bytes, so no charset from setEncoding() is applied to it on the way out - and NOT a hard link
      // (#11097): a file system can accept a link and still lose the data under the second name once the first is
      // replaced, which would leave the recovery copy unreadable.
      //
      // #8635: WITHOUT ITS OWN DIRECTORY FSYNC. The write of schema.json below publishes into the same directory and
      // fsyncs it, which makes this rename durable too, so a second fsync here was a full device flush bought for
      // nothing on every schema change. In between, a power failure leaves schema.prev.json holding either the
      // generation before this one or the one before that - complete either way - next to a schema.json that the
      // atomic write guarantees is complete, so the fallback it exists for is never needed in that window.
      //
      // #11514: AND WITHOUT ITS OWN DATA FSYNC, once this open has seen the primary published by an atomic rename. The copy
      // is read back only when schema.json is missing, empty or unreadable, and the publication below never leaves it so:
      // fsync'd temporary file, atomic rename, directory fsync. Flushing the copy on every DDL statement was a full device
      // flush paid for a double fault, so it is deferred to where it is owed: close() makes it durable once
      // (syncPreviousSchemaCopy), and an open after a crash re-secures it (securePreviousSchemaCopyAfterCrash), rebuilding
      // it from the primary when its bytes did not reach the disk. Until this open has seen an atomic publication - its
      // first write, or a file store that cannot rename atomically, where the primary CAN be left missing or partial - the
      // copy is flushed as before, because then it is the one file a recovery relies on.
      final File copy = getPreviousSchemaCopyFile();
      if (primaryPublishedAtomically) {
        FileUtils.atomicCopyFileUnsynced(configurationFile, copy);
        previousSchemaCopyUnsynced = true;
      } else {
        FileUtils.atomicCopyFile(configurationFile, copy, false);
        previousSchemaCopyUnsynced = false;
      }
      // A copy of the current primary is published: whatever the recovery could not rebuild has been replaced
      previousSchemaCopyNeedsRebuild = false;
    }

    // The primary is replaced by an atomic rename, so a reader sees either this generation or the previous one.
    // Shared (#15518): the schema holds no secret, and another OS user must be able to open the database.
    //
    // UTF-8 UNCONDITIONALLY, NOT `encoding`. readConfiguration() reads this file back with `encoding`, but that field
    // is a transient per-instance setting that is never persisted and starts every open at DEFAULT_ENCODING: a file
    // written in anything else would be unreadable on the next open unless the caller happened to re-apply
    // setEncoding() first. So `encoding` is a READ-side compatibility knob for a legacy file, and every write
    // normalises the primary back onto UTF-8 - which is also what makes the recovery in readConfiguration() self-heal
    // a legacy database instead of perpetuating its charset. This replaces a FileWriter that used the JVM's DEFAULT
    // charset, which was asymmetric with the reader on any platform whose default is not UTF-8 (issue #6114).
    primaryPublishedAtomically = FileUtils.atomicWriteSharedFile(configurationFile, latestSchema);

    documentSize.saved();

    // #15775: THE SCHEMA ON DISK NAMES THE FILES AS THEY ARE NOW, SO THE MOVES A RENAME LISTED ARE PUBLISHED
    forgetPublishedFileRenames();

    // Only after the bytes are on disk: a failed publication must not leave the in-memory version claiming a
    // generation that no file holds.
    versionSerial.set(newVersion);

    database.getExecutionPlanCache().invalidate();
    // The OpenCypher plan cache embeds schema-derived physical operators (index-seek vs scan, bucket
    // sets, cost estimates), so a schema change - including one received from the HA leader via this
    // update() path - must flush it too. The Cypher statement cache holds only the syntactic AST and
    // is schema-independent, so it is intentionally left untouched (same as SQL's statement cache).
    database.getCypherPlanCache().invalidate();

    if (droppedWithChecksum != null)
      deletePublishedDrops(droppedWithChecksum, everyDropIsPublished);
  }

  /**
   * Lists, before {@code latestSchema} replaces the schema on disk, the files it no longer names (issue #14339): a crash past the
   * replacement leaves their deletion to the next open. A file an earlier schema dropped already keeps its checksums, so a crash on
   * either side of this save still finishes its deletion.
   *
   * @param everyDropIsPublished {@code false} when {@code latestSchema} can still name files that are queued, see
   *                             {@link #isFrameOpenOnAnotherThread()}
   *
   * @return the checksum of {@code latestSchema}, or {@code null} when there is no dropped file left
   */
  private String writeDroppedFilesManifest(final String latestSchema, final boolean everyDropIsPublished) throws IOException {
    final FileManager fileManager = database.getFileManager();
    if (publishedDrops.isEmpty() && !fileManager.hasPendingDrops())
      return null;

    // One the open left there is in use when a file was created at its path since
    if (!publishedDrops.isEmpty())
      for (final ComponentFile file : fileManager.getFiles())
        if (file != null)
          publishedDrops.remove(Path.of(file.getFilePath()).toAbsolutePath().normalize());

    final Map<Path, List<String>> drops = new LinkedHashMap<>(publishedDrops);
    if (everyDropIsPublished)
      for (final Path path : fileManager.getPendingDrops())
        drops.putIfAbsent(path, List.of());
    if (drops.isEmpty())
      return null;

    final String checksum = DroppedFilesManifest.checksumOf(latestSchema.getBytes(StandardCharsets.UTF_8));
    final Path directory = absoluteDatabasePath();
    final List<DroppedFilesManifest.Entry> entries = new ArrayList<>(drops.size());
    for (final Map.Entry<Path, List<String>> drop : drops.entrySet())
      entries.add(DroppedFilesManifest.Entry.of(directory, drop.getKey(), withChecksum(drop.getValue(), checksum)));

    FailPoints.hit(FailPoints.SCHEMA_BEFORE_DROP_MANIFEST);
    DroppedFilesManifest.write(directory, entries);
    dropsInManifest.clear();
    dropsInManifest.addAll(drops.keySet());
    FailPoints.hit(FailPoints.SCHEMA_AFTER_DROP_MANIFEST);
    return checksum;
  }

  /**
   * Deletes the files the schema just written dropped. Nothing here fails the save, which is done: what stays on disk stays listed,
   * for the next save or the next open.
   */
  private void deletePublishedDrops(final String schemaChecksum, final boolean everyDropIsPublished) {
    final FileManager fileManager = database.getFileManager();
    if (everyDropIsPublished)
      for (final Path path : fileManager.getPendingDrops())
        // A file still queued from an earlier publication (its deletion failed) keeps the evidence it has
        publishedDrops.putIfAbsent(path, List.of());
    // Every schema saved since the publication is kept, not only the one on disk: a copy that took schema.json between two saves finds
    // the checksum of the one it took (see droppedFilesNotNamedBy). None of them names the file, since a path taken again leaves the map
    publishedDrops.replaceAll((path, previous) -> withChecksum(previous, schemaChecksum));

    FailPoints.hit(FailPoints.SCHEMA_AFTER_DROP_PUBLISHED);

    // Only under the database write lock, which keeps every other frame out: the queue holds nothing but what this schema dropped. A
    // save made without it (a transaction end, a compaction, the build state of a vector index) leaves the files to the next one
    if (everyDropIsPublished && database.getEmbedded() instanceof LocalDatabase local && local.isWriteLockedByCurrentThread())
      fileManager.deletePendingDrops();
    forgetDeletedDrops();
  }

  /**
   * {@code checksums} with {@code checksum} last, keeping the {@link #CHECKSUMS_KEPT_PER_DROP} most recent: the evidence a copy taken
   * while a few saves ran needs, without a list that grows with every save a file that cannot be deleted outlives.
   */
  private static List<String> withChecksum(final List<String> checksums, final String checksum) {
    if (checksums.contains(checksum))
      return checksums;
    final int from = Math.max(0, checksums.size() + 1 - CHECKSUMS_KEPT_PER_DROP);
    final List<String> result = new ArrayList<>(checksums.size() + 1 - from);
    result.addAll(checksums.subList(from, checksums.size()));
    result.add(checksum);
    return List.copyOf(result);
  }

  /**
   * Takes the files that are gone out of the manifest, and removes it once none is left. The manifest must not go on listing one: a
   * file created or moved there before the next save would be deleted by the open that follows a crash. One that cannot be written
   * again keeps its names refused, see {@link #publishDropsInTheWayOf(Path)}.
   */
  private void forgetDeletedDrops() {
    final Set<Path> queued = new HashSet<>(database.getFileManager().getPendingDrops());
    final Set<Path> directories = new HashSet<>();
    final Path databaseDirectory = absoluteDatabasePath();
    for (final Iterator<Path> paths = publishedDrops.keySet().iterator(); paths.hasNext(); ) {
      final Path path = paths.next();
      // Not Files.exists, which answers false too when the directory denies access, and not a file of a directory that is not there
      if (!queued.contains(path) && DroppedFilesManifest.isKnownToBeGone(databaseDirectory, path)) {
        directories.add(path.getParent());
        paths.remove();
      }
    }

    // Before the manifest goes, or is written without them: a file back after a power loss would have nothing left to explain it
    for (final Path directory : directories)
      FileUtils.forceDirectory(directory);

    if (dropsInManifest.equals(publishedDrops.keySet()))
      return;

    try {
      rewriteDroppedFilesManifest();
    } catch (final IOException e) {
      LogManager.instance().log(this, Level.WARNING,
          "Cannot update the manifest of dropped files of database '%s': it still lists files that are gone", e, database.getName());
    }
  }

  /** Writes the manifest again with what is left to delete, or removes it when nothing is. It is on disk when this returns. */
  private void rewriteDroppedFilesManifest() throws IOException {
    final Path databaseDirectory = absoluteDatabasePath();
    if (publishedDrops.isEmpty())
      DroppedFilesManifest.remove(databaseDirectory);
    else {
      final List<DroppedFilesManifest.Entry> entries = new ArrayList<>(publishedDrops.size());
      for (final Map.Entry<Path, List<String>> drop : publishedDrops.entrySet())
        entries.add(DroppedFilesManifest.Entry.of(databaseDirectory, drop.getKey(), drop.getValue()));
      DroppedFilesManifest.write(databaseDirectory, entries);
    }
    dropsInManifest.clear();
    dropsInManifest.addAll(publishedDrops.keySet());
  }

  /**
   * Starts the swap of an index compaction (issue #14339), unless a schema change of another thread is open: the save of the swap would
   * be postponed to the end of that change, and the commits made in between would go to a file the schema on disk does not name. A
   * change that starts during the swap waits for {@link #endIndexSwap()}. The database lock the swap takes does the same, except when
   * locking is off.
   *
   * @return {@code false} when a schema change of another thread is open: nothing was started
   */
  public synchronized boolean beginIndexSwap() {
    if (isFrameOpenOnAnotherThread())
      return false;
    indexSwapThreads.add(Thread.currentThread());
    return true;
  }

  /** Ends the swap {@link #beginIndexSwap()} started, letting in a schema change that waits for it. */
  public synchronized void endIndexSwap() {
    indexSwapThreads.remove(Thread.currentThread());
    notifyAll();
  }

  /** Ends the ownership of the frame of this thread, letting in a frame of another thread that waits for it (issue #14339). */
  private synchronized void releaseFrame() {
    frameOwner = null;
    notifyAll();
  }

  private boolean isIndexSwapInProgressOnAnotherThread() {
    for (final Thread thread : indexSwapThreads)
      if (thread != Thread.currentThread())
        return true;
    return false;
  }

  /**
   * Whether a schema change is open on any thread (issue #14339). A compaction it refused is scheduled again only when it is over: with
   * the locks off ({@code arcadedb.backup.enabled=false}) nothing else holds the retry back, and it would merge and give up again for as
   * long as the change lasts. The change ends its frame before it releases the database lock, which schedules the refused compactions.
   */
  public boolean isChangeOpen() {
    return bucketMapsWriter != null;
  }

  /**
   * Whether a schema change of another thread is running, so that the schema a thread without the database write lock saves now can
   * still name the files that change has queued. Asked under this monitor, which the change takes to start and for its own save.
   */
  private boolean isFrameOpenOnAnotherThread() {
    final Thread writer = bucketMapsWriter;
    return writer != null && writer != Thread.currentThread();
  }

  private File getPreviousSchemaCopyFile() {
    return new File(databasePath + File.separator + SCHEMA_PREV_FILE_NAME);
  }

  /**
   * Makes the recovery copy published by the schema writes of this open durable, once, if any of them deferred its flush
   * (issue #11514). Called by {@link #close()}: a clean close is what lets the next open trust the copy without a recovery.
   * Both the content and the directory entry are flushed: a write whose primary publication failed, or a process that died
   * between the two publications, left the copy's rename without the directory fsync that normally follows it.
   * <p>
   * A failure is logged, never thrown, and leaves the flush owed ({@link #isPreviousSchemaCopyUnsynced()}), so the database
   * close keeps its lock file and the next open re-secures the copy as after a crash.
   */
  synchronized void syncPreviousSchemaCopy() {
    if (!previousSchemaCopyUnsynced)
      return;
    try {
      final File copy = getPreviousSchemaCopyFile();
      if (previousSchemaCopyNeedsRebuild)
        // The recovery of this open could not rebuild a copy lost in the crash: flushing what is there would secure nothing
        FileUtils.atomicCopyFile(configurationFile, copy);
      else if (copy.exists())
        syncCopyAndItsName(copy);
      previousSchemaCopyUnsynced = false;
      previousSchemaCopyNeedsRebuild = false;
    } catch (final IOException e) {
      LogManager.instance().log(this, Level.WARNING,
          "Cannot flush the recovery copy '%s' of the schema of database '%s': the next open will re-secure it (%s)", e,
          SCHEMA_PREV_FILE_NAME, database.getName(), e.getMessage());
    }
  }

  /**
   * Whether a schema write of this open left the recovery copy unflushed and no flush has made it durable since (issue #11514).
   * Read by the database close after {@link #close()}: still {@code true} there means the close-time flush failed, and the lock
   * file is kept so the next open runs the recovery that re-secures the copy.
   */
  public synchronized boolean isPreviousSchemaCopyUnsynced() {
    return previousSchemaCopyUnsynced;
  }

  /**
   * Re-secures the recovery copy at an open that follows a crash (issue #11514). The writes before the crash may have deferred
   * its flush, so its bytes can be lost (a power failure: missing, empty, or blocks never written) or still only in the page
   * cache (a process crash, which a later power failure can still drop). A copy that reads back as a whole schema is kept, so
   * it still holds the generation before the current one, and flushed with its directory entry; anything else, a missing copy
   * included, is rebuilt, flushed, from the primary.
   * <p>
   * Only over a primary this open read whole: one damaged or missing has been read from the copy, which is then all there is.
   * A failure is logged, never thrown, and leaves the flush owed to the close, as {@link #syncPreviousSchemaCopy()} does.
   * <p>
   * Internal: public only for {@link com.arcadedb.database.LocalDatabase}'s recovery, its one caller. That recovery is what
   * decides "after a crash", from the lock file a clean close deletes. A power failure that loses that lock file too is one
   * where the copy can stay unflushed: still safe, since the primary is durable and the copy only covers a second fault.
   */
  public synchronized void securePreviousSchemaCopyAfterCrash() {
    if (schemaReadFromPreviousCopy || !configurationFile.exists() || database.getMode() != ComponentFile.MODE.READ_WRITE)
      return;

    final File copy = getPreviousSchemaCopyFile();
    final boolean whole = isWholeSchema(copy);
    try {
      if (whole)
        syncCopyAndItsName(copy);
      else {
        if (copy.exists())
          LogManager.instance().log(this, Level.WARNING,
              "The recovery copy '%s' of the schema of database '%s' did not survive the crash: rebuilding it from '%s'", null,
              SCHEMA_PREV_FILE_NAME, database.getName(), SCHEMA_FILE_NAME);
        FileUtils.atomicCopyFile(configurationFile, copy);
      }
      previousSchemaCopyUnsynced = false;
      previousSchemaCopyNeedsRebuild = false;
    } catch (final IOException e) {
      // Owed to the close, which retries the same repair: a rebuild for a copy that was lost, a flush for one that was not
      previousSchemaCopyUnsynced = true;
      previousSchemaCopyNeedsRebuild = !whole;
      LogManager.instance().log(this, Level.WARNING, "Cannot secure the recovery copy '%s' of the schema of database '%s': %s", e,
          SCHEMA_PREV_FILE_NAME, database.getName(), e.getMessage());
    }
  }

  private static void syncCopyAndItsName(final File copy) throws IOException {
    FileUtils.syncFile(copy);
    FileUtils.forceDirectory(copy.toPath().toAbsolutePath().getParent());
  }

  /**
   * Whether {@code file} reads back as a schema JSON document, as {@link #readConfiguration()} would read it, carrying the
   * {@code schemaVersion}, {@code settings} and {@code types} every save writes and the load requires. A copy without them (a
   * legacy file, or anything else that happens to parse) is rebuilt from the primary, which costs one copy and never loses
   * anything the primary does not hold.
   */
  private boolean isWholeSchema(final File file) {
    if (!file.exists() || file.length() == 0)
      return false;
    try (final FileInputStream fis = new FileInputStream(file)) {
      final JSONObject root = parseSchemaJSON(FileUtils.readStreamAsString(fis, encoding));
      // A member that is there but not an object throws, which the catch below reads as "not whole" too
      return root.has("schemaVersion") && root.getJSONObject("settings", null) != null && root.getJSONObject(TYPES, null) != null;
    } catch (final Exception e) {
      LogManager.instance().log(this, Level.FINE, "Schema file '%s' does not read back whole: %s", null, file, e.toString());
      return false;
    }
  }

  /**
   * Opens ONE schema recording session around {@code callback}, so every DDL statement executed inside it nests into
   * that single frame instead of opening a frame of its own (issue #6990). See {@link Schema#bulkChange(Runnable)}
   * for what that buys and what it costs.
   * <p>
   * WHY THE FAILURE IS SWALLOWED AND RETHROWN. Letting the exception escape the callback would abort the session
   * before it published anything, and the session is the Raft entry boundary: the followers would end up with none of
   * the batch while this node keeps whatever the callback managed to apply to its in-memory schema, which no schema
   * rollback exists to undo. That is a divergence the per-statement path never produces. Catching it here lets the
   * session close normally - the prefix is saved locally and replicated as one entry, so both sides hold the same
   * thing - and the failure is then rethrown unchanged, so the caller still fails. "All of it, or the prefix that
   * succeeded, on every node" is the strongest atomicity available without transactional DDL.
   * <p>
   * ONLY {@link RuntimeException}, NEVER {@link Error}. The argument above rests on the failing statement having
   * thrown from its own validation, before it mutated anything, so the prefix is a state somebody meant to reach.
   * An {@code Error} carries no such promise: it can strike mid-mutation and leave a schema object half-written, and
   * what this method does next - serialize the whole schema and take a synchronous quorum round trip - is exactly the
   * allocation-heavy work an {@code OutOfMemoryError} is telling us not to do. So an {@code Error} propagates and
   * aborts the session unpublished, which is what the per-statement path has always done with it.
   */
  @Override
  public void bulkChange(final Runnable callback) {
    database.checkPermissionsOnDatabase(SecurityDatabaseUser.DATABASE_ACCESS.UPDATE_SCHEMA);

    final RuntimeException[] failure = new RuntimeException[1];

    recordFileChanges(() -> {
      try {
        callback.run();
      } catch (final RuntimeException e) {
        failure[0] = e;
      }
      return null;
    }, true, true, null);

    if (failure[0] != null)
      throw failure[0];
  }

  protected <RET> RET recordFileChanges(final Callable<Object> callback) {
    return recordFileChanges(callback, false, false, null);
  }

  /**
   * @param documentGrowth the bytes the change adds to the schema document, estimated on the high side and negative when it removes
   *                       some: a database that limits the document refuses a change that does not fit before {@code callback} runs.
   *                       Called only on such a database, under the write lock
   */
  protected <RET> RET recordFileChanges(final Callable<Object> callback, final LongSupplier documentGrowth) {
    return recordFileChanges(callback, false, false, documentGrowth);
  }

  /** @param documentGrowth as in {@link #recordFileChanges(Callable, LongSupplier)} */
  protected <RET> RET recordFileChanges(final Callable<Object> callback, final boolean deferIntermediateSchemaSaves,
      final LongSupplier documentGrowth) {
    return recordFileChanges(callback, deferIntermediateSchemaSaves, false, documentGrowth);
  }

  /**
   * @param severalChanges whether {@code callback} makes several changes that can each be refused: their own frames ask whether they
   *                       fit in the schema document. The frames nested in any other one are steps of the change it makes, and are not
   *                       refused half way
   */
  private <RET> RET recordFileChanges(final Callable<Object> callback, final boolean deferIntermediateSchemaSaves,
      final boolean severalChanges, final LongSupplier documentGrowth) {
    // A STEP OF THE LOAD THIS THREAD RUNS. THE CHANGE OF ANY OTHER THREAD MEANWHILE TAKES THE LOCK AND ASKS THE REPLICATED DATABASE BELOW,
    // WHICH REFUSES IT ON A NODE THAT DOES NOT LEAD (issue #16274)
    if (!isSchemaLoaded()) {
      try {
        return (RET) callback.call();
      } catch (final Exception e) {
        throw new DatabaseOperationException("Error on updating the schema", e);
      }
    }

    // A DATABASE OPEN IN READ-ONLY MODE OWNS NOTHING OF ITS DIRECTORY: A SCHEMA CHANGE THROUGH THE JAVA API USED TO CREATE FILES THERE AND, FOR A
    // DROP, DELETE THE FILES OF THE TYPE OR THE INDEX (THE SQL STATEMENTS AND THE RECORD WRITES WERE REFUSED, THIS WAS NOT)
    requireReadWriteMode("change the schema");

    // READ AND MARKED UNDER THE WRITE LOCK, INSIDE THE CALLBACK BELOW (issue #11040): read before the lock, it is stale by
    // the time a caller that waited for the lock decides whether to restore it
    // (a -1 is left only by a frame that failed before it read the generation, so before it marked anything dirty: no restore then)
    final long[] prevGeneration = { -1L };

    final boolean[] executed = new boolean[1];
    final boolean[] keepDirty = new boolean[1];
    final RET result = database.getWrappedDatabaseInstance().recordFileChanges(() -> {
      // A NESTED FRAME (A TYPE CREATION AND THE BUCKET CREATIONS INSIDE IT) IS ONE OF THE THREAD THAT OWNS THE FRAME ENCLOSING IT
      // (#14339): NOT ANY FRAME OPEN, SINCE WITH LOCKING OFF (arcadedb.backup.enabled=false) THE WRITE LOCK DOES NOT KEEP OTHER THREADS
      // OUT. ONLY THIS THREAD SETS THE OWNER TO ITSELF, SO THE READ IS STABLE WITHOUT THE MONITOR
      final boolean outermost = frameOwner != Thread.currentThread();
      if (outermost)
        // UNDER THIS MONITOR, THE ORDER EVERY SAVE UNDER THE WRITE LOCK USES (#7457): A SAVE OF ANOTHER THREAD THAT IS
        // REBUILDING THE BUCKET MAPS FINISHES PUBLISHING THEM BEFORE THIS FRAME CHANGES A TYPE (issue #13696)
        synchronized (this) {
          // #14339: NOR DURING THE SWAP OF AN INDEX COMPACTION OF ANOTHER THREAD, OR THE FRAME OF ANOTHER THREAD, WHICH THE WRITE LOCK
          // DOES NOT KEEP OUT WHEN LOCKING IS OFF: THE SAVE OF THE SWAP WOULD WAIT FOR THE END OF THIS FRAME, AND TWO FRAMES AT ONCE
          // SHARE ONE DEPTH AND ONE DEFERRAL OF THE DROPS. WITH LOCKING ON, THE WRITE LOCK THIS FRAME HOLDS ALREADY KEEPS BOTH OUT, AND
          // THIS NEVER WAITS. WAITED FOR BEFORE THE FRAME CHANGES ANY STATE, SO AN INTERRUPTED WAIT LEAVES NOTHING TO UNDO
          try {
            while (isIndexSwapInProgressOnAnotherThread() || (frameOwner != null && frameOwner != Thread.currentThread()))
              wait();
          } catch (final InterruptedException e) {
            Thread.currentThread().interrupt();
            throw e;
          }
          frameOwner = Thread.currentThread();
          bucketMapsWriter = Thread.currentThread();
        }
      // UNDER THE WRITE LOCK (#14339): SET WHILE THE CALLER STILL WAITED FOR IT, IT POSTPONED THE SAVES OF WHOEVER WAS RUNNING
      final boolean suspendIntermediateSaves = deferIntermediateSchemaSaves && !multipleUpdate;
      // #14339: EVERY STATE CHANGE OF THE FRAME IS MADE INSIDE THE TRY, SO ITS FINALLY UNDOES IT AND RELEASES THE OWNERSHIP CLAIMED ABOVE
      // WHATEVER IS THROWN ON THE WAY IN (AN OutOfMemoryError, A StackOverflowError): LEFT OWNED BY A THREAD NO LONGER IN IT, THE FRAME
      // MADE A FRAME OF ANOTHER THREAD WAIT FOREVER, AND EVERY LATER ONE OF THIS THREAD A NESTED ONE THAT NEVER SAVES. THE LINE ABOVE
      // ONLY READS FIELDS, AND THE DEPTH IS COUNTED FIRST, BY A FIELD WRITE THAT CANNOT THROW, SO THE FINALLY NEVER TAKES BACK A DEPTH
      // THIS FRAME DID NOT ADD
      boolean admittedHere = false;
      boolean applied = false;
      try {
        recordingDepth++;
        prevGeneration[0] = dirtyGeneration.get();
        FailPoints.hit(FailPoints.SCHEMA_FRAME_AFTER_CLAIM);
        dirtyGeneration.updateAndGet(cur -> Math.max(cur, savedGeneration + 1));
        if (outermost) {
          recordingThread = Thread.currentThread();
          recordingSavePending = false;
          // #14339: THE FILES THIS FRAME DROPS ARE DELETED BY THE SAVE THAT PUBLISHES THEIR DROP
          database.getFileManager().beginDeferringDrops();
        }
        // BEFORE THE CHANGE IS APPLIED: NOTHING TAKES IT BACK AFTERWARDS
        admittedHere = documentSize.admit(outermost, severalChanges, documentGrowth);
        if (suspendIntermediateSaves)
          multipleUpdate = true;

        final Object callbackResult = callback.call();
        applied = true;
        executed[0] = true;

        if (suspendIntermediateSaves)
          multipleUpdate = false;

        // #8635: A NESTED FRAME DOES NOT SAVE, IT LEAVES THE SAVE TO THE OUTERMOST ONE. Every DDL nests frames - a
        // type creation opens one per bucket it creates and one per bucket it attaches - and each used to rewrite
        // schema.json on its way out, an fsync'd atomic publication every time: five writes for one CREATE TYPE.
        // Nothing reads the file between the nested frame and the end of the enclosing one: the enclosing frame
        // still holds the database write lock, which is what excludes the observers #7457 is about.
        if (!outermost) {
          recordingSavePending = true;
          // THE MAP saveConfiguration() REFRESHES BEFORE IT POSTPONES: A BUCKET THIS FRAME CREATED OR ATTACHED MUST
          // RESOLVE TO ITS TYPE FOR THE STEPS THAT FOLLOW IN THE ENCLOSING FRAME
          refreshBucketTypeMap();
          return callbackResult;
        }

        // #7457: SAVE schema.json BEFORE THE WRITE LOCK IS RELEASED, NOT AFTER. The callback registered or dropped
        // files in the FileManager, and until the schema file names exactly those files an observer that lists
        // the files and then reads the schema - a backup - archives a schema naming buckets it did not copy. The
        // database write lock is what excludes such an observer, so the save has to happen under it. Taking this
        // schema's monitor under the write lock is the order every DDL that saves from inside its own callback
        // (dropType, dropBucket, the materialized view ones) had already established; the reverse order - the
        // monitor held while waiting for the write lock - is the one no method may take, see dropMaterializedView.
        //
        // UNCONDITIONAL, AS IT WAS OUTSIDE THE LOCK: NOT EVERY IN-MEMORY MUTATION MARKS A GENERATION DIRTY (A TYPE
        // INDEX REGISTERING ITS BUCKET SUB-INDEXES AFTER THEIR OWN SAVES DOES NOT), SO "NOTHING TO SAVE" CANNOT BE
        // READ OFF isDirty() HERE. STILL POSTPONED BY AN OPEN TRANSACTION OR BY multipleUpdate (bulkChange,
        // dropType), WHICH SAVE ONCE AT THEIR OWN END. NOT POSTPONED WHEN THE FRAME DROPPED FILES (#14339)
        recordingThread = null;
        saveAtTheEndOfAFrame();

        // THE LAST STEP UNDER THE WRITE LOCK OF THE OUTERMOST FRAME: THE CHANGE IS APPLIED, ITS FILES REGISTERED OR
        // DROPPED AND schema.json SAVED, AND NOTHING ELSE HAPPENS BEFORE THE LOCK IS RELEASED. A TEST ASSERTING
        // HERE THAT THE SCHEMA FILE AGREES WITH THE FILE SET PROVES THE SAVE RUNS UNDER THE LOCK (#7457) - MOVED
        // AFTER THE RELEASE, IT WOULD ALSO BE AFTER THIS HOOK. A NESTED FRAME HAD ITS SAVE POSTPONED TO THE FRAME
        // ENCLOSING IT, SO IT DOES NOT FIRE
        database.executeCallbacks(DatabaseInternal.CALLBACK_EVENT.SCHEMA_AFTER_FILE_CHANGES);
        return callbackResult;
      } finally {
        // #14339: THE OUTERMOST FRAME SAVES IN HERE (THE SAVE IT OWES OTHER THREADS, OR WHAT A FAILED CALLBACK APPLIED). AN ERROR OUT OF
        // IT (AN OutOfMemoryError WHILE SERIALIZING) MUST STILL END THE FRAME: LEFT BEHIND, multipleUpdate POSTPONES EVERY LATER SAVE AND
        // THE DEPTH MAKES EVERY LATER FRAME A NESTED ONE THAT NEVER SAVES
        documentSize.end(admittedHere, applied);
        try {
          if (outermost) {
            recordingThread = null;
            final boolean pending = recordingSavePending;
            recordingSavePending = false;
            try {
              if (!executed[0]) {
                // A change that failed part way may have attached or detached a bucket that a hook reported before the
                // failure: the bucket maps are rebuilt from the types, as every save used to, rather than trusted, at once, so no
                // lock-free reader resolves a bucket to a type through an entry the failed change left behind (issue #10247)
                markBucketTypeMapsStale();
                try {
                  rebuildBucketTypeMap();
                } catch (final RuntimeException e) {
                  // stays stale: the next lookup or save rebuilds it, and the exception to report is the change's own
                  LogManager.instance().log(this, Level.WARNING,
                      "Cannot rebuild the bucket-to-type maps after a failed schema change on database '%s': %s", e,
                      database.getName(), e.getMessage());
                }
                if (pending || hasUnpublishedDrops())
                  keepDirty[0] = saveWhatAFailedFrameApplied(suspendIntermediateSaves);
              }
            } finally {
              // THE MAPS AGREE WITH THE TYPES AGAIN: THE FRAME'S SAVE OR THE REBUILD ABOVE BROUGHT THEM UP TO ITS CHANGE. IN A
              // FINALLY OF ITS OWN, SO AN ERROR OUT OF THE REBUILD OR THE SAVE CANNOT LEAVE THE MAPS OWNED BY A FRAME THAT ENDED:
              // A STALE MAP IS THEN REBUILT BY THE NEXT LOOKUP OR SAVE, AS ABOVE (issue #13696)
              try {
                endOutermostFrame(!executed[0] && !keepDirty[0] && prevGeneration[0] >= 0, prevGeneration[0]);
              } finally {
                database.getFileManager().endDeferringDrops();
              }
            }
          }
        } finally {
          if (suspendIntermediateSaves)
            multipleUpdate = false;
          --recordingDepth;
          // THE LAST STEP OF THE FRAME, AFTER EVERY FIELD IT SHARES WITH THE NEXT ONE: WITH LOCKING OFF, A FRAME OF ANOTHER THREAD
          // WAITS FOR THIS (#14339)
          if (outermost)
            releaseFrame();
        }
        // ROLLBACK THE DIRTY STATUS - restore only if we were the ones who made it dirty, and never over the work of
        // a nested frame that is still waiting to be written (#8635). Under the write lock, so that "we made it dirty"
        // is read against the generation no other frame can move meanwhile: a caller that waited for the lock and
        // was refused used to declare the schema clean over the change of the one that got it first, whose save an open
        // transaction had postponed, so neither the commit nor the close wrote it (issue #11040)
        // The outermost frame has done it already, in endOutermostFrame()
        if (!outermost && !executed[0] && prevGeneration[0] >= 0)
          restoreDirtyStatus(prevGeneration[0]);
      }
    });

    // INVALIDATE EXECUTION PLAN IN CASE TYPE OR INDEX CONCUR IN THE GENERATED PLANS
    database.getExecutionPlanCache().invalidate();
    // Same reasoning for the OpenCypher plan cache: a cached PhysicalPlan can reference an index or
    // type that this schema mutation just added or dropped (e.g. a NodeIndexSeek over an index that
    // no longer exists), so flush it on every local schema change. The Cypher statement (AST) cache
    // is syntactic and schema-independent, so it is deliberately not flushed here.
    database.getCypherPlanCache().invalidate();

    return result;
  }

  /**
   * Ends the outermost frame for the saves of the other threads (issue #14339). First writes the one it owes them, if its own save has
   * not done it, whatever kept it from saving: a callback that failed, or an open transaction (a schema change stands whether the
   * transaction commits or not). All under this monitor, so a save that comes before is written here and one that comes after writes
   * the file itself.
   *
   * @param restoreDirtyStatus whether the frame failed with nothing left to save, so what it marked as dirty is not
   * @param prevGeneration     the generation the frame found when it started
   */
  private synchronized void endOutermostFrame(final boolean restoreDirtyStatus, final long prevGeneration) {
    try {
      if (saveOwedByTheFrame)
        try {
          publishPendingDrops();
        } catch (final IOException | RuntimeException e) {
          LogManager.instance().log(this, Level.SEVERE, "Error on saving schema configuration to file: %s", e,
              databasePath + File.separator + SCHEMA_FILE_NAME);
        }
    } finally {
      if (restoreDirtyStatus)
        restoreDirtyStatus(prevGeneration);
      saveOwedByTheFrame = false;
      bucketMapsWriter = null;
    }
  }

  /**
   * Takes back the dirty mark of a frame that failed, when the schema was clean before it. Not while a save of another thread is owed:
   * the mark is also the one of that save, and stays until it is written (issue #14339).
   */
  private synchronized void restoreDirtyStatus(final long prevGeneration) {
    if (!saveOwedByTheFrame && prevGeneration <= savedGeneration)
      savedGeneration = dirtyGeneration.get();
  }

  /**
   * Writes what the nested frames of an outermost {@link #recordFileChanges} frame applied before its callback failed
   * (issue #8635).
   * <p>
   * The nested frames left their saves to the outermost one, which never reaches its own save when the callback
   * throws. Their work is in the in-memory schema regardless - there is no schema rollback - and their files are on
   * disk, so it is written here, as each nested frame used to write it on its own before #8635. A failure of this
   * save is logged and swallowed: the exception the caller has to see is the callback's, already propagating.
   *
   * @return {@code true} when the schema is still dirty afterwards (the save was postponed by an open transaction or
   * by {@code multipleUpdate}), so the caller does not declare it clean
   */
  private boolean saveWhatAFailedFrameApplied(final boolean suspendIntermediateSaves) {
    if (suspendIntermediateSaves)
      multipleUpdate = false;
    try {
      saveAtTheEndOfAFrame();
    } catch (final RuntimeException e) {
      LogManager.instance().log(this, Level.WARNING,
          "Error on saving the schema changes applied before a failed schema change on database '%s'", e,
          database.getName());
    }
    return isDirty();
  }

  /**
   * The save of an outermost frame. One that dropped files is not postponed by an open transaction (issue #14339): the files stay on
   * disk until the schema without them is, and a type created again under the same name before the commit would put files of both
   * generations there, which a crash would leave for the old schema to open. A schema change stands whether the transaction commits
   * or not, so saving it early loses nothing. A failure is logged, as by every save: the files stay queued for the next one.
   */
  private void saveAtTheEndOfAFrame() {
    if (!hasUnpublishedDrops()) {
      saveConfiguration();
      return;
    }

    try {
      publishPendingDrops();
    } catch (final IOException e) {
      LogManager.instance().log(this, Level.SEVERE, "Error on saving schema configuration to file: %s", e,
          databasePath + File.separator + SCHEMA_FILE_NAME);
    }
  }

  /** Whether a dropped file is queued whose drop no schema on disk has published yet. */
  private synchronized boolean hasUnpublishedDrops() {
    final FileManager fileManager = database.getFileManager();
    return fileManager.hasPendingDrops() && !publishedDrops.keySet().containsAll(fileManager.getPendingDrops());
  }

  /**
   * Lists in one write the moves a rename is about to make, before the first of them (issue #15775): the files whose component
   * takes another name, and the sealed file a TIMESERIES bucket carries with it. A move that is not listed here is still listed
   * before it is made, by {@link #journalFileRename}, at the cost of a write of its own.
   *
   * @param newComponentNames file id to the component name the file is about to take
   *
   * @throws IOException when the manifest cannot be written: nothing was listed, and nothing must move
   */
  public void announceComponentRenames(final Map<Integer, String> newComponentNames) throws IOException {
    final FileManager fileManager = database.getFileManager();
    final Path directory = absoluteDatabasePath();
    final List<RenamedFilesManifest.Entry> moves = new ArrayList<>(newComponentNames.size());
    for (final Map.Entry<Integer, String> rename : newComponentNames.entrySet()) {
      if (!(fileManager.getFileIfExists(rename.getKey()) instanceof PaginatedComponentFile file) || rename.getValue()
          .equals(file.getComponentName()))
        continue;
      final Path from = Path.of(file.getFilePath()).toAbsolutePath().normalize();
      moves.add(RenamedFilesManifest.Entry.of(directory, from, from.resolveSibling(file.fileNameOfComponent(rename.getValue()))));

      if (getFileByIdIfExists(rename.getKey()) instanceof TimeSeriesBucket) {
        final Path sealed = directory.resolve(file.getComponentName() + TimeSeriesSealedStore.FILE_EXTENSION);
        if (!Files.notExists(sealed, LinkOption.NOFOLLOW_LINKS))
          moves.add(RenamedFilesManifest.Entry.of(directory, sealed,
              directory.resolve(rename.getValue() + TimeSeriesSealedStore.FILE_EXTENSION)));
      }
    }
    if (moves.isEmpty())
      return;

    synchronized (renamedFilesLock) {
      listFileRenames(directory, moves);
      announcedRenames.addAll(moves);
    }
  }

  /** The rename that announced its moves is over, made or not: a later move of one of those files is listed on its own. */
  public void endAnnouncedRenames() {
    synchronized (renamedFilesLock) {
      announcedRenames.clear();
    }
  }

  /**
   * Lists the move of {@code from} to {@code to} in the manifest of renamed files before it is made (issue #15775), so the open that
   * follows a crash can move the file back under the name the schema on disk knows it by. On disk when this returns.
   * <p>
   * Nothing is written for a move that was announced, nor for one that takes a file back where a listed move took it from: the open
   * undoes only a move it finds made, so a file that is back under its old name is left there.
   * Any other move costs one forced write of the manifest: a rename announces the moves it knows of to pay it once.
   *
   * @throws IOException when the manifest cannot be written: the file must not move
   */
  public void journalFileRename(final Path from, final Path to) throws IOException {
    final Path directory = absoluteDatabasePath();
    final RenamedFilesManifest.Entry move = RenamedFilesManifest.Entry.of(directory, from.toAbsolutePath().normalize(),
        to.toAbsolutePath().normalize());
    if (move.from().equals(move.to()))
      return;

    synchronized (renamedFilesLock) {
      if (announcedRenames.remove(move))
        return;
      if (renamedFiles.contains(new RenamedFilesManifest.Entry(move.to(), move.from())) && DroppedFilesManifest.schemaChecksum(directory)
          .equals(renamedFilesSchemaChecksum))
        return;
      listFileRenames(directory, List.of(move));
    }
  }

  /**
   * Under {@link #renamedFilesLock}: writes the manifest with {@code moves} after the ones it lists already. The checksum is the one
   * of the schema on disk now. The moves listed under another schema are left out: that schema was replaced by a route that is not a
   * save of this one (a copy of the leader's installed in place), and the one on disk names those files as they are. Nothing changes
   * in memory when the write fails.
   */
  private void listFileRenames(final Path directory, final List<RenamedFilesManifest.Entry> moves) throws IOException {
    final String schemaOnDisk = DroppedFilesManifest.schemaChecksum(directory);
    final List<RenamedFilesManifest.Entry> listed = new ArrayList<>(renamedFiles.size() + moves.size());
    if (schemaOnDisk.equals(renamedFilesSchemaChecksum))
      listed.addAll(renamedFiles);
    listed.addAll(moves);

    RenamedFilesManifest.write(directory, schemaOnDisk, listed);

    renamedFiles.clear();
    renamedFiles.addAll(listed);
    renamedFilesSchemaChecksum = schemaOnDisk;
  }

  /**
   * Publishes the renames made since the last save before a component is created under a name one of them left (issue #15775):
   * the schema on disk still knows the renamed file by that name, and the open that follows a crash would move it back beside the
   * new one, two files for one component. Saved even with a transaction open or inside a multiple update, as a drop in the way is.
   * A rename onto such a name needs none of it: its files move, and move back, in order.
   */
  void publishRenamesThatLeft(final String componentName) {
    final String prefix = componentName + ".";
    synchronized (renamedFilesLock) {
      boolean left = false;
      for (final RenamedFilesManifest.Entry move : renamedFiles)
        if (Path.of(move.from()).getFileName().toString().startsWith(prefix)) {
          left = true;
          break;
        }
      if (!left)
        return;
    }
    try {
      publishPendingDrops();
    } catch (final IOException e) {
      throw new SchemaException(
          "Cannot create '" + componentName + "': the schema with the rename that left that name could not be saved", e);
    }
  }

  /**
   * The schema on disk was just replaced by one that names every file as it is now: the manifest of renamed files goes. A manifest
   * that cannot be removed is left to the next open, which finds it written against another schema than the one on disk and
   * removes it without moving a file.
   */
  private void forgetPublishedFileRenames() {
    synchronized (renamedFilesLock) {
      if (renamedFiles.isEmpty())
        return;
      renamedFiles.clear();
      announcedRenames.clear();
      renamedFilesSchemaChecksum = null;
      try {
        RenamedFilesManifest.remove(absoluteDatabasePath());
      } catch (final IOException e) {
        LogManager.instance().log(this, Level.WARNING,
            "Cannot remove the manifest of renamed files of database '%s': the next open removes it", e, database.getName());
      }
    }
  }

  /**
   * Runs {@code moves}, the file moves of a type rename, with every save of the schema postponed (issue #15775). A rename saves the
   * schema once its document part moved, and a kind of type that moves more files after that (the engine of a TIMESERIES type, the
   * edge buckets of a vertex type) was saved under its new name with those files still under the old one: a crash there opened the
   * type without them. Called inside a frame only, so under the database write lock; the caller saves once the last file moved.
   */
  void runPostponingSaves(final Runnable moves) {
    final boolean previousMultipleUpdate = multipleUpdate;
    multipleUpdate = true;
    try {
      moves.run();
    } finally {
      multipleUpdate = previousMultipleUpdate;
    }
  }

  /**
   * Saves the schema, and deletes the files it no longer names, even with a transaction open or inside a multiple update. Called
   * inside a frame only, so under the database write lock.
   */
  private synchronized void publishPendingDrops() throws IOException {
    final boolean previousMultipleUpdate = multipleUpdate;
    multipleUpdate = false;
    try {
      if (!writeConfiguration(true))
        throw new IOException("The schema of database '" + database.getName() + "' cannot be saved while it is loading");
    } finally {
      multipleUpdate = previousMultipleUpdate;
    }
  }

  /**
   * Publishes the queued drops before a component is created under the name of one of them (issue #14339): both generations would be
   * on disk while the schema there still describes the old one, and a crash would open it on the files of the new. Does nothing when
   * the drop is published already, whether its file could be deleted or not: the files of the two differ by their id.
   */
  void publishDropsInTheWayOf(final String componentName) {
    publishDropsInTheWay(database.getFileManager().isPendingDrop(componentName), componentName);
  }

  /**
   * As {@link #publishDropsInTheWayOf(String)}, for a file that no component holds. Its name carries no id, so the new file would be at
   * the very path of the dropped one: refused as long as that one is on disk, or in the manifest that makes the next open delete it.
   *
   * @throws NeedRetryException when the path is not free yet
   */
  synchronized void publishDropsInTheWayOf(final Path path) {
    publishDropsInTheWay(database.getFileManager().isPendingDrop(path), path.getFileName().toString());
    if (!isDroppedFile(path))
      return;

    // What kept it there may be over since
    if (!hasUnpublishedDrops())
      database.getFileManager().deletePendingDrops();
    deleteLeftoverOfAnEarlierOpen(path.toAbsolutePath().normalize());
    forgetDeletedDrops();
    if (isDroppedFile(path))
      throw new NeedRetryException("Cannot use the file name '" + path.getFileName()
          + "' because the dropped file of that name could not be cleaned up yet. Retry the statement later. Nothing was changed");
  }

  /** A file an earlier open dropped and could not delete is in the manifest only, no queue retries it (issue #15871). */
  private void deleteLeftoverOfAnEarlierOpen(final Path path) {
    if (!publishedDrops.containsKey(path) || database.getFileManager().isPendingDrop(path))
      return;
    try {
      Files.deleteIfExists(path);
    } catch (final IOException e) {
      LogManager.instance().log(this, Level.WARNING, "Cannot delete the dropped file '%s'", e, path);
    }
  }

  /**
   * Gives the path of a sealed file this node dropped to the file a replicated change is about to put there (issue #14339). A follower
   * cannot refuse a committed entry as {@link #publishDropsInTheWayOf(Path)} refuses a statement, so the path leaves the queue and the
   * manifest instead, before anything is at it: the next open would delete the new file otherwise. When the manifest cannot be written
   * again it is removed: the files it listed are then left on disk, which loses nothing.
   *
   * <p>
   * Only a drop a schema on disk published deletes the file, see {@link #isPublishedDrop(Path)}. One that is only queued (a leader
   * deposed in the middle of a DROP TYPE, whose schema is loaded again from the cluster that still has the type, or a save that wrote
   * the manifest and then failed to write the schema) leaves the queue and keeps its file: it is the live one of the type the load
   * brings, and at worst a file is leaked.
   *
   * @param deleteLeftover whether the dropped file, if it is still there, is deleted first. {@code false} for a caller that replaces it
   *
   * @throws IOException when the leftover cannot be deleted, or the manifest can neither be written nor removed. The path stays listed
   */
  public synchronized void releaseDroppedSealedFile(final Path path, final boolean deleteLeftover) throws IOException {
    releaseDroppedSealedFile(path, deleteLeftover, false);
  }

  /**
   * As {@link #releaseDroppedSealedFile(Path, boolean)} for a replicated rename that moves a sealed file to {@code path}, which deletes
   * the leftover there whether its drop was published or is only queued. The rename is committed, so the schema of the cluster has no
   * type left at that name: a leftover is dead data, and kept it would either refuse the move or, for a shard with no sealed file of
   * its own to move, be opened by the renamed type as its samples.
   *
   * @throws IOException when the leftover cannot be deleted, or the manifest can neither be written nor removed. The path stays listed
   */
  public synchronized void releaseDroppedSealedFileForARename(final Path path) throws IOException {
    releaseDroppedSealedFile(path, true, true);
  }

  private void releaseDroppedSealedFile(final Path path, final boolean deleteLeftover, final boolean evenIfOnlyQueued) throws IOException {
    if (!isDroppedFile(path))
      return;

    final Path absolutePath = path.toAbsolutePath().normalize();
    if (deleteLeftover && (evenIfOnlyQueued || isPublishedDrop(absolutePath)))
      Files.deleteIfExists(absolutePath);

    final List<String> checksums = publishedDrops.remove(absolutePath);
    if (dropsInManifest.contains(absolutePath))
      try {
        rewriteDroppedFilesManifest();
      } catch (final IOException e) {
        try {
          DroppedFilesManifest.remove(absoluteDatabasePath());
        } catch (final IOException removal) {
          if (checksums != null)
            publishedDrops.put(absolutePath, checksums);
          e.addSuppressed(removal);
          throw e;
        }
        dropsInManifest.clear();
        LogManager.instance().log(this, Level.WARNING,
            "Removed the manifest of dropped files of database '%s', which could not be updated: a crash before the next schema change "
                + "leaves the files it listed on disk, to be removed by hand: %s", e, database.getName(), publishedDrops.keySet());
      }
    database.getFileManager().forgetSideFile(absolutePath);
  }

  /**
   * Whether a schema on disk no longer names the dropped file at {@code path}. Being listed in the manifest is not enough: the manifest
   * is written before the schema, so a save that fails in between leaves a drop that is still queued listed beside a schema that names
   * its file. Such an entry is harmless to the next open, which deletes a listed file only when the schema on disk carries one of its
   * checksums, and it keeps the path refused until the manifest is written again.
   */
  synchronized boolean isPublishedDrop(final Path path) {
    final Path absolutePath = path.toAbsolutePath().normalize();
    return publishedDrops.containsKey(absolutePath) || (dropsInManifest.contains(absolutePath) && !database.getFileManager()
        .isPendingDrop(absolutePath));
  }

  /**
   * The paths of the dropped files whose drop a schema on disk published, see {@link #isPublishedDrop(Path)}: what a backup or a
   * snapshot that lists files by their presence in the directory leaves out, since the schema it carries does not name them. Absolute
   * and normalized; a copy.
   */
  public synchronized Set<Path> getPublishedDropPaths() {
    if (publishedDrops.isEmpty() && dropsInManifest.isEmpty())
      return Set.of();
    final Set<Path> paths = new HashSet<>(publishedDrops.keySet());
    for (final Path path : dropsInManifest)
      if (!database.getFileManager().isPendingDrop(path))
        paths.add(path);
    return paths;
  }

  /**
   * The dropped files whose drop a schema on disk published, each with the checksums of the schemas that no longer name it: what
   * {@link #droppedFilesNotNamedBy} reads. A copy.
   */
  public synchronized Map<Path, List<String>> getPublishedDrops() {
    return publishedDrops.isEmpty() ? Map.of() : new HashMap<>(publishedDrops);
  }

  /**
   * The dropped files that a copy of {@code schema.json} holding {@code schemaJson} does not name, for a backup or a snapshot that
   * lists files by their presence in the directory and archives that copy beside them (issue #14339). The same authority as the open
   * that finishes a drop: a file is left out only when its checksums, the ones of the schemas known not to name it, carry the one of
   * the archived schema. So a file the archived schema names is never left out, whenever the drop was published.
   * <p>
   * The checksums of a drop are those of every schema saved since its publication, the {@link #CHECKSUMS_KEPT_PER_DROP} most recent,
   * so {@code takenAfter}, {@link #getPublishedDrops()} right after the copy, knows the archived schema however many saves ran around
   * the copy, short of that many; {@code takenBefore}, taken right before it, knows it when the drop was released in between. A file
   * neither knows is archived rather than left out.
   *
   * @param schemaJson the bytes archived, {@code null} when there is no {@code schema.json}
   */
  public static Set<Path> droppedFilesNotNamedBy(final byte[] schemaJson, final Map<Path, List<String>> takenBefore,
      final Map<Path, List<String>> takenAfter) {
    if (schemaJson == null || (takenBefore.isEmpty() && takenAfter.isEmpty()))
      return Set.of();
    final String checksum = DroppedFilesManifest.checksumOf(schemaJson);
    final Set<Path> leftOut = new HashSet<>();
    for (final Map.Entry<Path, List<String>> drop : takenBefore.entrySet())
      if (drop.getValue().contains(checksum))
        leftOut.add(drop.getKey());
    for (final Map.Entry<Path, List<String>> drop : takenAfter.entrySet())
      if (drop.getValue().contains(checksum))
        leftOut.add(drop.getKey());
    return leftOut;
  }

  /** Whether {@code path} is the one of a dropped file that is still on disk, or that the manifest on disk still lists. */
  synchronized boolean isDroppedFile(final Path path) {
    final Path absolutePath = path.toAbsolutePath().normalize();
    return publishedDrops.containsKey(absolutePath) || dropsInManifest.contains(absolutePath) || database.getFileManager()
        .isPendingDrop(absolutePath);
  }

  private void publishDropsInTheWay(final boolean inTheWay, final String name) {
    if (!inTheWay || !hasUnpublishedDrops())
      return;
    try {
      publishPendingDrops();
    } catch (final IOException e) {
      throw new SchemaException("Cannot use the name '" + name + "': the schema without the dropped component of that name could not be saved",
          e);
    }
  }

  /**
   * Finishes the deletions a crash interrupted, and keeps what is left of them for the next manifest. Not while files are queued: a
   * load of a live database (HA) finds the queue and the manifest of its own saves, which the next one takes care of.
   */
  private synchronized void recoverPublishedDrops(final ComponentFile.MODE mode) throws IOException {
    if (database.getFileManager().hasPendingDrops())
      return;

    final List<DroppedFilesManifest.Entry> left = DroppedFilesManifest.recover(database, mode);
    final Path directory = absoluteDatabasePath();
    publishedDrops.clear();
    for (final DroppedFilesManifest.Entry entry : left)
      publishedDrops.put(entry.resolve(directory), entry.schemaChecksums());
    dropsInManifest.clear();
    dropsInManifest.addAll(publishedDrops.keySet());
  }

  private Path absoluteDatabasePath() {
    return Path.of(databasePath).toAbsolutePath().normalize();
  }

  /**
   * Two sessions committing right after one DDL both see the schema dirty before either has written it. The second
   * finds it clean here, under the monitor, and does not repeat the fsync'd write (issue #8635).
   */
  private synchronized void saveIfStillDirty(final boolean ignoreOpenTransaction) {
    if (isDirty())
      saveConfiguration(ignoreOpenTransaction);
  }

  /**
   * Writes a pending schema change before the outermost transaction of this thread makes its records durable (issue
   * #8635). A crash between the two would otherwise leave acknowledged records in bucket files that no schema entry
   * names. The schema change stands whether the commit then succeeds or not, so writing it first loses nothing.
   * <p>
   * Nothing to do for a nested transaction (the outermost one writes), inside a frame of this thread (the frame writes),
   * or under {@link #bulkChange}, which writes once at its own end.
   */
  public void saveConfigurationBeforeCommit() {
    if (!isDirty() || recordingThread == Thread.currentThread())
      return;

    final DatabaseContext.DatabaseContextTL context = DatabaseContext.INSTANCE.getContextIfExists(database.getDatabasePath());
    if (context != null && context.getTransactionDepth() > 1)
      return;

    try {
      saveIfStillDirty(true);
    } catch (final RuntimeException e) {
      LogManager.instance().log(this, Level.SEVERE, "Error on saving the schema before a commit on database '%s'", e,
          database.getName());
    }
  }

  /**
   * Writes {@code schema.json} at the end of a transaction, if a schema change is pending (issue #8635).
   * <p>
   * Called on the way out of every commit and rollback, because a DDL run inside a transaction postpones its save to
   * the end of it - a rollback included, since a schema change is not transactional and stands either way. Two
   * transaction ends are not the place to write it, and both used to:
   * <ul>
   * <li>a NESTED transaction: the one enclosing it is still open, so its own end is where the save belongs. Told
   * apart by the depth of this thread's transaction stack rather than by {@code isTransactionActive()}, so the answer
   * does not depend on whether the caller asks before the ending transaction left the stack - as the Raft commit paths
   * do - or after, as {@code LocalDatabase} does;</li>
   * <li>a transaction committed INSIDE an outermost {@link #recordFileChanges} frame on this thread - the dictionary
   * entry for a new type or property name, an index built bucket by bucket - where the frame writes the file on its
   * way out anyway.</li>
   * </ul>
   * <p>
   * Written with the interrupt flag of the thread CLEARED, and handed back afterwards (#10416, #13431): the thread that ends a commit
   * cancelled in its 2nd phase, or rolls back work that was cancelled, has it set, and the fsync of the directory the file is
   * published into goes through a channel that a thread with the flag set closes before it syncs. The publication tolerates that
   * failure by design, so the schema would be written without its rename made durable, and nothing would say so. Owned here, the one
   * method every transaction end reaches (the engine's and the replication layer's), so no caller can forget it.
   */
  public void saveConfigurationAtTransactionEnd() {
    if (!isDirty())
      return;

    final boolean interrupted = Thread.interrupted();
    try {
      saveAtTransactionEnd();
    } catch (final RuntimeException e) {
      // NEVER THROWN: AFTER A SUCCESSFUL COMMIT IT WOULD REPORT COMMITTED RECORDS AS FAILED AND INVITE A RETRY THAT
      // APPLIES THEM TWICE, AND ON A ROLLBACK OR A FAILED COMMIT IT WOULD REPLACE THE EXCEPTION THE CALLER HAS TO SEE.
      // THE SCHEMA STAYS DIRTY FOR THE NEXT SAVE OR THE CLOSE
      LogManager.instance().log(this, Level.SEVERE, "Error on saving the schema at the end of a transaction on database '%s'", e,
          database.getName());
    } finally {
      if (interrupted)
        Thread.currentThread().interrupt();
    }
  }

  private void saveAtTransactionEnd() {
    // A FRAME OPEN ON ANOTHER THREAD NEEDS NO CHECK: IT HOLDS THE DATABASE WRITE LOCK, AND A COMMIT OR A ROLLBACK TAKES
    // THE READ LOCK, SO NO TRANSACTION CAN END INSIDE SOMEBODY ELSE'S DDL AND WRITE ITS HALF-APPLIED SCHEMA
    if (recordingThread == Thread.currentThread()) {
      // THE FRAME IS OPEN ON THIS THREAD, UNDER THE WRITE LOCK: THE FLAG IS ITS OWN
      recordingSavePending = true;
      return;
    }

    // MORE THAN ONE TRANSACTION STACKED ON THIS THREAD: BEFORE THE POP, THE ENDING ONE IS NESTED; AFTER IT, THE ONE ON
    // TOP IS. EITHER WAY AN ENCLOSING TRANSACTION IS STILL OPEN, AND ITS END WRITES THE FILE. WITH ONE LEFT,
    // saveConfiguration() POSTPONES ON ITS OWN IF THAT ONE IS STILL ACTIVE
    final DatabaseContext.DatabaseContextTL context = DatabaseContext.INSTANCE.getContextIfExists(database.getDatabasePath());
    if (context != null && context.getTransactionDepth() > 1 && context.hasActiveTransaction())
      return;

    saveIfStillDirty(false);
  }

  protected Index createBucketIndex(final LocalDocumentType type,
      final Type[] keyTypes,
      final Bucket bucket,
      final String typeName,
      final INDEX_TYPE indexType,
      final boolean unique,
      final int pageSize,
      final NULL_STRATEGY nullStrategy,
      final Index.BuildIndexCallback callback,
      final String[] propertyNames,
      final TypeIndex propIndex,
      final int batchSize,
      final IndexMetadata metadata) {
    return createBucketIndex(type, keyTypes, bucket, typeName, indexType, unique, pageSize, nullStrategy, callback,
        propertyNames, propIndex, batchSize, metadata, true);
  }

  protected Index createBucketIndex(final LocalDocumentType type,
      final Type[] keyTypes,
      final Bucket bucket,
      final String typeName,
      final INDEX_TYPE indexType,
      final boolean unique,
      final int pageSize,
      final NULL_STRATEGY nullStrategy,
      final Index.BuildIndexCallback callback,
      final String[] propertyNames,
      final TypeIndex propIndex,
      final int batchSize,
      final IndexMetadata metadata,
      final boolean build) {
    database.checkPermissionsOnDatabase(SecurityDatabaseUser.DATABASE_ACCESS.UPDATE_SCHEMA);

    if (bucket == null)
      throw new IllegalArgumentException("bucket is null");

    final String indexName = bucket.getName() + "_" + System.nanoTime();

    if (lookupIndex(indexName) != null)
      throw new DatabaseMetadataException(
          "Cannot create index '" + indexName + "' on type '" + typeName + "' because it already exists");

    final IndexBuilder<Index> builder = buildBucketIndex(typeName, bucket.getName(), propertyNames)
        .withUnique(unique)
        .withType(indexType)
        .withFilePath(databasePath + File.separator + indexName)
        .withKeyTypes(keyTypes)
        .withPageSize(pageSize)
        .withNullStrategy(nullStrategy)
        .withCallback(callback)
        .withIndexName(indexName)
        .withMetadata(metadata);

    final IndexInternal index = indexFactory.createIndex(builder);
    // The type's own index only: it is the one the new bucket index joins, not the one of a super type
    SubMillisKeys.choose(index, propIndex != null ? propIndex : type.getIndexByProperties(Arrays.asList(propertyNames), indexType), database);

    // Copy collation settings from builder metadata to the index
    if (metadata != null && metadata.collations != null)
      index.getMetadata().collations = metadata.collations;
    // Copy the user-supplied TypeIndex name through to the bucket-level metadata so the
    // upcoming addIndexInternal mints the TypeIndex under the manual name (issue #4139).
    if (metadata != null && metadata.typeIndexName != null)
      index.getMetadata().typeIndexName = metadata.typeIndexName;

    try {
      registerFile(index.getComponent());

      publishIndexDuringLoad(indexName, index);

      // An index created but not populated here is parked UNAVAILABLE, so nothing can read it while it is empty. Two
      // callers arrive with build=false: the sorted build, which populates every bucket index in one streamed pass
      // and publishes them together, and the two-transaction split of issue #6324 item 1, which commits the component
      // on its own before building it inside whatever transaction the caller holds.
      if (!build && !index.setStatus(new IndexInternal.INDEX_STATUS[] { IndexInternal.INDEX_STATUS.AVAILABLE },
          IndexInternal.INDEX_STATUS.UNAVAILABLE))
        throw new IndexException("Cannot prepare empty index '" + indexName + "' for population");

      // Bound to the type that OWNS the bucket, as the sub-indexes minted by LocalDocumentType.createSubIndexesFor and the ones a
      // schema load binds are (issue #10412): CREATE INDEX on a type that already had sub types came here with the declaring type
      // for the bucket of a sub type too, so the sub-index named the declaring type until the next open re-bound it, and a rename
      // or a DROP TYPE in between looked for the sub-index under the wrong type
      bindBucketIndexToItsOwner(type, getBucketOwner(bucket.getFileId()), index, bucket.getFileId(), propertyNames, propIndex);
      IndexBuildTestHooks.bucketIndexAttached(index);

      // From here every write queues its entry for the index. A transaction that began before this line and has written to the
      // bucket is not one of them: the build scans the committed state and cannot see its pages, so it owes the index those entries
      // and makes them up when it commits (issue #10588). AFTER the binding, see TransactionManager#indexRegistered
      database.getTransactionManager().indexRegistered(indexName);

      // Re-set metadata after addIndexInternal populated propertyNames, to propagate
      // caseInsensitiveKeys to the underlying mutable/compacted indexes.
      index.setMetadata(index.getMetadata());

      if (build)
        index.build(batchSize, callback);

      return index;

    } catch (final NeedRetryException | ValidationException e) {
      // A build refused over the stored data reaches the caller as the refusal it is (issue #15035), not wrapped as a failed build
      dropIndexInternal(indexName);
      throw e;
    } catch (final Exception e) {
      dropIndexInternal(indexName);
      throw new IndexException("Error on creating index '" + indexName + "'", e);
    }
  }

  /**
   * Binds a bucket index read from the schema to its type (issue #10093). The schema lists an index under the type that DECLARES
   * it, including its sub-indexes on the buckets of the types below it, and the type that declares it is not always the one that
   * owns the bucket. Creating those sub-indexes binds each one to the type that owns the bucket, under the wrapper of the
   * declaring type ({@code LocalDocumentType.createSubIndexesFor}); binding it to the declaring type here left the same database
   * with a different layout after every load: the super type held the sub type's bucket indexes and the sub type none. Under
   * Raft HA the leader keeps the layout it created and every follower the one it loads, which the comparison of the databases
   * reported as a type configured differently.
   */
  private static void addLoadedIndex(final LocalDocumentType declaringType, final Map<Integer, LocalDocumentType> ownerOfBucket,
      final IndexInternal index, final int bucketId, final String[] propertyNames) {
    bindBucketIndexToItsOwner(declaringType, ownerOfBucket.get(bucketId), index, bucketId, propertyNames, null);
  }

  /**
   * The one place a sub-index is bound to a type, shared by the schema load and by the creation of a bucket index (issue #10412):
   * the sub-index of a bucket that a sub type of {@code declaringType} owns is bound to that sub type, under the wrapper of the
   * type that declares the index, so the layout is the same right after the creation and after every load.
   *
   * @param declaringType    the type that declares the index
   * @param owner            the type that owns the bucket, null when none does
   * @param index            the bucket index to bind
   * @param bucketId         the bucket the index sits on
   * @param propertyNames    the indexed properties
   * @param declaringWrapper the wrapper of the index on {@code declaringType} when the caller has it, null to mint it
   */
  private static void bindBucketIndexToItsOwner(final LocalDocumentType declaringType, final LocalDocumentType owner,
      final IndexInternal index, final int bucketId, final String[] propertyNames, final TypeIndex declaringWrapper) {
    if (owner == null || owner == declaringType || !owner.instanceOf(declaringType.getName()))
      // The bucket is the declaring type's own, or belongs to a type that does not inherit from it: a schema written by hand
      // keeps the binding it has always had
      declaringType.addIndexInternal(index, bucketId, propertyNames, declaringWrapper);
    else
      // The declaring type's wrapper is minted here when this sub-index is the first of its index to be read (they are read in
      // name order, so the sub type's can come before the declaring type's own). It is staged by publishIndexDuringLoad like
      // any wrapper minted during a load, so a reader never sees it before the load publishes the schema
      owner.addIndexInternal(index, bucketId, propertyNames,
          declaringWrapper != null ? declaringWrapper : declaringType.typeIndexFor(index, propertyNames));
  }

  /**
   * Tells whether the last schema load fell back to {@code schema.prev.json} because {@code schema.json} was missing, empty or
   * unparseable (issue #11224). The engine logs a WARNING and opens the database anyway; a caller that needs the schema files to
   * be the intended ones, such as a snapshot install, uses this to refuse instead. It describes the most recent load of this
   * instance: the self-healing rewrite that follows does not clear it, and a load that fails or is aborted after
   * the fallback can leave it set.
   */
  public boolean isLoadedFromPreviousSchema() {
    return loadedFromPreviousSchema;
  }

  /** Whether the schema is there for THIS thread: false before the first load, and for the thread reading it from file (issue #16274). */
  protected boolean isSchemaLoaded() {
    return loadInRamCompleted && !isReadingFromFile();
  }

  /**
   * True while THIS thread is hydrating types from {@code schema.json}. Same-package callers
   * (notably {@link LocalDocumentType#setBucketSelectionStrategy}) consult this to skip work
   * the load path will redo immediately - e.g. the partition-shape-change flag-flip, where the
   * persisted {@code needsRepartition} value is reapplied right after the strategy assignment.
   */
  boolean isReadingFromFile() {
    return readingThread == Thread.currentThread();
  }

  protected void updateSecurity() {
    if (security != null)
      security.updateSchema(database);
  }

  /** Refuses the rename of a type when per-type permissions grant the old and the new name different access. */
  void checkTypeRenameKeepsAccess(final String oldName, final String newName) {
    if (security != null)
      security.checkTypeRename(database, oldName, newName);
  }

  /**
   * Refuses detaching a bucket that holds records from {@code typeName} when per-type permissions restrict the type: a bucket
   * of no type is restricted by none. An empty bucket is not refused here; ALTER TYPE asks for the caller's own record grants on
   * the type whatever the bucket holds.
   */
  void checkBucketDetachKeepsAccess(final Bucket bucket, final String typeName) {
    // THE CACHED COUNTER, NOT count(): THAT ONE ASKS THE CALLER FOR THE READ GRANT THIS CHECK IS ABOUT. AN UNKNOWN COUNT (-1)
    // IS TAKEN AS RECORDS
    if (security != null && !(bucket instanceof LocalBucket localBucket && localBucket.getCachedRecordCount() == 0))
      security.checkBucketDetach(database, bucket.getName(), typeName);
  }

  /**
   * Logs, once per opened database and per type, a LIGHTWEIGHT edge type whose schema declares a MANDATORY or default-valued
   * property it inherits but can never apply (issue #9975). The load accepts the combination on purpose - a database written
   * before #9846 refused it must still open - so this WARNING is the only moment an operator learns of it short of reading the
   * edges back. A read of the loaded schema and nothing more: it can neither change it nor fail the load.
   */
  private void reportUnenforcedLightweightConstraints(final Set<String> typeNames) {
    for (final String typeName : typeNames) {
      try {
        final String warning = LocalEdgeType.unenforcedConstraintWarning(getTypeOrNull(typeName));
        if (warning != null && reportedUpgradeWarnings.add(UNENFORCED_LIGHTWEIGHT_CONSTRAINT_WARNING_PREFIX + typeName))
          LogManager.instance().log(this, Level.WARNING, "%s (database '%s')", null, warning, database.getName());
      } catch (final Exception e) {
        // Never let advisory reporting break a schema load
        LogManager.instance().log(this, Level.FINE, "Cannot check type '%s' for unenforced constraints", e, typeName);
      }
    }
  }

  /**
   * Logs, once per opened database and per LOGICAL index, the reason an index should be rebuilt. How much that
   * matters is carried by the message itself: an index whose on-disk layout merely predates a change the engine
   * cannot apply in place keeps working exactly as it did, while one whose physical key order predates #5321 answers
   * lookups with fewer records than a scan (#5802). Either way this is the only moment an operator would otherwise
   * have no way of learning that a `REBUILD INDEX` is worth running - and the reason it names the LOGICAL index, not
   * the bucket sub-index that raised it. The same text reaches Studio through {@code schema:indexes}.
   *
   * @see IndexInternal#getUpgradeWarning()
   */
  private void reportUpgradeWarning(final IndexInternal index, final String typeName, final String[] properties) {
    final String warning;
    try {
      warning = index.getUpgradeWarning();
    } catch (final Exception e) {
      // Never let advisory reporting break a schema load
      return;
    }
    if (warning == null)
      return;

    // Report the LOGICAL index once, not each of its bucket sub-indexes: the name below is the one REBUILD INDEX takes.
    final TypeIndex typeIndex = index.getTypeIndex();
    final String logicalName = typeIndex != null ? typeIndex.getName() : typeName + Arrays.toString(properties);
    if (!reportedUpgradeWarnings.add(logicalName))
      return;

    LogManager.instance().log(this, Level.WARNING,
        "Index '%s' of database '%s' should be rebuilt: %s. Run: REBUILD INDEX `%s`", null, logicalName,
        database.getName(), warning, logicalName);
  }

  /**
   * Replaces the map to allow concurrent usage while rebuilding the map.
   */
  /**
   * Whether an edge type of this schema is declared unidirectional: the queries walking the incoming side of an edge
   * type ask it per row, and on a schema without one it is all they need to know (issue #8625). Cached until the types
   * change.
   */
  @Override
  public boolean hasUnidirectionalEdgeTypes() {
    // THE ANSWER CARRIES THE SERIAL IT WAS COMPUTED AT AND IS SERVED ONLY UNDER THAT SERIAL: ONE COMPUTED FROM A GRAPH
    // REPLACED MEANWHILE, EVEN IF STORED AFTER THE REPLACEMENT, IS NEVER ANSWERED
    final long serial = typesChangeSerial.get();
    final UnidirectionalFlag cached = unidirectionalFlag;
    if (cached != null && cached.serial() == serial)
      return cached.value();
    final boolean value = Schema.super.hasUnidirectionalEdgeTypes();
    unidirectionalFlag = new UnidirectionalFlag(serial, value);
    return value;
  }

  private record UnidirectionalFlag(long serial, boolean value) {
  }

  /**
   * Whether a trigger listens on any type of this schema: what lets a record write skip walking its type's lineage for the
   * triggers of its super types (issue #10207).
   */
  public boolean hasTriggerListeners() {
    return !triggerAdapters.isEmpty();
  }

  /**
   * Whether an INCREMENTAL materialized view listens on the trigger registries of its source types (issue #10205): the records
   * of their subtypes reach it through the same lineage walk the triggers use, for the write events only (the AFTER ones, and the
   * BEFORE UPDATE / DELETE a grouped view maintained by delta takes, issue #11937).
   */
  public boolean hasPolymorphicViewListeners() {
    return polymorphicViewListeners.get() > 0;
  }

  void polymorphicListenerRegistered() {
    polymorphicViewListeners.incrementAndGet();
  }

  void polymorphicListenerUnregistered() {
    polymorphicViewListeners.decrementAndGet();
  }

  /**
   * Adds to {@code view} the types its query reads that exist and it does not list yet (issue #10205): a view stored before
   * every type of its query was tracked listed only the first FROM identifier. A query that no longer parses keeps its list.
   */
  private void adoptEveryReadType(final MaterializedViewImpl view) {
    try {
      final List<String> found = new ArrayList<>();
      for (final String typeName : MaterializedViewSources.of(database, view.getQuery()).typeNames())
        if (existsType(typeName))
          found.add(getType(typeName).getName());
      view.addSourceTypeNames(found);
    } catch (final RuntimeException e) {
      LogManager.instance().log(this, Level.WARNING,
          "Cannot analyze the query of materialized view '%s', it is maintained by the source types it was stored with: %s", e,
          view.getName(), e.getMessage());
    }
  }

  /** A serial that moves whenever the types of this schema change: what a memo of a type-derived answer is keyed on. */
  public long getTypesChangeSerial() {
    return typesChangeSerial.get();
  }

  /**
   * Moves the serial every answer derived from the types is stamped with, so none computed before is served again. Called
   * after the change is visible: by the schema when the type graph is replaced or its buckets move, and by a type when its
   * own or its inherited properties change (issue #9997).
   */
  void typesChanged() {
    typesChangeSerial.incrementAndGet();
  }

  /**
   * Has {@code provider} tell which types hold properties computed from the others, kept by every write of their records (issue
   * #12592). It stays for the life of this schema, across its reloads. Setting the provider that is already set costs nothing.
   */
  public void setDerivedPropertiesProvider(final DerivedProperties.Provider provider) {
    derivedPropertiesProvider = provider;
  }

  DerivedProperties.Provider getDerivedPropertiesProvider() {
    return derivedPropertiesProvider;
  }

  /**
   * The events registry of a new type of this schema: its BEFORE READ listeners are counted in the database's total, which
   * is what lets a read skip finding the registry of the record's type while nobody listens (issue #9997).
   */
  RecordEventsRegistry newTypeEventsRegistry() {
    // A CAST, NOT A FALLBACK: LocalDatabase ALWAYS HOLDS A RecordEventsRegistry AND THE READ PATH CASTS ITS EVENTS TO ONE
    // (LocalBucket.fireBeforeReadEvents). A REGISTRY OF ITS OWN WOULD COUNT ITS LISTENERS WHERE NO READ LOOKS, AND THE
    // READS WOULD SKIP THEM
    return ((RecordEventsRegistry) database.getEmbedded().getEvents()).newTypeRegistry();
  }

  /**
   * Brings the bucket maps up to the type graph at the end of a schema change: a full rebuild only when a change left
   * them stale (or for the graph a load assembles), since the additive changes already updated them in place (issue
   * #10247). It used to rebuild them over every type on every change, nested frames included, which made one
   * {@code CREATE TYPE} cost O(N) and N of them O(N^2).
   */
  private void refreshBucketTypeMap() {
    if (bucketMapsWriter == Thread.currentThread() || isStagingPublication()) {
      refreshBucketTypeMapAsWriter();
      return;
    }
    synchronized (this) {
      // ANOTHER THREAD'S FRAME IS CHANGING THE TYPES WITHOUT THIS THREAD HOLDING THE WRITE LOCK (A COMPACTION SWAP SAVING THE
      // SCHEMA): THE FRAME BRINGS THE MAPS UP TO ITS CHANGE BEFORE IT ENDS, AND A SNAPSHOT TAKEN HERE COULD PUBLISH THEM AS THEY
      // WERE BEFORE IT DETACHED A BUCKET (issue #13696)
      if (bucketMapsWriter != null)
        return;
      refreshBucketTypeMapAsWriter();
    }
  }

  /** {@link #refreshBucketTypeMap()} for the one thread that may publish the maps now. */
  private void refreshBucketTypeMapAsWriter() {
    // A type being dropped tears its buckets down in an order no single hook follows: rebuilt at every step until it is gone
    if (bucketTypeMapsStale || typeBeingDropped != null || isStagingPublication()) {
      rebuildBucketTypeMap();
      return;
    }
    typesChanged();
    assert bucketTypeMapsDifference() == null :
        "the bucket maps maintained in place differ from the ones the types describe: " + bucketTypeMapsDifference();
  }

  /**
   * Records that {@code type} took {@code bucket} as one of its own (issue #10247): the bucket now answers to the type in
   * both maps, as a full rebuild would make it answer, a type's own bucket winning over any other claim.
   */
  void bucketAttached(final LocalDocumentType type, final Bucket bucket) {
    if (isStagingPublication()) {
      stagedBucketOwners.put(bucket.getFileId(), type);
      return;
    }
    if (bucketTypeMapsStale)
      return;
    final SchemaState state = published;
    state.bucketId2TypeMap().put(bucket.getFileId(), type);
    state.bucketId2InvolvedTypeMap().put(bucket.getFileId(), type);
  }

  /**
   * Records that {@code bucket} became one of the buckets {@code type} involves without owning it - the paired bucket of its
   * EXTERNAL values, the edge-list bucket of a vertex bucket (issue #10247): the bucket answers to the type for security
   * unless another type owns it, as in {@link #rebuildBucketTypeMap()}.
   */
  void involvedBucketAttached(final LocalDocumentType type, final Bucket bucket) {
    if (isStagingPublication() || bucketTypeMapsStale)
      return;
    final SchemaState state = published;
    final LocalDocumentType owner = state.bucketId2TypeMap().get(bucket.getFileId());
    if (owner == null || owner == type)
      state.bucketId2InvolvedTypeMap().put(bucket.getFileId(), type);
  }

  /**
   * Records a change of bucket membership the maps can only follow by a full rebuild, done when the change ends: a bucket
   * detached from its type, an external bucket unpaired (issue #10247).
   */
  void bucketDetached(final LocalDocumentType type, final Bucket bucket) {
    if (isStagingPublication())
      stagedBucketOwners.remove(bucket.getFileId(), type);
    else
      markBucketTypeMapsStale();
  }

  /** A change of the buckets a type involves without owning them that only a full rebuild follows (issue #10247). */
  void bucketMembershipChanged() {
    if (!isStagingPublication())
      markBucketTypeMapsStale();
  }

  /**
   * Marks the published bucket maps stale. The mark is counted before the flag is raised, which is what lets a rebuild that
   * was reading the types while the mark arrived tell that its maps are older than the mark (issue #13736).
   */
  private void markBucketTypeMapsStale() {
    bucketTypeMapsStaleMarks.incrementAndGet();
    bucketTypeMapsStale = true;
  }

  /**
   * The type that owns the bucket {@code bucketId}, in the graph this thread works on: the one a load in flight is
   * assembling, or the published one. One lookup, where the check that a bucket belongs to one type only used to walk
   * every type (issue #10247).
   */
  LocalDocumentType getBucketOwner(final int bucketId) {
    if (isStagingPublication())
      return stagedBucketOwners.get(bucketId);
    if (bucketTypeMapsStale)
      return currentBucketTypeMaps()[0].get(bucketId);
    return published.bucketId2TypeMap().get(bucketId);
  }

  /**
   * Whether a type owns the bucket {@code bucketId} as one of its own, in the graph this thread works on ({@link #getBucketOwner}):
   * a bucket named by another type's convention (a super-node stripe) is not that type's when one does (PR #15546).
   */
  public boolean isBucketOwnedByAType(final int bucketId) {
    return getBucketOwner(bucketId) != null;
  }

  /**
   * The type that keeps the bucket {@code bucketId} for its own use, in the published graph: the paired bucket of its EXTERNAL
   * values, an edge-list bucket of one of its vertex buckets, a bucket of its super-node stripe pool. A bucket a type owns is
   * the one the type's own list answers with, so it is found here as well. {@code null} while a load is assembling the graph:
   * the load restores what was saved, and the maps it builds are not the ones a statement reads.
   */
  LocalDocumentType getBucketInvolvedBy(final int bucketId) {
    if (isStagingPublication())
      return null;
    if (bucketTypeMapsStale)
      return currentBucketTypeMaps()[1].get(bucketId);
    return published.bucketId2InvolvedTypeMap().get(bucketId);
  }

  /**
   * Refuses to hand {@code bucket} to the type {@code typeName} when another type owns it, or keeps it for its own use. The one
   * place the verdict and its wording live: {@code addBucket} gives it after the fact, and {@link TypeBuilder} asks for it before
   * it registers a type, so a refusal leaves no half-built type behind (issue #10317).
   */
  void checkBucketIsFree(final String typeName, final Bucket bucket) {
    final LocalDocumentType owner = getBucketOwner(bucket.getFileId());
    if (owner != null)
      throw new SchemaException("Cannot add the bucket '" + bucket.getName() + "' to the type '" + typeName
          + "', because the bucket is already associated to the type '" + owner.getName() + "'");

    // An internal bucket of a type answers to that type for the per-file permissions only while no type owns it: taking it as
    // a bucket of its own would hand it to the new type
    final LocalDocumentType user = getBucketInvolvedBy(bucket.getFileId());
    if (user != null)
      throw new SchemaException("Cannot add the bucket '" + bucket.getName() + "' to the type '" + typeName
          + "', because the bucket is an internal bucket of the type '" + user.getName() + "'");
  }

  /** What the published bucket maps hold that a full rebuild would not, or null when they agree (checked under -ea). */
  private String bucketTypeMapsDifference() {
    final Map<Integer, LocalDocumentType>[] expected = computeBucketTypeMaps();
    final SchemaState state = published;
    final StringBuilder difference = new StringBuilder();
    describeDifference("bucketId2TypeMap", expected[0], state.bucketId2TypeMap(), difference);
    describeDifference("bucketId2InvolvedTypeMap", expected[1], state.bucketId2InvolvedTypeMap(), difference);
    return difference.isEmpty() ? null : difference.toString();
  }

  private void describeDifference(final String name, final Map<Integer, LocalDocumentType> expected,
      final Map<Integer, LocalDocumentType> actual, final StringBuilder difference) {
    final Set<Integer> ids = new TreeSet<>(expected.keySet());
    ids.addAll(actual.keySet());
    for (final Integer id : ids) {
      final LocalDocumentType e = expected.get(id);
      final LocalDocumentType a = actual.get(id);
      if (e != a) {
        final LocalBucket bucket = getBucketById(id, false);
        difference.append(name).append('[').append(bucket != null ? bucket.getName() : id).append("] expected=")
            .append(e != null ? e.getName() : null).append(" actual=").append(a != null ? a.getName() : null).append("; ");
      }
    }
  }

  /**
   * The bucket maps the types describe now, for a lookup that found the published ones stale: rebuilt and published by the
   * thread that may publish them, only computed by any other while a frame of another thread is changing the types (issue
   * #13696), since that frame publishes its own.
   */
  private Map<Integer, LocalDocumentType>[] currentBucketTypeMaps() {
    if (bucketMapsWriter == Thread.currentThread())
      return rebuildBucketTypeMap();
    synchronized (this) {
      if (bucketMapsWriter != null)
        return computeBucketTypeMaps();
      return rebuildBucketTypeMap();
    }
  }

  /**
   * Rebuilds the bucket maps from the types and publishes them. Called by the thread running the outermost frame, by a load,
   * or by another thread under this monitor while no frame is open (issue #13696).
   *
   * @return the maps just built
   */
  private Map<Integer, LocalDocumentType>[] rebuildBucketTypeMap() {
    typesChanged();
    // READ BEFORE THE TYPES ARE: A MARK COUNTED AFTER THIS MAY DESCRIBE A CHANGE THE MAPS BELOW DO NOT HOLD (issue #13736)
    final long staleMarks = bucketTypeMapsStaleMarks.get();
    final Map<Integer, LocalDocumentType>[] maps = computeBucketTypeMaps();

    if (isStagingPublication()) {
      // Derived from the staged graph, so they belong to it and are published with it (PR #8001 review).
      stagedBucketId2TypeMap = maps[0];
      stagedBucketId2InvolvedTypeMap = maps[1];
      return maps;
    }

    published = new SchemaState(published.types(), maps[0], maps[1]);
    // AGAIN ONCE THE MAPS ARE VISIBLE: AN ANSWER DERIVED FROM THE PREVIOUS MAPS AFTER THE FIRST MOVE (THE PER-BUCKET
    // PERMISSIONS OF A PRINCIPAL) WOULD OTHERWISE CARRY THE CURRENT SERIAL AND NEVER BE DERIVED AGAIN
    typesChanged();
    // THE MAPS ARE CURRENT ONLY IF NOTHING MARKED THEM STALE WHILE THEY WERE BEING BUILT. A mark made outside a frame (a type
    // rename moving its files before its frame opens) does not wait for this rebuild, and resetting the flag over it would
    // publish the maps of before the change as current, with nothing left to say they are not. Left stale, the next lookup or
    // refresh rebuilds them. The mark counts first and raises the flag second, so a mark that lands after the reset below is
    // either seen by the comparison that follows it, or raises the flag after it (issue #13736)
    if (bucketTypeMapsStaleMarks.get() == staleMarks) {
      bucketTypeMapsStale = false;
      if (bucketTypeMapsStaleMarks.get() != staleMarks)
        bucketTypeMapsStale = true;
    }
    ++bucketTypeMapRebuilds;
    requestColumnarReconcile();
    return maps;
  }

  /** Full rebuilds of the published bucket maps so far: visible to the test of issue #10247, which counts them. */
  long getBucketTypeMapRebuilds() {
    return bucketTypeMapRebuilds;
  }

  /** The text the next save would write as the schema file: visible to the test of issue #10247. */
  synchronized String serializeSchemaForTest() throws IOException {
    return serializeSchema(versionSerial.get());
  }

  /** The bucket-to-type map and the involved-bucket-to-type map the types of {@link #typeMap()} describe. */
  @SuppressWarnings("unchecked")
  private Map<Integer, LocalDocumentType>[] computeBucketTypeMaps() {
    final Map<Integer, LocalDocumentType> newBucketId2TypeMap = new ConcurrentHashMap<>();
    for (final LocalDocumentType t : typeMap().values()) {
      for (final Bucket b : t.getBuckets(false))
        newBucketId2TypeMap.put(b.getFileId(), t);
    }

    // COMPUTE INVOLVED BUCKETS FOR SECURITY
    final Map<Integer, LocalDocumentType> newBucketId2InvolvedTypeMap = new ConcurrentHashMap<>();
    for (final LocalDocumentType t : typeMap().values()) {
      // Under the ownership being computed, never the one it replaces: a bucket a type let go since must not stay out of the
      // pool of the type named in it here and be found in it by every later walk (PR #15546)
      for (final Bucket b : t.getInvolvedBuckets(newBucketId2TypeMap::containsKey)) {
        // A type's own bucket answers to that type, whatever another type's naming convention claims (a vertex type's
        // stripe pool is found by name, issue #9780): the grants that cover a user bucket stay the grants of its type
        final LocalDocumentType owner = newBucketId2TypeMap.get(b.getFileId());
        if (owner == null || owner == t)
          newBucketId2InvolvedTypeMap.put(b.getFileId(), t);
      }
    }
    return new Map[] { newBucketId2TypeMap, newBucketId2InvolvedTypeMap };
  }
}
