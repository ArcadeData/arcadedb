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
package com.arcadedb.server;

import com.arcadedb.Constants;
import com.arcadedb.ContextConfiguration;
import com.arcadedb.GlobalConfiguration;
import com.arcadedb.Profiler;
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.LocalDatabase;
import com.arcadedb.query.RunningQueryRegistry;
import com.arcadedb.schema.ExternalBucketFiles;
import com.arcadedb.schema.LocalSchema;
import com.arcadedb.engine.ComponentFile;
import com.arcadedb.engine.MaintenanceCoordinator;
import com.arcadedb.engine.MaintenanceCoordinator.Operation;
import com.arcadedb.engine.NodeLocalFiles;
import com.arcadedb.engine.OperationProgress;
import com.arcadedb.engine.OperationProgressRegistry;
import com.arcadedb.exception.CommandExecutionException;
import com.arcadedb.exception.ConfigurationException;
import com.arcadedb.exception.DatabaseNotAvailableException;
import com.arcadedb.exception.DatabaseNotAvailableException.Reason;
import com.arcadedb.exception.DatabaseNotFoundException;
import com.arcadedb.exception.DatabaseOperationException;
import com.arcadedb.log.DefaultLogger;
import com.arcadedb.log.LogManager;
import com.arcadedb.network.binary.ChannelBinary;
import com.arcadedb.query.QueryEngineManager;
import com.arcadedb.security.SecurityManager;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONException;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.ai.AiConfiguration;
import com.arcadedb.server.backup.BackupCoordinator;
import com.arcadedb.server.event.FileServerEventLog;
import com.arcadedb.server.event.ServerEventLog;
import com.arcadedb.server.http.HttpServer;
import com.arcadedb.server.http.handler.AbstractServerHttpHandler;
import com.arcadedb.database.QueryMetricsRecorder;
import com.arcadedb.database.QueryTracer;
import com.arcadedb.server.monitor.DroppedDatabaseMetrics;
import com.arcadedb.server.monitor.EngineMetricsBinder;
import com.arcadedb.server.monitor.MicrometerQueryMetricsRecorder;
import com.arcadedb.server.monitor.TimeSeriesReadMetrics;
import com.arcadedb.server.monitor.MicrometerQueryTracer;
import com.arcadedb.server.monitor.ColumnarMetrics;
import com.arcadedb.server.monitor.HAReplicationMetrics;
import com.arcadedb.server.monitor.PoolMetrics;
import com.arcadedb.utility.DedicatedThreadPool.PoolStats;
import com.arcadedb.server.monitor.ServerMonitor;
import com.arcadedb.server.monitor.ServerQueryProfiler;
import com.arcadedb.server.plugin.PluginManager;
import com.arcadedb.server.security.ServerSecurity;
import com.arcadedb.server.security.ServerSecurityException;
import com.arcadedb.server.security.ServerSecurityUser;
import com.arcadedb.server.support.SupportService;
import com.arcadedb.utility.CodeUtils;
import com.arcadedb.utility.FileUtils;
import com.arcadedb.utility.JVMUtils;
import com.arcadedb.utility.LockException;
import com.arcadedb.utility.SafeHttpFetcher;
import com.arcadedb.utility.ServerPathUtils;
import com.arcadedb.utility.UrlRedaction;
import io.micrometer.core.instrument.Meter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Metrics;
import io.micrometer.core.instrument.config.MeterFilter;
import io.micrometer.core.instrument.binder.jvm.ClassLoaderMetrics;
import io.micrometer.core.instrument.binder.jvm.JvmGcMetrics;
import io.micrometer.core.instrument.binder.jvm.JvmMemoryMetrics;
import io.micrometer.core.instrument.binder.jvm.JvmThreadMetrics;
import io.micrometer.core.instrument.binder.system.ProcessorMetrics;
import io.micrometer.core.instrument.logging.LoggingMeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.micrometer.observation.ObservationRegistry;

import java.io.Closeable;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.io.RandomAccessFile;
import java.lang.reflect.InvocationTargetException;
import java.nio.channels.FileLock;
import java.nio.channels.OverlappingFileLockException;
import java.nio.charset.StandardCharsets;
import java.nio.file.DirectoryIteratorException;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Locale;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BooleanSupplier;
import java.util.function.Function;
import java.util.function.LongSupplier;
import java.util.function.Supplier;
import java.util.logging.Level;

import static com.arcadedb.engine.ComponentFile.MODE.READ_ONLY;
import static com.arcadedb.engine.ComponentFile.MODE.READ_WRITE;

public class ArcadeDBServer {
  public enum STATUS {OFFLINE, STARTING, ONLINE, SHUTTING_DOWN}

  /**
   * @deprecated the file lives in {@link #getConfigPath() the configuration directory}, which is not necessarily
   * {@code <root>/config} (issue #7415): resolve {@link #SERVER_CONFIGURATION_FILE_NAME} against it instead.
   */
  @Deprecated
  public static final String                                CONFIG_SERVER_CONFIGURATION_FILENAME = "config/server-configuration.json";
  public static final String                                SERVER_CONFIGURATION_FILE_NAME       = "server-configuration.json";

  /**
   * Prefix that marks reserved internal databases (e.g. the Raft control directory {@code .raft}).
   * Reserved databases may live under the server database directory but are not user databases: they
   * must not be registered at startup, nor exposed through the server/cluster status APIs.
   */
  public static final String                                RESERVED_DATABASE_PREFIX             = ".";
  public static final String                                FILESYSTEM_RECOVERY_DIRECTORY        = "lost+found";
  /**
   * The most bytes a file name holds on the usual file systems. Not a limit a name is refused by on its own: only what tells a
   * name too long apart from another failure once the file system refused the directory, see {@link #createDatabase}.
   */
  static final int                                          MAX_DATABASE_NAME_BYTES              = 255;

  /**
   * Marker file the HA snapshot installer writes into {@code databases/<name>/} before it touches a single file
   * and clears only once the swapped-in copy has been reopened. While it exists the directory holds a mix of the
   * previous database and the incoming snapshot - it is neither - so nothing may open it except the installer
   * that owns the marker (issue #7129). Declared here, rather than in {@code ha-raft}, because the server's own
   * boot scan and database registry are the paths that have to honour it.
   */
  public static final String                                SNAPSHOT_PENDING_FILE                = ".snapshot-pending";

  /**
   * Marker file the HA layer writes into {@code databases/<name>/} of a database CLOSED on this node when a resync could
   * not verify its copy: the leader answered that it does not hold it (issue #8589). The copy may be behind the
   * committed log - the gap the resync was run for - so while this node is a follower nothing may reopen it: no
   * request, no boot scan. It is not a quarantine: the node stays ready and keeps serving every other database.
   * <p>
   * Cleared by the install that replaces the copy (the snapshot swap moves every live file, this one included, out of
   * the directory), by a drop (the directory goes), and by a reopen on the LEADER, whose copy is the cluster's by
   * definition. An operator who knows the copy is good can delete the file by hand. Declared here, next to
   * {@link #SNAPSHOT_PENDING_FILE}, for the same reason: {@link #getDatabase} is the single reopen point.
   */
  public static final String                                UNVERIFIED_CLOSED_COPY_FILE          = ".ha-unverified-closed-copy";

  /**
   * What a client is told instead of an internal message when {@link #isProductionMode()} holds and the surface has
   * nowhere to omit the detail from - the gRPC status description, the SSE {@code error} frame - as opposed to the
   * HTTP JSON body, which simply leaves its {@code detail} field out.
   * <p>
   * ONE string for every such surface, and deliberately the same for every failure: a message that varied would put
   * back precisely the signal the concealment removes, and a message that varied BY SURFACE would make the setting
   * mean one thing here and another thing there, which is what issue #7472 is about.
   */
  public static final String                                CONCEALED_ERROR_MESSAGE              =
      "The request failed. Check the server log for the details";

  /**
   * What the keys segment of a duplicated-key answer carries when {@link #isProductionMode()} holds. The key VALUES
   * are the customer's stored data, unlike the exception class, the index name and the RID, which are schema and
   * addressing metadata a driver needs to rebuild a typed {@code DuplicatedKeyException} (issue #7760). A
   * placeholder rather than an empty segment, so the pipe-separated {@code exceptionArgs} keeps its three parts for
   * every consumer that splits it. HTTP ({@code exceptionArgs}) and gRPC (the {@code arcadedb-dup-keys} trailer) must both apply it, or the setting means one thing on each surface.
   * The PostgreSQL wire protocol applies it by answering with {@link #CONCEALED_ERROR_MESSAGE} in the {@code M} field and keeping the
   * SQLSTATE (issue #8931); the MongoDB wire protocol words its own errors and keeps the engine message in the server log;
   * the Gremlin Server rewrites every server-failure answer to {@link #CONCEALED_ERROR_MESSAGE} (issue #9317) and refuses to start in production mode with a channelizer that cannot (issue #9639).
   * The /ws insert session (its error frames and its per-row {@code errors} entries), the /ws subscription listener, Bolt,
   * the Redis RESP protocol and MCP answer with {@link #CONCEALED_ERROR_MESSAGE} through {@link ErrorConcealment} (issue
   * #8749). Any new surface that serialises {@code getKeys()} or the exception message must apply it too: nothing
   * enforces it.
   */
  public static final String                                CONCEALED_DUPLICATED_KEYS            = "[concealed]";

  /**
   * The smallest positive value an operator may give {@code arcadedb.server.httpBodyContentMaxSize} while the server runs. The
   * limit is re-read on every request and applies to the administrative commands too, so a value below the length of the
   * command that would put it back ({@code set server setting arcadedb.server.httpBodyContentMaxSize 104857600} is 81 bytes in
   * its JSON body) answers every later POST with 413, that one included: the HTTP API is locked until the server restarts. Zero
   * and the negative values mean "unlimited" and stay valid. A value given at startup (the configuration file, a system
   * property) is not held to it: the restart that reads it is also what corrects it.
   */
  public static final long                                  MIN_HTTP_BODY_CONTENT_MAX_SIZE       = 1024L;

  /**
   * The two steps the startup {@code restore:} command publishes - {@link RestoreProgress#STEP_EXTRACT} then
   * {@link RestoreProgress#STEP_ACTIVATE}. One fewer than {@code ServerControlPlane.performRestore}'s three:
   * this command restores straight into the final directory, so there is no temporary directory to swap in, and
   * it forces no cluster snapshot (issue #7440).
   */
  private static final int    STARTUP_RESTORE_STEPS     = 2;
  /**
   * The label the startup restore is published under. The same one the HTTP/gRPC {@code restore database} verb
   * uses, because it is the same operation seen from a different transport.
   */
  private static final String STARTUP_RESTORE_OPERATION = "restore database";

  /**
   * How long the shutdown hook waits for the lifecycle lock when the server is still {@code STARTING} and has not
   * opened any database yet (issues #5418, #7025). Short on purpose: with no database open there is nothing worth
   * flushing, so the wait only has to be long enough to lose a benign race with a start that is about to complete.
   * Once {@code loadDatabases()} has run - which happens well before the status turns {@code ONLINE}, ahead of the
   * HTTP service and every plugin phase - the bound is {@code arcadedb.server.shutdownTimeout} instead, because
   * cutting the wait short then leaves every open database to a WAL replay on the next start.
   */
  // @VisibleForTesting
  static final         long                                 SHUTDOWN_HOOK_STARTING_TIMEOUT_MS    = 2_000;

  /**
   * Which bound the shutdown hook applies while waiting for the lifecycle lock (issue #7025). Chosen by
   * {@link #chooseShutdownHookBound}, and reported by name in the WARNING the hook emits when the wait expires, so
   * the operator is told which setting - if any - governs the wait they just saw.
   */
  enum ShutdownHookBound {
    /**
     * The thread holding the lock is itself parked inside {@code System.exit()}, waiting for this very hook to
     * finish (issue #5418: Apache Ratis exits from inside {@code start()} on a port conflict). It can never release
     * the lock, so waiting any time at all only delays the exit.
     */
    HOLDER_EXITING,
    /** {@code STARTING} with no database open yet: nothing to flush, wait only {@link #SHUTDOWN_HOOK_STARTING_TIMEOUT_MS}. */
    STARTING_NO_DATABASES,
    /** Databases are open, or the status left {@code STARTING}: wait up to {@code arcadedb.server.shutdownTimeout}. */
    CONFIGURED
  }
  private final       ContextConfiguration                  configuration;
  private final       String                                serverName;
  private             String                                hostAddress;
  private final       boolean                               replicationLifecycleEventsEnabled;
  // Shared spine for Micrometer Observations. Starts with no handlers, so Observations are no-ops
  // (zero overhead) until the optional tracing plugin attaches a tracing handler. Metrics continue
  // to be recorded by the dedicated Micrometer timers, independently of this registry.
  private final       ObservationRegistry                   observationRegistry                  = ObservationRegistry.create();
  private             FileServerEventLog                    eventLog;
  private             PluginManager                         pluginManager;
  private final       SecurityConvergenceGate               securityConvergenceGate = new SecurityConvergenceGate();
  private             String                                serverRootPath;
  // Issue #7415: resolved once, in the constructor, from arcadedb.server.configDirectory. Every server-side reader
  // and writer of a configuration file goes through getConfigPath() rather than appending "/config" to the root.
  private             String                                serverConfigPath;
  private volatile    String                                instanceId;
  // volatile: written by the HA plugin during startPlugins(AFTER_HTTP_ON), i.e. after httpServer.startService()
  // has begun accepting requests. Undertow worker threads reading these (readiness/cluster handlers, getDatabase's
  // HA wrapping) need a happens-before with those writes, otherwise under the JMM they may observe null indefinitely.
  private volatile    HAServerPlugin                        haServer;
  private volatile    ServerSecurity                        security;
  private volatile    HttpServer                            httpServer;
  private             AiConfiguration                       aiConfiguration;
  private             SupportService                        supportService;
  private             ServerQueryProfiler                   queryProfiler;
  // The statements this server is running, listed and terminated by the "list queries" / "terminate query" commands
  // (issue #9680). One per server rather than per JVM: each node answers for its own work.
  private final       RunningQueryRegistry                  runningQueries = newRunningQueryRegistry();
  // The background warm-up of the query stack started once the server is ONLINE, null when disabled (issue #10218)
  private volatile    QueryWarmUp                           queryWarmUp;
  // Admission for backups of a database, shared by every entry point that can start one on this server: the
  // auto-backup schedule, its immediate trigger, and the HTTP "trigger backup" command (issue #6753). Created with
  // the server rather than with the auto-backup plugin, because the HTTP command backs a database up whether or not
  // that plugin is enabled.
  private final       BackupCoordinator                     backupCoordinator                    = new BackupCoordinator();
  private final       DatabaseIdleCloser                    idleCloser                           = new DatabaseIdleCloser(this);
  private final       ConcurrentMap<String, ServerDatabase> databases                            = new ConcurrentHashMap<>();
  // The databases a 'close database' command closed and nothing opened since: a client request does not reopen them, so a
  // database closed for maintenance stays closed until 'open database' (issue #10234)
  private final       Set<String>                           closedByCommand                      = ConcurrentHashMap.newKeySet();
  // Monitor serialising every check-then-act on the database registry (load, create, register, reopen). The HA
  // snapshot installer also holds it across close->file-swap->reopen so no concurrent open observes the transient
  // half-swapped directory or reopens it from disk mid-swap (issue #4832). Kept distinct from the map so it can be
  // exposed via getDatabasesLock() without leaking the registry itself.
  private final       Object                                databasesLock                        = new Object();
  // Database names an in-flight restore has claimed; every change and every check-then-act is guarded by databasesLock, and the set is
  // concurrent so isDatabaseHeld can read it without that lock (issues #7441, #10553). A restore checks its
  // target up front and replaces it minutes later, in swapRestoredDatabase; without a claim held across that window
  // a database created inside it was dropped and overwritten with no error reported to either caller. Sampling the
  // name a second time would not have helped - the two samples are not atomic with each other either - so the name
  // is reserved in the same databasesLock section as the pre-check and released when the restore ends. Creators are
  // refused, not parked: waiting here would block a create behind a multi-GB download. A client request is refused the
  // same way when it would OPEN the target (issue #10388), but only a request: the restore resolves its own target.
  private final       Set<String>                           restoringDatabaseNames               = ConcurrentHashMap.newKeySet();
  // Why a database whose name a restore holds refuses writes (issue #10689), and why one opened before the HA plugin wrapped it does
  // (issue #8270). Each is lifted by its own reason, so ending one never ends the other
  static final        String                                RESTORE_WRITE_REFUSAL                =
      "a restore is replacing it with a backup, and a write made now would be discarded by the swap. Retry once the restore has ended";
  private static final String                               HA_NOT_ACTIVE_WRITE_REFUSAL          =
      "the server is starting and high availability is not active yet, so a write here would not be replicated. Retry once the "
          + "server is online";
  // The databases whose files a drop is deleting right now (issue #10388). LocalDatabase.drop() closes the instance and
  // only then runs the recursive delete, and until the delete reaches schema.json the directory still holds a database:
  // a request that resolved the name in that window opened the directory being deleted. Set before the drop starts and
  // cleared after the files are gone, by dropLocalDatabase, and refused to every caller by getDatabase under databasesLock.
  private final       Set<String>                           beingDropped                         = ConcurrentHashMap.newKeySet();
  // The databases the last boot scan skipped because they could not be opened: what loadDefaultDatabases() must not recreate
  private final       Set<String>                           notOpenedAtBoot                      = ConcurrentHashMap.newKeySet();
  // The databases on disk, open or not, for isDatabaseOfServer (issue #10567). Built at each start, for the database directory of
  // that lifecycle
  private volatile    DatabaseDirectoryNames                databaseDirectoryNames;
  // Set under databasesLock by stopInternal before it closes the databases, cleared by the next start (issue #10707): a database
  // opened after the close would be left open, and locked, behind a stopped server, where the next server on the same directory
  // fails on its file lock. Read under the same lock by every load and create, so a load in flight when it is set has finished and
  // registered its database, which the close then closes, and every later one is refused
  private             boolean                               databasesClosedByStop;
  // Serialises start() and stop(). Deliberately an explicit lock rather than `synchronized` on the
  // instance: the JVM shutdown hook must be able to give up on it (see stopFromShutdownHook), because a
  // startup failure that calls System.exit() from inside start() would otherwise deadlock the JVM
  // permanently (issue #5418). Reentrant because start() calls stop() on its failure path.
  private final       ReentrantLock                         lifecycleLock                        = new ReentrantLock();
  /**
   * The thread currently holding {@link #lifecycleLock} through {@link #start()} or {@link #stop()}, or null. Read
   * by the shutdown hook (issue #7025): when that thread is parked inside {@code System.exit()} it is waiting for the
   * hook itself and will never release the lock, so the hook does not wait for it at all.
   */
  private volatile    Thread                                lifecycleOwner;
  /** The JVM shutdown hook this server registered (issue #9548). Assigned once, in {@code init()}. */
  private volatile    Thread                                shutdownHook;
  /** Whether {@link #shutdownHook} is currently added to the runtime; guarded by {@link #shutdownHookLock}. */
  private             boolean                               shutdownHookInstalled;
  private final       Object                                shutdownHookLock                     = new Object();
  private final       List<ReplicationCallback>             testEventListeners                   = new ArrayList<>();
  private volatile    STATUS                                status                               = STATUS.OFFLINE;
  /**
   * How many snapshot installs or snapshot-swap repairs are moving files on this node right now, not whether one
   * is (issue #7530). A depth rather than a flag because the window it guards is node-wide while the operations
   * that open it are per database: {@code SnapshotInstaller.recoverPendingSnapshotSwaps} takes it once per
   * repaired directory, to keep each window as short as the repair of one directory, and an {@code install} of a
   * different database can be holding it at the same time on another thread. With a boolean, whichever of the two
   * finished first cleared the window the other was still relying on, and HTTP clients were served from a
   * directory mid-swap. Every {@link #setSnapshotInstallInProgress} caller pairs its {@code true} with a
   * {@code false} in a {@code finally}, so the depth is balanced.
   */
  private final       AtomicInteger                         snapshotInstallsInProgress           = new AtomicInteger(0);
  private volatile    Function<LocalDatabase, DatabaseInternal> databaseWrapper;
  /**
   * True while this server is starting with high availability requested and no HA plugin has installed its
   * {@link #databaseWrapper} yet (issue #8270). The databases are opened and the network listeners started BEFORE the
   * HA plugin runs, and a database handed out in that window is the plain {@link LocalDatabase}: a write through it
   * commits here, is never replicated, and the Raft replay that follows splices the cluster's pages over it. Every
   * database opened while this is true refuses writes ({@link LocalDatabase#refuseWrites}) until it is wrapped, or
   * until startup concludes that no HA plugin is coming and the node runs standalone.
   */
  private volatile    boolean                               awaitingHAWrapper;
  // A wrapper is installed and the databases opened before it have not been re-wrapped yet (setDatabaseWrapper .. rewrapDatabases)
  private volatile    boolean                               rewrapPending;
  // Micrometer's global composite registry, the meter binders and the per-tuple timer caches of
  // MicrometerQueryMetricsRecorder/AbstractServerHttpHandler are JVM-wide, while a start()/stop() pair is
  // not: a start that adds a backing registry and a stop that removes none grows the composite by one
  // child per in-process restart. A composite meter answers count() from a single, arbitrarily chosen
  // child, and a child added after a recording starts at zero, so meters fed by an earlier generation
  // still resolve through find() but read back 0 (issue #5565). The install is therefore reference
  // counted - HA and embedded setups run several servers in one JVM - and the last one out dismantles it.
  private static final Object       METRICS_INSTALL_MUTEX = new Object();
  private static       int          metricsInstalls;
  private static       boolean      metricsFiltersInstalled;
  private static       Set<Meter.Id> metersBeforeInstall;
  private              boolean       metricsInstalled;
  private              MeterRegistry metricsRegistry;
  private              MeterRegistry metricsLoggingRegistry;
  private              JvmGcMetrics  metricsJvmGc;
  // Holds the per-follower gauge refresh scheduler open; must be closed on stop or the daemon
  // thread it starts leaks one instance per restart (issue #5850).
  private              HAReplicationMetrics haReplicationMetrics;
  private              ColumnarMetrics      columnarMetrics;
  // Executor-pool rows owned by THIS server rather than the JVM (issue #7856), closed in stopMetrics() so a restart
  // re-registers them against the new instances instead of leaving rows that read the stopped ones. Guarded by itself.
  private final        List<Closeable> instancePoolMetrics = new ArrayList<>();
  // The server-health monitor (low disk, heap pressure, JVM safepoint spikes). Issue #7124 fixed two defects in
  // it - the low-disk warning measured the JVM working directory rather than the configured database directory,
  // and the safepoint "spike" check compared two lifetime cumulative averages - on a class nothing constructed:
  // the field used to be commented out here, so none of its checks ran. Issue #7160 turned it back on, behind
  // arcadedb.server.healthCheck.enabled. Written under the lifecycle lock, read by stopInternal.
  private volatile    ServerMonitor                         serverMonitor;
  // key -> "file" | "runtime": the settings the operator supplied beyond -D and the environment (getOperatorSettingSource)
  private final        Map<String, String>                   operatorSettings = new ConcurrentHashMap<>();

  static {
    // must be called before any Logger method is used.
    System.setProperty("java.util.logging.manager", ServerLogManager.class.getName());
    LogManager.instance();
    ServerLogManager.enableReset(false);
  }

  public ArcadeDBServer() {
    this.configuration = new ContextConfiguration();
    serverRootPath = ServerPathUtils.setRootPath(configuration);
    serverConfigPath = resolveConfigPath(configuration, serverRootPath);
    loadConfiguration();
    // Right after the file load and before init() adds its own keys: what is in the context now came from the file
    for (final String key : configuration.getContextKeys())
      operatorSettings.put(key, "file");
    this.serverName = configuration.getValueAsString(GlobalConfiguration.SERVER_NAME);
    this.replicationLifecycleEventsEnabled = configuration.getValueAsBoolean(GlobalConfiguration.TEST);
    init();
  }

  public ArcadeDBServer(final ContextConfiguration configuration) {
    this.configuration = configuration;
    // The embedder handed these in: they are the operator's, as opposed to what the server puts in later
    for (final String key : configuration.getContextKeys())
      operatorSettings.put(key, "file");
    serverRootPath = ServerPathUtils.setRootPath(configuration);
    serverConfigPath = resolveConfigPath(configuration, serverRootPath);
    this.serverName = configuration.getValueAsString(GlobalConfiguration.SERVER_NAME);
    this.replicationLifecycleEventsEnabled = configuration.getValueAsBoolean(GlobalConfiguration.TEST);
    init();
  }

  public static void main(final String[] args) {
    if (!startOrStop(new ArcadeDBServer()))
      // The services a failed start left running (the wire-protocol listeners own non-daemon threads) must not keep
      // the process alive: a supervisor restarts it only when it exits (issue #12827)
      System.exit(1);
  }

  /**
   * Starts the server. A start that fails stops everything it had already brought up, because {@link #start()} leaves
   * that decision to its caller and the process entry point has nobody above it to decide.
   *
   * @return true if the server is running, false if the start failed and the server was stopped
   */
  static boolean startOrStop(final ArcadeDBServer server) {
    try {
      server.start();
      return true;
    } catch (final RuntimeException | Error e) {
      LogManager.instance().log(server, Level.SEVERE, "Error on starting the server, stopping the services that were started", e);
      CodeUtils.executeIgnoringExceptions(server::stop, "Error on stopping the server after a failed start", false);
      return false;
    }
  }

  /**
   * Where the operator supplied a setting that is NOT a system property or an environment variable: {@code "file"} (the
   * server configuration file, or the configuration an embedder passed in) or {@code "runtime"} (SET SERVER SETTING), else
   * null. It is what tells a setting the operator chose from one the server computed or put in its own configuration at
   * startup (support diagnostics report only the former as customised).
   */
  public String getOperatorSettingSource(final String key) {
    return operatorSettings.get(key);
  }

  /** Records that the operator set {@code key} while the server runs (SET SERVER SETTING). */
  public void markOperatorSetting(final String key) {
    if (key != null)
      operatorSettings.put(key, "runtime");
  }

  public ContextConfiguration getConfiguration() {
    return configuration;
  }

  /**
   * Refuses a value of a setting that would leave the server unable to take the command that corrects it, then asks every
   * plugin whether {@code setting} may take {@code value} while the server runs, before an operator's change is stored (see
   * {@link ServerPlugin#checkServerSettingChange}). The first refusal propagates to the caller.
   *
   * @throws ServerSettingRefusedException when the server or a plugin refuses the change
   */
  public void checkServerSettingChange(final GlobalConfiguration setting, final Object value) {
    if (setting == GlobalConfiguration.SERVER_HTTP_BODY_CONTENT_MAX_SIZE && value instanceof Number number
        && number.longValue() > 0L && number.longValue() < MIN_HTTP_BODY_CONTENT_MAX_SIZE)
      throw new ServerSettingRefusedException("'" + setting.getKey() + "' must be at least " + MIN_HTTP_BODY_CONTENT_MAX_SIZE
          + " bytes (or 0 or a negative number for no limit): below that every request that carries a body is refused, the"
          + " command that sets it back included, and only a restart of the server recovers", null);

    if (pluginManager == null)
      return;
    for (final ServerPlugin plugin : pluginManager.getPlugins()) {
      try {
        plugin.checkServerSettingChange(setting, value);
      } catch (final ServerSettingRefusedException e) {
        throw e;
      } catch (final IllegalArgumentException e) {
        throw new ServerSettingRefusedException(e.getMessage(), e);
      }
    }
  }

  /**
   * Stores a declared server setting an operator changes while the server runs, the one operation every surface that does
   * so goes through (HTTP and gRPC {@code SET SERVER SETTING} by way of the control plane, the MCP {@code set_server_setting}
   * tool): the server's own check and the plugins come first (issues #15046 and #9749), then the value is stored, then the
   * key is recorded as one the operator supplied (issue #9836), because the support diagnostics tell a chosen value from a
   * computed one by that record and by nothing else. A surface that stores a setting without it leaves a customised server
   * looking vanilla.
   * <p>
   * The check is not atomic with the store, and need not be: what a plugin refuses on is state fixed while it runs, and
   * plugins start before any admin surface listens.
   *
   * @param setting the declared setting to change
   * @param value   its new value, already coerced to the setting's type
   *
   * @throws ServerSettingRefusedException when the server or a plugin refuses the change; nothing is stored or recorded
   */
  public void storeOperatorSetting(final GlobalConfiguration setting, final Object value) {
    checkServerSettingChange(setting, value);
    // setValue also runs the side effect of a declared SCOPE.SERVER setting (arcadedb.server.logFormat swapping the console
    // formatter), so one whose effect is not a value somebody later reads takes effect here too (issue #7121)
    configuration.setValue(setting, value);
    markOperatorSetting(setting.getKey());
  }

  /** The configured {@code arcadedb.server.mode}: {@code development}, {@code test} or {@code production}. */
  public String getMode() {
    return configuration.getValueAsString(GlobalConfiguration.SERVER_MODE);
  }

  /**
   * The body of the server start event. Formatted with {@link Locale#ROOT} (issue #9968): the event log is served to any
   * REST client by {@code GET /api/v1/server}, and under the JVM default locale the CPU count came out in the locale's own
   * digits, so two nodes of one cluster reported a different string.
   */
  public static String startedMessage(final String mode, final int cpus, final long maxMemory) {
    return String.format(Locale.ROOT, "ArcadeDB Server started in '%s' mode (CPUs=%d MAXRAM=%s)", mode, cpus,
        FileUtils.getSizeAsString(maxMemory));
  }

  /**
   * Whether this server runs in {@code production} mode, where an error answered to a client CONCEALS the free-form
   * internal detail - a cause chain that can carry file paths, engine internals and schema names - and reports only
   * the bounded, structured parts a driver needs to act: the status/class, the leader address, the duplicated-key
   * details. {@code development} and {@code test} keep the full text to aid debugging.
   * <p>
   * Asked HERE and not re-derived per surface, so the setting means one thing everywhere. It used to be a private
   * helper on the HTTP handler base class, and the two surfaces added since - the control plane's SSE progress
   * stream and the gRPC error paths - reported raw internal messages regardless of it. Both are root-gated, so the
   * exposure was to an already-privileged caller; but concealment is either a policy or it is not, and a surface
   * that opts out silently makes it unreliable as one (issue #7472).
   */
  public boolean isProductionMode() {
    return isProductionMode(configuration);
  }

  /**
   * {@link #isProductionMode()} for a caller that holds the configuration rather than the server - the HTTP handler
   * base class, which is constructed against an {@code HttpServer} whose server may be a test double. Static so the
   * rule itself is written once and every surface reads the SAME one, whichever handle on the configuration it has.
   */
  public static boolean isProductionMode(final ContextConfiguration configuration) {
    return "production".equals(configuration.getValueAsString(GlobalConfiguration.SERVER_MODE));
  }

  /**
   * The server-health monitor, or {@code null} when the server is not running or
   * {@code arcadedb.server.healthCheck.enabled} is false (issue #7160).
   */
  public ServerMonitor getServerMonitor() {
    return serverMonitor;
  }

  /**
   * Shared Micrometer {@link ObservationRegistry} used to instrument server hot paths once and emit
   * both metrics and (when the optional tracing plugin registers a tracer) spans. With no tracer
   * attached the registry has no handlers and Observations are no-ops.
   */
  public ObservationRegistry getObservationRegistry() {
    return observationRegistry;
  }

  /**
   * Opens ({@code true}) or closes ({@code false}) one holder's share of the node-wide "a snapshot install is
   * moving files" window that {@code AbstractServerHttpHandler} answers with a 503. Nested and concurrent holders
   * are counted, so the window stays open until the last one releases it (issue #7530).
   * <p>
   * A {@code false} with no matching {@code true} is floored at zero rather than allowed to go negative: an
   * unbalanced release is a caller bug, and letting the depth drift below zero would wedge the window permanently
   * shut for every later install. It is logged rather than absorbed silently, because the bug it would be hiding -
   * one holder releasing another holder's window - is the exact class of bug this counter exists to prevent, and a
   * double release closes the window early for whoever is still moving files (review finding on PR #7631).
   */
  public void setSnapshotInstallInProgress(final boolean inProgress) {
    if (inProgress) {
      snapshotInstallsInProgress.incrementAndGet();
      return;
    }

    if (snapshotInstallsInProgress.getAndUpdate(depth -> depth > 0 ? depth - 1 : 0) == 0)
      LogManager.instance().log(this, Level.WARNING,
          "setSnapshotInstallInProgress(false) was called with no snapshot install or repair holding the window. "
              + "The release is ignored rather than driving the holder count negative, but it means some caller "
              + "released a window it did not open - which can close the window early for a caller that is still "
              + "moving database files");
  }

  public boolean isSnapshotInstallInProgress() {
    return snapshotInstallsInProgress.get() > 0;
  }

  public void start() {
    // #5418: the lifecycle mutex is an explicit ReentrantLock rather than `synchronized`, so the JVM
    // shutdown hook can wait for it with a TIMEOUT. See stopFromShutdownHook() for why that matters.
    // Reentrant because start() calls stop() on its own failure path.
    lifecycleLock.lock();
    try {
      recordLifecycleOwner();
      // Back after a stop() of this same instance took it away (issue #9548)
      installShutdownHook();
      startInternal();
    } catch (final RuntimeException | Error e) {
      // A start that fails after the metrics install (a plugin, the HTTP service, the databases) does not
      // necessarily reach stop(): callers own that decision. The reference count must be released anyway,
      // otherwise it never returns to zero and the last-one-out teardown is disabled for the life of the
      // JVM - the shared meters, timer caches and recorder of a server that never came up would survive
      // every later stop. Only the metrics install is undone here; the rest of the failure path is
      // unchanged, and a stop() that follows finds nothing left to dismantle.
      CodeUtils.executeIgnoringExceptions(this::stopMetrics, "Error on stopping the metrics collection", false);
      // Nor does the profiler keep describing the directory of a server that is not running (issue #7869).
      Profiler.withdrawDiskSpaceConfiguration(configuration);
      throw e;
    } finally {
      clearLifecycleOwner();
      lifecycleLock.unlock();
    }
  }

  /** Publishes the current thread as {@link #lifecycleOwner} on the outermost acquisition of the lifecycle lock. */
  private void recordLifecycleOwner() {
    if (lifecycleLock.getHoldCount() == 1)
      lifecycleOwner = Thread.currentThread();
  }

  /** Counterpart of {@link #recordLifecycleOwner()}, called before the outermost release. */
  private void clearLifecycleOwner() {
    if (lifecycleLock.getHoldCount() == 1)
      lifecycleOwner = null;
  }

  private void startInternal() {
    LogManager.instance().setContext(getServerName());

    welcomeBanner();

    if (status != STATUS.OFFLINE)
      return;

    applySoftMaxHeap();

    // A NEW LIFECYCLE OF THIS INSTANCE: A DATABASE A COMMAND CLOSED BEFORE THE LAST STOP IS NOT CLOSED ANY MORE (#10234)
    closedByCommand.clear();
    synchronized (databasesLock) {
      databasesClosedByStop = false;
    }
    databaseDirectoryNames = new DatabaseDirectoryNames(
        new File(configuration.getValueAsString(GlobalConfiguration.SERVER_DATABASE_DIRECTORY)),
        directory -> holdsDatabase(directory) || isAwaitingSnapshotRecovery(directory), ArcadeDBServer::isReservedDatabaseName);
    status = STATUS.STARTING;

    // A (re)start has not been held by the security-convergence gate yet (issue #8446).
    securityConvergenceGate.reset();

    // Issue #7869: the profiler behind GET /api/v1/server and the Studio disk card reads the database directory
    // through THIS configuration, which is where a directory set in config/server-configuration.json lands - the
    // file never reaches the process-wide enum. Withdrawn in stopInternal() and on a failed start.
    Profiler.publishDiskSpaceConfiguration(configuration);

    // Issue #10536: before anything reads the configuration directory, a directory moved off <root>/config (an empty
    // volume claim) gets the shipped defaults it is missing, from this very image and without a shell.
    ConfigDirectorySeeder.seedFromRoot(serverRootPath, serverConfigPath);

    // Armed before any database is opened: the HA plugin that wraps them starts only after the network listeners.
    awaitingHAWrapper = isHARequested();

    eventLog.start();

    try {
      lifecycleEvent(ReplicationCallback.TYPE.SERVER_STARTING, null);
    } catch (final Exception e) {
      throw new ServerException("Error on starting the server '" + serverName + "'", e);
    }

    // Discover plugins from lib/plugins directory
    pluginManager.discoverPlugins();
    notifyAlreadyRegistered();

    LogManager.instance().log(this, Level.INFO, "Starting ArcadeDB Server in %s mode with plugins %s ...",
        configuration.getValueAsString(GlobalConfiguration.SERVER_MODE),
        pluginManager != null && !pluginManager.getPluginNames().isEmpty() ?
            pluginManager.getPluginNames() : getAllPluginNames());

    // A REMOTE JMX AGENT WITHOUT AUTHENTICATION HANDS THIS PROCESS TO WHOEVER REACHES ITS PORT: SAY SO IN EVERY MODE
    final String jmxWarning = RemoteJmxCheck.unauthenticatedRemoteJmxWarning(System.getProperties());
    if (jmxWarning != null) {
      LogManager.instance().log(this, Level.SEVERE, jmxWarning);
      getEventLog().reportEvent(ServerEventLog.EVENT_TYPE.WARNING, "Security", null, jmxWarning);
    }

    // IN PRODUCTION MODE, APPLY SAFE DEFAULTS.
    // arcadedb.server.mode is SCOPE.SERVER, so it is authoritative in THIS server's configuration and only
    // incidentally in the process-wide enum, which nothing but a -D or an environment variable ever writes: a
    // server configuration file naming production mode used to leave every default below unapplied (issue #7233).
    // The two defaults themselves are SCOPE.DATABASE and stay on the enum on purpose - that is what a database
    // opened by this server inherits, since DatabaseFactory is handed a path and no ContextConfiguration.
    if ("production".equals(configuration.getValueAsString(GlobalConfiguration.SERVER_MODE))) {
      // WAL FLUSH: DEFAULT TO 1 FOR DURABILITY
      if (!GlobalConfiguration.TX_WAL_FLUSH.isChanged()) {
        GlobalConfiguration.TX_WAL_FLUSH.setValue(1);
        LogManager.instance().log(this, Level.INFO,
            """
            Production mode: WAL flush automatically set to 1 (flush without metadata) for durability. \
            Set arcadedb.txWalFlush=0 explicitly to disable or =2 for full fsync""");
      } else if (GlobalConfiguration.TX_WAL_FLUSH.getValueAsInteger() == 0) {
        LogManager.instance().log(this, Level.WARNING,
            """
            WAL flush is explicitly disabled (arcadedb.txWalFlush=0) in production mode. \
            Committed transactions may be lost on power failure or OS crash \
            unless your storage has battery-backed write cache or power-loss protection. \
            Set arcadedb.txWalFlush=1 or =2 for durability on standard hardware""");
      }

      // LOAD CSV: DISABLE LOCAL FILE ACCESS FOR SECURITY
      if (!GlobalConfiguration.OPENCYPHER_LOAD_CSV_ALLOW_FILE_URLS.isChanged()) {
        GlobalConfiguration.OPENCYPHER_LOAD_CSV_ALLOW_FILE_URLS.setValue(false);
        LogManager.instance().log(this, Level.INFO,
            """
            Production mode: LOAD CSV file access automatically disabled for security. \
            Set arcadedb.opencypher.loadCsv.allowFileUrls=true explicitly to enable""");
      }
    }

    // START METRICS & CONNECTED JMX REPORTER
    if (configuration.getValueAsBoolean(GlobalConfiguration.SERVER_METRICS))
      startMetrics();

    // Register the engine-boundary query tracer regardless of the metrics flag: it opens a span only
    // when the optional tracing plugin has attached a tracer to the ObservationRegistry, and is a
    // zero-cost no-op otherwise. This gives every wire protocol query/command spans from one point.
    QueryTracer.Holder.register(new MicrometerQueryTracer(observationRegistry));

    security = new ServerSecurity(this, configuration, serverConfigPath);
    security.startService();

    // #10218: STARTED HERE, IN PARALLEL WITH THE REST OF THE START: WHAT NEEDS NO DATABASE (THE PASSWORD HASHING, THE SQL
    // PARSER) IS WARM BY THE TIME THE SERVER IS ONLINE, AND THE REST WAITS FOR IT
    if (configuration.getValueAsBoolean(GlobalConfiguration.SERVER_QUERY_WARM_UP))
      queryWarmUp = new QueryWarmUp(this).start();
    final ServerSecurity installedSecurity = security;
    registerExecutorPoolMetrics("security_refresh", "ServerSecurity cached-permission refresh worker",
        installedSecurity::getPermissionsRefreshPoolStats,
        () -> installedSecurity.getPermissionRefreshStats().refreshesCoalesced());
    registerExecutorPoolMetrics("security_user_removal", "ServerSecurity worker that stops the work of the removed users",
        installedSecurity::getUserRemovalPoolStats, null);

    createDirectories();

    instanceId = InstanceIdResolver.resolve(configuration, Paths.get(serverConfigPath),
        Paths.get(configuration.getValueAsString(GlobalConfiguration.SERVER_DATABASE_DIRECTORY)),
        configuration.getValueAsString(GlobalConfiguration.HA_CLUSTER_NAME), serverName);
    LogManager.instance().log(this, Level.INFO, "Instance id: %s", instanceId);

    loadDatabases(false);

    security.loadUsers();

    // INITIALIZE AI CONFIGURATION (always available, inactive until subscription token is set)
    aiConfiguration = new AiConfiguration(Paths.get(serverConfigPath));
    aiConfiguration.load();

    // SUPPORT (registration with the ArcadeData customer portal, redacted diagnostics bundles): inactive until registered
    supportService = new SupportService(this, Paths.get(serverConfigPath));

    // START HTTP SERVER IMMEDIATELY. THE HTTP ADDRESS WILL BE USED BY HA
    httpServer = new HttpServer(this);

    pluginManager.startPlugins(ServerPlugin.PluginInstallationPriority.BEFORE_HTTP_ON);

    httpServer.startService();

    // HA is started via the plugin manager (RaftHAPlugin discovered via ServiceLoader)

    pluginManager.startPlugins(ServerPlugin.PluginInstallationPriority.AFTER_HTTP_ON);

    // HA WAS REQUESTED (EXPLICITLY VIA ha.enabled=true OR IMPLICITLY VIA A NON-BLANK ha.serverList) BUT NO
    // HAServerPlugin REGISTERED ITSELF. THE MOST COMMON CAUSE FOR EMBEDDED DEPLOYMENTS IS A MISSING
    // arcadedb-ha-raft DEPENDENCY: SINCE THE APACHE RATIS MIGRATION THE HA IMPLEMENTATION LIVES IN A
    // SEPARATE MODULE AND IS DISCOVERED VIA ServiceLoader, SO EMBEDDING arcadedb-server ALONE NO LONGER
    // ENABLES HA. WARN LOUDLY INSTEAD OF SILENTLY RUNNING STANDALONE.
    if (isHARequested() && haServer == null) {
      final String haWarning = """
          High availability was requested but no HA plugin was found on the classpath. \
          The node will run STANDALONE (no replication). Since the Apache Ratis migration the HA implementation \
          is in the separate 'arcadedb-ha-raft' module: add the 'arcadedb-ha-raft' dependency to your \
          (embedded) application, or use the official server distribution/Docker image which bundles it.""";
      LogManager.instance().log(this, Level.WARNING, haWarning);
      getEventLog().reportEvent(ServerEventLog.EVENT_TYPE.WARNING, "HA", null, haWarning);
    }

    // Every plugin has started: a database still unwrapped now stays unwrapped, so the node runs standalone as the
    // warning above says, and its databases accept writes again (issue #8270).
    if (databaseWrapper == null)
      stopAwaitingHAWrapper();

    // RELOAD DATABASES: A PLUGIN MAY HAVE REGISTERED A NEW ONE (LIKE THE GREMLIN SERVER), AND HA SNAPSHOT
    // RECOVERY MAY HAVE JUST RECONCILED A DIRECTORY THE FIRST PASS DEFERRED. THIS RUNS BEFORE THE DEFAULT
    // DATABASES SO A RECOVERED ONE IS REGISTERED RATHER THAN MISTAKEN FOR ABSENT AND RECREATED (ISSUE #7129).
    loadDatabases(true);

    try {
      loadDefaultDatabases();
    } catch (final Exception e) {
      // Security, the HTTP service and every BEFORE_HTTP_ON/AFTER_HTTP_ON plugin are already up at this point,
      // and a failing 'restore:' or 'import:' default-database command (issue #7484) can leave one created and
      // half-initialized. status is still STARTING here - it is only set to ONLINE below - so leaving the
      // exception to propagate on its own, the way it used to, left every one of those resources running with
      // no stop() ever called and no path back to OFFLINE: main() has already discarded this ArcadeDBServer
      // instance by the time the exception reaches it. stop() before rethrowing is the same recovery
      // lifecycleEvent(SERVER_UP)'s own failure handler below already uses, and it is reentrant with the lock
      // start() is still holding (see the field comment on lifecycleLock).
      stop();
      throw e;
    }

    pluginManager.startPlugins(ServerPlugin.PluginInstallationPriority.AFTER_DATABASES_OPEN);

    status = STATUS.ONLINE;

    // Issue #11068: closes the databases nobody uses, when arcadedb.server.databaseIdleTimeout or maxOpenDatabases asks for it
    idleCloser.start();

    // A server registered with a support key registers itself as an installation of the portal (after a delay, in the background)
    if (supportService != null)
      CodeUtils.executeIgnoringExceptions(supportService::startAutoRegistration, "Error on starting the support auto registration",
          false);

    LogManager.instance().log(this, Level.INFO, "Available query languages: %s",
        QueryEngineManager.getInstance().getAvailableLanguages());

    final String mode = getMode();

    final String msg = startedMessage(mode, Runtime.getRuntime().availableProcessors(), Runtime.getRuntime().maxMemory());
    LogManager.instance().log(this, Level.INFO, msg);

    getEventLog().reportEvent(ServerEventLog.EVENT_TYPE.INFO, "Server", null, msg);

    LogManager.instance().log(this, Level.INFO, Constants.SPONSOR_MSG);

    if ("production".equals(mode))
      logProductionChecklist();

    if (!"production".equals(mode) || configuration.getValueAsBoolean(GlobalConfiguration.STUDIO_ENABLED)) {
      final InputStream file = getClass().getClassLoader().getResourceAsStream("static/index.html");
      if (file != null) {
        final String studioHost = getStudioDisplayHost();
        LogManager.instance()
            .log(this, Level.INFO, "Studio web tool available at http://%s:%d ", studioHost, httpServer.getPort());
      }
    }

    startHealthCheck();

    try {
      lifecycleEvent(ReplicationCallback.TYPE.SERVER_UP, null);
    } catch (final Exception e) {
      stop();
      throw new ServerException("Error on starting the server '" + serverName + "'", e);
    }
  }

  /**
   * Starts the server-health monitor (issue #7160), unless {@code arcadedb.server.healthCheck.enabled} is false.
   * <p>
   * Last in the startup sequence, after the databases are open: the low-disk check measures the filesystem the
   * CONFIGURED database directory sits on, and the whole point of the warning is that it precedes a database
   * that can no longer write. Its thread is a daemon, so a monitor left running cannot hold the JVM up; it is
   * stopped explicitly in {@link #stopInternal()} all the same, because an embedded start/stop cycle would
   * otherwise leak one thread per restart.
   */
  private void startHealthCheck() {
    if (!configuration.getValueAsBoolean(GlobalConfiguration.SERVER_HEALTH_CHECK_ENABLED))
      return;

    serverMonitor = new ServerMonitor(this);
    serverMonitor.start();
  }

  private void logProductionChecklist() {
    LogManager.instance().log(this, Level.INFO, "Production checklist:");

    // WAL FLUSH
    final int walFlush = GlobalConfiguration.TX_WAL_FLUSH.getValueAsInteger();
    if (walFlush > 0)
      LogManager.instance().log(this, Level.INFO, "  - WAL flush: %d (%s) [OK]", walFlush,
          walFlush == 1 ? "flush without metadata" : "full fsync");
    else
      LogManager.instance().log(this, Level.WARNING, "  - WAL flush: disabled [WARNING]");

    // SSL
    final boolean ssl = configuration.getValueAsBoolean(GlobalConfiguration.NETWORK_USE_SSL);
    if (ssl)
      LogManager.instance().log(this, Level.INFO, "  - SSL: enabled [OK]");
    else
      LogManager.instance().log(this, Level.INFO, "  - SSL: disabled. Consider enabling for encrypted connections");

    // HA
    final boolean ha = configuration.getValueAsBoolean(GlobalConfiguration.HA_ENABLED);
    if (ha)
      LogManager.instance().log(this, Level.INFO, "  - High availability: enabled [OK]");
    else
      LogManager.instance().log(this, Level.INFO, "  - High availability: disabled. Consider enabling for fault tolerance");

    // LOAD CSV FILE ACCESS
    final boolean loadCsvFiles = GlobalConfiguration.OPENCYPHER_LOAD_CSV_ALLOW_FILE_URLS.getValueAsBoolean();
    if (!loadCsvFiles)
      LogManager.instance().log(this, Level.INFO, "  - LOAD CSV file access: disabled [OK]");
    else
      LogManager.instance().log(this, Level.WARNING,
          "  - LOAD CSV file access: enabled [WARNING]. Consider disabling for multi-tenant security");

    // BACKUP
    final boolean backup = configuration.getValueAsBoolean(GlobalConfiguration.BACKUP_ENABLED);
    if (backup)
      LogManager.instance().log(this, Level.INFO, "  - Backup support: enabled [OK]");
    else
      LogManager.instance().log(this, Level.WARNING,
          "  - Backup support: disabled [WARNING]. Set arcadedb.backup.enabled=true for production safety");

    // DEFAULT ROOT PASSWORD
    final String rootPassword = configuration.getValueAsString(GlobalConfiguration.SERVER_ROOT_PASSWORD);
    if (rootPassword != null && !rootPassword.isEmpty())
      LogManager.instance().log(this, Level.WARNING,
          "  - Root password: set via configuration [WARNING]. Consider using server-users.json instead");

    // STUDIO
    if (configuration.getValueAsBoolean(GlobalConfiguration.STUDIO_ENABLED))
      LogManager.instance().log(this, Level.WARNING,
          "  - Studio web tool: force-enabled (arcadedb.studio.enabled=true) [WARNING]. Restrict network access to it");
    else
      LogManager.instance().log(this, Level.INFO, "  - Studio web tool: disabled [OK]");
  }

  private void createDirectories() {

    LogManager.instance().log(this, Level.INFO, "Paths - server root: %s - config: %s - databases: %s - backups: %s",
        configuration.getValueAsString(GlobalConfiguration.SERVER_ROOT_PATH), serverConfigPath,
        configuration.getValueAsString(GlobalConfiguration.SERVER_DATABASE_DIRECTORY),
        configuration.getValueAsString(GlobalConfiguration.SERVER_BACKUP_DIRECTORY));

    final File configDir = new File(serverConfigPath);
    if (!configDir.exists()) {
      if (!configDir.mkdirs()) {
        LogManager.instance().log(this, Level.SEVERE, "Failed to create config directory: %s", configDir.getAbsolutePath());
        throw new ServerException("Unable to create config directory: " + configDir.getAbsolutePath());
      }
    }

    final File databaseDir = new File(configuration.getValueAsString(GlobalConfiguration.SERVER_DATABASE_DIRECTORY));
    if (!databaseDir.exists()) {
      if (!databaseDir.mkdirs()) {
        LogManager.instance().log(this, Level.SEVERE, "Failed to create databases directory: %s",
            databaseDir.getAbsolutePath());
        throw new ServerException("Unable to create databases directory: " + databaseDir.getAbsolutePath());
      }
    }

    final File backupsDir = new File(configuration.getValueAsString(GlobalConfiguration.SERVER_BACKUP_DIRECTORY));
    if (!backupsDir.exists()) {
      if (!backupsDir.mkdirs()) {
        LogManager.instance().log(this, Level.SEVERE, "Failed to create backups directory: %s",
            backupsDir.getAbsolutePath());
        throw new ServerException("Unable to create backups directory: " + backupsDir.getAbsolutePath());
      }
    }

  }

  private void welcomeBanner() {
    LogManager.instance().log(this, Level.INFO, "ArcadeDB Server v" + Constants.getVersion() + " is starting up...");

    final String osName = System.getProperty("os.name");
    final String osVersion = System.getProperty("os.version");
    final String vmName = System.getProperty("java.vm.name");
    final String vmVendorVersion = System.getProperty("java.vendor.version");
    final String vmVersion = System.getProperty("java.version");
    LogManager.instance().log(this, Level.INFO,
        "Running on " + osName + " " + osVersion + " - " + (vmName != null ? vmName : "Java") + " " + vmVersion + " " + (
            vmVendorVersion != null ?
                "(" + vmVendorVersion + ")" :
                ""));
  }

  /**
   * Asks the garbage collector to keep the heap within {@link GlobalConfiguration#SERVER_SOFT_MAX_HEAP_PERCENT} of its ceiling,
   * when the JVM was started without a soft limit of its own. ZGC otherwise grows the heap to the ceiling under a sustained write
   * load whatever is live, and keeps it committed.
   */
  private void applySoftMaxHeap() {
    final int percent = configuration.getValueAsInteger(GlobalConfiguration.SERVER_SOFT_MAX_HEAP_PERCENT);
    final long softMax = JVMUtils.applySoftMaxHeapPercent(percent);
    if (softMax > 0)
      LogManager.instance().log(this, Level.INFO, "Soft heap limit set to %s (%d%% of the heap ceiling, %s=%d)",
          FileUtils.getSizeAsString(softMax), percent, GlobalConfiguration.SERVER_SOFT_MAX_HEAP_PERCENT.getKey(), percent);
  }

  private Set<String> getPluginNames() {
    final Set<String> result = new LinkedHashSet<>();
    final String registeredPlugins = configuration.getValueAsString(GlobalConfiguration.SERVER_PLUGINS);
    if (registeredPlugins != null && !registeredPlugins.isEmpty()) {
      final String[] pluginEntries = registeredPlugins.split(",");
      for (final String p : pluginEntries) {
        final String[] pluginPair = p.split(":");
        final String pluginName = pluginPair[0];
        result.add(pluginName);
      }
    }
    return result;
  }

  private Set<String> getAllPluginNames() {
    final Set<String> result = new LinkedHashSet<>();
    // Add legacy plugins
    result.addAll(getPluginNames());
    // Add PluginManager plugins
    if (pluginManager != null)
      result.addAll(pluginManager.getPluginNames());
    return result;
  }

  public void stop() {
    lifecycleLock.lock();
    try {
      recordLifecycleOwner();
      stopInternal();
      // Only after a stop that completed: the databases are closed, so the hook has nothing left to order (issue #9548).
      // A stopInternal() that throws skips this on purpose and leaves the hook in place: whatever it failed to close is
      // still the hook's to close at the JVM exit, in its order.
      removeShutdownHook();
    } finally {
      clearLifecycleOwner();
      lifecycleLock.unlock();
    }
  }

  /** The JVM shutdown hook this server registered, which the engine's own hook waits for (issue #9548). */
  // @VisibleForTesting
  Thread getShutdownHook() {
    return shutdownHook;
  }

  /**
   * Adds this server's JVM shutdown hook, and registers it as the owner of the server's databases (issue #9548): the
   * engine's own hook closes every open database, and the JVM runs it concurrently with this one. {@link #stopInternal()}
   * stops the plugins - the Raft HA service, whose apply thread writes into the databases - BEFORE it closes the
   * databases, and the engine's hook used to close them in between: a leader committing across the shutdown then failed
   * to publish an entry the cluster had committed and quarantined its own database. Registered, this hook is waited for,
   * and the engine's hook closes only what is still open after it.
   * <p>
   * Called at construction and again by {@link #start()}, so a server stopped and started again in the same JVM gets its
   * hook back after {@link #removeShutdownHook()} took it away. A no-op once the JVM is shutting down.
   */
  // @VisibleForTesting
  void installShutdownHook() {
    synchronized (shutdownHookLock) {
      if (shutdownHookInstalled)
        return;
      try {
        Runtime.getRuntime().addShutdownHook(shutdownHook);
      } catch (final IllegalStateException e) {
        // The JVM is already shutting down: hooks can no longer be added, and this server is not going to run anyway
        return;
      }
      DatabaseFactory.registerOwningShutdownHook(shutdownHook);
      shutdownHookInstalled = true;
    }
  }

  /**
   * Takes the shutdown hook away once a {@link #stop()} has closed the databases (issue #9548): the hook has
   * nothing left to do, and an embedder or a test suite that creates and stops many servers would otherwise keep one
   * hook - and the whole server it captures - per instance for the life of the JVM. Once the JVM is shutting down the
   * runtime refuses the removal, and the hook stays registered with the engine too: a stop running on another thread
   * then (an emergency stop, a {@code System.exit()} from a Ratis thread) is exactly the ordering the engine's hook has
   * to keep waiting for.
   */
  private void removeShutdownHook() {
    synchronized (shutdownHookLock) {
      if (!shutdownHookInstalled)
        return;
      try {
        Runtime.getRuntime().removeShutdownHook(shutdownHook);
      } catch (final IllegalStateException e) {
        return;
      }
      DatabaseFactory.unregisterOwningShutdownHook(shutdownHook);
      shutdownHookInstalled = false;
    }
  }

  /**
   * Stops the server from the JVM shutdown hook, and NEVER blocks the JVM from exiting (issue #5418).
   * <p>
   * A shutdown hook that waits unconditionally for the lifecycle mutex can hang the process for good.
   * The observed path: {@link #start()} holds the mutex while Apache Ratis tries to bind its gRPC port;
   * if the port is taken, Ratis reports the failure by calling {@code System.exit()} from that very
   * thread. {@code System.exit()} runs the shutdown hooks and waits for them, so the starting thread is
   * now parked inside {@code Shutdown.exit()} still holding the mutex, while this hook waits for a mutex
   * that can never be released - a deadlock in which the JVM cannot exit and only SIGKILL ends it. Any
   * startup port conflict was enough to trigger it.
   * <p>
   * So the wait is bounded, and the bound depends on what the mutex holder is likely doing - see
   * {@link ShutdownHookBound} and {@link #chooseShutdownHookBound} (issue #7025):
   * <ul>
   *   <li>the holder is parked inside {@code System.exit()}: it is waiting for this hook and can never
   *       release the mutex, so there is nothing to wait for at all;</li>
   *   <li>{@code STARTING} with no database open yet: nothing worth flushing, so wait only briefly, for
   *       the benign race where a concurrent start is about to finish;</li>
   *   <li>anything else - databases are open, even though the status may still read {@code STARTING}
   *       because {@code loadDatabases()} runs long before the HTTP service, the plugins and the HA
   *       bring-up - a legitimate concurrent {@code stop()} may be flushing them, and so may the tail of a
   *       {@code start()} that has not released the mutex yet. Cutting that short would cost a WAL
   *       recovery on every open database at the next start (the #7025 report: a liveness probe killing
   *       a pod mid-start left three databases to replay their WAL on every restart, each one slower than
   *       the last). Wait up to {@code arcadedb.server.shutdownTimeout}.</li>
   * </ul>
   * If the mutex never arrives, the databases are left as they are: the next open replays the WAL,
   * exactly as after a kill. That is strictly better than a process that cannot be stopped.
   */
  // @VisibleForTesting
  void stopFromShutdownHook() {
    // Snapshot the status once: start() can flip it STARTING -> ONLINE while still holding the
    // lifecycle lock, so re-reading it after the bounded wait could describe a bound that was not
    // the one actually applied. The warning must be built from the same snapshot that chose the bound.
    final STATUS observedStatus = status;
    final Thread owner = lifecycleOwner;
    final boolean holderExiting =
        owner != null && !owner.equals(Thread.currentThread()) && isRunningShutdownHooks(owner.getStackTrace());
    final ShutdownHookBound bound = chooseShutdownHookBound(observedStatus, !databases.isEmpty(), holderExiting);
    final long timeout = shutdownHookTimeoutMs(bound);

    if (!awaitLifecycleLock(lifecycleLock, timeout)) {
      LogManager.instance().log(this, Level.WARNING, shutdownHookLockTimeoutWarning(timeout, observedStatus, bound));
      return;
    }

    try {
      stopInternal();
    } finally {
      lifecycleLock.unlock();
    }
  }

  /**
   * Picks the bound the shutdown hook waits under (issue #7025). The question that decides it is not "is the
   * status {@code STARTING}?" but "is there an open database to flush?": databases open at the start of
   * {@code startInternal()}, long before the status turns {@code ONLINE}, so a status-only rule applied the short
   * fixed bound to a server that had everything worth flushing already open. Static and side-effect free so every
   * cell of the decision can be pinned without driving a real JVM shutdown.
   *
   * @param status        the server status observed when the hook started
   * @param databasesOpen whether at least one database is registered
   * @param holderExiting whether the lifecycle lock holder is parked in {@code System.exit()} - see
   *                      {@link #isRunningShutdownHooks}
   */
  // @VisibleForTesting
  static ShutdownHookBound chooseShutdownHookBound(final STATUS status, final boolean databasesOpen,
      final boolean holderExiting) {
    if (holderExiting)
      return ShutdownHookBound.HOLDER_EXITING;
    if (status == STATUS.STARTING && !databasesOpen)
      return ShutdownHookBound.STARTING_NO_DATABASES;
    return ShutdownHookBound.CONFIGURED;
  }

  private long shutdownHookTimeoutMs(final ShutdownHookBound bound) {
    return switch (bound) {
      case HOLDER_EXITING -> 0;
      case STARTING_NO_DATABASES -> SHUTDOWN_HOOK_STARTING_TIMEOUT_MS;
      case CONFIGURED -> configuration.getValueAsLong(GlobalConfiguration.SERVER_SHUTDOWN_TIMEOUT);
    };
  }

  /**
   * Whether the given stack belongs to a thread that is running the JVM shutdown hooks, i.e. one parked inside
   * {@code System.exit()} / {@code Runtime.exit()} / {@code Shutdown.exit()} waiting for the hooks - this one
   * included - to finish. Such a thread holding the lifecycle lock is the #5418 deadlock shape, and it will never
   * release the lock however long the hook waits.
   */
  // @VisibleForTesting
  static boolean isRunningShutdownHooks(final StackTraceElement[] stack) {
    for (final StackTraceElement frame : stack) {
      final String className = frame.getClassName();
      if ("java.lang.Shutdown".equals(className))
        return true;
      if ("exit".equals(frame.getMethodName()) && ("java.lang.Runtime".equals(className) || "java.lang.System".equals(
          className)))
        return true;
    }
    return false;
  }

  /**
   * Builds the WARNING for a shutdown hook that could not acquire the lifecycle lock. The advice depends
   * on which bound was in effect: under {@link ShutdownHookBound#STARTING_NO_DATABASES} the wait is the fixed
   * {@link #SHUTDOWN_HOOK_STARTING_TIMEOUT_MS}, so pointing the operator at
   * {@code arcadedb.server.shutdownTimeout} would name the one setting that provably had no effect on
   * that branch (issue #6981); under {@link ShutdownHookBound#HOLDER_EXITING} no wait could have helped at all.
   * Extracted so the message can be tested without driving a real JVM shutdown.
   */
  // @VisibleForTesting
  static String shutdownHookLockTimeoutWarning(final long timeout, final STATUS status, final ShutdownHookBound bound) {
    final String hint = switch (bound) {
      case HOLDER_EXITING -> "The thread holding the lock is itself inside System.exit() waiting for this hook, so no "
          + "wait could have acquired it: the hook did not wait.";
      case STARTING_NO_DATABASES -> "This wait during STARTING with no database open yet is a fixed "
          + SHUTDOWN_HOOK_STARTING_TIMEOUT_MS + "ms bound not governed by arcadedb.server.shutdownTimeout.";
      case CONFIGURED -> "Raise arcadedb.server.shutdownTimeout if a legitimate shutdown needs longer.";
    };
    return """
        Could not acquire the server lifecycle lock within %dms while status is %s, so the shutdown hook is \
        returning WITHOUT a graceful stop and the JVM will exit. Another thread is inside start()/stop() and \
        did not release it - typically a startup failure that called System.exit() from inside start() (e.g. a \
        port already in use). Open databases were not closed cleanly; the next open replays the WAL. %s""".formatted(
        timeout, status, hint);
  }

  /**
   * Bounded acquisition of the lifecycle lock, preserving the interrupt flag. Extracted so the
   * shutdown-hook guard can be tested without driving a real JVM shutdown.
   *
   * @return {@code true} when the lock was acquired and the caller must unlock it
   */
  // @VisibleForTesting
  static boolean awaitLifecycleLock(final ReentrantLock lock, final long timeoutMs) {
    try {
      return lock.tryLock(Math.max(0, timeoutMs), TimeUnit.MILLISECONDS);
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
      return false;
    }
  }

  /**
   * Installs the cardinality backstops for the RED timers. Each caps the number of distinct values a
   * client-influenced tag may take and denies the meter beyond it, so a future route, a new wire protocol or a
   * plain regression can never grow the registry without bound. Every limit is read from the constant on the
   * component that produces the tag, so the registry-side bound and that component's own timer-cache bound stay
   * tied to one number rather than two independently-chosen ones.
   * <p>
   * Extracted so the filters can be applied to a throwaway registry and asserted directly, without starting a
   * server and without depending on JVM-wide state a {@code MeterFilter} can never be removed from.
   */
  // @VisibleForTesting
  static void installCardinalityMeterFilters(final MeterRegistry.Config config) {
    // arcadedb.http.requests / path: the handler already collapses unmatched URIs to a constant (issue #5025).
    config.meterFilter(MeterFilter.maximumAllowableTags("arcadedb.http.requests", "path", 100, MeterFilter.deny()));
    // arcadedb.http.requests / method: the handler already collapses a method outside the standard set onto a
    // constant, so the bound is the standard methods plus that constant.
    config.meterFilter(MeterFilter.maximumAllowableTags("arcadedb.http.requests", "method",
        AbstractServerHttpHandler.MAX_METHOD_TAG_VALUES, MeterFilter.deny()));
    // arcadedb.http.requests / db: the handler already collapses a {database} path parameter naming no existing
    // database onto a constant, but database name churn - or a future route exposing another free segment as
    // "db" - must not be able to grow the registry either (issue #6805). Not maximumAllowableTags: it counts
    // every name the JVM ever saw and never forgets one, so create/drop churn used the names up for good. This
    // one asks the budget the handler collapses on, which a dropped database gives its name back to (#15077).
    config.meterFilter(AbstractServerHttpHandler.databaseTagFilter());
    // arcadedb.query.duration / language: the recorder already collapses anything that does not name a
    // registered query engine onto a constant, but the language reaches it straight from the caller, so this
    // meter gets the same registry-side backstop its HTTP sibling has (issue #7122).
    config.meterFilter(MeterFilter.maximumAllowableTags("arcadedb.query.duration", "language",
        MicrometerQueryMetricsRecorder.MAX_LANGUAGE_TAG_VALUES
            + MicrometerQueryMetricsRecorder.RESERVED_LANGUAGE_TAG_VALUES,
        MeterFilter.deny()));
    // arcadedb.query.duration / db: same reasoning as the HTTP timer's "db" tag - the value is a real database
    // name, so only create/drop churn can grow it. The recorder collapses the names past the budget onto "other" itself
    // (DatabaseTagBudget), so what this denies is only what a path around it would register (issues #7122, #15077).
    config.meterFilter(MicrometerQueryMetricsRecorder.databaseTagFilter());
  }

  private void startMetrics() {
    synchronized (METRICS_INSTALL_MUTEX) {
      if (!metricsFiltersInstalled) {
        // A MeterFilter cannot be removed from a registry, so the whole set is installed once per JVM, and
        // before any meter exists as Micrometer requires MeterFilters to precede the meters they govern.
        installCardinalityMeterFilters(Metrics.globalRegistry.config());
        metricsFiltersInstalled = true;
      }

      if (metricsInstalls == 0)
        // Meters already registered belong to somebody else (typically the embedding application) and are
        // left alone by the shutdown. The flip side is the contract: from here until the last server stops,
        // the server owns every meter registered on the global registry, so an embedded application that
        // wants its own meters to outlive the server must register them before starting it, or on a registry
        // of its own added to the composite (what the Prometheus and OTLP plugins do). Taken before the
        // increment, so a failure here leaves nothing to release and no half-installed count behind.
        metersBeforeInstall = currentMeterIds();

      // Paired with the decrement in stopMetrics() through this flag, set in the same critical section as the
      // increment: anything that throws further down must still be able to release the count, or it never
      // returns to zero and the last-one-out teardown is disabled for the life of the JVM.
      metricsInstalled = true;
      metricsInstalls++;
    }

    // The registry and the binders below are deliberately installed outside the mutex: it guards only the
    // shared install state (counter, snapshot, filter). Two servers starting concurrently in one JVM can
    // interleave here safely, because registering an already-registered meter id is a no-op in Micrometer
    // and the counter transitions that decide the snapshot and the teardown are serialised above. Holding
    // the mutex across MXBean binding would serialise unrelated server startups for no benefit.

    metricsRegistry = new SimpleMeterRegistry();
    Metrics.addRegistry(metricsRegistry);

    new ClassLoaderMetrics().bindTo(Metrics.globalRegistry);
    new JvmMemoryMetrics().bindTo(Metrics.globalRegistry);
    // Registers notification listeners on the GC MXBeans, so it must be closed on shutdown.
    metricsJvmGc = new JvmGcMetrics();
    metricsJvmGc.bindTo(Metrics.globalRegistry);
    new ProcessorMetrics().bindTo(Metrics.globalRegistry);
    new JvmThreadMetrics().bindTo(Metrics.globalRegistry);
    // Engine executor pools (query parallelism + sparse-vector scoring) - exposes
    // arcadedb.executor.pool.{size,active,...} gauges tagged with pool=<name>.
    new PoolMetrics().bindTo(Metrics.globalRegistry);
    // Engine-wide Profiler stats (cache hit/miss, pages, WAL, MVCC conflicts, open files, tx,
    // queries) - exposes arcadedb.engine.* gauges read live from the Profiler on each scrape.
    new EngineMetricsBinder().bindTo(Metrics.globalRegistry);
    // HA replication health (heartbeat lag + replication lag) sourced live from the HA plugin -
    // exposes arcadedb.ha.* gauges; harmless no-op (all -1/0) when HA is disabled. Kept in a field
    // and closed in stopMetrics(), or the per-follower gauge refresh scheduler it starts leaks one
    // daemon thread per restart (issue #5850).
    haReplicationMetrics = new HAReplicationMetrics(this);
    haReplicationMetrics.bindTo(Metrics.globalRegistry);
    // Columnar projection health (rebuilds, apply, flush, merge, block cache) per database; closed in stopMetrics() like the above.
    columnarMetrics = new ColumnarMetrics(this);
    // Who says whether the name a late query, read or request publishes under is a database again or the one that was dropped
    // (issue #15083). This server among those of the JVM, until stopMetrics(): the recorder and the caches below are shared by
    // all of them, and a reference of theirs to one server outlived it when a sibling kept running.
    DroppedDatabaseMetrics.serverStarted(this);
    QueryMetricsRecorder.Holder.register(new MicrometerQueryMetricsRecorder());
    // From here the TimeSeries read handlers hand the engine an AggregationMetrics and publish what it counted
    // (issue #7717). Off, it answers null and the reads take the allocation-free path they always did.
    TimeSeriesReadMetrics.setEnabled(true);

    if (configuration.getValueAsBoolean(GlobalConfiguration.SERVER_METRICS_LOGGING)) {
      LogManager.instance().log(this, Level.INFO, "- Logging metrics enabled...");
      metricsLoggingRegistry = new LoggingMeterRegistry();
      Metrics.addRegistry(metricsLoggingRegistry);
    }
    LogManager.instance().log(this, Level.INFO, "Metrics Collection Started");
  }

  /**
   * Publishes an executor pool that belongs to this server - or to something it runs, such as a plugin or the HA
   * state machine - on the {@code arcadedb.executor.*} rows the JVM-wide pools use, so it reaches
   * {@code /api/v1/metrics} and Studio's "Executor Pools" card (issue #7856). See
   * {@link PoolMetrics#bindInstancePool} for the row it publishes and what the suppliers must honour.
   * <p>
   * The row lives until the returned handle is closed or this server stops, whichever comes first, so an owner
   * that outlives neither need not close it; one that can stop on its own, a plugin, should.
   *
   * @return the handle that removes the row; a no-op one when metrics are disabled for this server
   */
  public Closeable registerExecutorPoolMetrics(final String poolTag, final String description,
      final Supplier<PoolStats> stats, final LongSupplier coalesced) {
    return registerExecutorPoolMetrics(poolTag, description, stats, coalesced, null);
  }

  /**
   * As {@link #registerExecutorPoolMetrics(String, String, Supplier, LongSupplier)}, for a pool whose extra gauges
   * depend on how it handles saturation (issue #8856): {@code coalesced} and {@code rejected} may each be
   * {@code null}, and the gauge is then not published. See
   * {@link PoolMetrics#bindInstancePool(MeterRegistry, String, String, Supplier, LongSupplier, LongSupplier)}.
   */
  public Closeable registerExecutorPoolMetrics(final String poolTag, final String description,
      final Supplier<PoolStats> stats, final LongSupplier coalesced, final LongSupplier rejected) {
    synchronized (instancePoolMetrics) {
      if (!metricsInstalled)
        return () -> {
        };
      final Closeable handle = PoolMetrics.bindInstancePool(Metrics.globalRegistry, poolTag, description, stats,
          coalesced, rejected);
      instancePoolMetrics.add(handle);
      return handle;
    }
  }

  private void stopMetrics() {
    if (!metricsInstalled)
      // Metrics were disabled for this server, or already dismantled: nothing of ours to release.
      return;

    synchronized (instancePoolMetrics) {
      metricsInstalled = false;
      // Before the last-one-out teardown below, and regardless of it: with a sibling server still running that
      // teardown is skipped, and these rows would otherwise keep reading this server's stopped pools.
      for (final Closeable handle : instancePoolMetrics)
        CodeUtils.executeIgnoringExceptions(handle::close, "Error on removing an executor pool's metrics", false);
      instancePoolMetrics.clear();
    }

    LogManager.instance().log(this, Level.INFO, "- Stop metrics collection");

    // Regardless of the last-one-out teardown below, like the rows above: a stopped server has no database to answer for
    DroppedDatabaseMetrics.serverStopped(this);

    if (metricsJvmGc != null) {
      CodeUtils.executeIgnoringExceptions(metricsJvmGc::close, "Error on closing the JVM GC metrics", false);
      metricsJvmGc = null;
    }
    if (haReplicationMetrics != null) {
      CodeUtils.executeIgnoringExceptions(haReplicationMetrics::close, "Error on closing the HA replication metrics", false);
      haReplicationMetrics = null;
    }
    if (columnarMetrics != null) {
      CodeUtils.executeIgnoringExceptions(columnarMetrics::close, "Error on closing the columnar metrics", false);
      columnarMetrics = null;
    }
    if (metricsLoggingRegistry != null) {
      removeMeterRegistry(metricsLoggingRegistry);
      metricsLoggingRegistry = null;
    }
    // Null when the install threw before getting this far: the count below is released either way.
    if (metricsRegistry != null) {
      removeMeterRegistry(metricsRegistry);
      metricsRegistry = null;
    }

    synchronized (METRICS_INSTALL_MUTEX) {
      if (--metricsInstalls > 0)
        // A sibling server in this JVM still publishes to the shared registry: leave its meters in place.
        return;

      // Last one out: the engine must stop timing queries, the cached timers must not outlive the
      // registries that backed them, and no meter may survive to be read from a later generation that
      // never recorded into it.
      QueryMetricsRecorder.Holder.register(QueryMetricsRecorder.NO_OP);
      MicrometerQueryMetricsRecorder.invalidateTimerCache();
      AbstractServerHttpHandler.invalidateTimerCache();
      TimeSeriesReadMetrics.setEnabled(false);

      for (final Meter meter : Metrics.globalRegistry.getMeters())
        if (!metersBeforeInstall.contains(meter.getId()))
          Metrics.globalRegistry.remove(meter);

      metersBeforeInstall = null;
    }
  }

  private static void removeMeterRegistry(final MeterRegistry registry) {
    Metrics.removeRegistry(registry);
    CodeUtils.executeIgnoringExceptions(registry::close, "Error on closing the metrics registry", false);
  }

  private static Set<Meter.Id> currentMeterIds() {
    final Set<Meter.Id> ids = new HashSet<>();
    Metrics.globalRegistry.forEachMeter(meter -> ids.add(meter.getId()));
    return ids;
  }

  private void stopInternal() {
    if (status == STATUS.OFFLINE || status == STATUS.SHUTTING_DOWN)
      return;

    LogManager.instance().log(this, Level.INFO, "Shutting down ArcadeDB Server...");

    try {
      lifecycleEvent(ReplicationCallback.TYPE.SERVER_SHUTTING_DOWN, null);
    } catch (final Exception e) {
      throw new ServerException("Error on stopping the server '" + serverName + "'", e);
    }

    status = STATUS.SHUTTING_DOWN;

    // First, before any plugin is stopped (issue #15238): the plugins stop in the reverse of their discovery order, and a
    // plugin ahead of the HA one in that order can wait for a long time in its stopService() (a running scheduled backup:
    // up to 30 s), which a Kubernetes pod does not have. A leader hands its leadership off here, while it is still a full
    // member of the cluster, so the followers do not wait out an election timeout for a leader that is going away.
    final HAServerPlugin ha = haServer;
    if (ha != null)
      CodeUtils.executeIgnoringExceptions(ha::prepareForShutdown, "Error on preparing the HA service for shutdown", true);

    // Before the databases close: a check running now must not close one the shutdown is closing too
    CodeUtils.executeIgnoringExceptions(idleCloser::stop, "Error on stopping the idle database closer", false);

    // Before anything it reports on goes away: the monitor reads the event log and the configured database
    // directory, and one restart per leaked daemon thread is what an embedded start/stop cycle would cost.
    if (serverMonitor != null) {
      CodeUtils.executeIgnoringExceptions(serverMonitor::stop, "Error on stopping the server health monitor", false);
      serverMonitor = null;
    }

    // Issue #7869: hand the profiler's disk figures back to another running server, or to the process-wide setting.
    Profiler.withdrawDiskSpaceConfiguration(configuration);

    // The previews of the support bundle are temporary files: deleted on shutdown
    if (supportService != null) {
      CodeUtils.executeIgnoringExceptions(supportService::close, "Error on stopping the support service", false);
      supportService = null;
    }

    // Stop plugins managed by PluginManager first
    if (pluginManager != null)
      pluginManager.stopPlugins();

    if (haServer != null)
      CodeUtils.executeIgnoringExceptions(haServer::stopService, "Error on stopping HA service", false);

    if (httpServer != null)
      CodeUtils.executeIgnoringExceptions(httpServer::stopService, "Error on stopping HTTP service", false);

    if (security != null)
      CodeUtils.executeIgnoringExceptions(security::stopService, "Error on stopping Security service", false);

    // Issue #10707: from here no database is opened or created (see databasesClosedByStop). A thread still running after the
    // services stopped - a security reload sweep, a request that outlived the HTTP server - is refused instead of reopening a
    // directory the next server on it then finds locked
    synchronized (databasesLock) {
      databasesClosedByStop = true;
    }

    for (final ServerDatabase db : databases.values())
      CodeUtils.executeIgnoringExceptions(db.getEmbedded()::close, "Error closing database '" + db.getName() + "'",
          false);
    databases.clear();

    // Deliberately last: the timer caches are cleared and the meters removed without holding off recording
    // threads, so this must run once the plugins, the HTTP service and the databases are down and nothing is
    // left to repopulate them. Keep it after those shutdowns.
    CodeUtils.executeIgnoringExceptions(this::stopMetrics, "Error on stopping the metrics collection", false);

    LogManager.instance().log(this, Level.INFO, "ArcadeDB Server is down");

    try {
      lifecycleEvent(ReplicationCallback.TYPE.SERVER_DOWN, null);
    } catch (final Exception e) {
      throw new ServerException("Error on stopping the server '" + serverName + "'", e);
    }

    LogManager.instance().setContext(null);
    status = STATUS.OFFLINE;

    getEventLog().reportEvent(ServerEventLog.EVENT_TYPE.INFO, "Server", null, "Server shutdown correctly");

    ServerLogManager.resetFinally();
  }

  public Collection<ServerPlugin> getPlugins() {
    return Collections.unmodifiableCollection(pluginManager.getPlugins());
  }

  /**
   * The database {@code databaseName}, opened from disk when it is not open: the operator's own entry point. It sees past the
   * marks that keep a client out of a name an operator has taken away (a {@code close database}, a restore in progress), because
   * the steps that set those marks resolve the name through here too - {@code open database}, the restore replacing its target,
   * the snapshot installer. <b>A listener serving a client must call {@link #getDatabaseForClient(String)} instead</b> (issue
   * #10533): a client that reached the database through this method could open the copy an {@code overwrite} restore is about
   * to destroy and have its writes acknowledged and then discarded.
   * <p>
   * Named for whom it serves (issue #10802): as {@code getDatabase(String)}, the shortest of the resolvers, it was the one a new
   * client handler reached for by default (#10533, #10690 both did).
   */
  public ServerDatabase getDatabaseForOperator(final String databaseName) {
    return getDatabase(databaseName, false, true);
  }

  /**
   * The operator's entry point under its former name, kept for one release for the embedded servers and plugins built against
   * it (issue #10802).
   *
   * @deprecated it opens a database past a {@code close database} and a restore in progress. Call
   * {@link #getDatabaseForOperator(String)} for an operator's own step, {@link #getDatabaseForClient(String)} for a database a
   * client names
   */
  @Deprecated(since = "26.11.1", forRemoval = true)
  public ServerDatabase getDatabase(final String databaseName) {
    return getDatabaseForOperator(databaseName);
  }

  /**
   * The database a client of a wire protocol (Postgres, Bolt, gRPC, Redis, MongoDB, MCP, Gremlin) names, opened from disk when it
   * is not open (issue #10533). Same as {@link #getDatabaseForOperator(String)} except that a name an operator has taken away is
   * refused with {@link DatabaseNotAvailableException}, as {@link #getDatabaseForRequest} does for HTTP: a database a {@code close
   * database} command closed stays closed until {@code open database}, and one a restore holds is not opened for a client, whose
   * writes the swap of the restore would discard. A name being dropped is refused to every caller.
   * <p>
   * A database that is already open is served as before, with no lock: one a restore holds keeps its readers until the swap and
   * refuses every write in the database itself, so a handle resolved before the restore began is refused too (issue #10689).
   * Unlike {@link #getDatabaseForRequest} this does not look at the disk before taking the lock: a name that is neither open nor on
   * disk is refused under it, right before the open, with a {@link DatabaseNotFoundException} that names the database and not its
   * directory on the server (issue #12830).
   * <p>
   * A name reserved for the server's own use (see {@link #isReservedDatabaseName}) and a directory that holds no database (see
   * {@link #holdsDatabase}) are no database for a client, whatever is registered or on disk: they are refused with
   * {@link DatabaseNotFoundException}, as {@link #getDatabaseForRequest} does, and nothing is opened or created in them (issue
   * #8805). Only the operator's own entry point, {@link #getDatabaseForOperator(String)}, opens a reserved name.
   */
  public ServerDatabase getDatabaseForClient(final String databaseName) {
    checkNameIsNotReserved(databaseName);
    return getDatabase(databaseName, false, true, false, true);
  }

  /** Refuses a name reserved for the server's own use as a database a client names, whether or not an operator registered it. */
  private static void checkNameIsNotReserved(final String databaseName) {
    if (isReservedDatabaseName(databaseName))
      throw new DatabaseNotFoundException("Database '" + databaseName + "' does not exist");
  }

  public ServerDatabase getOrCreateDatabase(final String databaseName) {
    return getDatabase(databaseName, true, true);
  }

  /**
   * The database a client request names, opened now when it is on disk but not open (issue #10234): with
   * {@link GlobalConfiguration#SERVER_DATABASE_LOADATSTARTUP} off, or after a {@code close database}, a database was
   * reachable over the binary protocols - which have always opened it on demand - but not over HTTP, which answered that
   * it was not available until somebody opened it by hand. A server holding thousands of databases can now leave them
   * closed at start and open each on its first request.
   * <p>
   * Only a directory that holds a database is opened: one the operating system or the storage put in the database
   * directory must not become a database because a request named it (issue #8805). Any other name is refused as before,
   * with {@link DatabaseNotAvailableException}. The caller has already checked that the user may access the database.
   * <p>
   * A database a {@code close database} command closed is not reopened by a request: it was closed on purpose - a restore
   * of its files, a cold backup - and stays closed until {@code open database} (see {@link #markClosedByCommand}). The
   * binary protocols (Postgres, Bolt, gRPC, Redis, MongoDB) get the same refusal through {@link #getDatabaseForClient} (issue
   * #10533).
   */
  public ServerDatabase getDatabaseForRequest(final String databaseName) {
    // A NULL OR BLANK NAME GETS THE ANSWER IT ALWAYS DID (IllegalArgumentException), NOT A NullPointerException OUT OF THE MAP
    if (databaseName == null || databaseName.isBlank())
      return getDatabase(databaseName, false, false);

    // BEFORE THE REGISTRY: A RESERVED NAME THAT AN OPERATOR'S STEP REGISTERED IS NOT SERVED TO A REQUEST EITHER
    checkNameIsNotReserved(databaseName);

    final ServerDatabase db = databases.get(databaseName);
    if (status == STATUS.ONLINE && db != null && db.isOpen())
      return db;

    // ONLY WHILE THE SERVER IS ONLINE: NOT WHILE IT STARTS (THE DATABASES ARE BEING LOADED, AND THE HA PLUGIN RE-WRAPS THEM) AND
    // NOT WHILE IT STOPS (A DATABASE OPENED THEN WOULD BE LEFT OPEN BEHIND THE SHUTDOWN). A NAME AN OPERATOR HAS TAKEN AWAY (CLOSED,
    // BEING DROPPED, BEING RESTORED) IS REFUSED BY getDatabase UNDER databasesLock, WHERE THE OPERATOR'S OWN STEP IS SERIALISED WITH
    // THE LOAD (ISSUES #10234, #10388): A CHECK MADE HERE, WITHOUT THE LOCK, WOULD BE A SAMPLE THAT CAN GO STALE BEFORE THE OPEN
    if (status == STATUS.ONLINE) {
      // VALIDATED BEFORE THE NAME BECOMES A PATH: A NAME THAT LEAVES THE DATABASE DIRECTORY NEVER REACHES THE DISK CHECK, AND IS
      // ANSWERED AS IT ALWAYS WAS (NOT AVAILABLE), NOT WITH A NEW KIND OF ERROR
      if (isValidDatabaseName(databaseName)) {
        final File directory = new File(
            configuration.getValueAsString(GlobalConfiguration.SERVER_DATABASE_DIRECTORY) + File.separator + databaseName);
        if (holdsDatabase(directory))
          return getDatabase(databaseName, false, true, false, true);
      }
    }
    return getDatabase(databaseName, false, false);
  }

  public FileServerEventLog getEventLog() {
    return eventLog;
  }

  public boolean isStarted() {
    return status == STATUS.ONLINE;
  }

  public STATUS getStatus() {
    return status;
  }

  public boolean existsDatabase(final String databaseName) {
    return databases.containsKey(databaseName);
  }

  /**
   * Returns the monitor that serialises every check-then-act on the database registry (load, create, register,
   * reopen). Callers that must make a multi-step registry mutation atomic with respect to concurrent
   * {@link #getDatabase} / {@link #createDatabase} calls synchronize on this object. The HA snapshot installer
   * holds it across its close-&gt;file-swap-&gt;reopen sequence so no concurrent open observes the transient
   * half-swapped on-disk directory (issue #4832).
   */
  public Object getDatabasesLock() {
    return databasesLock;
  }

  /**
   * Claims {@code databaseName} for a restore that is about to start, so that no database can be created under that
   * name until the restore has swapped its result into place (issue #7441).
   * <p>
   * The caller takes this in the same {@link #getDatabasesLock()} section as its own "does the target already exist"
   * check and releases it from a {@code finally} around the whole restore - {@link ServerControlPlane#restoreDatabase}
   * and {@link ServerControlPlane#restoreBackup} are the two that do. Taking it separately would leave the same
   * window the claim exists to close, only narrower.
   * <p>
   * The caller's existence check runs inside that same lock section, which puts a {@code File.exists()} stat under
   * the monitor every open and create on this server contends on. That is deliberate - sampling the name outside the
   * lock is the bug - and it is one stat on a path taken once per restore, against a lock that
   * {@link #createDatabase} already holds across the creation of a whole database.
   * <p>
   * A claim is not a lock a creator waits on. {@link #createDatabase} is refused immediately with
   * {@link ServerControlPlane.OperationInProgressException}, which HTTP answers with a 409 and gRPC with
   * {@code ABORTED}: parking a create behind a multi-GB download would be a worse answer than telling the caller to
   * retry. It is also per server instance rather than per JVM, matching {@link BackupCoordinator}: an HA test and a
   * co-located pair of nodes run several servers with the same database names in one process.
   * <p>
   * Re-claiming a name already claimed is not rejected here. Two restores of one database cannot get this far - the
   * {@link BackupCoordinator} slot refuses the second one before it reaches the pre-check (issue #7384) - so a
   * rejection would be unreachable code standing in for an invariant that is enforced elsewhere.
   */
  public void reserveDatabaseNameForRestore(final String databaseName) {
    synchronized (databasesLock) {
      restoringDatabaseNames.add(databaseName);
      // The target an 'overwrite' restore replaces stays open and keeps its readers until the swap, and accepts no write from now
      // on (issue #10689): one acknowledged meanwhile would be destroyed by the swap. Refused in the database itself, at every
      // commit and schema change, so a client that resolved it before the claim - a Postgres session, a Bolt connection, a
      // transaction begun earlier - is refused as well as one that resolves it now. A commit that passed the check just before
      // the refusal went up is waited for by awaitCommitsInFlightOn, which the restore calls once it has left this lock
      final ServerDatabase target = databases.get(databaseName);
      if (target != null)
        refuseWritesWhileRestoring(target);
    }
  }

  /**
   * Waits for every commit to {@code databaseName} that was already running when the restore claimed it (issue #10689): one
   * that passed the write refusal's check just before the refusal went up would otherwise complete during the download, be
   * acknowledged, and be destroyed by the swap. Called by the restore right after {@link #reserveDatabaseNameForRestore}, and
   * NOT under {@link #getDatabasesLock()}: the wait lasts as long as the slowest commit in flight, and every open on this
   * server contends on that monitor.
   * <p>
   * Under HA the commits made on OTHER nodes are not commits of this database: a replica runs phase 1 of its own and ships the
   * entry, which the leader may have accepted before the claim and not applied yet. The HA plugin holds the database for the
   * restore from here (issue #10974), refusing those entries from now on and waiting for the ones already accepted, until
   * {@link #releaseDatabaseNameReservedForRestore} ends the hold.
   */
  public void awaitCommitsInFlightOn(final String databaseName) {
    final ServerDatabase target = databases.get(databaseName);
    if (target != null && target.isOpen() && target.getEmbedded() instanceof LocalDatabase local)
      local.awaitCommitsInFlight();
    final HAServerPlugin ha = haServer;
    if (ha != null)
      ha.holdReplicatedWritesForRestore(databaseName);
  }

  /**
   * Releases the claim {@link #reserveDatabaseNameForRestore} took. Always call it from a {@code finally}: a claim
   * leaked by a failed restore would refuse every later create of that name until the server restarts, turning one
   * bad URL into an outage. The write refusal the claim put on the database registered under the name - the target a failed
   * restore left in place, or the copy a successful one swapped in - ends with it.
   */
  public void releaseDatabaseNameReservedForRestore(final String databaseName) {
    synchronized (databasesLock) {
      // the restore may have left a database on disk that is not opened (issue #10567)
      invalidateDatabaseDirectoryNames();
      restoringDatabaseNames.remove(databaseName);
      final ServerDatabase registered = databases.get(databaseName);
      if (registered != null && registered.getEmbedded() instanceof LocalDatabase local)
        local.acceptWrites(RESTORE_WRITE_REFUSAL);
    }
    // The hold awaitCommitsInFlightOn took on the writes other nodes replicate through this one (issue #10974)
    final HAServerPlugin ha = haServer;
    if (ha != null)
      ha.releaseReplicatedWritesForRestore(databaseName);
  }

  /**
   * Puts the refusal of a restore in progress on {@code database}: reads go on, every write is answered "not available". Called
   * under {@link #databasesLock}, where the claim changes, for the database registered when the claim is taken and for one opened
   * while it stands (the operator's own steps may open it: {@code open database}, the restore dropping its target).
   */
  private static void refuseWritesWhileRestoring(final ServerDatabase database) {
    if (database.getEmbedded() instanceof LocalDatabase local)
      local.refuseWrites(RESTORE_WRITE_REFUSAL, true);
  }

  /** Whether a restore on this server currently holds {@code databaseName}. */
  public boolean isDatabaseNameReservedForRestore(final String databaseName) {
    synchronized (databasesLock) {
      return restoringDatabaseNames.contains(databaseName);
    }
  }

  /**
   * Whether an operator holds {@code databaseName} right now: a restore reserved it, a {@code close database} closed it, or a drop is
   * deleting its files. Such a database EXISTS and is not registered, so {@link #existsDatabase} cannot tell it from a name that is no
   * database at all, which is the question a protocol that guesses whether a key prefix names a database has to answer (Redis, issue
   * #10553); {@link #getDatabaseForClient} refuses it with {@link DatabaseNotAvailableException}.
   * <p>
   * Lock-free: three reads of concurrent sets, no {@link #getDatabasesLock()}, because the caller is a command's hot path and the lock
   * is held across the whole close, swap and reopen of a snapshot install. The answer is a sample, as {@link #existsDatabase} is.
   * A caller asks {@link #existsDatabase} FIRST and this second: every hold goes up before the registry entry it replaces leaves
   * (a close command in {@code removeDatabase}, a restore reservation and a drop before they start), so a name that is gone from the
   * registry is already held.
   */
  public boolean isDatabaseHeld(final String databaseName) {
    return closedByCommand.contains(databaseName) || restoringDatabaseNames.contains(databaseName)
        || beingDropped.contains(databaseName);
  }

  /**
   * Whether {@code databaseName} is a database of this server, open or not: registered ({@link #existsDatabase}), held by an
   * operator ({@link #isDatabaseHeld}), or a directory of the database directory that holds a database nothing opened yet - with
   * {@link GlobalConfiguration#SERVER_DATABASE_LOADATSTARTUP} off, every database until its first request - or that a snapshot
   * install left pending (issue #10567). The question a protocol that guesses whether a key prefix names a database has to answer
   * (Redis); {@link #getDatabaseForClient} then opens the database, or refuses one that is held or pending.
   * <p>
   * Lock-free, and without a look at the disk on each call: the directory part is answered from a listing kept in memory (see
   * {@link DatabaseDirectoryNames}), because the caller is the hot path of every command whose key has a dot in it. The answer is
   * a sample, as {@link #existsDatabase} is, asked in the order {@link #isDatabaseHeld} documents.
   */
  public boolean isDatabaseOfServer(final String databaseName) {
    if (databaseName == null || databaseName.isEmpty())
      return false;
    if (existsDatabase(databaseName) || isDatabaseHeld(databaseName))
      return true;
    final DatabaseDirectoryNames names = databaseDirectoryNames;
    return names != null && names.contains(databaseName);
  }

  /** The database directory changed under the server's hands: {@link #isDatabaseOfServer} lists it again. */
  private void invalidateDatabaseDirectoryNames() {
    final DatabaseDirectoryNames names = databaseDirectoryNames;
    if (names != null)
      names.invalidate();
  }

  /** Called under {@link #databasesLock} by every path that would open or create a database (issue #10707). */
  private void checkDatabasesNotClosedByStop(final String databaseName) {
    if (databasesClosedByStop)
      throw new DatabaseNotAvailableException(
          "Database '" + databaseName + "' is not available: the server '" + serverName + "' is stopped");
  }

  /**
   * The refusal of a caller that may not open a database ({@code allowLoad=false}) and finds {@code databaseName} not open, called
   * under {@link #databasesLock}. A name that is no database on this server is {@link DatabaseNotFoundException}: permanent, and the
   * caller's to correct. Anything else is a database that exists and cannot serve the request now, told apart by its reason, which
   * a client is shown where the message is concealed (issue #10872). Before, both were the same bare
   * {@link DatabaseNotAvailableException}, and HTTP answered a database an operator closed as one that does not exist.
   * <p>
   * No look at the disk: this runs under the lock every open of the server takes, on the path a flood of requests for names that
   * are no database reaches. Whether the name is a database is answered by {@link #isDatabaseOfServer}, from the registry, the
   * operators' holds and the in-memory listing of the database directory.
   */
  private DatabaseNotAvailableException notOpenForThisCaller(final String databaseName) {
    if (beingDropped.contains(databaseName))
      return new DatabaseNotAvailableException(
          "Database '" + databaseName + "' is not available: it is being dropped and its files are being deleted", Reason.DROPPING);
    if (closedByCommand.contains(databaseName))
      return new DatabaseNotAvailableException("Database '" + databaseName + "' is not available: it was closed by a "
          + "'close database' command and stays closed until 'open database'", Reason.CLOSED);
    if (restoringDatabaseNames.contains(databaseName))
      return new DatabaseNotAvailableException("Database '" + databaseName + "' is not available: a restore of it is in progress",
          Reason.RESTORING);

    // A name that leaves the database directory, or one reserved for the server's own use, is no database whatever is on disk
    if (isReservedDatabaseName(databaseName) || !isValidDatabaseName(databaseName) || !isDatabaseOfServer(databaseName))
      return new DatabaseNotFoundException("Database '" + databaseName + "' does not exist");
    return new DatabaseNotAvailableException("Database '" + databaseName + "' is not available");
  }

  /**
   * Refuses to bring a database into existence under a name an in-flight restore has claimed. Called from the two
   * places in this class that reach {@code DatabaseFactory.create()}, both already holding {@link #databasesLock},
   * which is what makes the refusal atomic with the claim rather than another unsynchronised sample.
   * <p>
   * The exception type is {@link ServerControlPlane.OperationInProgressException} rather than a new one of this
   * class's own because it is what the transports already translate - {@code AbstractServerHttpHandler} answers it
   * with a 409 and {@code ArcadeDbGrpcAdminService} with {@code ABORTED} - and because it is the same answer a
   * caller gets when the {@link BackupCoordinator} slot refuses them: "well formed, and it will work once the other
   * operation finishes". Naming the outer class here reads as this class reaching up into the one that wraps it, and
   * it is: hoisting the type out of {@code ServerControlPlane} would be the tidier arrangement, but it is public API
   * that {@code BackupInProgressException} extends and that handlers and tests across three modules already catch by
   * that name, so moving it belongs in its own change rather than riding along with a bug fix.
   */
  private void checkDatabaseNameIsNotBeingRestored(final String databaseName) {
    if (restoringDatabaseNames.contains(databaseName))
      throw new ServerControlPlane.OperationInProgressException(
          "Cannot create database '" + databaseName + "': a restore of it is already in progress");
    // The other way a name is taken away from whoever would bring a database in under it (issue #10388): its files are being
    // deleted, and a database created now would be built in the directory being emptied
    if (beingDropped.contains(databaseName))
      throw new ServerControlPlane.OperationInProgressException(
          "Cannot create database '" + databaseName + "': it is being dropped");
  }

  /**
   * Refuses {@code databaseName} for every reason {@link #createDatabase} would, without creating anything (issue #11848).
   * The cluster-wide create of the HA layer asks this before it submits the entry whose apply creates the database on every
   * node, this one included: a name that is taken is refused here, as a local create refuses it, instead of becoming an
   * entry every node skips as "already present" while the caller is told the database was created.
   */
  public void checkDatabaseCanBeCreated(final String databaseName) {
    checkDatabaseNameIsValid(databaseName);
    synchronized (databasesLock) {
      checkDatabaseCanBeCreated(databaseName, databasePathOf(databaseName));
    }
  }

  private String databasePathOf(final String databaseName) {
    return configuration.getValueAsString(GlobalConfiguration.SERVER_DATABASE_DIRECTORY) + File.separator + databaseName;
  }

  /** The refusals of a create, under {@link #databasesLock} so they are atomic with the create that follows them. */
  private void checkDatabaseCanBeCreated(final String databaseName, final String databasePath) {
    checkDatabasesNotClosedByStop(databaseName);
    checkDatabaseNameIsNotBeingRestored(databaseName);

    if (databases.containsKey(databaseName))
      throw new DatabaseAlreadyExistsException("Database '" + databaseName + "' already exists");

    // A directory mid-snapshot-install can look "absent" to factory.exists() precisely because the swap took
    // its schema away, and creating a fresh database on top of it would destroy the one state snapshot
    // recovery reads to decide between completing the swap and rolling it back (issue #7129).
    final File databaseDirectory = new File(databasePath);
    if (isAwaitingSnapshotRecovery(databaseDirectory))
      throw new DatabaseNotAvailableException("Cannot create database '" + databaseName + "': an interrupted "
          + "HA snapshot install left '" + SNAPSHOT_PENDING_FILE + "' in its directory. Snapshot recovery must "
          + "reconcile it first", Reason.RECOVERING);

    if (new DatabaseFactory(databasePath).exists())
      throw new DatabaseAlreadyExistsException("Database '" + databaseName + "' already exists");

    // A file of that name in the database directory (not a directory, so not a database and not something to create one in): a
    // conflict the caller can see, not an "Error on creating new database instance -> Not a directory" answered as a 500
    if (databaseDirectory.exists() && !databaseDirectory.isDirectory())
      throw new DatabaseAlreadyExistsException(
          "Cannot create database '" + databaseName + "': the database directory holds a file of that name");
  }

  public ServerDatabase createDatabase(final String databaseName, final ComponentFile.MODE mode) {
    checkDatabaseNameIsValid(databaseName);

    final ServerDatabase serverDatabase;
    synchronized (databasesLock) {
      final String databasePath = databasePathOf(databaseName);
      checkDatabaseCanBeCreated(databaseName, databasePath);

      final DatabaseFactory factory = new DatabaseFactory(databasePath).setAutoTransaction(true).setReplicatedNode(isHARequested());

      factory.setSecurity(getDatabaseSecurityManager());

      DatabaseInternal embeddedDatabase;
      try {
        embeddedDatabase = (DatabaseInternal) factory.create();
      } catch (final DatabaseOperationException e) {
        refuseNameTooLongForTheFileSystem(databaseName, new File(databasePath));
        throw e;
      }

      if (mode == READ_ONLY) {
        embeddedDatabase.close();
        embeddedDatabase = (DatabaseInternal) factory.open(mode);
      }

      embeddedDatabase = wrapForHA(embeddedDatabase);

      serverDatabase = new ServerDatabase(this, embeddedDatabase);

      // FORCE LOADING INTO THE SERVER
      notifyOpening(databaseName, embeddedDatabase);
      databases.put(databaseName, serverDatabase);
      closedByCommand.remove(databaseName);
    }

    notifyRegistered(databaseName, serverDatabase);
    return serverDatabase;
  }

  /**
   * Called when the engine could not create a database: when the name is what the file system refused, that is the caller's
   * mistake (400) and not a server fault (issue #12801). Decided from the failure and not ahead of it, because the limit is the
   * file system's own: a name of 100 three-byte characters is refused by ext4 and accepted by APFS and NTFS.
   * <p>
   * The name is held responsible only when all of this holds: the database directory is not there, the name is past the bytes a
   * file name holds on the usual file systems, and the databases directory of the server (the parent of the new database's
   * directory) does take a new directory of a short name right now. The last one is asked of the file system itself, with a
   * directory created and deleted at once under a reserved name no listing shows: a databases directory that is read-only, not
   * writable by the server or out of space fails it, and that failure stays the server fault it is. The message names neither
   * the name nor the path, which the engine's own failure echoes whole.
   */
  private void refuseNameTooLongForTheFileSystem(final String databaseName, final File databaseDirectory) {
    if (databaseDirectory.exists())
      return;
    final int bytes = databaseName.getBytes(StandardCharsets.UTF_8).length;
    if (bytes <= MAX_DATABASE_NAME_BYTES)
      return;
    final File parent = databaseDirectory.getAbsoluteFile().getParentFile();
    if (parent == null || !parent.isDirectory())
      return;
    try {
      Files.delete(Files.createTempDirectory(parent.toPath(), RESERVED_DATABASE_PREFIX + "name-probe"));
    } catch (final IOException | RuntimeException e) {
      // The file system does not take a short name either: not the name's fault
      LogManager.instance().log(this, Level.FINE, "Database directory does not accept a new directory: %s", null, e.toString());
      return;
    }
    throw new IllegalArgumentException("Database name is too long to be a directory name on this file system: " + bytes + " bytes");
  }

  /** The names of the databases open on this server now. {@link #getAvailableDatabaseNames()} adds the ones not open. */
  public Set<String> getDatabaseNames() {
    return Collections.unmodifiableSet(databases.keySet());
  }

  /**
   * The names of every database of this server a client can use, open or not: the open ones, and those on disk that nothing
   * opened yet or that were closed for idleness (issue #11068) - every one of which {@link #getDatabaseForClient} and
   * {@link #getDatabaseForRequest} open on their first request. What a listing shows ({@code list databases}, Studio,
   * {@code SHOW DATABASES}): with {@link GlobalConfiguration#SERVER_DATABASE_LOADATSTARTUP} off, or once a database was closed
   * for idleness, a listing of the open ones only would answer as if those did not exist. A database an operator holds (closed
   * by {@code close database}, being restored or dropped) is left out, as it was before: it is not available until the operator
   * gives it back. A reserved name (see {@link #isReservedDatabaseName}) is left out too, even when an operator's step opened it:
   * {@link #getDatabaseForClient} refuses it, so a client that picks a database from this listing must not be offered it.
   * <p>
   * Lock-free and without a look at the disk on each call, like {@link #isDatabaseOfServer}: the part not open is answered from
   * the listing of the database directory kept in memory.
   * <p>
   * Sorted by name in natural {@link String} order (upper case before lower case), so a listing reads the same on every call and
   * every start instead of in the order of a hash table, which changes when another database is created or dropped (issue #15066).
   * The order is also what picks a default when a client names no database: the Gremlin {@code g} alias with no {@code graph}
   * database and the Bolt fallback with no {@code arcadedb.bolt.defaultDatabase} take the first name of this set.
   */
  public Set<String> getAvailableDatabaseNames() {
    final DatabaseDirectoryNames names = databaseDirectoryNames;
    final Set<String> onDisk = names != null ? names.names() : Set.of();
    final Set<String> result;
    if (onDisk.isEmpty())
      result = new TreeSet<>(getDatabaseNames());
    else {
      result = new TreeSet<>(databases.keySet());
      for (final String name : onDisk)
        if (!isDatabaseHeld(name))
          result.add(name);
    }
    result.removeIf(ArcadeDBServer::isReservedDatabaseName);
    return Collections.unmodifiableSet(result);
  }

  /**
   * Whether {@code databaseName} is one of {@link #getAvailableDatabaseNames()}: open, or on disk and not held by an operator, so
   * a client's first request opens it (issue #11068). The question of a path that opens the database for a client, without
   * building the set. NOT whether the database exists: one an operator holds exists, and a create refuses its name. The control
   * plane's existence checks ({@code GET /exists}, the create and drop guards, gRPC {@code ExistsDatabase}) ask
   * {@link #isDatabaseOfServer} (issue #11310).
   */
  public boolean isDatabaseAvailable(final String databaseName) {
    if (databaseName == null || databaseName.isEmpty() || isReservedDatabaseName(databaseName))
      return false;
    return existsDatabase(databaseName) || (!isDatabaseHeld(databaseName) && isDatabaseOfServer(databaseName));
  }

  /**
   * Whether this server holds {@code databaseName} in service: registered, or closed by the server itself because nobody used it
   * (issue #11068), which leaves it one request away from being open. What a node of a cluster answers to another that asks
   * whether it holds a database (issue #15621): "no" would tell a peer that the cluster lost it. Narrower than
   * {@link #isDatabaseAvailable}: a directory nothing has opened since the server started is not in service.
   * <p>
   * Lock-free. The mark of an idle close goes up before the database leaves the registry and comes down after it is back, and
   * the registry is asked again last, so a close or a reopen that runs meanwhile does not read as "not held".
   */
  public boolean isDatabaseOpenOrIdle(final String databaseName) {
    if (databaseName == null)
      return false;
    return existsDatabase(databaseName) || (idleCloser.isClosedByIdle(databaseName) && isDatabaseAvailable(databaseName))
        || existsDatabase(databaseName);
  }

  /** The names {@link #isDatabaseOpenOrIdle} answers for: {@link #getDatabaseNames()} and the databases closed for idleness. */
  public Set<String> getOpenOrIdleDatabaseNames() {
    // The idle ones first: one reopened in between is then found in the registry
    final Set<String> idle = idleCloser.closedByIdleNames();
    if (idle.isEmpty())
      return getDatabaseNames();
    final Set<String> names = new HashSet<>();
    for (final String name : idle)
      if (isDatabaseAvailable(name))
        names.add(name);
    names.addAll(databases.keySet());
    return Collections.unmodifiableSet(names);
  }

  /** The instance registered under {@code databaseName}, open or not, or {@code null}: never opens anything. */
  ServerDatabase getRegisteredDatabase(final String databaseName) {
    return databases.get(databaseName);
  }

  /** What closes the databases nobody uses (issue #11068), with its counters. */
  public DatabaseIdleCloser getDatabaseIdleCloser() {
    return idleCloser;
  }

  /**
   * Closes {@code expected}, the instance registered under {@code databaseName}, because nobody uses it (issue #11068), and
   * deregisters it. Unlike a {@code close database} it keeps no mark: the database is left as one not opened at startup is, and
   * the next request of any protocol opens it again. Closed FOR REOPEN, so a request that resolved this instance a moment before
   * is refused with the retryable {@code DatabaseIsReopeningException} and its retry finds the database reopened.
   * <p>
   * Takes the maintenance slot of a close first, as {@code close database} does, so a backup, an export or an import running
   * through the instance keeps it open; then decides and acts under {@link #databasesLock}, the lock every open of a closed or
   * absent database takes, so no request opens the directory again while this instance still holds it. {@code stillIdle} is
   * asked there, right before the close: a request that used the database since the caller sampled it keeps it open.
   * <p>
   * A replicated database is closed through the HA plugin (issue #15621), which runs the same close with the replication held off
   * that database, or refuses it.
   *
   * @return whether the database was closed
   */
  boolean closeIdleDatabase(final String databaseName, final ServerDatabase expected, final BooleanSupplier stillIdle) {
    if (!expected.isReplicated())
      return closeIdleInstance(databaseName, expected, stillIdle);
    final HAServerPlugin ha = haServer;
    return ha != null && ha.closeIdleDatabase(databaseName, expected,
        () -> closeIdleInstance(databaseName, expected, stillIdle));
  }

  private boolean closeIdleInstance(final String databaseName, final ServerDatabase expected, final BooleanSupplier stillIdle) {
    if (backupCoordinator.begin(databaseName, Operation.CLOSE) != null)
      return false;
    try {
      synchronized (databasesLock) {
        if (status != STATUS.ONLINE || databases.get(databaseName) != expected || !expected.isOpen() || isDatabaseHeld(
            databaseName) || !stillIdle.getAsBoolean())
          return false;

        // Listed again: the database is still on disk, and a listing taken while it was registered may not show it (#10567)
        invalidateDatabaseDirectoryNames();
        idleCloser.onClosing(databaseName);
        databases.remove(databaseName);
        try {
          expected.getEmbedded().closeForReopen();
        } catch (final RuntimeException e) {
          // Deregistered whatever the close did: the next request opens the files again, or is refused while they are held
          LogManager.instance().log(this, Level.SEVERE, "Error on closing idle database '%s'", e, databaseName);
          Metrics.counter(DatabaseIdleCloser.CLOSE_FAILED_METER).increment();
        }
      }
    } finally {
      backupCoordinator.end(databaseName, Operation.CLOSE);
    }
    notifyUnregistered(databaseName);
    return true;
  }

  /**
   * Returns {@code true} if the given name belongs to a reserved internal database (e.g. the Raft
   * control directory {@code .raft}) that must not be exposed as a user database. The ext4
   * {@code lost+found} directory is reserved too: it sits at the root of every freshly formatted
   * volume, so it appears in the database directory whenever a volume is mounted there directly
   * (issue #8805).
   */
  public static boolean isReservedDatabaseName(final String databaseName) {
    return databaseName != null && (databaseName.startsWith(RESERVED_DATABASE_PREFIX) || databaseName.equals(
        FILESYSTEM_RECOVERY_DIRECTORY));
  }

  /**
   * Returns {@code true} when {@code directory} holds an ArcadeDB database, meaning it carries a schema file (or its
   * previous copy). Anything else under the database directory is not a database whatever its name, and must not be
   * opened: opening it would create one inside it (issue #8805).
   */
  public static boolean holdsDatabase(final File directory) {
    return new DatabaseFactory(directory.getPath()).exists();
  }

  /**
   * Returns {@code true} when {@code databaseDirectory} carries the {@link #SNAPSHOT_PENDING_FILE} marker, i.e.
   * an HA snapshot install started writing into it and has not finished. Every path that would open or create a
   * database goes through this check: the boot scan, the default-database pass, {@link #getDatabase} and
   * {@link #createDatabase} (issue #7129).
   */
  private static boolean isAwaitingSnapshotRecovery(final File databaseDirectory) {
    return new File(databaseDirectory, SNAPSHOT_PENDING_FILE).exists();
  }

  /**
   * Returns {@code true} when {@code databaseDirectory} carries the {@link #UNVERIFIED_CLOSED_COPY_FILE} marker AND this
   * node must not reopen it: high availability is requested and this node is not (or not yet known to be) the leader
   * (issue #8589). Before the HA plugin registers itself - the boot scan runs first - the role is unknown, which is
   * read as "not the leader": a follower is the case the marker exists for. A server without HA ignores the marker.
   */
  boolean refusesUnverifiedClosedCopy(final File databaseDirectory) {
    if (!new File(databaseDirectory, UNVERIFIED_CLOSED_COPY_FILE).exists())
      return false;
    final HAServerPlugin ha = haServer;
    if (ha != null)
      return !ha.isLeader();
    return isHARequested();
  }

  /**
   * Whether {@code databaseDirectory} carries the {@link #UNVERIFIED_CLOSED_COPY_FILE} marker on the leader, where
   * reopening it makes this copy the cluster's (issue #8605): only once the peers have verified it, through
   * {@link HAServerPlugin#refuseToReopenUnverifiedClosedCopy}.
   */
  boolean leaderHoldsUnverifiedClosedCopy(final File databaseDirectory) {
    final HAServerPlugin ha = haServer;
    return ha != null && ha.isLeader() && new File(databaseDirectory, UNVERIFIED_CLOSED_COPY_FILE).exists();
  }

  /**
   * On the leader, asks the HA plugin whether a peer holds a newer copy of {@code databaseName} than the one this node
   * holds closed and marked unverified, before anything reopens it (issue #8605).
   *
   * @return {@code true} when this node is the leader, the copy is marked and the peers verified it; {@code false} when
   * there was nothing to verify
   * @throws DatabaseNotAvailableException when the plugin refuses: the copy stays closed and keeps its mark
   */
  private boolean verifyUnverifiedClosedCopyWithPeers(final String databaseName) {
    final HAServerPlugin ha = haServer;
    if (ha == null || !ha.isLeader())
      return false;
    // Already open (the slow path is also taken while STARTING): nothing is reopened, so there is nothing to ask about.
    final ServerDatabase registered = databases.get(databaseName);
    if (registered != null && registered.isOpen())
      return false;
    checkDatabaseNameIsValid(databaseName);
    final File databaseDirectory = new File(
        configuration.getValueAsString(GlobalConfiguration.SERVER_DATABASE_DIRECTORY) + File.separator + databaseName);
    if (!new File(databaseDirectory, UNVERIFIED_CLOSED_COPY_FILE).exists())
      return false;
    final String refusal = ha.refuseToReopenUnverifiedClosedCopy(databaseName);
    if (refusal != null) {
      // The reason names peers and carries the text of a failed peer call, so it goes to the log and to the cluster
      // alert, which filter who sees it, and not to whichever client named the database.
      LogManager.instance().log(this, Level.FINE, "Database '%s' not reopened on the leader: %s", null, databaseName,
          refusal);
      throw new DatabaseNotAvailableException("Database '" + databaseName + "' is not available: this node is the "
          + "leader and holds a closed copy the last HA resync could not verify, and the other servers did not confirm "
          + "that none of them holds a newer one, so it is not reopened as the cluster's copy. The reason is in the "
          + "server log and in the cluster alerts. Transfer the leadership to the server holding the newer copy, or, "
          + "only if this copy is known to be the right one, accept it as it is with POST "
          + "/api/v1/cluster/accept-copy/" + databaseName + " on this node", Reason.RECOVERING);
    }
    return true;
  }

  /**
   * Deletes the {@link #UNVERIFIED_CLOSED_COPY_FILE} marker of a copy this node reopens as the leader (issue #8589), and
   * does nothing on any other node: the leader's copy is the cluster's, so the mark no longer describes anything. Best
   * effort: a marker left behind only refuses a later reopen of the same copy on this node as a follower, which is the
   * conservative side.
   */
  private void clearUnverifiedClosedCopyMarker(final File databaseDirectory, final String databaseName) {
    final HAServerPlugin ha = haServer;
    if (ha == null || !ha.isLeader())
      return;
    final File marker = new File(databaseDirectory, UNVERIFIED_CLOSED_COPY_FILE);
    if (marker.exists() && !marker.delete())
      LogManager.instance().log(this, Level.WARNING,
          "Could not delete the '%s' marker of database '%s' after reopening it on the leader", null,
          UNVERIFIED_CLOSED_COPY_FILE, databaseName);
  }

  /** Whether {@link #checkDatabaseNameIsValid} accepts the name. */
  private boolean isValidDatabaseName(final String databaseName) {
    try {
      checkDatabaseNameIsValid(databaseName);
      return true;
    } catch (final IllegalArgumentException e) {
      return false;
    }
  }

  /**
   * Validates a caller-supplied database name before it is used to build an on-disk path, preventing path
   * traversal outside the configured {@link GlobalConfiguration#SERVER_DATABASE_DIRECTORY} (GHSA-qwgr-2c45-63xx).
   * A database name maps directly to a directory name under the database directory, so it must never contain
   * filesystem path separators, parent-directory references or null bytes, and the resolved path must remain
   * inside the configured base directory.
   * <p>
   * Also refuses a {@code *}, which the engine refuses for every database it creates or opens, so that a caller's mistake is a
   * 400 and not a 500 from a later stage (issue #12801). The length of the name is NOT checked here: this is also the gate of
   * every open, backup and drop, the limit is the file system's own (255 bytes on some, 255 characters on others, less on a
   * few), and a database that exists has a name its file system accepted. {@link #createDatabase} answers for a name too long.
   *
   * @throws IllegalArgumentException if the name is empty, would escape the database directory or holds a refused character
   */
  public void checkDatabaseNameIsValid(final String databaseName) {
    checkDatabaseNameIsWellFormed(databaseName);

    // Defence in depth: resolve the final path and verify it does not escape the configured base directory.
    final Path base = Paths.get(configuration.getValueAsString(GlobalConfiguration.SERVER_DATABASE_DIRECTORY))
        .toAbsolutePath().normalize();
    final Path resolved = base.resolve(databaseName).normalize();
    if (!resolved.startsWith(base))
      throw new IllegalArgumentException("Database name '" + databaseName + "' resolves outside the database directory");
  }

  /**
   * The part of {@link #checkDatabaseNameIsValid} that reads the name alone and needs no server: the name is not empty and holds
   * no path separator, parent-directory reference, null byte or {@code *}. It is the one statement of which names the server
   * accepts, so that an endpoint with no server instance at hand (a static route resolver, a relay to a peer) refuses exactly
   * the names the server refuses, and none it serves (issue #15643). A caller that holds a server asks
   * {@link #checkDatabaseNameIsValid}, which adds the check of the resolved path.
   *
   * @throws IllegalArgumentException if the name is empty or holds a refused character
   */
  public static void checkDatabaseNameIsWellFormed(final String databaseName) {
    if (databaseName == null || databaseName.trim().isEmpty())
      throw new IllegalArgumentException("Database name is empty");

    if (databaseName.indexOf('/') > -1 || databaseName.indexOf('\\') > -1 || databaseName.indexOf('\0') > -1
        || databaseName.indexOf('*') > -1 || databaseName.equals(".") || databaseName.equals("..") || databaseName.contains(".."))
      throw new IllegalArgumentException("Database name '" + databaseName + "' contains invalid characters");
  }

  /** Whether {@link #checkDatabaseNameIsWellFormed} accepts the name. */
  public static boolean isDatabaseNameWellFormed(final String databaseName) {
    try {
      checkDatabaseNameIsWellFormed(databaseName);
      return true;
    } catch (final IllegalArgumentException e) {
      return false;
    }
  }

  /**
   * Validates a name about to be given to a NEW database: {@link #checkDatabaseNameIsValid} and two more refusals (issues #14612
   * and #14596).
   * <p>
   * A {@code ?} is refused here and not in the shared check. The path of a request ends at its first {@code ?}, so a request that
   * writes the name as it is does not find the database, or, worse, runs on the database named by what precedes the {@code ?}.
   * Only a request that encodes it ({@code %3F}) names such a database, and only since the router reads the encoded character as
   * part of the name (issue #15562): until then no request could, whatever its encoding. The shared check is also the gate of every
   * open, backup and drop, which a database that was created with such a name before this refusal still needs, so only the commands
   * that create a database ask this one.
   * <p>
   * A {@linkplain #isReservedDatabaseName reserved} name is refused here for the same reason. The server does not register, list
   * or open a database whose name starts with {@value #RESERVED_DATABASE_PREFIX} or is {@value #FILESYSTEM_RECOVERY_DIRECTORY},
   * so creating one answered success and left files that no request could reach: missing from {@code list databases}, not found
   * by every query, and already existing for the next create of the name. The shared check cannot refuse it, because the server
   * gives such names to its own directories (the temporary directory of a restore) and validates them through it, and because a
   * database that was created with such a name before this refusal is still dropped through it.
   *
   * @throws IllegalArgumentException if the name is refused by {@link #checkDatabaseNameIsValid}, holds a {@code ?} or is reserved
   */
  public void checkNewDatabaseNameIsValid(final String databaseName) {
    checkDatabaseNameIsValid(databaseName);

    if (databaseName.indexOf('?') > -1)
      throw new IllegalArgumentException("Database name '" + databaseName
          + "' contains a '?', which no HTTP request can address: the path of a request ends at it");

    if (isReservedDatabaseName(databaseName))
      throw new IllegalArgumentException("Database name '" + databaseName + "' is reserved: the server does not serve a database "
          + "whose name starts with '" + RESERVED_DATABASE_PREFIX + "' or is '" + FILESYSTEM_RECOVERY_DIRECTORY + "'");
  }

  /**
   * Registers a database the caller opened itself, and returns the handle the server serves it through.
   * <p>
   * The instance goes through the same step as every database the server opens or creates (issue #8281): on a node
   * with high availability active a {@link LocalDatabase} is wrapped for replication, and while the HA plugin is
   * still expected it refuses writes until {@link #rewrapDatabases()} wraps it. Write through the returned
   * {@link ServerDatabase}: on an HA node a write made through the caller's own {@link LocalDatabase} reference commits
   * on this node only. Like {@link #createDatabase}, this does not create the database on the other nodes.
   */
  public ServerDatabase registerDatabase(final String databaseName, final DatabaseInternal database) {
    // Serialise with getDatabase/createDatabase/rewrapDatabases on databasesLock so a concurrent open-from-disk
    // cannot interleave with this registration and end up with two DatabaseInternal instances over the same directory.
    final ServerDatabase serverDatabase;
    synchronized (databasesLock) {
      // Checked before wrapping, so a refused registration leaves the caller's instance as it was given: wrapForHA()
      // can put a write refusal on it.
      if (databases.containsKey(databaseName))
        throw new IllegalArgumentException("Database '" + databaseName + "' already registered");
      serverDatabase = new ServerDatabase(this, wrapForHA(database));
      if (restoringDatabaseNames.contains(databaseName))
        refuseWritesWhileRestoring(serverDatabase);
      notifyOpening(databaseName, database);
      databases.put(databaseName, serverDatabase);
      closedByCommand.remove(databaseName);
    }

    notifyRegistered(databaseName, serverDatabase);
    return serverDatabase;
  }

  /**
   * Records that a {@code close database} command closed {@code databaseName}, so {@link #getDatabaseForRequest} does not
   * reopen it (issue #10234). Cleared when anything opens, registers (a restore, an import, a snapshot install) or removes it
   * (a drop), {@code open database} included. Held in memory only: after a restart the database is opened at start, or on
   * its first request when {@link GlobalConfiguration#SERVER_DATABASE_LOADATSTARTUP} is off.
   */
  public void markClosedByCommand(final String databaseName) {
    closedByCommand.add(databaseName);
  }

  /**
   * Ends the mark of a failed {@code close database}: the database was marked before it was closed, and stays open
   * (issue #10234).
   */
  public void unmarkClosedByCommand(final String databaseName) {
    closedByCommand.remove(databaseName);
  }

  public void removeDatabase(final String databaseName) {
    removeDatabase(databaseName, null);
  }

  /**
   * Deregisters {@code closed}, the instance a {@code close database} command has closed, and keeps its mark: the registry and
   * the mark change together under {@link #databasesLock}, so no request can reopen it between the two (issue #10234).
   * <p>
   * Only that instance (issue #15060). The command closes it outside the lock, so an operator's step that resolved the name once
   * the close had released the files opened them again and registered a new instance before this runs. That one is open and
   * serves the name, as it would had the step come after the command, and it is left registered and unmarked: deregistering it
   * left it open and holding the files with nothing serving it, and the name refused to every client as closed. Another handle
   * that is not open is deregistered like {@code closed}: {@link #rewrapDatabases()} replaces the handle of the same instance.
   */
  public void removeClosedDatabase(final String databaseName, final ServerDatabase closed) {
    removeDatabase(databaseName, closed);
  }

  /**
   * {@link #removeDatabase(String)} for a database that was DROPPED: its files are gone, so the meters tagged with its name go
   * too (issue #15083). They were never removed, and a server that creates and drops databases listed every one it ever had in
   * each scrape. Not part of {@link #removeDatabase(String)}, which also deregisters a database that is still there: one the
   * snapshot installer reopens under the same name a moment later, one a test or an operator takes out of the registry. Removing
   * the series there would reset the histograms of a live database. The callers are the drops: {@link #dropLocalDatabase},
   * {@link #dropUnreadableDatabase}, and a snapshot acquired for a new database that does not open. The apply of a replicated
   * drop deregisters under {@link #getDatabasesLock()} and calls {@link DroppedDatabaseMetrics#remove} itself once it has left
   * the lock, which the removal of the meters must not lengthen.
   */
  public void removeDroppedDatabase(final String databaseName) {
    removeDatabase(databaseName);
    DroppedDatabaseMetrics.remove(databaseName);
  }

  /**
   * Drops the files of {@code databaseName} through its embedded instance, the drop of a database that is not replicated, and
   * deregisters it (issue #10388).
   * <p>
   * {@code LocalDatabase.drop()} closes the instance and only then runs the recursive delete, which holds no lock a request
   * shares and takes as long as the database is large. Until it reaches {@code schema.json} the directory still holds a
   * database, so a request that resolved the name in that window opened the directory being deleted: a torn-database error that
   * reads as corruption, a live instance whose files were removed under it, or an open instance that
   * {@link #removeDatabase(String)} then deregistered behind its back, which kept its path and refused the name when it was
   * created again. The name is therefore held from before the drop starts until the files are gone: {@link #getDatabase} refuses
   * to open it for any caller, under {@link #databasesLock}, and so does {@link #createDatabase}. The hold is released when the
   * drop ends, however it ends, so a failed drop does not leave the name refused. It does not undo what {@code drop()} had done
   * by then: the instance is closed, and stays registered closed with whatever files the delete left, so the next request opens
   * it again from them.
   * <p>
   * A replicated database is dropped through the cluster instead, which closes, deregisters and renames its directory aside under
   * {@link #databasesLock} as one step.
   * <p>
   * The caller holds {@code embedded} open and registered under {@code databaseName}: the control plane resolves it through
   * {@link #getDatabaseForOperator(String)} after taking the maintenance slot of the drop, and the startup restore does the same.
   * That is what makes the hold safe to take without {@link #databasesLock}, see below.
   *
   * @throws ServerControlPlane.OperationInProgressException when the name is already being dropped, which the maintenance slot
   *                                                         does not allow either: a second drop is refused, never allowed to end
   *                                                         the hold of the first
   */
  public void dropLocalDatabase(final DatabaseInternal embedded, final String databaseName) {
    // Taken without databasesLock, and that is enough: a load only runs for a name whose registry entry is absent or closed,
    // and the caller holds this database open, so no load of it can be in flight when the hold is taken. getDatabase reads the
    // hold under the lock, after seeing the entry closed by the drop, so every load that starts later meets it
    if (!beingDropped.add(databaseName))
      throw new ServerControlPlane.OperationInProgressException(
          "Cannot drop database '" + databaseName + "': it is already being dropped");

    try {
      embedded.drop();
      removeDroppedDatabase(databaseName);
    } catch (final RuntimeException e) {
      // The instance is closed and its files may be partly deleted: say so where an operator looks, the next request reopens it
      LogManager.instance().log(this, Level.SEVERE,
          "Drop of database '%s' failed: its instance is closed and its files may be partly deleted", e, databaseName);
      throw e;
    } finally {
      // the files are gone, or what a failed delete left is still there: listed again either way (issue #10567)
      invalidateDatabaseDirectoryNames();
      beingDropped.remove(databaseName);
    }
  }

  /**
   * @param closedInstance the instance a {@code close database} command closed, whose mark is kept and which is deregistered
   *                       unless another one that is open has taken its place, or {@code null} for a drop or a deregistration,
   *                       which ends the mark and removes whatever is registered
   */
  private void removeDatabase(final String databaseName, final ServerDatabase closedInstance) {
    final boolean keepClosedByCommandMark = closedInstance != null;
    final ServerDatabase removed;
    synchronized (databasesLock) {
      if (keepClosedByCommandMark) {
        final ServerDatabase registered = databases.get(databaseName);
        // Reopened since the close (#15060): the open cleared the mark when it registered its instance, and both stay
        if (registered != null && registered != closedInstance && registered.isOpen())
          return;
      }

      // The mark goes up BEFORE the entry leaves the registry: isDatabaseHeld() is read without this lock, after existsDatabase(), and a
      // reader that finds the entry gone then finds the mark. In the other order there was an instant where a database a close command
      // is closing was neither registered nor held (issue #10553)
      if (keepClosedByCommandMark)
        closedByCommand.add(databaseName);
      // Before the entry leaves too, for isDatabaseOfServer: a deregistered database may still be on disk, which a listing taken
      // while it was registered may not show (issue #10567)
      invalidateDatabaseDirectoryNames();
      removed = databases.remove(databaseName);
      // A DROP OR A DEREGISTRATION ENDS THE CLOSE A COMMAND ASKED FOR; ONLY THE CLOSE COMMAND ITSELF KEEPS THE MARK
      if (!keepClosedByCommandMark)
        closedByCommand.remove(databaseName);
    }

    if (removed != null)
      notifyUnregistered(databaseName);
  }

  /**
   * Hands every discovered plugin, configured yet or not, a database that is about to enter the registry (issue #12592): nobody can
   * reach it through this server before the plugins return. Runs under {@link #databasesLock}.
   */
  private void notifyOpening(final String databaseName, final DatabaseInternal database) {
    if (pluginManager == null)
      return;

    for (final ServerPlugin plugin : pluginManager.getPlugins())
      try {
        plugin.onDatabaseOpening(database);
      } catch (final Exception e) {
        LogManager.instance().log(this, Level.SEVERE, "Error on notifying plugin '%s' that database '%s' is opening", e, plugin.getName(),
            databaseName);
      }
  }

  /**
   * {@link #notifyOpening} for the databases an embedder registered or created before the start of the server, when no plugin was
   * discovered yet. No listener is up at this point, so no request can have reached them.
   */
  private void notifyAlreadyRegistered() {
    synchronized (databasesLock) {
      for (final Map.Entry<String, ServerDatabase> entry : databases.entrySet())
        if (entry.getValue().isOpen())
          notifyOpening(entry.getKey(), entry.getValue().getWrappedDatabaseInstance());
    }
  }

  /**
   * Tells the plugins, then the {@code /ws} change stream, that {@code database} was registered under {@code databaseName}: the
   * stream of the name follows the instance registered under it (issue #10801). Same thread and same constraints as
   * {@link #notifyPlugins}.
   */
  private void notifyRegistered(final String databaseName, final ServerDatabase database) {
    notifyPlugins(databaseName, true);
    final HttpServer http = httpServer;
    if (http != null)
      try {
        http.getWebSocketEventBus().onDatabaseRegistered(databaseName, database);
      } catch (final Exception e) {
        LogManager.instance().log(this, Level.SEVERE, "Error on moving the change stream of database '%s' to its new instance", e,
            databaseName);
      }
  }

  /** The counterpart of {@link #notifyRegistered} for a database that left the registry. */
  private void notifyUnregistered(final String databaseName) {
    notifyPlugins(databaseName, false);
    final HttpServer http = httpServer;
    if (http != null)
      try {
        http.getWebSocketEventBus().onDatabaseUnregistered(databaseName);
      } catch (final Exception e) {
        LogManager.instance().log(this, Level.SEVERE, "Error on stopping the change stream of database '%s'", e, databaseName);
      }
  }

  /**
   * Notifies every installed plugin that a database entered or left the server registry, so per-database plugin state
   * (a backup schedule, for instance) stays in step with the registry instead of outliving its database (issue #6752).
   * <p>
   * Called after the registry mutation, on the thread that performed it. That thread may still hold
   * {@link #databasesLock} - the HA snapshot installer holds it across its swap-&gt;reopen sequence -
   * so an implementation has to be short and non-blocking.
   * <p>
   * Dispatching here rather than inside the lock keeps plugin code off the monitor that every database open
   * contends on, at the cost of ordering: two threads mutating the same name concurrently can deliver their
   * callbacks in either order. Plugins are therefore told to reconcile against the registry as it is now instead of
   * replaying the event, which is what {@code AutoBackupSchedulerPlugin} does. A plugin that throws is logged and
   * skipped: the mutation has already happened and cannot be undone by a failing listener.
   * <p>
   * Only the plugins that have been configured are notified. Discovery installs every plugin instance up front, but
   * {@link #loadDatabases(boolean)} runs before {@code startPlugins(AFTER_DATABASES_OPEN)}, so a plugin of that
   * priority was being handed a registration per pre-existing database before it had even been given this server
   * (issue #6852).
   */
  private void notifyPlugins(final String databaseName, final boolean registered) {
    if (pluginManager == null)
      return;

    for (final ServerPlugin plugin : pluginManager.getInitializedPlugins()) {
      try {
        if (registered)
          plugin.onDatabaseRegistered(databaseName);
        else
          plugin.onDatabaseUnregistered(databaseName);
      } catch (final Exception e) {
        LogManager.instance().log(this, Level.SEVERE,
            "Error on notifying plugin '%s' that database '%s' was %s", e, plugin.getName(), databaseName,
            registered ? "registered" : "unregistered");
      }
    }
  }

  public String getServerName() {
    return serverName;
  }

  public String getHostAddress() {
    return hostAddress;
  }

  /**
   * The one security-convergence window of this server, shared by every {@link ServerControlPlane} built on it (issue
   * #8555).
   */
  SecurityConvergenceGate getSecurityConvergenceGate() {
    return securityConvergenceGate;
  }

  public HAServerPlugin getHA() {
    return haServer;
  }

  public void setHA(final HAServerPlugin ha) {
    this.haServer = ha;
  }

  /**
   * Whether this server is configured for high availability and its databases have not been wrapped by the HA plugin yet: they are
   * plain, unreplicated instances that refuse writes but serve reads from whatever the crash recovery left on disk, before the
   * Raft log has been replayed over it.
   */
  public boolean isAwaitingHAWrapper() {
    // Read in this order: setDatabaseWrapper() sets rewrapPending before it clears awaitingHAWrapper, so a cleared flag read first
    // guarantees the pending one is seen. The window between the two used to let a read through, answered unchecked
    return awaitingHAWrapper || rewrapPending;
  }

  /**
   * Sets a custom database wrapper function used by HA plugins (e.g., Raft) to wrap
   * LocalDatabase instances with a replicated database implementation.
   */
  public void setDatabaseWrapper(final Function<LocalDatabase, DatabaseInternal> wrapper) {
    this.databaseWrapper = wrapper;
    if (wrapper != null) {
      // Until rewrapDatabases() has wrapped the databases opened before the wrapper existed they are still plain instances: a read
      // that asks for LINEARIZABLE must keep being refused for that window too
      rewrapPending = true;
      // From here on every database opened is wrapped at open time; the ones opened before are wrapped - and their
      // write refusal lifted - by rewrapDatabases().
      awaitingHAWrapper = false;
    } else
      rewrapPending = false;
  }

  /**
   * Whether this server's configuration asks for high availability: explicitly through {@code ha.enabled}, or
   * implicitly through a non-blank {@code ha.serverList}. The same condition the HA plugin activates on.
   */
  public boolean isHARequested() {
    return configuration.getValueAsBoolean(GlobalConfiguration.HA_ENABLED) || configuration.isHAImplicitlyEnabled();
  }

  /**
   * What every database this server opens or creates is registered as (issue #8270).
   * <p>
   * With an HA wrapper installed, the replicated wrapper - regardless of HOW high availability was requested: the
   * wrapper exists only because the HA plugin activated, and gating it on {@code ha.enabled} alone left a database
   * opened on an implicitly-enabled cluster (a {@code ha.serverList} and no {@code ha.enabled}) unwrapped, so its
   * writes and its creation never reached the other nodes. Without one, while the HA plugin is still expected, the
   * plain database refusing writes until {@link #rewrapDatabases()} wraps it.
   */
  private DatabaseInternal wrapForHA(final DatabaseInternal database) {
    // Read in the reverse of the order setDatabaseWrapper() writes them (wrapper first, then the flag cleared): a
    // cleared flag read here therefore guarantees the wrapper read next is visible, so a database can never slip
    // through as neither wrapped nor refusing writes. This relies on both fields being volatile: volatile accesses are
    // totally ordered consistently with each thread's program order (JLS 17.4.4), so seeing the second write implies
    // seeing the first. Making either one a plain field breaks it.
    final boolean awaiting = awaitingHAWrapper;
    final Function<LocalDatabase, DatabaseInternal> wrapper = databaseWrapper;
    if (wrapper != null && database instanceof LocalDatabase local)
      return wrapper.apply(local);

    if (awaiting && database instanceof LocalDatabase local)
      local.refuseWrites(HA_NOT_ACTIVE_WRITE_REFUSAL);
    return database;
  }

  /** Startup concluded that no HA plugin will wrap the databases: lift the write refusal {@link #wrapForHA} put on them. */
  private void stopAwaitingHAWrapper() {
    synchronized (databasesLock) {
      if (!awaitingHAWrapper)
        return;
      awaitingHAWrapper = false;
      for (final ServerDatabase serverDb : databases.values())
        if (serverDb.getWrappedDatabaseInstance() instanceof LocalDatabase local)
          local.acceptWrites(HA_NOT_ACTIVE_WRITE_REFUSAL);
    }
  }

  /**
   * Re-wraps all already-loaded databases using the current databaseWrapper.
   * Called by HA plugins (e.g., Raft) that start after databases are already loaded,
   * to replace the plain LocalDatabase with a replicated database implementation.
   */
  public void rewrapDatabases() {
    if (databaseWrapper == null)
      return;

    synchronized (databasesLock) {
      for (final var entry : databases.entrySet()) {
        final ServerDatabase serverDb = entry.getValue();
        final DatabaseInternal wrapped = serverDb.getWrappedDatabaseInstance();

        // Get the underlying LocalDatabase, whether it's plain or already wrapped by an HA layer.
        // On server restart the old wrapper may hold a stale/null raftHAServer reference, so we
        // must always unwrap to the LocalDatabase and re-wrap with the current wrapper.
        final LocalDatabase localDb;
        if (wrapped instanceof LocalDatabase ld)
          localDb = ld;
        else if (wrapped.getEmbedded() instanceof LocalDatabase ld)
          localDb = ld;
        else
          localDb = null;

        if (localDb == null)
          continue;

        final DatabaseInternal newWrapped = databaseWrapper.apply(localDb);
        final ServerDatabase newServerDb = new ServerDatabase(this, newWrapped);
        databases.put(entry.getKey(), newServerDb);
        // Writes now go through the replicated wrapper, so the refusal wrapForHA() put on the plain database while
        // it waited for this is lifted (issue #8270). Only that one: a restore in progress keeps its own (issue #10689).
        localDb.acceptWrites(HA_NOT_ACTIVE_WRITE_REFUSAL);
        LogManager.instance().log(this, Level.INFO, "Re-wrapped database '%s' with HA wrapper", entry.getKey());
      }
    }
    // Only once every database is wrapped: a rewrap that fails part way leaves plain instances behind, and a read that needs the Raft
    // log to be answered correctly must go on being refused for them rather than be served from a copy it was never replayed over
    rewrapPending = false;
  }

  public ServerSecurity getSecurity() {
    return security;
  }

  /**
   * The security manager the databases of this server are opened with: a view of {@link #getSecurity()} restricted to
   * the {@link SecurityManager} interface, because a database hands it to host code through
   * {@code database.getSecurity()} (issue #8405). Null before the security plugin exists.
   */
  public SecurityManager getDatabaseSecurityManager() {
    final ServerSecurity current = security;
    return current != null ? current.getDatabaseSecurityManager() : null;
  }

  public AiConfiguration getAiConfiguration() {
    return aiConfiguration;
  }

  public SupportService getSupportService() {
    return supportService;
  }

  public ServerQueryProfiler getQueryProfiler() {
    return queryProfiler;
  }

  /**
   * Admits one backup at a time per database, across every backup entry point this server has, and names the archives
   * they write (issue #6753).
   */
  public BackupCoordinator getBackupCoordinator() {
    return backupCoordinator;
  }

  public void registerTestEventListener(final ReplicationCallback callback) {
    testEventListeners.add(callback);
  }

  public void lifecycleEvent(final ReplicationCallback.TYPE type, final Object object) throws Exception {
    if (replicationLifecycleEventsEnabled)
      for (final ReplicationCallback c : testEventListeners)
        c.onEvent(type, object, this);
  }

  /**
   * The instance id reported to support (see {@link InstanceIdResolver}), or null until the server has started.
   */
  public String getInstanceId() {
    return instanceId;
  }

  public String getRootPath() {
    return serverRootPath;
  }

  /**
   * The directory holding the server configuration files: {@code arcadedb.server.configDirectory}, which defaults
   * to {@code <root path>/config} (issue #7415). Resolved once when the server is constructed.
   */
  public String getConfigPath() {
    return serverConfigPath;
  }

  /**
   * Resolves {@code arcadedb.server.configDirectory} against the given configuration, falling back to
   * {@code <rootPath>/config} when it is unset or blank.
   */
  static String resolveConfigPath(final ContextConfiguration configuration, final String rootPath) {
    final String configured = configuration.getValueAsString(GlobalConfiguration.SERVER_CONFIG_DIRECTORY);
    if (configured == null || configured.isBlank())
      return rootPath + File.separator + "config";
    return configured;
  }

  public HttpServer getHttpServer() {
    return httpServer;
  }

  private RunningQueryRegistry newRunningQueryRegistry() {
    final RunningQueryRegistry registry = new RunningQueryRegistry();
    // The one rule every surface listing or terminating statements applies - HTTP, Cypher SHOW/TERMINATE TRANSACTIONS,
    // a Postgres pg_cancel_backend: the server administrator sees everything, other users their own (issue #9689)
    registry.setAdministrator(ServerSecurityUser::isServerAdministrator);
    registry.setRemovedUsers(user -> {
      final ServerSecurity current = security;
      return current != null && current.isRemovedUser(user);
    });
    return registry;
  }

  /** The background warm-up of the query stack (issue #10218), null when disabled. */
  public QueryWarmUp getQueryWarmUp() {
    return queryWarmUp;
  }

  /** The statements this server is running (issue #9680). */
  public RunningQueryRegistry getRunningQueries() {
    return runningQueries;
  }

  @Override
  public String toString() {
    return getServerName();
  }

  public ServerDatabase getDatabase(final String databaseName, final boolean createIfNotExists,
      final boolean allowLoad) {
    return getDatabase(databaseName, createIfNotExists, allowLoad, false);
  }

  /**
   * Opens and registers a database whose {@link #SNAPSHOT_PENDING_FILE} marker is still on disk, for the only
   * caller entitled to look past it: the HA snapshot installer reopening the copy it has just swapped in, or the
   * previous copy it has just restored, while holding {@link #getDatabasesLock()} (issue #7129).
   * <p>
   * The exemption is granted to that <i>call</i>, not to a phase of the server lifecycle: the installer writes the
   * marker before the download starts and clears it only after this reopen has proved the new files load, so a
   * gate keyed on {@code STATUS.STARTING} would both refuse the installer's own reopen during a startup-time
   * bootstrap install - which {@code swapAndReopen} reads as "the snapshot will not open" and answers by rolling a
   * perfectly good snapshot back - and stop protecting anything the moment the server turns {@code ONLINE}, which
   * is precisely when a directory whose recovery deliberately retained its marker (issue #7139) would be opened
   * and served torn by the first request that names it.
   */
  public ServerDatabase reopenDatabaseUnderSnapshotRecovery(final String databaseName) {
    return getDatabase(databaseName, false, true, true);
  }

  private ServerDatabase getDatabase(final String databaseName, final boolean createIfNotExists,
      final boolean allowLoad, final boolean underSnapshotRecovery) {
    return getDatabase(databaseName, createIfNotExists, allowLoad, underSnapshotRecovery, false);
  }

  /**
   * @param refuseIfClosedByCommand {@code true} for a client request (issues #10234, #10388): a database a {@code close
   *                                database} command closed, or one a restore holds, is not opened for it. Checked under
   *                                {@link #databasesLock}, where the command deregisters the database, so a request cannot
   *                                reopen it between the two. A directory that holds no database is not opened for it either
   *                                ({@link DatabaseNotFoundException}). A database being dropped is refused to every caller.
   */
  private ServerDatabase getDatabase(final String databaseName, final boolean createIfNotExists,
      final boolean allowLoad, final boolean underSnapshotRecovery, final boolean refuseIfClosedByCommand) {
    if (databaseName == null || databaseName.trim().isEmpty())
      throw new IllegalArgumentException("Invalid database name " + databaseName);

    // Lock-free fast path: an already-open database is served straight off the ConcurrentMap without entering
    // databasesLock. This keeps the request hot path off the JVM-wide monitor that createDatabase/open and the HA
    // snapshot installer hold across long I/O. Only the miss (absent or closed) falls through to the locked slow
    // path, which re-checks under the lock, so createIfNotExists/allowLoad semantics are preserved.
    //
    // The fast path is gated on STATUS.ONLINE. During startup (STATUS.STARTING) the HTTP server is already
    // accepting requests while the HA plugin still has to run rewrapDatabases() under databasesLock to swap the
    // plain LocalDatabase entries for HA-wrapped ones. Bypassing the lock in that window could hand a caller the
    // pre-wrap (non-replicated) instance mid-swap. status flips to ONLINE only after that re-wrapping completes,
    // so restricting the fast path to ONLINE makes concurrent startup lookups fall through to the locked slow path,
    // which waits out a swap in progress. It does NOT wait for a swap that has not started: before the HA plugin
    // runs, the slow path returns the plain instance too (issue #8270). What makes that instance safe to hand out
    // is the write refusal wrapForHA() puts on it, not this gate.
    //
    // The other lock holder is the runtime HA snapshot installer (swap->reopen while ONLINE). The HTTP request
    // path is normally deflected with 503 during an install (snapshotInstallInProgress), though that is a check at
    // request entry rather than a hard guarantee for the whole request or for non-HTTP callers. Once the installer
    // closes and removeDatabase-s the entry, databases.get() returns null/closed here and the lookup falls through to
    // the locked slow path - preserving the #4832 guarantee of never reopening a half-swapped directory.
    ServerDatabase db = databases.get(databaseName);
    if (status == STATUS.ONLINE && db != null && db.isOpen())
      return db;

    // A leader about to reopen a copy a resync could not verify asks its peers first (issue #8605), and does so here,
    // before the registry lock: the answer may take a round trip to every peer, and the lock serialises every open on
    // this server. The lock re-checks below: a copy that became leader-held only after this point is refused rather
    // than reopened unasked.
    // The verdict is a point-in-time answer: a peer whose copy changes between the check and the open, or a leadership
    // lost in that window, is not re-asked. The window is one request long, and the mark is dropped only when the
    // check passed.
    // The snapshot installer's own reopen is not asked about: it runs holding the registry lock, and a copy it restored
    // with its mark stays closed, as a rolled-back install on a follower leaves it.
    final boolean peersVerifiedCopy =
        allowLoad && !underSnapshotRecovery && verifyUnverifiedClosedCopyWithPeers(databaseName);

    boolean loaded = false;
    synchronized (databasesLock) {
      db = databases.get(databaseName);

      if (db == null || !db.isOpen()) {
        if (!allowLoad)
          throw notOpenForThisCaller(databaseName);

        checkDatabasesNotClosedByStop(databaseName);

        // Whoever takes a database away has to be seen here, under the lock the load takes, or the load and the operation
        // interleave (issues #10234, #10388). A drop is refused to every caller: its files are being deleted, and nobody
        // has a use for the directory. A close and a restore are refused to a client only (HTTP, and every wire protocol
        // through getDatabaseForClient, issue #10533) - 'open database' and the restore itself resolve the name through the
        // unflagged getDatabaseForOperator(String).
        if (beingDropped.contains(databaseName))
          throw new DatabaseNotAvailableException(
              "Database '" + databaseName + "' is not available: it is being dropped and its files are being deleted",
              Reason.DROPPING);

        if (refuseIfClosedByCommand) {
          if (closedByCommand.contains(databaseName))
            throw new DatabaseNotAvailableException("Database '" + databaseName + "' is not available: it was closed by a "
                + "'close database' command and stays closed until 'open database'", Reason.CLOSED);
          if (restoringDatabaseNames.contains(databaseName))
            throw new DatabaseNotAvailableException("Database '" + databaseName + "' is not available: a restore of it is in "
                + "progress, and will replace what is on disk", Reason.RESTORING);
        }

        checkDatabaseNameIsValid(databaseName);

        final String path =
            configuration.getValueAsString(GlobalConfiguration.SERVER_DATABASE_DIRECTORY) + File.separator + databaseName;

        // An interrupted HA snapshot install left this directory mid-swap: its files are neither the previous
        // database nor the new one, so opening it would register - and serve - a torn mix (issue #7129). The
        // refusal is unconditional in time and bypassed only by the installer's own reopen, which passes
        // underSnapshotRecovery through reopenDatabaseUnderSnapshotRecovery.
        if (!underSnapshotRecovery && isAwaitingSnapshotRecovery(new File(path)))
          throw new DatabaseNotAvailableException("Database '" + databaseName + "' is not available: an interrupted "
              + "HA snapshot install left '" + SNAPSHOT_PENDING_FILE + "' in its directory, so its files are "
              + "neither the previous database nor the new one. Snapshot recovery must reconcile it first",
              Reason.RECOVERING);

        // A copy closed on this node that the last resync could not verify - the leader did not hold it - may be behind
        // the committed log, and reopening it here would serve it unclamped (issue #8589). Refused on a follower, for
        // every caller, underSnapshotRecovery included: a successful install never meets the marker, because its swap
        // moved it out with the old files, and a rolled-back one restores it with them and stays closed.
        final File databaseDirectory = new File(path);
        if (refusesUnverifiedClosedCopy(databaseDirectory)) {
          // Re-verified in the background; the refusal only brings the next attempt forward (issue #8606).
          final HAServerPlugin ha = haServer;
          if (ha != null)
            ha.onUnverifiedClosedCopyRefused(databaseName);
          throw new DatabaseNotAvailableException("Database '" + databaseName + "' is not available on this node: it "
              + "was closed here and the last HA resync could not verify its copy, because the leader did not hold it. "
              + "It may be behind the cluster, so it is not reopened on a follower. It is reinstalled by the next resync "
              + "that finds the leader holding it, which this node checks periodically; open it on the leader, or "
              + "remove this node's copy (or its '" + UNVERIFIED_CLOSED_COPY_FILE + "' marker, to accept it as it is)",
              Reason.RECOVERING);
        }
        // On the leader the copy becomes the cluster's, so it is reopened only once its peers have said none of them
        // holds a newer one (issue #8605) - which the check before the lock established, or this node was not the
        // leader yet when it ran.
        if (!peersVerifiedCopy && leaderHoldsUnverifiedClosedCopy(databaseDirectory))
          throw new DatabaseNotAvailableException("Database '" + databaseName + "' is not available: this node became "
              + "the leader while opening a copy the last HA resync could not verify, and has not compared it with the "
              + "other servers' copies yet. Retry the request", Reason.RECOVERING);

        // A client names a database that exists: a directory that holds none is not one, whatever its name, and opening it would
        // create a database inside it (issue #8805). Only a client is held to it: the operator's steps resolve their own
        // directories through the unflagged entry point. A name with no directory is answered further down, with the same
        // exception.
        if (refuseIfClosedByCommand && databaseDirectory.exists() && !holdsDatabase(databaseDirectory))
          throw new DatabaseNotFoundException("Database '" + databaseName + "' does not exist");

        final DatabaseFactory factory = new DatabaseFactory(path).setAutoTransaction(true).setReplicatedNode(isHARequested());

        factory.setSecurity(getDatabaseSecurityManager());

        ComponentFile.MODE defaultDbMode =
            configuration.getValueAsEnum(GlobalConfiguration.SERVER_DEFAULT_DATABASE_MODE,
                ComponentFile.MODE.class);
        if (defaultDbMode == null)
          defaultDbMode = READ_WRITE;

        DatabaseInternal embDatabase;
        if (createIfNotExists) {
          if (factory.exists())
            embDatabase = (DatabaseInternal) factory.open(defaultDbMode);
          else {
            // The second of the two places a database comes into existence on a server - createDatabase above is the
            // other - so the restore claim has to be honoured here too (issue #7441). Only the create arm asks: an
            // OPEN of a directory that is already there is what 'restore backup ... overwrite' means to replace, and
            // refusing it would take a live database away from its readers for the duration of the restore.
            checkDatabaseNameIsNotBeingRestored(databaseName);
            embDatabase = (DatabaseInternal) factory.create();
          }
        } else {
          // REUSE THE OPEN DATABASE. THIS TYPICALLY HAPPENS WHEN A SERVER PLUGIN OPENS THE DATABASE AT STARTUP.
          // Looked up by the registry's own normalized path rather than by comparing path strings, and reused only
          // while it is OPEN (issue #8316): an instance whose close is still unwinding - or failed half way - is
          // still registered, and wrapping it here would put a closed database in the server registry in place of
          // the files on disk. The open below then either opens the directory or refuses it as still in use.
          final Database activeDatabase = DatabaseFactory.getActiveDatabaseInstance(path);
          if (activeDatabase != null && activeDatabase.isOpen()) {
            embDatabase = (DatabaseInternal) activeDatabase;
            // Not opened here, so nothing derived the permissions the users cached for this name: an open does it itself,
            // and the permission sweep skips a database that is not open (issue #16322)
            final ServerSecurity currentSecurity = security;
            if (currentSecurity != null)
              currentSecurity.updateSchema(embDatabase);
          } else {
            // A name with no directory is answered here, with the name alone: the engine's own message carries the absolute
            // database directory of the server, which gRPC and Bolt handed to their client (issue #12830). The same for a
            // directory that holds no database, which the engine now refuses too instead of creating a database in it (issue #14365)
            if (!holdsDatabase(databaseDirectory))
              throw new DatabaseNotFoundException("Database '" + databaseName + "' does not exist");
            // OPEN A NEW DATABASE. THIS IS MOSTLY FOR TESTS WHERE MULTIPLE SERVERS SHARE THE SAME JVM
            embDatabase = (DatabaseInternal) factory.open(defaultDbMode);
          }
        }

        embDatabase = wrapForHA(embDatabase);

        db = new ServerDatabase(this, embDatabase);
        // Opened by an operator's step while a restore holds the name: readable, and refusing writes like the target the claim found
        // open (issue #10689)
        if (restoringDatabaseNames.contains(databaseName))
          refuseWritesWhileRestoring(db);

        notifyOpening(databaseName, embDatabase);
        databases.put(databaseName, db);
        closedByCommand.remove(databaseName);
        loaded = true;
        idleCloser.onOpened(databaseName);

        // Only once the copy is open and registered on the leader: a mark dropped before an open that then failed
        // would leave the copy reopenable by this node as a follower, never having been verified. And only when the
        // peers verified it (issue #8605).
        if (peersVerifiedCopy)
          clearUnverifiedClosedCopyMarker(databaseDirectory, databaseName);
      }
    }

    if (loaded)
      notifyRegistered(databaseName, db);

    return db;
  }

  /**
   * Opens and registers every database directory under {@link GlobalConfiguration#SERVER_DATABASE_DIRECTORY}.
   * Runs twice during startup: once before the plugins, and once after {@code AFTER_HTTP_ON} so a database the HA
   * plugin recovered, acquired or registered is picked up.
   *
   * @param afterSnapshotRecovery {@code true} on the second pass, i.e. after HA snapshot recovery has had its
   *                              chance. A directory still carrying {@link #SNAPSHOT_PENDING_FILE} is deferred on
   *                              both passes, but only on the second one is that a problem worth a SEVERE: on the
   *                              first it is the expected, self-healing state of a node that crashed mid-install.
   */
  private void loadDatabases(final boolean afterSnapshotRecovery) {
    // each pass opens every directory again, so it says again which ones it could not open
    notOpenedAtBoot.clear();
    final File databaseDir = new File(configuration.getValueAsString(GlobalConfiguration.SERVER_DATABASE_DIRECTORY));
    if (!databaseDir.exists()) {
      databaseDir.mkdirs();
    } else {
      if (!databaseDir.isDirectory())
        throw new ConfigurationException("Configured database directory '" + databaseDir + "' is not a directory on " +
            "file system");

      if (configuration.getValueAsBoolean(GlobalConfiguration.SERVER_DATABASE_LOADATSTARTUP)) {
        final File[] databaseDirectories = databaseDir.listFiles(File::isDirectory);
        for (final File f : databaseDirectories)
          // Skip reserved internal databases (e.g. the Raft control directory '.raft'): they are not
          // user databases and must not be registered nor leak into the server/cluster status APIs.
          if (!isReservedDatabaseName(f.getName())) {
            // HA snapshot recovery runs between the two passes. Never open a half-swapped directory: its files are
            // neither the previous database nor the installed snapshot, so what got registered here would be a torn
            // mix (issue #7129). The second pass is what registers it, once recovery has cleared the marker.
            //
            // The recovery pass now also takes this registry lock and closes whatever it finds registered before it
            // moves anything (issue #7530), so deferring here is no longer the only thing standing between it and a
            // set of open handles - but it is still what keeps a torn directory from being opened in the first
            // place, which the lock cannot do.
            if (isAwaitingSnapshotRecovery(f)) {
              if (afterSnapshotRecovery)
                LogManager.instance().log(this, Level.SEVERE,
                    "Database '%s' was NOT opened: snapshot recovery did not clear its '%s' marker, so its directory "
                        + "is still neither the previous database nor the installed snapshot. It stays unavailable "
                        + "until an HA snapshot install reconciles it or an operator removes the directory", null,
                    f.getName(), SNAPSHOT_PENDING_FILE);
              else
                LogManager.instance().log(this, Level.INFO,
                    "Deferring database '%s': an interrupted HA snapshot install left its '%s' marker. It is opened "
                        + "once snapshot recovery has completed or rolled back the install", null, f.getName(),
                    SNAPSHOT_PENDING_FILE);
              continue;
            }
            // Not a database at all: a directory the operating system or the storage put there (Windows 'System Volume
            // Information', Synology '@eaDir', ...). Opening it would create a database inside it (issue #8805).
            if (!holdsDatabase(f)) {
              final String[] content = f.list();
              if (content != null && content.length > 0)
                LogManager.instance().log(this, Level.WARNING,
                    "Directory '%s' in the database directory was NOT opened: it holds no database (neither '%s' nor '%s' "
                        + "found)", null, f.getName(), LocalSchema.SCHEMA_FILE_NAME, LocalSchema.SCHEMA_PREV_FILE_NAME);
              continue;
            }
            // Not a failure to load: a closed copy the last resync could not verify, which a follower does not serve
            // (issue #8589). Throwing here would abort the whole boot for one database the node is not serving anyway.
            // Nor is it opened by a node that already leads at the second pass: that open asks every peer first (issue
            // #8605), which is the next request's job, not the boot's.
            if (refusesUnverifiedClosedCopy(f) || leaderHoldsUnverifiedClosedCopy(f)) {
              LogManager.instance().log(this, Level.WARNING,
                  "Database '%s' was NOT opened: the last HA resync could not verify this node's copy (the leader did "
                      + "not hold it), so it stays closed until a resync reinstalls it, or a request opens it on the leader once "
                      + "the other servers have verified it", null,
                  f.getName());
              continue;
            }
            try {
              getDatabaseForOperator(f.getName());
            } catch (final RuntimeException e) {
              // One database that cannot be opened is not a reason to keep every other database down: it stays closed and a
              // request for it opens it again, failing with the same error while the cause is there. A database another process
              // holds still aborts the boot: that is this node's setup, not the database
              if (isLockedElsewhereFailure(e))
                throw e;
              notOpenedAtBoot.add(f.getName());
              reportNotOpenedAtBoot(f.getName(), e);
            }
          }
      }
    }
  }

  private void reportNotOpenedAtBoot(final String databaseName, final RuntimeException failure) {
    // only a database whose files cannot be parsed can be dropped without being opened (see dropUnreadableDatabase)
    final JSONException unreadable = unreadableFilesCause(failure);
    final String message = unreadable != null ?
        String.format(Locale.ROOT,
            "Database '%s' was NOT opened: its files cannot be read (%s). The other databases are served. Restore it from a backup, or "
                + "drop it with 'drop database %s'", databaseName, unreadable.getMessage(), databaseName) :
        String.format(Locale.ROOT,
            "Database '%s' was NOT opened: %s. The other databases are served. Fix the cause and run 'open database %s', or restore it "
                + "from a backup", databaseName, failure.getMessage(), databaseName);
    LogManager.instance().log(this, Level.SEVERE, "%s", failure, message);
    getEventLog().reportEvent(ServerEventLog.EVENT_TYPE.CRITICAL, "Startup", databaseName, message);
  }

  // How far a cause chain is followed: an open failure is a handful of causes deep, and a chain that loops must not hang the boot
  private static final int MAX_CAUSE_DEPTH = 32;

  /**
   * Whether {@code failure} comes from a JSON file of the database that cannot be parsed: its configuration.json (an unparseable
   * schema.json does not fail the open: the schema load reports it and goes on). The only open failure the
   * boot isolates and a drop works around: a lock held by another process, an I/O error or a WAL error is not one.
   */
  static boolean isUnreadableFilesFailure(final Throwable failure) {
    return unreadableFilesCause(failure) != null;
  }

  /** The {@link JSONException} in the cause chain of {@code failure}, or null. Bounded, so a chain that loops ends. */
  static JSONException unreadableFilesCause(final Throwable failure) {
    return causeOfType(failure, JSONException.class);
  }

  /** Whether {@code failure} comes from the exclusive lock of the database being held. */
  static boolean isLockedElsewhereFailure(final Throwable failure) {
    return causeOfType(failure, LockException.class) != null;
  }

  private static <T extends Throwable> T causeOfType(final Throwable failure, final Class<T> type) {
    Throwable t = failure;
    for (int depth = 0; t != null && depth < MAX_CAUSE_DEPTH; depth++, t = t.getCause())
      if (type.isInstance(t))
        return type.cast(t);
    return null;
  }

  /**
   * Drops a database whose files cannot be read, so it cannot be opened to be dropped: the twin of {@link #dropLocalDatabase}
   * for a database that is not open. Its directory is deleted under the same hold, so no request opens it and no create builds
   * a database in it while it is being emptied.
   * <p>
   * Unlike {@link #dropLocalDatabase}, the caller holds no open instance, so a load of the name can be in flight: the hold is
   * taken under {@link #databasesLock}, the lock every load runs under, after checking that no open instance is registered. A
   * load that won the race and opened the database (its files were repaired meanwhile) is not deleted behind its back.
   * <p>
   * {@code FileUtils.deleteRecursively} only logs what it cannot delete, so the directory is checked afterwards as
   * {@code LocalDatabase.drop()} checks its own (issue #12865): a drop that left files behind fails instead of answering that
   * the database is gone while the next request, or the next boot, finds it again.
   * <p>
   * Not for a replicated database, which is dropped through the replicated log: the caller checks.
   *
   * @throws ServerControlPlane.OperationInProgressException when the name is already being dropped
   * @throws DatabaseOperationException                      when the database is open, or its files could not all be deleted
   */
  void dropUnreadableDatabase(final String databaseName) {
    // The name becomes the directory deleted below
    checkDatabaseNameIsValid(databaseName);
    if (isReservedDatabaseName(databaseName))
      throw new IllegalArgumentException("Database name '" + databaseName + "' is reserved");

    synchronized (databasesLock) {
      final ServerDatabase registered = databases.get(databaseName);
      if (registered != null && registered.isOpen())
        throw new DatabaseOperationException(
            "Cannot drop database '" + databaseName + "' as unreadable: it has been opened in the meantime. Drop it again");
      if (!beingDropped.add(databaseName))
        throw new ServerControlPlane.OperationInProgressException(
            "Cannot drop database '" + databaseName + "': it is already being dropped");
    }

    try {
      final File directory = new File(databasePathOf(databaseName));
      checkNoOtherProcessHoldsDatabase(databaseName, directory);
      // Listed while its schema is there to say which are of this database (issue #16272)
      final List<File> externalFiles = ExternalBucketFiles.list(directory);
      FileUtils.deleteRecursively(directory);
      checkDatabaseDirectoryIsGone(databaseName, directory.toPath());
      ExternalBucketFiles.delete(externalFiles);
      // As a dropped database: the requests that failed on it were tagged with its name, and those series go with it (issue #15083)
      removeDroppedDatabase(databaseName);
    } catch (final RuntimeException e) {
      LogManager.instance().log(this, Level.SEVERE,
          "Drop of unreadable database '%s' failed: its files may be partly deleted", e, databaseName);
      throw e;
    } finally {
      // the files are gone, or what a failed delete left is still there: listed again either way (issue #10567)
      invalidateDatabaseDirectoryNames();
      beingDropped.remove(databaseName);
    }
  }

  /**
   * Throws when the exclusive lock of the database in {@code directory} is held: by another process, or by an instance of this
   * JVM the server does not know. The open that a drop normally starts with refuses such a database, but an unparseable
   * configuration.json fails that open before it reaches the lock, so the drop of an unreadable database asks here instead of
   * deleting the files of a database somebody has open. No lock file means no owner: whoever opens a database to write creates
   * it first. The lock is released before the delete, because a file held open cannot be deleted everywhere.
   */
  private static void checkNoOtherProcessHoldsDatabase(final String databaseName, final File directory) {
    final File lockFile = new File(directory, NodeLocalFiles.DATABASE_LOCK_FILE_NAME);
    if (!lockFile.exists())
      return;

    final String refusal = "Database '" + databaseName + "' is locked by another process (path=" + directory.getAbsolutePath()
        + "): it is not dropped";
    try (final RandomAccessFile file = new RandomAccessFile(lockFile, "rw"); final FileLock lock = file.getChannel().tryLock()) {
      if (lock == null)
        throw new LockException(refusal);
    } catch (final OverlappingFileLockException e) {
      throw new LockException(refusal, e);
    } catch (final IOException e) {
      throw new LockException(
          "Cannot establish that database '" + databaseName + "' is not open elsewhere (path=" + directory.getAbsolutePath()
              + "): it is not dropped", e);
    }
  }

  /**
   * Throws when {@code directory} is still there with any entry in it, or cannot be inspected: only a directory that is gone or
   * empty holds no database. {@code File.exists()} is not asked, because it answers "absent" for a directory it is not allowed
   * to look at, where the delete removed nothing either.
   */
  private static void checkDatabaseDirectoryIsGone(final String databaseName, final Path directory) {
    final String leftOver;
    try (final DirectoryStream<Path> entries = Files.newDirectoryStream(directory)) {
      final Iterator<Path> iterator = entries.iterator();
      if (!iterator.hasNext())
        return;
      leftOver = iterator.next().getFileName().toString();
    } catch (final NoSuchFileException e) {
      return;
    } catch (final IOException | DirectoryIteratorException e) {
      throw new DatabaseOperationException(
          "Database '" + databaseName + "' could not be dropped: its directory cannot be inspected (" + e + ")", e);
    }
    throw new DatabaseOperationException(
        "Database '" + databaseName + "' could not be dropped: its files could not all be deleted ('" + leftOver
            + "' is still there)");
  }

  private void loadDefaultDatabases() {
    final String defaultDatabases = configuration.getValueAsString(GlobalConfiguration.SERVER_DEFAULT_DATABASES);
    if (defaultDatabases != null && !defaultDatabases.isEmpty()) {
      ComponentFile.MODE defaultDbMode = configuration.getValueAsEnum(GlobalConfiguration.SERVER_DEFAULT_DATABASE_MODE,
          ComponentFile.MODE.class);
      if (defaultDbMode == null)
        defaultDbMode = READ_WRITE;

      // CREATE DEFAULT DATABASES. Every line below that quotes the setting quotes ONE entry, and through the setting's own
      // publication rule (issue #9773): the server log is on disk, forwarded by log collectors and copied into support
      // bundles, and an entry carries the password its user authenticates with
      final String[] dbs = defaultDatabases.split(";");
      for (final String db : dbs) {
        final int credentialBegin = db.indexOf('[');
        if (credentialBegin < 0) {
          LogManager.instance().log(this, Level.WARNING,
              "Error in default databases format: entry '%s' has no credentials block (expected name[user:password[:group]]), "
                  + "it and the entries after it are not loaded", GlobalConfiguration.SERVER_DEFAULT_DATABASES.publishableValue(db));
          break;
        }

        // A '[' never closed used to reach db.substring(credentialBegin + 1, -1) below and abort the startup with a
        // StringIndexOutOfBoundsException that named neither the setting nor the entry
        final int credentialEnd = db.indexOf(']', credentialBegin);
        if (credentialEnd < 0) {
          LogManager.instance().log(this, Level.WARNING,
              "Missing closing ']' in default databases format: entry '%s', it and the entries after it are not loaded",
              GlobalConfiguration.SERVER_DEFAULT_DATABASES.publishableValue(db));
          break;
        }

        // Text after the block that does not open a '{...}' command list was ignored, so a ']' inside a password closed the
        // block early and the user was created with the part of the password before it (issue #11269). Refused, as the
        // other malformed shapes are; whitespace alone is still tolerated, as it always was
        if (credentialEnd < db.length() - 1 && db.charAt(credentialEnd + 1) != '{' && !db.substring(credentialEnd + 1).isBlank()) {
          LogManager.instance().log(this, Level.WARNING,
              "Unexpected text after the credentials block in default databases format: entry '%s' (a ']' inside a password is "
                  + "written %%5D), it and the entries after it are not loaded",
              GlobalConfiguration.SERVER_DEFAULT_DATABASES.publishableValue(db));
          break;
        }

        final String dbName = db.substring(0, credentialBegin);

        // Without this the deferred directory reads as an absent database and the branch below creates one over
        // it. The boot scan has already reported the skip at SEVERE, so this only says what it means for the
        // default-database configuration (issue #7129).
        if (isAwaitingSnapshotRecovery(
            new File(configuration.getValueAsString(GlobalConfiguration.SERVER_DATABASE_DIRECTORY), dbName))) {
          LogManager.instance().log(this, Level.WARNING,
              "Default database '%s' is awaiting snapshot recovery: not opened, and NOT recreated - the directory on "
                  + "disk still holds the interrupted install", null, dbName);
          continue;
        }
        final File defaultDatabaseDirectory = new File(
            configuration.getValueAsString(GlobalConfiguration.SERVER_DATABASE_DIRECTORY), dbName);
        if (refusesUnverifiedClosedCopy(defaultDatabaseDirectory) || leaderHoldsUnverifiedClosedCopy(defaultDatabaseDirectory)) {
          LogManager.instance().log(this, Level.WARNING,
              "Default database '%s' holds a copy the last HA resync could not verify: not opened, and NOT recreated "
                  + "(issue #8589)", null, dbName);
          continue;
        }

        // The boot scan left it closed and unregistered, so it reads as an absent database below, and creating one over
        // its files fails and aborts the start the scan had just kept alive (issue #15058)
        if (notOpenedAtBoot.contains(dbName)) {
          LogManager.instance().log(this, Level.WARNING,
              "Default database '%s' cannot be opened: NOT recreated - its startup commands are not executed", null, dbName);
          continue;
        }

        final String credentials = db.substring(credentialBegin + 1, credentialEnd);

        if (!credentials.isEmpty())
          parseCredentials(dbName, credentials);

        Database database = existsDatabase(dbName) ? getDatabaseForOperator(dbName) : null;

        if (credentialEnd < db.length() - 1 && db.charAt(credentialEnd + 1) == '{') {
          // PARSE IMPORTS
          final int commandsEnd = db.indexOf('}', credentialEnd + 2);
          if (commandsEnd < 0) {
            LogManager.instance().log(this, Level.WARNING, "Missing closing '}' in default databases format: entry '%s'",
                GlobalConfiguration.SERVER_DEFAULT_DATABASES.publishableValue(db));
            break;
          }
          final String commands = db.substring(credentialEnd + 2, commandsEnd);

          final String[] commandParts = commands.split(",");
          for (int commandIndex = 0; commandIndex < commandParts.length; commandIndex++) {
            final String command = commandParts[commandIndex];
            final int commandSeparator = command.indexOf(":");
            if (commandSeparator < 0) {
              LogManager.instance().log(this, Level.WARNING, "Error in startup command configuration format: '%s'",
                  UrlRedaction.redactStartupCommands(commands));
              break;
            }
            final String commandType = command.substring(0, commandSeparator).toLowerCase(Locale.ENGLISH);
            final String commandParams = command.substring(commandSeparator + 1);

            switch (commandType) {
            case "restore":
              // The drop of the database this restore replaces used to live here, outside the method below. It
              // has moved INSIDE it, so that it happens under the same maintenance slot as the restore itself
              // (issue #7454): dropping the directory a concurrent backup is reading is the very race #7384
              // closed for the four client transports, and it is the most destructive half of this command.
              restoreDatabaseFromStartupCommand(dbName, commandParams,
                  configuration.getValueAsString(GlobalConfiguration.SERVER_DATABASE_DIRECTORY) + File.separator + dbName);
              // The handle read at the top of this iteration names a database that no longer exists: the restore
              // dropped it and rebuilt it. A later command in the same '{...}' list must resolve it again rather
              // than reuse the dropped instance.
              database = getDatabaseForOperator(dbName);
              break;

            case "import":
              if (database == null) {
                // CREATE THE DATABASE
                LogManager.instance().log(this, Level.INFO, "Creating default database '%s'...", null, dbName);
                database = createDatabase(dbName, defaultDbMode);
              }
              // THE SERVER'S OWN ContextConfiguration, NOT THE EMPTY ONE THE TWO-ARGUMENT command() OVERLOAD BUILDS.
              // ImportDatabaseStatement RESOLVES SERVER_SECURITY_IMPORT_BLOCK_LOCAL_NETWORKS FROM
              // context.getConfiguration(), SO AN EMPTY OVERLAY READ THE PROCESS-WIDE STATIC VALUE AND A SERVER
              // THAT HAD OVERRIDDEN THE FLAG FOR ITSELF ANSWERED ITS OWN 'IMPORT DATABASE' VERB ONE WAY AND ITS
              // BOOT-TIME IMPORT ANOTHER (ISSUE #7632, AS #6474 AND #7468 CLOSED FOR THE VERB AND FOR 'restore:').
              // THE CONFIGURATION HAS TO TRAVEL WITH THE COMMAND BECAUSE A DATABASE THE SERVER OPENS INHERITS NONE
              // - DatabaseFactory GETS A PATH AND NOTHING ELSE. UNSET KEYS STILL FALL BACK TO THE STATIC VALUE.
              try (final var rs = database.command("sql", "import database " + commandParams, configuration)) {
                // ImportDatabaseStatement REPORTS EXACTLY ONE CLASS OF FAILURE IN-BAND RATHER THAN BY THROWING: A
                // FAILED probeOnly PROBE, AND (SINCE ISSUE #7461) A 'WITH ...' SETTING VALUE THE IMPORTER REFUSES,
                // BOTH AS THE SINGLE ROW {"result":"FAIL","reason":...}. DISCARDING THAT ROW USED TO LEAVE dbName
                // CREATED AND EMPTY WITH NOTHING IN THE LOG SAYING WHY (ISSUE #7484). TREATED THE SAME AS A FAILED
                // 'restore:' ABOVE - LOUD AND FATAL TO STARTUP - RATHER THAN LOGGED AND IGNORED: A STARTUP
                // MISCONFIGURATION THAT SILENTLY LEAVES A DEFAULT DATABASE EMPTY IS WORSE THAN ONE THAT REFUSES TO
                // START, AND THE TWO STARTUP COMMANDS NOW ANSWER A BAD SOURCE THE SAME WAY.
                if (rs.hasNext()) {
                  final var row = rs.next();
                  final String outcome = row.getProperty("result");
                  if (!"OK".equals(outcome)) {
                    final String reason = row.getProperty("reason");
                    throw new CommandExecutionException(
                        "Startup 'import:' command failed to import default database '" + dbName + "': " + reason);
                  }
                }
              }
              break;

            default:
              // the position only: what reads as a name here may be a fragment of a URL that was split on a ','
              LogManager.instance().log(this, Level.SEVERE,
                  "Unsupported command number %d in the startup commands of database '%s' (supported: import, restore)", null,
                  commandIndex + 1, dbName);
            }
          }
        } else {
          if (database == null) {
            // CREATE THE DATABASE
            LogManager.instance().log(this, Level.INFO, "Creating default database '%s'...", null, dbName);
            createDatabase(dbName, defaultDbMode);
          }
        }
      }
    }
  }

  /**
   * Executes the {@code restore:} startup command of {@link GlobalConfiguration#SERVER_DEFAULT_DATABASES}:
   * restores {@code url} into {@code databasePath}, opens the result, and publishes an {@link OperationProgress}
   * for the whole of it (issue #7440).
   * <p>
   * Issue #7385 gave that publication to the four transports that reach
   * {@code ServerControlPlane.performRestore} - HTTP {@code restore database}, HTTP {@code restore backup} and
   * the two matching gRPC RPCs. This command does not go through the control plane and was the one left silent,
   * although it is at least as worth watching: {@link #start()} calls {@code httpServer.startService()} before
   * {@code loadDefaultDatabases()}, and {@code GetProgressHandler} reads only the lock-free registry snapshot
   * (no database access), so a poll of {@code GET /api/v1/progress/&#123;database&#125;} that lands while a
   * container is restoring a large archive at boot is served - and used to answer "nothing running" about the
   * very database being built. Always retired in the {@code finally}, on failure as on success.
   * <p>
   * Two steps rather than {@code performRestore}'s three: this command does not force a cluster snapshot. As there, the archive
   * is restored into a temporary sibling directory, and the existing database is dropped only once that copy is complete, so a
   * restore that fails leaves it as it was (issue #16273).
   * <h2>The maintenance slot (issue #7454)</h2>
   * Issue #7384 gave every backup, restore and import that goes through {@code ServerControlPlane} a
   * per-database exclusive slot. This command does not go through the control plane and took nothing, while
   * {@code httpServer.startService()} runs before {@code loadDefaultDatabases()} in {@link #startInternal()} and
   * no HTTP command handler gates on server status - so a client that authenticated during the boot window could
   * have a {@code restore database}, {@code trigger backup} or {@code import database} of this very database
   * admitted, because the slot was free, and two writers then shared one database directory. It now takes
   * {@link Operation#RESTORE} for the whole command: the drop of the database being replaced as well as the
   * extraction, since dropping the directory a backup is reading is the more destructive half.
   * <p>
   * It also claims the database NAME for the duration, with
   * {@link #reserveDatabaseNameForRestore}/{@link #releaseDatabaseNameReservedForRestore}, exactly as
   * {@code ServerControlPlane.restoreDatabase} and {@code restoreBackup} do (issue #7441). The two protections
   * are not interchangeable: {@code create database} is not a participant in the maintenance slot at all, so
   * the claim is the only thing that refuses a client creating this name while the archive is being extracted.
   * The claim is taken before the drop, because the window a create can slip through opens
   * the moment the directory this command is replacing goes away.
   * <p>
   * A conflict is <b>refused</b>, not waited out, and the refusal is fatal to startup because
   * {@code loadDefaultDatabases()}'s caller stops the server and rethrows. That is deliberate. The only way the
   * slot is held when this runs is a client operation admitted in the boot window just described, and waiting it
   * out only to drop and restore over its result destroys a completed operation instead of a half-finished one;
   * refusing leaves both states on disk and names, in the message every other entry point uses, what was
   * holding the slot. {@code SnapshotInstaller} waits instead, because it applies a committed Raft entry and may
   * not decline; an operator's startup command may, and a server that refuses to start is the same answer the
   * {@code restore:} and {@code import:} commands already give every other failure (issue #7484).
   * <p>
   * Package-private rather than private so a test can drive it with a real archive: the alternative is racing a
   * full server boot, which is not a way to observe anything mid-flight.
   * <p>
   * The archive is fetched under <b>this server's</b> resolved
   * {@link GlobalConfiguration#SERVER_RESTORE_IMPORT_ALLOW_LOCAL_URLS}, not the process-wide static one - see the
   * {@code setAllowLocalUrls} call below and issue #7468. What this command does <b>not</b> run is
   * {@code ServerControlPlane.validateClientRestoreImportUrl}: that gate exists to refuse a URL a <i>client</i>
   * supplied, and the {@code restore:} URL comes from the operator's own configuration file.
   * <h2>The drop is node-local, on a replicated database too (issue #7643)</h2>
   * {@code restore:} is the operator's per-node boot configuration - every node started with the same
   * {@code arcadedb.server.defaultDatabases} string runs this same command for itself - and is deliberately NOT
   * the cluster-wide replace {@code ServerControlPlane.performRestore} performs: it does not force a snapshot
   * install on the rest of the cluster, on the same node-local premise. Routing the drop through the HA-aware path
   * {@code ServerControlPlane.dropDatabase} uses would turn one node's boot into a drop of the whole cluster's
   * database, replayed on every peer in turn as each of them starts with the same command - a worse failure than
   * the one this method is careful about elsewhere.
   * <p>
   * What this method does NOT do silently is destroy a replicated database without saying so: dropping this
   * node's copy of a database other nodes still hold is logged at {@code WARNING}, naming the database, so a node
   * that has just diverged from its peers at boot leaves a line in the log saying it - the silence was the #7389
   * failure mode, not the local drop itself.
   *
   * @param databaseName the database being restored, and the key the progress is published under
   * @param url          the archive URL exactly as the operator wrote it after {@code restore:}
   * @param databasePath the directory the archive is restored into
   *
   * @throws ServerControlPlane.OperationInProgressException when a backup, restore or import of
   *                                                         {@code databaseName} is still running on this server
   *                                                         once {@code arcadedb.server.startupRestoreSlotWaitMs}
   *                                                         has elapsed (issue #7652). Nothing is dropped and
   *                                                         nothing is published.
   */
  void restoreDatabaseFromStartupCommand(final String databaseName, final String url, final String databasePath) {
    requireDirectRestoreSource(url);

    // Issue #7454. Taken FIRST, before the drop and before anything is published: a refusal must leave the
    // database on disk exactly as it found it. Released in the finally at the bottom, which is the only exit.
    //
    // Issue #7652. A conflicting holder is waited out, up to SERVER_STARTUP_RESTORE_SLOT_WAIT_MS, before refusing:
    // a backup holding the slot then completes with a valid archive instead of dying with the JVM, and a client
    // restore or import completes and is then replaced by this command - the same end state a refusal and restart
    // reach. The wait is bounded and the refusal stays its fallback, so a pathological holder still fails the boot
    // loudly instead of hanging it. Unlike SnapshotInstaller, which proceeds without the slot when its wait expires
    // because it applies a committed Raft entry, an operator's startup command is allowed to decline, so on
    // timeout it refuses instead.
    //
    // The non-waiting begin() below is not redundant with the waiting one: it is what names the holder in the INFO
    // line an operator sees while the boot pauses, and it skips the log entirely when the slot is free. The waiting
    // overload repeats that first attempt itself, so by the time it parks the holder may be a different one.
    final long waitMs = configuration.getValueAsLong(GlobalConfiguration.SERVER_STARTUP_RESTORE_SLOT_WAIT_MS);
    Operation running = backupCoordinator.begin(databaseName, Operation.RESTORE);
    if (running != null && waitMs > 0) {
      LogManager.instance().log(this, Level.INFO,
          "The startup 'restore:' command for database '%s' is waiting up to %dms for %s that was running on it to finish",
          null, databaseName, waitMs, running.phrase());
      running = backupCoordinator.begin(databaseName, Operation.RESTORE, waitMs);
    }
    if (running != null)
      throw new ServerControlPlane.OperationInProgressException(
          MaintenanceCoordinator.refusal(Operation.RESTORE, databaseName, running));

    try {
      // The SECOND protection a control-plane restore takes, and the one a maintenance slot cannot stand in
      // for: create database is not a participant in that slot at all, so only this claim refuses a client
      // creating 'databaseName' while the archive is being extracted into its directory (issue #7441, review
      // of PR #7642). Taken before the drop, because the window a create has to slip through opens the moment
      // the directory the command is replacing goes away.
      //
      // INSIDE the try, not between begin() and it: this is a synchronized Set.add, but a throw from outside
      // the try would leak the slot taken above for the life of the server, and the release below tolerates a
      // claim that was never taken (Set.remove of an absent element). There is still a window between begin()
      // and this line in which a create could be admitted - closing it would need the two reservations to be
      // one atomic operation, which they are not. It is two adjacent in-memory calls with no I/O between
      // them, against the seconds-to-minutes window this method's extraction holds open, so it is accepted
      // rather than engineered away; a create that lands in it is destroyed by the drop below exactly as
      // issue #7469 describes for the control-plane restores.
      reserveDatabaseNameForRestore(databaseName);
      // An existing target now refuses writes: the commits already past that check end before the drop, so none is acknowledged
      // and then destroyed with it (issue #10689), as the control-plane restores wait in reserveRestoreTarget
      awaitCommitsInFlightOn(databaseName);

      // INTO A TEMPORARY SIBLING, WHICH REPLACES THE EXISTING DATABASE ONLY ONCE IT IS COMPLETE (issue #16273), AS THE RESTORES OF
      // THE CONTROL PLANE DO: AN ARCHIVE THAT IS TRUNCATED, UNREADABLE OR REFUSED LEAVES THE DATABASE THAT WAS THERE
      final File finalDir = new File(databasePath).getAbsoluteFile();
      final boolean replaceExisting = existsDatabase(databaseName);
      if (!replaceExisting && finalDir.exists())
        // NOT A DATABASE THIS SERVER HAS OPEN, SO NOT ONE THIS COMMAND MAY DELETE
        throw new CommandExecutionException("Error on restoring database: directory '" + finalDir
            + "' already exists and holds no database this server has open");
      final File tempDir = new File(finalDir.getParentFile(),
          RESERVED_DATABASE_PREFIX + "restore-tmp-" + databaseName + "-" + System.nanoTime());

      final OperationProgress progress = OperationProgressRegistry.instance()
          .register(databaseName, STARTUP_RESTORE_OPERATION);
      progress.onProgress(RestoreProgress.STEP_EXTRACT, 1, STARTUP_RESTORE_STEPS, 0, -1);
      try {
        final ServerControlPlane controlPlane = new ServerControlPlane(this);
        final Class<?> clazz = Class.forName("com.arcadedb.integration.restore.Restore");
        final Object restorer = clazz.getConstructor(String.class, String.class).newInstance(url, tempDir.getAbsolutePath());
        // The local-URL policy the fetch inside FullRestoreFormat runs under, resolved from THIS server's own
        // ContextConfiguration rather than left to that class's fallback on the static GlobalConfiguration value
        // (issue #7468). Without this call RestoreSettings.allowLocalUrls stays null, and a per-instance override
        // of SERVER_RESTORE_IMPORT_ALLOW_LOCAL_URLS reached the HTTP/gRPC 'restore database' verb - which resolves
        // it through the same ServerControlPlane.isRestoreImportLocalUrlsAllowed() used here - but not this
        // server's own boot-time restore, so one server answered the same URL two different ways.
        // ContextConfiguration.getValueAsBoolean falls through to the static value when nothing is overlaid, so a
        // deployment that never overrode the setting sees exactly the behaviour it saw before.
        clazz.getMethod("setAllowLocalUrls", boolean.class)
            .invoke(restorer, controlPlane.isRestoreImportLocalUrlsAllowed());
        RestoreProgress.installCallback(clazz, restorer, progress, STARTUP_RESTORE_STEPS);

        clazz.getMethod("restoreDatabase").invoke(restorer);

        progress.onProgress(RestoreProgress.STEP_ACTIVATE, 2, STARTUP_RESTORE_STEPS, 0, -1);
        controlPlane.swapRestoredDatabase(databaseName, finalDir, tempDir, replaceExisting,
            () -> dropDatabaseForStartupRestore(databaseName));
        getDatabaseForOperator(databaseName);
      } catch (final InvocationTargetException e) {
        throw new CommandExecutionException("Error on restoring database", e.getTargetException());
      } catch (final ReflectiveOperationException e) {
        // Everything the block above can throw that is NOT an InvocationTargetException means the optional
        // arcadedb-integration module is absent or does not match: ClassNotFoundException, NoSuchMethodException,
        // IllegalAccessException, InstantiationException. Caught by their common supertype so this arm reads the
        // same as ServerControlPlane.performRestore's; the block reflects on no field, so NoSuchFieldException -
        // the only other subtype - cannot arise here and nothing new is swallowed.
        throw new CommandExecutionException("""
            Error on restoring database, restore libs not found in \
            classpath""", e);
      } finally {
        // NOTHING IS LEFT THERE AFTER THE SWAP
        FileUtils.deleteRecursively(tempDir);
        OperationProgressRegistry.instance().unregister(progress);
      }
    } finally {
      releaseDatabaseNameReservedForRestore(databaseName);
      backupCoordinator.end(databaseName, Operation.RESTORE);
    }
  }

  /**
   * Drops the copy of {@code databaseName} the startup restore replaces.
   * <p>
   * NODE-LOCAL, DELIBERATELY (issue #7643): 'restore:' is the operator's per-node boot configuration, not a cluster snapshot
   * install - unlike ServerControlPlane.performRestore, it does not force one, and every node booting with the same
   * arcadedb.server.defaultDatabases string is expected to run this same command for itself. Routing the drop cluster-wide
   * (ServerControlPlane.dropDatabase's path) would make one node's boot drop the database out from under every peer in turn during
   * a rolling restart, which is a worse outcome than the one this guards against.
   * <p>
   * What is NOT acceptable is doing this silently on a replicated database: a node that diverges from its peers at boot with
   * nothing in the log saying so is the #7389 failure mode. So a replicated database gets a WARNING naming exactly what happened,
   * even though the drop itself stays local.
   */
  private void dropDatabaseForStartupRestore(final String databaseName) {
    final ServerDatabase existing = getDatabaseForOperator(databaseName);
    if (existing.getWrappedDatabaseInstance() instanceof HAReplicatedDatabase)
      LogManager.instance().log(this, Level.WARNING,
          "The startup 'restore:' command for database '%s' is dropping this node's copy ONLY: the rest of "
              + "the cluster is not told, and every peer keeps its current copy of '%s' until it restores from "
              + "the same startup command or is otherwise brought back in sync", null, databaseName, databaseName);

    // Through the same drop the control plane uses: the registry mutation runs under databasesLock, keeping the defect-2
    // invariant consistent, and the name is held until the files are gone (this path is startup-single-threaded, but
    // consistency is cheaper to keep than to reason about the exception).
    dropLocalDatabase(((DatabaseInternal) existing).getEmbedded(), databaseName);
  }

  /**
   * Refuses, before the existing database is dropped, a remote archive that the restore would refuse to fetch because the JVM
   * is configured to reach it through a proxy.
   */
  private void requireDirectRestoreSource(final String url) {
    if (!url.startsWith("http://") && !url.startsWith("https://"))
      return;
    if (new ServerControlPlane(this).isRestoreImportLocalUrlsAllowed())
      return;
    try {
      SafeHttpFetcher.requireDirectConnection(url, "RESTORE DATABASE");
    } catch (final IOException e) {
      throw new CommandExecutionException("Error on restoring database", e);
    }
  }

  private void parseCredentials(final String dbName, final String credentials) {
    final String[] credentialPairs = credentials.split(",");
    for (final String credential : credentialPairs) {

      // Percent-decoded, and refused when it cannot be read unambiguously (issue #11269): a password written with a raw ':'
      // used to be cut at it, the text after it becoming the GROUP, so 's3cret:admin' granted 'admin' with the password
      // 's3cret'. The refusal names the user only - the first field, never a secret - and touches nothing.
      final DefaultDatabaseCredential parsed;
      try {
        parsed = DefaultDatabaseCredential.parse(credential);
      } catch (final IllegalArgumentException e) {
        final int userEnd = credential.indexOf(':');
        LogManager.instance().log(this, Level.WARNING,
            "Default database '%s': the credential of user '%s' %s. The user is neither created nor granted the database; a "
                + "':', ',', ';', '[' or ']' inside a user name, password or group is written percent-encoded (%%3A, %%2C, %%3B, "
                + "%%5B, %%5D)", null, dbName, userEnd < 0 ? credential : credential.substring(0, userEnd), e.getMessage());
        continue;
      }

      if (parsed.password() == null) {
        if (!security.existsUser(parsed.user())) {
          LogManager.instance()
              .log(this, Level.WARNING, """
                      Cannot create user '%s' to access database '%s' because the user does not \
                      exist""", null,
                  parsed.user(), dbName);
        }
        //FIXME: else if user exists, should we give him access to the dbName?
      } else {
        final String userName = parsed.user();
        final String userPassword = parsed.password();
        final String userGroup = parsed.group();

        final String[] groups = new String[] { userGroup };

        if (security.existsUser(userName)) {
          // EXISTING USER: CHECK CREDENTIALS
          final ServerSecurityUser user = security.getUser(userName);
          if (user.canAccessToDatabase(dbName)) {
            try {
              security.authenticate(userName, userPassword, dbName);
            } catch (final ServerSecurityException e) {
              LogManager.instance().log(this, Level.WARNING,
                  "Cannot create database '%s' because the user '%s' already exists with a different password", null,
                  dbName,
                  userName);
              continue;
            }
          }

          // UPDATE DB LIST + GROUP: persisted before it is published, and outside the try above, so a users file that cannot be
          // written is not reported as a password mismatch (issue #10535)
          security.addDatabaseToUser(userName, dbName, groups);
        } else {
          // CREATE A NEW USER, with its database and group in the one write
          security.createUser(new JSONObject().put("name", userName)//
              .put("password", security.encodePassword(userPassword))//
              .put("databases", new JSONObject().put(dbName, new JSONArray(groups))));
        }
      }
    }
  }

  private void loadConfiguration() {
    final File file = new File(serverConfigPath, SERVER_CONFIGURATION_FILE_NAME);
    if (file.exists()) {
      try {
        final String content = FileUtils.readFileAsString(file);
        configuration.reset();
        // fromJSON runs the side effect of every declared SCOPE.SERVER setting it loads, so a setting like
        // arcadedb.server.logFormat - whose effect is swapping the console formatter chosen at logger init, long
        // before this file is read - takes effect from the configuration file too (issue #7121).
        configuration.fromJSON(content);
      } catch (final IOException e) {
        LogManager.instance().log(this, Level.SEVERE, "Error on loading configuration from file '%s'", e, file);
      }
    }
  }

  private void init() {
    eventLog = new FileServerEventLog(this);
    queryProfiler = new ServerQueryProfiler(this);
    String configuredPlugins = configuration.getValueAsString(GlobalConfiguration.SERVER_PLUGINS);

    configuredPlugins = "AutoBackupSchedulerPlugin," + configuredPlugins;

    configuration.setValue(GlobalConfiguration.SERVER_PLUGINS, configuredPlugins);
    configuration.getValueAsString(GlobalConfiguration.SERVER_PLUGINS);
    pluginManager = new PluginManager(this, configuration);

    final Thread hook = new Thread(() -> {
      // Mark logger as shutting down to prevent NPE when handlers are closed (issue #2813)
      DefaultLogger.setShuttingDown(true);
      try {
        LogManager.instance().log(this, Level.SEVERE, "Received shutdown signal. The server will be halted");
      } catch (Throwable t) {
        //IGNORE
      }
      try {
        stopFromShutdownHook();
      } catch (final Throwable t) {
        // A shutdown hook must never let anything escape (issue #5418, second deadlock). Apache Ratis
        // installs a global UncaughtExceptionHandler that calls System.exit(); when it fires on THIS
        // thread, that System.exit() blocks forever on the java.lang.Shutdown class monitor already held
        // by the thread that is running the hooks - so a stray exception during shutdown hangs the JVM
        // just as surely as the lock wait this method was written to bound. Swallow and let the exit
        // proceed: the databases are then left as a kill would leave them, and the next open replays
        // the WAL.
        try {
          LogManager.instance().log(this, Level.SEVERE,
              "Error during the shutdown hook; the JVM will exit anyway and open databases will be recovered "
                  + "from the WAL on the next start", t);
        } catch (final Throwable ignored) {
          // the logger may already be closing down
        }
      }
    }, "arcadedb-shutdown-hook");
    shutdownHook = hook;
    installShutdownHook();

    hostAddress = assignHostAddress();
  }

  private String getStudioDisplayHost() {
    final String httpHost = configuration.getValueAsString(GlobalConfiguration.SERVER_HTTP_INCOMING_HOST);
    if ("0.0.0.0".equals(httpHost))
      return "localhost";
    return httpHost;
  }

  private String assignHostAddress() {
    String hostAddress;

    // GET THE HOST NAME FROM ENV VARIABLE
    String hostNameEnvVariable = System.getenv("HOSTNAME");
    if (hostNameEnvVariable != null && !hostNameEnvVariable.trim().isEmpty())
      hostNameEnvVariable = hostNameEnvVariable.trim();
    else
      hostNameEnvVariable = null;

    if (configuration.getValueAsBoolean(GlobalConfiguration.HA_K8S)) {
      if (hostNameEnvVariable == null) {
        LogManager.instance().log(this, Level.SEVERE,
            """
                Error: HOSTNAME environment variable not found but needed when running inside Kubernetes. The server \
                will be halted""");
        stop();
        System.exit(1);
        return null;
      }

      hostAddress = hostNameEnvVariable + configuration.getValueAsString(GlobalConfiguration.HA_K8S_DNS_SUFFIX);
      LogManager.instance().log(this, Level.INFO, "Server is running inside Kubernetes. Hostname: %s", null,
          hostAddress);

    } else if (hostNameEnvVariable != null) {
      hostAddress = hostNameEnvVariable;
    } else {
      // READ HOST FROM NETWORK INTERFACE
      hostAddress = configuration.getValueAsString(GlobalConfiguration.SERVER_HTTP_INCOMING_HOST);
      if ("0.0.0.0".equals(hostAddress)) {
        try {
          hostAddress = ChannelBinary.getLocalIpAddress(true);
        } catch (Exception e) {
          // IGNORE IT
          hostAddress = "localhost";
        }
      }
    }
    return hostAddress;
  }
}
