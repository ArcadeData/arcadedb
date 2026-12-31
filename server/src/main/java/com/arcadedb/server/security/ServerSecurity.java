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
package com.arcadedb.server.security;

import com.arcadedb.ContextConfiguration;
import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.exception.DatabaseNotAvailableException;
import com.arcadedb.log.LogManager;
import com.arcadedb.network.binary.ServerIsNotTheLeaderException;
import com.arcadedb.query.RunningQueryRegistry;
import com.arcadedb.query.opencypher.procedures.periodic.PeriodicJobs;
import com.arcadedb.security.SecurityDatabaseUser;
import com.arcadedb.security.SecurityManager;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONException;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.ArcadeDBServer;
import com.arcadedb.server.ClusterCapabilityNotReadyException;
import com.arcadedb.server.DefaultConsoleReader;
import com.arcadedb.server.HAServerPlugin;
import com.arcadedb.server.ServerDatabase;
import com.arcadedb.server.ServerException;
import com.arcadedb.server.ServerPlugin;
import com.arcadedb.server.http.HttpServer;
import com.arcadedb.server.monitor.PoolMetrics;
import com.arcadedb.server.security.credential.CredentialsValidator;
import com.arcadedb.server.security.credential.DefaultCredentialsValidator;
import com.arcadedb.utility.AnsiCode;
import com.arcadedb.utility.DedicatedThreadPool.PoolStats;
import com.arcadedb.utility.FileUtils;

import javax.crypto.SecretKey;
import javax.crypto.SecretKeyFactory;
import javax.crypto.spec.PBEKeySpec;
import java.io.File;
import java.io.IOException;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.nio.file.Files;
import java.nio.file.InvalidPathException;
import java.nio.file.Path;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;
import java.security.spec.InvalidKeySpecException;
import java.security.spec.KeySpec;
import java.util.*;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;
import java.util.logging.Level;

import static com.arcadedb.GlobalConfiguration.SERVER_SECURITY_ALGORITHM;
import static com.arcadedb.GlobalConfiguration.SERVER_SECURITY_RELOAD_EVERY;
import static com.arcadedb.GlobalConfiguration.SERVER_SECURITY_SALT_CACHE_SIZE;
import static com.arcadedb.GlobalConfiguration.SERVER_SECURITY_SALT_ITERATIONS;

public class ServerSecurity implements ServerPlugin, SecurityManager {

  public static final  int                             LATEST_VERSION       = 2;
  /** Prefix of the users-file watcher thread's name; the watched file's path is appended to it. */
  public static final  String                          USERS_WATCHER_PREFIX = "arcadedb-security-users-watcher";
  private final        ArcadeDBServer                  server;
  private final        SecurityUserFileRepository      usersRepository;
  private final        SecurityGroupFileRepository     groupRepository;
  private final        String                          algorithm;
  private final        SecretKeyFactory                secretKeyFactory;
  private final        ConcurrentSaltCache             saltCache;
  private final        int                             saltIteration;
  // Volatile reference to an immutable-by-convention snapshot: readers (authenticate on Undertow worker
  // threads) grab the current map lock-free, while loadUsers/applyReplicatedUsers build a fresh map and
  // publish it in one atomic reference swap so a read never observes a clear()->repopulate empty window.
  // Every writer REPLACES the map, never edits it in place (issue #10460): the users watcher publishes a file it read
  // with a compare-and-set against the map it saw before reading (USERS), so a change installed after its read -
  // replicated on the lock-free Raft apply thread, or local - makes that publish fail rather than be reverted by it.
  private volatile     Map<String, ServerSecurityUser> users                = new ConcurrentHashMap<>();
  private static final VarHandle                       USERS;

  static {
    try {
      USERS = MethodHandles.lookup().findVarHandle(ServerSecurity.class, "users", Map.class);
    } catch (final ReflectiveOperationException e) {
      throw new ExceptionInInitializerError(e);
    }
  }

  // The fingerprint of the last REPLICATED document this node installed, per document kind (issue #7693). Read
  // by isSuperseded to decide whether this node's own document is one the cluster installed and therefore
  // comparable with a precondition another node computed; written by applyReplicated* on the Raft apply thread,
  // which never takes this monitor (it would deadlock with the submitter blocked on the very entry it applies).
  private final        ReplicatedSecurityFingerprintRepository replicatedFingerprints;
  // The replicated documents whose last install did not reach the disk, by the same keys (issue #7752). Written on the
  // Raft apply thread only; read through isReplicatedDocumentDurable by the HA layer, which keeps the entry that
  // installed such a document replayable until it is durable.
  private final        Set<String>                     unpersistedReplicatedDocuments = ConcurrentHashMap.newKeySet();
  private final        int                             checkConfigReloadEveryMs;
  private              CredentialsValidator            credentialsValidator = new DefaultCredentialsValidator();
  private static final SecureRandom                    RANDOM               = new SecureRandom();
  /** The record access a group's {@code types} entry can grant, which is everything a bucket of no type is open to. */
  private static final Set<String>                     ALL_RECORD_ACCESS    = Set.of("createRecord", "readRecord",
      "updateRecord", "deleteRecord");
  private static final String                          NO_CONSOLE_FOR_ROOT_PASSWORD =
      "The 'root' user has no password and there is no console input to ask for one: set `arcadedb.server.rootPassword` "
          + "(or `arcadedb.server.rootPasswordPath`) and start the server again";
  public static final  int                             SALT_SIZE            = 32;
  static final         int                             PASSWORD_DIGEST_BITS = 256;

  // Backoff bounds for the seed retry of issue #7521. Short first wait, because the common failure is an
  // election in flight that settles in well under a second; capped so a longer operator-configured budget
  // becomes more attempts rather than one very long sleep at the end.
  static final long SEED_RETRY_INITIAL_BACKOFF_MS = 250L;
  static final long SEED_RETRY_MAX_BACKOFF_MS     = 1000L;

  // Reused per thread so the Basic-auth hot path avoids a getInstance provider lookup on every call.
  private static final ThreadLocal<MessageDigest>      SHA256_DIGEST        = ThreadLocal.withInitial(() -> {
    try {
      return MessageDigest.getInstance("SHA-256");
    } catch (final NoSuchAlgorithmException e) {
      throw new ServerSecurityException("SHA-256 not available for salt cache key", e);
    }
  });
  // The users half of the reload policy shared with the group and token stores (issue #10404), and its watcher.
  private final        UsersPolicy                     usersPolicy;
  /**
   * Makes "save the users file, then swap the users in force" one step against every other writer of the file (issue #10481). A local
   * change and a replicated install each do that pair, and an install on the Raft apply thread must not take this class's monitor (the
   * cluster-wide mutators hold it across the consensus round trip that install completes). Landing between the other's save and swap, each
   * wrote its list over the other's save and swapped its own in, leaving memory and {@code server-users.jsonl} with different lists. This
   * lock is held for a file write and a reference swap and nothing else, never across a Raft entry or a session wait, so the apply thread
   * can take it without waiting on anything that waits for the apply thread. Taken after the monitor, never before: no code path takes
   * the monitor, or waits for another thread, while holding it. Keep it that way when adding a writer of the users file.
   */
  private final        Object                          usersFileLock = new Object();
  private volatile     Runnable                        afterLocalUsersSave;
  private volatile     Runnable                        beforeReplicatedUsersSwap;
  private final        ApiTokenConfiguration           apiTokenConfig;
  private static final int                                MAX_TOKEN_FAILURES   = 5;
  private static final long                               TOKEN_LOCKOUT_MS     = 30_000;
  private final        ConcurrentHashMap<String, long[]>  tokenFailures        = new ConcurrentHashMap<>();
  // The users of the API tokens that views and triggers name as their creator, by user name, see userOfApiTokenNamed()
  private final        Map<String, TokenUser>             tokenUsers           = new ConcurrentHashMap<>();
  private              Timer                               tokenFailureCleanupTimer;
  private static final int                                MAX_PASSWORD_FAILURES = 5;
  private static final long                               PASSWORD_LOCKOUT_MS   = 30_000;
  private final        ConcurrentHashMap<String, long[]>  passwordFailures      = new ConcurrentHashMap<>();

  /**
   * How many times a cluster-wide security mutation rebuilds its document and resubmits after losing a
   * compare-and-set race (issue #7509).
   * <p>
   * Small on purpose. Every attempt costs a Raft round trip, and a node only loses the race to a security change
   * committed on ANOTHER node inside that window - which is administration, not traffic, so a handful of retries
   * covers the concurrency a real cluster produces. Exhausting it reports a conflict the caller can retry, which
   * is what issue #7509 asks for: never a silent success over a change that was thrown away.
   */
  private static final int                                SECURITY_CAS_MAX_ATTEMPTS = 5;

  /**
   * Single daemon worker that re-derives the cached per-database permissions after a group document has arrived
   * over HA replication, so a peer converges in milliseconds instead of on the security reload tick (#7510).
   * <p>
   * It exists because the install and the refresh cannot share a thread. {@link #applyReplicatedGroups} runs on
   * the Raft state-machine apply thread, which must never block, while {@link #refreshAllDatabasePermissions}
   * walks every open database. Until this executor, a peer's only route to the new permissions was
   * {@link SecurityGroupFileRepository}'s file watcher, up to {@code arcadedb.server.reloadEvery} ms later - so a
   * permission an operator had just narrowed kept being granted on that node for the length of the interval,
   * while {@code GET /server/groups} on the very same node already returned the new definition.
   * <p>
   * Not one of the JVM-wide {@code DedicatedThreadPool}s and, per the rule those exist to enforce, not the JDK
   * common {@code ForkJoinPool} either: this is per-server security state rather than engine parallelism, and it
   * has to stay serialised so two refreshes cannot interleave their publishes. The shape is
   * {@code ArcadeStateMachine}'s snapshot-install executor - core 0 so an idle server carries no thread, max 1,
   * daemon - differing only in what happens to a task it will not take.
   * <p>
   * <b>A refused refresh is dropped on purpose, and that is coalescing rather than loss.</b> The queue holds one
   * task, and a task reads the group document when it RUNS instead of being handed a snapshot. Reaching the
   * rejection handler at all therefore means another refresh is queued and has not started yet - a refresh
   * already running has released the slot - and {@link #scheduleDatabasePermissionsRefresh}'s only caller,
   * {@link #applyReplicatedGroups}, submits only after the new document is published in
   * {@link SecurityGroupFileRepository}'s {@code volatile} field. The queued task consequently reads a document
   * at least as new as the one whose refresh was dropped.
   * <p>
   * The handler's other caller is shutdown: once {@code stopService()} has run, a refresh submitted by a late
   * apply is dropped as well, which is what stopping means.
   */
  /**
   * What this node has done with the replicated group changes it received (issue #7529). Declared ahead of
   * {@link #permissionsRefreshExecutor} on purpose: that field's initializer builds the rejection handler that
   * records into this one, and a field initializer sees only the fields declared above it.
   */
  private final        PermissionRefreshMetrics           permissionRefreshMetrics   = new PermissionRefreshMetrics();

  private final        ThreadPoolExecutor                 permissionsRefreshExecutor = createPermissionsRefreshExecutor();

  /** How many removed users are remembered before the ones removed more than {@link #REMOVED_USER_MEMORY_MS} ago are forgotten. */
  private static final int                                REMOVED_USERS_KEPT         = 1_024;
  /** Longer than a request takes from the moment its user is read to the one its statement is listed. */
  private static final long                               REMOVED_USER_MEMORY_MS     = 3_600_000L;

  /**
   * The users and the API tokens removed from this node, by the name their statements are listed under, with the time of the
   * removal: what {@link #isRemovedUser} answers from. A name in use again is told from a removed one by looking it up, so
   * nothing has to be taken out of here when a user is created.
   */
  private final        Map<String, Removal>               removedUsers               = new ConcurrentHashMap<>();

  /** When a user was removed: the wall clock its memory is bounded by, and the {@link System#nanoTime()} its work is told by. */
  private record Removal(long atMillis, long atNanos) {
  }

  /**
   * Single daemon worker that stops the statements of the users a replicated or a reloaded document removed. The Raft
   * state-machine apply thread must never do it itself: a termination tells the listeners of the statement, and work that is
   * not this class's may be slow. Core 0, so an idle server carries no thread, and an unbounded queue, because no request may be
   * dropped or run by the submitter, and there is one small task per change that removes a user. A task refused after
   * {@link #stopService()} is dropped: the server is closing the databases the statements run on.
   */
  private final        ThreadPoolExecutor                 userRemovalExecutor        = new ThreadPoolExecutor(0, 1, 30L,
      TimeUnit.SECONDS, new LinkedBlockingQueue<>(), r -> {
    final Thread thread = new Thread(r, "arcadedb-security-user-removal");
    thread.setDaemon(true);
    return thread;
  }, new ThreadPoolExecutor.DiscardPolicy());

  /**
   * Serialises {@link #updateSchema}, so the document a refresh read and the permissions it publishes cannot be
   * separated by another refresh. See that method for why an unsynchronised read-then-publish is a lost update on
   * an authorization decision rather than a benign one.
   * <p>
   * <b>Server-wide, not per database.</b> Two databases refreshing concurrently used to be able to run fully in
   * parallel and now take turns, which is a deliberate trade and a cheap one: a refresh is a walk of cached maps
   * with no I/O in it, and the things that trigger one - a group edit, a schema change, a database open - are all
   * rare. A map of per-database locks would buy parallelism nothing measures back, at the price of a second
   * lifetime to manage for every database name the server has ever seen.
   */
  private final        Object                             permissionsPublishLock     = new Object();

  /**
   * The security manager every database of this server is opened with, and therefore what host code reaches through
   * {@code database.getSecurity()} (issue #8405). See {@link #getDatabaseSecurityManager()}.
   */
  private final        SecurityManager                    databaseSecurityManager    = new DatabaseSecurityManager(this);

  public ServerSecurity(final ArcadeDBServer server, final ContextConfiguration configuration, final String configPath) {
    this.server = server;
    this.algorithm = configuration.getValueAsString(SERVER_SECURITY_ALGORITHM);
    this.checkConfigReloadEveryMs = configuration.getValueAsInteger(SERVER_SECURITY_RELOAD_EVERY);

    final int cacheSize = configuration.getValueAsInteger(SERVER_SECURITY_SALT_CACHE_SIZE);

    saltCache = cacheSize > 0 ? new ConcurrentSaltCache(cacheSize) : null;

    saltIteration = configuration.getValueAsInteger(SERVER_SECURITY_SALT_ITERATIONS);

    usersRepository = new SecurityUserFileRepository(configPath);
    usersPolicy = new UsersPolicy(configPath);
    groupRepository = new SecurityGroupFileRepository(configPath, checkConfigReloadEveryMs).onReload(latestConfiguration -> {
      refreshAllDatabasePermissions();
      return null;
    });

    apiTokenConfig = new ApiTokenConfiguration(configPath);
    apiTokenConfig.onTokensRemoved(names -> scheduleStopWorkOf(names.stream().map(name -> UserNameCheck.RESERVED_NAME_PREFIX + name).toList()));

    replicatedFingerprints = new ReplicatedSecurityFingerprintRepository(configPath);

    try {
      secretKeyFactory = SecretKeyFactory.getInstance(algorithm);
    } catch (final NoSuchAlgorithmException e) {
      LogManager.instance().log(this, Level.SEVERE, "Security algorithm '%s' not available (error=%s)", e, algorithm, e.getMessage());
      throw new ServerSecurityException("Security algorithm '" + algorithm + "' not available", e);
    }
  }

  /**
   * The {@link SecurityManager} to hand to the databases this server opens, in place of this instance (issue #8405).
   * <p>
   * A database exposes its security manager through {@code database.getSecurity()}, and host code gets the real
   * {@code database} object: a JavaScript trigger or a {@code LANGUAGE js} function runs in a GraalVM context bound
   * with {@code HostAccess.ALL} minus reflection, which resolves members against the RUNTIME class, and a Java trigger
   * can simply cast. Handing out this instance let host code call any public mutator here - the cluster-wide ones,
   * which the {@link SecurityManager} entry points refuse off the leader since #8370, and the node-local ones
   * ({@link #createUser(JSONObject)}, {@link #updateUser}, {@link #dropUserLocally}, {@link #saveGroup},
   * {@link #deleteGroup}), which change this node's security files with no replication at all.
   * <p>
   * The returned object is a non-public class that implements {@link SecurityManager} and nothing else, delegating
   * every method to this instance, so the interface keeps its behaviour (the openCypher admin commands and host code
   * calling {@code createUser}/{@code dropUser}/{@code setUserPassword} are unaffected) while the rest of this class
   * is out of reach. Server code that needs the full API holds the {@link ServerSecurity} from
   * {@link ArcadeDBServer#getSecurity()}, never from a database.
   */
  public SecurityManager getDatabaseSecurityManager() {
    return databaseSecurityManager;
  }

  @Override
  public void configure(final ArcadeDBServer arcadeDBServer, final ContextConfiguration configuration) {
  }

  /**
   * Issue #7545: schedules the {@code server-groups.json} reload watcher, once, for the lifetime of this
   * service - the mirror of the {@code groupRepository.stop()} that {@link #stopService()} has always done.
   * <p>
   * It used to be scheduled only as a side effect of {@code SecurityGroupFileRepository}'s first load, i.e. only on a
   * node that reached {@link SecurityGroupFileRepository#getGroups()} while the in-memory document was still
   * absent. A node seeded by a replicated {@code SECURITY_GROUPS_ENTRY} before it opened any database gets its
   * document published straight into memory by {@link #applyReplicatedGroups}, so that branch never ran and the
   * file was never watched - an operator's hand edit on that node stayed invisible until restart. The
   * repository keeps its own guard on every publisher; this call additionally makes the watcher independent of
   * any document ever arriving.
   */
  @Override
  public void startService() {
    // THE FIRST LOAD BELONGS TO THE START: IT MAY FALL BACK TO THE DEFAULT GROUPS AND WRITE THEM OVER A FILE IT CANNOT USE,
    // WHICH IS RIGHT FOR A FIRST RUN AND WRONG FOR AN EDIT MADE ON A RUNNING SERVER. LEFT TO THE FIRST READER, IT RAN
    // WHENEVER A DATABASE WAS FIRST OPENED OR A USER FIRST AUTHENTICATED, AND AN OPERATOR'S EDIT MADE BEFORE THAT WAS TAKEN
    // AS A FIRST RUN
    groupRepository.getGroups();
    groupRepository.startWatching();
  }

  /**
   * Loads {@code server-users.jsonl} into the users in force, and schedules the watcher that calls this again when the
   * file changes.
   * <p>
   * The first load falls back to the default configuration (a single {@code root}) when the file cannot be loaded. A
   * RELOAD never does (issue #10326): an unreadable, malformed, missing or empty file keeps the users already in force,
   * and the bad file is preserved as {@code server-users-error.jsonl}. Two consequences an operator should know: emptying
   * the file by hand does not drop every user (it only logs a WARNING), and until the file is fixed the users in memory
   * differ from the file on disk - a restart would fall back to the default, and the next user change made through the
   * server saves the users in force over the bad file.
   */
  public void loadUsers() {
    // Issue #10326: a RELOAD - the users-file watcher, on a running server - has users in force to fall back on, the first
    // load has none (stopService() empties the map, and a first load always publishes at least root).
    final boolean reload = usersPolicy.hasInForce();
    usersPolicy.reload();

    // Issue #10383: the token file is read here at STARTUP only, and from then on by its own watcher. This used to run on
    // every users-file reload too, with the first-load policy: a token file that was absent or unparseable at that
    // moment emptied the token set of a running server - because of a file it had not been asked to re-read - and
    // nothing re-read it afterwards, so the revocation outlasted the restore of the file.
    if (!reload) {
      apiTokenConfig.load();
      apiTokenConfig.startWatching(checkConfigReloadEveryMs);
    }

    // Schedule periodic cleanup of stale token failure entries
    if (tokenFailureCleanupTimer == null) {
      tokenFailureCleanupTimer = new Timer(true);
      tokenFailureCleanupTimer.schedule(new TimerTask() {
        @Override
        public void run() {
          final long now = System.currentTimeMillis();
          tokenFailures.entrySet().removeIf(e -> now - e.getValue()[1] > TOKEN_LOCKOUT_MS);
          passwordFailures.entrySet().removeIf(e -> now - e.getValue()[1] > PASSWORD_LOCKOUT_MS);
        }
      }, TOKEN_LOCKOUT_MS, TOKEN_LOCKOUT_MS);
    }

    usersPolicy.startWatching(checkConfigReloadEveryMs);
  }

  /**
   * The users half of the reload policy shared with the group and token stores (issue #10404): the records of
   * {@code server-users.jsonl} turned into users, a single {@code root} as the first load's fallback, and the swap into
   * {@link #users}. Two answers differ from the default policy:
   * <ul>
   *   <li>its baseline is the repository's stamp, which {@link SecurityUserFileRepository#save} advances: a user change
   *       made through the server is not re-read. In a cluster that matters, because a replicated install publishes
   *       before it writes, and re-reading a file a moment older than the users in force would revert them;</li>
   *   <li>a first load that fails with anything but a bad file - an I/O error or a {@code JSONException} - is not
   *       recoverable by falling back and is rethrown, refusing to start.</li>
   * </ul>
   * Locked on its own monitor rather than on {@code ServerSecurity}'s, which the cluster-wide mutations hold across a
   * Raft round trip: a watcher tick must not queue behind one.
   */
  private final class UsersPolicy extends ReloadableSecurityArtifact<Map<String, ServerSecurityUser>> {
    // What was in force when the current load began, for publish()'s compare-and-set. Guarded by the policy's lock, and
    // always set before publish() reads it: the base class calls publish() only from firstLoad() and reload(), both of
    // which call beginLoad() first under that lock.
    private Map<String, ServerSecurityUser> inForceAtLoad;

    private UsersPolicy(final String configPath) {
      this(new File(FileUtils.appendSeparatorIfMissing(configPath)));
    }

    private UsersPolicy(final File dir) {
      super(ServerSecurity.this, new Object(), new File(dir, SecurityUserFileRepository.FILE_NAME),
          new File(dir, SecurityUserFileRepository.ERROR_FILE_NAME), USERS_WATCHER_PREFIX, "User file");
    }

    /** {@code null} for an empty file: typically an editor caught between truncating the file and writing it. */
    @Override
    protected Map<String, ServerSecurityUser> read() throws IOException {
      final List<JSONObject> records = usersRepository.loadRecords();
      return records.isEmpty() ? null : toUsers(records);
    }

    @Override
    protected Map<String, ServerSecurityUser> fallback() {
      return toUsers(SecurityUserFileRepository.createDefault());
    }

    @Override
    protected void beginLoad() {
      inForceAtLoad = users;
    }

    /**
     * A compare-and-set against the map in force when the load began (issue #10460), not a plain swap. The policy's lock
     * does not serialize this with every writer: {@link #applyReplicatedUsers(String)} runs on the Raft apply thread and
     * must stay lock-free, and the local user changes run under {@code ServerSecurity}'s monitor. So a change can land
     * between this load's read and this publish - a replicated drop, a rotated password - and publishing the read would
     * revert it on this node. Every writer replaces the map, so such a change makes the compare fail and the read is
     * dropped: it predates the change. Nothing is lost by dropping it: a successful write of the change stamps the file
     * the change wrote, and a failed one is the #10451 refusal, which a hand edit cannot win either.
     */
    @Override
    protected boolean publish(final Map<String, ServerSecurityUser> newUsers, final boolean isFallback) {
      final Map<String, ServerSecurityUser> previous = inForceAtLoad;
      // Not kept past this load: it would pin a replaced map in memory until the next one.
      inForceAtLoad = null;

      // THE PROMPT FOR A ROOT PASSWORD IS FOR A FIRST RUN: A FILE EDITED ON A RUNNING SERVER THAT LEAVES ROOT WITHOUT ONE, WITH
      // NO PASSWORD CONFIGURED TO GIVE IT, IS REFUSED. ASKING WOULD BLOCK THE WATCHER, WITH THE POLICY'S LOCK HELD, ON A
      // CONSOLE A SERVICE DOES NOT HAVE
      final boolean firstLoad = previous == null || previous.isEmpty();
      if (!firstLoad && rootHasNoPassword(newUsers)) {
        String configured;
        try {
          configured = configuredRootPassword();
        } catch (final ServerSecurityException e) {
          // A PASSWORD FILE THAT CANNOT BE READ GIVES NO PASSWORD
          configured = null;
        }
        if (configured == null) {
          LogManager.instance().log(ServerSecurity.this, Level.SEVERE,
              "File '%s' leaves the 'root' user without a password, and none is configured to give it: not applied, keeping "
                  + "the %d users in force. Give 'root' a password in the file, or change it through the server",
              file.getName(), previous.size());
          return false;
        }
      }

      // Publish the freshly-built map in a single atomic reference swap: concurrent readers see either the previous
      // complete map or this one, never an empty intermediate state.
      if (!USERS.compareAndSet(ServerSecurity.this, previous, newUsers)) {
        LogManager.instance().log(ServerSecurity.this, Level.WARNING,
            "File '%s' was read while the users in force changed (a replicated user list or a user change was installed): "
                + "what was read is older than that change and is not applied, keeping the %d users in force. A hand edit "
                + "made before that change is not applied either: the change's write replaced it, or, if that write failed, "
                + "the file is not read until the users in force reach it. Make the edit again, through the server",
            file.getName(), users.size());
        return false;
      }

      // A reload of server-users.jsonl is a third way for a principal to be dropped or to have its password rotated - an
      // operator editing the file directly, or a peer's file being re-read - and the bearer path only requires the name
      // to still resolve. Same comparison the replicated path makes. A no-op at startup, when no session exists yet.
      invalidateAuthSessionsOfRevokedPrincipals(previous, newUsers);

      if (rootHasNoPassword(newUsers))
        try {
          askForRootPassword();
        } catch (final IOException e) {
          throw new ServerException("Error on starting Security service", e);
        }
      return true;
    }

    private static boolean rootHasNoPassword(final Map<String, ServerSecurityUser> users) {
      return users.isEmpty() || (users.containsKey("root") && users.get("root").getPassword() == null);
    }

    /**
     * A replicated list whose write failed is in force even when it is EMPTY (issue #10451): without the second clause the
     * reload would treat it as nothing to keep and take the first-load path, which never consults {@link #refusal()}, and
     * publish the older file.
     */
    @Override
    protected boolean hasInForce() {
      return !users.isEmpty() || usersRepository.isDiskBehind();
    }

    @Override
    protected String keeping() {
      return "keeping the " + users.size() + " users already in force";
    }

    @Override
    protected Map<String, ServerSecurityUser> onFirstLoadFailure(final Exception failure) {
      if (failure instanceof IOException || failure instanceof JSONException)
        return super.onFirstLoadFailure(failure);
      throw failure instanceof RuntimeException r ? r : new ServerException("Error on starting Security service", failure);
    }

    /** The repository's own lock, which also serializes the preservation with its saves. */
    @Override
    protected boolean preserve(final Exception failure, final String outcome) {
      return usersRepository.saveInError(failure, outcome);
    }

    @Override
    protected boolean fileChanged() {
      return file.exists() && usersRepository.isUserFileChanged();
    }

    /**
     * Refuses while the users in force have not reached the disk (issue #10451): a replicated list is published even when
     * its write fails (issue #7137), so the file then holds an OLDER list - with a user the cluster has since dropped, or a
     * password it has since rotated - and publishing it would undo the replicated change on this node. The #7752 retry
     * ({@link #retryReplicatedSecurityPersistence}), or any later successful save, lifts the refusal.
     * <p>
     * The base class stamps its own baseline on a refusal; this store watches the repository's stamp instead
     * ({@link #fileChanged()}), so it is advanced here too, or the refusal would be logged again on every tick.
     * <p>
     * The check and the stamp are not one atomic step, on purpose. A successful {@code save()} in between stamps the
     * file it wrote, which is the stamp this would read. A hand edit in between is taken as seen without being read,
     * which is the refusal's own outcome: the next successful write overwrites that edit with the users in force.
     */
    @Override
    protected String refusal() {
      if (!usersRepository.isDiskBehind())
        return null;
      usersRepository.markFileSeen();
      return "the users in force have not been written to it yet (the last write of a replicated user list failed), so it "
          + "is not read: make the configuration directory writable again - the next successful write lifts this and writes "
          + "the users in force OVER this edit - and make a user change through the server instead: a hand edit cannot win "
          + "over a replicated user list, which a restart would also replay";
    }
  }

  /** Builds a users map from the records of {@code server-users.jsonl}; throws {@link JSONException} on a record that is not a user. */
  private Map<String, ServerSecurityUser> toUsers(final List<JSONObject> records) {
    return toUsers(records, Map.of());
  }

  /**
   * As above, except that a user {@code current} holds with the same record stays the same object. A statement in flight holds the
   * permissions cached in it, and {@link #updateSchema} reaches only those of the users in force: with a new object for everybody,
   * a group revoked together with the installation of a list would stay granted to that statement (issue #15716).
   */
  private Map<String, ServerSecurityUser> toUsers(final List<JSONObject> records, final Map<String, ServerSecurityUser> current) {
    final Map<String, ServerSecurityUser> result = new ConcurrentHashMap<>();
    for (final JSONObject userJson : records) {
      final ServerSecurityUser inForce = current.get(userJson.getString("name"));
      final ServerSecurityUser user = inForce != null && inForce.toJSON().equals(userJson) ? inForce :
          new ServerSecurityUser(server, userJson);
      result.put(user.getName(), user);
    }
    return result;
  }

  @Override
  public void stopService() {
    usersPolicy.stop();
    if (tokenFailureCleanupTimer != null) {
      tokenFailureCleanupTimer.cancel();
      tokenFailureCleanupTimer = null;
    }

    users = new ConcurrentHashMap<>();
    if (groupRepository != null)
      groupRepository.stop();
    if (apiTokenConfig != null)
      apiTokenConfig.stop();

    // shutdown() rather than shutdownNow(), with the queue drained by hand, because neither one alone is right
    // here. shutdownNow() interrupts a walk that may be inside ArcadeDBServer.getDatabase(), turning a normal
    // shutdown into a spurious SEVERE/WARNING from an interrupted channel; plain shutdown() lets a task that is
    // still QUEUED start afterwards, and a refresh that begins after the security service has stopped can ask
    // for a database the server is in the middle of closing. Draining first and then refusing new work leaves
    // exactly one behaviour: an already-running walk finishes, nothing else starts.
    permissionsRefreshExecutor.shutdown();
    permissionsRefreshExecutor.getQueue().clear();
    userRemovalExecutor.shutdown();
    userRemovalExecutor.getQueue().clear();

    // And then WAIT for the walk that was already running, briefly. ArcadeDBServer.stopInternal() calls this
    // method immediately before the loop that closes every ServerDatabase, so without this the worker would still
    // be resolving names out of server.getDatabaseNames() while the main thread closes those same databases. The
    // bound is short and the timeout is not an error: a refresh is a traversal of cached maps, and if it somehow
    // has not finished in two seconds, proceeding is what this method did before - the guards inside the worker
    // turn whatever it then touches into a log line rather than a failure.
    try {
      if (!permissionsRefreshExecutor.awaitTermination(2, TimeUnit.SECONDS))
        LogManager.instance().log(this, Level.FINE,
            "A cached-permission refresh was still running when the security service stopped; the databases close "
                + "under it");
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
    }

    // Issue #10707: and for the file watchers' ticks, which are not on that executor. An interrupted shutdown skips this
    // wait: the interrupt restored above makes each awaitIdle return at its first timed wait.
    awaitWatchersIdle(2_000L);
  }

  /**
   * The watchers' ticks do not run on {@link #permissionsRefreshExecutor}: a groups-file tick that was already sweeping when
   * the stores were stopped runs {@link #refreshAllDatabasePermissions()} on the watcher's own thread, and a sweep that
   * reaches {@code ArcadeDBServer.getDatabase} after the server has closed its databases opens the directory again and holds
   * its file lock, which the next server on that directory then fails on (issue #10707). The stores are stopped by now, so a
   * tick that has not begun does nothing; this waits, on the same short bound as the executor above, for the ones that have.
   */
  private void awaitWatchersIdle(final long timeoutMs) {
    final long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs);
    boolean idle = usersPolicy.awaitIdle(timeoutMs);
    if (groupRepository != null)
      idle &= groupRepository.awaitIdle(Math.max(0L, TimeUnit.NANOSECONDS.toMillis(deadline - System.nanoTime())));
    if (apiTokenConfig != null)
      idle &= apiTokenConfig.awaitIdle(Math.max(0L, TimeUnit.NANOSECONDS.toMillis(deadline - System.nanoTime())));
    if (!idle)
      LogManager.instance().log(this, Level.FINE,
          "A security file reload was still running when the security service stopped; the databases close under it");
  }

  public ServerSecurityUser authenticate(final String userName, final String userPassword, final String databaseName) {
    // Brute-force protection for password (Basic-auth / login) authentication, mirroring the API-token
    // path: reject fast when a principal has exceeded the failure threshold within the lockout window.
    // The failure map is keyed by a bounded hash prefix of the user name rather than the raw name, so an
    // attacker flooding arbitrary-length user names cannot inflate per-entry memory, and plaintext user
    // names are not retained as reachable heap keys.
    final String failureKey = passwordFailureKey(userName);
    final long[] existing = passwordFailures.get(failureKey);
    if (existing != null && existing[0] >= MAX_PASSWORD_FAILURES && System.currentTimeMillis() - existing[1] < PASSWORD_LOCKOUT_MS)
      throw new ServerSecurityException("Too many failed authentication attempts. Try again later.");

    final ServerSecurityUser su = users.get(userName);
    // A user with no stored password (e.g. before first-run root initialization) can never authenticate;
    // guard here so passwordMatch is not handed a null hash to split.
    if (su == null || su.getPassword() == null || !passwordMatch(userPassword, su.getPassword())) {
      recordPasswordFailure(failureKey);
      throw new ServerSecurityException("User/Password not valid");
    }

    // Successful authentication: clear the failure counter for this principal.
    passwordFailures.remove(failureKey);

    if (databaseName != null) {
      final Set<String> allowedDatabases = su.getAuthorizedDatabases();
      if (!allowedDatabases.contains(SecurityManager.ANY) && !su.getAuthorizedDatabases().contains(databaseName))
        throw new ServerSecurityException("User has not access to database '" + databaseName + "'");
    }

    return su;
  }

  /**
   * Resolves the live principal behind a user a long-lived connection (Postgres, Bolt, MongoDB, Redis wire protocols and the {@code /ws} WebSocket, through
   * {@code WebSocketEventBus.revalidatedUser})
   * authenticated as, so a change an administrator made after the login reaches the connection on its next request
   * the way it reaches an HTTP call. The connection keeps the {@link ServerSecurityUser} it got from
   * {@link #authenticate}, but {@link #updateUser} replaces the map entry with a new object, so a group refresh no
   * longer reaches the held one and nothing told it that the user was deleted.
   * <p>
   * Refused with a {@link ServerSecurityException} when the user was deleted, or its password changed since the login
   * (the credentials the connection proved are no longer the user's, as for an {@code AU-} login token). Otherwise the
   * current object is returned and the caller must use IT from then on: its database grants are the ones in force,
   * so {@code canAccessToDatabase()} on it reflects a revoked grant. No password check and no brute-force accounting
   * happens here: this is not an authentication.
   *
   * @param held the user the connection authenticated as
   *
   * @return the principal currently registered under that name, the same instance when nothing changed
   */
  public ServerSecurityUser revalidate(final ServerSecurityUser held) {
    final ServerSecurityUser current = users.get(held.getName());
    if (current == null)
      throw new ServerSecurityException("User '" + held.getName() + "' no longer exists");
    if (current != held && !Objects.equals(current.getPassword(), held.getPassword()))
      throw new ServerSecurityException("The credentials of user '" + held.getName() + "' changed after the connection authenticated");
    return current;
  }

  /**
   * Records a failed password authentication attempt for the given key, atomically incrementing the
   * failure counter (or restarting it once the lockout window has elapsed). Each update publishes a
   * fresh {@code long[]} instance rather than mutating the existing one in place, so concurrent readers
   * in {@link #authenticate} always observe a safely-published, internally-consistent snapshot.
   */
  private void recordPasswordFailure(final String failureKey) {
    passwordFailures.compute(failureKey, (k, entry) -> {
      final long ts = System.currentTimeMillis();
      if (entry == null || ts - entry[1] > PASSWORD_LOCKOUT_MS)
        return new long[] { 1, ts };
      // Preserve the FIRST-failure timestamp on increment (index 1). The lockout window is therefore
      // measured from the first failure in the window, not the last - matching the API-token path.
      return new long[] { entry[0] + 1, entry[1] };
    });
  }

  /**
   * Builds the brute-force failure-map key as a bounded (16 hex chars / 64-bit) SHA-256 prefix of the
   * user name. Keeps per-entry memory constant regardless of user-name length and avoids retaining
   * plaintext user names as reachable map keys, mirroring the salt-cache and API-token key strategy.
   */
  private static String passwordFailureKey(final String userName) {
    final MessageDigest digest = SHA256_DIGEST.get();
    final byte[] hash = digest.digest(userName.getBytes(StandardCharsets.UTF_8));
    return HexFormat.of().formatHex(hash, 0, 8);
  }

  /**
   * Override the default @{@link CredentialsValidator} implementation (@{@link DefaultCredentialsValidator}) providing a custom one.
   */
  public void setCredentialsValidator(final CredentialsValidator credentialsValidator) {
    this.credentialsValidator = credentialsValidator;
  }

  /**
   * Returns the active credentials validator so that all create-user paths can enforce a single
   * password/username policy.
   */
  public CredentialsValidator getCredentialsValidator() {
    return credentialsValidator;
  }

  public boolean existsUser(final String userName) {
    return users.containsKey(userName);
  }

  public Set<String> getUsers() {
    return users.keySet();
  }

  public ServerSecurityUser getUser(final String userName) {
    return users.get(userName);
  }

  public synchronized ServerSecurityUser createUser(final JSONObject userConfiguration) {
    final String name = userConfiguration.getString("name");
    UserNameCheck.requireStorableName(name);
    if (users.containsKey(name))
      // A conflict, not a security failure (issue #10073): UserAlreadyExistsException does not extend
      // ServerSecurityException, so it is answered 409 and not the 403 a non-root caller gets. The same type
      // is raised by createUserClusterWide's HA branch, so the answer does not depend on whether the server
      // happens to be in a cluster.
      throw new UserAlreadyExistsException(name);

    final ServerSecurityUser user = new ServerSecurityUser(server, userConfiguration);
    // Persist BEFORE publishing: saveUsers() propagates an I/O failure so the request fails, and publishing
    // first would leave the new user live in memory while nothing reached the disk - authoritative until the
    // next restart silently took it away again.
    persistAndPublishLocalChange(name, userConfiguration, user);
    return user;
  }

  public ServerSecurityUser updateUser(final JSONObject userConfiguration) {
    final String name = userConfiguration.getString("name");
    final ServerSecurityUser user;
    final boolean passwordChanged;

    synchronized (this) {
      final ServerSecurityUser previous = users.get(name);
      if (previous == null)
        throw new ServerSecurityException("User '" + name + "' not found");

      user = new ServerSecurityUser(server, userConfiguration);
      passwordChanged = !Objects.equals(previous.getPassword(), user.getPassword());
      // Persist before publishing, as in createUser(): a failed save must leave the previous password in
      // force rather than activate a new one that no longer exists after a restart - and the throw would
      // also skip the session invalidation below, so the rotation would be half-applied.
      persistAndPublishLocalChange(name, userConfiguration, user);
    }

    // Note: a metadata update does NOT force-rollback the principal's open transactions - per-request
    // authorization is still re-checked on every command, so a narrowed grant is enforced without tearing
    // down unrelated in-flight work. A PASSWORD change is different: it re-authenticates the principal, so
    // the credentials minted under the old password must stop working. PUT /api/v1/server/users routes a
    // password rotation through here rather than through setUserPassword(), so without this an AU- login
    // token issued before the rotation stayed valid until it idle-expired - the bearer path only checks that
    // the principal still resolves by name, and it does. Done OUTSIDE the monitor, like every other call to
    // invalidateHttpSessions(): it can block on a transaction session's in-flight command via cancel().
    //
    // What is compared is the stored hash, and encodePassword() salts randomly, so resubmitting the SAME
    // plaintext also reads as changed and also revokes. That is the safe direction to be imprecise in - it
    // over-revokes, never under-revokes - but do not read this as "resubmitting the same password is a
    // no-op", because it is not.
    if (passwordChanged)
      invalidateHttpSessions(name);

    return user;
  }

  /**
   * Grants {@code userName} access to {@code databaseName} under {@code groups} on THIS node only, merging the groups into the
   * ones the user already holds for it. Persisted before it is published, through {@link #updateUser} (issue #10535): the grant is
   * made on a copy of the user, because {@link #getUser} hands out the live object and a grant made on it was already in force
   * when the save that could refuse it ran. A refused save leaves the user as it was.
   * <p>
   * A user that already holds the database under every one of the groups is left alone and nothing is written, so that what the
   * server does at startup for the credentials of its default databases is repeatable on a configuration directory that cannot be
   * written (a Kubernetes ConfigMap mount) once the first start has made the grant. A cluster-wide grant is an
   * {@link #updateUserClusterWide} of the user's configuration.
   *
   * @throws ServerSecurityException when the user does not exist or the users file cannot be written
   */
  public synchronized ServerSecurityUser addDatabaseToUser(final String userName, final String databaseName, final String[] groups) {
    final ServerSecurityUser current = users.get(userName);
    if (current == null)
      throw new ServerSecurityException("User '" + userName + "' not found");

    if (current.holdsDatabaseWithGroups(databaseName, groups))
      return current;

    final JSONObject configuration = current.toJSON().copy();
    if (!configuration.has("databases"))
      configuration.put("databases", new JSONObject());
    // The grant itself stays where it is defined: on a user nobody else can see yet, whose configuration is the copy
    new ServerSecurityUser(server, configuration).addDatabase(databaseName, groups);
    return updateUser(configuration);
  }

  /**
   * Saves the users with {@code name} replaced by {@code configuration} (removed when {@code null}) and publishes {@code user} (its
   * removal when {@code null}) - the two steps of a local change, as one (issue #10481).
   */
  private void persistAndPublishLocalChange(final String name, final JSONObject configuration, final ServerSecurityUser user) {
    synchronized (usersFileLock) {
      // Persist BEFORE publishing (see createUser), from the users in force NOW: an install cannot swap them under this snapshot
      saveUsers(snapshotWith(name, configuration));
      if (afterLocalUsersSave != null)
        afterLocalUsersSave.run();
      publishLocalChange(name, user);
    }
  }

  /**
   * Publishes a local change of one user - {@code user}, or its removal when {@code null} - as a NEW map rather than an
   * edit of the one in force (issue #10460), so a users-file reload that read the file before the change fails its
   * compare-and-set instead of publishing over it. A compare-and-set here too, retried, because the replicated install
   * on the Raft apply thread swaps the map without this class's monitor, and its list must not be overwritten by a copy
   * of the one it replaced. A copy per change is fine: user administration is rare, and the map is small.
   * <p>
   * Called with {@link #usersFileLock} held, by {@link #persistAndPublishLocalChange}: an install cannot land between the save of
   * the snapshot this change was made on and this swap (issue #10481), so the file and the map in force stay the same list. The
   * compare-and-set here is for the users-file reload, which does not take that lock.
   */
  private void publishLocalChange(final String name, final ServerSecurityUser user) {
    while (true) {
      final Map<String, ServerSecurityUser> current = users;
      final Map<String, ServerSecurityUser> next = new ConcurrentHashMap<>(current);
      if (user == null)
        next.remove(name);
      else
        next.put(name, user);
      if (USERS.compareAndSet(this, current, next))
        return;
    }
  }

  /**
   * Test seam (issue #10460): runs {@code hook} in every users-file load after the file was read and before what was read
   * is published, the window a concurrent install has to land in. {@code null} removes it.
   */
  void afterUsersFileRead(final Runnable hook) {
    usersPolicy.afterRead = hook;
  }

  /**
   * Test seam (issue #10481): runs {@code hook} in every local user change after the users were saved and before the change is
   * swapped into memory, the window a replicated install has to land in. {@code null} removes it.
   */
  void afterLocalUsersSave(final Runnable hook) {
    afterLocalUsersSave = hook;
  }

  /**
   * Test seam (issue #10481): runs {@code hook} in every replicated install after the list was saved and before it is swapped in, the
   * window a local user change has to land in. {@code null} removes it.
   */
  void beforeReplicatedUsersSwap(final Runnable hook) {
    beforeReplicatedUsersSwap = hook;
  }

  /**
   * The {@link SecurityManager} entry point, and therefore what the openCypher {@code DROP USER} admin
   * command reaches through {@code database.getSecurity()}. Cluster-aware, so that door cannot reopen the
   * divergence #6808 closed on the REST one: a Cypher drop over Bolt or {@code /api/v1/command} used to
   * mutate the user store on the serving node only. Leader-only on an HA cluster: see
   * {@link #requireLeaderForSecurityManagerMutation}.
   */
  @Override
  public boolean dropUser(final String userName) {
    requireLeaderForSecurityManagerMutation("dropUser");
    return dropUserClusterWide(userName);
  }

  /**
   * Drops the user on THIS node only, with no replication. The local half of {@link #dropUserClusterWide};
   * every caller that is not that method wants the cluster-aware {@link #dropUser} instead.
   */
  public boolean dropUserLocally(final String userName) {
    refuseDroppingRoot(userName);
    final long removedAt;
    synchronized (this) {
      if (!users.containsKey(userName))
        return false;
      // Persist before publishing, as in createUser()/updateUser(): a failed save must not leave a user
      // removed in memory and still present on disk, which a restart would resurrect.
      persistAndPublishLocalChange(userName, null, null);
      // In the same step: a user created again under this name, and what it runs, come after it
      removedAt = rememberRemoval(userName);
    }
    // Before the sessions: the rollback of a session waits for the statement running in it
    stopWorkOf(userName, removedAt);
    // Invalidate the dropped principal's live HTTP transaction sessions so a recreated same-name principal
    // cannot adopt (and commit) the prior principal's still-open session. Done OUTSIDE the security monitor:
    // session.cancel() waits (unbounded, by design) on the per-session lock for any in-flight command, and
    // holding this monitor across that wait would stall every other admin op serialized on it.
    invalidateHttpSessions(userName);
    return true;
  }

  /**
   * Cluster-aware {@link #createUser}: submits the new user list as a Raft entry when the server is part of
   * an HA cluster, so every peer applies it, and falls back to the local mutation when it is not.
   * <p>
   * Every path that mutates the user store from the outside must go through this (or its {@code update}/
   * {@code drop} siblings). {@code POST}/{@code PUT}/{@code DELETE /api/v1/server/users} used to call the
   * local mutators directly while the equivalent {@code POST /api/v1/server} commands replicated, so a
   * cluster silently diverged its security state - and the next replicated user command latched the
   * divergence in by overwriting every peer with the serving node's whole list (issue #6808).
   * <p>
   * The {@code synchronized} block serialises the read-compute-submit sequence against any other user
   * mutation on this node. It must NOT be held across anything that can block on the Raft apply thread;
   * {@link #applyReplicatedUsers(String)}, which unblocks the submit, deliberately does not take this monitor.
   * <p>
   * Note what that costs, for whoever adds another cluster-wide mutator here by symmetry: the monitor IS
   * held across the Raft round trip, so every user create/update/drop on this node serialises for the
   * duration of consensus. It is affordable only because user administration is rare, and nothing on a request
   * hot path may be put inside this monitor.
   * <p>
   * <b>The monitor is per-NODE, so it is not what makes the payload safe.</b> Two nodes can each build a whole
   * user list from their own view at the same time, and the entry Raft orders second would silently revert the
   * first (issue #7509). What prevents that is the COMPARE-AND-SET: the fingerprint of the list this node read
   * rides along with the entry, the apply refuses to install a list whose fingerprint no longer matches the one
   * in force, and this loop then re-reads and resubmits - up to {@link #SECURITY_CAS_MAX_ATTEMPTS} times, after
   * which the caller is told the request changed nothing rather than that it succeeded.
   */
  public void createUserClusterWide(final JSONObject userConfiguration) {
    final String name = userConfiguration.getString("name");
    // Before the replication below: the entry it submits is applied by every peer, which does not check the name again
    UserNameCheck.requireStorableName(name);
    requireReadableDatabases(userConfiguration);

    final HAServerPlugin ha = server != null ? server.getHA() : null;
    if (ha == null) {
      createUser(userConfiguration);
      return;
    }

    for (int attempt = 1; ; attempt++) {
      final boolean applied;
      synchronized (this) {
        // ONE read of the volatile map: the payload and the precondition must describe the same document.
        final Map<String, ServerSecurityUser> current = this.users;
        if (current.containsKey(name))
          throw new UserAlreadyExistsException(name);

        applied = ha.replicateSecurityUsers(replicationPayloadWith(current, name, userConfiguration),
            usersFingerprintOf(current));
      }
      if (applied)
        return;
      awaitSupersededChange(ha, "create user '" + name + "'", "user list",
          ReplicatedSecurityFingerprintRepository.USERS, attempt);
    }
  }

  /**
   * Prepares the next attempt of a cluster-wide security mutation that lost the compare-and-set race, or fails it
   * once {@link #SECURITY_CAS_MAX_ATTEMPTS} have gone (issue #7509).
   * <p>
   * <b>Called OUTSIDE the monitor, deliberately.</b> The refusal verdict is the LEADER's, and this node may not
   * have applied the winning entry yet - it can be a follower, whose own apply lags the reply it got back - so
   * retrying immediately would rebuild the payload from the same stale view and lose again, burning the budget
   * without ever converging. {@link HAServerPlugin#awaitLocalApply()} waits for this node to catch up, bounded by
   * the quorum timeout. That wait must not happen inside {@code synchronized (this)}: the monitor is shared by
   * all seven cluster-wide mutators, so holding it across up to {@link #SECURITY_CAS_MAX_ATTEMPTS} such waits
   * would queue every unrelated user, group and token change on this node behind one caller's retry storm - a
   * far worse cost than the race it is recovering from, and it would make the surrounding javadoc's "held across
   * one Raft round trip" untrue.
   */
  private void awaitSupersededChange(final HAServerPlugin ha, final String what, final String document,
      final int attempt) {
    if (attempt >= SECURITY_CAS_MAX_ATTEMPTS)
      throw new ServerSecurityException("Could not " + what + " after " + SECURITY_CAS_MAX_ATTEMPTS
          + " attempts: the " + document + " keeps being changed concurrently on another node of the cluster. "
          + "Nothing was changed; retry the request");

    LogManager.instance().log(this, Level.INFO,
        "Retrying to %s: the %s changed on another node between this node's read and the apply (attempt %d of %d)",
        what, document, attempt, SECURITY_CAS_MAX_ATTEMPTS);
    ha.awaitLocalApply();
  }

  /**
   * {@link #awaitSupersededChange(HAServerPlugin, String, String, int)} for a document whose compare-and-set
   * precondition is the document in force on this node: the user list and the API-token document (issue #8430).
   * <p>
   * Such a precondition is refused by every node for as long as this node's copy differs from the last one the
   * cluster installed, because every node judges it against that installed fingerprint ({@link #isSuperseded}).
   * A copy changed locally - a hand edit or a restored backup of the file, loaded at restart or by the reload of
   * {@code server-users.jsonl}, and for tokens the legacy plaintext-to-hash migration such a file triggers - never
   * converges by itself, so every attempt is refused. Publishing that copy instead, as the group document does
   * since issue #8074, is deliberately NOT done for credentials: a node out of step with the cluster must not be
   * able to push its own user list or token set over everyone else's (issue #6808).
   * <p>
   * What changes is only what the caller is told once the attempts are spent. The generic message says the
   * document "keeps being changed concurrently on another node" and asks for a retry, which is false here and sends
   * the operator to retry a request that cannot succeed from this node. When this node's copy differs from the
   * installed one, the failure says so and names the ways out instead.
   * <p>
   * The comparison runs after one more {@link HAServerPlugin#awaitLocalApply()}, so an entry this node has not
   * applied yet is not mistaken for a local change. A node that has never installed a replicated copy of the
   * document has no cluster copy to differ from, and keeps the generic message.
   */
  private void awaitSupersededChange(final HAServerPlugin ha, final String what, final String document,
      final String documentKey, final int attempt) {
    if (attempt >= SECURITY_CAS_MAX_ATTEMPTS) {
      ha.awaitLocalApply();
      failIfChangedLocally(what, document, documentKey);
    }
    awaitSupersededChange(ha, what, document, attempt);
  }

  private void failIfChangedLocally(final String what, final String document, final String documentKey) {
    final String installed = replicatedFingerprints.get(documentKey);
    if (installed == null)
      return;

    final boolean users = ReplicatedSecurityFingerprintRepository.USERS.equals(documentKey);
    final String live = users ? usersFingerprint() : apiTokensFingerprint();
    if (installed.equals(live))
      return;

    final String fileName = users ? SecurityUserFileRepository.FILE_NAME : ApiTokenConfiguration.FILE_NAME;
    throw new ServerSecurityException(String.format(
        "Could not %s: this node's %s was changed locally and no longer matches the last one the cluster installed "
            + "(installed fingerprint %s, in force here %s) - a hand edit or a restored backup of '%s' loaded at "
            + "restart or by a reload%s. The cluster refuses a change built from a locally modified %s, so that "
            + "one node cannot overwrite everyone else's copy, and retrying from this node fails the same way. "
            + "Make the change through another node of the cluster, whose entry also replaces this node's local "
            + "copy, or restore '%s' to the cluster's version. Nothing was changed",
        what, document, installed, live, fileName, users ? "" : ", including the migration of legacy plaintext "
            + "tokens it triggers", document, fileName));
  }

  /**
   * Refuses a new user whose per-database group lists the permission evaluator cannot read (see {@link SecurityDefinitionCheck}).
   * Stored as it came, such a user answered every request that reached a database with an internal error, and an HA cluster
   * replicated it. Before the replication, like the name check: the entry is applied by every peer, which does not check it again.
   * <p>
   * Only for a user being created, whose whole document is the caller's. An update is checked where the caller's part of it
   * is still apart from the stored one ({@code ServerControlPlane.updateUser}): checked here, on the merged document, a
   * password change of a user whose stored grants predate the check would be refused for something the request did not send.
   */
  private static void requireReadableDatabases(final JSONObject userConfiguration) {
    if (!userConfiguration.has("databases"))
      return;
    final String problem = SecurityDefinitionCheck.userDatabasesProblem(userConfiguration.get("databases"));
    if (problem != null)
      throw new IllegalArgumentException(problem);
  }

  /**
   * Cluster-aware {@link #updateUser}. See {@link #createUserClusterWide} for why this exists; the payload is
   * built by replacing the named user in the current list rather than appending, so the replicated snapshot
   * carries exactly one entry per user.
   */
  public void updateUserClusterWide(final JSONObject userConfiguration) {
    final HAServerPlugin ha = server != null ? server.getHA() : null;
    if (ha == null) {
      // updateUser() itself revokes the principal's sessions when the password changed.
      updateUser(userConfiguration);
      return;
    }

    final String name = userConfiguration.getString("name");
    boolean passwordChanged;
    for (int attempt = 1; ; attempt++) {
      final boolean applied;
      synchronized (this) {
        final Map<String, ServerSecurityUser> current = this.users;
        final ServerSecurityUser previous = current.get(name);
        if (previous == null)
          throw new ServerSecurityException("User '" + name + "' not found");

        passwordChanged = !Objects.equals(previous.getPassword(), userConfiguration.getString("password", null));

        applied = ha.replicateSecurityUsers(replicationPayloadWith(current, name, userConfiguration),
            usersFingerprintOf(current));
      }
      if (applied)
        break;
      awaitSupersededChange(ha, "update user '" + name + "'", "user list",
          ReplicatedSecurityFingerprintRepository.USERS, attempt);
    }

    // Applying the replicated list already dropped this principal's LOGIN sessions on every node, this one
    // included. What that path cannot do is touch the transaction sessions: it runs on the Raft
    // state-machine apply thread, and cancelling a transaction session waits on the session lock for any
    // in-flight command. So the serving node closes that half here, outside the monitor - the same shape
    // dropUserClusterWide() uses, and with the same limitation: a peer's open transaction sessions for the
    // principal are left to their own idle timeout.
    if (passwordChanged)
      invalidateHttpSessions(name);
  }

  /**
   * Cluster-aware {@link #dropUser}. See {@link #createUserClusterWide}.
   *
   * @return true if the user existed and the removal was applied/replicated, false if there was no such user
   */
  public boolean dropUserClusterWide(final String userName) {
    refuseDroppingRoot(userName);

    final HAServerPlugin ha = server != null ? server.getHA() : null;
    if (ha == null)
      return dropUserLocally(userName);

    for (int attempt = 1; ; attempt++) {
      final boolean applied;
      synchronized (this) {
        final Map<String, ServerSecurityUser> current = this.users;
        if (!current.containsKey(userName))
          return false;

        applied = ha.replicateSecurityUsers(replicationPayloadWith(current, userName, null),
            usersFingerprintOf(current));
      }
      if (applied)
        break;
      awaitSupersededChange(ha, "drop user '" + userName + "'", "user list",
          ReplicatedSecurityFingerprintRepository.USERS, attempt);
    }

    // Same rationale (and the same OUTSIDE-the-monitor placement) as dropUser(): a recreated same-name
    // principal must not adopt the prior principal's still-open transaction session. Local only - the peers
    // apply the replicated user list on their state machine thread, which must never block on a session lock. The
    // statements first: the rollback of a session waits for the one running in it. The time of the removal is the one the
    // installation of the replicated list recorded: a later one would take in the work of a user created again since.
    final Removal removal = removedUsers.get(userName);
    if (removal != null)
      stopWorkOf(userName, removal.atNanos());
    invalidateHttpSessions(userName);
    return true;
  }

  /**
   * Refuses the drop of {@value ServerSecurityUser#ROOT_USER}, on every route that drops a user (issue #12813).
   * <p>
   * The server administrator is defined by that name ({@link ServerSecurityUser#isServerAdministrator(String)}): no other user
   * can run a server command, whatever its grants. So a server whose root is gone cannot be administered any more, and one where
   * root was the only user (the default) answers 401 on every protocol until the users file is edited by hand. {@code DELETE
   * /api/v1/server/users} always refused it; the {@code drop user} server command (HTTP and gRPC) and the openCypher
   * {@code DROP USER} did not, because the rule lived in that one handler instead of here, where they all meet.
   * <p>
   * An {@link IllegalArgumentException}, the caller's mistake on every protocol (HTTP 400), as the handler answered it.
   */
  private static void refuseDroppingRoot(final String userName) {
    if (ServerSecurityUser.ROOT_USER.equals(userName))
      throw new IllegalArgumentException("Cannot delete the root user");
  }

  /**
   * Invalidates every live HTTP session owned by the named principal: the transaction sessions (rolling back
   * their open transaction) <b>and</b> the {@code AU-} authentication sessions minted by
   * {@code POST /api/v1/login}. No-op when the HTTP server is not running (e.g. embedded use). Must be called
   * OUTSIDE the {@code ServerSecurity} monitor: it can block on a transaction session's in-flight command via
   * {@code cancel()}.
   * <p>
   * The authentication half matters because a login token carries its own authority: the bearer branch of
   * {@code AbstractServerHttpHandler} resolves the principal from the session, so a token minted before a
   * drop or a password change would otherwise keep authenticating until it idle-expired - up to 30 minutes
   * of credentials that the operator believes were revoked.
   */
  private void invalidateHttpSessions(final String userName) {
    final HttpServer httpServer = server != null ? server.getHttpServer() : null;
    if (httpServer != null) {
      httpServer.getSessionManager().removeSessionsForUser(userName);
      httpServer.getAuthSessionManager().removeSessionsForUser(userName);
    }
  }

  /**
   * Whether {@code name}, a user or an API token as its statements are listed, was removed from this node and does not exist
   * again. A name this node never knew is not a removed one. Asked for every statement: one lookup in a map that is empty on a
   * server that removed nobody.
   */
  public boolean isRemovedUser(final String name) {
    if (!removedUsers.containsKey(name))
      return false;
    return name.startsWith(UserNameCheck.RESERVED_NAME_PREFIX) ?
        apiTokenConfig.getTokenByName(name.substring(UserNameCheck.RESERVED_NAME_PREFIX.length())) == null :
        !users.containsKey(name);
  }

  /**
   * Remembers that {@code name} was removed. Called once the list without it is in force. Never blocks.
   *
   * @return the {@link System#nanoTime()} of the removal: {@link #isRemovedUser} covers the statements opened from then on, and
   * {@link #stopWorkOf} the ones opened before
   */
  private long rememberRemoval(final String name) {
    final long now = System.currentTimeMillis();
    if (removedUsers.size() >= REMOVED_USERS_KEPT)
      removedUsers.values().removeIf(removal -> now - removal.atMillis() > REMOVED_USER_MEMORY_MS);
    final Removal removal = new Removal(now, System.nanoTime());
    removedUsers.put(name, removal);
    return removal.atNanos();
  }

  /**
   * Asks everything {@code name} has running or queued on this node to stop: its statements, whatever protocol they came in on
   * and whether or not a client waits for them, and its background jobs. Does not wait for them to end. A statement or a job
   * opened after {@code removedAt} is left alone: it may belong to a user created since under the same name.
   */
  private void stopWorkOf(final String name, final long removedAt) {
    final RunningQueryRegistry registry = server != null ? server.getRunningQueries() : null;
    if (registry == null)
      return;
    // The jobs first: a run that ends because it is terminated must not find its job still scheduled to repeat
    final int jobs = PeriodicJobs.cancelJobsOf(registry, name, removedAt);
    final int statements = registry.terminateStatementsOf(name, removedAt);
    if (jobs > 0 || statements > 0)
      LogManager.instance().log(this, Level.INFO, "User '%s' was removed: %d running statements and %d background jobs asked to stop",
          name, statements, jobs);
  }

  /** {@link #stopWorkOf} on {@link #userRemovalExecutor}, for a thread that may not do it itself. Never blocks. */
  private void scheduleStopWorkOf(final List<String> names) {
    if (server == null || names.isEmpty())
      return;
    long removedAt = 0L;
    for (final String name : names)
      removedAt = rememberRemoval(name);
    final long last = removedAt;
    userRemovalExecutor.execute(() -> {
      for (final String name : names)
        try {
          stopWorkOf(name, last);
        } catch (final Exception e) {
          LogManager.instance().log(this, Level.SEVERE, "Error on stopping the statements of the removed user '%s'", e, name);
        }
    });
  }

  /** Load of {@link #userRemovalExecutor}, published as the {@code pool=security_user_removal} executor row. */
  public PoolStats getUserRemovalPoolStats() {
    return PoolMetrics.statsOf(userRemovalExecutor);
  }

  /**
   * Drops the authentication sessions of every principal that the replicated user list removed or whose
   * password it changed, and has the statements of the removed ones stopped by another thread.
   * Called on each peer after {@link #applyReplicatedUsers} has installed the new list,
   * so a cluster-wide drop or password change revokes the login tokens a peer had already issued rather than
   * leaving them valid until they idle-expire.
   * <p>
   * Of the sessions, only the authentication ones are touched here: unlike {@code HttpSessionManager.removeSessionsForUser},
   * {@code HttpAuthSessionManager.removeSessionsForUser} does no blocking work, so it is safe on the Raft
   * state-machine apply thread, which must never wait on a session lock.
   */
  private void invalidateAuthSessionsOfRevokedPrincipals(final Map<String, ServerSecurityUser> previousUsers,
      final Map<String, ServerSecurityUser> currentUsers) {
    final List<String> removed = new ArrayList<>();
    for (final String name : previousUsers.keySet())
      if (!currentUsers.containsKey(name))
        removed.add(name);
    scheduleStopWorkOf(removed);

    final HttpServer httpServer = server != null ? server.getHttpServer() : null;
    if (httpServer == null)
      return;

    for (final Map.Entry<String, ServerSecurityUser> entry : previousUsers.entrySet()) {
      final ServerSecurityUser current = currentUsers.get(entry.getKey());
      if (current == null || !Objects.equals(current.getPassword(), entry.getValue().getPassword()))
        httpServer.getAuthSessionManager().removeSessionsForUser(entry.getKey());
    }
  }

  @Override
  public Map<String, Object> getUserInfo(final String userName) {
    final ServerSecurityUser user = users.get(userName);
    if (user == null)
      return null;
    final Map<String, Object> info = new HashMap<>();
    info.put("name", user.getName());
    // Read-only: the set is the user's live authorization state, and this map reaches host code through
    // database.getSecurity() (issue #8405).
    info.put("databases", Collections.unmodifiableSet(user.getAuthorizedDatabases()));
    return info;
  }

  /**
   * The {@link SecurityManager} entry point reached by the openCypher {@code CREATE USER} admin command.
   * Cluster-aware for the same reason {@link #dropUser} is (issue #6808), and leader-only on an HA cluster: see
   * {@link #requireLeaderForSecurityManagerMutation}.
   */
  @Override
  public void createUser(final String name, final String password) {
    requireLeaderForSecurityManagerMutation("createUser");
    final String encodedPassword = encodePassword(password);
    final JSONObject config = new JSONObject();
    config.put("name", name);
    config.put("password", encodedPassword);
    config.put("databases", new JSONObject().put("*", new JSONArray().put("admin")));
    createUserClusterWide(config);
  }

  /**
   * The {@link SecurityManager} entry point reached by the openCypher {@code ALTER USER ... SET PASSWORD}
   * admin command. Routed through {@link #updateUserClusterWide} so the rotation reaches every peer (issue
   * #6808) and so a single place decides that a changed hash revokes the principal's live sessions. Leader-only on
   * an HA cluster: see {@link #requireLeaderForSecurityManagerMutation}.
   */
  @Override
  public void setUserPassword(final String userName, final String password) {
    // Before the lookup, so the answer does not depend on how far this node's copy of the user list lags.
    requireLeaderForSecurityManagerMutation("setUserPassword");
    final ServerSecurityUser user = users.get(userName);
    if (user == null)
      throw new ServerSecurityException("User '" + userName + "' not found");

    // A copy: updateUser() compares the previous user's stored hash against the new configuration's, so
    // mutating the live configuration in place would hide the very change it has to detect.
    final JSONObject updated = user.toJSON().copy();
    updated.put("password", encodePassword(password));
    updateUserClusterWide(updated);
  }

  /**
   * Refuses a {@link SecurityManager} user mutation on an HA node that is not the leader (issue #8370).
   * <p>
   * Every client route that mutates the user document reaches the leader since issue #8109: the REST routes and
   * {@code POST /api/v1/server} forward, the gRPC admin RPCs refuse off-leader, and openCypher
   * {@code CREATE/ALTER/DROP USER} reach these entry points only after {@code RaftReplicatedDatabase.command} has
   * forwarded the non-idempotent statement. What remained was host code running with the engine's privileges: a
   * Java trigger gets the real {@code database} object, so it can call {@code database.getSecurity().createUser(...)}, and
   * what an idempotent {@code SELECT} calls runs on a follower without any forward (a script reaches no member of the
   * {@link SecurityManager}, on any node). There the mutation was built from the follower's own, possibly lagging, view of
   * the user list and decided off the leader. The compare-and-set of #7509 kept that safe but not cheap: the stale
   * payload could be refused and retried, and deciding whether to attach the precondition could dial every peer
   * synchronously ({@code RaftHAPlugin.preconditionEveryPeerCanRead}) while this node's security monitor was held.
   * <p>
   * The refusal names the leader, like the gRPC {@code requireLeader} gate. Only these three entry points are
   * gated: the cluster-wide mutators ({@link #createUserClusterWide} and siblings) are what the forwarding routes
   * call on the leader, and the node-local ones ({@link #createUser(JSONObject)}, {@link #dropUserLocally}) are
   * deliberately per-node. A server with HA inactive is always allowed: there is no leader to be.
   */
  private void requireLeaderForSecurityManagerMutation(final String operation) {
    final HAServerPlugin ha = server != null ? server.getHA() : null;
    if (ha != null && !ha.isLeader())
      throw new ServerIsNotTheLeaderException("Security user mutation '" + operation
          + "' must run on the cluster leader and this server is not it: run it on the leader, or through a route that"
          + " forwards to it (the /api/v1/server/users REST routes, or openCypher CREATE/ALTER/DROP USER)",
          ha.getLeaderForRefusal(), true);
  }

  /**
   * Re-applies the current group configuration of {@code database} to every user that has already cached a
   * {@link ServerSecurityDatabaseUser} for it. Called after a schema change and after any group edit (REST
   * {@code POST}/{@code DELETE /api/v1/server/groups} and the {@code server-groups.json} reload watcher).
   * <p>
   * Delegates to {@link ServerSecurityUser#refreshDatabaseConfiguration} so BOTH permission maps are rebuilt:
   * refreshing only the per-type/per-bucket half left the database-level grants ({@code updateSchema},
   * {@code updateSecurity}, {@code updateDatabaseSettings}) and the {@code resultSetLimit}/{@code readTimeout}
   * quotas frozen at the values they had when the user first touched the database, so a revoked grant kept
   * working until restart (issue #6806).
   * <p>
   * It no longer calls {@code getDatabaseUser()}, which would <i>create</i> a cached entry for every user on
   * the server as a side effect. A user that has never touched this database has nothing to refresh: its
   * entry is built from the current configuration the first time it does.
   */
  @Override
  public void updateSchema(final DatabaseInternal database) {
    if (database == null)
      return;

    // The read and the publish are ONE critical section, and that is the whole point of the lock.
    //
    // Several threads refresh independently - the group file's watcher timer, ServerControlPlane on an HTTP or
    // gRPC admin request, LocalDatabase.open(), LocalSchema after a schema change, and now the replicated-apply
    // worker this class added for issue #7510. Reading the document outside a lock let the slower of two
    // refreshes publish the OLDER document last: a sweep that had read the previous definitions, preempted
    // mid-walk, would finish by writing them over a narrowed permission another thread had already published, and
    // the widened grant then stood until the next refresh. That is a lost update on an authorization decision
    // (CWE-863), and the comment that used to sit here - "the configuration cannot change under a single refresh"
    // - asserted the opposite of what the code did.
    //
    // Taken per DATABASE rather than around a whole sweep, so it never spans server.getDatabase(), which can open
    // one. A dedicated monitor and emphatically not this object's: saveGroupClusterWide holds the ServerSecurity
    // monitor across a Raft round trip, and putting a database open behind that round trip is exactly the kind of
    // coupling applyReplicatedGroups' invariant exists to prevent.
    synchronized (permissionsPublishLock) {
      // Resolved once for the whole sweep instead of once per user: the lookup merges the wildcard and the
      // per-database group objects, and under this lock it genuinely cannot change while the sweep publishes it.
      final JSONObject groupConfiguration = getDatabaseGroupsConfiguration(database.getName());

      for (final ServerSecurityUser user : users.values())
        user.refreshDatabaseConfiguration(database, groupConfiguration);
      for (final TokenUser tokenUser : tokenUsers.values())
        tokenUser.user().refreshDatabaseConfiguration(database, groupConfiguration);
    }
  }

  /**
   * Per-type permissions are keyed by type NAME, so a rename hands the type's records to whatever the configuration grants
   * under the new name: a user allowed to change the schema but denied a type could rename it out of its own restriction. The
   * rename is refused unless every group, and every API token, of the database grants the two names the same access. The way
   * to rename a restricted type is to give the new name the same access first.
   */
  @Override
  public void checkTypeRename(final DatabaseInternal database, final String oldName, final String newName) {
    final String grant = firstGrantResolvingDifferently(database.getName(), oldName, newName);
    if (grant != null)
      throw new SecurityException("Cannot rename type '" + oldName + "' to '" + newName + "' because " + grant
          + " grants the two names different access, and the records of the type would take the access of the new name. Give '"
          + newName + "' the same access as '" + oldName + "' in the security configuration first");
  }

  /**
   * Per-bucket permissions follow the type that owns the bucket, and a bucket of no type is restricted by none: detaching a
   * bucket of records from a type would open them to everybody. Refused unless every group, and every API token, of the
   * database grants the type every record access. Attaching a bucket is not checked here: ALTER TYPE asks for the caller's own
   * record grants on the type, both to attach and to detach.
   */
  @Override
  public void checkBucketDetach(final DatabaseInternal database, final String bucketName, final String typeName) {
    final String grant = firstGrantResolvingDifferently(database.getName(), typeName, null);
    if (grant != null)
      throw new SecurityException("Cannot detach the bucket '" + bucketName + "' from the type '" + typeName + "' because "
          + grant + " restricts the type, and a bucket of no type is restricted by none: its records would be open to every "
          + "user of the database. Move the records out of the bucket first, or lift the restriction");
  }

  /**
   * The first group, or API token, of {@code databaseName}'s configuration that grants the type names {@code first} and
   * {@code second} different access, described for a message, or null when none does. A null name stands for no type at all,
   * which every principal may access.
   */
  private String firstGrantResolvingDifferently(final String databaseName, final String first, final String second) {
    if (Objects.equals(first, second))
      return null;

    final JSONObject groups = getDatabaseGroupsConfiguration(databaseName);
    // WITH NO "*" GROUP A PRINCIPAL NO GROUP DECIDES FOR GETS NO ACCESS TO A TYPE, BUT EVERY ACCESS TO A BUCKET OF NO TYPE
    if (groups != null && !groups.has(SecurityManager.ANY) && (first == null) != (second == null))
      return "the default group (none is configured, which grants no access to a type)";
    if (groups != null)
      for (final String groupName : groups.keySet())
        if (groups.get(groupName) instanceof JSONObject group && !sameTypeAccess(group.getJSONObject("types", null), first,
            second))
          return "the security group '" + groupName + "'";

    if (apiTokenConfig != null)
      for (final JSONObject token : apiTokenConfig.listTokens()) {
        final String tokenDatabase = token.getString("database", null);
        if (!databaseName.equals(tokenDatabase) && !SecurityManager.ANY.equals(tokenDatabase))
          continue;
        // A TOKEN'S PERMISSIONS ARE ITS ONE GROUP, WITH NO DEFAULT GROUP BEHIND IT: A NAME IT DOES NOT DECIDE GETS NO ACCESS
        final JSONObject permissions = token.getJSONObject("permissions", null);
        final JSONObject types = permissions != null ? permissions.getJSONObject("types", null) : null;
        if (!typeAccessOrNone(types, first).equals(typeAccessOrNone(types, second))
            || !typePrivileges(types, first).equals(typePrivileges(types, second)))
          return "the API token '" + token.getString("name", "") + "'";
      }
    return null;
  }

  /**
   * Whether a group's {@code types} object grants the two names the same access. A group that decides neither name leaves
   * both to the next group or to the default one, the same under both names.
   */
  private static boolean sameTypeAccess(final JSONObject types, final String first, final String second) {
    if (first == null || second == null) {
      // NO TYPE IS EVERY ACCESS: THE GROUP MUST GRANT THE OTHER NAME EVERYTHING, OR LEAVE IT TO A DEFAULT THAT IS COMPARED TOO
      // A RULE THE TYPE CARRIES GOES WITH IT: A BUCKET OF NO TYPE HAS NONE
      final String named = first == null ? second : first;
      final Set<String> other = typeAccess(types, named);
      return other == null || other.equals(ALL_RECORD_ACCESS) && typePrivileges(types, named).isEmpty();
    }
    // THE RULES (conditional record reads, property reads) COUNT AS MUCH AS THE ACCESS: A NAME WITH THE SAME ACCESS AND NO RULES WOULD LIFT THEM
    return Objects.equals(typeAccess(types, first), typeAccess(types, second))
        && typePrivileges(types, first).equals(typePrivileges(types, second));
  }

  /**
   * The fine-grained {@code privileges} {@code types} attaches to {@code typeName} (its own entry, else the {@code "*"} entry), in a
   * form two of them compare by, or the empty string when there are none.
   */
  private static String typePrivileges(final JSONObject types, final String typeName) {
    if (types == null || typeName == null)
      return "";
    final JSONObject entry = types.has(typeName) ?
        types.getJSONObject(typeName) :
        types.has(SecurityManager.ANY) ? types.getJSONObject(SecurityManager.ANY) : null;
    final JSONArray privileges = entry != null ? entry.getJSONArray("privileges", null) : null;
    return privileges == null || privileges.length() == 0 ? "" : privileges.toString();
  }

  private static Set<String> typeAccessOrNone(final JSONObject types, final String typeName) {
    if (typeName == null)
      return ALL_RECORD_ACCESS;
    final Set<String> access = typeAccess(types, typeName);
    return access != null ? access : Set.of();
  }

  /**
   * The record access {@code types} grants {@code typeName}: its own entry, or the {@code "*"} entry, or null when the
   * object decides neither (or there is no object).
   */
  private static Set<String> typeAccess(final JSONObject types, final String typeName) {
    if (types == null)
      return null;
    final JSONObject entry = types.has(typeName) ?
        types.getJSONObject(typeName) :
        types.has(SecurityManager.ANY) ? types.getJSONObject(SecurityManager.ANY) : null;
    if (entry == null)
      return null;

    final Set<String> access = new HashSet<>();
    final JSONArray array = entry.getJSONArray("access", null);
    if (array != null)
      for (int i = 0; i < array.length(); i++)
        if (ALL_RECORD_ACCESS.contains(array.getString(i)))
          access.add(array.getString(i));
    return access;
  }

  /**
   * Instance method, not static: the rejection handler counts into {@link #permissionRefreshMetrics}, and a
   * coalesced hand-off is the one event in this path that used to leave no trace at all above FINE (issue #7529).
   */
  private ThreadPoolExecutor createPermissionsRefreshExecutor() {
    return new ThreadPoolExecutor(0, 1, 30L, TimeUnit.SECONDS, new ArrayBlockingQueue<>(1), r -> {
      final Thread thread = new Thread(r, "arcadedb-security-permissions-refresh");
      thread.setDaemon(true);
      return thread;
    }, (rejected, executor) -> {
      permissionRefreshMetrics.refreshCoalesced();
      LogManager.instance().log(ServerSecurity.class, Level.FINE,
          "A cached-permission refresh is already queued or the server is stopping; this one is coalesced into it");
    });
  }

  /**
   * A reading of the replicated-permission refresh counters (issue #7529).
   * <p>
   * The surfaces are {@code GET /api/v1/server?mode=cluster} under {@code ha.securityRefresh} and the
   * {@code arcadedb.ha.security.*} Micrometer meters {@code HAReplicationMetrics} binds, so an operator who has
   * narrowed a permission can check that every peer enforced it instead of having to trust that no WARNING was
   * logged anywhere.
   */
  public PermissionRefreshMetrics.Snapshot getPermissionRefreshStats() {
    return permissionRefreshMetrics.snapshot();
  }

  /**
   * Load of {@link #permissionsRefreshExecutor}, published as the {@code pool=security_refresh} executor row
   * (issue #7856). Its {@code tasks.coalesced} column is {@link PermissionRefreshMetrics.Snapshot#refreshesCoalesced},
   * the count this pool's rejection handler already keeps.
   */
  public PoolStats getPermissionsRefreshPoolStats() {
    return PoolMetrics.statsOf(permissionsRefreshExecutor);
  }

  /**
   * Hands {@link #refreshAllDatabasePermissions} to {@link #permissionsRefreshExecutor}, for callers that may not
   * block - the Raft state-machine apply thread above all (issue #7510).
   * <p>
   * Returns as soon as the task is queued. The group file's watcher is deliberately left in place as the safety
   * net behind it: if the worker is saturated, stopped, or the refresh throws, the node still converges on the
   * {@code arcadedb.server.reloadEvery} tick exactly as it did before.
   */
  private void scheduleDatabasePermissionsRefresh() {
    if (server == null)
      return;

    // Every hand-off is counted, taken or not: execute() runs the rejection handler on THIS thread and returns
    // normally, so the submit cannot tell them apart. The handler counts the refusals separately, and the
    // accepted ones are the difference (issue #7529).
    permissionRefreshMetrics.refreshRequested();
    permissionsRefreshExecutor.execute(this::runDatabasePermissionsRefresh);
  }

  /** The body run on {@link #permissionsRefreshExecutor}. */
  private void runDatabasePermissionsRefresh() {
    try {
      refreshAllDatabasePermissions();
    } catch (final Exception e) {
      // Nothing may escape the worker: a throw here is swallowed by the executor, and the node would then quietly
      // fall back to converging on the reload tick - the behaviour this executor exists to replace. It has to be
      // visible rather than silently reverted to.
      //
      // Exception and deliberately not Throwable: an Error is not a refresh that failed, it is a JVM that is no
      // longer able to run one, and logging it here as though the node had merely lost its fast path would be a
      // lie about the state of the process. Let it kill the worker and reach the default handler.
      permissionRefreshMetrics.sweepFailed();
      LogManager.instance().log(this, Level.SEVERE,
          "Error while refreshing the cached database permissions after a replicated group change; this node now "
              + "converges only on the '%s' reload tick", e, SecurityGroupFileRepository.FILE_NAME);
    }
  }

  /**
   * Re-derives the cached permissions of every database this server currently has open, from the group document
   * in force right now.
   * <p>
   * The body the {@code server-groups.json} watcher has always run, extracted so the HA apply path can run the
   * same thing instead of a second hand-written copy of it (issue #7510). It reads the current document rather
   * than a snapshot handed to it, which is what lets a queued refresh stand in for the ones coalesced behind it.
   * <p>
   * It opens no database (issue #16322). A name in the registry whose database is not open - closed under the
   * iteration by a {@code close database}, an idle close, a drop or a server stop, or closed and still registered
   * as a snapshot swap leaves it - is skipped, and counted neither as refreshed nor as a failure: its permissions
   * are derived from the document in force when it is opened, by {@code LocalDatabase.open()} or by the server
   * registering an instance it found open. Resolving the name through the loading lookup instead reopened the
   * database behind whoever had closed it, and dropped the mark of a {@code close database} with it.
   * <p>
   * Blocking, by nature: {@link #updateSchema} walks every user that has cached a
   * {@link ServerSecurityDatabaseUser} for each open database. Callers on a thread that may not block - the Raft
   * state-machine apply thread above all - must go through {@link #scheduleDatabasePermissionsRefresh()}.
   * <p>
   * Package-private: the two production callers are in this class and the only other caller is the test beside
   * it. The per-database refresh other packages need is {@link #updateSchema}, which is the {@code SecurityManager}
   * interface method.
   */
  void refreshAllDatabasePermissions() {
    if (server == null)
      return;

    long refreshed = 0;
    long failures = 0;

    for (final String databaseName : server.getDatabaseNames())
      try {
        final ServerDatabase database = openDatabaseOrNull(databaseName);
        if (database == null)
          continue;
        updateSchema(database);
        ++refreshed;
      } catch (final Exception e) {
        ++failures;
        // Guarded PER DATABASE, not once around the loop: one database that cannot be re-derived must cost that
        // database's refresh only. Aborting the sweep would leave every database after it in the iteration
        // waiting for the reload tick, which is the lag this method exists to remove.
        LogManager.instance().log(this, Level.WARNING,
            "Could not refresh the cached permissions of database '%s'; it converges on the '%s' reload tick, or "
                + "when it is next opened", e, databaseName, SecurityGroupFileRepository.FILE_NAME);
      }

    // Counted HERE rather than in the worker, so the number covers every source of a sweep - the replicated
    // apply, the server-groups.json watcher and an inline refresh - and an operator comparing it against
    // entriesApplied is comparing two numbers that mean the same thing on every node (issue #7529).
    permissionRefreshMetrics.sweepCompleted(refreshed, failures);
  }

  /**
   * The database registered under {@code databaseName} when it is open, null when it is not. Never opens one: the
   * lookup that does not load refuses a database that is not open, or one dropped meanwhile, with the exception
   * caught here.
   */
  private ServerDatabase openDatabaseOrNull(final String databaseName) {
    try {
      final ServerDatabase database = server.getDatabase(databaseName, false, false);
      return database != null && database.isOpen() ? database : null;
    } catch (final DatabaseNotAvailableException e) {
      return null;
    }
  }

  public String getEncodedHash(final String password, final String salt, final int iterations) {
    // Returns only the last part of whole encoded password
    final KeySpec keySpec = new PBEKeySpec(password.toCharArray(), salt.getBytes(StandardCharsets.UTF_8), iterations,
        PASSWORD_DIGEST_BITS);
    final SecretKey secret;
    try {
      secret = secretKeyFactory.generateSecret(keySpec);
    } catch (final InvalidKeySpecException e) {
      throw new ServerSecurityException("Error on generating security key", e);
    }

    final byte[] rawHash = secret.getEncoded();
    final byte[] hashBase64 = Base64.getEncoder().encode(rawHash);

    return new String(hashBase64, DatabaseFactory.getDefaultCharset());
  }

  protected String encodePassword(final String password, final String salt) {
    return this.encodePassword(password, salt, saltIteration);
  }

  public String encodePassword(final String userPassword) {
    return encodePassword(userPassword, ServerSecurity.generateRandomSalt());
  }

  /**
   * Hashes a random throwaway password with the configured iterations, and caches nothing: the code the first login of a
   * server runs - the JCE provider and its HMAC loop - is then loaded and compiled before a client waits on it (issue
   * #10218). Called by the background warm-up only.
   */
  public void warmUpPasswordHashing() {
    getEncodedHash(generateRandomSalt(), generateRandomSalt(), saltIteration);
  }

  public boolean passwordMatch(final String password, final String hashedPassword) {
    // hashedPassword consist of: ALGORITHM, ITERATIONS_NUMBER, SALT and
    // HASH; parts are joined with dollar character ("$")
    final String[] parts = hashedPassword.split("\\$");
    if (parts.length != 4)
      // wrong hash format
      return false;

    final int iterations;
    try {
      iterations = Integer.parseInt(parts[1]);
    } catch (final NumberFormatException e) {
      // malformed iteration count in the stored hash: treat as a non-match rather than throwing
      return false;
    }
    final String salt = parts[2];
    final String hash = encodePassword(password, salt, iterations);

    // Constant-time comparison to avoid leaking how many leading bytes matched via timing.
    return MessageDigest.isEqual(hash.getBytes(StandardCharsets.UTF_8), hashedPassword.getBytes(StandardCharsets.UTF_8));
  }

  protected static String generateRandomSalt() {
    final byte[] salt = new byte[SALT_SIZE];
    RANDOM.nextBytes(salt);
    return new String(Base64.getEncoder().encode(salt), DatabaseFactory.getDefaultCharset());
  }

  protected String encodePassword(final String password, final String salt, final int iterations) {
    // Key the cache on a SHA-256 digest of the plaintext+salt+iterations rather than the raw
    // password, so cleartext credentials are never retained as reachable map keys in the heap.
    final String cacheKey = saltCache != null ? saltCacheKey(password, salt, iterations) : null;

    if (cacheKey != null) {
      final String encoded = saltCache.get(cacheKey);
      if (encoded != null)
        // FOUND CACHED
        return encoded;
    }

    final String hash = getEncodedHash(password, salt, iterations);
    final String encoded = "%s$%d$%s$%s".formatted(algorithm, iterations, salt, hash);

    // CACHE IT
    if (cacheKey != null)
      saltCache.put(cacheKey, encoded);

    return encoded;
  }

  /**
   * Builds the salt-cache key as a SHA-256 hex digest of {@code password$salt$iterations}. The raw
   * password is never used as a key, so casual string-scanning of a heap/core dump or swap file
   * cannot recover plaintext credentials from the cache.
   * <p>
   * Residual risk (by design, not a defect): the salt and iteration count are also embedded in the
   * cached <em>value</em> (and the salt is not secret), so a full heap dump still lets an attacker
   * brute-force low-entropy passwords by computing one fast SHA-256 per guess. That is inherent to
   * caching a slow KDF under any recomputable-without-plaintext key; it is strictly better than the
   * previous plaintext-key exposure but weaker than the PBKDF2 hash it sits next to. Prefer
   * session-token auth for hot clients, and disable the cache
   * ({@code arcadedb.server.securitySaltCacheSize=0}) when even this residual exposure is
   * unacceptable.
   * <p>
   * The {@link MessageDigest} is held in a {@link ThreadLocal} to avoid a per-call
   * {@code getInstance} provider lookup on the Basic-auth hot path.
   */
  private static String saltCacheKey(final String password, final String salt, final int iterations) {
    // digest(byte[]) is a one-shot that resets the instance afterwards, so the reused ThreadLocal
    // digest is always clean at entry on this update-free path.
    final MessageDigest digest = SHA256_DIGEST.get();
    final byte[] hash = digest.digest((password + "$" + salt + "$" + iterations).getBytes(StandardCharsets.UTF_8));
    return HexFormat.of().formatHex(hash);
  }

  /**
   * Returns a snapshot of the current salt-cache keys, or an empty set when the cache is disabled.
   * Package-private: intended for tests that assert plaintext passwords are never retained as keys.
   */
  Set<String> getSaltCacheKeysSnapshot() {
    return saltCache != null ? saltCache.keys() : Set.of();
  }

  public List<JSONObject> usersToJSON() {
    final List<JSONObject> jsonl = new ArrayList<>(users.size());

    for (final ServerSecurityUser user : users.values())
      jsonl.add(user.toJSON());

    return jsonl;
  }

  public JSONObject groupsToJSON() {
    final JSONObject json = new JSONObject();

    // DATABASES TAKE FROM PREVIOUS CONFIGURATION
    json.put("databases", groupRepository.getGroups().getJSONObject("databases"));
    json.put("version", LATEST_VERSION);

    return json;
  }

  /**
   * Writes an explicit user list to {@code server-users.jsonl}, so a mutation can be persisted <i>before</i>
   * it is published to the in-memory map. Publishing first and saving after leaves the change authoritative
   * in memory while nothing reached the disk when the write fails - and the propagated failure then also
   * skips whatever the caller does afterwards (session invalidation, most importantly), so the mutation ends
   * up half-applied instead of not applied at all.
   * <p>
   * There is deliberately no form that serialises the live map: {@link #getUser} hands out the live user, so a caller
   * that mutated it and then saved "what is there" had already published the change, which is the order this method
   * exists to prevent (issue #10535). A caller that changes a user goes through {@link #createUser},
   * {@link #updateUser}, {@link #addDatabaseToUser} or {@link #dropUserLocally}, which all persist first. Package-private
   * for the tests that write a list they built themselves.
   */
  void saveUsers(final List<JSONObject> snapshot) {
    try {
      usersRepository.save(snapshot);
    } catch (final IOException e) {
      LogManager.instance()
          .log(this, Level.SEVERE, "Error on saving security configuration to file '%s'", e, SecurityUserFileRepository.FILE_NAME);
      // Propagate so an HTTP create/update/drop user request fails instead of falsely returning success
      // while nothing was persisted (the change would silently vanish on restart).
      throw new ServerSecurityException(
          "Error on saving security configuration to file '" + SecurityUserFileRepository.FILE_NAME + "'", e);
    }
  }

  /**
   * Returns the current user list with {@code name}'s entry replaced by {@code replacement}, appended when
   * the name is not present yet, or removed when {@code replacement} is {@code null}. Must be called while
   * holding this monitor.
   * <p>
   * The single place the create/update/drop shape is expressed, on both the local and the replicated path:
   * three hand-written copies of this loop is exactly how two of them ended up invalidating sessions and the
   * third not.
   */
  private List<JSONObject> snapshotWith(final String name, final JSONObject replacement) {
    return snapshotWith(this.users, name, replacement);
  }

  /**
   * {@link #snapshotWith(String, JSONObject)} against an explicit snapshot of the user map.
   * <p>
   * The overload exists because {@code users} is a volatile reference that {@link #applyReplicatedUsers(String)}
   * swaps <b>without</b> taking this monitor - it must not, or it would deadlock with a submitter blocked on the
   * very entry it is applying. A cluster-wide mutator that read the field once to build its payload and again to
   * fingerprint its precondition could therefore be handed two DIFFERENT documents, and would then submit a
   * payload built from the old one under a precondition describing the new one - a compare-and-set that passes
   * over a change it is about to revert, which is issue #7509 reopened on a narrower window. Every such caller
   * reads the field exactly once and derives both halves from that one snapshot.
   */
  private static List<JSONObject> snapshotWith(final Map<String, ServerSecurityUser> users, final String name,
      final JSONObject replacement) {
    final List<JSONObject> snapshot = new ArrayList<>(users.size() + 1);
    boolean found = false;
    for (final ServerSecurityUser user : users.values()) {
      if (name.equals(user.getName())) {
        found = true;
        if (replacement != null)
          snapshot.add(replacement);
      } else
        snapshot.add(user.toJSON());
    }
    if (!found && replacement != null)
      snapshot.add(replacement);
    return snapshot;
  }

  /**
   * The same list as {@link #snapshotWith}, as the JSON array {@code HAServerPlugin.replicateSecurityUsers}
   * takes. Must be called while holding this monitor, so the read-compute-submit sequence is serialised
   * against any other user mutation on this node.
   */
  private String replicationPayloadWith(final Map<String, ServerSecurityUser> users, final String name,
      final JSONObject replacement) {
    final JSONArray array = new JSONArray();
    for (final JSONObject entry : snapshotWith(users, name, replacement))
      array.put(entry);
    return array.toString();
  }

  /** The user list of {@code users} in the shape {@link #getUsersJsonPayload} produces for the live map. */
  private static String usersJsonOf(final Map<String, ServerSecurityUser> users) {
    return usersArrayOf(users).toString();
  }

  private static JSONArray usersArrayOf(final Map<String, ServerSecurityUser> users) {
    final JSONArray array = new JSONArray();
    for (final ServerSecurityUser user : users.values())
      array.put(user.toJSON());
    return array;
  }

  /**
   * Returns the current users list as a JSON array string, suitable for HA
   * replication via {@code HAServerPlugin.replicateSecurityUsers}. The output is
   * the canonical representation of the in-memory users map.
   * <p>
   * Intentionally NOT {@code synchronized}: callers on the HTTP handler side use
   * {@code synchronized(server.getSecurity())} to serialise read-compute-submit
   * sequences. The state machine apply thread (which calls {@link #applyReplicatedUsers})
   * must NOT touch that monitor or it would deadlock with a handler thread waiting
   * for {@code submitAndWait} to complete.
   */
  public String getUsersJsonPayload() {
    final JSONArray array = new JSONArray();
    for (final JSONObject userJson : usersToJSON())
      array.put(userJson);
    return array.toString();
  }

  /**
   * Applies a replicated users payload: writes it to {@code server-users.jsonl}
   * and populates the in-memory users map directly from the payload.
   * Called from the Raft state machine on every peer when a SECURITY_USERS_ENTRY
   * is applied.
   * <p>
   * A failure to WRITE the file does not abandon the apply: the new list is published in memory first and the
   * failure is thrown at the end (issue #7137). Returning early would leave this node authenticating against
   * the previous list, so a revoked account or a changed password would keep working here for as long as the
   * config volume stays full or read-only - the opposite of what a security entry is for.
   * <p>
   * <b>That ordering is a contract, not an implementation detail.</b> {@code ArcadeStateMachine.applySecurityUsers
   * Entry} converts every exception out of this method into a non-halting {@code ReplicationException}, and it may
   * only do so because everything that can throw here either runs BEFORE any mutation (the parse) or AFTER the
   * in-memory swap has already published the authoritative list. A step added between those two points - or a
   * reshuffle that moves the publish later - would silently turn a real divergence into "the fail-safe case" at
   * that call site. Keep new work outside that window, or revisit the caller.
   * <p>
   * The in-memory map is built from the Raft payload rather than re-reading from
   * disk. In multi-server test setups (and potentially in embedded deployments),
   * multiple in-process servers may share the same config directory. Reading from
   * the file after writing would race with concurrent writes from other servers'
   * state machine threads, causing a server to load another server's (possibly
   * earlier) snapshot and permanently lose users.
   * <p>
   * <b>INVARIANT: this method must never take the {@code ServerSecurity} monitor, and must never block.</b>
   * It runs on the Raft state-machine apply thread, and {@link #createUserClusterWide},
   * {@link #updateUserClusterWide} and {@link #dropUserClusterWide} all hold that monitor while blocked in
   * {@code ha.replicateSecurityUsers(...)} waiting for the very entry this method applies. Adding
   * {@code synchronized} here - or calling anything that waits, such as
   * {@code HttpSessionManager.removeSessionsForUser}, whose {@code cancel()} waits on a session lock for an
   * in-flight command - deadlocks the cluster's user administration, silently and only under load. Raft
   * state-machine apply is single-threaded per group, so there is no internal contention to protect against
   * anyway. {@link #invalidateAuthSessionsOfRevokedPrincipals} is called below precisely because it is the
   * half of the revocation that does no blocking work.
   */
  public void applyReplicatedUsers(final String usersJsonArray) {
    final JSONArray array = new JSONArray(usersJsonArray);
    final List<JSONObject> list = new ArrayList<>(array.length());
    for (int i = 0; i < array.length(); i++)
      list.add(array.getJSONObject(i));

    // Save and swap are ONE step against a local user change (issue #10481): see usersFileLock. Released before anything that can
    // wait.
    final Exception persistFailure;
    final Map<String, ServerSecurityUser> previousUsers;
    final Map<String, ServerSecurityUser> newUsers;
    synchronized (usersFileLock) {
      // What this swap replaces, read under the lock: a local change made since the payload was parsed is part of it
      previousUsers = this.users;

      // Build the in-memory map from the authoritative Raft payload, not from the file, BEFORE the file is
      // written: constructing a ServerSecurityUser can reject a malformed entry, and a payload that cannot be
      // turned into users must leave both the file and this node's users untouched rather than persisting a
      // snapshot the node itself could not load. Everything that can throw therefore still happens before any
      // mutation, which is the ordering ArcadeStateMachine relies on (see the note above).
      newUsers = toUsers(list, previousUsers);

      // A local persistence failure is captured, not thrown, and reported only AFTER the swap below (issue
      // #7137). Returning early here would leave this node authenticating against the PREVIOUS user list - so a
      // password the operator has just changed, or an account they have just dropped, would keep working here for
      // as long as the volume stays full or read-only. The entry is valid and reached a quorum; the only thing
      // that failed is writing it down, so the revocation takes effect now and what is outstanding is durability.
      //
      // Durability is recovered by the Raft log since issue #7752: the failure is recorded for
      // isReplicatedDocumentDurable, and the HA layer keeps this entry out of every snapshot checkpoint until the list
      // reaches the disk - written again by retryReplicatedSecurityPersistence, or by a later entry - so a restart
      // replays it rather than reloading the stale file with nothing left to replay.
      persistFailure = trySaveUsers(list);
      trackReplicatedPersistence(ReplicatedSecurityFingerprintRepository.USERS, persistFailure);
      if (persistFailure != null)
        // Logged here, at the point of capture, and not only where it is thrown below: the throw is the LAST
        // statement, so anything between - today invalidateAuthSessionsOfRevokedPrincipals - that throws would
        // propagate instead and take this failure with it. Only one exception can leave a method.
        LogManager.instance().log(this, Level.SEVERE,
            "Could not write the replicated user list to '%s'. The new list IS in effect on this node from now on; "
                + "what failed is making it durable", persistFailure, SecurityUserFileRepository.FILE_NAME);

      if (beforeReplicatedUsersSwap != null)
        beforeReplicatedUsersSwap.run();

      // Published in a single atomic reference swap so concurrent readers never observe an empty/torn window.
      this.users = newUsers;

      // From here on this node's user list IS the cluster's, so the compare-and-set of issue #7509 can judge an
      // entry against it (issue #7693). Recorded BEFORE the persistence failure is reported below, for the same
      // reason the swap happens before it: the list is in force on this node whether or not it reached disk. And
      // if it did NOT reach disk, the restart reads the previous file, whose fingerprint no longer matches what is
      // recorded here - so that node correctly goes back to "cannot judge" rather than judging with a stale list.
      replicatedFingerprints.record(ReplicatedSecurityFingerprintRepository.USERS, usersFingerprint());
    }

    // A peer applying a replicated drop or password change must also revoke the login tokens it had already
    // issued to that principal, or the credentials the operator revoked keep working on this node until the
    // token idle-expires. Non-blocking, so it is safe on the state-machine apply thread.
    invalidateAuthSessionsOfRevokedPrincipals(previousUsers, newUsers);

    // Reported last, so the caller learns the list did not reach disk while this node is already enforcing it.
    // On the Raft apply path this fails the entry without halting the node (issue #7137).
    if (persistFailure != null)
      throw new ReplicatedUsersPersistenceException("Replicated users applied in memory but could NOT be persisted to '"
          + SecurityUserFileRepository.FILE_NAME + "'; this node enforces the new list now, and the entry stays in the "
          + "Raft log for a restart to replay until the list reaches the disk", persistFailure);
  }

  /**
   * {@link #applyReplicatedUsers(String)} with the compare-and-set precondition the entry carried (issue #7509):
   * when {@code expectedFingerprint} is not null and no longer matches the user list in force, the payload was
   * built from a view the cluster has already moved past and is NOT installed.
   * <p>
   * The refusal is deterministic - the payload, the precondition and the state they are compared against are all
   * replicated, and Raft applies entries in one order on every node - so every node refuses the same entry and
   * none of them diverges. The submitter learns about it from the reply
   * {@code ArcadeStateMachine.applyTransaction} sends back, and retries against the current document.
   * <p>
   * The install itself stays in {@link #applyReplicatedUsers(String)} rather than being inlined here: that is
   * the method the fault-injection fixtures of issues #7137, #7227 and #7252 override, and moving the body would
   * make three regression tests pass against a path they no longer exercise.
   *
   * @return true when the list was installed, false when the precondition no longer held
   */
  public boolean applyReplicatedUsers(final String usersJsonArray, final String expectedFingerprint) {
    if (isSuperseded("user list", ReplicatedSecurityFingerprintRepository.USERS, expectedFingerprint,
        usersFingerprint()))
      return false;

    applyReplicatedUsers(usersJsonArray);
    return true;
  }

  /**
   * Whether a replicated security entry must be refused because the document it was built from is no longer the
   * one the cluster installed (issue #7509). A null {@code expected} is an unconditional install - a seed, or an
   * entry from a node that predates the precondition - and is never refused.
   * <p>
   * <b>The decision has to be identical on every node</b> (issue #7693), or it does not prevent a lost update, it
   * manufactures a divergence: the entry installs on the nodes that accept it and not on the ones that refuse, and
   * the same credentials then resolve differently depending on which node answers. So it is made from two values
   * that are the same everywhere and nowhere else:
   * <ul>
   * <li>{@code expected}, which rides in the replicated entry;</li>
   * <li>the fingerprint of the last replicated document this node INSTALLED, held in
   * {@link ReplicatedSecurityFingerprintRepository}. Every node installs the same payloads in the same order, so
   * they all hold the same value - and it survives a restart, because it is on disk.</li>
   * </ul>
   * Neither is the document currently in force, and that is the point. Comparing against the LIVE document was the
   * defect #7693 reports and, in its second form, what the code review and CodeRabbit both caught on PR #7748:
   * <ul>
   * <li>before the first replicated entry the live documents differ by construction - each node bootstraps its own
   * {@code root} with an independently salted password hash, so three nodes of a statically configured cluster (one
   * that never ran the {@code addPeer} / {@code connect cluster} seed) hold three different user documents. The
   * first {@code create user} matched only on the submitter and was refused by the other two: the user appeared on
   * one node and the cluster never converged;</li>
   * <li>after it, a node whose file has drifted locally - hand-edited, restored from a backup, or written by a
   * {@code loadUsers()} reload - would answer differently from its peers about an entry both can read perfectly
   * well, which puts the divergence back on a node that is merely out of date rather than mid-race.</li>
   * </ul>
   * With no recorded fingerprint there is nothing to compare, and the entry installs. That is uniform too, because
   * a cluster that has never replicated a document of this kind has no node with one.
   * <p>
   * The cost of taking the recorded fingerprint as the baseline is that a node whose live document has drifted
   * cannot get a change of its own accepted: it submits the fingerprint of what it holds, every node compares that
   * with what the cluster installed, and the retry loop in {@code createUserClusterWide} and its siblings fails
   * loudly after {@link #SECURITY_CAS_MAX_ATTEMPTS}, naming the local change (issue #8430). That is the right
   * failure for the user list and the API-token document. A node out of step with the cluster must not be able to
   * push its own copy over everyone else's, which is the whole of issue #6808. The group document takes the other
   * side of that trade, because its local changes come from supported operations (issue #8074).
   *
   * @param current the document in force, used only to make the log line diagnosable - never to decide
   */
  private boolean isSuperseded(final String document, final String documentKey, final String expected,
      final String current) {
    if (expected == null)
      return false;

    final String replicated = replicatedFingerprints.get(documentKey);
    if (replicated == null) {
      if (!expected.equals(current))
        LogManager.instance().log(this, Level.INFO,
            "Installing a replicated %s whose precondition does not match this node's own document (expected "
                + "fingerprint %s, current %s). This node has never installed a replicated %s, so what it holds is "
                + "its own bootstrap rather than the cluster's and there is nothing to compare against: refusing "
                + "here while another node accepts would diverge the cluster's security state (issue #7693). The "
                + "concurrency check of issue #7509 engages from this entry on",
            document, expected, current, document);
      return false;
    }

    if (expected.equals(replicated))
      return false;

    LogManager.instance().log(this, Level.WARNING,
        "Refusing a replicated %s: it was built from a document that is no longer the one the cluster installed "
            + "(expected fingerprint %s, last replicated %s, currently in force %s). Installing it would revert a "
            + "change this node has already applied; the node that submitted it retries against the current document",
        document, expected, replicated, current);
    return true;
  }

  /**
   * Whether what this node enforces for the replicated {@code documentKey} - one of the
   * {@link ReplicatedSecurityFingerprintRepository} keys - would survive a restart: the document itself and the
   * record that the cluster installed it are both on disk (issue #7752).
   * <p>
   * The HA layer asks after every security entry it applies, and keeps an entry whose effects are not durable out of
   * every snapshot checkpoint, so a restart replays it from the Raft log instead of reading back a document, or a
   * compare-and-set baseline, that the cluster has moved past. Free of this object's monitor and of the filesystem.
   */
  public boolean isReplicatedDocumentDurable(final String documentKey) {
    return !unpersistedReplicatedDocuments.contains(documentKey) && replicatedFingerprints.isDurable(documentKey);
  }

  /**
   * How many of the three replicated documents {@link #isReplicatedDocumentDurable} answers false for: under HA, the
   * number of document kinds currently keeping a Raft entry out of every snapshot checkpoint (issue #7752). Published as
   * {@code arcadedb.ha.security.documents_not_durable}, so an operator sees the Raft log being retained before the disk
   * does.
   */
  public int countReplicatedDocumentsNotDurable() {
    int count = 0;
    if (!isReplicatedDocumentDurable(ReplicatedSecurityFingerprintRepository.USERS))
      ++count;
    if (!isReplicatedDocumentDurable(ReplicatedSecurityFingerprintRepository.GROUPS))
      ++count;
    if (!isReplicatedDocumentDurable(ReplicatedSecurityFingerprintRepository.API_TOKENS))
      ++count;
    return count;
  }

  /**
   * Writes again, from what is in force, every replicated document and fingerprint record whose last write failed
   * (issue #7752), so a configuration volume that has become writable again stops pinning the Raft log without
   * waiting for the next security change. Writes nothing when everything is already durable.
   * <p>
   * Same thread contract as {@link #applyReplicatedUsers(String)}: called on the Raft apply thread only, and never
   * takes this object's monitor. Writing what is in force is what the entries that installed it would write on a
   * replay, because each of them carries the whole document.
   *
   * @return true when every replicated document and record is durable afterwards
   */
  public boolean retryReplicatedSecurityPersistence() {
    if (unpersistedReplicatedDocuments.contains(ReplicatedSecurityFingerprintRepository.USERS))
      // What is in force is read and written under the lock, or a local change could be saved in between and then overwritten with the
      // list it was made on (issue #10481)
      synchronized (usersFileLock) {
        trackReplicatedPersistence(ReplicatedSecurityFingerprintRepository.USERS, trySaveUsers(usersToJSON()));
      }
    if (unpersistedReplicatedDocuments.contains(ReplicatedSecurityFingerprintRepository.GROUPS))
      trackReplicatedPersistence(ReplicatedSecurityFingerprintRepository.GROUPS, groupRepository.persistCurrent());
    if (unpersistedReplicatedDocuments.contains(ReplicatedSecurityFingerprintRepository.API_TOKENS))
      trackReplicatedPersistence(ReplicatedSecurityFingerprintRepository.API_TOKENS, apiTokenConfig.persistCurrent());
    return replicatedFingerprints.flush() && unpersistedReplicatedDocuments.isEmpty();
  }

  private void trackReplicatedPersistence(final String documentKey, final Exception persistFailure) {
    if (persistFailure == null)
      unpersistedReplicatedDocuments.remove(documentKey);
    else
      unpersistedReplicatedDocuments.add(documentKey);
  }

  /**
   * The compare-and-set fingerprint of the user list currently in force (issue #7509). Non-blocking and free of
   * the {@code ServerSecurity} monitor, so the Raft apply thread may call it.
   */
  public String usersFingerprint() {
    return SecurityDocumentFingerprint.of(getUsersJsonPayload());
  }

  /**
   * {@link #usersFingerprint()} of an explicit snapshot, so a submitter can fingerprint the very map its payload
   * was built from. See {@link #snapshotWith(Map, String, JSONObject)} for why reading the volatile field twice
   * is not the same thing.
   */
  private static String usersFingerprintOf(final Map<String, ServerSecurityUser> users) {
    return SecurityDocumentFingerprint.of(usersJsonOf(users));
  }

  /**
   * The group document in the shape {@link #getGroupsJsonPayload} produces, built from an explicit read of the
   * repository's current document rather than from a second one. Same reason as
   * {@link #snapshotWith(Map, String, JSONObject)}: the repository publishes a new document by swapping a
   * volatile reference, which the group apply does without this monitor.
   */
  private static String groupsJsonOf(final JSONObject currentGroups) {
    return new JSONObject()
        .put("databases", currentGroups.getJSONObject("databases"))
        .put("version", LATEST_VERSION)
        .toString();
  }

  /**
   * The compare-and-set precondition a cluster-wide group change carries: the fingerprint of the last group document
   * the CLUSTER installed on this node, not of the document in force here (issue #8074).
   * <p>
   * The two differ whenever the group document has changed node-locally since the last replicated entry, and two
   * supported paths do exactly that without going through the replicated log: the v1 to v2 migration
   * {@link SecurityGroupFileRepository} runs when it loads a v1 file - at restart, or when its watcher re-reads a
   * v1 document an older node replicated - and the hot reload of a hand-edited {@code server-groups.json}. Every
   * node judges an entry against the fingerprint IT recorded at install ({@link #isSuperseded}, issue #7693), so a
   * precondition built from the drifted live document matched no node: every node refused the entry, the retry
   * rebuilt it from the same document, and group administration from that node failed until another node happened
   * to change a group. After the migration every node drifts the same way, so it failed from every node at once.
   * The API-token document had the same defect through expiry (issue #7601).
   * <p>
   * What the precondition must say is "I have applied every group entry up to this one", and the recorded
   * fingerprint says precisely that: a node that missed an entry still holds an older one, so the lost-update
   * protection of issue #7509 is unchanged - that node is refused and retries once it has caught up. What changes
   * is only that local drift no longer counts as having missed an entry.
   * <p>
   * <b>The consequence, which is deliberate:</b> the payload is still built from the document in force here, so
   * the local difference travels with this change to every node. For the migration that is the point - the cluster
   * moves to the migrated document together, in one entry. For a hot reload it publishes the operator's local edit,
   * which is what every whole-document group entry has done since issue #7373 (a change from ANOTHER node likewise
   * installs over this node's edit). It is logged, so it is never silent.
   * <p>
   * <b>Read order.</b> The caller reads {@code installed} BEFORE {@code current}. The apply publishes the document
   * first and records its fingerprint second, so a recorded fingerprint seen here implies its document is already
   * published: {@code current} is then that document or a newer one. A newer one only makes the precondition older
   * than the payload's base, which every node refuses and the loop retries. The opposite order could pair an OLDER
   * document with a NEWER fingerprint, and that entry would be accepted and revert the change in between.
   * <p>
   * With nothing recorded - this node has never installed a replicated group document - there is no cluster view to
   * name, and the live fingerprint is sent as before; a peer with nothing recorded installs regardless.
   */
  private String groupsPrecondition(final String installed, final JSONObject current) {
    final String live = SecurityDocumentFingerprint.of(groupsJsonOf(current));
    if (installed == null)
      return live;

    if (!installed.equals(live))
      LogManager.instance().log(this, Level.WARNING,
          "This node's group document differs from the last one the cluster installed (installed fingerprint %s, "
              + "in force here %s): it was changed locally - by a reload of '%s', by the v1 to v2 migration, or by the "
              + "default document that replaces an unreadable file. This "
              + "group change is submitted as the whole document in force here, so that local difference now "
              + "reaches every node of the cluster (issue #8074)",
          installed, live, SecurityGroupFileRepository.FILE_NAME);
    return installed;
  }

  /** The compare-and-set fingerprint of the group document currently in force (issue #7509). */
  public String groupsFingerprint() {
    return SecurityDocumentFingerprint.of(getGroupsJsonPayload());
  }

  /** The compare-and-set fingerprint of the API-token document currently in force (issue #7509). */
  public String apiTokensFingerprint() {
    return SecurityDocumentFingerprint.of(getApiTokensJsonPayload());
  }

  /**
   * Writes the users file, returning the failure instead of throwing it so the caller can finish applying the
   * list before reporting (issue #7137). Inlining the try/catch at the call site would force a non-final local:
   * javac treats every statement in a {@code try} as able to throw, so an assignment made after the call is
   * still "possibly assigned" at the {@code catch}.
   */
  private Exception trySaveUsers(final List<JSONObject> list) {
    try {
      usersRepository.save(list);
      return null;
    } catch (final Exception e) {
      // Exception, not IOException: an unchecked failure out of save() would otherwise propagate from here
      // BEFORE the in-memory swap below, which is precisely the #7137 hazard - this node would go on
      // authenticating against the previous list while the caller logged that it had stayed up safely.
      //
      // The cost of the breadth is that a genuine bug inside save() is classified the same as a full disk. That
      // is accepted deliberately here, and it does not hide: the only caller logs every one of these at SEVERE
      // with the cause attached (ArcadeStateMachine.applySecurityUsersEntry), which is the visibility the
      // similarly-widened catches in RaftHAServer had to add a log-level bump to get.
      //
      // Both callers publish the list whether or not it was written (the replicated install, and the #7752 retry of what
      // is already in force), so the file is now OLDER than the users in force (issue #10451): see UsersPolicy.refusal().
      usersRepository.markDiskBehind();
      return e;
    }
  }

  public void saveGroups() {
    try {
      groupRepository.save(groupsToJSON());
    } catch (final IOException e) {
      LogManager.instance()
          .log(this, Level.SEVERE, "Error on saving security configuration to file '%s'", e, SecurityGroupFileRepository.FILE_NAME);
    }
  }

  /**
   * Saves a group on THIS node only, with no replication. The local half of {@link #saveGroupClusterWide};
   * every caller that is not that method wants the cluster-aware one instead (issue #7373).
   */
  public synchronized void saveGroup(final String database, final String name, final JSONObject groupConfig) {
    if (groupConfig == null)
      // Same guard as saveGroupClusterWide(): groupsDocumentWith() reads a null replacement as a removal, so a
      // null here would quietly turn a save into a delete. deleteGroup() is the method for that.
      throw new IllegalArgumentException("Group configuration is required; use deleteGroup() to remove a group");

    persistGroups(groupsDocumentWith(database, name, groupConfig));
  }

  /**
   * Deletes a group on THIS node only, with no replication. The local half of
   * {@link #deleteGroupClusterWide} (issue #7373).
   */
  public synchronized boolean deleteGroup(final String database, final String name) {
    final JSONObject root = groupsDocumentWith(database, name, null);
    if (root == null)
      return false;
    persistGroups(root);
    return true;
  }

  /**
   * Returns the whole group document with {@code name} under {@code database} replaced by {@code groupConfig},
   * or removed when {@code groupConfig} is {@code null}; {@code null} when a removal found nothing to remove.
   * Does not mutate anything.
   * <p>
   * The single place the save/delete shape is expressed, on both the local and the replicated path - the same
   * reason {@link #snapshotWith} exists for users: two hand-written copies of this walk are how the local and
   * the replicated document end up differing in a corner nobody exercises.
   */
  private JSONObject groupsDocumentWith(final String database, final String name, final JSONObject groupConfig) {
    return groupsDocumentWith(groupRepository.getGroups(), database, name, groupConfig);
  }

  /**
   * {@link #groupsDocumentWith(String, String, JSONObject)} against an explicit read of the current group
   * document, so a cluster-wide mutator can fingerprint the same read its payload is derived from
   * (issue #7509). See {@link #snapshotWith(Map, String, JSONObject)}.
   */
  private static JSONObject groupsDocumentWith(final JSONObject currentGroups, final String database,
      final String name, final JSONObject groupConfig) {
    final JSONObject root = currentGroups.copy();
    final JSONObject databases = root.getJSONObject("databases");

    if (groupConfig == null) {
      if (!databases.has(database))
        return null;

      final JSONObject dbEntry = databases.getJSONObject(database);
      if (!dbEntry.has("groups"))
        return null;

      final JSONObject groups = dbEntry.getJSONObject("groups");
      if (!groups.has(name))
        return null;

      groups.remove(name);
    } else {
      if (!databases.has(database))
        databases.put(database, new JSONObject().put("groups", new JSONObject()));

      final JSONObject dbEntry = databases.getJSONObject(database);
      if (!dbEntry.has("groups"))
        dbEntry.put("groups", new JSONObject());

      dbEntry.getJSONObject("groups").put(name, groupConfig);
    }

    root.put("version", LATEST_VERSION);
    return root;
  }

  private void persistGroups(final JSONObject root) {
    try {
      groupRepository.save(root);
    } catch (final IOException e) {
      throw new ServerSecurityException("Error saving group configuration", e);
    }
  }

  /**
   * Cluster-aware {@link #saveGroup}: submits the resulting group document as a Raft entry when the server is
   * part of an HA cluster, so every peer applies it, and falls back to the local mutation when it is not.
   * <p>
   * Groups were node-local while users were replicated (issue #7373). A user document IS replicated, so the same
   * credentials authenticated everywhere but resolved to a group that existed on one node only - the same
   * principal getting different authorization depending on which node the load balancer picked.
   * <p>
   * The {@code synchronized} block and its cost are exactly those of {@link #createUserClusterWide}, and so is
   * the compare-and-set retry around it (issue #7509): the monitor serialises this node's own group changes,
   * while the fingerprint carried with the entry is what stops a group change committed on ANOTHER node from
   * being reverted. Holding the monitor across the Raft round trip is affordable only because group
   * administration is rare; nothing on a request hot path may be put inside it, and
   * {@link #applyReplicatedGroups(String)} - which unblocks the submit - must never take it.
   */
  public void saveGroupClusterWide(final String database, final String name, final JSONObject groupConfig) {
    if (groupConfig == null)
      // groupsDocumentWith() reads a null replacement as "remove this group", so a null here would quietly turn
      // a save into a delete. Deleting is deleteGroupClusterWide()'s job, and it reports "no such group".
      throw new IllegalArgumentException("Group configuration is required; use deleteGroupClusterWide() to remove a group");

    final HAServerPlugin ha = server != null ? server.getHA() : null;
    if (ha == null) {
      saveGroup(database, name, groupConfig);
      return;
    }

    for (int attempt = 1; ; attempt++) {
      final boolean applied;
      synchronized (this) {
        // The installed fingerprint BEFORE the document, then ONE read of the document for the payload: see
        // groupsPrecondition() for why that order is what keeps the pair safe against a concurrent apply.
        final String installed = replicatedFingerprints.get(ReplicatedSecurityFingerprintRepository.GROUPS);
        final JSONObject current = groupRepository.getGroups();
        applied = ha.replicateSecurityGroups(groupsDocumentWith(current, database, name, groupConfig).toString(),
            groupsPrecondition(installed, current));
      }
      if (applied)
        return;
      awaitSupersededChange(ha, "save group '" + name + "' of database '" + database + "'", "group document", attempt);
    }
  }

  /**
   * Cluster-aware {@link #deleteGroup}. See {@link #saveGroupClusterWide}.
   *
   * @return true if the group existed and the removal was applied/replicated, false if there was no such group
   */
  public boolean deleteGroupClusterWide(final String database, final String name) {
    final HAServerPlugin ha = server != null ? server.getHA() : null;
    if (ha == null)
      return deleteGroup(database, name);

    for (int attempt = 1; ; attempt++) {
      final boolean applied;
      synchronized (this) {
        // Same order as saveGroupClusterWide(): the installed fingerprint first, then the document.
        final String installed = replicatedFingerprints.get(ReplicatedSecurityFingerprintRepository.GROUPS);
        final JSONObject current = groupRepository.getGroups();
        final JSONObject root = groupsDocumentWith(current, database, name, null);
        if (root == null)
          return false;

        applied = ha.replicateSecurityGroups(root.toString(), groupsPrecondition(installed, current));
      }
      if (applied)
        return true;
      awaitSupersededChange(ha, "delete group '" + name + "' of database '" + database + "'", "group document",
          attempt);
    }
  }

  /**
   * Applies a replicated group document: publishes it in memory and writes {@code server-groups.json}.
   * Called from the Raft state machine on every peer when a {@code SECURITY_GROUPS_ENTRY} is applied.
   * <p>
   * <b>INVARIANT: this method must never take the {@code ServerSecurity} monitor, and must never block.</b> It
   * runs on the Raft state-machine apply thread, and {@link #saveGroupClusterWide} /
   * {@link #deleteGroupClusterWide} hold that monitor while blocked waiting for the very entry this method
   * applies - the same deadlock {@link #applyReplicatedUsers} documents at length.
   * <p>
   * The publish-before-persist ordering, and the fact that a write failure is reported only after the document
   * is in force, are the group half of issue #7137: see
   * {@link SecurityGroupFileRepository#applyReplicated}.
   * <p>
   * The per-database permission caches are not refreshed ON this thread - {@code ServerSecurity.updateSchema}
   * opens and walks each database, which is blocking work the apply thread may not do - but they are no longer
   * left to the file watcher either: the refresh is handed to {@link #permissionsRefreshExecutor} before this
   * method returns (issue #7510), so the peer converges in milliseconds rather than up to one
   * {@code arcadedb.server.reloadEvery} interval later. The watcher stays as the safety net behind that, and the
   * node that served the request still refreshes inline, in {@code ServerControlPlane}.
   */
  public void applyReplicatedGroups(final String groupsJson) {
    final JSONObject root = new JSONObject(groupsJson);
    // Validated BEFORE any mutation: a document this node cannot read is not "the disk is full", it is a
    // committed entry this node cannot apply, and it must reach the node-wide halt rather than be swallowed
    // (issue #4798). Both checks below are about what the document does to the node AFTER it is installed:
    //
    // - no usable 'databases' section and every authorization lookup - getDatabaseGroupsConfiguration, called
    //   per request - throws instead of answering;
    // - no 'version' and the document is written out anyway, but SecurityGroupFileRepository.load() refuses a
    //   versionless file on the next restart and falls back to the default document (preserving the refused one
    //   since issue #10383), which is the widening to the default permissions the repository's own atomic-write
    //   comment exists to prevent. SecurityGroupFileRepository.shapeProblem() is the file reader's side of the same
    //   two checks.
    if (!root.has("databases") || !(root.get("databases") instanceof JSONObject))
      throw new ServerSecurityException(
          "Replicated group document has no usable 'databases' section; refusing to install it over the current "
              + "groups, because every authorization lookup on this node would then fail");
    if (!root.has("version"))
      throw new ServerSecurityException(
          "Replicated group document carries no 'version'; refusing to install it, because a restart would "
              + "discard the versionless file and fall back to the DEFAULT group definitions");

    final Exception persistFailure = groupRepository.applyReplicated(root);
    trackReplicatedPersistence(ReplicatedSecurityFingerprintRepository.GROUPS, persistFailure);

    // See applyReplicatedUsers: this node's group document is the cluster's from here on (issue #7693).
    replicatedFingerprints.record(ReplicatedSecurityFingerprintRepository.GROUPS, groupsFingerprint());

    // Scheduled BEFORE the persistence failure is reported, and unconditionally: applyReplicated() publishes the
    // document in memory first, so this node authorizes against it from now on whether or not the write
    // succeeded. Scheduling after the throw below would leave the case that needs the refresh most - a narrowed
    // permission on a node whose configuration volume is full or read-only - waiting for the reload tick.
    // Recorded next to the scheduling and for the same reason: from applyReplicated() onwards this node
    // authorizes against the new document, so that is the moment 'this peer has the change' became true - whether
    // or not the write below succeeded, and whether or not the refresh worker took the hand-off (issue #7529).
    permissionRefreshMetrics.entryApplied();
    scheduleDatabasePermissionsRefresh();

    if (persistFailure != null) {
      LogManager.instance().log(this, Level.SEVERE,
          "Could not write the replicated group document to '%s'. The new groups ARE in effect on this node from "
              + "now on; what failed is making them durable", persistFailure, SecurityGroupFileRepository.FILE_NAME);
      throw new ReplicatedSecurityConfigPersistenceException(
          "Replicated groups applied in memory but could NOT be persisted to '" + SecurityGroupFileRepository.FILE_NAME
              + "'; this node enforces the new document now, and the entry stays in the Raft log for a restart to "
              + "replay until the document reaches the disk", persistFailure);
    }
  }

  /**
   * {@link #applyReplicatedGroups(String)} with the compare-and-set precondition the entry carried (issue
   * #7509). See {@link #applyReplicatedUsers(String, String)} for why the refusal cannot diverge the cluster,
   * and for why the install stays in the single-argument method.
   *
   * @return true when the document was installed, false when the precondition no longer held
   */
  public boolean applyReplicatedGroups(final String groupsJson, final String expectedFingerprint) {
    if (isSuperseded("group document", ReplicatedSecurityFingerprintRepository.GROUPS, expectedFingerprint,
        groupsFingerprint()))
      return false;

    applyReplicatedGroups(groupsJson);
    return true;
  }

  /**
   * The whole group document as the JSON string {@link #applyReplicatedGroups} takes. Intentionally NOT
   * {@code synchronized}, for the same reason {@link #getUsersJsonPayload} is not: the caller holds this
   * monitor across the read-compute-submit sequence. To seed a joining peer, call {@link #seedGroupsClusterWide}
   * rather than pairing this with a bare {@code replicateSecurityGroups}.
   */
  public String getGroupsJsonPayload() {
    return groupsToJSON().toString();
  }

  /**
   * Submits the current users, group and API-token documents so a newly-joined peer converges on them, each read
   * and submitted <b>under this monitor</b> (issue #7373).
   * <p>
   * The monitor is the point. Snapshot restores state, so a snapshot taken before a revocation and submitted
   * after it puts the revoked token - or the deleted group - back on every node in the cluster. Reading outside
   * the monitor leaves exactly that window open, and it is not hypothetical: {@code addPeer} is precisely the
   * moment an operator is also likely to be rotating credentials. {@link #getUsersJsonPayload}'s javadoc has
   * always said the caller must hold this monitor; {@code PostAddPeerHandler} did not, which this closes for the
   * users seed as well as for the two new ones.
   * <p>
   * Each document is seeded under its own acquisition rather than all three under one, so an unrelated user
   * change is not blocked for three consecutive Raft round trips. Each is best-effort and independent: the
   * failures are collected and returned rather than thrown, so one failing seed does not skip the other two.
   * <p>
   * <b>A seed is submitted UNCONDITIONALLY, and that is not an oversight</b> (issue #7834). The obvious
   * hardening - give the seed the compare-and-set precondition of issue #7509, so a change committed on another
   * node between this read and the apply cannot be undone by the whole document a seed carries - does not work,
   * and fails in the one case a seed exists for. {@link #isSuperseded} compares the precondition against the
   * fingerprint of the last replicated document THE APPLYING NODE installed, which is the only value that is
   * the same everywhere (issue #7693). On a peer whose baseline has drifted - which is precisely a peer that
   * missed entries, joined late, or caught up by a snapshot install - that value does NOT match, so the peer
   * would refuse the very seed sent to repair it. Weakening the comparison so the stale peer accepts while a
   * caught-up peer refuses would not fix that either: it manufactures a divergence, with the revoked credential
   * living on exactly the node that was already behind.
   * <p>
   * What closes the window instead is having a single seeder: one node, one monitor, one read-and-submit
   * sequence per admission (issue #7834). Each read also waits until this node has applied every committed entry it
   * knows of, see {@link HAServerPlugin#requireCurrentSecurityDocuments()}. The residual window - a security change
   * committed on ANOTHER node between this read and this entry's apply - is pre-existing and is not made worse by any of
   * that.
   * <p>
   * This form makes one attempt per document. An admission path wants
   * {@link #seedSecurityStateClusterWide(long)} instead, which retries the ones that failed (issue #7521).
   *
   * @return the names of the documents that could not be seeded, empty when all three were submitted
   */
  public List<String> seedSecurityStateClusterWide() {
    return seedSecurityStateClusterWide(0L);
  }

  /**
   * The cluster-replicated security documents this node has never installed a replicated copy of, in the order
   * {@link #seedSecurityStateClusterWide} reports its failures (issue #7532).
   * <p>
   * <b>What it answers.</b> Not "is this node's document stale" - nothing local can answer that - but the one
   * question that is locally decidable and is the one the readiness gate needs: <b>is what this node enforces
   * something the cluster installed, or is it this node's own config directory?</b> The distinction is the same
   * one {@link ReplicatedSecurityFingerprintRepository} was built for, read here for a second purpose: a recorded
   * fingerprint exists if and only if an {@code applyReplicated*} has installed that document from the replicated
   * log, so its absence means every credential, group and API token this node enforces for that document came off
   * its own disk.
   * <p>
   * That is exactly the state a freshly admitted peer is in between the commit of its membership change and the
   * landing of the admission seed - the window issue #7521's bounded retry shortens but, because the seed is
   * submitted only after {@code addPeer} returns, cannot close - and the state it stays in when the seed never
   * lands at all, which is the residual failure both admission verbs now report.
   * <p>
   * <b>It also reports a cluster that has simply never replicated a security document</b>, because such a cluster
   * has no node with a recorded fingerprint and there is no way to tell the two apart from the documents alone.
   * That is why the readiness gate consuming this is armed only on a node that joined the cluster at runtime
   * ({@code HAServerPlugin.hasJoinedClusterAtRuntime()}, issue #7819), and bounded by
   * {@code arcadedb.ha.securityConvergenceReadinessTimeout}. On such a node the gate does not take an empty answer
   * here as convergence either: a node re-added with its config volume retained has a fingerprint for every document
   * from its previous membership, so the gate also requires an install after the change that re-added it (issue
   * #8317, {@code HAServerPlugin.securityDocumentsNotInstalledSinceRuntimeJoin()}).
   * <p>
   * Free of this object's monitor and of any filesystem access - the repository answers from the map it read at
   * construction - so a readiness probe may call it on any thread as often as it likes.
   *
   * @return the document names, empty when all three have been installed from the replicated log
   */
  public List<String> unconvergedClusterSecurityDocuments() {
    final List<String> unconverged = new ArrayList<>(3);
    if (replicatedFingerprints.get(ReplicatedSecurityFingerprintRepository.USERS) == null)
      unconverged.add("users");
    if (replicatedFingerprints.get(ReplicatedSecurityFingerprintRepository.GROUPS) == null)
      unconverged.add("groups");
    if (replicatedFingerprints.get(ReplicatedSecurityFingerprintRepository.API_TOKENS) == null)
      unconverged.add("API tokens");
    return unconverged;
  }

  /**
   * {@link #seedSecurityStateClusterWide()} with a time budget for retrying the documents that failed (issue
   * #7521).
   * <p>
   * A single best-effort attempt is the wrong shape for this failure. {@code replicateSecurity*} submits a Raft
   * entry and waits for it to commit, so the usual way it fails is that there is no quorum <i>at this instant</i>
   * - which is both transient and exactly the condition that makes an {@code addPeer} interesting in the first
   * place. Retrying costs one admin call a few seconds; not retrying leaves a peer that is already a cluster
   * member serving requests against whatever its own config directory holds.
   * <p>
   * Only the documents that failed are retried, and each retry re-reads the document under the monitor rather
   * than resubmitting the payload read on the first attempt: a revocation that commits between two attempts must
   * not be undone by the next one, which is the whole reason the read happens under the monitor at all.
   * <p>
   * Sleeping is done with an exponential backoff capped at {@value #SEED_RETRY_MAX_BACKOFF_MS} ms and never past
   * the deadline. An interrupt ends the retrying immediately, restores the interrupt flag and reports whatever is
   * still failing - a caller being torn down must not be held here.
   *
   * @param retryBudgetMs how long to keep retrying the failing documents; {@code 0} (or less) is the single
   *                      best-effort attempt {@link #seedSecurityStateClusterWide()} makes
   *
   * @return the names of the documents that could not be seeded, empty when all three were submitted
   */
  public List<String> seedSecurityStateClusterWide(final long retryBudgetMs) {
    final HAServerPlugin ha = server != null ? server.getHA() : null;
    if (ha == null)
      return List.of();

    // Insertion-ordered so the reported failures always read users, groups, API tokens, whichever of them failed.
    final Map<String, Runnable> pending = new LinkedHashMap<>(4);
    pending.put("users", () -> seedUsersClusterWide(ha));
    pending.put("groups", () -> seedGroupsClusterWide(ha));
    pending.put("API tokens", () -> seedApiTokensClusterWide(ha));

    final long deadline = System.currentTimeMillis() + Math.max(0L, retryBudgetMs);
    long backoffMs = SEED_RETRY_INITIAL_BACKOFF_MS;

    while (true) {
      final List<String> failed = new ArrayList<>(pending.size());
      for (final Map.Entry<String, Runnable> document : pending.entrySet())
        seed(failed, document.getKey(), document.getValue());

      if (failed.isEmpty())
        return List.of();

      final long remainingMs = deadline - System.currentTimeMillis();
      if (remainingMs <= 0)
        return failed;

      // Retry only what failed: a document that committed must not be resubmitted, and resubmitting it would
      // also re-read it, widening the window in which a concurrent revocation is overwritten by a stale read.
      pending.keySet().retainAll(failed);

      try {
        Thread.sleep(Math.min(backoffMs, remainingMs));
      } catch (final InterruptedException e) {
        Thread.currentThread().interrupt();
        return failed;
      }
      backoffMs = Math.min(backoffMs * 2, SEED_RETRY_MAX_BACKOFF_MS);
    }
  }

  private void seed(final List<String> failed, final String what, final Runnable seeding) {
    try {
      seeding.run();
    } catch (final Exception e) {
      LogManager.instance().log(this, Level.WARNING, "Could not seed the %s document to the cluster: %s", e, what,
          e.getMessage());
      failed.add(what);
    }
  }

  /**
   * Runs {@code readAndSubmit} under this monitor, once this node has applied every committed entry it knows of. When it
   * cannot get there in time nothing is read, and the document is reported as not seeded.
   * <p>
   * Asked twice on purpose: outside the monitor, so a long backlog does not hold up the other security changes of this
   * node, and again inside it, where the answer is normally immediate, because entries can commit while this thread waits
   * for the monitor.
   */
  private void submitCurrentDocument(final HAServerPlugin ha, final Runnable readAndSubmit) {
    ha.requireCurrentSecurityDocuments();
    synchronized (this) {
      ha.requireCurrentSecurityDocuments();
      readAndSubmit.run();
    }
  }

  /** Reads and submits the user list under this monitor. See {@link #seedSecurityStateClusterWide}. */
  private void seedUsersClusterWide(final HAServerPlugin ha) {
    submitCurrentDocument(ha, () -> ha.replicateSecurityUsers(getUsersJsonPayload()));
  }

  /** Reads and submits the group document under this monitor. See {@link #seedSecurityStateClusterWide}. */
  private void seedGroupsClusterWide(final HAServerPlugin ha) {
    submitCurrentDocument(ha, () -> ha.replicateSecurityGroups(getGroupsJsonPayload()));
  }

  /** Reads and submits the API-token document under this monitor. See {@link #seedSecurityStateClusterWide}. */
  private void seedApiTokensClusterWide(final HAServerPlugin ha) {
    submitCurrentDocument(ha, () -> ha.replicateSecurityApiTokens(getApiTokensJsonPayload()));
  }

  /**
   * Cluster-aware API-token mint. In a cluster the token is generated here but installed only by the replicated
   * apply, so a token whose Raft entry never commits leaves nothing behind on this node - the ordering
   * {@link #createUserClusterWide} uses for users.
   * <p>
   * An API token minted on one node used to authenticate against that node only (issue #7373); behind a load
   * balancer that is an intermittent 401 with no pattern the operator can see.
   *
   * @return the created token including its plaintext value, which exists nowhere else
   */
  public JSONObject createApiTokenClusterWide(final String name, final String database, final long expiresAt,
      final JSONObject permissions) {
    final HAServerPlugin ha = server != null ? server.getHA() : null;
    if (ha == null)
      return apiTokenConfig.createToken(name, database, expiresAt, permissions);

    for (int attempt = 1; ; attempt++) {
      final JSONObject response;
      final boolean applied;
      synchronized (this) {
        // Re-minted on every attempt rather than minted once and resubmitted: mintToken() derives the document
        // from the token set THIS node currently holds, so a document built before a lost race would put back
        // the very tokens the winning entry revoked. The plaintext of a losing attempt reaches nobody - it is
        // returned only from the attempt that commits.
        //
        // The document it was built FROM comes back with it, read in the same critical section, so the
        // precondition cannot describe a token set the payload was not derived from (issue #7509).
        final ApiTokenConfiguration.MintedToken minted = apiTokenConfig.mintToken(name, database, expiresAt, permissions);
        response = minted.response();
        applied = ha.replicateSecurityApiTokens(minted.documentJson(),
            SecurityDocumentFingerprint.of(minted.documentBeforeJson()));
      }
      if (applied)
        return response;
      awaitSupersededChange(ha, "create API token '" + name + "'", "API-token document",
          ReplicatedSecurityFingerprintRepository.API_TOKENS, attempt);
    }
  }

  /**
   * Cluster-aware API-token revocation. Deleting a token on one node used to leave it live on the others, which
   * for a REVOKED credential is a security failure and not just a consistency one (issue #7373).
   *
   * @return true if a token had that hash and the revocation was replicated, false if there was no such token
   */
  public boolean deleteApiTokenClusterWide(final String tokenHash) {
    final HAServerPlugin ha = server != null ? server.getHA() : null;
    if (ha == null)
      return apiTokenConfig.deleteToken(tokenHash);

    for (int attempt = 1; ; attempt++) {
      final boolean applied;
      synchronized (this) {
        final ApiTokenConfiguration.DocumentChange revocation = apiTokenConfig.documentWithout(tokenHash);
        if (revocation == null)
          return false;

        applied = ha.replicateSecurityApiTokens(revocation.after(),
            SecurityDocumentFingerprint.of(revocation.before()));
      }
      if (applied)
        return true;
      awaitSupersededChange(ha, "delete the API token", "API-token document",
          ReplicatedSecurityFingerprintRepository.API_TOKENS, attempt);
    }
  }

  /**
   * Applies a replicated API-token document. Called from the Raft state machine on every peer when a
   * {@code SECURITY_API_TOKENS_ENTRY} is applied.
   * <p>
   * Same invariant as {@link #applyReplicatedGroups}: never takes the {@code ServerSecurity} monitor and never
   * blocks, because the submitting thread holds that monitor while waiting for this entry.
   */
  public void applyReplicatedApiTokens(final String apiTokensJson) {
    final Exception persistFailure = apiTokenConfig.applyReplicated(apiTokensJson);
    trackReplicatedPersistence(ReplicatedSecurityFingerprintRepository.API_TOKENS, persistFailure);

    // See applyReplicatedUsers: this node's API-token document is the cluster's from here on (issue #7693).
    replicatedFingerprints.record(ReplicatedSecurityFingerprintRepository.API_TOKENS, apiTokensFingerprint());
    if (persistFailure != null) {
      LogManager.instance().log(this, Level.SEVERE,
          "Could not write the replicated API-token document to '%s'. The new token set IS in effect on this node "
              + "from now on; what failed is making it durable", persistFailure, ApiTokenConfiguration.FILE_NAME);
      throw new ReplicatedSecurityConfigPersistenceException(
          "Replicated API tokens applied in memory but could NOT be persisted to '" + ApiTokenConfiguration.FILE_NAME
              + "'; this node enforces the new set now, and the entry stays in the Raft log for a restart to replay "
              + "until the set reaches the disk", persistFailure);
    }
  }

  /**
   * {@link #applyReplicatedApiTokens(String)} with the compare-and-set precondition the entry carried (issue
   * #7509). See {@link #applyReplicatedUsers(String, String)} for why the refusal cannot diverge the cluster,
   * and for why the install stays in the single-argument method.
   *
   * @return true when the document was installed, false when the precondition no longer held
   */
  public boolean applyReplicatedApiTokens(final String apiTokensJson, final String expectedFingerprint) {
    if (isSuperseded("API-token document", ReplicatedSecurityFingerprintRepository.API_TOKENS, expectedFingerprint,
        apiTokensFingerprint()))
      return false;

    applyReplicatedApiTokens(apiTokensJson);
    return true;
  }

  /**
   * The whole API-token document as the JSON string {@link #applyReplicatedApiTokens} takes. It carries token
   * hashes, never token material. As with {@link #getGroupsJsonPayload}, seeding a joining peer goes through
   * {@link #seedApiTokensClusterWide} so the read and the submit happen under this monitor.
   */
  public String getApiTokensJsonPayload() {
    return apiTokenConfig.toJsonPayload();
  }

  /**
   * The users, groups and API tokens in force as one document, which {@link #importSecurityClusterWide} installs (issue
   * #15716). It is a copy, and it carries password hashes.
   * <p>
   * On a cluster this node first makes sure it has applied every committed security change, asked twice for the reason
   * {@link #submitCurrentDocument} gives. An entry the import would refuse is logged, so it is found before the document is
   * needed, and does not fail the export.
   */
  public JSONObject exportSecurity() {
    final HAServerPlugin ha = server != null ? server.getHA() : null;
    if (ha != null)
      ha.requireCurrentSecurityDocuments();

    final JSONObject document;
    synchronized (this) {
      if (ha != null)
        ha.requireCurrentSecurityDocuments();
      document = SecurityBackupDocument.of(usersArrayOf(users), groupsToJSON(), new JSONObject(getApiTokensJsonPayload())).copy();
    }

    // The problems of a merge and the one only a replace has
    final List<String> problems = SecurityBackupDocument.problems(document, SecurityImportMode.REPLACE, algorithm, saltIteration);
    if (!problems.isEmpty())
      LogManager.instance().log(this, Level.WARNING,
          "The exported security document holds entries that an import refuses. Correct them on this server and export again: %s",
          String.join("; ", problems));
    return document;
  }

  /**
   * Installs the groups, then the users, then the API tokens of a document {@link #exportSecurity} built (issue #15716): on every
   * node when the server is part of an HA cluster, through the replicated entry of each document, and on this node when it is not.
   * <p>
   * Each document is one change, with the monitor and the compare-and-set of {@link #createUserClusterWide}, and is built again
   * from the state in force at every attempt. The three are not one change: a failure stops the import where it is. The sessions
   * and the work of the users the import removed, and the sessions of those whose password it changed, are ended also then, once
   * no document is being changed and outside the monitor.
   * <p>
   * The cached permissions of the open databases are refreshed by the caller, as for {@link #saveGroupClusterWide}.
   *
   * @throws IllegalArgumentException           when the document cannot be imported, with every reason: nothing was changed
   * @throws ClusterCapabilityNotReadyException  when the cluster is not ready for the first document, as for a change of the
   *                                             groups alone: nothing was changed
   * @throws SecurityGroupsNotMergeableException in a merge, when the groups in force on this server hold an entry the merge
   *                                             cannot read: nothing was changed, and the same import fails again until
   *                                             the entry is corrected (issue #16287)
   * @throws SecurityImportIncompleteException   when a document was not applied for any other reason, the first one included,
   *                                             or the cluster is not ready for a later one
   */
  public SecurityImportResult importSecurityClusterWide(final JSONObject document, final SecurityImportMode mode,
      final boolean includeRoot) {
    if (mode == null)
      throw new IllegalArgumentException("The import mode is required");

    final List<String> problems = SecurityBackupDocument.problems(document, mode, algorithm, saltIteration);
    if (!problems.isEmpty())
      throw new IllegalArgumentException(
          "The security document cannot be imported, nothing was changed: " + String.join("; ", problems));

    final JSONObject groups = document.getJSONObject("groups");
    final JSONArray users = document.getJSONArray("users");
    final JSONObject apiTokens = document.getJSONObject("apiTokens");
    // One reading for every attempt and for the count
    final long now = System.currentTimeMillis();

    final HAServerPlugin ha = server != null ? server.getHA() : null;
    final UserListChange userChange = new UserListChange();
    final Map<String, Runnable> pending = new LinkedHashMap<>(4);
    if (ha != null) {
      pending.put("groups", () -> importGroupsClusterWide(ha, groups, mode));
      pending.put("users", () -> importUsersClusterWide(ha, users, mode, includeRoot, userChange));
      pending.put("API tokens", () -> importApiTokensClusterWide(ha, apiTokens, mode, now));
    } else {
      pending.put("groups", () -> importGroupsLocally(groups, mode));
      pending.put("users", () -> importUsersLocally(users, mode, includeRoot, userChange));
      pending.put("API tokens", () -> importApiTokensLocally(apiTokens, mode, now));
    }

    final SecurityImportIncompleteException failure = importDocuments(pending);
    endSessionsOfReplacedUsers(userChange);
    if (failure != null)
      throw failure;

    return new SecurityImportResult(SecurityBackupDocument.countUsers(users, includeRoot),
        SecurityBackupDocument.countGroups(groups), SecurityBackupDocument.countApiTokens(apiTokens, now));
  }

  /**
   * Runs the changes in order, up to the first that fails: {@code null} when none did.
   *
   * @throws ClusterCapabilityNotReadyException  when it refused the first change
   * @throws SecurityGroupsNotMergeableException when the first change, the groups, was refused by the groups in force
   */
  private static SecurityImportIncompleteException importDocuments(final Map<String, Runnable> changes) {
    final List<String> notApplied = new ArrayList<>(changes.keySet());
    final List<String> applied = new ArrayList<>(notApplied.size());
    for (final Map.Entry<String, Runnable> change : changes.entrySet())
      try {
        change.getValue().run();
        notApplied.remove(change.getKey());
        applied.add(change.getKey());
      } catch (final UnconfirmedChangeException e) {
        notApplied.remove(change.getKey());
        return new SecurityImportIncompleteException(applied, List.of(change.getKey()), notApplied, e.getCause());
      } catch (final RuntimeException e) {
        // Nothing was changed, so the caller gets the refusal itself, with the status it has for a change of the groups alone
        if (applied.isEmpty() && e instanceof ClusterCapabilityNotReadyException)
          throw e;
        // Nothing was changed either, and running the import again cannot complete it (issue #16287)
        if (applied.isEmpty() && e instanceof SecurityGroupsNotMergeableException)
          throw e;
        return new SecurityImportIncompleteException(applied, List.of(), notApplied, e);
      }
    return null;
  }

  /**
   * The submit of a replicated change failed with its cause, so whether the cluster applies the change is not known. Or the save
   * of a local one did: it can fail after the file was replaced, and then the next reload or restart applies the change.
   */
  private static final class UnconfirmedChangeException extends RuntimeException {
    private UnconfirmedChangeException(final RuntimeException cause) {
      super(cause);
    }
  }

  /** The users in force before and after an import. Both are empty when it did not change them. */
  private static final class UserListChange {
    private Map<String, ServerSecurityUser> before = Map.of();
    private Map<String, ServerSecurityUser> after  = Map.of();
  }

  /**
   * One document of an import, with the compare-and-set retry of {@link #createUserClusterWide}.
   * <p>
   * Every attempt first makes sure this node has applied every committed security change it knows of, asked twice for the reason
   * {@link #submitCurrentDocument} gives. While a peer of an older version is in the cluster the precondition is withheld, and
   * then nothing else keeps a node that lags from reverting a change with the whole document it submits. When the node cannot
   * catch up in time the document is not submitted.
   *
   * @param documentKey the key of a document whose precondition is the one in force here, {@code null} for the groups: see
   *                    {@link #awaitSupersededChange(HAServerPlugin, String, String, String, int)}
   * @param change      reads the state in force and builds the payload, under this monitor, and returns the submit. A failure of
   *                    the first leaves the document as it was, one of the second does not say, except a
   *                    {@link ClusterCapabilityNotReadyException}, which is raised before anything is submitted
   */
  private void importClusterWide(final HAServerPlugin ha, final String what, final String document, final String documentKey,
      final Supplier<BooleanSupplier> change) {
    for (int attempt = 1; ; attempt++) {
      final boolean applied;
      ha.requireCurrentSecurityDocuments();
      synchronized (this) {
        ha.requireCurrentSecurityDocuments();
        final BooleanSupplier submit = change.get();
        try {
          applied = submit.getAsBoolean();
        } catch (final ClusterCapabilityNotReadyException e) {
          throw e;
        } catch (final RuntimeException e) {
          throw new UnconfirmedChangeException(e);
        }
      }
      if (applied)
        return;
      if (documentKey != null)
        awaitSupersededChange(ha, what, document, documentKey, attempt);
      else
        awaitSupersededChange(ha, what, document, attempt);
    }
  }

  private void importGroupsClusterWide(final HAServerPlugin ha, final JSONObject imported, final SecurityImportMode mode) {
    importClusterWide(ha, "import the groups", "group document", null, () -> {
      // Same order as saveGroupClusterWide(): the installed fingerprint first, then ONE read of the document
      final String installed = replicatedFingerprints.get(ReplicatedSecurityFingerprintRepository.GROUPS);
      final JSONObject current = groupRepository.getGroups();
      final String payload = SecurityBackupDocument.groups(current, imported, mode).toString();
      final String precondition = groupsPrecondition(installed, current);
      return () -> ha.replicateSecurityGroups(payload, precondition);
    });
  }

  private void importUsersClusterWide(final HAServerPlugin ha, final JSONArray imported, final SecurityImportMode mode,
      final boolean includeRoot, final UserListChange userChange) {
    importClusterWide(ha, "import the users", "user list", ReplicatedSecurityFingerprintRepository.USERS, () -> {
      // ONE read of the volatile map, for the payload and the precondition
      final Map<String, ServerSecurityUser> current = this.users;
      final JSONArray list = SecurityBackupDocument.users(usersArrayOf(current), imported, mode, includeRoot);
      final Map<String, ServerSecurityUser> next = toUsers(listOf(list));
      final String payload = list.toString();
      final String precondition = usersFingerprintOf(current);
      return () -> {
        final boolean applied;
        try {
          applied = ha.replicateSecurityUsers(payload, precondition);
        } catch (final RuntimeException e) {
          // Without an answer the list may be in force here all the same
          userChange.before = current;
          userChange.after = this.users;
          throw e;
        }
        if (applied) {
          userChange.before = current;
          userChange.after = next;
        }
        return applied;
      };
    });
  }

  private void importApiTokensClusterWide(final HAServerPlugin ha, final JSONObject imported, final SecurityImportMode mode,
      final long now) {
    importClusterWide(ha, "import the API tokens", "API-token document", ReplicatedSecurityFingerprintRepository.API_TOKENS, () -> {
      final ApiTokenConfiguration.DocumentChange change = apiTokenConfig.documentWithImported(imported, mode, now);
      final String precondition = SecurityDocumentFingerprint.of(change.before());
      return () -> ha.replicateSecurityApiTokens(change.after(), precondition);
    });
  }

  private synchronized void importGroupsLocally(final JSONObject imported, final SecurityImportMode mode) {
    // The repository's monitor too, so that the reload of an edited file does not land between the read and the save
    synchronized (groupRepository) {
      final JSONObject groups = SecurityBackupDocument.groups(groupRepository.getGroups(), imported, mode);
      try {
        persistGroups(groups);
      } catch (final RuntimeException e) {
        throw new UnconfirmedChangeException(e);
      }
    }
  }

  /**
   * The whole-list form of {@link #persistAndPublishLocalChange}: saved before it is published, as one step under
   * {@link #usersFileLock}. The reload of the users file publishes without that lock, so the list is built and saved again when
   * the users in force are not the ones it was built from any more.
   */
  private synchronized void importUsersLocally(final JSONArray imported, final SecurityImportMode mode,
      final boolean includeRoot, final UserListChange userChange) {
    // Whether the file may hold the imported users already
    boolean saving = false;
    synchronized (usersFileLock) {
      try {
        while (true) {
          final Map<String, ServerSecurityUser> current = this.users;
          final List<JSONObject> list = listOf(SecurityBackupDocument.users(usersArrayOf(current), imported, mode, includeRoot));
          // Before the save: it can refuse an entry
          final Map<String, ServerSecurityUser> next = toUsers(list, current);
          saving = true;
          saveUsers(list);
          if (afterLocalUsersSave != null)
            afterLocalUsersSave.run();
          if (USERS.compareAndSet(this, current, next)) {
            userChange.before = current;
            userChange.after = next;
            break;
          }
        }
      } catch (final RuntimeException e) {
        throw saving ? new UnconfirmedChangeException(e) : e;
      }
    }
    // In the same step, as in dropUserLocally()
    for (final String name : userChange.before.keySet())
      if (!userChange.after.containsKey(name))
        rememberRemoval(name);
  }

  private synchronized void importApiTokensLocally(final JSONObject imported, final SecurityImportMode mode, final long now) {
    final Exception failure = apiTokenConfig.importTokens(imported, mode, now);
    if (failure != null)
      throw new UnconfirmedChangeException(new ServerSecurityException(
          "Error on saving the API tokens to file '" + ApiTokenConfiguration.FILE_NAME + "'", failure));
  }

  /**
   * Stops the work of the users {@code change} removed, and closes the sessions of those and of the users whose password it
   * changed. Must be called OUTSIDE the monitor, see {@link #invalidateHttpSessions}. A user that fails is logged, so that it does
   * not leave the sessions of the others open, or hide the outcome of the import.
   */
  private void endSessionsOfReplacedUsers(final UserListChange change) {
    for (final Map.Entry<String, ServerSecurityUser> entry : change.before.entrySet()) {
      final String name = entry.getKey();
      final ServerSecurityUser current = change.after.get(name);
      if (current != null && Objects.equals(current.getPassword(), entry.getValue().getPassword()))
        continue;

      try {
        // Before the sessions, and with the time of the removal the installation recorded: see dropUserClusterWide()
        final Removal removal = current == null ? removedUsers.get(name) : null;
        if (removal != null)
          stopWorkOf(name, removal.atNanos());
        invalidateHttpSessions(name);
      } catch (final RuntimeException e) {
        LogManager.instance().log(this, Level.SEVERE, "Error on closing the sessions of user '%s' after a security import", e, name);
      }
    }
  }

  private static List<JSONObject> listOf(final JSONArray array) {
    final List<JSONObject> list = new ArrayList<>(array.length());
    for (int i = 0; i < array.length(); i++)
      list.add(array.getJSONObject(i));
    return list;
  }

  /**
   * Drops one trailing line terminator from a password read out of a file. Every ordinary way of
   * producing such a file - a here-doc, an editor, {@code echo}, {@code kubectl create secret
   * --from-file} - appends a newline that is not part of the password, and keeping it would silently
   * store a root password nobody can type. Only the final CR/LF is removed: interior characters and
   * trailing spaces are left alone, since those can legitimately belong to the password.
   */
  static String stripTrailingNewline(final String password) {
    if (password == null)
      return null;
    if (password.endsWith("\r\n"))
      return password.substring(0, password.length() - 2);
    if (password.endsWith("\n") || password.endsWith("\r"))
      return password.substring(0, password.length() - 1);
    return password;
  }

  /**
   * Reads the root password from the file at {@code rootPasswordPath} ({@code arcadedb.server.rootPasswordPath}),
   * dropping one trailing line terminator (see {@link #stripTrailingNewline(String)}). Shared by the creation of the
   * root user and by the HA cluster-token derivation, so both read the very same password out of the same file.
   *
   * @throws ServerSecurityException if the file cannot be read, or holds an empty password
   */
  public static String readRootPasswordFile(final String rootPasswordPath) {
    final String rootPassword;
    try {
      rootPassword = stripTrailingNewline(Files.readString(Path.of(rootPasswordPath)));
    } catch (final IOException | InvalidPathException e) {
      throw new ServerSecurityException("Error reading password file at path '" + rootPasswordPath + "'", e);
    }
    if (rootPassword.isEmpty())
      throw new ServerSecurityException("Password file at path '" + rootPasswordPath + "' is empty");
    return rootPassword;
  }

  /** The root password the configuration gives, directly or through a file, or null when only a prompt could. */
  private String configuredRootPassword() {
    final String rootPassword = server != null ?
        server.getConfiguration().getValueAsString(GlobalConfiguration.SERVER_ROOT_PASSWORD) :
        GlobalConfiguration.SERVER_ROOT_PASSWORD.getValueAsString();
    if (rootPassword != null)
      return rootPassword;

    final String rootPasswordPath = server != null ?
        server.getConfiguration().getValueAsString(GlobalConfiguration.SERVER_ROOT_PASSWORD_PATH) :
        GlobalConfiguration.SERVER_ROOT_PASSWORD_PATH.getValueAsString();
    return rootPasswordPath != null ? readRootPasswordFile(rootPasswordPath) : null;
  }

  protected void askForRootPassword() throws IOException {
    String rootPassword = configuredRootPassword();

    if (rootPassword == null) {
      if (server != null ?
          server.getConfiguration().getValueAsBoolean(GlobalConfiguration.HA_K8S) :
          GlobalConfiguration.HA_K8S.getValueAsBoolean()) {
        // UNDER KUBERNETES IF THE ROOT PASSWORD IS NOT SET (USUALLY WITH A SECRET) THE POD MUST TERMINATE
        LogManager.instance().log(this, Level.SEVERE,
            "Unable to start a server under Kubernetes if the environment variable `arcadedb.server.rootPassword` is not set");
        throw new ServerSecurityException(
            "Unable to start a server under Kubernetes if the environment variable `arcadedb.server.rootPassword` is not set");
      }

      LogManager.instance().flush();
      System.err.flush();
      System.out.flush();

      System.out.println();
      System.out.println();
      System.out.println(AnsiCode.format("$ANSI{yellow +--------------------------------------------------------------------+}"));
      System.out.println(AnsiCode.format("$ANSI{yellow |                WARNING: FIRST RUN CONFIGURATION                    |}"));
      System.out.println(AnsiCode.format("$ANSI{yellow +--------------------------------------------------------------------+}"));
      System.out.println(AnsiCode.format("$ANSI{yellow | This is the first time the server is running. Please type a        |}"));
      System.out.println(AnsiCode.format("$ANSI{yellow | password of your choice for the 'root' user or leave it blank      |}"));
      System.out.println(AnsiCode.format("$ANSI{yellow | to auto-generate it.                                               |}"));
      System.out.println(AnsiCode.format("$ANSI{yellow |                                                                    |}"));
      System.out.println(AnsiCode.format("$ANSI{yellow | To avoid this message set the environment variable or JVM          |}"));
      System.out.println(AnsiCode.format("$ANSI{yellow | setting `arcadedb.server.rootPassword` to the root password to use.|}"));
      System.out.println(AnsiCode.format("$ANSI{yellow +--------------------------------------------------------------------+}"));

      final DefaultConsoleReader console = new DefaultConsoleReader();

      // ASK FOR PASSWORD + CONFIRM
      do {
        System.out.print(AnsiCode.format("\n$ANSI{yellow Root password [BLANK=auto generate it]: }"));
        rootPassword = console.readPassword();
        // THE END OF THE INPUT, NOT A BLANK LINE: NOBODY CAN ANSWER, AND ASKING AGAIN WOULD LOOP FOREVER, PRINTING A FRESHLY
        // GENERATED PASSWORD ON EVERY TURN
        if (rootPassword == null)
          throw new ServerSecurityException(NO_CONSOLE_FOR_ROOT_PASSWORD);

        if (rootPassword != null) {
          rootPassword = rootPassword.trim();
          if (rootPassword.isEmpty())
            rootPassword = null;
        }

        if (rootPassword == null) {
          rootPassword = credentialsValidator.generateRandomPassword();
          System.out.print(AnsiCode.format(
              "Automatic generated password: $ANSI{green " + rootPassword + "}. Please save it in a safe place.\n"));
        }

        if (rootPassword != null) {
          System.out.print(
              AnsiCode.format("$ANSI{yellow Please type the root password for confirmation (copy and paste will not work): }"));

          String rootConfirmPassword = console.readPassword();
          if (rootConfirmPassword == null)
            throw new ServerSecurityException(NO_CONSOLE_FOR_ROOT_PASSWORD);
          else {
            rootConfirmPassword = rootConfirmPassword.trim();
            if (rootConfirmPassword.isEmpty())
              rootConfirmPassword = null;
          }

          if (!rootPassword.equals(rootConfirmPassword)) {
            System.out.println(AnsiCode.format(
                "$ANSI{red ERROR: Passwords do not match, please reinsert both of them, or press ENTER to auto generate it}"));
            try {
              Thread.sleep(500);
            } catch (final InterruptedException e) {
              return;
            }
            rootPassword = null;
          } else
            // PASSWORDS MATCH

            try {
              credentialsValidator.validateCredentials("root", rootPassword);
              // PASSWORD IS STRONG ENOUGH
              break;
            } catch (final ServerSecurityException ex) {
              System.out.println(AnsiCode.format(
                  "$ANSI{red ERROR: Root password does not match the password policies" + (ex.getMessage() != null ?
                      ": " + ex.getMessage() :
                      "") + "}"));
              try {
                Thread.sleep(500);
              } catch (final InterruptedException e) {
                return;
              }
              rootPassword = null;
            }
        }

      } while (rootPassword == null);
    } else
      LogManager.instance().log(this, Level.INFO, "Creating root user with the provided password");

    credentialsValidator.validateCredentials("root", rootPassword);

    final String encodedPassword = encodePassword(rootPassword, ServerSecurity.generateRandomSalt());

    if (existsUser("root")) {
      // A copy, persisted before it is published (issue #10535): setting the password on the live user and saving after
      // left root authenticating against a password a read-only configuration directory never received
      final JSONObject updated = getUser("root").toJSON().copy();
      updated.put("password", encodedPassword);
      updateUser(updated);
    } else
      createUser(new JSONObject().put("name", "root").put("password", encodedPassword));
  }

  public ApiTokenConfiguration getApiTokenConfiguration() {
    return apiTokenConfig;
  }

  public ServerSecurityUser authenticateByApiToken(final String tokenValue) {
    // Brute-force protection: track failed attempts by token hash prefix.
    // Check lockout before looking up the token so locked-out attackers are rejected fast.
    final String attemptKey = ApiTokenConfiguration.hashToken(tokenValue).substring(0, 8);
    final long now = System.currentTimeMillis();

    final long[] existing = tokenFailures.get(attemptKey);
    if (existing != null && existing[0] >= MAX_TOKEN_FAILURES && now - existing[1] < TOKEN_LOCKOUT_MS)
      throw new ServerSecurityException("Too many failed authentication attempts. Try again later.");

    final JSONObject tokenJson = apiTokenConfig.getToken(tokenValue);
    if (tokenJson == null) {
      // Token not found: increment failure count atomically.
      tokenFailures.compute(attemptKey, (k, entry) -> {
        final long ts = System.currentTimeMillis();
        if (entry == null)
          return new long[] { 1, ts };
        if (ts - entry[1] > TOKEN_LOCKOUT_MS) {
          entry[0] = 1;
          entry[1] = ts;
        } else
          entry[0]++;
        return entry;
      });
      throw new ServerSecurityException("Invalid or expired API token");
    }

    // Clear failure count on successful authentication
    tokenFailures.remove(attemptKey);

    return userOfApiToken(tokenJson);
  }

  /**
   * The user {@code name} on {@code database} with the permissions it has now, one that works through an API token included, or
   * {@code null} when there is no such user, or no such token or an expired one.
   */
  @Override
  public SecurityDatabaseUser getDatabaseUser(final DatabaseInternal database, final String name) {
    ServerSecurityUser user = getUser(name);
    if (user == null && name.startsWith(UserNameCheck.RESERVED_NAME_PREFIX))
      user = userOfApiTokenNamed(name);
    return user != null ? user.getDatabaseUser(database) : null;
  }

  /**
   * The user of the token in force under {@code name}, built once per token: a SQL trigger created through a token asks at every event.
   * {@link #updateSchema} keeps its permissions up to date, as it does for {@link #users}.
   */
  private ServerSecurityUser userOfApiTokenNamed(final String name) {
    final TokenUser known = tokenUsers.get(name);
    if (known != null && apiTokenConfig.isInForce(known.token()))
      return known.user();

    final JSONObject tokenJson = apiTokenConfig.getTokenByName(name.substring(UserNameCheck.RESERVED_NAME_PREFIX.length()));
    if (tokenJson == null) {
      tokenUsers.remove(name);
      return null;
    }
    final TokenUser built = new TokenUser(tokenJson, userOfApiToken(tokenJson));
    // Reachable by updateSchema() before its permissions on a database are computed
    tokenUsers.put(name, built);
    return built.user();
  }

  /** A token, as the configuration holds it, and the user built from it. */
  private record TokenUser(JSONObject token, ServerSecurityUser user) {
  }

  private ServerSecurityUser userOfApiToken(final JSONObject tokenJson) {
    final String database = tokenJson.getString("database");
    final String tokenName = tokenJson.getString("name");
    final String tokenHash = tokenJson.getString("tokenHash");
    final JSONObject permissions = tokenJson.getJSONObject("permissions");

    // Build synthetic group config from token permissions (use hash prefix for collision resistance)
    final String syntheticGroupName = "_apitoken_" + tokenHash.substring(0, 16);
    final JSONObject groupDef = new JSONObject();

    // Types permissions
    if (permissions.has("types"))
      groupDef.put("types", permissions.getJSONObject("types"));
    else
      groupDef.put("types", new JSONObject().put("*", new JSONObject().put("access", new JSONArray())));

    // Database-level access
    if (permissions.has("database"))
      groupDef.put("access", permissions.getJSONArray("database"));
    else
      groupDef.put("access", new JSONArray());

    groupDef.put("resultSetLimit", -1L);
    groupDef.put("readTimeout", -1L);

    final JSONObject syntheticGroupConfig = new JSONObject();
    syntheticGroupConfig.put(syntheticGroupName, groupDef);

    // Build synthetic user configuration
    final JSONObject userConfig = new JSONObject();
    userConfig.put("name", UserNameCheck.RESERVED_NAME_PREFIX + tokenName);
    userConfig.put("databases", new JSONObject().put(database, new JSONArray().put(syntheticGroupName)));

    final ServerSecurityUser user = new ServerSecurityUser(server, userConfig);
    user.withSyntheticGroupConfig(syntheticGroupConfig);
    return user;
  }

  protected JSONObject getDatabaseGroupsConfiguration(final String databaseName) {
    final JSONObject groupDatabases = groupRepository.getGroups().getJSONObject("databases");

    // When the caller asks for the wildcard itself, return the wildcard live reference directly — callers
    // (setup helpers, reload tests) rely on mutating the returned object.
    if (SecurityManager.ANY.equals(databaseName)) {
      final JSONObject wildcard = groupDatabases.has(SecurityManager.ANY) ? groupDatabases.getJSONObject("*") : null;
      return wildcard != null && wildcard.has("groups") ? wildcard.getJSONObject("groups") : null;
    }

    final JSONObject wildcardConfiguration = groupDatabases.has(SecurityManager.ANY) ? groupDatabases.getJSONObject("*") : null;
    final JSONObject specificConfiguration = groupDatabases.has(databaseName) ? groupDatabases.getJSONObject(databaseName) : null;

    final JSONObject wildcardGroups =
        wildcardConfiguration != null && wildcardConfiguration.has("groups") ? wildcardConfiguration.getJSONObject("groups") : null;
    final JSONObject specificGroups =
        specificConfiguration != null && specificConfiguration.has("groups") ? specificConfiguration.getJSONObject("groups") : null;

    if (wildcardGroups == null && specificGroups == null)
      return null;

    // When there is no db-specific entry, return the wildcard groups live reference so existing callers that mutate it
    // (e.g. setup helpers doing getDatabaseGroupsConfiguration(db).put(groupName, ...)) keep working.
    if (specificGroups == null)
      return wildcardGroups;
    if (wildcardGroups == null)
      return specificGroups;

    // MERGE: wildcard groups are the baseline, db-specific entries override same-named groups. The returned object is
    // a snapshot copy; callers that need to persist groups must go through saveGroup/deleteGroup.
    final JSONObject merged = new JSONObject();
    for (final String groupName : wildcardGroups.keySet()) {
      final Object value = wildcardGroups.get(groupName);
      if (value instanceof JSONObject)
        merged.put(groupName, value);
    }
    for (final String groupName : specificGroups.keySet()) {
      final Object value = specificGroups.get(groupName);
      if (value instanceof JSONObject)
        merged.put(groupName, value);
    }
    return merged;
  }

  /**
   * The restricted view returned by {@link #getDatabaseSecurityManager()}. Private and final on purpose: GraalVM
   * exposes only the public methods of the public types it implements, which is {@link SecurityManager}, and the
   * delegate field is private, so with host reflection disabled a script has no way from here back to the
   * {@link ServerSecurity} instance. Every method must stay a pure delegation, with no policy of its own: the checks
   * (leader-only, cluster-wide replication, session revocation) live in the delegate so that every caller gets them.
   */
  private static final class DatabaseSecurityManager implements SecurityManager {
    private final ServerSecurity delegate;

    private DatabaseSecurityManager(final ServerSecurity delegate) {
      this.delegate = delegate;
    }

    @Override
    public void updateSchema(final DatabaseInternal database) {
      delegate.updateSchema(database);
    }

    @Override
    public void checkTypeRename(final DatabaseInternal database, final String oldName, final String newName) {
      delegate.checkTypeRename(database, oldName, newName);
    }

    @Override
    public void checkBucketDetach(final DatabaseInternal database, final String bucketName, final String typeName) {
      delegate.checkBucketDetach(database, bucketName, typeName);
    }

    @Override
    public SecurityDatabaseUser getDatabaseUser(final DatabaseInternal database, final String name) {
      return delegate.getDatabaseUser(database, name);
    }

    /**
     * Read-only: {@link ServerSecurity#getUsers()} is the live key set of the user map, and removing from it would
     * drop a user from this node's memory with nothing persisted and nothing replicated.
     */
    @Override
    public Set<String> getUsers() {
      return Collections.unmodifiableSet(delegate.getUsers());
    }

    @Override
    public boolean existsUser(final String name) {
      return delegate.existsUser(name);
    }

    @Override
    public Map<String, Object> getUserInfo(final String name) {
      return delegate.getUserInfo(name);
    }

    @Override
    public void createUser(final String name, final String password) {
      delegate.createUser(name, password);
    }

    @Override
    public boolean dropUser(final String name) {
      return delegate.dropUser(name);
    }

    @Override
    public void setUserPassword(final String name, final String password) {
      delegate.setUserPassword(name, password);
    }

    @Override
    public String encodePassword(final String password) {
      return delegate.encodePassword(password);
    }

    @Override
    public String toString() {
      return "DatabaseSecurityManager";
    }
  }
}
