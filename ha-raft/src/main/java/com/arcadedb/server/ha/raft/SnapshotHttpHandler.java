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
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.LocalDatabase;
import com.arcadedb.engine.NodeLocalFiles;
import com.arcadedb.engine.TransactionManager;
import com.arcadedb.engine.ComponentFile;
import com.arcadedb.engine.PageSnapshot;
import com.arcadedb.engine.PaginatedComponent;
import com.arcadedb.engine.timeseries.ListedSealedStore;
import com.arcadedb.engine.timeseries.TimeSeriesCompactionPause;
import com.arcadedb.engine.timeseries.TimeSeriesSealedStore;
import com.arcadedb.exception.DatabaseOperationException;
import com.arcadedb.exception.PageSnapshotException;
import com.arcadedb.index.columnar.ColumnarStore;
import com.arcadedb.log.LogManager;
import com.arcadedb.server.PeerRequest;
import com.arcadedb.utility.CodeUtils;
import com.arcadedb.schema.LocalSchema;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.ArcadeDBServer;
import com.arcadedb.server.DatabaseIdleCloser.KeepOpen;
import com.arcadedb.server.HAServerPlugin;
import com.arcadedb.server.http.HttpServer;
import com.arcadedb.server.http.handler.AbstractServerHttpHandler;
import com.arcadedb.server.http.handler.RequestBodyBlockingExchange;
import com.arcadedb.server.security.ServerSecurityUser;
import io.undertow.server.HttpHandler;
import io.undertow.server.HttpServerExchange;
import io.undertow.util.HeaderValues;
import io.undertow.util.Headers;
import io.undertow.util.HttpString;

import java.io.File;
import java.io.FileInputStream;
import java.io.FileNotFoundException;
import java.io.FilterOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.ByteBuffer;
import java.nio.channels.ClosedChannelException;
import java.nio.charset.StandardCharsets;
import java.util.Locale;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BiConsumer;
import java.util.logging.Level;
import java.util.zip.CRC32;
import java.util.zip.CheckedInputStream;
import java.util.zip.Deflater;
import java.util.zip.ZipEntry;
import java.util.zip.ZipOutputStream;

/**
 * HTTP handler serving a consistent database snapshot as a ZIP file.
 * When a follower falls behind the compacted Raft log, it downloads
 * the database from the leader via this endpoint.
 * <p>
 * Endpoint: GET /api/v1/ha/snapshot/{database}
 */
public class SnapshotHttpHandler implements HttpHandler {

  /**
   * Test seams, {@code null} in production: called right before and right after the window captures {@code schema.json}, so a test can
   * publish a drop on either side of it (issue #14339).
   */
  static volatile Runnable beforeWindowOpenedForTesting;
  static volatile Runnable afterWindowOpenedForTesting;

  /**
   * How many snapshots this server serves at once, and the permits enforcing it.
   * <p>
   * Both used to be {@code static final}, sized at class-initialisation from the {@link GlobalConfiguration} enum -
   * which is populated by a system property or an environment variable and by nothing else, and which at that
   * moment has not seen a line of the server's configuration anyway. A cluster that set
   * {@code arcadedb.ha.snapshotMaxConcurrent} in its server configuration file therefore ran on the compiled-in
   * default, and the rejection message below read the enum a SECOND time, so it would have misreported even a
   * value that had reached the semaphore (issue #7233). Per-instance also makes the cap what it says it is - a
   * bound on THIS server - rather than one shared by every server in the JVM.
   */
  private final int       maxConcurrentSnapshots;
  private final Semaphore concurrencySemaphore;

  // Test seam (issue #8468): runs after the first quarantine check has passed and before the image is captured.
  static volatile Runnable afterQuarantineCheckForTesting;

  /** Bounds the misconfiguration warning in {@link #sanitizedMaxConcurrent} to once per JVM. */
  private static final AtomicBoolean WARNED_MISCONFIGURED_LIMIT = new AtomicBoolean();
  private static final AtomicBoolean WARNED_MISCONFIGURED_COMPRESSION_LEVEL = new AtomicBoolean();

  /** Sub-path selecting the checksums view of a database instead of its snapshot ZIP. */
  static final String CHECKSUMS_SUFFIX = "/checksums";

  /**
   * The one key of a {@code /checksums} answer that is not a file name: the array of files the scan listed but could
   * no longer read, added by {@link #putUnreadableFiles} and absent when there are none (#7956).
   * <p>
   * The body is a FLAT map with no envelope - that is its documented contract, and changing it would break every
   * existing client - so the reserved key has to be one no file can be called. A path separator is that: this map is
   * keyed by {@link File#getName()}, which is by definition the last path element and therefore never contains one,
   * on any platform ({@code File} normalises {@code /} to {@code \} on Windows before splitting). A name-based
   * convention such as a leading underscore would only be improbable.
   */
  static final String UNREADABLE_FILES_KEY = "/unreadableFiles";

  /**
   * What a request path resolves to: a validated database name plus which of the two views is being asked for, or -
   * when {@code error} is set - the message of the 400 that answers it instead. Exactly one of {@code error} and
   * {@code databaseName} is meaningful.
   */
  record Route(String databaseName, boolean checksums, String error) {
  }

  /** How far {@link #rootCauseMessage} walks a cause chain before giving up. Real ones are two or three links. */
  private static final int MAX_CAUSE_DEPTH = 20;

  /** The content of a page file {@link #isShippedEmpty} ships without its pages (issue #9758). */
  private static final byte[] EMPTY_ENTRY = new byte[0];

  /**
   * Budget for pausing TimeSeries compaction before the page window opens (issue #7337). The same 60s
   * FullBackupFormat uses, and for the same reason: the only holders of the write half are a compaction phase or
   * a follower's sealed-store install, both of which are bounded, so a longer wait means something is stuck and
   * failing the ship is better than shipping an archive that restores with duplicated samples.
   */
  private static final long COMPACTION_PAUSE_TIMEOUT_MS = 60_000L;

  // #5063 (review round 5) introduced this per-database lock because PageManagerFlushThread.setSuspended
  // was ownership-based (putIfAbsent): only the FIRST caller owned the suspend flag, so a second thread
  // streaming the same database could observe a resumed flush mid-read. Issue #5068 made the suspension
  // REFCOUNTED in the engine - flushing resumes only when the LAST suspender exits - so overlapping
  // suspendFlushAndExecute callers (this handler, SQL BACKUP DATABASE, database verify) each own their
  // whole window and the lock is NO LONGER needed for suspension correctness.
  // DECISION (#9295): since #6075 the default (point-in-time window) path suspends nothing, so the lock is taken
  // by the flush-suspension FALLBACK only; two followers resyncing from the same leader no longer queue behind
  // one another, which doubled each follower's cycle time on a multi-GB database.
  // DECISION (#5068), now scoped to the fallback: the lock STAYS, for resource discipline rather than correctness.
  // It serializes the zip streaming per database: two followers resyncing the same multi-GB database at once would
  // double the read I/O and, with refcounted suspension, keep flushing suspended for the UNION of both
  // windows, growing the deferred-page backlog toward the #4728 backpressure cap and throttling commits
  // for longer. Serializing keeps each suspension window as short as possible. Requests beyond the
  // concurrencySemaphore limit (HA_SNAPSHOT_MAX_CONCURRENT, default 2) still get a fast 503.
  // Entries are never pruned by design: one small ReentrantLock per database NAME ever snapshotted, bounded
  // by the server's database count (a dropped-and-recreated database safely reuses its lock). Pruning on
  // drop would need lifecycle callbacks this handler does not have, for negligible memory.
  private final ConcurrentHashMap<String, ReentrantLock> perDatabaseSuspendLock = new ConcurrentHashMap<>();

  private final ScheduledExecutorService watchdogExecutor =
      Executors.newSingleThreadScheduledExecutor(r -> {
        final Thread t = new Thread(r, "arcadedb-snapshot-watchdog");
        t.setDaemon(true);
        return t;
      });

  private volatile boolean plainHttpWarningLogged = false;

  private final HttpServer httpServer;

  public SnapshotHttpHandler(final HttpServer httpServer) {
    this.httpServer = httpServer;
    // The tests build a handler with no server; an empty overlay reads through to the setting's default.
    final ContextConfiguration configuration =
        httpServer != null ? httpServer.getServer().getConfiguration() : new ContextConfiguration();
    this.maxConcurrentSnapshots = sanitizedMaxConcurrent(configuration);
    this.concurrencySemaphore = new Semaphore(maxConcurrentSnapshots, true);
  }

  /**
   * The configured snapshot concurrency, floored at 1.
   * <p>
   * {@code new Semaphore(n)} accepts a negative {@code n} - it simply means every {@code tryAcquire} fails - so a
   * limit of 0 or below does not fail loudly, it silently answers every snapshot request with 503 and leaves a
   * follower that has fallen behind the compacted log unable to resync at all. That was only reachable through a
   * {@code -D} before; since #7233 read this from the server configuration it is reachable from the configuration
   * file too, which is where a typo actually happens. Treated as a misconfiguration rather than an intentional
   * (if impractical) lockdown, and reported once, the same way the Redis and BOLT protocol limits are.
   */
  private static int sanitizedMaxConcurrent(final ContextConfiguration configuration) {
    final int configured = configuration.getValueAsInteger(GlobalConfiguration.HA_SNAPSHOT_MAX_CONCURRENT);
    if (configured >= 1)
      return configured;

    final int fallback = ((Number) GlobalConfiguration.HA_SNAPSHOT_MAX_CONCURRENT.getDefValue()).intValue();
    if (WARNED_MISCONFIGURED_LIMIT.compareAndSet(false, true))
      LogManager.instance().log(SnapshotHttpHandler.class, Level.WARNING,
          "'%s' is set to %d, below the minimum usable value (1); falling back to the default (%d)",
          GlobalConfiguration.HA_SNAPSHOT_MAX_CONCURRENT.getKey(), configured, fallback);
    return fallback;
  }

  /**
   * Shuts down the stall watchdog scheduler. Called by {@link RaftHAPlugin#stopService()} so that
   * a server stop/restart cycle within one JVM does not leak the watchdog thread (issue #5890): a
   * fresh {@code SnapshotHttpHandler} (and watchdog) is otherwise created on every restart while the
   * previous one is left running.
   */
  void close() {
    watchdogExecutor.shutdownNow();
  }

  /**
   * Turns {@code /api/v1/ha/snapshot/{database}[/checksums]} into a {@link Route} (#6125).
   * <p>
   * The ORDER here is the fix: strip the sub-path, then validate what is left, then decide which branch to take.
   * The checksums branch used to be taken BEFORE the validation, which was safe only because
   * {@link #handleChecksums} gates on {@code existsDatabase} - an exact-match lookup over the already-open databases,
   * so a traversal string 404s and {@code getDatabase} is never reached. That is a property of an implementation
   * detail two calls away, not of this handler. Validating first makes the guarantee local, at the cost of a
   * malformed name answering 400 instead of 404 on the checksums route.
   * <p>
   * The name rule is the server's own, {@link ArcadeDBServer#checkDatabaseNameIsWellFormed}, and no stricter one (issue
   * #15643). It used to refuse every character outside printable ASCII, so a follower could never download the copy of a
   * database the server had let a user create ({@code caffè}), and that copy could not be reinstalled from the leader
   * once it diverged or fell behind the retained log. What could escape the databases directory is still refused before a
   * name is ever resolved: a separator, a {@code ..}, a null byte. A control character other than the null byte is accepted
   * because the server accepts it in a name, and it reaches nothing here that interprets it: the name is matched exactly
   * against the databases this node holds before anything is opened or logged, it is echoed only in a body sent as plain
   * text, and the one header that carries it ({@code Content-Disposition}) is written from a sanitised copy.
   * {@link #handleRequest} then asks the server for the check of the resolved path. Package-private and static so the whole
   * decision is testable without an HTTP exchange.
   */
  static Route resolveRoute(final String relativePath) {
    final String path = relativePath.startsWith("/") ? relativePath.substring(1) : relativePath;

    final boolean checksums = path.endsWith(CHECKSUMS_SUFFIX);
    final String databaseName = checksums ? path.substring(0, path.length() - CHECKSUMS_SUFFIX.length()) : path;

    if (databaseName.isEmpty())
      return new Route(null, checksums, "Missing database name in path");

    if (!ArcadeDBServer.isDatabaseNameWellFormed(databaseName))
      return new Route(null, checksums, "Invalid database name");

    return new Route(databaseName, checksums, null);
  }

  @Override
  public void handleRequest(final HttpServerExchange exchange) throws Exception {
    if (exchange.isInIoThread()) {
      exchange.dispatch(this);
      return;
    }

    // A request that carries a cluster token claims to be a peer's, and a peer's claim is proven by the token alone: one that
    // does not match is refused, never read as no token at all (issue #10827). Falling through to the Basic credentials beside
    // it served the snapshot to the request shape the shared HTTP gate (AbstractServerHttpHandler) refuses with 401. No peer
    // sends both: the snapshot download carries the token and the principal it stands for, never an Authorization header.
    if (carriesClusterToken(exchange)
        && !isValidClusterToken(exchange.getRequestHeaders().getFirst(PeerRequest.CLUSTER_TOKEN_HEADER))) {
      // Tells the operator, rate-limited, where this node's token came from and why a peer's may differ (issue #10601)
      HAServerPlugin.reportClusterTokenRefusal(httpServer.getServer(), String.valueOf(exchange.getSourceAddress()));
      exchange.setStatusCode(401);
      exchange.getResponseSender().send("Invalid cluster token");
      return;
    }

    final ServerSecurityUser user = authenticate(exchange);
    if (user == null) {
      exchange.setStatusCode(401);
      exchange.getResponseHeaders().put(Headers.WWW_AUTHENTICATE, "Basic realm=\"ArcadeDB\"");
      exchange.getResponseSender().send("Unauthorized");
      return;
    }

    if (!"root".equals(user.getName())) {
      exchange.setStatusCode(403);
      exchange.getResponseSender().send("Only root user can download database snapshots");
      return;
    }

    if (!plainHttpWarningLogged && !httpServer.getServer().getConfiguration().getValueAsBoolean(
        GlobalConfiguration.NETWORK_USE_SSL)) {
      plainHttpWarningLogged = true;
      LogManager.instance().log(this, Level.WARNING,
          "Serving database snapshots over plain HTTP. Consider enabling SSL for production clusters.");
    }

    if (!concurrencySemaphore.tryAcquire()) {
      LogManager.instance().log(this, Level.WARNING, "Snapshot rejected: concurrency limit of %d reached",
          maxConcurrentSnapshots);
      exchange.setStatusCode(503);
      exchange.getResponseHeaders().put(Headers.CONTENT_TYPE, "application/json");
      exchange.getResponseSender().send("{\"error\":\"Too many concurrent snapshots\"}");
      return;
    }
    KeepOpen keepOpen = null;
    try {
      final Route route = resolveRoute(exchange.getRelativePath());
      if (route.error() != null) {
        exchange.setStatusCode(400);
        exchange.getResponseSender().send(route.error());
        return;
      }

      final String databaseName = route.databaseName();
      // The rest of the server's rule, which needs its configuration: the name resolves inside the databases directory
      if (!PostVerifyDatabaseHandler.isServedDatabaseName(httpServer.getServer(), databaseName)) {
        exchange.setStatusCode(400);
        exchange.getResponseSender().send("Invalid database name");
        return;
      }
      // Streaming or hashing the files can last longer than the idle timeout and moves no activity count (issue #15621)
      keepOpen = httpServer.getServer().getDatabaseIdleCloser().keepOpen(databaseName);
      if (route.checksums()) {
        handleChecksums(exchange, databaseName);
        return;
      }

      final var server = httpServer.getServer();
      // One closed because nobody used it is held, and opened again below (issue #15621): a 404 tells the follower that the
      // cluster's leader lost it
      if (!server.isDatabaseOpenOrIdle(databaseName)) {
        sendNotFound(exchange, databaseName);
        return;
      }

      // Read BEFORE the quarantine check below and before the capture further down (issue #8454): every entry up to
      // it is in the copy, provided the copy is not a quarantined one (issue #8468).
      final long appliedIndex = servedAppliedIndex(server);

      // A quarantine skips a committed entry of this database and lets every later entry advance the applied index
      // past it, so the index above would overstate what this copy holds and the installing follower's #8454 check
      // would pass it. Refused before any response header, so the follower reads a clean 503 and retries (issue
      // #8468). Checked AFTER the index read: the apply thread records a quarantine (quarantineDatabase, inside
      // applyWithRetry) before it advances the applied index past the entry it skips, so an index read here that
      // already covers that entry comes with a visible quarantine.
      final DivergenceCause quarantine = servedDatabaseQuarantine(server, databaseName);
      if (quarantine != null) {
        refuseQuarantined(exchange, databaseName, quarantine);
        return;
      }
      final Runnable afterCheckHook = afterQuarantineCheckForTesting;
      if (afterCheckHook != null)
        afterCheckHook.run();

      LogManager.instance().log(this, Level.INFO, "Serving database snapshot for '%s'...", databaseName);

      final DatabaseInternal db = server.getDatabaseForOperator(databaseName);

      // NO PER-DATABASE LOCK HERE (issue #9295): the point-in-time window path suspends nothing, so two followers
      // of the same database are served side by side, each bounded by the concurrencySemaphore. Only the
      // flush-suspension fallback takes suspendLockFor (see streamThroughPointInTimeImage), as it is the one that
      // parks the flush thread.
      //
      // Hold TimeSeries compaction back while the sealed stores are paired with the page image (issue #7337),
      // the same guard FullBackupFormat takes for the same reason (issue #7280) - a snapshot ship is a copy of
      // the database, and it reads .ts.sealed outside every window the page files get. Taken HERE, outside
      // executeInReadLock and outside the flush suspension, because both of those are lock orders a compaction
      // takes the other way round: see FullBackupFormat.pauseCompaction for the cycle each one would close.
      // Released as soon as the sealed bytes are on the wire (see serveSnapshotZip), so the pause spans the
      // pairing and not the transfer.
      //
      // Also BEFORE the response headers are set: a pause that cannot be taken is a refusal, and a refusal has
      // to be answerable. Once the zip headers are out and the exchange is blocking, the only way left to say
      // "no" is to drop the connection, which the follower reads as a transfer that died rather than as one
      // that never started.
      // A server CONFIGURED for the frozen-files fallback (pageSnapshotEnabled=false) queues on the per-database lock
      // BEFORE taking the pause, as it always did, so a queued ship does not hold compaction back while it waits
      // (code review on PR #9296). The lock is reentrant, so the streamer's own take on the fallback branch is a
      // no-op here. A window that fails to open at runtime and falls back lands on the streamer's take instead,
      // AFTER the pause: rare, and the pause is shared so it only delays compaction, never another ship.
      final ReentrantLock configuredFallbackLock = db.getConfiguration().getValueAsBoolean(GlobalConfiguration.PAGE_SNAPSHOT_ENABLED) ?
          null :
          suspendLockFor(databaseName);
      if (configuredFallbackLock != null)
        configuredFallbackLock.lock();
      try {
        final TimeSeriesCompactionPause pause;
        try {
          pause = TimeSeriesCompactionPause.acquire(db, COMPACTION_PAUSE_TIMEOUT_MS);
        } catch (final RuntimeException e) {
          LogManager.instance().log(this, Level.WARNING,
              "Snapshot of '%s' refused: TimeSeries compaction could not be paused (%s)", databaseName, e.getMessage());
          exchange.setStatusCode(503);
          exchange.getResponseHeaders().put(Headers.CONTENT_TYPE, "application/json");
          exchange.getResponseSender().send("{\"error\":\"TimeSeries compaction could not be paused for the snapshot\"}");
          return;
        }

        final String safeName = databaseName.replaceAll("[^a-zA-Z0-9._-]", "_");
        exchange.getResponseHeaders().put(Headers.CONTENT_TYPE, "application/zip");
        exchange.getResponseHeaders().put(Headers.CONTENT_DISPOSITION,
            "attachment; filename=\"" + safeName + "-snapshot.zip\"");
        // Advertise that this stream ends with a completeness manifest (issue #4831) so the follower
        // requires it and rejects a download truncated at a ZIP-entry boundary.
        exchange.getResponseHeaders().put(new HttpString(SnapshotManager.MANIFEST_HEADER), "1");
        // The follower refuses a copy behind the entries it already applied to the one it is replacing (issue #8454),
        // and does not re-apply any TX or schema entry at or below this index once it installs the copy (issue #8579):
        // the index must never run ahead of what the captured copy carries.
        if (appliedIndex != Long.MIN_VALUE)
          exchange.getResponseHeaders().put(new HttpString(SnapshotManager.APPLIED_INDEX_HEADER), String.valueOf(appliedIndex));
        RequestBodyBlockingExchange.start(exchange);

        // CLOSED TWICE ON THE WINDOW PATH, DELIBERATELY: serveSnapshotZip releases the pause the moment the last
        // sealed byte is read, and this is the safety net for every other way out - a throw, a client disconnect,
        // the frozen-files path that never releases early. TimeSeriesCompactionPause.close() is idempotent, so the
        // second close is a no-op rather than an unlock of a lock this thread no longer holds (code review on
        // PR #7474).
        try (pause) {
          streamThroughPointInTimeImage(db, databaseName, pause, suspendLockFor(databaseName), (image, heldPause) -> {
            // CHECKED AGAIN NOW THAT THE IMAGE IS CAPTURED (code review on PR #8484). A quarantine the apply thread
            // recorded between the check above and the capture skipped an entry past the reported index, and on an
            // APPLY_ERROR quarantine later entries can still land in the copy: the follower would then replay the
            // skipped entry onto pages that are already newer and lose it. Nothing has been written yet, so this is
            // still a clean 503.
            final DivergenceCause late = servedDatabaseQuarantine(server, databaseName);
            if (late != null)
              refuseQuarantined(exchange, databaseName, late);
            else
              serveSnapshotZip(exchange, db, databaseName, image, heldPause);
          });
        }
      } finally {
        if (configuredFallbackLock != null)
          configuredFallbackLock.unlock();
      }
    } finally {
      if (keepOpen != null)
        keepOpen.close();
      concurrencySemaphore.release();
    }
  }

  /**
   * Answers 503 for a database this node has quarantined (issue #8468). Also called after the image is captured, once
   * the zip headers are set but before a byte is written, so it replaces them.
   */
  private void refuseQuarantined(final HttpServerExchange exchange, final String databaseName,
      final DivergenceCause cause) {
    LogManager.instance().log(this, Level.WARNING,
        "Snapshot of '%s' refused: the database is quarantined on this node (%s), so its copy is short of a committed "
            + "entry. If this node is the leader, transfer leadership to a healthy node to let followers install it "
            + "(issue #8468)",
        databaseName, cause.getDescription());
    if (exchange.isResponseStarted())
      // Unreachable while nothing has been written. If it ever is reached, the failure is QUIET, not loud: inside the
      // streamer this throw is logged and swallowed by streamThroughPointInTimeImage's executeIgnoringExceptions (or
      // suspendFlushAndExecute's on the fallback). The follower still rejects the copy, because the response then
      // ends without the completeness manifest (#4831)
      throw new IllegalStateException("Snapshot of '" + databaseName + "' refused after its response started");
    exchange.setStatusCode(503);
    exchange.getResponseHeaders().remove(Headers.CONTENT_DISPOSITION);
    exchange.getResponseHeaders().remove(new HttpString(SnapshotManager.MANIFEST_HEADER));
    exchange.getResponseHeaders().remove(new HttpString(SnapshotManager.APPLIED_INDEX_HEADER));
    exchange.getResponseHeaders().put(Headers.CONTENT_TYPE, "application/json");
    exchange.getResponseSender().send(new JSONObject()
        .put("error", "Database '" + databaseName + "' is quarantined on this node and cannot be served as a snapshot")
        .put("cause", cause.name()).toString());
  }

  /**
   * The Raft applied index of the node serving the snapshot (issue #8454), or {@link Long#MIN_VALUE} when it runs no
   * Raft state machine and there is nothing to report. {@code -1} is a real answer - nothing applied yet - and is sent.
   */
  static long servedAppliedIndex(final ArcadeDBServer server) {
    final ArcadeStateMachine stateMachine = servingStateMachine(server);
    return stateMachine != null ? stateMachine.appliedIndexForServedSnapshot() : Long.MIN_VALUE;
  }

  /**
   * Why the node serving the snapshot has quarantined {@code databaseName}, or {@code null} when it has not or runs no
   * Raft state machine (issue #8468). A quarantined copy is short of a committed entry that {@link #servedAppliedIndex}
   * already counts, so it must not be served as the authoritative one.
   */
  static DivergenceCause servedDatabaseQuarantine(final ArcadeDBServer server, final String databaseName) {
    final ArcadeStateMachine stateMachine = servingStateMachine(server);
    return stateMachine != null ? stateMachine.quarantineCause(databaseName) : null;
  }

  private static ArcadeStateMachine servingStateMachine(final ArcadeDBServer server) {
    if (server != null && server.getHA() instanceof RaftHAPlugin plugin) {
      final RaftHAServer raft = plugin.getRaftHAServer();
      return raft != null ? raft.getStateMachine() : null;
    }
    return null;
  }

  /**
   * The database image one snapshot ship archives: the point-in-time page window, and the TimeSeries sealed-store
   * files as they stood at that same point in time.
   * <p>
   * The two halves are one value because they have to be ONE OBSERVATION (issue #7671). {@code schema.json} comes
   * from the window's t0 barrier, and a {@code .ts.sealed} set listed at any later moment can disagree with it -
   * see {@link #streamThroughPointInTimeImage} for what listing them together buys and what it does not.
   * <p>
   * {@code sealedFiles} is immutable and never {@code null}; it is empty for a database with no TimeSeries type. Each
   * entry carries the identity its file had at t0, so a same-named store recreated after t0 is not shipped as the t0
   * one (issue #8738).
   */
  record SnapshotImage(PageSnapshot snapshot, List<ListedSealedStore> sealedFiles) {
  }

  /**
   * Hands {@code streamer} the database image the ship should archive, and owns the difference between the two
   * images in what has to be held still while it is read.
   * <p>
   * <b>The window path holds the database read lock over the CAPTURE, and not over the transfer (issues #7456,
   * #7671).</b> #6075 removed the flush suspension from this path, which stopped a resync throttling ordinary
   * WRITERS; what it left behind was {@code db.executeInReadLock(...)} wrapped around the whole transfer, which
   * blocks DDL - {@code CREATE TYPE}, {@code DROP TYPE}, {@code CREATE INDEX} - for as long as a follower takes to
   * download the database. On a multi-GB leader that is the longest such window in the product.
   * <p>
   * #7456 dropped that lock entirely, on the ground that since #6114 the window carries {@code configuration.json}
   * and {@code schema.json} itself, as bytes captured inside its t0 barrier (see
   * {@link PageSnapshot#getConfigurationFiles()} and {@link #addConfigurationToZip}), leaving the lock nothing to
   * protect. That was not the whole account, and #7671 is the correction: {@link #serveSnapshotZip} also archives
   * the TimeSeries sealed stores, which the window CANNOT carry - {@code TimeSeriesSealedStore} opens
   * {@code <base>.ts.sealed} with raw {@code FileChannel} I/O and never registers it with the {@code FileManager},
   * so it is in neither {@code getFiles()} nor the deferred-deletion protection {@code PageSnapshot} gives a
   * dropped page file. The pairing of that set with the t0 {@code schema.json} was exactly what the read lock used
   * to guarantee, and {@code TimeSeriesCompactionPause} does not: it excludes a compaction, not schema DDL.
   * <p>
   * So the lock comes back over the ONE STEP that needs it - opening the window and listing the sealed stores, in
   * a single read-locked frame - and not over the transfer. A {@code DROP TYPE} can no longer land between t0 and
   * the listing, so the archive's sealed set is the t0 one, and the availability #7456 bought is kept: the lock is
   * held for the barrier plus one {@code File.listFiles}, not for the download. What it does NOT buy is the bytes:
   * a store listed at t0 and deleted before it is read is gone, and {@link #addSealedStoresToZip} fails the ship
   * rather than shipping the hole - see there for why that is the right answer and not a regression.
   * <p>
   * <b>The fallback takes the lock over the whole callback, as it always did.</b> There the page image is the LIVE
   * on-disk one, held still by the refcounted flush suspension (#5068) rather than by a point in time, so the
   * configuration files have to be pinned for as long as they are read - there is no t0 to capture them at. The
   * streamer is handed a {@code null} image on that path, and reads both the configuration and the sealed listing
   * live under that lock. The compaction pause is likewise NOT released early there, which is why the streamer is
   * handed {@code null} for it: the image is only fixed for as long as the suspension lasts, so the pause has to
   * span the whole callback.
   * <p>
   * Exceptions are swallowed on the window path exactly as {@code suspendFlushAndExecute} swallows them on the
   * other, so the handler's contract is identical on both: a transfer that dies mid-stream has already committed
   * its response, and the follower detects the missing manifest (#4831) and retries.
   * <p>
   * Package-private and static so both paths can be driven from a test without an HTTP exchange or a live cluster.
   */
  static void streamThroughPointInTimeImage(final DatabaseInternal db, final String databaseName,
      final TimeSeriesCompactionPause pause, final BiConsumer<SnapshotImage, TimeSeriesCompactionPause> streamer) {
    streamThroughPointInTimeImage(db, databaseName, pause, null, streamer);
  }

  /**
   * As above, with the lock that serializes the flush-suspension FALLBACK (issue #9295), or {@code null} for none.
   * <p>
   * The lock is taken on the fallback branch only. The window path suspends nothing, so two followers of the same
   * database are served concurrently there; the fallback parks the flush thread for the whole transfer, and with the
   * refcounted suspension (#5068) two overlapping ships keep it parked for the union of both windows, which is what
   * serializing them avoids.
   */
  static void streamThroughPointInTimeImage(final DatabaseInternal db, final String databaseName,
      final TimeSeriesCompactionPause pause, final Lock fallbackLock,
      final BiConsumer<SnapshotImage, TimeSeriesCompactionPause> streamer) {
    // #6075: stream the page files through a point-in-time snapshot. Shipping a multi-GB snapshot used to park the
    // flush thread for the whole transfer, which is the longest-lived suspension in the product: dirty pages piled
    // up until FLUSH_SUSPEND_MAX_DEFERRED_RAM and the leader's committers were throttled (issue #4728). The window
    // costs one bounded drain instead, and the archive is exactly as consistent.
    SnapshotImage image = null;
    if (db.getConfiguration().getValueAsBoolean(GlobalConfiguration.PAGE_SNAPSHOT_ENABLED))
      try {
        // #7671: ONE READ-LOCKED FRAME AROUND BOTH HALVES OF THE CAPTURE, AND NOTHING ELSE. The lock is released
        // before a single byte goes to the follower, so DDL still runs alongside the transfer (#7456); what it
        // excludes is a schema change landing BETWEEN the window's t0 and the sealed listing, which is the one
        // ordering neither the t0 barrier nor the compaction pause provides.
        //
        // A LISTING THAT FAILS HERE - AND ONLY HERE, ON THIS BRANCH - LEAVES THE HANDLER BY A DIFFERENT DOOR FROM
        // EVERY OTHER FAILURE ON IT (code review on PR #7708). listSealedStoresOrFail throws a
        // DatabaseOperationException, which is not a PageSnapshotException, so it is not caught below and does not
        // fall back - the fallback lists the same directory and would fail the same way - and it never reaches
        // serveSnapshotZip's swallow, because that code never runs. It propagates out of handleRequest, which
        // declares `throws Exception` and does not catch around handleSnapshot, so Undertow ends the exchange.
        // Every release still happens on the way out: handleSnapshot's `try (pause)` closes the compaction pause,
        // its finally unlocks the per-database suspend lock (when taken), and the outer finally releases the concurrency
        // semaphore. The follower sees a response with no manifest, which is the #4831 check's whole job, and
        // retries - the same recovery as a transfer that dies mid-stream, reached before any bytes were sent.
        //
        // THE FALLBACK BRANCH DOES NOT SHARE THAT DOOR, and an earlier revision of this comment claimed it did.
        // There serveSnapshotZip runs as the callback of suspendFlushAndExecute, which wraps it in
        // CodeUtils.executeIgnoringExceptions("Error during suspend flush", true) - so the identical failure is
        // LOGGED AT SEVERE AND SWALLOWED one frame earlier, under that generic line rather than the message
        // naming the database. The follower's recovery is the same (no manifest, so it rejects and retries); what
        // differs is what an operator greps for with arcadedb.pageSnapshotEnabled=false. Making the two uniform
        // would mean hoisting the fallback's listing out of serveSnapshotZip and handing it to the streamer, and
        // the streamer is handed a null image on that branch precisely so a caller can tell the paths apart
        image = db.executeInReadLock(() -> {
          // ON BOTH SIDES OF THE WINDOW (issue #14339): a save can publish a drop just before or just after it takes schema.json, and
          // only the checksum of the schema it took tells which side the publication is on, see LocalSchema.droppedFilesNotNamedBy
          final LocalSchema schema = db.getSchema().getEmbedded();
          final Map<Path, List<String>> dropsBefore = schema.getPublishedDrops();
          runHook(beforeWindowOpenedForTesting);
          final PageSnapshot window = db.getPageManager().openSnapshot(db);
          try {
            runHook(afterWindowOpenedForTesting);
            final Set<Path> leftOut = LocalSchema.droppedFilesNotNamedBy(schemaJsonOf(window), dropsBefore, schema.getPublishedDrops());
            return new SnapshotImage(window, listSealedStoresOrFail(new File(db.getDatabasePath()), leftOut, databaseName));
          } catch (final RuntimeException | Error e) {
            // A WINDOW THAT NEVER REACHES A STREAMER IS NEVER CLOSED BY ONE: the finally below only covers the
            // image this block returns. SUPPRESSED RATHER THAN REPLACED - a close that fails on the way out must
            // not become the exception the operator reads, because the one that got us here is the one that says
            // what went wrong (code review on PR #7708)
            try {
              window.close();
            } catch (final RuntimeException | Error closeFailure) {
              e.addSuppressed(closeFailure);
            }
            throw e;
          }
        });
      } catch (final PageSnapshotException e) {
        // ONLY A FAILURE TO OPEN THE WINDOW CAN FALL BACK: ONE THAT FAILS MID-STREAM HAS ALREADY PUT BYTES ON
        // THE WIRE, SO IT SURFACES AS A TRANSFER ERROR AND THE FOLLOWER RETRIES (THE MANIFEST CHECK OF #4831
        // MAKES A TRUNCATED DOWNLOAD LOUD RATHER THAN SILENT)
        LogManager.instance().log(SnapshotHttpHandler.class, Level.WARNING,
            "Point-in-time snapshot unusable for '%s' (%s): falling back to suspending the page flush", null,
            databaseName, e.getMessage());
      }

    if (image != null) {
      final SnapshotImage openWindow = image;
      try {
        CodeUtils.executeIgnoringExceptions(() -> streamer.accept(openWindow, pause),
            "Error serving the snapshot of database '" + databaseName + "'", true);
      } finally {
        openWindow.snapshot().close();
      }
    } else {
      // The refcounted suspension (#5068) guarantees the flush thread is parked for this whole read;
      // the lock additionally serializes same-database fallback streams (see perDatabaseSuspendLock).
      if (fallbackLock != null)
        fallbackLock.lock();
      try {
        db.executeInReadLock(() -> {
          db.getPageManager().suspendFlushAndExecute(db, () -> streamer.accept(null, null));
          return null;
        });
      } finally {
        if (fallbackLock != null)
          fallbackLock.unlock();
      }
    }
  }

  /**
   * Answers 404 for a name this node holds no database under. The name is the caller's own text, so the body is declared
   * plain text: nothing that reads the answer takes it for markup.
   */
  private static void sendNotFound(final HttpServerExchange exchange, final String databaseName) {
    exchange.setStatusCode(404);
    exchange.getResponseHeaders().put(Headers.CONTENT_TYPE, "text/plain; charset=UTF-8");
    exchange.getResponseSender().send("Database '" + databaseName + "' not found", StandardCharsets.UTF_8);
  }

  private void handleChecksums(final HttpServerExchange exchange, final String databaseName) throws Exception {
    final var server = httpServer.getServer();
    if (!server.isDatabaseOpenOrIdle(databaseName)) {
      sendNotFound(exchange, databaseName);
      return;
    }

    final DatabaseInternal db = server.getDatabaseForOperator(databaseName);

    // Hold a read lock to keep the configuration files still, and serialize with this handler's other entry
    // point per database (see perDatabaseSuspendLock: only the fallback path below suspends anything, but when
    // it runs, keeping that window as short as possible still matters).
    final ReentrantLock dbSuspendLock = suspendLockFor(databaseName);
    dbSuspendLock.lock();
    try {
      final JSONObject response = computeChecksums(db);
      exchange.getResponseHeaders().put(Headers.CONTENT_TYPE, "application/json");
      exchange.getResponseSender().send(response.toString());
    } catch (final Exception e) {
      exchange.setStatusCode(500);
      exchange.getResponseSender().send("Error computing checksums: " + rootCauseMessage(e));
    } finally {
      dbSuspendLock.unlock();
    }
  }

  /**
   * Builds the {@code /checksums} response, reading the page files through a point-in-time window (#6116).
   * <p>
   * This endpoint was the last reader in the product still freezing the data files with
   * {@code suspendFlushAndExecute} after #6075 migrated the backup, the HA verify and the HA snapshot ship: it
   * reads the database DIRECTORY rather than the registered page files, so it needed the directory-oriented shape
   * of {@link SnapshotManager#computeFileChecksums(File, PageSnapshot)} rather than the verify handler's file-list
   * one. It is a rarely called diagnostic, but on a large database it reads every byte of every file, so on the old
   * path it throttled the leader's committers for its whole duration.
   * <p>
   * Falls back to the suspension exactly as the other consumers do: a window that cannot be opened must degrade to
   * a slower answer, never to no answer. Package-private so the two paths can be driven from a test without an
   * HTTP exchange.
   */
  JSONObject computeChecksums(final DatabaseInternal db) {
    return computeChecksums(db, new File(db.getDatabasePath()));
  }

  /**
   * The same computation against an explicit directory, so a test can drive the listing-then-open race of #7956 -
   * which is a gap between two syscalls and cannot be provoked from outside - through the real handler rather than
   * through the scan alone. Production callers use the overload above; nothing else passes a directory that is not
   * {@code db.getDatabasePath()}.
   */
  JSONObject computeChecksums(final DatabaseInternal db, final File dbDir) {
    final JSONObject response = new JSONObject();

    db.executeInReadLock(() -> {
      if (db.getConfiguration().getValueAsBoolean(GlobalConfiguration.PAGE_SNAPSHOT_ENABLED)) {
        // A LIST PER BRANCH, NOT ONE SHARED: A WINDOW THAT FAILS AFTER THE SCAN HAS NAMED A FILE MUST NOT LEAVE THE
        // FALLBACK'S ANSWER CARRYING IT, FOR THE SAME REASON THE CHECKSUMS THEMSELVES CANNOT BE MIXED
        final List<String> unreadable = new ArrayList<>();
        try (final PageSnapshot snapshot = db.getPageManager().openSnapshot(db)) {
          putChecksums(response, SnapshotManager.computeFileChecksums(dbDir, snapshot, unreadable));
          putUnreadableFiles(response, unreadable);
          return null;
        } catch (final PageSnapshotException e) {
          // THE WINDOW LOST ITS POINT IN TIME (SHADOW CAP BREACH, I/O ERROR): NOTHING HAS BEEN PUT IN THE RESPONSE
          // YET - computeFileChecksums BUILDS THE WHOLE MAP BEFORE IT RETURNS - SO THE FALLBACK BELOW CANNOT MIX
          // SNAPSHOT AND LIVE CHECKSUMS
          LogManager.instance().log(this, Level.WARNING,
              "Point-in-time snapshot unusable for the checksums of database '%s' (%s): falling back to suspending the page flush",
              null, db.getName(), e.getMessage());
        }
      }

      // suspendFlushAndExecute LOGS AND SWALLOWS WHATEVER THE CALLBACK THROWS, SO A FAILURE INSIDE IT WOULD OTHERWISE
      // LEAVE THIS METHOD RETURNING AN EMPTY MAP WITH A 200 - A CALLER COMPARING CHECKSUMS WOULD READ THAT AS
      // "EVERY FILE MATCHES". CARRIED OUT AND RETHROWN SO THE HANDLER STILL ANSWERS 500
      final AtomicReference<Exception> failure = new AtomicReference<>();
      final List<String> unreadable = new ArrayList<>();
      db.getPageManager().suspendFlushAndExecute(db, () -> {
        try {
          putChecksums(response, SnapshotManager.computeFileChecksums(dbDir, null, unreadable));
          putUnreadableFiles(response, unreadable);
        } catch (final Exception e) {
          failure.set(e);
        }
      });
      if (failure.get() != null)
        throw failure.get();
      return null;
    });

    return response;
  }

  private static void putChecksums(final JSONObject response, final Map<String, Long> checksums) {
    for (final Map.Entry<String, Long> entry : checksums.entrySet())
      response.put(entry.getKey(), entry.getValue());
  }

  /**
   * Names the files this answer does NOT cover, under {@link #UNREADABLE_FILES_KEY}, and writes nothing at all when
   * there are none (#7956).
   * <p>
   * The alternative - dropping a vanished file and saying nothing - is the one that cannot be chosen: a comparison
   * walks the keys it HAS, so a map that is silently short of a file is read as agreement about that file. Saying so
   * lets the caller answer "these two nodes match, except that this one could not cover X", which is what
   * {@code PostVerifyDatabaseHandler} reports for the same reason with {@code incompleteSealedStores} (#7338).
   * Absent rather than empty so the common answer keeps exactly the shape it has always had.
   */
  private static void putUnreadableFiles(final JSONObject response, final List<String> unreadableFiles) {
    if (!unreadableFiles.isEmpty())
      response.put(UNREADABLE_FILES_KEY, new JSONArray(unreadableFiles));
  }

  /**
   * Message of the deepest cause, for the 500 body. {@code executeInReadLock} rewraps anything that is not a
   * {@link RuntimeException} into {@code ArcadeDBException("Error in execution in lock", cause)}, whose own message
   * says nothing about what actually failed - so reporting {@code e.getMessage()} would answer a genuine
   * "permission denied on file X" with "Error in execution in lock". The cause chain still carries the real one.
   */
  static String rootCauseMessage(final Throwable error) {
    Throwable deepest = error;
    // BOUNDED, NOT GUARDED ON IDENTITY. A "cause != self" guard only catches a one-element cycle; a chain that
    // loops back through two links (a -> b -> a, which initCause makes possible) would spin forever. A depth cap
    // needs no reference comparison at all and covers every shape of cycle
    for (int depth = 0; depth < MAX_CAUSE_DEPTH && deepest.getCause() != null; depth++)
      deepest = deepest.getCause();
    return deepest.getMessage() != null ? deepest.getMessage() : deepest.toString();
  }

  /**
   * Returns the per-database lock serializing every entry into {@code suspendFlushAndExecute} made by
   * this handler (snapshot ZIP and checksums paths). Since the refcounted suspension of issue #5068 this
   * is not needed for correctness; it is retained to serialize same-database zip streaming and keep each
   * suspension window short (see {@link #perDatabaseSuspendLock}). One lock instance per database name
   * for the lifetime of the handler. Package-private for unit testing.
   */
  ReentrantLock suspendLockFor(final String databaseName) {
    return perDatabaseSuspendLock.computeIfAbsent(databaseName, k -> new ReentrantLock());
  }

  private static boolean carriesClusterToken(final HttpServerExchange exchange) {
    final HeaderValues clusterTokenHeader = exchange.getRequestHeaders().get(PeerRequest.CLUSTER_TOKEN_HEADER);
    return clusterTokenHeader != null && !clusterTokenHeader.isEmpty();
  }

  /**
   * Whether the request's cluster token is this cluster's, through the helper every other cluster-token check uses (issue
   * #9554): read through {@code server.getHA()} alone, the token was missing while the HA plugin was still starting - after Ratis
   * could already be elected leader and asked for a snapshot - and once it had stopped, so a peer's correctly authenticated
   * download was refused.
   */
  private boolean isValidClusterToken(final String providedToken) {
    final String expectedToken = HAServerPlugin.effectiveClusterToken(httpServer.getServer());
    return expectedToken != null && !expectedToken.isBlank() && providedToken != null && MessageDigest.isEqual(
        expectedToken.getBytes(DatabaseFactory.getDefaultCharset()), providedToken.getBytes(DatabaseFactory.getDefaultCharset()))
        && HAServerPlugin.isClusterTokenInForce(httpServer.getServer());
  }

  private ServerSecurityUser authenticate(final HttpServerExchange exchange) {
    // Cluster token auth (inter-node communication)
    // A request carrying a token is authenticated by the token alone: never by the credentials beside it (issue #10827).
    // handleRequest has already answered an invalid one with its own message; checked again so this method holds the rule by itself
    if (carriesClusterToken(exchange)) {
      if (!isValidClusterToken(exchange.getRequestHeaders().getFirst(PeerRequest.CLUSTER_TOKEN_HEADER)))
        return null;
      final ServerSecurityUser rootUser = httpServer.getServer().getSecurity().getUser("root");
      if (rootUser == null)
        LogManager.instance().log(this, Level.SEVERE, "Cluster token valid but 'root' user not found");
      return rootUser;
    }

    final HeaderValues authHeader = exchange.getRequestHeaders().get(Headers.AUTHORIZATION);
    if (authHeader == null || authHeader.isEmpty())
      return null;

    final String auth = authHeader.getFirst();
    // The scheme in any case, as the HTTP API reads it (RFC 9110 11.1, issue #14600): an operator's "basic <credentials>" was
    // refused here although the endpoint challenges with Basic
    if (AbstractServerHttpHandler.hasAuthorizationScheme(auth, AbstractServerHttpHandler.AUTHORIZATION_BASIC)) {
      try {
        final String decoded = new String(
            Base64.getDecoder().decode(auth.substring(AbstractServerHttpHandler.AUTHORIZATION_BASIC.length()).trim()));
        final int colonPos = decoded.indexOf(':');
        if (colonPos > 0) {
          final String userName = decoded.substring(0, colonPos);
          final String password = decoded.substring(colonPos + 1);
          return httpServer.getServer().getSecurity().authenticate(userName, password, null);
        }
      } catch (final Exception e) {
        return null;
      }
    }
    return null;
  }

  private void serveSnapshotZip(final HttpServerExchange exchange, final DatabaseInternal db, final String databaseName,
      final SnapshotImage image, final TimeSeriesCompactionPause pause) {
    final PageSnapshot snapshot = image != null ? image.snapshot() : null;
    // #7671: THE t0 SET ON THE WINDOW PATH, A LIVE LISTING ON THE FALLBACK. The fallback holds the database read
    // lock for this whole callback, so a listing taken here is already paired with the configuration files read
    // under that same lock; the window path has no such lock left, which is why its set was captured with the
    // window (see streamThroughPointInTimeImage)
    final LiveCapture live = image != null ? null : captureLive(db, databaseName);
    final List<ListedSealedStore> sealedFiles = image != null ? image.sealedFiles() : live.sealedFiles();
    final long writeTimeoutMs = httpServer.getServer().getConfiguration().getValueAsLong(GlobalConfiguration.HA_SNAPSHOT_WRITE_TIMEOUT);
    final AtomicBoolean completed = new AtomicBoolean(false);

    // Track the wall-clock time of the last byte written to the follower. The watchdog uses this to
    // detect a *stalled* transfer (no progress within HA_SNAPSHOT_WRITE_TIMEOUT) rather than killing a
    // slow-but-healthy one. A large database can legitimately take longer than the timeout to stream over
    // the network; an absolute deadline would force-close a perfectly fine transfer, surfacing as
    // "Premature EOF" on the follower and an unrecoverable resync loop (issue #4729).
    final AtomicLong lastProgressMs = new AtomicLong(System.currentTimeMillis());

    // Poll a few times within the timeout window so a stall is detected (and the semaphore slot freed)
    // promptly once progress halts, without spinning. Floored at 1s for very small configured timeouts.
    final long pollIntervalMs = Math.max(1_000L, writeTimeoutMs / 4);
    final ScheduledFuture<?> watchdog = scheduleWatchdogOrSkip(completed, lastProgressMs, writeTimeoutMs, pollIntervalMs,
        databaseName, () -> {
          try {
            exchange.getConnection().close();
          } catch (final Exception ignored) {
          }
        });

    // Tell the follower how much it is about to extract (issue #7037) before the response is committed by the
    // first body byte, so a follower short of space refuses at once instead of failing mid-extraction.
    exchange.getResponseHeaders().put(new HttpString(SnapshotManager.UNCOMPRESSED_BYTES_HEADER),
        String.valueOf(estimateUncompressedBytes(db, snapshot, sealedFiles)));

    try (final OutputStream rawOut = exchange.getOutputStream();
        final OutputStream out = new ProgressTrackingOutputStream(rawOut, lastProgressMs);
        final ZipOutputStream zipOut = newSnapshotZipStream(out, httpServer.getServer().getConfiguration())) {

      // Accumulate one manifest record per file actually streamed (name + size + CRC32), written as the
      // final ZIP entry so the follower can detect a truncated download (issue #4831).
      final List<SnapshotManager.ManifestEntry> manifest = new ArrayList<>();

      addConfigurationToZip(zipOut, db, snapshot, live != null ? live.schemaJson() : null, manifest);

      // STREAMED BEFORE THE PAGE FILES, which is what lets the compaction pause be released early on the window
      // path (issue #7337): the page image is already fixed at the window's t0 no matter when its bytes go out,
      // so the span that must exclude a compaction - or, on a follower, a shipped sealed blob - ends with the
      // last sealed byte read. Ordering within the archive is free: the installer extracts by entry name, and
      // only the manifest has to be last.
      addSealedStoresToZip(zipOut, sealedFiles, manifest);

      // addSealedStoresToZip reads its inputs to the end before returning, so nothing is still reading a sealed
      // file here. Null on the frozen-files path, which holds the pause for the whole callback instead.
      if (pause != null)
        pause.close();

      addPageFilesToZip(zipOut, db, snapshot, manifest);

      // Ship the recency marker (issue #5277). last-tx-id.bin is written on a clean close and on WAL
      // rotation, but a follower that receives this database via snapshot and is later force-killed
      // before either happens has no WAL and no marker, so it reports lastTxId=-1 for fully intact
      // data and is needlessly re-installed from a full snapshot at the next cold bootstrap. The
      // LIVE counter is used because the leader's own on-disk copy is stale while the database is
      // open; it is read under the same suspendFlushAndExecute window as the data files above.
      // From a window, the recorded t0 id is the one the shipped pages actually materialise, because the window
      // opens on a fully drained flush queue - strictly better than the live counter, which can name a transaction
      // whose pages are still in the queue.
      final long lastTxId = snapshot != null ?
          snapshot.getLastTxId() :
          ((LocalDatabase) db.getEmbedded()).getLastTransactionId();
      if (lastTxId >= 0)
        addBytesToZip(zipOut, TransactionManager.LAST_TX_ID_FILE_NAME, longToBytes(lastTxId), manifest);

      // Final entry: the manifest. Anything truncated upstream drops this entry, so the follower's
      // "manifest present?" check turns a silently-short archive into a loud, retryable failure.
      final ZipEntry manifestEntry = new ZipEntry(SnapshotManager.MANIFEST_ENTRY_NAME);
      zipOut.putNextEntry(manifestEntry);
      zipOut.write(SnapshotManager.buildManifest(manifest).getBytes(StandardCharsets.UTF_8));
      zipOut.closeEntry();

      zipOut.finish();
      HALog.log(this, HALog.BASIC, "Database snapshot for '%s' sent successfully", databaseName);

    } catch (final Exception e) {
      // A follower that restarts (or whose stall watchdog closed the connection) drops the socket
      // mid-transfer, surfacing here as a broken pipe / connection reset. That is benign and expected:
      // the follower will retry. Log it quietly and do not rethrow (rethrowing would also surface a
      // second SEVERE from the enclosing suspendFlushAndExecute). Genuine errors stay SEVERE and rethrow.
      if (isClientDisconnect(e))
        LogManager.instance().log(this, Level.FINE,
            "Snapshot transfer for '%s' aborted: the follower closed the connection (%s)", databaseName, e.getMessage());
      else {
        LogManager.instance().log(this, Level.SEVERE, "Error serving snapshot for '%s'", e, databaseName);
        throw new RuntimeException(e);
      }
    } finally {
      completed.set(true);
      if (watchdog != null)
        watchdog.cancel(false);
    }
  }

  /**
   * The ZIP stream a snapshot is written through, compressing at {@link GlobalConfiguration#HA_SNAPSHOT_COMPRESSION_LEVEL}.
   * A level outside {@code -1..9} is logged and replaced by the default rather than failing the ship. Package-private
   * for unit testing.
   */
  static ZipOutputStream newSnapshotZipStream(final OutputStream out, final ContextConfiguration configuration) {
    final ZipOutputStream zipOut = new ZipOutputStream(out);
    final int level = configuration.getValueAsInteger(GlobalConfiguration.HA_SNAPSHOT_COMPRESSION_LEVEL);
    if (level >= Deflater.DEFAULT_COMPRESSION && level <= Deflater.BEST_COMPRESSION)
      zipOut.setLevel(level);
    else {
      final int fallback = ((Number) GlobalConfiguration.HA_SNAPSHOT_COMPRESSION_LEVEL.getDefValue()).intValue();
      zipOut.setLevel(fallback);
      if (WARNED_MISCONFIGURED_COMPRESSION_LEVEL.compareAndSet(false, true))
        LogManager.instance().log(SnapshotHttpHandler.class, Level.WARNING,
          "'%s' is set to %d, outside -1..9; using the default (%d)",
          GlobalConfiguration.HA_SNAPSHOT_COMPRESSION_LEVEL.getKey(), level, fallback);
    }
    return zipOut;
  }

  /**
   * Returns {@code true} when the throwable chain indicates the follower closed the connection
   * mid-transfer (broken pipe, connection reset, or a closed channel) - a benign, expected event during
   * a follower restart or after the stall watchdog force-closes the connection - rather than a genuine
   * server-side snapshot error. Package-private and static so the classification is unit-testable.
   */
  static boolean isClientDisconnect(final Throwable t) {
    for (Throwable c = t; c != null; c = c.getCause()) {
      if (c instanceof ClosedChannelException)
        return true;
      if (c instanceof IOException) {
        final String m = c.getMessage();
        if (m != null) {
          final String lower = m.toLowerCase(Locale.ROOT);
          if (lower.contains("broken pipe") || lower.contains("connection reset")
              || lower.contains("connection closed") || lower.contains("connection abort"))
            return true;
        }
      }
    }
    return false;
  }

  /**
   * Uncompressed bytes of the files {@link #serveSnapshotZip} is about to stream: the same file set, sized the same
   * way (a page-snapshot file is its page count times its page size, everything else its on-disk length). An
   * estimate rather than a promise - a fallback-path file can still grow before it is read - which is all the
   * follower's up-front space check needs (issue #7037). Package-private for unit testing.
   * <p>
   * {@code sealedFiles} is the sealed set the ship is ABOUT TO STREAM, never a fresh listing of the directory
   * (issue #7671). On the window path those differ: the archive carries the set captured at t0, so announcing the
   * live one would describe an archive nobody sends - the same mistake #7456 corrected for the configuration
   * files, one file set further on. It is therefore a required argument rather than one this method can default:
   * a convenience overload that listed the directory itself existed here and, once {@code serveSnapshotZip} always
   * had a captured set to pass, nothing but tests called it - so it was removed, because the only thing it could
   * still do was hand a future caller the answer #7671 is about (issue #7726).
   */
  static long estimateUncompressedBytes(final DatabaseInternal db, final PageSnapshot snapshot,
      final List<ListedSealedStore> sealedFiles) {
    long total = 0L;

    // #7456: SIZED THE SAME WAY THE ENTRIES ARE PRODUCED - from the window when there is one, off the filesystem
    // only on the fallback (see addConfigurationToZip). Sizing the configuration off the filesystem while
    // streaming the window's copy would announce a figure for an archive nobody sends, and the follower's
    // up-front space check (#7037) is the one consumer
    if (snapshot != null) {
      for (final PageSnapshot.SnapshotConfigFile config : snapshot.getConfigurationFiles())
        total += config.size();
      for (final PageSnapshot.SnapshotFile file : snapshot.getFiles())
        if (isShippedPageFile(file.fileName()) && !isShippedEmpty(file.fileName()))
          total += file.size();
    } else {
      final File configFile = ((LocalDatabase) db.getEmbedded()).getConfigurationFile();
      if (configFile.exists())
        total += configFile.length();

      final File schemaFile = ((LocalSchema) db.getSchema()).getConfigurationFile();
      if (schemaFile.exists())
        total += schemaFile.length();

      for (final ComponentFile file : new ArrayList<>(db.getFileManager().getFiles()))
        if (file != null && isShippedPageFile(file.getFileName()) && !isShippedEmpty(file.getFileName()))
          total += file.getOSFile().length();
    }

    // THE SIZE AT t0, WHICH IS THE ONLY SIZE A SEALED ENTRY CAN SHIP WITH: addSealedStoresToZip fails the ship on a
    // store whose size moved since (issue #8738)
    for (final ListedSealedStore sealedFile : sealedFiles)
      total += sealedFile.size();

    return total + Long.BYTES; // the last-tx-id marker
  }

  /**
   * What the fallback of {@link #serveSnapshotZip} ships of the live files: {@code schema.json} read once, {@code null} when it is
   * missing or a symbolic link (see {@link #addFileToZip}), and the sealed stores beside it, without the sealed file of a dropped type
   * that is still on disk and that those bytes do not name (issue #14339).
   */
  record LiveCapture(byte[] schemaJson, List<ListedSealedStore> sealedFiles) {
  }

  static LiveCapture captureLive(final DatabaseInternal db, final String databaseName) {
    final LocalSchema schema = db.getSchema().getEmbedded();
    final Map<Path, List<String>> dropsBefore = schema.getPublishedDrops();
    final byte[] schemaJson = readLiveSchemaJson(schema, databaseName);
    final Set<Path> leftOut = LocalSchema.droppedFilesNotNamedBy(schemaJson, dropsBefore, schema.getPublishedDrops());
    return new LiveCapture(schemaJson, listSealedStoresOrFail(new File(db.getDatabasePath()), leftOut, databaseName));
  }

  /** The live {@code schema.json}, {@code null} when it is missing or a symbolic link (see {@link #addFileToZip}). */
  private static byte[] readLiveSchemaJson(final LocalSchema schema, final String databaseName) {
    final Path schemaFile = schema.getConfigurationFile().toPath();
    try {
      return Files.exists(schemaFile) && !Files.isSymbolicLink(schemaFile) ? Files.readAllBytes(schemaFile) : null;
    } catch (final IOException e) {
      throw new DatabaseOperationException("Cannot read the schema of database '" + databaseName + "' to ship it", e);
    }
  }

  private static void runHook(final Runnable hook) {
    if (hook != null)
      hook.run();
  }

  /** The {@code schema.json} the window took, {@code null} when it took none. */
  private static byte[] schemaJsonOf(final PageSnapshot window) {
    for (final PageSnapshot.SnapshotConfigFile config : window.getConfigurationFiles())
      if (LocalSchema.SCHEMA_FILE_NAME.equals(config.fileName()))
        return config.content();
    return null;
  }

  /**
   * The sealed-store listing this handler uses, which refuses to answer "this database has none" for a directory
   * it could not read (code review on PR #7708).
   * <p>
   * {@link TimeSeriesSealedStore#listSealedFiles(File)} maps an unreadable directory to an EMPTY array, which is
   * the right answer for a caller that only wants to iterate whatever is there. For this one it is the very
   * failure #7671 is about, reached by a different road: a listing that failed - a permission change, a transient
   * I/O error, a directory that went away - would let the ship archive a {@code schema.json} declaring a
   * TIMESERIES type with no sealed-store entry beside it, and the completeness manifest of #4831 would certify
   * that archive, exactly as a {@code DROP TYPE} race used to. So the {@code ...OrNull} variant is used instead,
   * for the reason its own javadoc gives, and the same way {@code PostVerifyDatabaseHandler.collectSealedStores}
   * uses it (#7338).
   * <p>
   * Refusing costs one retried transfer. Answering "none" costs a follower that installs a database whose schema
   * it cannot load, and reports success.
   * <p>
   * Each store is listed with its file's identity at this moment, which {@link #addSealedStoresToZip} checks before
   * and after streaming it (issue #8738).
   * <p>
   * Package-private and static so the refusal can be driven from a test without an HTTP exchange.
   */
  static List<ListedSealedStore> listSealedStoresOrFail(final File databaseDirectory, final Set<Path> leftOut,
      final String databaseName) {
    final List<ListedSealedStore> sealedFiles = ListedSealedStore.listOrNull(databaseDirectory, leftOut);
    if (sealedFiles == null)
      throw new DatabaseOperationException("Cannot list the directory of database '" + databaseName
          + "' to archive its TimeSeries sealed stores: a snapshot taken on the assumption that there are none "
          + "would declare every TIMESERIES type without its data");
    return sealedFiles;
  }

  /**
   * Archives the TimeSeries sealed stores, and FAILS THE SHIP when one of them is no longer there (issue #7671).
   * <p>
   * They are here at all because neither of {@link #serveSnapshotZip}'s page enumerations can reach them:
   * {@code TimeSeriesSealedStore} opens {@code <base>.ts.sealed} with raw {@code FileChannel} I/O and never
   * registers it with the {@code FileManager}, so it is absent from {@code getFiles()} and from the window's file
   * list alike, and without this a snapshot-syncing follower receives only the mutable buckets (issue #4382).
   * <p>
   * <b>Why a missing file is fatal here and skipped for a page file.</b> {@code sealedFiles} is the set that
   * existed at the point in time this archive describes - listed with the window under the database read lock on
   * the window path, listed under the read lock the callback holds on the fallback one. Every name in it belonged
   * to a type the {@code schema.json} in this very archive declares. A file that has gone away since is a
   * {@code DROP TYPE} that landed after that point (or a repair, #7475), and skipping it the way
   * {@link #addFileToZip} skips a missing page file would hand the follower a database whose schema declares a
   * TIMESERIES type with no sealed store - the #6356 / #6839 state, arriving by construction rather than by
   * corruption - with the completeness manifest of #4831 certifying it, because a file that was never added is
   * never missed. A symlinked store is refused for the same reason and by the same rule: what must not happen is
   * an archive that silently does not carry a store its schema declares.
   * <p>
   * <b>A store whose path names a different file fails the ship too (issue #8738).</b> A TimeSeries type dropped and
   * recreated under the same name after t0 leaves the listed path naming the NEW {@code .ts.sealed}: it reads cleanly,
   * and archived next to the t0 {@code schema.json} and page files it ships the follower an empty (or foreign) sealed
   * store for a type whose t0 data lives in the pages - an archive that describes no state the leader ever had, which
   * the manifest would certify. So each store is checked against the identity it had when listed, once after it is
   * opened and once after it is read; see {@link ListedSealedStore}.
   * <p>
   * Failing lands on the path the ship already has for a transfer that dies mid-stream: the manifest is not
   * written, the follower rejects the download (#4831) and retries, and the retry opens its window AFTER the drop,
   * so the second attempt is coherent. The cost is one wasted transfer in the rare case; the alternative is a
   * follower that installs an incoherent database and reports success.
   * <p>
   * Package-private and static so the pairing can be driven from a test without an HTTP exchange or a live cluster.
   */
  static void addSealedStoresToZip(final ZipOutputStream zipOut, final List<ListedSealedStore> sealedFiles,
      final List<SnapshotManager.ManifestEntry> manifest) throws Exception {
    for (final ListedSealedStore sealedFile : sealedFiles)
      try {
        // NO exists() PRE-CHECK: the open below is the check, so there is no window between asking and reading in
        // which the file can still go away silently
        addSealedStoreToZip(zipOut, sealedFile, manifest);
      } catch (final FileNotFoundException e) {
        // ONLY FileNotFoundException, WHICH IS THE ONLY "GONE" THIS CALL CAN RAISE: addSealedStoreToZip reaches the
        // file through Files.isSymbolicLink, which answers false rather than throwing on an I/O error, then
        // FileInputStream, and ListedSealedStore maps its own NoSuchFileException to this type. A NoSuchFileException
        // arm here would read as a second way for a store to vanish and there is none (code review on PR #7708). Any
        // other IOException - a real disk error, or a store REPLACED since t0 (#8738), which carries its own
        // message - already fails the ship, just without this sentence
        throw new FileNotFoundException("TimeSeries sealed store '" + sealedFile.name()
            + "' went away after the snapshot's point in time: the archive would declare its type without its data ("
            + e.getMessage() + ")");
      }
  }

  /**
   * Streams one sealed store into the ZIP, refusing a symlink and a file that is not the one listed at t0 (issues
   * #7671, #8738). The manifest entry is added only once the identity has been re-checked AFTER the read, so a store
   * rewritten while it streamed fails the ship rather than being certified. Its ZIP entry is already in the stream by
   * then, which is acceptable only because the failure aborts the ship: the manifest is never written, so the follower
   * rejects the whole download (#4831, pinned by {@code SnapshotManifestVerificationTest}).
   */
  private static void addSealedStoreToZip(final ZipOutputStream zipOut, final ListedSealedStore sealedFile,
      final List<SnapshotManager.ManifestEntry> manifest) throws Exception {
    final Path filePath = sealedFile.file().toPath();
    if (Files.isSymbolicLink(filePath))
      throw new IOException("Refusing to archive the symlink '" + filePath
          + "': the entry's content would come from a path this archive does not name");

    // OPENED - AND THE IDENTITY CHECKED - BEFORE THE ENTRY IS STARTED, so a store replaced before the read fails
    // without leaving a half-written entry behind
    final SnapshotManager.ManifestEntry entry = streamEntry(zipOut, sealedFile.name(), sealedFile.open());
    sealedFile.verifyUnchanged(entry.size());
    manifest.add(entry);
  }

  /**
   * Archives the page files of the ship: the window's files when there is one, the registered files frozen on disk
   * otherwise - the same two sources {@link #estimateUncompressedBytes} sizes.
   * <p>
   * An index-compaction temporary ({@code temp_*}) is registered, so both sources carry it, but it is skipped (issue
   * #8019): the shipped {@code schema.json} still names the files it has not replaced yet, because
   * {@code removeTempSuffix()} runs before the schema switches over, and on the follower nothing would ever register
   * or delete it. See {@link #isShippedPageFile(String)}.
   * <p>
   * Package-private and static so both branches can be driven from a test without an HTTP exchange.
   */
  static void addPageFilesToZip(final ZipOutputStream zipOut, final DatabaseInternal db, final PageSnapshot snapshot,
      final List<SnapshotManager.ManifestEntry> manifest) throws Exception {
    if (snapshot != null) {
      for (final PageSnapshot.SnapshotFile file : snapshot.getFiles())
        if (isShippedPageFile(file.fileName())) {
          if (isShippedEmpty(file.fileName()))
            addBytesToZip(zipOut, file.fileName(), EMPTY_ENTRY, manifest);
          else
            addStreamToZip(zipOut, file.fileName(), snapshot.newInputStream(file.fileId()), manifest);
        }
    } else
      for (final ComponentFile file : new ArrayList<>(db.getFileManager().getFiles()))
        if (file != null && isShippedPageFile(file.getFileName())) {
          if (isShippedEmpty(file.getFileName())) {
            final File osFile = file.getOSFile();
            // THE SAME EXISTENCE AND SYMLINK RULES addFileToZip APPLIES, SO THE TWO KINDS OF ENTRY CANNOT DISAGREE
            // ABOUT WHICH REGISTERED FILES THE ARCHIVE NAMES
            if (osFile.exists() && !Files.isSymbolicLink(osFile.toPath()))
              addBytesToZip(zipOut, osFile.getName(), EMPTY_ENTRY, manifest);
          } else
            addFileToZip(zipOut, file.getOSFile(), manifest);
        }
  }

  /**
   * Whether a shipped page file goes out as an EMPTY entry rather than with its pages: an LSM vector index's
   * {@code .vecgraph} component (issue #9758). Every node builds that graph itself, on the inner instance and without
   * the WAL (issues #8292, #8905), and vouches for it with plain side files - the {@code .vecgraphfp} manifest, the
   * {@code .vecordmap} ordinal map and the {@code .vecpq} product quantization - that no snapshot carries. Shipped
   * with its pages, the graph landed on the follower with no manifest beside it, which the index reads as "persisted
   * by a version older than #6106" and reuses on the node count alone: an unverified reuse in a healthy cluster, or
   * wasted bytes when the index is PRODUCT-quantized and the missing {@code .vecpq} forces a rebuild anyway.
   * <p>
   * Shipped EMPTY rather than skipped, which is the state of a freshly created index on every node: the follower
   * keeps the component registered under the leader's file id, so the id space it allocates from stays the leader's,
   * and its first search builds a graph of its own - with a manifest - from the vectors the index pages DO carry.
   * <p>
   * Matched by the final extension ({@link NodeLocalFiles#isVectorGraphComponentFileName}), so a bucket of a type merely
   * named {@code vecgraph} is still shipped in full.
   */
  static boolean isShippedEmpty(final String fileName) {
    return NodeLocalFiles.isVectorGraphComponentFileName(fileName);
  }

  /**
   * Whether a registered page file belongs in the snapshot ZIP: every one except an index-compaction temporary
   * (issue #8019). The ONE predicate both {@link #addPageFilesToZip} and {@link #estimateUncompressedBytes} apply, so
   * the size announced to the follower's space check (#7037) cannot drift from the archive actually sent.
   * <p>
   * Deliberately applied here and not in {@code PageManager.openSnapshot}: the full backup reads the same window, and
   * what a backup archive contains is a separate contract (the backup half is #8848).
   * <p>
   * Nor anything under the columnar projection root (plan 3, Task 22): the projection is node-local derived state that a
   * follower rebuilds after an install. It is not a registered file today; the guard keeps a later change from shipping it.
   */
  static boolean isShippedPageFile(final String fileName) {
    return !PaginatedComponent.isTemporaryFileName(fileName) && !ColumnarStore.isProjectionEntry(fileName);
  }

  /**
   * Archives {@code configuration.json} and {@code schema.json}, from the window when there is one and off the
   * filesystem when there is not (issue #7456).
   * <p>
   * <b>Window path.</b> The two files come from {@link PageSnapshot#getConfigurationFiles()} as bytes captured
   * inside the window's t0 barrier (#6114), so they describe the very page set the rest of this archive carries: a
   * {@code schema.json} read off the filesystem afterwards can name a bucket created after t0, whose file the
   * window does not contain, and the only thing that used to make that safe was the database read lock this path no
   * longer holds (see {@link #streamThroughPointInTimeImage}). A file that did not exist at t0 is simply absent
   * from the list, which is the same "no entry rather than an empty one" the {@code exists()} checks below produce.
   * <p>
   * <b>Fallback path.</b> With no t0 there is nothing to have captured, so the live files are read under the read
   * lock the fallback still takes.
   * <p>
   * <b>The symlink refusal of {@link #addFileToZip} therefore applies to the fallback only</b>, and that is a
   * deliberate change of behaviour rather than an oversight. A symlinked {@code schema.json} used to be dropped
   * from the archive entirely, which ships the follower a database with no schema; the window reads it with
   * {@code Files.readAllBytes} and so carries the target's bytes. What the refusal defends against - an archive
   * entry whose content came from an attacker-chosen path - does not arise here: the entry name is one of two
   * fixed ones, and the bytes are the leader's own live configuration, which is exactly what the ship exists to
   * transfer. {@code FullBackupFormat} has behaved this way on its window path since #6114; this aligns the ship
   * with it.
   * <p>
   * Package-private and static so both branches can be driven from a test without an HTTP exchange.
   */
  static void addConfigurationToZip(final ZipOutputStream zipOut, final DatabaseInternal db,
      final PageSnapshot snapshot, final List<SnapshotManager.ManifestEntry> manifest) throws Exception {
    addConfigurationToZip(zipOut, db, snapshot, snapshot != null ? null : readLiveSchemaJson(db.getSchema().getEmbedded(), db.getName()),
        manifest);
  }

  /**
   * @param liveSchemaJson on the fallback path, the {@code schema.json} {@link #captureLive} read, whose sealed stores the ship carries
   */
  static void addConfigurationToZip(final ZipOutputStream zipOut, final DatabaseInternal db, final PageSnapshot snapshot,
      final byte[] liveSchemaJson, final List<SnapshotManager.ManifestEntry> manifest) throws Exception {
    if (snapshot != null) {
      for (final PageSnapshot.SnapshotConfigFile config : snapshot.getConfigurationFiles())
        addBytesToZip(zipOut, config.fileName(), config.content(), manifest);
      return;
    }

    final File configFile = ((LocalDatabase) db.getEmbedded()).getConfigurationFile();
    if (configFile.exists())
      addFileToZip(zipOut, configFile, manifest);

    if (liveSchemaJson != null)
      addBytesToZip(zipOut, LocalSchema.SCHEMA_FILE_NAME, liveSchemaJson, manifest);
  }

  /**
   * Streams a single file into the ZIP and, on success, appends its {@link SnapshotManager.ManifestEntry}
   * (name + uncompressed size + CRC32) to {@code manifest}. The CRC and size are computed inline from the
   * exact bytes streamed (via {@link CheckedInputStream}), so they describe what the follower actually
   * receives rather than a separate re-read of the file. Skipped files (absent or symlink) contribute no
   * manifest entry, matching what is sent.
   * <p>
   * Skipping is what the page files and the fallback configuration want: a page file absent at t0 has no content at
   * t0, and the follower's manifest check is over what WAS added. It is not survivable for a TimeSeries sealed store,
   * whose absence the archive's own {@code schema.json} contradicts, so those go through
   * {@link #addSealedStoresToZip} instead, which refuses rather than skips (issues #7671, #8738).
   */
  private static void addFileToZip(final ZipOutputStream zipOut, final File inputFile,
      final List<SnapshotManager.ManifestEntry> manifest) throws Exception {
    if (!inputFile.exists())
      return;
    final Path filePath = inputFile.toPath();
    if (Files.isSymbolicLink(filePath)) {
      LogManager.instance().log(SnapshotHttpHandler.class, Level.WARNING, "Skipping symlink in snapshot: %s", filePath);
      return;
    }
    addStreamToZip(zipOut, inputFile.getName(), new FileInputStream(inputFile), manifest);
  }

  /**
   * Streams a point-in-time page file into the ZIP and appends its manifest record. The size and CRC are computed
   * from the exact bytes streamed, so they describe what the follower receives.
   */
  private static void addStreamToZip(final ZipOutputStream zipOut, final String name, final InputStream input,
      final List<SnapshotManager.ManifestEntry> manifest) throws Exception {
    manifest.add(streamEntry(zipOut, name, input));
  }

  /**
   * The one place a streamed ZIP entry is written: consumes and closes {@code input}, and returns the manifest record
   * (name + uncompressed size + CRC32 of the exact bytes streamed) WITHOUT adding it, so a caller with a check to run
   * after the read - a sealed store's identity (#8738) - can decide whether the entry is certified.
   */
  private static SnapshotManager.ManifestEntry streamEntry(final ZipOutputStream zipOut, final String name,
      final InputStream input) throws Exception {
    final CRC32 crc = new CRC32();
    final long size;
    try (final InputStream in = input; final CheckedInputStream cis = new CheckedInputStream(in, crc)) {
      zipOut.putNextEntry(new ZipEntry(name));
      size = cis.transferTo(zipOut);
    }
    zipOut.closeEntry();
    return new SnapshotManager.ManifestEntry(name, size, crc.getValue());
  }

  /**
   * Writes an in-memory payload as a ZIP entry and appends its manifest record. Used for entries
   * synthesized at snapshot time (e.g. the {@code last-tx-id.bin} recency marker, issue #5277) whose
   * on-disk counterpart on the leader is stale while the database is open.
   */
  private static void addBytesToZip(final ZipOutputStream zipOut, final String name, final byte[] payload,
      final List<SnapshotManager.ManifestEntry> manifest) throws Exception {
    final ZipEntry entry = new ZipEntry(name);
    zipOut.putNextEntry(entry);
    zipOut.write(payload);
    zipOut.closeEntry();
    final CRC32 crc = new CRC32();
    crc.update(payload);
    manifest.add(new SnapshotManager.ManifestEntry(name, payload.length, crc.getValue()));
  }

  /** Big-endian 8-byte encoding, matching {@code DataOutputStream.writeLong} used by TransactionManager. */
  private static byte[] longToBytes(final long value) {
    return ByteBuffer.allocate(8).putLong(value).array();
  }

  /**
   * Returns {@code true} when a snapshot transfer should be force-closed because no bytes have been
   * written for at least {@code writeTimeoutMs}. This is a stall check (idle time since the last write),
   * not an absolute deadline, so a large but actively-progressing transfer is never killed (issue #4729).
   * Package-private and static so the decision can be unit-tested independently of the HTTP exchange.
   */
  static boolean isSnapshotWriteStalled(final long lastProgressMs, final long nowMs, final long writeTimeoutMs) {
    return nowMs - lastProgressMs >= writeTimeoutMs;
  }

  /**
   * Schedules a periodic stall watchdog that force-closes the connection (via {@code onStall}) only when
   * the transfer has made no progress for {@code writeTimeoutMs}. Returns the {@link ScheduledFuture} the
   * caller cancels once the transfer completes. Package-private so the watchdog wiring is unit-testable
   * with a fake close action.
   */
  static ScheduledFuture<?> scheduleStallWatchdog(final ScheduledExecutorService executor,
      final AtomicBoolean completed, final AtomicLong lastProgressMs, final long writeTimeoutMs,
      final long pollIntervalMs, final String databaseName, final Runnable onStall) {
    return executor.scheduleWithFixedDelay(() -> {
      if (completed.get())
        return;
      final long now = System.currentTimeMillis();
      if (isSnapshotWriteStalled(lastProgressMs.get(), now, writeTimeoutMs)) {
        LogManager.instance().log(SnapshotHttpHandler.class, Level.WARNING,
            "Snapshot write for '%s' stalled for %dms with no progress, closing connection to release semaphore slot",
            databaseName, now - lastProgressMs.get());
        onStall.run();
      }
    }, pollIntervalMs, pollIntervalMs, TimeUnit.MILLISECONDS);
  }

  /**
   * Calls {@link #scheduleStallWatchdog}, degrading to an unmonitored transfer (returns {@code null})
   * instead of propagating {@link RejectedExecutionException} when {@code watchdogExecutor} has already
   * been shut down. {@code ArcadeDBServer.stopInternal()} stops plugins - which shuts down this handler's
   * executor via {@code close()} - before it stops the HTTP server, so a request already in flight, or one
   * accepted in that window, can reach this call after the executor is shut down; the raw
   * {@code scheduleWithFixedDelay} call throws synchronously in that case, before this method's caller's
   * try block is even entered (issue #5890 follow-up; same fix shape as
   * {@code PostVerifyDatabaseHandler#submitPeerQuery}). {@code close()} only fires during shutdown, so
   * losing the stall watchdog for the rest of this one transfer is an acceptable tradeoff. Package-private
   * for unit testing.
   */
  ScheduledFuture<?> scheduleWatchdogOrSkip(final AtomicBoolean completed, final AtomicLong lastProgressMs,
      final long writeTimeoutMs, final long pollIntervalMs, final String databaseName, final Runnable onStall) {
    try {
      return scheduleStallWatchdog(watchdogExecutor, completed, lastProgressMs, writeTimeoutMs, pollIntervalMs,
          databaseName, onStall);
    } catch (final RejectedExecutionException e) {
      LogManager.instance().log(this, Level.FINE,
          "Snapshot watchdog rejected for '%s': the handler is shutting down, transfer proceeds unmonitored", databaseName);
      return null;
    }
  }

  /**
   * {@link OutputStream} wrapper that records the wall-clock time of the most recent write into a shared
   * {@link AtomicLong}, letting the snapshot watchdog tell a stalled transfer apart from a slow-but-healthy
   * one. Each successful write to the delegate refreshes {@code lastProgressMs}; the watchdog force-closes
   * the connection only when no progress is made within HA_SNAPSHOT_WRITE_TIMEOUT (issue #4729).
   * Package-private for unit testing.
   */
  static final class ProgressTrackingOutputStream extends FilterOutputStream {
    private final AtomicLong lastProgressMs;

    ProgressTrackingOutputStream(final OutputStream out, final AtomicLong lastProgressMs) {
      super(out);
      this.lastProgressMs = lastProgressMs;
    }

    @Override
    public void write(final int b) throws IOException {
      out.write(b);
      lastProgressMs.set(System.currentTimeMillis());
    }

    @Override
    public void write(final byte[] b, final int off, final int len) throws IOException {
      // FilterOutputStream.write(byte[],int,int) relays byte-by-byte; override to write the whole chunk
      // in one call (throughput) and record progress once per chunk instead of once per byte.
      out.write(b, off, len);
      lastProgressMs.set(System.currentTimeMillis());
    }

    @Override
    public void flush() throws IOException {
      out.flush();
    }
  }
}
