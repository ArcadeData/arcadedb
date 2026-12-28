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
package com.arcadedb;

import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.LocalDatabase;
import com.arcadedb.database.async.DatabaseAsyncExecutorImpl;
import com.arcadedb.engine.FileManager;
import com.arcadedb.engine.PageManager;
import com.arcadedb.engine.ScanReadAheadBudget;
import com.arcadedb.log.LogManager;
import com.arcadedb.query.sql.executor.QueryAdmissionGate;
import com.arcadedb.query.sql.executor.QueryHeapBudget;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.utility.FileUtils;
import com.sun.management.OperatingSystemMXBean;

import javax.management.MBeanServer;
import javax.management.ObjectName;
import java.io.*;
import java.lang.management.*;
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.logging.*;

public class Profiler {
  public static final Profiler INSTANCE = new Profiler();

  /**
   * Keys of the per-database counters that only ever grow while a database is open, in the order of the accumulator
   * array below. Read from {@link DatabaseInternal#getStats()}.
   */
  private static final String[] DB_STAT_KEYS = { "writeTx", "readTx", "txRollbacks", "createRecord", "readRecord",
      "updateRecord", "deleteRecord", "queries", "commands", "scanType", "scanBucket", "iterateType", "iterateBucket",
      "countType", "countBucket", "indexCompactions", "recountPublishesRefused", "lightEdgeCensusFallbacks" };

  // Indexes into the per-database accumulator array. Entries [0, MONOTONIC_STATS) are the ones carried across a
  // database close (see retainedStats); the rest are instantaneous and are re-read from the open databases only.
  private static final int STAT_WRITE_TX          = 0;
  private static final int STAT_READ_TX           = 1;
  private static final int STAT_TX_ROLLBACKS      = 2;
  private static final int STAT_CREATE_RECORD     = 3;
  private static final int STAT_READ_RECORD       = 4;
  private static final int STAT_UPDATE_RECORD     = 5;
  private static final int STAT_DELETE_RECORD     = 6;
  private static final int STAT_QUERIES           = 7;
  private static final int STAT_COMMANDS          = 8;
  private static final int STAT_SCAN_TYPE         = 9;
  private static final int STAT_SCAN_BUCKET       = 10;
  private static final int STAT_ITERATE_TYPE      = 11;
  private static final int STAT_ITERATE_BUCKET    = 12;
  private static final int STAT_COUNT_TYPE        = 13;
  private static final int STAT_COUNT_BUCKET      = 14;
  private static final int STAT_INDEX_COMPACTIONS = 15;
  // #9235: count() recomputes a bucket could not cache because a replicated apply wrote it without its lock during
  // the scan (#8649). Monotonic, and inside the retained range: a follower whose counters keep being refused is
  // exactly the one an operator alerts on, and a close must not make that history disappear.
  private static final int STAT_RECOUNT_PUBLISHES_REFUSED = 16;
  // #10100: lightweight-edge census builds that failed, each leaving every edge of one list to walk it alone. Monotonic and
  // inside the retained range, for the reason above: the databases that keep failing are the ones an operator alerts on.
  private static final int STAT_LIGHT_EDGE_CENSUS_FALLBACKS = 17;
  private static final int STAT_WAL_PAGES_WRITTEN = 18;
  private static final int STAT_WAL_BYTES_WRITTEN = 19;
  // #6526: monotonic, and it belongs INSIDE the retained range - a durability-flag flipper is exactly the kind of
  // caller (a bulk load through GraphBatch) that opens a database, does its work and closes it, so a counter that
  // went back to zero on that close would be zero every time anybody looked at it.
  private static final int STAT_ASYNC_BOUNDARY_COMMITS = 20;
  // #10509: the group commit (commits that shared a WAL flush, and the flushes) and the commit file locks (releases and their
  // hold time, hand-offs to a waiting commit and their time). Monotonic, the times in microseconds: their rates divide into
  // the average hold and hand-off, which is what a queue of commits on one type grows on
  private static final int STAT_WAL_GROUP_COMMITS = 21;
  private static final int STAT_WAL_GROUP_COMMIT_SYNCS = 22;
  private static final int STAT_COMMIT_LOCK_HOLDS = 23;
  private static final int STAT_COMMIT_LOCK_HOLD_MICROS = 24;
  private static final int STAT_COMMIT_LOCK_HAND_OFFS = 25;
  private static final int STAT_COMMIT_LOCK_HAND_OFF_MICROS = 26;
  private static final int MONOTONIC_STATS        = 27;
  private static final int STAT_WAL_TOTAL_FILES   = 27;
  private static final int STAT_OPEN_FILES        = 28;
  private static final int STAT_MAX_OPEN_FILES    = 29;
  private static final int STAT_ASYNC_QUEUE       = 30;
  private static final int STAT_ASYNC_PARALLEL    = 31;
  // #6526 review round 4: instantaneous, and firmly on this side of MONOTONIC_STATS - it returns to zero as the
  // retired workers finish, so carrying it across a close would make a gauge that only ever grows.
  private static final int STAT_ASYNC_RETIRING    = 32;
  private static final int STATS_COUNT            = 33;

  /**
   * Registered database INSTANCES, compared by identity.
   * <p>
   * Not a {@link LinkedHashSet}: {@code LocalDatabase.equals}/{@code hashCode} are derived from the database PATH, so
   * an equals-based set treats a closed instance and a freshly reopened one on the same path as the same element.
   * That breaks this class in both directions - {@link #registerDatabase} would silently no-op on the reopened
   * instance while a stale one was still present (its counters then never counted at all), and
   * {@link #unregisterDatabase} would fold the stale instance's counters a second time and evict the LIVE database
   * from the registry. What the profiler tracks is instances, so the set has to compare by identity. Iteration order
   * is now unspecified, which no reader depends on: every use is a sum or a size.
   */
  private final Set<DatabaseInternal> databases = Collections.newSetFromMap(new IdentityHashMap<>());

  /**
   * The monotonic contribution of every database that has been closed or dropped since JVM start.
   * <p>
   * #5636: summing only the currently registered databases made the JVM-wide totals go BACKWARDS on a close, and a
   * Prometheus counter that decreases is read as a counter <i>reset</i> - so every database close fabricated a rate()
   * spike on the next scrape, and Studio showed the query/transaction counters visibly drop. Folding the departing
   * database's counters in here keeps each exported total monotonic for the JVM's lifetime, which is what
   * {@code arcadedb.engine.*} being exported as Micrometer counters requires.
   */
  private final long[] retainedStats = new long[MONOTONIC_STATS];

  /**
   * The last {@code {absolute, canonical}} pair {@link #diskSpaceDirectory()} computed, or null before the first
   * call. Volatile rather than synchronized: it is a pure function of its first element, so a reader that misses a
   * write only pays for one more canonicalisation.
   * <p>
   * Deliberately safe WITHOUT a lock, rather than safe because of one. Both current readers reach it under this
   * class's instance monitor - {@link #toJSON()} and {@link #dumpMetrics} are {@code synchronized} and the class is
   * used as {@link #INSTANCE} - but this field is {@code static}, so a future caller that is neither would still be
   * correct: the worst a race costs is a duplicated canonicalisation, and the array is published whole.
   */
  private static volatile File[] canonicalDiskSpaceDirectory;

  /**
   * The overlay {@link #diskSpaceDirectory()} reads the database directory through when no server has published
   * its own (see {@link #publishedDiskSpaceSettings}). An empty
   * {@link ContextConfiguration} is a pure proxy for the process-wide settings - it holds nothing and nothing here
   * writes to it - so one shared instance is what a per-call {@code new} was already asking for.
   * <p>
   * <b>Never write to it.</b> A {@code setValue} here would be a process-wide override installed by whoever happened
   * to be reading a disk figure, which is not what any caller of this class means to do.
   */
  private static final ContextConfiguration GLOBAL_SETTINGS = new ContextConfiguration(); // READ-ONLY: see above

  /**
   * The configurations of the servers running in this JVM, in start order (issue #7869). A server publishes its own
   * {@link ContextConfiguration} here on start and withdraws it on stop, because that is where
   * {@code arcadedb.server.databaseDirectory} set in {@code config/server-configuration.json} lands: the file never
   * reaches the {@link GlobalConfiguration} enum, so {@link #GLOBAL_SETTINGS} alone measured the enum default while
   * the databases sat on another filesystem.
   * <p>
   * A list rather than one slot because a JVM can run more than one server (embedded HA, tests): the profiler is a
   * singleton and reports ONE directory, the most recently started server's, and stopping that one hands the report
   * back to the one still running rather than to the enum default. Guarded by its own monitor; the read path goes
   * through {@link #diskSpaceSettings} and never takes it.
   */
  private static final List<ContextConfiguration> publishedDiskSpaceSettings = new ArrayList<>();

  /** The last entry of {@link #publishedDiskSpaceSettings}, or {@link #GLOBAL_SETTINGS} when none is published. */
  private static volatile ContextConfiguration diskSpaceSettings = GLOBAL_SETTINGS;

  protected Profiler() {
  }

  public synchronized void registerDatabase(final DatabaseInternal database) {
    databases.add(database);
  }

  /**
   * Synchronized like the rest of the class: {@code databases} is a plain {@link LinkedHashSet}, so removing from it
   * while {@link #toJSON()} iterates it was a data race.
   * <p>
   * This does mean a close can now wait on an in-flight snapshot. That exposure is not new in kind - the paired
   * {@link #registerDatabase} on the open path has always had it - and every stat source read under the monitor is
   * lock-free, so no database lock can be on the other side of the wait.
   */
  public synchronized void unregisterDatabase(final DatabaseInternal database) {
    if (!databases.contains(database))
      // ALREADY UNREGISTERED: DO NOT FOLD ITS COUNTERS IN TWICE
      return;

    // CAPTURE BEFORE REMOVING, NOT AFTER. Removing first and folding second leaves a window in which a throw from
    // accumulateMonotonic drops the database out of `databases` with its contribution never folded into
    // retainedStats - so the next scrape is LOWER than the last, which a Prometheus counter reads as a reset and
    // turns into a fabricated rate() spike. That is the exact artifact this baseline exists to prevent, so the
    // ordering below closes the window rather than relying on the read not to fail.
    final long[] departing = new long[STATS_COUNT];
    boolean captured = false;
    try {
      accumulateMonotonic(departing, database);
      captured = true;
    } catch (final Exception e) {
      // THE CALLER IS MID-CLOSE: A STAT SOURCE ALREADY TORN DOWN MUST NOT TAKE THE CLOSE PATH DOWN WITH IT. The
      // database still has to leave the registry - keeping it would make every later toJSON() throw on the same
      // dead source - so this one case genuinely does decrease the totals, and on a typed counter that reads as a
      // reset. The loss is PERMANENT, not transient: this database's contribution never enters the baseline, so
      // every later total is lower by it forever. That is still monotonic - the totals only ever grow from there -
      // so it costs accuracy, not the counter contract. Logged at WARNING, not FINE: it is the only path that can
      // still produce the artifact, and an operator seeing an unexplained rate spike needs this line to explain it.
      LogManager.instance()
          .log(this, Level.WARNING, "Could not retain the profiler counters of a closing database: the engine "
              + "totals will step back by its contribution, which appears as a counter reset in Prometheus", e);
    }

    databases.remove(database);

    if (captured)
      for (int i = 0; i < MONOTONIC_STATS; i++)
        retainedStats[i] += departing[i];
  }

  /**
   * Sums the per-database counters of every open database on top of the retained baseline of the closed ones.
   * Shared by {@link #toJSON()} and {@link #dumpMetrics(PrintStream)} so the two cannot drift apart.
   * <p>
   * Deliberately NOT guarded per database, unlike the fold in {@link #unregisterDatabase}. Skipping a database whose
   * stat sources are mid-teardown would drop its contribution from this one snapshot and restore it on the next -
   * a transient DIP, which is exactly the counter-reset artifact this whole change exists to eliminate. Letting the
   * read throw instead surfaces as a failed scrape, which Prometheus already handles by carrying the last value
   * forward. A wrong number is worse than a missing one here.
   * <p>
   * That holds for the MONOTONIC sources. The open-file gauges are different: the file manager is read with no open check
   * ({@link #fileManagerOf}), because {@link DatabaseInternal#getFileManager()} refuses from the start of a close while the
   * database stays registered until its end, so every snapshot taken during a close used to fail on a database that was only
   * being counted (#15075). {@link FileManager#getStats()} is documented to stay callable after the close.
   */
  private long[] collectDatabaseStats() {
    final long[] acc = new long[STATS_COUNT];
    System.arraycopy(retainedStats, 0, acc, 0, MONOTONIC_STATS);

    for (final DatabaseInternal db : databases) {
      // The WAL map comes back from the fold rather than being re-read: TransactionManager.getStats() allocates a
      // fresh HashMap and walks the active WAL pool on every call, and logFiles lives in the same map as the two
      // monotonic WAL counters.
      final Map<String, Object> walStats = accumulateMonotonic(acc, db);
      acc[STAT_WAL_TOTAL_FILES] += statOf(walStats, "logFiles");

      final FileManager.FileManagerStats fStats = fileManagerOf(db).getStats();
      acc[STAT_OPEN_FILES] += fStats.totalOpenFiles;
      acc[STAT_MAX_OPEN_FILES] += fStats.maxOpenFiles;

      // asyncIfExists(), never db.async(): that accessor CREATES the executor, worker threads included, so a
      // metrics scrape used to grow a full pool on every open database that had never touched the async API
      // (issue #6526 review). A database with no executor has no queue and no workers, which is what the two
      // readings below now say instead of what asking the question made true.
      final DatabaseAsyncExecutorImpl async = asyncIfExists(db);
      final DatabaseAsyncExecutorImpl.DBAsyncStats asyncStats = async != null ? async.getStats() : null;
      acc[STAT_ASYNC_QUEUE] += asyncStats != null ? asyncStats.queueSize : 0L;
      // #6533: this used to be a plain assignment, so with more than one database open the exported reading was
      // whichever database the identity-hashed iteration happened to visit last - not a sum, and unstable between
      // consecutive scrapes of an unchanged server. Summed like every other entry in this array: the JVM-wide
      // question this answers is "how many async worker threads does this process have", matching asyncQueueLength.
      acc[STAT_ASYNC_PARALLEL] += async != null ? async.getParallelLevel() : 0L;
      acc[STAT_ASYNC_RETIRING] += asyncStats != null ? asyncStats.retiringWorkers : 0L;
    }
    return acc;
  }

  /**
   * Adds one database's monotonic counters into {@code acc}. Deliberately touches only the two stat sources that stay
   * readable after a close ({@link DatabaseInternal#getStats()} reads a plain counter holder, and
   * {@code TransactionManager.getStats()} guards a retired WAL pool), so {@link #unregisterDatabase} can reuse it.
   *
   * @return the WAL stat map it read, so a caller that also needs the instantaneous {@code logFiles} count out of it
   *         does not pay for a second {@code TransactionManager.getStats()}. {@code logFiles} cannot join the fold
   *         itself - it is a current count, not a total, so carrying it across a close would inflate it forever.
   */
  private Map<String, Object> accumulateMonotonic(final long[] acc, final DatabaseInternal db) {
    final Map<String, Object> dbStats = db.getStats();
    for (int i = 0; i < DB_STAT_KEYS.length; i++)
      acc[i] += statOf(dbStats, DB_STAT_KEYS[i]);

    final Map<String, Object> walStats = db.getTransactionManager().getStats();
    acc[STAT_WAL_PAGES_WRITTEN] += statOf(walStats, "pagesWritten");
    acc[STAT_WAL_BYTES_WRITTEN] += statOf(walStats, "bytesWritten");
    acc[STAT_WAL_GROUP_COMMITS] += statOf(walStats, "groupCommits");
    acc[STAT_WAL_GROUP_COMMIT_SYNCS] += statOf(walStats, "groupCommitSyncs");
    acc[STAT_COMMIT_LOCK_HOLDS] += statOf(walStats, "commitLockHolds");
    acc[STAT_COMMIT_LOCK_HOLD_MICROS] += TimeUnit.NANOSECONDS.toMicros(statOf(walStats, "commitLockHoldNanos"));
    acc[STAT_COMMIT_LOCK_HAND_OFFS] += statOf(walStats, "commitLockHandOffs");
    acc[STAT_COMMIT_LOCK_HAND_OFF_MICROS] += TimeUnit.NANOSECONDS.toMicros(statOf(walStats, "commitLockHandOffNanos"));

    // #6526: DatabaseAsyncExecutorImpl.getStats() is lock-free and documented to stay callable on a shut-down
    // executor, which is the property this method requires of every source it reads - unregisterDatabase() calls it
    // on a database that is already closing. And it is reached through asyncIfExists() rather than db.async() for a
    // second reason that only this path has: this runs ON THE CLOSE, after the close has already shut down whatever
    // executor existed, so creating one here would leave its worker threads running with nothing left to stop them.
    final DatabaseAsyncExecutorImpl async = asyncIfExists(db);
    if (async != null)
      acc[STAT_ASYNC_BOUNDARY_COMMITS] += async.getStats().forcedBoundaryCommits;
    return walStats;
  }

  /**
   * The database's asynchronous executor <b>if it already has one</b>, and {@code null} otherwise. Every database in
   * the registry is a {@link LocalDatabase} - it is what registers itself - so the check is a formality that keeps
   * this class honest rather than a cast that assumes.
   */
  private static DatabaseAsyncExecutorImpl asyncIfExists(final DatabaseInternal db) {
    return db instanceof final LocalDatabase local ? local.getAsyncIfExists() : null;
  }

  /**
   * The file manager of a registered database, read for its counters only. A database stays in the registry until the END of its
   * close - after the page flush, the file close and the WAL close - while {@link DatabaseInternal#getFileManager()} refuses from the
   * START of it, so a snapshot taken in between (a scrape of {@code /prometheus}, {@code GET /api/v1/server}) threw
   * {@code DatabaseIsClosedException} for a database it was only counting. The counters of {@link FileManager#getStats()} are plain
   * reads that stay valid after the close, and the open-file figure of a closing database is simply what it holds at that moment.
   */
  private static FileManager fileManagerOf(final DatabaseInternal db) {
    return db instanceof final LocalDatabase local ? local.getFileManagerWhileFenced() : db.getFileManager();
  }

  /**
   * Reads one numeric out of a stat map. Every accumulated stat goes through here so none of them can be the one
   * written with a hard {@code (Long)} cast: {@link #collectDatabaseStats()} is called from {@link #toJSON()}, which
   * has no try/catch around it, so a stat source that ever changed its boxed type would take a metrics scrape down
   * rather than misreport a number.
   */
  private static long statOf(final Map<String, Object> stats, final String key) {
    final Object value = stats.get(key);
    return value instanceof Number n ? n.longValue() : 0L;
  }

  public synchronized JSONObject toJSON() {
    final JSONObject json = new JSONObject();

    final long[] dbStats = collectDatabaseStats();
    final long totalOpenFiles = dbStats[STAT_OPEN_FILES];
    final long maxOpenFiles = dbStats[STAT_MAX_OPEN_FILES];
    final long walPagesWritten = dbStats[STAT_WAL_PAGES_WRITTEN];
    final long walBytesWritten = dbStats[STAT_WAL_BYTES_WRITTEN];
    final long walTotalFiles = dbStats[STAT_WAL_TOTAL_FILES];
    final long asyncQueueLength = dbStats[STAT_ASYNC_QUEUE];
    final long asyncParallelLevel = dbStats[STAT_ASYNC_PARALLEL];
    final long asyncForcedBoundaryCommits = dbStats[STAT_ASYNC_BOUNDARY_COMMITS];
    final long asyncRetiringWorkers = dbStats[STAT_ASYNC_RETIRING];

    final long writeTx = dbStats[STAT_WRITE_TX];
    final long readTx = dbStats[STAT_READ_TX];
    final long txRollbacks = dbStats[STAT_TX_ROLLBACKS];
    final long createRecord = dbStats[STAT_CREATE_RECORD];
    final long readRecord = dbStats[STAT_READ_RECORD];
    final long updateRecord = dbStats[STAT_UPDATE_RECORD];
    final long deleteRecord = dbStats[STAT_DELETE_RECORD];
    final long queries = dbStats[STAT_QUERIES];
    final long commands = dbStats[STAT_COMMANDS];
    final long scanType = dbStats[STAT_SCAN_TYPE];
    final long scanBucket = dbStats[STAT_SCAN_BUCKET];
    final long iterateType = dbStats[STAT_ITERATE_TYPE];
    final long iterateBucket = dbStats[STAT_ITERATE_BUCKET];
    final long countType = dbStats[STAT_COUNT_TYPE];
    final long countBucket = dbStats[STAT_COUNT_BUCKET];
    final long indexCompactions = dbStats[STAT_INDEX_COMPACTIONS];
    final long recountPublishesRefused = dbStats[STAT_RECOUNT_PUBLISHES_REFUSED];
    final long lightEdgeCensusFallbacks = dbStats[STAT_LIGHT_EDGE_CENSUS_FALLBACKS];

    // PageManager is a JVM-wide singleton; counters are global, not per-DB.
    // Reading them once outside the loop avoids multiplying by databases.size().
    final PageManager.PPageManagerStats pStats = PageManager.INSTANCE.getStats();
    final long readCacheUsed = pStats.readCacheRAM;
    final long cacheMax = pStats.maxRAM;
    final long pagesRead = pStats.pagesRead;
    final long pagesReadSize = pStats.pagesReadSize;
    final long pagesWritten = pStats.pagesWritten;
    final long pagesWrittenSize = pStats.pagesWrittenSize;
    final int pageFlushQueueLength = pStats.pageFlushQueueLength;
    final long pageCacheHits = pStats.cacheHits;
    final long pageCacheMiss = pStats.cacheMiss;
    final long concurrentModificationExceptions = pStats.concurrentModificationExceptions;
    final long edgeAppendMerges = pStats.edgeAppendMerges;
    final long txPageSlotMerges = pStats.txPageSlotMerges;
    final long edgeListHeadMerges = pStats.edgeListHeadMerges;
    final long mergesDeclinedByCoverage = pStats.mergesDeclinedByCoverage;
    final long chunkChainReadRevalidations = pStats.chunkChainReadRevalidations;
    final long chunkChainReadRetries = pStats.chunkChainReadRetries;
    final long evictionRuns = pStats.evictionRuns;
    final long pagesEvicted = pStats.pagesEvicted;
    final int readCachePages = pStats.readCachePages;
    final int writeCachePages = 0;

    json.put("readCacheUsed", new JSONObject().put("space", readCacheUsed));
    json.put("cacheMax", new JSONObject().put("space", cacheMax));
    json.put("pagesRead", new JSONObject().put("count", pagesRead));
    json.put("pagesWritten", new JSONObject().put("count", pagesWritten));
    json.put("pagesReadSize", new JSONObject().put("space", pagesReadSize));
    json.put("pagesWrittenSize", new JSONObject().put("space", pagesWrittenSize));
    json.put("pageFlushQueueLength", new JSONObject().put("value", pageFlushQueueLength));
    // The per-database companion (#6281): pageFlushQueueLength is a sum across databases and no longer comparable
    // with arcadedb.pageFlushQueue, while this one is exactly what that setting bounds.
    json.put("pageFlushQueueMaxPerDatabase", new JSONObject().put("value", pStats.pageFlushQueueMaxPerDatabase));
    json.put("asyncQueueLength", new JSONObject().put("value", asyncQueueLength));
    json.put("asyncParallelLevel", new JSONObject().put("count", asyncParallelLevel));
    // #6526: how often a durability-flag change (setTransactionUseWAL()/setTransactionSync()) cut an async worker's
    // batch transaction short. #6511 traded the pool teardown for this extra commit; this is what makes the trade
    // measurable instead of something to reconstruct from logs after an incident.
    json.put("asyncForcedBoundaryCommits", new JSONObject().put("count", asyncForcedBoundaryCommits));
    // #6526 review round 4: "value", not "count" - this one goes back down, so it is a gauge. Persistently non-zero
    // is a worker a lowered parallel level retired and that never finished draining; a resize never interrupts one.
    json.put("asyncRetiringWorkers", new JSONObject().put("value", asyncRetiringWorkers));
    json.put("pageCacheHits", new JSONObject().put("count", pageCacheHits));
    json.put("pageCacheMiss", new JSONObject().put("count", pageCacheMiss));
    json.put("totalOpenFiles", new JSONObject().put("count", totalOpenFiles));
    json.put("maxOpenFiles", new JSONObject().put("count", maxOpenFiles));
    json.put("walPagesWritten", new JSONObject().put("count", walPagesWritten));
    json.put("walBytesWritten", new JSONObject().put("space", walBytesWritten));
    json.put("walTotalFiles", walTotalFiles);
    // #10509: commits per shared WAL flush (arcadedb.txWalGroupCommit), and the average hold and hand-off of the commit locks
    json.put("walGroupCommits", new JSONObject().put("count", dbStats[STAT_WAL_GROUP_COMMITS]));
    json.put("walGroupCommitSyncs", new JSONObject().put("count", dbStats[STAT_WAL_GROUP_COMMIT_SYNCS]));
    json.put("commitLockHolds", new JSONObject().put("count", dbStats[STAT_COMMIT_LOCK_HOLDS]));
    json.put("commitLockHoldTime", new JSONObject().put("count", dbStats[STAT_COMMIT_LOCK_HOLD_MICROS]));
    json.put("commitLockHandOffs", new JSONObject().put("count", dbStats[STAT_COMMIT_LOCK_HAND_OFFS]));
    json.put("commitLockHandOffTime", new JSONObject().put("count", dbStats[STAT_COMMIT_LOCK_HAND_OFF_MICROS]));
    json.put("concurrentModificationExceptions", new JSONObject().put("count", concurrentModificationExceptions));
    // #5608: the three page-merge counters travel WITH concurrentModificationExceptions on purpose - a merge that
    // stops firing shows up as conflicts here and declines there, and neither half means anything alone.
    json.put("edgeAppendMerges", new JSONObject().put("count", edgeAppendMerges));
    json.put("txPageSlotMerges", new JSONObject().put("count", txPageSlotMerges));
    // #11498: the same-record twin of txPageSlotMerges - two transactions that both moved a vertex's edge-list head
    json.put("edgeListHeadMerges", new JSONObject().put("count", edgeListHeadMerges));
    json.put("mergesDeclinedByCoverage", new JSONObject().put("count", mergesDeclinedByCoverage));
    // #6217: the read-path twin of txPageSlotMerges - a chunked read that met a moved page and completed anyway -
    // and, next to it, the reads that had to restart because the record itself had moved.
    json.put("chunkChainReadRevalidations", new JSONObject().put("count", chunkChainReadRevalidations));
    json.put("chunkChainReadRetries", new JSONObject().put("count", chunkChainReadRetries));

    json.put("writeTx", new JSONObject().put("count", writeTx));
    json.put("readTx", new JSONObject().put("count", readTx));
    json.put("txRollbacks", new JSONObject().put("count", txRollbacks));
    json.put("createRecord", new JSONObject().put("count", createRecord));
    json.put("readRecord", new JSONObject().put("count", readRecord));
    json.put("updateRecord", new JSONObject().put("count", updateRecord));
    json.put("deleteRecord", new JSONObject().put("count", deleteRecord));
    json.put("queries", new JSONObject().put("count", queries));
    // #8591: THE HEAP THE BUFFERS OF THE RUNNING QUERIES HOLD RESERVED, AGAINST THE BUDGET THEY SHARE
    json.put("queryHeapReserved", new JSONObject().put("space", QueryHeapBudget.getReservedBytes()));
    json.put("queryHeapReservedPeak", new JSONObject().put("space", QueryHeapBudget.getPeakReservedBytes()));
    json.put("queryHeapBudget", new JSONObject().put("space", QueryHeapBudget.getLimitBytes()));
    json.put("queryHeapRefusals", new JSONObject().put("count", QueryHeapBudget.getRefusals()));
    // #9404: BATCHES A SCAN READ WITH ITS READ-AHEAD REDUCED BECAUSE THE BUDGET WAS NEARLY FULL: A REASON FOR A SLOW SCAN
    json.put("queryHeapScanShrinks", new JSONObject().put("count", QueryHeapBudget.getScanBatchesShrunk()));
    json.put("scanReadAheadReserved", new JSONObject().put("space", ScanReadAheadBudget.getReservedBytes()));
    json.put("scanReadAheadReservedPeak", new JSONObject().put("space", ScanReadAheadBudget.getPeakReservedBytes()));
    json.put("scanReadAheadLimit", new JSONObject().put("space", ScanReadAheadBudget.getLimitBytes()));
    // #9518: THE REQUESTS OF REMOTE CLIENTS THE ADMISSION GATE STARTED, KEPT WAITING AND REFUSED
    final QueryAdmissionGate admissionGate = QueryAdmissionGate.getInstance();
    json.put("queryAdmissionRunning", new JSONObject().put("value", admissionGate.getRunning()));
    json.put("queryAdmissionQueued", new JSONObject().put("value", admissionGate.getQueued()));
    json.put("queryAdmissionAdmitted", new JSONObject().put("count", admissionGate.getAdmitted()));
    json.put("queryAdmissionAdmittedAfterWaiting", new JSONObject().put("count", admissionGate.getAdmittedAfterWaiting()));
    json.put("queryAdmissionRefused", new JSONObject().put("count", admissionGate.getRefused()));
    json.put("queryAdmissionHeapDeferrals", new JSONObject().put("count", admissionGate.getHeapDeferrals()));
    // IN MS, LIKE snapshotBarrierTime
    json.put("queryAdmissionWaitTime", new JSONObject().put("count", admissionGate.getTotalWaitNanos() / 1_000_000));
    json.put("commands", new JSONObject().put("count", commands));
    json.put("scanType", new JSONObject().put("count", scanType));
    json.put("scanBucket", new JSONObject().put("count", scanBucket));
    json.put("iterateType", new JSONObject().put("count", iterateType));
    json.put("iterateBucket", new JSONObject().put("count", iterateBucket));
    json.put("countType", new JSONObject().put("count", countType));
    json.put("countBucket", new JSONObject().put("count", countBucket));
    json.put("evictionRuns", new JSONObject().put("count", evictionRuns));
    json.put("pagesEvicted", new JSONObject().put("count", pagesEvicted));
    json.put("readCachePages", new JSONObject().put("count", readCachePages));
    json.put("writeCachePages", new JSONObject().put("count", writeCachePages));
    json.put("indexCompactions", new JSONObject().put("count", indexCompactions));
    // #9235: a follower whose count(*) keeps being a full scan shows up here as a steadily climbing rate (#8649)
    json.put("recountPublishesRefused", new JSONObject().put("count", recountPublishesRefused));
    // #10100: a climbing rate is a database whose super-node lists are being walked edge by edge instead of counted once
    json.put("lightEdgeCensusFallbacks", new JSONObject().put("count", lightEdgeCensusFallbacks));

    // #6116: the point-in-time snapshot windows of #6075. The five instantaneous readings are per-window state and
    // go back to zero when the last window closes (so they must never be read as counters, #5636); the three totals
    // that follow are JVM-wide and monotonic. deferredRAM (#6087) travels with them because it is the same question
    // asked of the OTHER path: what a reader that froze the files is costing the writers right now.
    json.put("snapshotWindowsOpen", new JSONObject().put("value", pStats.snapshotWindowsOpen));
    json.put("snapshotShadowedPages", new JSONObject().put("value", pStats.snapshotShadowedPages));
    json.put("snapshotShadowSize", new JSONObject().put("space", pStats.snapshotShadowBytes));
    json.put("snapshotShadowSpilledSize", new JSONObject().put("space", pStats.snapshotShadowSpilledBytes));
    json.put("snapshotShadowUsagePerc", new JSONObject().put("perc", pStats.snapshotShadowUsagePerc));
    json.put("snapshotOldestWindowAge", new JSONObject().put("value", pStats.snapshotOldestWindowMillis));
    json.put("snapshotWindowsOpened", new JSONObject().put("count", pStats.snapshotWindowsOpened));
    json.put("snapshotWindowsInvalidated", new JSONObject().put("count", pStats.snapshotWindowsInvalidated));
    // #6125: the split of the line above, because the two reasons take an operator to different places, plus the
    // timer over the t0 barrier - the one stall the snapshot path still has, and until now the only thing about it
    // that was reported was a WARNING when it gave up.
    json.put("snapshotWindowsOverflowed", new JSONObject().put("count", pStats.snapshotWindowsOverflowed));
    json.put("snapshotWindowsFailed", new JSONObject().put("count", pStats.snapshotWindowsFailed));
    json.put("snapshotPreImagesCaptured", new JSONObject().put("count", pStats.snapshotPreImagesCaptured));
    json.put("snapshotBarriers", new JSONObject().put("count", pStats.snapshotBarriers));
    json.put("snapshotBarrierTime", new JSONObject().put("count", pStats.snapshotBarrierMillis));
    json.put("snapshotBarrierMaxTime", new JSONObject().put("value", pStats.snapshotBarrierMaxMillis));
    json.put("snapshotBarriersInexact", new JSONObject().put("count", pStats.snapshotBarriersInexact));
    // #6132: a barrier that gave up before publishing a window leaves no other trace - every other snapshot counter
    // needs a window to exist, and the consumer's fallback still completes the backup, just by throttling the writers
    json.put("snapshotBarriersFailed", new JSONObject().put("count", pStats.snapshotBarriersFailed));
    json.put("snapshotBarriersFailedSuspend", new JSONObject().put("count", pStats.snapshotBarriersFailedSuspend));
    json.put("snapshotBarriersFailedFlush", new JSONObject().put("count", pStats.snapshotBarriersFailedFlush));
    json.put("deferredRAM", new JSONObject().put("space", pStats.deferredRAMBytes));
    json.put("pageFlushQueueWaits", new JSONObject().put("count", pStats.flushQueueWaits));

    // #7223: the databases' filesystem, not the JVM working directory, and usable rather than free space - the same
    // measurement #7124 fixed in ServerMonitor. This is the copy that actually reaches an operator, through
    // GET /api/v1/server and the Studio disk bar.
    final File diskDir = diskSpaceDirectory();
    final long freeSpace = diskDir.getUsableSpace();
    final long totalSpace = diskDir.getTotalSpace();
    final float freeSpacePerc = totalSpace > 0 ? freeSpace * 100F / totalSpace : 0F;

    // #7266: how much of the volume is ALLOCATED, reported rather than left to the reader to subtract. The three
    // File readings do not agree on what the blocks a filesystem reserves for root are: getTotalSpace() counts them
    // in the total, getFreeSpace() counts them as free, and getUsableSpace() counts them as neither. So
    // `total - usable` - which is what the Studio card computed - charges that reservation, 5% of an ext4 by
    // default, to the databases: a 100 GB volume holding 1 GB reported around 6 GB used, a constant offset an
    // operator watching the card for growth reads as data. `total - free` is the pair that describes the same
    // thing, and is what df calls Used. diskFreeSpace stays usable space on purpose: "how much room is left" is a
    // different question, and the answer to it is the one this process can actually write into.
    final long usedSpace = Math.max(0L, totalSpace - diskDir.getFreeSpace());

    json.put("diskFreeSpace", new JSONObject().put("space", freeSpace));
    json.put("diskUsedSpace", new JSONObject().put("space", usedSpace));
    json.put("diskTotalSpace", new JSONObject().put("space", totalSpace));
    json.put("diskFreeSpacePerc", new JSONObject().put("perc", freeSpacePerc));
    // Which filesystem the three figures above describe. Without it the reader cannot tell a nearly-full data
    // volume from a nearly-full root filesystem, which is the first thing they need to know.
    json.put("diskDirectory", new JSONObject().put("value", diskDir.getPath()));

    json.put("gcTime", new JSONObject().put("count", getGarbageCollectionTime()));

    final Runtime runtime = Runtime.getRuntime();
    json.put("ramHeapUsed", new JSONObject().put("space", runtime.totalMemory() - runtime.freeMemory()));
    json.put("ramHeapMax", new JSONObject().put("space", runtime.maxMemory()));
    json.put("ramHeapAvailablePerc",
        new JSONObject().put("perc",
            (runtime.maxMemory() - (runtime.totalMemory() - runtime.freeMemory())) * 100F / runtime.maxMemory()));

    try {
      final MBeanServer mbs = ManagementFactory.getPlatformMBeanServer();
      final ObjectName osMBeanName = ObjectName.getInstance(ManagementFactory.OPERATING_SYSTEM_MXBEAN_NAME);

      if (mbs.isInstanceOf(osMBeanName, "com.sun.management.OperatingSystemMXBean")) {
        final long osTotalMem = ((Number) mbs.getAttribute(osMBeanName, "TotalPhysicalMemorySize")).longValue();
        final long osUsedMem = osTotalMem - ((Number) mbs.getAttribute(osMBeanName, "FreePhysicalMemorySize")).longValue();

        json.put("ramOsUsed", new JSONObject().put("space", osUsedMem));
        json.put("ramOsTotal", new JSONObject().put("space", osTotalMem));

        final double cpuLoad = ManagementFactory.getPlatformMXBean(
            OperatingSystemMXBean.class).getCpuLoad();
        json.put("cpuLoad", new JSONObject().put("perc", cpuLoad * 100));
      }

      final sun.management.HotspotRuntimeMBean hotSpotRunTime = sun.management.ManagementFactoryHelper.getHotspotRuntimeMBean();
      json.put("jvmSafePointTime", new JSONObject().put("value", hotSpotRunTime.getTotalSafepointTime()));
      json.put("jvmSafePointCount", new JSONObject().put("count", hotSpotRunTime.getSafepointCount()));
      json.put("jvmAvgSafePointTime",
          new JSONObject().put("value", hotSpotRunTime.getTotalSafepointTime() / (float) hotSpotRunTime.getSafepointCount()));

    } catch (final Throwable e) {
      // JMX NOT AVAILABLE, AVOID OS DATA
    }

    json.put("totalDatabases", new JSONObject().put("count", databases.size()));
    json.put("cpuCores", new JSONObject().put("count", Runtime.getRuntime().availableProcessors()));

    final String osName = System.getProperty("os.name");
    final String osVersion = System.getProperty("os.version");
    final String vmName = System.getProperty("java.vm.name");
    final String vmVendorVersion = System.getProperty("java.vendor.version");
    final String vmVersion = System.getProperty("java.version");
    json.put("configuration", new JSONObject().put("description",
        osName + " " + osVersion + " - " + (vmName != null ? vmName : "Java") + " " + vmVersion + " " + (vmVendorVersion != null ?
            "(" + vmVendorVersion + ")" :
            "")));

    return json;
  }

  /**
   * Makes the disk figures describe the database directory {@code configuration} names (issue #7869). Called by a
   * server once its configuration file is loaded, so that {@code GET /api/v1/server}, the Studio disk card and the
   * server's own low-disk warning read the directory through the same {@link ContextConfiguration}. The
   * configuration is read on every report rather than copied, so a later change to the setting is followed.
   * <p>
   * The most recent publication wins. Pair every call with {@link #withdrawDiskSpaceConfiguration}; a {@code null}
   * is ignored. Publications are tracked by identity, so two servers constructed with the SAME
   * {@link ContextConfiguration} instance share one entry: the first of them to stop withdraws it for both.
   */
  public static void publishDiskSpaceConfiguration(final ContextConfiguration configuration) {
    if (configuration == null)
      return;
    synchronized (publishedDiskSpaceSettings) {
      removeByIdentity(configuration);
      publishedDiskSpaceSettings.add(configuration);
      diskSpaceSettings = configuration;
    }
  }

  /**
   * Withdraws a configuration published with {@link #publishDiskSpaceConfiguration}. The disk figures then describe
   * the most recently published configuration still present, or the process-wide settings if there is none. A
   * configuration that was never published, or a {@code null}, is ignored.
   */
  public static void withdrawDiskSpaceConfiguration(final ContextConfiguration configuration) {
    if (configuration == null)
      return;
    synchronized (publishedDiskSpaceSettings) {
      removeByIdentity(configuration);
      diskSpaceSettings = publishedDiskSpaceSettings.isEmpty() ?
          GLOBAL_SETTINGS :
          publishedDiskSpaceSettings.getLast();
    }
  }

  /** Test support: forgets every published configuration. */
  static void clearDiskSpaceConfigurations() {
    synchronized (publishedDiskSpaceSettings) {
      publishedDiskSpaceSettings.clear();
      diskSpaceSettings = GLOBAL_SETTINGS;
    }
  }

  // By identity, not equals(): two servers may well carry equal configurations and each must withdraw its own.
  private static void removeByIdentity(final ContextConfiguration configuration) {
    publishedDiskSpaceSettings.removeIf(c -> c == configuration);
  }

  /**
   * The directory whose filesystem the disk figures describe (issue #7223).
   * <p>
   * The profiler is a JVM-wide singleton that predates any server, so it has no {@link ContextConfiguration} of its
   * own. A running server publishes its configuration through {@link #publishDiskSpaceConfiguration} and the
   * directory is resolved from that - the same configuration, and the same {@link FileUtils#resolveDiskSpaceDirectory}
   * call, the server's low-disk warning uses, so the two describe the same filesystem. Issue #7869: reading only the
   * process-wide settings did NOT achieve that, because a directory set in the server configuration file never
   * reaches the {@link GlobalConfiguration} enum.
   * <p>
   * With no server published (embedded use), it reads the process-wide setting through {@link #GLOBAL_SETTINGS}, an
   * empty configuration, which is what {@link ContextConfiguration#getValueAsString(GlobalConfiguration)} falls back
   * to.
   * <p>
   * Canonicalised, because the path is REPORTED here and not only measured: the working-directory fallback is
   * {@code "."}, which names no filesystem to a reader looking at a disk figure they do not believe.
   * <p>
   * The canonicalisation is memoised on the absolute path it was computed from, because it is the expensive half -
   * it resolves every symlink in the path, and both callers hold this class's monitor while Studio polls them.
   * The resolution itself is NOT cached: it is a couple of {@code exists()} calls, and caching it would keep
   * reporting the parent directory after the configured one is finally created.
   */
  private static File diskSpaceDirectory() {
    final File dir = FileUtils.resolveDiskSpaceDirectory(diskSpaceSettings).getAbsoluteFile();

    final File[] memo = canonicalDiskSpaceDirectory;
    if (memo != null && memo[0].equals(dir))
      return memo[1];

    File canonical;
    try {
      canonical = dir.getCanonicalFile();
    } catch (final IOException e) {
      canonical = dir;
    }

    // Racing threads compute the same answer from the same input, so last writer wins costs nothing.
    canonicalDiskSpaceDirectory = new File[] { dir, canonical };
    return canonical;
  }

  public synchronized void dumpMetrics(final PrintStream out) {

    final StringBuilder buffer = new StringBuilder("\n");

    // #7223: same measurement as toJSON() - the databases' filesystem, read as usable rather than free space.
    final File diskDir = diskSpaceDirectory();
    final long freeSpaceInMB = diskDir.getUsableSpace();
    final long totalSpaceInMB = diskDir.getTotalSpace();

    try {
      final long[] dbStats = collectDatabaseStats();
      final long asyncQueueLength = dbStats[STAT_ASYNC_QUEUE];
      final long asyncParallelLevel = dbStats[STAT_ASYNC_PARALLEL];
      final long asyncForcedBoundaryCommits = dbStats[STAT_ASYNC_BOUNDARY_COMMITS];
      final long asyncRetiringWorkers = dbStats[STAT_ASYNC_RETIRING];
      final long totalOpenFiles = dbStats[STAT_OPEN_FILES];
      final long maxOpenFiles = dbStats[STAT_MAX_OPEN_FILES];
      final long walPagesWritten = dbStats[STAT_WAL_PAGES_WRITTEN];
      final long walBytesWritten = dbStats[STAT_WAL_BYTES_WRITTEN];
      final long walTotalFiles = dbStats[STAT_WAL_TOTAL_FILES];

      final long writeTx = dbStats[STAT_WRITE_TX];
      final long readTx = dbStats[STAT_READ_TX];
      final long txRollbacks = dbStats[STAT_TX_ROLLBACKS];
      final long createRecord = dbStats[STAT_CREATE_RECORD];
      final long readRecord = dbStats[STAT_READ_RECORD];
      final long updateRecord = dbStats[STAT_UPDATE_RECORD];
      final long deleteRecord = dbStats[STAT_DELETE_RECORD];
      final long queries = dbStats[STAT_QUERIES];
      final long commands = dbStats[STAT_COMMANDS];
      final long scanType = dbStats[STAT_SCAN_TYPE];
      final long scanBucket = dbStats[STAT_SCAN_BUCKET];
      final long iterateType = dbStats[STAT_ITERATE_TYPE];
      final long iterateBucket = dbStats[STAT_ITERATE_BUCKET];
      final long countType = dbStats[STAT_COUNT_TYPE];
      final long countBucket = dbStats[STAT_COUNT_BUCKET];
      final long indexCompactions = dbStats[STAT_INDEX_COMPACTIONS];
      final long recountPublishesRefused = dbStats[STAT_RECOUNT_PUBLISHES_REFUSED];
      final long lightEdgeCensusFallbacks = dbStats[STAT_LIGHT_EDGE_CENSUS_FALLBACKS];

      // PageManager is a JVM-wide singleton; read once, not per-DB.
      final PageManager.PPageManagerStats pStats = PageManager.INSTANCE.getStats();
      final long readCacheUsed = pStats.readCacheRAM;
      final long cacheMax = pStats.maxRAM;
      final long pagesRead = pStats.pagesRead;
      final long pagesReadSize = pStats.pagesReadSize;
      final long pagesWritten = pStats.pagesWritten;
      final long pagesWrittenSize = pStats.pagesWrittenSize;
      final int pageFlushQueueLength = pStats.pageFlushQueueLength;
      final long pageCacheHits = pStats.cacheHits;
      final long pageCacheMiss = pStats.cacheMiss;
      final long concurrentModificationExceptions = pStats.concurrentModificationExceptions;
      final long edgeAppendMerges = pStats.edgeAppendMerges;
      final long txPageSlotMerges = pStats.txPageSlotMerges;
      final long edgeListHeadMerges = pStats.edgeListHeadMerges;
      final long mergesDeclinedByCoverage = pStats.mergesDeclinedByCoverage;
      final long chunkChainReadRevalidations = pStats.chunkChainReadRevalidations;
      final long chunkChainReadRetries = pStats.chunkChainReadRetries;
      final long evictionRuns = pStats.evictionRuns;
      final long pagesEvicted = pStats.pagesEvicted;
      final int readCachePages = pStats.readCachePages;

      buffer.append("ARCADEDB %s Profiler".formatted(Constants.getRawVersion()));

      final Runtime runtime = Runtime.getRuntime();

      final long gcTime = getGarbageCollectionTime();

      boolean dumpWithJmx = false;
      try {
        final MBeanServer mbs = ManagementFactory.getPlatformMBeanServer();
        final ObjectName osMBeanName = ObjectName.getInstance(ManagementFactory.OPERATING_SYSTEM_MXBEAN_NAME);

        if (mbs.isInstanceOf(osMBeanName, "com.sun.management.OperatingSystemMXBean")) {
          final long osTotalMem = ((Number) mbs.getAttribute(osMBeanName, "TotalPhysicalMemorySize")).longValue();
          final long osUsedMem = osTotalMem - ((Number) mbs.getAttribute(osMBeanName, "FreePhysicalMemorySize")).longValue();

          buffer.append("%n JVM heap=%s/%s os=%s/%s gc=%dms".formatted(
            FileUtils.getSizeAsString(runtime.totalMemory() - runtime.freeMemory()),
            FileUtils.getSizeAsString(runtime.maxMemory()), FileUtils.getSizeAsString(osUsedMem),
            FileUtils.getSizeAsString(osTotalMem), gcTime));

          dumpWithJmx = true;
        }
      } catch (final Exception e) {
        // JMX NOT AVAILABLE, AVOID OS DATA
      }

      if (!dumpWithJmx)
        buffer.append(
          "%n JVM heap=%s/%s gc=%dms".formatted(FileUtils.getSizeAsString(runtime.totalMemory() - runtime.freeMemory()),
            FileUtils.getSizeAsString(runtime.maxMemory()), gcTime));

      buffer.append("%n PAGE-CACHE read=%s (pages=%d) max=%s readOps=%d (%s) writeOps=%d (%s)".formatted(
        FileUtils.getSizeAsString(readCacheUsed), readCachePages,
        FileUtils.getSizeAsString(cacheMax), pagesRead, FileUtils.getSizeAsString(pagesReadSize), pagesWritten,
        FileUtils.getSizeAsString(pagesWrittenSize)));

      buffer.append(
        "%n DB databases=%d asyncParallelLevel=%d asyncQueue=%d writeTx=%d readTx=%d txRollbacks=%d queries=%d commands=%d".formatted(
          databases.size(),
          asyncParallelLevel, asyncQueueLength, writeTx, readTx, txRollbacks, queries, commands));
      buffer.append("%n    createRecord=%d readRecord=%d updateRecord=%d deleteRecord=%d".formatted(createRecord, readRecord,
        updateRecord, deleteRecord));
      // #6526: read this next to asyncQueue/asyncParallelLevel above. Climbing while the async queue drains slowly
      // is two callers flipping setTransactionUseWAL()/setTransactionSync() against each other on one database,
      // each flip closing whatever worker's batch sees it next. Printed here as well as in toJSON() for the same
      // reason the #6217 read-path counters are: this dump is what an operator has when there is no metrics
      // endpoint to scrape.
      buffer.append("%n    asyncForcedBoundaryCommits=%d asyncRetiringWorkers=%d".formatted(
          asyncForcedBoundaryCommits, asyncRetiringWorkers));
      buffer.append(
        "%n    scanType=%d scanBucket=%d iterateType=%d iterateBucket=%d countType=%d countBucket=%d".formatted(scanType,
          scanBucket, iterateType,
          iterateBucket, countType, countBucket));
      // #9235: recomputes of a bucket counter that could not be cached because a replicated apply ran under the scan
      buffer.append("%n    recountPublishesRefused=%d".formatted(recountPublishesRefused));
      // #10100: lightweight-edge lists the census could not count, so that each of their edges walks the list alone
      buffer.append("%n    lightEdgeCensusFallbacks=%d".formatted(lightEdgeCensusFallbacks));

      buffer.append("%n QUERY-HEAP reserved=%s peak=%s budget=%s refusals=%d scanShrinks=%d".formatted(
          FileUtils.getSizeAsString(QueryHeapBudget.getReservedBytes()), FileUtils.getSizeAsString(QueryHeapBudget.getPeakReservedBytes()),
          FileUtils.getSizeAsString(QueryHeapBudget.getLimitBytes()), QueryHeapBudget.getRefusals(),
          QueryHeapBudget.getScanBatchesShrunk()));
      buffer.append("%n SCAN-READ-AHEAD reserved=%s peak=%s limit=%s".formatted(
          FileUtils.getSizeAsString(ScanReadAheadBudget.getReservedBytes()),
          FileUtils.getSizeAsString(ScanReadAheadBudget.getPeakReservedBytes()),
          FileUtils.getSizeAsString(ScanReadAheadBudget.getLimitBytes())));
      final QueryAdmissionGate admissionGate = QueryAdmissionGate.getInstance();
      buffer.append("%n QUERY-ADMISSION running=%d queued=%d admitted=%d afterWaiting=%d refused=%d heapDeferrals=%d waitTime=%dms".formatted(
          admissionGate.getRunning(), admissionGate.getQueued(), admissionGate.getAdmitted(), admissionGate.getAdmittedAfterWaiting(),
          admissionGate.getRefused(), admissionGate.getHeapDeferrals(), admissionGate.getTotalWaitNanos() / 1_000_000));

      buffer.append("%n INDEXES compactions=%d".formatted(indexCompactions));

      buffer.append(
        "%n PAGE-MANAGER flushQueue=%d flushQueueMaxPerDb=%d flushQueueWaits=%d deferredRAM=%s cacheHits=%d cacheMiss=%d concModExceptions=%d evictionRuns=%d pagesEvicted=%d".formatted(
          pageFlushQueueLength, pStats.pageFlushQueueMaxPerDatabase, pStats.flushQueueWaits, FileUtils.getSizeAsString(pStats.deferredRAMBytes),
          pageCacheHits, pageCacheMiss, concurrentModificationExceptions, evictionRuns, pagesEvicted));

      // #5608: read this line together with concModExceptions above. Contention absorbed by a merge never becomes a
      // retry; a jump in mergesDeclined with a dip in the two merge counters is a writer dirtying a mergeable page
      // without declaring its coverage (see MutablePage.beginCoveredWrite).
      buffer.append("%n    edgeAppendMerges=%d txPageSlotMerges=%d edgeListHeadMerges=%d mergesDeclinedByCoverage=%d".formatted(
          edgeAppendMerges, txPageSlotMerges, edgeListHeadMerges, mergesDeclinedByCoverage));

      // #6217: the same reading, one line down, for the READ path of a record too big for its page. Revalidations are
      // false conflicts that did not happen; retries are reads thrown away because the record really had moved.
      buffer.append("%n    chunkChainReadRevalidations=%d chunkChainReadRetries=%d".formatted(
          chunkChainReadRevalidations, chunkChainReadRetries));

      // #6116: printed unconditionally, zeros included. "No window is open" is the answer an operator is looking for
      // most of the time, and a line that appears only sometimes cannot be read as one.
      buffer.append(
        "%n PAGE-SNAPSHOT windowsOpen=%d shadowPages=%d shadow=%s (spilled=%s, %.1f%% of the cap) oldestWindow=%,dms opened=%d invalidated=%d preImages=%d".formatted(
          pStats.snapshotWindowsOpen, pStats.snapshotShadowedPages, FileUtils.getSizeAsString(pStats.snapshotShadowBytes),
          FileUtils.getSizeAsString(pStats.snapshotShadowSpilledBytes), pStats.snapshotShadowUsagePerc,
          pStats.snapshotOldestWindowMillis, pStats.snapshotWindowsOpened, pStats.snapshotWindowsInvalidated,
          pStats.snapshotPreImagesCaptured));

      // #6125: the t0 barrier on its own line. The average is what an operator compares against their write-latency
      // budget; the max is what a single unlucky backup actually cost, and averaging it away hides exactly the
      // outlier worth chasing.
      buffer.append(
        "%n    barriers=%d avg=%,dms max=%,dms inexact=%d windowsOverflowed=%d windowsFailed=%d barriersFailed=%d (suspend=%d flush=%d)".formatted(
          pStats.snapshotBarriers,
          pStats.snapshotBarriers > 0 ? pStats.snapshotBarrierMillis / pStats.snapshotBarriers : 0L,
          pStats.snapshotBarrierMaxMillis, pStats.snapshotBarriersInexact, pStats.snapshotWindowsOverflowed,
          pStats.snapshotWindowsFailed, pStats.snapshotBarriersFailed, pStats.snapshotBarriersFailedSuspend,
          pStats.snapshotBarriersFailedFlush));

      buffer.append(
        "%n WAL totalFiles=%d pagesWritten=%d bytesWritten=%s".formatted(walTotalFiles, walPagesWritten,
          FileUtils.getSizeAsString(walBytesWritten)));

      // #10509: the averages, which is what the counters are for
      final long groupSyncs = dbStats[STAT_WAL_GROUP_COMMIT_SYNCS];
      final long lockHolds = dbStats[STAT_COMMIT_LOCK_HOLDS];
      final long lockHandOffs = dbStats[STAT_COMMIT_LOCK_HAND_OFFS];
      buffer.append(
        "%n    groupCommits=%d syncs=%d commitsPerSync=%d commitLocks holds=%d avgHold=%,dus handOffs=%d avgHandOff=%,dus".formatted(
          dbStats[STAT_WAL_GROUP_COMMITS], groupSyncs, groupSyncs > 0 ? dbStats[STAT_WAL_GROUP_COMMITS] / groupSyncs : 0L,
          lockHolds, lockHolds > 0 ? dbStats[STAT_COMMIT_LOCK_HOLD_MICROS] / lockHolds : 0L, lockHandOffs,
          lockHandOffs > 0 ? dbStats[STAT_COMMIT_LOCK_HAND_OFF_MICROS] / lockHandOffs : 0L));

      buffer.append("%n FILE-MANAGER FS=%s/%s on '%s' openFiles=%d maxFilesOpened=%d".formatted(
        FileUtils.getSizeAsString(freeSpaceInMB), FileUtils.getSizeAsString(totalSpaceInMB), diskDir.getPath(),
        totalOpenFiles, maxOpenFiles));

      out.println(buffer);
    } catch (final Exception e) {
      out.println("Error on displaying metrics (" + e + ")");
    }
  }

  private static long getGarbageCollectionTime() {
    long collectionTime = 0;
    for (final GarbageCollectorMXBean garbageCollectorMXBean : ManagementFactory.getGarbageCollectorMXBeans()) {
      collectionTime += garbageCollectorMXBean.getCollectionTime();
    }
    return collectionTime;
  }
}
