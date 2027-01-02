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

import com.arcadedb.database.Database;
import com.arcadedb.database.async.DatabaseAsyncExecutorImpl;
import com.arcadedb.engine.LocalBucket;
import com.arcadedb.engine.PageManager;
import com.arcadedb.engine.TransactionManager;
import com.arcadedb.log.DefaultLogger;
import com.arcadedb.log.LogManager;
import com.arcadedb.schema.TypeBuilder;
import com.arcadedb.serializer.BinaryComparator;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.utility.Callable;
import com.arcadedb.utility.FileUtils;
import com.arcadedb.utility.IPAddressBlocklist;
import com.arcadedb.utility.ProcessMemory;
import com.arcadedb.utility.SystemVariableResolver;
import com.arcadedb.utility.UrlRedaction;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Function;
import java.util.function.IntSupplier;
import java.util.logging.Level;

/**
 * Keeps all configuration settings. At startup assigns the configuration values by reading system properties.
 */
public enum GlobalConfiguration {
  // ENVIRONMENT
  // The dump is DEFERRED while readConfiguration() is running (issue #7281). This is the first constant of the
  // enum, so its callback used to fire while that pass was still walking values(), printing the compiled-in default
  // of every setting declared after it - a reporter read `serverMetrics.tracing.enabled = false` out of the startup
  // log while /api/v1/server correctly answered true for the same setting, and concluded the flag had been ignored.
  DUMP_CONFIG_AT_STARTUP("arcadedb.dumpConfigAtStartup", SCOPE.JVM, "Dumps the configuration at startup", Boolean.class, false,
      value -> {
        // Only an enabled flag dumps: reset() runs this callback too (#7121), so resetAll() would otherwise print
        // the whole configuration on every call.
        if (Boolean.TRUE.equals(value))
          dumpConfigurationOrDefer();
        return value;
      }),

  // Issue #11119: the timer thread exists only while a positive period is set. It used to be started by the static
  // initializer whatever the value, and nothing cancelled it: one idle thread on the JVM, and in a native image an
  // isolate that could never be torn down, since java.util.TimerThread ignores interrupts.
  DUMP_METRICS_EVERY("arcadedb.dumpMetricsEvery", SCOPE.JVM,
      "Dumps the metrics at startup, shutdown and every configurable amount of time (in seconds)", Long.class, 0, new Callable<>() {
    @Override
    public Object call(final Object value) {
      final long time = (long) value * 1000;
      if (time > 0)
        Profiler.INSTANCE.dumpMetrics(System.out);
      MetricsDumpTimer.reschedule(time);
      return value;
    }
  }),

  PROFILE("arcadedb.profile", SCOPE.JVM, "Specify the preferred profile among: default, high-performance, low-ram, low-cpu",
      String.class, "default", new Callable<>() {
    @Override
    public Object call(final Object value) {
      final int cores = Runtime.getRuntime().availableProcessors();

      final String v = value.toString();
      if ("default".equalsIgnoreCase(v)) {
        // NOT MUCH TO DO HERE, THIS IS THE DEFAULT OPTION
      } else if ("high-performance".equalsIgnoreCase(v)) {
        ASYNC_OPERATIONS_QUEUE_IMPL.setValue("fast");
        VECTOR_INDEX_GRAPH_BUILD_CACHE_SIZE.setValue(-1);
        VECTOR_INDEX_SEARCH_CACHE_MAX_HEAP_PERCENT.setValue(50);
        VECTOR_INDEX_GRAPH_BUILD_CACHE_MAX_HEAP_PERCENT.setValue(50);

        if (cores > 1)
          // USE ONLY HALF OF THE CORES MINUS ONE
          ASYNC_WORKER_THREADS.setValue((cores / 2) - 1);
        else
          ASYNC_WORKER_THREADS.setValue(1);

      } else if ("low-ram".equalsIgnoreCase(v)) {
        MAX_PAGE_RAM.setValue(16); // 16 MB OF RAM FOR PAGE CACHE
        INDEX_COMPACTION_RAM_MB.setValue(16);
        INITIAL_PAGE_CACHE_SIZE.setValue(256);
        FREE_PAGE_RAM.setValue(80);
        ASYNC_OPERATIONS_QUEUE_SIZE.setValue(8);
        ASYNC_TX_BATCH_SIZE.setValue(8);
        PAGE_FLUSH_QUEUE.setValue(8);
        SQL_STATEMENT_CACHE.setValue(16);
        OPENCYPHER_STATEMENT_CACHE.setValue(16);
        OPENCYPHER_PLAN_CACHE.setValue(16);

        ASYNC_WORKER_THREADS.setValue(1);
        TX_WAL_FILES.setValue(1);

        // A SCAN OF LARGE RECORDS READS AHEAD LITTLE: ABOUT TWO RECORDS OF 86KB PER BATCH INSTEAD OF A DOZEN (#9404)
        QUERY_BATCH_MAX_BYTES.setValue(200L * 1024);
        QUERY_SCAN_READ_AHEAD_MAX_RAM.setValue(16L);
        // HALF OF THE 16 HTTP WORKER THREADS BELOW AT MOST WAIT IN THE QUERY ADMISSION QUEUE, WHEN THE GATE IS ENABLED (#9518)
        QUERY_QUEUE_MAX_SIZE.setValue(8);

        QUERY_PARALLELISM_POOL_THREADS.setValue(2);
        QUERY_PARALLELISM_QUEUE_SIZE.setValue(64);
        SPARSE_VECTOR_SCORING_POOL_THREADS.setValue(1);
        SPARSE_VECTOR_SCORING_QUEUE_SIZE.setValue(64);

        ASYNC_OPERATIONS_QUEUE_IMPL.setValue("standard");
        SERVER_HTTP_IO_THREADS.setValue(cores > 8 ? 4 : 2);
        SERVER_HTTP_WORKER_THREADS.setValue(16);
        VECTOR_INDEX_GRAPH_BUILD_CACHE_SIZE.setValue(10_000);
        // VECTOR_INDEX_LOCATION_CACHE_SIZE is deliberately NOT capped here: it is not a cache, and bounding it
        // made this profile drop live vectors from searches (issue #5568).
        VECTOR_INDEX_SEARCH_CACHE_SIZE.setValue(10_000);
        VECTOR_INDEX_DELTA_CACHE_SIZE.setValue(10_000);
        // Held per shard, so the floor rather than the heap-scaled default: still enough for one block's columns.
        TIMESERIES_DECODED_BLOCK_CACHE_RAM.setValue(4L);

        POLYGLOT_ENGINE_ENABLED.setValue(false);

        // THE STARTUP PASS IS NOT A LIVE CHANGE: THE FIRST ContextConfiguration OF AN EMBEDDED JVM IS CREATED BY
        // PageManager.startup(), AFTER ITS REFERENCE COUNT WENT UP FOR THE DATABASE BEING OPENED, SO configure() WOULD
        // WARN THAT THE PROFILE WAS "PARTIALLY applied" FOR A DATABASE THAT WAS OPENED AFTER IT (#10446)
        if (!readingConfiguration)
          PageManager.INSTANCE.configure();

      } else if ("low-cpu".equalsIgnoreCase(v)) {
        ASYNC_WORKER_THREADS.setValue(1);
        ASYNC_OPERATIONS_QUEUE_IMPL.setValue("standard");
        SERVER_HTTP_IO_THREADS.setValue(cores > 8 ? 4 : 2);
      } else
        throw new IllegalArgumentException("Profile '" + v + "' not available");

      return value;
    }
  }, null, Set.of("default", "high-performance", "low-ram", "low-cpu")),

  TEST("arcadedb.test", SCOPE.JVM,
      "Tells if it is running in test mode. This enables the calling of callbacks for testing purpose", Boolean.class, false),

  // UNUSUAL AMONG THE SETTINGS IN THAT IT INSTALLS SOMETHING. THIS COMMENT USED TO SAY reset() RAN NO CALLBACK AND
  // LEFT THE LAST INSTALLED LOGGER IN PLACE; SINCE ISSUE #7121 IT DOES RUN ONE, SO A reset() REINSTALLS THE DEFAULT
  // LOGGER RATHER THAN LEAVING WHATEVER WAS INSTALLED LAST - WHICH IS THE POINT OF A RESET, AND WHAT resetAll()
  // BETWEEN TESTS NOW ACTUALLY DELIVERS
  LOG_IMPL("arcadedb.log.impl", SCOPE.JVM,
      "Logger implementation: 'default' uses java.util.logging, 'slf4j' routes the logs through the SLF4J facade so an embedding application receives them in its own backend. An unrecognized value is reported and falls back to 'default'",
      String.class, "default", value -> {
    // STORE THE SPELLING createLogger() MATCHES ON, SO dumpConfiguration() AND toJSON() DO NOT REPORT 'SLF4J' OR
    // ' slf4j '. AN UNRECOGNIZED VALUE IS KEPT VERBATIM: IT FALLS BACK TO 'default', BUT REWRITING IT WOULD HIDE THE TYPO
    final String impl = value == null || value.toString().isBlank() ?
        "default" :
        value.toString().trim().toLowerCase(Locale.ROOT); // SAME LOCALE createLogger() NORMALIZES WITH

    final LogManager logManager = LogManager.instance();
    // NULL ONLY IF THIS RUNS RE-ENTRANTLY FROM THE LOG MANAGER'S STATIC INITIALIZER, WHICH READS THE SYSTEM PROPERTY ON ITS OWN
    if (logManager != null)
      logManager.setLogger(LogManager.createLogger(impl));

    return impl;
  }),

  MAX_PAGE_RAM("arcadedb.maxPageRAM", SCOPE.DATABASE, "Maximum amount of pages (in MB) to keep in RAM. When unset it is a quarter of the maximum JVM heap, or of the memory of the machine or container when that is lower. A value above 80% of the heap is reduced to half of it", Long.class, 4 * 1024, // 4GB
      new Callable<>() {
        @Override
        public Object call(final Object value) {
          final long maxRAM = ((long) value) * 1024 * 1024; // VALUE IN MB

          if (maxRAM > ProcessMemory.usableHeapBytes() * 80 / 100) {
            final long newValueBytes = ProcessMemory.usableHeapBytes() / 2;
            final long newValueMB = newValueBytes / 1024 / 1024;
            if (LogManager.instance() != null)
              LogManager.instance()
                  .log(this, Level.WARNING, "Setting '%s=%s' is > than 80%% of the maximum heap, or of the memory of the machine or container when that is lower (%s). Decreasing it to %s",
                      MAX_PAGE_RAM.key, FileUtils.getSizeAsString(maxRAM),
                      FileUtils.getSizeAsString(ProcessMemory.usableHeapBytes()), FileUtils.getSizeAsString(newValueBytes));
            else
              System.out.println(
                  "Setting '%s=%s' is > than 80%% of the maximum heap, or of the memory of the machine or container when that is lower (%s). Decreasing it to %s".formatted(MAX_PAGE_RAM.key,
                      FileUtils.getSizeAsString(maxRAM), FileUtils.getSizeAsString(ProcessMemory.usableHeapBytes()),
                      FileUtils.getSizeAsString(newValueBytes)));

            return newValueMB;
          }
          return value;
        }
      }, value -> ProcessMemory.usableHeapBytes() / 4 / 1024 / 1024),

  INITIAL_PAGE_CACHE_SIZE("arcadedb.initialPageCacheSize", SCOPE.DATABASE, "Initial number of entries for page cache",
      Integer.class, 65535),

  DATE_IMPLEMENTATION("arcadedb.dateImplementation", SCOPE.DATABASE,
      "Default date implementation to use on deserialization. By default java.time.LocalDate is used, but the following are supported: java.util.Date, java.util.Calendar, java.time.LocalDate, java.time.LocalDateTime",
      Class.class, LocalDate.class),

  SERIALIZER_FIXED_WIDTH_FLOAT_ARRAYS("arcadedb.serializer.fixedWidthFloatArrays", SCOPE.DATABASE,
      "Write float and double arrays (vector embeddings) in their fixed-width form, 4 bytes per float and 8 per double, instead of the varint form, 5 bytes per float and 9-10 per double. A build before 26.11.1 cannot read the fixed-width form, so while this is on a database opened read-write has its dictionary labelled format version 2, which builds from 26.8.1 to 26.11.x refuse to open. Set it to false before the database is first opened by this build to keep the files openable by an older build, for a rollback; turning it off later does not remove the label. A replicated database writes the fixed-width form only once every peer reads it",
      Boolean.class, true),

  DATE_FORMAT("arcadedb.dateFormat", SCOPE.DATABASE, "Default date format using Java SimpleDateFormat syntax", String.class,
      "yyyy-MM-dd"),

  DATE_TIME_IMPLEMENTATION("arcadedb.dateTimeImplementation", SCOPE.DATABASE,
      "Default datetime implementation to use on deserialization. By default java.time.LocalDateTime is used, but the following are supported: java.util.Date, java.util.Calendar, java.time.LocalDateTime, java.time.ZonedDateTime, java.time.Instant. java.util.Date and java.util.Calendar cannot carry sub-millisecond precision, so with them DATETIME_MICROS and DATETIME_NANOS values are returned as java.time.LocalDateTime",
      Class.class, LocalDateTime.class),

  DATE_TIME_FORMAT("arcadedb.dateTimeFormat", SCOPE.DATABASE, "Default date time format using Java SimpleDateFormat syntax",
      String.class, "yyyy-MM-dd HH:mm:ss"),

  TX_WAL("arcadedb.txWAL", SCOPE.DATABASE,
      "Uses the WAL. Not honored for replicated transactions on an HA node: replication ships the WAL, so every replicated commit writes it",
      Boolean.class, true),

  TX_WAL_FLUSH("arcadedb.txWalFlush", SCOPE.DATABASE,
      """
      Flushes the WAL on disk at commit time. It can be 0 = no flush, 1 = flush without metadata and 2 = full flush (fsync). \
      A replicated commit of an HA cluster is made durable by the replication log, which a majority of the nodes flushes \
      before the commit completes: its WAL record is written on the node that originated it without a flush, whatever this \
      setting says, and the other nodes write none""",
      // Allow-listed so every writer refuses another integer before storing it: one in a database's configuration made every
      // write of that database fail, and the open and drop that read it as well (issue #12817)
      Integer.class, 0, integerRangeAsStrings(0, 2)),

  FILE_SYNC("arcadedb.fileSync", SCOPE.JVM, """
      FOR TESTING ONLY. Set it to false to skip every fsync ArcadeDB issues: data and WAL files, the directory \
      entries of created and renamed files, schema and configuration saves, security files, backups, restores and \
      HA snapshots. Data then survives a process crash, because the operating system still writes it, but not a \
      power failure or an OS crash. Only the exact text false turns it off, so a typo keeps the fsync. The default \
      follows the JVM system property of the same name, so a test run that sets it keeps it across \
      GlobalConfiguration.resetAll()""",
      Boolean.class, true, null, value -> !"false".equalsIgnoreCase(System.getProperty("arcadedb.fileSync"))),

  TX_WAL_GROUP_COMMIT("arcadedb.txWalGroupCommit", SCOPE.DATABASE, """
      With arcadedb.txWalFlush 1 or 2, moves the write and the flush of the WAL out of the commit's file locks and shares \
      the flush between the transactions committing at the same time: a commit still returns only once its WAL is on \
      disk, but one flush covers every commit that was waiting for one, instead of each commit flushing on its own while \
      holding the locks of the files it wrote, which serialized every commit on the same type behind the disk's flush \
      time. A page never reaches its data file before the WAL that describes it. The transaction is visible to other \
      transactions from the moment it is published, a few milliseconds before its WAL is on disk: a crash in that window \
      loses a transaction other clients may already have read, while the client that committed it has not been answered \
      yet. Set it to false to make a transaction visible only once its WAL is on disk, at the cost of serializing the \
      commits on the same type behind the flush. Applies to the commits of a database that is not replicated (embedded, \
      or served by a single server) with the asynchronous page flush (the default), and to the internal commits of a \
      replicated database (compaction, schema saves): the replicated commits of an HA cluster go through the \
      replication log and are not affected. The background page flush may wait for, or run, a WAL flush \
      before it writes a page, so on a slow disk the page flush follows the WAL flush latency""",
      Boolean.class, true),

  TX_WAL_FILES("arcadedb.txWalFiles", SCOPE.DATABASE,
      "Number of concurrent files to use for tx log, at most 1024. 0 or a negative value = available cores, which is also the default",
      Integer.class, Math.max(Runtime.getRuntime().availableProcessors(), 1), null, () -> TransactionManager.MAX_WAL_FILES),

  TX_WAL_IDLE_TIMEOUT("arcadedb.txWalIdleTimeout", SCOPE.DATABASE, """
      Milliseconds a WAL file of the pool can stay without writes before the WAL housekeeping closes and removes it, \
      once all its pages reached the data files. A WAL file is opened on the first commit that needs it, so a database \
      that is only read, or not written for this long, holds no WAL file open. A database written less often than this \
      creates, locks and deletes a WAL file per write, and its WAL file counter grows with them. 0 or a negative value \
      keeps every WAL file open until the database is closed""",
      Long.class, 60_000L),

  FREE_PAGE_RAM("arcadedb.freePageRAM", SCOPE.DATABASE, "Percentage (0-100) of memory to free when Page RAM is full", Integer.class,
      50),

  SCHEMA_BULK_DDL_SCRIPT("arcadedb.schemaBulkDDLScript", SCOPE.DATABASE,
      "Run a SQL script whose statements are ALL schema definition DDL inside a single schema recording session, so the batch is persisted - and, under HA, replicated as one Raft entry - once instead of once per statement (issue #6990). The trade is that the database write lock, and the schema recording session with it, are held for the whole script instead of once per statement. Under HA an ordinary commit on the leader waits out an active recording session for at most arcadedb.ha.quorumTimeout before proceeding anyway, so a script whose execution outlasts that widens the window the #4083 guard covers - a window a long index build already opens today. Set to false to go back to one session per statement",
      Boolean.class, true),

  TYPE_DEFAULT_BUCKETS("arcadedb.typeDefaultBuckets", SCOPE.DATABASE,
      "Default number of buckets to create per type, from 1 to 32 (the most a type can be created with)", Integer.class, 1, () -> 1,
      () -> TypeBuilder.MAX_BUCKETS),

  BUCKET_DEFAULT_PAGE_SIZE("arcadedb.bucketDefaultPageSize", SCOPE.DATABASE,
      "Default page size in bytes for buckets. Existing buckets keep their page size. Minimum is 12298 bytes, the room a page needs for its header, its slot table and 4KB of records. Maximum is 1048576 bytes (1MB). Default is 64KB",
      Integer.class, 65_536, () -> LocalBucket.minimumPageSize(LocalBucket.CURRENT_VERSION), () -> LocalBucket.MAXIMUM_PAGE_SIZE),

  INDEX_DEFAULT_PAGE_SIZE("arcadedb.indexDefaultPageSize", SCOPE.DATABASE,
      "Default page size in bytes for new plain LSM-tree indexes (not full-text, geo or vector ones) created without an explicit page size (SQL CREATE INDEX has no page-size clause). A transaction that changes an index page works on a private copy of the whole page, so a smaller page makes small write transactions cheaper while a larger one makes lookups slightly faster. Existing indexes keep their page size. Minimum is 8KB. Maximum is 1048576 bytes (1MB). Default is 256KB. In a cluster, keep it identical on all the servers",
      Integer.class, 262_144, null, () -> LocalBucket.MAXIMUM_PAGE_SIZE),

  MATERIALIZED_VIEW_PER_RECORD_MAX_DELTA("arcadedb.materializedViewPerRecordMaxDelta", SCOPE.DATABASE,
      "Maximum number of changed source records a REFRESH INCREMENTAL per-record materialized view re-evaluates in one pass; past it the pass rewrites the whole view instead. Also the cap on the source records one transaction changes, and on the groups one pass updates, for a grouped view maintained by delta; past it the view is rebuilt from its source. Default 10000",
      Integer.class, 10_000),

  EXTERNAL_PROPERTY_BUCKET_DEFAULT_PAGE_SIZE("arcadedb.externalPropertyBucketDefaultPageSize", SCOPE.DATABASE,
      "Default page size in bytes for paired external-property buckets. They hold heavy property payloads (vector embeddings, large strings, embedded JSON) so the default is larger than for primary buckets to reduce multi-page chunking. Existing buckets keep their page size. Minimum is 5130 bytes. Maximum is 1048576 bytes (1MB). Matches the LSM-index default (256KB)",
      Integer.class, 262_144, () -> LocalBucket.minimumPageSize(LocalBucket.EXTERNAL_BUCKET_VERSION),
      () -> LocalBucket.MAXIMUM_PAGE_SIZE),

  EXTERNAL_PROPERTY_BUCKET_PATH("arcadedb.externalPropertyBucketPath", SCOPE.DATABASE,
      "Filesystem directory where new paired external-property buckets are created. If empty (default), external buckets sit alongside primary buckets in the database directory. Set to a path on cheaper/slower storage (HDD, network mount) to tier the heavy payloads away from the topology files. The directory must exist and be writable. Existing external buckets are not relocated when this changes. A value set for one database (ALTER DATABASE, which needs the updateSecurity permission) must lie inside the database directory or inside the directory the server-level value names.",
      String.class, ""),

  TIMESERIES_TAG_DICTIONARY_MAX_SIZE("arcadedb.timeSeriesTagDictionaryMaxSize", SCOPE.DATABASE,
      "Maximum number of distinct values one TimeSeries type's tag dictionary may hold. TAG columns are dictionary-encoded in the mutable row so each occupies a 4-byte id instead of a reserved 258-byte slot; the dictionary is kept in RAM, so this caps its footprint and turns a mis-declared high-cardinality TAG into a clear error instead of unbounded growth. Default is 1M distinct values, roughly 100MB",
      Integer.class, 1_000_000),

  TIMESERIES_UNDECLARED_KEYS("arcadedb.timeSeriesUndeclaredKeys", SCOPE.DATABASE, """
      What a time-series write (InfluxDB line protocol over HTTP, the gRPC TimeSeriesWrite RPCs, SQL INSERT and \
      Prometheus remote write) does with a sample carrying a tag, field, property or label its TIMESERIES type does not \
      declare in that role. 'reject' (default) drops the sample and reports it naming the key - a partial write for the \
      network protocols (the valid samples of the request are stored and the answer is a 400, which Prometheus does not \
      retry, so the dropped series are not re-sent), a failed statement for SQL INSERT (issues #8646, #9365) - because storing it would file the point under a \
      different series than the client sent - a misspelled tag key leaves the declared tag null (issue #8646). \
      'ignore' stores the sample with the undeclared keys discarded, which is what schema-less producers such as \
      Telegraf, that send extra tags the type was never meant to hold, need.""",
      String.class, "reject", Set.of("reject", "ignore")),

  TIMESERIES_DECODED_BLOCK_CACHE_RAM("arcadedb.timeSeriesDecodedBlockCacheRAM", SCOPE.DATABASE, """
      Memory budget, in MEGABYTES and PER SHARD, for caching decoded TimeSeries sealed-block columns. A sealed block \
      holds up to 65536 samples and is stored one compressed column at a time, so answering the same question twice \
      used to re-read and re-decode the whole block twice - a tag-filtered "latest point" query decodes 65536 \
      timestamps to return one row, and pays it again on every poll (issue #8179). Blocks are immutable and carry a \
      durable id, so a decoded column can be held and reused safely. Caching is per sealed store, i.e. per shard of \
      a TimeSeries type, so the worst-case footprint of one type is this value times its SHARDS - the budget is only \
      reached by queries that actually touch that many distinct blocks. One column of a full block costs 512KB, so a \
      budget below 2MB cannot hold the working set of even a single 3-column query. 0 disables the cache, which \
      restores the decode-per-read behaviour exactly. When left at the default it auto-scales with the JVM max heap \
      (heap/512, never below 4MB). A shard sizes its cache when it is OPENED, so changing this on a running database \
      reaches the shards opened after the change and not those already open; reopen the database to apply it \
      everywhere.""",
      Long.class, 4L, null, value -> {
        final long maxHeap = ProcessMemory.usableHeapBytes();
        if (maxHeap == Long.MAX_VALUE)
          // Heap is unbounded (no -Xmx): keep the floor rather than a budget derived from a number that means
          // "no limit".
          return 4L;
        return Math.max(4L, maxHeap / 512 / 1024 / 1024);
      }),

  BLOCK_CACHE_MAX_BYTES("arcadedb.blockCache.maxBytes", SCOPE.JVM, """
      Server-wide memory budget, in BYTES, for decoded column blocks read through BlockCache (columnar index \
      segments). It is one budget for the whole JVM whatever the number of databases, types and buckets. The cache is \
      split across 16 stripes, so an entry above a sixteenth of this value is never held, only returned to the \
      caller. 0 disables caching. When left unset it auto-scales with the JVM max heap (heap/32, never below 16MB). \
      A change applies at the next touch of a stripe (hit or miss). The time-series decoded column cache keeps its own per-shard budget, \
      arcadedb.timeSeriesDecodedBlockCacheRAM.""",
      Long.class, 16L * 1024 * 1024, null, value -> {
        final long floor = 16L * 1024 * 1024;
        final long maxHeap = ProcessMemory.usableHeapBytes();
        // Heap is unbounded (no -Xmx): keep the floor rather than a budget derived from a number that means "no limit".
        return maxHeap == Long.MAX_VALUE ? floor : Math.max(floor, maxHeap / 32);
      }),

  DICTIONARY_MAX_RAM("arcadedb.dictionaryMaxRAM", SCOPE.DATABASE, """
      Maximum amount of RAM (in MB) the schema dictionary of a database may reach by writing records. The dictionary holds \
      every type and property name ever used, stays in the heap while the database is open and never shrinks. Once it holds \
      this much, a record that uses a property name the dictionary does not have yet is refused; records that use the names \
      already registered are written as before, and creating or altering types and properties is never limited. A name counts \
      as two bytes per character plus 128 bytes. A database whose dictionary is already larger still opens. 0 or a negative \
      value disables the limit. When left at the default it auto-scales with the JVM max heap (heap/32, never below 8MB).""",
      Long.class, 8L, null, value -> {
        final long maxHeap = ProcessMemory.usableHeapBytes();
        // Heap is unbounded (no -Xmx): keep the floor rather than a budget derived from a number that means "no limit".
        return maxHeap == Long.MAX_VALUE ? 8L : Math.max(8L, maxHeap / 32 / 1024 / 1024);
      }),

  BUCKET_REUSE_SPACE_MODE("arcadedb.bucketReuseSpaceMode", SCOPE.DATABASE,
      "How to reuse space in pages. 'high' = more space saved, but slower opening and update/delete time. 'medium' to still reuse space without the initial scan at opening time. 'low' for faster performance, but less space reused. Default is 'high'",
      String.class, "high", Set.of("low", "medium", "high")),

  BUCKET_WIPEOUT_ONDELETE("arcadedb.bucketWipeOutOnDelete", SCOPE.DATABASE,
      "Wipe out record content on delete. If enabled, assures deleted records cannot be analyzed by parsing the raw files and backups will be more compressed, but it also makes deletes a little bit slower",
      Boolean.class, true),

  BUCKET_SELF_DESCRIBING_CHUNK_LINKS("arcadedb.bucketSelfDescribingChunkLinks", SCOPE.DATABASE,
      "Store the next-chunk link of a multi-page record in the self-describing form -(position + 1) instead of the absolute position, which lets a continuation chunk live at position 0 of a bucket (issues #10948/#10949). Every release from 26.11.1 reads both forms, but a release older than that cannot read a record whose chain holds a new-form link: enable it only once no node, replica or backup restore target runs an older release, and note that already written links keep their form until their chunk is rewritten. Disabled by default",
      Boolean.class, false),

  ASYNC_WORKER_THREADS("arcadedb.asyncWorkerThreads", SCOPE.DATABASE,
      "Number of asynchronous worker threads, at most 1024. 0 (default) = available cores minus 1", Integer.class,
      Runtime.getRuntime().availableProcessors() > 1 ? Runtime.getRuntime().availableProcessors() - 1 : 1, null,
      () -> DatabaseAsyncExecutorImpl.MAX_WORKER_THREADS),

  QUERY_PARALLELISM_POOL_THREADS("arcadedb.queryParallelismPoolThreads", SCOPE.JVM,
      """
      Maximum number of threads in the JVM-wide pool that backs query-time parallelism \
      (graph algorithms parallelForRange, parallel index scans, etc.). The same pool also \
      serves any future feature that wants to fork query work; sizing it explicitly is the \
      alternative to the JDK common ForkJoinPool, which is shared with user code and has no \
      back-pressure. 0 = available cores (min 2)""",
      Integer.class, 0),

  PARALLEL_SCAN_PRODUCER_POOL_THREADS("arcadedb.parallelScanProducerPoolThreads", SCOPE.JVM,
      """
      Maximum number of threads in the JVM-wide pool that runs the (blocking) producer tasks of \
      parallel bucket scans. Kept separate from the query-parallelism pool because scan producers \
      block on each query's bounded result queue and would starve non-blocking compute work. \
      0 = available cores (min 2); consider capping explicitly on very high core-count machines""",
      Integer.class, 0),

  COLUMNAR_FLUSH_INTERVAL("arcadedb.columnar.flushInterval", SCOPE.DATABASE,
      "Milliseconds after which the in-memory overlay of a COLUMNAR index is flushed to an immutable segment even if it is below "
          + "arcadedb.columnar.flushMaxRows, provided it holds at least arcadedb.columnar.flushMinRows rows (any overlay with the "
          + "default 0); a smaller overlay waits for arcadedb.columnar.flushMaxAge. Default is 1000", Long.class, 1000L),

  COLUMNAR_FLUSH_MAX_ROWS("arcadedb.columnar.flushMaxRows", SCOPE.DATABASE,
      "Rows held by the in-memory overlay of a COLUMNAR index that trigger a flush to an immutable segment. Default is 65536",
      Integer.class, 65536),

  COLUMNAR_FLUSH_MIN_ROWS("arcadedb.columnar.flushMinRows", SCOPE.DATABASE,
      "Rows the in-memory overlay of a COLUMNAR index must hold for arcadedb.columnar.flushInterval to flush it. A smaller overlay "
          + "waits for arcadedb.columnar.flushMaxAge, or until the pages it covers reach half the number of changed pages an unclean "
          + "open re-applies instead of rebuilding, so fewer and larger segments are written and merged. 0 flushes any overlay at the "
          + "interval. Default is 0", Integer.class, 0),

  COLUMNAR_FLUSH_MAX_AGE("arcadedb.columnar.flushMaxAge", SCOPE.DATABASE,
      "Milliseconds after which the in-memory overlay of a COLUMNAR index is flushed whatever its row count, and after which pages "
          + "applied without overlay rows (deletes) are persisted. Never less than arcadedb.columnar.flushInterval: the default 0 means the "
          + "interval. Default is 0", Long.class, 0L),

  COLUMNAR_MERGE_DEAD_RATIO("arcadedb.columnar.mergeDeadRatio", SCOPE.DATABASE,
      "Ratio (0-1) of dead rows in a COLUMNAR segment above which the segment is rewritten by a merge. Default is 0.3",
      Float.class, 0.3f),

  COLUMNAR_MERGE_MAX_SEGMENTS("arcadedb.columnar.mergeMaxSegments", SCOPE.DATABASE,
      "Number of segments of one COLUMNAR projection above which the smallest ones are merged. Default is 10", Integer.class, 10),

  COLUMNAR_MAX_CARDINALITY("arcadedb.columnar.maxCardinality", SCOPE.DATABASE,
      "Distinct values per dictionary-encoded property of a COLUMNAR index above which a warning is raised "
          + "(arcadedb.columnar.cardinality.exceeded). Default is 1000000", Integer.class, 1_000_000),

  COLUMNAR_HIERARCHY_MAX_NODES("arcadedb.columnar.hierarchyMaxNodes", SCOPE.DATABASE,
      "Distinct nodes (tags) of a HIERARCHY facet's tag graph above which the hierarchy is not built and the facet is reported as "
          + "unavailable. 0 means no limit. Read at every build of the hierarchy. Default is 0", Integer.class, 0),

  COLUMNAR_HIERARCHY_MAX_DEPTH("arcadedb.columnar.hierarchyMaxDepth", SCOPE.DATABASE,
      "Depth (longest shortest-path from a root, in links) of a HIERARCHY facet's tag graph above which the hierarchy is dropped and "
          + "the facet is reported as unavailable. 0 means no limit. Read at every build of the hierarchy. Default is 0", Integer.class,
      0),

  COLUMNAR_SEGMENT_BLOCK_ROWS("arcadedb.columnar.segmentBlockRows", SCOPE.DATABASE,
      "Rows per column block of a COLUMNAR segment. Default is 16384", Integer.class, 16384),

  COLUMNAR_APPLY_INTERVAL("arcadedb.columnar.applyInterval", SCOPE.DATABASE,
      "Milliseconds between two checks for committed pages to apply to the COLUMNAR indexes of a database. The JVM-wide ticker "
          + "wakes up every 10ms and honors this value per database, at every check. Under sustained ingest the interval is stretched "
          + "up to arcadedb.columnar.applyMaxLag (500ms at the default), never past the larger of the two values, so one pass covers more commits; "
          + "schema reconciles and file watchers of COLUMNAR indexes ride on the same interval. Default is 100", Long.class, 100L),

  COLUMNAR_APPLY_MAX_LAG("arcadedb.columnar.applyMaxLag", SCOPE.DATABASE,
      "Milliseconds the adaptive pacing of the COLUMNAR apply may stretch arcadedb.columnar.applyInterval to under sustained ingest: "
          + "the interval grows by at most max(1, applyMaxLag / applyInterval) times, and falls back to the base as soon as the oldest "
          + "committed page waiting to be applied is older than this value. A higher value lets one pass cover more commits (fewer "
          + "re-reads of a page written by consecutive commits) at the cost of a staler facet projection; a value below twice the "
          + "interval disables the stretching. Default is 500", Long.class, 500L),

  COLUMNAR_APPLY_THREADS("arcadedb.columnar.applyThreads", SCOPE.JVM,
      "Threads of the JVM-wide pool that applies committed pages to COLUMNAR indexes (at most one pass per database at a time). "
          + "Read once, at the pool's lazy initialization. Default is 2", Integer.class, 2),

  COLUMNAR_MAINTENANCE_THREADS("arcadedb.columnar.maintenanceThreads", SCOPE.JVM,
      "Threads of the JVM-wide pool that runs COLUMNAR flush, merge, dictionary compaction and rebuild, so a long merge never "
          + "delays the apply passes. Read once, at the pool's lazy initialization. Default is 2", Integer.class, 2),

  COLUMNAR_REBUILD_CONCURRENCY("arcadedb.columnar.rebuildConcurrency", SCOPE.JVM,
      "Number of COLUMNAR projection rebuilds that may run at the same time in the JVM. Default is 1", Integer.class, 1),

  COLUMNAR_DICTIONARY_COMPACT_RATIO("arcadedb.columnar.dictionaryCompactRatio", SCOPE.DATABASE,
      "Ratio (0-1) of unreferenced ordinals above which a COLUMNAR dictionary is compacted into a new generation. Default is 0.5",
      Float.class, 0.5f),

  COLUMNAR_PATCH_BUDGET("arcadedb.columnar.patchBudget", SCOPE.SERVER,
      "Maximum number of record positions, summed over the buckets, that a FACETS query may read from the records to correct the "
          + "projection for the writes it has not applied yet. Above it the query counts from the projection alone and reports "
          + "meta.exact=false. Default is 10000", Integer.class, 10000),

  COLUMNAR_PATCH_BUDGET_RATIO("arcadedb.columnar.patchBudgetRatio", SCOPE.SERVER,
      "Share of the matches of a FACETS query it may read from the records to correct the projection for the writes it has not "
          + "applied yet, when that is more than arcadedb.columnar.patchBudget: the query stays exact while the positions to read are at "
          + "most max(patchBudget, patchBudgetRatio x matches), counting the matches of the buckets the projection answers. Reading a "
          + "share of the matches costs about that share of a scan (patching every match measured at about a third of a GROUP BY), and "
          + "the memory budget still bounds it. Between 0 and 1: 0 keeps the absolute budget only, 1 patches whatever lags. Default is 1",
      Double.class, 1.0),

  COLUMNAR_QUERY_MEMORY_BUDGET("arcadedb.columnar.queryMemoryBudget", SCOPE.JVM,
      "Bytes of counting memory (dense counters, hash counters, match bitmaps) that all concurrent FACETS queries of the JVM may hold "
          + "together. Default is 268435456 (256MB)", Long.class, 268435456L),

  COLUMNAR_QUERY_BUDGET_WAIT("arcadedb.columnar.queryBudgetWait", SCOPE.SERVER,
      "Milliseconds a FACETS query waits for counting memory (see arcadedb.columnar.queryMemoryBudget) before the facet is reported "
          + "as unavailable. The window is per collector: a facet that spans N declaring types has N collectors and can wait up to "
          + "N windows in all. Default is 5000", Long.class, 5000L),

  COLUMNAR_PARALLEL_COUNT_TASKS("arcadedb.columnar.parallelCountTasks", SCOPE.SERVER,
      "Slices of contiguous pages one FACETS query splits the matches of a facet in a bucket into, counted in parallel on the "
          + "query-parallelism pool (arcadedb.queryParallelismPoolThreads); the query thread counts one slice itself. At most the number "
          + "of cores is used. 1 counts every match on the query thread. Default is 4", Integer.class, 4),

  COLUMNAR_PARALLEL_MIN_MATCHES("arcadedb.columnar.parallelMinMatches", SCOPE.SERVER,
      "Matches of a facet in one bucket below which they are counted on the query thread alone, whatever "
          + "arcadedb.columnar.parallelCountTasks. Default is 262144", Long.class, 262_144L),

  COLUMNAR_TOP_MAX("arcadedb.columnar.topMax", SCOPE.SERVER,
      "Maximum value accepted by the TOP option of a FACETS clause. A larger value is a parse error. Default is 1000",
      Integer.class, 1000),

  COLUMNAR_MAX_FACETS_PER_QUERY("arcadedb.columnar.maxFacetsPerQuery", SCOPE.SERVER,
      "Maximum number of facets in one FACETS clause. A larger clause is a parse error. Default is 32", Integer.class, 32),

  COLUMNAR_MAX_RESPONSE_BUCKETS("arcadedb.columnar.maxResponseBuckets", SCOPE.SERVER,
      "Maximum total number of buckets the facets of one query may return. The facets are taken in declaration order: the first one "
          + "that would take the total above the limit, and every facet after it that does not fit, is answered as unavailable with the "
          + "reason 'bucket limit'. Default is 250000", Integer.class, 250_000),

  COLUMNAR_MAX_FALLBACK_SCANS("arcadedb.columnar.maxFallbackScans", SCOPE.DATABASE,
      "Maximum number of FACETS queries of a database that may run a fallback scan of the records at the same time (a facet on a "
          + "property with no COLUMNAR index, or on a bucket whose projection is unusable). Read when the database is opened. "
          + "Default is 2", Integer.class, 2),

  COLUMNAR_GROUP_BY_ACCELERATION("arcadedb.columnar.groupByAcceleration", SCOPE.DATABASE,
      "Answer eligible GROUP BY queries from the COLUMNAR projection", Boolean.class, true),

  FLUSH_ALL_PAGES_TIMEOUT("arcadedb.flushAllPagesTimeout", SCOPE.DATABASE,
      """
      Milliseconds of NO FLUSH PROGRESS after which waiting for all of a database's pages to reach the \
      disk (on close, rename, backup-suspend) gives up with a SEVERE log instead of hanging forever on a \
      wedged flush. The window resets whenever the pending-page count decreases, so a healthy but slow \
      backlog never trips it. NOTE: the window is per-database no-progress time, not total flush time - \
      on a heavily loaded multi-database server a database starved by its siblings can give up, turning \
      that close into recovery-on-next-open. A close that gives up preserves the WAL files and the lock \
      file, so the next open runs recovery and replays the unflushed pages. 0 waits forever \
      (pre-26.7.2 behavior)""",
      Long.class, 60_000L),

  ASYNC_CLOSE_TIMEOUT("arcadedb.asyncCloseTimeout", SCOPE.DATABASE,
      """
      Milliseconds to wait for in-flight asynchronous tasks to drain when closing or dropping a database \
      before giving up with a WARNING and forcing the async workers down. Without a bound, a worker wedged \
      inside a user task or callback made close()/drop() hang forever (#5080). Giving up here is safe: the \
      forced shutdown interrupts the workers and notifies completion, and any task that never ran is simply \
      not applied. 0 waits forever (pre-26.7.2 behavior)""",
      Long.class, 60_000L),

  PARALLEL_SCAN_ABANDONED_TIMEOUT("arcadedb.parallelScanAbandonedTimeout", SCOPE.DATABASE,
      """
      Milliseconds a parallel-scan producer keeps waiting on a full result queue with NO consumer \
      activity before declaring the ResultSet abandoned: it then frees its pool thread and the query \
      fails on the next access instead of silently returning fewer rows. Raise it for workloads that \
      hold cursors open with long idle pauses (e.g. Postgres/Bolt wire portals); 0 disables the \
      timeout entirely (producers park until the ResultSet is closed)""",
      Long.class, 600_000L),

  QUERY_PARALLELISM_QUEUE_SIZE("arcadedb.queryParallelismQueueSize", SCOPE.JVM,
      """
      Maximum number of tasks that can wait in the QueryEngineManager pool's queue before the \
      rejection policy fires. The default of 1024 lets bursts (e.g. dozens of concurrent graph \
      algorithms forking thousands of chunks) absorb gracefully, while still bounding heap \
      usage if a runaway producer overwhelms the workers. Once the queue is full, the \
      rejection policy is CallerRuns: the submitter executes the task inline, which degrades \
      parallelism but never fails the query.""",
      Integer.class, 1024),

  SPARSE_VECTOR_SCORING_POOL_THREADS("arcadedb.sparseVectorScoringPoolThreads", SCOPE.JVM,
      """
      Maximum number of threads in the JVM-wide pool that backs LSM_SPARSE_VECTOR top-K \
      fan-out: per-bucket parallel scoring on partitioned types and types with multiple \
      buckets, and the RID-range split of a single index's traversal (see \
      arcadedb.sparseVectorScoringMaxPartitions). Kept on its own pool rather than sharing \
      the QueryEngineManager pool so \
      long-running graph algorithms never queue scoring tasks behind seconds-long graph \
      chunks. 0 = available cores (min 2). REQUIRES JVM RESTART: the pool is a lazy \
      singleton constructed once on first use; later changes to this value have no effect \
      until the JVM restarts.""",
      Integer.class, 0),

  SPARSE_VECTOR_SCORING_QUEUE_SIZE("arcadedb.sparseVectorScoringQueueSize", SCOPE.JVM,
      """
      Maximum number of tasks that can wait in the sparse-vector scoring pool's queue before \
      the CallerRuns rejection policy fires. Scoring fan-out is fine-grained (per-bucket \
      topK calls), so the default of 1024 covers a wide range of workloads. Once the \
      queue is full, the submitter executes the task inline, which degrades parallelism \
      but never fails the query. REQUIRES JVM RESTART: same singleton lifecycle as \
      SPARSE_VECTOR_SCORING_POOL_THREADS.""",
      Integer.class, 1024),

  SPARSE_VECTOR_SCORING_MAX_PARTITIONS("arcadedb.sparseVectorScoringMaxPartitions", SCOPE.JVM,
      """
      Maximum number of RID ranges a single LSM_SPARSE_VECTOR top-K query is split into for \
      parallel scoring. 1 disables intra-query parallelism and keeps every query on the caller \
      thread; 0 (default) lets the engine decide per query. Splitting buys latency with CPU: each \
      range prunes against its own top-K watermark, which rises more slowly than the global one, \
      so a range does more work than its share (measured at roughly 1.9x total CPU for an 8-way \
      split on a learned-sparse corpus). On the default the engine claims only workers no other \
      query needs, and does not split at all once enough queries are already in flight to keep \
      the pool busy on their own - so an idle server spends spare cores on latency while a \
      saturated one keeps its throughput. One cost of the default worth knowing: in a narrow band \
      of moderate concurrency, where some queries claim a wide split and others get none, the \
      spread between the two shows up as tail latency. Measured at 4 concurrent clients on an \
      18-thread pool, p99 was about 1.2x serial's while the median was 3.4x better (7.6 ms against \
      26.2). The band closes on both sides - below it every query splits, above it none does - and \
      the median win is large enough that the default keeps the trade rather than flattening it. Measured on an 18-worker box at 500k documents: one \
      client 13.7 -> 3.1 ms p50, four clients 13.6 -> 4.1 ms with 61% more throughput, sixteen \
      clients within 5% of serial throughput. Any explicit value above 1 opts out of that \
      self-throttling and splits regardless of load. That is a throughput risk on a busy server, \
      and it is paid by the forcing query too. Measured at 16 concurrent clients on an 18-thread \
      pool, 1M documents: a forced 8-way split returned 0.52x the throughput of no split at all, a \
      median 1.85x worse and a p99 2.5x worse, for 1.9x the CPU per query. Above light concurrency \
      there is no regime where forcing wins - not median, not throughput, not tail - because a \
      query's own ranges start queueing behind its neighbours'. It is worth setting only when a \
      single query at a time must be as fast as possible and nothing else is running; for anything \
      else 0 is faster on every measure. The crossover is hardware and workload specific, so no \
      number for it is given here. Re-read on every query.""",
      Integer.class, 0),

  SPARSE_VECTOR_SCORING_WINDOW("arcadedb.sparseVectorScoringWindow", SCOPE.JVM,
      """
      Size, in RID positions, of the window the LSM_SPARSE_VECTOR top-K traversal scores at a time (issue #9200). \
      The essential terms of the query add their postings into a window array term by term, without a per-posting \
      heap; each document of the window that can still beat the top-K threshold then probes the non-essential terms. \
      On learned-sparse corpora, where most queries touch most documents, this measured about 1.8x faster at the \
      median and 2.4x at p99 than the document-at-a-time traversal on the same cursors. Scores can differ from it in \
      the last bit, so the rank among exact ties is not guaranteed to match. 0 (or a negative value) selects the classic \
      document-at-a-time Block-Max MaxScore traversal. The value is rounded up to a multiple of 64 and capped at \
      1048576. Re-read on every query.""",
      Integer.class, 16384),

  SPARSE_VECTOR_SCORING_MIN_POSTINGS_FOR_PARTITIONING("arcadedb.sparseVectorScoringMinPostingsForPartitioning", SCOPE.JVM,
      """
      Minimum number of postings a LSM_SPARSE_VECTOR top-K query has to traverse before it is \
      worth splitting into parallel ranges. Below this the fan-out (per-range cursor stacks, task \
      dispatch, result merge) costs more than the traversal it parallelises, so the query stays on \
      the caller thread. Counted as the summed document frequency of the query's dims, which is \
      available from segment metadata without reading a page. On the default split (arcadedb.sparseVectorScoringMaxPartitions \
      = 0) the number of ranges also follows this figure, one range per half of it, so a query just \
      past the threshold is split in two instead of claiming the whole pool and the workers it leaves \
      alone stay free for other queries. Raise it on a small or shared pool where the extra CPU of \
      a split matters more than the latency. Re-read on every query.""",
      Long.class, 50_000L),

  SPARSE_VECTOR_SCORING_TIMEOUT_SECONDS("arcadedb.sparseVectorScoringTimeoutSeconds", SCOPE.JVM,
      """
      Wall-clock deadline for the parallel sparse-vector top-K fan-out. Computed once before \
      the drain loop and shared across all per-bucket futures, so the worst case for N \
      wedged buckets is a single timeoutSeconds (not N * timeoutSeconds). On expiry every \
      still-pending future is cancelled and the query fails with a descriptive error. \
      Catches the case where a bucket's index is stuck on a write lock during compaction, \
      an HA replication race wedged a segment open, or a JVM-level pause stalled the worker \
      thread. Set to 0 to disable the timeout (caller will block indefinitely; not \
      recommended for production). Re-read on every query, so changes take effect without \
      restart (unlike the pool sizing knobs above). Minimum recommended value: 5 seconds. \
      Very short configured timeouts (e.g. 1-2s for integration tests) can produce \
      spurious failures on a saturated host - a JVM GC pause or OS scheduling delay \
      between deadline computation and the first future drain can consume the whole budget \
      before any work runs.""",
      Integer.class, 30),

  ASYNC_OPERATIONS_QUEUE_IMPL("arcadedb.asyncOperationsQueueImpl", SCOPE.DATABASE,
      "Queue implementation to use between 'standard' and 'fast'. 'standard' consumes less CPU than the 'fast' implementation, but it could be slower with high loads",
      String.class, "standard", Set.of("standard", "fast")),

  ASYNC_OPERATIONS_QUEUE_SIZE("arcadedb.asyncOperationsQueueSize", SCOPE.DATABASE,
      "Size of the total asynchronous operation queues, at most 1048576 (it is divided by the number of parallel threads in the pool)",
      Integer.class, 1024, null, () -> DatabaseAsyncExecutorImpl.MAX_OPERATIONS_QUEUE_SIZE),

  ASYNC_TX_BATCH_SIZE("arcadedb.asyncTxBatchSize", SCOPE.DATABASE,
      "Maximum number of operations to commit in batch by async thread", Integer.class, 1024 * 10),

  ASYNC_COMMAND_POOL_THREADS("arcadedb.asyncCommandPoolThreads", SCOPE.JVM,
      """
      Maximum number of threads in the JVM-wide pool that runs the DDL dispatched through the asynchronous API - \
      notably a CREATE INDEX or REBUILD INDEX sent over HTTP POST /command with awaitResponse=false. Only DDL is \
      routed here, because only DDL cannot run on a per-database async worker: it has to quiesce those very workers \
      to scan the data, which cannot be done from one of them. Everything else keeps running on \
      arcadedb.asyncWorkerThreads. 0 = available cores (min 2)""",
      Integer.class, 0),

  ASYNC_COMMAND_QUEUE_SIZE("arcadedb.asyncCommandQueueSize", SCOPE.JVM,
      """
      Size of the bounded queue in front of the asynchronous DDL pool. When it is full the statement runs on the \
      submitting thread instead of being refused, so a client that asked not to wait may end up waiting; the \
      pool=async_command caller-runs gauge is where that shows up. 0 = 1024""",
      Integer.class, 1024),

  REBUILD_REPARTITION_MAX_BUFFERED_RIDS("arcadedb.rebuild.repartition.maxBufferedRids", SCOPE.DATABASE,
      """
      Maximum number of misplaced RIDs the REBUILD TYPE WITH repartition = true command may buffer in heap \
      before refusing to continue. The scan must capture every misplaced RID before the move phase can run \
      (delete+insert during the scan would break iterator stability), so heap usage scales linearly with the \
      number of misplaced records. Each entry costs ~16 bytes (ArrayList overhead included), so the default \
      10M caps the buffer at ~160MB. If the cap is exceeded the command throws with an actionable error \
      pointing the operator at smaller-batch alternatives.""",
      Integer.class, 10_000_000),

  ASYNC_BACK_PRESSURE("arcadedb.asyncBackPressure", SCOPE.DATABASE,
      "When the asynchronous queue is full at a certain percentage, back pressure is applied", Integer.class, 0),

  TRUNCATE_BATCH_SIZE("arcadedb.truncateBatchSize", SCOPE.DATABASE,
      """
      Number of records TRUNCATE TYPE/BUCKET deletes per committed transaction. Each batch is committed as one \
      transaction, which in HA becomes one Raft log entry: keeping the batch small keeps that entry small so the \
      leader's per-follower append pipeline returns to sending heartbeats between batches instead of stalling on a \
      single multi-MB entry (issue #4817, which caused leader churn, an interrupted commit and a partial truncate). \
      Larger values reduce commit overhead on single-node setups at the cost of bigger transactions. Ignored when \
      TRUNCATE runs inside a transaction the caller opened: there the deletes belong to that transaction and are \
      committed by it, so a ROLLBACK puts every record back (issue #6220).""",
      Integer.class, 1000),

  CHECK_DATABASE_REPAIR_BATCH_PAGES("arcadedb.checkDatabaseRepairBatchPages", SCOPE.DATABASE,
      """
      Number of modified pages CHECK DATABASE ... FIX accumulates before committing its repair and opening the next \
      transaction. Same rationale as arcadedb.truncateBatchSize, and the same failure it avoids (issue #6128): the \
      repair of one type - every reconnected edge and every deleted record - used to be a SINGLE transaction, which \
      in HA is a SINGLE Raft log entry, and a transaction entry has no splitter the way a schema entry has had since \
      issue #4743. Above min(arcadedb.ha.appendBufferSize, arcadedb.ha.grpcMessageSizeMax) the entry is rejected with \
      ReplicatedEntryTooLargeException - not a NeedRetryException, so nothing retries it - and a repair that had run \
      for hours was rolled back whole. Counted in PAGES rather than records because pages are what the entry \
      contains: how many records a repair touched says nothing about how many distinct pages it dirtied. Sizing the \
      default of 256, without rounding the arithmetic in its own favour: 256 pages at the 64KB bucket default is \
      16MB of PAGES, half the 32MB appendBufferSize default, which is margin rather than comfort once the soft \
      ceiling below is taken into account. The entry itself is far smaller in practice - the WAL carries each \
      page's CHANGED RANGE rather than the whole page, and is compressed on top of that, so a repair reconnecting \
      1500 edges was measured well under 128KB - but that is a property of typical repairs, not a bound. If a \
      deployment raises the bucket page size or lowers appendBufferSize, re-check this against BOTH rather than \
      trusting the default. Raising it lowers commit overhead on an embedded database at the cost of bigger \
      transactions; 0 \
      disables batching entirely, restoring the all-or-nothing repair semantics of a single transaction. \
      ALSO BOUNDS CHECK DATABASE ... COMPRESS, whose per-transaction page count was a hardcoded 10 - one Raft round \
      trip per ten pages, which on a replicated database of any size does not finish; COMPRESS keeps that 10 when \
      this is set to 0, since one transaction over every page in the database helps nobody. \
      A SOFT ceiling, not a hard cap: the budget is checked between units of repair work, so a transaction can \
      exceed it by whatever the unit in flight dirties (reconnecting one very wide adjacency list, or a hub record \
      spanning several pages). Leave headroom when picking a value close to the replicated-entry limit.""",
      Integer.class, 256),

  CHECK_DATABASE_ADJACENCY_CACHE_ENTRIES("arcadedb.checkDatabaseAdjacencyCacheEntries", SCOPE.DATABASE,
      """
      Maximum number of adjacency-list entries CHECK DATABASE keeps materialised while answering its back-reference \
      probes (issue #6062). The check asks, once per edge, whether the NEIGHBOUR's edge list names that edge \
      (checkEdges) and whether the far vertex of every adjacency entry points back (checkVertices). Both questions \
      are a linear walk of the neighbour's chunk chain, and nothing used to be remembered between two probes of the \
      same list, so a hub of degree D was walked D times by each of them: O(D²) on exactly the vertex the check \
      exists to survive, with every walk risking a page read once the graph exceeds the page cache. A 657GB database \
      with hubs in the hundreds of thousands of edges measured 80 hours for one CHECK DATABASE FIX. With the cache, \
      the first probe of a list materialises it into primitive hash sets and every later probe of it is a hash \
      lookup, so a pass walks each list once instead of once per incident edge. Counted in ENTRIES rather than in \
      lists because that is what the memory is proportional to and because one super-node can be larger than every \
      other list in the database put together; the least-recently-probed list is evicted when the budget is \
      exceeded, so hubs - the lists that pay for themselves - are the ones that stay. A single list larger than the \
      whole budget is never cached and is answered by the original walk. At the default of 1 million entries the \
      footprint is roughly 20MB. 0 disables the cache and restores the pre-#6062 probe, which is the escape hatch \
      if the memory is unwelcome on a small heap; the check reports what the setting bought under the \
      adjacencyProbes / adjacencyProbeListWalks / adjacencyEntriesScanned keys.""",
      Integer.class, 1_000_000),

  PAGE_FLUSH_QUEUE("arcadedb.pageFlushQueue", SCOPE.DATABASE,
      """
      Maximum number of page batches EACH database may have waiting in the asynchronous flush pipeline. A committer of \
      a database that has reached it waits - before taking the page-manager lock, never inside it - until one of that \
      database's own batches is written; the committers of every other database are admitted straight through. This \
      was a single JVM-wide bound before issue #6281, which is what let one database's write burst against a slow \
      volume throttle the commits of unrelated databases on idle ones. Values below 1 are raised to 1: this is now \
      the only bound on the pipeline, so a budget of 0 would refuse every publication for ever.\
      """, Integer.class, 512),

  FLUSH_SUSPEND_MAX_DEFERRED_RAM("arcadedb.flushSuspendMaxDeferredRAM", SCOPE.DATABASE,
      """
      Maximum amount of RAM (in MB) of dirty pages the page-flush thread may defer in memory while flushing \
      is suspended (during an HA snapshot ship or a full backup, when the on-disk files must stay stable). \
      Once the deferred backlog crosses this cap the committing threads of the SUSPENDED databases are \
      throttled, instead of the deferred backlog growing without limit and exhausting the heap (issue #4728: \
      a busy leader shipping a multi-GB snapshot OOM'd). The cap is JVM-wide because the heap it bounds is, \
      but the throttling is not: a database that is not suspended is never held by it, since its pages go \
      straight to disk and relieve the backlog rather than add to it (issue #6200). Set to 0 to disable the \
      cap (unbounded, pre-4728 behavior).""",
      Long.class, 512),

  PAGE_SNAPSHOT_ENABLED("arcadedb.pageSnapshotEnabled", SCOPE.DATABASE,
      """
      Serve point-in-time readers (full backup, HA database verify, HA snapshot ship) from the page-level \
      copy-on-write shadow instead of freezing the data files with FLUSH_SUSPEND_MAX_DEFERRED_RAM-bounded flush \
      suspension (issue #6075). With the shadow the only stall is one bounded flush-queue drain when the window \
      opens; after that writers run at full speed for the whole operation and index compaction is no longer \
      postponed. Set to false to fall back to the historical suspend-and-freeze path, which is also selected \
      automatically when a shadow breaches PAGE_SNAPSHOT_MAX_SIZE.""",
      Boolean.class, true),

  PAGE_SNAPSHOT_MAX_RAM("arcadedb.pageSnapshotMaxRAM", SCOPE.DATABASE,
      """
      Maximum amount of RAM (in MB) of page pre-images a snapshot window keeps in memory before spilling the rest \
      to a scratch file next to the database (issue #6075). The shadow only ever holds the pages DIRTIED while the \
      window is open, once each, so a short backup on a moderately busy database often never touches the disk at \
      all - which is the point of making it RAM first. Raise it to trade heap for keeping longer windows in memory.""",
      Long.class, 64),

  PAGE_SNAPSHOT_MAX_SIZE("arcadedb.pageSnapshotMaxSize", SCOPE.DATABASE,
      """
      Hard cap (in MB, RAM plus spill file) on the size a single snapshot shadow may reach before the window is \
      declared overflowed (issue #6075, challenge C4). On breach the window stops capturing and every reader fails \
      loudly, so the consumer can fall back to the suspend-and-freeze path - never a silently truncated or torn \
      snapshot. The default -1 sizes the cap AUTOMATICALLY when the window opens (issue #6125), as the smaller of \
      the ceiling the shadow provably cannot exceed - one pre-image per page that existed at t0, so the t0 size of \
      the page files - and half the space still usable on the volume holding the spill file, but never less than \
      PAGE_SNAPSHOT_MAX_RAM, because that half of the budget never touches the disk (issue #6132). A flat number \
      cannot do that: measurements on a 128 MB database show the shadow reaching 100% of the database under a \
      flat-out writer, so any fixed default is simply the database size above which backups silently start falling \
      back to throttling the writers. Set a positive value to pin an absolute cap in MB, or 0 for no cap at all; any \
      negative value means automatic, so -1 is the spelling to use rather than the only one accepted.""",
      Long.class, -1),

  PAGE_SNAPSHOT_SPILL_PATH("arcadedb.pageSnapshotSpillPath", SCOPE.DATABASE,
      """
      Directory holding the scratch spill file of a snapshot shadow, empty (the default) to keep it in the database \
      directory (issue #6125). A shadow can grow to the size of the database, so on a volume sized for the data \
      alone it competes for space with the very files it is protecting; pointing this at another volume removes \
      that coupling, and the automatic PAGE_SNAPSHOT_MAX_SIZE is then measured against the free space THERE. The \
      file is pure scratch - it is created when the RAM budget is exhausted, deleted when the window closes, and \
      never read by recovery. A value set for one database (ALTER DATABASE, which needs the updateSecurity permission) \
      must lie inside the database directory or inside the directory the server-level value names; one that does not \
      is ignored with a warning and the database directory is used.""",
      String.class, ""),

  PAGE_SNAPSHOT_TRACK_OPENERS("arcadedb.pageSnapshotTrackOpeners", SCOPE.JVM,
      """
      Debug aid (issue #10657): record the stack of the code that opens each point-in-time snapshot window, so that a \
      database close still waiting for a window after a minute names the code path that opened it and never released \
      it. Off by default: the window is still reported with its opening thread and age, only the stack is skipped. The \
      default follows the JVM system property of the same name, so a test run that sets it keeps it across \
      GlobalConfiguration.resetAll().""",
      Boolean.class, false, null, value -> Boolean.getBoolean("arcadedb.pageSnapshotTrackOpeners")),

  EXPLICIT_LOCK_TIMEOUT("arcadedb.explicitLockTimeout", SCOPE.DATABASE, "Timeout in ms to lock resources on explicit lock",
      Long.class, 5000),

  COMMIT_LOCK_TIMEOUT("arcadedb.commitLockTimeout", SCOPE.DATABASE, "Timeout in ms to lock resources during commit", Long.class,
      5000),

  /**
   * Read with two meanings (issue #14937). As the total number of executions, the first one included, by
   * {@code Database.transaction()} (LocalDatabase and RemoteDatabase) and by the auto-commit retry of the HTTP handler, gRPC,
   * Bolt and the Cypher and Gremlin engines. As the number of retries after the first run by the asynchronous executor
   * ({@code DatabaseAsyncTransaction} and the batch replay of {@code DatabaseAsyncExecutorImpl.commitBatch}), by the apply
   * retry of a replicated transaction ({@code EntryApplyRetry}) and by the re-read of a multi-page record
   * ({@code LocalBucket.loadMultiPageRecord}), where a negative value is no retry and so one run (issue #15574).
   */
  TX_RETRIES("arcadedb.txRetries", SCOPE.DATABASE,
      "Retry budget in case of MVCC exception. Transactions run by the API or a server request count every execution: 3 means the first run and at most two retries, a value below 1 runs once. The asynchronous executor and the internal replays (HA apply, multi-page record re-read) count the retries after the first run: 3 means up to four runs, a value below 0 runs once",
      Integer.class, 3),

  TX_RETRY_DELAY("arcadedb.txRetryDelay", SCOPE.DATABASE,
      "Cap in milliseconds on the random wait before the next transaction retry (issue #5587: exponential backoff with full jitter, min(this cap, TX_RETRY_DELAY_BASE * 2^attempt)). Helpful in case of high concurrency on the same pages (multi-thread insertion over the same bucket). Set to 0 to disable the delay entirely",
      Integer.class, 100),

  TX_RETRY_DELAY_BASE("arcadedb.txRetryDelayBase", SCOPE.DATABASE,
      "Starting size in milliseconds of the transaction retry backoff window, before doubling on each further attempt up to the TX_RETRY_DELAY cap (issue #5587). Kept small by default so light contention (which resolves in a handful of attempts) sees a shorter wait than before, while a long-running retry loop still saturates at the same worst-case cap as a single flat TX_RETRY_DELAY window",
      Integer.class, 2),

  DELETE_TOLERATE_BROKEN_CHAIN("arcadedb.deleteTolerateBrokenChain", SCOPE.DATABASE,
      "When deleting a record whose own multi-page chunk chain is structurally broken, complete the deletion anyway instead of failing (for a vertex, this also disconnects its edges best-effort, which can leave dangling edges if some cannot be reached). Disabled by default: such a delete fails loudly instead, requiring an explicit CHECK DATABASE FIX to repair or remove the broken record deliberately - CHECK DATABASE FIX itself is unaffected by this setting either way, so the record is never permanently stuck (issues #4420/#4432). Enable only to restore the older behavior of a normal DELETE silently forcing through instead",
      Boolean.class, false),

  GRAPH_EDGE_APPEND_MERGE("arcadedb.graph.edgeAppendMerge", SCOPE.DATABASE,
      "At commit, when the only conflict on an edge-list page is concurrent in-chunk edge appends (which commute), re-apply the appends on top of the newer page version instead of failing the whole transaction with a ConcurrentModificationException. Removes the retry storm on super-node (hot vertex) edge insertion",
      Boolean.class, true),

  TX_PAGE_SLOT_MERGE("arcadedb.txPageSlotMerge", SCOPE.DATABASE,
      "Generalization of GRAPH_EDGE_APPEND_MERGE to arbitrary records. At commit, when a bucket page conflicts only because concurrent transactions touched DIFFERENT record slots on it (logically-unrelated records sharing a page), re-apply this transaction's slot writes on top of the newer committed page instead of failing the whole transaction with a ConcurrentModificationException. Covers new-record inserts into free slots, every update that stays inside the page - an overwrite of the same size or smaller (e.g. the vertex edge-list head-pointer flip on super-node insertion) as well as a record growth the page can host by shifting the records that follow - the delete of a plain in-place record, which only frees its own slot, and the shapes a record takes once it outgrows its page: the content record behind a placeholder pointer, the head chunk of a multi-page record, and the spill that turns a plain record into that head chunk. A genuine same-record conflict, or any change that is not confined to one slot (a placeholder pointer being created or rebuilt, the continuation chunks of a multi-page record), still raises the exception so it is retried",
      Boolean.class, true),

  TX_PAGE_SLOT_MERGE_MAX_BYTES("arcadedb.txPageSlotMergeMaxBytes", SCOPE.DATABASE,
      "Per-transaction soft cap (in bytes) on the record pre-images/final images retained for the disjoint-slot merge (TX_PAGE_SLOT_MERGE). When a transaction's tracked images exceed this, the merge is disabled for the rest of that transaction and its conflicting pages fall back to a normal retry - bounding heap on a very large transaction (e.g. a bulk in-place update) instead of retaining ~2x every touched record until commit",
      Long.class, 16L * 1024 * 1024),

  TX_STATEMENT_SAVEPOINT_MAX_ENTRIES("arcadedb.txStatementSavepointMaxEntries", SCOPE.DATABASE,
      "A statement that fails inside a transaction the caller keeps is undone on its own, and the transaction goes on (issue #10346). To undo it the engine journals what the statement changes in the transaction, up to this many entries: a statement that changes more is not journaled past it, and when it fails the transaction can no longer be committed, as it was before statement savepoints existed. A bulk statement thus pays no memory for a journal it could never use, while the many small statements of an interactive transaction are all undone exactly. 0 disables statement savepoints: a statement that fails after writing part of its records leaves the transaction uncommittable",
      Integer.class, 100_000),

  TX_STALE_READ_CHECK("arcadedb.txStaleReadCheck", SCOPE.DATABASE,
      "Refuse, with a retryable ConcurrentModificationException, a property write on a record read in the current transaction when a concurrent transaction committed a change to that record in between (issue #8610). Without it, modify() refreshes such a record silently and a value computed from the older read overwrites the concurrent change (a lost update under READ_COMMITTED). A change that touches only the edge lists of a vertex (edge creation) is never refused. Only direct property assignment and removal is checked: an in-place change to a list, map or embedded document got from the record is not. Set to false to restore the previous last-writer-wins behavior",
      Boolean.class, true),

  GRAPH_GHOST_EDGE_PROBE("arcadedb.graph.ghostEdgeProbe", SCOPE.DATABASE,
      "Whether the walks that follow adjacency entries without loading the edge record (the openCypher variable-length hops and the reachability of path.subgraphNodes and path.subgraphAll) ask the edge bucket, once per vertex reached, whether the edge of the entry still has its record, and skip and report a ghost (a dangling entry left by a data-integrity anomaly) as the walks that load the edge do (issues #10148, #10149). The question costs one edge-bucket page read per vertex reached, which on a variable-length hop that reaches many vertices is about a quarter to a third of the query time (issue #10658), on every database, while only a database with a data-integrity anomaly can hold a ghost. Off by default (issue #10809): every walk over the adjacency entries then follows them, as a fixed-length hop, SQL out()/in(), the fused count operators and the analytical views always do, so a ghost is answered as a neighbour and not reported, and the repair is CHECK DATABASE FIX, which finds and prunes the dangling entries. Set to true on a database suspected to hold dangling entries to have the variable-length walks over the records skip and report them until it is repaired. A hop served by a Graph Analytical View is not probed either way: the view is built from the adjacency entries and answers with them, so it follows a dangling entry until CHECK DATABASE FIX prunes it",
      Boolean.class, false),

  GRAPH_SUPERNODE_THRESHOLD("arcadedb.graph.supernodeThreshold", SCOPE.DATABASE,
      "Approximate number of edges (per vertex, per direction) after which the vertex's edge list is promoted to the striped super-node layout, spreading further appends over multiple files so concurrent insertions on the same hot vertex do not contend. FORWARD-INCOMPATIBLE ON FIRST USE: promotion writes a new record type (the stripe directory), so once any vertex promotes, the database can no longer be opened by releases older than 26.8.1; promotion is one-way. This ordering guarantee applies only to the OLTP edge-list read walks (edgeIterator/vertexIterator/ridIterator): iteration order on promoted vertices is APPROXIMATELY newest-first instead of exactly newest-first, the stripe chains are interleaved so the newest edge is always within the first 'supernodeStripes' entries and an edge of recency rank r is returned at a position of order r, but only the order WITHIN a stripe is exact - an application needing an exact order must sort or use an index. That rank-fidelity holds for the whole read: the first 'supernodeInterleaveRounds x supernodeStripes' entries are taken one per stripe per turn and past that the rotation widens into geometrically growing batches, which costs the position of an entry a bounded factor rather than the relation to its rank (see GRAPH_SUPERNODE_INTERLEAVE_ROUNDS). It does NOT hold for a query the planner routes through a GraphAnalyticalView (e.g. GAVExpandAll): a view returns neighbours ordered by internal dense node ID, which carries no relationship to recency. 0 disables promotion entirely (databases stay fully readable by older versions)",
      Integer.class, 4096),

  GRAPH_EDGE_LIST_INITIAL_CHUNK_SIZE("arcadedb.graph.edgeListInitialChunkSize", SCOPE.DATABASE,
      "Size in bytes of the FIRST chunk of a vertex's edge list. Each further chunk doubles the previous one up to 8192 bytes, so the total a vertex allocates is the sum of the series - which means a SMALLER first chunk does not necessarily use less space, it just takes more chunks to reach the same capacity and adds a record header per chunk. Tune with a measured degree distribution: a value close to the bytes a typical vertex's edges occupy avoids both the slack of an oversized first chunk and the extra chunks of an undersized one",
      Integer.class, 64),

  GRAPH_SUPERNODE_STRIPES("arcadedb.graph.supernodeStripes", SCOPE.DATABASE,
      "Number of stripes (separate edge-list files) a super-node's edge list is spread over at promotion. The stripes are hosted in a per-type bucket pool of this many files, created once per type at its first promotion (types without super-nodes cost no files). Write parallelism saturates at the number of concurrent writers, so values beyond the CPU cores rarely help. Values below 2 disable promotion entirely. Recorded per vertex at promotion time",
      Integer.class, 16),

  GRAPH_SUPERNODE_INTERLEAVE_ROUNDS("arcadedb.graph.supernodeInterleaveRounds", SCOPE.DATABASE,
      "Number of round-robin ROUNDS (one entry taken from every stripe chain per round) a super-node read walk (edgeIterator/vertexIterator/ridIterator) keeps at one entry per turn before WIDENING the rotation. Taking one entry per turn reconstructs the approximately newest-first order but keeps a resident chunk page per stripe and hops between files on every entry, which a caller reading a bounded prefix (paging, a query with a small LIMIT) never notices and a full walk pays for its whole degree (#6048). Past 'rounds x supernodeStripes' entries of a generation the walk therefore keeps rotating but takes 'rounds' entries from each chain per turn, doubling that batch on every completed round: the chain switches over a walk of D entries drop from D to about supernodeStripes x log(D), and each visit becomes a sequential run through a chain once the batch outgrows a chunk, while an edge of recency rank r still comes back at a position of order r for the WHOLE walk instead of only for the first 'rounds x supernodeStripes' entries (#6064) - so a large-but-bounded LIMIT keeps the ordering in proportion to what it asked for without the threshold having to be raised globally. The widening point scales with the live stripe count of the generation being walked, not with the vertex's total degree, so the extra cost a full walk pays for the ordered prefix is bounded regardless of how large the super-node grows. 0 disables interleaving entirely (immediate concatenation, the pre-#6044 order); a negative value behaves the same as 0 rather than being rejected",
      Integer.class, 64),

  BACKUP_ENABLED("arcadedb.backup.enabled", SCOPE.DATABASE,
      "Allow a database to be backup. Disabling backup gives a huge boost in performance because no lock will be used for every operations",
      Boolean.class, true),

  BACKUP_COMPRESSION_LEVEL("arcadedb.backup.compressionLevel", SCOPE.DATABASE,
      """
      Deflate level (0 = store, 1 = fastest, 9 = smallest) used to compress a full backup. The backup is CPU bound, \
      not I/O bound, so this is the single most effective knob on its duration - and the backup's duration is also \
      the window during which page flushing is suspended and committing threads are throttled \
      (FLUSH_SUSPEND_MAX_DEFERRED_RAM), so a shorter backup is a shorter stall for writers. The default was lowered \
      from 9 to 1 on measurement, not intuition: on a 1.25 GB database it is 3.1x faster for a 7.5% bigger archive \
      (323 MB at level 9, 348 MB at level 1). Raise it when the archive size matters more than both the backup \
      duration and its impact on concurrent writers - level 6 is a good middle, roughly half the cost of 9 at the \
      same ratio.""",
      Integer.class, 1, integerRangeAsStrings(0, 9)),

  BACKUP_COMPRESSION_THREADS("arcadedb.backup.compressionThreads", SCOPE.DATABASE,
      """
      Number of threads used to compress a full backup. Each entry is cut into chunks that are deflated in parallel \
      and concatenated back in order, so the parallelism applies WITHIN a file too and a database made of one \
      dominant file still scales. -1 (the default) sizes the pool automatically at half the available processors, \
      capped at 8, leaving room for the live workload the backup is running alongside; 0 selects the legacy \
      single-threaded java.util.zip.ZipOutputStream writer, kept as an escape hatch. A count above the available \
      processors is reduced to them when the backup runs. The archive is an ordinary ZIP \
      whichever value is used: old backups restore and new backups restore with the unchanged restore path. Peak heap \
      for the parallel path is bounded by construction at two chunks in flight per thread, each holding one input and \
      one output buffer of about the 1 MB chunk size - so roughly 4 MB per thread, ~32 MB of buffers at 8 threads. That \
      is the compressor's own footprint, not the process total: measured heap during an 8-thread backup is ~45 MB, the \
      ~32 MB of buffers on top of a ~12 MB baseline.""",
      // THE 256 IS THE SAME BOUND AS BackupSettings.MAX_COMPRESSION_THREADS, WHICH THE CLI, THE Backup API AND SQL
      // VALIDATE AGAINST. IT HAS TO BE REPEATED HERE RATHER THAN REFERENCED BECAUSE THE ENGINE CANNOT DEPEND ON THE
      // INTEGRATION MODULE: CHANGE ONE AND CHANGE THE OTHER
      Integer.class, -1, integerRangeAsStrings(-1, 256)),

  BACKUP_MAX_MB_PER_SECOND("arcadedb.backup.maxMBPerSecond", SCOPE.DATABASE,
      """
      Optional cap, in MB/s, on the rate at which a full backup reads the database files, so a backup cannot \
      saturate the production disk. It is deliberately applied to the read side: that is the I/O competing with the \
      live workload, while the archive is smaller and normally written to another device. 0 (the default) means no \
      limit. Note the trade-off with the flush suspension: throttling makes the backup last longer, and writers are \
      throttled for the whole of it, so this is for deployments where read I/O, not commit latency, is the scarce \
      resource. Unlike the other two backup settings this one carries no allowed-value set, because it needs none: \
      the range is open-ended upwards, and any non-positive value simply disables the throttle rather than being \
      invalid.""",
      Integer.class, 0),

  RESTORE_THREADS("arcadedb.restore.threads", SCOPE.JVM,
      """
      Number of threads used to restore a full backup. ZIP entries are independent files, so they are inflated and \
      written concurrently, one entry per thread. -1 (the default) sizes the pool automatically at the available \
      processors capped at 8; 0 selects the legacy single-threaded stream walk, kept as an escape hatch. Unlike a \
      backup, a restore does not run alongside the database it is working on - that database does not exist yet - \
      which is why the automatic sizing claims whole cores rather than half of them. The parallel path needs random \
      access to the archive and is therefore used only for a plain local file: an archive read over http(s) is a \
      one-shot stream and an encrypted one is a single cipher stream, and both fall back to the sequential walk \
      automatically, whatever this setting says. Peak heap is bounded by construction at one copy buffer per thread \
      (256 KB) plus the JDK inflater's own buffer, so under 3 MB at 8 threads. Parallelism is per entry: a database \
      made of one dominant file cannot be split, because a ZIP entry is a single deflate stream that has to be \
      inflated serially.""",
      // SAME BOUND AS RestoreSettings.MAX_RESTORE_THREADS, WHICH THE CLI AND THE Restore API VALIDATE AGAINST. THE
      // ENGINE CANNOT DEPEND ON THE INTEGRATION MODULE, SO THE LITERAL IS REPEATED: CHANGE ONE AND CHANGE THE OTHER
      Integer.class, -1, integerRangeAsStrings(-1, 256)),

  // SQL
  SQL_STATEMENT_CACHE("arcadedb.sqlStatementCache", SCOPE.DATABASE, "Maximum number of parsed statements to keep in cache",
      Integer.class, 300),

  QUERY_LITERAL_PARAMETERIZATION("arcadedb.queryLiteralParameterization", SCOPE.DATABASE,
      """
          Extract the literal values of a SQL or OpenCypher query into generated parameters before the statement and plan \
          cache lookups, so queries that differ only in the values written in their text (generated queries, query builders) \
          share one parsed statement and one plan instead of being parsed and planned again for every value. Literals whose \
          value shapes the result or the plan (projected column names, SKIP/LIMIT, DDL) are never extracted. \
          Turn it off to key the caches on the exact query text""",
      Boolean.class, true),

  SQL_LET_SUBQUERY_CACHE_SIZE("arcadedb.sql.letSubqueryCacheSize", SCOPE.DATABASE,
      """
      Maximum number of distinct correlated bindings whose result a per-record LET subquery \
      (SELECT ... LET $x = (SELECT ...)) remembers within one execution of the enclosing query. When many rows feed \
      the subquery the same values - many rows sharing one parent, office or category - the subquery runs once per \
      distinct binding instead of once per row. The binding is the set of outer variables the subquery actually \
      read, observed while it ran. A subquery that calls a non-deterministic or user-defined function, or that is \
      not a read-only statement, is never cached, and any change to the database drops the cache. Least recently \
      used bindings are evicted first; results larger than 1000 rows are not cached, so one LET can retain up to \
      this many times 1000 rows for the length of the execution. 0 disables the cache.""",
      Integer.class, 128),

  SQL_FILTER_VERDICT_CACHE_SIZE("arcadedb.sql.filterVerdictCacheSize", SCOPE.DATABASE,
      """
      Maximum number of records whose verdict a collection filter (the bracketed condition of \
      out('OF_RECORD')[status = :status]) remembers within one execution of the enclosing statement. When many rows \
      reach the same few records through the traversal, the condition runs once per distinct record instead of once \
      per row. Only a condition that reads nothing but the filtered record and the statement's parameters is cached: \
      a context variable ($current, $parent, a LET), a subquery, a non-deterministic or user-defined function, or a \
      method whose arguments read a record disables it. Any change to the database drops the cache. When the limit \
      is reached, further records are evaluated without being remembered. 0 disables the cache.""",
      Integer.class, 100_000),

  SQL_MAX_EXPRESSION_DEPTH("arcadedb.sql.maxExpressionDepth", SCOPE.DATABASE,
      """
      Maximum nesting depth allowed for parentheses, brackets, braces (map/JSON literals) and CASE expressions in a \
      single SQL statement (WHERE conditions, sub-expressions, nested function/statement calls, ...). The \
      ANTLR-generated SQL parser resolves ambiguity between several grammar rules that all start with '(' (a \
      parenthesized expression, condition, or sub-statement) by first trying a fast SLL prediction and falling back to full ALL(*) prediction on failure; for a query with enough \
      nested parentheses that fallback's cost grows so steeply that a query of only a few KB can tie up a worker \
      thread for minutes without ever crashing, which is worse than a fast failure since it is not distinguishable \
      from a slow legitimate query. This is checked on the token stream before any parse is attempted, so a query \
      past the limit is rejected in O(n) time with a normal parse error. Real-world queries rarely nest more than a \
      handful of parentheses, so the default is deliberately generous. Raise it only if a legitimate, deeply-nested \
      or generated query needs it. Minimum is 1.""",
      Integer.class, 200, () -> 1),

  // OPENCYPHER
  OPENCYPHER_STATEMENT_CACHE("arcadedb.opencypher.statementCache", SCOPE.DATABASE,
      "Maximum number of parsed OpenCypher statements to keep in cache", Integer.class, 300),

  OPENCYPHER_PLAN_CACHE("arcadedb.opencypher.planCache", SCOPE.DATABASE,
      "Maximum number of OpenCypher execution plans to keep in cache (frequency-based eviction)", Integer.class, 300),

  OPENCYPHER_PERIODIC_JOB_THREADS("arcadedb.opencypher.periodic.jobThreads", SCOPE.JVM,
      """
      Threads of the JVM-wide pool that runs the background jobs of apoc.periodic.submit, repeat and countdown, so a long \
      statement of a job never occupies a query or an async worker. Read once, at the pool's lazy initialization. \
      0 = available cores (min 2). Default is 2""",
      Integer.class, 2),

  OPENCYPHER_PERIODIC_MAX_JOBS("arcadedb.opencypher.periodic.maxJobs", SCOPE.JVM,
      """
      Maximum number of background jobs (apoc.periodic.submit, repeat and countdown) a database holds at a time, finished \
      ones included until they are cancelled or a new job needs the room. A call that would go past it is refused. \
      Default is 100""",
      Integer.class, 100),

  OPENCYPHER_PERIODIC_MIN_RATE_SECONDS("arcadedb.opencypher.periodic.minRateSeconds", SCOPE.JVM,
      """
      Smallest rate, in seconds, of apoc.periodic.repeat and smallest delay of apoc.periodic.countdown. A statement given \
      a shorter one is refused, so a query cannot flood the server with background runs. Default is 1""",
      Integer.class, 1),

  OPENCYPHER_OPTIMIZER_STRICT("arcadedb.opencypher.optimizerStrict", SCOPE.JVM, """
      Makes an openCypher query fail when the cost-based optimizer throws on it, instead of running without the optimizer. \
      For tests and diagnosis: by default the failure is logged at WARNING, at most once a minute, and the query is answered. \
      The default follows the JVM system property of the same name, so a test run that sets it keeps it across \
      GlobalConfiguration.resetAll()""",
      Boolean.class, false, null, value -> Boolean.getBoolean("arcadedb.opencypher.optimizerStrict")),

  OPENCYPHER_BULK_CREATE_BATCH_SIZE("arcadedb.opencypher.bulkCreateBatchSize", SCOPE.DATABASE,
      """
      Batch size for bulk CREATE operations. When a CREATE follows an UNWIND producing multiple rows, records are accumulated and created in batches to reduce transaction overhead. \
      Higher values improve performance but consume more memory. Default: 20000. Recommended range: 10000-100000. Set to 0 to disable batching.""",
      Integer.class, 20_000),

  OPENCYPHER_FOREACH_EAGER_READ("arcadedb.opencypher.foreachEagerRead", SCOPE.DATABASE,
      """
      Make FOREACH eager when a clause follows it in the same query: a clause that reads the graph (MATCH, MERGE, CALL, \
      a CALL {} subquery) as well as a RETURN or WITH that projects what the FOREACH wrote. Eager means the FOREACH body \
      runs for every input row before the first row reaches the next clause, so every row sees the same, complete \
      post-FOREACH graph instead of whichever writes happened to land inside the pull batch it was produced in, and a \
      row whose own iteration did not write a node another row wrote reads the written value. A FOREACH that ends the \
      query always streams. The cost is that the FOREACH input rows are held in memory until the last write is applied. \
      Set to false to restore the streaming, batch-at-a-time behaviour for a bulk query whose input does not fit in \
      memory, at the price of the following clauses observing a partially applied FOREACH. Read when the execution plan \
      is built, so a change takes effect for statements planned afterwards (see arcadedb.opencypher.planCache).""",
      Boolean.class, true),

  OPENCYPHER_LOAD_CSV_ALLOW_FILE_URLS("arcadedb.opencypher.loadCsv.allowFileUrls", SCOPE.DATABASE,
      """
      Allow LOAD CSV to access local files via file:/// URLs and bare file paths. \
      Disable for security in multi-tenant server deployments. This is only the outer switch: on a server the \
      local-file branch also requires the administrative 'updateSecurity' permission (the same privilege IMPORT \
      DATABASE requires), and 'production' server mode force-disables this setting at startup.""",
      Boolean.class, true),

  OPENCYPHER_LOAD_CSV_IMPORT_DIRECTORY("arcadedb.opencypher.loadCsv.importDirectory", SCOPE.DATABASE,
      """
      Root directory for LOAD CSV file:/// URLs. When set, file paths are resolved relative to this \
      directory and path traversal (../) is blocked. Empty string means no restriction.""",
      String.class, ""),

  OPENCYPHER_LOAD_CSV_ALLOW_REMOTE_URLS("arcadedb.opencypher.loadCsv.allowRemoteUrls", SCOPE.DATABASE,
      """
      Allow LOAD CSV to fetch data from remote http:// and https:// URLs. When enabled (default), remote fetches are still \
      restricted by arcadedb.opencypher.loadCsv.blockedIpRanges to prevent Server-Side Request Forgery (SSRF) against internal \
      services. Disable to block all remote URL access in locked-down or multi-tenant deployments.""",
      Boolean.class, true),

  OPENCYPHER_LOAD_CSV_BLOCKED_IP_RANGES("arcadedb.opencypher.loadCsv.blockedIpRanges", SCOPE.DATABASE,
      """
      Comma-separated list of CIDR ranges that LOAD CSV remote http(s) fetches are NOT allowed to reach. Enforced against the \
      resolved IP address of the target host and re-checked on every redirect hop to prevent Server-Side Request Forgery (SSRF). \
      Defaults to loopback, private (RFC 1918), link-local (including the cloud metadata address 169.254.169.254), the cloud \
      host endpoint 168.63.129.16, IPv6 site-local, carrier-grade NAT, multicast and reserved ranges. While the list is not \
      empty the fetch connects directly to the resolved address, and a URL that the JVM is configured to reach through a proxy \
      is refused. Set to an empty string to disable IP filtering (not recommended).""",
      String.class, IPAddressBlocklist.DEFAULT_RESERVED_RANGES),

  OPENCYPHER_LOAD_CSV_MAX_RECORD_LENGTH("arcadedb.opencypher.loadCsv.maxRecordLength", SCOPE.DATABASE,
      """
      Maximum length in characters of a LOAD CSV record, header row included, whether it is on one line or spans several \
      through a quoted field. A .gz or .zip source is measured after decompression. A statement reading a longer record \
      fails. Set to 0 for no limit.""",
      Integer.class, 16 * 1024 * 1024),

  OPENCYPHER_LABEL_WRITE_DEGREE_WARNING("arcadedb.opencypher.labelWriteDegreeWarning", SCOPE.DATABASE,
      """
      Degree above which a Cypher label write (SET n:Label / REMOVE n:Label) logs a warning. A record's type comes from the \
      bucket it lives in, so a label change is not a metadata edit: the vertex is rewritten under the new type and every \
      incident edge is re-created in both directions, which makes the write O(degree) and gives the vertex and all of its \
      edges new RIDs. On a supernode that is the difference between a millisecond and a stall, and nothing in the query says \
      so. The warning reports the node, the two types and how many edges were rewritten. Set to 0 to disable it.""",
      Integer.class, 10_000),

  OPENCYPHER_LABEL_WRITE_DEGREE_LIMIT("arcadedb.opencypher.labelWriteDegreeLimit", SCOPE.DATABASE,
      """
      Maximum degree of a vertex a Cypher label write (SET n:Label / REMOVE n:Label) is allowed to rewrite. Above it the \
      command fails instead of paying the O(degree) rewrite described in arcadedb.opencypher.labelWriteDegreeWarning. \
      Disabled by default (0): the rewrite is slow, not wrong, so refusing it is opt-in. Enabling it costs one extra \
      edge-list walk per label write, to answer the question before any record has moved.""",
      Integer.class, 0),

  OPENCYPHER_ID_BUCKET_BITS("arcadedb.opencypher.idBucketBits", SCOPE.JVM,
      """
      Number of bits reserved for the bucketId when packing a RID into the numeric value returned by the OpenCypher id() function (and SQL's .asCypherRID() method). \
      Out of the 63 usable bits (the sign bit is set only for a record of a linked database, to preserve the Neo4j id(n) >= 0 semantics), this many go to the bucketId and the rest to the \
      record position within the bucket. The default of 16 allows up to 65536 buckets and ~1.4e14 positions per bucket, covering the vast majority of use cases. \
      Increase it for databases with many buckets, decrease it for buckets holding a very high number of records. Must be between 1 and 31. \
      Changing this value alters the numeric id() output, so encode and decode must use the same setting.""",
      Integer.class, 16, integerRangeAsStrings(1, 31)),

  // COMMAND
  COMMAND_TIMEOUT("arcadedb.command.timeout", SCOPE.DATABASE, """
      Maximum time in ms a single command may run before being aborted with a TimeoutException. The deadline is \
      taken once, when execution starts, and is shared by everything the statement does - a CALL subquery, a \
      correlated COUNT { }, a UNION branch and a CALL algo.* procedure all run against the same instant rather than \
      each starting a fresh budget. It is checked inside the scan, expansion and filter loops, so a statement that \
      produces no row for minutes is bounded too, not only one that streams rows. Covers SQL and openCypher, \
      including SELECT/UPDATE/DELETE/MATCH/TRAVERSE and the openCypher algo.* procedures. A per-statement SQL \
      TIMEOUT clause is enforced alongside it and the earlier of the two wins, so a statement may ask for less \
      time than this setting allows but not for more. A Gremlin traversal is checked on every pass of a repeat() loop, \
      whatever the loop does. The functions of a library and the triggers a statement runs, JavaScript included, share \
      its deadline. The commands of the other polyglot scripting \
      engines are NOT covered - they have their own arcadedb.polyglotCommand.timeout - and neither is regular \
      expression backtracking, which arcadedb.command.regexTimeout bounds separately. On an HA follower a write \
      forwarded to the leader is waited for this long plus arcadedb.ha.quorumTimeout and \
      arcadedb.ha.proxyConnectTimeout, so the leader's own answer arrives first (see arcadedb.ha.proxyCommandTimeout). \
      Set to 0 (the default) to disable.""",
      Long.class, 0),

  COMMAND_REGEX_TIMEOUT("arcadedb.command.regexTimeout", SCOPE.DATABASE, """
      Maximum time in ms a single regular expression evaluation may run before being aborted (an entire scan, for a \
      MATCHES/=~/LIKE/ILIKE/full-text/PromQL query - see below). Covers SQL MATCHES, openCypher =~, SQL LIKE/ILIKE, the \
      text.regexReplace() and .normalize() functions, full-text search's RegexpQuery/WildcardQuery, PromQL's =~/!~ label \
      matchers, and schema-level REGEXP property validation. java.util.regex backtracking does not poll interrupts or \
      deadlines, so a pathological pattern (catastrophic backtracking) keeps its worker thread busy regardless of \
      arcadedb.command.timeout; this dedicated bound protects against that even when arcadedb.command.timeout is disabled \
      (0), which is the default. The deadline is only looked at when the pattern reads a character, so a pattern that can \
      backtrack WITHOUT reading any (anchors, empty alternatives or optional anchors in sequence, like \
      \\A(?:\\A|\\A)(?:\\A|\\A)...\\z, or a counted loop of an empty group nested a few levels deep) is refused up front, \
      before it runs, with the same timeout exception: when it can succeed in more than 1,024 different ways without a \
      read, when one attempt makes more than about 65,000 steps without one (a repeated empty group, a look-behind with a \
      long range), or, for an operation that scans its input (a search or a replace-all), when the steps one start \
      position makes without a read times the length of the input exceed about 130 million. Every entry point reached \
      through a command context - MATCHES, =~, PromQL's matchers and the text.regexReplace()/.normalize() functions - \
      shares ONE deadline for the whole command: not one per row, not one per function, and not one per worker of a \
      parallel type scan. Full-text search and REGEXP property \
      validation run outside a command context and share one deadline across an entire scan (not per item). The MongoDB \
      wire protocol plugin and Gremlin's TextP.regex()/notRegex() predicates apply a regex filter the same way: one budget \
      per command or statement, counting only the time spent inside the regular expressions. SQL LIKE/ILIKE match \
      their pattern without a regular expression, so they never \
      backtrack catastrophically, but a huge value against a long pattern can still cost the product of their lengths, \
      and this bound applies to them as well (per row, or shared across the items of a multi-value property). A large, \
      legitimately slow (non-catastrophic) operation can hit this bound too, so raise it for workloads that need more \
      than 1s. Set to 0 to disable (not recommended).""",
      Long.class, 1000),

  COMMAND_WARNINGS_EVERY("arcadedb.command.warningsEvery", SCOPE.JVM,
      "Reduce warnings in commands to print in console only every X occurrences. Use 0 to disable warnings with commands",
      Integer.class, 100),

  GREMLIN_ENGINE("arcadedb.gremlin.engine", SCOPE.DATABASE,
      """
      Gremlin engine to use. 'java' (default, secure) uses the native Gremlin parser - recommended for production. \
      'groovy' enables the legacy Groovy engine with security restrictions (use only if needed for compatibility). \
      'auto' attempts Java first, falls back to Groovy if needed (not recommended for security-critical deployments).""",
      String.class, "java", Set.of("auto", "groovy", "java")),

  GREMLIN_CLIENT_PORT("arcadedb.gremlin.client.port", SCOPE.DATABASE,
      """
      Port of the Gremlin Server the remote ArcadeGraph client connects to. 0 (default) uses the port the ArcadeDB server \
      advertises for its Gremlin plugin, and falls back to 8182 (the TinkerPop default) when the server advertises none. \
      Set it when the Gremlin port is reached through a mapping the server does not know about (container port publishing, \
      a load balancer). Not used when the RemoteDatabase is opened by https, whose traversals use the HTTP API.""",
      Integer.class, 0),

  /**
   * Not in use anymore after removing Gremlin Executor
   */
  @Deprecated GREMLIN_COMMAND_TIMEOUT("arcadedb.gremlin.timeout", SCOPE.DATABASE, "Default timeout for gremlin commands (in ms)",
      Long.class, 30_000),

  // USER CODE
  USER_CODE_MAX_NESTING("arcadedb.userCodeMaxNesting", SCOPE.DATABASE, """
      Maximum number of user functions (SQL, OpenCypher, JavaScript) and triggers running inside one another on a thread: a function \
      that calls itself, a trigger whose body writes a record of its own type, two triggers that write to each other's types. Past it the \
      statement fails with a CommandSemanticException instead of overflowing the thread stack. Each level takes a large part of the \
      stack (a JavaScript function the most), so raise it only together with the thread stack size (-Xss). 0 or a negative number \
      means no limit.""",
      Integer.class, 32),

  POLYGLOT_COMMAND_TIMEOUT("arcadedb.polyglotCommand.timeout", SCOPE.DATABASE, "Default timeout for polyglot commands (in ms)",
      Long.class, 10_000),

  POLYGLOT_ENGINE_ENABLED("arcadedb.polyglotEngineEnabled", SCOPE.JVM,
      """
      Enable the GraalVM Polyglot Engine used to register scripting languages (js, python, ...) as query engines. \
      When true (default), the shared Engine is created lazily on first use and all GraalVM languages found on \
      the classpath are registered. When false, the Polyglot engine is not initialised and no polyglot language \
      is registered: this saves tens of MB of heap and class-loading work on small footprints. The 'low-ram' \
      profile sets this to false.""",
      Boolean.class, true),

  QUERY_MAX_HEAP_ELEMENTS_ALLOWED_PER_OP("arcadedb.queryMaxHeapElementsAllowedPerOp", SCOPE.DATABASE, """
      Maximum number of elements (records/groups) allowed in a single query for memory-intensive operations (eg. ORDER BY, GROUP BY \
      and DISTINCT in heap, the result of a LET subquery or of one written inline in an expression (a projection, a function argument, \
      a SET value, a CREATE EDGE endpoint: its bytes are charged to the budget while the list is built, and given back when it is returned) and the rows of a user defined SQL function (against this cap only: no bytes are charged for \
      the body of a function) and the elements of the arrays and objects a user defined JavaScript function answers, the records a MATCH prefetches, the vertices a MATCH while:/maxDepth: walk holds along its current path and the \
      values an aggregate that keeps them holds, like list(), set(), percentile() or the ts.* windows; in OpenCypher also the rows \
      a Cartesian product or a hash join buffers, UNION, collect(), the eager materialization ahead of a write, the rows a CALL that only reads holds ahead of a write (those a CALL that can write holds count against arcadedb.queryMaxHeapRAM alone), and the rows the \
      YIELD/WHERE clause of a SHOW command produces, the objects a GraphQL query builds for one row of its answer, and the lists an expression builds, like a list comprehension or a concatenation, from 8192 elements on), the distinct dimensions a sparse vector search names, and in Gremlin the collections the steps build (fold(), group(), groupCount(), \
      tree(), aggregate(), an element counted once per occurrence in a list), the traversers order(), sample(), barrier(), tail() and the \
      passes of a repeat() hold, the values dedup() remembers and the results toList(), toSet() and next(n) collect in a script. If exceeded, the query fails with a CommandExecutionException. Negative number means no limit. \
      This setting is intended as a safety measure against excessive resource consumption from a single query (eg. prevent OutOfMemory). \
      When left at the default it auto-scales with the JVM max heap (roughly one element every 2KB of heap, never below 500000), so \
      large-cardinality analytical queries (eg. top-N-by-aggregate over millions of distinct keys) complete out of the box on servers \
      with a big heap while small footprints stay protected. Set an explicit value to override the auto-scaling. A GROUP BY \
      aggregated in the workers of a parallel scan checks the limit per worker while it scans and on the merged groups at the \
      end, so its peak can reach the limit times the number of workers. This cap protects against one runaway query: \
      arcadedb.queryMaxHeapRAM bounds what all the queries running at once hold together.""",
      Long.class, 500_000L, null, value -> {
        // Auto-scale the default with the JVM max heap: roughly one element every 2KB, never below the historical 500000 floor.
        final long maxHeap = ProcessMemory.usableHeapBytes();
        if (maxHeap == Long.MAX_VALUE)
          // Heap is unbounded (no -Xmx): keep the conservative floor rather than an effectively unlimited cap.
          return 500_000L;
        return Math.max(500_000L, maxHeap / 2048);
      }),

  QUERY_MAX_HEAP_RAM("arcadedb.queryMaxHeapRAM", SCOPE.JVM, """
      Maximum heap (in MB) the in-memory buffers of all the queries running in the JVM may hold at once, across every \
      database: the rows an ORDER BY sorts, the keys a DISTINCT or a UNION remembers, the groups a GROUP BY keeps, the result \
      of a LET subquery, the records a TRAVERSE has visited and the rows it keeps queued to expand, the records a MATCH prefetches, the record addresses an UPDATE reads ahead \
      of its writes, the cursors a sparse vector search keeps open for the dimensions it names, the values an aggregate like list() or percentile() holds, and in OpenCypher also the values collect() gathers, the rows a Cartesian product or a hash join buffers, the eager \
      materialization ahead of a write, the rows a CALL that only reads holds ahead of a write, the rows a CALL that can write holds while it runs for every input row, and the records a label write (SET n:Label, REMOVE n:Label) replaced until its statement ends, the rows the YIELD/WHERE clause of a SHOW command produces, the objects the rows of a GraphQL answer hold until its result set is closed, the rows and the buckets a TIMESERIES read holds, the rows of a buffered HTTP answer (application/json) and of an MCP answer until it has been sent, the rows, portals and prepared statements a Postgres connection holds and the row it is sending, the temporary ids a gRPC graph batch load keeps until it ends, the collections and the traversers the steps of a Gremlin traversal hold until it is closed, the record addresses an index range reads ahead of a write to its key, or what a transaction holds until it ends (the pages it creates or modifies, the records it writes and the index entries it queues); also the texts and lists an expression or a LET builds, from 64KB on (a single text an expression builds is limited to 100 million characters whatever the budget, and so are the JSON of a value in an HTTP or MCP answer and a list or map in a Postgres answer when the budget is disabled). Every \
      buffer reserves its estimated size from this budget as it grows and gives it \
      back when it is released, so many large queries running together cannot exhaust the heap even when each one stays \
      below arcadedb.queryMaxHeapElementsAllowedPerOp. When there is no room left, the results that wait for their client to \
      read on (a Postgres portal, a Bolt stream, a MongoDB cursor) are closed first, the one idle for the longest first, and the \
      next read of a closed one fails. A query whose buffers would take the reservations past the budget \
      fails with a QueryHeapBudgetExceededException, which is transient: the same query can succeed once the others release \
      what they hold (HTTP answers it with 503). A query that alone needs more than the whole budget fails with a \
      CommandExecutionException instead, since no retry can help it. A transaction that alone needs more than the whole \
      budget fails the same way at the write that asked: it has to be rolled back and its work done again in smaller transactions (in OpenCypher, \
      CALL { ... } IN TRANSACTIONS); a commit, a recovery and a replicated change are never refused. The first 256KB a query buffers are not reserved, so \
      small queries never contend on the budget. When left at the default it is half of the JVM max heap, or of the memory of the machine or container when that is lower. 0 or a negative \
      value disables the budget""",
      Long.class, 0L, null, value -> {
        // Half of the JVM max heap. A JVM that reports no max heap has no half to take.
        final long maxHeap = ProcessMemory.usableHeapBytes();
        return maxHeap == Long.MAX_VALUE ? 0L : maxHeap / 2 / 1024 / 1024;
      }),

  QUERY_MEMORY_PRESSURE_THRESHOLD("arcadedb.queryMemoryPressureThreshold", SCOPE.JVM, """
      Percentage of memory left under which the queries give way to protect the process (issue #16310). The other limits count what the \
      queries hold; this one looks at what the heap can still take before the machine or the container runs out of memory, which can \
      happen well before -Xmx when -Xmx is larger than the memory really available: the operating system then kills the process with \
      no OutOfMemoryError. Nothing happens while the memory available covers everything the heap may still grow by. Below this \
      percentage a scan asks for a garbage collection, which the JVM would not start before -Xmx, the page cache gives back half of \
      its memory, the scans read the smallest batches and a parallel scan goes on with one worker. Below half of it the page cache \
      gives back three quarters, every scan waits for the collection and, unless \
      arcadedb.queryMaxConcurrent is 0, new requests wait in its queue. Below a quarter of it a scan waits up to one second \
      for the memory to come back, then its query fails with a QueryHeapBudgetExceededException, which is transient (HTTP answers it with \
      503). The collection is an explicit one: with a collector that is not concurrent it stops the JVM for its duration, and it is \
      repeated only when it makes room, otherwise after 5 seconds and 20 times its duration at least; with \
      -XX:+DisableExplicitGC it does not run and the rest applies. A warning in the log reports these collections and what to change: they \
      mean that -Xmx is too large for the memory available. A commit, a recovery and a replicated change are never refused. The memory available is known on Linux (where the limit of \
      the container counts too, and the memory used to cache files is available) and on Windows, not on macOS. 0 disables it""",
      Integer.class, 30),

  QUERY_MAX_CONCURRENT("arcadedb.queryMaxConcurrent", SCOPE.JVM, """
      Maximum number of requests of remote clients (HTTP, Postgres, Bolt, Redis, gRPC, Gremlin Server, MCP, MongoDB) that \
      may run at once in the JVM, across every database (issue #9518). A request that arrives when this many are running, \
      or when the heap the running queries hold reserved is above arcadedb.queryAdmissionHeapWatermark, waits in a queue \
      and starts in arrival order (FIFO) as soon as both allow it, instead of running at once and risking a refusal from \
      arcadedb.queryMaxHeapRAM. The wait happens before anything of the request runs, never in the middle of it (except \
      for a result sent in several batches: a large Bolt PULL, a gRPC stream, a Postgres COPY TO STDOUT and a Postgres \
      cursor take a slot for each batch of rows they read, and hold none while they wait for the client), and a query \
      started from inside a running one shares its slot. A request that waits longer than arcadedb.queryQueueTimeout, \
      or that finds arcadedb.queryQueueMaxSize requests already waiting, fails with a QueryAdmissionException, which is \
      transient (HTTP answers it with 503). Waiting requests park the thread that received them, so keep \
      arcadedb.queryQueueMaxSize below arcadedb.server.httpWorkerThreads to leave HTTP threads for the other requests. The \
      MongoDB protocol runs its requests on threads shared by other connections, so it does not wait: a request that \
      cannot start at once is refused. The embedded API does not go through the gate. When left at the default it is \
      twice the number of cores, at least 4. 0 or a negative value disables the gate: every request runs at once""",
      Integer.class, 0, null, value -> Math.max(4, 2 * Runtime.getRuntime().availableProcessors())),

  QUERY_ADMISSION_HEAP_WATERMARK("arcadedb.queryAdmissionHeapWatermark", SCOPE.JVM, """
      Percentage of arcadedb.queryMaxHeapRAM above which the query admission gate (arcadedb.queryMaxConcurrent) stops \
      starting new queries and lets them wait in its queue until the running ones give heap back (issue #9518). A running \
      query keeps growing after it started, so this is headroom, not a guarantee: the heap budget still refuses the query \
      that would exceed it. When no query admitted by the gate is running, the next one starts whatever the heap, so a \
      budget held by other work cannot stall the queue for good. Ignored when the gate or the heap budget is disabled. \
      0 or a negative value admits on the number of running queries alone""",
      Integer.class, 80),

  QUERY_QUEUE_TIMEOUT("arcadedb.queryQueueTimeout", SCOPE.JVM, """
      Maximum time in milliseconds a query waits in the queue of the query admission gate (arcadedb.queryMaxConcurrent) \
      before it fails with a QueryAdmissionException (HTTP 503) without having run (issue #9518). 0 or a negative value \
      does not wait: a query that cannot start at once is refused""",
      Long.class, 30_000L),

  QUERY_QUEUE_MAX_SIZE("arcadedb.queryQueueMaxSize", SCOPE.JVM, """
      Maximum number of queries that may wait in the queue of the query admission gate (arcadedb.queryMaxConcurrent) at \
      once (issue #9518). A query that finds the queue full fails at once with a QueryAdmissionException (HTTP 503) \
      without having run. Each waiting query parks the HTTP worker thread that received it, so this bounds how many of \
      those threads the queue can take away from the other requests. 0 or a negative value disables the queue: a query \
      that cannot start at once is refused""",
      Integer.class, 256),

  QUERY_MAX_RANGE_SIZE("arcadedb.queryMaxRangeSize", SCOPE.DATABASE, """
      Maximum number of elements a range() expression is allowed to produce. If exceeded, the query is rejected with a \
      client error before any element is generated. Negative number means no limit (the hard limit of 2147483647 elements, \
      the maximum size of a Java list, still applies). The range itself is lazy and takes no heap, and the operations \
      whose answer is still an arithmetic progression keep it that way: slicing, tail(), reverse(), coll.sort(), \
      coll.distinct(), coll.toSet(), coll.flatten() and cutting either end with coll.remove(). Its elements are \
      materialised only when the answer cannot be a range - inserting into one, merging two of them, concatenating with \
      +, or serialising the range in a response - so this setting caps the memory a single query can request that way. \
      When left at the default it auto-scales with the JVM max heap (never below 1000000 elements), keeping the \
      worst-case materialisation of a range to a fraction of the heap.""",
      Long.class, 10_000_000L, null, value -> {
        // Auto-scale the default with the JVM max heap. A materialised element costs ~24 bytes (boxed Long plus the
        // reference that holds it) and rendering it in a JSON response costs about as much again, so heap/160 keeps
        // the worst case around a quarter of the heap. Never below the 1000000 floor, so the common
        // "UNWIND range(1, 1000000)" data-generation idiom keeps working on small footprints.
        final long maxHeap = ProcessMemory.usableHeapBytes();
        if (maxHeap == Long.MAX_VALUE)
          // Heap is unbounded (no -Xmx): keep a conservative cap rather than an effectively unlimited one.
          return 10_000_000L;
        return Math.max(1_000_000L, Math.min(Integer.MAX_VALUE, maxHeap / 160));
      }),

  QUERY_MAX_STATEMENT_LENGTH("arcadedb.queryMaxStatementLength", SCOPE.DATABASE, """
      Maximum length in characters of a SQL or OpenCypher statement, or of a SQL script. A longer one is refused with a client \
      error before it is parsed, whichever protocol it comes from: a parsed statement takes many times the memory of its text, so \
      large amounts of data are better sent as parameters, in several statements or through a bulk import. Raise it only if a \
      legitimate statement needs it. What the database holds already (the body of a function or a trigger, the query of a \
      materialized view) and the commands of an import are not refused. When left at the default it scales with the JVM max \
      heap: the bytes of the heap divided by 2048, about 1000000 characters with a 2 GB heap. 0 or a negative value disables it""",
      Long.class, 1_000_000L, null, value -> {
        final long maxHeap = ProcessMemory.usableHeapBytes();
        // Heap is unbounded (no -Xmx): the limit of a 2 GB heap rather than none
        return maxHeap == Long.MAX_VALUE ? 1_000_000L : Math.max(1L, maxHeap / 2048);
      }),

  QUERY_INDEX_MAX_SELECTIVITY("arcadedb.queryIndexMaxSelectivity", SCOPE.DATABASE, """
      Share of a type's records above which an index search, in SQL or OpenCypher, is abandoned for a full scan of \
      the type, when the scan runs on one thread. \
      Before loading any record, the index entries are read alone: when more of them match than this share of the \
      records the type holds, the rows are served by a scan filtered by the same condition, otherwise the matching \
      records are loaded in physical order rather than in index order, each page read once. \
      A scan split across W workers of a parallel scan gives way sooner, at this share divided by (1 + W) / 2: \
      the index entries are read by one thread whatever the parallelism, so the more the scan is split the sooner it \
      wins. With the default, 60% of the type for a sequential scan, 24% on 4 workers, 6% on 18. \
      Applies only where the scan answers the same rows and the order the rows come in cannot show in the output: \
      an aggregation, or an ORDER BY the index does not serve. A query returning the rows as they come keeps the \
      index order. 0 disables it, so every index search is served in index order""",
      Float.class, 0.6f),

  QUERY_PARALLEL_SCAN("arcadedb.queryParallelScan", SCOPE.DATABASE,
      """
      Enable parallel scanning of multiple buckets during full table scans. \
      When true, each bucket is scanned in a separate thread for improved throughput on multi-core systems""",
      Boolean.class, true),

  QUERY_PARALLEL_SCAN_MIN_BUCKETS("arcadedb.queryParallelScanMinBuckets", SCOPE.DATABASE,
      """
      Minimum number of buckets required to trigger parallel scanning. \
      If the type has fewer buckets than this threshold, sequential scanning is used, unless one of its buckets \
      is large enough to be split in page ranges (see arcadedb.queryParallelScanPagesPerUnit)""",
      Integer.class, 2),

  QUERY_PARALLEL_SCAN_PAGES_PER_UNIT("arcadedb.queryParallelScanPagesPerUnit", SCOPE.DATABASE,
      """
      Minimum number of pages of the unit of work a parallel type scan cuts a bucket in: a bucket of at least twice \
      as many pages is scanned by several workers, each on a range of its pages, so a type with a single bucket is \
      scanned in parallel too. The rows are still returned in the order of a sequential scan. 0 disables the split: \
      each bucket is then scanned by one worker""",
      Integer.class, 32),

  QUERY_BATCH_MAX_BYTES("arcadedb.queryBatchMaxBytes", SCOPE.DATABASE,
      """
      Maximum bytes the scan of one bucket reads ahead of the query in one batch (issue #9404): the most one scan may hold, \
      however idle the JVM is. A scan prefetches up to 1,024 records per bucket, which is cheap for small records but holds \
      1,024 whole records when they span several pages (a vertex with a big nested document): that memory is no query's buffer, \
      so no budget accounts for it, and a few dozen concurrent queries exhaust the heap. The batch ends as soon as the bytes it \
      copied out of the pages reach this size, whatever the record count (the size is reached or exceeded by at most one record, \
      and a single record larger than the limit is still assembled whole). A record that fits its own page is a view that keeps \
      the whole page image in the heap: the image is counted once for all the records of the batch on that page, and ends the \
      batch only when the scan moves to another page (issue #15811). The limit applies to each bucket scan on its own, so a type \
      with N buckets can read ahead up to N times this - but never more than arcadedb.queryScanReadAheadMaxRAM allows all the \
      scans together. A scan starts with this size and reads less as the JVM-wide pool and the query heap budget \
      (arcadedb.queryMaxHeapRAM) fill: at most a thirty-second of what is left of the pool, a sixty-fourth of what is left of \
      the budget, down to one record, or the records of one page, at a time. Those shares are read once per batch and are not \
      reservations, so scans that start together each take their share of the same remainder. A batch always holds at least one \
      record. A change applies to the scans opened after it. 0 or a negative value disables the byte bound, and the shrinking \
      with it (record count only)""",
      Long.class, 1024L * 1024),

  QUERY_SCAN_READ_AHEAD_MAX_RAM("arcadedb.queryScanReadAheadMaxRAM", SCOPE.JVM,
      """
      Maximum memory (in MB) the scans of all the queries running in the JVM may hold read ahead at once, across every bucket of \
      every database (issue #9404). A scan reads its records in batches of up to arcadedb.queryBatchMaxBytes; this limit bounds \
      the sum of those batches, so many concurrent scans cannot hold that many times the bound. Each scan starts with its full \
      batch size and gets a smaller one as the pool fills - a thirty-second of what is left of it - down to one record, or the \
      records of one page, at a time. A record that fits its own page is charged with the page image it keeps in the heap, once \
      per page of the batch (issue #15811). The limit is soft: a batch always holds at least one record. The bytes are given \
      back when a batch is handed over, and by the garbage collector for a scan the caller abandoned. The rows the workers of a \
      parallel type scan queue for its consumer are charged to the same pool until the consumer takes them (issue #15491): a \
      worker waits for room before it loads a batch, except the worker of the part of the scan the consumer is reading, which \
      may always queue one batch, so a full pool slows a parallel scan down without stopping it. A queued row is charged with \
      the whole page image it keeps in the heap, not with the size of its record (issue #15315). When left at the default it is \
      an eighth of the JVM max heap, never below 16 MB nor above 200 MB. 0 or a negative value disables the pool""",
      Long.class, 200L, null, value -> Math.clamp(ProcessMemory.usableHeapBytes() / 8 / 1024 / 1024, 16L, 200L)),

  QUERY_PARALLEL_SCAN_MAX_BATCH_BYTES("arcadedb.queryParallelScanMaxBatchBytes", SCOPE.DATABASE,
      """
      Memory backpressure bound that complements the parallel scan's row-count batch size (256): a producer \
      loads each scanned record's content before queuing it (issue #8265), so unlike the lazy shells the \
      queue used to carry, a batch of wide or multi-page records can retain far more heap than a row count \
      alone predicts. A row counts for the memory it keeps: the buffer of a multi-page record, the whole page image for a record \
      that fits in its page, once for all the rows of the batch on that page. Once a batch's total bytes reach this bound, the \
      producer stops adding to it early even if under 256 rows, and starts a new one. Every unit of the scan (a range of pages) has a queue of \
      its own of up to 16 such batches, and the batches queued across all the units of all the parallel scans of the \
      JVM are bounded together by arcadedb.queryScanReadAheadMaxRAM (issue #15491), so this is the per-batch slice of \
      that budget, not the whole of it. A batch is also held to its share of that pool: a quarter of it divided by the threads of \
      the scan producer pool, never below 512 KB (issue #15315). 0 or a negative value disables this bound only, and that share still holds: a batch is \
      bounded by its row count alone when the pool is disabled too""",
      Long.class, 16L * 1024 * 1024),

  // CYPHER
  // `arcadedb.cypher.statementCache` used to be declared here. It had no reader anywhere in the tree and was a
  // duplicate of OPENCYPHER_STATEMENT_CACHE, which is the one LocalDatabase actually sizes the parsed-statement
  // cache from - so a user tuning Cypher plan caching through it changed nothing (issue #7121). Removed rather
  // than wired up: two settings for one cache is the defect, and the surviving one already works.
  CYPHER_MAX_EXPRESSION_DEPTH("arcadedb.cypher.maxExpressionDepth", SCOPE.DATABASE,
      """
      Maximum nesting depth allowed for a single Cypher expression, for example parentheses, list/map literals, \
      function arguments, pattern parentheses or CALL/EXISTS/COUNT/COLLECT subqueries nested inside one another, \
      and the depth of a chain of AND/OR/string-concatenation terms in the resulting expression tree. The levels of \
      all these kinds add up: they are counted cumulatively against this one limit. The ANTLR-generated parser \
      re-enters its expression grammar rule roughly ten Java stack frames per nesting level, so a few thousand \
      levels is enough to exhaust the default JVM thread stack with a payload of only a few KB; a query past this \
      limit is rejected as a normal parse error instead of crashing the worker thread with a StackOverflowError. Real-world queries rarely nest \
      more than a handful of levels, so the default is deliberately generous while staying far below the point \
      where the stack is at risk. Raise it only if a legitimate, deeply-nested or very long generated query needs it. \
      Minimum is 1.""",
      Integer.class, 200, () -> 1),

  CYPHER_MAX_CLAUSES("arcadedb.cypher.maxClauses", SCOPE.DATABASE,
      """
      Maximum number of clauses (MATCH, WITH, CREATE, RETURN, ...) in one query or subquery body; each branch of a \
      UNION is counted on its own, not the UNION as a whole. The clauses of a query \
      execute as a pull pipeline in which every step asks the previous one for its next row, so the Java stack is \
      as deep as the clause chain is long; a query of a few thousand clauses is parsed but then exhausts the JVM \
      thread stack while its rows are fetched (measured on a 1MB thread stack: about 2,500 WITH or 3,000 CREATE \
      clauses). A query past this limit is rejected as a normal parse error. The default leaves room for the \
      759-clause query of the openCypher TCK. Must be at least 1; raise it only if a legitimate, very long \
      generated query needs it.""",
      Integer.class, 1000),

  CYPHER_ALGO_MAX_WORKING_MEMORY("arcadedb.cypher.algoMaxWorkingMemory", SCOPE.DATABASE,
      """
      Maximum heap, in bytes, that a single call to an OpenCypher algorithm procedure may reserve for the working \
      set it builds beside the graph: the graph it loads when no Graph Analytical View covers it (the RID of every \
      vertex, 16 bytes each), the adjacency lists, weighted adjacency lists and degree buffers it \
      materialises from the records or from a view, the edge arrays of algo.mst and algo.msa, the visited sets and \
      traversal state of the walks (algo.bfs, algo.dfs, the path searches), the neighbour bitsets of the clique, \
      triangle and truss algorithms, the random-walk buffers of algo.node2vec (walksPerNode x nodeCount walks of \
      walkLength steps) and algo.randomWalk (a single walk of steps entries), algo.slpa's label memory (one row of \
      iterations entries per node), the nodeCount x dimension embedding and feature matrices of algo.node2vec, \
      algo.fastrp and algo.graphsage, the nodeCount x embeddingDensity sample and race-time matrices of \
      algo.hashgnn, the nodeCount x nodeCount matrices of algo.apsp, algo.simRank, \
      algo.maxFlow and algo.kShortestPaths, and the terminals x nodeCount tables and terminal-pair arrays of \
      algo.steinerTree. Most of these have no graph-derived ceiling to clamp against - unlike a top-k bound, which \
      is capped by the node count - so a large but perfectly in-range int, a terminal list of any length, or simply \
      a large graph, would otherwise reach the allocator unchecked, or wrap the int product on the way there and \
      surface as a NegativeArraySizeException from inside the algorithm. Every estimate is computed in saturating \
      long arithmetic and reserved BEFORE anything is allocated, and reservations accumulate over the call, so what \
      is bounded is the working set of the whole call rather than one allocation of it: a call over the budget is \
      rejected as a client error naming the component and the knobs that produced the estimate, together with this \
      setting. Negative number means no limit. 0 (the default) sizes the budget at each call from the heap the call \
      can actually get: half of what is free after the last collection plus the page cache, which the call takes \
      back from the cache before it allocates, and never less than one eighth of the maximum heap (64MB at least), \
      the fixed budget it replaces (issue #11011). A positive number is a fixed budget.""",
      Long.class, 0L),

  // GRAPHQL
  GRAPHQL_MAX_NESTING_DEPTH("arcadedb.graphql.maxNestingDepth", SCOPE.DATABASE,
      """
      Maximum nesting depth allowed for '{' ... '}' or '[' ... ']' in a single GraphQL document - selection \
      sets (fields nested inside one another), object/interface/input type bodies, and list values/types all \
      use one of these two delimiter pairs and count toward the same limit. The JavaCC-generated parser \
      re-enters its SelectionSet/Field grammar rules, or the mutually-recursive Value/ListValue rules, once per \
      nesting level, so a few thousand levels is enough to exhaust the default JVM thread stack with a payload \
      of only a few KB; a document past this limit is rejected as a normal parse error instead of crashing the \
      worker thread with a StackOverflowError. Real-world documents rarely nest more than a handful of levels, \
      so the default is deliberately generous while staying far below the point where the stack is at risk. \
      Raise it only if a legitimate, deeply-nested or very long generated document needs it.""",
      Integer.class, 200),

  GRAPHQL_MAX_INTROSPECTION_ENTRIES("arcadedb.graphql.maxIntrospectionEntries", SCOPE.DATABASE,
      """
      Maximum size of the answer to one GraphQL introspection query ('__schema' or '__type'), counted in entries: \
      every object built, every selection visited and every type or field skipped counts one. Each alias of a \
      selection is answered under its own response key, so the size follows the aliases and the fragment spreads of \
      the document as much as the size of the schema. A query past the limit is rejected as a normal parse error. \
      The default is well above what the standard introspection query of the common GraphQL tools needs on a schema \
      of thousands of types: raise it only if a legitimate query of a larger schema needs it. 0 or a negative number \
      means no limit.""",
      Integer.class, 2_000_000),

  // INDEXES
  INDEX_BUILD_CHUNK_SIZE_MB("arcadedb.index.buildChunkSizeMB", SCOPE.DATABASE,
      """
      Size in MB for transaction chunks during bulk index creation with WAL disabled. \
      Larger chunks reduce commit overhead but use more memory. \
      Smaller chunks reduce memory pressure but add commit overhead. \
      Recommended: 50MB for typical workloads, 100MB for high-memory systems, 25MB for constrained environments.""",
      Long.class, 50L),

  INDEX_BUILD_SORTED_UNIQUE_MIN_RECORDS("arcadedb.index.buildSortedUniqueMinRecords", SCOPE.DATABASE,
      """
      Minimum number of records a type must hold for CREATE INDEX ... UNIQUE (LSM_TREE, default build mode) to be built \
      with the sorted build instead of the record-at-a-time one (issue #10334). The record-at-a-time build checks every \
      key it adds against the index being built, and that lookup reads every page written so far, so its time grows \
      with the square of the record count. The sorted build sorts the keys externally, within a bounded memory budget, \
      and refuses a duplicate key in the stream. Builds inside a transaction with pending changes to the indexed type's \
      buckets and on replicated databases keep the record-at-a-time build whatever the record count, but from this many \
      records on it no longer checks every key against the index it is filling (issue #10349): it checks the keys once, \
      over the finished index, and refuses the first duplicate then, so a duplicate costs the whole build before it is \
      reported, where the check of every batch refused it at the first batch that held one. An empty transaction (such as \
      the auto-commit one of an HTTP command), or one that wrote only to other types, does not stop the switch. 0 \
      disables the switch and that deferred check with it.""",
      Long.class, 10_000L),

  INDEX_BUILD_SORTED_NON_UNIQUE_MIN_RECORDS("arcadedb.index.buildSortedNonUniqueMinRecords", SCOPE.DATABASE,
      """
      Minimum number of records a type must hold for CREATE INDEX ... NOTUNIQUE (LSM_TREE, default build mode) to be built \
      with the sorted build instead of the record-at-a-time one (issue #10267). The record-at-a-time build adds every key \
      through the transaction bookkeeping of a write, which a bulk build over existing records does not need; the sorted \
      build sorts the keys and writes the index pages directly, and when the keys fit its memory budget it takes about \
      two thirds of the time. Unlike the UNIQUE case (arcadedb.index.buildSortedUniqueMinRecords) the record-at-a-time \
      build is not quadratic here, so the switch is left to the sizes where the saving is felt. The same conditions apply: \
      builds inside a transaction with pending changes to the indexed type's buckets and on replicated databases keep the \
      record-at-a-time build. 0 disables the switch.""",
      Long.class, 1_000_000L),

  INDEX_BUILD_COMMIT_LOCK_TIMEOUT("arcadedb.index.buildCommitLockTimeout", SCOPE.DATABASE,
      """
      Timeout in ms a bulk index build waits for the file locks of ONE of its chunk commits, replacing \
      arcadedb.commitLockTimeout for those commits only. \
      The default there is sized for an interactive transaction, where giving up quickly is right because the \
      caller can retry cheaply. A vector graph persist is the opposite case: it follows a build that can cost tens \
      of minutes, it commits every arcadedb.index.buildChunkSizeMB, and a single chunk that cannot take the lock \
      discards the whole build (issue #7361) - while the contender it waits behind is an ordinary commit that will \
      be done in milliseconds. Waiting is nearly free here; giving up is not. \
      This bounds only how long the build WAITS, never how long it HOLDS, so raising it cannot make any other \
      transaction slower. 0 or less waits indefinitely. \
      The effective value is clamped to be at least arcadedb.commitLockTimeout, so this can never make a build \
      give up sooner than it already would: setting it BELOW that one has no effect.""",
      Long.class, 60_000L),

  INDEX_COMPACTION_RAM_MB("arcadedb.indexCompactionRAM", SCOPE.DATABASE, "Maximum amount of RAM to use for index compaction, in MB",
      Long.class, 300),

  INDEX_COMPACTION_MIN_PAGES_SCHEDULE("arcadedb.indexCompactionMinPagesSchedule", SCOPE.DATABASE,
      "Minimum number of mutable pages for an index to be schedule for automatic compaction. 0 = disabled", Integer.class, 10),

  INDEX_COMPACTION_FULL_SERIES("arcadedb.indexCompactionFullSeriesThreshold", SCOPE.DATABASE,
      "Number of compacted series at which an index compaction runs as a full compaction: every existing series is merged together with the mutable pages into a single fresh series, deletions are resolved and dead entries dropped. Keeps delete-heavy indexes from accumulating unbounded tombstone runs and series. A full compaction can also start earlier, see arcadedb.indexCompactionFullDeadEntriesRatio. 0 = disabled",
      Integer.class, 10),

  INDEX_COMPACTION_FULL_DEAD_ENTRIES_RATIO("arcadedb.indexCompactionFullDeadEntriesRatio", SCOPE.DATABASE,
      """
      Starts a full compaction of an LSM index (see arcadedb.indexCompactionFullSeriesThreshold) as soon as the dead \
      keys its range scans have skipped since the last full compaction reach this multiple of the entries held by its \
      compacted sub-index, whatever the series count. \
      WHY. Incremental compactions keep every tombstone and the entry it kills, so under a delete-heavy workload \
      (a time-ordered sliding window: insert the newest ids, delete the oldest with 'WHERE id < ?') each scan from the \
      low end walks every key deleted since the last full compaction, and that run grows until the series count \
      reaches its threshold (issue #10919). The skipped keys are what the dead entries actually cost; the entries of \
      the compacted sub-index are what a full compaction costs on top of the incremental round it replaces. Starting it \
      once the first has paid for the second bounds the scans to about twice the cost of compacting at the ideal moment, \
      without knowing the workload in advance. \
      An index whose deleted keys are never scanned (point lookups only) does not pay for them and is left to the \
      series threshold, so an insert-mostly index is never rewritten for a handful of deletions. In a cluster the \
      leader compacts and ships the result, so the scans counted are the ones the leader served. \
      Lower values compact sooner (shorter dead runs, more rewriting), higher values later. Default 1. 0 = disabled \
      (only the series threshold applies). Watch 'deadEntriesSkippedSinceFullCompaction' in the index statistics.""",
      Float.class, 1f),

  INDEX_BLOOM_FILTER_RATE("arcadedb.indexBloomFilterRate", SCOPE.DATABASE,
      """
      Target false-positive rate of the bloom filter an index compaction writes for each compacted series of an LSM \
      index, letting a point lookup skip a series that provably cannot hold the key without reading any of its pages. \
      Default 0.01 (1%), enabled. Set to 0 to disable.
      WHAT IT DOES. A lookup walks every compacted series from newest to oldest. A series' root page already rules out \
      a key outside its key RANGE, but not a key inside the range that the series simply does not hold - so without a \
      filter that series still costs a root-page search and a data-page read to discover nothing. The filter answers \
      that question from a single 8 KB page instead.
      WHEN IT HELPS. Most when the compacted series OVERLAP in key range, which is what any key that does not arrive \
      already sorted produces: an email, a UUID, a business id. The extreme case is a bulk load into a UNIQUE index, \
      where the duplicate check for every incoming record misses in every series by definition. Measured on 2M keys \
      over 9 series: absent-key lookups about 2x faster and 2x fewer pages read; keys that ARE present also gain, \
      because a key lives in one series and the filters spare the reader the others.
      WHEN IT DOES NOT. Keys inserted in ascending order (a counter, a timestamp) give each series a disjoint key \
      slice that its root page already rules out for free, leaving the filters little to save. Range scans and cursors \
      never consult them at all: a filter can answer for one key, never for an interval.
      WHAT IT COSTS. About 1.2 bytes per key on disk at 1% (roughly 3% of the index it describes), in a separate \
      '<index>_bf.bfidx' paginated component alongside the compacted index. A false positive costs only the page read \
      that would have happened anyway. During compaction it holds 8 bytes of transient heap per key of the series \
      being written. Lower rates cost more bytes and more probes per lookup; higher rates save space and read more \
      series. Below roughly 0.001 the extra bytes stop paying for themselves.
      OPERATIONAL NOTES. Filters are written by compaction only, so an existing index gains them at its next \
      compaction and never needs a rebuild. They are replicated over HA and included in backups like any other \
      component, and are dropped with the index. An older ArcadeDB does not recognise the file and ignores it, so \
      downgrading is safe for reading - but a downgraded build compacts without maintaining the filters, so prefer \
      running a full compaction (or this setting at 0) if you downgrade and come back. \
      A directory page holds ~255 series; beyond that further series are published without a filter until a full \
      compaction collapses the count, which the default arcadedb.indexCompactionFullSeriesThreshold=10 does long \
      before it can happen. Watch 'bloomSkippedSeries' and 'bloomProbedSeries' in the index statistics to see what \
      the filters are actually saving.
      DISABLING. 0 stops new filters being written immediately and stops existing ones being consulted from the next \
      database open. Lookups then behave exactly as they did before the feature existed.""",
      Float.class, 0.01f),

  VECTOR_INDEX_MAX_DIMENSIONS("arcadedb.vectorIndex.maxDimensions", SCOPE.DATABASE,
      """
      Largest 'dimensions' an LSM_VECTOR index may be created with (issue #12822). The index keeps several buffers \
      of 'dimensions' floats each (4 bytes per component, per buffer), so a value with no upper bound let one \
      CREATE INDEX allocate gigabytes and run the whole server out of heap. The default, 16384 (64 KB per vector), \
      sits well above the widest dense embeddings in common use (a few thousand components) and next to the \
      16,000-component cap other vector stores apply. Checked only when the dimensions of a new index are declared, \
      through SQL CREATE INDEX, Cypher CREATE VECTOR INDEX, the Java builders or an import, and when an index created \
      with 'sizeOnFirstVector' is offered its first vector: an index persisted with a larger value keeps opening and \
      working, and REBUILD INDEX, TRUNCATE TYPE and a bucket added to its type re-create it as it is. \
      A larger value is refused as a client error naming this setting; raise it before creating the index if your \
      vectors really are wider.""",
      Integer.class, 16384),

  VECTOR_INDEX_LOCATION_CACHE_SIZE("arcadedb.vectorIndex.locationCacheSize", SCOPE.DATABASE,
      """
      DEPRECATED and ignored since issue #5568: the location index is always unlimited, and a positive value is \
      reported once per index at WARNING. A vector location is the only record of which record a vector id belongs \
      to and where its entry sits in the index file, and nothing on disk maps a vector id back to an offset, so \
      evicting one destroyed that mapping rather than spilling it to a slower tier: the index under-reported its \
      size, and any reader resolving an evicted id read it as deleted. The limit existed when the index held one \
      location per write; issue #5516 made a tombstoned id release \
      its location, so residency is now proportional to the live vectors (~32 bytes each since issue #5588 laid \
      them out in primitive arrays) instead of to the write history. Issue #5559 removed the bounded backend altogether, so nothing can evict a location any more, and \
      the per-index 'locationCacheSize' METADATA key is now REFUSED rather than ignored - this global setting stays \
      tolerated only so that an existing startup line does not stop a server booting.""",
      Integer.class, -1),

  VECTOR_INDEX_COMPACTION_BLOAT_FACTOR("arcadedb.vectorIndex.compactionBloatFactor", SCOPE.DATABASE,
      """
      How much bigger than its live vectors an LSM_VECTOR data file may get before it compacts itself. \
      The file is append-only - an update writes a new vector plus a tombstone for the one it replaces, a delete \
      writes a tombstone - so it grows with the number of writes while the live set stays the same size; a \
      compaction rewrites it holding the live vectors only. 3 means "reclaim once about two thirds of the file is \
      garbage". Lower reclaims sooner and rewrites more often, higher lets the file grow further and rewrites in \
      bigger, rarer passes. Each pass is a full graph rebuild plus a sequential copy of the live vectors, and it \
      holds the index write lock for that copy. Set to 0 to compact only on an explicit COMPACT INDEX; \
      arcadedb.indexCompactionMinPagesSchedule gates it too, and 0 there disables automatic compaction for every \
      index type. Both are read per commit, so either one takes effect at runtime.""",
      Integer.class, 3),

  VECTOR_INDEX_GRAPH_BUILD_CACHE_SIZE("arcadedb.vectorIndex.graphBuildCacheSize", SCOPE.DATABASE,
      """
      Maximum number of vectors to cache in memory during HNSW graph building. \
      Higher values speed up construction but use more RAM. \
      RAM usage = cacheSize * (dimensions * 4 + 64) bytes. \
      0 (default) sizes it automatically: the cache holds the whole corpus when it fits \
      arcadedb.vectorIndex.graphBuildCacheMaxHeapPercent, for document-backed indexes (no quantization, or \
      PRODUCT) and for inline-quantized indexes (INT8/BINARY). An explicit positive size still wins. \
      An INT8/BINARY corpus that does not fit is not cached as float vectors: the build keeps the quantized rows \
      themselves, spending the same RAM on 4 times (INT8) to 30 times (BINARY) as many vectors, and reads the others \
      from the index pages.""",
      Integer.class, 0),

  VECTOR_INDEX_GRAPH_BUILD_CACHE_MAX_HEAP_PERCENT("arcadedb.vectorIndex.graphBuildCacheMaxHeapPercent", SCOPE.DATABASE,
      """
      Maximum share of the JVM heap ceiling (percentage) the auto-sized graph-build cache may use. Only applies \
      when arcadedb.vectorIndex.graphBuildCacheSize is left at 0. A corpus larger than this budget still builds: \
      the build holds what fits and reads the rest from the index pages. Taken as this percent of -Xmx, then capped at 90% of the \
      heap currently AVAILABLE: a served ingest that already holds the corpus in this JVM must not get a third \
      of the cache an embedded build of the same corpus would get (issue #7146), and an online rebuild that is \
      holding the old graph must still ask for less (issue #6503). Applies to INT8/BINARY as well as fp32. \
      Values above 90 are clamped to 90: no cache is allowed to plan on the whole heap.""",
      Integer.class, 25),

  VECTOR_INDEX_SEARCH_CACHE_SIZE("arcadedb.vectorIndex.searchCacheSize", SCOPE.DATABASE,
      """
      Maximum number of vectors kept in the per-index search cache. The cache is shared by every query on the \
      index and survives across queries, so a working set that fits stays resident instead of being re-read from \
      the documents (or from the quantized index pages) on every beam-search hop. \
      The vectors are held in flat float storage, allocated in chunks of at most 4 MB as they are loaded, plus one \
      8-byte slot per entry: RAM usage = cacheSize times 8 bytes, plus \
      (dimensions * 4) bytes per vector cached. A BINARY index caches the one-bit codes its searches are \
      scored on instead: cacheSize times (ceil(dimensions / 64) * 8 + 8) bytes, the code \
      held in whole 64-bit words plus two ints per slot (about 200 MB for 1M slots of 1536 dimensions). \
      0 (default) sizes it automatically from the range of vector ids of the index, rounded up to a power of two for \
      growth, capped by arcadedb.vectorIndex.searchCacheMaxHeapPercent: when the caches of all the indexes together \
      would plan on more than that share, each is cut to the same level (an index that holds less than the level keeps \
      all it wants). -1 disables the cache entirely.""",
      Integer.class, 0),

  VECTOR_INDEX_SEARCH_CACHE_MAX_HEAP_PERCENT("arcadedb.vectorIndex.searchCacheMaxHeapPercent", SCOPE.DATABASE,
      """
      Upper bound, as a percentage of the JVM heap currently AVAILABLE rather than of the ceiling (issue #6503), \
      on the RAM the automatically sized search caches of a database may use TOGETHER (see \
      arcadedb.vectorIndex.searchCacheSize): a type has one vector index per bucket, and past the share the plans of \
      all the indexes are scaled down together, so that every index that holds vectors keeps a cache (issues #12391 and #13260). \
      A cache is never shrunk once it is built: an index that asks later gets what the earlier ones left. \
      The first cache of a database may take up to 8,192 entries even when the share is smaller; a later one gets a \
      cache only when the share leaves it at least 1,024 entries. \
      Ignored when the cache size is set explicitly. Values above 90 are clamped to 90: no cache is allowed to \
      plan on the whole heap.""",
      Integer.class, 25),

  VECTOR_INDEX_DELTA_CACHE_SIZE("arcadedb.vectorIndex.deltaCacheSize", SCOPE.DATABASE,
      """
      Maximum number of vectors buffered since the last graph rebuild that keep their payload on the heap. \
      Every write appends an entry to that delta buffer so the vector is searchable before it reaches the HNSW \
      graph, and the entry used to carry the whole vector: an ingest that outruns the rebuilds therefore held a \
      second full copy of the corpus in RAM, and a 4.2M x 768-dimension load died of it at -Xmx16g (issue #7357). \
      The vector is already persisted before the entry is buffered, so entries past this cap keep only their id \
      and RID and the delta scan reads the payload back from the pages. \
      RAM usage = deltaCacheSize * (dimensions * 4 + 64) bytes PER INDEX: a type has one vector index per bucket, \
      so an explicit size is multiplied by the number of buckets of every type with a vector index. \
      0 (default) sizes it automatically from arcadedb.vectorIndex.deltaCacheMaxHeapPercent, which bounds all the \
      vector indexes of the database together. -1 keeps every buffered payload on the heap, which is the pre-#7357 \
      behaviour and is unbounded.""",
      Integer.class, 0),

  VECTOR_INDEX_DELTA_CACHE_MAX_HEAP_PERCENT("arcadedb.vectorIndex.deltaCacheMaxHeapPercent", SCOPE.DATABASE,
      """
      Share of the JVM heap ceiling (percentage) the automatically sized delta payload caches of ALL the vector \
      indexes of a database may use together (see arcadedb.vectorIndex.deltaCacheSize). A type has one vector index \
      per bucket and they draw on the same share, so the bound does not grow with the number of buckets or of \
      vector properties (issue #12379); an index that finds the share used up keeps no payload and reads its \
      buffered vectors back from the pages. Ignored when that size is set explicitly. Taken as this percent of \
      -Xmx and then capped at 90% of the heap currently AVAILABLE, the same denominator the graph-build cache \
      uses, so a rebuild holding the old graph and an ingest filling the buffer cannot both plan on the same \
      free heap. Values above 90 are clamped to 90.""",
      Integer.class, 10),

  VECTOR_INDEX_SEARCHER_POOL_SIZE("arcadedb.vectorIndex.searcherPoolSize", SCOPE.DATABASE,
      """
      Maximum number of JVector graph searchers kept alive per vector index for reuse across queries. Each \
      searcher owns the beam-search scratch state (candidate heap, result heaps, visited set) plus a graph view; \
      allocating one per query made that scratch state the largest single source of garbage on a dense-search \
      workload, and the resulting young-GC frequency dominated the query tail latency. \
      0 (default) sizes the pool automatically as 2x the available cores. -1 disables pooling and allocates a \
      searcher per query.""",
      Integer.class, 0),

  VECTOR_INDEX_PREFILTER_MAX_SELECTIVITY("arcadedb.vectorIndex.prefilterMaxSelectivity", SCOPE.DATABASE,
      """
      Maximum fraction of the index's live vectors that a query's RID allow-list may cover and still take the \
      pre-filter plan instead of a Bits-filtered HNSW graph walk, on the plain k-NN path (issue #6502) and the \
      groupBy path (issue #6514) - see vectorIndex.prefilterApproximateMaxSelectivity for the separate threshold \
      the PQ-approximate path uses. The graph's Bits filter only rejects a node once it is popped from \
      the beam - it cannot make the walk itself shrink with a narrower filter - so a selective allow-list makes the \
      beam admit almost nothing and the walk keeps expanding trying to fill k, the search space growing smaller in \
      principle and larger in practice: at the limit, 5 candidates cost more than 20,000. Below this fraction the \
      query instead resolves the allow-list to its ordinals and scores them directly via the index's regular \
      (exact) scoring function, which is O(allow-list) and exact by construction. Above it the allow-list barely \
      narrows the search, the graph walk is already cheap, and resolving every allowed RID up front would cost \
      more than the walk it replaces. Set to 0 to disable the pre-filter plan and always use the graph walk. \
      Shared between the plain and groupBy paths rather than tuned separately: both score candidates the same way \
      (the groupBy path only adds cap bookkeeping on top), and benchmarking found no crossover far enough apart to \
      justify a second setting (see VectorPrefilterBenchmark.PrefilterLatency / VectorPrefilterBenchmark.GroupedPrefilter) - \
      unlike the PQ-approximate path below, whose per-candidate cost is a different shape entirely.""",
      Float.class, 0.2f),

  VECTOR_INDEX_PREFILTER_APPROXIMATE_MAX_SELECTIVITY("arcadedb.vectorIndex.prefilterApproximateMaxSelectivity", SCOPE.DATABASE,
      """
      The vectorIndex.prefilterMaxSelectivity threshold, but for findNeighborsFromVectorApproximate (issue #6514's \
      extension of issue #6502 to the zero-disk-I/O PQ search path) - kept as a separate setting, not \
      folded into that one, because the two paths' pre-filter plans have measurably different crossovers. PQ scores a \
      candidate from in-memory codes, which VectorPrefilterBenchmark.ApproximatePrefilter measured at roughly an order of \
      magnitude cheaper per candidate than the exact plan's page/document read; a Bits-filtered PQ graph walk is \
      correspondingly cheaper too, so it stays the better plan for longer as the allow-list narrows. That benchmark \
      put the actual crossover between the two plans at roughly 6-7% selectivity on a 20,000-vector, 128-dimension \
      index - reusing the plain/groupBy paths' 20% default here would route every query between 7% and 20% \
      selectivity through the more expensive of the two plans, 2-8x slower than simply keeping the graph walk. \
      This default is set conservatively below the measured crossover rather than exactly on it, since the \
      crossover itself will shift with dimension count, graph shape and PQ subspace count in ways a single fixed \
      benchmark cannot cover; a deployment with an unusually cheap or expensive PQ scoring function should \
      re-measure with that benchmark and tune this independently of the exact-path setting. Set to 0 to disable the \
      pre-filter plan and always use the graph walk.""",
      Float.class, 0.05f),

  VECTOR_INDEX_GRAPH_BUILD_PARALLELISM("arcadedb.vectorIndex.graphBuildParallelism", SCOPE.DATABASE,
      """
      Number of threads in the dedicated pool that builds the HNSW graph of a vector index. Graph construction \
      is by far the most expensive part of building a dense index - on a 10M-vector corpus it is over 90% of the \
      total - and it parallelizes well, so this setting is the main lever on build time. \
      0 (default) sizes the pool automatically as the available cores minus one, which leaves a core for request, \
      I/O and GC threads so a rebuild triggered on a live index cannot starve concurrent query traffic. \
      Raise it to the full core count when build time matters more than query headroom, for example during a bulk \
      import; lower it to protect a latency-sensitive workload from an online rebuild. A value above the core count \
      only oversubscribes a CPU-bound phase and is logged as a warning; anything above what ForkJoinPool accepts is \
      clamped rather than failing the build.""",
      Integer.class, 0),

  VECTOR_INDEX_PQ_RETRAIN_GROWTH_FACTOR("arcadedb.vectorIndex.pqRetrainGrowthFactor", SCOPE.DATABASE,
      """
      A graph rebuild of a PRODUCT-quantized vector index keeps the PQ codebook it has and encodes only the vectors added \
      since, as long as the codebook still fits the data (issue #10847). This is the first of the two tests of that fit: \
      the codebook is trained again, and every vector encoded again, once the index holds more than this many times the \
      vectors it held when the codebook was trained. 0 or less retrains on every rebuild, as before #10847. \
      REBUILD INDEX always trains a new codebook.""",
      Float.class, 2.0f),

  VECTOR_INDEX_PQ_RETRAIN_ERROR_RATIO("arcadedb.vectorIndex.pqRetrainErrorRatio", SCOPE.DATABASE,
      """
      The second test of whether a PRODUCT-quantized vector index keeps its PQ codebook across a graph rebuild (issue \
      #10847): the mean relative reconstruction error of a sample of the vectors added since the codebook was trained, \
      against the same error measured on the vectors it was trained on. Once the new vectors are encoded more than this \
      many times worse, their distribution has drifted away from the codebook, and it is trained again. 0 or less \
      disables the test, leaving the growth factor alone to decide.""",
      Float.class, 1.25f),

  VECTOR_INDEX_MUTATIONS_BEFORE_REBUILD("arcadedb.vectorIndex.mutationsBeforeRebuild", SCOPE.DATABASE,
      """
      Number of mutations (inserts/updates/deletes) before rebuilding the HNSW graph index. \
      Higher values reduce rebuild cost but may return slightly stale results in queries. \
      Lower values provide fresher results but rebuild more frequently. \
      Recommended: 50-200 for read-heavy, 200-500 for write-heavy workloads.""",
      Integer.class, 100),

  VECTOR_INDEX_REBUILD_GRAPH_RATIO("arcadedb.vectorIndex.rebuildGraphRatio", SCOPE.DATABASE,
      """
      Fraction of the current graph size that must accumulate as pending mutations before the HNSW graph is \
      rebuilt, on top of the absolute mutationsBeforeRebuild floor. A rebuild always re-indexes the whole graph, \
      so a fixed absolute threshold makes it cost O(index size) for every few new vectors and turns bulk \
      ingestion quadratic. Scaling the threshold with the graph amortizes rebuilds geometrically. \
      Pending vectors stay exactly searchable through the in-memory delta buffer meanwhile, so a higher ratio \
      trades a slightly longer per-query delta scan for far less rebuild CPU. Set to 0 to disable scaling and \
      use only the absolute threshold.""",
      Float.class, 0.2f),

  VECTOR_INDEX_MAX_PENDING_MUTATIONS("arcadedb.vectorIndex.maxPendingMutations", SCOPE.DATABASE,
      """
      Hard ceiling on the rebuild threshold computed from rebuildGraphRatio. Set to 0 for no ceiling. \
      This caps the RATIO-DERIVED term only, and it is read where a rebuild is decided, not where the delta \
      buffer grows, so it does NOT bound that buffer: writes keep appending between rebuilds regardless, and \
      rebuilds are asynchronous, so sustained ingest outruns them. Measured with this set to 500, the buffer \
      reached 45,000 entries, and 42,504 even with the rebuild trigger firing continuously. Note also that \
      mutationsBeforeRebuild is applied as a floor afterwards, so an explicit value above this ceiling wins. \
      Nothing here bounds the buffer. mutationsBeforeRebuild and rebuildGraphRatio only change how OFTEN a \
      rebuild drains it, so its peak follows from how much is written between rebuilds. \
      This ceiling is also a fixed count, so it stops scaling once rebuildGraphRatio x graph size reaches it \
      (at the defaults, 250,000 vectors), from which point the same absolute scan cost lands on an index of any \
      size (issue #6797). maxDeltaScanRatio is the size-independent bound on that cost and is the knob to reach \
      for when query latency, rather than rebuild frequency, is what needs protecting.""",
      Integer.class, 50_000),

  VECTOR_INDEX_MAX_DELTA_SCAN_RATIO("arcadedb.vectorIndex.maxDeltaScanRatio", SCOPE.DATABASE,
      """
      How much brute-force work a query may spend on the in-memory delta buffer, expressed as a multiple of the \
      work its HNSW graph walk already does, before a rebuild is triggered to drain the buffer. Vectors ingested \
      since the last rebuild are answered by a linear scan of that buffer, so this term of a query grows with the \
      buffer while the graph walk it supplements grows only logarithmically with the corpus: at the default \
      maxPendingMutations the scan has been measured at four fifths of query time (issue #6797). The count-based \
      thresholds cannot bound it - mutationsBeforeRebuild and rebuildGraphRatio are denominated in mutations and \
      maxPendingMutations is a fixed number that stops scaling - so this one is denominated in the quantity that \
      actually matters and is measured, not assumed: the engine records how many nodes its graph walks actually \
      visit and compares the buffer against that. 1.0 (the default) lets the scan cost about as much as the walk. \
      Lower it for latency-sensitive read-heavy workloads, raise it to defer rebuilds further, set 0 to disable \
      and leave the count thresholds as the only trigger. \
      Because it is evaluated on the search path against a measured walk cost, a pure-ingest workload never \
      triggers it and keeps the geometric rebuild amortization of rebuildGraphRatio intact; only a workload that \
      is actually paying the scan pays for the extra rebuilds that remove it. The absolute mutationsBeforeRebuild \
      floor still applies, so this can never rebuild more eagerly than that setting allows. \
      A second condition guards it, so that a buffer refilling immediately after a rebuild cannot ask for \
      another one straight away: the brute-force work the scans have actually performed since the last build \
      must have reached what the next build is estimated to cost, both counted in similarity computations. \
      That bounds the extra rebuild CPU this setting can introduce by the query CPU it removes, at any index \
      size and any ingest rate. Both conditions are reported by the index statistics as deltaScanBudget, \
      deltaScanWorkSinceRebuild and estimatedRebuildWork. \
      Note that this is on by default, so an existing deployment that is both query-heavy and ingest-heavy will \
      see more background rebuild activity after upgrading - that being the point, since it is the same \
      deployment that was losing the query time. Set 0 to keep the previous behaviour exactly. \
      Note also that a query answered by the narrow-allow-list pre-filter plan never walks the graph, so it \
      produces nothing to measure and leaves the budget unset; an index queried only that way is not covered by \
      this setting and falls back on the count thresholds.""",
      Float.class, 1.0f),

  VECTOR_INDEX_INACTIVITY_REBUILD_TIMEOUT_MS("arcadedb.vectorIndex.inactivityRebuildTimeoutMs", SCOPE.DATABASE,
      """
      Inactivity timeout in milliseconds before flushing buffered vectors and rebuilding the HNSW graph. \
      When mutations exist but have not reached the rebuild threshold, a timer starts after the last mutation. \
      If no new mutations arrive within this window, the graph is rebuilt asynchronously. \
      Set to 0 to disable (vectors are only flushed when the mutation threshold is reached). \
      Recommended: 10000-30000 for low-volume ingestion workloads.""",
      Integer.class, 15_000),

    VECTOR_INDEX_GRAPH_BUILD_DIAGNOSTICS("arcadedb.vectorIndex.graphBuildDiagnostics", SCOPE.DATABASE,
      """
      Enable diagnostic logging during vector graph build progress (heap/off-heap memory and index file sizes). \
      This provides visibility during graph construction; disable if any logging overhead is a concern.""",
        Boolean.class, true),

  VECTOR_INDEX_MAX_CONCURRENT_REBUILDS("arcadedb.vectorIndex.maxConcurrentRebuilds", SCOPE.JVM,
      """
      Maximum number of vector index graph rebuilds that can run concurrently across all databases. \
      Concurrent rebuilds are memory-intensive; running too many in parallel can cause OOM kills. \
      Set to 1 to serialize all rebuilds (safest for memory). Higher values trade memory for throughput.""",
      Integer.class, 1),

  VECTOR_INDEX_NATIVE_VECTORIZATION("arcadedb.vectorIndex.nativeVectorization", SCOPE.JVM,
      """
      Lets jvector (4.0.2 and later) run its distance math in its native Highway library, called through the Java \
      foreign function API, instead of the Java Vector API. Off by default: on some CPUs the per-call cost of the \
      native calls made building an index of short vectors was higher than the Vector API's. Turn it on to try it \
      on your hardware. It needs Java 22 or later, Linux on x86_64 or aarch64, \
      '--add-modules jdk.incubator.vector' and '--enable-native-access=ALL-UNNAMED' (without the last, Java prints a \
      warning and still loads it). jvector copies the library from its jar to the directory 'java.io.tmpdir' and loads \
      it from there; if that fails (for example a read-only or noexec directory) it logs a warning and uses the Java \
      Vector API. jvector chooses once per JVM, when the first database is opened, so set this before that. An explicit \
      '-Djvector.enable_native_vectorization=true|false' (or its deprecated alias \
      'jvector.experimental.enable_native_vectorization') wins over this setting, and so does \
      '-Djvector.vectorization_provider'. When you have not set the jvector property, this setting writes the system \
      property 'jvector.enable_native_vectorization' (true or false) at startup, so other jvector users in the same JVM \
      see its value. A GraalVM native image never uses the native library.""",
      Boolean.class, false),

  VECTOR_INDEX_REBUILD_MAX_HEAP_PERCENT("arcadedb.vectorIndex.rebuildMaxHeapPercent", SCOPE.DATABASE,
      """
      Share of the currently AVAILABLE heap (percentage) that an online vector graph rebuild's estimated peak \
      footprint may occupy before the rebuild is deferred instead of attempted. An online rebuild keeps the old \
      graph resident so searches keep working, and pays for a full new build's working set on top of it. What \
      keeping the old graph resident actually costs is measured rather than assumed, so a graph whose topology lives \
      on disk - the shape a reopened database serves - is not charged as a second on-heap copy of itself; and the \
      available heap it is judged against counts the page read cache as reclaimable, because it is: a rebuild that \
      fits only by giving some of it up evicts those pages first, and they are read back from disk on demand. \
      With no gate at all it simply attempts \
      the rebuild and dies with an OutOfMemoryError when it does not fit. A deferred cycle is not lost: the next \
      mutation-threshold or inactivity trigger retries it, and pending vectors stay exactly searchable through the \
      in-memory delta buffer meanwhile, so the cost of deferring is a longer delta scan per query rather than \
      wrong or missing results. The estimate is deliberately coarse, so the default is generous: it refuses only \
      when a rebuild is confidently too large, not whenever one looks tight. A first build in the background, a \
      rebuild on close, an explicit \
      REBUILD INDEX and a COMPACT INDEX are never declined. The build a QUERY needs because the index has no usable \
      graph is judged against the same share, with the estimate of a build that has no old graph to keep: it gives up \
      page cache, then runs with a smaller build cache (slower, same graph), and when even the graph alone does not \
      fit, the query fails with a retryable VectorGraphBuildRefusedException (503 on HTTP) instead of building on a \
      heap that full, which is what ends in an OutOfMemoryError that stops the whole server. It is never answered from \
      the pending vectors alone, which would be an incomplete result presented as a complete one. \
      Set to 0 to disable the gate and restore the attempt-and-hope behaviour. Values above 90 are clamped to 90: \
      a rebuild is never allowed to plan on the whole heap, since the request, I/O and GC threads need some too.""",
      Integer.class, 90),

  VECTOR_INDEX_REBUILD_DEFERRAL_COOLDOWN_MS("arcadedb.vectorIndex.rebuildDeferralCooldownMs", SCOPE.DATABASE,
      """
      How long, in milliseconds, an online vector graph rebuild that was deferred for lack of heap \
      (see arcadedb.vectorIndex.rebuildMaxHeapPercent) waits before another one may be attempted. \
      A deferral does not consume the pending mutations that triggered it - only a successful build does - so the \
      trigger condition is still true the instant the deferred cycle ends. Without a cooldown the next search \
      re-triggers immediately, and since a search checks on every query, a large heap-constrained index would \
      spawn a rebuild thread, take and release the JVM-wide rebuild permit and log a warning once PER QUERY: \
      thread churn and lock contention added precisely when the JVM is already short of memory, which works \
      against the deferral's own purpose. \
      The wait is not lost time: pending vectors stay exactly searchable through the in-memory delta buffer \
      throughout, so the cost is a slightly longer delta scan per query, which is what a deferral costs anyway. \
      Set to 0 to retry as soon as the next trigger fires.""",
      Integer.class, 30_000),

  VECTOR_INDEX_WARM_UP_AFTER_SCHEMA_RELOAD_DELAY_MS("arcadedb.vectorIndex.warmUpAfterSchemaReloadDelayMs", SCOPE.DATABASE,
      """
      A schema reload (on an HA replica, every schema entry the incremental refresh declines) replaces every index with \
      a freshly built instance, and a vector index starts out with nothing resident: the next search reads all of its \
      pages to rebuild the location map, then loads or rebuilds the graph on the query thread. This is how long, in \
      milliseconds, the database waits after a reload, with no further reload, before warming in the background - on \
      one thread, one index after the other - the vector indexes whose replaced instance had a graph resident. The wait \
      is what makes a burst of DDL statements cost one warm-up and not one per statement. A search that arrives meanwhile \
      joins the load in progress. Indexes that were never searched are not warmed. \
      Set to 0 to start right after the reload, or to -1 to disable and leave it to the first search.""",
      Integer.class, 1_000),

  VECTOR_INDEX_REBUILD_PERMIT_TIMEOUT_MS("arcadedb.vectorIndex.rebuildPermitTimeoutMs", SCOPE.JVM,
      """
      Maximum time in milliseconds an async vector index rebuild waits to acquire a JVM-wide rebuild permit \
      (see arcadedb.vectorIndex.maxConcurrentRebuilds) before giving up on that rebuild cycle. Without this \
      bound, a single rebuild that never returns its permit (e.g. one whose worker threads do not respond to \
      interruption) would starve every other vector index's rebuild across the whole process indefinitely. \
      A skipped cycle is not lost: the next mutation-threshold or inactivity trigger retries it.""",
      Integer.class, 600_000),

  // NETWORK
  NETWORK_SAME_SERVER_ERROR_RETRIES("arcadedb.network.sameServerErrorRetry", SCOPE.SERVER,
      "Number of automatic retries in case of IO errors with a specific server. If replica servers are configured, look also at HA_ERROR_RETRY setting. 0 (default) = no retry",
      Integer.class, 0),

  NETWORK_RETRY_AFTER_MAX_WAIT("arcadedb.network.retryAfterMaxWait", SCOPE.SERVER, """
      Upper bound, in milliseconds, on how long the remote client honors the Retry-After a server sends with a request it \
      refused before running it (a 503 from a node installing a snapshot) before retrying it: the transaction retry loop \
      and the election retry loop wait at least that long, and the hint is capped at this value, so a misbehaving \
      server cannot park the client. A random spread of up to a tenth of the hint is added on top, so the clients a node \
      refused together do not all come back at once. The most a refused request can wait is therefore 1.1 times this \
      value per retry: txRetries - 1 pauses for a transaction, arcadedb.ha.clientElectionRetryCount for a command. 0 \
      ignores Retry-After, leaving only the retry backoff (issue #8617)""", Long.class, 30_000L),

  NETWORK_SOCKET_TIMEOUT("arcadedb.network.socketTimeout", SCOPE.SERVER, "TCP/IP Socket timeout (in ms)", Integer.class, 30000),

  NETWORK_REMOTE_FETCH_CONNECT_TIMEOUT("arcadedb.network.remoteFetchConnectTimeout", SCOPE.SERVER, """
      Connect timeout, in milliseconds, for an OUTBOUND fetch of a caller-supplied URL - `IMPORT DATABASE`,
      `RESTORE DATABASE` and the openCypher `LOAD CSV` - applied to every hop of the redirect chain. 0 means the
      JDK default, which is no timeout at all: a host that accepts nothing and refuses nothing would block the
      calling thread indefinitely. A negative value is not one the JDK accepts, so it falls back to the 30s
      default rather than failing the fetch it was read for.""", Integer.class, 30_000),

  NETWORK_REMOTE_FETCH_READ_TIMEOUT("arcadedb.network.remoteFetchReadTimeout", SCOPE.SERVER, """
      Read timeout, in milliseconds, for an OUTBOUND fetch of a caller-supplied URL - `IMPORT DATABASE`,
      `RESTORE DATABASE` and the openCypher `LOAD CSV`. It bounds EACH read, not the transfer: a large remote
      source may legitimately take much longer than this to arrive, as long as it keeps sending. 0 means the JDK
      default, which is no timeout at all - a source that stops sending and never closes the socket (a hung HTTP
      connection, a proxy that holds the socket open after the origin dies) then blocks the calling thread for as
      long as the socket stays open, which is what issue #7500 is about. Raise it for a slow origin rather than
      disabling it. A negative value is not one the JDK accepts, so it falls back to the 30s default rather than
      failing the fetch it was read for.""", Integer.class, 30_000),

  NETWORK_SOCKET_KEEP_ALIVE("arcadedb.network.socketKeepAlive", SCOPE.SERVER, """
      Enable TCP keepalive (SO_KEEPALIVE) on every wire-protocol socket. The Postgres and Redis executors drop the
      socket read timeout to infinite once a connection is authenticated, because an authenticated client legitimately
      holds an idle connection open, and those protocols carry no application-level heartbeat. With keepalive off, a
      peer that dies without a FIN/RST (host crash, silent partition) leaves the server thread blocked in read()
      forever, leaking a thread and a file descriptor per event. Keepalive lets the OS discover the dead peer and fail
      the read.""", Boolean.class, true),

  NETWORK_SOCKET_KEEP_ALIVE_IDLE("arcadedb.network.socketKeepAliveIdle", SCOPE.SERVER, """
      Seconds an authenticated connection may sit idle before the OS sends the first TCP keepalive probe. Only applied
      when the JDK and the platform expose TCP_KEEPIDLE (Linux and macOS do); elsewhere the system-wide default
      applies, which is typically 2 hours. 0 leaves the system default in place.""", Integer.class, 120),

  NETWORK_SOCKET_KEEP_ALIVE_INTERVAL("arcadedb.network.socketKeepAliveInterval", SCOPE.SERVER, """
      Seconds between TCP keepalive probes once the first one has gone unanswered (TCP_KEEPINTERVAL). 0 leaves the
      system default in place.""", Integer.class, 15),

  NETWORK_SOCKET_KEEP_ALIVE_COUNT("arcadedb.network.socketKeepAliveCount", SCOPE.SERVER, """
      Number of unanswered TCP keepalive probes after which the connection is declared dead (TCP_KEEPCOUNT). With the
      defaults a dead peer is detected about 3 minutes after the connection goes idle. 0 leaves the system default in
      place.""", Integer.class, 4),

  NETWORK_MAX_PREAUTH_CONNECTIONS("arcadedb.network.maxPreAuthConnections", SCOPE.SERVER, """
      Maximum number of connections a binary wire-protocol listener (Postgres, Redis, BOLT, MongoDB) or the gRPC server
      may hold in the phase before authentication, which for gRPC lasts until a call of the connection is authenticated.
      Each accepted socket costs one file descriptor, and one thread or, for MongoDB and gRPC, the memory of its requests,
      before the client has proved who it is, and the handshake timeout (arcadedb.network.socketTimeout) only bounds how
      long each one may stay there, not how many there can be. Past this cap the listener closes, for each connection it
      admits, the oldest unauthenticated connection of the client address that holds the most of them. The cap is per
      listener, so the connections to one protocol cannot use up the budget that lets clients of another log in; the
      standard and the xDS gRPC server share one. The MongoDB listener counts the unauthenticated connections that have
      sent a request (the ones a driver monitors the server with) apart from the others, up to the same maximum. 0 means
      unlimited.""", Integer.class, 500),

  NETWORK_PREAUTH_TIMEOUT("arcadedb.network.preAuthTimeout", SCOPE.SERVER, """
      Maximum time, in milliseconds, a binary wire-protocol connection (Postgres, Redis, BOLT, MongoDB, gRPC) may stay in
      the phase before authentication, counted from the moment it is accepted: past it the connection is closed whatever
      it is doing. The handshake timeout (arcadedb.network.socketTimeout) closes a connection that sends NOTHING for that
      long, so a client that keeps sending a few bytes, or a command it is refused for, would otherwise hold its
      pre-authentication slot (arcadedb.network.maxPreAuthConnections) for ever, and enough of them lock every other
      client out of the listener. The deadline is checked once a second, so a connection is closed up to about one second
      after it. A gRPC connection that only asks for the health of the server is closed too: its open calls get two
      seconds to end, and its client connects again at its next call. An unauthenticated MongoDB connection that has sent
      a request is closed instead after four times this value, and no less than 2 minutes, without another one. 0
      disables the limit.""", Long.class, 30_000L),

  NETWORK_USE_SSL("arcadedb.ssl.enabled", SCOPE.SERVER, "Use SSL for client connections", Boolean.class, false),

  NETWORK_SSL_KEYSTORE("arcadedb.ssl.keyStore", SCOPE.SERVER, "Path where the SSL certificates are stored", String.class, null),

  NETWORK_SSL_KEYSTORE_PASSWORD("arcadedb.ssl.keyStorePassword", SCOPE.SERVER, "Password to open the SSL key store", String.class,
      null),

  NETWORK_SSL_TRUSTSTORE("arcadedb.ssl.trustStore", SCOPE.SERVER, "Path to the SSL trust store", String.class, null),

  NETWORK_SSL_TRUSTSTORE_PASSWORD("arcadedb.ssl.trustStorePassword", SCOPE.SERVER, "Password to open the SSL trust store",
      String.class, null),

  // SERVER
  SERVER_NAME("arcadedb.server.name", SCOPE.SERVER, "Server name", String.class, Constants.PRODUCT + "_0"),

  INSTANCE_ID("arcadedb.instance.id", SCOPE.DATABASE,
      "Optional instance id (format 'adb-' followed by a lowercase UUID) to use instead of the one ArcadeDB generates and "
          + "persists in the file '.instance.id' of the databases directory (or, where older versions kept it, 'instance.id' of "
          + "the server configuration directory). Set it when no directory is writable or persistent. The id identifies this "
          + "instance (standalone server, HA node or embedded engine) to ArcadeData support. It is NOT a credential and is "
          + "never used for authentication. Empty means generated. A malformed value is ignored with a warning", String.class,
      ""),

  INSTANCE_DERIVED("arcadedb.instance.derived", SCOPE.SERVER,
      "Computes the instance id from the cluster name (arcadedb.ha.clusterName) and the server name (arcadedb.server.name) "
          + "instead of generating and persisting it, so a server with no persistent directory (a container without a volume, "
          + "a Kubernetes StatefulSet pod) keeps the same id on every restart. The names must be unique per node and stable "
          + "(a StatefulSet pod name is). Ignored when arcadedb.instance.id is set", Boolean.class, false),

  SUPPORT_URL("arcadedb.support.url", SCOPE.SERVER,
      "Base URL of the ArcadeData customer portal used by the Support tab of Studio. Must be HTTPS (plain HTTP is accepted only "
          + "for localhost/127.0.0.1, for tests). Overrides the value registered in the file 'support.json' of the server "
          + "configuration directory", String.class, "https://portal.arcadedb.com"),

  SUPPORT_CLIENT_ID("arcadedb.support.clientId", SCOPE.SERVER,
      "Client ID (workspace id) of the ArcadeData customer portal used by the Support tab of Studio. Together with "
          + "arcadedb.support.clientKey it registers the server without using Studio (e.g. containers or Kubernetes secrets) "
          + "and overrides the file 'support.json' of the server configuration directory. Empty means not set", String.class, ""),

  SUPPORT_CLIENT_KEY("arcadedb.support.clientKey", SCOPE.SERVER,
      "Client key (a 'wsk_...' workspace key) of the ArcadeData customer portal used by the Support tab of Studio. It is a "
          + "credential: it is masked when settings are listed or dumped, never returned by any API and never logged. "
          + "Empty means not set", String.class, ""),

  SUPPORT_AUTO_REGISTER("arcadedb.support.autoRegister", SCOPE.SERVER,
      "Registers the server as an installation of its workspace in the ArcadeData customer portal without anybody opening "
          + "Studio: once shortly after the start of a server that holds a support key (arcadedb.support.clientKey or the file "
          + "'support.json'), and then once a day. It sends the same redacted diagnostics Studio sends (never logs, never "
          + "database contents) and only fills fields the portal has blank. Set it to false to register only from Studio or the "
          + "console", Boolean.class, true),

  SERVER_ROOT_PASSWORD("arcadedb.server.rootPassword", SCOPE.SERVER,
      "Password for root user to use at first startup of the server. Set this to avoid asking the password to the user",
      String.class, null),

  SERVER_ROOT_PASSWORD_PATH("arcadedb.server.rootPasswordPath", SCOPE.SERVER,
      "Path to file with password for root user to use at first startup of the server. Set this to avoid asking the password to the user. "
          + "With HA enabled and no arcadedb.ha.clusterToken or arcadedb.ha.clusterTokenPath, the cluster token is derived from this password",
      String.class, null),

  SERVER_MODE("arcadedb.server.mode", SCOPE.SERVER, "Server mode between 'development', 'test' and 'production'", String.class,
      "development", Set.of((Object[]) new String[]{"development", "test", "production"})),

  STUDIO_ENABLED("arcadedb.studio.enabled", SCOPE.SERVER,
      """
      Force-enable the Studio web tool (static content) even when the server runs in 'production' mode. In 'development' and \
      'test' mode Studio is always served; in 'production' mode it is disabled by default and this setting can re-enable it""",
      Boolean.class, false),

  SERVER_SHUTDOWN_TIMEOUT("arcadedb.server.shutdownTimeout", SCOPE.SERVER,
      """
      Milliseconds the JVM shutdown hook waits for the server lifecycle lock before giving up and letting \
      the JVM exit WITHOUT a graceful stop. It only matters when another thread holds the lifecycle lock \
      when the shutdown signal arrives - a stop() in progress, a start() that has already opened its \
      databases (they open long before the HTTP service, the plugins and HA come up), or the tail of \
      start() after the status has already turned ONLINE: normally the hook takes the lock immediately \
      and this value is never reached, and while the server is still STARTING with no database open yet \
      the hook uses a fixed 2000ms bound instead, which this setting does not govern. Giving up leaves \
      databases as a kill would - the next open replays the WAL - which is the lesser evil, because a hook \
      that waits forever can make the process unkillable (issue #5418). Raise it if a legitimate shutdown \
      of very large databases needs longer than the default.""",
      Long.class, 60_000L),

  // Metrics
  SERVER_METRICS("arcadedb.serverMetrics", SCOPE.SERVER, "True to enable metrics", Boolean.class, true),

  SERVER_METRICS_LOGGING("arcadedb.serverMetrics.logging", SCOPE.SERVER, "True to enable metrics logging", Boolean.class, false),

  SERVER_METRICS_PROMETHEUS_REQUIRE_AUTHENTICATION("arcadedb.serverMetrics.prometheus.requireAuthentication", SCOPE.SERVER, """
      True (the default) to require authentication on the /prometheus scrape endpoint. Issue #7124: the plugin \
      reads this setting with a STRICT parse and treats anything that is neither `true` nor `false` as `true`, so a \
      typo cannot silently publish the endpoint unauthenticated. Issue #7222 made that promise hold on every \
      writer: a value that is neither `true` nor `false` is refused where it enters - by an admin command, and by \
      a system property or environment variable - and the setting keeps its default of true. Issue #7159 made it \
      live: the /prometheus route reads this setting on every scrape, so a change through SET SERVER SETTING or \
      the set_server_setting tool takes effect at once instead of at the next server restart.""", Boolean.class,
      true),

  SERVER_METRICS_OTLP_ENABLED("arcadedb.serverMetrics.otlp.enabled", SCOPE.SERVER,
      "Enable pushing the server metrics to an OTLP endpoint, alongside (never replacing) the Prometheus scrape endpoint. Requires the optional metrics plugin on the classpath and arcadedb.serverMetrics to be true",
      Boolean.class, false),

  SERVER_METRICS_OTLP_ENDPOINT("arcadedb.serverMetrics.otlp.endpoint", SCOPE.SERVER, """
      OTLP metrics export endpoint. Metrics are pushed over OTLP/HTTP (protobuf), not gRPC, so this is the collector's \
      HTTP receiver (port 4318, path /v1/metrics), not the gRPC port 4317. A URL without a path gets /v1/metrics \
      appended""", String.class, "http://localhost:4318/v1/metrics"),

  SERVER_METRICS_OTLP_STEP("arcadedb.serverMetrics.otlp.step", SCOPE.SERVER, """
      How often the server metrics are pushed to the OTLP endpoint, in milliseconds. Also the window a step-based \
      meter (a rate, a max) is measured over. Not positive keeps Micrometer's default of one minute; a positive value \
      below 1000 is raised to 1000, so a typo cannot push to the collector in a busy loop. Read when the metrics \
      plugin starts""", Long.class, 60_000L),

  SERVER_METRICS_TRACING_ENABLED("arcadedb.serverMetrics.tracing.enabled", SCOPE.SERVER,
      "Enable OpenTelemetry distributed tracing (requires the optional tracing plugin on the classpath). Spans are produced for every HTTP request (continuing an incoming W3C traceparent header) and, as its children, for every query and command at the engine boundary, whatever the protocol; there is no span per gRPC call or per transaction, and requests ArcadeDB sends to other servers (for example a follower forwarding to the leader) carry no traceparent. Note: query/command spans include the statement text as the db.statement span attribute, which may contain sensitive data, so secure the OTLP collector endpoint",
      Boolean.class, false),

  SERVER_METRICS_TRACING_ENDPOINT("arcadedb.serverMetrics.tracing.endpoint", SCOPE.SERVER, "OTLP trace export endpoint", String.class,
      "http://localhost:4317"),

  SERVER_METRICS_TRACING_SAMPLING_RATE("arcadedb.serverMetrics.tracing.samplingRate", SCOPE.SERVER,
      "Parent-based trace sampling ratio in [0.0,1.0]: 0 samples no new trace (a trace an upstream caller sampled is still continued), 1 samples every one. A value outside the range is clamped to it, with a WARNING, when the tracing plugin starts", Float.class, 0.0f),

  SERVER_METRICS_TRACING_EXCLUDED_PATHS("arcadedb.serverMetrics.tracing.excludedPaths", SCOPE.SERVER, """
      Comma-separated HTTP request paths that never produce a trace span, matched exactly against the request path \
      (query string excluded, one trailing slash ignored, no wildcards). The default leaves out the readiness and health probes, which a container \
      orchestrator or load balancer calls every few seconds and which would otherwise flood the trace backend \
      with noise (issue #7295). Only the tracing handler declines these requests: the Micrometer \
      Observation stays alive for any other handler, and the HTTP request timer (arcadedb.http.requests) still counts \
      them. Set it to an empty string to trace every request. Read \
      when the tracing plugin starts.""", String.class, "/api/v1/ready,/api/v1/health"),

  SERVER_METRICS_SERVICE_NAME("arcadedb.serverMetrics.serviceName", SCOPE.SERVER, """
      The OpenTelemetry service.name resource attribute the tracing and OTLP metrics plugins report. The standard \
      OpenTelemetry environment variables take precedence, as they do for any OpenTelemetry SDK: OTEL_SERVICE_NAME \
      first, then a service.name entry in OTEL_RESOURCE_ATTRIBUTES (whose other attributes are reported as well); \
      this setting applies only when neither names a service. Before issue #7295 the tracing plugin ignored both \
      variables and reported unknown_service:java. Read when the plugins start.""", String.class, "arcadedb"),

  SERVER_HEALTH_CHECK_ENABLED("arcadedb.server.healthCheck.enabled", SCOPE.SERVER, """
      True (the default) to run the server health monitor: one daemon thread that samples free disk space on \
      the databases' filesystem, available heap, and the average JVM safepoint pause, and writes a WARNING to \
      the server event log when one of them degrades. Each warning is rate limited - 24h for low disk, 30 \
      minutes for heap pressure and for safepoint spikes - so a server that stays degraded reports it \
      periodically rather than every sampling interval. Issue #7160: the monitor existed but nothing \
      constructed it, so none of its checks ran; the low-disk warning in particular is the signal that \
      precedes a database that can no longer write. Read at server start.""", Boolean.class, true),

  SERVER_READINESS_REQUIRES_HA("arcadedb.server.readinessRequiresHA", SCOPE.SERVER,
      "When true and HA is active, /api/v1/ready also requires the node to have joined the Raft group and be caught up. Default false preserves current readiness behavior.",
      Boolean.class, false),

  SERVER_READINESS_HA_MAX_LAG("arcadedb.server.readinessHAMaxLag", SCOPE.SERVER,
      "When SERVER_READINESS_REQUIRES_HA is true, the maximum number of Raft log entries a follower may lag behind the commit index (commitIndex - lastAppliedIndex) and still report Ready. The lag is checked against both the follower's own commit index and the one its leader reports (read by the health monitor every arcadedb.ha.healthCheckInterval), so a follower whose replication channel is wedged is not reported as caught up. Keeps /api/v1/ready returning 503 until a (re)joined follower has replayed the committed log, so a rolling restart does not drop the write quorum.",
      Long.class, 100L),

  // The console formatter is chosen once, on the first log record the JVM emits, which is almost always before a
  // server configuration file, a fromJSON, or the settings API has had a chance to speak. Without this callback the
  // setting only ever worked as a raw -D/env system property and every supported channel silently kept the default
  // formatter (issue #7121). Re-selecting on set is enough: DefaultLogger swaps the formatter on the console handler
  // it already installed, and is a no-op before the logger is initialized (init() then picks the value up itself).
  SERVER_LOG_FORMAT("arcadedb.server.logFormat", SCOPE.SERVER,
      "Console log format: 'text' (default, human-readable) or 'json' (one JSON object per line with correlation fields)",
      String.class, "text", //
      value -> {
        DefaultLogger.refreshConsoleFormatter(value != null ? value.toString() : null);
        return value;
      }),

  SERVER_LOG_INCLUDE_TRACE("arcadedb.server.logIncludeTrace", SCOPE.SERVER,
      "In text log mode, append [traceId=...] to each line while a trace is active. Default false preserves current text output.",
      Boolean.class, false),

  //paths
  SERVER_ROOT_PATH("arcadedb.server.rootPath", SCOPE.SERVER,
      "Root path in the file system where the server is looking for files. By default is the current directory", String.class,
      null),

  // Default must stay in sync with DefaultLogger.DEFAULT_LOG_DIR so the resolver fallback and the config default agree.
  SERVER_LOGS_DIRECTORY("arcadedb.server.logsDirectory", SCOPE.JVM,
      "Directory where the server writes log files, referenced as ${arcadedb.server.logsDirectory} in arcadedb-log.properties. Defaults to './log'; set to an absolute writable path for read-only root filesystems.",
      String.class, "./log"),

  SERVER_SOFT_MAX_HEAP_PERCENT("arcadedb.server.softMaxHeapPercent", SCOPE.JVM,
      """
      Share of the heap ceiling (-Xmx, as a percentage) the server asks the garbage collector to keep the heap within when it \
      starts, through -XX:SoftMaxHeapSize, if the JVM was started without one. ZGC, the collector of the Docker image, grows \
      the heap to its ceiling under a sustained write load however little of it is live, and that memory stays committed; \
      with a soft limit it collects earlier and grows past the limit only when allocations would otherwise stall. Collectors \
      that have no soft limit (G1, Parallel, Serial) ignore it. 0 leaves the JVM's own value (the ceiling).""",
      Integer.class, 60),

  SERVER_DATABASE_DIRECTORY("arcadedb.server.databaseDirectory", SCOPE.JVM, "Directory containing the database", String.class,
      "${arcadedb.server.rootPath}/databases"),

  SERVER_BACKUP_DIRECTORY("arcadedb.server.backupDirectory", SCOPE.JVM, "Directory containing the backups", String.class,
      "${arcadedb.server.rootPath}/backups"),

  // Issue #7415: read once, when the server is constructed, and not re-read afterwards. The server configuration
  // file (server-configuration.json) is itself one of the files this directory holds, so it cannot relocate it.
  SERVER_CONFIG_DIRECTORY("arcadedb.server.configDirectory", SCOPE.JVM, """
      Directory containing the server configuration files: server-configuration.json, the security files \
      (server-users.jsonl, server-groups.json, server-api-tokens.json), backup.json, ai.json, mcp-config.json and \
      gremlin-server.yaml. Defaults to the 'config' directory under the server root path. Set it, as a system property \
      or environment variable, to keep the configuration on a persistent volume (e.g. next to the databases on \
      Kubernetes). The logging configuration (arcadedb-log.properties) is not read from here: it is loaded by the JVM \
      through -Djava.util.logging.config.file""",
      String.class, "${arcadedb.server.rootPath}/config"),

  SERVER_RESTORE_IMPORT_ALLOW_LOCAL_URLS("arcadedb.server.restoreImportAllowLocalUrls", SCOPE.SERVER,
      "Allow the 'restore database' and 'import database' server commands to fetch from local-file ('file://') URLs and from private, loopback or link-local network hosts. Disabled by default to prevent SSRF and local-file-read via a client-supplied URL; enable only when the operator explicitly trusts these sources",
      Boolean.class, false),

  SERVER_DATABASE_LOADATSTARTUP("arcadedb.server.databaseLoadAtStartup", SCOPE.SERVER,
      "Open all the available databases at server startup", Boolean.class, true),

  SERVER_DATABASE_IDLE_TIMEOUT("arcadedb.server.databaseIdleTimeout", SCOPE.SERVER, """
      Closes a database no client has used for this long, in milliseconds (0 = never). Used means any query, command, \
      transaction or record operation, from any protocol; a database with a transaction open, a statement running or \
      asynchronous work queued is never closed, however long it has been quiet. The files stay where they are and the \
      next request of any protocol reopens the database, as one not opened at startup is. In a cluster every node closes \
      its own copy on its own clock: applying a replicated write counts as a use, and the next one reopens a closed \
      copy. A database listed in arcadedb.server.databaseIdleExclude is never closed""", Long.class, 0L),

  SERVER_DATABASE_IDLE_CHECK_INTERVAL("arcadedb.server.databaseIdleCheckInterval", SCOPE.SERVER, """
      How often, in milliseconds, the server looks for databases to close for idleness \
      (arcadedb.server.databaseIdleTimeout) or beyond the cap on open databases (arcadedb.server.maxOpenDatabases). \
      Idleness is measured at this resolution""", Long.class, 60_000L),

  SERVER_DATABASE_IDLE_MAX_CLOSES_PER_CHECK("arcadedb.server.databaseIdleMaxClosesPerCheck", SCOPE.SERVER, """
      The most databases one check closes, for idleness and for the cap on open databases together, so that a burst \
      of databases going idle at once is closed over several checks (0 = no bound)""", Integer.class, 10),

  SERVER_DATABASE_IDLE_EXCLUDE("arcadedb.server.databaseIdleExclude", SCOPE.SERVER, """
      Comma-separated names of the databases never closed for idleness or for the cap on open databases""", String.class,
      ""),

  SERVER_MAX_OPEN_DATABASES("arcadedb.server.maxOpenDatabases", SCOPE.SERVER, """
      The most databases kept open at once (0 = no cap). Beyond it, each idle check closes the least recently used \
      databases that are not in use, idle timeout or not, until the count is back under the cap. A database in use is \
      never closed, so the cap can be exceeded while more databases than that are busy. The same exclusions as the idle \
      timeout apply. In a cluster each node applies the cap to its own copies""", Integer.class, 0),

  SERVER_QUERY_WARM_UP("arcadedb.server.queryWarmUp", SCOPE.SERVER, """
      Once the server is online, warms the query stack in the background: parses a SQL statement and runs a trivial \
      statement in SQL and OpenCypher on a database the server holds open, so the first client request does not pay for \
      loading the parsers and the function registry""", Boolean.class, true),

  SERVER_DEFAULT_DATABASES("arcadedb.server.defaultDatabases", SCOPE.SERVER, """
      The default databases created when the server starts. The format is `(<database-name>[(<user-name>:<user-passwd>[:<user-group>])[,]*])[{import|restore:<URL>}][;]*'. Pay attention on using `;`\
       to separate databases and `,` to separate credentials. The supported actions are `import` and `restore`. Example: `Universe[albert:einstein:admin];Amiga[Jay:Miner,Jack:Tramiel]{import:/tmp/movies.tgz}`. \
       A `:`, `,`, `;`, `[`, `]` or `%` inside a user name, password or group is written percent-encoded (`%3A`, `%2C`, `%3B`, `%5B`, `%5D`, `%25`), as in a URI: \
       `mydb[myuser:my%3Apass:admin]` is the password `my:pass`. A credential with more than three `:`-separated fields is refused rather than truncated. \
       On a replicated database, `restore` is per-node: it does not force a cluster snapshot install the way the `restore database`/`restore backup` server commands do, so it is meant for every node in the cluster to run for itself \
       with the same startup configuration, not as a way to replace a database cluster-wide from one node. A node that finds an existing copy of the database drops ONLY its own local copy before restoring, and logs a WARNING when \
       that copy was replicated, because the rest of the cluster keeps whatever it already has until it is restored the same way.""",
      String.class, ""),

  SERVER_STARTUP_RESTORE_SLOT_WAIT_MS("arcadedb.server.startupRestoreSlotWaitMs", SCOPE.SERVER, """
      Milliseconds the `restore:` command of `arcadedb.server.defaultDatabases` waits for a backup, restore or import of the same database, \
      already running on this server, to finish before it refuses to start. A refusal stops the server boot. 0 or a negative value refuses immediately, without waiting.""",
      Long.class, 60_000L),

  SERVER_DEFAULT_DATABASE_MODE("arcadedb.server.defaultDatabaseMode", SCOPE.SERVER, """
      The default mode to load pre-existing databases. The value must match a com.arcadedb.engine.PaginatedFile.MODE enum value: {READ_ONLY, READ_WRITE}\
      Databases which are newly created will always be opened READ_WRITE.""", String.class, "READ_WRITE",
      Set.of((Object[]) new String[]{"read_only", "read_write"})),

  SERVER_PLUGINS("arcadedb.server.plugins", SCOPE.SERVER,
      "List of server plugins to install. The format to load a plugin is: `<pluginName>:<pluginFullClass>`", String.class, ""),

  // SERVER HTTP
  SERVER_HTTP_INCOMING_HOST("arcadedb.server.httpIncomingHost", SCOPE.SERVER,
      "TCP/IP host name used for incoming HTTP connections. A name resolving to several local addresses (e.g. 'localhost' as 127.0.0.1 and ::1) is listened on every one of them, and a port is used only when it is free on all of them",
      String.class, "0.0.0.0"),

  SERVER_HTTP_INCOMING_PORT("arcadedb.server.httpIncomingPort", SCOPE.SERVER,
      "TCP/IP port number used for incoming HTTP connections. Specify a single port or a range `<from-<to>`. Default is 2480-2489 to accept a range of ports in case they are occupied.",
      String.class, "2480-2489"),

  SERVER_HTTPS_INCOMING_PORT("arcadedb.server.httpsIncomingPort", SCOPE.SERVER,
      "TCP/IP port number used for incoming HTTPS connections. Specify a single port or a range `<from-<to>`. Default is 2490-2499 to accept a range of ports in case they are occupied.",
      String.class, "2490-2499"),

  // Declared "httpsIoThreads" until issue #10599, which named an HTTP-server setting after the HTTPS-only one above it: the old
  // spelling is still read, see FORMER_KEYS
  SERVER_HTTP_IO_THREADS("arcadedb.server.httpIoThreads", SCOPE.SERVER,
      "Number of threads to use in the HTTP servers. The default number for most of the use cases is 2 threads per cpus (or 1 per virtual core)",
      Integer.class, 0, null, value -> Runtime.getRuntime().availableProcessors()),

  SERVER_HTTP_WORKER_THREADS("arcadedb.server.httpWorkerThreads", SCOPE.SERVER,
      """
      Maximum number of worker threads used by the embedded Undertow HTTP server to process blocking requests. \
      Each idle thread reserves a stack (~512KB-1MB) and Thread metadata in heap, so lowering the value reduces \
      memory footprint on small deployments. Default is 500 to preserve the legacy behaviour; the 'low-ram' \
      profile lowers it to 16.""",
      Integer.class, 500),

  SERVER_HTTP_SESSION_EXPIRE_TIMEOUT("arcadedb.server.httpSessionExpireTimeout", SCOPE.SERVER,
      "Timeout in seconds for a HTTP session (managing a transaction) to expire. This timeout is computed from the latest command against the session",
      Long.class, 5), // 5 SECONDS DEFAULT

  SERVER_WS_INSERT_SESSION_EXPIRE_TIMEOUT("arcadedb.server.wsInsertSessionExpireTimeout", SCOPE.SERVER,
      """
      Timeout in seconds for a /ws duplex insert session (issue #7382) to expire, computed from the latest frame \
      received on it. An expired session is rolled back and its client told so with an unsolicited error frame. \
      Deliberately longer than 'httpSessionExpireTimeout': a bulk loader legitimately pauses between chunks while \
      it reads its source, and losing the session there costs it every chunk it has not been able to commit.""",
      Long.class, 60), // 1 MINUTE DEFAULT

  SERVER_HTTP_AUTH_SESSION_EXPIRE_TIMEOUT("arcadedb.server.httpAuthSessionExpireTimeout", SCOPE.SERVER,
      "Timeout in seconds for a HTTP authentication session to expire. This timeout is computed from the latest request using the auth token. Default is 30 minutes",
      Long.class, 1800), // 30 MINUTES DEFAULT

  SERVER_HTTP_AUTH_SESSION_ABSOLUTE_TIMEOUT("arcadedb.server.httpAuthSessionAbsoluteTimeout", SCOPE.SERVER,
      "Absolute timeout in seconds for a HTTP authentication session to expire from its creation time, regardless of activity. Set to 0 to disable (unlimited). Default is 0 (disabled)",
      Long.class, 0), // 0 = DISABLED/UNLIMITED BY DEFAULT

  SERVER_HTTP_AUTH_SESSION_MAX("arcadedb.server.httpAuthSessionMax", SCOPE.SERVER,
      """
      Maximum number of concurrent HTTP authentication sessions the server keeps in memory. Reached, a \
      further POST /api/v1/login is refused with 503 rather than growing the session map without bound: \
      each session is retained for the whole idle timeout \
      ('arcadedb.server.httpAuthSessionExpireTimeout', 30 minutes by default) and carries client-supplied \
      metadata, so an unbounded map is a heap-growth vector for any principal holding one valid \
      credential (issue #6809). Set to 0 or a negative value for unlimited (WARNING: removes the \
      protection). Default is 10000""",
      Integer.class, 10_000),

  SERVER_HTTP_AUTH_SESSION_MAX_PER_USER("arcadedb.server.httpAuthSessionMaxPerUser", SCOPE.SERVER,
      """
      Maximum number of concurrent HTTP authentication sessions a single principal may hold. Beyond it the \
      principal's oldest session is evicted to make room for the new one, so a login loop churns only its \
      own sessions and can neither grow the map nor evict another principal's sessions. \
      Set to 0 or a negative value for unlimited (WARNING: removes the protection). Default is 100""",
      Integer.class, 100),

  SERVER_HTTP_TERMINATE_ON_CLIENT_DISCONNECT("arcadedb.server.httpTerminateOnClientDisconnect", SCOPE.SERVER,
      """
      Terminates the statement of an HTTP request whose client closes the connection while it runs, so a client that gives \
      up (its own deadline, a killed process, curl --max-time) does not leave the server working on an answer nobody will \
      read (issue #9689). Applies to HTTP/1.x connections without TLS, once the request body has been read. A client that \
      half-closes its side of the connection after sending the request and still waits for the response is taken for one \
      that left, as Undertow itself takes it: set to false for such clients. In a transaction session opened with /begin, a \
      terminated command (POST /command, /batch) also rolls the session's transaction back and ends the session, as its \
      failure would; a terminated read (GET or POST /query) or /ts, vector, PromQL or Grafana request leaves the session \
      and its transaction as they were (issue #9798). Default is true""",
      Boolean.class, true),

  SERVER_HTTP_ALLOWED_ORIGINS("arcadedb.server.httpAllowedOrigins", SCOPE.SERVER,
      """
      Comma-separated list of the web origins, besides the server's own, whose pages may send requests to the HTTP and \
      WebSocket API: scheme, host and port as the browser's address bar shows them, without a path, for example \
      'https://app.example.com,http://localhost:3000'. A browser tells the server which page a request comes from \
      (the Origin and Sec-Fetch-Site headers), and a request from a page of another origin is refused with HTTP 403 \
      unless that origin is listed here. Studio needs no entry, and neither do the clients that are not a browser, \
      which send no such header. List the address the browser uses when a reverse proxy in front of the server changes \
      the Host header or its port and requests are refused; a proxy that passes the Host header of the browser unchanged \
      needs no entry and is the recommended setup, because the address in that header is accepted as the server's own. '*' accepts every origin. The server sends no CORS \
      header: a page of a listed origin that reads the answers still needs a proxy that adds them. The MCP endpoint \
      has its own list, 'allowedOrigins' in its configuration. Applied to the next request when changed at runtime. \
      Empty by default""",
      String.class, ""),

  SERVER_HTTP_CONTENT_SECURITY_POLICY("arcadedb.server.httpContentSecurityPolicy", SCOPE.SERVER,
      """
      Content-Security-Policy sent with Studio's HTML pages and the Swagger UI page at /api/v1/docs (issue #9681). The \
      default refuses inline script (no 'unsafe-inline' in script-src), so an HTML-injection bug in Studio cannot run \
      script with the logged-in user's token. Inline styles stay allowed (style-src 'unsafe-inline'): Studio, Bootstrap \
      and the chart library set style attributes throughout. The default also allows three outside origins, Google \
      Fonts (fonts.googleapis.com, fonts.gstatic.com) for Studio's typeface and raw.githubusercontent.com for the list \
      of sample datasets; an air-gapped or stricter installation can drop them: Studio then falls back to a system font \
      and its quick start reports that the sample datasets cannot be loaded. The Swagger UI page adds the hash of its own \
      bootstrap script to the directive that governs it, the first one declared of script-src-elem, script-src and \
      default-src, unless that directive refuses every script ('none'), which is left as configured. Set to an empty \
      string to send no policy""",
      String.class,
      "default-src 'self'; script-src 'self'; style-src 'self' 'unsafe-inline' https://fonts.googleapis.com; "
          + "font-src 'self' data: https://fonts.gstatic.com; img-src 'self' data: blob:; "
          + "connect-src 'self' https://raw.githubusercontent.com; object-src 'none'; base-uri 'self'; "
          + "frame-ancestors 'self'; form-action 'self'"),

  SERVER_HTTP_CONTENT_SECURITY_POLICY_REPORT_ONLY("arcadedb.server.httpContentSecurityPolicyReportOnly", SCOPE.SERVER,
      """
      Sends 'arcadedb.server.httpContentSecurityPolicy' as Content-Security-Policy-Report-Only instead of \
      Content-Security-Policy: the browser reports violations in its console but blocks nothing. Use it to try a \
      custom policy before enforcing it. Default is false""",
      Boolean.class, false),

  SERVER_HTTP_BODY_CONTENT_MAX_SIZE("arcadedb.server.httpBodyContentMaxSize", SCOPE.SERVER,
      """
      Maximum size in bytes for HTTP request body content, measured ON THE WIRE. Set to -1 for unlimited size \
      (WARNING: removes DoS protection). A request that declares a `Content-Encoding` is additionally bounded by \
      'arcadedb.server.httpBodyContentDecompressedMaxSize' once decoded, because this value alone would otherwise \
      be a compression-ratio multiplier rather than a bound (issue #8084). Default is 100MB""",
      Long.class, 100L * 1024 * 1024), // 100MB DEFAULT

  SERVER_HTTP_BODY_CONTENT_DECOMPRESSED_MAX_SIZE("arcadedb.server.httpBodyContentDecompressedMaxSize", SCOPE.SERVER,
      """
      Maximum size in bytes an HTTP request body may expand to once its `Content-Encoding` has been decoded \
      (issue #8084). 'arcadedb.server.httpBodyContentMaxSize' bounds only the bytes that arrive, so on a route \
      that decodes gzip (the InfluxDB line-protocol ingest) or Snappy (the Prometheus remote_write and \
      remote_read endpoints) a client that compresses turns that cap into a ratio multiplier: line protocol is \
      highly repetitive text and ratios in the hundreds are ordinary, so an accepted 100MB body is worth tens of \
      GB of heap. A body that decodes past this value is refused with HTTP 413 before the decoded bytes are \
      materialized. Set to a NEGATIVE value (-1 is the default) to follow 'arcadedb.server.httpBodyContentMaxSize', \
      which is what an administrator raising a single knob expects - including its own -1, meaning unlimited. Set \
      to 0 for unlimited without following that setting, the same way 0 means unlimited there. Any other value \
      overrides it, so a legitimately large compressed payload can be allowed without also widening what may \
      arrive uncompressed""",
      Long.class, -1L),

  SERVER_HTTP_QUERY_DEFAULT_LIMIT("arcadedb.server.httpQueryDefaultLimit", SCOPE.SERVER,
      """
      Default maximum number of rows the HTTP query/command endpoints serialize into a single response when \
      the caller states no limit of its own. A request that carries a `limit` field, and a SQL or openCypher query \
      that carries its own LIMIT clause (the LIMIT of the final RETURN, or of every branch of a UNION), are both \
      honored as written and are never capped by this value. Other languages expose no LIMIT of their own and are \
      capped unless the request carries `limit`. When this default \
      does cut a result short the response reports `"truncated": true` next to `returned` and `limit`, and the \
      server logs a warning: the truncation is never silent (issue #5711). Set to -1 or 0 for unlimited \
      (WARNING: removes the protection against materializing an unbounded result set in memory). A value above \
      'arcadedb.server.httpQueryMaxResultRows' - including unlimited - is lowered to it, so the two settings \
      cannot disagree and a caller that states no limit is never refused, only truncated. Default is 20000""",
      Integer.class, 20_000),

  SERVER_HTTP_QUERY_MAX_RESULT_ROWS("arcadedb.server.httpQueryMaxResultRows", SCOPE.SERVER,
      """
      Hard ceiling on the number of rows the HTTP query/command endpoints materialize into a single response. \
      Where 'arcadedb.server.httpQueryDefaultLimit' caps only the callers that state no limit of their own, this \
      ceiling also bounds the ones that do: a request `limit` at or below it - and a LIMIT the query itself \
      carries - is honored as written, while a larger value, or an explicitly unlimited `limit` of -1/0, cannot \
      push a single response past it. A result that would exceed the ceiling fails the request with HTTP 413 \
      naming this setting, exactly as the gRPC unary ExecuteQuery path answers RESOURCE_EXHAUSTED, rather than \
      silently truncating: a truncated response indistinguishable from a complete one is the defect issue #5711 \
      fixed. A caller that states no limit at all is never refused: 'arcadedb.server.httpQueryDefaultLimit' is \
      itself lowered to this ceiling, so such a caller gets the ordinary reported truncation instead. A command a follower \
      forwards to the leader for a caller that is no HTTP client, and that has no LIMIT of its own, is cut at this ceiling too: \
      the write is applied in full, the follower logs a warning, and its caller gets no flag. Note that \
      this bounds the SIZE of a response, not the peak cost of refusing one - the rows are serialized up to the \
      ceiling before the result is found to exceed it - nor the work a command does before returning: a write \
      that returns its rows applies to every matching record, and is then rolled back with the refusal. Set to \
      -1 or 0 for unlimited (WARNING: removes the protection against materializing an unbounded result set in \
      memory). Default is 1000000""",
      Integer.class, 1_000_000),

  SERVER_HTTP_STREAMING_READ_TIMEOUT("arcadedb.server.httpStreamingReadTimeout", SCOPE.SERVER,
      """
      Budget in milliseconds granted to endpoints that consume the request body while working (today only \
      the bulk-load /api/v1/batch endpoint). Undertow kills a connection when no read() is issued for \
      'arcadedb.network.socketTimeout' milliseconds, which on a streaming upload also counts the time the \
      server spends committing instead of reading: a long index compaction or the replication of a large \
      entry then aborts the upload mid-stream (issue #5470). This setting only relaxes that asynchronous \
      watchdog; a client that really stops sending is still cut off after 'arcadedb.network.socketTimeout' \
      because each blocking read keeps its own timeout. Set to 0 to disable the relaxation. Default is 10 minutes""",
      Integer.class, 600_000), // 10 MINUTES DEFAULT

  SERVER_HTTP_STREAMING_WRITE_TIMEOUT("arcadedb.server.httpStreamingWriteTimeout", SCOPE.SERVER,
      """
      Budget in milliseconds a single blocking write of an HTTP response may make no progress for. It covers \
      the STREAMED responses: the newline-delimited answer of the bulk-load /api/v1/batch endpoint, the newline-delimited query \
      encoding of /query and /command (Accept: application/x-ndjson), the Server-Sent Events of the AI chat and \
      of the long-running server commands, a follower's relay of any of them, and the download of a backup \
      archive. Their size grows with the size of a load, a result set, a conversation or a database, so a \
      client that stops reading fills the socket buffers and the server blocks inside a response write - on \
      /batch, while not reading the upload either (issue #7381); everywhere else, holding a worker thread for \
      as long as the client keeps the connection open (issue #7806). This bounds that block instead of leaving \
      it indefinite - the response is ended, the failure is logged with a diagnosis and the worker thread is \
      released. It is the write-side counterpart of 'arcadedb.server.httpStreamingReadTimeout' and is shorter \
      than it on purpose: that budget covers a pause nobody is at fault for (the server committing), while a \
      write that has made no progress at all for this long means the peer stopped consuming. The timer is armed \
      around each hand-off of at most 64 KB to the socket and disarmed as soon as it returns, so a long \
      server-side pause BETWEEN two writes never trips it, and a large response sent to a slow but reading \
      client restarts it with every chunk. It applies on HTTP/2 too, where only the stream of the response is \
      ended and progress also depends on the client granting window, so a client that reads very slowly can be cut. \
      The same budget covers the write of a BUFFERED response to a request that sent a body (the answer of \
      /query and /command, an error, a replayed answer, a Prometheus remote read): a client that reads nothing of \
      it for this long has its connection (on HTTP/2, the stream) closed. \
      Set to 0, or to any negative value, to leave these writes unbounded (WARNING: restores the indefinite \
      block). Default is 1 minute""",
      Integer.class, 60_000), // 1 MINUTE DEFAULT

  SERVER_HTTP_STREAMING_KEEPALIVE_INTERVAL("arcadedb.server.httpStreamingKeepAliveInterval", SCOPE.SERVER,
      """
      Interval in milliseconds after which a streamed answer (Accept: application/x-ndjson on /query, /command and \
      /batch) that has had nothing to send writes a bare newline, which every consumer of the encoding skips. \
      Without it a query whose next row takes a while to produce - a selective predicate over a large bucket, an \
      expensive projection, a cold cache - is silent on the wire, and a client that bounds the silence (the Java \
      remote client does, with 'arcadedb.network.socketTimeout' and a 30 second floor) cannot tell it from a \
      server that went away and fails a healthy query (issue #8565). Keep it well below the smallest silence \
      budget of the clients and of any proxy in front of the server. Set to 0, or to any negative value, to send \
      no keep-alive. Default is 5 seconds""",
      Integer.class, 5_000), // 5 SECONDS DEFAULT

  // SERVER gRPC
  SERVER_GRPC_QUERY_MAX_RESULT_ROWS("arcadedb.server.grpcQueryMaxResultRows", SCOPE.SERVER,
      """
      Hard ceiling on the number of rows the gRPC unary ExecuteQuery materializes. A request limit at or below \
      this cap is honored; a result that would exceed it fails the call with RESOURCE_EXHAUSTED (consistent with \
      the StreamQuery MATERIALIZE_ALL path) rather than silently truncating, and a client cannot bypass it with a \
      larger limit. It bounds the unary ExecuteCommand the same way: it is the default when the request \
      carries no max_rows, and a larger max_rows cannot bypass it. \
      Bounds heap usage and protects against limitless-query DoS. The default is lower than \
      grpcStreamMaxMaterializedRows because the unary response is built and returned as a single gRPC message \
      (also bounded by the max inbound/outbound message size), whereas StreamQuery emits incrementally. \
      Set to -1 or 0 for unlimited (WARNING: removes DoS protection). Default is 100000.""",
      Integer.class, 100_000),

  SERVER_GRPC_STREAM_MAX_MATERIALIZED_ROWS("arcadedb.server.grpcStreamMaxMaterializedRows", SCOPE.SERVER,
      """
      Maximum number of rows the gRPC StreamQuery MATERIALIZE_ALL retrieval mode buffers in memory before \
      emitting. Exceeding the cap fails the call with RESOURCE_EXHAUSTED so clients fall back to CURSOR/PAGED \
      streaming instead of running the server out of memory. Set to -1 or 0 for unlimited (WARNING: removes DoS \
      protection). Default is 1000000.""",
      Integer.class, 1_000_000),

  SERVER_GRPC_TIMESERIES_MAX_RESULT_ROWS("arcadedb.server.grpcTimeSeriesMaxResultRows", SCOPE.SERVER,
      """
      Hard ceiling on the number of rows - or aggregation buckets - one gRPC TimeSeriesQuery answers with. A \
      request limit at or below this cap is honored; a request limit above it is refused BEFORE the first \
      message with RESOURCE_EXHAUSTED, so a client is never handed a partial series it cannot tell apart from \
      a complete one. Separate from grpcQueryMaxResultRows because TimeSeriesQuery is a server-streaming RPC \
      whose raw path is lazy - it is bounded by the client's consumption rather than by this process' heap - \
      so the single-message rationale that keeps the unary ceiling low does not apply to it. The default \
      matches the HTTP twin POST /api/v1/ts/{database}/query ('arcadedb.server.httpQueryMaxResultRows'), so \
      the same range is served over both protocols. Set to -1 or 0 for unlimited (WARNING: the aggregated \
      path materializes every bucket before emitting any, so removing the cap removes its DoS protection; the \
      raw path stays lazy either way). Default is 1000000.""",
      Integer.class, 1_000_000),

  SERVER_GRPC_STREAM_WRITE_TIMEOUT_MS("arcadedb.server.grpcStreamWriteTimeoutMs", SCOPE.SERVER,
      """
      Maximum time in milliseconds a gRPC StreamQuery worker waits for the client transport to become ready to \
      accept the next batch before aborting the stream. Prevents a slow or abandoned client from pinning the \
      worker thread (and the open ResultSet/transaction) indefinitely. Set to -1 to wait forever (WARNING: \
      removes DoS protection). Default is 60000 (60s).""",
      Long.class, 60_000L),

  // SERVER WS
  SERVER_WS_EVENT_BUS_QUEUE_SIZE("arcadedb.server.eventBusQueueSize", SCOPE.SERVER,
      "Size of the queue used as a buffer for unserviced database change events.", Integer.class, 1000),

  SERVER_WS_MAX_CONTROL_FRAME_SIZE("arcadedb.server.wsMaxControlFrameSize", SCOPE.SERVER, """
      Maximum size in bytes of a single text frame accepted on /ws before an insert session has been started on \
      that connection (issue #7403), and of every binary frame whatever the connection's session state (issue \
      #8065). Undertow's AbstractReceiveListener defaults to -1, unbounded, so a frame used to be accumulated \
      whole on the heap with no way for the server to say 'not that big'. A \
      subscribe/unsubscribe/start/commit/rollback frame is a few hundred bytes, so this bound is deliberately \
      tight; the accumulation is aborted with a 1009 TOO_BIG close as soon as it crosses the cap, not after the \
      frame has been buffered. Binary frames carry no /ws protocol meaning at all - one inside the budget is \
      answered with an error frame and discarded - so they are never granted the larger 'wsMaxInsertFrameSize' \
      budget, not even on a connection that has an insert session open. 0 or a negative value restores the \
      unbounded behaviour, for text and binary alike.""", Long.class, 64 * 1024L),

  SERVER_WS_MAX_INSERT_FRAME_SIZE("arcadedb.server.wsMaxInsertFrameSize", SCOPE.SERVER, """
      Maximum size in bytes of a single text frame accepted on a /ws connection that has started a duplex insert \
      session (issue #7403). A 'chunk' frame legitimately carries a whole batch of records, so it needs a larger \
      budget than 'wsMaxControlFrameSize'; an operator running a bulk loader raises this one deliberately. The \
      larger budget is granted while the connection HAS an insert session open, and while a 'start' frame of its \
      own is still being applied; from the next frame after neither holds it is charged the control budget \
      again, however the session ended - a 'commit' or 'rollback' frame, the idle sweep, the connection closing, \
      or a 'start' the server refused (issue #7909). So a connection that never opens an insert session is never \
      charged more than 'wsMaxControlFrameSize'. Raising it scales the worst case by more than itself: a \
      connection may have up \
      to 64 frames waiting to be applied (WebSocketInsertProtocol.MAX_PENDING_FRAMES, which is not itself \
      configurable), so the per-connection buffering to budget for is this value times that queue depth. 0 or a \
      negative value restores the unbounded behaviour.""",
      Long.class, 16 * 1024 * 1024L),

  SERVER_WS_MAX_INSERT_CHUNK_ROWS("arcadedb.server.wsMaxInsertChunkRows", SCOPE.SERVER, """
      Maximum number of records a single /ws 'chunk' frame may carry (issue #7403). This is the number a client \
      actually reasons about, and it bounds the records array AFTER parsing, where 'wsMaxInsertFrameSize' bounds \
      the bytes before it. A chunk over the cap is refused with an error frame naming the limit and leaves the \
      session open, so a client that splits its batch can carry on. 0 or a negative value disables the cap.""",
      Integer.class, 100_000),

  SERVER_WS_EVENT_BUS_MAX_PENDING_BYTES("arcadedb.server.eventBusMaxPendingBytes", SCOPE.SERVER, """
      Maximum number of bytes of change-stream frames that may be outstanding towards a single WebSocket subscriber
      before it is evicted. Frames are sent asynchronously, so a subscriber that never reads accumulates them in the
      server's send buffer: the producer-side queue is bounded but a slow consumer is charged to the server's heap,
      not to its own. Past this cap the subscription is dropped and the channel closed, which is what the client
      would experience anyway. 0 disables the cap (the pre-26.9.1 behaviour).""", Long.class, 16 * 1024 * 1024L),

  SERVER_WS_MAX_PENDING_CONTROL_BYTES("arcadedb.server.wsMaxPendingControlBytes", SCOPE.SERVER, """
      Maximum number of bytes of REQUEST-ANSWER frames - a /ws subscription acknowledgement or error, or an
      insert-session 'started'/'batchAck'/'committed'/error - that may be outstanding towards a single connection
      before it is closed (issue #8085). 'eventBusMaxPendingBytes' bounds only the change-stream PUSH frames a
      client opted into by subscribing; every other /ws sender answers something the peer itself sent, and none of
      them was bounded, so a connection that sends requests as fast as its socket allows and never reads the
      answers pinned one small queued frame per request on the server's heap forever. Past this cap the frame is
      dropped and the connection closed, which is what the peer would eventually experience anyway. 0 disables the
      cap.""", Long.class, 16 * 1024 * 1024L),

  // SERVER SECURITY
  SERVER_SECURITY_ALGORITHM("arcadedb.server.securityAlgorithm", SCOPE.SERVER,
      "Default encryption algorithm used for passwords hashing", String.class, "PBKDF2WithHmacSHA256"),

  SERVER_SECURITY_RELOAD_EVERY("arcadedb.server.reloadEvery", SCOPE.SERVER,
      "Time in milliseconds of checking if the server security files have been modified to be reloaded", Integer.class, 5_000),

  SERVER_SECURITY_SALT_CACHE_SIZE("arcadedb.server.securitySaltCacheSize", SCOPE.SERVER,
      "Cache size of hashed salt passwords. The cache works as LRU. Use 0 to disable the cache", Integer.class, 64),

  SERVER_SECURITY_SALT_ITERATIONS("arcadedb.server.saltIterations", SCOPE.SERVER,
      "Number of iterations to generate the salt or user password. Changing this setting does not affect stored passwords",
      Integer.class, 65536),

  SERVER_API_TOKEN_REQUIRE_SECURE_TRANSPORT("arcadedb.server.apiTokenRequireSecureTransport", SCOPE.SERVER,
      """
      When enabled, `POST /api/v1/server/api-tokens` refuses to mint a token unless the request arrived over HTTPS or \
      from a loopback peer - the same precondition the gRPC `CreateApiToken` RPC has applied since 26.10.1. The token \
      is the one response field on the HTTP API that the server can never reproduce and that authenticates its holder, \
      so over a cleartext listener to a remote client it is readable by anything on the path. \
      Default is true since 27.1.1 (issue #7823): an unprotected mint is refused with HTTP 412, which Studio's token \
      UI renders as an actionable message. This breaks any remote client, Studio included, that mints over plain HTTP \
      from a host that is not the server's own; such a deployment moves to HTTPS, or sets this explicitly to false to \
      restore the earlier behaviour, in which the mint is allowed and logged at WARNING. \
      `GET /api/v1/server/security/export` and `POST /api/v1/server/security/import`, whose document carries the password \
      hashes, always require such a connection, whatever this setting is. \
      A TLS-terminating reverse proxy in front of a cleartext listener presents as a remote cleartext peer unless the \
      operator lists it in `arcadedb.server.apiTokenTrustedProxies`: this setting reads the live connection, and the \
      X-Forwarded-Proto and RFC 7239 Forwarded headers only from a peer on that list, never from an arbitrary client \
      (issues #7372, #7804, #7822)""",
      Boolean.class, true),

  SERVER_API_TOKEN_TRUSTED_PROXIES("arcadedb.server.apiTokenTrustedProxies", SCOPE.SERVER,
      """
      Comma-separated list of literal IP addresses or CIDR ranges (IPv4 and IPv6) of the reverse proxies allowed to \
      vouch for the transport of an API token mint through the X-Forwarded-Proto header or the standard RFC 7239 \
      Forwarded header (its proto= parameter): `POST /api/v1/server/api-tokens` over HTTP, and the gRPC \
      `CreateApiToken` RPC, where the proxy reports them as the `x-forwarded-proto` and `forwarded` metadata keys \
      (Envoy adds `x-forwarded-proto` on its own; nginx with `grpc_set_header X-Forwarded-Proto $scheme`). List only \
      an L7 proxy that sets or overwrites the header it reports in: an L4 balancer (nginx `stream`, HAProxy \
      `mode tcp`) passes the client's own headers through untouched, so listing one lets any client vouch for itself. \
      Empty by default, which trusts no proxy and leaves both headers unread. \
      When the request's direct peer matches an entry AND every scheme reported in either header is https - one per \
      hop, so a Forwarded element without proto= counts as a hop that reported nothing - the mint is treated \
      as protected even though the proxy-to-server leg is cleartext - that leg is on the network the operator owns, \
      and by listing the proxy they state where their trust boundary is. A peer that is not on the list can send the \
      same headers and gain nothing: they are otherwise ignored, because the caller asking for a token is exactly \
      the caller who would forge it. \
      That rule fails closed: a Forwarded header carrying an element without proto= refuses the mint even when \
      X-Forwarded-Proto reports https, so a proxy that appends Forwarded must include proto=, and one that does not \
      use Forwarded should strip any it receives. \
      Entries must be literal addresses - a hostname is rejected rather than resolved, since a DNS answer is not a \
      trust decision. An unparseable list is treated as empty, so a typo denies rather than opening the gate \
      (issues #7804, #7821, #7822)""",
      String.class, ""),

  SERVER_SECURITY_IMPORT_BLOCK_LOCAL_NETWORKS("arcadedb.server.security.importBlockLocalNetworks", SCOPE.SERVER,
      "When enabled (default), the SQL `IMPORT DATABASE` command refuses HTTP(S) URLs that resolve to loopback, link-local, "
          + "private (site-local), wildcard or multicast addresses. This mitigates Server-Side Request Forgery (SSRF) against "
          + "cloud metadata endpoints (e.g. 169.254.169.254) and internal services. When enabled, a URL that the "
          + "JVM is configured to reach through a proxy is refused. Disable only in trusted environments that legitimately import "
          + "from internal hosts", Boolean.class, true),

  SERVER_SECURITY_IMPORT_ALLOWED_LOCAL_PATHS("arcadedb.server.security.importAllowedLocalPaths", SCOPE.SERVER,
      "Comma-separated list of directories the SQL `IMPORT DATABASE` command and the openCypher `LOAD CSV` clause are allowed to "
          + "read local files from (`file://` and plain paths). When set, a path outside the listed directories is refused to "
          + "every user. When empty (default), local paths are available to the server administrator (root) and refused to every "
          + "other user; an embedded application with no user keeps them. To give the users of a server local files again, list "
          + "the directories they may read. `classpath://` resources of `IMPORT DATABASE` are always allowed",
      String.class, ""),

  // HA
  HA_ENABLED("arcadedb.ha.enabled", SCOPE.SERVER, "True if HA is enabled for the current server", Boolean.class, false),

  HA_ERROR_RETRIES("arcadedb.ha.errorRetries", SCOPE.SERVER,
      "Number of automatic retries in case of IO errors with a specific server. If replica servers are configured, the operation will be retried a specific amount of times on the next server in the list. 0 (default) is to retry against all the configured servers",
      Integer.class, 0),

  HA_CLUSTER_NAME("arcadedb.ha.clusterName", SCOPE.SERVER,
      "Cluster name. By default is 'arcadedb'. Useful in case of multiple clusters in the same network", String.class,
      Constants.PRODUCT.toLowerCase(Locale.ENGLISH)),

  HA_SERVER_LIST("arcadedb.ha.serverList", SCOPE.SERVER,
      """
      Servers in the cluster, comma-separated. Each entry can use either the positional form \
      <hostname/ip-address:raftPort:httpPort[:priority[:httpsPort]]> or the more readable object form \
      <hostname/ip-address:{raft:2434,http:2480,https:2490,priority:10}> (fields unordered, all optional except raft defaults to the configured Raft port). Both forms may be mixed and prefixed with an optional 'name@'. \
      The httpPort is required for replica-to-leader HTTP command forwarding. \
      The optional priority (integer, default 0) sets the preferred leader: the node with the highest priority is preferred during elections. \
      The optional httpsPort is used for encrypted peer-to-peer transfers (e.g. snapshot download) when 'arcadedb.ssl.enabled' is true; when omitted on a homogeneous cluster it is derived from this node's local HTTPS listening port. \
      Examples: localhost:2434:2480:10:2490,192.168.0.1:2434:2480:0:2490 or localhost:{raft:2434,http:2480,https:2490,priority:10},192.168.0.1:{raft:2434,http:2480,https:2490}""",
      String.class, ""),

  HA_SERVER_ROLE("arcadedb.ha.serverRole", SCOPE.SERVER,
      """
      Enforces a role in a cluster. 'any' (default) means this node can be elected leader. \
      'replica' sets the Raft peer priority to 0 so the node is never elected leader \
      (useful for read-scale or witness deployments).""",
      String.class, "any", Set.of("any", "replica")),

  HA_QUORUM("arcadedb.ha.quorum", SCOPE.SERVER,
      """
      Write quorum: 'majority' (standard Raft, default) or 'all' (every configured peer must acknowledge). \
      Legacy values 'none', 'one', 'two', 'three' are no longer supported.""",
      String.class, "majority", Set.of("majority", "all")),

  HA_QUORUM_TIMEOUT("arcadedb.ha.quorumTimeout", SCOPE.SERVER, "Timeout waiting for the quorum", Long.class, 10000),

  HA_SCHEMA_INCREMENTAL_APPLY("arcadedb.ha.schemaIncrementalApply", SCOPE.SERVER,
      """
      When true (default) a follower applying a committed DDL entry instantiates only the components for the \
      files that entry created, instead of rebuilding every component in the database from scratch. The full \
      rebuild is O(total files) per entry, which makes building a large schema quadratic in the number of types \
      and serializes all of it on the single Raft apply thread (issue #6988: a 1209-type schema took ~2h53m to \
      replicate). Entries the incremental path cannot express - anything that retires a file, ships a compacted \
      index, a bloom filter or a new dictionary - still fall back to the full rebuild automatically. Set to false \
      to force the full rebuild for every entry, which is only useful to isolate a suspected incremental-apply \
      regression.""",
      Boolean.class, true),

  HA_ELECTION_TIMEOUT_MIN("arcadedb.ha.electionTimeoutMin", SCOPE.SERVER,
      """
      Minimum election timeout in milliseconds: a follower starts a new election if it has not heard from \
      the leader for this many ms. Default of 5000ms is a balance between fast failover and resilience to \
      heartbeat blips under heavy ingest. Bump higher for WAN clusters or sustained bulk-load workloads where \
      leader appender threads compete with replication.""",
      Integer.class, 5000),

  HA_ELECTION_TIMEOUT_MAX("arcadedb.ha.electionTimeoutMax", SCOPE.SERVER,
      """
      Maximum election timeout in milliseconds. Default of 10000ms is a balance between fast failover and \
      resilience to heartbeat blips under heavy ingest. Bump higher for WAN clusters or sustained bulk-load \
      workloads where leader appender threads compete with replication. A value at or below \
      arcadedb.ha.electionTimeoutMin is widened to twice the minimum, because with no spread followers split the vote \
      again and again.""",
      Integer.class, 10_000),

  HA_LEADER_HAND_OFF_ON_SHUTDOWN("arcadedb.ha.leaderHandOffOnShutdown", SCOPE.SERVER,
      """
      When true (the default), a leader that is shut down gracefully (SIGTERM, a Kubernetes pod eviction or rolling \
      restart, server.stop(), or the 'disconnect cluster' server command run on the leader) first hands its \
      leadership to a caught-up, reachable follower with a targeted Raft transfer, so the cluster keeps a leader instead of waiting one election timeout \
      (arcadedb.ha.electionTimeoutMin/Max) for the followers to notice it is gone. Only leadership moves: the node \
      stays a member of the Raft configuration. If no follower is eligible, or the transfer does not complete within \
      arcadedb.ha.leaderHandOffOnShutdownTimeoutMs, the shutdown carries on as it would without the hand-off. Set to \
      false to close Raft at once on shutdown.""",
      Boolean.class, true),

  HA_LEADER_HAND_OFF_ON_SHUTDOWN_TIMEOUT_MS("arcadedb.ha.leaderHandOffOnShutdownTimeoutMs", SCOPE.SERVER,
      """
      Budget in milliseconds of the leadership hand-off a leader attempts on a graceful shutdown \
      (arcadedb.ha.leaderHandOffOnShutdown). The candidates are tried in turn within it, each with at most a quarter \
      of it (never less than 1 s). A transfer to a healthy follower completes in well under a second; the budget only \
      bounds the case where no follower can take the leadership. When a transfer leaves the cluster without a leader \
      (the target loses its election), the hand-off waits a few seconds more for a leader to settle, so in the worst \
      case it can end up to about 6 s after the budget. It is spent inside the shutdown, so the budget plus that \
      margin has to fit, together with the rest of the shutdown, in the time the process is given to stop: on \
      Kubernetes the pod's terminationGracePeriodSeconds, 30 s by default, after which the pod is killed. 0 or less \
      disables the hand-off.""",
      Long.class, 10_000L),

  HA_LOG_SEGMENT_SIZE("arcadedb.ha.logSegmentSize", SCOPE.SERVER,
      "Maximum Raft log segment size (e.g. '64MB', '128MB')", String.class, "64MB"),

  HA_LOG_CACHE_SIZE("arcadedb.ha.logCacheSize", SCOPE.SERVER,
      """
      Heap budget for the Raft log entries each server keeps decoded in memory (e.g. '128MB'). Empty (the default) \
      means an eighth of the maximum JVM heap, capped at 200MB. The budget also decides how many closed log \
      segments are cached: the open segment plus as many closed ones as fit (at least one), each of up to \
      arcadedb.ha.logSegmentSize bytes. That count is what a restarted server loads into the heap before it starts \
      catching up, so on a small heap keep arcadedb.ha.logSegmentSize at no more than half of this value. \
      Entries outside the cache are read back from disk when needed (issue #9549), so a leader serving a follower \
      that lags by more than the cached segments reads them from disk: raise this value, not only the heap, to keep \
      more of the log tail decoded in memory.""",
      String.class, ""),

  HA_APPLY_BACKLOG_MAX("arcadedb.ha.applyBacklogMax", SCOPE.SERVER,
      """
      Byte budget for the Raft entries a follower may hold received but not yet applied (e.g. '256MB'). Ratis keeps \
      every such entry on the follower's heap, whatever arcadedb.ha.logCacheSize says, since it only evicts \
      entries below the applied index. While the leader estimates that a follower is over the budget (applied index \
      reported by the follower, average entry size measured by the leader) it sends that follower heartbeats only, \
      and resumes when the follower has caught up. Every node resolves the budget from its own heap and setting and \
      reports it to the leader, and the bound that applies to a follower is the smaller of the leader's budget and \
      that follower's own, so a follower with a smaller heap than its leader is held to its own budget (issue \
      #11508); a follower that reports none (an older version, or one where the setting is 0) is held to the \
      leader's. It is a soft limit: the applied index reaches the leader with the \
      5 s capability poll, so a follower can overshoot the budget during a burst between two polls, and the size of \
      an entry is a running average, which understates a mix of a few huge entries among many small ones. Empty \
      (the default) means a quarter of the maximum JVM heap, but never less than 32MB (on a very small heap that \
      floor can exceed a quarter of it). 0 disables the back-pressure this node applies as a leader, whatever its \
      followers report (issue #11458).""",
      String.class, ""),

  HA_APPEND_BUFFER_SIZE("arcadedb.ha.appendBufferSize", SCOPE.SERVER,
      """
      AppendEntries batch byte limit for replication (e.g. '32MB'). Ratis applies this limit per ENTRY as \
      well as per batch, so it is also the HARD MAXIMUM SIZE OF A SINGLE REPLICATED TRANSACTION (less the 1KB \
      Ratis wraps around every entry) - usually \
      lower than arcadedb.ha.grpcMessageSizeMax and therefore the limit that actually binds. An entry above \
      it is rejected with a state-machine error that makes the leader step down; the write then fails with \
      ReplicatedEntryTooLargeException naming this setting. The size compared against it is the COMPRESSED \
      WAL of the transaction, so text/JSON payloads shrink far below their raw size while incompressible \
      ones (binary blobs, base64, encrypted fields, float vectors) map roughly 1:1. Compression does NOT \
      make the transaction unbounded, though (issue #5933): every node has to materialize the WAL in full to \
      apply it, so a second, fixed ceiling of 64MB applies to the UNCOMPRESSED WAL of one entry regardless of \
      this setting, and a transaction above it is rejected with the same exception. Raise it when single \
      transactions or records are bigger than the default, and raise arcadedb.ha.writeBufferSize with it \
      (it must stay >= this value + 8 bytes). Cost of raising it: a directly-allocated write buffer of \
      writeBufferSize per server, plus up to this many bytes of heap per follower appender during catch-up. \
      Cost of LOWERING it (issue #6136): an index rebuild ships its WAL to the followers in instalments of half \
      this size, and each instalment is a quorum round trip taken while the database write lock is held, so a \
      smaller value means more round trips and a longer window in which every writer on that database waits - \
      up to arcadedb.ha.quorumTimeout per instalment if a quorum member is slow or briefly partitioned.""",
      String.class, "32MB"),

  HA_APPEND_ELEMENT_LIMIT("arcadedb.ha.appendElementLimit", SCOPE.SERVER,
      """
      Maximum number of Raft log entries per AppendEntries batch. Bounds the per-batch in-memory \
      footprint on the follower during catch-up resync, where many batches may queue before the \
      state machine can apply them. Lowering this value reduces peak heap pressure on followers \
      catching up from a far-behind state. The byte limit (arcadedb.ha.appendBufferSize) remains \
      the dominant per-batch heap bound; this element count is the secondary cap that governs when \
      entries are small enough that many fit under the byte limit. Must be a positive integer (>= 1).""",
      Integer.class, 64),

  HA_WRITE_BUFFER_SIZE("arcadedb.ha.writeBufferSize", SCOPE.SERVER,
      """
      Raft log write buffer size (e.g. '40MB'). Must be at least appendBufferSize + 8 bytes, otherwise the \
      server fails to start with ConfigurationException. Ratis allocates this as a DIRECT ByteBuffer, once \
      per server, so it is off-heap memory reserved at startup - keep it just above appendBufferSize rather \
      than generously oversized.""",
      String.class, "40MB"),

  HA_LOG_PURGE_GAP("arcadedb.ha.logPurgeGap", SCOPE.SERVER,
      """
      Number of Raft log entries retained after a snapshot as a buffer for slightly lagging followers. \
      Lower values free disk faster but raise the chance a slow follower needs a full snapshot resync.""",
      Integer.class, 1024),

  HA_LOG_PURGE_UPTO_SNAPSHOT("arcadedb.ha.logPurgeUptoSnapshot", SCOPE.SERVER,
      """
      When true (default), deletes old Raft log segments after each snapshot to bound disk growth. \
      Set to false to retain full log history for debugging/auditing.""",
      Boolean.class, true),

  HA_REPLICATION_CHUNK_MAXSIZE("arcadedb.ha.replicationChunkMaxSize", SCOPE.SERVER,
      "Maximum channel chunk size for replicating messages between servers. Default is 16777216", Integer.class, 16384 * 1024),

  // KUBERNETES
  HA_K8S("arcadedb.ha.k8s", SCOPE.SERVER, "The server is running inside Kubernetes", Boolean.class, false),

  HA_K8S_DNS_SUFFIX("arcadedb.ha.k8sSuffix", SCOPE.SERVER,
      "When running inside Kubernetes use this suffix to reach the other servers. Example: arcadedb.default.svc.cluster.local",
      String.class, ""),

  HA_READ_CONSISTENCY("arcadedb.ha.readConsistency", SCOPE.SERVER,
      "Default read consistency for follower reads: eventual, read_your_writes, linearizable",
      String.class, "read_your_writes",
      Set.of((Object[]) new String[] { "eventual", "read_your_writes", "linearizable" })),

  // RAFT HA
  HA_REPLICATION_LAG_WARNING("arcadedb.ha.replicationLagWarning", SCOPE.SERVER,
      "Raft log index gap threshold for replication lag warnings. When a replica falls behind by more than this many entries, a warning is logged",
      Long.class, 1000L),

  HA_RAFT_PORT("arcadedb.ha.raftPort", SCOPE.SERVER,
      "TCP/IP port for Raft gRPC communication. Used as the default port when HA_SERVER_LIST entries do not specify an explicit port",
      Integer.class, 2434),

  HA_RAFT_PERSIST_STORAGE("arcadedb.ha.raftPersistStorage", SCOPE.SERVER,
      """
      If true, the Raft storage directory is preserved across server restarts, enabling node rejoin \
      by replaying the persisted log instead of forcing a full snapshot resync. Defaults to true \
      (durable): wiping the Raft log on every restart turns a follower that was merely lagging into a \
      permanently diverged node (WAL version gaps) on a full-cluster cold restart. Set to false only \
      for throwaway/test clusters that intentionally want ephemeral storage.""",
      Boolean.class, true),

  HA_RAFT_LOG_METADATA("arcadedb.ha.raftLogMetadata", SCOPE.SERVER,
      """
      If true (the default), the leader follows each advance of the commit position with one more Raft log entry \
      that records it, replicated and forced to disk on every node like any other. A node restarted without a \
      majority can then replay its own log up to the last recorded commit. If false, that entry is not written: \
      commits are faster and the log is smaller, and acknowledged commits are just as safe on a majority, but a \
      restarted node replays nothing past its last snapshot marker until a leader is elected. If a power loss or an \
      OS crash also costs the cluster its majority for good, rebuilding from one surviving node can then lose the \
      commits made after that marker (see HA_SNAPSHOT_INTERVAL). Only the leader writes these entries, so set the \
      same value on every node. Read when the server starts; it can be changed with a rolling restart.""",
      Boolean.class, true),

  HA_RAFT_STORAGE_DIRECTORY("arcadedb.ha.raftStorageDirectory", SCOPE.SERVER,
      """
      Parent directory where Raft storage sub-folders (raft-storage-<nodeName>) are created. \
      When empty (the default), Raft storage is placed under the database directory \
      (<databaseDirectory>/.raft-storage), so persisting the database directory - which every durable \
      deployment already does - persists the Raft log too. This avoids losing all Raft state on pod \
      recreation in Kubernetes, where only the database directory is on a PersistentVolume while the \
      server root path is ephemeral. A legacy raft-storage-<nodeName> directory already present under the \
      server root path (pre-fix layout) is still reused for backward compatibility. \
      Set to an absolute path (e.g. /var/lib/arcadedb/raft) to decouple Raft persistence from the \
      database directory, which is required for Kubernetes readOnlyRootFilesystem deployments with a \
      dedicated Raft volume.""",
      String.class, ""),

  HA_SNAPSHOT_THRESHOLD("arcadedb.ha.snapshotThreshold", SCOPE.SERVER,
      """
      Number of Raft log entries after which every node automatically takes a snapshot. \
      Lower values cause more frequent snapshots and earlier log compaction. The snapshot is normally taken \
      at three quarters of this count by the log compaction thread, which forces the data files ahead of it \
      so the apply thread does not stall on them; the count itself is the backstop.""",
      Long.class, 100_000L),

  HA_SNAPSHOT_INTERVAL("arcadedb.ha.snapshotInterval", SCOPE.SERVER,
      """
      Interval in milliseconds between periodic Raft snapshot checkpoints on every node. \
      HA_SNAPSHOT_THRESHOLD alone counts entries, so a low-write cluster can run for weeks without ever \
      reaching it: the snapshot index stays frozen, no log segment is ever purged, and the Raft log grows \
      until the volume is full. This time-based trigger bounds the retained log by wall-clock age instead. \
      An ArcadeDB snapshot is a zero-byte marker (the database files on disk are the durable state), so a \
      tick is cheap; it is additionally a no-op when fewer than HA_SNAPSHOT_MIN_ENTRIES entries were \
      applied since the last snapshot. Set to 0 to disable and rely on HA_SNAPSHOT_THRESHOLD only. \
      Note this interval also bounds the reaction time to disk pressure, not just steady-state log \
      retention: the free-space escalation described in HA_RAFT_STORAGE_MIN_FREE_SPACE_PERC fires on the \
      next tick, so a volume that fills faster than one interval needs a shorter interval.""",
      Long.class, 300_000L),

  HA_SNAPSHOT_MIN_ENTRIES("arcadedb.ha.snapshotMinEntries", SCOPE.SERVER,
      """
      Minimum number of Raft log entries applied since the last snapshot before a periodic \
      HA_SNAPSHOT_INTERVAL tick actually takes one. Keeps an idle cluster from rewriting a snapshot marker \
      that would not advance the purge point. Values below 1 are clamped to 1.""",
      Long.class, 64L),

  HA_RAFT_STORAGE_MIN_FREE_SPACE_PERC("arcadedb.ha.raftStorageMinFreeSpacePerc", SCOPE.SERVER,
      """
      Percentage of free space on the volume hosting HA_RAFT_STORAGE_DIRECTORY below which the periodic \
      snapshot tick escalates: it forces a snapshot and log purge regardless of HA_SNAPSHOT_MIN_ENTRIES and \
      logs a throttled WARNING. Guards against the Raft log filling the volume, after which Ratis marks the \
      log permanently failed and the node rejects every append until restarted. Set to 0 to disable the check.""",
      Integer.class, 20),

  HA_LOG_VERBOSE("arcadedb.ha.logVerbose", SCOPE.SERVER,
      "HA verbose logging level: 0=off, 1=basic (elections, leader changes), 2=detailed (replication, forwarding), 3=trace (every state machine apply)",
      Integer.class, 0),

  HA_GROUP_COMMIT_BATCH_SIZE("arcadedb.ha.groupCommitBatchSize", SCOPE.SERVER,
      """
      Maximum number of Raft log entries to batch in a single group commit flush. \
      Higher values improve throughput under concurrent load.""",
      Integer.class, 500),

  HA_GROUP_COMMIT_QUEUE_SIZE("arcadedb.ha.groupCommitQueueSize", SCOPE.SERVER,
      """
      Maximum pending transactions allowed in the Raft group-commit queue. \
      When the queue is full, the server applies backpressure by throwing ReplicationQueueFullException \
      (a NeedRetryException that clients can retry).""",
      Integer.class, 10_000),

  HA_GROUP_COMMIT_OFFER_TIMEOUT("arcadedb.ha.groupCommitOfferTimeout", SCOPE.SERVER,
      "Timeout in ms waiting for space in the group-commit queue before throwing ReplicationQueueFullException.",
      Integer.class, 100),

  HA_GROUP_COMMIT_MAX_QUEUED_BYTES("arcadedb.ha.groupCommitMaxQueuedBytes", SCOPE.SERVER,
      """
      Maximum total bytes of pending (not-yet-dispatched) transactions allowed in the Raft group-commit \
      queue. This is a memory backpressure bound that complements the entry-count bound \
      (arcadedb.ha.groupCommitQueueSize): because a single transaction can be up to \
      arcadedb.ha.grpcMessageSizeMax (128MB by default), a count-only bound would let a flood of large \
      transactions exhaust the heap before backpressure engages. When adding a transaction would exceed \
      this byte budget, the server waits up to arcadedb.ha.groupCommitOfferTimeout and then throws \
      ReplicationQueueFullException (a retryable NeedRetryException) so heavy ingest backpressures \
      instead of running the leader out of memory. Must be at least arcadedb.ha.grpcMessageSizeMax so a \
      single maximum-size transaction can always be enqueued. Default 256MB.""",
      Long.class, 256L * 1024 * 1024),

  HA_CLUSTER_TOKEN("arcadedb.ha.clusterToken", SCOPE.SERVER,
      """
      Shared secret for inter-node request forwarding authentication. \
      Must be identical on all cluster nodes. \
      If empty (and arcadedb.ha.clusterTokenPath is not set either), every node derives the token at each start from \
      arcadedb.ha.clusterName and the root password (arcadedb.server.rootPassword, or the content of the file at \
      arcadedb.server.rootPasswordPath); the derived token is never stored, so changing either input changes the token \
      at the next start of each node, and nodes holding different tokens refuse each other's requests. \
      Once every node of the cluster runs a version that checks it, a derived token is accepted only while the \
      configured root password is the root user's current one: after the root user's password is changed, set an \
      explicit token on every node and restart them all. \
      SECURITY: set an explicit high-entropy value in production. The derivation uses a fixed public salt, so a weak \
      root password plus a reachable replication HTTP port could let an attacker forge the token and impersonate the \
      root user via forwarded-user authentication. The replication HTTP port must never be exposed to untrusted networks.""",
      String.class, ""),

  HA_CLUSTER_TOKEN_PATH("arcadedb.ha.clusterTokenPath", SCOPE.SERVER,
      """
      Path to a file containing the shared secret for inter-node request forwarding authentication. \
      Used to keep the secret off the command line (e.g. a Kubernetes Secret mounted on tmpfs). \
      Read only when arcadedb.ha.clusterToken is not set; the file content is trimmed of surrounding whitespace.""",
      String.class, ""),

  HA_CLUSTER_TOKEN_ALLOW_ROTATION("arcadedb.ha.clusterTokenAllowRotation", SCOPE.SERVER,
      """
      Allows a node whose cluster token is derived from the root password file (arcadedb.server.rootPasswordPath, with \
      neither arcadedb.ha.clusterToken nor arcadedb.ha.clusterTokenPath set) to start with a token that differs from \
      the one it last ran with. A node records a fingerprint of that derived token beside its Raft storage and, by \
      default, refuses to start when the file now derives a different one: the file was rewritten in place (e.g. a \
      rotated Kubernetes Secret), and a node starting with the new token is refused by every peer still on the old one. \
      Set to true on every node only to rotate the token deliberately, with a full-cluster restart, then remove it. \
      The check needs persisted Raft storage (arcadedb.ha.raftPersistStorage): a node that discards its storage at every \
      start keeps no record and is not protected.""",
      Boolean.class, false),

  HA_HEALTH_CHECK_INTERVAL("arcadedb.ha.healthCheckInterval", SCOPE.SERVER,
      "Interval in milliseconds for the Raft health monitor to check for CLOSED/EXCEPTION state and auto-recover. 0 disables.",
      Long.class, 3000L),

  HA_SECURITY_SEED_RETRY_TIMEOUT("arcadedb.ha.securitySeedRetryTimeout", SCOPE.SERVER,
      """
      Time budget in milliseconds a peer-admission call (POST /api/v1/cluster/peer, 'connect cluster') spends \
      retrying the security documents - server-users.jsonl, server-groups.json, server-api-tokens.json - it seeds \
      to the newly-joined peer (issue #7521). None of them is carried by a Raft snapshot install, so a peer that \
      does not receive the seed keeps whatever its own config directory holds: for a node re-added after time out \
      of the cluster that is a user dropped since, a group narrowed since, or a token revoked since, still good on \
      that one node. The usual failure is a momentarily absent quorum, which is transient and is what the retry is \
      for; only the documents that failed are retried, with exponential backoff. 0 disables the retry and leaves \
      the single best-effort attempt.""",
      Long.class, 3000L),

  HA_SECURITY_CONVERGENCE_READINESS_TIMEOUT("arcadedb.ha.securityConvergenceReadinessTimeout", SCOPE.SERVER,
      """
      How long in milliseconds /api/v1/ready keeps answering NOT READY on a node that was added to the cluster \
      while running - by POST /api/v1/cluster/peer, 'connect cluster' or a Kubernetes auto-join - and has not yet \
      installed all of the cluster's replicated security documents: server-users.jsonl, server-groups.json, \
      server-api-tokens.json (issues #7532, #7819). Until they land such a node enforces credentials from its own \
      config directory rather than the cluster's. A node that has been a member since the first configuration \
      it observed - a statically configured cluster, restarted or not - is not held for that, even when its \
      cluster has never replicated a security document; it is held only after it catches up by a snapshot \
      install from the leader, which carries no security document, until the leader confirms its copies or \
      seeds them (issue #8432), a hold that survives a restart until that confirmation arrives (issue #8465). \
      A node that leads is never held, since nobody can confirm its copies while it leads: it is held again, \
      with a fresh window, once it steps down - unless its window had already expired, which stays final. Requires arcadedb.server.readinessRequiresHA, and is bounded on \
      purpose: when the window expires the node reports READY and logs, once, at SEVERE, exactly which documents \
      never converged, so a scale-up or a rolling restart cannot stall behind a seed nobody is going to send. 0 \
      disables the wait entirely.""",
      Long.class, 30_000L),

  HA_RESYNC_PROGRESS_LOGGING("arcadedb.ha.resyncProgressLogging", SCOPE.SERVER,
      """
      When true (default), the leader emits a concise per-follower unreachable/reconnected narrative and a \
      restarting follower logs its resync progress (Raft log catch-up and full snapshot download). Set to false \
      to disable that narrative. Note: this flag does NOT control the raw Apache Ratis retry flood - that is \
      suppressed unconditionally by the org.apache.ratis.grpc.server.GrpcLogAppender level in \
      arcadedb-log.properties, which is the switch to change to see those raw lines again.""",
      Boolean.class, true),

  HA_RESYNC_PROGRESS_INTERVAL("arcadedb.ha.resyncProgressInterval", SCOPE.SERVER,
      "Minimum interval in milliseconds between follower resync progress log lines (Raft log catch-up and snapshot download). Throttles progress output so a fast resync logs only start and finish.",
      Long.class, 5000L),

  HA_ADD_PEER_PROBE_TIMEOUT("arcadedb.ha.addPeerProbeTimeout", SCOPE.SERVER,
      "Milliseconds to wait for a TCP connection to a peer's Raft address before an add-peer request (POST /api/v1/cluster/peer, the 'connect cluster' command and the gRPC ConnectCluster RPC) is refused as unreachable, with HTTP 400 / gRPC INVALID_ARGUMENT naming the address. Ratis does not commit a Mode.ADD configuration change until the new peer has caught up, so naming a server that is not running cannot succeed - without this pre-flight probe the request instead held an HTTP worker thread for the whole membership-change retry budget and reported a serialized Ratis request object (issue #7514). The probe refuses only when the connection fails: a successful one is not proof of a healthy peer and changes nothing. Raise it on a network where a TCP handshake legitimately takes longer; set it to 0 to skip the probe entirely and restore the pre-7514 behaviour.",
      Long.class, 2000L),

  HA_MEMBERSHIP_CHANGE_TIMEOUT("arcadedb.ha.membershipChangeTimeout", SCOPE.SERVER,
      "Milliseconds a membership change (add or remove peer) keeps re-issuing the Raft configuration change before it is reported as not committed. It bounds the whole request, not one attempt: since issue #7561 an attempt that cannot finish inside what is left of the budget is not started, so the caller is released at this value instead of overshooting it by a whole attempt. A Mode.ADD stays uncommitted until the new peer has caught up with the leader's log, so the cases that reach the full budget are a peer legitimately installing a large snapshot (raise it) and a listener that is not a peer of this cluster (the TCP probe of issue #7514 cannot tell the two apart). Read once when the server starts, like every SCOPE.SERVER setting: changing it takes a restart, not a SET SERVER SETTING. Lower it to below a load balancer's idle timeout so the operator gets the refusal rather than a dropped connection; a peer that is still catching up when it expires still joins, and the next add-peer call reports it as already a member. Budget it in units of one attempt: the usual attempt is a synchronous rejection that returns in milliseconds, but an attempt whose RPC hangs at the transport is bounded by the membership client's three tries of the 10s client request timeout, so about 31s. A budget below that buys one attempt and the report.",
      Long.class, 90000L),

  HA_PEER_UNREACHABLE_THRESHOLD("arcadedb.ha.peerUnreachableThreshold", SCOPE.SERVER,
      "Time in milliseconds since the last successful RPC to a follower before the leader reports it as unreachable in the resync narrative. Also the signal the leader-driven stalled-replica resync (HA_STALLED_REPLICA_RESYNC_DURATION_MS) uses to tell a follower that is down from one that is stuck: no resync is forced while a follower is unreachable, and its stall timer starts over when it reconnects (issue #8490). Setting it to 0 turns that protection off along with the narrative. Does not change Raft membership or quorum.",
      Long.class, 10000L),

  HA_PEER_CHANNEL_RESET_DURATION("arcadedb.ha.peerChannelResetDuration", SCOPE.SERVER,
      "Time in milliseconds a follower must stay continuously unreachable (no successful RPC, beyond HA_PEER_UNREACHABLE_THRESHOLD) before the leader resets that one follower's replication gRPC channel, closing the wedged channel so the next send re-resolves DNS and reconnects. Recovers a leader appender channel stuck on a stale DNS result after a follower restarts with a new address (e.g. a Kubernetes pod-IP change, issue #4696) without a leadership transfer, so there is no flapping risk. Only the unreachable peer's channel is touched. While the follower stays unreachable the reset is retried once per interval, up to a small bounded number of attempts, after which the leader gives up and logs for operator intervention; the counter re-arms when the follower reconnects. Requires HA_PEER_UNREACHABLE_THRESHOLD > 0 (its 'unreachable' signal). Set to 0 to disable the automatic channel reset (the manual leadership transfer remains available).",
      Long.class, 60000L),

  HA_PEER_CHANNEL_RESET_ESCALATION("arcadedb.ha.peerChannelResetEscalation", SCOPE.SERVER,
      "When the bounded HA_PEER_CHANNEL_RESET_DURATION retry budget is exhausted and a follower's replication channel is still dead, transfer leadership to a healthy peer so the new leader builds a fresh appender to that follower (issue #5346). Without it the leader stays wedged until an operator restarts the process, because the reset streak only re-arms when the follower becomes reachable again. The target is chosen with the same rules as a manual step-down and is never the wedged follower itself; when no healthy target exists the leader keeps the previous behaviour and logs for operator intervention. When the follower is unreachable for a reason a fresh appender cannot fix, each healthy peer escalates it at most once per 30-minute cooldown before the cluster settles on the operator-intervention path, so the leadership churn is bounded rather than perpetual. Set to false to only log.",
      Boolean.class, true),

  HA_RESYNC_CATCHUP_LAG_THRESHOLD("arcadedb.ha.resyncCatchupLagThreshold", SCOPE.SERVER,
      "Minimum apply backlog (Raft log entries a follower has committed/received but not yet applied to its state machine) before the catch-up resync narrative is logged. This is a locally observable signal, not the distance from the leader's commit index. Keeps the small steady-state apply backlog under write load from being narrated; only a genuine post-restart burst crosses this threshold. The narrative finishes once the backlog drains to within a tenth of it.",
      Long.class, 1000L),

  HA_GRPC_FLOW_CONTROL_WINDOW("arcadedb.ha.grpcFlowControlWindow", SCOPE.SERVER,
      "gRPC flow control window size in bytes for Ratis append-entries traffic. Larger values help catch-up replication after partitions.",
      Long.class, 4L * 1024 * 1024),

  HA_GRPC_MESSAGE_SIZE_MAX("arcadedb.ha.grpcMessageSizeMax", SCOPE.SERVER,
      """
      Maximum size in bytes of a single Raft gRPC message (a replicated transaction or schema entry). \
      Defaults to 128MB, higher than Ratis's 64MB stock default, so reasonable bulk-load batches do not get rejected. \
      Lower it to bound memory exposure on hostile inputs; raise it if a single transaction legitimately exceeds 128MB.""",
      Long.class, 128L * 1024 * 1024),

  HA_TX_SCHEMA_CHECK("arcadedb.ha.txSchemaCheck", SCOPE.SERVER,
      """
      Have every transaction a node replicates state the Raft log index that node had applied when the transaction \
      began, so the leader can refuse a transaction that was prepared before a schema change it has already applied \
      (issue #8686). Without it a replica that has not yet applied a committed CREATE INDEX ships transactions whose \
      WAL carries no page changes for the new index; the leader accepts them, every node applies them as they are, \
      and the record is missing from the index on all nodes, with no error anywhere. The refusal is a retryable \
      ConcurrentModificationException, and the retry waits for the schema change to be applied locally first. \
      \
      The index is written only once every peer advertises the capability to read it, so a rolling upgrade needs no \
      sequencing, but ONE peer that is old, not yet probed or offline turns the check off for every writer, so a \
      mixed-version cluster is unprotected until the last node is upgraded. Protection is also best-effort across a \
      leader restart or a snapshot install: the leader knows no schema change until it applies the next one. \
      \
      This setting only controls whether THIS node states an index. The leader checks every entry that carries one, so \
      turning it off on the leader alone changes nothing. Expect retryable ConcurrentModificationExceptions on replicas \
      during DDL and set transaction retries accordingly: a transaction begun before a schema change is refused, and \
      callers that do not retry (the default for plain HTTP commands) see the error. Turn it off on the nodes that write \
      if a workload running long transactions across frequent schema changes sees too many retries.""",
      Boolean.class, true),

  HA_SCHEMA_DELTA("arcadedb.ha.schemaDelta", SCOPE.SERVER,
      """
      Ship schema changes to the followers as a DELTA against the schema they already hold, instead of a \
      complete serialization of the schema document on every single DDL (issue #6989). A one-property \
      CREATE PROPERTY then costs a Raft entry proportional to the change rather than to the whole schema, \
      which on a large schema is the difference between kilobytes and megabytes per entry - paid four times \
      over, on the leader's CPU, on the wire, in every node's Raft log, and in the follower's rewrite of \
      schema.json. The leader falls back to the whole document by itself whenever a delta cannot be trusted: \
      the first schema entry after it becomes leader, an entry shipped in instalments, a compaction entry, or \
      a change too large for a delta to be worth it. \
      \
      The leader keeps one parsed copy of the schema document per replicated database while this is on, to diff \
      the next change against; on a multi-MB schema that is tens of MB of heap per database, released as soon as \
      the setting goes back off. \
      \
      ON BY DEFAULT since issue #7219, and safe there because the leader no longer takes the operator's word \
      for it. A node running a version that predates the delta section of SCHEMA_ENTRY cannot see it - it stops \
      decoding after the sections it knows - and would apply an empty schema change and diverge SILENTLY. The \
      leader therefore asks every peer in its Raft configuration, over POST /api/v1/cluster/capabilities, \
      whether it can decode one, and ships the whole document unless every peer has said yes: a peer that is \
      unknown, unreachable, running a build without that endpoint, or whose answer has gone stale all count as \
      no. A rolling upgrade needs no sequencing - deltas start by themselves once the last node is up. \
      \
      A rolling DOWNGRADE does, and no setting can help with it (issue #7255): the negotiation governs what the \
      leader writes from now on, never the delta entries already committed to the durable Raft log. A node \
      restarted onto a build that predates the section replays one of those with a decoder that cannot see it, \
      applies an empty schema change and diverges silently - the very failure this gate exists to prevent, from \
      the one direction it cannot reach. A node being rolled back that far is rebuilt from a snapshot (databases \
      reinstalled from a current leader, Raft storage discarded) rather than restarted on its retained log. \
      \
      What this setting is FOR, now that it is not a safety interlock: turning deltas off is the way to give \
      back the per-database schema document the leader holds to diff against, and the way to force whole \
      documents while diagnosing a schema divergence. Turning it off is safe at any time; turning it back on \
      costs one whole-document entry per database to re-prime the diff base.""",
      Boolean.class, true),

  HA_SECURITY_ENTRY_CAPABILITY_GATE("arcadedb.ha.securityEntryCapabilityGate", SCOPE.SERVER,
      """
      Refuse a group or API-token change while any peer of the Raft configuration has not proved it can decode \
      the log entry that change is replicated as (issue #7511). ON BY DEFAULT, and the default is the safe one. \
      \
      SECURITY_GROUPS_ENTRY and SECURITY_API_TOKENS_ENTRY are new in 26.10.1, and a node predating them cannot \
      decode either. ArcadeStateMachine refuses to SKIP a committed entry whose type it does not recognise - \
      skipping would diverge the cluster's security state silently - so it halts the node instead. During a \
      rolling upgrade the cluster is mixed by construction, which made creating a group or minting a token on an \
      already-upgraded node halt every node still on the old build: a routine admin action turning a routine \
      upgrade into a partial outage. With this on, the operation is refused instead, with HTTP 409 / gRPC \
      FAILED_PRECONDITION naming the peer that is holding the cluster back. Nothing is submitted, so nothing \
      halts, and the change succeeds unchanged once the last node is up - no sequencing by hand. A database \
      setting changed with ALTER DATABASE or 'set database setting' is replicated as a DATABASE_CONFIGURATION_ENTRY \
      (issue #9763) and is refused by the same interlock, but this setting does NOT switch that refusal off \
      (issue #11195): it can wait for the peer. \
      \
      A group or API-token change that adds a grant of the 'backupDatabase' permission is refused the same way while \
      a peer has not proved it knows that permission (issue #11334), and this setting switches that refusal off too. \
      A change that adds no such grant is not refused for the grants the document already holds (issue #15977), so a \
      token can be revoked and access removed from a group; the seed of a joining peer is refused while the documents \
      grant the permission at all. \
      \
      The peer is asked over POST /api/v1/cluster/capabilities, the #7219 handshake. Every unknown counts as a \
      no: a peer that is unreachable, whose address identifies no single node, or that runs a build without that \
      route all read the same way, because at the transport they ARE the same 404-or-timeout. That is what makes \
      the gate safe and also what makes it strict - an admin change is refused while any node is DOWN, not only \
      while any node is OLD, revocations included. \
      \
      Turn it off only to accept that trade knowingly: when a peer cannot be probed and you know from outside the \
      cluster that every node runs a build that understands these entries. Turning it off does not make an old \
      peer able to decode the entry - it makes the node halt again. \
      \
      Turning it off also stops the synchronous capability probe that the compare-and-set of a user, group or \
      API-token change runs when a peer's answer is not already known (issue #8109): the decision then reads the \
      answer the background capability monitor keeps, so an unreachable peer no longer adds a probe timeout to \
      every security change.""",
      Boolean.class, true),

  HA_BOOTSTRAP_FROM_LOCAL_DATABASE("arcadedb.ha.bootstrapFromLocalDatabase", SCOPE.SERVER,
      """
      When true (the default) and every peer's Raft log is empty at first cluster formation, peers exchange a \
      (fingerprint, lastTxId) tuple per database; the peer with the highest lastTxId is elected as the bootstrap \
      source via leadership transfer, and the others either bootstrap locally (matching fingerprint) or \
      catch up via the existing leader-shipped snapshot path. Lets operators pre-stage 1+GB databases on every \
      pod (init container, image bake, NFS) so the cluster forms in seconds instead of waiting on HTTP snapshot \
      transfer. Safe to leave on: gating on empty Raft log + fingerprint check rules out silent divergence.""",
      Boolean.class, true),

  HA_BOOTSTRAP_TIMEOUT_MS("arcadedb.ha.bootstrapTimeoutMs", SCOPE.SERVER,
      """
      Maximum time in milliseconds the bootstrap leader waits for every configured peer to report its \
      (fingerprint, lastTxId) before falling back to majority. A SEVERE log is emitted on timeout so the operator \
      knows which peer was unreachable. Also bounds the listing of the leader's databases a follower makes during a \
      leader snapshot install (with arcadedb.ha.autoAcquireDatabases): it asks for the names alone, and an install \
      whose listing does not complete in time fails and is retried, rather than finishing without the databases the \
      follower lacks.""",
      Long.class, 120_000L),

  HA_AUTO_ACQUIRE_DATABASES("arcadedb.ha.autoAcquireDatabases", SCOPE.SERVER,
      """
      When true (the default), a node that joins the cluster reconciles its local database set against the leader's \
      and auto-pulls (full snapshot install) any database it has never seen on disk - so an empty/new node \
      (e.g. a StatefulSet scaled up) becomes a full replica with zero manual steps. When false, the node only \
      refreshes databases already present locally (the legacy behavior) and never acquires unseen ones. This is a \
      per-node local policy, read live on each reconcile (not stored in Raft); acquisition is additive and never \
      drops a database the leader is missing, so a mixed cluster is safe. Note: a database whose snapshot \
      persistently fails to install is retried up to a small bounded number of times, and because a failed install \
      makes Ratis re-trigger the whole InstallSnapshot, each retry re-downloads the other databases on this node \
      too; the retry count is capped so this cannot loop indefinitely.""",
      Boolean.class, true),

  HA_SNAPSHOT_MAX_CONCURRENT("arcadedb.ha.snapshotMaxConcurrent", SCOPE.SERVER,
      "Maximum number of concurrent snapshot downloads served by the leader. Requests over this limit receive HTTP 503.",
      Integer.class, 2),

  HA_SNAPSHOT_COMPRESSION_LEVEL("arcadedb.ha.snapshotCompressionLevel", SCOPE.SERVER,
      """
      DEFLATE compression level the leader applies to the ZIP stream of a database snapshot shipped to a follower: \
      0 (stored, no compression) to 9 (smallest, slowest), or -1 for the JDK default (level 6). The compression runs \
      on a single HTTP worker thread per transfer, so at the JDK default it can cap a resync at a few MB/s on a fast \
      private network. The default 1 (fastest DEFLATE) keeps most of the size reduction of database pages at a \
      fraction of the CPU; 0 sends the files stored. A value outside -1..9 is ignored and the default is used. \
      Only the serving side reads it, the follower accepts any level.""",
      Integer.class, 1),

  HA_SNAPSHOT_DOWNLOAD_TIMEOUT("arcadedb.ha.snapshotDownloadTimeout", SCOPE.SERVER,
      "Read timeout in ms for downloading a database snapshot from the leader during follower resync.",
      Integer.class, 300_000),

  HA_SNAPSHOT_INSTALL_RETRIES("arcadedb.ha.snapshotInstallRetries", SCOPE.SERVER,
      "Maximum retry attempts for snapshot download from the leader during snapshot installation.",
      Integer.class, 3),

  HA_SNAPSHOT_INSTALL_RETRY_BASE_MS("arcadedb.ha.snapshotInstallRetryBaseMs", SCOPE.SERVER,
      "Base delay in milliseconds for exponential backoff between snapshot download retries. Actual delay is baseMs * 2^attempt.",
      Long.class, 5000L),

  HA_SNAPSHOT_INSTALL_BACKUP_WAIT_MS("arcadedb.ha.snapshotInstallBackupWaitMs", SCOPE.SERVER,
      "Milliseconds a snapshot install, or the apply of a replicated drop database, waits for a backup, an export or an import of the same database, already running on this node, to finish before it replaces or drops the database files anyway. Both apply a committed Raft entry, so the wait has to be bounded: when it expires the operation proceeds and logs a warning. 0 refuses to wait at all.",
      Long.class, 60_000L),

  HA_PROXY_READ_TIMEOUT("arcadedb.ha.proxyReadTimeout", SCOPE.SERVER,
      """
      Milliseconds a follower waits for the leader to answer a request it forwarded before giving up and \
      answering the client HTTP 504. The reader is LeaderCommandForwarder: the commands of \
      POST /api/v1/server and the POST/PUT/DELETE /api/v1/server/users routes. \
      The forward runs on an HTTP worker thread, so this is the bound that stops a wedged leader from parking \
      one indefinitely; 0 or a negative value does not disable it. The forwarded commands that legitimately run \
      for minutes - 'restore backup', 'restore database' and 'import database' - use \
      arcadedb.ha.proxyLongCommandTimeout instead. Re-read on every forward.""",
      Long.class, 30000L),

  HA_PROXY_LONG_COMMAND_TIMEOUT("arcadedb.ha.proxyLongCommandTimeout", SCOPE.SERVER,
      """
      Milliseconds a follower waits for the leader to answer a forwarded 'restore backup', 'restore database' \
      or 'import database' before giving up and answering the client HTTP 504. These commands legitimately run \
      for minutes, so arcadedb.ha.proxyReadTimeout would abort exactly the operations that most need to reach \
      the leader - but the wait still has to be finite, because it is an HTTP worker thread that is waiting. \
      0 or a negative value does not disable it. Re-read on every forward.""",
      Long.class, 3_600_000L),

  HA_PROXY_CONNECT_TIMEOUT("arcadedb.ha.proxyConnectTimeout", SCOPE.SERVER,
      """
      Connect timeout in milliseconds for a follower dialling the leader, used by LeaderCommandForwarder, by \
      the SQL write forward in RaftReplicatedDatabase \
      and by the /api/v1/batch relay in PostBatchHandler (issues #7526/#7527/#7542/#7543). Bounds the half of \
      the failure the response deadline cannot see: a leader whose host accepts no connection. Read once when \
      the HTTP client is built, because a java.net.http.HttpClient's connect timeout is fixed at build time - a \
      change needs a restart. RaftHAPlugin also reads it, as the budget for one whole peer authentication-session \
      RPC rather than only that RPC's connect phase: those are small requests on a LAN with a client waiting on \
      a 401-or-200, so the connect budget is the right order of magnitude for the lot. Since issue #7741 it also \
      governs the HTTPS clients TrustedHttpClientCache builds, which is BOTH the leader forward on a TLS cluster \
      (where it previously did nothing, a hardcoded 5s) AND the peer-capability probe that shares that cache; the \
      probe's plain-HTTP client is a JVM-wide static and keeps its own 5s.""",
      Long.class, 5000L),

  HA_PROXY_COMMAND_TIMEOUT("arcadedb.ha.proxyCommandTimeout", SCOPE.SERVER,
      """
      Fallback milliseconds a follower waits for the leader to answer a SQL/DDL write it forwarded via \
      RaftReplicatedDatabase (issues #7527/#7543), used only when the command carries no \
      arcadedb.command.timeout of its own - that per-command budget wins when it is set, because a forwarded \
      command's legitimate duration is bounded by the query, not by a fixed administrative deadline (the \
      distinction arcadedb.ha.proxyReadTimeout cannot make, which is why this is a separate setting rather than \
      reusing it). When it wins, the follower waits that budget PLUS arcadedb.ha.quorumTimeout and \
      arcadedb.ha.proxyConnectTimeout (issue #7737): the leader enforces the same budget from a later start and \
      without counting the quorum commit or the response transit, so the headroom is what lets the leader's own \
      answer - the result, or its timeout error naming arcadedb.command.timeout - reach the client. Defaults \
      to one hour, the same order of magnitude as arcadedb.ha.proxyLongCommandTimeout's \
      restore/import budget, because arcadedb.command.timeout defaults to 0 (unbounded) and this is what stands \
      between an ordinary forwarded write and an indefinite wait when nobody has opted into a tighter one. A \
      blown deadline is reported as a non-retryable TransactionException, not NeedRetryException: the leader \
      already had the connection when the deadline fired, so it may have applied this non-idempotent write \
      before the answer was lost, and retrying blindly could double-apply it. A refused or unreachable \
      connection is the other half of "cannot be reached" and IS reported as NeedRetryException, because \
      there the command provably never left this node. 0 or a negative value does not disable it. Re-read on \
      every forward.""",
      Long.class, 3_600_000L),

  HA_PROXY_BATCH_READ_TIMEOUT("arcadedb.ha.proxyBatchReadTimeout", SCOPE.SERVER,
      """
      Milliseconds a follower waits for the leader to answer a /api/v1/batch load it relayed via \
      PostBatchHandler (issues #7526/#7542), before giving up: the client is answered HTTP 504 while no status \
      has been sent yet, and a streamed answer already under way is ended without a terminal line. Deliberately \
      its own setting rather than arcadedb.ha.proxyReadTimeout: a bulk load's legitimate duration is a function \
      of the payload the client is still streaming, so the same generous order of magnitude as \
      arcadedb.server.httpStreamingReadTimeout (the budget this node grants the INCOMING side of the same load) \
      applies here to the OUTGOING hop instead - a short control-plane deadline would abort large loads that are \
      working correctly. On the non-streaming path it bounds the wait for the leader's answer. On the streaming \
      encoding it is a limit on how long the forward may stay SILENT, not on the length of the load. It bounds the \
      wait for the leader's first response line, counted from the last byte of the upload relayed to the leader \
      rather than from the start of the forward (issue #8719). It then bounds, separately, every later wait for the \
      leader's data (issue #7738). An upload that keeps moving and a leader that keeps emitting progress lines are \
      therefore never cut off, and one that stalls mid-stream is given up on and its connection closed. A client \
      that trickles its upload is not cut off by this setting either: its pauses are bounded on the incoming side \
      by arcadedb.server.httpStreamingReadTimeout. 0 or a negative value does not disable it - an \
      outgoing forward must never be unbounded - it is clamped to 1 ms instead, so set a positive value. \
      Re-read on every forward.""",
      Long.class, 600_000L),

  // `arcadedb.ha.proxyMaxBodySize` used to be declared here. Its only reader was LeaderProxy, a transparent
  // follower-to-leader HTTP proxy that nothing ever constructed, so the setting bounded nothing on any running
  // server (issue #7528). Removed together with that class rather than wired into the forward paths that DO run:
  // LeaderCommandForwarder relays an administrative body the handler has already parsed, PostBatchHandler streams
  // a bulk load it must not buffer at all, and both are bounded on the INCOMING side by
  // arcadedb.server.httpBodyContentMaxSize - a second cap on the outgoing hop would only be a way to lose a request
  // the node had already accepted.

  HA_CLIENT_ELECTION_RETRY_COUNT("arcadedb.ha.clientElectionRetryCount", SCOPE.SERVER,
      "Number of retries performed by RemoteDatabase after receiving HTTP 503 NeedRetryException during an election.",
      Integer.class, 3),

  HA_CLIENT_ELECTION_RETRY_DELAY_MS("arcadedb.ha.clientElectionRetryDelayMs", SCOPE.SERVER,
      "Delay in milliseconds between RemoteDatabase election retries.",
      Long.class, 2000L),

  HA_FORWARD_LEADER_WAIT_TIMEOUT_MS("arcadedb.ha.forwardLeaderWaitTimeoutMs", SCOPE.SERVER,
      """
      Maximum time in milliseconds a follower waits for a leader to be (re)elected before failing a write \
      command it has to forward to the leader. During cluster startup or a leader change there is a window \
      with no elected leader; without this wait a forwarded write fails immediately with "leader HTTP address \
      is not available" and the caller's transaction is lost (issue #4728 follow-up). The follower polls for \
      the leader and forwards as soon as one appears. It also bounds how long a follower holds back a forwarded \
      request's "not the leader" refusal that names no leader - the answer of a leader that just stepped down - \
      until its own view stops naming that node, so the client's retry is not routed straight back to it (SQL \
      writes, server commands and batch loads; issues #8480 and #8486). Set to 0 to restore the previous \
      fail-fast behavior. Default 20000 comfortably covers a first-election window (which can exceed 10s on \
      cluster startup).""",
      Long.class, 20000L),

  HA_RATIS_RESTART_MAX_RETRIES("arcadedb.ha.ratisRestartMaxRetries", SCOPE.SERVER,
      """
      Maximum consecutive Ratis restart attempts by the health monitor before the server shuts down \
      for cluster-level recovery. Raise when partition-recovery scenarios cause legitimate rapid restarts. \
      Also bounds the crash-loop escalation: when a RECOVER restart keeps returning to CLOSED (e.g. a \
      term-inverted persisted Raft log or a poisoned snapshot-install) without the restart itself failing, \
      the health monitor escalates after this many non-sticking restarts (reformat + rejoin once, then give \
      up with a SEVERE alert) instead of restarting forever (issue #5291).""",
      Integer.class, 10),

  HA_RATIS_CLOSE_TIMEOUT_MS("arcadedb.ha.ratisCloseTimeoutMs", SCOPE.SERVER,
      """
      Maximum time in milliseconds the server waits for the Ratis server to close, on shutdown and before an \
      in-place Ratis restart. A close normally takes milliseconds; one that does not finish in time is logged \
      at SEVERE with the stack it is stuck in and left running on its own thread. A shutdown then proceeds, \
      and an in-place restart fails (counting toward arcadedb.ha.ratisRestartMaxRetries) for as long as that \
      close is still running, because its storage lock and gRPC ports may still be held (issue #9561). \
      0 or a negative value waits without a bound, the behavior before this setting existed.""",
      Long.class, 30_000L),

  HA_JVM_PAUSE_CLOSE_THRESHOLD_MS("arcadedb.ha.jvmPauseCloseThresholdMs", SCOPE.SERVER,
      """
      JVM-pause length in milliseconds above which Ratis closes this node's Raft division (Ratis default: \
      60000). 0 or a negative value disables the close: a long pause still steps a leader down, and ArcadeDB's \
      health monitor decides whether the node needs recovery. Set a positive value to restore the Ratis behavior.""",
      Long.class, 0L),

  HA_STOP_SERVER_ON_REPLICATION_FAILURE("arcadedb.ha.stopServerOnReplicationFailure", SCOPE.SERVER,
      """
      After a phase-2 local commit fails on the leader while followers have applied the entry, step-down \
      is attempted first. If every step-down fails and this flag is true, the JVM exits so an \
      orchestrator can restart and let Raft log replay correct the state. \
      Default is false: the server keeps running and logs CRITICAL, useful for debugging without an orchestrator.""",
      Boolean.class, false),

  HA_SNAPSHOT_WRITE_TIMEOUT("arcadedb.ha.snapshotWriteTimeout", SCOPE.SERVER,
      """
      Idle timeout in milliseconds for writing a snapshot to a follower. The connection is force-closed \
      to free the semaphore slot only when NO bytes have been written for this duration (a stall), not on \
      total transfer time, so a large but actively-progressing snapshot is never killed mid-stream.""",
      Long.class, 300_000L),

  HA_TS_MAX_SEALED_INLINE_SIZE("arcadedb.ha.tsMaxSealedInlineSize", SCOPE.SERVER,
      """
      Maximum size in bytes of TimeSeries sealed-store content a SINGLE Raft entry may carry during \
      compaction. A sealed store up to this size ships inline in one SCHEMA_ENTRY; a larger one is sliced \
      and shipped as an ordered sequence of entries of at most this size each, which the follower stages on \
      disk and installs atomically with the mutable-bucket clear when the last slice lands (issue #4416). \
      Always clamped down to the real per-entry ceiling, min(arcadedb.ha.grpcMessageSizeMax, \
      arcadedb.ha.appendBufferSize), so a value above that has no effect. It therefore no longer bounds the \
      sealed store itself: what does is this value times MAX_REPLICATED_SEALED_CHUNKS - see \
      GlobalConfiguration.maxReplicatedSealedStoreSize - and a shard whose projected sealed store exceeds \
      THAT is still skipped, leaving its samples in the fully replicated mutable bucket.""",
      Long.class, 48 * 1024 * 1024L),

  HA_SNAPSHOT_WATCHDOG_TIMEOUT("arcadedb.ha.snapshotWatchdogTimeout", SCOPE.SERVER,
      """
      Delay in milliseconds before the snapshot-gap watchdog triggers a download. \
      Floored at 4x HA_ELECTION_TIMEOUT_MAX to avoid premature firing on WAN clusters.""",
      Long.class, 30_000L),

  HA_SNAPSHOT_GAP_TOLERANCE("arcadedb.ha.snapshotGapTolerance", SCOPE.SERVER,
      "Maximum acceptable gap between the snapshot index and persisted applied index before triggering a snapshot download.",
      Long.class, 10L),

  HA_STALE_FOLLOWER_LAG_THRESHOLD("arcadedb.ha.staleFollowerLagThreshold", SCOPE.SERVER,
      """
      Number of Raft log entries a follower may lag behind the commit index, while NOT actively catching up, before the \
      health monitor re-arms a snapshot download from the leader. Guards against a follower that diverged (apply failure) \
      and whose snapshot download also failed on a quiet cluster, where no new entry arrives to re-trigger recovery. \
      UPGRADE NOTE: this defaults to 10000 (was 0/disabled before 26.7.1), well below the default HA_SNAPSHOT_THRESHOLD \
      (100000), so a genuinely stuck follower self-heals without operator action. The value must stay below \
      HA_SNAPSHOT_THRESHOLD so recovery is attempted before the leader compacts the entries the follower still needs. \
      Set to 0 to restore the previous behaviour (follower-side stale recovery disabled; node restart is the only \
      mitigation) if a deployment prefers to avoid automatic snapshot downloads.""",
      Long.class, 10_000L),

  HA_STALE_FOLLOWER_RECOVERY_DURATION_MS("arcadedb.ha.staleFollowerRecoveryDurationMs", SCOPE.SERVER,
      """
      How long in milliseconds the lag described by HA_STALE_FOLLOWER_LAG_THRESHOLD must persist continuously \
      (across consecutive health-monitor ticks) before recovery is triggered. Avoids acting on transient catch-up lag. \
      Governs only the lag-based recovery: the stuck-at-stale-term reformat has its own window, \
      HA_DIVERGED_FOLLOWER_RECOVERY_DURATION_MS.""",
      Long.class, 60_000L),

  HA_DIVERGED_FOLLOWER_RECOVERY_DURATION_MS("arcadedb.ha.divergedFollowerRecoveryDurationMs", SCOPE.SERVER,
      """
      How long in milliseconds a follower must stay stuck at a stale term (see HA_DIVERGED_FOLLOWER_RECOVERY) - on \
      consecutive health-monitor ticks and without its applied index advancing - before it reformats its Raft storage \
      and rejoins. Any advance of the applied index restarts the window, so a follower that is still applying entries is \
      never reformatted however long its catch-up takes. The effective value is floored at 2x HA_ELECTION_TIMEOUT_MAX: \
      a follower that stops hearing its leader gives up on it within one election timeout, which clears the signature, \
      so a window shorter than that could reformat a node that was only waiting for an election. \
      UPGRADE NOTE: before 26.10.1 this window was HA_STALE_FOLLOWER_RECOVERY_DURATION_MS (default 60000), shared \
      with the lag-based recovery. It is now separate and defaults to 20000, cutting the time a cluster runs without \
      that follower's fault tolerance; a deployment that raised the old setting to delay the reformat must raise this \
      one instead.""",
      Long.class, 20_000L),

  HA_DIVERGED_FOLLOWER_RECOVERY("arcadedb.ha.divergedFollowerRecovery", SCOPE.SERVER,
      """
      When true (default), a follower that detects it is stuck at a stale term against the leader (it recognizes a leader \
      at a newer term and has applied everything it could locally commit, yet its last-applied entry is from an older \
      term) automatically reformats its Raft storage and rejoins as a fresh peer, letting the leader reconcile it via the \
      snapshot-install path. This covers issue #4741: a tiny (1-2 entry) Raft-log divergence on an otherwise idle \
      cluster, where the leader's log is never compacted, so neither the follower-side stale recovery \
      (HA_STALE_FOLLOWER_LAG_THRESHOLD) nor the leader-driven stalled-replica resync \
      (HA_STALLED_REPLICA_RESYNC_DURATION_MS) ever fire - both need a large lag - and the leader's appender otherwise \
      loops on INCONSISTENCY forever until an operator restarts a node. The stuck condition must persist for \
      HA_DIVERGED_FOLLOWER_RECOVERY_DURATION_MS before recovery triggers, and HA_DIVERGED_FOLLOWER_MAX_REFORMATS bounds \
      how often it retries. \
      DESTRUCTIVE: this deletes the local Raft storage automatically (the database files are preserved and re-synced \
      from the leader). The signature is "stuck at a stale term", which a genuine log divergence satisfies but so can a \
      sustained (> HA_DIVERGED_FOLLOWER_RECOVERY_DURATION_MS) one-sided network outage where heartbeats arrive but the \
      leader's current-term entries do not; in that case the reformat is wasteful (no data loss - the leader holds \
      everything) but does not fix the connectivity. \
      No cross-follower coordination: if a systemic condition makes several followers satisfy the signature at once they \
      may reformat within the same window, briefly costing quorum while they re-sync. This is bounded (each reformat is \
      non-data-losing and HA_DIVERGED_FOLLOWER_MAX_REFORMATS caps retries) and a leader-coordinated one-at-a-time variant \
      is deferred to a follow-up; set this to false to fall back to a manual node restart as the only #4741 mitigation.""",
      Boolean.class, true),

  HA_DIVERGED_FOLLOWER_MAX_REFORMATS("arcadedb.ha.divergedFollowerMaxReformats", SCOPE.SERVER,
      """
      Maximum number of automatic Raft-storage reformats (HA_DIVERGED_FOLLOWER_RECOVERY) allowed within one divergence \
      episode before the follower gives up and logs a SEVERE message for operator intervention, instead of reformatting \
      and full-snapshot-installing every HA_DIVERGED_FOLLOWER_RECOVERY_DURATION_MS forever. A clean reformat resets the \
      shared Ratis restart-retry budget, so without this cap a node whose divergence keeps reproducing would loop \
      silently. The budget re-arms once the follower has looked healthy for 5x the recovery duration (the episode is \
      considered resolved). Set to 0 for unbounded reformats (no breaker).""",
      Integer.class, 5),

  HA_STALLED_REPLICA_RESYNC_DURATION_MS("arcadedb.ha.stalledReplicaResyncDurationMs", SCOPE.SERVER,
      """
      How long in milliseconds a replica must stay continuously STALLED (its matchIndex not advancing while the leader \
      keeps committing - e.g. stuck at -1 after a rolling upgrade) before the LEADER actively forces it to resync from \
      the leader. This is the leader-driven counterpart to HA_STALE_FOLLOWER_LAG_THRESHOLD: it covers the case where the \
      follower cannot self-detect the stall because its own commit index never advances. A follower still at the \
      never-appended sentinel (matchIndex = -1 while the leader holds committed entries, issue #5295) is treated as \
      STALLED regardless of the numeric lag, so it is recovered even when the leader is only a few entries ahead (where \
      the lag stays below HA_REPLICATION_LAG_WARNING); the same duration doubles as the grace before its status flips \
      from HEALTHY to STALLED, so a brief join / snapshot-install window is not misreported. Defaults to 60000; set to 0 \
      to disable leader-driven stalled-replica recovery (the STALLED condition is still detected and logged).""",
      Long.class, 60_000L),

  HA_SNAPSHOT_MAX_ENTRY_SIZE("arcadedb.ha.snapshotMaxEntrySize", SCOPE.SERVER,
      "Maximum uncompressed size in bytes for a single entry in a snapshot ZIP file. Protects against decompression bombs.",
      Long.class, 10_737_418_240L),

  HA_IDEMPOTENCY_CACHE_TTL_MS("arcadedb.ha.idempotencyCacheTtlMs", SCOPE.SERVER,
      "Time-to-live in milliseconds for entries in the HTTP idempotency cache.",
      Long.class, 60_000L),

  HA_IDEMPOTENCY_CACHE_MAX_ENTRIES("arcadedb.ha.idempotencyCacheMaxEntries", SCOPE.SERVER,
      "Maximum number of entries in the HTTP idempotency cache. Oldest entry is evicted when full.",
      Integer.class, 10_000),

  HA_IDEMPOTENCY_CACHE_MAX_BYTES("arcadedb.ha.idempotencyCacheMaxBytes", SCOPE.SERVER,
      "Maximum total size in bytes of the cached response bodies in the HTTP idempotency cache. Oldest entries are evicted when exceeded.",
      Long.class, 67_108_864L),

  HA_IDEMPOTENCY_CACHE_MAX_BODY_BYTES("arcadedb.ha.idempotencyCacheMaxBodyBytes", SCOPE.SERVER,
      "Maximum size in bytes of a single response body eligible for caching in the HTTP idempotency cache. Larger responses are not cached.",
      Long.class, 1_048_576L),

  HA_PEER_ALLOWLIST_ENABLED("arcadedb.ha.peerAllowlist.enabled", SCOPE.SERVER,
      """
      Reject inbound Raft gRPC connections whose remote address does not resolve to a cluster peer host. \
      The hosts are those of arcadedb.ha.serverList (expanded with arcadedb.ha.k8sSuffix when \
      arcadedb.ha.k8s is set), plus the members of the live Raft configuration, which are picked up on \
      every health monitor tick so a peer that joined at runtime is admitted; on Kubernetes the headless \
      service behind arcadedb.ha.k8sSuffix is resolved too, so a StatefulSet scale-up pod can complete its \
      auto-join. Loopback is always allowed. A host that stops being admitted also loses the reach an \
      already-established connection still gave it: the Raft RPCs running on that connection are closed with \
      a permission error and later ones are refused. gRPC exposes no way to close one established transport on \
      demand, so the connection itself goes when it falls idle, after arcadedb.ha.grpcMaxConnectionIdleMs - or \
      never, if that window is set to 0 or if the peer keeps retrying, since a refused RPC restarts the idle \
      window too. arcadedb.ha.grpcMaxConnectionAgeMs bounds such a connection's life regardless. Does not \
      provide peer identity or encryption: use mTLS on untrusted networks.""",
      Boolean.class, true),

  HA_GRPC_ALLOWLIST_REFRESH_MS("arcadedb.ha.grpcAllowlistRefreshMs", SCOPE.SERVER,
      "Rate-limiting interval in milliseconds for DNS re-resolution in the gRPC peer address allowlist filter.",
      Long.class, 30_000L),

  HA_PEER_ALLOWLIST_STARTUP_GRACE_MS("arcadedb.ha.peerAllowlistStartupGraceMs", SCOPE.SERVER,
      """
      Startup grace window in milliseconds during which the gRPC peer allowlist filter fails OPEN (accepts and logs a \
      warning) for an inbound address it cannot yet match, as long as a quorum (majority) of the hosts in \
      arcadedb.ha.serverList has never resolved at least once. This prevents a self-inflicted partition on Kubernetes, \
      where a peer's headless-service DNS record is only published once its pod is Ready, so a legitimately-restarting \
      peer connects before its own name resolves. Measured from filter creation. Once a quorum of peer hosts has \
      resolved at least once, or the window elapses, the filter enforces normally; the gate is a quorum rather than the \
      full peer set so a single permanently-down peer does not hold the window open for its full duration (issue #4828). \
      Set to 0 to disable fail-open (strict from the first connection); the filter is not an mTLS substitute (see issue \
      #3890), so a bounded fail-open window is the safer default.""",
      Long.class, 60_000L),

  HA_PEER_ALLOWLIST_STICKY_TTL_MS("arcadedb.ha.peerAllowlistStickyTtlMs", SCOPE.SERVER,
      """
      How long in milliseconds the gRPC peer allowlist filter keeps the last successfully-resolved IPs of a peer host \
      when a later DNS re-resolution of that host fails. Bridges transient DNS outages and pod-IP churn so a peer that \
      resolved moments ago is not evicted from the allowlist by a momentary lookup failure. Set to 0 to disable \
      stickiness (drop a host from the allowlist as soon as it stops resolving).""",
      Long.class, 300_000L),

  HA_GRPC_MAX_CONNECTION_IDLE_MS("arcadedb.ha.grpcMaxConnectionIdleMs", SCOPE.SERVER,
      """
      How long in milliseconds an inbound Raft gRPC connection may carry no RPC before the server closes it with a \
      graceful GOAWAY. Ratis leaves the Raft listener with no server-side lifetime bound at all, so a connection \
      survives until the peer, the kernel or a network event drops it; that is what leaves the socket of a peer \
      removed from the allowlist connected after its reach has been revoked (issue #7316). The window is measured \
      from the moment the connection's last RPC finished, so it cannot reap the replication path: a leader's \
      AppendEntries to a follower is one long-lived stream, which keeps that follower's inbound connection busy \
      for as long as replication runs. What it does close are the quiet \
      connections - a revoked peer that has stopped talking, a follower's channel to a peer it only dials to \
      campaign, an idle Ratis admin/client channel - and a gRPC client answers the GOAWAY by reconnecting on its \
      next call. Values below one second are raised to one second by gRPC. Set to 0 to leave connections unbounded, \
      which is the behaviour before 26.10.1.""",
      Long.class, 300_000L),

  HA_GRPC_MAX_CONNECTION_AGE_MS("arcadedb.ha.grpcMaxConnectionAgeMs", SCOPE.SERVER,
      """
      How long in milliseconds an inbound Raft gRPC connection may live before the server closes it with a \
      graceful GOAWAY, whatever it is carrying. Unlike arcadedb.ha.grpcMaxConnectionIdleMs, which gRPC measures \
      from the moment the connection's last RPC finished, this timer is armed once when the connection is \
      established and fires on schedule, so it also closes a connection that is never idle. That is the case the \
      idle window cannot reach (issue #7339): every RPC opens and closes an HTTP/2 stream and pushes the idle \
      deadline forward by the whole window, including the RPCs a revoked peer gets PERMISSION_DENIED for, so a \
      removed peer that keeps campaigning - or a squatter keeping the connection busy on purpose - holds its \
      socket open indefinitely. \
      The price is that this recycles healthy connections on the same period: a leader's AppendEntries stream to \
      each follower is torn down at the end of arcadedb.ha.grpcMaxConnectionAgeGraceMs and re-established, once \
      per period per peer. Default is 0, which leaves connections unbounded in age and is the behaviour of every \
      release; a value below one second is raised to one second by gRPC, and gRPC applies a random +/-10% jitter \
      per connection, so the configured value is a centre rather than a deadline. Set it well above the Raft \
      election timeout of the cluster it runs on.""",
      Long.class, 0L),

  HA_GRPC_MAX_CONNECTION_AGE_GRACE_MS("arcadedb.ha.grpcMaxConnectionAgeGraceMs", SCOPE.SERVER,
      """
      How long in milliseconds the RPCs still running on a connection that reached \
      arcadedb.ha.grpcMaxConnectionAgeMs have to finish before the connection is closed underneath them. Read \
      only when that setting is non-zero. Set to 0 to cancel them at the age boundary instead. gRPC's own \
      default for this grace is infinite, which is not offered here: a leader's AppendEntries to a follower is \
      one long-lived stream that does not end on its own, so an infinite grace would stop the age bound from \
      bounding the very connection it exists for. A negative value is treated as 0, and a value of 1000 days or \
      more is read by gRPC itself as infinite, which puts the age bound back where it was.""",
      Long.class, 5_000L),

  HA_TLS_ENABLED("arcadedb.ha.tls.enabled", SCOPE.SERVER,
      """
      Negotiate TLS on the Raft gRPC transport, which carries AppendEntries, RequestVote and the Ratis \
      admin/client calls between the nodes of a cluster. When true, arcadedb.ha.tls.certChainFile, \
      arcadedb.ha.tls.privateKeyFile and arcadedb.ha.tls.trustCertCollectionFile must all name a readable PEM \
      file or the node refuses to start. Default is false so a development or test cluster still starts with \
      no configuration at all; the peer-address allowlist (arcadedb.ha.peerAllowlist.enabled) is IP-based and \
      is defeated by a spoofed source address or a compromised peer, so it is a best-effort default rather \
      than a substitute for TLS on an untrusted network. TLS on the gRPC port does not replace the \
      X-ArcadeDB-Cluster-Token check on the HTTP side channels (snapshot download, database verify).""",
      Boolean.class, false),

  HA_TLS_CERT_CHAIN_FILE("arcadedb.ha.tls.certChainFile", SCOPE.SERVER,
      """
      PEM file holding this node's Raft gRPC certificate followed by any intermediate CA certificates. The \
      certificate must carry a subject alternative name matching the address the other nodes use to dial this \
      node in arcadedb.ha.serverList (on Kubernetes, the pod's stable headless-service DNS name). Every node \
      both accepts and initiates Raft connections, so with arcadedb.ha.tls.mutualAuth=true this one \
      certificate is presented as the TLS server certificate AND as the client certificate: it needs BOTH the \
      serverAuth and clientAuth extended key usages. A CA that issues single-purpose certificates will \
      otherwise produce a handshake failure that the startup file checks cannot catch, because the file is \
      perfectly readable and merely the wrong kind of certificate. Required when arcadedb.ha.tls.enabled is \
      true.""",
      String.class, ""),

  HA_TLS_PRIVATE_KEY_FILE("arcadedb.ha.tls.privateKeyFile", SCOPE.SERVER,
      """
      PEM file holding the PKCS#8 private key that matches arcadedb.ha.tls.certChainFile. Required when \
      arcadedb.ha.tls.enabled is true.""",
      String.class, ""),

  HA_TLS_TRUST_CERT_COLLECTION_FILE("arcadedb.ha.tls.trustCertCollectionFile", SCOPE.SERVER,
      """
      PEM file holding the cluster CA certificate(s) that sign every node certificate. A peer presenting a \
      certificate this collection does not chain to is rejected during the TLS handshake, before any Raft \
      message is read. Required when arcadedb.ha.tls.enabled is true.""",
      String.class, ""),

  HA_TLS_MUTUAL_AUTH("arcadedb.ha.tls.mutualAuth", SCOPE.SERVER,
      """
      Require the dialling peer to present a client certificate signed by the CA collection in \
      arcadedb.ha.tls.trustCertCollectionFile, binding peer identity to the certificate rather than to a \
      source IP address. Set to false for server-only TLS, \
      which encrypts the traffic but leaves the Raft port open to any client that trusts the cluster CA - the \
      back door this setting exists to close. Turning it off does NOT make \
      arcadedb.ha.tls.trustCertCollectionFile optional: the dialling node still needs the cluster CA to \
      validate the certificate presented by the node it dials. Only meaningful when arcadedb.ha.tls.enabled \
      is true.""",
      Boolean.class, true),

  // POSTGRES
  POSTGRES_PORT("arcadedb.postgres.port", SCOPE.SERVER,
      "TCP/IP port number used for incoming connections for Postgres plugin. Specify a single port, a range `<from>-<to>` or a comma-separated list: the first free one is used. Read it as a string, since a range is not a number. Default is 5432",
      String.class, "5432"),

  POSTGRES_HOST("arcadedb.postgres.host", SCOPE.SERVER,
      "TCP/IP host name used for incoming connections for Postgres plugin. Default is '0.0.0.0'", String.class, "0.0.0.0"),

  POSTGRES_SSL("arcadedb.postgres.ssl", SCOPE.SERVER,
      "TLS mode for Postgres wire protocol connections, negotiated through the protocol's own SSLRequest handshake and using the shared SSL key/trust store settings (arcadedb.ssl.*): DISABLED (no TLS, default), OPTIONAL (TLS or plaintext, the client chooses: a client that falls back to plaintext sends its password in the clear), REQUIRED (TLS only, plaintext startup is refused; recommended once certificates are in place)",
      String.class, "DISABLED"),

  POSTGRES_DEBUG("arcadedb.postgres.debug", SCOPE.SERVER,
      "Enables the printing of Postgres protocol to the console. Default is false", Boolean.class, false),

  POSTGRES_LANGUAGES("arcadedb.postgres.languages", SCOPE.SERVER, """
      Comma-separated query languages a statement received through the Postgres wire protocol may select with a \
      leading {language} marker, as in '{cypher}MATCH (n) RETURN n'. The marker is only read as the first token of the \
      statement (leading whitespace and comments aside). A statement without a marker is SQL, which is always \
      permitted. A marker naming any other language, or one no query engine of this server answers, is refused. \
      Leave empty to accept SQL only. Default is 'sqlscript,cypher,opencypher,gremlin,graphql,mongo'""", String.class,
      "sqlscript,cypher,opencypher,gremlin,graphql,mongo"),

  POSTGRES_QUOTED_IDENTIFIERS("arcadedb.postgres.quotedIdentifiers", SCOPE.SERVER, """
      Interprets double-quoted tokens in SQL statements received through the Postgres wire protocol as identifiers, as \
      PostgreSQL and the SQL standard mandate, instead of as string literals. Set to false to restore the legacy \
      behaviour where a double-quoted token is a string literal. Default is true""", Boolean.class, true),

  POSTGRES_MAX_PARAM_SIZE("arcadedb.postgres.maxParamSize", SCOPE.SERVER,
      "Maximum size in bytes accepted on the Postgres wire protocol for a single bind-message parameter value and for the text of a single statement (Parse and simple Query messages). A parameter declaring a larger size is rejected before allocation, a statement text is read as its bytes arrive and refused once it passes the limit. A statement text of up to 32767 bytes is accepted whatever the value, as it was before the setting covered statements. Default is 16MB",
      Integer.class, 16 * 1024 * 1024),

  POSTGRES_QUERY_MAX_ROWS("arcadedb.postgres.queryMaxRows", SCOPE.SERVER, """
      Maximum number of rows the result of one statement is allowed to occupy server-side before the first row is \
      sent to a Postgres wire protocol client, on the simple-query ('Q') and the extended-query (Parse/Bind/\
      Describe/Execute) protocol alike. Postgres fixes the column set in the RowDescription that precedes every \
      DataRow, and a schemaless document can carry a property no earlier row had, so the server has to see the \
      whole result before it can announce it: on the extended protocol the portal's row limit bounds what each \
      Execute sends, not what the server holds. A statement whose result exceeds this limit is refused with an \
      error instead of risking an OutOfMemoryError; narrow it with a WHERE or LIMIT clause or raise the limit. \
      An extended-protocol SELECT whose columns are known before its first row - one that projects only declared \
      properties of its type, or one whose statement was already described to the client - is fetched from a live \
      cursor, each Execute reading only the rows it asks for, and is not subject to this limit. Its \
      arcadedb.command.timeout (or statement_timeout) runs from when the query starts to its last fetch, the time \
      the client takes between two fetches included. \
      0 means unlimited. Default is 1000000""", Integer.class, 1_000_000),

  // BOLT (Neo4j)
  BOLT_PORT("arcadedb.bolt.port", SCOPE.SERVER,
      "TCP/IP port number used for incoming connections for BOLT plugin. Default is 7687", Integer.class, 7687),

  BOLT_HOST("arcadedb.bolt.host", SCOPE.SERVER,
      "TCP/IP host name used for incoming connections for BOLT plugin. Default is '0.0.0.0'", String.class, "0.0.0.0"),

  BOLT_DEBUG("arcadedb.bolt.debug", SCOPE.SERVER,
      "Enables the printing of BOLT protocol to the console. Default is false", Boolean.class, false),

  BOLT_ROUTING_TTL("arcadedb.bolt.routing.ttl", SCOPE.SERVER,
      "Time-to-live (in seconds) for BOLT routing table entries. Default is 300 (5 minutes)", Long.class, 300L),

  BOLT_DEFAULT_DATABASE("arcadedb.bolt.defaultDatabase", SCOPE.SERVER,
      "Default database name for BOLT connections when not specified in connection string. If not set, uses the first available database", String.class, null),

  BOLT_MAX_CONNECTIONS("arcadedb.bolt.maxConnections", SCOPE.SERVER,
      "Maximum number of concurrent BOLT connections. 0 means unlimited. Default is 0", Integer.class, 0),

  BOLT_SSL("arcadedb.bolt.ssl", SCOPE.SERVER,
      "TLS mode for BOLT connections, using the shared SSL key/trust store settings (arcadedb.ssl.*). There is no in-band upgrade: the listener reads the first bytes of a connection and starts a direct TLS handshake when they are a TLS record header. DISABLED (no TLS, default), OPTIONAL (TLS and plaintext on the same port, detected per connection: a client that falls back to plaintext sends its LOGON credentials in the clear), REQUIRED (TLS only, a plaintext connection is closed; recommended once certificates are in place)",
      String.class, "DISABLED"),

  BOLT_WEBSOCKET_MAX_FRAME_SIZE("arcadedb.bolt.websocket.maxFrameSize", SCOPE.SERVER,
      "Maximum payload size in bytes accepted for a single BOLT WebSocket frame. Frames declaring a larger size are rejected before allocation, "
          + "since the length is read off the wire before authentication. The connection is closed after such a frame. Until the connection "
          + "has authenticated, frames above 2MB are rejected whatever this setting is. Default is 16MB",
      Integer.class, 16 * 1024 * 1024),

  // The three *_SIZE/*_LENGTH settings below are defense in depth at different layers of the same BOLT ingest
  // path, not redundant: BOLT_MAX_MESSAGE_SIZE bounds the whole reassembled message before it is even handed to
  // the PackStream decoder, while BOLT_PACKSTREAM_MAX_VALUE_LENGTH bounds one BYTES/STRING value within an
  // already-accepted message. They share the same 16MB default because a single field legitimately consuming
  // the entire message budget is a real (if unusual) case, not because the two checks are meant to be identical.

  BOLT_MAX_MESSAGE_SIZE("arcadedb.bolt.maxMessageSize", SCOPE.SERVER, """
      Maximum total size in bytes accepted for a single BOLT protocol message after chunk reassembly. BOLT frames \
      a message as a sequence of chunks terminated by a zero-length chunk; without a bound on the reassembled \
      total, a client that never sends the terminator grows the reassembly buffer unbounded, before the BOLT \
      handshake or authentication. A larger message is refused and the connection is closed. Until the connection \
      has authenticated, messages above 2MB are refused whatever this setting is. Default is 16MB""",
      Integer.class, 16 * 1024 * 1024),

  BOLT_PACKSTREAM_MAX_VALUE_LENGTH("arcadedb.bolt.packstream.maxValueLength", SCOPE.SERVER, """
      Maximum length in bytes accepted for a single PackStream BYTES/STRING value on the BOLT wire protocol. \
      A declared length above this bound, or larger than the bytes actually remaining in the message, is rejected \
      before allocation, since the length is read off the wire before authentication. Default is 16MB""",
      Integer.class, 16 * 1024 * 1024),

  BOLT_PACKSTREAM_MAX_ELEMENTS("arcadedb.bolt.packstream.maxElements", SCOPE.SERVER, """
      Maximum element/entry/field count accepted for a single PackStream list/map/structure declared size on the \
      BOLT wire protocol. Guards against a client-declared count (e.g. a handful of bytes claiming billions of \
      items) being trusted before any element is actually read. Default is 1048576""",
      Integer.class, 1_048_576),

  BOLT_PACKSTREAM_MAX_DEPTH("arcadedb.bolt.packstream.maxDepth", SCOPE.SERVER, """
      Maximum nesting depth accepted when decoding a PackStream value (list/map/structure) on the BOLT wire \
      protocol. The decoder builds nested containers on an explicit heap-allocated stack rather than JVM \
      recursion, so this bounds nesting complexity/memory rather than guarding against a stack overflow; \
      without it, an unauthenticated client could grow that stack unboundedly with a stream of nesting markers. \
      Default is 1000, generous for any real BOLT message.""",
      Integer.class, 1000),

  BOLT_MAX_OPEN_STREAMS("arcadedb.bolt.maxOpenStreams", SCOPE.SERVER, """
      Maximum number of result streams one BOLT connection may hold open at the same time. BOLT 4.0+ lets a client \
      open several streams inside a single explicit transaction, told apart by the qid a RUN returns, and each one \
      pins an engine result set (cursors, pages) for as long as that transaction lives - while nothing in the \
      protocol obliges the client to ever consume one. No real driver holds more than a handful open. \
      Default is 1024""",
      Integer.class, 1024),

  // gRPC
  GRPC_PORT("arcadedb.grpc.port", SCOPE.SERVER, """
      TCP/IP port number used for incoming connections for the gRPC plugin. Registered here, rather than read as a \
      bare key by the plugin alone, because HA has to know the port a peer's gRPC endpoint listens on to advertise a \
      dialable address for it (see the 'grpc' field of arcadedb.ha.serverList). Default is 50051""",
      Integer.class, 50051),

  // The remaining gRPC plugin keys are declared for the same reason GRPC_PORT is, and for a stronger one (issue #9316): a key
  // that is not a constant of this enum is reachable from -D only. The server configuration file drops it with a warning
  // (ContextConfiguration.fromJSON resolves every key through findByKey) and the environment-variable loop never asks for it,
  // so 'arcadedb.grpc.tls.enabled=true' written in either left a plaintext endpoint listening.
  GRPC_ENABLED("arcadedb.grpc.enabled", SCOPE.SERVER,
      "Whether the gRPC plugin starts. Default is true", Boolean.class, true),

  GRPC_HOST("arcadedb.grpc.host", SCOPE.SERVER,
      "Host name or address the gRPC plugin binds to. Default is '0.0.0.0'. Applies to the standard server only: the xDS server (mode 'xds' or 'both') has no host setting and listens on every interface", String.class, "0.0.0.0"),

  GRPC_MODE("arcadedb.grpc.mode", SCOPE.SERVER,
      "gRPC server mode: 'standard', 'xds' or 'both'. Default is 'standard'", String.class, "standard"),

  GRPC_XDS_PORT("arcadedb.grpc.xds.port", SCOPE.SERVER,
      "TCP/IP port number used by the xDS gRPC server when the mode is 'xds' or 'both'. Default is 50052", Integer.class, 50052),

  GRPC_TLS_ENABLED("arcadedb.grpc.tls.enabled", SCOPE.SERVER, """
      When true, the gRPC endpoint accepts only TLS connections, using the certificate and key set by \
      arcadedb.grpc.tls.cert and arcadedb.grpc.tls.key. The plugin refuses to start, instead of falling back to cleartext, \
      when either is missing or unreadable. Only true and false are accepted. Default is false""",
      Boolean.class, false),

  GRPC_TLS_CERT("arcadedb.grpc.tls.cert", SCOPE.SERVER,
      "Path of the PEM certificate chain served by the gRPC endpoint when arcadedb.grpc.tls.enabled is true", String.class, null),

  GRPC_TLS_KEY("arcadedb.grpc.tls.key", SCOPE.SERVER,
      "Path of the PEM private key served by the gRPC endpoint when arcadedb.grpc.tls.enabled is true", String.class, null),

  GRPC_TLS_CLIENT_AUTH("arcadedb.grpc.tls.clientAuth", SCOPE.SERVER, """
      Whether the TLS gRPC endpoint asks connecting clients for a certificate (mutual TLS): 'NONE' never asks, 'OPTIONAL' \
      asks and verifies a certificate the client presents but also accepts a client that presents none, 'REQUIRE' refuses \
      the handshake of a client without a certificate chaining to arcadedb.grpc.tls.trustCertificate. Applies to the \
      standard and the xDS server. Any value other than 'NONE' needs arcadedb.grpc.tls.enabled=true and \
      arcadedb.grpc.tls.trustCertificate, otherwise the plugin refuses to start. The client certificate secures the \
      transport only: the user name and password are still required. Default is 'NONE'""",
      String.class, "NONE"),

  GRPC_TLS_TRUST_CERTIFICATE("arcadedb.grpc.tls.trustCertificate", SCOPE.SERVER, """
      Path of the PEM bundle of CA certificates a client certificate must chain to when arcadedb.grpc.tls.clientAuth is \
      'OPTIONAL' or 'REQUIRE'""", String.class, null),

  GRPC_MAX_MESSAGE_SIZE("arcadedb.grpc.maxMessageSize", SCOPE.SERVER,
      "Maximum gRPC message size, in megabytes (minimum 1): the largest message the server accepts, and the largest result it "
          + "encodes into one response, streamed batch or materialized result (a larger one fails with RESOURCE_EXHAUSTED). "
          + "Default is 100", Integer.class, 100),

  GRPC_MAX_METADATA_SIZE("arcadedb.grpc.maxMetadataSize", SCOPE.SERVER,
      "Maximum inbound gRPC metadata (headers) size, in kilobytes (minimum 1). Default is 16", Integer.class, 16),

  GRPC_MAX_CONCURRENT_CALLS_PER_CONNECTION("arcadedb.grpc.maxConcurrentCallsPerConnection", SCOPE.SERVER, """
      Maximum number of gRPC calls one connection may have open at the same time, each stream counting as one call until it \
      ends. The server announces it when the connection opens, and a client with more to do keeps the rest waiting on its side \
      until one ends, rather than have them refused, so it matters to an application that sends all its calls over one channel. \
      Read when the server starts. A non-positive value disables the bound. Default is 1000""", Integer.class, 1000),

  GRPC_MAX_CONCURRENT_TRANSACTIONS("arcadedb.grpc.maxConcurrentTransactions", SCOPE.SERVER,
      "Maximum number of gRPC transactions open at the same time, the one an InsertStream or InsertBidirectional call holds "
          + "counting as one. A non-positive value disables the bound. Default is 1000",
      Integer.class, 1000),

  GRPC_MAX_CONCURRENT_TRANSACTIONS_PER_PRINCIPAL("arcadedb.grpc.maxConcurrentTransactionsPerPrincipal", SCOPE.SERVER,
      "Maximum number of gRPC transactions one user may have open at the same time, the one an InsertStream or "
          + "InsertBidirectional call holds counting as one. A non-positive value disables the bound. Default is 100", Integer.class, 100),

  GRPC_REFLECTION_ENABLED("arcadedb.grpc.reflection.enabled", SCOPE.SERVER,
      "Whether the gRPC server reflection service is exposed. Default is true", Boolean.class, true),

  GRPC_HEALTH_ENABLED("arcadedb.grpc.health.enabled", SCOPE.SERVER,
      "Whether the standard gRPC health service is exposed. Default is true", Boolean.class, true),

  GRPC_COMPRESSION_ENABLED("arcadedb.grpc.compression.enabled", SCOPE.SERVER,
      "Whether the gRPC endpoint supports message compression: when false it refuses compressed requests and never compresses a"
          + " response, whatever arcadedb.grpc.compression.force says. Default is true", Boolean.class, true),

  GRPC_COMPRESSION_FORCE("arcadedb.grpc.compression.force", SCOPE.SERVER,
      "Whether the gRPC endpoint compresses every response to a client that accepts the codec. Ignored, with a warning, when"
          + " arcadedb.grpc.compression.enabled is false. Default is false", Boolean.class, false),

  GRPC_COMPRESSION_TYPE("arcadedb.grpc.compression.type", SCOPE.SERVER,
      "Compression algorithm used when arcadedb.grpc.compression.force is true. Default is 'gzip'", String.class, "gzip"),

  GRPC_TX_MAX_IDLE_MS("arcadedb.grpc.tx.maxIdleMs", SCOPE.SERVER,
      "Milliseconds a gRPC transaction may sit idle before the reaper rolls it back. An InsertStream or InsertBidirectional call "
          + "that holds a transaction and receives nothing for that long is ended. Default is 300000 (5 minutes)", Long.class,
      300_000L),

  GRPC_TX_MAX_AGE_MS("arcadedb.grpc.tx.maxAgeMs", SCOPE.SERVER,
      "Maximum age in milliseconds of a gRPC transaction, busy or not, before the reaper rolls it back. 0 disables the bound. "
          + "Default is 0", Long.class, 0L),

  GRPC_TX_REAPER_PERIOD_MS("arcadedb.grpc.tx.reaperPeriodMs", SCOPE.SERVER,
      "Milliseconds between two runs of the gRPC idle-transaction reaper. Default is 30000", Long.class, 30_000L),

  // REDIS
  REDIS_PORT("arcadedb.redis.port", SCOPE.SERVER,
      "TCP/IP port number used for incoming connections for Redis plugin. Default is 6379", Integer.class, 6379),

  REDIS_HOST("arcadedb.redis.host", SCOPE.SERVER,
      "TCP/IP host name used for incoming connections for Redis plugin. Default is '0.0.0.0'", String.class, "0.0.0.0"),

  REDIS_DEFAULT_DATABASE("arcadedb.redis.defaultDatabase", SCOPE.SERVER,
      "Default database name for Redis protocol connections. If set, RAM commands (SET, GET, etc.) will use this database's globalVariables. Empty means no default (requires SELECT command or key prefix)", String.class, ""),

  REDIS_TLS("arcadedb.redis.tls", SCOPE.SERVER,
      "When true, the Redis wire-protocol listener accepts only TLS connections, using the shared SSL key/trust store settings (arcadedb.ssl.*). The AUTH credentials are then encrypted in transit. Default is false",
      Boolean.class, false),

  REDIS_MAX_MULTIBULK_DEPTH("arcadedb.redis.maxMultiBulkDepth", SCOPE.SERVER, """
      Maximum nesting depth of a RESP array accepted by the Redis wire-protocol listener. A RESP array element can \
      itself be an array, and the parser recurses once per nesting level, so an unbounded value lets an \
      unauthenticated client overflow the connection thread's JVM stack with a few tens of KB of input. Default is \
      32, generous for any real command.""",
      Integer.class, 32),

  REDIS_MAX_MULTIBULK_LENGTH("arcadedb.redis.maxMultiBulkLength", SCOPE.SERVER, """
      Maximum number of elements accepted in a single RESP array by the Redis wire-protocol listener, matching \
      Redis' own hard limit on multibulk requests. Guards against a client-declared array length (e.g. \
      *2000000000\\r\\n) starting a parse loop with billions of iterations. A connection that has not authenticated yet is \
      held to 10 elements at most, the bound Redis applies, whatever this setting says. Default is 1048576.""",
      Integer.class, 1_048_576),

  REDIS_MAX_BULK_LENGTH("arcadedb.redis.maxBulkLength", SCOPE.SERVER, """
      Maximum length in bytes accepted for a single RESP bulk string ($) by the Redis wire-protocol listener, \
      matching Redis' own proto-max-bulk-len. Without a bound, a client-declared length (e.g. $2000000000\\r\\n) \
      can tie up a connection thread indefinitely by trickling bytes, or grow the parse buffer unbounded if the \
      declared bytes are actually sent. A connection that has not authenticated yet is held to 16384 bytes at most, the \
      bound Redis applies, whatever this setting says. Default is 536870912 (512MB).""",
      Integer.class, 536_870_912),

  // MONGO
  MONGO_PORT("arcadedb.mongo.port", SCOPE.SERVER,
      "TCP/IP port number used for incoming connections for Mongo plugin. Default is 27017", Integer.class, 27017),

  MONGO_HOST("arcadedb.mongo.host", SCOPE.SERVER,
      "TCP/IP host name used for incoming connections for Mongo plugin. Default is '0.0.0.0'", String.class, "0.0.0.0"),

  GAV_USE_WHEN_STALE("arcadedb.gavUseWhenStale", SCOPE.DATABASE,
      """
      When true, the query planner uses stale Graph Analytical Views (GAV/CSR) for traversals instead of falling back to OLTP. \
      Stale data is faster but may not reflect the latest committed changes""", Boolean.class, false),

  GAV_COMMIT_ORDER_MAX_WAIT("arcadedb.gavCommitOrderMaxWait", SCOPE.DATABASE,
      """
      Milliseconds a commit on a SYNCHRONOUS or ASYNCHRONOUS Graph Analytical View (GAV/CSR) waits, after it is durable, for the \
      commits ahead of it to reach the view, so that its own change is in the view (or counted as pending) when commit() \
      returns. The changes always reach the view in the order the transactions committed; this only bounds the wait. A \
      transaction that never reports (its thread died between its commit point and its callback) costs the commits behind \
      it one such wait, logged as a WARNING, and is then skipped. 0 does not wait: commit() may return before its change \
      is in the view""", Long.class, 30_000L),

  GAV_RESTORE_AWAIT_TIMEOUT("arcadedb.gavRestoreAwaitTimeout", SCOPE.DATABASE,
      """
      Milliseconds database open() blocks waiting for Graph Analytical Views (GAV/CSR) restored from persisted \
      definitions to reach READY before returning. 0 (default) does not wait: when no persisted CSR plausibly \
      applies, the full rebuild is still triggered immediately in the background, but open() returns before it \
      completes and queries issued right after run unaccelerated until it does; when a persisted CSR does plausibly \
      apply (see arcadedb.gavPersistCsr), nothing is even started at open() time as of v26.9.1 - it is deferred to \
      whichever query touches the view first, so the fast path costs nothing for a session that never queries it. \
      A positive value here forces the wait either way, trading a slower open() for the restored/rebuilt view being \
      usable by the query that triggered the reopen""",
      Long.class, 0L),

  GAV_ALGO_RESTORE_AWAIT_TIMEOUT("arcadedb.gavAlgoRestoreAwaitTimeout", SCOPE.DATABASE,
      """
      Milliseconds a whole-graph algorithm (algo.wcc, algo.pagerank, algo.bfs and the other algo.* procedures) waits for a \
      Graph Analytical View (GAV/CSR) whose deferred restore from disk is still in flight, so the first call after a \
      database reopen runs on the restored view instead of scanning every record. The wait ends early when the restore \
      finishes, and it also ends when the command's own timeout expires. A view that is only rebuilding after a commit is \
      never waited for. 0 does not wait: the call takes the record path, as it did before this setting existed. A command \
      without a timeout of its own (see arcadedb.command.timeout) can block for this whole budget when a restore never \
      ends, for example while it is stuck waiting for a build permit behind another large build, so lower it if such \
      commands must answer quickly. The default of 60 seconds suits a restore or rebuild that is much cheaper than the \
      record-by-record scan it replaces; raise it for databases large enough that the scan would take many minutes. \
      This is separate from arcadedb.gavRestoreAwaitTimeout, which makes database open() itself block (default 0 = do \
      not block)""",
      Long.class, 60_000L),

  GAV_QUERY_RESTORE_AWAIT_TIMEOUT("arcadedb.gavQueryRestoreAwaitTimeout", SCOPE.DATABASE,
      """
      Milliseconds a query waits, while it is planned or starts, for a Graph Analytical View (GAV/CSR) whose deferred \
      restore from disk is still in flight, so the first count push-down, MATCH, shortest path or other graph function \
      after a database reopen runs on the restored view instead of reading every record. This covers every caller that \
      looks a view up (the SQL and OpenCypher planners and their push-down steps, and the SQL graph functions); the \
      algo.* procedures have their own budget (arcadedb.gavAlgoRestoreAwaitTimeout). The wait ends early when the \
      restore finishes, and it applies only to a view that covers the request: a view that is only rebuilding after a \
      commit is never waited for. 0 does not wait: the call takes the record path, as it did before this setting \
      existed (a ready view that follows a restoring one is still used). The wait is not tied to the command timeout of the \
      query (the lookup has no command to ask), only a thread interrupt ends it early, so keep it small. The default of \
      5 seconds suits a persisted CSR, which restores much faster than the record-by-record read it replaces""",
      Long.class, 5_000L),

  GAV_PERSIST_CSR("arcadedb.gavPersistCsr", SCOPE.DATABASE,
      """
      When true (default), a Graph Analytical View (GAV/CSR) that is READY (with no pending overlay changes) when \
      the database closes cleanly writes its CSR to disk alongside a freshness certificate (the database's last \
      committed transaction id at build time). If nothing was committed to the database between that close and the \
      next open, the certificate still matches and the persisted CSR is reused as-is instead of being rebuilt by a \
      full graph scan (issue #6583). Any commit in between invalidates the certificate and falls back to the \
      previous behavior: an async rebuild triggered on open. Set to false to disable persisting the CSR file \
      (e.g. to avoid its disk footprint or the extra write at close)""",
      Boolean.class, true),

  GAV_BUILD_RELEASES_PAGES("arcadedb.gavBuildReleasesPages", SCOPE.DATABASE,
      """
      When true (default), the pages a Graph Analytical View build reads from disk leave the page cache when the build \
      ends, unless another reader used them meanwhile: the view answers what they hold, so keeping them would hold the \
      graph twice, and the page cache is on the heap (arcadedb.maxPageRAM, a quarter of it by default). While the \
      build runs they are the first pages evicted, so a build does not push the pages queries are using out of the \
      cache either. Pages the cache held before the build stay. Set to false to keep the pages a build read, for a \
      workload that reads the same records through the record API right after (issue #11011)""",
      Boolean.class, true),

  GAV_CCH_MAX_ARCS_PER_EDGE("arcadedb.gavCchMaxArcsPerEdge", SCOPE.DATABASE,
      """
      Upper bound on the size of a Customizable Contraction Hierarchy (CCH) attached to a Graph Analytical View, as \
      supergraph arcs (edges plus shortcuts) per edge of the routed graph. Road, logistics and utility networks need a \
      small multiple of their edge count; graphs without small separators (social graphs, graphs with supernodes) need \
      far more, and building them would exhaust the heap. A hierarchy that would exceed the bound is not built: the \
      view reports it as UNSUITABLE and shortest-path queries keep answering through bidirectional Dijkstra. Graphs \
      small enough to need fewer than 100,000 arcs are always accepted. Each arc costs about 52 bytes of heap \
      (topology plus the directed metric) and 20 more once undirected (BOTH) queries are served too, so the worst \
      case at the default is about 830 bytes, or 1.2 KB, per routed edge""",
      Integer.class, 16),

  GAV_AUTO_CREATE("arcadedb.gavAutoCreate", SCOPE.DATABASE,
      """
      When true, opening a database that has no Graph Analytical View (GAV/CSR) of its own builds one automatically, named \
      '_auto', so traversals, counts and the algo.* procedures are accelerated without a CREATE GRAPH ANALYTICAL VIEW. Only \
      a small graph gets one: it must hold at least one edge, at most arcadedb.gavAutoCreateMaxEdges edges, and its \
      estimated view must fit in arcadedb.gavAutoCreateMaxHeapPercent of the heap. The view covers every vertex and edge \
      type, copies no property (topology only), and is kept up to date on every commit (SYNCHRONOUS). Its definition is \
      not stored in the schema: the decision is taken again at every open, so the view (and its persisted CSR file) goes \
      away once the graph has grown past the limits or the setting is turned off, and a database with a view created by \
      hand never gets one. For the same reason DROP GRAPH ANALYTICAL VIEW _auto frees it only until the next open: turn \
      the setting off for the database to keep it without one. \
      Like any view, it is persisted on a clean close and reused on the next open when nothing was committed in between \
      (see arcadedb.gavPersistCsr). The size and memory are checked when the database opens, not while it grows. A \
      database that keeps ingesting edges pays for keeping the view up to date (the overlay, and a background rebuild \
      every 10,000 changed edges), so leave the setting off for write-heavy loads (issue #11439)""",
      Boolean.class, false),

  GAV_AUTO_CREATE_MAX_EDGES("arcadedb.gavAutoCreateMaxEdges", SCOPE.DATABASE,
      """
      Largest graph, as its number of edges (every edge type counted), that gets an automatic Graph Analytical View when \
      arcadedb.gavAutoCreate is on. Checked when the database opens. Lightweight edges have no record and are not counted""",
      Long.class, 1_000_000L),

  GAV_AUTO_CREATE_MAX_HEAP_PERCENT("arcadedb.gavAutoCreateMaxHeapPercent", SCOPE.DATABASE,
      """
      Memory budget of an automatic Graph Analytical View (arcadedb.gavAutoCreate), as a percentage of the maximum heap. \
      When the view estimated from the vertex and edge counts at open (about 8 bytes per edge, plus 16 bytes per vertex \
      and 8 more per vertex and edge type) does not fit, no view is built. Checked when the database opens""",
      Integer.class, 10),
  ;

  /**
   * Place holder for the "undefined" value of setting.
   */
  private final Object nullValue = new Object();

  private final        String                   key;
  private final        Object                   defValue;
  private final        Class<?>                 type;
  private final        SCOPE                    scope;
  private final        Callable<Object, Object> callback;
  private final        Callable<Object, Object> callbackIfNoSet;
  private volatile     Object                   value          = nullValue;
  private volatile     boolean                  explicitlySet  = false;
  private final        String                   description;
  private final        Boolean                  canChangeAtRuntime;
  private final        boolean                  hidden;
  /**
   * The values this setting accepts, or {@code null} when it accepts anything its type can read.
   * <p>
   * <b>Entries must be LOWERCASE.</b> Every check against this set - {@link #setValue(Object)} and
   * {@link #checkAllowed(Object)} - compares {@code value.toString().toLowerCase(Locale.ENGLISH)}, and
   * {@link #coerce(Object)} normalises a {@code String} setting's value to the entry it matches, so a set built
   * with mixed case would refuse every value including the ones it names. The convention holds for all of them
   * today ({@code SERVER_MODE}'s modes, {@code integerRangeAsStrings}' digit strings); it is stated here because
   * nothing enforces it and the failure is total and silent-looking.
   */
  private final        Set<Object>              allowed;
  /**
   * The smallest value a numeric setting accepts, or {@code null} when it has no floor. A supplier because a floor is DERIVED from
   * what the setting sizes (a bucket page from its slot table, issue #10876), and is read only when a value is checked: resolving
   * it here would load that class while this enum is still initializing.
   */
  private final        IntSupplier              minimum;
  private final        IntSupplier              maximum;
  public final static  String                   PREFIX = "arcadedb.";
  // Issue #7281: set for the duration of readConfiguration(), so DUMP_CONFIG_AT_STARTUP's callback can tell a
  // startup pass that has not finished applying the other settings from a later write it can dump straight away.
  // Left without an initializer on purpose: an enum's constants are constructed before any static field
  // initializer runs, and these two have to read as false from the very first callback. Not volatile: every read
  // and every write happens inside readConfiguration() or dumpConfigurationOrDefer(), both synchronized on this
  // class, which already carries the happens-before edge.
  private static boolean                        readingConfiguration;
  private static boolean                        dumpPending;
  // Issue #10446: the settings written since the startup pass began, so the pass can tell a value an earlier setting's
  // callback chose (the profile's) from the compiled-in default. Only non-null while readConfiguration() runs, and
  // created there rather than here for the reason above.
  private static Set<GlobalConfiguration>       assignedDuringPass;

  public enum SCOPE {JVM, SERVER, DATABASE}

  /**
   * Every setting by its lower-cased key, so {@link #findByKey(String)} is a hash lookup.
   * <p>
   * It used to be a linear scan of {@code values()} - which clones the ~400-element enum array on every call -
   * comparing each key with {@code equalsIgnoreCase}. That is the lookup {@code ContextConfiguration.fromJSON}
   * performs once per key it loads and every write into an overlay performs once, so it sat on the server's
   * startup path and on every settings command. Built here, after the constants and before
   * {@link #readConfiguration()}, which is itself a caller.
   */
  private static final Map<String, GlobalConfiguration> BY_KEY;

  /**
   * The key a setting was declared with before it was renamed (issue #10599), so a deployment that found the old spelling does not
   * lose its value on upgrade. A setting's key has to name the setting, because the key is the only handle a user has: the old
   * {@code arcadedb.server.httpsIoThreads} named the HTTP server's IO threads after the HTTPS-only setting declared above it.
   * <p>
   * The former key is read from a system property or an environment variable when the current one is absent, resolved by
   * {@link #findByKey(String)} for every route that names a setting by its key (the server configuration file, the settings
   * commands), and reported once. Never use it for a new setting: a key that was never declared needs no alias.
   * <p>
   * Built in the static block, before {@link #readConfiguration()}, which is itself a reader.
   */
  private static final Map<GlobalConfiguration, String> FORMER_KEYS;

  /** {@link #FORMER_KEYS} the other way round, by the lower-cased former key. */
  private static final Map<String, GlobalConfiguration> BY_FORMER_KEY;

  /** The former keys already reported, so each is reported once however many routes resolve it. */
  private static final Set<String> FORMER_KEYS_REPORTED;

  static {
    final Map<String, GlobalConfiguration> byKey = new HashMap<>(values().length * 2);
    for (final GlobalConfiguration v : values())
      byKey.put(v.key.toLowerCase(Locale.ENGLISH), v);
    BY_KEY = Collections.unmodifiableMap(byKey);

    final Map<GlobalConfiguration, String> formerKeys = new EnumMap<>(GlobalConfiguration.class);
    formerKeys.put(SERVER_HTTP_IO_THREADS, "arcadedb.server.httpsIoThreads");
    FORMER_KEYS = Collections.unmodifiableMap(formerKeys);

    final Map<String, GlobalConfiguration> byFormerKey = new HashMap<>();
    for (final Map.Entry<GlobalConfiguration, String> former : formerKeys.entrySet())
      byFormerKey.put(former.getValue().toLowerCase(Locale.ENGLISH), former.getKey());
    BY_FORMER_KEY = Collections.unmodifiableMap(byFormerKey);

    FORMER_KEYS_REPORTED = ConcurrentHashMap.newKeySet();

    readConfiguration();
  }

  GlobalConfiguration(final String iKey, final SCOPE scope, final String iDescription, final Class<?> iType,
                      final Object iDefValue) {
    this(iKey, scope, iDescription, iType, iDefValue, null, null, null);
  }

  GlobalConfiguration(final String iKey, final SCOPE scope, final String iDescription, final Class<?> iType, final Object iDefValue,
                      final Set<Object> allowed) {
    this(iKey, scope, iDescription, iType, iDefValue, null, null, allowed);
  }

  GlobalConfiguration(final String iKey, final SCOPE scope, final String iDescription, final Class<?> iType, final Object iDefValue,
                      final Callable<Object, Object> callback) {
    this(iKey, scope, iDescription, iType, iDefValue, callback, null, null);
  }

  GlobalConfiguration(final String iKey, final SCOPE scope, final String iDescription, final Class<?> iType, final Object iDefValue,
                      final Callable<Object, Object> callback, final Callable<Object, Object> callbackIfNoSet) {
    this(iKey, scope, iDescription, iType, iDefValue, callback, callbackIfNoSet, null);
  }

  GlobalConfiguration(final String iKey, final SCOPE scope, final String iDescription, final Class<?> iType, final Object iDefValue,
                      final IntSupplier minimum) {
    this(iKey, scope, iDescription, iType, iDefValue, null, null, null, minimum);
  }

  /** A setting with a floor, a ceiling or both: {@code null} for the side that has none. */
  GlobalConfiguration(final String iKey, final SCOPE scope, final String iDescription, final Class<?> iType, final Object iDefValue,
                      final IntSupplier minimum, final IntSupplier maximum) {
    this(iKey, scope, iDescription, iType, iDefValue, null, null, null, minimum, maximum);
  }

  GlobalConfiguration(final String iKey, final SCOPE scope, final String iDescription, final Class<?> iType, final Object iDefValue,
                      final Callable<Object, Object> callback, final Callable<Object, Object> callbackIfNoSet, final Set<Object> allowed) {
    this(iKey, scope, iDescription, iType, iDefValue, callback, callbackIfNoSet, allowed, null);
  }

  GlobalConfiguration(final String iKey, final SCOPE scope, final String iDescription, final Class<?> iType, final Object iDefValue,
                      final Callable<Object, Object> callback, final Callable<Object, Object> callbackIfNoSet, final Set<Object> allowed,
                      final IntSupplier minimum) {
    this(iKey, scope, iDescription, iType, iDefValue, callback, callbackIfNoSet, allowed, minimum, null);
  }

  GlobalConfiguration(final String iKey, final SCOPE scope, final String iDescription, final Class<?> iType, final Object iDefValue,
                      final Callable<Object, Object> callback, final Callable<Object, Object> callbackIfNoSet, final Set<Object> allowed,
                      final IntSupplier minimum, final IntSupplier maximum) {
    this.key = iKey;
    this.scope = scope;
    this.description = iDescription;
    this.defValue = iDefValue;
    this.type = iType;
    this.canChangeAtRuntime = true;
    this.hidden = false;
    this.callback = callback;
    this.callbackIfNoSet = callbackIfNoSet;
    this.allowed = allowed;
    this.minimum = minimum;
    this.maximum = maximum;
  }

  /**
   * Reset all the configurations to the default values.
   */
  public static void resetAll() {
    for (final GlobalConfiguration v : values())
      v.reset();
  }

  /**
   * Reset the configuration to the default value.
   */
  public void reset() {
    Object newValue = callbackIfNoSet != null ? callbackIfNoSet.call(null) : defValue;

    // COERCE THE DEFAULT FIRST. Issue #7163: every other path hands the callback a value of the setting's declared
    // type - setValue coerces, and so does applyContextValue - but this one handed it the RAW defValue, and a
    // default written as a bare integer literal for a Long setting is an Integer. Both callbacks that cast
    // (arcadedb.maxPageRAM's heap clamp and arcadedb.dumpMetricsEvery) therefore died of ClassCastException on
    // every resetAll(), which invokeCallback logged as SEVERE and swallowed: the clamp had not run since.
    try {
      newValue = coerce(newValue);
    } catch (final Exception e) {
      if (LogManager.instance() != null)
        LogManager.instance().log(this, Level.WARNING, "Default value %s of property %s is not a %s", e, newValue, key,
            type.getSimpleName());
    }

    explicitlySet = false;

    // Symmetry with setValue: a callback is a side effect that has to follow the value, or a reset would report the
    // default while whatever the callback drives stays on the value that was just discarded (issue #7121).
    value = invokeCallback(newValue);
  }

  /**
   * Runs this setting's callback for {@code newValue} and returns what it makes of it. Shared by
   * {@link #setValue(Object)}, {@link #reset()} and {@link #applyContextValue(Object)} so the three cannot drift -
   * which is exactly how {@code SERVER_LOG_FORMAT}'s set and reset paths came apart (issue #7121). A callback that
   * throws is logged and swallowed: it is a side effect attached to a setting, never a reason to fail the write.
   */
  private Object invokeCallback(final Object newValue) {
    if (callback == null)
      return newValue;
    try {
      return callback.call(newValue);
    } catch (final Exception e) {
      if (LogManager.instance() != null)
        LogManager.instance().log(this, Level.SEVERE, "Error on applying property %s=%s", e, key, newValue);
      return newValue;
    }
  }

  /**
   * Whether this setting declares a {@code callback} - the side effect {@link #applyContextValue(Object)} runs
   * for a value written into an overlay.
   * <p>
   * Exists for the test that pins WHICH settings that hook reaches. Widening it beyond SCOPE.SERVER (issue
   * #7163) means a callback added to any non-JVM setting from now on fires on every channel that setting's
   * scope advertises, which is the point - but it is also a decision worth making deliberately rather than
   * discovering, so the list is asserted rather than remembered.
   */
  boolean hasCallback() {
    return callback != null;
  }

  /**
   * Applies this setting to a value written into a {@link ContextConfiguration} overlay rather than into this enum,
   * and returns what the overlay must store for it.
   * <p>
   * A SCOPE.SERVER setting is authoritative in the SERVER's own overlay, and a SCOPE.DATABASE one in the
   * DATABASE's; both overlays are plain maps written without ever touching this enum - the server configuration
   * file and a database's saved configuration ({@code fromJSON}), the {@code SET SERVER SETTING} and
   * {@code ALTER DATABASE} admin commands, the MCP {@code set_server_setting} tool. A setting whose effect is a
   * SIDE EFFECT rather than a value someone later reads was therefore stored and never applied through any of the
   * channels its SCOPE advertises (issue #7121 for the server settings, issue #7163 for the database ones).
   * <p>
   * The result of the callback is the value to store, exactly as on {@link #setValue(Object)}'s path, so a
   * callback that NORMALISES its argument - {@code MAX_PAGE_RAM} clamps a page cache larger than 80% of the heap -
   * normalises it on every channel rather than only on the enum's own. That is what removes the divergence the
   * earlier "the callback must return its argument unchanged" contract could only ask people to remember: one
   * input now produces one stored value wherever it is written.
   * <p>
   * SCOPE.JVM is deliberately excluded. Such a setting is process-wide by definition and is not what any overlay
   * holds, so an overlay is not a channel for it - and running its side effect from one would let a write scoped
   * to a single database ({@code ALTER DATABASE} reaches any declared key) reconfigure the whole JVM, which
   * {@code arcadedb.profile} would do wholesale.
   * <p>
   * The callback is handed a COERCED value, as {@link #setValue(Object)} hands it one, so a callback that expects
   * the setting's declared type (a {@code Boolean}, an {@code Integer}) is not silently given the raw {@code String}
   * a configuration file or an admin command carried. A value this setting cannot coerce is passed through as-is
   * rather than failing the write: refusing here would leave the side effect and the stored value disagreeing.
   * <p>
   * A setting with NO callback returns its argument untouched and is not coerced here: the overlay stores what it
   * was given, which is what keeps a Class-typed setting persisted by its name rather than as a {@code Class} a
   * JSON document cannot hold. Coercion for those runs at the boundaries instead - {@code coerceFromAdminCommand}
   * on the way in, {@code getValueAs*} and {@code BinarySerializer} on the way out.
   *
   * @return the value the overlay must store: {@code newValue} unchanged when this setting declares no callback
   */
  Object applyContextValue(final Object newValue) {
    if (callback == null || scope == SCOPE.JVM)
      return newValue;

    Object coerced;
    try {
      coerced = coerce(newValue);
    } catch (final Exception e) {
      // Logged, not swallowed silently: the callback is about to be handed a value of a type it may not expect, and
      // the failure it then throws would otherwise point at the callback instead of at the value that caused it.
      if (LogManager.instance() != null)
        LogManager.instance()
            .log(this, Level.WARNING, "Value %s for property %s could not be coerced to %s; the setting's side effect "
                + "runs with the raw value", e, newValue, key, type.getSimpleName());
      coerced = newValue;
    }
    return invokeCallback(coerced);
  }

  /**
   * Builds the set of allowed values for an integer option constrained to the inclusive range {@code [fromInclusive, toInclusive]}. The values are stored as
   * strings because {@link #setValue(Object)} validates against {@code value.toString()}.
   * <p>
   * Returned IMMUTABLE, like the {@code Set.of(...)} allow-lists every other constrained setting declares. These are
   * fields of a JVM-wide enum singleton, so a mutable one is a way to widen or empty a setting's allow-list for the
   * rest of the process - which is exactly the enforcement {@link #coerceFromAdminCommand(Object)} centralises.
   */
  private static Set<Object> integerRangeAsStrings(final int fromInclusive, final int toInclusive) {
    final Set<Object> set = new HashSet<>();
    for (int i = fromInclusive; i <= toInclusive; i++)
      set.add(Integer.toString(i));
    return Set.copyOf(set);
  }

  public static void dumpConfiguration(final PrintStream out) {
    out.print("ARCADEDB ");
    out.print(Constants.getRawVersion());
    out.println(" configuration:");

    String lastSection = "";
    for (final GlobalConfiguration v : Arrays.stream(values()).sorted(Comparator.comparing(Enum::name)).toList()) {
      final String section = v.key.substring(0, v.key.indexOf('.'));

      if (!lastSection.equals(section)) {
        out.print("- ");
        out.println(section.toUpperCase(Locale.ENGLISH));
        lastSection = section;
      }
      out.print("  + ");
      out.print(v.key);
      out.print(" = ");
      // Redaction is publishableValue's, the single rule the settings reports already publish under
      // (GET /api/v1/server, the MCP get_server_settings tool, SELECT FROM schema:database). isHidden() alone
      // masks a setting that IS a secret and says nothing about one that CONTAINS a secret, so the credentials
      // embedded in arcadedb.server.defaultDatabases were printed here in clear by an operator who turned
      // arcadedb.dumpConfigAtStartup on to record what the server booted with (issue #8038).
      // The "<hidden>" spelling a wholly hidden setting has always printed is kept, rather than publishableValue's
      // "*****": this dump is read by people, not parsed, and nothing gains from renaming it here.
      out.println(v.isHidden() ? "<hidden>" : String.valueOf(v.publishableValue(v.getValue())));
    }
    out.flush();
  }

  /**
   * Applies a {@code {"configuration": {...}}} document to this enum's own values.
   * <p>
   * The same document shape {@link ContextConfiguration#fromJSON(String)} reads, and since issue #7296 the same
   * strict parse: it used {@link #setValue(Object)} directly, whose {@code Boolean} arm is
   * {@code Boolean.parseBoolean}, so a {@code "yes"} written here became {@code false} without a word - the exact
   * defect #7222 and #7262 fixed on every other channel, left standing on this one because its only caller today
   * is a test. Wiring it up later would have reintroduced it silently, which is the reason to close it now rather
   * than to note it.
   * <p>
   * A value that cannot be read is REPORTED and the setting left at what it held, as on every other
   * configuration-source path: this is a document, so one unreadable entry must not discard the rest of it, and
   * throwing from here would also be reachable from a static initializer through {@link #setValue(Object)}'s
   * callbacks.
   */
  public static void fromJSON(final String input) {
    if (input == null)
      return;

    final JSONObject json = new JSONObject(input);
    final JSONObject cfg = json.getJSONObject("configuration");
    for (final String k : cfg.keySet()) {
      final GlobalConfiguration cfgEntry = findByKey(GlobalConfiguration.PREFIX + k);
      if (cfgEntry != null)
        cfgEntry.setValueFromConfigurationSource(cfg.get(k), "configuration JSON document");
    }
  }

  public static String toJSON() {
    final JSONObject json = new JSONObject();

    final JSONObject cfg = new JSONObject();
    json.put("configuration", cfg);

    for (final GlobalConfiguration k : values()) {
      Object v = (Object) k.getValue();
      if (v instanceof Class<?> class1)
        v = class1.getName();
      cfg.put(k.key.substring(PREFIX.length()), v);
    }

    return json.toString();
  }

  /**
   * Find the OGlobalConfiguration instance by the key. Key is case insensitive.
   *
   * @param iKey Key to find. It's case insensitive.
   * @return OGlobalConfiguration instance if found, otherwise null
   */
  /**
   * The form a setting's value takes outside this process: in a JSON document, in the result row of an admin
   * command, in an API response.
   * <p>
   * Issue #7163: only a {@code Class}-typed setting differs from its own value, and it differs everywhere -
   * {@code Class.toString()} is {@code "class java.util.Date"}, which is neither what was written nor anything a
   * reader can write back. Its NAME is, and is what {@code coerce} reads. One method rather than the three
   * copies the three externalising sites would otherwise each need.
   */
  public static Object externalizeValue(final Object value) {
    return value instanceof Class<?> clazz ? clazz.getName() : value;
  }

  public static GlobalConfiguration findByKey(final String iKey) {
    // Lowercased BEFORE the prefix test, not after: the lookup is case-insensitive, so the test for the prefix
    // that makes a key already-qualified has to be too. Otherwise "ARCADEDB.HA.TLS.MUTUALAUTH" was read as an
    // unqualified name and looked up as "arcadedb.arcadedb.ha.tls.mutualauth", which resolves to nothing while
    // every other spelling of the same key resolves (issue #7297).
    String key = iKey.toLowerCase(Locale.ENGLISH);
    if (!key.startsWith(PREFIX))
      key = PREFIX + key;
    final GlobalConfiguration setting = BY_KEY.get(key);
    if (setting != null)
      return setting;

    // the key a setting was renamed from (issue #10599) still names it
    final GlobalConfiguration renamed = BY_FORMER_KEY.get(key);
    if (renamed != null)
      reportFormerKey(renamed);
    return renamed;
  }

  /**
   * Says once that {@code setting} is being named by the key it was renamed from (issue #10599).
   */
  private static void reportFormerKey(final GlobalConfiguration setting) {
    final String formerKey = FORMER_KEYS.get(setting);
    // the logger first: a key marked reported while no logger was up would never be reported
    final LogManager logManager = LogManager.instance();
    if (logManager != null && FORMER_KEYS_REPORTED.add(formerKey))
      logManager.log(setting, Level.WARNING, "The setting '%s' was renamed '%s': the old name is still read, switch to the new one",
          formerKey, setting.key);
  }

  /**
   * The key this setting was declared with before it was renamed (issue #10599), or {@code null} when it never was.
   */
  public String getFormerKey() {
    return FORMER_KEYS.get(this);
  }

  /**
   * A value the process supplied for a setting: the key that carried it, which is the former key when the setting was given under
   * the spelling it was renamed from, and whether it came from an environment variable rather than a system property.
   */
  public record ProcessSuppliedValue(String key, String value, boolean fromEnvironment) {
  }

  /**
   * The value the process supplies for this setting through a system property or an environment variable, looked up the way
   * {@link #readConfiguration()} applies it: the current key (property, then variable), then the key the setting was renamed from,
   * only when the current one carries nothing (issue #10599).
   * <p>
   * The one answer to "did the operator give this setting on the command line or in the environment, and under which spelling"
   * (issue #10738): a reader that asked with the current key alone filed a value given under the former key as one the server
   * computed, while {@link #readConfiguration()} had applied it.
   *
   * @param systemProperties the system property of a key, {@code System::getProperty} outside a test
   * @param environment      the environment variable of a key, {@code System::getenv} outside a test
   *
   * @return the value and the key that carried it, or {@code null} when no key of the setting carries one
   */
  public ProcessSuppliedValue processSuppliedValue(final Function<String, String> systemProperties,
      final Function<String, String> environment) {
    final ProcessSuppliedValue current = processSuppliedValue(key, systemProperties, environment);
    if (current != null)
      return current;
    final String formerKey = FORMER_KEYS.get(this);
    return formerKey != null ? processSuppliedValue(formerKey, systemProperties, environment) : null;
  }

  private static ProcessSuppliedValue processSuppliedValue(final String key, final Function<String, String> systemProperties,
      final Function<String, String> environment) {
    final String property = systemProperties.apply(key);
    if (property != null)
      return new ProcessSuppliedValue(key, property, false);
    final String variable = environment.apply(key);
    return variable != null ? new ProcessSuppliedValue(key, variable, true) : null;
  }

  /**
   * Uncompressed payload, in bytes, a producer may pack into one replicated Raft entry (64 MB), whatever the
   * configured caps say: every node has to materialize the entry in full to apply it, so the LZ4 compression on the
   * wire is no bound (issue #5933). The ha-raft codec enforces it ({@code RaftLogEntryCodec.MAX_ENTRY_BYTES}), and
   * engine code that sizes its own replicated commits reads it from here, so the two cannot drift (issue #8905).
   */
  public static final int MAX_REPLICATED_UNCOMPRESSED_ENTRY_BYTES = 64 * 1024 * 1024;

  /**
   * Bytes kept free, in every replicated Raft entry, for what Ratis wraps around the payload before the entry is
   * measured against the appender byte limit and the gRPC frame cap: the term and the index (up to 10 bytes each), the
   * client id (16 bytes), the call id (up to 10 bytes), the entry type and the length prefixes. That is about 65 bytes
   * in the worst case; the reserve is deliberately generous because it is subtracted from a limit of megabytes, so
   * over-reserving costs nothing worth counting, while a payload measured against the bare limit comes out above it once
   * wrapped and is rejected by the log (issue #4743).
   */
  public static final int REPLICATED_ENTRY_FRAMING_BYTES = 1024;

  /**
   * The largest payload, in bytes, that fits a transport limit of {@code limit} bytes once Ratis has wrapped it in a log
   * entry: the limit less {@link #REPLICATED_ENTRY_FRAMING_BYTES}. A limit too small to spare the whole reserve gives up
   * half of itself instead, so a deliberately tiny limit still leaves room for a payload.
   */
  public static long replicatedPayloadLimit(final long limit) {
    return limit - Math.min(REPLICATED_ENTRY_FRAMING_BYTES, Math.max(0L, limit) / 2);
  }

  /**
   * Maximum size, in bytes, of the PAYLOAD of a SINGLE replicated Raft log entry: the smaller of
   * {@link #HA_GRPC_MESSAGE_SIZE_MAX} and {@link #HA_APPEND_BUFFER_SIZE}, less the
   * {@link #REPLICATED_ENTRY_FRAMING_BYTES} Ratis adds around the payload.
   * <p>
   * Issue #4743: the gRPC frame cap is NOT the effective ceiling. Ratis also enforces the appender
   * buffer byte limit per entry, and rejects an entry above it with a {@code StateMachineException}
   * whose {@code leaderShouldStepDown()} is {@code true} - so the LEADER STEPS DOWN, the caller retries
   * the same oversized entry against the next leader and topples it too, and the cluster churns
   * elections while the write never lands. Since the appender default (4MB) is far below the gRPC
   * default (128MB), in practice the appender limit is what binds.
   * <p>
   * Ratis measures the WRAPPED entry, not the payload, so a payload equal to the bare limit is already
   * above it; the framing reserve is what keeps a payload at this value inside both limits.
   * <p>
   * Every component that produces or projects the size of a replicated entry must measure itself
   * against this value, not against either knob alone.
   */
  public static long maxReplicatedRaftEntrySize(final ContextConfiguration configuration) {
    final long grpcMessageSizeMax = configuration.getValueAsLong(HA_GRPC_MESSAGE_SIZE_MAX);
    final long appendBufferSize = FileUtils.getSizeAsNumber(configuration.getValueAsString(HA_APPEND_BUFFER_SIZE));
    return replicatedPayloadLimit(Math.min(grpcMessageSizeMax, appendBufferSize));
  }

  /**
   * Bytes reserved, per replicated sealed-store slice, for everything that is not the slice payload: the entry
   * header, the type and file names, the offsets, the two CRCs and the compression framing. Deliberately generous -
   * it is subtracted from a multi-megabyte budget, so over-reserving costs a fraction of one slice, while
   * under-reserving produces an entry above the Raft ceiling, which makes the leader step down (issue #4743).
   */
  public static final int REPLICATED_SEALED_CHUNK_FRAMING_BYTES = 4 * 1024;

  /**
   * How many entries one sealed store may be sliced into. It bounds the burst a single compaction can put through
   * the Raft pipeline: every slice is its own quorum round trip, taken sequentially.
   * <p>
   * WHAT THAT BURST ACTUALLY BLOCKS, because it is not the database write lock and an earlier revision of this
   * javadoc said it was. The slicing loop in {@code RaftReplicatedDatabase.runWithCompactionReplication} runs
   * AFTER the compaction callback has returned, so neither {@code TimeSeriesShard.compactionLock} nor the
   * per-shard lock {@code TimeSeriesEngine.runSealedMaintenanceReplicated} takes is still held - both are
   * released inside the callback. What stays open for the whole burst is the FileManager RECORDING SESSION, and
   * its cost falls on other commits on the LEADER: each one calls {@code waitForActiveRecordingSession()} before
   * dispatching its TX_ENTRY (issue #4083 ordering), which polls until the session ends and then gives up after
   * {@link #HA_QUORUM_TIMEOUT}. So a long burst degrades leader commit latency up to that timeout and then lets
   * commits through on the racy path - it does not stall them for the burst's full duration, and it does not
   * touch reads or follower traffic at all.
   * <p>
   * At the stock settings this bound is slack, not binding: the per-entry ceiling is
   * min({@link #HA_TS_MAX_SEALED_INLINE_SIZE}, min({@link #HA_GRPC_MESSAGE_SIZE_MAX},
   * {@link #HA_APPEND_BUFFER_SIZE})) = 32MB, so ~68 slices already reach the ~2GB ceiling and nothing can ask for
   * 512. Reaching this constant at all takes a deliberately lowered append buffer. The ~2GB ceiling itself comes
   * from the {@link Integer#MAX_VALUE} clamp in {@link #maxReplicatedSealedStoreSize} - where
   * {@code TimeSeriesSealedStore.readWholeSealedFile} stops, since the leader materializes the file as one array -
   * NOT from this constant times the cap, which at the stock 32MB would be ~16GB.
   */
  public static final int MAX_REPLICATED_SEALED_CHUNKS = 512;

  /**
   * How many bytes of sealed-store payload one replicated entry may carry (issue #4416): the configured
   * {@link #HA_TS_MAX_SEALED_INLINE_SIZE}, clamped down to the real per-entry ceiling and less the framing.
   * <p>
   * Zero when the configured cap is so small that the framing alone does not fit - a slice cannot be built at
   * all then, which is why {@link #maxReplicatedSealedStoreSize} falls back to the per-entry cap in that case and
   * the shard keeps being skipped exactly as it was before slicing existed.
   */
  public static long replicatedSealedChunkBudget(final ContextConfiguration configuration) {
    final long perEntry = maxReplicatedSealedEntrySize(configuration);
    // The 1/128 is what the FRAMING constant cannot cover: a slice is LZ4-compressed for the wire, and sealed
    // blocks are ALREADY compressed by their own columnar codecs, so the "compressed" slice can come out LARGER
    // than the raw one - by up to n/255 + 16 bytes in the worst case. A fixed reserve is the wrong shape for that,
    // because the overflow grows with the slice while the reserve does not: at a 4MB entry cap the expansion alone
    // is ~16KB, four times the framing. Reserving a proportion keeps the encoded slice under the cap at every cap.
    return Math.max(0L, perEntry - REPLICATED_SEALED_CHUNK_FRAMING_BYTES - perEntry / 128);
  }

  /**
   * The most sealed-store content one replicated entry may carry: the configured cap, never above what the
   * transport accepts.
   */
  public static long maxReplicatedSealedEntrySize(final ContextConfiguration configuration) {
    return Math.min(configuration.getValueAsLong(HA_TS_MAX_SEALED_INLINE_SIZE),
        maxReplicatedRaftEntrySize(configuration));
  }

  /**
   * The largest TimeSeries sealed store a replicated shard may hold (issue #4416): what fits one entry, or - when
   * the cap leaves room for a slice - {@link #MAX_REPLICATED_SEALED_CHUNKS} slices of
   * {@link #replicatedSealedChunkBudget}. A shard whose projected sealed store exceeds this is not compacted, so
   * its samples stay in the fully replicated mutable bucket: correct, but uncompressed and unbounded, which is the
   * state issue #4416 exists to push further away rather than to remove outright.
   * <p>
   * The {@code max} is what keeps a deliberately tiny cap behaving as it always did: a store that FITS one entry
   * ships in one entry whether or not anything could be sliced.
   * <p>
   * Clamped to {@link Integer#MAX_VALUE} because the leader reads the whole sealed file into one byte array before
   * slicing it. Removing that clamp means streaming the file instead, which is a separate change.
   */
  public static long maxReplicatedSealedStoreSize(final ContextConfiguration configuration) {
    final long perEntry = maxReplicatedSealedEntrySize(configuration);
    // Saturating rather than wrapping. It cannot currently change an answer - a budget large enough to overflow
    // this product needs a per-entry cap of ~18 petabytes, and THAT alone is already far above the
    // Integer.MAX_VALUE clamp below, which is what the max() then returns either way - but a ceiling that is
    // correct only because two unrelated bounds happen to cover for each other is one edit away from not being.
    final long budget = replicatedSealedChunkBudget(configuration);
    final long sliced = budget >= Long.MAX_VALUE / MAX_REPLICATED_SEALED_CHUNKS
        ? Long.MAX_VALUE
        : budget * MAX_REPLICATED_SEALED_CHUNKS;
    return Math.min(Integer.MAX_VALUE, Math.max(perEntry, sliced));
  }

  /**
   * The decoded-column budget of ONE TimeSeries sealed store, in bytes (issue #8179).
   * <p>
   * {@link #TIMESERIES_DECODED_BLOCK_CACHE_RAM} is declared in megabytes and scoped to the database, so the
   * conversion lives here rather than at the one production call site: a setting read straight off the enum would
   * ignore a per-database override, which is what {@code SCOPE.DATABASE} promises to honour.
   *
   * @param configuration the database's configuration, or {@code null} for the JVM-wide value - which is what a
   *                      caller holding no database has to settle for
   */
  public static long decodedBlockCacheBytes(final ContextConfiguration configuration) {
    final long megabytes = configuration != null
        ? configuration.getValueAsLong(TIMESERIES_DECODED_BLOCK_CACHE_RAM)
        : TIMESERIES_DECODED_BLOCK_CACHE_RAM.getValueAsLong();
    // Saturating, so a budget declared in megabytes that would overflow bytes disables nothing and caps instead.
    return megabytes >= Long.MAX_VALUE / (1024L * 1024L) ? Long.MAX_VALUE : Math.max(0L, megabytes) * 1024L * 1024L;
  }

  /**
   * Changes the configuration values in one shot by passing a Map of values. Keys can be the Java ENUM names, the string
   * representation of configuration values, or the key a setting was renamed from (issue #10599)
   */
  public static void setConfiguration(final Map<String, Object> iConfig) {
    for (final Map.Entry<String, Object> config : iConfig.entrySet()) {
      for (final GlobalConfiguration v : values()) {
        if (BinaryComparator.equalsString(v.getKey(), config.getKey())) {
          v.setValue(config.getValue());
          break;
        } else if (BinaryComparator.equalsString(v.name(), config.getKey())) {
          v.setValue(config.getValue());
          break;
        }

        final String formerKey = FORMER_KEYS.get(v);
        if (formerKey != null && BinaryComparator.equalsString(formerKey, config.getKey())) {
          // the current key wins when both are given, whatever the order of the map, as in readConfiguration()
          if (iConfig.containsKey(v.getKey()) || iConfig.containsKey(v.name()))
            break;
          reportFormerKey(v);
          v.setValue(config.getValue());
          break;
        }
      }
    }
  }

  /**
   * Assign configuration values by reading system properties and environment variables.
   * <p>
   * Both go through {@link #setValueFromConfigurationSource(Object, String)} rather than {@link #setValue(Object)},
   * so a value the setting's type cannot read is reported and dropped instead of being coerced into whatever the
   * type's permissive parse makes of it - which for a {@code Boolean} was {@code false}, for every input (#7222).
   */
  public static synchronized void readConfiguration() {
    // Synchronized because the pass has state that spans it: readingConfiguration/dumpPending are JVM-wide, so two
    // interleaved passes could clear the flag while the other is still walking values() and dump mid-pass - the very
    // thing #7281 fixed. Today the only callers are this class's static initializer (single-threaded by class-init
    // semantics) and tests, but a future "reload configuration" entry point must not have to rediscover that.
    readingConfiguration = true;
    assignedDuringPass = EnumSet.noneOf(GlobalConfiguration.class);
    try {
      for (final GlobalConfiguration config : values()) {
        // the key the setting was renamed from (issue #10599) is read only where the current one carries nothing
        final ProcessSuppliedValue supplied = config.processSuppliedValue(System::getProperty, System::getenv);
        if (supplied == null) {
          config.applyConfigurationSource(null, "environment variable");
          continue;
        }
        if (!supplied.key().equals(config.key))
          reportFormerKey(config);
        config.applyConfigurationSource(supplied.value(), supplied.fromEnvironment() ? "environment variable" : "system property");
      }
    } finally {
      readingConfiguration = false;
      assignedDuringPass = null;
    }

    // Issue #7281: the dump describes the configuration this pass PRODUCED. Firing it from the callback, as the
    // first constant of the enum, described the one the pass started from.
    if (dumpPending) {
      dumpPending = false;
      dumpConfigurationToLog();
    }
  }

  /**
   * Dumps the configuration now, or marks it to be dumped by {@link #readConfiguration()} when that pass is the
   * caller: mid-pass, every setting declared after {@code DUMP_CONFIG_AT_STARTUP} still holds its compiled-in
   * default, so a dump taken there describes a configuration that never existed (issue #7281).
   */
  private static synchronized void dumpConfigurationOrDefer() {
    // Synchronized on the same monitor as readConfiguration(), so "is a pass in flight?" is decided against a pass
    // that cannot start or finish while the question is being asked. It is reentrant for the callback's own caller
    // (readConfiguration already holds it), and a write from another thread waits for the in-flight pass and then
    // dumps the configuration that pass produced, rather than racing it.
    //
    // "A write" here means a direct GlobalConfiguration.setValue()/reset() on this setting, which is the only way
    // its callback runs: the ContextConfiguration overlay channels - a server configuration file, SET SERVER
    // SETTING, the MCP set_server_setting tool - reach applyContextValue, which returns early for anything that is
    // not SCOPE.SERVER, and this setting is SCOPE.JVM. That predates #7281 and is unchanged by it.
    if (readingConfiguration)
      dumpPending = true;
    else
      dumpConfigurationToLog();
  }

  /**
   * Writes {@link #dumpConfiguration(PrintStream)} to the log, or to stdout when the log is not up yet. A failure
   * to print the configuration must never take the process down: this runs from a static initializer, where a throw
   * becomes an {@code ExceptionInInitializerError}.
   */
  private static void dumpConfigurationToLog() {
    try {
      final ByteArrayOutputStream buffer = new ByteArrayOutputStream();
      dumpConfiguration(new PrintStream(buffer));
      if (LogManager.instance() != null)
        LogManager.instance().log(buffer, Level.WARNING, new String(buffer.toByteArray()));
      else
        System.out.println(new String(buffer.toByteArray()));

      buffer.close();
    } catch (IOException e) {
      System.out.println("Error on printing initial configuration to log (error=" + e + ")");
    }
  }

  /**
   * Applies one setting's system property or environment variable, or its absence, as {@link #readConfiguration()}
   * does. Split out so the composition below is reachable from a test: what it does with a value it cannot read is
   * not visible from either half alone.
   * <p>
   * A REFUSED value takes the same branch as an ABSENT one, which is the only reading of "keep the default" that is
   * true for every setting: a setting with a {@code callbackIfNoSet} has no compiled-in default worth having, it has
   * one it computes. {@code QUERY_MAX_RANGE_SIZE} scales its cap with the JVM heap that way, and its
   * {@code defValue} is the unbounded-heap figure - so leaving a refused value to fall through to {@code defValue}
   * would RAISE the cap on a small-heap JVM, which for a setting that exists to bound the memory one query can ask
   * for is the wrong direction. A typo must not do that.
   *
   * @param prop   the raw text the property or variable carried, or {@code null} when neither was set
   * @param source what to name as its origin when reporting a value that cannot be read
   */
  void applyConfigurationSource(final String prop, final String source) {
    if ((prop == null || !setValueFromConfigurationSource(prop, source)) && callbackIfNoSet != null
        && !assignedEarlierInPass())
      setValue(callbackIfNoSet.call(null));
  }

  /**
   * Issue #10446: whether an earlier setting of the startup pass already chose this one's value. The profile does, for
   * the settings it lists, and they come after {@code PROFILE} in the enum: without this the computed default of
   * {@code arcadedb.maxPageRAM} (a quarter of the heap) overwrote the profile's 16 MB under {@code -Darcadedb.profile=low-ram}.
   * The precedence is an explicit property or variable, then the profile, then the computed default. The first needs no
   * test here, since a value that was read is applied after the profile and so replaces it.
   */
  private boolean assignedEarlierInPass() {
    final Set<GlobalConfiguration> assigned = assignedDuringPass;
    return readingConfiguration && assigned != null && assigned.contains(this);
  }

  /**
   * Stores a value that arrived from the PROCESS's own configuration - a system property or an environment variable
   * - applying the strict parse of {@link #coerceFromAdminCommand(Object)} but REPORTING what it cannot read
   * instead of throwing, so the setting is dropped rather than the engine.
   * <p>
   * Issue #7222. {@code arcadedb.serverMetrics.prometheus.requireAuthentication} is documented as parsed strictly
   * "so a typo cannot silently publish the endpoint unauthenticated", and that held on the administrative writers
   * and not here: this path used {@link #setValue(Object)}, whose {@code Boolean} arm is
   * {@code Boolean.parseBoolean} and therefore maps {@code yes}, {@code 1}, {@code on} and every typo to
   * {@code false} without a word. The value then reached the plugin ALREADY a {@code Boolean}, where the strict
   * guard is skipped because the text that produced it is gone - so {@code requireAuthentication=yes} published
   * {@code /prometheus} unauthenticated while the operator believed they had turned the protection on. A
   * Kubernetes deployment configures exactly through this path.
   * <p>
   * A refusal leaves the setting exactly as it was, which from {@link #readConfiguration()} is its compiled-in
   * DEFAULT. Reading an unparseable boolean as {@code true} instead would fail closed for this one setting and flip
   * every setting whose safe side is the other one; refusing to guess is the property that holds for all of them,
   * and it is what makes this one fail closed, its default being {@code true}. {@link #isChanged()} stays
   * {@code false} too, because nothing was chosen.
   * <p>
   * This cannot throw: {@link #readConfiguration()} runs inside this class's static initializer, where an exception
   * becomes an {@code ExceptionInInitializerError} that takes the whole engine down over one mistyped variable.
   * That is the constraint {@link #coerce(Object)} was left permissive for, and the reason the strictness lives in
   * a separate method here rather than in {@code coerce} itself.
   *
   * @param iValue the value to store, typically the raw text of the property or variable
   * @param source what to name as its origin when reporting a value that cannot be read
   *
   * @return {@code true} when the value was stored, {@code false} when it was refused and the default kept
   */
  public boolean setValueFromConfigurationSource(final Object iValue, final String source) {
    final Object coerced = coerceFromConfigurationSource(iValue, source);
    if (coerced == null && iValue != null)
      return false;

    try {
      setValue(coerced);
      return true;
    } catch (final Exception e) {
      // setValue can still refuse what coerce accepted - the allow-list check lives there, and it THROWS. This
      // method cannot: it runs from readConfiguration() inside this class's static initializer, where an escaping
      // exception becomes an ExceptionInInitializerError that takes the whole engine down over one mistyped
      // variable. setValue has already rolled the setting back to what it was, so reporting and returning false
      // is the same "keep the default" outcome a refused coercion gets.
      report(iValue, source, e);
      return false;
    }
  }

  /**
   * The value to parse for one that arrived from a configuration source: the ceiling, with a warning, for a setting that caps
   * such a value instead of ignoring it and keeping the default, otherwise {@code iValue} as it is.
   */
  private Object capToMaximumOnLoad(final Object iValue, final String source) {
    if (iValue == null || (this != ASYNC_WORKER_THREADS && this != ASYNC_OPERATIONS_QUEUE_SIZE))
      return iValue;

    if (coerce(iValue) instanceof Number number && number.longValue() > maximum.getAsInt()) {
      LogManager.instance().log(this, Level.WARNING, "Setting '%s=%s' from %s is above its maximum: using %s", null, key, iValue,
          source, maximum.getAsInt());
      return maximum.getAsInt();
    }
    return iValue;
  }

  /**
   * Applies the strict parse of {@link #coerceFromAdminCommand(Object)} to a value that arrived from a
   * CONFIGURATION SOURCE - a system property, an environment variable, or the server configuration file - but
   * REPORTS what it cannot read instead of throwing, returning {@code null} to say the value was refused.
   * <p>
   * Split out of {@link #setValueFromConfigurationSource(Object, String)} for issue #7262, so the server
   * configuration file can share the parse and the message without also sharing the store: that path is the
   * {@code SCOPE.SERVER} overlay ({@link ContextConfiguration#fromJSON(String)}), not this enum, and writing the
   * value here would make the two disagree for every setting the file mentions.
   * <p>
   * Neither caller may throw. This one runs inside this class's static initializer, where an exception becomes an
   * {@code ExceptionInInitializerError} that takes the engine down over one mistyped variable; the other runs while
   * a server reads its configuration file, where it would do the same to the server. A refused value therefore
   * leaves the setting exactly where it was - the compiled-in default from {@link #readConfiguration()}, and
   * whatever the overlay already held from {@code fromJSON}.
   *
   * <p>
   * Public since issue #7296 so a component OUTSIDE this package that reads raw configuration text itself can
   * apply the same parse instead of writing its own: {@code RaftHAServer.resolvePersistStorage} read
   * {@code arcadedb.ha.raftPersistStorage} straight off {@code System.getProperty} with
   * {@code Boolean.parseBoolean}, which turned {@code yes} - an operator AFFIRMING that the Raft log must
   * survive a restart - into {@code false}, i.e. into wiping it. That is the read side of the same defect
   * #7222 fixed on the write side.
   *
   * @param iValue the value to coerce, typically the raw text a property, variable or configuration file carried
   * @param source what to name as its origin when reporting a value that cannot be read
   *
   * @return the coerced value, or {@code null} when it was refused (and when {@code iValue} itself is {@code null})
   */
  public Object coerceFromConfigurationSource(final Object iValue, final String source) {
    try {
      // The allow-list check that used to be made here moved INTO coerceFromAdminCommand for issue #7296, so
      // every writer through that entry point gets it rather than this one alone. Nothing is lost here: this
      // path still refuses exactly what it refused before, it just no longer owns the rule.
      return coerceFromAdminCommand(capToMaximumOnLoad(iValue, source));
    } catch (final Exception e) {
      report(iValue, source, e);
      return null;
    }
  }

  /**
   * Refuses a value outside this setting's declared {@code allowed} set. Shared by BOTH writers -
   * {@link #setValue(Object)} and {@link #coerceFromAdminCommand(Object)}, which every writer of raw external
   * text goes through - so the two cannot come to disagree about what is allowed, or report it differently when
   * they refuse. It was on {@code coerceFromConfigurationSource} rather than on the strict entry point until
   * issue #7296, which left the administrative writers without it.
   * <p>
   * {@link #coerce(Object)} converts a value to the setting's TYPE and stops there, so a {@code String} setting with
   * an allow-list accepted anything that was a string. That was invisible while the only writer of raw external
   * text was {@link #setValue(Object)}, which checks the set itself - but the overlay writers
   * ({@link ContextConfiguration#fromJSON(String)} and {@code SET SERVER SETTING}) never touch the enum, so
   * {@code "arcadedb.server.mode": "staging"} in a server configuration file was stored verbatim. Every reader then
   * compared it against {@code "production"}, found it different, and served the deployment the DEVELOPMENT
   * behaviour - Studio included. Same shape as #7262, same permissive direction.
   */
  private void checkAllowed(final Object coerced) {
    if (allowed != null && coerced != null && !allowed.contains(coerced.toString().toLowerCase(Locale.ENGLISH)))
      throw new IllegalArgumentException(
          "Global setting '" + key + "=" + coerced + "' is not valid. Allowed values are " + allowed);
    // a share: NaN, a negative or a share above 1 would silently mean "absolute budget only" or "patch without bound"
    if (this == COLUMNAR_PATCH_BUDGET_RATIO && coerced instanceof Double share && !(share >= 0d && share <= 1d))
      throw new IllegalArgumentException("Global setting '" + key + "=" + coerced + "' is not valid. Allowed values are between 0 and 1");
    // The floor is checked by the same two writers for the same reason (issue #10876): `ALTER DATABASE` stored a bucket page size no
    // bucket could write a record into, and the refusal came at the first insert into a type created afterwards
    if (minimum != null && coerced instanceof Number number && number.longValue() < minimum.getAsInt())
      throw new IllegalArgumentException(
          "Global setting '" + key + "=" + coerced + "' is not valid. Minimum is " + minimum.getAsInt());
    // The ceiling of a setting whose value is a size or a count the engine allocates for or loops over: a value past it is not a
    // choice, it is a database that cannot be opened (a stored arcadedb.txWalFiles of 2147483647 failed every later open with an
    // OutOfMemoryError) or a type that cannot be created
    if (maximum != null && coerced instanceof Number number && number.longValue() > maximum.getAsInt())
      throw new IllegalArgumentException(
          "Global setting '" + key + "=" + coerced + "' is not valid. Maximum is " + maximum.getAsInt());
  }

  /** The smallest value this setting accepts, or {@code null} when it has no floor. */
  public Integer getMinimum() {
    return minimum != null ? minimum.getAsInt() : null;
  }

  /** The largest value this setting accepts, or {@code null} when it has no ceiling. */
  public Integer getMaximum() {
    return maximum != null ? maximum.getAsInt() : null;
  }

  /**
   * Reports a value this setting could not take, naming where it came from and what is being kept instead. Shared
   * by every non-throwing writer so a refusal reads the same whether it came from a system property, an
   * environment variable or the server configuration file.
   */
  private void report(final Object iValue, final String source, final Exception e) {
    if (LogManager.instance() != null)
      LogManager.instance().log(this, Level.WARNING, "Invalid value %s for setting '%s' of type %s set as %s: %s. Keeping %s",
          redactIfHidden(iValue), key, type.getSimpleName(), source,
          // The cause is redacted along with the value: its message quotes the value back.
          isHidden() ? "not a valid " + type.getSimpleName() : e.getMessage(), redactIfHidden(getValue()));
  }

  /**
   * How a value of this setting may be written into a log. The rejected TEXT is what makes the message above
   * actionable - "'yes' is not a boolean" is the whole point of reporting it - but it is text an operator typed, so
   * a {@link #isHidden() hidden} setting reports only that there was one. Same rule {@link #dumpConfiguration} is
   * already under for the values it prints.
   * <p>
   * No hidden setting is currently of a type that can fail to coerce - they are all {@code String}, which accepts
   * anything - so this does not redact anything today. It is here so the first hidden setting that is not a
   * {@code String} does not have to notice.
   */
  String redactIfHidden(final Object value) {
    return isHidden() ? "<hidden>" : "'" + value + "'";
  }

  public <T> T getValue() {
    //noinspection unchecked
    return (T) (value != nullValue && value != null ? value : defValue);
  }

  /**
   * Resolves this {@code SCOPE.DATABASE} setting's value against {@code database}'s per-database overrides,
   * falling back to the compiled-in default when {@code database} is {@code null}. Several call sites read a
   * {@code SCOPE.DATABASE} setting (e.g. {@code arcadedb.command.regexTimeout}) from code that isn't guaranteed
   * a bound database - a standalone SQL function or operator that tests, or a future caller, may invoke directly
   * with a {@code null}/disconnected database - and repeating the same null-safe fallback at each of those call
   * sites risks drifting out of sync; this centralizes it.
   *
   * @param database the database to resolve a per-database override from, or {@code null} to use the default
   *
   * @return the resolved value as a {@code long}
   */
  public long getValueAsLong(final Database database) {
    return (database != null ? database.getConfiguration() : new ContextConfiguration()).getValueAsLong(this);
  }

  /**
   * @return {@literal true} if configuration was changed from default value and {@literal false} otherwise.
   */
  public boolean isChanged() {
    return explicitlySet;
  }

  /**
   * @return Value of configuration parameter stored as enumeration if such one exists.
   * @throws ClassCastException       if stored value can not be casted and parsed from string to passed in enumeration class.
   * @throws IllegalArgumentException if value associated with configuration parameter is a string bug can not be converted to
   *                                  instance of passed in enumeration class.
   */
  public <T extends Enum<T>> T getValueAsEnum(final Class<T> enumType) {
    final Object value = getValue();

    if (value == null)
      return null;

    if (enumType.isAssignableFrom(value.getClass())) {
      return enumType.cast(value);
    } else if (value instanceof String) {
      final String presentation = value.toString();
      return Enum.valueOf(enumType, presentation);
    } else {
      throw new ClassCastException("Value " + value + " can not be cast to enumeration " + enumType.getSimpleName());
    }
  }

  /**
   * The conversion {@link #coerce(Object)} performs, but STRICT about a {@code Boolean} setting: a text value that is
   * neither {@code true} nor {@code false} is refused instead of silently reading as {@code false}.
   * <p>
   * Issue #7124: {@code coerce} cannot be tightened, and its own javadoc says why - it runs inside this class's
   * static initializer over every system property and environment variable, so a boolean typo would become an
   * {@code ExceptionInInitializerError} that takes the engine down instead of the setting. That leniency is safe for
   * a value the process configured itself with, and unsafe for one an administrator just typed: {@code SET SERVER
   * SETTING arcadedb.serverMetrics.prometheus.requireAuthentication ture} used to be answered with a 200 and store
   * {@code false}, turning a typo into an unauthenticated metrics endpoint. Every other type already refuses what it
   * cannot read here ({@code abc} for an {@code Integer} throws); {@code Boolean} was the one that did not.
   * <p>
   * This is the entry point for a value that arrived from an administrative command, where refusing loudly is an
   * error the operator can read and act on. The administrative writers use it: the {@code set server setting} and
   * {@code set database setting} HTTP commands, the {@code set_server_setting} MCP tool,
   * {@code ALTER DATABASE ... SETTING} in SQL, and the console's {@code SET} command and {@code -D} arguments (#7870).
   * <p>
   * There is a further writer of raw text, and issue #7222 is what it cost to leave it out of that list:
   * {@link #readConfiguration()}, the system-property and environment-variable path, which used
   * {@link #setValue(Object)} and so got the permissive {@code Boolean.parseBoolean} - a container deployment
   * configures through exactly that path, and {@code requireAuthentication=yes} silently became {@code false}. It
   * now applies this same strict parse through {@link #setValueFromConfigurationSource(Object, String)}, which
   * differs only in what it does with a refusal: it cannot throw, so it reports and keeps the default.
   * <p>
   * {@link #coerce(Object)} therefore remains the conversion of a value that is already typed, or one whose caller
   * has its own reason to be lenient; nothing routes raw external text through it any more.
   * <p>
   * <b>Every writer of raw external text now goes through this parse, and enumerating them is the point:</b> #7222
   * happened because such an enumeration went stale, and #7262 because it was still one short. In full:
   * <ol>
   *   <li>{@code SET SERVER SETTING} and {@code SET DATABASE SETTING} over HTTP <em>and over gRPC</em> - both go
   *       through {@code ServerControlPlane.applySetting} - the {@code set_server_setting} MCP tool, and
   *       {@code ALTER DATABASE ... SETTING} in SQL - directly, refusing loudly;</li>
   *   <li>system properties and environment variables, through
   *       {@link #setValueFromConfigurationSource(Object, String)} (#7222);</li>
   *   <li>the server configuration FILE, {@link ContextConfiguration#fromJSON(String)}, through
   *       {@link #coerceFromConfigurationSource(Object, String)} (#7262), and this enum's own
   *       {@link #fromJSON(String)} twin through the same (#7296);</li>
   *   <li>{@code arcadedb.ha.raftPersistStorage} read straight off {@code System.getProperty} by
   *       {@code RaftHAServer.resolvePersistStorage}, which is a READER of raw text rather than a writer and so
   *       calls {@link #coerceFromConfigurationSource(Object, String)} without storing (#7296);</li>
   *   <li>the console's {@code SET <key> = <value>} command and its {@code -D<key>=<value>} arguments
   *       ({@code Console.setGlobalConfiguration} and {@code Console.applyCommandLineSetting}), which call this
   *       method directly and report a refusal to the operator - as an error for {@code SET}, on {@code System.err}
   *       for {@code -D} (#7870).</li>
   * </ol>
   * The configuration-file one ({@link ContextConfiguration#fromJSON(String)}) used to store what it read straight
   * into the overlay map with a plain {@code put}, touching neither this method nor {@link #setValue(Object)}, so a
   * {@code "yes"} written there survived as the string
   * {@code "yes"} and {@link ContextConfiguration#getValueAsBoolean(GlobalConfiguration)} read it as {@code false}
   * through {@code Boolean.parseBoolean} - which for {@code arcadedb.ha.tls.mutualAuth} meant an operator writing
   * down that they wanted mutual TLS on the Raft channel turned it off instead.
   * <p>
   * The reader is strict too now, so the two halves cannot come apart again: a value that is not boolean text is
   * refused there as well, and falls back to the setting's DEFAULT rather than to {@code false}. That makes the
   * read-site re-parse in {@code PrometheusMetricsPlugin.isAuthenticationRequired} a second lock on the same door
   * rather than the only one, which for an authentication switch is where it should stay.
   *
   * @param iValue the value to convert, or {@code null}
   *
   * @return the value as an instance of {@link #getType()}, or {@code null} when {@code iValue} is {@code null}
   *
   * @throws IllegalArgumentException if {@code iValue} cannot be represented as this setting's type
   */
  public Object coerceFromAdminCommand(final Object iValue) {
    if (type == Boolean.class && iValue != null && !(iValue instanceof Boolean)) {
      final String text = iValue.toString().trim();
      if (!"true".equalsIgnoreCase(text) && !"false".equalsIgnoreCase(text))
        throw invalidValue(iValue, new IllegalArgumentException("only 'true' and 'false' are accepted"));
    }

    final Object coerced = coerce(iValue);
    // The allow-list belongs HERE, not one level up on each writer (issue #7296). It used to sit on
    // coerceFromConfigurationSource only, so the configuration-file path refused an unlisted value and the
    // ADMINISTRATIVE paths that share this entry point did not: SET SERVER SETTING over HTTP and over gRPC, the
    // set_server_setting MCP tool and ALTER DATABASE ... SETTING all stored it verbatim and answered 200.
    // `arcadedb.server.mode=prodction` was accepted that way, and AbstractServerHttpHandler compares the stored
    // value with "production", so a deployment that believed it had asked for production mode kept the
    // development behaviour - error-detail concealment included.
    //
    // This is the third report in that family (#7222, #7262, #7296) and each earlier fix was scoped to the
    // writer the issue named, which moved the hole rather than closing it. Both halves of the strict parse - the
    // type strictness above and the allow-list here - now live at the single point EVERY writer of raw external
    // text goes through, so a new writer inherits them by using it and cannot get one without the other.
    checkAllowed(coerced);
    return coerced;
  }

  /**
   * Converts {@code iValue} to this setting's declared {@link #getType() type}, or throws
   * {@link IllegalArgumentException} naming the key, the type and the offending value when it does not parse.
   * <p>
   * Issue #6875: this is the single place a value is turned into a setting's type, so that {@link #setValue(Object)}
   * and the administrative writers that store into a {@link ContextConfiguration} instead
   * ({@code set_server_setting} and {@code POST /api/v1/server "set server setting"}) accept and refuse exactly
   * the same strings. Before it existed the writers stored whatever they were handed and the
   * {@code NumberFormatException} surfaced later, inside whichever component read the setting next.
   * <p>
   * The integral parse is {@link FileUtils#getSizeAsNumber(Object)} on the trimmed text, which is what
   * {@link #getValueAsInteger()} and {@link #getValueAsLong()} have always used to read one back; it is a strict
   * superset of {@code Integer.parseInt}/{@code Long.parseLong}, so nothing that parsed before stops parsing.
   * <p>
   * {@code Boolean} stays as permissive as {@code Boolean.parseBoolean}, because this method cannot be the place
   * that refuses: it is reachable from this class's static initializer, where a throw becomes an
   * {@code ExceptionInInitializerError} that takes the whole engine down instead of the setting. The refusal lives
   * one level up, in {@link #coerceFromAdminCommand(Object)} and
   * {@link #setValueFromConfigurationSource(Object, String)}, which every writer of raw external text now goes
   * through - {@link #readConfiguration()} included, since issue #7222.
   *
   * @param iValue the value to convert, or {@code null}
   *
   * @return the value as an instance of {@link #getType()}, or {@code null} when {@code iValue} is {@code null}
   *
   * @throws IllegalArgumentException if {@code iValue} cannot be represented as this setting's type
   */
  public Object coerce(final Object iValue) {
    if (iValue == null)
      return null;

    // Both integral types share one parse, and it is applied OUTSIDE the wrapping below: coerceToIntegral and
    // narrowToInteger each produce a message that already names the key, the type and the value, so re-wrapping
    // them here would only bury the specific reason ("not a whole number", "outside the range") in a cause.
    if (type == Integer.class)
      return narrowToInteger(coerceToIntegral(iValue));

    if (type == Long.class)
      return coerceToIntegral(iValue);

    // Issue #7163: a Class-typed setting reaches here as the class NAME from every external channel - a
    // configuration file, ALTER DATABASE, a system property - and used to be converted by a per-setting callback,
    // which meant the conversion happened on the enum's own setValue and nowhere else. Doing it here gives the
    // SAME conversion to setValue, to the strict admin parse (an unknown class name is now refused where it
    // enters instead of surfacing from whichever component read the setting next) and to the overlay hook.
    //
    // OUTSIDE the wrapping below, for the reason the integral parse is: "class 'x.y.Z' not found" is the whole
    // answer, and re-wrapping it as "not valid for a setting of type Class" would bury it in a cause.
    if (type == Class.class) {
      if (iValue instanceof Class)
        return iValue;
      try {
        // not initialized: naming a class in a setting must not run its static initializer
        return Class.forName(iValue.toString().trim(), false, GlobalConfiguration.class.getClassLoader());
      } catch (final ClassNotFoundException | LinkageError e) {
        throw new IllegalArgumentException(
            "Value '" + iValue + "' of setting '" + key + "' does not name a class that can be loaded", e);
      }
    }

    try {
      if (type == Boolean.class)
        return iValue instanceof Boolean b ? b : Boolean.parseBoolean(iValue.toString().trim());

      if (type == Float.class)
        return iValue instanceof Number n ? n.floatValue() : Float.parseFloat(iValue.toString().trim());

      if (type == Double.class)
        return iValue instanceof Number n ? n.doubleValue() : Double.parseDouble(iValue.toString().trim());

      if (type == String.class) {
        final String text = iValue.toString();
        // Normalised to the DECLARED spelling when the setting has an allow-list. setValue matches that list
        // case-insensitively, so `-Darcadedb.server.mode=Production` passed validation and was then stored as
        // "Production" - which every reader compares with "production".equals(...) and finds different, quietly
        // giving a production deployment the development behaviour, Studio included. Normalising here, in the one
        // conversion both writers go through, fixes every reader at once instead of asking each to case-fold
        // (issue #7233's family).
        if (allowed != null)
          for (final Object candidate : allowed)
            if (candidate instanceof String s && s.equalsIgnoreCase(text))
              return s;
        return text;
      }

      if (type.isEnum()) {
        if (type.isInstance(iValue))
          return iValue;

        if (iValue instanceof String string)
          for (final Object constant : type.getEnumConstants())
            if (((Enum<?>) constant).name().equalsIgnoreCase(string))
              return constant;

        throw new IllegalArgumentException("Invalid value of `" + key + "` option");
      }

      return iValue;
    } catch (final RuntimeException e) {
      throw invalidValue(iValue, e);
    }
  }

  /**
   * Reads {@code iValue} as the whole number an {@code Integer} or {@code Long} setting holds, refusing a
   * fractional one rather than truncating it.
   * <p>
   * Issue #6875: the {@code Integer.parseInt}/{@code Long.parseLong} this replaced threw on {@code "6.7"}, and
   * both routes into here can carry a fraction - {@code FileUtils.getSizeAsNumber} scales a decimal mantissa
   * exactly and keeps only the integral part of the product, and {@code ALTER DATABASE ... SETTING} hands
   * over whatever an arbitrary SQL expression evaluated to, so an unquoted {@code 6.7} arrives already boxed as a
   * {@code Double}.
   * <p>
   * A decimal mantissa is refused outright rather than accepted when the product happens to land on a whole
   * number. {@code "1.5MB"} would, {@code "6.7KB"} (6860.8 bytes) would not, and a rule that turns on which
   * decimal fraction happens to be a power of two is not one an operator can predict; refusing every decimal is
   * also exactly what the parsers this replaced did. A size SUFFIX on a whole mantissa - {@code "64MB"} - stays
   * accepted, which is the widening this issue argued for.
   */
  private long coerceToIntegral(final Object iValue) {
    try {
      if (iValue instanceof Integer || iValue instanceof Long || iValue instanceof Short || iValue instanceof Byte)
        return ((Number) iValue).longValue();

      if (iValue instanceof Number n) {
        final double asDouble = n.doubleValue();
        if (Double.isNaN(asDouble) || Double.isInfinite(asDouble) || asDouble != Math.rint(asDouble))
          throw new IllegalArgumentException("not a whole number");
        return n.longValue();
      }

      final String text = iValue.toString().trim();
      if (text.indexOf('.') > -1)
        throw new IllegalArgumentException("not a whole number");
      return FileUtils.getSizeAsNumber(text);
    } catch (final RuntimeException e) {
      throw invalidValue(iValue, e);
    }
  }

  /**
   * The rejection {@link #coerce(Object)} and {@link #coerceToIntegral(Object)} raise for a value that is not this
   * setting's type. A numeric setting keeps reporting it as a {@link NumberFormatException} - a subclass of
   * {@link IllegalArgumentException}, so a caller that catches the general form is unaffected either way, while one
   * that distinguishes a malformed number ({@code GlobalConfigurationTest.typeConversion} does) still can. The
   * message is the enriched one regardless: {@code For input string: "A"}, which is what
   * {@link FileUtils#getSizeAsNumber(Object)} surfaces for {@code "abc"}, names neither the setting nor what was
   * actually sent.
   */
  private IllegalArgumentException invalidValue(final Object iValue, final RuntimeException cause) {
    final String message =
        "Value '" + iValue + "' is not valid for setting '" + key + "' of type " + type.getSimpleName();

    final IllegalArgumentException failure = type == Integer.class || type == Long.class || type == Float.class || type == Double.class ?
        new NumberFormatException(message) :
        new IllegalArgumentException(message);
    failure.initCause(cause);
    return failure;
  }

  /**
   * Narrows an integral value to the {@code int} an {@code Integer} setting holds, refusing rather than truncating
   * one outside the range.
   * <p>
   * Issue #6875: this is shared by {@link #coerce(Object)}, {@link #getValueAsInteger()} and
   * {@link ContextConfiguration#getValueAsInteger(GlobalConfiguration)} so that the bound holds on the READ side
   * too. Not every value reaches a configuration map through {@code coerce}:
   * {@link ContextConfiguration#setValue(GlobalConfiguration, Object)} is a plain map put, so a boxed {@code Long}
   * outside the {@code int} range can be stored, and {@code Number.intValue()} would then hand back its
   * wrapped-around low 32 bits instead of failing.
   */
  int narrowToInteger(final long value) {
    if (value < Integer.MIN_VALUE || value > Integer.MAX_VALUE)
      throw new NumberFormatException(
          "Value '" + value + "' is not valid for setting '" + key + "' of type Integer: outside the range of an Integer");
    return (int) value;
  }

  public void setValue(final Object iValue) {
    final Object oldValue = value;
    final boolean wasExplicitlySet = explicitlySet;
    explicitlySet = true;

    try {
      value = coerce(iValue);

      value = invokeCallback(value);

      checkAllowed(value);

      final Set<GlobalConfiguration> assigned = assignedDuringPass;
      if (readingConfiguration && assigned != null)
        assigned.add(this);

    } catch (final Exception e) {
      // RESTORE THE PREVIOUS VALUE - INCLUDING WHETHER THERE WAS ONE. A WRITE THAT WAS ROLLED BACK IS NOT A CHOICE
      // ANYONE MADE, AND LEAVING explicitlySet ON AFTER ONE MADE isChanged() REPORT A SETTING AS CONFIGURED WHILE IT
      // SAT AT ITS DEFAULT. THAT IS WHAT setValueFromConfigurationSource PROMISES ABOUT A REFUSED VALUE (#7222), AND
      // IT COULD ONLY HOLD FOR SETTINGS WHOSE callback AND allowed SET CANNOT THROW.
      value = oldValue;
      explicitlySet = wasExplicitlySet;
      throw e;
    }
  }

  public boolean getValueAsBoolean() {
    final Object v = value != nullValue && value != null ? value : defValue;
    return v instanceof Boolean b ? b : Boolean.parseBoolean(v.toString());
  }

  public String getValueAsString() {
    return value != nullValue && value != null ?
        SystemVariableResolver.INSTANCE.resolveSystemVariables(value.toString(), "") :
        defValue != null ? SystemVariableResolver.INSTANCE.resolveSystemVariables(defValue.toString(), "") : null;
  }

  /**
   * Issue #6875: the trim, and the {@link Number} test widened from {@code Float}, keep this accessor and
   * {@link ContextConfiguration#getValueAsInteger(GlobalConfiguration)} on exactly one parse. A value that reaches
   * either holder without passing through {@link #coerce(Object)} - {@code ContextConfiguration.fromJSON}, the
   * {@code Map} constructor - used to read back differently depending on which of the two a component happened to call.
   */
  public int getValueAsInteger() {
    final Object v = value != nullValue && value != null ? value : defValue;
    return narrowToInteger(v instanceof Number n ? n.longValue() : FileUtils.getSizeAsNumber(v.toString().trim()));
  }

  public long getValueAsLong() {
    final Object v = value != nullValue && value != null ? value : defValue;
    return v instanceof Number n ? n.longValue() : FileUtils.getSizeAsNumber(v.toString().trim());
  }

  public float getValueAsFloat() {
    final Object v = value != nullValue && value != null ? value : defValue;
    return v instanceof Number n ? n.floatValue() : Float.parseFloat(v.toString().trim());
  }

  public double getValueAsDouble() {
    final Object v = value != nullValue && value != null ? value : defValue;
    return v instanceof Number n ? n.doubleValue() : Double.parseDouble(v.toString().trim());
  }

  public String getKey() {
    return key;
  }

  public Boolean isChangeableAtRuntime() {
    return canChangeAtRuntime;
  }

  public boolean isHidden() {
    // A plain flag whose key happens to contain "clusterToken": an operator must be able to see it is on (issue #10601).
    if (this == HA_CLUSTER_TOKEN_ALLOW_ROTATION)
      return hidden;
    return hidden || key.contains("clusterToken") || key.contains("Password") || key.contains("password") || key.contains("clientKey");
  }

  /**
   * How this setting's value may be published to a reader entitled to see the configuration at all: the value
   * itself when it carries no secret, {@code "*****"} for a {@link #isHidden() hidden} setting, and - for the one
   * setting whose value EMBEDS credentials rather than being one - the value with those credentials replaced.
   * <p>
   * {@code arcadedb.server.defaultDatabases} is that setting: {@code mydb[user:password]} is a legitimate value an
   * operator writes, so the setting is not hidden as a whole, and publishing it verbatim hands out the passwords
   * inside it. {@code GetServerHandler} redacted it; the MCP {@code get_server_settings} tool and the SQL
   * {@code schema:database} step each carried a smaller copy of this routine that did not - three divergent copies
   * of one rule, which is how issue #7784 turned a latent exposure into a live one the moment those endpoints
   * started reporting the OVERLAY's value, where a real deployment's default databases actually are. One copy,
   * next to {@link #isHidden()}, because that is already the single source of truth for what must not be shown.
   * <p>
   * A {@link Class}-typed value is rendered by name, the way {@link #externalizeValue} persists one: the object
   * itself has no useful JSON form.
   */
  public Object publishableValue(final Object value) {
    if (isHidden())
      return "*****";

    if (this == SERVER_DEFAULT_DATABASES && value instanceof String databases && !databases.isEmpty())
      // the URLs of the {commands} segments lose their user information and query string too. BEFORE the credentials, because a
      // URL may hold the characters the entries are split on, and reading it as entries removes what marks where it ends
      return redactDefaultDatabaseCredentials(redactCommandUrls(databases));

    if (value instanceof Class<?> clazz)
      return clazz.getName();

    return value;
  }

  /**
   * Masks the URLs of the {@code {commands}} segments, and of nothing else: in a credential block the URL rules would remove
   * the field separators {@link #redactDefaultDatabaseCredentials} finds the password by.
   */
  private static String redactCommandUrls(final String databases) {
    int block = databases.indexOf("]{");
    if (block < 0)
      return databases;

    final StringBuilder redacted = new StringBuilder(databases.length());
    int copied = 0;
    while (block >= 0) {
      final int begin = block + 2;
      int end = databases.indexOf('}', begin);
      if (end < 0)
        end = databases.length();
      redacted.append(databases, copied, begin).append(UrlRedaction.redactStartupCommands(databases.substring(begin, end)));
      copied = end;
      block = databases.indexOf("]{", end);
    }
    return redacted.append(databases, copied, databases.length()).toString();
  }

  /**
   * Replaces the password of every {@code db[user:password[:group],...]} credential in a
   * {@code arcadedb.server.defaultDatabases} value, and NOTHING else: the database names, every separator, the
   * user names, the group each user is granted and any trailing {@code {commands}} segment are copied through
   * exactly as written. What an operator needs from this report is which databases exist and who may reach them
   * with which role; the password is the only field of this block that cannot be shown. The URLs of the commands segment
   * are masked before this runs, by {@link #redactCommandUrls}.
   * <p>
   * That is why this copies by default and replaces one span, rather than splitting the value up and
   * reassembling it: reassembly silently normalises what it did not think to preserve - a trailing {@code ';'},
   * {@code ','} or {@code ':'} vanished, so the value reported back was not the value configured.
   * <p>
   * A MALFORMED entry fails closed instead, because the server's own error line for it quotes it through this method
   * (issue #9773): an unclosed {@code '['} masks the rest of the entry, and an entry with no {@code '['} at all is
   * masked from its first {@code ':'} on, which is where a credential block written without its brackets starts.
   * <p>
   * The field boundaries mirror {@code ArcadeDBServer.parseCredentials} exactly - {@code ','} between
   * credentials, then {@code ':'} between fields - so what is treated as a password here is what the server
   * authenticates with. That parity is the point, and it is positional on both sides: the server uses field 1
   * and nothing else, so field 1 is the only one replaced. A field that needs a separator writes it percent-encoded
   * ({@code %3A} for a {@code ':'}, issue #11269), so the separators stay unambiguous in the raw text and nothing here
   * needs decoding: the masked field is the encoded password. The shapes the server refuses instead of reading fail
   * closed: a credential with more than three fields (a raw {@code ':'} in a password) is masked after its user name,
   * and text after the block that opens no {@code {commands}} segment (a raw {@code ']'} in a password) is masked whole.
   * A raw {@code ':'} in a password with no group written after it still reads as {@code user:password:group}, to the
   * server as here, and its tail is published as the group it is to the server.
   */
  private static String redactDefaultDatabaseCredentials(final String databases) {
    final StringBuilder redacted = new StringBuilder(databases.length());
    for (int entryBegin = 0; ; ) {
      int entryEnd = databases.indexOf(';', entryBegin);
      final boolean lastEntry = entryEnd < 0;
      if (lastEntry)
        entryEnd = databases.length();

      redactEntry(redacted, databases, entryBegin, entryEnd);

      if (lastEntry)
        return redacted.toString();

      redacted.append(';');
      entryBegin = entryEnd + 1;
    }
  }

  /** One {@code db[credentials]{commands}} entry, of which only the credential block is looked at. */
  private static void redactEntry(final StringBuilder redacted, final String databases, final int begin,
      final int end) {
    final int credentialsBegin = databases.indexOf('[', begin);
    if (credentialsBegin < 0 || credentialsBegin >= end) {
      // No credential block. ArcadeDBServer.loadDefaultDatabases refuses such an entry, so whatever it holds is a
      // mistake, and the commonest one is a block written without its brackets: "mydb:jay:hunter2". ':' is the format's
      // own field separator, so the entry is published up to its first ':' and masked from there on, the way an
      // unclosed '[' masks the remainder below (issue #9773: the server's own error line quotes this entry). A bare
      // database name, the other way to forget the credentials, carries no ':' and is copied through as written.
      final int separator = databases.indexOf(':', begin);
      // NOTHING AFTER THE ':' IS NOTHING TO HIDE, AS FOR AN EMPTY PASSWORD INSIDE A BLOCK
      if (separator < 0 || separator >= end - 1) {
        redacted.append(databases, begin, end);
        return;
      }
      redacted.append(databases, begin, separator + 1).append("*****");
      return;
    }

    redacted.append(databases, begin, credentialsBegin + 1);

    // The FIRST ']' after the '[', which is the one ArcadeDBServer.loadDefaultDatabases closes the block on.
    // lastIndexOf() would pick a ']' inside the optional trailing {commands} segment instead - a restore: path
    // may contain one - and mangle an entry the server reads perfectly well.
    final int credentialsEnd = databases.indexOf(']', credentialsBegin);
    if (credentialsEnd < 0 || credentialsEnd >= end) {
      // A '[' that is never closed. The block is malformed, so where the credentials end is not known and
      // splitting it into fields would be guessing at which of them is the password. Fail closed on the whole
      // remainder, the way isHidden() fails closed on a whole setting.
      //
      // Not a theoretical shape: SET SERVER SETTING writes this value straight into the overlay and only the
      // NEXT startup parses it, so a malformed value sits there live - and since issue #7784 these reports read
      // the overlay, which is precisely how it would reach an operator's screen, the schema:database step and
      // the MCP tool. A report is not where anyone should learn what was in it.
      redacted.append("*****");
      return;
    }

    for (int credentialBegin = credentialsBegin + 1; ; ) {
      int credentialEnd = databases.indexOf(',', credentialBegin);
      final boolean lastCredential = credentialEnd < 0 || credentialEnd > credentialsEnd;
      if (lastCredential)
        credentialEnd = credentialsEnd;

      redactPassword(redacted, databases, credentialBegin, credentialEnd);

      if (lastCredential)
        break;

      redacted.append(',');
      credentialBegin = credentialEnd + 1;
    }

    // Text after the block that does not open a '{commands}' segment is what a ']' inside a password leaves behind: the
    // rest of that password. The server refuses such an entry and quotes it through here (issue #11269), so it fails
    // closed like an unclosed '['. Whitespace alone is copied: the server tolerates it, and it hides nothing
    final int afterBlock = credentialsEnd + 1;
    if (afterBlock < end && databases.charAt(afterBlock) != '{' && !databases.substring(afterBlock, end).isBlank())
      redacted.append(']').append("*****");
    else
      redacted.append(databases, credentialsEnd, end);
  }

  /** One {@code user:password[:group]} credential, of which only the password is replaced. */
  private static void redactPassword(final StringBuilder redacted, final String databases, final int begin,
      final int end) {
    final int userEnd = databases.indexOf(':', begin);
    if (userEnd < 0 || userEnd >= end) {
      // The server reads this as a reference to an already existing user: there is no password in it.
      redacted.append(databases, begin, end);
      return;
    }

    int passwordEnd = databases.indexOf(':', userEnd + 1);
    if (passwordEnd < 0 || passwordEnd > end)
      passwordEnd = end;

    redacted.append(databases, begin, userEnd + 1);

    final int groupEnd = passwordEnd < end ? databases.indexOf(':', passwordEnd + 1) : -1;
    if (groupEnd >= 0 && groupEnd < end) {
      // More than three fields: the server refuses the credential (issue #11269), because a password written with a raw
      // ':' is the commonest way to get there, and then which field is the password cannot be told. Every field after
      // the user is masked, the way a malformed block fails closed
      redacted.append("*****");
      return;
    }

    if (passwordEnd == userEnd + 1)
      // An EMPTY password is not a secret, and "*****" would report one as configured where none is. The server refuses
      // such a credential (issue #11269), and the report shows it as written so the refusal in the log can be matched to it.
      redacted.append(databases, userEnd + 1, end);
    else
      redacted.append("*****").append(databases, passwordEnd, end);
  }

  public Object getDefValue() {
    return defValue;
  }

  /**
   * The values this setting declares as valid, or {@code null} when it constrains nothing beyond its type. Exposed
   * for the issue #7296 guard test, which sweeps every declared setting and asserts that an allow-list is enforced
   * on the administrative writers too - the enumeration that went stale twice before it was written down as a test.
   * <p>
   * Unmodifiable, and belt-and-braces: every declared set is immutable already. That is the property the rule
   * depends on - these are fields of a JVM-wide singleton, so handing out a mutable one would let any caller widen
   * or empty an allow-list for the rest of the process and walk straight past the check this issue centralised.
   */
  public Set<Object> getAllowed() {
    return allowed != null ? Collections.unmodifiableSet(allowed) : null;
  }

  public Class<?> getType() {
    return type;
  }

  public String getDescription() {
    return description;
  }

  public SCOPE getScope() {
    return scope;
  }

  /**
   * Refuses to set this setting on one database when its scope is not {@link SCOPE#DATABASE}, for the commands that do so
   * ({@code ALTER DATABASE} and {@code set database setting}). Such a setting belongs to the whole process, and
   * storing it puts whatever it holds, a password included, in the database's {@code configuration.json} (issue #15541). A
   * check of the command only: a setting replicated by a peer that accepted it is still applied.
   *
   * @param name the setting as the caller spelled it, for the message
   */
  public void checkSettablePerDatabase(final String name) {
    if (scope != SCOPE.DATABASE)
      throw new IllegalArgumentException("Setting '" + name + "' has " + scope + " scope and cannot be set per database"
          + (scope == SCOPE.SERVER ? ": use SET SERVER SETTING instead" : ""));
  }

  /**
   * Whether this setting is a security control: it decides what the server may reach or read on behalf of a query, or
   * where on the host it creates files, so changing it needs the administrative {@code updateSecurity} permission and not
   * merely the per-database {@code updateDatabaseSettings} one that is meant for tuning. Declare any new database-scoped
   * setting of that kind here.
   */
  public boolean isSecuritySensitive() {
    return switch (this) {
      case OPENCYPHER_LOAD_CSV_ALLOW_FILE_URLS, OPENCYPHER_LOAD_CSV_IMPORT_DIRECTORY, OPENCYPHER_LOAD_CSV_ALLOW_REMOTE_URLS,
           OPENCYPHER_LOAD_CSV_BLOCKED_IP_RANGES -> true;
      default -> isStorageDirectory();
    };
  }

  /**
   * Whether this setting names a directory the engine creates files in on behalf of one database. Its value for a database
   * is held to {@link #checkDatabaseStorageDirectory(String, String)}, both where it is changed and where the files are
   * created. Declare any new database-scoped setting of that kind here.
   */
  public boolean isStorageDirectory() {
    return this == EXTERNAL_PROPERTY_BUCKET_PATH || this == PAGE_SNAPSHOT_SPILL_PATH;
  }

  /**
   * Refuses a directory a database's own value of this {@link #isStorageDirectory() storage-directory setting} names, unless
   * it lies inside the database's own directory or inside the directory the server-level value of the same setting names
   * (the value of this enum, which only the process configuration sets: system properties, environment, embedded code).
   * Without it a user allowed to change the database's settings would choose where on the host the server creates
   * directories and files. Both paths are compared as the file system resolves them, so neither {@code ..} nor a symbolic
   * link leads out. An empty value means the database's own directory and is always accepted, and so is the server-level
   * value itself.
   *
   * @param directory    the directory, with its variables already resolved
   * @param databasePath the directory of the database the value belongs to
   *
   * @throws SecurityException if the directory lies outside both
   */
  public void checkDatabaseStorageDirectory(final String directory, final String databasePath) {
    if (directory == null || directory.isBlank())
      return;

    final String candidate = directory.trim();
    final String serverDirectory = getValueAsString();
    if (serverDirectory != null && !serverDirectory.isBlank()) {
      if (candidate.equals(serverDirectory.trim()) || FileUtils.isInsideDirectory(candidate, serverDirectory.trim()))
        return;
    }

    if (databasePath != null && FileUtils.isInsideDirectory(candidate, databasePath))
      return;

    throw new SecurityException("Directory '" + directory + "' is not allowed for setting '" + key
        + "': a database may only use a directory inside its own directory or inside the directory the server-level value of '"
        + key + "' names" + (serverDirectory == null || serverDirectory.isBlank() ? ", which is not set" : ""));
  }

  /**
   * The timer behind {@link #DUMP_METRICS_EVERY} (issue #11119). A nested class so nothing about it is initialized before
   * the setting asks for it: the enum's constants are constructed, and their callbacks can run, before any static field of
   * the enum is assigned. Every write of the setting replaces the schedule instead of adding to it, and a period that is not
   * positive cancels the timer, which ends its thread.
   */
  private static final class MetricsDumpTimer {
    static final String THREAD_NAME = "ArcadeDB-DumpMetrics";
    private static Timer timer;

    private static synchronized void reschedule(final long periodMs) {
      if (timer != null) {
        timer.cancel();
        timer = null;
      }
      if (periodMs <= 0)
        return;

      timer = new Timer(THREAD_NAME, true);
      timer.schedule(new TimerTask() {
        @Override
        public void run() {
          // Two concurrent writes can leave this schedule behind a value it does not match: the callback of one runs before
          // the other stores its value. The schedule follows the stored value, so a timer left running for a period that is
          // no longer set ends itself here instead of dumping forever
          final long current = DUMP_METRICS_EVERY.getValueAsLong() * 1000;
          if (current != periodMs) {
            reschedule(current);
            return;
          }
          Profiler.INSTANCE.dumpMetrics(System.out);
        }
      }, periodMs, periodMs);
    }
  }
}
