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
package com.arcadedb.engine.timeseries;

import com.arcadedb.database.DatabaseContext;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.engine.timeseries.simd.TimeSeriesVectorOpsProvider;
import com.arcadedb.exception.DatabaseOperationException;
import com.arcadedb.exception.NeedRetryException;
import com.arcadedb.log.LogManager;
import com.arcadedb.schema.ContinuousAggregate;
import com.arcadedb.schema.ContinuousAggregateImpl;
import com.arcadedb.schema.ContinuousAggregateRefresher;
import com.arcadedb.schema.LocalSchema;
import com.arcadedb.schema.LocalTimeSeriesType;
import com.arcadedb.utility.RetryBackoff;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.PriorityQueue;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.logging.Level;

/**
 * Coordinates N shards for a TimeSeries type. Routes sync writes to shards
 * using round-robin selection, merges reads from all shards.
 * <p>
 * Shard count defaults to the number of async worker threads so that when
 * using the async API each slot owns exactly one shard (1:1 affinity).
 * When running on a machine with fewer or more cores than the one where
 * the type was created, the async executor's {@code getSlot(shardIdx)}
 * mapping still guarantees contention-free writes: each shard always
 * maps to the same slot.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public class TimeSeriesEngine implements AutoCloseable {
  // HOW MANY TIMES THE CEILING A FLAT WINDOW MAY SPAN BEFORE THE MAP MODE TAKES OVER: UP TO TWICE, THE ARRAY COSTS ABOUT WHAT THE CEILING ALREADY ALLOWS
  private static final long FLAT_WINDOW_PER_CEILING = 2L;
  // HOW MANY TIMES A DELETE ASKS FOR THE REPLICATION SESSION BEFORE GIVING UP: THE BACKOFF OF 20 TO 500 MS PER ATTEMPT WAITS A FEW SECONDS AT MOST
  private static final int  DELETE_SESSION_ATTEMPTS = 12;
  // HOW LONG A SHARD THREAD WAITS FOR WORK BEFORE IT ENDS: A TYPE NOBODY USES HOLDS NO THREADS (ISSUE #15590)
  private static final long SHARD_THREAD_IDLE_SECONDS = 60L;

  private final DatabaseInternal       database;
  // The name the type is published under: a rename moves the files first and changes this once it is published (issue #10749)
  private volatile String              typeName;
  private final List<ColumnDefinition> columns;
  private final TimeSeriesShard[]      shards;
  private final int                    shardCount;
  private final long                   compactionBucketIntervalMs;
  // Value-column kinds, resolved once so the boxed append path does not rebuild them per call.
  private final byte[]                 columnKinds;
  private final ThreadPoolExecutor     shardExecutor;
  private final AtomicLong             appendCounter = new AtomicLong();
  // Shared by every shard of this type, or null when no column is dictionary-encoded (issue #5519).
  private       TimeSeriesTagDictionary tagDictionary;

  public TimeSeriesEngine(final DatabaseInternal database, final String typeName,
      final List<ColumnDefinition> columns, final int shardCount) throws IOException {
    this(database, typeName, columns, shardCount, 0);
  }

  public TimeSeriesEngine(final DatabaseInternal database, final String typeName,
      final List<ColumnDefinition> columns, final int shardCount,
      final long compactionBucketIntervalMs) throws IOException {
    this(database, typeName, columns, shardCount, compactionBucketIntervalMs, TimeSeriesBucket.CURRENT_VERSION);
  }

  /**
   * @param mutableFormatVersion the type's stored mutable row format version. Version 0 keeps TAG
   *                             STRING columns inline; version 1 and above dictionary-encode them
   *                             into a 4-byte id (issue #5519); version 2 and above give a row a
   *                             null bitmap (issue #9721). It comes from the schema so a database
   *                             written by an older build keeps its layout.
   */
  public TimeSeriesEngine(final DatabaseInternal database, final String typeName,
      final List<ColumnDefinition> columns, final int shardCount,
      final long compactionBucketIntervalMs, final int mutableFormatVersion) throws IOException {
    this(database, typeName, columns, shardCount, compactionBucketIntervalMs, mutableFormatVersion, TimeSeriesSealedStore.NO_OWNER);
  }

  /**
   * @param sealedOwner the type's owner id, which the sealed file of every shard records and is checked against (issue #11274), or
   *                    {@link TimeSeriesSealedStore#NO_OWNER} for a type of a database written before it
   */
  public TimeSeriesEngine(final DatabaseInternal database, final String typeName,
      final List<ColumnDefinition> columns, final int shardCount,
      final long compactionBucketIntervalMs, final int mutableFormatVersion, final long sealedOwner) throws IOException {
    // every file of the engine is named after the type
    LocalTimeSeriesType.checkValidName(typeName);
    // LOADS THE SIMD OPS (AND STARTS THEIR WARM-UP) WHEN THE TYPE IS OPENED, NOT AT THE FIRST AGGREGATE (#9171)
    TimeSeriesVectorOpsProvider.getInstance();
    this.database = database;
    this.typeName = typeName;
    this.columns = columns;
    this.columnKinds = ObjectColumnsRowSource.kindsOf(columns);
    this.shardCount = shardCount;
    this.compactionBucketIntervalMs = compactionBucketIntervalMs;
    this.shards = new TimeSeriesShard[shardCount];
    final AtomicInteger threadCounter = new AtomicInteger(0);
    this.shardExecutor = new ThreadPoolExecutor(shardCount, shardCount, SHARD_THREAD_IDLE_SECONDS, TimeUnit.SECONDS,
        new LinkedBlockingQueue<>(), r -> {
      final Thread t = new Thread(() -> {
        try {
          r.run();
        } finally {
          // The thread ends, for idleness or with the pool: its contexts would stay until the next dead-thread sweep
          DatabaseContext.INSTANCE.releaseCurrentThreadContextsIfIdle();
        }
      }, "ArcadeDB-TS-Shard-" + typeName + "-" + threadCounter.getAndIncrement());
      t.setDaemon(true);
      return t;
    });
    this.shardExecutor.allowCoreThreadTimeOut(true);

    try {
      // One dictionary per type, resolved before the shards so every shard shares the same id space.
      this.tagDictionary = TimeSeriesTagDictionary.openOrCreate(database, typeName, columns, mutableFormatVersion);
      for (int i = 0; i < shardCount; i++)
        shards[i] = new TimeSeriesShard(database, typeName, i, columns, compactionBucketIntervalMs, tagDictionary, mutableFormatVersion,
            sealedOwner);
    } catch (final Exception e) {
      shardExecutor.shutdownNow();
      // Release the shards that were successfully created - their sealed stores only, NOT their mutable buckets.
      // A full close() here made a corrupt .ts.sealed on shard N take the mutable buckets of shards 0..N-1 down
      // with it, permanently: those buckets are registered with the schema, which owns closing them, and
      // PaginatedComponentFile.close() sets open=false so its own lazy reopen refuses ever after. That left
      // initEngine() unretryable for any type with more than one shard, so the whole recovery path added for
      // issue #6839 would have worked for SHARDS 1 and silently not above it.
      for (final TimeSeriesShard shard : shards) {
        if (shard != null) {
          try {
            shard.closeOwnedResources();
          } catch (final IOException ignored) {
          }
        }
      }
      throw e instanceof IOException ? (IOException) e : new IOException("Failed to initialize shards for " + typeName, e);
    }
  }

  /**
   * Appends samples, routing to a shard using round-robin distribution.
   * <p>
   * Note: this method is not synchronized. When multiple threads call it concurrently,
   * they may be routed to the same shard. For contention-free writes, use the async API
   * which provides 1:1 slot-to-shard affinity.
   * <p>
   * <b>Transaction scope (#7410): the append commits its own transaction, whatever the caller has open.</b>
   * Called inside an enclosing transaction (as on the SQL INSERT path), the samples are durable and globally
   * visible as soon as this method returns; they are <b>not</b> published by the enclosing commit, and a
   * rollback of the enclosing transaction does <b>not</b> take them back. Earlier revisions of this javadoc
   * asserted the opposite - that the shard's {@code begin/commit} nested into the caller's transaction and
   * was published with it as a single, in-order transaction - which the code has never done. The mechanism,
   * and the canonical statement of this contract, is on
   * {@link TimeSeriesShard#appendSamples(TimeSeriesRowSource)}.
   * <p>
   * <b>Threading:</b> the append runs on the calling thread and must stay there when a transaction is open.
   * Routing it onto another thread would give the shard write its own fresh {@code DatabaseContext}, so the
   * shard transactions would commit in an order the caller no longer controls - and, under HA, reach the Raft
   * log in that order. See {@link #appendBatch(TimeSeriesRowSource)} for the same rule applied to the
   * per-shard fan-out, and issue #4957 for the fix that introduced it.
   * <p>
   * <b>Dictionary column constraint:</b> columns using {@code DICTIONARY} compression
   * (typically TAG columns) must not exceed {@link com.arcadedb.engine.codec.DictionaryCodec#MAX_DICTIONARY_SIZE}
   * distinct values per sealed block. This is validated at compaction time; data that violates
   * the limit will cause compaction to fail. Plan tag cardinality accordingly.
   */
  public void appendSamples(final long[] timestamps, final Object[]... columnValues) throws IOException {
    appendSamples(new ObjectColumnsRowSource(columnKinds, columns, timestamps, columnValues));
  }

  /**
   * {@link #appendSamples(long[], Object[][])} without the refresh of the continuous aggregates over this type, for a caller that
   * appends many times and refreshes them once itself when it is done: the SQL {@code INSERT}, which refreshes them once per
   * statement (issue #10632) rather than once per row. Any other caller uses {@link #appendSamples(long[], Object[][])}, or the
   * aggregates are left stale (issue #10686).
   */
  public void appendSamplesWithoutRefresh(final long[] timestamps, final Object[]... columnValues) throws IOException {
    appendToOneShard(new ObjectColumnsRowSource(columnKinds, columns, timestamps, columnValues));
  }

  /**
   * Appends the samples of a primitive row source to a single shard, chosen round-robin.
   * <p>
   * Same routing, threading and transaction-scope contract as {@link #appendSamples(long[], Object[][])} -
   * in particular, it commits its own transaction rather than joining an enclosing one (#7410). The source
   * hands over the raw bits the row format stores, so a caller holding primitive samples never
   * allocates an object per value (issue #5474).
   * <p>
   * The continuous aggregates over this type are refreshed once the samples are stored (issue #10686), see
   * {@link #refreshContinuousAggregates()}.
   */
  public void appendSamples(final TimeSeriesRowSource source) throws IOException {
    appendToOneShard(source);
    refreshContinuousAggregates();
  }

  private void appendToOneShard(final TimeSeriesRowSource source) throws IOException {
    final int shardIdx = (int) Math.floorMod(appendCounter.getAndIncrement(), (long) shardCount);
    shards[shardIdx].appendSamples(source);
  }

  /**
   * Refreshes the continuous aggregates over this type after an append (issue #10686): once the transaction open on the calling
   * thread ends, committed or rolled back (the samples stay either way, #10687), or at once with none open, exactly as an SQL
   * {@code INSERT} does. An append that is not a statement - the line
   * protocol, the Prometheus remote write and the gRPC ingest (all through {@link TimeSeriesStorableRows#appendTo}), the importers,
   * the engine API, the async executor - used to refresh nothing, so an aggregate kept the buckets of its creation for good. With
   * a transaction open the refresh is registered once per aggregate, however many appends the transaction makes, which is what
   * makes the per-batch call of the async executor cheap: its batch commits once every {@code commitEvery} tasks.
   * <p>
   * Free when the database has no continuous aggregate. A failing refresh is logged, never raised: the samples are stored.
   * <p>
   * <b>Cost:</b> with no transaction open the refresh runs on the calling thread before the append returns, once per call for every
   * aggregate over the type: an incremental refresh re-reads the source from the watermark, i.e. the open bucket. A caller appending
   * one sample per call pays it per sample; batch the samples ({@link #appendBatch(TimeSeriesRowSource)}) or append inside a
   * transaction, which refreshes once at its end. An autocommit SQL {@code INSERT} pays the same, once per statement.
   */
  public void refreshContinuousAggregates() {
    ContinuousAggregateRefresher.refreshAggregatesOver(database.getWrappedDatabaseInstance(), this);
  }

  /**
   * Creates an empty primitive batch shaped on this type's columns, ready to be filled and handed to
   * {@link #appendBatch(TimeSeriesRowSource)}.
   *
   * @param capacity expected number of samples; the batch grows on demand if exceeded
   */
  public TimeSeriesBatch newBatch(final int capacity) {
    return new TimeSeriesBatch(columns, capacity, database);
  }

  /**
   * Wraps boxed column arrays as a {@link TimeSeriesRowSource} over this type's columns, for callers that
   * must hand the samples to a shard directly (the async ingest path) instead of going through
   * {@link #appendSamples(long[], Object[][])}. The arrays are held, not copied.
   */
  public TimeSeriesRowSource newRowSource(final long[] timestamps, final Object[][] columnValues) {
    return new ObjectColumnsRowSource(columnKinds, columns, timestamps, columnValues);
  }

  /**
   * Appends a batch of N samples in a single call, distributing them across shards
   * and writing each shard's sub-batch in one transaction instead of one transaction
   * per sample.
   * <p>
   * For a batch of N samples across S shards this reduces transaction overhead from
   * N nested-TX cycles down to at most S (one per shard that received data).  Each
   * shard's write is dispatched to the shared {@code shardExecutor} so all active
   * shards write in parallel when multiple CPU cores are available.
   * <p>
   * <b>Transaction scope (#7410):</b> this method does not make the batch atomic with the caller's
   * transaction, on either path. Each shard write commits its own transaction - see
   * {@link TimeSeriesShard#appendSamples(TimeSeriesRowSource)} - so by the time this method returns, every
   * sub-batch it wrote is already durable and a rollback of the enclosing transaction will not take it back.
   * What "one transaction per shard instead of one per sample" buys is fewer commits, not atomicity.
   * <p>
   * <b>Threading (#4957):</b> the parallel dispatch is only used when NO transaction is active on the
   * calling thread. With an enclosing transaction open, each TS-Shard thread would run the shard's
   * {@code begin/commit} in its own fresh {@code DatabaseContext}, concurrently with the other shards', so
   * the order in which the shard transactions commit - and, under HA, the order their page versions reach
   * the Raft log - would no longer be the calling thread's. (The original note gave the reason as the shard
   * pages being published "out of band with the enclosing commit"; per #7410 that happens on both paths,
   * since the shard commit never was the enclosing one. The cross-thread dispatch is what the in-thread
   * fallback actually removes, and what {@code TimeSeriesEngineTest} pins.) In that case the
   * per-shard sub-batches are written sequentially on the calling thread, preserving the batched-transaction
   * saving (at most S shard transactions) without the parallelism.
   * <p>
   * Data layout: {@code allColumnValues[colIndex][sampleIndex]}.
   *
   * @param allTimestamps   array of N sample timestamps
   * @param allColumnValues column data where {@code allColumnValues[colIdx][sampleIdx]}
   *                        is the value for column {@code colIdx} of sample {@code sampleIdx}
   */
  public void appendBatch(final long[] allTimestamps, final Object[][] allColumnValues) throws IOException {
    appendBatch(new ObjectColumnsRowSource(columnKinds, columns, allTimestamps, allColumnValues));
  }

  /**
   * Appends a batch of samples read from a primitive row source, distributing them across shards
   * exactly as {@link #appendBatch(long[], Object[][])} does.
   * <p>
   * Each shard receives a {@code RangeRowSource} view over the contiguous run routed to it, so the split
   * copies no sample data and allocates no per-sample index (issues #5474, #8574).
   * <p>
   * The continuous aggregates over this type are refreshed once for the whole batch, after every shard wrote its part (issue
   * #10686), see {@link #refreshContinuousAggregates()}. Also when a shard fails: the parts the other shards wrote are stored.
   */
  public void appendBatch(final TimeSeriesRowSource source) throws IOException {
    if (source.size() == 0)
      return;
    try {
      appendBatchToShards(source);
    } catch (final IOException | RuntimeException e) {
      // the parts the other shards wrote are stored and owe their refresh; a failure of the refresh itself (it logs the refresh's
      // own failures, so only a lookup could throw here) must not hide the failure of the append
      try {
        refreshContinuousAggregates();
      } catch (final RuntimeException refreshFailure) {
        e.addSuppressed(refreshFailure);
      }
      throw e;
    }
    refreshContinuousAggregates();
  }

  private void appendBatchToShards(final TimeSeriesRowSource source) throws IOException {
    final int n = source.size();

    // Fast path: a single-sample batch avoids grouping overhead.
    if (n == 1) {
      appendToOneShard(source);
      return;
    }

    // The batch is cut into shardCount contiguous runs, run k going to shard (base + k) % shardCount (issue #8574).
    // It used to be striped one row at a time, row i to shard (base + i) % shardCount, which put every row of a
    // series on ONE shard whenever the batch was time-major (all series at t, then all at t + 1) and the series
    // count a multiple of the shard count: reads for that series all landed on one shard, and a newest-first scan
    // of every other shard found no row of it to stop on. A contiguous run keeps the arrival order the caller
    // wrote, gives each shard a time slice of every series, and is what appendSamples already does per call.
    // The counter advances by the runs actually handed out, so batches smaller than the shard count still rotate
    // across every shard instead of landing on the same few each time.
    final int runs = Math.min(shardCount, n);
    final long base = appendCounter.getAndAdd(runs);

    // #4957: with an enclosing transaction on the calling thread the shard writes MUST stay in-thread (see
    // the threading note in the javadoc); routing them to shardExecutor would let each shard's own
    // begin/commit run concurrently in a foreign DatabaseContext, in an order this thread no longer sets.
    // It does NOT make the batch part of the enclosing transaction either way (#7410). The per-shard
    // grouping is kept in both cases.
    final boolean inThread = database.isTransactionActive();

    final List<CompletableFuture<Void>> futures = inThread ? null : new ArrayList<>(shardCount);

    for (int k = 0; k < runs; k++) {
      final int from = (int) ((long) n * k / runs);
      final int to = (int) ((long) n * (k + 1) / runs);

      final TimeSeriesRowSource shardSource = new RangeRowSource(source, from, to - from);
      final int shardIdx = (int) Math.floorMod(base + k, (long) shardCount);
      if (inThread) {
        shards[shardIdx].appendSamples(shardSource);
        continue;
      }

      futures.add(CompletableFuture.runAsync(() -> {
        try {
          shards[shardIdx].appendSamples(shardSource);
        } catch (final IOException e) {
          throw new CompletionException(e);
        }
      }, shardExecutor));
    }

    if (inThread)
      return;

    try {
      CompletableFuture.allOf(futures.toArray(new CompletableFuture[0])).join();
    } catch (final CompletionException e) {
      throw unwrapShardFailure(e, "Parallel batch shard write failed");
    }
  }

  /**
   * Turns the {@link CompletionException} a fan-out over {@link #shardExecutor} reports into the exception the
   * caller would have seen had the work run on its own thread.
   * <p>
   * THE POINT IS THAT A SHARD COUNT IS NOT A DIAGNOSIS (issue #8190). Every one of these fan-outs is taken only
   * when {@code shardCount > 1}: with one shard the same work runs inline and its exception reaches the caller
   * unchanged. Wrapping the cause here therefore made the SAME failure a different type depending on how the
   * type was declared - an {@code IllegalArgumentException} for a {@code columnIndex} that names no value column
   * arrived as itself, and as a 400 / {@code INVALID_ARGUMENT}, on a 1-shard type, and as an
   * {@code IOException}, and a 500 / {@code INTERNAL}, on a 4-shard one, with the real message one
   * {@code getCause()} away. An unchecked cause and an {@link Error} are therefore rethrown AS THEMSELVES, and
   * an {@code IOException} cause is returned unwrapped as it always was.
   * <p>
   * Throws rather than returns for the two unchecked cases so that every call site stays the single
   * {@code throw unwrapShardFailure(e, ...)} that makes the method's exhaustiveness visible; the returned
   * {@code IOException} is the only outcome the compiler needs the caller to handle.
   *
   * @param what the wrapper message for a checked cause that is not itself an {@code IOException}
   *
   * @return the {@code IOException} the caller must throw
   */
  private static IOException unwrapShardFailure(final CompletionException e, final String what) {
    final Throwable cause = e.getCause();
    if (cause instanceof IOException ioe)
      return ioe;
    if (cause instanceof RuntimeException re)
      throw re;
    if (cause instanceof Error err)
      throw err;
    return new IOException(what, cause);
  }

  /**
   * Queries all shards and merge-sorts results by timestamp.
   */
  public List<Object[]> query(final long fromTs, final long toTs, final int[] columnIndices,
      final TagFilter tagFilter) throws IOException {
    final List<Object[]> merged = new ArrayList<>();
    for (final TimeSeriesShard shard : shards)
      merged.addAll(shard.scanRange(fromTs, toTs, columnIndices, tagFilter));

    merged.sort(Comparator.comparingLong(row -> (long) row[0]));
    return merged;
  }

  /**
   * Queries all shards oldest-first and returns at most {@code limit} rows in ascending timestamp
   * order (issue #7336).
   * <p>
   * The bound belongs to the FETCH, which is what separates this method from {@link #query} followed by a
   * {@code subList}: every shard stops walking blocks as soon as its own limit is satisfied, so the oldest
   * {@code n} rows of a wide range cost O(shards x blocks touched) instead of O(series). {@link #iterateQuery}
   * is not a substitute - its own javadoc says so - because the sealed layer it merges materialises every
   * matching row before the first one is handed out.
   * <p>
   * The upper bound is tightened to the newest row held so far as soon as {@code limit} rows are collected, for
   * the reason {@link #queryDescending} tightens the lower one (issue #5416): samples are routed to shards
   * round-robin, so a tag can be absent from a shard entirely, and without the running bound such a shard has
   * nothing to build its own cut-off from.
   *
   * @param limit   maximum number of rows to return; {@code <= 0} means unlimited
   * @param metrics optional block-level counters, may be {@code null}. Shards are visited
   *                sequentially on the calling thread, so a single instance is safe here.
   *
   * @return rows sorted by ascending timestamp, at most {@code limit} of them
   */
  public List<Object[]> queryAscending(final long fromTs, final long toTs, final int[] columnIndices,
      final TagFilter tagFilter, final int limit, final AggregationMetrics metrics) throws IOException {
    return queryAscending(fromTs, toTs, columnIndices, tagFilter, limit, metrics, null);
  }

  /**
   * Same as above, held to {@code bounds}: the rows stay charged until the bounds are closed, since the caller holds them.
   *
   * @param bounds may be {@code null}, see {@link TimeSeriesReadBounds}
   */
  public List<Object[]> queryAscending(final long fromTs, final long toTs, final int[] columnIndices, final TagFilter tagFilter,
      final int limit, final AggregationMetrics metrics, final TimeSeriesReadBounds bounds) throws IOException {
    final TimeSeriesReadBounds.Account account = bounds != null ? bounds.open() : null;
    final int need = limit > 0 ? limit : Integer.MAX_VALUE;

    final List<Object[]> merged = new ArrayList<>();
    long upperBound = toTs;
    for (final TimeSeriesShard shard : shards) {
      final List<Object[]> shardRows = shard.scanRangeAscending(fromTs, upperBound, columnIndices, tagFilter, limit,
          metrics, account);
      if (shardRows.isEmpty())
        continue;
      merged.addAll(shardRows);
      if (merged.size() >= need) {
        TimeSeriesSealedStore.trimToAscendingLimit(merged, need, account);
        // Inclusive: rows sharing the cut-off timestamp are still eligible, ties are broken by the merge.
        upperBound = Math.min(upperBound, (long) merged.getLast()[0]);
      }
    }

    TimeSeriesSealedStore.trimToAscendingLimit(merged, need, account);
    return merged;
  }

  /**
   * Returns a merge-sorted iterator across all shards, using a min-heap to merge the per-shard iterators by
   * timestamp.
   * <p>
   * Lazy end to end (issue #9420): each shard's sealed layer is read one block at a time as the merge reaches it,
   * so the residency is one decoded block per shard plus each shard's mutable bucket, which
   * {@link TimeSeriesShard#iterateRange} reads up front and which is bounded by the bucket rather than the series.
   * It used to materialise every matching sealed row before returning, which made an unbounded
   * {@code SELECT FROM <type>} need heap for the whole range. The read holds no lock between two blocks, so it
   * shares {@link #forEachRow}'s consistency rules: a block a retention pass removed mid-read is skipped and
   * counted in {@code vanishedBlocks}, one a downsample replaced raises {@link TimeSeriesWalkCoarsenedException}.
   * <p>
   * Because the rows are produced as the iterator advances, failures can surface mid-stream, after rows were
   * already returned: an I/O error reading a later block - or the first one, read while the merge is being primed -
   * as a {@link DatabaseOperationException} rather than the {@code IOException} this method
   * declares, and a downsample as {@link TimeSeriesWalkCoarsenedException}, which every wire protocol already maps
   * to "retry the read" (issue #8166). A streaming caller must therefore end its stream with an error, never with a
   * completion, when either escapes.
   * <p>
   * A reader that folds the rows into an answer - a set of label values, a set of label combinations, an
   * aggregate - still wants {@link #forEachRow}: it needs no merge, so it holds one block in total rather than one
   * per shard (issue #7354).
   */
  public Iterator<Object[]> iterateQuery(final long fromTs, final long toTs, final int[] columnIndices,
      final TagFilter tagFilter) throws IOException {
    return iterateQuery(fromTs, toTs, columnIndices, tagFilter, null);
  }

  /**
   * {@link #iterateQuery(long, long, int[], TagFilter)}, counting what the sealed walk did into
   * {@code metrics} (issue #7717). {@code null} means "do not count" and costs nothing, as everywhere else.
   * <p>
   * This is the read the PromQL evaluation endpoints reach - {@code /prom/api/v1/query} and
   * {@code /query_range} both resolve their selectors through here - and until it took a metrics parameter
   * those two surfaces were the only {@code /ts} reads the sink could not see.
   */
  public Iterator<Object[]> iterateQuery(final long fromTs, final long toTs, final int[] columnIndices,
      final TagFilter tagFilter, final AggregationMetrics metrics) throws IOException {
    return iterateQuery(fromTs, toTs, columnIndices, tagFilter, null, metrics);
  }

  /**
   * {@link #iterateQuery(long, long, int[], TagFilter, AggregationMetrics)} returning only the rows that also pass
   * {@code fieldFilter} (issue #9612). The sealed layer skips a block whose statistics prove no sample passes and, in a
   * block it decodes, tests the primitive columns before it builds a row, so a rejected sample costs no allocation.
   *
   * @param columnIndices must be {@code null} (every column) when a field filter is given
   * @param fieldFilter   range predicates on numeric FIELD columns, may be {@code null}
   */
  public Iterator<Object[]> iterateQuery(final long fromTs, final long toTs, final int[] columnIndices,
      final TagFilter tagFilter, final FieldFilter fieldFilter, final AggregationMetrics metrics) throws IOException {
    return iterateQuery(fromTs, toTs, columnIndices, tagFilter, fieldFilter, metrics, null);
  }

  /**
   * Same as above, held to {@code bounds}: the rows of each mutable bucket and of the sealed blocks in hand are charged until they are
   * handed over, or until the bounds are closed when the iterator is left half way.
   *
   * @param bounds may be {@code null}, see {@link TimeSeriesReadBounds}
   */
  public Iterator<Object[]> iterateQuery(final long fromTs, final long toTs, final int[] columnIndices, final TagFilter tagFilter,
      final FieldFilter fieldFilter, final AggregationMetrics metrics, final TimeSeriesReadBounds bounds) throws IOException {
    if (fieldFilter != null)
      fieldFilter.validate(columns);
    final PriorityQueue<PeekableIterator> heap = new PriorityQueue<>(
        Math.max(1, shardCount), Comparator.comparingLong(it -> (long) it.peek()[0]));

    for (final TimeSeriesShard shard : shards) {
      final Iterator<Object[]> it = shard.iterateRange(fromTs, toTs, columnIndices, tagFilter, fieldFilter, metrics, bounds);
      if (it.hasNext())
        heap.add(new PeekableIterator(it));
    }

    return new Iterator<>() {
      @Override
      public boolean hasNext() {
        return !heap.isEmpty();
      }

      @Override
      public Object[] next() {
        if (heap.isEmpty())
          throw new NoSuchElementException();
        final PeekableIterator min = heap.poll();
        final Object[] row = min.next();
        if (min.hasNext())
          heap.add(min);
        return row;
      }
    };
  }

  /**
   * Hands every row matching the range and filter to {@code visitor}, shard by shard, without ever collecting them
   * (issue #7354). Returns {@code false} when the visitor asked to stop.
   * <p>
   * The read path for a question whose ANSWER is small even though the range is not: the distinct values of a TAG
   * column, the label combinations a metric carries, any fold over the rows. {@link #query} answers those by
   * merging every shard's full range into one {@code ArrayList} and sorting it by timestamp - a sort such a caller
   * then does not use - so the call allocates the whole series to produce a set of five strings.
   * <p>
   * No merge and no sort, therefore: the rows arrive shard by shard and, within a shard, sealed layer before
   * mutable. Residency is one block plus one mutable bucket rather than the series. A caller that needs the rows
   * in timestamp order wants {@link #iterateQuery}; a caller that needs them all in hand wants {@link #query}.
   *
   * @param metrics optional block-level counters, may be {@code null}
   */
  public boolean forEachRow(final long fromTs, final long toTs, final int[] columnIndices, final TagFilter tagFilter,
      final AggregationMetrics metrics, final TimeSeriesRowVisitor visitor) throws IOException {
    return forEachRow(fromTs, toTs, columnIndices, tagFilter, metrics, visitor, null);
  }

  /** Same as above, held to {@code bounds}, which may be {@code null} (see {@link TimeSeriesReadBounds}). */
  public boolean forEachRow(final long fromTs, final long toTs, final int[] columnIndices, final TagFilter tagFilter,
      final AggregationMetrics metrics, final TimeSeriesRowVisitor visitor, final TimeSeriesReadBounds bounds) throws IOException {
    for (final TimeSeriesShard shard : shards)
      if (!shard.forEachRow(fromTs, toTs, columnIndices, tagFilter, metrics, visitor, bounds))
        return false;
    return true;
  }

  /**
   * Hands {@code visitor} the distinct TAG COMBINATIONS the type carries in the range, instead of the samples
   * that carry them (issue #7710). Returns {@code false} when the visitor asked to stop.
   * <p>
   * The read path for the OTHER discovery question - {@code GET /prom/api/v1/series} asks which
   * {@code {host, region, ...}} tuples a metric has, and a tuple is the answer's unit, not a row. Nothing on disk
   * records a tuple: a sealed block's directory entry declares the distinct values of each TAG column SEPARATELY,
   * and the cross product of two such sets over-counts. But a block that declares every projected tag column as a
   * single value holds exactly one tuple, and for Prometheus data - where one block usually holds one series -
   * that is the common shape. Such a block is answered from the entry alone, with no read and no decode; every
   * other block is scanned exactly as {@link #forEachRow} would scan it.
   * <p>
   * The rows have {@link #forEachRow}'s layout for the same projection, so a caller that folds them into a set of
   * combinations - each with the earliest timestamp it was observed at - gets the answer a full scan would give.
   * A caller that needs the ROWS, or a tag filter, wants {@link #forEachRow}: this method takes no filter, for the
   * reason {@link TimeSeriesSealedStore#forEachTagCombination} gives.
   *
   * @param columnIndices the projection, in NON-timestamp column indices; every entry should name a TAG column,
   *                      since a block can only be answered from its declaration for columns that have one
   * @param metrics       optional block-level counters, may be {@code null}
   */
  public boolean forEachTagCombination(final long fromTs, final long toTs, final int[] columnIndices,
      final AggregationMetrics metrics, final TimeSeriesRowVisitor visitor) throws IOException {
    return forEachTagCombination(fromTs, toTs, columnIndices, metrics, visitor, null);
  }

  /** Same as above, held to {@code bounds}, which may be {@code null} (see {@link TimeSeriesReadBounds}). */
  public boolean forEachTagCombination(final long fromTs, final long toTs, final int[] columnIndices, final AggregationMetrics metrics,
      final TimeSeriesRowVisitor visitor, final TimeSeriesReadBounds bounds) throws IOException {
    for (final TimeSeriesShard shard : shards)
      if (!shard.forEachTagCombination(fromTs, toTs, columnIndices, metrics, visitor, bounds))
        return false;
    return true;
  }

  /**
   * The distinct values of one TAG column, across every shard, without scanning the samples that already declared
   * them (issue #7660).
   * <p>
   * {@link #forEachRow} is the right shape for a fold over the rows, but this particular fold has its answer
   * already written down: every sealed block's directory entry carries the complete distinct value set of each of
   * its TAG columns, recorded at seal time from the very rows the block holds. Unioning those entries answers the
   * sealed layer in O(blocks x cardinality) without decompressing a block, and the walk over millions of samples
   * that a Grafana label picker used to pay for on every dashboard load is left to the mutable bucket alone.
   * <p>
   * This is NOT an over-approximation, which is what kept it out of issue #7371. The returned set is exactly the
   * set a full projected scan produces - {@link TimeSeriesSealedStore#collectDistinctTagValues} spells out why the
   * declaration cannot outlive its rows, and falls back to reading the block in the one case where the declaration
   * and the scan would disagree. {@code TimeSeriesTagDictionary} is deliberately NOT consulted: its own class
   * javadoc calls it append-only, and it holds values no live sample carries once retention has expired.
   *
   * @param tagColumnName the TAG column to enumerate
   * @param out           receives the distinct values; not cleared first, so several types can fold into one set
   * @param metrics       optional counters, may be {@code null}
   *
   * @throws IllegalArgumentException when this type declares no TAG column with that name. A FIELD of the same
   *                                  name is not a label and does not answer here
   */
  public void collectDistinctTagValues(final String tagColumnName, final Set<String> out,
      final AggregationMetrics metrics) throws IOException {
    collectDistinctTagValues(tagColumnName, Long.MIN_VALUE, Long.MAX_VALUE, out, metrics);
  }

  /**
   * The same, bounded to the values carried by a row in {@code [fromTs, toTs]} (issue #7709).
   * <p>
   * Prometheus documents {@code /label/{name}/values} as answering over the requested time range, and the endpoint
   * ignored {@code start}/{@code end} entirely: a Grafana picker scoped to the last hour was offered every value
   * the type had ever held that retention had not yet expired, while the sibling {@code /series} endpoint - which
   * does read them - disagreed with it about what a range means.
   * <p>
   * The bound is nearly free on the sealed layer because the answer is resolved block by block: a block outside
   * the range is dropped on its directory entry without being touched, a block wholly inside it still answers from
   * its declaration, and only the at most two blocks that STRADDLE a bound are decompressed and filtered per row.
   * {@code Long.MIN_VALUE}/{@code Long.MAX_VALUE} - what the 3-argument overload passes - take exactly the path
   * they took before, so an unscoped request answers what it always did.
   *
   * @param fromTs lower bound, inclusive
   * @param toTs   upper bound, inclusive
   */
  public void collectDistinctTagValues(final String tagColumnName, final long fromTs, final long toTs,
      final Set<String> out, final AggregationMetrics metrics) throws IOException {
    collectDistinctTagValues(tagColumnName, fromTs, toTs, out, metrics, null);
  }

  /**
   * Same as above, held to {@code bounds}, which may be {@code null} (see {@link TimeSeriesReadBounds}): the values added to
   * {@code out} stay charged until they are closed.
   */
  public void collectDistinctTagValues(final String tagColumnName, final long fromTs, final long toTs, final Set<String> out,
      final AggregationMetrics metrics, final TimeSeriesReadBounds bounds) throws IOException {
    int schemaColumnIndex = -1;
    int nonTsColumnIndex = -1;

    int nonTsIdx = 0;
    for (int c = 0; c < columns.size(); c++) {
      final ColumnDefinition column = columns.get(c);
      if (column.getRole() == ColumnDefinition.ColumnRole.TIMESTAMP)
        continue;
      if (column.getRole() == ColumnDefinition.ColumnRole.TAG && column.getName().equals(tagColumnName)) {
        schemaColumnIndex = c;
        nonTsColumnIndex = nonTsIdx;
        break;
      }
      nonTsIdx++;
    }

    if (schemaColumnIndex < 0)
      throw new IllegalArgumentException(
          "TimeSeries type '" + typeName + "' declares no TAG column named '" + tagColumnName + "'");

    final TimeSeriesReadBounds.Account kept = bounds != null ? bounds.open() : null;
    for (final TimeSeriesShard shard : shards)
      shard.collectDistinctTagValues(schemaColumnIndex, nonTsColumnIndex, fromTs, toTs, out, metrics, bounds, kept);
  }

  /**
   * Whether any row of this type falls in {@code [fromTs, toTs]} (issue #7709).
   * <p>
   * Each shard is asked in turn and the first "yes" ends the question, so a type whose rows are spread over every
   * shard is answered by the first one. The per-shard answer costs one sealed block read at most - a block whose
   * directory entry puts it outside the range is dropped on the entry - plus, only when the sealed layer has
   * nothing to offer, the mutable-bucket pages up to the first row in range. See
   * {@link TimeSeriesShard#hasRowsInRange} for why that is a walk of its own rather than a fold of
   * {@link #forEachRow}: this used to be the latter, and issue #7897 made it pay a full mutable-bucket scan per
   * shard whatever the visitor decided (issue #7965).
   * <p>
   * This is what scopes {@code /label/__name__/values} to the requested range, which is a metric name rather than
   * a tag value and so has no declaration to read.
   */
  public boolean hasRowsInRange(final long fromTs, final long toTs, final AggregationMetrics metrics)
      throws IOException {
    return hasRowsInRange(fromTs, toTs, metrics, null);
  }

  /** Same as above, held to {@code bounds}, which may be {@code null} (see {@link TimeSeriesReadBounds}). */
  public boolean hasRowsInRange(final long fromTs, final long toTs, final AggregationMetrics metrics, final TimeSeriesReadBounds bounds)
      throws IOException {
    for (final TimeSeriesShard shard : shards)
      if (shard.hasRowsInRange(fromTs, toTs, metrics, bounds))
        return true;
    return false;
  }

  /**
   * Queries all shards newest-first and returns at most {@code limit} rows in descending timestamp
   * order (issue #5414).
   * <p>
   * Every shard is asked for its own newest {@code limit} rows and the per-shard results are merged;
   * because each shard stops walking blocks as soon as its own limit is satisfied, an unbounded
   * last-point query costs O(shards x blocks touched) instead of O(series).
   * <p>
   * The lower bound is tightened to the oldest row held so far as soon as {@code limit} rows are
   * collected (issue #5416). Samples are routed to shards round-robin, so a tag can be absent from a
   * shard entirely; without the running bound such a shard has nothing to build its own cut-off from
   * and would look at every page and block it owns.
   *
   * @param limit   maximum number of rows to return; {@code <= 0} means unlimited
   * @param metrics optional block-level counters, may be {@code null}. Shards are visited
   *                sequentially on the calling thread, so a single instance is safe here.
   *
   * @return rows sorted by descending timestamp, at most {@code limit} of them
   */
  public List<Object[]> queryDescending(final long fromTs, final long toTs, final int[] columnIndices,
      final TagFilter tagFilter, final int limit, final AggregationMetrics metrics) throws IOException {
    return queryDescending(fromTs, toTs, columnIndices, tagFilter, limit, metrics, null);
  }

  /**
   * Same as above, held to {@code bounds}: the rows stay charged until the bounds are closed, since the caller holds them.
   *
   * @param bounds may be {@code null}, see {@link TimeSeriesReadBounds}
   */
  public List<Object[]> queryDescending(final long fromTs, final long toTs, final int[] columnIndices, final TagFilter tagFilter,
      final int limit, final AggregationMetrics metrics, final TimeSeriesReadBounds bounds) throws IOException {
    final TimeSeriesReadBounds.Account account = bounds != null ? bounds.open() : null;
    final int need = limit > 0 ? limit : Integer.MAX_VALUE;

    final List<Object[]> merged = new ArrayList<>();
    long lowerBound = fromTs;
    for (final TimeSeriesShard shard : shards) {
      final List<Object[]> shardRows = shard.scanRangeDescending(lowerBound, toTs, columnIndices, tagFilter, limit,
          metrics, account);
      if (shardRows.isEmpty())
        continue;
      merged.addAll(shardRows);
      if (merged.size() >= need) {
        TimeSeriesSealedStore.trimToDescendingLimit(merged, need, account);
        // Inclusive: rows sharing the cut-off timestamp are still eligible, ties are broken by the merge.
        lowerBound = Math.max(lowerBound, (long) merged.getLast()[0]);
      }
    }

    TimeSeriesSealedStore.trimToDescendingLimit(merged, need, account);
    return merged;
  }

  /**
   * Aggregates multiple columns in a single pass, bucketed by time interval.
   * Returns only the aggregated buckets instead of all raw rows.
   * Uses block-level aggregation on sealed stores (decompresses arrays directly, no Object[] boxing).
   * Falls back to row iteration only for the small mutable bucket.
   */
  public MultiColumnAggregationResult aggregateMulti(final long fromTs, final long toTs,
      final List<MultiColumnAggregationRequest> requests, final long bucketIntervalMs,
      final TagFilter tagFilter) throws IOException {
    return aggregateMulti(fromTs, toTs, requests, bucketIntervalMs, tagFilter, null);
  }

  /**
   * Aggregates multiple columns in a single pass, bucketed by time interval.
   * Optionally populates an {@link AggregationMetrics} with timing breakdown.
   */
  public MultiColumnAggregationResult aggregateMulti(final long fromTs, final long toTs,
      final List<MultiColumnAggregationRequest> requests, final long bucketIntervalMs,
      final TagFilter tagFilter, final AggregationMetrics metrics) throws IOException {
    return aggregateMulti(fromTs, toTs, requests, bucketIntervalMs, tagFilter, metrics, 0);
  }

  /**
   * Aggregates multiple columns in a single pass, stopping as soon as the answer carries more than
   * {@code bucketCeiling} buckets (issue #7724).
   * <p>
   * The three aggregation surfaces - {@code /ts/query}, the Grafana query route and the gRPC bucket stream -
   * all refuse a response whose bucket count exceeds a configured maximum, and all of them used to enforce that
   * on the RESULT: the whole range was scanned, the whole bucket set was built, and only then was it thrown
   * away. So the cheapest shape of an abusive request - a one-millisecond bucket interval over a year, which a
   * dashboard can re-issue every few seconds - made the server do the entire scan every time.
   * <p>
   * The bound is carried into the scan instead. The sealed layer asks before each block and the mutable layer
   * before each row, so the work stops within one block of the ceiling being passed, and what comes back is a
   * result that is INCOMPLETE BY CONSTRUCTION.
   * <p>
   * <b>How far past the ceiling it goes.</b> On the sealed side, one block: the block in hand is decompressed
   * in full before the next check. On the mutable side, two ROWS - {@code TimeSeriesBucket.iterateRange}
   * prefetches, so the row that trips the ceiling is followed by one more being located before the loop
   * breaks. It is two rows and not the rest of the bucket, because that prefetch returns at the first in-range
   * row it finds and never evaluates the tag filter, so rows this loop will later reject cannot draw it
   * further either. {@code TimeSeriesAggregationCeilingTest} pins the number so a restructuring cannot
   * quietly turn it into a scan. That is safe precisely because the scan stops only once the
   * count is already ABOVE the ceiling: the caller's own after-the-fact check therefore fires on it and refuses
   * it, in the same words as before, so no partial answer can escape. The alternative shape - refusing up front
   * on {@code (toTs - fromTs) / bucketIntervalMs}, as the issue proposed - would refuse requests that succeed
   * today, because that arithmetic counts the buckets the RANGE spans and the result carries only the buckets a
   * sample landed in: a year-wide range at a one-millisecond interval over ten samples spans thirty-one billion
   * and returns ten.
   *
   * @param bucketCeiling the largest bucket count the caller will accept, {@code <= 0} for no ceiling
   */
  public MultiColumnAggregationResult aggregateMulti(final long fromTs, final long toTs,
      final List<MultiColumnAggregationRequest> requests, final long bucketIntervalMs,
      final TagFilter tagFilter, final AggregationMetrics metrics, final int bucketCeiling) throws IOException {
    return aggregateMulti(fromTs, toTs, requests, bucketIntervalMs, 0L, tagFilter, metrics, bucketCeiling);
  }

  /**
   * Same as above on a bucket grid that starts at {@code bucketOffsetMs} instead of the Unix epoch (issue #8798), so
   * weekly buckets can start on a Monday and daily ones at a local midnight. The offset is an origin REDUCED modulo the
   * interval, as {@link TimeBucketGrid#normalizeOffset} returns it.
   *
   * @param bucketOffsetMs {@code 0} for the epoch-aligned grid
   */
  public MultiColumnAggregationResult aggregateMulti(final long fromTs, final long toTs,
      final List<MultiColumnAggregationRequest> requests, final long bucketIntervalMs, final long bucketOffsetMs,
      final TagFilter tagFilter, final AggregationMetrics metrics, final int bucketCeiling) throws IOException {
    return aggregateMulti(fromTs, toTs, requests, bucketIntervalMs, bucketOffsetMs, tagFilter, null, metrics, bucketCeiling);
  }

  /**
   * Same as above over only the samples that also pass {@code fieldFilter} (issue #9612): range predicates on numeric
   * FIELD columns, judged on each sealed block's statistics before anything is read (see
   * {@link TimeSeriesSealedStore#aggregateMultiBlocks}).
   * <p>
   * A non-positive {@code bucketIntervalMs} is ONE bucket over the whole range, which is how an ungrouped aggregate is
   * answered. Every sealed block fits it, so a block wholly inside the range is answered from its statistics, and the shards
   * are read in parallel as they are for a bucketed aggregation.
   *
   * @param fieldFilter range predicates on numeric FIELD columns, may be {@code null}
   */
  public MultiColumnAggregationResult aggregateMulti(final long fromTs, final long toTs,
      final List<MultiColumnAggregationRequest> requests, final long bucketIntervalMs, final long bucketOffsetMs,
      final TagFilter tagFilter, final FieldFilter fieldFilter, final AggregationMetrics metrics, final int bucketCeiling)
      throws IOException {
    return aggregateMulti(fromTs, toTs, requests, bucketIntervalMs, bucketOffsetMs, tagFilter, fieldFilter, metrics,
        new AggregationLimits(bucketCeiling, null));
  }

  /**
   * Same as above, held to {@code limits}: what the buckets take, which is their number TIMES the number of requests, stays charged
   * until the bounds are closed.
   */
  public MultiColumnAggregationResult aggregateMulti(final long fromTs, final long toTs,
      final List<MultiColumnAggregationRequest> requests, final long bucketIntervalMs, final long bucketOffsetMs,
      final TagFilter tagFilter, final FieldFilter fieldFilter, final AggregationMetrics metrics, final AggregationLimits limits)
      throws IOException {
    final int bucketCeiling = limits.bucketCeiling();
    final TimeSeriesReadBounds bounds = limits.bounds();
    if (fieldFilter != null)
      fieldFilter.validate(columns);
    final int reqCount = requests.size();

    final BucketWindow window = bucketWindow(fromTs, toTs, bucketIntervalMs, bucketOffsetMs, bucketCeiling);
    final long firstBucket = window.firstBucket();
    final int maxBuckets = window.buckets();

    // Pre-extract column indices and types for mutable bucket iteration
    final int[] columnIndices = new int[reqCount];
    final boolean[] isCount = new boolean[reqCount];
    for (int r = 0; r < reqCount; r++) {
      columnIndices[r] = requests.get(r).columnIndex();
      isCount[r] = requests.get(r).type() == AggregationType.COUNT;
    }
    // Requests over an integral column are kept exact, as longs (issues #9718, #9720)
    final boolean[] exact = exactRequests(requests);

    // Process sealed stores in parallel when there are multiple shards with data. Without a bucket interval the answer is one
    // bucket, which each shard accumulates in a map-mode result of its own (issue #9612). The work goes to this engine's own
    // shardExecutor, never to the common ForkJoinPool (see QueryEngineManager), so an ungrouped count(*) - now on this path -
    // cannot starve user code sharing that pool
    final boolean bucketed = bucketIntervalMs > 0;
    final long singleBucketTs = singleBucketAnchor(fromTs);
    if (shardCount > 1 && (maxBuckets > 0 || !bucketed)) {
      @SuppressWarnings("unchecked")
      final CompletableFuture<MultiColumnAggregationResult>[] futures = new CompletableFuture[shardCount];

      // Acquire all shard compaction read locks on the calling thread (which has the database
      // transaction context) before dispatching futures. This prevents compaction from
      // completing between the sealed reads (in futures) and the mutable reads (on the calling
      // thread), which would cause data loss: sealed would see the old state and mutable would
      // be empty after compaction cleared it.
      // Worker threads only read sealed stores (no transaction required); mutable reads happen
      // on the calling thread after futures complete.
      for (int s = 0; s < shardCount; s++)
        shards[s].getCompactionLock().readLock().lock();
      try {
        final AggregationMetrics[] shardMetricsArr = metrics != null ? new AggregationMetrics[shardCount] : null;
        for (int s = 0; s < shardCount; s++) {
          final TimeSeriesShard shard = shards[s];
          final AggregationMetrics shardMetrics = metrics != null ? new AggregationMetrics() : null;
          if (shardMetricsArr != null)
            shardMetricsArr[s] = shardMetrics;
          futures[s] = CompletableFuture.supplyAsync(() -> {
            try {
              final MultiColumnAggregationResult shardResult = bucketed
                  ? new MultiColumnAggregationResult(requests, firstBucket, bucketIntervalMs, maxBuckets, exact)
                  : new MultiColumnAggregationResult(requests, exact);
              // Each shard stops at the ceiling on its own. Buckets only ever union across shards, so a shard
              // that has passed it guarantees the merged total has too (issue #7724).
              //
              // The ceiling is given to each shard WHOLE rather than divided by their number, which makes this
              // path's worst case O(shards x ceiling) instead of O(ceiling): every shard may scan its way to
              // the ceiling before any of them stops. That is deliberate. Dividing would be unsound, not merely
              // tighter - the buckets of different shards overlap, so a shard legitimately holding more than
              // ceiling/N of them is not evidence that the UNION is over the ceiling, and stopping it would
              // refuse a request whose real answer fits. The bound stays a bound either way, and it is the one
              // that cannot refuse an answer the caller was entitled to.
              shardResult.setBucketCeiling(bucketCeiling);
              if (bounds != null)
                shardResult.setReadAccount(bounds.open());
              shard.getSealedStore()
                  .aggregateMultiBlocks(fromTs, toTs, requests, bucketIntervalMs, bucketOffsetMs, shardResult, shardMetrics, tagFilter, fieldFilter);
              return shardResult;
            } catch (final IOException e) {
              throw new CompletionException(e);
            }
          }, shardExecutor);
        }

        // Wait for all sealed reads to complete
        try {
          CompletableFuture.allOf(futures).join();
        } catch (final CompletionException e) {
          throw unwrapShardFailure(e, "Parallel shard aggregation failed");
        }

        // Merge metrics after all futures have completed (avoids race condition)
        if (shardMetricsArr != null)
          for (final AggregationMetrics sm : shardMetricsArr)
            metrics.mergeFrom(sm);

        final MultiColumnAggregationResult result = futures[0].join();
        final TimeSeriesReadBounds.Account account = result.getReadAccount();
        for (int s = 1; s < shardCount; s++) {
          final MultiColumnAggregationResult shardResult = futures[s].join();
          futures[s] = null;
          result.mergeFrom(shardResult);
          shardResult.releaseReadAccount();
        }

        // Process mutable buckets on the calling thread (has both transaction context and the
        // compaction read locks acquired above, so compaction cannot clear mutable data now)
        final double[] rowValues = new double[reqCount];
        final long[] rowLongs = new long[reqCount];
        for (final TimeSeriesShard shard : shards) {
          if (result.isOverBucketCeiling())
            break;
          final Iterator<Object[]> mutableIter = shard.getMutableBucket().iterateRange(fromTs, toTs, null, metrics);
          while (mutableIter.hasNext()) {
            if (result.isOverBucketCeiling())
              break;
            if (account != null)
              account.tick(reqCount);
            final Object[] row = mutableIter.next();
            if (tagFilter != null && !tagFilter.matches(row))
              continue;
            if (fieldFilter != null && !fieldFilter.matches(row))
              continue;
            final long ts = (long) row[0];
            final long bucketTs = bucketed ? TimeBucketGrid.bucketStart(ts, bucketIntervalMs, bucketOffsetMs) : singleBucketTs;
            for (int r = 0; r < reqCount; r++) {
              rowValues[r] = mutableSample(row, columnIndices[r], isCount[r]);
              rowLongs[r] = exact[r] ? exactSample(row, columnIndices[r]) : 0L;
            }
            result.accumulateRow(bucketTs, rowValues, rowLongs);
          }
        }

        result.finalizeAvg();
        if (metrics != null)
          metrics.addOverflowBuckets(result.getOverflowBucketCount());
        return result;
      } finally {
        for (int s = 0; s < shardCount; s++)
          shards[s].getCompactionLock().readLock().unlock();
      }

    } else {
      // Sequential path: single shard or no flat mode
      final MultiColumnAggregationResult result = maxBuckets > 0
          ? new MultiColumnAggregationResult(requests, firstBucket, bucketIntervalMs, maxBuckets, exact)
          : new MultiColumnAggregationResult(requests, exact);
      result.setBucketCeiling(bucketCeiling);
      final TimeSeriesReadBounds.Account account = bounds != null ? bounds.open() : null;
      result.setReadAccount(account);

      final double[] rowValues = new double[reqCount];
      final long[] rowLongs = new long[reqCount];

      for (final TimeSeriesShard shard : shards) {
        if (result.isOverBucketCeiling())
          break;
        // Hold the compaction read lock for sealed+mutable reads to prevent data loss
        // if compaction completes between reading the two layers.
        shard.getCompactionLock().readLock().lock();
        try {
          shard.getSealedStore().aggregateMultiBlocks(fromTs, toTs, requests, bucketIntervalMs, bucketOffsetMs, result, metrics, tagFilter,
              fieldFilter);

          final Iterator<Object[]> mutableIter = shard.getMutableBucket().iterateRange(fromTs, toTs, null, metrics);
          while (mutableIter.hasNext()) {
            if (result.isOverBucketCeiling())
              break;
            if (account != null)
              account.tick(reqCount);
            final Object[] row = mutableIter.next();
            if (tagFilter != null && !tagFilter.matches(row))
              continue;
            if (fieldFilter != null && !fieldFilter.matches(row))
              continue;
            final long ts = (long) row[0];
            final long bucketTs = bucketed ? TimeBucketGrid.bucketStart(ts, bucketIntervalMs, bucketOffsetMs) : singleBucketTs;

            for (int r = 0; r < reqCount; r++) {
              rowValues[r] = mutableSample(row, columnIndices[r], isCount[r]);
              rowLongs[r] = exact[r] ? exactSample(row, columnIndices[r]) : 0L;
            }

            result.accumulateRow(bucketTs, rowValues, rowLongs);
          }
        } finally {
          shard.getCompactionLock().readLock().unlock();
        }
      }

      result.finalizeAvg();
      if (metrics != null)
        metrics.addOverflowBuckets(result.getOverflowBucketCount());
      return result;
    }
  }

  /** How many tag columns one grouped aggregation may group by: the sealed layer packs their dictionary indices 16 bits apiece into a long. */
  public static final int MAX_GROUP_COLUMNS = 4;

  /**
   * {@link #aggregateMulti} grouped by the values of one or more TAG columns, one group per distinct tag combination
   * (issue #9489). Each group is bucketed by time exactly as {@code aggregateMulti} would bucket the samples of that
   * combination alone, in a single pass over the data: a block is decoded once however many series it interleaves.
   *
   * @param groupColumns   the grouping columns as NON-timestamp column indices (the numbering {@link TagFilter} uses); each must be
   *                       a dictionary-coded TAG, at most {@link #MAX_GROUP_COLUMNS} of them
   * @param bucketIntervalMs the bucket width, {@code <= 0} for one bucket per group over the whole range
   * @param bucketCeiling  the largest number of result rows the caller will accept, {@code <= 0} for none; as in
   *                       {@link #aggregateMulti}, the scan stops once the answer is past it. The ceiling is a sum over every group, asked
   *                       once per block on the sealed side and every 1024 rows on the mutable side, so the answer can overshoot it by
   *                       about a block per shard before the scan stops
   */
  public GroupedAggregationResult aggregateGrouped(final long fromTs, final long toTs, final List<MultiColumnAggregationRequest> requests,
      final long bucketIntervalMs, final long bucketOffsetMs, final int[] groupColumns, final TagFilter tagFilter,
      final AggregationMetrics metrics, final int bucketCeiling) throws IOException {
    return aggregateGrouped(fromTs, toTs, requests, bucketIntervalMs, bucketOffsetMs, groupColumns, tagFilter, null, metrics, bucketCeiling);
  }

  /**
   * Same as above over only the samples that also pass {@code fieldFilter} (issue #9612).
   *
   * @param fieldFilter range predicates on numeric FIELD columns, may be {@code null}
   */
  public GroupedAggregationResult aggregateGrouped(final long fromTs, final long toTs, final List<MultiColumnAggregationRequest> requests,
      final long bucketIntervalMs, final long bucketOffsetMs, final int[] groupColumns, final TagFilter tagFilter,
      final FieldFilter fieldFilter, final AggregationMetrics metrics, final int bucketCeiling) throws IOException {
    return aggregateGrouped(fromTs, toTs, requests, bucketIntervalMs, bucketOffsetMs, groupColumns, tagFilter, fieldFilter, metrics,
        new AggregationLimits(bucketCeiling, null));
  }

  /** Same as above, held to {@code limits} as {@link #aggregateMulti} is: the groups and the buckets of each stay charged until they are closed. */
  public GroupedAggregationResult aggregateGrouped(final long fromTs, final long toTs, final List<MultiColumnAggregationRequest> requests,
      final long bucketIntervalMs, final long bucketOffsetMs, final int[] groupColumns, final TagFilter tagFilter,
      final FieldFilter fieldFilter, final AggregationMetrics metrics, final AggregationLimits limits) throws IOException {
    final int bucketCeiling = limits.bucketCeiling();
    final TimeSeriesReadBounds bounds = limits.bounds();
    if (fieldFilter != null)
      fieldFilter.validate(columns);
    if (groupColumns.length == 0 || groupColumns.length > MAX_GROUP_COLUMNS)
      throw new IllegalArgumentException("A grouped aggregation groups by 1 to " + MAX_GROUP_COLUMNS + " tag column(s), not " + groupColumns.length);

    final int reqCount = requests.size();
    final BucketWindow window = bucketIntervalMs > 0 ? bucketWindow(fromTs, toTs, bucketIntervalMs, bucketOffsetMs, bucketCeiling)
        : new BucketWindow(0, 0);
    final long firstBucket = window.firstBucket();
    final int buckets = window.buckets();

    final int[] columnIndices = new int[reqCount];
    final boolean[] isCount = new boolean[reqCount];
    for (int r = 0; r < reqCount; r++) {
      columnIndices[r] = requests.get(r).columnIndex();
      isCount[r] = requests.get(r).type() == AggregationType.COUNT;
    }

    final boolean[] exact = exactRequests(requests);

    // Row position of each grouping column: a mutable row is the timestamp followed by every other column in schema order
    final int[] groupRowIndices = new int[groupColumns.length];
    for (int g = 0; g < groupColumns.length; g++)
      groupRowIndices[g] = groupColumns[g] + 1;

    final long singleBucketTs = singleBucketAnchor(fromTs);

    final GroupedAggregationResult result;
    for (int s = 0; s < shardCount; s++)
      shards[s].getCompactionLock().readLock().lock();
    try {
      if (shardCount > 1) {
        // Sealed stores are read in parallel, one partial answer per shard; the mutable buckets follow on the calling thread, which holds
        // every compaction read lock so no compaction can seal the rows they hold in the meantime (see aggregateMulti)
        @SuppressWarnings("unchecked")
        final CompletableFuture<GroupedAggregationResult>[] futures = new CompletableFuture[shardCount];
        final AggregationMetrics[] shardMetrics = metrics != null ? new AggregationMetrics[shardCount] : null;
        for (int s = 0; s < shardCount; s++) {
          final TimeSeriesShard shard = shards[s];
          final AggregationMetrics shardMetric = metrics != null ? new AggregationMetrics() : null;
          if (shardMetrics != null)
            shardMetrics[s] = shardMetric;
          futures[s] = CompletableFuture.supplyAsync(() -> {
            try {
              final GroupedAggregationResult shardResult = new GroupedAggregationResult(requests, firstBucket, bucketIntervalMs, buckets, exact);
              shardResult.setBucketCeiling(bucketCeiling);
              if (bounds != null)
                shardResult.setReadAccount(bounds.open());
              shard.getSealedStore()
                  .aggregateGroupedBlocks(fromTs, toTs, requests, bucketIntervalMs, bucketOffsetMs, groupColumns, shardResult, shardMetric, tagFilter,
                      fieldFilter);
              return shardResult;
            } catch (final IOException e) {
              throw new CompletionException(e);
            }
          }, shardExecutor);
        }
        try {
          CompletableFuture.allOf(futures).join();
        } catch (final CompletionException e) {
          throw unwrapShardFailure(e, "Parallel shard aggregation failed");
        }
        if (shardMetrics != null)
          for (final AggregationMetrics sm : shardMetrics)
            metrics.mergeFrom(sm);

        result = futures[0].join();
        for (int s = 1; s < shardCount; s++)
          result.mergeFrom(futures[s].join());
        for (final TimeSeriesShard shard : shards)
          if (!result.isOverBucketCeiling())
            accumulateMutableGroups(shard, fromTs, toTs, requests, columnIndices, isCount, exact, bucketIntervalMs, bucketOffsetMs,
                singleBucketTs, groupRowIndices, tagFilter, fieldFilter, metrics, result);
      } else {
        result = new GroupedAggregationResult(requests, firstBucket, bucketIntervalMs, buckets, exact);
        result.setBucketCeiling(bucketCeiling);
        if (bounds != null)
          result.setReadAccount(bounds.open());
        final TimeSeriesShard shard = shards[0];
        shard.getSealedStore()
            .aggregateGroupedBlocks(fromTs, toTs, requests, bucketIntervalMs, bucketOffsetMs, groupColumns, result, metrics, tagFilter, fieldFilter);
        if (!result.isOverBucketCeiling())
          accumulateMutableGroups(shard, fromTs, toTs, requests, columnIndices, isCount, exact, bucketIntervalMs, bucketOffsetMs,
              singleBucketTs, groupRowIndices, tagFilter, fieldFilter, metrics, result);
      }
    } finally {
      for (int s = 0; s < shardCount; s++)
        shards[s].getCompactionLock().readLock().unlock();
    }

    result.finalizeAvg();
    return result;
  }

  /** Folds the rows still in a shard's mutable bucket into a grouped aggregation. */
  private void accumulateMutableGroups(final TimeSeriesShard shard, final long fromTs, final long toTs,
      final List<MultiColumnAggregationRequest> requests, final int[] columnIndices, final boolean[] isCount, final boolean[] exact,
      final long bucketIntervalMs, final long bucketOffsetMs, final long singleBucketTs, final int[] groupRowIndices, final TagFilter tagFilter,
      final FieldFilter fieldFilter, final AggregationMetrics metrics, final GroupedAggregationResult result) throws IOException {
    final int reqCount = requests.size();
    final double[] rowValues = new double[reqCount];
    final long[] rowLongs = new long[reqCount];
    // One array for every row: groupFor only reads it, and copies it when the group is new
    final String[] values = new String[groupRowIndices.length];
    final Iterator<Object[]> mutableIter = shard.getMutableBucket().iterateRange(fromTs, toTs, null, metrics);
    final TimeSeriesReadBounds.Account account = result.getReadAccount();
    int sinceCeilingCheck = 0;
    while (mutableIter.hasNext()) {
      // The ceiling is a sum over every group, so it is asked every so many rows rather than for each one
      if ((++sinceCeilingCheck & 1023) == 0 && result.isOverBucketCeiling())
        break;
      if (account != null)
        account.tick(reqCount);
      final Object[] row = mutableIter.next();
      if (tagFilter != null && !tagFilter.matches(row))
        continue;
      if (fieldFilter != null && !fieldFilter.matches(row))
        continue;

      // The text a sealed block's dictionary holds for the value: null is stored as the empty string
      for (int g = 0; g < values.length; g++) {
        final Object tag = row[groupRowIndices[g]];
        values[g] = tag != null ? tag.toString() : "";
      }

      for (int r = 0; r < reqCount; r++) {
        rowValues[r] = mutableSample(row, columnIndices[r], isCount[r]);
        rowLongs[r] = exact[r] ? exactSample(row, columnIndices[r]) : 0L;
      }
      final long ts = (long) row[0];
      result.groupFor(values).accumulateRow(bucketIntervalMs > 0 ? TimeBucketGrid.bucketStart(ts, bucketIntervalMs, bucketOffsetMs) : singleBucketTs,
          rowValues, rowLongs);
    }
  }

  /**
   * The bucket window an aggregation sizes its flat arrays by (see {@link BucketWindow}); a window too wide for a flat array makes
   * the result fall back to map mode.
   */
  private BucketWindow bucketWindow(final long fromTs, final long toTs, final long bucketIntervalMs, final long bucketOffsetMs,
      final int bucketCeiling) throws IOException {
    // Determine actual data range to size flat arrays correctly.
    //
    // This scan runs WITHOUT the per-shard compaction read locks on purpose - they are acquired further
    // down, around the reads that actually produce the numbers. A compaction, or a fresh append, can
    // therefore slip in between the estimate and the reads. That is deliberate and safe: the estimate
    // only decides how wide the flat window is, and MultiColumnAggregationResult parks anything landing
    // outside it in its overflow map rather than dropping it (issue #6937). Taking the locks here would
    // hold them across the whole aggregation for no correctness gain, just contention with the writers.
    long actualMin = Long.MAX_VALUE;
    long actualMax = Long.MIN_VALUE;
    final boolean useFlatMode = bucketIntervalMs > 0;
    if (useFlatMode) {
      for (final TimeSeriesShard shard : shards) {
        final TimeSeriesSealedStore ss = shard.getSealedStore();
        if (ss.getBlockCount() > 0) {
          if (ss.getGlobalMinTimestamp() < actualMin)
            actualMin = ss.getGlobalMinTimestamp();
          if (ss.getGlobalMaxTimestamp() > actualMax)
            actualMax = ss.getGlobalMaxTimestamp();
        }

        // The mutable bucket carries everything appended since the last compaction and is NOT bounded
        // by the sealed range - compaction is driven by the maintenance scheduler, not by sample
        // timestamps, so the un-sealed tail can span an arbitrary number of buckets. Sizing the flat
        // array from the sealed stores alone made every sample past that range resolve to an
        // out-of-range index and vanish without an error (issue #6937).
        // One header-page read for the pair, so the two bounds are a consistent snapshot.
        final long[] mutableRange = shard.getMutableBucket().getMinMaxTimestamps();
        // Empty markers are Long.MAX_VALUE / Long.MIN_VALUE, so an empty bucket never widens anything.
        if (mutableRange[0] <= mutableRange[1]) {
          if (mutableRange[0] < actualMin)
            actualMin = mutableRange[0];
          if (mutableRange[1] > actualMax)
            actualMax = mutableRange[1];
        }
      }
      // Clamp to query range
      if (fromTs != Long.MIN_VALUE && fromTs > actualMin)
        actualMin = fromTs;
      if (toTs != Long.MAX_VALUE && toTs < actualMax)
        actualMax = toTs;
    }

    final long firstBucket;
    final int maxBuckets;
    if (useFlatMode && actualMin <= actualMax) {
      firstBucket = TimeBucketGrid.bucketStart(actualMin, bucketIntervalMs, bucketOffsetMs);
      final long computedBuckets = Math.floorDiv(actualMax - firstBucket, bucketIntervalMs) + 2;
      // #7476: a window far wider than the ceiling holds only a sparse answer, which the map mode keeps for what it has
      if (computedBuckets > MultiColumnAggregationResult.MAX_FLAT_BUCKETS
          || (bucketCeiling > 0 && computedBuckets > FLAT_WINDOW_PER_CEILING * bucketCeiling))
        // Will trigger map-mode fallback in MultiColumnAggregationResult constructor
        maxBuckets = MultiColumnAggregationResult.MAX_FLAT_BUCKETS + 1;
      else
        maxBuckets = (int) computedBuckets;
    } else {
      firstBucket = 0;
      maxBuckets = 0;
    }

    return new BucketWindow(firstBucket, maxBuckets);
  }

  /**
   * @param buckets {@code 0} for an unbucketed query or an empty store, and {@code MAX_FLAT_BUCKETS + 1} for a window too wide for a
   *                flat array
   */
  private record BucketWindow(long firstBucket, int buckets) {
  }

  /**
   * Per request, whether it is kept EXACT (issues #9718, #9720): a MIN/MAX/SUM/AVG over a column that stores exact integers -
   * the integral, boolean and datetime types - whose answer a double would round past 2^53.
   */
  boolean[] exactRequests(final List<MultiColumnAggregationRequest> requests) {
    final boolean[] exact = new boolean[requests.size()];
    for (int r = 0; r < requests.size(); r++) {
      final MultiColumnAggregationRequest request = requests.get(r);
      if (request.type() == AggregationType.COUNT)
        continue;
      final ColumnDefinition column = rowColumn(request.columnIndex());
      exact[r] = column != null && column.storesExactIntegers();
    }
    return exact;
  }

  /**
   * The column at position {@code rowIndex} of an engine row - the timestamp at 0, then every other column in schema order - or
   * {@code null} for a position that names none.
   */
  private ColumnDefinition rowColumn(final int rowIndex) {
    int nonTs = 0;
    for (final ColumnDefinition column : columns) {
      if (column.getRole() == ColumnDefinition.ColumnRole.TIMESTAMP)
        continue;
      if (++nonTs == rowIndex)
        return column;
    }
    return null;
  }

  /**
   * The {@code long} one MUTABLE row contributes to an exact request: the sample itself, read only when
   * {@link #mutableSample} says the row has one (issue #9721).
   */
  private static long exactSample(final Object[] row, final int columnIndex) {
    return columnIndex < row.length && row[columnIndex] != null ? ColumnDefinition.integerValueOf(row[columnIndex]) : 0L;
  }

  /**
   * The value one MUTABLE row contributes to one aggregation request, unboxed the way the sealed layer unboxes
   * the same sample (issue #7725).
   * <p>
   * {@code columnIndex} indexes the ROW directly, which is what {@link MultiColumnAggregationRequest} has
   * always documented itself to carry. The sealed layer maps the same number back to a schema column, so the
   * two halves answer the same column for the same request whatever position the declaration gives the
   * TIMESTAMP column (issue #8140).
   * <p>
   * A COUNT contributes one per row without reading the column at all, matching the sealed layer, which does
   * not even resolve a schema index for such a request. Everything else goes through
   * {@link TimeSeriesNaN#asMeasurement(Object)}, whose javadoc carries the reason the two layers have to agree.
   * <p>
   * The width guard answers {@link TimeSeriesNaN#ABSENT} rather than zero for a request whose column index the
   * row does not reach: absence is what "this row carries no such column" means, and an aggregate skips it.
   * It should not be reachable - a mutable row carries the timestamp followed by every non-timestamp column in
   * schema order, so its length is the schema's - and it is kept because the alternative to a gap here is an
   * {@link ArrayIndexOutOfBoundsException} out of a read path.
   */
  private static double mutableSample(final Object[] row, final int columnIndex, final boolean isCount) {
    if (isCount)
      return 1.0;
    return columnIndex < row.length ? TimeSeriesNaN.asMeasurement(row[columnIndex]) : TimeSeriesNaN.ABSENT;
  }

  /**
   * Triggers compaction on all shards.
   */
  public void compactAll() throws IOException {
    for (final TimeSeriesShard shard : shards)
      shard.compact();
  }

  /**
   * Merges the small sealed blocks every shard has accumulated into full-size ones (issue #8794). Run it after
   * {@link #compactAll()}: that is what creates them, one per shard per pass, when the feed is slower than a block
   * per pass. Lossless, and a no-op on a store with nothing to merge.
   */
  public void mergeSmallBlocks() throws IOException {
    mergeSmallBlocks(1);
  }

  /**
   * Same, but a shard is rewritten only when the pass removes at least {@code minBlocksSaved} blocks: a pass copies the
   * whole sealed file and, under HA, ships it, so the maintenance scheduler lets a handful of small blocks accumulate
   * instead of rewriting a large store every minute to fold two of them.
   */
  public void mergeSmallBlocks(final int minBlocksSaved) throws IOException {
    for (final TimeSeriesShard shard : shards)
      shard.mergeSmallBlocks(minBlocksSaved);
  }

  /**
   * Applies retention policy: removes every sealed sample older than the given timestamp, dropping the blocks entirely older
   * and rewriting every block that straddles it from the samples it keeps (issue #12887).
   * Note: this only truncates sealed stores. To ensure mutable bucket data is also
   * covered, call {@link #compactAll()} before this method.
   * <p>
   * Under HA this runs only on the leader (the wrapper's runWithCompactionReplication returns false on
   * followers) and ships the rewritten sealed bytes of any shard whose store actually changed, so
   * followers stay consistent without independently truncating.
   */
  public void applyRetention(final long cutoffTimestamp) throws IOException {
    runSealedMaintenanceReplicated(shard -> shard.getSealedStore().truncateBefore(cutoffTimestamp));
  }

  /**
   * Applies retention the way the maintenance scheduler does: as {@link #applyRetention(long)}, except that a block straddling the
   * cutoff is rewritten only when at least half of its samples are older than the cutoff, or its oldest sample is older than the
   * cutoff by a whole {@code retentionMs} more (see {@link TimeSeriesSealedStore#truncateBefore(long, long)}). A rewrite copies the
   * whole sealed file, so a pass does not make one for the few samples that expired since the last pass; an expired sample stays at
   * most one extra retention period.
   *
   * @param retentionMs the retention period of the type, positive
   *
   * @throws IllegalArgumentException if {@code retentionMs} is not positive: {@code cutoffTimestamp - retentionMs} would then be at
   *                                  or past the cutoff, and every straddling block would be rewritten on every pass
   */
  public void applyRetention(final long cutoffTimestamp, final long retentionMs) throws IOException {
    if (retentionMs <= 0)
      throw new IllegalArgumentException("Retention period must be positive, got " + retentionMs);
    // held at the smallest timestamp rather than wrapped around by a retention longer than the clock goes back
    final long staleBefore = cutoffTimestamp < Long.MIN_VALUE + retentionMs ? Long.MIN_VALUE : cutoffTimestamp - retentionMs;
    runSealedMaintenanceReplicated(shard -> shard.getSealedStore().truncateBefore(cutoffTimestamp, staleBefore));
  }

  /**
   * Removes every sample with a timestamp in {@code [fromTs, toTs]} whose tags satisfy {@code tagFilter}, from the mutable pages and
   * the sealed blocks of every shard, and answers how many it removed (issue #10342). The shape time series databases support: a time
   * range and equalities on tags. A sample is never updated; arbitrary predicates on the value columns are not supported.
   * <p>
   * <b>A maintenance operation, not a record write.</b> It does not take part in the caller's transaction, as the append does not
   * (issue #7410): the samples are gone, durably, when this returns, and a rollback of the transaction the caller has open does not
   * bring them back. The rewrite of the sealed file runs outside any transaction, like retention and downsampling, and cannot be
   * undone by one.
   * <p>
   * Under HA it runs on the leader and ships, in one replication unit, the mutable pages it rewrote and the sealed bytes of every shard
   * it changed, as a compaction does. A node that is not the leader refuses at once with a {@link NeedRetryException} that is not
   * retryable on this node. A session another maintenance pass holds is waited for, a few seconds at most, then refused with a
   * {@link NeedRetryException}: nothing was deleted by an attempt that did not run. The sealed-file rewrite of every shard is owned
   * before the session is opened, so a statement that has to wait for a compaction or a downsample of a shard waits with no session
   * open, which would hold up every commit of an HA leader (issue #13344).
   * <p>
   * A shard that fails (a disk, a page conflict that outlasts its retries) stops the statement: the shards before it are done, and the
   * session ends normally and publishes them (their pages and sealed bytes), so the followers hold what this node holds; the failure is
   * thrown after that. Deleting what is already gone deletes nothing, so a statement that failed half way can be run again.
   * <p>
   * Readers are held off for the rewrite of a shard (the compaction write lock, as retention holds it), and a long read that straddles
   * it fails with {@link TimeSeriesWalkCoarsenedException} rather than answer from blocks that no longer exist. A delete with a tag
   * filter decodes every block that overlaps its range, and holds the shard for as long as that takes.
   *
   * The continuous aggregates over this type are refreshed when samples were removed (issue #10686), see
   * {@link #refreshContinuousAggregates()}: once the transaction open on the calling thread commits, or at once with none.
   *
   * @param tagFilter the tag conditions, or {@code null} for samples of any tags
   *
   * @return how many samples were removed
   */
  public long deleteSamples(final long fromTs, final long toTs, final TagFilter tagFilter) throws IOException {
    if (fromTs > toTs)
      return 0L;

    final DatabaseInternal db = database.getWrappedDatabaseInstance();
    // A follower never gets the replication session: a statement that reaches one (a client-managed transaction runs on the follower
    // it is open on) is refused at once, and a retry on this node is refused again, so the error says it is not worth one
    if (!db.isLeader())
      throw new NeedRetryException("Cannot delete the samples of the TIMESERIES type '" + typeName + "' on this node: it is not the "
          + "leader of the cluster. Nothing was deleted: run the statement on the leader") {
        @Override
        public boolean isRetryableOnThisNode() {
          return false;
        }
      };

    final long[] deleted = new long[1];
    // the shard a delete failed on, with its failure: the shards before it are done and the session publishes them
    final int[] failedShard = { -1 };
    final IOException[] ioFailure = new IOException[1];
    final RuntimeException[] runtimeFailure = new RuntimeException[1];
    boolean ran = false;
    try {
      for (int attempt = 0; attempt < DELETE_SESSION_ATTEMPTS && !ran; attempt++) {
        if (attempt > 0) {
          // the leadership can move while waiting: then the wait is over
          if (!db.isLeader())
            break;
          RetryBackoff.sleep(attempt - 1, 20L, 500L);
        }
        deleted[0] = 0L;
        failedShard[0] = -1;
        ioFailure[0] = null;
        runtimeFailure[0] = null;
        // The rewrite of every shard is owned BEFORE the session is opened, and for this attempt only: a session open while the
        // statement waits for the mutex of a shard a compaction or a downsample holds stalls every commit of an HA leader behind it
        // (issue #13344), and the mutexes are not kept through the pause between two attempts, which would keep a compaction waiting
        // for as long as the sessions of other passes are held
        final int owned = ownRewriteOfEveryShard();
        try {
          // One session for all shards, like retention: the pages and the sealed bytes of the whole statement are one replication unit
          ran = db.runWithCompactionReplication(() -> {
            for (final TimeSeriesShard shard : shards) {
              // Not thrown out of the session: the shards before this one have committed their pages into the session's buffer, and a
              // session that ends in an exception is not published, so under HA the followers would keep samples this node deleted
              // while the wrapper quarantined this database to resync it. The session ends normally, publishes what is done, and the
              // failure is thrown below, once the followers hold what the leader holds.
              try {
                shard.runSealedRewrite(() -> deleted[0] += shard.deleteSamplesLocked(fromTs, toTs, tagFilter));
              } catch (final IOException e) {
                failedShard[0] = shard.getShardIndex();
                ioFailure[0] = e;
                break;
              } catch (final RuntimeException e) {
                failedShard[0] = shard.getShardIndex();
                runtimeFailure[0] = e;
                break;
              }
            }
            // Inside the session, so the schema it publishes carries the record: a follower that becomes the leader refreshes the
            // aggregates with it. After the shards, so a delete that removed nothing leaves the aggregates alone; a shard that failed
            // may have removed samples its count does not include
            if (deleted[0] > 0L || failedShard[0] >= 0)
              invalidateContinuousAggregates(fromTs, toTs);
            return true;
          });
        } finally {
          releaseRewriteOfEveryShard(owned);
        }
      }
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IOException("Deleting samples of type " + typeName + " interrupted", e);
    }
    if (!ran) {
      // so an operator who sees the statement refused can tell why: the session is held by a maintenance pass, or the leadership moved
      LogManager.instance().log(this, Level.WARNING,
          "Gave up deleting samples of the TIMESERIES type '%s': the replication session stayed held by another maintenance pass (a "
              + "compaction, a retention, a delete) or the leadership moved; nothing was deleted by the attempts that did not run", null,
          typeName);
      throw new NeedRetryException("Cannot delete the samples of the TIMESERIES type '" + typeName + "' now: another maintenance pass "
          + "(a compaction, a retention, a delete) holds the replication session, or the leadership moved. Nothing was deleted: run the "
          + "statement again");
    }
    // published, for every shard the statement got through: the sealed files it rewrote, or that an earlier one failed to ship, are on
    // the followers. The shard it failed on keeps its marker (its sealed bytes may not have been recorded), the ones after it were not
    // visited and keep theirs
    for (final TimeSeriesShard shard : shards)
      if (failedShard[0] < 0 || shard.getShardIndex() < failedShard[0])
        shard.sealedDeletePublished();
    if (ioFailure[0] != null)
      throw ioFailure[0];
    if (runtimeFailure[0] != null)
      throw runtimeFailure[0];
    // refreshed here and not by the statement, so the engine API and TRUNCATE TYPE refresh them too (issue #10686). A delete that
    // failed part way threw above and refreshes nothing: the range is recorded all the same, and the next refresh (the next append
    // triggers one) recomputes it
    if (deleted[0] > 0L)
      refreshContinuousAggregates();
    return deleted[0];
  }

  /**
   * Tells the continuous aggregates over this type that samples in {@code [fromTs, toTs]} were removed, so their next refresh
   * recomputes the buckets of that range (issue #10428), and saves the schema that holds the record. Without it the buckets behind
   * the watermark of an aggregate kept the samples for good.
   */
  private void invalidateContinuousAggregates(final long fromTs, final long toTs) {
    final LocalSchema schema = (LocalSchema) database.getSchema();
    boolean invalidated = false;
    for (final ContinuousAggregate aggregate : schema.getContinuousAggregates())
      // a range inside the one already recorded changes nothing the schema holds: no write for it
      // by the engine and not by name: the name this engine reports changes only once a rename is published (#10749), an aggregate
      // follows the rename as it happens (#10096)
      if (aggregate instanceof ContinuousAggregateImpl impl
          && schema.getTypeOrNull(impl.getSourceTypeName()) instanceof LocalTimeSeriesType sourceType && sourceType.getEngine() == this
          && impl.invalidate(fromTs, toTs))
        invalidated = true;
    if (invalidated)
      schema.saveConfiguration();
  }

  /**
   * Removes every sample of every shard (issue #10342): {@link #deleteSamples} over all time and all tags, which reads no sample and
   * drops the sealed blocks without opening them.
   */
  public long truncate() throws IOException {
    return deleteSamples(Long.MIN_VALUE, Long.MAX_VALUE, null);
  }

  /**
   * Applies downsampling tiers to sealed data. For each tier (sorted by afterMs ascending),
   * blocks older than (nowMs - tier.afterMs) are reduced to tier.granularityMs resolution
   * by averaging numeric fields per time bucket. Tag columns are preserved as group keys.
   * A block is rewritten only when that reduces it, that is when two of its samples share a (tag values, bucket), which
   * is what makes a pass idempotent: a block already at or coarser than the target resolution, or one that never had two
   * samples in a bucket, is left untouched (issue #11984).
   */
  public void applyDownsampling(final List<DownsamplingTier> tiers, final long nowMs) throws IOException {
    if (tiers == null || tiers.isEmpty())
      return;

    // Identify column roles
    final int tsColIdx = findTimestampColumnIndex();
    final List<Integer> tagColIndices = new ArrayList<>();
    final List<Integer> numericColIndices = new ArrayList<>();
    for (int c = 0; c < columns.size(); c++) {
      if (c == tsColIdx)
        continue;
      if (columns.get(c).getRole() == ColumnDefinition.ColumnRole.TAG)
        tagColIndices.add(c);
      else
        numericColIndices.add(c);
    }

    // Process tiers oldest-cutoff-first (afterMs ascending). The doc contract promises this order, but the
    // configured list is not guaranteed sorted: an unsorted list could downsample the same block twice in
    // one pass (a fine-granularity tier touching old data first, then a coarse tier touching it again).
    // Sort a defensive copy so behaviour is deterministic regardless of how the tiers were declared (#4599).
    final List<DownsamplingTier> orderedTiers = new ArrayList<>(tiers);
    orderedTiers.sort(Comparator.comparingLong(DownsamplingTier::afterMs));

    for (final DownsamplingTier tier : orderedTiers) {
      final long cutoffTs = nowMs - tier.afterMs();
      final long gridOffsetMs = TimeBucketGrid.normalizeOffset(tier.offsetMs(), tier.granularityMs());

      // After a restart no block has been proved irreducible, and proving one reads it. That read is the history of the shard, so it
      // is done here, before the pass takes the rewrite mutex of the shard, which keeps a compaction waiting. The proof takes the
      // directory read lock of the store a block at a time, as a walk does, and the pass below then reads only what landed since and
      // what it is going to fold (issue #11984).
      for (final TimeSeriesShard shard : shards)
        shard.getSealedStore().proveBlocksIrreducible(cutoffTs, tier.granularityMs(), gridOffsetMs, tsColIdx, tagColIndices);

      // Not through runSealedMaintenanceReplicated: the shard folds the history and writes the temp file holding neither the
      // compaction write lock nor a replication session, and takes both only to install the file and ship it (issue #12610)
      for (final TimeSeriesShard shard : shards)
        shard.downsample(cutoffTs, tier.granularityMs(), gridOffsetMs, tsColIdx, tagColIndices, numericColIndices);
    }
  }

  /**
   * Runs a sealed-store mutation on every shard inside a single HA replication session and ships the
   * rewritten sealed bytes of any shard whose store actually changed. On a standalone database the
   * default {@link DatabaseInternal#runWithCompactionReplication} simply runs the work; on a Raft
   * follower it is skipped entirely (the leader ships the result).
   * <p>
   * NO SIZE PRE-CHECK HERE, unlike {@code TimeSeriesShard.compactInternal}, and the asymmetry is deliberate
   * (issue #4416). That guard exists because compaction GROWS the sealed store, so it can decide not to create a
   * store it cannot replicate. Retention and downsampling only ever shrink or hold one: they cannot push a shard
   * over a ceiling it was not already over, so a pre-check could only refuse to ship a store the leader has
   * ALREADY rewritten, which would leave the followers on an image no node has any more - divergence, in place of
   * a burst of entries. A store that is over the ceiling when it gets here arrived that way (a database that was
   * standalone when it sealed, then joined a cluster), and the honest handling is the one
   * {@code RaftReplicatedDatabase.planSealedSlices} applies: ship it, and report the oversized slice count.
   */
  private void runSealedMaintenanceReplicated(final SealedMaintenance work) throws IOException {
    final DatabaseInternal db = database.getWrappedDatabaseInstance();
    // The rewrite of every shard is owned BEFORE the session is opened (issue #13344), the order a compaction, a merge and a
    // downsample follow: a session open while this waits for the mutex of a shard they hold stalls every commit of an HA leader
    final int owned = ownRewriteOfEveryShard();
    try {
      db.runWithCompactionReplication(() -> {
        for (final TimeSeriesShard shard : shards) {
          final TimeSeriesSealedStore sealed = shard.getSealedStore();
          // The shard decides what a rewrite of its sealed file must exclude (issue #9771): compaction does not hold the
          // compaction lock for the part of its work that owns the temp file, so that lock alone does not keep it off.
          shard.runSealedRewrite(() -> {
            final int blocksBefore = sealed.getBlockCount();
            final long samplesBefore = sealed.getTotalSampleCount();
            work.apply(shard);
            // Only ship when the file actually changed, so a steady-state no-op cycle (nothing old
            // enough to trim) does not re-ship the whole sealed file every maintenance tick.
            if (sealed.getBlockCount() != blocksBefore || sealed.getTotalSampleCount() != samplesBefore)
              TimeSeriesShard.recordSealedChange(db, typeName, shard.getShardIndex(), sealed);
          });
        }
        return true;
      });
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IOException("TimeSeries sealed maintenance interrupted for type " + typeName, e);
    } finally {
      releaseRewriteOfEveryShard(owned);
    }
  }

  /**
   * Takes the ownership of the sealed-file rewrite of every shard, in shard order, and answers how many it took, for
   * {@link #releaseRewriteOfEveryShard}. For the statements that rewrite all the shards inside one replication session (delete,
   * truncate, retention): they own the shards first and open the session after, the order {@link TimeSeriesShard#compact()},
   * {@link TimeSeriesShard#mergeSmallBlocks} and {@link TimeSeriesShard#downsample} follow (issue #13344).
   * <p>
   * The shard order is what makes it safe to hold several mutexes: two statements that take them all wait on the first shard the
   * other holds and never on each other, and a compaction, a merge or a downsample holds the mutex of one shard and waits for no
   * other mutex, so nobody holds a mutex this thread waits for while waiting for one it holds. A shard whose compaction read lock
   * this thread holds refuses before any mutex is waited for, so a refused statement owns nothing and deletes nothing. Whatever
   * waits for a mutex here waits with no session open, which is the point: a session in progress holds up every commit of an HA
   * leader.
   */
  private int ownRewriteOfEveryShard() {
    // Every shard says whether this thread holds its compaction read lock BEFORE the first mutex is waited for: a thread that holds
    // the read lock of a later shard and waits for the mutex of an earlier one, which a statement owns while it waits for that read lock
    // to be given back, would wait for it for ever. It is refused at once instead, with nothing owned and nothing deleted
    for (final TimeSeriesShard shard : shards)
      shard.refuseRewriteUnderCompactionReadLock();

    int owned = 0;
    try {
      for (final TimeSeriesShard shard : shards) {
        shard.acquireRewriteOwnership();
        owned++;
      }
    } catch (final RuntimeException | Error e) {
      releaseRewriteOfEveryShard(owned);
      throw e;
    }
    return owned;
  }

  /**
   * Runs {@code work} owning the sealed-file rewrite of every shard ({@link #ownRewriteOfEveryShard}), for a caller that rewrites or
   * moves the files of every shard under a database lock it takes inside {@code work}: the rename of the type (issue #15037). Owned
   * before that lock, as every rewrite of the sealed files does, so a compaction that holds a shard's mutex and waits for the database
   * lock is waited for here, never while the lock is held.
   */
  public void runOwningEveryShardRewrite(final Runnable work) {
    final int owned = ownRewriteOfEveryShard();
    try {
      work.run();
    } finally {
      releaseRewriteOfEveryShard(owned);
    }
  }

  /** Gives back what {@link #ownRewriteOfEveryShard} took, last shard first. */
  private void releaseRewriteOfEveryShard(final int owned) {
    for (int s = owned - 1; s >= 0; s--)
      shards[s].releaseRewriteOwnership();
  }

  @FunctionalInterface
  private interface SealedMaintenance {
    void apply(TimeSeriesShard shard) throws IOException;
  }

  private int findTimestampColumnIndex() {
    for (int i = 0; i < columns.size(); i++)
      if (columns.get(i).getRole() == ColumnDefinition.ColumnRole.TIMESTAMP)
        return i;
    return 0;
  }

  /**
   * Returns the total number of samples across all shards (sealed + mutable).
   * O(shardCount), header reads only.
   * <p>
   * Each shard's two layers are read together under its compaction read lock ({@link TimeSeriesShard#countSamples}), so
   * a concurrent compaction cannot be caught between publishing its sealed blocks and clearing the mutable bucket, which
   * counted the rows it moved twice (issue #9716). No window spans the shards: a row never moves from one shard to
   * another, so the sum of per-shard counts is never above what was inserted, and one wider lock would only make every
   * shard's compaction wait for the slowest.
   */
  public long countSamples() throws IOException {
    long total = 0;
    for (final TimeSeriesShard shard : shards)
      total += shard.countSamples();
    return total;
  }

  /**
   * What this type's integrity check found and what it was looking at (issue #6340). {@code CHECK DATABASE}
   * reports both: a caller reading a sample total of zero on a type that holds millions could not otherwise tell
   * "checked and clean" from "not looked at", which is the state this whole pass exists to end.
   */
  public record IntegrityReport(List<String> problems, List<String> repairs, int shards, long samples,
                                long sealedBlocks) {
  }

  /**
   * Validates every file this type stores data in - each shard's mutable bucket and sealed store, plus the shared
   * tag dictionary - and returns one line per problem, empty when there is none (issue #6340).
   * <p>
   * This is what {@code CHECK DATABASE} calls, and until it existed the tool had no reference to TimeSeries at
   * all: the checker walks record buckets and indexes, and a TimeSeries type has neither - its mutable data lives
   * in {@code .tstb}/{@code .tstd} components registered with the schema as files rather than as a type's record
   * buckets, and its compacted data in {@code .ts.sealed} files outside the paginated layer entirely. Every other
   * storage component in the engine was covered; these three formats, each with its own magic, header and (for the
   * sealed store) CRCs, were not.
   * <p>
   * Every shard is visited ONCE for each half, and the totals come back with the verdict rather than being
   * gathered by a second and third walk over the same shards: each shard measures itself inside the same lock
   * window it checks itself in, so the numbers and the findings describe one instant instead of three.
   * <p>
   * Each line names the shard it came from, since a type has as many of each file as it has shards and an operator
   * acting on a finding needs to know which one to act on.
   * <p>
   * The two knobs in {@link TimeSeriesIntegrity.Options} are {@code DEEP}, which decodes every sealed block rather
   * than only verifying its CRC, and {@code FIX}, which repairs derived bookkeeping and never a sample. Both are
   * documented where they are decided: {@code DatabaseChecker.setDeep} and {@code DatabaseChecker.checkTimeSeries}.
   * <p>
   * <b>Sequential mutable half, fanned-out sealed half (issue #6406 item 1).</b> {@link TimeSeriesShard#checkMutableIntegrity}
   * opens a transaction bound to the calling thread, so shards are walked for it one at a time, exactly as before
   * this issue. {@link TimeSeriesShard#checkSealedIntegrity} opens none and does {@code DEEP}'s per-block decoding -
   * by a distance the heaviest work this pass does - so it is fanned out across {@code shardExecutor} instead: the
   * same pool {@link #aggregateMultiBlocks} already uses for the same shape of read-only per-shard work, and a
   * pool this class owns for exactly its own lifetime, so nothing here reaches for shared or engine-global
   * parallelism. A type with one shard sees no fan-out (a single future, resolved on the pool with the same cost as
   * calling it directly); the benefit scales with shard count, which is also where the sequential form's wall-clock
   * used to scale.
   * <p>
   * <b>What running all shards' mutable halves before any shard's sealed half actually widens</b> (code review of
   * #6406, called out here rather than left to be inferred from the two methods' javadoc separately): before this
   * split, one shard's sealed check ran immediately after that SAME shard's mutable check, so the window between
   * them was however long the unlock-and-return took - a handful of instructions. Now every shard's sealed check
   * waits for EVERY shard's mutable check to finish first, so for every shard but the last, that window is however
   * long the remaining shards' mutable phases take - potentially the bulk of the whole pass's sequential portion.
   * This is a genuine change in how long a compaction has to land in the gap, not only a documentation one. It is
   * still safe for the reason {@link TimeSeriesShard#checkSealedIntegrity} gives: the guarantee was never "nothing
   * can happen between the two checks", it was "each half's own findings and totals describe one self-consistent
   * instant of THAT half" - and a wider gap does not weaken that, it only makes a compaction landing in it more
   * likely, which was already an accepted, documented outcome before this issue.
   * <p>
   * <b>{@code shardExecutor} has a new kind of consumer</b> (code review of #6406): this pass never touched that
   * pool before this issue, and {@code appendBatch}'s parallel dispatch (no enclosing transaction on the calling
   * thread) and {@link #aggregateMultiBlocks} already share it. A {@code DEEP} check now occupies all
   * {@code shardCount} of its threads for the length of a full CRC32/decode walk over every shard's sealed file,
   * so a concurrent append or aggregation that would otherwise run immediately queues behind it instead. Sharing
   * the pool for this shape of read-only per-shard work is the existing, intentional design (see the
   * {@code engine-concurrency} skill's pool inventory) - this is a new, and potentially long-running, consumer of
   * it, not a new pool or a new pattern.
   */
  public IntegrityReport checkIntegrity(final TimeSeriesIntegrity.Options options) throws IOException {
    final List<String> problems = new ArrayList<>();
    final List<String> repairs = new ArrayList<>();
    long samples = 0;
    long sealedBlocks = 0;

    // PHASE 1: THE MUTABLE HALF, SEQUENTIAL - each shard opens (and, under FIX, commits) its own transaction, and
    // ArcadeDB transactions are bound to the calling thread, so this cannot be fanned out without putting
    // concurrent transactions of the same database on different pool threads.
    final TimeSeriesShard.IntegrityReport[] mutableReports = new TimeSeriesShard.IntegrityReport[shardCount];
    for (int s = 0; s < shardCount; s++) {
      mutableReports[s] = shards[s].checkMutableIntegrity(options);
      samples += mutableReports[s].samples();
      sealedBlocks += mutableReports[s].sealedBlocks();
    }

    // PHASE 2: THE SEALED HALF, FANNED OUT - opens no transaction, so every shard's sealed store can be checked on
    // its own pool thread concurrently. This is where DEEP's per-block decoding lands, which is the expensive part
    // of the whole pass.
    @SuppressWarnings("unchecked")
    final CompletableFuture<TimeSeriesShard.IntegrityReport>[] sealedFutures = new CompletableFuture[shardCount];
    for (int s = 0; s < shardCount; s++) {
      final TimeSeriesShard shard = shards[s];
      sealedFutures[s] = CompletableFuture.supplyAsync(() -> {
        try {
          return shard.checkSealedIntegrity(options);
        } catch (final IOException e) {
          throw new CompletionException(e);
        }
      }, shardExecutor);
    }

    try {
      CompletableFuture.allOf(sealedFutures).join();
    } catch (final CompletionException e) {
      throw unwrapShardFailure(e, "Parallel shard integrity check failed");
    }

    // Merged in shard order, once both halves of every shard are known, so the report's shard-ordering does not
    // depend on which pool thread happened to finish first.
    for (int s = 0; s < shardCount; s++) {
      final int shardIndex = shards[s].getShardIndex();
      for (final String problem : mutableReports[s].problems())
        problems.add("shard " + shardIndex + " " + problem);
      for (final String repair : mutableReports[s].repairs())
        repairs.add("shard " + shardIndex + " " + repair);

      final TimeSeriesShard.IntegrityReport sealedReport = sealedFutures[s].join();
      for (final String problem : sealedReport.problems())
        problems.add("shard " + shardIndex + " " + problem);
      for (final String repair : sealedReport.repairs())
        repairs.add("shard " + shardIndex + " " + repair);
    }

    if (tagDictionary != null)
      // Report-only, with no FIX arm of its own: the dictionary's entry count is derived the same way the other
      // counters are, but an id it can no longer resolve is a TAG value that no longer exists anywhere, and there
      // is nothing to recompute it from - the mutable rows hold the id, not the string.
      for (final String problem : tagDictionary.checkIntegrity())
        problems.add("tag dictionary: " + problem);

    return new IntegrityReport(problems, repairs, shardCount, samples, sealedBlocks);
  }

  /**
   * Report-only overload - the shape this had before #6360.
   */
  public IntegrityReport checkIntegrity() throws IOException {
    return checkIntegrity(TimeSeriesIntegrity.Options.REPORT_ONLY);
  }

  public int getShardCount() {
    return shardCount;
  }

  public TimeSeriesShard getShard(final int index) {
    return shards[index];
  }

  /**
   * The oldest timestamp an append in flight on any shard may still commit, {@link Long#MAX_VALUE} when none is: see
   * {@link TimeSeriesShard#oldestInFlightAppendTs} (issue #10857).
   */
  public long oldestInFlightAppendTs() {
    long oldest = Long.MAX_VALUE;
    for (final TimeSeriesShard shard : shards) {
      final long ts = shard.oldestInFlightAppendTs();
      if (ts < oldest)
        oldest = ts;
    }
    return oldest;
  }

  public List<ColumnDefinition> getColumns() {
    return columns;
  }

  public String getTypeName() {
    return typeName;
  }

  /**
   * Moves every file of this engine from the names of the type {@code fromTypeName} to those of {@code toTypeName} (issue #10749):
   * each shard's mutable bucket with its sealed file, and the tag dictionary. A failure moves back what was moved, so the files are
   * all under one name. The engine stays open and keeps serving reads and appends throughout: each component is moved under its own
   * file lock, as a bucket of a document type is. The name the engine reports in what it ships is changed by {@link #setTypeName},
   * once the rename is published.
   */
  public void renameFiles(final String fromTypeName, final String toTypeName) throws IOException {
    LocalTimeSeriesType.checkValidName(toTypeName);
    int movedShards = 0;
    try {
      for (final TimeSeriesShard shard : shards) {
        shard.renameFiles(toTypeName);
        ++movedShards;
      }
      if (tagDictionary != null)
        tagDictionary.rename(toTypeName + TimeSeriesTagDictionary.NAME_SUFFIX);
    } catch (final IOException | RuntimeException e) {
      for (int i = movedShards - 1; i >= 0; i--)
        try {
          shards[i].renameFiles(fromTypeName);
        } catch (final IOException | RuntimeException rollback) {
          e.addSuppressed(rollback);
        }
      throw e;
    }
  }

  /** The name the type is published under, once a rename of it is published (issue #10749). */
  public void setTypeName(final String typeName) {
    this.typeName = typeName;
    for (final TimeSeriesShard shard : shards)
      shard.setTypeName(typeName);
  }

  @Override
  public void close() throws IOException {
    shutdownShardExecutor();
    for (final TimeSeriesShard shard : shards)
      shard.close();
    if (tagDictionary != null)
      tagDictionary.close();
  }

  /**
   * Retires an engine that a schema reload has replaced (issue #9886): stops its shard executor and closes each shard's
   * sealed store, which this instance opened on its own file handle, and leaves every file registered with the schema
   * OPEN - the shards' mutable buckets and the tag dictionary.
   * <p>
   * A reload builds the replacement engine on those very registered files ({@code TimeSeriesShard} and
   * {@link TimeSeriesTagDictionary#openOrCreate} pick up the component the schema already holds), and
   * {@code PaginatedComponentFile.close()} is permanent. {@link #close()} here closed them under the live engine, so the
   * next write to the type failed with "Cannot write page N because the file '..._tags...tstd' is closed"; on an HA
   * follower, which reloads its schema on every applied schema entry, that quarantined the database and forced a
   * snapshot resync. The registered files are closed by the file manager when the database closes.
   */
  public void closeSuperseded() {
    shutdownShardExecutor();
    for (final TimeSeriesShard shard : shards)
      try {
        shard.closeOwnedResources();
      } catch (final IOException e) {
        LogManager.instance().log(this, Level.WARNING, "Error closing a sealed store of superseded TimeSeries engine '%s': %s", e,
            typeName, e.getMessage());
      }
  }

  /** Test hook: how long an idle shard thread lives, applied to the threads already running too. */
  void setShardThreadIdleTimeout(final long timeout, final TimeUnit unit) {
    shardExecutor.setKeepAliveTime(timeout, unit);
  }

  private void shutdownShardExecutor() {
    shardExecutor.shutdown();
    try {
      if (!shardExecutor.awaitTermination(30, TimeUnit.SECONDS))
        shardExecutor.shutdownNow();
    } catch (final InterruptedException e) {
      shardExecutor.shutdownNow();
      Thread.currentThread().interrupt();
    }
  }

  /**
   * Returns the tag dictionary shared by this type's shards, or {@code null} when no column is
   * dictionary-encoded.
   */
  public TimeSeriesTagDictionary getTagDictionary() {
    return tagDictionary;
  }

  /**
   * Drops all shards and deletes their data files from disk.
   * Called when the timeseries type is dropped from the schema.
   */
  public void drop() throws IOException {
    shutdownShardExecutor();
    for (final TimeSeriesShard shard : shards)
      shard.drop();

    // The dictionary is one file shared by every shard, so it is dropped once, after them. This is
    // the whole reclamation story for interned tag values: they live exactly as long as the type.
    if (tagDictionary != null) {
      final int dictionaryFileId = tagDictionary.getFileId();
      database.getPageManager().deleteFile(database, dictionaryFileId);
      database.getFileManager().dropFile(dictionaryFileId);
      ((LocalSchema) database.getSchema()).removeFile(dictionaryFileId);
      tagDictionary = null;
    }
  }

  // --- Private helpers ---

  private static final class PeekableIterator implements Iterator<Object[]> {
    private final Iterator<Object[]> delegate;
    private       Object[]           peeked;

    PeekableIterator(final Iterator<Object[]> delegate) {
      this.delegate = delegate;
      this.peeked = delegate.hasNext() ? delegate.next() : null;
    }

    Object[] peek() {
      return peeked;
    }

    @Override
    public boolean hasNext() {
      return peeked != null;
    }

    @Override
    public Object[] next() {
      if (peeked == null)
        throw new NoSuchElementException();
      final Object[] result = peeked;
      peeked = delegate.hasNext() ? delegate.next() : null;
      return result;
    }
  }

  /**
   * Resolves the bucket-timestamp anchor for single-bucket aggregation (when {@code bucketIntervalMs <= 0}).
   * The caller-supplied {@code fromTs} can be the {@link Long#MIN_VALUE} "no lower bound" sentinel; anchoring
   * the single bucket to that sentinel would make downstream consumers misformat it as a real epoch. In that
   * case the bucket is anchored at the Unix epoch ({@code 0L}) instead.
   */
  static long singleBucketAnchor(final long fromTs) {
    return fromTs == Long.MIN_VALUE ? 0L : fromTs;
  }
}
