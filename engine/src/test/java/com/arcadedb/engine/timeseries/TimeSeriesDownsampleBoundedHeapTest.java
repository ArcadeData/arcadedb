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

import com.arcadedb.engine.codec.DeltaOfDeltaCodec;
import com.arcadedb.engine.codec.DictionaryCodec;
import com.arcadedb.engine.codec.GorillaXORCodec;
import com.arcadedb.engine.codec.Simple8bCodec;
import com.arcadedb.schema.Type;
import com.arcadedb.utility.FileUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.File;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.tuple;

/**
 * Issue #12586: {@code downsampleBlocks} decoded every block a tier selected into one map of (tag set, bucket) accumulators, one
 * list of rebuilt rows and one list of output blocks before it wrote a byte, all under the directory write lock. The first pass
 * after a policy was added to a type with a long history therefore needed a heap as large as the whole history, and could end in
 * an {@code OutOfMemoryError}.
 * <p>
 * The pass now sweeps the selected blocks in minimum-timestamp order and folds a bucket into its row, and drops its accumulator,
 * as soon as no block still to come can reach it. These tests pin the two halves of that: the output is exactly what folding the
 * whole history at once produces - a bucket that straddles a block edge is still ONE row, overlapping blocks are still folded
 * together, an integral mean is still exact - and the accumulators held at once are bounded by what a block and the blocks that
 * overlap it hold, not by the length of the history. The bound is read from a counter ({@code getDownsamplePeakAccumulators}),
 * never from a clock.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class TimeSeriesDownsampleBoundedHeapTest {

  private static final String BASE_DIR   = "target/databases/TimeSeriesDownsampleBoundedHeapTest";
  private static final String STORE_PATH = BASE_DIR + "/store";

  /** Beyond 2^53 and with a total that overflows a long, so only an exact, 128-bit sum gets the mean right. */
  private static final long BIG = (1L << 62) + 12_345L;

  private static final List<Integer> TAG_COLUMNS     = List.of(1);
  private static final List<Integer> NUMERIC_COLUMNS = List.of(2, 3);

  private static final List<ColumnDefinition> COLUMNS = List.of(
      new ColumnDefinition("ts", Type.LONG, ColumnDefinition.ColumnRole.TIMESTAMP),
      new ColumnDefinition("host", Type.STRING, ColumnDefinition.ColumnRole.TAG),
      new ColumnDefinition("temp", Type.DOUBLE, ColumnDefinition.ColumnRole.FIELD),
      new ColumnDefinition("hits", Type.LONG, ColumnDefinition.ColumnRole.FIELD));

  /** One sample, and one row of the downsampled output: {@code hits} is {@code null} for a sample with no value. */
  private record Sample(long ts, String host, double temp, Long hits) {
  }

  @BeforeEach
  void setUp() {
    FileUtils.deleteRecursively(new File(BASE_DIR));
    new File(BASE_DIR).mkdirs();
  }

  @AfterEach
  void tearDown() {
    FileUtils.deleteRecursively(new File(BASE_DIR));
  }

  /** The bug at its smallest: the bucket [0, 15s) holds the last six samples of the first block and the first of the second. */
  @Test
  void aBucketThatStraddlesTwoBlocksIsOneRowWithTheMeanOfBoth() throws Exception {
    final List<Sample> first = new ArrayList<>();
    final List<Sample> second = new ArrayList<>();
    for (int i = 0; i < 10; i++)
      first.add(new Sample(i * 1_000L, "a", i, (long) i));
    for (int i = 10; i < 20; i++)
      second.add(new Sample(i * 1_000L, "a", i, (long) i));

    try (final TimeSeriesSealedStore store = new TimeSeriesSealedStore(STORE_PATH, COLUMNS)) {
      appendBlock(store, first);
      appendBlock(store, second);
      store.downsampleBlocks(Long.MAX_VALUE, 15_000L, 0L, 0, TAG_COLUMNS, NUMERIC_COLUMNS);

      final List<Sample> rows = readAll(store);
      assertThat(rows).as("one row per bucket, not one per block that touches it").hasSize(2);
      assertThat(rows.get(0)).isEqualTo(new Sample(0L, "a", 7.0, 7L));
      assertThat(rows.get(1)).isEqualTo(new Sample(15_000L, "a", 17.0, 17L));
    }
  }

  /**
   * Many blocks, none of them aligned to the bucket, two tag sets, NaN and missing samples, an integral field past 2^53, and a grid
   * shifted by an offset: the rows are those of the reference fold, and those of the same samples written as ONE block.
   */
  @ParameterizedTest
  @ValueSource(longs = { 0L, 3_000L, 6_999L })
  void aLongHistoryOfBlocksFoldsToTheRowsOfOneSingleBlock(final long gridOffsetMs) throws Exception {
    final long granularityMs = 7_000L;
    final List<List<Sample>> blocks = new ArrayList<>();
    final List<Sample> all = new ArrayList<>();
    for (int b = 0; b < 30; b++) {
      final List<Sample> block = new ArrayList<>();
      for (int i = 0; i < 40; i++) {
        final int n = b * 40 + i;
        block.add(sample(n * 1_000L, n));
      }
      blocks.add(block);
      all.addAll(block);
    }

    final List<Sample> expected = reference(all, granularityMs, gridOffsetMs);

    try (final TimeSeriesSealedStore store = new TimeSeriesSealedStore(STORE_PATH, COLUMNS)) {
      for (final List<Sample> block : blocks)
        appendBlock(store, block);
      store.downsampleBlocks(Long.MAX_VALUE, granularityMs, gridOffsetMs, 0, TAG_COLUMNS, NUMERIC_COLUMNS);

      assertThat(readAll(store)).containsExactlyElementsOf(expected);
      assertThat(store.checkIntegrity(TimeSeriesIntegrity.Options.deepOnly()).problems()).isEmpty();
    }

    try (final TimeSeriesSealedStore single = new TimeSeriesSealedStore(BASE_DIR + "/single", COLUMNS)) {
      appendBlock(single, all);
      single.downsampleBlocks(Long.MAX_VALUE, granularityMs, gridOffsetMs, 0, TAG_COLUMNS, NUMERIC_COLUMNS);
      assertThat(readAll(single)).as("the fold of the one big block").containsExactlyElementsOf(expected);
    }
  }

  /** Blocks that overlap in time - late data, and a block nested inside another - are folded into the same buckets. */
  @Test
  void overlappingBlocksFoldIntoTheSameBuckets() throws Exception {
    final long granularityMs = 10_000L;
    final List<List<Sample>> blocks = new ArrayList<>();
    // a wide block and a block nested inside it, then late data that starts before both end
    blocks.add(samples(0L, 100, 1_000L, "a", 0));
    blocks.add(samples(30_000L, 20, 1_000L, "b", 100));
    blocks.add(samples(55_000L, 80, 1_000L, "a", 200));
    blocks.add(samples(56_000L, 10, 3_000L, "c", 300));
    final List<Sample> all = new ArrayList<>();
    for (final List<Sample> block : blocks)
      all.addAll(block);

    try (final TimeSeriesSealedStore store = new TimeSeriesSealedStore(STORE_PATH, COLUMNS)) {
      for (final List<Sample> block : blocks)
        appendBlock(store, block);
      store.downsampleBlocks(Long.MAX_VALUE, granularityMs, 0L, 0, TAG_COLUMNS, NUMERIC_COLUMNS);

      assertThat(readAll(store)).containsExactlyElementsOf(reference(all, granularityMs, 0L));
      assertThat(store.checkIntegrity(TimeSeriesIntegrity.Options.deepOnly()).problems()).isEmpty();
    }
  }

  /**
   * The measure of the fix. 200 blocks of 60 samples, 1.2k buckets and two tag sets: folding them at once held every one of the
   * (tag set, bucket) accumulators. A sweep holds the ones a block adds and the ones its neighbour still reaches into.
   */
  @Test
  void theAccumulatorsHeldAtOnceDoNotGrowWithTheHistory() throws Exception {
    final long granularityMs = 7_000L;
    final int blockCount = 200;
    final int samplesPerBlock = 60;
    final List<Sample> all = new ArrayList<>();

    try (final TimeSeriesSealedStore store = new TimeSeriesSealedStore(STORE_PATH, COLUMNS)) {
      for (int b = 0; b < blockCount; b++) {
        final List<Sample> block = new ArrayList<>();
        for (int i = 0; i < samplesPerBlock; i++) {
          final long n = (long) b * samplesPerBlock + i;
          block.add(new Sample(n * 1_000L, n % 2 == 0 ? "a" : "b", n, n));
        }
        appendBlock(store, block);
        all.addAll(block);
      }
      store.downsampleBlocks(Long.MAX_VALUE, granularityMs, 0L, 0, TAG_COLUMNS, NUMERIC_COLUMNS);

      final List<Sample> rows = readAll(store);
      assertThat(rows).containsExactlyElementsOf(reference(all, granularityMs, 0L));
      assertThat(rows.size()).as("the history holds well over a thousand (tag set, bucket) pairs").isGreaterThan(1_500);

      // a block of 60 s spans 9 buckets of 7 s, for each of the two tag sets, plus the bucket its neighbour still reaches into
      final long bucketsPerBlock = 2 * (samplesPerBlock * 1_000L / granularityMs + 2);
      assertThat(store.getDownsamplePeakAccumulators())
          .as("accumulators held at once: a block's worth of buckets, not the %d the whole history needs", rows.size())
          .isLessThanOrEqualTo(2 * bucketsPerBlock);
    }
  }

  /** Blocks that all cover the same stretch of time cannot be swept apart, and are not: every bucket still has ONE row. */
  @Test
  void blocksThatAllCoverTheSameTimeAreFoldedTogetherNotSwept() throws Exception {
    final long granularityMs = 10_000L;
    final List<List<Sample>> blocks = new ArrayList<>();
    final List<Sample> all = new ArrayList<>();
    for (int b = 0; b < 12; b++) {
      // twelve devices that each report every 5 s over the same hour, loaded device by device
      final List<Sample> block = samples(0L, 720, 5_000L, "device" + b, b * 1_000);
      blocks.add(block);
      all.addAll(block);
    }

    try (final TimeSeriesSealedStore store = new TimeSeriesSealedStore(STORE_PATH, COLUMNS)) {
      for (final List<Sample> block : blocks)
        appendBlock(store, block);
      store.downsampleBlocks(Long.MAX_VALUE, granularityMs, 0L, 0, TAG_COLUMNS, NUMERIC_COLUMNS);

      final List<Sample> rows = readAll(store);
      assertThat(rows).containsExactlyElementsOf(reference(all, granularityMs, 0L));
      assertThat(rows).hasSize(12 * 360);
      assertThat(store.getDownsamplePeakAccumulators()).as("every bucket of the hour is open until the last block is read")
          .isLessThanOrEqualTo(12 * 360);
    }
  }

  /**
   * The output is cut into blocks of {@code MAX_BLOCK_SIZE} rows as it was when every row was held: no block per source block,
   * and no short block in the middle where a source block ended.
   */
  @Test
  void theOutputIsCutIntoFullBlocksWhateverTheNumberOfSourceBlocks() throws Exception {
    final int maxBlockSize = DeltaOfDeltaCodec.MAX_BLOCK_SIZE;
    final int sourceBlocks = 140;
    final int samplesPerBlock = 1_000;

    try (final TimeSeriesSealedStore store = new TimeSeriesSealedStore(STORE_PATH, COLUMNS)) {
      long total = 0;
      for (int b = 0; b < sourceBlocks; b++) {
        final List<Sample> block = new ArrayList<>(samplesPerBlock);
        for (int i = 0; i < samplesPerBlock; i++)
          block.add(new Sample((long) (b * samplesPerBlock + i) * 1_000L, "a", i, (long) i));
        appendBlock(store, block);
        total += samplesPerBlock;
      }
      // 140,000 samples one second apart into 2 s buckets: 70,000 rows, so a full block and the 4,464 that are left
      store.downsampleBlocks(Long.MAX_VALUE, 2_000L, 0L, 0, TAG_COLUMNS, NUMERIC_COLUMNS);

      final List<TimeSeriesSealedStore.BlockEntry> blocks = store.snapshotBlockDirectory(Long.MIN_VALUE, Long.MAX_VALUE).blocks();
      assertThat(blocks).extracting(entry -> entry.sampleCount).containsExactly(maxBlockSize, (int) (total / 2) - maxBlockSize);
      assertThat(store.getTotalSampleCount()).isEqualTo(total / 2);
      assertThat(store.checkIntegrity(TimeSeriesIntegrity.Options.deepOnly()).problems()).isEmpty();
    }
  }

  /** The exact integral mean (issue #9718) does not care which block a sample was read from. */
  @Test
  void anIntegralMeanStaysExactWhenItsSamplesSitInDifferentBlocks() throws Exception {
    final List<Sample> first = new ArrayList<>();
    final List<Sample> second = new ArrayList<>();
    final List<Sample> third = new ArrayList<>();
    // one 100 s bucket spread over three blocks, every value past 2^62: the sum of the bucket overflows a long
    for (int i = 0; i < 10; i++)
      first.add(new Sample(i * 1_000L, "a", 1.0, BIG + i));
    for (int i = 10; i < 20; i++)
      second.add(new Sample(i * 1_000L, "a", 1.0, BIG + i));
    for (int i = 20; i < 30; i++)
      third.add(new Sample(i * 1_000L, "a", 1.0, BIG + i));

    try (final TimeSeriesSealedStore store = new TimeSeriesSealedStore(STORE_PATH, COLUMNS)) {
      appendBlock(store, first);
      appendBlock(store, second);
      appendBlock(store, third);
      store.downsampleBlocks(Long.MAX_VALUE, 100_000L, 0L, 0, TAG_COLUMNS, NUMERIC_COLUMNS);

      final List<Sample> rows = readAll(store);
      assertThat(rows).hasSize(1);
      // the mean of BIG + 0 .. BIG + 29 is BIG + 14.5, truncated toward zero
      assertThat(rows.getFirst().hits()).isEqualTo(BIG + 14);
    }
  }

  /** A bucket whose samples carry no value, in every block it spans, is the absent marker and not a zero. */
  @Test
  void aBucketWithNoRealSampleInAnyOfItsBlocksStaysAbsent() throws Exception {
    final List<Sample> first = new ArrayList<>();
    final List<Sample> second = new ArrayList<>();
    for (int i = 0; i < 10; i++)
      first.add(new Sample(i * 1_000L, "a", Double.NaN, null));
    for (int i = 10; i < 20; i++)
      second.add(new Sample(i * 1_000L, "a", i < 12 ? Double.NaN : 5.0, i < 12 ? null : 7L));

    try (final TimeSeriesSealedStore store = new TimeSeriesSealedStore(STORE_PATH, COLUMNS)) {
      appendBlock(store, first);
      appendBlock(store, second);
      // the bucket [0, 15s) has real samples only from 12 s on, in the second block; [15s, 30s) is whole
      store.downsampleBlocks(Long.MAX_VALUE, 15_000L, 0L, 0, TAG_COLUMNS, NUMERIC_COLUMNS);

      final List<Sample> rows = readAll(store);
      assertThat(rows).hasSize(2);
      assertThat(rows.get(0)).isEqualTo(new Sample(0L, "a", 5.0, 7L));
      assertThat(rows.get(1)).isEqualTo(new Sample(15_000L, "a", 5.0, 7L));

      // and a bucket that holds nothing real at all
      final String other = BASE_DIR + "/absent";
      try (final TimeSeriesSealedStore allAbsent = new TimeSeriesSealedStore(other, COLUMNS)) {
        appendBlock(allAbsent, first);
        appendBlock(allAbsent, List.of(new Sample(10_000L, "a", Double.NaN, null), new Sample(14_000L, "a", Double.NaN, null)));
        allAbsent.downsampleBlocks(Long.MAX_VALUE, 15_000L, 0L, 0, TAG_COLUMNS, NUMERIC_COLUMNS);
        final List<Sample> absent = readAll(allAbsent);
        assertThat(absent).hasSize(1);
        assertThat(absent.getFirst().temp()).isNaN();
        assertThat(absent.getFirst().hits()).isNull();
      }
    }
  }

  /**
   * A history that reaches the lowest timestamps has buckets whose start cannot be represented, and {@code TimeBucketGrid} answers
   * them modulo 2^64: they sort AFTER every other bucket. The sweep must neither fold them twice nor emit its rows out of order.
   */
  @Test
  void aHistoryReachingTheLowestTimestampsIsFoldedOnceAndInOrder() throws Exception {
    final long granularityMs = 1_000_000L;
    final List<List<Sample>> blocks = new ArrayList<>();
    final List<Sample> all = new ArrayList<>();
    final long base = Long.MIN_VALUE + 10;
    for (int b = 0; b < 3; b++) {
      final List<Sample> block = new ArrayList<>();
      for (int i = 0; i < 20; i++)
        block.add(new Sample(base + (long) (b * 20 + i) * 100_000L, "a", i, (long) i));
      blocks.add(block);
      all.addAll(block);
    }
    final List<Sample> tail = samples(-5_000_000L, 40, 250_000L, "a", 0);
    blocks.add(tail);
    all.addAll(tail);

    try (final TimeSeriesSealedStore store = new TimeSeriesSealedStore(STORE_PATH, COLUMNS)) {
      for (final List<Sample> block : blocks)
        appendBlock(store, block);
      store.downsampleBlocks(Long.MAX_VALUE, granularityMs, 0L, 0, TAG_COLUMNS, NUMERIC_COLUMNS);

      final List<Sample> rows = readAll(store);
      assertThat(rows).containsExactlyElementsOf(reference(all, granularityMs, 0L));
      assertThat(rows).as("one row per (tag set, bucket)").extracting(Sample::ts).doesNotHaveDuplicates();
    }
  }

  /**
   * The sweep trusts the first timestamp a block declares: a bucket is closed once no block still to come starts in it. A block
   * that holds a sample below its declared first timestamp would be folded into a bucket that already left as a row - a second row
   * for one bucket, out of order - so the pass refuses, and the file is untouched.
   */
  @Test
  void aBlockHoldingASampleBelowItsDeclaredFirstTimestampRefusesTheRewrite() throws Exception {
    try (final TimeSeriesSealedStore store = new TimeSeriesSealedStore(STORE_PATH, COLUMNS)) {
      appendBlock(store, samples(0L, 10, 1_000L, "a", 0));
      appendBlock(store, samples(5_000L, 8, 5_000L, "a", 0), 30_000L);

      assertThatThrownBy(() -> store.downsampleBlocks(Long.MAX_VALUE, 10_000L, 0L, 0, TAG_COLUMNS, NUMERIC_COLUMNS))
          .isInstanceOf(IOException.class).hasMessageContaining("cannot fold it into a bucket it has already closed");

      assertThat(store.getDownsampleRewriteCount()).as("nothing was rewritten").isZero();
      assertThat(store.getBlockCount()).isEqualTo(2);
      assertThat(store.getTotalSampleCount()).isEqualTo(18);
    }
  }

  /** What the sweep leaves behind is at the tier's resolution: the next pass selects nothing and does not rewrite the file. */
  @Test
  void aSecondPassOverTheSweptHistoryRewritesNothing() throws Exception {
    try (final TimeSeriesSealedStore store = new TimeSeriesSealedStore(STORE_PATH, COLUMNS)) {
      for (int b = 0; b < 20; b++)
        appendBlock(store, samples(b * 60_000L, 60, 1_000L, "a", b));
      store.downsampleBlocks(Long.MAX_VALUE, 10_000L, 0L, 0, TAG_COLUMNS, NUMERIC_COLUMNS);
      final long rewrites = store.getDownsampleRewriteCount();
      final List<Sample> afterFirst = readAll(store);

      store.downsampleBlocks(Long.MAX_VALUE, 10_000L, 0L, 0, TAG_COLUMNS, NUMERIC_COLUMNS);

      assertThat(store.getDownsampleRewriteCount()).isEqualTo(rewrites);
      assertThat(readAll(store)).containsExactlyElementsOf(afterFirst);
    }
  }

  // ---- Helpers ----

  /** A sample whose values exercise the corner cases: a NaN every seventh sample, no hits every fifth, two tag sets. */
  private static Sample sample(final long ts, final int n) {
    final double temp = n % 7 == 3 ? Double.NaN : (n % 11) * 0.5;
    final Long hits = n % 5 == 4 ? null : BIG + (n % 13) - 6;
    return new Sample(ts, n % 3 == 0 ? "a" : "b", temp, hits);
  }

  private static List<Sample> samples(final long firstTs, final int count, final long stepMs, final String host, final int seed) {
    final List<Sample> list = new ArrayList<>(count);
    for (int i = 0; i < count; i++)
      list.add(new Sample(firstTs + i * stepMs, host, (seed + i) % 17 * 0.25, (long) (seed + i)));
    return list;
  }

  private static List<Sample> readAll(final TimeSeriesSealedStore store) throws IOException {
    final List<Sample> rows = new ArrayList<>();
    long previousTs = Long.MIN_VALUE;
    for (final Object[] row : store.scanRange(Long.MIN_VALUE, Long.MAX_VALUE, null, null)) {
      final long ts = (long) row[0];
      assertThat(ts).as("rows come out in timestamp order").isGreaterThanOrEqualTo(previousTs);
      previousTs = ts;
      rows.add(new Sample(ts, (String) row[1], (double) row[2], row[3] != null ? ((Number) row[3]).longValue() : null));
    }
    // rows of one bucket have no defined order between tag sets
    rows.sort(Comparator.comparingLong(Sample::ts).thenComparing(Sample::host));
    return rows;
  }

  /**
   * The downsampled rows of {@code samples}, folded with the plain definition: the mean of the real samples of each (tag, bucket),
   * and the exact mean, truncated toward zero, of the integral ones.
   */
  private static List<Sample> reference(final List<Sample> samples, final long granularityMs, final long gridOffsetMs) {
    final class Fold {
      double     sum;
      int        count;
      BigInteger hitsSum = BigInteger.ZERO;
      int        hitsCount;
    }
    final Map<String, Fold> folds = new HashMap<>();
    final Map<String, Sample> keys = new HashMap<>();
    for (final Sample sample : samples) {
      final long bucket = TimeBucketGrid.bucketStart(sample.ts(), granularityMs, gridOffsetMs);
      final String key = sample.host() + "@" + bucket;
      keys.putIfAbsent(key, new Sample(bucket, sample.host(), 0, null));
      final Fold fold = folds.computeIfAbsent(key, k -> new Fold());
      if (!Double.isNaN(sample.temp())) {
        fold.sum += sample.temp();
        fold.count++;
      }
      if (sample.hits() != null) {
        fold.hitsSum = fold.hitsSum.add(BigInteger.valueOf(sample.hits()));
        fold.hitsCount++;
      }
    }
    final List<Sample> rows = new ArrayList<>(folds.size());
    for (final Map.Entry<String, Fold> entry : folds.entrySet()) {
      final Fold fold = entry.getValue();
      final Sample key = keys.get(entry.getKey());
      rows.add(new Sample(key.ts(), key.host(), fold.count > 0 ? fold.sum / fold.count : TimeSeriesNaN.ABSENT,
          fold.hitsCount > 0 ? fold.hitsSum.divide(BigInteger.valueOf(fold.hitsCount)).longValueExact() : null));
    }
    rows.sort(Comparator.comparingLong(Sample::ts).thenComparing(Sample::host));
    return rows;
  }

  /** Writes {@code block} (ascending timestamps) as one sealed block, with the statistics a compaction would declare. */
  private static void appendBlock(final TimeSeriesSealedStore store, final List<Sample> block) throws IOException {
    appendBlock(store, block, block.getFirst().ts());
  }

  /** The same, declaring {@code declaredMinTs} as the block's first timestamp, which is a lie when it is not the first sample's. */
  private static void appendBlock(final TimeSeriesSealedStore store, final List<Sample> block, final long declaredMinTs)
      throws IOException {
    final int n = block.size();
    final long[] timestamps = new long[n];
    final String[] hosts = new String[n];
    final double[] temps = new double[n];
    final long[] hits = new long[n];
    final long[] hitsAbsent = new long[(n + 63) >>> 6];
    final Set<String> distinctHosts = new LinkedHashSet<>();
    double min = Double.NaN;
    double max = Double.NaN;
    double sum = 0;
    long realTemps = 0;
    long realHits = 0;
    for (int i = 0; i < n; i++) {
      final Sample sample = block.get(i);
      timestamps[i] = sample.ts();
      hosts[i] = sample.host();
      distinctHosts.add(sample.host());
      temps[i] = sample.temp();
      if (!Double.isNaN(sample.temp())) {
        min = Double.isNaN(min) ? sample.temp() : Math.min(min, sample.temp());
        max = Double.isNaN(max) ? sample.temp() : Math.max(max, sample.temp());
        sum += sample.temp();
        realTemps++;
      }
      if (sample.hits() == null)
        hitsAbsent[i >>> 6] |= 1L << (i & 63);
      else {
        hits[i] = sample.hits();
        realHits++;
      }
    }
    store.appendBlock(n, declaredMinTs, timestamps[n - 1], new byte[][] {
            DeltaOfDeltaCodec.encode(timestamps),
            DictionaryCodec.encode(hosts),
            GorillaXORCodec.encode(temps),
            Simple8bCodec.encode(hits, hitsAbsent) },
        new double[] { Double.NaN, Double.NaN, min, Double.NaN }, new double[] { Double.NaN, Double.NaN, max, Double.NaN },
        new double[] { Double.NaN, Double.NaN, realTemps > 0 ? sum : Double.NaN, Double.NaN },
        new long[] { 0, 0, realTemps, realHits },
        new String[][] { null, distinctHosts.toArray(new String[0]), null, null });
  }

  /**
   * Issue #11984, on the sealed store itself: a block is downsampled when that reduces it, that is when two of its samples share a
   * (tag values, bucket), and for no other reason. The marker of a downsampled block is persisted since issue #12669
   * ({@link TimeSeriesDownsampleMarkerPersistenceTest}), but a block of an older record has none, and what it cannot say the samples
   * do. These tests pin the outcome: a store that was closed and opened again does not rewrite a block that
   * was downsampled before (and does not move its timestamps onto a bucket of the next finer tier), a block that has one sample per
   * group is left as it is whatever its average spacing, a block that is not sorted is judged by its groups like any other, and every
   * rewrite leaves fewer samples than it found, which is what the replication reads to know the file changed.
   *
   * @author lvca (l.garulli@arcadedata.com)
   */
  @Nested
  class DownsampleReducibility {

    private static final String BASE_DIR   = "target/databases/TimeSeriesDownsampleReducibility";
    private static final String STORE_PATH = BASE_DIR + "/store";

    private static final long MINUTE = 60_000L;
    private static final long H      = 60 * MINUTE;
    private static final long DAY    = 24 * H;

    private static final List<Integer> TAG_COLUMNS     = List.of(1, 2);
    private static final List<Integer> NUMERIC_COLUMNS = List.of(3);

    private static final List<ColumnDefinition> COLUMNS = List.of(
        new ColumnDefinition("ts", Type.LONG, ColumnDefinition.ColumnRole.TIMESTAMP),
        new ColumnDefinition("host", Type.STRING, ColumnDefinition.ColumnRole.TAG),
        new ColumnDefinition("dc", Type.STRING, ColumnDefinition.ColumnRole.TAG),
        new ColumnDefinition("v", Type.DOUBLE, ColumnDefinition.ColumnRole.FIELD));

    private record Sample(long ts, String host, String dc, double v) {
    }

    @BeforeEach
    void setUp() {
      FileUtils.deleteRecursively(new File(BASE_DIR));
      new File(BASE_DIR).mkdirs();
    }

    @AfterEach
    void tearDown() {
      FileUtils.deleteRecursively(new File(BASE_DIR));
    }

    // Regression: #11984
    /**
     * A block downsampled to a day on a grid that starts at 18:30 holds one sample per day, at 18:30. After a restart its marker is
     * gone, and a pass of the hourly tier (offset 0, which the daily grid is not nested in) used to select it, floor every timestamp to
     * 18:00 and leave the daily tier to put each of them into the PREVIOUS day: one bucket back per restart.
     */
    @Test
    void aReopenedStoreDoesNotMoveABlockDownsampledOnANonNestedGrid() throws Exception {
      final long dailyOffset = 18 * H + 30 * MINUTE;
      final List<Sample> raw = new ArrayList<>();
      for (int day = 0; day < 4; day++)
        for (int i = 0; i < 3; i++)
          raw.add(new Sample(dailyOffset + day * DAY + i * 10 * MINUTE, "a", "x", day * 10 + i));

      final List<Sample> daily = new ArrayList<>();
      try (final TimeSeriesSealedStore store = new TimeSeriesSealedStore(STORE_PATH, COLUMNS)) {
        appendBlock(store, raw);
        store.downsampleBlocks(Long.MAX_VALUE, DAY, dailyOffset, 0, TAG_COLUMNS, NUMERIC_COLUMNS);
        assertThat(store.getDownsampleRewriteCount()).isEqualTo(1L);
        assertThat(store.getTotalSampleCount()).as("12 samples folded into one per day").isEqualTo(4L);
        daily.addAll(readAll(store));
      }
      assertThat(daily).extracting(Sample::ts).containsExactly(dailyOffset, dailyOffset + DAY, dailyOffset + 2 * DAY, dailyOffset + 3 * DAY);

      // a restart, as many as it takes: the marker is lost every time and the rows must not move
      for (int restart = 0; restart < 3; restart++)
        try (final TimeSeriesSealedStore store = new TimeSeriesSealedStore(STORE_PATH, COLUMNS)) {
          store.downsampleBlocks(Long.MAX_VALUE, H, 0L, 0, TAG_COLUMNS, NUMERIC_COLUMNS);
          store.downsampleBlocks(Long.MAX_VALUE, DAY, dailyOffset, 0, TAG_COLUMNS, NUMERIC_COLUMNS);

          assertThat(store.getDownsampleRewriteCount()).as("rewrites after restart %d", restart + 1).isZero();
          assertThat(readAll(store)).containsExactlyElementsOf(daily);
        }
    }

    // Regression: #11984
    /**
     * Three series with one sample each per hour, interleaved every 20 minutes: an average spacing of 20 minutes, which the density test
     * read as "downsampling would fold these", and not one hour holds two samples of a series. Nothing to fold, so nothing is rewritten:
     * before, the pass moved every timestamp to its bucket start and left as many samples as it found.
     */
    @Test
    void aBlockWithOneSamplePerGroupIsNotRewrittenWhateverItsAverageSpacing() throws Exception {
      final List<Sample> raw = new ArrayList<>();
      for (int i = 0; i < 18; i++)
        raw.add(new Sample(i * 20 * MINUTE, String.valueOf((char) ('a' + i % 3)), "x", i));

      try (final TimeSeriesSealedStore store = new TimeSeriesSealedStore(STORE_PATH, COLUMNS)) {
        appendBlock(store, raw);

        store.downsampleBlocks(Long.MAX_VALUE, H, 0L, 0, TAG_COLUMNS, NUMERIC_COLUMNS);
        assertThat(store.getDownsampleRewriteCount()).isZero();
        assertThat(readAll(store)).containsExactlyElementsOf(sorted(raw));
        assertThat(store.snapshotBlockDirectory(Long.MIN_VALUE, Long.MAX_VALUE).blocks()).as("the verdict of the pass")
            .extracting(block -> block.isIrreducibleOn(new TimeSeriesSealedStore.DownsampleGrid(H, 0L))).containsExactly(true);

        // the verdict is the one of THAT grid: two-hour buckets hold two samples of every series, and the block is folded
        store.downsampleBlocks(Long.MAX_VALUE, 2 * H, 0L, 0, TAG_COLUMNS, NUMERIC_COLUMNS);
        assertThat(store.getDownsampleRewriteCount()).isEqualTo(1L);
        assertThat(store.getTotalSampleCount()).as("18 samples, three series, three buckets").isEqualTo(9L);
      }
    }

    // Regression: #11984
    /** The same after a restart: the first pass of the new process proves the block irreducible again, by reading it, and writes nothing. */
    @Test
    void aReopenedStoreProvesAnIrreducibleBlockAgainWithoutRewritingIt() throws Exception {
      final List<Sample> raw = new ArrayList<>();
      for (int i = 0; i < 12; i++)
        raw.add(new Sample(i * 90 * MINUTE, "a", "x", i));

      try (final TimeSeriesSealedStore store = new TimeSeriesSealedStore(STORE_PATH, COLUMNS)) {
        appendBlock(store, raw);
      }
      try (final TimeSeriesSealedStore store = new TimeSeriesSealedStore(STORE_PATH, COLUMNS)) {
        store.downsampleBlocks(Long.MAX_VALUE, H, 0L, 0, TAG_COLUMNS, NUMERIC_COLUMNS);
        store.downsampleBlocks(Long.MAX_VALUE, H, 0L, 0, TAG_COLUMNS, NUMERIC_COLUMNS);
        assertThat(store.getDownsampleRewriteCount()).isZero();
        assertThat(readAll(store)).containsExactlyElementsOf(raw);
      }
    }

    // Regression: #11984
    /** Samples that agree on the bucket and on some tag only are not in one group: the series are told apart by ALL their tags. */
    @Test
    void samplesAreOneGroupOnlyWhenEveryTagAgrees() throws Exception {
      final List<Sample> distinct = List.of(
          new Sample(5 * MINUTE, "a", "x", 1), new Sample(10 * MINUTE, "a", "y", 2), new Sample(15 * MINUTE, "b", "x", 3),
          new Sample(5 * H + MINUTE, "a", "x", 4));
      try (final TimeSeriesSealedStore store = new TimeSeriesSealedStore(STORE_PATH, COLUMNS)) {
        appendBlock(store, distinct);
        store.downsampleBlocks(Long.MAX_VALUE, H, 0L, 0, TAG_COLUMNS, NUMERIC_COLUMNS);
        assertThat(store.getDownsampleRewriteCount()).as("four groups of one sample").isZero();
        assertThat(store.getTotalSampleCount()).isEqualTo(4L);
      }

      final List<Sample> shared = List.of(
          new Sample(5 * MINUTE, "a", "x", 1), new Sample(10 * MINUTE, "a", "y", 2), new Sample(15 * MINUTE, "b", "x", 3),
          new Sample(20 * MINUTE, "a", "x", 5), new Sample(5 * H + MINUTE, "a", "x", 4));
      try (final TimeSeriesSealedStore store = new TimeSeriesSealedStore(BASE_DIR + "/shared", COLUMNS)) {
        appendBlock(store, shared);
        store.downsampleBlocks(Long.MAX_VALUE, H, 0L, 0, TAG_COLUMNS, NUMERIC_COLUMNS);
        assertThat(store.getDownsampleRewriteCount()).isEqualTo(1L);
        assertThat(readAll(store)).containsExactly(new Sample(0L, "a", "x", 3.0), new Sample(0L, "a", "y", 2.0),
            new Sample(0L, "b", "x", 3.0), new Sample(5 * H, "a", "x", 4.0));
      }
    }

    // Regression: #11984
    /** The verdict is about the samples, which a retention rewrite of the file copies verbatim: it must come across, or every pass would read the history again. */
    @Test
    void theVerdictSurvivesARewriteOfTheFile() throws Exception {
      try (final TimeSeriesSealedStore store = new TimeSeriesSealedStore(STORE_PATH, COLUMNS)) {
        appendBlock(store, List.of(new Sample(0L, "a", "x", 1), new Sample(H, "a", "x", 2), new Sample(2 * H, "a", "x", 3)));
        appendBlock(store, List.of(new Sample(10 * H, "a", "x", 4), new Sample(11 * H, "a", "x", 5), new Sample(12 * H, "a", "x", 6)));
        store.downsampleBlocks(Long.MAX_VALUE, H, 0L, 0, TAG_COLUMNS, NUMERIC_COLUMNS);
        assertThat(store.getDownsampleRewriteCount()).isZero();

        store.truncateBefore(5 * H);

        assertThat(store.getBlockCount()).isEqualTo(1);
        assertThat(store.snapshotBlockDirectory(Long.MIN_VALUE, Long.MAX_VALUE).blocks())
            .extracting(block -> block.isIrreducibleOn(new TimeSeriesSealedStore.DownsampleGrid(H, 0L))).containsExactly(true);
      }
    }

    // Regression: #11984
    /**
     * A type has a tier per grid and a pass runs all of them in turn: a block that is irreducible on every one of them has to remember
     * every one, or the tiers would overwrite each other's verdict and read the block again on each pass.
     */
    @Test
    void everyTierKeepsItsOwnVerdict() throws Exception {
      final List<Sample> raw = new ArrayList<>();
      for (int day = 0; day < 5; day++)
        raw.add(new Sample(day * DAY + 7 * MINUTE, "a", "x", day));

      final TimeSeriesSealedStore.DownsampleGrid hourly = new TimeSeriesSealedStore.DownsampleGrid(H, 0L);
      final TimeSeriesSealedStore.DownsampleGrid sixHourly = new TimeSeriesSealedStore.DownsampleGrid(6 * H, 30 * MINUTE);
      try (final TimeSeriesSealedStore store = new TimeSeriesSealedStore(STORE_PATH, COLUMNS)) {
        appendBlock(store, raw);
        for (int pass = 0; pass < 3; pass++) {
          store.downsampleBlocks(Long.MAX_VALUE, hourly.granularityMs(), hourly.offsetMs(), 0, TAG_COLUMNS, NUMERIC_COLUMNS);
          store.downsampleBlocks(Long.MAX_VALUE, sixHourly.granularityMs(), sixHourly.offsetMs(), 0, TAG_COLUMNS, NUMERIC_COLUMNS);
        }

        assertThat(store.getDownsampleRewriteCount()).isZero();
        assertThat(store.snapshotBlockDirectory(Long.MIN_VALUE, Long.MAX_VALUE).blocks())
            .extracting(block -> block.isIrreducibleOn(hourly), block -> block.isIrreducibleOn(sixHourly))
            .containsExactly(tuple(true, true));
      }
    }

    // Regression: #11984
    /** What a block remembers is bounded: the grids of tiers altered over and over push the oldest verdicts out instead of piling up. */
    @Test
    void aBlockRemembersAtMostAFewGrids() throws Exception {
      // samples far enough apart to share no bucket of any grid below
      final List<Sample> raw = new ArrayList<>();
      for (int i = 0; i < 3; i++)
        raw.add(new Sample(i * 1_000 * DAY, "a", "x", i));

      final int grids = TimeSeriesSealedStore.MAX_VERIFIED_GRIDS + 12;
      try (final TimeSeriesSealedStore store = new TimeSeriesSealedStore(STORE_PATH, COLUMNS)) {
        appendBlock(store, raw);
        for (int i = 1; i <= grids; i++)
          store.downsampleBlocks(Long.MAX_VALUE, i * H, 0L, 0, TAG_COLUMNS, NUMERIC_COLUMNS);

        assertThat(store.getDownsampleRewriteCount()).isZero();
        assertThat(store.snapshotBlockDirectory(Long.MIN_VALUE, Long.MAX_VALUE).blocks()).singleElement()
            .extracting(block -> block.irreducibleOn.length).isEqualTo(TimeSeriesSealedStore.MAX_VERIFIED_GRIDS);
      }
    }

    // Regression: #11984
    /**
     * Samples of one bucket are adjacent in a block that is sorted by time, and a block that is not has them anywhere: it is judged by
     * its groups all the same, because the sweep folds it as any other and a rewrite that left as many samples as it found would not
     * be handed to the followers.
     */
    @Test
    void aBlockOutOfOrderIsJudgedByItsGroups() throws Exception {
      try (final TimeSeriesSealedStore store = new TimeSeriesSealedStore(STORE_PATH, COLUMNS)) {
        appendBlock(store, List.of(new Sample(2 * H + 5 * MINUTE, "a", "x", 1), new Sample(5 * MINUTE, "a", "x", 2),
            new Sample(3 * H + 5 * MINUTE, "a", "x", 3), new Sample(H + 5 * MINUTE, "a", "x", 4)));
        store.downsampleBlocks(Long.MAX_VALUE, H, 0L, 0, TAG_COLUMNS, NUMERIC_COLUMNS);
        assertThat(store.getDownsampleRewriteCount()).as("four buckets of one sample, in no order").isZero();
        assertThat(store.getTotalSampleCount()).isEqualTo(4L);
      }

      try (final TimeSeriesSealedStore store = new TimeSeriesSealedStore(BASE_DIR + "/shared", COLUMNS)) {
        appendBlock(store, List.of(new Sample(2 * H + 5 * MINUTE, "a", "x", 1), new Sample(5 * MINUTE, "a", "x", 2),
            new Sample(2 * H + 10 * MINUTE, "a", "x", 5), new Sample(6 * MINUTE, "a", "x", 4)));
        store.downsampleBlocks(Long.MAX_VALUE, H, 0L, 0, TAG_COLUMNS, NUMERIC_COLUMNS);
        assertThat(store.getDownsampleRewriteCount()).isEqualTo(1L);
        assertThat(readAll(store)).containsExactly(new Sample(0L, "a", "x", 3.0), new Sample(2 * H, "a", "x", 3.0));
      }
    }

    // Regression: #11984
    /**
     * Two small downsampled blocks of buckets that are apart are merged into one, as the merge of small blocks does (the consolidation
     * a feed slower than a block per pass relies on), and the merged block, which a restart strips of its marker, still has one sample
     * per group: an hourly and a daily pass rewrite nothing and move nothing.
     */
    @Test
    void aMergeOfDownsampledBlocksOfDisjointBucketsIsNotRewrittenAfterARestart() throws Exception {
      final long off = 18 * H + 30 * MINUTE;
      final List<Sample> rows;
      try (final TimeSeriesSealedStore store = new TimeSeriesSealedStore(STORE_PATH, COLUMNS)) {
        appendBlock(store, List.of(new Sample(off, "a", "x", 1), new Sample(off + 10 * MINUTE, "a", "x", 3),
            new Sample(off + DAY, "a", "x", 5), new Sample(off + DAY + 10 * MINUTE, "a", "x", 7)));
        appendBlock(store, List.of(new Sample(off + 2 * DAY, "a", "x", 9), new Sample(off + 2 * DAY + 10 * MINUTE, "a", "x", 11),
            new Sample(off + 3 * DAY, "a", "x", 13), new Sample(off + 3 * DAY + 10 * MINUTE, "a", "x", 15)));
        store.downsampleBlocks(off + 2 * DAY, DAY, off, 0, TAG_COLUMNS, NUMERIC_COLUMNS);
        store.downsampleBlocks(Long.MAX_VALUE, DAY, off, 0, TAG_COLUMNS, NUMERIC_COLUMNS);
        rows = readAll(store);
        assertThat(rows).extracting(Sample::ts).containsExactly(off, off + DAY, off + 2 * DAY, off + 3 * DAY);
        assertThat(store.getBlockCount()).isEqualTo(2);

        final TimeSeriesSealedStore.MergePlan plan = store.prepareMerge(DeltaOfDeltaCodec.MAX_BLOCK_SIZE, 0L, 1);
        assertThat(plan).isNotNull();
        assertThat(store.commitMerge(plan)).isTrue();
        assertThat(store.getBlockCount()).isEqualTo(1);
        assertThat(readAll(store)).containsExactlyElementsOf(rows);
      }

      try (final TimeSeriesSealedStore store = new TimeSeriesSealedStore(STORE_PATH, COLUMNS)) {
        store.downsampleBlocks(Long.MAX_VALUE, H, 0L, 0, TAG_COLUMNS, NUMERIC_COLUMNS);
        store.downsampleBlocks(Long.MAX_VALUE, DAY, off, 0, TAG_COLUMNS, NUMERIC_COLUMNS);

        assertThat(store.getDownsampleRewriteCount()).isZero();
        assertThat(readAll(store)).containsExactlyElementsOf(rows);
      }
    }

    // Regression: #11984
    /**
     * A block that cannot be read (its CRC does not match) fails the pass, before anything is written. A rewrite copies the blocks it
     * keeps and stamps a CRC computed over the bytes it copied, so a pass that went on around the damaged block to fold the one next to
     * it would have made the damage look like data: after the reopen the block must still fail its CRC, as it did before.
     */
    @Test
    void aBlockThatCannotBeReadFailsThePassBeforeAnythingIsRewritten() throws Exception {
      writeStoreWithAFirstBlockThatCannotBeRead(
          List.of(new Sample(5 * MINUTE, "a", "x", 1), new Sample(10 * MINUTE, "a", "x", 3), new Sample(15 * MINUTE, "a", "x", 5)),
          List.of(new Sample(5 * H + 5 * MINUTE, "a", "x", 2), new Sample(5 * H + 10 * MINUTE, "a", "x", 4)));

      try (final TimeSeriesSealedStore store = new TimeSeriesSealedStore(STORE_PATH, COLUMNS)) {
        assertThatThrownBy(() -> store.downsampleBlocks(Long.MAX_VALUE, H, 0L, 0, TAG_COLUMNS, NUMERIC_COLUMNS))
            .isInstanceOf(IOException.class).hasMessageContaining("CRC mismatch");

        assertThat(store.getDownsampleRewriteCount()).as("the block that can be read was not folded either").isZero();
        assertThat(store.getTotalSampleCount()).isEqualTo(5L);
      }

      try (final TimeSeriesSealedStore store = new TimeSeriesSealedStore(STORE_PATH, COLUMNS)) {
        assertThat(store.getTotalSampleCount()).isEqualTo(5L);
        assertThatThrownBy(() -> readAll(store)).as("the damaged block, read after the failed pass and a reopen")
            .hasStackTraceContaining("CRC mismatch");
      }
    }

    // Regression: #11984
    /**
     * The proof that precedes a pass reads every old block, and one it cannot read must not stop it from proving the others: it
     * leaves that block without a verdict (it is not taken for an irreducible one), and the pass that follows fails on it.
     */
    @Test
    void theProofSkipsABlockThatCannotBeReadAndProvesTheOthers() throws Exception {
      writeStoreWithAFirstBlockThatCannotBeRead(
          List.of(new Sample(5 * MINUTE, "a", "x", 1), new Sample(10 * MINUTE, "a", "x", 3), new Sample(15 * MINUTE, "a", "x", 5)),
          List.of(new Sample(5 * H + 5 * MINUTE, "a", "x", 2), new Sample(6 * H + 10 * MINUTE, "a", "x", 4)));

      try (final TimeSeriesSealedStore store = new TimeSeriesSealedStore(STORE_PATH, COLUMNS)) {
        store.proveBlocksIrreducible(Long.MAX_VALUE, H, 0L, 0, TAG_COLUMNS);

        assertThat(store.snapshotBlockDirectory(Long.MIN_VALUE, Long.MAX_VALUE).blocks())
            .extracting(block -> block.isIrreducibleOn(new TimeSeriesSealedStore.DownsampleGrid(H, 0L)))
            .as("the block nobody could read, then the one with a sample per bucket").containsExactly(false, true);

        assertThatThrownBy(() -> store.downsampleBlocks(Long.MAX_VALUE, H, 0L, 0, TAG_COLUMNS, NUMERIC_COLUMNS))
            .isInstanceOf(IOException.class).hasMessageContaining("CRC mismatch");
        assertThat(store.getDownsampleRewriteCount()).isZero();
      }
    }

    /** Writes two blocks and flips a byte in the data of the first, so its CRC no longer matches once the store is opened again. */
    private static void writeStoreWithAFirstBlockThatCannotBeRead(final List<Sample> first, final List<Sample> second) throws IOException {
      final long corruptAt;
      try (final TimeSeriesSealedStore store = new TimeSeriesSealedStore(STORE_PATH, COLUMNS)) {
        appendBlock(store, first);
        appendBlock(store, second);
        final TimeSeriesSealedStore.BlockEntry entry = store.snapshotBlockDirectory(Long.MIN_VALUE, Long.MAX_VALUE).blocks().get(0);
        corruptAt = entry.columnOffsets[entry.columnOffsets.length - 1];
      }
      try (final RandomAccessFile file = new RandomAccessFile(STORE_PATH + TimeSeriesSealedStore.FILE_EXTENSION, "rw")) {
        file.seek(corruptAt);
        final int original = file.read();
        file.seek(corruptAt);
        file.write(original ^ 0xFF);
      }
    }

    // ---- Helpers ----

    private static List<Sample> sorted(final List<Sample> samples) {
      final List<Sample> copy = new ArrayList<>(samples);
      copy.sort(Comparator.comparingLong(Sample::ts).thenComparing(Sample::host).thenComparing(Sample::dc).thenComparingDouble(Sample::v));
      return copy;
    }

    private static List<Sample> readAll(final TimeSeriesSealedStore store) throws IOException {
      final List<Sample> rows = new ArrayList<>();
      for (final Object[] row : store.scanRange(Long.MIN_VALUE, Long.MAX_VALUE, null, null))
        rows.add(new Sample((long) row[0], (String) row[1], (String) row[2], (double) row[3]));
      // rows of one bucket have no defined order between tag sets
      return sorted(rows);
    }

    /** Writes {@code block} as one sealed block, in the order given, with the statistics a compaction would declare. */
    private static void appendBlock(final TimeSeriesSealedStore store, final List<Sample> block) throws IOException {
      final int n = block.size();
      final long[] timestamps = new long[n];
      final String[] hosts = new String[n];
      final String[] dcs = new String[n];
      final double[] values = new double[n];
      final Set<String> distinctHosts = new LinkedHashSet<>();
      final Set<String> distinctDcs = new LinkedHashSet<>();
      long minTs = Long.MAX_VALUE;
      long maxTs = Long.MIN_VALUE;
      double min = Double.NaN;
      double max = Double.NaN;
      double sum = 0;
      for (int i = 0; i < n; i++) {
        final Sample sample = block.get(i);
        timestamps[i] = sample.ts();
        hosts[i] = sample.host();
        dcs[i] = sample.dc();
        values[i] = sample.v();
        distinctHosts.add(sample.host());
        distinctDcs.add(sample.dc());
        minTs = Math.min(minTs, sample.ts());
        maxTs = Math.max(maxTs, sample.ts());
        min = Double.isNaN(min) ? sample.v() : Math.min(min, sample.v());
        max = Double.isNaN(max) ? sample.v() : Math.max(max, sample.v());
        sum += sample.v();
      }
      store.appendBlock(n, minTs, maxTs, new byte[][] {
              DeltaOfDeltaCodec.encode(timestamps),
              DictionaryCodec.encode(hosts),
              DictionaryCodec.encode(dcs),
              GorillaXORCodec.encode(values) },
          new double[] { Double.NaN, Double.NaN, Double.NaN, min }, new double[] { Double.NaN, Double.NaN, Double.NaN, max },
          new double[] { Double.NaN, Double.NaN, Double.NaN, sum }, new long[] { 0, 0, 0, n },
          new String[][] { null, distinctHosts.toArray(new String[0]), distinctDcs.toArray(new String[0]), null });
    }
  }
}
