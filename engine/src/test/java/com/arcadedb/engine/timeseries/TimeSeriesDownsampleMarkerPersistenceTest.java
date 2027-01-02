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
import com.arcadedb.schema.Type;
import com.arcadedb.utility.FileUtils;
import com.arcadedb.utility.ShortTransferFileChannel;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #12669: the granularity a sealed block was downsampled to ({@code BlockEntry.downsampledGranularityMs}) lived in memory only,
 * so a restart, an install of the sealed file or a follower taking over as leader read every downsampled block as raw. The merge of
 * small blocks then put downsampled blocks together with each other and with raw ones, and a finer tier on a grid that is not nested
 * in the coarse one folded the merged block: it floored the coarse rows onto its own grid, and the coarse tier then put each of them
 * into the PREVIOUS coarse bucket, for good.
 * <p>
 * The marker is now written in the block record ("TSB5"), by every path that writes a block, and read back by the directory load.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class TimeSeriesDownsampleMarkerPersistenceTest {

  private static final String BASE_DIR   = "target/databases/TimeSeriesDownsampleMarkerPersistenceTest";
  private static final String STORE_PATH = BASE_DIR + "/store";

  private static final long MINUTE = 60_000L;
  private static final long H      = 60 * MINUTE;
  private static final long DAY    = 24 * H;
  /** A local midnight in UTC+5:30: a daily grid the hourly grid at offset 0 is not nested in. */
  private static final long OFF    = 18 * H + 30 * MINUTE;

  private static final int TSB4 = 0x54534234;
  private static final int TSB5 = 0x54534235;

  private static final List<Integer> TAG_COLUMNS     = List.of(1);
  private static final List<Integer> NUMERIC_COLUMNS = List.of(2);

  private static final List<ColumnDefinition> COLUMNS = List.of(
      new ColumnDefinition("ts", Type.LONG, ColumnDefinition.ColumnRole.TIMESTAMP),
      new ColumnDefinition("host", Type.STRING, ColumnDefinition.ColumnRole.TAG),
      new ColumnDefinition("v", Type.DOUBLE, ColumnDefinition.ColumnRole.FIELD));

  private record Sample(long ts, String host, double v) {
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

  /**
   * The sequence of the issue: two daily passes on an 18:30 grid whose last and first buckets meet, so each output block holds a
   * row for the bucket of day 1; a restart; the merge of small blocks; an hourly pass and a daily pass. The rows stay at 18:30.
   */
  @Test
  void aRestartDoesNotLetTheMergeAndAFinerTierMoveDownsampledRowsIntoThePreviousBucket() throws Exception {
    final List<Sample> rows = writeTwoDailyPassesThatMeetOnDayOne();

    try (final TimeSeriesSealedStore store = new TimeSeriesSealedStore(STORE_PATH, COLUMNS)) {
      assertThat(markers(store)).as("the marker of both blocks survives the reopen").containsExactly(DAY, DAY);

      // the merge runs before the downsampling in every maintenance pass
      final TimeSeriesSealedStore.MergePlan plan = store.prepareMerge(DeltaOfDeltaCodec.MAX_BLOCK_SIZE, 0L, 1);
      assertThat(plan).as("two small blocks of the same granularity are still consolidated").isNotNull();
      assertThat(store.commitMerge(plan)).isTrue();
      assertThat(markers(store)).as("the merged block keeps the granularity of its sources").containsExactly(DAY);

      store.downsampleBlocks(Long.MAX_VALUE, H, 0L, 0, TAG_COLUMNS, NUMERIC_COLUMNS);
      store.downsampleBlocks(Long.MAX_VALUE, DAY, OFF, 0, TAG_COLUMNS, NUMERIC_COLUMNS);

      assertThat(store.getDownsampleRewriteCount()).as("neither tier rewrites a block downsampled to a day").isZero();
      assertThat(readAll(store)).containsExactlyElementsOf(rows);
    }

    // and the merged block keeps it across one more restart: the merge wrote it into its record
    try (final TimeSeriesSealedStore store = new TimeSeriesSealedStore(STORE_PATH, COLUMNS)) {
      assertThat(markers(store)).containsExactly(DAY);
      store.downsampleBlocks(Long.MAX_VALUE, H, 0L, 0, TAG_COLUMNS, NUMERIC_COLUMNS);
      store.downsampleBlocks(Long.MAX_VALUE, DAY, OFF, 0, TAG_COLUMNS, NUMERIC_COLUMNS);
      assertThat(store.getDownsampleRewriteCount()).isZero();
      assertThat(readAll(store)).extracting(Sample::ts).containsExactly(OFF, OFF + DAY, OFF + DAY, OFF + 2 * DAY);
    }
  }

  /** After a restart a downsampled block and a raw one are of different granularities, as they were before it: no merge. */
  @Test
  void theMergeDoesNotJoinADownsampledBlockWithARawOneAfterARestart() throws Exception {
    try (final TimeSeriesSealedStore store = new TimeSeriesSealedStore(STORE_PATH, COLUMNS)) {
      appendBlock(store, List.of(new Sample(OFF, "a", 1), new Sample(OFF + 10 * MINUTE, "a", 3)));
      appendBlock(store, List.of(new Sample(OFF + 3 * DAY, "a", 5), new Sample(OFF + 3 * DAY + 10 * MINUTE, "a", 7)));
      // only the first block is old enough
      store.downsampleBlocks(OFF + 2 * DAY, DAY, OFF, 0, TAG_COLUMNS, NUMERIC_COLUMNS);
      assertThat(markers(store)).containsExactly(DAY, 0L);
      assertThat(store.prepareMerge(DeltaOfDeltaCodec.MAX_BLOCK_SIZE, 0L, 1)).as("before the restart").isNull();
    }

    try (final TimeSeriesSealedStore store = new TimeSeriesSealedStore(STORE_PATH, COLUMNS)) {
      assertThat(markers(store)).containsExactly(DAY, 0L);
      assertThat(store.prepareMerge(DeltaOfDeltaCodec.MAX_BLOCK_SIZE, 0L, 1)).as("after the restart").isNull();
      assertThat(store.getBlockCount()).isEqualTo(2);
    }
  }

  /**
   * A downsampled block is written "TSB5", a raw one keeps the "TSB4" record, and a file holding a TSB5 block is stamped with the
   * version that says it may: a build that reads up to version 4 refuses it at the header instead of stopping its directory scan
   * at the first TSB5 block, which would read as an empty store.
   */
  @Test
  void aDownsampledBlockIsWrittenTsb5AndARawOneTsb4InAFileOfTheCurrentVersion() throws Exception {
    try (final TimeSeriesSealedStore store = new TimeSeriesSealedStore(STORE_PATH, COLUMNS)) {
      appendBlock(store, List.of(new Sample(OFF, "a", 1), new Sample(OFF + 10 * MINUTE, "a", 3)));
      appendBlock(store, List.of(new Sample(OFF + 3 * DAY, "a", 5), new Sample(OFF + 3 * DAY + 10 * MINUTE, "a", 7)));
      assertThat(magics(store)).as("raw blocks").containsExactly(TSB4, TSB4);

      store.downsampleBlocks(OFF + 2 * DAY, DAY, OFF, 0, TAG_COLUMNS, NUMERIC_COLUMNS);
      assertThat(magics(store)).containsExactly(TSB5, TSB4);
    }

    try (final RandomAccessFile file = new RandomAccessFile(STORE_PATH + TimeSeriesSealedStore.FILE_EXTENSION, "r")) {
      file.seek(4);
      assertThat(file.readByte()).isEqualTo((byte) TimeSeriesSealedStore.CURRENT_VERSION);
    }
    assertThat(TimeSeriesSealedStore.CURRENT_VERSION).as("a build that reads up to 4 refuses the file").isEqualTo(5);

    // what a build that does not know this version does with it: refuse it loudly
    try (final RandomAccessFile file = new RandomAccessFile(STORE_PATH + TimeSeriesSealedStore.FILE_EXTENSION, "rw")) {
      file.seek(4);
      file.writeByte(TimeSeriesSealedStore.CURRENT_VERSION + 1);
    }
    assertThatThrownBy(() -> new TimeSeriesSealedStore(STORE_PATH, COLUMNS)).isInstanceOf(IOException.class)
        .hasMessageContaining("Unsupported sealed store format version");
  }

  /**
   * While a peer of the cluster cannot read a TSB5 block, none is written and the file keeps the version that peer reads: the blocks
   * keep their markers in memory only. The next rewrite after every peer reads it records them.
   */
  @Test
  void theOldRecordAndVersionAreWrittenUntilTheRecordMayBeWritten() throws Exception {
    final AtomicBoolean everyPeerReadsIt = new AtomicBoolean();
    try (final TimeSeriesSealedStore store = new TimeSeriesSealedStore(STORE_PATH, COLUMNS)) {
      store.setDownsampledGranularityWritable(everyPeerReadsIt::get);
      appendBlock(store, List.of(new Sample(OFF, "a", 1), new Sample(OFF + 10 * MINUTE, "a", 3)));
      appendBlock(store, List.of(new Sample(-5 * DAY, "a", 0), new Sample(-5 * DAY + MINUTE, "a", 0)));
      appendBlock(store, List.of(new Sample(-9 * DAY, "a", 0), new Sample(-9 * DAY + MINUTE, "a", 0)));

      // one pass per block: the blocks one pass rewrites come out as one
      for (final long cutoff : new long[] { -7 * DAY, 0L, Long.MAX_VALUE })
        store.downsampleBlocks(cutoff, DAY, OFF, 0, TAG_COLUMNS, NUMERIC_COLUMNS);
      assertThat(magics(store)).containsExactly(TSB4, TSB4, TSB4);
      assertThat(fileVersion()).isEqualTo(TimeSeriesSealedStore.OWNED_HEADER_VERSION);
      assertThat(markers(store)).as("known until the store is closed").containsExactly(DAY, DAY, DAY);

      // a rewrite that copies them is held to the same answer
      store.truncateBefore(-7 * DAY);
      assertThat(magics(store)).containsExactly(TSB4, TSB4);
      assertThat(fileVersion()).isEqualTo(TimeSeriesSealedStore.OWNED_HEADER_VERSION);

      everyPeerReadsIt.set(true);
      store.truncateBefore(0L);
      assertThat(magics(store)).containsExactly(TSB5);
      assertThat(fileVersion()).isEqualTo(TimeSeriesSealedStore.CURRENT_VERSION);
    }
    try (final TimeSeriesSealedStore store = new TimeSeriesSealedStore(STORE_PATH, COLUMNS)) {
      assertThat(markers(store)).containsExactly(DAY);
    }
  }

  /** A file whose last TSB5 block is gone is stamped with the version an older build reads again. */
  @Test
  void aFileWithNoDownsampledBlockIsStampedTheVersionBefore() throws Exception {
    try (final TimeSeriesSealedStore store = new TimeSeriesSealedStore(STORE_PATH, COLUMNS)) {
      appendBlock(store, List.of(new Sample(OFF, "a", 1), new Sample(OFF + 10 * MINUTE, "a", 3)));
      appendBlock(store, List.of(new Sample(OFF + 3 * DAY, "a", 5), new Sample(OFF + 3 * DAY + 10 * MINUTE, "a", 7)));
      store.downsampleBlocks(OFF + 2 * DAY, DAY, OFF, 0, TAG_COLUMNS, NUMERIC_COLUMNS);
      assertThat(fileVersion()).isEqualTo(TimeSeriesSealedStore.CURRENT_VERSION);

      store.truncateBefore(OFF + 2 * DAY);
      assertThat(magics(store)).containsExactly(TSB4);
      assertThat(fileVersion()).isEqualTo(TimeSeriesSealedStore.OWNED_HEADER_VERSION);
    }
  }

  /** A rewrite that copies a downsampled block (a retention truncation here) carries the marker into the record it writes. */
  @Test
  void aRewriteThatKeepsADownsampledBlockKeepsItsMarkerOnDisk() throws Exception {
    final List<Sample> rows;
    try (final TimeSeriesSealedStore store = new TimeSeriesSealedStore(STORE_PATH, COLUMNS)) {
      appendBlock(store, List.of(new Sample(OFF, "a", 1), new Sample(OFF + 10 * MINUTE, "a", 3), new Sample(OFF + DAY, "a", 5),
          new Sample(OFF + DAY + 10 * MINUTE, "a", 7)));
      store.downsampleBlocks(Long.MAX_VALUE, DAY, OFF, 0, TAG_COLUMNS, NUMERIC_COLUMNS);
      // late data, older than the downsampled block, that the retention drops
      appendBlock(store, List.of(new Sample(-5 * DAY, "a", 0), new Sample(-5 * DAY + MINUTE, "a", 0)));
      assertThat(markers(store)).containsExactly(0L, DAY);

      store.truncateBefore(0L);
      assertThat(markers(store)).containsExactly(DAY);
      rows = readAll(store);
    }

    try (final TimeSeriesSealedStore store = new TimeSeriesSealedStore(STORE_PATH, COLUMNS)) {
      assertThat(markers(store)).containsExactly(DAY);
      assertThat(magics(store)).containsExactly(TSB5);
      assertThat(readAll(store)).containsExactlyElementsOf(rows);
    }
  }

  /** A follower installing the leader's file, or a node that becomes leader, reads the marker the leader wrote. */
  @Test
  void anInstalledFileCarriesTheMarkerOfItsBlocks() throws Exception {
    final List<Sample> rows = writeTwoDailyPassesThatMeetOnDayOne();
    final byte[] leaderFile;
    try (final TimeSeriesSealedStore leader = new TimeSeriesSealedStore(STORE_PATH, COLUMNS)) {
      leaderFile = leader.readWholeSealedFile();
    }

    try (final TimeSeriesSealedStore follower = new TimeSeriesSealedStore(BASE_DIR + "/follower", COLUMNS)) {
      appendBlock(follower, List.of(new Sample(OFF, "a", 99), new Sample(OFF + MINUTE, "a", 98)));
      follower.installSealedFileBytes(leaderFile);

      assertThat(markers(follower)).containsExactly(DAY, DAY);
      assertThat(readAll(follower)).containsExactlyElementsOf(rows);

      // the follower, now the leader, runs the maintenance
      final TimeSeriesSealedStore.MergePlan plan = follower.prepareMerge(DeltaOfDeltaCodec.MAX_BLOCK_SIZE, 0L, 1);
      assertThat(follower.commitMerge(plan)).isTrue();
      assertThat(markers(follower)).containsExactly(DAY);
      final long rewrites = follower.getDownsampleRewriteCount();
      follower.downsampleBlocks(Long.MAX_VALUE, H, 0L, 0, TAG_COLUMNS, NUMERIC_COLUMNS);
      follower.downsampleBlocks(Long.MAX_VALUE, DAY, OFF, 0, TAG_COLUMNS, NUMERIC_COLUMNS);
      assertThat(follower.getDownsampleRewriteCount()).isEqualTo(rewrites);
      assertThat(readAll(follower)).containsExactlyElementsOf(rows);
    }
  }

  /**
   * The header write that follows the swap fails, on each of the paths that swap a rewritten file in: the file is already stamped with
   * the version its blocks ask for, so no older build takes it for one it can read and stops at the first TSB5 block.
   */
  @Test
  void theFileIsStampedBeforeItIsInstalled() throws Exception {
    final AtomicBoolean failHeader = new AtomicBoolean();
    // the one-byte read of the version that opens the header write, which nothing else makes
    TimeSeriesSealedStore.TEST_CHANNEL_DECORATOR = channel -> new ShortTransferFileChannel(channel, Integer.MAX_VALUE) {
      @Override
      public int read(final ByteBuffer dst, final long position) throws IOException {
        if (failHeader.get() && position == 4 && dst.remaining() == 1)
          throw new IOException("injected header write failure");
        return super.read(dst, position);
      }
    };
    try {
      for (final String path : List.of("downsample", "retention", "truncate")) {
        FileUtils.deleteRecursively(new File(BASE_DIR));
        new File(BASE_DIR).mkdirs();
        final AtomicBoolean recordAllowed = new AtomicBoolean("downsample".equals(path));
        try (final TimeSeriesSealedStore store = new TimeSeriesSealedStore(STORE_PATH, COLUMNS)) {
          store.setDownsampledGranularityWritable(recordAllowed::get);
          appendBlock(store, List.of(new Sample(-5 * DAY, "a", 0)));
          appendBlock(store, List.of(new Sample(OFF, "a", 1), new Sample(OFF + 10 * MINUTE, "a", 3)));
          appendBlock(store, List.of(new Sample(OFF + 9 * DAY, "a", 5)));
          store.flushHeader();
          if (!"downsample".equals(path)) {
            store.downsampleBlocks(OFF + 2 * DAY, DAY, OFF, 0, TAG_COLUMNS, NUMERIC_COLUMNS);
            assertThat(fileVersion()).as(path).isEqualTo(TimeSeriesSealedStore.OWNED_HEADER_VERSION);
            recordAllowed.set(true);
          }

          failHeader.set(true);
          assertThatThrownBy(() -> {
            switch (path) {
            case "downsample" -> store.downsampleBlocks(OFF + 2 * DAY, DAY, OFF, 0, TAG_COLUMNS, NUMERIC_COLUMNS);
            case "retention" -> store.truncateBefore(0L);
            default -> store.truncateToBlockCount(2);
            }
          }).as(path).isInstanceOf(IOException.class).hasMessageContaining("injected");

          assertThat(magics(store)).as(path).contains(TSB5);
          assertThat(fileVersion()).as(path).isEqualTo(TimeSeriesSealedStore.CURRENT_VERSION);
          assertThat(fileBlockCount()).as(path).isEqualTo(store.getBlockCount());
          failHeader.set(false);
        }
      }
    } finally {
      TimeSeriesSealedStore.TEST_CHANNEL_DECORATOR = null;
    }
  }

  // ---- Helpers ----

  private static int fileBlockCount() throws IOException {
    try (final RandomAccessFile file = new RandomAccessFile(STORE_PATH + TimeSeriesSealedStore.FILE_EXTENSION, "r")) {
      file.seek(7);
      return file.readInt();
    }
  }

  /**
   * Two raw blocks of one series, then two daily passes on the 18:30 grid: the first downsamples the block that ends inside the
   * bucket of day 1, the second the block that starts inside it. Each output block holds a row for that bucket, the normal result
   * of incremental downsampling. Answers the rows.
   */
  private static List<Sample> writeTwoDailyPassesThatMeetOnDayOne() throws IOException {
    try (final TimeSeriesSealedStore store = new TimeSeriesSealedStore(STORE_PATH, COLUMNS)) {
      appendBlock(store, List.of(new Sample(OFF, "a", 1), new Sample(OFF + 10 * MINUTE, "a", 3), new Sample(OFF + DAY, "a", 5),
          new Sample(OFF + DAY + 10 * MINUTE, "a", 7)));
      appendBlock(store, List.of(new Sample(OFF + DAY + 2 * H, "a", 9), new Sample(OFF + DAY + 2 * H + 10 * MINUTE, "a", 11),
          new Sample(OFF + 2 * DAY, "a", 13), new Sample(OFF + 2 * DAY + 10 * MINUTE, "a", 15)));

      store.downsampleBlocks(OFF + DAY + H, DAY, OFF, 0, TAG_COLUMNS, NUMERIC_COLUMNS);
      store.downsampleBlocks(Long.MAX_VALUE, DAY, OFF, 0, TAG_COLUMNS, NUMERIC_COLUMNS);

      assertThat(store.getBlockCount()).isEqualTo(2);
      assertThat(markers(store)).containsExactly(DAY, DAY);
      final List<Sample> rows = readAll(store);
      assertThat(rows).containsExactly(new Sample(OFF, "a", 2), new Sample(OFF + DAY, "a", 6), new Sample(OFF + DAY, "a", 10),
          new Sample(OFF + 2 * DAY, "a", 14));
      return rows;
    }
  }

  private static int fileVersion() throws IOException {
    try (final RandomAccessFile file = new RandomAccessFile(STORE_PATH + TimeSeriesSealedStore.FILE_EXTENSION, "r")) {
      file.seek(4);
      return file.readUnsignedByte();
    }
  }

  private static List<Long> markers(final TimeSeriesSealedStore store) {
    final List<Long> markers = new ArrayList<>();
    for (final TimeSeriesSealedStore.BlockEntry block : store.snapshotBlockDirectory(Long.MIN_VALUE, Long.MAX_VALUE).blocks())
      markers.add(block.downsampledGranularityMs);
    return markers;
  }

  /** The magic of the record of every block, in directory order, read from the file. */
  private static List<Integer> magics(final TimeSeriesSealedStore store) throws IOException {
    final List<Integer> magics = new ArrayList<>();
    try (final RandomAccessFile file = new RandomAccessFile(STORE_PATH + TimeSeriesSealedStore.FILE_EXTENSION, "r")) {
      for (final TimeSeriesSealedStore.BlockEntry block : store.snapshotBlockDirectory(Long.MIN_VALUE, Long.MAX_VALUE).blocks()) {
        file.seek(block.blockStartOffset);
        magics.add(file.readInt());
      }
    }
    return magics;
  }

  private static List<Sample> readAll(final TimeSeriesSealedStore store) throws IOException {
    final List<Sample> rows = new ArrayList<>();
    for (final Object[] row : store.scanRange(Long.MIN_VALUE, Long.MAX_VALUE, null, null))
      rows.add(new Sample((long) row[0], (String) row[1], (double) row[2]));
    rows.sort(Comparator.comparingLong(Sample::ts).thenComparing(Sample::host).thenComparingDouble(Sample::v));
    return rows;
  }

  /** Writes {@code block} as one sealed block, with the statistics a compaction would declare. */
  private static void appendBlock(final TimeSeriesSealedStore store, final List<Sample> block) throws IOException {
    final int n = block.size();
    final long[] timestamps = new long[n];
    final String[] hosts = new String[n];
    final double[] values = new double[n];
    final Set<String> distinctHosts = new LinkedHashSet<>();
    long minTs = Long.MAX_VALUE;
    long maxTs = Long.MIN_VALUE;
    double min = Double.NaN;
    double max = Double.NaN;
    double sum = 0;
    for (int i = 0; i < n; i++) {
      final Sample sample = block.get(i);
      timestamps[i] = sample.ts();
      hosts[i] = sample.host();
      values[i] = sample.v();
      distinctHosts.add(sample.host());
      minTs = Math.min(minTs, sample.ts());
      maxTs = Math.max(maxTs, sample.ts());
      min = Double.isNaN(min) ? sample.v() : Math.min(min, sample.v());
      max = Double.isNaN(max) ? sample.v() : Math.max(max, sample.v());
      sum += sample.v();
    }
    store.appendBlock(n, minTs, maxTs, new byte[][] {
            DeltaOfDeltaCodec.encode(timestamps),
            DictionaryCodec.encode(hosts),
            GorillaXORCodec.encode(values) },
        new double[] { Double.NaN, Double.NaN, min }, new double[] { Double.NaN, Double.NaN, max },
        new double[] { Double.NaN, Double.NaN, sum }, new long[] { 0, 0, n },
        new String[][] { null, distinctHosts.toArray(new String[0]), null });
  }
}
