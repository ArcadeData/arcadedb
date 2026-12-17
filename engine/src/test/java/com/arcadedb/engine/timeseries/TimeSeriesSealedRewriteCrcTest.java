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

import com.arcadedb.TestHelper;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.engine.codec.DeltaOfDeltaCodec;
import com.arcadedb.engine.codec.DictionaryCodec;
import com.arcadedb.engine.codec.GorillaXORCodec;
import com.arcadedb.schema.Type;
import com.arcadedb.utility.FileUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.File;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A rewrite of the sealed file copies the blocks it keeps, and stamps a CRC it computes over the bytes it copied. A block
 * that was damaged on disk and is merely KEPT by the rewrite (retention, delete, the truncation of a crash recovery, compaction, the
 * blocks a downsampling pass does not fold) therefore stopped failing its CRC: the damage became undetectable by the one mechanism
 * that exists to detect it, and a flipped byte inside a payload that still decodes returned wrong values with no error at all.
 * <p>
 * Every rewrite that keeps a block checks its CRC first, from the bytes it has read for the copy (plus the metadata region, the only
 * extra read), and fails before anything is installed: the live file is untouched, no temp file is left, and the block keeps failing
 * its CRC.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class TimeSeriesSealedRewriteCrcTest {

  private static final String BASE_DIR   = "target/databases/TimeSeriesSealedRewriteCrcTest";
  private static final String STORE_PATH = BASE_DIR + "/store";

  private static final List<ColumnDefinition> COLUMNS = List.of(
      new ColumnDefinition("ts", Type.LONG, ColumnDefinition.ColumnRole.TIMESTAMP),
      new ColumnDefinition("host", Type.STRING, ColumnDefinition.ColumnRole.TAG),
      new ColumnDefinition("v", Type.DOUBLE, ColumnDefinition.ColumnRole.FIELD));

  /** Where the byte that makes the stored CRC stale is flipped. */
  enum Damage {
    /** inside the compressed bytes of the value column */
    PAYLOAD,
    /** in the metadata record in front of the columns: the identity of the block, which loads fine and is not covered by any column */
    METADATA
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

  // Regression: #13173
  /** Retention drops the first block and keeps the other two, the damaged one among them. */
  @ParameterizedTest
  @EnumSource(Damage.class)
  void retentionDoesNotRewriteAroundADamagedBlock(final Damage damage) throws Exception {
    writeThreeBlocksAndDamage(1, damage);
    final byte[] before = Files.readAllBytes(sealedFile().toPath());

    try (final TimeSeriesSealedStore store = new TimeSeriesSealedStore(STORE_PATH, COLUMNS)) {
      assertThatThrownBy(() -> store.truncateBefore(5_000L)).isInstanceOf(IOException.class).hasMessageContaining("CRC mismatch");

      assertNothingInstalled(store, before, 3);
    }
    assertTheDamagedBlockStillFails(3);
  }

  // Regression: #13173
  /** The same rewrite, with the damaged block the first one kept and the block dropped the last. */
  @ParameterizedTest
  @EnumSource(Damage.class)
  void aDeleteDoesNotRewriteAroundADamagedBlock(final Damage damage) throws Exception {
    writeThreeBlocksAndDamage(0, damage);
    final byte[] before = Files.readAllBytes(sealedFile().toPath());

    try (final TimeSeriesSealedStore store = new TimeSeriesSealedStore(STORE_PATH, COLUMNS)) {
      // the range covers the last block alone, which is dropped: the two before it are copied
      assertThatThrownBy(() -> store.deleteSamples(20_000L, 30_000L, null)).isInstanceOf(IOException.class)
          .hasMessageContaining("CRC mismatch");

      assertNothingInstalled(store, before, 3);
    }
    assertTheDamagedBlockStillFails(3);
  }

  // Regression: #13173
  /** The truncation that follows an interrupted compaction at the next open, and that rolls back a compaction that failed. */
  @ParameterizedTest
  @EnumSource(Damage.class)
  void truncationToABlockCountDoesNotRewriteAroundADamagedBlock(final Damage damage) throws Exception {
    writeThreeBlocksAndDamage(0, damage);
    final byte[] before = Files.readAllBytes(sealedFile().toPath());

    try (final TimeSeriesSealedStore store = new TimeSeriesSealedStore(STORE_PATH, COLUMNS)) {
      assertThatThrownBy(() -> store.truncateToBlockCount(2L)).isInstanceOf(IOException.class).hasMessageContaining("CRC mismatch");

      assertNothingInstalled(store, before, 3);
    }
    assertTheDamagedBlockStillFails(3);
  }

  // Regression: #13173
  /** Compaction copies every block of the store to a temp file before it appends the new ones. */
  @ParameterizedTest
  @EnumSource(Damage.class)
  void compactionDoesNotCopyADamagedBlock(final Damage damage) throws Exception {
    writeThreeBlocksAndDamage(2, damage);
    final byte[] before = Files.readAllBytes(sealedFile().toPath());

    try (final TimeSeriesSealedStore store = new TimeSeriesSealedStore(STORE_PATH, COLUMNS)) {
      assertThatThrownBy(() -> store.writeTempCompactionFile(new ArrayList<>(), new ArrayList<>(),
          new ArrayList<>(), new ArrayList<>())).isInstanceOf(IOException.class)
          .hasMessageContaining("CRC mismatch");
      // the shard removes the temp file of a failed compaction, as it does for every failure of the phases that write it
      store.deleteTempFileIfExists();

      assertNothingInstalled(store, before, 3);
    }
    assertTheDamagedBlockStillFails(3);
  }

  // Regression: #13173
  /**
   * A downsampling pass folds the blocks older than its cutoff and copies the others: the damaged block here is newer than the cutoff,
   * so the pass does not read it to fold it and used to copy it as it was.
   */
  @ParameterizedTest
  @EnumSource(Damage.class)
  void downsamplingDoesNotCopyADamagedBlockItKeeps(final Damage damage) throws Exception {
    try (final TimeSeriesSealedStore store = new TimeSeriesSealedStore(STORE_PATH, COLUMNS)) {
      // two samples of one hour bucket: this block is folded
      appendBlock(store, new long[] { 1_000L, 2_000L, 3_000L }, new double[] { 1, 2, 3 });
      // newer than the cutoff of the pass: kept
      appendBlock(store, new long[] { 3_600_000L * 5 + 1_000L, 3_600_000L * 5 + 2_000L }, new double[] { 4, 5 });
    }
    damage(1, damage);
    final byte[] before = Files.readAllBytes(sealedFile().toPath());

    try (final TimeSeriesSealedStore store = new TimeSeriesSealedStore(STORE_PATH, COLUMNS)) {
      assertThatThrownBy(() -> store.downsampleBlocks(3_600_000L * 2, 3_600_000L, 0L, 0, List.of(1), List.of(2)))
          .isInstanceOf(IOException.class).hasMessageContaining("CRC mismatch");

      assertThat(store.getDownsampleRewriteCount()).as("nothing was folded").isZero();
      assertNothingInstalled(store, before, 2);
    }
    assertTheDamagedBlockStillFails(2);
  }

  // Regression: #13173
  /**
   * What the check must not cost: a store with no damage is rewritten as before, by every one of those paths, and what it writes reads
   * back checked.
   */
  @Test
  void aStoreWithoutDamageIsRewrittenAsBefore() throws Exception {
    writeThreeBlocks();

    try (final TimeSeriesSealedStore store = new TimeSeriesSealedStore(STORE_PATH, COLUMNS)) {
      store.truncateBefore(5_000L);
      assertThat(store.getBlockCount()).isEqualTo(2);

      assertThat(store.deleteSamples(20_000L, 30_000L, null)).isEqualTo(3L);
      assertThat(store.getBlockCount()).isEqualTo(1);
    }

    try (final TimeSeriesSealedStore store = new TimeSeriesSealedStore(STORE_PATH, COLUMNS)) {
      // a reopened store has checked nothing yet: the rewrite below reads the block against its CRC
      store.commitTempCompactionFile(
          store.writeTempCompactionFile(new ArrayList<>(), new ArrayList<>(), new ArrayList<>(), new ArrayList<>()));
      assertThat(store.getBlockCount()).isEqualTo(1);
    }

    try (final TimeSeriesSealedStore store = new TimeSeriesSealedStore(STORE_PATH, COLUMNS)) {
      assertThat(store.scanRange(Long.MIN_VALUE, Long.MAX_VALUE, null, null)).hasSize(3);
    }
  }

  // ---- A block the open store already trusted when it was damaged ----

  /** Every rewrite that reads the second block of {@link #writeThreeBlocks()}, to copy it or to rebuild it from some of its rows. */
  enum Rewrite {
    TRUNCATION_TO_A_BLOCK_COUNT(store -> store.truncateToBlockCount(2L)),
    RETENTION(store -> store.truncateBefore(5_000L)),
    RETENTION_THAT_REBUILDS_THE_BLOCK(store -> store.truncateBefore(11_000L)),
    DELETE(store -> store.deleteSamples(20_000L, 30_000L, null)),
    DELETE_THAT_REBUILDS_THE_BLOCK(store -> store.deleteSamples(11_000L, 11_000L, null)),
    COMPACTION(store -> {
      try {
        store.writeTempCompactionFile(new ArrayList<>(), new ArrayList<>(), new ArrayList<>(), new ArrayList<>());
      } finally {
        // as the shard does for a compaction that failed
        store.deleteTempFileIfExists();
      }
    }),
    MERGE(store -> store.prepareMerge(100, 0L, 1)),
    DOWNSAMPLING(store -> store.downsampleBlocks(5_000L, 3_600_000L, 0L, 0, List.of(1), List.of(2)));

    private final StoreOperation operation;

    Rewrite(final StoreOperation operation) {
      this.operation = operation;
    }
  }

  private interface StoreOperation {
    void run(TimeSeriesSealedStore store) throws IOException;
  }

  // Regression: #13173
  /** A block the store wrote itself is marked as checked: the rewrite checks the bytes it reads all the same. */
  @ParameterizedTest
  @EnumSource(Rewrite.class)
  void aBlockThisStoreWroteIsCheckedAgainByARewrite(final Rewrite rewrite) throws Exception {
    try (final TimeSeriesSealedStore store = new TimeSeriesSealedStore(STORE_PATH, COLUMNS)) {
      appendThreeBlocks(store);
      store.flushHeader();

      assertTheRewriteRefusesTheBlockDamagedNow(store, rewrite, Damage.PAYLOAD);
    }
    assertTheDamagedBlockStillFails(3);
  }

  // Regression: #13173
  /** The same for a block that an earlier read checked and found whole. */
  @ParameterizedTest
  @EnumSource(Rewrite.class)
  void aBlockAnEarlierReadCheckedIsCheckedAgainByARewrite(final Rewrite rewrite) throws Exception {
    writeThreeBlocks();

    try (final TimeSeriesSealedStore store = new TimeSeriesSealedStore(STORE_PATH, COLUMNS)) {
      assertThat(store.scanRange(Long.MIN_VALUE, Long.MAX_VALUE, null, null)).hasSize(9);

      assertTheRewriteRefusesTheBlockDamagedNow(store, rewrite, Damage.METADATA);
    }
    assertTheDamagedBlockStillFails(3);
  }

  /** Damages the second block under the open store, without making it forget what it has checked, and runs the rewrite. */
  private void assertTheRewriteRefusesTheBlockDamagedNow(final TimeSeriesSealedStore store, final Rewrite rewrite,
      final Damage damage) throws IOException {
    flip(damageOffset(store, 1, damage));
    final byte[] before = Files.readAllBytes(sealedFile().toPath());

    assertThatThrownBy(() -> rewrite.operation.run(store)).isInstanceOf(IOException.class).hasMessageContaining("CRC mismatch");

    assertNothingInstalled(store, before, 3);
    assertThatThrownBy(() -> store.scanRange(Long.MIN_VALUE, Long.MAX_VALUE, null, null))
        .as("the store no longer trusts the block").hasStackTraceContaining("CRC mismatch");
  }

  // ---- The compaction of a shard ----

  @Nested
  class ShardCompaction extends TestHelper {

    @Override
    protected boolean isCheckingDatabaseIntegrity() {
      // the sealed file is damaged on purpose and put back at the end of the test, but the check also runs on a failed compaction
      return false;
    }

    /**
     * The whole compaction fails on the damaged block, and leaves nothing behind: no temp file, the sealed file as it was, the
     * crash-recovery flag cleared (the sealed store was never touched), and the samples still in the mutable bucket.
     */
    @Test
    void aCompactionThatMeetsADamagedBlockFailsAndLeavesTheShardAsItWas() throws Exception {
      final List<ColumnDefinition> columns = List.of(
          new ColumnDefinition("ts", Type.LONG, ColumnDefinition.ColumnRole.TIMESTAMP),
          new ColumnDefinition("sensor", Type.STRING, ColumnDefinition.ColumnRole.TAG),
          new ColumnDefinition("value", Type.DOUBLE, ColumnDefinition.ColumnRole.FIELD));

      database.begin();
      final TimeSeriesShard shard = new TimeSeriesShard((DatabaseInternal) database, "crc", 0, columns);
      shard.appendSamples(new long[] { 1000L, 2000L, 3000L }, new Object[] { "A", "B", "A" }, new Object[] { 10.0, 20.0, 30.0 });
      database.commit();
      shard.compact();
      assertThat(shard.getSealedStore().getBlockCount()).isEqualTo(1);

      database.begin();
      shard.appendSamples(new long[] { 4000L, 5000L }, new Object[] { "C", "D" }, new Object[] { 40.0, 50.0 });
      database.commit();

      final File sealed = new File(database.getDatabasePath() + "/crc_shard_0" + TimeSeriesSealedStore.FILE_EXTENSION);
      final File temp = new File(sealed.getPath() + ".tmp");
      final TimeSeriesSealedStore.BlockEntry entry = shard.getSealedStore().snapshotBlockDirectory(Long.MIN_VALUE, Long.MAX_VALUE)
          .blocks().get(0);
      final long damagedAt = entry.columnOffsets[entry.columnOffsets.length - 1] + 1;
      final byte[] before = Files.readAllBytes(sealed.toPath());

      // this process wrote the block and has it marked as checked: the compaction checks what it reads all the same
      flipByte(sealed, damagedAt);
      try {
        assertThatThrownBy(shard::compact).isInstanceOf(IOException.class).hasMessageContaining("CRC mismatch");

        assertThat(temp).doesNotExist();
        assertThat(shard.getSealedStore().getBlockCount()).isEqualTo(1);
        database.begin();
        try {
          assertThat(shard.getMutableBucket().isCompactionInProgress()).isFalse();
        } finally {
          database.rollback();
        }
      } finally {
        flipByte(sealed, damagedAt);
      }
      assertThat(Files.readAllBytes(sealed.toPath())).as("the sealed file as it was").isEqualTo(before);

      // with the damage repaired the compaction goes through, and nothing was lost meanwhile
      shard.compact();
      database.begin();
      try {
        assertThat(shard.scanRange(0L, Long.MAX_VALUE, null, null)).hasSize(5);
      } finally {
        database.rollback();
      }
      shard.close();
    }

    private void flipByte(final File file, final long offset) throws IOException {
      try (final RandomAccessFile raf = new RandomAccessFile(file, "rw")) {
        raf.seek(offset);
        final int original = raf.read();
        raf.seek(offset);
        raf.write(original ^ 0xFF);
      }
    }
  }

  // ---- Helpers ----

  /** The live file is the one that was there, and no rewrite left a temp file of any kind next to it. */
  private void assertNothingInstalled(final TimeSeriesSealedStore store, final byte[] before, final int blocks) throws IOException {
    assertThat(Files.readAllBytes(sealedFile().toPath())).as("the live file").isEqualTo(before);
    assertThat(store.getBlockCount()).as("the directory").isEqualTo(blocks);
    for (final String suffix : new String[] { ".tmp", ".merge.tmp", ".downsample.tmp" })
      assertThat(new File(sealedFile().getPath() + suffix)).as("temp file " + suffix).doesNotExist();
  }

  /** After the failed rewrite and a reopen, the block that was damaged still fails its CRC, wherever it is read. */
  private void assertTheDamagedBlockStillFails(final int blocks) throws IOException {
    try (final TimeSeriesSealedStore store = new TimeSeriesSealedStore(STORE_PATH, COLUMNS)) {
      assertThat(store.getBlockCount()).isEqualTo(blocks);
      assertThatThrownBy(() -> store.scanRange(Long.MIN_VALUE, Long.MAX_VALUE, null, null)).hasStackTraceContaining("CRC mismatch");
    }
  }

  private static File sealedFile() {
    return new File(STORE_PATH + TimeSeriesSealedStore.FILE_EXTENSION);
  }

  /** Three blocks of three samples each, at 1 s, 10 s and 20 s. */
  private void writeThreeBlocks() throws IOException {
    try (final TimeSeriesSealedStore store = new TimeSeriesSealedStore(STORE_PATH, COLUMNS)) {
      appendThreeBlocks(store);
    }
  }

  private static void appendThreeBlocks(final TimeSeriesSealedStore store) throws IOException {
    appendBlock(store, new long[] { 1_000L, 2_000L, 3_000L }, new double[] { 1, 2, 3 });
    appendBlock(store, new long[] { 10_000L, 11_000L, 12_000L }, new double[] { 4, 5, 6 });
    appendBlock(store, new long[] { 20_000L, 21_000L, 22_000L }, new double[] { 7, 8, 9 });
  }

  private void writeThreeBlocksAndDamage(final int block, final Damage damage) throws IOException {
    writeThreeBlocks();
    damage(block, damage);
  }

  /** Flips one byte of block number {@code block}, in the closed file, so the store that opens it next has checked nothing. */
  private void damage(final int block, final Damage damage) throws IOException {
    final long offset;
    try (final TimeSeriesSealedStore store = new TimeSeriesSealedStore(STORE_PATH, COLUMNS)) {
      offset = damageOffset(store, block, damage);
    }
    flip(offset);
  }

  private static long damageOffset(final TimeSeriesSealedStore store, final int block, final Damage damage) {
    final TimeSeriesSealedStore.BlockEntry entry = store.snapshotBlockDirectory(Long.MIN_VALUE, Long.MAX_VALUE).blocks().get(block);
    final int last = entry.columnOffsets.length - 1;
    return switch (damage) {
      case PAYLOAD -> entry.columnOffsets[last] + entry.columnSizes[last] / 2;
      // magic (4) + min timestamp (8) + max timestamp (8) + sample count (4) + the block id (8): its last byte
      case METADATA -> entry.blockStartOffset + 4 + 8 + 8 + 4 + 7;
    };
  }

  private static void flip(final long offset) throws IOException {
    try (final RandomAccessFile file = new RandomAccessFile(sealedFile(), "rw")) {
      file.seek(offset);
      final int original = file.read();
      file.seek(offset);
      file.write(original ^ 0xFF);
    }
  }

  private static void appendBlock(final TimeSeriesSealedStore store, final long[] timestamps, final double[] values) throws IOException {
    final int n = timestamps.length;
    final String[] hosts = new String[n];
    double min = Double.NaN;
    double max = Double.NaN;
    double sum = 0;
    for (int i = 0; i < n; i++) {
      hosts[i] = "a";
      min = Double.isNaN(min) ? values[i] : Math.min(min, values[i]);
      max = Double.isNaN(max) ? values[i] : Math.max(max, values[i]);
      sum += values[i];
    }
    store.appendBlock(n, timestamps[0], timestamps[n - 1],
        new byte[][] { DeltaOfDeltaCodec.encode(timestamps), DictionaryCodec.encode(hosts), GorillaXORCodec.encode(values) },
        new double[] { Double.NaN, Double.NaN, min }, new double[] { Double.NaN, Double.NaN, max },
        new double[] { Double.NaN, Double.NaN, sum }, new long[] { 0, 0, n }, new String[][] { null, new String[] { "a" }, null });
  }
}
