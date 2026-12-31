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

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.engine.ChannelReopenLog;
import com.arcadedb.engine.FileManager;
import com.arcadedb.engine.PaginatedComponentFile;
import com.arcadedb.engine.codec.DeltaOfDeltaCodec;
import com.arcadedb.engine.codec.DictionaryCodec;
import com.arcadedb.engine.codec.GorillaXORCodec;
import com.arcadedb.engine.codec.Simple8bCodec;
import com.arcadedb.engine.timeseries.codec.TimeSeriesCodec;
import com.arcadedb.engine.timeseries.simd.TimeSeriesVectorOps;
import com.arcadedb.engine.timeseries.simd.TimeSeriesVectorOpsProvider;
import com.arcadedb.exception.DatabaseOperationException;
import com.arcadedb.log.LogManager;
import com.arcadedb.schema.LocalTimeSeriesType;
import com.arcadedb.schema.Type;
import com.arcadedb.utility.FileUtils;

import java.io.EOFException;
import java.io.File;
import java.io.FileNotFoundException;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.ByteBuffer;
import java.nio.channels.ClosedChannelException;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.UnaryOperator;
import java.util.logging.Level;
import java.util.zip.CRC32;

/**
 * Immutable columnar storage for compacted TimeSeries data.
 * Uses FileChannel positioned reads for zero-overhead access.
 * <p>
 * Index file (.ts.sealed) layout — 35-byte header:
 * - [0..3]   magic "TSIX" (4 bytes)
 * - [4]      format version byte (for a file this build writes whole: {@value #CURRENT_VERSION} when it holds a "TSB5" block,
 *            {@value #OWNED_HEADER_VERSION} otherwise)
 * - [5..6]   column count (short)
 * - [7..10]  block count (int)
 * - [11..18] global min timestamp (long)
 * - [19..26] global max timestamp (long)
 * - [27..34] owner (long): the shard of the type that wrote the file, {@link #NO_OWNER} when it was not told (version 4)
 * - [35..]   block entries (inline metadata + compressed column data)
 * <p>
 * A file of version 3 or older has the first 27 bytes only, and its blocks start at offset 27.
 * <p>
 * Block entry layout:
 * - magic "TSB4" or "TSB5" (4), minTs (8), maxTs (8), sampleCount (4), blockId (8),
 *   downsampledGranularityMs (8, "TSB5" only), colSizes (4*colCount)
 * - numericColCount (4), per numeric column in schema order (no colIdx):
 *   GORILLA_XOR: min (8) + max (8) + sum (8) as doubles + count (8)
 *   SIMPLE8B:    min (8) + max (8) + sumLo (8) + sumHi (8) + count (8), all longs (TSB4)
 * - tag metadata: tagColCount (2), per TAG column: distinctCount (2), per value: len (2) + UTF-8 bytes
 * - compressed column data bytes
 * - blockCRC32 (4) — CRC32 of everything from blockMagic to end of compressed data
 * <p>
 * Each block declares its own layout through its magic, so one file may hold both generations. A block written
 * before issue #7089 carries the magic "TSBL" and a statistics TRIPLET, {@code [min, max, sum]}, whose sum was
 * accumulated by a plain {@code +=} - so it is NaN whenever ANY sample was NaN, and exact otherwise. The reader
 * derives the missing count from that: a finite sum proves the column held no NaN, so its count is the block's
 * sample count; a NaN sum leaves the count {@link BlockEntry#COUNT_UNKNOWN}, which routes every request but COUNT
 * over that block through decompression instead of the header. Every path that WRITES a block emits the current layout, so a
 * legacy block is upgraded by whichever rewrite touches it next (compaction, downsampling, truncation).
 * <p>
 * "TSB3" (issue #8043) is "TSB2" plus the block's own {@link BlockEntry#blockId}, written between the sample count
 * and the column sizes. It is the identity a walk that released the directory lock finds its block again by, and
 * the reason it is on DISK rather than in a counter is that the directory is rebuilt wholesale by a reload - an HA
 * follower installing the leader's sealed file - and an identity a reload invents is no identity at all.
 * <p>
 * "TSB4" (issues #9720, #9721) is "TSB3" whose statistics of a {@code SIMPLE8B} column - the integral, boolean and datetime
 * types - are EXACT: the extremes as longs, the total as a 128-bit integer ({@link ExactLongSum}) and the count of the samples
 * that carry a value. A double holds every integer only up to 2^53, so the TSB3 statistics of a column of epoch nanoseconds or
 * 64-bit ids were rounded, and the aggregation push-down answered from them, or had to decode every block to be exact. A
 * {@code GORILLA_XOR} column keeps the double quadruple. A {@code SIMPLE8B} column of a TSB4 block may also carry a null
 * bitmap (see {@link Simple8bCodec}), for the samples a client wrote with no value. The statistics of an older block's integral
 * column are exact whenever its doubles prove it (see {@link #exactFromDoubles}); the others take the decompressing path until
 * the next rewrite of the block, which writes TSB4.
 * <p>
 * "TSB5" (issue #12669) is "TSB4" plus the granularity the block was downsampled to ({@link BlockEntry#downsampledGranularityMs}),
 * written between the block id and the column sizes. It is written for a downsampled block only: a raw block, whose marker is 0,
 * keeps the TSB4 record, so an append to a file of an older layout never puts a TSB5 block into it. The marker used to live in
 * memory only, and a restart, an install of the file or a follower taking over as leader read every downsampled block as raw:
 * the merge of small blocks then put downsampled blocks together with each other and with raw ones, and a finer tier on a grid
 * not nested in the coarse one folded the merged block and moved its rows into the previous coarse bucket for good. A block of an
 * older record reads as never downsampled, as it did before, and carries the marker from its next rewrite on.
 * <p>
 * The file header's version byte is what refuses a file to a build that predates a layout: version 1 (issue #7089)
 * says "blocks are self-describing, TSBL or TSB2", and a version-0 file, which can only hold TSBL blocks, is read
 * as it stands and stamped 1 the next time its header is rewritten. Version 2 (issue #8043) says a block may also
 * be TSB3, and IS a refusal rather than a courtesy: a build that does not know the magic stops its directory scan
 * at the first such block, which is indistinguishable from an empty store - so a file this build writes must be
 * refused by an older one loudly, at the header, instead of read as holding nothing. Version 3 (issues #9720, #9721) says a
 * block may be TSB4, for the same reason.
 * <p>
 * Version 4 (issue #11274) adds the owner to the header. Nothing else identified the type a file was written for, so whatever sat at
 * the path a type opens (a file restored by hand, copied in from another database, left there by another type) was adopted as its
 * samples by every route that reached the engine without the creation statement's check, the schema load above all. A store told its
 * owner ({@code LocalTimeSeriesType}'s id, plus the shard index) refuses at open a file written for another one, and a file older than
 * owners, which a type created with one never wrote. The refusal is the {@link IOException} a sealed file that cannot be read already
 * raises: the type stays registered with its engine unavailable and says why, nothing is adopted and nothing is overwritten. A store
 * told no owner (a type of a database written before version 4, a direct test of this class) reads any file as before. The header of
 * an older file is rewritten in place in its own 27-byte layout, stamped 3, and a rewrite of the whole file writes the header with the owner.
 * <p>
 * Version 5 (issue #12669) says a block may be TSB5, for the same reason as versions 2 and 3. Its header is the one of version 4.
 * Only a rewrite of the whole file writes a TSB5 block (a downsampling, a merge, a compaction or a truncation that copies one), and
 * that rewrite stamps the file 5 when it wrote one and 4 when it did not, so every file a build of version 4 can read says so.
 * On a replicated database a TSB5 block is written only once every peer reads it ({@link #setDownsampledGranularityWritable}): the
 * file is shipped to the followers as it is, and one of an older build could not open it. Until then a downsampled block is written
 * TSB4, its marker lives in memory as it did before, and the next rewrite of the block after the upgrade records it.
 * <p>
 * <b>High-Availability / Replication note:</b>
 * Sealed store files ({@code .ts.sealed}) are written via {@link RandomAccessFile} and
 * {@link FileChannel} directly to the local filesystem, <em>bypassing</em> ArcadeDB's
 * page-level replication infrastructure. In-flight mutable data (the {@code .tstb} bucket files) is
 * fully replicated through the normal {@link com.arcadedb.engine.PaginatedComponent} path; the sealed
 * store is replicated OUT OF BAND instead, as whole-file blobs (issue #4382) or, when one does not fit a
 * single Raft entry, as an ordered sequence of slices (issue #4416), both installed by
 * {@code ArcadeStateMachine.applySealedBlobs} through {@link #installSealedFileBytes(byte[])}.
 * <p>
 * A follower does NOT compact for itself. {@code TimeSeriesMaintenanceScheduler.runMaintenance} returns
 * immediately on a replicated database that is not the leader, and the individual engine operations self-gate
 * again through {@code runWithCompactionReplication}, because compaction mutates the replicated mutable bucket
 * as well as the sealed store and two nodes doing it independently would diverge. So a follower's
 * {@code .ts.sealed} is byte-for-byte the leader's, which is what makes {@link BlockEntry#blockId} the same
 * identity on every node holding a copy of the shard.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public class TimeSeriesSealedStore implements AutoCloseable {

  public static final  int CURRENT_VERSION  = 5;
  // The first version whose header carries the owner (issue #11274); an older file is rewritten in place stamped the one before it
  static final         int OWNED_HEADER_VERSION   = 4;
  static final         int LAST_UNOWNED_VERSION   = OWNED_HEADER_VERSION - 1;
  private static final BooleanSupplier ALWAYS     = () -> true;
  /** The owner of a file, or of a store, that was not told one: a store told none reads any file, as before issue #11274. */
  public static final  long NO_OWNER               = 0L;
  private static final int MAGIC_VALUE       = 0x54534958; // "TSIX"
  // "TSBL": the layout every block had before issue #7089, whose statistics section is a [min, max, sum] triplet.
  private static final int BLOCK_MAGIC_VALUE    = 0x5453424C;
  // "TSB2": the layout of issue #7089, whose statistics section is a [min, max, sum, count] quadruple.
  private static final int BLOCK_MAGIC_VALUE_V2 = 0x54534232;
  // "TSB3": TSB2 plus the block's own identity (issue #8043). See BlockEntry.blockId.
  private static final int BLOCK_MAGIC_VALUE_V3 = 0x54534233;
  // "TSB4": TSB3 with exact statistics for a SIMPLE8B column (issues #9720, #9721). The layout of a block never downsampled.
  private static final int BLOCK_MAGIC_VALUE_V4 = 0x54534234;
  // "TSB5": TSB4 plus the granularity the block was downsampled to (issue #12669). The layout of a downsampled block.
  private static final int BLOCK_MAGIC_VALUE_V5 = 0x54534235;
  // Bytes the identity takes in a TSB3 block record, between the sample count and the column sizes.
  private static final int BLOCK_ID_BYTES       = 8;
  // Bytes the downsampling granularity takes in a TSB5 block record, between the identity and the column sizes.
  private static final int GRANULARITY_BYTES    = 8;
  // Bytes one column's statistics take in each layout.
  private static final int LEGACY_STATS_BYTES   = 8 + 8 + 8;
  private static final int STATS_BYTES          = 8 + 8 + 8 + 8;
  // Bytes a SIMPLE8B column's exact statistics take in a TSB4 block: min, max, the two words of the sum, count.
  private static final int INTEGRAL_STATS_BYTES = 8 + 8 + 8 + 8 + 8;
  // The largest magnitude up to which a double holds every integer.
  private static final double EXACT_INTEGRAL_DOUBLE = 0x1p53;
  // The header of a file of version 3 or older, and the bytes of it every version shares
  private static final int LEGACY_HEADER_SIZE = 27;
  private static final int OWNER_BYTES        = 8;
  private static final int HEADER_SIZE        = LEGACY_HEADER_SIZE + OWNER_BYTES;
  // Shared with DeltaOfDeltaCodec and GorillaXORCodec: all three validate/use the same limit
  private static final int MAX_BLOCK_SIZE    = DeltaOfDeltaCodec.MAX_BLOCK_SIZE;
  /**
   * How far a recomputed column sum may sit from the one a block declares before the DEEP check calls it a
   * disagreement (issue #6360). Relative rather than absolute: adding the same doubles back in the same order is
   * reproducible, but nothing in the format promises the order, so this absorbs the rounding of the accumulation
   * and nothing larger.
   */
  private static final double SUM_RELATIVE_TOLERANCE = 1e-9;

  /**
   * The filename suffix of a sealed store, as built by {@link #sealedFileNameFor(String, int)}. Public because
   * every layer that copies a database whole - backup, HA snapshot ship - has to be able to recognise a file the
   * paginated layer knows nothing about.
   */
  public static final String FILE_EXTENSION = ".ts.sealed";

  /**
   * The temp file a merge of small blocks writes (issue #8794). Not the compaction's {@code .ts.sealed.tmp}: retention
   * and downsampling write that one under the compaction write lock and not under the shard's compaction mutex, so a
   * merge sharing it could have its half-written file moved into place by one of them. Like it, excluded from
   * {@link #listSealedFiles} by the exact suffix match.
   */
  static final String MERGE_TEMP_SUFFIX = ".ts.sealed.merge.tmp";
  /**
   * The temp file of a downsampling pass (issue #12610). Its own, like a merge's: the pass writes it without the directory lock, so it
   * must not be a file a retention or a compaction of the same store could open, truncate or install meanwhile.
   */
  static final String DOWNSAMPLE_TEMP_SUFFIX = ".ts.sealed.downsample.tmp";

  private static final File[] EMPTY_FILES = new File[0];

  // Changed only by rename() (issue #10749), under the directory WRITE lock: every reader of the path holds the READ lock or is a
  // rewrite, which the shard keeps off a rename with its compaction mutex
  private volatile String            basePath;
  private final List<ColumnDefinition> columns;
  // The shard this store belongs to (issue #11274): written into the header of every file it writes whole, checked against the header
  // of every file it opens or installs. NO_OWNER for a store that was not told one
  private final long                 owner;
  /**
   * The file and its channel, held for the life of the store and replaced only by the file-swap paths (under the
   * directory WRITE lock) and by {@link #reopenChannel()}. An interrupt landing on ANY thread blocked in an I/O on the
   * channel closes it for every thread ({@code ClosedByInterruptException}), so every operation on it recovers through
   * {@link #retryAfterReopen} instead of leaving the store unreadable until a swap happens to replace the file
   * (issue #9621). Volatile because a reopen runs under the directory READ lock, which orders nothing between two
   * readers.
   * <p>
   * The channel is made non-interruptible where the JVM allows it (issue #10372), exactly as every page file is, so on a
   * server started with {@code --add-opens java.base/java.nio.channels.spi} an interrupt no longer closes it at all and
   * the recovery below is never entered. Without that option the recovery is split by lock: the operations holding the
   * directory WRITE lock retry on the shared channel ({@link #retryAfterReopen}, which refuses any other caller), and
   * the ones holding only the READ lock never depend on it to recover - a block read goes through a handle of its own
   * ({@link #readAfterChannelClosed}) and the file length is read off the path ({@link #fileLength()}).
   */
  private volatile RandomAccessFile  indexFile;
  private volatile FileChannel       indexChannel;
  /** Set by {@link #close()} under {@link #channelReopenLock}: a store closed on purpose is never reopened. */
  private volatile boolean           closed;
  /** Serializes {@link #reopenChannel()} with itself and with {@link #close()}. */
  private final    Object            channelReopenLock = new Object();
  private final    ChannelReopenLog  reopenLog         = new ChannelReopenLog();
  /** Same bound as {@code PaginatedComponentFile}: enough for an interrupt landing again during the retry itself. */
  private static final int           REOPEN_ATTEMPTS   = 5;

  /** An operation on the channel that is repeated from its start after a reopen. */
  @FunctionalInterface
  private interface ChannelOperation {
    void run() throws IOException;
  }

  /**
   * Test seam (issue #9640): when set, wraps every {@link FileChannel} this store opens on its sealed file and on its
   * temp files. A local-disk channel essentially never transfers fewer bytes than asked for, so the short reads and
   * writes the {@link FileChannel} contract allows can only be exercised through a channel that does. Read once per
   * channel open, never on the read path.
   */
  static volatile UnaryOperator<FileChannel> TEST_CHANNEL_DECORATOR = null;

  /**
   * Test seam (issue #10372): when set, the channels this store opens are left interruptible, as they are on a JVM started
   * without {@code --add-opens java.base/java.nio.channels.spi}, so the tests of the recovery from a channel an interrupt
   * closed can still drive it with real interrupts. Read once per channel open.
   */
  static volatile boolean TEST_INTERRUPTIBLE_CHANNEL = false;

  /**
   * Test seam (issue #12610): when set, run by {@link #prepareDownsample} after each block it folds, holding no lock of the store, so
   * a test can hold a downsampling pass in the middle of its sweep and see what the readers and the writers of the shard do meanwhile.
   */
  static volatile Runnable TEST_DOWNSAMPLE_SWEEP_HOOK = null;

  /**
   * Test seam (issue #12887): when set, run by {@link #truncateBefore(long, long)} between the plan it made under the directory read
   * lock and the write lock it takes to apply it, holding no lock of the store, so a test can move the directory in between.
   */
  static volatile Runnable TEST_RETENTION_PLANNED_HOOK = null;

  enum BlockMatchResult { SKIP, FAST_PATH, SLOW_PATH }

  // In-memory block directory (loaded at open) — protected by directoryLock
  private final List<BlockEntry>       blockDirectory = new ArrayList<>();
  private final ReentrantReadWriteLock directoryLock  = new ReentrantReadWriteLock();
  // Held from the prepare to the commit of a downsampling pass (issue #12610): two passes prepared against one directory version
  // would write the same temp file, and the first commit would install the bytes of the other with its own directory. Taken
  // before the shard's compaction lock and before directoryLock, never while holding either
  private final ReentrantLock          downsampleLock = new ReentrantLock();
  // Bumped, under the directory write lock, by every change to blockDirectory: what tells a cached view derived from it
  // (see maxTimestampPrefix) that it is stale
  private          int              directoryVersion;
  private volatile MaxTimestampPrefix maxTimestampPrefix;
  private volatile long             globalMinTs    = Long.MAX_VALUE;  // volatile: read without write lock
  private volatile long             globalMaxTs    = Long.MIN_VALUE;  // volatile: read without write lock
  // Set for a database open READ_ONLY: nothing of this store is written to disk
  private final    boolean          readOnly;
  private          boolean          headerDirty;
  /**
   * Counts how many times {@link #downsampleBlocks} actually rewrote the sealed file - i.e. selected at least one
   * block to coarsen. Written under the directory WRITE lock, by {@link #commitDownsample} in the same window that swaps the
   * directory (issue #12610), and read under the read lock, so a walk that is between two blocks cannot see a torn value.
   * <p>
   * It answers two questions. Tests read it through {@link #getDownsampleRewriteCount()} to assert idempotency:
   * a steady-state maintenance cycle, with nothing new old enough to reduce, must not rewrite (issue #4599). And
   * {@link BlockDirectorySnapshot} stamps it, so {@link #walkBlocks} can tell a block a retention truncate DROPPED
   * from one a downsample REPLACED with coarser rows - the first leaves the walk correctly short, the second
   * leaves it unable to produce a consistent answer at all (issue #8166).
   */
  private          long             downsampleEpoch;
  /**
   * The most (tag set, bucket) accumulators the latest {@link #downsampleBlocks} pass that selected a block held at once (issue
   * #12586). It is what the heap of a pass is proportional to, and the tests read it through
   * {@link #getDownsamplePeakAccumulators()} to assert that the pass holds a block's worth of buckets and not the history's. Written
   * under the directory WRITE lock when the pass is installed ({@link #commitDownsample}) and read under the read lock.
   */
  private          long             downsamplePeakAccumulators;
  /**
   * Counts the merges of small blocks that landed ({@link #commitMerge}, issue #8794), and the retention passes that rebuilt a block
   * straddling their cutoff ({@link #truncateBefore}, issue #12887). Same role as
   * {@link #downsampleEpoch} for a walk in flight (kept apart from it because {@link #getDownsampleRewriteCount} counts
   * downsamples only, and the idempotency tests read that): a merge keeps every row but replaces the blocks they sat in, so a
   * walk that has read some of the old blocks and meets one that is gone cannot tell "retired" from "merged", and
   * answering short would be silent. The snapshot stamps the SUM of the two counters. Unlike a downsample, a merge can be
   * FOLLOWED: {@link #mergeLedger} records how each merged block was assembled, and {@link #resolveMergedAway} uses it to
   * continue the walk in the merged block with exactly the rows it has not handed over yet (issue #9488). A retention trim is
   * followed the same way: the rows it dropped are gone, and the ones it kept are in the rebuilt block.
   */
  private          long             mergeEpoch;
  /**
   * The newest node of the chain of merges that landed ({@link MergeLedger}, issue #9488). A walk keeps the node that
   * was the newest when it took its snapshot and follows {@link MergeLedger#next} from there, so the store itself
   * retains nothing about merges no walk in flight can still need. Replaced under the directory WRITE lock, read under
   * the read lock.
   */
  private          MergeLedger      mergeLedger    = new MergeLedger();
  /**
   * The cutoff RETENTION has provably swept past, so a vanished block can be attributed to the pass that actually
   * removed it rather than to whichever maintenance pass happened to run (issue #8166, review of PR #8197).
   * <p>
   * {@link #downsampleEpoch} alone answers "did ANY downsample run since the snapshot", not "was THIS block
   * coarsened". A long walk - an {@code EXPORT DATABASE} over a large series - can span both a retention pass
   * that legitimately drops one of its blocks AND an unrelated downsample cycle elsewhere in the store, and
   * would then refuse an answer it could have given honestly. This closes it: {@link #truncateBefore} drops every
   * block OLDER than its cutoff, so a block with {@code maxTimestamp < retentionRemovedBelowTs} is gone because
   * of retention, whatever else ran. A block that straddles the cutoff is rebuilt, or left for a later pass, rather than dropped
   * (issue #12887): it is not below the boundary, and a walk follows a rebuilt one through {@link #mergeLedger} instead.
   * <p>
   * <b>It is monotonic, and only a LOWER boundary can be.</b> A retention cutoff is permanent and forward-only,
   * and time moves forward, so no legitimate later write lands below one already swept and the claim cannot
   * become false. The mirror boundary - for a truncate that drops the NEWEST blocks - cannot have that property,
   * and was removed after the review of PR #8197: the store goes on compacting blocks past any such line by
   * design, so it would pin itself near "now" and excuse every later block as retired. Its only producer made
   * that certain, because {@code truncateToBlockCount} is not a retention decision at all - both its callers are
   * ROLLBACK paths in {@code TimeSeriesShard} (crash recovery of an interrupted compaction, and a failed
   * {@code compact()}), undoing the store's own speculative state rather than retiring a time range, after which
   * the shard resumes compacting above the line just drawn. A walk crossing one now takes the ordinary route:
   * refused if a downsample also ran, counted if not.
   * <p>
   * Written under the directory WRITE lock, and only AFTER the rewrite that moves it has actually landed - see
   * {@link #truncateBefore}. Recording it first left the store permanently believing a range had been retired
   * when a failed atomic move had dropped nothing, which is the same silently-short answer in a new disguise.
   */
  private          long             retentionRemovedBelowTs = Long.MIN_VALUE;

  /**
   * A fresh {@link BlockEntry#blockId} (issue #8043).
   * <p>
   * DRAWN AT RANDOM rather than counted, and that is the whole difference between an identity and the sequence
   * it replaced. The id is now written to the file, so it outlives the process that minted it and travels with the
   * block to every node that holds a copy of the shard - and two stores that never met must not be able to mint
   * the same one. A counter guarantees they do: every store starts at zero, so a node that compacted locally
   * before it became a follower holds blocks numbered exactly like the ones in the file the leader then ships it,
   * and a walk crossing that install would resolve its snapshot entry to a DIFFERENT block and read the wrong
   * rows. That is strictly worse than the skip issue #8043 is about: a short answer is at least missing, not
   * wrong. Sixty-four random bits make the collision negligible without any coordination at all.
   * <p>
   * Zero is never minted, so it stays available as "no identity" for a block read from a pre-#8043 file.
   */
  private static long newBlockId() {
    long id;
    do {
      id = ThreadLocalRandom.current().nextLong();
    } while (id == BlockEntry.NO_BLOCK_ID);
    return id;
  }

  /**
   * The {@link BlockEntry#blockId} of a block read from a file written before issue #8043, DERIVED from what that
   * file records rather than invented (review of PR #8095).
   * <p>
   * A legacy block carries no id, and minting a random one for it would be the very defect #8043 fixes, narrowed
   * to the blocks that predate the fix: {@link #loadDirectory} would hand the same block a different id on every
   * load, so a walk crossing an HA install of a file that still holds un-rewritten legacy blocks would resolve
   * none of them and drop its tail silently - exactly the window a rolling upgrade opens, before the leader's
   * maintenance has rewritten those blocks even once.
   * <p>
   * Derived, it closes that window with no migration and no rewrite. The inputs are the block's own record -
   * where it starts, and what its header declares - so the id is the same on every load of the same file, and,
   * because a follower's sealed file is byte-for-byte the leader's, the same on every node holding a copy. It is
   * unique within a file because no two blocks start at the same offset. And it survives the leader's next
   * compaction the way any other id does: {@link #writeRetainedBlock} carries it into the "TSB3" record it
   * writes, so the derived value is what gets persisted and the block never goes back to being derived.
   * <p>
   * It is deliberately NOT derived for a block that already carries one. An id in the file is the block's
   * identity even when a rewrite moves it, and re-deriving would throw that away at the first change of offset.
   */
  private static long legacyBlockId(final long blockStartOffset, final long minTs, final long maxTs,
      final int sampleCount, final int[] colSizes) {
    long id = mix64(blockStartOffset);
    id = mix64(id ^ minTs);
    id = mix64(id ^ maxTs);
    id = mix64(id ^ sampleCount);
    for (final int size : colSizes)
      id = mix64(id ^ size);
    // Zero is the "no identity" marker, so the one input that would produce it is nudged rather than returned.
    return id == BlockEntry.NO_BLOCK_ID ? 0x9E3779B97F4A7C15L : id;
  }

  /** The SplitMix64 finalizer: avalanche over 64 bits, a handful of instructions, no state. */
  private static long mix64(final long value) {
    long z = value + 0x9E3779B97F4A7C15L;
    z = (z ^ (z >>> 30)) * 0xBF58476D1CE4E5B9L;
    z = (z ^ (z >>> 27)) * 0x94D049BB133111EBL;
    return z ^ (z >>> 31);
  }

  /**
   * The bucket grid a downsampling tier cuts the time axis on: the bucket width and the offset of its first bucket from the epoch,
   * as {@link TimeBucketGrid#normalizeOffset} returns it.
   */
  record DownsampleGrid(long granularityMs, long offsetMs) {
  }

  /** The most grids a block remembers to be irreducible on: more than the tiers of any type that is not being rewritten all day. */
  static final         int              MAX_VERIFIED_GRIDS = 8;
  private static final DownsampleGrid[] NO_GRIDS           = new DownsampleGrid[0];

  static final class BlockEntry {
    final long     minTimestamp;
    final long     maxTimestamp;
    final int      sampleCount;
    final long[]   columnOffsets;
    final int[]    columnSizes;
    final double[] columnMins;   // per-column min (NaN for non-numeric)
    final double[] columnMaxs;   // per-column max
    final double[] columnSums;   // per-column sum of the REAL (non-NaN) samples, NaN when there is none
    final long[]   columnCounts; // per-column count of the REAL (non-NaN) samples, or COUNT_UNKNOWN (see below)
    // Per SIMPLE8B column, the EXACT statistics of the samples that carry a value (issue #9720): the extremes, and the 128-bit
    // total as its low and high word. Meaningful where exactStats says so; columnMins/Maxs/Sums are their nearest doubles.
    final long[]    exactMins;
    final long[]    exactMaxs;
    final long[]    exactSumsLo;
    final long[]    exactSumsHi;
    final boolean[] exactStats;
    // indexed by schema column index, null for non-TAG columns. IMMUTABLE: loadDirectory shares one array between every
    // block that declares the same values (issue #8793), so nothing may write into it
    String[][]     tagDistinctValues;

    /**
     * The count a legacy ("TSBL") block declares for a column whose sum it accumulated over a NaN sample (issue
     * #7089): the block predates the count, and its sum is the NaN the old {@code +=} produced rather than the sum
     * of the real samples, so neither statistic can answer a SUM or an AVG - and the count recorded next to a MIN
     * or a MAX, which the result contract says is of the samples that contributed, is unknown as well. The
     * aggregation push-down decompresses such a block for every request but COUNT, so this marker never reaches an
     * accumulator; the next rewrite of the block (compaction, downsampling, truncation) recomputes both statistics
     * from the values and writes the current layout, which never carries the marker.
     */
    static final long COUNT_UNKNOWN = -1;
    // Where this block begins in the file, and the CRC32 the writer stored immediately after its data. Both are
    // set by EVERY path that produces an entry - appendBlock, writeNewBlockToFile and loadDirectory - so they
    // describe the block whether this process wrote it or found it on disk (issue #6360 item 3). They used to be
    // assigned by loadDirectory ALONE, which left every entry this process wrote holding zero in both, and the
    // only thing keeping that from being read was crcValidated short-circuiting the two readers below.
    final long     blockStartOffset; // file offset where the block's metadata begins
    /**
     * "This record carries no id", which is what a block written before issue #8043 looks like: {@link
     * #loadDirectory} sees it and derives one through {@link #legacyBlockId} instead. Never the id of a live
     * entry - neither {@link #newBlockId()} nor {@link #legacyBlockId} returns it.
     */
    static final long NO_BLOCK_ID = 0L;

    /**
     * What this block IS, as opposed to what it currently looks like (issue #7973, made durable by #8043).
     * <p>
     * {@link #resolveLiveBlock} has to find a snapshot entry again in a directory every rewrite replaces wholesale,
     * and it used to do that by the {@code (minTimestamp, maxTimestamp, sampleCount)} triple - which is the set of
     * properties a verbatim copy happens to preserve, not an identifier. Two blocks carrying all three values are
     * indistinguishable under that rule and the walk reads one of them twice; nothing in the tree writes such a
     * pair today, but that is a statement about the writers rather than an invariant this type enforces, and since
     * #7897 the resolution is load-bearing for correctness.
     * <p>
     * Assigned once from {@link #newBlockId()}, and PRESERVED - not reassigned - by every path that copies a
     * block verbatim, which is the single {@link #writeRetainedBlock}. It is a constructor parameter, and reaches
     * {@link #writeNewBlockToFile} as one too, for the reason {@code blockStartOffset} is (#6360 item 3): a field
     * a caller assigns afterwards is a field a caller can forget, and the compiler makes every site say whether it
     * is building a new block or copying one.
     * <p>
     * <b>It is written to the file</b> (the "TSB3" block magic), and that is issue #8043. It used to be a
     * process-local counter that {@link #loadDirectory} re-minted for every entry it read, which made it useless
     * on the one path that needs it most: an HA sealed-blob install ({@code installSealedFile}) clears the whole
     * directory and reloads it, so after an install no snapshot entry matched any live entry, every remaining
     * block of a walk in flight resolved to {@code null}, and {@code walkBlocks} skipped it as gone. It was not
     * gone - a follower's sealed file is byte-for-byte the leader's and the blob is shipped precisely because the
     * leader just compacted, so the leader's file normally holds the same blocks and more. An {@code EXPORT
     * DATABASE} or a PromQL range crossing that install therefore returned the blocks before it and silently
     * nothing after it. Recorded on disk, the id survives the reload, survives a restart, and is the same id on
     * every node holding a copy of the shard.
     * <p>
     * A block in a pre-#8043 record has none to read, and {@link #legacyBlockId} DERIVES one from what that
     * record does carry rather than inventing it, so the window between an upgrade and the first rewrite of those
     * blocks is closed too (review of PR #8095).
     */
    final long     blockId;
    int            storedCRC;        // CRC32 over metadata + compressed columns, as stored after the data
    volatile boolean crcValidated;   // true once the CRC has been checked (volatile: read without lock)
    // Coarsest granularity (ms) this block has already been downsampled to; 0 = raw / never downsampled. It makes downsampling
    // idempotent, and keeps the merge of small blocks from putting blocks of different granularities together. Persisted in the
    // "TSB5" record (issue #12669), so it survives a restart, an install of the file and a follower taking over as leader: before,
    // a reload read every downsampled block as raw, the merge put two of them that reached the same bucket together, and a finer
    // tier on a grid not nested in the coarse one folded the merged block and moved its rows a coarse bucket back for good. A
    // constructor parameter, like blockId and for the same reason: every site that builds an entry says what it is, and the
    // record written for the block is built from the same value. A block of an older record reads 0, and what keeps a pass from
    // rewriting it when it is already coarse is that a block is only rewritten when two of its samples share a
    // (tag values, bucket): see irreducibleOn and downsampleBlocks (issue #11984).
    final long     downsampledGranularityMs;
    // Whether the record of this block in the file is a "TSB5", carrying the marker above: what the version of the file says
    final boolean  granularityOnDisk;
    // The grids this block was read against and found IRREDUCIBLE on: no two of its samples share a (tag values, bucket)
    // there, so a downsampling pass on such a grid has nothing to fold in it and leaves it alone. Several, because every tier
    // of a type has a grid of its own and a single verdict would be overwritten by each in turn, which reads the block again
    // on every pass for all of them but one. In-memory only, unlike the marker above: a restart, or an install of the file,
    // loses them, and the next pass proves it again by reading the timestamps and tags of the block, which costs a read and
    // never a rewrite. Replaced as a whole, never changed in place. Written by proveBlocksIrreducible, under the directory READ
    // lock and before the rewrite window of the shard opens, and by the selection of prepareDownsample, under the READ lock too, and read
    // by whichever rewrite copies the block, hence volatile. Two proofs at once (nothing but the maintenance thread runs one) could
    // lose a verdict of each other, which costs the block one more read and nothing else.
    volatile DownsampleGrid[] irreducibleOn = NO_GRIDS;

    /**
     * {@code blockStartOffset} (and {@code downsampledGranularityMs}, issue #12669) is a CONSTRUCTOR PARAMETER and not a field a
     * caller may forget (#6360 item 3): every one of the three sites that builds an entry - {@code appendBlock},
     * {@code writeNewBlockToFile} and {@code loadDirectory} - knows the offset before it builds one, and the previous shape, where
     * only the last of them assigned it afterwards, is exactly how two of the three came to hold zero.
     * <p>
     * {@code crcValidated} starts FALSE for the same reason. A block this process wrote is byte-for-byte what it
     * computed the CRC over, so re-reading it buys nothing - but that shortcut is granted by
     * {@link #recordWrittenCRC(int)}, together with the CRC it is a shortcut for, so a write path that forgets to
     * record one cannot silently inherit the other.
     */
    BlockEntry(final long minTs, final long maxTs, final int sampleCount, final int columnCount, final BlockStats stats,
        final long blockStartOffset, final long blockId, final long downsampledGranularityMs, final boolean granularityOnDisk) {
      this.blockId = blockId;
      this.downsampledGranularityMs = downsampledGranularityMs;
      this.granularityOnDisk = granularityOnDisk;
      this.minTimestamp = minTs;
      this.maxTimestamp = maxTs;
      this.sampleCount = sampleCount;
      this.columnOffsets = new long[columnCount];
      this.columnSizes = new int[columnCount];
      this.columnMins = stats.mins();
      this.columnMaxs = stats.maxs();
      this.columnSums = stats.sums();
      this.columnCounts = stats.counts();
      this.exactMins = stats.exactMins() != null ? stats.exactMins() : new long[columnCount];
      this.exactMaxs = stats.exactMaxs() != null ? stats.exactMaxs() : new long[columnCount];
      this.exactSumsLo = stats.exactSumsLo() != null ? stats.exactSumsLo() : new long[columnCount];
      this.exactSumsHi = stats.exactSumsHi() != null ? stats.exactSumsHi() : new long[columnCount];
      this.exactStats = stats.exact() != null ? stats.exact() : new boolean[columnCount];
      this.blockStartOffset = blockStartOffset;
      this.crcValidated = false;
    }

    /**
     * Records the CRC32 this block was written with, and that it therefore needs no reading back to be trusted.
     * <p>
     * The two go together deliberately: setting the flag without the CRC is the #6360 defect (a reader that then
     * validates compares against zero), and setting the CRC without the flag only costs a redundant read. One call
     * does both, so there is no way to do half of it.
     */
    void recordWrittenCRC(final int crc) {
      this.storedCRC = crc;
      this.crcValidated = true;
    }

    /** Whether this block was read against {@code grid} and found to hold no two samples of one (tag values, bucket) there. */
    boolean isIrreducibleOn(final DownsampleGrid grid) {
      for (final DownsampleGrid known : irreducibleOn)
        if (known.equals(grid))
          return true;
      return false;
    }

    /**
     * Records that this block holds no two samples of one (tag values, bucket) on {@code grid}. Past
     * {@link #MAX_VERIFIED_GRIDS} the oldest verdict is forgotten, which only costs that grid a read: the tiers of a type
     * are few, and this bounds what a block carries when they are altered over and over.
     */
    void markIrreducibleOn(final DownsampleGrid grid) {
      final DownsampleGrid[] known = irreducibleOn;
      final int kept = Math.min(known.length, MAX_VERIFIED_GRIDS - 1);
      final DownsampleGrid[] grids = new DownsampleGrid[kept + 1];
      System.arraycopy(known, known.length - kept, grids, 0, kept);
      grids[kept] = grid;
      irreducibleOn = grids;
    }
  }

  /**
   * Decoded columns of the blocks this store has already read, so a repeated read decodes once (issue #8179).
   * Per store, hence per shard: see the configuration setting's own description for what that means for the
   * footprint of a whole type.
   */
  private final TimeSeriesDecodedColumnCache decodedColumnCache;

  // See setDownsampledGranularityWritable
  private volatile BooleanSupplier downsampledGranularityWritable = ALWAYS;

  /**
   * Opens a store whose decoded-column budget comes from the JVM-wide setting.
   * <p>
   * The database-aware overload is what production uses, because
   * {@link GlobalConfiguration#TIMESERIES_DECODED_BLOCK_CACHE_RAM} is {@code SCOPE.DATABASE} and a budget read off
   * the global would make a per-database override inert. This one exists for callers that have no database in hand,
   * which is every direct test of this class.
   */
  public TimeSeriesSealedStore(final String basePath, final List<ColumnDefinition> columns) throws IOException {
    this(basePath, columns, GlobalConfiguration.decodedBlockCacheBytes(null));
  }

  public TimeSeriesSealedStore(final String basePath, final List<ColumnDefinition> columns,
      final long decodedColumnCacheBytes) throws IOException {
    this(basePath, columns, decodedColumnCacheBytes, NO_OWNER);
  }

  /**
   * @param owner the shard of the type this store belongs to, written into every file it writes whole and checked against every file
   *              it opens (issue #11274), or {@link #NO_OWNER} for a store that reads any file
   */
  public TimeSeriesSealedStore(final String basePath, final List<ColumnDefinition> columns,
      final long decodedColumnCacheBytes, final long owner) throws IOException {
    this(basePath, columns, decodedColumnCacheBytes, owner, false);
  }

  /**
   * @param readOnly the database is open {@code READ_ONLY}: the sealed file is opened for reading only and nothing on disk is
   *                 created, deleted or written, so the store works on a filesystem that accepts no write (issue #15516)
   */
  public TimeSeriesSealedStore(final String basePath, final List<ColumnDefinition> columns,
      final long decodedColumnCacheBytes, final long owner, final boolean readOnly) throws IOException {
    this.readOnly = readOnly;
    this.decodedColumnCache = new TimeSeriesDecodedColumnCache(decodedColumnCacheBytes);
    this.basePath = basePath;
    this.columns = columns;
    this.owner = owner;

    if (!readOnly)
      deleteStaleTemporaryFiles();

    final File f = new File(basePath + ".ts.sealed");
    final boolean exists = f.exists();
    this.indexFile = openSealedFile(f);
    this.indexChannel = channelOf(indexFile);

    // Under the WRITE lock although nothing else can see the store yet: it is what lets the load and the first header
    // write recover a closed channel on the shared one (see retryAfterReopen)
    directoryLock.writeLock().lock();
    try {
      if (exists && fileLength() >= LEGACY_HEADER_SIZE)
        loadDirectory();
      else if (!readOnly)
        writeEmptyHeader();
    } catch (final IOException e) {
      // Close handles to avoid leaking them if initialization fails
      try { indexChannel.close(); } catch (final IOException ignored) {}
      try { indexFile.close(); } catch (final IOException ignored) {}
      throw e;
    } finally {
      directoryLock.writeLock().unlock();
    }
  }

  /** Removes what an interrupted shutdown, maintenance pass or HA install left behind. */
  private void deleteStaleTemporaryFiles() throws IOException {
    // Clean up stale .tmp files left by interrupted shutdown or maintenance
    final File tmpFile = new File(basePath + ".ts.sealed.tmp");
    if (tmpFile.exists() && !tmpFile.delete())
      throw new IOException("Failed to delete stale temporary file: " + tmpFile.getAbsolutePath());

    final File mergeTmpFile = new File(basePath + MERGE_TEMP_SUFFIX);
    if (mergeTmpFile.exists() && !mergeTmpFile.delete())
      throw new IOException("Failed to delete stale temporary file: " + mergeTmpFile.getAbsolutePath());

    final File downsampleTmpFile = new File(basePath + DOWNSAMPLE_TEMP_SUFFIX);
    if (downsampleTmpFile.exists() && !downsampleTmpFile.delete())
      throw new IOException("Failed to delete stale temporary file: " + downsampleTmpFile.getAbsolutePath());

    // Clean up a stale .incoming file left by an HA sealed-blob install that crashed before the
    // atomic move (issue #4382). The live .ts.sealed is authoritative; the Raft entry that
    // produced the .incoming will be re-applied on catch-up.
    final File incomingFile = new File(basePath + ".ts.sealed.incoming");
    if (incomingFile.exists() && !incomingFile.delete())
      throw new IOException("Failed to delete stale incoming file: " + incomingFile.getAbsolutePath());
  }

  private RandomAccessFile openSealedFile(final File file) throws IOException {
    return new RandomAccessFile(file, readOnly ? "r" : "rw");
  }

  /**
   * Appends a block of compressed column data with per-column statistics.
   * Stats enable block-level aggregation without decompression.
   *
   * @param sampleCount       number of samples in the block
   * @param minTs             minimum timestamp
   * @param maxTs             maximum timestamp
   * @param compressedColumns compressed byte arrays, one per column
   * @param columnMins        per-column min (NaN for non-numeric columns)
   * @param columnMaxs        per-column max (NaN for non-numeric columns)
   * @param columnSums        per-column sum of the real samples (NaN for non-numeric columns, or when there is none)
   * @param columnCounts      per-column count of the real (non-NaN) samples, as {@link #reduceNumericStats} computes it
   */
  public void appendBlock(final int sampleCount, final long minTs, final long maxTs,
      final byte[][] compressedColumns,
      final double[] columnMins, final double[] columnMaxs, final double[] columnSums, final long[] columnCounts,
      final String[][] tagDistinctValues) throws IOException {
    directoryLock.writeLock().lock();
    try {
      final int colCount = columns.size();

      // A SIMPLE8B column gets exact statistics (issue #9720): proven by the declared doubles, or computed from its values
      final BlockStats stats = withExactIntegralStats(new BlockStats(columnMins, columnMaxs, columnSums, columnCounts), compressedColumns);
      final long blockId = newBlockId();
      // A raw block: never downsampled, so its record is TSB4, which a file of any older version may hold (issue #12669)
      final ByteBuffer metaBuf = blockMeta(sampleCount, minTs, maxTs, blockId, 0L, compressedColumns, stats,
          buildTagMetadata(tagDistinctValues, colCount));
      final int metaSize = metaBuf.limit();

      // Compute CRC32 over meta + compressed data
      // Use metaBuf.limit() (not .array().length) since the backing array may be larger after flip
      final CRC32 crc = new CRC32();
      crc.update(metaBuf.array(), 0, metaBuf.limit());

      // fileLength() reopens a channel an interrupt left closed (issue #9621). The RandomAccessFile writes below are not
      // interruptible, and the directory WRITE lock keeps every reader off the shared descriptor until they are done.
      final long blockStart = fileLength();
      long offset = blockStart;
      indexFile.seek(offset);
      indexFile.write(metaBuf.array(), 0, metaBuf.limit());
      offset += metaSize;

      // #6360 item 3: the offset is given to the entry rather than patched onto it afterwards, so the entry
      // describes where its block is no matter which side of a restart wrote it.
      final BlockEntry entry = new BlockEntry(minTs, maxTs, sampleCount, colCount, stats, blockStart, blockId, 0L, false);
      entry.tagDistinctValues = tagDistinctValues;
      // Write compressed column data
      for (int c = 0; c < colCount; c++) {
        entry.columnOffsets[c] = offset;
        entry.columnSizes[c] = compressedColumns[c].length;
        crc.update(compressedColumns[c]);
        indexFile.write(compressedColumns[c]);
        offset += compressedColumns[c].length;
      }

      // Write block CRC32
      entry.recordWrittenCRC((int) crc.getValue());
      final ByteBuffer crcBuf = ByteBuffer.allocate(4);
      crcBuf.putInt(entry.storedCRC);
      crcBuf.flip();
      indexFile.write(crcBuf.array());

      blockDirectory.add(entry);
      ++directoryVersion;
      final int size = blockDirectory.size();
      if (size > 1 && blockDirectory.get(size - 2).minTimestamp > minTs)
        restoreMinTimestampOrder();

      if (minTs < globalMinTs)
        globalMinTs = minTs;
      if (maxTs > globalMaxTs)
        globalMaxTs = maxTs;

      headerDirty = true;
    } finally {
      directoryLock.writeLock().unlock();
    }
  }

  /**
   * Flushes the header to disk if any blocks have been appended since the last flush.
   * Called automatically by {@link #close()}.
   */
  public void flushHeader() throws IOException {
    directoryLock.writeLock().lock();
    try {
      if (headerDirty) {
        rewriteHeader();
        headerDirty = false;
      }
    } finally {
      directoryLock.writeLock().unlock();
    }
  }

  /**
   * Scans blocks overlapping the given time range and returns decompressed data.
   */
  public List<Object[]> scanRange(final long fromTs, final long toTs, final int[] columnIndices,
      final TagFilter tagFilter) throws IOException {
    // Hold the read lock for the entire scan including file I/O.
    // This prevents concurrent writers from closing/replacing the file channel
    // while reads are in progress (stale offset race).
    directoryLock.readLock().lock();
    try {
      final List<Object[]> results = new ArrayList<>();
      final int tsColIdx = findTimestampColumnIndex();
      // The filter's own columns are read even when the projection leaves them out, and the row is narrowed once
      // it has passed (issue #7733).
      final TagProjection projection = TagProjection.of(columnIndices, tagFilter);

      for (final BlockEntry entry : blockDirectory) {
        if (entry.maxTimestamp < fromTs || entry.minTimestamp > toTs)
          continue;

        final BlockMatchResult tagMatch = tagFilter != null
            ? blockMatchesTagFilter(entry, tagFilter)
            : BlockMatchResult.FAST_PATH;
        if (tagMatch == BlockMatchResult.SKIP)
          continue;

        final long[] timestamps = decompressTimestamps(entry, tsColIdx);
        final Object[][] decompressedCols = decompressColumns(entry, projection.scanIndices(), tsColIdx);

        final int resultCols = decompressedCols.length + 1;
        for (int i = 0; i < timestamps.length; i++) {
          if (timestamps[i] < fromTs || timestamps[i] > toTs)
            continue;

          final Object[] row = new Object[resultCols];
          row[0] = timestamps[i];
          for (int c = 0; c < decompressedCols.length; c++)
            row[c + 1] = decompressedCols[c][i];

          // For SLOW_PATH blocks (mixed tag values), apply per-row filtering.
          // Use matchesMapped() so the filter works correctly when the row is a subset of the columns.
          if (tagMatch == BlockMatchResult.SLOW_PATH && !tagFilter.matchesMapped(row, projection.scanIndices()))
            continue;

          results.add(projection.narrow(row));
        }
      }
      return results;
    } finally {
      directoryLock.readLock().unlock();
    }
  }

  /**
   * Returns an iterator over sealed blocks overlapping the given time range, in timestamp order.
   * <p>
   * Lazy, one block at a time (issue #9420): the iterator holds the rows of the block it is in and decodes the next
   * one when it gets there, so its residency is one block and not the range. Each block is read by the same
   * {@link #walkBlocks} {@link #forEachRow} uses, with the same per-block read lock and the same re-resolution
   * against the live directory, so an atomic file replacement by a concurrent writer cannot be read through a
   * stale offset, a block a retention pass removed mid-iteration is skipped and counted in
   * {@code vanishedBlocks}, and one a downsample replaced raises {@link TimeSeriesWalkCoarsenedException}.
   * <p>
   * Optimizations:
   * - Binary search on block directory to skip to first matching block
   * - Timestamps decompressed first; value columns only if the block has matches
   * - Binary search within each block's sorted timestamps for the matching range
   *
   * @param fromTs        start timestamp (inclusive)
   * @param toTs          end timestamp (inclusive)
   * @param columnIndices which columns to return (null = all)
   *
   * @return iterator yielding Object[] { timestamp, col1, col2, ... }. An I/O error reading a later block surfaces
   *         from {@code hasNext()} as a {@link DatabaseOperationException}
   */
  public Iterator<Object[]> iterateRange(final long fromTs, final long toTs, final int[] columnIndices,
      final TagFilter tagFilter) throws IOException {
    return iterateRange(fromTs, toTs, columnIndices, tagFilter, null);
  }

  /**
   * {@link #iterateRange(long, long, int[], TagFilter)}, counting what the walk did into {@code metrics}
   * (issue #7717). {@code null} means "do not count" and is the path every pre-existing caller takes. The counters
   * grow as the iterator advances, not when this returns.
   */
  public Iterator<Object[]> iterateRange(final long fromTs, final long toTs, final int[] columnIndices,
      final TagFilter tagFilter, final AggregationMetrics metrics) throws IOException {
    return iterateRange(snapshotBlockDirectory(fromTs, toTs), fromTs, toTs, columnIndices, tagFilter, metrics);
  }

  /**
   * {@link #iterateRange(long, long, int[], TagFilter, AggregationMetrics)} over a directory snapshot the caller
   * already took, for the reason {@link TimeSeriesShard#forEachRow} takes one: the shard reads its mutable bucket in
   * the same window, so a compaction cannot seal those rows into blocks this walk would hand over a second time.
   * <p>
   * Each step hands {@link #walkBlocks} a one-block slice of the snapshot, keeping the block's position in the
   * directory and the snapshot's epoch, so a block is resolved and judged exactly as it would be in the middle of a
   * whole walk. That is what keeps this iterator and {@code forEachRow} one implementation.
   */
  Iterator<Object[]> iterateRange(final BlockDirectorySnapshot directorySnapshot, final long fromTs, final long toTs,
      final int[] columnIndices, final TagFilter tagFilter, final AggregationMetrics metrics) {
    return iterateRange(directorySnapshot, fromTs, toTs, columnIndices, tagFilter, null, metrics);
  }

  /**
   * Same as above, handing over only the rows that also pass {@code fieldFilter} (issue #9612). A block whose statistics
   * prove no sample passes is not read at all, and in a block that has to be decoded the filter is applied to the
   * primitive columns before a row is built, so a rejected sample costs no allocation.
   */
  Iterator<Object[]> iterateRange(final BlockDirectorySnapshot directorySnapshot, final long fromTs, final long toTs,
      final int[] columnIndices, final TagFilter tagFilter, final FieldFilter fieldFilter, final AggregationMetrics metrics) {
    return iterateRange(directorySnapshot, fromTs, toTs, columnIndices, tagFilter, fieldFilter, metrics, null);
  }

  /** Same as above, held to {@code account}, which may be {@code null}. */
  Iterator<Object[]> iterateRange(final BlockDirectorySnapshot directorySnapshot, final long fromTs, final long toTs,
      final int[] columnIndices, final TagFilter tagFilter, final FieldFilter fieldFilter, final AggregationMetrics metrics,
      final TimeSeriesReadBounds.Account account) {
    final List<BlockEntry> blocks = directorySnapshot.blocks();
    return new Iterator<>() {
      private final ArrayList<Object[]> blockRows = new ArrayList<>();
      private       int                 nextBlock = 0;
      private       int                 position  = 0;

      /** Moves to the next block that has a row in range; {@code false} once every block is spent. */
      private boolean fill() {
        while (position >= blockRows.size()) {
          if (account != null)
            // The rows of the block were all handed over
            account.release();
          if (nextBlock >= blocks.size())
            return false;
          blockRows.clear();
          position = 0;
          final int blockIdx = nextBlock++;
          final BlockDirectorySnapshot oneBlock = new BlockDirectorySnapshot(List.of(blocks.get(blockIdx)),
              directorySnapshot.firstIndex() + blockIdx, directorySnapshot.downsampleEpoch(), directorySnapshot.origin());
          try {
            walkBlocks(oneBlock, fromTs, toTs, columnIndices, tagFilter, fieldFilter, metrics, account == null ? blockRows::add : row -> {
              account.add(row);
              return blockRows.add(row);
            }, false, account);
          } catch (final IOException e) {
            throw new DatabaseOperationException("Error reading sealed TimeSeries block from '" + getSealedFileName() + "'", e);
          }
        }
        return true;
      }

      @Override
      public boolean hasNext() {
        return fill();
      }

      @Override
      public Object[] next() {
        if (!fill())
          throw new NoSuchElementException();
        final Object[] row = blockRows.get(position);
        // Released as it is handed over, so a consumer that keeps no rows holds no more than the rest of the block.
        blockRows.set(position++, null);
        return row;
      }
    };
  }

  /**
   * Walks the same blocks {@link #iterateRange} does and hands each matching row to {@code visitor} instead of
   * collecting it, so a caller folding the rows into an answer holds one block's worth of data rather than the
   * series (issue #7354). Returns {@code false} when the visitor asked to stop.
   * <p>
   * This is the loop; {@code iterateRange} is this method with an {@code ArrayList} for a visitor, which is why
   * the two cannot drift apart. Same per-block read lock over the file I/O, same binary search into the block
   * directory, same early termination, same per-row tag filtering.
   * <p>
   * <b>The visitor runs with no lock held</b>, one block behind the read: each block's COLUMNS are decoded under
   * the directory read lock, the lock is released, and only then are the rows built from them and handed over.
   * That is what bounds what a writer waits for - a compaction swap, a truncate, a downsample replacing the file - at one block's decode
   * instead of at the caller's total work. It used to be the other way round, and an {@code EXPORT DATABASE}
   * writing a gzip chunk per {@code TIMESERIES_CHUNK_SIZE} rows therefore held this lock across its own file I/O
   * for the whole export (issue #7897). The residency is unchanged: one block, which is what the decode
   * materialises either way.
   *
   * @param metrics counts the blocks this scan actually decompressed and the rows it materialised, or {@code null}
   */
  public boolean forEachRow(final long fromTs, final long toTs, final int[] columnIndices, final TagFilter tagFilter,
      final AggregationMetrics metrics, final TimeSeriesRowVisitor visitor) throws IOException {
    return forEachRow(snapshotBlockDirectory(fromTs, toTs), fromTs, toTs, columnIndices, tagFilter, metrics, visitor);
  }

  /**
   * {@link #forEachRow(long, long, int[], TagFilter, AggregationMetrics, TimeSeriesRowVisitor)} over a directory
   * snapshot the caller already took, so the blocks this walks are the ones that existed at the caller's own
   * instant rather than at this call's (issue #7897).
   * <p>
   * {@link TimeSeriesShard#forEachRow} needs that: it reads the mutable bucket in the same window it takes the
   * snapshot in, and a compaction landing between the two would otherwise seal the bucket's rows into blocks this
   * walk would then hand over a second time.
   */
  boolean forEachRow(final BlockDirectorySnapshot directorySnapshot, final long fromTs, final long toTs,
      final int[] columnIndices, final TagFilter tagFilter, final AggregationMetrics metrics,
      final TimeSeriesRowVisitor visitor) throws IOException {
    return forEachRow(directorySnapshot, fromTs, toTs, columnIndices, tagFilter, metrics, visitor, null);
  }

  /** Same as above, held to {@code account}, which may be {@code null}. */
  boolean forEachRow(final BlockDirectorySnapshot directorySnapshot, final long fromTs, final long toTs,
      final int[] columnIndices, final TagFilter tagFilter, final AggregationMetrics metrics,
      final TimeSeriesRowVisitor visitor, final TimeSeriesReadBounds.Account account) throws IOException {
    return walkBlocks(directorySnapshot, fromTs, toTs, columnIndices, tagFilter, null, metrics, visitor, false, account);
  }

  /**
   * The directory entries of the blocks that can hold a row in {@code [fromTs, toTs]}, copied out, for a walk that
   * reads those blocks one at a time instead of holding one lock over all of them (issue #7897).
   * <p>
   * Bounded by the RANGE and not by the store, because the copy is per call and a point query against a long-lived
   * shard should not pay for its whole history: the two binary searches that find the slice run here, under the
   * lock, against the live list, so what comes back is the run of blocks {@link #walkBlocks} was going to look at
   * anyway (code review on PR #7970). An unbounded range - which is what an {@code EXPORT DATABASE} asks for -
   * copies everything, as it must.
   * <p>
   * The entries are shared rather than copied. The fields the walk reads OUTSIDE the lock - the timestamps, the
   * sample count and {@code tagDistinctValues} - are all assigned before the entry is published into
   * {@code blockDirectory} under the directory WRITE lock, so taking the snapshot under the read lock is the
   * happens-before edge that makes them visible; the two that are written afterwards, {@code storedCRC} and
   * {@code crcValidated}, are read only inside the per-block lock window, where they always were
   * (grep: {@code \.storedCRC\s*=|\.crcValidated\s*=} has 5 hits, 3 of them in the constructor).
   * <p>
   * The snapshot is a list of blocks to TRY, not a promise they are all still there: {@link #walkBlocks}
   * re-resolves each one against the live directory before reading it.
   */
  BlockDirectorySnapshot snapshotBlockDirectory(final long fromTs, final long toTs) {
    directoryLock.readLock().lock();
    try {
      final int dirSize = blockDirectory.size();
      if (dirSize == 0)
        return BlockDirectorySnapshot.EMPTY;

      // First block that can reach fromTs. Everything before it ends before the range begins.
      final int first = firstBlockEndingAtOrAfter(fromTs);

      // First block whose minTimestamp > toTs. The directory is ordered by minTimestamp, so everything from there
      // on starts after the range ends.
      int lo = first;
      int hi = dirSize;
      while (lo < hi) {
        final int mid = (lo + hi) >>> 1;
        if (blockDirectory.get(mid).minTimestamp <= toTs)
          lo = mid + 1;
        else
          hi = mid;
      }
      final int end = lo;

      if (first >= end)
        return BlockDirectorySnapshot.EMPTY;

      final List<BlockEntry> blocks = new ArrayList<>(blockDirectory.subList(first, end));
      return new BlockDirectorySnapshot(blocks, first, downsampleEpoch + mergeEpoch,
          new WalkOrigin(blocks, first, downsampleEpoch, mergeLedger));
    } finally {
      directoryLock.readLock().unlock();
    }
  }

  /**
   * A run of directory entries copied out of {@code blockDirectory}, together with the index the run STARTED at
   * (issue #7897, narrowed to the range on PR #7970).
   * <p>
   * {@code firstIndex} is what lets {@link #resolveLiveBlock} try reference identity at the entry's own position
   * in the live directory before falling back to a search: without it the slice's own indices would name the
   * wrong blocks.
   * <p>
   * {@code downsampleEpoch} is what lets {@link #walkBlocks} tell the two reasons a block can fail to resolve
   * apart (issue #8166). A block that is simply GONE - dropped by a retention {@code truncateBefore} - leaves a
   * walk correctly short, and it is counted and stepped over. A block replaced by a DOWNSAMPLE has not gone
   * anywhere: its rows are in the store, coarsened, and no answer that mixes them with the fine rows this walk
   * has already emitted is a consistent one. Comparing the epoch the snapshot was taken at against the store's
   * current one says whether a downsample can have been the cause, without keeping per-block state for it.
   */
  record BlockDirectorySnapshot(List<BlockEntry> blocks, int firstIndex, long downsampleEpoch, WalkOrigin origin) {
    static final BlockDirectorySnapshot EMPTY = new BlockDirectorySnapshot(List.of(), 0, 0L, null);
  }

  /**
   * One node of the chain of merges of small blocks that landed in a store (issue #9488), and of the retention passes that rebuilt a
   * block straddling their cutoff (issue #12887). The node a walk holds is the
   * newest one at the instant of its snapshot; {@link #links} are the blocks the NEXT merge produced and {@link #next}
   * is the node that merge appended, {@code null} while no merge has landed since. Written under the directory write
   * lock, {@code links} before {@code next}.
   */
  static final class MergeLedger {
    volatile List<MergeLink> links = List.of();
    volatile MergeLedger     next;
  }

  /**
   * How one merged block was assembled from the blocks it replaced (issue #9488): the ids of the sources in the order
   * their rows were concatenated, how many rows each contributed, and the permutation the timestamp sort applied to the
   * concatenation ({@code null} when the rows were already in order), so that row {@code r} of the merged block is row
   * {@code order[r]} of the concatenation. That is all a walk needs to tell which rows of the merged block belong to
   * the old blocks it has not read yet.
   * <p>
   * A block a retention pass rebuilt from the samples at or after its cutoff is described the same way (issue #12887): one source,
   * all of its rows as the concatenation, no permutation, and {@code firstRow} the number of expired rows dropped from its head, so
   * that row {@code r} of the rebuilt block is row {@code firstRow + r} of its source. A merge keeps every row: {@code firstRow} is 0.
   */
  record MergeLink(BlockEntry merged, long[] sourceIds, int[] sourceSizes, int[] order, int firstRow) {
  }

  /**
   * What a walk remembers about the store at the instant of its snapshot, shared by every slice of that snapshot (the lazy
   * iterator walks it one block at a time) so the answer to "which merged rows did I already hand over" outlives a
   * single {@link #walkBlocks} call (issue #9488).
   * <p>
   * {@code downsampleOnlyEpoch} is the downsample counter alone: a walk is overtaken by a MERGE when that did not
   * move, and by a downsample when it did, which no hand-over can fix. {@code mergedAway} holds the ids of the
   * snapshot blocks whose remaining rows were already emitted through the block that replaced them. The remaining
   * fields are derived from the ledger chain on first need and cached for as long as the chain does not grow.
   */
  static final class WalkOrigin {
    // Not synchronised: a walk (or the lazy iterator over one) is driven by a single thread, as every other piece of its state is
    final List<BlockEntry> allBlocks;
    final int              baseFirstIndex;
    final long             downsampleOnlyEpoch;
    final MergeLedger      ledger;
    final Set<Long>        mergedAway = new HashSet<>();

    /** The first node whose merge is not in {@link #parentOf}/{@link #linkOf} yet: the chain is read once, incrementally. */
    private MergeLedger          loadedUpTo;
    private final Map<Long, Long>      parentOf   = new HashMap<>();
    private final Map<Long, MergeLink> linkOf     = new HashMap<>();
    private       Map<Long, Integer>   positionOf;

    WalkOrigin(final List<BlockEntry> allBlocks, final int baseFirstIndex, final long downsampleOnlyEpoch, final MergeLedger ledger) {
      this.allBlocks = allBlocks;
      this.baseFirstIndex = baseFirstIndex;
      this.downsampleOnlyEpoch = downsampleOnlyEpoch;
      this.ledger = ledger;
    }

    /** Loads the merges that landed since the snapshot, only the ones not loaded yet; {@code false} when there are none. */
    private boolean loadChain() {
      if (loadedUpTo == null)
        loadedUpTo = ledger;
      while (loadedUpTo.next != null) {
        for (final MergeLink link : loadedUpTo.links) {
          linkOf.put(link.merged().blockId, link);
          for (final long source : link.sourceIds())
            parentOf.put(source, link.merged().blockId);
        }
        loadedUpTo = loadedUpTo.next;
      }
      if (loadedUpTo == ledger)
        return false;
      if (positionOf == null) {
        positionOf = new HashMap<>(allBlocks.size() * 2);
        for (int i = 0; i < allBlocks.size(); i++)
          positionOf.put(allBlocks.get(i).blockId, i);
      }
      return true;
    }
  }

  /** The block a merge replaced a snapshot block with, and which of its rows the walk has not handed over (null = all). */
  private record MergedBlock(BlockEntry live, BitSet rows) {
  }

  private static final BitSet ALL_ROWS = new BitSet();
  private static final BitSet NO_ROWS  = new BitSet();

  /**
   * Visits the distinct TAG COMBINATIONS the sealed blocks carry in the range, rather than the samples that carry
   * them (issue #7710).
   * <p>
   * The rows handed to {@code visitor} have the layout {@link #forEachRow} produces for the same projection -
   * {@code { timestamp, projected columns in schema order }} - and fold to the SAME answer for a caller whose
   * answer is a set of combinations plus, per combination, the earliest timestamp it was observed at. They are
   * not the same rows: a block whose directory entry declares EVERY projected TAG column as a single value holds
   * exactly one combination, so it is answered with ONE synthetic row carrying the block's own
   * {@code minTimestamp} - no file read, no decode - instead of one row per sample.
   * <p>
   * What stops the cross product being taken for an answer is that a single-valued declaration per column is the
   * only shape from which the tuple follows: a block declaring {@code host in {h1, h2}} and
   * {@code region in {eu, us}} is consistent with two combinations or with four, and the entry cannot say which,
   * so such a block is READ. The same goes for a block only partially covered by the range, whose earliest
   * IN-RANGE timestamp is not its {@code minTimestamp}, and for a projected column whose declaration is not
   * spelled the way a scan spells it ({@link #declaredDistinctValuesAreExact}).
   * <p>
   * No tag filter: the one caller enumerates a metric's series and applies no filter, and a filter would have to
   * be evaluated against a declaration whose values are TEXT while a condition holds the boxed value.
   *
   * @param columnIndices the projection, in NON-timestamp column indices; every entry must name a TAG column for
   *                      any block to be answered from its declaration
   * @param metrics       optional counters, may be {@code null}. A block answered from its directory entry counts
   *                      as SKIPPED, because it is not decompressed
   *
   * @return {@code false} when the visitor asked to stop
   */
  public boolean forEachTagCombination(final long fromTs, final long toTs, final int[] columnIndices,
      final AggregationMetrics metrics, final TimeSeriesRowVisitor visitor) throws IOException {
    return forEachTagCombination(snapshotBlockDirectory(fromTs, toTs), fromTs, toTs, columnIndices, metrics, visitor);
  }

  /**
   * {@link #forEachTagCombination(long, long, int[], AggregationMetrics, TimeSeriesRowVisitor)} over a directory
   * snapshot the caller already took, for the reason
   * {@link #forEachRow(BlockDirectorySnapshot, long, long, int[], TagFilter, AggregationMetrics, TimeSeriesRowVisitor)} gives.
   */
  boolean forEachTagCombination(final BlockDirectorySnapshot directorySnapshot, final long fromTs, final long toTs,
      final int[] columnIndices, final AggregationMetrics metrics, final TimeSeriesRowVisitor visitor) throws IOException {
    return forEachTagCombination(directorySnapshot, fromTs, toTs, columnIndices, metrics, visitor, null);
  }

  /** Same as above, held to {@code account}, which may be {@code null}. */
  boolean forEachTagCombination(final BlockDirectorySnapshot directorySnapshot, final long fromTs, final long toTs,
      final int[] columnIndices, final AggregationMetrics metrics, final TimeSeriesRowVisitor visitor,
      final TimeSeriesReadBounds.Account account) throws IOException {
    return walkBlocks(directorySnapshot, fromTs, toTs, columnIndices, null, null, metrics, visitor, true, account);
  }

  /**
   * The block walk both {@link #forEachRow} and {@link #forEachTagCombination} are: one pass over the snapshot's
   * blocks - which {@link #snapshotBlockDirectory} has already clipped to the range - one early termination, and
   * one read lock PER BLOCK over that block's file I/O.
   * {@code combinationsOnly} decides only whether a block that can be answered from its directory entry is read
   * anyway.
   * <p>
   * The lock is per block rather than over the whole walk because the visitor is the caller's code and its cost is
   * therefore unbounded from here (issue #7897): a block's COLUMNS are decoded under the lock, the lock is
   * dropped, and the rows are built from those columns and handed over with nothing held. Building them after the
   * release rather than before is what keeps {@code materializedRows} honest for a visitor that stops on the first
   * row. A directory entry is immutable once built, so the parts of the walk that read only the entry - the range
   * test, the tag-filter block test, the declared-combination shortcut - need no lock at all; only the decode
   * does, and it re-resolves the entry through {@link #resolveLiveBlock} first, because between two blocks the
   * file may have been swapped under it.
   */
  private boolean walkBlocks(final BlockDirectorySnapshot directorySnapshot, final long fromTs, final long toTs,
      final int[] columnIndices, final TagFilter tagFilter, final FieldFilter fieldFilter, final AggregationMetrics metrics,
      final TimeSeriesRowVisitor visitor, final boolean combinationsOnly, final TimeSeriesReadBounds.Account account)
      throws IOException {
    final List<BlockEntry> snapshot = directorySnapshot.blocks();
    final WalkOrigin origin = directorySnapshot.origin();
    final int dirSize = snapshot.size();
    if (dirSize == 0)
      return true;

    final int tsColIdx = findTimestampColumnIndex();
    // See scanRange: a condition on a column outside the projection is applied, not silently refused (#7733).
    final TagProjection projection = TagProjection.of(columnIndices, tagFilter);

    // Loop-invariant for the whole walk, so built once rather than per block: a projection does not vary from
    // block to block, and neither does the timestamp column (code review on PR #7730). Named apart from the
    // TagProjection above because they answer different questions: this one is the membership test the
    // combinations fast path reads a DECLARATION through, and never widens - #7710's walk takes no filter.
    BitSet combinationColumns = null;
    int combinationWidth = 0;
    if (combinationsOnly && columnIndices != null) {
      combinationColumns = new BitSet();
      for (final int idx : columnIndices)
        combinationColumns.set(idx);
      combinationWidth = columnIndices.length;
    }
    // the indices of the rows of a block that pass the field filter, reused from block to block
    int[] selectedRows = null;

    // No binary search here any more: the snapshot IS the run of blocks the range can reach, clipped by the two
    // searches snapshotBlockDirectory ran under the lock. The two bound tests below are kept because a block at
    // either end of that run can still be out of range on the OTHER bound.
    for (int blockIdx = 0; blockIdx < dirSize; blockIdx++) {
      if (account != null)
        account.check();
      final BlockEntry entry = snapshot.get(blockIdx);

      // Blocks are sorted, so if minTs > toTs all remaining are past range
      if (entry.minTimestamp > toTs)
        break;

      if (entry.maxTimestamp < fromTs)
        continue;

      // Its remaining rows were already handed over through the block a merge replaced it with (issue #9488)
      if (origin != null && !origin.mergedAway.isEmpty() && origin.mergedAway.contains(entry.blockId))
        continue;

      BlockMatchResult tagMatch = tagFilter != null
          ? blockMatchesTagFilter(entry, tagFilter)
          : BlockMatchResult.FAST_PATH;
      // Issue #9612: a block whose min/max of a filtered column cannot pass is skipped on its entry, like a tag mismatch
      FieldFilter.BlockMatch fieldMatch = fieldFilter != null ? blockMatchesFieldFilter(entry, fieldFilter) : FieldFilter.BlockMatch.ALL;
      if (tagMatch == BlockMatchResult.SKIP || fieldMatch == FieldFilter.BlockMatch.NONE) {
        if (metrics != null)
          metrics.addSkippedBlock();
        continue;
      }

      // The read lock covers this block's RESOLUTION and its DECODE, and nothing else - not the next block's, and
      // not the visitor. What comes out of it is the block's columns, which is the residency this walk has always
      // had; the rows are built from them afterwards, one at a time, so a visitor that stops on the first one
      // still costs one Object[] and not a block of them (TagFilterTest).
      //
      // The combinations fast path is INSIDE this window too (issue #8043). It used to run ahead of it, off the
      // snapshot entry, which made the two arms of the same walk answer different questions: the decode arm
      // dropped a block that no longer resolved, while the fast path reported a tag combination for it anyway. It
      // also read the declaration off an entry the store may already have replaced. Both arms now ask the live
      // directory the same question first, and the fast path still costs no file read and no decode - it just
      // pays the same uncontended read lock the decode already paid.
      long[] ts = null;
      Object[][] decompCols = null;
      int start = 0;
      int end = 0;
      Object[] combination = null;
      boolean vanished = false;
      boolean coarsened = false;
      BitSet rowFilter = null;
      // Issue #9612: the decoded columns the field filter reads, and the block's columns left primitive so only the rows
      // that pass are boxed
      Object[] fieldCols = null;
      RawColumn[] rawCols = null;
      directoryLock.readLock().lock();
      try {
        BlockEntry live = resolveLiveBlock(entry, directorySnapshot.firstIndex() + blockIdx);
        if (live == null && !removedByRetention(entry) && downsampleEpoch + mergeEpoch != directorySnapshot.downsampleEpoch()
            && origin != null && downsampleEpoch == origin.downsampleOnlyEpoch) {
          // Only merges of small blocks landed (issue #9488): they keep every row, so the rows of this block are in
          // the block that replaced it and the walk goes on there, minus what it already handed over
          final MergedBlock merged = resolveMergedAway(entry, directorySnapshot.firstIndex() + blockIdx - origin.baseFirstIndex,
              origin);
          if (merged != null) {
            live = merged.live();
            rowFilter = merged.rows();
            if (tagFilter != null)
              tagMatch = blockMatchesTagFilter(live, tagFilter);
            if (fieldFilter != null)
              fieldMatch = blockMatchesFieldFilter(live, fieldFilter);
          }
        }
        // A null live entry means the block left the directory while this walk was between two blocks. It no
        // longer means "a sealed file was installed under this walk" - since issue #8043 the block's identity is
        // in the file, so a block the leader's copy still holds resolves - and the two causes that remain are
        // NOT the same answer (issue #8166), which is what the epoch below separates.
        if (live == null) {
          vanished = true;
          // Retention is asked FIRST, and it answers definitively: a truncate removed every block past the
          // boundary it moved, so a block inside that range is gone whatever else ran in the meantime. Only a
          // block retention cannot account for is attributed to a REPLACEMENT, which is what keeps a walk that
          // meets BOTH passes from refusing an answer it could have given (review of PR #8197).
          coarsened = !removedByRetention(entry) && downsampleEpoch + mergeEpoch != directorySnapshot.downsampleEpoch();
        } else {
          // The whole point of issue #7710: one row off the directory entry, with no file read and no decode. Not for
          // a merged block read in part: its declaration covers rows this walk already handed over
          if (combinationsOnly && rowFilter == null)
            combination = declaredSingleCombination(live, combinationColumns, combinationWidth, tsColIdx, fromTs, toTs);

          if (tagMatch == BlockMatchResult.SKIP || fieldMatch == FieldFilter.BlockMatch.NONE) {
            // only reachable for a merged block: the walk's own test already dropped every other one
            if (metrics != null)
              metrics.addSkippedBlock();
          } else if (combination == null && (rowFilter == null || !rowFilter.isEmpty())) {
            final long[] decodedTs = decompressTimestamps(live, tsColIdx);
            final int from = lowerBound(decodedTs, fromTs);
            final int to = upperBound(decodedTs, toTs);

            if (from < to) {
              if (metrics != null) {
                if (tagMatch == BlockMatchResult.SLOW_PATH || fieldMatch == FieldFilter.BlockMatch.SOME)
                  metrics.addSlowPathBlock();
                else
                  metrics.addFastPathBlock();
              }

              ts = decodedTs;
              start = from;
              end = to;
              if (fieldMatch == FieldFilter.BlockMatch.SOME) {
                final List<FieldFilter.Condition> conditions = fieldFilter.getConditions();
                fieldCols = new Object[conditions.size()];
                for (int c = 0; c < fieldCols.length; c++)
                  fieldCols[c] = rawColumnValues(live, findNonTsColumnSchemaIndex(conditions.get(c).columnIndex()));
                rawCols = decompressColumnsRaw(live, projection.scanIndices(), tsColIdx);
              } else
                decompCols = decompressColumns(live, projection.scanIndices(), tsColIdx);
            }
          }
        }
      } finally {
        directoryLock.readLock().unlock();
      }

      // Raised rather than counted when a DOWNSAMPLE is what moved the store (issue #8166). Downsampling does
      // not remove these rows, it replaces them with coarser ones, so the rows already handed to the visitor and
      // the rows still to come are at two different resolutions and no walk can join them into one answer. See
      // TimeSeriesWalkCoarsenedException for why no hand-over fixes that, only hides it.
      if (coarsened)
        throw new TimeSeriesWalkCoarsenedException(
            "Sealed block [" + entry.minTimestamp + ".." + entry.maxTimestamp + "] of '" + getSealedFileName()
                + "' was replaced by a downsample (or by a merge of small blocks or a retention rewrite this read could not follow,"
                + " or removed by a delete of samples) while this read was in flight, so no"
                + " answer it can still produce is a consistent one: the rows already returned came from the old blocks and"
                + " the rows remaining sit in their replacements. Run the read again to get a whole answer");

      // Counted, not merely skipped (issue #8043): a walk whose answer is SHORT because the store moved under it
      // is otherwise indistinguishable from one that simply matched no row, and a silently short answer to an
      // EXPORT DATABASE is the worst available outcome. This arm is now a RETENTION truncate alone, for which a
      // short answer is the correct one: those rows really are gone.
      if (vanished) {
        if (metrics != null)
          metrics.addVanishedBlock();
        continue;
      }

      if (combination != null) {
        if (metrics != null)
          metrics.addSkippedBlock();
        if (!visitor.visit(combination))
          return false;
        continue;
      }

      if (rawCols != null) {
        // Issue #9612: only the rows that pass the field filter are built, from the primitive columns, and the test reads the
        // decoded columns in place so a rejected row allocates nothing. Selected in one pass over the primitive arrays rather than
        // one call per row, which spent more than the rows it built (issue #10324)
        final int resultCols = rawCols.length + 1;
        if (selectedRows == null || selectedRows.length < end - start)
          selectedRows = new int[end - start];
        final int selectedCount = FieldFilter.select(fieldFilter.getConditions(), fieldCols, start, end, selectedRows);
        for (int s = 0; s < selectedCount; s++) {
          final int i = selectedRows[s];
          if (account != null)
            account.tick(1);
          if (rowFilter != null && !rowFilter.get(i))
            continue;
          final Object[] row = new Object[resultCols];
          row[0] = ts[i];
          for (int c = 0; c < rawCols.length; c++)
            row[c + 1] = rawCols[c].valueAt(i);
          if (tagMatch == BlockMatchResult.SLOW_PATH && !tagFilter.matchesMapped(row, projection.scanIndices()))
            continue;
          if (metrics != null)
            metrics.addMaterializedRows(1);
          if (!visitor.visit(projection.narrow(row)))
            return false;
        }
        continue;
      }

      // Null only because the window above declined the block - no row of it was in range.
      // decompressColumns has one return and it is a toArray, so it never hands back null itself.
      if (decompCols == null)
        continue;

      final int resultCols = decompCols.length + 1;
      for (int i = start; i < end; i++) {
        if (account != null)
          account.tick(1);
        // A merged block read in part: the rows that came from blocks this walk already emitted are not handed over twice
        if (rowFilter != null && !rowFilter.get(i))
          continue;
        final Object[] row = new Object[resultCols];
        row[0] = ts[i];
        for (int c = 0; c < decompCols.length; c++)
          row[c + 1] = decompCols[c][i];
        // Use matchesMapped() so the filter works correctly when the row is a subset of the columns.
        if (tagMatch == BlockMatchResult.SLOW_PATH && !tagFilter.matchesMapped(row, projection.scanIndices()))
          continue;
        if (metrics != null)
          metrics.addMaterializedRows(1);
        if (!visitor.visit(projection.narrow(row)))
          return false;
      }
    }
    return true;
  }

  /**
   * The live directory entry for a block the walk holds a snapshot of, or {@code null} when that block is no
   * longer in the store (issue #7897).
   * <p>
   * A snapshot entry carries file offsets, and a walk that releases the directory lock between blocks may find
   * those offsets belong to a file that has since been replaced - by a compaction swap, by a truncate, by a
   * downsample. Reference identity at the same index settles the case where nothing happened, in one comparison,
   * which is the common one: most walks meet no writer at all.
   * <p>
   * <b>It is not the case this method exists for.</b> Every directory-rewriting path replaces the WHOLE list with
   * fresh entries - {@code commitTempCompactionFile} does {@code blockDirectory.clear()} followed by
   * {@code addAll(newBlockDirectory)}, on every {@code compact()}, for blocks it merely copied verbatim as much as
   * for the ones it built. So the race this fix is about, a walk crossing a compaction, is exactly the race in
   * which the identity check fails for every remaining block and the search below answers all of them.
   * <p>
   * That search is by {@link BlockEntry#blockId}, the id a block is born with, keeps through every verbatim copy
   * ({@link #writeRetainedBlock}) and - since issue #8043 - carries in the file, so it survives the wholesale
   * directory reload an HA sealed-file install performs. It used to be by the
   * {@code (minTimestamp, maxTimestamp, sampleCount)} triple, which is the set of properties such a copy happens
   * to preserve rather than an identifier: two blocks carrying all three values answer to each other's entry, and
   * the walk reads one of them twice and the other never (issue #7973). Nothing in the tree writes such a pair
   * today - a compaction's new blocks carry strictly newer timestamps - but that is a statement about what the
   * writers happen to do, not an invariant this type enforces.
   * <p>
   * The narrowing is still a binary search on {@code minTimestamp}, which the directory is ordered by and which a
   * retained block keeps, followed by the run of entries sharing it - so it costs O(log n) per block, not O(n).
   * A block that answers to none of them was not retained: a truncate dropped it or a downsample replaced it with
   * a coarser one, and either way the rows this walk was about to read are no longer the rows the store holds.
   *
   * @param hintIdx the index the block occupied in the snapshot, which is still its index unless the directory was
   *                rewritten
   */
  /**
   * Whether a retention truncate provably removed this block, read against the two boundaries
   * {@link #retentionRemovedBelowTs} records. Called under the directory read lock, which is what makes reading
   * it a consistent view of what retention has done.
   */
  private boolean removedByRetention(final BlockEntry snapshotEntry) {
    return snapshotEntry.maxTimestamp < retentionRemovedBelowTs;
  }

  /**
   * Follows the merges that landed since the walk's snapshot to the live block now holding the rows of
   * {@code snapshotEntry}, and works out which of that block's rows the walk has NOT yet handed over (issue #9488).
   * Called under the directory read lock, for a block that no longer resolves when only merges of small blocks
   * moved the store.
   * <p>
   * A merge keeps every row, so nothing is lost and nothing needs to be refused: the rows of the replacement that came
   * from the snapshot blocks at or after {@code position} are exactly those the walk still owes. They are found by
   * pushing "which snapshot blocks are still owed" down the chain of merges - a merged block's rows are the
   * concatenation of its sources' rows permuted by the sort - so a block that a later merge folded again is resolved
   * the same way. The snapshot blocks that contributed are recorded in {@link WalkOrigin#mergedAway}, which is what
   * stops the walk reaching them again and emitting their rows a second time.
   *
   * @return the replacement and the rows still owed ({@code null} = all of them), or {@code null} when the block
   *         cannot be followed (no merge accounts for it, or its replacement is gone too)
   */
  private MergedBlock resolveMergedAway(final BlockEntry snapshotEntry, final int position, final WalkOrigin origin) {
    if (snapshotEntry.blockId == BlockEntry.NO_BLOCK_ID || !origin.loadChain())
      return null;

    long finalId = snapshotEntry.blockId;
    Long parent;
    while ((parent = origin.parentOf.get(finalId)) != null)
      finalId = parent;
    final MergeLink finalLink = origin.linkOf.get(finalId);
    if (finalLink == null)
      return null;

    // A hint past the end of the directory skips the identity shortcut and goes straight to the search by block id
    final BlockEntry live = resolveLiveBlock(finalLink.merged(), Integer.MAX_VALUE);
    if (live == null)
      return null;

    final List<Long> contributed = new ArrayList<>();
    final BitSet rows = owedRows(finalId, position, origin, contributed);
    origin.mergedAway.addAll(contributed);
    return new MergedBlock(live, rows == ALL_ROWS ? null : rows == NO_ROWS ? new BitSet() : rows);
  }

  /** The rows of block {@code id} the walk still owes: {@link #ALL_ROWS}, {@link #NO_ROWS}, or a set over the block's rows. */
  private static BitSet owedRows(final long id, final int position, final WalkOrigin origin, final List<Long> contributed) {
    final MergeLink link = origin.linkOf.get(id);
    if (link == null) {
      final Integer at = origin.positionOf.get(id);
      if (at == null || at < position || origin.mergedAway.contains(id))
        return NO_ROWS;
      contributed.add(id);
      return ALL_ROWS;
    }

    final int[] sizes = link.sourceSizes();
    int total = 0;
    for (final int size : sizes)
      total += size;

    final BitSet concatenated = new BitSet(total);
    int offset = 0;
    for (int s = 0; s < sizes.length; s++) {
      final BitSet owed = owedRows(link.sourceIds()[s], position, origin, contributed);
      if (owed == ALL_ROWS)
        concatenated.set(offset, offset + sizes[s]);
      else if (owed != NO_ROWS)
        for (int r = owed.nextSetBit(0); r >= 0; r = owed.nextSetBit(r + 1))
          concatenated.set(offset + r);
      offset += sizes[s];
    }

    if (concatenated.isEmpty())
      return NO_ROWS;
    if (concatenated.cardinality() == total)
      return ALL_ROWS;

    final int[] order = link.order();
    if (order == null)
      // a block a retention pass rebuilt holds the rows of its source from firstRow on (issue #12887)
      return link.firstRow() == 0 ? concatenated : concatenated.get(link.firstRow(), total);
    final BitSet result = new BitSet(total);
    for (int r = 0; r < total; r++)
      if (concatenated.get(order[r]))
        result.set(r);
    return result;
  }

  private BlockEntry resolveLiveBlock(final BlockEntry snapshotEntry, final int hintIdx) {
    final int liveSize = blockDirectory.size();
    if (hintIdx < liveSize && blockDirectory.get(hintIdx) == snapshotEntry)
      return snapshotEntry;

    int lo = 0, hi = liveSize;
    while (lo < hi) {
      final int mid = (lo + hi) >>> 1;
      if (blockDirectory.get(mid).minTimestamp < snapshotEntry.minTimestamp)
        lo = mid + 1;
      else
        hi = mid;
    }
    for (int i = lo; i < liveSize; i++) {
      final BlockEntry live = blockDirectory.get(i);
      if (live.minTimestamp != snapshotEntry.minTimestamp)
        break;
      if (live.blockId == snapshotEntry.blockId)
        return live;
    }
    return null;
  }

  /**
   * Adds the distinct values of one TAG column to {@code out}, reading a block's DIRECTORY ENTRY instead of the
   * block itself wherever the entry already declares them (issue #7660).
   * <p>
   * The declaration is not an approximation and not a Bloom-style superset: {@code TimeSeriesShard}'s
   * {@code buildCompressedBlocks} and {@link #downsampleBlocks} both build it from the very {@code Object[]} they
   * hand to {@link #compressColumn}, with the same {@link TimeSeriesNaN#dictionaryText} normalisation the
   * block's dictionary is built with, so the declared set IS that dictionary. The paths that rewrite a block
   * afterwards keep it true: {@link #truncateBefore} and {@link #truncateToBlockCount} drop whole blocks and copy
   * every retained one verbatim, compaction's {@link #writeTempCompactionFile} does the same, and
   * {@link #downsampleBlocks} recomputes the set from the rows it emits, and so does the rebuild of a block
   * {@link #deleteSamples} removes rows from ({@code rebuildWithout}), from the rows that survive, which is also how
   * {@link #truncateBefore} rebuilds a block straddling its cutoff (issue #12887). So no declaration
   * outlives the rows it was computed from.
   * <p>
   * What a declaration cannot carry is the BOXING the scan applies on the way out: {@link #decompressColumns} puts
   * every dictionary string through {@link ColumnDefinition#boxString}, which returns its argument unchanged for a
   * {@code STRING} column and only for one - elsewhere {@code ""} comes back as {@code null} (for {@code BOOLEAN} too since
   * issue #10874) and a numeric string comes back normalised. A block is therefore answered from its declaration
   * only for a {@code STRING} TAG column stored with {@code DICTIONARY}, and read otherwise. Either way what lands
   * in {@code out} is exactly what a full scan of that block would have put there.
   * <p>
   * {@code fromTs}/{@code toTs} bound the answer to the values carried by a row IN THAT RANGE (issue #7709), and
   * cost nothing on the blocks that do not straddle a bound: a block outside the range is dropped on its directory
   * entry without being touched, a block inside it still answers from its declaration, and only the at most two
   * blocks holding a bound are decompressed and filtered per row. {@code Long.MIN_VALUE}/{@code Long.MAX_VALUE}
   * ask for the whole series and take exactly the path they took before the bounds existed.
   *
   * @param schemaColumnIndex the column's index in the full schema, timestamp column included
   * @param nonTsColumnIndex  the same column's index among the NON-timestamp columns, which is how a projection is
   *                          spelled on every read path
   * @param fromTs            lower bound, inclusive
   * @param toTs              upper bound, inclusive
   * @param out               receives the values; a {@code null} is never added, and the sealed layer never
   *                          produces one for a {@code STRING} TAG because {@link #compressColumn} writes a null
   *                          tag as the empty string
   * @param metrics           optional counters, may be {@code null}. A block answered from its directory entry is
   *                          counted as a SKIPPED block, because it is not decompressed; a block that had to be
   *                          read counts as a slow-path block plus its rows
   * @param account           checked block by block, may be {@code null}
   * @param kept              where the values added to {@code out} are charged, may be {@code null}
   */
  void collectDistinctTagValues(final int schemaColumnIndex, final int nonTsColumnIndex, final long fromTs,
      final long toTs, final Set<String> out, final AggregationMetrics metrics, final TimeSeriesReadBounds.Account account,
      final TimeSeriesReadBounds.Account kept) throws IOException {
    directoryLock.readLock().lock();
    try {
      final boolean declarationIsExact = declaredDistinctValuesAreExact(columns.get(schemaColumnIndex));
      final int tsColIdx = findTimestampColumnIndex();
      final int[] projection = { nonTsColumnIndex };

      for (final BlockEntry entry : blockDirectory) {
        if (account != null)
          account.check();
        // Outside the range entirely: the directory entry alone settles it, so the block is neither read nor
        // declared from (issue #7709).
        if (entry.maxTimestamp < fromTs || entry.minTimestamp > toTs) {
          if (metrics != null)
            metrics.addSkippedBlock();
          continue;
        }

        // A block WHOLLY inside the range still answers from its declaration, because the declaration is the set
        // of the rows it holds and the range holds all of them. A block STRADDLING a bound cannot: the declaration
        // says nothing about which of its rows carry which value, and there are at most two such blocks per
        // request - the one holding `fromTs` and the one holding `toTs`.
        final boolean whollyInsideRange = entry.minTimestamp >= fromTs && entry.maxTimestamp <= toTs;
        final String[] declared = whollyInsideRange && declarationIsExact && entry.tagDistinctValues != null
            && schemaColumnIndex < entry.tagDistinctValues.length ? entry.tagDistinctValues[schemaColumnIndex] : null;

        if (declared != null) {
          // The whole point of issue #7660: O(cardinality) off the directory entry, with no file read and no decode.
          for (final String value : declared)
            TimeSeriesShard.addDistinct(value, out, kept);
          if (metrics != null)
            metrics.addSkippedBlock();
          continue;
        }

        // No usable declaration - a block written before the tag metadata section existed, a TAG column whose
        // boxing the declaration cannot reproduce, or a block straddling a range bound. Read that one column of
        // that one block, nothing more, plus the timestamps when a row-level bound has to be applied.
        final Object[][] decompressed = decompressColumns(entry, projection, tsColIdx);
        if (decompressed.length == 0)
          continue;
        final int rowCount = decompressed[0].length;

        // A block's rows are in ascending timestamp order, so the range clips to a contiguous slice found by
        // binary search - the same lowerBound/upperBound the aggregation path clips with - rather than by testing
        // every row. A block wholly inside the range needs no timestamps decoded at all.
        int from = 0;
        int to = rowCount;
        if (!whollyInsideRange) {
          final long[] timestamps = decompressTimestamps(entry, tsColIdx);
          final int decoded = Math.min(rowCount, timestamps.length);
          from = lowerBound(timestamps, 0, decoded, fromTs);
          to = upperBound(timestamps, 0, decoded, toTs);
        }

        for (int i = from; i < to; i++) {
          final Object value = decompressed[0][i];
          if (value != null)
            TimeSeriesShard.addDistinct(value.toString(), out, kept);
        }
        if (metrics != null) {
          metrics.addSlowPathBlock();
          // The whole column was decoded, whatever the range then kept, so that is what is counted.
          metrics.addMaterializedRows(rowCount);
        }
      }
    } finally {
      directoryLock.readLock().unlock();
    }
  }

  /**
   * Whether {@link BlockEntry#tagDistinctValues} for this column holds the values a SCAN of the block produces,
   * so a declared value may be handed back in place of the value the scan would have decoded.
   * <p>
   * True only for a {@code STRING} TAG column stored with {@code DICTIONARY}. The declaration is always TEXT -
   * every writer builds it with {@link TimeSeriesNaN#dictionaryText} - while {@link #decompressColumns} puts
   * a dictionary entry through {@link ColumnDefinition#boxString} and a {@code SIMPLE8B} one through
   * {@link ColumnDefinition#boxRaw}, either of which can hand back something a string is not. For a
   * {@code STRING} column {@code boxString} returns its argument unchanged, and only there are the two the same.
   * A TAG column that was not given an explicit codec is always a dictionary one
   * ({@link ColumnDefinition#defaultCodecFor}), so this is the ordinary case rather than a special one.
   * <p>
   * ONE method for both readers that answer from a declaration - {@link #collectDistinctTagValues}, which unions
   * one column's declared set (issue #7660), and {@link #declaredSingleCombination}, which reads a whole
   * single-valued combination off the entry (issue #7710). They arrived on separate branches with a byte-identical
   * copy each; widening this predicate to another codec or type in only one of them would silently reintroduce
   * exactly the class of defect both issues are about (code review on PR #7730).
   */
  private static boolean declaredDistinctValuesAreExact(final ColumnDefinition column) {
    return column.getRole() == ColumnDefinition.ColumnRole.TAG && column.getDataType() == Type.STRING
        && column.getCompressionHint() == TimeSeriesCodec.DICTIONARY;
  }

  /**
   * Scans sealed blocks <em>newest-first</em> and returns at most {@code limit} rows in descending
   * timestamp order (issue #5414).
   * <p>
   * This is the read path behind last-point queries ({@code ORDER BY <ts> DESC LIMIT n},
   * {@code ts.last()}). Because blocks are stored in ascending timestamp order, walking the block
   * directory backwards lets the scan stop as soon as {@code limit} rows have been produced and no
   * older block can still hold a newer row. An unbounded last-point query therefore costs
   * O(blocks touched) instead of O(series), without any extra persisted state.
   * <p>
   * Early termination is guarded by the timestamp of the oldest row currently retained, compared with the
   * running maximum of {@code maxTimestamp} rather than with one block's own, so it stays correct when blocks
   * overlap in time, which a compaction that met late-arriving samples produces (issues #8813, #9982).
   *
   * @param fromTs        start timestamp (inclusive)
   * @param toTs          end timestamp (inclusive)
   * @param columnIndices which columns to return (null = all)
   * @param tagFilter     optional tag filter, applied at block level when possible
   * @param limit         maximum number of rows to return; {@code <= 0} means unlimited
   * @param metrics       optional block-level counters, may be {@code null}
   *
   * @return rows sorted by descending timestamp, at most {@code limit} of them
   */
  public List<Object[]> scanRangeDescending(final long fromTs, final long toTs, final int[] columnIndices,
      final TagFilter tagFilter, final int limit, final AggregationMetrics metrics) throws IOException {
    return scanRangeDescending(fromTs, toTs, columnIndices, tagFilter, limit, metrics, null);
  }

  /**
   * Same as above, with every row it holds added to {@code account} as it is read.
   *
   * @param account may be {@code null}, which charges nothing and never ends the scan
   */
  List<Object[]> scanRangeDescending(final long fromTs, final long toTs, final int[] columnIndices, final TagFilter tagFilter,
      final int limit, final AggregationMetrics metrics, final TimeSeriesReadBounds.Account account) throws IOException {
    final int need = limit > 0 ? limit : Integer.MAX_VALUE;

    directoryLock.readLock().lock();
    try {
      final List<Object[]> results = new ArrayList<>();
      final int tsColIdx = findTimestampColumnIndex();
      // The filter's own columns are read even when the projection leaves them out, and the row is narrowed
      // once it has passed (issue #7733).
      final TagProjection projection = TagProjection.of(columnIndices, tagFilter);
      final int dirSize = blockDirectory.size();
      if (dirSize == 0)
        return results;

      // Binary search: find the last block whose minTimestamp <= toTs. Everything after it starts
      // beyond the requested upper bound.
      int lo = 0, hi = dirSize - 1;
      while (lo < hi) {
        final int mid = (lo + hi + 1) >>> 1;
        if (blockDirectory.get(mid).minTimestamp > toTs)
          hi = mid - 1;
        else
          lo = mid;
      }
      final int startBlockIdx = lo;

      // The directory is ordered by minTimestamp and its blocks overlap, so maxTimestamp is NOT monotonic along it
      // and one block ending early says nothing about the blocks before it (issue #9982, the descending half of
      // #8813). Both early exits below therefore read the running maximum, which bounds every block at or before
      // an index, and a single block that falls short is only skipped.
      final long[] runningMax = runningMaxTimestamps();
      // Every block before this one ends before the requested lower bound.
      final int stopBlockIdx = firstBlockEndingAtOrAfter(runningMax, fromTs);

      // Timestamp of the oldest row retained so far: once `need` rows are held, any block whose
      // maxTimestamp is older than this cannot contribute.
      long cutoffTs = Long.MIN_VALUE;

      for (int blockIdx = startBlockIdx; blockIdx >= stopBlockIdx; blockIdx--) {
        // No block from here down can hold a row newer than the oldest one retained: the walk is over.
        if (results.size() >= need && runningMax[blockIdx] < cutoffTs)
          break;

        if (account != null)
          account.check();
        final BlockEntry entry = blockDirectory.get(blockIdx);

        if (entry.maxTimestamp < fromTs || entry.minTimestamp > toTs)
          continue;

        // The per-block twin of the break above: this block alone cannot contribute, but the running maximum says an
        // earlier one still can, so it is skipped rather than ending the walk
        if (results.size() >= need && entry.maxTimestamp < cutoffTs)
          continue;

        final BlockMatchResult tagMatch = tagFilter != null
            ? blockMatchesTagFilter(entry, tagFilter)
            : BlockMatchResult.FAST_PATH;
        if (tagMatch == BlockMatchResult.SKIP) {
          if (metrics != null)
            metrics.addSkippedBlock();
          continue;
        }

        final long[] ts = decompressTimestamps(entry, tsColIdx);
        final int start = lowerBound(ts, fromTs);
        final int end = upperBound(ts, toTs);
        if (start >= end)
          continue;

        if (metrics != null) {
          if (tagMatch == BlockMatchResult.SLOW_PATH)
            metrics.addSlowPathBlock();
          else
            metrics.addFastPathBlock();
        }

        // Columns stay unboxed: only the rows that survive the tag filter and make the top-N are
        // materialised, instead of boxing every value of the block (issue #5416).
        final RawColumn[] rawCols = decompressColumnsRaw(entry, projection.scanIndices(), tsColIdx);
        final int resultCols = rawCols.length + 1;

        // Rows inside a block are ascending, so walking backwards yields descending order and the
        // first `need` matches found are the newest ones in this block.
        int taken = 0;
        for (int i = end - 1; i >= start && taken < need; i--) {
          // Once `need` rows are held, a row older than the oldest of them cannot enter the answer, and the rest of
          // the block is older still. `cutoffTs` is the value from before this block, so it can only under-estimate,
          // which makes this break conservative (the mirror of the one in scanRangeAscending).
          if (results.size() >= need && ts[i] < cutoffTs)
            break;
          if (tagMatch == BlockMatchResult.SLOW_PATH && !matchesRawColumns(rawCols, i, tagFilter, projection.scanIndices()))
            continue;
          final Object[] row = new Object[resultCols];
          row[0] = ts[i];
          for (int c = 0; c < rawCols.length; c++)
            row[c + 1] = rawCols[c].valueAt(i);
          final Object[] narrowed = projection.narrow(row);
          if (account != null)
            account.add(narrowed);
          results.add(narrowed);
          taken++;
        }
        if (metrics != null)
          metrics.addMaterializedRows(taken);

        if (results.size() >= need) {
          trimToDescendingLimit(results, need, account);
          cutoffTs = (long) results.getLast()[0];
        }
      }

      trimToDescendingLimit(results, need, account);
      return results;
    } finally {
      directoryLock.readLock().unlock();
    }
  }


  /**
   * Scans sealed blocks <em>oldest-first</em> and returns at most {@code limit} rows in ascending
   * timestamp order (issue #7336).
   * <p>
   * The ascending mirror of {@link #scanRangeDescending}, and the reason it exists: a caller that wants the
   * oldest {@code n} rows of a wide range had only {@link #scanRange} and {@link #iterateRange}, both of which
   * decompress and materialise <em>every</em> matching row before the caller can drop the ones past its limit.
   * This one stops walking blocks as soon as its own limit is satisfied, so the cost is O(blocks touched)
   * rather than O(rows in range).
   * <p>
   * Block entries are ordered by ascending {@code minTimestamp}, so once {@code limit} rows are held the walk
   * can stop at the first block that starts after the newest row retained: no later block can start earlier.
   * Blocks are NOT assumed to be disjoint, which is why the retained rows are sorted and trimmed rather than
   * taken as found.
   *
   * @param fromTs        start timestamp (inclusive)
   * @param toTs          end timestamp (inclusive)
   * @param columnIndices which columns to return (null = all)
   * @param tagFilter     optional tag filter, applied at block level when possible
   * @param limit         maximum number of rows to return; {@code <= 0} means unlimited
   * @param metrics       optional block-level counters, may be {@code null}
   *
   * @return rows sorted by ascending timestamp, at most {@code limit} of them
   */
  public List<Object[]> scanRangeAscending(final long fromTs, final long toTs, final int[] columnIndices,
      final TagFilter tagFilter, final int limit, final AggregationMetrics metrics) throws IOException {
    return scanRangeAscending(fromTs, toTs, columnIndices, tagFilter, limit, metrics, null);
  }

  /**
   * Same as above, with every row it holds added to {@code account} as it is read.
   *
   * @param account may be {@code null}, which charges nothing and never ends the scan
   */
  List<Object[]> scanRangeAscending(final long fromTs, final long toTs, final int[] columnIndices, final TagFilter tagFilter,
      final int limit, final AggregationMetrics metrics, final TimeSeriesReadBounds.Account account) throws IOException {
    final int need = limit > 0 ? limit : Integer.MAX_VALUE;

    directoryLock.readLock().lock();
    try {
      final List<Object[]> results = new ArrayList<>();
      final int tsColIdx = findTimestampColumnIndex();
      // The filter's own columns are read even when the projection leaves them out, and the row is narrowed
      // once it has passed (issue #7733).
      final TagProjection projection = TagProjection.of(columnIndices, tagFilter);
      final int dirSize = blockDirectory.size();
      if (dirSize == 0)
        return results;

      // First block that can reach fromTs: everything before it ends before the requested lower bound. A plain binary
      // search on maxTimestamp is wrong here, the blocks overlap (issue #8813).
      final int startBlockIdx = firstBlockEndingAtOrAfter(fromTs);

      // Timestamp of the newest row retained so far: once `need` rows are held, any block that starts after it
      // cannot contribute and the walk stops.
      long cutoffTs = Long.MAX_VALUE;

      for (int blockIdx = startBlockIdx; blockIdx < dirSize; blockIdx++) {
        if (account != null)
          account.check();
        final BlockEntry entry = blockDirectory.get(blockIdx);

        // Early termination: blocks are ordered by ascending minTimestamp, so once a block starts after the
        // requested upper bound no later block can be in range either.
        if (entry.minTimestamp > toTs)
          break;

        if (results.size() >= need && entry.minTimestamp > cutoffTs)
          break;

        if (entry.maxTimestamp < fromTs)
          continue;

        final BlockMatchResult tagMatch = tagFilter != null
            ? blockMatchesTagFilter(entry, tagFilter)
            : BlockMatchResult.FAST_PATH;
        if (tagMatch == BlockMatchResult.SKIP) {
          if (metrics != null)
            metrics.addSkippedBlock();
          continue;
        }

        final long[] ts = decompressTimestamps(entry, tsColIdx);
        final int start = lowerBound(ts, fromTs);
        final int end = upperBound(ts, toTs);
        if (start >= end)
          continue;

        if (metrics != null) {
          if (tagMatch == BlockMatchResult.SLOW_PATH)
            metrics.addSlowPathBlock();
          else
            metrics.addFastPathBlock();
        }

        // Columns stay unboxed: only the rows that survive the tag filter and make the bottom-N are
        // materialised, instead of boxing every value of the block (same reason as issue #5416).
        final RawColumn[] rawCols = decompressColumnsRaw(entry, projection.scanIndices(), tsColIdx);
        final int resultCols = rawCols.length + 1;

        // Rows inside a block are ascending, so the first `need` matches found are the oldest ones in it.
        // `need` and not `need - results.size()`: blocks are ordered by minTimestamp but are not disjoint, so
        // this block can hold rows older than every row already retained, and the remainder would take too few.
        int taken = 0;
        for (int i = start; i < end && taken < need; i++) {
          // Once `need` rows are held, a row newer than the newest of them cannot enter the answer, and the
          // rest of the block is newer still. `cutoffTs` is the value from before this block, so it can only
          // over-estimate - rows added since are older and would lower it - which makes this break conservative.
          // It keeps a block from materialising `need` rows when a handful of its oldest already lose.
          if (results.size() >= need && ts[i] > cutoffTs)
            break;
          if (tagMatch == BlockMatchResult.SLOW_PATH && !matchesRawColumns(rawCols, i, tagFilter, projection.scanIndices()))
            continue;
          final Object[] row = new Object[resultCols];
          row[0] = ts[i];
          for (int c = 0; c < rawCols.length; c++)
            row[c + 1] = rawCols[c].valueAt(i);
          final Object[] narrowed = projection.narrow(row);
          if (account != null)
            account.add(narrowed);
          results.add(narrowed);
          taken++;
        }
        if (metrics != null)
          metrics.addMaterializedRows(taken);

        if (results.size() >= need) {
          trimToAscendingLimit(results, need, account);
          cutoffTs = (long) results.getLast()[0];
        }
      }

      trimToAscendingLimit(results, need, account);
      return results;
    } finally {
      directoryLock.readLock().unlock();
    }
  }

  /**
   * Sorts the rows by ascending timestamp and drops everything past {@code need}.
   */
  static void trimToAscendingLimit(final List<Object[]> rows, final int need) {
    trimToAscendingLimit(rows, need, null);
  }

  /** Same as above, giving back to {@code account}, which may be {@code null}, what the rows it removes were charged. */
  static void trimToAscendingLimit(final List<Object[]> rows, final int need, final TimeSeriesReadBounds.Account account) {
    rows.sort(Comparator.comparingLong(row -> (long) row[0]));
    if (account != null)
      account.drop(rows.size() - need);
    while (rows.size() > need)
      rows.removeLast();
  }

  /**
   * Sorts the rows by descending timestamp and drops everything past {@code need}.
   */
  static void trimToDescendingLimit(final List<Object[]> rows, final int need) {
    trimToDescendingLimit(rows, need, null);
  }

  /** Same as above, giving back to {@code account}, which may be {@code null}, what the rows it removes were charged. */
  static void trimToDescendingLimit(final List<Object[]> rows, final int need, final TimeSeriesReadBounds.Account account) {
    rows.sort((a, b) -> Long.compare((long) b[0], (long) a[0]));
    if (account != null)
      account.drop(rows.size() - need);
    while (rows.size() > need)
      rows.removeLast();
  }

  /**
   * Finds the first index where ts[i] >= target (lower bound).
   */
  private static int lowerBound(final long[] ts, final long target) {
    int lo = 0, hi = ts.length;
    while (lo < hi) {
      final int mid = (lo + hi) >>> 1;
      if (ts[mid] < target)
        lo = mid + 1;
      else
        hi = mid;
    }
    return lo;
  }

  /**
   * Finds the first index where ts[i] > target (upper bound).
   */
  private static int upperBound(final long[] ts, final long target) {
    int lo = 0, hi = ts.length;
    while (lo < hi) {
      final int mid = (lo + hi) >>> 1;
      if (ts[mid] <= target)
        lo = mid + 1;
      else
        hi = mid;
    }
    return lo;
  }

  private static int lowerBound(final long[] ts, final int from, final int to, final long target) {
    int lo = from, hi = to;
    while (lo < hi) {
      final int mid = (lo + hi) >>> 1;
      if (ts[mid] < target)
        lo = mid + 1;
      else
        hi = mid;
    }
    return lo;
  }

  private static int upperBound(final long[] ts, final int from, final int to, final long target) {
    int lo = from, hi = to;
    while (lo < hi) {
      final int mid = (lo + hi) >>> 1;
      if (ts[mid] <= target)
        lo = mid + 1;
      else
        hi = mid;
    }
    return lo;
  }

  /**
   * Push-down multi-column aggregation on sealed blocks.
   * Processes compressed blocks directly without creating Object[] row arrays.
   * When a block fits entirely within a single time bucket, uses block-level
   * statistics (min/max/sum/count) to skip decompression entirely.
   */
  public void aggregateMultiBlocks(final long fromTs, final long toTs,
      final List<MultiColumnAggregationRequest> requests, final long bucketIntervalMs,
      final MultiColumnAggregationResult result, final AggregationMetrics metrics,
      final TagFilter tagFilter) throws IOException {
    aggregateMultiBlocks(fromTs, toTs, requests, bucketIntervalMs, 0L, result, metrics, tagFilter);
  }

  /**
   * Same as above on a bucket grid that starts at {@code bucketOffsetMs} instead of the epoch (issue #8798); see
   * {@link TimeBucketGrid}.
   */
  public void aggregateMultiBlocks(final long fromTs, final long toTs,
      final List<MultiColumnAggregationRequest> requests, final long bucketIntervalMs, final long bucketOffsetMs,
      final MultiColumnAggregationResult result, final AggregationMetrics metrics,
      final TagFilter tagFilter) throws IOException {
    aggregateMultiBlocks(fromTs, toTs, requests, bucketIntervalMs, bucketOffsetMs, result, metrics, tagFilter, null);
  }

  /**
   * Same as above, counting only the samples that also pass {@code fieldFilter} (issue #9612).
   * <p>
   * A non-positive {@code bucketIntervalMs} is one bucket over the whole range, anchored at
   * {@link TimeSeriesEngine#singleBucketAnchor}, which is how an ungrouped aggregate ({@code SELECT count(*) ... WHERE ts
   * ...}) is answered. Every block fits that bucket, so every block wholly inside the range is answered from its
   * statistics, and only the (at most two) blocks straddling a bound of the range are decoded. That used to be the other
   * way round: the single-bucket path folded every sample of every block into the result one row at a time.
   * <p>
   * The field filter is judged on the block's statistics first. A block none of whose samples can pass is skipped, and
   * one all of whose samples pass is treated as if there were no filter, statistics included; only the blocks in between
   * decode the filtered columns, select the passing rows on the primitive arrays, and fold those.
   *
   * @param fieldFilter range predicates on numeric FIELD columns, may be {@code null}
   */
  public void aggregateMultiBlocks(final long fromTs, final long toTs,
      final List<MultiColumnAggregationRequest> requests, final long bucketIntervalMs, final long bucketOffsetMs,
      final MultiColumnAggregationResult result, final AggregationMetrics metrics,
      final TagFilter tagFilter, final FieldFilter fieldFilter) throws IOException {
    final int tsColIdx = findTimestampColumnIndex();
    final int reqCount = requests.size();

    // Pre-compute schema column indices for each request.
    //
    // MultiColumnAggregationRequest.columnIndex() is a position in the ENGINE ROW, not in the schema: this
    // layer stores a block column per SCHEMA position, so it has to map back (issue #8140). It used to read the
    // number as a schema index, which the mutable half never did, so the two halves answered different columns
    // for the same request unless the TIMESTAMP column happened to be declared first.
    final int[] schemaColIndices = new int[reqCount];
    final boolean[] isCount = new boolean[reqCount];
    for (int r = 0; r < reqCount; r++) {
      isCount[r] = requests.get(r).type() == AggregationType.COUNT;
      if (!isCount[r])
        schemaColIndices[r] = findAggregationSchemaIndex(requests.get(r).columnIndex());
      else
        // COUNT counts rows without resolving a column, so it needs no schema index - and must not be given
        // one, since its columnIndex names nothing.
        schemaColIndices[r] = -1;
    }

    final double[] rowValues = new double[reqCount];
    final long[] rowCounts = new long[reqCount];
    // Per request, whether the result keeps it exact (issues #9718, #9720): an integral column's MIN/MAX/SUM/AVG, answered from
    // the block's exact statistics or folded from its values as longs, never through a double
    final boolean[] exact = exactFlags(result, reqCount);
    final long[] exactValues = new long[reqCount];
    final long[] exactHigh = new long[reqCount];
    final long[] exactOut = new long[2];
    // Per schema column, the count of real samples in the segment the vectorized path is on (-1 = not yet counted).
    final long[] presentBySchemaCol = new long[columns.size()];

    // Pre-allocate decode buffers reused across all blocks in this call
    final long[] reusableTsBuf = new long[MAX_BLOCK_SIZE];
    final double[] reusableValBuf = new double[MAX_BLOCK_SIZE];
    // The rows of a block that pass a row-level filter, allocated by the first block that needs one: a tag filter alone usually
    // meets only homogeneous blocks, which need none. Local to the call, like every buffer here: shards run this method
    // concurrently on the same store type, so none of them may become a field
    int[] selected = null;
    final List<FieldFilter.Condition> fieldConditions = fieldFilter != null ? fieldFilter.getConditions() : null;

    final boolean bucketed = bucketIntervalMs > 0;
    final long singleBucketTs = TimeSeriesEngine.singleBucketAnchor(fromTs);
    final TimeSeriesReadBounds.Account account = result.getReadAccount();

    // Hold the read lock for the entire scan including file I/O to prevent stale offsets
    // after atomic file replacement by concurrent writers (truncate/downsample).
    directoryLock.readLock().lock();
    try {
      for (final BlockEntry entry : blockDirectory) {
        if (account != null)
          account.check();
        if (result.isOverBucketCeiling())
          // The answer already carries more buckets than the caller will accept, so every remaining block is
          // work whose only possible outcome is a refusal (issue #7724). Asked once per block rather than once
          // per row, which bounds the overshoot to the block in hand and costs one comparison per block.
          break;

        if (entry.maxTimestamp < fromTs || entry.minTimestamp > toTs) {
          if (metrics != null)
            metrics.addSkippedBlock();
          continue;
        }

        // Block-level tag filter: SKIP blocks that cannot contain matching rows
        final BlockMatchResult tagMatch = tagFilter != null
            ? blockMatchesTagFilter(entry, tagFilter)
            : BlockMatchResult.FAST_PATH;
        // Block-level field filter (issue #9612): the block's min/max of each filtered column decide it the same way
        final FieldFilter.BlockMatch fieldMatch = fieldFilter != null ? blockMatchesFieldFilter(entry, fieldFilter) : FieldFilter.BlockMatch.ALL;
        if (tagMatch == BlockMatchResult.SKIP || fieldMatch == FieldFilter.BlockMatch.NONE) {
          if (metrics != null)
            metrics.addSkippedBlock();
          continue;
        }

        // Check if entire block falls within a single time bucket and is fully inside the query range
        // FAST_PATH: block is homogeneous for the filtered tag, so block-level stats are valid; ALL: every sample of it
        // passes the field filter, so they are valid for the filtered answer too
        //
        // A legacy block (written before issue #7089) whose column summed over a NaN sample declares neither a
        // usable sum nor a count of its real samples, so every request over that column but COUNT has to come
        // from the values: SUM/AVG for the value itself, MIN/MAX for the count recorded next to it.
        if (tagMatch == BlockMatchResult.FAST_PATH && fieldMatch == FieldFilter.BlockMatch.ALL
            && entry.minTimestamp >= fromTs && entry.maxTimestamp <= toTs && !needsValues(entry, requests, schemaColIndices, exact)) {
          // Without a bucket interval the whole range is one bucket, which every block fits (issue #9612)
          final long blockMinBucket = bucketed ? TimeBucketGrid.bucketStart(entry.minTimestamp, bucketIntervalMs, bucketOffsetMs) : singleBucketTs;
          if (!bucketed || blockMinBucket == TimeBucketGrid.bucketStart(entry.maxTimestamp, bucketIntervalMs, bucketOffsetMs)) {
            // FAST PATH: use block-level stats directly — no decompression needed
            if (metrics != null)
              metrics.addFastPathBlock();
            for (int r = 0; r < reqCount; r++) {
              if (isCount[r]) {
                rowValues[r] = entry.sampleCount;
                rowCounts[r] = entry.sampleCount;
              } else {
                final int sci = schemaColIndices[r];
                rowValues[r] = switch (requests.get(r).type()) {
                  case MIN -> entry.columnMins[sci];
                  case MAX -> entry.columnMaxs[sci];
                  case SUM, AVG -> entry.columnSums[sci];
                  case COUNT -> entry.sampleCount;
                };
                // The samples that CONTRIBUTED: the real ones, which is what AVG divides by (issue #7089).
                rowCounts[r] = entry.columnCounts[sci];
                if (exact[r])
                  blockExactStat(entry, sci, requests.get(r).type(), exactValues, exactHigh, r);
              }
            }
            result.accumulateBlockStats(blockMinBucket, rowValues, rowCounts, exactValues, exactHigh);
            continue;
          }
        }

        // SLOW PATH: decompress and iterate (blocks straddling a bound of the range or several buckets, or needing a row filter)
        if (metrics != null)
          metrics.addSlowPathBlock();

        // Coalesced I/O: read all column data in one pread call
        long t0 = metrics != null ? System.nanoTime() : 0;
        final byte[] blockData = readBlockData(entry);
        if (metrics != null)
          metrics.addIo(System.nanoTime() - t0);

        // Decode timestamps into reusable buffer
        t0 = metrics != null ? System.nanoTime() : 0;
        final int tsCount = DeltaOfDeltaCodec.decode(
            sliceColumn(blockData, entry, tsColIdx), reusableTsBuf);
        if (metrics != null)
          metrics.addDecompTs(System.nanoTime() - t0);

        // Decompress only the columns needed by the requests (deduplicated)
        // Use reusable buffer for the first column; allocate for additional distinct columns. An exact request reads its column
        // as longs, nulls included (issues #9720, #9721)
        final double[][] decompressedCols = new double[columns.size()][];
        final IntegralColumn[] integralCols = new IntegralColumn[columns.size()];
        boolean reusableValBufferUsed = false;
        for (int r = 0; r < reqCount; r++) {
          if (exact[r]) {
            if (integralCols[schemaColIndices[r]] == null) {
              t0 = metrics != null ? System.nanoTime() : 0;
              integralCols[schemaColIndices[r]] = IntegralColumn.decode(sliceColumn(blockData, entry, schemaColIndices[r]));
              if (metrics != null)
                metrics.addDecompVal(System.nanoTime() - t0);
            }
          } else if (!isCount[r] && decompressedCols[schemaColIndices[r]] == null) {
            t0 = metrics != null ? System.nanoTime() : 0;
            final byte[] colBytes = sliceColumn(blockData, entry, schemaColIndices[r]);
            final ColumnDefinition col = columns.get(schemaColIndices[r]);
            if (!reusableValBufferUsed && col.getCompressionHint() == TimeSeriesCodec.GORILLA_XOR) {
              // Decode into reusable buffer (only safe for one column at a time)
              GorillaXORCodec.decode(colBytes, reusableValBuf);
              decompressedCols[schemaColIndices[r]] = reusableValBuf;
              reusableValBufferUsed = true;
            } else {
              decompressedCols[schemaColIndices[r]] = decompressDoubleColumnFromBytes(colBytes, schemaColIndices[r]);
            }
            if (metrics != null)
              metrics.addDecompVal(System.nanoTime() - t0);
          }
        }

        // Use tsCount (not array length) since reusableTsBuf may be larger than actual data
        final long[] timestamps = reusableTsBuf;

        // Aggregate using segment-based vectorized accumulation
        t0 = metrics != null ? System.nanoTime() : 0;

        // Clip to query range using binary search on sorted timestamps
        final int rangeStart = lowerBound(timestamps, 0, tsCount, fromTs);
        final int rangeEnd = upperBound(timestamps, 0, tsCount, toTs);

        final boolean needRowTagFilter = tagFilter != null && tagMatch == BlockMatchResult.SLOW_PATH;
        final boolean needRowFieldFilter = fieldMatch == FieldFilter.BlockMatch.SOME;
        if (needRowTagFilter || needRowFieldFilter) {
          // Row-level filtering: the passing rows are selected first, on the primitive columns, and only those are folded
          if (selected == null)
            selected = new int[MAX_BLOCK_SIZE];
          int count;
          if (needRowFieldFilter)
            count = FieldFilter.select(fieldConditions, fieldFilterColumns(entry, fieldConditions, decompressedCols), rangeStart,
                rangeEnd, selected);
          else {
            count = 0;
            for (int i = rangeStart; i < rangeEnd; i++)
              selected[count++] = i;
          }
          if (needRowTagFilter && count > 0) {
            // Mixed-tag block: decompress the tag columns the filter reads and keep the rows that match them
            final boolean[] tagRowMatches = tagFilterRowMatches(blockData, entry, tagFilter, tsCount);
            int kept = 0;
            for (int s = 0; s < count; s++)
              if (tagRowMatches[selected[s]])
                selected[kept++] = selected[s];
            count = kept;
          }
          accumulateSelectedRows(selected, count, timestamps, decompressedCols, integralCols, schemaColIndices, isCount, exact, requests,
              bucketIntervalMs, bucketOffsetMs, singleBucketTs, result);
        } else {
          // Vectorized path: find contiguous segments within each bucket and use SIMD ops. Without a bucket interval the
          // whole clipped range is one segment of the single bucket (issue #9612)
          final TimeSeriesVectorOps ops = TimeSeriesVectorOpsProvider.getInstance();

          int segStart = rangeStart;
          while (segStart < rangeEnd) {
            final long bucketTs;
            int segEnd;
            if (bucketed) {
              bucketTs = TimeBucketGrid.bucketStart(timestamps[segStart], bucketIntervalMs, bucketOffsetMs);
              final long nextBucketTs = bucketTs + bucketIntervalMs;

              // Find end of this bucket's segment
              segEnd = segStart + 1;
              while (segEnd < rangeEnd && timestamps[segEnd] < nextBucketTs)
                segEnd++;
            } else {
              bucketTs = singleBucketTs;
              segEnd = rangeEnd;
            }

            final int segLen = segEnd - segStart;

            // Accumulate each request using vectorized ops on the segment. The count recorded with each value
            // is of the samples that CONTRIBUTED to it, which under the NaN policy are the real ones (issue
            // #7089) - the same count the per-row and the block-statistics paths record, so a result does not
            // depend on how blocks happen to align with buckets. Two requests over the same column share one
            // pass to count them.
            Arrays.fill(presentBySchemaCol, -1);
            for (int r = 0; r < reqCount; r++) {
              if (account != null)
                account.tick(segLen);
              if (isCount[r]) {
                result.accumulateSingleStat(bucketTs, r, segLen, segLen);
              } else if (exact[r]) {
                final long present = exactStat(integralCols[schemaColIndices[r]], null, segStart, segEnd, requests.get(r).type(), exactOut);
                result.accumulateSingleStat(bucketTs, r, 0.0, present, exactOut[0], exactOut[1]);
              } else {
                final int sci = schemaColIndices[r];
                final double[] colData = decompressedCols[sci];
                final double val = switch (requests.get(r).type()) {
                  case SUM, AVG -> ops.sum(colData, segStart, segLen);
                  case MIN -> ops.min(colData, segStart, segLen);
                  case MAX -> ops.max(colData, segStart, segLen);
                  case COUNT -> segLen;
                };
                if (presentBySchemaCol[sci] < 0)
                  presentBySchemaCol[sci] = ops.countPresent(colData, segStart, segLen);
                result.accumulateSingleStat(bucketTs, r, val, presentBySchemaCol[sci]);
              }
            }

            segStart = segEnd;
          }
        }
        if (metrics != null)
          metrics.addAccum(System.nanoTime() - t0);
      }
    } finally {
      directoryLock.readLock().unlock();
    }
  }

  /**
   * Folds the rows {@code selected[0..count)} - ascending row indices of one block - into {@code result}, bucket by bucket
   * (issue #9612). The rows of one bucket are accumulated into primitives and handed to the result once per request, so a
   * filtered block costs one result update per bucket rather than one per row, and records the same values and counts the
   * per-row path does: a COUNT counts the rows, every other request folds the real samples under the NaN policy of
   * {@link TimeSeriesNaN}.
   */
  private static void accumulateSelectedRows(final int[] selected, final int count, final long[] timestamps, final double[][] columnsBySchema,
      final IntegralColumn[] integralBySchema, final int[] schemaColIndices, final boolean[] isCount, final boolean[] exact,
      final List<MultiColumnAggregationRequest> requests, final long bucketIntervalMs, final long bucketOffsetMs, final long singleBucketTs,
      final MultiColumnAggregationResult result) {
    final int reqCount = requests.size();
    final TimeSeriesReadBounds.Account account = result.getReadAccount();
    final long[] exactOut = new long[2];
    int segStart = 0;
    while (segStart < count) {
      final long bucketTs;
      int segEnd;
      if (bucketIntervalMs > 0) {
        bucketTs = TimeBucketGrid.bucketStart(timestamps[selected[segStart]], bucketIntervalMs, bucketOffsetMs);
        final long nextBucketTs = bucketTs + bucketIntervalMs;
        segEnd = segStart + 1;
        while (segEnd < count && timestamps[selected[segEnd]] < nextBucketTs)
          segEnd++;
      } else {
        bucketTs = singleBucketTs;
        segEnd = count;
      }

      for (int r = 0; r < reqCount; r++) {
        if (account != null)
          account.tick(segEnd - segStart);
        if (isCount[r]) {
          result.accumulateSingleStat(bucketTs, r, segEnd - segStart, segEnd - segStart);
          continue;
        }
        if (exact[r]) {
          final long present = exactStat(integralBySchema[schemaColIndices[r]], selected, segStart, segEnd, requests.get(r).type(), exactOut);
          result.accumulateSingleStat(bucketTs, r, 0.0, present, exactOut[0], exactOut[1]);
          continue;
        }
        final double[] values = columnsBySchema[schemaColIndices[r]];
        double accumulator = TimeSeriesNaN.ABSENT;
        long present = 0;
        switch (requests.get(r).type()) {
        case MIN -> {
          for (int s = segStart; s < segEnd; s++) {
            final double v = values[selected[s]];
            accumulator = TimeSeriesNaN.min(accumulator, v);
            present = TimeSeriesNaN.countIfPresent(present, v);
          }
        }
        case MAX -> {
          for (int s = segStart; s < segEnd; s++) {
            final double v = values[selected[s]];
            accumulator = TimeSeriesNaN.max(accumulator, v);
            present = TimeSeriesNaN.countIfPresent(present, v);
          }
        }
        default -> {
          for (int s = segStart; s < segEnd; s++) {
            final double v = values[selected[s]];
            accumulator = TimeSeriesNaN.sum(accumulator, present, v);
            present = TimeSeriesNaN.countIfPresent(present, v);
          }
        }
        }
        result.accumulateSingleStat(bucketTs, r, accumulator, present);
      }
      segStart = segEnd;
    }
  }

  /**
   * Per request, whether {@code result} keeps it exact (see {@link MultiColumnAggregationResult}).
   */
  private static boolean[] exactFlags(final MultiColumnAggregationResult result, final int reqCount) {
    final boolean[] exact = new boolean[reqCount];
    for (int r = 0; r < reqCount; r++)
      exact[r] = result.isExact(r);
    return exact;
  }

  /**
   * The exact statistic an exact request reads off a block's header (issue #9720): the extreme for a MIN/MAX, the two words of
   * the total for a SUM/AVG, written into {@code values[r]} and {@code high[r]}.
   */
  private static void blockExactStat(final BlockEntry entry, final int schemaCol, final AggregationType type, final long[] values,
      final long[] high, final int r) {
    switch (type) {
    case MIN -> {
      values[r] = entry.exactMins[schemaCol];
      high[r] = 0L;
    }
    case MAX -> {
      values[r] = entry.exactMaxs[schemaCol];
      high[r] = 0L;
    }
    default -> {
      values[r] = entry.exactSumsLo[schemaCol];
      high[r] = entry.exactSumsHi[schemaCol];
    }
    }
  }

  /**
   * Folds rows {@code [from, to)} of an integral column - or, with {@code selected}, the rows {@code selected[from..to)} - for
   * one exact request (issues #9718, #9720): the extreme for a MIN/MAX into {@code out[0]}, the 128-bit total for a SUM/AVG into
   * {@code out[0]} and {@code out[1]}. A sample with no value (issue #9721) is skipped.
   *
   * @return how many samples carried a value, i.e. contributed
   */
  private static long exactStat(final IntegralColumn column, final int[] selected, final int from, final int to, final AggregationType type,
      final long[] out) {
    final long[] values = column.values;
    long count = 0;
    out[0] = 0L;
    out[1] = 0L;
    if (type == AggregationType.MIN || type == AggregationType.MAX) {
      final boolean min = type == AggregationType.MIN;
      long extreme = 0L;
      for (int k = from; k < to; k++) {
        final int i = selected != null ? selected[k] : k;
        if (column.isNull(i))
          continue;
        final long v = values[i];
        if (count++ == 0 || (min ? v < extreme : v > extreme))
          extreme = v;
      }
      out[0] = extreme;
      return count;
    }
    for (int k = from; k < to; k++) {
      final int i = selected != null ? selected[k] : k;
      if (column.isNull(i))
        continue;
      ExactLongSum.add(out, 0, values[i]);
      count++;
    }
    return count;
  }

  /**
   * What a block's statistics prove about {@code fieldFilter} (issue #9612): {@code NONE} when one condition cannot be met
   * by any of its samples, {@code ALL} when every condition is met by all of them, {@code SOME} otherwise.
   */
  FieldFilter.BlockMatch blockMatchesFieldFilter(final BlockEntry entry, final FieldFilter fieldFilter) {
    FieldFilter.BlockMatch match = FieldFilter.BlockMatch.ALL;
    for (final FieldFilter.Condition condition : fieldFilter.getConditions()) {
      final int schemaIdx = findNonTsColumnSchemaIndex(condition.columnIndex());
      // An integral condition over exact statistics compares longs (issue #9720); otherwise the doubles, conservatively
      final FieldFilter.BlockMatch one = condition.integral() && entry.exactStats[schemaIdx]
          ? FieldFilter.blockMatchExact(condition, entry.exactMins[schemaIdx], entry.exactMaxs[schemaIdx], entry.columnCounts[schemaIdx],
          entry.sampleCount)
          : FieldFilter.blockMatch(condition, entry.columnMins[schemaIdx], entry.columnMaxs[schemaIdx], entry.columnCounts[schemaIdx],
              entry.sampleCount);
      if (one == FieldFilter.BlockMatch.NONE)
        return one;
      if (one == FieldFilter.BlockMatch.SOME)
        match = one;
    }
    return match;
  }

  /**
   * The decoded values of the columns {@code conditions} read, one per condition: a {@code long[]} for an integral condition,
   * a {@code double[]} otherwise. A floating-point column the requests already decoded is reused; every other one goes
   * through the decoded-column cache, as the row walk's do, so a repeated windowed query decodes it once.
   */
  private Object[] fieldFilterColumns(final BlockEntry entry, final List<FieldFilter.Condition> conditions,
      final double[][] decodedBySchema) throws IOException {
    final Object[] values = new Object[conditions.size()];
    for (int c = 0; c < values.length; c++) {
      final FieldFilter.Condition condition = conditions.get(c);
      final int schemaIdx = findNonTsColumnSchemaIndex(condition.columnIndex());
      values[c] = !condition.integral() && decodedBySchema[schemaIdx] != null ? decodedBySchema[schemaIdx] : rawColumnValues(entry, schemaIdx);
    }
    return values;
  }

  /**
   * {@link #aggregateMultiBlocks} grouped by the values of one or more TAG columns (issue #9489): each group gets the
   * result {@link #aggregateMultiBlocks} would have given for the samples of that tag combination alone.
   * <p>
   * A block is read ONCE however many groups it holds. When its directory entry declares a single value for every
   * grouping column the whole block is one group and, if it also sits inside one time bucket, it is answered from its
   * statistics without being decompressed. Otherwise (the usual shape: a compaction orders samples by time, so a block
   * interleaves every series) the timestamps, the value columns and the grouping columns are decoded once and each row
   * is routed to its group through the small dictionary index of the grouping column, with no string hashed per row.
   *
   * @param groupColumns the grouping columns, as NON-timestamp column indices; every one must be a dictionary-coded TAG
   */
  public void aggregateGroupedBlocks(final long fromTs, final long toTs, final List<MultiColumnAggregationRequest> requests,
      final long bucketIntervalMs, final long bucketOffsetMs, final int[] groupColumns, final GroupedAggregationResult result,
      final AggregationMetrics metrics, final TagFilter tagFilter) throws IOException {
    aggregateGroupedBlocks(fromTs, toTs, requests, bucketIntervalMs, bucketOffsetMs, groupColumns, result, metrics, tagFilter, null);
  }

  /**
   * Same as above, counting only the samples that also pass {@code fieldFilter} (issue #9612), which is judged on the block
   * statistics first exactly as {@link #aggregateMultiBlocks} judges it. A single-group block wholly inside the range is
   * answered from its statistics without a bucket interval too: the whole range is then one bucket, which it fits.
   *
   * @param fieldFilter range predicates on numeric FIELD columns, may be {@code null}
   */
  public void aggregateGroupedBlocks(final long fromTs, final long toTs, final List<MultiColumnAggregationRequest> requests,
      final long bucketIntervalMs, final long bucketOffsetMs, final int[] groupColumns, final GroupedAggregationResult result,
      final AggregationMetrics metrics, final TagFilter tagFilter, final FieldFilter fieldFilter) throws IOException {
    final int tsColIdx = findTimestampColumnIndex();
    final int reqCount = requests.size();
    final int groupCount = groupColumns.length;

    final int[] schemaColIndices = new int[reqCount];
    final boolean[] isCount = new boolean[reqCount];
    for (int r = 0; r < reqCount; r++) {
      isCount[r] = requests.get(r).type() == AggregationType.COUNT;
      schemaColIndices[r] = isCount[r] ? -1 : findAggregationSchemaIndex(requests.get(r).columnIndex());
    }

    final int[] groupSchema = new int[groupCount];
    final boolean[] declarationExact = new boolean[groupCount];
    for (int g = 0; g < groupCount; g++) {
      groupSchema[g] = findNonTsColumnSchemaIndex(groupColumns[g]);
      final ColumnDefinition column = columns.get(groupSchema[g]);
      if (column.getRole() != ColumnDefinition.ColumnRole.TAG || column.getCompressionHint() != TimeSeriesCodec.DICTIONARY)
        throw new IllegalArgumentException("Column '" + column.getName() + "' cannot be grouped by: only a dictionary-coded TAG can");
      declarationExact[g] = declaredDistinctValuesAreExact(column);
    }

    final double[] rowValues = new double[reqCount];
    final long[] rowCounts = new long[reqCount];
    // Exact requests (issues #9718, #9720), as in aggregateMultiBlocks; every group's result is built with the same flags
    final boolean[] exact = result.exactFlags(reqCount);
    final long[] exactValues = new long[reqCount];
    final long[] exactHigh = new long[reqCount];
    final long[] rowLongs = new long[reqCount];
    final double[][] decompressedCols = new double[columns.size()][];
    final IntegralColumn[] integralCols = new IntegralColumn[columns.size()];
    // Reused by every block of the scan: groupFor only reads the tuple it is given and copies it when the group is new
    final String[] wholeBlockGroup = new String[groupCount];
    final String[][] dictionaries = new String[groupCount][];
    final PackedGroupMap byPackedIndex = groupCount > 1 ? new PackedGroupMap() : null;
    final int[][] groupIds = new int[groupCount][MAX_BLOCK_SIZE];
    final long[] reusableTsBuf = new long[MAX_BLOCK_SIZE];
    final long singleBucketTs = TimeSeriesEngine.singleBucketAnchor(fromTs);
    final List<FieldFilter.Condition> fieldConditions = fieldFilter != null ? fieldFilter.getConditions() : null;
    int[] selected = null;
    final TimeSeriesReadBounds.Account account = result.getReadAccount();

    directoryLock.readLock().lock();
    try {
      for (final BlockEntry entry : blockDirectory) {
        if (account != null)
          account.check();
        if (result.isOverBucketCeiling())
          break;

        if (entry.maxTimestamp < fromTs || entry.minTimestamp > toTs) {
          if (metrics != null)
            metrics.addSkippedBlock();
          continue;
        }

        final BlockMatchResult tagMatch = tagFilter != null ? blockMatchesTagFilter(entry, tagFilter) : BlockMatchResult.FAST_PATH;
        final FieldFilter.BlockMatch fieldMatch = fieldFilter != null ? blockMatchesFieldFilter(entry, fieldFilter) : FieldFilter.BlockMatch.ALL;
        if (tagMatch == BlockMatchResult.SKIP || fieldMatch == FieldFilter.BlockMatch.NONE) {
          if (metrics != null)
            metrics.addSkippedBlock();
          continue;
        }

        // The whole block is ONE group when its entry declares exactly one value for every grouping column
        boolean singleGroup = entry.tagDistinctValues != null;
        for (int g = 0; singleGroup && g < groupCount; g++) {
          final String[] declared = declarationExact[g] && groupSchema[g] < entry.tagDistinctValues.length
              ? entry.tagDistinctValues[groupSchema[g]] : null;
          singleGroup = declared != null && declared.length == 1;
          if (singleGroup)
            wholeBlockGroup[g] = declared[0];
        }

        if (singleGroup && tagMatch == BlockMatchResult.FAST_PATH && fieldMatch == FieldFilter.BlockMatch.ALL
            && entry.minTimestamp >= fromTs && entry.maxTimestamp <= toTs && !needsValues(entry, requests, schemaColIndices, exact)) {
          final long blockMinBucket = bucketIntervalMs > 0 ? TimeBucketGrid.bucketStart(entry.minTimestamp, bucketIntervalMs, bucketOffsetMs) : singleBucketTs;
          if (bucketIntervalMs <= 0 || blockMinBucket == TimeBucketGrid.bucketStart(entry.maxTimestamp, bucketIntervalMs, bucketOffsetMs)) {
            if (metrics != null)
              metrics.addFastPathBlock();
            for (int r = 0; r < reqCount; r++) {
              if (isCount[r]) {
                rowValues[r] = entry.sampleCount;
                rowCounts[r] = entry.sampleCount;
              } else {
                final int sci = schemaColIndices[r];
                rowValues[r] = switch (requests.get(r).type()) {
                  case MIN -> entry.columnMins[sci];
                  case MAX -> entry.columnMaxs[sci];
                  case SUM, AVG -> entry.columnSums[sci];
                  case COUNT -> entry.sampleCount;
                };
                rowCounts[r] = entry.columnCounts[sci];
                if (exact[r])
                  blockExactStat(entry, sci, requests.get(r).type(), exactValues, exactHigh, r);
              }
            }
            result.groupFor(wholeBlockGroup).accumulateBlockStats(blockMinBucket, rowValues, rowCounts, exactValues, exactHigh);
            continue;
          }
        }

        if (metrics != null)
          metrics.addSlowPathBlock();

        long t0 = metrics != null ? System.nanoTime() : 0;
        final byte[] blockData = readBlockData(entry);
        if (metrics != null)
          metrics.addIo(System.nanoTime() - t0);

        t0 = metrics != null ? System.nanoTime() : 0;
        final int tsCount = DeltaOfDeltaCodec.decode(sliceColumn(blockData, entry, tsColIdx), reusableTsBuf);
        if (metrics != null)
          metrics.addDecompTs(System.nanoTime() - t0);

        Arrays.fill(decompressedCols, null);
        Arrays.fill(integralCols, null);
        for (int r = 0; r < reqCount; r++)
          if (exact[r]) {
            if (integralCols[schemaColIndices[r]] == null)
              integralCols[schemaColIndices[r]] = IntegralColumn.decode(sliceColumn(blockData, entry, schemaColIndices[r]));
          } else if (!isCount[r] && decompressedCols[schemaColIndices[r]] == null) {
            t0 = metrics != null ? System.nanoTime() : 0;
            decompressedCols[schemaColIndices[r]] = decompressDoubleColumnFromBytes(
                sliceColumn(blockData, entry, schemaColIndices[r]), schemaColIndices[r]);
            if (metrics != null)
              metrics.addDecompVal(System.nanoTime() - t0);
          }

        t0 = metrics != null ? System.nanoTime() : 0;
        for (int g = 0; g < groupCount; g++) {
          final byte[] encoded = sliceColumn(blockData, entry, groupSchema[g]);
          if (DictionaryCodec.valueCount(encoded) != tsCount)
            throw new IOException("Sealed block at offset " + entry.blockStartOffset + " has " + tsCount + " timestamp(s) but column '"
                + columns.get(groupSchema[g]).getName() + "' holds a different number of values");
          dictionaries[g] = DictionaryCodec.decodeIndexed(encoded, groupIds[g]);
          // The packed key below gives each dictionary index 16 bits. The format cannot hold more, so this only turns a damaged block into an error
          if (dictionaries[g].length > 0xFFFF)
            throw new IOException("Sealed block at offset " + entry.blockStartOffset + " has a dictionary of " + dictionaries[g].length
                + " entries for column '" + columns.get(groupSchema[g]).getName() + "'");
        }
        if (metrics != null)
          metrics.addDecompVal(System.nanoTime() - t0);

        final boolean needRowTagFilter = tagFilter != null && tagMatch == BlockMatchResult.SLOW_PATH;
        final boolean[] tagRowMatches = needRowTagFilter ? tagFilterRowMatches(blockData, entry, tagFilter, tsCount) : null;

        t0 = metrics != null ? System.nanoTime() : 0;
        final int rangeStart = lowerBound(reusableTsBuf, 0, tsCount, fromTs);
        final int rangeEnd = upperBound(reusableTsBuf, 0, tsCount, toTs);

        // The rows the field filter keeps, selected on the primitive columns before any row is routed to its group
        int selectedCount = 0;
        if (fieldMatch == FieldFilter.BlockMatch.SOME) {
          if (selected == null)
            selected = new int[MAX_BLOCK_SIZE];
          selectedCount = FieldFilter.select(fieldConditions, fieldFilterColumns(entry, fieldConditions, decompressedCols), rangeStart,
              rangeEnd, selected);
        }
        final boolean rowFieldFilter = fieldMatch == FieldFilter.BlockMatch.SOME;

        // The group of each dictionary value, resolved the first time a row carries it. One grouping column: an array
        // indexed by the dictionary index. Several: a map keyed by the indices packed 16 bits apiece (a dictionary
        // holds at most 65535 entries), which is why the engine groups by at most four columns.
        final MultiColumnAggregationResult[] byIndex = groupCount == 1 ? new MultiColumnAggregationResult[dictionaries[0].length] : null;
        if (byPackedIndex != null)
          byPackedIndex.clear();
        final int rowCount = rowFieldFilter ? selectedCount : rangeEnd - rangeStart;
        // The bucket of the last row routed, as [windowStart, windowEnd): the rows of a block are in time order, so the next
        // one is in it far more often than not and the division that finds a bucket is skipped. Empty at first.
        long windowStart = 0;
        long windowEnd = 0;
        for (int k = 0; k < rowCount; k++) {
          final int i = rowFieldFilter ? selected[k] : rangeStart + k;
          if (needRowTagFilter && !tagRowMatches[i])
            continue;
          if (account != null)
            account.tick(reqCount);

          MultiColumnAggregationResult group;
          if (groupCount == 1) {
            final int id = groupIds[0][i];
            group = byIndex[id];
            if (group == null)
              group = byIndex[id] = result.groupFor(new String[] { dictionaries[0][id] });
          } else {
            long packed = 0;
            for (int g = 0; g < groupCount; g++)
              packed = (packed << 16) | groupIds[g][i];
            group = byPackedIndex.get(packed);
            if (group == null) {
              final String[] values = new String[groupCount];
              for (int g = 0; g < groupCount; g++)
                values[g] = dictionaries[g][groupIds[g][i]];
              group = result.groupFor(values);
              byPackedIndex.put(packed, group);
            }
          }

          for (int r = 0; r < reqCount; r++) {
            if (isCount[r])
              rowValues[r] = 1.0;
            else if (exact[r]) {
              // the long itself, and a double that only says whether the row has one
              final IntegralColumn column = integralCols[schemaColIndices[r]];
              final boolean absent = column.isNull(i);
              rowValues[r] = absent ? TimeSeriesNaN.ABSENT : 0.0;
              rowLongs[r] = column.values[i];
            } else
              rowValues[r] = decompressedCols[schemaColIndices[r]][i];
          }
          final long rowTs = reusableTsBuf[i];
          if (bucketIntervalMs > 0 && (rowTs < windowStart || rowTs >= windowEnd)) {
            windowStart = TimeBucketGrid.bucketStart(rowTs, bucketIntervalMs, bucketOffsetMs);
            final long end = windowStart + bucketIntervalMs;
            // The window is kept only when it holds the row it was computed from. A bucket that ends past Long.MAX_VALUE, or begins
            // before Long.MIN_VALUE and so has its start answered modulo 2^64, leaves it empty: its rows find their bucket one by one
            windowEnd = windowStart <= rowTs && rowTs < end ? end : windowStart;
          }
          group.accumulateRow(bucketIntervalMs > 0 ? windowStart : singleBucketTs, rowValues, rowLongs);
        }
        if (metrics != null)
          metrics.addAccum(System.nanoTime() - t0);
      }
    } finally {
      directoryLock.readLock().unlock();
    }
  }

  /**
   * A map from a packed dictionary-index key to the group's result, with primitive keys so that routing a row to its group
   * boxes nothing (issue #9489). Open addressing, grown at half load; a slot is free while its value is {@code null}. Local to
   * one block of one scan, so single threaded.
   */
  private static final class PackedGroupMap {
    private long[]                         keys   = new long[64];
    private MultiColumnAggregationResult[] values = new MultiColumnAggregationResult[64];
    private int                            size;

    /**
     * Forgets every entry for the next block. A map that stayed small keeps its arrays; one a high-cardinality block grew is
     * dropped, so that later blocks do not pay to clear its capacity.
     */
    void clear() {
      if (keys.length > 1024) {
        keys = new long[64];
        values = new MultiColumnAggregationResult[64];
      } else
        Arrays.fill(values, null);
      size = 0;
    }

    MultiColumnAggregationResult get(final long key) {
      final int mask = keys.length - 1;
      for (int i = slot(key, mask); values[i] != null; i = (i + 1) & mask)
        if (keys[i] == key)
          return values[i];
      return null;
    }

    void put(final long key, final MultiColumnAggregationResult value) {
      if (size * 2 >= keys.length)
        grow();
      final int mask = keys.length - 1;
      int i = slot(key, mask);
      while (values[i] != null && keys[i] != key)
        i = (i + 1) & mask;
      if (values[i] == null)
        size++;
      keys[i] = key;
      values[i] = value;
    }

    private static int slot(final long key, final int mask) {
      long h = key * 0x9E3779B97F4A7C15L;
      h ^= h >>> 32;
      return (int) h & mask;
    }

    private void grow() {
      final long[] oldKeys = keys;
      final MultiColumnAggregationResult[] oldValues = values;
      keys = new long[oldKeys.length * 2];
      values = new MultiColumnAggregationResult[oldValues.length * 2];
      size = 0;
      for (int i = 0; i < oldKeys.length; i++)
        if (oldValues[i] != null)
          put(oldKeys[i], oldValues[i]);
    }
  }

  /**
   * Removes every sample older than {@code timestamp}: {@link #truncateBefore(long, long)} with every block that straddles the
   * cutoff rebuilt, whatever share of it expired.
   */
  public void truncateBefore(final long timestamp) throws IOException {
    truncateBefore(timestamp, Long.MAX_VALUE);
  }

  /**
   * Removes the samples older than {@code timestamp}, the cutoff of a retention pass. A block entirely older is dropped without being
   * read, a block entirely newer is copied as it is, and a block that STRADDLES the cutoff is rebuilt from its samples at or after it
   * (issue #12887), as {@link #deleteSamples} rebuilds a block it removes rows from: it keeps its place in the time order and the
   * granularity of a downsampled block, and takes a fresh identity.
   * <p>
   * Dropping whole blocks alone left expired samples behind: a slow series seals a small block per maintenance pass, and the merge of
   * small blocks folds them together whatever the time gap, so samples far older than the retention sat in a block whose newest
   * sample is recent, and stayed stored and queryable until the block filled up and aged out as a whole.
   * <p>
   * A rebuild rewrites the whole file, and the oldest block of a store usually straddles the cutoff, so rebuilding it on every pass
   * would rewrite a store of any size every pass for the few samples that expired since the last one. A straddling block is
   * therefore rebuilt only when at least half of its samples are older than the cutoff, or when its oldest sample is older than
   * {@code staleBefore}; otherwise it is left for a later pass. The maintenance scheduler passes a whole retention period before the
   * cutoff, so an expired sample stays at most one extra retention period, and a block is rebuilt again only once either condition
   * holds again. Deciding costs the decode of the timestamps of the straddling blocks, one per shard unless blocks overlap, and is
   * made under the directory READ lock: a pass that rewrites nothing never takes the write lock.
   * <p>
   * A walk in flight that meets a block this dropped counts it as removed ({@link #retentionRemovedBelowTs}); one that meets a block
   * this rebuilt follows it to the rebuilt block through {@link #mergeLedger}, which hands it the rows the rebuild kept. The rows it
   * dropped are gone for good, as those of a dropped block, so either way the walk is answered short rather than refused.
   *
   * @param staleBefore a straddling block whose oldest sample is older than this is rebuilt whatever share of it expired;
   *                    {@link Long#MAX_VALUE} rebuilds every straddling block
   */
  public void truncateBefore(final long timestamp, final long staleBefore) throws IOException {
    // nothing is older than the smallest timestamp, and the range below it would wrap
    if (timestamp == Long.MIN_VALUE)
      return;

    final int tsColIdx = findTimestampColumnIndex();
    // Planned under the READ lock: deciding whether a straddling block is worth rebuilding decodes its timestamps, and a pass that
    // then rebuilds nothing - the common case, every maintenance tick - must not hold the readers of the store for that decode.
    // Only a pass that has something to remove takes the write lock, and plans again under it if the directory moved meanwhile
    List<BlockEntry> retained;
    RebuildPlan trimmed = new RebuildPlan(tsColIdx);
    final int plannedVersion;
    directoryLock.readLock().lock();
    try {
      plannedVersion = directoryVersion;
      retained = new ArrayList<>(blockDirectory.size());
      if (planRemoval(Long.MIN_VALUE, timestamp - 1, null, staleBefore, retained, trimmed) == 0L)
        return; // Nothing to truncate
    } finally {
      directoryLock.readLock().unlock();
    }

    final Runnable hook = TEST_RETENTION_PLANNED_HOOK;
    if (hook != null)
      hook.run();

    directoryLock.writeLock().lock();
    try {
      if (directoryVersion != plannedVersion) {
        retained = new ArrayList<>(blockDirectory.size());
        trimmed = new RebuildPlan(tsColIdx);
        if (planRemoval(Long.MIN_VALUE, timestamp - 1, null, staleBefore, retained, trimmed) == 0L)
          return;
      }

      final RebuildPlan plan = trimmed;
      rewriteWithBlocks(retained, plan, rebuilt -> {
        // HERE, once the new directory is live, and not beside the decision at the top of the method (review of PR #8197). The
        // boundary is a claim that a range of timestamps is GONE, and until the swap lands nothing has gone: a failed write or a
        // failed swap leaves the live file and this directory intact, and the method rethrows. Advancing it first left the store
        // permanently believing a range had been retired when it had not - and because the claim is monotonic there is no path
        // back, so a later downsample inside that range would be excused as retention and a walk crossing it answered silently
        // short, which is the defect issue #8166 exists to close.
        // And not after the header write that follows the install either (issue #12887): if that write fails, the blocks are
        // already gone from the directory, and a walk in flight that met one with neither the boundary nor the ledger moved would
        // skip it as vanished - dropping the rows a rebuilt block still holds - while a retry would find nothing left to remove
        retentionRemovedBelowTs = Math.max(retentionRemovedBelowTs, timestamp);
        // after the install too: a walk follows a link only to a block that exists
        if (plan.size() > 0)
          appendToMergeLedger(plan.trimLinks(rebuilt));
      });
    } finally {
      directoryLock.writeLock().unlock();
    }
  }

  /**
   * Removes every sample whose timestamp is in {@code [fromTs, toTs]} and whose tags satisfy {@code tagFilter} (issue #10342),
   * and answers how many it removed. Nothing is rewritten, and no walk in flight is disturbed, when no sample matches.
   * <p>
   * What a block costs depends on how much of it the predicate takes, and it is decided on the block's entry whenever the entry
   * can say:
   * <ul>
   * <li>outside the time range, or declaring no value of the filtered tags: copied as it is, like retention copies a block it
   * keeps;</li>
   * <li>inside the time range and declaring the filtered tags homogeneous (or no filter at all): dropped, with no read of its
   * columns - the shape {@code DELETE ... WHERE ts < X} and {@code TRUNCATE TYPE} take for nearly every block;</li>
   * <li>anything else: its timestamps (and the filtered tag columns, when the block mixes tag values) are decoded to find the rows;
   * a block that loses all of them is dropped, one that loses none is copied, and one that loses some is REBUILT from the rows that
   * stay - every column decoded through the codec it was written with and encoded again, its statistics and declared tag values
   * recomputed from those rows, as a merge of small blocks does ({@link #prepareMerge}).</li>
   * </ul>
   * A block is rebuilt in place: it keeps its position in the time order and the granularity marker of a downsampled block, and
   * takes a fresh identity, since its rows are no longer the rows of the block it replaces.
   * <p>
   * The file is rewritten as retention rewrites it ({@link #truncateBefore}), to a temp file swapped in atomically, under the
   * directory write lock; the caller holds the shard's compaction write lock and its sealed-file mutex
   * ({@code TimeSeriesShard.runSealedRewrite}). A walk in flight that meets a block this removed fails like one that meets a block
   * a downsample replaced ({@link TimeSeriesWalkCoarsenedException}): the rows it already handed over came from blocks that no
   * longer exist, and no answer it can still produce is a whole one.
   *
   * @param tagFilter the tag conditions, or {@code null} for any tags
   */
  public long deleteSamples(final long fromTs, final long toTs, final TagFilter tagFilter) throws IOException {
    if (fromTs > toTs)
      return 0L;

    directoryLock.writeLock().lock();
    try {
      final List<BlockEntry> retained = new ArrayList<>(blockDirectory.size());
      final RebuildPlan rebuilt = new RebuildPlan(findTimestampColumnIndex());
      final long deleted = planRemoval(fromTs, toTs, tagFilter, Long.MAX_VALUE, retained, rebuilt);
      if (deleted == 0L)
        return 0L;

      // the rebuilt blocks are built as the rewrite reaches them, one at a time: a delete over a store of blocks that all mix tags
      // does not hold the store.
      // A walk in flight cannot tell this from a downsample: either way blocks it was about to read are gone, or are other rows. The
      // epoch moves once the new directory is installed, so a rewrite that failed before does not make a walk fail for a change that
      // never happened, and a header write that fails after does not leave a walk skipping the rebuilt blocks as vanished (issue
      // #12887); a walk reads the epoch under the directory read lock, which this write lock excludes until both are done
      rewriteWithBlocks(retained, rebuilt, written -> downsampleEpoch++);
      return deleted;
    } finally {
      directoryLock.writeLock().unlock();
    }
  }

  /**
   * Plans the removal of every sample whose timestamp is in {@code [fromTs, toTs]} and whose tags satisfy {@code tagFilter}
   * ({@code null} for any tags), and answers how many samples go: {@code retained} receives the blocks that keep every sample,
   * {@code rebuilt} the ones that keep some, and a block that keeps none is in neither. What each block costs is described at
   * {@link #deleteSamples}. Called under the directory lock, read or write: the plan holds for the {@link #directoryVersion} it was
   * made on, and is written only under the write lock and while that version is still the live one.
   *
   * @param staleBefore a block that would keep some of its samples is rebuilt only when at least half of them go or its oldest sample
   *                    is older than this, and is otherwise retained whole, removing nothing (the retention bound of
   *                    {@link #truncateBefore(long, long)}); {@link Long#MAX_VALUE} rebuilds every such block, as a delete must
   */
  private long planRemoval(final long fromTs, final long toTs, final TagFilter tagFilter, final long staleBefore,
      final List<BlockEntry> retained, final RebuildPlan rebuilt) throws IOException {
    final int tsColIdx = rebuilt.tsColIdx;
    final int[] filterColumns = tagFilter != null ? tagFilterColumns(tagFilter) : null;
    long removed = 0L;

    for (final BlockEntry entry : blockDirectory) {
      if (entry.maxTimestamp < fromTs || entry.minTimestamp > toTs) {
        retained.add(entry);
        continue;
      }
      final BlockMatchResult tagMatch = blockMatchesTagFilter(entry, tagFilter);
      if (tagMatch == BlockMatchResult.SKIP) {
        retained.add(entry);
        continue;
      }
      if (tagMatch == BlockMatchResult.FAST_PATH && entry.minTimestamp >= fromTs && entry.maxTimestamp <= toTs) {
        removed += entry.sampleCount;
        continue;
      }

      // What is read here only PLANS: a block that is rebuilt is read and CRC-checked again as it is rebuilt (RebuildPlan.build),
      // because it is written with a fresh CRC, which would launder a damaged one
      final long[] timestamps = decompressTimestamps(entry, tsColIdx);
      final BitSet doomed = rowsToDelete(entry, timestamps, tagMatch, tagFilter, filterColumns, fromTs, toTs, tsColIdx);
      final int doomedCount = doomed.cardinality();
      if (doomedCount == 0 || (doomedCount * 2L < timestamps.length && entry.minTimestamp >= staleBefore)) {
        retained.add(entry);
        continue;
      }
      removed += doomedCount;
      if (doomedCount == timestamps.length)
        continue;

      rebuilt.add(entry, timestamps, doomed);
    }
    return removed;
  }

  /**
   * The rows of a block the predicate takes: those in {@code [fromTs, toTs]}, and, when the block mixes tag values
   * ({@link BlockMatchResult#SLOW_PATH}), those whose tags satisfy the filter, tested the way a scan tests them.
   */
  private BitSet rowsToDelete(final BlockEntry entry, final long[] timestamps, final BlockMatchResult tagMatch,
      final TagFilter tagFilter, final int[] filterColumns, final long fromTs, final long toTs, final int tsColIdx) throws IOException {
    final BitSet doomed = new BitSet(timestamps.length);
    final int from = lowerBound(timestamps, fromTs);
    final int to = upperBound(timestamps, toTs);
    if (from >= to)
      return doomed;

    if (tagMatch == BlockMatchResult.FAST_PATH) {
      doomed.set(from, to);
      return doomed;
    }

    final Object[][] tagColumns = decompressColumns(entry, filterColumns, tsColIdx);
    final Object[] probe = new Object[filterColumns.length + 1];
    for (int i = from; i < to; i++) {
      probe[0] = timestamps[i];
      for (int c = 0; c < tagColumns.length; c++)
        probe[c + 1] = tagColumns[c][i];
      if (tagFilter.matchesMapped(probe, filterColumns))
        doomed.set(i);
    }
    return doomed;
  }

  /**
   * The blocks a delete rebuilds from the rows that stay, PLANNED and not built: for each, the block it comes from, the rows that go
   * and the place it takes in the time order, which is all {@link #rewriteWithBlocks} needs to order the file. A block is built when
   * the rewrite reaches it, so the memory a delete holds is the plan - a bitset of a few bytes per thousand rows for each block - and
   * one rebuilt block at a time, not every rebuilt block until the file is written.
   */
  private final class RebuildPlan implements NewBlocks {
    private final int             tsColIdx;
    private final List<BlockEntry> entries = new ArrayList<>();
    private final List<BitSet>     doomed  = new ArrayList<>();
    private final List<long[]>     metas   = new ArrayList<>();

    private RebuildPlan(final int tsColIdx) {
      this.tsColIdx = tsColIdx;
    }

    /** Plans the block {@code entry} becomes without the rows in {@code doomedRows}, which are not all of them. */
    void add(final BlockEntry entry, final long[] timestamps, final BitSet doomedRows) {
      final int first = doomedRows.nextClearBit(0);
      final int last = doomedRows.previousClearBit(timestamps.length - 1);
      entries.add(entry);
      doomed.add(doomedRows);
      metas.add(new long[] { timestamps[first], timestamps[last], timestamps.length - doomedRows.cardinality() });
    }

    @Override
    public int size() {
      return entries.size();
    }

    @Override
    public long[] meta(final int index) {
      return metas.get(index);
    }

    @Override
    public NewBlock build(final int index) throws IOException {
      final BlockEntry entry = entries.get(index);
      // Read again, and not kept from the planning: the decoded timestamps of a block are eight bytes a row, more than the block.
      // CRC-checked, and every column is decoded from the checked bytes, never from the decoded-column cache or an earlier read
      return rebuildWithout(entry, readCheckedColumns(entry), doomed.get(index), tsColIdx);
    }

    /**
     * How a walk in flight follows each planned block to the block {@code written} holds at its index, for a plan whose rows go from
     * the head of each block only - a retention trim, which removes every row below its cutoff (issue #12887). A source with no
     * identity (a block read from a pre-#8043 file) cannot be named, so a walk that meets it is refused as before.
     * <p>
     * The {@code firstRow} of a {@link MergeLink} says that row {@code r} of the rebuilt block is row {@code firstRow + r} of its
     * source, which holds only when the dropped rows are exactly {@code [0, firstRow)}. They are because the rows of a block are in
     * timestamp order and the trim takes every row below a cutoff ({@link #rowsToDelete} binary-searches them). A block whose dropped
     * rows are not a head gets no link, so a walk that meets it is refused rather than handed the wrong rows.
     */
    List<MergeLink> trimLinks(final BlockEntry[] written) {
      final List<MergeLink> links = new ArrayList<>(entries.size());
      for (int i = 0; i < entries.size(); i++) {
        final long sourceId = entries.get(i).blockId;
        if (sourceId == BlockEntry.NO_BLOCK_ID)
          continue;
        final BitSet dropRows = doomed.get(i);
        final int dropped = dropRows.cardinality();
        if (dropRows.nextClearBit(0) != dropped)
          continue;
        links.add(new MergeLink(written[i], new long[] { sourceId }, new int[] { dropped + written[i].sampleCount }, null, dropped));
      }
      return links;
    }
  }

  /**
   * The blocks a rewrite of the sealed file adds to the ones it keeps. {@link #rewriteWithBlocks} needs the place of every one in the
   * time order before it writes the first, and a block itself only when it writes it: a source that builds a block when asked holds
   * none of them for longer than its own write.
   */
  private interface NewBlocks {
    int size();

    /** {@code {minTimestamp, maxTimestamp, sampleCount}} of block {@code index}. */
    long[] meta(int index);

    NewBlock build(int index) throws IOException;
  }

  /** A block ready to be written: its compressed columns, statistics, declared tag values and downsampling granularity. */
  private record NewBlock(byte[][] compressed, BlockStats stats, String[][] tagDistinctValues, long granularityMs) {
  }

  /** The non-timestamp column indices a tag filter conditions on, ascending and without repeats. */
  private static int[] tagFilterColumns(final TagFilter tagFilter) {
    final BitSet columnSet = new BitSet();
    for (final TagFilter.Condition condition : tagFilter.getConditions())
      columnSet.set(condition.columnIndex());
    return columnSet.stream().toArray();
  }

  /**
   * The block {@code entry} becomes without the rows in {@code doomed}: every column decoded through the codec it was written with,
   * the surviving rows picked, and the block's statistics and declared tag values recomputed from them.
   *
   * @param source the compressed columns of {@code entry}, as {@link #readCheckedColumns} answered them
   */
  private NewBlock rebuildWithout(final BlockEntry entry, final byte[][] source, final BitSet doomed, final int tsColIdx)
      throws IOException {
    final int colCount = source.length;
    final long[] timestamps = DeltaOfDeltaCodec.decode(source[tsColIdx]);
    final int kept = timestamps.length - doomed.cardinality();
    final long[] keptTimestamps = new long[kept];
    int k = 0;
    for (int i = doomed.nextClearBit(0); i < timestamps.length; i = doomed.nextClearBit(i + 1))
      keptTimestamps[k++] = timestamps[i];

    // The block's declared values only intern the strings (issue #8793): what the rebuilt block declares is computed below from the rows
    // that stay, so a value only the deleted rows held is no longer declared. The ONE instance of each, as a merge keeps them
    final Map<String, String> canonical = new HashMap<>();
    if (entry.tagDistinctValues != null)
      for (final String[] declared : entry.tagDistinctValues)
        if (declared != null)
          for (final String value : declared)
            canonical.putIfAbsent(value, value);

    final byte[][] compressedCols = new byte[colCount][];
    final StatsBuilder stats = new StatsBuilder(columns);
    final String[][] tagDistinctValues = new String[colCount][];
    for (int c = 0; c < colCount; c++) {
      if (c == tsColIdx) {
        compressedCols[c] = DeltaOfDeltaCodec.encode(keptTimestamps);
        continue;
      }
      final ColumnDefinition column = columns.get(c);
      final Object[] decoded = decodeColumn(column, source[c]);
      if (decoded.length != timestamps.length)
        throw new IOException("Sealed block at offset " + entry.blockStartOffset + " declares " + timestamps.length
            + " sample(s) but column '" + column.getName() + "' decodes to " + decoded.length);
      final Object[] values = new Object[kept];
      k = 0;
      for (int i = doomed.nextClearBit(0); i < decoded.length; i = doomed.nextClearBit(i + 1))
        values[k++] = decoded[i];

      compressedCols[c] = compressColumn(column, values);
      if (hasNumericStats(c))
        stats.add(c, values);
      if (column.getRole() == ColumnDefinition.ColumnRole.TAG) {
        final LinkedHashSet<String> distinct = new LinkedHashSet<>();
        for (final Object value : values) {
          final String text = TimeSeriesNaN.dictionaryText(value);
          final String shared = canonical.get(text);
          distinct.add(shared != null ? shared : text);
        }
        tagDistinctValues[c] = distinct.toArray(new String[0]);
      }
    }

    // a rebuilt block keeps the granularity of the block it comes from
    return new NewBlock(compressedCols, stats.build(), tagDistinctValues, entry.downsampledGranularityMs);
  }

  /**
   * Downsamples blocks older than cutoffTs to the given granularity.
   * A block is downsampled when that reduces it, that is when two of its samples share a (tag values, bucket) (issue #11984).
   * Every other block is left untouched, which is what makes a pass idempotent: a block already downsampled to the target
   * granularity or coarser (its marker says so, and without the marker, after a restart, it has one sample per group) and a
   * block whose samples all sit in groups of their own.
   * Numeric fields are averaged per (bucketTs, tagKey) group; tag columns preserved. A group whose series ended in the bucket (its
   * newest sample is the Prometheus staleness marker, issue #12580) keeps the marker in a row of its own, at the marker's timestamp,
   * after the mean row: two samples of a group that fold into those same two rows do not make a block reducible.
   */
  public void downsampleBlocks(final long cutoffTs, final long granularityMs,
      final int tsColIdx, final List<Integer> tagColIndices, final List<Integer> numericColIndices) throws IOException {
    downsampleBlocks(cutoffTs, granularityMs, 0L, tsColIdx, tagColIndices, numericColIndices);
  }

  /**
   * Same as above on a bucket grid shifted by {@code gridOffsetMs} from the epoch (issue #8798), as
   * {@link TimeBucketGrid#normalizeOffset} returns it.
   * <p>
   * The selected blocks are folded as a SWEEP, not all at once (issue #12586): they are read in the order of their first sample, and
   * a bucket becomes its row - and its accumulator is dropped - as soon as no block still to come can reach it. Every sample of a
   * block is at or after the block's {@code minTimestamp}, so once block {@code k} is folded, every bucket that ends before the
   * {@code minTimestamp} of block {@code k + 1} is final. What the pass holds at once is the buckets one block adds plus those the
   * blocks that overlap it still reach into, not one accumulator per bucket of the whole history; the rows are compressed into the
   * output blocks as they come out, so no list of every row exists either; and a block is decoded once.
   * <p>
   * The pass is the two halves {@link #prepareDownsample} and {@link #commitDownsample} (issue #12610): the selection, the sweep and
   * the writing of the temp file run against a snapshot of the directory and hold its read lock one block at a time, so the readers of
   * the store go on meanwhile, and only the swap takes the write lock. A pass whose directory changed before it was installed is
   * dropped and run again on the directory as it now is, so what this method leaves behind is always the downsample of the live
   * store. A store closed meanwhile is refused, as a rewrite of a closed store always was. The shard does not loop: it holds the
   * mutex every other rewrite of the sealed file takes, and a pass it has to drop is picked up by the next maintenance tick
   * ({@code TimeSeriesShard.downsample}).
   */
  public void downsampleBlocks(final long cutoffTs, final long granularityMs, final long gridOffsetMs,
      final int tsColIdx, final List<Integer> tagColIndices, final List<Integer> numericColIndices) throws IOException {
    downsampleLock.lock();
    try {
      while (true) {
        final DownsamplePlan plan = prepareDownsample(cutoffTs, granularityMs, gridOffsetMs, tsColIdx, tagColIndices,
            numericColIndices);
        if (plan == null)
          return;
        if (!plan.directoryMoved() && commitDownsample(plan))
          return;
        refuseSwapOfClosedStore();
      }
    } finally {
      downsampleLock.unlock();
    }
  }

  /**
   * The lock a caller of {@link #prepareDownsample} holds until it has committed or dropped the plan ({@code TimeSeriesShard}
   * takes it after its compaction mutex): two plans prepared against one directory version would share the temp file.
   */
  ReentrantLock getDownsampleLock() {
    return downsampleLock;
  }

  /**
   * What {@link #prepareDownsample} wrote to {@link #DOWNSAMPLE_TEMP_SUFFIX} and {@link #commitDownsample} installs (issue #12610).
   *
   * @param newDirectory      the block directory of the temp file, {@code null} for {@link #DIRECTORY_MOVED}
   * @param directoryVersion  the {@link #directoryVersion} the temp file was derived from: the commit installs it only if the live
   *                          directory still is that one
   * @param peakAccumulators  the most (tag set, bucket) accumulators the sweep held at once ({@link #getDownsamplePeakAccumulators})
   */
  record DownsamplePlan(List<BlockEntry> newDirectory, int directoryVersion, long peakAccumulators) {
    /** The answer of a prepare that saw the directory change under it: nothing was kept, the temp file is gone. */
    static final DownsamplePlan DIRECTORY_MOVED = new DownsamplePlan(null, -1, 0L);

    boolean directoryMoved() {
      return newDirectory == null;
    }
  }

  /**
   * The lock-free half of a downsampling pass (issue #12610): selects the blocks to fold, folds them and writes the temp file that
   * holds the blocks kept and the blocks folded, all against a snapshot of the directory. Answers {@code null} when no block is to be
   * folded (nothing is written), {@link DownsamplePlan#DIRECTORY_MOVED} when the directory changed while the pass was reading it (the
   * temp file is deleted), and otherwise what {@link #commitDownsample} needs to install the temp file.
   * <p>
   * Every block is read under the directory READ lock, one at a time, and only if the directory still is the snapshot, as a merge of
   * small blocks reads them ({@link #prepareMerge}): a store that a reader needs is never held for more than one block's read, and a
   * rewrite that landed meanwhile is noticed at the next block. A block that is folded is CRC-checked before any byte of it is used,
   * and a block that is kept is CRC-checked as it is copied (issue #13173), so a damaged block fails the pass before anything is
   * installed whichever of the two it is.
   * <p>
   * The verdicts that a block cannot be reduced are recorded as the blocks are read, and stay valid when the pass is dropped: they are
   * a property of the samples, which a rewrite copies along with the verdict ({@link #writeRetainedBlock}).
   * <p>
   * The temp file is the pass's own ({@link #DOWNSAMPLE_TEMP_SUFFIX}), so no other kind of rewrite writes it; another downsampling
   * pass of this store would, so the caller holds {@link #getDownsampleLock} until the plan is committed or dropped. The shard also
   * serialises a pass with every other rewrite of the sealed file ({@code TimeSeriesShard.compactionMutex}), as it does a merge, so
   * that a pass is not dropped for a directory that one of them moved.
   */
  DownsamplePlan prepareDownsample(final long cutoffTs, final long granularityMs, final long gridOffsetMs, final int tsColIdx,
      final List<Integer> tagColIndices, final List<Integer> numericColIndices) throws IOException {
    final DownsampleGrid grid = new DownsampleGrid(granularityMs, gridOffsetMs);
    final int[] tagCols = toIntArray(tagColIndices);
    final int[] numericCols = toIntArray(numericColIndices);

    final List<BlockEntry> snapshot;
    final int version;
    directoryLock.readLock().lock();
    try {
      snapshot = new ArrayList<>(blockDirectory);
      version = directoryVersion;
    } finally {
      directoryLock.readLock().unlock();
    }

    final List<BlockEntry> toDownsample = new ArrayList<>();
    final List<BlockEntry> toKeep = new ArrayList<>();

    for (final BlockEntry entry : snapshot) {
      if (entry.maxTimestamp >= cutoffTs) {
        toKeep.add(entry);
        continue;
      }
      // Check if block must be left untouched (idempotency).
      // 1. A single-sample block can never be reduced further.
      // 2. A block already downsampled to this granularity (or coarser) is skipped via its marker. This is
      //    the authoritative check: it also covers zero-span blocks (maxTs == minTs) produced when a prior
      //    downsampling collapsed every tag-group into a single bucket - those have an average spacing of 0
      //    and would otherwise be re-selected on every maintenance cycle (issue #4599).
      // 3. A block already found to hold no two samples of one (tag values, bucket) on this grid.
      if (entry.sampleCount <= 1 || entry.downsampledGranularityMs >= granularityMs || entry.isIrreducibleOn(grid)) {
        toKeep.add(entry);
        continue;
      }
      // Otherwise the samples say. What a block is rewritten for is to fold the samples that share a group into one, so a block
      // is selected when some two of them do, and for no other reason (issue #11984). The average spacing of its samples is not
      // that reason in either direction: it left a block whose samples share a bucket raw forever as soon as ONE of them was
      // far from the others, and the marker alone, which a restart resets, would have rewritten every old block once again,
      // an already coarse one onto a bucket of the next finer tier that is not nested in its own. A block this proves
      // irreducible is remembered, so a pass reads it once.
      // The engine has had proveBlocksIrreducible read the history before the pass (TimeSeriesEngine.applyDownsampling), and then
      // what is read here is the blocks that landed since and the reducible ones, which the sweep below reads for good anyway.
      // A block that cannot be read (its CRC does not match) fails the pass, and that is on purpose: a rewrite copies the blocks it
      // keeps and stamps a CRC computed over the bytes it copied, so a rewrite that went on around a damaged block would make the
      // damage look like data from then on. The pass fails before anything is installed, and says which block (a block it keeps is
      // checked as it is copied, readCheckedColumns, a block it folds here).
      directoryLock.readLock().lock();
      try {
        if (closed || directoryVersion != version)
          return DownsamplePlan.DIRECTORY_MOVED;
        if (!hasSamplesSharingAGroup(entry, grid, tsColIdx, tagCols, numericCols)) {
          entry.markIrreducibleOn(grid);
          toKeep.add(entry);
          continue;
        }
      } finally {
        directoryLock.readLock().unlock();
      }
      toDownsample.add(entry);
    }

    if (toDownsample.isEmpty())
      return null;

    // The sweep needs the blocks in the order of their first sample. The directory is kept in that order, so this changes nothing,
    // and a pass does not depend on it (the sort is stable: blocks that start together keep the order the directory has them in)
    toDownsample.sort(Comparator.comparingLong(entry -> entry.minTimestamp));

    final DownsampleSweep sweep = new DownsampleSweep(granularityMs, gridOffsetMs, tsColIdx, tagColIndices, numericColIndices);
    final DownsampledBlocks output = new DownsampledBlocks(tsColIdx, granularityMs);
    final int last = toDownsample.size() - 1;
    for (int b = 0; b <= last; b++) {
      final BlockEntry entry = toDownsample.get(b);
      // CRC-checked before it is decoded: the blocks folded are re-encoded with a fresh CRC, which would launder a damaged one
      final byte[][] bytes = readBlockColumnsIfUnchanged(entry, version);
      if (bytes == null)
        return DownsamplePlan.DIRECTORY_MOVED;
      sweep.add(entry, bytes);
      if (b < last)
        sweep.closeBucketsBefore(toDownsample.get(b + 1).minTimestamp, output.pending);
      else
        sweep.closeAllBuckets(output.pending);
      output.sealFullBlocks();

      final Runnable hook = TEST_DOWNSAMPLE_SWEEP_HOOK;
      if (hook != null)
        hook.run();
    }
    output.sealRemainder();

    // The temp file: toKeep blocks (raw copy) + new downsampled blocks
    final List<BlockEntry> newDirectory;
    try {
      newDirectory = writeRewriteTempFile(toKeep, output, version);
    } catch (final IOException e) {
      // a store closed after its last block was read refuses the temp file (openTempFile()): dropped as at any other point
      if (closed)
        return DownsamplePlan.DIRECTORY_MOVED;
      throw e;
    }
    if (newDirectory == null)
      return DownsamplePlan.DIRECTORY_MOVED;
    return new DownsamplePlan(newDirectory, version, sweep.peakAccumulators());
  }

  /**
   * Installs the temp file {@link #prepareDownsample} wrote, if the store still is the one it was derived from; otherwise drops it and
   * answers {@code false} (issue #12610). The same swap as a merge's, plus the marks a downsample leaves: {@link #downsampleEpoch},
   * which a walk in flight reads to tell "coarsened" from "retired" (issue #8166) and which therefore moves exactly when the directory
   * does, under the same write lock, and the peak the tests read.
   * <p>
   * The shard calls it holding its compaction write lock, which keeps appenders, queries and the HA install out for the duration of
   * the swap, as it does for every other rewrite of the sealed file.
   */
  boolean commitDownsample(final DownsamplePlan plan) throws IOException {
    directoryLock.writeLock().lock();
    try {
      // a store dropped since the plan was made is not the one it was derived from either (issue #10867): installing the downsample
      // would re-create the file the drop deleted, for the next type of that name to adopt
      if (closed || directoryVersion != plan.directoryVersion()) {
        // a no-op for a closed store, whose temp path may belong to a store created since (see openTempFile())
        deleteDownsampleTempFileIfExists();
        return false;
      }
      try {
        commitTempFile(plan.newDirectory(), basePath + DOWNSAMPLE_TEMP_SUFFIX, () -> {
          downsampleEpoch++;
          downsamplePeakAccumulators = plan.peakAccumulators();
        });
      } catch (final IOException | RuntimeException e) {
        // a failed swap leaves no half-installed file for whoever rewrites next to find (issue #9770)
        deleteDownsampleTempFileIfExists();
        throw e;
      }
      return true;
    } finally {
      directoryLock.writeLock().unlock();
    }
  }

  /**
   * Reads, a block at a time, every block older than {@code cutoffTs} that {@link #downsampleBlocks} would have to read to decide
   * about, and remembers on the ones that cannot be reduced on the grid ({@code granularityMs} and {@code gridOffsetMs}, as
   * {@link #downsampleBlocks} takes them) that they cannot. It is the one cost a restart adds to downsampling, since every verdict
   * is lost with the process, and it is meant to be paid BEFORE the pass takes the rewrite mutex of the shard: it needs only the
   * directory READ lock, a block at a time, like a walk, so queries, appends and compactions go on between two blocks
   * ({@code TimeSeriesEngine.applyDownsampling} calls it so). It changes nothing a reader can see, and a pass that was not preceded by
   * it decides every block itself ({@link #prepareDownsample}), the same way, holding the mutex that keeps a compaction waiting.
   * <p>
   * Nothing is rewritten and no block is kept from the directory for more than its own read: the directory is looked at once to name
   * the candidates, and each of them is then found again in the live directory, as a walk does, under the read lock it is read with.
   * A block a rewrite replaced since is skipped (the pass that follows reads whatever is live), and the verdict of one that was only
   * copied travels with the copy ({@link #writeRetainedBlock}). A block that cannot be read is skipped too and gets no verdict, so
   * that one damaged block does not stop the others from being proved: the pass that follows meets it and fails on it, before it
   * writes anything ({@link #downsampleBlocks}).
   */
  void proveBlocksIrreducible(final long cutoffTs, final long granularityMs, final long gridOffsetMs, final int tsColIdx,
      final List<Integer> tagColIndices) {
    final DownsampleGrid grid = new DownsampleGrid(granularityMs, gridOffsetMs);
    final int[] tagCols = toIntArray(tagColIndices);
    final int[] numericCols = numericColumnsOf(tsColIdx, tagCols);
    final List<BlockEntry> candidates = new ArrayList<>();
    directoryLock.readLock().lock();
    try {
      for (final BlockEntry entry : blockDirectory)
        if (entry.maxTimestamp < cutoffTs && entry.sampleCount > 1 && entry.downsampledGranularityMs < grid.granularityMs()
            && !entry.isIrreducibleOn(grid))
          candidates.add(entry);
    } finally {
      directoryLock.readLock().unlock();
    }

    for (final BlockEntry candidate : candidates) {
      directoryLock.readLock().lock();
      try {
        final BlockEntry live = resolveLiveBlock(candidate, Integer.MAX_VALUE);
        if (live != null && !hasSamplesSharingAGroup(live, grid, tsColIdx, tagCols, numericCols))
          live.markIrreducibleOn(grid);
      } catch (final IOException e) {
        // no verdict for a block that cannot be read: downsampleBlocks meets it and fails on it before it writes anything
      } finally {
        directoryLock.readLock().unlock();
      }
    }
  }

  private static int[] toIntArray(final List<Integer> values) {
    final int[] array = new int[values.size()];
    for (int i = 0; i < array.length; i++)
      array[i] = values.get(i);
    return array;
  }

  /**
   * Whether two samples of {@code entry} share a (tag values, bucket) on {@code grid}: whether downsampling the block would reduce
   * it (issue #11984). It reads the timestamps, and the tag columns only when a bucket holds a second sample, and it groups the way
   * the sweep does ({@link #canonicalStoredValue}), so a block it answers {@code true} for folds into fewer rows than it has samples
   * and one it answers {@code false} for would come out of the sweep with as many.
   * <p>
   * A block is sorted by time, so the samples of one bucket are adjacent and only the ones of the same run can share a group: a
   * block with at most one sample per bucket, which is what a downsample leaves of a single series, costs one pass over its
   * timestamps and allocates nothing besides them. A block that is not in order is judged by the slower
   * {@link #hasSamplesSharingAGroupAnyOrder}, and so is one where two samples share a group but a series may have ended
   * ({@link #sharedGroupIsReduced}, issue #12580).
   *
   * @param numericCols the columns the pass folds, which decide whether a group folds to one row or to two
   */
  private boolean hasSamplesSharingAGroup(final BlockEntry entry, final DownsampleGrid grid, final int tsColIdx, final int[] tagCols,
      final int[] numericCols) throws IOException {
    // a block is never read before its CRC is checked, whoever reads it
    validateBlockCRC(entry);
    // not through the decoded-column cache: a pass over the whole history would push the blocks the queries are using out of it
    final long[] timestamps = DeltaOfDeltaCodec.decode(readBytes(entry.columnOffsets[tsColIdx], entry.columnSizes[tsColIdx]));
    if (timestamps.length < 2)
      return false;

    Object[][] tagData = null;
    Set<Object> runGroups = null;
    int runStart = 0;
    long runBucket = TimeBucketGrid.bucketStart(timestamps[0], grid.granularityMs(), grid.offsetMs());
    for (int i = 1; i < timestamps.length; i++) {
      final long bucket = TimeBucketGrid.bucketStart(timestamps[i], grid.granularityMs(), grid.offsetMs());
      if (bucket != runBucket) {
        if (bucket < runBucket)
          return hasSamplesSharingAGroupAnyOrder(entry, timestamps, grid, tagCols, numericCols);
        runBucket = bucket;
        runStart = i;
        if (runGroups != null)
          runGroups.clear();
        continue;
      }

      // the second sample of a bucket: with no tag it shares the group of the first, with tags it does when their values agree
      if (tagCols.length == 0)
        return sharedGroupIsReduced(entry, timestamps, grid, tagCols, numericCols);
      if (tagData == null) {
        tagData = readTagColumns(entry, tagCols);
        runGroups = new HashSet<>();
      }
      if (runGroups.isEmpty())
        runGroups.add(groupOf(tagData, tagCols, runStart));
      if (!runGroups.add(groupOf(tagData, tagCols, i)))
        return sharedGroupIsReduced(entry, timestamps, grid, tagCols, numericCols);
    }
    return false;
  }

  /**
   * Answers {@link #hasSamplesSharingAGroup} once two samples of a group have been met. With no floating-point field a bucket always
   * folds to one row, so they are. With one, a series that ENDED in the bucket folds to two rows, the mean of its real samples and its
   * staleness marker (issue #12580), so the block is asked the whole question: a block a pass already downsampled holds exactly those
   * two rows for such a series, and reading them as reducible would rewrite it, for nothing, on every first pass after a restart.
   */
  private boolean sharedGroupIsReduced(final BlockEntry entry, final long[] timestamps, final DownsampleGrid grid, final int[] tagCols,
      final int[] numericCols) throws IOException {
    if (!canHoldAStalenessMarker(numericCols))
      return true;
    return hasSamplesSharingAGroupAnyOrder(entry, timestamps, grid, tagCols, numericCols);
  }

  /** Whether one of the columns is a floating-point one, the only kind of column a staleness marker can end a series in. */
  private boolean canHoldAStalenessMarker(final int[] numericCols) {
    for (final int c : numericCols)
      if (columns.get(c).storesAbsentMarker())
        return true;
    return false;
  }

  /**
   * {@link #hasSamplesSharingAGroup} for a block whose samples are not sorted by bucket (or whose bucket arithmetic wrapped, within
   * one bucket of {@link Long#MIN_VALUE}, see {@link TimeBucketGrid#bucketStart}), where the samples of a group are not adjacent,
   * and for one where a group may fold to two rows ({@link #sharedGroupIsReduced}): the samples of every (bucket, tag values) met.
   * The sweep folds such a block as it does any other, so it has to be asked the same question, and the answer is what keeps a
   * rewrite from ever leaving as many samples as it found.
   * <p>
   * A group folds to two rows at most, so one of three samples is reduced. One of two is reduced unless the fold keeps both, which
   * the very {@link Fold} of the pass says from their values (issue #12580): the mean row of the real samples and the row of the
   * staleness marker of a series that ended in the bucket.
   */
  private boolean hasSamplesSharingAGroupAnyOrder(final BlockEntry entry, final long[] timestamps, final DownsampleGrid grid,
      final int[] tagCols, final int[] numericCols) throws IOException {
    final Object[][] tagData = readTagColumns(entry, tagCols);
    // per group, the first two samples: {first, second}, -1 while there is no second
    final Map<List<Object>, int[]> groups = new HashMap<>(timestamps.length * 2);
    boolean pairs = false;
    for (int i = 0; i < timestamps.length; i++) {
      final List<Object> group = new ArrayList<>(tagCols.length + 1);
      group.add(TimeBucketGrid.bucketStart(timestamps[i], grid.granularityMs(), grid.offsetMs()));
      for (int t = 0; t < tagCols.length; t++)
        group.add(canonicalStoredValue(columns.get(tagCols[t]), tagData[t][i]));
      final int[] members = groups.get(group);
      if (members == null)
        groups.put(group, new int[] { i, -1 });
      else if (members[1] < 0) {
        members[1] = i;
        pairs = true;
      } else
        return true;
    }
    if (!pairs)
      return false;
    if (!canHoldAStalenessMarker(numericCols))
      return true;

    final boolean[] integralField = integralFields(numericCols);
    // not through the decoded-column cache, for the reason the timestamps are not (see hasSamplesSharingAGroup)
    final double[][] numData = new double[numericCols.length][];
    final IntegralColumn[] intData = new IntegralColumn[numericCols.length];
    for (int n = 0; n < numericCols.length; n++) {
      if (integralField[n])
        intData[n] = IntegralColumn.decode(readBytes(entry.columnOffsets[numericCols[n]], entry.columnSizes[numericCols[n]]));
      else
        numData[n] = decodeDoubleColumn(entry, numericCols[n]);
    }
    for (final int[] members : groups.values()) {
      if (members[1] < 0)
        continue;
      final Fold fold = new Fold(numericCols.length * 2, true);
      foldSample(fold, integralField, numData, intData, timestamps[members[0]], members[0]);
      foldSample(fold, integralField, numData, intData, timestamps[members[1]], members[1]);
      if (fold.rowCount() < 2)
        return true;
    }
    return false;
  }

  /** The numeric columns a downsampling pass folds, as {@code TimeSeriesEngine.applyDownsampling} names them: all but the timestamp and the tags. */
  private int[] numericColumnsOf(final int tsColIdx, final int[] tagCols) {
    final boolean[] excluded = new boolean[columns.size()];
    excluded[tsColIdx] = true;
    for (final int tagCol : tagCols)
      excluded[tagCol] = true;
    int count = 0;
    for (final boolean e : excluded)
      if (!e)
        count++;
    final int[] numericCols = new int[count];
    for (int c = 0, next = 0; c < excluded.length; c++)
      if (!excluded[c])
        numericCols[next++] = c;
    return numericCols;
  }

  /** Per numeric column, whether it is folded as an exact integer (issue #9718) rather than as a double. */
  private boolean[] integralFields(final int[] numericCols) {
    final boolean[] integralField = new boolean[numericCols.length];
    for (int n = 0; n < numericCols.length; n++)
      integralField[n] = columns.get(numericCols[n]).storesExactIntegers();
    return integralField;
  }

  private static boolean hasFloatingField(final boolean[] integralField) {
    for (final boolean integral : integralField)
      if (!integral)
        return true;
    return false;
  }

  /** Folds every numeric field of sample {@code i}, taken at {@code ts}, into {@code fold}: a sample with no value is no sample. */
  private static void foldSample(final Fold fold, final boolean[] integralField, final double[][] numData, final IntegralColumn[] intData,
      final long ts, final int i) {
    for (int n = 0; n < integralField.length; n++) {
      if (integralField[n]) {
        if (!intData[n].isNull(i))
          fold.addIntegral(n, intData[n].values[i]);
      } else
        fold.addFloating(n, ts, numData[n][i]);
    }
  }

  /** The tag columns of {@code entry}, each decoded through the codec it was written with, as {@code [tag][sample]}. */
  private Object[][] readTagColumns(final BlockEntry entry, final int[] tagCols) throws IOException {
    final Object[][] tagData = new Object[tagCols.length][];
    for (int t = 0; t < tagCols.length; t++)
      tagData[t] = decodeColumn(columns.get(tagCols[t]), readBytes(entry.columnOffsets[tagCols[t]], entry.columnSizes[tagCols[t]]));
    return tagData;
  }

  /** The tag values of sample {@code row}, canonicalised, as one object that equals the one of another sample of the same group. */
  private Object groupOf(final Object[][] tagData, final int[] tagCols, final int row) {
    if (tagCols.length == 1)
      return canonicalStoredValue(columns.get(tagCols[0]), tagData[0][row]);
    final Object[] values = new Object[tagCols.length];
    for (int t = 0; t < tagCols.length; t++)
      values[t] = canonicalStoredValue(columns.get(tagCols[t]), tagData[t][row]);
    return Arrays.asList(values);
  }

  /**
   * The sum and the count of every numeric field of one (tag set, bucket) a downsampling pass is folding, and the exact total of
   * every integral one.
   */
  private static final class Fold {
    /** {@code [sum0, count0, sum1, count1, ...]}: the sum is the double one for a floating-point field and unused for an integral one. */
    final double[] acc;
    /** Per integral field, the two words of its exact total (issue #9718); allocated by the first integral sample. */
    long[]         exact;
    /**
     * Per floating-point field, {@code [newest real sample, newest staleness marker]} by timestamp, {@link Long#MIN_VALUE} for none
     * (issue #12580): whether the field's series ENDED in the bucket, which the mean of its real samples cannot say. By timestamp and
     * not by the order of the fold, because the blocks of a pass may overlap. Null when no field is a floating-point one.
     */
    final long[]   newest;

    Fold(final int accSize, final boolean floatingFields) {
      acc = new double[accSize];
      if (floatingFields) {
        newest = new long[accSize];
        Arrays.fill(newest, Long.MIN_VALUE);
      } else
        newest = null;
    }

    /**
     * Folds the sample at {@code ts} of floating-point field {@code n}. The mean is the one of the REAL samples (issue #7089): a NaN
     * neither poisons the sum nor counts toward the denominator, the same policy the aggregation push-down applies. The staleness
     * marker is a NaN too, but it says the series ended, so it is remembered by its timestamp (issue #12580).
     */
    void addFloating(final int n, final long ts, final double value) {
      if (Double.isNaN(value)) {
        if (TimeSeriesNaN.isStaleMarker(value))
          newest[n * 2 + 1] = Math.max(newest[n * 2 + 1], ts);
        return;
      }
      acc[n * 2] += value;
      acc[n * 2 + 1] += 1.0;
      newest[n * 2] = Math.max(newest[n * 2], ts);
    }

    /** Folds a value of integral field {@code n}: its exact total, and its count. */
    void addIntegral(final int n, final long value) {
      if (exact == null)
        exact = new long[acc.length];
      ExactLongSum.add(exact, n * 2, value);
      acc[n * 2 + 1] += 1.0;
    }

    /**
     * Whether the series of floating-point field {@code n} ended in the bucket: its newest sample is the staleness marker. A real
     * sample at the very timestamp of the marker does not take it back: the marker is the last word on that instant, as it is for the
     * raw samples, whose newest sample PromQL picks by timestamp.
     */
    boolean ended(final int n) {
      return newest != null && newest[n * 2 + 1] != Long.MIN_VALUE && newest[n * 2 + 1] >= newest[n * 2];
    }

    /** Whether the series of some floating-point field ended in the bucket. */
    boolean anyEnded() {
      if (newest != null)
        for (int n = 0; n < newest.length / 2; n++)
          if (ended(n))
            return true;
      return false;
    }

    /**
     * How many rows the bucket downsamples to: the mean row of the real samples, the row of the staleness markers, or both (issue
     * #12580). The rows {@link DownsampleSweep#row} and {@link DownsampleSweep#markerRow} build, counted the same way, so the test of
     * whether a pass reduces a block ({@link #hasSamplesSharingAGroup}) cannot disagree with what the pass writes.
     */
    int rowCount() {
      if (!anyEnded())
        return 1;
      return hasValue() ? 2 : 1;
    }

    /** The timestamp of the newest staleness marker of field {@code n}. */
    long newestMarker(final int n) {
      return newest[n * 2 + 1];
    }

    /** Whether some field holds a real sample, which is what the bucket's mean row is made of. */
    boolean hasValue() {
      for (int i = 1; i < acc.length; i += 2)
        if (acc[i] > 0)
          return true;
      return false;
    }
  }

  /**
   * The state of one {@link #downsampleBlocks} pass (issue #12586): the (tag set, bucket) accumulators that a block still to come can
   * reach, in ascending bucket order, folded from the blocks read so far. A bucket leaves it - as a row, in ascending order - when it
   * is closed, so what it holds is bounded by the blocks that overlap in time, not by the length of the history.
   */
  private final class DownsampleSweep {
    private final long                                   granularityMs;
    private final long                                   gridOffsetMs;
    private final int                                    tsColIdx;
    private final int[]                                  tagCols;
    private final ColumnDefinition[]                     tagDefs;
    private final int[]                                  numericCols;
    // An integral field is averaged exactly, as longs (issue #9718): the double sum rounded a total past 2^53, and the mean of
    // such samples - epoch nanoseconds, 64-bit ids - came out as a different sample
    private final boolean[]                              integralField;
    private final boolean                                floatingFields;
    private final int                                    accSize;
    // bucket start -> tag values -> fold. The tag values are held in their STORED form, not their text: the row rebuilt from them is
    // handed straight back to compressColumn, which reads a SIMPLE8B or GORILLA_XOR column's value as a Number (issue #7711). A List
    // is the key because a tag value may contain a null byte, which a joined String would not tell apart
    private final TreeMap<Long, Map<List<Object>, Fold>> open = new TreeMap<>();
    private       int                                    live;
    private       int                                    peak;
    // the start of the first bucket that may still be open: a sample below it means a block lied about its first timestamp
    private       long                                   closedBelow = Long.MIN_VALUE;

    DownsampleSweep(final long granularityMs, final long gridOffsetMs, final int tsColIdx, final List<Integer> tagColIndices,
        final List<Integer> numericColIndices) {
      this.granularityMs = granularityMs;
      this.gridOffsetMs = gridOffsetMs;
      this.tsColIdx = tsColIdx;
      tagCols = new int[tagColIndices.size()];
      tagDefs = new ColumnDefinition[tagCols.length];
      for (int t = 0; t < tagCols.length; t++) {
        tagCols[t] = tagColIndices.get(t);
        tagDefs[t] = columns.get(tagCols[t]);
      }
      numericCols = toIntArray(numericColIndices);
      integralField = integralFields(numericCols);
      floatingFields = hasFloatingField(integralField);
      accSize = numericCols.length * 2; // sum + count per numeric field
    }

    /** The most accumulators the pass held at once. */
    int peakAccumulators() {
      return peak;
    }

    /**
     * Folds every sample of {@code entry} into the accumulator of its (tag set, bucket), decoding the compressed columns {@code bytes}
     * the pass read from it. Not through the decoded-column cache: the pass reads each block once, and the history it reads would
     * push the blocks the queries are using out of the cache, which the swap then clears anyway.
     */
    void add(final BlockEntry entry, final byte[][] bytes) throws IOException {
      final int numFields = numericCols.length;
      final long[] timestamps = DeltaOfDeltaCodec.decode(bytes[tsColIdx]);

      // Decompress tag columns THROUGH THE CODEC EACH WAS WRITTEN WITH (issue #7711). This used to decode only a
      // DICTIONARY column and yield an array of nulls for anything else - not a failure to read but a discard:
      // the grouping key below turns every null into "", so every distinct value of a tag column carrying an
      // explicit SIMPLE8B or GORILLA_XOR codec collapsed into ONE group and the rewritten blocks carried "" where
      // the tag value had been. The recomputed distinct-value declaration was built from those same rewritten
      // rows, so it agreed with the damage and checkDictionaryColumn could not see it either.
      final Object[][] tagData = new Object[tagCols.length][];
      for (int t = 0; t < tagCols.length; t++)
        tagData[t] = decodeColumn(tagDefs[t], bytes[tagCols[t]]);

      // Decompress numeric columns: an integral one as longs, nulls included
      final double[][] numData = new double[numFields][];
      final IntegralColumn[] intData = new IntegralColumn[numFields];
      for (int n = 0; n < numFields; n++) {
        if (integralField[n])
          intData[n] = (IntegralColumn) decodeRawColumn(numericCols[n], bytes[numericCols[n]]);
        else
          numData[n] = decompressDoubleColumnFromBytes(bytes[numericCols[n]], numericCols[n]);
      }

      // Group samples by (tag values, bucket). Consecutive samples of a block mostly belong to the group the previous one did, and
      // then share its accumulator without building a key
      Fold fold = null;
      long foldBucket = 0L;
      List<Object> foldKey = null;
      for (int i = 0; i < timestamps.length; i++) {
        final long bucketTs = TimeBucketGrid.bucketStart(timestamps[i], granularityMs, gridOffsetMs);

        if (fold == null || bucketTs != foldBucket || !sameTagValues(foldKey, tagData, i)) {
          if (bucketTs < closedBelow)
            throw new IOException("Sealed block at offset " + entry.blockStartOffset + " declares " + entry.minTimestamp
                + " as its first timestamp but holds the sample " + timestamps[i] + ": downsampling, which folds the blocks in the order of"
                + " their first timestamp, cannot fold it into a bucket it has already closed");

          // Build tag key as a List to avoid ambiguity with null bytes in tag values. Each element is the value
          // CANONICALISED the way its column stores it, so two rows that would be written identically are one
          // group: without that a DICTIONARY column's null and "" - which compressColumn writes the same way -
          // would produce two groups whose rewritten rows are indistinguishable.
          final List<Object> tagKey = new ArrayList<>(tagCols.length);
          for (int t = 0; t < tagCols.length; t++)
            tagKey.add(canonicalStoredValue(tagDefs[t], tagData[t][i]));
          fold = foldOf(bucketTs, tagKey);
          foldBucket = bucketTs;
          foldKey = tagKey;
        }

        foldSample(fold, integralField, numData, intData, timestamps[i], i);
      }
      // the most a block adds: draining only ever takes accumulators away
      peak = Math.max(peak, live);
    }

    private boolean sameTagValues(final List<Object> key, final Object[][] tagData, final int row) {
      for (int t = 0; t < tagCols.length; t++)
        if (!Objects.equals(key.get(t), canonicalStoredValue(tagDefs[t], tagData[t][row])))
          return false;
      return true;
    }

    private Fold foldOf(final long bucketTs, final List<Object> tagKey) {
      final Long bucket = bucketTs;
      Map<List<Object>, Fold> tags = open.get(bucket);
      if (tags == null) {
        tags = new HashMap<>();
        open.put(bucket, tags);
      }
      Fold fold = tags.get(tagKey);
      if (fold == null) {
        fold = new Fold(accSize, floatingFields);
        tags.put(tagKey, fold);
        live++;
      }
      return fold;
    }

    /**
     * Turns into rows, ascending by bucket, every bucket that no block starting at {@code nextMinTimestamp} or later can reach: those
     * that end at or before the start of the bucket {@code nextMinTimestamp} falls in.
     */
    void closeBucketsBefore(final long nextMinTimestamp, final List<Object[]> rows) {
      final long start = TimeBucketGrid.bucketStart(nextMinTimestamp, granularityMs, gridOffsetMs);
      // A bucket start the grid cannot represent - a timestamp within one bucket of Long.MIN_VALUE - is answered modulo 2^64: it sorts
      // AFTER every other bucket, so no bucket is known to be final before it
      if (start > nextMinTimestamp)
        return;
      closedBelow = Math.max(closedBelow, start);
      while (!open.isEmpty() && open.firstKey() < start)
        closeFirstBucket(rows);
    }

    /** Turns into rows, ascending by bucket, every bucket that is still open: the last block has been read. */
    void closeAllBuckets(final List<Object[]> rows) {
      while (!open.isEmpty())
        closeFirstBucket(rows);
    }

    /**
     * Turns the first open bucket into its rows. A (tag set, bucket) whose series ended in it (issue #12580) adds the row of its
     * staleness markers, at the timestamp of the newest one, after the mean row of its real samples if it had any: the end of the
     * series is where it was, so PromQL drops the series from there on as it did on the raw samples, and the mean is kept for the
     * evaluations before it. The marker rows of the bucket come after its mean rows, which are all at the bucket start, and in their
     * timestamp order, so the rows stay in ascending timestamp order: a block is binary-searched by timestamp.
     */
    private void closeFirstBucket(final List<Object[]> rows) {
      final Map.Entry<Long, Map<List<Object>, Fold>> bucket = open.pollFirstEntry();
      final long bucketTs = bucket.getKey();
      List<Object[]> markerRows = null;
      for (final Map.Entry<List<Object>, Fold> tag : bucket.getValue().entrySet()) {
        final Fold fold = tag.getValue();
        if (!fold.anyEnded()) {
          rows.add(row(tag.getKey(), bucketTs, fold));
          continue;
        }
        if (fold.hasValue())
          rows.add(row(tag.getKey(), bucketTs, fold));
        if (markerRows == null)
          markerRows = new ArrayList<>();
        markerRows.add(markerRow(tag.getKey(), fold));
      }
      if (markerRows != null) {
        markerRows.sort(Comparator.comparingLong(row -> (long) row[tsColIdx]));
        rows.addAll(markerRows);
      }
      live -= bucket.getValue().size();
    }

    /**
     * The row of the staleness markers of {@code fold} (issue #12580): every field whose series ended holds the marker, every other
     * one holds no value, at the timestamp of the newest marker.
     */
    private Object[] markerRow(final List<Object> tagParts, final Fold fold) {
      final Object[] row = new Object[columns.size()];
      long ts = Long.MIN_VALUE;
      for (int t = 0; t < tagCols.length; t++)
        row[tagCols[t]] = tagParts.get(t);
      for (int n = 0; n < numericCols.length; n++) {
        if (integralField[n])
          continue; // null: no value
        if (fold.ended(n)) {
          row[numericCols[n]] = TimeSeriesNaN.STALE_MARKER;
          ts = Math.max(ts, fold.newestMarker(n));
        } else
          row[numericCols[n]] = TimeSeriesNaN.ABSENT;
      }
      row[tsColIdx] = ts;
      return row;
    }

    /** The row {@code fold} downsamples to: {@code [timestamp, tag0, tag1, ..., field0, field1, ...]}, ordered by column index. */
    private Object[] row(final List<Object> tagParts, final long bucketTs, final Fold fold) {
      final Object[] row = new Object[columns.size()];
      row[tsColIdx] = bucketTs;
      // tagParts has one entry per tag column by construction, in the same order.
      for (int t = 0; t < tagCols.length; t++)
        row[tagCols[t]] = tagParts.get(t);
      for (int n = 0; n < numericCols.length; n++) {
        final double count = fold.acc[n * 2 + 1];
        if (integralField[n]) {
          // The exact mean of the samples that carry a value, truncated toward zero as the double mean's long was, and a
          // sample with no value - not a zero - when none did (issue #9721)
          row[numericCols[n]] = count > 0 ? ExactLongSum.truncatedAverage(fold.exact[n * 2], fold.exact[n * 2 + 1], (long) count) : null;
          continue;
        }
        // A bucket that held no real sample is downsampled to the absent marker, not to a zero that would read
        // as a measurement.
        row[numericCols[n]] = count > 0 ? fold.acc[n * 2] / count : TimeSeriesNaN.ABSENT;
      }
      return row;
    }
  }

  /**
   * The blocks a downsampling pass writes (issue #12586), built from the rows the sweep closes as they come: a row waits in
   * {@link #pending} only until it has {@code MAX_BLOCK_SIZE - 1} others to be compressed with, so the pass holds the compressed
   * blocks and less than one block of rows, never every row. The rows come in ascending bucket order, so the blocks are cut exactly
   * where they were when the rows were sorted once at the end.
   */
  private final class DownsampledBlocks implements NewBlocks {
    private final int             tsColIdx;
    private final long            granularityMs;
    /** The rows closed and not yet in a block, in ascending timestamp order: the sweep appends to it. */
    final         List<Object[]>  pending = new ArrayList<>();
    private final List<NewBlock>  blocks  = new ArrayList<>();
    private final List<long[]>    metas   = new ArrayList<>(); // [minTs, maxTs, sampleCount]

    DownsampledBlocks(final int tsColIdx, final long granularityMs) {
      this.tsColIdx = tsColIdx;
      this.granularityMs = granularityMs;
    }

    /** Compresses every full block of {@code pending} and keeps the rows that are left. */
    void sealFullBlocks() throws IOException {
      int from = 0;
      while (pending.size() - from >= MAX_BLOCK_SIZE) {
        seal(from, from + MAX_BLOCK_SIZE);
        from += MAX_BLOCK_SIZE;
      }
      if (from > 0)
        pending.subList(0, from).clear();
    }

    /** Compresses the rows that are left once the last block has been read: the one block that may be short. */
    void sealRemainder() throws IOException {
      if (!pending.isEmpty()) {
        seal(0, pending.size());
        pending.clear();
      }
    }

    /** Builds the block of {@code pending[from, to)}. */
    private void seal(final int from, final int to) throws IOException {
      final int colCount = columns.size();
      final int chunkLen = to - from;

      // Extract timestamps for this chunk
      final long[] chunkTs = new long[chunkLen];
      for (int i = 0; i < chunkLen; i++)
        chunkTs[i] = (long) pending.get(from + i)[tsColIdx];

      // Per-column stats
      final StatsBuilder stats = new StatsBuilder(columns);

      final byte[][] compressedCols = new byte[colCount][];
      for (int c = 0; c < colCount; c++) {
        if (c == tsColIdx) {
          compressedCols[c] = DeltaOfDeltaCodec.encode(chunkTs);
        } else {
          final Object[] chunkValues = new Object[chunkLen];
          for (int i = 0; i < chunkLen; i++)
            chunkValues[i] = pending.get(from + i)[c];
          compressedCols[c] = compressColumn(columns.get(c), chunkValues);

          // Compute stats for numeric columns
          if (hasNumericStats(c))
            stats.add(c, chunkValues);
        }
      }

      // Collect distinct tag values for this chunk
      final String[][] chunkTagDV = new String[colCount][];
      for (int c = 0; c < colCount; c++) {
        if (columns.get(c).getRole() == ColumnDefinition.ColumnRole.TAG) {
          final LinkedHashSet<String> distinctSet = new LinkedHashSet<>();
          for (int i = from; i < to; i++) {
            final Object val = pending.get(i)[c];
            distinctSet.add(TimeSeriesNaN.dictionaryText(val));
          }
          chunkTagDV[c] = distinctSet.toArray(new String[0]);
        }
      }

      // Mark the block so future cycles at the same (or finer) granularity skip it
      blocks.add(new NewBlock(compressedCols, stats.build(), chunkTagDV, granularityMs));
      metas.add(new long[] { chunkTs[0], chunkTs[chunkLen - 1], chunkLen });
    }

    @Override
    public int size() {
      return blocks.size();
    }

    @Override
    public long[] meta(final int index) {
      return metas.get(index);
    }

    @Override
    public NewBlock build(final int index) {
      return blocks.get(index);
    }
  }

  /**
   * What {@link #prepareMerge} wrote to {@code .ts.sealed.merge.tmp} and {@link #commitMerge} installs (issue #8794).
   *
   * @param newDirectory     the block directory of the temp file
   * @param directoryVersion the {@link #directoryVersion} the temp file was derived from: the commit installs it only
   *                         if the live directory still is that one
   * @param blocksBefore     blocks in the live directory when the plan was made
   * @param links            how each merged block was assembled, for the walks in flight when the plan lands (issue #9488)
   */
  record MergePlan(List<BlockEntry> newDirectory, int directoryVersion, int blocksBefore, List<MergeLink> links) {
  }

  /**
   * Plans which runs of adjacent blocks {@link #prepareMerge} folds together, as {@code [from, to)} index pairs into
   * {@code blocks} (issue #8794).
   * <p>
   * A run is made of blocks that are NOT full, in directory (minTimestamp) order, whose samples together fit one block
   * of {@code targetSamples}. A block joins a run only if it was downsampled to the same granularity (the marker is a
   * per-block property that the rewrite carries) and, when the type aligns its compaction to a bucket interval, if the
   * run still sits inside one bucket: those type options exist so that a block never straddles a boundary, and the
   * merge must not undo that. A run of one block is not a merge and is not reported.
   */
  // The bucket check uses the epoch grid on purpose: that is the grid compaction aligns its blocks to, whatever offset queries use.
  static List<int[]> planMergeGroups(final List<BlockEntry> blocks, final int targetSamples, final long bucketIntervalMs) {
    final List<int[]> groups = new ArrayList<>();
    int start = -1;
    long samples = 0;
    long groupMin = 0;
    long groupMax = 0;
    long granularity = 0;
    for (int i = 0, size = blocks.size(); i < size; i++) {
      final BlockEntry b = blocks.get(i);
      final boolean eligible = b.sampleCount < targetSamples
          && (bucketIntervalMs <= 0 || Math.floorDiv(b.minTimestamp, bucketIntervalMs) == Math.floorDiv(b.maxTimestamp, bucketIntervalMs));
      if (!eligible) {
        if (start >= 0 && i - start >= 2)
          groups.add(new int[] { start, i });
        start = -1;
        continue;
      }

      if (start >= 0 && samples + b.sampleCount <= targetSamples && b.downsampledGranularityMs == granularity
          && (bucketIntervalMs <= 0 || Math.floorDiv(Math.min(groupMin, b.minTimestamp), bucketIntervalMs) == Math.floorDiv(
          Math.max(groupMax, b.maxTimestamp), bucketIntervalMs))) {
        samples += b.sampleCount;
        groupMin = Math.min(groupMin, b.minTimestamp);
        groupMax = Math.max(groupMax, b.maxTimestamp);
        continue;
      }

      if (start >= 0 && i - start >= 2)
        groups.add(new int[] { start, i });
      start = i;
      samples = b.sampleCount;
      groupMin = b.minTimestamp;
      groupMax = b.maxTimestamp;
      granularity = b.downsampledGranularityMs;
    }
    if (start >= 0 && blocks.size() - start >= 2)
      groups.add(new int[] { start, blocks.size() });
    return groups;
  }

  /**
   * Lock-free phase of merging small blocks (issue #8794): writes a copy of the sealed file to
   * {@code .ts.sealed.merge.tmp} in which every run {@link #planMergeGroups} found is ONE block, and returns what
   * {@link #commitMerge} needs to install it, or {@code null} when there is nothing to merge.
   * <p>
   * Lossless by construction: the rows of a run are decoded through the codec each column was written with, ordered by
   * timestamp (stably, so equal timestamps keep their block order) and encoded again, and the block's statistics and
   * declared tag values are recomputed from those rows with the same helpers the compaction and the downsample use.
   * A run that would need more distinct values than a dictionary can hold is left as it is.
   * <p>
   * Blocks the merge does not touch are copied byte for byte, as every rewrite of this file does, so the cost of a pass
   * is the size of the file plus the re-encoding of the runs - which are at most one block each, since the target is
   * the block size. The directory lock is held one block at a time, and only to read it: the caller holds no lock
   * that appends need while the file is written. If anything rewrote the store meanwhile, the next read notices the
   * version moved and the whole pass is dropped, to be retried by the next maintenance tick.
   * <p>
   * The temp file is the merge's own, but the directory it installs is planned against a snapshot, so the caller serialises
   * merges with every other rewrite of the sealed file ({@code TimeSeriesShard.compactionMutex}).
   */
  MergePlan prepareMerge(final int targetSamples, final long bucketIntervalMs, final int minBlocksSaved) throws IOException {
    final List<BlockEntry> snapshot;
    final int version;
    directoryLock.readLock().lock();
    try {
      snapshot = new ArrayList<>(blockDirectory);
      version = directoryVersion;
    } finally {
      directoryLock.readLock().unlock();
    }

    final List<int[]> groups = planMergeGroups(snapshot, targetSamples, bucketIntervalMs);
    // A pass copies the whole file and, under HA, ships it: only worth it when it removes enough blocks
    int blocksSaved = 0;
    for (final int[] group : groups)
      blocksSaved += group[1] - group[0] - 1;
    if (groups.isEmpty() || blocksSaved < Math.max(1, minBlocksSaved))
      return null;

    final int colCount = columns.size();
    final int tsColIdx = findTimestampColumnIndex();
    final String tempPath = basePath + MERGE_TEMP_SUFFIX;
    final List<BlockEntry> newDirectory = new ArrayList<>(snapshot.size());
    final List<MergeLink> links = new ArrayList<>(groups.size());
    boolean complete = false;
    try (final RandomAccessFile tempFile = openTempFileForRewrite(tempPath, colCount)) {
      int groupIdx = 0;
      int i = 0;
      while (i < snapshot.size()) {
        if (groupIdx < groups.size() && groups.get(groupIdx)[0] == i) {
          final int[] group = groups.get(groupIdx++);
          final List<BlockEntry> run = snapshot.subList(group[0], group[1]);
          final List<byte[][]> runBytes = new ArrayList<>(run.size());
          for (final BlockEntry entry : run) {
            final byte[][] bytes = readBlockColumnsIfUnchanged(entry, version);
            if (bytes == null)
              return null;
            runBytes.add(bytes);
          }
          if (!writeMergedRun(tempFile, run, runBytes, tsColIdx, newDirectory, links))
            // too many distinct values for one dictionary: keep the blocks of this run as they are
            for (int r = 0; r < run.size(); r++)
              newDirectory.add(writeRetainedBlock(tempFile, run.get(r), runBytes.get(r), colCount));
          i = group[1];
        } else {
          final BlockEntry entry = snapshot.get(i++);
          final byte[][] bytes = readBlockColumnsIfUnchanged(entry, version);
          if (bytes == null)
            return null;
          newDirectory.add(writeRetainedBlock(tempFile, entry, bytes, colCount));
        }
      }
      complete = true;
    } finally {
      if (!complete)
        deleteMergeTempFileIfExists();
    }
    return new MergePlan(newDirectory, version, snapshot.size(), links);
  }

  /**
   * The compressed columns of one block, read under the directory read lock and only if the directory still is the one
   * the merge was planned against; {@code null} when it moved. The block is CRC-checked ({@link #readCheckedColumns}), whether the
   * pass decodes and re-encodes it (a merge, a fold) or copies it as it is (the blocks a downsampling pass keeps): either way the
   * block is written with a CRC computed over what was read, and a damaged block that went through unchecked would be laundered
   * into a healthy-looking one.
   */
  private byte[][] readBlockColumnsIfUnchanged(final BlockEntry entry, final int version) throws IOException {
    directoryLock.readLock().lock();
    try {
      // a store closed since the plan was made is dropped like one that moved, rather than read through its closed channel
      if (closed || directoryVersion != version)
        return null;
      return readCheckedColumns(entry);
    } finally {
      directoryLock.readLock().unlock();
    }
  }

  /**
   * Decodes the blocks of one run, writes them as a single block to the temp file and adds its entry to
   * {@code target}. Returns {@code false}, writing nothing, when the rows do not fit one block.
   */
  private boolean writeMergedRun(final RandomAccessFile tempFile, final List<BlockEntry> run, final List<byte[][]> runBytes,
      final int tsColIdx, final List<BlockEntry> target, final List<MergeLink> links) throws IOException {
    final int colCount = columns.size();
    int total = 0;
    for (final BlockEntry entry : run)
      total += entry.sampleCount;

    long[] ts = new long[total];
    Object[][] values = new Object[colCount][];
    for (int c = 0; c < colCount; c++)
      if (c != tsColIdx)
        values[c] = new Object[total];

    int offset = 0;
    for (int r = 0; r < run.size(); r++) {
      final BlockEntry entry = run.get(r);
      final byte[][] bytes = runBytes.get(r);
      final long[] blockTs = DeltaOfDeltaCodec.decode(bytes[tsColIdx]);
      if (blockTs.length != entry.sampleCount)
        throw new IOException("Sealed block at offset " + entry.blockStartOffset + " declares " + entry.sampleCount
            + " sample(s) but its timestamps decode to " + blockTs.length);
      System.arraycopy(blockTs, 0, ts, offset, blockTs.length);
      for (int c = 0; c < colCount; c++) {
        if (c == tsColIdx)
          continue;
        final Object[] decoded = decodeColumn(columns.get(c), bytes[c]);
        if (decoded.length != entry.sampleCount)
          throw new IOException("Sealed block at offset " + entry.blockStartOffset + " declares " + entry.sampleCount
              + " sample(s) but column '" + columns.get(c).getName() + "' decodes to " + decoded.length);
        System.arraycopy(decoded, 0, values[c], offset, decoded.length);
      }
      offset += blockTs.length;
    }

    boolean sorted = true;
    for (int i = 1; i < total && sorted; i++)
      sorted = ts[i - 1] <= ts[i];
    int[] order = null;
    if (!sorted) {
      order = TimeSeriesShard.sortIndices(ts);
      ts = TimeSeriesShard.applyOrder(ts, order);
      for (int c = 0; c < colCount; c++)
        if (c != tsColIdx)
          values[c] = TimeSeriesShard.applyOrderObjects(values[c], order);
    }

    // The distinct values as the write path declares them, and the ONE instance of each: the strings are drawn from
    // the declarations of the blocks being merged, so the merged block shares them with its neighbours (issue #8793)
    final Map<String, String> canonical = new HashMap<>();
    for (final BlockEntry entry : run)
      if (entry.tagDistinctValues != null)
        for (final String[] declared : entry.tagDistinctValues)
          if (declared != null)
            for (final String v : declared)
              canonical.putIfAbsent(v, v);

    final byte[][] compressedCols = new byte[colCount][];
    final StatsBuilder stats = new StatsBuilder(columns);
    final String[][] tagDistinctValues = new String[colCount][];
    for (int c = 0; c < colCount; c++) {
      final ColumnDefinition column = columns.get(c);
      if (c == tsColIdx) {
        compressedCols[c] = DeltaOfDeltaCodec.encode(ts);
        continue;
      }
      if (column.getCompressionHint() == TimeSeriesCodec.DICTIONARY) {
        final HashSet<Object> distinct = new HashSet<>();
        for (final Object v : values[c])
          distinct.add(v != null ? v : "");
        if (distinct.size() > DictionaryCodec.MAX_DICTIONARY_SIZE)
          return false;
      }
      compressedCols[c] = compressColumn(column, values[c]);
      if (hasNumericStats(c))
        stats.add(c, values[c]);
      if (column.getRole() == ColumnDefinition.ColumnRole.TAG) {
        final LinkedHashSet<String> distinctSet = new LinkedHashSet<>();
        for (final Object v : values[c]) {
          final String text = TimeSeriesNaN.dictionaryText(v);
          final String shared = canonical.get(text);
          distinctSet.add(shared != null ? shared : text);
        }
        tagDistinctValues[c] = distinctSet.toArray(new String[0]);
      }
    }

    // every block of a run has the same marker (planMergeGroups), and the merged block keeps it
    final BlockEntry merged = writeNewBlockToFile(tempFile, total, ts[0], ts[total - 1], compressedCols, stats.build(), colCount,
        tagDistinctValues, newBlockId(), run.getFirst().downsampledGranularityMs);
    target.add(merged);
    recordMergeLink(links, merged, run, order);
    return true;
  }

  /**
   * Notes how {@code merged} was assembled so a walk in flight when it lands can follow it (issue #9488). Skipped when a
   * source has no identity (a block read from a pre-#8043 file): the walk cannot name it, so it is refused as before.
   */
  private static void recordMergeLink(final List<MergeLink> links, final BlockEntry merged, final List<BlockEntry> run,
      final int[] order) {
    final long[] sourceIds = new long[run.size()];
    final int[] sourceSizes = new int[run.size()];
    for (int i = 0; i < sourceIds.length; i++) {
      final BlockEntry source = run.get(i);
      if (source.blockId == BlockEntry.NO_BLOCK_ID)
        return;
      sourceIds[i] = source.blockId;
      sourceSizes[i] = source.sampleCount;
    }
    links.add(new MergeLink(merged, sourceIds, sourceSizes, order, 0));
  }

  /**
   * Installs the temp file {@link #prepareMerge} wrote, if the store still is the one it was derived from; otherwise
   * drops it and answers {@code false} (issue #8794). Same swap as a compaction's, plus the mark a walk in flight reads
   * to tell "merged away" from "retired" (see {@link #mergeEpoch}).
   * <p>
   * Caller holds the shard's compaction write lock, which keeps appenders and the HA install out for the duration of
   * the swap.
   */
  boolean commitMerge(final MergePlan plan) throws IOException {
    directoryLock.writeLock().lock();
    try {
      // a store dropped since the plan was made is not the one it was derived from either (issue #10867): installing the merge
      // would re-create the file the drop deleted, for the next type of that name to adopt
      if (closed || directoryVersion != plan.directoryVersion()) {
        // a no-op for a closed store, whose temp path may belong to a store created since (see openTempFile())
        deleteMergeTempFileIfExists();
        return false;
      }
      // the epoch and the ledger move with the directory, even when the header write that follows the install fails
      commitTempFile(plan.newDirectory(), basePath + MERGE_TEMP_SUFFIX, () -> appendToMergeLedger(plan.links()));
      return true;
    } finally {
      directoryLock.writeLock().unlock();
    }
  }

  /**
   * Publishes the links of a rewrite a walk in flight can follow - a merge of small blocks, a retention trim - and moves the
   * counter that tells such a walk to look for them (issue #9488). Under the directory write lock, once the rewrite has landed.
   */
  private void appendToMergeLedger(final List<MergeLink> links) {
    ++mergeEpoch;
    // links before next: a walk that sees the new node must find the links of the merge that created it
    final MergeLedger appended = new MergeLedger();
    mergeLedger.links = links;
    mergeLedger.next = appended;
    mergeLedger = appended;
  }

  /**
   * Rewrites the sealed file, copying retained blocks as raw bytes and appending new blocks.
   * Blocks are written in ascending minTimestamp order so that the on-disk layout matches
   * the in-memory block directory, preserving binary search correctness after a restart.
   * Uses atomic tmp-file rename.
   */
  private void rewriteWithBlocks(final List<BlockEntry> retained,
      final List<byte[][]> newCompressed, final List<long[]> newMeta, final List<BlockStats> newStats,
      final List<String[][]> newTagDistinctValues, final long newBlocksGranularityMs) throws IOException {
    rewriteWithBlocks(retained, newCompressed, newMeta, newStats, newTagDistinctValues, null, newBlocksGranularityMs);
  }

  /**
   * @param newBlocksGranularities the downsampling granularity of each new block, or {@code null} to give all of them
   *                               {@code newBlocksGranularityMs}: a block rebuilt from a downsampled one is as coarse as it was
   */
  private void rewriteWithBlocks(final List<BlockEntry> retained,
      final List<byte[][]> newCompressed, final List<long[]> newMeta, final List<BlockStats> newStats,
      final List<String[][]> newTagDistinctValues, final long[] newBlocksGranularities, final long newBlocksGranularityMs)
      throws IOException {
    rewriteWithBlocks(retained, new NewBlocks() {
      @Override
      public int size() {
        return newCompressed.size();
      }

      @Override
      public long[] meta(final int index) {
        return newMeta.get(index);
      }

      @Override
      public NewBlock build(final int index) {
        return new NewBlock(newCompressed.get(index), newStats.get(index),
            newTagDistinctValues != null ? newTagDistinctValues.get(index) : null,
            newBlocksGranularities != null ? newBlocksGranularities[index] : newBlocksGranularityMs);
      }
    }, null);
  }

  /**
   * {@link #rewriteWithBlocks(List, List, List, List, List, long[], long)} over a source that builds each new block when the rewrite
   * reaches it, so it holds it for as long as it takes to write it and no longer.
   *
   * @param onInstalled run under the directory write lock as soon as the new directory is the live one, before the file is reopened
   *                    and its header rewritten, with the entries the new blocks have in it, at the index each has in
   *                    {@code newBlocks}: what a walk in flight reads to tell a rebuilt block from a vanished one (an epoch, the
   *                    merge ledger, the retention boundary) must move with the directory, even when the header write that follows
   *                    fails, as {@link #commitTempFile(List, String, Runnable)} does for a merge (issue #12610). {@code null} for
   *                    nothing
   */
  private void rewriteWithBlocks(final List<BlockEntry> retained, final NewBlocks newBlocks, final Consumer<BlockEntry[]> onInstalled)
      throws IOException {
    final String tempPath = basePath + ".ts.sealed.tmp";

    // Build new directory in a local list — do NOT modify blockDirectory until after the
    // atomic file swap. If Files.move() fails, the live file and blockDirectory remain intact.
    // The caller holds the directory write lock, so the retained blocks are read as they are: nothing can move them. Each is CRC-checked
    // as it is read, and a damaged one fails the rewrite before the swap (issue #13173)
    final BlockEntry[] written = new BlockEntry[newBlocks.size()];
    final List<BlockEntry> newDirectory = writeRewriteTempFile(retained, newBlocks, tempPath, this::deleteTempFileIfExists, written,
        this::readCheckedColumns);

    refuseSwapOfClosedStore();
    try {
      stampTempFile(tempPath, newDirectory);
    } catch (final IOException | RuntimeException e) {
      deleteTempFileIfExists();
      throw e;
    }

    // Atomic file swap: close handles first (required on Windows), then atomically replace.
    // If the move fails, reopen the original file so the store remains usable.
    indexChannel.close();
    indexFile.close();

    final File oldFile = new File(basePath + ".ts.sealed");
    final File tmpFile = new File(tempPath);
    try {
      Files.move(tmpFile.toPath(), oldFile.toPath(), StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
    } catch (final IOException moveEx) {
      // Move failed — original file is still in place; reopen handles so the store stays usable
      try {
        indexFile = new RandomAccessFile(oldFile, "rw");
        indexChannel = channelOf(indexFile);
      } catch (final IOException reopenEx) {
        LogManager.instance().log(this, Level.SEVERE,
            "Failed to reopen sealed store after failed atomic move: %s", reopenEx, oldFile.getAbsolutePath());
      }
      deleteTempFileIfExists();
      throw moveEx;
    }

    // Only update in-memory state after the successful file swap
    blockDirectory.clear();
    ++directoryVersion;
    decodedColumnCache.clear();
    blockDirectory.addAll(newDirectory);
    ++directoryVersion;
    globalMinTs = Long.MAX_VALUE;
    globalMaxTs = Long.MIN_VALUE;
    for (final BlockEntry e : blockDirectory) {
      if (e.minTimestamp < globalMinTs) globalMinTs = e.minTimestamp;
      if (e.maxTimestamp > globalMaxTs) globalMaxTs = e.maxTimestamp;
    }

    if (onInstalled != null)
      onInstalled.accept(written);

    indexFile = new RandomAccessFile(oldFile, "rw");
    indexChannel = channelOf(indexFile);
    rewriteHeader();
  }

  /** Reads the compressed columns of a block a rewrite keeps, or answers {@code null} when the rewrite has to be dropped. */
  @FunctionalInterface
  private interface RetainedBlockReader {
    byte[][] read(BlockEntry entry) throws IOException;
  }

  /**
   * {@link #writeRewriteTempFile(List, NewBlocks, RetainedBlockReader)} for a pass that does not hold the directory lock
   * ({@link #prepareDownsample}, issue #12610): each block kept is read under the directory read lock and only if the directory
   * still is the version {@code version} the pass was planned against. Answers {@code null}, the temp file deleted, when it moved.
   */
  private List<BlockEntry> writeRewriteTempFile(final List<BlockEntry> retained, final NewBlocks newBlocks, final int version)
      throws IOException {
    return writeRewriteTempFile(retained, newBlocks, basePath + DOWNSAMPLE_TEMP_SUFFIX, this::deleteDownsampleTempFileIfExists,
        null, entry -> readBlockColumnsIfUnchanged(entry, version));
  }

  /**
   * Writes the temp file of a rewrite of the sealed file: the blocks {@code retained} as they are and the blocks {@code newBlocks}
   * builds, all in ascending minTimestamp order so that the on-disk layout matches the block directory (the binary search of
   * iterateRange/scanRange needs it, after a restart too). Answers the directory of the temp file, or {@code null} when
   * {@code reader} answered {@code null} for a block, and then no temp file is left behind, as none is by a write that fails
   * (issue #9770).
   */
  private List<BlockEntry> writeRewriteTempFile(final List<BlockEntry> retained, final NewBlocks newBlocks, final String tempPath,
      final Runnable deleteTempFile, final BlockEntry[] written, final RetainedBlockReader reader) throws IOException {
    final int colCount = columns.size();

    // Build a merged, minTimestamp-sorted write plan so that the on-disk layout is
    // always in ascending order (required by binary search in iterateRange/scanRange).
    record WriteSpec(long minTs, boolean retained, int idx) {}
    final List<WriteSpec> writeOrder = new ArrayList<>(retained.size() + newBlocks.size());
    for (int i = 0; i < retained.size(); i++)
      writeOrder.add(new WriteSpec(retained.get(i).minTimestamp, true, i));
    for (int b = 0; b < newBlocks.size(); b++)
      writeOrder.add(new WriteSpec(newBlocks.meta(b)[0], false, b));
    writeOrder.sort(Comparator.comparingLong(WriteSpec::minTs));

    final List<BlockEntry> newDirectory = new ArrayList<>(writeOrder.size());
    boolean complete = false;
    try {
      try (final RandomAccessFile tempFile = openTempFileForRewrite(tempPath, colCount)) {
        // Write all blocks in ascending minTimestamp order
        for (final WriteSpec spec : writeOrder) {
          if (spec.retained()) {
            final BlockEntry oldEntry = retained.get(spec.idx());
            final byte[][] compressedCols = reader.read(oldEntry);
            if (compressedCols == null)
              return null;
            newDirectory.add(writeRetainedBlock(tempFile, oldEntry, compressedCols, colCount));
          } else {
            final int b = spec.idx();
            final long[] meta = newBlocks.meta(b);
            final NewBlock block = newBlocks.build(b);
            // Marked with the granularity it was downsampled to, in its record too, so future cycles at the same (or finer)
            // granularity skip it, after a restart as well (issue #12669)
            final BlockEntry entry = writeNewBlockToFile(tempFile, (int) meta[2], meta[0], meta[1], block.compressed(), block.stats(),
                colCount, block.tagDistinctValues(), newBlockId(), block.granularityMs());
            newDirectory.add(entry);
            if (written != null)
              written[b] = entry;
          }
        }
      }
      // complete only once the handle is closed: a close that fails leaves a file nobody installs
      complete = true;
    } finally {
      // a failed write leaves no half-written file for whoever rewrites next to find (issue #9770), and neither does a dropped one
      if (!complete)
        deleteTempFile.run();
    }
    return newDirectory;
  }

  private void copyBlockToFile(final RandomAccessFile tempFile, final BlockEntry oldEntry, final int colCount,
      final List<BlockEntry> target) throws IOException {
    target.add(writeRetainedBlock(tempFile, oldEntry, readCheckedColumns(oldEntry), colCount));
  }

  /**
   * Writes a block a rewrite is KEEPING into the temp file, and returns the entry that describes it there.
   * <p>
   * The one definition of "this is the same block, somewhere else in the file", shared by every path that retains
   * one: {@link #truncateBefore}, {@link #truncateToBlockCount} and {@link #downsampleBlocks}' retained arm reach
   * it through {@link #copyBlockToFile}, and {@link #writeTempCompactionFile} calls it directly because it has
   * already read the bytes under the directory lock. Compaction used to carry its own copy of the three lines,
   * which is how the {@code downsampledGranularityMs} hand-off came to be written twice and how a THIRD property
   * to carry across - {@link BlockEntry#blockId}, issue #7973 - would have had two places to be forgotten in.
   * <p>
   * Everything that makes the block what it is comes from {@code oldEntry}; only the offsets change, because only
   * the file did.
   * <p>
   * The block is written with a CRC computed over {@code compressedCols}, so they must be what {@link #readCheckedColumns} answered:
   * bytes that were not checked against the CRC the block was stored with would be given one that matches, and a block damaged on
   * disk would stop failing its CRC (issue #13173).
   */
  private BlockEntry writeRetainedBlock(final RandomAccessFile tempFile, final BlockEntry oldEntry,
      final byte[][] compressedCols, final int colCount) throws IOException {
    final BlockEntry newEntry = writeNewBlockToFile(tempFile, oldEntry.sampleCount, oldEntry.minTimestamp,
        oldEntry.maxTimestamp, compressedCols, blockStatsOf(oldEntry, compressedCols), colCount,
        oldEntry.tagDistinctValues, oldEntry.blockId, oldEntry.downsampledGranularityMs);
    // The downsampling marker is carried into the record above, so idempotency survives the rewrite (and a restart after it). So
    // does the verdict that the block cannot be reduced: the samples are the same, and losing it would have the next pass read the
    // whole history again to prove it (issue #11984).
    newEntry.irreducibleOn = oldEntry.irreducibleOn;
    return newEntry;
  }

  /**
   * The metadata record of a block in the current layout, flipped and ready to write: magic, timestamps, sample count,
   * identity, the granularity the block was downsampled to, column sizes, the statistics of every numeric column - exact longs for
   * a SIMPLE8B one, doubles for a GORILLA_XOR one - and the tag metadata. The one writer of the record, shared by
   * {@link #appendBlock} and {@link #writeNewBlockToFile}.
   * <p>
   * A block given a granularity is written "TSB5", which carries it (issue #12669); one given 0, a raw block or a downsampled one
   * whose marker the peers of the cluster could not all read, is written "TSB4", the same record without it. So the layout a raw block takes is the one every build since version 3 reads, and
   * {@link #appendBlock}, which writes into the file as it stands (a file of an older version included), never writes a TSB5.
   * <p>
   * Which columns carry statistics is keyed off the codec ({@link #hasNumericStats}), never off the VALUE of the declared
   * minimum: a NaN minimum is a legitimate declaration ("this column holds no real sample", the absent marker of issue #7043),
   * and treating it as "this column has no statistics section" would drop an entry the reader still expects and shift every
   * following column's statistics onto the wrong column.
   */
  private ByteBuffer blockMeta(final int sampleCount, final long minTs, final long maxTs, final long blockId,
      final long downsampledGranularityMs, final byte[][] compressedCols, final BlockStats stats, final byte[] tagMeta) {
    final int colCount = columns.size();
    int numericColCount = 0;
    int statsBytes = 0;
    for (int c = 0; c < colCount; c++)
      if (hasNumericStats(c)) {
        numericColCount++;
        statsBytes += columns.get(c).storesExactIntegers() ? INTEGRAL_STATS_BYTES : STATS_BYTES;
      }

    final boolean downsampled = downsampledGranularityMs != 0L;
    final int metaSize = 4 + 8 + 8 + 4 + BLOCK_ID_BYTES + (downsampled ? GRANULARITY_BYTES : 0) + 4 * colCount + 4 + statsBytes
        + tagMeta.length;
    final ByteBuffer metaBuf = ByteBuffer.allocate(metaSize);
    metaBuf.putInt(downsampled ? BLOCK_MAGIC_VALUE_V5 : BLOCK_MAGIC_VALUE_V4);
    metaBuf.putLong(minTs);
    metaBuf.putLong(maxTs);
    metaBuf.putInt(sampleCount);
    metaBuf.putLong(blockId);
    if (downsampled)
      metaBuf.putLong(downsampledGranularityMs);
    for (final byte[] col : compressedCols)
      metaBuf.putInt(col.length);
    metaBuf.putInt(numericColCount);
    for (int c = 0; c < colCount; c++) {
      if (!hasNumericStats(c))
        continue;
      if (columns.get(c).storesExactIntegers()) {
        metaBuf.putLong(stats.exactMins()[c]);
        metaBuf.putLong(stats.exactMaxs()[c]);
        metaBuf.putLong(stats.exactSumsLo()[c]);
        metaBuf.putLong(stats.exactSumsHi()[c]);
      } else {
        metaBuf.putDouble(stats.mins()[c]);
        metaBuf.putDouble(stats.maxs()[c]);
        metaBuf.putDouble(stats.sums()[c]);
      }
      metaBuf.putLong(stats.counts()[c]);
    }
    metaBuf.put(tagMeta);
    metaBuf.flip();
    return metaBuf;
  }

  /**
   * {@code stats} with exact statistics for every SIMPLE8B column (issue #9720): kept where they are already exact, proven
   * from the declared doubles where those prove them ({@link #exactFromDoubles}), and computed from the column's values
   * otherwise. Every block a write path produces goes through here, so a TSB4 record never carries an integral column whose
   * statistics are not exact - whichever path built them, and whether the block is new or an older one being rewritten.
   */
  private BlockStats withExactIntegralStats(final BlockStats stats, final byte[][] compressedCols) throws IOException {
    StatsBuilder builder = null;
    for (int c = 0; c < columns.size(); c++) {
      if (!hasNumericStats(c) || !columns.get(c).storesExactIntegers() || (stats.exact() != null && stats.exact()[c]))
        continue;
      if (builder == null)
        builder = new StatsBuilder(columns, stats);
      final long[] proven = exactFromDoubles(stats.mins()[c], stats.maxs()[c], stats.sums()[c], stats.counts()[c]);
      if (proven != null)
        builder.setExact(c, proven[0], proven[1], proven[2], proven[3], proven[4]);
      else
        builder.addIntegral(c, IntegralColumn.decode(compressedCols[c]));
    }
    return builder != null ? builder.build() : stats;
  }

  /**
   * The exact statistics {@code {min, max, sumLo, sumHi, count}} of an integral column that a block's DOUBLE statistics prove,
   * or {@code null} when they prove nothing (issue #9720). A double holds every integer of magnitude below 2^53 and rounding is
   * monotonic, so extremes below it in magnitude are the stored longs; and a column of {@code count} samples none past the
   * larger extreme in magnitude has partial sums bounded by {@code count} times it - below 2^53, every one of them, and so the
   * total, was added exactly. A count unknown (a legacy block, see {@link BlockEntry#COUNT_UNKNOWN}) proves nothing.
   */
  static long[] exactFromDoubles(final double min, final double max, final double sum, final long count) {
    if (count == 0)
      return new long[] { 0L, 0L, 0L, 0L, 0L };
    if (count < 0 || Double.isNaN(min) || Double.isNaN(max) || Double.isNaN(sum))
      return null;
    final double magnitude = Math.max(Math.abs(min), Math.abs(max));
    if (!(magnitude < EXACT_INTEGRAL_DOUBLE) || !((double) count * magnitude < EXACT_INTEGRAL_DOUBLE) || min != Math.rint(min)
        || max != Math.rint(max) || sum != Math.rint(sum))
      return null;
    final long total = (long) sum;
    return new long[] { (long) min, (long) max, total, total >> 63, count };
  }

  /**
   * Builds the statistics of a block, column by column, from the values a write path holds: exact longs for a SIMPLE8B column
   * (issue #9720), the NaN-policy doubles of {@link #reduceNumericStats(ColumnDefinition, Object[])} for a GORILLA_XOR one. A
   * column nothing is added for declares no statistics (NaN and zero), which is what a non-numeric column declares.
   */
  static final class StatsBuilder {
    private final List<ColumnDefinition> columns;
    private final double[]               mins;
    private final double[]               maxs;
    private final double[]               sums;
    private final long[]                 counts;
    private final long[]                 exactMins;
    private final long[]                 exactMaxs;
    private final long[]                 exactSumsLo;
    private final long[]                 exactSumsHi;
    private final boolean[]              exact;

    StatsBuilder(final List<ColumnDefinition> columns) {
      final int colCount = columns.size();
      this.columns = columns;
      this.mins = new double[colCount];
      this.maxs = new double[colCount];
      this.sums = new double[colCount];
      this.counts = new long[colCount];
      Arrays.fill(mins, Double.NaN);
      Arrays.fill(maxs, Double.NaN);
      Arrays.fill(sums, Double.NaN);
      this.exactMins = new long[colCount];
      this.exactMaxs = new long[colCount];
      this.exactSumsLo = new long[colCount];
      this.exactSumsHi = new long[colCount];
      this.exact = new boolean[colCount];
    }

    /** A builder starting from {@code stats}, copied, so the original is never written. */
    StatsBuilder(final List<ColumnDefinition> columns, final BlockStats stats) {
      this.columns = columns;
      this.mins = stats.mins().clone();
      this.maxs = stats.maxs().clone();
      this.sums = stats.sums().clone();
      this.counts = stats.counts().clone();
      final int colCount = columns.size();
      this.exactMins = stats.exactMins() != null ? stats.exactMins().clone() : new long[colCount];
      this.exactMaxs = stats.exactMaxs() != null ? stats.exactMaxs().clone() : new long[colCount];
      this.exactSumsLo = stats.exactSumsLo() != null ? stats.exactSumsLo().clone() : new long[colCount];
      this.exactSumsHi = stats.exactSumsHi() != null ? stats.exactSumsHi().clone() : new long[colCount];
      this.exact = stats.exact() != null ? stats.exact().clone() : new boolean[colCount];
    }

    /** The statistics of column {@code c} from the values a write path holds, {@code null} being a sample with no value. */
    void add(final int c, final Object[] values) {
      final ColumnDefinition column = columns.get(c);
      if (column.storesExactIntegers()) {
        long min = 0;
        long max = 0;
        long count = 0;
        final long[] sum = new long[2];
        for (final Object value : values) {
          if (value == null)
            continue;
          final long v = ColumnDefinition.integerValueOf(value);
          if (count == 0 || v < min)
            min = v;
          if (count == 0 || v > max)
            max = v;
          ExactLongSum.add(sum, 0, v);
          count++;
        }
        setExact(c, min, max, sum[0], sum[1], count);
      } else {
        final double[] stats = reduceNumericStats(column, values);
        mins[c] = stats[0];
        maxs[c] = stats[1];
        sums[c] = stats[2];
        counts[c] = (long) stats[3];
        exact[c] = false;
      }
    }

    /** The exact statistics of the decoded integral column {@code values}. */
    void addIntegral(final int c, final IntegralColumn values) {
      long min = 0;
      long max = 0;
      long count = 0;
      final long[] sum = new long[2];
      for (int i = 0; i < values.size(); i++) {
        if (values.isNull(i))
          continue;
        final long v = values.values[i];
        if (count == 0 || v < min)
          min = v;
        if (count == 0 || v > max)
          max = v;
        ExactLongSum.add(sum, 0, v);
        count++;
      }
      setExact(c, min, max, sum[0], sum[1], count);
    }

    /** Sets exact statistics, and the doubles nearest to them, which every double reader of the block sees. */
    void setExact(final int c, final long min, final long max, final long sumLo, final long sumHi, final long count) {
      exactMins[c] = min;
      exactMaxs[c] = max;
      exactSumsLo[c] = sumLo;
      exactSumsHi[c] = sumHi;
      exact[c] = true;
      counts[c] = count;
      mins[c] = count > 0 ? (double) min : Double.NaN;
      maxs[c] = count > 0 ? (double) max : Double.NaN;
      sums[c] = count > 0 ? ExactLongSum.toDouble(sumLo, sumHi) : Double.NaN;
    }

    BlockStats build() {
      return new BlockStats(mins, maxs, sums, counts, exactMins, exactMaxs, exactSumsLo, exactSumsHi, exact);
    }
  }

  /**
   * Writes a single block to a temp file and returns the resulting {@link BlockEntry}.
   * Does NOT modify {@link #blockDirectory} or the global min/max timestamps —
   * callers are responsible for those updates.
   */
  private BlockEntry writeNewBlockToFile(final RandomAccessFile tempFile, final int sampleCount,
      final long minTs, final long maxTs, final byte[][] compressedCols, final BlockStats stats,
      final int colCount, final String[][] tagDistinctValues, final long blockId, final long downsampledGranularityMs)
      throws IOException {

    final BlockStats exactStats = withExactIntegralStats(stats, compressedCols);
    // Asked once per block: the record and the entry that describes it have to say the same
    final boolean granularityOnDisk = downsampledGranularityMs != 0L && downsampledGranularityWritable.getAsBoolean();
    final ByteBuffer metaBuf = blockMeta(sampleCount, minTs, maxTs, blockId, granularityOnDisk ? downsampledGranularityMs : 0L,
        compressedCols, exactStats,
        buildTagMetadata(tagDistinctValues, colCount));
    final int metaSize = metaBuf.limit();

    // Use metaBuf.limit() (not .array().length) since the backing array may be larger after flip
    final CRC32 crc = new CRC32();
    crc.update(metaBuf.array(), 0, metaBuf.limit());

    final long blockStart = tempFile.length();
    long dataOffset = blockStart;
    tempFile.seek(dataOffset);
    tempFile.write(metaBuf.array(), 0, metaBuf.limit());
    dataOffset += metaSize;

    // #6360 item 3: the temp file becomes the live file by an atomic move, so an offset into it is the offset the
    // block will have - exactly as the column offsets set below already are.
    final BlockEntry newEntry = new BlockEntry(minTs, maxTs, sampleCount, colCount, exactStats, blockStart, blockId,
        downsampledGranularityMs, granularityOnDisk);
    newEntry.tagDistinctValues = tagDistinctValues;
    for (int c = 0; c < colCount; c++) {
      newEntry.columnOffsets[c] = dataOffset;
      newEntry.columnSizes[c] = compressedCols[c].length;
      crc.update(compressedCols[c]);
      tempFile.write(compressedCols[c]);
      dataOffset += compressedCols[c].length;
    }

    newEntry.recordWrittenCRC((int) crc.getValue());
    final ByteBuffer crcBuf = ByteBuffer.allocate(4);
    crcBuf.putInt(newEntry.storedCRC);
    crcBuf.flip();
    tempFile.write(crcBuf.array());

    return newEntry;
  }

  /**
   * Lock-free phase of compaction: snapshots the existing sealed block directory (under a brief read lock),
   * then writes all of its blocks plus the new compressed blocks to {@code .ts.sealed.tmp}. Each retained block
   * is read under a brief read lock of its own when the copy reaches it, so the copy holds one block in heap
   * at a time, whatever the size of the store.
   * <p>
   * Call {@link #commitTempCompactionFile(List)} under the caller's write lock to atomically
   * swap the temp file for the live sealed file and install the returned block directory.
   *
   * @param newCompressed      compressed column bytes for each new block
   * @param newMeta            {@code [minTs, maxTs, sampleCount]} for each new block
   * @param newStats           per-column statistics for each new block
   * @param newTagDistinctValues tag metadata for each new block (may be null)
   *
   * @return the new {@link BlockEntry} list to pass to {@link #commitTempCompactionFile(List)}
   */
  List<BlockEntry> writeTempCompactionFile(
      final List<byte[][]> newCompressed, final List<long[]> newMeta, final List<BlockStats> newStats,
      final List<String[][]> newTagDistinctValues) throws IOException {

    final int colCount = columns.size();
    final String tempPath = basePath + ".ts.sealed.tmp";

    // Snapshot the current block list under the read lock. The bytes of each retained block are read when the copy reaches
    // it, one block at a time and each under the read lock (readRetainedBlockColumns), so the heap holds one block of the
    // store and not all of them. A store that changed meanwhile fails the copy instead of mixing two directories: every
    // other rewrite of the sealed file is kept off by TimeSeriesShard.compactionMutex, so that only happens on a close.
    final List<BlockEntry> retained;
    final int version;
    directoryLock.readLock().lock();
    try {
      retained = new ArrayList<>(blockDirectory);
      version = directoryVersion;
    } finally {
      directoryLock.readLock().unlock();
    }

    // Build merged, minTimestamp-sorted write plan (same ordering as rewriteWithBlocks).
    record WriteSpec(long minTs, boolean isRetained, int idx) {}
    final List<WriteSpec> writeOrder = new ArrayList<>(retained.size() + newCompressed.size());
    for (int i = 0; i < retained.size(); i++)
      writeOrder.add(new WriteSpec(retained.get(i).minTimestamp, true, i));
    for (int b = 0; b < newCompressed.size(); b++)
      writeOrder.add(new WriteSpec(newMeta.get(b)[0], false, b));
    writeOrder.sort(Comparator.comparingLong(WriteSpec::minTs));

    final List<BlockEntry> newDirectory = new ArrayList<>(writeOrder.size());

    // Write placeholder header + all blocks to the temp file (no lock held).
    // The opener truncates first, so any leftover bytes from a previous partial write are cleared.
    try (final RandomAccessFile tempFile = openTempFileForRewrite(tempPath, colCount)) {
      for (final WriteSpec spec : writeOrder) {
        final BlockEntry entry;
        if (spec.isRetained()) {
          final int i = spec.idx();
          final BlockEntry old = retained.get(i);
          entry = writeRetainedBlock(tempFile, old, readRetainedBlockColumns(old, version), colCount);
        } else {
          final int b = spec.idx();
          final long[] meta = newMeta.get(b);
          // a block a compaction seals is raw
          entry = writeNewBlockToFile(tempFile, (int) meta[2], meta[0], meta[1],
              newCompressed.get(b), newStats.get(b), colCount,
              newTagDistinctValues != null ? newTagDistinctValues.get(b) : null, newBlockId(), 0L);
        }
        newDirectory.add(entry);
      }
    }

    return newDirectory;
  }

  /**
   * The compressed columns of one block {@link #writeTempCompactionFile} keeps, read under the directory read lock, and only while
   * the directory is still the one it snapshotted at {@code version}. CRC-checked ({@link #readCheckedColumns}): a damaged block
   * fails the compaction instead of being copied with a CRC that matches.
   */
  private byte[][] readRetainedBlockColumns(final BlockEntry entry, final int version) throws IOException {
    directoryLock.readLock().lock();
    try {
      if (directoryVersion != version)
        throw new IOException("The sealed store '" + basePath + "' changed while its blocks were copied for a compaction");
      return readCheckedColumns(entry);
    } finally {
      directoryLock.readLock().unlock();
    }
  }

  /**
   * Completes the compaction by atomically swapping {@code .ts.sealed.tmp} for the live
   * {@code .ts.sealed} file and installing the given block directory.
   * <p>
   * Must be called while the caller holds its own write lock (e.g.
   * {@code compactionLock.writeLock()} in {@link TimeSeriesShard}) to prevent concurrent
   * queries from reading the sealed store while the channel is being replaced.
   * This method also acquires {@link #directoryLock} internally for the in-memory updates.
   *
   * @param newBlockDirectory the block entries returned by {@link #writeTempCompactionFile}
   */
  void commitTempCompactionFile(final List<BlockEntry> newBlockDirectory) throws IOException {
    commitTempFile(newBlockDirectory, basePath + ".ts.sealed.tmp");
  }

  /** {@link #commitTempCompactionFile} for the temp file at {@code tempPath}. */
  private void commitTempFile(final List<BlockEntry> newBlockDirectory, final String tempPath) throws IOException {
    commitTempFile(newBlockDirectory, tempPath, null);
  }

  /**
   * @param onInstalled run under the directory write lock as soon as {@code newBlockDirectory} is the live directory, before the
   *                    header is rewritten: what a walk in flight reads to tell a replaced block from a retired one (the epochs
   *                    of a downsample and of a merge) must move with the directory, even when the header write that follows
   *                    fails (issue #12610). {@code null} for nothing
   */
  private void commitTempFile(final List<BlockEntry> newBlockDirectory, final String tempPath, final Runnable onInstalled)
      throws IOException {
    directoryLock.writeLock().lock();
    try {
      refuseSwapOfClosedStore();
      stampTempFile(tempPath, newBlockDirectory);

      // Atomic file swap: close handles first (required on Windows), then atomically replace.
      // If the move fails, reopen the original file so the store remains usable.
      indexChannel.close();
      indexFile.close();

      final File sealedFile = new File(basePath + ".ts.sealed");
      final File tmpFile = new File(tempPath);
      try {
        Files.move(tmpFile.toPath(), sealedFile.toPath(), StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
      } catch (final IOException moveEx) {
        // Move failed — original file is still in place; reopen handles so the store stays usable
        try {
          indexFile = new RandomAccessFile(sealedFile, "rw");
          indexChannel = channelOf(indexFile);
        } catch (final IOException reopenEx) {
          LogManager.instance().log(this, Level.SEVERE,
              "Failed to reopen sealed store after failed atomic move: %s", reopenEx, sealedFile.getAbsolutePath());
        }
        throw moveEx;
      }

      // From the move on the file on disk is the new one, so the new directory is installed before anything else can fail: a reopen
      // that fails below leaves the shared channel closed, and the next read reopens it at this path (readAfterChannelClosed), which
      // has to find the offsets of the file there and not those of the file it replaced
      blockDirectory.clear();
      ++directoryVersion;
      decodedColumnCache.clear();
      blockDirectory.addAll(newBlockDirectory);
      ++directoryVersion;
      // The temp file was written in minTimestamp order, but the blocks Phase 4 of the compaction appended to it come
      // from the samples that arrived since, and out-of-order ones are older than blocks already there (issue #8813)
      restoreMinTimestampOrder();

      globalMinTs = Long.MAX_VALUE;
      globalMaxTs = Long.MIN_VALUE;
      for (final BlockEntry e : blockDirectory) {
        if (e.minTimestamp < globalMinTs)
          globalMinTs = e.minTimestamp;
        if (e.maxTimestamp > globalMaxTs)
          globalMaxTs = e.maxTimestamp;
      }

      if (onInstalled != null)
        onInstalled.run();

      indexFile = new RandomAccessFile(sealedFile, "rw");
      indexChannel = channelOf(indexFile);
      rewriteHeader();
    } finally {
      directoryLock.writeLock().unlock();
    }
  }

  /**
   * Appends additional blocks to the existing {@code .ts.sealed.tmp} file that was
   * already written by {@link #writeTempCompactionFile}.
   * <p>
   * Used by Phase 4 of lock-free compaction (called under the caller's write lock) to
   * include the partial last page's data that was read after the lock was acquired.
   * Since the partial page is small (≤ one page's worth of samples), this is fast.
   *
   * @param newCompressed   compressed column bytes for each additional block
   * @param newMeta         {@code [minTs, maxTs, sampleCount]} for each additional block
   * @param newStats        per-column statistics for each block
   * @param newTagDV        tag metadata for each block (may be null)
   * @param directory       block directory from {@link #writeTempCompactionFile}; new
   *                        entries are appended in-place
   */
  void appendBlocksToTempFile(
      final List<byte[][]> newCompressed, final List<long[]> newMeta, final List<BlockStats> newStats,
      final List<String[][]> newTagDV,
      final List<BlockEntry> directory) throws IOException {
    if (newCompressed.isEmpty())
      return;

    final String tempPath = basePath + ".ts.sealed.tmp";
    final int colCount = columns.size();

    // The file Phase 3 wrote. Opening a path with "rw" quietly re-creates one that is gone, as an EMPTY file, and the header read
    // below would then fail on a bounds check that says nothing about why (issue #9771). It is the one writer that must NOT
    // truncate, so it does not go through openTempFileForRewrite: it appends to what is there, and refuses to invent it.
    // This check is only a clearer error, not the protection: it is a check followed by an open, and what keeps another rewrite
    // from removing the file in between is TimeSeriesShard.compactionMutex, which every rewrite of the sealed file holds.
    if (!new File(tempPath).isFile())
      throw new IOException("The compaction temp file '" + tempPath
          + "' is gone: another rewrite of the sealed store removed or replaced it while this compaction was building its replacement");

    try (final RandomAccessFile tempFile = openTempFile(tempPath)) {
      // Read the current header to get existing block count and global min/max timestamps
      final ByteBuffer hdrBuf = ByteBuffer.allocate(LEGACY_HEADER_SIZE);
      readExactly(channelOf(tempFile), hdrBuf, 0, "the temp file header");
      hdrBuf.flip();
      hdrBuf.position(7); // skip magic(4) + version(1) + colCount(2)
      final int existingBlockCount = hdrBuf.getInt();
      long curGlobalMin = hdrBuf.getLong();
      long curGlobalMax = hdrBuf.getLong();

      // Append each new block; writeNewBlockToFile always seeks to tempFile.length()
      for (int b = 0; b < newCompressed.size(); b++) {
        final long[] meta = newMeta.get(b);
        final BlockEntry entry = writeNewBlockToFile(tempFile, (int) meta[2], meta[0], meta[1],
            newCompressed.get(b), newStats.get(b), colCount,
            newTagDV != null ? newTagDV.get(b) : null, newBlockId(), 0L);
        directory.add(entry);
        if (meta[0] < curGlobalMin)
          curGlobalMin = meta[0];
        if (meta[1] > curGlobalMax)
          curGlobalMax = meta[1];
      }

      // Update the header: block count (offset 7) and global min/max (offsets 11 and 19)
      final ByteBuffer updateBuf = ByteBuffer.allocate(4 + 8 + 8);
      updateBuf.putInt(existingBlockCount + newCompressed.size());
      updateBuf.putLong(curGlobalMin);
      updateBuf.putLong(curGlobalMax);
      updateBuf.flip();
      FileUtils.writeFully(channelOf(tempFile), updateBuf, 7);
    }
  }

  /**
   * Deletes the temp compaction file ({@code .ts.sealed.tmp}) if it exists.
   * Called from error-recovery paths to leave a clean state.
   */
  void deleteTempFileIfExists() {
    synchronized (channelReopenLock) {
      // a store closed on purpose owns no file at that path any more (issue #10867): see openTempFile()
      if (closed)
        return;
      final File tmp = new File(basePath + ".ts.sealed.tmp");
      if (tmp.exists() && !tmp.delete())
        LogManager.instance().log(this, Level.WARNING,
            "Failed to delete stale compaction temp file '%s'; next compaction may fail or use stale data",
            null, tmp.getAbsolutePath());
    }
  }

  /**
   * Opens a temp file of a rewrite of the sealed file, refusing for a store closed on purpose (issue #10867). The temp paths are
   * fixed, so after a drop they are free for the store of a type created again under the same name: a rewrite of the dropped store
   * that was still running must neither create a file there nor, later, delete or append to one. The check and the open are atomic
   * against {@link #close()}, which sets the flag under the same monitor, and {@link #drop()} deletes the temp files after the close,
   * so whatever such a rewrite created before it is gone and nothing it does afterwards reaches the path again: the refused swaps
   * and the cleanup of a failed rewrite leave the path alone for a closed store.
   */
  private RandomAccessFile openTempFile(final String tempPath) throws IOException {
    synchronized (channelReopenLock) {
      if (closed)
        throw new IOException("Sealed store '" + basePath + FILE_EXTENSION
            + "' was closed on purpose (its type was dropped or its engine replaced): no rewrite of it is started");
      return new RandomAccessFile(tempPath, "rw");
    }
  }

  /**
   * Opens the temp file a rewrite of the sealed file is about to fill, EMPTY and holding the placeholder header (issue #9770).
   * <p>
   * Every rewrite that reuses a fixed temp path owns that file, so it starts from nothing: {@code RandomAccessFile} in
   * {@code "rw"} mode neither truncates on open nor shrinks on write, and {@link #writeNewBlockToFile} positions each block at
   * the file's length, so a leftover of ANY size past the header would not be overwritten but preserved whole, with the blocks
   * the rewrite means to keep appended after it. The six writers each carried their own copy of this preamble and one of them
   * (retention) had lost the truncate, which is how the blocks it dropped came back at the next open and were shipped to the
   * followers. With one definition there is no second place for the next rewrite path to forget it in.
   * <p>
   * {@link #appendBlocksToTempFile} is the one writer that must NOT truncate, and it says so by not using this.
   */
  private RandomAccessFile openTempFileForRewrite(final String tempPath, final int colCount) throws IOException {
    final RandomAccessFile tempFile = openTempFile(tempPath);
    try {
      tempFile.setLength(0);
      FileUtils.writeFully(channelOf(tempFile), ownedHeader(colCount, 0, Long.MAX_VALUE, Long.MIN_VALUE), 0);
      return tempFile;
    } catch (final IOException | RuntimeException e) {
      try {
        tempFile.close();
      } catch (final IOException closeEx) {
        e.addSuppressed(closeEx);
      }
      throw e;
    }
  }

  /** Deletes the temp file of a merge of small blocks ({@code .ts.sealed.merge.tmp}) if it exists. */
  void deleteMergeTempFileIfExists() {
    synchronized (channelReopenLock) {
      // a store closed on purpose owns no file at that path any more (issue #10867): see openTempFile()
      if (closed)
        return;
      final File tmp = new File(basePath + MERGE_TEMP_SUFFIX);
      if (tmp.exists() && !tmp.delete())
        LogManager.instance().log(this, Level.WARNING, "Could not delete temporary merge file %s", tmp.getAbsolutePath());
    }
  }

  /** Deletes the temp file of a downsampling pass ({@code .ts.sealed.downsample.tmp}) if it exists (issue #12610). */
  void deleteDownsampleTempFileIfExists() {
    synchronized (channelReopenLock) {
      // a store closed on purpose owns no file at that path any more (issue #10867): see openTempFile()
      if (closed)
        return;
      final File tmp = new File(basePath + DOWNSAMPLE_TEMP_SUFFIX);
      if (tmp.exists() && !tmp.delete())
        LogManager.instance().log(this, Level.WARNING, "Could not delete temporary downsample file %s", tmp.getAbsolutePath());
    }
  }

  static byte[] compressColumn(final ColumnDefinition col, final Object[] values) {
    final TimeSeriesCodec codec = col.getCompressionHint();
    return switch (codec) {
      case GORILLA_XOR -> {
        final double[] doubles = new double[values.length];
        for (int i = 0; i < values.length; i++)
          doubles[i] = col.storedNumericValueOf(values[i]);
        yield GorillaXORCodec.encode(doubles);
      }
      case SIMPLE8B -> {
        // A null is a sample with no value: a zero the block's null bitmap marks absent (issue #9721)
        final long[] longs = new long[values.length];
        long[] nulls = null;
        for (int i = 0; i < values.length; i++) {
          if (values[i] == null) {
            if (nulls == null)
              nulls = new long[Simple8bCodec.bitmapWords(values.length)];
            nulls[i >>> 6] |= 1L << i;
          } else
            longs[i] = ColumnDefinition.integerValueOf(values[i]);
        }
        yield Simple8bCodec.encode(longs, nulls);
      }
      case DICTIONARY -> {
        final String[] strings = new String[values.length];
        // the staleness marker as its own text, not as the NaN that reads back as an ordinary one (issue #12580)
        for (int i = 0; i < values.length; i++)
          strings[i] = TimeSeriesNaN.dictionaryText(values[i]);
        yield DictionaryCodec.encode(strings);
      }
      default -> throw new IllegalStateException("Unknown compression codec: " + codec);
    };
  }

  /**
   * Truncates the sealed store to exactly {@code targetBlockCount} blocks,
   * removing any blocks appended after the watermark during an interrupted compaction.
   */
  public void truncateToBlockCount(final long targetBlockCount) throws IOException {
    directoryLock.writeLock().lock();
    try {
      if (targetBlockCount >= blockDirectory.size())
        return; // nothing to truncate

      // The count is a count of blocks in FILE order, which is not the directory's order (issue #8813): the directory is
      // sorted by minTimestamp, the file holds the blocks in the order they were written
      final List<BlockEntry> inFileOrder = new ArrayList<>(blockDirectory);
      inFileOrder.sort(Comparator.comparingLong(entry -> entry.blockStartOffset));
      final List<BlockEntry> retained = new ArrayList<>(inFileOrder.subList(0, (int) targetBlockCount));
      if (readOnly) {
        hideBlocksNotIn(retained);
        return;
      }
      final int colCount = columns.size();
      final String tempPath = basePath + ".ts.sealed.tmp";

      // Build new directory in a local list — do NOT modify blockDirectory until after the
      // atomic file swap. If Files.move() fails, the live file and blockDirectory remain intact.
      final List<BlockEntry> newDirectory = new ArrayList<>();
      try (final RandomAccessFile tempFile = openTempFileForRewrite(tempPath, colCount)) {
        for (final BlockEntry entry : retained)
          copyBlockToFile(tempFile, entry, colCount, newDirectory);
      } catch (final IOException | RuntimeException e) {
        // a failed copy leaves no half-written file for whoever rewrites next to find (issue #9770)
        deleteTempFileIfExists();
        throw e;
      }

      refuseSwapOfClosedStore();
      try {
        stampTempFile(tempPath, newDirectory);
      } catch (final IOException | RuntimeException e) {
        deleteTempFileIfExists();
        throw e;
      }

      // Atomic file swap: close handles first (required on Windows), then atomically replace.
      // If the move fails, reopen the original file so the store remains usable.
      indexChannel.close();
      indexFile.close();

      final File oldFile = new File(basePath + ".ts.sealed");
      final File tmpFile = new File(tempPath);
      try {
        Files.move(tmpFile.toPath(), oldFile.toPath(), StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
      } catch (final IOException moveEx) {
        // Move failed — original file is still in place; reopen handles so the store stays usable
        try {
          indexFile = new RandomAccessFile(oldFile, "rw");
          indexChannel = channelOf(indexFile);
        } catch (final IOException reopenEx) {
          LogManager.instance().log(this, Level.SEVERE,
              "Failed to reopen sealed store after failed atomic move: %s", reopenEx, oldFile.getAbsolutePath());
        }
        deleteTempFileIfExists();
        throw moveEx;
      }

      // Only update in-memory state after the successful file swap
      blockDirectory.clear();
      ++directoryVersion;
      decodedColumnCache.clear();
      blockDirectory.addAll(newDirectory);
      ++directoryVersion;
      globalMinTs = Long.MAX_VALUE;
      globalMaxTs = Long.MIN_VALUE;
      for (final BlockEntry e : blockDirectory) {
        if (e.minTimestamp < globalMinTs) globalMinTs = e.minTimestamp;
        if (e.maxTimestamp > globalMaxTs) globalMaxTs = e.maxTimestamp;
      }

      indexFile = new RandomAccessFile(oldFile, "rw");
      indexChannel = channelOf(indexFile);
      rewriteHeader();
    } finally {
      directoryLock.writeLock().unlock();
    }
  }

  /**
   * The {@code READ_ONLY} form of {@link #truncateToBlockCount}: the blocks not {@code retained} leave the in-memory directory,
   * so no read sees them, and the file keeps them for the next {@code READ_WRITE} open to truncate. Caller holds the directory
   * write lock.
   */
  private void hideBlocksNotIn(final List<BlockEntry> retained) {
    blockDirectory.retainAll(new HashSet<>(retained));
    ++directoryVersion;
    decodedColumnCache.clear();
    globalMinTs = Long.MAX_VALUE;
    globalMaxTs = Long.MIN_VALUE;
    for (final BlockEntry e : blockDirectory) {
      if (e.minTimestamp < globalMinTs) globalMinTs = e.minTimestamp;
      if (e.maxTimestamp > globalMaxTs) globalMaxTs = e.maxTimestamp;
    }
  }

  /**
   * Clears the "this block's CRC has already been checked" flag on every entry, so the next read of each block
   * validates it against the entry's OWN {@code blockStartOffset} and {@code storedCRC} instead of short-circuiting
   * on the flag.
   * <p>
   * Package-private, and it exists for the #6360 regression test. Those two fields used to be assigned by
   * {@link #loadDirectory()} alone, so every entry this process wrote held zero in both; the constructor pre-setting
   * the flag on a newly written block is exactly what kept that from ever being read, and clearing the flag is the
   * only way to make a test look at what the flag was hiding.
   */
  void clearCRCValidationCache() {
    directoryLock.readLock().lock();
    try {
      for (final BlockEntry entry : blockDirectory)
        entry.crcValidated = false;
    } finally {
      directoryLock.readLock().unlock();
    }
  }

  /**
   * Drops the decoded columns this store holds (issue #8179).
   * <p>
   * Only the paths that replace the whole FILE need this. A path that rewrites blocks - compaction, downsampling,
   * retention - mints a new {@link BlockEntry#blockId} for every block whose content changed, so its stale entries
   * are unreachable rather than wrong; clearing there as well just stops them holding budget.
   */
  void clearDecodedColumnCache() {
    decodedColumnCache.clear();
  }

  /** The decoded-column cache, so a test can assert on what a second read of the same blocks did (issue #8179). */
  TimeSeriesDecodedColumnCache getDecodedColumnCache() {
    return decodedColumnCache;
  }

  public int getBlockCount() {
    directoryLock.readLock().lock();
    try {
      return blockDirectory.size();
    } finally {
      directoryLock.readLock().unlock();
    }
  }

  /**
   * Validates everything this format asserts about itself and returns one line per problem, empty when there is
   * none, plus one line per repair actually applied (issue #6340, extended by #6360).
   * <p>
   * <b>This is what {@code CHECK DATABASE} had no way to look at.</b> The checker walks record buckets and indexes;
   * a sealed store is neither, so until now the whole of a TimeSeries type's compacted data - which is most of its
   * data - was outside the reach of the tool whose job is to answer "is this database intact".
   * <p>
   * <b>The default tier reads every byte, and that is deliberate.</b> Every block carries a CRC32 over its metadata
   * and its compressed columns, and it is checked lazily on the first read of that block, so a block never read is
   * a block never verified. Doing it here reads the whole file once, sequentially. #6360 item 2 asked whether that
   * should move behind an opt-in clause and the answer is no: it is the same cost class as the record scan
   * {@code checkBuckets} already runs over every bucket of every document type, {@code CHECK DATABASE} is an
   * explicitly-invoked maintenance operation, and a tier that skipped it would answer "clean" having read only the
   * directory - which is the misleading-clean-result failure mode this whole check exists to end.
   * <p>
   * <b>{@link TimeSeriesIntegrity.Options#deep()} is the tier above it</b>, and what it adds is not "more of the
   * same": a CRC says the bytes are the bytes that were written, and says nothing about whether they mean what the
   * block claims they mean. Three things every read path takes on trust are checked only there - sorted
   * timestamps, the declared per-column statistics, and the declared distinct tag values. See
   * {@link #checkBlockContent}.
   * <p>
   * <b>What {@code FIX} may do here</b>, which #6360 item 1 asked and this answers: repair DERIVED bookkeeping and
   * nothing else. Two things qualify and both are lossless. The header's block count and global timestamp bounds
   * are recomputable from the block directory, and a wrong global bound is not cosmetic - {@link #loadDirectory}
   * reads those two straight out of the header rather than recomputing them, so a query pruned against them can
   * silently miss data this file holds. And bytes trailing the last readable block are the tail of a write that
   * did not complete, and dropping them matters more than it sounds: {@code appendBlock} writes at the END of the
   * file, so a tail nothing can read makes every block appended after it unreadable too. Only a tail that STARTS
   * with a block magic is dropped - that one is a block {@link #loadDirectory} recognised and could not read to
   * the end of, so it is incomplete by its own evidence; a tail that does not could equally be a complete block
   * whose magic took a bit flip, and that one is reported and left where a hex editor can still reach it. A block
   * that fails its CRC or its content check is NEVER discarded, repacked or rewritten either - those blocks are
   * the only copy of the samples in them, so choosing which to throw away is an operator's decision and not a
   * checker's.
   * <p>
   * The on-disk header is compared against the scanned directory only when it is not dirty. {@code appendBlock}
   * marks it dirty and {@link #flushHeader} rewrites it, so between the two the header legitimately under-reports
   * the blocks the file already holds and comparing them would report a healthy store as damaged.
   */
  public TimeSeriesIntegrity.Outcome checkIntegrity(final TimeSeriesIntegrity.Options options) throws IOException {
    final List<String> problems = new ArrayList<>();
    final List<String> repairs = new ArrayList<>();

    // A repairing run takes the WRITE lock for the whole pass rather than upgrading at the end: the two repairs
    // below rewrite the header and truncate the file, and both are only correct with respect to the very walk that
    // decided to make them, so an append landing between the two would invalidate the decision. A reporting run
    // keeps the read lock it always had - every path that mutates this file takes the write lock, so the read lock
    // alone already excludes all of them.
    final Lock lock = options.fix() ? directoryLock.writeLock() : directoryLock.readLock();
    lock.lock();
    try {
      final long fileLength = fileLength();
      if (fileLength < LEGACY_HEADER_SIZE) {
        problems.add("the file is " + fileLength + " bytes, shorter than its " + LEGACY_HEADER_SIZE + "-byte header");
        return new TimeSeriesIntegrity.Outcome(problems, repairs);
      }

      // Through readBytes() rather than a bare indexChannel.read(): a FileChannel may legally return fewer bytes
      // than asked for - not merely theoretical on a network filesystem - and the buffer's untouched tail is
      // zeros. Anywhere else that costs a retry; HERE it would turn "the read came up short" into a header or a
      // CRC that does not match, which is a false accusation of corruption made by the very code whose job is to
      // tell corruption from health. readBytes() loops and throws at a real end of file.
      final ByteBuffer headerBuf = ByteBuffer.wrap(readBytes(0, LEGACY_HEADER_SIZE));

      final int magic = headerBuf.getInt();
      if (magic != MAGIC_VALUE) {
        problems.add("the header does not start with the 'TSIX' magic (found 0x" + Integer.toHexString(magic)
            + "): the file is not a sealed store, or its first bytes were overwritten");
        return new TimeSeriesIntegrity.Outcome(problems, repairs);
      }

      final int version = headerBuf.get() & 0xFF;
      if (version > CURRENT_VERSION)
        problems.add("the header declares format version " + version + ", but this build writes and reads up to version "
            + CURRENT_VERSION);

      final int colCount = headerBuf.getShort() & 0xFFFF;
      if (colCount != columns.size())
        problems.add("the header declares " + colCount + " column(s) but the schema declares " + columns.size());

      final int storedBlockCount = headerBuf.getInt();
      final long storedMinTs = headerBuf.getLong();
      final long storedMaxTs = headerBuf.getLong();

      // a file whose header ends before its owner: the store could not have opened it, there is no block to walk
      if (fileLength < headerSizeOf(version)) {
        problems.add("the file is " + fileLength + " bytes, shorter than the " + headerSizeOf(version) + "-byte header of version " + version);
        return new TimeSeriesIntegrity.Outcome(problems, repairs);
      }
      // the store refuses such a file at open (issue #11274): reported here for a file that took its place since
      final String ownerMismatch = ownerMismatch(version >= OWNED_HEADER_VERSION ?
          ByteBuffer.wrap(readBytes(LEGACY_HEADER_SIZE, OWNER_BYTES)).getLong() : NO_OWNER, version);
      if (ownerMismatch != null)
        problems.add(ownerMismatch);

      boolean headerDisagrees = false;
      if (!headerDirty && storedBlockCount != blockDirectory.size()) {
        problems.add("the header declares " + storedBlockCount + " block(s) but scanning the file found "
            + blockDirectory.size());
        headerDisagrees = true;
      }

      final int tsColIdx = options.deep() ? findTimestampColumnIndex() : -1;

      long computedMinTs = Long.MAX_VALUE;
      long computedMaxTs = Long.MIN_VALUE;
      // Where the next block's metadata must start. Blocks are written back to back from the header onwards, so
      // this is derived from the file rather than taken from the directory - which is also what makes the entry's
      // own blockStartOffset checkable against it just below.
      long blockStart = headerSizeOf(version);
      // Whether the walk reached the end of the directory. The two totals below and the trailing-bytes check are
      // both statements about ALL the blocks, so a walk that stopped at block N cannot make either of them: what
      // it accumulated is a prefix, and reporting a prefix as the whole would turn one finding into three.
      boolean walkedEveryBlock = true;

      // The directory is ordered by minTimestamp, the file by the order its blocks were written (issue #8813): the walk
      // follows the file, which is what "blocks are written back to back" is a statement about
      final List<BlockEntry> inFileOrder = new ArrayList<>(blockDirectory);
      inFileOrder.sort(Comparator.comparingLong(e -> e.blockStartOffset));

      for (int i = 0; i < inFileOrder.size(); i++) {
        final BlockEntry entry = inFileOrder.get(i);

        if (entry.sampleCount <= 0)
          problems.add("block " + i + " (offset " + blockStart + ") declares " + entry.sampleCount + " sample(s)");
        if (entry.minTimestamp > entry.maxTimestamp)
          problems.add("block " + i + " (offset " + blockStart + ") declares min timestamp " + entry.minTimestamp
              + " above its max timestamp " + entry.maxTimestamp);

        boolean sizesUsable = true;
        for (int c = 0; c < entry.columnSizes.length; c++)
          if (entry.columnSizes[c] < 0) {
            problems.add("block " + i + " (offset " + blockStart + ") declares a negative size " + entry.columnSizes[c]
                + " for column " + c);
            sizesUsable = false;
          }

        // The metadata sits between the block's start and its first column, so a first column at or before the
        // start means the directory and the file disagree about where this block is - and every offset after it
        // is then meaningless, which is why the walk stops rather than carrying on.
        if (sizesUsable && entry.columnOffsets[0] <= blockStart) {
          problems.add("block " + i + " places its first column at " + entry.columnOffsets[0]
              + ", at or before the " + blockStart + " where the block itself starts");
          sizesUsable = false;
        }

        if (!sizesUsable) {
          walkedEveryBlock = false;
          break;
        }

        final long endOfData =
            entry.columnOffsets[entry.columnSizes.length - 1] + entry.columnSizes[entry.columnSizes.length - 1];
        if (endOfData + 4 > fileLength) {
          problems.add("block " + i + " (offset " + blockStart + ") ends at " + (endOfData + 4)
              + ", past the end of a file of " + fileLength + " bytes: it was truncated");
          walkedEveryBlock = false;
          break;
        }

        if (entry.minTimestamp < computedMinTs)
          computedMinTs = entry.minTimestamp;
        if (entry.maxTimestamp > computedMaxTs)
          computedMaxTs = entry.maxTimestamp;

        // Recomputed from the FILE, not delegated to validateBlockCRC(): that one returns early for a block whose
        // flag is already set, which is right for a read (a block is immutable once written, so paying twice buys
        // nothing) and wrong here - a second CHECK DATABASE in the same process would answer "clean" without
        // having read a byte. Both sides therefore come from the file: the bytes from blockStart, and the CRC from
        // where the writer put it, immediately after the data.
        final int blockSize = (int) (endOfData - blockStart);
        final int storedCRC = ByteBuffer.wrap(readBytes(endOfData, 4)).getInt();
        final byte[] blockBytes = readBytes(blockStart, blockSize);

        final CRC32 crc = new CRC32();
        crc.update(blockBytes);
        final boolean crcMatches = (int) crc.getValue() == storedCRC;
        if (!crcMatches)
          problems.add("block " + i + ": CRC mismatch at offset " + blockStart + " (stored=0x"
              + Integer.toHexString(storedCRC) + ", computed=0x" + Integer.toHexString((int) crc.getValue())
              + "): its metadata or its compressed columns are not the bytes that were written");

        // Memory against disk (#6360 item 3). These two fields used to be filled in by loadDirectory alone, so an
        // entry this process wrote carried zero in both and every reader of them would have gone to offset 0 -
        // latent only because crcValidated short-circuits them. Now that every write path fills them in, the
        // comparison is meaningful for every entry, and a mismatch means the directory in memory would read a
        // different block than the one the file holds here.
        final boolean offsetsAgree = entry.blockStartOffset == blockStart;
        if (!offsetsAgree)
          problems.add("block " + i + ": the directory in memory places it at offset " + entry.blockStartOffset
              + " but the file has it at " + blockStart);
        if (crcMatches && entry.storedCRC != storedCRC)
          problems.add("block " + i + " (offset " + blockStart + "): the directory in memory holds CRC 0x"
              + Integer.toHexString(entry.storedCRC) + " but the file stores 0x" + Integer.toHexString(storedCRC));

        // Two preconditions, and skipping the decode when either fails is what keeps ONE fault reading as one
        // finding. A block that already failed its CRC decodes to noise, every line of it a consequence of the
        // failure already reported. And a directory that disagrees about where the block STARTS disagrees about
        // where its columns are - checkBlockContent slices them at entry.columnOffsets[c] minus this blockStart -
        // so it would report wrong statistics, or an undecodable block, for a block whose real problem is the
        // offset mismatch reported two lines above.
        if (options.deep() && crcMatches && offsetsAgree)
          checkBlockContent(i, entry, blockStart, blockBytes, tsColIdx, problems);

        blockStart = endOfData + 4;
      }

      boolean boundsDisagree = false;
      if (walkedEveryBlock && !headerDirty && !blockDirectory.isEmpty()) {
        if (storedMinTs != computedMinTs) {
          problems.add("the header declares global min timestamp " + storedMinTs + " but the blocks hold "
              + computedMinTs);
          boundsDisagree = true;
        }
        if (storedMaxTs != computedMaxTs) {
          problems.add("the header declares global max timestamp " + storedMaxTs + " but the blocks hold "
              + computedMaxTs);
          boundsDisagree = true;
        }
      }

      final long orphanTailBytes = walkedEveryBlock ? fileLength - blockStart : 0;
      // Whether the tail is PROVABLY a block that was never finished. The directory scan stops at the first thing
      // that is not a block magic, so a tail that DOES start with one is a block loadDirectory recognised and then
      // could not read to the end of - incomplete by its own evidence, and safe to drop. A tail that does not is
      // ambiguous: it can be an append that died before its magic reached the disk, or a COMPLETE block whose
      // magic took a bit flip, and the second is a block a hex editor could still recover. FIX drops only the
      // first, which is the whole difference between reclaiming a partial write and destroying the last block.
      final boolean tailIsUnfinishedBlock = orphanTailBytes >= 4
          && isBlockMagic(ByteBuffer.wrap(readBytes(blockStart, 4)).getInt());

      if (orphanTailBytes > 0)
        // A partial block left by an interrupted append is invisible to every other reader: it is neither used
        // nor reported. Say so - and say so with teeth, because appendBlock writes at the END of the file, so
        // every block appended from here on lands PAST the tail and is invisible for the same reason.
        problems.add(orphanTailBytes + " byte(s) follow the last readable block and belong to no block: "
            + (tailIsUnfinishedBlock ?
            "a block whose write did not complete" :
            "the tail of a write that did not complete, or a complete block whose magic was overwritten")
            + ". They are ignored by every read path, and so is anything appended after them"
            + (tailIsUnfinishedBlock ? "" : ". FIX leaves them alone: dropping them would destroy the block if it "
                + "is the second of those"));

      if (options.fix() && !readOnly && walkedEveryBlock) {
        // Truncation first: it changes the file length the header is about to be written for, and it removes only
        // bytes the directory scan already refuses to read.
        if (tailIsUnfinishedBlock) {
          indexFile.setLength(blockStart);
          FileUtils.force(indexChannel, true);
          repairs.add("dropped " + orphanTailBytes + " byte(s) of an incomplete write trailing the last block");
        }

        if (headerDisagrees || boundsDisagree) {
          // The in-memory bounds were READ from the header at open and never recomputed, so they carry the same
          // wrong values the header does; the directory is the authority here, exactly as it is for the count.
          globalMinTs = blockDirectory.isEmpty() ? Long.MAX_VALUE : computedMinTs;
          globalMaxTs = blockDirectory.isEmpty() ? Long.MIN_VALUE : computedMaxTs;
          rewriteHeader();
          headerDirty = false;
          repairs.add("rewrote the header from the block directory: " + blockDirectory.size() + " block(s)"
              + (blockDirectory.isEmpty() ? "" : ", timestamps " + globalMinTs + ".." + globalMaxTs));
        }
      }
    } finally {
      lock.unlock();
    }

    return new TimeSeriesIntegrity.Outcome(problems, repairs);
  }

  /**
   * Report-only overload for callers that only want the default tier - the shape this had before #6360.
   */
  public List<String> checkIntegrity() throws IOException {
    return checkIntegrity(TimeSeriesIntegrity.Options.REPORT_ONLY).problems();
  }

  /**
   * Decodes one block and reconciles it against what its own metadata says about it - the {@code DEEP} tier
   * (issue #6360 item 1).
   * <p>
   * <b>Why decoding earns its cost.</b> The block's CRC already proves the bytes are the bytes that were written.
   * What it cannot prove is that they mean what the block claims, and three read paths answer queries from those
   * claims without ever looking at the values:
   * <ul>
   * <li>{@code iterateRange} binary-searches a block's timestamps with {@code lowerBound}/{@code upperBound}, so
   * timestamps that are not sorted make it silently return a subset of the matching rows;</li>
   * <li>the aggregation push-down answers {@code MIN}/{@code MAX}/{@code SUM}/{@code AVG}/{@code COUNT} straight
   * from the declared per-column statistics without decompressing anything, so a wrong statistic is a wrong query
   * result that no later read ever contradicts;</li>
   * <li>block-level tag pruning SKIPS a whole block whose declared distinct tag values do not contain the value
   * being filtered on, so a distinct set missing a value it actually holds hides those rows entirely.</li>
   * </ul>
   * Each of those is a wrong ANSWER rather than an error, which is the category of damage a checker exists for.
   * <p>
   * The bytes are the ones already read for the CRC, so this costs decompression and no extra I/O. Sums are
   * compared with a relative tolerance because a {@code double} accumulation is only reproducible to within its own
   * rounding; minima, maxima, counts and timestamps are compared exactly, because they are values taken from the
   * data rather than computed over it.
   */
  private void checkBlockContent(final int blockIndex, final BlockEntry entry, final long blockStart,
      final byte[] blockBytes, final int tsColIdx, final List<String> problems) {
    final String where = "block " + blockIndex + " (offset " + blockStart + ")";
    try {
      final long[] timestamps = DeltaOfDeltaCodec.decode(sliceBlockColumn(entry, blockStart, blockBytes, tsColIdx));

      if (timestamps.length != entry.sampleCount)
        problems.add(where + " declares " + entry.sampleCount + " sample(s) but its timestamp column decodes to "
            + timestamps.length);

      if (timestamps.length > 0) {
        long decodedMin = timestamps[0];
        long decodedMax = timestamps[0];
        int unsortedAt = -1;
        for (int i = 1; i < timestamps.length; i++) {
          if (timestamps[i] < decodedMin)
            decodedMin = timestamps[i];
          if (timestamps[i] > decodedMax)
            decodedMax = timestamps[i];
          if (unsortedAt < 0 && timestamps[i] < timestamps[i - 1])
            unsortedAt = i;
        }

        if (unsortedAt >= 0)
          problems.add(where + " holds timestamps out of order at position " + unsortedAt + " ("
              + timestamps[unsortedAt] + " follows " + timestamps[unsortedAt - 1]
              + "): the range iterator binary-searches them, so a query over this block silently returns a subset");
        if (decodedMin != entry.minTimestamp)
          problems.add(where + " declares min timestamp " + entry.minTimestamp + " but its timestamps start at "
              + decodedMin);
        if (decodedMax != entry.maxTimestamp)
          problems.add(where + " declares max timestamp " + entry.maxTimestamp + " but its timestamps end at "
              + decodedMax);
      }

      for (int c = 0; c < columns.size(); c++) {
        if (c == tsColIdx)
          continue;

        final ColumnDefinition column = columns.get(c);
        final byte[] compressed = sliceBlockColumn(entry, blockStart, blockBytes, c);

        switch (column.getCompressionHint()) {
        case GORILLA_XOR -> checkNumericColumn(where, entry, c, column, GorillaXORCodec.decode(compressed), problems);
        case SIMPLE8B -> {
          final IntegralColumn integral = IntegralColumn.decode(compressed);
          if (entry.exactStats[c])
            checkIntegralColumn(where, entry, c, column, integral, problems);
          else
            checkNumericColumn(where, entry, c, column, integralAsDoubles(integral), problems);
        }
        case DICTIONARY -> checkDictionaryColumn(where, entry, c, column, DictionaryCodec.decode(compressed), problems);
        default -> {
          // NONE / DELTA_OF_DELTA on a non-timestamp column: nothing this tier can assert about it.
        }
        }
      }
    } catch (final Exception e) {
      // A block whose CRC matched and whose bytes will not decode is a finding in its own right - the format and
      // the codec disagree about what those bytes are - and never a reason to abandon the rest of the file.
      problems.add(where + " passed its CRC but could not be decoded: " + e.getMessage());
    }
  }

  /**
   * The bytes of one column of a block, sliced out of the block image the CRC pass already read.
   */
  private static byte[] sliceBlockColumn(final BlockEntry entry, final long blockStart, final byte[] blockBytes,
      final int colIdx) {
    final int from = (int) (entry.columnOffsets[colIdx] - blockStart);
    return Arrays.copyOfRange(blockBytes, from, from + entry.columnSizes[colIdx]);
  }

  /**
   * Whether column {@code c} carries a {@code {min, max, sum}} triplet in a block header.
   * <p>
   * A shorthand for {@link ColumnDefinition#carriesBlockStatistics()}, the ONE definition every writer
   * ({@link #downsampleBlocks}, the block rebuilds, {@code TimeSeriesShard}'s compaction), the reader and the DEEP
   * check share, because the block format stores the triplets positionally with no column index: they must agree on
   * exactly which columns contribute one or the statistics land on the wrong columns (issue #10878). The answer is the
   * codec - the numeric codecs are the ones {@link #reduceNumericStats} is run for - and deliberately NOT the value of
   * the declared minimum, which since issue #7043 can legitimately be NaN for a column whose samples are all NaN.
   */
  private boolean hasNumericStats(final int c) {
    return columns.get(c).carriesBlockStatistics();
  }

  /**
   * Whether a declared statistic disagrees with the one recomputed from the column's values.
   * <p>
   * Plain {@code !=} cannot answer this since issue #7043: NaN is a legitimate declaration (the column carries no
   * real sample), and {@code NaN != NaN} is true, so it would report every correctly-declared all-NaN column as
   * damaged. Comparing "is either one absent" first, and only then the numbers, keeps the real-number comparison
   * exactly as it was - {@code -0.0} and {@code 0.0} still agree, as they always did.
   */
  private static boolean statisticDiffers(final double declared, final double recomputed) {
    if (TimeSeriesNaN.isAbsent(declared) || TimeSeriesNaN.isAbsent(recomputed))
      return TimeSeriesNaN.isAbsent(declared) != TimeSeriesNaN.isAbsent(recomputed);
    return declared != recomputed;
  }

  /**
   * Reduces one numeric column to the {@code {min, max, sum, count}} statistics a block declares for it: the
   * extremes and the sum of its REAL samples, and how many of those there were - {@code count} is returned as a
   * double purely so the four travel in one primitive array, and is exact (it never exceeds a block's sample count).
   * <p>
   * ONE definition, shared by the two write paths that produce the triple ({@link #downsampleBlocks} and
   * {@code TimeSeriesShard}'s compaction) and by the DEEP check that verifies it. It used to be three copies of the
   * same loop, and the failure mode of letting them drift belongs squarely to the checker: a verification reducing
   * differently from the writer reports a healthy block as damaged, which is the one thing an integrity check must
   * never do.
   */
  static double[] reduceNumericStats(final double[] values) {
    // All four follow the one NaN policy of the subsystem (issues #7043, #7089): NaN is absent, and a column with
    // no real value declares NaN statistics - which is already how the format says "this column carries no
    // statistics", the marker writeBlock() and the DEEP checker both read. The previous +/-Double.MAX_VALUE seed
    // was a finite double that survived into the block header, and the aggregation push-down answers MIN/MAX
    // straight out of that header, so an all-NaN column made the fast path return Double.MAX_VALUE as if it were a
    // measurement. The sum used to be a plain +=, which one NaN sample turned into NaN for the whole block, and
    // the push-down answered SUM/AVG out of that as well: a Grafana panel lost the entire bucket to one absent
    // sample. The count of real samples is what AVG divides by, and what lets that fast path stay exact.
    double min = TimeSeriesNaN.ABSENT;
    double max = TimeSeriesNaN.ABSENT;
    double sum = TimeSeriesNaN.ABSENT;
    long count = 0;
    for (final double d : values) {
      min = TimeSeriesNaN.min(min, d);
      max = TimeSeriesNaN.max(max, d);
      sum = TimeSeriesNaN.sum(sum, count, d);
      count = TimeSeriesNaN.countIfPresent(count, d);
    }
    return new double[] { min, max, sum, count };
  }

  /**
   * The statistics a block declares for every column, in schema order; non-numeric columns hold NaN and zero.
   */
  record BlockStats(double[] mins, double[] maxs, double[] sums, long[] counts, long[] exactMins, long[] exactMaxs,
                    long[] exactSumsLo, long[] exactSumsHi, boolean[] exact) {
    /** Double statistics only: a writer proves or computes the exact ones of every SIMPLE8B column (withExactIntegralStats). */
    BlockStats(final double[] mins, final double[] maxs, final double[] sums, final long[] counts) {
      this(mins, maxs, sums, counts, null, null, null, null, null);
    }
  }

  /**
   * The statistics a rewrite declares for a block it copies. They are the block's own, except where a legacy block
   * left a column's count {@link BlockEntry#COUNT_UNKNOWN} (issue #7089): the current layout never carries that
   * marker, so the column is decoded once, here, and its sum and count computed under the policy - which is exactly
   * how the rewrite upgrades such a block, and why the marker cannot outlive the next compaction.
   */
  private BlockStats blockStatsOf(final BlockEntry entry, final byte[][] compressedCols) throws IOException {
    double[] sums = entry.columnSums;
    long[] counts = entry.columnCounts;
    for (int c = 0; c < columns.size(); c++) {
      // an integral column is recomputed exactly below whatever it declares
      if (counts[c] != BlockEntry.COUNT_UNKNOWN || (hasNumericStats(c) && columns.get(c).storesExactIntegers()))
        continue;
      if (sums == entry.columnSums) {
        sums = sums.clone();
        counts = counts.clone();
      }
      final double[] stats = reduceNumericStats(decompressDoubleColumnFromBytes(compressedCols[c], c));
      sums[c] = stats[2];
      counts[c] = (long) stats[3];
    }
    // The exact statistics of the integral columns where the block has them; withExactIntegralStats completes the others
    return withExactIntegralStats(new BlockStats(entry.columnMins, entry.columnMaxs, sums, counts, entry.exactMins, entry.exactMaxs,
        entry.exactSumsLo, entry.exactSumsHi, entry.exactStats), compressedCols);
  }

  /**
   * Whether one of the requests reads a column whose header cannot answer it - a legacy block that summed over a
   * NaN sample, see {@link BlockEntry#COUNT_UNKNOWN}. SUM and AVG need its sum, and MIN and MAX need the count
   * recorded next to their value, which the header does not have either; only COUNT, which reads the block's row
   * count, is unaffected. Such a block takes the decompressing path for the whole request list: one pass over it
   * is cheaper than two.
   */
  private static boolean needsValues(final BlockEntry entry, final List<MultiColumnAggregationRequest> requests,
      final int[] schemaColIndices, final boolean[] exact) {
    for (int r = 0; r < requests.size(); r++)
      if (requests.get(r).type() != AggregationType.COUNT
          && (entry.columnCounts[schemaColIndices[r]] == BlockEntry.COUNT_UNKNOWN
          // an exact request over an older block whose doubles do not prove its integral statistics (issue #9720)
          || (exact[r] && !entry.exactStats[schemaColIndices[r]])))
        return true;
    return false;
  }

  private static boolean isBlockMagic(final int magic) {
    return magic == BLOCK_MAGIC_VALUE || magic == BLOCK_MAGIC_VALUE_V2 || magic == BLOCK_MAGIC_VALUE_V3
        || magic == BLOCK_MAGIC_VALUE_V4 || magic == BLOCK_MAGIC_VALUE_V5;
  }

  /**
   * {@link #reduceNumericStats(double[])} over the boxed values a write path holds, unboxed exactly the way
   * {@link #compressColumn} unboxes them so the statistics describe the bytes that get written. Which is why it
   * takes the column: a null is absent on every column - the NaN itself on a floating-point one (issue #7743), a zero the
   * block's null bitmap marks on an integral one (issue #9721) - and the declared minimum has to agree with the encoder about
   * that. An integral column's write path goes through {@link StatsBuilder}, which keeps its statistics exact.
   */
  static double[] reduceNumericStats(final ColumnDefinition col, final Object[] values) {
    final double[] unboxed = new double[values.length];
    for (int i = 0; i < values.length; i++)
      unboxed[i] = col.storedNumericValueOf(values[i]);
    return reduceNumericStats(unboxed);
  }

  /**
   * Reconciles one numeric column's decoded values against the min/max/sum the block declares for it - the numbers
   * the aggregation push-down answers from without decompressing anything.
   */
  private void checkNumericColumn(final String where, final BlockEntry entry, final int colIdx,
      final ColumnDefinition column, final double[] values, final List<String> problems) {
    if (values.length != entry.sampleCount) {
      problems.add(where + " declares " + entry.sampleCount + " sample(s) but column '" + column.getName()
          + "' decodes to " + values.length);
      return;
    }

    if (values.length == 0)
      return;

    final double[] stats = reduceNumericStats(values);
    final double min = stats[0];
    final double max = stats[1];
    final double sum = stats[2];
    final long count = (long) stats[3];

    // A block written before issue #7043 declares the OLD +/-Double.MAX_VALUE seed for a column whose samples
    // are all NaN, and the aggregation push-down answers MIN/MAX straight out of that header - so it hands the
    // seed back as a measurement until the block is rewritten. Reported by name, because a generic "declares
    // 1.79E308 but its values start at NaN" says nothing about what to do, and there IS something to do.
    if (TimeSeriesNaN.isAbsent(min) && (entry.columnMins[colIdx] == Double.MAX_VALUE
        || entry.columnMaxs[colIdx] == -Double.MAX_VALUE)) {
      problems.add(where + " declares the pre-#7043 min/max seed for column '" + column.getName()
          + "', whose samples are all NaN: an aggregation answered from this block's header returns "
          + Double.MAX_VALUE + " as if it were data. Recompacting or downsampling the block rewrites the header "
          + "with the current policy (NaN = no sample)");
      return;
    }

    // NaN is a legitimate declaration since issue #7043 - it is what a column with no real sample records - so
    // the reconciliation has to compare it as a value rather than skip on it. NaN != NaN in Java, so a plain
    // '!=' would report every correctly-declared all-NaN column as damaged, and would equally MISS a block that
    // declares NaN over real data.
    if (statisticDiffers(entry.columnMins[colIdx], min))
      problems.add(where + " declares min " + entry.columnMins[colIdx] + " for column '" + column.getName()
          + "' but its values start at " + min + ": an aggregation answered from this block would be wrong");
    if (statisticDiffers(entry.columnMaxs[colIdx], max))
      problems.add(where + " declares max " + entry.columnMaxs[colIdx] + " for column '" + column.getName()
          + "' but its values reach " + max + ": an aggregation answered from this block would be wrong");
    // Relative, because summing the same doubles is only reproducible to within the rounding of the accumulation
    // itself - an absolute bound would fire on a healthy block of large values and pass on a damaged block of
    // small ones.
    final double declaredSum = entry.columnSums[colIdx];
    final long declaredCount = entry.columnCounts[colIdx];
    // A legacy block that summed over a NaN sample declares no usable sum and no count (issue #7089), and says so
    // with COUNT_UNKNOWN: nothing but COUNT is answered from that header, so there is nothing to verify, and the
    // next rewrite of the block replaces both. It is not a problem of the block - it is a block of its time.
    if (declaredCount == BlockEntry.COUNT_UNKNOWN)
      return;
    if (declaredCount != count)
      problems.add(where + " declares " + declaredCount + " real sample(s) for column '" + column.getName()
          + "' but its values hold " + count + ": an average answered from this block would be wrong");
    if (Double.isNaN(sum) != Double.isNaN(declaredSum))
      problems.add(where + " declares sum " + declaredSum + " for column '" + column.getName()
          + "' but its values add up to " + sum + ": an aggregation answered from this block would be wrong");
    else if (Math.abs(sum - declaredSum) > SUM_RELATIVE_TOLERANCE * Math.max(1.0, Math.abs(sum)))
      problems.add(where + " declares sum " + declaredSum + " for column '" + column.getName()
          + "' but its values add up to " + sum + ": an aggregation answered from this block would be wrong");
  }

  /**
   * Reconciles an integral column's decoded values against the EXACT statistics the block declares for it (issue #9720): the
   * numbers the aggregation push-down answers a MIN/MAX/SUM/AVG of the column from, so they have to be the values, exactly.
   */
  private void checkIntegralColumn(final String where, final BlockEntry entry, final int colIdx, final ColumnDefinition column,
      final IntegralColumn values, final List<String> problems) {
    if (values.size() != entry.sampleCount) {
      problems.add(where + " declares " + entry.sampleCount + " sample(s) but column '" + column.getName() + "' decodes to "
          + values.size());
      return;
    }
    final StatsBuilder recomputed = new StatsBuilder(columns);
    recomputed.addIntegral(colIdx, values);
    final BlockStats stats = recomputed.build();
    final long count = stats.counts()[colIdx];
    if (entry.columnCounts[colIdx] != count) {
      problems.add(where + " declares " + entry.columnCounts[colIdx] + " sample(s) with a value for column '" + column.getName()
          + "' but its values hold " + count + ": an aggregation answered from this block would be wrong");
      return;
    }
    if (count == 0)
      return;
    if (entry.exactMins[colIdx] != stats.exactMins()[colIdx])
      problems.add(where + " declares min " + entry.exactMins[colIdx] + " for column '" + column.getName() + "' but its values start at "
          + stats.exactMins()[colIdx] + ": an aggregation answered from this block would be wrong");
    if (entry.exactMaxs[colIdx] != stats.exactMaxs()[colIdx])
      problems.add(where + " declares max " + entry.exactMaxs[colIdx] + " for column '" + column.getName() + "' but its values reach "
          + stats.exactMaxs()[colIdx] + ": an aggregation answered from this block would be wrong");
    if (entry.exactSumsLo[colIdx] != stats.exactSumsLo()[colIdx] || entry.exactSumsHi[colIdx] != stats.exactSumsHi()[colIdx])
      problems.add(where + " declares sum " + ExactLongSum.toNumber(entry.exactSumsLo[colIdx], entry.exactSumsHi[colIdx]) + " for column '"
          + column.getName() + "' but its values add up to " + ExactLongSum.toNumber(stats.exactSumsLo()[colIdx], stats.exactSumsHi()[colIdx])
          + ": an aggregation answered from this block would be wrong");
  }

  /**
   * Checks that a TAG column's declared distinct values cover the values it actually holds. They are what
   * block-level pruning SKIPS a block on, so a value present in the data but missing from the declaration makes
   * every query filtering on it miss this block entirely.
   */
  private void checkDictionaryColumn(final String where, final BlockEntry entry, final int colIdx,
      final ColumnDefinition column, final String[] values, final List<String> problems) {
    if (values.length != entry.sampleCount) {
      problems.add(where + " declares " + entry.sampleCount + " sample(s) but column '" + column.getName()
          + "' decodes to " + values.length);
      return;
    }

    if (column.getRole() != ColumnDefinition.ColumnRole.TAG || entry.tagDistinctValues == null
        || entry.tagDistinctValues[colIdx] == null)
      return;

    final Set<String> declared = new HashSet<>(Arrays.asList(entry.tagDistinctValues[colIdx]));
    final Set<String> missing = new LinkedHashSet<>();
    for (final String value : values)
      if (!declared.contains(value != null ? value : ""))
        missing.add(String.valueOf(value));

    if (!missing.isEmpty())
      problems.add(where + " holds tag value(s) " + missing + " in column '" + column.getName()
          + "' that its declared distinct set does not list: block pruning skips this block for those values, so "
          + "the rows carrying them are unreachable");
  }

  /**
   * Returns how many times {@link #downsampleBlocks} actually rewrote the sealed file. A steady-state
   * maintenance cycle (nothing new old enough to reduce) must not increment this. Used by regression tests
   * to assert downsampling idempotency (issue #4599).
   */
  long getDownsampleRewriteCount() {
    directoryLock.readLock().lock();
    try {
      return downsampleEpoch;
    } finally {
      directoryLock.readLock().unlock();
    }
  }

  /**
   * Returns the most (tag set, bucket) accumulators the latest {@link #downsampleBlocks} pass that rewrote the file held at once.
   * Used by regression tests to assert that the heap of a pass does not grow with the history it folds (issue #12586).
   */
  long getDownsamplePeakAccumulators() {
    directoryLock.readLock().lock();
    try {
      return downsamplePeakAccumulators;
    } finally {
      directoryLock.readLock().unlock();
    }
  }

  /**
   * Returns the current on-disk size of the sealed-store file in bytes. Used by the HA compaction
   * path to decide whether the rewritten sealed store would be too large to ship inline in a single
   * Raft entry (issue #4382).
   */
  public long getFileSizeBytes() throws IOException {
    directoryLock.readLock().lock();
    try {
      return fileLength();
    } finally {
      directoryLock.readLock().unlock();
    }
  }

  /**
   * Returns the total number of samples across all sealed blocks.
   * O(blockCount), all data already in memory from the block directory.
   */
  public long getTotalSampleCount() {
    directoryLock.readLock().lock();
    try {
      long total = 0;
      for (final BlockEntry entry : blockDirectory)
        total += entry.sampleCount;
      return total;
    } finally {
      directoryLock.readLock().unlock();
    }
  }

  public long getGlobalMinTimestamp() {
    return globalMinTs;
  }

  public long getGlobalMaxTimestamp() {
    return globalMaxTs;
  }

  public long getBlockMinTimestamp(final int blockIndex) {
    directoryLock.readLock().lock();
    try {
      return blockDirectory.get(blockIndex).minTimestamp;
    } finally {
      directoryLock.readLock().unlock();
    }
  }

  public long getBlockMaxTimestamp(final int blockIndex) {
    directoryLock.readLock().lock();
    try {
      return blockDirectory.get(blockIndex).maxTimestamp;
    } finally {
      directoryLock.readLock().unlock();
    }
  }

  /**
   * Closes the store for good. Under the directory WRITE lock, which every swap of the sealed file holds (issue #10867): a swap
   * either completes before the store is closed or finds it closed and refuses, whoever closes it - a drop, or an engine replaced by
   * a schema reload, whose successor has the file open itself.
   */
  @Override
  public void close() throws IOException {
    directoryLock.writeLock().lock();
    try {
      flushHeader();
    } finally {
      try {
        // MARKED CLOSED EVEN WHEN THE FLUSH FAILS, SO NO LATER READ REOPENS A STORE ITS OWNER CLOSED (#9621)
        synchronized (channelReopenLock) {
          closed = true;
          if (indexChannel != null && indexChannel.isOpen())
            indexChannel.close();
          if (indexFile != null)
            indexFile.close();
        }
      } finally {
        directoryLock.writeLock().unlock();
      }
    }
  }

  /**
   * Returns the sealed-store file name (relative, e.g. {@code weather_shard_0.ts.sealed}). Used as the
   * blob key when shipping the sealed store to HA followers.
   */
  public String getSealedFileName() {
    return new File(basePath + ".ts.sealed").getName();
  }

  /**
   * The same name as {@link #getSealedFileName()}, derived from the type and shard alone so a caller that has no
   * store to ask can still address the file - which is the whole point: the HA apply path needs it precisely when
   * the store could not be opened and there is no instance to ask (issue #6839). Deriving it locally is also why
   * that path never uses the file name carried in the replicated blob: a name is a name until it is used to open a
   * file, and one arriving over the wire has no business selecting a path on this node.
   * <p>
   * The {@code <type>_shard_<index>} half must stay in step with the shard name {@code TimeSeriesShard}'s
   * constructor builds; the suffix is this class's own.
   */
  public static String sealedFileNameFor(final String typeName, final int shardIndex) {
    LocalTimeSeriesType.checkValidName(typeName);
    return typeName + "_shard_" + shardIndex + ".ts.sealed";
  }

  /**
   * Every sealed store in a database directory, as files. This is the only way to find them: a sealed store is
   * opened with raw {@link RandomAccessFile}/{@link FileChannel} I/O and is never registered as a
   * {@code ComponentFile}, so it appears in neither {@code FileManager.getFiles()} nor a {@code PageSnapshot} -
   * which is what made a full backup omit every compacted sample (issue #7280) and, before it, an HA snapshot
   * ship (issue #4382).
   * <p>
   * The suffix match is exact and therefore excludes the two neighbours that share its prefix and must never be
   * copied anywhere: {@code .ts.sealed.tmp}, the half-written file of a compaction in flight, and
   * {@code .ts.sealed.incoming}, the staging file of an HA install. It is also narrow enough not to pick up an
   * unrelated file that happens to live in the database directory - a backup archive written there, say.
   *
   * @param databaseDirectory the database directory to list
   *
   * @return the sealed-store files, never {@code null} and empty when the directory holds none or cannot be read
   */
  public static File[] listSealedFiles(final File databaseDirectory) {
    final File[] files = listSealedFilesOrNull(databaseDirectory);
    return files != null ? files : EMPTY_FILES;
  }

  /**
   * {@link #listSealedFiles(File)} without the empty-array fallback, so a caller that cares can tell a directory
   * it could NOT list apart from one holding no sealed store (code review on PR #7474).
   * <p>
   * The two are the same answer to {@code listSealedFiles} and must not be to a checksum or a backup: answering
   * "this database has no sealed store" for a directory that could not be read produces a file set that is
   * silently short of every one of them, which is indistinguishable from a correct answer at every layer above.
   *
   * @return the sealed-store files, or {@code null} when the directory does not exist or cannot be listed
   */
  public static File[] listSealedFilesOrNull(final File databaseDirectory) {
    return databaseDirectory.listFiles((dir, name) -> name.endsWith(FILE_EXTENSION));
  }

  /**
   * Reads the entire sealed-store file into a byte array. Used on the HA leader to capture the
   * post-compaction (or post-retention/downsampling) sealed bytes so they can be shipped to followers.
   * The header is flushed first so the on-disk image is current.
   */
  public byte[] readWholeSealedFile() throws IOException {
    flushHeader();
    directoryLock.readLock().lock();
    try {
      final long len = fileLength();
      if (len > Integer.MAX_VALUE)
        throw new IOException("Sealed store file too large to ship: " + len + " bytes");
      // A POSITIONED read rather than seek + readFully on the RandomAccessFile: two callers under the read lock would share
      // its file pointer. Through readBytes(), so an interrupt closing the shared channel mid-copy is recovered (#9621).
      return readBytes(0, (int) len);
    } finally {
      directoryLock.readLock().unlock();
    }
  }

  /**
   * Atomically replaces this sealed store's file with the supplied bytes (received from the HA leader)
   * and reopens it, rebuilding the in-memory block directory. Holds the write lock so concurrent
   * scans/iterations never observe a half-swapped file or a stale {@code FileChannel}.
   * <p>
   * The existing file handle is closed before the swap so the replace succeeds on platforms (Windows)
   * that forbid replacing a file while it is open.
   */
  public void installSealedFileBytes(final byte[] bytes) throws IOException {
    final File incoming = new File(basePath + ".ts.sealed.incoming");
    try (final FileOutputStream fos = new FileOutputStream(incoming)) {
      fos.write(bytes);
      FileUtils.sync(fos.getFD());
    }
    installSealedFile(incoming);
  }

  /**
   * The same install as {@link #installSealedFileBytes(byte[])} for a replacement that is ALREADY a file
   * (issue #4416): a sealed store too large for one Raft entry reaches a follower as an ordered sequence of
   * slices, which it stages on disk rather than in heap, so what it has to install is a path and not an array.
   * <p>
   * {@code incoming} is CONSUMED - it is moved onto this store's file, so it no longer exists afterwards. On any
   * failure it is left where it is, for the caller to remove or reuse.
   */
  public void installSealedFile(final File incoming) throws IOException {
    directoryLock.writeLock().lock();
    try {
      // a store closed on purpose takes no image either (issue #10867): the incoming file is the caller's, and is left to it
      if (closed)
        throw new IOException("Sealed store '" + basePath + FILE_EXTENSION
            + "' was closed on purpose (its type was dropped or its engine replaced): the image is not installed");
      // an image written for another shard is refused before it replaces anything (issue #11274): the file in place stays readable
      checkIncomingOwner(incoming);

      // Close current handles before replacing the file (required on Windows).
      try {
        if (indexChannel != null && indexChannel.isOpen())
          indexChannel.close();
      } catch (final IOException ignored) {
      }
      try {
        if (indexFile != null)
          indexFile.close();
      } catch (final IOException ignored) {
      }

      final File target = new File(basePath + ".ts.sealed");
      Files.move(incoming.toPath(), target.toPath(), StandardCopyOption.REPLACE_EXISTING);

      indexFile = new RandomAccessFile(target, "rw");
      indexChannel = channelOf(indexFile);

      // What this node held a moment ago, so the image can be compared against it below.
      final Set<Long> previousBlockIds = new HashSet<>(blockDirectory.size());
      for (final BlockEntry entry : blockDirectory)
        previousBlockIds.add(entry.blockId);

      blockDirectory.clear();
      ++directoryVersion;
      decodedColumnCache.clear();
      globalMinTs = Long.MAX_VALUE;
      globalMaxTs = Long.MIN_VALUE;
      headerDirty = false;
      if (fileLength() >= LEGACY_HEADER_SIZE)
        loadDirectory();
      else
        writeEmptyHeader();

      adoptRewriteHistoryOf(previousBlockIds);
    } finally {
      directoryLock.writeLock().unlock();
    }
  }

  /**
   * Reads, off the image this node has just adopted, what the LEADER did to it - so a walk in flight over the
   * blocks it replaces gets the same answer it would have got had the rewrite happened here (review of PR #8197).
   * <p>
   * <b>Why the install needs this at all.</b> {@link #downsampleEpoch} only ever sees a downsample THIS process
   * ran, and the one that matters most happens on another node: a follower adopts the leader's sealed file
   * wholesale, so if the leader downsampled between a walk's snapshot and that install, the image arrives
   * carrying coarse blocks with new ids while this node's epoch has not moved. Its snapshot entries then resolve
   * to nothing, the walk counts them as retention loss and answers short - issue #8166 exactly, reached through
   * the one path where this process did no downsampling at all.
   * <p>
   * <b>Why the directory's geometry cannot answer it instead.</b> The obvious test - "does the live directory
   * still span this block's range?" - looks right and is not: downsampling MOVES timestamps, folding each row
   * onto its bucket floor, so the coarse blocks can sit entirely BELOW the fine ones they replaced. A store whose
   * rows span 1000..6000 downsampled to ten-second buckets holds one block at timestamp 0. Containment, overlap
   * and every other range test answer "outside" for a block that was replaced rather than removed.
   * <p>
   * <b>What the image does say.</b> Two things, neither needing a byte of new file format:
   * <ul>
   *   <li>Nothing below the new directory's first block, and nothing above its last, exists any more. That is a
   *       statement about the live store whatever caused it, so it is recorded as a retention boundary - and it
   *       is what keeps an install of a leader-RETIRED image from being mistaken for a coarsening one, since the
   *       blocks it dropped all lie below the new first block.</li>
   *   <li>Ids that went away WHILE OTHERS ARRIVED mean the leader rewrote those blocks rather than retiring
   *       them: compaction, truncation and a plain re-install all preserve the ids of what they keep (issues
   *       #7973 and #8043), so the only way an id disappears and a new one takes its place is that the rows
   *       behind it were rebuilt. The epoch moves and those blocks are refused. Ids that went away with nothing
   *       arriving are a retirement, and take the boundary above instead.</li>
   * </ul>
   * An image that only ADDS blocks - the ordinary case, a leader shipping its latest compaction - loses no id
   * and moves neither, so nothing changes and a walk crossing it reads straight through, which is what issue
   * #8043 fixed and what {@code TimeSeriesSealedWalkTest} pins.
   * <p>
   * <b>The precondition, which lives in another module.</b> Telling the two apart by what replaced the lost ids
   * needs ONE install to carry ONE rewrite session per shard. {@code RaftReplicatedDatabase} ships a
   * {@code TsSealedBlob} or slice sequence per rewrite and Raft applies them in log order, so a retirement and a
   * downsample never arrive coalesced into a single image. The one place a follower does adopt a coalesced file
   * is a full snapshot resync, which copies it directly and never reaches this method - it closes and reopens
   * the whole database instead, which invalidates any walk far more bluntly. If a future path ever installs a
   * coalesced image here, this method would read it as a rewrite and refuse a walk that could have been answered
   * short: conservative, but worth knowing about (review of PR #8197).
   */
  private void adoptRewriteHistoryOf(final Set<Long> previousBlockIds) {
    boolean gainedNewIds = false;
    for (final BlockEntry entry : blockDirectory)
      if (!previousBlockIds.remove(entry.blockId))
        gainedNewIds = true;
    // Whatever is left is a block this node held and the image does not.
    final boolean lostIds = !previousBlockIds.isEmpty();

    if (lostIds && gainedNewIds) {
      // Blocks went away AND blocks arrived in their place: the leader REWROTE them, and the rows behind them
      // are still in the store under ids this node's snapshots have never seen. The epoch moves, so a walk
      // holding one of the old ids is refused rather than answered short.
      //
      // No retention boundary is recorded for this case, and that is the whole reason the two are told apart
      // here rather than by the bounds alone: downsampling FOLDS each row onto its bucket floor, so the coarse
      // blocks can sit entirely below the fine ones and "nothing above the new last block exists any more" -
      // true of timestamps - would excuse every replaced block as retired.
      downsampleEpoch++;
      return;
    }

    // Nothing arrived in their place, so ids that went away were RETIRED. Where the image now starts is then a
    // permanent, forward-only claim of the same shape truncateBefore makes, and recording it is what keeps an
    // install of a leader-RETIRED image from being mistaken for a coarsening one.
    //
    // Only when ids actually went away: an image that merely APPENDS retires nothing, and its first block is
    // wherever this shard's history happens to begin rather than a line retention swept past.
    if (!lostIds)
      return;

    retentionRemovedBelowTs = blockDirectory.isEmpty()
        // The image holds nothing, so nothing this node held survives it - and "removed" is the honest word for
        // every one of those blocks, not "replaced".
        ? Long.MAX_VALUE
        : Math.max(retentionRemovedBelowTs, blockDirectory.getFirst().minTimestamp);
  }

  /**
   * Closes file handles and deletes the sealed store file from disk, with the temp files of any rewrite, as {@link #deleteFiles} does.
   * <p>
   * Under the directory WRITE lock, which every swap of the sealed file holds (issue #10867): a rewrite that has written its temp
   * file - a merge, a compaction, retention, downsampling, a delete - either swapped it in before the drop, and the drop deletes the
   * result, or finds the store closed and refuses the swap ({@link #refuseSwapOfClosedStore}). Without it a merge in flight moved
   * its temp file onto the path the drop had just cleared, and a type created later under the same name adopted every sample of the
   * dropped one. The shard's compaction mutex is not the lock for this: the drop runs under the database write lock, and a
   * compaction holding the mutex commits transactions that wait for that lock.
   */
  public void drop(final FileManager fileManager) throws IOException {
    directoryLock.writeLock().lock();
    try {
      close();
      deleteFiles(fileManager, basePath);
    } finally {
      directoryLock.writeLock().unlock();
    }
  }

  /**
   * Deletes the sealed file of the store at {@code basePath} and the temp files a rewrite of it can leave, for a store that is not
   * open as well (an engine that could not start, issue #6356): what {@link #drop(FileManager)} deletes, so a type created later under
   * the same name finds none of them. In a schema change the sealed file goes only once the schema without the type is on disk (issue
   * #14339); the temp files hold nothing a reader needs, and go at once.
   */
  public static void deleteFiles(final FileManager fileManager, final String basePath) throws IOException {
    for (final String suffix : new String[] { ".ts.sealed.tmp", MERGE_TEMP_SUFFIX, DOWNSAMPLE_TEMP_SUFFIX, ".ts.sealed.incoming" }) {
      final File temp = new File(basePath + suffix);
      if (temp.exists() && !temp.delete())
        LogManager.instance().log(TimeSeriesSealedStore.class, Level.WARNING, "Could not delete the temp file '%s'", null,
            temp.getAbsolutePath());
    }
    fileManager.deleteSideFile(Path.of(basePath + FILE_EXTENSION));
  }

  /**
   * Refuses to swap a rewrite in for the sealed file of a store closed on purpose (issue #10867): its type was dropped, or its engine
   * superseded by one that has the file open itself. Called under the directory write lock, which {@link #close()} holds, and before
   * the handles are touched: a refused swap must not reopen them. The temp path is left alone: the drop deleted what this store had
   * written there, and a file there now belongs to the store of a type created since under the same name (see {@link #openTempFile}).
   */
  private void refuseSwapOfClosedStore() throws IOException {
    if (!closed)
      return;
    throw new IOException("Sealed store '" + basePath + FILE_EXTENSION
        + "' was closed on purpose (its type was dropped or its engine replaced): the rewrite of it is not installed");
  }

  /**
   * Moves the sealed file to {@code newBasePath} and goes on reading it there (issue #10749): the sealed file of a shard is named
   * after the shard's mutable bucket, so it moves when that bucket does, which is what a rename of the type does. Under the directory
   * WRITE lock, as a compaction swaps the file: no read is on the channel, the handles are closed before the move (required on
   * Windows) and reopened after it. A move that fails reopens the file where it was, so the store stays usable.
   * <p>
   * A store closed on purpose (the engine of a superseded schema) only moves its file: nothing reads it any more, and the engine
   * that replaces it opens the file under the name it now has.
   */
  public void rename(final String newBasePath) throws IOException {
    directoryLock.writeLock().lock();
    try {
      synchronized (channelReopenLock) {
        final String oldBasePath = basePath;
        if (oldBasePath.equals(newBasePath))
          return;

        final File oldFile = new File(oldBasePath + FILE_EXTENSION);
        final File newFile = new File(newBasePath + FILE_EXTENSION);
        if (closed) {
          moveFile(oldFile, newFile);
          basePath = newBasePath;
          return;
        }

        // a header that cannot be written leaves the store as it was: nothing is closed yet
        if (headerDirty) {
          rewriteHeader();
          headerDirty = false;
        }
        try {
          indexChannel.close();
          indexFile.close();
        } catch (final IOException closeEx) {
          reopenAfterFailedRename(oldFile, closeEx);
          throw closeEx;
        }
        try {
          moveFile(oldFile, newFile);
        } catch (final IOException moveEx) {
          reopenAfterFailedRename(oldFile, moveEx);
          throw moveEx;
        }
        try {
          reopenAt(newFile);
          basePath = newBasePath;
        } catch (final IOException | RuntimeException reopenEx) {
          // the file moved but cannot be opened where it is now: back where it was, where the store is still named
          try {
            moveFile(newFile, oldFile);
          } catch (final IOException moveBackEx) {
            reopenEx.addSuppressed(moveBackEx);
          }
          reopenAfterFailedRename(oldFile, reopenEx);
          throw reopenEx;
        }
      }
    } finally {
      directoryLock.writeLock().unlock();
    }
  }

  private void reopenAt(final File file) throws IOException {
    indexFile = openSealedFile(file);
    indexChannel = channelOf(indexFile);
  }

  /**
   * Reopens the file where the store is still named after a rename that failed. A store that cannot reopen even there is marked
   * closed, so every later read fails naming the file instead of on a channel closed under it.
   */
  private void reopenAfterFailedRename(final File file, final Exception failure) {
    try {
      reopenAt(file);
    } catch (final IOException | RuntimeException reopenEx) {
      closed = true;
      failure.addSuppressed(reopenEx);
      LogManager.instance().log(this, Level.SEVERE, "Sealed store '%s' could not be reopened after a failed rename", reopenEx,
          file.getAbsolutePath());
    }
  }

  /**
   * Moves the sealed file of the store at {@code oldBasePath} to {@code newBasePath}, for a shard whose store is not open (an engine
   * that could not start, issue #6356). Nothing to move when the shard never sealed a block.
   */
  public static void renameFile(final String oldBasePath, final String newBasePath) throws IOException {
    moveFile(new File(oldBasePath + FILE_EXTENSION), new File(newBasePath + FILE_EXTENSION));
  }

  private static void moveFile(final File from, final File to) throws IOException {
    if (from.equals(to) || !from.exists())
      return;
    // The only guard against replacing a file: ATOMIC_MOVE replaces an existing target on some platforms. The callers hold the type's
    // rename lock, and the type refuses a target name already in the directory before anything moves
    if (to.exists())
      throw new IOException("Cannot move the sealed store '" + from.getAbsolutePath() + "' to '" + to.getAbsolutePath()
          + "': a file with that name already exists");
    Files.move(from.toPath(), to.toPath(), StandardCopyOption.ATOMIC_MOVE);
  }

  // --- Private helpers ---

  /**
   * Returns SKIP if the block cannot contain matching rows, FAST_PATH if the block
   * is homogeneous for the filtered tag(s), or SLOW_PATH if per-row filtering is needed.
   */
  BlockMatchResult blockMatchesTagFilter(final BlockEntry entry, final TagFilter tagFilter) {
    if (tagFilter == null)
      return BlockMatchResult.FAST_PATH;

    if (entry.tagDistinctValues == null)
      return BlockMatchResult.SLOW_PATH;

    boolean allSingleMatch = true;
    for (final TagFilter.Condition cond : tagFilter.getConditions()) {
      final int schemaIdx = findNonTsColumnSchemaIndex(cond.columnIndex());
      if (schemaIdx < 0 || schemaIdx >= entry.tagDistinctValues.length || entry.tagDistinctValues[schemaIdx] == null)
        return BlockMatchResult.SLOW_PATH;

      final String[] distinctVals = entry.tagDistinctValues[schemaIdx];
      final ColumnDefinition column = columns.get(schemaIdx);
      boolean anyMatch = false;
      for (final String dv : distinctVals) {
        if (cond.matchesStored(column, dv)) {
          anyMatch = true;
          break;
        }
      }
      if (!anyMatch)
        return BlockMatchResult.SKIP;

      if (distinctVals.length != 1)
        allSingleMatch = false;
    }
    return allSingleMatch ? BlockMatchResult.FAST_PATH : BlockMatchResult.SLOW_PATH;
  }

  /**
   * The ONE row a block contributes to a tag-combination fold, or {@code null} when the block has to be read
   * (issue #7710).
   * <p>
   * A row comes back only when all of the following hold, because each is a way for the directory entry to be
   * consistent with more than one answer:
   * <ul>
   * <li>the block lies ENTIRELY inside the range - otherwise the earliest in-range timestamp of the combination
   * is not the block's {@code minTimestamp}, which is the timestamp this row carries;</li>
   * <li>the block holds at least one sample;</li>
   * <li>every projected column is a TAG column whose declaration is spelled the way a scan spells it
   * ({@link #declaredDistinctValuesAreExact}) and lists EXACTLY ONE value. Two columns declaring two values each are
   * consistent with two combinations and with four, and {@code tagDistinctValues} is per column
   * (see {@link BlockEntry#tagDistinctValues}) so it cannot say which.</li>
   * </ul>
   *
   * @param projection the projected NON-timestamp column indices, as the set {@link #walkBlocks} built ONCE for
   *                   the whole walk - it does not vary per block, and neither does {@code tsColIdx}, in a method
   *                   whose entire purpose is to do no per-block work (code review on PR #7730). {@code null}
   *                   means every column, which is never answerable from the declaration because a value column
   *                   has none
   * @param width      how many columns {@code projection} selects, i.e. the row's width minus the timestamp
   */
  private Object[] declaredSingleCombination(final BlockEntry entry, final BitSet projection, final int width,
      final int tsColIdx, final long fromTs, final long toTs) {
    if (projection == null || entry.sampleCount == 0)
      return null;
    if (entry.minTimestamp < fromTs || entry.maxTimestamp > toTs)
      return null;

    final Object[] row = new Object[width + 1];
    row[0] = entry.minTimestamp;

    // Walked in SCHEMA order, the order decompressColumns fills a projected row in - not in the order the
    // projection was written, which is a different thing whenever a caller hands the indices over unsorted.
    int nonTsIdx = 0;
    int slot = 1;
    for (int c = 0; c < columns.size(); c++) {
      if (c == tsColIdx)
        continue;
      if (!projection.get(nonTsIdx++))
        continue;

      // Read inside the loop, not before it: a type with NO tag columns declares nothing, and its blocks carry a
      // null here - yet such a block holds exactly one (empty) combination and needs no read at all. Checking the
      // array up front turned the simplest case of all into a full decompression (code review on PR #7730).
      if (entry.tagDistinctValues == null || c >= entry.tagDistinctValues.length
          || !declaredDistinctValuesAreExact(columns.get(c)))
        return null;

      final String[] declared = entry.tagDistinctValues[c];
      if (declared == null || declared.length != 1)
        return null;

      row[slot++] = declared[0];
    }

    // A projection naming a column the schema does not have would leave a slot unfilled, which would read as a
    // null tag rather than as the mismatch it is.
    return slot == row.length ? row : null;
  }

  /**
   * Which rows of a block satisfy every condition of {@code tagFilter}, indexed by row.
   * <p>
   * A {@code DICTIONARY} tag - every tag but one declared with a numeric codec - is decided once per DISTINCT dictionary entry,
   * through {@link TagFilter.Condition#matchesStored}, the same reading of the stored text a row scan applies, and then looked up per
   * row by dictionary index, so the aggregation push-down and the scan cannot disagree about a row (issue #10874) and no row hashes
   * a string. A tag declared with a numeric codec ({@code BOOLEAN CODEC SIMPLE8B}) is decoded by that codec into the values the scan
   * reads, a sample with none being {@code null}, and tested per row.
   */
  private boolean[] tagFilterRowMatches(final byte[] blockData, final BlockEntry entry, final TagFilter tagFilter,
      final int rowCount) throws IOException {
    final boolean[] rowMatches = new boolean[rowCount];
    Arrays.fill(rowMatches, true);
    final int[] indices = new int[rowCount];
    for (final TagFilter.Condition cond : tagFilter.getConditions()) {
      final int schemaIdx = findNonTsColumnSchemaIndex(cond.columnIndex());
      final byte[] encoded = sliceColumn(blockData, entry, schemaIdx);
      final ColumnDefinition column = columns.get(schemaIdx);
      if (column.getCompressionHint() != TimeSeriesCodec.DICTIONARY) {
        final Object[] values = decodeColumn(column, encoded);
        if (values.length != rowCount)
          throw new IOException("Sealed block at offset " + entry.blockStartOffset + " has " + rowCount
              + " timestamp(s) but column '" + column.getName() + "' holds a different number of values");
        for (int i = 0; i < rowCount; i++)
          if (rowMatches[i] && !cond.matchValues().contains(values[i]))
            rowMatches[i] = false;
        continue;
      }
      if (DictionaryCodec.valueCount(encoded) != rowCount)
        throw new IOException("Sealed block at offset " + entry.blockStartOffset + " has " + rowCount + " timestamp(s) but column '"
            + column.getName() + "' holds a different number of values");

      final String[] dictionary = DictionaryCodec.decodeIndexed(encoded, indices);
      final boolean[] entryMatches = new boolean[dictionary.length];
      for (int k = 0; k < dictionary.length; k++)
        entryMatches[k] = cond.matchesStored(column, dictionary[k]);
      for (int i = 0; i < rowCount; i++)
        if (!entryMatches[indices[i]])
          rowMatches[i] = false;
    }
    return rowMatches;
  }

  /**
   * Builds the tag metadata byte array for a block.
   */
  private byte[] buildTagMetadata(final String[][] tagDistinctValues, final int colCount) {
    short tagColCount = 0;
    if (tagDistinctValues != null)
      for (int c = 0; c < colCount; c++)
        if (columns.get(c).getRole() == ColumnDefinition.ColumnRole.TAG && tagDistinctValues[c] != null)
          tagColCount++;

    if (tagColCount == 0) {
      final ByteBuffer buf = ByteBuffer.allocate(2);
      buf.putShort((short) 0);
      return buf.array();
    }

    // Pre-compute UTF-8 bytes
    final byte[][][] utf8Values = new byte[colCount][][];
    int totalSize = 2; // tagColCount
    for (int c = 0; c < colCount; c++) {
      if (columns.get(c).getRole() == ColumnDefinition.ColumnRole.TAG
          && tagDistinctValues[c] != null) {
        utf8Values[c] = new byte[tagDistinctValues[c].length][];
        totalSize += 2; // distinctCount
        for (int v = 0; v < tagDistinctValues[c].length; v++) {
          utf8Values[c][v] = tagDistinctValues[c][v].getBytes(StandardCharsets.UTF_8);
          if (utf8Values[c][v].length > 32767)
            throw new IllegalArgumentException(
                "Tag value too long: UTF-8 encoding is " + utf8Values[c][v].length
                    + " bytes (max 32767): '" + tagDistinctValues[c][v].substring(0, Math.min(40, tagDistinctValues[c][v].length())) + "...'");
          totalSize += 2 + utf8Values[c][v].length;
        }
      }
    }

    final ByteBuffer buf = ByteBuffer.allocate(totalSize);
    buf.putShort(tagColCount);
    for (int c = 0; c < colCount; c++) {
      if (utf8Values[c] != null) {
        buf.putShort((short) utf8Values[c].length);
        for (final byte[] val : utf8Values[c]) {
          buf.putShort((short) val.length);
          buf.put(val);
        }
      }
    }
    return buf.array();
  }

  private static FileChannel channelOf(final RandomAccessFile file) {
    final FileChannel channel = file.getChannel();
    // AN INTERRUPT ON ANY THREAD IN AN I/O ON THE CHANNEL WOULD CLOSE IT FOR EVERY THREAD (issues #9621, #10223, #10372)
    if (!TEST_INTERRUPTIBLE_CHANNEL)
      PaginatedComponentFile.doNotCloseOnInterrupt(channel);
    final UnaryOperator<FileChannel> decorator = TEST_CHANNEL_DECORATOR;
    return decorator != null ? decorator.apply(channel) : channel;
  }

  private void writeEmptyHeader() throws IOException {
    writeHeader(ownedHeader(columns.size(), 0, Long.MAX_VALUE, Long.MIN_VALUE), true);
  }

  /**
   * The header of a file this store writes whole, and its owner (issue #11274). It holds no block yet: {@link #rewriteHeader} stamps
   * the version its blocks ask for once they are written.
   */
  private ByteBuffer ownedHeader(final int colCount, final int blockCount, final long minTs, final long maxTs) {
    final ByteBuffer buf = ByteBuffer.allocate(HEADER_SIZE);
    putSharedHeader(buf, OWNED_HEADER_VERSION, colCount, blockCount, minTs, maxTs);
    buf.putLong(owner);
    buf.flip();
    return buf;
  }

  /** The first {@value #LEGACY_HEADER_SIZE} bytes, the ones every version of the header shares. */
  private static void putSharedHeader(final ByteBuffer buf, final int version, final int colCount, final int blockCount,
      final long minTs, final long maxTs) {
    buf.putInt(MAGIC_VALUE);
    buf.put((byte) version);
    buf.putShort((short) colCount);
    buf.putInt(blockCount);
    buf.putLong(minTs);
    buf.putLong(maxTs);
  }

  private void writeHeader(final ByteBuffer buf, final boolean metaData) throws IOException {
    try {
      writeHeaderOnce(buf, metaData);
    } catch (final ClosedChannelException e) {
      retryAfterReopen("header write", () -> {
        buf.rewind();
        writeHeaderOnce(buf, metaData);
      });
    }
  }

  /**
   * Writes {@code buf}, from its current position, at file offset 0. Looped: one positional write may legally store
   * only part of the header, leaving a block count and a range that are half old and half new (issue #9640).
   */
  private void writeHeaderOnce(final ByteBuffer buf, final boolean metaData) throws IOException {
    final FileChannel channel = indexChannel;
    FileUtils.writeFully(channel, buf, 0);
    FileUtils.force(channel, metaData);
  }

  private void rewriteHeader() throws IOException {
    try {
      rewriteHeaderOnce();
    } catch (final ClosedChannelException e) {
      retryAfterReopen("header write", this::rewriteHeaderOnce);
    }
  }

  /**
   * Rewrites the shared part of the header in the layout of the file on disk, whichever path put it there (issue #11274): a rewrite of
   * the whole file swaps in a file whose owner is left as written, stamped 5 only when a block of it is a TSB5, and the header of an older file, whose blocks start
   * right after its 27 bytes, can only be stamped with the last version of that layout.
   */
  private void rewriteHeaderOnce() throws IOException {
    final ByteBuffer versionBuf = ByteBuffer.allocate(1);
    readExactly(indexChannel, versionBuf, 4, "the header version");
    final int onDisk = versionBuf.get(0) & 0xFF;
    final ByteBuffer buf = ByteBuffer.allocate(LEGACY_HEADER_SIZE);
    putSharedHeader(buf, onDisk >= OWNED_HEADER_VERSION ? ownedVersion(blockDirectory) : LAST_UNOWNED_VERSION, columns.size(), blockDirectory.size(),
        globalMinTs, globalMaxTs);
    buf.flip();
    writeHeaderOnce(buf, false);
  }

  /**
   * Writes the final header of a rewritten file, whose blocks are {@code directory}, and forces the file to disk, BEFORE it is moved
   * over the live one (issue #12669). The placeholder {@link #openTempFileForRewrite} wrote says version 4: a file installed with it,
   * because the header write that follows the move failed or the process died before it, would hold TSB5 blocks an older build does not
   * expect, and that build ends its directory scan at the first of them without an error.
   */
  private void stampTempFile(final String tempPath, final List<BlockEntry> directory) throws IOException {
    // "rw" would create a file that is gone, and the move would then install it as an empty store
    if (!new File(tempPath).isFile())
      throw new NoSuchFileException(tempPath);

    long minTs = Long.MAX_VALUE;
    long maxTs = Long.MIN_VALUE;
    for (final BlockEntry block : directory) {
      minTs = Math.min(minTs, block.minTimestamp);
      maxTs = Math.max(maxTs, block.maxTimestamp);
    }
    final ByteBuffer buf = ByteBuffer.allocate(LEGACY_HEADER_SIZE);
    putSharedHeader(buf, ownedVersion(directory), columns.size(), directory.size(), minTs, maxTs);
    buf.flip();
    try (final RandomAccessFile tempFile = openTempFile(tempPath)) {
      final FileChannel channel = channelOf(tempFile);
      FileUtils.writeFully(channel, buf, 0);
      FileUtils.force(channel, false);
    }
  }

  /** The version of a file with the owner in its header: the lowest one a build has to know to read every block of it. */
  private static int ownedVersion(final List<BlockEntry> directory) {
    return holdsGranularityRecord(directory) ? CURRENT_VERSION : OWNED_HEADER_VERSION;
  }

  private static boolean holdsGranularityRecord(final List<BlockEntry> directory) {
    for (final BlockEntry block : directory)
      if (block.granularityOnDisk)
        return true;
    return false;
  }

  /**
   * Whether a rewritten file whose blocks are {@code directory} may still be installed and shipped: false when it holds a TSB5 block
   * and a peer that does not read it has shown up since the block was written (issue #12669). A rewrite prepared without holding a lock
   * can take long, so it asks again right before the install, and is dropped on a no: the next one writes TSB4. May ask the peers over
   * the network, so not to be called holding a lock the readers of the shard wait for.
   */
  boolean isReadByEveryPeer(final List<BlockEntry> directory) {
    return !holdsGranularityRecord(directory) || downsampledGranularityWritable.getAsBoolean();
  }

  /**
   * Sets who says whether a downsampled block may record its granularity, in the "TSB5" record of issue #12669. {@code null}, as well
   * as a store never told, allows it. A replicated database answers no until every peer advertised that it reads the record: the file
   * is shipped to them as it is. Asked for each downsampled block a rewrite writes.
   */
  void setDownsampledGranularityWritable(final BooleanSupplier writable) {
    downsampledGranularityWritable = writable != null ? writable : ALWAYS;
  }

  /**
   * A new owner id for a TIMESERIES type (issue #11274): random, so that it tells apart the types of two databases as well as two
   * types of one, and far enough from both ends of the range that no shard's id derived from it ({@link #shardOwner}) is
   * {@link #NO_OWNER}. Kept by the type for its life, a rename included, and recorded in the schema.
   */
  public static long newOwner() {
    return ThreadLocalRandom.current().nextLong(1L << 16, Long.MAX_VALUE - (1L << 16));
  }

  /** The owner of the sealed file of shard {@code shardIndex} of a type whose owner id is {@code typeOwner}. */
  public static long shardOwner(final long typeOwner, final int shardIndex) {
    return typeOwner == NO_OWNER ? NO_OWNER : typeOwner + shardIndex;
  }

  /** {@link #checkOwner} for an image about to be installed: one too short to hold a header is the empty store it always was. */
  private void checkIncomingOwner(final File incoming) throws IOException {
    if (owner == NO_OWNER || incoming.length() < LEGACY_HEADER_SIZE)
      return;
    try (final RandomAccessFile file = new RandomAccessFile(incoming, "r")) {
      final FileChannel channel = file.getChannel();
      final ByteBuffer versionBuf = ByteBuffer.allocate(1);
      readExactly(channel, versionBuf, 4, "the header version of the incoming image");
      final int version = versionBuf.get(0) & 0xFF;
      checkOwner(readOwner(channel, version), version, incoming.getName());
    }
  }

  /** Where the blocks of a file of {@code version} start: after the owner from version 4 on, after 27 bytes before it. */
  private static long headerSizeOf(final int version) {
    return version >= OWNED_HEADER_VERSION ? HEADER_SIZE : LEGACY_HEADER_SIZE;
  }

  /** The owner a file of {@code version} declares, {@link #NO_OWNER} for a file older than owners. */
  private long readOwner(final FileChannel channel, final int version) throws IOException {
    if (version < OWNED_HEADER_VERSION)
      return NO_OWNER;
    final ByteBuffer ownerBuf = ByteBuffer.allocate(OWNER_BYTES);
    readExactly(channel, ownerBuf, LEGACY_HEADER_SIZE, "the header owner");
    return ownerBuf.getLong(0);
  }

  /**
   * Why a file declaring {@code fileOwner} was not written for this store's shard (issue #11274), {@code null} when it was. A store
   * told no owner reads any file. One told an owner was created by a build that writes it into every file of the shard from the first
   * one on, so a file older than owners at its path was not written for it either.
   */
  private String ownerMismatch(final long fileOwner, final int version) {
    if (owner == NO_OWNER || fileOwner == owner)
      return null;
    if (version < OWNED_HEADER_VERSION)
      return "the file is of format version " + version + ", which records no owner, so it was not written for this shard: every file "
          + "of it records the owner " + Long.toHexString(owner);
    return "the file was written for the owner " + Long.toHexString(fileOwner) + ", not for this shard, whose owner is "
        + Long.toHexString(owner) + ": it belongs to another TIMESERIES type, another shard or another database";
  }

  /**
   * Refuses a file that was not written for this store's shard the way a column count that does not match is refused: by an
   * {@link IOException}, which leaves the type registered without an engine and says why (issue #6356). Nothing is read from the file
   * and nothing is written to it.
   */
  private void checkOwner(final long fileOwner, final int version, final String fileName) throws IOException {
    final String mismatch = ownerMismatch(fileOwner, version);
    if (mismatch != null)
      throw new IOException("Sealed store '" + fileName + "' is not read: " + mismatch
          + ". Nothing was read from it or written to it; move it away to open the type without it");
  }

  /**
   * Rebuilds the directory from the file, rerun from its start on a reopened channel when an interrupt closes it
   * mid-scan (issue #9621): the scan clears the directory before it reads a block, so a rerun is a clean one.
   */
  private void loadDirectory() throws IOException {
    // Only a ClosedChannelException is retried here: the one RandomAccessFile call of the scan, the file length, goes
    // through fileLength(), which recovers the "Stream Closed" IOException a closed descriptor raises on its own.
    try {
      loadDirectoryOnce();
    } catch (final ClosedChannelException e) {
      retryAfterReopen("directory load", this::loadDirectoryOnce);
    }
  }

  private void loadDirectoryOnce() throws IOException {
    // One canonical instance per distinct tag value, and per distinct declared array, for the whole directory
    // (issue #8793). A low-rate feed seals a small block per pass and every block declares the same few thousand
    // values, so decoding each one into a fresh String kept blocks x values copies alive for the life of the
    // process: 188 MB for 1.3M samples. Local to the load, so nothing outlives it and a value that retention later
    // drops cannot be pinned by a pool.
    final Map<String, String> canonicalValues = new HashMap<>();
    final Map<List<String>, String[]> canonicalArrays = new HashMap<>();
    final ByteBuffer headerBuf = ByteBuffer.allocate(LEGACY_HEADER_SIZE);
    // Checked: a short read used to be decoded as a whole header, the rest of it whatever the buffer held (#9640)
    readExactly(indexChannel, headerBuf, 0, "the header");
    headerBuf.flip();

    final int magic = headerBuf.getInt();
    if (magic != MAGIC_VALUE)
      throw new IOException(
          "Invalid sealed store magic in '" + basePath + ".ts.sealed': " + Integer.toHexString(magic));

    // Older versions are read as they stand - a version-0 file is a version-1 file that happens to hold only
    // legacy blocks (see the class comment) - and only a NEWER one is refused, since this build cannot know what
    // it would be misreading.
    final int version = headerBuf.get() & 0xFF;
    if (version > CURRENT_VERSION)
      throw new IOException(
          "Unsupported sealed store format version " + version + " (this build reads up to version " + CURRENT_VERSION
              + ") in '" + basePath + ".ts.sealed'");

    final int colCount = headerBuf.getShort() & 0xFFFF;
    if (colCount != columns.size())
      throw new IOException("Column count mismatch in sealed store header of '" + basePath + ".ts.sealed': file has "
          + colCount + " columns, schema has " + columns.size());
    final int blockCount = headerBuf.getInt();
    final long fileMinTs = headerBuf.getLong();
    final long fileMaxTs = headerBuf.getLong();
    // before anything of this store changes: a file written for another shard is not read at all (issue #11274)
    checkOwner(readOwner(indexChannel, version), version, basePath + FILE_EXTENSION);
    globalMinTs = fileMinTs;
    globalMaxTs = fileMaxTs;

    // Rebuild block directory by scanning block metadata records
    blockDirectory.clear();
    ++directoryVersion;
    decodedColumnCache.clear();
    final long fileLength = fileLength();
    long pos = headerSizeOf(version);

    // magic + minTs + maxTs + sampleCount + colSizes: what every generation of the record carries. A TSB3 block
    // (issue #8043) carries BLOCK_ID_BYTES more, between the sample count and the column sizes, a TSB5 block (issue #12669)
    // GRANULARITY_BYTES more after them, and the magic is the first thing read - so one positional read asks for the largest
    // of them and the magic then says how much of it belongs to this block's header.
    final int shortestBaseMetaSize = 4 + 8 + 8 + 4 + 4 * colCount;

    while (pos + shortestBaseMetaSize <= fileLength) {
      final int readSize = (int) Math.min(shortestBaseMetaSize + (long) BLOCK_ID_BYTES + GRANULARITY_BYTES, fileLength - pos);
      final ByteBuffer metaBuf = ByteBuffer.allocate(readSize);
      // Every read of the scan loops until the buffer is full or the file ends (issue #9640): a short count is then
      // the unfinished tail of an interrupted write, never a read that merely came back short - taking one of those
      // for the end of the file silently dropped every block after it
      if (FileUtils.readFully(indexChannel, metaBuf, pos) < readSize)
        break;
      metaBuf.flip();

      final int blockMagic = metaBuf.getInt();
      if (!isBlockMagic(blockMagic))
        break; // not a valid block header — stop scanning
      // The magic says which statistics layout follows: the pre-#7089 triplet, or the current quadruple.
      final boolean legacyStats = blockMagic == BLOCK_MAGIC_VALUE;
      final int statsBytes = legacyStats ? LEGACY_STATS_BYTES : STATS_BYTES;
      // ... and whether the record carries the block's own identity (issue #8043).
      final boolean carriesBlockId =
          blockMagic == BLOCK_MAGIC_VALUE_V3 || blockMagic == BLOCK_MAGIC_VALUE_V4 || blockMagic == BLOCK_MAGIC_VALUE_V5;
      // ... and whether a SIMPLE8B column's statistics are exact longs (issue #9720).
      final boolean exactIntegralStats = blockMagic == BLOCK_MAGIC_VALUE_V4 || blockMagic == BLOCK_MAGIC_VALUE_V5;
      // ... and whether the record says what the block was downsampled to (issue #12669).
      final boolean carriesGranularity = blockMagic == BLOCK_MAGIC_VALUE_V5;
      final int baseMetaSize = shortestBaseMetaSize + (carriesBlockId ? BLOCK_ID_BYTES : 0) + (carriesGranularity ? GRANULARITY_BYTES : 0);
      if (readSize < baseMetaSize)
        break; // a TSB3 or TSB5 record the file ends in the middle of: the same unfinished write a short read means

      final long minTs = metaBuf.getLong();
      final long maxTs = metaBuf.getLong();
      final int sampleCount = metaBuf.getInt();
      // Read here because the record puts it here, kept until the column sizes are in: a file written before
      // #8043 records no identity and the one derived for it takes them as an input (see legacyBlockId).
      final long persistedBlockId = carriesBlockId ? metaBuf.getLong() : BlockEntry.NO_BLOCK_ID;
      // A block of an older record was never downsampled as far as the file knows: 0, as every block read before issue #12669
      final long downsampledGranularityMs = carriesGranularity ? metaBuf.getLong() : 0L;

      final int[] colSizes = new int[colCount];
      for (int c = 0; c < colCount; c++)
        colSizes[c] = metaBuf.getInt();

      // DERIVED for a legacy block, never invented: an id this method made up afresh on every load would be the
      // #8043 defect again, narrowed to the blocks that predate the fix. The next rewrite of such a block
      // (compaction, downsampling, truncation) writes TSB3 carrying this same value, so it is persisted from
      // then on rather than re-derived.
      final long blockId = carriesBlockId
          ? persistedBlockId
          : legacyBlockId(pos, minTs, maxTs, sampleCount, colSizes);

      // Read stats section: numericColCount(4) + [min(8) + max(8) + sum(8)] * numericColCount (schema order)
      long statsPos = pos + baseMetaSize;
      final ByteBuffer numBuf = ByteBuffer.allocate(4);
      if (FileUtils.readFully(indexChannel, numBuf, statsPos) < 4)
        break;
      numBuf.flip();
      final int numericColCount = numBuf.getInt();
      statsPos += 4;

      final StatsBuilder stats = new StatsBuilder(columns);
      final double[] mins = stats.mins;
      final double[] maxs = stats.maxs;
      final double[] sums = stats.sums;
      final long[] counts = stats.counts;

      if (numericColCount > 0) {
        int statsSize = 0;
        for (int c = 0, n = 0; c < colCount && n < numericColCount; c++)
          if (hasNumericStats(c)) {
            statsSize += exactIntegralStats && columns.get(c).storesExactIntegers() ? INTEGRAL_STATS_BYTES : statsBytes;
            n++;
          }
        final ByteBuffer statsBuf = ByteBuffer.allocate(statsSize);
        if (FileUtils.readFully(indexChannel, statsBuf, statsPos) < statsSize)
          break;
        statsBuf.flip();
        // Stats are in schema order — iterate columns, consuming one entry per column the WRITER emitted one
        // for. The test has to be the writer's own (hasNumericStats), not "is this column a TIMESTAMP or a TAG":
        // a FIELD whose codec is DICTIONARY (a STRING measurement) is neither, yet has no entry, and reading
        // one for it consumed the next column's statistics and left the last numeric column with none.
        int numericIdx = 0;
        for (int c = 0; c < colCount && numericIdx < numericColCount; c++) {
          if (!hasNumericStats(c))
            continue;
          if (exactIntegralStats && columns.get(c).storesExactIntegers()) {
            final long min = statsBuf.getLong();
            final long max = statsBuf.getLong();
            final long sumLo = statsBuf.getLong();
            final long sumHi = statsBuf.getLong();
            stats.setExact(c, min, max, sumLo, sumHi, statsBuf.getLong());
            numericIdx++;
            continue;
          }
          mins[c] = statsBuf.getDouble();
          maxs[c] = statsBuf.getDouble();
          sums[c] = statsBuf.getDouble();
          if (legacyStats)
            // The legacy sum was a plain += over every sample, so it is finite only if no sample was NaN - in
            // which case every sample was real and the count is the block's. A NaN sum could be an all-NaN column
            // (count 0) or a poisoned real total, and the header cannot tell which: COUNT_UNKNOWN sends every
            // request but COUNT to the values (issue #7089).
            counts[c] = Double.isNaN(sums[c]) ? BlockEntry.COUNT_UNKNOWN : sampleCount;
          else
            counts[c] = statsBuf.getLong();
          // An older block's integral column: exact where its doubles prove it, otherwise its exact requests decode it
          if (columns.get(c).storesExactIntegers()) {
            final long[] proven = exactFromDoubles(mins[c], maxs[c], sums[c], counts[c]);
            if (proven != null)
              stats.setExact(c, proven[0], proven[1], proven[2], proven[3], proven[4]);
          }
          numericIdx++;
        }
        statsPos += statsSize;
      }

      // Read tag metadata section
      String[][] blockTagDistinctValues = null;
      long tagEndPos = statsPos;
      final ByteBuffer tagCountBuf = ByteBuffer.allocate(2);
      if (FileUtils.readFully(indexChannel, tagCountBuf, tagEndPos) < 2)
        break;
      tagCountBuf.flip();
      // Read as unsigned short for safety
      final int tagColCount = tagCountBuf.getShort() & 0xFFFF;
      tagEndPos += 2;

      if (tagColCount > 0) {
        blockTagDistinctValues = new String[colCount][];
        int tagIdx = 0;
        for (int c = 0; c < colCount && tagIdx < tagColCount; c++) {
          if (columns.get(c).getRole() != ColumnDefinition.ColumnRole.TAG)
            continue;
          final ByteBuffer dcBuf = ByteBuffer.allocate(2);
          readExactly(indexChannel, dcBuf, tagEndPos, "a tag value count");
          dcBuf.flip();
          // Read as unsigned short: values up to 65535 (MAX_DICTIONARY_SIZE) are valid
          final int distinctCount = dcBuf.getShort() & 0xFFFF;
          tagEndPos += 2;

          final String[] distinctValues = new String[distinctCount];
          for (int v = 0; v < distinctCount; v++) {
            final ByteBuffer lenBuf = ByteBuffer.allocate(2);
            readExactly(indexChannel, lenBuf, tagEndPos, "a tag value length");
            lenBuf.flip();
            // Read as unsigned short: tag values are bounded to 32767 bytes at write time
            final int valLen = lenBuf.getShort() & 0xFFFF;
            tagEndPos += 2;

            final byte[] valBytes = new byte[valLen];
            final ByteBuffer valBuf = ByteBuffer.wrap(valBytes);
            readExactly(indexChannel, valBuf, tagEndPos, "a tag value");
            final String value = new String(valBytes, StandardCharsets.UTF_8);
            distinctValues[v] = canonicalValues.computeIfAbsent(value, k -> k);
            tagEndPos += valLen;
          }
          // Blocks of one series very often declare the very same set, in the same order: share the array too
          blockTagDistinctValues[c] = canonicalArrays.computeIfAbsent(Arrays.asList(distinctValues), k -> distinctValues);
          tagIdx++;
        }
      }

      final BlockEntry entry = new BlockEntry(minTs, maxTs, sampleCount, colCount, stats.build(), pos, blockId,
          downsampledGranularityMs, carriesGranularity);
      entry.tagDistinctValues = blockTagDistinctValues;
      long dataPos = tagEndPos;
      for (int c = 0; c < colCount; c++) {
        entry.columnOffsets[c] = dataPos;
        entry.columnSizes[c] = colSizes[c];
        dataPos += colSizes[c];
      }

      // Read stored CRC32 (validate lazily on first block read)
      final ByteBuffer crcBuf = ByteBuffer.allocate(4);
      if (FileUtils.readFully(indexChannel, crcBuf, dataPos) < 4)
        throw new IOException("Unexpected end of sealed store: missing block CRC32");
      crcBuf.flip();
      // Read from the file rather than recorded from a write, so the flag stays false: this is the one path whose
      // block has to be verified before it is trusted.
      entry.storedCRC = crcBuf.getInt();

      dataPos += 4; // skip CRC

      blockDirectory.add(entry);
      pos = dataPos;
    }
    ++directoryVersion;
    // The file holds the blocks in the order they were written, which is not the order of their timestamps when a
    // compaction appended late-arriving samples after the ones it had merged (issue #8813)
    restoreMinTimestampOrder();
  }

  /**
   * Puts {@link #blockDirectory} back in ascending {@code minTimestamp} order, which the walks that stop early rely on:
   * {@link #scanRangeAscending} stops at the first block that starts after the newest row it holds. The order the blocks
   * sit in the file is NOT that order once a compaction has appended the late-arriving samples it found after merging
   * the rest (issue #8813), so the directory is what carries it, not the file. Stable, and a plain pass when it is
   * already ordered, which is the case for every store that never saw an out-of-order sample.
   * <p>
   * Caller holds the directory write lock (or is the constructor).
   */
  private void restoreMinTimestampOrder() {
    long previous = Long.MIN_VALUE;
    for (int i = 0, size = blockDirectory.size(); i < size; i++) {
      final long minTs = blockDirectory.get(i).minTimestamp;
      if (minTs < previous) {
        blockDirectory.sort(Comparator.comparingLong(entry -> entry.minTimestamp));
        ++directoryVersion;
        return;
      }
      previous = minTs;
    }
  }

  /**
   * {@code runningMax[i]} is the largest {@code maxTimestamp} among the blocks 0..i of the directory.
   *
   * @param version the {@link #directoryVersion} it was computed for
   */
  private record MaxTimestampPrefix(int version, long[] runningMax) {
  }

  /**
   * The index of the first block that can hold a timestamp at or after {@code fromTs}: every block before it ends
   * before {@code fromTs}. Caller holds the directory read lock.
   * <p>
   * The directory is ordered by {@code minTimestamp}, and blocks are not disjoint: a late-arriving sample makes a block
   * that starts early and ends late, so {@code maxTimestamp} is NOT monotonic along the directory and a binary search
   * on it can step over a block that does reach {@code fromTs}. The running maximum is monotonic by construction, and
   * the first position where it reaches {@code fromTs} is exactly the first block that can (issue #8813).
   */
  private int firstBlockEndingAtOrAfter(final long fromTs) {
    return firstBlockEndingAtOrAfter(runningMaxTimestamps(), fromTs);
  }

  private static int firstBlockEndingAtOrAfter(final long[] runningMax, final long fromTs) {
    int lo = 0, hi = runningMax.length;
    while (lo < hi) {
      final int mid = (lo + hi) >>> 1;
      if (runningMax[mid] < fromTs)
        lo = mid + 1;
      else
        hi = mid;
    }
    return lo;
  }

  /**
   * The running maximum of {@code maxTimestamp} along the directory (see {@link MaxTimestampPrefix}), cached per
   * {@link #directoryVersion}. It is what bounds a walk over overlapping blocks in either direction: going up it says
   * where the first block that can reach a lower bound is, going down it says that no block at or before an index can
   * hold anything newer (issue #9982). Caller holds the directory read lock.
   */
  private long[] runningMaxTimestamps() {
    final int dirSize = blockDirectory.size();
    MaxTimestampPrefix prefix = maxTimestampPrefix;
    if (prefix == null || prefix.version() != directoryVersion || prefix.runningMax().length != dirSize) {
      final long[] runningMax = new long[dirSize];
      long max = Long.MIN_VALUE;
      for (int i = 0; i < dirSize; i++) {
        max = Math.max(max, blockDirectory.get(i).maxTimestamp);
        runningMax[i] = max;
      }
      prefix = new MaxTimestampPrefix(directoryVersion, runningMax);
      maxTimestampPrefix = prefix;
    }
    return prefix.runningMax();
  }

  private long[] decompressTimestamps(final BlockEntry entry, final int tsColIdx) throws IOException {
    // Before the cache lookup, not after it: the flag it checks is sticky, so a validated block costs one volatile
    // read here, and a block reaching a reader for the first time is still refused before any of its bytes are used.
    validateBlockCRC(entry);

    final long[] cached = (long[]) decodedColumnCache.get(entry.blockId, tsColIdx,
        TimeSeriesDecodedColumnCache.SHAPE_RAW);
    if (cached != null)
      return cached;

    final byte[] compressed = readBytes(entry.columnOffsets[tsColIdx], entry.columnSizes[tsColIdx]);
    final long[] decoded = DeltaOfDeltaCodec.decode(compressed);
    decodedColumnCache.put(entry.blockId, tsColIdx, TimeSeriesDecodedColumnCache.SHAPE_RAW, decoded);
    return decoded;
  }

  private double[] decompressDoubleColumn(final BlockEntry entry, final int schemaColIdx) throws IOException {
    final double[] cached = (double[]) decodedColumnCache.get(entry.blockId, schemaColIdx,
        TimeSeriesDecodedColumnCache.SHAPE_DOUBLE);
    if (cached != null)
      return cached;

    final double[] decoded = decodeDoubleColumn(entry, schemaColIdx);
    decodedColumnCache.put(entry.blockId, schemaColIdx, TimeSeriesDecodedColumnCache.SHAPE_DOUBLE, decoded);
    return decoded;
  }

  private double[] decodeDoubleColumn(final BlockEntry entry, final int schemaColIdx) throws IOException {
    final byte[] compressed = readBytes(entry.columnOffsets[schemaColIdx], entry.columnSizes[schemaColIdx]);
    final ColumnDefinition col = columns.get(schemaColIdx);

    if (col.getCompressionHint() == TimeSeriesCodec.GORILLA_XOR)
      return GorillaXORCodec.decode(compressed);

    // For SIMPLE8B encoded longs, convert to doubles: a sample with no value is the absent marker (issue #9721)
    if (col.getCompressionHint() == TimeSeriesCodec.SIMPLE8B)
      return integralAsDoubles(IntegralColumn.decode(compressed));

    throw new IllegalArgumentException(
        "decodeDoubleColumn: codec " + col.getCompressionHint() + " is not a numeric codec (column " + schemaColIdx + ")");
  }

  /**
   * A decoded block column kept in its primitive form.
   * <p>
   * The codecs already hand back {@code double[]} / {@code long[]} / {@code String[]}, so keeping
   * them unboxed lets a top-N scan pay one boxing per value actually returned instead of one per
   * value stored in the block (issue #5416).
   */
  private static final class RawColumn {
    private final ColumnDefinition col;
    private final double[]         doubles;
    private final IntegralColumn   longs;
    private final String[]         strings;

    private RawColumn(final ColumnDefinition col, final double[] doubles, final IntegralColumn longs, final String[] strings) {
      this.col = col;
      this.doubles = doubles;
      this.longs = longs;
      this.strings = strings;
    }

    /**
     * Boxing goes through the column definition so a sealed block hands back the same Java type the
     * mutable row does for the same declared column (issue #5475).
     */
    Object valueAt(final int i) {
      if (doubles != null)
        return col.boxDouble(doubles[i]);
      if (longs != null)
        return longs.isNull(i) ? null : col.boxRaw(longs.values[i]);
      if (strings != null)
        return col.boxString(strings[i]);
      return null;
    }
  }

  /**
   * One column of a block decoded by its own codec, unboxed: a {@code double[]} for {@code GORILLA_XOR}, an
   * {@link IntegralColumn} for {@code SIMPLE8B} (its values and the samples that carry none, issue #9721), a {@code String[]}
   * for {@code DICTIONARY}. Through the decoded-column cache, which holds exactly
   * that array.
   */
  private Object rawColumnValues(final BlockEntry entry, final int schemaColIdx) throws IOException {
    Object values = decodedColumnCache.get(entry.blockId, schemaColIdx, TimeSeriesDecodedColumnCache.SHAPE_RAW);
    if (values == null) {
      values = decodeRawColumn(schemaColIdx, readBytes(entry.columnOffsets[schemaColIdx], entry.columnSizes[schemaColIdx]));
      decodedColumnCache.put(entry.blockId, schemaColIdx, TimeSeriesDecodedColumnCache.SHAPE_RAW, values);
    }
    return values;
  }

  /** {@link #rawColumnValues} of the compressed bytes {@code compressed} of the column {@code schemaColIdx}, with no cache and no I/O. */
  private Object decodeRawColumn(final int schemaColIdx, final byte[] compressed) throws IOException {
    return switch (columns.get(schemaColIdx).getCompressionHint()) {
      case GORILLA_XOR -> GorillaXORCodec.decode(compressed);
      case SIMPLE8B -> IntegralColumn.decode(compressed);
      case DICTIONARY -> DictionaryCodec.decode(compressed);
      default -> null;
    };
  }

  /**
   * Same column selection as {@link #decompressColumns} but without boxing the values.
   */
  private RawColumn[] decompressColumnsRaw(final BlockEntry entry, final int[] columnIndices, final int tsColIdx)
      throws IOException {
    final List<RawColumn> result = new ArrayList<>();

    final BitSet colIndexSet;
    if (columnIndices != null) {
      colIndexSet = new BitSet();
      for (final int idx : columnIndices)
        colIndexSet.set(idx);
    } else {
      colIndexSet = null;
    }

    int nonTsIdx = 0;
    for (int c = 0; c < columns.size(); c++) {
      if (c == tsColIdx)
        continue;

      if (colIndexSet != null && !colIndexSet.get(nonTsIdx)) {
        nonTsIdx++;
        continue;
      }

      final ColumnDefinition col = columns.get(c);

      // The CACHE holds the codec's own array; the RawColumn around it is rebuilt per call, being three references
      // and no data.
      final Object values = rawColumnValues(entry, c);

      result.add(switch (col.getCompressionHint()) {
        case GORILLA_XOR -> new RawColumn(col, (double[]) values, null, null);
        case SIMPLE8B -> new RawColumn(col, null, (IntegralColumn) values, null);
        case DICTIONARY -> new RawColumn(col, null, null, (String[]) values);
        default -> new RawColumn(col, null, null, null);
      });
      nonTsIdx++;
    }
    return result.toArray(new RawColumn[0]);
  }

  /**
   * Mirrors {@link TagFilter#matchesMapped(Object[], int[])} against the raw, still unboxed columns.
   * <p>
   * {@code columnIndices} is the set of columns the RAW COLUMNS were decompressed from, which since issue #7733
   * is the projection widened by whatever the filter needs - see {@link TagProjection}. A condition whose column
   * is absent from it is one the scan cannot evaluate at all, and answering {@code false} for it is the last
   * resort rather than the normal case it used to be.
   */
  private static boolean matchesRawColumns(final RawColumn[] rawColumns, final int rowIdx, final TagFilter tagFilter,
      final int[] columnIndices) {
    for (final TagFilter.Condition cond : tagFilter.getConditions()) {
      int outPos = -1;
      if (columnIndices == null)
        outPos = cond.columnIndex();
      else
        for (int i = 0; i < columnIndices.length; i++)
          if (columnIndices[i] == cond.columnIndex()) {
            outPos = i;
            break;
          }

      if (outPos < 0 || outPos >= rawColumns.length)
        return false;
      if (!cond.matchValues().contains(rawColumns[outPos].valueAt(rowIdx)))
        return false;
    }
    return true;
  }

  private Object[][] decompressColumns(final BlockEntry entry, final int[] columnIndices, final int tsColIdx) throws IOException {
    final List<Object[]> result = new ArrayList<>();

    // Build a BitSet for O(1) column-index lookup in the hot path (avoids O(n) linear scan per column)
    final BitSet colIndexSet;
    if (columnIndices != null) {
      colIndexSet = new BitSet();
      for (final int idx : columnIndices)
        colIndexSet.set(idx);
    } else {
      colIndexSet = null;
    }

    int nonTsIdx = 0;
    for (int c = 0; c < columns.size(); c++) {
      if (c == tsColIdx)
        continue;

      if (colIndexSet != null && !colIndexSet.get(nonTsIdx)) {
        nonTsIdx++;
        continue;
      }

      Object[] boxed = (Object[]) decodedColumnCache.get(entry.blockId, c,
          TimeSeriesDecodedColumnCache.SHAPE_BOXED);
      if (boxed == null) {
        final byte[] compressed = readBytes(entry.columnOffsets[c], entry.columnSizes[c]);
        boxed = decodeColumn(columns.get(c), compressed);
        decodedColumnCache.put(entry.blockId, c, TimeSeriesDecodedColumnCache.SHAPE_BOXED, boxed);
      }

      result.add(boxed);
      nonTsIdx++;
    }
    return result.toArray(new Object[0][]);
  }

  /**
   * Decodes one non-timestamp column's bytes through the codec it was WRITTEN with, boxing each value into the
   * column's declared Java type so a sealed block hands back what the mutable row does for the same column
   * (issue #5475).
   * <p>
   * This is the single place that knows how to reverse {@link #compressColumn}, and it is deliberately the
   * mirror image of it: the same three codecs, and an exception - not an empty array - for anything else. A
   * silent {@code default} arm is what made {@link #downsampleBlocks} REWRITE every value of a tag column it
   * could not decode as the empty string (issue #7711); no reader may quietly answer a column it did not read.
   * Nothing can be sealed under {@code DELTA_OF_DELTA} or {@code NONE} outside the timestamp column, which every
   * caller resolves separately, so the throw is unreachable for any block this build could have written - it is
   * there so the next codec added to the enum cannot land here by omission.
   *
   * @throws IllegalStateException if the column's codec has no decoder here
   */
  private static Object[] decodeColumn(final ColumnDefinition col, final byte[] compressed) throws IOException {
    return switch (col.getCompressionHint()) {
      case GORILLA_XOR -> {
        final double[] vals = GorillaXORCodec.decode(compressed);
        final Object[] boxed = new Object[vals.length];
        for (int i = 0; i < vals.length; i++)
          boxed[i] = col.boxDouble(vals[i]);
        yield boxed;
      }
      case SIMPLE8B -> {
        final IntegralColumn vals = IntegralColumn.decode(compressed);
        final Object[] boxed = new Object[vals.size()];
        for (int i = 0; i < boxed.length; i++)
          boxed[i] = vals.isNull(i) ? null : col.boxRaw(vals.values[i]);
        yield boxed;
      }
      case DICTIONARY -> {
        final String[] vals = DictionaryCodec.decode(compressed);
        final Object[] boxed = new Object[vals.length];
        for (int i = 0; i < vals.length; i++)
          boxed[i] = col.boxString(vals[i]);
        yield boxed;
      }
      default -> throw new IllegalStateException(
          "Column '" + col.getName() + "' is stored with codec " + col.getCompressionHint()
              + ", which has no decoder: the column cannot be read");
    };
  }

  /**
   * The value as {@link #compressColumn} would write it, which is what makes it usable as a grouping key: two
   * values that canonicalise the same are one group, because the rows rebuilt from them would be one row on disk
   * (issue #7711).
   * <p>
   * Only a dictionary column needs normalising - it stores text, and writes both {@code null} and {@code ""} as
   * the empty string. A numeric codec stores the number itself, so the decoded value IS the stored one and has to
   * be handed back unchanged: rendering it as text here would put a {@code String} into a column
   * {@link ColumnDefinition#integerValueOf} reads as a {@link Number}.
   */
  private static Object canonicalStoredValue(final ColumnDefinition col, final Object value) {
    if (col.getCompressionHint() == TimeSeriesCodec.DICTIONARY)
      return TimeSeriesNaN.dictionaryText(value);
    return value;
  }

  private byte[] readBytes(final long offset, final int size) throws IOException {
    final ByteBuffer buf = ByteBuffer.allocate(size);
    try {
      readExactly(indexChannel, buf, offset, "block data");
    } catch (final ClosedChannelException e) {
      // ON THE RECOVERY PATH ONLY (issues #9621, #10223)
      readAfterChannelClosed(buf.array(), offset);
    }
    return buf.array();
  }

  /**
   * Completes a read the shared channel failed on because it was found closed (issues #9621, #10223). The shared channel
   * is repaired first, for the callers that follow, and the read itself goes through a handle of its own.
   * <p>
   * Retrying on the shared channel, as {@link #retryAfterReopen} does for the operations that hold the directory WRITE
   * lock, loses to other readers: an interrupt on ANY thread blocked in an I/O on it closes it for all of them, so a
   * reader whose reopen is followed by someone else's interrupt before its read fails again, and enough of those in a
   * row used up the retry budget and surfaced a {@link ClosedChannelException} from a scan no interrupt of its own had
   * touched. A plain {@link RandomAccessFile} read is not interruptible, so no interrupt, this thread's own included,
   * can fail it, and the read does not depend on how many times the shared channel is closed meanwhile. The interrupt
   * flag is left as it is, so the caller still sees the cancellation, as with {@link #retryAfterReopen}.
   * <p>
   * The handle is opened read-only, which never re-creates a file that was dropped meanwhile, and only after
   * {@link #reopenChannel()} has refused a store closed on purpose or whose file is gone. It reads the file at
   * {@code basePath}, which is the one the shared channel is on because every caller of {@link #readBytes} holds the
   * directory lock (READ for a scan, WRITE for a rewrite), and a file swap runs under the WRITE lock.
   * <p>
   * Cost: one open, seek, read and close per call. While other threads keep closing the shared channel, every
   * {@link #readBytes} takes this path, so a storm of cancelled queries is one {@code open()} per block read - acceptable
   * for a path that is rare by construction, and what buys a read that cannot be failed by anyone else's interrupt.
   */
  private void readAfterChannelClosed(final byte[] bytes, final long offset) throws IOException {
    reopenChannel();
    try (final RandomAccessFile reader = new RandomAccessFile(basePath + FILE_EXTENSION, "r")) {
      reader.seek(offset);
      reader.readFully(bytes);
    } catch (final EOFException e) {
      throw new IOException("Unexpected end of file in sealed store '" + basePath + "' reading block data at offset " + offset
          + ": " + bytes.length + " bytes expected", e);
    }
    // close() does not wait for readers, and it is what precedes a drop that deletes the file and may put another one at
    // the same path. A store closed on purpose since reopenChannel() looked must not hand out what this read found, which
    // can then be another file's bytes: any such file was put there after the close, so the flag is already up.
    if (closed)
      throw new FileNotFoundException(
          "Sealed store '" + basePath + FILE_EXTENSION + "' was closed on purpose while a read was recovering from a closed channel");
  }


  /**
   * The file length, which no other thread's interrupt can fail (issues #9621, #10372).
   * <p>
   * Under the directory READ lock ({@link #getFileSizeBytes}, {@link #readWholeSealedFile}, a reporting
   * {@link #checkIntegrity}) it is read off the path, not off the shared descriptor: other readers share that descriptor,
   * and a reopen of theirs followed by another interrupt fails a retry on it as surely as it failed the block reads of
   * #10223. No file swap can run under the READ lock, so the file at the path is the one the channel is on.
   * <p>
   * Under the WRITE lock ({@link #appendBlock}, the open, {@link #installSealedFile}, a repairing {@link #checkIntegrity}
   * and the directory load they run) no other thread does I/O on the channel, and the caller goes on to write through
   * {@code indexFile}, so the length comes from the descriptor and a closed channel is recovered on it.
   * {@link RandomAccessFile} shares its descriptor with the channel, so once the channel is closed every
   * {@code indexFile} call fails with a plain {@code IOException("Stream Closed")} rather than a
   * {@link ClosedChannelException}: the channel's state, not the exception type, says whether this is a closed channel,
   * and under the WRITE lock nobody else can reopen it and change that answer.
   * <p>
   * Every caller holds one of the two locks; a caller holding none would get the path read, which is also the safe answer
   * for it, since nothing would keep other threads off the shared descriptor.
   */
  private long fileLength() throws IOException {
    if (!directoryLock.isWriteLockedByCurrentThread())
      return fileLengthOnDisk();

    final RandomAccessFile file = indexFile;
    try {
      return file.length();
    } catch (final IOException e) {
      if (file.getChannel().isOpen() && file == indexFile)
        throw e;
      final long[] length = new long[1];
      retryAfterReopen("length", () -> length[0] = indexFile.length());
      return length[0];
    }
  }

  /**
   * The length of the file at {@code basePath}, read without any descriptor, for the callers holding only the directory
   * READ lock (issue #10372). It refuses what a reopen of the shared channel would have refused: a store closed on
   * purpose, and a file that no longer exists. A failure to read the size is raised, never reported as an empty file,
   * which the HA ship would send to every follower.
   */
  private long fileLengthOnDisk() throws IOException {
    final File file = new File(basePath + FILE_EXTENSION);
    if (closed)
      throw new FileNotFoundException("Sealed store '" + file.getPath() + "' was closed on purpose, refusing to read its length");
    // Files.size() and not File.length(): the latter answers 0 for an I/O error too, and a 0 the HA ship took at its word
    // would send an empty sealed store to every follower
    try {
      return Files.size(file.toPath());
    } catch (final NoSuchFileException e) {
      throw new FileNotFoundException("Sealed store '" + file.getPath() + "' no longer exists on disk");
    }
  }

  /**
   * The recovery policy for a channel found closed by an operation holding the directory WRITE lock (issue #9621), the
   * same as {@code PaginatedComponentFile}'s (#9306): reopen the channel and repeat {@code operation} from its start, a
   * bounded number of times, because this thread's OWN interrupt can close the freshly reopened channel again. The
   * interrupt flag is cleared around the retry so the reopened channel is not closed at once, and restored afterwards so
   * the caller still sees the cancellation.
   * Only a reopen that is REFUSED - the store was closed on purpose, or its file no longer exists - is a real failure.
   * <p>
   * So an interrupt does NOT cancel a sealed-store read: the read completes and the flag is left set for the caller to
   * act on at its next cancellation point, the same deferral #9306 chose for the page file.
   * <p>
   * The WRITE lock is required, not advised (issue #10372): under the READ lock another reader's interrupt can close the
   * channel between this reopen and the operation, and another reader's reopen can make a closed channel look open to
   * the check below, which then rethrows on the first attempt. A READ-lock caller recovers without the shared channel
   * instead ({@link #readAfterChannelClosed}, {@link #fileLengthOnDisk}).
   */
  private void retryAfterReopen(final String operation, final ChannelOperation channelOperation) throws IOException {
    if (!directoryLock.isWriteLockedByCurrentThread())
      throw new IllegalStateException(
          "Sealed store '" + basePath + FILE_EXTENSION + "': the " + operation + " retries on the shared channel without holding the directory WRITE lock");
    boolean wasInterrupted = false;
    try {
      for (int attempt = 1; ; attempt++) {
        wasInterrupted |= Thread.interrupted();
        reopenChannel();
        try {
          channelOperation.run();
          return;
        } catch (final IOException e) {
          final boolean channelClosed = e instanceof ClosedChannelException || !indexChannel.isOpen();
          if (!channelClosed || attempt >= REOPEN_ATTEMPTS)
            throw e;
        }
      }
    } finally {
      if (wasInterrupted)
        Thread.currentThread().interrupt();
    }
  }

  /**
   * Reopens the channel if it is closed. Takes the directory READ lock, which every caller may already hold (the lock is
   * reentrant, and the WRITE-lock holder may take it too), so no file swap - they all run under the WRITE lock - can be
   * replacing the same fields at the same time; {@link #channelReopenLock} then makes concurrent readers reopen it once,
   * without leaking descriptors, and keeps {@link #close()} from racing a reopen.
   */
  private void reopenChannel() throws IOException {
    directoryLock.readLock().lock();
    try {
      synchronized (channelReopenLock) {
        if (indexChannel.isOpen())
          return; // ANOTHER THREAD, OR A FILE SWAP, ALREADY REPLACED IT

        if (closed)
          throw new FileNotFoundException(
              "Sealed store '" + basePath + FILE_EXTENSION + "' was closed on purpose, refusing to reopen it after a ClosedChannelException");
        final File file = new File(basePath + FILE_EXTENSION);
        // "rw" WOULD RE-CREATE A DROPPED FILE AS AN EMPTY GHOST
        if (!file.exists())
          throw new FileNotFoundException(
              "Sealed store '" + file.getPath() + "' no longer exists on disk, refusing to re-create it after a ClosedChannelException");

        final long folded = reopenLog.record();
        if (folded < 0)
          LogManager.instance().log(this, Level.FINE, "Sealed store '%s' channel was closed (thread interrupt). Reopen it and retry...", null,
              file.getPath());
        else
          LogManager.instance().log(this, Level.SEVERE,
              "Sealed store '%s' channel was closed (thread interrupt). Reopen it and retry... (%d more reopens logged at FINE since the last report)",
              null, file.getPath(), folded);

        final RandomAccessFile previous = indexFile;
        final RandomAccessFile reopened = openSealedFile(file);
        indexFile = reopened;
        indexChannel = channelOf(reopened);
        try {
          previous.close();
        } catch (final IOException ignored) {
          // ALREADY CLOSED WITH ITS CHANNEL
        }
      }
    } finally {
      directoryLock.readLock().unlock();
    }
  }

  /** How many times the channel was reopened since the store was opened, for tests (issue #9621). */
  long getReopenCountForTest() {
    return reopenLog.getTotal();
  }

  /** The live channel, for tests that simulate another thread's interrupt by closing it (issue #9621). */
  FileChannel getIndexChannelForTest() {
    return indexChannel;
  }

  /**
   * Fills {@code buf} from {@code offset}, looping through short reads, and raises if the file ends first. Every
   * read of a fixed-size structure goes through here, so none can decode what a short read left unfilled (#9640).
   */
  private void readExactly(final FileChannel channel, final ByteBuffer buf, final long offset, final String what)
      throws IOException {
    final int expected = buf.remaining();
    final int read = FileUtils.readFully(channel, buf, offset);
    if (read < expected)
      throw new IOException("Unexpected end of file in sealed store '" + basePath + "' reading " + what + " at offset "
          + offset + ": " + read + " of " + expected + " bytes");
  }

  /**
   * Reads all column data for a block in a single I/O call.
   * Columns are contiguous on disk, so one pread covers all of them.
   */
  private byte[] readBlockData(final BlockEntry entry) throws IOException {
    final long dataStart = entry.columnOffsets[0];
    int totalDataSize = 0;
    for (final int s : entry.columnSizes)
      totalDataSize += s;
    final byte[] data = readBytes(dataStart, totalDataSize);
    if (!entry.crcValidated) {
      final int metaSize = (int) (dataStart - entry.blockStartOffset);
      final byte[] metaBytes = readBytes(entry.blockStartOffset, metaSize);
      final CRC32 crc = new CRC32();
      crc.update(metaBytes);
      crc.update(data);
      checkCRC(entry, crc);
    }
    return data;
  }

  /**
   * The compressed columns of a block a rewrite of the sealed file USES, CRC-checked (issue #13173).
   * <p>
   * A rewrite writes every block it keeps, or builds from, with a CRC32 it computes over the bytes it was handed, so a block that
   * went through it unchecked would be laundered: damaged on disk, it would come out of the rewrite with a CRC that matches, and the
   * one mechanism that detects the damage would never see it again (a flipped byte inside a payload that still decodes returns wrong
   * values and no error). Reading the columns of such a block therefore goes through here, whoever copies it as it is
   * ({@link #truncateBefore}, {@link #deleteSamples}, {@link #truncateToBlockCount}, {@link #writeTempCompactionFile}, the blocks a
   * downsampling pass keeps) and whoever decodes it to write it again ({@link #prepareMerge}, the blocks a pass folds, the blocks a
   * delete or a retention pass rebuilds).
   * <p>
   * What is checked is the bytes THIS call read, whatever {@code crcValidated} says: the flag records that an earlier read of the
   * block, or the write of it by this process, was good, and says nothing about the bytes on disk now. A read that trusts the flag
   * can answer wrong values once; a rewrite that trusted it would make them permanent. The CRC covers the metadata record and the
   * columns, and the columns are read for the rewrite anyway: only the metadata region is read besides them, one small read, and no
   * column is read twice. The caller holds the directory lock, so the file is the one the entry describes.
   *
   * @throws IOException {@code CRC mismatch} when the block is not the bytes that were written: the rewrite is then abandoned
   *                     before anything is installed, and the block keeps failing its CRC for whoever reads it next
   */
  private byte[][] readCheckedColumns(final BlockEntry entry) throws IOException {
    final int colCount = columns.size();
    final byte[][] cols = new byte[colCount][];
    for (int c = 0; c < colCount; c++)
      cols[c] = readBytes(entry.columnOffsets[c], entry.columnSizes[c]);

    // the columns are contiguous, as everywhere a block is read: the CRC runs over the metadata, then over each column in order
    final CRC32 crc = new CRC32();
    crc.update(readBytes(entry.blockStartOffset, (int) (entry.columnOffsets[0] - entry.blockStartOffset)));
    for (final byte[] col : cols)
      crc.update(col);
    checkCRC(entry, crc);
    return cols;
  }

  /**
   * Validates block CRC32 on first access (used by scanRange/iterateRange paths).
   * Reads the entire block (meta + data) in one call to verify.
   */
  private void validateBlockCRC(final BlockEntry entry) throws IOException {
    if (entry.crcValidated)
      return;
    final long endOfData = entry.columnOffsets[entry.columnSizes.length - 1]
        + entry.columnSizes[entry.columnSizes.length - 1];
    final int blockSize = (int) (endOfData - entry.blockStartOffset);
    final byte[] blockBytes = readBytes(entry.blockStartOffset, blockSize);
    final CRC32 crc = new CRC32();
    crc.update(blockBytes);
    checkCRC(entry, crc);
  }

  private void checkCRC(final BlockEntry entry, final CRC32 crc) throws IOException {
    if ((int) crc.getValue() != entry.storedCRC) {
      // a block that was trusted and no longer matches is not trusted any more: the next read checks it again, and fails as well
      entry.crcValidated = false;
      throw new IOException("CRC mismatch in sealed store block at offset " + entry.blockStartOffset
          + " (stored=0x" + Integer.toHexString(entry.storedCRC)
          + ", computed=0x" + Integer.toHexString((int) crc.getValue()) + ")");
    }
    entry.crcValidated = true;
  }

  /**
   * Slices a single column's bytes from the coalesced block data.
   */
  private static byte[] sliceColumn(final byte[] blockData, final BlockEntry entry, final int colIdx) {
    final int offset = (int) (entry.columnOffsets[colIdx] - entry.columnOffsets[0]);
    return Arrays.copyOfRange(blockData, offset, offset + entry.columnSizes[colIdx]);
  }

  /**
   * Decompresses a double column from pre-read bytes (no I/O).
   */
  private double[] decompressDoubleColumnFromBytes(final byte[] compressed, final int schemaColIdx) throws IOException {
    final ColumnDefinition col = columns.get(schemaColIdx);

    if (col.getCompressionHint() == TimeSeriesCodec.GORILLA_XOR)
      return GorillaXORCodec.decode(compressed);

    if (col.getCompressionHint() == TimeSeriesCodec.SIMPLE8B)
      return integralAsDoubles(IntegralColumn.decode(compressed));

    throw new IllegalArgumentException(
        "decompressDoubleColumnFromBytes: codec " + col.getCompressionHint() + " is not a numeric codec (column " + schemaColIdx + ")");
  }

  /**
   * An integral column as doubles, a sample with no value as {@link TimeSeriesNaN#ABSENT} (issue #9721), which every aggregate
   * reading doubles skips.
   */
  private static double[] integralAsDoubles(final IntegralColumn column) {
    final long[] longs = column.values;
    final double[] result = new double[longs.length];
    for (int i = 0; i < longs.length; i++)
      result[i] = column.isNull(i) ? TimeSeriesNaN.ABSENT : longs[i];
    return result;
  }

  private int findTimestampColumnIndex() {
    for (int i = 0; i < columns.size(); i++)
      if (columns.get(i).getRole() == ColumnDefinition.ColumnRole.TIMESTAMP)
        return i;
    return 0;
  }

  /**
   * The schema column a {@link MultiColumnAggregationRequest#columnIndex()} names, given that the number is a
   * position in the ENGINE ROW: {@code [timestamp, non-TIMESTAMP columns in schema order...]} (issue #8140).
   * <p>
   * Row position 0 is the timestamp, which no aggregation but COUNT can read - every caller-facing surface
   * refuses it through {@link TimeSeriesGateway#requireAggregatableColumn}, and the SQL push-down declines
   * itself for the same reason - so reaching here with it is a caller that skipped that check. It is refused by
   * name rather than silently decoding the timestamp column as if it were a measurement, which is the shape
   * of the bug this method exists to close.
   */
  private int findAggregationSchemaIndex(final int rowIndex) {
    if (rowIndex <= 0)
      throw new IllegalArgumentException("Aggregation row index " + rowIndex
          + " does not name a value column: position 0 of an engine row is the timestamp");
    return findNonTsColumnSchemaIndex(rowIndex - 1);
  }

  private int findNonTsColumnSchemaIndex(final int nonTsIndex) {
    int count = 0;
    for (int i = 0; i < columns.size(); i++) {
      if (columns.get(i).getRole() == ColumnDefinition.ColumnRole.TIMESTAMP)
        continue;
      if (count == nonTsIndex)
        return i;
      count++;
    }
    throw new IllegalArgumentException("Column index " + nonTsIndex + " out of range");
  }
}
