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
package com.arcadedb.index.vector;

import com.arcadedb.log.LogManager;
import com.arcadedb.utility.FileUtils;
import io.github.jbellis.jvector.disk.ReaderSupplier;
import io.github.jbellis.jvector.disk.ReaderSupplierFactory;
import io.github.jbellis.jvector.graph.ImmutableGraphIndex;
import io.github.jbellis.jvector.graph.RandomAccessVectorValues;
import io.github.jbellis.jvector.graph.disk.OnDiskGraphIndex;
import io.github.jbellis.jvector.graph.disk.OnDiskGraphIndexWriter;
import io.github.jbellis.jvector.graph.disk.feature.Feature;
import io.github.jbellis.jvector.graph.disk.feature.FeatureId;
import io.github.jbellis.jvector.graph.disk.feature.InlineVectors;
import io.github.jbellis.jvector.vector.VectorSimilarityFunction;
import io.github.jbellis.jvector.vector.types.VectorFloat;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.EnumMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import java.util.function.IntFunction;
import java.util.logging.Level;
import java.util.zip.CRC32C;

/**
 * One delta segment of an LSM vector index: a small immutable JVector graph with its vectors inline ({@code .vecseg}) and
 * the ordinal to vector id array that says what each ordinal means ({@code .vecsegord}).
 * <p>
 * Both are plain files written to a temporary name, forced, and renamed into place (the directory forced after the renames), never
 * registered page components, so they are node-local like {@code .vecordmap} (see {@code NodeLocalFiles}). The ids file is written
 * last: a crash between the two renames leaves a graph without ids, which {@link #load} reads as "no segment".
 * <p>
 * {@code .vecsegord} layout (big-endian): magic, format version, dimensions, similarity ordinal, the length of the graph file it
 * was written with (a long), count, then {@code count} ints, then an FNV-1a checksum of everything before it. A graph file of
 * another length is not the one the ids describe, and the segment is dropped. The ids are plain ints and are not required to be
 * ascending: a negative id marks an ordinal that compaction found dead.
 * <p>
 * The graph file's body is pinned by a CRC32C of its bytes ({@link #graphChecksumOf}), taken once it is forced to the disk and
 * recorded with the segment in the {@code .vecsegs} list. The open after an unclean shutdown reads the file through once and drops a
 * segment whose bytes changed at the same length (a torn write inside the body), which the length check cannot see and a search would
 * otherwise serve as wrong distances or wrong neighbours. A clean open does not read the body: the close forced every file, and a
 * segment file is never written again after its own fsync, so the open's cost stays the small ids files, whatever the segments' size.
 */
public class LSMVectorIndexSegmentFile {
  public static final String GRAPH_EXT = "vecseg";
  public static final String IDS_EXT   = "vecsegord";

  static final         int  MAGIC          = 0x56534547; // "VSEG"
  static final         int  FORMAT_VERSION = 2;
  static final         int  HEADER_BYTES   = 5 * Integer.BYTES + Long.BYTES;
  /** The block a graph file is read in to checksum it. */
  private static final int  CHECKSUM_BLOCK = 1 << 16;

  /** Graph files read through for their checksum, by the whole JVM: one per write and one per open, for tests. */
  private static final AtomicLong GRAPH_CHECKSUM_READS = new AtomicLong();
  /** Called with the graph file on the reading thread before each read for the checksum, for tests. */
  private static volatile Consumer<Path> onGraphChecksumReadForTest;

  /** Makes the staging names of every writer of the JVM unique, see {@link #writeStaged}. */
  private static final AtomicLong STAGING_SEQUENCE = new AtomicLong();

  private final Path graphPath;
  private final Path idsPath;
  private final Path graphStaged;
  private final Path idsStaged;

  /**
   * @param indexBasePath the base the {@code .vecordmap} and {@code .vecpq} files of the index derive from
   * @param number        the segment number, unique within the index
   */
  public LSMVectorIndexSegmentFile(final String indexBasePath, final int number) {
    this.graphPath = Path.of(indexBasePath + "." + number + "." + GRAPH_EXT);
    this.idsPath = Path.of(indexBasePath + "." + number + "." + IDS_EXT);
    // Unique to this writer: two writers of the same number (an index and its schema-reload successor, a closed instance whose
    // cut outlived the close and the reopened one) never share a staging file, and discarding one never touches the other's
    final String staging = "." + ProcessHandle.current().pid() + "-" + STAGING_SEQUENCE.incrementAndGet() + ".tmp";
    this.graphStaged = graphPath.resolveSibling(graphPath.getFileName() + staging);
    this.idsStaged = idsPath.resolveSibling(idsPath.getFileName() + staging);
  }

  /**
   * What a write produced: the checksums the segment list records for the segment.
   *
   * @param ids   the checksum of the ids file (its last 8 bytes)
   * @param graph the CRC32C of the graph file
   */
  public record Written(long ids, long graph) {
  }

  /**
   * An opened segment. Closing it releases the graph and its file handle.
   *
   * @param graphLength the length of the graph file, which its ids file records; -1 when unknown (a stub of a test)
   */
  public record Loaded(OnDiskGraphIndex graph, ReaderSupplier reader, int[] ordinalToVectorId, long graphLength)
      implements AutoCloseable {
    public Loaded(final OnDiskGraphIndex graph, final ReaderSupplier reader, final int[] ordinalToVectorId) {
      this(graph, reader, ordinalToVectorId, -1L);
    }

    /** The same segment naming its ordinals by {@code ids}. */
    public Loaded withIds(final int[] ids) {
      return new Loaded(graph, reader, ids, graphLength);
    }

    @Override
    public void close() throws IOException {
      try {
        graph.close();
      } finally {
        reader.close();
      }
    }
  }

  public Path graphPath() {
    return graphPath;
  }

  public Path idsPath() {
    return idsPath;
  }

  /**
   * Writes the graph with its vectors inline, then the ids, and renames both into place.
   *
   * @return the checksums of both files, to be recorded in the segment list
   */
  public Written write(final ImmutableGraphIndex graph, final RandomAccessVectorValues vectors, final int[] ordinalToVectorId,
      final int dimensions, final VectorSimilarityFunction similarity) throws IOException {
    final Written written = writeStaged(graph, vectors, ordinalToVectorId, dimensions, similarity);
    publishStaged();
    return written;
  }

  /**
   * Writes the graph and the ids under staging names unique to this writer, leaving the final names untouched. Followed by
   * {@link #publishStaged()} or {@link #discardStaged()}.
   *
   * @return the checksums of both files
   */
  public Written writeStaged(final ImmutableGraphIndex graph, final RandomAccessVectorValues vectors, final int[] ordinalToVectorId,
      final int dimensions, final VectorSimilarityFunction similarity) throws IOException {
    final Path parent = graphPath.getParent();
    if (parent != null)
      Files.createDirectories(parent);

    try {
      try (final OnDiskGraphIndexWriter writer = new OnDiskGraphIndexWriter.Builder(graph, graphStaged).with(
          new InlineVectors(dimensions)).build()) {
        final Map<FeatureId, IntFunction<Feature.State>> states = new EnumMap<>(FeatureId.class);
        states.put(FeatureId.INLINE_VECTORS, ordinal -> {
          final VectorFloat<?> vector = vectors.getVector(ordinal);
          return new InlineVectors.State(vector);
        });
        writer.write(states);
      }
      // The rename only makes the name durable: the content behind it must be on the disk first
      FileUtils.syncFile(graphStaged.toFile());
      // Read back once it is forced, while it is still in the page cache: what the list records is what the disk was handed
      final long graphChecksum = graphChecksumOf(graphStaged);
      return new Written(writeIdsFile(ordinalToVectorId, dimensions, similarity, Files.size(graphStaged), idsStaged), graphChecksum);
    } catch (final IOException | RuntimeException e) {
      discardStaged();
      throw e;
    }
  }

  /**
   * Renames the staged files to the final names, the ids last: a crash in between leaves a graph without ids, read as none. The
   * directory is forced after both renames, so the names survive a power failure and not only a process crash.
   */
  public void publishStaged() throws IOException {
    moveIntoPlace(graphStaged, graphPath);
    moveIntoPlace(idsStaged, idsPath);
    FileUtils.forceDirectory(idsPath.getParent());
  }

  /** Removes this writer's staged files, quietly. Never the final names, which another writer may have published. */
  public void discardStaged() {
    deleteQuietly(graphStaged);
    deleteQuietly(idsStaged);
  }

  /**
   * Rewrites only the ids file (compaction tombstones), keeping the dimensions and similarity of the one it replaces.
   *
   * @return the new checksum
   */
  public long writeIds(final int[] ordinalToVectorId) throws IOException {
    final ByteBuffer header = ByteBuffer.allocate(HEADER_BYTES);
    try (final var channel = Files.newByteChannel(idsPath)) {
      while (header.hasRemaining() && channel.read(header) > 0) {
        // FILL
      }
    }
    header.flip();
    if (header.remaining() < HEADER_BYTES || header.getInt() != MAGIC || header.getInt() != FORMAT_VERSION)
      throw new IOException("Segment ids file '" + idsPath + "' has no readable header");
    final int dimensions = header.getInt();
    final int similarityOrdinal = header.getInt();
    final VectorSimilarityFunction[] similarities = VectorSimilarityFunction.values();
    if (similarityOrdinal < 0 || similarityOrdinal >= similarities.length)
      throw new IOException("Segment ids file '" + idsPath + "' names an unknown similarity " + similarityOrdinal);
    final long graphLength = header.getLong();
    final long checksum = writeIdsFile(ordinalToVectorId, dimensions, similarities[similarityOrdinal], graphLength, idsStaged);
    moveIntoPlace(idsStaged, idsPath);
    FileUtils.forceDirectory(idsPath.getParent());
    return checksum;
  }

  /**
   * @param expectedChecksum      the checksum of the ids file the segment list records
   * @param expectedGraphChecksum the CRC32C of the graph file the segment list records
   *
   * @return the opened segment, or {@code null} when a file is missing or unreadable, the header does not describe an
   * index of the expected dimensions and similarity, or a checksum is not the expected one
   */
  public Loaded load(final int expectedDimensions, final VectorSimilarityFunction expectedSimilarity, final long expectedChecksum,
      final long expectedGraphChecksum) {
    return load(expectedDimensions, expectedSimilarity, expectedChecksum, expectedGraphChecksum, true);
  }

  /**
   * Opens the segment this writer has just written and published, without reading its graph file through for the checksum: the write
   * took that checksum from the very file, forced, moments earlier on this thread. For the publish of a cut or a merge, which opens the
   * segment under the index write lock, where a read of the whole file would hold every writer and searcher of the index. The ids are
   * still checked, which costs a read of the small ids file.
   */
  public Loaded loadWritten(final int expectedDimensions, final VectorSimilarityFunction expectedSimilarity,
      final long expectedChecksum) {
    return load(expectedDimensions, expectedSimilarity, expectedChecksum, 0L, false);
  }

  /**
   * @param verifyGraph whether to read the graph file through and compare its CRC32C with {@code expectedGraphChecksum}: the open
   *                    after an unclean shutdown does, a clean open does not (the length, ids and stamp are checked either way)
   */
  Loaded load(final int expectedDimensions, final VectorSimilarityFunction expectedSimilarity, final long expectedChecksum,
      final long expectedGraphChecksum, final boolean verifyGraph) {
    if (!Files.exists(graphPath) || !Files.exists(idsPath))
      return null;

    final long graphLength;
    try {
      graphLength = Files.size(graphPath);
    } catch (final IOException e) {
      LogManager.instance().log(this, Level.WARNING, "Could not read the length of the vector segment '%s': %s", graphPath,
          e.getMessage());
      return null;
    }
    final int[] ids = readIds(expectedDimensions, expectedSimilarity, expectedChecksum, graphLength);
    if (ids == null)
      return null;
    // After the ids, which are cheap to check: a segment they already disqualify is not read through
    if (verifyGraph)
      try {
        if (graphChecksumOf(graphPath) != expectedGraphChecksum) {
          LogManager.instance().log(this, Level.WARNING, "Vector segment '%s' fails its checksum: ignoring the segment", graphPath);
          return null;
        }
      } catch (final IOException e) {
        LogManager.instance().log(this, Level.WARNING, "Could not read the vector segment '%s': %s", graphPath, e.getMessage());
        return null;
      }

    ReaderSupplier reader = null;
    try {
      reader = ReaderSupplierFactory.open(graphPath);
      final OnDiskGraphIndex graph = OnDiskGraphIndex.load(reader);
      if (graph.getIdUpperBound() != ids.length || graph.getDimension() != expectedDimensions) {
        LogManager.instance().log(this, Level.WARNING, "Vector segment '%s' does not match its ids file: ignoring it", graphPath);
        graph.close();
        reader.close();
        return null;
      }
      return new Loaded(graph, reader, ids, graphLength);
    } catch (final Exception e) {
      LogManager.instance().log(this, Level.WARNING, "Could not open the vector segment '%s': %s", graphPath, e.getMessage());
      if (reader != null)
        try {
          reader.close();
        } catch (final IOException ignored) {
          // NOTHING ELSE TO DO
        }
      return null;
    }
  }

  /**
   * Moves both final files to the same segment number of {@code otherBase} (the index's files took a new base, issue #13954), the
   * graph first: a crash in between leaves a graph without ids at the new base, read as none, and the ids still at this one.
   *
   * @return the segment at its new place
   */
  public LSMVectorIndexSegmentFile moveTo(final String otherBase, final int number) throws IOException {
    final LSMVectorIndexSegmentFile target = new LSMVectorIndexSegmentFile(otherBase, number);
    moveIntoPlace(graphPath, target.graphPath);
    moveIntoPlace(idsPath, target.idsPath);
    FileUtils.forceDirectory(target.idsPath.getParent());
    return target;
  }

  static long graphChecksumReadsForTest() {
    return GRAPH_CHECKSUM_READS.get();
  }

  static void setOnGraphChecksumReadForTest(final Consumer<Path> hook) {
    onGraphChecksumReadForTest = hook;
  }

  /** Removes both final files and this writer's staged ones, quietly. */
  public void delete() {
    deleteQuietly(graphPath);
    deleteQuietly(idsPath);
    discardStaged();
  }

  private int[] readIds(final int expectedDimensions, final VectorSimilarityFunction expectedSimilarity, final long expectedChecksum,
      final long graphLength) {
    try {
      final byte[] bytes = Files.readAllBytes(idsPath);
      if (bytes.length < HEADER_BYTES + Long.BYTES)
        return null;

      final int payload = bytes.length - Long.BYTES;
      final ByteBuffer buffer = ByteBuffer.wrap(bytes);
      final long stored = buffer.getLong(payload);
      if (stored != expectedChecksum || stored != LSMVectorIndexOrdinalMapFile.hashOf(bytes, payload)) {
        LogManager.instance().log(this, Level.WARNING, "Vector segment ids '%s' fail their checksum: ignoring the segment", idsPath);
        return null;
      }

      if (buffer.getInt() != MAGIC || buffer.getInt() != FORMAT_VERSION)
        return null;
      if (buffer.getInt() != expectedDimensions || buffer.getInt() != expectedSimilarity.ordinal())
        return null;
      final long writtenLength = buffer.getLong();
      if (writtenLength != graphLength) {
        LogManager.instance().log(this, Level.WARNING,
            "Vector segment '%s' is %d bytes long where its ids were written for %d: ignoring the segment", graphPath, graphLength,
            writtenLength);
        return null;
      }
      final int count = buffer.getInt();
      if (count < 0 || (long) count * Integer.BYTES != payload - HEADER_BYTES)
        return null;

      final int[] ids = new int[count];
      buffer.asIntBuffer().get(ids);
      return ids;
    } catch (final Exception e) {
      LogManager.instance().log(this, Level.WARNING, "Could not read the vector segment ids '%s': %s", idsPath, e.getMessage());
      return null;
    }
  }

  /** The CRC32C of the whole file at {@code path}, read in blocks through one reused buffer. */
  static long graphChecksumOf(final Path path) throws IOException {
    GRAPH_CHECKSUM_READS.incrementAndGet();
    final Consumer<Path> hook = onGraphChecksumReadForTest;
    if (hook != null)
      hook.accept(path);
    final CRC32C crc = new CRC32C();
    final ByteBuffer buffer = ByteBuffer.allocate(CHECKSUM_BLOCK);
    try (final FileChannel channel = FileChannel.open(path, StandardOpenOption.READ)) {
      while (channel.read(buffer) >= 0) {
        buffer.flip();
        crc.update(buffer);
        buffer.clear();
      }
    }
    return crc.getValue();
  }

  /**
   * The checksum the ids file of {@code ordinalToVectorId} has for a segment of these dimensions and similarity whose graph file is
   * {@code graphLength} bytes long, without writing it: what the segment list records for it.
   */
  public static long checksumOfIds(final int[] ordinalToVectorId, final int dimensions, final VectorSimilarityFunction similarity,
      final long graphLength) {
    final byte[] bytes = idsBytes(ordinalToVectorId, dimensions, similarity, graphLength);
    return ByteBuffer.wrap(bytes).getLong(bytes.length - Long.BYTES);
  }

  /** The content of an ids file: header, ids, and the checksum of both in the last 8 bytes. */
  private static byte[] idsBytes(final int[] ids, final int dimensions, final VectorSimilarityFunction similarity,
      final long graphLength) {
    final int payload = HEADER_BYTES + ids.length * Integer.BYTES;
    final byte[] bytes = new byte[payload + Long.BYTES];
    final ByteBuffer buffer = ByteBuffer.wrap(bytes);
    buffer.putInt(MAGIC).putInt(FORMAT_VERSION).putInt(dimensions).putInt(similarity.ordinal()).putLong(graphLength)
        .putInt(ids.length);
    buffer.asIntBuffer().put(ids);
    buffer.putLong(payload, LSMVectorIndexOrdinalMapFile.hashOf(bytes, payload));
    return bytes;
  }

  private long writeIdsFile(final int[] ids, final int dimensions, final VectorSimilarityFunction similarity, final long graphLength,
      final Path target) throws IOException {
    final byte[] bytes = idsBytes(ids, dimensions, similarity, graphLength);
    final long checksum = ByteBuffer.wrap(bytes).getLong(bytes.length - Long.BYTES);

    try {
      Files.write(target, bytes);
      FileUtils.syncFile(target.toFile());
    } catch (final IOException | RuntimeException e) {
      Files.deleteIfExists(target);
      throw e;
    }
    return checksum;
  }

  static void moveIntoPlace(final Path from, final Path to) throws IOException {
    try {
      Files.move(from, to, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
    } catch (final AtomicMoveNotSupportedException e) {
      Files.move(from, to, StandardCopyOption.REPLACE_EXISTING);
    }
  }

  private void deleteQuietly(final Path path) {
    try {
      Files.deleteIfExists(path);
    } catch (final IOException e) {
      LogManager.instance().log(this, Level.WARNING, "Could not remove '%s': %s", path, e.getMessage());
    }
  }
}
