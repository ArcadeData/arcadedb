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
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.EnumMap;
import java.util.Map;
import java.util.function.IntFunction;
import java.util.logging.Level;

/**
 * One delta segment of an LSM vector index: a small immutable JVector graph with its vectors inline ({@code .vecseg}) and
 * the ordinal to vector id array that says what each ordinal means ({@code .vecsegord}).
 * <p>
 * Both are plain files written to a temporary name and renamed into place, never registered page components, so they are
 * node-local like {@code .vecordmap} (see {@code NodeLocalFiles}). The ids file is written last: a crash between the two
 * renames leaves a graph without ids, which {@link #load} reads as "no segment".
 * <p>
 * {@code .vecsegord} layout (big-endian): magic, format version, dimensions, similarity ordinal, count, then {@code count}
 * ints, then an FNV-1a checksum of everything before it. The ids are plain ints and are not required to be ascending: a
 * negative id marks an ordinal that compaction found dead.
 */
public class LSMVectorIndexSegmentFile {
  public static final String GRAPH_EXT = "vecseg";
  public static final String IDS_EXT   = "vecsegord";

  static final         int  MAGIC          = 0x56534547; // "VSEG"
  static final         int  FORMAT_VERSION = 1;
  private static final int  HEADER_BYTES   = 5 * Integer.BYTES;

  private final Path graphPath;
  private final Path idsPath;

  /**
   * @param indexBasePath the base the {@code .vecordmap} and {@code .vecpq} files of the index derive from
   * @param number        the segment number, unique within the index
   */
  public LSMVectorIndexSegmentFile(final String indexBasePath, final int number) {
    this.graphPath = Path.of(indexBasePath + "." + number + "." + GRAPH_EXT);
    this.idsPath = Path.of(indexBasePath + "." + number + "." + IDS_EXT);
  }

  /**
   * An opened segment. Closing it releases the graph and its file handle.
   */
  public record Loaded(OnDiskGraphIndex graph, ReaderSupplier reader, int[] ordinalToVectorId) implements AutoCloseable {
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
   * Writes the graph with its vectors inline, then the ids.
   *
   * @return the checksum of the ids file, to be recorded in the segment list
   */
  public long write(final ImmutableGraphIndex graph, final RandomAccessVectorValues vectors, final int[] ordinalToVectorId,
      final int dimensions, final VectorSimilarityFunction similarity) throws IOException {
    final Path parent = graphPath.getParent();
    if (parent != null)
      Files.createDirectories(parent);

    final Path graphTmp = tmpOf(graphPath);
    try {
      try (final OnDiskGraphIndexWriter writer = new OnDiskGraphIndexWriter.Builder(graph, graphTmp).with(
          new InlineVectors(dimensions)).build()) {
        final Map<FeatureId, IntFunction<Feature.State>> states = new EnumMap<>(FeatureId.class);
        states.put(FeatureId.INLINE_VECTORS, ordinal -> {
          final VectorFloat<?> vector = vectors.getVector(ordinal);
          return new InlineVectors.State(vector);
        });
        writer.write(states);
      }
      moveIntoPlace(graphTmp, graphPath);
    } catch (final IOException | RuntimeException e) {
      Files.deleteIfExists(graphTmp);
      throw e;
    }
    return writeIdsFile(ordinalToVectorId, dimensions, similarity);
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
    return writeIdsFile(ordinalToVectorId, dimensions, VectorSimilarityFunction.values()[similarityOrdinal]);
  }

  /**
   * @return the opened segment, or {@code null} when a file is missing or unreadable, the header does not describe an
   * index of the expected dimensions and similarity, or the checksum is not the expected one
   */
  public Loaded load(final int expectedDimensions, final VectorSimilarityFunction expectedSimilarity, final long expectedChecksum) {
    if (!Files.exists(graphPath) || !Files.exists(idsPath))
      return null;

    final int[] ids = readIds(expectedDimensions, expectedSimilarity, expectedChecksum);
    if (ids == null)
      return null;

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
      return new Loaded(graph, reader, ids);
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

  /** Removes both files, quietly. */
  public void delete() {
    deleteQuietly(graphPath);
    deleteQuietly(idsPath);
    deleteQuietly(tmpOf(graphPath));
    deleteQuietly(tmpOf(idsPath));
  }

  private int[] readIds(final int expectedDimensions, final VectorSimilarityFunction expectedSimilarity, final long expectedChecksum) {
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

  private long writeIdsFile(final int[] ids, final int dimensions, final VectorSimilarityFunction similarity) throws IOException {
    final int payload = HEADER_BYTES + ids.length * Integer.BYTES;
    final byte[] bytes = new byte[payload + Long.BYTES];
    final ByteBuffer buffer = ByteBuffer.wrap(bytes);
    buffer.putInt(MAGIC).putInt(FORMAT_VERSION).putInt(dimensions).putInt(similarity.ordinal()).putInt(ids.length);
    buffer.asIntBuffer().put(ids);
    final long checksum = LSMVectorIndexOrdinalMapFile.hashOf(bytes, payload);
    buffer.putLong(payload, checksum);

    final Path tmp = tmpOf(idsPath);
    try {
      Files.write(tmp, bytes);
      moveIntoPlace(tmp, idsPath);
    } catch (final IOException | RuntimeException e) {
      Files.deleteIfExists(tmp);
      throw e;
    }
    return checksum;
  }

  private static Path tmpOf(final Path path) {
    return path.resolveSibling(path.getFileName() + ".tmp");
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
