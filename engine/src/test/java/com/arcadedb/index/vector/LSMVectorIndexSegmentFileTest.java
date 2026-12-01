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

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.utility.FileUtils;
import io.github.jbellis.jvector.graph.GraphIndexBuilder;
import io.github.jbellis.jvector.graph.GraphSearcher;
import io.github.jbellis.jvector.graph.ImmutableGraphIndex;
import io.github.jbellis.jvector.graph.SearchResult;
import io.github.jbellis.jvector.graph.similarity.BuildScoreProvider;
import io.github.jbellis.jvector.graph.similarity.DefaultSearchScoreProvider;
import io.github.jbellis.jvector.graph.similarity.ScoreFunction;
import io.github.jbellis.jvector.util.Bits;
import io.github.jbellis.jvector.vector.VectorSimilarityFunction;
import io.github.jbellis.jvector.vector.VectorizationProvider;
import io.github.jbellis.jvector.vector.types.VectorFloat;
import io.github.jbellis.jvector.vector.types.VectorTypeSupport;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.IntFunction;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

class LSMVectorIndexSegmentFileTest {
  private static final VectorTypeSupport          VTS        = VectorizationProvider.getInstance().getVectorTypeSupport();
  private static final int                        DIMENSIONS = 32;
  private static final VectorSimilarityFunction   SIMILARITY = VectorSimilarityFunction.COSINE;

  @TempDir
  Path dir;

  private final List<VectorFloat<?>> vectors = new ArrayList<>();

  private String base() {
    return dir.resolve("idx").toString();
  }

  private VectorFloat<?> randomVector(final Random rng) {
    final float[] v = new float[DIMENSIONS];
    for (int i = 0; i < DIMENSIONS; i++)
      v[i] = rng.nextFloat() - 0.5f;
    return VTS.createFloatVector(v);
  }

  private int[] ids(final int count) {
    final int[] ids = new int[count];
    for (int i = 0; i < count; i++)
      ids[i] = i * 2;
    return ids;
  }

  private static List<Integer> top(final ImmutableGraphIndex graph, final VectorFloat<?> query, final int k,
      final IntFunction<VectorFloat<?>> vectorOf) throws Exception {
    try (final GraphSearcher searcher = new GraphSearcher(graph)) {
      final ScoreFunction.ExactScoreFunction exact = node -> SIMILARITY.compare(query, vectorOf.apply(node));
      final SearchResult result = searcher.search(new DefaultSearchScoreProvider(exact, exact), k, Bits.ALL);
      final List<Integer> nodes = new ArrayList<>();
      for (final SearchResult.NodeScore ns : result.getNodes())
        nodes.add(ns.node);
      return nodes;
    }
  }

  /** Writes a small segment and returns its checksums. */
  private LSMVectorIndexSegmentFile.Written writeSegment(final LSMVectorIndexSegmentFile file, final int count, final long seed) throws Exception {
    return writeSegment(file, count, seed, false);
  }

  /** Writes a small segment, under the writer's staging names only when {@code staged}, and returns its checksums. */
  private LSMVectorIndexSegmentFile.Written writeSegment(final LSMVectorIndexSegmentFile file, final int count, final long seed, final boolean staged)
      throws Exception {
    final Random rng = new Random(seed);
    final JVectorIncrementalBuildTest.InMemoryVectorValues values = new JVectorIncrementalBuildTest.InMemoryVectorValues(DIMENSIONS);
    vectors.clear();
    for (int i = 0; i < count; i++) {
      final VectorFloat<?> v = randomVector(rng);
      vectors.add(v);
      values.addVector(i, v);
    }
    try (final GraphIndexBuilder builder = new GraphIndexBuilder(BuildScoreProvider.randomAccessScoreProvider(values, SIMILARITY),
        DIMENSIONS, 16, 100, 1.2f, 1.2f, false, true)) {
      for (int i = 0; i < count; i++)
        builder.addGraphNode(i, vectors.get(i));
      builder.cleanup();
      return staged ?
          file.writeStaged(builder.getGraph(), values, ids(count), DIMENSIONS, SIMILARITY) :
          file.write(builder.getGraph(), values, ids(count), DIMENSIONS, SIMILARITY);
    }
  }

  /**
   * Two writers of the same segment number (an index and its schema-reload successor, say): the one that is discarded removes
   * only its own staged files, never what the other one published under the final names.
   */
  @Test
  void aDiscardedWriterLeavesTheOtherWritersPublishedFilesIntact() throws Exception {
    final LSMVectorIndexSegmentFile discarded = new LSMVectorIndexSegmentFile(base(), 5);
    final LSMVectorIndexSegmentFile published = new LSMVectorIndexSegmentFile(base(), 5);

    writeSegment(discarded, 100, 1, true);
    final LSMVectorIndexSegmentFile.Written checksum = writeSegment(published, 120, 2, true);
    published.publishStaged();
    discarded.discardStaged();

    try (final var listing = Files.list(dir)) {
      assertThat(listing.map(p -> p.getFileName().toString()).sorted().toList()).containsExactly("idx.5.vecseg", "idx.5.vecsegord");
    }
    try (final LSMVectorIndexSegmentFile.Loaded loaded = published.load(DIMENSIONS, SIMILARITY, checksum.ids(), checksum.graph())) {
      assertThat(loaded).isNotNull();
      assertThat(loaded.ordinalToVectorId()).isEqualTo(ids(120));
    }
  }

  @Test
  void writeThenLoadSearchesLikeTheInMemoryGraph() throws Exception {
    final int count = 2000;
    final Random rng = new Random(7);
    final JVectorIncrementalBuildTest.InMemoryVectorValues values = new JVectorIncrementalBuildTest.InMemoryVectorValues(DIMENSIONS);
    for (int i = 0; i < count; i++) {
      final VectorFloat<?> v = randomVector(rng);
      vectors.add(v);
      values.addVector(i, v);
    }
    final LSMVectorIndexSegmentFile file = new LSMVectorIndexSegmentFile(base(), 3);
    try (final GraphIndexBuilder builder = new GraphIndexBuilder(BuildScoreProvider.randomAccessScoreProvider(values, SIMILARITY),
        DIMENSIONS, 16, 100, 1.2f, 1.2f, false, true)) {
      for (int i = 0; i < count; i++)
        builder.addGraphNode(i, vectors.get(i));
      builder.cleanup();
      final ImmutableGraphIndex graph = builder.getGraph();
      final LSMVectorIndexSegmentFile.Written checksum = file.write(graph, values, ids(count), DIMENSIONS, SIMILARITY);

      assertThat(file.graphPath().getFileName().toString()).isEqualTo("idx.3.vecseg");
      assertThat(file.idsPath().getFileName().toString()).isEqualTo("idx.3.vecsegord");

      try (final LSMVectorIndexSegmentFile.Loaded loaded = file.load(DIMENSIONS, SIMILARITY, checksum.ids(), checksum.graph())) {
        assertThat(loaded).isNotNull();
        assertThat(loaded.ordinalToVectorId()).isEqualTo(ids(count));
        for (int q = 0; q < 20; q++) {
          final VectorFloat<?> query = randomVector(rng);
          assertThat(top(loaded.graph(), query, 10, vectors::get)).isEqualTo(top(graph, query, 10, vectors::get));
        }
      }
    }
  }

  @Test
  void loadRejectsAChecksumMismatch() throws Exception {
    final LSMVectorIndexSegmentFile file = new LSMVectorIndexSegmentFile(base(), 1);
    final LSMVectorIndexSegmentFile.Written checksum = writeSegment(file, 100, 1);
    assertThat(file.load(DIMENSIONS, SIMILARITY, checksum.ids() + 1, checksum.graph())).isNull();
  }

  @Test
  void loadRejectsACorruptedIdsFile() throws Exception {
    final LSMVectorIndexSegmentFile file = new LSMVectorIndexSegmentFile(base(), 1);
    final LSMVectorIndexSegmentFile.Written checksum = writeSegment(file, 100, 1);
    final byte[] bytes = Files.readAllBytes(file.idsPath());
    bytes[bytes.length / 2] ^= 0x55;
    Files.write(file.idsPath(), bytes);
    assertThat(file.load(DIMENSIONS, SIMILARITY, checksum.ids(), checksum.graph())).isNull();
  }

  @Test
  void loadRejectsAnotherDimension() throws Exception {
    final LSMVectorIndexSegmentFile file = new LSMVectorIndexSegmentFile(base(), 1);
    final LSMVectorIndexSegmentFile.Written checksum = writeSegment(file, 100, 1);
    assertThat(file.load(DIMENSIONS + 1, SIMILARITY, checksum.ids(), checksum.graph())).isNull();
  }

  @Test
  void loadRejectsAnotherSimilarity() throws Exception {
    final LSMVectorIndexSegmentFile file = new LSMVectorIndexSegmentFile(base(), 1);
    final LSMVectorIndexSegmentFile.Written checksum = writeSegment(file, 100, 1);
    assertThat(file.load(DIMENSIONS, VectorSimilarityFunction.EUCLIDEAN, checksum.ids(), checksum.graph())).isNull();
  }

  @Test
  void loadReturnsNullWhenIdsFileMissing() throws Exception {
    final LSMVectorIndexSegmentFile file = new LSMVectorIndexSegmentFile(base(), 1);
    final LSMVectorIndexSegmentFile.Written checksum = writeSegment(file, 100, 1);
    Files.delete(file.idsPath());
    assertThat(file.load(DIMENSIONS, SIMILARITY, checksum.ids(), checksum.graph())).isNull();
  }

  @Test
  void writeIdsRewritesOnlyTheIds() throws Exception {
    final LSMVectorIndexSegmentFile file = new LSMVectorIndexSegmentFile(base(), 1);
    final LSMVectorIndexSegmentFile.Written checksum = writeSegment(file, 100, 1);
    final byte[] graphBefore = Files.readAllBytes(file.graphPath());

    final int[] rewritten = ids(100);
    rewritten[5] = -1;
    rewritten[6] = -1;
    final long newChecksum = file.writeIds(rewritten);

    assertThat(Files.readAllBytes(file.graphPath())).isEqualTo(graphBefore);
    assertThat(file.load(DIMENSIONS, SIMILARITY, checksum.ids(), checksum.graph())).isNull();
    try (final LSMVectorIndexSegmentFile.Loaded loaded = file.load(DIMENSIONS, SIMILARITY, newChecksum, checksum.graph())) {
      assertThat(loaded).isNotNull();
      assertThat(loaded.ordinalToVectorId()).isEqualTo(rewritten);
    }
  }

  @Test
  void deleteRemovesBothFiles() throws Exception {
    final LSMVectorIndexSegmentFile file = new LSMVectorIndexSegmentFile(base(), 1);
    writeSegment(file, 50, 1);
    file.delete();
    assertThat(file.graphPath()).doesNotExist();
    assertThat(file.idsPath()).doesNotExist();
    file.delete();
  }

  @Test
  void segmentListRoundTrips() {
    final LSMVectorIndexSegmentList list = new LSMVectorIndexSegmentList(base());
    final LSMVectorIndexSegmentList.Content content = new LSMVectorIndexSegmentList.Content(5, List.of(
        new LSMVectorIndexSegmentList.Entry(2, 100, 0, 198, 123456789012345L, 987654321L),
        new LSMVectorIndexSegmentList.Entry(4, 7, 3, 9, -42L, 4294967295L)), 12);
    list.write(content);
    assertThat(dir.resolve("idx.vecsegs")).exists();
    assertThat(list.read()).isEqualTo(content);
    list.delete();
    assertThat(list.read()).isNull();
  }

  @Test
  void segmentListAbsentReadsNull() {
    assertThat(new LSMVectorIndexSegmentList(base()).read()).isNull();
  }

  @Test
  void segmentListUnreadableReadsNull() throws Exception {
    Files.writeString(dir.resolve("idx.vecsegs"), "not json");
    assertThat(new LSMVectorIndexSegmentList(base()).read()).isNull();
  }

  /** A graph file cut short (a torn write, a full disk) is dropped at load rather than read past its end by a search. */
  @Test
  void loadRejectsATruncatedGraphFile() throws Exception {
    final LSMVectorIndexSegmentFile file = new LSMVectorIndexSegmentFile(base(), 1);
    final LSMVectorIndexSegmentFile.Written checksum = writeSegment(file, 200, 1);
    final long length = Files.size(file.graphPath());
    try (final FileChannel channel = FileChannel.open(file.graphPath(), StandardOpenOption.WRITE)) {
      channel.truncate(length - 64);
    }
    assertThat(file.load(DIMENSIONS, SIMILARITY, checksum.ids(), checksum.graph())).as("segment whose graph file lost its tail").isNull();
  }

  /** A graph file longer than the one the ids file was written for is not the segment's graph either. */
  @Test
  void loadRejectsAGraphFileOfAnotherLength() throws Exception {
    final LSMVectorIndexSegmentFile file = new LSMVectorIndexSegmentFile(base(), 1);
    final LSMVectorIndexSegmentFile.Written checksum = writeSegment(file, 200, 1);
    Files.write(file.graphPath(), new byte[64], StandardOpenOption.APPEND);
    assertThat(file.load(DIMENSIONS, SIMILARITY, checksum.ids(), checksum.graph())).as("segment whose graph file grew").isNull();
  }

  /**
   * A graph file that lost a stretch of its body but kept its header and its footer (a partially persisted write): JVector's own
   * footer check cannot tell, the length recorded in the ids file can.
   */
  @Test
  void loadRejectsAGraphFileMissingPartOfItsBody() throws Exception {
    final LSMVectorIndexSegmentFile file = new LSMVectorIndexSegmentFile(base(), 1);
    final LSMVectorIndexSegmentFile.Written checksum = writeSegment(file, 200, 1);
    final byte[] bytes = Files.readAllBytes(file.graphPath());
    final int cut = bytes.length / 2;
    final byte[] shorter = new byte[bytes.length - 4096];
    System.arraycopy(bytes, 0, shorter, 0, cut);
    System.arraycopy(bytes, cut + 4096, shorter, cut, bytes.length - cut - 4096);
    Files.write(file.graphPath(), shorter);
    assertThat(file.load(DIMENSIONS, SIMILARITY, checksum.ids(), checksum.graph())).as("segment whose graph file lost part of its body").isNull();
  }

  /**
   * A graph file whose body changed at the same length (a flipped bit): the length recorded in the ids file cannot tell, the
   * checksum of the graph file can, and the segment is not served.
   */
  @Test
  void loadRejectsAGraphFileWhoseBodyChangedAtTheSameLength() throws Exception {
    final LSMVectorIndexSegmentFile file = new LSMVectorIndexSegmentFile(base(), 1);
    final LSMVectorIndexSegmentFile.Written checksum = writeSegment(file, 200, 1);
    assertThat(checksum.graph()).as("the checksum of the graph file as written").isEqualTo(
        LSMVectorIndexSegmentFile.graphChecksumOf(file.graphPath()));
    final byte[] bytes = Files.readAllBytes(file.graphPath());
    bytes[bytes.length / 2] ^= 0x01;
    Files.write(file.graphPath(), bytes);
    assertThat(file.load(DIMENSIONS, SIMILARITY, checksum.ids(), checksum.graph())).as("segment whose graph body changed").isNull();
  }

  /** A list written by an earlier format (no graph checksum) reads as absent: its segments are not served unchecked. */
  @Test
  void aSegmentListOfTheEarlierFormatReadsNull() throws Exception {
    Files.writeString(dir.resolve("idx.vecsegs"), "{\"version\":1,\"nextNumber\":3,\"dataFileId\":4,\"segments\":[{\"number\":1,"
        + "\"count\":10,\"minId\":0,\"maxId\":9,\"checksum\":7}]}");
    assertThat(new LSMVectorIndexSegmentList(base()).read()).isNull();
  }

  /**
   * Both staged files are forced before they are renamed into place: the rename alone makes a name durable whose content may never
   * have reached the disk.
   */
  @Test
  void stagedFilesAreForcedBeforeTheyArePublished() throws Exception {
    final Set<String> synced = ConcurrentHashMap.newKeySet();
    // The unit-test lanes turn fsync off (arcadedb.fileSync), and with it every flush this test counts. Restored to the lane's value,
    // not reset(): the declared default is on, and every later test of the JVM would then pay an fsync per flush
    final boolean fileSync = GlobalConfiguration.FILE_SYNC.getValueAsBoolean();
    GlobalConfiguration.FILE_SYNC.setValue(true);
    FileUtils.TEST_FILE_SYNC_HOOK = path -> {
      if (path.toAbsolutePath().startsWith(dir.toAbsolutePath()))
        synced.add(path.getFileName().toString());
    };
    try {
      writeSegment(new LSMVectorIndexSegmentFile(base(), 4), 100, 1);
      new LSMVectorIndexSegmentList(base()).write(new LSMVectorIndexSegmentList.Content(5, List.of(), 1));
    } finally {
      FileUtils.TEST_FILE_SYNC_HOOK = null;
      GlobalConfiguration.FILE_SYNC.setValue(fileSync);
    }
    assertThat(synced).as("files forced").anyMatch(name -> name.startsWith("idx.4.vecseg.") && name.endsWith(".tmp"))
        .anyMatch(name -> name.startsWith("idx.4.vecsegord.") && name.endsWith(".tmp")).contains("idx.vecsegs");
  }

  /** The ids file of a segment names a similarity this JVM does not know: rewriting it fails as an I/O error, not out of bounds. */
  @Test
  void writeIdsRefusesAnUnknownSimilarity() throws Exception {
    final LSMVectorIndexSegmentFile file = new LSMVectorIndexSegmentFile(base(), 1);
    writeSegment(file, 50, 1);
    final byte[] bytes = Files.readAllBytes(file.idsPath());
    ByteBuffer.wrap(bytes).putInt(3 * Integer.BYTES, 99);
    Files.write(file.idsPath(), bytes);
    assertThat(catchThrowable(() -> file.writeIds(ids(50)))).as("rewrite of an ids file with an unknown similarity")
        .isInstanceOf(IOException.class);
  }

  /**
   * Two lists of one base written at once (an index and its schema-reload successor) never share a staging file: a leftover under
   * the old fixed staging name does not stand in the way of a write.
   */
  @Test
  void segmentListWritesThroughAStagingNameOfItsOwn() throws Exception {
    Files.createDirectory(dir.resolve("idx.vecsegs.tmp"));
    final LSMVectorIndexSegmentList list = new LSMVectorIndexSegmentList(base());
    final LSMVectorIndexSegmentList.Content content = new LSMVectorIndexSegmentList.Content(3, List.of(
        new LSMVectorIndexSegmentList.Entry(2, 10, 0, 18, 7L, 8L)), 4);
    assertThat(catchThrowable(() -> list.write(content))).as("write next to a stray fixed staging name").isNull();
    assertThat(list.read()).isEqualTo(content);
  }

  /** A list written by a newer format reads as absent, and the open sweep deletes none of the files it may name. */
  @Test
  void segmentListOfAnUnknownVersionReadsAsAbsentAndSweepsNothing() throws Exception {
    writeSegment(new LSMVectorIndexSegmentFile(base(), 3), 50, 1);
    Files.writeString(dir.resolve("idx.vecsegs"),
        "{\"version\":" + (LSMVectorIndexSegmentList.VERSION + 1)
            + ",\"nextNumber\":4,\"dataFileId\":1,\"segments\":[],\"segmentsV3\":[{\"number\":3}]}");
    assertThat(new LSMVectorIndexSegmentList(base()).read()).as("list of a newer format").isNull();
    assertThat(LSMVectorIndexSegments.sweepOrphanFiles(base())).as("files the sweep deleted").isZero();
    assertThat(dir.resolve("idx.3.vecseg")).exists();
    assertThat(dir.resolve("idx.3.vecsegord")).exists();
  }
}
