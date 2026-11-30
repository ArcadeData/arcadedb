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

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;

import static org.assertj.core.api.Assertions.assertThat;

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
      final java.util.function.IntFunction<VectorFloat<?>> vectorOf) throws Exception {
    try (final GraphSearcher searcher = new GraphSearcher(graph)) {
      final ScoreFunction.ExactScoreFunction exact = node -> SIMILARITY.compare(query, vectorOf.apply(node));
      final SearchResult result = searcher.search(new DefaultSearchScoreProvider(exact, exact), k, Bits.ALL);
      final List<Integer> nodes = new ArrayList<>();
      for (final SearchResult.NodeScore ns : result.getNodes())
        nodes.add(ns.node);
      return nodes;
    }
  }

  /** Writes a small segment and returns its checksum. */
  private long writeSegment(final LSMVectorIndexSegmentFile file, final int count, final long seed) throws Exception {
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
      return file.write(builder.getGraph(), values, ids(count), DIMENSIONS, SIMILARITY);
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
      final long checksum = file.write(graph, values, ids(count), DIMENSIONS, SIMILARITY);

      assertThat(file.graphPath().getFileName().toString()).isEqualTo("idx.3.vecseg");
      assertThat(file.idsPath().getFileName().toString()).isEqualTo("idx.3.vecsegord");

      try (final LSMVectorIndexSegmentFile.Loaded loaded = file.load(DIMENSIONS, SIMILARITY, checksum)) {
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
    final long checksum = writeSegment(file, 100, 1);
    assertThat(file.load(DIMENSIONS, SIMILARITY, checksum + 1)).isNull();
  }

  @Test
  void loadRejectsACorruptedIdsFile() throws Exception {
    final LSMVectorIndexSegmentFile file = new LSMVectorIndexSegmentFile(base(), 1);
    final long checksum = writeSegment(file, 100, 1);
    final byte[] bytes = Files.readAllBytes(file.idsPath());
    bytes[bytes.length / 2] ^= 0x55;
    Files.write(file.idsPath(), bytes);
    assertThat(file.load(DIMENSIONS, SIMILARITY, checksum)).isNull();
  }

  @Test
  void loadRejectsAnotherDimension() throws Exception {
    final LSMVectorIndexSegmentFile file = new LSMVectorIndexSegmentFile(base(), 1);
    final long checksum = writeSegment(file, 100, 1);
    assertThat(file.load(DIMENSIONS + 1, SIMILARITY, checksum)).isNull();
  }

  @Test
  void loadRejectsAnotherSimilarity() throws Exception {
    final LSMVectorIndexSegmentFile file = new LSMVectorIndexSegmentFile(base(), 1);
    final long checksum = writeSegment(file, 100, 1);
    assertThat(file.load(DIMENSIONS, VectorSimilarityFunction.EUCLIDEAN, checksum)).isNull();
  }

  @Test
  void loadReturnsNullWhenIdsFileMissing() throws Exception {
    final LSMVectorIndexSegmentFile file = new LSMVectorIndexSegmentFile(base(), 1);
    final long checksum = writeSegment(file, 100, 1);
    Files.delete(file.idsPath());
    assertThat(file.load(DIMENSIONS, SIMILARITY, checksum)).isNull();
  }

  @Test
  void writeIdsRewritesOnlyTheIds() throws Exception {
    final LSMVectorIndexSegmentFile file = new LSMVectorIndexSegmentFile(base(), 1);
    final long checksum = writeSegment(file, 100, 1);
    final byte[] graphBefore = Files.readAllBytes(file.graphPath());

    final int[] rewritten = ids(100);
    rewritten[5] = -1;
    rewritten[6] = -1;
    final long newChecksum = file.writeIds(rewritten);

    assertThat(Files.readAllBytes(file.graphPath())).isEqualTo(graphBefore);
    assertThat(file.load(DIMENSIONS, SIMILARITY, checksum)).isNull();
    try (final LSMVectorIndexSegmentFile.Loaded loaded = file.load(DIMENSIONS, SIMILARITY, newChecksum)) {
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
        new LSMVectorIndexSegmentList.Entry(2, 100, 0, 198, 123456789012345L),
        new LSMVectorIndexSegmentList.Entry(4, 7, 3, 9, -42L)));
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
}
