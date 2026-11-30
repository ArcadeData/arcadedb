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

import com.arcadedb.database.RID;
import io.github.jbellis.jvector.graph.GraphIndexBuilder;
import io.github.jbellis.jvector.graph.similarity.BuildScoreProvider;
import io.github.jbellis.jvector.vector.VectorSimilarityFunction;
import io.github.jbellis.jvector.vector.VectorizationProvider;
import io.github.jbellis.jvector.vector.types.VectorFloat;
import io.github.jbellis.jvector.vector.types.VectorTypeSupport;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.function.IntPredicate;

import static org.assertj.core.api.Assertions.assertThat;

class LSMVectorIndexSegmentsTest {
  private static final VectorTypeSupport        VTS        = VectorizationProvider.getInstance().getVectorTypeSupport();
  private static final int                      DIMENSIONS = 32;
  private static final int                      PER_SEG    = 1000;
  private static final VectorSimilarityFunction SIMILARITY = VectorSimilarityFunction.COSINE;

  @TempDir
  Path dir;

  private final Map<Integer, VectorFloat<?>>              byId     = new HashMap<>();
  private final List<LSMVectorIndexSegments.Segment>      opened   = new ArrayList<>();

  @AfterEach
  void closeAll() throws Exception {
    for (final LSMVectorIndexSegments.Segment s : opened)
      s.close();
  }

  private VectorFloat<?> randomVector(final Random rng) {
    final float[] v = new float[DIMENSIONS];
    for (int i = 0; i < DIMENSIONS; i++)
      v[i] = rng.nextFloat() - 0.5f;
    return VTS.createFloatVector(v);
  }

  /** Builds a segment whose ordinal i carries vector id firstId + i. */
  private LSMVectorIndexSegments.Segment segment(final int number, final int firstId, final long seed) throws Exception {
    final Random rng = new Random(seed);
    final JVectorIncrementalBuildTest.InMemoryVectorValues values = new JVectorIncrementalBuildTest.InMemoryVectorValues(DIMENSIONS);
    final int[] ids = new int[PER_SEG];
    final List<VectorFloat<?>> vectors = new ArrayList<>();
    for (int i = 0; i < PER_SEG; i++) {
      final VectorFloat<?> v = randomVector(rng);
      vectors.add(v);
      values.addVector(i, v);
      ids[i] = firstId + i;
      byId.put(ids[i], v);
    }
    final LSMVectorIndexSegmentFile file = new LSMVectorIndexSegmentFile(dir.resolve("idx").toString(), number);
    final long checksum;
    try (final GraphIndexBuilder builder = new GraphIndexBuilder(BuildScoreProvider.randomAccessScoreProvider(values, SIMILARITY),
        DIMENSIONS, 16, 100, 1.2f, 1.2f, false, true)) {
      for (int i = 0; i < PER_SEG; i++)
        builder.addGraphNode(i, vectors.get(i));
      builder.cleanup();
      checksum = file.write(builder.getGraph(), values, ids, DIMENSIONS, SIMILARITY);
    }
    final LSMVectorIndexSegmentFile.Loaded loaded = file.load(DIMENSIONS, SIMILARITY, checksum);
    assertThat(loaded).isNotNull();
    final LSMVectorIndexSegments.Segment segment = new LSMVectorIndexSegments.Segment(
        new LSMVectorIndexSegmentList.Entry(number, PER_SEG, firstId, firstId + PER_SEG - 1, checksum), loaded);
    opened.add(segment);
    return segment;
  }

  private static RID ridOf(final int id) {
    return new RID(1, id);
  }

  private List<Integer> bruteForce(final VectorFloat<?> query, final int k) {
    final List<Integer> all = new ArrayList<>(byId.keySet());
    all.sort(Comparator.comparingDouble((Integer id) -> SIMILARITY.compare(query, byId.get(id))).reversed());
    return all.subList(0, k);
  }

  private List<Integer> run(final LSMVectorIndexSegments segments, final VectorFloat<?> query, final int k,
      final IntPredicate live, final IntPredicate covered, final Set<RID> allowed) {
    final List<Integer> hits = new ArrayList<>();
    final Map<Integer, Float> scores = new HashMap<>();
    segments.search(segments.snapshot(), query, SIMILARITY, k, 4 * k, live, covered, allowed, LSMVectorIndexSegmentsTest::ridOf,
        (id, rid, score) -> {
          assertThat(rid).isEqualTo(ridOf(id));
          hits.add(id);
          scores.put(id, score);
        });
    hits.sort(Comparator.comparingDouble((Integer id) -> scores.get(id)).reversed());
    return hits;
  }

  // The graph search is approximate: asserts recall@10 >= 0.95 against brute force, not exact equality.
  @Test
  void searchReturnsTheExactTopKAcrossTwoSegments() throws Exception {
    final LSMVectorIndexSegments segments = new LSMVectorIndexSegments();
    segments.publish(new LSMVectorIndexSegments.Segment[] { segment(1, 0, 1), segment(2, 10_000, 2) });
    assertThat(segments.count()).isEqualTo(2);
    assertThat(segments.vectors()).isEqualTo(2L * PER_SEG);

    final Random rng = new Random(99);
    int found = 0;
    final int queries = 20;
    for (int q = 0; q < queries; q++) {
      final VectorFloat<?> query = randomVector(rng);
      final Set<Integer> expected = new HashSet<>(bruteForce(query, 10));
      final List<Integer> actual = run(segments, query, 10, id -> true, id -> false, null);
      // each segment returns its own k, the merged top 10 is the best 10 of them
      for (final Integer id : actual.subList(0, 10))
        if (expected.contains(id))
          found++;
    }
    assertThat(found / (double) (queries * 10)).isGreaterThanOrEqualTo(0.95);
  }

  @Test
  void coveredAndDeadIdsAreSkipped() throws Exception {
    final LSMVectorIndexSegments segments = new LSMVectorIndexSegments();
    segments.publish(new LSMVectorIndexSegments.Segment[] { segment(1, 0, 1) });
    final VectorFloat<?> query = byId.get(500);

    assertThat(run(segments, query, 5, id -> true, id -> false, null)).contains(500);
    assertThat(run(segments, query, 5, id -> id != 500, id -> false, null)).doesNotContain(500);
    assertThat(run(segments, query, 5, id -> true, id -> id == 500, null)).doesNotContain(500);
    assertThat(run(segments, query, 5, id -> id % 2 == 0, id -> false, null)).allMatch(id -> id % 2 == 0).isNotEmpty();
  }

  // The tombstoned Segment shares the graph and reader of the original; only the original is closed in teardown, so nothing closes twice.
  @Test
  void negativeIdsAreTombstonesAndNeverReachTheLivenessCheck() throws Exception {
    final LSMVectorIndexSegments.Segment seg = segment(1, 0, 1);
    final int[] ids = seg.loaded.ordinalToVectorId().clone();
    ids[500] = -1;
    final LSMVectorIndexSegments segments = new LSMVectorIndexSegments();
    final LSMVectorIndexSegments.Segment tombstoned = new LSMVectorIndexSegments.Segment(seg.entry,
        new LSMVectorIndexSegmentFile.Loaded(seg.loaded.graph(), seg.loaded.reader(), ids));
    segments.publish(new LSMVectorIndexSegments.Segment[] { tombstoned });

    final List<Integer> hits = run(segments, byId.get(500), 5, id -> {
      assertThat(id).isGreaterThanOrEqualTo(0);
      return true;
    }, id -> false, null);
    assertThat(hits).doesNotContain(500).isNotEmpty();
  }

  @Test
  void allowListFiltersByRid() throws Exception {
    final LSMVectorIndexSegments segments = new LSMVectorIndexSegments();
    segments.publish(new LSMVectorIndexSegments.Segment[] { segment(1, 0, 1) });
    final Set<RID> allowed = new HashSet<>();
    for (int id = 100; id < 110; id++)
      allowed.add(ridOf(id));

    final List<Integer> hits = run(segments, byId.get(500), 10, id -> true, id -> false, allowed);
    assertThat(hits).isNotEmpty().allMatch(id -> id >= 100 && id < 110);
  }

  @Test
  void publishReplacesTheArrayAndClosesNothingStillSearched() throws Exception {
    final LSMVectorIndexSegments segments = new LSMVectorIndexSegments();
    segments.publish(new LSMVectorIndexSegments.Segment[] { segment(1, 0, 1) });
    final LSMVectorIndexSegments.Segment[] before = segments.snapshot();

    segments.publish(new LSMVectorIndexSegments.Segment[] { segment(2, 10_000, 2) });

    assertThat(segments.snapshot()).isNotSameAs(before);
    assertThat(segments.count()).isEqualTo(1);
    final List<Integer> hits = new ArrayList<>();
    segments.search(before, byId.get(10), SIMILARITY, 5, 20, id -> true, id -> false, null, LSMVectorIndexSegmentsTest::ridOf,
        (id, rid, score) -> hits.add(id));
    assertThat(hits).contains(10);
  }

  @Test
  void closeIsIdempotent() throws Exception {
    final LSMVectorIndexSegments.Segment seg = segment(1, 0, 1);
    seg.close();
    seg.close();
  }
}
