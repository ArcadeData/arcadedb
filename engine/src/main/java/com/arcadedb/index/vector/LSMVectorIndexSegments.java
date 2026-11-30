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
import io.github.jbellis.jvector.graph.GraphSearcher;
import io.github.jbellis.jvector.graph.SearchResult;
import io.github.jbellis.jvector.graph.disk.OnDiskGraphIndex;
import io.github.jbellis.jvector.graph.similarity.DefaultSearchScoreProvider;
import io.github.jbellis.jvector.util.Bits;
import io.github.jbellis.jvector.vector.VectorSimilarityFunction;
import io.github.jbellis.jvector.vector.types.VectorFloat;

import java.io.IOException;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.IntFunction;
import java.util.function.IntPredicate;

/**
 * The published set of delta segments of an LSM vector index and the search over them.
 * <p>
 * The set is an immutable array replaced wholesale (under the index write lock, by the caller). A reader takes a
 * {@link #snapshot()} and searches it; replacing the array never closes anything, so a snapshot taken before a
 * {@link #publish} stays searchable. Closing a replaced segment is up to the caller, after the publish.
 */
final class LSMVectorIndexSegments {
  private static final Segment[] NONE = new Segment[0];

  /** Searchers kept idle per segment. */
  private static final int POOL_SIZE = 4;

  /** The beam is this many times k: a beam of k alone gave ~0.81 recall@10 on 32-dimensional uniform random data. */
  private static final int BEAM_FACTOR = 4;

  /** A segment is immutable, so the searcher pool epoch never moves. */
  private static final long EPOCH = 0L;

  /**
   * One opened segment: its list entry, the loaded graph with its ids and a searcher pool of its own.
   */
  static final class Segment implements AutoCloseable {
    final LSMVectorIndexSegmentList.Entry      entry;
    final LSMVectorIndexSegmentFile.Loaded     loaded;
    final GraphSearcherPool                    pool = new GraphSearcherPool(POOL_SIZE);
    private final AtomicBoolean                closed = new AtomicBoolean();

    Segment(final LSMVectorIndexSegmentList.Entry entry, final LSMVectorIndexSegmentFile.Loaded loaded) {
      this.entry = entry;
      this.loaded = loaded;
    }

    @Override
    public void close() throws IOException {
      if (closed.compareAndSet(false, true)) {
        pool.clear();
        loaded.close();
      }
    }
  }

  @FunctionalInterface
  interface SegmentHitConsumer {
    void accept(int vectorId, RID rid, float score);
  }

  private volatile Segment[] published = NONE;

  Segment[] snapshot() {
    return published;
  }

  void publish(final Segment[] next) {
    published = next;
  }

  int count() {
    return published.length;
  }

  long vectors() {
    long total = 0;
    for (final Segment segment : published)
      total += segment.entry.count();
    return total;
  }

  /**
   * Searches every segment of {@code segments} for the {@code k} nearest vectors to {@code query}. An ordinal is accepted only when its
   * id is not negative (a compaction tombstone), live, not covered by the main graph, and its RID is allowed ({@code null} = all). Hits are
   * scored with the exact vectors stored inline in the segment graph.
   */
  void search(final Segment[] segments, final VectorFloat<?> query, final VectorSimilarityFunction similarity, final int k,
      final IntPredicate liveVectorId, final IntPredicate coveredByMain, final Set<RID> allowedRIDs,
      final IntFunction<RID> ridOfVectorId, final SegmentHitConsumer out) {
    for (final Segment segment : segments) {
      final int[] ids = segment.loaded.ordinalToVectorId();
      final OnDiskGraphIndex graph = segment.loaded.graph();

      final Bits accept = ordinal -> {
        if (ordinal < 0 || ordinal >= ids.length)
          return false;
        final int id = ids[ordinal];
        if (id < 0 || !liveVectorId.test(id) || coveredByMain.test(id))
          return false;
        return allowedRIDs == null || allowedRIDs.contains(ridOfVectorId.apply(id));
      };

      final GraphSearcher searcher = segment.pool.borrow(graph, EPOCH);
      boolean searched = false;
      try {
        final OnDiskGraphIndex.View view = (OnDiskGraphIndex.View) searcher.getView();
        final DefaultSearchScoreProvider scores = DefaultSearchScoreProvider.exact(query, similarity, view);
        final SearchResult result = searcher.search(scores, k, Math.max(k, k * BEAM_FACTOR), 0.0f, 0.0f, accept);
        searched = true;
        for (final SearchResult.NodeScore hit : result.getNodes()) {
          final int id = ids[hit.node];
          out.accept(id, ridOfVectorId.apply(id), hit.score);
        }
      } finally {
        if (searched)
          segment.pool.release(searcher, graph, EPOCH);
        else
          segment.pool.discard(searcher);
      }
    }
  }
}
