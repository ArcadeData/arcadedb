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
import io.github.jbellis.jvector.graph.ListRandomAccessVectorValues;
import io.github.jbellis.jvector.graph.NodesIterator;
import io.github.jbellis.jvector.graph.SearchResult;
import io.github.jbellis.jvector.graph.similarity.DefaultSearchScoreProvider;
import io.github.jbellis.jvector.graph.similarity.ScoreFunction;
import io.github.jbellis.jvector.util.Bits;
import io.github.jbellis.jvector.vector.VectorSimilarityFunction;
import io.github.jbellis.jvector.vector.VectorizationProvider;
import io.github.jbellis.jvector.vector.types.VectorFloat;
import io.github.jbellis.jvector.vector.types.VectorTypeSupport;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.TreeSet;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Regression test for issue #15909: a graph walk lost every node whose score was exactly the one of the worst result it held,
 * in an upper layer of the graph (no beam of level 0 could return it) and in a pass that is resumed (no later pass could).
 * Quantized scores tie all the time, so the scores here are made to tie on purpose, which makes the loss certain whatever
 * shape the parallel build gives the graph.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
class TieKeepingGraphSearcherTest {
  private static final VectorTypeSupport VTS        = VectorizationProvider.getInstance().getVectorTypeSupport();
  private static final int               DIMENSIONS = 8;
  private static final int               NODES      = 600;
  private static final int               BEAM       = 20;

  private ImmutableGraphIndex graph;

  @BeforeEach
  void buildGraph() throws Exception {
    final Random random = new Random(15909);
    final List<VectorFloat<?>> vectors = new ArrayList<>(NODES);
    for (int i = 0; i < NODES; i++) {
      final float[] values = new float[DIMENSIONS];
      for (int d = 0; d < DIMENSIONS; d++)
        values[d] = (float) random.nextGaussian();
      vectors.add(VTS.createFloatVector(values));
    }

    final ListRandomAccessVectorValues ravv = new ListRandomAccessVectorValues(vectors, DIMENSIONS);
    try (final GraphIndexBuilder builder = new GraphIndexBuilder(ravv, VectorSimilarityFunction.EUCLIDEAN, 8, 50, 1.2f, 1.2f,
        true)) {
      graph = builder.build(ravv);
    }
    assertThat(graph.getMaxLevel()).as("the fixture must have an upper layer").isPositive();
    assertThat(graph.size(1)).as("with more than one node in it, or nothing can tie there").isGreaterThan(1);
  }

  @AfterEach
  void closeGraph() throws Exception {
    graph.close();
  }

  /** Every node has the same score: the descent meets a tie at every node of the upper layers after the first. */
  @Test
  void aBeamAsWideAsTheGraphReturnsTheNodesThatTiedInAnUpperLayer() {
    assertWideWalkReturnsEveryReachableNode(node -> 0.5f, Bits.ALL);
  }

  @Test
  void aFilteredWalkReturnsTheAllowedNodesThatTiedInAnUpperLayer() {
    assertWideWalkReturnsEveryReachableNode(node -> 0.5f, node -> node % 3 == 0);
  }

  /** Negative scores, as DOT_PRODUCT gives, are as good as any other. */
  @Test
  void negativeScoresThatTieAreKeptToo() {
    assertWideWalkReturnsEveryReachableNode(node -> -7f, Bits.ALL);
  }

  /** The passes of a grouped search: a node that tied with the worst result of a full beam belongs to a later pass. */
  @Test
  void aResumedWalkReturnsTheNodesThatTiedWithTheWorstResultOfAPass() {
    final GraphSearcherPool pool = new GraphSearcherPool(1);
    final GraphSearcher searcher = pool.borrow(graph, 1L);
    try {
      final DefaultSearchScoreProvider scores = scoreProvider(node -> node % 4 / 4f);

      final List<Integer> returned = new ArrayList<>();
      SearchResult pass = searcher.search(scores, BEAM, BEAM, 0f, 0f, Bits.ALL);
      while (pass.getNodes().length > 0) {
        addNodes(pass, returned);
        assertThat(returned.size()).as("a walk cannot return more nodes than the graph has").isLessThanOrEqualTo(NODES);
        pass = searcher.resume(BEAM, BEAM);
      }

      assertThat(returned).as("a node must not be returned by two passes").doesNotHaveDuplicates();
      assertThat(new TreeSet<>(returned)).as("the passes together must return every node level 0 leads to")
          .containsAll(reachableAtLevelZero());
    } finally {
      pool.discard(searcher);
    }
  }

  /** A pooled searcher goes from query to query: what one walk left behind must not reach the next. */
  @Test
  void aReusedSearcherStartsWithoutTheTiesOfThePreviousWalk() {
    final GraphSearcherPool pool = new GraphSearcherPool(1);
    final GraphSearcher first = pool.borrow(graph, 1L);
    first.search(scoreProvider(node -> 0.5f), BEAM, BEAM, 0f, 0f, Bits.ALL);
    pool.release(first, graph, 1L);

    final GraphSearcher reused = pool.borrow(graph, 1L);
    try {
      assertThat(reused).isSameAs(first);
      final ScoreFunction.ExactScoreFunction distinct = node -> 1f / (1 + node);
      final List<Integer> returned = new ArrayList<>();
      final SearchResult result = reused.search(scoreProvider(distinct), NODES, NODES, Float.NEGATIVE_INFINITY,
          Float.NEGATIVE_INFINITY, Bits.ALL);
      addNodes(result, returned);

      assertThat(returned).doesNotHaveDuplicates();
      assertThat(new TreeSet<>(returned)).as("a reused searcher must return every node level 0 leads to")
          .containsAll(reachableAtLevelZero());
      for (final SearchResult.NodeScore node : result.getNodes())
        assertThat(node.score).as("node %d carries the score of another walk", node.node)
            .isEqualTo(distinct.similarityTo(node.node));
    } finally {
      pool.discard(reused);
    }
  }

  private void assertWideWalkReturnsEveryReachableNode(final ScoreFunction.ExactScoreFunction score, final Bits accept) {
    final Set<Integer> expected = new TreeSet<>();
    for (final int node : reachableAtLevelZero())
      if (accept.get(node))
        expected.add(node);

    final GraphSearcherPool pool = new GraphSearcherPool(1);
    final GraphSearcher searcher = pool.borrow(graph, 1L);
    try {
      final List<Integer> returned = new ArrayList<>();
      addNodes(searcher.search(scoreProvider(score), NODES, NODES, Float.NEGATIVE_INFINITY, Float.NEGATIVE_INFINITY, accept),
          returned);

      assertThat(returned).doesNotHaveDuplicates();
      assertThat(new TreeSet<>(returned)).as("a beam as wide as the graph must return every node level 0 leads to")
          .containsAll(expected);
      for (final int node : returned)
        assertThat(accept.get(node)).as("node %d is not in the filter", node).isTrue();
    } finally {
      pool.discard(searcher);
    }
  }

  private static DefaultSearchScoreProvider scoreProvider(final ScoreFunction.ExactScoreFunction score) {
    return new DefaultSearchScoreProvider(score, score);
  }

  private static void addNodes(final SearchResult result, final List<Integer> nodes) {
    for (final SearchResult.NodeScore node : result.getNodes())
      nodes.add(node.node);
  }

  /** What the edges of level 0 alone reach from the entry node, so an unlucky graph (issue #5615) does not fail the test. */
  private Set<Integer> reachableAtLevelZero() {
    try (final ImmutableGraphIndex.View view = graph.getView()) {
      final Set<Integer> reached = new TreeSet<>();
      final ArrayDeque<Integer> queue = new ArrayDeque<>();
      reached.add(view.entryNode().node);
      queue.add(view.entryNode().node);
      while (!queue.isEmpty()) {
        final NodesIterator neighbors = view.getNeighborsIterator(0, queue.poll());
        while (neighbors.hasNext()) {
          final int next = neighbors.nextInt();
          if (reached.add(next))
            queue.add(next);
        }
      }
      assertThat(reached.size()).as("the fixture must have a graph worth walking").isGreaterThan(NODES / 2);
      return reached;
    } catch (final Exception e) {
      throw new IllegalStateException(e);
    }
  }
}
