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

import io.github.jbellis.jvector.graph.GraphSearcher;
import io.github.jbellis.jvector.graph.ImmutableGraphIndex;
import io.github.jbellis.jvector.graph.ImmutableGraphIndex.NodeAtLevel;
import io.github.jbellis.jvector.graph.NodeQueue;
import io.github.jbellis.jvector.graph.similarity.SearchScoreProvider;
import io.github.jbellis.jvector.util.Bits;

import java.util.Arrays;

/**
 * A {@link GraphSearcher} that does not lose the nodes whose score is exactly the one of the worst result held (issue #15909).
 * <p>
 * JVector's {@code addTopCandidate} drops such a node: it goes neither in the results nor among the evicted ones, but it stays
 * in the visited set, which lasts for the whole search. Two walks lose it for good:
 * <ul>
 *   <li>the descent of the upper layers, which holds ONE result: every node that ties with the best one met so far can no longer
 *       be returned by level 0, however wide its beam. Any row can be lost this way, the nearest allowed one included, and a
 *       wider {@code efSearch} does not help;</li>
 *   <li>a pass of level 0 that is {@linkplain #resume resumed}: a node that ties with the worst result of a full beam is not
 *       returned by any later pass.</li>
 * </ul>
 * Exact ties are rare on float vectors and common on quantized codes (PRODUCT, BINARY), where many vectors share a code.
 * <p>
 * The dropped nodes are recognized while the layer is walked and put back among the candidates when the next layer, or the next
 * pass, starts. That is what JVector does with the evicted results, so nothing is scored twice and the walk of level 0 is the
 * same one, with the candidates it should have had.
 * <p>
 * Not thread-safe, as its superclass.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
class TieKeepingGraphSearcher extends GraphSearcher {
  private final LayerFilter layerFilter = new LayerFilter();

  /** The dropped nodes and their scores, in the first {@link #droppedCount} positions. */
  private int[]   droppedNodes  = new int[16];
  private float[] droppedScores = new float[16];
  private int     droppedCount;

  TieKeepingGraphSearcher(final ImmutableGraphIndex graph) {
    super(graph);
  }

  @Override
  public void initializeInternal(final SearchScoreProvider scoreProvider, final NodeAtLevel entry, final Bits acceptOrds) {
    droppedCount = 0;
    super.initializeInternal(scoreProvider, entry, acceptOrds);
  }

  @Override
  public void searchOneLayer(final SearchScoreProvider scoreProvider, final int rerankK, final float threshold, final int level,
      final Bits acceptOrds) {
    returnDroppedToCandidates();
    layerFilter.start(acceptOrds, rerankK);
    try {
      super.searchOneLayer(scoreProvider, rerankK, threshold, level, layerFilter);
      layerFilter.settlePrevious();
    } finally {
      layerFilter.accept = null;
    }
  }

  /**
   * The candidates queue is private to JVector: the way in is the results queue, empty between two layers and between two
   * passes, which {@link #setEntryPointsFromPreviousLayer} pours into it.
   */
  private void returnDroppedToCandidates() {
    if (droppedCount == 0)
      return;
    final NodeQueue results = approximateResults();
    results.setMaxSize(droppedCount);
    for (int i = 0; i < droppedCount; i++)
      results.push(droppedNodes[i], droppedScores[i]);
    droppedCount = 0;
    setEntryPointsFromPreviousLayer();
  }

  private void addDropped(final int node, final float score) {
    if (droppedCount == droppedNodes.length) {
      droppedNodes = Arrays.copyOf(droppedNodes, droppedCount * 2);
      droppedScores = Arrays.copyOf(droppedScores, droppedCount * 2);
    }
    droppedNodes[droppedCount] = node;
    droppedScores[droppedCount++] = score;
  }

  /**
   * The filter of the layer being walked. JVector asks it about each node it takes from the candidates, right before it offers
   * the node to the results, so whether the node was dropped shows at the next question, and after the last one: the results were
   * full before it and their worst one is still the same. An accepted node always changes it, since it replaces it. The walk
   * stops at a node that is worse than the worst result, so a dropped one has exactly its score.
   */
  private final class LayerFilter implements Bits {
    private Bits accept;
    private int  maxResults;
    /** The node accepted last while the results were full, or -1, and the worst result at that moment. */
    private int  previousNode;
    private int  previousWorst;

    private void start(final Bits accept, final int maxResults) {
      this.accept = accept;
      this.maxResults = maxResults;
      this.previousNode = -1;
    }

    @Override
    public boolean get(final int node) {
      settlePrevious();
      if (!accept.get(node))
        return false;
      final NodeQueue results = approximateResults();
      if (results.size() >= maxResults) {
        previousNode = node;
        previousWorst = results.topNode();
      }
      return true;
    }

    private void settlePrevious() {
      if (previousNode < 0)
        return;
      final NodeQueue results = approximateResults();
      if (results.topNode() == previousWorst)
        addDropped(previousNode, results.topScore());
      previousNode = -1;
    }
  }
}
