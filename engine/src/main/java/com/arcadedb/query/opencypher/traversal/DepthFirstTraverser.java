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
package com.arcadedb.query.opencypher.traversal;

import com.arcadedb.database.RID;
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.graph.Edge;
import com.arcadedb.graph.GhostEdgeReporter;
import com.arcadedb.graph.Vertex;
import com.arcadedb.query.opencypher.ast.Direction;
import com.arcadedb.query.opencypher.ast.PathMode;
import com.arcadedb.utility.RidHashSet;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Deque;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;

/**
 * Depth-first graph traverser.
 * Explores paths deeply before backtracking, suitable for exhaustive path exploration.
 * Uses recursive DFS with iterative implementation to avoid stack overflow.
 */
public class DepthFirstTraverser extends GraphTraverser {

  public DepthFirstTraverser(final Direction direction, final String[] relationshipTypes, final int minHops,
      final int maxHops, final boolean trackPaths, final boolean detectCycles) {
    super(direction, relationshipTypes, minHops, maxHops, trackPaths, detectCycles);
  }

  public DepthFirstTraverser(final Direction direction, final String[] relationshipTypes,
      final Map<String, Object> edgePropertyFilters, final int minHops,
      final int maxHops, final boolean trackPaths, final boolean detectCycles) {
    super(direction, relationshipTypes, edgePropertyFilters, minHops, maxHops, trackPaths, detectCycles);
  }

  public DepthFirstTraverser(final Direction direction, final String[] relationshipTypes,
      final Map<String, Object> edgePropertyFilters, final int minHops,
      final int maxHops, final boolean trackPaths, final PathMode pathMode) {
    super(direction, relationshipTypes, edgePropertyFilters, minHops, maxHops, trackPaths, pathMode);
  }

  @Override
  public Iterator<Vertex> traverse(final Vertex startVertex) {
    return new DFSVertexIterator(startVertex);
  }

  @Override
  public Iterator<TraversalPath> traversePaths(final Vertex startVertex) {
    return new DFSPathIterator(startVertex);
  }

  /**
   * Iterator for DFS vertex traversal.
   */
  private class DFSVertexIterator implements Iterator<Vertex> {
    private final List<Vertex> results = new ArrayList<>();
    private int currentIndex = 0;

    DFSVertexIterator(final Vertex startVertex) {
      final RidHashSet visited = createVisitedSet();
      performDFS(startVertex, 0, visited);
    }

    private void performDFS(final Vertex vertex, final int depth, final RidHashSet visited) {
      // Skip if already visited
      if (detectCycles && isVisited(vertex, visited)) {
        return;
      }

      // Mark as visited
      if (detectCycles) {
        markVisited(vertex, visited);
      }

      // Add to results if depth is within bounds
      if (depth >= minHops && depth <= maxHops) {
        results.add(vertex);
      }

      // Stop if we've reached max depth
      if (depth >= maxHops) {
        return;
      }

      // Recursively explore the neighbors the adjacency entries name, without loading the edge records. The edge of an entry is asked
      // about only once the entry would reach a vertex not met yet (issue #10149): a ghost is skipped and reported, as the walks that
      // read the edge do
      final Neighbours entries = getNeighbours(vertex);
      while (entries.hasNext()) {
        final RID rid = entries.next();
        // Skip if already visited
        if (rid == null || detectCycles && visited.contains(rid))
          continue;

        if (!entries.liveEdge())
          continue;

        final Vertex nextVertex = entries.vertex(rid);
        if (nextVertex != null)
          performDFS(nextVertex, depth + 1, visited);
      }
    }

    @Override
    public boolean hasNext() {
      return currentIndex < results.size();
    }

    @Override
    public Vertex next() {
      if (!hasNext()) {
        throw new NoSuchElementException();
      }
      return results.get(currentIndex++);
    }
  }

  /**
   * Iterator for DFS path traversal.
   * <p>
   * Genuinely lazy: expands one branch at a time via an explicit stack instead of recursing to
   * completion and collecting every matching path into a list up front. A path is emitted the
   * moment it is discovered (pre-order), and only the current root-to-frontier chain - at most
   * {@code maxHops} frames - is ever on the stack, regardless of how many distinct paths the
   * pattern has in total. Recursive eager enumeration used to hold every matching path
   * simultaneously, which grows combinatorially with the branching factor (see #6097).
   * <p>
   * The frames share ONE working path that is extended when a frame is pushed and retracted when it is popped, and a path is
   * copied only when it is emitted. Every frame used to own a copy of its parent's vertex and edge lists, so the stack of a
   * walk {@code d} hops deep held {@code d * (d + 1) / 2} elements at once: a chain of 16,000 vertices exhausted a 1 GB heap
   * for {@code MATCH (a {id: 0})-[:E*]->(b) RETURN count(b)} (issue #14149). The live memory is now {@code O(d)}, plus the
   * copies the consumer keeps.
   */
  private class DFSPathIterator implements Iterator<TraversalPath> {
    private final Deque<Frame> stack = new ArrayDeque<>();
    private final TraversalPath working;
    private TraversalPath nextResult;

    DFSPathIterator(final Vertex startVertex) {
      working = new TraversalPath(startVertex);
      stack.push(new Frame(0));
      advance();
    }

    /**
     * Advances the stack until the next path in [minHops, maxHops] is found (pre-order), or the
     * stack is exhausted. Each frame is visited once for emission (when its edge iterator is
     * first created) and then revisited only to pull its next unexplored edge.
     */
    private void advance() {
      nextResult = null;
      while (!stack.isEmpty()) {
        final Frame frame = stack.peek();

        if (frame.edges == null) {
          frame.edges = frame.depth < maxHops ? getEdges(working.getEndVertex()).iterator() : Collections.emptyIterator();
          if (frame.depth >= minHops && frame.depth <= maxHops) {
            // the working path moves on as soon as the iterator is advanced again: what is emitted is a copy of it
            nextResult = working.copy();
            return;
          }
        }

        if (frame.edges.hasNext()) {
          final Edge edge = frame.edges.next();
          try {
            if (!matchesTypeFilter(edge))
              continue;

            if (!matchesPropertyFilter(edge))
              continue;

            if (!matchesEdgePredicate(edge))
              continue;

            // Path mode: TRAIL/ACYCLIC = edge uniqueness, WALK = no restriction
            if (pathMode != PathMode.WALK && working.containsEdge(edge))
              continue;

            final Vertex nextVertex = getOtherVertex(edge, working.getEndVertex());

            // ACYCLIC: also enforce vertex uniqueness
            if (pathMode == PathMode.ACYCLIC && working.containsVertex(nextVertex))
              continue;

            working.addStep(edge, nextVertex);
            stack.push(new Frame(frame.depth + 1));
          } catch (final RecordNotFoundException e) {
            GhostEdgeReporter.reportSkipped(e);
          }
        } else {
          stack.pop();
          // the frame of depth d > 0 was entered by one step of the working path: take it back
          if (frame.depth > 0)
            working.removeLastStep();
        }
      }
    }

    @Override
    public boolean hasNext() {
      return nextResult != null;
    }

    @Override
    public TraversalPath next() {
      if (!hasNext()) {
        throw new NoSuchElementException();
      }
      final TraversalPath result = nextResult;
      advance();
      return result;
    }
  }

  /**
   * One in-progress node in the DFS stack: its depth, and a lazily-created iterator over its outgoing edges that resumes exactly
   * where the last visit left off. The path reaching it is the shared working path of the iterator, not a field of the frame.
   */
  private static final class Frame {
    final int      depth;
    Iterator<Edge> edges;

    Frame(final int depth) {
      this.depth = depth;
    }
  }
}
