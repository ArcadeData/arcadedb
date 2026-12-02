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
package com.arcadedb.query.opencypher;

import com.arcadedb.TestHelper;
import com.arcadedb.database.Document;
import com.arcadedb.database.RID;
import com.arcadedb.graph.Edge;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.graph.Vertex;
import com.arcadedb.query.opencypher.ast.Direction;
import com.arcadedb.query.opencypher.ast.PathMode;
import com.arcadedb.query.opencypher.traversal.DepthFirstTraverser;
import com.arcadedb.query.opencypher.traversal.TraversalPath;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.sun.management.ThreadMXBean;
import org.junit.jupiter.api.Test;

import java.lang.management.ManagementFactory;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * Issue #14149: every frame of the depth-first walk behind a variable-length pattern owned a copy of the whole path to it, so a
 * walk {@code d} hops deep held {@code d * (d + 1) / 2} vertex and edge references at once and a chain of 16,000 vertices
 * exhausted a 1 GB heap. The frames now share one working path, and a path is copied only when it is emitted.
 */
class CypherVarLengthDeepChainMemoryIssue14149Test extends TestHelper {
  private static final int CHAIN = 12_000;

  private void buildChain() {
    database.getSchema().createVertexType("V");
    database.getSchema().createEdgeType("E");
    database.transaction(() -> {
      MutableVertex previous = database.newVertex("V").set("id", 0);
      previous.save();
      for (int i = 1; i < CHAIN; i++) {
        final MutableVertex current = database.newVertex("V").set("id", i);
        current.save();
        previous.newEdge("E", current).save();
        previous = current;
      }
    });
  }

  /** What the walk must keep: every prefix of the chain is a path, in the order of the walk, whichever hop count the pattern asks for. */
  @Test
  void pathsAreTheSameAsBefore() {
    database.getSchema().createVertexType("V");
    database.getSchema().createEdgeType("E");
    database.command("opencypher", "CREATE (a:V {id: 0})-[:E]->(b:V {id: 1})-[:E]->(c:V {id: 2}), (b)-[:E]->(d:V {id: 3})");

    final List<List<Integer>> paths = new ArrayList<>();
    try (final ResultSet rs = database.query("opencypher",
        "MATCH p = (a:V {id: 0})-[:E*1..5]->(b) RETURN [x IN nodes(p) | x.id] AS ids ORDER BY size(ids), ids")) {
      while (rs.hasNext()) {
        final Result row = rs.next();
        paths.add(row.getProperty("ids"));
      }
    }
    assertThat(paths).containsExactly(List.of(0, 1), List.of(0, 1, 2), List.of(0, 1, 3));
  }

  /**
   * The paths a walk emits are kept by the consumer while the walk goes on (the result buffer of the expansion step holds them
   * across fetches), so each must be a copy: here ALL of them are collected before any is read, for every path mode and for a
   * hop range that starts at 0, at 1 and above 1, over a graph with a cycle, a self loop, parallel relationships and branches.
   * The emitted paths are compared, in order, with the ones a plain recursive enumeration of the same graph gives.
   */
  @Test
  void everyEmittedPathIsAnIndependentCopyInEveryPathMode() {
    database.getSchema().createVertexType("V");
    database.getSchema().createEdgeType("E");
    final RID[] start = new RID[1];
    database.transaction(() -> {
      final MutableVertex v0 = database.newVertex("V").set("id", 0).save();
      final MutableVertex v1 = database.newVertex("V").set("id", 1).save();
      final MutableVertex v2 = database.newVertex("V").set("id", 2).save();
      final MutableVertex v3 = database.newVertex("V").set("id", 3).save();
      v0.newEdge("E", v1).save();
      v0.newEdge("E", v1).save(); // a parallel relationship: a second path to the same vertex
      v0.newEdge("E", v3).save();
      v1.newEdge("E", v2).save();
      v1.newEdge("E", v3).save();
      v2.newEdge("E", v0).save(); // closes the cycle 0-1-2-0
      v3.newEdge("E", v3).save(); // a self loop
      start[0] = v0.getIdentity();
    });

    final Vertex root = database.lookupByRID(start[0], true).asVertex();
    int comparedPaths = 0;
    for (final PathMode mode : PathMode.values())
      for (final int[] range : new int[][] { { 0, 4 }, { 1, 4 }, { 2, 4 }, { 3, 5 }, { 0, 0 }, { 5, 5 } }) {
        final List<String> expected = new ArrayList<>();
        enumerate(root, new ArrayList<>(List.of(root)), new ArrayList<>(), range[0], range[1], mode, expected);

        final DepthFirstTraverser traverser = new DepthFirstTraverser(Direction.OUT, new String[] { "E" }, null, range[0], range[1],
            true, mode);
        final List<TraversalPath> emitted = new ArrayList<>();
        traverser.traversePaths(root).forEachRemaining(emitted::add);

        final List<String> actual = new ArrayList<>(emitted.size());
        for (final TraversalPath path : emitted) {
          actual.add(describe(path.getVertices(), path.getEdges()));
          assertThat(path.length()).as("%s %s", mode, List.of(range[0], range[1])).isBetween(range[0], range[1]);
        }
        assertThat(actual).as("paths of %s with hops %d..%d", mode, range[0], range[1]).isEqualTo(expected);
        comparedPaths += actual.size();
      }

    // the check above is not vacuous: the graph has walks of every length, and a cycle lets WALK and TRAIL go further than ACYCLIC
    assertThat(comparedPaths).isGreaterThan(100);
  }

  /** The paths of {@code vertex}, in the pre-order a depth-first walk gives them, as plain recursion writes them. */
  private static void enumerate(final Vertex vertex, final List<Vertex> vertices, final List<Edge> edges, final int minHops,
      final int maxHops, final PathMode mode, final List<String> out) {
    final int depth = edges.size();
    if (depth >= minHops && depth <= maxHops)
      out.add(describe(vertices, edges));
    if (depth >= maxHops)
      return;

    for (final Edge edge : vertex.getEdges(Vertex.DIRECTION.OUT, "E")) {
      if (mode != PathMode.WALK && containsRid(edges, edge.getIdentity()))
        continue;
      final Vertex next = edge.getInVertex();
      if (mode == PathMode.ACYCLIC && containsRid(vertices, next.getIdentity()))
        continue;
      vertices.add(next);
      edges.add(edge);
      enumerate(next, vertices, edges, minHops, maxHops, mode, out);
      edges.remove(edges.size() - 1);
      vertices.remove(vertices.size() - 1);
    }
  }

  private static boolean containsRid(final List<? extends Document> records, final RID rid) {
    for (final Document record : records)
      if (record.getIdentity().equals(rid))
        return true;
    return false;
  }

  private static String describe(final List<? extends Vertex> vertices, final List<? extends Edge> edges) {
    final StringBuilder text = new StringBuilder();
    for (int i = 0; i < vertices.size(); i++) {
      text.append(vertices.get(i).getIdentity());
      if (i < edges.size())
        text.append('-').append(edges.get(i).getIdentity()).append("->");
    }
    return text.toString();
  }

  /**
   * The case of the issue: {@code *1..} emits EVERY prefix of the chain, each a copy that is dropped once counted. All of them
   * are counted, and the walk back up leaves the working path with nothing but the start vertex.
   */
  @Test
  void everyPrefixOfTheChainIsCounted() {
    buildChain();
    try (final ResultSet rs = database.query("opencypher", "MATCH (a:V {id: 0})-[:E*1..100000]->(b) RETURN count(b) AS c")) {
      assertThat(((Number) rs.next().getProperty("c")).longValue()).isEqualTo(CHAIN - 1);
    }
  }

  /**
   * {@code *N..} on a chain of N vertices emits ONE path (the last one) and discards the others. The frames used to allocate a
   * copy of the path to each vertex on the way (about 1.2 GB here); now only the emitted path is copied. Measured as bytes
   * allocated by this thread, which does not depend on the pace of the collector.
   */
  @Test
  void aWalkThatEmitsOnePathDoesNotAllocateAPathPerFrame() {
    buildChain();
    assumeTrue(ManagementFactory.getThreadMXBean() instanceof ThreadMXBean bean && bean.isThreadAllocatedMemorySupported()
        && bean.isThreadAllocatedMemoryEnabled(), "per-thread allocation accounting is not available on this JVM");
    final ThreadMXBean threads = (ThreadMXBean) ManagementFactory.getThreadMXBean();
    final long thread = Thread.currentThread().threadId();

    final long before = threads.getThreadAllocatedBytes(thread);
    final long count;
    try (final ResultSet rs = database.query("opencypher", "MATCH (a:V {id: 0})-[:E*" + (CHAIN - 1) + "..]->(b) RETURN count(b) AS c")) {
      count = ((Number) rs.next().getProperty("c")).longValue();
    }
    final long after = threads.getThreadAllocatedBytes(thread);

    // -1 is what the counter answers when it cannot measure: a difference of two of them would pass any bound
    assertThat(before).isNotNegative();
    assertThat(after).isGreaterThanOrEqualTo(before);
    assertThat(count).isEqualTo(1);
    assertThat(after - before).as("bytes allocated by a walk %d hops deep that emits a single path", CHAIN)
        .isLessThan(150L * 1024 * 1024);
  }
}
