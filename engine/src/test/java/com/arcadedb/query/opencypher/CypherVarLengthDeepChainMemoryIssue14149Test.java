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
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.lang.management.ManagementFactory;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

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
   * {@code *N..} on a chain of N vertices emits ONE path (the last one) and discards the others. The frames used to allocate a
   * copy of the path to each vertex on the way (about 1.2 GB here); now only the emitted path is copied. Measured as bytes
   * allocated by this thread, which does not depend on the pace of the collector.
   */
  @Test
  void aWalkThatEmitsOnePathDoesNotAllocateAPathPerFrame() {
    buildChain();
    final com.sun.management.ThreadMXBean threads = (com.sun.management.ThreadMXBean) ManagementFactory.getThreadMXBean();
    final long thread = Thread.currentThread().threadId();

    final long before = threads.getThreadAllocatedBytes(thread);
    final long count;
    try (final ResultSet rs = database.query("opencypher", "MATCH (a:V {id: 0})-[:E*" + (CHAIN - 1) + "..]->(b) RETURN count(b) AS c")) {
      count = ((Number) rs.next().getProperty("c")).longValue();
    }
    final long allocated = threads.getThreadAllocatedBytes(thread) - before;

    assertThat(count).isEqualTo(1);
    assertThat(allocated).as("bytes allocated by a walk %d hops deep that emits a single path", CHAIN).isLessThan(150L * 1024 * 1024);
  }
}
