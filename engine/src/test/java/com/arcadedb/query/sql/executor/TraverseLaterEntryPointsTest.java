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
package com.arcadedb.query.sql.executor;

import com.arcadedb.TestHelper;
import com.arcadedb.database.Identifiable;
import com.arcadedb.function.sql.SQLFunctionAbstract;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.graph.Vertex;
import com.arcadedb.query.sql.SQLQueryEngine;
import org.junit.jupiter.api.Test;

import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The entry points of a TRAVERSE arrive from the previous step in blocks, and an entry point that an earlier block already
 * reached was dropped as visited: it never started a walk at depth 0, so with a MAXDEPTH or a {@code WHILE $depth} bound what
 * lies within the bound of it but beyond the bound of the path that reached it first was missing from the result.
 * <p>
 * The graph is a row of roots, every one linked to the next, with a leaf and a leaf of the leaf below each: more roots than a
 * block holds, so the first root of the second block is reached by the last of the first at depth 1.
 */
class TraverseLaterEntryPointsTest extends TestHelper {
  private static final int    ROOTS           = 350;
  // A projection that counts the records it expands, so a walk that expands a record again shows
  private static final String EXPAND_FUNCTION = "traverseLaterEntryPoints_out";

  private void createRowOfRoots() {
    database.command("sql", "CREATE VERTEX TYPE Node");
    database.command("sql", "CREATE EDGE TYPE Next");
    database.transaction(() -> {
      MutableVertex previous = null;
      for (int i = 0; i < ROOTS; i++) {
        final MutableVertex root = database.newVertex("Node").set("root", i).save();
        final MutableVertex leaf = database.newVertex("Node").set("leaf", i).save();
        final MutableVertex leafOfLeaf = database.newVertex("Node").set("leafOfLeaf", i).save();
        root.newEdge("Next", leaf);
        leaf.newEdge("Next", leafOfLeaf);
        if (previous != null)
          previous.newEdge("Next", root);
        previous = root;
      }
    });
  }

  private Set<String> traverse(final String sql) {
    final Set<String> seen = new HashSet<>();
    int rows = 0;
    try (final ResultSet rs = database.query("sql", sql)) {
      while (rs.hasNext()) {
        final Result row = rs.next();
        rows++;
        seen.add(row.getIdentity().get().toString());
      }
    }
    assertThat(rows).as("rows of %s, each record once", sql).isEqualTo(seen.size());
    return seen;
  }

  @Test
  void everyRecordWithinMaxDepthOfAnEntryPointIsReturned() {
    createRowOfRoots();

    for (final String strategy : new String[] { "DEPTH_FIRST", "BREADTH_FIRST" }) {
      // the roots, their leaves, and the leaves of the leaves
      assertThat(traverse("TRAVERSE out('Next') FROM (SELECT FROM Node WHERE root IS NOT NULL ORDER BY root) MAXDEPTH 2 STRATEGY " + strategy))
          .as(strategy + " MAXDEPTH 2").hasSize(3 * ROOTS);
      assertThat(traverse("TRAVERSE out('Next') FROM (SELECT FROM Node WHERE root IS NOT NULL ORDER BY root) MAXDEPTH 1 STRATEGY " + strategy))
          .as(strategy + " MAXDEPTH 1").hasSize(2 * ROOTS);
    }
  }

  @Test
  void everyRecordWithinAWhileDepthOfAnEntryPointIsReturned() {
    createRowOfRoots();

    for (final String strategy : new String[] { "DEPTH_FIRST", "BREADTH_FIRST" })
      assertThat(
          traverse("TRAVERSE out('Next') FROM (SELECT FROM Node WHERE root IS NOT NULL ORDER BY root) WHILE $depth < 3 STRATEGY " + strategy))
          .as(strategy + " WHILE $depth < 3").hasSize(3 * ROOTS);
  }

  @Test
  void aTraversalWithNoBoundStillReturnsEveryRecordOnce() {
    createRowOfRoots();

    for (final String strategy : new String[] { "DEPTH_FIRST", "BREADTH_FIRST" })
      assertThat(traverse("TRAVERSE out('Next') FROM (SELECT FROM Node WHERE root IS NOT NULL ORDER BY root) STRATEGY " + strategy))
          .as(strategy).hasSize(3 * ROOTS);
  }

  /**
   * Walking an entry point again only pays off when the depth decides what is expanded. A walk with no bound, or with a WHILE that
   * reads the record alone, expanded everything a record reaches the first time it met it, so an entry point an earlier block
   * reached is not walked again: every record is expanded exactly once. Walking it again would expand, block after block, the
   * whole row of roots that follows it, which on a chain is quadratic.
   */
  @Test
  void aWalkTheDepthDoesNotBoundExpandsEveryRecordOnce() {
    createRowOfRoots();

    final AtomicInteger expansions = new AtomicInteger();
    final SQLQueryEngine sql = (SQLQueryEngine) database.getQueryEngine("sql");
    sql.getFunctionFactory().register(new SQLFunctionAbstract(EXPAND_FUNCTION) {
      @Override
      public Object execute(final Object self, final Identifiable currentRecord, final Object currentResult, final Object[] params,
          final CommandContext context) {
        expansions.incrementAndGet();
        return currentRecord.asVertex().getVertices(Vertex.DIRECTION.OUT, "Next");
      }

      @Override
      public String getSyntax() {
        return EXPAND_FUNCTION + "()";
      }
    });
    try {
      final String roots = "(SELECT FROM Node WHERE root IS NOT NULL ORDER BY root)";
      for (final String strategy : new String[] { "DEPTH_FIRST", "BREADTH_FIRST" })
        for (final String bound : new String[] { "", " WHILE @type = 'Node'" }) {
          expansions.set(0);
          final String traverse = "TRAVERSE " + EXPAND_FUNCTION + "() FROM " + roots + bound + " STRATEGY " + strategy;
          assertThat(traverse(traverse)).as(traverse).hasSize(3 * ROOTS);
          assertThat(expansions.get()).as("expansions of " + traverse).isEqualTo(3 * ROOTS);
        }
    } finally {
      sql.getFunctionFactory().unregister(EXPAND_FUNCTION);
    }
  }

  /**
   * The WHERE of a SELECT over the TRAVERSE is pushed into the walk as an emit filter: a record a later block walks again is filtered
   * and emitted at most once, like any other.
   */
  @Test
  void aFilteredBoundedTraversalEmitsEveryMatchingRecordOnce() {
    createRowOfRoots();

    for (final String strategy : new String[] { "DEPTH_FIRST", "BREADTH_FIRST" }) {
      final String select = "SELECT FROM (TRAVERSE out('Next') FROM (SELECT FROM Node WHERE root IS NOT NULL ORDER BY root) MAXDEPTH 2 STRATEGY "
          + strategy + ") WHERE root IS NOT NULL OR leafOfLeaf IS NOT NULL";
      assertThat(database.query("sql", "EXPLAIN " + select).getExecutionPlan().get().prettyPrint(0, 2)).as(select).doesNotContain("FILTER ITEMS");
      assertThat(traverse(select)).as(select).hasSize(2 * ROOTS);
    }
  }

  /** A WHILE that reads the path of a record decides on the depth too, so it walks an entry point of a later block from depth 0. */
  @Test
  void everyRecordWithinAWhilePathOfAnEntryPointIsReturned() {
    createRowOfRoots();

    for (final String strategy : new String[] { "DEPTH_FIRST", "BREADTH_FIRST" })
      assertThat(traverse(
          "TRAVERSE out('Next') FROM (SELECT FROM Node WHERE root IS NOT NULL ORDER BY root) WHILE $path.size() <= 3 STRATEGY " + strategy))
          .as(strategy + " WHILE $path.size() <= 3").hasSize(3 * ROOTS);
  }
}
