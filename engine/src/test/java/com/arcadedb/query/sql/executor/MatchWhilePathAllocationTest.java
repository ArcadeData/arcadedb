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
import com.arcadedb.database.RID;
import com.arcadedb.graph.MutableVertex;
import com.sun.management.ThreadMXBean;
import org.junit.jupiter.api.Test;

import java.lang.management.ManagementFactory;
import java.util.ArrayList;
import java.util.List;
import java.util.function.ToLongBiFunction;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * Every row of a MATCH hop with {@code while:} or {@code maxDepth:} used to carry the {@code $matchPath}, the list of the vertices
 * crossed to reach it, built for the row whether or not the statement asked for it: only the {@code pathAlias:} of the hop reads it.
 * A walk down a chain of n vertices therefore allocated n squared slots.
 * <p>
 * The cost is measured in the bytes the thread allocates, not in time: doubling the chain must double them, where building the
 * path of every row quadruples them.
 */
class MatchWhilePathAllocationTest extends TestHelper {
  private void createChain(final String type, final int length) {
    database.command("sql", "CREATE VERTEX TYPE " + type);
    database.command("sql", "CREATE EDGE TYPE " + type + "Next");
    database.transaction(() -> {
      MutableVertex previous = null;
      for (int i = 0; i < length; i++) {
        final MutableVertex v = database.newVertex(type).set("k", i).save();
        if (previous != null)
          previous.newEdge(type + "Next", v);
        previous = v;
      }
    });
  }

  @Test
  void aWhileWalkDownAChainAllocatesInProportionToItsLength() {
    assertAllocationIsLinear((type, length) -> count(
        "MATCH {type: " + type + ", as: a, where: (k = 0)}.out('" + type + "Next'){as: b, while: (true)} RETURN count(*) AS c"), 0);
  }

  @Test
  void aMaxDepthWalkDownAChainAllocatesInProportionToItsLength() {
    assertAllocationIsLinear((type, length) -> count(
        "MATCH {type: " + type + ", as: a, where: (k = 0)}.out('" + type + "Next'){as: b, maxDepth: " + length
            + "} RETURN count(*) AS c"), 0);
  }

  /**
   * A {@code while:} sub-item of a multi-hop item collects its rows into a list for the next sub-item: building the path of every
   * row made that list hold n squared slots too, while only the last sub-item's rows can reach the {@code pathAlias:} of the
   * multi-hop item.
   */
  @Test
  void aWhileSubItemOfAMultiHopItemAllocatesInProportionToItsLength() {
    assertAllocationIsLinear((type, length) -> count(
        "MATCH {type: " + type + ", as: a, where: (k = 0)}.(out('" + type + "Next'){while: (true)}){as: b} RETURN count(*) AS c"), 0);
  }

  /** The {@code pathAlias:} reads the rows of the last sub-item only: the paths of an earlier one are still not built. */
  @Test
  void aWhileSubItemThatIsNotTheLastAllocatesInProportionToItsLengthUnderAPathAlias() {
    // THE LAST VERTEX OF THE CHAIN HAS NO NEXT ONE
    assertAllocationIsLinear((type, length) -> count(
        "MATCH {type: " + type + ", as: a, where: (k = 0)}.(out('" + type + "Next'){while: (true)}.out('" + type
            + "Next')){as: b, pathAlias: p} RETURN count(*) AS c"), 1);
  }

  /** A multi-hop item with its own {@code maxDepth:} reports the path of its own walk, never the one of its last sub-item. */
  @Test
  void aWhileSubItemOfARecursiveMultiHopItemAllocatesInProportionToItsLengthUnderAPathAlias() {
    // DEPTH 0 IS THE START ITSELF, DEPTH 1 EVERY VERTEX THE SUB-ITEM REACHES: ONE ROW MORE THAN THE CHAIN
    assertAllocationIsLinear((type, length) -> count(
        "MATCH {type: " + type + ", as: a, where: (k = 0)}.(out('" + type
            + "Next'){while: (true)}){as: b, maxDepth: 1, pathAlias: p} RETURN count(*) AS c"), -1);
  }

  @Test
  void aPathAliasOfAMultiHopItemStillReportsTheVerticesItsLastWhileSubItemCrossed() {
    createChain("Short", 6);

    final List<String> rows = new ArrayList<>();
    try (final ResultSet rs = database.query("sql",
        "MATCH {type: Short, as: a, where: (k = 0)}.(out('ShortNext').out('ShortNext'){while: ($depth < 2)}){as: b, pathAlias: p} "
            + "RETURN b.k AS k, p")) {
      while (rs.hasNext()) {
        final Result row = rs.next();
        rows.add(row.<Integer>getProperty("k") + "," + keys(row.getProperty("p")));
      }
    }
    assertThat(rows).containsExactly("1,[]", "2,[2]", "3,[2, 3]");

    // A WHILE SUB-ITEM THAT IS NOT THE LAST ONE NEVER REACHED THE pathAlias: ITS ROWS ARE THE STARTING POINTS OF THE NEXT ONE
    rows.clear();
    try (final ResultSet rs = database.query("sql",
        "MATCH {type: Short, as: a, where: (k = 0)}.(out('ShortNext'){while: ($depth < 1)}.out('ShortNext')){as: b, pathAlias: p} "
            + "RETURN b.k AS k, p")) {
      while (rs.hasNext()) {
        final Result row = rs.next();
        rows.add(row.<Integer>getProperty("k") + "," + row.getProperty("p"));
      }
    }
    assertThat(rows).containsExactly("1,null", "2,null");
  }

  private List<Integer> keys(final List<?> path) {
    final List<Integer> ks = new ArrayList<>();
    for (final Object rid : path)
      ks.add(database.lookupByRID((RID) rid, true).asVertex().getInteger("k"));
    return ks;
  }

  @Test
  void aPathAliasOfARecursiveMultiHopItemReportsTheVerticesOfItsOwnWalk() {
    createChain("Short", 6);

    final List<String> rows = new ArrayList<>();
    try (final ResultSet rs = database.query("sql",
        "MATCH {type: Short, as: a, where: (k = 0)}.(out('ShortNext').out('ShortNext'){while: ($depth < 1)}){as: b, maxDepth: 1, "
            + "pathAlias: p} RETURN b.k AS k, p")) {
      while (rs.hasNext()) {
        final Result row = rs.next();
        rows.add(row.<Integer>getProperty("k") + "," + keys(row.getProperty("p")));
      }
    }
    assertThat(rows).containsExactly("0,[]", "1,[1]", "2,[2]");
  }

  @Test
  void aPathAliasStillReportsTheVerticesCrossedAndTheDepthAlias() {
    createChain("Short", 6);

    final List<String> rows = new ArrayList<>();
    try (final ResultSet rs = database.query("sql",
        "MATCH {type: Short, as: a, where: (k = 0)}.out('ShortNext'){as: b, while: ($depth < 4), pathAlias: p, depthAlias: d} "
            + "RETURN b.k AS k, d, p")) {
      while (rs.hasNext()) {
        final Result row = rs.next();
        rows.add(row.<Integer>getProperty("k") + "," + row.<Integer>getProperty("d") + "," + keys(row.getProperty("p")));
      }
    }
    assertThat(rows).containsExactly("0,0,[]", "1,1,[1]", "2,2,[1, 2]", "3,3,[1, 2, 3]", "4,4,[1, 2, 3, 4]");
  }

  /**
   * The depth of a row is kept only for a {@code depthAlias:} (issue #13766): every form of an item that declares one still reports
   * it, a multi-hop item the depth of its last sub-item's walk, or of its own when it has one.
   */
  @Test
  void aDepthAliasReportsTheDepthOfTheWalkItNames() {
    createChain("Short", 6);

    final String start = "MATCH {type: Short, as: a, where: (k = 0)}";
    // ON ITS OWN, AND BESIDE A pathAlias
    assertThat(depths(start + ".out('ShortNext'){as: b, while: ($depth < 3), depthAlias: d}")).containsExactly("0,0", "1,1", "2,2",
        "3,3");
    assertThat(depths(start + ".out('ShortNext'){as: b, maxDepth: 2, pathAlias: p, depthAlias: d}")).containsExactly("0,0", "1,1",
        "2,2");
    // THE LAST SUB-ITEM OF A MULTI-HOP ITEM
    assertThat(depths(start + ".(out('ShortNext').out('ShortNext'){while: ($depth < 2)}){as: b, depthAlias: d}"))
        .containsExactly("1,0", "2,1", "3,2");
    // A WHILE SUB-ITEM THAT IS NOT THE LAST ONE NEVER REACHED THE depthAlias
    assertThat(depths(start + ".(out('ShortNext'){while: ($depth < 1)}.out('ShortNext')){as: b, depthAlias: d}"))
        .containsExactly("1,null", "2,null");
    // THE WALK OF THE MULTI-HOP ITEM ITSELF
    assertThat(depths(start + ".(out('ShortNext').out('ShortNext'){while: ($depth < 1)}){as: b, maxDepth: 1, depthAlias: d}"))
        .containsExactly("0,0", "1,1", "2,1");
    // AN OPTIONAL NODE
    assertThat(depths(start + ".out('ShortNext'){as: b, optional: true, maxDepth: 2, depthAlias: d}")).containsExactly("0,0", "1,1",
        "2,2");
  }

  private List<String> depths(final String match) {
    final List<String> rows = new ArrayList<>();
    try (final ResultSet rs = database.query("sql", match + " RETURN b.k AS k, d")) {
      while (rs.hasNext()) {
        final Result row = rs.next();
        rows.add(row.<Integer>getProperty("k") + "," + row.getProperty("d"));
      }
    }
    return rows;
  }

  /**
   * Runs {@code walk} (chain type, chain length -> rows) over a chain and over one of twice its length, each expected to return
   * its length minus {@code missingRows}, and compares the bytes the two allocate.
   */
  private void assertAllocationIsLinear(final ToLongBiFunction<String, Integer> walk, final int missingRows) {
    final ThreadMXBean threads = (ThreadMXBean) ManagementFactory.getThreadMXBean();
    assumeTrue(threads.isThreadAllocatedMemorySupported() && threads.isThreadAllocatedMemoryEnabled(),
        "this JVM does not count the bytes a thread allocates");

    final int small = 4_000;
    final int large = 2 * small;
    createChain("Small", small);
    createChain("Large", large);

    // THE FIRST RUN SETTLES THE CLASS LOADING AND THE PLAN CACHE
    walk.applyAsLong("Small", small);
    final long smallBytes = allocated(threads, () -> assertThat(walk.applyAsLong("Small", small)).isEqualTo(small - missingRows));
    final long largeBytes = allocated(threads, () -> assertThat(walk.applyAsLong("Large", large)).isEqualTo(large - missingRows));
    assertThat(largeBytes).as("bytes allocated by a chain of %d against one of %d (%d against %d)", large, small, largeBytes,
        smallBytes).isLessThan(smallBytes * 13 / 5);
  }

  private long count(final String match) {
    try (final ResultSet rs = database.query("sql", match)) {
      return rs.next().<Number>getProperty("c").longValue();
    }
  }

  private static long allocated(final ThreadMXBean threads, final Runnable work) {
    final long id = Thread.currentThread().threadId();
    final long before = threads.getThreadAllocatedBytes(id);
    work.run();
    return threads.getThreadAllocatedBytes(id) - before;
  }
}
