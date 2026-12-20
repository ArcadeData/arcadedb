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
import java.util.Collections;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * Every row of a TRAVERSE carries its {@code $path} and {@code $stack}, and a row used to copy both lists of the row it was
 * reached from: a traversal of a chain of n records allocated two lists of up to n slots per row, n squared slots in all, and a
 * caller that kept the rows held them all (30,000 collected rows of a chain ran a 2GB heap out of memory). A row now shares the
 * hops of its parent.
 * <p>
 * The cost is measured in the bytes the thread allocates, not in time: doubling the chain must double them, where copying the
 * lists quadruples them.
 */
class TraversePathSharingTest extends TestHelper {
  private static final List<String> STRATEGIES = List.of("DEPTH_FIRST", "BREADTH_FIRST");

  private final List<RID> chain = new ArrayList<>();

  private void createChain(final String type, final int length) {
    database.command("sql", "CREATE VERTEX TYPE " + type);
    database.command("sql", "CREATE EDGE TYPE " + type + "Next");
    database.transaction(() -> {
      MutableVertex previous = null;
      for (int i = 0; i < length; i++) {
        final MutableVertex v = database.newVertex(type).set("k", i).save();
        chain.add(v.getIdentity());
        if (previous != null)
          previous.newEdge(type + "Next", v);
        previous = v;
      }
    });
  }

  @Test
  void aTraversalOfAChainAllocatesInProportionToItsLength() {
    final ThreadMXBean threads = (ThreadMXBean) ManagementFactory.getThreadMXBean();
    assumeTrue(threads.isThreadAllocatedMemorySupported() && threads.isThreadAllocatedMemoryEnabled(),
        "this JVM does not count the bytes a thread allocates");

    final int small = 3_000;
    createChain("Small", small);
    createChain("Large", 2 * small);

    for (final String strategy : STRATEGIES) {
      // THE FIRST RUN SETTLES THE CLASS LOADING AND THE PLAN CACHE
      count("Small", strategy);
      final long smallBytes = allocated(threads, () -> assertThat(count("Small", strategy)).isEqualTo(small));
      final long largeBytes = allocated(threads, () -> assertThat(count("Large", strategy)).isEqualTo(2L * small));

      assertThat(largeBytes).as("%s: bytes allocated by a chain of %d against one of %d (%d against %d)", strategy, 2 * small, small,
          largeBytes, smallBytes).isLessThan(smallBytes * 13 / 5);
    }
  }

  @Test
  void thePathAndTheStackOfEveryRowStillListTheHopsFromTheEntryPoint() {
    final int length = 40;
    createChain("Hop", length);

    for (final String strategy : STRATEGIES) {
      final String sql = "SELECT $path AS p, $stack AS s, $depth AS d FROM (TRAVERSE out('HopNext') FROM " + chain.getFirst()
          + " STRATEGY " + strategy + ")";
      int rows = 0;
      try (final ResultSet rs = database.query("sql", sql)) {
        while (rs.hasNext()) {
          final Result row = rs.next();
          final int depth = row.<Number>getProperty("d").intValue();
          final List<Object> path = row.getProperty("p");
          final List<Object> stack = row.getProperty("s");

          assertThat(path).as("%s path at depth %d", strategy, depth).containsExactlyElementsOf(chain.subList(0, depth + 1));
          final List<RID> reversed = new ArrayList<>(chain.subList(0, depth + 1));
          Collections.reverse(reversed);
          assertThat(stack).as("%s stack at depth %d", strategy, depth).containsExactlyElementsOf(reversed);
          assertThat(path.get(depth)).isEqualTo(chain.get(depth));
          assertThat(path.size()).isEqualTo(depth + 1);
          rows++;
        }
      }
      assertThat(rows).as(strategy).isEqualTo(length);
    }
  }

  @Test
  void aRowKeptByTheCallerKeepsItsOwnPathWhileTheTraversalGoesOn() {
    createChain("Kept", 30);

    final List<Result> kept = new ArrayList<>();
    try (final ResultSet rs = database.query("sql", "TRAVERSE out('KeptNext') FROM " + chain.getFirst())) {
      while (rs.hasNext())
        kept.add(rs.next());
    }
    assertThat(kept).hasSize(30);
    for (int depth = 0; depth < kept.size(); depth++) {
      final List<?> path = (List<?>) kept.get(depth).getMetadata("$path");
      assertThat(path).hasSize(depth + 1);
      assertThat(path.getFirst()).isEqualTo(chain.getFirst());
      assertThat(path.getLast()).isEqualTo(chain.get(depth));
      assertThat(kept.get(depth).<Number>getProperty("$depth")).isEqualTo(depth);
    }
  }

  private long count(final String type, final String strategy) {
    try (final ResultSet rs = database.query("sql",
        "SELECT count(*) AS c FROM (TRAVERSE out('" + type + "Next') FROM (SELECT FROM " + type + " WHERE k = 0) STRATEGY " + strategy + ")")) {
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
