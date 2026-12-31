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
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.query.sql.parser.LocalResultSet;
import com.arcadedb.query.sql.parser.MatchStatement;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Once its traverser and its upstream batch were exhausted, {@code MatchStep.fetchNext} probed the drained batch of the previous step and then
 * a fresh one, and each probe of a drained {@code MatchStep} re-ran its own end-of-data check, again probing its own previous step twice.
 * Detecting the end of an n-hop chain cost 2^n, even on a single path answering one row.
 */
class MatchChainEndOfDataTest extends TestHelper {

  private static final int HOPS = 20;

  @Override
  protected void beginTest() {
    database.getSchema().createVertexType("N");
    database.getSchema().createEdgeType("E");
  }

  // Regression: #14853
  @Test
  void theEndOfAChainIsDetectedOncePerHop() {
    chain(HOPS + 5);
    final String match = chainMatch(HOPS);
    final MatchStatement statement = (MatchStatement) ((DatabaseInternal) database).getStatementCache().get(match);
    final BasicCommandContext context = new BasicCommandContext();
    context.setDatabase(database);
    final InternalExecutionPlan plan = new MatchExecutionPlanner(statement).createExecutionPlan(context);

    // count the probes the first hop makes on the root step: one MATCH step per hop, the first one reads the root
    MatchStep firstHop = null;
    int hops = 0;
    for (final ExecutionStep step : plan.getSteps())
      if (step instanceof MatchStep matchStep) {
        if (firstHop == null)
          firstHop = matchStep;
        hops++;
      }
    assertThat(hops).isEqualTo(HOPS);
    final CountingStep counter = new CountingStep(context);
    counter.setPrevious(firstHop.getPrev());
    firstHop.setPrevious(counter);

    final List<Integer> rows = new ArrayList<>();
    try (final ResultSet rs = new LocalResultSet(plan)) {
      while (rs.hasNext())
        rows.add(rs.next().<Integer>getProperty("k"));
    }
    assertThat(rows).containsExactly(HOPS);
    // before the fix the root was probed about 2^HOPS times (over a million); the end of data is now found once per hop
    assertThat(counter.probes).isLessThan(10 * HOPS);
  }

  // Regression: #14853
  /** A hang detector, not a latency bound: before the fix this chain took about 2^40 probes. */
  @Test
  @Timeout(value = 5, unit = TimeUnit.MINUTES)
  void aLongChainAnswersItsRow() {
    chain(45);
    assertThat(column(chainMatch(40), "k")).containsExactly(40);
  }

  // Regression: #14853
  @Test
  void aBranchingPatternAnswersEveryRow() {
    // a binary tree of depth 6: 2^d vertices at depth d, every root-to-depth-d path is one row
    database.transaction(() -> {
      final List<MutableVertex> level = new ArrayList<>();
      level.add(database.newVertex("N").set("k", 0).set("d", 0).save());
      int k = 1;
      for (int d = 1; d <= 6; d++) {
        final List<MutableVertex> next = new ArrayList<>();
        for (final MutableVertex parent : level)
          for (int c = 0; c < 2; c++) {
            final MutableVertex child = database.newVertex("N").set("k", k++).set("d", d).save();
            parent.newEdge("E", child).save();
            next.add(child);
          }
        level.clear();
        level.addAll(next);
      }
    });
    final String root = "MATCH {type: N, as: a0, where: (d = 0)}";
    assertThat(column(root + ".out('E'){as: a1}.out('E'){as: a2}.out('E'){as: a3}.out('E'){as: a4} RETURN a4.k AS k", "k"))
        .hasSize(16).doesNotHaveDuplicates();
    assertThat(column(root + ".out('E'){as: a1}.out('E'){as: a2}.out('E'){as: a3}.out('E'){as: a4}.out('E'){as: a5}.out('E'){as: a6}"
        + ".out('E'){as: a7} RETURN a7.k AS k", "k")).isEmpty();
    // the last hop is optional: the leaves at depth 6 have no child and keep their row with a null a7
    assertThat(column(root + ".out('E'){as: a1}.out('E'){as: a2}.out('E'){as: a3}.out('E'){as: a4}.out('E'){as: a5}.out('E'){as: a6}"
        + ".out('E'){as: a7, optional: true} RETURN a6.k AS k", "k")).hasSize(64).doesNotHaveDuplicates();
    assertThat(column(root + ".out('E'){as: a, while: (true), maxDepth: 6} RETURN a.k AS k", "k")).hasSize(127).doesNotHaveDuplicates();
    // NOT: depth-5 vertices whose children have no child, i.e. every depth-5 vertex
    assertThat(column(root + ".out('E'){as: a1}.out('E'){as: a2}.out('E'){as: a3}.out('E'){as: a4}.out('E'){as: a5}, NOT {as: a5}"
        + ".out('E'){}.out('E'){} RETURN a5.k AS k", "k")).hasSize(32).doesNotHaveDuplicates();
    // two disjoint chains: every depth-2 vertex paired with every depth-3 vertex, the second level replayed per outer row
    assertThat(column(root + ".out('E'){as: a1}.out('E'){as: a2}, {type: N, as: b0, where: (d = 1)}.out('E'){as: b1}.out('E'){as: b2}"
        + " RETURN a2.k AS k", "k")).hasSize(4 * 8);
  }

  private void chain(final int vertices) {
    database.transaction(() -> {
      MutableVertex prev = null;
      for (int i = 0; i < vertices; i++) {
        final MutableVertex v = database.newVertex("N").set("k", i).save();
        if (prev != null)
          prev.newEdge("E", v).save();
        prev = v;
      }
    });
  }

  private static String chainMatch(final int hops) {
    final StringBuilder sb = new StringBuilder("MATCH {type: N, as: a0, where: (k = 0)}");
    for (int i = 1; i <= hops; i++)
      sb.append(".out('E'){as: a").append(i).append('}');
    return sb.append(" RETURN a").append(hops).append(".k AS k").toString();
  }

  private List<Integer> column(final String query, final String name) {
    final List<Integer> out = new ArrayList<>();
    try (final ResultSet rs = database.query("sql", query)) {
      while (rs.hasNext())
        out.add(rs.next().<Integer>getProperty(name));
    }
    return out;
  }

  /** Passes the rows of the previous step through, counting how often its result sets are asked for a next row. */
  private static final class CountingStep extends AbstractExecutionStep {
    private int probes;

    private CountingStep(final CommandContext context) {
      super(context);
    }

    @Override
    public ResultSet syncPull(final CommandContext context, final int nRecords) {
      final ResultSet source = getPrev().syncPull(context, nRecords);
      return new ResultSet() {
        @Override
        public boolean hasNext() {
          probes++;
          return source.hasNext();
        }

        @Override
        public Result next() {
          return source.next();
        }

        @Override
        public void close() {
          source.close();
        }
      };
    }
  }
}
