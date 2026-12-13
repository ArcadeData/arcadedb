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
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.graph.olap.GraphAnalyticalView;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #14711: SQL MATCH over a Graph Analytical View answered a hop between two bound aliases with one row per
 * connected pair, losing parallel edges. A pattern hop matches once per edge, with or without the view.
 */
class Issue14711MatchGavParallelEdgesTest extends TestHelper {

  private static final String[] STATEMENTS = {
      "MATCH {type:P, as:a}.out('K'){as:b}, {as:a}.out('K'){as:b} RETURN a.n, b.n",
      "MATCH {type:P, as:a}.out('K'){as:b}.in('K'){as:a} RETURN a.n, b.n",
      "MATCH {type:P, as:a}.in('K'){as:b}, {as:a}.in('K'){as:b} RETURN a.n, b.n",
      "MATCH {type:P, as:a}.in('K'){as:b}.out('K'){as:a} RETURN a.n, b.n",
      "MATCH {type:P, as:a}.both('K'){as:b}, {as:a}.both('K'){as:b} RETURN a.n, b.n",
      "MATCH {type:P, as:a}.both('K'){as:b}.both('K'){as:a} RETURN a.n, b.n" };

  @Test
  void parallelEdgesCountOncePerEdgeWithTheView() {
    createGraph(false);

    final long[] withoutView = countAll();
    // Each of the 2 first-hop bindings is joined by 2 edges in the second hop: 2 x 2
    assertThat(withoutView[0]).isEqualTo(4L);
    assertThat(withoutView[1]).isEqualTo(4L);

    assertSameCountsWithView(withoutView);
  }

  @Test
  void selfLoopsCountTheSameWithTheView() {
    createGraph(true);
    final long[] withoutView = countAll();
    assertThat(withoutView[0]).isEqualTo(6L);
    // both() reaches a self-loop from each of its two adjacency lists
    assertThat(withoutView[4]).isEqualTo(22L);
    assertSameCountsWithView(withoutView);
  }

  private void createGraph(final boolean withLoops) {
    database.getSchema().createVertexType("P");
    database.getSchema().createEdgeType("K");
    database.transaction(() -> {
      final MutableVertex one = database.newVertex("P").set("n", 1).save();
      final MutableVertex two = database.newVertex("P").set("n", 2).save();
      one.newEdge("K", two);
      one.newEdge("K", two);
      if (withLoops) {
        one.newEdge("K", one);
        two.newEdge("K", one);
      }
    });
  }

  private void assertSameCountsWithView(final long[] withoutView) {
    // The builder registers the view as a traversal provider, a bare new GraphAnalyticalView(database) does not
    final GraphAnalyticalView gav = GraphAnalyticalView.builder(database).withVertexTypes("P").withEdgeTypes("K").build();
    try {
      assertThat(gav.isReady()).isTrue();
      final long[] withView = countAll();
      for (int i = 0; i < STATEMENTS.length; i++)
        assertThat(withView[i]).as(STATEMENTS[i]).isEqualTo(withoutView[i]);
    } finally {
      gav.drop();
    }
  }

  private long[] countAll() {
    final long[] counts = new long[STATEMENTS.length];
    database.transaction(() -> {
      for (int i = 0; i < STATEMENTS.length; i++)
        try (final ResultSet rs = database.query("sql", STATEMENTS[i])) {
          counts[i] = rs.stream().count();
        }
    });
    return counts;
  }
}
