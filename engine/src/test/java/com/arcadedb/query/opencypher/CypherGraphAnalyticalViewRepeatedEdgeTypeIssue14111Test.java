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
import com.arcadedb.graph.GraphTraversalProviderRegistry;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.graph.olap.GraphAnalyticalView;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Regression tests for issue #14111: a relationship type list that repeats a type ({@code -[:R|R]->}) walked that type's slice of
 * a Graph Analytical View once per repetition, so every neighbour came out twice. The answer must be the one the list without
 * the repetition gives, with and without the view: a type list is a set.
 */
class CypherGraphAnalyticalViewRepeatedEdgeTypeIssue14111Test extends TestHelper {
  @Override
  protected void beginTest() {
    database.transaction(() -> {
      database.getSchema().createVertexType("A");
      database.getSchema().createVertexType("B");
      database.getSchema().createEdgeType("R");
      database.getSchema().createEdgeType("S");

      final List<MutableVertex> nodes = new ArrayList<>();
      for (int i = 0; i < 8; i++)
        nodes.add(database.newVertex(i < 5 ? "A" : "B").set("id", i).save());

      // forward, reciprocal, parallel and self-loop edges of both types
      final int[][] r = { { 0, 1 }, { 0, 5 }, { 0, 5 }, { 1, 0 }, { 1, 1 }, { 2, 6 }, { 5, 0 }, { 6, 7 }, { 3, 3 }, { 4, 5 } };
      final int[][] s = { { 0, 5 }, { 1, 6 }, { 6, 1 }, { 2, 2 }, { 5, 5 }, { 0, 1 } };
      for (final int[] e : r)
        nodes.get(e[0]).newEdge("R", nodes.get(e[1])).save();
      for (final int[] e : s)
        nodes.get(e[0]).newEdge("S", nodes.get(e[1])).save();
    });
  }

  @Test
  void repeatedTypeAnswersAsTheSetWithoutTheView() {
    assertRepeatedTypesAnswerAsTheSet();
  }

  @Test
  void repeatedTypeAnswersAsTheSetThroughTheView() {
    final GraphAnalyticalView view = GraphAnalyticalView.builder(database)
        .withName("repeated14111")
        .withVertexTypes("A", "B")
        .withEdgeTypes("R", "S")
        .build();
    try {
      assertThat(GraphTraversalProviderRegistry.awaitAll(database, 30, TimeUnit.SECONDS)).isTrue();
      assertThat(GraphTraversalProviderRegistry.findProvider(database, "R", "S")).isNotNull();
      assertRepeatedTypesAnswerAsTheSet();
    } finally {
      view.drop();
    }
  }

  private void assertRepeatedTypesAnswerAsTheSet() {
    final String[][] pairs = {
        { "MATCH (a:A)-[:R|R]->(b) RETURN a.id AS a, b.id AS b", "MATCH (a:A)-[:R]->(b) RETURN a.id AS a, b.id AS b" },
        { "MATCH (a:A)-[:R|S|S]->(b) RETURN a.id AS a, b.id AS b", "MATCH (a:A)-[:R|S]->(b) RETURN a.id AS a, b.id AS b" },
        { "MATCH (a:A)-[:S|R|S]->(b:B) RETURN a.id AS a, b.id AS b", "MATCH (a:A)-[:S|R]->(b:B) RETURN a.id AS a, b.id AS b" },
        { "MATCH (a:A)<-[:R|R]-(b) RETURN a.id AS a, b.id AS b", "MATCH (a:A)<-[:R]-(b) RETURN a.id AS a, b.id AS b" },
        { "MATCH (a:A)-[:R|R]-(b:B) RETURN a.id AS a, b.id AS b", "MATCH (a:A)-[:R]-(b:B) RETURN a.id AS a, b.id AS b" },
        { "MATCH (a:A)-[:R|R]->(a) RETURN a.id AS a, a.id AS b", "MATCH (a:A)-[:R]->(a) RETURN a.id AS a, a.id AS b" },
        { "MATCH (a:A)-[:R|R]->(b:B)-[:S|S]->(c) RETURN a.id AS a, b.id AS b, c.id AS c",
            "MATCH (a:A)-[:R]->(b:B)-[:S]->(c) RETURN a.id AS a, b.id AS b, c.id AS c" },
        { "MATCH (a:A {id: 0})-[:R|R]->(b) RETURN a.id AS a, b.id AS b", "MATCH (a:A {id: 0})-[:R]->(b) RETURN a.id AS a, b.id AS b" },
        { "MATCH (a:A)-[:R|R*1..2]->(b) RETURN a.id AS a, b.id AS b", "MATCH (a:A)-[:R*1..2]->(b) RETURN a.id AS a, b.id AS b" },
        { "MATCH (a:A)-[:R|R]->(b) RETURN count(*) AS a, count(DISTINCT b) AS b", "MATCH (a:A)-[:R]->(b) RETURN count(*) AS a, count(DISTINCT b) AS b" },
        { "MATCH (a)-[:R|R]->(b) RETURN count(b) AS a, count(DISTINCT a) AS b", "MATCH (a)-[:R]->(b) RETURN count(b) AS a, count(DISTINCT a) AS b" },
    };
    for (final String[] pair : pairs) {
      final List<String> expected = rowsOf(pair[1]);
      assertThat(expected).as(pair[1]).isNotEmpty();
      assertThat(rowsOf(pair[0])).as(pair[0]).isEqualTo(expected);
    }
  }

  private List<String> rowsOf(final String query) {
    final List<String> rows = new ArrayList<>();
    try (final ResultSet rs = database.query("opencypher", query)) {
      while (rs.hasNext()) {
        final Result row = rs.next();
        final StringBuilder text = new StringBuilder();
        for (final String name : row.getPropertyNames())
          text.append(name).append('=').append((Object) row.getProperty(name)).append(' ');
        rows.add(text.toString());
      }
    }
    Collections.sort(rows);
    return rows;
  }
}
