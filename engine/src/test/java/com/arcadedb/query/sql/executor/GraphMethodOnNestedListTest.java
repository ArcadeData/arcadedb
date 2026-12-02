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
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * out(), outE(), in(), inV() ... on a list of lists: the nested branch of {@code SQLQueryEngine.foreachRecord} cast every inner element to
 * Identifiable, so {@code [[3]].outE()} ended in a ClassCastException where the flat list {@code [3].outE()} answers an empty list.
 */
class GraphMethodOnNestedListTest extends TestHelper {

  @Test
  void aNestedListOfValuesThatAreNoRecordsAnswersLikeAFlatOne() {
    for (final String sql : new String[] { "SELECT [[3]].outE() AS r", "SELECT [[1, 'a']].inV() AS r", "SELECT [[3], [4]].out('E') AS r" }) {
      try (final ResultSet rs = database.query("sql", sql)) {
        assertThat(rs.next().<Object>getProperty("r")).as(sql).isNotNull();
      }
    }
  }

  @Test
  void aNestedListOfRecordsKeepsMovingAlongTheEdges() {
    database.getSchema().createVertexType("V");
    database.getSchema().createEdgeType("E");
    database.transaction(() -> {
      final MutableVertex a = database.newVertex("V").set("name", "a").save();
      final MutableVertex b = database.newVertex("V").set("name", "b").save();
      a.newEdge("E", b).save();
    });
    final String rid = database.query("sql", "SELECT @rid AS r FROM V WHERE name = 'a'").next().getProperty("r").toString();

    try (final ResultSet rs = database.query("sql", "SELECT [[" + rid + ", 7]].out('E').name AS r")) {
      assertThat(rs.next().<Object>getProperty("r").toString()).contains("b");
    }
  }
}
