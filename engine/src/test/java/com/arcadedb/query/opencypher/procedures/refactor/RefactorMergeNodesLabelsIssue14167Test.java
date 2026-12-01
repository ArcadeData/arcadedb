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
package com.arcadedb.query.opencypher.procedures.refactor;

import com.arcadedb.TestHelper;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #14167: {@code apoc.refactor.mergeNodes} puts the labels of every absorbed node on the survivor, as APOC does, so a query
 * for an absorbed node's label finds the merged node. Every expected answer is what APOC core 5.26.34 on Neo4j 5.26.34 returned for
 * the same call over the same graph.
 */
class RefactorMergeNodesLabelsIssue14167Test extends TestHelper {
  @Override
  protected void beginTest() {
    database.transaction(() -> database.command("opencypher",
        "CREATE (a:P {id: 1, name: 'a', x: 1, tags: [1]}), (b:Q {id: 2, name: 'b', y: 2, tags: [2]}), (c:R {id: 3, name: 'c'}), "
            + "(a)-[:T {w: 1}]->(c), (b)-[:T {w: 2}]->(c), (c)-[:U]->(a), (c)-[:U]->(b), (a)-[:S]->(b), (b)-[:V]->(b)"));
  }

  @Test
  void theSurvivorCarriesTheLabelsOfTheAbsorbedNode() {
    assertThat(merge("[a, b]")).containsExactly("2|P,Q");
    assertThat(nodeCount()).isEqualTo(2);
    assertThat(labelCounts()).containsExactly("P=1", "Q=1", "R=1");
    assertThat(relationships()).containsExactly("S 2>2", "T 2>3", "T 2>3", "U 3>2", "U 3>2", "V 2>2");
  }

  @Test
  void theFirstNodeIsTheSurvivorWhicheverItIs() {
    assertThat(merge("[b, a]")).containsExactly("1|P,Q");
    assertThat(labelCounts()).containsExactly("P=1", "Q=1", "R=1");
    assertThat(relationships()).containsExactly("S 1>1", "T 1>3", "T 1>3", "U 3>1", "U 3>1", "V 1>1");
  }

  @Test
  void aNodeOfAnotherLabelMergedIntoTheFirst() {
    assertThat(merge("[a, c]")).containsExactly("3|P,R");
    assertThat(labelCounts()).containsExactly("P=1", "Q=1", "R=1");
    assertThat(relationships()).containsExactly("S 3>2", "T 2>3", "T 3>3", "U 3>2", "U 3>3", "V 2>2");
  }

  @Test
  void threeNodesOfThreeLabels() {
    assertThat(merge("[a, b, c]")).containsExactly("3|P,Q,R");
    assertThat(nodeCount()).isEqualTo(1);
    assertThat(labelCounts()).containsExactly("P=1", "Q=1", "R=1");
    assertThat(relationships()).containsExactly("S 3>3", "T 3>3", "T 3>3", "U 3>3", "U 3>3", "V 3>3");
  }

  @Test
  void aQueryForTheAbsorbedLabelFindsTheMergedNode() {
    merge("[a, b]");

    assertThat(count("MATCH (n:Q) RETURN count(n) AS c")).isEqualTo(1);
    assertThat(count("MATCH (n:P:Q) RETURN count(n) AS c")).isEqualTo(1);
    assertThat(count("MATCH (n:P) RETURN count(n) AS c")).isEqualTo(1);
  }

  @Test
  void theMergedNodeCanBeUsedByTheClausesAfterTheCall() {
    final List<String> rows = new ArrayList<>();
    database.transaction(() -> {
      try (final ResultSet rs = database.command("opencypher",
          "MATCH (a:P {id: 1}), (b:Q {id: 2}) CALL apoc.refactor.mergeNodes([a, b]) YIELD node "
              + "SET node.merged = true WITH node MATCH (node)-[:T]->(c:R) RETURN node.id AS id, node.merged AS m, count(c) AS tc")) {
        while (rs.hasNext()) {
          final Result row = rs.next();
          rows.add(row.getProperty("id") + "|" + row.getProperty("m") + "|" + row.getProperty("tc"));
        }
      }
    });

    assertThat(rows).containsExactly("2|true|2");
    assertThat(count("MATCH (n:Q {merged: true}) RETURN count(n) AS c")).isEqualTo(1);
  }

  @Test
  void nodesOfTheSameLabelNeedNoRelabelAndKeepTheirIdentity() {
    database.transaction(() -> database.command("opencypher", "CREATE (:P {id: 10}), (:P {id: 11})"));
    final long before = count("MATCH (n:P {id: 10}) RETURN count(n) AS c");

    database.transaction(() -> {
      try (final ResultSet rs = database.command("opencypher", "MATCH (a:P {id: 10}), (b:P {id: 11}) CALL apoc.refactor.mergeNodes([a, b]) YIELD node RETURN node")) {
        rs.next();
      }
    });

    assertThat(before).isEqualTo(1);
    assertThat(count("MATCH (n:P) WHERE n.id >= 10 RETURN count(n) AS c")).isEqualTo(1);
    assertThat(count("MATCH (n:P:Q) WHERE n.id >= 10 RETURN count(n) AS c")).isZero();
  }

  private List<String> merge(final String nodes) {
    final List<String> rows = new ArrayList<>();
    database.transaction(() -> {
      try (final ResultSet rs = database.command("opencypher",
          "MATCH (a:P {id: 1}), (b:Q {id: 2}), (c:R {id: 3}) CALL apoc.refactor.mergeNodes(" + nodes + ", {}) YIELD node "
              + "RETURN node.id AS id, labels(node) AS labels")) {
        while (rs.hasNext()) {
          final Result row = rs.next();
          final List<String> labels = new ArrayList<>(row.<List<String>>getProperty("labels"));
          labels.sort(null);
          rows.add(row.getProperty("id") + "|" + String.join(",", labels));
        }
      }
    });
    return rows;
  }

  private long nodeCount() {
    return count("MATCH (n) RETURN count(n) AS c");
  }

  private long count(final String query) {
    try (final ResultSet rs = database.query("opencypher", query)) {
      return rs.next().<Number>getProperty("c").longValue();
    }
  }

  private List<String> labelCounts() {
    final List<String> rows = new ArrayList<>();
    try (final ResultSet rs = database.query("opencypher", "MATCH (n) UNWIND labels(n) AS l RETURN l, count(*) AS c ORDER BY l")) {
      while (rs.hasNext()) {
        final Result row = rs.next();
        rows.add(row.getProperty("l") + "=" + row.<Number>getProperty("c").longValue());
      }
    }
    return rows;
  }

  private List<String> relationships() {
    final List<String> rows = new ArrayList<>();
    try (final ResultSet rs = database.query("opencypher", "MATCH (x)-[r]->(y) RETURN type(r) AS t, x.id AS x, y.id AS y ORDER BY t, x, y")) {
      while (rs.hasNext()) {
        final Result row = rs.next();
        rows.add(row.getProperty("t") + " " + row.getProperty("x") + ">" + row.getProperty("y"));
      }
    }
    return rows;
  }
}
