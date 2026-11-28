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
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #13685: {@code apoc.refactor.mergeNodes} refused a list of fewer than two distinct nodes. APOC (observed on Neo4j 5.26.33)
 * answers the node of a list of one, the node of {@code [n, n]} and no row for {@code []}: neo4j-graphrag's entity resolver merges
 * every group of nodes sharing a value, the groups of one included.
 */
class Issue13685MergeNodesSingleNodeTest extends TestHelper {

  @Test
  void aListOfOneNodeAnswersThatNodeUntouched() {
    run("CREATE (:E {name: 'a', k: 1})-[:R]->(:T)");
    final List<Map<String, Object>> rows = run("MATCH (n:E) WITH collect(n) AS ns "
        + "CALL apoc.refactor.mergeNodes(ns, {properties: 'discard', mergeRels: true}) YIELD node "
        + "RETURN labels(node) AS l, node.name AS name, node.k AS k, count(*) AS c");
    assertThat(rows).hasSize(1);
    assertThat(rows.getFirst().get("l")).isEqualTo(List.of("E"));
    assertThat(rows.getFirst().get("name")).isEqualTo("a");
    assertThat(rows.getFirst().get("k")).isEqualTo(1L);
    assertThat(rows.getFirst().get("c")).isEqualTo(1L);
    // nothing was deleted, nothing was rewired
    assertThat(run("MATCH (:E {name: 'a'})-[r:R]->(:T) RETURN count(r) AS c").getFirst().get("c")).isEqualTo(1L);
    assertThat(run("MATCH (n:E) RETURN count(n) AS c").getFirst().get("c")).isEqualTo(1L);
  }

  @Test
  void theSameNodeTwiceIsOneNode() {
    run("CREATE (:E {name: 'a'})");
    final List<Map<String, Object>> rows = run(
        "MATCH (n:E) WITH n LIMIT 1 WITH [n, n] AS ns CALL apoc.refactor.mergeNodes(ns) YIELD node RETURN node.name AS name");
    assertThat(rows).hasSize(1);
    assertThat(rows.getFirst().get("name")).isEqualTo("a");
    assertThat(run("MATCH (n:E) RETURN count(n) AS c").getFirst().get("c")).isEqualTo(1L);
  }

  @Test
  void anEmptyListAnswersNoRow() {
    assertThat(run("CALL apoc.refactor.mergeNodes([]) YIELD node RETURN node")).isEmpty();
  }

  @Test
  void everyGroupOfASharedValueMergesIncludingTheGroupsOfOne() {
    // the statement of neo4j-graphrag's SinglePropertyExactMatchResolver, in miniature: 'a' x2 and 'b' x1
    run("CREATE (:E {name: 'a'}), (:E {name: 'a'}), (:E {name: 'b'})");
    final List<Map<String, Object>> rows = run("MATCH (e:E) WITH e.name AS name, collect(e) AS entities "
        + "CALL apoc.refactor.mergeNodes(entities, {properties: 'discard', mergeRels: true}) YIELD node "
        + "RETURN node.name AS name ORDER BY name");
    assertThat(rows).extracting(r -> r.get("name")).containsExactly("a", "b");
    assertThat(run("MATCH (n:E) RETURN count(n) AS c").getFirst().get("c")).isEqualTo(2L);
  }

  @Test
  void twoNodesStillMerge() {
    run("CREATE (:E {name: 'a'}), (:E {name: 'a', extra: 1})");
    final List<Map<String, Object>> rows = run("MATCH (n:E) WITH collect(n) AS ns CALL apoc.refactor.mergeNodes(ns) YIELD node RETURN count(node) AS c");
    assertThat(rows.getFirst().get("c")).isEqualTo(1L);
    assertThat(run("MATCH (n:E) RETURN count(n) AS c").getFirst().get("c")).isEqualTo(1L);
  }

  private List<Map<String, Object>> run(final String statement) {
    final List<Map<String, Object>> rows = new ArrayList<>();
    database.transaction(() -> {
      try (final ResultSet rs = database.command("opencypher", statement)) {
        while (rs.hasNext()) {
          final Result r = rs.next();
          final Map<String, Object> row = new java.util.LinkedHashMap<>(r.toMap());
          row.replaceAll((k, v) -> v instanceof Integer i ? Long.valueOf(i) : v);
          rows.add(row);
        }
      }
    });
    return rows;
  }
}
