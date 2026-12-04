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
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #14747: a label write rewrites the vertex under a new RID, and with a write clause after the grouping the write hands
 * its rows out one at a time, so the rows a grouping receives hold one node under its old RID (rows handed out before a later
 * row relabelled it) and under the new one (rows after). The grouping keyed by RID and split the node into several groups.
 * Neo4j 5.26 answers one group per node.
 */
class Issue14747GroupAfterRelabelTest extends TestHelper {

  @BeforeEach
  void createGraph() {
    database.transaction(() -> database.command("opencypher", """
        CREATE (a:Person {name:'a'}), (b:Person {name:'b'}), (c:Person {name:'c'}),
               (a)-[:KNOWS]->(b), (b)-[:KNOWS]->(c), (c)-[:KNOWS]->(b)"""));
  }

  @Test
  void countPerNodeThenSetIsOneGroupPerNode() {
    final Map<String, Object> byName = byName(
        "MATCH (p:Person)-[:KNOWS]->(f) SET p:Active WITH f, count(*) AS c SET f.followers = c RETURN f.name AS name, c", "c");
    assertThat(byName).isEqualTo(Map.of("b", 2L, "c", 1L));

    final Map<String, Object> stored = byName("MATCH (n:Person) WHERE n.followers IS NOT NULL RETURN n.name AS name, n.followers AS v", "v");
    assertThat(stored).isEqualTo(Map.of("b", 2L, "c", 1L));
    assertThat(count("MATCH (n:Active) RETURN count(n) AS c")).isEqualTo(3L);
  }

  @Test
  void collectPerNodeThenSetIsOneGroupPerNode() {
    final Map<String, Object> byName = byName(
        "MATCH (p:Person)-[:KNOWS]->(f) SET p:Active WITH f, collect(p.name) AS ps SET f.n = size(ps) RETURN f.name AS name, size(ps) AS s",
        "s");
    assertThat(byName).isEqualTo(Map.of("b", 2L, "c", 1L));

    final Map<String, Object> stored = byName("MATCH (n:Person) WHERE n.n IS NOT NULL RETURN n.name AS name, n.n AS v", "v");
    assertThat(stored).isEqualTo(Map.of("b", 2L, "c", 1L));
  }

  @Test
  void multiKeyGroupThenSetIsOneGroupPerNode() {
    final Map<String, Object> byName = byName(
        "MATCH (p:Person)-[:KNOWS]->(f) SET p:Active WITH f.name AS name, f, count(*) AS c SET f.followers = c RETURN name, c", "c");
    assertThat(byName).isEqualTo(Map.of("b", 2L, "c", 1L));

    final Map<String, Object> stored = byName("MATCH (n:Person) WHERE n.followers IS NOT NULL RETURN n.name AS name, n.followers AS v", "v");
    assertThat(stored).isEqualTo(Map.of("b", 2L, "c", 1L));
  }

  @Test
  void removeLabelThenGroupThenSetIsOneGroupPerNode() {
    final Map<String, Object> byName = byName(
        "MATCH (p:Person)-[:KNOWS]->(f) REMOVE p:Person WITH f, count(*) AS c SET f.followers = c RETURN f.name AS name, c", "c");
    assertThat(byName).isEqualTo(Map.of("b", 2L, "c", 1L));

    final Map<String, Object> stored = byName("MATCH (n) WHERE n.followers IS NOT NULL RETURN n.name AS name, n.followers AS v", "v");
    assertThat(stored).isEqualTo(Map.of("b", 2L, "c", 1L));
  }

  @Test
  void groupThenCreateCreatesOnePerNode() {
    final Map<String, Object> byName = byName(
        "MATCH (p:Person)-[:KNOWS]->(f) SET p:Active WITH f, count(*) AS c CREATE (:Log {name: f.name, c: c}) RETURN f.name AS name, c",
        "c");
    assertThat(byName).isEqualTo(Map.of("b", 2L, "c", 1L));

    assertThat(count("MATCH (l:Log) RETURN count(l) AS c")).isEqualTo(2L);
    final Map<String, Object> stored = byName("MATCH (l:Log) RETURN l.name AS name, l.c AS v", "v");
    assertThat(stored).isEqualTo(Map.of("b", 2L, "c", 1L));
  }

  @Test
  void minMaxAvgPerNodeThenSetIsOneGroupPerNode() {
    final Map<String, Object> byName = byName("""
        MATCH (p:Person)-[:KNOWS]->(f) SET p:Active
        WITH f, min(p.name) AS lo, max(p.name) AS hi, avg(size(p.name)) AS av
        SET f.range = lo + '-' + hi
        RETURN f.name AS name, lo + '-' + hi + '-' + av AS v""", "v");
    assertThat(byName).isEqualTo(Map.of("b", "a-c-1.0", "c", "b-b-1.0"));

    final Map<String, Object> stored = byName("MATCH (n:Person) WHERE n.range IS NOT NULL RETURN n.name AS name, n.range AS v", "v");
    assertThat(stored).isEqualTo(Map.of("b", "a-c", "c", "b-b"));
  }

  /** The second reproduction of the issue: a cross product ordered before the label write, grouped and created after it. */
  @Test
  void crossProductGroupThenCreateCreatesOnePerNode() {
    database.transaction(() -> database.command("opencypher", "CREATE (:N {id: 1}), (:N {id: 2}), (:N {id: 3})"));

    final Map<Object, Object> byId = new HashMap<>();
    database.transaction(() -> {
      try (final ResultSet rs = database.command("opencypher", """
          MATCH (x:N), (y:N) WITH x, y ORDER BY x.id, y.id SET x:C
          WITH y, count(*) AS c ORDER BY y.id CREATE (:L {id: y.id, c: c})
          RETURN y.id AS id, c""")) {
        while (rs.hasNext()) {
          final Result row = rs.next();
          final Object previous = byId.put(((Number) row.getProperty("id")).longValue(), ((Number) row.getProperty("c")).longValue());
          assertThat(previous).as("id answered twice: " + row.getProperty("id")).isNull();
        }
      }
    });
    assertThat(byId).isEqualTo(Map.of(1L, 3L, 2L, 3L, 3L, 3L));
    assertThat(count("MATCH (l:L) RETURN count(l) AS c")).isEqualTo(3L);
    assertThat(count("MATCH (l:L) WHERE l.c = 3 RETURN count(l) AS c")).isEqualTo(3L);
  }

  /** Control: without the trailing write the grouping drained its input before any later clause ran, and was right already. */
  @Test
  void withoutTheTrailingWriteTheGroupingWasAlreadyRight() {
    final Map<String, Object> byName = byName("MATCH (p:Person)-[:KNOWS]->(f) SET p:Active WITH f, count(*) AS c RETURN f.name AS name, c",
        "c");
    assertThat(byName).isEqualTo(Map.of("b", 2L, "c", 1L));
  }

  /** Every row as name to value; a name answered twice fails, since that is the split this issue is about. */
  private Map<String, Object> byName(final String query, final String valueColumn) {
    final Map<String, Object> byName = new HashMap<>();
    database.transaction(() -> {
      try (final ResultSet rs = database.command("opencypher", query)) {
        while (rs.hasNext()) {
          final Result row = rs.next();
          final Object value = row.getProperty(valueColumn);
          final Object previous = byName.put(row.getProperty("name"), value instanceof Number n ? (Object) n.longValue() : value);
          assertThat(previous).as("name answered twice: " + row.getProperty("name")).isNull();
        }
      }
    });
    return byName;
  }

  private long count(final String query) {
    final List<Result> rows = database.query("opencypher", query).stream().toList();
    return ((Number) rows.getFirst().getProperty("c")).longValue();
  }
}
