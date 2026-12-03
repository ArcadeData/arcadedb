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
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Regression test for issue #14038: a node or relationship pattern of a read clause whose property map repeats a key kept the
 * LAST entry only ({@code MATCH (b:B {id: 1, id: 2})} returned the node with {@code id = 2}), where Neo4j reads every entry of
 * the map as a predicate, so a repeated key is a conjunction and {@code {id: 1, id: 2}} matches nothing. A write clause keeps the
 * last value, as Neo4j does.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class Issue14038RepeatedPropertyKeyTest extends TestHelper {
  @Override
  protected void beginTest() {
    database.transaction(() -> {
      database.command("opencypher", "CREATE (:B {id: 1, ci: 2}), (:B {id: 2, ci: 2}), (:B {id: 3, ci: 1})");
      database.command("opencypher", "MATCH (a:B {id: 1}), (b:B {id: 2}) CREATE (a)-[:R {w: 1}]->(b)");
    });
  }

  @Test
  void aRepeatedKeyWithDifferentLiteralsMatchesNothing() {
    assertThat(ids("MATCH (b:B {id: 1, id: 2}) RETURN b.id AS v")).isEmpty();
    assertThat(ids("MATCH (b:B {id: 2, id: 1}) RETURN b.id AS v")).isEmpty();
  }

  @Test
  void aRepeatedKeyWithTheSameLiteralStillMatches() {
    assertThat(ids("MATCH (b:B {id: 1, id: 1}) RETURN b.id AS v")).containsExactly(1L);
  }

  @Test
  void aRepeatedKeyIsAConjunctionWithTheOtherKeys() {
    assertThat(ids("MATCH (b:B {id: 1, ci: 2, id: 1}) RETURN b.id AS v")).containsExactly(1L);
    assertThat(ids("MATCH (b:B {id: 1, ci: 3, id: 1}) RETURN b.id AS v")).isEmpty();
  }

  @Test
  void aRepeatedKeyWithDynamicValuesKeepsEveryEntry() {
    // id = a.id AND id = a.ci holds only for the node whose id equals its ci
    final List<String> rows = new ArrayList<>();
    try (final ResultSet rs = database.query("opencypher",
        "MATCH (a:B) MATCH (b:B {id: a.id, id: a.ci}) RETURN a.id AS a, b.id AS b ORDER BY a, b")) {
      while (rs.hasNext()) {
        final Result row = rs.next();
        rows.add(row.<Number>getProperty("a").longValue() + "," + row.<Number>getProperty("b").longValue());
      }
    }
    assertThat(rows).containsExactly("2,2");
  }

  @Test
  void aRepeatedKeyOfAParameterKeepsEveryEntry() {
    final List<Long> found = new ArrayList<>();
    try (final ResultSet rs = database.query("opencypher", "MATCH (b:B {id: $x, id: $y}) RETURN b.id AS v ORDER BY v",
        Map.of("x", 2, "y", 2))) {
      while (rs.hasNext())
        found.add(rs.next().<Number>getProperty("v").longValue());
    }
    assertThat(found).containsExactly(2L);
    try (final ResultSet rs = database.query("opencypher", "MATCH (b:B {id: $x, id: $y}) RETURN b.id AS v",
        Map.of("x", 1, "y", 2))) {
      assertThat(rs.hasNext()).isFalse();
    }
  }

  @Test
  void aRepeatedKeyOnARelationshipKeepsEveryEntry() {
    assertThat(ids("MATCH ()-[r:R {w: 1, w: 2}]->() RETURN r.w AS v")).isEmpty();
    assertThat(ids("MATCH ()-[r:R {w: 1, w: 1}]->() RETURN r.w AS v")).containsExactly(1L);
    // the first value was lost before: {w: 2, w: 1} read as {w: 1}
    assertThat(ids("MATCH ()-[r:R {w: 2, w: 1}]->() RETURN r.w AS v")).isEmpty();
  }

  @Test
  void aRepeatedKeyOnAnAnonymousNodeOfAPathKeepsEveryEntry() {
    assertThat(ids("MATCH (a:B {id: 1})-[:R]->(:B {id: 3, id: 2}) RETURN a.id AS v")).isEmpty();
    assertThat(ids("MATCH (a:B {id: 1})-[:R]->(:B {id: 2, id: 2}) RETURN a.id AS v")).containsExactly(1L);
  }

  @Test
  void aRepeatedKeyInAnOptionalMatchKeepsEveryEntry() {
    final List<Object> found = new ArrayList<>();
    try (final ResultSet rs = database.query("opencypher",
        "MATCH (a:B {id: 1}) OPTIONAL MATCH (b:B {id: 1, id: 2}) RETURN a.id AS a, b AS b")) {
      while (rs.hasNext()) {
        final Result row = rs.next();
        assertThat(row.<Number>getProperty("a").longValue()).isEqualTo(1L);
        found.add(row.getProperty("b"));
      }
    }
    assertThat(found).hasSize(1);
    assertThat(found.getFirst()).isNull();
  }

  @Test
  void aRepeatedKeyOnAVariableLengthRelationshipKeepsEveryEntry() {
    // the chain 1 -> 2 -> 3 of weight 1: every relationship of the path answers every entry of the map
    chainTheLastNode();
    assertThat(ids("MATCH (a:B {id: 1})-[r:R*1..2 {w: 1, w: 2}]->(b) RETURN count(*) AS v")).containsExactly(0L);
    assertThat(ids("MATCH (a:B {id: 1})-[r:R*1..2 {w: 2, w: 1}]->(b) RETURN count(*) AS v")).containsExactly(0L);
    assertThat(ids("MATCH (a:B {id: 1})-[r:R*1..2 {w: 1, w: 1}]->(b) RETURN count(*) AS v")).containsExactly(2L);
  }

  @Test
  void aRepeatedKeyInAShortestPathKeepsEveryEntry() {
    chainTheLastNode();
    // the first entry no relationship answers: the last one alone, which the pattern kept before, finds the path
    assertThat(ids("MATCH p = shortestPath((a:B {id: 1})-[:R*1..3 {w: 2, w: 1}]->(b:B {id: 3})) RETURN count(p) AS v"))
        .containsExactly(0L);
    assertThat(ids("MATCH p = allShortestPaths((a:B {id: 1})-[:R*1..3 {w: 2, w: 1}]->(b:B {id: 3})) RETURN count(p) AS v"))
        .containsExactly(0L);
    assertThat(ids("MATCH p = shortestPath((a:B {id: 1})-[:R*1..3 {w: 1, w: 2}]->(b:B {id: 3})) RETURN count(p) AS v"))
        .containsExactly(0L);
    assertThat(ids("MATCH p = shortestPath((a:B {id: 1})-[:R*1..3 {w: 1, w: 1}]->(b:B {id: 3})) RETURN count(p) AS v"))
        .containsExactly(1L);
  }

  @Test
  void aRepeatedKeyInAQuantifiedPatternKeepsEveryEntry() {
    chainTheLastNode();
    assertThat(ids("MATCH (a:B {id: 1}) ((x)-[r:R {w: 2, w: 1}]->(y)){1,2} (b) RETURN count(*) AS v")).containsExactly(0L);
    assertThat(ids("MATCH (a:B {id: 1}) ((x)-[r:R {w: 1, w: 2}]->(y)){1,2} (b) RETURN count(*) AS v")).containsExactly(0L);
    assertThat(ids("MATCH (a:B {id: 1}) ((x)-[r:R {w: 1, w: 1}]->(y)){1,2} (b) RETURN count(*) AS v")).containsExactly(2L);
    assertThat(ids("MATCH (a:B {id: 1}) ((x)-[r:R]->(y:B {id: 3, id: 2})){1,1} (b) RETURN count(*) AS v")).containsExactly(0L);
  }

  @Test
  void aRepeatedKeyOfAnIndexedPropertyKeepsEveryEntry() {
    database.getSchema().getType("B").createProperty("id", Type.LONG);
    database.getSchema().getType("B").createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, true, "id");

    // the guard of the test: the first entry of the map is what the index answers, so the second one has to be checked after it
    assertThat(planOf("MATCH (b:B {id: 1, id: 2}) RETURN b.id AS v")).containsAnyOf("NodeIndexSeek", "[index: B[id]]");
    assertThat(ids("MATCH (b:B {id: 1, id: 2}) RETURN b.id AS v")).isEmpty();
    assertThat(ids("MATCH (b:B {id: 2, id: 1}) RETURN b.id AS v")).isEmpty();
    assertThat(ids("MATCH (b:B {id: 2, id: 2}) RETURN b.id AS v")).containsExactly(2L);
    assertThat(ids("MATCH (a:B) MATCH (b:B {id: a.id, id: a.id + 1}) RETURN b.id AS v")).isEmpty();
  }

  @Test
  void aRepeatedKeyInAPatternPredicateKeepsEveryEntry() {
    assertThat(ids("MATCH (a:B {id: 1}) WHERE (a)-[:R]->(:B {id: 3, id: 2}) RETURN a.id AS v")).isEmpty();
    assertThat(ids("MATCH (a:B {id: 1}) WHERE (a)-[:R]->(:B {id: 2, id: 2}) RETURN a.id AS v")).containsExactly(1L);
  }

  @Test
  void aRepeatedKeyInAPatternComprehensionKeepsEveryEntry() {
    assertThat(ids("MATCH (a:B {id: 1}) RETURN size([(a)-[:R]->(y:B {id: 3, id: 2}) | y]) AS v")).containsExactly(0L);
    assertThat(ids("MATCH (a:B {id: 1}) RETURN size([(a)-[:R]->(y:B {id: 2, id: 2}) | y]) AS v")).containsExactly(1L);
  }

  @Test
  void aWriteClauseKeepsTheLastValue() {
    database.transaction(() -> database.command("opencypher", "CREATE (:Q {a: 1, a: 2})"));
    assertThat(ids("MATCH (x:Q) RETURN x.a AS v")).containsExactly(2L);

    database.transaction(() -> database.command("opencypher", "MERGE (:M {a: 1, a: 2})"));
    assertThat(ids("MATCH (x:M) RETURN x.a AS v")).containsExactly(2L);
  }

  /** Adds the relationship {@code (2)-[:R {w: 1}]->(3)} to the {@code (1)-[:R {w: 1}]->(2)} of the fixture. */
  private void chainTheLastNode() {
    database.transaction(() -> database.command("opencypher", "MATCH (b:B {id: 2}), (c:B {id: 3}) CREATE (b)-[:R {w: 1}]->(c)"));
  }

  private String planOf(final String query) {
    try (final ResultSet rs = database.query("opencypher", "PROFILE " + query)) {
      while (rs.hasNext())
        rs.next();
      return rs.getExecutionPlan().orElseThrow().prettyPrint(0, 2);
    }
  }

  private List<Long> ids(final String query) {
    final List<Long> found = new ArrayList<>();
    try (final ResultSet rs = database.query("opencypher", query)) {
      while (rs.hasNext())
        found.add(rs.next().<Number>getProperty("v").longValue());
    }
    return found;
  }
}
