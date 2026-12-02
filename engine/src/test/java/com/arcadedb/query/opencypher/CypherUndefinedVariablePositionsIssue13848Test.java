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
import com.arcadedb.exception.CommandSemanticException;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #13848: a name no clause bound was read as NULL, instead of being refused like every other position, in the list of an
 * {@code UNWIND}, in an inline property map of a MATCH / MERGE / pattern predicate / {@code EXISTS} / {@code COUNT} pattern, in the
 * arguments of a standalone {@code CALL} and in the {@code WHERE} of its {@code YIELD}, and in a {@code CALL { }} body that read an
 * outer variable it did not import. Neo4j answers each of them with {@code Variable `foo` not defined}.
 */
class CypherUndefinedVariablePositionsIssue13848Test extends TestHelper {
  @Override
  protected void beginTest() {
    database.transaction(() -> database.command("opencypher",
        "CREATE (a:A {id: 1, i: 5})-[:R {w: 5}]->(b:A {id: 2, i: 5}), (:B {id: 3, i: 5})"));
  }

  @Test
  void unwindOfAnUndefinedNameIsRefused() {
    assertUndefined("UNWIND foo AS v RETURN v");
  }

  @Test
  void unwindOfAListHoldingAnUndefinedNameIsRefused() {
    assertUndefined("UNWIND [1, foo + 1] AS v RETURN v");
    assertUndefined("UNWIND [foo] AS v RETURN v");
    assertUndefined("UNWIND range(1, foo) AS v RETURN v");
  }

  @Test
  void unwindOfAnUndefinedNameWritesNothing() {
    assertUndefined("UNWIND [foo] AS v CREATE (:Z {v: v})");
    assertUndefined("UNWIND [foo] AS v MATCH (n:B) DELETE n");
    assertThat(count("MATCH (z:Z) RETURN count(z) AS c")).isZero();
    assertThat(count("MATCH (b:B) RETURN count(b) AS c")).isOne();
  }

  @Test
  void unwindMayReadAnEarlierUnwindVariableAndAParameter() {
    assertThat(values("UNWIND [1, 2] AS u UNWIND [u, 10] AS v RETURN v ORDER BY v", "v")).containsExactly(1L, 2L, 10L, 10L);
    try (final ResultSet rs = database.query("opencypher", "UNWIND $xs AS v RETURN v ORDER BY v", java.util.Map.of("xs", List.of(3, 4)))) {
      assertThat(rs.stream().map(r -> r.<Number>getProperty("v").longValue()).toList()).containsExactly(3L, 4L);
    }
  }

  @Test
  void matchNodePropertyMapWithAnUndefinedNameIsRefused() {
    assertUndefined("MATCH (n:A {i: foo}) RETURN n.id");
    assertUndefined("MATCH (n {id: foo}) RETURN n");
    assertUndefined("UNWIND [1] AS u MATCH (n {id: foo}) RETURN n");
    assertUndefined("MATCH (n:A {i: foo}) SET n.touched = true RETURN count(n)");
  }

  @Test
  void matchRelationshipPropertyMapWithAnUndefinedNameIsRefused() {
    assertUndefined("MATCH (n:A)-[r:R {w: foo}]->(m) RETURN n.id");
    assertUndefined("MATCH p = (n:A)-[:R*1..2 {w: foo}]->(m) RETURN p");
  }

  @Test
  void optionalMatchPropertyMapWithAnUndefinedNameIsRefused() {
    assertUndefined("MATCH (n:A) OPTIONAL MATCH (n)-[r:R {w: foo}]->(m) RETURN n.id");
    assertUndefined("MATCH (n:A) OPTIONAL MATCH (n)-->(m {i: foo}) RETURN n.id");
  }

  @Test
  void patternPredicatePropertyMapWithAnUndefinedNameIsRefused() {
    assertUndefined("MATCH (n:A) WHERE NOT (n)-[:R {w: foo}]->() RETURN n.id");
    assertUndefined("MATCH (n:A) WHERE (n)-->({i: foo}) RETURN n.id");
  }

  @Test
  void existsAndCountBodiesPropertyMapWithAnUndefinedNameAreRefused() {
    assertUndefined("MATCH (n:A) WHERE EXISTS { (n)-->(m {i: foo}) } RETURN n.id");
    assertUndefined("MATCH (n:A) RETURN COUNT { (n)-->(m {i: foo}) } AS c");
    assertUndefined("MATCH (n:A) RETURN COLLECT { MATCH (n)-->(m {i: foo}) RETURN m.id } AS c");
  }

  @Test
  void mergePropertyMapWithAnUndefinedNameIsRefusedAsUndefined() {
    assertUndefined("MATCH (n:A) MERGE (m:X {a: foo})");
    assertUndefined("MATCH (n:A) MERGE (n)-[:R2 {w: foo}]->(m:Y)");
    assertUndefined("MATCH (n:A) FOREACH (x IN [1] | MERGE (:X {a: foo}))");
    assertThat(count("MATCH (x:X) RETURN count(x) AS c")).isZero();
  }

  @Test
  void standaloneCallArgumentAndYieldWhereWithAnUndefinedNameAreRefused() {
    assertUndefined("CALL apoc.coll.sum([foo])");
    assertUndefined("MATCH (n:A) CALL apoc.coll.sum([foo]) YIELD value RETURN value");
    assertUndefined("CALL db.labels() YIELD label WHERE label = foo RETURN label");
    assertUndefined("WITH 1 AS x CALL db.labels() YIELD label WHERE label = foo RETURN label");
  }

  @Test
  void subqueryBodyThatDoesNotImportAnOuterNameIsRefused() {
    assertUndefined("MATCH (n:A) CALL { MATCH (m {id: n.id}) RETURN m } RETURN n.id", "n");
    assertUndefined("MATCH (n:A) CALL { MATCH (m:B {id: foo}) RETURN m } RETURN n.id");
    assertUndefined("MATCH (n:A) CALL { WITH n UNWIND [foo] AS v RETURN v } RETURN n.id");
    assertUndefined("MATCH (n:A) CALL { WITH n MATCH (n)-[:R {w: foo}]->(m) RETURN m } RETURN n.id");
  }

  @Test
  void bindingsThatAreInScopeStillWork() {
    // a property map reads the variables of the clause, of the other parts of the same MATCH and of the earlier clauses
    assertThat(values("MATCH (a:A {id: 1}) MATCH (b:A {i: a.i, id: 2}) RETURN b.id AS v", "v")).containsExactly(2L);
    assertThat(values("MATCH (b:A {i: a.i}), (a:A {id: 1}) RETURN b.id AS v ORDER BY v", "v")).containsExactly(1L, 2L);
    assertThat(values("MATCH (a:A {id: 1})-[r:R {w: a.i}]->(b) RETURN b.id AS v", "v")).containsExactly(2L);
    assertThat(values("UNWIND [5, 6] AS w MATCH (a:A {id: 1})-[:R {w: w}]->(b) RETURN b.id AS v", "v")).containsExactly(2L);
    assertThat(values("MATCH (n:A {id: 1}) WHERE (n)-[:R {w: n.i}]->() RETURN n.id AS v", "v")).containsExactly(1L);
    assertThat(values("MATCH (n:A {id: 1}) WHERE EXISTS { (n)-->(m {i: n.i}) } RETURN n.id AS v", "v")).containsExactly(1L);
    assertThat(values("MATCH (n:A {id: 1}) RETURN COUNT { (n)-->(m {i: n.i}) } AS v", "v")).containsExactly(1L);
    assertThat(values("MATCH (n:A {id: 1}) CALL { WITH n MATCH (n)-[:R {w: n.i}]->(m) RETURN m.id AS v } RETURN v", "v")).containsExactly(2L);
    assertThat(values("MATCH (n:A {id: 1}) CALL (n) { MATCH (m {id: n.id}) RETURN m.id AS v } RETURN v", "v")).containsExactly(1L);
    assertThat(values("WITH 'A' AS lbl CALL db.labels() YIELD label WHERE label = lbl RETURN label AS v", "v")).containsExactly("A");
    assertThat(values("WITH 1 AS x CALL apoc.coll.sum([x, 2]) YIELD value RETURN value AS v", "v")).containsExactly(3.0);
    assertThat(values("MATCH (n:A {id: 1}) MERGE (m:A {id: n.id + 1}) RETURN m.id AS v", "v")).containsExactly(2L);
    assertThat(values("UNWIND [1, 2] AS k MERGE (m:K {k: k}) RETURN m.k AS v ORDER BY v", "v")).containsExactly(1L, 2L);
    assertThat(values("MATCH (n:A {id: 1}) RETURN [x IN [1, 2] WHERE EXISTS { (n)-->(m {i: n.i}) } | x] AS v", "v")).hasSize(1);
  }

  private void assertUndefined(final String query) {
    assertUndefined(query, "foo");
  }

  private void assertUndefined(final String query, final String variable) {
    assertThatThrownBy(() -> {
      try (final ResultSet rs = database.command("opencypher", query)) {
        while (rs.hasNext())
          rs.next();
      }
    }).isInstanceOf(CommandSemanticException.class).hasMessageContaining("UndefinedVariable").hasMessageContaining("'" + variable + "'");
  }

  private long count(final String query) {
    try (final ResultSet rs = database.query("opencypher", query)) {
      return rs.next().<Number>getProperty("c").longValue();
    }
  }

  private List<Object> values(final String query, final String column) {
    final List<Object> out = new ArrayList<>();
    try (final ResultSet rs = database.command("opencypher", query)) {
      while (rs.hasNext()) {
        final Object value = rs.next().getProperty(column);
        out.add(value instanceof Number number && !(value instanceof Double) && !(value instanceof Float) ? (Object) number.longValue() : value);
      }
    }
    return out;
  }
}
