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
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * What an inline property map of a pattern matches, for the values and spellings where it must answer as the {@code WHERE} it
 * stands for: NaN, a list or map holding null, and a repeated key.
 */
class CypherInlinePropertyMatchTest {
  // Regression: #14825
  /**
   * Regression test for https://github.com/ArcadeData/arcadedb/issues/14825: an inline property map {@code {k: NaN}} means
   * {@code k = NaN}, which is never true, so it matches no stored NaN in any pattern position (Java's {@code Double.equals} says NaN
   * equals NaN, and the inline matcher used to trust it). A MERGE with a NaN property is refused, as Neo4j refuses it, since it could
   * never find what it would create.
   */
  @Nested
  class InlineNaN extends TestHelper {
    @BeforeEach
    void createGraph() {
      database.transaction(() -> database.command("opencypher",
          "CREATE (a:A {k: 0.0/0.0, id: 1})-[:R {w: 0.0/0.0}]->(b:B {k: 0.0/0.0, id: 2}), (:L {k: [0.0/0.0], id: 3})").close());
    }

    @Test
    void anInlineNaNMatchesNoStoredNaN() {
      assertThat(count("MATCH (n) WHERE n.k = 0.0/0.0 RETURN count(*) AS c")).isZero();
      assertThat(count("MATCH (n:A {k: 0.0/0.0}) RETURN count(*) AS c")).isZero();
      assertThat(count("MATCH (n {k: 0.0/0.0}) RETURN count(*) AS c")).isZero();
      assertThat(count("MATCH (a:A)-[r:R {w: 0.0/0.0}]->(b) RETURN count(*) AS c")).isZero();
      assertThat(count("MATCH (a:A)-[r:R]->(b:B {k: 0.0/0.0}) RETURN count(*) AS c")).isZero();
      assertThat(count("MATCH (a:A) WHERE EXISTS { (a)-[:R {w: 0.0/0.0}]->() } RETURN count(*) AS c")).isZero();
      assertThat(count("MATCH (a:A) RETURN size([(a)-[:R]->(b {k: 0.0/0.0}) | b]) AS c")).isZero();
      assertThat(count("MATCH (n {k: [0.0/0.0]}) RETURN count(*) AS c")).isZero();
    }

    /** A parameter can carry a Double or a Float NaN, which the HTTP API cannot. */
    @Test
    void aNaNParameterMatchesNoStoredNaN() {
      database.transaction(() -> database.command("opencypher", "CREATE (:F {k: $f})", Map.of("f", Float.NaN)).close());
      for (final Object nan : new Object[] { Double.NaN, Float.NaN }) {
        assertThat(count("MATCH (n {k: $p}) RETURN count(*) AS c", nan)).isZero();
        assertThat(count("MATCH (n:F {k: $p}) RETURN count(*) AS c", nan)).isZero();
        assertThat(count("MATCH (a:A)-[r:R {w: $p}]->(b) RETURN count(*) AS c", nan)).isZero();
      }
    }

    @Test
    void aMergeWithANaNPropertyIsRefused() {
      assertNaNMergeRefused("MERGE (n:A {k: 0.0/0.0}) RETURN n.id AS id", null);
      assertNaNMergeRefused("MATCH (a:A), (b:B) MERGE (a)-[r:R {w: 0.0/0.0}]->(b) RETURN count(*) AS c", null);
      assertNaNMergeRefused("MERGE (n:A {k: $p})", Double.NaN);
      assertNaNMergeRefused("MERGE (n:A {k: $p})", Float.NaN);
      assertNaNMergeRefused("MATCH (a:A), (b:B) MERGE (a)-[r:R {w: $p}]->(b)", Double.NaN);
      assertThat(count("MATCH (n) RETURN count(n) AS c")).isEqualTo(3);
      assertThat(count("MATCH ()-[r]->() RETURN count(r) AS c")).isEqualTo(1);
    }

    /** merge.node and merge.relationship find nothing with a NaN either, so they refuse it as MERGE does instead of creating on every call. */
    @Test
    void aMergeProcedureWithANaNPropertyIsRefused() {
      assertNaNProcedureRefused("CALL merge.node(['A'], {k: 0.0/0.0}) YIELD node RETURN node", null);
      assertNaNProcedureRefused("CALL merge.node(['A'], {k: $p}) YIELD node RETURN node", Float.NaN);
      assertNaNProcedureRefused("MATCH (a:A), (b:B) CALL merge.relationship(a, 'R', {w: 0.0/0.0}, {}, b) YIELD rel RETURN rel", null);
      assertNaNProcedureRefused("MATCH (a:A), (b:B) CALL merge.relationship(a, 'R', {w: $p}, {}, b) YIELD rel RETURN rel", Double.NaN);
      assertThat(count("MATCH (n) RETURN count(n) AS c")).isEqualTo(3);
      assertThat(count("MATCH ()-[r]->() RETURN count(r) AS c")).isEqualTo(1);
    }

    /** A list holding NaN is not refused, as by Neo4j: it matches nothing, so the MERGE creates. */
    @Test
    void aMergeWithAListHoldingNaNCreates() {
      database.transaction(() -> database.command("opencypher", "MERGE (n:L {k: [0.0/0.0]})").close());
      assertThat(count("MATCH (n:L) RETURN count(n) AS c")).isEqualTo(2);
    }

    /** What the matcher compares besides NaN stays as it was: numbers by value across types, and the declared text form. */
    @Test
    void otherValuesStillMatch() {
      database.getSchema().getOrCreateVertexType("S").createProperty("s", Type.STRING);
      database.transaction(() -> database.command("opencypher", "CREATE (:I {k: 1, f: 1.5}), (:S {s: 1})").close());
      assertThat(count("MATCH (n {k: 1.0}) RETURN count(*) AS c")).isEqualTo(1);
      assertThat(count("MATCH (n {f: 1.5}) RETURN count(*) AS c")).isEqualTo(1);
      assertThat(count("MATCH (n {s: 1}) RETURN count(*) AS c")).isEqualTo(1);
      database.transaction(() -> {
        database.command("opencypher", "MERGE (n:I {k: 1.0})").close();
        database.command("opencypher", "MERGE (n:I {f: 1.5})").close();
        database.command("opencypher", "MERGE (n:S {s: 1})").close();
      });
      assertThat(count("MATCH (n:I) RETURN count(n) AS c")).isEqualTo(1);
      assertThat(count("MATCH (n:S) RETURN count(n) AS c")).isEqualTo(1);
    }

    /** An index on the property does not turn the NaN into a match either. */
    @Test
    void anIndexedNaNMatchesNothing() {
      database.getSchema().getType("A").createProperty("k", Type.DOUBLE);
      database.getSchema().getType("A").createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, "k");
      assertThat(count("MATCH (n:A {k: 0.0/0.0}) RETURN count(*) AS c")).isZero();
      assertThat(count("MATCH (n:A {k: $p}) RETURN count(*) AS c", Double.NaN)).isZero();
      assertThat(count("MATCH (n:A) WHERE n.k = $p RETURN count(*) AS c", Double.NaN)).isZero();
    }

    private void assertNaNMergeRefused(final String statement, final Object nan) {
      final Map<String, Object> parameters = nan == null ? Map.of() : Map.of("p", nan);
      assertThatThrownBy(() -> database.transaction(() -> database.command("opencypher", statement, parameters).close()))
          .as(statement + " " + nan).isInstanceOf(CommandSemanticException.class).hasMessageContaining("NaN property value");
    }

    private void assertNaNProcedureRefused(final String statement, final Object nan) {
      final Map<String, Object> parameters = nan == null ? Map.of() : Map.of("p", nan);
      assertThatThrownBy(() -> database.transaction(() -> database.command("opencypher", statement, parameters).close()))
          .as(statement + " " + nan).hasMessageContaining("NaN value for the identifying property");
    }

    private long count(final String query) {
      try (final ResultSet rs = database.query("opencypher", query)) {
        return rs.next().<Number>getProperty("c").longValue();
      }
    }

    private long count(final String query, final Object p) {
      try (final ResultSet rs = database.query("opencypher", query, Map.of("p", p))) {
        return rs.next().<Number>getProperty("c").longValue();
      }
    }
  }

  // Regression: #14963
  /**
   * Regression test for https://github.com/ArcadeData/arcadedb/issues/14963: an inline property map {@code {v: [1, null]}} means
   * {@code v = [1, null]}, which is null, never true, so it matches no stored {@code [1, null]} in any pattern position (Java's
   * {@code List.equals} says a null element equals a null element, and the inline matcher used to trust it). A MERGE with a list or
   * map holding a null is refused, as a null property is: it could never find what it would create.
   */
  @Nested
  class InlineListNull extends TestHelper {
    @BeforeEach
    void createGraph() {
      database.getSchema().getOrCreateVertexType("M");
      database.transaction(() -> {
        database.command("opencypher",
            "CREATE (a:A {id: 1, v: [1, null], n: [[1, null]]})-[:R {w: [1, null]}]->(b:B {v: [1, null]}), (:C {v: [1, 2]})").close();
        // Cypher refuses a map property; SQL stores one, and a null value in it compares under = as a null list element does
        database.command("sql", "INSERT INTO M SET m = {'x': null}").close();
      });
    }

    @Test
    void anInlineListHoldingNullMatchesNoStoredList() {
      assertThat(count("MATCH (n:A) WHERE n.v = [1, null] RETURN count(*) AS c")).isZero();
      assertThat(count("MATCH (n:A {v: [1, null]}) RETURN count(*) AS c")).isZero();
      assertThat(count("MATCH (n {v: [1, null]}) RETURN count(*) AS c")).isZero();
      assertThat(count("WITH [1, null] AS p MATCH (n:A {v: p}) RETURN count(*) AS c")).isZero();
      assertThat(count("MATCH (a:A)-[:R]->(b:B {v: [1, null]}) RETURN count(*) AS c")).isZero();
      assertThat(count("MATCH (a:A)-[r:R {w: [1, null]}]->(b) RETURN count(*) AS c")).isZero();
      assertThat(count("MATCH (a:A) WHERE EXISTS { (a)-[:R]->(:B {v: [1, null]}) } RETURN count(*) AS c")).isZero();
      assertThat(count("MATCH (a:A) RETURN size([(a)-[:R]->(b {v: [1, null]}) | b]) AS c")).isZero();
      assertThat(count("MATCH (n {n: [[1, null]]}) RETURN count(*) AS c")).isZero();
      assertThat(count("MATCH (n {m: {x: null}}) RETURN count(*) AS c")).isZero();
    }

    @Test
    void aListParameterHoldingNullMatchesNoStoredList() {
      for (final Object list : new Object[] { Arrays.asList(1L, null), Arrays.asList(1, null), new Object[] { 1L, null } }) {
        assertThat(count("MATCH (n {v: $p}) RETURN count(*) AS c", list)).isZero();
        assertThat(count("MATCH (a:A)-[r:R {w: $p}]->(b) RETURN count(*) AS c", list)).isZero();
      }
    }

    @Test
    void aMergeWithAListOrMapHoldingNullIsRefused() {
      assertNullMergeRefused("MERGE (n:A {v: [1, null]}) ON MATCH SET n.matched = true", null);
      assertNullMergeRefused("MERGE (n:A {n: [[1, null]]})", null);
      assertNullMergeRefused("MERGE (n:A {m: {x: null}})", null);
      assertNullMergeRefused("MERGE (n:A {v: $p})", Arrays.asList(1L, null));
      assertNullMergeRefused("MATCH (a:A), (b:B) MERGE (a)-[r:R {w: [1, null]}]->(b)", null);
      assertThat(count("MATCH (n) WHERE n.matched IS NOT NULL RETURN count(n) AS c")).isZero();
      assertThat(count("MATCH (n) RETURN count(n) AS c")).isEqualTo(4);
      assertThat(count("MATCH ()-[r]->() RETURN count(r) AS c")).isEqualTo(1);
    }

    /** merge.node and merge.relationship find nothing with a list holding a null either, so they refuse it as MERGE does. */
    @Test
    void aMergeProcedureWithAListHoldingNullIsRefused() {
      assertNullProcedureRefused("CALL merge.node(['A'], {v: [1, null]}) YIELD node RETURN node", null);
      assertNullProcedureRefused("CALL merge.node(['A'], {v: $p}) YIELD node RETURN node", Arrays.asList(1L, null));
      assertNullProcedureRefused("MATCH (a:A), (b:B) CALL merge.relationship(a, 'R', {w: [1, null]}, {}, b) YIELD rel RETURN rel", null);
      assertThat(count("MATCH (n) RETURN count(n) AS c")).isEqualTo(4);
      assertThat(count("MATCH ()-[r]->() RETURN count(r) AS c")).isEqualTo(1);
    }

    /**
     * A map is compared value by value as {@code =} compares it, not through equals(): numbers by value across types, a missing or an
     * extra key never matches.
     */
    @Test
    void aMapComparesItsValuesAsEqualsDoes() {
      database.transaction(() -> database.command("sql", "INSERT INTO M SET m = {'x': 1, 'y': 'a'}").close());
      assertThat(count("MATCH (n:M) WHERE n.m = {x: 1.0, y: 'a'} RETURN count(*) AS c")).isEqualTo(1);
      assertThat(count("MATCH (n {m: {x: 1.0, y: 'a'}}) RETURN count(*) AS c")).isEqualTo(1);
      assertThat(count("MATCH (n {m: {y: 'a', x: 1}}) RETURN count(*) AS c")).isEqualTo(1);
      assertThat(count("MATCH (n {m: {x: 1}}) RETURN count(*) AS c")).isZero();
      assertThat(count("MATCH (n {m: {x: 1, y: 'a', z: 2}}) RETURN count(*) AS c")).isZero();
      assertThat(count("MATCH (n {m: {x: 1, z: 'a'}}) RETURN count(*) AS c")).isZero();
    }

    /** A list without a null still matches, and MERGE finds it. */
    @Test
    void aListWithoutNullStillMatches() {
      assertThat(count("MATCH (n {v: [1, 2]}) RETURN count(*) AS c")).isEqualTo(1);
      assertThat(count("MATCH (n {v: [1.0, 2]}) RETURN count(*) AS c")).isEqualTo(1);
      database.transaction(() -> database.command("opencypher", "MERGE (n:C {v: [1, 2]})").close());
      assertThat(count("MATCH (n:C) RETURN count(n) AS c")).isEqualTo(1);
    }

    private void assertNullMergeRefused(final String statement, final Object list) {
      final Map<String, Object> parameters = list == null ? Map.of() : Map.of("p", list);
      assertThatThrownBy(() -> database.transaction(() -> database.command("opencypher", statement, parameters).close()))
          .as(statement).isInstanceOf(CommandSemanticException.class).hasMessageContaining("holds a null");
    }

    private void assertNullProcedureRefused(final String statement, final Object list) {
      final Map<String, Object> parameters = list == null ? Map.of() : Map.of("p", list);
      assertThatThrownBy(() -> database.transaction(() -> database.command("opencypher", statement, parameters).close()))
          .as(statement).hasMessageContaining("value holding a null for the identifying property");
    }

    private long count(final String query) {
      try (final ResultSet rs = database.query("opencypher", query)) {
        return rs.next().<Number>getProperty("c").longValue();
      }
    }

    private long count(final String query, final Object p) {
      try (final ResultSet rs = database.query("opencypher", query, Map.of("p", p))) {
        return rs.next().<Number>getProperty("c").longValue();
      }
    }
  }

  // Regression: #14038
  /**
   * Regression test for issue #14038: a node or relationship pattern of a read clause whose property map repeats a key kept the
   * LAST entry only ({@code MATCH (b:B {id: 1, id: 2})} returned the node with {@code id = 2}), where Neo4j reads every entry of
   * the map as a predicate, so a repeated key is a conjunction and {@code {id: 1, id: 2}} matches nothing. A write clause keeps the
   * last value, as Neo4j does.
   *
   * @author lvca (l.garulli@arcadedata.com)
   */
  @Nested
  class RepeatedPropertyKey extends TestHelper {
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
}
