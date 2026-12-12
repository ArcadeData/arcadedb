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
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Regression test for https://github.com/ArcadeData/arcadedb/issues/14963: an inline property map {@code {v: [1, null]}} means
 * {@code v = [1, null]}, which is null, never true, so it matches no stored {@code [1, null]} in any pattern position (Java's
 * {@code List.equals} says a null element equals a null element, and the inline matcher used to trust it). A MERGE with a list or
 * map holding a null is refused, as a null property is: it could never find what it would create.
 */
class Issue14963InlineListNullMatchTest extends TestHelper {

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
