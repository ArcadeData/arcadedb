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
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #13563: {@code x IN n.p} compares a scalar stored value with x as a one-element list, as Neo4j does (every count below is
 * what Neo4j 5.26 answers); a right side whose type is known (a literal, a parameter) is still refused (#10541).
 */
class CypherInScalarPropertyTest extends TestHelper {
  @Test
  void aScalarPropertyOnTheRightIsAOneElementList() {
    database.getSchema().createVertexType("In");
    database.transaction(() -> database.command("opencypher",
        "CREATE (:In {v: 'Accepted'}), (:In {v: 'Other'}), (:In {w: 1}), (:In {v: ['Accepted', 'x']})").close());

    assertThat(count("MATCH (n:In) WHERE $p IN n.v RETURN count(n) AS c", Map.of("p", "Accepted"))).isEqualTo(2L);
    assertThat(count("MATCH (n:In) WHERE 'Accepted' IN n.v RETURN count(n) AS c", Map.of())).isEqualTo(2L);
    assertThat(count("MATCH (n:In) WITH n WHERE $p IN n.v RETURN count(n) AS c", Map.of("p", "Accepted"))).isEqualTo(2L);
    assertThat(count("MATCH (n:In) WHERE NOT 'Other' IN n.v RETURN count(n) AS c", Map.of())).isEqualTo(2L);
    assertThat(count("MATCH (n:In) RETURN sum(CASE WHEN $p IN n.v THEN 1 ELSE 0 END) AS c", Map.of("p", "Accepted"))).isEqualTo(2L);
    // the dynamic spelling of the same read
    assertThat(count("MATCH (n:In) WHERE 'Accepted' IN n['v'] RETURN count(n) AS c", Map.of())).isEqualTo(2L);
  }

  @Test
  void aMissingPropertyIsNullNotAnError() {
    database.getSchema().createVertexType("In");
    database.transaction(() -> database.command("opencypher", "CREATE (:In {w: 1})").close());

    try (final ResultSet rs = database.query("opencypher", "MATCH (n:In) RETURN 'a' IN n.v AS r")) {
      final Result row = rs.next();
      assertThat(row.hasProperty("r")).isTrue();
      assertThat((Object) row.getProperty("r")).isNull();
    }
  }

  @Test
  void aNumberAMapAndAStoredArrayAreReadAsTheyAre() {
    database.getSchema().createVertexType("In");
    database.transaction(() -> {
      database.newVertex("In").set("id", 1).set("v", 5L).save();
      database.newVertex("In").set("id", 2).set("v", new long[] { 4L, 5L }).save();
      database.newVertex("In").set("id", 3).set("v", Map.of("k", 5L)).save();
      database.newVertex("In").set("id", 4).set("v", 6L).save();
    });

    // a number is a one-element list; a stored primitive array is a list of its elements; a map is one value, which 5 is not
    assertThat(ids("MATCH (n:In) WHERE 5 IN n.v RETURN n.id AS id ORDER BY id", Map.of())).containsExactly(1, 2);
    assertThat(ids("MATCH (n:In) WHERE $m IN n.v RETURN n.id AS id ORDER BY id", Map.of("m", Map.of("k", 5L)))).containsExactly(3);
  }

  @Test
  void aChainedReadOfAStoredMapIsAOneElementList() {
    database.getSchema().createVertexType("In");
    database.transaction(() -> {
      database.newVertex("In").set("id", 1).set("m", Map.of("k", "a")).save();
      database.newVertex("In").set("id", 2).set("m", Map.of("k", List.of("a", "b"))).save();
      database.newVertex("In").set("id", 3).set("m", Map.of("k", "b")).save();
    });

    assertThat(ids("MATCH (n:In) WHERE 'a' IN n.m.k RETURN n.id AS id ORDER BY id", Map.of())).containsExactly(1, 2);
    assertThat(ids("MATCH (n:In) WITH n, n.m AS m WHERE 'a' IN m.k RETURN n.id AS id ORDER BY id", Map.of())).containsExactly(1, 2);
  }

  /**
   * A part of a parameter on the right side ({@code $m.k}, {@code $ids[0]}) is a read whose type is only known at run time, and an
   * index seek answers it from {@code InExpression.listOperand} without evaluating the IN: both paths must answer alike, or the
   * index changes the answer, which #10541 was about.
   */
  @Test
  void aPartOfAParameterIsAnsweredAlikeWithAndWithoutTheIndex() {
    database.getSchema().createVertexType("Idx").createProperty("k", "STRING");
    database.getSchema().createVertexType("Plain").createProperty("k", "STRING");
    database.command("sql", "CREATE INDEX ON Idx (k) NOTUNIQUE");
    database.transaction(() -> database.command("opencypher",
        "CREATE (:Idx {k: 'a'}), (:Idx {k: 'b'}), (:Plain {k: 'a'}), (:Plain {k: 'b'})").close());

    final Map<String, Object> scalar = Map.of("m", Map.of("k", "a"), "ids", List.of("a", List.of("b")));
    final Map<String, Object> list = Map.of("m", Map.of("k", List.of("a", "b")), "ids", List.of(List.of("a", "b")));
    for (final String rightSide : new String[] { "$m.k", "$ids[0]" }) {
      final String indexed = "MATCH (b:Idx) WHERE b.k IN " + rightSide + " RETURN b.k AS k ORDER BY k";
      assertThat(plan(indexed, scalar)).as(rightSide).contains("NodeIndexSeek");

      assertThat(keys(indexed, scalar)).as(rightSide).containsExactly("a");
      assertThat(keys(indexed.replace(":Idx", ":Plain"), scalar)).as(rightSide).containsExactly("a");
      assertThat(keys(indexed, list)).as(rightSide).containsExactly("a", "b");
      assertThat(keys(indexed.replace(":Idx", ":Plain"), list)).as(rightSide).containsExactly("a", "b");
    }

    // x IN null is null on both paths: no row, no error
    final Map<String, Object> nullKey = new HashMap<>();
    nullKey.put("k", null);
    final Map<String, Object> nullPart = Map.of("m", nullKey);
    assertThat(keys("MATCH (b:Idx) WHERE b.k IN $m.k RETURN b.k AS k", nullPart)).isEmpty();
    assertThat(keys("MATCH (b:Plain) WHERE b.k IN $m.k RETURN b.k AS k", nullPart)).isEmpty();
  }

  @Test
  void aLiteralOrAParameterThatIsNoListIsStillRefused() {
    assertThatThrownBy(() -> count("RETURN 'a' IN 'a' AS c", Map.of())).hasMessageContaining("IN requires a list");
    assertThatThrownBy(() -> count("RETURN 'a' IN $x AS c", Map.of("x", "a"))).hasMessageContaining("IN requires a list");
  }

  @Test
  void aParameterThatIsNoListIsRefusedWithAndWithoutTheIndex() {
    database.getSchema().createVertexType("Idx").createProperty("k", "STRING");
    database.getSchema().createVertexType("Plain").createProperty("k", "STRING");
    database.command("sql", "CREATE INDEX ON Idx (k) NOTUNIQUE");
    database.transaction(() -> database.command("opencypher", "CREATE (:Idx {k: 'a'}), (:Plain {k: 'a'})").close());

    for (final String label : new String[] { "Idx", "Plain" })
      assertThatThrownBy(() -> keys("MATCH (b:" + label + ") WHERE b.k IN $x RETURN b.k AS k", Map.of("x", "a"))).as(label)
          .hasStackTraceContaining("IN requires a list");
  }

  @Test
  void aBinaryPropertyIsStillRefused() {
    // a BINARY value is one opaque value that is no list (issue #8098): it is neither split into bytes nor compared as one element
    database.getSchema().createVertexType("In");
    database.transaction(() -> database.newVertex("In").set("v", new byte[] { 1, 2 }).save());

    assertThatThrownBy(() -> count("MATCH (n:In) WHERE 1 IN n.v RETURN count(n) AS c", Map.of())).hasStackTraceContaining(
        "IN requires a list");
  }

  /**
   * Issue #14912: a stored value bound to a variable (WITH, UNWIND) or returned by coalesce/head/last/CASE keeps the type Neo4j cannot
   * know before the run, so a scalar there is a one-element list as through {@code n.p} (every answer below is Neo4j 5.26's).
   */
  @Test
  void aStoredScalarThroughAVariableOrAFunctionIsAOneElementList() {
    database.getSchema().createVertexType("In");
    database.transaction(() -> database.command("opencypher", "CREATE (:In {i: 5, s: 'ab'})").close());

    for (final String query : new String[] {
        "MATCH (n:In) WITH n.i AS x RETURN 5 IN x AS r",
        "MATCH (n:In) WITH n, n.i AS x WHERE 5 IN x RETURN true AS r",
        "MATCH (n:In) WITH n.i AS x WITH x AS y RETURN 5 IN y AS r",
        "MATCH (n:In) WITH n.s AS x RETURN 'ab' IN x AS r",
        "MATCH (n:In) RETURN 5 IN coalesce(n.i, 0) AS r",
        "MATCH (n:In) RETURN 5 IN head([n.i]) AS r",
        "MATCH (n:In) RETURN 5 IN last([0, n.i]) AS r",
        "MATCH (n:In) RETURN 5 IN CASE WHEN true THEN n.i END AS r",
        "MATCH (n:In) RETURN 5 IN n.i + 0 AS r",
        "MATCH (n:In) WITH collect(n.i) AS c UNWIND c AS x RETURN 5 IN x AS r",
        "MATCH (n:In) WITH n.i AS x RETURN [y IN [1] WHERE 5 IN x] <> [] AS r",
        "MATCH (n:In) WITH collect(n.i) AS c RETURN 5 IN head(c) AS r",
        "MATCH (n:In) RETURN 5 IN head(collect(n.i)) AS r",
        "MATCH (n:In) WITH *, n.i AS x RETURN 5 IN x AS r" })
      assertThat(flags(query, Map.of())).as(query).containsExactly(true);

    assertThat(flags("UNWIND [5, [5], 6] AS x RETURN 5 IN x AS r", Map.of())).containsExactly(true, true, false);
    assertThat(flags("UNWIND $p AS x RETURN 5 IN x AS r", Map.of("p", List.of(5, 6)))).containsExactly(true, false);
    assertThat(flags("MATCH (n:In) WITH n.x AS x RETURN 5 IN x AS r", Map.of())).containsExactly((Boolean) null);
  }

  /**
   * A variable bound to a stored value on the right side answers alike whether the left property is indexed or not (issue #14912): a
   * value bound per row is no seek key, so both labels are answered by the filter of the traditional execution.
   */
  @Test
  void aVariableBoundToAStoredValueIsAnsweredAlikeWithAndWithoutTheIndex() {
    database.getSchema().createVertexType("Idx").createProperty("k", "INTEGER");
    database.getSchema().createVertexType("Plain").createProperty("k", "INTEGER");
    database.command("sql", "CREATE INDEX ON Idx (k) NOTUNIQUE");
    database.transaction(() -> database.command("opencypher",
        "CREATE (:Idx {k: 5}), (:Idx {k: 6}), (:Plain {k: 5}), (:Plain {k: 6}), (:Src {i: 5}), (:Src {i: [5, 6]})").close());

    for (final String label : new String[] { "Idx", "Plain" })
      assertThat(flags("MATCH (s:Src) WITH s.i AS x MATCH (b:" + label + ") WHERE b.k IN x RETURN b.k = 5 AS r ORDER BY b.k",
          Map.of())).as(label).containsExactly(true, true, false);
  }

  /** What Neo4j types before the run and is no list stays refused, through a variable too (issue #14912). */
  @Test
  void aValueTypedBeforeTheRunIsStillRefusedThroughAVariable() {
    database.getSchema().createVertexType("In");
    database.transaction(() -> database.command("opencypher", "CREATE (:In {i: 5, l: [5, 6]})").close());

    for (final String query : new String[] {
        "MATCH (n:In) WITH 5 AS x RETURN 5 IN x AS r",
        "MATCH (n:In) WITH 5 AS x WITH x AS y RETURN 5 IN y AS r",
        "MATCH (n:In) WITH $p AS x RETURN 5 IN x AS r",
        "MATCH (n:In) WITH 5 AS x RETURN 5 IN coalesce(x, 1) AS r",
        "MATCH (n:In) RETURN 5 IN coalesce(5, 0) AS r",
        "MATCH (n:In) RETURN 5 IN head([5]) AS r",
        "MATCH (n:In) RETURN 5 IN toInteger(n.i) AS r",
        "MATCH (n:In) UNWIND [5, 6] AS x RETURN 5 IN x AS r",
        "MATCH (n:In) WITH n.i AS x WITH 5 AS x RETURN 5 IN x AS r",
        "MATCH (n:In) WITH n.i AS x RETURN [x IN [5] WHERE 5 IN x] AS r",
        // an element of a stored list is one of the scalars a property holds, which Neo4j types
        "MATCH (n:In) RETURN 5 IN head(n.l) AS r",
        "MATCH (n:In) WITH n.l AS c RETURN 5 IN last(c) AS r",
        "MATCH (n:In) UNWIND n.l AS x RETURN 5 IN x AS r" })
      assertThatThrownBy(() -> flags(query, Map.of("p", 5))).as(query).hasStackTraceContaining("IN requires a list");

    // the refusal names the Cypher type, not the Java class
    assertThatThrownBy(() -> flags("RETURN 5 IN $p AS r", Map.of("p", 5))).hasStackTraceContaining("got INTEGER");
  }

  /**
   * A CALL { } body sees only the names it imports (issue #14912): a variable of the outside bound to a stored value is one inside
   * the body that imports it, and a name the body binds for itself is not that variable, so what Neo4j types there stays refused.
   */
  @Test
  void aCallBodySeesOnlyTheVariablesItImports() {
    database.getSchema().createVertexType("In");
    database.transaction(() -> database.command("opencypher", "CREATE (:In {i: 5})").close());

    for (final String query : new String[] {
        "MATCH (n:In) WITH n.i AS x CALL (x) { RETURN 5 IN x AS r } RETURN r",
        "MATCH (n:In) WITH n.i AS x CALL (*) { RETURN 5 IN x AS r } RETURN r",
        "MATCH (n:In) WITH n.i AS x CALL { WITH x RETURN 5 IN x AS r } RETURN r",
        "MATCH (n:In) WITH n.i AS x CALL (x) { RETURN 5 IN x AS r UNION RETURN 5 IN x AS r } RETURN r" })
      assertThat(flags(query, Map.of())).as(query).containsExactly(true);

    for (final String query : new String[] {
        // x is the node the body matches, not the stored value of the outside
        "MATCH (n:In) WITH n.i AS x CALL { MATCH (x:In) RETURN 5 IN x AS r } RETURN r",
        "MATCH (n:In) WITH n.i AS x CALL () { MATCH (x:In) RETURN 5 IN x AS r } RETURN r",
        "MATCH (n:In) WITH n.i AS x, n.i AS y CALL (y) { MATCH (x:In) RETURN 5 IN x AS r } RETURN r",
        "MATCH (n:In) WITH n.i AS x CALL { MATCH (x:In) RETURN 5 IN x AS r UNION MATCH (x:In) RETURN 5 IN x AS r } RETURN r" })
      assertThatThrownBy(() -> flags(query, Map.of())).as(query).hasStackTraceContaining("IN requires a list");
  }

  /**
   * A name bound to a stored value that another clause binds again is no longer that value (issue #14912): the loop variable of a
   * FOREACH is the element inside its body, and a subquery or a procedure that returns the name is refused when the statement is
   * parsed.
   */
  @Test
  void aNameBoundAgainByAnotherClauseIsNotTheStoredValue() {
    database.getSchema().createVertexType("In");
    database.transaction(() -> database.command("opencypher", "CREATE (:In {i: 5})").close());

    // the body reads the variable of the outside
    database.transaction(() -> assertThat(commandFlags(
        "MATCH (n:In) WITH n, n.i AS x FOREACH (y IN [1] | SET n.g = 5 IN x) RETURN n.g AS r")).containsExactly(true));
    database.transaction(() -> assertThat(commandFlags(
        "MATCH (n:In) WITH n.i AS x CALL { MATCH (m:In) RETURN m AS y } RETURN 5 IN x AS r")).containsExactly(true));

    // x is the node the loop walks, which is no list
    assertThatThrownBy(() -> database.transaction(
        () -> commandFlags("MATCH (n:In) WITH n, n.i AS x FOREACH (x IN [n] | SET n.f = 5 IN x) RETURN true AS r")))
        .hasStackTraceContaining("IN requires a list");
    assertThatThrownBy(() -> database.transaction(
        () -> commandFlags("MATCH (n:In) WITH n, n.i AS x FOREACH (x IN [1] | SET n.f = 5 IN x) RETURN true AS r")))
        .hasStackTraceContaining("IN requires a list");
    // after the loop x is the stored value again, as Neo4j 5.26 answers (issue #15406)
    database.transaction(() -> assertThat(commandFlags(
        "MATCH (n:In) WITH n, n.i AS x FOREACH (x IN [n] | SET n.f = 1) RETURN 5 IN x AS r")).containsExactly(true));
    database.transaction(() -> assertThat(commandFlags(
        "MATCH (n:In) WITH n, n.i AS x FOREACH (x IN [n] | SET n.f = 1) WITH x RETURN 5 IN x AS r")).containsExactly(true));

    for (final String query : new String[] {
        "MATCH (n:In) WITH n.i AS x CALL { MATCH (m:In) RETURN m AS x } RETURN 5 IN x AS r",
        "MATCH (n:In) WITH n.i AS x CALL db.labels() YIELD label AS x RETURN 5 IN x AS r" })
      assertThatThrownBy(() -> commandFlags(query)).as(query).hasStackTraceContaining("VariableAlreadyBound");
  }

  /**
   * Issue #15406: {@code max} and {@code min} of a stored value, and a variable a CALL { } body returns bound to one, keep the type
   * Neo4j cannot know before the run, so a scalar there is a one-element list (every answer below is Neo4j 5.26's).
   */
  @Test
  void aStoredScalarThroughAnAggregateOrACallBodyIsAOneElementList() {
    database.getSchema().createVertexType("In");
    database.transaction(() -> database.command("opencypher", "CREATE (:In {i: 5})").close());

    for (final String query : new String[] {
        "MATCH (n:In) RETURN 5 IN max(n.i) AS r",
        "MATCH (n:In) RETURN 5 IN min(n.i) AS r",
        "MATCH (n:In) RETURN 5 IN max(n.i + 0) AS r",
        "MATCH (n:In) RETURN 5 IN coalesce(max(n.i), 0) AS r",
        "MATCH (n:In) WITH max(n.i) AS x RETURN 5 IN x AS r",
        "MATCH (n:In) WITH n.i AS y RETURN 5 IN max(y) AS r",
        "MATCH (n:In) CALL (n) { RETURN n.i AS x } RETURN 5 IN x AS r",
        "MATCH (n:In) CALL { WITH n RETURN n.i AS x } RETURN 5 IN x AS r",
        "MATCH (n:In) CALL (n) { WITH n.i AS y RETURN y AS x } RETURN 5 IN x AS r",
        "MATCH (n:In) CALL (n) { RETURN n.i AS x } WITH x RETURN 5 IN x AS r",
        "MATCH (n:In) CALL (n) { RETURN n.i AS x } RETURN 5 IN max(x) AS r",
        "MATCH (n:In) CALL (n) { RETURN max(n.i) AS x } RETURN 5 IN x AS r",
        "MATCH (n:In) CALL (n) { UNWIND [n.i] AS x RETURN x } RETURN 5 IN x AS r",
        "MATCH (n:In) CALL (n) { RETURN collect(n.i) AS c } UNWIND c AS x RETURN 5 IN x AS r",
        "MATCH (n:In) CALL () { MATCH (m:In) RETURN m.i AS x } RETURN 5 IN x AS r",
        "MATCH (n:In) CALL (n) { RETURN n.i AS x UNION RETURN 5 AS x } RETURN 5 IN x AS r",
        "MATCH (n:In) WITH n.i AS y CALL (y) { RETURN y AS x } RETURN 5 IN x AS r",
        "MATCH (n:In) WITH n.i AS y CALL (y) { CALL (y) { RETURN y AS z } RETURN z AS x } RETURN 5 IN x AS r",
        "MATCH (n:In) WITH n.i AS y CALL { WITH y RETURN y AS x } RETURN 5 IN x AS r" })
      assertThat(flags(query, Map.of())).as(query).containsExactly(true);

    // the body of EXISTS / COUNT / COLLECT reads the variable of the outside
    assertThat(flags("MATCH (n:In) WITH n.i AS x RETURN EXISTS { MATCH (m:In) WHERE 5 IN x } AS r", Map.of())).containsExactly(true);
    assertThat(flags("MATCH (n:In) WITH n.i AS x WHERE EXISTS { MATCH (m:In) WHERE 5 IN x } RETURN true AS r", Map.of()))
        .containsExactly(true);
    try (final ResultSet rs = database.query("opencypher", "MATCH (n:In) WITH n.i AS x RETURN COUNT { MATCH (m:In) WHERE 5 IN x } AS c, "
        + "COLLECT { MATCH (m:In) WHERE 5 IN x RETURN m.i } AS l")) {
      final Result row = rs.next();
      assertThat(((Number) row.getProperty("c")).longValue()).isEqualTo(1L);
      assertThat((List<Object>) row.getProperty("l")).containsExactly(5);
    }
  }

  /** What Neo4j types before the run and is no list stays refused, through an aggregate and a CALL { } body too (issue #15406). */
  @Test
  void aValueTypedBeforeTheRunIsStillRefusedThroughAnAggregateOrACallBody() {
    database.getSchema().createVertexType("In");
    database.transaction(() -> database.command("opencypher", "CREATE (:In {i: 5})").close());

    for (final String query : new String[] {
        "MATCH (n:In) RETURN 5 IN 5 AS r",
        "MATCH (n:In) RETURN 5 IN max(5) AS r",
        "MATCH (n:In) RETURN 5 IN count(n) AS r",
        "MATCH (n:In) RETURN 5 IN sum(n.i) AS r",
        "MATCH (n:In) RETURN 5 IN avg(n.i) AS r",
        "MATCH (n:In) RETURN 5 IN max(toInteger(n.i)) AS r",
        "MATCH (n:In) WITH max(5) AS x RETURN 5 IN x AS r",
        "MATCH (n:In) CALL (n) { RETURN 5 AS x } RETURN 5 IN x AS r",
        "MATCH (n:In) CALL (n) { RETURN 5 AS x UNION RETURN 6 AS x } RETURN 5 IN x AS r",
        "MATCH (n:In) CALL (n) { RETURN toInteger(n.i) AS x } RETURN 5 IN x AS r",
        // the body does not import y, so its own y is not the stored value of the outside
        "MATCH (n:In) WITH n.i AS y CALL () { UNWIND [5] AS y RETURN y AS x } RETURN 5 IN x AS r",
        // a name the body returns is what the body bound to it
        "MATCH (n:In) WITH n.i AS y CALL (y) { RETURN 5 AS x } RETURN 5 IN x AS r" })
      assertThatThrownBy(() -> flags(query, Map.of())).as(query).hasStackTraceContaining("IN requires a list");
  }

  private List<Boolean> commandFlags(final String query) {
    final List<Boolean> flags = new ArrayList<>();
    try (final ResultSet rs = database.command("opencypher", query)) {
      while (rs.hasNext())
        flags.add(rs.next().getProperty("r"));
    }
    return flags;
  }

  private long count(final String query, final Map<String, Object> parameters) {
    try (final ResultSet rs = database.query("opencypher", query, parameters)) {
      return ((Number) rs.next().getProperty("c")).longValue();
    }
  }

  private List<Integer> ids(final String query, final Map<String, Object> parameters) {
    final List<Integer> ids = new ArrayList<>();
    try (final ResultSet rs = database.query("opencypher", query, parameters)) {
      while (rs.hasNext())
        ids.add(((Number) rs.next().getProperty("id")).intValue());
    }
    return ids;
  }

  private List<Boolean> flags(final String query, final Map<String, Object> parameters) {
    final List<Boolean> flags = new ArrayList<>();
    try (final ResultSet rs = database.query("opencypher", query, parameters)) {
      while (rs.hasNext())
        flags.add(rs.next().getProperty("r"));
    }
    return flags;
  }

  private List<String> keys(final String query, final Map<String, Object> parameters) {
    final List<String> keys = new ArrayList<>();
    try (final ResultSet rs = database.query("opencypher", query, parameters)) {
      while (rs.hasNext())
        keys.add(rs.next().getProperty("k"));
    }
    return keys;
  }

  private String plan(final String query, final Map<String, Object> parameters) {
    try (final ResultSet rs = database.query("opencypher", "PROFILE " + query, new HashMap<>(parameters))) {
      while (rs.hasNext())
        rs.next();
      return rs.getExecutionPlan().orElseThrow().prettyPrint(0, 2);
    }
  }
}
