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
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.exception.CommandParsingException;
import com.arcadedb.graph.Vertex;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Regression tests for what a MERGE matches and binds: literal strings and list keys in the pattern map, identifier quoting and
 * the onMatchProps argument of {@code merge.node}, path variables, and the clause-at-a-time visibility of a MERGE fed by a
 * CALL subquery or a UNION.
 * <p>
 * Each nested class holds the regression tests of one GitHub issue, named in its Javadoc.
 */
class CypherMergeMatchingRegressionTest {
  /**
   * Regression tests for #13133: a string literal in the property map of a MERGE pattern was read as the name of a variable of
   * the row, or as {@code variable.property}, so {@code UNWIND ['zz'] AS x MERGE (n:L {name: 'x'})} stored {@code zz}. A literal is a
   * value: the expected results are those of Neo4j 5.26 and of CREATE.
   */
  @Nested
  class MergeLiteralString extends TestHelper {

    // Regression: #13133
    @Test
    void aLiteralNamingABoundVariableIsStoredAsWritten() {
      final List<Object> names = names("UNWIND ['zz'] AS x MERGE (n:L {name: 'x'}) RETURN n.name AS v");
      assertThat(names).containsExactly("x");
      assertThat(names("MATCH (n:L) RETURN n.name AS v")).containsExactly("x");
    }

    // Regression: #13133
    @Test
    void aLiteralOfTheFormVariableDotPropertyIsStoredAsWritten() {
      assertThat(names("UNWIND [{k: 'zz'}] AS row MERGE (n:M {name: 'row.k'}) RETURN n.name AS v")).containsExactly("row.k");
      assertThat(names("UNWIND [{k: 'zz'}] AS row MERGE (n:N {name: \"row.k\"}) RETURN n.name AS v")).containsExactly("row.k");
    }

    // Regression: #13133
    @Test
    void aLiteralStartingWithTheNameOfABoundNodeDoesNotReadItsProperty() {
      database.transaction(() -> database.command("opencypher", "CREATE (:E {k: 1})"));
      assertThat(names("MATCH (e:E) MERGE (n:Doc {title: 'e.g'}) RETURN n.title AS v")).containsExactly("e.g");
      assertThat(names("MATCH (e:E) MERGE (n:Doc {title: 'e.k'}) RETURN n.title AS v")).containsExactly("e.k");
    }

    // Regression: #13133
    @Test
    void aLiteralOnARelationshipIsStoredAsWritten() {
      final List<Object> names = names("UNWIND ['zz'] AS x MERGE (a:P {k: 1})-[r:R {name: 'x'}]->(b:P {k: 2}) RETURN r.name AS v");
      assertThat(names).containsExactly("x");
      assertThat(names("MATCH ()-[r:R]->() RETURN r.name AS v")).containsExactly("x");
    }

    // Regression: #13133
    @Test
    void theMergedNodeIsFoundAgainByTheSameStatement() {
      for (int i = 0; i < 3; i++)
        assertThat(names("UNWIND ['zz'] AS x MERGE (n:L {name: 'x'}) RETURN n.name AS v")).containsExactly("x");
      assertThat(names("MATCH (n:L) RETURN count(n) AS v")).containsExactly(1L);
      assertThat(names("MATCH (n:L {name: 'x'}) RETURN n.name AS v")).containsExactly("x");
    }

    // Regression: #13133
    @Test
    void aLiteralInAPathMergeWithABoundEndpointIsStoredAsWritten() {
      database.transaction(() -> database.command("opencypher", "CREATE (:P {k: 1})"));
      assertThat(names("MATCH (a:P {k: 1}) UNWIND ['zz'] AS x MERGE (a)-[r:R]->(b:Q {name: 'x'}) RETURN b.name AS v")).containsExactly("x");
      // the same statement again: it must match the path the first run created instead of creating a second one
      assertThat(names("MATCH (a:P {k: 1}) UNWIND ['zz'] AS x MERGE (a)-[r:R]->(b:Q {name: 'x'}) RETURN b.name AS v")).containsExactly("x");
      assertThat(names("MATCH (b:Q) RETURN count(b) AS v")).containsExactly(1L);
    }

    // Regression: #13133
    @Test
    void aParameterAndAVariableStillFeedTheMap() {
      final Map<String, Object> params = Map.of("p", "param");
      assertThat(names("UNWIND ['var'] AS x MERGE (n:V {a: x, b: $p, c: 'x'}) RETURN n.a AS v", params)).containsExactly("var");
      assertThat(names("MATCH (n:V) RETURN n.b AS v")).containsExactly("param");
      assertThat(names("MATCH (n:V) RETURN n.c AS v")).containsExactly("x");
    }

    private List<Object> names(final String query) {
      return names(query, Map.of());
    }

    private List<Object> names(final String query, final Map<String, Object> params) {
      final List<Object> values = new ArrayList<>();
      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher", query, params)) {
          while (rs.hasNext()) {
            final Result row = rs.next();
            values.add(row.getProperty("v"));
          }
        }
      });
      return values;
    }
  }

  /**
   * Regression test for GitHub issue #8072, a follow-up to #7858: the lookup query {@code merge.node} builds to
   * decide whether a node already exists spliced the caller's label and every match-property key between raw
   * back-ticks.
   * <p>
   * Inside a back-tick quoted identifier a backslash escapes the character after it, so {@code `a\b`} names the
   * property {@code ab} and {@code `a\`} never closes at all. The procedure therefore looked up a name the caller
   * never asked for - matching nothing, so a second node was created - or produced a statement that does not parse.
   * Both splices now go through {@link com.arcadedb.query.sql.parser.Identifier#quote}, the helper #7858
   * standardised on.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class MergeNodeIdentifierQuoting {
    private static final String MERGE = "CALL merge.node($labels, $match, $create) YIELD node RETURN node";

    private Database database;

    @BeforeEach
    void setUp() {
      database = new DatabaseFactory("./target/databases/cypher-merge-node-identifier-quoting-8072").create();
    }

    @AfterEach
    void tearDown() {
      if (database != null) {
        database.drop();
        database = null;
      }
    }

    // Regression: #8072
    /**
     * A backslash inside the label used to be swallowed by the SQL parser, so the lookup ran against a type that
     * does not exist and every call merged a fresh node.
     */
    @Test
    void aLabelCarryingABackslashMergesOntoTheSameNode() {
      mergeTwice(List.of("Pers\\on"), Map.of("id", 1));
      assertThat(countOf("Pers\\on")).isEqualTo(1);
    }

    // Regression: #8072
    /** The same for a back-tick, which closed the identifier early and ran the rest of the name as SQL. */
    @Test
    void aLabelCarryingABackTickMergesOntoTheSameNode() {
      mergeTwice(List.of("Pers`on"), Map.of("id", 1));
      assertThat(countOf("Pers`on")).isEqualTo(1);
    }

    // Regression: #8072
    /** A trailing backslash escapes the closing back-tick, so the statement did not even parse. */
    @Test
    void aLabelEndingWithABackslashMergesOntoTheSameNode() {
      mergeTwice(List.of("Person\\"), Map.of("id", 1));
      assertThat(countOf("Person\\")).isEqualTo(1);
    }

    // Regression: #8072
    /**
     * The property keys of {@code matchProps} are the second splice, and a name mangled there makes the WHERE
     * clause compare a property nobody wrote - which matches nothing and merges a duplicate.
     */
    @Test
    void aMatchPropertyKeyCarryingABackslashMergesOntoTheSameNode() {
      mergeTwice(List.of("Backslash8072"), Map.of("we\\ird", 1));
      assertThat(countOf("Backslash8072")).isEqualTo(1);
    }

    // Regression: #8072
    /** Same splice, back-tick instead: it closed the identifier and left {@code on` = ?} as loose SQL. */
    @Test
    void aMatchPropertyKeyCarryingABackTickMergesOntoTheSameNode() {
      mergeTwice(List.of("BackTick8072"), Map.of("we`ird", 1));
      assertThat(countOf("BackTick8072")).isEqualTo(1);
    }

    // Regression: #8072
    /** A key ending with a backslash swallowed the closing back-tick and ran {@code = ?} into the identifier. */
    @Test
    void aMatchPropertyKeyEndingWithABackslashMergesOntoTheSameNode() {
      mergeTwice(List.of("TrailingSlash8072"), Map.of("weird\\", 1));
      assertThat(countOf("TrailingSlash8072")).isEqualTo(1);
    }

    // Regression: #8072
    /**
     * The node the second call returns has to be the one the first created, not merely a node with the same
     * count: a lookup that quietly matches the wrong record would satisfy the counts above.
     */
    @Test
    void theSecondCallReturnsTheNodeTheFirstCreated() {
      final String firstRid = mergeOnce(List.of("Ident\\ity8072"), Map.of("we\\ird", 7));
      final String secondRid = mergeOnce(List.of("Ident\\ity8072"), Map.of("we\\ird", 7));
      assertThat(secondRid).isEqualTo(firstRid);
    }

    // Regression: #8072
    /**
     * The escaping must not make two genuinely different names collide: a property key that the old splice
     * mangled INTO another key has to stay distinct from it.
     */
    @Test
    void twoKeysThatTheOldSpliceCollapsedStayDistinct() {
      mergeOnce(List.of("Distinct8072"), Map.of("we\\ird", 1));
      mergeOnce(List.of("Distinct8072"), Map.of("weird", 1));
      assertThat(countOf("Distinct8072")).as("`we\\ird` and `weird` are different properties").isEqualTo(2);
    }

    private void mergeTwice(final List<String> labels, final Map<String, Object> matchProps) {
      mergeOnce(labels, matchProps);
      mergeOnce(labels, matchProps);
    }

    private String mergeOnce(final List<String> labels, final Map<String, Object> matchProps) {
      try (final ResultSet resultSet = database.command("opencypher", MERGE,
          Map.of("labels", labels, "match", matchProps, "create", Map.of()))) {
        assertThat(resultSet.hasNext()).isTrue();
        final Vertex node = resultSet.next().getProperty("node");
        return node.getIdentity().toString();
      }
    }

    private long countOf(final String typeName) {
      return database.countType(typeName, false);
    }
  }

  /**
   * Regression test for GitHub issue #8117: {@code merge.node} declared {@code getMaxArgs() == 3} and read only
   * {@code (labels, matchProps, createProps)}, so APOC's fourth parameter - {@code onMatchProps}, applied when the
   * node already existed - had no implementation behind it at all: the four-argument call failed outright with
   * "expects 3 arguments but got 4", with no way to express "set these properties when the node already existed".
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class MergeNodeOnMatchProps extends TestHelper {
    private static final String MERGE =
        "CALL merge.node($labels, $match, $create, $onMatch) YIELD node RETURN node";

    // Regression: #8117
    @Test
    void onMatchPropsIsAppliedWhenTheNodeAlreadyExists() {
      merge(List.of("Person8117"), Map.of("id", 1), Map.of("createdOnly", true), Map.of());
      final Vertex node = merge(List.of("Person8117"), Map.of("id", 1), Map.of("createdOnly", true),
          Map.of("visits", 2));

      assertThat(node.get("visits")).isEqualTo(2);
      // matchProps/createProps of the second (matching) call must not overwrite what the first call set.
      assertThat(node.get("createdOnly")).isEqualTo(true);
      assertThat(countOf("Person8117")).isEqualTo(1);
    }

    // Regression: #8117
    @Test
    void onMatchPropsIsNotAppliedOnTheCreateBranch() {
      final Vertex node = merge(List.of("Person8117Created"), Map.of("id", 1), Map.of(), Map.of("visits", 99));

      assertThat(node.getPropertyNames()).doesNotContain("visits");
    }

    // Regression: #8117
    @Test
    void omittingOnMatchPropsKeepsThePreviousThreeArgumentBehaviour() {
      try (final ResultSet resultSet = database.command("opencypher",
          "CALL merge.node($labels, $match, $create) YIELD node RETURN node",
          Map.of("labels", List.of("Person8117Legacy"), "match", Map.of("id", 1), "create", Map.of()))) {
        assertThat(resultSet.hasNext()).isTrue();
      }
      assertThat(countOf("Person8117Legacy")).isEqualTo(1);
    }

    // Regression: #8117
    @Test
    void aFifthArgumentIsStillRejected() {
      assertThatThrownBy(() -> database.command("opencypher",
          "CALL merge.node($labels, $match, $create, $onMatch, $extra) YIELD node RETURN node",
          Map.of("labels", List.of("Person8117"), "match", Map.of(), "create", Map.of(), "onMatch", Map.of(),
              "extra", Map.of())).close())
          .hasMessageContaining("5");
    }

    private Vertex merge(final List<String> labels, final Map<String, Object> matchProps,
                         final Map<String, Object> createProps, final Map<String, Object> onMatchProps) {
      try (final ResultSet resultSet = database.command("opencypher", MERGE,
          Map.of("labels", labels, "match", matchProps, "create", createProps, "onMatch", onMatchProps))) {
        assertThat(resultSet.hasNext()).isTrue();
        return resultSet.next().getProperty("node");
      }
    }

    private long countOf(final String typeName) {
      return database.countType(typeName, false);
    }
  }

  /**
   * Regression tests for #11575: MERGE and the inline map of a MATCH compared a stored list with the pattern's list through
   * Java {@code equals}, so a list of {@code Long} never matched the same list of {@code Integer}, and a primitive array
   * (what a numeric JSON array nested in an HTTP parameter becomes) matched nothing, not even an identical array: every
   * {@code UNWIND $rows AS row MERGE (n:T {key: row.key})} run created another node. Lists now compare element by element,
   * as {@code =} compares them.
   */
  @Nested
  class MergeNumericListKey extends TestHelper {

    // Regression: #11575
    @Test
    void mergeOnAPrimitiveArrayKeyFindsTheNodeItCreated() {
      final Map<String, Object> params = Map.of("rows", List.of(Map.of("key", new long[] { 1, 2 })));
      for (int i = 0; i < 3; i++)
        database.transaction(() -> database.command("opencypher", "UNWIND $rows AS row MERGE (n:T {key: row.key})", params));
      assertThat(count("MATCH (n:T) RETURN count(n) AS c")).isEqualTo(1L);

      final Map<String, Object> doubles = Map.of("rows", List.of(Map.of("key", new double[] { 1.5, 2.5 })));
      for (int i = 0; i < 3; i++)
        database.transaction(() -> database.command("opencypher", "UNWIND $rows AS row MERGE (n:D {key: row.key})", doubles));
      assertThat(count("MATCH (n:D) RETURN count(n) AS c")).isEqualTo(1L);
    }

    // Regression: #11575
    @Test
    void mergeOnAListKeyMatchesAcrossNumberClasses() {
      database.transaction(() -> database.command("opencypher", "CREATE (n:T {key: [1, 2]})"));
      database.transaction(() -> database.command("opencypher", "MERGE (n:T {key: $key})", Map.of("key", List.of(1, 2))));
      database.transaction(() -> database.command("opencypher", "MERGE (n:T {key: $key})", Map.of("key", new long[] { 1, 2 })));
      database.transaction(() -> database.command("opencypher", "MERGE (n:T {key: [1.0, 2.0]})"));
      assertThat(count("MATCH (n:T) RETURN count(n) AS c")).isEqualTo(1L);

      database.transaction(() -> database.command("opencypher", "MERGE (n:T {key: [1, 2, 3]})"));
      database.transaction(() -> database.command("opencypher", "MERGE (n:T {key: [2, 1]})"));
      assertThat(count("MATCH (n:T) RETURN count(n) AS c")).isEqualTo(3L);
    }

    // Regression: #11575
    @Test
    void relationshipMergeOnAPrimitiveArrayKey() {
      database.transaction(() -> database.command("opencypher", "CREATE (:A {id: 1}), (:A {id: 2})"));
      final Map<String, Object> params = Map.of("rows", List.of(Map.of("key", new long[] { 1, 2 })));
      for (int i = 0; i < 3; i++)
        database.transaction(() -> database.command("opencypher",
            "UNWIND $rows AS row MATCH (a:A {id: 1}), (b:A {id: 2}) MERGE (a)-[r:R {key: row.key}]->(b)", params));
      assertThat(count("MATCH ()-[r:R]->() RETURN count(r) AS c")).isEqualTo(1L);
    }

    // Regression: #11575
    @Test
    void inlineMatchFindsAStoredPrimitiveArray() {
      final Map<String, Object> params = Map.of("rows", List.of(Map.of("key", new long[] { 1, 2 })));
      database.transaction(() -> database.command("opencypher", "UNWIND $rows AS row CREATE (n:T {key: row.key})", params));
      assertThat(count("UNWIND $rows AS row MATCH (n:T {key: row.key}) RETURN count(n) AS c", params)).isEqualTo(1L);
      assertThat(count("MATCH (n:T {key: [1, 2]}) RETURN count(n) AS c", Map.of())).isEqualTo(1L);
      assertThat(count("MATCH (n:T {key: [1, 2, 3]}) RETURN count(n) AS c", Map.of())).isEqualTo(0L);
    }

    // Regression: #11575
    @Test
    void mergeOnABinaryKey() {
      final Map<String, Object> params = Map.of("key", new byte[] { 1, 2, 3 });
      for (int i = 0; i < 3; i++)
        database.transaction(() -> database.command("opencypher", "MERGE (n:B {key: $key})", params));
      assertThat(count("MATCH (n:B) RETURN count(n) AS c")).isEqualTo(1L);
    }

    // Regression: #11575
    @Test
    void mergeOnANestedListKeyMatchesAcrossNumberClasses() {
      database.transaction(() -> database.command("opencypher", "CREATE (n:N {key: [[1, 2]]})"));
      database.transaction(() -> database.command("opencypher", "MERGE (n:N {key: $key})", Map.of("key", List.of(List.of(1, 2)))));
      database.transaction(() -> database.command("opencypher", "MERGE (n:N {key: $key})", Map.of("key", List.of(new long[] { 1, 2 }))));
      assertThat(count("MATCH (n:N) RETURN count(n) AS c")).isEqualTo(1L);

      database.transaction(() -> database.command("opencypher", "MERGE (n:N {key: $key})", Map.of("key", List.of(List.of(2, 1)))));
      assertThat(count("MATCH (n:N) RETURN count(n) AS c")).isEqualTo(2L);
    }

    // Regression: #11575
    /** BINARY stays separate from numeric lists: a byte[] key never matches a list or long[] holding the same values. */
    @Test
    void aBinaryKeyNeverMatchesANumericListWithTheSameValues() {
      database.transaction(() -> database.command("opencypher", "MERGE (n:B {key: $key})", Map.of("key", new byte[] { 1, 2, 3 })));
      database.transaction(() -> database.command("opencypher", "MERGE (n:B {key: [1, 2, 3]})"));
      database.transaction(() -> database.command("opencypher", "MERGE (n:B {key: $key})", Map.of("key", new long[] { 1, 2, 3 })));
      // the list and the long[] are one numeric key; the byte[] is a second, separate node
      assertThat(count("MATCH (n:B) RETURN count(n) AS c")).isEqualTo(2L);
    }

    // Regression: #11575
    /** A native temporal parameter compares with a stored temporal inside a list as it does alone, and as {@code =} does. */
    @Test
    void aListOfNativeTemporalsMatchesAsEqualsDoes() {
      final LocalDateTime local = LocalDateTime.of(2024, 5, 6, 7, 8, 9);
      final Instant instant = local.toInstant(ZoneOffset.UTC);
      database.transaction(() -> database.command("opencypher", "CREATE (:E {d: $d, l: $l})",
          Map.of("d", local, "l", List.of(local))));
      final Map<String, Object> params = Map.of("d", instant, "l", List.of(instant));
      assertThat(count("MATCH (n:E) WHERE n.d = $d RETURN count(n) AS c", params)).isEqualTo(1L);
      assertThat(count("MATCH (n:E) WHERE n.l = $l RETURN count(n) AS c", params)).isEqualTo(1L);
      assertThat(count("MATCH (n:E {d: $d}) RETURN count(n) AS c", params)).isEqualTo(1L);
      assertThat(count("MATCH (n:E {l: $l}) RETURN count(n) AS c", params)).isEqualTo(1L);
      database.transaction(() -> database.command("opencypher", "MERGE (n:E {l: $l})", params));
      assertThat(count("MATCH (n:E) RETURN count(n) AS c")).isEqualTo(1L);
    }

    private long count(final String query) {
      return count(query, Map.of());
    }

    private long count(final String query, final Map<String, Object> params) {
      try (final ResultSet rs = database.query("opencypher", query, params)) {
        return rs.next().<Number>getProperty("c").longValue();
      }
    }
  }

  /**
   * Regression tests for GitHub issue #7169: inserting a no-op {@code OPTIONAL MATCH (:NoSuchLabel) WHERE false}
   * barrier plus a scope-preserving {@code WITH} into a query changed its answer.
   * <p>
   * The reported divergence - an {@code OPTIONAL MATCH} written straight after a {@code MERGE} bound {@code null}
   * where the barriered form bound the relationship the MERGE had just created - is the clause-scoped relationship
   * uniqueness bug of issue #7165, and the first test here pins the reporter's own pair against it. Cypher scopes
   * relationship uniqueness to a single clause, so the {@code OPTIONAL MATCH} may bind the very edge the
   * {@code MERGE} bound: the barriered form was the correct one.
   * <p>
   * Reproducing that pair exposed a second, independent defect in the same query, which the rest of this class
   * covers: {@code MERGE p = ...} did not bind {@code p} to the path it merged. It bound a flat list of only the
   * elements the pattern happened to <i>name</i>, so an anonymous hop simply disappeared - the reporter's
   * three-node, two-relationship pattern reported {@code length(p0) = 1}, and a pattern that names nothing at all
   * bound an empty path. MATCH and CREATE have always bound a real path over every element of the pattern,
   * named or not, and MERGE now does the same.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class MergePathBinding extends TestHelper {

    private static final String BARRIER = "OPTIONAL MATCH (__optional_probe:NoSuchLabel) WHERE false";

    // Regression: #7169
    /**
     * The reporter's pair, reduced to the two clauses that carried the divergence. Both forms must report the
     * relationship the MERGE bound: the {@code OPTIONAL MATCH} is a clause of its own, so {@code r0} is not one of
     * <i>its</i> relationships and the uniqueness rule has nothing to reject.
     */
    @Test
    void anOptionalMatchAfterMergeBindsTheMergedRelationshipWithOrWithoutABarrier() {
      final String withoutBarrier = """
          MERGE p0 = (n0:l5:l3 {id: 128})<-[r0:rt3 {klist: ["9v6OzPkCL"]}]-(:l3:l8:l5 {id: 129})<-[:rt9 {id: 398}]-(:l3:l8 {id: 130})
          OPTIONAL MATCH (:l3&l5&l8)-[r1:rt3|rt5 {klist: ["9v6OzPkCL"]}]->(n0)
          RETURN r1.klist[0] AS bound, length(p0) AS len""";
      final String withBarrier = """
          MERGE p0 = (n0:l5:l3 {id: 128})<-[r0:rt3 {klist: ["9v6OzPkCL"]}]-(:l3:l8:l5 {id: 129})<-[:rt9 {id: 398}]-(:l3:l8 {id: 130})
          """ + BARRIER + """

          WITH n0, r0, p0
          """ + BARRIER + """

          WITH n0, r0, p0
          OPTIONAL MATCH (:l3&l5&l8)-[r1:rt3|rt5 {klist: ["9v6OzPkCL"]}]->(n0)
          RETURN r1.klist[0] AS bound, length(p0) AS len""";

      final List<Result> plain = command(withoutBarrier);
      wipe();
      final List<Result> barriered = command(withBarrier);

      assertThat(plain).hasSize(1);
      assertThat(barriered).hasSize(1);
      assertThat((Object) plain.get(0).getProperty("bound"))
          .as("the OPTIONAL MATCH is a clause of its own, so the edge the MERGE bound is one it may bind")
          .isEqualTo("9v6OzPkCL");
      assertThat((Object) barriered.get(0).getProperty("bound")).isEqualTo(plain.get(0).getProperty("bound"));
      assertThat(((Number) plain.get(0).getProperty("len")).intValue())
          .as("the merged pattern is two relationships long, the second one being anonymous")
          .isEqualTo(2);
      assertThat((Object) barriered.get(0).getProperty("len")).isEqualTo(plain.get(0).getProperty("len"));
    }

    // Regression: #7169
    /**
     * The reporter's path variable. Two relationships were written, so the path is two long - the second hop being
     * anonymous does not remove it from the path any more than an anonymous node removes a node.
     */
    @Test
    void aMergedPathSpansEveryHopEvenWhenTheHopIsAnonymous() {
      final String query = """
          MERGE p = (a:A {id: 1})<-[r:R1 {t: 'x'}]-(b:B {id: 2})<-[:R2 {t: 'y'}]-(c:C {id: 3})
          RETURN length(p) AS len, size(nodes(p)) AS nodeCount, size(relationships(p)) AS relCount""";

      assertPathShape(query, 2, 3, 2);
      // ...and identically on the second run, which takes the match branch rather than the create branch.
      assertPathShape(query, 2, 3, 2);
    }

    // Regression: #7169
    /** Nothing in the pattern is named, so the old implementation had nothing to list and bound an empty path. */
    @Test
    void aMergedPathIsBoundEvenWhenThePatternNamesNothing() {
      final String query = """
          MERGE p = (:A {id: 21})-[:R1 {t: 'z'}]->(:B {id: 22})
          RETURN length(p) AS len, size(nodes(p)) AS nodeCount, size(relationships(p)) AS relCount""";

      assertPathShape(query, 1, 2, 1);
      assertPathShape(query, 1, 2, 1);
    }

    // Regression: #7169
    /**
     * MERGE reaches an existing path through three different walkers - a full scan when no endpoint is bound, an
     * index seek over the unbound endpoint of a single-relationship pattern, and an outward walk from a bound
     * anchor - and each one has to describe the path it found the same way.
     */
    @Test
    void everyMatchBranchDescribesTheFoundPathTheSameWay() {
      database.transaction(() -> {
        database.command("sql", "CREATE VERTEX TYPE A IF NOT EXISTS");
        database.command("sql", "CREATE PROPERTY A.id IF NOT EXISTS INTEGER");
        database.command("sql", "CREATE INDEX IF NOT EXISTS ON A (id) UNIQUE");
      });
      database.transaction(() -> database.command("opencypher",
          "CREATE (:A {id: 31})-[:R1 {t: 'q'}]->(:B {id: 32})-[:R2 {t: 'w'}]->(:C {id: 33})"));

      // full scan: no endpoint is bound and the pattern spans two relationships
      assertPathShape("""
          MERGE p = (:A {id: 31})-[:R1 {t: 'q'}]->(:B {id: 32})-[:R2 {t: 'w'}]->(:C {id: 33})
          RETURN length(p) AS len, size(nodes(p)) AS nodeCount, size(relationships(p)) AS relCount""", 2, 3, 2);

      // index seek: a single relationship whose unbound endpoint carries an indexed property
      assertPathShape("""
          MATCH (b:B {id: 32})
          MERGE p = (:A {id: 31})-[:R1 {t: 'q'}]->(b)
          RETURN length(p) AS len, size(nodes(p)) AS nodeCount, size(relationships(p)) AS relCount""", 1, 2, 1);

      // anchor walk: the bound anchor sits in the middle, so the walk runs right then left
      assertPathShape("""
          MATCH (b:B {id: 32})
          MERGE p = (:A {id: 31})-[:R1 {t: 'q'}]->(b)-[:R2 {t: 'w'}]->(:C {id: 33})
          RETURN length(p) AS len, size(nodes(p)) AS nodeCount, size(relationships(p)) AS relCount""", 2, 3, 2);

      // anchor walk, left half only: the bound anchor is the pattern's last node, so there is no right side to
      // walk and the whole path is discovered backwards. Two relationships keep it off the index-seek fast path.
      assertPathShape("""
          MATCH (c:C {id: 33})
          MERGE p = (:A {id: 31})-[:R1 {t: 'q'}]->(:B {id: 32})-[:R2 {t: 'w'}]->(c)
          RETURN length(p) AS len, size(nodes(p)) AS nodeCount, size(relationships(p)) AS relCount""", 2, 3, 2);
    }

    // Regression: #7169
    /** A single-node MERGE binds a zero-length path over that node, on both the create and the match branch. */
    @Test
    void aSingleNodeMergeBindsAZeroLengthPath() {
      final String named = """
          MERGE p = (a:A {id: 41})
          RETURN length(p) AS len, size(nodes(p)) AS nodeCount, size(relationships(p)) AS relCount""";
      assertPathShape(named, 0, 1, 0);
      assertPathShape(named, 0, 1, 0);

      final String anonymous = """
          MERGE p = (:A {id: 42})
          RETURN length(p) AS len, size(nodes(p)) AS nodeCount, size(relationships(p)) AS relCount""";
      assertPathShape(anonymous, 0, 1, 0);
      assertPathShape(anonymous, 0, 1, 0);
    }

    // Regression: #7169
    /**
     * The semantic validator refuses a single-node MERGE over a variable an earlier clause bound, so no query can
     * reach the short-circuit branch that check guards. Pinned here so that stays true: were the validator ever to
     * let the shape through, the branch behind it has to bind the path rather than silently leave it unset.
     */
    @Test
    void aSingleNodeMergeCannotRebindAnAlreadyBoundVariable() {
      database.transaction(() -> database.command("opencypher", "CREATE (:A {id: 43})"));

      assertThatThrownBy(() -> command("MATCH (a:A {id: 43}) MERGE p = (a) RETURN length(p) AS len"))
          .isInstanceOf(CommandParsingException.class)
          .hasMessageContaining("already defined");
    }

    // Regression: #7169
    /**
     * The real assertion behind all of the above: a path is a path whichever clause bound it. MERGE's create
     * branch, MERGE's match branch, CREATE and MATCH must all describe the same three-node pattern identically -
     * which is what stops MERGE from drifting into a shape of its own again.
     */
    @Test
    void mergeMatchAndCreateDescribeTheSamePathIdentically() {
      final String projection =
          "RETURN length(p) AS len, size(nodes(p)) AS nodeCount, size(relationships(p)) AS relCount, p AS p";

      final Result created = single("CREATE p = (:A {id: 51})<-[:R1 {t: 'c'}]-(:B {id: 52})<-[:R2 {t: 'd'}]-(:C {id: 53}) " + projection);
      final Result merged = single("MERGE p = (:A {id: 51})<-[:R1 {t: 'c'}]-(:B {id: 52})<-[:R2 {t: 'd'}]-(:C {id: 53}) " + projection);
      final Result matched = single("MATCH p = (:A {id: 51})<-[:R1 {t: 'c'}]-(:B {id: 52})<-[:R2 {t: 'd'}]-(:C {id: 53}) " + projection);

      for (final String column : new String[] { "len", "nodeCount", "relCount" }) {
        assertThat((Object) merged.getProperty(column)).as(column).isEqualTo(created.getProperty(column));
        assertThat((Object) matched.getProperty(column)).as(column).isEqualTo(created.getProperty(column));
      }
      assertThat(merged.<Object>getProperty("p"))
          .as("MERGE must bind the same kind of path value MATCH and CREATE bind, not a bare list")
          .hasSameClassAs(matched.<Object>getProperty("p"));
    }

    private void assertPathShape(final String query, final int length, final int nodeCount, final int relCount) {
      final Result row = single(query);
      assertThat(((Number) row.getProperty("len")).intValue()).as("length(p) of: %s", query).isEqualTo(length);
      assertThat(((Number) row.getProperty("nodeCount")).intValue()).as("nodes(p) of: %s", query).isEqualTo(nodeCount);
      assertThat(((Number) row.getProperty("relCount")).intValue()).as("relationships(p) of: %s", query).isEqualTo(relCount);
    }

    private Result single(final String query) {
      final List<Result> rows = command(query);
      assertThat(rows).as("one row from: %s", query).hasSize(1);
      return rows.get(0);
    }

    private List<Result> command(final String query) {
      final List<Result> rows = new ArrayList<>();
      database.transaction(() -> {
        try (final ResultSet resultSet = database.command("opencypher", query)) {
          while (resultSet.hasNext())
            rows.add(resultSet.next());
        }
      });
      return rows;
    }

    /** Empties the graph so the two halves of a left/right comparison start from the same state. */
    private void wipe() {
      database.transaction(() -> {
        for (final String type : new String[] { "rt3", "rt9", "l3", "l5", "l8" })
          if (database.getSchema().existsType(type))
            database.command("sql", "DELETE FROM " + type);
      });
    }
  }

  /**
   * Issue #12520: a {@code MERGE} followed by a {@code CALL (*) { ... SET ... }} that rewrites the property the MERGE matches on
   * saw the subquery's writes of the rows before it: the MERGE of the second row no longer matched the node the first row had
   * created (its {@code k6} was already rewritten), so it created another one. A Cypher clause runs for all its rows before the
   * next one starts, so the MERGE of every row sees the same graph, whichever way the statement is spelled: with or without a
   * pass-through {@code WITH p2} between the two clauses, and inside or outside a {@code CALL () { ... UNION ... }} body.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class UnionCallMergeSet extends TestHelper {

    private static final String BODY_WITHOUT_WITH = "CREATE (:l5) UNWIND range(1, 101) AS duplicateRow "
        + "MERGE p2 = (:A)-[:R]->(:B {k6: false}) CALL (*) { UNWIND nodes(p2) AS e SET e.k6 = true RETURN count(*) AS alias36 } "
        + "RETURN p2 AS p1";

    private static final String BODY_WITH_WITH = "CREATE (:l5) UNWIND range(1, 101) AS duplicateRow "
        + "MERGE p2 = (:A)-[:R]->(:B {k6: false}) WITH p2 CALL (*) { UNWIND nodes(p2) AS e SET e.k6 = true RETURN count(*) AS alias36 } "
        + "RETURN p2 AS p1";

    // Regression: #12520
    @Test
    void reportedStatementsAgree() {
      final long left = rows("CALL () { UNWIND [] AS __empty RETURN null AS p1 UNION " + BODY_WITHOUT_WITH + " } RETURN p1");
      final long leftNodes = nodeCount();
      final long leftRels = relationshipCount();
      clear();
      final long right = rows("CALL () { UNWIND [] AS __empty RETURN null AS p1 UNION " + BODY_WITH_WITH + " } RETURN p1");

      // UNION de-duplicates the 101 identical paths the one MERGEd pattern is bound to
      assertThat(right).as("with the pass-through WITH").isEqualTo(1L);
      assertThat(left).as("without it").isEqualTo(right);
      assertThat(leftNodes).as("nodes without the WITH").isEqualTo(nodeCount());
      assertThat(leftRels).as("relationships without the WITH").isEqualTo(relationshipCount());
      assertThat(nodeCount()).as("the l5 node and the one A-B pair").isEqualTo(3L);
      assertThat(relationshipCount()).isEqualTo(1L);
    }

    // Regression: #12520
    @Test
    void withoutUnionOrCallBody() {
      assertThat(rows(BODY_WITHOUT_WITH)).as("one row per UNWIND element").isEqualTo(101L);
      assertThat(nodeCount()).isEqualTo(3L);
      assertThat(relationshipCount()).isEqualTo(1L);
      clear();
      assertThat(rows(BODY_WITH_WITH)).isEqualTo(101L);
      assertThat(nodeCount()).isEqualTo(3L);
      assertThat(relationshipCount()).isEqualTo(1L);
    }

    // Regression: #12520
    @ParameterizedTest
    @ValueSource(ints = { 1, 2, 99, 100, 101, 250, 1000 })
    void everyInputSizeAnswersLikeTheClauseAtATimeRule(final int rows) {
      // the pull batches carry 100 rows: the write of the first batch must not reach the MERGE of the second one
      final String body = "UNWIND range(1, " + rows + ") AS i MERGE p2 = (:A)-[:R]->(:B {k6: false}) "
          + "CALL (*) { UNWIND nodes(p2) AS e SET e.k6 = true RETURN count(*) AS c } RETURN p2";
      assertThat(rows(body)).isEqualTo(rows);
      assertThat(nodeCount()).as("one A-B pair for %d rows", rows).isEqualTo(2L);
      assertThat(relationshipCount()).isEqualTo(1L);
    }

    // Regression: #12520
    @Test
    void aBodyThatRemovesOrRewritesTheMatchedPropertyGetsTheSameBarrier() {
      assertThat(rows("UNWIND range(1, 150) AS i MERGE (n:Item {key: 'v'}) CALL (n) { REMOVE n.key RETURN 1 AS x } RETURN n")).isEqualTo(150L);
      assertThat(nodeCount()).as("REMOVE of the merged key in the body").isEqualTo(1L);
      clear();
      assertThat(rows("UNWIND range(1, 150) AS i MERGE (n:Item {key: 'v'}) CALL (n) { SET n.key = 'w' RETURN 1 AS x } RETURN n")).isEqualTo(150L);
      assertThat(nodeCount()).as("SET of the merged key in the body").isEqualTo(1L);
    }

    // Regression: #12520
    @Test
    void aWriteNestedInAUnionBranchOrAnInnerSubqueryGetsTheSameBarrier() {
      assertThat(rows("UNWIND range(1, 150) AS i MERGE (n:Item {key: 'v'}) "
          + "CALL (n) { SET n.key = 'a' RETURN 1 AS x UNION ALL SET n.key = 'b' RETURN 2 AS x } RETURN n")).isEqualTo(300L);
      assertThat(nodeCount()).as("UNION ALL branches").isEqualTo(1L);
      clear();
      assertThat(rows("UNWIND range(1, 150) AS i MERGE (n:Item {key: 'v'}) "
          + "CALL (n) { CALL (n) { SET n.key = 'a' RETURN 1 AS y } RETURN y AS x } RETURN n")).isEqualTo(150L);
      assertThat(nodeCount()).as("an inner subquery").isEqualTo(1L);
      clear();
      assertThat(rows("UNWIND range(1, 150) AS i MERGE (n:Item {key: 'v'}) "
          + "CALL (n) { FOREACH (j IN [1] | SET n.key = 'a') RETURN 1 AS x } RETURN n")).isEqualTo(150L);
      assertThat(nodeCount()).as("a FOREACH of the body").isEqualTo(1L);
    }

    // Regression: #12520
    @Test
    void aBodyThatWritesAnUnrelatedKeyStillMergesPerRow() {
      // nothing the MERGE matches on is written: the result is the same either way, and the rows are all there
      assertThat(rows("UNWIND range(1, 150) AS i MERGE (n:Item {key: 'v'}) CALL (n) { SET n.other = 1 RETURN 1 AS x } RETURN n")).isEqualTo(150L);
      assertThat(nodeCount()).isEqualTo(1L);
      try (final ResultSet rs = database.query("opencypher", "MATCH (n:Item) RETURN n.other AS o")) {
        assertThat(((Number) rs.next().getProperty("o")).intValue()).isEqualTo(1);
      }
    }

    // Regression: #12520
    @Test
    void subqueryWriteIsAppliedToEveryRow() {
      rows(BODY_WITHOUT_WITH);
      try (final ResultSet rs = database.query("opencypher", "MATCH (n) WHERE n:A OR n:B RETURN n.k6 AS k")) {
        int count = 0;
        while (rs.hasNext()) {
          assertThat((Object) rs.next().getProperty("k")).isEqualTo(true);
          ++count;
        }
        assertThat(count).isEqualTo(2);
      }
    }

    private long rows(final String cypher) {
      long count = 0;
      try (final ResultSet rs = database.command("opencypher", cypher)) {
        while (rs.hasNext()) {
          rs.next();
          ++count;
        }
      }
      return count;
    }

    private long nodeCount() {
      try (final ResultSet rs = database.query("opencypher", "MATCH (n) RETURN count(n) AS c")) {
        return ((Number) rs.next().getProperty("c")).longValue();
      }
    }

    private long relationshipCount() {
      try (final ResultSet rs = database.query("opencypher", "MATCH ()-[r]->() RETURN count(r) AS c")) {
        return ((Number) rs.next().getProperty("c")).longValue();
      }
    }

    private void clear() {
      database.command("opencypher", "MATCH (n) DETACH DELETE n").close();
    }
  }
}
