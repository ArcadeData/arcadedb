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
import com.arcadedb.database.RID;
import com.arcadedb.exception.CommandParsingException;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Regression tests for a pattern that names a variable an earlier clause bound: a bound relationship or relationship list is
 * matched as it is, and a variable bound to null (an OPTIONAL MATCH miss) or to something that is not a node matches nothing, in a
 * hop, a bare node pattern or a pattern predicate.
 *
 * Each nested class holds the regression tests of one GitHub issue, with the description of the bug on the class and the issue number above each test.
 */
class CypherBoundVariableMatchRegressionTest {
  /**
   * Issue #14044: a relationship variable a MATCH binds and a later MATCH names again denotes the same relationship, so the second
   * pattern keeps only the rows whose relationship is the bound one, in the direction and with the endpoint labels it declares. The
   * cost-based optimizer planned the two MATCH clauses as two independent hops and the {@code ExpandInto} of the second one set the variable
   * again: rows came out twice and an edge in the wrong direction replaced the bound one. Every expectation is what Neo4j 5.26 answers.
   */
  @Nested
  class BoundRelationshipReuse extends TestHelper {
    private static final String COST_BASED = "Using Cost-Based Query Optimizer";

    @Override
    protected void beginTest() {
      // two relationships between the same two nodes, one each way
      database.transaction(() -> database.command("opencypher", "CREATE (x:B {id: 1})-[:S {w: 1}]->(y:A {id: 2}), (y)-[:S {w: 2}]->(x)"));
    }

    // Regression: #14044
    @Test
    void aLabelOnTheBoundFarNodeDoesNotDuplicateTheRow() {
      assertThat(weights("MATCH (x:B)-[r:S]-(y) MATCH (x)-[r:S]->(y:A) RETURN r.w AS w")).containsExactly(1L);
      assertThat(weights("MATCH (x:B)-[r:S]-(y) MATCH (x)-[r]->(y:A) RETURN r.w AS w")).containsExactly(1L);
      assertThat(weights("MATCH (x:B)-[r:S]-(y) MATCH (x)-[r:S]->(y) WHERE y:A RETURN r.w AS w")).containsExactly(1L);
      assertThat(weights("MATCH (x:B)-[r:S]-(y:A) MATCH (x)-[r:S]->(y:A) RETURN r.w AS w")).containsExactly(1L);
      assertThat(weights("MATCH (y)-[r:S]-(x:B) MATCH (x)-[r:S]->(y:A) RETURN r.w AS w")).containsExactly(1L);
    }

    // Regression: #14044
    @Test
    void theDirectionOfTheSecondPatternIsChecked() {
      assertThat(weights("MATCH (x:B)-[r]-(y) MATCH (x)-[r:S]->(y:A) RETURN r.w AS w")).containsExactly(1L);
      assertThat(weights("MATCH (x:B)-[r:S]-(y) MATCH (x)<-[r:S]-(y:A) RETURN r.w AS w")).containsExactly(2L);
      assertThat(weights("MATCH (x:B)-[r:S]-(y) MATCH (y:A)<-[r:S]-(x) RETURN r.w AS w")).containsExactly(1L);
    }

    // Regression: #14044
    @Test
    void anUndirectedSecondPatternKeepsEachBoundRelationshipOnce() {
      assertThat(weights("MATCH (x:B)-[r:S]-(y) MATCH (x)-[r:S]-(y:A) RETURN r.w AS w ORDER BY w")).containsExactly(1L, 2L);
    }

    // Regression: #14044
    @Test
    void anAggregateOverTheReusedRelationshipCountsEachMatchOnce() {
      assertThat(weights("MATCH (x:B)-[r:S]-(y) MATCH (x)-[r:S]->(y:A) RETURN count(*) AS w")).containsExactly(1L);
    }

    // Regression: #14044
    @Test
    void aWriteAfterTheReusedRelationshipTouchesTheSelectedRelationshipOnce() {
      assertThat(weights("MATCH (x:B)-[r:S]-(y) MATCH (x)-[r:S]->(y:A) SET r.seen = true RETURN count(*) AS w")).containsExactly(1L);
      assertThat(weights("MATCH ()-[r:S]->() WHERE r.seen = true RETURN r.w AS w")).containsExactly(1L);
      assertThat(weights("MATCH (x:B)-[r:S]-(y) MATCH (x)-[r:S]->(y:A) DELETE r RETURN count(*) AS w")).containsExactly(1L);
      assertThat(weights("MATCH ()-[r:S]->() RETURN r.w AS w")).containsExactly(2L);
    }

    // Regression: #14044
    @Test
    void whereTheOptimizerDeclinedTheAnswerIsTheSame() {
      assertThat(weights("MATCH (x)-[r:S]-(y) MATCH (x)-[r:S]->(y:A) RETURN r.w AS w")).containsExactly(1L);
      assertThat(weights("MATCH (x:B)-[r:S]-(y) MATCH (x)-[r:S]->(y) RETURN r.w AS w")).containsExactly(1L);
      assertThat(weights("MATCH (x:B)-[r:S]-(y) WITH x, r, y MATCH (x)-[r:S]->(y:A) RETURN r.w AS w")).containsExactly(1L);
      assertThat(weights("MATCH (x:B)-[r:S]-(y) MATCH (x)-[r:S]->(y {id: 2}) RETURN r.w AS w")).containsExactly(1L);
    }

    // Regression: #14044
    @Test
    void relationshipsThatAreNotReusedStayOnTheOptimizedPlanWithTheirAnswers() {
      // two different relationship variables: the second hop is a new relationship, not the bound one
      assertThat(weights("MATCH (x:B)-[r:S]-(y) MATCH (x)-[q:S]->(y:A) RETURN r.w AS w ORDER BY w")).containsExactly(1L, 2L);
      assertThat(weights("MATCH (x:B)-[r:S]->(y:A) MATCH (y)-[q:S]->(x) RETURN q.w AS w")).containsExactly(2L);
      assertThat(weights("MATCH (x:B)-[r:S]->(y:A) MATCH (z:B)-[r2:S]->(w:A) RETURN count(*) AS w")).containsExactly(1L);
    }

    // Regression: #14044
    /**
     * The gate is as narrow as the defect: only a fixed-length relationship variable named by two hops leaves the cost-based plan, the
     * same statement with two different variables keeps it.
     */
    @Test
    void onlyTheReusedRelationshipVariableLeavesTheCostBasedPlan() {
      assertThat(planOf("EXPLAIN MATCH (x:B)-[r:S]-(y) MATCH (x)-[r:S]->(y:A) RETURN r.w AS w")).doesNotContain(COST_BASED);
      assertThat(planOf("EXPLAIN MATCH (x:B)-[r:S]-(y) MATCH (x)-[q:S]->(y:A) RETURN r.w AS w")).contains(COST_BASED);
      assertThat(planOf("EXPLAIN MATCH (x:B)-[r:S]->(y:A) MATCH (y)-[q:S]->(x) RETURN q.w AS w")).contains(COST_BASED);
    }

    // Regression: #14044
    /**
     * The gate collects the hops of every pattern of every MATCH, so a variable repeated by the comma-separated patterns of one MATCH,
     * or by a third clause, leaves the cost-based plan too. Across clauses each bound relationship is answered once, in the direction
     * asked; within one clause the repeat puts the relationship in the row twice, which relationship uniqueness forbids, and the
     * clause answers no row, as Neo4j does (issue #13867).
     */
    @Test
    void aRepeatBetweenThePatternsOfOneMatchOrAcrossThreeClausesIsAnsweredOnce() {
      assertThat(weights("MATCH (x:B)-[r:S]-(y), (x)-[r:S]->(y:A) RETURN r.w AS w")).isEmpty();
      assertThat(weights("MATCH (x:B)-[r:S]-(y), (x)<-[r:S]-(y:A) RETURN r.w AS w")).isEmpty();
      assertThat(weights("MATCH (x:B)-[r:S]-(y) MATCH (x)-[r:S]->(y:A) MATCH (y)<-[r:S]-(x:B) RETURN r.w AS w")).containsExactly(1L);
      assertThat(planOf("EXPLAIN MATCH (x:B)-[r:S]-(y), (x)-[r:S]->(y:A) RETURN r.w AS w")).doesNotContain(COST_BASED);
      assertThat(planOf("EXPLAIN MATCH (x:B)-[r:S]-(y) MATCH (x)-[r:S]->(y:A) MATCH (y)<-[r:S]-(x:B) RETURN r.w AS w")).doesNotContain(COST_BASED);
    }

    // Regression: #14044
    /**
     * The planner gate counts only fixed-length hops. The shapes it does not count never reach a plan: like Neo4j, the semantic
     * validation refuses a variable that is a single relationship in one hop and a list in another, and a variable repeated inside one
     * pattern.
     */
    @Test
    void theShapesTheGateDoesNotCountAreRefusedBeforePlanning() {
      assertThatThrownBy(() -> weights("MATCH (x:B)-[r:S*1..1]->(y) MATCH (x)-[r:S]->(y:A) RETURN r AS w"))
          .isInstanceOf(CommandParsingException.class).hasMessageContaining("VariableTypeConflict");
      assertThatThrownBy(() -> weights("MATCH (x:B)-[r:S]-(y) MATCH (x)-[r:S*1..1]->(y:A) RETURN r AS w"))
          .isInstanceOf(CommandParsingException.class).hasMessageContaining("VariableTypeConflict");
      assertThatThrownBy(() -> weights("MATCH (x:B)-[r:S]->(y)-[r:S]->(z) RETURN r AS w"))
          .isInstanceOf(CommandParsingException.class).hasMessageContaining("RelationshipUniquenessViolation");
    }

    private String planOf(final String query) {
      try (final ResultSet rs = database.command("opencypher", query)) {
        while (rs.hasNext())
          rs.next();
        return rs.getExecutionPlan().get().prettyPrint(0, 2);
      }
    }

    private List<Object> weights(final String query) {
      final List<Object> out = new ArrayList<>();
      try (final ResultSet rs = database.command("opencypher", query)) {
        while (rs.hasNext()) {
          final Object value = rs.next().getProperty("w");
          out.add(value instanceof Number number && !(value instanceof Double) && !(value instanceof Float) ? (Object) number.longValue() : value);
        }
      }
      return out;
    }
  }

  /**
   * Issue #9828 (openCypher TCK Match4 [8]): a variable-length pattern whose relationship variable an earlier clause bound
   * to a list matches that list, in that order, and nothing else. The fix is shared by every evaluator of a
   * variable-length pattern, so each one is pinned here: the traditional {@code ExpandPathStep}, the cost-based
   * {@code VarLengthExpand}, the inline pattern predicate, the pattern comprehension and the {@code EXISTS}/{@code COUNT}
   * subqueries. Also pins the two pattern-predicate defects found alongside (path mode and zero-length paths) and the
   * pattern comprehension binding a variable-length relationship variable to a list.
   * <p>
   * Graph: {@code (a:A)-[:Y {w:1}]->(b:B)-[:Y {w:2}]->(c:C)}, {@code (a)-[:OTHER]->(d:D)-[:OTHER]->(c)} and
   * {@code (c)-[:BACK]->(a)} closing a cycle.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class BoundRelationshipList {
    private static final String BOUND_YY = "MATCH (:A)-[r1:Y]->(:B)-[r2:Y]->(:C) WITH [r1, r2] AS rs ";

    private Database database;

    @BeforeEach
    void setUp() {
      database = new DatabaseFactory("./target/databases/cypher-bound-relationship-list-9828").create();
      database.transaction(() -> database.command("opencypher", """
          CREATE (a:A {n: 'a'}), (b:B {n: 'b'}), (c:C {n: 'c'}), (d:D {n: 'd'})
          CREATE (a)-[:Y {w: 1}]->(b), (b)-[:Y {w: 2}]->(c), (a)-[:OTHER]->(d), (d)-[:OTHER]->(c), (c)-[:BACK]->(a)"""));
    }

    @AfterEach
    void tearDown() {
      if (database != null) {
        database.drop();
        database = null;
      }
    }

    // Regression: #9828
    @Test
    void costBasedPlanMatchesTheBoundList() {
      final String query = "MATCH (a:A)-[r:Y*]->(c:C) MATCH (a)-[r*]->(y:C) RETURN a.n AS f, y.n AS s";
      assertThat(explain(query)).as("the shape must reach the physical operator, or this test is vacuous")
          .contains("Cost-Based").contains("VarLengthExpand(a)-[r*");
      // The OTHER walk a->d->c also ends on a C: it is not the bound list and must not come back
      assertThat(pairs(query)).containsExactly("a->c");
    }

    // Regression: #9828
    @Test
    void costBasedPlanReadsTheListInWrittenOrder() {
      // r = [a->b, b->c] in written order from (a): read from (c) its first relationship does not touch c
      assertThat(pairs("MATCH (a:A)-[r:Y*2]->(c:C) MATCH (c)<-[r*]-(y:A) RETURN y.n AS f, c.n AS s")).isEmpty();

      // Written from (c), the same chain binds r = [b->c, a->b], which the second pattern walks back to (a)
      final String query = "MATCH (c:C)<-[r:Y*2]-(a:A) MATCH (c)<-[r*]-(y:A) RETURN y.n AS f, c.n AS s";
      assertThat(explain(query)).contains("Cost-Based").contains("VarLengthExpand");
      assertThat(pairs(query)).containsExactly("a->c");
    }

    // Regression: #9828
    @Test
    void costBasedPlanReversingTheConsumingPatternReadsTheListFromItsEnd() {
      // The optimizer expands the second clause first, from (y:A), binding r; the first clause's pattern then runs
      // reversed from the bound (c), so it must read r from its last relationship. a->d->c binds an OTHER list the
      // :Y filter refuses, and the longer trails through the BACK edge are refused by the *2 bound.
      final String query = "MATCH (a:A)-[r:Y*2]->(c:C) MATCH (y:A)-[r*]->(c) RETURN y.n AS f, c.n AS s";
      assertThat(explain(query)).contains("Cost-Based").contains("VarLengthExpand(c)<-[r:Y*2..2]-(a");
      assertThat(pairs(query)).containsExactly("a->c");
    }

    // Regression: #9828
    @Test
    void traditionalPlanWithABoundTargetMatchesTheListFromTheSource() {
      // (c) bound and (first) not: every vertex is tried as (first), and only the one the list leaves from reaches (c)
      final String bound = "MATCH (:A)-[r1:Y]->(:B)-[r2:Y]->(c:C) WITH [r1, r2] AS rs, c ";
      assertThat(pairs(bound + "MATCH (first)-[rs*]->(c) RETURN first.n AS f, c.n AS s")).containsExactly("a->c");
      assertThat(pairs(bound + "MATCH (c)<-[rs*]-(first) RETURN first.n AS f, c.n AS s")).isEmpty();
    }

    // Regression: #9828
    @Test
    void inlinePatternPredicateMatchesTheBoundList() {
      assertThat(pairs(BOUND_YY + "MATCH (first:A), (second:C) WHERE (first)-[rs*]->(second) RETURN first.n AS f, second.n AS s"))
          .containsExactly("a->c");
      // b->c is a path of the graph, but not the bound one
      assertThat(pairs(BOUND_YY + "MATCH (first:B), (second:C) WHERE (first)-[rs*]->(second) RETURN first.n AS f, second.n AS s"))
          .isEmpty();
      assertThat(pairs(BOUND_YY + "MATCH (first:B), (second:C) WHERE NOT (first)-[rs*]->(second) RETURN first.n AS f, second.n AS s"))
          .containsExactly("b->c");
    }

    // Regression: #9828
    @Test
    void patternComprehensionMatchesTheBoundList() {
      assertThat(single(BOUND_YY + "MATCH (first:A) RETURN [(first)-[rs*]->(x) | x.n] AS v")).isEqualTo(List.of("c"));
      assertThat(single(BOUND_YY + "MATCH (first:B) RETURN [(first)-[rs*]->(x) | x.n] AS v")).isEqualTo(List.of());
      assertThat(String.valueOf(single(BOUND_YY + "MATCH (first:A) RETURN [p = (first)-[rs*]->(x) | length(p)] AS v"))).isEqualTo("[2]");
      assertThat(single(BOUND_YY + "MATCH (first:A) RETURN [(first)-[rs:OTHER*]->(x) | x.n] AS v")).isEqualTo(List.of());
    }

    // Regression: #9828
    @Test
    void subqueriesMatchTheBoundList() {
      assertThat(names(BOUND_YY + "MATCH (first) WHERE EXISTS { MATCH (first)-[rs*]->(x) } RETURN first.n AS n"))
          .containsExactly("a");
      assertThat(((Number) single(BOUND_YY + "MATCH (first:A) RETURN COUNT { MATCH (first)-[rs*]->(x) } AS v")).longValue()).isEqualTo(1L);
    }

    // Regression: #9828
    @Test
    void boundListObeysRelationshipUniquenessAndPathMode() {
      final String sameEdgeTwice = "MATCH (:A)-[r1:Y]->(:B) WITH [r1, r1] AS rs ";
      // TRAIL, the default: a path never traverses one relationship twice
      assertThat(pairs(sameEdgeTwice + "MATCH (first)-[rs*]-(second) RETURN first.n AS f, second.n AS s")).isEmpty();
      // WALK lifts that rule, so the edge out and back again is a walk from either of its ends
      assertThat(pairs(sameEdgeTwice + "MATCH WALK (first)-[rs*..2]-(second) RETURN first.n AS f, second.n AS s"))
          .containsExactlyInAnyOrder("a->a", "b->b");

      final String cycle = "MATCH (:A)-[r1:Y]->(:B)-[r2:Y]->(:C)-[r3:BACK]->(:A) WITH [r1, r2, r3] AS rs ";
      assertThat(pairs(cycle + "MATCH (first)-[rs*]->(second) RETURN first.n AS f, second.n AS s")).containsExactly("a->a");
      // ACYCLIC refuses the return to the start vertex
      assertThat(pairs(cycle + "MATCH ACYCLIC (first)-[rs*]->(second) RETURN first.n AS f, second.n AS s")).isEmpty();
    }

    // Regression: #9828
    @Test
    void boundListObeysInlineRelationshipFilters() {
      assertThat(pairs(BOUND_YY + "MATCH (first)-[rs* {w: 1}]->(second) RETURN first.n AS f, second.n AS s")).isEmpty();
      assertThat(pairs(BOUND_YY + "MATCH (first)-[rs* WHERE rs.w > 0]->(second) RETURN first.n AS f, second.n AS s"))
          .containsExactly("a->c");
      assertThat(pairs(BOUND_YY + "MATCH (first)-[rs* WHERE rs.w > 1]->(second) RETURN first.n AS f, second.n AS s")).isEmpty();
    }

    // Regression: #9828
    @Test
    void aValueThatIsNotAListOfRelationshipsIsATypeError() {
      assertThatThrownBy(() -> pairs("MATCH (:A)-[r1:Y]->(:B) WITH r1 AS rs MATCH (first)-[rs*]->(second) "
          + "RETURN first.n AS f, second.n AS s")).hasStackTraceContaining("TypeError");
      assertThatThrownBy(() -> pairs("MATCH (:A)-[r1:Y]->(:B) WITH [r1, 1] AS rs MATCH (first)-[rs*]->(second) "
          + "RETURN first.n AS f, second.n AS s")).hasStackTraceContaining("TypeError");
      // A null element is not a type error, it just matches nothing, like a null list
      assertThat(pairs("MATCH (:A)-[r1:Y]->(:B) WITH [r1, null] AS rs MATCH (first)-[rs*]->(second) "
          + "RETURN first.n AS f, second.n AS s")).isEmpty();
    }

    // Regression: #9828
    @Test
    void inlinePatternPredicateUsesThePatternPathModeAndKeepsZeroLengthPaths() {
      // Found alongside #9828: the predicate walked ACYCLIC, so the cycle back to (a) was false while MATCH found it,
      // and it dropped every zero-length path, so *0.. was false while EXISTS { } was true
      assertThat(names("MATCH (a:A) WHERE (a)-[*]->(a) RETURN a.n AS n")).containsExactly("a");
      assertThat(names("MATCH (a:A) WHERE EXISTS { (a)-[*]->(a) } RETURN a.n AS n")).containsExactly("a");
      assertThat(names("MATCH (a:A) WHERE (a)-[*0..]->(a) RETURN a.n AS n")).containsExactly("a");
      assertThat(names("MATCH (a:A) WHERE (a)-[*0..0]->(:A) RETURN a.n AS n")).containsExactly("a");
      assertThat(names("MATCH (a:A) WHERE (a)-[*0..0]->(:B) RETURN a.n AS n")).isEmpty();
    }

    // Regression: #9828
    @Test
    void patternComprehensionBindsAVariableLengthRelationshipToAList() {
      // Found alongside #9828: the variable held the last relationship walked, so size(r) failed and r was not a list
      assertThat(String.valueOf(single("MATCH (a:A) RETURN [(a)-[r:Y|OTHER*]->(x:C) | size(r)] AS v"))).isEqualTo("[2, 2]");
      assertThat(String.valueOf(single("MATCH (a:A) RETURN [(a)-[r:Y*]->(x) | [e IN r | e.w]] AS v")))
          .isEqualTo("[[1], [1, 2]]");
      // The zero-length hop binds the empty list, as MATCH does
      final List<Long> sizes = new ArrayList<>();
      for (final Object size : (List<?>) single("MATCH (a:A) RETURN [(a)-[r*0..1]->(x) | size(r)] AS v"))
        sizes.add(((Number) size).longValue());
      assertThat(sizes).containsExactlyInAnyOrder(0L, 1L, 1L);
    }

    private String explain(final String query) {
      try (final ResultSet rs = database.query("opencypher", "EXPLAIN " + query)) {
        return rs.next().toJSON().toString();
      }
    }

    private List<String> pairs(final String query) {
      final List<String> pairs = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher", query)) {
        while (rs.hasNext()) {
          final Result row = rs.next();
          pairs.add(row.getProperty("f") + "->" + row.getProperty("s"));
        }
      }
      return pairs;
    }

    private List<String> names(final String query) {
      final List<String> names = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher", query)) {
        while (rs.hasNext())
          names.add(rs.next().getProperty("n"));
      }
      return names;
    }

    private Object single(final String query) {
      try (final ResultSet rs = database.query("opencypher", query)) {
        final Object value = rs.next().getProperty("v");
        assertThat(rs.hasNext()).isFalse();
        return value;
      }
    }
  }

  /**
   * Regression test for issue #12621: a relationship variable an earlier OPTIONAL MATCH left null cannot be matched by a later
   * hop that reuses it. The hop decided whether the variable was bound from its value, so a null binding read as "free" and the
   * hop bound a fresh edge to it. The relationship sibling of the node fixes #11761 / #12562.
   *
   * @author lvca (l.garulli@arcadedata.com)
   */
  @Nested
  class NullBoundRelationshipReuse extends TestHelper {
    private static final String NULL_R = "OPTIONAL MATCH (a:P {n: 'A'})-[r:Nonexistent]->(b) WITH r ";

    @Override
    protected void beginTest() {
      database.transaction(() -> {
        database.command("opencypher", "CREATE (:P {n: 'A'})-[:K]->(:P {n: 'B'})");
        database.command("opencypher", "CREATE (:P {n: 'C'})-[:K]->(:P {n: 'D'})");
      });
    }

    private List<Result> rows(final String query) {
      final List<Result> rows = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher", query)) {
        while (rs.hasNext())
          rows.add(rs.next());
      }
      return rows;
    }

    private long count(final String query) {
      final List<Result> rows = rows(query);
      assertThat(rows).hasSize(1);
      return ((Number) rows.getFirst().getProperty("c")).longValue();
    }

    // Regression: #12621
    @Test
    void nullBoundRelationshipReusedInAHopMatchesNothing() {
      assertThat(count(NULL_R + "MATCH ()-[r]->() RETURN count(*) AS c")).isZero();
      assertThat(rows(NULL_R + "MATCH ()-[r]->() RETURN r")).isEmpty();
      assertThat(rows(NULL_R + "MATCH (x)-[r]->(y) RETURN x.n AS x, y.n AS y")).isEmpty();
      assertThat(rows(NULL_R + "MATCH (x)-[r:K]->(y) RETURN x.n AS x, y.n AS y")).isEmpty();
      assertThat(rows(NULL_R + "MATCH (x)<-[r]-(y) RETURN x.n AS x, y.n AS y")).isEmpty();
      assertThat(rows(NULL_R + "MATCH (x)-[r]-(y) RETURN x.n AS x, y.n AS y")).isEmpty();
      assertThat(rows(NULL_R + "MATCH (x:P {n: 'A'})-[r]->(y) RETURN x.n AS x, y.n AS y")).isEmpty();
      assertThat(rows(NULL_R + "MATCH p = (x)-[r]->(y) RETURN p")).isEmpty();
    }

    // Regression: #12621
    @Test
    void nullBoundRelationshipFromOptionalMatchWithoutWith() {
      assertThat(count("OPTIONAL MATCH (a:P {n: 'A'})-[r:Nonexistent]->(b) MATCH ()-[r]->() RETURN count(*) AS c")).isZero();
      assertThat(rows("MATCH (a:P {n: 'B'}) OPTIONAL MATCH (a)-[r]->(b) MATCH (x)-[r]->(y) RETURN x.n AS x")).isEmpty();
    }

    // Regression: #12621
    @Test
    void nullBoundRelationshipInAnOptionalMatchKeepsTheRowWithNulls() {
      final List<Result> rows = rows(NULL_R + "OPTIONAL MATCH (x)-[r]->(y) RETURN x.n AS x, y.n AS y, r");
      assertThat(rows).hasSize(1);
      assertThat(rows.getFirst().<Object>getProperty("x")).isNull();
      assertThat(rows.getFirst().<Object>getProperty("y")).isNull();
      assertThat(rows.getFirst().<Object>getProperty("r")).isNull();
    }

    // Regression: #12621
    @Test
    void nullBoundRelationshipInAnExistsSubqueryMatchesNothing() {
      assertThat(count(NULL_R + "WHERE EXISTS { MATCH ()-[r]->() } RETURN count(*) AS c")).isZero();
      assertThat(count(NULL_R + "RETURN COUNT { MATCH ()-[r]->() } AS c")).isZero();
    }

    // Regression: #12621
    @Test
    void boundRelationshipReusedInAnIndexedSubqueryHop() {
      database.command("sql", "CREATE PROPERTY K.w INTEGER");
      database.command("sql", "CREATE INDEX ON K (w) NOTUNIQUE");
      database.transaction(() -> database.command("opencypher", "MATCH ()-[k:K]->() SET k.w = 1"));
      assertThat(count(NULL_R + "WHERE EXISTS { MATCH ()-[r:K {w: 1}]->() } RETURN count(*) AS c")).isZero();
      assertThat(count(NULL_R + "RETURN COUNT { MATCH ()-[r:K {w: 1}]->() } AS c")).isZero();
      assertThat(count("MATCH (:P {n: 'A'})-[r:K]->() RETURN COUNT { MATCH ()-[r:K {w: 1}]->() } AS c")).isEqualTo(1L);
      assertThat(count("MATCH (:P {n: 'A'})-[r:K]->() MATCH ()-[r:K {w: 1}]->() RETURN count(*) AS c")).isEqualTo(1L);
    }

    // Regression: #12621
    @Test
    void nullBoundRelationshipListReusedInAVariableLengthHopMatchesNothing() {
      assertThat(count("""
          OPTIONAL MATCH (a:P {n: 'A'})-[r:Nonexistent*1..2]->(b) WITH r
          MATCH ()-[r*1..2]->() RETURN count(*) AS c""")).isZero();
    }

    // Regression: #12621
    @Test
    void nonNullBoundRelationshipStillConstrainsTheHop() {
      final List<Result> rows = rows("MATCH (a:P {n: 'A'})-[r:K]->(b) WITH r MATCH (c)-[r]->(d) RETURN c.n + '->' + d.n AS e");
      assertThat(rows).hasSize(1);
      assertThat(rows.getFirst().<String>getProperty("e")).isEqualTo("A->B");
      assertThat(count("MATCH (a:P {n: 'A'})-[r:K]->(b) WITH r MATCH ()-[r]->() RETURN count(*) AS c")).isEqualTo(1L);
      assertThat(count("MATCH ()-[r:K]->() WITH r MATCH ()-[r]->() RETURN count(*) AS c")).isEqualTo(2L);
    }

    // Regression: #12621
    @Test
    void freshRelationshipVariableStillBindsEveryEdge() {
      assertThat(count(NULL_R + "MATCH ()-[s]->() RETURN count(*) AS c")).isEqualTo(2L);
      assertThat(count("MATCH ()-[r:K]->() RETURN count(*) AS c")).isEqualTo(2L);
    }

    // Regression: #12621
    @Test
    void nullBoundNodeControlStillMatchesNothing() {
      assertThat(count("OPTIONAL MATCH (a:P {n: 'Nobody'}) WITH a MATCH (a) RETURN count(*) AS c")).isZero();
    }
  }

  /**
   * Regression test for issue #12728: a node variable an earlier OPTIONAL MATCH left null cannot be the target of a later hop. The
   * hop treated the variable as unbound and bound a fresh vertex to it, so {@code MATCH (a)-[:S]->(x)} answered a row for a null
   * {@code x} (the source side and a bare {@code (x)} were already right, issues #11761 / #12562).
   */
  @Nested
  class NullBoundHopTarget {
    /** Binds {@code a} to the one A vertex and leaves {@code x} null: A has no NOPE relationship. */
    private static final String NULL_X = "MATCH (a:A) OPTIONAL MATCH (a)-[:NOPE]->(x) ";

    private Database database;

    @BeforeEach
    void setup() {
      database = new DatabaseFactory("./target/databases/cypher12728").create();
      database.transaction(() -> database.command("opencypher", """
          CREATE (a:A {id: 0})-[:S]->(b:B {id: 1})-[:S]->(c:B {id: 2})"""));
    }

    @AfterEach
    void teardown() {
      if (database != null)
        database.drop();
    }

    private List<Result> rows(final String query) {
      final List<Result> rows = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher", query)) {
        while (rs.hasNext())
          rows.add(rs.next());
      }
      return rows;
    }

    // Regression: #12728
    @Test
    void matchedHopToNullTargetMatchesNothing() {
      assertThat(rows(NULL_X + "MATCH (a)-[:S]->(x) RETURN a.id AS a, x.id AS x")).isEmpty();
      assertThat(rows(NULL_X + "MATCH (a)-[r:S]->(x) RETURN a.id AS a, x.id AS x")).isEmpty();
      assertThat(rows(NULL_X + "MATCH (a)-[:S]->(x:B) RETURN a.id AS a, x.id AS x")).isEmpty();
      assertThat(rows(NULL_X + "MATCH (a)-[:S]-(x) RETURN a.id AS a, x.id AS x")).isEmpty();
      assertThat(rows(NULL_X + "MATCH (x)<-[:S]-(a) RETURN a.id AS a, x.id AS x")).isEmpty();
      assertThat(rows(NULL_X + "MATCH (a)-[:S]->(y)-[:S]->(x) RETURN a.id AS a, x.id AS x")).isEmpty();
    }

    // Regression: #12728
    @Test
    void variableLengthHopToNullTargetMatchesNothing() {
      assertThat(rows(NULL_X + "MATCH (a)-[:S*1..2]->(x) RETURN a.id AS a, x.id AS x")).isEmpty();
      assertThat(rows(NULL_X + "MATCH (a)-[:S*]->(x) RETURN a.id AS a, x.id AS x")).isEmpty();
      assertThat(rows(NULL_X + "MATCH (a)-[:S*0..2]->(x) RETURN a.id AS a, x.id AS x")).isEmpty();
      // Only the distinct end vertices are asked for: the expansion reports each one once, and still none for a null target
      assertThat(((Number) single(NULL_X + "MATCH (a)-[:S*1..2]->(x) RETURN count(DISTINCT x) AS v")).longValue()).isZero();
    }

    // Regression: #12728
    @Test
    void optionalHopToNullTargetKeepsTheRowWithNull() {
      final List<Result> rows = rows(NULL_X + "OPTIONAL MATCH (a)-[:S]->(x) RETURN a.id AS a, x.id AS x");
      assertThat(rows).hasSize(1);
      assertThat(((Number) rows.getFirst().getProperty("a")).intValue()).isZero();
      assertThat((Object) rows.getFirst().getProperty("x")).isNull();

      assertThat(rows(NULL_X + "OPTIONAL MATCH (a)-[:S*1..2]->(x) RETURN a.id AS a, x.id AS x")).hasSize(1)
          .allSatisfy(r -> assertThat((Object) r.getProperty("x")).isNull());

      final List<Result> counts = rows(NULL_X + "OPTIONAL MATCH (a)-[:S]->(x) RETURN count(x) AS c");
      assertThat(((Number) counts.getFirst().getProperty("c")).longValue()).isZero();
    }

    // Regression: #12728
    @Test
    void boundNonNullTargetStillConstrainsTheHop() {
      final List<Result> rows = rows(
          "MATCH (a:A), (x:B {id: 2}) MATCH (a)-[:S*1..2]->(x) RETURN a.id AS a, x.id AS x");
      assertThat(rows).hasSize(1);
      assertThat(rows(
          "MATCH (a:A), (x:B {id: 2}) MATCH (a)-[:S]->(x) RETURN a.id AS a, x.id AS x")).isEmpty();
      assertThat(rows(
          "MATCH (a:A), (x:B {id: 1}) MATCH (a)-[:S]->(x) RETURN a.id AS a, x.id AS x")).hasSize(1);
    }

    // Regression: #12728
    @Test
    void hopReversedOntoNullTargetMatchesNothing() {
      // An unbound source and a bound target: the planner walks the hop from the target, which is the source side again
      assertThat(rows(NULL_X + "MATCH (y)-[:S]->(x) RETURN y.id AS y, x.id AS x")).isEmpty();
      final List<Result> rows = rows(NULL_X + "OPTIONAL MATCH (y)-[:S]->(x) RETURN y.id AS y, x.id AS x");
      assertThat(rows).hasSize(1);
      assertThat((Object) rows.getFirst().getProperty("y")).isNull();
      assertThat((Object) rows.getFirst().getProperty("x")).isNull();
    }

    // Regression: #12728
    @Test
    void quantifiedPathToNullTargetMatchesNothing() {
      assertThat(rows(NULL_X + "MATCH (a) ((p)-[:S]->(q)){1,2} (x) RETURN a.id AS a, x.id AS x")).isEmpty();
      assertThat(rows(NULL_X + "MATCH (a) ((p)-[:S]->(q))+ (x) RETURN a.id AS a, x.id AS x")).isEmpty();

      final List<Result> rows = rows(NULL_X + "OPTIONAL MATCH (a) ((p)-[:S]->(q)){1,2} (x) RETURN a.id AS a, x.id AS x");
      assertThat(rows).hasSize(1);
      assertThat((Object) rows.getFirst().getProperty("x")).isNull();
    }

    // Regression: #12728
    @Test
    void nullTargetCarriedByWithMatchesNothing() {
      assertThat(rows(NULL_X + "WITH a, x MATCH (a)-[:S]->(x) RETURN a.id AS a, x.id AS x")).isEmpty();
      assertThat(rows(NULL_X + "WITH a, x MATCH (a)-[:S*1..2]->(x) RETURN a.id AS a, x.id AS x")).isEmpty();
      assertThat(rows(NULL_X + "WITH a, x MATCH (a)-[:S]->(y)-[:S]->(x) RETURN a.id AS a, x.id AS x")).isEmpty();
    }

    // Regression: #12728
    @Test
    void subqueryBodySeededWithNullTargetMatchesNothing() {
      // A body seeded straight from the outer row, with no leading WITH, plans with no names bound
      assertThat(single(NULL_X + "RETURN EXISTS { MATCH (a)-[:S]->(x) } AS v")).isEqualTo(false);
      assertThat(single(NULL_X + "RETURN EXISTS { MATCH (a)-[:S*1..2]->(x) } AS v")).isEqualTo(false);
      assertThat(((Number) single(NULL_X + "RETURN COUNT { MATCH (a)-[:S]->(x) } AS v")).longValue()).isZero();
      assertThat(((Number) single(NULL_X + "RETURN COUNT { MATCH (a)-[:S]-(x) } AS v")).longValue()).isZero();
      assertThat(((Number) single(NULL_X + "RETURN COUNT { MATCH (a)-[:S*1..2]->(x) } AS v")).longValue()).isZero();
      assertThat((List<?>) single(NULL_X + "RETURN COLLECT { MATCH (a)-[:S]->(x) RETURN x.id } AS v")).isEmpty();

      // The pattern forms the issue reports as right already stay right
      assertThat(single(NULL_X + "RETURN EXISTS { (a)-[:S]->(x) } AS v")).isEqualTo(false);
      assertThat(((Number) single(NULL_X + "RETURN size([(a)-[:S]->(x) | 1]) AS v")).longValue()).isZero();
    }

    // Regression: #12728
    @Test
    void importingSubqueryWithNullTargetMatchesNothing() {
      // The body of a CALL that imports the null variable is planned on its own, with the imported names bound
      assertThat(rows(NULL_X + "CALL { WITH x MATCH (s:A)-[:S*1..2]->(x:B) RETURN s.id AS s } RETURN s")).isEmpty();
      assertThat(rows(NULL_X + "CALL { WITH x MATCH (s:A)-[:S]->(x:B) RETURN s.id AS s } RETURN s")).isEmpty();
      assertThat(rows(NULL_X + "CALL { WITH a, x MATCH (a)-[:S*1..2]->(x) RETURN a.id AS s } RETURN s")).isEmpty();
    }

    private Object single(final String query) {
      final List<Result> rows = rows(query);
      assertThat(rows).hasSize(1);
      return rows.getFirst().getProperty("v");
    }
  }

  /**
   * Regression test for issue #13534: a hop whose end variable is already bound to something that is not a node (a link read from
   * a property, a string, a number) cannot match, exactly as a bare {@code MATCH (m)} over such a binding does not
   * ({@code BoundNodeCheckStep}, issue #11761). The hop used to take the binding for an unbound variable, matched every neighbour
   * and rebound the variable to it, so the answer depended on how the query was split and {@code DETACH DELETE m} deleted the
   * neighbours.
   * <p>
   * Cy knows Bo and Dee and does not know Ada; Bo's {@code mentor} is a link to Ada.
   *
   * @author lvca (l.garulli@arcadedata.com)
   */
  @Nested
  class NonNodeBoundHopTarget {
    private static final String BO_CY  = "MATCH (b:person {name: 'Bo'}), (c:person {name: 'Cy'}) ";
    private static final String LINK_M = BO_CY + "WITH c, b.mentor AS m ";

    private Database database;
    private RID      ada;
    private RID      bo;

    @BeforeEach
    void setup() {
      // a database an aborted run left behind would fail every test in setup
      final DatabaseFactory factory = new DatabaseFactory("./target/databases/cypher13534");
      if (factory.exists())
        factory.open().drop();
      database = factory.create();
      database.getSchema().createVertexType("person");
      database.getSchema().createEdgeType("knows");
      database.transaction(() -> {
        ada = database.newVertex("person").set("name", "Ada").save().getIdentity();
        bo = database.newVertex("person").set("name", "Bo").set("mentor", ada).set("age", 42).save().getIdentity();
        database.newVertex("person").set("name", "Cy").save();
        database.newVertex("person").set("name", "Dee").set("friend", bo).save();
        database.command("opencypher",
            "MATCH (c:person {name: 'Cy'}), (x:person) WHERE x.name IN ['Bo', 'Dee'] CREATE (c)-[:knows]->(x)");
      });
    }

    @AfterEach
    void teardown() {
      if (database != null)
        database.drop();
    }

    // Regression: #13534
    @Test
    void hopToALinkMatchesNothing() {
      assertThat(rows(LINK_M + "MATCH (c)-[:knows]->(m) RETURN m.name AS name")).isEmpty();
      assertThat(rows(LINK_M + "MATCH (c)-[r:knows]->(m) RETURN m.name AS name")).isEmpty();
      assertThat(rows(LINK_M + "MATCH (c)-[:knows]-(m) RETURN m.name AS name")).isEmpty();
      assertThat(rows(LINK_M + "MATCH (c)-[:knows]->(m:person) RETURN m.name AS name")).isEmpty();
      assertThat(rows(LINK_M + "MATCH (c:person)-[:knows]->(m:person) RETURN m.name AS name")).isEmpty();
      assertThat(rows(LINK_M + "MATCH (c:person)-[:knows*1..2]->(m:person) RETURN m.name AS name")).isEmpty();
      assertThat(rows(LINK_M + "MATCH (m)<-[:knows]-(c) RETURN m.name AS name")).isEmpty();
      assertThat(rows(LINK_M + "MATCH (c)-[:knows]->(y)<-[:knows]-(c2)-[:knows]->(m) RETURN m.name AS name")).isEmpty();
      // the control: m bound to the node Ada, whom Cy does not know
      assertThat(rows("MATCH (m:person {name: 'Ada'}), (c:person {name: 'Cy'}) MATCH (c)-[:knows]->(m) RETURN m.name AS name"))
          .isEmpty();
    }

    // Regression: #13534
    @Test
    void hopToAStringOrANumberMatchesNothing() {
      assertThat(rows(BO_CY + "WITH c, b.name AS m MATCH (c)-[:knows]->(m) RETURN m.name AS name")).isEmpty();
      assertThat(rows(BO_CY + "WITH c, b.name AS m MATCH (c)-[r:knows]->(m) RETURN m.name AS name")).isEmpty();
      assertThat(rows(BO_CY + "WITH c, b.age AS m MATCH (c)-[:knows]->(m) RETURN m.name AS name")).isEmpty();
      assertThat(rows(BO_CY + "WITH c, b.age AS m MATCH (c)-[:knows*1..2]->(m) RETURN m.name AS name")).isEmpty();
    }

    // Regression: #13534
    @Test
    void theAnswerDoesNotDependOnHowTheQueryIsSplit() {
      assertThat(rows("MATCH (b:person {name: 'Bo'}) WITH b.mentor AS m MATCH (c:person {name: 'Cy'})-[:knows]->(m) RETURN m.name AS name"))
          .isEmpty();
      assertThat(rows("MATCH (b:person {name: 'Bo'}) WITH b.mentor AS m MATCH (c:person {name: 'Cy'}) MATCH (c)-[:knows]->(m) RETURN m.name AS name"))
          .isEmpty();
      // an unbound source and a bound target: the planner walks the hop from the target
      assertThat(rows("MATCH (b:person {name: 'Bo'}) WITH b.mentor AS m MATCH (y)-[:knows]->(m) RETURN y.name AS name")).isEmpty();

      // a link to a vertex Cy does know is no node either: the hop agrees with a bare (m) over the same link, whichever end the
      // plan starts from
      final String linkToBo = "MATCH (d:person {name: 'Dee'}), (c:person {name: 'Cy'}) WITH c, d.friend AS m ";
      assertThat(rows(linkToBo + "MATCH (m) RETURN m AS m")).isEmpty();
      assertThat(rows(linkToBo + "MATCH (c)-[:knows]->(m) RETURN m.name AS name")).isEmpty();
      assertThat(rows(linkToBo + "MATCH (m)<-[:knows]-(c) RETURN m.name AS name")).isEmpty();
      assertThat(rows("MATCH (d:person {name: 'Dee'}) WITH d.friend AS m MATCH (c:person {name: 'Cy'})-[:knows]->(m) RETURN m.name AS name"))
          .isEmpty();
    }

    // Regression: #13534
    @Test
    void aLinkToAVertexTheHopWouldReachIsStillNoNode() {
      // Cy knows Bo: a link to Bo would answer these if anything resolved a link to the vertex it names, which a link to Ada (Cy
      // does not know her) cannot tell apart from no match
      final String linkToBo = "MATCH (d:person {name: 'Dee'}), (c:person {name: 'Cy'}) WITH c, d.friend AS m ";
      assertThat(rows(linkToBo + "MATCH (c)-[:knows*1..2]->(m) RETURN m.name AS name")).isEmpty();
      assertThat(rows(linkToBo + "MATCH (c) ((p)-[:knows]->(q)){1,2} (m) RETURN m.name AS name")).isEmpty();
      assertThat(rows(linkToBo + "MATCH p = shortestPath((c)-[:knows*]->(m)) RETURN p")).isEmpty();
      assertThat(rows(linkToBo + "WHERE (c)-[:knows]->(m) RETURN c.name AS name")).isEmpty();
      assertThat(rows(linkToBo + "WHERE (m)<-[:knows]-(c) RETURN c.name AS name")).isEmpty();
      assertThat(single(linkToBo + "RETURN EXISTS { (c)-[:knows]->(m) } AS v")).isEqualTo(false);
      assertThat(single(linkToBo + "RETURN EXISTS { MATCH (c)-[:knows]->(m) } AS v")).isEqualTo(false);
      assertThat(((Number) single(linkToBo + "RETURN COUNT { (c)-[:knows]->(m) } AS v")).longValue()).isZero();
      assertThat(((Number) single(linkToBo + "RETURN size([(c)-[:knows]->(m) | 1]) AS v")).longValue()).isZero();
      // a leading node bound to the link
      assertThat((List<?>) single(linkToBo + "RETURN [(m)<-[:knows]-(x) | x.name] AS v")).isEmpty();
      assertThat(single(linkToBo + "RETURN EXISTS { (m)<-[:knows]-() } AS v")).isEqualTo(false);

      // the optional form keeps the row and the link as it was
      final List<Result> optional = rows(linkToBo + "OPTIONAL MATCH (c)-[:knows]->(m) RETURN c.name AS c, m AS m");
      assertThat(optional).hasSize(1);
      assertThat((Object) optional.getFirst().getProperty("c")).isEqualTo("Cy");
      assertThat((Object) optional.getFirst().getProperty("m")).isEqualTo(bo);
    }

    // Regression: #13534
    @Test
    void optionalHopToALinkKeepsTheRowAndTheBinding() {
      final List<Result> rows = rows(LINK_M + "OPTIONAL MATCH (c)-[:knows]->(m) RETURN c.name AS c, m AS m");
      assertThat(rows).hasSize(1);
      assertThat((Object) rows.getFirst().getProperty("c")).isEqualTo("Cy");
      assertThat((Object) rows.getFirst().getProperty("m")).isEqualTo(ada);

      final List<Result> withRel = rows(LINK_M + "OPTIONAL MATCH (c)-[r:knows]->(m) RETURN m AS m, r AS r");
      assertThat(withRel).hasSize(1);
      assertThat((Object) withRel.getFirst().getProperty("m")).isEqualTo(ada);
      assertThat((Object) withRel.getFirst().getProperty("r")).isNull();

      final List<Result> varLength = rows(LINK_M + "OPTIONAL MATCH (c)-[:knows*1..2]->(m) RETURN m AS m");
      assertThat(varLength).hasSize(1);
      assertThat((Object) varLength.getFirst().getProperty("m")).isEqualTo(ada);

      final List<Result> reversed = rows(LINK_M + "OPTIONAL MATCH (y)-[:knows]->(m) RETURN y AS y, m AS m");
      assertThat(reversed).hasSize(1);
      assertThat((Object) reversed.getFirst().getProperty("y")).isNull();
      assertThat((Object) reversed.getFirst().getProperty("m")).isEqualTo(ada);
    }

    // Regression: #13534
    @Test
    void variableLengthHopToALinkMatchesNothing() {
      assertThat(rows(LINK_M + "MATCH (c)-[:knows*1..2]->(m) RETURN m.name AS name")).isEmpty();
      assertThat(rows(LINK_M + "MATCH (c)-[:knows*]->(m) RETURN m.name AS name")).isEmpty();
      assertThat(rows(LINK_M + "MATCH (c)-[r:knows*1..2]->(m) RETURN m.name AS name")).isEmpty();
      assertThat(rows(LINK_M + "MATCH p = (c)-[:knows*1..2]->(m) RETURN m.name AS name")).isEmpty();
      // only the distinct end vertices are asked for: the expansion counts them itself, and still none for a link
      assertThat(((Number) single(LINK_M + "MATCH (c)-[:knows*1..2]->(m) RETURN count(DISTINCT m) AS v")).longValue()).isZero();
      assertThat(((Number) single(LINK_M + "MATCH (c)-[:knows*1..2]->(m) RETURN count(DISTINCT c) AS v")).longValue()).isZero();
    }

    // Regression: #13534
    @Test
    void quantifiedPathToALinkMatchesNothing() {
      assertThat(rows(LINK_M + "MATCH (c) ((p)-[:knows]->(q)){1,2} (m) RETURN m.name AS name")).isEmpty();
      assertThat(rows(LINK_M + "MATCH (c) ((p)-[:knows]->(q))+ (m) RETURN m.name AS name")).isEmpty();
      final List<Result> rows = rows(LINK_M + "OPTIONAL MATCH (c) ((p)-[:knows]->(q)){1,2} (m) RETURN m AS m");
      assertThat(rows).hasSize(1);
      assertThat((Object) rows.getFirst().getProperty("m")).isEqualTo(ada);
    }

    // Regression: #13534
    @Test
    void comprehensionStartingAtALinkFindsNothing() {
      // a leading node bound to a link is not an uncorrelated start: it must not scan every vertex in its place
      assertThat(((Number) single(LINK_M + "RETURN size([(m)-[:knows]-() | 1]) AS v")).longValue()).isZero();
      assertThat(((Number) single(LINK_M + "RETURN size([(m)<-[:knows]-(x) | x]) AS v")).longValue()).isZero();
      assertThat((List<?>) single(LINK_M + "RETURN [(m)<-[:knows]-(x) | x.name] AS v")).isEmpty();
      assertThat(single(LINK_M + "RETURN EXISTS { (m)<-[:knows]-() } AS v")).isEqualTo(false);
      assertThat(((Number) single(LINK_M + "RETURN COUNT { (m)<-[:knows]-() } AS v")).longValue()).isZero();
    }

    // Regression: #13534
    @Test
    void patternPredicateOverALinkIsFalse() {
      assertThat(rows(LINK_M + "WHERE (c)-[:knows]->(m) RETURN c.name AS name")).isEmpty();
      assertThat(rows(LINK_M + "WHERE (c)-[:knows]-(m) RETURN c.name AS name")).isEmpty();
      assertThat(rows(LINK_M + "WHERE (c)-[:knows*1..2]->(m) RETURN c.name AS name")).isEmpty();
      assertThat(rows(LINK_M + "WHERE (m)<-[:knows]-() RETURN c.name AS name")).isEmpty();
      assertThat(rows(LINK_M + "WHERE (m)-->() RETURN c.name AS name")).isEmpty();
      assertThat(rows(LINK_M + "WHERE NOT (c)-[:knows]->(m) RETURN c.name AS name")).hasSize(1);
      assertThat(single(LINK_M + "RETURN exists((c)-[:knows]->(m)) AS v")).isEqualTo(false);
      // the node Ada is still told apart from Bo
      assertThat(rows("MATCH (m:person {name: 'Bo'}), (c:person {name: 'Cy'}) WHERE (c)-[:knows]->(m) RETURN c.name AS name"))
          .hasSize(1);
    }

    // Regression: #13534
    @Test
    void subqueriesAndComprehensionsOverALinkFindNothing() {
      assertThat(single(LINK_M + "RETURN EXISTS { (c)-[:knows]->(m) } AS v")).isEqualTo(false);
      assertThat(((Number) single(LINK_M + "RETURN COUNT { (c)-[:knows]->(m) } AS v")).longValue()).isZero();
      assertThat(((Number) single(LINK_M + "RETURN size([(c)-[:knows]->(m) | 1]) AS v")).longValue()).isZero();
      assertThat(single(LINK_M + "RETURN EXISTS { MATCH (c)-[:knows]->(m) } AS v")).isEqualTo(false);
      assertThat(single(LINK_M + "RETURN EXISTS { MATCH (c)-[:knows*1..2]->(m) } AS v")).isEqualTo(false);
      assertThat(((Number) single(LINK_M + "RETURN COUNT { MATCH (c)-[:knows]->(m) } AS v")).longValue()).isZero();
      assertThat(((Number) single(LINK_M + "RETURN COUNT { MATCH (c)-[:knows]-(m) } AS v")).longValue()).isZero();
      assertThat(((Number) single(LINK_M + "RETURN COUNT { MATCH (c)-[:knows*1..2]->(m) } AS v")).longValue()).isZero();
      assertThat((List<?>) single(LINK_M + "RETURN COLLECT { MATCH (c)-[:knows]->(m) RETURN m.name } AS v")).isEmpty();
      assertThat(rows(LINK_M + "WHERE EXISTS { (c)-[:knows]->(m) } RETURN c.name AS name")).isEmpty();
      // labelled bodies, the shape the cost-based plan takes
      assertThat(single(LINK_M + "RETURN EXISTS { MATCH (c:person)-[:knows]->(m:person) } AS v")).isEqualTo(false);
      assertThat(single(LINK_M + "RETURN EXISTS { MATCH (c:person)-[:knows*1..2]->(m:person) } AS v")).isEqualTo(false);
      assertThat(((Number) single(LINK_M + "RETURN COUNT { MATCH (c:person)-[:knows]->(m:person) } AS v")).longValue()).isZero();
      assertThat(((Number) single(LINK_M + "RETURN COUNT { MATCH (m:person)<-[:knows]-(c:person) } AS v")).longValue()).isZero();
    }

    // Regression: #13534
    @Test
    void subqueriesOverALiteralAreRefused() {
      // a literal is no node: Neo4j refuses the statement with a type mismatch, and so does the validator since #14193 (the run-time
      // answer for a value of a kind known only then is pinned by subqueriesAndComprehensionsOverALinkFindNothing)
      final String literal = BO_CY + "WITH c, 42 AS m ";
      for (final String use : List.of("RETURN EXISTS { (c)-[:knows]->(m) } AS v", "RETURN COUNT { (c)-[:knows]->(m) } AS v",
          "RETURN size([(c)-[:knows]->(m) | 1]) AS v"))
        assertThatThrownBy(() -> single(literal + use)).isInstanceOf(CommandParsingException.class)
            .hasMessageContaining("VariableTypeConflict");
    }

    // Regression: #13534
    @ParameterizedTest
    @ValueSource(strings = { "", "CALL { RETURN 1 AS one } " })
    void detachDeleteThroughALinkDeletesNothing(final String clauseBefore) {
      // a CALL in front keeps the statement on the steps; without it the optimizer plans the second MATCH
      database.transaction(
          () -> database.command("opencypher", clauseBefore + LINK_M + "MATCH (c)-[:knows]->(m) DETACH DELETE m").close());
      final List<Object> names = new ArrayList<>();
      for (final Result row : rows("MATCH (p:person) RETURN p.name AS name ORDER BY name"))
        names.add(row.getProperty("name"));
      assertThat(names).containsExactly("Ada", "Bo", "Cy", "Dee");
    }

    // Regression: #13534
    @Test
    void nodeBoundTargetStillConstrainsTheHop() {
      final String boundBo = "MATCH (m:person {name: 'Bo'}), (c:person {name: 'Cy'}) WITH c, m ";
      assertThat(rows(boundBo + "MATCH (c)-[:knows]->(m) RETURN m.name AS name")).hasSize(1);
      assertThat(rows(boundBo + "MATCH (c)-[r:knows]->(m) RETURN m.name AS name")).hasSize(1);
      assertThat(rows(boundBo + "MATCH (c)-[:knows*1..2]->(m) RETURN m.name AS name")).hasSize(1);
      assertThat(single(boundBo + "RETURN EXISTS { MATCH (c)-[:knows]->(m) } AS v")).isEqualTo(true);
      assertThat(((Number) single(boundBo + "RETURN COUNT { (c)-[:knows]->(m) } AS v")).longValue()).isEqualTo(1L);
      // an unbound target still matches every neighbour
      assertThat(rows("MATCH (c:person {name: 'Cy'}) MATCH (c)-[:knows]->(m) RETURN m.name AS name")).hasSize(2);
    }

    private List<Result> rows(final String query) {
      final List<Result> rows = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher", query)) {
        while (rs.hasNext())
          rows.add(rs.next());
      }
      return rows;
    }

    private Object single(final String query) {
      final List<Result> rows = rows(query);
      assertThat(rows).hasSize(1);
      return rows.getFirst().getProperty("v");
    }
  }

  /**
   * Regression test for issue #11761: a node pattern whose variable an earlier OPTIONAL MATCH bound to null cannot match. A bare
   * {@code (b)} over such a variable was planned as "already bound, nothing to check" and let the null row through, so a later
   * disconnected component of the same OPTIONAL MATCH expanded over every node instead of leaving the input row once with nulls.
   *
   * @author robfrank (ro.franchini@gmail.com)
   */
  @Nested
  class OptionalMatchNullBoundNode {
    private Database database;

    @BeforeEach
    void setup() {
      database = new DatabaseFactory("./target/databases/cypher11761").create();
      database.transaction(() -> database.command("opencypher", """
          CREATE (a:Node {id: 1}), (b:Node {id: 2}), (c:Node {id: 3}), (a)-[:R]->(b), (b)-[:R]->(c)"""));
    }

    @AfterEach
    void teardown() {
      if (database != null)
        database.drop();
    }

    private List<Result> rows(final String query) {
      final List<Result> rows = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher", query)) {
        while (rs.hasNext())
          rows.add(rs.next());
      }
      return rows;
    }

    private long count(final String query) {
      final List<Result> rows = rows(query);
      assertThat(rows).hasSize(1);
      return ((Number) rows.getFirst().getProperty("rows")).longValue();
    }

    // Regression: #11761
    @Test
    void caseANullFromMissingLabelKeepsOneRow() {
      assertThat(count("""
          OPTIONAL MATCH (n:Missing)
          OPTIONAL MATCH (n), (d:Node)
          RETURN count(*) AS rows""")).isEqualTo(1L);

      final List<Result> rows = rows("""
          OPTIONAL MATCH (n:Missing)
          OPTIONAL MATCH (n), (d:Node)
          RETURN n, d""");
      assertThat(rows).hasSize(1);
      assertThat(rows.getFirst().<Object>getProperty("n")).isNull();
      assertThat(rows.getFirst().<Object>getProperty("d")).isNull();
    }

    // Regression: #11761
    @Test
    void caseANullBoundNodeWrittenSecond() {
      assertThat(count("""
          OPTIONAL MATCH (n:Missing)
          OPTIONAL MATCH (d:Node), (n)
          RETURN count(*) AS rows""")).isEqualTo(1L);
    }

    // Regression: #11761
    @Test
    void caseBNullFromRelationshipPattern() {
      final List<Result> rows = rows("""
          MATCH (a:Node {id: 3})
          OPTIONAL MATCH (a)-[:R]->(b)
          OPTIONAL MATCH (b), (c:Node)
          RETURN a.id AS aid, b.id AS bid, c.id AS cid
          ORDER BY cid""");
      assertThat(rows).hasSize(1);
      assertThat(rows.getFirst().<Object>getProperty("aid")).isEqualTo(3);
      assertThat(rows.getFirst().<Object>getProperty("bid")).isNull();
      assertThat(rows.getFirst().<Object>getProperty("cid")).isNull();

      assertThat(count("""
          MATCH (a:Node {id: 3})
          OPTIONAL MATCH (a)-[:R]->(b)
          OPTIONAL MATCH (b), (c:Node)
          RETURN a.id AS aid, count(*) AS rows""")).isEqualTo(1L);
    }

    // Regression: #11761
    @Test
    void labelAndPropertyFormsAlsoKeepOneRow() {
      assertThat(count("""
          MATCH (a:Node {id: 3})
          OPTIONAL MATCH (a)-[:R]->(b)
          OPTIONAL MATCH (b:Node), (c:Node)
          RETURN count(*) AS rows""")).isEqualTo(1L);
      assertThat(count("""
          MATCH (a:Node {id: 3})
          OPTIONAL MATCH (a)-[:R]->(b)
          OPTIONAL MATCH (b {id: 2}), (c:Node)
          RETURN count(*) AS rows""")).isEqualTo(1L);
    }

    // Regression: #11761
    @Test
    void thirdDisconnectedComponent() {
      assertThat(count("""
          MATCH (a:Node {id: 3})
          OPTIONAL MATCH (a)-[:R]->(b)
          OPTIONAL MATCH (b), (c:Node), (d:Node)
          RETURN count(*) AS rows""")).isEqualTo(1L);
      assertThat(count("""
          MATCH (a:Node {id: 3})
          OPTIONAL MATCH (a)-[:R]->(b)
          OPTIONAL MATCH (c:Node), (b), (d:Node)
          RETURN count(*) AS rows""")).isEqualTo(1L);
    }

    // Regression: #11761
    @Test
    void nonNullBoundNodeStillExpands() {
      final List<Result> rows = rows("""
          MATCH (a:Node {id: 1})
          OPTIONAL MATCH (a)-[:R]->(b)
          OPTIONAL MATCH (b), (c:Node)
          RETURN b.id AS bid, c.id AS cid
          ORDER BY cid""");
      assertThat(rows).hasSize(3);
      for (int i = 0; i < 3; i++) {
        assertThat(rows.get(i).<Object>getProperty("bid")).isEqualTo(2);
        assertThat(rows.get(i).<Object>getProperty("cid")).isEqualTo(i + 1);
      }
    }

    // Regression: #11761
    @Test
    void nonOptionalMatchOnNullBoundNodeDropsTheRow() {
      assertThat(count("""
          OPTIONAL MATCH (n:Missing)
          MATCH (n)
          RETURN count(*) AS rows""")).isEqualTo(0L);
      assertThat(count("""
          MATCH (a:Node {id: 3})
          OPTIONAL MATCH (a)-[:R]->(b)
          MATCH (b), (c:Node)
          RETURN count(*) AS rows""")).isEqualTo(0L);
    }

    // Regression: #11761
    @Test
    void nullCarriedThroughWithCannotMatch() {
      assertThat(count("""
          OPTIONAL MATCH (n:Missing)
          WITH n
          OPTIONAL MATCH (n), (d:Node)
          RETURN count(*) AS rows""")).isEqualTo(1L);
      assertThat(count("""
          OPTIONAL MATCH (n:Missing)
          WITH n
          MATCH (n)
          RETURN count(*) AS rows""")).isEqualTo(0L);
    }

    // Regression: #11761
    @Test
    void zeroLengthNamedPathOverNullBoundNode() {
      final List<Result> rows = rows("""
          OPTIONAL MATCH (n:Missing)
          OPTIONAL MATCH p = (n), (d:Node)
          RETURN p, d""");
      assertThat(rows).hasSize(1);
      assertThat(rows.getFirst().<Object>getProperty("p")).isNull();
      assertThat(rows.getFirst().<Object>getProperty("d")).isNull();

      assertThat(count("""
          MATCH (a:Node {id: 1})
          OPTIONAL MATCH p = (a), (d:Node)
          RETURN count(p) AS rows""")).isEqualTo(3L);
    }

    // Regression: #11761
    @Test
    void boundNodeFromNonOptionalMatchUnchanged() {
      assertThat(count("""
          MATCH (a:Node)
          MATCH (a), (c:Node)
          RETURN count(*) AS rows""")).isEqualTo(9L);
      assertThat(count("""
          MATCH (a:Node)
          OPTIONAL MATCH (a), (c:Node {id: 1})
          RETURN count(*) AS rows""")).isEqualTo(3L);
    }
  }

  /**
   * Regression test for issue #13124: a pattern predicate that names a node (or relationship) variable an earlier OPTIONAL MATCH
   * left null is false, whatever the rest of the pattern holds. The predicate used to take the null variable for an unbound one
   * and answered as if it stood for any node, so {@code WHERE (x)-->()} kept the row and {@code WHERE NOT (x)-->()} dropped it.
   * The expected values are what Neo4j 5.26 answers for the same statements on the same graph.
   */
  @Nested
  class PatternPredicateNullBoundVariable {
    private static final String NULL_X = "MATCH (b:B) OPTIONAL MATCH (b)-[:ZZ]->(x) WITH b, x ";

    private Database database;

    @BeforeEach
    void setup() {
      database = new DatabaseFactory("./target/databases/cypher13124").create();
      database.transaction(() -> database.command("opencypher",
          "CREATE (a:A {id: 1}), (b:B {id: 2}), (c:C {id: 3}), (a)-[:R]->(b), (b)-[:R]->(c)"));
    }

    @AfterEach
    void teardown() {
      if (database != null)
        database.drop();
    }

    private Object value(final String query) {
      try (final ResultSet rs = database.query("opencypher", query)) {
        assertThat(rs.hasNext()).isTrue();
        final Result row = rs.next();
        final Object value = row.getProperty("v");
        assertThat(rs.hasNext()).isFalse();
        return value;
      }
    }

    // Regression: #13124
    @Test
    void predicateOverNullNodeIsFalse() {
      assertThat(value(NULL_X + "WHERE exists((x)-->()) RETURN count(*) AS v")).isEqualTo(0L);
      assertThat(value(NULL_X + "WHERE (x)-->() RETURN count(*) AS v")).isEqualTo(0L);
      assertThat(value(NULL_X + "WHERE (x)-->(:C) RETURN count(*) AS v")).isEqualTo(0L);
      assertThat(value(NULL_X + "WHERE (x)-[:R]->() RETURN count(*) AS v")).isEqualTo(0L);
      assertThat(value(NULL_X + "WHERE (x)-->()-->() RETURN count(*) AS v")).isEqualTo(0L);
    }

    // Regression: #13124
    @Test
    void predicateNamingNullNodeAsLastNodeIsFalse() {
      assertThat(value(NULL_X + "WHERE (b)-->(x) RETURN count(*) AS v")).isEqualTo(0L);
      assertThat(value(NULL_X + "WHERE (b)<--(x) RETURN count(*) AS v")).isEqualTo(0L);
      assertThat(value(NULL_X + "WHERE ()-->(x) RETURN count(*) AS v")).isEqualTo(0L);
      assertThat(value(NULL_X + "WHERE (b)-->()-->(x) RETURN count(*) AS v")).isEqualTo(0L);
    }

    // Regression: #13124
    @Test
    void undirectedPredicateOverNullNodeIsFalse() {
      assertThat(value(NULL_X + "WHERE (x)--(b) RETURN count(*) AS v")).isEqualTo(0L);
      assertThat(value(NULL_X + "WHERE (x)--() RETURN count(*) AS v")).isEqualTo(0L);
    }

    // Regression: #13124
    @Test
    void negatedPredicateOverNullNodeIsTrue() {
      assertThat(value(NULL_X + "WHERE NOT (x)-->() RETURN count(*) AS v")).isEqualTo(1L);
      assertThat(value(NULL_X + "WHERE NOT exists((x)-->(b)) RETURN count(*) AS v")).isEqualTo(1L);
      assertThat(value(NULL_X + "WHERE NOT (b)-->(x) RETURN count(*) AS v")).isEqualTo(1L);
    }

    // Regression: #13124
    @Test
    void predicateOverNullNodeInAProjection() {
      assertThat(value(NULL_X + "RETURN exists((b)-->(x)) AS v")).isEqualTo(false);
      assertThat(value(NULL_X + "RETURN exists((x)-->()) AS v")).isEqualTo(false);
      assertThat(value(NULL_X + "RETURN NOT exists((x)-->()) AS v")).isEqualTo(true);
    }

    // Regression: #13124
    @Test
    void predicateOverNullRelationshipIsFalse() {
      final String nullE = "MATCH (a:A) OPTIONAL MATCH (a)-[e:ZZ]->() WITH a, e ";
      assertThat(value(nullE + "WHERE (a)-[e]->() RETURN count(*) AS v")).isEqualTo(0L);
      assertThat(value(nullE + "WHERE NOT (a)-[e]->() RETURN count(*) AS v")).isEqualTo(1L);
    }

    // Regression: #13124
    @Test
    void predicateOverNullElementOfAList() {
      assertThat(value("UNWIND [null] AS x WITH x WHERE (x)-->() RETURN count(*) AS v")).isEqualTo(0L);
      assertThat(value("UNWIND [null] AS x WITH x WHERE NOT (x)-->() RETURN count(*) AS v")).isEqualTo(1L);
    }

    // Regression: #13124
    @Test
    void boundNodesAndUnrelatedNullsAreUnaffected() {
      // another variable being null does not touch a predicate that does not name it
      assertThat(value(NULL_X + "WHERE (b)-->() RETURN count(*) AS v")).isEqualTo(1L);
      // x is bound to c: c has no outgoing edge, b reaches it
      final String boundX = "MATCH (b:B) OPTIONAL MATCH (b)-[:R]->(x) WITH b, x ";
      assertThat(value(boundX + "WHERE (x)-->() RETURN count(*) AS v")).isEqualTo(0L);
      assertThat(value(boundX + "WHERE NOT (x)-->() RETURN count(*) AS v")).isEqualTo(1L);
      assertThat(value(boundX + "WHERE (b)-->(x) RETURN count(*) AS v")).isEqualTo(1L);
      // a variable the row does not carry at all stands for any node, as an anonymous one does
      assertThat(value("MATCH (a:A), (d) WHERE (d)-->() RETURN count(*) AS v")).isEqualTo(2L);
    }

    // Regression: #13124
    @Test
    void subqueryAndComprehensionAgree() {
      assertThat(value(NULL_X + "WHERE EXISTS { (x)-->() } RETURN count(*) AS v")).isEqualTo(0L);
      assertThat(value(NULL_X + "RETURN size([(x)-->(q) | q]) AS v")).isEqualTo(0L);
    }
  }
}
