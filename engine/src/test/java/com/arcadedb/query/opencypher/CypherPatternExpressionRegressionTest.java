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
import com.arcadedb.exception.CommandParsingException;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.SoftAssertions.assertSoftly;

/**
 * Regression tests for pattern expressions and pattern predicates: where a pattern is accepted as a boolean (WHERE, operands of
 * NOT/AND/OR/XOR, CASE WHEN) and where it is refused, and the kind of the variables it names.
 *
 * Each nested class holds the regression tests of one GitHub issue, with the description of the bug on the class and the issue number above each test.
 */
class CypherPatternExpressionRegressionTest {
  /**
   * Issue #11888: a pattern expression in a WHERE that is not used as a boolean (inside {@code size()}, {@code toString()} or
   * {@code coalesce()}, as an operand of a comparison, IS NULL, IN or arithmetic) evaluated without error to a wrong answer:
   * {@code size((p)-->())} was null for every node, so {@code WHERE size((p)-->()) > 1} matched nothing. Like Neo4j 5, and
   * like a RETURN projection already does, the statement is now refused. A pattern expression where a boolean is expected
   * keeps answering.
   * <p>
   * Graph: a -> b, a -> c, b -> c, so a has two outgoing relationships, b one and c none.
   *
   * @author lvca (l.garulli@arcadedata.com)
   */
  @Nested
  class PatternExpressionNonBooleanWhere extends TestHelper {

    @Override
    protected void beginTest() {
      database.transaction(() -> database.command("opencypher",
          "CREATE (a:P {n: 'a'}), (b:P {n: 'b'}), (c:P {n: 'c'}), (a)-[:K]->(b), (a)-[:K]->(c), (b)-[:K]->(c)"));
    }

    // Regression: #11888
    @Test
    void sizeOfPatternIsRefusedNamingCount() {
      for (final String statement : List.of(//
          "MATCH (p:P) WHERE size((p)-->()) > 1 RETURN p.n AS n",//
          "MATCH (p:P) WHERE size((p)-->()) IS NULL RETURN p.n AS n",//
          "MATCH (p:P) WHERE size((p)-[:K]->()) >= 0 RETURN p.n AS n",//
          "MATCH (p:P) WHERE size((p)-->()) RETURN p.n AS n",//
          "MATCH (p:P) WHERE SIZE( ( p )-[:K]->() ) + 0 > 1 RETURN p.n AS n",//
          "MATCH (p:P) WHERE p.n <> 'x' AND size((p)-->()) > 1 RETURN p.n AS n"))
        assertThatThrownBy(() -> rows(statement)).as(statement).isInstanceOf(CommandParsingException.class)
            .hasMessageContaining("inside the function size()").hasMessageContaining("COUNT {}");
    }

    // Regression: #11888
    @Test
    void patternOutsideABooleanPositionIsRefused() {
      for (final String statement : List.of(//
          "MATCH (p:P) WHERE (p)-->() = true RETURN p.n AS n",//
          "MATCH (p:P) WHERE ((p)-->()) = true RETURN p.n AS n",//
          "MATCH (p:P) WHERE (p)-->() <> (p)<--() RETURN p.n AS n",//
          "MATCH (p:P) WHERE (p)-->() IS NULL RETURN p.n AS n",//
          "MATCH (p:P) WHERE (p)-->() IS NOT NULL RETURN p.n AS n",//
          "MATCH (p:P) WHERE (p)-->() IN [true] RETURN p.n AS n",//
          "MATCH (p:P) WHERE toString((p)-->()) = 'x' RETURN p.n AS n",//
          "MATCH (p:P) WHERE length((p)-->()) > 0 RETURN p.n AS n",//
          "MATCH (p:P) WHERE coalesce((p)-->(), false) RETURN p.n AS n",//
          "MATCH (p:P) WHERE [(p)-->()] <> [] RETURN p.n AS n",//
          "MATCH (p:P) WHERE (p)-->().n = 'x' RETURN p.n AS n",//
          "MATCH (p:P) WHERE -(p)-->() RETURN p.n AS n",//
          "MATCH (p:P) WHERE any(x IN [p] WHERE toString((x)-->()) = 'x') RETURN p.n AS n"))
        assertThatThrownBy(() -> rows(statement)).as(statement).isInstanceOf(CommandParsingException.class)
            .hasMessageContaining("contexts that evaluate to a boolean");
    }

    // Regression: #11888
    /**
     * The walk that tells a boolean position from the rest passes through one level of the expression grammar at a time, and
     * a level it passes through by mistake would let a pattern in as an operand. One operator per level of the grammar that
     * holds an operand: additive, multiplicative, power, string and list comparison.
     */
    @Test
    void patternAsAnOperandOfEveryOperatorLevelIsRefused() {
      for (final String statement : List.of(//
          "MATCH (p:P) WHERE (p)-->() + 1 > 0 RETURN p.n AS n",//
          "MATCH (p:P) WHERE 1 - (p)-->() > 0 RETURN p.n AS n",//
          "MATCH (p:P) WHERE 'x' || (p)-->() = 'x' RETURN p.n AS n",//
          "MATCH (p:P) WHERE (p)-->() * 2 > 0 RETURN p.n AS n",//
          "MATCH (p:P) WHERE 2 / (p)-->() > 0 RETURN p.n AS n",//
          "MATCH (p:P) WHERE (p)-->() % 2 > 0 RETURN p.n AS n",//
          "MATCH (p:P) WHERE (p)-->() ^ 2 > 0 RETURN p.n AS n",//
          "MATCH (p:P) WHERE (p)-->() STARTS WITH 'x' RETURN p.n AS n",//
          "MATCH (p:P) WHERE 'x' CONTAINS (p)-->() RETURN p.n AS n",//
          "MATCH (p:P) WHERE 'x' = (p)-->() RETURN p.n AS n"))
        assertThatThrownBy(() -> rows(statement)).as(statement).isInstanceOf(CommandParsingException.class)
            .hasMessageContaining("contexts that evaluate to a boolean");
    }

    // Regression: #11888
    @Test
    void everyPredicatePositionIsChecked() {
      for (final String statement : List.of(//
          "MATCH (p:P) WITH p WHERE size((p)-->()) > 1 RETURN p.n AS n",//
          "MATCH (p:P) OPTIONAL MATCH (p)-->(q) WHERE size((q)-->()) > 0 RETURN q.n AS n",//
          "MATCH (p:P WHERE size((p)-->()) > 1) RETURN p.n AS n",//
          "MATCH (p:P)-[r:K WHERE size((p)-->()) > 1]->(q) RETURN p.n AS n",//
          "MATCH ((a:P)-[:K]->(b:P) WHERE size((b)-->()) > 0) RETURN a.n AS n",//
          "MATCH (p:P) FILTER size((p)-->()) > 1 RETURN p.n AS n",//
          "MATCH (p:P) WHERE EXISTS { MATCH (p)-->(q) WHERE size((q)-->()) > 0 } RETURN p.n AS n"))
        assertThatThrownBy(() -> rows(statement)).as(statement).isInstanceOf(CommandParsingException.class)
            .hasMessageContaining("COUNT {}");
    }

    // Regression: #11888
    /**
     * A subquery body whose AST build failed fell back to its text, which deferred the refusal to the first row; a subquery
     * the boolean simplifier then dropped never reported it. The inline WHERE of a pattern that the expression builder
     * parses (the argument of exists() in a RETURN) was not checked at all.
     */
    @Test
    void subqueryBodiesAndExpressionPatternsAreChecked() {
      assertSoftly(softly -> {
        for (final String statement : List.of(//
            "MATCH (p:P) WHERE true OR EXISTS { MATCH (q:P) WHERE size((q)-->()) > 0 } RETURN p.n AS n",//
            "MATCH (p:P) WHERE true OR COUNT { MATCH (q:P) WHERE size((q)-->()) > 0 RETURN q } > 0 RETURN p.n AS n",//
            "MATCH (p:P) RETURN exists((p)-[:K WHERE size((p)-->()) > 0]->()) AS n",//
            "MATCH (p:P) RETURN exists((p)-->(q WHERE size((q)-->()) > 0)) AS n"))
          softly.assertThatThrownBy(() -> rows(statement)).as(statement).isInstanceOf(CommandParsingException.class)
              .hasMessageContaining("COUNT {}");
      });
    }

    // Regression: #11888
    /** The operand of NOT, AND, OR or XOR is a boolean position, wherever the result of the operator goes. */
    @Test
    void operandOfABooleanOperatorAnswersInsideAComparison() {
      assertThat(rows("MATCH (p:P) WHERE (NOT (p)-->()) = true RETURN p.n AS n")).containsExactly("c");
      assertThat(rows("MATCH (p:P) WHERE ((p)-->() AND (p)<--()) = true RETURN p.n AS n")).containsExactly("b");
      assertThat(rows("MATCH (p:P) WHERE ((p)<--() XOR p.n = 'c') = true RETURN p.n AS n")).containsExactly("b");
      assertThat(rows("MATCH (p:P) WHERE ((p)-->() OR p.n = 'c') IS NOT NULL RETURN p.n AS n")).containsExactly("a", "b",
          "c");
    }

    // Regression: #11888
    @Test
    void patternAsABooleanKeepsAnswering() {
      assertThat(rows("MATCH (p:P) WHERE (p)-->() RETURN p.n AS n")).containsExactly("a", "b");
      assertThat(rows("MATCH (p:P) WHERE ((p)-->()) RETURN p.n AS n")).containsExactly("a", "b");
      assertThat(rows("MATCH (p:P) WHERE NOT (p)-->() RETURN p.n AS n")).containsExactly("c");
      assertThat(rows("MATCH (p:P) WHERE (p)-->() AND (p)<--() RETURN p.n AS n")).containsExactly("b");
      assertThat(rows("MATCH (p:P) WHERE (p)-[:K]->(:P {n: 'b'}) OR p.n = 'c' RETURN p.n AS n")).containsExactly("a", "c");
      assertThat(rows("MATCH (p:P) WHERE (p)<--() XOR p.n = 'c' RETURN p.n AS n")).containsExactly("b");
      assertThat(rows("MATCH (p:P) WHERE exists((p)-->()) RETURN p.n AS n")).containsExactly("a", "b");
      assertThat(rows("MATCH (p:P) WHERE NOT exists((p)-->()) RETURN p.n AS n")).containsExactly("c");
      assertThat(rows("MATCH (p:P) WHERE exists((p)-->()) = true RETURN p.n AS n")).containsExactly("a", "b");
      assertThat(rows("MATCH (p:P) WITH p WHERE (p)-->() RETURN p.n AS n")).containsExactly("a", "b");
      assertThat(rows("MATCH (p:P WHERE (p)-->()) RETURN p.n AS n")).containsExactly("a", "b");
      assertThat(rows("MATCH (p:P) FILTER (p)-->() RETURN p.n AS n")).containsExactly("a", "b");
      assertThat(rows("MATCH ((a:P)-[:K]->(b:P) WHERE (b)-->()) RETURN a.n AS n")).containsExactly("a");
    }

    // Regression: #11888
    @Test
    void countAndComprehensionsStayTheWayToCount() {
      assertThat(rows("MATCH (p:P) WHERE COUNT { (p)-->() } > 1 RETURN p.n AS n")).containsExactly("a");
      assertThat(rows("MATCH (p:P) WHERE size([(p)-->(q) | q]) > 1 RETURN p.n AS n")).containsExactly("a");
      assertThat(rows("MATCH (p:P) WHERE size([(p)-->(q) WHERE (q)-->() | q]) > 0 RETURN p.n AS n")).containsExactly("a");
      assertThat(rows("MATCH (p:P) WHERE EXISTS { MATCH (p)-->(q) WHERE (q)-->() } RETURN p.n AS n")).containsExactly("a");
    }

    // Regression: #11888
    /**
     * A pattern expression nested in a boolean position inside a larger expression (a CASE WHEN condition, the WHERE of a
     * list predicate or of a list comprehension) was taken for the whole predicate, or failed: the WHERE parser returned the
     * first pattern it found in the operand.
     */
    @Test
    void nestedBooleanPositionsAnswer() {
      assertThat(rows("MATCH (p:P) WHERE CASE WHEN (p)-->() THEN false ELSE true END RETURN p.n AS n")).containsExactly("c");
      assertThat(rows("MATCH (p:P) WHERE CASE WHEN (p)-->() THEN true ELSE false END RETURN p.n AS n")).containsExactly("a",
          "b");
      assertThat(rows("MATCH (p:P) WHERE any(x IN [p] WHERE (x)-->()) RETURN p.n AS n")).containsExactly("a", "b");
      assertThat(rows("MATCH (p:P) WHERE any(x IN [p] WHERE NOT (x)-->()) RETURN p.n AS n")).containsExactly("c");
      assertThat(rows("MATCH (p:P) WHERE none(x IN [p] WHERE (x)-->()) RETURN p.n AS n")).containsExactly("c");
      assertThat(rows("MATCH (p:P) WHERE size([x IN [p] WHERE (x)<--()]) > 0 RETURN p.n AS n")).containsExactly("b", "c");
      assertThat(rows("MATCH (p:P) WHERE p.n IN [x IN [p] WHERE (x)-->() | x.n] RETURN p.n AS n")).containsExactly("a", "b");
    }

    // Regression: #11888
    /**
     * A list predicate (any, all, none, single) nested in a larger expression of a WHERE, such as a CASE, was taken for the
     * whole predicate: the WHERE parser returned the first one it found in the operand and dropped the CASE around it. With
     * a pattern in its own WHERE the same statement used to fail on the unbound variable, so refusing the pattern outside a
     * boolean position was not enough to make it answer.
     */
    @Test
    void listPredicateInsideACaseKeepsTheCase() {
      assertThat(rows("MATCH (p:P) WHERE CASE WHEN false THEN any(x IN [p] WHERE x.n = 'a') ELSE false END RETURN p.n AS n"))
          .isEmpty();
      assertThat(rows("MATCH (p:P) WHERE CASE WHEN true THEN false ELSE any(x IN [p] WHERE x.n = 'a') END RETURN p.n AS n"))
          .isEmpty();
      assertThat(rows("MATCH (p:P) WHERE CASE WHEN any(x IN [p] WHERE x.n = 'a') THEN false ELSE true END RETURN p.n AS n"))
          .containsExactly("b", "c");
      assertThat(rows("MATCH (p:P) WHERE CASE WHEN false THEN all(x IN [p] WHERE x.n = 'a') ELSE false END RETURN p.n AS n"))
          .isEmpty();
      assertThat(rows("MATCH (p:P) WHERE CASE WHEN false THEN any(x IN [p] WHERE (x)-->()) ELSE false END RETURN p.n AS n"))
          .isEmpty();
      assertThat(rows("MATCH (p:P) WHERE CASE WHEN true THEN any(x IN [p] WHERE (x)-->()) ELSE false END RETURN p.n AS n"))
          .containsExactly("a", "b");
      assertThat(rows("MATCH (p:P) WHERE CASE WHEN p.n = 'c' THEN true ELSE any(x IN [p] WHERE (x)-->()) END RETURN p.n AS n"))
          .containsExactly("a", "b", "c");
    }

    // Regression: #11888
    /** A list predicate that is the whole operand keeps answering, bare, in parentheses and under a boolean operator. */
    @Test
    void listPredicateAsABooleanKeepsAnswering() {
      assertThat(rows("MATCH (p:P) WHERE any(x IN [p] WHERE (x)-->()) RETURN p.n AS n")).containsExactly("a", "b");
      assertThat(rows("MATCH (p:P) WHERE (any(x IN [p] WHERE (x)-->())) RETURN p.n AS n")).containsExactly("a", "b");
      assertThat(rows("MATCH (p:P) WHERE any(x IN [p] WHERE (x)-->()) AND p.n <> 'a' RETURN p.n AS n")).containsExactly("b");
      assertThat(rows("MATCH (p:P) WHERE NOT any(x IN [p] WHERE x.n = 'a') RETURN p.n AS n")).containsExactly("b", "c");
      assertThat(rows("MATCH (p:P) WHERE single(x IN [p.n, 'z'] WHERE x = 'a') RETURN p.n AS n")).containsExactly("a");
    }

    private List<Object> rows(final String statement) {
      try (final ResultSet rs = database.query("opencypher", statement + " ORDER BY n")) {
        return rs.stream().map(r -> r.getProperty("n")).toList();
      }
    }
  }

  /**
   * Regression test for GitHub issue #13616 (grouped under #13665): a pattern predicate that is an operand of NOT, AND, OR or XOR,
   * or a CASE WHEN condition, is a boolean and is accepted in a RETURN or WITH projection, as Neo4j 5.26 does (LDBC SNB
   * Interactive IC7 is written with {@code not((liker)-[:KNOWS]-(person)) AS isNew}). It was refused with "Pattern expressions
   * are not allowed in RETURN projections". The positions Neo4j refuses (a bare pattern, an operand of a comparison, of IS NULL,
   * an argument of coalesce()) keep their error.
   * <p>
   * The graph holds one {@code (:A)-[:R]->(:B {k: 2})} pair and a second {@code (:B {k: 3})} with no relationship, so every
   * expression is read on a row where the pattern exists and on one where it does not.
   *
   * @author robfrank (ro.franchini@gmail.com)
   */
  @Nested
  class PatternPredicateBooleanOperand extends TestHelper {
    private static final String HEAD = "MATCH (a:A), (b:B) ";

    @BeforeEach
    void createGraph() {
      database.transaction(() -> database.command("opencypher", "CREATE (:A {k: 1})-[:R]->(:B {k: 2}), (:B {k: 3})").close());
    }

    private List<Object> column(final String query, final String column) {
      final List<Object> values = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher", query)) {
        while (rs.hasNext())
          values.add(rs.next().getProperty(column));
      }
      return values;
    }

    private List<Object> returned(final String expression) {
      return column(HEAD + "RETURN b.k AS k, " + expression + " AS x ORDER BY k", "x");
    }

    // Regression: #13616
    @Test
    void notOfAPatternInReturn() {
      assertThat(returned("NOT ((a)-[:R]-(b))")).containsExactly(false, true);
      assertThat(returned("NOT (a)-[:R]-(b)")).containsExactly(false, true);
      assertThat(returned("not((a)-[:R]-(b))")).containsExactly(false, true);
      assertThat(returned("NOT NOT (a)-[:R]-(b)")).containsExactly(true, false);
    }

    // Regression: #13616
    @Test
    void andOfAPatternInReturn() {
      assertThat(returned("(a)-[:R]-(b) AND true")).containsExactly(true, false);
      assertThat(returned("true AND (a)-[:R]-(b)")).containsExactly(true, false);
      assertThat(returned("(a)-[:R]-(b) AND b.k = 3")).containsExactly(false, false);
    }

    // Regression: #13616
    @Test
    void orAndXorOfAPatternInReturn() {
      assertThat(returned("(a)-[:R]-(b) OR false")).containsExactly(true, false);
      assertThat(returned("(a)-[:R]-(b) OR b.k = 3")).containsExactly(true, true);
      assertThat(returned("(a)-[:R]-(b) XOR false")).containsExactly(true, false);
      assertThat(returned("(a)-[:R]-(b) XOR true")).containsExactly(false, true);
    }

    // Regression: #13616
    @Test
    void twoPatternsUnderOneOperatorInReturn() {
      assertThat(returned("(a)-[:R]->(b) AND NOT (a)<-[:R]-(b)")).containsExactly(true, false);
      assertThat(returned("(a)<-[:R]-(b) OR (a)-[:R]->(b)")).containsExactly(true, false);
    }

    // Regression: #13616
    @Test
    void caseWhenOfAPatternInReturn() {
      assertThat(returned("CASE WHEN (a)-[:R]-(b) THEN 1 ELSE 0 END")).containsExactly(1L, 0L);
      assertThat(returned("CASE WHEN NOT (a)-[:R]-(b) THEN 'new' ELSE 'known' END")).containsExactly("known", "new");
    }

    // Regression: #13616
    @Test
    void theOperatorMayBeNestedInALargerExpression() {
      assertThat(returned("[NOT (a)-[:R]-(b), b.k]")).containsExactly(List.of(false, 2), List.of(true, 3));
      assertThat(returned("toString(NOT (a)-[:R]-(b))")).containsExactly("false", "true");
      assertThat(returned("(NOT (a)-[:R]-(b)) = true")).containsExactly(false, true);
    }

    // Regression: #13616
    @Test
    void theWhereOfAComprehensionOrOfAListPredicateIsABooleanPositionToo() {
      assertThat(returned("[x IN [1] WHERE (a)-[:R]-(b) | x]")).containsExactly(List.of(1L), List.of());
      assertThat(returned("any(x IN [1] WHERE (a)-[:R]-(b))")).containsExactly(true, false);
    }

    // Regression: #13616
    @Test
    void existsOfAPatternInReturnIsUnchanged() {
      assertThat(returned("exists((a)-[:R]-(b))")).containsExactly(true, false);
      assertThat(returned("NOT exists((a)-[:R]-(b))")).containsExactly(false, true);
    }

    // Regression: #13616
    @Test
    void notAndCaseWhenOfAPatternInWith() {
      assertThat(column(HEAD + "WITH a, b, NOT ((a)-[:R]-(b)) AS isNew RETURN isNew ORDER BY b.k", "isNew")).containsExactly(false,
          true);
      assertThat(
          column(HEAD + "WITH a, b, CASE WHEN (a)-[:R]-(b) THEN 'yes' ELSE 'no' END AS c RETURN c ORDER BY b.k", "c")).containsExactly(
          "yes", "no");
      assertThat(column(HEAD + "WITH b, (a)-[:R]-(b) OR false AS known WHERE known RETURN b.k AS k", "k")).containsExactly(2);
    }

    // Regression: #13616
    @Test
    void theFlagOfAWithIsReadByALaterAggregation() {
      // the shape of LDBC SNB Interactive IC7 / IC10: a pattern flag computed per row, then aggregated
      assertThat(column(HEAD + "WITH b, NOT ((a)-[:R]-(b)) AS isNew RETURN isNew, count(b) AS c ORDER BY isNew", "c")).containsExactly(
          1L, 1L);
    }

    // Regression: #13616
    @Test
    void theSameCheckGuardsLetAndSetValues() {
      // LET and SET share the check of RETURN and WITH, so they accept and refuse the same positions
      assertThat(column(HEAD + "LET isNew = NOT (a)-[:R]-(b) RETURN isNew ORDER BY b.k", "isNew")).containsExactly(false, true);
      database.transaction(() -> database.command("opencypher", HEAD + "SET b.isNew = NOT (a)-[:R]-(b)").close());
      assertThat(column("MATCH (b:B) RETURN b.isNew AS isNew ORDER BY b.k", "isNew")).containsExactly(false, true);

      assertThatThrownBy(() -> database.query("opencypher", HEAD + "LET x = (a)-[:R]-(b) = true RETURN x").close()).isInstanceOf(
          CommandParsingException.class).hasMessageContaining("Pattern expressions are not allowed in LET");
      assertThatThrownBy(() -> database.command("opencypher", HEAD + "SET b.isNew = (a)-[:R]-(b) IS NULL").close()).isInstanceOf(
          CommandParsingException.class).hasMessageContaining("Pattern expressions are not allowed in SET values");
    }

    // Regression: #13616
    @Test
    void aBarePatternInReturnIsStillRefused() {
      for (final String expression : List.of("(a)-[:R]-(b)", "((a)-[:R]-(b))", "(a)-[:R]-(b) = true", "(a)-[:R]-(b) IS NULL",
          "coalesce((a)-[:R]-(b), false)", "[(a)-[:R]-(b)]", "size((a)-[:R]-(b))", "(a)-[:R]-(b) IN [true]",
          "CASE WHEN true THEN (a)-[:R]-(b) ELSE false END", "CASE (a)-[:R]-(b) WHEN true THEN 1 ELSE 0 END"))
        assertThatThrownBy(() -> database.query("opencypher", HEAD + "RETURN " + expression + " AS x").close()).as(expression)
            .isInstanceOf(CommandParsingException.class)
            .hasMessageContaining("Pattern expressions are not allowed in RETURN projections");
    }

    // Regression: #13616
    @Test
    void aBarePatternBesideABooleanOneIsStillRefused() {
      assertThatThrownBy(
          () -> database.query("opencypher", HEAD + "RETURN [NOT (a)-[:R]-(b), (a)-[:R]-(b)] AS x").close()).isInstanceOf(
          CommandParsingException.class).hasMessageContaining("Pattern expressions are not allowed in RETURN projections");
    }

    // Regression: #13616
    @Test
    void aBarePatternInWithIsStillRefused() {
      for (final String expression : List.of("(a)-[:R]-(b)", "(a)-[:R]-(b) = true", "(a)-[:R]-(b) IS NULL",
          "coalesce((a)-[:R]-(b), false)"))
        assertThatThrownBy(
            () -> database.query("opencypher", HEAD + "WITH a, b, " + expression + " AS x RETURN x").close()).as(expression)
            .isInstanceOf(CommandParsingException.class)
            .hasMessageContaining("Pattern expressions are not allowed in WITH projections");
    }
  }

  /**
   * Regression tests for issue #9292: a {@code WHERE} pattern predicate accepted a node variable reused as a
   * relationship variable (and the reverse), while the neighbouring spelling {@code ()-[p]-()} was rejected.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class WherePatternPredicateVariableType extends TestHelper {

    @Override
    protected void beginTest() {
      database.command("opencypher", "CREATE (:N)-[:R]->(:N)");
    }

    // Regression: #9292
    @Test
    void nodeVariableReusedAsRelationshipInPredicateIsRejected() {
      assertRejected("MATCH (p)-[]-() WHERE (p)-[p]-() RETURN TRUE AS accepted");
    }

    // Regression: #9292
    @Test
    void nodeVariableReusedAsRelationshipInPredicateNotFirstIsRejected() {
      assertRejected("MATCH (p)-[]-() WHERE ()-[p]-() RETURN TRUE AS accepted");
    }

    // Regression: #9292
    @Test
    void relationshipVariableReusedAsNodeInPredicateIsRejected() {
      assertRejected("MATCH ()-[r]-() WHERE (r)-[]-() RETURN TRUE AS accepted");
    }

    // Regression: #9292
    @Test
    void relationshipVariableReusedAsEndNodeInPredicateIsRejected() {
      assertRejected("MATCH ()-[r]-() WHERE ()-[]-(r) RETURN TRUE AS accepted");
    }

    // Regression: #9292
    @Test
    void validPredicateStillWorks() {
      try (final ResultSet rs = database.query("opencypher", "MATCH (p)-[r]-() WHERE (p)-[r]-() RETURN TRUE AS accepted")) {
        int count = 0;
        while (rs.hasNext()) {
          assertThat((Boolean) rs.next().getProperty("accepted")).isTrue();
          count++;
        }
        assertThat(count).isEqualTo(2);
      }
    }

    // Regression: #9292
    @Test
    void patternComprehensionReusingNodeAsRelationshipIsRejected() {
      assertRejected("MATCH (p) RETURN [(p)-[p]-() | 1] AS x");
    }

    // Regression: #9292
    @Test
    void optionalMatchWherePredicateIsRejected() {
      assertRejected("MATCH (p) OPTIONAL MATCH (p)-[]-(q) WHERE (p)-[p]-() RETURN q");
    }

    // Regression: #9292
    @Test
    void withWhereAfterRenameIsRejected() {
      assertRejected("MATCH (p)-[]-() WITH p AS q WHERE (q)-[q]-() RETURN q");
    }

    // Regression: #9292
    @Test
    void validComprehensionAndRenameStillWork() {
      assertThat(count("MATCH (p)-[r]-() RETURN [(p)-[r]-() | 1] AS x")).isEqualTo(2);
      assertThat(count("MATCH (p)-[]-() WITH p AS q WHERE (q)-[]-() RETURN q")).isEqualTo(2);
      assertThat(count("MATCH (a) WHERE (a)-[]-() WITH a AS x MATCH ()-[a]-() RETURN a")).isEqualTo(4);
    }

    // Regression: #9292
    @Test
    void declaringPatternsAreStillSkipped() {
      assertThat(count("MATCH (a:N) OPTIONAL MATCH (a)-[r:R]->(b) RETURN r")).isEqualTo(2);
      assertThat(count("MATCH (a)-[r:R]->() WHERE (a)-[r]->() RETURN r")).isEqualTo(1);
    }

    // Regression: #9292
    @Test
    void variableLengthRelationshipVariableReusedAsNodeIsRejected() {
      assertRejected("MATCH ()-[r*1..2]-() WHERE (r)-[]-() RETURN r");
    }

    // Regression: #9292
    @Test
    void iteratorVariableShadowingOuterRelationshipIsNotRejected() {
      assertThatCode(() -> count("MATCH (p)-[r]->() WHERE size([r IN [p] WHERE (r)--()]) = 1 RETURN p")).doesNotThrowAnyException();
      assertThatCode(() -> count("MATCH (p)-[r]->() WHERE size([r IN [p] | size([(r)--() | 1])]) = 1 RETURN p")).doesNotThrowAnyException();
    }

    private int count(final String query) {
      int count = 0;
      try (final ResultSet rs = database.query("opencypher", query)) {
        while (rs.hasNext()) {
          rs.next();
          count++;
        }
      }
      return count;
    }

    private void assertRejected(final String query) {
      assertThatThrownBy(() -> {
        try (final ResultSet rs = database.query("opencypher", query)) {
          while (rs.hasNext())
            rs.next();
        }
      }).isInstanceOf(RuntimeException.class).hasMessageContaining("VariableTypeConflict");
    }
  }
}
