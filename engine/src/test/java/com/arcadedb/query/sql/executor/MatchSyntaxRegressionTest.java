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
package com.arcadedb.query.sql.executor;

import com.arcadedb.TestHelper;
import com.arcadedb.graph.Vertex;
import com.arcadedb.query.sql.antlr.SQLAntlrParser;
import com.arcadedb.query.sql.parser.BooleanExpression;
import com.arcadedb.query.sql.parser.MatchesCondition;
import com.arcadedb.query.sql.parser.SelectStatement;
import com.arcadedb.query.sql.parser.Statement;
import com.arcadedb.query.sql.parser.StatementCache;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Regression tests for the SQL MATCH syntax: anonymous and two-headed arrows in the top-level and nested path forms, and
 * a MATCHES condition whose sides name no alias.
 *
 * Each nested class holds the regression tests of one GitHub issue, with the description of the bug on the class and the issue number above each test.
 */
class MatchSyntaxRegressionTest {
  /**
   * Regression test for #11598: in SQL MATCH the anonymous arrow {@code --} is the hop in both directions, as the grammar and
   * {@code .both()} say, but it was executed as {@code .out()}: the AST builder read the MINUS token list of the rule, which is
   * never null, as the sign of a {@code -->} arrow.
   */
  @Nested
  class AnonymousBothArrow extends TestHelper {

    @Override
    protected void beginTest() {
      database.transaction(() -> database.command("opencypher", "CREATE (x:A {id: 1})-[:R]->(:A {id: 2}), (:A {id: 3})-[:S]->(x)"));
    }

    // Regression: #11598
    @Test
    void anonymousArrowsFollowTheirDirection() {
      assertThat(ids("MATCH {type: A, as: a, where: (id = 1)}--{as: b} RETURN b")).containsExactly(2, 3);
      assertThat(ids("MATCH {type: A, as: a, where: (id = 1)}.both(){as: b} RETURN b")).containsExactly(2, 3);
      assertThat(ids("MATCH {type: A, as: a, where: (id = 1)}-->{as: b} RETURN b")).containsExactly(2);
      assertThat(ids("MATCH {type: A, as: a, where: (id = 1)}<--{as: b} RETURN b")).containsExactly(3);
      assertThat(ids("MATCH {type: A, as: a, where: (id = 1)}-S-{as: b} RETURN b")).containsExactly(3);
      assertThat(ids("MATCH {type: A, as: a, where: (id = 1)}-R->{as: b} RETURN b")).containsExactly(2);
      assertThat(ids("MATCH {type: A, as: a, where: (id = 1)}<-S-{as: b} RETURN b")).containsExactly(3);
    }

    // Regression: #11598
    @Test
    void anonymousBothArrowWithWhile() {
      assertThat(ids("MATCH {type: A, as: a, where: (id = 1)}--{as: b, while: ($depth < 1)} RETURN b")).containsExactly(1, 2, 3);
    }

    // Regression: #11598
    /** The same list test sent the {@code methodName{...}} form of a nested path down the arrow branch, as an edge type. */
    @Test
    void nestedPathMethodNameWithoutParentheses() {
      assertThat(rows("MATCH {type: A, as: a, where: (id = 1)}.(out{where: (id = 2)}) RETURN a")).isEqualTo(1);
      assertThat(rows("MATCH {type: A, as: a, where: (id = 1)}.(in{where: (id = 3)}) RETURN a")).isEqualTo(1);
      assertThat(rows("MATCH {type: A, as: a, where: (id = 1)}.(both{where: (id = 2 OR id = 3)}) RETURN a")).isEqualTo(2);
      assertThat(rows("MATCH {type: A, as: a, where: (id = 1)}.(--{where: (id = 2 OR id = 3)}) RETURN a")).isEqualTo(2);
      assertThat(rows("MATCH {type: A, as: a, where: (id = 1)}.(-->{where: (id = 2 OR id = 3)}) RETURN a")).isEqualTo(1);
    }

    // Regression: #11598
    /** Typed and incoming arrows in the nested form must enter the arrow branch, not be read as a method named after the edge type. */
    @Test
    void nestedTypedArrows() {
      final String from = "MATCH {type: A, as: a, where: (id = 1)}.(";
      assertThat(rows(from + "-R->{as: b}) RETURN a")).isEqualTo(1);
      assertThat(rows(from + "-S->{as: b}) RETURN a")).isEqualTo(0);
      assertThat(rows(from + "-S-{as: b}) RETURN a")).isEqualTo(1);
      assertThat(rows(from + "-R-{as: b}) RETURN a")).isEqualTo(1);
      assertThat(rows(from + "<-S-{as: b}) RETURN a")).isEqualTo(1);
      assertThat(rows(from + "<-R-{as: b}) RETURN a")).isEqualTo(0);
      assertThat(rows(from + "<--{as: b}) RETURN a")).isEqualTo(1);
    }

    private long rows(final String match) {
      try (final ResultSet rs = database.query("sql", match)) {
        return rs.stream().count();
      }
    }

    private List<Integer> ids(final String match) {
      final List<Integer> out = new ArrayList<>();
      try (final ResultSet rs = database.query("sql", "SELECT b.id AS i FROM (" + match + ") ORDER BY i")) {
        while (rs.hasNext())
          out.add(rs.next().<Number>getProperty("i").intValue());
      }
      return out;
    }
  }

  /**
   * Regression test for #11780: the grammar accepts the typed arrow {@code <-E->} both at the top level of a MATCH path and inside
   * {@code .( )}, and the two AST visitors decided its direction differently: {@code both('E')} at the top level, {@code in('E')}
   * nested. Both now take one decision, a hop in either direction (as openCypher reads {@code <-[:E]->}). Also covers the EXPLAIN
   * rendering of a nested path step, which printed {@code {x}null{y}}.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class TwoHeadedArrow extends TestHelper {

    @Override
    protected void beginTest() {
      database.transaction(() -> database.command("opencypher",
          "CREATE (a:N {name: 'a'})-[:E]->(b:N {name: 'b'}), (c:N {name: 'c'})-[:E]->(b), (d:N {name: 'd'})-[:E]->(a)"));
    }

    // Regression: #11780
    @Test
    void twoHeadedArrowIsAHopInEitherDirectionAtTheTopLevelAndNested() {
      final String from = "MATCH {type: N, as: x, where: (name = 'a')}";
      assertThat(names(from + "<-E->{as: y} RETURN y.name AS n")).containsExactly("b", "d");
      assertThat(names(from + ".(<-E->){as: y} RETURN y.name AS n")).containsExactly("b", "d");

      // Every other typed spelling answers the same rows in both positions
      assertThat(names(from + "-E-{as: y} RETURN y.name AS n")).containsExactly("b", "d");
      assertThat(names(from + ".(-E-){as: y} RETURN y.name AS n")).containsExactly("b", "d");
      assertThat(names(from + "-E->{as: y} RETURN y.name AS n")).containsExactly("b");
      assertThat(names(from + ".(-E->){as: y} RETURN y.name AS n")).containsExactly("b");
      assertThat(names(from + "<-E-{as: y} RETURN y.name AS n")).containsExactly("d");
      assertThat(names(from + ".(<-E-){as: y} RETURN y.name AS n")).containsExactly("d");
    }

    // Regression: #11780
    @Test
    void bothPositionsParseToTheSameStep() {
      assertThat(parse("MATCH {type: N, as: x}<-E->{as: y} RETURN y")).isEqualTo("MATCH {type: N, as: x}.both('E'){as: y} RETURN y");
      assertThat(parse("MATCH {type: N, as: x}.(<-E->){as: y} RETURN y")).isEqualTo("MATCH {type: N, as: x}.(both('E')){as: y} RETURN y");
    }

    // Regression: #11780
    @Test
    void explainRendersTheNestedPathStep() {
      try (final ResultSet rs = database.query("sql", "EXPLAIN MATCH {type: N, as: x, where: (name = 'a')}.(<-E->){as: y} RETURN y")) {
        final String plan = rs.next().getProperty("executionPlanAsString");
        assertThat(plan).doesNotContain("null{y}");
        assertThat(plan).contains("{x}.(both('E')){y}");
      }
    }

    private String parse(final String sql) {
      final Statement statement = new StatementCache(database, 10).get(sql);
      return statement.toString();
    }

    private List<String> names(final String match) {
      final List<String> out = new ArrayList<>();
      try (final ResultSet rs = database.query("sql", "SELECT n FROM (" + match + ") ORDER BY n")) {
        while (rs.hasNext())
          out.add(rs.next().getProperty("n"));
      }
      return out;
    }
  }

  /**
   * Issue #11879: a MATCH whose {@code where:} has a MATCHES with a side that names no pattern alias threw a NullPointerException
   * while planning. {@code getMatchPatternInvolvedAliases()} answers null for an expression that involves no alias, and
   * {@code MatchesCondition} copied both sides' answers without a null check.
   */
  @Nested
  class MatchesConditionAliases extends TestHelper {

    @Override
    protected void beginTest() {
      database.transaction(() -> {
        database.command("sql", "CREATE VERTEX TYPE V");
        database.command("sql", "CREATE EDGE TYPE E");
        final Vertex abc = database.newVertex("V").set("name", "abc", "l", List.of(1, 2)).save();
        final Vertex abcd = database.newVertex("V").set("name", "abcd", "l", List.of(3)).save();
        final Vertex xyz = database.newVertex("V").set("name", "xyz", "l", List.of(3)).save();
        abc.newEdge("E", abcd);
        abc.newEdge("E", xyz);
      });
    }

    // Regression: #11879
    @Test
    void aMatchesWhoseRightSideNamesNoAliasPlansAndFilters() {
      assertThat(names("MATCH {type: V, as: a, where: (name MATCHES 'a' + '.*')} RETURN a.name AS name"))
          .containsExactlyInAnyOrder("abc", "abcd");
      // the expression of the issue: an operand that is not a string, so no row matches, as in the SELECT
      assertThat(names("MATCH {type: V, as: a, where: (l[-1] MATCHES -1 | 'x')} RETURN a.name AS name")).isEmpty();
      assertThat(names("SELECT name FROM V WHERE l[-1] MATCHES -1 | 'x'")).isEmpty();
    }

    // Regression: #11879
    @Test
    void aMatchesWhoseLeftSideNamesNoAliasPlansAndFilters() {
      assertThat(names("MATCH {type: V, as: a, where: ('ab' + 'c' MATCHES 'a.*' AND name = 'abc')} RETURN a.name AS name"))
          .containsExactly("abc");
    }

    // Regression: #11879
    @Test
    void aMatchesThatReadsAnAliasThroughMatchedStillOrdersThePlan() {
      // b is filtered by the name of a, so the planner must still see the dependency when only the right side names the alias
      assertThat(names("MATCH {type: V, as: a, where: (name = 'abc')}.out('E'){as: b, where: (name MATCHES $matched.a.name + '.*')} "
          + "RETURN b.name AS name")).containsExactly("abcd");
    }

    // Regression: #11879
    /** The contract of {@code Expression.getMatchPatternInvolvedAliases()}: null when nothing is named, as every other condition. */
    @Test
    void aMatchesNamingNoAliasAnswersNull() {
      assertThat(matchesCondition("name MATCHES 'a' + '.*'").getMatchPatternInvolvedAliases()).isNull();
      assertThat(matchesCondition("'ab' + 'c' MATCHES 'a.*'").getMatchPatternInvolvedAliases()).isNull();
      assertThat(matchesCondition("name MATCHES 'a.*'").getMatchPatternInvolvedAliases()).isNull();
      assertThat(matchesCondition("name MATCHES :regex").getMatchPatternInvolvedAliases()).isNull();
    }

    // Regression: #11879
    @Test
    void aMatchesNamingAnAliasOnEitherSideAnswersIt() {
      assertThat(matchesCondition("name MATCHES $matched.a.name + '.*'").getMatchPatternInvolvedAliases()).containsExactly("a");
      assertThat(matchesCondition("$matched.a.name + 'c' MATCHES 'a.*'").getMatchPatternInvolvedAliases()).containsExactly("a");
      assertThat(matchesCondition("$matched.a.name + 'c' MATCHES $matched.b.name + '.*'").getMatchPatternInvolvedAliases())
          .containsExactlyInAnyOrder("a", "b");
    }

    private MatchesCondition matchesCondition(final String condition) {
      final SelectStatement statement = (SelectStatement) new SQLAntlrParser(null).parse("SELECT FROM V WHERE " + condition);
      final BooleanExpression term = statement.getWhereClause().flatten().getFirst().getSubBlocks().getFirst();
      assertThat(term).isInstanceOf(MatchesCondition.class);
      return (MatchesCondition) term;
    }

    private Set<String> names(final String query) {
      final Set<String> names = new HashSet<>();
      try (final ResultSet rs = database.query("sql", query)) {
        while (rs.hasNext())
          names.add(rs.next().getProperty("name"));
      }
      return names;
    }
  }
}
