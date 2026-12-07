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
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.InstanceOfAssertFactories.LIST;

/**
 * Regression tests for label expressions: {@code !}, {@code %} and mixed {@code &}/{@code |} on node patterns, relationship
 * patterns, WHERE predicates and variable-length relationships ({@code [:!R*1..3]}, {@code shortestPath}), checked against the
 * rows Neo4j returns for the same fixture.
 */
class CypherLabelExpressionRegressionTest extends TestHelper {
  /*
   * Regression test for issue #8992: the label expression operators {@code !} and {@code %}, and a mix of {@code &}
   * and {@code |}, were parsed and then dropped, because the pattern and the {@code WHERE} predicate only received the
   * label names and a flag saying whether {@code |} was written. {@code (n:!A)} returned the {@code A} nodes and
   * {@code [r:!R]} the {@code R} relationships.
   * <p>
   * The expected rows are the ones Neo4j 2026.08.1 returns for the same fixture, as quoted in the issue.
   */
  /** The fixture of the #8992 and #9117 tests: {@code (1:A)-[:R]->(2:B)}, {@code (1)-[:S]->(3:A:B)}, {@code (2)-[:T]->(4)}, {@code (3)-[:R]->(5:C)}. */
  @Override
  protected void beginTest() {
    database.transaction(() -> database.command("opencypher", """
        CREATE (a:A {id: 1}), (b:B {id: 2}), (c:A:B {id: 3}), (d {id: 4}), (e:C {id: 5}),
               (a)-[:R]->(b), (a)-[:S]->(c), (b)-[:T]->(d), (c)-[:R]->(e)"""));
  }

  // ---- the ten queries of the issue ---------------------------------------------------------------------------

  // Regression: #8992
  @Test
  void negatedLabelOnTheNodePattern() {
    assertThat(column("MATCH (n:!A) RETURN n.id AS id ORDER BY id", "id")).containsExactly(2, 4, 5);
  }

  // Regression: #8992
  @Test
  void negatedLabelInWhere() {
    assertThat(column("MATCH (n) WHERE n:!A RETURN n.id AS id ORDER BY id", "id")).containsExactly(2, 4, 5);
  }

  // Regression: #8992
  @Test
  void wildcardSkipsTheUnlabelledNode() {
    assertThat(column("MATCH (n:%) RETURN n.id AS id ORDER BY id", "id")).containsExactly(1, 2, 3, 5);
  }

  // Regression: #8992
  @Test
  void negatedWildcardIsOnlyTheUnlabelledNode() {
    assertThat(column("MATCH (n:!%) RETURN n.id AS id ORDER BY id", "id")).containsExactly(4);
  }

  // Regression: #8992
  @Test
  void conjunctionWithANegation() {
    assertThat(column("MATCH (n:A&!B) RETURN n.id AS id ORDER BY id", "id")).containsExactly(1);
  }

  // Regression: #8992
  @Test
  void parenthesizedDisjunctionAndANegation() {
    assertThat(column("MATCH (n:(A|C)&!B) RETURN n.id AS id ORDER BY id", "id")).containsExactly(1, 5);
  }

  // Regression: #8992
  @Test
  void disjunctionWithANegation() {
    assertThat(column("MATCH (n:A|!B) RETURN n.id AS id ORDER BY id", "id")).containsExactly(1, 3, 4, 5);
  }

  // Regression: #8992
  @Test
  void negatedRelationshipType() {
    assertThat(column("MATCH ()-[r:!R]->() RETURN type(r) AS t ORDER BY t", "t")).containsExactly("S", "T");
  }

  // Regression: #8992
  @Test
  void negatedRelationshipTypeInWhere() {
    assertThat(column("MATCH ()-[r]->() WHERE r:!R RETURN type(r) AS t ORDER BY t", "t")).containsExactly("S", "T");
  }

  // Regression: #8992
  @Test
  void conjunctionOfNegatedRelationshipTypes() {
    assertThat(column("MATCH ()-[r:!R&!S]->() RETURN type(r) AS t ORDER BY t", "t")).containsExactly("T");
  }

  // ---- the same operators in the other positions a label expression can take -----------------------------------

  // Regression: #8992
  @Test
  void mixedConjunctionAndDisjunctionWithoutNegation() {
    assertThat(column("MATCH (n:(A|C)&B) RETURN n.id AS id ORDER BY id", "id")).containsExactly(3);
    // & binds tighter than |: (A&B)|C
    assertThat(column("MATCH (n:A&B|C) RETURN n.id AS id ORDER BY id", "id")).containsExactly(3, 5);
  }

  // Regression: #8992
  @Test
  void conjunctionOfRelationshipTypesMatchesNothing() {
    // A relationship has exactly one type: R&S used to be read as R|S and returned both.
    assertThat(column("MATCH ()-[r:R&S]->() RETURN type(r) AS t", "t")).isEmpty();
    assertThat(column("MATCH ()-[r:R&!S]->() RETURN type(r) AS t", "t")).containsExactly("R", "R");
    assertThat(column("MATCH ()-[r:R|S]->() RETURN type(r) AS t ORDER BY t", "t")).containsExactly("R", "R", "S");
  }

  // Regression: #8992
  @Test
  void isSpellingOfTheNegation() {
    assertThat(column("MATCH (n IS !A) RETURN n.id AS id ORDER BY id", "id")).containsExactly(2, 4, 5);
  }

  // Regression: #8992
  @Test
  void wildcardInWhereOnNodesAndRelationships() {
    assertThat(column("MATCH (n) WHERE n:% RETURN n.id AS id ORDER BY id", "id")).containsExactly(1, 2, 3, 5);
    assertThat(column("MATCH (n) WHERE NOT n:!A RETURN n.id AS id ORDER BY id", "id")).containsExactly(1, 3);
    assertThat(column("MATCH ()-[r]->() WHERE r:% RETURN type(r) AS t ORDER BY t", "t")).containsExactly("R", "R", "S", "T");
    assertThat(column("MATCH ()-[r]->() WHERE r:!% RETURN type(r) AS t", "t")).isEmpty();
  }

  // Regression: #8992
  @Test
  void labelExpressionAsAProjectedValue() {
    assertThat(column("MATCH (n {id: 1}) RETURN n:!A AS x", "x")).containsExactly(false);
    assertThat(column("MATCH (n {id: 4}) RETURN n:!% AS x", "x")).containsExactly(true);
    assertThat(column("MATCH (n {id: 3}) RETURN n:(A|C)&!B AS x", "x")).containsExactly(false);
    assertThat(column("MATCH ()-[r:T]->() RETURN r:!R&!S AS x", "x")).containsExactly(true);
  }

  // Regression: #8992
  @Test
  void negationOnAnAnonymousExpandedNode() {
    assertThat(column("MATCH (a:A)-->(:!B) RETURN a.id AS id ORDER BY id", "id")).containsExactly(3);
  }

  // Regression: #8992
  @Test
  void negationOnAnAnonymousRelationship() {
    assertThat(column("MATCH (a)-[:!R]->(b) RETURN a.id AS id ORDER BY id", "id")).containsExactly(1, 2);
  }

  // Regression: #8992
  @Test
  void negationOnTheEndpointOfANamedHop() {
    assertThat(column("MATCH (a)-[r:R]->(b:!B) RETURN a.id AS id ORDER BY id", "id")).containsExactly(3);
  }

  // Regression: #8992
  @Test
  void negationInsideAPatternPredicate() {
    assertThat(column("MATCH (n) WHERE (n)-->(:!B) RETURN n.id AS id ORDER BY id", "id")).containsExactly(2, 3);
    assertThat(column("MATCH (n) WHERE exists((n)-[:!R]->()) RETURN n.id AS id ORDER BY id", "id")).containsExactly(1, 2);
  }

  // Regression: #8992
  @Test
  void negationInsideAPatternComprehension() {
    assertThat(column("MATCH (n {id: 1}) RETURN [(n)-[r:!R]->(m) | m.id] AS ids", "ids")).containsExactly(List.of(3));
    assertThat(column("MATCH (n {id: 1}) RETURN [(n)-[:!S]->(m:%) | m.id] AS ids", "ids")).containsExactly(List.of(2));
    assertThat(column("MATCH (n {id: 1}) RETURN [(n)-->(:!B) | 1] AS ids", "ids")).containsExactly(List.of());
  }

  // Regression: #8992
  @Test
  void negationInsideAnExistsSubquery() {
    assertThat(column("MATCH (n) WHERE EXISTS { (n)-[:!R]->(:!A) } RETURN n.id AS id ORDER BY id", "id")).containsExactly(2);
  }

  // Regression: #8992
  @Test
  void returnStarDoesNotExposeTheVariableAnAnonymousElementWasGiven() {
    try (final ResultSet rs = database.query("opencypher", "MATCH (:!A)-[r:T]->(:!%) RETURN *")) {
      final List<Result> rows = rs.stream().toList();
      assertThat(rows).hasSize(1);
      assertThat(rows.getFirst().getPropertyNames()).containsExactly("r");
    }
  }

  // Regression: #8992
  @Test
  void withStarDoesNotExposeTheVariableEither() {
    try (final ResultSet rs = database.query("opencypher", "MATCH (:!A)-[r:T]->(:!%) WITH * RETURN *")) {
      final List<Result> rows = rs.stream().toList();
      assertThat(rows).hasSize(1);
      assertThat(rows.getFirst().getPropertyNames()).containsExactly("r");
    }
  }

  // Regression: #8992
  @Test
  void labelExpressionOnAShortestPathEndpoint() {
    assertThat(column("MATCH p = shortestPath((a:!A {id: 2})-[*]-(b:C|!% {id: 5})) RETURN length(p) AS l", "l"))
        .containsExactly(3L);
    assertThat(column("MATCH p = shortestPath((a:!B {id: 2})-[*]-(b {id: 5})) RETURN length(p) AS l", "l")).isEmpty();
  }

  // Regression: #8992
  @Test
  void optionalMatchKeepsTheRowWhenTheNegationExcludesEveryCandidate() {
    assertThat(column("MATCH (n {id: 2}) OPTIONAL MATCH (n)-->(m:!%&!A) RETURN m.id AS id", "id")).containsExactly(4);
    final List<Object> ids = column("MATCH (n {id: 2}) OPTIONAL MATCH (n)-->(m:%) RETURN m.id AS id", "id");
    assertThat(ids).hasSize(1);
    assertThat(ids.getFirst()).isNull();
  }

  // Regression: #8992
  @Test
  void countsAreNotPushedDownPastTheNegation() {
    // count() over a bare label pattern takes a push-down that reads type counters; the predicate must stop it.
    assertThat(column("MATCH (n:!A) RETURN count(n) AS c", "c")).containsExactly(3L);
    assertThat(column("MATCH (:!A) RETURN count(*) AS c", "c")).containsExactly(3L);
    assertThat(column("MATCH (n:%) RETURN count(*) AS c", "c")).containsExactly(4L);
    assertThat(column("MATCH ()-[r:!R]->() RETURN count(r) AS c", "c")).containsExactly(2L);
    assertThat(column("MATCH ()-[:!R]->() RETURN count(*) AS c", "c")).containsExactly(2L);
    assertThat(column("MATCH (:A)-[:!R]->() RETURN count(*) AS c", "c")).containsExactly(1L);
    // A positive label stays on the pattern for the scan, which makes a type-counter push-down tempting.
    assertThat(column("MATCH (n:A&!B) RETURN count(n) AS c", "c")).containsExactly(1L);
    assertThat(column("MATCH (:A&!B) RETURN count(*) AS c", "c")).containsExactly(1L);
    assertThat(column("MATCH (:A&!B)-[:R]->() RETURN count(*) AS c", "c")).containsExactly(1L);
  }

  // Regression: #8992
  @Test
  void negationInsideAQuantifiedPathPattern() {
    assertThat(column("MATCH (a)((x)-[:!R]->(y:!A)){1,2}(b) RETURN a.id AS id ORDER BY id", "id")).containsExactly(2);
    assertThat(column("MATCH (a)((x)-[:!R]->(y)){1,2}(b) RETURN a.id AS id ORDER BY id", "id")).containsExactly(1, 2);
  }

  // Regression: #8992
  @Test
  void variableLengthRelationshipEvaluatesTheExpressionOnEveryHop() {
    // Refused at parse time until #9117; the #9117 tests of this class cover every entry point.
    assertThat(column("MATCH (a {id: 1})-[:!R*1..2]->(b) RETURN b.id AS id", "id")).containsExactly(3);
    assertThat(column("MATCH (a {id: 1})-[r:R&S*1..3]->(b) RETURN b.id AS id", "id")).isEmpty();
    assertThat(column("MATCH p = shortestPath((a {id: 1})-[:!R*]-(b {id: 4})) RETURN p", "p")).isEmpty();
  }

  // Regression: #8992
  @Test
  void variableLengthRelationshipStillAcceptsAPlainTypeDisjunction() {
    // The forms the expansion has always handled on its type list alone.
    assertThat(column("MATCH (a {id: 1})-[:S|R*1..2]->(b) RETURN b.id AS id ORDER BY id", "id")).containsExactly(2, 3, 5);
    assertThat(column("MATCH (a {id: 1})-[:R*1..2]->(b) RETURN b.id AS id ORDER BY id", "id")).containsExactly(2);
  }

  // Regression: #8992
  @Test
  void subtypesFollowTheSameRuleAsThePlainPattern() {
    // A label or a relationship type also matches its subtypes in a plain pattern; the expression must agree.
    database.getSchema().createVertexType("A2").addSuperType("A");
    database.getSchema().createEdgeType("R2").addSuperType("R");
    database.transaction(() -> database.command("opencypher", "CREATE (:A2 {id: 6})-[:R2]->(:C {id: 7})"));

    assertThat(column("MATCH (n:A) RETURN n.id AS id ORDER BY id", "id")).containsExactly(1, 3, 6);
    assertThat(column("MATCH (n:A&!B) RETURN n.id AS id ORDER BY id", "id")).containsExactly(1, 6);
    assertThat(column("MATCH (n:!A) RETURN n.id AS id ORDER BY id", "id")).containsExactly(2, 4, 5, 7);
    assertThat(column("MATCH (n) WHERE n:!A RETURN n.id AS id ORDER BY id", "id")).containsExactly(2, 4, 5, 7);

    assertThat(column("MATCH ()-[r:R]->() RETURN type(r) AS t ORDER BY t", "t")).containsExactly("R", "R", "R2");
    assertThat(column("MATCH ()-[r:R&!S]->() RETURN type(r) AS t ORDER BY t", "t")).containsExactly("R", "R", "R2");
    assertThat(column("MATCH ()-[r:!R]->() RETURN type(r) AS t ORDER BY t", "t")).containsExactly("S", "T");
    assertThat(column("MATCH ()-[r]->() WHERE r:!R RETURN type(r) AS t ORDER BY t", "t")).containsExactly("S", "T");
  }

  // Regression: #8992
  @Test
  void precedenceParityAndQuotedNames() {
    assertThat(column("MATCH (n:!!A) RETURN n.id AS id ORDER BY id", "id")).containsExactly(1, 3);
    // & binds tighter than |: A|(B&C)
    assertThat(column("MATCH (n:A|B&C) RETURN n.id AS id ORDER BY id", "id")).containsExactly(1, 3);
    assertThat(column("MATCH (n:((A))&!(B|C)) RETURN n.id AS id ORDER BY id", "id")).containsExactly(1);

    database.transaction(() -> database.command("opencypher", "CREATE (:`Event Message` {id: 8})"));
    assertThat(column("MATCH (n:`Event Message`|!%) RETURN n.id AS id ORDER BY id", "id")).containsExactly(4, 8);
    assertThat(column("MATCH (n) WHERE n:!`Event Message`&!A&!B&!C RETURN n.id AS id", "id")).containsExactly(4);
  }

  // Regression: #8992
  /** A dynamic label under the new operators is evaluated per row, and answers what the same static label does (issue #12339). */
  @Test
  void dynamicLabelCombinesWithTheNewOperators() {
    for (final String[] pair : new String[][] { { "!A", "!$('A')" }, { "A&!B", "$('A')&!$('B')" }, { "(A|B)&!C", "($('A')|B)&!$('C')" },
        { "%&!A", "%&!$(['A'])" } }) {
      final List<Object> expected = column("MATCH (n:" + pair[0] + ") RETURN n.id AS id ORDER BY id", "id");
      assertThat(column("MATCH (n:" + pair[1] + ") RETURN n.id AS id ORDER BY id", "id")).as(pair[1]).isEqualTo(expected);
      assertThat(column("MATCH (n) WHERE n:" + pair[1] + " RETURN n.id AS id ORDER BY id", "id")).as(pair[1]).isEqualTo(expected);
    }
  }

  // ---- writes cannot act on an expression that only a read can answer --------------------------------------------

  // Regression: #8992
  @Test
  void createRefusesANegatedLabel() {
    assertThatThrownBy(() -> database.transaction(() -> database.command("opencypher", "CREATE (n:!A)")))
        .isInstanceOf(CommandParsingException.class).hasMessageContaining("CREATE");
    assertThatThrownBy(() -> database.transaction(() -> database.command("opencypher", "CREATE (:A)-[:!R]->(:B)")))
        .isInstanceOf(CommandParsingException.class).hasMessageContaining("CREATE");
    // A conjunction of relationship types cannot be created either: a relationship has exactly one type.
    assertThatThrownBy(() -> database.transaction(() -> database.command("opencypher", "CREATE (:A)-[:R&S]->(:B)")))
        .isInstanceOf(CommandParsingException.class).hasMessageContaining("CREATE");
  }

  // Regression: #8992
  @Test
  void writesNestedInForeachAndCallRefuseToo() {
    assertThatThrownBy(() -> database.transaction(() -> database.command("opencypher", "FOREACH (x IN [1] | CREATE (:!A))")))
        .isInstanceOf(CommandParsingException.class).hasMessageContaining("CREATE");
    assertThatThrownBy(() -> database.transaction(() -> database.command("opencypher", "CALL { CREATE (:!A) } RETURN 1 AS x")))
        .isInstanceOf(CommandParsingException.class).hasMessageContaining("CREATE");
    assertThatThrownBy(() -> database.transaction(() -> database.command("opencypher", "FOREACH (x IN [1] | MERGE (:A|!B))")))
        .isInstanceOf(CommandParsingException.class).hasMessageContaining("MERGE");
  }

  // Regression: #8992
  @Test
  void mergeRefusesTheWildcard() {
    assertThatThrownBy(() -> database.transaction(() -> database.command("opencypher", "MERGE (n:%)")))
        .isInstanceOf(CommandParsingException.class).hasMessageContaining("MERGE");
  }

  // Regression: #8992
  @Test
  void conjunctionIsPrintedAsConjunctionInExplain() {
    try (final ResultSet rs = database.query("opencypher", "EXPLAIN MATCH (n:A:B) RETURN n")) {
      final String plan = rs.getExecutionPlan().orElseThrow().prettyPrint(0, 2);
      assertThat(plan).contains("MATCH NODE (n:A:B)").doesNotContain("(n:A|B)");
    }
    assertThat(column("MATCH (n:A:B) RETURN n.id AS id", "id")).containsExactly(3);
  }

  private List<Object> column(final String query, final String column) {
    final List<Object> out = new ArrayList<>();
    try (final ResultSet rs = database.query("opencypher", query, Map.of())) {
      rs.stream().forEach(r -> out.add(r.getProperty(column)));
    }
    return out;
  }

  /*
   * Regression test for issue #9117: a label expression with {@code !}, {@code %} or a mix of {@code &} and {@code |}
   * on a variable-length relationship ({@code [:!R*1..3]}, {@code shortestPath((a)-[:!R*]-(b))}) was refused at parse
   * time. It is now evaluated against every relationship of the path, as Neo4j does.
   * <p>
   * Fixture: {@code (1:A)-[:R]->(2:B)}, {@code (1)-[:S]->(3:A:B)}, {@code (2)-[:T]->(4)}, {@code (3)-[:R]->(5:C)}.
   */
  // ---- the three queries of the issue --------------------------------------------------------------------------

  // Regression: #9117
  @Test
  void negatedTypeOnAVariableLengthRelationship() {
    // Every hop must not be R: from 1 only the S hop qualifies, and 3-[:R]->5 stops the walk there.
    assertThat(column("MATCH (a {id: 1})-[:!R*1..3]->(b) RETURN b.id AS id ORDER BY id", "id")).containsExactly(3);
    assertThat(pairs("MATCH (a)-[:!R*1..3]->(b) RETURN a.id AS a, b.id AS b ORDER BY a, b")).containsExactly("1-3", "2-4");
  }

  // Regression: #9117
  @Test
  void negatedTypeInsideShortestPath() {
    // Without R the only route from 1 to 4 (1-R-2-T-4) is cut, so there is no path at all.
    assertThat(column("MATCH p = shortestPath((a {id: 1})-[:!R*]-(b {id: 4})) RETURN length(p) AS l", "l")).isEmpty();
    // Without S the route over R and T stays.
    assertThat(column("MATCH p = shortestPath((a {id: 1})-[:!S*]-(b {id: 4})) RETURN length(p) AS l", "l"))
        .containsExactly(2L);
    // Every hop is checked, not only the first one: 1-S-3-R-5 is the only route from 1 to 5.
    assertThat(column("MATCH p = shortestPath((a {id: 1})-[:!R*]-(b {id: 5})) RETURN length(p) AS l", "l")).isEmpty();
    assertThat(column("MATCH p = shortestPath((a {id: 1})-[:!T*]-(b {id: 5})) RETURN length(p) AS l", "l"))
        .containsExactly(2L);
  }

  // Regression: #9117
  @Test
  void mixedConjunctionAndDisjunctionWithANegation() {
    // (R|S)&!T: 1-R->2, 1-S->3, 1-S->3-R->5, never 2-T->4.
    assertThat(column("MATCH (a {id: 1})-[:(R|S)&!T*]->(b) RETURN b.id AS id ORDER BY id", "id")).containsExactly(2, 3, 5);
  }

  // ---- the other operators and the other places a variable-length relationship can appear ----------------------

  // Regression: #9117
  @Test
  void wildcardMatchesEveryTypeAndItsNegationNone() {
    assertThat(column("MATCH (a {id: 1})-[:%*1..3]->(b) RETURN b.id AS id ORDER BY id", "id")).containsExactly(2, 3, 4, 5);
    assertThat(column("MATCH (a {id: 1})-[:!%*1..3]->(b) RETURN b.id AS id", "id")).isEmpty();
    // The zero-length path walks no relationship, so the expression has nothing to refuse.
    assertThat(column("MATCH (a {id: 1})-[:!%*0..3]->(b) RETURN b.id AS id", "id")).containsExactly(1);
  }

  // Regression: #9117
  @Test
  void conjunctionOfTypesMatchesNoHop() {
    // A relationship has exactly one type, so R&S can be no hop at all.
    assertThat(column("MATCH (a {id: 1})-[:R&S*1..3]->(b) RETURN b.id AS id", "id")).isEmpty();
    assertThat(column("MATCH (a {id: 1})-[:R&!S*1..3]->(b) RETURN b.id AS id", "id")).containsExactly(2);
  }

  // Regression: #9117
  @Test
  void undirectedAndReversedExpansionCheckEveryHop() {
    // 4-T-2 qualifies, 2-R-1 does not, so the walk from 4 stops at 2.
    assertThat(column("MATCH (a {id: 4})-[:!R*1..3]-(b) RETURN b.id AS id", "id")).containsExactly(2);
    // Walking incoming edges from 5: 5<-R-3 qualifies, 3<-S-1 does not, so the walk stops at 3.
    assertThat(column("MATCH (a {id: 5})<-[:!S*1..3]-(b) RETURN b.id AS id", "id")).containsExactly(3);
  }

  // Regression: #9117
  @Test
  void unboundedExpansionOverACycleStillTerminatesOnRelationshipUniqueness() {
    // Closes the cycle 1-R->2-T->4-S->1.
    database.transaction(() -> database.command("opencypher", "MATCH (a {id: 4}), (b {id: 1}) CREATE (a)-[:S]->(b)"));

    // From 2 without R: 2-T->4-S->1-S->3, and 3-R->5 is cut. Back at 1 the R hop to 2 is refused by the expression.
    assertThat(column("MATCH (a {id: 2})-[:!R*]->(b) RETURN b.id AS id ORDER BY id", "id")).containsExactly(1, 3, 4);
    // From 1 without S: 1-R->2-T->4, and 4-S->1 is cut.
    assertThat(column("MATCH (a {id: 1})-[:!S*]->(b) RETURN b.id AS id ORDER BY id", "id")).containsExactly(2, 4);
    // The wildcard admits every hop, so only relationship uniqueness ends the walk around the cycle:
    // 1-2, 1-2-4, 1-2-4-1, 1-2-4-1-3, 1-2-4-1-3-5, 1-3, 1-3-5.
    assertThat(column("MATCH (a {id: 1})-[:%*]->(b) RETURN count(*) AS c", "c")).containsExactly(7L);
  }

  // Regression: #9117
  @Test
  void namedVariableBindsTheListOfMatchingRelationships() {
    assertThat(column("MATCH (a {id: 1})-[r:!T*2]->(b) RETURN [x IN r | type(x)] AS t", "t"))
        .containsExactly(List.of("S", "R"));
  }

  // Regression: #9117
  @Test
  void combinesWithAnInlineWhere() {
    assertThat(column("MATCH (a {id: 1})-[r:!T* WHERE type(r) <> 'S']->(b) RETURN b.id AS id ORDER BY id", "id"))
        .containsExactly(2);
  }

  // Regression: #9117
  @Test
  void labelledEndpointsTakeTheSamePath() {
    // Labels on both ends make the pattern eligible for the cost-based optimizer's variable-length expansion.
    try (final ResultSet rs = database.query("opencypher", "EXPLAIN MATCH (a:A)-[:!R*1..3]->(b:B) RETURN a.id, b.id")) {
      assertThat(rs.getExecutionPlan().orElseThrow().prettyPrint(0, 2)).contains("VarLengthExpand");
    }
    assertThat(column("MATCH (a:A)-[:!R*1..3]->(b:B) RETURN a.id + '-' + b.id AS p ORDER BY p", "p")).containsExactly("1-3");
    assertThat(column("MATCH (a:A)-[:!R*1..3]->(b:B) RETURN count(*) AS c", "c")).containsExactly(1L);
  }

  // Regression: #9117
  @Test
  void countIsNotPushedDownPastTheExpression() {
    assertThat(column("MATCH ()-[:!R*1..3]->() RETURN count(*) AS c", "c")).containsExactly(2L);
    assertThat(column("MATCH ()-[:%*1..3]->() RETURN count(*) AS c", "c")).containsExactly(6L);
  }

  // Regression: #9117
  @Test
  void allShortestPathsChecksEveryHop() {
    assertThat(column("MATCH p = allShortestPaths((a {id: 1})-[:!R*]-(b {id: 4})) RETURN length(p) AS l", "l")).isEmpty();
    assertThat(column("MATCH p = allShortestPaths((a {id: 1})-[:!S*]-(b {id: 4})) RETURN length(p) AS l", "l"))
        .containsExactly(2L);
  }

  // Regression: #9117
  @Test
  void allShortestPathsKeepsEveryEqualLengthRouteThatQualifies() {
    // A second two-hop route from 1 to 4, over U: 1-U->6-U->4 next to 1-R->2-T->4.
    database.transaction(() -> database.command("opencypher",
        "MATCH (a {id: 1}), (d {id: 4}) CREATE (a)-[:U]->(:X {id: 6})-[:U]->(d)"));

    assertThat(column("MATCH p = allShortestPaths((a {id: 1})-[:!S*..3]-(b {id: 4})) "
        + "RETURN reduce(s = '', n IN nodes(p) | s + n.id) AS route ORDER BY route", "route"))
        .containsExactly("124", "164");
    assertThat(column("MATCH p = allShortestPaths((a {id: 1})-[:!R*..3]-(b {id: 4})) "
        + "RETURN reduce(s = '', n IN nodes(p) | s + n.id) AS route", "route"))
        .containsExactly("164");
    assertThat(column("MATCH p = allShortestPaths((a {id: 1})-[:!U&!T*..3]-(b {id: 4})) RETURN p", "p")).isEmpty();
  }

  // Regression: #9117
  @Test
  void combinesWithAnInlinePropertyMap() {
    database.transaction(() -> database.command("opencypher",
        "MATCH (a)-[r]->(b) WHERE type(r) = 'S' OR (type(r) = 'R' AND a.id = 3) SET r.w = 1"));

    // Both the expression and the property map are checked on every hop. w = 1 is on 1-S->3 and 3-R->5 only.
    // !T: 1-S->3-R->5 carries w on both hops; 1-R->2 has no w.
    assertThat(column("MATCH (a {id: 1})-[:!T*1..3 {w: 1}]->(b) RETURN b.id AS id ORDER BY id", "id")).containsExactly(3, 5);
    // !S: the only hop out of 1 the expression admits is 1-R->2, which has no w.
    assertThat(column("MATCH (a {id: 1})-[:!S*1..3 {w: 1}]->(b) RETURN b.id AS id", "id")).isEmpty();
    // !S from 3: 3-R->5 passes both checks.
    assertThat(column("MATCH (a {id: 3})-[:!S*1..3 {w: 1}]->(b) RETURN b.id AS id", "id")).containsExactly(5);
    // The same map with a parameter value.
    final List<Object> viaParameter = new ArrayList<>();
    try (final ResultSet rs = database.query("opencypher", "MATCH (a {id: 1})-[:!T*1..3 {w: $w}]->(b) RETURN b.id AS id ORDER BY id",
        Map.of("w", 1))) {
      rs.stream().forEach(r -> viaParameter.add(r.getProperty("id")));
    }
    assertThat(viaParameter).containsExactly(3, 5);
  }

  // Regression: #9117
  @Test
  void shortestPathAsAnExpression() {
    assertThat(column("MATCH (a {id: 1}), (b {id: 4}) RETURN shortestPath((a)-[:!R*]-(b)) AS p", "p")).containsExactly((Object) null);
    final List<Object> paths = column("MATCH (a {id: 1}), (b {id: 4}) RETURN length(shortestPath((a)-[:!S*]-(b))) AS l", "l");
    assertThat(paths).containsExactly(2L);
  }

  // Regression: #9117
  @Test
  void insideAPatternPredicateAndExists() {
    assertThat(column("MATCH (n) WHERE (n)-[:!R*1..3]->({id: 4}) RETURN n.id AS id ORDER BY id", "id")).containsExactly(2);
    assertThat(column("MATCH (n) WHERE exists((n)-[:!S*2]->()) RETURN n.id AS id ORDER BY id", "id")).containsExactly(1);
    assertThat(column("MATCH (n) WHERE EXISTS { (n)-[:!T*2]->(:C) } RETURN n.id AS id", "id")).containsExactly(1);
  }

  // Regression: #9117
  @Test
  void insideAPatternComprehension() {
    assertThat(column("MATCH (n {id: 1}) RETURN [(n)-[:!R*1..3]->(m) | m.id] AS ids", "ids")).containsExactly(List.of(3));
    final List<Object> ids = column("MATCH (n {id: 1}) RETURN [(n)-[:(R|S)&!T*1..3]->(m) | m.id] AS ids", "ids");
    assertThat(ids).hasSize(1);
    assertThat(ids.getFirst()).asInstanceOf(LIST).containsExactlyInAnyOrder(2, 3, 5);
  }

  // Regression: #9117
  @Test
  void returnStarDoesNotExposeTheVariableTheAnonymousRelationshipWasGiven() {
    try (final ResultSet rs = database.query("opencypher", "MATCH (a {id: 1})-[:!R*1..3]->(b) RETURN *")) {
      final List<Result> rows = rs.stream().toList();
      assertThat(rows).hasSize(1);
      assertThat(rows.getFirst().getPropertyNames()).containsExactlyInAnyOrder("a", "b");
    }
  }

  private List<String> pairs(final String query) {
    final List<String> out = new ArrayList<>();
    try (final ResultSet rs = database.query("opencypher", query, Map.of())) {
      rs.stream().forEach(r -> out.add(r.getProperty("a") + "-" + r.getProperty("b")));
    }
    return out;
  }
}
