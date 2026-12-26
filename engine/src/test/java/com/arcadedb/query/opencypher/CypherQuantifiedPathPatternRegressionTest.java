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

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.exception.CommandParsingException;
import com.arcadedb.exception.CommandSemanticException;
import com.arcadedb.graph.Edge;
import com.arcadedb.graph.Vertex;
import com.arcadedb.query.opencypher.ast.CypherReferencedVariables;
import com.arcadedb.query.opencypher.ast.CypherStatement;
import com.arcadedb.query.opencypher.ast.Expression;
import com.arcadedb.query.opencypher.ast.PathPattern;
import com.arcadedb.query.opencypher.ast.PropertyAccessExpression;
import com.arcadedb.query.opencypher.ast.QuantifiedPathPattern;
import com.arcadedb.query.opencypher.parser.Cypher25AntlrParser;
import com.arcadedb.query.opencypher.parser.CypherExpressionWalker;
import com.arcadedb.query.opencypher.traversal.TraversalPath;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInfo;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Regression tests for GQL quantified path patterns: the shapes beyond the variable-length lowering (Phase B), the checks that must
 * descend into a group, and self-loop and scope semantics inside a group.
 *
 * Each nested class holds the regression tests of one GitHub issue, with the description of the bug on the class and the issue number above each test.
 */
class CypherQuantifiedPathPatternRegressionTest {
  /**
   * Issue #4531 - GQL Quantified Path Patterns, Phase B: the shapes that cannot be lowered onto the
   * variable-length-relationship engine and were rejected with {@code FeatureNotImplemented} before.
   *
   * <p>Covered here: multi-relationship inner patterns, inner {@code WHERE} predicates evaluated once
   * per repetition, inner variables surfacing outside the group as parallel {@code LIST<NODE>} /
   * {@code LIST<RELATIONSHIP>} bindings, and a path variable over a group binding one path through every repetition.
   *
   * <p>Every query here plans on the legacy pipeline: {@code CypherExecutionPlanner} declines a
   * quantified group, so the optimizer never sees one. {@link #quantifiedGroupPlansAsAQuantifiedPathStep()}
   * pins that, since a test that silently drifted onto the other path would prove nothing about this one.
   */
  @Nested
  class QuantifiedPathPatternPhaseB {
    private Database database;

    @BeforeEach
    void setUp(final TestInfo testInfo) {
      final String databasePath = "./target/databases/testopencypher-qpp-phaseb-" + testInfo.getTestMethod().get().getName();
      final DatabaseFactory factory = new DatabaseFactory(databasePath);
      if (factory.exists())
        factory.open().drop();
      database = factory.create();

      database.getSchema().createVertexType("P");
      database.getSchema().createEdgeType("R1");
      database.getSchema().createEdgeType("R2");
      database.getSchema().createEdgeType("KNOWS");
    }

    @AfterEach
    void tearDown() {
      if (database != null) {
        database.drop();
        database = null;
      }
    }

    /**
     * A→B→C→D→E where the edge types alternate R1, R2, R1, R2, so a repeated two-hop unit
     * {@code (R1 then R2)} lands on C after one repetition and on E after two.
     */
    private void createAlternatingChain() {
      database.transaction(() -> database.command("opencypher",
          "CREATE (a:P {name:'A'})-[:R1 {w:10}]->(b:P {name:'B'})-[:R2 {w:1}]->(c:P {name:'C'})"
              + "-[:R1 {w:20}]->(d:P {name:'D'})-[:R2 {w:2}]->(e:P {name:'E'})"));
    }

    /** A→B→C→D over one edge type, with descending weights so an inner WHERE can cut the chain short. */
    private void createWeightedChain() {
      database.transaction(() -> database.command("opencypher",
          "CREATE (a:P {name:'A'})-[:KNOWS {weight:10}]->(b:P {name:'B'})-[:KNOWS {weight:1}]->(c:P {name:'C'})"
              + "-[:KNOWS {weight:10}]->(d:P {name:'D'})"));
    }

    // ---------------------------------------------------------------------------
    // 1. Multi-relationship inner patterns
    // ---------------------------------------------------------------------------

    // Regression: #4531
    // Issue #4531: a two-hop inner unit repeats as a unit, so only the vertices at a multiple of two hops match.
    @Test
    void multiRelationshipInnerPatternRepeatsTheWholeUnit() {
      createAlternatingChain();

      assertThat(namesOf("MATCH (s:P {name:'A'}) ((x:P)-[:R1]->(y:P)-[:R2]->(z:P))+ (t:P) RETURN t.name AS name"))
          .containsExactlyInAnyOrder("C", "E");
    }

    // Regression: #4531
    // Issue #4531: an exact quantifier on a two-hop inner unit matches exactly 2*n hops away.
    @Test
    void multiRelationshipInnerPatternHonoursExactQuantifier() {
      createAlternatingChain();

      assertThat(namesOf("MATCH (s:P {name:'A'}) ((x:P)-[:R1]->(y:P)-[:R2]->(z:P)){2} (t:P) RETURN t.name AS name"))
          .containsExactly("E");
      assertThat(namesOf("MATCH (s:P {name:'A'}) ((x:P)-[:R1]->(y:P)-[:R2]->(z:P)){1} (t:P) RETURN t.name AS name"))
          .containsExactly("C");
    }

    // Regression: #4531
    // Issue #4531: the inner unit's edge types are enforced in order - reversing them matches nothing from A.
    @Test
    void multiRelationshipInnerPatternEnforcesHopOrder() {
      createAlternatingChain();

      assertThat(namesOf("MATCH (s:P {name:'A'}) ((x:P)-[:R2]->(y:P)-[:R1]->(z:P))+ (t:P) RETURN t.name AS name"))
          .isEmpty();
    }

    // ---------------------------------------------------------------------------
    // 2. Inner WHERE predicates, evaluated per repetition
    // ---------------------------------------------------------------------------

    // Regression: #4531
    // Issue #4531: an inner WHERE constrains each repetition, so the walk stops at the first failing hop.
    @Test
    void innerWhereIsEvaluatedOncePerRepetition() {
      createWeightedChain();

      // A-[10]->B satisfies w>5; B-[1]->C does not, so the repetition cannot continue past B.
      assertThat(namesOf(
          "MATCH (s:P {name:'A'}) ((m:P)-[r:KNOWS]->(n:P) WHERE r.weight > 5)+ (t:P) RETURN t.name AS name"))
          .containsExactly("B");

      // Without the predicate the same group walks the whole chain.
      assertThat(namesOf("MATCH (s:P {name:'A'}) ((m:P)-[r:KNOWS]->(n:P) WHERE r.weight > 0)+ (t:P) RETURN t.name AS name"))
          .containsExactlyInAnyOrder("B", "C", "D");
    }

    // Regression: #4531
    // Issue #4531: an inner WHERE can reference the inner node variables, not only the relationship.
    @Test
    void innerWhereCanReferenceInnerNodeVariables() {
      createWeightedChain();

      assertThat(namesOf(
          "MATCH (s:P {name:'A'}) ((m:P)-[r:KNOWS]->(n:P) WHERE n.name <> 'C')+ (t:P) RETURN t.name AS name"))
          .containsExactly("B");
    }

    // ---------------------------------------------------------------------------
    // 3. Group variables: LIST<NODE> and LIST<RELATIONSHIP>
    // ---------------------------------------------------------------------------

    // Regression: #4531
    // Issue #4531: inner node and relationship variables surface outside the group as parallel lists,
    // one element per repetition, in repetition order.
    @Test
    void innerVariablesBindAsParallelGroupLists() {
      createWeightedChain();

      try (final ResultSet rs = database.query("opencypher",
          "MATCH (s:P {name:'A'}) ((m:P)-[r:KNOWS]->(n:P)){2} (t:P) RETURN m AS m, n AS n, r AS r, t.name AS name")) {
        assertThat(rs.hasNext()).isTrue();
        final Result row = rs.next();

        assertThat(namesOfVertexList(row.getProperty("m"))).containsExactly("A", "B");
        assertThat(namesOfVertexList(row.getProperty("n"))).containsExactly("B", "C");

        final List<?> relationships = row.getProperty("r");
        assertThat(relationships).hasSize(2);
        assertThat(relationships).allMatch(Edge.class::isInstance);
        assertThat(((Edge) relationships.get(0)).getInteger("weight")).isEqualTo(10);
        assertThat(((Edge) relationships.get(1)).getInteger("weight")).isEqualTo(1);

        assertThat((String) row.getProperty("name")).isEqualTo("C");
        assertThat(rs.hasNext()).isFalse();
      }
    }

    // Regression: #4531
    // Issue #4531: a group variable is an ordinary list, so list functions apply to it.
    @Test
    void groupVariablesAreUsableByListFunctions() {
      createWeightedChain();

      try (final ResultSet rs = database.query("opencypher",
          "MATCH (s:P {name:'A'}) ((m:P)-[r:KNOWS]->(n:P)){2} (t:P) "
              + "RETURN size(r) AS hops, size(m) AS starts, head(m).name AS firstStart")) {
        assertThat(rs.hasNext()).isTrue();
        final Result row = rs.next();
        assertThat(((Number) row.getProperty("hops")).intValue()).isEqualTo(2);
        // A node group variable is a list too - Phase A's lowering never bound one at all.
        assertThat(((Number) row.getProperty("starts")).intValue()).isEqualTo(2);
        assertThat((String) row.getProperty("firstStart")).isEqualTo("A");
      }
    }

    // Regression: #4531
    // Issue #4531: a {0,n} quantifier admits zero repetitions - both boundaries stay on the same vertex
    // and every group variable binds to an empty list.
    @Test
    void zeroRepetitionsBindEmptyGroupLists() {
      createWeightedChain();

      final List<String> ends = new ArrayList<>();
      int emptyGroups = 0;
      try (final ResultSet rs = database.query("opencypher",
          "MATCH (s:P {name:'A'}) ((m:P)-[r:KNOWS]->(n:P)){0,1} (t:P) RETURN t.name AS name, m AS m, r AS r")) {
        while (rs.hasNext()) {
          final Result row = rs.next();
          ends.add(row.getProperty("name"));
          final List<?> nodes = row.getProperty("m");
          final List<?> relationships = row.getProperty("r");
          assertThat(nodes).hasSameSizeAs(relationships);
          if (nodes.isEmpty())
            emptyGroups++;
        }
      }

      assertThat(ends).containsExactlyInAnyOrder("A", "B");
      assertThat(emptyGroups).isEqualTo(1);
    }

    // ---------------------------------------------------------------------------
    // 4. Path variable over nothing but a group
    // ---------------------------------------------------------------------------

    // Regression: #4531
    // Issue #9940: a path variable bound to nothing but a quantified group is one PATH running through every repetition, as
    // any other path variable. It used to bind a LIST<PATH> with one path per repetition, so length(p) and nodes(p) read a
    // list instead of the path.
    @Test
    void pathVariableOverAGroupAloneIsOnePath() {
      createWeightedChain();

      final List<String> starts = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher",
          "MATCH p = ((m:P)-[r:KNOWS]->(n:P)){2} RETURN p AS p, length(p) AS len")) {
        while (rs.hasNext()) {
          final Result row = rs.next();
          assertThat(row.<Object>getProperty("p")).isInstanceOf(TraversalPath.class);
          final TraversalPath path = row.getProperty("p");
          assertThat(path.getEdges()).hasSize(2);
          assertThat(path.getVertices()).hasSize(3);
          assertThat(row.<Long>getProperty("len")).isEqualTo(2L);
          starts.add(path.getVertices().get(0).getString("name"));
        }
      }
      // Two-repetition walks exist from A (A->B->C) and from B (B->C->D); C has only one hop left.
      assertThat(starts).containsExactlyInAnyOrder("A", "B");
    }

    // Regression: #4531
    // Issue #4531: a path variable that also spans hops OUTSIDE the group has no per-repetition list form,
    // so it stays a single path - the group's repetitions are concatenated onto the path the earlier hops
    // already built, rather than replacing it.
    @Test
    void namedPathSpanningAGroupAndOtherHopsStaysOneConcatenatedPath() {
      createWeightedChain();

      final List<Integer> lengths = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher",
          "MATCH p = (a:P {name:'A'})-[:KNOWS]->(b:P) ((m:P)-[r:KNOWS]->(n:P))+ (t:P) RETURN p AS p")) {
        while (rs.hasNext()) {
          final Object path = rs.next().getProperty("p");
          assertThat(path).isInstanceOf(TraversalPath.class);
          final TraversalPath traversal = (TraversalPath) path;
          // The leading hop is part of the same path, so it always starts at A and stays contiguous.
          assertThat(traversal.getVertices().get(0).getString("name")).isEqualTo("A");
          assertThat(traversal.getVertices()).hasSize(traversal.getEdges().size() + 1);
          lengths.add(traversal.getEdges().size());
        }
      }
      // A->B plus one repetition (A-B-C) and A->B plus two (A-B-C-D).
      assertThat(lengths).containsExactlyInAnyOrder(2, 3);
    }

    // Regression: #4531
    // Issue #4531: with zero repetitions the group contributes nothing, so the path is exactly what the
    // hops before it built.
    @Test
    void namedPathWithZeroRepetitionsKeepsTheLeadingHopsOnly() {
      createWeightedChain();

      final List<Integer> lengths = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher",
          "MATCH p = (a:P {name:'A'})-[:KNOWS]->(b:P) ((m:P)-[r:KNOWS]->(n:P)){0,1} (t:P) RETURN p AS p")) {
        while (rs.hasNext())
          lengths.add(((TraversalPath) rs.next().getProperty("p")).getEdges().size());
      }
      // Zero repetitions leaves the single A->B hop; one repetition appends B->C.
      assertThat(lengths).containsExactlyInAnyOrder(1, 2);
    }

    // ---------------------------------------------------------------------------
    // 5. Relationship isomorphism and termination
    // ---------------------------------------------------------------------------

    // Regression: #4531
    // Issue #4531: no relationship is traversed twice inside a group, which is also what stops an
    // open-ended quantifier from looping forever on a cycle.
    @Test
    void relationshipIsomorphismTerminatesAnOpenEndedGroupOnACycle() {
      database.transaction(() -> database.command("opencypher",
          "CREATE (a:P {name:'A'})-[:KNOWS]->(b:P {name:'B'})-[:KNOWS]->(a)"));

      // A->B (one repetition) and A->B->A (two); a third would have to reuse the A->B edge.
      assertThat(namesOf("MATCH (s:P {name:'A'}) ((m:P)-[r:KNOWS]->(n:P))+ (t:P) RETURN t.name AS name"))
          .containsExactlyInAnyOrder("A", "B");
    }

    // ---------------------------------------------------------------------------
    // 6. Plan shape and remaining rejections
    // ---------------------------------------------------------------------------

    // Regression: #4531
    // Issue #4531: a Phase B group is planned as a QuantifiedPathStep on the legacy pipeline. A Phase A
    // group - one relationship, no inner WHERE, and endpoints that constrain nothing - keeps its
    // variable-length lowering.
    @Test
    void quantifiedGroupPlansAsAQuantifiedPathStep() {
      createWeightedChain();

      assertThat(explainOf("MATCH (s:P {name:'A'}) ((m:P)-[r:KNOWS]->(n:P))+ (t:P) RETURN t.name AS name"))
          .contains("QUANTIFIED PATH");
      assertThat(explainOf("MATCH (s:P {name:'A'}) (()-[:KNOWS]->())+ (t:P) RETURN t.name AS name"))
          .doesNotContain("QUANTIFIED PATH");
    }

    // Regression: #4531
    // Issue #4531: the Phase A lowering still applies where it is exact, and both spellings agree.
    @Test
    void phaseALoweringStillAgreesWithThePhaseBOperator() {
      createWeightedChain();

      assertThat(namesOf("MATCH (s:P {name:'A'}) (()-[:KNOWS]->())+ (t:P) RETURN t.name AS name"))
          .containsExactlyInAnyOrderElementsOf(
              namesOf("MATCH (s:P {name:'A'}) ((m:P)-[r:KNOWS]->(n:P))+ (t:P) RETURN t.name AS name"));
    }

    // Regression: #4531
    // Issue #4531: a zero upper bound is still a syntax error, in both the Phase A and Phase B shapes.
    @Test
    void zeroQuantifierIsStillRejected() {
      createWeightedChain();

      assertThatThrownBy(() -> database.query("opencypher",
          "MATCH (s:P {name:'A'}) ((m:P)-[r:KNOWS]->(n:P)){0} (t:P) RETURN t"))
          .isInstanceOf(CommandParsingException.class);
    }

    // Regression: #4531
    // Issue #4531: nesting one quantified group inside another is reported, not silently mis-executed.
    @Test
    void nestedQuantifiedGroupIsReported() {
      createWeightedChain();

      assertThatThrownBy(() -> database.query("opencypher",
          "MATCH (s:P {name:'A'}) (((m:P)-[r:KNOWS]->(n:P))+ (o:P)-[:KNOWS]->(q:P))+ (t:P) RETURN t"))
          .isInstanceOf(CommandParsingException.class)
          .hasMessageContaining("FeatureNotImplemented");
    }

    // Regression: #4531
    // Issue #4531: a variable-length relationship inside a group is reported rather than mis-executed.
    @Test
    void variableLengthRelationshipInsideAGroupIsReported() {
      createWeightedChain();

      assertThatThrownBy(() -> database.query("opencypher",
          "MATCH (s:P {name:'A'}) ((m:P)-[r:KNOWS*1..2]->(n:P)-[:KNOWS]->(o:P))+ (t:P) RETURN t"))
          .isInstanceOf(CommandParsingException.class)
          .hasMessageContaining("FeatureNotImplemented");
    }

    // Regression: #4531
    // Issue #4531: a whole-map parameter inside a group is reported rather than silently dropped.
    @Test
    void parameterisedPropertyMapInsideAGroupIsReported() {
      createWeightedChain();

      assertThatThrownBy(() -> database.query("opencypher",
          "MATCH (s:P {name:'A'}) ((m:P $props)-[r:KNOWS]->(n:P))+ (t:P) RETURN t",
          Map.of("props", Map.of("name", "A"))))
          .isInstanceOf(CommandParsingException.class)
          .hasMessageContaining("FeatureNotImplemented");
    }

    // ---------------------------------------------------------------------------
    // 7. Interaction with the enclosing pattern
    // ---------------------------------------------------------------------------

    // Regression: #4531
    // Issue #4531: the right boundary node's own labels and properties still filter the group's endpoint.
    @Test
    void rightBoundaryConstraintsFilterTheGroupEndpoint() {
      createWeightedChain();

      try (final ResultSet rs = database.query("opencypher",
          "MATCH (s:P {name:'A'}) ((m:P)-[r:KNOWS]->(n:P))+ (t:P {name:'C'}) RETURN size(r) AS hops")) {
        assertThat(rs.hasNext()).isTrue();
        assertThat(((Number) rs.next().getProperty("hops")).intValue()).isEqualTo(2);
        assertThat(rs.hasNext()).isFalse();
      }
    }

    // Regression: #4531
    // Issue #4531: a group can start from a variable an earlier clause already bound.
    @Test
    void groupStartsFromAVariableBoundByAnEarlierClause() {
      createWeightedChain();

      assertThat(namesOf("MATCH (s:P {name:'A'}) WITH s "
          + "MATCH (s) ((m:P)-[r:KNOWS]->(n:P)){1} (t:P) RETURN t.name AS name"))
          .containsExactly("B");
    }

    // Regression: #4531
    // Issue #4531: a relationship the same MATCH already bound outside the group cannot be reused inside it.
    @Test
    void groupCannotReuseARelationshipBoundElsewhereInTheSameMatch() {
      database.transaction(() -> database.command("opencypher",
          "CREATE (a:P {name:'A'})-[:KNOWS]->(b:P {name:'B'})-[:KNOWS]->(a)"));

      // The first hop consumes A->B, so the group starting at B can only take B->A, and never A->B again.
      assertThat(namesOf("MATCH (s:P {name:'A'})-[e:KNOWS]->(mid:P) ((m:P)-[r:KNOWS]->(n:P))+ (t:P) "
          + "RETURN t.name AS name"))
          .containsExactly("A");
    }

    // Regression: #4531
    // Issue #4531: a node's own inline WHERE inside a group sees the variables the repetition has
    // already bound, not only the node's own - the same scope the group-level WHERE gets.
    @Test
    void innerNodeInlineWhereSeesEarlierBindingsOfTheSameRepetition() {
      createWeightedChain();

      // n is reached over r, so r is bound when n's inline WHERE runs. A-[10]->B passes, B-[1]->C does not.
      assertThat(namesOf("MATCH (s:P {name:'A'}) ((m:P)-[r:KNOWS]->(n:P WHERE r.weight > 5))+ (t:P) "
          + "RETURN t.name AS name"))
          .containsExactly("B");

      // Referring to the repetition's start node from the end node's inline WHERE.
      assertThat(namesOf("MATCH (s:P {name:'A'}) ((m:P)-[r:KNOWS]->(n:P WHERE n.name <> m.name))+ (t:P) "
          + "RETURN t.name AS name"))
          .containsExactlyInAnyOrder("B", "C", "D");
    }

    // Regression: #4531
    // Issue #4531: a quantified group works inside an EXISTS { MATCH ... } subquery, which plans a real
    // execution plan (unlike the inline pattern predicate, which reports it).
    @Test
    void quantifiedGroupWorksInsideExistsSubquery() {
      createWeightedChain();

      assertThat(namesOf("MATCH (s:P) WHERE EXISTS { MATCH (s) ((m:P)-[r:KNOWS]->(n:P)){3} (t:P) } "
          + "RETURN s.name AS name"))
          .containsExactly("A");
    }

    // Regression: #4531
    // Issue #4531: the inline pattern-predicate spelling cannot express a group at all - the grammar's
    // pathPatternNonEmpty admits no parenthesized path - so it is refused at parse time rather than
    // silently answered as if the group were one untyped variable-length hop. EXISTS { MATCH ... } is the
    // supported spelling, covered above.
    @Test
    void inlinePatternPredicateCannotExpressAQuantifiedGroup() {
      createWeightedChain();

      assertThatThrownBy(() -> namesOf("MATCH (s:P) WHERE (s) ((m:P)-[r:KNOWS]->(n:P))+ (t:P) RETURN s.name AS name"))
          .isInstanceOf(CommandParsingException.class);
    }

    // Regression: #4531
    // Issue #4531: an inner hop may be written right-to-left or undirected, and may list several types.
    @Test
    void innerHopHonoursDirectionAndTypeAlternatives() {
      createAlternatingChain();

      // A reversed two-hop inner unit walks the chain backwards from E: one repetition reaches C, two reach A.
      assertThat(namesOf("MATCH (s:P {name:'E'}) ((m:P)<-[:R2]-(y:P)<-[:R1]-(n:P))+ (t:P) RETURN t.name AS name"))
          .containsExactlyInAnyOrder("C", "A");

      // A type alternative makes the single-hop unit walk the whole mixed-type chain.
      assertThat(namesOf("MATCH (s:P {name:'A'}) ((m:P)-[r:R1|R2]->(n:P))+ (t:P) RETURN t.name AS name"))
          .containsExactlyInAnyOrder("B", "C", "D", "E");

      // An undirected inner hop can also travel against the arrows.
      assertThat(namesOf("MATCH (s:P {name:'C'}) ((m:P)-[r:R1|R2]-(n:P)){1} (t:P) RETURN t.name AS name"))
          .containsExactlyInAnyOrder("B", "D");
    }

    // Regression: #4531
    /**
     * Issue #4531: the repetition count is bounded only by the quantifier and by relationship isomorphism,
     * so on a chain it reaches the thousands. While the search recursed once per repetition it threw
     * {@link StackOverflowError} from about five thousand - a size a graph reaches trivially - so
     * {@code QuantifiedPathStep} drives that level from an explicit stack. Ten thousand repetitions pins
     * it; the recursive version died at half that. Tagged slow: it builds and walks a 10,000-vertex chain.
     */
    @Test
    @Tag("slow")
    void deepRepetitionDoesNotExhaustTheCallStack() {
      final int chainLength = 10_000;
      database.transaction(() -> {
        final StringBuilder create = new StringBuilder("CREATE (v0:P {name:'v0'})");
        for (int i = 1; i < chainLength; i++)
          create.append("-[:KNOWS]->(v").append(i).append(":P {name:'v").append(i).append("'})");
        database.command("opencypher", create.toString());
      });

      // No group variables, so each row stays constant-size and the test measures search depth rather
      // than the quadratic cost of materialising a LIST<NODE> per row.
      try (final ResultSet rs = database.query("opencypher",
          "MATCH (s:P {name:'v0'}) ((:P)-[:KNOWS]->(:P))+ (t:P) RETURN count(t) AS reached")) {
        assertThat(rs.hasNext()).isTrue();
        // Every vertex downstream of v0 is reachable, at one repetition per hop.
        assertThat(((Number) rs.next().getProperty("reached")).intValue()).isEqualTo(chainLength - 1);
      }
    }

    // Regression: #4531
    // Issue #4531: Phase A may only claim a group whose endpoints constrain nothing. A label written on an
    // inner endpoint holds for EVERY repetition, including the vertices between two repetitions, which a
    // plain variable-length relationship cannot express - lowering it would silently drop the label.
    @Test
    void innerEndpointLabelsAreNotDroppedByThePhaseALowering() {
      database.getSchema().createVertexType("Q");
      database.transaction(() -> database.command("opencypher",
          "CREATE (a:P {name:'A'})-[:KNOWS]->(x:Q {name:'X'})-[:KNOWS]->(b:P {name:'B'})"));

      // Every repetition must start and end on a :P, and the only route out of A goes through a :Q.
      assertThat(namesOf("MATCH (s:P {name:'A'}) ((:P)-[:KNOWS]->(:P))+ (t:P) RETURN t.name AS name"))
          .isEmpty();
      // An inline property map on an endpoint is the same kind of per-repetition constraint. Written on
      // otherwise unlabelled endpoints, so the map alone - not a label - is what blocks the second
      // repetition: only the first starts on a vertex named 'A'.
      assertThat(namesOf("MATCH (s:P {name:'A'}) (({name:'A'})-[:KNOWS]->())+ (t:P) RETURN t.name AS name"))
          .isEmpty();

      // The unconstrained spelling is the one Phase A still lowers, and it does reach B over the :Q.
      assertThat(namesOf("MATCH (s:P {name:'A'}) (()-[:KNOWS]->())+ (t:P) RETURN t.name AS name"))
          .containsExactly("B");
    }

    // Regression: #4531
    // Issue #4531: the step consumes every input row, not just the first batch its previous step returns.
    @Test
    void everyInputRowIsExpanded() {
      final int pairs = 500;
      database.transaction(() -> {
        final StringBuilder create = new StringBuilder();
        for (int i = 0; i < pairs; i++)
          create.append("CREATE (:P {name:'s").append(i).append("'})-[:KNOWS]->(:P {name:'e").append(i).append("'})\n");
        for (final String statement : create.toString().split("\n"))
          database.command("opencypher", statement);
      });

      try (final ResultSet rs = database.query("opencypher",
          "MATCH (s:P) ((m:P)-[r:KNOWS]->(n:P)){1} (t:P) RETURN count(t) AS reached")) {
        assertThat(rs.hasNext()).isTrue();
        assertThat(((Number) rs.next().getProperty("reached")).intValue()).isEqualTo(pairs);
      }
    }

    // ---------------------------------------------------------------------------
    // helpers
    // ---------------------------------------------------------------------------

    private List<String> namesOf(final String query) {
      final List<String> names = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher", query)) {
        while (rs.hasNext())
          names.add(rs.next().getProperty("name"));
      }
      return names;
    }

    private static List<String> namesOfVertexList(final Object value) {
      assertThat(value).isInstanceOf(List.class);
      final List<String> names = new ArrayList<>();
      for (final Object item : (List<?>) value) {
        assertThat(item).isInstanceOf(Vertex.class);
        names.add(((Vertex) item).getString("name"));
      }
      return names;
    }

    /** The rendered execution plan of {@code EXPLAIN <query>}. */
    private String explainOf(final String query) {
      try (final ResultSet rs = database.query("opencypher", "EXPLAIN " + query)) {
        assertThat(rs.hasNext()).as(query).isTrue();
        return rs.next().getProperty("executionPlanAsString");
      }
    }
  }

  /**
   * Issue #10525: a quantified path pattern occupies ONE hop of the enclosing path pattern and its real relationship types,
   * variables and inner {@code WHERE} live on the inner pattern, which {@link CypherExpressionWalker} never descended into.
   * Every check that runs through the walker therefore read a placeholder {@code null} for the group: the guard of
   * issue #10440 let {@code MATCH ((a:P)-[:Ev]->(b:P)){1,2}} through to answer 0 rows over a series that has samples (and
   * {@code [:R|Ev]} answered the graph rows and dropped the series in silence), and the same blindness hid a repeated
   * relationship variable and an ill-typed function call inside a group.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class QuantifiedPathPatternGuards {
    private static final String              MESSAGE = "'Ev', a TIMESERIES type";
    private static final Cypher25AntlrParser PARSER  = new Cypher25AntlrParser();

    private Database database;

    @BeforeEach
    void setUp() {
      final DatabaseFactory factory = new DatabaseFactory("./target/databases/cypher-qpp-guards-10525");
      if (factory.exists())
        factory.open().drop();
      database = factory.create();
      database.command("sqlscript", """
          CREATE TIMESERIES TYPE Ev TIMESTAMP ts PRECISION MILLISECOND TAGS (k STRING) FIELDS (v DOUBLE);
          INSERT INTO Ev SET ts = 1792396800000, k = 'a', v = 1.0;
          INSERT INTO Ev SET ts = 1792396860000, k = 'a', v = 2.0;
          """);
      database.getSchema().createVertexType("P");
      database.getSchema().createEdgeType("R");
      // x -> y -> z
      database.transaction(() -> database.command("cypher",
          "CREATE (x:P {name: 'x'})-[:R]->(y:P {name: 'y'})-[:R]->(z:P {name: 'z'})"));
    }

    @AfterEach
    void tearDown() {
      if (database != null) {
        database.drop();
        database = null;
      }
    }

    // Regression: #10525
    @Test
    void theGroupOfAGraphTypeStillAnswers() {
      // the control of the issue: the feature itself works, so a 0 or a refusal below is about the time-series type
      assertThat(count("MATCH ((a:P)-[:R]->(b:P)){1,2} RETURN count(*) AS n")).isEqualTo(3L);
    }

    // Regression: #10525
    @ParameterizedTest
    @ValueSource(strings = {
        // the relationship type of the group
        "MATCH ((a:P)-[:Ev]->(b:P)){1,2} RETURN count(*) AS n",
        "MATCH p = ((a)-[:Ev]->(b)){1,3} RETURN count(p) AS n",
        "MATCH ((a:P)-[r:R]->(b:P)-[s:Ev]->(c:P)){1,2} RETURN count(*) AS n",
        // an alternation would answer the graph rows and drop the series without a word
        "MATCH ((a:P)-[:R|Ev]->(b:P)){1,2} RETURN count(*) AS n",
        // the label of an inner node
        "MATCH ((a:Ev)-[:R]->(b:P)){1,2} RETURN count(*) AS n",
        // the group written inside a boundary pair and inside the bodies that hold patterns
        "MATCH (s:P) ((a:P)-[:Ev]->(b:P)){1,2} (t:P) RETURN count(*) AS n",
        "MATCH (s:P) WHERE EXISTS { ((a:P)-[:Ev]->(b:P)){1,2} } RETURN s",
        "MATCH (s:P) RETURN COUNT { ((a:P)-[:Ev]->(b:P)){1,2} } AS c",
        "OPTIONAL MATCH ((a:P)-[:Ev]->(b:P)){1,2} RETURN count(*) AS n",
        "CALL { MATCH ((a:P)-[:Ev]->(b:P)){1,2} RETURN count(*) AS c } RETURN c",
        "EXPLAIN MATCH ((a:P)-[:Ev]->(b:P)){1,2} RETURN count(*)"
    })
    void aGroupNamingATimeSeriesTypeIsRefused(final String query) {
      assertThatThrownBy(() -> drain(database.query("cypher", query)))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining(MESSAGE);
      assertThatThrownBy(() -> drain(database.command("cypher", query)))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining(MESSAGE);
    }

    // Regression: #10525
    @ParameterizedTest
    @ValueSource(strings = {
        "CREATE ((a:P)-[:Ev]->(b:P)){1,2}",
        "MERGE ((a:P)-[:Ev]->(b:P)){1,2}"
    })
    void aGroupInAWriteClauseNeverReachesTheTimeSeriesTypeSilently(final String query) {
      // Neither clause takes a quantified path pattern; whatever refuses it, the series is not written to or answered as empty, and the
      // vertices are untouched
      assertThatThrownBy(() -> drain(database.command("cypher", query))).isInstanceOf(RuntimeException.class);

      assertThat(count("MATCH (p:P) RETURN count(p) AS n")).isEqualTo(3L);
    }

    // Regression: #10525
    @Test
    void aRelationshipVariableRepeatedInsideAGroupIsRefused() {
      assertThatThrownBy(() -> drain(database.query("cypher", "MATCH ((a)-[r:R]->(b)-[r:R]->(c)){1,2} RETURN count(*) AS n")))
          .isInstanceOf(CommandParsingException.class)
          .hasMessageContaining("RelationshipUniquenessViolation")
          .hasMessageContaining("'r'");
    }

    // Regression: #10525
    @Test
    void aFunctionCallOfTheInnerWhereIsCheckedLikeAnyOther() {
      assertThatThrownBy(() -> drain(database.query("cypher", "MATCH ((a:P)-[:R]->(b:P) WHERE abs('x') > 0){1,2} RETURN count(*) AS n")))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("abs()")
          .hasMessageContaining("STRING");
    }

    // Regression: #10525
    @Test
    void theWalkHandsTheInnerPatternOfAGroupToTheVisitor() {
      final CypherStatement statement = PARSER.parse("MATCH (s) ((a:P)-[r:R]->(b:P) WHERE b.name <> 'q'){1,2} (t) RETURN s");
      final List<PathPattern> patterns = new ArrayList<>();
      final List<Expression> expressions = new ArrayList<>();
      CypherExpressionWalker.walk(statement, new CypherExpressionWalker.Visitor() {
        @Override
        public void visit(final Expression expression) {
          expressions.add(expression);
        }

        @Override
        public void visitPattern(final PathPattern pattern) {
          patterns.add(pattern);
        }
      });

      // the enclosing pattern and the pattern the group repeats
      assertThat(patterns).hasSize(2);
      final PathPattern outer = patterns.getFirst();
      assertThat(outer.getRelationships()).hasSize(1).first().isInstanceOf(QuantifiedPathPattern.class);
      assertThat(patterns.get(1)).isSameAs(((QuantifiedPathPattern) outer.getRelationships().getFirst()).getInnerPattern());
      // the inner WHERE is walked: b.name is reached as an expression, and nothing else of the statement mentions it
      assertThat(expressions).anyMatch(expression -> expression instanceof PropertyAccessExpression property && "b".equals(property.getVariableName()));
    }

    // Regression: #10525
    @Test
    void theVariablesWrittenInsideAGroupAreReferenced() {
      // nothing outside the group mentions a, b or the property the inner WHERE reads
      final CypherStatement statement = PARSER.parse("MATCH (s) ((a:P)-[r:R]->(b:P) WHERE b.name <> 'q'){1,2} (t) RETURN s");
      assertThat(CypherReferencedVariables.of(statement).referencesAny(List.of("a"))).isTrue();
      assertThat(CypherReferencedVariables.of(statement).referencesAny(List.of("b"))).isTrue();
      assertThat(CypherReferencedVariables.of(statement).referencesAny(List.of("r"))).isTrue();
      assertThat(CypherReferencedVariables.of(statement).referencesAny(List.of("unrelated"))).isFalse();
    }

    private long count(final String query) {
      try (final ResultSet resultSet = database.query("cypher", query)) {
        final Result row = resultSet.next();
        return ((Number) row.getProperty("n")).longValue();
      }
    }

    private static List<Result> drain(final ResultSet resultSet) {
      final List<Result> rows = new ArrayList<>();
      try (resultSet) {
        while (resultSet.hasNext())
          rows.add(resultSet.next());
      }
      return rows;
    }
  }

  /**
   * Issue #10559, found by a differential of the quantified path pattern shapes against Neo4j 2026.08.1:
   * <ol>
   *   <li>an undirected hop inside a group matched a self-loop twice, once from each list of its vertex, where the plain pattern and the
   *   variable-length pattern match the one relationship once</li>
   *   <li>an undefined variable in the inner {@code WHERE} of a group was accepted, and answered as if the predicate were null</li>
   *   <li>an aggregate function in the inner {@code WHERE} of a group was accepted</li>
   * </ol>
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class QuantifiedPathPatternSelfLoopScope {
    private Database database;

    @BeforeEach
    void setUp() {
      final DatabaseFactory factory = new DatabaseFactory("./target/databases/cypher-qpp-selfloop-10559");
      if (factory.exists())
        factory.open().drop();
      database = factory.create();
      database.getSchema().createVertexType("L");
      database.getSchema().createEdgeType("R");
    }

    @AfterEach
    void tearDown() {
      if (database != null) {
        database.drop();
        database = null;
      }
    }

    /** The graph of the report: a loop on a and an edge a to b. */
    private void loopAndEdge() {
      database.transaction(() -> database.command("cypher", "CREATE (a:L {id:0}), (b:L {id:1}), (a)-[:R]->(a), (a)-[:R]->(b)"));
    }

    // Regression: #10559
    @Test
    void anUndirectedHopOfAGroupMatchesASelfLoopOnce() {
      loopAndEdge();

      // Neo4j answers the same as the plain and the variable-length pattern: the loop once, the edge once
      assertThat(ids("MATCH (a:L {id:0})-[:R]-(b) RETURN b.id AS v")).containsExactlyInAnyOrder(0L, 1L);
      assertThat(ids("MATCH (a:L {id:0})-[:R*1]-(b) RETURN b.id AS v")).containsExactlyInAnyOrder(0L, 1L);
      assertThat(ids("MATCH (a:L {id:0}) ((x)-[:R]-(y)){1} (b) RETURN b.id AS v")).containsExactlyInAnyOrder(0L, 1L);

      assertThat(count("MATCH (a:L {id:0}) ((x)-[:R]-(y)){1,2} (b) RETURN count(*) AS n")).isEqualTo(3L);

      final List<Result> perNode = rows("MATCH (a:L) RETURN a.id AS id, COUNT { (a) ((x)-[:R]-(y)){1} (b) } AS c ORDER BY id");
      assertThat(perNode).hasSize(2);
      assertThat((Long) perNode.get(0).getProperty("c")).isEqualTo(2L);
      assertThat((Long) perNode.get(1).getProperty("c")).isEqualTo(1L);
    }

    // Regression: #10559
    @Test
    void theDirectedAndTheOtherQuantifiersKeepTheirAnswers() {
      loopAndEdge();

      assertThat(ids("MATCH (a:L {id:0}) ((x)-[:R]->(y)){1} (b) RETURN b.id AS v")).containsExactlyInAnyOrder(0L, 1L);
      assertThat(count("MATCH (a:L {id:0}) ((x)-[:R]->(y)){1,2} (b) RETURN count(*) AS n")).isEqualTo(3L);
      // {0,1}: the zero repetition is a again, then the loop and the edge
      assertThat(count("MATCH (a:L {id:0}) ((x)-[:R]-(y)){0,1} (b) RETURN count(*) AS n")).isEqualTo(3L);
    }

    // Regression: #10559
    /**
     * A group repeated k times is the same as the k hops written out: relationship uniqueness holds across the repetitions of the group,
     * as it does across the hops of a plain pattern. Over a graph with loops, parallel edges and a reciprocal pair, so each shape that
     * crosses a loop is there.
     */
    @Test
    void aGroupCountsTheSameAsTheHopsWrittenOut() {
      database.transaction(() -> database.command("cypher", """
          CREATE (n0:L {id:0}), (n1:L {id:1}), (n2:L {id:2}), (n3:L {id:3}), (n4:L {id:4}), (n5:L {id:5}), (n6:L {id:6}), (n7:L {id:7}),
          (n0)-[:R]->(n1), (n1)-[:R]->(n2), (n2)-[:R]->(n3), (n3)-[:R]->(n4), (n4)-[:R]->(n5), (n5)-[:R]->(n6), (n6)-[:R]->(n7),
          (n2)-[:R]->(n2), (n3)-[:R]->(n4), (n5)-[:R]->(n4), (n6)-[:R]->(n6), (n6)-[:R]->(n6), (n7)-[:R]->(n0)
          """));

      final String[] unrolled = {
          "(a)-[r1:R]-(b)",
          "(a)-[r1:R]-(m1)-[r2:R]-(b)",
          "(a)-[r1:R]-(m1)-[r2:R]-(m2)-[r3:R]-(b)" };
      for (int hops = 1; hops <= 3; hops++) {
        final long expected = count("MATCH " + unrolled[hops - 1] + " RETURN count(*) AS n");
        assertThat(count("MATCH (a:L) ((x)-[:R]-(y)){" + hops + "} (b) RETURN count(*) AS n"))
            .as("an undirected group repeated %d times", hops).isEqualTo(expected);
      }

      // a range is the sum of its repetition counts
      final long oneAndTwo = count("MATCH (a)-[:R]-(b) RETURN count(*) AS n")
          + count("MATCH (a)-[r1:R]-(m)-[r2:R]-(b) RETURN count(*) AS n");
      assertThat(count("MATCH (a:L) ((x)-[:R]-(y)){1,2} (b) RETURN count(*) AS n")).isEqualTo(oneAndTwo);
    }

    // Regression: #10559
    @Test
    void anUndefinedVariableInTheInnerWhereOfAGroupIsRefused() {
      loopAndEdge();

      final String plain = "MATCH (a:L {id:0})-[:R]->(y) WHERE zz.id > 0 RETURN count(*) AS n";
      assertThatThrownBy(() -> drain(database.query("cypher", plain))).isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("UndefinedVariable");

      for (final String query : new String[] {
          "MATCH (a:L {id:0}) ((x)-[:R]->(y) WHERE zz.id > 0){1,2} (b) RETURN count(*) AS n",
          "MATCH (a:L {id:0}) ((x)-[:R]->(y) WHERE x.id = 0 AND zz.id > 0){1,2} (b) RETURN count(*) AS n",
          "OPTIONAL MATCH (a:L {id:0}) ((x)-[:R]->(y) WHERE zz.id > 0){1,2} (b) RETURN count(*) AS n" }) {
        assertThatThrownBy(() -> drain(database.query("cypher", query))).as(query).isInstanceOf(CommandSemanticException.class)
            .hasMessageContaining("UndefinedVariable").hasMessageContaining("'zz'");
        assertThatThrownBy(() -> drain(database.command("cypher", query))).as(query).isInstanceOf(CommandSemanticException.class)
            .hasMessageContaining("UndefinedVariable");
      }
    }

    // Regression: #10559
    @Test
    void theVariablesAGroupCanReadAreNotRefused() {
      loopAndEdge();

      // the variables written inside the group, the ones of the enclosing pattern and the ones of an earlier clause
      assertThat(count("MATCH (a:L {id:0}) ((x)-[:R]->(y) WHERE x.id = 0 AND y.id >= 0){1,2} (b) RETURN count(*) AS n")).isEqualTo(3L);
      assertThat(count("MATCH (a:L {id:0}) ((x)-[:R]->(y) WHERE y.id >= a.id){1,2} (b) RETURN count(*) AS n")).isEqualTo(3L);
      assertThat(count("WITH 0 AS floor MATCH (a:L {id:0}) ((x)-[:R]->(y) WHERE y.id >= floor){1,2} (b) RETURN count(*) AS n")).isEqualTo(3L);
      assertThat(count("MATCH (a:L {id:0}) ((x)-[r:R]->(y) WHERE r IS NOT NULL){1} (b) RETURN count(*) AS n")).isEqualTo(2L);
    }

    // Regression: #10559
    @ParameterizedTest
    @ValueSource(strings = {
        "MATCH (a:L {id:0}) ((x)-[:R]->(y) WHERE count(x) > 0){1,2} (b) RETURN count(*) AS n",
        "MATCH (a:L {id:0}) ((x)-[:R]->(y) WHERE x.id = 0 AND count(y) > 0){1,2} (b) RETURN count(*) AS n",
        "MATCH (a:L {id:0}) ((x)-[:R]->(y) WHERE sum(x.id) > 0){1,2} (b) RETURN count(*) AS n",
        "OPTIONAL MATCH (a:L {id:0}) ((x)-[:R]->(y) WHERE count(x) > 0){1,2} (b) RETURN count(*) AS n" })
    void anAggregateInTheInnerWhereOfAGroupIsRefused(final String query) {
      loopAndEdge();

      final String plain = "MATCH (a:L {id:0})-[:R]->(y) WHERE count(a) > 0 RETURN count(*) AS n";
      assertThatThrownBy(() -> drain(database.query("cypher", plain))).isInstanceOf(CommandParsingException.class)
          .hasMessageContaining("InvalidAggregation");

      assertThatThrownBy(() -> drain(database.query("cypher", query))).isInstanceOf(CommandParsingException.class)
          .hasMessageContaining("InvalidAggregation");
      assertThatThrownBy(() -> drain(database.command("cypher", query))).isInstanceOf(CommandParsingException.class)
          .hasMessageContaining("InvalidAggregation");
    }

    // Regression: #10559
    /** Every predicate the grammar allows in a WHERE is held to the scope, not only the comparisons. */
    @ParameterizedTest
    @ValueSource(strings = {
        "zz.name =~ 'A.*'",
        "zz.name STARTS WITH 'A'",
        "zz.name ENDS WITH 'A'",
        "zz.name CONTAINS 'A'",
        "x.name STARTS WITH zz.name",
        "zz.id IS NULL",
        "zz.id IS NOT NULL",
        "zz.id IN [0, 1]",
        "zz IS :: INTEGER",
        "zz IS NORMALIZED",
        "NOT zz.flag",
        "x.id = 0 OR zz.id = 1" })
    void everyKindOfPredicateOfTheInnerWhereIsHeldToTheScope(final String predicate) {
      loopAndEdge();

      final String group = "MATCH (a:L {id:0}) ((x)-[:R]->(y) WHERE " + predicate + "){1,2} (b) RETURN count(*) AS n";
      assertThatThrownBy(() -> drain(database.query("cypher", group))).as(predicate).isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("UndefinedVariable").hasMessageContaining("'zz'");
      // the same predicate in the WHERE of the clause, which the group is held to
      final String clause = "MATCH (a:L {id:0})-[:R]->(y) WHERE " + predicate.replace("x.", "a.") + " RETURN count(*) AS n";
      assertThatThrownBy(() -> drain(database.query("cypher", clause))).as(clause).isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("UndefinedVariable");
    }

    // Regression: #10559
    @ParameterizedTest
    @ValueSource(strings = {
        "count(x) IS NOT NULL",
        "count(x) IS NULL",
        "count(x) =~ '1'",
        "toString(count(x)) STARTS WITH '1'",
        "count(x) IS :: INTEGER",
        "count(x)",
        "x.id = 0 AND sum(y.id) IS NOT NULL" })
    void anAggregateUnderAnyKindOfPredicateOfTheInnerWhereIsRefused(final String predicate) {
      loopAndEdge();

      final String group = "MATCH (a:L {id:0}) ((x)-[:R]->(y) WHERE " + predicate + "){1,2} (b) RETURN count(*) AS n";
      assertThatThrownBy(() -> drain(database.query("cypher", group))).as(predicate).isInstanceOf(CommandParsingException.class)
          .hasMessageContaining("InvalidAggregation");
    }

    // Regression: #10559
    /**
     * The inner WHERE can read the variable of the right boundary, which is bound to the vertex the whole group ends on: no repetition
     * but the last knows it, so every repetition is judged against it when a row is emitted. It used to read null, and so matched no row.
     */
    @Test
    void theInnerWhereCanReadTheVariableOfTheRightBoundary() {
      loopAndEdge();

      // the paths of the group: [loop] ends on a, [a->b] ends on b, [loop, a->b] ends on b
      assertThat(count("MATCH (a:L {id:0}) ((x)-[:R]->(y) WHERE b.id >= 0){1,2} (b) RETURN count(*) AS n")).isEqualTo(3L);
      // y is below the end of the group at every repetition
      assertThat(count("MATCH (a:L {id:0}) ((x)-[:R]->(y) WHERE y.id <= b.id){1,2} (b) RETURN count(*) AS n")).isEqualTo(3L);
      // [loop, a->b] has y = a (0) in its first repetition, below the end b (1): out
      assertThat(count("MATCH (a:L {id:0}) ((x)-[:R]->(y) WHERE y.id >= b.id){1,2} (b) RETURN count(*) AS n")).isEqualTo(2L);
      assertThat(ids("MATCH (a:L {id:0}) ((x)-[:R]->(y) WHERE y.id >= b.id){1,2} (b) RETURN b.id AS v")).containsExactlyInAnyOrder(0L, 1L);
      // a bound that no row meets
      assertThat(count("MATCH (a:L {id:0}) ((x)-[:R]->(y) WHERE b.id > 5){1,2} (b) RETURN count(*) AS n")).isZero();
      // a predicate that does not read the boundary keeps being judged repetition by repetition
      assertThat(count("MATCH (a:L {id:0}) ((x)-[:R]->(y) WHERE y.id >= 0 AND a.id = 0){1,2} (b) RETURN count(*) AS n")).isEqualTo(3L);
      // zero repetitions end where they started and have nothing to judge
      assertThat(count("MATCH (a:L {id:0}) ((x)-[:R]->(y) WHERE b.id > 5){0,1} (b) RETURN count(*) AS n")).isEqualTo(1L);
    }

    private long count(final String query) {
      return ((Number) rows(query).getFirst().getProperty("n")).longValue();
    }

    private List<Long> ids(final String query) {
      final List<Long> ids = new ArrayList<>();
      for (final Result row : rows(query))
        ids.add(((Number) row.getProperty("v")).longValue());
      return ids;
    }

    private List<Result> rows(final String query) {
      return drain(database.query("cypher", query));
    }

    private static List<Result> drain(final ResultSet resultSet) {
      final List<Result> rows = new ArrayList<>();
      try (resultSet) {
        while (resultSet.hasNext())
          rows.add(resultSet.next());
      }
      return rows;
    }
  }
}
