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
import com.arcadedb.database.Document;
import com.arcadedb.exception.CommandSemanticException;
import com.arcadedb.query.sql.executor.QueryStatistics;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.VertexType;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.function.ToIntFunction;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;

/**
 * Regression tests for the mapping of Cypher labels to ArcadeDB types: the composite-type separator in labels and
 * relationship types, the reserved no-label sentinel types, {@code labels()} over an {@code EXTENDS} hierarchy and label
 * transitions of a vertex of a subtype.
 *
 * The tests of the issues whose setup is compatible are flat in this class, each group preceded by the description of
 * its issue; a nested class keeps its own fixture.
 */
class CypherLabelTypeMappingRegressionTest extends TestHelper {
  /*
   * Issue #8100: a label carrying {@link Labels#LABEL_SEPARATOR} used to be accepted on the write paths that turn a
   * label into a <i>vertex type</i>, and the separator is precisely the character that encodes the boundary between
   * the labels of a composite type.
   * <p>
   * Accepting it breaks three things at once, all reproduced in the issue: {@code [A~B, C]} and {@code [A, B~C]}
   * both name the type {@code A~B~C}, so the second write silently matched the node the first one created; the
   * pre-existing composite then gained {@code A~B} and {@code B~C} as further supertypes, so the type encoded four
   * labels instead of two; and {@code labels(n)} started reporting the synthetic composite name itself, which
   * {@link Labels#getLabels}'s contract says never leaves that method, because the type no longer matched the sorted
   * join of its own supertypes.
   * <p>
   * {@code Labels.appendDynamicLabels} already refused such a label, but only for the Cypher 25 dynamic label
   * expressions {@code SET n:$(expr)} / {@code REMOVE n:$(expr)}. Every other write path reached
   * {@link Labels#ensureCompositeType} without passing that guard, so the check now lives in
   * {@code ensureCompositeType} itself - the one method all of them create their type through - and this test drives
   * it once per entry point.
   */
  private static final String MERGE_NODE = "CALL merge.node($labels, $match, {}) YIELD node RETURN labels(node) AS l";

  // ---------------------------------------------------------------------------------------------------------
  // The reported entry point: the merge.node procedure
  // ---------------------------------------------------------------------------------------------------------

  // Regression: #8100
  /**
   * The issue's own repro. Both calls used to succeed, both landed on {@code A~B~C}, and the second one returned
   * the node the first one had created.
   */
  @Test
  void mergeNodeRefusesALabelCarryingTheSeparator() {
    assertThatThrownBy(() -> mergeNode(List.of("A~B", "C"), Map.of("id", 1)))
        .isInstanceOf(CommandSemanticException.class)
        .hasMessageContaining("A~B")
        .hasMessageContaining(Labels.LABEL_SEPARATOR);

    assertThatThrownBy(() -> mergeNode(List.of("A", "B~C"), Map.of("id", 1)))
        .isInstanceOf(CommandSemanticException.class)
        .hasMessageContaining("B~C");

    assertThat(typeNames())
        .as("a refused merge.node must not have created any type at all")
        .doesNotContain("A~B", "B~C", "A~B~C");
  }

  // Regression: #8100
  /** A single label is the same hazard: {@code A~B} alone collides with the composite of {@code A} and {@code B}. */
  @Test
  void mergeNodeRefusesASingleLabelCarryingTheSeparator() {
    assertThatThrownBy(() -> mergeNode(List.of("A~B"), Map.of("id", 1)))
        .isInstanceOf(CommandSemanticException.class)
        .hasMessageContaining("A~B");

    assertThat(typeNames()).doesNotContain("A~B");
  }

  // Regression: #8100
  /**
   * {@code extractLabels} used to call {@code item.toString()} on whatever the caller passed, so a number became a
   * type name - the same coercion {@code appendDynamicLabels} has refused since #7059.
   */
  @Test
  void mergeNodeRefusesANonStringLabel() {
    assertThatThrownBy(() -> mergeNode(List.of(1), Map.of("id", 1)))
        .isInstanceOf(CommandSemanticException.class)
        .hasMessageContaining("merge.node");

    assertThat(typeNames()).doesNotContain("1");
  }

  // Regression: #8100
  /** A blank label is not a usable type name either, and used to reach the schema as one. */
  @Test
  void mergeNodeRefusesABlankLabel() {
    assertThatThrownBy(() -> mergeNode(List.of("  "), Map.of("id", 1)))
        .isInstanceOf(CommandSemanticException.class)
        .hasMessageContaining("merge.node");
  }

  // ---------------------------------------------------------------------------------------------------------
  // The sibling entry points the completeness sweep found: every other path that turns a label into a type
  // ---------------------------------------------------------------------------------------------------------

  // Regression: #8100
  /** {@code CREATE (n:`A~B`)} parses - the back-ticks make it a legal identifier - and used to create the type. */
  @Test
  void createRefusesALabelCarryingTheSeparator() {
    assertThatThrownBy(() -> command("CREATE (n:`A~B` {id: 1})"))
        .isInstanceOf(CommandSemanticException.class)
        .hasMessageContaining("A~B");

    assertThat(typeNames()).doesNotContain("A~B");
  }

  // Regression: #8100
  /** The same pattern on MERGE, which has its own copy of the create path. */
  @Test
  void mergeRefusesALabelCarryingTheSeparator() {
    assertThatThrownBy(() -> command("MERGE (n:`C~D` {id: 1})"))
        .isInstanceOf(CommandSemanticException.class)
        .hasMessageContaining("C~D");

    assertThat(typeNames()).doesNotContain("C~D");
  }

  // Regression: #8100
  /**
   * {@code SET n:`E~F`} on a node that already has a label is the worst of the three: it built the composite
   * {@code E~F~Z}, which is also the name the ordinary label set {@code [E, F, Z]} computes.
   */
  @Test
  void setRefusesALabelCarryingTheSeparator() {
    command("CREATE (n:Z {id: 1})");

    assertThatThrownBy(() -> command("MATCH (n:Z {id: 1}) SET n:`E~F`"))
        .isInstanceOf(CommandSemanticException.class)
        .hasMessageContaining("E~F");

    assertThat(typeNames()).doesNotContain("E~F", "E~F~Z");
    assertThat(labelsOf(1)).containsExactly("Z");
  }

  // Regression: #8100
  /**
   * The guard #7059 added for {@code SET n:$(expr)} still fires. This PR moves the separator check into a helper
   * both paths call, so the dynamic path is the regression counterweight for that move.
   */
  @Test
  void aDynamicSetLabelStillRefusesTheSeparator() {
    command("CREATE (n:Z {id: 1})");

    assertThatThrownBy(() -> command("MATCH (n:Z {id: 1}) SET n:$('G~H')"))
        .isInstanceOf(CommandSemanticException.class)
        .hasMessageContaining("G~H");

    assertThat(typeNames()).doesNotContain("G~H");
  }

  // Regression: #8100
  /**
   * {@code CREATE INDEX} / {@code CREATE CONSTRAINT} auto-create the type they name, and do it directly rather
   * than through {@code ensureCompositeType}, so they are the one write path the central guard does not reach.
   */
  @Test
  void createIndexRefusesToAutoCreateALabelCarryingTheSeparator() {
    assertThatThrownBy(() -> command("CREATE INDEX FOR (n:`A~B`) ON (n.id)"))
        .isInstanceOf(CommandSemanticException.class)
        .hasMessageContaining("A~B");

    assertThat(typeNames()).doesNotContain("A~B");
  }

  // Regression: #8100
  @Test
  void createConstraintRefusesToAutoCreateALabelCarryingTheSeparator() {
    assertThatThrownBy(() -> command("CREATE CONSTRAINT FOR (n:`C~D`) REQUIRE n.id IS UNIQUE"))
        .isInstanceOf(CommandSemanticException.class)
        .hasMessageContaining("C~D");

    assertThat(typeNames()).doesNotContain("C~D");
  }

  // Regression: #8100
  /**
   * The counterweight to the two above: a composite type that genuinely exists is named with the separator by
   * construction, and indexing it is the legitimate use of such a name. The guard sits inside the auto-create
   * branch so this keeps working.
   */
  @Test
  void anIndexOnAnExistingCompositeTypeIsStillAccepted() {
    command("CREATE (n:A:C {id: 1})");
    assertThat(typeNames()).contains("A~C");

    command("CREATE INDEX FOR (n:`A~C`) ON (n.id)");

    assertThat(rows("MATCH (n:A) RETURN n.id AS r")).containsExactly(1);
  }

  // Regression: #8100
  /**
   * Raised by CodeRabbit on this PR: {@code TypeBuilder.create()} refuses an empty type name but not a
   * whitespace-only one, so such a type can exist in a database written by SQL or the Java API. The DDL
   * auto-create therefore checks for a blank label before it checks whether the type exists - otherwise indexing
   * it would be the one way left to name a label no other openCypher path accepts.
   */
  @Test
  void createIndexRefusesABlankLabelEvenWhenThatTypeAlreadyExists() {
    database.getSchema().createVertexType("  ");
    assertThat(typeNames()).contains("  ");

    assertThatThrownBy(() -> command("CREATE INDEX FOR (n:`  `) ON (n.id)"))
        .isInstanceOf(CommandSemanticException.class)
        .hasMessageContaining("blank");
  }

  // ---------------------------------------------------------------------------------------------------------
  // What must keep working
  // ---------------------------------------------------------------------------------------------------------

  // Regression: #8100
  /** The composite machinery itself is untouched: two ordinary labels still merge onto one node and one type. */
  @Test
  void anOrdinaryCompositeStillMergesOntoTheSameNode() {
    assertThat(mergeNode(List.of("A", "C"), Map.of("id", 1))).containsExactly("A", "C");
    assertThat(mergeNode(List.of("A", "C"), Map.of("id", 1))).containsExactly("A", "C");

    assertThat(rows("MATCH (n:A) RETURN n.id AS r")).containsExactly(1);
    assertThat(typeNames()).contains("A~C");
  }

  // Regression: #8100
  /** And the ordinary Cypher write paths still create, merge and relabel with plain labels. */
  @Test
  void ordinaryLabelsStillWriteThroughEveryPath() {
    command("CREATE (n:P {id: 1})");
    command("MERGE (n:Q {id: 2})");
    command("MATCH (n:P {id: 1}) SET n:R");

    assertThat(labelsOf(1)).containsExactly("P", "R");
    assertThat(labelsOf(2)).containsExactly("Q");
  }

  // ---------------------------------------------------------------------------------------------------------
  // The deliberate behaviour change, on data that already carries such a label
  // ---------------------------------------------------------------------------------------------------------

  // Regression: #8100
  /**
   * The boundary of the fix, and the reason it validates introduced labels rather than the resulting label set.
   * A type created outside openCypher under a name carrying the separator - {@code CREATE VERTEX TYPE `a~b`} in
   * SQL - is a label a vertex legitimately already answers to, and #6363 requires that openCypher keep reading and
   * relabelling such a vertex. Validating inside {@code ensureCompositeType}, which is handed the resulting set,
   * broke exactly that, so the guard moved to the points a statement introduces a label.
   */
  @Test
  void relabellingANodeThatAlreadyCarriesASeparatorLabelStillWorks() {
    database.getSchema().createVertexType("E~F");
    database.transaction(() -> database.newVertex("E~F").set("id", 1).save());

    command("MATCH (n {id: 1}) SET n:Z");

    assertThat(labelsOf(1)).containsExactly("E~F", "Z");
  }

  // Regression: #8100
  /** Introducing such a label in the same SET is still refused, even on that vertex. */
  @Test
  void introducingASeparatorLabelOnSuchANodeIsStillRefused() {
    database.getSchema().createVertexType("E~F");
    database.transaction(() -> database.newVertex("E~F").set("id", 1).save());

    assertThatThrownBy(() -> command("MATCH (n {id: 1}) SET n:`G~H`"))
        .isInstanceOf(CommandSemanticException.class)
        .hasMessageContaining("G~H");

    assertThat(typeNames()).doesNotContain("G~H");
  }

  // Regression: #8100
  /** Removing the offending label is still possible, which is what makes the data recoverable in place. */
  @Test
  void removingASeparatorLabelFromSuchANodeStillWorks() {
    database.getSchema().createVertexType("E~F");
    database.transaction(() -> database.newVertex("E~F").set("id", 1).save());

    command("MATCH (n {id: 1}) REMOVE n:`E~F`");

    assertThat(labelsOf(1)).isEmpty();
  }

  // ---------------------------------------------------------------------------------------------------------

  @SuppressWarnings("unchecked")
  private List<Object> mergeNode(final List<?> labels, final Map<String, Object> matchProps) {
    try (final ResultSet resultSet = database.command("opencypher", MERGE_NODE,
        Map.of("labels", labels, "match", matchProps))) {
      return (List<Object>) resultSet.next().getProperty("l");
    }
  }

  private void command(final String query) {
    database.transaction(() -> {
      try (final ResultSet resultSet = database.command("opencypher", query)) {
        while (resultSet.hasNext())
          resultSet.next();
      }
    });
  }

  private List<Object> rows(final String query) {
    final List<Object> values = new ArrayList<>();
    try (final ResultSet resultSet = database.query("opencypher", query)) {
      while (resultSet.hasNext())
        values.add(resultSet.next().getProperty("r"));
    }
    return values;
  }

  @SuppressWarnings("unchecked")
  private List<Object> labelsOf(final Object id) {
    try (final ResultSet resultSet = database.query("opencypher",
        "MATCH (n {id: $v}) RETURN labels(n) AS l", Map.of("v", id))) {
      final Result result = resultSet.next();
      return (List<Object>) result.getProperty("l");
    }
  }

  private List<Object> typeNames() {
    final List<Object> names = new ArrayList<>();
    for (final var type : database.getSchema().getTypes())
      names.add(type.getName());
    return names;
  }

  /*
   * Issue #6395: a node whose only label is literally {@code V} or {@code Vertex} used to report no labels, and a
   * label write on it dropped the label instead of keeping it.
   * <p>
   * The engine used those two names for two different things at once - the type a node lands in when it has no
   * labels at all, and an ordinary user label a query is free to write - and {@code Labels.getLabels} could only
   * tell them apart by name, so it filtered the name and the genuine label disappeared with it. Two directions were
   * weighed in the issue: narrow the special case (make {@code RemoveStep} strip to whatever {@code CreateStep}
   * uses, so there is at least only one unlabelled type), or delete it by reserving an internal name no user type
   * can collide with. This test pins the second: {@link Labels#NO_LABEL_TYPE} - {@code ~NO_LABEL~} - is not a name
   * any Cypher label can ever equal, because {@link Labels#LABEL_SEPARATOR} already cannot appear inside a single
   * label, so {@code V} and {@code Vertex} become ordinary labels and the special-casing in
   * {@code Labels.getLabels}/{@code getOwnLabels} is unconditional rather than narrowed.
   */
  // ---------------------------------------------------------------------------------------------------------
  // 1. The label is no longer lost on read
  // ---------------------------------------------------------------------------------------------------------

  // Regression: #6395
  @Test
  void aNodeWhoseOnlyLabelIsVReportsIt() {
    command("CREATE (:V {k:'onlyV'})");

    assertThat(labelsOfSentinel("k", "onlyV")).containsExactly("V");
    assertThat(scalar("MATCH (n:V) RETURN n.k AS r")).isEqualTo("onlyV");
    assertThat(scalar("MATCH (n) WHERE n:V RETURN n.k AS r")).isEqualTo("onlyV");
  }

  // Regression: #6395
  @Test
  void aNodeWhoseOnlyLabelIsVertexReportsIt() {
    command("CREATE (:Vertex {k:'onlyVertex'})");

    assertThat(labelsOfSentinel("k", "onlyVertex")).containsExactly("Vertex");
    assertThat(scalar("MATCH (n:Vertex) RETURN n.k AS r")).isEqualTo("onlyVertex");
  }

  // Regression: #6395
  @Test
  void aCompositeCarryingVStillReportsAllThreeLabels() {
    // The exact shape the openCypher TCK writes (CREATE (b:U:V:W:X:Y:Z)) and the case the issue explicitly says
    // must keep behaving exactly as it does today: V is not the WHOLE label set here, so this passed before the
    // fix and must go on passing after it.
    command("CREATE (:U:V:W {k:'composite'})");

    assertThat(labelsOfSentinel("k", "composite")).containsExactlyInAnyOrder("U", "V", "W");
  }

  // ---------------------------------------------------------------------------------------------------------
  // 2. Adding a label no longer removes one
  // ---------------------------------------------------------------------------------------------------------

  // Regression: #6395
  @Test
  void addingALabelToAVOnlyNodeKeepsV() {
    command("CREATE (:V {k:'onlyV'})");

    command("MATCH (n {k:'onlyV'}) SET n:Extra");

    assertThat(labelsOfSentinel("k", "onlyV")).containsExactlyInAnyOrder("Extra", "V");
    assertThat(scalar("MATCH (n:V) RETURN count(n) AS r")).isEqualTo(1L);
    assertThat(scalar("MATCH (n:Extra) RETURN n.k AS r")).isEqualTo("onlyV");
  }

  // ---------------------------------------------------------------------------------------------------------
  // 3. There is one unlabelled type, not two - stripped-to-zero and created-unlabelled behave identically
  // ---------------------------------------------------------------------------------------------------------

  // Regression: #6395
  @Test
  void aNodeStrippedOfItsLastLabelAndOneCreatedUnlabelledAnswerTheSamePredicates() {
    command("CREATE (:Foo {k:'stripped'}), ({k:'born-plain'})");
    command("MATCH (n:Foo) REMOVE n:Foo");

    assertThat(labelsOfSentinel("k", "stripped")).isEmpty();
    assertThat(labelsOfSentinel("k", "born-plain")).isEmpty();

    // Neither answers to :V or :Vertex - those are ordinary labels now, and nobody wrote them.
    assertThat(rows("MATCH (n:V) RETURN n.k AS r")).isEmpty();
    assertThat(rows("MATCH (n:Vertex) RETURN n.k AS r")).isEmpty();

    // Both are reached by the same unlabelled-node query, and nothing else is.
    assertThat(rows("MATCH (n) WHERE size(labels(n)) = 0 RETURN n.k AS r"))
        .containsExactlyInAnyOrder("stripped", "born-plain");
  }

  // ---------------------------------------------------------------------------------------------------------
  // The counterweight: a real label named V or Vertex is written and read like any other, on every path
  // ---------------------------------------------------------------------------------------------------------

  // Regression: #6395
  @Test
  void vAndVertexBehaveAsOrdinaryLabelsOnEveryPath() {
    command("CREATE (:V {k:'v1'}), (:Vertex {k:'vx1'}), (:Other {k:'o1'})");

    assertThat(rows("MATCH (n:V) RETURN n.k AS r")).containsExactly("v1");
    assertThat(rows("MATCH (n:Vertex) RETURN n.k AS r")).containsExactly("vx1");
    assertThat(rows("MATCH (n:V|Vertex) RETURN n.k AS r")).containsExactlyInAnyOrder("v1", "vx1");
    assertThat(rows("MATCH (n) WHERE n:Other RETURN n.k AS r")).containsExactly("o1");

    command("MATCH (n:V {k:'v1'}) REMOVE n:V");
    assertThat(labelsOfSentinel("k", "v1")).isEmpty();
    assertThat(rows("MATCH (n:V) RETURN n.k AS r")).isEmpty();
  }

  // Regression: #6395
  @Test
  void theSentinelItselfIsNotWritableAsALabelViaCreate() {
    // Found in code review: CREATE (:`~NO_LABEL~`) bypasses the composite-name protection entirely, because a
    // single label is never run through isLabelComposite - it lands directly on the sentinel type, which
    // isBaseVertexTypeName then filters, reopening the exact V/Vertex collision this class exists to close under
    // a name a query merely has to spell correctly instead of guess.
    assertThatThrownBy(() -> command("CREATE (:`~NO_LABEL~` {k:'x'})"))
        .isInstanceOf(CommandSemanticException.class)
        .hasMessageContaining(Labels.NO_LABEL_TYPE);

    assertThat(rows("MATCH (n {k:'x'}) RETURN n.k AS r"))
        .as("the rejected CREATE must not have left a node behind")
        .isEmpty();
  }

  // Regression: #6395
  @Test
  void theSentinelItselfIsNotWritableAsALabelViaSet() {
    // A vertex already typed as the sentinel: SET-ing the same label it already carries is Cypher's ordinary
    // no-op (SET n:Existing on a vertex that already answers to Existing changes nothing), and instanceOf
    // correctly says an unlabelled vertex's own type already IS the sentinel - so this path never reaches
    // ensureCompositeType with a label list at all, and is the counterweight asserting that.
    command("CREATE (n {k:'already-unlabelled'})");
    command("MATCH (n {k:'already-unlabelled'}) SET n:`~NO_LABEL~`");
    assertThat(labelsOfSentinel("k", "already-unlabelled")).isEmpty();

    // A vertex that genuinely gains a new label: this is the path that must be rejected, since it is the one
    // that would otherwise build a composite naming the sentinel.
    command("CREATE (n:Foo {k:'x'})");

    assertThatThrownBy(() -> command("MATCH (n:Foo {k:'x'}) SET n:`~NO_LABEL~`"))
        .isInstanceOf(CommandSemanticException.class)
        .hasMessageContaining(Labels.NO_LABEL_TYPE);

    // The rejected SET must not have relabelled the node either.
    assertThat(labelsOfSentinel("k", "x")).containsExactly("Foo");
  }

  // Regression: #6395
  @Test
  void theSentinelItselfIsNotWritableAsALabelViaMerge() {
    assertThatThrownBy(() -> command("MERGE (n:`~NO_LABEL~` {k:'x'})"))
        .isInstanceOf(CommandSemanticException.class)
        .hasMessageContaining(Labels.NO_LABEL_TYPE);
  }

  private Object scalar(final String query) {
    try (final ResultSet resultSet = database.query("opencypher", query)) {
      return resultSet.next().getProperty("r");
    }
  }

  @SuppressWarnings("unchecked")
  private List<Object> labelsOfSentinel(final String matchProperty, final Object value) {
    try (final ResultSet resultSet = database.query("opencypher",
        "MATCH (n {" + matchProperty + ": $v}) RETURN labels(n) AS l", java.util.Map.of("v", value))) {
      final Result result = resultSet.next();
      return (List<Object>) result.getProperty("l");
    }
  }

  /*
   * Regression test for GitHub issue #8118, a follow-up to #8100: a relationship type carrying
   * {@link Labels#LABEL_SEPARATOR} ({@code ~}) is cosmetic on its own - an edge type is never composite - but it
   * collides with the vertex namespace ArcadeDB shares between vertex and edge types. Once an edge type named
   * e.g. {@code A~B} exists, the composite vertex type that the ordinary label set {@code [A, B]} computes can
   * never be created again, so {@code CREATE (n:A:B)} fails for good.
   * <p>
   * Every write path that can introduce a brand-new edge type now routes the name through
   * {@link Labels#requireUsableRelationshipTypeName}, guarded by {@code !schema.existsType(...)} so that writing to,
   * or indexing, an edge type that already exists keeps working regardless of its name.
   */
  // Regression: #8118
  @Test
  void createPatternRejectsARelationshipTypeCarryingTheSeparator() {
    assertThatThrownBy(() -> database.transaction(() ->
        database.command("opencypher", "CREATE (a:P {id:1})-[:`A~B`]->(b:P {id:2})").close()))
        .hasMessageContaining("~");
  }

  // Regression: #8118
  @Test
  void mergePatternRejectsARelationshipTypeCarryingTheSeparator() {
    database.transaction(() -> database.command("opencypher", "CREATE (:P {id:1}), (:P {id:2})").close());

    assertThatThrownBy(() -> database.transaction(() -> database.command("opencypher",
        "MATCH (a:P {id:1}), (b:P {id:2}) MERGE (a)-[:`A~B`]->(b)").close()))
        .hasMessageContaining("~");
  }

  // Regression: #8118
  @Test
  void mergeRelationshipProcedureRejectsARelationshipTypeCarryingTheSeparator() {
    database.transaction(() -> database.command("opencypher", "CREATE (:P {id:1}), (:P {id:2})").close());

    assertThatThrownBy(() -> database.transaction(() -> database.command("opencypher", """
        MATCH (a:P {id:1}), (b:P {id:2})
        CALL merge.relationship(a, 'A~B', {}, {}, b) YIELD rel
        RETURN rel
        """).close())).hasMessageContaining("~");
  }

  // Regression: #8118
  @Test
  void createIndexOnARelationshipTypeCarryingTheSeparatorIsRejected() {
    assertThatThrownBy(() -> database.transaction(() ->
        database.command("opencypher", "CREATE INDEX FOR ()-[r:`A~B`]-() ON (r.id)").close()))
        .hasMessageContaining("~");
  }

  // Regression: #8118
  @Test
  void createConstraintOnARelationshipTypeCarryingTheSeparatorIsRejected() {
    assertThatThrownBy(() -> database.transaction(() ->
        database.command("opencypher", "CREATE CONSTRAINT FOR ()-[r:`A~B`]-() REQUIRE r.id IS UNIQUE").close()))
        .hasMessageContaining("~");
  }

  // Regression: #8118
  /**
   * The whole point of the guard: once it refuses the colliding edge type, the composite vertex type for the
   * same label set must remain creatable.
   */
  @Test
  void theCompositeVertexTypeStaysCreatableAfterTheRelationshipTypeIsRejected() {
    assertThatThrownBy(() -> database.transaction(() ->
        database.command("opencypher", "CREATE (a:P {id:1})-[:`A~B`]->(b:P {id:2})").close()));

    database.transaction(() -> database.command("opencypher", "CREATE (n:A:B {id:9}) RETURN n").close());

    assertThat(database.getSchema().existsType("A~B")).isTrue();
    assertThat(database.getSchema().getType("A~B")).isInstanceOf(VertexType.class);
  }

  // Regression: #8118
  /**
   * The guard only applies on the path that creates a brand-new type. An edge type that already exists -
   * however it got its name - must remain fully usable: a second edge of the same type is not re-validated.
   */
  @Test
  void anAlreadyExistingRelationshipTypeCarryingTheSeparatorStaysUsable() {
    database.getSchema().createEdgeType("Pre~Existing");

    database.transaction(() -> database.command("opencypher",
        "CREATE (a:P {id:1})-[:`Pre~Existing`]->(b:P {id:2})").close());

    assertThat(database.countType("Pre~Existing", true)).isEqualTo(1);
  }

  /**
   * Regression test for issue #6363: {@code labels()} decided a vertex's labels from its supertypes, a rule written for
   * the synthetic {@code A~B} composite and wrong for every other shape, so a vertex of a type declared with
   * {@code EXTENDS} reported a label list that did not contain its own type - contradicting the very predicate that
   * matched it - and a {@code SET n:Extra} rebuilt the composite from that wrong list, relocating the vertex out of its
   * own subtype.
   * <p>
   * The invariant under test is Neo4j's: {@code L IN labels(n)} and {@code n:L} answer the same question, before and
   * after a label write. Type inheritance is an ArcadeDB extension - Neo4j has no subtypes - so the reference behaviour
   * to match is that a label a node answers to is a label it reports.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class LabelsInheritance {
    private Database database;

    @BeforeEach
    void setUp() {
      final DatabaseFactory factory = new DatabaseFactory("./target/databases/cypher-labels-inheritance-6363");
      if (factory.exists())
        factory.open().drop();
      database = factory.create();
      database.transaction(() -> {
        database.command("sql", "CREATE VERTEX TYPE Employee");
        database.command("sql", "CREATE VERTEX TYPE Manager EXTENDS Employee");
        database.command("sql", "INSERT INTO Manager SET k = 'm1'");
        database.command("sql", "INSERT INTO Employee SET k = 'e1'");
      });
    }

    @AfterEach
    void tearDown() {
      if (database != null) {
        database.drop();
        database = null;
      }
    }

    // Regression: #6363
    @Test
    void labelsReportsTheVertexOwnTypeAlongsideItsAncestors() {
      // Used to return ["Employee"]: the subtype's own name was dropped the moment the type had a supertype.
      assertThat(labels("MATCH (n {k:'m1'}) RETURN labels(n) AS l")).containsExactly("Employee", "Manager");
      assertThat(labels("MATCH (n {k:'e1'}) RETURN labels(n) AS l")).containsExactly("Employee");
    }

    // Regression: #6363
    @Test
    void everyReportedLabelIsAlsoMatchedAndEveryMatchedLabelIsReported() {
      // The contradiction the issue is about: the engine matched :Manager twice over and then reported a label
      // list without it.
      assertThat(count("MATCH (n:Manager) RETURN count(n) AS c")).isEqualTo(1);
      assertThat(count("MATCH (n) WHERE n:Manager RETURN count(n) AS c")).isEqualTo(1);
      assertThat(count("MATCH (n:Employee) RETURN count(n) AS c")).isEqualTo(2);
      assertThat(labels("MATCH (n {k:'m1'}) RETURN labels(n) AS l")).contains("Manager");
    }

    // Regression: #6363
    @Test
    void aTypeExtendingACompositeReportsTheLabelsItEncodesAndNotTheSyntheticName() {
      database.transaction(() -> database.command("opencypher", "CREATE (:Author:Topic {k:'b1'})"));
      database.command("sql", "CREATE VERTEX TYPE Special EXTENDS `Author~Topic`");
      database.transaction(() -> database.command("sql", "INSERT INTO Special SET k = 'sp1'"));

      // Used to return ["Author~Topic"], leaking an internal encoding and reporting neither label it encodes.
      assertThat(labels("MATCH (n {k:'sp1'}) RETURN labels(n) AS l")).containsExactly("Author", "Special", "Topic");
      // The plain composite is unchanged: its own name is the implementation detail, its supertypes are the labels.
      assertThat(labels("MATCH (n {k:'b1'}) RETURN labels(n) AS l")).containsExactly("Author", "Topic");
    }

    // Regression: #6363
    @Test
    void addingALabelToASubtypeVertexDoesNotCostItItsOwnType() {
      database.transaction(() -> database.command("opencypher", "MATCH (n:Manager) SET n:Extra"));

      // Was 0: the vertex had been moved to a freshly invented Employee~Extra and every :Manager query lost it.
      assertThat(count("MATCH (n:Manager) RETURN count(n) AS c")).isEqualTo(1);
      assertThat(count("MATCH (n:Employee) RETURN count(n) AS c")).isEqualTo(2);
      assertThat(count("MATCH (n:Extra) RETURN count(n) AS c")).isEqualTo(1);
      assertThat(labels("MATCH (n {k:'m1'}) RETURN labels(n) AS l")).containsExactly("Employee", "Extra", "Manager");
    }

    // Regression: #6363
    @Test
    void addingALabelTheVertexAlreadyAnswersToChangesNothing() {
      final String typeBefore = typeOf("m1");
      database.transaction(() -> database.command("opencypher", "MATCH (n:Manager) SET n:Employee"));

      assertThat(typeOf("m1")).isEqualTo(typeBefore);
      assertThat(labels("MATCH (n {k:'m1'}) RETURN labels(n) AS l")).containsExactly("Employee", "Manager");
      assertThat(count("MATCH (n:Manager) RETURN count(n) AS c")).isEqualTo(1);
    }

    // Regression: #6363
    @Test
    void removingAnOwnLabelFromASubtypeVertexKeepsTheInheritedOnes() {
      database.transaction(() -> database.command("opencypher", "MATCH (n:Manager) SET n:Extra"));
      database.transaction(() -> database.command("opencypher", "MATCH (n:Extra) REMOVE n:Extra"));

      assertThat(count("MATCH (n:Extra) RETURN count(n) AS c")).isEqualTo(0);
      assertThat(count("MATCH (n:Manager) RETURN count(n) AS c")).isEqualTo(1);
      assertThat(labels("MATCH (n {k:'m1'}) RETURN labels(n) AS l")).containsExactly("Employee", "Manager");
    }

    // Regression: #6363
    @Test
    void removingALabelTheVertexDoesNotHaveIsANoOp() {
      // The counterpart of the refusal below, and the line between them: a label the vertex does not answer to at all
      // is simply absent, so removing it does nothing and reports nothing - as in Neo4j. Only a label it DOES answer
      // to, and would keep answering to, is refused. Covers both an unknown label and one whose type exists but this
      // vertex is not of.
      database.transaction(() -> database.command("opencypher", "CREATE (:Extra {k:'x9'})"));
      final String typeBefore = typeOf("m1");

      assertThat(labelsRemoved("MATCH (n:Manager) REMOVE n:NotPresentAtAll")).isEqualTo(0);
      assertThat(labelsRemoved("MATCH (n:Manager) REMOVE n:Extra")).isEqualTo(0);

      assertThat(typeOf("m1")).isEqualTo(typeBefore);
      assertThat(labels("MATCH (n {k:'m1'}) RETURN labels(n) AS l")).containsExactly("Employee", "Manager");
      assertThat(count("MATCH (n:Manager) RETURN count(n) AS c")).isEqualTo(1);
      // The absent label did not get a type invented for it on the way past.
      assertThat(database.getSchema().getTypeOrNull("NotPresentAtAll")).isNull();
    }

    // Regression: #6363
    @Test
    void namingACompositeTypeItselfAsALabelToRemoveChangesNothing() {
      // The count asks instanceOf, which says yes to a vertex's own composite name, while that name is not one of
      // the labels the reduced type is rebuilt from - so it removes nothing. The unchanged-type guard is what keeps
      // that from being reported as a removal, and this pins the pairing so a refactor of either one cannot quietly
      // start counting a no-op as a change.
      database.transaction(() -> database.command("opencypher", "CREATE (:Author:Topic {k:'b1'})"));

      assertThat(labelsRemoved("MATCH (n {k:'b1'}) REMOVE n:`Author~Topic`")).isEqualTo(0);

      assertThat(typeOf("b1")).isEqualTo("Author~Topic");
      assertThat(labels("MATCH (n {k:'b1'}) RETURN labels(n) AS l")).containsExactly("Author", "Topic");
      assertThat(count("MATCH (n:Author) RETURN count(n) AS c")).isEqualTo(1);
    }

    // Regression: #6363
    @Test
    void removingAnInheritedLabelIsRefusedRatherThanSilentlyLyingAboutIt() {
      // Manager IS-A Employee in the schema: no type the vertex could be moved to answers 'no' to :Employee while
      // still answering 'yes' to :Manager. Saying so beats a no-op that leaves n:Employee true after REMOVE n:Employee.
      assertThatThrownBy(() -> database.transaction(() -> database.command("opencypher", "MATCH (n:Manager) REMOVE n:Employee")))
          .hasMessageContaining("Employee")
          .hasMessageContaining("Manager");

      assertThat(count("MATCH (n:Manager) RETURN count(n) AS c")).isEqualTo(1);
      assertThat(count("MATCH (n:Employee) RETURN count(n) AS c")).isEqualTo(2);
    }

    // Regression: #6363
    @Test
    void aPlainCompositeStillBehavesExactlyAsBefore() {
      database.transaction(() -> database.command("opencypher", "CREATE (:Author:Topic {k:'b1'})"));
      assertThat(labels("MATCH (n {k:'b1'}) RETURN labels(n) AS l")).containsExactly("Author", "Topic");

      database.transaction(() -> database.command("opencypher", "MATCH (n {k:'b1'}) SET n:Reader"));
      assertThat(labels("MATCH (n {k:'b1'}) RETURN labels(n) AS l")).containsExactly("Author", "Reader", "Topic");
      assertThat(typeOf("b1")).isEqualTo("Author~Reader~Topic");

      database.transaction(() -> database.command("opencypher", "MATCH (n {k:'b1'}) REMOVE n:Author"));
      assertThat(labels("MATCH (n {k:'b1'}) RETURN labels(n) AS l")).containsExactly("Reader", "Topic");
      assertThat(typeOf("b1")).isEqualTo("Reader~Topic");
      assertThat(count("MATCH (n:Author) RETURN count(n) AS c")).isEqualTo(0);
    }

    // Regression: #6363
    @Test
    void mergeOnCreateSetOfALabelKeepsTheSubtypeToo() {
      database.transaction(() -> database.command("opencypher", "MERGE (n:Manager {k:'m1'}) ON MATCH SET n:Extra"));

      assertThat(count("MATCH (n:Manager) RETURN count(n) AS c")).isEqualTo(1);
      assertThat(labels("MATCH (n {k:'m1'}) RETURN labels(n) AS l")).containsExactly("Employee", "Extra", "Manager");
    }

    // Regression: #6363
    @Test
    void aLabelThatHappensToBeSpelledLikeTheBaseVertexTypeIsStillALabel() {
      // 'V' is the type an unlabelled node lands in, and it is also a label a query may write - the openCypher TCK
      // writes it, in (b:U:V:W:X:Y:Z). Only the node's OWN type answers "no labels"; a supertype called V is a label
      // the node was given and answers to.
      database.transaction(() -> database.command("opencypher", "CREATE (:U:V:W {k:'v1'})"));

      assertThat(labels("MATCH (n {k:'v1'}) RETURN labels(n) AS l")).containsExactly("U", "V", "W");
      assertThat(count("MATCH (n:V) RETURN count(n) AS c")).isEqualTo(1);
    }

    // Regression: #6363
    @Test
    void aUserTypeWhoseNameMerelyContainsTheSeparatorKeepsIt() {
      // Whether a type is a composite is decided structurally - its name is exactly the sorted, joined names of its
      // own supertypes - and not by looking for a tilde. Under the name heuristic alone, a type somebody created and
      // called 'a~b' would have lost its own name from labels() AND from the set a relabelling rebuilds it out of,
      // which would have moved the vertex out of it on the next SET.
      database.command("sql", "CREATE VERTEX TYPE `a~b` EXTENDS Employee");
      database.transaction(() -> database.command("sql", "INSERT INTO `a~b` SET k = 'x1'"));

      assertThat(labels("MATCH (n {k:'x1'}) RETURN labels(n) AS l")).containsExactly("Employee", "a~b");

      database.transaction(() -> database.command("opencypher", "MATCH (n {k:'x1'}) SET n:Extra"));
      assertThat(count("MATCH (n:`a~b`) RETURN count(n) AS c")).isEqualTo(1);
      assertThat(labels("MATCH (n {k:'x1'}) RETURN labels(n) AS l")).containsExactly("Employee", "Extra", "a~b");
    }

    // Regression: #6363
    @Test
    void aLabelNamedTwiceInOneClauseIsCountedOnce() {
      // A label is set membership, not a count: naming it twice adds or removes it once, and the reported
      // labels-added / labels-removed have to say so. ArcadeDB already deduplicates the type the write lands on
      // (Labels.ensureCompositeType), so only the counters could disagree.
      database.transaction(() -> database.command("opencypher", "MATCH (n:Manager) SET n:Extra:Extra"));
      assertThat(labelsAdded("MATCH (n:Manager) SET n:Another:Another")).isEqualTo(1);

      assertThat(labelsRemoved("MATCH (n:Manager) REMOVE n:Extra:Extra")).isEqualTo(1);
      assertThat(count("MATCH (n:Extra) RETURN count(n) AS c")).isEqualTo(0);
      assertThat(count("MATCH (n:Manager) RETURN count(n) AS c")).isEqualTo(1);
    }

    // Regression: #6363
    @Test
    void anUnlabelledVertexStillReportsNoLabels() {
      database.transaction(() -> database.command("opencypher", "CREATE ({k:'u1'})"));
      assertThat(labels("MATCH (n {k:'u1'}) RETURN labels(n) AS l")).isEmpty();
    }

    @SuppressWarnings("unchecked")
    private List<String> labels(final String query) {
      try (final ResultSet rs = database.query("opencypher", query)) {
        assertThat(rs.hasNext()).isTrue();
        return (List<String>) rs.next().getProperty("l");
      }
    }

    private long count(final String query) {
      try (final ResultSet rs = database.query("opencypher", query)) {
        assertThat(rs.hasNext()).isTrue();
        return ((Number) rs.next().getProperty("c")).longValue();
      }
    }

    private int labelsAdded(final String command) {
      return writeStatistic(command, QueryStatistics::getLabelsAdded);
    }

    private int labelsRemoved(final String command) {
      return writeStatistic(command, QueryStatistics::getLabelsRemoved);
    }

    private int writeStatistic(final String command, final ToIntFunction<QueryStatistics> reader) {
      final int[] value = new int[] { -1 };
      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher", command)) {
          while (rs.hasNext())
            rs.next();
          value[0] = rs.getStatistics().map(reader::applyAsInt).orElse(-1);
        }
      });
      return value[0];
    }

    private String typeOf(final String key) {
      try (final ResultSet rs = database.query("opencypher", "MATCH (n {k:'" + key + "'}) RETURN n AS n")) {
        assertThat(rs.hasNext()).isTrue();
        return rs.next().<Document>getProperty("n").getTypeName();
      }
    }
  }

  /**
   * Regression test for issue #6843: a {@code REMOVE n:Subtype} on a vertex whose type was declared with
   * {@code EXTENDS} left the node with no label at all.
   * <p>
   * The reduced type was rebuilt from the vertex's OWN labels, which for {@code Cust_Agent EXTENDS Entity} is
   * {@code [Cust_Agent]} alone. Take {@code Cust_Agent} away and that set is empty, so the vertex was moved to the
   * unlabelled sentinel type - dropping {@code Entity}, a label the clause never named and one the node answered to
   * a moment earlier. The user's whole point in writing {@code SET n:Entity REMOVE n:Cust_Agent} was to keep the base
   * label, and the query silently did the opposite.
   * <p>
   * The invariant under test is Neo4j's, the same one issue #6363 pinned for the other direction:
   * {@code labels(n)} after {@code REMOVE n:A} is {@code labels(n)} before it, minus {@code A} - never minus more.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class SubtypeLabelTransition {
    private Database database;

    @BeforeEach
    void setUp() {
      final DatabaseFactory factory = new DatabaseFactory("./target/databases/cypher-subtype-label-transition-6843");
      if (factory.exists())
        factory.open().drop();
      database = factory.create();
      database.transaction(() -> {
        database.command("sql", "CREATE VERTEX TYPE Entity");
        database.command("sql", "CREATE VERTEX TYPE Cust_Agent EXTENDS Entity");
        database.command("sql", "CREATE VERTEX TYPE EntityType");
        database.command("sql", "CREATE EDGE TYPE INSTANCE");
        database.command("sql", "INSERT INTO Cust_Agent SET project_id = 'p1', name = 'a1', class_iris = ['keep','drop']");
        database.command("sql", "INSERT INTO EntityType SET name = 'et1', id = 't1'");
        database.command("sql",
            "CREATE EDGE INSTANCE FROM (SELECT FROM Cust_Agent WHERE name = 'a1') TO (SELECT FROM EntityType WHERE name = 'et1')");
      });
    }

    @AfterEach
    void tearDown() {
      if (database != null) {
        database.drop();
        database = null;
      }
    }

    // Regression: #6843
    @Test
    void removingTheSubtypeLabelKeepsTheInheritedBaseLabel() {
      // The reduced form from the issue. Was: type '~NO_LABEL~', labels [] - the node stopped being an Entity.
      database.transaction(() -> database.command("opencypher",
          "MATCH (entity:`Cust_Agent` {project_id: 'p1'}) SET entity:`Entity` REMOVE entity:`Cust_Agent` RETURN entity"));

      assertThat(typeOf("a1")).isEqualTo("Entity");
      assertThat(labels("MATCH (n {name:'a1'}) RETURN labels(n) AS l")).containsExactly("Entity");
      assertThat(count("MATCH (n:Entity) RETURN count(n) AS c")).isEqualTo(1);
      assertThat(count("MATCH (n:Cust_Agent) RETURN count(n) AS c")).isEqualTo(0);
    }

    // Regression: #6843
    @Test
    void theTransitionKeepsPropertiesAndConnectedEdges() {
      database.transaction(() -> database.command("opencypher",
          "MATCH (entity:`Cust_Agent` {project_id: 'p1'}) SET entity:`Entity` REMOVE entity:`Cust_Agent`"));

      assertThat(count("MATCH (n:Entity {project_id:'p1'}) RETURN count(n) AS c")).isEqualTo(1);
      assertThat(count("MATCH (:Entity {name:'a1'})-[:INSTANCE]->(:EntityType {id:'t1'}) RETURN count(*) AS c")).isEqualTo(1);
    }

    // Regression: #6843
    @Test
    void theBatchQueryFromTheIssueLeavesEveryVertexAnEntity() {
      database.transaction(() -> {
        for (int i = 0; i < 5; i++)
          database.command("sql",
              "INSERT INTO Cust_Agent SET project_id = 'p1', name = 'b" + i + "', class_iris = ['keep','drop']");
        database.command("sql",
            "CREATE EDGE INSTANCE FROM (SELECT FROM Cust_Agent WHERE name LIKE 'b%') TO (SELECT FROM EntityType WHERE name = 'et1')");
        // An edge between two vertices that are BOTH relabelled by the same clause: the second row must follow the
        // first row's rewrite instead of touching the record it displaced (issues #6312 / #6313).
        database.command("sql",
            "CREATE EDGE INSTANCE FROM (SELECT FROM Cust_Agent WHERE name = 'b0') TO (SELECT FROM Cust_Agent WHERE name = 'b1')");
      });

      database.transaction(() -> database.command("opencypher", """
          MATCH (entity:`Cust_Agent` {project_id: 'p1'})
          WITH entity LIMIT 100
          OPTIONAL MATCH (entity)-[instance:`INSTANCE`]->(entity_type:`EntityType` {id: 't1'})
          DELETE instance
          SET entity.class_iris = [ class_iri IN entity.class_iris WHERE class_iri <> 'drop' ]
          SET entity:`Entity`
          REMOVE entity:`Cust_Agent`
          """));

      assertThat(count("MATCH (n:Cust_Agent) RETURN count(n) AS c")).isEqualTo(0);
      assertThat(count("MATCH (n:Entity {project_id:'p1'}) RETURN count(n) AS c")).isEqualTo(6);
      assertThat(labels("MATCH (n {name:'b0'}) RETURN labels(n) AS l")).containsExactly("Entity");
      // The property rewrite in the same clause survived the type move.
      assertThat(labels("MATCH (n {name:'b0'}) RETURN n.class_iris AS l")).containsExactly("keep");
      // The edge the clause deleted is gone; the one it did not name still connects the two relabelled vertices.
      assertThat(count("MATCH (:Entity)-[:INSTANCE]->(:EntityType) RETURN count(*) AS c")).isEqualTo(0);
      assertThat(count("MATCH (:Entity {name:'b0'})-[:INSTANCE]->(:Entity {name:'b1'}) RETURN count(*) AS c")).isEqualTo(1);
    }

    // Regression: #6843
    @Test
    void onlyTheNamedLabelIsCountedAsRemoved() {
      // Entity is kept, not removed: it must not be counted, and Cust_Agent must be.
      assertThat(labelsRemoved("MATCH (entity:`Cust_Agent`) REMOVE entity:`Cust_Agent`")).isEqualTo(1);
      assertThat(labels("MATCH (n {name:'a1'}) RETURN labels(n) AS l")).containsExactly("Entity");
    }

    // Regression: #6843
    @Test
    void aDeeperHierarchyKeepsTheNearestSurvivingAncestorOnly() {
      database.command("sql", "CREATE VERTEX TYPE Middle EXTENDS Entity");
      database.command("sql", "CREATE VERTEX TYPE Leaf EXTENDS Middle");
      database.transaction(() -> database.command("sql", "INSERT INTO Leaf SET name = 'l1'"));

      database.transaction(() -> database.command("opencypher", "MATCH (n:Leaf) REMOVE n:Leaf"));

      // Middle already implies Entity, so the rebuilt type is Middle and not an Entity~Middle that would have
      // flattened the EXTENDS chain (issue #6363).
      assertThat(typeOf("l1")).isEqualTo("Middle");
      assertThat(labels("MATCH (n {name:'l1'}) RETURN labels(n) AS l")).containsExactly("Entity", "Middle");
    }

    // Regression: #6843
    @Test
    void aTypeWithSeveralDirectSupertypesKeepsBothBranches() {
      // A diamond declared with EXTENDS rather than with a ~ composite: Bottom IS-A both Left and Right, and both of
      // those IS-A Entity. Removing Bottom has to keep BOTH branches - reducing to one of them, or collapsing to the
      // shared Entity, would cost the vertex a label the clause never named, which is the whole point of the fix.
      database.command("sql", "CREATE VERTEX TYPE Left EXTENDS Entity");
      database.command("sql", "CREATE VERTEX TYPE Right EXTENDS Entity");
      database.command("sql", "CREATE VERTEX TYPE Bottom EXTENDS Left, Right");
      database.transaction(() -> database.command("sql", "INSERT INTO Bottom SET name = 'd1'"));

      database.transaction(() -> database.command("opencypher", "MATCH (n:Bottom) REMOVE n:Bottom"));

      // Entity is implied by both survivors and must not be named alongside them.
      assertThat(typeOf("d1")).isEqualTo("Left~Right");
      assertThat(labels("MATCH (n {name:'d1'}) RETURN labels(n) AS l")).containsExactly("Entity", "Left", "Right");
      assertThat(count("MATCH (n:Entity {name:'d1'}) RETURN count(n) AS c")).isEqualTo(1);
    }

    // Regression: #6843
    @Test
    void twoIndependentInheritanceChainsBothSurviveTheRemoval() {
      // Same shape, but the two branches share no ancestor: the reduction has to keep the two most specific labels
      // and drop the two roots they each already imply.
      database.command("sql", "CREATE VERTEX TYPE RootA");
      database.command("sql", "CREATE VERTEX TYPE RootB");
      database.command("sql", "CREATE VERTEX TYPE MidA EXTENDS RootA");
      database.command("sql", "CREATE VERTEX TYPE MidB EXTENDS RootB");
      database.command("sql", "CREATE VERTEX TYPE Both EXTENDS MidA, MidB");
      database.transaction(() -> database.command("sql", "INSERT INTO Both SET name = 'i1'"));

      database.transaction(() -> database.command("opencypher", "MATCH (n:Both) REMOVE n:Both"));

      assertThat(typeOf("i1")).isEqualTo("MidA~MidB");
      assertThat(labels("MATCH (n {name:'i1'}) RETURN labels(n) AS l"))
          .containsExactly("MidA", "MidB", "RootA", "RootB");
    }

    // Regression: #6843
    @Test
    void removingEveryLabelOfTheChainStillLeavesTheNodeUnlabelled() {
      database.transaction(
          () -> database.command("opencypher", "MATCH (n:Cust_Agent) REMOVE n:Cust_Agent:Entity"));

      assertThat(typeOf("a1")).isEqualTo(Labels.NO_LABEL_TYPE);
      assertThat(labels("MATCH (n {name:'a1'}) RETURN labels(n) AS l")).isEmpty();
    }

    // Regression: #6843
    @Test
    void removingOnlyTheInheritedLabelIsStillRefused() {
      // The counterpart the fix must not weaken: Cust_Agent IS-A Entity, so no type the vertex could be moved to
      // answers 'no' to :Entity while still answering 'yes' to :Cust_Agent.
      assertThatThrownBy(
          () -> database.transaction(() -> database.command("opencypher", "MATCH (n:Cust_Agent) REMOVE n:Entity")))
          .hasMessageContaining("Entity")
          .hasMessageContaining("Cust_Agent");

      assertThat(typeOf("a1")).isEqualTo("Cust_Agent");
    }

    // Regression: #6843
    @Test
    void aMultiLabelSubtypeVertexKeepsItsSubtypeWhenTheExtraLabelGoes() {
      database.transaction(() -> database.command("opencypher", "MATCH (n:Cust_Agent {name:'a1'}) SET n:Extra"));
      assertThat(typeOf("a1")).isEqualTo("Cust_Agent~Extra");

      database.transaction(() -> database.command("opencypher", "MATCH (n {name:'a1'}) REMOVE n:Extra"));

      assertThat(typeOf("a1")).isEqualTo("Cust_Agent");
      assertThat(labels("MATCH (n {name:'a1'}) RETURN labels(n) AS l")).containsExactly("Cust_Agent", "Entity");
    }

    private int labelsRemoved(final String command) {
      final int[] value = new int[] { -1 };
      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher", command)) {
          while (rs.hasNext())
            rs.next();
          value[0] = rs.getStatistics().map(QueryStatistics::getLabelsRemoved).orElse(-1);
        }
      });
      return value[0];
    }

    private String typeOf(final String name) {
      try (final ResultSet rs = database.query("opencypher", "MATCH (n {name:'" + name + "'}) RETURN n")) {
        final Document doc = (Document) rs.next().getProperty("n");
        return doc.getTypeName();
      }
    }

    @SuppressWarnings("unchecked")
    private List<String> labels(final String cypher) {
      try (final ResultSet rs = database.query("opencypher", cypher)) {
        return (List<String>) rs.next().getProperty("l");
      }
    }

    private int count(final String cypher) {
      try (final ResultSet rs = database.query("opencypher", cypher)) {
        return ((Number) rs.next().getProperty("c")).intValue();
      }
    }
  }

  /**
   * Regression test for issue #5194: using an existing schema type in a Cypher context requiring the
   * other graph-element kind (vertex type as relationship type or edge type as node label) leaked raw
   * Java {@link ClassCastException} details instead of a clean, user-facing behavior.
   * <p>
   * Reference semantics (Neo4j keeps node labels and relationship types in separate namespaces):
   * <ul>
   *   <li>MATCH with a kind-mismatched name matches nothing (0 rows), same as a non-existent type.</li>
   *   <li>CREATE with a kind-mismatched name cannot succeed in ArcadeDB's shared type namespace, so it
   *       must fail with a clean schema validation error, never an internal cast failure.</li>
   * </ul>
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class TypeKindMismatch {
    private Database database;

    @BeforeEach
    void setup() {
      database = new DatabaseFactory("./target/databases/cypherkind5194").create();

      database.transaction(() -> {
        // 'SharedCollision' exists only as a vertex type; 'EdgeOnlyType' only as an edge type
        database.command("opencypher", "CREATE (:SharedCollision {v:1})");
        database.command("opencypher", """
            CREATE
              (a:VertexA {v:1}),
              (b:VertexB {v:2}),
              (a)-[:EdgeOnlyType {w:1}]->(b)
            """);
      });
    }

    @AfterEach
    void teardown() {
      if (database != null)
        database.drop();
    }

    // Regression: #5194
    @Test
    void createRelationshipWithVertexTypeNameFailsWithCleanError() {
      final Throwable thrown = catchThrowable(() -> database.transaction(() -> database.command("opencypher", """
          MATCH (a:SharedCollision)
          CREATE (a)-[:SharedCollision]->(:TargetCollision {v:2})
          RETURN 1 AS ok
          """)));

      assertThat(thrown).isNotNull();
      assertMessageChainIsClean(thrown, "SharedCollision");
    }

    // Regression: #5194
    @Test
    void mergeRelationshipWithVertexTypeNameFailsWithCleanError() {
      final Throwable thrown = catchThrowable(() -> database.transaction(() -> database.command("opencypher", """
          MATCH (a:SharedCollision)
          MERGE (a)-[:SharedCollision]->(:TargetCollision {v:2})
          RETURN 1 AS ok
          """)));

      assertThat(thrown).isNotNull();
      assertMessageChainIsClean(thrown, "SharedCollision");
    }

    // Regression: #5194
    @Test
    void matchNodeWithEdgeTypeNameReturnsZero() {
      database.transaction(() -> {
        final ResultSet rs = database.query("opencypher", "MATCH (a:EdgeOnlyType) RETURN count(a) AS cnt");
        assertThat(rs.hasNext()).isTrue();
        assertThat((Long) rs.next().getProperty("cnt")).isEqualTo(0L);
      });
    }

    // Regression: #5194
    @Test
    void matchNodeWithEdgeTypeNameAndPropertyFilterReturnsZero() {
      database.transaction(() -> {
        final ResultSet rs = database.query("opencypher", "MATCH (a:EdgeOnlyType {w:1}) RETURN count(a) AS cnt");
        assertThat(rs.hasNext()).isTrue();
        assertThat((Long) rs.next().getProperty("cnt")).isEqualTo(0L);
      });
    }

    // Regression: #5194
    @Test
    void matchRelationshipWithVertexTypeNameReturnsZero() {
      database.transaction(() -> {
        final ResultSet rs = database.query("opencypher", "MATCH ()-[r:SharedCollision]->() RETURN count(r) AS cnt");
        assertThat(rs.hasNext()).isTrue();
        assertThat((Long) rs.next().getProperty("cnt")).isEqualTo(0L);
      });
    }

    // Regression: #5194
    @Test
    void createNodeWithEdgeTypeNameFailsWithCleanError() {
      final Throwable thrown = catchThrowable(
          () -> database.transaction(() -> database.command("opencypher", "CREATE (:EdgeOnlyType {v:9})")));

      assertThat(thrown).isNotNull();
      assertMessageChainIsClean(thrown, "EdgeOnlyType");
    }

    // Regression: #5194
    @Test
    void sqlCreateEdgeWithVertexTypeNameFailsWithCleanError() {
      final Throwable thrown = catchThrowable(() -> database.transaction(() -> database.command("sql",
          "CREATE EDGE SharedCollision FROM (SELECT FROM VertexA) TO (SELECT FROM VertexB)")));

      assertThat(thrown).isNotNull();
      assertMessageChainIsClean(thrown, "SharedCollision");
    }

    // Regression: #5194
    @Test
    void controlQueriesStillWork() {
      database.transaction(() -> {
        ResultSet rs = database.query("opencypher", "MATCH (a:VertexA) RETURN count(a) AS cnt");
        assertThat((Long) rs.next().getProperty("cnt")).isEqualTo(1L);

        rs = database.query("opencypher", "MATCH (a:NoSuchType) RETURN count(a) AS cnt");
        assertThat((Long) rs.next().getProperty("cnt")).isEqualTo(0L);

        rs = database.command("opencypher", "CREATE (a:ControlNode {v:1})-[:ControlEdge]->(b:ControlNode {v:2}) RETURN 1 AS ok");
        assertThat(((Number) rs.next().getProperty("ok")).intValue()).isEqualTo(1);
      });
    }

    /**
     * The error must mention the offending type name and must not leak internal Java class names or
     * raw ClassCastException wording anywhere in the exception chain.
     */
    private static void assertMessageChainIsClean(final Throwable thrown, final String typeName) {
      boolean mentionsType = false;
      for (Throwable t = thrown; t != null; t = t.getCause()) {
        assertThat(t).isNotInstanceOf(ClassCastException.class);
        final String msg = t.getMessage();
        if (msg == null)
          continue;
        assertThat(msg).doesNotContain("cannot be cast", "ClassCastException", "LocalVertexType", "LocalEdgeType");
        if (msg.contains(typeName))
          mentionsType = true;
      }
      assertThat(mentionsType).isTrue();
    }
  }
}
