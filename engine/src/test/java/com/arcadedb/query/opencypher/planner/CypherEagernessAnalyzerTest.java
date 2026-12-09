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
package com.arcadedb.query.opencypher.planner;

import com.arcadedb.query.opencypher.ast.ClauseEntry;
import com.arcadedb.query.opencypher.ast.CreateClause;
import com.arcadedb.query.opencypher.ast.DeleteClause;
import com.arcadedb.query.opencypher.ast.Direction;
import com.arcadedb.query.opencypher.ast.ForeachClause;
import com.arcadedb.query.opencypher.ast.LiteralExpression;
import com.arcadedb.query.opencypher.ast.MatchClause;
import com.arcadedb.query.opencypher.ast.MergeClause;
import com.arcadedb.query.opencypher.ast.NodePattern;
import com.arcadedb.query.opencypher.ast.PathPattern;
import com.arcadedb.query.opencypher.ast.RemoveClause;
import com.arcadedb.query.opencypher.ast.RelationshipPattern;
import com.arcadedb.query.opencypher.ast.SetClause;
import org.junit.jupiter.api.Test;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Unit coverage for the shape comparison behind the eager read/write barrier of issue #7171.
 * <p>
 * {@code CypherEagerWriteRegressionTest.EagerWriteBarrier} pins the observable behaviour through whole queries; this
 * pins the decision itself, so a change to one rule (label matching, an untyped relationship pattern,
 * skipping an already-bound variable, the aggregation and barrier resets) says which rule it broke.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class CypherEagernessAnalyzerTest {
  private static final Set<String> NOTHING_BOUND = Set.of();

  @Test
  void aWriteWithNoReadAheadOfItNeedsNoBarrier() {
    final CypherEagernessAnalyzer analyzer = new CypherEagernessAnalyzer();

    assertThat(analyzer.hasPendingRead()).isFalse();
    assertThat(analyzer.needsBarrier(createOf(node("Log", "x")), NOTHING_BOUND)).isFalse();
    assertThat(analyzer.needsBarrierForWriteProcedure()).isFalse();
  }

  @Test
  void creatingALabelThatIsBeingScannedConflicts() {
    final CypherEagernessAnalyzer analyzer = new CypherEagernessAnalyzer();
    analyzer.observeRead(matchOf(node("Person", "n")));

    assertThat(analyzer.needsBarrier(createOf(node("Person", null)), NOTHING_BOUND)).isTrue();
    assertThat(analyzer.needsBarrier(createOf(node("Company", null)), NOTHING_BOUND)).isFalse();
  }

  @Test
  void anUnlabelledReadPatternIsFedByAnyCreatedVertex() {
    final CypherEagernessAnalyzer analyzer = new CypherEagernessAnalyzer();
    analyzer.observeRead(matchOf(node(null, "n")));

    assertThat(analyzer.needsBarrier(createOf(node("Anything", null)), NOTHING_BOUND)).isTrue();
  }

  @Test
  void anUntypedRelationshipPatternIsFedByAnyCreatedEdge() {
    final CypherEagernessAnalyzer analyzer = new CypherEagernessAnalyzer();
    analyzer.observeRead(matchOf(path(node("A", "a"), relationship(null, "r"), node("B", "b"))));

    // Both endpoints are already bound, so only the edge counts - and an untyped [r] matches it.
    assertThat(analyzer.needsBarrier(mergeOf(path(node(null, "a"), relationship("rt2", null), node(null, "b"))),
        Set.of("a", "b"))).isTrue();
  }

  @Test
  void aRelationshipTypeNoPatternReadsDoesNotConflict() {
    final CypherEagernessAnalyzer analyzer = new CypherEagernessAnalyzer();
    analyzer.observeRead(matchOf(path(node("A", "a"), relationship("KNOWS", "r"), node("B", "b"))));

    assertThat(analyzer.needsBarrier(createOf(path(node(null, "a"), relationship("SCORED", null), node(null, "b"))),
        Set.of("a", "b"))).isFalse();
  }

  @Test
  void anAlreadyBoundNodeIsAReferenceNotACreation() {
    final CypherEagernessAnalyzer analyzer = new CypherEagernessAnalyzer();
    analyzer.observeRead(matchOf(node("A", "a")));
    analyzer.observeRead(matchOf(node("B", "b")));

    final CreateClause create = createOf(path(node(null, "a"), relationship("R", null), node(null, "b")));
    assertThat(analyzer.needsBarrier(create, Set.of("a", "b")))
        .as("no vertex is created and R is read by no pattern")
        .isFalse();
    assertThat(analyzer.needsBarrier(create, NOTHING_BOUND))
        .as("unbound, the same unlabelled nodes would be fresh vertices")
        .isTrue();
  }

  @Test
  void aWriteProcedureConflictsWithAnyReadAtAll() {
    final CypherEagernessAnalyzer analyzer = new CypherEagernessAnalyzer();
    analyzer.observeRead(matchOf(node("Person", "n")));

    assertThat(analyzer.needsBarrierForWriteProcedure()).isTrue();
  }

  @Test
  void aForeachIsWeighedByWhatItsBodyWrites() {
    final CypherEagernessAnalyzer analyzer = new CypherEagernessAnalyzer();
    analyzer.observeRead(matchOf(node("Person", "n")));

    assertThat(analyzer.needsBarrier(foreachCreating(node("Person", null)), NOTHING_BOUND)).isTrue();
    assertThat(analyzer.needsBarrier(foreachCreating(node("Untouched", null)), NOTHING_BOUND)).isFalse();
    assertThat(analyzer.needsBarrier(emptyForeach(), NOTHING_BOUND)).as("an empty body writes nothing").isFalse();
  }

  /**
   * A body that only updates existing entities creates nothing, so it can add no row to an enumeration.
   * Property and label writes are a different hazard class and deliberately out of this barrier's scope -
   * see the note on {@link CypherEagernessAnalyzer}.
   */
  @Test
  void aForeachBodyThatOnlyUpdatesNeedsNoBarrier() {
    final CypherEagernessAnalyzer analyzer = new CypherEagernessAnalyzer();
    analyzer.observeRead(matchOf(node("Person", "n")));

    assertThat(analyzer.needsBarrier(foreachSetting(), NOTHING_BOUND)).isFalse();
    assertThat(analyzer.needsBarrier(foreachRemoving(), NOTHING_BOUND)).isFalse();
  }

  @Test
  void aNestedForeachBodyIsWeighedToo() {
    final CypherEagernessAnalyzer analyzer = new CypherEagernessAnalyzer();
    analyzer.observeRead(matchOf(node("Person", "n")));

    assertThat(analyzer.needsBarrier(foreachNesting(foreachCreating(node("Person", null))), NOTHING_BOUND)).isTrue();
  }

  @Test
  void anAggregatingWithClosesTheEnumerationsBehindIt() {
    final CypherEagernessAnalyzer analyzer = new CypherEagernessAnalyzer();
    analyzer.observeRead(matchOf(node("Person", "n")));
    analyzer.observeAggregationBoundary();

    assertThat(analyzer.hasPendingRead()).isFalse();
    assertThat(analyzer.needsBarrier(createOf(node("Person", null)), NOTHING_BOUND)).isFalse();
  }

  @Test
  void aPlantedBarrierSpendsTheReadFootprint() {
    final CypherEagernessAnalyzer analyzer = new CypherEagernessAnalyzer();
    analyzer.observeRead(matchOf(node("Person", "n")));

    assertThat(analyzer.needsBarrier(createOf(node("Person", null)), NOTHING_BOUND)).isTrue();
    analyzer.observeBarrier();
    assertThat(analyzer.needsBarrier(createOf(node("Person", null)), NOTHING_BOUND))
        .as("the barrier already drained what the second write could have fed")
        .isFalse();

    analyzer.observeRead(matchOf(node("Person", "m")));
    assertThat(analyzer.needsBarrier(createOf(node("Person", null)), NOTHING_BOUND))
        .as("a later MATCH re-opens an enumeration")
        .isTrue();
  }

  // Issue #14502: a DELETE after a MERGE that runs once per row, and a MATCH after a DELETE

  @Test
  void aDeleteAfterAMergeThatRunsPerRowNeedsABarrier() {
    final CypherEagernessAnalyzer analyzer = new CypherEagernessAnalyzer();

    assertThat(analyzer.needsBarrierAfterMerge(deleteOf("r"))).as("no MERGE before it").isFalse();
    analyzer.observeMergeRead(mergeOf(new PathPattern(node("A", "a"))));

    assertThat(analyzer.needsBarrierAfterMerge(deleteOf("r"))).isTrue();
    assertThat(analyzer.needsBarrierAfterMerge(new DeleteClause(List.of(), false))).as("a DELETE that deletes nothing").isFalse();
  }

  @Test
  void aBarrierOrAnAggregationSpendsTheMergeAheadOfADelete() {
    final CypherEagernessAnalyzer analyzer = new CypherEagernessAnalyzer();
    analyzer.observeMergeRead(mergeOf(new PathPattern(node("A", "a"))));
    analyzer.observeBarrier();
    assertThat(analyzer.needsBarrierAfterMerge(deleteOf("a"))).isFalse();

    analyzer.observeMergeRead(mergeOf(new PathPattern(node("A", "a"))));
    analyzer.observeAggregationBoundary();
    assertThat(analyzer.needsBarrierAfterMerge(deleteOf("a"))).isFalse();
  }

  @Test
  void aMatchThatScansAfterADeleteNeedsABarrier() {
    final CypherEagernessAnalyzer analyzer = new CypherEagernessAnalyzer();
    assertThat(analyzer.needsBarrierForDeletedReads(matchOf(node("A", "b")), NOTHING_BOUND)).as("no DELETE before it").isFalse();

    analyzer.observeDeletion(deleteOf("a"));

    assertThat(analyzer.needsBarrierForDeletedReads(matchOf(node("A", "b")), NOTHING_BOUND)).isTrue();
    assertThat(analyzer.needsBarrierForDeletedReads(matchOf(node(null, "b")), NOTHING_BOUND)).isTrue();
    assertThat(analyzer.needsBarrierForDeletedReads(matchOf(path(node("A", "a"), relationship("R", null), node("B", "b"))), Set.of("a", "b")))
        .as("a relationship is read even between bound nodes")
        .isTrue();
  }

  @Test
  void aMatchOfBoundNodesOnlyAfterADeleteReadsNothingNew() {
    final CypherEagernessAnalyzer analyzer = new CypherEagernessAnalyzer();
    analyzer.observeDeletion(deleteOf("a"));

    assertThat(analyzer.needsBarrierForDeletedReads(matchOf(node("A", "a")), Set.of("a"))).isFalse();
  }

  @Test
  void aDeleteThatDeletesNothingOrWasDrainedLeavesTheMatchStreaming() {
    final CypherEagernessAnalyzer analyzer = new CypherEagernessAnalyzer();
    analyzer.observeDeletion(new DeleteClause(List.of(), false));
    assertThat(analyzer.needsBarrierForDeletedReads(matchOf(node("A", "b")), NOTHING_BOUND)).isFalse();

    analyzer.observeDeletion(deleteOf("a"));
    analyzer.observeBarrier();
    assertThat(analyzer.needsBarrierForDeletedReads(matchOf(node("A", "b")), NOTHING_BOUND)).isFalse();

    analyzer.observeDeletion(deleteOf("a"));
    analyzer.observeAggregationBoundary();
    assertThat(analyzer.needsBarrierForDeletedReads(matchOf(node("A", "b")), NOTHING_BOUND)).isFalse();
  }

  // Issue #15226: any clause that reads the graph per row after a DELETE, not only a MATCH

  @Test
  void aMergeLookupAfterADeleteNeedsABarrierButACreateDoesNot() {
    final CypherEagernessAnalyzer analyzer = new CypherEagernessAnalyzer();
    final ClauseEntry merge = new ClauseEntry(ClauseEntry.ClauseType.MERGE, mergeOf(new PathPattern(node("A", "b"))), 0);
    final ClauseEntry create = new ClauseEntry(ClauseEntry.ClauseType.CREATE, createOf(node("A", "b")), 0);
    final ClauseEntry boundMerge = new ClauseEntry(ClauseEntry.ClauseType.MERGE, mergeOf(new PathPattern(node("A", "a"))), 0);
    assertThat(analyzer.needsBarrierForDeletedReads(merge, NOTHING_BOUND)).as("no DELETE before it").isFalse();

    analyzer.observeDeletion(deleteOf("a"));

    assertThat(analyzer.needsBarrierForDeletedReads(merge, NOTHING_BOUND)).isTrue();
    assertThat(analyzer.needsBarrierForDeletedReads(create, NOTHING_BOUND)).as("what a CREATE writes is not read").isFalse();
    assertThat(analyzer.needsBarrierForDeletedReads(boundMerge, Set.of("a"))).as("a bound node is no read").isFalse();

    analyzer.observeBarrier();
    assertThat(analyzer.needsBarrierForDeletedReads(merge, NOTHING_BOUND)).isFalse();
  }

  @Test
  void aSubqueryThatDeletesMakesTheReadAfterItWaitForEveryRow() {
    final CypherEagernessAnalyzer analyzer = new CypherEagernessAnalyzer();
    final ClauseEntry match = new ClauseEntry(ClauseEntry.ClauseType.MATCH, matchOf(node("A", "b")), 0);

    analyzer.observeSubqueryDeletion();

    assertThat(analyzer.needsBarrierForDeletedReads(match, NOTHING_BOUND)).isTrue();
  }

  // Issue #14569: a MERGE that looks up what a MERGE before it creates

  @Test
  void aMergeOfALabelAnEarlierMergeCreatesNeedsABarrier() {
    final CypherEagernessAnalyzer analyzer = new CypherEagernessAnalyzer();
    analyzer.observeMergeCreation(mergeOf(new PathPattern(node("C", null, "id", "g"))), NOTHING_BOUND);

    assertThat(analyzer.needsBarrierForCreatedReads(mergeOf(new PathPattern(node("C", "c", "g"))), NOTHING_BOUND)).isTrue();
    assertThat(analyzer.needsBarrierForCreatedReads(mergeOf(new PathPattern(node("D", "d", "g"))), NOTHING_BOUND))
        .as("another label")
        .isFalse();
  }

  @Test
  void aMergeBeforeAnyMergeCreatedAnythingNeedsNoBarrier() {
    final CypherEagernessAnalyzer analyzer = new CypherEagernessAnalyzer();

    assertThat(analyzer.needsBarrierForCreatedReads(mergeOf(new PathPattern(node("C", "c", "g"))), NOTHING_BOUND)).isFalse();
  }

  @Test
  void aMergeOfTheSameLabelByTheSameKeysIsAnUpsertAndKeepsStreaming() {
    final CypherEagernessAnalyzer analyzer = new CypherEagernessAnalyzer();
    analyzer.observeMergeCreation(mergeOf(new PathPattern(node("P", "a", "id"))), NOTHING_BOUND);

    assertThat(analyzer.needsBarrierForCreatedReads(mergeOf(new PathPattern(node("P", "b", "id"))), NOTHING_BOUND)).isFalse();
    assertThat(analyzer.needsBarrierForCreatedReads(mergeOf(new PathPattern(node("P", "b", "id", "name"))), NOTHING_BOUND))
        .as("more keys than the nodes were merged by")
        .isTrue();
    assertThat(analyzer.needsBarrierForCreatedReads(mergeOf(new PathPattern(node("P", "b", "name"))), NOTHING_BOUND))
        .as("other keys")
        .isTrue();
  }

  @Test
  void aMergeWithAnActionIsNotAnUpsert() {
    final CypherEagernessAnalyzer analyzer = new CypherEagernessAnalyzer();
    analyzer.observeMergeCreation(mergeOf(new PathPattern(node("P", "a", "id"))), NOTHING_BOUND);

    assertThat(analyzer.needsBarrierForCreatedReads(mergeWithOnCreateSet(new PathPattern(node("P", "b", "id"))), NOTHING_BOUND))
        .as("the action of the MERGE that creates the node is the one that runs")
        .isTrue();
  }

  @Test
  void aNodeOfALongerPatternIsNotAnUpsertEither() {
    final CypherEagernessAnalyzer analyzer = new CypherEagernessAnalyzer();
    analyzer.observeMergeCreation(mergeOf(path(node("P", "a", "id"), relationship("R", null), node("Q", "b", "id"))), NOTHING_BOUND);

    assertThat(analyzer.needsBarrierForCreatedReads(mergeOf(new PathPattern(node("P", "c", "id"))), NOTHING_BOUND))
        .as("a path is created whole when it does not match as a whole, so a node can exist twice")
        .isTrue();
    assertThat(analyzer.needsBarrierForCreatedReads(mergeOf(path(node("X", "x", "id"), relationship("R", null), node("Y", "y", "id"))),
        NOTHING_BOUND)).as("the type is created too").isTrue();
  }

  @Test
  void aMergeThatHoldsItsRowsLeavesNothingForALaterMergeToMiss() {
    final CypherEagernessAnalyzer analyzer = new CypherEagernessAnalyzer();
    analyzer.observeMergeCreation(mergeWithOnCreateSet(new PathPattern(node("C", null, "id", "g"))), NOTHING_BOUND);

    assertThat(analyzer.needsBarrierForCreatedReads(mergeOf(new PathPattern(node("C", "c", "g"))), NOTHING_BOUND))
        .as("a MERGE with an action writes every row before it hands out the first")
        .isFalse();
  }

  @Test
  void aMergeOfARelationshipTypeAnEarlierMergeCreatesNeedsABarrier() {
    final CypherEagernessAnalyzer analyzer = new CypherEagernessAnalyzer();
    analyzer.observeMergeCreation(mergeOf(path(node(null, "a"), relationship("R", null), node(null, "b"))), NOTHING_BOUND);

    assertThat(analyzer.needsBarrierForCreatedReads(mergeOf(path(node(null, "a"), relationship("R", null), node(null, "c"))),
        Set.of("a"))).isTrue();
    assertThat(analyzer.needsBarrierForCreatedReads(mergeOf(path(node(null, "a"), relationship("S", null), node(null, "c"))),
        Set.of("a"))).as("another type, from a bound node").isFalse();
  }

  @Test
  void aMergeBetweenBoundNodesStillLooksTheRelationshipUp() {
    final CypherEagernessAnalyzer analyzer = new CypherEagernessAnalyzer();
    analyzer.observeMergeCreation(mergeOf(path(node(null, "a"), relationship("R", null), node(null, "b"))), NOTHING_BOUND);

    assertThat(analyzer.needsBarrierForCreatedReads(mergeOf(path(node(null, "c"), relationship("R", null), node(null, "d"))),
        Set.of("c", "d"))).isTrue();
  }

  @Test
  void aMergeOfNothingButBoundEntitiesReadsNothingNew() {
    final CypherEagernessAnalyzer analyzer = new CypherEagernessAnalyzer();
    analyzer.observeMergeCreation(mergeOf(new PathPattern(node("P", "a", "id"))), NOTHING_BOUND);

    assertThat(analyzer.needsBarrierForCreatedReads(mergeOf(new PathPattern(node("P", "a", "id"))), Set.of("a"))).isFalse();
  }

  @Test
  void anUnlabelledNodeThatStartsAMergeIsFoundByAScanOfWhatWasCreated() {
    final CypherEagernessAnalyzer analyzer = new CypherEagernessAnalyzer();
    analyzer.observeMergeCreation(mergeOf(new PathPattern(node("P", "a", "id"))), NOTHING_BOUND);

    assertThat(analyzer.needsBarrierForCreatedReads(mergeOf(new PathPattern(node(null, "n", "id"))), NOTHING_BOUND)).isTrue();
  }

  @Test
  void aNodeBoundBeforeTheCreatingMergeIsNotACreation() {
    final CypherEagernessAnalyzer analyzer = new CypherEagernessAnalyzer();
    analyzer.observeMergeCreation(mergeOf(path(node("P", "a", "id"), relationship("R", null), node("Q", "b", "id"))), Set.of("a"));

    assertThat(analyzer.needsBarrierForCreatedReads(mergeOf(new PathPattern(node("P", "c", "name"))), NOTHING_BOUND))
        .as("a was bound before the MERGE: only Q is created")
        .isFalse();
    assertThat(analyzer.needsBarrierForCreatedReads(mergeOf(new PathPattern(node("Q", "c", "name"))), NOTHING_BOUND)).isTrue();
  }

  @Test
  void aMergeThatCreatesNodesOfComputedLabelsIsFoundByAnyLabelledLookup() {
    final CypherEagernessAnalyzer analyzer = new CypherEagernessAnalyzer();
    final NodePattern computedLabel = new NodePattern("n", List.of(), List.of(new LiteralExpression("L", "'L'")), Map.<String, Object>of(), null);
    analyzer.observeMergeCreation(mergeOf(new PathPattern(computedLabel)), NOTHING_BOUND);

    assertThat(analyzer.needsBarrierForCreatedReads(mergeOf(new PathPattern(node("C", "c", "g"))), NOTHING_BOUND))
        .as("the label is known only when the row is evaluated, so any label may be the one created")
        .isTrue();
  }

  @Test
  void aMergeThatCreatesRelationshipsOfAnyTypeConflictsWithEveryRelationshipLookup() {
    final CypherEagernessAnalyzer analyzer = new CypherEagernessAnalyzer();
    analyzer.observeMergeCreation(mergeOf(path(node(null, "a"), relationship(null, null), node(null, "b"))), NOTHING_BOUND);

    assertThat(analyzer.needsBarrierForCreatedReads(mergeOf(path(node(null, "a"), relationship("S", null), node(null, "c"))),
        Set.of("a"))).isTrue();
  }

  @Test
  void aParameterMapNamesKeysThePlannerCannotKnowSoItIsNeverAnUpsert() {
    final CypherEagernessAnalyzer analyzer = new CypherEagernessAnalyzer();
    final NodePattern byParameter = new NodePattern("a", List.of("P"), null, "row");
    analyzer.observeMergeCreation(mergeOf(new PathPattern(byParameter)), NOTHING_BOUND);

    assertThat(analyzer.needsBarrierForCreatedReads(mergeOf(new PathPattern(new NodePattern("b", List.of("P"), null, "row"))), NOTHING_BOUND))
        .as("the keys of the two maps are not known to be the same")
        .isTrue();
    assertThat(analyzer.needsBarrierForCreatedReads(mergeOf(new PathPattern(node("P", "b", "id"))), NOTHING_BOUND))
        .as("a map the lookup names against one the creator took from a parameter")
        .isTrue();
  }

  @Test
  void aBarrierOrAnAggregationSpendsWhatAnEarlierMergeCreated() {
    final CypherEagernessAnalyzer analyzer = new CypherEagernessAnalyzer();
    analyzer.observeMergeCreation(mergeOf(new PathPattern(node("C", null, "id", "g"))), NOTHING_BOUND);
    analyzer.observeBarrier();
    assertThat(analyzer.needsBarrierForCreatedReads(mergeOf(new PathPattern(node("C", "c", "g"))), NOTHING_BOUND)).isFalse();

    analyzer.observeMergeCreation(mergeOf(new PathPattern(node("C", null, "id", "g"))), NOTHING_BOUND);
    analyzer.observeAggregationBoundary();
    assertThat(analyzer.needsBarrierForCreatedReads(mergeOf(new PathPattern(node("C", "c", "g"))), NOTHING_BOUND)).isFalse();
  }

  private static NodePattern node(final String label, final String variable) {
    return new NodePattern(variable, label == null ? List.of() : List.of(label), Map.<String, Object>of());
  }

  /** A node pattern merged by the given property keys. */
  private static NodePattern node(final String label, final String variable, final String... keys) {
    final Map<String, Object> properties = new LinkedHashMap<>();
    for (final String key : keys)
      properties.put(key, new LiteralExpression(1, "1"));
    return new NodePattern(variable, label == null ? List.of() : List.of(label), properties);
  }

  private static DeleteClause deleteOf(final String variable) {
    return new DeleteClause(List.of(variable), false);
  }

  private static MergeClause mergeWithOnCreateSet(final PathPattern pathPattern) {
    final SetClause set = new SetClause(List.of(new SetClause.SetItem("n", "touched", new LiteralExpression(true, "true"))));
    return new MergeClause(pathPattern, List.of(set), List.of());
  }

  private static RelationshipPattern relationship(final String type, final String variable) {
    return new RelationshipPattern(variable, type == null ? List.of() : List.of(type), Direction.OUT,
        Map.<String, Object>of(), null, null);
  }

  private static PathPattern path(final NodePattern from, final RelationshipPattern relationship,
      final NodePattern to) {
    return new PathPattern(from, relationship, to);
  }

  private static MatchClause matchOf(final NodePattern node) {
    return matchOf(new PathPattern(node));
  }

  private static MatchClause matchOf(final PathPattern pathPattern) {
    return new MatchClause(List.of(pathPattern), false);
  }

  private static CreateClause createOf(final NodePattern node) {
    return createOf(new PathPattern(node));
  }

  private static CreateClause createOf(final PathPattern pathPattern) {
    return new CreateClause(List.of(pathPattern));
  }

  private static MergeClause mergeOf(final PathPattern pathPattern) {
    return new MergeClause(pathPattern);
  }

  private static ForeachClause foreachCreating(final NodePattern node) {
    return new ForeachClause("x", new LiteralExpression(List.of(1), "[1]"),
        List.of(new ClauseEntry(ClauseEntry.ClauseType.CREATE, createOf(node), 0)));
  }

  private static ForeachClause foreachNesting(final ForeachClause nested) {
    return new ForeachClause("x", new LiteralExpression(List.of(1), "[1]"),
        List.of(new ClauseEntry(ClauseEntry.ClauseType.FOREACH, nested, 0)));
  }

  private static ForeachClause foreachSetting() {
    final SetClause set = new SetClause(
        List.of(new SetClause.SetItem("n", "touched", new LiteralExpression(true, "true"))));
    return new ForeachClause("x", new LiteralExpression(List.of(1), "[1]"),
        List.of(new ClauseEntry(ClauseEntry.ClauseType.SET, set, 0)));
  }

  private static ForeachClause foreachRemoving() {
    final RemoveClause remove = new RemoveClause(List.of(new RemoveClause.RemoveItem("n", "touched")));
    return new ForeachClause("x", new LiteralExpression(List.of(1), "[1]"),
        List.of(new ClauseEntry(ClauseEntry.ClauseType.REMOVE, remove, 0)));
  }

  private static ForeachClause emptyForeach() {
    return new ForeachClause("x", new LiteralExpression(List.of(), "[]"), List.of());
  }
}
