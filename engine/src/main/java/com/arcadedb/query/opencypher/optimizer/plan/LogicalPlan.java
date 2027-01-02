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
package com.arcadedb.query.opencypher.optimizer.plan;

import com.arcadedb.query.opencypher.ast.BooleanCoercionExpression;
import com.arcadedb.query.opencypher.ast.BooleanExpression;
import com.arcadedb.query.opencypher.ast.BooleanWrapperExpression;
import com.arcadedb.query.opencypher.ast.ComparisonExpression;
import com.arcadedb.query.opencypher.ast.CypherReferencedVariables;
import com.arcadedb.query.opencypher.ast.CypherStatement;
import com.arcadedb.query.opencypher.ast.Direction;
import com.arcadedb.query.opencypher.ast.Expression;
import com.arcadedb.query.opencypher.ast.LabelCheckExpression;
import com.arcadedb.query.opencypher.ast.ListPredicateExpression;
import com.arcadedb.query.opencypher.ast.LiteralExpression;
import com.arcadedb.query.opencypher.ast.LogicalExpression;
import com.arcadedb.query.opencypher.ast.MatchClause;
import com.arcadedb.query.opencypher.ast.NodePattern;
import com.arcadedb.query.opencypher.ast.ParameterExpression;
import com.arcadedb.query.opencypher.ast.PathPattern;
import com.arcadedb.query.opencypher.ast.PropertyAccessExpression;
import com.arcadedb.query.opencypher.ast.QuantifiedPathPattern;
import com.arcadedb.query.opencypher.ast.RelationshipPattern;
import com.arcadedb.query.opencypher.ast.ReturnClause;
import com.arcadedb.query.opencypher.ast.ShortestPathPattern;
import com.arcadedb.query.opencypher.ast.VariableExpression;
import com.arcadedb.query.opencypher.ast.WhereClause;
import com.arcadedb.query.opencypher.parser.CypherASTBuilder;
import com.arcadedb.query.opencypher.planner.KnownLabels;
import com.arcadedb.query.opencypher.planner.MatchSegment;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

/**
 * Logical plan extracted from Cypher AST.
 * Represents "what" the query does in a normalized form suitable for optimization.
 *
 * Contains:
 * - Nodes (variables, labels, property filters)
 * - Relationships (source, target, types, direction)
 * - WHERE filters
 * - RETURN expressions
 * - ORDER BY, LIMIT, SKIP
 */
public class LogicalPlan {
  private final CypherStatement statement;
  /** The MATCH clauses the plan is made of: the statement's, or those of one of its segments (#15769). */
  private final List<MatchClause> matchClauses;
  /** Whether the WHERE of the statement itself is one of the filters: not for a segment, which is only some of its clauses. */
  private final boolean wholeStatement;
  private final Map<String, LogicalNode> nodes;
  /**
   * Every node written in a pattern, anonymous ones included, keyed by the variable the plan binds it
   * to. {@link #nodes} holds only the nodes the query named, because the anchor selector and the
   * count push-down depend on that; the constraints of an anonymous node still have to be applied,
   * and this map is where they are found.
   */
  private final Map<String, LogicalNode> patternNodes;
  private final List<LogicalRelationship> relationships;
  private final List<LogicalShortestPath> shortestPaths = new ArrayList<>(0);
  // By identity: see isAPathOfItsOwn()
  private final Set<LogicalRelationship> pathsOfOneHop = Collections.newSetFromMap(new IdentityHashMap<>());
  private final List<WhereClause> whereFilters;
  /** What the names a plan gives to the unnamed hops of its named paths start with. */
  private static final String HOP_NAME = "  __hop";

  /** The named paths a {@code BindPath} assembles when every hop of the pattern is done (#15593), in the order they are written. */
  private final List<NamedPath> namedPaths = new ArrayList<>();
  /** The conjuncts of the WHERE clauses that read one of {@link #namedPaths}: only the rows a {@code BindPath} made hold it. */
  private final List<BooleanExpression> pathFilters = new ArrayList<>();
  /**
   * The inline property map of every node occurrence, paired with the plan variable it constrains,
   * in the order the patterns wrote them. Kept alongside the merged {@link #patternNodes} because a
   * variable written twice carries two maps and both are predicates on the same vertex.
   */
  private final List<Map.Entry<String, Map<String, Object>>> inlinePropertyOccurrences = new ArrayList<>();
  /**
   * For each node with labels in the pattern, the groups of labels it must carry one of each: {@code (n:A:B)} and
   * {@code (n:A), (n:B)} are {@code [A], [B]}, {@code (n:A|B), (n:C)} is {@code [A, B], [C]} (#15593). In the order they are written.
   */
  private final Map<String, List<List<String>>> labelGroups = new LinkedHashMap<>();
  /** The named paths of the patterns nothing reads: planned as patterns with no path (#15593). */
  private final Set<String> unreadPaths;
  private final KnownLabels knownLabels;
  /** The names the rows hold before the patterns: a filter of a relationship that reads no other can be tested as it is matched. */
  private final Set<String> namesBefore;
  /** The names the patterns bind, which the rows do not hold before them; null until a relationship has a filter. */
  private Set<String> namesOfThePatterns;
  /** Per clause, the filters of its relationships that read another name of the patterns: predicates of the clause, like its WHERE. */
  private final Map<Integer, List<BooleanExpression>> relationshipFilters = new HashMap<>();
  // By identity: see isReadByAFilter() and getWalkAsWritten()
  private final Set<LogicalRelationship> readByAFilter = Collections.newSetFromMap(new IdentityHashMap<>());
  private final Map<LogicalRelationship, LogicalRelationship> walksAsWritten = new IdentityHashMap<>();
  private final ReturnClause returnClause;
  private int anonNodeCounter = 0;
  /** Its rows hold the names of the segments before it, so no two segments of a statement may make up the same one. */
  private String anonNodePrefix = "  __anon";
  private int pathHopCounter = 0;
  /** The names the hops of the named paths bind their relationships and parts to: told apart per segment, as the anonymous nodes are. */
  private String pathHopPrefix = HOP_NAME;

  /**
   * A named path the plan assembles from what its hops bind (#15593): one made of a variable-length hop alone is bound by the hop.
   *
   * @param variable the name of the path
   * @param nodes    the plan variables of its nodes, in the order they are written
   * @param hops     its relationships, in the same order: a fixed one binds its relationship to {@link LogicalRelationship#getVariable()},
   *                 a variable-length one the path it walked to {@link LogicalRelationship#getPathVariable()}
   * @param acyclic  whether a path that visits a node twice is no match
   * @param ownNames the names among those its hops bind that the plan made up: they are for the path alone, not for the row
   */
  public record NamedPath(String variable, List<String> nodes, List<LogicalRelationship> hops, boolean acyclic, List<String> ownNames) {
  }

  private LogicalPlan(final CypherStatement statement, final List<MatchClause> matchClauses, final boolean wholeStatement,
      final Set<String> unreadPaths, final KnownLabels knownLabels, final Set<String> namesBefore) {
    this.statement = statement;
    this.namesBefore = namesBefore;
    this.unreadPaths = unreadPaths;
    this.knownLabels = knownLabels;
    this.matchClauses = matchClauses;
    this.wholeStatement = wholeStatement;
    this.nodes = new HashMap<>();
    this.patternNodes = new LinkedHashMap<>();
    this.relationships = new ArrayList<>();
    this.whereFilters = new ArrayList<>();
    this.returnClause = wholeStatement ? statement.getReturnClause() : null;
  }

  /**
   * Package-private constructor for testing.
   * Allows tests to create LogicalPlan with pre-populated nodes.
   *
   * @param nodes nodes to include in the plan
   */
  LogicalPlan(final Map<String, LogicalNode> nodes) {
    this.statement = null;
    this.namesBefore = Set.of();
    this.unreadPaths = Set.of();
    this.knownLabels = KnownLabels.NONE;
    this.matchClauses = null;
    this.wholeStatement = true;
    this.nodes = new HashMap<>(nodes);
    this.patternNodes = new LinkedHashMap<>(nodes);
    this.relationships = new ArrayList<>();
    this.whereFilters = new ArrayList<>();
    this.returnClause = null;
  }

  /**
   * Creates a LogicalPlan for testing purposes with pre-populated nodes.
   * This factory method is intended for unit tests only.
   *
   * @param nodes nodes to include in the plan
   * @return logical plan
   */
  public static LogicalPlan forTesting(final Map<String, LogicalNode> nodes) {
    return new LogicalPlan(nodes);
  }

  /**
   * Extracts a logical plan from a Cypher AST.
   *
   * @param statement the Cypher statement
   * @return logical plan
   */
  public static LogicalPlan fromAST(final CypherStatement statement) {
    return fromAST(statement, Set.of(), KnownLabels.NONE);
  }

  /**
   * As {@link #fromAST(CypherStatement)}, without the named paths of {@code unreadPaths}, and with the dynamic labels of
   * {@code knownLabels} written out.
   */
  public static LogicalPlan fromAST(final CypherStatement statement, final Set<String> unreadPaths, final KnownLabels knownLabels) {
    return build(new LogicalPlan(statement, statement.getMatchClauses(), true, unreadPaths, knownLabels, Set.of()));
  }

  /**
   * Extracts the logical plan of some MATCH clauses of a statement, one of its segments (#15769): their patterns and the WHERE of
   * each of them, without the WHERE of the statement itself. The relationships are numbered by their clause among {@code matches}.
   *
   * @param statement the statement the clauses are part of
   * @param matches   the clauses
   * @param firstClause the position of the first of them in the statement, which tells the made-up names of its anonymous nodes from
   *                    those of the other segments
   * @param unreadPaths the named paths nothing reads, which the plan leaves out
   * @param knownLabels the dynamic labels the plan is made for
   * @param namesBefore the names the input rows hold
   */
  public static LogicalPlan fromMatches(final CypherStatement statement, final List<MatchClause> matches, final int firstClause,
      final Set<String> unreadPaths, final KnownLabels knownLabels, final Set<String> namesBefore) {
    final LogicalPlan plan = new LogicalPlan(statement, matches, false, unreadPaths, knownLabels, namesBefore);
    plan.anonNodePrefix = "  __anon" + firstClause + "_";
    plan.pathHopPrefix = HOP_NAME + firstClause + "_";
    return build(plan);
  }

  private static LogicalPlan build(final LogicalPlan plan) {
    plan.extractPatterns();
    plan.settleNodesOfOneLabelGroup();
    plan.extractFilters();
    plan.lowerInlinePropertiesToFilters();
    plan.setPathFiltersApart();
    return plan;
  }

  /**
   * Extracts node and relationship patterns from MATCH clauses.
   */
  private void extractPatterns() {
    if (matchClauses == null || matchClauses.isEmpty()) {
      return;
    }

    for (int clauseIndex = 0; clauseIndex < matchClauses.size(); clauseIndex++) {
      final MatchClause matchClause = matchClauses.get(clauseIndex);
      if (!matchClause.hasPathPatterns()) {
        continue; // Phase 1 queries without parsed patterns
      }

      for (final PathPattern pathPattern : matchClause.getPathPatterns()) {
        extractPathPattern(pathPattern, clauseIndex);
      }
    }
  }

  /**
   * Extracts nodes and relationships from a single path pattern.
   * Anonymous nodes (no variable) receive a synthetic internal name so that
   * consecutive hops can refer to the same intermediate vertex, but they are
   * NOT added to the nodes map, which holds what the query named.
   * The synthetic prefix "  __anon" (two leading spaces) mirrors the convention
   * in CypherExecutionPlan and cannot collide with user-defined variable names.
   * <p>
   * A variable written more than once - across comma-separated patterns or across MATCH clauses -
   * names one vertex that has to satisfy <em>every</em> occurrence, so the occurrences are merged
   * rather than the first one kept (issue #6322).
   */
  private void extractPathPattern(final PathPattern pathPattern, final int clauseIndex) {
    final List<NodePattern> nodePatterns = pathPattern.getNodes();
    final List<RelationshipPattern> relPatterns = pathPattern.getRelationships();

    // Assign a variable name to every node.
    // Named nodes are registered in the nodes map for AnchorSelector.
    // Anonymous nodes receive a synthetic name for relationship tracking only.
    final String[] nodeVars = new String[nodePatterns.size()];
    boolean namesOnlyNewNodes = true;
    for (int i = 0; i < nodePatterns.size(); i++) {
      final NodePattern np = knownLabels.resolve(nodePatterns.get(i));
      final String variable = np.getVariable();
      nodeVars[i] = variable != null ? variable : anonNodePrefix + anonNodeCounter++;

      namesOnlyNewNodes &= !patternNodes.containsKey(nodeVars[i]);
      final LogicalNode merged = mergeOccurrence(patternNodes.get(nodeVars[i]), nodeVars[i], np);
      patternNodes.put(nodeVars[i], merged);
      addLabelGroups(nodeVars[i], np);
      // A nameless node that no relationship reaches is found by its properties, which are predicates on the name the plan makes up
      if (variable != null || (relPatterns.isEmpty() || pathPattern instanceof ShortestPathPattern) && np.hasProperties())
        nodes.put(nodeVars[i], merged);

      // Every occurrence's own property map is lowered, not just the merged one: two occurrences
      // pinning the same property to different values are a contradiction the merged map cannot
      // hold, and dropping either half would turn an empty result into rows.
      if (np.getProperties() != null && !np.getProperties().isEmpty())
        inlinePropertyOccurrences.add(Map.entry(nodeVars[i], np.getProperties()));
    }

    // Each hop of a path the plan assembles binds what the path is made of, under a name the plan makes up when it has none
    final String path = pathPattern.hasPathVariable() && !unreadPaths.contains(pathPattern.getPathVariable()) ?
        pathPattern.getPathVariable() : null;
    if (pathPattern instanceof ShortestPathPattern search) {
      shortestPaths.add(new LogicalShortestPath(search, nodeVars[0], nodeVars[1], path, clauseIndex));
      return;
    }
    final boolean assembled = path != null && isAssembled(pathPattern);
    final List<LogicalRelationship> hops = assembled ? new ArrayList<>(relPatterns.size()) : null;
    final List<String> ownNames = assembled ? new ArrayList<>(relPatterns.size()) : null;

    // Extract relationships using the resolved (never-null) variable names.
    for (int i = 0; i < relPatterns.size(); i++) {
      final RelationshipPattern written = relPatterns.get(i);
      RelationshipPattern relPattern = written;
      final boolean filterWaits = readsAnotherName(written, nodePatterns.get(i), nodePatterns.get(i + 1));
      final boolean walkedAsAGroup = filterWaits && written.isVariableLength()
          && (written.getVariable() == null || !namesBefore.contains(written.getVariable()));
      if (walkedAsAGroup)
        relPattern = asGroup(written);
      else if (filterWaits)
        relPattern = withoutFilter(written);
      String variable = relPattern.getVariable();
      String pathVariable = path;
      if (assembled) {
        pathVariable = null;
        if (relPattern.isVariableLength() || variable == null || variable.isEmpty()) {
          final String ownName = pathHopPrefix + pathHopCounter++;
          ownNames.add(ownName);
          if (relPattern.isVariableLength())
            pathVariable = ownName;
          else
            variable = ownName;
        }
      } else if (filterWaits && !written.isVariableLength() && (variable == null || variable.isEmpty()))
        variable = pathHopPrefix + pathHopCounter++;
      final LogicalRelationship logicalRel = new LogicalRelationship(
          variable,
          nodeVars[i],
          nodeVars[i + 1],
          relPattern instanceof QuantifiedPathPattern group ? typesOf(group) : relPattern.getTypes(),
          relPattern instanceof QuantifiedPathPattern group ? directionOf(group) : relPattern.getDirection(),
          relPattern.getProperties(),
          relPattern.getMinHops(),
          relPattern.getMaxHops(),
          pathPattern.getEffectivePathMode(),
          clauseIndex,
          relPattern,
          pathVariable,
          relPattern instanceof QuantifiedPathPattern && !walkedAsAGroup ? namesBoundAgainAfter(written, clauseIndex) : Set.of()
      );
      relationships.add(logicalRel);
      if (walkedAsAGroup)
        walksAsWritten.put(logicalRel, new LogicalRelationship(written.getVariable(), nodeVars[i], nodeVars[i + 1], written.getTypes(),
            written.getDirection(), written.getProperties(), written.getMinHops(), written.getMaxHops(), pathPattern.getEffectivePathMode(),
            clauseIndex, written, pathVariable));
      else if (filterWaits) {
        readByAFilter.add(logicalRel);
        relationshipFilters.computeIfAbsent(clauseIndex, ignored -> new ArrayList<>(1)).add(filterOf(written, variable));
      }
      if (assembled)
        hops.add(logicalRel);
      if (relPatterns.size() == 1 && namesOnlyNewNodes)
        pathsOfOneHop.add(logicalRel);
    }
    if (assembled)
      namedPaths.add(new NamedPath(path, List.of(nodeVars), List.copyOf(hops),
          pathPattern.needsAcyclicPathCheck(), List.copyOf(ownNames)));
  }

  /**
   * Whether the property map or the {@code WHERE} of a relationship reads a name the patterns bind that is neither its own, nor one of
   * the ends of its hop when that has a fixed length, nor on the rows before them (#15593): the hop cannot test it, wherever the plan
   * puts it. Yes when the names it reads cannot all be listed.
   */
  private boolean readsAnotherName(final RelationshipPattern relationship, final NodePattern left, final NodePattern right) {
    // A quantified group sorts its own conditions by what they read
    if (relationship instanceof QuantifiedPathPattern || !relationship.hasProperties() && !relationship.hasWhereExpression())
      return false;
    if (namesOfThePatterns == null) {
      namesOfThePatterns = MatchSegment.variablesOf(matchClauses);
      namesOfThePatterns.removeAll(namesBefore);
    }
    // The map is read before the far node is reached. One that reads a name of its own clause is in the WHERE of the clause by now
    for (final Object value : relationship.getProperties().values())
      if (value instanceof Expression expression && CypherReferencedVariables.of(expression).referencesAny(namesOfThePatterns))
        return true;
    if (!relationship.hasWhereExpression())
      return false;
    final Set<String> others = new HashSet<>(namesOfThePatterns);
    others.remove(relationship.getVariable());
    // A hop of variable length tests it at every step of the walk, when only the end the walk started from is bound: either of them
    if (!relationship.isVariableLength()) {
      others.remove(left.getVariable());
      others.remove(right.getVariable());
    }
    return CypherReferencedVariables.freeOf(relationship.getWhereExpression()).referencesAny(others);
  }

  /**
   * {@code -[r:R*1..3 WHERE f]-} as the group it is the short form of, {@code (()-[r:R WHERE f]-()){1,3}}: its walk tests a condition as
   * soon as what it reads is bound, and leaves the one that reads a name bound later to the finished row (#15593).
   */
  private static QuantifiedPathPattern asGroup(final RelationshipPattern written) {
    final NodePattern any = new NodePattern(null, null, null);
    return new QuantifiedPathPattern(new PathPattern(any, new RelationshipPattern(written.getVariable(), written.getTypes(),
        written.getDirection(), written.getProperties(), written.getPropertiesParameterName(), null, null, written.getWhereExpression()),
        any), null, written.getEffectiveMinHops(), written.getMaxHops());
  }

  private static RelationshipPattern withoutFilter(final RelationshipPattern written) {
    // The entries of a map given as a parameter read no name: they are never what makes the filter wait, and the hop keeps them
    return new RelationshipPattern(written.getVariable(), written.getTypes(), written.getDirection(), null,
        written.getPropertiesParameterName(), written.getMinHops(), written.getMaxHops());
  }

  /**
   * The property map and the {@code WHERE} of a relationship as a predicate on the row that holds it as {@code variable}. A list of
   * relationships the rows hold before the patterns is asked for each of its elements.
   */
  private static BooleanExpression filterOf(final RelationshipPattern written, final String variable) {
    BooleanExpression filter = null;
    for (final String property : new TreeSet<>(written.getProperties().keySet()))
      filter = and(filter, new ComparisonExpression(new PropertyAccessExpression(variable, property), ComparisonExpression.Operator.EQUALS,
          toExpression(written.getProperties().get(property))));
    if (written.hasWhereExpression())
      filter = and(filter, written.getWhereExpression());
    return written.isVariableLength() ? new BooleanCoercionExpression(
        new ListPredicateExpression(ListPredicateExpression.PredicateType.ALL, variable, new VariableExpression(variable),
            new BooleanWrapperExpression(filter), "all(" + variable + " IN " + variable + " WHERE " + filter.getText() + ")")) : filter;
  }

  private static BooleanExpression and(final BooleanExpression left, final BooleanExpression right) {
    return left == null ? right : new LogicalExpression(LogicalExpression.Operator.AND, left, right);
  }

  /** The names of the quantified group {@code group} that one written after it in its clause binds as well. */
  private Set<String> namesBoundAgainAfter(final RelationshipPattern group, final int clauseIndex) {
    Set<String> names = null;
    boolean after = false;
    for (final PathPattern path : matchClauses.get(clauseIndex).getPathPatterns())
      for (final RelationshipPattern other : path.getRelationships())
        if (other == group) // NOPMD: by identity, two groups may be written alike
          after = true;
        else if (after && other instanceof QuantifiedPathPattern)
          for (final String name : other.getBoundNames())
            if (group.getBoundNames().contains(name)) {
              if (names == null)
                names = new HashSet<>();
              names.add(name);
            }
    return names != null ? names : Set.of();
  }

  /** Every type a relationship of the group can have, none when one of its hops takes any. */
  private static List<String> typesOf(final QuantifiedPathPattern group) {
    final Set<String> types = new LinkedHashSet<>();
    for (final RelationshipPattern relationship : group.getInnerPattern().getRelationships()) {
      if (!relationship.hasTypes())
        return List.of();
      types.addAll(relationship.getTypes());
    }
    return List.copyOf(types);
  }

  /** The direction the hops of the group share, or both. */
  private static Direction directionOf(final QuantifiedPathPattern group) {
    final Direction direction = group.getInnerPattern().getRelationship(0).getDirection();
    for (final RelationshipPattern relationship : group.getInnerPattern().getRelationships())
      if (relationship.getDirection() != direction)
        return Direction.BOTH;
    return direction;
  }

  /**
   * Folds one more occurrence of a variable into the node the plan already holds for it. Cypher
   * repeats a variable to mean the same vertex, so the constraints accumulate: the labels are ANDed
   * and the inline property maps are unioned.
   * <p>
   * A scan, a seek or a hop takes one label, or several of which a node carries any. The merged node holds every label written, and
   * {@link #findNodeBy} leaves it the ones it is found by when they are more than that.
   */
  private LogicalNode mergeOccurrence(final LogicalNode existing, final String variable,
      final NodePattern occurrence) {
    if (existing == null)
      return new LogicalNode(variable, occurrence.getLabels(), occurrence.getProperties(),
          occurrence.isLabelDisjunction(), occurrence.hasDynamicLabels() ? occurrence : null);

    final List<String> labels;
    final boolean disjunction;
    if (occurrence.getLabels() == null || occurrence.getLabels().isEmpty()) {
      labels = existing.getLabels();
      disjunction = existing.isLabelDisjunction();
    } else if (existing.getLabels().isEmpty()) {
      labels = occurrence.getLabels();
      disjunction = occurrence.isLabelDisjunction();
    } else if (existing.isLabelDisjunction() == occurrence.isLabelDisjunction()
        && sameLabelSet(existing.getLabels(), occurrence.getLabels())) {
      // The same constraint written twice - `(a:A|B)-[:R]->(b), (a:A|B)-[:S]->(c)` - intersects with itself,
      // so there is nothing to fold in.
      labels = existing.getLabels();
      disjunction = existing.isLabelDisjunction();
    } else {
      final List<String> union = new ArrayList<>(existing.getLabels());
      for (final String label : occurrence.getLabels())
        if (!union.contains(label))
          union.add(label);
      labels = union;
      disjunction = existing.isLabelDisjunction() || occurrence.isLabelDisjunction();
    }

    final Map<String, Object> properties;
    if (occurrence.getProperties() == null || occurrence.getProperties().isEmpty()) {
      properties = existing.getProperties();
    } else if (existing.getProperties().isEmpty()) {
      properties = occurrence.getProperties();
    } else {
      // The merged map only steers an index seek and partition pruning; every occurrence's map is
      // lowered into predicates separately, so a key pinned twice keeps both comparisons.
      final Map<String, Object> union = new LinkedHashMap<>(existing.getProperties());
      occurrence.getProperties().forEach(union::putIfAbsent);
      properties = union;
    }

    // The common repeat adds nothing - `(a)-[:R]->(b), (a)-[:S]->(c)` writes `a` twice and the second
    // occurrence is bare - so the node the plan already holds is returned rather than an identical
    // copy of it. Reference comparison, because every branch above either reuses one of the two lists
    // as-is or builds a new one.
    final NodePattern rowLabels = existing.getRowLabels() != null || !occurrence.hasDynamicLabels() ? existing.getRowLabels() : occurrence;
    if (labels == existing.getLabels() && properties == existing.getProperties()
        && disjunction == existing.isLabelDisjunction() && rowLabels == existing.getRowLabels())
      return existing;

    return new LogicalNode(variable, labels, properties, disjunction, rowLabels);
  }

  /**
   * Whether two label lists name the same set. Order is not a constraint a pattern expresses -
   * {@code (a:A|B)} and {@code (a:B|A)} are one disjunction, {@code (a:A:B)} and {@code (a:B:A)} one
   * conjunction - so mutual containment rather than {@link List#equals}, which would miss the no-op and
   * decline a query for the order its two occurrences happened to be written in.
   * <p>
   * Mutual containment rather than a size check plus one direction, because a label repeated inside one
   * list ({@code (a:A:A)}) would let {@code [A, B]} and {@code [A, A]} pass as the same set and drop
   * {@code B}. Both lists are a handful of entries, so the quadratic scan is cheaper than the sets that
   * would replace it.
   */
  private static boolean sameLabelSet(final List<String> first, final List<String> second) {
    return first.containsAll(second) && second.containsAll(first);
  }

  /** Adds what one occurrence of a node asks of its labels, without what the others ask already: a group implies any that holds it. */
  private void addLabelGroups(final String variable, final NodePattern occurrence) {
    final List<String> labels = occurrence.getLabels();
    if (labels == null || labels.isEmpty())
      return;
    final List<List<String>> groups = labelGroups.computeIfAbsent(variable, ignored -> new ArrayList<>(2));
    if (occurrence.isLabelDisjunction())
      addLabelGroup(groups, labels);
    else
      for (final String label : labels)
        addLabelGroup(groups, List.of(label));
  }

  private static void addLabelGroup(final List<List<String>> groups, final List<String> group) {
    for (final List<String> other : groups)
      if (group.containsAll(other))
        return;
    groups.removeIf(other -> other.containsAll(group));
    groups.add(group);
  }

  /** The nodes that come down to one group of labels are found by it, whatever their occurrences wrote: {@code (n:A), (n:A|B)}. */
  private void settleNodesOfOneLabelGroup() {
    for (final Map.Entry<String, List<List<String>>> entry : labelGroups.entrySet())
      if (entry.getValue().size() == 1 && !sameLabelSet(patternNodes.get(entry.getKey()).getLabels(), entry.getValue().getFirst()))
        findNodeBy(entry.getKey(), entry.getValue().getFirst(), false);
    labelGroups.values().removeIf(groups -> groups.size() == 1);
  }

  /**
   * The nodes that must carry a label of each of several groups, with their groups (#15593). No operator finds a node by more than
   * one: {@link #findNodeBy} is to be called for each before the pattern is planned. The scan of the composite type {@code A~B} is no
   * way to find {@code (n:A:B)}, which a node labelled {@code A:B:C} is as well (#6322).
   */
  public Map<String, List<List<String>>> getNodesOfSeveralLabelGroups() {
    return labelGroups;
  }

  /** The node of {@code variable} as it is when it is found by {@code group} alone. */
  public LogicalNode nodeFoundBy(final String variable, final List<String> group) {
    return new LogicalNode(variable, group, patternNodes.get(variable).getProperties(), group.size() > 1,
        patternNodes.get(variable).getRowLabels());
  }

  /**
   * Makes the plan find the node by {@code group}: one of its groups of labels, the others being tested as {@code WHERE n:B} is, or the
   * types that carry a label of each, which leave nothing to test.
   *
   * @param carriesAll whether {@code group} is those types: it may read as one of the groups, {@code A~B} in {@code (n:A:`A~B`)}
   */
  public void findNodeBy(final String variable, final List<String> group, final boolean carriesAll) {
    final LogicalNode node = nodeFoundBy(variable, group);
    patternNodes.put(variable, node);
    if (nodes.containsKey(variable))
      nodes.put(variable, node);
    final List<List<String>> groups = labelGroups.get(variable);
    if (carriesAll)
      return;
    for (final List<String> other : groups)
      if (other != group) // NOPMD: by identity, the group is one of them
        whereFilters.add(new WhereClause(new LabelCheckExpression(new VariableExpression(variable), other,
            other.size() > 1 ? LabelCheckExpression.LabelOperator.OR : LabelCheckExpression.LabelOperator.AND,
            variable + ":" + String.join("|", other))));
  }

  /**
   * Extracts WHERE filters from the statement.
   */
  private void extractFilters() {
    // Statement-level WHERE clause
    final WhereClause statementWhere = wholeStatement ? statement.getWhereClause() : null;
    if (statementWhere != null) {
      whereFilters.add(statementWhere);
    }

    // MATCH-level WHERE clauses
    if (matchClauses != null) {
      for (int i = 0; i < matchClauses.size(); i++) {
        for (final BooleanExpression filter : relationshipFilters.getOrDefault(i, List.of()))
          whereFilters.add(new WhereClause(filter));
        final WhereClause matchWhere = matchClauses.get(i).getWhereClause();
        if (matchWhere != null) {
          whereFilters.add(matchWhere);
        }
      }
    }
  }

  /**
   * Turns the inline property map of every pattern node into the equality predicates it stands for,
   * so the rest of the optimizer sees one representation of a filter instead of two.
   * {@code MATCH (n:Person {id: $id})} and {@code MATCH (n:Person) WHERE n.id = $id} mean the same
   * thing and now plan the same way: the anchor selector can seek an index on the property, and
   * whatever is left is applied by the Filter operator above the scan.
   * <p>
   * A node the physical plan never binds - an anonymous node in a pattern with no relationship - is
   * skipped here; the planner refuses such a statement instead, since a predicate on an unbound
   * variable would silently drop the constraint.
   */
  private void lowerInlinePropertiesToFilters() {
    final List<BooleanExpression> predicates = new ArrayList<>();

    for (final Map.Entry<String, Map<String, Object>> entry : inlinePropertyOccurrences) {
      final String variable = entry.getKey();
      final Map<String, Object> properties = entry.getValue();
      if (!isBoundByPlan(variable))
        continue;

      // Sorted so the same query always yields the same predicate order, and so the same plan
      for (final String property : new TreeSet<>(properties.keySet()))
        predicates.add(new ComparisonExpression(new PropertyAccessExpression(variable, property),
            ComparisonExpression.Operator.EQUALS, toExpression(properties.get(property))));
    }

    if (predicates.isEmpty())
      return;

    BooleanExpression conjunction = predicates.getFirst();
    for (int i = 1; i < predicates.size(); i++)
      conjunction = new LogicalExpression(LogicalExpression.Operator.AND, conjunction, predicates.get(i));

    whereFilters.add(new WhereClause(conjunction));
  }

  /**
   * Takes the conjuncts that read a named path out of the WHERE filters: no scan, hop or join can decide one. A conjunct whose reads
   * cannot all be listed counts as reading it.
   */
  private void setPathFiltersApart() {
    if (namedPaths.isEmpty())
      return;
    final Set<String> names = new HashSet<>();
    for (final NamedPath path : namedPaths)
      names.add(path.variable());

    for (int i = 0; i < whereFilters.size(); i++) {
      final BooleanExpression condition = whereFilters.get(i).getConditionExpression();
      if (condition == null || !CypherReferencedVariables.freeOf(condition).referencesAny(names))
        continue;
      BooleanExpression rest = null;
      for (final BooleanExpression conjunct : WhereClause.conjuncts(condition))
        if (CypherReferencedVariables.freeOf(conjunct).referencesAny(names))
          pathFilters.add(conjunct);
        else
          rest = rest == null ? conjunct : new LogicalExpression(LogicalExpression.Operator.AND, rest, conjunct);
      if (rest != null)
        whereFilters.set(i, new WhereClause(rest));
      else
        whereFilters.remove(i--);
    }
  }

  /**
   * Returns true if the physical plan binds this variable: every named node is bound, and an
   * anonymous one only when a relationship expands into it.
   */
  private boolean isBoundByPlan(final String variable) {
    if (nodes.containsKey(variable))
      return true;
    for (final LogicalRelationship relationship : relationships)
      if (variable.equals(relationship.getSourceVariable()) || variable.equals(relationship.getTargetVariable()))
        return true;
    return false;
  }

  /**
   * Wraps an inline property value in the expression the comparison needs. The parser stores literals
   * unwrapped and parameters as a {@link CypherASTBuilder.ParameterReference}, keeping the expression
   * only for values that have to be evaluated per row.
   */
  private static Expression toExpression(final Object value) {
    if (value instanceof Expression expression)
      return expression;
    if (value instanceof CypherASTBuilder.ParameterReference parameter)
      return new ParameterExpression(parameter.getName(), "$" + parameter.getName());
    return new LiteralExpression(value, String.valueOf(value));
  }

  /**
   * Returns all nodes in the logical plan.
   */
  public Map<String, LogicalNode> getNodes() {
    return nodes;
  }

  /**
   * Returns a specific node by variable name. Anonymous nodes are not returned; use
   * {@link #getPatternNode(String)} to reach the constraints of every node the pattern wrote.
   */
  public LogicalNode getNode(final String variable) {
    return nodes.get(variable);
  }

  /**
   * Returns the node the pattern wrote for the given plan variable, whether or not the query named
   * it. Use this wherever a node's own constraints - its labels and its inline property map - have to
   * be applied, since dropping them for an anonymous node silently widens the result.
   */
  public LogicalNode getPatternNode(final String variable) {
    return patternNodes.get(variable);
  }

  /**
   * Returns every node the pattern wrote, anonymous ones included, keyed by the variable the plan
   * binds it to. An anonymous node is a legitimate starting point - {@code (:Person {id: $id})-[...]}
   * is as selective as the named spelling - so anchor selection reads this map, while everything that
   * depends on "did the query name this" keeps reading {@link #getNodes()}.
   */
  public Map<String, LogicalNode> getPatternNodes() {
    return patternNodes;
  }

  /**
   * Returns all relationships in the logical plan.
   */
  public List<LogicalRelationship> getRelationships() {
    return relationships;
  }

  /** Whether a filter of the plan reads the relationship, which the statement shows as its own inline filter: the hop must bind it. */
  public boolean isReadByAFilter(final LogicalRelationship relationship) {
    return readByAFilter.contains(relationship);
  }

  /**
   * The variable-length hop the group {@code relationship} was written as (#15593), or null when it was written as a group. Where the
   * rows bind all that its filter reads, the plain walk tests it on every relationship.
   */
  public LogicalRelationship getWalkAsWritten(final LogicalRelationship relationship) {
    return walksAsWritten.get(relationship);
  }

  /** The shortest paths of the pattern, in the order they are written: {@link #getRelationships()} leaves them out. */
  public List<LogicalShortestPath> getShortestPaths() {
    return shortestPaths;
  }

  /** Whether the relationship is a path pattern by itself, and no path before it names one of its nodes. */
  public boolean isAPathOfItsOwn(final LogicalRelationship relationship) {
    return pathsOfOneHop.contains(relationship);
  }

  /** Whether the path of a named pattern is assembled when its hops are done: a single hop of variable length binds it itself. */
  public static boolean isAssembled(final PathPattern pattern) {
    return pattern.getRelationshipCount() != 1 || !pattern.getRelationship(0).isVariableLength();
  }

  /** The named paths the plan assembles above its hops, in the order they are written. */
  public List<NamedPath> getNamedPaths() {
    return namedPaths;
  }

  /** Whether the plan binds a named path, assembled above its hops or walked by one. */
  public boolean bindsAPath() {
    if (!namedPaths.isEmpty())
      return true;
    for (final LogicalRelationship relationship : relationships)
      if (relationship.getPathVariable() != null)
        return true;
    return false;
  }

  /** Whether the relationship is a hop of one of {@link #getNamedPaths()}, which needs what it binds. */
  public boolean isHopOfANamedPath(final LogicalRelationship relationship) {
    for (final NamedPath path : namedPaths)
      for (final LogicalRelationship hop : path.hops())
        if (hop == relationship)
          return true;
    return false;
  }

  /** The conjuncts of the WHERE clauses that read one of {@link #getNamedPaths()}, which {@link #getWhereFilters()} leaves out. */
  public List<BooleanExpression> getPathFilters() {
    return pathFilters;
  }

  /**
   * Returns all WHERE filters in the logical plan, but the conjuncts of {@link #getPathFilters()}.
   */
  public List<WhereClause> getWhereFilters() {
    return whereFilters;
  }

  /**
   * Returns the RETURN clause.
   */
  public ReturnClause getReturnClause() {
    return returnClause;
  }

  /**
   * Returns the original Cypher statement.
   */
  public CypherStatement getStatement() {
    return statement;
  }

  /**
   * Returns all type names referenced in the query.
   * Used for statistics collection.
   */
  public Set<String> getReferencedTypes() {
    final Set<String> types = new HashSet<>();

    // Collect node labels
    for (final LogicalNode node : nodes.values()) {
      types.addAll(node.getLabels());
    }

    // Collect relationship types
    for (final LogicalRelationship rel : relationships) {
      types.addAll(rel.getTypes());
    }

    return types;
  }

  /**
   * Checks if a node is connected via relationships.
   */
  public boolean isNodeConnected(final String variable) {
    for (final LogicalRelationship rel : relationships) {
      if (variable.equals(rel.getSourceVariable()) || variable.equals(rel.getTargetVariable())) {
        return true;
      }
    }
    return false;
  }

  /**
   * Returns relationships connected to a specific node.
   */
  public List<LogicalRelationship> getRelationshipsForNode(final String variable) {
    final List<LogicalRelationship> result = new ArrayList<>();
    for (final LogicalRelationship rel : relationships) {
      if (variable.equals(rel.getSourceVariable()) || variable.equals(rel.getTargetVariable())) {
        result.add(rel);
      }
    }
    return result;
  }

  /**
   * Checks if the plan has any graph patterns (nodes/relationships).
   */
  public boolean hasPatterns() {
    return !nodes.isEmpty() || !relationships.isEmpty();
  }

  @Override
  public String toString() {
    final StringBuilder sb = new StringBuilder("LogicalPlan{\n");
    sb.append("  nodes=").append(nodes.values()).append("\n");
    sb.append("  relationships=").append(relationships).append("\n");
    sb.append("  filters=").append(whereFilters.size()).append("\n");
    sb.append("}");
    return sb.toString();
  }
}
