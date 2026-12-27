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
package com.arcadedb.query.opencypher.optimizer;

import com.arcadedb.query.opencypher.TargetLabels;
import com.arcadedb.query.opencypher.ast.BooleanExpression;
import com.arcadedb.query.opencypher.ast.ClauseEntry;
import com.arcadedb.query.opencypher.ast.CypherReferencedVariables;
import com.arcadedb.query.opencypher.ast.CypherStatement;
import com.arcadedb.query.opencypher.ast.Direction;
import com.arcadedb.query.opencypher.ast.Expression;
import com.arcadedb.query.opencypher.ast.FunctionCallExpression;
import com.arcadedb.query.opencypher.ast.MatchClause;
import com.arcadedb.query.opencypher.ast.OrderByClause;
import com.arcadedb.query.opencypher.ast.PathMode;
import com.arcadedb.query.opencypher.ast.PathPattern;
import com.arcadedb.query.opencypher.ast.RelationshipPattern;
import com.arcadedb.query.opencypher.ast.ReturnClause;
import com.arcadedb.query.opencypher.ast.WhereClause;
import com.arcadedb.query.opencypher.executor.DistinctSemiJoin;
import com.arcadedb.query.opencypher.executor.operators.ExpandAll;
import com.arcadedb.query.opencypher.executor.operators.ExpandToDistinctEnds;
import com.arcadedb.query.opencypher.executor.operators.ExpandToDistinctEnds.Hop;
import com.arcadedb.query.opencypher.executor.operators.FilterOperator;
import com.arcadedb.query.opencypher.executor.operators.PhysicalOperator;
import com.arcadedb.query.opencypher.executor.operators.VarLengthExpand;
import com.arcadedb.query.opencypher.parser.CypherExpressionWalker;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedList;
import java.util.List;
import java.util.Locale;
import java.util.Set;

/**
 * Replaces the chain of hops at the top of a plan with {@link ExpandToDistinctEnds} when the statement reads only the distinct
 * vertices its named nodes are bound to: {@code MATCH (p)-[:K]-()-[:K]-(x) WHERE ... RETURN count(DISTINCT x)}, the shape of a
 * friends-of-friends count, or {@code MATCH (a)-[*2]-(b) RETURN DISTINCT a, b}. The operator produces each of them once per
 * input row instead of once per path, which on a well-connected graph is the difference between hundreds of thousands of rows and
 * a few thousand.
 * <p>
 * Being wrong is not symmetric: a refused statement keeps the plain walk, a wrongly accepted one returns different counts.
 * So the statement must provably not tell how many times a row comes:
 * <ul>
 *   <li>read-only, one MATCH that is not OPTIONAL, then the RETURN, with no path variable, no {@code *}, no SKIP or LIMIT;</li>
 *   <li>the RETURN either is {@code RETURN DISTINCT} without aggregations, or aggregates only with {@code count}, {@code sum},
 *   {@code avg}, {@code min} or {@code max} over {@code DISTINCT} arguments ({@code min} and {@code max} also without), every
 *   other item being a grouping key;</li>
 *   <li>every function anywhere in the statement's WHERE, RETURN and ORDER BY is one answering the same for the same
 *   arguments, and none of them holds a pattern or a subquery: those could tell two copies of a row apart.</li>
 * </ul>
 * The chain is what the plan has at its top of {@link ExpandAll} hops, fixed-length patterns and the filters among them. A
 * {@link VarLengthExpand} of a fixed length, {@code -[*2]-}, is that many anonymous hops (issue #15970). Every relationship of the
 * chain is one nothing reads, and an anonymous node is read by nothing but the hop that leaves from it. There must be at least
 * one anonymous node between two hops: it is what paths are told apart by and rows are not. Named nodes between the hops are bound
 * one row per vertex.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
final class DistinctEndsRewrite {
  /** The longest fixed-length pattern written out as hops: the plan holds one of them per step. */
  static final int MAX_FIXED_LENGTH = 16;

  // Names nobody reads: the two leading spaces are how isAnonymous tells an engine-given name from a statement's
  private static final String      FIXED_LENGTH_NODE     = "  fixed_length_node_";
  private static final String      FIXED_LENGTH_REL      = "  fixed_length_rel_";
  private static final Set<String> DISTINCT_AGGREGATIONS = Set.of("count", "sum", "avg", "min", "max");
  private static final Set<String> PLAIN_AGGREGATIONS    = Set.of("min", "max");

  private DistinctEndsRewrite() {
  }

  /** The plan with its top chain replaced, or {@code root} as it is when the statement or the plan does not qualify. */
  static PhysicalOperator apply(final CypherStatement statement, final PhysicalOperator root) {
    if (root == null || !readsOnlyDistinctRows(statement))
      return root;

    // From the top down: the hops, the last one first, and what is left below the longest chain that qualifies so far
    final LinkedList<Hop> chain = new LinkedList<>();
    List<Hop> replaced = null;
    PhysicalOperator input = null;
    // The conjuncts of the filters met since the last named node: they read nothing a hop to an anonymous node binds, so the next
    // named node further down is where they are decided
    final List<BooleanExpression> pending = new ArrayList<>();
    for (PhysicalOperator operator = root; operator != null; operator = operator.getChild()) {
      if (operator.getClass() == FilterOperator.class) {
        final BooleanExpression predicate = ((FilterOperator) operator).getPredicate();
        if (predicate == null || readsAnonymousName(predicate))
          break;
        pending.addAll(0, WhereClause.conjuncts(predicate));
        continue;
      }

      final List<Hop> hops = operator.getClass() == ExpandAll.class ? hopOf((ExpandAll) operator, pending) :
          operator.getClass() == VarLengthExpand.class ? fixedLengthHops((VarLengthExpand) operator, pending) : null;
      if (hops == null)
        break;
      if (hops.getLast().targetNamed())
        pending.clear();
      chain.addAll(0, hops);
      if (pending.isEmpty() && qualifies(chain)) {
        replaced = new ArrayList<>(chain);
        input = operator.getChild();
      }
    }
    return replaced == null ? root : new ExpandToDistinctEnds(input, placePredicates(replaced), root.getEstimatedCost(),
        root.getEstimatedCardinality());
  }

  /** The hop of an expansion whose relationship nothing reads and no filter tests, or null. */
  private static List<Hop> hopOf(final ExpandAll expand, final List<BooleanExpression> predicates) {
    if (expand.getEdgeVariable() != null || expand.getRelationshipFilter() != null || !isUnread(expand.getEdgeTrackingVar())
        || expand.getSourceVariable() == null
        || expand.getTargetVariable() == null)
      return null;
    return List.of(hop(expand.getSourceVariable(), expand.getTargetVariable(), expand.getDirection(), expand.getEdgeTypes(),
        expand.getTargetLabels(), expand.getEdgeTrackingVar(), expand.getSameClausePrecedingRelVars(), predicates));
  }

  /**
   * The anonymous hops a variable-length pattern stands for, or null when it does not: its length is one number, nothing reads the
   * relationship list or the path, there is no property map or inline {@code WHERE} to test on each relationship, and it is walked
   * as a trail, whose only rule is the one the hops follow among themselves, not to use a relationship twice.
   */
  private static List<Hop> fixedLengthHops(final VarLengthExpand walk, final List<BooleanExpression> predicates) {
    final RelationshipPattern pattern = walk.getPattern();
    final int length = pattern.getEffectiveMinHops();
    if (length < 1 || length > MAX_FIXED_LENGTH || length != pattern.getEffectiveMaxHops())
      return null;
    if (walk.getSourceVariable() == null || walk.getTargetVariable() == null || isNamed(walk.getRelationshipVariable())
        || isNamed(walk.getPathVariable()) || !isUnread(walk.getEdgeTrackingVar()))
      return null;
    if (pattern.hasProperties() || pattern.getPropertiesParameterName() != null || pattern.hasWhereExpression())
      return null;
    if (walk.getPathMode() != null && walk.getPathMode() != PathMode.TRAIL)
      return null;

    final String[] types = pattern.hasTypes() ? pattern.getTypes().toArray(new String[0]) : null;
    // One name for the relationships of all its hops: a later pattern that must not use one of them must not use any
    final String trackingVariable = walk.getEdgeTrackingVar() != null ? walk.getEdgeTrackingVar() :
        FIXED_LENGTH_REL + walk.getTargetVariable();
    final Set<String> preceding = new HashSet<>();
    if (walk.getSameClausePrecedingRelVars() != null)
      preceding.addAll(walk.getSameClausePrecedingRelVars());
    preceding.add(trackingVariable);

    final List<Hop> hops = new ArrayList<>(length);
    String source = walk.getSourceVariable();
    for (int i = 1; i <= length; i++) {
      final boolean last = i == length;
      final String target = last ? walk.getTargetVariable() : FIXED_LENGTH_NODE + i + "_" + walk.getTargetVariable();
      hops.add(hop(source, target, walk.getDirection(), types, last ? walk.getTargetLabels() : null, trackingVariable,
          i == 1 ? walk.getSameClausePrecedingRelVars() : preceding, last ? predicates : List.of()));
      source = target;
    }
    return hops;
  }

  private static Hop hop(final String source, final String target, final Direction direction, final String[] types,
      final TargetLabels labels, final String trackingVariable, final Set<String> preceding, final List<BooleanExpression> predicates) {
    final boolean named = !isAnonymous(target);
    // Those above a hop to an anonymous node are left for the named node below it
    return new Hop(source, target, named, direction, types, labels, trackingVariable, preceding, List.of(),
        named ? List.copyOf(predicates) : List.of());
  }

  /**
   * The hops with each predicate on the first one after which it can be decided, wherever the plan had it (it leaves all of them above
   * a variable-length pattern, for one), and those that read only the vertex the hop reaches told apart. A predicate that may
   * read more than the names known of it stays where it was.
   */
  private static List<Hop> placePredicates(final List<Hop> hops) {
    final List<List<BooleanExpression>> ends = new ArrayList<>(hops.size());
    final List<List<BooleanExpression>> rows = new ArrayList<>(hops.size());
    for (int i = 0; i < hops.size(); i++) {
      ends.add(new ArrayList<>());
      rows.add(new ArrayList<>());
      for (final BooleanExpression predicate : hops.get(i).rowPredicates()) {
        final CypherReferencedVariables read = CypherReferencedVariables.of(predicate);
        int place = i;
        if (read.isComplete() && !read.getNames().isEmpty()) {
          // Going back while the hop binds nothing the predicate reads, as far as the first named node
          for (int k = i; k >= 0 && !(hops.get(place).targetNamed() && read.getNames().contains(hops.get(place).target())); k--)
            if (hops.get(k).targetNamed())
              place = k;
          if (read.getNames().equals(Set.of(hops.get(place).target()))) {
            ends.get(place).add(predicate);
            continue;
          }
        }
        rows.get(place).add(predicate);
      }
    }

    final List<Hop> placed = new ArrayList<>(hops.size());
    for (int i = 0; i < hops.size(); i++) {
      final Hop hop = hops.get(i);
      placed.add(new Hop(hop.source(), hop.target(), hop.targetNamed(), hop.direction(), hop.types(), hop.labels(),
          hop.trackingVariable(), hop.preceding(), List.copyOf(ends.get(i)), List.copyOf(rows.get(i))));
    }
    return placed;
  }

  /**
   * Whether the hops end on a named node, each anonymous node is left by the hop right after the one that reaches it and by no other,
   * and there is one.
   */
  private static boolean qualifies(final List<Hop> chain) {
    if (!chain.getLast().targetNamed())
      return false;
    final Set<String> anonymous = new HashSet<>();
    Hop before = null;
    for (final Hop hop : chain) {
      if (before != null && !before.targetNamed()) {
        if (!hop.source().equals(before.target()))
          return false;
      } else if (anonymous.contains(hop.source()))
        return false;
      if (!hop.targetNamed() && !anonymous.add(hop.target()))
        return false;
      before = hop;
    }
    return !anonymous.isEmpty();
  }

  /**
   * Whether nothing after the MATCH can tell how many times a row comes, and nothing in it can answer differently for two
   * copies of one row.
   */
  static boolean readsOnlyDistinctRows(final CypherStatement statement) {
    if (statement == null || !statement.isReadOnly() || statement.getSkip() != null || statement.getLimit() != null)
      return false;

    final List<ClauseEntry> clauses = statement.getClausesInOrder();
    if (clauses == null || clauses.size() != 2 || clauses.get(0).getType() != ClauseEntry.ClauseType.MATCH
        || clauses.get(1).getType() != ClauseEntry.ClauseType.RETURN)
      return false;
    final MatchClause match = clauses.get(0).getTypedClause();
    if (match.isOptional())
      return false;
    for (final PathPattern pattern : match.getPathPatterns())
      if (pattern.hasPathVariable())
        return false;

    final ReturnClause returnClause = statement.getReturnClause();
    if (returnClause == null || returnClause.hasStar())
      return false;
    final boolean distinctRows = returnClause.isDistinct();
    if (!distinctRows && !returnClause.hasAggregations())
      return false;

    final Check check = new Check();
    for (final ReturnClause.ReturnItem item : returnClause.getReturnItems())
      CypherExpressionWalker.walk(item.getExpression(), check);
    if (statement.getWhereClause() != null && statement.getWhereClause().getConditionExpression() != null)
      CypherExpressionWalker.walk(statement.getWhereClause().getConditionExpression(), check);
    if (match.getWhereClause() != null && match.getWhereClause().getConditionExpression() != null)
      CypherExpressionWalker.walk(match.getWhereClause().getConditionExpression(), check);
    final OrderByClause orderBy = statement.getOrderByClause();
    if (orderBy != null)
      for (final OrderByClause.OrderByItem item : orderBy.getItems())
        if (item.getExpressionAST() != null)
          CypherExpressionWalker.walk(item.getExpressionAST(), check);
        else
          return false;
    return check.ok && (distinctRows ? !check.aggregates : check.aggregates);
  }

  /** Whether the filter reads a name the engine gave to an anonymous node: the inline property map of one, for example. */
  private static boolean readsAnonymousName(final BooleanExpression predicate) {
    for (final String variable : WhereClause.collectVariables(predicate))
      if (isAnonymous(variable))
        return true;
    // A filter the planner synthesized names its variable in its text only (a label check, for example)
    return predicate.getText() == null || predicate.getText().contains("  ");
  }

  private static boolean isNamed(final String variable) {
    return variable != null && !variable.isEmpty();
  }

  /** Whether a relationship is tracked under no name, or under one the engine gave it. */
  private static boolean isUnread(final String trackingVariable) {
    return trackingVariable == null || isAnonymous(trackingVariable);
  }

  /** Whether {@code name} is one the engine gave: no identifier of a statement starts with two spaces. */
  private static boolean isAnonymous(final String name) {
    return name != null && name.startsWith("  ");
  }

  /** Every function deterministic, every aggregation multiplicity-insensitive, no pattern and no subquery. */
  private static final class Check implements CypherExpressionWalker.Visitor {
    private boolean ok = true;
    private boolean aggregates;

    @Override
    public void visit(final Expression expression) {
      if (!(expression instanceof FunctionCallExpression call))
        return;
      final String name = call.getFunctionName().toLowerCase(Locale.ROOT);
      if (call.isAggregation()) {
        aggregates = true;
        if (!(call.isDistinct() ? DISTINCT_AGGREGATIONS.contains(name) : PLAIN_AGGREGATIONS.contains(name)))
          ok = false;
      } else if (DistinctSemiJoin.isVaryingFunction(name))
        ok = false;
    }

    @Override
    public void visitPattern(final PathPattern pattern) {
      ok = false;
    }

    @Override
    public CypherExpressionWalker.Visitor forNestedStatement(final CypherStatement statement) {
      ok = false;
      return null;
    }
  }
}
