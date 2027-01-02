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

import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.query.opencypher.ast.BooleanExpression;
import com.arcadedb.query.opencypher.ast.BooleanWrapperExpression;
import com.arcadedb.query.opencypher.ast.ComparisonExpression;
import com.arcadedb.query.opencypher.ast.Expression;
import com.arcadedb.query.opencypher.ast.InExpression;
import com.arcadedb.query.opencypher.ast.LogicalExpression;
import com.arcadedb.query.opencypher.ast.NodePattern;
import com.arcadedb.query.opencypher.ast.PropertyAccessExpression;
import com.arcadedb.query.opencypher.executor.CypherVariableUsage;
import com.arcadedb.query.opencypher.executor.RowIdLookup;
import com.arcadedb.query.opencypher.executor.RowIndependentValues;
import com.arcadedb.query.opencypher.executor.SchemaIndexes;
import com.arcadedb.query.opencypher.executor.operators.AllNodesScan;
import com.arcadedb.query.opencypher.executor.operators.CartesianProduct;
import com.arcadedb.query.opencypher.executor.operators.EquiJoinKey;
import com.arcadedb.query.opencypher.executor.operators.FilterOperator;
import com.arcadedb.query.opencypher.executor.operators.IdNestedLoopJoin;
import com.arcadedb.query.opencypher.executor.operators.IndexNestedLoopJoin;
import com.arcadedb.query.opencypher.executor.operators.MultiTypeIndexNestedLoopJoin;
import com.arcadedb.query.opencypher.executor.operators.MultiTypeIndexNestedLoopJoin.InListJoinKey;
import com.arcadedb.query.opencypher.executor.operators.MultiTypeNodeSeek;
import com.arcadedb.query.opencypher.executor.operators.NodeByLabelScan;
import com.arcadedb.query.opencypher.executor.operators.NodeIndexSeek;
import com.arcadedb.query.opencypher.executor.operators.PhysicalOperator;
import com.arcadedb.query.opencypher.executor.operators.RelationshipUniquenessFilter;
import com.arcadedb.query.opencypher.executor.operators.RowBuffer;
import com.arcadedb.query.opencypher.executor.operators.ValueHashJoin;
import com.arcadedb.query.opencypher.optimizer.plan.AnchorSelection;
import com.arcadedb.query.opencypher.optimizer.plan.LogicalNode;
import com.arcadedb.query.opencypher.optimizer.plan.LogicalRelationship;
import com.arcadedb.query.opencypher.optimizer.plan.LogicalShortestPath;
import com.arcadedb.query.opencypher.optimizer.plan.LogicalPlan;
import com.arcadedb.query.opencypher.optimizer.statistics.CostModel;
import com.arcadedb.query.opencypher.optimizer.statistics.IndexStatistics;
import com.arcadedb.query.opencypher.optimizer.statistics.StatisticsProvider;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.Property;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.BiPredicate;
import java.util.function.Predicate;
import java.util.function.UnaryOperator;

/**
 * Plans how the independently matched parts of a pattern are put together: the nodes of {@code MATCH (a:T), (b:T)},
 * the relationship components of {@code MATCH (a)-->(b), (c)-->(d)}, a lone node after a connected pattern.
 * <p>
 * Every such part used to be crossed with a {@link CartesianProduct} and the whole WHERE evaluated above it, so a
 * predicate on one part did not narrow it and a predicate relating two parts ran on every combination, while the
 * product held the whole of its right input in heap (issue #8584). Here:
 * <ul>
 *   <li>each conjunct of the WHERE that reads one part alone is applied to that part, below any join: in its scan
 *   when the part is a lone node, above its expansion otherwise;</li>
 *   <li>the parts are then joined, cheapest first, each one onto what is already joined: by an
 *   {@link IndexNestedLoopJoin} when a lone node has an index on the property a {@code node.property = expression}
 *   conjunct compares, which seeks it per row and buffers nothing, or a {@link MultiTypeIndexNestedLoopJoin} when the node has no
 *   label and the indexes cover every vertex; by a {@link ValueHashJoin} on the
 *   {@code left = right} conjuncts relating the two sides; by a {@link CartesianProduct} when nothing relates them;</li>
 *   <li>the conjuncts relating several parts stay in a filter above the joins, which decides every pair the joins let
 *   through.</li>
 * </ul>
 * The join order is greedy and left-deep: the cheapest pair first, then the cheapest part to join onto it. With three or
 * more parts a plan joining two later parts with each other before the first is not considered.
 * <p>
 * A conjunct reading one part is evaluated once per row of that part rather than once per combination: the same rows
 * pass, but a non-deterministic function in it (rand()) is called fewer times, which Cypher leaves unspecified.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
final class DisconnectedPatternJoinPlanner {
  /**
   * The cost of holding one row in a join buffer for the rest of the query: the heap it takes from every other query
   * running at the same time, and the reload of its records once the buffer is compact. It is what makes a join that
   * seeks an index per row win over a hash join of the same CPU, which holds the whole of one side.
   */
  static final double JOIN_BUFFER_COST_PER_ROW = 3.0;

  private final DatabaseInternal        database;
  private final LogicalPlan             logicalPlan;
  private final StatisticsProvider      statisticsProvider;
  /** Rows a join buffer holds in full before it turns compact; 0 when a write could change a record (see RowBuffer). */
  private final int                     compactAfterRows;
  private final List<BooleanExpression> crossConjuncts    = new ArrayList<>();
  private final List<BooleanExpression> residualConjuncts = new ArrayList<>();
  /** The conjunct each key {@link #equiJoinKeys} made comes from, by identity: what a join of an entry node decides (#15778). */
  private final Map<EquiJoinKey, BooleanExpression> keyConjuncts = new IdentityHashMap<>();
  private       Set<String>             allVariables;
  private       Unit                    driver;
  private       boolean                 subqueryBody = false;

  /** One independently matched part of the pattern. */
  static final class Unit {
    PhysicalOperator operator;
    final Set<String>          variables;
    /** The node, when the part is a lone node: only such a part can be joined by seeking an index. */
    final LogicalNode          node;
    final AnchorSelection      anchor;
    /** Pushes the conjuncts a component's anchor scan can decide into it, answering what is left; null for a node. */
    final UnaryOperator<BooleanExpression> anchorPushdown;
    final List<BooleanExpression>          localConjuncts = new ArrayList<>();
    BooleanExpression localFilter;
    /** The {@code node.property = constant} conjuncts of a lone node, by property: collected once, joined onto any part. */
    Map<String, EquiJoinKey>               constantKeys;

    Unit(final PhysicalOperator operator, final Set<String> variables, final LogicalNode node, final AnchorSelection anchor,
        final UnaryOperator<BooleanExpression> anchorPushdown) {
      this.operator = operator;
      this.variables = variables;
      this.node = node;
      this.anchor = anchor;
      this.anchorPushdown = anchorPushdown;
    }
  }

  /** What joining a part onto the parts already joined would cost, and how. */
  private record JoinChoice(Unit left, Unit right, Strategy strategy, double cost, long cardinality, EquiJoinKey[] keys,
                            IndexStatistics index, Map<String, EquiJoinKey> multiTypeKeys, InListJoinKey inList, Expression id) {
    JoinChoice(final Unit left, final Unit right, final Strategy strategy, final double cost, final long cardinality,
        final EquiJoinKey[] keys, final IndexStatistics index, final Map<String, EquiJoinKey> multiTypeKeys) {
      this(left, right, strategy, cost, cardinality, keys, index, multiTypeKeys, null, null);
    }
  }

  /** The elements an IN list the input row gives is guessed to hold, when it is not written element by element. */
  private static final int ROW_LIST_SIZE_GUESS = 10;

  /** The types of a label the input row gives are guessed to hold one vertex of this many. */
  private static final int ROW_LABEL_FRACTION_GUESS = 10;

  private enum Strategy {
    CARTESIAN_PRODUCT, HASH_JOIN, HASH_JOIN_BUILD_LEFT, INDEX_NESTED_LOOP, MULTI_TYPE_INDEX_NESTED_LOOP, ID_NESTED_LOOP
  }

  /**
   * A part of the pattern of a segment joined onto the rows of the segment by one of its nodes (#15778).
   *
   * @param joined    the rows of the segment with the entry node bound
   * @param entryNode the node of the part the join binds, which the rest of the part is expanded from
   * @param decided   the conjuncts the join decides on every row it hands on: the entry node's own, pushed into its seek or scan,
   *                  and the keys read from the left row, evaluated once per left row and tested on every row the join hands on
   */
  record EntryJoin(Unit joined, String entryNode, Set<BooleanExpression> decided) {
  }

  DisconnectedPatternJoinPlanner(final DatabaseInternal database, final LogicalPlan logicalPlan,
      final StatisticsProvider statisticsProvider, final boolean recordsReloadable) {
    this.database = database;
    this.logicalPlan = logicalPlan;
    this.statisticsProvider = statisticsProvider;
    this.compactAfterRows = recordsReloadable ? RowBuffer.DEFAULT_COMPACT_AFTER_ROWS : 0;
  }

  /**
   * Joins the parts, each narrowed by the conjuncts that read it alone, and filters the result by the rest of the WHERE.
   *
   * @param units                         the parts, in the order the pattern wrote them
   * @param whereFilters                  the WHERE predicates of the pattern, inline property maps included
   * @param relationshipVariablesByClause the relationship variables of every MATCH clause, for the uniqueness check
   *                                      two components of one clause owe each other
   */
  PhysicalOperator plan(final List<Unit> units, final List<BooleanExpression> whereFilters,
      final Map<Integer, Set<String>> relationshipVariablesByClause) {
    allVariables = new LinkedHashSet<>();
    for (final Unit unit : units)
      allVariables.addAll(unit.variables);

    final List<BooleanExpression> conjuncts = new ArrayList<>();
    for (final BooleanExpression filter : whereFilters)
      collectConjuncts(filter, conjuncts);
    for (final BooleanExpression conjunct : conjuncts)
      assign(conjunct, units);

    for (final Unit unit : units)
      applyLocalConjuncts(unit);

    final BiPredicate<Result, Result> pairFilter = needsUniquenessCheck(relationshipVariablesByClause) ?
        RelationshipUniquenessFilter.pushdownPredicate(relationshipVariablesByClause) : null;

    final List<Unit> remaining = new ArrayList<>(units);
    Unit joined = null;
    if (remaining.size() == 1) {
      joined = remaining.removeFirst();
      driver = joined;
    }
    while (!remaining.isEmpty()) {
      JoinChoice best = bestChoice(joined, remaining, true);
      if (best == null)
        best = bestChoice(joined, remaining, false);

      if (joined == null) {
        driver = best.left();
        remaining.remove(best.left());
      }
      remaining.remove(best.right());
      joined = join(best, pairFilter);
    }

    final List<BooleanExpression> topConjuncts = new ArrayList<>(crossConjuncts);
    topConjuncts.addAll(residualConjuncts);
    PhysicalOperator root = joined.operator;
    if (!topConjuncts.isEmpty()) {
      final long input = root.getEstimatedCardinality();
      root = new FilterOperator(root, and(topConjuncts),
          CostModel.saturatingAdd(root.getEstimatedCost(), CostModel.saturatingMultiply(input, CostModel.FILTER_COST_PER_ROW)),
          Math.max(1, input / 2));
    }
    return root;
  }

  /**
   * Joins one part of the pattern of a segment onto the rows of the segment (#15778): {@code left} is what the input rows and the
   * parts before bound, and stays the left side, so the rows keep the order of the input and a LIMIT after the segment stops its
   * reading. The part is joined by one of its nodes, its entry node:
   * <ul>
   *   <li>sought per left row in an index whose key the left row gives, whenever one qualifies, whatever the input rows are estimated
   *   at: the steps seek it per input row as well, and the estimate of the input rows is no count. Only a key the index holds more
   *   entries of than another node of the part has vertices enters at that node instead, as the steps keep the written order then
   *   (#15776);</li>
   *   <li>otherwise by a {@link ValueHashJoin} built on the node, or a {@link CartesianProduct} when no conjunct relates the two
   *   sides, the cheaper. Both execute the node's side again for each left row past the budget of their buffer instead of
   *   failing, as the steps walk the pattern again for each input row.</li>
   * </ul>
   * The hash join is never built on the left side, which would read every input row before the first answer.
   *
   * @param left       the rows of the segment so far; its variables are every name they hold
   * @param candidates the lone-node units of the nodes of the part, in pattern order
   * @param conjuncts  the top-level conjuncts of the WHERE of the segment, inline property maps included, not decided yet
   */
  EntryJoin joinEntry(final Unit left, final List<Unit> candidates, final List<BooleanExpression> conjuncts) {
    allVariables = new LinkedHashSet<>(left.variables);
    for (final Unit candidate : candidates)
      allVariables.addAll(candidate.variables);
    // A conjunct that reads another node of the pattern is no key of a candidate, nor decided by it
    allVariables.addAll(logicalPlan.getPatternNodes().keySet());
    for (final LogicalRelationship relationship : logicalPlan.getRelationships()) {
      allVariables.addAll(relationship.getBoundNames());
      if (relationship.getPathVariable() != null && !relationship.getPathVariable().isEmpty())
        allVariables.add(relationship.getPathVariable());
    }
    for (final LogicalShortestPath search : logicalPlan.getShortestPaths())
      allVariables.addAll(search.boundNames());

    crossConjuncts.clear();
    residualConjuncts.clear();
    keyConjuncts.clear();
    for (final BooleanExpression conjunct : conjuncts) {
      final Set<String> read = variablesRead(conjunct);
      if (read.isEmpty())
        continue;
      boolean local = false;
      for (final Unit candidate : candidates)
        if (candidate.variables.containsAll(read)) {
          candidate.localConjuncts.add(conjunct);
          local = true;
          break;
        }
      if (!local)
        crossConjuncts.add(conjunct);
    }

    // A record id the left row names looks one record up, an index seek whose key the left row gives a few: either wins over a join
    // that reads the node's side whole, whatever the estimates of the input rows say, as the steps make them per input row (#15778)
    JoinChoice byId = null;
    JoinChoice seek = null;
    JoinChoice other = null;
    // A node whose labels another one of the part tells is entered by only when each of them waits for another
    final List<Unit> entries = new ArrayList<>(candidates);
    entries.removeIf(candidate -> waitsForItsLabels(candidate, left, candidates));
    for (final Unit candidate : entries.isEmpty() ? candidates : entries) {
      if (subqueryBody && isHashedWhole(left, candidate))
        // The filter above the join evaluates them on the rows of the key alone
        candidate.localConjuncts.clear();
      else
        applyLocalConjuncts(candidate);
      final JoinChoice fetched = idNestedLoop(left, candidate);
      if (fetched != null) {
        byId = cheaper(byId, fetched);
        continue;
      }
      if (byId != null)
        continue;
      final EquiJoinKey[] keys = equiJoinKeys(left, candidate);
      JoinChoice sought = rowLabelsNestedLoop(left, candidate, keys);
      if (sought == null)
        sought = indexNestedLoop(left, candidate, keys);
      if (sought == null)
        sought = inListNestedLoop(left, candidate);
      if (sought != null) {
        seek = cheaper(seek, sought);
        continue;
      }
      other = cheaper(other, entryJoinWithoutIndex(left, candidate, keys));
    }

    // A seek whose key the index holds more entries of than another node of the part has vertices is no reason to enter the part
    // there: that node is read once and expanded instead, as the steps keep the written order then (#15776)
    final JoinChoice best = byId != null ? byId : seek != null && !readsFewerThanTheSeek(other, seek, left) ? seek : other;
    final Unit joined = join(best, null);
    final Set<BooleanExpression> decided = Collections.newSetFromMap(new IdentityHashMap<>());
    decided.addAll(best.right().localConjuncts);
    // The join evaluates the keys read from the input row once per row and decides them, as the steps check every candidate against
    // the value they resolved once for the row (#12179): the WHERE above does not evaluate them again
    // Left rows estimated as one are the ones the clauses before can only give one of: the right side is streamed to that row
    final boolean oneLeftRow = left.operator.getEstimatedCardinality() <= 1;
    switch (joined.operator) {
    case CartesianProduct product -> {
      product.setReexecuteRightPastBudget(true);
      product.setOneLeftRow(oneLeftRow);
    }
    case ValueHashJoin hashJoin -> {
      hashJoin.setReexecuteRightPastBudget(true);
      hashJoin.setOneLeftRow(oneLeftRow);
      hashJoin.decideKeys(decidedComparisons(best.keys(), decided));
    }
    case IndexNestedLoopJoin indexSeek -> indexSeek.decideKeys(decidedComparisons(best.keys(), decided));
    case MultiTypeIndexNestedLoopJoin multiTypeSeek -> {
      final Map<String, ComparisonExpression> comparisons = new HashMap<>();
      for (final Map.Entry<String, EquiJoinKey> key : best.multiTypeKeys().entrySet()) {
        final BooleanExpression conjunct = keyConjuncts.get(key.getValue());
        if (conjunct != null) {
          comparisons.put(key.getKey(), equalityOf(conjunct));
          decided.add(conjunct);
        }
      }
      multiTypeSeek.decideKeys(comparisons);
    }
    default -> {
    }
    }
    return new EntryJoin(joined, best.right().node.getVariable(), decided);
  }

  /**
   * Whether entering the part at the node of {@code other}, read whole and expanded from, reads fewer vertices per left row than the
   * seek would find: the seek's key holds more entries of the index than that node has vertices (#15776).
   */
  private static boolean readsFewerThanTheSeek(final JoinChoice other, final JoinChoice seek, final Unit left) {
    if (other == null)
      return false;
    final long leftRows = Math.max(1, left.operator.getEstimatedCardinality());
    final long rowsPerSeek = seek.cardinality() / leftRows;
    return Math.max(1, other.right().operator.getEstimatedCardinality()) < rowsPerSeek;
  }

  /** Per key, the comparison it was written as when it comes from a conjunct relating the two sides, null for a constant. */
  private ComparisonExpression[] decidedComparisons(final EquiJoinKey[] keys, final Set<BooleanExpression> decided) {
    final ComparisonExpression[] comparisons = new ComparisonExpression[keys.length];
    for (int i = 0; i < keys.length; i++) {
      final BooleanExpression conjunct = keyConjuncts.get(keys[i]);
      if (conjunct != null) {
        comparisons[i] = equalityOf(conjunct);
        decided.add(conjunct);
      }
    }
    return comparisons;
  }

  /** The product of the two sides, or the hash join built on the right one when conjuncts relate them: the cheaper. */
  private JoinChoice entryJoinWithoutIndex(final Unit left, final Unit right, final EquiJoinKey[] keys) {
    final double inputCost = CostModel.saturatingAdd(left.operator.getEstimatedCost(), right.operator.getEstimatedCost());
    final long leftRows = Math.max(1, left.operator.getEstimatedCardinality());
    final long rightRows = Math.max(1, right.operator.getEstimatedCardinality());
    final long productRows = CostModel.saturatingCardinalityProduct(leftRows, rightRows);
    JoinChoice best = new JoinChoice(left, right, Strategy.CARTESIAN_PRODUCT,
        CostModel.saturatingAdd(inputCost, CostModel.saturatingAdd(
            CostModel.saturatingMultiply(productRows, CostModel.FILTER_COST_PER_ROW),
            CostModel.saturatingMultiply(rightRows, JOIN_BUFFER_COST_PER_ROW))), productRows, null, null, null);
    if (keys.length > 0) {
      final JoinChoice hashJoin = new JoinChoice(left, right, Strategy.HASH_JOIN,
          CostModel.saturatingAdd(inputCost, hashJoinCost(rightRows, leftRows)), Math.max(leftRows, rightRows), keys, null, null);
      // Onto one left row neither join holds the right side: the hash join compares the key of each right row as it streams, where
      // the product would merge every right row with the left one for the filter above to read the key
      best = leftRows <= 1 ? hashJoin : cheaper(best, hashJoin);
    }
    return best;
  }

  /**
   * Whether the candidate is a scan of its label that only a hash join on a key relates to the left rows. In the body of a subquery
   * that join compares the key of every node with the one row the body starts from, so what the WHERE asks of the node alone is asked
   * after the key, as the steps do: before it, it would be evaluated on every node of the label for each outer row (#15593).
   */
  private boolean isHashedWhole(final Unit left, final Unit candidate) {
    if (candidate.localConjuncts.isEmpty() || !(candidate.operator instanceof NodeByLabelScan) || idNestedLoop(left, candidate) != null)
      return false;
    final EquiJoinKey[] keys = equiJoinKeys(left, candidate);
    return keys.length > 0 && indexNestedLoop(left, candidate, keys) == null && inListNestedLoop(left, candidate) == null;
  }

  /** Whether the joins planned run in the body of a subquery, once for each row of the enclosing statement (#15593). */
  void setSubqueryBody(final boolean subqueryBody) {
    this.subqueryBody = subqueryBody;
  }

  /** The part the plan starts from: its anchor is the plan's anchor. */
  Unit getDriver() {
    return driver;
  }

  private void assign(final BooleanExpression conjunct, final List<Unit> units) {
    final Set<String> read = variablesRead(conjunct);
    if (read.isEmpty()) {
      residualConjuncts.add(conjunct);
      return;
    }
    for (final Unit unit : units)
      if (unit.variables.containsAll(read)) {
        unit.localConjuncts.add(conjunct);
        return;
      }
    crossConjuncts.add(conjunct);
  }

  private void applyLocalConjuncts(final Unit unit) {
    if (unit.localConjuncts.isEmpty())
      return;
    unit.localFilter = and(unit.localConjuncts);

    BooleanExpression rest = unit.localFilter;
    if (unit.node != null && unit.operator instanceof NodeByLabelScan scan) {
      scan.pushDownFilter(rest);
      rest = null;
    } else if (unit.node != null && unit.operator instanceof AllNodesScan scan) {
      scan.pushDownFilter(rest);
      rest = null;
    } else if (unit.node != null && unit.operator instanceof MultiTypeNodeSeek seek) {
      seek.pushDownFilter(rest);
      rest = null;
    } else if (unit.node != null && unit.operator instanceof NodeIndexSeek seek) {
      // Evaluated once per vertex the seek returns (issue #8537)
      seek.pushDownFilter(rest);
      rest = null;
    } else if (unit.anchorPushdown != null)
      rest = unit.anchorPushdown.apply(rest);

    if (rest != null) {
      final PhysicalOperator input = unit.operator;
      unit.operator = new FilterOperator(input, rest,
          CostModel.saturatingAdd(input.getEstimatedCost(),
              CostModel.saturatingMultiply(input.getEstimatedCardinality(), CostModel.FILTER_COST_PER_ROW)),
          Math.max(1, input.getEstimatedCardinality() / 2));
    }
  }

  /**
   * The cheapest join of two of the parts, or of one onto {@code joined}.
   *
   * @param inOrder whether a node whose dynamic labels other parts tell is left until they are joined (#15593): before, it is any vertex,
   *                of types the user may not be allowed to read. Null when every part waits for another
   */
  private JoinChoice bestChoice(final Unit joined, final List<Unit> remaining, final boolean inOrder) {
    JoinChoice best = null;
    for (final Unit left : joined != null ? List.of(joined) : remaining) {
      if (inOrder && joined == null && waitsForItsLabels(left, null, remaining))
        continue;
      for (final Unit right : remaining)
        if (left != right && !(inOrder && waitsForItsLabels(right, left, remaining)))
          best = cheaper(best, choose(left, right));
    }
    return best;
  }

  /** Whether the dynamic labels of the node of {@code unit} read names that {@code left} does not hold and the other parts do. */
  private boolean waitsForItsLabels(final Unit unit, final Unit left, final List<Unit> remaining) {
    final NodePattern node = unit.node == null ? null : unit.node.getRowLabels();
    if (node == null)
      return false;
    final Set<String> missing = new HashSet<>();
    for (final Expression label : node.getDynamicLabels())
      missing.addAll(variablesRead(label));
    if (left != null)
      missing.removeAll(left.variables);
    if (missing.isEmpty())
      return false;
    for (final Unit other : remaining)
      if (other != unit)
        missing.removeAll(other.variables);
    return missing.isEmpty();
  }

  private JoinChoice choose(final Unit left, final Unit right) {
    final EquiJoinKey[] keys = equiJoinKeys(left, right);
    final JoinChoice byRowLabels = rowLabelsNestedLoop(left, right, keys);
    if (byRowLabels != null)
      return byRowLabels;

    final double inputCost = CostModel.saturatingAdd(left.operator.getEstimatedCost(), right.operator.getEstimatedCost());
    final long leftRows = Math.max(1, left.operator.getEstimatedCardinality());
    final long rightRows = Math.max(1, right.operator.getEstimatedCardinality());

    // Nothing relates the two sides: every left row meets every right row, which the product holds in its buffer
    final long productRows = CostModel.saturatingCardinalityProduct(leftRows, rightRows);
    JoinChoice best = new JoinChoice(left, right, Strategy.CARTESIAN_PRODUCT,
        CostModel.saturatingAdd(inputCost, CostModel.saturatingAdd(
            CostModel.saturatingMultiply(productRows, CostModel.FILTER_COST_PER_ROW),
            CostModel.saturatingMultiply(rightRows, JOIN_BUFFER_COST_PER_ROW))), productRows, null, null, null);

    if (keys.length > 0) {
      // Either side can be the one held in the hash table: the smaller, since it is held for the rest of the query. The
      // left one is what is already joined, which a pattern of three or more parts may have narrowed well below the part
      // joined onto it
      final long joinedRows = Math.max(leftRows, rightRows);
      best = cheaper(best, new JoinChoice(left, right, Strategy.HASH_JOIN,
          CostModel.saturatingAdd(inputCost, hashJoinCost(rightRows, leftRows)), joinedRows, keys, null, null));
      best = cheaper(best, new JoinChoice(left, right, Strategy.HASH_JOIN_BUILD_LEFT,
          CostModel.saturatingAdd(inputCost, hashJoinCost(leftRows, rightRows)), joinedRows, keys, null, null));
    }

    return cheaper(best, indexNestedLoop(left, right, keys));
  }

  private static double hashJoinCost(final long buildRows, final long probeRows) {
    return CostModel.saturatingAdd(
        CostModel.saturatingMultiply(buildRows, CostModel.HASH_BUILD_COST_PER_ROW + JOIN_BUFFER_COST_PER_ROW),
        CostModel.saturatingMultiply(probeRows, CostModel.HASH_PROBE_COST_PER_ROW));
  }

  /**
   * Joining a lone node by seeking, for every left row, an index whose leading properties the conjuncts pin: each to an
   * expression of the left row or to a constant, at least one to the left row. Null when no index qualifies.
   */
  private JoinChoice indexNestedLoop(final Unit left, final Unit right, final EquiJoinKey[] crossKeys) {
    final LogicalNode node = right.node;
    if (node == null || node.getLabels().size() > 1 && !node.isLabelDisjunction())
      return null;
    final String variable = node.getVariable();
    final String label = node.getFirstLabel();

    // property -> the key it is sought by: from the left row first, a constant otherwise
    final Map<String, EquiJoinKey> fromLeft = new HashMap<>();
    for (final EquiJoinKey key : crossKeys)
      if (key.right() instanceof PropertyAccessExpression access && variable.equals(access.getVariableName()))
        fromLeft.putIfAbsent(access.getPropertyName(), key);
    if (fromLeft.isEmpty())
      return null;
    if (right.constantKeys == null) {
      right.constantKeys = new HashMap<>();
      for (final BooleanExpression conjunct : right.localConjuncts)
        collectConstantEqualities(conjunct, variable, right.constantKeys);
    }
    final Map<String, EquiJoinKey> constants = right.constantKeys;
    if (node.getLabels().isEmpty() || node.isLabelDisjunction())
      return multiTypeIndexNestedLoop(left, right, fromLeft, constants);

    IndexStatistics bestIndex = null;
    EquiJoinKey[] bestKeys = null;
    boolean bestUnique = false;
    for (final IndexStatistics candidate : statisticsProvider.getIndexesForType(label)) {
      final TypeIndex index = typeIndex(candidate.getIndexName());
      if (index == null)
        continue;
      final Type[] keyTypes = index.getKeyTypes();
      final List<EquiJoinKey> keys = new ArrayList<>();
      boolean readsLeft = false;
      for (int i = 0; i < candidate.getPropertyNames().size() && i < keyTypes.length; i++) {
        final String property = candidate.getPropertyNames().get(i);
        EquiJoinKey key = fromLeft.get(property);
        if (key != null && (holdsOtherValuesThan(key.left(), keyTypes[i])
            || index.getType() != Schema.INDEX_TYPE.LSM_TREE && holdsFloatsAgainstDoubles(key.left(), keyTypes[i])))
          // Every left row would read the label instead of seeking it: the hash join is the one to compare
          key = null;
        if (key != null)
          readsLeft = true;
        else
          key = constants.get(property);
        if (key == null || !IndexNestedLoopJoin.canSeek(keyTypes[i], index.getType()))
          break;
        keys.add(key);
      }
      if (!readsLeft || keys.isEmpty())
        continue;
      final boolean wholeKey = keys.size() == candidate.getPropertyNames().size();
      // A key prefix is a range of the ordered index, which only an LSM tree walks
      if (!wholeKey && index.getType() != Schema.INDEX_TYPE.LSM_TREE)
        continue;
      final boolean unique = wholeKey && candidate.isUnique();
      if (bestKeys == null || keys.size() > bestKeys.length || (keys.size() == bestKeys.length && unique && !bestUnique)) {
        bestIndex = candidate;
        bestKeys = keys.toArray(new EquiJoinKey[0]);
        bestUnique = unique;
      }
    }
    if (bestIndex == null)
      return null;

    final long leftRows = Math.max(1, left.operator.getEstimatedCardinality());
    final long typeRows = Math.max(1, statisticsProvider.getCardinality(label));
    final long rowsPerSeek = bestUnique ? 1 : statisticsProvider.estimateRowsPerKey(bestIndex.getIndexName(), bestKeys.length, typeRows);
    final double seeks = CostModel.saturatingMultiply(leftRows,
        CostModel.INDEX_SEEK_COST + rowsPerSeek * CostModel.INDEX_LOOKUP_COST_PER_ROW);
    return new JoinChoice(left, right, Strategy.INDEX_NESTED_LOOP, CostModel.saturatingAdd(left.operator.getEstimatedCost(), seeks),
        CostModel.saturatingCardinalityProduct(leftRows, rowsPerSeek), bestKeys, bestIndex, null);
  }

  /**
   * The same for a node with no label (#15730), sought in the indexes of every vertex type, or with a disjunction of labels
   * ({@code A|B}, #15778), sought in the indexes of the types of any of them. Null when no index reads the left row, and when a type
   * no index covers holds vertices: they would be walked once per left row.
   */
  private JoinChoice multiTypeIndexNestedLoop(final Unit left, final Unit right, final Map<String, EquiJoinKey> fromLeft,
      final Map<String, EquiJoinKey> constants) {
    final LogicalNode node = right.node;
    final StatisticsProvider.MultiTypeCover cover = statisticsProvider.coverOfVertexTypes(node.getLabels(), node.isLabelDisjunction(),
        (properties, keyTypes) -> {
          boolean readsLeft = false;
          for (int i = 0; i < properties.size(); i++) {
            final EquiJoinKey key = fromLeft.get(properties.get(i));
            if (key != null)
              readsLeft = true;
            else if (!constants.containsKey(properties.get(i)))
              return false;
            if (!IndexNestedLoopJoin.isSeekableKeyType(keyTypes[i]) || key != null && isNoKeyOf(key.left(), keyTypes[i]))
              return false;
          }
          return readsLeft;
        });
    if (cover == null || cover.walked() > 0)
      return null;

    final Map<String, EquiJoinKey> keys = new HashMap<>(constants);
    keys.putAll(fromLeft);
    final long leftRows = Math.max(1, left.operator.getEstimatedCardinality());
    final long rowsPerSeek = Math.max(1, (long) cover.rowsPerValue());
    final double seeks = CostModel.saturatingMultiply(leftRows,
        cover.indexes() * CostModel.INDEX_SEEK_COST + rowsPerSeek * CostModel.INDEX_LOOKUP_COST_PER_ROW);
    return new JoinChoice(left, right, Strategy.MULTI_TYPE_INDEX_NESTED_LOOP,
        CostModel.saturatingAdd(left.operator.getEstimatedCost(), seeks),
        CostModel.saturatingCardinalityProduct(leftRows, rowsPerSeek), null, null, keys);
  }

  /**
   * The node of {@code right} whose dynamic labels the rows of {@code left} tell, {@code (n:$(row.label))}, or null when it has no such
   * label or one reads a name those rows do not hold.
   */
  private NodePattern rowLabelsReadFrom(final Unit left, final Unit right) {
    final NodePattern node = right.node == null ? null : right.node.getRowLabels();
    if (node == null)
      return null;
    boolean readsLeft = false;
    for (final Expression label : node.getDynamicLabels()) {
      final Set<String> read = variablesRead(label);
      if (!left.variables.containsAll(read))
        return null;
      readsLeft |= !read.isEmpty();
    }
    return readsLeft ? node : null;
  }

  /**
   * Joining a node whose dynamic labels the left row tells, {@code (n:$(row.label) {id: row.id})}, by reading for every left row the
   * types of its labels only (#15593): by the indexes the values of the row pin, or else whole, as the steps do. Any other join reads
   * every vertex. Null when the left row does not tell them.
   */
  private JoinChoice rowLabelsNestedLoop(final Unit left, final Unit right, final EquiJoinKey[] crossKeys) {
    if (rowLabelsReadFrom(left, right) == null)
      return null;

    final String variable = right.node.getVariable();
    // property -> the value it is sought by: from the left row first, a constant otherwise
    final Map<String, EquiJoinKey> fromLeft = new HashMap<>();
    for (final EquiJoinKey key : crossKeys)
      if (key.right() instanceof PropertyAccessExpression access && variable.equals(access.getVariableName()))
        fromLeft.putIfAbsent(access.getPropertyName(), key);
    final Map<String, EquiJoinKey> keys = new HashMap<>();
    for (final BooleanExpression conjunct : right.localConjuncts)
      collectConstantEqualities(conjunct, variable, keys);
    keys.putAll(fromLeft);

    InListJoinKey inList = null;
    if (keys.isEmpty())
      for (final BooleanExpression conjunct : crossConjuncts)
        if (inList == null)
          inList = inListKeyOf(conjunct, left, variable);

    final long leftRows = Math.max(1, left.operator.getEstimatedCardinality());
    // Which types a row reads is not known here, so a walk of them is taken for a part of all the vertices
    final long rowsPerLeft = keys.isEmpty() && inList == null ?
        Math.max(1, statisticsProvider.getReadableVertexCardinality() / ROW_LABEL_FRACTION_GUESS) : 1;
    return new JoinChoice(left, right, Strategy.MULTI_TYPE_INDEX_NESTED_LOOP,
        CostModel.saturatingAdd(left.operator.getEstimatedCost(), CostModel.saturatingMultiply(leftRows,
            CostModel.INDEX_SEEK_COST + rowsPerLeft * CostModel.INDEX_LOOKUP_COST_PER_ROW)),
        CostModel.saturatingCardinalityProduct(leftRows, rowsPerLeft), null, null, keys, inList, null);
  }

  /** The {@code variable.p IN <list>} a node can be sought by when the left row gives the list, or null when the conjunct is none. */
  private InListJoinKey inListKeyOf(final BooleanExpression conjunct, final Unit left, final String variable) {
    return unwrap(conjunct) instanceof InExpression in && in.getExpression() instanceof PropertyAccessExpression access
        && variable.equals(access.getVariableName()) && readsTheLeftRowOnly(in.getList(), left) ?
        new InListJoinKey(access.getPropertyName(), in) :
        null;
  }

  /**
   * Joining a node by seeking, for every left row, the keys of an {@code n.p IN <list>} conjunct whose list the left row gives, in
   * the indexes on {@code p} alone of the types its labels select, as the steps do (#12546, #15778). Null when no conjunct has that
   * shape, and when a type no such index covers holds vertices: they would be walked once per left row. The conjunct is not decided
   * by the join: the WHERE above evaluates it on every row, as the steps' filter does.
   */
  private JoinChoice inListNestedLoop(final Unit left, final Unit right) {
    final LogicalNode node = right.node;
    if (node == null || node.getLabels().size() > 1 && !node.isLabelDisjunction())
      return null;
    final String variable = node.getVariable();
    for (final BooleanExpression conjunct : crossConjuncts) {
      final InListJoinKey sought = inListKeyOf(conjunct, left, variable);
      if (sought == null)
        continue;
      final InExpression in = sought.in();
      final String property = sought.property();
      final StatisticsProvider.MultiTypeCover cover = statisticsProvider.coverOfVertexTypes(node.getLabels(), node.isLabelDisjunction(),
          (properties, keyTypes) -> properties.size() == 1 && properties.getFirst().equals(property)
              && IndexNestedLoopJoin.isSeekableKeyType(keyTypes[0]));
      if (cover == null || cover.walked() > 0)
        continue;
      final int elements = in.getList().size() > 1 ? in.getList().size() : ROW_LIST_SIZE_GUESS;
      final long leftRows = Math.max(1, left.operator.getEstimatedCardinality());
      final long rowsPerSeek = Math.max(1, (long) (cover.rowsPerValue() * elements));
      final double seeks = CostModel.saturatingMultiply(leftRows,
          cover.indexes() * elements * CostModel.INDEX_SEEK_COST + rowsPerSeek * CostModel.INDEX_LOOKUP_COST_PER_ROW);
      return new JoinChoice(left, right, Strategy.MULTI_TYPE_INDEX_NESTED_LOOP, CostModel.saturatingAdd(left.operator.getEstimatedCost(), seeks),
          CostModel.saturatingCardinalityProduct(leftRows, rowsPerSeek), null, null, Map.of(), sought, null);
    }
    return null;
  }

  /**
   * Joining a node by the record id the left row names for it, {@code id(n) = row.rid} or {@code elementId(n) = rid}: one record per
   * left row (#15778). Null when no conjunct has that shape. The conjunct is not decided by the join: the WHERE above compares the id
   * with the value on every row, as the steps' filter does.
   */
  private JoinChoice idNestedLoop(final Unit left, final Unit right) {
    final LogicalNode node = right.node;
    if (node == null || node.getLabels().size() > 1 && !node.isLabelDisjunction())
      return null;
    final String variable = node.getVariable();
    for (final BooleanExpression conjunct : crossConjuncts) {
      final ComparisonExpression comparison = equalityOf(conjunct);
      if (comparison == null)
        continue;
      final Expression id;
      if (RowIdLookup.isIdOf(comparison.getLeft(), variable))
        id = comparison.getRight();
      else if (RowIdLookup.isIdOf(comparison.getRight(), variable))
        id = comparison.getLeft();
      else
        continue;
      if (!readsTheLeftRowOnly(List.of(id), left))
        continue;
      final long leftRows = Math.max(1, left.operator.getEstimatedCardinality());
      return new JoinChoice(left, right, Strategy.ID_NESTED_LOOP, CostModel.saturatingAdd(left.operator.getEstimatedCost(),
          CostModel.saturatingMultiply(leftRows, CostModel.INDEX_LOOKUP_COST_PER_ROW)), leftRows, null, null, null, null, id);
    }
    return null;
  }

  /** Whether the expressions read the left row, and nothing else the pattern binds. */
  private boolean readsTheLeftRowOnly(final List<Expression> expressions, final Unit left) {
    boolean readsLeft = false;
    for (final Expression expression : expressions) {
      final Set<String> read = variablesRead(expression);
      if (!left.variables.containsAll(read))
        return false;
      readsLeft |= !read.isEmpty();
    }
    return readsLeft;
  }

  /**
   * {@link #holdsOtherValuesThan}, and a number with a fraction against an integer key too, which the indexes of several types are
   * not sought by ({@code MultiTypeNodeIndexPlan.isKeyableBy}).
   */
  private boolean isNoKeyOf(final Expression expression, final Type indexKeyType) {
    final Property property = declaredPropertyOf(expression);
    if (property == null)
      return false;
    if (property.getType() == Type.FLOAT && indexKeyType == Type.DOUBLE)
      // the doubles a FLOAT equals are found by an ordered index alone (#15884), which these indexes need not be
      return true;
    final boolean fraction = property.getType() == Type.FLOAT || property.getType() == Type.DOUBLE;
    return kindOf(property.getType()) != kindOf(indexKeyType) || property.getType() == Type.DECIMAL
        || fraction && indexKeyType != Type.FLOAT && indexKeyType != Type.DOUBLE;
  }

  private Unit join(final JoinChoice choice, final BiPredicate<Result, Result> pairFilter) {
    final Unit left = choice.left();
    final Unit right = choice.right();
    final PhysicalOperator operator = switch (choice.strategy()) {
      // No relationship uniqueness to test: the sought part is a lone node, which binds no relationship
      case INDEX_NESTED_LOOP -> new IndexNestedLoopJoin(left.operator, right.node.getVariable(), right.node.getFirstLabel(),
          choice.index().getIndexName(), choice.index().getPropertyNames(), choice.keys(), right.localFilter, choice.cost(),
          choice.cardinality());
      case MULTI_TYPE_INDEX_NESTED_LOOP -> new MultiTypeIndexNestedLoopJoin(left.operator, right.node.getVariable(),
          right.node.getLabels(), right.node.isLabelDisjunction(), choice.multiTypeKeys(), choice.inList(), right.localFilter,
          choice.cost(), choice.cardinality(), rowLabelsReadFrom(left, right));
      case ID_NESTED_LOOP -> new IdNestedLoopJoin(left.operator, right.node.getVariable(), right.node.getLabels(),
          right.node.isLabelDisjunction(), choice.id(), right.localFilter, choice.cost(), choice.cardinality(),
          rowLabelsReadFrom(left, right));
      case HASH_JOIN, HASH_JOIN_BUILD_LEFT -> {
        final ValueHashJoin hashJoin = new ValueHashJoin(left.operator, right.operator, choice.keys(), choice.cost(),
            choice.cardinality(), pairFilter, choice.strategy() == Strategy.HASH_JOIN_BUILD_LEFT);
        hashJoin.setCompactAfterRows(compactAfterRows);
        yield hashJoin;
      }
      case CARTESIAN_PRODUCT -> {
        final CartesianProduct product = new CartesianProduct(left.operator, right.operator, choice.cost(), choice.cardinality(),
            pairFilter);
        product.setCompactAfterRows(compactAfterRows);
        yield product;
      }
    };

    final Set<String> variables = new LinkedHashSet<>(left.variables);
    variables.addAll(right.variables);
    return new Unit(operator, variables, null, left.anchor, null);
  }

  /** The conjuncts {@code left = right} of the WHERE whose sides read one of the two parts each. */
  private EquiJoinKey[] equiJoinKeys(final Unit left, final Unit right) {
    final List<EquiJoinKey> keys = new ArrayList<>();
    for (final BooleanExpression conjunct : crossConjuncts) {
      final ComparisonExpression comparison = equalityOf(conjunct);
      if (comparison == null)
        continue;
      final Set<String> first = variablesRead(comparison.getLeft());
      final Set<String> second = variablesRead(comparison.getRight());
      if (first.isEmpty() || second.isEmpty())
        continue;
      final EquiJoinKey key;
      if (left.variables.containsAll(first) && right.variables.containsAll(second))
        key = EquiJoinKey.of(comparison.getLeft(), comparison.getRight());
      else if (left.variables.containsAll(second) && right.variables.containsAll(first))
        key = EquiJoinKey.of(comparison.getRight(), comparison.getLeft());
      else
        continue;
      final EquiJoinKey read = key.withFloatReading(floatReading(key));
      keys.add(read);
      keyConjuncts.put(read, conjunct);
    }
    return keys.toArray(new EquiJoinKey[0]);
  }

  /**
   * {@link EquiJoinKey.FloatReading#DECLARED} when a side of the key reads a property every type its node can be declares FLOAT, so
   * that side holds FLOATs (and what it held before the declaration) and every number of the key is keyed by the float it narrows to;
   * {@link EquiJoinKey.FloatReading#NONE} otherwise (#15778).
   */
  private EquiJoinKey.FloatReading floatReading(final EquiJoinKey key) {
    return isDeclaredFloat(key.left()) || isDeclaredFloat(key.right()) ? EquiJoinKey.FloatReading.DECLARED :
        EquiJoinKey.FloatReading.NONE;
  }

  /**
   * Whether an expression reads a property of a pattern node that every type its labels can be declares FLOAT: the label's types and
   * their subtypes, which can declare the property on their own. A read whose record the plan does not know is not.
   */
  private boolean isDeclaredFloat(final Expression expression) {
    if (!(expression instanceof PropertyAccessExpression access))
      return false;
    final LogicalNode node = logicalPlan.getPatternNode(access.getVariableName());
    if (node == null || node.getLabels().isEmpty())
      return false;
    final List<DocumentType> types = new ArrayList<>();
    for (final String label : node.getLabels()) {
      final DocumentType type = database.getSchema().getTypeOrNull(label);
      if (type != null)
        types.add(type);
    }
    if (types.isEmpty())
      return false;
    for (int i = 0; i < types.size(); i++) {
      final Property property = types.get(i).getPolymorphicPropertyIfExists(access.getPropertyName());
      if (property == null || property.getType() != Type.FLOAT)
        return false;
      types.addAll(types.get(i).getSubTypes());
    }
    return true;
  }

  /**
   * Whether an expression of the left row is known to hold values an index of the given key type cannot seek: a
   * property the schema declares with a type of another kind - a number against a string index, whose equality with a
   * string spelling a RID makes {@link IndexNestedLoopJoin} read the whole label for every row. An undeclared property
   * or another expression is not known, and is sought.
   */
  private boolean holdsOtherValuesThan(final Expression expression, final Type indexKeyType) {
    final Property property = declaredPropertyOf(expression);
    return property != null && kindOf(property.getType()) != kindOf(indexKeyType);
  }

  /**
   * Whether an expression of the left row is declared to hold FLOATs and is compared with DOUBLE keys: each is equal to every double that
   * narrows to it, which an index with no key order cannot find, so every left row would read the whole label (#15884).
   */
  private boolean holdsFloatsAgainstDoubles(final Expression expression, final Type indexKeyType) {
    final Property property = declaredPropertyOf(expression);
    return property != null && property.getType() == Type.FLOAT && indexKeyType == Type.DOUBLE;
  }

  /** The declaration of the property an expression reads from a node of one label, null when it is not such an expression. */
  private Property declaredPropertyOf(final Expression expression) {
    if (!(expression instanceof PropertyAccessExpression access))
      return null;
    final LogicalNode node = logicalPlan.getPatternNode(access.getVariableName());
    if (node == null || node.getLabels().size() != 1 || node.isLabelDisjunction())
      return null;
    final DocumentType type = database.getSchema().getTypeOrNull(node.getFirstLabel());
    return type == null ? null : type.getPolymorphicPropertyIfExists(access.getPropertyName());
  }

  /** The kind of value a type holds, as far as an index seek is concerned: text, number, boolean, or anything else. */
  private static int kindOf(final Type type) {
    return switch (type) {
      case STRING -> 0;
      case BYTE, SHORT, INTEGER, LONG, FLOAT, DOUBLE, DECIMAL -> 1;
      case BOOLEAN -> 2;
      default -> 3;
    };
  }

  /** The {@code variable.property = constant} conjuncts, keyed by property: the constant side is the key. */
  private static void collectConstantEqualities(final BooleanExpression conjunct, final String variable,
      final Map<String, EquiJoinKey> constants) {
    final ComparisonExpression comparison = equalityOf(conjunct);
    if (comparison == null)
      return;
    if (comparison.getLeft() instanceof PropertyAccessExpression access && variable.equals(access.getVariableName())
        && isConstant(comparison.getRight()))
      constants.putIfAbsent(access.getPropertyName(), EquiJoinKey.of(comparison.getRight(), comparison.getLeft()));
    else if (comparison.getRight() instanceof PropertyAccessExpression access && variable.equals(access.getVariableName())
        && isConstant(comparison.getLeft()))
      constants.putIfAbsent(access.getPropertyName(), EquiJoinKey.of(comparison.getLeft(), comparison.getRight()));
  }

  /** A value every row of the part shares: a literal, a parameter, or a part of one (issue #11480), see {@link RowIndependentValues}. */
  private static boolean isConstant(final Expression expression) {
    return RowIndependentValues.isParameterDerived(expression);
  }

  private TypeIndex typeIndex(final String indexName) {
    // null when dropped since the statistics were collected: no seek to plan on it
    return SchemaIndexes.findByName(database.getSchema(), indexName) instanceof TypeIndex typeIndex ? typeIndex : null;
  }

  private Set<String> variablesRead(final BooleanExpression expression) {
    return variablesRead(variable -> CypherVariableUsage.expressionReferencesVariable(expression, variable));
  }

  private Set<String> variablesRead(final Expression expression) {
    return variablesRead(variable -> CypherVariableUsage.expressionReferencesVariable(expression, variable));
  }

  private Set<String> variablesRead(final Predicate<String> reads) {
    final Set<String> read = new LinkedHashSet<>();
    for (final String variable : allVariables)
      if (reads.test(variable))
        read.add(variable);
    return read;
  }

  private static JoinChoice cheaper(final JoinChoice current, final JoinChoice candidate) {
    if (candidate == null)
      return current;
    if (current == null || candidate.cost() < current.cost())
      return candidate;
    return current;
  }

  private static boolean needsUniquenessCheck(final Map<Integer, Set<String>> relationshipVariablesByClause) {
    if (relationshipVariablesByClause == null)
      return false;
    for (final Set<String> variables : relationshipVariablesByClause.values())
      if (variables.size() > 1)
        return true;
    return false;
  }

  private static void collectConjuncts(final BooleanExpression expression, final List<BooleanExpression> conjuncts) {
    if (expression == null)
      return;
    final BooleanExpression unwrapped = unwrap(expression);
    if (unwrapped instanceof LogicalExpression logical && logical.getOperator() == LogicalExpression.Operator.AND) {
      collectConjuncts(logical.getLeft(), conjuncts);
      collectConjuncts(logical.getRight(), conjuncts);
    } else
      conjuncts.add(expression);
  }

  /**
   * The equality a conjunct holds on: {@code a = b} itself, or {@code a = b} for {@code NOT (a <> b)}, which holds exactly where the
   * equality does and is null where it is null (#12281), as the anchor and the steps read it; null for any other conjunct.
   */
  private static ComparisonExpression equalityOf(final BooleanExpression conjunct) {
    final BooleanExpression unwrapped = unwrap(conjunct);
    if (unwrapped instanceof ComparisonExpression comparison)
      return comparison.getOperator() == ComparisonExpression.Operator.EQUALS ? comparison : null;
    if (unwrapped instanceof LogicalExpression logical) {
      final ComparisonExpression inequality = logical.getNegatedInequality();
      if (inequality != null)
        return new ComparisonExpression(inequality.getLeft(), ComparisonExpression.Operator.EQUALS, inequality.getRight());
    }
    return null;
  }

  private static BooleanExpression unwrap(BooleanExpression expression) {
    while (expression instanceof BooleanWrapperExpression wrapper)
      expression = wrapper.getBooleanExpression();
    return expression;
  }

  private static BooleanExpression and(final List<BooleanExpression> conjuncts) {
    BooleanExpression result = conjuncts.getFirst();
    for (int i = 1; i < conjuncts.size(); i++)
      result = new LogicalExpression(LogicalExpression.Operator.AND, result, conjuncts.get(i));
    return result;
  }
}
