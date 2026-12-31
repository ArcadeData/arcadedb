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
package com.arcadedb.query.opencypher.optimizer.rules;

import com.arcadedb.query.opencypher.ast.Direction;
import com.arcadedb.query.opencypher.optimizer.plan.LogicalNode;
import com.arcadedb.query.opencypher.optimizer.plan.LogicalPlan;
import com.arcadedb.query.opencypher.optimizer.plan.LogicalRelationship;
import com.arcadedb.query.opencypher.optimizer.plan.PhysicalPlan;
import com.arcadedb.query.opencypher.optimizer.statistics.CostModel;
import com.arcadedb.query.opencypher.optimizer.statistics.StatisticsProvider;
import com.arcadedb.query.opencypher.optimizer.statistics.TypeStatistics;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

/**
 * Optimization rule that reorders relationship expansions by cardinality.
 * <p>
 * Strategy: Expand from smaller result sets first to minimize intermediate results.
 * <p>
 * Expected Speedup: 2-5x for complex patterns
 * <p>
 * Example:
 * Query:
 * <pre>
 * MATCH (a:Person)-[:WORKS_AT]->(c:Company)-[:IN_SECTOR]->(s:Sector)
 * WHERE s.name = 'Technology'
 * RETURN a.name, c.name
 * </pre>
 * <p>
 * Before (left-to-right): Person (10K) → expand → expand → filter
 * Cost: ~212,500
 * <p>
 * After (reversed): Sector filter (10 rows) → expand back → expand back
 * Cost: ~2,305
 * <p>
 * Speedup: 92x faster ⚡
 */
public class JoinOrderRule implements OptimizationRule {
  private final StatisticsProvider statisticsProvider;
  private final CostModel costModel;

  public JoinOrderRule(final StatisticsProvider statisticsProvider, final CostModel costModel) {
    this.statisticsProvider = statisticsProvider;
    this.costModel = costModel;
  }

  @Override
  public String getRuleName() {
    return "JoinOrder";
  }

  @Override
  public int getPriority() {
    return 40; // Lower priority - run after other optimizations
  }

  @Override
  public String getDescription() {
    return "Reorders relationship expansions by cardinality to minimize intermediate results";
  }

  @Override
  public boolean isApplicable(final LogicalPlan logicalPlan) {
    // Applicable if there are multiple relationships to reorder
    return logicalPlan.getRelationships().size() > 1;
  }

  @Override
  public PhysicalPlan apply(final LogicalPlan logicalPlan, final PhysicalPlan physicalPlan) {
    // This rule is integrated into the optimizer's expansion ordering logic
    // Actual reordering happens during plan construction in CypherOptimizer
    return physicalPlan;
  }

  /**
   * Orders relationships by estimated cardinality (smallest first).
   * <p>
   * Algorithm:
   * 1. Start from anchor node
   * 2. For each step, choose the expansion with lowest cardinality
   * 3. Track bound variables as we expand
   * 4. Prefer expansions that connect to already-bound nodes
   *
   * @param relationships  list of relationships to order
   * @param anchorVar      starting variable
   * @param boundVariables initially bound variables
   * @param logicalPlan    the logical plan (for node label lookup)
   * @return ordered list of relationships
   */
  public List<LogicalRelationship> orderRelationships(
      final List<LogicalRelationship> relationships,
      final String anchorVar,
      final Set<String> boundVariables,
      final LogicalPlan logicalPlan) {

    final List<LogicalRelationship> ordered = new ArrayList<>();
    final Set<String> bound = new HashSet<>(boundVariables);
    // Insertion-ordered: LogicalRelationship inherits identity hashing, so a plain HashSet made the
    // tie-break between two equally cheap hops depend on the addresses the JVM happened to hand out,
    // and the same query planned differently from run to run. Ties now fall to pattern order.
    final Set<LogicalRelationship> remaining = new LinkedHashSet<>(relationships);

    // Build expansion plan greedily
    // The bound ends the ordered hops were expanded out of: a second hop out of one of them opens another arm from that node
    final Set<String> expandedFrom = new HashSet<>();
    while (!remaining.isEmpty()) {
      LogicalRelationship best = null;
      double lowestCost = Double.MAX_VALUE;
      // The cheapest hop that opens a second arm from an already expanded node to a variable a later hop of the pattern
      // reaches from the bound part as well (a cycle), taken only when no other hop is left (see opensArmOfOpenCycle)
      LogicalRelationship bestArm = null;
      double lowestArmCost = Double.MAX_VALUE;

      // Find the cheapest expansion that connects to bound variables
      for (final LogicalRelationship rel : remaining) {
        // Check if this relationship connects to any bound variable
        final boolean sourceIsBound = bound.contains(rel.getSourceVariable());
        final boolean targetIsBound = bound.contains(rel.getTargetVariable());

        if (!sourceIsBound && !targetIsBound) {
          continue; // Not connected yet
        }

        // Estimate cost of this expansion
        final double cost = estimateExpansionCost(rel, sourceIsBound, targetIsBound, logicalPlan);

        if (sourceIsBound != targetIsBound && opensArmOfOpenCycle(rel, sourceIsBound, expandedFrom, bound, remaining)) {
          if (cost < lowestArmCost) {
            lowestArmCost = cost;
            bestArm = rel;
          }
        } else if (cost < lowestCost) {
          lowestCost = cost;
          best = rel;
        }
      }

      if (best == null)
        best = bestArm;

      if (best == null) {
        // No connected relationships - need Cartesian product
        // Take the cheapest remaining relationship
        best = remaining.iterator().next();
      }

      // Add to ordered list
      ordered.add(best);
      remaining.remove(best);

      final boolean sourceWasBound = bound.contains(best.getSourceVariable());
      final boolean targetWasBound = bound.contains(best.getTargetVariable());
      if (sourceWasBound != targetWasBound)
        expandedFrom.add(sourceWasBound ? best.getSourceVariable() : best.getTargetVariable());

      // Mark newly bound variables
      bound.add(best.getSourceVariable());
      bound.add(best.getTargetVariable());
    }

    return ordered;
  }

  /**
   * Whether a hop out of a bound node is the second arm opened from that node towards a cycle of the pattern.
   * <p>
   * The hop starts from a node an earlier hop already expanded out of and reaches a variable that the rest of the pattern also
   * reaches from the bound part (a path of the hops left leads from that variable to a bound one). Taking it now pairs every
   * row of the first arm with every row of this one before the path between the two ends is followed, and the path then only
   * filters the pairs; taking the path first and closing the cycle on this hop afterwards reads this hop's relationships of one
   * node per path, never the product of both arms (issue #13588: the interested persons of a tag against the interested persons
   * of the same tag, in BI 18). Which node is a hub is not in the statistics - they hold the mean degree of a label, and a node a
   * query pins can be many times the mean - so the order cannot rest on the degree alone. The hop is only deferred: when
   * nothing else is left, it is taken like any other.
   *
   * @param rel          the hop, with exactly one end bound
   * @param sourceBound  whether the bound end is the source of the hop
   * @param expandedFrom variables the hops ordered so far were expanded out of
   * @param bound        variables bound so far
   * @param remaining    the hops not ordered yet, the hop itself among them
   */
  private static boolean opensArmOfOpenCycle(final LogicalRelationship rel, final boolean sourceBound, final Set<String> expandedFrom,
      final Set<String> bound, final Set<LogicalRelationship> remaining) {
    if (rel.isVariableLength())
      return false;
    final String boundEnd = sourceBound ? rel.getSourceVariable() : rel.getTargetVariable();
    if (!expandedFrom.contains(boundEnd))
      return false;

    // Walk the other hops left from the far end: reaching a bound variable closes a cycle
    final Set<String> reached = new HashSet<>();
    final List<String> frontier = new ArrayList<>();
    final String farEnd = sourceBound ? rel.getTargetVariable() : rel.getSourceVariable();
    reached.add(farEnd);
    frontier.add(farEnd);
    for (int i = 0; i < frontier.size(); i++) {
      final String variable = frontier.get(i);
      for (final LogicalRelationship other : remaining) {
        if (other == rel)
          continue;
        final String next;
        if (variable.equals(other.getSourceVariable()))
          next = other.getTargetVariable();
        else if (variable.equals(other.getTargetVariable()))
          next = other.getSourceVariable();
        else
          continue;
        if (bound.contains(next))
          return true;
        if (reached.add(next))
          frontier.add(next);
      }
    }
    return false;
  }

  /**
   * Estimates the cost of expanding a relationship.
   *
   * @param rel            the relationship to expand
   * @param sourceIsBound  whether source vertex is bound
   * @param targetIsBound  whether target vertex is bound
   * @param logicalPlan    the logical plan (for node label lookup)
   * @return estimated cost
   */
  private double estimateExpansionCost(
      final LogicalRelationship rel,
      final boolean sourceIsBound,
      final boolean targetIsBound,
      final LogicalPlan logicalPlan) {

    if (sourceIsBound && targetIsBound) {
      // Both bound - use ExpandInto (cheap)
      return 1.0;
    }

    // One endpoint bound - use ExpandAll
    // Cost depends on average degree
    // and on the share of the relationships the filter of its pattern lets through (#15593)
    final double avgDegree = estimateAverageDegree(rel, sourceIsBound, logicalPlan)
        * (rel.isVariableLength() ? 1 : CostModel.relationshipFilterSelectivity(rel.getPattern()));

    if (rel.isVariableLength())
      return CostModel.saturatingMultiply(
          costModel.estimateVariableLengthExpansionFactor(avgDegree,
              rel.getEffectiveMinHops(), rel.getEffectiveMaxHops()),
          CostModel.EXPAND_COST_PER_ROW);

    if (sourceIsBound) {
      // Expand from source
      return avgDegree * costModel.EXPAND_COST_PER_ROW;
    } else {
      // Expand from target (reverse direction)
      return avgDegree * costModel.EXPAND_COST_PER_ROW;
    }
  }

  /**
   * Estimates the average degree (edge count) for a relationship type.
   * Uses actual database statistics when available.
   *
   * The degree is the one of the bound end the expansion starts from (issue #13588): the edges of the type over the vertices of
   * its label, not the mean over both ends' vertices, which gives the one hub of a label and a leaf the same cost.
   *
   * @param rel           the relationship
   * @param sourceIsBound whether the expansion starts from the source (otherwise from the target)
   * @param logicalPlan   the logical plan (for node label lookup)
   * @return estimated average degree
   */
  private double estimateAverageDegree(final LogicalRelationship rel, final boolean sourceIsBound,
      final LogicalPlan logicalPlan) {
    // Get relationship type
    final String relationshipType = rel.getFirstType();
    if (relationshipType == null) {
      // No type specified - use default heuristic
      return 10.0;
    }

    final List<String> sourceLabels = labelsOf(logicalPlan, rel.getSourceVariable());
    final List<String> targetLabels = labelsOf(logicalPlan, rel.getTargetVariable());

    // Get actual degree of the bound end from statistics
    return sourceIsBound ?
        statisticsProvider.getExpansionDegree(relationshipType, sourceLabels, targetLabels, rel.getDirection() == Direction.BOTH) :
        statisticsProvider.getExpansionDegree(relationshipType, targetLabels, sourceLabels, rel.getDirection() == Direction.BOTH);
  }

  private static List<String> labelsOf(final LogicalPlan logicalPlan, final String variable) {
    final LogicalNode node = logicalPlan.getNodes().get(variable);
    return node != null ? node.getLabels() : List.of();
  }

  /**
   * Finds the most selective node to use as an anchor.
   * Used for choosing between multiple potential starting points.
   *
   * @param logicalPlan the logical plan
   * @return variable name of best anchor
   */
  public String findBestAnchor(final LogicalPlan logicalPlan) {
    String bestVar = null;
    long lowestCardinality = Long.MAX_VALUE;

    for (final LogicalNode node : logicalPlan.getNodes().values()) {
      final String label = node.getFirstLabel();
      final TypeStatistics stats = statisticsProvider.getTypeStatistics(label);

      if (stats == null) {
        continue;
      }

      long cardinality = stats.getRecordCount();

      // Apply selectivity if node has predicates
      if (node.getProperties() != null && !node.getProperties().isEmpty()) {
        cardinality = (long) (cardinality * 0.1); // Assume 10% selectivity
      }

      if (cardinality < lowestCardinality) {
        lowestCardinality = cardinality;
        bestVar = node.getVariable();
      }
    }

    return bestVar;
  }
}
