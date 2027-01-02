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

import com.arcadedb.query.opencypher.ast.QuantifiedPathPattern;
import com.arcadedb.query.opencypher.ast.RelationshipPattern;
import com.arcadedb.query.opencypher.optimizer.plan.LogicalPlan;
import com.arcadedb.query.opencypher.optimizer.plan.LogicalRelationship;
import com.arcadedb.query.opencypher.optimizer.plan.LogicalShortestPath;
import com.arcadedb.query.opencypher.optimizer.statistics.CostModel;
import com.arcadedb.query.opencypher.traversal.QuantifiedPathConditions;

import java.util.HashSet;
import java.util.Set;
import java.util.function.ToDoubleFunction;

/** What the optimizer asks about a quantified group of the pattern it plans (#15593). */
public final class QuantifiedGroups {
  private QuantifiedGroups() {
  }

  /**
   * The conditions of a group for a walk from one of its ends.
   *
   * @param group     a relationship of {@code plan} that is a quantified group
   * @param backwards whether the walk starts from the right end
   * @param bound     the names on the rows the walk starts from
   */
  public static QuantifiedPathConditions conditions(final LogicalPlan plan, final LogicalRelationship group, final boolean backwards,
      final Set<String> bound) {
    final Set<String> boundLater = new HashSet<>(plan.getPatternNodes().keySet());
    for (final LogicalRelationship relationship : plan.getRelationships()) {
      boundLater.addAll(relationship.getBoundNames());
      if (relationship.getPathVariable() != null)
        boundLater.add(relationship.getPathVariable());
    }
    for (final LogicalPlan.NamedPath path : plan.getNamedPaths())
      boundLater.add(path.variable());
    for (final LogicalShortestPath search : plan.getShortestPaths())
      boundLater.addAll(search.boundNames());

    final String end = backwards ? group.getSourceVariable() : group.getTargetVariable();
    boundLater.removeAll(bound);
    boundLater.remove(end);
    group.getPattern().getBoundNames().forEach(boundLater::remove);
    return QuantifiedPathConditions.of((QuantifiedPathPattern) group.getPattern(), backwards,
        backwards ? group.getTargetVariable() : group.getSourceVariable(), end, boundLater);
  }

  /**
   * Whether a walk of a group with no upper bound goes on without a condition that a walk from its other end judges as it goes. The number
   * of trails it follows then has no relation to the number of rows, and on a graph of any size it may not end.
   *
   * @param backwards whether the walk starts from the right end
   * @param bound     the names on the rows the walk starts from
   */
  public static boolean losesPruning(final LogicalPlan plan, final LogicalRelationship group, final boolean backwards,
      final Set<String> bound) {
    if (group.getEffectiveMaxHops() != Integer.MAX_VALUE)
      return false;
    final Set<String> boundAtTheOtherEnd = new HashSet<>(bound);
    boundAtTheOtherEnd.remove(backwards ? group.getTargetVariable() : group.getSourceVariable());
    boundAtTheOtherEnd.add(backwards ? group.getSourceVariable() : group.getTargetVariable());
    return conditions(plan, group, backwards, bound).unprunedConditions()
        > conditions(plan, group, !backwards, boundAtTheOtherEnd).unprunedConditions();
  }

  /**
   * How many repetitions a walk is estimated to find from one node.
   *
   * @param degreeOfType the average number of relationships of a type a node has
   */
  public static double averageDegree(final LogicalRelationship group, final QuantifiedPathConditions conditions,
      final ToDoubleFunction<String> degreeOfType) {
    double degree = conditions.getSelectivity();
    for (final RelationshipPattern relationship : ((QuantifiedPathPattern) group.getPattern()).getInnerPattern().getRelationships())
      degree *= relationship.hasTypes() ? degreeOfType.applyAsDouble(relationship.getTypes().getFirst()) : CostModel.DEFAULT_AVG_DEGREE;
    return degree;
  }
}
