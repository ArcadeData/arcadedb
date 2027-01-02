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
package com.arcadedb.query.opencypher.executor.operators;

import com.arcadedb.graph.Vertex;
import com.arcadedb.query.opencypher.TargetLabels;
import com.arcadedb.query.opencypher.ast.BooleanExpression;
import com.arcadedb.query.opencypher.ast.PathMode;
import com.arcadedb.query.opencypher.ast.QuantifiedPathPattern;
import com.arcadedb.query.opencypher.traversal.QuantifiedPathConditions;
import com.arcadedb.query.opencypher.traversal.QuantifiedPathWalk;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultInternal;
import com.arcadedb.query.sql.executor.ResultSet;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.function.Predicate;

/**
 * Walks a quantified group, {@code (a)((m)-[r:R]->(n) WHERE r.w > 5){1,3}(b)}, from whichever of its ends the rows bind (#15593), with the
 * search of {@link QuantifiedPathWalk}. When they bind both, it walks from the left one to the right one.
 */
public class QuantifiedExpand extends AbstractPhysicalOperator {
  private final QuantifiedPathWalk.Names names;
  private final QuantifiedPathPattern    group;
  private final QuantifiedPathWalk.Lists lists;
  private final boolean                  backwards;
  private final QuantifiedPathConditions conditions;
  private final Set<String>              sameClausePrecedingRelVars;
  private final PathMode                 pathMode;
  private final TargetLabels             targetLabels;
  /** Conjuncts of the WHERE that read the end the walk goes to and nothing the group binds. */
  private final List<BooleanExpression>  endConditions = new ArrayList<>(0);

  /**
   * @param names                      the variables of the end the walk starts from, of the one it goes to and of the path
   * @param lists                      the names the lists of the group are bound under
   * @param backwards                  whether the walk starts from the right end of the group
   * @param conditions                 the conditions of the group, for a walk from the same end
   * @param sameClausePrecedingRelVars the relationship variables bound before the group in its clause
   * @param targetLabels               the labels of the node the walk goes to, or null
   */
  public QuantifiedExpand(final PhysicalOperator child, final QuantifiedPathWalk.Names names, final QuantifiedPathPattern group,
      final QuantifiedPathWalk.Lists lists, final boolean backwards, final QuantifiedPathConditions conditions,
      final Set<String> sameClausePrecedingRelVars, final PathMode pathMode, final TargetLabels targetLabels, final double estimatedCost,
      final long estimatedCardinality) {
    super(child, estimatedCost, estimatedCardinality);
    this.names = names;
    this.group = group;
    this.lists = lists;
    this.backwards = backwards;
    this.conditions = conditions;
    this.sameClausePrecedingRelVars = sameClausePrecedingRelVars;
    this.pathMode = pathMode;
    this.targetLabels = targetLabels;
  }

  /** The end the walk goes to. */
  public String getTargetVariable() {
    return names.end();
  }

  /** The variables of the group that bind a list on the row: all but those a group after it in its clause binds again. */
  public List<String> getGroupVariables() {
    final List<String> variables = new ArrayList<>(group.getGroupVariables());
    variables.retainAll(lists.names());
    return variables;
  }

  /** Whether conditions of the group are left for the finished row. */
  public boolean hasPostponed() {
    return conditions.hasPostponed();
  }

  /** Tests the end of a walk the group accepts, before its row is made. The condition may read what the input rows bind too. */
  public void addEndCondition(final BooleanExpression condition) {
    endConditions.add(condition);
  }

  @Override
  public ResultSet execute(final CommandContext context, final int nRecords) {
    final QuantifiedPathWalk walk = new QuantifiedPathWalk(names, group, lists, backwards, conditions,
        targetLabels == null ? null : input -> targetLabels::matches, endConditions.isEmpty() ? null : input -> endConditions(input, context),
        sameClausePrecedingRelVars, pathMode);
    return walk.new Rows(() -> child.execute(context, nRecords), nRecords > 0 ? nRecords : 100, context);
  }

  private Predicate<Vertex> endConditions(final Result input, final CommandContext context) {
    final ResultInternal scope = ResultInternal.copyBindings(input, 1);
    return candidate -> {
      scope.setProperty(names.end(), candidate);
      for (final BooleanExpression condition : endConditions)
        if (!condition.evaluate(scope, context))
          return false;
      return true;
    };
  }

  @Override
  public String getOperatorType() {
    return "QuantifiedExpand";
  }

  @Override
  public String explain(final int depth) {
    final StringBuilder sb = new StringBuilder();
    sb.append(getIndent(depth)).append("+ ").append(getOperatorType()).append("(").append(names.start()).append(")");
    sb.append(backwards ? "<=" : "=").append(group).append(backwards ? "=" : "=>");
    sb.append("(").append(names.end());
    if (targetLabels != null)
      sb.append(":").append(targetLabels);
    if (!endConditions.isEmpty()) {
      sb.append(" WHERE ");
      for (int i = 0; i < endConditions.size(); i++)
        sb.append(i == 0 ? "" : " AND ").append(endConditions.get(i).getText());
    }
    sb.append(") [cost=").append(String.format(Locale.US, "%.2f", estimatedCost)).append(", rows=").append(estimatedCardinality).append("]\n");
    if (child != null)
      sb.append(child.explain(depth + 1));
    return sb.toString();
  }
}
