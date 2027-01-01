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
package com.arcadedb.query.opencypher.executor.steps;

import com.arcadedb.database.Document;
import com.arcadedb.exception.TimeoutException;
import com.arcadedb.function.sql.DefaultSQLFunctionFactory;
import com.arcadedb.graph.Vertex;
import com.arcadedb.query.opencypher.InlineProperties;
import com.arcadedb.query.opencypher.Labels;
import com.arcadedb.query.opencypher.ast.NodePattern;
import com.arcadedb.query.opencypher.ast.PathMode;
import com.arcadedb.query.opencypher.ast.QuantifiedPathPattern;
import com.arcadedb.query.opencypher.executor.CypherFunctionFactory;
import com.arcadedb.query.opencypher.executor.ExpressionEvaluator;
import com.arcadedb.query.opencypher.traversal.QuantifiedPathConditions;
import com.arcadedb.query.opencypher.traversal.QuantifiedPathWalk;
import com.arcadedb.query.sql.executor.AbstractExecutionStep;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultInternal;
import com.arcadedb.query.sql.executor.ResultSet;

import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Predicate;

/**
 * Executes a GQL Quantified Path Pattern whose inner pattern cannot be lowered onto the
 * variable-length-relationship engine (issue #4531, "Phase B"):
 *
 * <pre>
 *   MATCH (a) ( (x)-[r1:R1]-&gt;(y)-[r2:R2]-&gt;(z) WHERE r1.w &gt; 5 ){1,3} (b)
 * </pre>
 *
 * The search is the one of {@link QuantifiedPathWalk}, from the left boundary of the group to the right one.
 */
public class QuantifiedPathStep extends AbstractExecutionStep {
  private final String                   sourceVariable;
  private final String                   targetVariable;
  private final String                   pathVariable;
  private final QuantifiedPathPattern    group;
  private final QuantifiedPathWalk.Lists lists;
  private final QuantifiedPathConditions conditions;
  private final NodePattern              targetNodePattern;
  private final Set<String>              clauseVariables; // see MatchRelationshipStep's fields of the same names
  private final Set<String>              clauseRelationshipVariables;
  private final PathMode                 pathMode;
  /**
   * Created only when the right boundary node pattern carries Cypher 25 dynamic {@code $(expression)} labels:
   * every other pattern shape resolves its labels statically and must not pay for it.
   */
  private final ExpressionEvaluator      dynamicLabelEvaluator;
  /** The rows being pulled, if any: what {@link #close()} has to give back. */
  private volatile QuantifiedPathWalk.Rows activeRows;

  /**
   * @param sourceVariable              variable holding the group's left boundary vertex
   * @param targetVariable              variable the group's right boundary vertex binds to
   * @param pathVariable                enclosing named path variable, or null. It binds one PATH running through every
   *                                    repetition, whether or not the group is the only thing the path spans (issue #9940).
   *                                    A path variable declared before a path pattern binds that pattern's one path, in GQL as
   *                                    in Neo4j Cypher 25; only variables declared INSIDE a quantified group are group (list)
   *                                    variables. A LIST of per-repetition paths is what a subpath variable declared inside the
   *                                    group, {@code ((q = (a)-[r]->(b)))+}, would bind - a form this engine refuses
   * @param group                       the quantified path pattern to repeat
   * @param lists                       the names the lists of the group are bound under
   * @param conditions                  what the group asks of each repetition, for a walk from its left boundary
   * @param targetNodePattern           right boundary node pattern, for label/property filtering; may be null
   * @param clauseVariables             the owning MATCH clause's own variables - half the isomorphism scope. Read when the step runs
   * @param clauseRelationshipVariables every relationship variable the clause writes - the other half
   * @param pathMode                    the mode of the path the group belongs to
   */
  public QuantifiedPathStep(final String sourceVariable, final String targetVariable, final String pathVariable,
      final QuantifiedPathPattern group, final QuantifiedPathWalk.Lists lists, final QuantifiedPathConditions conditions,
      final NodePattern targetNodePattern, final Set<String> clauseVariables, final Set<String> clauseRelationshipVariables,
      final PathMode pathMode, final CommandContext context) {
    super(context);
    this.sourceVariable = sourceVariable;
    this.targetVariable = targetVariable;
    this.pathVariable = pathVariable != null && !pathVariable.isEmpty() ? pathVariable : null;
    this.group = group;
    this.lists = lists;
    this.conditions = conditions;
    this.targetNodePattern = targetNodePattern;
    this.clauseVariables = clauseVariables;
    this.clauseRelationshipVariables = clauseRelationshipVariables;
    this.pathMode = pathMode;
    this.dynamicLabelEvaluator = targetNodePattern != null && targetNodePattern.hasDynamicLabels() ?
        new ExpressionEvaluator(new CypherFunctionFactory(DefaultSQLFunctionFactory.getInstance())) : null;
  }

  @Override
  public ResultSet syncPull(final CommandContext context, final int nRecords) throws TimeoutException {
    checkForPrevious("QuantifiedPathStep requires a previous step");

    final Set<String> relationshipsBoundBefore = new HashSet<>(clauseVariables);
    relationshipsBoundBefore.addAll(clauseRelationshipVariables);
    final QuantifiedPathWalk walk = new QuantifiedPathWalk(new QuantifiedPathWalk.Names(sourceVariable, targetVariable, pathVariable),
        group, lists, false, conditions, targetNodePattern != null ? this::boundaryTest : null, null, relationshipsBoundBefore, pathMode);

    final QuantifiedPathWalk.Rows rows = walk.new Rows(() -> prev.syncPull(context, nRecords), nRecords, context) {
      @Override
      protected void profiled(final int rows, final long nanos) {
        cost += nanos;
        rowCount += rows;
      }

      @Override
      public void close() {
        QuantifiedPathStep.this.close();
      }
    };
    activeRows = rows;
    return rows;
  }

  /**
   * Gives back what a search stopped before its end still holds, as a {@code LIMIT} that is satisfied leaves it. The plan is closed
   * through its steps, not through the result set each of them returned, so the release is the step's.
   */
  @Override
  public void close() {
    final QuantifiedPathWalk.Rows open = activeRows;
    if (open != null) {
      activeRows = null;
      open.release();
    }
    super.close();
  }

  /** The constraints the right boundary writes, for one input row: its labels are resolved once. */
  private Predicate<Vertex> boundaryTest(final Result input) {
    final boolean hasLabels = targetNodePattern.hasLabels() || targetNodePattern.hasDynamicLabels();
    final List<String> labels = !targetNodePattern.hasDynamicLabels() ? targetNodePattern.getLabels() :
        DynamicNodeLabels.resolveForMatch(targetNodePattern, input, dynamicLabelEvaluator, context);
    final Map<String, Object> properties = targetNodePattern.hasProperties() ? targetNodePattern.getProperties() : null;
    return candidate -> (!hasLabels || Labels.matches(candidate, labels, targetNodePattern.isLabelDisjunction()))
        && (properties == null || InlineProperties.matches(candidate, properties, input, context))
        && (!targetNodePattern.hasWhereExpression() || matchesBoundaryWhere(candidate, input));
  }

  /**
   * Evaluates the right boundary node's own inline {@code WHERE}. The boundary sits outside the group,
   * so its scope is the incoming row plus its own binding - never the group's per-repetition bindings,
   * which have no single value at that point.
   */
  private boolean matchesBoundaryWhere(final Document candidate, final Result input) {
    final ResultInternal scope = new ResultInternal();
    for (final String property : input.getPropertyNames())
      scope.setProperty(property, input.getProperty(property));
    final String variable = targetNodePattern.getVariable();
    if (variable != null && !variable.isEmpty())
      scope.setProperty(variable, candidate);
    return targetNodePattern.getWhereExpression().evaluate(scope, context);
  }

  @Override
  public String prettyPrint(final int depth, final int indent) {
    final StringBuilder builder = new StringBuilder("  ".repeat(Math.max(0, depth * indent)));
    builder.append("+ QUANTIFIED PATH (").append(sourceVariable).append(")").append(group)
        .append("(").append(targetVariable).append(")");
    if (context.isProfiling()) {
      builder.append(" (").append(getCostFormatted());
      if (rowCount > 0)
        builder.append(", ").append(getRowCountFormatted());
      builder.append(")");
    }
    return builder.toString();
  }
}
