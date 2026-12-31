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
package com.arcadedb.query.sql.executor;

import com.arcadedb.database.Database;
import com.arcadedb.query.facet.FacetResults;

import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;

/**
 * Created by luigidellaquila on 06/07/16.
 */
public class SelectExecutionPlan implements InternalExecutionPlan {
  private final int                         limit;
  private       String                      statementAsString;
  private final CommandContext              context;
  protected     List<ExecutionStepInternal> steps    = new ArrayList<>();
  private       ExecutionStepInternal       lastStep = null;
  // the types read from their sub types alone because they had no record of their own at planning time (issue #14905)
  private       String[]                    typesWithoutOwnRecords;

  public SelectExecutionPlan(final CommandContext context, final int limit) {
    this.context = context;
    this.limit = limit;
  }

  @Override
  public void close() {
    lastStep.close();
  }

  @Override
  public ResultSet fetchNext(final int n) {
    final StatementDeadlineScope.Scope outer = StatementDeadlineScope.enter(context);
    final ResultSet rows;
    try {
      rows = lastStep.syncPull(context, n);
    } finally {
      StatementDeadlineScope.exit(outer);
    }
    return StatementDeadlineScope.bind(context, rows);
  }

  @Override
  public String prettyPrint(final int depth, final int indent) {
    final StringBuilder result = new StringBuilder();
    if (Boolean.TRUE.equals(context.getVariable(CommandContext.CSR_ACCELERATED_VAR)))
      result.append("(CSR-accelerated via Graph Analytical View)\n");
    for (int i = 0; i < steps.size(); i++) {
      final ExecutionStepInternal step = steps.get(i);
      result.append(step.prettyPrint(depth, indent));
      if (i < steps.size() - 1) {
        result.append("\n");
      }
    }
    return result.toString();
  }

  @Override
  public void reset(final CommandContext context) {
    steps.forEach(ExecutionStepInternal::reset);
  }

  public void chain(final ExecutionStepInternal nextStep) {
    if (lastStep != null)
      nextStep.setPrevious(lastStep);

    lastStep = nextStep;
    steps.add(nextStep);
  }

  @Override
  public List<ExecutionStep> getSteps() {
    //TODO do a copy of the steps
    return (List) steps;
  }

  @Override
  public int getLimit() {
    return limit;
  }

  public void setSteps(final List<ExecutionStepInternal> steps) {
    this.steps = steps;
    if (steps.isEmpty()) {
      lastStep = null;
    } else {
      lastStep = steps.getLast();
    }
  }

  @Override
  public Result toResult() {
    final ResultInternal result = new ResultInternal(context.getDatabase());
    result.setProperty("type", "QueryExecutionPlan");
    result.setProperty(JAVA_TYPE, getClass().getName());
    result.setProperty("cost", getCost());
    result.setProperty("csrAccelerated", Boolean.TRUE.equals(context.getVariable(CommandContext.CSR_ACCELERATED_VAR)));
    result.setProperty("prettyPrint", prettyPrint(0, 2));
    result.setProperty("steps", steps == null ? null : steps.stream().map(x -> x.toResult()).collect(Collectors.toList()));
    return result;
  }

  @Override
  public InternalExecutionPlan copy(final CommandContext context) {
    final SelectExecutionPlan copy = new SelectExecutionPlan(context, getLimit());
    copyOn(copy, context);
    return copy;
  }

  protected void copyOn(final SelectExecutionPlan copy, final CommandContext ctx) {
    ExecutionStepInternal lastStep = null;
    for (ExecutionStepInternal step : this.steps) {
      final ExecutionStepInternal newStep = (ExecutionStepInternal) step.copy(ctx);
      newStep.setPrevious(lastStep);
      lastStep = newStep;
      copy.getSteps().add(newStep);
    }
    copy.lastStep = copy.steps.isEmpty() ? null : copy.steps.getLast();
    copy.statementAsString = this.statementAsString;
    copy.typesWithoutOwnRecords = this.typesWithoutOwnRecords;
  }

  /**
   * @param typeNames the types the plan reads from their sub types alone, because they had no record of their own when it was
   *                  planned: a copy taken from the cache is valid while that still holds
   */
  public void setTypesWithoutOwnRecords(final String[] typeNames) {
    this.typesWithoutOwnRecords = typeNames;
  }

  @Override
  public boolean isStillValid(final CommandContext context) {
    if (typesWithoutOwnRecords != null) {
      final Database database = context.getDatabase();
      for (final String typeName : typesWithoutOwnRecords)
        // O(1) per bucket, and it counts the records of the current transaction too
        if (!database.getSchema().existsType(typeName) || database.countType(typeName, false) > 0)
          return false;
    }
    for (final ExecutionStepInternal step : steps)
      if (!step.isStillValid(context))
        return false;
    return true;
  }

  /** The facets of the plan's {@link FacetCollectStep}, which drains the matches not read yet; null when it has none. */
  @Override
  public FacetResults getFacets() {
    for (final ExecutionStepInternal step : steps)
      if (step instanceof FacetCollectStep collect) {
        // The drain reads records outside any pull of the plan
        final StatementDeadlineScope.Scope outer = StatementDeadlineScope.enter(context);
        try {
          return collect.facets();
        } finally {
          StatementDeadlineScope.exit(outer);
        }
      }
    return null;
  }

  @Override
  public void applyRowCap(final int rowCap) {
    // ONLY THE STEPS OF THIS PLAN: A STEP THAT RUNS A SUB-PLAN OF ITS OWN (A SUBQUERY, A LET) KEEPS IT UNBOUNDED, IT FEEDS THE STATEMENT
    // AND IS NOT AN ANSWER TO ITS CALLER
    for (final ExecutionStepInternal step : steps)
      if (step instanceof RowCapAwareStep aware)
        aware.applyRowCap(rowCap);
  }

  @Override
  public boolean canBeCached() {
    for (final ExecutionStepInternal step : steps) {
      if (!step.canBeCached()) {
        return false;
      }
    }
    return true;
  }
}
