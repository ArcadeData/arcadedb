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

import com.arcadedb.exception.TimeoutException;

import java.util.List;
import java.util.NoSuchElementException;

public class FilterNotMatchPatternStep extends AbstractExecutionStep {
  private static final String HEADER = "+ NOT";

  private final List<AbstractExecutionStep> subSteps;

  private ResultSet prevResult = null;

  public FilterNotMatchPatternStep(final List<AbstractExecutionStep> steps, final CommandContext context) {
    super(context);
    this.subSteps = steps;
  }

  @Override
  public ResultSet syncPull(final CommandContext context, final int nRecords) throws TimeoutException {
    final ExecutionStepInternal prevStep = checkForPrevious();

    return new ResultSet() {
      public boolean finished = false;

      private Result nextItem = null;
      private int    fetched  = 0;

      private void fetchNextItem() {
        nextItem = null;
        if (finished) {
          return;
        }
        if (prevResult == null) {
          prevResult = prevStep.syncPull(context, nRecords);
          if (!prevResult.hasNext()) {
            finished = true;
            return;
          }
        }
        while (!finished) {
          while (!prevResult.hasNext()) {
            prevResult = prevStep.syncPull(context, nRecords);
            if (!prevResult.hasNext()) {
              finished = true;
              return;
            }
          }
          nextItem = prevResult.next();
          // This region runs a plan built from the very sub-steps published by getSubSteps(), so its time is the
          // subtree's time. That is only correct while none of those sub-steps keeps a timer of its own: today the one
          // child is a MatchStep, which reports -1 and is dropped from every roll-up. Give a sub-step a timer and this
          // measurement has to become a self cost (subtract the children) or the tree double counts (issue #7329).
          final long begin = context.isProfiling() ? System.nanoTime() : 0;
          try {
            if (!matchesPattern(nextItem, context)) {
              break;
            }

            nextItem = null;
          } finally {
            if (context.isProfiling()) {
              cost += System.nanoTime() - begin;
            }
          }
        }
      }

      @Override
      public boolean hasNext() {

        if (fetched >= nRecords || finished) {
          return false;
        }
        if (nextItem == null) {
          fetchNextItem();
        }

        return nextItem != null;
      }

      @Override
      public Result next() {
        if (fetched >= nRecords || finished) {
          throw new NoSuchElementException();
        }
        if (nextItem == null) {
          fetchNextItem();
        }
        if (nextItem == null) {
          throw new NoSuchElementException();
        }
        final Result result = nextItem;
        nextItem = null;
        fetched++;
        return result;
      }

      @Override
      public void close() {
        FilterNotMatchPatternStep.this.close();
      }
    };
  }

  private boolean matchesPattern(final Result nextItem, final CommandContext context) {
    final SelectExecutionPlan plan = createExecutionPlan(nextItem, context);
    try (final ResultSet rs = plan.fetchNext(1)) {
      return rs.hasNext();
    }
  }

  private SelectExecutionPlan createExecutionPlan(final Result nextItem, final CommandContext context) {
    final SelectExecutionPlan plan = new SelectExecutionPlan(context, 0);
    plan.chain(new AbstractExecutionStep(context) {
      private boolean executed = false;

      @Override
      public String getName() {
        return "NotMatchPatternInputStep";
      }

      @Override
      public String getType() {
        return getName();
      }

      @Override
      public ResultSet syncPull(final CommandContext context, final int nRecords) throws TimeoutException {
        final InternalResultSet result = new InternalResultSet();
        if (!executed) {
          result.add(copy(nextItem));
          executed = true;
        }
        return result;
      }

      private Result copy(final Result nextItem) {
        final ResultInternal result = new ResultInternal(context.getDatabase());
        for (final String prop : nextItem.getPropertyNames())
          result.setProperty(prop, nextItem.getProperty(prop));

        for (final String md : nextItem.getMetadataKeys())
          result.setMetadata(md, nextItem.getMetadata(md));

        return result;
      }
    });
    // The sub-steps are shared by every row tested: their cursor state belongs to the previous row (issue #9201)
    for (final AbstractExecutionStep step : subSteps) {
      step.reset();
      plan.chain(step);
    }
    return plan;
  }

  @Override
  public List<ExecutionStep> getSubSteps() {
    return (List) subSteps;
  }

  @Override
  public String prettyPrint(final int depth, final int indent) {
    final String spaces = ExecutionStepInternal.getIndent(depth, indent);
    final StringBuilder result = new StringBuilder();
    result.append(spaces);
    result.append(HEADER).append(" (\n");
    this.subSteps.forEach(x -> result.append(x.prettyPrint(depth + 1, indent)).append("\n"));
    result.append(spaces);
    result.append("  )");
    return result.toString();
  }

  /** The steps of the pattern are nodes under this step, each described by its own: only the header is this step's. */
  @Override
  public String getOwnDescription() {
    return HEADER;
  }
}
