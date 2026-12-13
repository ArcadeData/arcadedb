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
import com.arcadedb.query.sql.parser.LocalResultSet;

import java.util.Iterator;
import java.util.NoSuchElementException;
import java.util.Set;

/**
 * Created by luigidellaquila on 20/09/16.
 */
public class MatchFirstStep extends AbstractExecutionStep {
  private final PatternNode           node;
  final         InternalExecutionPlan executionPlan;
  private final boolean               correlated;
  // the context the sub-plan evaluates the node's where: in, where it leaves the $score and $similarity of the row it answered
  // (issues #14935, #15398)
  private final CommandContext        planContext;

  Iterator<Result> iterator;
  ResultSet        subResultSet;
  private Result   seed;

  public MatchFirstStep(final CommandContext context, final PatternNode node) {
    this(context, node, null);
  }

  public MatchFirstStep(final CommandContext context, final PatternNode node, final InternalExecutionPlan subPlan) {
    this(context, node, subPlan, false);
  }

  /**
   * @param correlated true when this is the root of a disjoint sub-pattern that reads, through {@code $matched}, an alias
   *                   bound by another sub-pattern. {@link CartesianProductStep} then runs the sub-plan once per tuple of
   *                   the sub-patterns before it, binding the {@code matched} context variable to that tuple: the step
   *                   reads it as the seed every row it emits extends, so the hops after it see the outer aliases in the
   *                   partial match exactly as they see the ones bound in their own sub-pattern (issue #7434)
   */
  public MatchFirstStep(final CommandContext context, final PatternNode node, final InternalExecutionPlan subPlan,
      final boolean correlated) {
    this(context, node, subPlan, correlated, context);
  }

  /**
   * @param planContext the context {@code subPlan} runs in, when it is not {@code context}
   */
  public MatchFirstStep(final CommandContext context, final PatternNode node, final InternalExecutionPlan subPlan,
      final boolean correlated, final CommandContext planContext) {
    super(context);
    this.node = node;
    this.executionPlan = subPlan;
    this.correlated = correlated;
    this.planContext = planContext;
  }

  @Override
  public void reset() {
    this.iterator = null;
    this.subResultSet = null;
    this.seed = null;
    if (executionPlan != null) {
      executionPlan.reset(this.getContext());
    }
  }

  @Override
  public void close() {
    if (subResultSet != null)
      subResultSet.close();
    super.close();
  }

  @Override
  public ResultSet syncPull(final CommandContext context, final int nRecords) throws TimeoutException {
    pullPrevious(context, nRecords);

    init(context);
    return new ResultSet() {

      int currentCount = 0;

      @Override
      public boolean hasNext() {
        if (currentCount >= nRecords) {
          return false;
        }
        if (iterator != null) {
          return iterator.hasNext();
        } else {
          return subResultSet.hasNext();
        }
      }

      @Override
      public Result next() {
        if (currentCount >= nRecords)
          throw new NoSuchElementException();

        final ResultInternal result = new ResultInternal(context.getDatabase());
        // NOT THE SEED'S $score: A CORRELATED LEG'S ROWS ARE REPLAYED FOR ANOTHER OUTER TUPLE, AND THE PRODUCT TAKES IT FROM THE
        // OUTER LEVEL ITSELF (ISSUE #14935)
        if (seed != null)
          for (final String prop : seed.getPropertyNames())
            result.setProperty(prop, seed.getProperty(prop));
        if (iterator != null) {
          final Object prefetched = iterator.next();
          result.setProperty(getAlias(), prefetched);
          // a prefetched row keeps the $score and $similarity it was answered with: the prefetch evaluated every candidate before
          // this one
          if (node.bindsScoring() && prefetched instanceof Result row)
            MatchBindMatchedStep.copyScore(row, result);
        } else {
          result.setProperty(getAlias(), subResultSet.next());
          if (node.bindsScoring())
            MatchBindMatchedStep.keepScore(result, planContext, node);
        }

        currentCount++;
        return result;
      }

    };
  }

//  private Object toResult(Document nextElement) {
//    ResultInternal result = new ResultInternal();
//    result.setElement(nextElement);
//    return result;
//  }

  private void init(final CommandContext context) {
    if (iterator == null && subResultSet == null) {
      if (correlated && context.getVariable(MatchBindMatchedStep.MATCHED_VARIABLE) instanceof Result outerTuple)
        seed = outerTuple;
      final String alias = getAlias();
      final Object matchedNodes = context.getVariable(MatchPrefetchStep.PREFETCHED_MATCH_ALIAS_PREFIX + alias);
      if (matchedNodes != null) {
        initFromPrefetch(matchedNodes);
      } else {
        initFromExecutionPlan();
      }
    }
  }

  private void initFromExecutionPlan() {
    this.subResultSet = new LocalResultSet(executionPlan);
  }

  private void initFromPrefetch(final Object matchedNodes) {
    final Iterable possibleResults;
    if (matchedNodes instanceof Iterable iterable) {
      possibleResults = iterable;
    } else {
      possibleResults = Set.of(matchedNodes);
    }
    iterator = possibleResults.iterator();
  }

  @Override
  public String prettyPrint(final int depth, final int indent) {
    final String spaces = ExecutionStepInternal.getIndent(depth, indent);
    final StringBuilder result = new StringBuilder();
    result.append(spaces);
    result.append("+ SET \n");
    result.append(spaces);
    result.append("   ");
    result.append(getAlias());
    if (executionPlan != null) {
      result.append("\n");
      result.append(spaces);
      result.append("  AS\n");
      result.append(executionPlan.prettyPrint(depth + 1, indent));
    }

    return result.toString();
  }

  private String getAlias() {
    return this.node.alias;
  }
}
