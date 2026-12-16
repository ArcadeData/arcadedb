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

/**
 * Created by luigidellaquila on 20/09/16.
 */
public class MatchPrefetchStep extends AbstractExecutionStep {

  public static final String PREFETCHED_MATCH_ALIAS_PREFIX = "__$$Arcadedb_Prefetched_Alias_Prefix__";

  private final String                alias;
  private final InternalExecutionPlan prefetchExecutionPlan;
  // whether the alias's where: gives the rows their $score, which each prefetched row keeps (issue #14935)
  private final boolean               bindsScore;
  // whether the alias's where: gives the rows their $similarity, which each prefetched row keeps (issue #15398)
  private final boolean               bindsSimilarity;

  boolean executed = false;
  // WHAT THE PREFETCHED ROWS HOLD, UNDER BOTH HEAP LIMITS, FOR AS LONG AS THE MATCH CAN READ THEM (ISSUE #9792)
  private OperationHeapLimit prefetchLimit;

  public MatchPrefetchStep(final CommandContext context, final InternalExecutionPlan prefetchExecPlan, final String alias,
      final boolean bindsScore, final boolean bindsSimilarity) {
    super(context);
    this.prefetchExecutionPlan = prefetchExecPlan;
    this.alias = alias;
    this.bindsScore = bindsScore;
    this.bindsSimilarity = bindsSimilarity;
  }

  @Override
  public void reset() {
    executed = false;
    releasePrefetched();
    prefetchExecutionPlan.reset(context);
  }

  @Override
  public ResultSet syncPull(final CommandContext context, final int nRecords) throws TimeoutException {
    if (!executed) {
      pullPrevious(context, nRecords);

      prefetchLimit = OperationHeapLimit.of(context, "MATCH prefetch of " + alias);
      final LocalResultSet rows = new LocalResultSet(prefetchExecutionPlan);
      // EVERY CANDIDATE IS EVALUATED BEFORE THE PATTERN RUNS, SO $score AND $similarity HOLD THE LAST ONE'S: EACH ROW KEEPS ITS OWN
      // (ISSUES #14935, #15398)
      context.setVariable(PREFETCHED_MATCH_ALIAS_PREFIX + alias,
          bindsScore || bindsSimilarity ? prefetchLimit.materialize(rows, this::keepScore) : prefetchLimit.materialize(rows));
      executed = true;
    }
    return new InternalResultSet();
  }

  private Result keepScore(final Result row) {
    if (row instanceof ResultInternal internal)
      MatchBindMatchedStep.keepScore(internal, context, bindsScore, bindsSimilarity);
    return row;
  }

  @Override
  public void close() {
    releasePrefetched();
    super.close();
  }

  private void releasePrefetched() {
    if (prefetchLimit != null)
      prefetchLimit.release();
  }

  @Override
  public String prettyPrint(final int depth, final int indent) {
    final String spaces = ExecutionStepInternal.getIndent(depth, indent);
    final String result = spaces + "+ PREFETCH " + alias + "\n" + prefetchExecutionPlan.prettyPrint(depth + 1, indent);
    return result;
  }
}
