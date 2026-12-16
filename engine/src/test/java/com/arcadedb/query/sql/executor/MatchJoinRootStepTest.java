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

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.TestHelper;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The paths of {@link MatchJoinRootStep} a MATCH statement does not reach on its own (issue #15140): the candidates a
 * {@link MatchPrefetchStep} left in the context, a {@link MatchJoinRootStep#reset()} that serves the join again, and a
 * {@link MatchJoinRootStep#close()} that gives back the heap the buffered candidates were charged.
 */
class MatchJoinRootStepTest extends TestHelper {

  @Test
  void everyUpstreamRowIsExtendedWithEveryCandidateOfTheRoot() {
    final BasicCommandContext context = context();
    final RowsStep root = new RowsStep(context, candidates(3, 0));
    final MatchJoinRootStep step = joinStep(context, new RowsStep(context, upstreamRows(2)), root);

    assertThat(drain(step, context)).containsExactlyInAnyOrder("u0:c0", "u0:c1", "u0:c2", "u1:c0", "u1:c1", "u1:c2");
    assertThat(root.executions).as("the candidates are fetched once and replayed for every upstream row").isEqualTo(1);
  }

  @Test
  void theCandidatesAPrefetchLeftInTheContextAreJoinedInsteadOfTheRoot() {
    final BasicCommandContext context = context();
    context.setVariable(MatchPrefetchStep.PREFETCHED_MATCH_ALIAS_PREFIX + "c", candidates(2, 10));
    final RowsStep root = new RowsStep(context, candidates(3, 0));
    final MatchJoinRootStep step = joinStep(context, new RowsStep(context, upstreamRows(2)), root);

    assertThat(drain(step, context)).containsExactlyInAnyOrder("u0:c10", "u0:c11", "u1:c10", "u1:c11");
    assertThat(root.executions).as("the root plan is not run when the alias was prefetched").isZero();
  }

  @Test
  void aResetStepJoinsTheSameRowsAgain() {
    final BasicCommandContext context = context();
    final RowsStep upstream = new RowsStep(context, upstreamRows(2));
    final MatchJoinRootStep step = joinStep(context, upstream, new RowsStep(context, candidates(3, 0)));

    final List<String> first = drain(step, context);
    assertThat(first).hasSize(6);

    // as SelectExecutionPlan.reset() does: every step of the plan is reset
    upstream.reset();
    step.reset();
    assertThat(drain(step, context)).isEqualTo(first);
  }

  @Test
  void closingTheStepGivesBackTheHeapOfTheBufferedCandidates() {
    final long previous = GlobalConfiguration.QUERY_MAX_HEAP_RAM.getValueAsLong();
    GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(1024L);
    try {
      final BasicCommandContext context = context();
      // enough candidates, each holding a long string, for the charge to reach the tracker past its forwarding batch
      final MatchJoinRootStep step = joinStep(context, new RowsStep(context, upstreamRows(2)), new RowsStep(context, candidates(500, 0)));

      final ResultSet batch = step.syncPull(context, 1);
      assertThat(batch.hasNext()).isTrue();
      batch.next();
      assertThat(context.getQueryHeapTracker().getUsedBytes()).as("the buffered candidates are charged").isGreaterThan(0L);

      step.close();
      assertThat(context.getQueryHeapTracker().getUsedBytes()).as("closing the step gave them back").isZero();
    } finally {
      GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(previous);
    }
  }

  private BasicCommandContext context() {
    final BasicCommandContext context = new BasicCommandContext();
    context.setDatabase(database);
    return context;
  }

  private static MatchJoinRootStep joinStep(final CommandContext context, final RowsStep upstream, final RowsStep root) {
    final SelectExecutionPlan rootPlan = new SelectExecutionPlan(context, 0);
    rootPlan.chain(root);
    final PatternNode node = new PatternNode();
    node.alias = "c";
    final MatchJoinRootStep step = new MatchJoinRootStep(context, node, rootPlan, null);
    step.setPrevious(upstream);
    return step;
  }

  private static List<Result> upstreamRows(final int count) {
    final List<Result> rows = new ArrayList<>(count);
    for (int i = 0; i < count; i++)
      rows.add(new ResultInternal().setProperty("u", "u" + i));
    return rows;
  }

  private static List<Result> candidates(final int count, final int firstId) {
    final String payload = "x".repeat(200);
    final List<Result> rows = new ArrayList<>(count);
    for (int i = 0; i < count; i++)
      rows.add(new ResultInternal().setProperty("name", "c" + (firstId + i)).setProperty("payload", payload + i));
    return rows;
  }

  /** Every row the step answers, as {@code <upstream>:<candidate>}. */
  private static List<String> drain(final MatchJoinRootStep step, final CommandContext context) {
    final List<String> out = new ArrayList<>();
    while (true) {
      final ResultSet batch = step.syncPull(context, 4);
      if (!batch.hasNext())
        return out;
      while (batch.hasNext()) {
        final Result row = batch.next();
        out.add(row.getProperty("u") + ":" + ((Result) row.getProperty("c")).getProperty("name"));
      }
    }
  }

  /** Serves a fixed list of rows, again from the first after a reset. */
  private static final class RowsStep extends AbstractExecutionStep {
    private final List<Result> rows;
    private       int          next;
    private       int          executions;

    RowsStep(final CommandContext context, final List<Result> rows) {
      super(context);
      this.rows = rows;
    }

    @Override
    public ResultSet syncPull(final CommandContext context, final int nRecords) {
      if (next == 0)
        executions++;
      final InternalResultSet batch = new InternalResultSet();
      for (int i = 0; i < nRecords && next < rows.size(); i++)
        batch.add(rows.get(next++));
      return batch;
    }

    @Override
    public void reset() {
      next = 0;
    }
  }
}
