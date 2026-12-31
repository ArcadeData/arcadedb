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

import com.arcadedb.TestHelper;
import com.arcadedb.query.sql.antlr.SQLAntlrParser;
import com.arcadedb.query.sql.executor.AggregateProjectionCalculationStep.PartialAggregation;
import com.arcadedb.query.sql.parser.SelectStatement;
import com.arcadedb.query.sql.parser.WhereClause;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.lang.management.ManagementFactory;
import java.lang.management.ThreadInfo;
import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * A parallel GROUP BY that fails gives back what its workers charged while the ones it cancelled may still run: a worker hands its
 * charge over to the shared groups when it flushes, and whatever the order of that flush and of the release, nothing may stay
 * charged. What stayed was held from the budget all the queries share until the garbage collector found the query's context.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class GroupByWorkerHeapReleaseTest extends TestHelper {
  // PAST WHAT A QUERY MAY HOLD WITHOUT A RESERVATION (QueryHeapTracker.UNRESERVED_BYTES), SO EVERY GROUP MOVES THE SHARED BUDGET
  private static final String COLUMN = "x".repeat(1024 * 1024);

  private BasicCommandContext                context;
  private AggregateProjectionCalculationStep step;
  private SelectStatement                    select;

  @BeforeEach
  void createStep() {
    QueryHeapBudgetTestSupport.awaitNoReservationLeft();
    context = new BasicCommandContext();
    context.setDatabase(database);
    select = (SelectStatement) new SQLAntlrParser(null).parse("SELECT g, big FROM T GROUP BY g");
    step = new AggregateProjectionCalculationStep(select.getProjection(), select.getGroupBy(), -1, context, -1);
  }

  /** The release already went past the shared groups when a worker behind them in the queue flushes. */
  @Test
  void aFlushIntoSharedGroupsAlreadyReleasedLeavesNothingCharged() {
    final PartialAggregation first = newWorker();
    first.accept(row(1), 1L, context);
    first.flushToShared(context);
    final PartialAggregation second = newWorker();
    second.accept(row(2), 2L, context);
    assertHeld();
    assertThat(step.workerPartials).as("the first worker, the shared groups it created, the second worker").hasSize(3);

    // THE FAILED QUERY RELEASES THE PARTIALS IN ORDER: THE FIRST WORKER AND THE SHARED GROUPS, THEN THE SECOND WORKER FLUSHES
    // BEFORE ITS OWN TURN COMES
    step.workerPartials.poll().releaseHeap();
    step.workerPartials.poll().releaseHeap();
    second.flushToShared(context);
    step.releaseWorkerPartials();

    assertNothingHeld();
  }

  /** The last worker creates the shared groups while the release waits for that worker's monitor. */
  @Test
  void sharedGroupsCreatedDuringTheReleaseAreReleasedToo() throws Exception {
    final PartialAggregation worker = newWorker();
    worker.accept(row(1), 1L, context);
    assertHeld();

    final Thread release = new Thread(step::releaseWorkerPartials, "failed-query-release");
    final long flushing = Thread.currentThread().threadId();
    synchronized (worker) {
      release.start();
      await("the release waits for the worker").atMost(Duration.ofSeconds(60)).until(() -> waitsFor(release, flushing));
      worker.flushToShared(context);
    }
    release.join();

    assertNothingHeld();
  }

  /** A worker released before it flushes neither hands its charge over nor creates the shared groups. */
  @Test
  void aReleasedWorkerDoesNotFlush() {
    final PartialAggregation worker = newWorker();
    worker.accept(row(1), 1L, context);
    step.releaseWorkerPartials();

    worker.accept(row(2), 2L, context);
    worker.flushToShared(context);

    assertThat(step.workerPartials).isEmpty();
    assertNothingHeld();
  }

  /** A flush that is not cancelled moves the charge and gives back the one of the group the shared groups held already. */
  @Test
  void aFlushChargesADuplicateGroupOnce() {
    final PartialAggregation first = newWorker();
    first.accept(row(1), 1L, context);
    final long oneGroup = context.getQueryHeapTracker().getUsedBytes();
    first.flushToShared(context);
    final PartialAggregation second = newWorker();
    second.accept(row(1), 2L, context);
    second.flushToShared(context);

    assertThat(context.getQueryHeapTracker().getUsedBytes()).as("one group, and not two").isBetween(oneGroup, oneGroup + 1024L);
    step.releaseWorkerPartials();
    assertNothingHeld();
  }

  private PartialAggregation newWorker() {
    final AggregateRowEvaluator evaluator = new AggregateRowEvaluator(null, select.getProjection().copy(), select.getGroupBy().copy(),
        false, new WhereClause[0], context);
    final PartialAggregation worker = step.new PartialAggregation(new FilterByTypeStep[0], new WhereClause[0], evaluator, 2,
        OperationHeapLimit.of(context, "groups", "GROUP BY"), 64);
    step.workerPartials.add(worker);
    return worker;
  }

  private ResultInternal row(final int g) {
    final ResultInternal row = new ResultInternal(database);
    row.setProperty("g", g);
    row.setProperty("big", COLUMN + g);
    return row;
  }

  private static boolean waitsFor(final Thread thread, final long lockOwner) {
    final ThreadInfo info = ManagementFactory.getThreadMXBean().getThreadInfo(thread.threadId());
    return info != null && info.getThreadState() == Thread.State.BLOCKED && info.getLockOwnerId() == lockOwner;
  }

  private void assertHeld() {
    assertThat(context.getQueryHeapTracker().getUsedBytes()).isPositive();
    assertThat(QueryHeapBudget.getReservedBytes()).isPositive();
  }

  private void assertNothingHeld() {
    assertThat(context.getQueryHeapTracker().getUsedBytes()).as("bytes the query still holds charged").isZero();
    assertThat(QueryHeapBudget.getReservedBytes()).as("bytes still reserved from the budget all the queries share").isZero();
  }
}
