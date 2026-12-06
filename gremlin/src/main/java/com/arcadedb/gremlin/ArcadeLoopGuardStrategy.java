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
package com.arcadedb.gremlin;

import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.query.OperationType;
import com.arcadedb.query.sql.executor.CommandTimeoutOverride;
import org.apache.tinkerpop.gremlin.process.traversal.Step;
import org.apache.tinkerpop.gremlin.process.traversal.Traversal;
import org.apache.tinkerpop.gremlin.process.traversal.TraversalStrategy;
import org.apache.tinkerpop.gremlin.process.traversal.step.LambdaHolder;
import org.apache.tinkerpop.gremlin.process.traversal.step.branch.RepeatStep;
import org.apache.tinkerpop.gremlin.process.traversal.strategy.AbstractTraversalStrategy;
import org.apache.tinkerpop.gremlin.process.traversal.strategy.finalization.ProfileStrategy;
import org.apache.tinkerpop.gremlin.process.traversal.util.TraversalHelper;

import java.util.EnumSet;
import java.util.List;
import java.util.Set;

/**
 * Makes a Gremlin traversal that loops follow the statement it runs for: the body of every {@code repeat()} ends in an
 * {@link ArcadeLoopGuardStep}, which fails the traversal once the statement is terminated or has run past its time limit. The time
 * limit is the one of the other query languages: {@code arcadedb.command.timeout}, and the {@code readTimeout} of the groups of the
 * user for a traversal that only reads (a lambda may write, and only running it tells, so a traversal that holds one is not read-only).
 * The earlier of the two applies, and a limit that is not positive adds none.
 * <p>
 * The body of the loop is the one place every pass of it goes through, wherever the {@code repeat()} stands: in a child traversal
 * ({@code local()}, {@code sideEffect()}, {@code coalesce()}, {@code union()}...), in the {@code until()} or {@code emit()} of another
 * one, or inside another loop.
 * <p>
 * The limit is taken once for the traversal, when its strategies are applied, which is when it starts to run: every loop of it shares
 * the one instant, so nesting cannot extend it.
 * <p>
 * A strategy is the one place every entry point goes through: a statement of the {@code gremlin} query engine, the fluent API, the
 * string, script and bytecode requests of the Gremlin Server. It is pinned in {@link ArcadeTraversalStrategies}, so no request can
 * drop it with {@code withoutStrategies()}. A finalization strategy: it runs once the optimizations have settled the steps (a
 * {@code repeat()} they unrolled has no loop left to guard), and after {@code ProfileStrategy}, so a profiled traversal lists the steps
 * it always listed.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
public final class ArcadeLoopGuardStrategy extends AbstractTraversalStrategy<TraversalStrategy.FinalizationStrategy>
    implements TraversalStrategy.FinalizationStrategy {

  private static final ArcadeLoopGuardStrategy                                      INSTANCE = new ArcadeLoopGuardStrategy();
  private static final Set<Class<? extends TraversalStrategy.FinalizationStrategy>> PRIORS   = Set.of(ProfileStrategy.class);

  private ArcadeLoopGuardStrategy() {
  }

  public static ArcadeLoopGuardStrategy instance() {
    return INSTANCE;
  }

  /** Offered every traversal of the tree, the root first, and a child after the traversal that holds it: it acts on a loop body only. */
  @Override
  public void apply(final Traversal.Admin<?, ?> traversal) {
    if (traversal.getParent() instanceof RepeatStep<?> repeat && repeat.getRepeatTraversal() == traversal)
      guard(traversal);
  }

  /**
   * Ends {@code body}, the traversal a {@code repeat()} runs on each pass, in a guard, unless it already ends in one.
   * {@link ArcadeRepeatUnrollLimitStrategy} calls it too, ahead of the optimizations.
   */
  static void guard(final Traversal.Admin<?, ?> body) {
    final List<Step> steps = body.getSteps();
    int end = -1;
    for (int i = steps.size() - 1; i >= 0; i--) {
      final Step<?, ?> step = steps.get(i);
      if (step instanceof ArcadeLoopGuardStep)
        return;
      if (end < 0 && step instanceof RepeatStep.RepeatEndStep)
        end = i;
    }
    if (end < 0)
      return;

    // BEFORE THE END OF THE BODY: EVERY TRAVERSER THAT GOES ROUND THE LOOP IS PULLED THROUGH IT
    body.addStep(end, new ArcadeLoopGuardStep<>(body, deadlineOf(TraversalHelper.getRootTraversal(body))));
  }

  @Override
  public Set<Class<? extends TraversalStrategy.FinalizationStrategy>> applyPrior() {
    return PRIORS;
  }

  /**
   * When the traversal runs out of time, in epoch milliseconds, or {@link Long#MAX_VALUE} when it has no time limit: the traversal of a
   * graph that is not a local database (a remote one is bound by the server it runs on) has none.
   */
  private static long deadlineOf(final Traversal.Admin<?, ?> root) {
    if (!(root.getGraph().orElse(null) instanceof ArcadeGraph graph) || !(graph.getDatabase() instanceof DatabaseInternal database))
      return Long.MAX_VALUE;

    // THE BUDGET A PEER FORWARDED THE REQUEST WITH TAKES THE PLACE OF THE SETTING, AS FOR THE OTHER LANGUAGES
    long timeout = CommandTimeoutOverride.effectiveTimeout(database);

    final long readTimeout = database.getReadTimeout();
    if (readTimeout > 0 && (timeout <= 0 || readTimeout < timeout) && !mayWrite(root))
      timeout = readTimeout;

    if (timeout <= 0)
      return Long.MAX_VALUE;

    // SATURATING, AND ONE BELOW Long.MAX_VALUE, WHICH STANDS FOR "NO DEADLINE AT ALL"
    final long now = System.currentTimeMillis();
    return timeout > Long.MAX_VALUE - 1 - now ? Long.MAX_VALUE - 1 : now + timeout;
  }

  /** A lambda is code: only running it tells what it does, so a traversal that holds one, in a child too, may write. */
  private static boolean mayWrite(final Traversal.Admin<?, ?> root) {
    return GremlinStatementAnalyzer.collectWrites(root, EnumSet.noneOf(OperationType.class))
        || TraversalHelper.hasStepOfAssignableClassRecursively(LambdaHolder.class, root);
  }
}
