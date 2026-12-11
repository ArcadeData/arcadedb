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

import org.apache.tinkerpop.gremlin.process.traversal.Step;
import org.apache.tinkerpop.gremlin.process.traversal.Traversal;
import org.apache.tinkerpop.gremlin.process.traversal.TraversalStrategy;
import org.apache.tinkerpop.gremlin.process.traversal.lambda.LoopTraversal;
import org.apache.tinkerpop.gremlin.process.traversal.step.TraversalParent;
import org.apache.tinkerpop.gremlin.process.traversal.step.branch.RepeatStep;
import org.apache.tinkerpop.gremlin.process.traversal.strategy.AbstractTraversalStrategy;
import org.apache.tinkerpop.gremlin.process.traversal.strategy.optimization.RepeatUnrollStrategy;

import java.util.Set;

/**
 * Limits the unrolling TinkerPop's {@link RepeatUnrollStrategy} does of a {@code repeat().times(n)}, which replaces the loop with
 * {@code n} copies of its body. It happens while the strategies are applied, before the traversal runs, so the checks of the
 * statement are not reached yet, and the work grows with {@code n} and with the nesting of the loops.
 * <p>
 * A loop whose unrolled size (its count times its body, nested loops included) is past {@link #MAX_UNROLLED_STEPS} is given its
 * {@link ArcadeLoopGuardStep} ahead of the optimizations: a body that holds a step the unrolling does not know is not unrolled, so
 * the loop stays a loop, runs as it is written, and is checked on every pass like every other one. A smaller loop is left to the
 * unrolling, which is the optimization it was meant for. The limit is on the size of what is built, so it is the same for one loop
 * and for loops nested inside one another.
 * <p>
 * Pinned in {@link ArcadeTraversalStrategies}, as {@link ArcadeLoopGuardStrategy} is, which guards every loop that is left once the
 * optimizations are done.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
public final class ArcadeRepeatUnrollLimitStrategy extends AbstractTraversalStrategy<TraversalStrategy.OptimizationStrategy>
    implements TraversalStrategy.OptimizationStrategy {

  /** The most steps a {@code repeat().times(n)} may be unrolled into: a loop that would add up to more stays a loop. */
  static final long MAX_UNROLLED_STEPS = 1_000L;

  private static final ArcadeRepeatUnrollLimitStrategy                              INSTANCE = new ArcadeRepeatUnrollLimitStrategy();
  private static final Set<Class<? extends TraversalStrategy.OptimizationStrategy>> POSTS    = Set.of(RepeatUnrollStrategy.class);

  private ArcadeRepeatUnrollLimitStrategy() {
  }

  public static ArcadeRepeatUnrollLimitStrategy instance() {
    return INSTANCE;
  }

  /** Offered every traversal of the tree, the root first, before the unrolling is: it looks at the loops the traversal itself holds. */
  @Override
  public void apply(final Traversal.Admin<?, ?> traversal) {
    for (final Step<?, ?> step : traversal.getSteps())
      if (step instanceof RepeatStep<?> repeat && isUnrollable(repeat) && unrolledSize(repeat) > MAX_UNROLLED_STEPS)
        ArcadeLoopGuardStrategy.guard(repeat.getRepeatTraversal());
  }

  @Override
  public Set<Class<? extends TraversalStrategy.OptimizationStrategy>> applyPost() {
    return POSTS;
  }

  /** Whether the loop is one the unrolling would take: a fixed count, and no {@code emit()}. A bound over what it takes, not a copy of it. */
  private static boolean isUnrollable(final RepeatStep<?> repeat) {
    return repeat.getRepeatTraversal() != null && repeat.getEmitTraversal() == null
        && repeat.getUntilTraversal() instanceof LoopTraversal<?> loop && loop.getMaxLoops() > 0;
  }

  /** The steps the loop would be unrolled into, saturating at {@link Long#MAX_VALUE}. */
  private static long unrolledSize(final RepeatStep<?> repeat) {
    final long loops = ((LoopTraversal<?>) repeat.getUntilTraversal()).getMaxLoops();
    return multiply(loops, sizeOf(repeat.getRepeatTraversal()));
  }

  /** The steps {@code traversal} comes to once every fixed-count loop inside it, nested ones included, is unrolled. */
  private static long sizeOf(final Traversal.Admin<?, ?> traversal) {
    long size = 0;
    for (final Step<?, ?> step : traversal.getSteps()) {
      size = add(size, 1L);
      if (step instanceof RepeatStep<?> repeat && isUnrollable(repeat))
        size = add(size, unrolledSize(repeat));
      else if (step instanceof TraversalParent parent) {
        for (final Traversal.Admin<?, ?> child : parent.getLocalChildren())
          size = add(size, sizeOf(child));
        for (final Traversal.Admin<?, ?> child : parent.getGlobalChildren())
          size = add(size, sizeOf(child));
      }
    }
    return size;
  }

  private static long add(final long a, final long b) {
    return a > Long.MAX_VALUE - b ? Long.MAX_VALUE : a + b;
  }

  private static long multiply(final long a, final long b) {
    return a != 0L && b > Long.MAX_VALUE / a ? Long.MAX_VALUE : a * b;
  }
}
