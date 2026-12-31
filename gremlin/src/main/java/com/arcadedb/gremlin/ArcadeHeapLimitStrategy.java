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
import com.arcadedb.gremlin.ArcadeHeapLimitStep.Role;
import org.apache.tinkerpop.gremlin.language.grammar.TraversalTerminalMethodVisitor;
import org.apache.tinkerpop.gremlin.process.traversal.Step;
import org.apache.tinkerpop.gremlin.process.traversal.Traversal;
import org.apache.tinkerpop.gremlin.process.traversal.TraversalStrategy;
import org.apache.tinkerpop.gremlin.process.traversal.lambda.AbstractLambdaTraversal;
import org.apache.tinkerpop.gremlin.process.traversal.step.Barrier;
import org.apache.tinkerpop.gremlin.process.traversal.step.SideEffectCapable;
import org.apache.tinkerpop.gremlin.process.traversal.step.TraversalParent;
import org.apache.tinkerpop.gremlin.process.traversal.step.branch.BranchStep;
import org.apache.tinkerpop.gremlin.process.traversal.step.branch.RepeatStep;
import org.apache.tinkerpop.gremlin.process.traversal.step.filter.DedupGlobalStep;
import org.apache.tinkerpop.gremlin.process.traversal.step.filter.TailGlobalStep;
import org.apache.tinkerpop.gremlin.process.traversal.step.map.AsStringGlobalStep;
import org.apache.tinkerpop.gremlin.process.traversal.step.map.AsStringLocalStep;
import org.apache.tinkerpop.gremlin.process.traversal.step.map.CombineStep;
import org.apache.tinkerpop.gremlin.process.traversal.step.map.ConcatStep;
import org.apache.tinkerpop.gremlin.process.traversal.step.map.ConjoinStep;
import org.apache.tinkerpop.gremlin.process.traversal.step.map.FoldStep;
import org.apache.tinkerpop.gremlin.process.traversal.step.map.FormatStep;
import org.apache.tinkerpop.gremlin.process.traversal.step.map.GroupCountStep;
import org.apache.tinkerpop.gremlin.process.traversal.step.map.GroupStep;
import org.apache.tinkerpop.gremlin.process.traversal.step.map.MergeStep;
import org.apache.tinkerpop.gremlin.process.traversal.step.map.NoOpBarrierStep;
import org.apache.tinkerpop.gremlin.process.traversal.step.map.OrderGlobalStep;
import org.apache.tinkerpop.gremlin.process.traversal.step.map.ProductStep;
import org.apache.tinkerpop.gremlin.process.traversal.step.map.ReplaceGlobalStep;
import org.apache.tinkerpop.gremlin.process.traversal.step.map.ReplaceLocalStep;
import org.apache.tinkerpop.gremlin.process.traversal.step.map.TreeStep;
import org.apache.tinkerpop.gremlin.process.traversal.step.sideEffect.AggregateStep;
import org.apache.tinkerpop.gremlin.process.traversal.step.sideEffect.GroupCountSideEffectStep;
import org.apache.tinkerpop.gremlin.process.traversal.step.sideEffect.GroupSideEffectStep;
import org.apache.tinkerpop.gremlin.process.traversal.step.sideEffect.ProfileSideEffectStep;
import org.apache.tinkerpop.gremlin.process.traversal.step.sideEffect.SackValueStep;
import org.apache.tinkerpop.gremlin.process.traversal.step.sideEffect.SideEffectBarrierStep;
import org.apache.tinkerpop.gremlin.process.traversal.step.sideEffect.TreeSideEffectStep;
import org.apache.tinkerpop.gremlin.process.traversal.step.util.CollectingBarrierStep;
import org.apache.tinkerpop.gremlin.process.traversal.step.util.ProfileStep;
import org.apache.tinkerpop.gremlin.process.traversal.strategy.AbstractTraversalStrategy;
import org.apache.tinkerpop.gremlin.process.traversal.strategy.finalization.ProfileStrategy;
import org.apache.tinkerpop.gremlin.process.traversal.util.TraversalHelper;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;

/**
 * Holds what the steps of a traversal keep on the heap to {@code arcadedb.queryMaxHeapElementsAllowedPerOp} and
 * {@code arcadedb.queryMaxHeapRAM}, as the buffers of the other query languages are: the lists of {@code fold()}, the maps of
 * {@code group()}, {@code groupCount()} and {@code tree()}, the side effects of {@code aggregate()} and of the forms of those that take
 * a key, the traversers {@code order()}, {@code sample()}, {@code barrier()} and {@code tail()} hold, the ones a {@code repeat()} sends
 * round again or a branch with a barrier queues, the values {@code dedup()} remembers, what an eager terminal step of a script
 * collects, and one value a step makes grow ({@code combine()}, {@code product()}, {@code concat()}, the sack...). A step that reduces
 * its traversers into one number ({@code count()}, {@code sum()}, {@code max()}...) holds nothing and is not counted.
 * <p>
 * Those steps are TinkerPop's and know nothing of the limits, so a step that counts is placed next to each: see
 * {@link ArcadeHeapLimitStep}, {@link ArcadeHeapBarrierStep}, {@link ArcadeHeapQueueStep} and {@link ArcadeHeapSideEffects}. A traversal
 * that holds no collection is left as it is.
 * <p>
 * A finalization strategy: it runs when the steps are settled, after {@code ProfileStrategy}, so the steps it adds are not timed as
 * steps of the query. It handles the whole tree of traversals from the root. Pinned in {@link ArcadeTraversalStrategies}. The traversal
 * of a graph that is not a local database is left alone: the server it runs on has its own limits.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
public final class ArcadeHeapLimitStrategy extends AbstractTraversalStrategy<TraversalStrategy.FinalizationStrategy>
    implements TraversalStrategy.FinalizationStrategy {

  /** A barrier of up to this many traversers, as the ones TinkerPop adds on its own are, is not counted. */
  private static final int SMALL_BARRIER         = 2500;
  // FROM applyStrategies() TO THE VISITOR OF THE SCRIPT, THROUGH THE TERMINAL STEP: FEWER THAN THESE
  private static final int TERMINAL_STACK_FRAMES = 16;

  private static final String      TERMINAL_VISITOR = TraversalTerminalMethodVisitor.class.getName();
  private static final StackWalker STACK            = StackWalker.getInstance();

  private static final ArcadeHeapLimitStrategy                                      INSTANCE = new ArcadeHeapLimitStrategy();
  private static final Set<Class<? extends TraversalStrategy.FinalizationStrategy>> PRIORS   = Set.of(ProfileStrategy.class,
      ArcadeLoopGuardStrategy.class, ArcadeResultSetLimitStrategy.class);

  private ArcadeHeapLimitStrategy() {
  }

  public static ArcadeHeapLimitStrategy instance() {
    return INSTANCE;
  }

  @Override
  public Set<Class<? extends TraversalStrategy.FinalizationStrategy>> applyPrior() {
    return PRIORS;
  }

  @Override
  @SuppressWarnings({ "unchecked", "rawtypes" })
  public void apply(final Traversal.Admin<?, ?> root) {
    if (!root.isRoot() || !(root.getGraph().orElse(null) instanceof ArcadeGraph graph)
        || !(graph.getDatabase() instanceof DatabaseInternal database) || root.getSideEffects() instanceof ArcadeHeapSideEffects)
      return;

    final List<Traversal.Admin<?, ?>> traversals = new ArrayList<>();
    TraversalHelper.applyTraversalRecursively(traversals::add, root);

    boolean counting = root.getSideEffects().getSackMerger() != null;
    for (final Traversal.Admin<?, ?> traversal : traversals)
      for (final Step<?, ?> step : new ArrayList<Step<?, ?>>((List) traversal.getSteps()))
        counting |= count(traversal, step);
    counting |= countTerminalStep(root);
    if (!counting)
      return;

    // THE SIDE EFFECTS OF THE CHILDREN ARE REPLACED BY THOSE OF THE ROOT WHEN THE TRAVERSAL IS LOCKED
    final ArcadeHeapSideEffects heap = new ArcadeHeapSideEffects(database, root.getSideEffects());
    for (final Traversal.Admin<?, ?> traversal : traversals)
      for (final Step<?, ?> step : (List<Step<?, ?>>) (List) traversal.getSteps())
        if (step instanceof GroupSideEffectStep<?, ?, ?> || step instanceof TreeSideEffectStep<?>)
          heap.setGrowth(((SideEffectCapable<?, ?>) step).getSideEffectKey(), HeapGrowth.of(step));
    root.setSideEffects(heap);
    closeWith(root);
  }

  /** Whether {@code step} keeps, beside each traverser, the answers of its {@code by()}. */
  static boolean keepsProjections(final Step<?, ?> step) {
    return step instanceof OrderGlobalStep<?, ?> || step instanceof AggregateStep<?>;
  }

  /** Places next to {@code step} what counts the collection it holds, and tells whether it holds one. */
  private static boolean count(final Traversal.Admin<?, ?> traversal, final Step<?, ?> step) {
    if (step instanceof FoldStep<?, ?> fold && fold.isListFold())
      before(step, new ArcadeHeapLimitStep<>(traversal, Role.FOLD, "fold()"));
    else if (step instanceof FoldStep<?, ?>)
      before(step, new ArcadeHeapLimitStep<>(traversal, Role.REDUCE, "fold()", HeapGrowth.CONTENT, 0L));
    else if (step instanceof GroupStep<?, ?, ?>)
      before(step, new ArcadeHeapLimitStep<>(traversal, Role.REDUCE, "group()", HeapGrowth.of(step), 0L));
    else if (step instanceof GroupCountStep<?, ?>)
      before(step, new ArcadeHeapLimitStep<>(traversal, Role.REDUCE, "groupCount()", HeapGrowth.of(step), 0L));
    else if (step instanceof TreeStep<?>)
      before(step, new ArcadeHeapLimitStep<>(traversal, Role.REDUCE, "tree()", HeapGrowth.of(step), 0L));
    else if (step instanceof CollectingBarrierStep<?> || step instanceof AggregateStep<?> || step instanceof SideEffectBarrierStep<?>) {
      before(step, new ArcadeHeapBarrierStep<>(traversal, Integer.MAX_VALUE, true, nameOf(step)));
      if (keepsProjections(step))
        endArguments(step);
    } else if (step instanceof NoOpBarrierStep<?> barrier) {
      if (step instanceof ArcadeHeapBarrierStep<?> || barrier.getMaxBarrierSize() <= SMALL_BARRIER)
        return false;
      replace(step, new ArcadeHeapBarrierStep<>(traversal, barrier.getMaxBarrierSize(), false, "barrier()"));
    } else if (step instanceof DedupGlobalStep<?>) {
      after(step, new ArcadeHeapLimitStep<>(traversal, Role.DEDUP, "dedup()"));
      endArguments(step);
    } else if (step instanceof TailGlobalStep<?> tail) {
      if (tail.getLimit() <= SMALL_BARRIER)
        return false;
      before(step, new ArcadeHeapLimitStep<>(traversal, Role.TAIL, "tail()", null, tail.getLimit()));
    } else if (step instanceof RepeatStep<?> repeat)
      countRepeat(traversal, repeat);
    else if (step instanceof BranchStep<?, ?, ?> branch)
      return countBranches(branch);
    else
      return countValue(traversal, step);
    return true;
  }

  private static void countRepeat(final Traversal.Admin<?, ?> traversal, final RepeatStep<?> repeat) {
    final Traversal.Admin<?, ?> body = repeat.getRepeatTraversal();
    // A repeat() WITH NO TRAVERSAL IS REFUSED BY THE VERIFICATION, WHICH RUNS LATER
    if (body == null)
      return;
    body.addStep(0, new ArcadeHeapQueueStep<>(body, "repeat()"));
    if (repeat.emitFirst || repeat.untilFirst) {
      before(repeat, new ArcadeHeapQueueStep<>(traversal, "repeat()"));
      for (final Step<?, ?> step : body.getSteps())
        if (step.getClass() == RepeatStep.RepeatEndStep.class) {
          replace(step, new ArcadeRepeatEndStep<>(body));
          break;
        }
    }
  }

  /** The traversers queue on the branches only when one of them has a barrier: all of them are then given out before any is read. */
  private static boolean countBranches(final BranchStep<?, ?, ?> branch) {
    final List<? extends Traversal.Admin<?, ?>> options = branch.getGlobalChildren();
    boolean barrier = false;
    for (final Traversal.Admin<?, ?> option : options)
      barrier |= TraversalHelper.hasStepOfAssignableClassRecursively(Barrier.class, option);
    if (barrier)
      for (final Traversal.Admin<?, ?> option : options)
        option.addStep(0, new ArcadeHeapQueueStep<>(option, "branch"));
    return barrier;
  }

  /** The steps that build one value out of others: a list, a text, a sack. */
  private static boolean countValue(final Traversal.Admin<?, ?> traversal, final Step<?, ?> step) {
    if (step instanceof ProductStep<?, ?> || step instanceof ConcatStep<?> || step instanceof ReplaceGlobalStep<?, ?>
        || step instanceof ReplaceLocalStep<?, ?> || step instanceof ConjoinStep<?> || step instanceof AsStringGlobalStep<?, ?>
        || step instanceof AsStringLocalStep<?, ?>) {
      before(step, new ArcadeHeapLimitStep<>(traversal, Role.VALUE, nameOf(step)));
      if (step instanceof ProductStep<?, ?> || step instanceof ConcatStep<?>)
        endArguments(step);
    } else if (step instanceof CombineStep<?, ?> || step instanceof MergeStep<?, ?> || step instanceof FormatStep<?>)
      after(step, new ArcadeHeapLimitStep<>(traversal, Role.RESULT, nameOf(step)));
    else if (step instanceof SackValueStep<?, ?, ?>)
      after(step, new ArcadeHeapLimitStep<>(traversal, Role.SACK, "sack()"));
    else
      return false;
    return true;
  }

  /** Has the traversals {@code step} takes as arguments tell their answers. One that only reads a property has no steps to add to. */
  private static void endArguments(final Step<?, ?> step) {
    for (final Traversal.Admin<?, ?> child : ((TraversalParent) step).<Object, Object>getLocalChildren())
      if (!(child instanceof AbstractLambdaTraversal<?, ?>) && !child.getSteps().isEmpty())
        child.addStep(new ArcadeHeapLimitStep<>(child, Role.ARGUMENT, nameOf(step)));
  }

  /**
   * Counts what a terminal step of a script collects ({@code toList()}, {@code toSet()}, {@code toBulkSet()}, {@code next(n)}), which
   * runs the traversal while the script is evaluated. A traversal a script only builds is streamed to the caller, and one an
   * application runs through the Java API is collected by the application: neither is counted.
   */
  private static boolean countTerminalStep(final Traversal.Admin<?, ?> root) {
    final String terminal = STACK.walk(frames -> frames.limit(TERMINAL_STACK_FRAMES)
        .filter(frame -> TERMINAL_VISITOR.equals(frame.getClassName())).map(StackWalker.StackFrame::getMethodName).findFirst().orElse(null));
    if (terminal == null)
      return false;
    final Role role;
    if (terminal.endsWith("_toSet"))
      role = Role.TERMINAL_SET;
    else if (terminal.endsWith("_toList") || terminal.endsWith("_toBulkSet") || terminal.endsWith("_next"))
      role = Role.TERMINAL;
    else
      return false;

    final ArcadeHeapLimitStep<?> limit = new ArcadeHeapLimitStep<>(root, role, "result");
    for (final Step<?, ?> step : root.getSteps())
      if (step instanceof ProfileSideEffectStep<?>) {
        // NOTHING BUT THE METRICS MAY FOLLOW IT
        before(step, limit);
        return true;
      }
    root.addStep(limit);
    return true;
  }

  /** Makes sure a step of the root traversal closes the account with it: a child is closed every time it has nothing more to answer. */
  private static void closeWith(final Traversal.Admin<?, ?> root) {
    final List<Step> steps = root.getSteps();
    for (final Step<?, ?> step : steps)
      if (step instanceof ArcadeHeapLimitStep<?> || step instanceof ArcadeHeapBarrierStep<?>)
        return;
    int position = Math.min(1, steps.size());
    while (position < steps.size() && steps.get(position) instanceof ProfileStep<?>)
      position++;
    root.addStep(position, new ArcadeHeapLimitStep<>(root, Role.CLOSE, "close"));
  }

  private static String nameOf(final Step<?, ?> step) {
    if (step instanceof OrderGlobalStep<?, ?>)
      return "order()";
    if (step instanceof AggregateStep<?>)
      return "aggregate()";
    if (step instanceof GroupSideEffectStep<?, ?, ?>)
      return "group()";
    if (step instanceof GroupCountSideEffectStep<?, ?>)
      return "groupCount()";
    if (step instanceof TreeSideEffectStep<?>)
      return "tree()";
    if (step instanceof DedupGlobalStep<?>)
      return "dedup()";
    // ReplaceLocalStep -> replace()
    final String name = step.getClass().getSimpleName().replaceFirst("(Global|Local)?Step$", "");
    return Character.toLowerCase(name.charAt(0)) + name.substring(1) + "()";
  }

  /** By identity: two steps of a traversal that do the same are equal. */
  @SuppressWarnings("PMD.CompareObjectsWithEquals")
  private static int indexOf(final Step<?, ?> step, final Traversal.Admin<?, ?> traversal) {
    final List<Step> steps = traversal.getSteps();
    for (int i = 0; i < steps.size(); i++)
      if (steps.get(i) == step)
        return i;
    throw new IllegalStateException("The step is not part of the traversal: " + step);
  }

  private static void before(final Step<?, ?> step, final Step<?, ?> added) {
    final Traversal.Admin<?, ?> traversal = step.getTraversal();
    traversal.addStep(indexOf(step, traversal), added);
  }

  /** Behind {@code step}, and behind the step that times it when the traversal is profiled. */
  private static void after(final Step<?, ?> step, final Step<?, ?> added) {
    final Traversal.Admin<?, ?> traversal = step.getTraversal();
    int index = indexOf(step, traversal) + 1;
    while (index < traversal.getSteps().size() && traversal.getSteps().get(index) instanceof ProfileStep<?>)
      index++;
    traversal.addStep(index, added);
  }

  private static void replace(final Step<?, ?> step, final Step<?, ?> replacement) {
    final Traversal.Admin<?, ?> traversal = step.getTraversal();
    final int index = indexOf(step, traversal);
    traversal.removeStep(index);
    traversal.addStep(index, replacement);
    TraversalHelper.copyLabels(step, replacement, false);
  }
}
