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

import com.arcadedb.gremlin.ArcadeHeapSideEffects.Account;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.ExpressionHeapLimit;
import com.arcadedb.query.sql.executor.HeapEstimator;
import org.apache.tinkerpop.gremlin.process.traversal.Pop;
import org.apache.tinkerpop.gremlin.process.traversal.Step;
import org.apache.tinkerpop.gremlin.process.traversal.Traversal;
import org.apache.tinkerpop.gremlin.process.traversal.Traverser;
import org.apache.tinkerpop.gremlin.process.traversal.lambda.ValueTraversal;
import org.apache.tinkerpop.gremlin.process.traversal.step.Grouping;
import org.apache.tinkerpop.gremlin.process.traversal.step.SideEffectCapable;
import org.apache.tinkerpop.gremlin.process.traversal.step.filter.DedupGlobalStep;
import org.apache.tinkerpop.gremlin.process.traversal.step.map.ConcatStep;
import org.apache.tinkerpop.gremlin.process.traversal.step.map.ConjoinStep;
import org.apache.tinkerpop.gremlin.process.traversal.step.map.GroupStep;
import org.apache.tinkerpop.gremlin.process.traversal.step.map.ProductStep;
import org.apache.tinkerpop.gremlin.process.traversal.step.map.ReplaceGlobalStep;
import org.apache.tinkerpop.gremlin.process.traversal.step.map.ReplaceLocalStep;
import org.apache.tinkerpop.gremlin.process.traversal.step.util.AbstractStep;
import org.apache.tinkerpop.gremlin.process.traversal.step.util.ProfileStep;
import org.apache.tinkerpop.gremlin.process.traversal.step.util.ReducingBarrierStep;
import org.apache.tinkerpop.gremlin.process.traversal.util.TraversalProduct;
import org.apache.tinkerpop.gremlin.process.traversal.util.TraversalUtil;
import org.apache.tinkerpop.gremlin.structure.util.StringFactory;

import java.util.Collection;
import java.util.HashSet;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.Set;
import java.util.function.BinaryOperator;

/**
 * Lets every traverser through and accounts what the step next to it, or the caller, holds of it: see {@link Role}. TinkerPop merges
 * equal traversers into one that carries their number, its bulk, and a step that builds a list adds the element once per unit of
 * bulk, so what is counted is the bulk where a list is built and the entries where a set or a map is.
 * <p>
 * Placed by {@link ArcadeHeapLimitStrategy}.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
final class ArcadeHeapLimitStep<S> extends AbstractStep<S, S> implements AutoCloseable {
  // THE MOST A TERMINAL STEP IS HANDED OF THE BULK OF ONE TRAVERSER AT A TIME
  private static final long TERMINAL_PART = 4096L;
  // ONE ELEMENT IN SO MANY IS READ TO ESTIMATE WHAT A dedup() KEEPS OF IT
  private static final int  SAMPLE_EVERY  = 16;

  enum Role {
    /** Ahead of a {@code fold()} into a list. */
    FOLD,
    /** Ahead of a step that reduces its traversers into a map or a collection, whose operator is watched. */
    REDUCE,
    /** Behind a {@code dedup()}: every traverser it lets through is one more it remembers. */
    DEDUP,
    /** Ahead of a {@code tail(n)}, which holds the last n traversers. */
    TAIL,
    /** Ahead of a step that builds one text or one list out of its arguments: it is refused before it is built. */
    VALUE,
    /** Behind a step that builds one collection or one text. */
    RESULT,
    /** Behind a step that changes the sack. */
    SACK,
    /** At the end of a traversal that is an argument of the next step of a {@link #VALUE}, or whose answer a holder keeps. */
    ARGUMENT,
    /** At the end of a traversal collected by {@code toList()}, {@code next(n)} or {@code toBulkSet()}. */
    TERMINAL,
    /** At the end of a traversal collected by {@code toSet()}. */
    TERMINAL_SET,
    /** Counts nothing: it closes the account with the traversal, when no other step of the root one does. */
    CLOSE
  }

  private final Role       role;
  private final String     operation;
  private final HeapGrowth growth;
  // tail(n): THE TRAVERSERS OF ONE WINDOW
  private final long       window;

  private Account account;
  private Account previousWindow;
  // group(): WHAT THE REST OF ITS VALUE TRAVERSAL BUILDS FOR EACH KEY AT THE END, IN THE PLACE OF THE PARTIAL RESULTS
  private Account answers;
  // THE ACCOUNT IS THE ONE OF THE group() THAT KEEPS WHAT THIS STEP COUNTS
  private boolean shared;
  // THE STEP ASKED WAS TOLD THERE IS NOTHING ELSE
  private boolean exhausted;
  private boolean watching;
  // WHAT IS LEFT OF THE TRAVERSER A TERMINAL STEP WAS HANDED A PART OF
  private Traverser.Admin<S> rest;
  private Set<Object>        distinct;
  // VALUE: THE LENGTH, OR THE NUMBER OF ELEMENTS, REACHED SO FAR. ARGUMENT: THE LAST ANSWER
  private long   size;
  private Object lastAnswer;
  private long   sampled;
  private long   sampledBytes;

  ArcadeHeapLimitStep(final Traversal.Admin<?, ?> traversal, final Role role, final String operation) {
    this(traversal, role, operation, null, 0L);
  }

  ArcadeHeapLimitStep(final Traversal.Admin<?, ?> traversal, final Role role, final String operation, final HeapGrowth growth,
      final long window) {
    super(traversal);
    this.role = role;
    this.operation = operation;
    this.growth = growth;
    this.window = window;
  }

  @Override
  protected Traverser.Admin<S> processNextStart() throws NoSuchElementException {
    if (role == Role.CLOSE)
      return starts.next();

    if (exhausted) {
      // ASKED AGAIN AFTER THE LAST TRAVERSER: WHAT WAS BUILT OUT OF THEM WAS HANDED ON
      exhausted = false;
      if (role != Role.DEDUP)
        release();
    }

    Traverser.Admin<S> traverser = rest;
    if (traverser == null)
      try {
        traverser = starts.next();
      } catch (final NoSuchElementException e) {
        exhausted = true;
        throw e;
      }

    if (account() == null)
      return traverser;

    switch (role) {
    case FOLD -> account.addBulk(traverser.get(), traverser.bulk());
    case REDUCE -> watch();
    case DEDUP -> holdDistinct(traverser);
    case TAIL -> holdWindow(traverser);
    case VALUE -> checkValue(traverser.get());
    case RESULT -> checkResult(traverser.get());
    case SACK -> checkResult(traverser.sack());
    case ARGUMENT -> holdAnswer(traverser.get());
    case TERMINAL -> {
      handPart(traverser);
      account.addBulk(traverser.get(), traverser.bulk());
    }
    case TERMINAL_SET -> {
      if (distinct == null)
        distinct = new HashSet<>();
      if (distinct.add(traverser.get()))
        account.add(traverser.get(), 2 * HeapEstimator.HASH_ENTRY_BYTES);
    }
    default -> {
    }
    }
    return traverser;
  }

  /** The account of what is held, or null when the traversal counts nothing. */
  Account account() {
    if (account == null) {
      final ArcadeHeapSideEffects heap = ArcadeHeapSideEffects.of(getTraversal());
      if (heap != null) {
        account = role == Role.FOLD || role == Role.REDUCE ? groupAccount(heap) : null;
        shared = account != null;
        if (account == null)
          account = heap.account(operation);
      }
    }
    return account;
  }

  /**
   * A {@code group()} keeps a partial result for each key, built by the first barrier of its value traversal and counted by its own
   * operator, and at the end runs the rest of that traversal on each, whose answers take their place in the map: a list built there is
   * counted with the others of the same map. Null for a step that is not in that part of the value traversal of a {@code group()}.
   */
  private Account groupAccount(final ArcadeHeapSideEffects heap) {
    final Traversal.Admin<?, ?> values = getTraversal();
    if (!(values.getParent() instanceof Grouping<?, ?, ?> grouping) || grouping.getValueTraversal() != values)
      return null;
    final Step<?, ?> first = HeapGrowth.firstBarrier(values);
    if (first == null || first == getNextStep())
      return null;
    if (grouping instanceof SideEffectCapable<?, ?> sideEffect)
      return heap.answersOf(sideEffect.getSideEffectKey());
    return grouping instanceof GroupStep<?, ?, ?> group && group.getPreviousStep() instanceof ArcadeHeapLimitStep<?> step ?
        step.answers(heap) :
        null;
  }

  Account answers(final ArcadeHeapSideEffects heap) {
    if (answers == null)
      answers = heap.account(operation);
    return answers;
  }

  /** Has the operator of the next step account what it merges. Looked at when it runs, so the step of a copied traversal is watched too. */
  @SuppressWarnings({ "unchecked", "rawtypes" })
  private void watch() {
    if (watching)
      return;
    watching = true;
    final ReducingBarrierStep reducer = (ReducingBarrierStep) (Step) getNextStep();
    final BinaryOperator operator = reducer.getBiOperator();
    reducer.setReducingBiOperator(new WatchedOperator(operator instanceof WatchedOperator<?> watched ? watched.operator : operator, growth, account));
  }

  private record WatchedOperator<E>(BinaryOperator<E> operator, HeapGrowth growth, Account account) implements BinaryOperator<E> {
    @Override
    public E apply(final E current, final E added) {
      growth.account(current, added, account);
      return operator.apply(current, added);
    }
  }

  private void holdDistinct(final Traverser.Admin<S> traverser) {
    account.add(null, HeapEstimator.HASH_ENTRY_BYTES + HeapEstimator.OBJECT_BYTES);
    if (sampled < SAMPLE_EVERY || account.elements() % SAMPLE_EVERY == 0) {
      sampled++;
      sampledBytes += bytesKept(traverser);
    }
    account.charge(sampledBytes / sampled);
  }

  /** The last answer of the traversal this step ends. */
  Object lastAnswer() {
    return lastAnswer;
  }

  /** What a {@code dedup()} remembers of a traverser: the answer of its {@code by()}, or the traverser's own value. */
  @SuppressWarnings("unchecked")
  private long bytesKept(final Traverser.Admin<S> traverser) {
    Step<?, ?> step = getPreviousStep();
    while (step instanceof ProfileStep<?>)
      step = step.getPreviousStep();
    if (!(step instanceof DedupGlobalStep<?> dedup))
      return 0L;

    for (final Traversal<?, ?> by : dedup.getLocalChildren()) {
      final Traversal.Admin<S, Object> child = (Traversal.Admin<S, Object>) by.asAdmin();
      if (child instanceof ValueTraversal<?, ?> && dedup.getScopeKeys().isEmpty()) {
        final TraversalProduct product = TraversalUtil.produce(traverser, child);
        return product.isProductive() ? HeapEstimator.estimate(product.get()) : 0L;
      }
      if ((Step<?, ?>) child.getEndStep() instanceof ArcadeHeapLimitStep<?> answer)
        return HeapEstimator.estimate(answer.lastAnswer());
    }
    if (dedup.getScopeKeys().isEmpty())
      return HeapEstimator.estimate(traverser.get());
    long bytes = 0L;
    for (final String label : dedup.getScopeKeys())
      bytes += HeapEstimator.REFERENCE_BYTES + HeapEstimator.estimate(dedup.<Object>getNullableScopeValue(Pop.last, label, traverser));
    return bytes;
  }

  /** The last n traversers are always among the ones of the current window of n and of the one before it. */
  private void holdWindow(final Traverser.Admin<S> traverser) {
    if (account.elements() >= window) {
      final Account oldest = previousWindow != null ? previousWindow : ArcadeHeapSideEffects.of(getTraversal()).account(operation);
      oldest.release();
      previousWindow = account;
      account = oldest;
    }
    account.addTraverser(traverser);
  }

  private CommandContext context() {
    return ArcadeHeapSideEffects.of(getTraversal()).context();
  }

  /** Starts the size of the value the next step builds from {@code value}; its arguments that are traversals add to it. */
  private void checkValue(final Object value) {
    final Step<?, ?> next = getNextStep();
    if (next instanceof ConcatStep<?> concat) {
      final String literal = concat.getStringArgsResult();
      size = (value instanceof String text ? text.length() : 0L) + (literal == null ? 0L : literal.length());
      ExpressionHeapLimit.checkText(context(), operation, size);
    } else if (next instanceof ProductStep<?, ?> product) {
      size = HeapGrowth.sizeOf(value);
      if (product.getParameterItems() != null)
        checkProduct(product.getParameterItems());
    } else if (next instanceof ReplaceGlobalStep<?, ?> replace)
      checkReplaced(value, replace.getOldChar(), replace.getNewChar());
    else if (next instanceof ReplaceLocalStep<?, ?> replace)
      checkReplaced(value, replace.getOldChar(), replace.getNewChar());
    else if (value instanceof Collection<?> || value instanceof Map<?, ?>) {
      // asString(), conjoin()
      long length = ExpressionHeapLimit.textLength(context(), value);
      if (next instanceof ConjoinStep<?> conjoin)
        length += HeapGrowth.sizeOf(value) * conjoin.getDelimiter().length();
      ExpressionHeapLimit.checkText(context(), operation, length);
    }
  }

  private void checkProduct(final Object other) {
    final long elements = other instanceof Object[] array ? array.length : HeapGrowth.sizeOf(other);
    HeapGrowth.checkSize(context(), operation, elements > 0 && size > Long.MAX_VALUE / elements ? Long.MAX_VALUE : size * elements);
  }

  private void checkReplaced(final Object value, final String oldText, final String newText) {
    if (oldText == null || oldText.isEmpty() || newText == null || newText.length() <= oldText.length())
      return;
    if (value instanceof String text)
      ExpressionHeapLimit.checkText(context(), operation, replacedLength(text, oldText, newText));
    else if (value instanceof Collection<?> collection) {
      long length = 0L;
      for (final Object element : collection)
        if (element instanceof String text)
          length += replacedLength(text, oldText, newText);
      ExpressionHeapLimit.checkText(context(), operation, length);
    }
  }

  private static long replacedLength(final String text, final String oldText, final String newText) {
    final long grownBy = newText.length() - oldText.length();
    if (text.length() + text.length() / oldText.length() * grownBy < ExpressionHeapLimit.SMALL_BYTES)
      return text.length();
    long length = text.length();
    for (int at = text.indexOf(oldText); at >= 0; at = text.indexOf(oldText, at + oldText.length()))
      length += grownBy;
    return length;
  }

  private void checkResult(final Object value) {
    if (value instanceof String text)
      ExpressionHeapLimit.checkText(context(), operation, text.length());
    else
      HeapGrowth.checkSize(context(), operation, HeapGrowth.sizeOf(value));
  }

  /** An answer of the traversal this step ends, for the step that traversal is an argument of. */
  private void holdAnswer(final Object answer) {
    final Step<?, ?> parent = getTraversal().getParent().asStep();
    if (parent instanceof DedupGlobalStep<?>)
      // ASKED FOR BY bytesKept() ONCE THE dedup() LETS THE TRAVERSER THROUGH
      lastAnswer = answer;
    else if (parent.getPreviousStep() instanceof ArcadeHeapBarrierStep<?> barrier) {
      if (barrier.account() != null)
        barrier.account().chargeValue(answer);
    } else if (parent.getPreviousStep() instanceof ArcadeHeapLimitStep<?> value && value.role == Role.VALUE) {
      if (parent instanceof ProductStep<?, ?>)
        value.checkProduct(answer);
      else if (answer instanceof String text) {
        value.size += text.length();
        ExpressionHeapLimit.checkText(context(), value.operation, value.size);
      }
    }
  }

  /**
   * Leaves in {@code traverser} the part a terminal step is handed now, which may be the last one it asks for ({@code next()}), and
   * keeps the rest for when it comes back.
   */
  private void handPart(final Traverser.Admin<S> traverser) {
    final long part = account.fitting(Math.min(TERMINAL_PART, traverser.bulk()));
    if (traverser.bulk() <= part) {
      rest = null;
      return;
    }
    rest = traverser.split();
    rest.setBulk(traverser.bulk() - part);
    traverser.setBulk(part);
  }

  private void release() {
    rest = null;
    distinct = null;
    lastAnswer = null;
    sampled = 0L;
    sampledBytes = 0L;
    if (previousWindow != null)
      previousWindow.release();
    if (answers != null)
      answers.release();
    if (account != null && !shared)
      account.release();
  }

  @Override
  public void reset() {
    super.reset();
    exhausted = false;
    release();
  }

  /** A child traversal is closed whenever it has nothing more to answer, and goes on from where it was if it is given more. */
  @Override
  public void close() {
    closeWithRoot(getTraversal());
  }

  /** Closes the account of the whole traversal when {@code traversal} is the root one, which is closed once, at the end. */
  static void closeWithRoot(final Traversal.Admin<?, ?> traversal) {
    if (traversal.isRoot()) {
      final ArcadeHeapSideEffects heap = ArcadeHeapSideEffects.of(traversal);
      if (heap != null)
        heap.releaseAll();
    }
  }

  @Override
  public ArcadeHeapLimitStep<S> clone() {
    // THE COPY IS RESET WHILE IT STILL SHARES THE FIELDS OF THIS STEP: WHAT THIS ONE CHARGED IS NOT THE COPY'S TO GIVE BACK
    final Account charged = account;
    final Account chargedBefore = previousWindow;
    final Account chargedAnswers = answers;
    account = null;
    previousWindow = null;
    answers = null;
    try {
      final ArcadeHeapLimitStep<S> clone = (ArcadeHeapLimitStep<S>) super.clone();
      clone.watching = false;
      clone.shared = false;
      return clone;
    } finally {
      account = charged;
      previousWindow = chargedBefore;
      answers = chargedAnswers;
    }
  }

  @Override
  public int hashCode() {
    return Objects.hash(super.hashCode(), role, operation, window);
  }

  @Override
  public String toString() {
    return StringFactory.stepString(this, operation);
  }
}
