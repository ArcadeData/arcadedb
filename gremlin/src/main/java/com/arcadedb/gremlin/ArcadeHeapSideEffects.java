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

import com.arcadedb.database.Database;
import com.arcadedb.query.sql.executor.BasicCommandContext;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.HeapEstimator;
import com.arcadedb.query.sql.executor.OperationHeapLimit;
import com.arcadedb.query.sql.executor.QueryHeapBudget;
import org.apache.tinkerpop.gremlin.process.traversal.Operator;
import org.apache.tinkerpop.gremlin.process.traversal.Traversal;
import org.apache.tinkerpop.gremlin.process.traversal.TraversalSideEffects;
import org.apache.tinkerpop.gremlin.process.traversal.Traverser;
import org.apache.tinkerpop.gremlin.process.traversal.step.util.BulkSet;
import org.apache.tinkerpop.gremlin.process.traversal.util.DefaultTraversalSideEffects;

import java.util.Collection;
import java.util.HashMap;
import java.util.Map;
import java.util.function.BinaryOperator;
import java.util.function.Supplier;
import java.util.function.UnaryOperator;

/**
 * The side effects of a traversal whose steps hold collections, and the account of the heap those collections take: the one object
 * every step of a traversal, in its children too, reaches ({@link Traversal.Admin#getSideEffects()}), and the one a clone of the
 * traversal gets its own copy of. {@link ArcadeHeapLimitStrategy} puts it in place.
 * <p>
 * What a step holds is counted by an {@link Account} against {@code arcadedb.queryMaxHeapElementsAllowedPerOp}, and its estimated
 * bytes are charged to one tracker per traversal, which reserves them from {@code arcadedb.queryMaxHeapRAM}. The collections kept
 * under a side-effect key are counted here, as they are added, for as long as the traversal runs. {@link #releaseAll()} gives
 * everything back.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
final class ArcadeHeapSideEffects extends DefaultTraversalSideEffects {
  // THE LINK OF A TRAVERSER IN THE SET THAT HOLDS IT, AND THE TRAVERSER ITSELF
  private static final int TRAVERSER_BYTES = HeapEstimator.HASH_ENTRY_BYTES + 96;

  private final Database             database;
  private       Map<String, HeapGrowth> growths = new HashMap<>();
  private       Map<String, Account> accounts;
  private       Map<String, Account> answers;
  private       CommandContext       context;
  private       BinaryOperator<?>    sackMerger;

  ArcadeHeapSideEffects(final Database database, final TraversalSideEffects source) {
    this.database = database;
    source.mergeInto(this);
    setSack(source.getSackInitialValue(), source.getSackSplitter(), source.getSackMerger());
  }

  /** The account of the traversal {@code traversal} is part of, or null when nothing in it is counted. */
  static ArcadeHeapSideEffects of(final Traversal.Admin<?, ?> traversal) {
    return traversal.getSideEffects() instanceof ArcadeHeapSideEffects sideEffects ? sideEffects : null;
  }

  /** Tells what the values added under {@code key} make the collection kept there hold. */
  void setGrowth(final String key, final HeapGrowth growth) {
    growths.put(key, growth);
  }

  /** A new account of what one step holds, named {@code operation} in the messages. */
  Account account(final String operation) {
    return new Account(this, OperationHeapLimit.of(context(), operation));
  }

  /** The account of the collection kept under {@code key}. */
  Account accountOf(final String key) {
    if (accounts == null)
      accounts = new HashMap<>();
    return accounts.computeIfAbsent(key, k -> account("side effect '" + k + "'"));
  }

  /** The account of what a {@code group()} builds for each key at the end, for the collection kept under {@code key}. */
  Account answersOf(final String key) {
    if (answers == null)
      answers = new HashMap<>();
    return answers.computeIfAbsent(key, k -> account("side effect '" + k + "'"));
  }

  CommandContext context() {
    if (context == null)
      context = new BasicCommandContext().setDatabase(database);
    return context;
  }

  @Override
  public void add(final String key, final Object value) throws IllegalArgumentException {
    if (value instanceof Collection<?> || value instanceof Map<?, ?>) {
      final Account account = accountOf(key);
      final HeapGrowth growth = growths.getOrDefault(key, HeapGrowth.CONTENT);
      // Operator.assign PUTS THE VALUE IN THE PLACE OF THE COLLECTION KEPT BEFORE
      if (getReducer(key) == Operator.assign) {
        account.release();
        growth.account(null, value, account);
      } else
        growth.account(get(key), value, account);
    }
    super.add(key, value);
  }

  /** The operator that merges the sacks of two equal traversers, which refuses the ones that together hold too many elements. */
  @Override
  @SuppressWarnings("unchecked")
  public <S> BinaryOperator<S> getSackMerger() {
    final BinaryOperator<S> merger = super.getSackMerger();
    if (merger == null || merger instanceof Operator && merger != Operator.addAll)
      return merger;
    if (sackMerger == null)
      sackMerger = (BinaryOperator<S>) (a, b) -> {
        HeapGrowth.checkSize(context(), "sack()", HeapGrowth.sizeOf(a) + HeapGrowth.sizeOf(b));
        return merger.apply(a, b);
      };
    return (BinaryOperator<S>) sackMerger;
  }

  @Override
  public <S> void setSack(final Supplier<S> initialValue, final UnaryOperator<S> splitOperator,
      final BinaryOperator<S> mergeOperator) {
    super.setSack(initialValue, splitOperator, mergeOperator);
    sackMerger = null;
  }

  /** Gives back all that the steps of the traversal hold charged: it is closed. */
  void releaseAll() {
    if (context != null && QueryHeapBudget.isEnabled())
      context.getQueryHeapTracker().close();
  }

  @Override
  public ArcadeHeapSideEffects clone() {
    final ArcadeHeapSideEffects clone = (ArcadeHeapSideEffects) super.clone();
    clone.growths = new HashMap<>(growths);
    clone.accounts = null;
    clone.answers = null;
    clone.context = null;
    clone.sackMerger = null;
    return clone;
  }

  /** What one step, or one side effect, holds. Not thread-safe, as a traversal is not. */
  static final class Account {
    private final ArcadeHeapSideEffects heap;
    private final OperationHeapLimit    limit;
    private       long                  elements;

    private Account(final ArcadeHeapSideEffects heap, final OperationHeapLimit limit) {
      this.heap = heap;
      this.limit = limit;
    }

    /** Starts over from {@code held} elements, held already and not charged. */
    void startFrom(final long held) {
      release();
      elements = held;
    }

    /** How many of {@code wanted} more elements fit the limit, and at least one: halved until they do. */
    long fitting(final long wanted) {
      long fitting = wanted;
      while (fitting > 1 && limit.isExceededBy(elements + fitting))
        fitting >>= 1;
      return fitting;
    }

    long elements() {
      return elements;
    }

    /** One more element held, with {@code overheadBytes} of structure around it. */
    void add(final Object element, final int overheadBytes) {
      limit.add(++elements, unwrap(element), overheadBytes);
    }

    /** {@code bulk} more elements held, all of them {@code element}. */
    void addBulk(final Object element, final long bulk) {
      count(bulk);
      limit.chargeElement(unwrap(element), HeapEstimator.REFERENCE_BYTES);
      if (bulk > 1)
        limit.charge((bulk - 1) * HeapEstimator.REFERENCE_BYTES);
    }

    /** {@code bulk} more elements held, whose bytes are not charged here. */
    void count(final long bulk) {
      // A BULK CAN BE ANYTHING UP TO Long.MAX_VALUE
      elements += Math.min(bulk, Long.MAX_VALUE - elements);
      limit.check(elements);
    }

    /** One more traverser held. */
    void addTraverser(final Traverser.Admin<?> traverser) {
      add(traverser.get(), TRAVERSER_BYTES);
      if (heap.getSackInitialValue() != null)
        chargeValue(traverser.sack());
    }

    /** The bytes of a value held beside the elements, which is not one of them. */
    void chargeValue(final Object value) {
      if (value != null)
        charge(HeapEstimator.estimate(unwrap(value)));
    }

    void charge(final long bytes) {
      limit.charge(bytes);
    }

    void release() {
      elements = 0L;
      if (limit.getChargedBytes() > 0)
        limit.release();
    }

    private static Object unwrap(final Object value) {
      return value instanceof ArcadeElement<?> element ? element.getBaseElement() : value;
    }
  }

  /** The elements {@code set} stands for, each counted as many times as it was added. */
  static long bulkOf(final BulkSet<?> set) {
    long bulk = 0L;
    for (final long count : set.asBulk().values())
      bulk += Math.min(count, Long.MAX_VALUE - bulk);
    return bulk;
  }
}
