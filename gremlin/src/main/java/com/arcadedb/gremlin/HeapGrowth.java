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
import org.apache.tinkerpop.gremlin.process.traversal.Step;
import org.apache.tinkerpop.gremlin.process.traversal.Traversal;
import org.apache.tinkerpop.gremlin.process.traversal.step.Barrier;
import org.apache.tinkerpop.gremlin.process.traversal.step.FilteringBarrier;
import org.apache.tinkerpop.gremlin.process.traversal.step.Grouping;
import org.apache.tinkerpop.gremlin.process.traversal.step.LocalBarrier;
import org.apache.tinkerpop.gremlin.process.traversal.step.map.FoldStep;
import org.apache.tinkerpop.gremlin.process.traversal.step.map.GroupCountStep;
import org.apache.tinkerpop.gremlin.process.traversal.step.map.TreeStep;
import org.apache.tinkerpop.gremlin.process.traversal.step.sideEffect.TreeSideEffectStep;
import org.apache.tinkerpop.gremlin.process.traversal.step.util.BulkSet;
import org.apache.tinkerpop.gremlin.process.traversal.step.util.Tree;
import org.apache.tinkerpop.gremlin.process.traversal.traverser.util.TraverserSet;

import java.util.Collection;
import java.util.List;
import java.util.Map;

/**
 * Tells what a collection a step reduces its traversers into holds more once a value is merged into it: the entries of a map that has
 * them already are not held twice. Only the value is read, never the collection, so a traverser costs what it brings.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
interface HeapGrowth {

  /** A value that is not a collection the step builds (a count, a sum, whatever a {@code by()} answers): only its bytes are charged. */
  HeapGrowth VALUE = (current, added, account) -> {
    if (added == null || added instanceof Number || added == current)
      return;
    final long bytes = HeapEstimator.estimate(added) - (current == null ? 0L : HeapEstimator.estimate(current));
    if (bytes > 0)
      account.charge(bytes);
  };

  /** The elements of a list, a set or a map that are added to another one. */
  HeapGrowth CONTENT = (current, added, account) -> {
    if (added instanceof BulkSet<?> bulkSet) {
      final Collection<?> held = current instanceof Collection<?> collection && !(current instanceof List<?>) ? collection : null;
      for (final Map.Entry<?, Long> entry : bulkSet.asBulk().entrySet()) {
        account.count(entry.getValue());
        if (held == null || !held.contains(entry.getKey()))
          account.charge(HeapEstimator.HASH_ENTRY_BYTES + HeapEstimator.OBJECT_BYTES + HeapEstimator.estimate(entry.getKey()));
      }
    } else if (added instanceof TraverserSet<?> traversers) {
      final TraverserSet<?> held = current instanceof TraverserSet<?> set ? set : null;
      for (final var traverser : traversers)
        if (held == null || !held.contains(traverser))
          account.addTraverser(traverser);
    } else if (added instanceof Collection<?> collection) {
      for (final Object element : collection)
        account.add(element, HeapEstimator.REFERENCE_BYTES);
    } else if (added instanceof Map<?, ?> map)
      accountEntries(current, map, VALUE, account);
  };

  /** The nodes of a tree. */
  HeapGrowth TREE = new HeapGrowth() {
    @Override
    public void account(final Object current, final Object added, final Account account) {
      if (added instanceof Tree<?> tree)
        accountEntries(current, tree, this, account);
    }
  };

  /** Accounts what merging {@code added} into {@code current}, null when nothing is held yet, makes {@code current} hold more. */
  void account(Object current, Object added, Account account);

  private static void accountEntries(final Object current, final Map<?, ?> added, final HeapGrowth values, final Account account) {
    final Map<?, ?> held = current instanceof Map<?, ?> map ? map : null;
    for (final Map.Entry<?, ?> entry : added.entrySet()) {
      final Object value = held == null ? null : held.get(entry.getKey());
      if (value == null && (held == null || !held.containsKey(entry.getKey())))
        account.add(entry.getKey(), HeapEstimator.HASH_ENTRY_BYTES + HeapEstimator.OBJECT_BYTES);
      values.account(value, entry.getValue(), account);
    }
  }

  /** What {@code step} reduces its traversers into. */
  static HeapGrowth of(final Step<?, ?> step) {
    if (step instanceof Grouping<?, ?, ?> grouping) {
      final Step<?, ?> barrier = firstBarrier(grouping.getValueTraversal());
      final HeapGrowth values = barrier == null ? VALUE : of(barrier);
      return (current, added, account) -> {
        if (added instanceof Map<?, ?> map)
          accountEntries(current, map, values, account);
      };
    }
    if (step instanceof TreeStep<?> || step instanceof TreeSideEffectStep<?>)
      return TREE;
    if (step instanceof FoldStep<?, ?> || step instanceof GroupCountStep<?, ?> || step instanceof FilteringBarrier<?>)
      return CONTENT;
    return VALUE;
  }

  /** The step whose partial results a {@code group()} keeps for each key, the one {@link Grouping} looks for, or null. */
  static Step<?, ?> firstBarrier(final Traversal.Admin<?, ?> values) {
    for (final Step<?, ?> step : values.getSteps())
      if (step instanceof Barrier<?> && !(step instanceof LocalBarrier<?>))
        return step;
    return null;
  }

  static long sizeOf(final Object value) {
    if (value instanceof BulkSet<?> bulkSet)
      return ArcadeHeapSideEffects.bulkOf(bulkSet);
    if (value instanceof Collection<?> collection)
      return collection.size();
    return value instanceof Map<?, ?> map ? map.size() : 0L;
  }

  /** Refuses one collection of {@code elements} elements that is past the limits. Below a few thousands it costs a comparison. */
  static void checkSize(final CommandContext context, final String operation, final long elements) {
    ExpressionHeapLimit.checkElements(context, operation, elements);
  }
}
