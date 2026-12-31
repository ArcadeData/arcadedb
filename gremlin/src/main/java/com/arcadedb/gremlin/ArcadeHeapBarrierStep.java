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
import com.arcadedb.query.sql.executor.HeapEstimator;
import org.apache.tinkerpop.gremlin.process.traversal.Step;
import org.apache.tinkerpop.gremlin.process.traversal.Traversal;
import org.apache.tinkerpop.gremlin.process.traversal.Traverser;
import org.apache.tinkerpop.gremlin.process.traversal.lambda.ValueTraversal;
import org.apache.tinkerpop.gremlin.process.traversal.step.TraversalParent;
import org.apache.tinkerpop.gremlin.process.traversal.step.map.NoOpBarrierStep;
import org.apache.tinkerpop.gremlin.process.traversal.util.TraversalProduct;
import org.apache.tinkerpop.gremlin.process.traversal.util.TraversalUtil;

import java.util.ArrayList;
import java.util.List;
import java.util.NoSuchElementException;

/**
 * A {@code barrier()} that counts the traversers it holds. It takes the place of a {@code barrier()} of the traversal, or goes ahead
 * of a step that reads all its traversers before it answers the first one ({@code order()}, {@code sample()}, {@code aggregate()},
 * the side-effect form of {@code group()}...) and keeps them in a set of its own, which cannot be counted from outside. Such a step
 * waits for the last traverser anyway, so gathering them here first changes neither the answer nor its order, and once they are handed
 * over the step holds what was counted here: equal traversers are one, as they are for that step.
 * <p>
 * Placed by {@link ArcadeHeapLimitStrategy}.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
final class ArcadeHeapBarrierStep<S> extends NoOpBarrierStep<S> implements AutoCloseable {
  // THE VALUES OF THE FIRST TRAVERSERS ARE ALL READ TO ESTIMATE THEIR SIZE, THEN ONE EVERY SO MANY
  private static final int EXACT_SAMPLES = 64;
  private static final int SAMPLE_EVERY  = 16;

  private final String                        operation;
  // WHETHER THE NEXT STEP HOLDS THE TRAVERSERS THIS ONE HANDS ON
  private final boolean                       handsOver;
  private       Account                       account;
  private       boolean                       handedOver;
  // THE PROPERTIES THE NEXT STEP READS AND KEEPS WITH EACH TRAVERSER: order().by('name'), aggregate('x').by('name')
  private       List<ValueTraversal<S, ?>>    keptValues;
  private       long                          sampledValues;
  private       long                          sampledBytes;

  ArcadeHeapBarrierStep(final Traversal.Admin<?, ?> traversal, final int maxBarrierSize, final boolean handsOver, final String operation) {
    super(traversal, maxBarrierSize);
    this.handsOver = handsOver;
    this.operation = operation;
  }

  @Override
  protected Traverser.Admin<S> processNextStart() throws NoSuchElementException {
    if (barrier.isEmpty()) {
      // THE NEXT STEP ASKS AGAIN AFTER IT WAS TOLD THERE IS NOTHING ELSE: IT HAS LET GO OF WHAT IT HELD
      if (handedOver || !handsOver)
        release();
      processAllStarts();
      handedOver = barrier.isEmpty();
    }
    return barrier.remove();
  }

  @Override
  public void processAllStarts() {
    while ((maxBarrierSize == Integer.MAX_VALUE || barrier.size() < maxBarrierSize) && starts.hasNext()) {
      final Traverser.Admin<S> traverser = starts.next();
      // WHEN THE BARRIER IS RELOADED, THE TRAVERSERS SHOULD BE AT THE NEXT STEP
      traverser.setStepId(getNextStep().getId());
      if (barrier.add(traverser))
        hold(traverser);
    }
  }

  private void hold(final Traverser.Admin<S> traverser) {
    final Account current = account();
    if (current == null)
      return;
    current.addTraverser(traverser);

    if (!keptValues().isEmpty()) {
      if (sampledValues < EXACT_SAMPLES || current.elements() % SAMPLE_EVERY == 0) {
        sampledValues++;
        for (final ValueTraversal<S, ?> value : keptValues) {
          final TraversalProduct product = TraversalUtil.produce(traverser, value);
          if (product.isProductive() && product.get() != null)
            sampledBytes += HeapEstimator.estimate(product.get());
        }
      }
      current.charge(sampledBytes / sampledValues);
    }
  }

  /** The account of what is held, or null when the traversal counts nothing. */
  Account account() {
    if (account == null) {
      final ArcadeHeapSideEffects heap = ArcadeHeapSideEffects.of(getTraversal());
      if (heap != null)
        account = heap.account(operation);
    }
    return account;
  }

  @SuppressWarnings("unchecked")
  private List<ValueTraversal<S, ?>> keptValues() {
    if (keptValues == null) {
      final List<ValueTraversal<S, ?>> values = new ArrayList<>(1);
      final Step<?, ?> holder = getNextStep();
      if (handsOver && ArcadeHeapLimitStrategy.keepsProjections(holder))
        for (final Traversal.Admin<?, ?> child : ((TraversalParent) holder).getLocalChildren())
          if (child instanceof ValueTraversal<?, ?> value)
            values.add((ValueTraversal<S, ?>) value);
      keptValues = values;
    }
    return keptValues;
  }

  private void release() {
    handedOver = false;
    if (account != null)
      account.release();
  }

  @Override
  public void reset() {
    super.reset();
    release();
  }

  @Override
  public void close() {
    release();
    ArcadeHeapLimitStep.closeWithRoot(getTraversal());
  }

  @Override
  public ArcadeHeapBarrierStep<S> clone() {
    // THE COPY IS RESET WHILE IT STILL SHARES THE FIELDS OF THIS STEP: WHAT THIS ONE CHARGED IS NOT THE COPY'S TO GIVE BACK
    final Account charged = account;
    account = null;
    try {
      final ArcadeHeapBarrierStep<S> clone = (ArcadeHeapBarrierStep<S>) super.clone();
      clone.keptValues = null;
      return clone;
    } finally {
      account = charged;
    }
  }
}
