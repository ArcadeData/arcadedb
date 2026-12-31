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
import org.apache.tinkerpop.gremlin.process.traversal.Traversal;
import org.apache.tinkerpop.gremlin.process.traversal.Traverser;
import org.apache.tinkerpop.gremlin.process.traversal.step.util.AbstractStep;
import org.apache.tinkerpop.gremlin.process.traversal.step.util.ExpandableStepIterator;
import org.apache.tinkerpop.gremlin.process.traversal.traverser.util.TraverserSet;
import org.apache.tinkerpop.gremlin.structure.util.StringFactory;

import java.util.NoSuchElementException;

/**
 * Counts the traversers that wait to be read by the traversal it starts: the ones a {@code union()} or a {@code choose()} gives to a
 * branch that reads them all before it answers, and the ones a {@code repeat()} sends round again, which are all the traversers of one
 * pass. They are queued on the first step of that traversal, so this step goes ahead of it and lets them through.
 * <p>
 * A queue of a few traversers is not counted, so a loop that follows one path at a time pays a comparison.
 * <p>
 * Placed by {@link ArcadeHeapLimitStrategy}.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
final class ArcadeHeapQueueStep<S> extends AbstractStep<S, S> {
  private static final int UNCOUNTED = 64;

  private final String   operation;
  private       Queue<S> queue;

  /** The traversers waiting. What is charged is the most that waited since the queue was last empty. */
  private static final class Queue<S> extends TraverserSet<S> {
    private final transient ArcadeHeapQueueStep<S> step;
    private transient       Account                account;
    private                 int                    counted = UNCOUNTED;

    private Queue(final ArcadeHeapQueueStep<S> step) {
      this.step = step;
    }

    @Override
    public boolean add(final Traverser.Admin<S> traverser) {
      final boolean added = super.add(traverser);
      if (added && size() > counted) {
        if (account == null) {
          final ArcadeHeapSideEffects heap = ArcadeHeapSideEffects.of(step.getTraversal());
          if (heap == null)
            return true;
          account = heap.account(step.operation);
          account.startFrom(UNCOUNTED);
        }
        counted++;
        account.addTraverser(traverser);
      }
      return added;
    }

    private void releaseWhenEmpty() {
      if (counted > UNCOUNTED && isEmpty()) {
        counted = UNCOUNTED;
        account.startFrom(UNCOUNTED);
      }
    }

    @Override
    public void clear() {
      super.clear();
      releaseWhenEmpty();
    }
  }

  ArcadeHeapQueueStep(final Traversal.Admin<?, ?> traversal, final String operation) {
    super(traversal);
    this.operation = operation;
    newQueue();
  }

  private void newQueue() {
    queue = new Queue<>(this);
    starts = new ExpandableStepIterator<>(this, queue);
  }

  @Override
  protected Traverser.Admin<S> processNextStart() throws NoSuchElementException {
    queue.releaseWhenEmpty();
    return starts.next();
  }

  @Override
  public ArcadeHeapQueueStep<S> clone() {
    final ArcadeHeapQueueStep<S> clone = (ArcadeHeapQueueStep<S>) super.clone();
    clone.newQueue();
    return clone;
  }

  @Override
  public String toString() {
    return StringFactory.stepString(this, operation);
  }
}
