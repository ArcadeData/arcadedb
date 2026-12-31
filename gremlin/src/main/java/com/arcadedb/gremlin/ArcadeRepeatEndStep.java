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

import org.apache.tinkerpop.gremlin.process.traversal.Traversal;
import org.apache.tinkerpop.gremlin.process.traversal.Traverser;
import org.apache.tinkerpop.gremlin.process.traversal.step.branch.RepeatStep;
import org.apache.tinkerpop.gremlin.process.traversal.step.util.AbstractStep;
import org.apache.tinkerpop.gremlin.util.iterator.IteratorUtils;

import java.util.Iterator;
import java.util.NoSuchElementException;

/**
 * The end of the body of a {@code repeat()} whose {@code emit()} or {@code until()} comes first. The traversers that go round again are
 * queued ahead of the {@code repeat()} step, on the {@link ArcadeHeapQueueStep} that counts them, instead of on the step itself, which
 * reads both queues in the same way. Everything else is as in {@link RepeatStep.RepeatEndStep}.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
final class ArcadeRepeatEndStep<S> extends RepeatStep.RepeatEndStep<S> {

  ArcadeRepeatEndStep(final Traversal.Admin<?, ?> traversal) {
    super(traversal);
  }

  @Override
  @SuppressWarnings("unchecked")
  protected Iterator<Traverser.Admin<S>> standardAlgorithm() throws NoSuchElementException {
    final RepeatStep<S> repeat = (RepeatStep<S>) getTraversal().getParent();
    final AbstractStep<S, S> queue = repeat.getPreviousStep() instanceof ArcadeHeapQueueStep<?> step ?
        (AbstractStep<S, S>) step :
        repeat;
    while (true) {
      final Traverser.Admin<S> start = starts.next();
      start.incrLoops();
      if (repeat.doUntil(start, false)) {
        start.resetLoops();
        return IteratorUtils.of(start);
      }
      queue.addStart(start);
      if (repeat.doEmit(start, false)) {
        final Traverser.Admin<S> emitted = start.split();
        emitted.resetLoops();
        return IteratorUtils.of(emitted);
      }
    }
  }
}
