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

import com.arcadedb.query.sql.executor.WorkGuard;
import org.apache.tinkerpop.gremlin.process.traversal.Traversal;
import org.apache.tinkerpop.gremlin.process.traversal.Traverser;
import org.apache.tinkerpop.gremlin.process.traversal.step.util.AbstractStep;
import org.apache.tinkerpop.gremlin.structure.util.StringFactory;

import java.util.NoSuchElementException;

/**
 * The last step before the end of the body of a {@code repeat()}: every traverser that goes round the loop passes it, and it fails
 * the traversal when the statement it runs for was terminated or has run past its time limit. {@link ArcadeLoopGuardStrategy} adds it.
 * <p>
 * Pass-through: the traverser is handed on as it came, and a traversal that is not stopped answers what it did without the step.
 * <p>
 * The statement is looked up once, when the first traverser arrives, on the thread that runs the loop: what a pass pays is the read of
 * one flag, and the clock only when a time limit is set.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
final class ArcadeLoopGuardStep<S> extends AbstractStep<S, S> {
  private static final String WHAT = "the gremlin traversal";

  private final long deadline;
  private       WorkGuard guard;

  /**
   * @param deadline when the traversal runs out of time, in epoch milliseconds, or {@link Long#MAX_VALUE} when it has no time limit
   */
  ArcadeLoopGuardStep(final Traversal.Admin<?, ?> traversal, final long deadline) {
    super(traversal);
    this.deadline = deadline;
  }

  @Override
  protected Traverser.Admin<S> processNextStart() throws NoSuchElementException {
    final Traverser.Admin<S> traverser = starts.next();
    WorkGuard current = guard;
    if (current == null)
      guard = current = WorkGuard.forDeadline(WHAT, deadline);
    current.check();
    return traverser;
  }

  @Override
  public ArcadeLoopGuardStep<S> clone() {
    final ArcadeLoopGuardStep<S> clone = (ArcadeLoopGuardStep<S>) super.clone();
    // THE CLONE RUNS FOR ITS OWN STATEMENT, ON ITS OWN THREAD: IT LOOKS THEM UP AGAIN
    clone.guard = null;
    return clone;
  }

  @Override
  public int hashCode() {
    return super.hashCode() ^ Long.hashCode(deadline);
  }

  @Override
  public String toString() {
    return StringFactory.stepString(this);
  }
}
