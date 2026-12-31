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
package com.arcadedb.engine;

import com.arcadedb.TestHelper;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.exception.TransactionException;

import org.junit.jupiter.api.Test;

import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A commit made by the thread that keeps the publications off is refused before it takes a lock, so it never stands in the way of the
 * commits of the other threads.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class PublicationOfTheHoldingThreadTest extends TestHelper {
  @Test
  void aCommitInsideTheHoldIsRefusedAndTheOthersGoOn() throws Exception {
    database.getSchema().createDocumentType("L");
    // The first use of a property name publishes the dictionary in a commit of its own, under the lock of the dictionary
    database.transaction(() -> database.newDocument("L").set("x", 0).save());
    final PageManager pageManager = ((DatabaseInternal) database).getPageManager();
    final FutureTask<Void> other = new FutureTask<>(() -> {
      database.transaction(() -> database.newDocument("L").set("x", 1).save());
      return null;
    });

    final FutureTask<Void> holder = new FutureTask<>(() -> pageManager.callWithPublicationsHeld(TimeUnit.MINUTES.toNanos(1), () -> {
      assertThat(pageManager.isHoldingPublications()).isTrue();
      final Thread committer = start("other-committer", other);
      // Parked in its commit, with every lock of the commit taken, until this hold is over
      while (committer.getState() != Thread.State.TIMED_WAITING)
        Thread.sleep(1);
      assertThatThrownBy(() -> database.transaction(() -> database.newDocument("L").set("x", 2).save(), false, 1))
          .isInstanceOf(TransactionException.class).hasMessageContaining("cannot be committed from inside a read");
      // Nothing written yet, but a callback of the commit would
      assertThatThrownBy(() -> database.transaction(() -> ((DatabaseInternal) database).getTransaction()
          .addBeforeCommitCallbackIfAbsent("test", () -> database.newDocument("L").set("x", 3).save()), false, 1))
          .isInstanceOf(TransactionException.class).hasMessageContaining("cannot be committed from inside a read");
      // Nothing to publish: nothing to refuse
      database.transaction(() -> database.countType("L", false), false, 1);
      return null;
    }));
    start("publication-holder", holder);

    holder.get(2, TimeUnit.MINUTES);
    other.get(2, TimeUnit.MINUTES);
    assertThat(pageManager.isHoldingPublications()).isFalse();
    assertThat(database.countType("L", false)).isEqualTo(2);
  }

  private static Thread start(final String name, final Runnable task) {
    final Thread thread = new Thread(task, name);
    thread.setDaemon(true);
    thread.start();
    return thread;
  }
}
