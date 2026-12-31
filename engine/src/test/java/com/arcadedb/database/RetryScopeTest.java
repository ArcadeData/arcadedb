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
package com.arcadedb.database;

import com.arcadedb.TestHelper;
import com.arcadedb.exception.ArcadeDBException;
import com.arcadedb.exception.ConcurrentModificationException;
import com.arcadedb.exception.NeedRetryException;
import com.arcadedb.exception.TransactionException;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The state of a retried {@code transaction()} call survives the rollback between its attempts and ends with the call
 * (issue #9322).
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class RetryScopeTest extends TestHelper {

  private RetryScope scope() {
    return DatabaseContext.INSTANCE.getContext(database.getDatabasePath()).getRetryScope();
  }

  @Test
  void slotsSurviveTheAttemptsAndAreRealignedOnEachRetry() {
    final AtomicInteger attempts = new AtomicInteger();
    final AtomicInteger created = new AtomicInteger();
    final List<Integer> seen = new ArrayList<>();

    database.transaction(() -> {
      final RetryScope scope = scope();
      final int first = scope.nextSlot("k", created::incrementAndGet);
      final int second = scope.nextSlot("k", created::incrementAndGet);
      seen.add(first);
      seen.add(second);
      if (attempts.incrementAndGet() < 3)
        throw new ConcurrentModificationException("retry");
    }, false, 3);

    assertThat(attempts.get()).isEqualTo(3);
    assertThat(created.get()).as("each position is created once, by the first attempt").isEqualTo(2);
    assertThat(seen).containsExactly(1, 2, 1, 2, 1, 2);
  }

  @Test
  void nestedJoinedCallsShareTheOwnersScopeAndTheScopeEndsWithTheOwner() {
    database.transaction(() -> {
      final RetryScope outer = scope();
      database.transaction(() -> assertThat(scope()).isSameAs(outer));
      assertThat(scope()).as("an inner call does not end the owner's scope").isSameAs(outer);
    });
    assertThat(scope()).as("no transaction call is running").isNull();

    final AtomicInteger created = new AtomicInteger();
    database.transaction(() -> scope().nextSlot("k", created::incrementAndGet));
    database.transaction(() -> scope().nextSlot("k", created::incrementAndGet));
    assertThat(created.get()).as("a later call starts with a fresh scope").isEqualTo(2);
  }

  @Test
  void theScopeEndsWhenTheOwnerGivesUp() {
    assertThatThrownBy(() -> database.transaction(() -> {
      scope().nextSlot("k", Object::new);
      throw new ConcurrentModificationException("always");
    }, false, 2)).isInstanceOf(ConcurrentModificationException.class);
    assertThat(scope()).isNull();
  }

  @Test
  void aSlotIsNotInheritedByADifferentKey() {
    final AtomicInteger attempts = new AtomicInteger();
    final List<Integer> seen = new ArrayList<>();
    final AtomicInteger created = new AtomicInteger();

    database.transaction(() -> {
      // The second attempt reaches position 0 with another statement: it must not receive the first one's slot
      final String key = attempts.incrementAndGet() == 1 ? "INCR a" : "GETDEL a";
      seen.add(scope().nextSlot(key, created::incrementAndGet));
      if (attempts.get() < 2)
        throw new ConcurrentModificationException("retry");
    }, false, 2);

    assertThat(seen).containsExactly(1, 2);
  }

  @Test
  void aNestedCallThatRetriesReusesItsOwnSlotsAndLeavesTheOwnersAlone() {
    final AtomicInteger innerAttempts = new AtomicInteger();
    final AtomicInteger created = new AtomicInteger();
    final List<Integer> seen = new ArrayList<>();

    database.transaction(() -> {
      seen.add(scope().nextSlot("outer", created::incrementAndGet));
      // A nested, non-joining call that retries on its own
      database.transaction(() -> {
        seen.add(scope().nextSlot("inner", created::incrementAndGet));
        if (innerAttempts.incrementAndGet() < 2)
          throw new ConcurrentModificationException("inner retry");
      }, false, 2);
    }, false, 1);

    assertThat(seen).as("the inner retry meets the slot its first attempt filled").containsExactly(1, 2, 2);
  }

  @Test
  void aThreadThatNeverTouchedTheDatabaseStillGetsTheScope() throws Exception {
    final AtomicInteger attempts = new AtomicInteger();
    final AtomicInteger created = new AtomicInteger();
    final List<Integer> seen = new ArrayList<>();
    final Throwable[] failure = new Throwable[1];

    final Thread thread = new Thread(() -> {
      try {
        database.transaction(() -> {
          seen.add(scope().nextSlot("k", created::incrementAndGet));
          if (attempts.incrementAndGet() < 2)
            throw new ConcurrentModificationException("retry");
        }, false, 2);
      } catch (final Throwable t) {
        failure[0] = t;
      }
    });
    thread.start();
    thread.join();

    assertThat(failure[0]).isNull();
    assertThat(seen).as("the retry on a fresh thread meets the slot of its first attempt").containsExactly(1, 1);
  }

  @Test
  void aDivergedRetryGetsFreshSlotsFromTheFirstMismatchOnAndANullKeyIsAccepted() {
    final AtomicInteger attempts = new AtomicInteger();
    final AtomicInteger created = new AtomicInteger();
    final List<Integer> seen = new ArrayList<>();

    database.transaction(() -> {
      final int attempt = attempts.incrementAndGet();
      seen.add(scope().nextSlot("a", created::incrementAndGet));
      // the retry takes another statement at position 1, then comes back to "c" at position 2
      seen.add(scope().nextSlot(attempt == 1 ? "b" : "x", created::incrementAndGet));
      seen.add(scope().nextSlot(null, created::incrementAndGet));
      if (attempt < 2)
        throw new ConcurrentModificationException("retry");
    }, false, 2);

    // a: reused (1). position 1: key changed, so a fresh slot (4), never the slot of "b" (2). Position 2 comes after the
    // divergence: fresh (5) even though its key (null) matches what the first attempt used
    assertThat(seen).containsExactly(1, 2, 3, 1, 4, 5);
  }

  @Test
  void aThrowAfterAJoinedInnerCallRealignsTheCursorOnTheOuterRetry() {
    final AtomicInteger attempts = new AtomicInteger();
    final AtomicInteger created = new AtomicInteger();
    final List<Integer> seen = new ArrayList<>();

    database.transaction(() -> {
      seen.add(scope().nextSlot("outer", created::incrementAndGet));
      database.transaction(() -> seen.add(scope().nextSlot("inner", created::incrementAndGet)));
      if (attempts.incrementAndGet() < 2)
        throw new ConcurrentModificationException("outer retry after the inner call");
    }, false, 2);

    assertThat(seen).containsExactly(1, 2, 1, 2);
  }

  /*
   * Issue #13437: a refusal of commits that never left this node ({@link RefusedBeforePublishingException}) stays retryable through
   * the retry loops, unless the block also committed something before the refused commits started.
   */
  private void createDocType() {
    if (!database.getSchema().existsType("Doc"))
      database.getSchema().createDocumentType("Doc");
  }

  // Regression: #13437
  @Test
  void aBlockWhoseCommitsAllFollowTheWatermarkGetsTheRefusalAsItIs() {
    createDocType();
    final AtomicInteger attempts = new AtomicInteger();
    final AtomicReference<RefusedBeforePublishingException> raised = new AtomicReference<>();

    assertThatThrownBy(() -> database.transaction(() -> {
      attempts.incrementAndGet();
      final RefusedBeforePublishingException.Watermark watermark = watermark();
      database.newDocument("Doc").set("n", 1).save();
      database.commit();
      raised.set(refused(watermark));
      throw raised.get();
    })).isSameAs(raised.get()).isInstanceOf(NeedRetryException.class);

    assertThat(attempts.get()).as("never replayed on this node, which discards the commit").isEqualTo(1);
  }

  // Regression: #13437
  @Test
  void aBlockThatCommittedBeforeTheWatermarkIsStillNotReplayable() {
    createDocType();
    assertThatThrownBy(() -> database.transaction(() -> {
      database.newDocument("Doc").set("n", 1).save();
      // Published before the refused commits started: a replay would apply it twice
      database.commit();
      database.begin();
      final RefusedBeforePublishingException.Watermark watermark = watermark();
      database.newDocument("Doc").set("n", 2).save();
      database.commit();
      throw refused(watermark);
    })).isInstanceOf(TransactionException.class)
        .satisfies(e -> assertThat(e.getSuppressed()).singleElement().isInstanceOf(RefusedBeforePublishingException.class));
  }

  // Regression: #13437
  @Test
  void theDecisionIsTheWatermarkOfTheBlocksOwnTransaction() throws Exception {
    createDocType();
    database.begin();
    try {
      final TransactionContext tx = ((DatabaseInternal) database).getTransaction();
      final long before = tx.getCommitCount();
      final RefusedBeforePublishingException.Watermark watermark = watermark();
      final RefusedBeforePublishingException refusal = refused(watermark);

      assertThat(TransactionContext.notReplayable(refusal, "Block", tx, before)).isSameAs(refusal);
      assertThat(TransactionContext.notReplayable(refusal, "Block", tx, before - 1)).as("a commit before the watermark")
          .isInstanceOf(TransactionException.class);
      assertThat(TransactionContext.notReplayable(refusal, "Block", new TransactionContext((DatabaseInternal) database), 0L))
          .as("a transaction stacked after the watermark").isSameAs(refusal);
      assertThat(TransactionContext.notReplayable(new NeedRetryException("plain"), "Block", tx, before))
          .as("any other refusal is not replayable, as before").isInstanceOf(TransactionException.class);

      // The watermark describes the thread it was taken on: another thread's commits have nothing to do with it
      final AtomicReference<ArcadeDBException> onAnotherThread = new AtomicReference<>();
      final Thread other = new Thread(() -> onAnotherThread.set(TransactionContext.notReplayable(refusal, "Block", tx, before)));
      other.start();
      other.join();
      assertThat(onAnotherThread.get()).isInstanceOf(TransactionException.class);
    } finally {
      database.rollback();
    }
  }

  // Regression: #13437
  @Test
  void itIsNeverRetriedOnThisNode() {
    createDocType();
    final RefusedBeforePublishingException refusal = refused(watermark());
    assertThat(refusal.isRetryableOnThisNode()).isFalse();
    assertThat(refusal.getCause()).isInstanceOf(NeedRetryException.class);
  }

  private RefusedBeforePublishingException.Watermark watermark() {
    return RefusedBeforePublishingException.Watermark.ofCurrentThread(((DatabaseInternal) database).getDatabasePath());
  }

  private static RefusedBeforePublishingException refused(final RefusedBeforePublishingException.Watermark watermark) {
    return new RefusedBeforePublishingException(new NeedRetryException("Refused before anything was published"), watermark);
  }
}
