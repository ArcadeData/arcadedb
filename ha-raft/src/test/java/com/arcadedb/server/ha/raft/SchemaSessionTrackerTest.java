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
package com.arcadedb.server.ha.raft;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The bookkeeping of the schema sessions in flight that a DDL statement waits for (issue #14576).
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class SchemaSessionTrackerTest {

  @Test
  void ticketsAreIssuedInOrderAndSettleInAnyOrder() {
    final SchemaSessionTracker tracker = new SchemaSessionTracker();
    assertThat(tracker.horizon()).isZero();
    assertThat(tracker.inFlight()).isZero();

    final long first = tracker.begin();
    final long second = tracker.begin();
    final long third = tracker.begin();
    assertThat(second).isGreaterThan(first);
    assertThat(third).isGreaterThan(second);
    assertThat(tracker.horizon()).isEqualTo(third);
    assertThat(tracker.inFlight()).isEqualTo(3);

    tracker.end(second, true);
    assertThat(tracker.inFlight()).isEqualTo(2);
    assertThat(tracker.awaitSettled(first - 1, 0)).as("nothing up to a horizon before the first ticket is in flight").isTrue();
    assertThat(tracker.awaitSettled(second, 0)).as("the first ticket is still in flight").isFalse();

    tracker.end(first, true);
    assertThat(tracker.awaitSettled(second, 0)).as("every ticket up to the second has settled").isTrue();
    assertThat(tracker.awaitSettled(third, 0)).isFalse();

    tracker.end(third, true);
    assertThat(tracker.inFlight()).isZero();
    assertThat(tracker.awaitSettled(Long.MAX_VALUE, 0)).isTrue();
  }

  @Test
  void growsPastItsInitialCapacity() {
    final SchemaSessionTracker tracker = new SchemaSessionTracker();
    final long[] tickets = new long[10];
    for (int i = 0; i < tickets.length; i++)
      tickets[i] = tracker.begin();
    assertThat(tracker.inFlight()).isEqualTo(10);

    for (int i = tickets.length - 1; i >= 0; i--)
      tracker.end(tickets[i], true);
    assertThat(tracker.inFlight()).isZero();
  }

  @Test
  void onlyASessionThatDidNotPublishIsCountedAsEndedUnpublished() {
    final SchemaSessionTracker tracker = new SchemaSessionTracker();
    final long before = tracker.endedUnpublished();

    tracker.end(tracker.begin(), true);
    assertThat(tracker.endedUnpublished()).isEqualTo(before);

    tracker.end(tracker.begin(), false);
    assertThat(tracker.endedUnpublished()).isEqualTo(before + 1);
  }

  /** The waiter is woken by the session it waits for, and a session that began after its horizon does not hold it. */
  @Test
  @Timeout(60)
  void aWaiterIsSignalledByTheSessionsUpToItsHorizonAndNotHeldByLaterOnes() throws Exception {
    final SchemaSessionTracker tracker = new SchemaSessionTracker();
    final long first = tracker.begin();
    final long horizon = tracker.horizon();
    final long later = tracker.begin();

    final CountDownLatch waiting = new CountDownLatch(1);
    final CompletableFuture<Boolean> settled = CompletableFuture.supplyAsync(() -> {
      waiting.countDown();
      return tracker.awaitSettled(horizon, 60_000L);
    });
    assertThat(waiting.await(30, TimeUnit.SECONDS)).isTrue();
    // Not a latency bound: a stall can only make this more true
    assertThatThrownBy(() -> settled.get(300, TimeUnit.MILLISECONDS)).isInstanceOf(TimeoutException.class);

    tracker.end(first, true);
    assertThat(settled.get(30, TimeUnit.SECONDS)).as("settled although a later session is still in flight").isTrue();
    assertThat(tracker.inFlight()).isEqualTo(1);
    tracker.end(later, true);
  }

  @Test
  void aWaitThatTimesOutSaysSo() {
    final SchemaSessionTracker tracker = new SchemaSessionTracker();
    final long ticket = tracker.begin();

    assertThat(tracker.awaitSettled(ticket, 20)).isFalse();
    tracker.end(ticket, true);
  }

  @Test
  void anInterruptedWaitSaysSoAndKeepsTheInterrupt() {
    final SchemaSessionTracker tracker = new SchemaSessionTracker();
    final long ticket = tracker.begin();

    Thread.currentThread().interrupt();
    try {
      assertThat(tracker.awaitSettled(ticket, 60_000L)).isFalse();
      assertThat(Thread.currentThread().isInterrupted()).isTrue();
    } finally {
      Thread.interrupted();
      tracker.end(ticket, true);
    }
  }

  /** Issue #15257: a publication left with an unknown outcome is waited for until it settles, whatever ticket it came from. */
  @Test
  @Timeout(60)
  void anUnsettledPublicationIsWaitedForUntilItSettles() throws Exception {
    final SchemaSessionTracker tracker = new SchemaSessionTracker();
    final Object publication = new Object();
    assertThat(tracker.unsettledPublications()).isZero();
    assertThat(tracker.awaitPublicationsSettled(0)).as("nothing to wait for").isTrue();

    tracker.leaveUnsettled(publication);
    assertThat(tracker.unsettledPublications()).isEqualTo(1);
    assertThat(tracker.unsettledPublicationList()).containsExactly(publication);
    assertThat(tracker.awaitPublicationsSettled(20)).as("a wait that times out says so").isFalse();

    final CountDownLatch waiting = new CountDownLatch(1);
    final CompletableFuture<Boolean> settled = CompletableFuture.supplyAsync(() -> {
      waiting.countDown();
      return tracker.awaitPublicationsSettled(60_000L);
    });
    assertThat(waiting.await(30, TimeUnit.SECONDS)).isTrue();
    // Not a latency bound: a stall can only make this more true
    assertThatThrownBy(() -> settled.get(300, TimeUnit.MILLISECONDS)).isInstanceOf(TimeoutException.class);

    assertThat(tracker.settle(new Object())).as("only the recorded publication settles").isFalse();
    assertThat(tracker.settle(publication)).isTrue();
    assertThat(settled.get(30, TimeUnit.SECONDS)).isTrue();
    assertThat(tracker.unsettledPublications()).isZero();
    assertThat(tracker.settle(publication)).as("settled once").isFalse();
  }

  @Test
  void anInterruptedWaitForAPublicationSaysSoAndKeepsTheInterrupt() {
    final SchemaSessionTracker tracker = new SchemaSessionTracker();
    final Object publication = new Object();
    tracker.leaveUnsettled(publication);

    Thread.currentThread().interrupt();
    try {
      assertThat(tracker.awaitPublicationsSettled(60_000L)).isFalse();
      assertThat(Thread.currentThread().isInterrupted()).isTrue();
    } finally {
      Thread.interrupted();
      tracker.settle(publication);
    }
  }
}
