/*
 * Copyright 2021-present Arcade Data Ltd (info@arcadedata.com)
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

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The shutdown hand-off of issue #12240 is bounded as a whole, not only between its attempts (review of PR #13981): the
 * shared Raft client re-issues a transfer whose RPC gets no answer up to 60 times, each waiting the request timeout plus
 * the transfer timeout, so a transport that stalls would otherwise hold {@code stop()} for minutes past the budget.
 */
class ShutdownHandOffBoundTest {

  @Test
  @Timeout(value = 60, unit = TimeUnit.SECONDS) // a hang detector: without the bound the call below never returns
  void aTransferThatNeverReturnsIsAbandonedAtTheBound() throws Exception {
    final CountDownLatch never = new CountDownLatch(1);
    final AtomicBoolean interrupted = new AtomicBoolean();
    final CountDownLatch workerDone = new CountDownLatch(1);

    final Boolean result = RaftHAServer.runHandOffWithinBound(() -> {
      try {
        never.await();
        return true;
      } catch (final InterruptedException e) {
        interrupted.set(true);
        return false;
      } finally {
        workerDone.countDown();
      }
    }, 200);

    assertThat(result).as("a transfer still running at the bound is reported as timed out").isNull();
    assertThat(workerDone.await(30, TimeUnit.SECONDS)).as("the abandoned transfer is interrupted").isTrue();
    assertThat(interrupted.get()).isTrue();
  }

  @Test
  @Timeout(value = 60, unit = TimeUnit.SECONDS)
  void aTransferThatReturnsInTimeGivesItsAnswer() {
    assertThat(RaftHAServer.runHandOffWithinBound(() -> true, 30_000)).isTrue();
    assertThat(RaftHAServer.runHandOffWithinBound(() -> false, 30_000)).isFalse();
  }

  @Test
  @Timeout(value = 60, unit = TimeUnit.SECONDS)
  void aTransferThatThrowsIsReportedAsNotHandedOff() {
    assertThat(RaftHAServer.runHandOffWithinBound(() -> {
      throw new IllegalStateException("client closed");
    }, 30_000)).isFalse();
  }
}
