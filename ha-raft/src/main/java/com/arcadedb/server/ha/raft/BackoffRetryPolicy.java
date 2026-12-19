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

import org.apache.ratis.retry.RetryPolicy;
import org.apache.ratis.util.TimeDuration;

import java.util.concurrent.TimeUnit;

/**
 * A Ratis client retry policy with a limited number of attempts, whose sleep doubles from {@code firstSleepMs} up to
 * {@code maxSleepMs} (issue #15733). Ratis ships only fixed sleeps, and one fixed sleep cannot serve both failures a write
 * meets: a leadership hand-off, over within milliseconds, and an election, which takes seconds.
 * <p>
 * The sleep depends only on the attempt count of the request, so one stateless instance serves every client, and a retry
 * allocates nothing.
 */
final class BackoffRetryPolicy implements RetryPolicy {
  private final int      maxAttempts;
  /** The action after the n-th failed attempt, at index n - 1; every later attempt gets the last one. */
  private final Action[] actions;
  private final String   description;

  BackoffRetryPolicy(final int maxAttempts, final long firstSleepMs, final long maxSleepMs) {
    if (maxAttempts < 1 || firstSleepMs < 1 || maxSleepMs < firstSleepMs)
      throw new IllegalArgumentException(
          "maxAttempts=" + maxAttempts + ", firstSleepMs=" + firstSleepMs + ", maxSleepMs=" + maxSleepMs);

    int steps = 1;
    for (long sleep = firstSleepMs; sleep < maxSleepMs; sleep = nextSleep(sleep, maxSleepMs))
      steps++;

    this.maxAttempts = maxAttempts;
    this.actions = new Action[steps];
    long sleepMs = firstSleepMs;
    for (int i = 0; i < steps; i++) {
      final TimeDuration sleepTime = TimeDuration.valueOf(sleepMs, TimeUnit.MILLISECONDS);
      actions[i] = () -> sleepTime;
      sleepMs = nextSleep(sleepMs, maxSleepMs);
    }
    this.description = "BackoffRetryPolicy(maxAttempts=" + maxAttempts + ", sleepTime=" + firstSleepMs + "ms.." + maxSleepMs + "ms)";
  }

  private static long nextSleep(final long sleepMs, final long maxSleepMs) {
    return sleepMs > maxSleepMs / 2 ? maxSleepMs : sleepMs * 2;
  }

  @Override
  public Action handleAttemptFailure(final Event event) {
    final int attempt = event.getAttemptCount();
    if (attempt >= maxAttempts)
      return NO_RETRY_ACTION;
    return actions[Math.min(Math.max(attempt, 1), actions.length) - 1];
  }

  /** Ratis prints the policy in the message of a call that ran out of attempts. */
  @Override
  public String toString() {
    return description;
  }
}
