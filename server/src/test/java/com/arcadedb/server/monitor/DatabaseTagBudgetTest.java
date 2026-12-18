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
package com.arcadedb.server.monitor;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

class DatabaseTagBudgetTest {

  @Test
  void admitsTheFirstNamesAndRefusesTheRest() {
    final DatabaseTagBudget budget = new DatabaseTagBudget(3);

    assertThat(budget.admit("a")).isTrue();
    assertThat(budget.admit("b")).isTrue();
    assertThat(budget.admit("c")).isTrue();
    assertThat(budget.admit("d")).as("a fourth name does not fit").isFalse();
    assertThat(budget.size()).isEqualTo(3);
  }

  @Test
  void aNameThatWasAdmittedStaysAdmittedAndARefusedOneStaysRefused() {
    final DatabaseTagBudget budget = new DatabaseTagBudget(2);
    budget.admit("a");
    budget.admit("b");

    for (int i = 0; i < 3; i++) {
      assertThat(budget.admit("a")).isTrue();
      assertThat(budget.admit("b")).isTrue();
      assertThat(budget.admit("c")).isFalse();
    }
    assertThat(budget.size()).isEqualTo(2);
  }

  @Test
  void resetForgetsEveryName() {
    final DatabaseTagBudget budget = new DatabaseTagBudget(1);
    budget.admit("a");
    assertThat(budget.admit("b")).isFalse();

    budget.reset();

    assertThat(budget.size()).isZero();
    assertThat(budget.admit("b")).isTrue();
  }

  @Test
  void concurrentFirstUsesNeverAdmitMoreThanTheBudget() throws Exception {
    final int max = 100;
    final int threads = 8;
    final DatabaseTagBudget budget = new DatabaseTagBudget(max);
    final AtomicInteger admitted = new AtomicInteger();
    final CountDownLatch start = new CountDownLatch(1);
    final ExecutorService pool = Executors.newFixedThreadPool(threads);
    try {
      final List<Future<?>> futures = new ArrayList<>();
      for (int t = 0; t < threads; t++)
        futures.add(pool.submit(() -> {
          start.await();
          // every thread asks for the same 1,000 names, so the names compete for the same last slots
          for (int i = 0; i < 1_000; i++)
            if (budget.admit("db" + i))
              admitted.incrementAndGet();
          return null;
        }));
      start.countDown();
      for (final Future<?> future : futures)
        future.get();
    } finally {
      pool.shutdownNow();
    }

    assertThat(budget.size()).isEqualTo(max);
    // each of the admitted names was answered true to every thread that asked it, the others to none
    assertThat(admitted.get()).isEqualTo(max * threads);
  }
}
