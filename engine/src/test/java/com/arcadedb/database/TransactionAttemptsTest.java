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

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.TestHelper;
import com.arcadedb.exception.ConcurrentModificationException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The count of {@code transaction(block, join, n)} and of {@code arcadedb.txRetries} is the number of executions of the block in total, the
 * first one included, as the documentation of both says.
 */
class TransactionAttemptsTest extends TestHelper {
  // TX_RETRY_DELAY is a DATABASE-scope setting and TestHelper drops the database after each test, so nothing to restore
  @BeforeEach
  void noDelay() {
    database.getConfiguration().setValue(GlobalConfiguration.TX_RETRY_DELAY, 0);
  }

  private int executionsOfAConflictingBlock(final int attempts) {
    final AtomicInteger runs = new AtomicInteger();
    assertThatThrownBy(() -> database.transaction(() -> {
      runs.incrementAndGet();
      throw new ConcurrentModificationException("forced");
    }, false, attempts)).isInstanceOf(ConcurrentModificationException.class);
    return runs.get();
  }

  @Test
  void theBlockRunsAtMostTheGivenNumberOfTimesInTotal() {
    assertThat(executionsOfAConflictingBlock(1)).isEqualTo(1);
    assertThat(executionsOfAConflictingBlock(3)).isEqualTo(3);
    assertThat(executionsOfAConflictingBlock(5)).isEqualTo(5);
  }

  @Test
  void aCountBelowOneRunsTheBlockOnce() {
    assertThat(executionsOfAConflictingBlock(0)).isEqualTo(1);
    assertThat(executionsOfAConflictingBlock(-1)).isEqualTo(1);
  }

  @Test
  void theConfiguredDefaultIsTheNumberOfExecutionsToo() {
    final int configured = database.getConfiguration().getValueAsInteger(GlobalConfiguration.TX_RETRIES);
    final AtomicInteger runs = new AtomicInteger();
    assertThatThrownBy(() -> database.transaction(() -> {
      runs.incrementAndGet();
      throw new ConcurrentModificationException("forced");
    }, false)).isInstanceOf(ConcurrentModificationException.class);
    assertThat(runs.get()).isEqualTo(configured);
  }

  /**
   * The asynchronous API documents and counts retries after the first run, which is the other meaning the description of
   * {@code arcadedb.txRetries} names: the same number gives one run more there.
   */
  @Test
  void theAsynchronousExecutorCountsRetriesAfterTheFirstRun() {
    final AtomicInteger runs = new AtomicInteger();
    final AtomicInteger errors = new AtomicInteger();
    database.async().transaction(() -> {
      runs.incrementAndGet();
      throw new ConcurrentModificationException("forced");
    }, 3, null, e -> errors.incrementAndGet());
    database.async().waitCompletion();

    assertThat(runs.get()).isEqualTo(4);
    assertThat(errors.get()).isEqualTo(1);
  }
}
