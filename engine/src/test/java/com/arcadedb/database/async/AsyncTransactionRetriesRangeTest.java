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
package com.arcadedb.database.async;

import com.arcadedb.TestHelper;
import com.arcadedb.exception.ConcurrentModificationException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@code async().transaction(block, retries)} runs the block at least once for every value of {@code retries}. A negative
 * value and {@code Integer.MAX_VALUE} ({@code retries + 1} wrapped) made the retry loop run zero times: the block was dropped,
 * and neither callback was called.
 */
class AsyncTransactionRetriesRangeTest extends TestHelper {

  @ParameterizedTest
  @ValueSource(ints = { -1, Integer.MIN_VALUE, Integer.MAX_VALUE })
  void blockRunsOnceAndCommits(final int retries) {
    assertRunsOnceAndCommits(retries);
  }

  @Test
  void integerMaxValueRetriesKeepsRetryingAConflict() {
    database.getSchema().createDocumentType("T");

    final AtomicInteger runs = new AtomicInteger();
    final AtomicInteger ok = new AtomicInteger();
    final AtomicInteger errors = new AtomicInteger();

    database.async().transaction(() -> {
      if (runs.incrementAndGet() < 3)
        throw new ConcurrentModificationException("conflicting");
      database.newDocument("T").set("x", 1).save();
    }, Integer.MAX_VALUE, ok::incrementAndGet, e -> errors.incrementAndGet());
    database.async().waitCompletion();

    assertThat(runs.get()).isEqualTo(3);
    assertThat(ok.get()).isEqualTo(1);
    assertThat(errors.get()).isZero();
    assertThat(database.countType("T", true)).isEqualTo(1);
  }

  @Test
  void aNegativeNumberOfRetriesIsASingleAttempt() {
    final AtomicInteger runs = new AtomicInteger();
    final AtomicInteger errors = new AtomicInteger();

    database.async().transaction(() -> {
      runs.incrementAndGet();
      throw new ConcurrentModificationException("always conflicting");
    }, -5, null, e -> errors.incrementAndGet());
    database.async().waitCompletion();

    assertThat(runs.get()).isEqualTo(1);
    assertThat(errors.get()).isEqualTo(1);
  }

  private void assertRunsOnceAndCommits(final int retries) {
    database.getSchema().createDocumentType("T");

    final AtomicInteger runs = new AtomicInteger();
    final AtomicInteger ok = new AtomicInteger();
    final AtomicInteger errors = new AtomicInteger();

    database.async().transaction(() -> {
      runs.incrementAndGet();
      database.newDocument("T").set("x", 1).save();
    }, retries, ok::incrementAndGet, e -> errors.incrementAndGet());
    database.async().waitCompletion();

    assertThat(runs.get()).isEqualTo(1);
    assertThat(ok.get()).isEqualTo(1);
    assertThat(errors.get()).isZero();
    assertThat(database.countType("T", true)).isEqualTo(1);
  }
}
