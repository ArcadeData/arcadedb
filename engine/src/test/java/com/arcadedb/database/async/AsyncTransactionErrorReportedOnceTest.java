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
import org.junit.jupiter.api.Test;

import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The executor-wide {@code onError} callback is told about each failed {@code async().transaction()} once. A block
 * that failed with an exception the retry loop does not retry was reported by the transaction task and then again by
 * the worker loop the task rethrew it to.
 */
class AsyncTransactionErrorReportedOnceTest extends TestHelper {

  @Test
  void failingBlockIsReportedOnceToTheExecutorAndOnceToItsOwnCallback() {
    final AtomicInteger executorErrors = new AtomicInteger();
    final AtomicInteger taskErrors = new AtomicInteger();
    final AtomicInteger taskOk = new AtomicInteger();
    final AtomicReference<Throwable> seenByExecutor = new AtomicReference<>();
    final AtomicReference<Throwable> seenByTask = new AtomicReference<>();

    database.async().onError(e -> {
      executorErrors.incrementAndGet();
      seenByExecutor.set(e);
    });

    final IllegalStateException failure = new IllegalStateException("block failure");
    database.async().transaction(() -> {
      throw failure;
    }, 3, taskOk::incrementAndGet, e -> {
      taskErrors.incrementAndGet();
      seenByTask.set(e);
    });

    database.async().waitCompletion();

    assertThat(taskOk.get()).isZero();
    assertThat(taskErrors.get()).isEqualTo(1);
    assertThat(seenByTask.get()).isSameAs(failure);
    assertThat(executorErrors.get()).isEqualTo(1);
    assertThat(seenByExecutor.get()).isSameAs(failure);
  }

  @Test
  void executorStillGetsTheTransactionFailureWhenTheTaskCallbackThrows() {
    final AtomicInteger executorErrors = new AtomicInteger();
    final AtomicReference<Throwable> seenByExecutor = new AtomicReference<>();

    database.async().onError(e -> {
      executorErrors.incrementAndGet();
      seenByExecutor.set(e);
    });

    final IllegalStateException failure = new IllegalStateException("block failure");
    database.async().transaction(() -> {
      throw failure;
    }, 3, null, e -> {
      throw new IllegalArgumentException("callback failure");
    });

    database.async().waitCompletion();

    assertThat(executorErrors.get()).isEqualTo(1);
    assertThat(seenByExecutor.get()).isSameAs(failure);
    assertThat(failure.getSuppressed()).hasSize(1);
    assertThat(failure.getSuppressed()[0]).isInstanceOf(IllegalArgumentException.class).hasMessage("callback failure");
  }
}
