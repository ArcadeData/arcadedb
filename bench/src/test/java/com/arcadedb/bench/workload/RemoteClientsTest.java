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
package com.arcadedb.bench.workload;

import com.arcadedb.exception.NeedRetryException;
import com.arcadedb.exception.TransactionException;
import org.junit.jupiter.api.Test;

import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class RemoteClientsTest {
  private static final String REFUSAL = "Cannot drop the index 'Doc[body]' because the index 'Doc[body]' is being compacted. Nothing was "
      + "changed: retry the statement once the compaction is over";

  /** The nightly run of 2026-12-31: the server reported the refusal inside a TransactionException (issue #16384). */
  @Test
  void aDropRefusedByACompactionIsRunAgain() {
    final AtomicInteger runs = new AtomicInteger();
    RemoteClients.retryWhileRefused(() -> {
      if (runs.incrementAndGet() == 1)
        throw new NeedRetryException(REFUSAL);
      if (runs.get() == 2)
        throw new TransactionException("Transaction block committed part of its work before failing with NeedRetryException (" + REFUSAL + ")");
    }, 60_000, 1);
    assertThat(runs.get()).isEqualTo(3);
  }

  @Test
  void anotherFailureIsNotRunAgain() {
    final AtomicInteger runs = new AtomicInteger();
    assertThatThrownBy(() -> RemoteClients.retryWhileRefused(() -> {
      runs.incrementAndGet();
      throw new NeedRetryException("Error on page");
    }, 60_000, 1)).isInstanceOf(NeedRetryException.class).hasMessage("Error on page");
    assertThat(runs.get()).isEqualTo(1);
  }

  @Test
  void theLastRefusalIsReportedWhenTheTimeIsOver() {
    final AtomicInteger runs = new AtomicInteger();
    assertThatThrownBy(() -> RemoteClients.retryWhileRefused(() -> {
      runs.incrementAndGet();
      throw new NeedRetryException(REFUSAL);
    }, 0, 1)).hasMessage(REFUSAL);
    assertThat(runs.get()).isEqualTo(1);
  }
}
