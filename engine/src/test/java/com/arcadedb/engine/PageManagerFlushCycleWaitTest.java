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
import org.junit.jupiter.api.Test;

import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #14339: the wait for the flush cycle in progress, which a compaction that gives up asks before it rolls the page count of its file
 * back.
 */
class PageManagerFlushCycleWaitTest extends TestHelper {

  /**
   * The flush thread looks idle while it waits on the queue, and it still looks so right after the poll handed it a batch: that batch
   * is in neither the queue nor the batch in progress, so no detach reaches it, and it is written without being counted as pending. Only
   * the end of the cycle proves that it is on disk, so the wait asks for it however idle the thread looks. The moment between the poll
   * and the publication of its batch cannot be held from a test (there is no seam there): the wait reads nothing that could tell that
   * moment from a real idle wait, and this test pins that it reads nothing of the kind.
   */
  @Test
  void anIdleFlushThreadStillEndsItsCycleBeforeTheWaitReturns() throws Exception {
    final PageManagerFlushThread thread = PageManager.INSTANCE.getFlushThread();
    for (int i = 0; i < 3; i++) {
      final long before = thread.getFlushCycles();
      assertThat(thread.waitForTheCycleInProgressUntil(System.currentTimeMillis() + TimeUnit.MINUTES.toMillis(1))).isTrue();
      assertThat(thread.getFlushCycles()).as("a flush cycle ended during the wait").isGreaterThan(before);
    }
  }
}
