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
import com.arcadedb.database.DatabaseInternal;

import org.junit.jupiter.api.Test;

import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The hold of the publications is reentrant: the thread that has it can publish, and the reads that count on the hold can tell from the
 * sequence.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class PublicationOfTheHoldingThreadTest extends TestHelper {
  @Test
  void theThreadThatHoldsThePublicationsOffCanCommit() throws Exception {
    database.getSchema().createDocumentType("L");
    final PageManager pageManager = ((DatabaseInternal) database).getPageManager();

    final FutureTask<Boolean> task = new FutureTask<>(() -> pageManager.callWithPublicationsHeld(TimeUnit.MINUTES.toNanos(1), () -> {
      final long before = pageManager.getPublicationSequence();
      database.transaction(() -> database.newDocument("L").set("x", 1).save());
      return pageManager.getPublicationSequence() != before;
    }));
    final Thread thread = new Thread(task, "publication-holder");
    thread.setDaemon(true);
    thread.start();

    assertThat(task.get(2, TimeUnit.MINUTES)).isTrue();
    // The hold is released: another thread commits
    database.transaction(() -> database.newDocument("L").set("x", 2).save());
    assertThat(database.countType("L", false)).isEqualTo(2);
  }
}
