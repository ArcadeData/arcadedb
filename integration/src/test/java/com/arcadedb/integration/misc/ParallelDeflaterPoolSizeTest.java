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
package com.arcadedb.integration.misc;

import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.io.IOException;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The compression pool, and the window of chunks it keeps in flight, never exceed the available processors, whatever
 * thread count is requested.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class ParallelDeflaterPoolSizeTest {
  private static final int CHUNK_SIZE = 1024;

  @Test
  void poolAndWindowStayWithinTheAvailableProcessors() throws IOException {
    final int processors = Runtime.getRuntime().availableProcessors();

    try (final ParallelDeflater deflater = new ParallelDeflater(1, processors * 4, CHUNK_SIZE, "pool-size-check", "the test data")) {
      final ByteArrayOutputStream out = new ByteArrayOutputStream();

      long written = 0L;
      for (int i = 0; i < processors * 2; i++)
        written += deflater.submit(deflater.acquireInputBuffer(), CHUNK_SIZE, out);

      // TWO CHUNKS PER PROCESSOR FILL THE WINDOW, SO THE OLDEST ONE HAS BEEN WRITTEN BY NOW
      assertThat(written).isPositive();
      assertThat(Thread.getAllStackTraces().keySet().stream().filter(t -> t.getName().startsWith("pool-size-check-")).count())
          .isLessThanOrEqualTo(processors);

      deflater.drainAll(out);
    }
  }

  @Test
  void boundKeepsSmallerCountsAsRequested() {
    final int processors = Runtime.getRuntime().availableProcessors();

    assertThat(ParallelDeflater.boundThreads(0)).isZero();
    assertThat(ParallelDeflater.boundThreads(1)).isEqualTo(1);
    assertThat(ParallelDeflater.boundThreads(processors)).isEqualTo(processors);
    assertThat(ParallelDeflater.boundThreads(processors + 1)).isEqualTo(processors);
  }
}
