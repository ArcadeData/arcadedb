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
package com.arcadedb.bench.workload.mixed;

import com.arcadedb.bench.workload.Scale;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class SteadyCorpusTest {

  @Test
  void aThreadRemovesNothingUntilItHoldsItsShare() {
    final SteadyCorpus corpus = new SteadyCorpus(2, 3);
    for (long first = 0; first < 300; first += 100) {
      assertThat(corpus.oldestToRemove(0)).isEqualTo(SteadyCorpus.NONE);
      corpus.committed(0, first, SteadyCorpus.NONE, 0);
    }
    assertThat(corpus.oldestToRemove(0)).isEqualTo(0L);
    assertThat(corpus.removed()).isZero();
  }

  @Test
  void eachThreadRemovesItsOwnOldestBatchFirst() {
    final SteadyCorpus corpus = new SteadyCorpus(2, 2);
    corpus.committed(0, 1_000, SteadyCorpus.NONE, 0);
    corpus.committed(1, 1_100, SteadyCorpus.NONE, 0);
    corpus.committed(0, 1_200, SteadyCorpus.NONE, 0);
    corpus.committed(1, 1_300, SteadyCorpus.NONE, 0);
    assertThat(corpus.oldestToRemove(0)).isEqualTo(1_000L);
    assertThat(corpus.oldestToRemove(1)).isEqualTo(1_100L);

    corpus.committed(0, 1_400, 1_000, 100);
    assertThat(corpus.oldestToRemove(0)).isEqualTo(1_200L);
    assertThat(corpus.oldestToRemove(1)).isEqualTo(1_100L);
    assertThat(corpus.removed()).isEqualTo(100L);
  }

  @Test
  void theCorpusStaysAtTheBasePlusTheRetainedBatches() {
    // a long run of one thread: whatever it ingests, it holds its share and no more
    final SteadyCorpus corpus = new SteadyCorpus(1, 5);
    long inserted = 0;
    for (long first = 0; first < 100_000; first += 100) {
      final long oldest = corpus.oldestToRemove(0);
      corpus.committed(0, first, oldest, oldest == SteadyCorpus.NONE ? 0 : 100);
      inserted += 100;
    }
    assertThat(inserted - corpus.removed()).isEqualTo(500L);
  }

  @Test
  void aBatchThatFailedIsNeverRemoved() {
    // the operation threw: committed() is not called, so the oldest batch is still the one to remove and the failed one is unknown
    final SteadyCorpus corpus = new SteadyCorpus(1, 1);
    corpus.committed(0, 0, SteadyCorpus.NONE, 0);
    assertThat(corpus.oldestToRemove(0)).isEqualTo(0L);
    assertThat(corpus.oldestToRemove(0)).isEqualTo(0L);
    corpus.committed(0, 200, 0, 100);
    assertThat(corpus.oldestToRemove(0)).isEqualTo(200L);
  }

  @Test
  void aRemovalCountsWhatTheServerRemovedNotTheBatch() {
    // a range delete that missed rows (#13925) leaves them in the database: the count must not claim them
    final SteadyCorpus corpus = new SteadyCorpus(1, 1);
    corpus.committed(0, 0, SteadyCorpus.NONE, 0);
    corpus.committed(0, 100, 0, 0);
    corpus.committed(0, 200, 100, 56);
    assertThat(corpus.removed()).isEqualTo(56L);
    // the batch is done with either way: the next removal is the next batch
    assertThat(corpus.oldestToRemove(0)).isEqualTo(200L);
  }

  @Test
  void forgettingDropsTheBatchesButKeepsTheCount() {
    // after a lost window nothing says which batches are in the database: they stay, and the count of what was removed holds
    final SteadyCorpus corpus = new SteadyCorpus(1, 1);
    corpus.committed(0, 0, SteadyCorpus.NONE, 0);
    corpus.committed(0, 100, 0, 100);
    corpus.forget();
    assertThat(corpus.oldestToRemove(0)).isEqualTo(SteadyCorpus.NONE);
    assertThat(corpus.removed()).isEqualTo(100L);
  }

  @Test
  void noRetentionKeepsEverything() {
    final SteadyCorpus corpus = SteadyCorpus.growing(2);
    for (long first = 0; first < 10_000; first += 100)
      corpus.committed(0, first, corpus.oldestToRemove(0), 0);
    assertThat(corpus.oldestToRemove(0)).isEqualTo(SteadyCorpus.NONE);
    assertThat(corpus.removed()).isZero();
  }

  @Test
  void theRetainedShareIsATenthOfTheBaseAtEveryScale() {
    for (final Scale scale : Scale.values()) {
      final int base = MixedPhase.baseDocs(scale);
      final int perThread = SteadyCorpus.retainedBatches(base, 2, 100);
      assertThat(perThread).as("batches per thread at %s", scale).isPositive();
      assertThat(2L * perThread * 100).as("retained documents at %s", scale).isBetween(base / 10L - 200L, base / 10L + 200L);
    }
    assertThat(SteadyCorpus.retainedBatches(200_000, 2, 100)).isEqualTo(100);
  }
}
