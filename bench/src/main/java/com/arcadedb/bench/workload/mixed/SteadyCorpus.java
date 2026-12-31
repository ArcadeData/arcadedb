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

import java.util.concurrent.atomic.AtomicLong;

/**
 * The batches each ingest thread inserted and still holds, oldest first, for a phase whose corpus must not grow (the soak, #13737).
 * Once a thread holds its share, each of its transactions removes its own oldest batch while it inserts a new one, so the documents
 * stay at the base plus the retained share however long the phase runs, and what the server holds can be told apart from what it
 * leaks. A thread only ever removes a batch it saw commit, so a removal never races the insert of the same documents.
 * <p>
 * Each thread index is touched by its own loop thread only, and {@link #forget()} runs between windows, after the loops are joined.
 */
final class SteadyCorpus {
  /** No batch to remove. */
  static final long NONE = -1L;

  private final int        retained;
  private final long[][]   firsts;
  private final int[]      heads;
  private final int[]      sizes;
  private final AtomicLong removed = new AtomicLong();

  /**
   * @param threads  the ingest threads
   * @param retained the batches each thread keeps before it removes one; 0 keeps every batch
   */
  SteadyCorpus(final int threads, final int retained) {
    this.retained = retained;
    this.firsts = new long[threads][retained + 1];
    this.heads = new int[threads];
    this.sizes = new int[threads];
  }

  /** A corpus that only grows: no batch is ever removed. */
  static SteadyCorpus growing(final int threads) {
    return new SteadyCorpus(threads, 0);
  }

  /** The batches each of {@code threads} threads keeps so that together they hold a tenth of {@code baseDocs}, at least one. */
  static int retainedBatches(final long baseDocs, final int threads, final int batch) {
    return (int) Math.max(1L, baseDocs / 10L / ((long) threads * batch));
  }

  /** The first id of the batch {@code thread} removes with its next insert, or {@link #NONE}. */
  long oldestToRemove(final int thread) {
    return retained > 0 && sizes[thread] >= retained ? firsts[thread][heads[thread]] : NONE;
  }

  /**
   * The transaction of {@code thread} that inserted the batch starting at {@code first} and removed the batch starting at
   * {@code removedFirst} ({@link #NONE} for none) committed, and its delete answered {@code removedDocs} documents. What the
   * server says it removed is what is counted, not the size of a batch: a range delete that misses rows (#13925) leaves them in
   * the database, and the count check must not hold the database to documents it still has. Not called for a transaction that
   * failed.
   */
  void committed(final int thread, final long first, final long removedFirst, final long removedDocs) {
    if (retained == 0)
      return;
    final long[] ring = firsts[thread];
    if (removedFirst != NONE) {
      heads[thread] = (heads[thread] + 1) % ring.length;
      sizes[thread]--;
      removed.addAndGet(removedDocs);
    }
    ring[(heads[thread] + sizes[thread]) % ring.length] = first;
    sizes[thread]++;
  }

  /** The documents removed so far, across every thread and window. */
  long removed() {
    return removed.get();
  }

  /**
   * After a lost window nothing says which of the held batches committed: they are forgotten and stay in the database for good, and
   * each thread starts its share again.
   */
  void forget() {
    for (int t = 0; t < sizes.length; t++) {
      heads[t] = 0;
      sizes[t] = 0;
    }
  }
}
