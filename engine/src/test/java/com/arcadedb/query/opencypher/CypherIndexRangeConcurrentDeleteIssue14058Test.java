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
package com.arcadedb.query.opencypher;

import com.arcadedb.TestHelper;
import com.arcadedb.exception.NeedRetryException;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #14058: a read answered by an index range over a property reads the properties of the vertices the index named. A vertex a concurrent
 * commit deleted after the index answered has no properties to read: it is not a row, and the read must neither fail nor count
 * it. The same read through a label scan, an equality seek or SQL skips such a vertex.
 */
@Tag("slow")
class CypherIndexRangeConcurrentDeleteIssue14058Test extends TestHelper {
  private static final long RUN_MS = 4_000;

  @Test
  void aRangeReadOfAPropertyNeverSeesARecordNotFound() throws Exception {
    database.command("opencypher", "CREATE INDEX FOR (n:L) ON (n.p)");
    database.transaction(() -> database.command("opencypher", "UNWIND range(1, 1000) AS i CREATE (:L {id: i, p: i % 100, q: i})"));

    final long stop = System.currentTimeMillis() + RUN_MS;
    final AtomicInteger next = new AtomicInteger(100_000);
    final AtomicInteger reads = new AtomicInteger();
    final List<Throwable> failures = new CopyOnWriteArrayList<>();
    final List<Thread> threads = new ArrayList<>();
    for (int t = 0; t < 2; t++) {
      threads.add(new Thread(() -> {
        while (System.currentTimeMillis() < stop) {
          final int from = next.getAndAdd(20);
          run(failures, () -> database.command("opencypher", "UNWIND range($from, $from + 19) AS i CREATE (:L {id: i, p: 7, q: i})", Map.of("from", from)).close());
        }
      }, "adder-" + t));
      threads.add(new Thread(() -> {
        while (System.currentTimeMillis() < stop)
          run(failures, () -> database.command("opencypher", "MATCH (n:L) WHERE n.id >= 100000 DELETE n").close());
      }, "remover-" + t));
    }
    for (int t = 0; t < 4; t++)
      threads.add(new Thread(() -> {
        while (System.currentTimeMillis() < stop)
          try (final ResultSet rs = database.query("opencypher", "MATCH (n:L) WHERE n.p >= 7 AND n.p < 8 RETURN n.q AS q")) {
            while (rs.hasNext())
              assertThat(rs.next().<Number>getProperty("q")).isNotNull();
            reads.incrementAndGet();
          } catch (final Throwable e) {
            failures.add(e);
          }
      }, "reader-" + t));
    threads.forEach(Thread::start);
    for (final Thread thread : threads)
      thread.join();

    if (!failures.isEmpty())
      throw new AssertionError(failures.size() + " failure(s) beside " + reads.get() + " completed reads, first: " + failures.getFirst(), failures.getFirst());
    assertThat(reads.get()).as("the readers must have run").isGreaterThan(0);
  }

  private void run(final List<Throwable> failures, final Runnable work) {
    try {
      database.transaction(work::run);
    } catch (final NeedRetryException e) {
      // CONTENTION BETWEEN THE WRITERS: THE DOCUMENTED, RETRYABLE OUTCOME
    } catch (final Throwable e) {
      failures.add(e);
    }
  }
}
