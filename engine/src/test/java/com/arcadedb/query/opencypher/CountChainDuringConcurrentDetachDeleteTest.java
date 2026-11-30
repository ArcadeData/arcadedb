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
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A read-only count that the count push-down answers by scanning the anchors and then loading each one to walk its edge list:
 * {@code MATCH (:Q)-[r:L]->(:Q) RETURN count(r)}, with a property predicate, or undirected. An anchor that a concurrent
 * {@code DETACH DELETE} removed between the scan and the load is a vertex the statement no longer finds, so it adds no path. It
 * used to fail the statement with a {@code RecordNotFoundException} (HTTP 404), which nothing retries: about 40% of the counts of
 * a busy server answered 404 while a writer deleted.
 */
class CountChainDuringConcurrentDetachDeleteTest extends TestHelper {
  private static final String[] COUNTS = {
      "MATCH (:Q)-[r:L]->(:Q) RETURN count(r) AS c",
      "MATCH (a:Q)-[:L]->(b:Q) WHERE b.g > 0 RETURN count(*) AS c",
      "MATCH (a:Q)-[r:L]-(b:Q) RETURN count(*) AS c" };

  @Test
  void aCountNeverAnswersARecordNotFoundWhileVerticesAreDetachDeleted() throws Exception {
    database.transaction(() -> {
      database.command("sql", "CREATE VERTEX TYPE Q");
      database.command("sql", "CREATE PROPERTY Q.g INTEGER");
      database.command("sql", "CREATE EDGE TYPE L");
    });
    final int groups = 400;
    database.transaction(() -> database.command("opencypher",
        "UNWIND range(0, $n) AS i CREATE (:Q {g: i * 2})-[:L]->(:Q {g: i * 2 + 1})", Map.of("n", groups - 1)));

    final AtomicInteger next = new AtomicInteger(0);
    final AtomicBoolean writing = new AtomicBoolean(true);
    final AtomicInteger counts = new AtomicInteger();
    final List<Throwable> failures = new CopyOnWriteArrayList<>();

    final List<Thread> readers = new ArrayList<>();
    for (final String query : COUNTS)
      readers.add(new Thread(() -> {
        while (writing.get())
          try {
            try (final ResultSet rs = database.query("opencypher", query)) {
              assertThat(rs.next().<Long>getProperty("c")).isGreaterThanOrEqualTo(0L);
            }
            counts.incrementAndGet();
          } catch (final NeedRetryException e) {
            // CONTENTION: THE DOCUMENTED, RETRYABLE OUTCOME
          } catch (final Throwable e) {
            failures.add(e);
          }
      }, "reader"));

    final List<Thread> writers = new ArrayList<>();
    for (int t = 0; t < 2; t++)
      writers.add(new Thread(() -> {
        int n;
        while ((n = next.getAndIncrement()) < groups * 2 + 400) {
          final int i = n;
          try {
            database.transaction(() -> {
              if (i % 2 == 0)
                database.command("opencypher", "MATCH (a:Q {g: $g}) DETACH DELETE a", Map.of("g", i % (groups * 2))).close();
              else
                database.command("opencypher", "CREATE (:Q {g: $g})-[:L]->(:Q {g: $h})", Map.of("g", 10_000 + i, "h", 20_000 + i)).close();
            });
          } catch (final NeedRetryException e) {
            // CONTENTION BETWEEN THE WRITERS
          } catch (final Throwable e) {
            failures.add(e);
          }
        }
      }, "writer-" + t));

    readers.forEach(Thread::start);
    writers.forEach(Thread::start);
    for (final Thread thread : writers)
      thread.join();
    writing.set(false);
    for (final Thread thread : readers)
      thread.join();

    if (!failures.isEmpty())
      throw new AssertionError(failures.size() + " failure(s), first: " + failures.getFirst(), failures.getFirst());
    assertThat(counts.get()).as("the readers must have run").isGreaterThan(0);
  }
}
