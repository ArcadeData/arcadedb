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
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A label write moves the vertex to another type and re-creates each of its relationships on the new vertex, loading the vertex at
 * the other end of every one. When a concurrent label write has moved that neighbour in the meantime, the record the first
 * transaction read the relationship from is gone: the write must fail with a retryable {@link NeedRetryException}, as it does for
 * the vertex it writes, and not with a {@code RecordNotFoundException} (HTTP 404), which nothing retries.
 */
class LabelWriteNeighbourMovedConcurrentlyTest extends TestHelper {
  private static final int VERTICES = 4;
  private static final int WRITES   = 400;

  @Test
  void aLabelWriteWhoseNeighbourMovedFailsWithARetryableConflict() throws Exception {
    database.transaction(() -> {
      database.command("sql", "CREATE VERTEX TYPE V");
      database.command("sql", "CREATE PROPERTY V.id INTEGER");
      database.command("sql", "CREATE EDGE TYPE R");
    });
    database.transaction(() -> database.command("opencypher", "UNWIND range(0, $n) AS i CREATE (:V {id: i})", Map.of("n", VERTICES - 1)));
    database.transaction(() -> database.command("opencypher",
        "MATCH (a:V), (b:V) WHERE a.id <> b.id CREATE (a)-[:R]->(b)"));

    final String[] statements = { "MATCH (n:V {id: $id}) SET n:X", "MATCH (n:V {id: $id}) REMOVE n:X", "MATCH (n:V {id: $id}) SET n:Y:Z REMOVE n:Z" };
    final AtomicInteger done = new AtomicInteger();
    final List<Throwable> failures = new CopyOnWriteArrayList<>();
    final List<Thread> threads = new ArrayList<>();
    for (int t = 0; t < 4; t++)
      threads.add(new Thread(() -> {
        final ThreadLocalRandom random = ThreadLocalRandom.current();
        for (int i = 0; i < WRITES; i++)
          try {
            database.transaction(() -> database.command("opencypher", statements[random.nextInt(statements.length)],
                Map.of("id", random.nextInt(VERTICES))).close());
            done.incrementAndGet();
          } catch (final NeedRetryException e) {
            // Contention: the documented, retryable outcome
          } catch (final Throwable e) {
            failures.add(e);
          }
      }, "label-writer-" + t));
    threads.forEach(Thread::start);
    for (final Thread thread : threads)
      thread.join();

    if (!failures.isEmpty())
      throw new AssertionError(failures.size() + " non-retryable failure(s), first: " + failures.getFirst(), failures.getFirst());
    assertThat(done.get()).as("some writes must have committed").isGreaterThan(0);
    try (final ResultSet rs = database.query("opencypher", "MATCH (n:V) RETURN count(n) AS c")) {
      assertThat(rs.next().<Long>getProperty("c")).isEqualTo((long) VERTICES);
    }
    try (final ResultSet rs = database.query("opencypher", "MATCH ()-[r:R]->() RETURN count(r) AS c")) {
      assertThat(rs.next().<Long>getProperty("c")).isEqualTo((long) VERTICES * (VERTICES - 1));
    }
  }
}
