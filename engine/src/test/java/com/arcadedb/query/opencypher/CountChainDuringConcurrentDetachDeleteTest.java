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
import org.junit.jupiter.api.Timeout;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A read-only count that the count push-down answers by scanning the anchors and then loading each one to walk its edge list:
 * {@code MATCH (:Q)-[r:L]->(:Q) RETURN count(r)}, with a property predicate, or undirected. An anchor that a concurrent
 * {@code DETACH DELETE} removed between the scan and the load is a vertex the statement no longer finds, so it adds no path. It
 * used to fail the statement with a {@code RecordNotFoundException} (HTTP 404), which nothing retries: about 40% of the counts of
 * a busy server answered 404 while a writer deleted.
 * <p>
 * The anti-join chain scans its vertices and loads them the same way, so it is held to the same rule. A test is named for the
 * operator that answers its queries, and asserts it in the plan, so that a planner change cannot turn it into a test of another
 * path. The {@code @Timeout} is a hang detector, not a latency bound.
 */
@Tag("slow")
@Timeout(value = 5, unit = TimeUnit.MINUTES)
class CountChainDuringConcurrentDetachDeleteTest extends TestHelper {
  private static final String CHAIN_PATHS = "COUNT CHAIN PATHS";
  private static final String ANTI_JOIN   = "COUNT ANTI-JOIN CHAIN";

  private static final int GROUPS = 400;

  /** Four vertices a group, with 4 * i as the property of the first: a chain of two L and then one M. */
  private static final String GROUP_PATTERN = "(:Q {g: i * 4})-[:L]->(:Q {g: i * 4 + 1})-[:L]->(:Q {g: i * 4 + 2})-[:M]->(:Q {g: i * 4 + 3})";

  @Test
  void aChainCountNeverAnswersARecordNotFoundWhileVerticesAreDetachDeleted() throws Exception {
    countsNeverFail(CHAIN_PATHS, "MATCH (:Q)-[r:L]->(:Q) RETURN count(r) AS c", "MATCH (a:Q)-[:L]->(b:Q) WHERE b.g > 0 RETURN count(*) AS c",
        "MATCH (a:Q)-[r:L]-(b:Q) RETURN count(*) AS c");
  }

  @Test
  void anAntiJoinCountNeverAnswersARecordNotFoundWhileVerticesAreDetachDeleted() throws Exception {
    countsNeverFail(ANTI_JOIN,
        // the negated pattern starts at the anchor: the neighbour maps of both hops are built from the scan
        "MATCH (a:Q)-[:L]->(b:Q)-[:L]->(c:Q) WHERE NOT (a)-[:L]->(c) AND a <> c RETURN count(*) AS c",
        // a hop after the check position: the degree of every scanned vertex is read
        "MATCH (a:Q)-[:L]->(b:Q)-[:L]->(c:Q)-[:M]->(d:Q) WHERE NOT (a)-[:L]->(c) AND a <> c RETURN count(*) AS c",
        // the negated pattern ends at the anchor: each frontier vertex is loaded to ask whether it reaches the anchor
        "MATCH (a:Q)-[:L]->(b:Q)-[:L]->(c:Q) WHERE NOT (c)-[:L]->(a) AND a <> c RETURN count(*) AS c");
  }

  private void countsNeverFail(final String operator, final String... queries) throws Exception {
    database.transaction(() -> {
      database.command("sql", "CREATE VERTEX TYPE Q");
      database.command("sql", "CREATE PROPERTY Q.g INTEGER");
      database.command("sql", "CREATE EDGE TYPE L");
      database.command("sql", "CREATE EDGE TYPE M");
    });
    database.transaction(() -> database.command("opencypher", "UNWIND range(0, $n) AS i CREATE " + GROUP_PATTERN, Map.of("n", GROUPS - 1)));
    for (final String query : queries)
      assertThat(plan(query)).as("the shape the test is about: " + query).contains(operator);

    final AtomicInteger next = new AtomicInteger(0);
    final AtomicBoolean writing = new AtomicBoolean(true);
    final AtomicInteger counts = new AtomicInteger();
    final List<Throwable> failures = new CopyOnWriteArrayList<>();

    final List<Thread> readers = new ArrayList<>();
    for (final String query : queries) {
      final Thread reader = new Thread(() -> {
        while (writing.get())
          try {
            try (final ResultSet rs = database.query("opencypher", query)) {
              assertThat(rs.next().<Long>getProperty("c")).isGreaterThanOrEqualTo(0L);
            }
            counts.incrementAndGet();
          } catch (final NeedRetryException e) {
            // contention: the documented, retryable outcome
          } catch (final Throwable e) {
            failures.add(new AssertionError(query, e));
          }
      }, "reader");
      reader.setDaemon(true);
      readers.add(reader);
    }

    final List<Thread> writers = new ArrayList<>();
    for (int t = 0; t < 2; t++) {
      final Thread writer = new Thread(() -> {
        int n;
        while ((n = next.getAndIncrement()) < GROUPS * 2 + 400) {
          final int i = n;
          try {
            database.transaction(() -> {
              if (i % 2 == 0)
                // 7 is coprime with the number of vertices: every position of a group is deleted in turn
                database.command("opencypher", "MATCH (a:Q {g: $g}) DETACH DELETE a", Map.of("g", (i / 2 * 7) % (GROUPS * 4))).close();
              else
                database.command("opencypher", "CREATE (:Q {g: $g})-[:L]->(:Q {g: $h})-[:L]->(:Q {g: $k})-[:M]->(:Q {g: $m})",
                    Map.of("g", 100_000 + i * 4, "h", 100_001 + i * 4, "k", 100_002 + i * 4, "m", 100_003 + i * 4)).close();
            });
          } catch (final NeedRetryException e) {
            // contention between the writers
          } catch (final Throwable e) {
            failures.add(new AssertionError("a writer", e));
          }
        }
      }, "writer-" + t);
      writer.setDaemon(true);
      writers.add(writer);
    }

    try {
      readers.forEach(Thread::start);
      writers.forEach(Thread::start);
      for (final Thread thread : writers)
        thread.join();
    } finally {
      writing.set(false);
    }
    for (final Thread thread : readers)
      thread.join();

    if (!failures.isEmpty()) {
      final Map<String, Long> perQuery = failures.stream().collect(Collectors.groupingBy(Throwable::getMessage, Collectors.counting()));
      throw new AssertionError(failures.size() + " failure(s) by query: " + perQuery + ", first: " + failures.getFirst(), failures.getFirst());
    }
    assertThat(counts.get()).as("the readers must have run").isGreaterThan(0);
  }

  private String plan(final String query) {
    try (final ResultSet rs = database.query("opencypher", "EXPLAIN " + query)) {
      return rs.getExecutionPlan().map(p -> p.prettyPrint(0, 2)).orElse("");
    }
  }
}
