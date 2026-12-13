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
import com.arcadedb.database.bucketselectionstrategy.RoundRobinBucketSelectionStrategy;
import com.arcadedb.exception.CauseChain;
import com.arcadedb.exception.SchemaException;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.index.IndexException;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.Type;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #14062: an openCypher read answered through an index, while another thread drops or creates an index of the same type,
 * answered SHORT with no error ({@code count(n)} 0 where 180 nodes match): the operators read the index through the raw readers,
 * which take the entries of the buckets a CREATE has built so far, or of the sub-indexes a DROP has not yet taken away. SQL reads
 * through {@code TypeIndex.getForQuery} and refuses such an index, with the {@link IndexException} a statement answers by planning
 * again.
 * <p>
 * What the readers may do, besides answering exactly: fail with a stale-index error ({@link IndexException}, or the "re-plan the
 * query" refusal an operator raises when its index is gone). That is a visible answer, which a caller retries. What they may never
 * do is complete with another answer than the one the data holds.
 */
@Tag("slow")
class CypherIndexReadDuringIndexDdlIssue14062Test extends TestHelper {
  private static final int ROUNDS = 150;
  private static final int NODES  = 2_000;
  private static final int EDGES  = 1_000;

  /** One reader: the statement, and the exact rows (the {@code c} column) every completed run has to answer. */
  private record Reader(String name, String query, List<Object> expected) {
  }

  @Test
  @Timeout(value = 10, unit = TimeUnit.MINUTES)
  void aCompletedIndexReadAnswersExactlyWhileTheIndexIsCreatedAndDropped() throws Exception {
    // the records of a type spread over its buckets, so every sub-index of an index holds some of the entries
    database.getSchema().createVertexType("L", 4).setBucketSelectionStrategy(new RoundRobinBucketSelectionStrategy());
    database.getSchema().createVertexType("M", 4).setBucketSelectionStrategy(new RoundRobinBucketSelectionStrategy());
    database.getSchema().createEdgeType("R", 4).setBucketSelectionStrategy(new RoundRobinBucketSelectionStrategy());
    // declared, so the keys are numbers and ordered as such (an undeclared property is indexed as text)
    database.getSchema().getType("L").createProperty("p", Type.INTEGER);
    database.getSchema().getType("M").createProperty("a", Type.INTEGER);
    database.getSchema().getType("M").createProperty("b", Type.INTEGER);
    database.getSchema().getType("R").createProperty("w", Type.INTEGER);
    database.transaction(() -> {
      final List<MutableVertex> vertices = new ArrayList<>(NODES);
      for (int i = 0; i < NODES; i++) {
        final MutableVertex vertex = database.newVertex("L").set("id", i).set("p", i % 100);
        vertex.save();
        vertices.add(vertex);
        // a = 0..99, b = 0..19: every (a, b) pair once
        database.newVertex("M").set("a", i % 100).set("b", i / 100).save();
      }
      for (int i = 0; i < EDGES; i++)
        vertices.get(i).newEdge("R", vertices.get(i + 1), "w", i % 50).save();
    });

    final List<Reader> readers = List.of(
        new Reader("equality", "MATCH (n:L {p: 5}) RETURN count(n) AS c", List.of(20L)),
        new Reader("in list", "MATCH (n:L) WHERE n.p IN [1, 2, 3] RETURN count(n) AS c", List.of(60L)),
        new Reader("range count", "MATCH (n:L) WHERE n.p > 90 RETURN count(n) AS c", List.of(180L)),
        new Reader("max", "MATCH (n:L) RETURN max(n.p) AS c", List.of(99L)),
        new Reader("min of a range", "MATCH (n:L) WHERE n.p >= 95 RETURN min(n.p) AS c", List.of(95L)),
        // the limit reaches past the 20 entries of the first key, so a sub-index that is missing shows in the rows
        new Reader("order by limit", "MATCH (n:L) WHERE n.p >= 95 RETURN n.p AS c ORDER BY n.p LIMIT 25", concat(20, 95L, 5, 96L)),
        new Reader("order by desc limit", "MATCH (n:L) WHERE n.p <= 3 RETURN n.p AS c ORDER BY n.p DESC LIMIT 25",
            concat(20, 3L, 5, 2L)),
        new Reader("composite prefix", "MATCH (n:M {a: 5}) RETURN count(n) AS c", List.of(20L)),
        new Reader("composite whole key", "MATCH (n:M {a: 5, b: 3}) RETURN count(n) AS c", List.of(1L)),
        new Reader("chained equality", "UNWIND [1, 2, 3] AS x MATCH (n:L {p: x}) RETURN count(n) AS c", List.of(60L)),
        new Reader("relationship", "MATCH ()-[r:R {w: 7}]->() RETURN count(r) AS c", List.of(20L)),
        // labelled endpoints and a WHERE: the cost-based planner, which anchors on the relationship index
        new Reader("relationship, cost-based", "MATCH (a:L)-[r:R]->(b:L) WHERE r.w = 7 RETURN count(r) AS c", List.of(20L)));

    final AtomicBoolean stop = new AtomicBoolean();
    final AtomicInteger completed = new AtomicInteger();
    final AtomicInteger refused = new AtomicInteger();
    final List<String> wrong = new CopyOnWriteArrayList<>();
    final List<Throwable> failures = new CopyOnWriteArrayList<>();
    final List<Thread> threads = new ArrayList<>();
    for (final Reader reader : readers)
      threads.add(new Thread(() -> {
        while (!stop.get())
          try (final ResultSet rs = database.query("opencypher", reader.query())) {
            final List<Object> rows = new ArrayList<>();
            while (rs.hasNext()) {
              final Object value = rs.next().getProperty("c");
              // a count, a max and a stored integer are different Java numbers of the same value
              rows.add(value instanceof Number number ? (Object) number.longValue() : value);
            }
            if (rows.equals(reader.expected()))
              completed.incrementAndGet();
            else
              wrong.add("[" + reader.name() + "] expected " + reader.expected() + " but was " + rows);
          } catch (final Throwable e) {
            if (isStaleIndexRefusal(e))
              refused.incrementAndGet();
            else
              failures.add(e);
          }
      }, "reader-" + reader.name()));
    threads.forEach(Thread::start);

    try {
      for (int i = 0; i < ROUNDS; i++) {
        database.command("opencypher", "CREATE INDEX i1 IF NOT EXISTS FOR (n:L) ON (n.p)");
        database.command("opencypher", "CREATE INDEX i2 IF NOT EXISTS FOR (n:M) ON (n.a, n.b)");
        database.command("opencypher", "CREATE INDEX i3 IF NOT EXISTS FOR ()-[r:R]-() ON (r.w)");
        // a moment with the indexes whole, so the readers answer through them
        Thread.sleep(2);
        database.command("opencypher", "DROP INDEX i1 IF EXISTS");
        database.command("opencypher", "DROP INDEX i2 IF EXISTS");
        database.command("opencypher", "DROP INDEX i3 IF EXISTS");
      }
    } finally {
      stop.set(true);
      for (final Thread thread : threads)
        thread.join();
    }

    assertThat(wrong).as("completed reads that answered another way than the data holds, beside " + completed.get() + " exact ones and "
        + refused.get() + " refused as stale").isEmpty();
    if (!failures.isEmpty())
      throw new AssertionError(failures.size() + " read(s) failed with something else than a stale index, beside " + completed.get()
          + " exact ones, distinct: " + failures.stream().map(e -> e.getClass().getSimpleName() + ": " + String.valueOf(e.getMessage())
          .replace('\n', ' ')).distinct().limit(8).toList(), failures.getFirst());
    assertThat(completed.get()).as("the readers must have answered").isGreaterThan(0);
  }

  private static List<Object> concat(final int firstCount, final Object first, final int secondCount, final Object second) {
    final List<Object> rows = new ArrayList<>(firstCount + secondCount);
    rows.addAll(Collections.nCopies(firstCount, first));
    rows.addAll(Collections.nCopies(secondCount, second));
    return rows;
  }

  /**
   * A read refused because its index is gone or changing: visible to the caller, who runs it again. Whatever form the refusal takes
   * (the stale-index error, the "re-plan the query" an operator raises when its index is gone, the schema refusing a name that was
   * just dropped): the statement of issue #14060 plans these again, and this test is about what a read that completes answers.
   */
  private static boolean isStaleIndexRefusal(final Throwable e) {
    if (CauseChain.contains(e, IndexException.class))
      return true;
    for (Throwable cause = e; cause != null; cause = cause.getCause())
      if (cause.getMessage() != null && (cause.getMessage().contains("re-plan the query")
          || cause instanceof SchemaException && cause.getMessage().startsWith("Index with name")))
        return true;
    return false;
  }

}
