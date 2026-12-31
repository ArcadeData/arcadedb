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
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.Identifiable;
import com.arcadedb.database.bucketselectionstrategy.RoundRobinBucketSelectionStrategy;
import com.arcadedb.exception.CauseChain;
import com.arcadedb.exception.ConcurrentModificationException;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.index.IndexException;
import com.arcadedb.index.IndexInternal;
import com.arcadedb.index.StaleIndexException;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.query.QueryEngine;
import com.arcadedb.query.opencypher.ast.Direction;
import com.arcadedb.query.opencypher.executor.EdgeIndexSeedPlanner;
import com.arcadedb.query.opencypher.executor.operators.EdgeIndexSeek;
import com.arcadedb.query.opencypher.executor.steps.IndexMinMaxStep;
import com.arcadedb.query.opencypher.optimizer.statistics.StatisticsProvider;
import com.arcadedb.query.opencypher.query.OpenCypherQueryEngineFactory;
import com.arcadedb.query.sql.executor.BasicCommandContext;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A read answered through an index while the index is dropped or created, or planned on an index that is gone by the time it reads
 * it: the statement answers exactly, is planned again, or is refused as stale, and never completes with fewer rows.
 */
class CypherIndexReadDuringIndexDdlTest {
  /**
   * Issue #14060: a plan that seeks the relationships of a type through an index the schema no longer offers is refused with the
   * {@link StaleIndexException} that plans the statement again, not with the {@code SchemaException} the schema's lookup of a missing
   * name raises, which no retry recognizes.
   */
  // Regression: #14060
  @Nested
  class StaleEdgeIndexSeekPlan extends TestHelper {
    @Override
    protected void beginTest() {
      database.command("sql", "CREATE VERTEX TYPE Entity");
      database.command("sql", "CREATE EDGE TYPE REL");
      database.command("sql", "CREATE PROPERTY REL.k INTEGER");
    }

    @Test
    void anEdgeIndexNoLongerOfferedIsRefusedAsStale() {
      final EdgeIndexSeek seek = new EdgeIndexSeek(
          List.of(new EdgeIndexSeedPlanner.TypeSeek("REL", "no_such_index", new String[] { "k" }, new Object[] { 2 }, false)), null,
          Direction.OUT, "s", "r", "o", EdgeIndexSeedPlanner.EndpointFilter.NONE, EdgeIndexSeedPlanner.EndpointFilter.NONE,
          database.getSchema(), 1.0, 1L);
      final BasicCommandContext context = new BasicCommandContext();
      context.setDatabase(database);

      assertThatThrownBy(() -> seek.execute(context, 10).hasNext()).isInstanceOf(StaleIndexException.class)
          .hasMessageContaining("no_such_index");
    }
  }

  /**
   * Issue #14060: a read-only statement planned on an index that is dropped before the statement answers its first row is planned
   * again and answers what it answers without the index, instead of failing with the "re-plan the query" refusal of its index operator
   * (an HTTP 500 for a read nobody did wrong). Deterministic: the result set is opened (planned on the index), the index is dropped,
   * and only then are the rows read.
   *
   * @author lvca (l.garulli@arcadedata.com)
   */
  // Regression: #14060
  @Nested
  class IndexDroppedBeforeTheFirstRow extends TestHelper {
    @Override
    protected void beginTest() {
      database.transaction(() -> database.command("opencypher", "UNWIND range(1, 500) AS i CREATE (:L {id: i, p: i % 50})"));
    }

    @ParameterizedTest
    @ValueSource(strings = {
        "MATCH (n:L {p: 5}) RETURN n.id AS v ORDER BY v",
        "MATCH (n:L) WHERE n.p > 45 RETURN n.id AS v ORDER BY v",
        "MATCH (n:L) WHERE n.p IN [1, 2, 3] RETURN n.id AS v ORDER BY v",
        "MATCH (n:L) WHERE n.p >= 48 RETURN n.id AS v ORDER BY n.p, n.id LIMIT 5" })
    void aReadPlannedOnADroppedIndexIsPlannedAgain(final String query) {
      final List<Object> expected = rows(query);

      database.command("opencypher", "CREATE INDEX i1 FOR (n:L) ON (n.p)");
      try (final ResultSet rs = database.query("opencypher", query)) {
        database.command("opencypher", "DROP INDEX i1");
        assertThat(drain(rs)).isEqualTo(expected);
      }
    }

    private List<Object> rows(final String query) {
      try (final ResultSet rs = database.query("opencypher", query)) {
        return drain(rs);
      }
    }

    private static List<Object> drain(final ResultSet rs) {
      final List<Object> values = new ArrayList<>();
      while (rs.hasNext()) {
        final Result row = rs.next();
        values.add(row.getProperty("v"));
      }
      return values;
    }
  }

  /**
   * Issue #15830: a concurrent {@code DROP INDEX} between the moment a statement learns that an index exists and the moment it looks
   * the index up failed the statement with the {@code SchemaException} of the missing name. Deterministic: the statement runs against
   * a schema that drops the index right before one given lookup of it, and each lookup the statement makes is the one in turn.
   *
   * @author robfrank (ro.franchini@gmail.com)
   */
  // Regression: #15830
  @Nested
  class IndexDroppedBetweenTwoLookups extends TestHelper {
    private static final int MAX_LOOKUPS = 20;

    private int lookupsToDrop;

    @Override
    protected void beginTest() {
      database.getSchema().createVertexType("L").createProperty("p", Type.INTEGER);
      database.getSchema().createVertexType("K").createProperty("k", Type.INTEGER);
      database.getSchema().createEdgeType("R").createProperty("w", Type.INTEGER);
      database.transaction(() -> {
        database.command("opencypher", "UNWIND range(0, 999) AS i CREATE (:L {id: i, p: i, body: 'text ' + i})");
        database.command("opencypher", "UNWIND range(1, 3) AS i CREATE (:K {k: i})");
        database.command("opencypher", "MATCH (a:L), (b:L) WHERE b.id = a.id + 1 CREATE (a)-[:R {w: a.id}]->(b)");
      });
    }

    @ParameterizedTest
    @ValueSource(strings = {
        "CREATE INDEX i1 FOR (n:L) ON (n.p); MATCH (n:L {p: 5}) RETURN count(n) AS c; 1",
        "CREATE INDEX i1 FOR (n:L) ON (n.p); MATCH (k:K), (n:L) WHERE n.p = k.k RETURN count(n) AS c; 3",
        "CREATE INDEX i1 FOR ()-[r:R]-() ON (r.w); MATCH (a:L)-[r:R]->(b:L) WHERE r.w = 7 RETURN count(r) AS c; 1",
        "CREATE INDEX i1 FOR ()-[r:R]-() ON (r.w); PROFILE MATCH (a:L)-[r:R]->(b:L) WHERE r.w = 7 RETURN count(r) AS c; 1",
        "CREATE TEXT INDEX i1 FOR (n:L) ON (n.body); MATCH (n:L) WHERE n.body CONTAINS 'xt 77' RETURN count(n) AS c; 11" })
    void theStatementAnswersWhicheverLookupMissesTheIndex(final String scenario) {
      final String[] parts = scenario.split("; ");
      final QueryEngine engine = new OpenCypherQueryEngineFactory().getInstance(databaseDroppingTheIndex());

      int dropped = 0;
      for (int lookup = 1; lookup <= MAX_LOOKUPS; lookup++) {
        database.command("opencypher", parts[0]);
        lookupsToDrop = lookup;
        try (final ResultSet rs = engine.query(parts[1], null, Map.of())) {
          assertThat(((Number) rs.next().getProperty("c")).longValue()).as("dropped before lookup " + lookup)
              .isEqualTo(Long.parseLong(parts[2]));
        }
        if (database.getSchema().existsIndex("i1")) {
          // the statement makes fewer lookups than this
          database.command("opencypher", "DROP INDEX i1");
          break;
        }
        ++dropped;
      }
      assertThat(dropped).as("lookups that missed the index").isBetween(1, MAX_LOOKUPS - 1);
    }

    @Test
    void theEstimateOfADroppedIndexIsTheHeuristic() {
      database.command("opencypher", "CREATE INDEX i1 FOR (n:L) ON (n.p)");
      assertThat(new StatisticsProvider((DatabaseInternal) database).estimateRowsPerKey("i1", 1, 1_000)).isEqualTo(1);

      lookupsToDrop = 1;
      final StatisticsProvider statistics = new StatisticsProvider(databaseDroppingTheIndex());
      assertThat(statistics.estimateRowsPerKey("i1", 1, 1_000)).isEqualTo(100);
      assertThat(database.getSchema().existsIndex("i1")).isFalse();
    }

    private DatabaseInternal databaseDroppingTheIndex() {
      final Schema schema = (Schema) Proxy.newProxyInstance(Schema.class.getClassLoader(), new Class<?>[] { Schema.class },
          (proxy, method, args) -> {
            if ("getIndexByName".equals(method.getName()) && "i1".equals(args[0]) && --lookupsToDrop == 0)
              database.getSchema().dropIndex("i1");
            return invoke(database.getSchema(), method, args);
          });
      return (DatabaseInternal) Proxy.newProxyInstance(DatabaseInternal.class.getClassLoader(),
          new Class<?>[] { DatabaseInternal.class }, (proxy, method, args) -> switch (method.getName()) {
            case "getSchema" -> schema;
            // the query engine of the database is cached there, and it plans on the schema of the database itself
            case "getWrappers" -> Map.of();
            case "setWrapper" -> null;
            default -> invoke(database, method, args);
          });
    }

    private static Object invoke(final Object target, final Method method, final Object[] args) throws Throwable {
      try {
        return method.invoke(target, args);
      } catch (final InvocationTargetException e) {
        throw e.getCause();
      }
    }
  }

  /**
   * Issue #14060: a read answered through an index while another thread drops and creates indexes of the type does not fail: the
   * statement is planned again when its index is gone by the time it reads it, as a SQL SELECT is (issues #9331, #9615). What such a
   * read answers is not asserted here, only that it answers: since issue #15397 the last of its three attempts reads the label
   * without the key indexes, as the last attempt of a SQL SELECT does, so a DDL that never rests cannot refuse it any more.
   */
  // Regression: #14060, #15397
  @Nested
  @Tag("slow")
  class ReadWhileItsIndexIsDropped extends TestHelper {
    private static final int ROUNDS = 150;

    @Test
    void aReadNeverFailsBecauseItsIndexWasDropped() throws Exception {
      database.transaction(() -> database.command("opencypher", "UNWIND range(1, 2000) AS i CREATE (:L {id: i, p: i % 100})"));

      final AtomicBoolean stop = new AtomicBoolean();
      final AtomicInteger reads = new AtomicInteger();
      final List<Throwable> failures = new CopyOnWriteArrayList<>();
      final String[] readers = {
          "MATCH (n:L {p: 5}) RETURN count(n) AS c",
          "MATCH (n:L) WHERE n.p > 90 RETURN count(n) AS c",
          "MATCH (n:L) WHERE n.p IN [1, 2, 3] RETURN count(n) AS c",
          "MATCH (n:L) RETURN max(n.p) AS c",
          "MATCH (n:L) WHERE n.p >= 95 RETURN n.id AS id ORDER BY n.p LIMIT 5" };
      final List<Thread> threads = new ArrayList<>();
      for (final String reader : readers)
        threads.add(new Thread(() -> {
          while (!stop.get())
            try (final ResultSet rs = database.query("opencypher", reader)) {
              while (rs.hasNext())
                rs.next();
              reads.incrementAndGet();
            } catch (final Throwable e) {
              // A stale index too: the DDL below never rests, but the last attempt reads no key index it could take away
              failures.add(e);
            }
        }));
      threads.forEach(Thread::start);

      try {
        for (int i = 0; i < ROUNDS; i++) {
          database.command("opencypher", "CREATE INDEX i1 IF NOT EXISTS FOR (n:L) ON (n.p)");
          database.command("opencypher", "DROP INDEX i1 IF EXISTS");
        }
      } finally {
        stop.set(true);
        for (final Thread thread : threads)
          thread.join();
      }

      if (!failures.isEmpty())
        throw new AssertionError(failures.size() + " failure(s) beside " + reads.get() + " completed reads, distinct: "
            + failures.stream().map(e -> String.valueOf(e.getMessage()).replace('\n', ' ')).distinct().limit(8).toList(), failures.getFirst());
      assertThat(reads.get()).as("the readers must have run").isGreaterThan(0);
    }
  }

  /**
   * Issue #14062: an openCypher read answered through an index, while another thread drops or creates an index of the same type,
   * answered SHORT with no error ({@code count(n)} 0 where 180 nodes match): the operators read the index through the raw readers,
   * which take the entries of the buckets a CREATE has built so far, or of the sub-indexes a DROP has not yet taken away. SQL reads
   * through {@code TypeIndex.getForQuery} and refuses such an index, with the {@link IndexException} a statement answers by planning
   * again.
   * <p>
   * A read meets a stale-index error ({@link IndexException}, or the "re-plan the query" refusal an operator raises when its index is
   * gone) only on its way: the statement is planned again (issue #14060), and its last attempt reads the labels without their key
   * indexes (issue #15397), so every read answers, and answers exactly. What they may never do is complete with another answer than the
   * one the data holds, or fail.
   */
  // Regression: #14062, #15397
  @Nested
  @Tag("slow")
  class ReadWhileIndexesAreCreatedAndDropped extends TestHelper {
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

      assertThat(wrong).as("completed reads that answered another way than the data holds, beside " + completed.get() + " exact ones")
          .isEmpty();
      if (!failures.isEmpty())
        throw new AssertionError(failures.size() + " read(s) failed, beside " + completed.get()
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
  }

  /**
   * Issue #14062: an openCypher read answered through an index answered SHORT, with no error, while a concurrent DROP or CREATE INDEX
   * changed the index under it ({@code count(n)} 0 where 180 nodes match). The operators read the index through the raw readers, which
   * take the entries of the sub-indexes the index has at that instant: the ones a CREATE has built so far, or the ones a DROP has not
   * taken away yet. SQL reads through the guarded readers ({@code TypeIndex.getForQuery}), which refuse such an index.
   * <p>
   * The race itself is narrow, so these tests put the index in the state the race leaves, deterministically: a statement is run
   * once, which plans it over the whole index and caches the plan, then the sub-index that holds a record the answer cannot do without
   * is taken away from the index, which stays registered and valid ({@code TypeIndex.removeIndexOnBucket}, what {@code DROP INDEX} does
   * bucket by bucket), and the cached plan runs again. It must refuse, or answer exactly as it did; what it never does is complete
   * with fewer rows. A refusal is the stale-index error a statement is planned again on (issues #9331, #9615), and the answer of a
   * write is the retryable conflict (issue #11835).
   */
  // Regression: #14062
  @Nested
  class ReadOfAnIncompleteIndex extends TestHelper {
    private static final int NODES = 2_000;
    private static final int EDGES = 1_000;
    private static final int DOCS  = 400;
    private static final int TOP   = 300;
    private static final int DECIMALS = 120;

    /**
     * One statement served by one index: the exact rows (the {@code c} column) it answers over the whole index, and a statement that
     * finds one record the answer cannot do without, whose bucket's sub-index is the one taken away.
     */
    private record Shape(String name, String index, String operator, String query, List<Object> expected, String holder) {
      @Override
      public String toString() {
        return name;
      }
    }

    static Stream<Shape> shapes() {
      final String holderOfFive = "MATCH (n:L {p: 5}) RETURN n LIMIT 1";
      return Stream.of(
          new Shape("equality", "i1", "NodeIndexSeek", "MATCH (n:L {p: 5}) RETURN count(n) AS c", List.of(20L), holderOfFive),
          new Shape("in list", "i1", "NodeIndexSeek", "MATCH (n:L) WHERE n.p IN [1, 2, 3] RETURN count(n) AS c", List.of(60L),
              "MATCH (n:L {p: 2}) RETURN n LIMIT 1"),
          new Shape("range count", "i1", "NodeIndexRangeScan", "MATCH (n:L) WHERE n.p > 90 RETURN count(n) AS c", List.of(180L),
              "MATCH (n:L {p: 95}) RETURN n LIMIT 1"),
          new Shape("min of a range", "i4", "NodeIndexRangeScan", "MATCH (n:X) WHERE n.p >= " + (TOP - 50) + " RETURN min(n.p) AS c",
              List.of((long) TOP - 50), "MATCH (n:X {p: " + (TOP - 50) + "}) RETURN n LIMIT 1"),
          // the limit reaches past the 20 entries of the first key, so a sub-index that is missing shows in the rows: 5 rows of it
          // would still be there
          new Shape("order by limit", "i1", "NodeIndexRangeScan", "MATCH (n:L) WHERE n.p >= 95 RETURN n.p AS c ORDER BY n.p LIMIT 25",
              concat(20, 95L, 5, 96L), "MATCH (n:L {p: 95}) RETURN n LIMIT 1"),
          new Shape("order by desc limit", "i1", "NodeIndexRangeScan",
              "MATCH (n:L) WHERE n.p <= 3 RETURN n.p AS c ORDER BY n.p DESC LIMIT 25", concat(20, 3L, 5, 2L),
              "MATCH (n:L {p: 3}) RETURN n LIMIT 1"),
          new Shape("composite prefix", "i2", "NodeIndexSeek", "MATCH (n:M {a: 5}) RETURN count(n) AS c", List.of(20L),
              "MATCH (n:M {a: 5, b: 3}) RETURN n LIMIT 1"),
          new Shape("composite whole key", "i2", "NodeIndexSeek", "MATCH (n:M {a: 5, b: 3}) RETURN count(n) AS c", List.of(1L),
              "MATCH (n:M {a: 5, b: 3}) RETURN n LIMIT 1"),
          // labelled endpoints and a WHERE: the cost-based planner, whose plan is cached, anchors on the relationship index
          new Shape("relationship", "i3", "EdgeIndexSeek", "MATCH (a:L)-[r:R]->(b:L) WHERE r.w = 7 RETURN count(r) AS c", List.of(20L),
              "MATCH (a:L)-[r:R]->(b:L) WHERE r.w = 7 RETURN r LIMIT 1"),
          new Shape("text index", "tix", "NodeTextIndexSearch", "MATCH (n:D) WHERE n.body CONTAINS 'llo' RETURN count(n) AS c",
              List.of((long) DOCS / 4), "MATCH (n:D) WHERE n.body CONTAINS 'llo' RETURN n LIMIT 1"),
          // a DOUBLE against a DECIMAL key reads the keys around it, a range of the index (issue #14700)
          new Shape("double against a decimal key", "i5", "NodeIndexSeek", "MATCH (n:Y) WHERE n.m = 0.3 RETURN count(n) AS c",
              List.of((long) DECIMALS / 2), "MATCH (n:Y) WHERE n.m = 0.3 RETURN n LIMIT 1"),
          // the undirected hop seeks the same index and binds each relationship in both orders (issue #13268)
          new Shape("undirected relationship", "i3", "EdgeIndexSeek", "MATCH (a:L)-[r:R]-(b:L) WHERE r.w = 7 RETURN count(r) AS c",
              List.of(40L), "MATCH (a:L)-[r:R]->(b:L) WHERE r.w = 7 RETURN r LIMIT 1"),
          new Shape("relationship double against a decimal key", "i6", "EdgeIndexSeek",
              "MATCH (a:L)-[r:S]->(b:L) WHERE r.m = 0.3 RETURN count(r) AS c", List.of((long) DECIMALS / 2),
              "MATCH (a:L)-[r:S]->(b:L) WHERE r.m = 0.3 RETURN r LIMIT 1"));
    }

    private static List<Object> concat(final int firstCount, final Object first, final int secondCount, final Object second) {
      final List<Object> rows = new ArrayList<>(firstCount + secondCount);
      rows.addAll(Collections.nCopies(firstCount, first));
      rows.addAll(Collections.nCopies(secondCount, second));
      return rows;
    }

    @Override
    protected void beginTest() {
      // the records of a type spread over its buckets, so every sub-index of an index holds some of the entries of a key
      for (final String type : List.of("L", "M", "D", "X", "Y"))
        database.getSchema().createVertexType(type, 3).setBucketSelectionStrategy(new RoundRobinBucketSelectionStrategy());
      for (final String type : List.of("R", "S"))
        database.getSchema().createEdgeType(type, 3).setBucketSelectionStrategy(new RoundRobinBucketSelectionStrategy());
      database.getSchema().getType("S").createProperty("m", Type.DECIMAL);
      // declared, so the keys are numbers and ordered as such (an undeclared property is indexed as text, where 99 > 300)
      database.getSchema().getType("L").createProperty("p", Type.INTEGER);
      database.getSchema().getType("M").createProperty("a", Type.INTEGER);
      database.getSchema().getType("M").createProperty("b", Type.INTEGER);
      database.getSchema().getType("X").createProperty("p", Type.INTEGER);
      database.getSchema().getType("R").createProperty("w", Type.INTEGER);
      database.getSchema().getType("Y").createProperty("m", Type.DECIMAL);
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
        for (int i = 0; i < DOCS; i++)
          database.newVertex("D").set("body", (i % 4 == 0 ? "hello " : "world ") + i).save();
        // every value once: the top one is held by one bucket only
        for (int i = 0; i <= TOP; i++)
          database.newVertex("X").set("p", i).save();
        // half equal to the double 0.3, under two decimal keys that both narrow to it; the other half 0.5. On nodes and relationships
        for (int i = 0; i < DECIMALS; i++) {
          final BigDecimal value = i % 2 == 1 ? new BigDecimal("0.5") : new BigDecimal(i % 4 == 0 ? "0.3" : "0.30000000000000001");
          database.newVertex("Y").set("m", value).save();
          vertices.get(i).newEdge("S", vertices.get(i + 1), "m", value).save();
        }
      });
      database.command("opencypher", "CREATE INDEX i1 IF NOT EXISTS FOR (n:L) ON (n.p)");
      database.command("opencypher", "CREATE INDEX i2 IF NOT EXISTS FOR (n:M) ON (n.a, n.b)");
      database.command("opencypher", "CREATE INDEX i3 IF NOT EXISTS FOR ()-[r:R]-() ON (r.w)");
      database.command("opencypher", "CREATE INDEX i4 IF NOT EXISTS FOR (n:X) ON (n.p)");
      database.command("opencypher", "CREATE TEXT INDEX tix IF NOT EXISTS FOR (n:D) ON (n.body)");
      database.command("opencypher", "CREATE INDEX i5 IF NOT EXISTS FOR (n:Y) ON (n.m)");
      database.command("opencypher", "CREATE INDEX i6 IF NOT EXISTS FOR ()-[r:S]-() ON (r.m)");
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("shapes")
    void anIndexMissingASubIndexIsNeverReadAsIfItWasWhole(final Shape shape) {
      // planned over the whole index, and the plan cached
      assertThat(answer(shape.query())).as("the answer over the whole index").isEqualTo(shape.expected());
      assertThat(profile(shape.query())).as("the statement must be served by the index").contains(shape.operator());

      final TypeIndex index = (TypeIndex) database.getSchema().getIndexByName(shape.index());
      final IndexInternal gone = subIndexHolding(index, shape.holder());
      // what a concurrent DROP INDEX leaves for a moment: the index still registered and valid, a sub-index already gone
      index.removeIndexOnBucket(gone);
      try {
        List<Object> answered = null;
        try {
          answered = answer(shape.query());
        } catch (final RuntimeException e) {
          // refused: visible to the caller, who runs the statement again
          assertThat(CauseChain.contains(e, IndexException.class)).as("the refusal of a read is a stale-index error: %s", e).isTrue();
        }
        if (answered != null)
          assertThat(answered).as("a completed read over an index that misses a sub-index").isEqualTo(shape.expected());
      } finally {
        index.addIndexOnBucket(gone);
      }

      assertThat(answer(shape.query())).as("the answer over the whole index again").isEqualTo(shape.expected());
    }

    /** The first entry of an index from its end is the answer, so the stream is never read to its end: the guard still sees the change. */
    @Test
    void minAndMaxFromTheEndOfAnIndexMissingASubIndexAreRefused() {
      final TypeIndex index = (TypeIndex) database.getSchema().getIndexByName("i4");
      final BasicCommandContext context = new BasicCommandContext();
      context.setDatabase(database);
      assertThat(minMax(true, context)).isEqualTo((long) TOP);
      assertThat(minMax(false, context)).isEqualTo(0L);

      for (final boolean max : new boolean[] { true, false }) {
        final IndexInternal gone = subIndexHolding(index, "MATCH (n:X {p: " + (max ? TOP : 0) + "}) RETURN n LIMIT 1");
        index.removeIndexOnBucket(gone);
        try {
          assertThatThrownBy(() -> minMax(max, context)).as(max ? "max" : "min").isInstanceOf(StaleIndexException.class);
        } finally {
          index.addIndexOnBucket(gone);
        }
      }
      assertThat(minMax(true, context)).isEqualTo((long) TOP);
    }

    /**
     * A write is not planned again halfway, it may already have written: the stale index is the retryable conflict of issue #11835,
     * which {@code Database.transaction(..., retries)} runs again, and the statement writes nothing.
     */
    @Test
    void aWriteOverAnIndexMissingASubIndexIsARetryableConflictAndWritesNothing() {
      final String write = "MATCH (n:L) WHERE n.p >= 95 SET n.touched = true RETURN count(n) AS c";
      assertThat(answerOfCommand(write)).containsExactly(100L);
      assertThat(answer("MATCH (n:L) WHERE n.touched = true RETURN count(n) AS c")).containsExactly(100L);
      database.command("opencypher", "MATCH (n:L) REMOVE n.touched").close();
      assertThat(profileOfCommand(write)).as("the write must be served by the index").contains("NodeIndexRangeScan");
      database.command("opencypher", "MATCH (n:L) REMOVE n.touched").close();

      final TypeIndex index = (TypeIndex) database.getSchema().getIndexByName("i1");
      final IndexInternal gone = subIndexHolding(index, "MATCH (n:L {p: 95}) RETURN n LIMIT 1");
      index.removeIndexOnBucket(gone);
      try {
        assertThatThrownBy(() -> database.command("opencypher", write).close()).isInstanceOf(ConcurrentModificationException.class)
            .hasCauseInstanceOf(StaleIndexException.class);
      } finally {
        index.addIndexOnBucket(gone);
      }

      assertThat(answer("MATCH (n:L) WHERE n.touched = true RETURN count(n) AS c")).as("nothing was written").containsExactly(0L);
    }

    private Object minMax(final boolean max, final BasicCommandContext context) {
      final IndexMinMaxStep step = new IndexMinMaxStep("X", "p", max, "c", context);
      try (final ResultSet rs = step.syncPull(context, 1)) {
        final Object value = rs.next().getProperty("c");
        return value instanceof Number number ? (Object) number.longValue() : value;
      }
    }

    /** The sub-index of the bucket the record the statement finds lives in: what the answer cannot do without. */
    private IndexInternal subIndexHolding(final TypeIndex index, final String holderQuery) {
      final int bucketId;
      try (final ResultSet rs = database.query("opencypher", holderQuery)) {
        assertThat(rs.hasNext()).as(holderQuery).isTrue();
        final Object record = rs.next().getProperty(holderQuery.contains("[r:") ? "r" : "n");
        bucketId = ((Identifiable) record).getIdentity().getBucketId();
      }
      for (final IndexInternal subIndex : index.getIndexesOnBuckets())
        if (subIndex.getAssociatedBucketId() == bucketId)
          return subIndex;
      throw new AssertionError("no sub-index of '" + index.getName() + "' on the bucket " + bucketId);
    }

    private List<Object> answer(final String query) {
      try (final ResultSet rs = database.query("opencypher", query)) {
        return rows(rs);
      }
    }

    private List<Object> answerOfCommand(final String query) {
      try (final ResultSet rs = database.command("opencypher", query)) {
        return rows(rs);
      }
    }

    private static List<Object> rows(final ResultSet rs) {
      final List<Object> rows = new ArrayList<>();
      while (rs.hasNext()) {
        final Object value = rs.next().getProperty("c");
        // a count, a max and a stored integer are different Java numbers of the same value
        rows.add(value instanceof Number number ? (Object) number.longValue() : value);
      }
      return rows;
    }

    private String profile(final String query) {
      try (final ResultSet rs = database.query("opencypher", "PROFILE " + query)) {
        return drainAndPlan(rs);
      }
    }

    private String profileOfCommand(final String query) {
      try (final ResultSet rs = database.command("opencypher", "PROFILE " + query)) {
        return drainAndPlan(rs);
      }
    }

    private static String drainAndPlan(final ResultSet rs) {
      while (rs.hasNext())
        rs.next();
      return rs.getExecutionPlan().orElseThrow().prettyPrint(0, 2);
    }
  }
}
