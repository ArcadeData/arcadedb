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
import com.arcadedb.database.Identifiable;
import com.arcadedb.database.bucketselectionstrategy.RoundRobinBucketSelectionStrategy;
import com.arcadedb.exception.CauseChain;
import com.arcadedb.exception.ConcurrentModificationException;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.index.IndexException;
import com.arcadedb.index.IndexInternal;
import com.arcadedb.index.StaleIndexException;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.query.opencypher.executor.steps.IndexMinMaxStep;
import com.arcadedb.query.sql.executor.BasicCommandContext;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.Type;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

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
class CypherIndexReadOfAnIncompleteIndexIssue14062Test extends TestHelper {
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
