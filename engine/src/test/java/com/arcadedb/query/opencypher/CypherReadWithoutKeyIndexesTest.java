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
import com.arcadedb.database.Document;
import com.arcadedb.database.Identifiable;
import com.arcadedb.database.RecordEvents;
import com.arcadedb.event.AfterRecordReadListener;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.index.Index;
import com.arcadedb.index.IndexInternal;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.query.opencypher.query.WithoutKeyIndexes;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.Type;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #15397: the last attempt of a read-only openCypher statement whose index kept going away under it is planned and read
 * without the key indexes (LSM_TREE, HASH) of the labels it reads, as the last attempt of a SQL SELECT is (issue #9615), so a valid
 * read answers under a DDL that keeps dropping and creating its index instead of failing after its third attempt.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class CypherReadWithoutKeyIndexesTest {
  /**
   * Every attempt of the statement meets an index a DDL changed under it: reading the record of the greatest key takes a sub-index
   * away from the index and gives it back, the change a concurrent {@code DROP INDEX} / {@code CREATE INDEX} makes, and a read
   * listener filters that record away, so the read of {@code max()} goes on to the next entry, where the guarded cursor refuses the
   * changed index as stale. The index is whole again when the statement is planned again, so the first two attempts are planned on it
   * and refused, and before issue #15397 so was the third one. Now the third one scans the label and answers.
   */
  // Regression: #15397
  @Nested
  class IndexChangedUnderEveryAttempt extends TestHelper {
    private static final int NODES = 50;

    @Override
    protected void beginTest() {
      database.getSchema().createVertexType("X").createProperty("p", Type.INTEGER);
      database.transaction(() -> {
        for (int i = 0; i < NODES; i++)
          database.newVertex("X").set("p", i).save();
      });
      database.command("opencypher", "CREATE INDEX i1 FOR (n:X) ON (n.p)");
    }

    @Test
    void aReadWhoseIndexChangesUnderEveryAttemptAnswersOnTheLastOne() {
      final String query = "MATCH (n:X) RETURN max(n.p) AS c";
      assertThat(answer(query)).isEqualTo(List.of((long) NODES - 1));
      assertThat(profile(query)).as("the statement must be served by the index").contains("FROM INDEX");

      final TypeIndex index = (TypeIndex) database.getSchema().getIndexByName("i1");
      final IndexInternal subIndex = index.getIndexesOnBuckets()[0];
      final AtomicInteger changes = new AtomicInteger();
      final AfterRecordReadListener churn = record -> {
        if (((Number) ((Document) record).get("p")).intValue() != NODES - 1)
          return record;
        index.removeIndexOnBucket(subIndex);
        index.addIndexOnBucket(subIndex);
        changes.incrementAndGet();
        // filtered away: the greatest value the reader sees is the one below it
        return null;
      };
      final RecordEvents events = database.getSchema().getType("X").getEvents();
      events.registerListener(churn);
      try {
        assertThat(answer(query)).isEqualTo(List.of((long) NODES - 2));
      } finally {
        events.unregisterListener(churn);
      }
      assertThat(changes.get()).as("the index must have changed under every attempt").isGreaterThanOrEqualTo(3);
      assertThat(WithoutKeyIndexes.isActive()).as("the scope is left once the statement is read").isFalse();
      // planned on the index again
      assertThat(profile(query)).contains("FROM INDEX");
    }

    private String profile(final String query) {
      try (final ResultSet rs = database.query("opencypher", "PROFILE " + query)) {
        while (rs.hasNext())
          rs.next();
        return rs.getExecutionPlan().orElseThrow().prettyPrint(0, 2);
      }
    }

    private List<Object> answer(final String query) {
      try (final ResultSet rs = database.query("opencypher", query)) {
        final List<Object> rows = new ArrayList<>();
        while (rs.hasNext()) {
          final Object value = rs.next().getProperty("c");
          rows.add(value instanceof Number number ? (Object) number.longValue() : value);
        }
        return rows;
      }
    }
  }

  /**
   * Planned without the key indexes, a statement answers what a scan of its labels answers: the rows the data holds. Proven against
   * indexes that miss the entry of one record each, which the statement planned on them does not find, so each shape below is known
   * to read its index when it may, and known to read none in the scope.
   */
  // Regression: #15397
  @Nested
  class SameRowsAsTheIndexedPlan extends TestHelper {
    private static final int NODES = 1_000;

    /** A statement, the rows ({@code c} column) the data holds, and whether the plan on the indexes reads one. */
    private record Shape(String name, String query, List<Object> expected) {
      @Override
      public String toString() {
        return name;
      }
    }

    static Stream<Shape> shapes() {
      return Stream.of(
          new Shape("equality", "MATCH (n:L {p: 5}) RETURN count(n) AS c", List.of(10L)),
          new Shape("where equality", "MATCH (n:L) WHERE n.p = 5 RETURN count(n) AS c", List.of(10L)),
          new Shape("in list", "MATCH (n:L) WHERE n.p IN [4, 5] RETURN count(n) AS c", List.of(20L)),
          new Shape("range", "MATCH (n:L) WHERE n.p <= 5 RETURN count(n) AS c", List.of(60L)),
          new Shape("order by limit", "MATCH (n:L) WHERE n.p >= 5 RETURN n.p AS c ORDER BY n.p LIMIT 10",
              Collections.nCopies(10, 5L)),
          new Shape("chained equality", "UNWIND [5] AS x MATCH (n:L {p: x}) RETURN count(n) AS c", List.of(10L)),
          new Shape("optional match", "OPTIONAL MATCH (n:L {p: 5}) RETURN count(n) AS c", List.of(10L)),
          new Shape("min", "MATCH (n:X) RETURN min(n.p) AS c", List.of(0L)),
          new Shape("max", "MATCH (n:X) RETURN max(n.p) AS c", List.of((long) NODES - 1)),
          new Shape("composite whole key", "MATCH (n:M {a: 5, b: 3}) RETURN count(n) AS c", List.of(1L)),
          new Shape("composite prefix", "MATCH (n:M {a: 5}) RETURN count(n) AS c", List.of(10L)),
          new Shape("unique", "MATCH (n:U {k: 7}) RETURN n.k AS c", List.of(7L)),
          new Shape("hash", "MATCH (n:H {h: 7}) RETURN count(n) AS c", List.of(1L)),
          new Shape("unique keyed hop", "MATCH (a:U {k: 7})-[:S]->(b:U {k: 8}) RETURN count(*) AS c", List.of(1L)),
          new Shape("relationship", "MATCH ()-[r:R {w: 7}]->() RETURN count(r) AS c", List.of(10L)),
          new Shape("relationship, cost-based", "MATCH (a:L)-[r:R]->(b:L) WHERE r.w = 7 RETURN count(r) AS c", List.of(10L)),
          // L 5, 105, 205, 305 and 405 have a relationship R
          new Shape("pattern comprehension", "MATCH (a:A) RETURN size([(n:L {p: a.x})-[:R]->(m) | m]) AS c", List.of(5L)),
          new Shape("exists subquery", "MATCH (a:A) WHERE EXISTS { MATCH (n:L {p: a.x}) WHERE n.id = 5 } RETURN count(a) AS c",
              List.of(1L)),
          new Shape("label disjunction", "MATCH (n:L|X) WHERE n.p = 5 RETURN count(n) AS c", List.of(11L)),
          // the types of an unlabelled node are sought through the index each has
          new Shape("unlabelled equality", "MATCH (n {k: 7}) RETURN n.k AS c", List.of(7L)),
          new Shape("range from the input row", "UNWIND [5] AS x MATCH (n:L) WHERE n.p <= x RETURN count(n) AS c", List.of(60L)),
          new Shape("join of two parts", "MATCH (a:A), (n:L) WHERE n.p = a.x RETURN count(n) AS c", List.of(10L)));
    }

    @Override
    protected void beginTest() {
      database.getSchema().createVertexType("A");
      database.getSchema().createVertexType("L").createProperty("p", Type.INTEGER);
      database.getSchema().createVertexType("X").createProperty("p", Type.INTEGER);
      database.getSchema().createVertexType("M").createProperty("a", Type.INTEGER);
      database.getSchema().getType("M").createProperty("b", Type.INTEGER);
      database.getSchema().createVertexType("U").createProperty("k", Type.INTEGER);
      database.getSchema().createVertexType("H").createProperty("h", Type.INTEGER);
      database.getSchema().createEdgeType("R").createProperty("w", Type.INTEGER);
      database.getSchema().createEdgeType("S");
      database.transaction(() -> {
        database.newVertex("A").set("x", 5).save();
        final List<MutableVertex> nodes = new ArrayList<>(NODES);
        final List<MutableVertex> keyed = new ArrayList<>(100);
        for (int i = 0; i < NODES; i++) {
          final MutableVertex vertex = database.newVertex("L").set("id", i).set("p", i % 100);
          vertex.save();
          nodes.add(vertex);
          database.newVertex("X").set("p", i).save();
          // a = 0..99, b = 0..9: every (a, b) pair once
          database.newVertex("M").set("a", i % 100).set("b", i / 100).save();
          if (i < 100) {
            final MutableVertex unique = database.newVertex("U").set("k", i);
            unique.save();
            keyed.add(unique);
            database.newVertex("H").set("h", i).save();
          }
        }
        for (int i = 0; i < 500; i++)
          nodes.get(i).newEdge("R", nodes.get(i + 1), "w", i % 50).save();
        for (int i = 0; i < 99; i++)
          keyed.get(i).newEdge("S", keyed.get(i + 1)).save();
      });
      database.command("opencypher", "CREATE INDEX il FOR (n:L) ON (n.p)");
      database.command("opencypher", "CREATE INDEX ix FOR (n:X) ON (n.p)");
      database.command("opencypher", "CREATE INDEX im FOR (n:M) ON (n.a, n.b)");
      database.command("sql", "CREATE INDEX ON U (k) UNIQUE");
      database.command("sql", "CREATE INDEX ON H (h) UNIQUE_HASH");
      database.command("opencypher", "CREATE INDEX ir FOR ()-[r:R]-() ON (r.w)");

      // Each index misses the entry of one record the answers need: the record stays, only the index no longer finds it
      hideEntry("il", "MATCH (n:L {id: 5}) RETURN n AS e", 5);
      hideEntry("ix", "MATCH (n:X) WHERE n.p = 0 RETURN n AS e", 0);
      hideEntry("ix", "MATCH (n:X) WHERE n.p = " + (NODES - 1) + " RETURN n AS e", NODES - 1);
      hideEntry("im", "MATCH (n:M) WHERE n.a = 5 AND n.b = 3 RETURN n AS e", 5, 3);
      hideEntry("U[k]", "MATCH (n:U) WHERE n.k = 7 RETURN n AS e", 7);
      hideEntry("H[h]", "MATCH (n:H) WHERE n.h = 7 RETURN n AS e", 7);
      hideEntry("ir", "MATCH ()-[r:R]->() WHERE r.w = 7 RETURN r AS e LIMIT 1", 7);
    }

    /** The indexes miss entries on purpose: the check of the database would report them. */
    @Override
    protected boolean isCheckingDatabaseIntegrity() {
      return false;
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("shapes")
    void aStatementPlannedWithoutKeyIndexesAnswersWhatTheDataHolds(final Shape shape) {
      assertThat(answer(shape.query())).as("planned on the indexes, which miss an entry: the shape must read one")
          .isNotEqualTo(shape.expected());

      WithoutKeyIndexes.enter();
      try {
        assertThat(answer(shape.query())).as("planned without the key indexes").isEqualTo(shape.expected());
      } finally {
        WithoutKeyIndexes.exit();
      }

      // the plan of the scope was not cached: the statement is planned on the indexes again
      assertThat(answer(shape.query())).isNotEqualTo(shape.expected());
    }

    @Test
    void aTextIndexIsStillReadWithoutTheKeyIndexes() {
      database.getSchema().createVertexType("D");
      database.transaction(() -> {
        for (int i = 0; i < 20; i++)
          database.newVertex("D").set("body", (i % 4 == 0 ? "hello " : "world ") + i).save();
      });
      database.command("opencypher", "CREATE TEXT INDEX tix FOR (n:D) ON (n.body)");
      final String query = "MATCH (n:D) WHERE n.body CONTAINS 'llo' RETURN count(n) AS c";

      WithoutKeyIndexes.enter();
      try {
        assertThat(answer(query)).isEqualTo(List.of(5L));
        assertThat(profile(query)).contains("NodeTextIndexSearch");
      } finally {
        WithoutKeyIndexes.exit();
      }
    }

    private void hideEntry(final String indexName, final String holderQuery, final Object... key) {
      final Identifiable holder;
      try (final ResultSet rs = database.query("opencypher", holderQuery)) {
        assertThat(rs.hasNext()).as(holderQuery).isTrue();
        holder = rs.next().getProperty("e");
      }
      final Index index = database.getSchema().getIndexByName(indexName);
      database.transaction(() -> index.remove(key, holder));
    }

    private List<Object> answer(final String query) {
      try (final ResultSet rs = database.query("opencypher", query)) {
        final List<Object> rows = new ArrayList<>();
        while (rs.hasNext()) {
          final Object value = rs.next().getProperty("c");
          // a count, a max and a stored integer are different Java numbers of the same value
          rows.add(value instanceof Number number ? (Object) number.longValue() : value);
        }
        return rows;
      }
    }

    private String profile(final String query) {
      try (final ResultSet rs = database.query("opencypher", "PROFILE " + query)) {
        while (rs.hasNext())
          rs.next();
        return rs.getExecutionPlan().orElseThrow().prettyPrint(0, 2);
      }
    }
  }
}
