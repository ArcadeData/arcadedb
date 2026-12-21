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
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.event.AfterRecordUpdateListener;
import com.arcadedb.exception.DuplicatedKeyException;
import com.arcadedb.exception.InvalidPropertyTypeException;
import com.arcadedb.graph.Edge;
import com.arcadedb.graph.Vertex;
import com.arcadedb.query.opencypher.executor.CypherValues;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.utility.StallAwareStopwatch;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Regression tests for the writes of MERGE: ON CREATE SET / ON MATCH SET actions, a SET after a MERGE, the numeric kind a
 * repeated write keeps, the number of record writes per merged row and SET of a label at scale.
 * <p>
 * Each nested class holds the regression tests of one GitHub issue, named in its Javadoc.
 */
class CypherMergeSetRegressionTest {
  /**
   * Regression tests for issue #12981: a MERGE action ({@code ON MATCH SET} / {@code ON CREATE SET}) skips a write whose
   * value the record already holds (#4474). {@code CypherValues.equalValues} called a stored INTEGER {@code 1} and a
   * supplied FLOAT {@code 1.0} (and the converse) one value, so the write was dropped and the property kept its old
   * type: {@code n.x / 2} answered {@code 0} instead of {@code 0.5}. The identical plain {@code SET} writes.
   */
  @Nested
  class MergeActionNumericKind extends TestHelper {

    private Result single(final String query) {
      try (final ResultSet rs = database.query("opencypher", query)) {
        return rs.next();
      }
    }

    private void run(final String query) {
      database.transaction(() -> database.command("opencypher", query).close());
    }

    // Regression: #12981
    @Test
    void onMatchSetWritesAFloatOverAStoredInteger() {
      run("CREATE (:T {k: 1, x: 1})");
      run("MERGE (n:T {k: 1}) ON MATCH SET n.x = 1.0");

      final Result row = single("MATCH (n:T) RETURN valueType(n.x) AS t, n.x / 2 AS half");
      assertThat(row.<String>getProperty("t")).isEqualTo("FLOAT NOT NULL");
      assertThat(row.<Number>getProperty("half").doubleValue()).isEqualTo(0.5d);
    }

    // Regression: #12981
    @Test
    void onMatchSetWritesAnIntegerOverAStoredFloat() {
      run("CREATE (:T {k: 1, x: 1.0})");
      run("MERGE (n:T {k: 1}) ON MATCH SET n.x = 1");

      final Result row = single("MATCH (n:T) RETURN valueType(n.x) AS t, n.x / 2 AS half");
      assertThat(row.<String>getProperty("t")).isEqualTo("INTEGER NOT NULL");
      assertThat(row.<Number>getProperty("half").longValue()).isZero();
    }

    // Regression: #12981
    @Test
    void onCreateSetOverridesTheKindThePatternCreated() {
      run("MERGE (n:T {k: 1, x: 1}) ON CREATE SET n.x = 1.0");

      assertThat(single("MATCH (n:T) RETURN valueType(n.x) AS t").<String>getProperty("t")).isEqualTo("FLOAT NOT NULL");
    }

    // Regression: #12981
    @Test
    void aParameterOfTheOtherKindIsWrittenToo() {
      run("CREATE (:T {k: 1, x: 1})");
      database.transaction(() -> database.command("opencypher", "MERGE (n:T {k: 1}) ON MATCH SET n.x = $v", "v", 1.0d).close());

      assertThat(single("MATCH (n:T) RETURN valueType(n.x) AS t").<String>getProperty("t")).isEqualTo("FLOAT NOT NULL");
    }

    // Regression: #12981
    @Test
    void mergeActionAndPlainSetLeaveTheSameKind() {
      run("CREATE (:T {k: 1, x: 1})");
      run("MERGE (n:T {k: 1}) ON MATCH SET n.x = 1.0");
      final String afterMerge = single("MATCH (n:T) RETURN valueType(n.x) AS t").getProperty("t");

      run("MATCH (n:T) SET n.x = 1");
      run("MATCH (n:T) SET n.x = 1.0");
      assertThat(single("MATCH (n:T) RETURN valueType(n.x) AS t").<String>getProperty("t")).isEqualTo(afterMerge);
    }

    // Regression: #12981
    /** The kinds the no-op decision tells apart: every width of an integer is one kind, a float or a decimal the other. */
    @Test
    void equalValuesComparesNumbersWithinOneKind() {
      assertThat(CypherValues.equalValues(1, 1L)).isTrue();
      assertThat(CypherValues.equalValues((short) 1, BigInteger.ONE)).isTrue();
      assertThat(CypherValues.equalValues(BigInteger.ONE, 1L)).isTrue();
      assertThat(CypherValues.equalValues(1.0f, 1.0d)).isTrue();
      assertThat(CypherValues.equalValues(BigDecimal.ONE, 1.0d)).isTrue();

      assertThat(CypherValues.equalValues(1L, 1.0d)).isFalse();
      assertThat(CypherValues.equalValues(1.0d, 1L)).isFalse();
      assertThat(CypherValues.equalValues(BigInteger.ONE, 1.0d)).isFalse();
      assertThat(CypherValues.equalValues(1, BigDecimal.ONE)).isFalse();
      assertThat(CypherValues.equalValues(0.0d, -0.0d)).as("#9618 still holds").isFalse();
    }

    // Regression: #12981
    /**
     * The #4474 optimisation must survive the fix: re-asserting a value of the same kind, or an integral value of another
     * width, is still no write, and so is a number written into a property DECLARED as the other kind, which stores it as
     * that kind anyway.
     */
    @Test
    void reassertingTheSameValueStillDoesNotWrite() {
      database.command("sql", "CREATE VERTEX TYPE D");
      database.command("sql", "CREATE PROPERTY D.k INTEGER");
      database.command("sql", "CREATE PROPERTY D.price DOUBLE");
      database.command("sql", "CREATE PROPERTY D.count LONG");
      run("CREATE (:D {k: 1, price: 1.5, count: 2})");
      run("CREATE (:T {k: 1, x: 1, y: 2.5})");

      final AtomicInteger updates = new AtomicInteger();
      final AfterRecordUpdateListener listener = record -> updates.incrementAndGet();
      database.getSchema().getType("D").getEvents().registerListener(listener);
      database.getSchema().getType("T").getEvents().registerListener(listener);
      try {
        run("MERGE (n:T {k: 1}) ON MATCH SET n.x = 1, n.y = 2.5");
        run("MERGE (n:D {k: 1}) ON MATCH SET n.price = 1.5, n.count = 2");
        database.transaction(
            () -> database.command("opencypher", "MERGE (n:D {k: 1}) ON MATCH SET n.count = $c", "c", 2).close());
        assertThat(updates.get()).as("same value, same kind: no write").isZero();

        run("MERGE (n:D {k: 1}) ON MATCH SET n.price = 2");
        run("MERGE (n:D {k: 1}) ON MATCH SET n.price = 2");
        assertThat(updates.get()).as("a new value is written once, its repeat is not").isEqualTo(1);

        run("MERGE (n:T {k: 1}) ON MATCH SET n.x = 1.0");
        assertThat(updates.get()).as("a value of the other kind is written").isEqualTo(2);
      } finally {
        database.getSchema().getType("D").getEvents().unregisterListener(listener);
        database.getSchema().getType("T").getEvents().unregisterListener(listener);
      }
    }
  }

  /**
   * Regression test for GitHub issue #8735: {@code MERGE (v:V {id: r.id}) ON CREATE SET v.name = r.name} saved the new
   * vertex with {@code id} only and then applied the {@code ON CREATE SET} as a second write, so every new node was
   * written twice and the second write grew the record inside its page. A new node is now written once, with the
   * {@code ON CREATE SET} properties already on it.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class MergeOnCreateSetSingleWrite extends TestHelper {
    private static long updates(final Database db) {
      return ((Number) db.getStats().get("updateRecord")).longValue();
    }

    private static List<Map<String, Object>> rows(final int from, final int to) {
      final List<Map<String, Object>> rows = new ArrayList<>();
      for (int i = from; i < to; i++)
        rows.add(Map.of("id", (long) i, "name", "n" + i));
      return rows;
    }

    // Regression: #8735
    @Test
    void onCreateSetWritesEachNewNodeOnce() {
      database.transaction(() -> {
        final long before = updates(database);
        database.command("opencypher", "UNWIND $rows AS r MERGE (v:V8735 {id: r.id}) ON CREATE SET v.name = r.name",
            Map.of("rows", rows(0, 50))).close();
        assertThat(updates(database) - before).isZero();
      });

      try (final ResultSet rs = database.query("opencypher", "MATCH (v:V8735) WHERE v.name = 'n' + toString(v.id) RETURN count(v) AS c")) {
        assertThat(((Number) rs.next().getProperty("c")).longValue()).isEqualTo(50L);
      }
    }

    // Regression: #8735
    @Test
    void onCreateSetValuesAreStoredAndOnMatchIsUntouched() {
      database.command("opencypher", "UNWIND $rows AS r MERGE (v:V8735b {id: r.id}) ON CREATE SET v.name = r.name, v.created = true",
          Map.of("rows", rows(0, 3))).close();
      database.command("opencypher",
          "UNWIND $rows AS r MERGE (v:V8735b {id: r.id}) ON CREATE SET v.name = 'again', v.created = true ON MATCH SET v.seen = 1",
          Map.of("rows", rows(2, 5))).close();

      try (final ResultSet rs = database.query("opencypher", "MATCH (v:V8735b) RETURN v ORDER BY v.id")) {
        final List<Vertex> vs = new ArrayList<>();
        while (rs.hasNext())
          vs.add(rs.next().getVertex().get());
        assertThat(vs).hasSize(5);
        assertThat(vs.get(0).get("name")).isEqualTo("n0");
        assertThat(vs.get(0).get("seen")).isNull();
        assertThat(vs.get(2).get("name")).isEqualTo("n2");
        assertThat(vs.get(2).get("seen")).isEqualTo(1L);
        assertThat(vs.get(3).get("name")).isEqualTo("again");
        assertThat(vs.get(3).get("created")).isEqualTo(true);
        assertThat(vs.get(3).get("seen")).isNull();
      }
    }

    // Regression: #8735
    @Test
    void onCreateSetOverridesPatternProperty() {
      try (final ResultSet rs = database.command("opencypher",
          "MERGE (v:V8735c {id: 1, name: 'pattern'}) ON CREATE SET v.name = 'set', v.other = 2 RETURN v")) {
        final Vertex v = rs.next().getVertex().get();
        assertThat(v.get("name")).isEqualTo("set");
        assertThat(v.get("other")).isEqualTo(2L);
      }
    }

    // Regression: #8735
    @Test
    void onCreateSetReadingTheNewNodeStillSeesItsPreClauseValues() {
      try (final ResultSet rs = database.command("opencypher",
          "MERGE (v:V8735d {id: 1}) ON CREATE SET v.a = v.id + 10, v.b = v.a RETURN v")) {
        final Vertex v = rs.next().getVertex().get();
        assertThat(v.get("a")).isEqualTo(11L);
        assertThat(v.has("b")).isFalse();
      }
    }

    // Regression: #8735
    @Test
    void onCreateSetToNullStoresNothing() {
      try (final ResultSet rs = database.command("opencypher",
          "MERGE (v:V8735e {id: 1}) ON CREATE SET v.name = null RETURN v")) {
        assertThat(rs.next().getVertex().get().has("name")).isFalse();
      }
    }

    // Regression: #8735
    @Test
    void onCreateSetLabelStillWorks() {
      try (final ResultSet rs = database.command("opencypher",
          "MERGE (v:V8735f {id: 1}) ON CREATE SET v:Extra8735, v.name = 'x' RETURN labels(v) AS l, v.name AS n")) {
        final Result r = rs.next();
        assertThat(r.<List<String>>getProperty("l")).contains("V8735f", "Extra8735");
        assertThat((String) r.getProperty("n")).isEqualTo("x");
      }
    }

    // Regression: #8735
    @Test
    void duplicateKeyInsideOneBatchStillMatches() {
      final List<Map<String, Object>> rows = new ArrayList<>(rows(0, 5));
      rows.addAll(rows(0, 5));
      database.command("opencypher", "UNWIND $rows AS r MERGE (v:V8735g {id: r.id}) ON CREATE SET v.name = r.name",
          Map.of("rows", rows)).close();
      try (final ResultSet rs = database.query("opencypher", "MATCH (v:V8735g) RETURN count(v) AS c")) {
        assertThat(((Number) rs.next().getProperty("c")).longValue()).isEqualTo(5L);
      }
    }

    // Regression: #8735
    @Test
    void statisticsCountEveryAssignedProperty() {
      assertThat(propertiesSet("MERGE (v:V8735h {id: 1}) ON CREATE SET v.name = 'x', v.other = 2")).isEqualTo(3);
      // an assignment over a pattern property still counts, as it did when the SET was a separate write
      assertThat(propertiesSet("MERGE (v:V8735i {id: 1, name: 'p'}) ON CREATE SET v.name = 's'")).isEqualTo(3);
    }

    // Regression: #8735
    @Test
    void setRightAfterMergeWritesEachNewNodeOnceAndStillUpdatesMatchedOnes() {
      database.command("opencypher", "UNWIND $rows AS r MERGE (v:V8735j {id: r.id}) SET v.name = r.name", Map.of("rows", rows(0, 20))).close();
      database.transaction(() -> {
        final long before = updates(database);
        database.command("opencypher", "UNWIND $rows AS r MERGE (v:V8735j {id: r.id}) SET v.name = r.name",
            Map.of("rows", rows(100, 150))).close();
        assertThat(updates(database) - before).isZero();
      });

      // the same keys again: every node matches, and the SET still rewrites them
      database.command("opencypher", "UNWIND $rows AS r MERGE (v:V8735j {id: r.id}) SET v.name = 'again'", Map.of("rows", rows(0, 20))).close();
      try (final ResultSet rs = database.query("opencypher", "MATCH (v:V8735j) WHERE v.name = 'again' RETURN count(v) AS c")) {
        assertThat(((Number) rs.next().getProperty("c")).longValue()).isEqualTo(20L);
      }
      try (final ResultSet rs = database.query("opencypher", "MATCH (v:V8735j) RETURN count(v) AS c")) {
        assertThat(((Number) rs.next().getProperty("c")).longValue()).isEqualTo(70L);
      }
    }

    // Regression: #8735
    @Test
    void setAfterMergeRunsAfterOnCreateAndOnMatchSet() {
      database.command("opencypher", "MERGE (v:V8735k {id: 1}) ON CREATE SET v.name = 'created', v.a = 1 SET v.name = 'final'").close();
      database.command("opencypher", "MERGE (v:V8735k {id: 1}) ON MATCH SET v.a = 2 SET v.b = 3").close();
      try (final ResultSet rs = database.query("opencypher", "MATCH (v:V8735k) RETURN v")) {
        final Vertex v = rs.next().getVertex().get();
        assertThat(v.get("name")).isEqualTo("final");
        assertThat(v.get("a")).isEqualTo(2L);
        assertThat(v.get("b")).isEqualTo(3L);
      }
    }

    // Regression: #8735
    @Test
    void setAfterMergeThatReadsTheNodeIsNotFolded() {
      database.command("opencypher", "UNWIND [1, 2, 3] AS i MERGE (v:V8735l {id: 1}) SET v.n = coalesce(v.n, 0) + i").close();
      try (final ResultSet rs = database.query("opencypher", "MATCH (v:V8735l) RETURN v.n AS n")) {
        assertThat(rs.next().<Long>getProperty("n")).isEqualTo(6L);
      }
    }

    // Regression: #8735
    @Test
    void setAfterCreateWritesEachNewNodeOnce() {
      database.transaction(() -> {
        final long before = updates(database);
        database.command("opencypher", "UNWIND $rows AS r CREATE (v:V8735m {id: r.id}) SET v.name = r.name", Map.of("rows", rows(0, 50))).close();
        assertThat(updates(database) - before).isZero();
      });
      try (final ResultSet rs = database.query("opencypher", "MATCH (v:V8735m) WHERE v.name = 'n' + toString(v.id) RETURN count(v) AS c")) {
        assertThat(((Number) rs.next().getProperty("c")).longValue()).isEqualTo(50L);
      }
    }

    // Regression: #8735
    @Test
    void setAfterCreateKeepsEveryOtherShape() {
      // reads another node the same CREATE makes, targets a matched node, and mixes a property with a label
      database.command("opencypher", "CREATE (a:V8735n {id: 1}), (b:V8735n {id: 2}) SET a.peer = b.id, b.peer = a.id").close();
      try (final ResultSet rs = database.query("opencypher", "MATCH (v:V8735n) RETURN v.id AS id, v.peer AS peer ORDER BY id")) {
        assertThat(rs.next().<Number>getProperty("peer").longValue()).isEqualTo(2L);
        assertThat(rs.next().<Number>getProperty("peer").longValue()).isEqualTo(1L);
      }

      database.command("opencypher", "CREATE (a:V8735o {id: 1})").close();
      database.command("opencypher", "MATCH (m:V8735o) CREATE (a:V8735p {id: 2}) SET m.touched = true, a.name = 'x'").close();
      database.command("opencypher", "CREATE (c:V8735q {id: 3}) SET c:Extra8735q, c.name = 'y'").close();
      try (final ResultSet rs = database.query("opencypher",
          "MATCH (m:V8735o), (a:V8735p), (c:Extra8735q) RETURN m.touched AS t, a.name AS an, c.name AS cn")) {
        final Result r = rs.next();
        assertThat(r.<Boolean>getProperty("t")).isTrue();
        assertThat(r.<String>getProperty("an")).isEqualTo("x");
        assertThat(r.<String>getProperty("cn")).isEqualTo("y");
      }
    }

    // Regression: #8735
    @Test
    void setAfterCreateCountsStatistics() {
      assertThat(propertiesSet("CREATE (v:V8735r {id: 1}) SET v.name = 'x', v.other = 2")).isEqualTo(3);
    }

    // Regression: #8735
    @Test
    void absorbedSetOnADuplicateKeyInsideOneBatchStillMatches() {
      final List<Map<String, Object>> rows = new ArrayList<>(rows(0, 5));
      rows.addAll(rows(0, 5));
      database.command("opencypher", "UNWIND $rows AS r MERGE (v:V8735s {id: r.id}) SET v.name = r.name", Map.of("rows", rows)).close();
      try (final ResultSet rs = database.query("opencypher", "MATCH (v:V8735s) RETURN count(v) AS c, count(v.name) AS n")) {
        final Result r = rs.next();
        assertThat(r.<Long>getProperty("c")).isEqualTo(5L);
        assertThat(r.<Long>getProperty("n")).isEqualTo(5L);
      }
    }

    // Regression: #8735
    @Test
    void manyMatchedNodesAreStillUpdatedByAnAbsorbedSet() {
      database.command("opencypher", "UNWIND $rows AS r MERGE (v:V8735t {id: r.id})", Map.of("rows", rows(0, 300))).close();
      database.command("opencypher", "UNWIND $rows AS r MERGE (v:V8735t {id: r.id}) SET v.name = r.name", Map.of("rows", rows(0, 300))).close();
      try (final ResultSet rs = database.query("opencypher", "MATCH (v:V8735t) RETURN count(v.name) AS n")) {
        assertThat(rs.next().<Long>getProperty("n")).isEqualTo(300L);
      }
    }

    // Regression: #8735
    @Test
    void setAfterCreateOnAPathKeepsWorking() {
      database.command("opencypher", "CREATE (a:V8735u {id: 1}), (a)-[:R8735]->(b:V8735u {id: 2}) SET a.x = 1").close();
      // the validator refuses naming a node again in the same CREATE, which is what keeps a path node from being folded
      assertThatThrownBy(() -> database.command("opencypher", "CREATE (a)-[:R8735]->(b:V8735u {id: 4}), (a:V8735u {id: 3}) SET a.x = 3").close())
          .hasMessageContaining("already");
      try (final ResultSet rs = database.query("opencypher", "MATCH (v:V8735u) WHERE v.x IS NOT NULL RETURN v.id AS id ORDER BY id")) {
        assertThat(rs.next().<Number>getProperty("id").longValue()).isEqualTo(1L);
        assertThat(rs.hasNext()).isFalse();
      }
    }

    // Regression: #8735
    @Test
    void aUniqueIndexAndAMandatoryPropertySeeTheFinalValues() {
      database.command("sql", "CREATE VERTEX TYPE V8735w");
      database.command("sql", "CREATE PROPERTY V8735w.id LONG");
      database.command("sql", "CREATE PROPERTY V8735w.code STRING (mandatory true)");
      database.command("sql", "CREATE INDEX ON V8735w (id) UNIQUE");
      database.command("opencypher", "MERGE (v:V8735w {id: 1}) ON CREATE SET v.code = 'a', v.id = 5").close();
      database.command("opencypher", "MERGE (v:V8735w {id: 2}) SET v.code = 'b'").close();
      try (final ResultSet rs = database.query("opencypher", "MATCH (v:V8735w) RETURN v.id AS id, v.code AS code ORDER BY code")) {
        assertThat(rs.next().<Number>getProperty("id").longValue()).isEqualTo(5L);
        assertThat(rs.next().<String>getProperty("code")).isEqualTo("b");
      }
    }

    // Regression: #8735
    @Test
    void foldedAndUnfoldedPathsStoreTheSameValuesAndCountTheSame() {
      // v.a = v.id + 0 reads the node, so it takes the unfolded path; both must agree with the folded one
      final int folded = propertiesSet("MERGE (v:V8735x {id: 1}) ON CREATE SET v.name = 'x', v.n = 2");
      final int unfolded = propertiesSet("MERGE (v:V8735y {id: 1}) ON CREATE SET v.name = 'x', v.n = v.id + 1");
      assertThat(folded).isEqualTo(unfolded);
    }

    // Regression: #8735
    @Test
    void onCreateSetToNullRemovesAPatternPropertyAndCountsIt() {
      assertThat(propertiesSet("MERGE (v:V8735z {id: 1, name: 'p'}) ON CREATE SET v.name = null")).isEqualTo(3);
      try (final ResultSet rs = database.query("opencypher", "MATCH (v:V8735z) RETURN v")) {
        assertThat(rs.next().getVertex().get().has("name")).isFalse();
      }
    }

    // Regression: #8735
    @Test
    void aCollidingUniqueValueAssignedByAnAbsorbedSetStillFails() {
      database.command("sql", "CREATE VERTEX TYPE V8735aa");
      database.command("sql", "CREATE PROPERTY V8735aa.id LONG");
      database.command("sql", "CREATE PROPERTY V8735aa.code STRING");
      database.command("sql", "CREATE INDEX ON V8735aa (code) UNIQUE");
      database.command("opencypher", "MERGE (v:V8735aa {id: 1}) SET v.code = 'same'").close();
      assertThatThrownBy(() -> database.command("opencypher", "MERGE (v:V8735aa {id: 2}) SET v.code = 'same'").close())
          .hasRootCauseInstanceOf(DuplicatedKeyException.class);
    }

    // Regression: #8735
    @Test
    void aNonUniquePatternMatchingSeveralNodesAppliesTheAbsorbedSetToEachOnce() {
      database.command("opencypher", "UNWIND range(1, 4) AS i CREATE (:V8735bb {grp: 1, n: i})").close();
      database.command("opencypher", "MERGE (v:V8735bb {grp: 1}) SET v.seen = coalesce($p, 0) + 1", Map.of("p", 4)).close();
      try (final ResultSet rs = database.query("opencypher", "MATCH (v:V8735bb) RETURN count(v) AS c, sum(v.seen) AS s")) {
        final Result r = rs.next();
        assertThat(r.<Long>getProperty("c")).isEqualTo(4L);
        assertThat(r.<Number>getProperty("s").longValue()).isEqualTo(20L);
      }
    }

    // Regression: #8735
    @Test
    void parameterAndFunctionValuesAreFolded() {
      database.transaction(() -> {
        final long before = updates(database);
        database.command("opencypher", "MERGE (v:V8735cc {id: 1}) SET v.p = $p, v.ts = timestamp(), v.t = toUpper('x')", Map.of("p", 7)).close();
        assertThat(updates(database) - before).isZero();
      });
      try (final ResultSet rs = database.query("opencypher", "MATCH (v:V8735cc) RETURN v.p AS p, v.ts AS ts, v.t AS t")) {
        final Result r = rs.next();
        assertThat(r.<Number>getProperty("p").longValue()).isEqualTo(7L);
        assertThat(r.<Object>getProperty("ts")).isNotNull();
        assertThat(r.<String>getProperty("t")).isEqualTo("X");
      }
      // a function whose argument is the node reads it, so it is not folded and still sees the node
      database.command("opencypher", "MERGE (v:V8735dd {id: 1}) SET v.self = id(v) IS NOT NULL").close();
      try (final ResultSet rs = database.query("opencypher", "MATCH (v:V8735dd) RETURN v.self AS s")) {
        assertThat(rs.next().<Boolean>getProperty("s")).isTrue();
      }
    }

    // Regression: #8735
    @Test
    void aSetOfTheMergeKeyRunsAfterTheMergeOfEveryRow() {
      database.command("opencypher", "UNWIND [1, 2] AS i MERGE (v:V8735ee {k: 'a'}) SET v.k = 'b'").close();
      try (final ResultSet rs = database.query("opencypher", "MATCH (v:V8735ee) RETURN count(v) AS c")) {
        // the SET writes the key the MERGE matches on, so it runs after the MERGE of every row (issue #10889, Neo4j's Eager):
        // row 1 creates {k: 'a'}, row 2 finds it, then both rows set k = 'b' on that one node
        assertThat(rs.next().<Long>getProperty("c")).isEqualTo(1L);
      }
    }

    private int propertiesSet(final String cypher) {
      try (final ResultSet rs = database.command("opencypher", cypher)) {
        while (rs.hasNext())
          rs.next();
        return rs.getStatistics().orElseThrow().getPropertiesSet();
      }
    }
  }

  /**
   * Regression test for GitHub issue #11691: a MERGE with several ON MATCH SET (or ON CREATE SET) clauses kept only the
   * last one, silently dropping the earlier assignments. Every clause must be applied, in order.
   */
  @Nested
  class MergeRepeatedActions {
    private Database database;

    @BeforeEach
    void setUp() {
      database = new DatabaseFactory("./target/databases/cypher-merge-repeated-actions-11691").create();
      database.getSchema().createVertexType("Node");
      database.transaction(() -> database.command("opencypher", "CREATE (:Node {id:3, v:3, s:'c', b:true})"));
    }

    @AfterEach
    void tearDown() {
      if (database != null)
        database.drop();
    }

    private Result single(final String query) {
      final Result[] holder = new Result[1];
      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher", query)) {
          assertThat(rs.hasNext()).isTrue();
          holder[0] = rs.next();
          assertThat(rs.hasNext()).isFalse();
        }
      });
      return holder[0];
    }

    private Result node(final int id) {
      try (final ResultSet rs = database.query("opencypher", "MATCH (n:Node {id:$id}) RETURN n.v AS v, n.s AS s, n.b AS b", "id", id)) {
        return rs.next();
      }
    }

    // Regression: #11691
    @Test
    void twoOnMatchClausesAreBothApplied() {
      final Result r = single("MATCH (y:Node {id:3}) MERGE (z:Node {id:3}) ON MATCH SET z.v = 10 ON MATCH SET z.s = 'updated' RETURN z.v AS v, z.s AS s");
      assertThat(r.<Number>getProperty("v").intValue()).isEqualTo(10);
      assertThat(r.<String>getProperty("s")).isEqualTo("updated");
      assertThat(node(3).<Number>getProperty("v").intValue()).isEqualTo(10);
      assertThat(node(3).<String>getProperty("s")).isEqualTo("updated");
    }

    // Regression: #11691
    @Test
    void threeOnMatchClausesAreAllAppliedInOrder() {
      final Result r = single(
          "MERGE (z:Node {id:3}) ON MATCH SET z.v = 10 ON MATCH SET z.s = 'updated' ON MATCH SET z.b = false, z.v = 11 RETURN z.v AS v, z.s AS s, z.b AS b");
      assertThat(r.<Number>getProperty("v").intValue()).isEqualTo(11);
      assertThat(r.<String>getProperty("s")).isEqualTo("updated");
      assertThat(r.<Boolean>getProperty("b")).isFalse();
      final Result stored = node(3);
      assertThat(stored.<Number>getProperty("v").intValue()).isEqualTo(11);
      assertThat(stored.<Boolean>getProperty("b")).isFalse();
    }

    // Regression: #11691
    @Test
    void repeatedOnCreateClausesAreAllApplied() {
      final Result r = single(
          "MERGE (z:Node {id:4}) ON CREATE SET z.v = 1 ON CREATE SET z.s = 'new' ON CREATE SET z.v = 2 RETURN z.v AS v, z.s AS s");
      assertThat(r.<Number>getProperty("v").intValue()).isEqualTo(2);
      assertThat(r.<String>getProperty("s")).isEqualTo("new");
      assertThat(node(4).<Number>getProperty("v").intValue()).isEqualTo(2);
      assertThat(node(4).<String>getProperty("s")).isEqualTo("new");
    }

    // Regression: #11691
    @Test
    void interleavedActionsApplyOnlyTheMatchingBranch() {
      final String query = "MERGE (z:Node {id:$id}) ON CREATE SET z.v = 1 ON MATCH SET z.v = 100 ON CREATE SET z.s = 'created' ON MATCH SET z.s = 'matched' RETURN z.v AS v, z.s AS s";
      final Result[] holder = new Result[1];
      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher", query, "id", 5)) {
          holder[0] = rs.next();
        }
      });
      assertThat(holder[0].<Number>getProperty("v").intValue()).isEqualTo(1);
      assertThat(holder[0].<String>getProperty("s")).isEqualTo("created");

      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher", query, "id", 5)) {
          holder[0] = rs.next();
        }
      });
      assertThat(holder[0].<Number>getProperty("v").intValue()).isEqualTo(100);
      assertThat(holder[0].<String>getProperty("s")).isEqualTo("matched");
    }

    // Regression: #11691
    @Test
    void commaSeparatedSingleClauseControl() {
      final Result r = single("MATCH (y:Node {id:3}) MERGE (z:Node {id:3}) ON MATCH SET z.v = 10, z.s = 'updated' RETURN z.v AS v, z.s AS s");
      assertThat(r.<Number>getProperty("v").intValue()).isEqualTo(10);
      assertThat(r.<String>getProperty("s")).isEqualTo("updated");
    }

    // Regression: #11691
    @Test
    void laterOnMatchClauseReadsTheWriteOfAnEarlierOne() {
      final Result r = single("MERGE (z:Node {id:3}) ON MATCH SET z.v = 10 ON MATCH SET z.v = z.v + 1 RETURN z.v AS v");
      assertThat(r.<Number>getProperty("v").intValue()).isEqualTo(11);
      assertThat(node(3).<Number>getProperty("v").intValue()).isEqualTo(11);
    }

    // Regression: #11691
    @Test
    void laterOnCreateClauseReadsTheWriteOfAnEarlierOne() {
      final Result r = single("MERGE (z:Node {id:4}) ON CREATE SET z.v = 10 ON CREATE SET z.v = z.v + 1 RETURN z.v AS v");
      assertThat(r.<Number>getProperty("v").intValue()).isEqualTo(11);
      assertThat(node(4).<Number>getProperty("v").intValue()).isEqualTo(11);
    }

    // Regression: #11691
    @Test
    void itemsOfOneClauseStillReadTheValuesFromBeforeIt() {
      // Control: within a single SET clause the items are simultaneous, so z.v + 1 reads the matched value 3
      final Result r = single("MERGE (z:Node {id:3}) ON MATCH SET z.v = 10, z.w = z.v + 1 RETURN z.v AS v, z.w AS w");
      assertThat(r.<Number>getProperty("v").intValue()).isEqualTo(10);
      assertThat(r.<Number>getProperty("w").intValue()).isEqualTo(4);
    }

    // Regression: #11691
    @Test
    void repeatedOnCreateClausesFollowedByPlainSetOnCreatedRow() {
      final Result r = single(
          "MERGE (z:Node {id:6}) ON CREATE SET z.v = 1 ON CREATE SET z.s = 'new' SET z.b = false RETURN z.v AS v, z.s AS s, z.b AS b");
      assertThat(r.<Number>getProperty("v").intValue()).isEqualTo(1);
      assertThat(r.<String>getProperty("s")).isEqualTo("new");
      assertThat(r.<Boolean>getProperty("b")).isFalse();
      final Result stored = node(6);
      assertThat(stored.<Number>getProperty("v").intValue()).isEqualTo(1);
      assertThat(stored.<String>getProperty("s")).isEqualTo("new");
      assertThat(stored.<Boolean>getProperty("b")).isFalse();
    }

    // Regression: #11691
    @Test
    void repeatedOnCreateClausesFollowedByPlainSetOnMatchedRow() {
      final Result r = single(
          "MERGE (z:Node {id:3}) ON CREATE SET z.v = 1 ON CREATE SET z.s = 'new' SET z.b = false RETURN z.v AS v, z.s AS s, z.b AS b");
      assertThat(r.<Number>getProperty("v").intValue()).isEqualTo(3);
      assertThat(r.<String>getProperty("s")).isEqualTo("c");
      assertThat(r.<Boolean>getProperty("b")).isFalse();
      final Result stored = node(3);
      assertThat(stored.<Number>getProperty("v").intValue()).isEqualTo(3);
      assertThat(stored.<String>getProperty("s")).isEqualTo("c");
      assertThat(stored.<Boolean>getProperty("b")).isFalse();
    }

    // Regression: #11691
    @Test
    void labelWriteThenPropertyWriteAcrossOnMatchClauses() {
      final Result r = single(
          "MERGE (z:Node {id:3}) ON MATCH SET z:Extra ON MATCH SET z.v = z.v + 1 RETURN z.v AS v, labels(z) AS l");
      assertThat(r.<Number>getProperty("v").intValue()).isEqualTo(4);
      assertThat(r.<java.util.List<String>>getProperty("l")).contains("Node", "Extra");
      try (final ResultSet rs = database.query("opencypher", "MATCH (n:Extra {id:3}) RETURN n.v AS v")) {
        assertThat(rs.hasNext()).isTrue();
        assertThat(rs.next().<Number>getProperty("v").intValue()).isEqualTo(4);
        assertThat(rs.hasNext()).isFalse();
      }
    }

  }

  /**
   * Regression tests for issue #6831: {@code MERGE ... ON CREATE SET} / {@code ON MATCH SET} used to be served by a
   * second, hand-maintained copy of the SET clause that understood only the {@code variable.property} shape. The
   * dynamic-key form, the expression-target form, the property-value type check and the simultaneous-assignment rule
   * were all missing from that copy, so a MERGE action behaved differently from the identical stand-alone SET.
   * <p>
   * Every refusal below is asserted on the thrown exception itself rather than on its {@code .rootCause()}: since
   * #7729 it is an {@link InvalidPropertyTypeException}, a {@code CommandExecutionException} the openCypher engine
   * rethrows unchanged instead of wrapping, so the diagnosis IS the outermost throwable - which is exactly what makes
   * it reach a Bolt or HTTP client rather than only the server log.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class MergeSetClauseParity {
    private Database database;

    @BeforeEach
    void setUp() {
      database = new DatabaseFactory("./target/databases/testcypher-6831").create();
      database.getSchema().createVertexType("P");
    }

    @AfterEach
    void tearDown() {
      if (database != null) {
        // A test that fails inside a caller-managed transaction leaves it open, and drop() refuses a database still in
        // use: without this the failure would be reported as the next test's setUp() error instead of its own.
        if (database.isTransactionActive())
          database.rollback();
        database.drop();
        database = null;
      }
    }

    // Regression: #6831
    @Test
    void onMatchSetWritesDynamicKey() {
      database.transaction(() -> database.command("opencypher", "CREATE (:P {id: 1})"));

      database.transaction(() -> database.command("opencypher", "MERGE (n:P {id: 1}) ON MATCH SET n[$k] = 5",
          Map.of("k", "score")));

      final ResultSet rs = database.query("opencypher", "MATCH (n:P) RETURN n.score AS score");
      assertThat(rs.next().<Number>getProperty("score").intValue()).isEqualTo(5);
    }

    // Regression: #6831
    @Test
    void onCreateSetWritesDynamicKey() {
      database.transaction(() -> database.command("opencypher", "MERGE (n:P {id: 7}) ON CREATE SET n[$k] = 'new'",
          Map.of("k", "origin")));

      final ResultSet rs = database.query("opencypher", "MATCH (n:P {id: 7}) RETURN n.origin AS origin");
      assertThat(rs.next().<String>getProperty("origin")).isEqualTo("new");
    }

    // Regression: #6831
    @Test
    void onMatchSetWritesThroughExpressionTarget() {
      database.transaction(() -> database.command("opencypher", "CREATE (:P {id: 1})"));

      database.transaction(() -> database.command("opencypher",
          "MERGE (n:P {id: 1}) ON MATCH SET (CASE WHEN true THEN n END).x = 1"));

      final ResultSet rs = database.query("opencypher", "MATCH (n:P) RETURN n.x AS x");
      assertThat(rs.next().<Number>getProperty("x").intValue()).isEqualTo(1);
    }

    // Regression: #6831
    @Test
    void onMatchSetWithFalseExpressionTargetIsANoOp() {
      database.transaction(() -> database.command("opencypher", "CREATE (:P {id: 1})"));

      database.transaction(() -> database.command("opencypher",
          "MERGE (n:P {id: 1}) ON MATCH SET (CASE WHEN false THEN n END).x = 1"));

      final ResultSet rs = database.query("opencypher", "MATCH (n:P) RETURN n.x AS x");
      assertThat(rs.next().<Object>getProperty("x")).isNull();
    }

    // Regression: #6831
    @Test
    void onCreateSetRejectsAMapPropertyValue() {
      // The identical stand-alone SET already raises this; the MERGE action must not be the lenient one.
      assertThatThrownBy(() -> database.transaction(
          () -> database.command("opencypher", "MERGE (n:P {id: 2}) ON CREATE SET n.p = {a: 1}")))
          .isInstanceOf(InvalidPropertyTypeException.class) // outermost, not a cause: see the class javadoc
          .hasMessageContaining("TypeError: InvalidPropertyType");
    }

    // Regression: #6831
    @Test
    void onMatchSetIsASimultaneousAssignment() {
      database.transaction(() -> database.command("opencypher", "CREATE (:P {id: 1, x: 'left', y: 'right'})"));

      database.transaction(() -> database.command("opencypher",
          "MERGE (n:P {id: 1}) ON MATCH SET n.x = n.y, n.y = n.x"));

      final ResultSet rs = database.query("opencypher", "MATCH (n:P) RETURN n.x AS x, n.y AS y");
      final var row = rs.next();
      assertThat(row.<String>getProperty("x")).isEqualTo("right");
      assertThat(row.<String>getProperty("y")).isEqualTo("left");
    }

    // Regression: #6831
    @Test
    void onMatchSetStillCopiesFromAnotherEntity() {
      database.transaction(() -> database.command("opencypher", "CREATE (:P {id: 1}), (:P {id: 2, tag: 'src'})"));

      database.transaction(() -> database.command("opencypher",
          "MATCH (src:P {id: 2}) MERGE (n:P {id: 1}) ON MATCH SET n += src"));

      final ResultSet rs = database.query("opencypher", "MATCH (n:P {tag: 'src'}) RETURN count(n) AS c");
      assertThat(rs.next().<Number>getProperty("c").intValue()).isEqualTo(2);
    }

    // Regression: #6831
    @Test
    void onMatchSetStillAddsLabels() {
      database.transaction(() -> database.command("opencypher", "CREATE (:P {id: 1})"));

      database.transaction(() -> database.command("opencypher", "MERGE (n:P {id: 1}) ON MATCH SET n:Extra"));

      final ResultSet rs = database.query("opencypher", "MATCH (n:Extra) RETURN n.id AS id");
      assertThat(rs.next().<Number>getProperty("id").intValue()).isEqualTo(1);
    }

    // Regression: #6831
    @Test
    void onMatchSetRemovesPropertyWithNullValue() {
      database.transaction(() -> database.command("opencypher", "CREATE (:P {id: 1, gone: 'x'})"));

      database.transaction(() -> database.command("opencypher", "MERGE (n:P {id: 1}) ON MATCH SET n.gone = null"));

      final ResultSet rs = database.query("opencypher", "MATCH (n:P) RETURN n.gone AS gone");
      assertThat(rs.next().<Object>getProperty("gone")).isNull();
    }

    // Regression: #6831
    /**
     * #4474 travels with the shared applier: re-asserting a value the record already holds must still not write, because
     * the write would bump the record's MVCC version and invalidate it for every concurrent reader that had matched it.
     * The pre-existing regression test for this asserts the absence of a ConcurrentModificationException between two
     * racing threads, which no longer fails when the optimization is removed; counting the update events the write would
     * have raised pins the behaviour directly and deterministically.
     */
    @Test
    void onMatchSetDoesNotRewriteAnUnchangedValue() {
      database.transaction(() -> database.command("opencypher", "CREATE (:P {id: 1, bank: 'ACME'})"));

      final AtomicInteger updates = new AtomicInteger();
      final AfterRecordUpdateListener listener = record -> updates.incrementAndGet();
      database.getSchema().getType("P").getEvents().registerListener(listener);
      try {
        database.transaction(() -> database.command("opencypher", "MERGE (n:P {id: 1}) ON MATCH SET n.bank = 'ACME'"));
        assertThat(updates.get()).isZero();

        // The guard has to be about the value, not about SET being inert: a different value does write.
        database.transaction(() -> database.command("opencypher", "MERGE (n:P {id: 1}) ON MATCH SET n.bank = 'OTHER'"));
        assertThat(updates.get()).isEqualTo(1);
      } finally {
        database.getSchema().getType("P").getEvents().unregisterListener(listener);
      }
    }

    // Regression: #6831
    /**
     * The same guard must not swallow a genuine removal: an unchanged-value skip is decided per item, and a null value
     * on a property that exists is a change.
     */
    @Test
    void onMatchSetStillWritesWhenOnlyOneOfTwoItemsChanges() {
      database.transaction(() -> database.command("opencypher", "CREATE (:P {id: 1, bank: 'ACME', branch: 'HQ'})"));

      database.transaction(() -> database.command("opencypher",
          "MERGE (n:P {id: 1}) ON MATCH SET n.bank = 'ACME', n.branch = 'WEST'"));

      final ResultSet rs = database.query("opencypher", "MATCH (n:P) RETURN n.bank AS bank, n.branch AS branch");
      final var row = rs.next();
      assertThat(row.<String>getProperty("bank")).isEqualTo("ACME");
      assertThat(row.<String>getProperty("branch")).isEqualTo("WEST");
    }

    // Regression: #6831
    /**
     * WHICH record an expression target names is a read of the graph like any other, so it is answered from the
     * pre-clause state: n.enabled was true when the clause began, so the CASE selects n and the flag is written.
     */
    @Test
    void expressionTargetResolvesAgainstThePreClauseState() {
      database.transaction(() -> database.command("opencypher", "CREATE (:P {id: 1, enabled: true})"));

      database.transaction(() -> database.command("opencypher",
          "MATCH (n:P) SET n.enabled = false, (CASE WHEN n.enabled THEN n END).flag = true"));

      final ResultSet rs = database.query("opencypher", "MATCH (n:P) RETURN n.flag AS flag, n.enabled AS enabled");
      final var row = rs.next();
      assertThat(row.<Boolean>getProperty("flag")).isTrue();
      assertThat(row.<Boolean>getProperty("enabled")).isFalse();
    }

    // Regression: #6831
    /**
     * Resolving the target in phase 1 must not outrun a label write in the same clause: the rewrite deletes the record
     * the target names, so the captured vertex has to follow the move rather than be written to after its death.
     */
    @Test
    void expressionTargetFollowsALabelWriteFromTheSameClause() {
      database.transaction(() -> database.command("opencypher", "CREATE (:P {id: 1})"));

      database.transaction(() -> database.command("opencypher",
          "MATCH (n:P) SET n:Extra, (CASE WHEN true THEN n END).x = 1"));

      final ResultSet rs = database.query("opencypher", "MATCH (n:Extra) RETURN n.x AS x");
      assertThat(rs.next().<Number>getProperty("x").intValue()).isEqualTo(1);
    }

    // Regression: #6831
    /** Two expression-target writes to the same record accumulate rather than the second losing the first. */
    @Test
    void twoExpressionTargetWritesToTheSameRecordAccumulate() {
      database.transaction(() -> database.command("opencypher", "CREATE (:P {id: 1})"));

      database.transaction(() -> database.command("opencypher",
          "MATCH (n:P) SET (CASE WHEN true THEN n END).a = 1, (CASE WHEN true THEN n END).b = 2"));

      final ResultSet rs = database.query("opencypher", "MATCH (n:P) RETURN n.a AS a, n.b AS b");
      final var row = rs.next();
      assertThat(row.<Number>getProperty("a").intValue()).isEqualTo(1);
      assertThat(row.<Number>getProperty("b").intValue()).isEqualTo(2);
    }

    // Regression: #6831
    /**
     * The map-replace and map-merge forms reach the type check through the shared applier, but this PR's whole thesis
     * is that the MERGE path cannot be assumed to behave like the stand-alone one: assert it here rather than infer it.
     */
    @Test
    void onMatchSetRejectsAScalarReplaceSource() {
      database.transaction(() -> database.command("opencypher", "CREATE (:P {id: 1})"));

      assertThatThrownBy(() -> database.transaction(
          () -> database.command("opencypher", "MERGE (n:P {id: 1}) ON MATCH SET n = 5")))
          .rootCause()
          .hasMessageContaining("TypeError");
    }

    // Regression: #6831
    @Test
    void onCreateSetRejectsAScalarMergeSource() {
      assertThatThrownBy(() -> database.transaction(
          () -> database.command("opencypher", "MERGE (n:P {id: 9}) ON CREATE SET n += 'nope'")))
          .rootCause()
          .hasMessageContaining("TypeError");
    }

    // Regression: #6831
    @Test
    void onMatchSetRejectsANestedMapInsideAMergeSource() {
      database.transaction(() -> database.command("opencypher", "CREATE (:P {id: 1})"));

      assertThatThrownBy(() -> database.transaction(
          () -> database.command("opencypher", "MERGE (n:P {id: 1}) ON MATCH SET n += {bad: {nested: 1}}")))
          .isInstanceOf(InvalidPropertyTypeException.class) // outermost, not a cause: see the class javadoc
          .hasMessageContaining("TypeError: InvalidPropertyType");
    }
  }

  /**
   * Regression test for GitHub issue #13476: {@code UNWIND $rows AS item MERGE (i:L {id: item.id}) SET i:Extra} took O(n^2) because
   * {@code MergeStep} copied the statement's whole label-replacement map before every row. The statement is timed at n and at 4n
   * rows: a linear statement takes about 4 times as long, the quadratic one about 16 times. The ratio is a claim about the shape of
   * the cost, so it holds on a slow machine as on a fast one, and each window is stall-discounted so a GC pause in a full-suite JVM
   * does not count against it.
   */
  @Nested
  class MergeSetLabelScalesLinearly extends TestHelper {
    private static final int SMALL = 3_000;
    private static final int LARGE = 4 * SMALL;

    // Regression: #13476
    @Test
    @Timeout(value = 5, unit = TimeUnit.MINUTES) // a hang detector, not a latency bound
    void mergeThenSetLabelScalesLinearlyWithTheRows() {
      // Warms the plan cache and the JIT, which would otherwise be charged to the small run and flatten the ratio
      mergeAndRelabel("Warmup", SMALL);

      final long smallMs = Math.max(1L, mergeAndRelabel("Small", SMALL));
      final long largeMs = mergeAndRelabel("Large", LARGE);
      final double ratio = (double) largeMs / smallMs;

      assertThat(ratio)
          .as("UNWIND ... MERGE ... SET n:Label over %,d rows took %,d ms and over %,d rows %,d ms (stall-discounted): a ratio of %.2f, "
              + "where a linear cost gives about 4 and the per-row copy of the label-replacement map about 16", SMALL, smallMs, LARGE,
              largeMs, ratio)
          .isLessThan(8.0);
    }

    /** Runs the statement of the issue over {@code rows} fresh rows, checks every node was relabelled once, and returns its time. */
    private long mergeAndRelabel(final String suffix, final int rows) {
      final String type = "Item13476" + suffix;
      final String label = "Container13476" + suffix;
      database.command("sql", "CREATE VERTEX TYPE " + type);
      database.command("sql", "CREATE PROPERTY " + type + ".id STRING");
      database.command("sql", "CREATE INDEX ON " + type + " (id) NOTUNIQUE");

      final List<Map<String, Object>> parameters = new ArrayList<>(rows);
      for (int i = 0; i < rows; i++)
        parameters.add(Map.of("id", "item-" + i, "v", (long) i));

      final StallAwareStopwatch stopwatch = StallAwareStopwatch.start();
      database.transaction(() -> database.command("opencypher",
          "UNWIND $rows AS item MERGE (i:" + type + " {id: item.id}) SET i.v = item.v, i:" + label, Map.of("rows", parameters)).close());
      final long effectiveMs = stopwatch.effectiveMs();

      try (final ResultSet rs = database.query("opencypher",
          "MATCH (n:" + label + ":" + type + ") RETURN count(n) AS c, sum(n.v) AS s")) {
        final Result row = rs.next();
        assertThat(row.<Long>getProperty("c")).isEqualTo((long) rows);
        assertThat(row.<Long>getProperty("s")).isEqualTo((long) rows * (rows - 1) / 2);
      }
      return effectiveMs;
    }
  }

  /**
   * Issue #12640: the upserts of a bulk load, {@code UNWIND $rows AS row MERGE (n:L {uuid: row.uuid}) SET n = row} and its
   * relationship form {@code MATCH (a ..), (b ..) MERGE (a)-[e:R {uuid: row.uuid}]->(b) SET e = row}, planned an eager barrier
   * between the MERGE and the SET: the SET replaces the whole map, so it counted as writing the {@code uuid} the MERGE looks up. It
   * writes it with the value the MERGE matched it by, so no MERGE of another row can find anything else, and the SET is now written
   * with the entity the MERGE creates: each new node and relationship is stored once instead of created with its key and rewritten
   * with the row.
   */
  @Nested
  class MergeSetPairedKey extends TestHelper {
    private static final String NODE_UPSERT = "UNWIND $rows AS row MERGE (n:Entity {uuid: row.uuid}) SET n = row RETURN n.uuid AS uuid";
    private static final String EDGE_UPSERT =
        "UNWIND $rows AS row MATCH (a:Entity {uuid: row.source}) MATCH (b:Entity {uuid: row.target}) "
            + "MERGE (a)-[e:RELATES_TO {uuid: row.uuid}]->(b) SET e = row RETURN row.uuid AS uuid";

    @Override
    protected void beginTest() {
      database.command("sql", "CREATE VERTEX TYPE Entity");
      database.command("sql", "CREATE PROPERTY Entity.uuid STRING");
      database.command("sql", "CREATE INDEX ON Entity (uuid) NOTUNIQUE");
      database.command("sql", "CREATE EDGE TYPE RELATES_TO");
      database.command("sql", "CREATE PROPERTY RELATES_TO.uuid STRING");
      database.command("sql", "CREATE INDEX ON RELATES_TO (uuid) NOTUNIQUE");
    }

    // Regression: #12640
    @Test
    void pairedMapWritesPlanNoBarrier() {
      assertThat(explain(NODE_UPSERT)).doesNotContain("EAGER").doesNotContain("SET");
      assertThat(explain(EDGE_UPSERT)).doesNotContain("EAGER").doesNotContain("SET");
      assertThat(explain("UNWIND $rows AS row MERGE (n:Entity {uuid: row.uuid}) SET n += row")).doesNotContain("EAGER");
    }

    // Regression: #12640
    @Test
    void writesThatCanChangeAMergeKeyKeepTheBarrier() {
      // the key is taken from another key of the row: the map write rewrites it
      assertThat(explain("UNWIND $rows AS row MERGE (n:Entity {uuid: row.id}) SET n = row")).contains("EAGER");
      // the map is another variable than the one the key came from
      assertThat(explain("UNWIND $rows AS row UNWIND $other AS o MERGE (n:Entity {uuid: row.uuid}) SET n = o")).contains("EAGER");
      // a second key the MERGE reads is not taken from the row
      assertThat(explain("UNWIND $rows AS row MERGE (n:Entity {uuid: row.uuid, kind: 'x'}) SET n = row")).contains("EAGER");
      // another MERGE reads a key this node's map write could remove
      assertThat(explain("UNWIND $rows AS row MERGE (n:Entity {uuid: row.uuid}) MERGE (m:Entity {name: row.name}) SET n = row"))
          .contains("EAGER");
      // a WITH can rebind the map variable
      assertThat(explain("UNWIND $rows AS row MERGE (n:Entity {uuid: row.uuid}) WITH n, row AS r, {uuid: 'x'} AS row SET n = row"))
          .contains("EAGER");
      // an UNWIND cannot bind the map variable anew: the name is already declared, as in Neo4j (#13889)
      assertThatThrownBy(() -> explain("UNWIND $rows AS row MERGE (n:Entity {uuid: row.uuid}) UNWIND [{uuid: 'x'}] AS row SET n = row"))
          .hasMessageContaining("VariableAlreadyBound");
      // the FOREACH variable shadows the row the key came from
      assertThat(explain("UNWIND $rows AS row MERGE (n:Entity {uuid: row.uuid}) FOREACH (row IN [{uuid: 'x'}] | SET n = row)"))
          .contains("EAGER");
    }

    // Regression: #12640
    @Test
    void aKeyTheMergeActionsWriteIsNotPaired() {
      // the MERGE's own ON CREATE SET / ON MATCH SET runs between the lookup and the SET, so the key no longer holds the value the
      // MERGE matched it by when the SET runs
      assertThat(explain("UNWIND $rows AS row MERGE (n:Entity {uuid: row.uuid}) ON CREATE SET n.uuid = 'z' SET n = row"))
          .contains("EAGER");
      assertThat(explain("UNWIND $rows AS row MERGE (n:Entity {uuid: row.uuid}) ON MATCH SET n.uuid = 'z' SET n = row"))
          .contains("EAGER");
      assertThat(explain("UNWIND $rows AS row MERGE (n:Entity {uuid: row.uuid}) ON MATCH SET n = {} SET n = row")).contains("EAGER");
      assertThat(explain("UNWIND $rows AS row MERGE (n:Entity {uuid: row.uuid}) ON CREATE SET n += row.extra SET n += row"))
          .contains("EAGER");
      assertThat(explain("UNWIND $rows AS row MATCH (a:Entity {uuid: row.source}) MATCH (b:Entity {uuid: row.target}) "
          + "MERGE (a)-[e:RELATES_TO {uuid: row.uuid}]->(b) ON MATCH SET e.uuid = 'z' SET e = row")).contains("EAGER");
      // an action that writes another key keeps the pair
      assertThat(explain("UNWIND $rows AS row MERGE (n:Entity {uuid: row.uuid}) ON CREATE SET n.created = true SET n += row"))
          .doesNotContain("EAGER");
    }

    // Regression: #12640
    @Test
    void aMergeActionWritingThePairedKeyMergesAsTheClauseAtATimePlanDoes() {
      // Clause at a time every MERGE runs before any SET: each row finds no node with the key, since ON CREATE SET moved it, and
      // creates one. Streamed, the SET of the first row would write the key back and every later row would match that node.
      final List<Map<String, Object>> rows = new ArrayList<>();
      for (int i = 0; i < 150; i++)
        rows.add(Map.of("uuid", "same", "name", "n" + i));
      database.transaction(() -> database.command("opencypher",
          "UNWIND $rows AS row MERGE (n:Entity {uuid: row.uuid}) ON CREATE SET n.uuid = 'moved' SET n = row", Map.of("rows", rows))
          .close());
      final long direct = database.countType("Entity", false);

      database.transaction(() -> database.command("sql", "DELETE FROM Entity"));
      // the WITH keeps the SET a step of its own, behind the barrier
      database.transaction(() -> database.command("opencypher",
          "UNWIND $rows AS row MERGE (n:Entity {uuid: row.uuid}) ON CREATE SET n.uuid = 'moved' WITH n, row SET n = row",
          Map.of("rows", rows)).close());
      assertThat(direct).isEqualTo(database.countType("Entity", false)).isEqualTo(150);
    }

    // Regression: #12640
    @Test
    void aRelationshipTypeWithDefaultsKeepsWhatTheSetStepStores() {
      database.command("sql", "CREATE EDGE TYPE WEIGHTED");
      database.command("sql", "CREATE PROPERTY WEIGHTED.uuid STRING");
      database.command("sql", "CREATE PROPERTY WEIGHTED.weight INTEGER (default 7)");
      database.transaction(() -> database.command("opencypher", "CREATE (:Entity {uuid: 'a'}), (:Entity {uuid: 'b'})").close());

      final List<Map<String, Object>> rows = List.of(Map.of("uuid", "w1", "source", "a", "target", "b", "fact", "f"));
      database.transaction(() -> database.command("opencypher",
          "UNWIND $rows AS row MATCH (a:Entity {uuid: row.source}) MATCH (b:Entity {uuid: row.target}) "
              + "MERGE (a)-[e:WEIGHTED {uuid: row.uuid}]->(b) SET e = row", Map.of("rows", rows)).close());
      final List<Map<String, Object>> stepped = List.of(Map.of("uuid", "w2", "source", "a", "target", "b", "fact", "f"));
      database.transaction(() -> database.command("opencypher",
          "UNWIND $rows AS row MATCH (a:Entity {uuid: row.source}) MATCH (b:Entity {uuid: row.target}) "
              + "MERGE (a)-[e:WEIGHTED {uuid: row.uuid}]->(b) WITH e, row SET e = row", Map.of("rows", stepped)).close());

      final Edge direct = database.query("sql", "SELECT FROM WEIGHTED WHERE uuid = 'w1'").next().getEdge().get();
      final Edge viaStep = database.query("sql", "SELECT FROM WEIGHTED WHERE uuid = 'w2'").next().getEdge().get();
      assertThat(direct.getString("fact")).isEqualTo("f");
      assertThat(direct.has("weight")).isEqualTo(viaStep.has("weight"));
      assertThat(direct.getPropertyNames()).containsExactlyInAnyOrderElementsOf(viaStep.getPropertyNames());
    }

    // Regression: #12640
    @Test
    void aNodeTypeWithDefaultsKeepsWhatTheSetStepStores() {
      database.command("sql", "CREATE VERTEX TYPE Weighted");
      database.command("sql", "CREATE PROPERTY Weighted.uuid STRING");
      database.command("sql", "CREATE PROPERTY Weighted.weight INTEGER (default 7)");

      // each folded form next to the same clauses with a WITH in between, which keeps the SET a step of its own
      final String[][] forms = {
          { "UNWIND $rows AS row MERGE (n:Weighted {uuid: row.uuid}) SET n = row",
              "UNWIND $rows AS row MERGE (n:Weighted {uuid: row.uuid}) WITH n, row SET n = row" },
          { "UNWIND $rows AS row CREATE (n:Weighted) SET n = row", "UNWIND $rows AS row CREATE (n:Weighted) WITH n, row SET n = row" },
          { "UNWIND $rows AS row MERGE (n:Weighted {uuid: row.uuid}) ON CREATE SET n.weight = null",
              "UNWIND $rows AS row MERGE (n:Weighted {uuid: row.uuid}) WITH n, row SET n.weight = null" } };
      int next = 0;
      for (final String[] form : forms) {
        final String folded = "f" + next;
        final String stepped = "s" + next++;
        final int[] propertiesSet = new int[2];
        for (int i = 0; i < 2; i++) {
          final int index = i;
          final String uuid = i == 0 ? folded : stepped;
          database.transaction(() -> {
            try (final ResultSet rs = database.command("opencypher", form[index], Map.of("rows", List.of(Map.of("uuid", uuid, "name", "x"))))) {
              count(rs);
              propertiesSet[index] = rs.getStatistics().orElseThrow().getPropertiesSet();
            }
          });
        }
        final Vertex direct = database.query("sql", "SELECT FROM Weighted WHERE uuid = ?", folded).next().getVertex().get();
        final Vertex viaStep = database.query("sql", "SELECT FROM Weighted WHERE uuid = ?", stepped).next().getVertex().get();
        assertThat(direct.getPropertyNames()).as(form[0]).containsExactlyInAnyOrderElementsOf(viaStep.getPropertyNames());
        assertThat(direct.has("weight")).as(form[0]).isFalse();
        assertThat(propertiesSet[0]).as(form[0]).isEqualTo(propertiesSet[1]);
      }
    }

    // Regression: #12640
    @Test
    void aNameAnUnwindWouldRebindIsRefused() {
      final Vertex[] entity = new Vertex[1];
      database.transaction(() -> entity[0] = database.newVertex("Entity").set("uuid", "u").save());
      // r is a relationship for the MATCH: an UNWIND cannot declare it again as a node of the list, as in Neo4j (#13889), so the
      // statement never reaches the barrier it used to need
      final String query = "EXPLAIN MATCH ()-[r:RELATES_TO]->() UNWIND $nodes AS r MATCH (n:Entity) WITH n, r, r.uuid AS id "
          + "SET n.uuid = 'x' RETURN id";
      assertThatThrownBy(() -> database.command("opencypher", query, Map.of("nodes", List.of(entity[0]))).close())
          .hasMessageContaining("VariableAlreadyBound");
    }

    // Regression: #12640
    @Test
    void theBarrierIsDecidedForTheParametersOfEachExecution() {
      // the plan cache keeps the physical plan of the text only: the steps, and the barrier, are built again for every execution
      final Vertex[] entity = new Vertex[1];
      database.transaction(() -> {
        database.command("opencypher", "CREATE (:Entity {uuid: 'a'}), (:Entity {uuid: 'b'})").close();
        entity[0] = database.newVertex("Entity").set("uuid", "u", "source", "a", "target", "b").save();
      });
      final String query = "PROFILE " + EDGE_UPSERT;
      for (int i = 0; i < 2; i++) {
        final Map<String, Object> plainRows = Map.of("rows", List.of(Map.of("uuid", "p" + i, "source", "a", "target", "b")));
        database.transaction(() -> {
          try (final ResultSet rs = database.command("opencypher", query, plainRows)) {
            count(rs);
            assertThat(rs.getExecutionPlan().get().prettyPrint(0, 2)).doesNotContain("EAGER");
          }
        });
        database.transaction(() -> {
          try (final ResultSet rs = database.command("opencypher", query, Map.of("rows", List.of(entity[0])))) {
            count(rs);
            assertThat(rs.getExecutionPlan().get().prettyPrint(0, 2)).contains("EAGER");
          }
        });
      }
    }

    // Regression: #12640
    @Test
    void aPathOfTwoRelationshipsMergesAsTheSetStepDoes() {
      // only the relationship the SET rewrites is paired: its key keeps its value, the other relationship is not written
      final String direct = "UNWIND $rows AS row MATCH (a:Entity {uuid: row.source}) MATCH (b:Entity {uuid: row.mid}) "
          + "MATCH (c:Entity {uuid: row.target}) "
          + "MERGE (a)-[r1:RELATES_TO {uuid: row.uuid}]->(b)-[r2:RELATES_TO {uuid: row.uuid}]->(c) SET r1 = row";
      assertThat(explain(direct)).doesNotContain("EAGER");
      final String stepped = direct.replace(" SET r1 = row", " WITH r1, row SET r1 = row");
      assertThat(explain(stepped)).contains("EAGER");
      database.transaction(() -> database.command("opencypher", "CREATE (:Entity {uuid: 'a'}), (:Entity {uuid: 'b'}), (:Entity {uuid: 'c'})")
          .close());

      final List<Map<String, Object>> rows = new ArrayList<>();
      for (int i = 0; i < 150; i++)
        rows.add(Map.of("uuid", "k" + (i % 3), "source", "a", "target", "c", "mid", "b", "fact", "f" + i));
      database.transaction(() -> database.command("opencypher", direct, Map.of("rows", rows)).close());
      final long directEdges = database.countType("RELATES_TO", false);
      final String directFacts = facts();

      database.transaction(() -> database.command("sql", "DELETE FROM RELATES_TO"));
      database.transaction(() -> database.command("opencypher", stepped, Map.of("rows", rows)).close());
      assertThat(directEdges).isEqualTo(database.countType("RELATES_TO", false)).isEqualTo(6);
      assertThat(directFacts).isEqualTo(facts());
    }

    private String facts() {
      final List<String> facts = new ArrayList<>();
      try (final ResultSet rs = database.query("sql", "SELECT uuid, fact FROM RELATES_TO ORDER BY uuid, fact")) {
        while (rs.hasNext()) {
          final var r = rs.next();
          facts.add(r.getProperty("uuid") + "=" + r.getProperty("fact"));
        }
      }
      return String.join(",", facts);
    }

    // Regression: #12640
    @Test
    void aParameterHoldingARecordKeepsTheBarrier() {
      final Vertex[] entity = new Vertex[1];
      database.transaction(() -> entity[0] = database.newVertex("Entity").set("uuid", "u", "source", "a", "target", "b").save());
      final String query = "EXPLAIN " + EDGE_UPSERT;
      try (final ResultSet rs = database.command("opencypher", query, Map.of("rows", List.of(entity[0])))) {
        assertThat(rs.getExecutionPlan().get().prettyPrint(0, 2)).contains("EAGER");
      }
      try (final ResultSet rs = database.command("opencypher", query, Map.of("rows", List.of(Map.of("uuid", "u", "source", "a"),
          entity[0])))) {
        assertThat(rs.getExecutionPlan().get().prettyPrint(0, 2)).contains("EAGER");
      }
    }

    // Regression: #12640
    @Test
    void nodeUpsertStoresEachNewNodeOnceAndUpdatesMatchedOnes() {
      final List<Map<String, Object>> rows = new ArrayList<>();
      for (int i = 0; i < 300; i++)
        rows.add(Map.of("uuid", "u" + i, "name", "n" + i, "embedding", List.of(0.5 * i, 1.0, 2.0)));

      database.transaction(() -> {
        final long before = updates(database);
        assertThat(count(database.command("opencypher", NODE_UPSERT, Map.of("rows", rows)))).isEqualTo(300);
        assertThat(updates(database) - before).isZero();
      });
      final Vertex v = database.query("sql", "SELECT FROM Entity WHERE uuid = 'u7'").next().getVertex().get();
      assertThat(v.getString("name")).isEqualTo("n7");
      assertThat(v.get("embedding")).isEqualTo(List.of(3.5, 1.0, 2.0));

      // matched nodes are rewritten by the map: the property the new row leaves out is removed
      final List<Map<String, Object>> again = new ArrayList<>();
      for (int i = 0; i < 300; i += 2)
        again.add(Map.of("uuid", "u" + i, "name", "again" + i));
      database.transaction(() -> database.command("opencypher", NODE_UPSERT, Map.of("rows", again)).close());
      assertThat(database.countType("Entity", false)).isEqualTo(300);
      final Vertex matched = database.query("sql", "SELECT FROM Entity WHERE uuid = 'u8'").next().getVertex().get();
      assertThat(matched.getString("name")).isEqualTo("again8");
      assertThat(matched.has("embedding")).isFalse();
      assertThat(database.query("sql", "SELECT FROM Entity WHERE uuid = 'u9'").next().getVertex().get().getString("name"))
          .isEqualTo("n9");
    }

    // Regression: #12640
    @Test
    void rowsOfOneBatchWithTheSameKeyMergeIntoOneNode() {
      // Clause at a time: every MERGE runs before any SET, so the second row matches the node the first created and the last SET
      // wins. Streamed and folded, the first row creates the node with its map and the second matches it and rewrites it.
      final List<Map<String, Object>> rows = new ArrayList<>();
      for (int i = 0; i < 250; i++)
        rows.add(Map.of("uuid", "same", "name", "n" + i));
      database.transaction(() -> assertThat(count(database.command("opencypher", NODE_UPSERT, Map.of("rows", rows)))).isEqualTo(250));
      assertThat(database.countType("Entity", false)).isEqualTo(1);
      assertThat(database.query("sql", "SELECT FROM Entity").next().getVertex().get().getString("name")).isEqualTo("n249");
    }

    // Regression: #12640
    @Test
    void rowsOfOneBatchWithTheSameKeyEndWithTheLastRow() {
      // SET n += row: the properties of every row accumulate, the last row's value of each key wins
      final List<Map<String, Object>> rows = new ArrayList<>();
      for (int i = 0; i < 150; i++)
        rows.add(i == 3 ? Map.of("uuid", "plus", "name", "n" + i, "only", "row3") : Map.of("uuid", "plus", "name", "n" + i));
      database.transaction(() -> database.command("opencypher", "UNWIND $rows AS row MERGE (n:Entity {uuid: row.uuid}) SET n += row",
          Map.of("rows", rows)).close());
      assertThat(database.countType("Entity", false)).isEqualTo(1);
      final Vertex node = database.query("sql", "SELECT FROM Entity WHERE uuid = 'plus'").next().getVertex().get();
      assertThat(node.getString("name")).isEqualTo("n149");
      assertThat(node.getString("only")).isEqualTo("row3");

      // the relationship form: one relationship, holding the last row's map
      database.transaction(() -> database.command("opencypher", "CREATE (:Entity {uuid: 'a'}), (:Entity {uuid: 'b'})").close());
      final List<Map<String, Object>> edges = new ArrayList<>();
      for (int i = 0; i < 150; i++)
        edges.add(i == 3 ? Map.of("uuid", "e", "source", "a", "target", "b", "fact", "f" + i, "only", "row3")
            : Map.of("uuid", "e", "source", "a", "target", "b", "fact", "f" + i));
      database.transaction(() -> database.command("opencypher", EDGE_UPSERT, Map.of("rows", edges)).close());
      assertThat(database.countType("RELATES_TO", false)).isEqualTo(1);
      final Edge edge = database.query("sql", "SELECT FROM RELATES_TO WHERE uuid = 'e'").next().getEdge().get();
      assertThat(edge.getString("fact")).isEqualTo("f149");
      // SET e = row replaces the map, so the key only row 3 carried is gone
      assertThat(edge.has("only")).isFalse();
    }

    // Regression: #12640
    @Test
    void relationshipUpsertStoresEachNewRelationshipOnceAndUpdatesMatchedOnes() {
      // the same load through the SET step (the WITH keeps it one) writes every relationship a second time
      final long folded = loadRelationships(EDGE_UPSERT, "n");
      final long stepped = loadRelationships("UNWIND $rows AS row MATCH (a:Entity {uuid: row.source}) MATCH (b:Entity {uuid: row.target}) "
          + "MERGE (a)-[e:RELATES_TO {uuid: row.uuid}]->(b) WITH e, row SET e = row RETURN row.uuid AS uuid", "m");
      assertThat(stepped - folded).isEqualTo(400);

      assertThat(database.countType("RELATES_TO", false)).isEqualTo(800);
      final Edge e = database.query("sql", "SELECT FROM RELATES_TO WHERE uuid = 'n-e21'").next().getEdge().get();
      assertThat(e.getString("fact")).isEqualTo("f21");
      assertThat(e.getString("source")).isEqualTo("n21");
      assertThat(e.get("embedding")).isEqualTo(List.of(21.0, 2.0));
      assertThat(e.getOutVertex().getString("uuid")).isEqualTo("n21");
      assertThat(e.getInVertex().getString("uuid")).isEqualTo("n" + (21 * 7 % 50));

      final List<Map<String, Object>> again = new ArrayList<>();
      for (int i = 0; i < 400; i += 4)
        again.add(Map.of("uuid", "n-e" + i, "source", "n" + (i % 50), "target", "n" + ((i * 7) % 50), "fact", "again" + i));
      database.transaction(() -> database.command("opencypher", EDGE_UPSERT, Map.of("rows", again)).close());
      assertThat(database.countType("RELATES_TO", false)).isEqualTo(800);
      final Edge matched = database.query("sql", "SELECT FROM RELATES_TO WHERE uuid = 'n-e8'").next().getEdge().get();
      assertThat(matched.getString("fact")).isEqualTo("again8");
      assertThat(matched.has("embedding")).isFalse();
    }

    /** 50 entities named {@code prefix0..49} and 400 relationships between them, the record updates the relationships cost. */
    private long loadRelationships(final String query, final String prefix) {
      final List<Map<String, Object>> nodes = new ArrayList<>();
      for (int i = 0; i < 50; i++)
        nodes.add(Map.of("uuid", prefix + i));
      database.transaction(() -> database.command("opencypher", NODE_UPSERT, Map.of("rows", nodes)).close());

      final List<Map<String, Object>> rows = new ArrayList<>();
      for (int i = 0; i < 400; i++)
        rows.add(Map.of("uuid", prefix + "-e" + i, "source", prefix + (i % 50), "target", prefix + ((i * 7) % 50), "fact", "f" + i,
            "embedding", List.of(1.0 * i, 2.0)));
      final long[] updates = new long[1];
      database.transaction(() -> {
        final long before = updates(database);
        try (final ResultSet rs = database.command("opencypher", query, Map.of("rows", rows))) {
          assertThat(count(rs)).isEqualTo(400);
        }
        updates[0] = updates(database) - before;
      });
      return updates[0];
    }

    // Regression: #12640
    @Test
    void foldedUpsertsCountThePropertiesTheSetStepCounts() {
      // the WITH between the clauses keeps the SET a step of its own
      final String nodeStep = "UNWIND $rows AS row MERGE (n:Entity {uuid: row.uuid}) WITH n, row SET n = row RETURN n.uuid AS uuid";
      assertThat(explain(nodeStep)).contains("SET");
      assertThat(propertiesSet(NODE_UPSERT, List.of(Map.of("uuid", "a", "name", "x", "kind", "k"))))
          .isEqualTo(propertiesSet(nodeStep, List.of(Map.of("uuid", "b", "name", "x", "kind", "k"))));

      final String edgeStep = "UNWIND $rows AS row MATCH (a:Entity {uuid: row.source}) MATCH (b:Entity {uuid: row.target}) "
          + "MERGE (a)-[e:RELATES_TO {uuid: row.uuid}]->(b) WITH e, row SET e = row RETURN row.uuid AS uuid";
      assertThat(explain(edgeStep)).contains("SET");
      assertThat(propertiesSet(EDGE_UPSERT, List.of(Map.of("uuid", "e1", "source", "a", "target", "b", "fact", "f"))))
          .isEqualTo(propertiesSet(edgeStep, List.of(Map.of("uuid", "e2", "source", "a", "target", "b", "fact", "f"))));
    }

    private int propertiesSet(final String query, final List<Map<String, Object>> rows) {
      final int[] set = new int[1];
      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher", query, Map.of("rows", rows))) {
          count(rs);
          set[0] = rs.getStatistics().orElseThrow().getPropertiesSet();
        }
      });
      return set[0];
    }

    private static long updates(final Database db) {
      return ((Number) db.getStats().get("updateRecord")).longValue();
    }

    private static int count(final ResultSet rs) {
      int n = 0;
      while (rs.hasNext()) {
        rs.next();
        ++n;
      }
      return n;
    }

    /** The plan of {@code query} for a batch of plain rows, as an application sends it over HTTP or Bolt. */
    private String explain(final String query) {
      final Map<String, Object> rows = Map.of("rows", List.of(Map.of("uuid", "u", "source", "a", "target", "b")), "other",
          List.of(Map.of("uuid", "o")));
      try (final ResultSet rs = database.command("opencypher", "EXPLAIN " + query, rows)) {
        return rs.getExecutionPlan().get().prettyPrint(0, 2);
      }
    }
  }
}
