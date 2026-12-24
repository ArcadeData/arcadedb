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

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.TestHelper;
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseContext;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.LocalDatabase;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.graph.olap.GraphAnalyticalViewRegistry;
import com.arcadedb.index.Index;
import com.arcadedb.query.opencypher.ast.CypherStatement;
import com.arcadedb.query.opencypher.optimizer.OptimizerDecline;
import com.arcadedb.query.opencypher.paths.BothPaths;
import com.arcadedb.query.opencypher.optimizer.plan.PhysicalPlan;
import com.arcadedb.query.opencypher.planner.CypherPlanningObserver;
import com.arcadedb.query.opencypher.planner.GatelessPlan;
import com.arcadedb.query.opencypher.planner.LegacyRoute;
import com.arcadedb.query.opencypher.planner.MatchSegment;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.Type;
import com.arcadedb.security.SecurityDatabaseUser;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

/**
 * The rows of a {@code MATCH} after another clause with a part of its pattern that holds no node of the input rows, such as
 * {@code UNWIND $rows AS r MATCH (n:T {id: r.id})}: the part looks its nodes up by a value of the input row, or by none (#15778).
 * Pinned as literals before that shape moves from the legacy steps to the optimizer. Every pin is a statement that only reads; each
 * expected row is the values of the row joined by a dash, in the order of the RETURN columns.
 * <p>
 * The fixture:
 * <pre>
 * T (id unique index):      id 1 'a' ref 2, id 2 'b' ref 3, id 3 'c' ref 1, id 4 'ab' ref 4, id 5 'x5' ref 99, 'none' without id
 * U (no index):             id 1 'a' code '1' flag true v 1.5, id 2 'b', id 3 'c', 'none' without id
 * C (index on k1, k2):      (1, 1), (1, 2), (2, 1), 'none' without keys
 * S (code index):           'a1', '1', 'b2', 'none' without code
 * P (partitioned on tenant, no index): 'a', 'b', 'c'
 * Q (id unique index):      1, 7, 'none' without id
 * A (id unique index):      1, 2, 3, 4, one without id
 * R:                        1-&gt;2 (n 1), 2-&gt;3 (n 2), 1-&gt;3 (n 3), 3-&gt;1 (n 4), (no id)-&gt;1 (n 5)
 * </pre>
 */
class CypherMatchLookupByRowValueTest extends TestHelper {

  /** A query and the rows it returns, in any order. */
  record Pin(String query, String... rows) {
  }

  // The shapes of the issue
  static final Pin UNWIND_INLINE_MAP = new Pin("""
      UNWIND [{id: 1}, {id: 3}, {id: 9}] AS r
      MATCH (n:T {id: r.id}) RETURN r.id, n.name""", "1-a", "3-c");
  static final Pin WITH_KEY = new Pin("""
      WITH 5 AS x
      MATCH (n:T {id: x}) RETURN x, n.name""", "5-x5");
  static final Pin WITH_NO_KEY = new Pin("""
      MATCH (a:A {id: 1}) WITH a
      MATCH (n:T) RETURN a.id, n.name""", "1-a", "1-b", "1-c", "1-ab", "1-x5", "1-none");
  static final Pin WITH_NO_KEY_NO_INDEX = new Pin("""
      WITH 1 AS x
      MATCH (n:U) RETURN x, n.name""", "1-a", "1-b", "1-c", "1-none");

  // The key written as an inline map, as a WHERE equality either way round, through a function, composite, plus a constant
  static final Pin WHERE_EQUALITY = new Pin("""
      UNWIND [1, 2, 9] AS k
      MATCH (n:T) WHERE n.id = k RETURN k, n.name""", "1-a", "2-b");
  static final Pin WHERE_EQUALITY_REVERSED = new Pin("""
      UNWIND [1, 2, 9] AS k
      MATCH (n:T) WHERE k = n.id RETURN k, n.name""", "1-a", "2-b");
  static final Pin KEY_THROUGH_A_FUNCTION = new Pin("""
      UNWIND [{id: '2'}, {id: '4'}, {id: 'x'}] AS row
      MATCH (n:T {id: toInteger(row.id)}) RETURN row.id, n.name""", "2-b", "4-ab");
  static final Pin NO_INDEX = new Pin("""
      UNWIND [1, 3, 9] AS k
      MATCH (n:U {id: k}) RETURN k, n.name""", "1-a", "3-c");
  static final Pin COMPOSITE_KEY = new Pin("""
      UNWIND [{a: 1, b: 2}, {a: 2, b: 2}, {a: 2, b: 1}] AS r
      MATCH (n:C {k1: r.a, k2: r.b}) RETURN n.k1, n.k2""", "1-2", "2-1");
  static final Pin COMPOSITE_PREFIX = new Pin("""
      UNWIND [1, 3] AS a
      MATCH (n:C {k1: a}) RETURN n.k1, n.k2""", "1-1", "1-2");
  static final Pin KEY_PLUS_A_CONSTANT = new Pin("""
      UNWIND [{a: 1}, {a: 2}] AS r
      MATCH (n:C {k1: r.a, k2: 1}) RETURN n.k1, n.k2""", "1-1", "2-1");

  // IN list, range and STARTS WITH from the row; a disjunction that is no key
  static final Pin IN_LIST = new Pin("""
      UNWIND [{ids: [1, 3, 9]}, {ids: []}, {ids: [2]}, {ids: null}] AS r
      MATCH (n:T) WHERE n.id IN r.ids RETURN n.name""", "a", "c", "b");
  static final Pin RANGE = new Pin("""
      UNWIND [2, 4] AS k
      MATCH (n:T) WHERE n.id > k RETURN k, n.id""", "2-3", "2-4", "2-5", "4-5");
  static final Pin RANGE_BOTH_BOUNDS = new Pin("""
      UNWIND [{lo: 1, hi: 3}, {lo: 4, hi: 9}] AS r
      MATCH (n:T) WHERE n.id >= r.lo AND n.id < r.hi RETURN r.lo, n.id""", "1-1", "1-2", "4-4", "4-5");
  static final Pin STARTS_WITH = new Pin("""
      UNWIND ['a', 'b', 'z'] AS p
      MATCH (n:S) WHERE n.code STARTS WITH p RETURN p, n.code""", "a-a1", "b-b2");
  static final Pin STARTS_WITH_NO_INDEX = new Pin("""
      UNWIND ['a', 'x', 'z'] AS p
      MATCH (n:T) WHERE n.name STARTS WITH p RETURN p, n.name""", "a-a", "a-ab", "x-x5");
  static final Pin DISJUNCTION = new Pin("""
      UNWIND [{id: 1, name: 'b'}, {id: 9, name: 'c'}] AS r
      MATCH (n:T) WHERE n.id = r.id OR n.name = r.name RETURN r.id, n.name""", "1-a", "1-b", "9-c");

  // A node without a label, a label disjunction, a record id from the row
  static final Pin NO_LABEL = new Pin("""
      UNWIND [1, 7] AS k
      MATCH (n {id: k}) RETURN labels(n)[0], n.id""", "T-1", "U-1", "Q-1", "A-1", "Q-7");
  static final Pin LABEL_DISJUNCTION = new Pin("""
      UNWIND [1, 7, 9] AS k
      MATCH (n:T|Q {id: k}) RETURN labels(n)[0], n.id""", "T-1", "Q-1", "Q-7");
  static final Pin RECORD_ID = new Pin("""
      MATCH (t:T) WHERE t.id IN [1, 3] WITH collect({rid: id(t)}) + [{rid: 'not a record id'}] AS rs UNWIND rs AS r
      MATCH (n) WHERE id(n) = r.rid RETURN n.name""", "a", "c");
  static final Pin ELEMENT_ID = new Pin("""
      MATCH (t:T) WHERE t.id IN [2, 4] WITH collect({eid: elementId(t)}) + [{eid: 'not a record id'}] AS rs UNWIND rs AS r
      MATCH (n) WHERE elementId(n) = r.eid RETURN n.name""", "b", "ab");

  // A free part that is a relationship component, a bound part and a free part, two free parts, one keyed by another, three segments
  static final Pin FREE_HOP = new Pin("""
      UNWIND [1, 2, 9] AS k
      MATCH (a:A {id: k})-[:R]->(b) RETURN a.id, b.id""", "1-2", "1-3", "2-3");
  static final Pin BOUND_AND_FREE = new Pin("""
      MATCH (a:A {id: 1}) WITH a
      MATCH (a)-[:R]->(b), (t:T {id: a.id}) RETURN b.id, t.name""", "2-a", "3-a");
  static final Pin TWO_FREE_PARTS = new Pin("""
      UNWIND [{x: 1, y: 2}, {x: 3, y: 9}] AS r
      MATCH (t:T {id: r.x}), (u:U {id: r.y}) RETURN t.name, u.name""", "a-b");
  // Review Focus 3: a free part keyed by another free part
  static final Pin KEYED_BY_ANOTHER = new Pin("""
      UNWIND [1, 4, 5] AS x
      MATCH (a:T {id: x}), (b:T {id: a.ref}) RETURN a.id, b.id""", "1-2", "4-4");
  static final Pin THREE_SEGMENTS = new Pin("""
      UNWIND [1, 2, 3] AS k
      MATCH (t:T {id: k}) WITH t
      MATCH (u:U {id: t.ref}) WITH u
      MATCH (q:Q {id: u.id}) RETURN u.name, q.id""", "a-1");

  // Review Focus 4: keys of several kinds in one execution; the rows after an odd key are still sought. A key is converted to the
  // declared type of the property it is compared with, with or without an index, as for a literal or a parameter: the text '1'
  // matches the INTEGER 1, and the number 1 the STRING '1'.
  static final Pin KEYS_OF_SEVERAL_KINDS = new Pin("""
      UNWIND [1, '1', 1.0, null, [1], {id: 1}, 2] AS k
      MATCH (n:T {id: k}) RETURN n.id""", "1", "1", "1", "2");
  static final Pin NULL_KEY = new Pin("""
      UNWIND [null] AS k
      MATCH (n:T {id: k}) RETURN n.id""");
  static final Pin LIST_KEY = new Pin("""
      UNWIND [[1], [1, 2]] AS k
      MATCH (n:T {id: k}) RETURN n.id""");
  static final Pin MAP_KEY = new Pin("""
      UNWIND [{id: 1}] AS k
      MATCH (n:T {id: k}) RETURN n.id""");
  static final Pin NUMBER_AGAINST_TEXT = new Pin("""
      UNWIND [1] AS k
      MATCH (n:S {code: k}) RETURN n.code""", "1");
  static final Pin TEXT_AGAINST_NUMBER = new Pin("""
      UNWIND ['1'] AS k
      MATCH (n:T {id: k}) RETURN n.id""", "1");

  // The same on U, whose properties have no index: the key is converted as well
  static final Pin KEYS_OF_SEVERAL_KINDS_NO_INDEX = new Pin("""
      UNWIND [1, '1', 1.0, null, [1], {id: 1}, 2] AS k
      MATCH (n:U {id: k}) RETURN n.id""", "1", "1", "1", "2");
  static final Pin TEXT_AGAINST_NUMBER_NO_INDEX = new Pin("""
      UNWIND ['1', '3'] AS k
      MATCH (n:U {id: k}) RETURN k, n.name""", "1-a", "3-c");
  // Texts a declaration reads as one of its values though they are not in the shape a value is stored as: the hash join cannot key
  // them, the comparison with the declared-type conversion decides
  static final Pin TEXTS_A_DECLARATION_READS_NO_INDEX = new Pin("""
      UNWIND ['+1', '1', '01', ' 2'] AS k
      MATCH (n:U {id: k}) RETURN k, n.name""", "+1-a", "1-a", "01-a");
  static final Pin BOOLEAN_TEXTS_NO_INDEX = new Pin("""
      UNWIND ['TRUE', 'true', 'False', 'yes'] AS k
      MATCH (n:U {flag: k}) RETURN k, n.name""", "TRUE-a", "true-a");
  static final Pin DOUBLE_TEXTS_NO_INDEX = new Pin("""
      UNWIND [' 1.5', '1.5', '+1.5', '1.5e0', '15E-1', '.15e1', 'x1.5'] AS k
      MATCH (n:U {v: k}) RETURN k, n.name""", " 1.5-a", "1.5-a", "+1.5-a", "1.5e0-a", "15E-1-a", ".15e1-a");
  static final Pin TEXT_AGAINST_NUMBER_IN_A_WHERE_NO_INDEX = new Pin("""
      UNWIND ['1', '3'] AS k
      MATCH (n:U) WHERE n.id = k RETURN k, n.name""", "1-a", "3-c");
  static final Pin NUMBER_AGAINST_TEXT_NO_INDEX = new Pin("""
      UNWIND [1, 2] AS k
      MATCH (n:U {code: k}) RETURN k, n.name""", "1-a");

  // More input rows than the steps seek a range or a prefix for, before they walk the type once for all the rows
  static final Pin RANGE_OVER_MANY_ROWS = new Pin("""
      UNWIND range(1, 12) AS k
      MATCH (n:T) WHERE n.id > k RETURN k, n.id""", "1-2", "1-3", "1-4", "1-5", "2-3", "2-4", "2-5", "3-4", "3-5", "4-5");
  static final Pin STARTS_WITH_OVER_MANY_ROWS = new Pin("""
      UNWIND ['a', 'b', '1', 'z', 'a', 'b', '1', 'z', 'a', 'b', '1', 'z'] AS p
      MATCH (n:S) WHERE n.code STARTS WITH p RETURN p, n.code""",
      "a-a1", "b-b2", "1-1", "a-a1", "b-b2", "1-1", "a-a1", "b-b2", "1-1");

  static final Pin DUPLICATE_KEYS = new Pin("""
      UNWIND [1, 1] AS k
      MATCH (n:T {id: k}) RETURN n.name""", "a", "a");
  static final Pin NO_INPUT_ROWS = new Pin("""
      UNWIND [] AS k
      MATCH (n:T {id: k}) RETURN n.name""");
  static final Pin NO_MATCHING_NODE = new Pin("""
      UNWIND [99] AS k
      MATCH (n:T {id: k}) RETURN n.name""");

  // A constant key on the partition property of a type without index: the scan prunes to the bucket of the key
  static final Pin CONSTANT_PARTITION_KEY = new Pin("""
      WITH 1 AS x
      MATCH (n:P {tenant: 'a'}) RETURN x, n.tenant""", "1-a");

  static final List<Pin> ALL = List.of(UNWIND_INLINE_MAP, WITH_KEY, WITH_NO_KEY, WITH_NO_KEY_NO_INDEX, WHERE_EQUALITY,
      WHERE_EQUALITY_REVERSED, KEY_THROUGH_A_FUNCTION, NO_INDEX, COMPOSITE_KEY, COMPOSITE_PREFIX, KEY_PLUS_A_CONSTANT, IN_LIST, RANGE,
      RANGE_BOTH_BOUNDS, STARTS_WITH, STARTS_WITH_NO_INDEX, DISJUNCTION, NO_LABEL, LABEL_DISJUNCTION, RECORD_ID, ELEMENT_ID, FREE_HOP,
      BOUND_AND_FREE, TWO_FREE_PARTS, KEYED_BY_ANOTHER, THREE_SEGMENTS, KEYS_OF_SEVERAL_KINDS, NULL_KEY, LIST_KEY, MAP_KEY,
      NUMBER_AGAINST_TEXT, TEXT_AGAINST_NUMBER, KEYS_OF_SEVERAL_KINDS_NO_INDEX, TEXT_AGAINST_NUMBER_NO_INDEX,
      TEXT_AGAINST_NUMBER_IN_A_WHERE_NO_INDEX, NUMBER_AGAINST_TEXT_NO_INDEX, TEXTS_A_DECLARATION_READS_NO_INDEX, BOOLEAN_TEXTS_NO_INDEX,
      DOUBLE_TEXTS_NO_INDEX, RANGE_OVER_MANY_ROWS, STARTS_WITH_OVER_MANY_ROWS, DUPLICATE_KEYS, NO_INPUT_ROWS, NO_MATCHING_NODE, CONSTANT_PARTITION_KEY);

  @Override
  protected void beginTest() {
    database.command("sql", "CREATE VERTEX TYPE T");
    database.command("sql", "CREATE PROPERTY T.id INTEGER");
    database.command("sql", "CREATE PROPERTY T.name STRING");
    database.command("sql", "CREATE PROPERTY T.ref INTEGER");
    database.command("sql", "CREATE INDEX ON T (id) UNIQUE");
    database.command("sql", "CREATE VERTEX TYPE U");
    database.command("sql", "CREATE PROPERTY U.id INTEGER");
    database.command("sql", "CREATE PROPERTY U.code STRING");
    database.command("sql", "CREATE PROPERTY U.flag BOOLEAN");
    database.command("sql", "CREATE PROPERTY U.v DOUBLE");
    database.command("sql", "CREATE VERTEX TYPE C");
    database.command("sql", "CREATE PROPERTY C.k1 INTEGER");
    database.command("sql", "CREATE PROPERTY C.k2 INTEGER");
    database.command("sql", "CREATE INDEX ON C (k1, k2) NOTUNIQUE");
    database.command("sql", "CREATE VERTEX TYPE S");
    database.command("sql", "CREATE PROPERTY S.code STRING");
    database.command("sql", "CREATE INDEX ON S (code) NOTUNIQUE");
    database.command("sql", "CREATE VERTEX TYPE Q");
    database.command("sql", "CREATE PROPERTY Q.id INTEGER");
    database.command("sql", "CREATE INDEX ON Q (id) UNIQUE");
    database.command("sql", "CREATE VERTEX TYPE A");
    database.command("sql", "CREATE PROPERTY A.id INTEGER");
    database.command("sql", "CREATE INDEX ON A (id) UNIQUE");
    database.command("sql", "CREATE EDGE TYPE R");
    // The partitioned strategy needs a unique index on its property when it is set; dropped afterwards, the scan prunes by itself
    database.transaction(() -> {
      database.getSchema().buildVertexType().withName("P").withTotalBuckets(4).create();
      database.command("sql", "CREATE PROPERTY P.tenant STRING");
      database.command("sql", "CREATE INDEX ON P (tenant) UNIQUE");
      database.command("sql", "ALTER TYPE P BucketSelectionStrategy `partitioned('tenant')`");
    });
    database.transaction(() -> {
      for (final Index index : database.getSchema().getType("P").getAllIndexes(false))
        database.getSchema().dropIndex(index.getName());
    });

    database.transaction(() -> {
      t(1, "a", 2);
      t(2, "b", 3);
      t(3, "c", 1);
      t(4, "ab", 4);
      t(5, "x5", 99);
      database.newVertex("T").set("name", "none").save();
      database.newVertex("U").set("id", 1).set("name", "a").set("code", "1").set("flag", true).set("v", 1.5).save();
      database.newVertex("U").set("id", 2).set("name", "b").save();
      database.newVertex("U").set("id", 3).set("name", "c").save();
      database.newVertex("U").set("name", "none").save();
      database.newVertex("C").set("k1", 1).set("k2", 1).save();
      database.newVertex("C").set("k1", 1).set("k2", 2).save();
      database.newVertex("C").set("k1", 2).set("k2", 1).save();
      database.newVertex("C").set("name", "none").save();
      for (final String code : new String[] { "a1", "1", "b2" })
        database.newVertex("S").set("code", code).save();
      database.newVertex("S").set("name", "none").save();
      for (final String tenant : new String[] { "a", "b", "c" })
        database.newVertex("P").set("tenant", tenant).save();
      database.newVertex("Q").set("id", 1).save();
      database.newVertex("Q").set("id", 7).save();
      database.newVertex("Q").set("name", "none").save();
      final MutableVertex a1 = vertex("A", 1);
      final MutableVertex a2 = vertex("A", 2);
      final MutableVertex a3 = vertex("A", 3);
      vertex("A", 4);
      final MutableVertex noId = database.newVertex("A").set("name", "none").save();
      a1.newEdge("R", a2).set("n", 1).save();
      a2.newEdge("R", a3).set("n", 2).save();
      a1.newEdge("R", a3).set("n", 3).save();
      a3.newEdge("R", a1).set("n", 4).save();
      noId.newEdge("R", a1).set("n", 5).save();
    });
  }

  @Test
  void theShapesOfTheIssue() {
    assertPins(UNWIND_INLINE_MAP, WITH_KEY, WITH_NO_KEY, WITH_NO_KEY_NO_INDEX);
  }

  @Test
  void aKeyWrittenInEveryWay() {
    assertPins(WHERE_EQUALITY, WHERE_EQUALITY_REVERSED, KEY_THROUGH_A_FUNCTION, NO_INDEX, COMPOSITE_KEY, COMPOSITE_PREFIX,
        KEY_PLUS_A_CONSTANT);
  }

  /** The list of an IN the row gives is sought in the index, one key at a time, for every input row. */
  @Test
  void anInListFromTheRowIsSought() {
    assertPins(IN_LIST);
    assertThat(explain(IN_LIST.query())).contains("MultiTypeIndexNestedLoopJoin(n:T) [list: n.id IN").doesNotContain("NodeByLabelScan");
    assertThat(profile(IN_LIST.query())).contains("MultiTypeIndexNestedLoopJoin(n:T) [index: T[id]");
  }

  /**
   * A range or a prefix the row bounds, on a property an ordered index covers, keeps the steps, which read it in the index for each
   * input row. Without such an index the bound is a filter of the optimizer's join.
   */
  @Test
  void aRangeFromTheRowKeepsItsRoute() {
    assertKeepTheSteps(RANGE, RANGE_BOTH_BOUNDS, STARTS_WITH);
    assertThat(profile(RANGE.query())).contains("MATCH NODE (n:T) [index: T[id], range");
    assertThat(profile(STARTS_WITH.query())).contains("MATCH NODE (n:S) [index: S[code], range");
    assertPins(STARTS_WITH_NO_INDEX);
  }

  @Test
  void aDisjunctionThatIsNoKey() {
    assertPins(DISJUNCTION);
  }

  @Test
  void aNodeWithoutLabelALabelDisjunctionAndARecordId() {
    assertPins(NO_LABEL, LABEL_DISJUNCTION, RECORD_ID, ELEMENT_ID);
  }

  /**
   * A node without a label is sought in the indexes of every vertex type, once per input row, when they cover every vertex; with a
   * type no index covers ({@link #NO_LABEL}), the hash join reads the vertices once.
   */
  @Test
  void aNodeWithoutLabelIsSought() {
    assertThat(explain(NO_LABEL.query())).contains("ValueHashJoin");

    final DatabaseFactory factory = new DatabaseFactory(getDatabasePath() + "-unlabelled");
    if (factory.exists())
      factory.open().drop();
    final Database indexed = factory.create();
    try {
      for (final String type : List.of("X", "Y")) {
        indexed.command("sql", "CREATE VERTEX TYPE " + type);
        indexed.command("sql", "CREATE PROPERTY " + type + ".uuid STRING");
        indexed.command("sql", "CREATE INDEX ON " + type + " (uuid) UNIQUE");
      }
      indexed.transaction(() -> {
        indexed.newVertex("X").set("uuid", "x1").save();
        indexed.newVertex("Y").set("uuid", "y1").save();
      });
      for (final Pin pin : List.of(new Pin("UNWIND ['y1', 'x1', 'z'] AS k MATCH (n {uuid: k}) RETURN n.uuid", "y1", "x1"),
          new Pin("UNWIND [['x1', 'z'], [], ['y1']] AS ks MATCH (n) WHERE n.uuid IN ks RETURN n.uuid", "x1", "y1"))) {
        assertThat(rows(indexed, pin.query())).as(pin.query()).containsExactly(pin.rows());
        try (final ResultSet rs = indexed.query("opencypher", "PROFILE " + pin.query())) {
          while (rs.hasNext())
            rs.next();
          assertThat(rs.getExecutionPlan().get().prettyPrint(0, 2)).as(pin.query()).contains("MultiTypeIndexNestedLoopJoin(n) [index: ")
              .contains("X[uuid]").contains("Y[uuid]").doesNotContain("AllNodesScan");
        }
        assertBothPathsAgree(indexed, pin.query());
      }
    } finally {
      indexed.drop();
      factory.close();
    }
  }

  /** A label disjunction is sought in the indexes of the types of its labels, once per input row. */
  @Test
  void aLabelDisjunctionIsSought() {
    assertThat(explain(LABEL_DISJUNCTION.query())).contains("MultiTypeIndexNestedLoopJoin(n:T|Q) [id=k")
        .doesNotContain("NodeByLabelDisjunctionScan");
    assertThat(profile(LABEL_DISJUNCTION.query())).contains("T[id]").contains("Q[id]").doesNotContain("A[id]");
  }

  /** A record id the row names is looked up, one record per input row: the types are never walked. */
  @Test
  void aRecordIdFromTheRowIsLookedUp() {
    assertThat(explain(RECORD_ID.query())).contains("IdNestedLoopJoin(n) [id=r.rid").doesNotContain("AllNodesScan");
    assertThat(explain(ELEMENT_ID.query())).contains("IdNestedLoopJoin(n) [id=r.eid").doesNotContain("AllNodesScan");
    final String byId = "MATCH (t:T) WHERE t.id IN [1, 3] WITH collect(id(t)) AS ids UNWIND ids AS i MATCH (n:T) WHERE id(n) = i "
        + "RETURN n.name";
    assertPins(new Pin(byId, "a", "c"));
    // the two T read to make the ids, then one record per id
    long before = readRecords();
    rows(byId);
    final long lookedUp = readRecords() - before;
    before = readRecords();
    rows("MATCH (t:T) WHERE t.id IN [1, 3] RETURN t.name");
    assertThat(lookedUp).isLessThanOrEqualTo(readRecords() - before + 2);
  }

  @Test
  void freePartsBesideAndAfterOthers() {
    assertPins(FREE_HOP, BOUND_AND_FREE, TWO_FREE_PARTS, THREE_SEGMENTS);
  }

  @Test
  void aFreePartIsSoughtFromAnotherOne() {
    assertPins(KEYED_BY_ANOTHER);
    // b is sought with the key a holds, not crossed with a
    assertThat(explain(KEYED_BY_ANOTHER.query())).contains("IndexNestedLoopJoin(a:T)")
        .contains("IndexNestedLoopJoin(b:T) [index=T[id], id=a.ref]").doesNotContain("CartesianProduct").doesNotContain("NodeByLabelScan");
  }

  /**
   * A key the row gives to an index is sought once per input row, whichever way it is written: inline map, WHERE equality either way
   * round, through a function, a whole composite key, its prefix, a key plus a constant. The type is never scanned.
   */
  @Test
  void everyKeyShapeIsSought() {
    for (final Pin pin : List.of(UNWIND_INLINE_MAP, WITH_KEY, WHERE_EQUALITY, WHERE_EQUALITY_REVERSED, KEY_THROUGH_A_FUNCTION,
        COMPOSITE_KEY, COMPOSITE_PREFIX, KEY_PLUS_A_CONSTANT))
      assertThat(explain(pin.query())).as(pin.query()).contains("InputRows()").contains("IndexNestedLoopJoin(n:")
          .doesNotContain("NodeByLabelScan").doesNotContain("CartesianProduct").doesNotContain("ValueHashJoin");
    assertPins(UNWIND_INLINE_MAP, WITH_KEY, KEY_THROUGH_A_FUNCTION);
  }

  /** A key the row gives to a property with no index probes one scan of the type, through a hash join built on it. */
  @Test
  void aKeyWithoutIndexProbesOneScan() {
    for (final Pin pin : List.of(NO_INDEX, TEXT_AGAINST_NUMBER_NO_INDEX, TEXT_AGAINST_NUMBER_IN_A_WHERE_NO_INDEX,
        NUMBER_AGAINST_TEXT_NO_INDEX, KEYS_OF_SEVERAL_KINDS_NO_INDEX, TEXTS_A_DECLARATION_READS_NO_INDEX, BOOLEAN_TEXTS_NO_INDEX,
        DOUBLE_TEXTS_NO_INDEX))
      assertThat(explain(pin.query())).as(pin.query()).contains("ValueHashJoin").contains("NodeByLabelScan(n:U)")
          .doesNotContain("[build=left]");
    assertPins(NO_INDEX);
  }

  /** A text a declaration reads as one of its values finds the node through the hash join as on the steps. */
  @Test
  void aTextTheDeclarationReadsIsFoundThroughTheHashJoin() {
    assertPins(TEXTS_A_DECLARATION_READS_NO_INDEX, BOOLEAN_TEXTS_NO_INDEX, DOUBLE_TEXTS_NO_INDEX);
  }

  /**
   * Texts shaped like numbers or booleans out of their canonical shape (an E.164 phone number, a duration code, an upper-case
   * boolean, a trailing dot, edge whitespace) on a STRING property without index are joined by the value they read as, and each
   * finds itself only: the comparison above the join rejects the texts that share a bucket without being equal (#15778).
   */
  @Test
  void numberShapedTextsOnATypeWithoutIndexFindThemselves() {
    database.command("sql", "CREATE VERTEX TYPE Phone");
    database.command("sql", "CREATE PROPERTY Phone.number STRING");
    final List<String> texts = List.of("+14155552671", "14155552671", "+14155552672", "30d", "30", "7D", "TRUE", "true", "5.", "5",
        " 42", "42");
    database.transaction(() -> {
      for (final String text : texts)
        database.newVertex("Phone").set("number", text).save();
    });
    final Pin pin = new Pin("""
        UNWIND ['+14155552671', '30d', 'TRUE', '5.', ' 42', 'x'] AS k
        MATCH (n:Phone {number: k}) RETURN n.number""", "+14155552671", "30d", "TRUE", "5.", " 42");
    assertThat(explain(pin.query())).contains("ValueHashJoin").contains("NodeByLabelScan(n:Phone)");
    assertPins(pin);

    // the first MATCH joins two types the same way
    final Pin firstMatch = new Pin("MATCH (a:Phone), (b:Phone) WHERE a.number = b.number RETURN a.number, b.number",
        texts.stream().map(t -> t + "-" + t).toArray(String[]::new));
    assertThat(explain(firstMatch.query())).contains("ValueHashJoin");
    assertThat(rows(firstMatch.query())).containsExactlyInAnyOrder(firstMatch.rows());
    assertBothPathsAgree(database, firstMatch.query());
  }

  /**
   * A first MATCH that joins two types by a hash join pairs a text the declaration of the other side reads as one of its values
   * ({@code '+1'} as INTEGER, {@code 'TRUE'} as BOOLEAN, {@code ' 1.5'} as DOUBLE) on a type without index, as the steps do: the
   * hash join used to key such a text apart from the value and lose the pair (#15778).
   */
  @Test
  void aFirstMatchHashJoinPairsATextTheDeclarationReads() {
    database.command("sql", "CREATE VERTEX TYPE K");
    database.command("sql", "CREATE PROPERTY K.k STRING");
    database.transaction(() -> {
      for (final String text : new String[] { "+1", "1", "01", " 2", "TRUE", "False", " 1.5", "+1.5", "1.5e0", "x" })
        database.newVertex("K").set("k", text).save();
    });
    for (final Pin pin : List.of(
        new Pin("MATCH (a:K), (n:U) WHERE n.id = a.k RETURN a.k, n.name", "+1-a", "1-a", "01-a"),
        new Pin("MATCH (a:K), (n:U) WHERE n.flag = a.k RETURN a.k, n.name", "TRUE-a"),
        new Pin("MATCH (a:K), (n:U) WHERE n.v = a.k RETURN a.k, n.name", " 1.5-a", "+1.5-a", "1.5e0-a"))) {
      assertThat(explain(pin.query())).as(pin.query()).contains("ValueHashJoin");
      assertPin(pin);
      assertBothPathsAgree(database, pin.query());
    }
  }

  /**
   * A first MATCH whose second node is a label disjunction keyed by the first one seeks the index of each label for each row of the
   * first, with the rows the steps give (#15778).
   */
  @Test
  void aFirstMatchLabelDisjunctionKeyedByAnotherNodeIsSought() {
    // labels large enough for a seek per row of T to cost less than a hash join built on them
    database.transaction(() -> {
      for (int i = 0; i < 2_000; i++) {
        vertex("A", 1_000 + i);
        vertex("Q", 1_000 + i);
      }
    });
    final Pin pin = new Pin("MATCH (a:T), (b:A|Q) WHERE b.id = a.id RETURN a.id, labels(b)[0], b.id", "1-A-1", "1-Q-1", "2-A-2",
        "3-A-3", "4-A-4");
    assertThat(explain(pin.query())).contains("MultiTypeIndexNestedLoopJoin").doesNotContain("InputRows");
    assertPin(pin);
    assertBothPathsAgree(database, pin.query());
  }

  /**
   * A text with more digits than a FLOAT holds ({@code '0.1000000001'}, {@code '+123456789'}) is read by a FLOAT declaration as the
   * float it rounds to, so it equals the stored value: a hash join keys it by that float reading, not by its double one, and loses no
   * row the steps find, in a MATCH after UNWIND and in a first MATCH (#15778).
   */
  @Test
  void textsAFloatDeclarationRoundsFindTheirFloat() {
    createFloatFixture();
    final Pin pin = new Pin("""
        UNWIND ['0.1000000001', ' 0.1000000001', '+0.1000000001', '1.000000001e-1', '0.1000000001f', '0.1', '+123456789',
                '123456789', '0.5000000001', 'x', '0.2'] AS k
        MATCH (n:F {f: k}) RETURN k, n.name""", FLOAT_TEXT_ROWS);
    assertThat(explain(pin.query())).contains("ValueHashJoin").contains("NodeByLabelScan(n:F)");
    assertPins(pin);

    final Pin firstMatch = new Pin("MATCH (a:FK), (n:F) WHERE n.f = a.s RETURN a.s, n.name", FLOAT_TEXT_ROWS);
    assertThat(explain(firstMatch.query())).contains("ValueHashJoin");
    assertPin(firstMatch);
    assertBothPathsAgree(database, firstMatch.query());

    // a label disjunction whose other type declares the property DOUBLE: the texts a FLOAT reads apart from their double are paired
    // with every row, the others with their bucket
    final List<String> rows = new ArrayList<>(List.of(FLOAT_TEXT_ROWS));
    rows.add("0.1-htenth");
    final Pin disjunction = new Pin("MATCH (a:FK), (n:F|H) WHERE n.f = a.s RETURN a.s, n.name", rows.toArray(new String[0]));
    assertThat(explain(disjunction.query())).contains("ValueHashJoin");
    assertPin(disjunction);
    assertBothPathsAgree(database, disjunction.query());
  }

  /**
   * A double that narrows to a stored FLOAT equals it, and a hash join pairs them as the steps do; an integer is read against the
   * FLOAT through its decimal form, so 123456789 and 123456792 find no 1.23456792E8 on either path (#15778).
   */
  @Test
  void numbersThatNarrowToAFloatFindIt() {
    createFloatFixture();
    final Pin pin = new Pin("""
        UNWIND [0.1000000001, 0.1, 123456789, 123456792, 0.2] AS k
        MATCH (n:F {f: k}) RETURN k, n.name""", "0.1000000001-tenth", "0.1-tenth");
    assertThat(explain(pin.query())).contains("ValueHashJoin");
    assertPins(pin);
  }

  /**
   * A FLOAT declaration added to a type that holds data converts nothing: the Long written before it still equals the double of its
   * value, and a hash join keys both by the float they narrow to (#15778).
   */
  @Test
  void dataWrittenBeforeAFloatDeclarationKeepsItsRows() {
    createFloatFixture();
    final Pin pin = new Pin("""
        UNWIND [123456789.0, 123456789, 0.1000000001, 7] AS k
        MATCH (n:L {f: k}) RETURN k, n.name""", "1.23456789E8-long", "123456789-long", "0.1000000001-double");
    assertThat(explain(pin.query())).contains("ValueHashJoin");
    assertPins(pin);
  }

  /** A double that narrows to a FLOAT of one type of a label disjunction finds it, after UNWIND and in a first MATCH (#15778). */
  @Test
  void aDoubleFindsTheFloatOfALabelDisjunction() {
    createFloatFixture();
    final Pin pin = new Pin("""
        UNWIND [0.1000000001, 0.1] AS k
        MATCH (n:F|H {f: k}) RETURN k, n.name""", "0.1000000001-tenth", "0.1-tenth", "0.1-htenth");
    assertThat(explain(pin.query())).contains("ValueHashJoin");
    assertPins(pin);

    final Pin firstMatch = new Pin("MATCH (a:D), (n:F|H) WHERE n.f = a.d RETURN a.d, n.name", "0.1000000001-tenth", "0.1-tenth",
        "0.1-htenth");
    assertThat(explain(firstMatch.query())).contains("ValueHashJoin");
    assertPin(firstMatch);
    assertBothPathsAgree(database, firstMatch.query());
  }

  /**
   * A FLOAT in a property no type declares (written through the API) equals a double that narrows to it: a hash join finds it after
   * UNWIND and in a first MATCH (#15778).
   */
  @Test
  void aDoubleFindsAnUndeclaredFloat() {
    createFloatFixture();
    final Pin pin = new Pin("""
        UNWIND [0.1000000001, 0.1, 0.2] AS k
        MATCH (n:G {f: k}) RETURN k, n.name""", "0.1000000001-gtenth", "0.1-gtenth");
    assertThat(explain(pin.query())).contains("ValueHashJoin");
    assertPins(pin);

    final Pin firstMatch = new Pin("MATCH (a:D), (n:G) WHERE n.f = a.d RETURN a.d, n.name", "0.1000000001-gtenth", "0.1-gtenth");
    assertThat(explain(firstMatch.query())).contains("ValueHashJoin");
    assertPin(firstMatch);
    assertBothPathsAgree(database, firstMatch.query());
  }

  /** A label whose subtype alone declares the property FLOAT: its texts and doubles find the subtype's FLOAT (#15778). */
  @Test
  void aSubtypeDeclaringFloatUnderTheLabelIsFound() {
    createFloatFixture();
    final Pin pin = new Pin("""
        UNWIND ['0.1000000001', 0.1000000001, '+123456789', 'x'] AS k
        MATCH (n:FP {f: k}) RETURN k, n.name""", "0.1000000001-ptenth", "0.1000000001-ptenth", "+123456789-pbig");
    assertThat(explain(pin.query())).contains("ValueHashJoin");
    assertPins(pin);
  }

  /**
   * A read whose record the plan does not know (a node without label, a node of an earlier clause) may meet a FLOAT declaration:
   * the text of an integer a FLOAT reads apart from its value ('+123456789') still finds its FLOAT (#15778).
   */
  @Test
  void aReadOfAnUnknownRecordFindsTheFloatADeclarationReads() {
    createFloatFixture();
    final Pin unlabelled = new Pin("""
        UNWIND ['+123456789', 0.1000000001] AS k
        MATCH (n) WHERE n.f = k RETURN k, n.name""", "+123456789-big", "+123456789-pbig", "0.1000000001-tenth",
        "0.1000000001-ptenth", "0.1000000001-gtenth", "0.1000000001-double", "+123456789-pdbig", "0.1000000001-pdtenth");
    assertPins(unlabelled);

    final Pin earlierClause = new Pin("""
        MATCH (n:F) WITH n
        MATCH (a:FK) WHERE n.f = a.s RETURN a.s, n.name""", FLOAT_TEXT_ROWS);
    assertThat(explain(earlierClause.query())).contains("ValueHashJoin");
    assertPins(earlierClause);

    final Pin earlierClauseDoubles = new Pin("""
        MATCH (n:F) WITH n
        MATCH (a:D) WHERE n.f = a.d RETURN a.d, n.name""", "0.1000000001-tenth", "0.1-tenth");
    assertThat(explain(earlierClauseDoubles.query())).contains("ValueHashJoin");
    assertPins(earlierClauseDoubles);
  }

  /**
   * A FLOAT written into a property before it was declared DOUBLE equals the text of an integer the DOUBLE declaration reads as the
   * double that narrows to it: a hash join finds it after UNWIND and in a first MATCH (#15778).
   */
  @Test
  void aFloatWrittenBeforeADoubleDeclarationIsFoundByAText() {
    createFloatFixture();
    final Pin pin = new Pin("""
        UNWIND ['123456789', '0.1000000001', 'x'] AS k
        MATCH (n:PD {f: k}) RETURN k, n.name""", "123456789-pdbig", "0.1000000001-pdtenth");
    assertThat(explain(pin.query())).contains("ValueHashJoin");
    assertPins(pin);

    final Pin firstMatch = new Pin("MATCH (a:FK), (n:PD) WHERE n.f = a.s RETURN a.s, n.name", "123456789-pdbig", "+123456789-pdbig",
        "0.1000000001-pdtenth", " 0.1000000001-pdtenth", "+0.1000000001-pdtenth", "1.000000001e-1-pdtenth", "0.1000000001f-pdtenth",
        "0.1-pdtenth");
    assertThat(explain(firstMatch.query())).contains("ValueHashJoin");
    assertPin(firstMatch);
    assertBothPathsAgree(database, firstMatch.query());
  }

  private static final String[] FLOAT_TEXT_ROWS = { "0.1000000001-tenth", " 0.1000000001-tenth", "+0.1000000001-tenth",
      "1.000000001e-1-tenth", "0.1000000001f-tenth", "0.1-tenth", "+123456789-big", "123456789-big", "0.5000000001-half" };

  private void createFloatFixture() {
    database.command("sql", "CREATE VERTEX TYPE F");
    database.command("sql", "CREATE PROPERTY F.f FLOAT");
    database.command("sql", "CREATE VERTEX TYPE FK");
    database.command("sql", "CREATE PROPERTY FK.s STRING");
    database.command("sql", "CREATE VERTEX TYPE H");
    database.command("sql", "CREATE PROPERTY H.f DOUBLE");
    database.command("sql", "CREATE VERTEX TYPE G");
    database.command("sql", "CREATE VERTEX TYPE D");
    database.command("sql", "CREATE PROPERTY D.d DOUBLE");
    database.command("sql", "CREATE VERTEX TYPE L");
    database.command("sql", "CREATE VERTEX TYPE FP");
    database.command("sql", "CREATE VERTEX TYPE FPF EXTENDS FP");
    database.command("sql", "CREATE PROPERTY FPF.f FLOAT");
    database.command("sql", "CREATE VERTEX TYPE PD");
    database.transaction(() -> {
      database.newVertex("F").set("name", "tenth").set("f", 0.1f).save();
      database.newVertex("F").set("name", "big").set("f", 1.23456792E8f).save();
      database.newVertex("F").set("name", "half").set("f", 0.5f).save();
      database.newVertex("F").set("name", "none").save();
      database.newVertex("H").set("name", "htenth").set("f", 0.1).save();
      for (final String text : new String[] { "0.1000000001", " 0.1000000001", "+0.1000000001", "1.000000001e-1", "0.1000000001f",
          "0.1", "+123456789", "123456789", "0.5000000001", "x", "0.2" })
        database.newVertex("FK").set("s", text).save();
      // a FLOAT in a property no type declares, written through the API
      database.newVertex("G").set("name", "gtenth").set("f", 0.1f).save();
      database.newVertex("D").set("d", 0.1000000001).save();
      database.newVertex("D").set("d", 0.1).save();
      // enough rows for a first MATCH to join them by a hash join
      for (int i = 0; i < 300; i++) {
        database.newVertex("D").set("d", 1000.5 + i).save();
        database.newVertex("G").set("name", "g" + i).set("f", 5000.5f + i).save();
      }
      database.newVertex("L").set("name", "long").set("f", 123456789L).save();
      database.newVertex("L").set("name", "double").set("f", 0.1000000001).save();
      database.newVertex("FPF").set("name", "ptenth").set("f", 0.1f).save();
      database.newVertex("FPF").set("name", "pbig").set("f", 1.23456792E8f).save();
      database.newVertex("PD").set("name", "pdbig").set("f", 1.23456792E8f).save();
      database.newVertex("PD").set("name", "pdtenth").set("f", 0.1f).save();
    });
    // declared after the data: the Long, the Double and the FLOATs stay as they were written. Through the API, which does not read the
    // stored records: CREATE PROPERTY refuses them since #15826, but a database declared before can hold them
    database.getSchema().getType("L").createProperty("f", Type.FLOAT);
    database.getSchema().getType("PD").createProperty("f", Type.DOUBLE);
  }

  /** Nothing keys the node: the input rows are crossed with the type. */
  @Test
  void noKeyIsAProduct() {
    for (final Pin pin : List.of(WITH_NO_KEY, WITH_NO_KEY_NO_INDEX))
      assertThat(explain(pin.query())).as(pin.query()).contains("CartesianProduct").contains("InputRows()");
    assertPins(WITH_NO_KEY, WITH_NO_KEY_NO_INDEX);
  }

  /** Review Focus 2: two relationships of one MATCH, one bound before the join and one after it, never bind the same relationship. */
  @Test
  void relationshipsOfOneMatchStayDistinctAcrossTheJoin() {
    final Pin keyedByTheNode = new Pin("""
        MATCH (a:A {id: 1}) WITH a
        MATCH (a)-[r:R]->(b), (c:A {id: a.id})-[s:R]->(d) RETURN r.n, s.n""", "1-3", "3-1");
    final Pin keyedByAValue = new Pin("""
        MATCH (a:A {id: 1}) WITH a, 1 AS x
        MATCH (a)-[r:R]->(b), (c:A {id: x})-[s:R]->(d) RETURN r.n, s.n""", "1-3", "3-1");
    final Pin noBoundNode = new Pin("""
        WITH 1 AS x
        MATCH (a:A {id: 1})-[r:R]->(b), (c:A {id: x})-[s:R]->(d) RETURN r.n, s.n""", "1-3", "3-1");
    assertPins(keyedByTheNode, keyedByAValue, noBoundNode);
    assertThat(explain(keyedByTheNode.query())).contains("InputRows(a)").contains("IndexNestedLoopJoin(c:A)");
  }

  /**
   * Review Focus 1: a type larger than the budget of a join buffer, joined onto few input rows, answers as on the steps. Past the
   * budget the product and the hash join read the type again for each input row instead of failing.
   */
  @Test
  void aLargeTypeJoinedOntoFewRowsStillAnswers() {
    database.transaction(() -> {
      for (int i = 0; i < 5_000; i++)
        database.newVertex("U").set("id", 100 + i).set("name", "u" + i).save();
    });
    database.getConfiguration().setValue(GlobalConfiguration.QUERY_MAX_HEAP_ELEMENTS_ALLOWED_PER_OP, 1_000L);
    try {
      final Pin oneRow = new Pin("UNWIND [1] AS x MATCH (n:U) RETURN count(n)", "5004");
      final Pin threeRows = new Pin("UNWIND [1, 2, 3] AS x MATCH (n:U) RETURN count(n)", "15012");
      final Pin withOne = new Pin("WITH 1 AS x MATCH (n:U) RETURN count(n)", "5004");
      assertThat(explain(threeRows.query())).contains("CartesianProduct");
      assertPins(oneRow, threeRows, withOne);

      final Pin oneKey = new Pin("UNWIND [150] AS k MATCH (n:U {id: k}) RETURN n.name", "u50");
      final Pin threeKeys = new Pin("UNWIND [150, 9, 5099] AS k MATCH (n:U {id: k}) RETURN k, n.name", "150-u50", "5099-u4999");
      assertThat(explain(threeKeys.query())).contains("ValueHashJoin");
      assertPins(oneKey, threeKeys);
    } finally {
      database.getConfiguration().setValue(GlobalConfiguration.QUERY_MAX_HEAP_ELEMENTS_ALLOWED_PER_OP,
          GlobalConfiguration.QUERY_MAX_HEAP_ELEMENTS_ALLOWED_PER_OP.getDefValue());
    }
  }

  @Test
  void keysOfSeveralKindsInOneExecution() {
    assertPins(KEYS_OF_SEVERAL_KINDS);
  }

  @Test
  void aKeyOfAnotherKindLosesNoRowAndAddsNone() {
    assertPins(NULL_KEY, LIST_KEY, MAP_KEY, NUMBER_AGAINST_TEXT, TEXT_AGAINST_NUMBER);
  }

  @Test
  void aKeyOfAnotherKindOnATypeWithoutIndex() {
    assertPins(KEYS_OF_SEVERAL_KINDS_NO_INDEX, TEXT_AGAINST_NUMBER_NO_INDEX, TEXT_AGAINST_NUMBER_IN_A_WHERE_NO_INDEX,
        NUMBER_AGAINST_TEXT_NO_INDEX);
  }

  @Test
  void aRangeAndAPrefixOverMoreRowsThanTheStepsSeekFor() {
    assertKeepTheSteps(RANGE_OVER_MANY_ROWS, STARTS_WITH_OVER_MANY_ROWS);
  }

  @Test
  void duplicateKeysNoInputRowsAndAKeyMatchingNoNode() {
    assertPins(DUPLICATE_KEYS, NO_INPUT_ROWS, NO_MATCHING_NODE);
  }

  /**
   * A join onto input rows the clauses before can only give one of streams its right side to that row, with no buffer or table, when
   * the planner knows it: an UNWIND of a one-element list, a WITH over an aggregation without grouping keys, a WITH ... LIMIT 1, a
   * chain of them. Rows the count of which is not known keep the table the first row fills (#15778).
   */
  @Test
  void aJoinOntoOneInputRowStreamsItsRightSide() {
    final Pin unwindOfOne = new Pin("UNWIND [2] AS k MATCH (n:U {id: k}) RETURN k, n.name", "2-b");
    final Pin aggregation = new Pin("MATCH (a:A) WITH count(a) AS c MATCH (n:U) WHERE n.id = c - 2 RETURN c, n.name", "5-c");
    final Pin limitOne = new Pin("UNWIND [3, 1, 2] AS k WITH k LIMIT 1 MATCH (n:U {id: k}) RETURN k, n.name", "3-c");
    final Pin chain = new Pin("WITH 2 AS x UNWIND [x] AS k MATCH (n:U {id: k}) RETURN k, n.name", "2-b");
    for (final Pin pin : List.of(unwindOfOne, WITH_NO_KEY_NO_INDEX, aggregation, limitOne, chain))
      assertThat(explain(pin.query())).as(pin.query()).contains("[one input row]");
    // with a key, the right rows are compared with it as they stream, never merged with the row for a filter to read it
    assertThat(explain(unwindOfOne.query())).contains("ValueHashJoin").doesNotContain("CartesianProduct");
    assertPins(unwindOfOne, WITH_NO_KEY_NO_INDEX, aggregation, limitOne, chain);

    final Pin bound = new Pin("MATCH (a:A) WITH a.id AS k MATCH (n:U {id: k}) RETURN k, n.name", "1-a", "2-b", "3-c");
    final Pin collected = new Pin("WITH collect(2) AS l UNWIND l AS k MATCH (n:U {id: k}) RETURN k, n.name", "2-b");
    for (final Pin pin : List.of(NO_INDEX, bound, collected))
      assertThat(explain(pin.query())).as(pin.query()).doesNotContain("[one input row]");
    assertPins(NO_INDEX, bound, collected);
  }

  /**
   * A count over the free part answers as the steps do: {@code WITH x MATCH (n:T) RETURN count(n)} counts the type once per input
   * row.
   */
  @Test
  void aCountOverAFreePartAnswersAsTheSteps() {
    final Pin withOne = new Pin("WITH 1 AS x MATCH (n:T) RETURN count(n)", "6");
    final Pin twoRows = new Pin("UNWIND [1, 2] AS x MATCH (n:T) RETURN x, count(n)", "1-6", "2-6");
    final Pin countStar = new Pin("UNWIND [1, 2] AS x MATCH (n:T) RETURN count(*)", "12");
    assertPins(withOne, twoRows, countStar);
  }

  /**
   * Review Focus 5: one text run with one input row and with ten thousand is planned once, and the run with one row reads no more
   * than the records of one seek.
   */
  @Test
  void oneCachedPlanServesOneRowAndManyRows() {
    database.transaction(() -> {
      for (int i = 0; i < 10_000; i++)
        t(1_000 + i, "n" + i, 0);
    });
    final List<Integer> many = new ArrayList<>();
    for (int i = 0; i < 10_000; i++)
      many.add(1_000 + i);
    final String query = "UNWIND $keys AS k MATCH (n:T {id: k}) RETURN n.id";

    final CypherPlanningObserver previous = CypherPlanningObserver.installed();
    final int[] planned = new int[1];
    CypherPlanningObserver.install(new CypherPlanningObserver() {
      @Override
      public void routed(final DatabaseInternal db, final CypherStatement statement, final Map<String, Object> parameters,
          final String queryText, final LegacyRoute route, final OptimizerDecline decline, final boolean optimizerFailed,
          final PhysicalPlan physicalPlan) {
      }

      @Override
      public void plannedWithoutGate(final GatelessPlan site, final CypherStatement statement) {
      }

      @Override
      public void segmentRouted(final CypherStatement statement, final String queryText, final MatchSegment segment,
          final LegacyRoute route, final OptimizerDecline decline) {
        if (query.equals(queryText))
          ++planned[0];
      }
    });
    try {
      assertThat(count(query, Map.of("keys", many))).isEqualTo(10_000);
      final long before = readRecords();
      assertThat(count(query, Map.of("keys", List.of(1_500)))).isEqualTo(1);
      assertThat(readRecords() - before).as("the records of one seek").isLessThanOrEqualTo(2);
      assertThat(count(query, Map.of("keys", many))).isEqualTo(10_000);
    } finally {
      CypherPlanningObserver.install(previous);
    }
    assertThat(planned[0]).as("segments planned").isEqualTo(1);
  }

  private long count(final String query, final Map<String, Object> parameters) {
    long count = 0;
    try (final ResultSet rs = database.query("opencypher", query, parameters)) {
      while (rs.hasNext()) {
        rs.next();
        ++count;
      }
    }
    return count;
  }

  @Test
  void aConstantKeyOnThePartitionPropertyPrunes() {
    assertPins(CONSTANT_PARTITION_KEY);
    assertThat(profile(CONSTANT_PARTITION_KEY.query())).contains("[partition:");
  }

  /** The values LOAD CSV reads are texts: against the declared INTEGER key they are converted, as a literal text would be. */
  @Test
  void loadCsvWithHeaders() throws IOException {
    final String url = csv("keys.csv", "id\n1\n3\n9\n");
    assertPins(new Pin("LOAD CSV WITH HEADERS FROM '" + url + "' AS row MATCH (n:T {id: row.id}) RETURN n.name", "a", "c"),
        new Pin("LOAD CSV WITH HEADERS FROM '" + url + "' AS row MATCH (n:T) WHERE n.id = row.id RETURN n.name", "a", "c"),
        new Pin("LOAD CSV WITH HEADERS FROM '" + url + "' AS row MATCH (n:T {id: toInteger(row.id)}) RETURN row.id, n.name", "1-a",
            "3-c"),
        new Pin("LOAD CSV WITH HEADERS FROM '" + url + "' AS row MATCH (n:S {code: row.id}) RETURN n.code", "1"));
  }

  @Test
  void inputOrderIsKept() {
    assertThat(rows("UNWIND [3, 1, 2] AS k MATCH (n:T {id: k}) RETURN n.id")).containsExactly("3", "1", "2");
    assertThat(rows("UNWIND [3, 1, 2] AS k MATCH (n:U {id: k}) RETURN n.id")).containsExactly("3", "1", "2");
  }

  /** A type without index joined onto many input rows streams them: a LIMIT stops the reading of the records that give the keys. */
  @Test
  void aLimitAfterAJoinWithoutIndexStopsReadingTheInput() {
    database.transaction(() -> {
      for (int i = 0; i < 10_000; i++)
        t(1_000 + i, "n" + i, 0);
    });
    final String query = "MATCH (t:T) WITH t.id % 3 + 1 AS k MATCH (n:U {id: k}) RETURN n.id LIMIT 1";
    assertThat(explain(query)).contains("InputRows").doesNotContain("IndexNestedLoopJoin");
    assertThat(readRecordsFor(query)).as(query).isLessThan(5_000);
  }

  /**
   * A null key of an input row matches nothing in a hash join over a type without index, as on the steps. The join decides each pair
   * it hands on with the Cypher {@code =} again, so mapping a null key to a hashable value in {@code EquiJoinKey} does not change
   * these rows; {@code ValueHashJoinTest} pins the key itself.
   */
  @Test
  void aNullKeyMatchesNothingInAHashJoin() {
    database.transaction(() -> {
      for (int i = 0; i < 5_000; i++)
        database.newVertex("U").set("id", 100 + i).set("name", "u" + i).save();
    });
    final Pin pin = new Pin("UNWIND [1, null, 150, null, 9] AS k MATCH (n:U {id: k}) RETURN k, n.name", "1-a", "150-u50");
    assertThat(explain(pin.query())).contains("ValueHashJoin");
    assertPins(pin);
  }

  /** The input is read a row at a time: one row of the answer reads the records of a few seeks, not one per input row. */
  @Test
  void aLimitAfterTheMatchStopsReadingTheInput() throws IOException {
    database.transaction(() -> {
      for (int i = 0; i < 10_000; i++)
        t(1_000 + i, "n" + i, 0);
    });
    final StringBuilder lines = new StringBuilder("id\n");
    for (int i = 0; i < 10_000; i++)
      lines.append(1_000 + i).append('\n');
    final String url = csv("ten-thousand.csv", lines.toString());

    for (final String query : List.of("UNWIND range(1000, 10999) AS k MATCH (n:T {id: k}) RETURN n.id LIMIT 1",
        "LOAD CSV WITH HEADERS FROM '" + url + "' AS row MATCH (n:T {id: toInteger(row.id)}) RETURN n.id LIMIT 1")) {
      assertThat(readRecordsFor(query)).as(query).isLessThanOrEqualTo(10);
      assertBothPathsAgree(database, query);
    }
  }

  @Test
  void anIndexAddedAfterThePlanIsCached() {
    final Pin pin = new Pin("UNWIND [1, 3, 9] AS k MATCH (n:U {id: k}) RETURN k, n.name", "1-a", "3-c");
    assertPin(pin);
    database.command("sql", "CREATE INDEX ON U (id) UNIQUE");
    assertPin(pin);
  }

  @Test
  void anIndexDroppedAfterThePlanIsCached() {
    final Pin pin = new Pin("UNWIND [1, 3, 9] AS k MATCH (n:T {id: k}) RETURN k, n.name", "1-a", "3-c");
    assertPin(pin);
    database.getSchema().dropIndex("T[id]");
    assertPin(pin);
  }

  /**
   * An index dropped or rebuilt after the first row was handed out loses no row: the rows after it read the label, as the steps do
   * (#15778). The seek of each later row meets the index gone and scans the type for that row instead of failing the statement.
   */
  @Test
  void anIndexDroppedOrRebuiltWhileTheRowsStreamLosesNoRow() {
    manyRowsOf("T");
    final String single = "UNWIND range(1000, 3999) AS k MATCH (n:T {id: k}) RETURN n.id";
    assertThat(explain(single)).contains("IndexNestedLoopJoin(n:T)");
    assertThat(rowsWithDdlAfterTheFirst(single, "REBUILD INDEX `T[id]`")).hasSize(3_000).doesNotHaveDuplicates();
    assertThat(rowsWithDdlAfterTheFirst(single, "DROP INDEX `T[id]`")).hasSize(3_000).doesNotHaveDuplicates();
  }

  /** The same for the seeks of a label disjunction and of an IN list from the row, which read several indexes or keys (#15778). */
  @Test
  void anIndexDroppedWhileTheRowsOfAMultiTypeSeekStreamLosesNoRow() {
    manyRowsOf("T");
    manyRowsOf("Q");
    final String disjunction = "UNWIND range(1000, 3999) AS k MATCH (n:T|Q {id: k}) RETURN labels(n)[0] + n.id";
    assertThat(explain(disjunction)).contains("MultiTypeIndexNestedLoopJoin");
    assertThat(rowsWithDdlAfterTheFirst(disjunction, "DROP INDEX `Q[id]`")).hasSize(6_000).doesNotHaveDuplicates();

    final String inList = "UNWIND range(1000, 3999) AS k MATCH (n:T) WHERE n.id IN [k, k + 10000] RETURN n.id";
    assertThat(explain(inList)).contains("MultiTypeIndexNestedLoopJoin");
    assertThat(rowsWithDdlAfterTheFirst(inList, "DROP INDEX `T[id]`")).hasSize(3_000).doesNotHaveDuplicates();
  }

  /** Vertices of the type with the ids 1000 to 3999: more input rows than the first batch of the answer reads. */
  private void manyRowsOf(final String type) {
    database.transaction(() -> {
      for (int i = 1_000; i < 4_000; i++)
        vertex(type, i);
    });
  }

  /** The rows of a query of one column, with a schema command run after the first one was read. */
  private List<String> rowsWithDdlAfterTheFirst(final String query, final String ddl) {
    final List<String> rows = new ArrayList<>();
    try (final ResultSet rs = database.query("opencypher", query)) {
      assertThat(rs.hasNext()).isTrue();
      rows.add(firstColumn(rs.next()));
      database.command("sql", ddl);
      while (rs.hasNext())
        rows.add(firstColumn(rs.next()));
    }
    return rows;
  }

  private static String firstColumn(final Result row) {
    return String.valueOf(row.<Object>getProperty(row.getPropertyNames().iterator().next()));
  }

  /**
   * A user without read permission on the type gets the same rows as on the steps: the statement is refused whatever the key is,
   * and a statement that reads only types the user may read is answered.
   */
  @Test
  void aUserWithoutReadPermissionOnTheTypeGetsTheSameRowsAsOnTheSteps() {
    final DatabaseFactory secured = new DatabaseFactory(getDatabasePath() + "-acl").setSecurity(db -> {
    });
    if (secured.exists())
      secured.open().drop();
    final Database restricted = secured.create();
    try {
      restricted.command("sql", "CREATE VERTEX TYPE Open");
      restricted.command("sql", "CREATE PROPERTY Open.id INTEGER");
      restricted.command("sql", "CREATE INDEX ON Open (id) UNIQUE");
      restricted.command("sql", "CREATE VERTEX TYPE Secret");
      restricted.command("sql", "CREATE PROPERTY Secret.id INTEGER");
      restricted.command("sql", "CREATE INDEX ON Secret (id) UNIQUE");
      restricted.command("sql", "CREATE VERTEX TYPE Plain");
      restricted.transaction(() -> {
        for (int i = 1; i <= 3; i++) {
          restricted.newVertex("Open").set("id", i).save();
          restricted.newVertex("Secret").set("id", i).save();
          restricted.newVertex("Plain").set("id", i).save();
        }
      });
      deny(restricted, "Secret");

      for (final String query : List.of("UNWIND [2] AS k MATCH (n:Secret {id: k}) RETURN n.id",
          "UNWIND [9] AS k MATCH (n:Secret {id: k}) RETURN n.id", "UNWIND [2] AS k MATCH (n:Secret) WHERE n.id = k RETURN n.id",
          "UNWIND [9] AS k MATCH (n:Secret) WHERE n.id = k RETURN n.id", "WITH 1 AS x MATCH (n:Secret) RETURN n.id",
          "UNWIND [2] AS k MATCH (n {id: k}) RETURN n.id", "UNWIND [9] AS k MATCH (n {id: k}) RETURN n.id")) {
        assertThat(catchThrowable(() -> rows(restricted, query))).as(query).isInstanceOf(SecurityException.class);
        assertBothPathsAgree(restricted, query);
      }
      for (final Pin pin : List.of(new Pin("UNWIND [2, 9] AS k MATCH (n:Open {id: k}) RETURN n.id", "2"),
          new Pin("UNWIND [2, 9] AS k MATCH (n:Plain {id: k}) RETURN n.id", "2"))) {
        assertThat(rows(restricted, pin.query())).as(pin.query()).containsExactlyInAnyOrder(pin.rows());
        assertBothPathsAgree(restricted, pin.query());
      }
    } finally {
      DatabaseContext.INSTANCE.getContext(restricted.getDatabasePath()).setCurrentUser(null);
      restricted.drop();
      secured.close();
    }
  }

  /** The same pins over a graph analytical view, and a free relationship component of two hops walked through it. */
  @Test
  void throughAViewTheRowsAreTheSame() {
    database.command("sql", "CREATE GRAPH ANALYTICAL VIEW v VERTEX TYPES (T, U, C, S, P, Q, A) EDGE TYPES (R) PROPERTIES (id) UPDATE MODE OFF");
    assertThat(GraphAnalyticalViewRegistry.get(database, "v").awaitReady(60, TimeUnit.SECONDS)).isTrue();

    for (final Pin pin : ALL)
      assertPin(pin);
    final Pin twoHops = new Pin("""
        UNWIND [1, 2, 9] AS k
        MATCH (a:A {id: k})-[:R]->(b)-[:R]->(c) RETURN a.id, b.id, c.id""", "1-2-3", "1-3-1", "2-3-1");
    assertPins(twoHops);
    // The steps walk a free part by its edges whether a view covers them or not; the optimizer walks it through the view, and fuses
    // the two hops when nothing after the MATCH can stop the reading
    assertThat(explain(FREE_HOP.query())).contains("IndexNestedLoopJoin(a:A)").contains("GAVExpandAll");
    assertThat(explain(twoHops.query())).contains("IndexNestedLoopJoin(a:A)").contains("GAVFusedChain(a)");
  }

  /** Through a view, a LIMIT after the MATCH stops the reading too: of the input rows, and of the label when nothing keys it. */
  @Test
  void aLimitAfterTheMatchStopsTheReadingThroughAView() {
    database.transaction(() -> {
      for (int i = 0; i < 5_000; i++) {
        final MutableVertex a = vertex("A", 1_000 + i);
        final MutableVertex b = vertex("A", 10_000 + i);
        a.newEdge("R", b).set("n", 100 + i).save();
        b.newEdge("R", vertex("A", 20_000 + i)).set("n", 100 + i).save();
      }
    });
    database.command("sql", "CREATE GRAPH ANALYTICAL VIEW v VERTEX TYPES (T, U, C, S, P, Q, A) EDGE TYPES (R) PROPERTIES (id) UPDATE MODE OFF");
    assertThat(GraphAnalyticalViewRegistry.get(database, "v").awaitReady(60, TimeUnit.SECONDS)).isTrue();
    final long scanAlone = readRecordsFor("MATCH (a:A) RETURN a.id LIMIT 1");
    assertThat(scanAlone).isLessThan(5_000);

    final String keyed = "UNWIND range(1000, 5999) AS k MATCH (a:A {id: k})-[:R]->(b)-[:R]->(c) RETURN c.id LIMIT 1";
    assertThat(readRecordsFor(keyed)).as(keyed).isLessThanOrEqualTo(10);
    final String notKeyed = "WITH 1 AS x MATCH (a:A)-[:R]->(b)-[:R]->(c) RETURN c.id LIMIT 1";
    assertThat(readRecordsFor(notKeyed)).as(notKeyed).isLessThanOrEqualTo(scanAlone + 10);
    // walked through the view, hop by hop: a fused chain would read every input row before its first
    for (final String query : List.of(keyed, notKeyed))
      assertThat(explain(query)).as(query).contains("InputRows()").contains("GAVExpandAll").doesNotContain("GAVFusedChain");
    final String distinct = "UNWIND range(1000, 5999) AS k MATCH (a:A {id: k})-[:R]->(b)-[:R]->(c) RETURN DISTINCT c.id LIMIT 1";
    assertThat(readRecordsFor(distinct)).as(distinct).isLessThanOrEqualTo(10);
  }

  /** The rows of each pin, the same on both paths, with the MATCH after the other clause planned by the optimizer. */
  private void assertPins(final Pin... pins) {
    for (final Pin pin : pins) {
      assertPin(pin);
      assertThat(explain(pin.query())).as(pin.query()).contains("Using Cost-Based Query Optimizer for runs of MATCH clauses")
          .contains("InputRows");
      assertBothPathsAgree(database, pin.query());
    }
  }

  /** The rows of each pin, the same on both paths, with the MATCH after the other clause kept on the steps by its route. */
  private void assertKeepTheSteps(final Pin... pins) {
    for (final Pin pin : pins) {
      assertPin(pin);
      assertThat(explain(pin.query())).as(pin.query()).contains("Using Traditional Execution").doesNotContain("InputRows");
    }
  }

  void assertPin(final Pin pin) {
    assertThat(rows(pin.query())).as(pin.query()).containsExactlyInAnyOrder(pin.rows());
  }

  /** The two paths return the same rows or refuse alike. */
  private static void assertBothPathsAgree(final Database database, final String query) {
    BothPaths.assertBothPathsAgree(database, query, Map.of());
  }

  private String explain(final String query) {
    try (final ResultSet rs = database.query("opencypher", "EXPLAIN " + query)) {
      return rs.getExecutionPlan().get().prettyPrint(0, 2);
    }
  }

  private String profile(final String query) {
    try (final ResultSet rs = database.query("opencypher", "PROFILE " + query)) {
      while (rs.hasNext())
        rs.next();
      return rs.getExecutionPlan().get().prettyPrint(0, 2);
    }
  }

  private long readRecords() {
    return ((Number) ((LocalDatabase) database).getStats().get("readRecord")).longValue();
  }

  private long readRecordsFor(final String query) {
    final long before = readRecords();
    assertThat(rows(query)).as(query).hasSize(1);
    return readRecords() - before;
  }

  /** The rows of a query, each one as its values joined by a dash, in the order of its columns. */
  List<String> rows(final String query) {
    return rows(database, query);
  }

  private static List<String> rows(final Database database, final String query) {
    final List<String> rows = new ArrayList<>();
    try (final ResultSet rs = database.query("opencypher", query)) {
      while (rs.hasNext()) {
        final Result row = rs.next();
        final StringBuilder line = new StringBuilder();
        for (final String column : row.getPropertyNames()) {
          if (!line.isEmpty())
            line.append('-');
          line.append(row.<Object>getProperty(column));
        }
        rows.add(line.toString());
      }
    }
    return rows;
  }

  /** Writes a CSV file of the test and returns its URL. */
  private String csv(final String name, final String content) throws IOException {
    final Path directory = Path.of("./target/test-data/" + getClass().getSimpleName());
    Files.createDirectories(directory);
    final Path file = directory.resolve(name);
    Files.writeString(file, content);
    return file.toAbsolutePath().toUri().toString();
  }

  /** Denies the read of every record of the types, and grants everything else. */
  private static void deny(final Database database, final String... typeNames) {
    final Set<Integer> deniedBucketIds = new HashSet<>();
    for (final String typeName : typeNames)
      deniedBucketIds.addAll(database.getSchema().getType(typeName).getBucketIds(false));

    DatabaseContext.INSTANCE.getContext(database.getDatabasePath()).setCurrentUser(new SecurityDatabaseUser() {
      @Override
      public String getName() {
        return "restricted";
      }

      @Override
      public boolean requestAccessOnDatabase(final DATABASE_ACCESS access) {
        return true;
      }

      @Override
      public boolean requestAccessOnFile(final int fileId, final ACCESS access) {
        return !deniedBucketIds.contains(fileId);
      }

      @Override
      public boolean requestAccessOnType(final String typeName, final ACCESS access) {
        return true;
      }

      @Override
      public long getResultSetLimit() {
        return -1L;
      }

      @Override
      public long getReadTimeout() {
        return -1L;
      }
    });
  }

  private void t(final int id, final String name, final int ref) {
    database.newVertex("T").set("id", id).set("name", name).set("ref", ref).save();
  }

  private MutableVertex vertex(final String type, final int id) {
    return database.newVertex(type).set("id", id).save();
  }
}
