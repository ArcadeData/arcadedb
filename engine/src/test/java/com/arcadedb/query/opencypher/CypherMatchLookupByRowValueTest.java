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
import com.arcadedb.database.LocalDatabase;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.graph.olap.GraphAnalyticalViewRegistry;
import com.arcadedb.index.Index;
import com.arcadedb.query.opencypher.paths.BothPaths;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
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

  @Test
  void anInListARangeAndAPrefixFromTheRow() {
    assertPins(IN_LIST, RANGE, RANGE_BOTH_BOUNDS, STARTS_WITH, STARTS_WITH_NO_INDEX);
  }

  @Test
  void aDisjunctionThatIsNoKey() {
    assertPins(DISJUNCTION);
  }

  @Test
  void aNodeWithoutLabelALabelDisjunctionAndARecordId() {
    assertPins(NO_LABEL, LABEL_DISJUNCTION, RECORD_ID, ELEMENT_ID);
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

  /** A key the row gives to an index is sought once per input row: the type is never scanned. */
  @Test
  void aKeyWithAnIndexIsSoughtPerRow() {
    for (final Pin pin : List.of(UNWIND_INLINE_MAP, WITH_KEY, WHERE_EQUALITY, WHERE_EQUALITY_REVERSED, COMPOSITE_KEY, COMPOSITE_PREFIX,
        KEY_PLUS_A_CONSTANT))
      assertThat(explain(pin.query())).as(pin.query()).contains("InputRows()").contains("IndexNestedLoopJoin(n:")
          .doesNotContain("NodeByLabelScan").doesNotContain("CartesianProduct").doesNotContain("ValueHashJoin");
    assertPins(UNWIND_INLINE_MAP, WITH_KEY);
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
    assertPins(RANGE_OVER_MANY_ROWS, STARTS_WITH_OVER_MANY_ROWS);
  }

  @Test
  void duplicateKeysNoInputRowsAndAKeyMatchingNoNode() {
    assertPins(DUPLICATE_KEYS, NO_INPUT_ROWS, NO_MATCHING_NODE);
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
