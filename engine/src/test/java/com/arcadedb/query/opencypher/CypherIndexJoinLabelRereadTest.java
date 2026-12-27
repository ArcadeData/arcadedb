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
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import com.arcadedb.schema.VertexType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #16132: an index join reads the whole label for a left row whose value the index cannot be sought by, as a FLOAT against the
 * DOUBLE keys of a hash index. A property no type declares can hold such a value on every row, and the label was read once for each.
 * It is now read twice at most: for the first such row, and into a table the later rows are answered from. The answer is checked against
 * the same query with its join conjunct written {@code (... OR rand() < 0)}, which no join can use.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
class CypherIndexJoinLabelRereadTest extends TestHelper {
  private static final int LABEL = 3_000;
  private static final int ROWS  = 30;

  private static final String JOIN     = "MATCH (a:F), (n:H) WHERE n.m = a.g RETURN a.id AS a, n.id AS b";
  private static final String MULTI    = "MATCH (a:F), (n:H|K) WHERE n.m = a.g RETURN a.id AS a, n.id AS b";
  private static final String CONJUNCT = "n.m = a.g";

  @Override
  protected void beginTest() {
    database.transaction(() -> {
      for (final String name : new String[] { "H", "K" }) {
        final VertexType type = database.getSchema().createVertexType(name);
        type.createProperty("m", Type.DOUBLE);
        type.createProperty("s", Type.STRING);
        type.createTypeIndex(Schema.INDEX_TYPE.HASH, false, "m");
        type.createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, "s");
      }
      database.getSchema().createVertexType("F");

      for (int i = 0; i < LABEL; i++)
        database.newVertex("H").set("id", i).set("m", i / 10.0).set("s", "" + (14_155_552_000L + i)).save();
      // Doubles that narrow to one FLOAT, each under a key of its own, from both sides of 2^24, and what equals nothing or itself only
      final Object[] others = { (double) 0.1f, 0.1000000001, -0.0d, 100_000_001.0, 100_000_003.0, 100_000_000.0, 100_000_020.0,
          Double.POSITIVE_INFINITY, Double.NaN, null };
      for (int i = 0; i < others.length; i++) {
        final MutableVertex vertex = database.newVertex("H").set("id", LABEL + i);
        if (others[i] != null)
          vertex.set("m", others[i]);
        vertex.save();
        database.newVertex("K").set("id", 2 * LABEL + i).set("m", i / 10.0).save();
      }

      for (int i = 0; i < ROWS; i++)
        database.newVertex("F").set("id", i).set("g", i / 10.0f).save();
      final Object[] values = { 1e8f, -0.0f, Float.NaN, Float.POSITIVE_INFINITY, 0.1d, 5, 100_000_001.0, "x" };
      for (int i = 0; i < values.length; i++)
        database.newVertex("F").set("id", ROWS + i).set("g", values[i]).save();
    });
  }

  @Test
  void theLabelIsReadTwiceAtMost() {
    assertThat(plan(JOIN)).contains("IndexNestedLoopJoin(n:H)");
    assertThat(assertSameAsFilteredProduct(JOIN)).contains("1/1", "1/3000", "1/3001", "0/0", "0/3002", "31/0", "31/3002",
        "30/3003", "30/3004", "30/3005", "33/3007", "34/1", "35/50", "36/3003").doesNotContain("30/3006", "34/3000", "36/3004");
    // A 1e8 needs the table keyed by the floats, which is one more reading of the label
    assertThat(recordsRead(JOIN)).isLessThan(4L * LABEL);
  }

  @Test
  void theVerticesOfSeveralLabelsAreWalkedTwiceAtMost() {
    assertThat(plan(MULTI)).contains("MultiTypeIndexNestedLoopJoin(n:H|K)");
    assertThat(assertSameAsFilteredProduct(MULTI)).contains("1/1", "1/3000", "1/6001", "30/3004");
    assertThat(recordsRead(MULTI)).isLessThan(4L * LABEL);
  }

  /** The join that follows the rows of another clause decides its key itself, on the values it hashed by. */
  @Test
  void aJoinThatDecidesItsKeyIsAnsweredTheSame() {
    final String query = "MATCH (a:F) WITH a ORDER BY a.id MATCH (n:H) WHERE n.m = a.g AND n.id <> 1 RETURN a.id AS a, n.id AS b";
    assertThat(plan(query)).contains("IndexNestedLoopJoin(n:H)");
    assertThat(assertSameAsFilteredProduct(query)).contains("1/3000", "2/2").doesNotContain("1/1");
    assertThat(recordsRead(query)).isLessThan(4L * LABEL);
  }

  /** A FLOAT that keys the table by float leaves the text a FLOAT declaration reads as an infinity to every vertex. */
  @Test
  void aTextPastTheRangeOfAFloatStillFindsTheInfinity() {
    database.transaction(() -> {
      for (final String name : new String[] { "FA", "FB" }) {
        final VertexType type = database.getSchema().createVertexType(name);
        type.createProperty("m", Type.FLOAT);
        type.createTypeIndex(Schema.INDEX_TYPE.HASH, false, "m");
      }
      database.getSchema().createVertexType("L");
      for (int i = 0; i < LABEL; i++)
        database.newVertex(i % 2 == 0 ? "FA" : "FB").set("id", i).set("m", (float) i).save();
      database.newVertex("FA").set("id", LABEL).set("m", Float.POSITIVE_INFINITY).save();
      final Object[] values = { "#1:1", 16_777_216f, "1e300", "1e300", Float.NaN, "2" };
      for (int i = 0; i < values.length; i++)
        database.newVertex("L").set("id", i).set("g", values[i]).save();
    });
    assertThat(assertSameAsFilteredProduct("MATCH (a:L), (n:FA|FB) WHERE n.m = a.g RETURN a.id AS a, n.id AS b"))
        .contains("2/" + LABEL, "3/" + LABEL, "5/2");
  }

  /** A number against a STRING index reads the label too: it equals the text it is stored as, or one that spells a RID. */
  @Test
  void aNumberAgainstTextsReadsTheLabelTwiceAtMost() {
    database.transaction(() -> {
      database.getSchema().createVertexType("N");
      for (int i = 0; i < ROWS; i++)
        database.newVertex("N").set("id", i).set("v", 14_155_552_000L + i).save();
    });
    final String query = "MATCH (a:N), (n:H) WHERE n.s = a.v RETURN a.id AS a, n.id AS b";
    assertThat(plan(query)).contains("IndexNestedLoopJoin(n:H)");
    assertSameAsFilteredProduct(query, "n.s = a.v");
    assertThat(recordsRead(query)).isLessThan(3L * LABEL);
  }

  @ParameterizedTest
  @ValueSource(strings = { JOIN, MULTI })
  void pastTheBudgetEveryRowReadsTheLabelAgain(final String query) {
    final List<String> expected = pairs(query);
    database.getConfiguration().setValue(GlobalConfiguration.QUERY_MAX_HEAP_ELEMENTS_ALLOWED_PER_OP, LABEL / 2);
    assertThat(pairs(query)).isEqualTo(expected);
    assertThat(recordsRead(query)).isGreaterThan((long) (ROWS - 1) * LABEL);
  }

  /** The first row streams the label: a LIMIT it answers stops the reading there. */
  @Test
  void aLimitTheFirstRowAnswersReadsNoTable() {
    assertThat(recordsRead("MATCH (a:F), (n:H) WHERE n.m = a.g RETURN n.id AS b LIMIT 1")).isLessThan(LABEL);
  }

  /** What a statement wrote for the rows before is met by the label read again, and would not be by a table. */
  @Test
  void aStatementThatWritesReadsTheLabelForEachRow() {
    final int expected = pairs(JOIN).size();
    final long before = readRecords();
    database.transaction(() -> {
      try (final ResultSet rs = database.command("opencypher",
          "MATCH (a:F), (n:H) WHERE n.m = a.g CREATE (:Seen {a: a.id, b: n.id})")) {
        rs.stream().count();
      }
    });
    assertThat(readRecords() - before).isGreaterThan((long) (ROWS - 1) * LABEL);
    assertThat(pairs("MATCH (s:Seen) RETURN s.a AS a, s.b AS b")).hasSize(expected).isEqualTo(pairs(JOIN));
  }

  private List<String> assertSameAsFilteredProduct(final String query) {
    return assertSameAsFilteredProduct(query, CONJUNCT);
  }

  private List<String> assertSameAsFilteredProduct(final String query, final String conjunct) {
    final String reference = query.replace(conjunct, "(" + conjunct + " OR rand() < 0)");
    assertThat(plan(reference)).doesNotContain("NestedLoopJoin").doesNotContain("ValueHashJoin");
    final List<String> pairs = pairs(query);
    assertThat(pairs).as(query).isEqualTo(pairs(reference));
    return pairs;
  }

  private List<String> pairs(final String query) {
    final List<String> pairs = new ArrayList<>();
    try (final ResultSet rs = database.query("opencypher", query)) {
      while (rs.hasNext()) {
        final Result row = rs.next();
        pairs.add(row.<Object>getProperty("a") + "/" + row.<Object>getProperty("b"));
      }
    }
    Collections.sort(pairs);
    return pairs;
  }

  private long recordsRead(final String query) {
    final long before = readRecords();
    try (final ResultSet rs = database.query("opencypher", query)) {
      while (rs.hasNext())
        rs.next();
    }
    return readRecords() - before;
  }

  private long readRecords() {
    return ((Number) database.getStats().get("readRecord")).longValue();
  }

  private String plan(final String query) {
    try (final ResultSet rs = database.query("opencypher", "EXPLAIN " + query)) {
      return rs.getExecutionPlan().get().prettyPrint(0, 2);
    }
  }
}
