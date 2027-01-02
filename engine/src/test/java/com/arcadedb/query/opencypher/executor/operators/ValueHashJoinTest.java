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
package com.arcadedb.query.opencypher.executor.operators;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.TestHelper;
import com.arcadedb.exception.HeapLimitExceededException;
import com.arcadedb.query.opencypher.ast.ComparisonExpression;
import com.arcadedb.query.opencypher.ast.Expression;
import com.arcadedb.query.opencypher.ast.PropertyAccessExpression;
import com.arcadedb.query.opencypher.ast.VariableExpression;
import com.arcadedb.query.sql.executor.BasicCommandContext;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** The hash join of two inputs past the budget of its table, when it executes its right input again for each probe row (#15778). */
class ValueHashJoinTest extends TestHelper {

  @Test
  void pastTheBudgetTheRightSideIsExecutedAgain() {
    final List<String> buffered = run(0L, false, null);
    // l1 (1) meets r1, r3 and the list r4; l2 (null) nothing; l3 (2) r2 and r4; l4 ('1', the key of 1) r1, r3 and r4
    assertThat(buffered).containsExactly("1-1", "1-3", "1-4", "3-2", "3-4", "4-1", "4-3", "4-4");

    final int[] executions = new int[1];
    assertThat(run(3L, true, executions)).containsExactlyElementsOf(buffered);
    // the stream to l1, whose table overflowed, then once for each later probe row with a key: not for l2, whose null key equals
    // nothing
    assertThat(executions[0]).isEqualTo(3);
  }

  @Test
  void withoutTheModeThePastTheBudgetFails() {
    assertThatThrownBy(() -> run(3L, false, null)).isInstanceOf(HeapLimitExceededException.class);
  }

  /**
   * Within the budget the right side is read once: the stream to the first probe row fills the table the later ones are paired with,
   * and the join never asks for a second probe row before it has paired the first one (#15778).
   */
  @Test
  void withinTheBudgetTheRightSideIsExecutedOnce() {
    final int[] executions = new int[1];
    assertThat(run(100L, true, executions)).hasSize(8);
    assertThat(executions[0]).isEqualTo(1);
  }

  /** A LIMIT met on the first probe row stops the reading of both sides: the right one where the row was found (#15778). */
  @Test
  void aLimitMetOnTheFirstProbeRowStopsTheReading() {
    final ListRows left = new ListRows(1, List.of(row("l", 1, "lk", 2), row("l", 2, "lk", 1)));
    final ListRows right = new ListRows(10, List.of(row("r", 1, "rk", 1), row("r", 2, "rk", 2), row("r", 3, "rk", 1),
        row("r", 4, "rk", 2)));
    final ValueHashJoin join = new ValueHashJoin(left, right,
        new EquiJoinKey[] { EquiJoinKey.of(new VariableExpression("lk"), new VariableExpression("rk")) }, 100, 4, null, false);
    join.setReexecuteRightPastBudget(true);

    final BasicCommandContext context = new BasicCommandContext();
    context.setDatabase(database);
    try (final ResultSet rs = join.execute(context, 100)) {
      assertThat(rs.hasNext()).isTrue();
      assertThat(rs.next().<Integer>getProperty("r")).isEqualTo(2);
    }
    assertThat(left.asked).isEqualTo(1);
    assertThat(right.pulled).isEqualTo(2);
  }

  /**
   * A probe side the planner knows holds one row builds no table: its row is compared with the right rows as they stream, so no
   * budget of a table applies; a second probe row nobody expected builds the table from the right side executed again, and the
   * rows stay the join's (#15778).
   */
  @Test
  void aProbeSideOfOneRowBuildsNoTable() {
    final int[] executions = new int[1];
    assertThat(run(List.of(row("l", 1, "lk", 1)), 3L, true, true, executions)).containsExactly("1-1", "1-3", "1-4");
    assertThat(executions[0]).isEqualTo(1);

    final List<String> buffered = run(0L, false, null);
    assertThat(run(List.of(row("l", 1, "lk", 1), row("l", 2, "lk", null), row("l", 3, "lk", 2), row("l", 4, "lk", "1")), 100L,
        true, true, executions)).containsExactlyElementsOf(buffered);
    assertThat(executions[0]).isEqualTo(2);
  }

  /**
   * A join that keeps its table for the next runs in a context streams the first run, builds the table in the second and reads the right
   * side no more (#15593): unless its keys are too few for a table to spare much, or its rows too many to hold.
   */
  @Test
  void aKeptTableIsBuiltByTheSecondRun() {
    assertThat(rightExecutions(100, 50, 100, 5)).isEqualTo(2);
    // a table of few rows is kept whatever its keys
    assertThat(rightExecutions(20, 2, 20, 5)).isEqualTo(2);
    // the second run reads the right side to judge its keys, and again as every run does
    assertThat(rightExecutions(100, 2, 100, 5)).isEqualTo(6);
    assertThat(rightExecutions(100, 50, 200_001, 5)).isEqualTo(5);
  }

  /** The kept table stays charged to the query after the run that built it, and the runs that read it give nothing back (#15593). */
  @Test
  void aKeptTableStaysChargedToTheQuery() {
    final List<Map<String, Object>> values = new ArrayList<>();
    for (int i = 0; i < 2_000; i++)
      values.add(row("r", i, "rk", i));
    final ValueHashJoin join = keepingJoin(new ListRows(10, values), new VariableExpression("rk"));
    final BasicCommandContext context = new BasicCommandContext();
    context.setDatabase(database);
    pairedRows(join, context);
    assertThat(context.getQueryHeapTracker().getUsedBytes()).as("the first run keeps nothing").isZero();
    pairedRows(join, context);
    final long held = context.getQueryHeapTracker().getUsedBytes();
    assertThat(held).as("the table of the second run").isGreaterThan(2_000L * Integer.BYTES);
    pairedRows(join, context);
    assertThat(context.getQueryHeapTracker().getUsedBytes()).isEqualTo(held);
  }

  /** The rows the scan of a label has are counted as they are read: one past the cap, whatever the estimate said, and none is kept (#15593). */
  @Test
  void aScanOfOneRowPastTheCapIsNotKept() {
    database.command("sql", "CREATE VERTEX TYPE Past");
    database.transaction(() -> {
      for (int i = 0; i <= 200_000; i++)
        database.newVertex("Past").set("k", i).save();
    });
    final ValueHashJoin join = keepingJoin(new NodeByLabelScan("p", "Past", 10, 200_000), new PropertyAccessExpression("p", "k"));
    final BasicCommandContext context = new BasicCommandContext();
    context.setDatabase(database);
    for (int run = 0; run < 3; run++) {
      assertThat(pairedRows(join, context)).as("run " + run).isEqualTo(1);
      assertThat(context.getQueryHeapTracker().getUsedBytes()).as("run " + run).isZero();
    }
  }

  private static ValueHashJoin keepingJoin(final PhysicalOperator right, final Expression rightKey) {
    final ValueHashJoin join = new ValueHashJoin(new ListRows(1, List.of(row("l", 1, "lk", 1))), right,
        new EquiJoinKey[] { EquiJoinKey.of(new VariableExpression("lk"), rightKey) }, 100, 8, null, false);
    join.setReexecuteRightPastBudget(true);
    join.setOneLeftRow(true);
    join.setCompactAfterRows(1);
    join.setKeepTable(true);
    join.decideKeys(new ComparisonExpression[] { new ComparisonExpression(new VariableExpression("lk"), ComparisonExpression.Operator.EQUALS,
        rightKey) });
    return join;
  }

  private static int pairedRows(final ValueHashJoin join, final BasicCommandContext context) {
    int rows = 0;
    try (final ResultSet rs = join.execute(context, 100)) {
      while (rs.hasNext()) {
        rs.next();
        ++rows;
      }
    }
    return rows;
  }

  /** How many times {@code runs} runs of a join that keeps its table execute its right side, each run pairing as the first. */
  private int rightExecutions(final int rows, final int keys, final long estimatedRows, final int runs) {
    final List<Map<String, Object>> values = new ArrayList<>();
    for (int i = 0; i < rows; i++)
      values.add(row("r", i, "rk", i % keys));
    final ListRows right = new ListRows(10, values) {
      @Override
      public long getEstimatedCardinality() {
        return estimatedRows;
      }
    };
    final ValueHashJoin join = new ValueHashJoin(new ListRows(1, List.of(row("l", 1, "lk", 1))), right,
        new EquiJoinKey[] { EquiJoinKey.of(new VariableExpression("lk"), new VariableExpression("rk")) }, 100, 8, null, false);
    join.setReexecuteRightPastBudget(true);
    join.setOneLeftRow(true);
    join.setCompactAfterRows(1);
    join.setKeepTable(true);
    join.decideKeys(new ComparisonExpression[] { new ComparisonExpression(new VariableExpression("lk"), ComparisonExpression.Operator.EQUALS,
        new VariableExpression("rk")) });
    final BasicCommandContext context = new BasicCommandContext();
    context.setDatabase(database);
    for (int run = 0; run < runs; run++) {
      final List<Object> paired = new ArrayList<>();
      try (final ResultSet rs = join.execute(context, 100)) {
        while (rs.hasNext())
          paired.add(rs.next().getProperty("r"));
      }
      assertThat(paired).as("run " + run).hasSize(rows / keys).startsWith(1);
    }
    return right.executions;
  }

  /** A join whose right side may not be executed again builds its table first, as before. */
  @Test
  void withoutTheModeTheRightSideIsExecutedOnce() {
    final int[] executions = new int[1];
    assertThat(run(100L, false, executions)).hasSize(8);
    assertThat(executions[0]).isEqualTo(1);
  }

  /**
   * One probe row is compared with the right rows as they stream, read once, the table passing its budget on the way (#15778); a
   * probe row whose key equals nothing does not read them at all.
   */
  @Test
  void oneProbeRowStreamsTheRightSide() {
    final int[] executions = new int[1];
    assertThat(run(List.of(row("l", 1, "lk", 1)), 3L, true, executions)).containsExactly("1-1", "1-3", "1-4");
    assertThat(executions[0]).isEqualTo(1);

    assertThat(run(List.of(row("l", 1, "lk", null)), 3L, true, executions)).isEmpty();
    assertThat(executions[0]).isEqualTo(0);
  }

  /**
   * Texts a declaration reads as numbers or booleans out of their canonical shape ('+14155552671', '30d', 'TRUE', '5.', ' 42') are
   * hashed by the value they read as: each probe row is paired with the rows of its bucket only, not with every row of the build
   * side (#15778). The join below decides nothing, so every pair it hands out is one it formed.
   */
  @Test
  void numberShapedTextsArePairedWithTheirBucketOnly() {
    final List<String> texts = List.of("+14155552671", "+14155552672", "+14155552673", "30d", "7D", "TRUE", "false", "5.", " 42",
        "+1.5");
    final List<Map<String, Object>> leftRows = new ArrayList<>();
    final List<Map<String, Object>> rightRows = new ArrayList<>();
    for (int i = 0; i < texts.size(); i++) {
      leftRows.add(row("l", i, "lk", texts.get(i)));
      rightRows.add(row("r", i, "rk", texts.get(i)));
    }
    // the values the texts read as, which the declared-type conversion of = can find them with
    rightRows.add(row("r", 100, "rk", 14155552671L));
    rightRows.add(row("r", 101, "rk", 30.0));
    rightRows.add(row("r", 102, "rk", true));
    rightRows.add(row("r", 103, "rk", 42));
    rightRows.add(row("r", 104, "rk", 1.5f));

    final ListRows left = new ListRows(1, leftRows);
    final ListRows right = new ListRows(10, rightRows);
    final ValueHashJoin join = new ValueHashJoin(left, right,
        new EquiJoinKey[] { EquiJoinKey.of(new VariableExpression("lk"), new VariableExpression("rk")) }, 100, 8, null, false);
    final BasicCommandContext context = new BasicCommandContext();
    context.setDatabase(database);
    final List<String> pairs = new ArrayList<>();
    try (final ResultSet rs = join.execute(context, 1000)) {
      while (rs.hasNext()) {
        final Result row = rs.next();
        pairs.add(row.getProperty("l") + "-" + row.getProperty("r"));
      }
    }
    // each text meets itself, and the value it reads as when there is one: 10 + 5 pairs, not 10 x 15
    assertThat(pairs).containsExactlyInAnyOrder("0-0", "1-1", "2-2", "3-3", "4-4", "5-5", "6-6", "7-7", "8-8", "9-9", "0-100", "3-101",
        "5-102", "8-103", "9-104");
  }

  /**
   * A key whose build side holds FLOATs only, as a property every type declares FLOAT does, keys a text and a double by the float
   * they round to: '0.1000000001', ' 0.1000000001', '+123456789' and the double 0.1000000001 land in the bucket of the FLOAT they
   * equal, and nowhere else (#15778).
   */
  @Test
  void aFloatDeclaredKeyPairsTheTextsAndDoublesThatRoundToItsFloats() {
    final List<Object> probes = List.of("0.1000000001", " 0.1000000001", "+0.1000000001", "1.000000001e-1", "0.1000000001f",
        "+123456789", "123456789", 0.1000000001, "0.2", "x", "+14155552671");
    final List<Map<String, Object>> leftRows = new ArrayList<>();
    for (int i = 0; i < probes.size(); i++)
      leftRows.add(row("l", i, "lk", probes.get(i)));
    final List<Map<String, Object>> rightRows = List.of(row("r", 0, "rk", 0.1f), row("r", 1, "rk", 1.23456792E8f),
        row("r", 2, "rk", 0.5f));

    final EquiJoinKey key = EquiJoinKey.of(new VariableExpression("lk"), new VariableExpression("rk"));
    assertThat(pairs(leftRows, rightRows, key.withFloatReading(EquiJoinKey.FloatReading.DECLARED))).containsExactlyInAnyOrder("0-0",
        "1-0", "2-0", "3-0", "4-0", "5-1", "6-1", "7-0");
    // without the declaration a double and the text of one below 2^24 still narrow to the FLOAT, the text of an integer keeps its
    // exact key, and the FLOAT past 2^24 is paired with every probe row
    assertThat(pairs(leftRows, rightRows, key)).containsExactlyInAnyOrder("0-0", "1-0", "2-0", "3-0", "4-0", "7-0", "0-1", "1-1", "2-1",
        "3-1", "4-1", "5-1", "6-1", "7-1", "8-1", "9-1", "10-1");
  }

  /**
   * Whole-number doubles past 2^24 (timestamps, ids held as doubles) are hashed by their exact value, as integers are: each probe row
   * meets its own bucket, not every row of the build side (#15778). A FLOAT in that range is the side paired with every row.
   */
  @Test
  void largeWholeNumberDoublesAreHashedByTheirValue() {
    final List<Map<String, Object>> leftRows = new ArrayList<>();
    final List<Map<String, Object>> rightRows = new ArrayList<>();
    for (int i = 0; i < 5; i++) {
      leftRows.add(row("l", i, "lk", 1.7e12 + i));
      rightRows.add(row("r", i, "rk", 1.7e12 + i));
    }
    // the integer of a value meets it in its bucket, a FLOAT it narrows to is paired with every probe row
    rightRows.add(row("r", 10, "rk", 1_700_000_000_002L));
    rightRows.add(row("r", 11, "rk", 1.7e12f));
    final EquiJoinKey key = EquiJoinKey.of(new VariableExpression("lk"), new VariableExpression("rk"));
    assertThat(pairs(leftRows, rightRows, key)).containsExactlyInAnyOrder("0-0", "1-1", "2-2", "3-3", "4-4", "2-10", "0-11", "1-11",
        "2-11", "3-11", "4-11");
  }

  // The pairs of a join on one key that decides nothing: every pair it hands out is one it formed
  private List<String> pairs(final List<Map<String, Object>> leftRows, final List<Map<String, Object>> rightRows,
      final EquiJoinKey key) {
    final ValueHashJoin join = new ValueHashJoin(new ListRows(1, leftRows), new ListRows(10, rightRows), new EquiJoinKey[] { key }, 100,
        8, null, false);
    final BasicCommandContext context = new BasicCommandContext();
    context.setDatabase(database);
    final List<String> pairs = new ArrayList<>();
    try (final ResultSet rs = join.execute(context, 1000)) {
      while (rs.hasNext()) {
        final Result row = rs.next();
        pairs.add(row.getProperty("l") + "-" + row.getProperty("r"));
      }
    }
    return pairs;
  }

  private List<String> run(final long budget, final boolean reexecute, final int[] executions) {
    return run(List.of(row("l", 1, "lk", 1), row("l", 2, "lk", null), row("l", 3, "lk", 2), row("l", 4, "lk", "1")), budget,
        reexecute, executions);
  }

  private List<String> run(final List<Map<String, Object>> leftRows, final long budget, final boolean reexecute,
      final int[] executions) {
    return run(leftRows, budget, reexecute, false, executions);
  }

  private List<String> run(final List<Map<String, Object>> leftRows, final long budget, final boolean reexecute,
      final boolean oneLeftRow, final int[] executions) {
    database.getConfiguration().setValue(GlobalConfiguration.QUERY_MAX_HEAP_ELEMENTS_ALLOWED_PER_OP, budget);
    final ListRows left = new ListRows(1, leftRows);
    final ListRows right = new ListRows(10, List.of(row("r", 1, "rk", 1), row("r", 2, "rk", 2), row("r", 3, "rk", 1L),
        row("r", 4, "rk", List.of(1)), row("r", 5, "rk", null), row("r", 6, "rk", 3)));
    final ValueHashJoin join = new ValueHashJoin(left, right,
        new EquiJoinKey[] { EquiJoinKey.of(new VariableExpression("lk"), new VariableExpression("rk")) }, 100, 8, null, false);
    join.setReexecuteRightPastBudget(reexecute);
    join.setOneLeftRow(oneLeftRow);

    final BasicCommandContext context = new BasicCommandContext();
    context.setDatabase(database);
    final List<String> rows = new ArrayList<>();
    try (final ResultSet rs = join.execute(context, 100)) {
      while (rs.hasNext()) {
        final Result row = rs.next();
        final int l = row.getProperty("l");
        // the probe side is never read ahead of the row being joined
        assertThat(left.pulled).isEqualTo(l);
        // nor asked whether a further row is there: a LIMIT met on this row must not drive the left side on (#15778)
        assertThat(left.asked).isEqualTo(l);
        rows.add(l + "-" + row.getProperty("r"));
      }
    } finally {
      database.getConfiguration().setValue(GlobalConfiguration.QUERY_MAX_HEAP_ELEMENTS_ALLOWED_PER_OP,
          GlobalConfiguration.QUERY_MAX_HEAP_ELEMENTS_ALLOWED_PER_OP.getDefValue());
    }
    if (executions != null)
      executions[0] = right.executions;
    return rows;
  }

  private static Map<String, Object> row(final String name, final int value, final String key, final Object keyValue) {
    final Map<String, Object> row = new HashMap<>();
    row.put(name, value);
    row.put(key, keyValue);
    return row;
  }
}
