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
package com.arcadedb.query.sql.parser;

import com.arcadedb.TestHelper;
import com.arcadedb.database.Identifiable;
import com.arcadedb.database.RID;
import com.arcadedb.query.sql.antlr.SQLAntlrParser;
import com.arcadedb.query.sql.executor.BasicCommandContext;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultInternal;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A residual {@code :list CONTAINS field} rebuilt and scanned the constant list for every row, rows x listSize, where the same
 * membership written {@code field IN :list} probes it (issue #14860). The left side is now evaluated once per execution and probed
 * per row. The cost is counted, not timed: the left side is executed once per execution. The answers are pinned against the linear
 * {@link ContainsCondition#execute(Object, Object)} for every pair of a list and a value of the types the probe treats differently.
 */
class ContainsConstantLeftHandSideIssue14860Test extends TestHelper {
  private static final int ROWS       = 1_000;
  private static final int EXECUTIONS = 3;

  /** A copy of the parsed left-hand side that executes the same and counts its executions. */
  private static final class CountingLeftHandSide extends Expression {
    private int executions;

    private CountingLeftHandSide(final Expression wrapped) {
      wrapped.copyInto(this);
    }

    @Override
    public Object execute(final Result currentRecord, final CommandContext context) {
      ++executions;
      return super.execute(currentRecord, context);
    }

    @Override
    public Object execute(final Identifiable currentRecord, final CommandContext context) {
      ++executions;
      return super.execute(currentRecord, context);
    }
  }

  @Test
  void aLiteralListIsEvaluatedOncePerExecutionNotOncePerRow() {
    final ContainsCondition contains = containsCondition("[1, 3, 5, 7] CONTAINS v");
    final CountingLeftHandSide left = new CountingLeftHandSide(contains.left);
    contains.left = left;

    for (int e = 0; e < EXECUTIONS; e++) {
      final BasicCommandContext context = newContext(null);
      for (int i = 0; i < ROWS; i++)
        assertThat(contains.evaluate(row(i), context)).as("row %d", i).isEqualTo(i == 1 || i == 3 || i == 5 || i == 7);
    }

    assertThat(left.executions).isEqualTo(EXECUTIONS);
  }

  @Test
  void aParameterIsEvaluatedOncePerExecutionAndEachExecutionReadsItsOwnBinding() {
    final ContainsCondition contains = containsCondition(":p CONTAINS v");
    final CountingLeftHandSide left = new CountingLeftHandSide(contains.left);
    contains.left = left;

    for (int e = 0; e < EXECUTIONS; e++) {
      final int bound = e;
      final BasicCommandContext context = newContext(Map.of("p", List.of(bound, bound + 10)));
      for (int i = 0; i < ROWS; i++)
        assertThat(contains.evaluate(row(i), context)).as("execution %d row %d", e, i).isEqualTo(i == bound || i == bound + 10);
    }

    assertThat(left.executions).isEqualTo(EXECUTIONS);
  }

  @Test
  void aLeftSideThatIsNotConstantIsStillEvaluatedPerRow() {
    final ContainsCondition contains = containsCondition("w CONTAINS v");
    final BasicCommandContext context = newContext(null);
    for (int i = 0; i < ROWS; i++) {
      final ResultInternal row = row(i);
      row.setProperty("w", List.of(i % 2 == 0 ? i : -1));
      assertThat(contains.evaluate(row, context)).as("row %d", i).isEqualTo(i % 2 == 0);
    }
  }

  @Test
  void theProbeAnswersLikeTheScanForEveryPairOfTypes() {
    final List<Object> values = new ArrayList<>(
        Arrays.asList(1, 1L, 1.0d, 1.0f, (short) 1, (byte) 1, new BigDecimal("1.00"), 2, 2.5d, 2.5f, 0.1d, 0.1f, -0.0d, 0.0f,
            Double.NaN, "1", "a", "A", "", null, new RID(1, 1), List.of(1), List.of(1, 2), Map.of("a", 1), new Date(1L), true));

    final List<List<Object>> lists = new ArrayList<>();
    lists.add(List.of(1, 2, 3));
    lists.add(List.of(1L, 2L));
    lists.add(List.of(1.0d, 2.5d));
    lists.add(List.of(0.1f, 2.5f));
    lists.add(List.of(0.1d));
    lists.add(List.of(0.0d));
    lists.add(List.of((short) 1, (byte) 2));
    lists.add(List.of("1", "a"));
    lists.add(Arrays.asList("a", null));
    lists.add(Arrays.asList(1, null));
    lists.add(Arrays.asList((Object) null));
    lists.add(List.of());
    lists.add(List.of(1, "1"));
    lists.add(List.of(new BigDecimal("1.00")));
    lists.add(List.of(new RID(1, 1), new RID(1, 2)));
    lists.add(List.of(List.of(1), 2));
    lists.add(List.of(Map.of("a", 1)));
    lists.add(List.of(Double.NaN, 1.0d));
    lists.add(List.of(1L));

    final ContainsCondition contains = containsCondition(":p CONTAINS v");
    final ContainsCondition scan = new ContainsCondition();
    for (final List<Object> list : lists) {
      final Map<String, Object> parameters = new HashMap<>();
      parameters.put("p", list);
      final BasicCommandContext context = newContext(parameters);
      // The operands as the condition reads them, so the scan is handed exactly what the probe was
      final Object bound = contains.left.execute((Result) null, context);
      for (final Object value : values) {
        final ResultInternal row = new ResultInternal();
        row.setProperty("v", value);
        assertThat(contains.evaluate(row, context)).as("%s CONTAINS %s", list, value)
            .isEqualTo(scan.execute(bound, row.getProperty("v")));
      }
    }
  }

  @Test
  void aCachedStatementAnswersEachExecutionWithItsOwnParameter() {
    database.getSchema().createDocumentType("Contains14860");
    database.transaction(() -> {
      for (int i = 0; i < ROWS; i++)
        database.newDocument("Contains14860").set("u", i).set("s", "s" + i).save();
      database.newDocument("Contains14860").set("s", "none").save();
    });

    final String byNumber = "SELECT count(*) AS c FROM Contains14860 WHERE :p CONTAINS u";
    assertThat(count(byNumber, Map.of("p", List.of(1, 2, 3)))).isEqualTo(3);
    assertThat(count(byNumber, Map.of("p", List.of(5L, 6.0d)))).isEqualTo(2);
    assertThat(count(byNumber, Map.of("p", List.of("7", "8")))).isEqualTo(2);
    assertThat(count(byNumber, Map.of("p", List.of()))).isEqualTo(0);
    assertThat(count("SELECT count(*) AS c FROM Contains14860 WHERE NOT (:p CONTAINS u)", Map.of("p", List.of(1, 2, 3)))).isEqualTo(
        ROWS + 1 - 3);
    assertThat(count("SELECT count(*) AS c FROM Contains14860 WHERE :p CONTAINS s", Map.of("p", List.of("s1", "s999", "x")))).isEqualTo(
        2);
    assertThat(count("SELECT count(*) AS c FROM Contains14860 WHERE [1, 3, 'x', null] CONTAINS u", Map.of())).isEqualTo(3);

    // A long list probes the same rows as the IN that spells the same membership
    final List<Integer> evens = new ArrayList<>();
    for (int i = 0; i < ROWS; i += 2)
      evens.add(i);
    assertThat(count(byNumber, Map.of("p", evens))).isEqualTo(ROWS / 2)
        .isEqualTo(count("SELECT count(*) AS c FROM Contains14860 WHERE u IN :p", Map.of("p", evens)));
  }

  private long count(final String query, final Map<String, Object> parameters) {
    try (final ResultSet result = database.query("sql", query, parameters)) {
      return result.next().<Number>getProperty("c").longValue();
    }
  }

  private ContainsCondition containsCondition(final String condition) {
    final BooleanExpression expression = new SQLAntlrParser(database).parseCondition(condition).getBaseExpression();
    final ContainsCondition contains = findContainsCondition(expression);
    assertThat(contains).as("the CONTAINS condition of %s", condition).isNotNull();
    return contains;
  }

  private static ContainsCondition findContainsCondition(final BooleanExpression expression) {
    if (expression instanceof ContainsCondition contains)
      return contains;
    if (expression instanceof NotBlock not)
      return findContainsCondition(not.getSub());
    if (expression instanceof OrBlock or)
      for (final BooleanExpression sub : or.getSubBlocks()) {
        final ContainsCondition found = findContainsCondition(sub);
        if (found != null)
          return found;
      }
    if (expression instanceof AndBlock and)
      for (final BooleanExpression sub : and.getSubBlocks()) {
        final ContainsCondition found = findContainsCondition(sub);
        if (found != null)
          return found;
      }
    return null;
  }

  private BasicCommandContext newContext(final Map<String, Object> parameters) {
    final BasicCommandContext context = new BasicCommandContext();
    context.setDatabase(database);
    if (parameters != null)
      context.setInputParameters(parameters);
    return context;
  }

  private static ResultInternal row(final int v) {
    final ResultInternal row = new ResultInternal();
    row.setProperty("v", v);
    return row;
  }
}
