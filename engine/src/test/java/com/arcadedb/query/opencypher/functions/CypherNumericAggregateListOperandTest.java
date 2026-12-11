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
package com.arcadedb.query.opencypher.functions;

import com.arcadedb.TestHelper;
import com.arcadedb.exception.TypeMismatchException;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.within;

/**
 * Issue #13516: openCypher {@code sum()}, {@code stdev()} and {@code stdevp()} (and the {@code stdev_samp} / {@code stdev_pop}
 * aliases) added up the elements of a LIST or the values of a MAP operand, the SQL rule for multi-valued fields, so
 * {@code UNWIND [1, [1, 2], 2] AS v RETURN sum(v)} answered 6. Neo4j raises a type error ("SUM(..) can only handle numerical
 * values, duration, or null."), as this engine's own {@code avg()} does. {@code sql.sum()} keeps the SQL rule.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
class CypherNumericAggregateListOperandTest extends TestHelper {

  private static final List<String> FUNCTIONS = List.of("sum", "stdev", "stdevp", "stdev_samp", "stdev_pop");
  private static final List<String> OPERANDS  = List.of("[1, 2]", "[]", "{a: 1}", "{}", "[[1]]");

  static Stream<Arguments> listOrMapOperands() {
    final List<Arguments> arguments = new ArrayList<>();
    for (final String function : FUNCTIONS)
      for (final String operand : OPERANDS)
        for (final boolean distinct : new boolean[] { false, true })
          arguments.add(Arguments.of(function, operand, distinct));
    return arguments.stream();
  }

  @ParameterizedTest(name = "{0}({2} [1, {1}, 2])")
  @MethodSource("listOrMapOperands")
  void listOrMapOperandIsATypeError(final String function, final String operand, final boolean distinct) {
    final String query = "UNWIND [1, " + operand + ", 2] AS v RETURN " + function + "(" + (distinct ? "DISTINCT " : "") + "v) AS r";
    assertThatThrownBy(() -> single(query))
        .isInstanceOf(TypeMismatchException.class)
        .hasMessageContaining(function + "()");
  }

  @Test
  void listOrMapAsTheOnlyRowIsATypeError() {
    for (final String function : FUNCTIONS) {
      assertThatThrownBy(() -> single("RETURN " + function + "([1, 2, 3]) AS r")).isInstanceOf(TypeMismatchException.class);
      assertThatThrownBy(() -> single("RETURN " + function + "({a: 1}) AS r")).isInstanceOf(TypeMismatchException.class);
    }
  }

  @Test
  void listParameterIsATypeError() {
    assertThatThrownBy(() -> single("RETURN sum($v) AS r", Map.of("v", List.of(1, 2))))
        .isInstanceOf(TypeMismatchException.class);
    assertThatThrownBy(() -> single("RETURN stdev($v) AS r", Map.of("v", new int[] { 1, 2 })))
        .isInstanceOf(TypeMismatchException.class);
  }

  @Test
  void listPropertyIsATypeError() {
    database.getSchema().createVertexType("Holder");
    database.transaction(() -> {
      database.command("opencypher", "CREATE (:Holder {v: 1}), (:Holder {v: [1, 2]}), (:Holder {v: 2})");
    });
    assertThatThrownBy(() -> single("MATCH (h:Holder) RETURN sum(h.v) AS r")).isInstanceOf(TypeMismatchException.class);
    assertThatThrownBy(() -> single("MATCH (h:Holder) RETURN stdevp(h.v) AS r")).isInstanceOf(TypeMismatchException.class);
  }

  @Test
  void numbersAndNullsStillAggregate() {
    assertThat(((Number) single("UNWIND [1, null, 2, 3] AS v RETURN sum(v) AS r")).longValue()).isEqualTo(6L);
    assertThat(((Number) single("UNWIND [1, 1, 2] AS v RETURN sum(DISTINCT v) AS r")).longValue()).isEqualTo(3L);
    assertThat(((Number) single("UNWIND [] AS v RETURN sum(v) AS r")).longValue()).isEqualTo(0L);
    assertThat(((Number) single("UNWIND [2, 4, null, 4, 4, 5, 5, 7, 9] AS v RETURN stdevp(v) AS r")).doubleValue()).isCloseTo(2.0,
        within(1e-9));
    assertThat(((Number) single("UNWIND [1, 2, 3, null] AS v RETURN stdev(v) AS r")).doubleValue()).isCloseTo(1.0, within(1e-9));
    assertThat(((Number) single("UNWIND [1, 2, 3] AS v RETURN stdev_samp(v) AS r")).doubleValue()).isCloseTo(1.0, within(1e-9));
    assertThat(((Number) single("UNWIND [1, 3] AS v RETURN stdev_pop(v) AS r")).doubleValue()).isCloseTo(1.0, within(1e-9));
  }

  @Test
  void durationsStillSum() {
    assertThat(String.valueOf(single("UNWIND [duration('P1D'), duration('P2D')] AS v RETURN sum(v) AS r"))).isEqualTo("P3D");
  }

  @Test
  void sqlPrefixedSumKeepsTheSqlMultiValueRule() {
    // sql.sum() is the SQL function reached explicitly: its multi-value rule (sum the elements) is SQL behaviour, left as it is
    assertThat(((Number) single("UNWIND [1, [1, 2], 2] AS v RETURN sql.sum(v) AS r")).longValue()).isEqualTo(6L);
  }

  private Object single(final String query) {
    return single(query, Map.of());
  }

  private Object single(final String query, final Map<String, Object> params) {
    try (final ResultSet rs = database.query("opencypher", query, params)) {
      final Result row = rs.next();
      return row.getProperty("r");
    }
  }
}
