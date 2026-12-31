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
 * SPDX-FileCopyrightText: © 2021-present Arcade Data Ltd (info@arcadedata.com)
 * SPDX-License-Identifier: Apache-2.0
 */
package com.arcadedb.query.opencypher;

import com.arcadedb.TestHelper;
import com.arcadedb.exception.TypeMismatchException;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.LocalDate;
import java.time.Period;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Subscripts and slices on values that are not a list or a map: scalars and temporals.
 */
class CypherSubscriptAndSliceTest extends TestHelper {
  @BeforeEach
  void load() {
    database.transaction(() -> database.command("opencypher",
        "CREATE (:Item {li: [1, 2, 3], s: 'abc', i: 3, b: true, d: date('2020-01-01')})").close());
  }

  /*
   * Issue #13878: a string subscript ({@code x['name']}) on a value that is not a map or a record answered null. Neo4j 5.26
   * answers the field of a temporal or a duration (they have fixed fields, readable by subscript as by a dot) and refuses a
   * number, a string or a boolean, which have no properties - the rule the dot form already follows here.
   */

  // Regression: #13878
  @Test
  void aSubscriptReadsTheFieldsOfATemporal() {
    assertThat(single("WITH date('2020-05-17') AS d RETURN d['year'] AS v")).isEqualTo(2020L);
    assertThat(single("WITH date('2020-05-17') AS d RETURN d['dayOfWeek'] AS v")).isEqualTo(7L);
    assertThat(single("WITH localtime('10:20:30') AS t RETURN t['minute'] AS v")).isEqualTo(20L);
    assertThat(single("WITH time('10:20:30+01:00') AS t RETURN t['offset'] AS v")).isEqualTo("+01:00");
    assertThat(single("WITH localdatetime('2020-05-17T10:20:30') AS t RETURN t['hour'] AS v")).isEqualTo(10L);
    assertThat(single("WITH datetime('2020-05-17T10:20:30+01:00') AS t RETURN t['epochSeconds'] AS v")).isEqualTo(1589707230L);
    assertThat(single("WITH datetime('2020-05-17T10:20:30[Europe/Berlin]') AS t RETURN t['timezone'] AS v")).isEqualTo("Europe/Berlin");
  }

  // Regression: #13878
  @Test
  void aSubscriptReadsTheFieldsOfADuration() {
    assertThat(single("WITH duration('P1DT1H') AS d RETURN d['days'] AS v")).isEqualTo(1L);
    assertThat(single("WITH duration('P1DT1H') AS d RETURN d['hours'] AS v")).isEqualTo(1L);
    assertThat(single("WITH duration('P1Y2M') AS d RETURN d['months'] AS v")).isEqualTo(14L);
  }

  // Regression: #13878
  @Test
  void aSubscriptWithAKeyReadFromDataReadsTheField() {
    assertThat(single("WITH date('2020-05-17') AS d, 'month' AS k RETURN d[k] AS v")).isEqualTo(5L);
    assertThat(single("WITH [date('2020-05-17')] AS l UNWIND l AS d RETURN d['day'] AS v")).isEqualTo(17L);
  }

  // Regression: #13878
  @Test
  void aSubscriptReadsTheFieldsOfAStoredTemporal() {
    database.command("opencypher", "CREATE (:Issue13878 {t: datetime('2020-05-17T10:20:30Z'), d: date('2020-05-17'), u: duration('P2D')})");

    assertThat(single("MATCH (n:Issue13878) RETURN n.t['hour'] AS v")).isEqualTo(10L);
    assertThat(single("MATCH (n:Issue13878) RETURN n.d['month'] AS v")).isEqualTo(5L);
    assertThat(single("MATCH (n:Issue13878) RETURN n.u['days'] AS v")).isEqualTo(2L);
  }

  // Regression: #13878
  @Test
  void aSubscriptReadsTheFieldsOfANativeTemporalParameter() {
    try (final ResultSet rs = database.command("opencypher", "RETURN $p['year'] AS v", Map.of("p", LocalDate.of(2020, 5, 17)))) {
      assertThat(rs.next().<Object>getProperty("v")).isEqualTo(2020L);
    }
  }

  // Regression: #13878
  @Test
  void aSubscriptNamingNoFieldOfATemporalIsATypeError() {
    assertThatThrownBy(() -> single("WITH date('2020-05-17') AS d RETURN d['foo'] AS v"))
        .isInstanceOf(TypeMismatchException.class)
        .hasMessageContaining("No such field: foo");
    assertThatThrownBy(() -> single("WITH time('10:20:30Z') AS t RETURN t['year'] AS v"))
        .isInstanceOf(TypeMismatchException.class)
        .hasMessageContaining("No such field: year");
    assertThatThrownBy(() -> single("WITH duration('P1D') AS d RETURN d['year'] AS v"))
        .isInstanceOf(TypeMismatchException.class)
        .hasMessageContaining("No such field: year");
  }

  // Regression: #13878
  @Test
  void aSubscriptOnAScalarIsATypeError() {
    for (final String scalar : new String[] { "5", "1.5", "'abc'", "true" })
      assertThatThrownBy(() -> single("RETURN " + scalar + "['a'] AS v"))
          .as("%s['a']", scalar)
          .isInstanceOf(TypeMismatchException.class)
          .hasMessageContaining("Cannot access property 'a'");
    assertThatThrownBy(() -> single("WITH 5 AS n, 'a' AS k RETURN n[k] AS v"))
        .isInstanceOf(TypeMismatchException.class)
        .hasMessageContaining("Cannot access property 'a'");
  }

  // Regression: #13878
  /** The receivers that answer a subscript keep answering it, and null still propagates. */
  @Test
  void theOtherReceiversKeepAnswering() {
    assertThat(single("RETURN {a: 1}['a'] AS v")).isEqualTo(1L);
    assertThat(single("RETURN {a: 1}['b'] AS v")).isNull();
    assertThat(single("RETURN [10, 20, 30][1] AS v")).isEqualTo(20L);
    assertThat(single("RETURN null['a'] AS v")).isNull();
    assertThat(single("WITH null AS n RETURN n['a'] AS v")).isNull();
    assertThat(single("RETURN point({x: 1, y: 2})['x'] AS v")).isEqualTo(1.0);
    database.command("opencypher", "CREATE (:Issue13878Node {a: 1})");
    assertThat(single("MATCH (n:Issue13878Node) RETURN n['a'] AS v")).isEqualTo(1);
    assertThat(single("MATCH (n:Issue13878Node) RETURN n['missing'] AS v")).isNull();
  }

  // Regression: #13878
  /** A java.time.Duration or Period bound as a parameter is a duration, whose fields a subscript reads as a dot does. */
  @Test
  void aSubscriptReadsTheFieldsOfAJavaDurationOrPeriodParameter() {
    try (final ResultSet rs = database.command("opencypher", "RETURN $d['hours'] AS h, $p['months'] AS m, $p['years'] AS y, $p['days'] AS dd",
        Map.of("d", Duration.ofHours(50), "p", Period.of(1, 14, 3)))) {
      final Result row = rs.next();
      assertThat(row.<Number>getProperty("h").longValue()).isEqualTo(50L);
      assertThat(row.<Number>getProperty("m").longValue()).isEqualTo(26L);
      assertThat(row.<Number>getProperty("y").longValue()).isEqualTo(2L);
      assertThat(row.<Number>getProperty("dd").longValue()).isEqualTo(3L);
    }
  }

  // Regression: #13878
  /** The dot form reads the same fields of a java.time.Duration or Period parameter, where it raised "Cannot access property". */
  @Test
  void aDotReadsTheFieldsOfAJavaDurationOrPeriodParameter() {
    final Map<String, Object> params = Map.of("d", Duration.ofHours(50), "p", Period.of(1, 14, 3));
    try (final ResultSet rs = database.command("opencypher", "RETURN $d.hours AS h, $p.months AS m, $p.years AS y", params)) {
      final Result row = rs.next();
      assertThat(row.<Number>getProperty("h").longValue()).isEqualTo(50L);
      assertThat(row.<Number>getProperty("m").longValue()).isEqualTo(26L);
      assertThat(row.<Number>getProperty("y").longValue()).isEqualTo(2L);
    }
    try (final ResultSet rs = database.command("opencypher", "WITH $d AS d, $p AS p RETURN d.hours AS h, p.months AS m", params)) {
      final Result row = rs.next();
      assertThat(row.<Number>getProperty("h").longValue()).isEqualTo(50L);
      assertThat(row.<Number>getProperty("m").longValue()).isEqualTo(26L);
    }
    assertThatThrownBy(() -> database.command("opencypher", "RETURN $d.foo AS v", params).next())
        .isInstanceOf(TypeMismatchException.class)
        .hasMessageContaining("No such field: foo");
  }

  /*
   * Issue #13894: a slice bound of the wrong type is a {@link TypeMismatchException} (Bolt: TypeError, as in Neo4j), and a scalar read
   * through a property access is sliced as a one-element list, as {@code [x IN n.p | x]} reads it (#13851). A literal, a parameter and a
   * stored string keep their behaviour.
   */

  // Regression: #13894
  @Test
  void aBoundOfTheWrongTypeIsATypeMismatch() {
    for (final String slice : new String[] { "n.li[n.s..]", "n.li[..n.s]", "n.li[n.b..n.i]", "n.li[n.d..]", "n.li[n.li..]" })
      assertThatThrownBy(() -> value(slice)).as(slice).isInstanceOf(TypeMismatchException.class)
          .hasMessageContaining("Slice index must be a number");
  }

  // Regression: #13894
  @Test
  void aStoredScalarIsSlicedAsAOneElementList() {
    assertThat(value("n.i[0..]")).isEqualTo(List.of(3L));
    assertThat(value("n.b[0..]")).isEqualTo(List.of(true));
    assertThat(value("n.i[1..2]")).isEqualTo(List.of());
    assertThat(value("n.i[..1]")).isEqualTo(List.of(3L));
    assertThat(value("n.i[-1..]")).isEqualTo(List.of(3L));
  }

  // Regression: #13894
  @Test
  void aStoredStringKeepsItsSubstringAndAListItsSlice() {
    assertThat(value("n.s[1..2]")).isEqualTo("b");
    assertThat(value("n.li[1..]")).isEqualTo(List.of(2L, 3L));
    assertThat(value("n.li[..-1]")).isEqualTo(List.of(1L, 2L));
    assertThat(value("n.missing[0..1]")).isNull();
    assertThat(value("n.li[null..2]")).isNull();
  }

  // Regression: #13894
  @Test
  void aParameterOrAnExpressionIsStillRefused() {
    assertThatThrownBy(() -> one("RETURN $p[0..] AS v", Map.of("p", 5L))).isInstanceOf(TypeMismatchException.class)
        .hasMessageContaining("Cannot slice type");
    assertThatThrownBy(() -> value("toInteger(n.i)[0..]")).isInstanceOf(TypeMismatchException.class)
        .hasMessageContaining("Cannot slice type");
  }

  private Object single(final String query) {
    try (final ResultSet rs = database.command("opencypher", query)) {
      return rs.next().getProperty("v");
    }
  }

  private Object value(final String slice) {
    return one("MATCH (n:Item) RETURN " + slice + " AS v", Map.of());
  }

  private Object one(final String query, final Map<String, Object> params) {
    try (final ResultSet rs = database.query("opencypher", query, params)) {
      return normalized(rs.next().getProperty("v"));
    }
  }

  /** A stored integer is read back as an Integer or a Long: the comparison is on the number. */
  private static Object normalized(final Object value) {
    if (value instanceof Number number && !(value instanceof Double) && !(value instanceof Float))
      return number.longValue();
    if (value instanceof List<?> list)
      return list.stream().map(CypherSubscriptAndSliceTest::normalized).toList();
    return value;
  }
}
