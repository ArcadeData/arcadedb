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
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #13894: a slice bound of the wrong type is a {@link TypeMismatchException} (Bolt: TypeError, as in Neo4j), and a scalar read
 * through a property access is sliced as a one-element list, as {@code [x IN n.p | x]} reads it (#13851). A literal, a parameter and a
 * stored string keep their behaviour.
 */
class CypherSliceStoredValueIssue13894Test extends TestHelper {

  @BeforeEach
  void load() {
    database.transaction(() -> database.command("opencypher",
        "CREATE (:Item {li: [1, 2, 3], s: 'abc', i: 3, b: true, d: date('2020-01-01')})").close());
  }

  @Test
  void aBoundOfTheWrongTypeIsATypeMismatch() {
    for (final String slice : new String[] { "n.li[n.s..]", "n.li[..n.s]", "n.li[n.b..n.i]", "n.li[n.d..]", "n.li[n.li..]" })
      assertThatThrownBy(() -> value(slice)).as(slice).isInstanceOf(TypeMismatchException.class)
          .hasMessageContaining("Slice index must be a number");
  }

  @Test
  void aStoredScalarIsSlicedAsAOneElementList() {
    assertThat(value("n.i[0..]")).isEqualTo(List.of(3L));
    assertThat(value("n.b[0..]")).isEqualTo(List.of(true));
    assertThat(value("n.i[1..2]")).isEqualTo(List.of());
    assertThat(value("n.i[..1]")).isEqualTo(List.of(3L));
    assertThat(value("n.i[-1..]")).isEqualTo(List.of(3L));
  }

  @Test
  void aStoredStringKeepsItsSubstringAndAListItsSlice() {
    assertThat(value("n.s[1..2]")).isEqualTo("b");
    assertThat(value("n.li[1..]")).isEqualTo(List.of(2L, 3L));
    assertThat(value("n.li[..-1]")).isEqualTo(List.of(1L, 2L));
    assertThat(value("n.missing[0..1]")).isNull();
    assertThat(value("n.li[null..2]")).isNull();
  }

  @Test
  void aParameterOrAnExpressionIsStillRefused() {
    assertThatThrownBy(() -> one("RETURN $p[0..] AS v", Map.of("p", 5L))).isInstanceOf(TypeMismatchException.class)
        .hasMessageContaining("Cannot slice type");
    assertThatThrownBy(() -> value("toInteger(n.i)[0..]")).isInstanceOf(TypeMismatchException.class)
        .hasMessageContaining("Cannot slice type");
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
      return list.stream().map(CypherSliceStoredValueIssue13894Test::normalized).toList();
    return value;
  }
}
