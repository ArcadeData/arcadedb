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
import com.arcadedb.exception.CommandParsingException;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #13858: a malformed number that starts with a dot ({@code .5x}) evaluated to null, a digit separator
 * ({@code 1_000}, {@code 0x1_F}, {@code .1_5}) was refused although the lexer rule and Neo4j accept it.
 */
class CypherNumericLiteralFormsIssue13858Test extends TestHelper {
  @Override
  protected void beginTest() {
    database.transaction(() -> database.command("opencypher", "CREATE (:N {id: 10, w: 1000}), (:N {id: 11, w: 2000})"));
  }

  @Test
  void malformedNumberStartingWithADotIsRefused() {
    for (final String literal : new String[] { ".5x", ".5abc", ".5_", ".5e", ".5ex", "-.5x" }) {
      assertThatThrownBy(() -> value("RETURN " + literal + " AS x")).as(literal)
          .isInstanceOf(CommandParsingException.class).hasMessageContaining("InvalidNumberLiteral");
    }
  }

  @Test
  void malformedNumberStartingWithADotDoesNotFilterRowsOut() {
    assertThatThrownBy(() -> values("UNWIND [1, 2] AS v WITH v WHERE v > .5x RETURN v AS x")).isInstanceOf(CommandParsingException.class)
        .hasMessageContaining("InvalidNumberLiteral");
    assertThatThrownBy(() -> values("MATCH (n:N) WHERE n.id > .5x RETURN n.id AS x")).isInstanceOf(CommandParsingException.class)
        .hasMessageContaining("InvalidNumberLiteral");
  }

  @Test
  void wellFormedDotNumbersStillWork() {
    assertThat(value("RETURN .5 AS x")).isEqualTo(0.5);
    assertThat(value("RETURN .5e1 AS x")).isEqualTo(5.0);
    assertThat(value("RETURN -.5 AS x")).isEqualTo(-0.5);
    assertThat(value("RETURN 1.5 AS x")).isEqualTo(1.5);
  }

  @Test
  void decimalIntegersAcceptDigitSeparators() {
    assertThat(value("RETURN 1_000 AS x")).isEqualTo(1000L);
    assertThat(value("RETURN 1_000_000 AS x")).isEqualTo(1000000L);
    assertThat(value("RETURN -1_000 AS x")).isEqualTo(-1000L);
    assertThat(value("RETURN 1_000 + 1 AS x")).isEqualTo(1001L);
    assertThat(value("RETURN [1_0, 2_0] AS x")).isEqualTo(List.of(10L, 20L));
    assertThat(value("RETURN 9_223_372_036_854_775_807 AS x")).isEqualTo(Long.MAX_VALUE);
  }

  @Test
  void floatsAcceptDigitSeparators() {
    assertThat(value("RETURN 1_0.5 AS x")).isEqualTo(10.5);
    assertThat(value("RETURN 1.0_5 AS x")).isEqualTo(1.05);
    assertThat(value("RETURN 0.0_1 AS x")).isEqualTo(0.01);
    assertThat(value("RETURN 1e1_0 AS x")).isEqualTo(1.0E10);
    assertThat(value("RETURN 1_0e5 AS x")).isEqualTo(1.0E6);
    assertThat(value("RETURN .1_5 AS x")).isEqualTo(0.15);
    assertThat(value("RETURN -.1_5 AS x")).isEqualTo(-0.15);
  }

  @Test
  void hexadecimalAndOctalIntegersAcceptDigitSeparators() {
    assertThat(value("RETURN 0x1_F AS x")).isEqualTo(31L);
    assertThat(value("RETURN 0x_1F AS x")).isEqualTo(31L);
    assertThat(value("RETURN 0xFF_FF AS x")).isEqualTo(65535L);
    assertThat(value("RETURN -0x1_F AS x")).isEqualTo(-31L);
    assertThat(value("RETURN 0o1_7 AS x")).isEqualTo(15L);
    assertThat(value("RETURN 0o_7 AS x")).isEqualTo(7L);
    assertThat(value("RETURN 0x7FFF_FFFF_FFFF_FFFF AS x")).isEqualTo(Long.MAX_VALUE);
  }

  @Test
  void separatorsWorkWhereTheLiteralIsParameterizedOrInlined() {
    assertThat(values("MATCH (n:N) WHERE n.w = 1_000 RETURN n.id AS x")).containsExactly(10L);
    assertThat(values("MATCH (n:N {w: 2_000}) RETURN n.id AS x")).containsExactly(11L);
    assertThat(values("MATCH (n:N {id: 1_1}) RETURN n.w AS x")).containsExactly(2000L);
    assertThat(values("UNWIND [1, 2_0] AS v RETURN v AS x")).containsExactly(1L, 20L);
  }

  @Test
  void misplacedSeparatorsAreStillRefused() {
    for (final String literal : new String[] { "1__0", "1_", "1_.5", "0x1F_", "0x1__F", "0x_", "0o7_", "1.5_", "1e5_" }) {
      assertThatThrownBy(() -> value("RETURN " + literal + " AS x")).as(literal).isInstanceOf(CommandParsingException.class);
    }
  }

  @Test
  void anInvalidDigitOfARadixIsAMalformedLiteralNotAnOverflow() {
    assertThatThrownBy(() -> value("RETURN 0x1G AS x")).isInstanceOf(CommandParsingException.class).hasMessageContaining("InvalidNumberLiteral");
    assertThatThrownBy(() -> value("RETURN 0o18 AS x")).isInstanceOf(CommandParsingException.class).hasMessageContaining("InvalidNumberLiteral");
    assertThatThrownBy(() -> value("RETURN 0xFFFFFFFFFFFFFFFFF AS x")).isInstanceOf(CommandParsingException.class)
        .hasMessageContaining("IntegerOverflow");
  }

  private Object value(final String query) {
    final List<Object> rows = values(query);
    assertThat(rows).hasSize(1);
    return rows.getFirst();
  }

  private List<Object> values(final String query) {
    final List<Object> out = new ArrayList<>();
    try (final ResultSet rs = database.command("opencypher", query)) {
      while (rs.hasNext()) {
        final Object value = rs.next().getProperty("x");
        out.add(value instanceof Number number && !(value instanceof Double) && !(value instanceof Float) ? (Object) number.longValue() : value);
      }
    }
    return out;
  }
}
