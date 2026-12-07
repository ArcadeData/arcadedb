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
import com.arcadedb.exception.CommandParsingException;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Regression tests for how openCypher reads a literal, a hop bound and a label predicate: a malformed number, the digit
 * separators, the {@code Infinity} / {@code NaN} keyword literals, a hop bound past the int range, and a label predicate on a
 * value that is neither a node nor a relationship.
 * <p>
 * Each nested class holds the regression tests of one GitHub issue, with the description of the bug on the class and the issue
 * number above each test. Every statement is run with the literal parameterization on and off: the two must agree.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class CypherLiteralAndBoundRegressionTest {

  private static List<Object> column(final Database db, final String query, final Map<String, Object> params) {
    final List<Object> out = new ArrayList<>();
    try (final ResultSet rs = db.query("opencypher", query, params)) {
      while (rs.hasNext()) {
        final Result r = rs.next();
        out.add(r.getProperty("x"));
      }
    }
    return out;
  }

  /** The values of column {@code x}, with the literal parameterization on, then off: both runs must answer the same. */
  private static List<Object> xs(final Database db, final String query) {
    db.getConfiguration().setValue(GlobalConfiguration.QUERY_LITERAL_PARAMETERIZATION, true);
    final List<Object> on = column(db, query, Map.of());
    db.getConfiguration().setValue(GlobalConfiguration.QUERY_LITERAL_PARAMETERIZATION, false);
    try {
      final List<Object> off = column(db, query, Map.of());
      assertThat(off).as("literal parameterization off: " + query).isEqualTo(on);
    } finally {
      db.getConfiguration().setValue(GlobalConfiguration.QUERY_LITERAL_PARAMETERIZATION, true);
    }
    return on;
  }

  private static Object x(final Database db, final String query) {
    final List<Object> values = xs(db, query);
    assertThat(values).as(query).hasSize(1);
    return values.getFirst();
  }

  /** Asserts the statement is refused with the parameterization on and off, and that the message names {@code code}. */
  private static void assertRefused(final Database db, final String query, final Class<? extends Throwable> type,
      final String code) {
    for (final boolean parameterize : new boolean[] { true, false }) {
      db.getConfiguration().setValue(GlobalConfiguration.QUERY_LITERAL_PARAMETERIZATION, parameterize);
      try {
        assertThatThrownBy(() -> column(db, query, Map.of())).as(query + " (parameterization " + parameterize + ")")
            .isInstanceOf(type).hasStackTraceContaining(code);
      } finally {
        db.getConfiguration().setValue(GlobalConfiguration.QUERY_LITERAL_PARAMETERIZATION, true);
      }
    }
  }

  /**
   * Regression test for issue #13858: a malformed number that starts with a dot ({@code .5x}, {@code .5e}) evaluated to null,
   * so {@code WHERE n.id > .5x} silently filtered every row out, and a number written with digit separators ({@code 1_000},
   * {@code 0x1_F}), which the lexer accepts, was refused.
   */
  @Nested
  class Issue13858NumberLiteralForms extends TestHelper {

    // Regression: #13858
    @Test
    void malformedNumberStartingWithADotIsRefused() {
      for (final String literal : new String[] { ".5x", ".5abc", ".5_", ".5e", ".5ex", "-.5x" })
        assertRefused(database, "RETURN " + literal + " AS x", CommandParsingException.class, "InvalidNumberLiteral");
    }

    // Regression: #13858
    /** A Java float suffix ({@code d}, {@code f}) is no part of a Cypher number: {@code Double.parseDouble} accepted it. */
    @Test
    void floatWithAJavaSuffixIsRefused() {
      for (final String literal : new String[] { ".5d", ".5f", "1.5d", "1.5F", "1e5d", "1_000x" })
        assertRefused(database, "RETURN " + literal + " AS x", CommandParsingException.class, "InvalidNumberLiteral");
    }

    // Regression: #13858
    @Test
    void malformedNumberStartingWithADotInAPredicateIsRefused() {
      database.transaction(() -> database.command("opencypher", "CREATE (:N {id: 1})"));
      assertRefused(database, "MATCH (n:N) WHERE n.id > .5x RETURN n.id AS x", CommandParsingException.class, "InvalidNumberLiteral");
    }

    // Regression: #13858
    @Test
    void wellFormedNumbersStartingWithADotStillParse() {
      assertThat(x(database, "RETURN .5 AS x")).isEqualTo(0.5);
      assertThat(x(database, "RETURN .5e1 AS x")).isEqualTo(5.0);
      assertThat(x(database, "RETURN -.5 AS x")).isEqualTo(-0.5);
    }

    // Regression: #13858
    @Test
    void decimalIntegersWithDigitSeparators() {
      assertThat(x(database, "RETURN 1_000 AS x")).isEqualTo(1000L);
      assertThat(x(database, "RETURN 1_000_000 AS x")).isEqualTo(1000000L);
      assertThat(x(database, "RETURN -1_000 AS x")).isEqualTo(-1000L);
      assertThat(x(database, "RETURN 1_000 + 1 AS x")).isEqualTo(1001L);
    }

    // Regression: #13858
    @Test
    void floatsWithDigitSeparators() {
      assertThat(x(database, "RETURN 1_0.5 AS x")).isEqualTo(10.5);
      assertThat(x(database, "RETURN 1.0_5 AS x")).isEqualTo(1.05);
      assertThat(x(database, "RETURN 0.0_1 AS x")).isEqualTo(0.01);
      assertThat(x(database, "RETURN 1e1_0 AS x")).isEqualTo(1.0E10);
      assertThat(x(database, "RETURN 1_0e5 AS x")).isEqualTo(1000000.0);
      assertThat(x(database, "RETURN .1_5 AS x")).isEqualTo(0.15);
    }

    // Regression: #13858
    @Test
    void hexadecimalAndOctalIntegersWithDigitSeparators() {
      assertThat(x(database, "RETURN 0x1_F AS x")).isEqualTo(31L);
      assertThat(x(database, "RETURN 0x_1F AS x")).isEqualTo(31L);
      assertThat(x(database, "RETURN 0xFF_FF AS x")).isEqualTo(65535L);
      assertThat(x(database, "RETURN 0o1_7 AS x")).isEqualTo(15L);
      assertThat(x(database, "RETURN -0x1_F AS x")).isEqualTo(-31L);
    }

    // Regression: #13858
    @Test
    void misplacedDigitSeparatorsAreStillRefused() {
      for (final String literal : new String[] { "1__0", "1_", "0x1F_", "0x1__F", "0x_", "0o_", "1_e5", "1.5_" })
        assertRefused(database, "RETURN " + literal + " AS x", CommandParsingException.class, "InvalidNumberLiteral");
    }
  }
}
