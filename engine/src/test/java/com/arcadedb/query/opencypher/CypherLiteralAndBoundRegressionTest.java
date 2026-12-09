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
import com.arcadedb.exception.TypeMismatchException;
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

    // Regression: #13858
    /** A digit of another radix after the prefix was reported as the misleading "Integer literal is too large". */
    @Test
    void hexadecimalAndOctalWithAForeignDigitAreInvalidNotTooLarge() {
      for (final String literal : new String[] { "0x1G", "0xZZ", "0o18", "0o9", "-0x1G" })
        assertRefused(database, "RETURN " + literal + " AS x", CommandParsingException.class, "InvalidNumberLiteral");
      assertRefused(database, "RETURN 0x10000000000000000 AS x", CommandParsingException.class, "IntegerOverflow");
    }
  }

  /**
   * Regression test for issue #13885 (item 3 of #13858): {@code Infinity}, {@code Inf} and {@code NaN} are keyword literals of
   * the grammar, but the expression builder read them back from their text and found a variable, so every use answered
   * {@code UndefinedVariable}, and a variable of that name won over the keyword.
   */
  @Nested
  class Issue13885NonFiniteLiterals extends TestHelper {

    // Regression: #13885
    @Test
    void infinityKeywordsInAnyCase() {
      for (final String literal : new String[] { "Infinity", "infinity", "INFINITY", "Inf", "inf", "INF" })
        assertThat(x(database, "RETURN " + literal + " AS x")).as(literal).isEqualTo(Double.POSITIVE_INFINITY);
      assertThat(x(database, "RETURN -Infinity AS x")).isEqualTo(Double.NEGATIVE_INFINITY);
    }

    // Regression: #13885
    @Test
    void nanKeywordInAnyCase() {
      for (final String literal : new String[] { "NaN", "nan", "NAN" })
        assertThat((Double) x(database, "RETURN " + literal + " AS x")).as(literal).isNaN();
    }

    // Regression: #13885
    @Test
    void keywordLiteralsInExpressions() {
      assertThat(x(database, "RETURN NaN = NaN AS x")).isEqualTo(false);
      assertThat(x(database, "RETURN Infinity > 1 AS x")).isEqualTo(true);
      assertThat(x(database, "RETURN [x IN [1] | x * Infinity] AS x")).isEqualTo(List.of(Double.POSITIVE_INFINITY));
      assertThat(x(database, "RETURN toString(Infinity) AS x")).isEqualTo("Infinity");
      final List<?> list = (List<?>) x(database, "RETURN [NaN, Infinity] AS x");
      assertThat((Double) list.get(0)).isNaN();
      assertThat(list.get(1)).isEqualTo(Double.POSITIVE_INFINITY);
    }

    // Regression: #13885
    @Test
    void keywordLiteralsInAWhereClause() {
      assertThat(xs(database, "UNWIND [1.0, Infinity, -Infinity] AS v WITH v WHERE v = Infinity RETURN v AS x"))
          .containsExactly(Double.POSITIVE_INFINITY);
      assertThat(xs(database, "UNWIND [1.0, 2.0] AS v WITH v WHERE v < Inf RETURN v AS x")).containsExactly(1.0, 2.0);
      assertThat(xs(database, "UNWIND [1.0, 2.0] AS v WITH v WHERE v = NaN RETURN v AS x")).isEmpty();
    }

    // Regression: #13885
    @Test
    void keywordLiteralWinsOverAVariableOfTheSameName() {
      assertThat((Double) x(database, "WITH 1 AS nan RETURN nan AS x")).isNaN();
    }

    // Regression: #13885
    @Test
    void propertyAndMapKeysOfThoseNamesAreUntouched() {
      assertThat(x(database, "RETURN {nan: 1}.nan AS x")).isEqualTo(1L);
      assertThat(x(database, "WITH {inf: 2} AS m RETURN m.inf AS x")).isEqualTo(2L);
    }
  }

  /**
   * Regression test for issue #14095: the bounds of a variable-length relationship and of a quantified path pattern were read
   * with {@code Integer.parseInt}, so a bound past the int range ({@code [*1..9223372036854775807]}) failed the whole statement
   * with a {@code NumberFormatException} instead of meaning "no path is that long".
   */
  @Nested
  class Issue14095HopBoundPastInt extends TestHelper {

    private void createChain() {
      database.transaction(() -> database.command("opencypher", "CREATE (:A)-[:T]->(:B)-[:T]->(:C)"));
    }

    // Regression: #14095
    @Test
    void upperBoundPastIntIsUnbounded() {
      createChain();
      assertThat(x(database, "MATCH (a:A)-[*1..9223372036854775807]->(b) RETURN count(*) AS x")).isEqualTo(2L);
      assertThat(x(database, "MATCH (a:A)-[*0..2147483648]->(b) RETURN count(*) AS x")).isEqualTo(3L);
      assertThat(x(database, "MATCH (a:A)-[*..99999999999999999999999]->(b) RETURN count(*) AS x")).isEqualTo(2L);
    }

    // Regression: #14095
    @Test
    void lowerOrExactBoundPastIntMatchesNothing() {
      createChain();
      assertThat(x(database, "MATCH (a:A)-[*2147483648]->(b) RETURN count(*) AS x")).isEqualTo(0L);
      assertThat(x(database, "MATCH (a:A)-[*2147483648..]->(b) RETURN count(*) AS x")).isEqualTo(0L);
    }

    // Regression: #14095
    @Test
    void quantifierBoundPastInt() {
      createChain();
      assertThat(x(database, "MATCH (a:A) MATCH (a)((x)-->(y)){1,9223372036854775807}(z) RETURN count(*) AS x")).isEqualTo(2L);
      assertThat(x(database, "MATCH (a:A) MATCH (a)-[:T]->{1,9223372036854775807}(z) RETURN count(*) AS x")).isEqualTo(2L);
      assertThat(x(database, "MATCH (a:A) MATCH (a)((x)-->(y)){2147483648}(z) RETURN count(*) AS x")).isEqualTo(0L);
    }

    // Regression: #14095
    @Test
    void boundsInsideTheIntRangeAreUnchanged() {
      createChain();
      assertThat(x(database, "MATCH (a:A)-[*1..2147483647]->(b) RETURN count(*) AS x")).isEqualTo(2L);
      assertThat(x(database, "MATCH (a:A)-[*2]->(b) RETURN count(*) AS x")).isEqualTo(1L);
    }
  }

  /**
   * Regression test for issue #14208: a label predicate ({@code x:L}, {@code x IS L}) on a value that is neither a node nor a
   * relationship answered false instead of a type error, which hid malformed text: {@code [1 : null, 3]}, a typo for
   * {@code [1, null, 3]}, evaluated to {@code [false, 3]}.
   */
  @Nested
  class Issue14208LabelPredicateOnNonEntity extends TestHelper {

    // Regression: #14208
    @Test
    void labelPredicateOnALiteralIsRefused() {
      for (final String expression : new String[] { "1:L", "1:null", "'a':L", "[1]:L", "{a:1}:L", "true:L", "1 IS L", "1.5:L",
          "1:!L", "1:%", "1:A|B", "1:A&B" })
        assertRefused(database, "RETURN " + expression + " AS x", TypeMismatchException.class, "expected Node or Relationship");
      assertRefused(database, "RETURN [1 : null, 3, 0] AS x", TypeMismatchException.class, "expected Node or Relationship");
    }

    // Regression: #14208
    @Test
    void labelPredicateOnANonEntityVariableIsRefused() {
      assertRefused(database, "WITH 1 AS v RETURN v:L AS x", TypeMismatchException.class, "expected Node or Relationship");
      assertRefused(database, "WITH {a:1} AS v RETURN v:L AS x", TypeMismatchException.class, "expected Node or Relationship");
      assertRefused(database, "UNWIND [1] AS v WITH v WHERE v:L RETURN v AS x", TypeMismatchException.class,
          "expected Node or Relationship");
      assertRefused(database, "UNWIND [1] AS v WITH v WHERE v IS L RETURN v AS x", TypeMismatchException.class,
          "expected Node or Relationship");
    }

    // Regression: #14208
    @Test
    void labelPredicateOnNullIsStillNull() {
      assertThat(x(database, "RETURN null:L AS x")).isNull();
      assertThat(x(database, "WITH null AS v RETURN v:L AS x")).isNull();
    }

    // Regression: #14208
    @Test
    void labelPredicateOnNodesAndRelationshipsIsUnchanged() {
      database.transaction(() -> database.command("opencypher", "CREATE (:L)-[:R]->(:M)"));
      assertThat(xs(database, "MATCH (n) RETURN n:L AS x ORDER BY x")).containsExactly(false, true);
      assertThat(xs(database, "MATCH (n) WHERE n IS L RETURN count(n) AS x")).containsExactly(1L);
      assertThat(xs(database, "MATCH ()-[r]->() RETURN r:R AS x")).containsExactly(true);
      assertThat(xs(database, "MATCH ()-[r]->() RETURN r:!R AS x")).containsExactly(false);
      assertThat(xs(database, "MATCH (n) WHERE n:L|M RETURN count(n) AS x")).containsExactly(2L);
    }
  }
}
